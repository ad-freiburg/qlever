// Copyright 2018, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Florian Kramer (florian.kramer@netpun.uni-freiburg.de)

#include "engine/operation/Minus.h"

#include "engine/JoinHelpers.h"
#include "engine/MinusRowHandler.h"
#include "engine/operation/Service.h"
#include "engine/operation/Sort.h"
#include "util/Algorithm.h"
#include "util/ContainersWithAllocator.h"
#include "util/Exception.h"
#include "util/LexicographicLess.h"
#include "util/joinAlgorithms/IndexNestedLoopJoin.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

using std::endl;
using std::string;

// _____________________________________________________________________________
Minus::Minus(QueryExecutionContext* qec,
             std::shared_ptr<QueryExecutionTree> left,
             std::shared_ptr<QueryExecutionTree> right)
    : Operation{qec} {
  std::tie(_left, _right, _matchedColumns) =
      QueryExecutionTree::getSortedSubtreesAndJoinColumns(std::move(left),
                                                          std::move(right));
}

// _____________________________________________________________________________
qlm::string Minus::getCacheKeyImpl() const {
  qlm::ostringstream os{allocator()};
  os << "MINUS\n" << _left->getCacheKey() << "\n";
  os << _right->getCacheKey() << " ";
  // The join columns are part of the key, because they are not determined by
  // the keys of the children (`?a <p> ?b` and `?b <p> ?a` are the same scan).
  os << "join columns:";
  for (const auto& [leftCol, rightCol] : _matchedColumns) {
    os << " " << leftCol << "=" << rightCol;
  }
  return std::move(os).str();
}

// _____________________________________________________________________________
string Minus::getDescriptor() const { return "Minus"; }

// _____________________________________________________________________________
Result Minus::computeResult(bool requestLaziness) {
  AD_LOG_DEBUG << "Minus result computation..." << endl;

  // If the right of the RootOperations is a Service, precompute the result of
  // its sibling.
  Service::precomputeSiblingResult(_left->getRootOperation(),
                                   _right->getRootOperation(), true,
                                   requestLaziness);

  if (auto res = tryIndexNestedLoopJoinIfSuitable(requestLaziness)) {
    return std::move(res).value();
  }

  // The lazy minus implementation does only work if there's just a single
  // join column. This might be extended in the future.
  bool lazyJoinIsSupported = _matchedColumns.size() == 1;

  auto leftResult = _left->getResult(lazyJoinIsSupported);
  // The lazy right child is restricted to the rows that can match the left
  // child (see `copyPathToStreamedScan`, which relies on this).
  auto rightResult = [this, lazyJoinIsSupported, &leftResult]() {
    if (!lazyJoinIsSupported) {
      return _right->getResult(false);
    }
    auto leftJoinCol = _matchedColumns.at(0).at(0);
    return getLazyResultWithRuntimeJoinFilter(
        leftResult, leftJoinCol, _right,
        _left->getVariableAndInfoByColumnIndex(leftJoinCol).first, false);
  }();

  if (!leftResult->isFullyMaterialized() ||
      !rightResult->isFullyMaterialized()) {
    return lazyMinusJoin(std::move(leftResult), std::move(rightResult),
                         requestLaziness);
  }

  AD_LOG_DEBUG << "Minus subresult computation done" << std::endl;

  AD_LOG_DEBUG << "Computing minus of results of size "
               << leftResult->idTableView().size() << " and "
               << rightResult->idTableView().size() << endl;

  IdTable idTable = computeMinus(leftResult->idTableView(),
                                 rightResult->idTableView(), _matchedColumns);

  AD_LOG_DEBUG << "Minus result computation done" << endl;
  return {std::move(idTable), resultSortedOn(),
          leftResult->getSharedLocalVocab()};
}

// _____________________________________________________________________________
VariableToColumnMap Minus::computeVariableToColumnMap() const {
  return _left->getVariableColumns();
}

// _____________________________________________________________________________
size_t Minus::getResultWidth() const { return _left->getResultWidth(); }

// _____________________________________________________________________________
qlm::vector<ColumnIndex> Minus::resultSortedOn() const {
  if (rightIndexNestedLoopJoinIsPossible()) {
    return _left->getRootOperation()->getChildren().at(0)->resultSortedOn();
  }
  return _left->resultSortedOn();
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Minus::makeTreeWithBindColumn(const parsedQuery::Bind& bind) const {
  // The `BIND` can only be pushed into the left child, as only its columns are
  // part of the result.
  return pushDownBindToChild(bind, {{_left, _right}, allocator()}, 0);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Minus::cloneWithNewChildren(
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const {
  return std::make_unique<Minus>(_executionContext, std::move(children.at(0)),
                                 std::move(children.at(1)));
}

// _____________________________________________________________________________
float Minus::getMultiplicity(size_t col) {
  // This is an upper bound on the multiplicity as an arbitrary number
  // of rows might be deleted in this operation.
  return _left->getMultiplicity(col);
}

// _____________________________________________________________________________
uint64_t Minus::getSizeEstimateBeforeLimit() {
  // This is an upper bound on the size as an arbitrary number
  // of rows might be deleted in this operation.
  return _left->getSizeEstimate();
}

// _____________________________________________________________________________
size_t Minus::getCostEstimate() {
  size_t costEstimate = _left->getSizeEstimate() + _right->getSizeEstimate();
  return _left->getCostEstimate() + _right->getCostEstimate() + costEstimate;
}

// _____________________________________________________________________________
auto Minus::makeUndefRangesChecker(bool left,
                                   const IdTableView<0>& idTable) const {
  const auto& operation = left ? _left : _right;
  bool alwaysDefined = ql::ranges::all_of(
      _matchedColumns, [&operation, left, &idTable](const auto& cols) {
        size_t tableColumn = cols[static_cast<size_t>(!left)];
        const auto& [_, info] =
            operation->getVariableAndInfoByColumnIndex(tableColumn);
        bool colAlwaysDefined =
            info.mightContainUndef_ ==
            ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined;
        return colAlwaysDefined ||
               ql::ranges::none_of(idTable.getColumn(tableColumn),
                                   Id::isUndefinedL);
      });
  // Use expensive operation if one of the columns might contain undef.
  using RT = std::variant<ad_utility::Noop, ad_utility::FindSmallerUndefRanges>;
  return alwaysDefined ? RT{ad_utility::Noop{}}
                       : RT{ad_utility::FindSmallerUndefRanges{}};
}

// _____________________________________________________________________________
template <typename IdTableT, typename T>
IdTable Minus::copyMatchingRows(
    const IdTableT& left, T reference,
    const ad_utility::VectorWithMemoryLimit<T>& keepEntry) const {
  static_assert(IdTableLike<IdTableT>);
  IdTable result{getResultWidth(), left.getAllocator()};
  AD_CORRECTNESS_CHECK(result.numColumns() == left.numColumns());

  // Transform into dense vector of indices.
  qlm::vector<size_t> nonMatchingIndices{allocator()};
  for (size_t row = 0; row < left.numRows(); ++row) {
    if (keepEntry.at(row) == reference) {
      nonMatchingIndices.push_back(row);
    }
  }
  result.resize(nonMatchingIndices.size());

  for (const auto& [outputCol, inputCol] :
       ::ranges::views::zip(result.getColumns(), left.getColumns())) {
    ad_utility::chunkedCopy(
        ql::views::transform(nonMatchingIndices,
                             [&inputCol](size_t row) { return inputCol[row]; }),
        outputCol.begin(), qlever::joinHelpers::CHUNK_SIZE,
        cancellationChecker());
  }

  return result;
}
// _____________________________________________________________________________
IdTable Minus::computeMinus(
    const IdTableView<0>& left, const IdTableView<0>& right,
    ql::span<const std::array<ColumnIndex, 2>> joinColumns) const {
  if (left.empty()) {
    return IdTable{getResultWidth(), getExecutionContext()->getAllocator()};
  }

  if (right.empty() || joinColumns.empty()) {
    return IdTable{left.clone()};
  }

  ad_utility::JoinColumnMapping joinColumnData{joinColumns, left.numColumns(),
                                               right.numColumns()};

  IdTableView<0> joinColumnsLeft =
      left.asColumnSubsetView(joinColumnData.jcsLeft());
  IdTableView<0> joinColumnsRight =
      right.asColumnSubsetView(joinColumnData.jcsRight());

  checkCancellation();

  auto leftPermuted = left.asColumnSubsetView(joinColumnData.permutationLeft());
  auto rightPermuted =
      right.asColumnSubsetView(joinColumnData.permutationRight());

  // Keep all entries by default, set to false when matching.
  ad_utility::VectorWithMemoryLimit<bool> keepEntry(left.size(), true,
                                                    allocator().as<bool>());

  auto markForRemoval = [&keepEntry, &joinColumnsLeft](const auto& leftIt) {
    keepEntry.at(ql::ranges::distance(joinColumnsLeft.begin(), leftIt)) = false;
  };

  auto handleCompatibleRow = [&markForRemoval](const auto& leftIt,
                                               const auto& rightIt) {
    const auto& leftRow = *leftIt;
    const auto& rightRow = *rightIt;
    bool onlyMatchesBecauseOfUndef = ql::ranges::all_of(
        ::ranges::views::zip(leftRow, rightRow), [](const auto& tuple) {
          const auto& [leftId, rightId] = tuple;
          return leftId.isUndefined() || rightId.isUndefined();
        });
    if (!onlyMatchesBecauseOfUndef) {
      markForRemoval(leftIt);
    }
  };

  std::visit(
      [this, &joinColumnsLeft, &joinColumnsRight,
       handleCompatibleRow = std::move(handleCompatibleRow)](
          auto findUndefLeft, auto findUndefRight) {
        [[maybe_unused]] auto outOfOrder = ad_utility::zipperJoinWithUndef(
            joinColumnsLeft, joinColumnsRight, ad_utility::lexicographicLess,
            handleCompatibleRow, std::move(findUndefLeft),
            std::move(findUndefRight), {}, cancellationChecker());
      },
      makeUndefRangesChecker(true, left), makeUndefRangesChecker(false, right));

  return copyMatchingRows(left, true, keepEntry);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Minus::cloneImpl() const {
  auto copy = std::make_unique<Minus>(*this);
  copy->_left = _left->clone();
  copy->_right = _right->clone();
  return copy;
}

// _____________________________________________________________________________
bool Minus::rightIndexNestedLoopJoinIsPossible() const {
  return qlever::joinHelpers::rightIndexNestedLoopJoinIsPossible(
      _left, _right, _matchedColumns);
}

// _____________________________________________________________________________
std::optional<Result> Minus::tryLeftIndexNestedLoopJoinIfSuitable() {
  auto optionalResults =
      qlever::joinHelpers::tryGetResultsForLeftIndexNestedLoopJoin(_left,
                                                                   _right);
  if (!optionalResults.has_value()) {
    return std::nullopt;
  }

  auto [leftRes, rightRes] = std::move(optionalResults).value();
  const IdTableView<0>& leftTable = leftRes->idTableView();
  LocalVocab localVocab = leftRes->getCopyOfLocalVocab();
  joinAlgorithms::indexNestedLoop::IndexNestedLoopJoin nestedLoopJoin{
      _matchedColumns, std::move(leftRes), std::move(rightRes),
      cancellationHandle()};

  auto nonMatchingEntries = nestedLoopJoin.computeLeftExistance();
  return std::optional{Result{
      copyMatchingRows(leftTable, static_cast<char>(false), nonMatchingEntries),
      resultSortedOn(), std::move(localVocab)}};
}

// _____________________________________________________________________________
std::optional<Result> Minus::tryRightIndexNestedLoopJoinIfSuitable(
    bool requestLaziness) {
  // This algorithm only works well if the right side is smaller and we can
  // avoid sorting the left side. It currently doesn't support undef.
  if (!rightIndexNestedLoopJoinIsPossible()) {
    return std::nullopt;
  }

  auto leftRes = qlever::joinHelpers::computeResultSkipChild(
      std::dynamic_pointer_cast<Sort>(_left->getRootOperation()),
      requestLaziness);
  bool isLazy = !leftRes->isFullyMaterialized();
  auto rightRes = _right->getResult(false);

  joinAlgorithms::indexNestedLoop::IndexNestedLoopJoin nestedLoopJoin{
      _matchedColumns, std::move(leftRes), std::move(rightRes),
      cancellationHandle()};
  auto result = nestedLoopJoin.computeRightExistance(
      [this](const auto& idTable, LocalVocab localVocab,
             const ad_utility::VectorWithMemoryLimit<bool>& matchingTracker) {
        return Result::IdTableVocabPair{
            copyMatchingRows(idTable, false, matchingTracker),
            std::move(localVocab)};
      });
  return std::optional{
      isLazy ? Result{std::move(result), resultSortedOn()}
             : Result{ad_utility::getSingleElement(std::move(result)),
                      resultSortedOn()}};
}

// _____________________________________________________________________________
std::optional<Result> Minus::tryIndexNestedLoopJoinIfSuitable(
    bool requestLaziness) {
  if (!qlever::joinHelpers::joinColumnsAreAlwaysDefined(_matchedColumns, _left,
                                                        _right)) {
    return std::nullopt;
  }
  if (auto result = tryRightIndexNestedLoopJoinIfSuitable(requestLaziness)) {
    return result;
  }
  return tryLeftIndexNestedLoopJoinIfSuitable();
}

// _____________________________________________________________________________
bool Minus::columnContainsOnlyKnowledgeGraphNodes(
    const Variable& variable) const {
  AD_CONTRACT_CHECK(getExternallyVisibleVariableColumns().contains(variable));
  return _left->getRootOperation()->columnContainsOnlyKnowledgeGraphNodes(
      variable);
}

// _____________________________________________________________________________
Result Minus::lazyMinusJoin(std::shared_ptr<const Result> left,
                            std::shared_ptr<const Result> right,
                            bool requestLaziness) {
  // If both inputs are fully materialized, we can join them more
  // efficiently.
  AD_CONTRACT_CHECK(!left->isFullyMaterialized() ||
                    !right->isFullyMaterialized());
  // Currently only supports a single join column.
  AD_CORRECTNESS_CHECK(_matchedColumns.size() == 1);

  std::vector<ColumnIndex> permutation;
  permutation.resize(_left->getResultWidth());
  ql::ranges::copy(ad_utility::integerRange(permutation.size()),
                   permutation.begin());
  // Create a permutation that swaps the join column with the first column. (And
  // swaps it back afterwards, which is the same permutation.)
  ColumnIndex leftJoinColumn = _matchedColumns.at(0).at(0);
  std::swap(permutation.at(0), permutation.at(leftJoinColumn));

  auto action =
      [this, left = std::move(left), right = std::move(right),
       permutation](std::function<void(IdTable&, LocalVocab&)> yieldTable) {
        ad_utility::MinusRowHandler rowAdder{
            _matchedColumns.size(), IdTable{getResultWidth(), allocator()},
            cancellationHandle(), std::move(yieldTable)};
        auto leftRange = qlever::joinHelpers::resultToView(*left, permutation);
        auto rightRange = qlever::joinHelpers::resultToView(
            *right, {_matchedColumns.at(0).at(1)});
        std::visit(
            [&rowAdder](auto& leftBlocks, auto& rightBlocks) {
              ad_utility::zipperJoinForBlocksWithPotentialUndef(
                  leftBlocks, rightBlocks, std::less{}, rowAdder, {}, {},
                  ad_utility::MinusJoinTag{});
            },
            leftRange, rightRange);
        auto localVocab = std::move(rowAdder.localVocab());
        return Result::IdTableVocabPair{std::move(rowAdder).resultTable(),
                                        std::move(localVocab)};
      };

  if (requestLaziness) {
    return {qlever::joinHelpers::runLazyJoinAndConvertToGenerator(
                std::move(action), std::move(permutation)),
            resultSortedOn()};
  } else {
    auto [idTable, localVocab] = action(ad_utility::noop);
    qlever::joinHelpers::applyPermutation(idTable, permutation);
    return {std::move(idTable), resultSortedOn(), std::move(localVocab)};
  }
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Minus::makeTreeWithStrippedColumns(const std::set<Variable>& variables) const {
  std::set<Variable> newVariables;
  const auto* vars = &variables;
  for (const auto& [jcl, _] : _matchedColumns) {
    const auto& var = _left->getVariableAndInfoByColumnIndex(jcl).first;
    if (!ad_utility::contains(variables, var)) {
      if (vars == &variables) {
        newVariables = variables;
      }
      newVariables.insert(var);
      vars = &newVariables;
    }
  }

  auto left = QueryExecutionTree::makeTreeWithStrippedColumns(_left, *vars);
  auto right = QueryExecutionTree::makeTreeWithStrippedColumns(_right, *vars);

  // TODO<joka921> The following could be done more efficiently in a constructor
  // (like this it is done twice).
  // TODO<joka921> apply the `keepJoinColumn` optimization.
  auto jcls = QueryExecutionTree::getJoinColumns(*_left, *_right);
  [[maybe_unused]] bool keepJoinColumns =
      ql::ranges::any_of(jcls, [&](const auto& jcl) {
        const auto& var = _left->getVariableAndInfoByColumnIndex(jcl[0]).first;
        return ad_utility::contains(variables, var);
      });
  return ad_utility::makeExecutionTree<Minus>(
      getExecutionContext(), std::move(left), std::move(right));
}

// _____________________________________________________________________________
std::optional<Operation::TreeWithStreamedScan> Minus::copyPathToStreamedScan(
    const Variable& variable) const {
  // Only the rows of the left child determine which rows are in the result.
  // `computeResult` restricts the right child by the left one (as in
  // `JoinImpl::copyPathToStreamedScan`). With several join columns, the left
  // child is fully materialized.
  if (_matchedColumns.size() != 1) {
    return std::nullopt;
  }
  return copyPathToStreamedScanInChild(variable, {{_left, _right}, allocator()},
                                       0);
}
