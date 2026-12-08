// Copyright 2016, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//         Florian Kramer (florian.kramer@netpun.uni-freiburg.de)

#include "engine/operation/OptionalJoin.h"

#include "engine/AddCombinedRowToTable.h"
#include "engine/JoinHelpers.h"
#include "engine/JoinWithIndexScanHelpers.h"
#include "engine/ResultPrefix.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Service.h"
#include "engine/operation/Sort.h"
#include "engine/operation/SortHelpers.h"
#include "global/RuntimeParameters.h"
#include "index/IdTableUtils.h"
#include "util/Algorithm.h"
#include "util/joinAlgorithms/IndexNestedLoopJoin.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

using namespace qlever::joinHelpers;
using namespace qlever::joinWithIndexScanHelpers;

using std::endl;
using std::string;

// _____________________________________________________________________________
OptionalJoin::OptionalJoin(QueryExecutionContext* qec,
                           std::shared_ptr<QueryExecutionTree> t1,
                           std::shared_ptr<QueryExecutionTree> t2,
                           bool keepJoinColumns, bool sortedOutputRequired)
    : Operation(qec),
      _left{std::move(t1)},
      _right{std::move(t2)},
      _joinColumns(QueryExecutionTree::getJoinColumns(*_left, *_right)),
      keepJoinColumns_{keepJoinColumns},
      sortedOutputRequired_{sortedOutputRequired} {
  AD_CORRECTNESS_CHECK(!_joinColumns.empty());

  // If `_right` contains no UNDEF in the join columns and at most one column in
  // `_left` contains UNDEF values, and that column is the last join column,
  // then a cheaper implementation can be used. The following code determines
  // whether only one join column in `_left` can contain UNDEF values and makes
  // this join column the last one.
  bool rightHasUndefColumn = false;
  size_t numUndefColumnsLeft = 0;
  ColumnIndex undefColumnLeftIndex = 0;
  for (size_t i = 0; i < _joinColumns.size(); ++i) {
    auto [leftCol, rightCol] = _joinColumns.at(i);
    auto leftIt = _left->getVariableAndInfoByColumnIndex(leftCol);
    auto rightIt = _right->getVariableAndInfoByColumnIndex(rightCol);
    if (leftIt.second.mightContainUndef_ ==
        ColumnIndexAndTypeInfo::UndefStatus::PossiblyUndefined) {
      ++numUndefColumnsLeft;
      undefColumnLeftIndex = i;
    }
    if (rightIt.second.mightContainUndef_ ==
        ColumnIndexAndTypeInfo::UndefStatus::PossiblyUndefined) {
      rightHasUndefColumn = true;
    }
  }
  if (!rightHasUndefColumn && numUndefColumnsLeft == 0) {
    implementation_ = Implementation::NoUndef;
  } else if (!rightHasUndefColumn && numUndefColumnsLeft == 1) {
    std::swap(_joinColumns.at(undefColumnLeftIndex), _joinColumns.back());
    implementation_ = Implementation::OnlyUndefInLastJoinColumnOfLeft;
  }

  // The inputs must be sorted by the join columns.
  std::tie(_left, _right) = QueryExecutionTree::createSortedTrees(
      std::move(_left), std::move(_right), _joinColumns);
}

// _____________________________________________________________________________
qlm::string OptionalJoin::getCacheKeyImpl() const {
  qlm::ostringstream os{allocator()};
  os << "OPTIONAL_JOIN\n";
  if (!keepJoinColumns_) {
    os << "Dropping join-columns\n";
  }
  os << _left->getCacheKey() << " ";
  os << "join-columns: [";
  for (size_t i = 0; i < _joinColumns.size(); i++) {
    os << _joinColumns[i][0] << (i < _joinColumns.size() - 1 ? " & " : "");
  };
  os << "]\n";
  os << "|X|\n" << _right->getCacheKey() << " ";
  os << "join-columns: [";
  for (size_t i = 0; i < _joinColumns.size(); i++) {
    os << _joinColumns[i][1] << (i < _joinColumns.size() - 1 ? " & " : "");
  };
  os << "]";
  auto cacheKey = std::move(os).str();
  // See the documentation in the header. Note that `cacheKey` does not contain
  // the `LIMIT` of this operation, which is applied to the sorted result (just
  // like the `LIMIT` of an explicit `Sort` that does not push it down).
  if (sortedOutputRequired_ && keepJoinColumns_ &&
      indexNestedLoopJoinIsPossible()) {
    return Sort::makeCacheKey(sortOrderOfMergeJoin(), cacheKey, allocator());
  }
  return cacheKey;
}

// _____________________________________________________________________________
void OptionalJoin::onLimitOffsetChanged(const LimitOffsetClause&,
                                        bool childrenAreExclusivelyOwned) {
  // Note that we use the merged `getLimitOffset()` and not the clause that was
  // passed in, which only holds the increment that was just added. The bound
  // below depends on the total limit and offset, so for nested subqueries the
  // increment alone would be too small.
  const auto& limitOffset = getLimitOffset();
  if (limitOffset._limit.has_value()) {
    std::optional<uint64_t> safeLimit = std::nullopt;
    auto limit = limitOffset._limit.value();
    auto offset = limitOffset._offset;
    // We have to be careful to not cause an overflow when adding the offset and
    // the limit.
    if (limit <= std::numeric_limits<uint64_t>::max() - offset) {
      safeLimit = limit + offset;
    }
    // If we have a limit applied, we can apply limit + offset as a limit to the
    // left side, since the result of the optional join is at least as large as
    // the left side. This can significantly speed up the query if the left side
    // is large and the limit is small. The right side is optional, so reducing
    // it can drop matches; we leave it untouched.
    applyLimitOffsetToChild(_left, LimitOffsetClause{safeLimit},
                            childrenAreExclusivelyOwned);

    // The pushdown may have un-sorted `_left`, which our join algorithms
    // require to be sorted on the join columns, so restore that order (see the
    // caution note on `Operation::applyLimitOffset`). This is cheap, as `_left`
    // now yields at most `limit + offset` rows.
    _left = QueryExecutionTree::createSortedTree(std::move(_left),
                                                 leftJoinColumns());
  }
}

// _____________________________________________________________________________
std::vector<ColumnIndex> OptionalJoin::leftJoinColumns() const {
  std::vector<ColumnIndex> result;
  result.reserve(_joinColumns.size());
  ql::ranges::transform(_joinColumns, std::back_inserter(result),
                        [](const auto& cols) { return cols[0]; });
  return result;
}

// _____________________________________________________________________________
string OptionalJoin::getDescriptor() const {
  std::string joinVars;
  for (auto [leftCol, rightCol] : _joinColumns) {
    (void)rightCol;
    const std::string& varName =
        _left->getVariableAndInfoByColumnIndex(leftCol).first.name();
    joinVars += varName + " ";
  }
  return "OptionalJoin on " + joinVars;
}

// _____________________________________________________________________________
Result OptionalJoin::computeResult(bool requestLaziness) {
  AD_LOG_DEBUG << "OptionalJoin result computation..." << endl;

  // If the right of the RootOperations is a Service, precompute the result of
  // its sibling.
  Service::precomputeSiblingResult(_left->getRootOperation(),
                                   _right->getRootOperation(), true,
                                   requestLaziness);

  // The result of the left input, if it already had to be computed to decide
  // whether the index nested loop join is suitable.
  std::shared_ptr<const Result> leftResult;
  if (indexNestedLoopJoinIsPossible()) {
    auto resultOrLeft =
        computeResultWithIndexNestedLoopJoinIfSuitable(requestLaziness);
    if (std::holds_alternative<Result>(resultOrLeft)) {
      return std::get<Result>(std::move(resultOrLeft));
    }
    leftResult =
        std::get<std::shared_ptr<const Result>>(std::move(resultOrLeft));
  }

  // We can currently use a prefiltered version if all of the following are
  // true:
  // 1. It is allowed by the `RuntimeParameters`.
  // 2. The right child is an `IndexScan`.
  // 3. There either is a single join columns, or there are 2 join columns, and
  // only the second join column in the left input can have
  //    UNDEF values.
  const bool isTwoColumnSpecialOptionalJoin =
      implementation_ == Implementation::OnlyUndefInLastJoinColumnOfLeft &&
      _joinColumns.size() == 2;
  if (getRuntimeParameter<&RuntimeParameters::prefilteredOptionalJoin_>() &&
      (_joinColumns.size() == 1 || isTwoColumnSpecialOptionalJoin)) {
    if (auto indexScan = IndexScan::getIfSupportsPrefilteredJoin(*_right)) {
      // The index nested loop join requires a `Sort` as the right child, so the
      // left input has not been computed yet.
      AD_CORRECTNESS_CHECK(leftResult == nullptr);
      return optionalJoinWithIndexScan(_left->getResult(true),
                                       std::move(indexScan), requestLaziness);
    }
  }

  IdTable idTable{getResultWidth(), getExecutionContext()->getAllocator()};

  AD_CONTRACT_CHECK(idTable.numColumns() >= _joinColumns.size() ||
                    !keepJoinColumns_);
  // The optional join implementation does only work if there's just a single
  // join column. This might be extended in the future.
  bool lazyJoinIsSupported = _joinColumns.size() == 1;

  if (leftResult == nullptr) {
    leftResult = _left->getResult(lazyJoinIsSupported);
  } else if (!lazyJoinIsSupported && !leftResult->isFullyMaterialized()) {
    ResultPrefix completeResult{*leftResult, std::numeric_limits<size_t>::max(),
                                cancellationChecker()};
    auto sortedBy = completeResult.sortedBy();
    leftResult = std::make_shared<const Result>(
        std::move(completeResult)
            .concatenateBlocks(_left->getResultWidth(), allocator(),
                               cancellationChecker()),
        std::move(sortedBy));
  }
  auto rightResult = _right->getResult(lazyJoinIsSupported);

  checkCancellation();

  AD_LOG_DEBUG << "OptionalJoin subresult computation done." << std::endl;

  if (!leftResult->isFullyMaterialized() ||
      !rightResult->isFullyMaterialized()) {
    return lazyOptionalJoin(std::move(leftResult), std::move(rightResult),
                            requestLaziness);
  }

  AD_LOG_DEBUG << "Computing optional join between results of size "
               << leftResult->idTableView().size() << " and "
               << rightResult->idTableView().size() << endl;

  optionalJoin(leftResult->idTableView(), rightResult->idTableView(),
               _joinColumns, &idTable, implementation_);

  checkCancellation();

  AD_LOG_DEBUG << "OptionalJoin result computation done." << endl;
  // If only one of the two operands has a non-empty local vocabulary, share
  // with that one (otherwise, throws an exception).
  return {std::move(idTable), sortOrderOfMergeJoin(),
          Result::getMergedLocalVocab(*leftResult, *rightResult)};
}

// _____________________________________________________________________________
VariableToColumnMap OptionalJoin::computeVariableToColumnMap() const {
  return makeVarToColMapForJoinOperation(
      _left->getVariableColumns(), _right->getVariableColumns(), _joinColumns,
      BinOpType::OptionalJoin, _left->getResultWidth(), keepJoinColumns_);
}

// _____________________________________________________________________________
size_t OptionalJoin::getResultWidth() const {
  size_t res =
      _left->getResultWidth() + _right->getResultWidth() - _joinColumns.size();
  AD_CONTRACT_CHECK(res > 0);
  if (!keepJoinColumns_) {
    res -= _joinColumns.size();
  }
  return res;
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> OptionalJoin::resultSortedOn() const {
  // Without a requirement, the order depends on the algorithm that is chosen
  // at runtime.
  if (!sortedOutputRequired_ && indexNestedLoopJoinIsPossible()) {
    return qlm::vector<ColumnIndex>{allocator()};
  }
  return sortOrderOfMergeJoin();
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> OptionalJoin::sortOrderOfMergeJoin() const {
  qlm::vector<ColumnIndex> sortedOn{allocator()};
  if (!keepJoinColumns_) {
    return sortedOn;
  }
  // The result is sorted on all join columns from the left subtree.
  for (const auto& [joinColumnLeft, joinColumnRight] : _joinColumns) {
    (void)joinColumnRight;
    sortedOn.push_back(joinColumnLeft);
  }
  return sortedOn;
}

// _____________________________________________________________________________
float OptionalJoin::getMultiplicity(size_t col) {
  if (!_multiplicitiesComputed) {
    computeSizeEstimateAndMultiplicities();
  }
  return _multiplicities[col];
}

// _____________________________________________________________________________
uint64_t OptionalJoin::getSizeEstimateBeforeLimit() {
  if (!_multiplicitiesComputed) {
    computeSizeEstimateAndMultiplicities();
  }
  return _sizeEstimate;
}

// _____________________________________________________________________________
size_t OptionalJoin::getCostEstimate() {
  if (!_costEstimate.has_value()) {
    size_t costEstimate = getSizeEstimateBeforeLimit() +
                          _left->getSizeEstimate() + _right->getSizeEstimate();
    // The optional join is about 3-7 times slower than a normal join, due to
    // its increased complexity
    costEstimate *= 4;
    // Make the join 7% more expensive per join column
    costEstimate *= (1 + (_joinColumns.size() - 1) * 0.07);

    _costEstimate =
        _left->getCostEstimate() + _right->getCostEstimate() + costEstimate;
  }
  return _costEstimate.value();
}

// _____________________________________________________________________________
void OptionalJoin::computeSizeEstimateAndMultiplicities() {
  // The number of distinct entries in the result is at most the minimum of
  // the numbers of distinc entries in all join columns.
  // The multiplicity in the result is approximated by the product of the
  // maximum of the multiplicities of each side.

  // compute the minimum number of distinct elements in the join columns
  size_t numDistinctLeft = std::numeric_limits<size_t>::max();
  size_t numDistinctRight = std::numeric_limits<size_t>::max();
  for (size_t i = 0; i < _joinColumns.size(); i++) {
    size_t dl = std::max(1.0f, _left->getSizeEstimate() /
                                   _left->getMultiplicity(_joinColumns[i][0]));
    size_t dr = std::max(1.0f, _right->getSizeEstimate() /
                                   _right->getMultiplicity(_joinColumns[i][1]));
    numDistinctLeft = std::min(numDistinctLeft, dl);
    numDistinctRight = std::min(numDistinctRight, dr);
  }
  size_t numDistinctResult = std::min(numDistinctLeft, numDistinctRight);
  // The number of distinct is at least the number of distinct in a non optional
  // column, if the other one is optional.
  numDistinctRight = std::max(numDistinctRight, numDistinctResult);

  // compute an estimate for the results multiplicity
  float multLeft = std::numeric_limits<float>::max();
  float multRight = std::numeric_limits<float>::max();
  for (size_t i = 0; i < _joinColumns.size(); i++) {
    multLeft = std::min(multLeft, _left->getMultiplicity(_joinColumns[i][0]));
    multRight =
        std::min(multRight, _right->getMultiplicity(_joinColumns[i][1]));
  }
  float multResult = multLeft * multRight;

  _sizeEstimate = _left->getSizeEstimate() * multResult;

  // Don't estimate 0 since then some parent operations
  // (in particular joins) using isKnownEmpty() will
  // will assume the size to be exactly zero
  _sizeEstimate += 1;

  // compute estimates for the multiplicities of the result columns
  _multiplicities.clear();

  auto jcolsLeft = _joinColumns | ql::views::transform(ad_utility::first);
  for (size_t i = 0; i < _left->getResultWidth(); i++) {
    float mult = _left->getMultiplicity(i) * (multResult / multLeft);
    if (keepJoinColumns_ || !ad_utility::contains(jcolsLeft, i)) {
      _multiplicities.push_back(mult);
    }
  }

  auto jcolsRight = _joinColumns | ql::views::transform(ad_utility::second);
  for (size_t i = 0; i < _right->getResultWidth(); i++) {
    if (ad_utility::contains(jcolsRight, i)) {
      continue;
    }
    float mult = _right->getMultiplicity(i) * (multResult / multRight);
    _multiplicities.push_back(mult);
  }
  _multiplicitiesComputed = true;
}

// ______________________________________________________________
auto OptionalJoin::computeImplementationFromIdTables(
    const IdTableView<0>& left, const IdTableView<0>& right,
    ql::span<const std::array<ColumnIndex, 2>> joinColumns) -> Implementation {
  auto implementation = Implementation::NoUndef;
  auto anyIsUndefined = [](auto column) {
    return ql::ranges::any_of(column, Id::isUndefinedL);
  };
  for (size_t i = 0; i < joinColumns.size(); ++i) {
    auto [leftCol, rightCol] = joinColumns[i];
    if (anyIsUndefined(right.getColumn(rightCol))) {
      return Implementation::GeneralCase;
    }
    if (anyIsUndefined(left.getColumn(leftCol))) {
      if (i == joinColumns.size() - 1) {
        implementation = Implementation::OnlyUndefInLastJoinColumnOfLeft;
      } else {
        return Implementation::GeneralCase;
      }
    }
  }
  return implementation;
}

// _____________________________________________________________________________
bool OptionalJoin::columnContainsOnlyKnowledgeGraphNodes(
    const Variable& variable) const {
  AD_CONTRACT_CHECK(getExternallyVisibleVariableColumns().contains(variable));
  // The right side only fills in the UNDEF values of a join column on the left
  // side, so it suffices to look at the left side.
  if (_left->getVariableColumnOrNullopt(variable).has_value() &&
      _right->getVariableColumnOrNullopt(variable).has_value()) {
    return _left->getRootOperation()->columnContainsOnlyKnowledgeGraphNodes(
        variable);
  }
  // For all other columns, we just delegate to the default implementation
  return Operation::columnContainsOnlyKnowledgeGraphNodes(variable);
}

// ______________________________________________________________
void OptionalJoin::optionalJoin(
    const IdTableView<0>& left, const IdTableView<0>& right,
    ql::span<const std::array<ColumnIndex, 2>> joinColumns, IdTable* result,
    Implementation implementation) {
  // check for trivial cases
  if (left.empty()) {
    return;
  }

  // If we cannot determine statically whether a cheaper implementation can
  // be chosen, we try to determine this dynamically by checking all the join
  // columns for UNDEF values.
  if (implementation == Implementation::GeneralCase) {
    implementation =
        computeImplementationFromIdTables(left, right, joinColumns);
  }

  ad_utility::JoinColumnMapping joinColumnData{
      joinColumns, left.numColumns(), right.numColumns(), keepJoinColumns_};

  IdTableView<0> joinColumnsLeft =
      left.asColumnSubsetView(joinColumnData.jcsLeft());
  IdTableView<0> joinColumnsRight =
      right.asColumnSubsetView(joinColumnData.jcsRight());

  checkCancellation();

  auto leftPermuted = left.asColumnSubsetView(joinColumnData.permutationLeft());
  auto rightPermuted =
      right.asColumnSubsetView(joinColumnData.permutationRight());

  auto lessThanBoth = ql::ranges::lexicographical_compare;

  auto rowAdder = ad_utility::AddCombinedRowToIdTable(
      joinColumns.size(), leftPermuted, rightPermuted, std::move(*result),
      cancellationHandle(), keepJoinColumns_);
  auto rowAdderOnIterators = [&]() {
    auto addRow = [&rowAdder, beginLeft = joinColumnsLeft.begin(),
                   beginRight = joinColumnsRight.begin()](const auto& itLeft,
                                                          const auto& itRight) {
      rowAdder.addRow(itLeft - beginLeft, itRight - beginRight);
    };
    auto addRows = [&rowAdder, beginLeft = joinColumnsLeft.begin(),
                    beginRight = joinColumnsRight.begin()](
                       const auto& itLeft, const auto& endLeft,
                       const auto& itRight, const auto& endRight) {
      auto getRng = [](const auto& it, const auto& end, const auto& beg) {
        return ql::views::iota(static_cast<size_t>(it - beg),
                               static_cast<size_t>(end - beg));
      };
      rowAdder.addRows(getRng(itLeft, endLeft, beginLeft),
                       getRng(itRight, endRight, beginRight));
    };
    return ad_utility::detail::RowIndexAdder{std::move(addRow),
                                             std::move(addRows)};
  }();

  auto addOptionalRow = [&rowAdder,
                         begin = joinColumnsLeft.begin()](const auto& itLeft) {
    rowAdder.addOptionalRow(itLeft - begin);
  };

  auto findUndefDispatch = [](const auto& row, auto begin, auto end,
                              bool& outOfOrder) {
    return ad_utility::findSmallerUndefRanges(row, begin, end, outOfOrder);
  };

  const size_t numOutOfOrder = [&]() {
    auto checkCancellationLambda = cancellationChecker();
    if (implementation == Implementation::OnlyUndefInLastJoinColumnOfLeft) {
      ad_utility::specialOptionalJoin(joinColumns.size(), joinColumnsLeft,
                                      joinColumnsRight, rowAdderOnIterators,
                                      addOptionalRow, checkCancellationLambda);
      return size_t{0};
    } else if (implementation == Implementation::NoUndef) {
      if (right.size() / left.size() > GALLOP_THRESHOLD) {
        ad_utility::gallopingJoin(joinColumnsLeft, joinColumnsRight,
                                  lessThanBoth, rowAdderOnIterators,
                                  addOptionalRow, checkCancellationLambda);
      } else {
        auto shouldBeZero = ad_utility::zipperJoinWithUndef(
            joinColumnsLeft, joinColumnsRight, lessThanBoth,
            rowAdderOnIterators, ad_utility::noop, ad_utility::noop,
            addOptionalRow, checkCancellationLambda);
        AD_CORRECTNESS_CHECK(shouldBeZero == size_t{0});
      }
      return size_t{0};
    } else {
      return ad_utility::zipperJoinWithUndef(
          joinColumnsLeft, joinColumnsRight, lessThanBoth, rowAdderOnIterators,
          findUndefDispatch, findUndefDispatch, addOptionalRow,
          checkCancellationLambda);
    }
  }();
  // The column order in the result is now
  // [joinColumns, non-join-columns-a, non-join-columns-b] (which makes the
  // algorithms above easier), be the order that is expected by the rest of the
  // code is [columns-a, non-join-columns-b]. Permute the columns to fix the
  // order.
  *result = std::move(rowAdder).resultTable();

  // TODO<joka921> We have two sorted ranges, a simple merge would suffice
  // (possibly even in-place), or we could even lazily pass them on to the
  // upstream operation.
  // Note: the merging only works if we don't have the arbitrary out of order
  // case.
  // TODO<joka921> We only have to do this if the sorting is required.
  if (numOutOfOrder > 0 && keepJoinColumns_) {
    std::vector<ColumnIndex> cols;
    for (size_t i = 0; i < joinColumns.size(); ++i) {
      cols.push_back(i);
    }
    checkCancellation();
    IdTableUtils::sort(*result, cols, sortConfig());
  }
  result->setColumnSubset(joinColumnData.permutationResult());
  checkCancellation();
}

// _____________________________________________________________________________
Result OptionalJoin::lazyOptionalJoin(std::shared_ptr<const Result> left,
                                      std::shared_ptr<const Result> right,
                                      bool requestLaziness) {
  // If both inputs are fully materialized, we can join them more
  // efficiently.
  AD_CONTRACT_CHECK(!left->isFullyMaterialized() ||
                    !right->isFullyMaterialized());
  // Currently only supports a single join column.
  AD_CORRECTNESS_CHECK(_joinColumns.size() == 1);
  ad_utility::JoinColumnMapping joinColMap{
      _joinColumns, _left->getResultWidth(), _right->getResultWidth(),
      keepJoinColumns_};

  auto resultPermutation = joinColMap.permutationResult();

  auto action = [this, left = std::move(left), right = std::move(right),
                 joinColMap = std::move(joinColMap)](
                    std::function<void(IdTable&, LocalVocab&)> yieldTable) {
    auto rowAdder = getRowAdderForJoin(*this, _joinColumns.size(),
                                       keepJoinColumns_, std::move(yieldTable));
    auto leftRange = resultToView(*left, joinColMap.permutationLeft());
    auto rightRange = resultToView(*right, joinColMap.permutationRight());
    std::visit(
        [&rowAdder](auto& leftBlocks, auto& rightBlocks) {
          ad_utility::zipperJoinForBlocksWithPotentialUndef(
              leftBlocks, rightBlocks, std::less{}, rowAdder, {}, {},
              ad_utility::OptionalJoinTag{});
        },
        leftRange, rightRange);
    auto localVocab = std::move(rowAdder.localVocab());
    return Result::IdTableVocabPair{std::move(rowAdder).resultTable(),
                                    std::move(localVocab)};
  };
  return createResultFromAction(requestLaziness, std::move(action),
                                sortOrderOfMergeJoin(),
                                std::move(resultPermutation));
}
// _____________________________________________________________________________
Result OptionalJoin::optionalJoinWithIndexScan(
    std::shared_ptr<const Result> left, std::shared_ptr<IndexScan> rightScan,
    bool requestLaziness) {
  // Currently only supports a single join column.
  AD_CORRECTNESS_CHECK(_joinColumns.size() == 1 ||
                       implementation_ ==
                           Implementation::OnlyUndefInLastJoinColumnOfLeft);
  ad_utility::JoinColumnMapping joinColMap{
      _joinColumns, _left->getResultWidth(), _right->getResultWidth(),
      keepJoinColumns_};

  auto resultPermutation = joinColMap.permutationResult();

  using namespace ad_utility::use_value_identity;
  auto getAction = [&](auto leftIsMaterializedV) {
    static constexpr bool leftIsMaterialized = leftIsMaterializedV;
    return [this, left = std::move(left), rightScan = std::move(rightScan),
            joinColMap = std::move(joinColMap)](
               std::function<void(IdTable&, LocalVocab&)> yieldTable) {
      auto rowAdder = getRowAdderForJoin(
          *this, _joinColumns.size(), keepJoinColumns_, std::move(yieldTable));
      auto getLeftAndRightRange = [&]<size_t numJoinCols>() {
        auto firstJoinColLeft = _joinColumns.at(0).at(0);
        if constexpr (leftIsMaterialized) {
          auto rightBlocksInternal = rightScan->lazyScanForJoinOfColumnWithScan(
              left->idTableView().getColumn(firstJoinColLeft));
          auto rightRange = convertGeneratorFromScan<numJoinCols>(
              std::move(rightBlocksInternal), *rightScan);
          auto permutationIdTable =
              ad_utility::IdTableAndFirstCols<numJoinCols, IdTableView<0>>{
                  left->idTableView().asColumnSubsetView(
                      joinColMap.permutationLeft()),
                  left->getCopyOfLocalVocab()};
          auto leftRange = std::array{std::move(permutationIdTable)};

          return std::pair{std::move(leftRange), std::move(rightRange)};
        } else {
          auto [leftJoinSide, indexScanSide] = rightScan->prefilterTables(
              left->idTables(), firstJoinColLeft, false);
          auto leftRange =
              convertGenerator<std::decay_t<decltype(leftJoinSide)>,
                               numJoinCols>(std::move(leftJoinSide),
                                            joinColMap.permutationLeft());
          auto rightRange =
              convertGenerator<std::decay_t<decltype(indexScanSide)>,
                               numJoinCols>(std::move(indexScanSide),
                                            joinColMap.permutationRight());
          return std::pair{std::move(leftRange), std::move(rightRange)};
        }
      };
      if (_joinColumns.size() == 1) {
        // Note: The `zipperJoinForBlocksWithPotentialUndef` automatically
        // switches to a more efficient implementation if there are no UNDEF
        // values in any of the inputs.
        auto [leftRange, rightRange] =
            getLeftAndRightRange.template operator()<1>();
        zipperJoinForBlocksWithPotentialUndef(
            std::move(leftRange), std::move(rightRange), std::less{}, rowAdder,
            {}, {}, ad_utility::OptionalJoinTag{});
      } else {
        AD_CORRECTNESS_CHECK(implementation_ ==
                             Implementation::OnlyUndefInLastJoinColumnOfLeft);
        auto [leftRange, rightRange] =
            getLeftAndRightRange.template operator()<2>();
        specialOptionalJoinForBlocks(
            std::move(leftRange), std::move(rightRange),
            std::integral_constant<size_t, 2>{}, rowAdder);
      }
      setScanStatusToLazilyCompleted(*rightScan);
      return std::move(rowAdder).toIdTableVocabPair();
    };
  };

  auto createResult = [&](auto isMaterialized) {
    return createResultFromAction(requestLaziness, getAction(isMaterialized),
                                  sortOrderOfMergeJoin(),
                                  std::move(resultPermutation));
  };
  return left->isFullyMaterialized() ? createResult(vi<true>)
                                     : createResult(vi<false>);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> OptionalJoin::cloneImpl() const {
  auto copy = std::make_unique<OptionalJoin>(*this);
  copy->_left = _left->clone();
  copy->_right = _right->clone();
  return copy;
}

// _____________________________________________________________________________
bool OptionalJoin::indexNestedLoopJoinIsPossible() const {
  // The algorithm avoids sorting the right side, which is only beneficial if
  // that side has to be sorted explicitly. It currently doesn't support UNDEF.
  return std::dynamic_pointer_cast<Sort>(_right->getRootOperation()) &&
         qlever::joinHelpers::joinColumnsAreAlwaysDefined(_joinColumns, _left,
                                                          _right);
}

// _____________________________________________________________________________
std::variant<Result, std::shared_ptr<const Result>>
OptionalJoin::computeResultWithIndexNestedLoopJoinIfSuitable(
    bool requestLaziness) {
  AD_CORRECTNESS_CHECK(indexNestedLoopJoinIsPossible());
  // The index nested loop join requires the left input to be fully
  // materialized. Additionally, it is only cheaper than sorting the right input
  // if the left input is not larger than the right one.
  const size_t maxNumRowsInMemory =
      getRuntimeParameter<&RuntimeParameters::sortInMemoryThreshold_>()
          .getBytes() /
      (std::max(_left->getResultWidth(), size_t{1}) *
       BYTES_PER_ID_COLUMN_ENTRY);
  const size_t maxNumRows =
      std::min(maxNumRowsInMemory, size_t{_right->getSizeEstimate()});

  auto leftResult = _left->getResult(true);
  auto useMergeJoin = [this](std::shared_ptr<const Result> left) {
    runtimeInfo().addDetail("algorithm", "merge-join");
    return std::variant<Result, std::shared_ptr<const Result>>{std::move(left)};
  };
  if (leftResult->isFullyMaterialized()) {
    if (leftResult->idTableView().numRows() > maxNumRows) {
      return useMergeJoin(std::move(leftResult));
    }
  } else {
    ResultPrefix prefix{*leftResult, maxNumRows, cancellationChecker()};
    if (!prefix.fitsIntoLimit(maxNumRows)) {
      // Don't recompute the blocks of the left input that were already read.
      return useMergeJoin(
          std::make_shared<const Result>(std::move(prefix).toLazyResult()));
    }
    auto sortedBy = prefix.sortedBy();
    leftResult = std::make_shared<const Result>(
        std::move(prefix).concatenateBlocks(_left->getResultWidth(),
                                            allocator(), cancellationChecker()),
        std::move(sortedBy));
  }

  runtimeInfo().addDetail("algorithm", "index-nested-loop-join");
  auto rightRes = computeResultSkipChild(_right->getRootOperation(), true);

  ::joinAlgorithms::indexNestedLoop::IndexNestedLoopJoin nestedLoopJoin{
      _joinColumns, std::move(leftResult), std::move(rightRes),
      cancellationHandle()};

  // This algorithm doesn't produce sorted output, so if a sorted output is
  // required, we have to sort it afterwards. The sorting can consume the
  // output lazily.
  const auto requiredSortOrder = resultSortedOn();
  const bool yieldOnce = !requestLaziness && requiredSortOrder.empty();
  auto lazyResult =
      std::move(nestedLoopJoin)
          .computeOptionalJoin(yieldOnce, getResultWidth(),
                               _right->getResultWidth(), keepJoinColumns_);
  auto unsortedResult =
      yieldOnce ? Result{ad_utility::getSingleElement(std::move(lazyResult)),
                         qlm::vector<ColumnIndex>{allocator()}}
                : Result{std::move(lazyResult),
                         qlm::vector<ColumnIndex>{allocator()}};
  if (requiredSortOrder.empty()) {
    return unsortedResult;
  }
  runtimeInfo().addDetail("sorted-result-of-index-nested-loop-join", true);
  return qlever::sortHelpers::sortResult(
      *this, std::make_shared<const Result>(std::move(unsortedResult)),
      requiredSortOrder, requestLaziness);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> OptionalJoin::makeSortedTree(
    ql::span<const ColumnIndex> sortColumns) const {
  AD_CONTRACT_CHECK(!isSortedBy(sortColumns));
  // Only an `OptionalJoin` with relaxed sort order can be sorted by enforcing
  // the order of the merge join.
  if (sortedOutputRequired_ ||
      !qlever::sortHelpers::isSortedBy(sortOrderOfMergeJoin(), sortColumns)) {
    return std::nullopt;
  }
  return ad_utility::makeExecutionTree<OptionalJoin>(
      getExecutionContext(), _left, _right, keepJoinColumns_, true);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
OptionalJoin::makeTreeWithRelaxedSortOrder() const {
  // If the result is unsorted anyway, or if only the merge join can be used,
  // relaxing the sort order has no effect.
  if (!sortedOutputRequired_ || resultSortedOn().empty() ||
      !indexNestedLoopJoinIsPossible()) {
    return std::nullopt;
  }
  return ad_utility::makeExecutionTree<OptionalJoin>(
      getExecutionContext(), _left, _right, keepJoinColumns_, false);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
OptionalJoin::makeTreeWithStrippedColumns(
    const std::set<Variable>& variables) const {
  std::set<Variable> newVariables;
  const auto* vars = &variables;
  for (const auto& [jcl, _] : _joinColumns) {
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
  auto jcls = QueryExecutionTree::getJoinColumns(*_left, *_right);
  bool keepJoinColumns = ql::ranges::any_of(jcls, [&](const auto& jcl) {
    const auto& var = _left->getVariableAndInfoByColumnIndex(jcl[0]).first;
    return ad_utility::contains(variables, var);
  });
  return ad_utility::makeExecutionTree<OptionalJoin>(
      getExecutionContext(), std::move(left), std::move(right), keepJoinColumns,
      sortedOutputRequired_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
OptionalJoin::makeTreeWithBindColumn(const parsedQuery::Bind& bind) const {
  // The `BIND` can only be pushed into the left (non-optional) child.
  //
  // NOTE: For left rows without a match, `OptionalJoin` fills all columns of
  // the right child with `UNDEF`, including a pushed-down `BIND` column,
  // instead of evaluating the `BIND` expression on the unbound input. This
  // silently changes the result for any expression that isn't `UNDEF` itself
  // on `UNDEF` input, e.g. `COALESCE`.
  return pushDownBindToChild(bind, {{_left, _right}, allocator()}, 0);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> OptionalJoin::cloneWithNewChildren(
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const {
  return std::make_unique<OptionalJoin>(
      _executionContext, std::move(children.at(0)), std::move(children.at(1)),
      keepJoinColumns_, sortedOutputRequired_);
}
