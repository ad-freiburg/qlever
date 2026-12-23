// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/operation/Distinct.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>

#include "engine/CallFixedSize.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/ColumnStrippingHelpers.h"
#ifdef QLEVER_USE_SPLIT_LAYOUT
#include "engine/idTable/splitLayout/IdColumnAlgorithms.h"
#include "util/VectorWithMemoryLimit.h"
#endif

using std::endl;
using std::string;

// _____________________________________________________________________________
size_t Distinct::getResultWidth() const { return subtree_->getResultWidth(); }

// _____________________________________________________________________________
Distinct::Distinct(QueryExecutionContext* qec,
                   std::shared_ptr<QueryExecutionTree> subtree,
                   ql::span<const ColumnIndex> keepIndices)
    : Operation{qec},
      subtree_{std::move(subtree)},
      keepIndices_{keepIndices.begin(), keepIndices.end(), allocator()} {
  AD_CORRECTNESS_CHECK(subtree_);
  subtree_ = QueryExecutionTree::createSortedTreeAnyPermutation(
      std::move(subtree_), keepIndices_);
}

// _____________________________________________________________________________
uint64_t Distinct::getSizeEstimateBeforeLimit() {
  auto size = static_cast<double>(subtree_->getSizeEstimate());
  double numDistinct = 1;
  for (ColumnIndex col : keepIndices_) {
    numDistinct *=
        std::max(1.0, size / std::max(1.0f, subtree_->getMultiplicity(col)));
    if (numDistinct >= size) {
      return subtree_->getSizeEstimate();
    }
  }
  return static_cast<uint64_t>(numDistinct);
}

// _____________________________________________________________________________
float Distinct::getMultiplicity(size_t col) {
  auto sizeOfSubtree = subtree_->getSizeEstimate();
  if (sizeOfSubtree == 0) {
    return 1.0f;
  }
  auto fraction = static_cast<float>(getSizeEstimateBeforeLimit()) /
                  static_cast<float>(sizeOfSubtree);
  return std::max(1.0f, subtree_->getMultiplicity(col) * fraction);
}

// _____________________________________________________________________________
bool Distinct::isDistinctByImpl(
    ql::span<const ColumnIndex> distinctIndices) const {
  // The result is distinct wrt `distinctIndices` iff `keepIndices_` is a subset
  // of `distinctIndices` (a superset of the deduplicated columns cannot
  // reintroduce duplicates).
  return ql::ranges::all_of(keepIndices_, [&distinctIndices](ColumnIndex col) {
    return ad_utility::contains(distinctIndices, col);
  });
}

// _____________________________________________________________________________
qlm::string Distinct::getCacheKeyImpl() const {
  return qlm::StrCat(allocator(), "DISTINCT (", subtree_->getCacheKey(), ") (",
                     qlm::StrJoin(allocator(), keepIndices_, ","), ")");
}

// _____________________________________________________________________________
string Distinct::getDescriptor() const { return "Distinct"; }

// _____________________________________________________________________________
VariableToColumnMap Distinct::computeVariableToColumnMap() const {
  return subtree_->getVariableColumns();
}

// _____________________________________________________________________________
template <size_t WIDTH>
Result::LazyResult Distinct::lazyDistinct(Result::LazyResult input,
                                          bool yieldOnce) const {
  using namespace ad_utility;
  auto getDistinctResult =
      [this,
       previousRow = std::optional<typename IdTableStatic<WIDTH>::row_type>{
           std::nullopt}](IdTable&& idTable) mutable {
        IdTable result = this->distinct<WIDTH>(std::move(idTable), previousRow);
        if (!result.empty()) {
          previousRow.emplace(result.asStaticView<WIDTH>().back());
        }
        return result;
      };

  if (yieldOnce) {
    return Result::LazyResult{lazySingleValueRange(
        [getDistinctResult,
         aggregateTable = IdTable{subtree_->getResultWidth(), allocator()},
         aggregateVocab = LocalVocab{allocator()},
         input = std::move(input)]() mutable {
          for (auto& [idTable, localVocab] : input) {
            IdTable result = getDistinctResult(std::move(idTable));
            if (!result.empty()) {
              aggregateVocab.mergeWith(std::array{std::move(localVocab)});
              aggregateTable.insertAtEnd(result);
            }
          }
          return Result::IdTableVocabPair{std::move(aggregateTable),
                                          std::move(aggregateVocab)};
        })};
  }

  return Result::LazyResult{CachingContinuableTransformInputRange(
      std::move(input), [getDistinctResult](auto& idTableAndVocab) mutable {
        IdTable result = getDistinctResult(std::move(idTableAndVocab.idTable_));
        return result.empty()
                   ? Result::IdTableLoopControl::makeContinue()
                   : Result::IdTableLoopControl::yieldValue(
                         Result::IdTableVocabPair{
                             std::move(result),
                             std::move(idTableAndVocab.localVocab_)});
      })};
}

// _____________________________________________________________________________
Result Distinct::computeResult(bool requestLaziness) {
  AD_LOG_DEBUG << "Getting sub-result for distinct result computation..."
               << endl;
  std::shared_ptr<const Result> subRes = subtree_->getResult(true);

  AD_LOG_DEBUG << "Distinct result computation..." << endl;
  size_t width = subtree_->getResultWidth();
  if (subRes->isFullyMaterialized()) {
    IdTable idTable =
        ad_utility::callFixedSizeVi(width, [&, self = this](auto width) {
          return self->outOfPlaceDistinct<width>(subRes->idTableView());
        });
    AD_LOG_DEBUG << "Distinct result computation done." << endl;
    return {std::move(idTable), resultSortedOn(),
            subRes->getSharedLocalVocab()};
  }

  auto generator =
      ad_utility::callFixedSizeVi(width, [&, self = this](auto width) {
        return self->lazyDistinct<width>(subRes->idTables(), !requestLaziness);
      });
  return requestLaziness
             ? Result{std::move(generator), resultSortedOn()}
             : Result{ad_utility::getSingleElement(std::move(generator)),
                      resultSortedOn()};
}

#ifdef QLEVER_USE_SPLIT_LAYOUT
namespace {
// Return the indices of all rows of the `table` (a table or a view) with
// `index >= 1` that differ from their predecessor row in at least one of the
// `keepIndices` columns. The comparison is performed directly on the datatype
// bytes and payload words of the split columns; only where IDs of type
// `LocalVocabIndex` are involved (those do not compare bitwise), the semantic
// `Id` comparison is used. The result is allocated with the `allocator`, and
// `checkCancellation` is called periodically.
template <typename Table, typename CheckCancellation>
ad_utility::VectorWithMemoryLimit<size_t>
indicesOfRowsThatDifferFromPredecessor(
    const Table& table, ql::span<const ColumnIndex> keepIndices,
    const ad_utility::AllocatorWithLimit<Id>& allocator,
    const CheckCancellation& checkCancellation) {
  struct ColumnArrays {
    ql::span<const Id::PayloadType> payloads_;
    ql::span<const Id::DatatypeType> datatypes_;
  };
  std::vector<ColumnArrays> columns;
  columns.reserve(keepIndices.size());
  for (ColumnIndex keepIndex : keepIndices) {
    auto column = table.getColumn(keepIndex);
    columns.push_back({column.rawPayloads(), column.rawDatatypes()});
  }

  auto rowsDiffer = [&columns](size_t a, size_t b) {
    return ql::ranges::any_of(columns, [a, b](const ColumnArrays& column) {
      return !columnBasedIdTable::splitLayout::equalIdBits(
          column.datatypes_[a], column.payloads_[a], column.datatypes_[b],
          column.payloads_[b]);
    });
  };

  ad_utility::VectorWithMemoryLimit<size_t> result{allocator};
  for (size_t i = 1; i < table.numRows(); ++i) {
    if (rowsDiffer(i, i - 1)) {
      result.push_back(i);
    }
    if ((i & ((size_t{1} << 16) - 1)) == 0) {
      checkCancellation();
    }
  }
  return result;
}
}  // namespace
#endif

// _____________________________________________________________________________
template <typename T1, typename T2>
bool Distinct::matchesRow(const T1& a, const T2& b) const {
  return ql::ranges::all_of(keepIndices_,
                            [&a, &b](ColumnIndex i) { return a[i] == b[i]; });
}

// _____________________________________________________________________________
template <size_t WIDTH>
IdTable Distinct::distinct(
    IdTable dynInput,
    std::optional<typename IdTableStatic<WIDTH>::row_type> previousRow) const {
  AD_CONTRACT_CHECK(keepIndices_.size() <= dynInput.numColumns());
  AD_LOG_DEBUG << "Distinct on " << dynInput.size() << " elements.\n";
  IdTableStatic<WIDTH> result = std::move(dynInput).toStatic<WIDTH>();

#ifdef QLEVER_USE_SPLIT_LAYOUT
  // Fast path for the split layout: compute the indices of the rows that are
  // kept with a bitwise scan, and then move the kept rows to the front, column
  // by column.
  if (result.empty()) {
    return std::move(result).toDynamic();
  }
  // The first row is kept iff it differs from the last row of the previous
  // table, all other rows are kept iff they differ from their predecessor.
  auto keptIndices = indicesOfRowsThatDifferFromPredecessor(
      result, keepIndices_, allocator(), [this]() { checkCancellation(); });
  if (!previousRow.has_value() || !matchesRow(result[0], previousRow.value())) {
    keptIndices.insert(keptIndices.begin(), 0);
  }
  checkCancellation();
  if (keptIndices.size() == result.size()) {
    // All rows are distinct, no copying is required at all.
    return std::move(result).toDynamic();
  }
  // Note: The kept indices are ascending and `keptIndices[k] >= k` always
  // holds, so the forward copy is safe.
  for (size_t c = 0; c < result.numColumns(); ++c) {
    auto column = result.getColumn(c);
    auto payloads = column.rawPayloads();
    auto datatypes = column.rawDatatypes();
    for (size_t k = 0; k < keptIndices.size(); ++k) {
      payloads[k] = payloads[keptIndices[k]];
      datatypes[k] = datatypes[keptIndices[k]];
    }
    checkCancellation();
  }
  result.resize(keptIndices.size());
  AD_LOG_DEBUG << "Distinct done.\n";
  return std::move(result).toDynamic();
#else
  // Variant of `ql::ranges::unique` that allows to skip the begin rows of
  // elements found in the previous table.
  auto begin =
      ql::ranges::find_if(result, [this, &previousRow](const auto& row) {
        // Without explicit this clang seems to
        // think the this capture is redundant.
        return !previousRow.has_value() ||
               !this->matchesRow(row, previousRow.value());
      });
  auto end = result.end();

  auto dest = result.begin();
  if (begin == dest) {
    // Optimization to avoid redundant move operations.
    begin = ql::ranges::adjacent_find(begin, end,
                                      [this](const auto& a, const auto& b) {
                                        // Without explicit this clang seems to
                                        // think the this capture is redundant.
                                        return this->matchesRow(a, b);
                                      });
    dest = begin;
    if (begin != end) {
      ++begin;
    }
  } else if (begin != end) {
    *dest = std::move(*begin);
  }

  if (begin != end) {
    while (++begin != end) {
      if (!matchesRow(*dest, *begin)) {
        *++dest = std::move(*begin);
        checkCancellation();
      }
    }
    ++dest;
  }
  checkCancellation();
  result.erase(dest, end);
  checkCancellation();

  AD_LOG_DEBUG << "Distinct done.\n";
  return std::move(result).toDynamic();
#endif
}

// _____________________________________________________________________________
template <size_t WIDTH>
IdTable Distinct::outOfPlaceDistinct(const IdTableView<0>& dynInput) const {
  AD_CONTRACT_CHECK(keepIndices_.size() <= dynInput.numColumns());
  AD_LOG_DEBUG << "Distinct on " << dynInput.size() << " elements.\n";
  auto inputView = dynInput.asStaticView<WIDTH>();
  IdTableStatic<WIDTH> output{dynInput.numColumns(), allocator()};

#ifdef QLEVER_USE_SPLIT_LAYOUT
  // Fast path for the split layout: compute the indices of the distinct rows
  // (the first row is always kept) with a bitwise scan, and then copy them to
  // the output column by column.
  if (inputView.empty()) {
    return std::move(output).toDynamic();
  }
  auto keptIndices = indicesOfRowsThatDifferFromPredecessor(
      inputView, keepIndices_, allocator(), [this]() { checkCancellation(); });
  keptIndices.insert(keptIndices.begin(), 0);
  checkCancellation();
  output.insertSubsetAtEnd(inputView, keptIndices);
  checkCancellation();
  AD_LOG_DEBUG << "Distinct done.\n";
  return std::move(output).toDynamic();
#else
  auto begin = inputView.begin();
  auto end = inputView.end();
  while (begin < end) {
    int64_t allowedOffset = std::min(end - begin, CHUNK_SIZE);
    begin = ql::ranges::unique_copy(begin, begin + allowedOffset,
                                    std::back_inserter(output),
                                    [this](const auto& a, const auto& b) {
                                      // Without explicit this clang seems to
                                      // think the this capture is redundant.
                                      return this->matchesRow(a, b);
                                    })
                .in;
    checkCancellation();
    // Skip to next unique value
    do {
      allowedOffset = std::min(end - begin, CHUNK_SIZE);
      // This can only be called when dynInput is not empty, so `begin[-1]` is
      // always valid.
      auto lastRow = begin[-1];
      begin = ql::ranges::find_if(begin, begin + allowedOffset,
                                  [this, &lastRow](const auto& row) {
                                    // Without explicit this clang seems to
                                    // think the this capture is redundant.
                                    return !this->matchesRow(row, lastRow);
                                  });
      checkCancellation();
    } while (begin != end && matchesRow(*begin, begin[-1]));
  }

  AD_LOG_DEBUG << "Distinct done.\n";
  return std::move(output).toDynamic();
#endif
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Distinct::cloneImpl() const {
  return std::make_unique<Distinct>(_executionContext, subtree_->clone(),
                                    keepIndices_);
}

// ____________________________________________________________________________
IdTable Distinct::outOfPlaceDistinctForTesting(const IdTable& input) const {
  size_t width = input.numColumns();
  return ad_utility::callFixedSizeVi(width, [&, self = this](auto width) {
    return self->outOfPlaceDistinct<width>(input.asStaticView<0>());
  });
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Distinct::makeTreeWithStrippedColumns(
    const std::set<Variable>& requestedVariables) const {
  // The subtree has to provide the requested variables and the variables that
  // the `DISTINCT` compares on (those at `keepIndices_`).
  columnStrippingHelpers::VarsRequiredFromSubtree varsRequiredFromSubtree(
      &requestedVariables);
  std::vector<const Variable*> keepVars;
  for (ColumnIndex keepIndex : keepIndices_) {
    const auto& var =
        subtree_->getVariableAndInfoByColumnIndex(keepIndex).first;
    keepVars.push_back(&var);
    varsRequiredFromSubtree.add(var);
  }

  // Strip the subtree and translate `keepIndices_` to the column indices of
  // the stripped subtree.
  auto subtree = QueryExecutionTree::makeTreeWithStrippedColumns(
      subtree_, varsRequiredFromSubtree.get());
  std::vector<ColumnIndex> newKeepIndices;
  for (const Variable* var : keepVars) {
    newKeepIndices.push_back(subtree->getVariableColumn(*var));
  }

  // The new `Distinct` also exports the compared variables that the parent did
  // not request, the helper adds a `StripColumns` operation for them.
  return columnStrippingHelpers::makeTreeWithOptionalStripOperation<Distinct>(
      getExecutionContext(), requestedVariables, std::move(subtree),
      std::move(newKeepIndices));
}
