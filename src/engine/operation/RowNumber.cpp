// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/RowNumber.h"

#include <absl/strings/str_cat.h>

#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

#include "backports/algorithm.h"
#include "engine/QueryExecutionTree.h"

// _____________________________________________________________________________
RowNumber::RowNumber(QueryExecutionContext* qec,
                     std::shared_ptr<QueryExecutionTree> child,
                     Variable rowNumberVariable, int64_t offset)
    : RowNumber{qec, std::move(child), std::move(rowNumberVariable), offset,
                qlm::vector<ColumnIndex>{qec->getAllocator()}} {}

// _____________________________________________________________________________
RowNumber::RowNumber(QueryExecutionContext* qec,
                     std::shared_ptr<QueryExecutionTree> child,
                     Variable rowNumberVariable, int64_t offset,
                     qlm::vector<ColumnIndex> sortedOn)
    : Operation{qec},
      child_{std::move(child)},
      rowNumberVariable_{std::move(rowNumberVariable)},
      offset_{offset},
      sortedOn_{std::move(sortedOn)} {
  // Negative row numbers would break the sorting by the row number column,
  // because `Id`s of integers are compared by their bits.
  AD_CONTRACT_CHECK(offset_ >= 0);

  // The row number variable must not shadow a variable of the child.
  AD_CONTRACT_CHECK(!child_->getVariableColumns().contains(rowNumberVariable_));

  // By default, sort by the row number column and then by the sort columns of
  // the child.
  //
  // NOTE: The row number column is unique and the child's order is preserved,
  // so the result is sorted by every column sequence that starts with the row
  // number column, and also by the sort columns of the child alone. Since
  // `resultSortedOn` can only express a single one of these orders, we report
  // the one that keeps the most information and let `makeSortedTree` provide
  // the other orders that start with the row number column for free.
  if (sortedOn_.empty()) {
    sortedOn_.push_back(0);
    for (auto col : child_->resultSortedOn()) {
      sortedOn_.push_back(col + 1);
    }
  }
  AD_CONTRACT_CHECK(sortedOn_[0] == 0);
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> RowNumber::getChildrenImpl() const {
  return {{child_.get()}, allocator()};
}

// _____________________________________________________________________________
qlm::string RowNumber::getCacheKeyImpl() const {
  // The `sortedOn_` columns are not part of the key, because they don't change
  // the result. However, the row numbers depend on the order of the rows of the
  // child, so the columns by which the child is sorted are part of the key, in
  // case two children with the same cache key are sorted differently.
  auto key = qlm::StrCat(allocator(), "ROW NUMBER (offset ", offset_,
                         ") child sorted on:");
  for (auto col : child_->resultSortedOn()) {
    qlm::StrAppend(&key, " ", col);
  }
  qlm::StrAppend(&key, " ", child_->getCacheKey());
  return key;
}

// _____________________________________________________________________________
std::string RowNumber::getDescriptor() const {
  return absl::StrCat("RowNumber ", rowNumberVariable_.name());
}

// _____________________________________________________________________________
size_t RowNumber::getResultWidth() const {
  return child_->getResultWidth() + 1;
}

// _____________________________________________________________________________
size_t RowNumber::getCostEstimate() {
  return child_->getCostEstimate() + child_->getSizeEstimate();
}

// _____________________________________________________________________________
uint64_t RowNumber::getSizeEstimateBeforeLimit() {
  return child_->getSizeEstimate();
}

// _____________________________________________________________________________
float RowNumber::getMultiplicity(size_t col) {
  return col == 0 ? 1.0f : child_->getMultiplicity(col - 1);
}

// _____________________________________________________________________________
bool RowNumber::knownEmptyResult() { return child_->knownEmptyResult(); }

// _____________________________________________________________________________
std::unique_ptr<Operation> RowNumber::cloneImpl() const {
  return std::make_unique<RowNumber>(getExecutionContext(), child_->clone(),
                                     rowNumberVariable_, offset_, sortedOn_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> RowNumber::makeSortedTree(
    ql::span<const ColumnIndex> sortColumns) const {
  // Any order that starts with the row number column is already satisfied
  // (the row numbers are unique and ascending, so there are no ties to be
  // broken by the remaining columns, regardless of the order of the child).
  AD_CONTRACT_CHECK(!isSortedBy(sortColumns));
  if (sortColumns[0] != 0) {
    return std::nullopt;
  }
  return ad_utility::makeExecutionTree<RowNumber>(
      getExecutionContext(), child_, rowNumberVariable_, offset_,
      qlm::vector<ColumnIndex>{sortColumns.begin(), sortColumns.end(),
                               allocator()});
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> RowNumber::resultSortedOn() const { return sortedOn_; }

// _____________________________________________________________________________
VariableToColumnMap RowNumber::computeVariableToColumnMap() const {
  // Shift the columns of the child by one to make room for the row number
  // column.
  auto varToCol = child_->getVariableColumns();
  for (auto& [variable, info] : varToCol) {
    ++info.columnIndex_;
  }
  varToCol[rowNumberVariable_] = makeAlwaysDefinedColumn(0);
  return varToCol;
}

// _____________________________________________________________________________
Result RowNumber::computeResult(bool requestLaziness) {
  auto childResult = child_->getResult(requestLaziness);

  // Append a column with the consecutive row numbers starting at `offset_` to
  // an `IdTable` and move it to the front. The next row number persists between
  // the calls (for the blocks of a lazy result). Throw if a row number exceeds
  // the range of integer `Id`s (it would wrap around and break the sort order).
  //
  // NOTE: The next row number is unsigned, because it is incremented once more
  // after the last row number, which may be `Id::maxInt` (the largest `int64_t`
  // with the split layout, where the increment would overflow).
  std::vector<ColumnIndex> permutation(getResultWidth());
  permutation[0] = permutation.size() - 1;
  std::iota(permutation.begin() + 1, permutation.end(), 0);
  auto addRowNumbers = [permutation = std::move(permutation),
                        nextRowNumber = static_cast<uint64_t>(offset_)](
                           IdTable& idTable) mutable {
    // The first condition only holds for an `<offset>` beyond the range of
    // integer `Id`s (after a block the next row number is at most
    // `maxInt + 1`).
    static constexpr auto maxInt = static_cast<uint64_t>(Id::maxInt);
    if (nextRowNumber > maxInt + 1 ||
        idTable.numRows() > maxInt + 1 - nextRowNumber) {
      throw std::runtime_error(absl::StrCat(
          "The row numbers of a row number SERVICE exceed the maximum integer "
          "value ",
          Id::maxInt, ", choose a smaller `<offset>`"));
    }
    idTable.addEmptyColumn();
    ql::ranges::generate(
        idTable.getColumn(idTable.numColumns() - 1), [&nextRowNumber]() {
          return Id::makeFromInt(static_cast<int64_t>(nextRowNumber++));
        });
    idTable.setColumnSubset(permutation);
  };

  // Number a copy of the materialized result.
  if (childResult->isFullyMaterialized()) {
    IdTable idTable = childResult->cloneIdTable(cancellationChecker());
    addRowNumbers(idTable);
    return {std::move(idTable), resultSortedOn(),
            childResult->getSharedLocalVocab()};
  }

  // Number the blocks of the lazy result one after the other.
  return {Result::LazyResult{ad_utility::CachingTransformInputRange(
              childResult->idTables(),
              [addRowNumbers =
                   std::move(addRowNumbers)](auto& tableAndVocab) mutable {
                addRowNumbers(tableAndVocab.idTable_);
                return std::move(tableAndVocab);
              })},
          resultSortedOn()};
}
