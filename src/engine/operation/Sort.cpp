// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold <buchhold@cs.uni-freiburg.de>, UFR
// 2023 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/Sort.h"

#include "engine/QueryExecutionTree.h"
#include "engine/SortHelpers.h"
#include "engine/operation/ColumnStrippingHelpers.h"
#include "engine/operation/OrderBy.h"

using namespace qlever;

// _____________________________________________________________________________
size_t Sort::getResultWidth() const { return subtree_->getResultWidth(); }

// _____________________________________________________________________________
Sort::Sort(QueryExecutionContext* qec,
           std::shared_ptr<QueryExecutionTree> subtree,
           qlm::vector<ColumnIndex> sortColumnIndices, bool explicitSort)
    : Operation{qec},
      subtree_{std::move(subtree)},
      sortColumnIndices_{std::move(sortColumnIndices)},
      explicitSort_{explicitSort} {}

namespace {
// Return true iff the `tree` contains an `OrderBy`.
bool containsOrderBy(const QueryExecutionTree& tree) {
  const auto& operation = *tree.getRootOperation();
  if (dynamic_cast<const OrderBy*>(&operation) != nullptr) {
    return true;
  }
  return ql::ranges::any_of(
      operation.getChildren(),
      [](const QueryExecutionTree* child) { return containsOrderBy(*child); });
}
}  // namespace

// _____________________________________________________________________________
qlm::string Sort::getCacheKeyImpl() const {
  // Usually, a `Sort` only changes the order of the rows, which is not part of
  // the cache key (see `QueryCacheKey`). There are two exceptions, in which the
  // sort columns are part of the key:
  //
  // 1. With a `LIMIT` or `OFFSET`, the sort columns determine which rows are
  // part of the result.
  //
  // 2. The order of the rows of an `OrderBy` is not expressed by its
  // `resultSortedOn()` (which is empty), but it is part of its result (for
  // example, for the `LIMIT` of the query or for a `RowNumber`). The result
  // of this `Sort` must therefore never be used for an `OrderBy` (or for an
  // operation above it that keeps its order) with the same cache key. For
  // simplicity, this also applies if the order of the `OrderBy` is not kept.
  if (!getLimitOffset().isUnconstrained() || containsOrderBy(*subtree_)) {
    return sortHelpers::makeSortCacheKey(sortColumnIndices_,
                                         subtree_->getCacheKey(), allocator());
  }
  return subtree_->getCacheKey();
}

// _____________________________________________________________________________
std::string Sort::getDescriptor() const {
  std::string orderByVars;
  const auto& varCols = subtree_->getVariableColumns();
  for (auto sortColumn : sortColumnIndices_) {
    for (const auto& [var, varIndex] : varCols) {
      if (sortColumn == varIndex.columnIndex_) {
        orderByVars += " " + var.name();
      }
    }
  }

  return "Sort (internal order) on" + orderByVars;
}

// _____________________________________________________________________________
void Sort::onLimitOffsetChanged(const LimitOffsetClause& limitOffset,
                                bool childrenAreExclusivelyOwned) {
  // For an explicit `INTERNAL SORT BY` we deliberately keep the complete sorted
  // result and let the `LIMIT`/`OFFSET` be applied externally (see
  // `handlesLimitOffset()`), so we must not push it down to the subtree.
  if (explicitSort_) {
    return;
  }
  applyLimitOffsetToChild(subtree_, limitOffset, childrenAreExclusivelyOwned);
}

// _____________________________________________________________________________
Result Sort::computeResult(bool requestLaziness) {
  // Skip the `Sort`s without `LIMIT` and `OFFSET` directly below this `Sort`,
  // because they only reorder the rows that this `Sort` reorders again. This is
  // also required to avoid a deadlock: such a `Sort` has the same cache key as
  // this `Sort` (see `QueryCacheKey`), so its request for its input below would
  // wait for the request of this `Sort` for its input to finish.
  std::shared_ptr<QueryExecutionTree> subtree = subtree_;
  std::vector<Sort*> skippedSorts;
  for (;;) {
    auto* sort = dynamic_cast<Sort*>(subtree->getRootOperation().get());
    if (sort == nullptr || !sort->getLimitOffset().isUnconstrained()) {
      break;
    }
    skippedSorts.push_back(sort);
    subtree = sort->subtree_;
  }
  // Always request lazy input to avoid premature materialization. The input is
  // reordered anyway, so it can also be read from a cached result of the
  // subtree in a different sort order.
  std::shared_ptr<const Result> input =
      subtree->getResult(true, RequiredSortOrder::ANY);
  for (Sort* sort : skippedSorts) {
    sort->updateRuntimeInformationWhenOptimizedOut(
        {sort->subtree_->getRootOperation()->getRuntimeInfoPointer()});
  }
  return sortHelpers::sortResult(*this, std::move(input), sortColumnIndices_,
                                 requestLaziness);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> Sort::makeSortedTree(
    ql::span<const ColumnIndex> sortColumns) const {
  AD_CONTRACT_CHECK(!isSortedBy(sortColumns));
  // For an explicit `INTERNAL SORT BY` with a `LIMIT`/`OFFSET` the sort order
  // determines which rows are part of the result, so we must not replace it by
  // a different one:
  //
  //   SELECT * {
  //     { SELECT * { ?x <p> ?y . ?y <q> ?z }
  //       INTERNAL SORT BY ?z LIMIT 5 OFFSET 7 }
  //     ?x <r> ?w
  //   }
  //
  // The subquery uses the cheap `INTERNAL SORT BY ?z` (instead of an
  // `ORDER BY`) to obtain a deterministic subset. The outer join needs `?x`
  // order, but sorting by `?x` instead of `?z` would change which 5 rows
  // survive. We therefore return `std::nullopt`, such that a second `Sort` (on
  // `?x`) is stacked on top of this one (on `?z`). Without a `LIMIT`/`OFFSET`
  // the sort order is not observable, because the result is re-sorted anyway.
  if (explicitSort_ && !getLimitOffset().isUnconstrained()) {
    return std::nullopt;
  }
  AD_LOG_DEBUG
      << "Tried to re-sort a subtree that is already sorted by `Sort` with a "
         "different sort order. This indicates a flaw during query planning."
      << std::endl;
  return ad_utility::makeExecutionTree<Sort>(
      _executionContext, subtree_,
      qlm::vector<ColumnIndex>{sortColumns.begin(), sortColumns.end(),
                               allocator()},
      explicitSort_);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Sort::cloneImpl() const {
  return std::make_unique<Sort>(_executionContext, subtree_->clone(),
                                sortColumnIndices_, explicitSort_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Sort::makeTreeWithStrippedColumns(
    const std::set<Variable>& requestedVariables) const {
  // The subtree must provide the `requestedVariables` and the variables that
  // `Sort` sorts by (those at `sortColumnIndices_`).
  std::vector<const Variable*> sortVars;
  columnStrippingHelpers::VarsRequiredFromSubtree varsRequiredFromSubtree(
      &requestedVariables);
  for (const auto& sortIndex : sortColumnIndices_) {
    const auto& var =
        subtree_->getVariableAndInfoByColumnIndex(sortIndex).first;
    sortVars.push_back(&var);
    varsRequiredFromSubtree.add(var);
  }

  // Strip the subtree and translate `sortColumnIndices_` to the column indices
  // of the stripped subtree.
  auto subtree = QueryExecutionTree::makeTreeWithStrippedColumns(
      subtree_, varsRequiredFromSubtree.get());
  qlm::vector<ColumnIndex> sortColumnIndices{allocator()};
  for (const auto& var : sortVars) {
    sortColumnIndices.push_back(subtree->getVariableColumn(*var));
  }

  // The new `Sort` also exports the variables it sorts by that the parent did
  // not request. The helper adds a `StripColumns` operation for them.
  return columnStrippingHelpers::makeTreeWithOptionalStripOperation<Sort>(
      getExecutionContext(), requestedVariables, std::move(subtree),
      std::move(sortColumnIndices), explicitSort_);
}
