// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold <buchhold@cs.uni-freiburg.de>, UFR
// 2023 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_SORT_H
#define QLEVER_SRC_ENGINE_OPERATION_SORT_H

#include "engine/QueryExecutionTree.h"
#include "engine/Result.h"
#include "engine/operation/Operation.h"
#include "index/LocalVocab.h"
#include "util/ContainersWithAllocator.h"

// This operation sorts an `IdTable` by the `internal` order of the IDs. This
// order is cheap to compute (just a bitwise compare of integers), but is
// different from the `semantic` order that is computed by ORDER BY. For
// example, in the internal Order `Int(0) < Int(-3)`. For details on the
// different orderings see `FoldedValueId.h` and `ValueIdComparators.h`. The
// `Sort` class has to be used when an operation requires a presorted input
// (e.g. JOIN, GROUP BY). To compute an `ORDER BY` clause at the end of the
// query processing, the `OrderBy` class from `OrderBy.h/.cpp` has to be used.
class Sort : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> subtree_;
  qlm::vector<ColumnIndex> sortColumnIndices_;
  // If `true`, this `Sort` was created from an explicit `INTERNAL SORT BY`
  // clause. In that case we deliberately do not propagate a `LIMIT`/`OFFSET`
  // to the subtree, because the user explicitly asked for the complete sorted
  // result (see `handlesLimitOffset()`).
  bool explicitSort_;

 public:
  Sort(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> subtree,
       qlm::vector<ColumnIndex> sortColumnIndices, bool explicitSort = false);

 public:
  virtual std::string getDescriptor() const override;

  virtual qlm::vector<ColumnIndex> resultSortedOn() const override {
    return sortColumnIndices_;
  }

 private:
  uint64_t getSizeEstimateBeforeLimit() override {
    return subtree_->getSizeEstimate();
  }

  void onLimitOffsetChanged(const LimitOffsetClause&,
                            bool childrenAreExclusivelyOwned) override;

 public:
  virtual float getMultiplicity(size_t col) override {
    return subtree_->getMultiplicity(col);
  }

  virtual size_t getCostEstimate() override {
    size_t size = getSizeEstimateBeforeLimit();
    size_t logSize =
        size < 4 ? 2 : static_cast<size_t>(logb(static_cast<double>(size)));
    size_t nlogn = size * logSize;
    size_t subcost = subtree_->getCostEstimate();
    // Return  at least 1, s.t. the query planner will never emit an unnecessary
    // sort of an empty `IndexScan`. This makes the testing of the query
    // planner much easier.
    return std::max<size_t>(1, nlogn + subcost);
  }

  virtual bool knownEmptyResult() override {
    return subtree_->knownEmptyResult();
  }

  // For a `Sort` with `LIMIT N`, any N rows are fine as long as they are
  // sorted: there is no user-defined order that the `LIMIT` is taken against
  // (user-facing `ORDER BY` goes through `OrderBy`, not `Sort`). So we can
  // let the subtree compute only N rows and sort those. The exception is an
  // explicit `INTERNAL SORT BY`: there the user explicitly requested the
  // complete sorted result, so we do not handle (and hence do not propagate)
  // the `LIMIT`/`OFFSET` here, but let it be applied externally on the full
  // sorted output.
  LimitOffsetHandling handlesLimitOffset() const override {
    return explicitSort_ ? LimitOffsetHandling::NONE
                         : LimitOffsetHandling::FULL;
  }

  [[nodiscard]] size_t getResultWidth() const override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{subtree_.get()}, allocator()};
  }

 public:
  std::optional<std::shared_ptr<QueryExecutionTree>> makeSortedTree(
      ql::span<const ColumnIndex> sortColumns) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  // Sort the result of the subtree using `sortHelpers::sortResult`. If the
  // actual result of the subtree is already sorted by the `sortColumnIndices_`
  // (which it might be even if its `resultSortedOn()` doesn't guarantee it),
  // it is passed through without being copied (unless it is lazy, but a fully
  // materialized result is requested).
  virtual Result computeResult(bool requestLaziness) override;

  [[nodiscard]] VariableToColumnMap computeVariableToColumnMap()
      const override {
    return subtree_->getVariableColumns();
  }

  qlm::string getCacheKeyImpl() const override;

 public:
  // Return the cache key of a `Sort` with the given `sortColumns` and a subtree
  // with the given `subtreeCacheKey` (the full cache key, including a
  // `LIMIT`). Operations that can produce a sorted result directly (see
  // `OptionalJoin`) use this, s.t. their sorted results share the cache
  // entries with an explicit `Sort` of their unsorted result.
  static qlm::string makeCacheKey(
      ql::span<const ColumnIndex> sortColumns, std::string_view subtreeCacheKey,
      const ad_utility::AllocatorWithLimit<Id>& alloc);
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_SORT_H
