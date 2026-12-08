// Copyright 2016, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//         Florian Kramer (florian.kramer@netpun.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOIN_H

#include <variant>

#include "backports/span.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

// Forward declaration
class IndexScan;
class OptionalJoin : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> _left;
  std::shared_ptr<QueryExecutionTree> _right;

  // This `enum` keeps track of which columns in the input contain UNDEF values.
  // This is then used to choose the cheapest possible implementation.
  enum struct Implementation {
    GeneralCase,  // No special implementation possible
    NoUndef,      // None of the join columns contains UNDEF
    OnlyUndefInLastJoinColumnOfLeft
  };

  Implementation implementation_ = Implementation::GeneralCase;

  qlm::vector<std::array<ColumnIndex, 2>> _joinColumns;

  std::vector<float> _multiplicities;
  size_t _sizeEstimate = 0;
  std::optional<size_t> _costEstimate;
  bool _multiplicitiesComputed = false;

  // Specify whether the join columns should be part of the result.
  bool keepJoinColumns_ = true;

  // If `false`, the consumer of the result does not need it to be sorted (see
  // `makeTreeWithRelaxedSortOrder`), so the algorithm can be chosen at runtime
  // without regard to the order of its output. If `true` (the default), the
  // result is guaranteed to be sorted by the join columns of the left input
  // (if they are part of the result, see `keepJoinColumns_`).
  bool sortedOutputRequired_ = true;

 public:
  OptionalJoin(QueryExecutionContext* qec,
               std::shared_ptr<QueryExecutionTree> t1,
               std::shared_ptr<QueryExecutionTree> t2,
               bool keepJoinColumns = true, bool sortedOutputRequired = true);

 private:
  // If the result is sorted only because this is required (and not because
  // the only possible algorithm produces a sorted result), the cache key is
  // the cache key of a `Sort` of the result with relaxed sort order. That way,
  // an explicit `Sort` on top of an `OptionalJoin` with relaxed sort order and
  // an `OptionalJoin` that has to produce a sorted result share their cache
  // entries.
  qlm::string getCacheKeyImpl() const override;

  void onLimitOffsetChanged(const LimitOffsetClause&,
                            bool childrenAreExclusivelyOwned) override;

 public:
  // We propagate part of the `LimitOffsetClause` to the child operation to
  // potentially speed it up and save memory, but `OptionalJoin` does not
  // actually apply its own `LimitOffsetClause` to itself, this still needs to
  // be done by the `Operation` base class.
  LimitOffsetHandling handlesLimitOffset() const override {
    return LimitOffsetHandling::PARTIAL;
  }

  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  bool knownEmptyResult() override { return _left->knownEmptyResult(); }

  float getMultiplicity(size_t col) override;

 private:
  uint64_t getSizeEstimateBeforeLimit() override;

 public:
  size_t getCostEstimate() override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{_left.get(), _right.get()}, allocator()};
  }

 public:
  bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const override;

  // Joins two result tables on any number of columns, inserting the special
  // value `Id::makeUndefined()` for any entries marked as optional.
  void optionalJoin(
      const IdTableView<0>& left, const IdTableView<0>& right,
      ql::span<const std::array<ColumnIndex, 2>> joinColumns,
      IdTable* dynResult,
      Implementation implementation = Implementation::GeneralCase);

  // Joins two results on a single join column lazily, inserting the special
  // value `Id::makeUndefined()` for any entries marked as optional.
  Result lazyOptionalJoin(std::shared_ptr<const Result> left,
                          std::shared_ptr<const Result> right,
                          bool requestLaziness);

  // Compute the result for the result from the `left` subtree
  // and the `rightScan`. This function applied block prefiltering for the
  // `rightScan`. This function currently only supports single-column OPTIONAL
  // joins, or OPTIONAL joins on two columns where UNDEF values are only in the
  // last (i.e. the second) join column. The `left` and `rightScan` have to be
  // obtained from the members `_left` and `_right` respectively, as those
  // members will be used to get additional required metadata for the arguments
  // `left` and `rightScan`.
  Result optionalJoinWithIndexScan(std::shared_ptr<const Result> left,
                                   std::shared_ptr<IndexScan> rightScan,
                                   bool requestLaziness);

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  // Return `true` iff the index nested loop join (which does not require the
  // right input to be sorted, but the left input to be fully materialized, and
  // which produces an unsorted result) can be used. This depends only on the
  // structure of the tree, not on size estimates: whether it is actually used
  // is decided at runtime based on the actual size of the left input, see
  // `computeResultWithIndexNestedLoopJoinIfSuitable`.
  bool indexNestedLoopJoinIsPossible() const;

  // Return the order of the result if it is computed by a merge join (or by the
  // prefiltered join with an `IndexScan`). This is the sort order that is
  // guaranteed if `sortedOutputRequired_` is `true`.
  qlm::vector<ColumnIndex> sortOrderOfMergeJoin() const;

  // The join columns of the left input, in the order in which `_left` is
  // sorted.
  std::vector<ColumnIndex> leftJoinColumns() const;

  // Use the index nested loop join if this avoids a memory intensive sort of
  // the right input. Require `indexNestedLoopJoinIsPossible()`. Read the left
  // input until it is known whether it fits into memory (as specified by the
  // runtime parameter `sort-in-memory-threshold`) and is not larger than the
  // size estimate of the right input. If so, use the index nested loop join
  // and return its result (sorted, if `sortedOutputRequired_` is `true`).
  // Otherwise, return the (possibly partially consumed, and therefore lazy)
  // result of the left input, s.t. the caller can use it for a merge join
  // instead. The merge join can handle arbitrarily large inputs, because the
  // `Sort` of the right input can sort externally.
  std::variant<Result, std::shared_ptr<const Result>>
  computeResultWithIndexNestedLoopJoinIfSuitable(bool requestLaziness);

 public:
  std::optional<std::shared_ptr<QueryExecutionTree>> makeSortedTree(
      ql::span<const ColumnIndex> sortColumns) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithRelaxedSortOrder() const override;

 private:
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  void computeSizeEstimateAndMultiplicities();

  Result computeResult(bool requestLaziness) override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // Check which of the join columns in `left` and `right` contain UNDEF values
  // and return the appropriate `Implementation`.
  static Implementation computeImplementationFromIdTables(
      const IdTableView<0>& left, const IdTableView<0>& right,
      ql::span<const std::array<ColumnIndex, 2>>);
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOIN_H
