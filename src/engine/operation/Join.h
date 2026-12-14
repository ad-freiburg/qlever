// Copyright 2015 - 2026 The QLever Authors, in particular:

// 2015-2017 Björn Buchhold (buchhold@informatik.uni-freiburg.de)
// 2018-2026 Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de), UFR
// 2026 Mark Veser (mark.veser87@gmail.com)

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_JOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_JOIN_H

#include <array>
#include <memory>

#include "backports/span.h"

// `Join` adds no members beyond the Pimpl handle, so all dependencies are
// pulled in transitively via the `Operation` base class.
#include "engine/operation/Operation.h"

// This `Operation` implements ordinary joins on one or more join columns. It is
// implemented via the Pimpl idiom; for details see `JoinImpl.h`.

// Forward declaration of the impl class.
class JoinImpl;
class Join : public Operation {
 public:
  // Join `t1` and `t2` on the given `joinColumns`, which are pairs of
  // `(columnOfT1, columnOfT2)`. For more than one join column, these have to
  // be all the columns of common variables of `t1` and `t2`.
  // `keepJoinColumn == false` is currently only supported for a single join
  // column.
  // `allowSwappingChildrenOnlyForTesting` should only ever be changed by tests.
  Join(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> t1,
       std::shared_ptr<QueryExecutionTree> t2,
       ql::span<const std::array<ColumnIndex, 2>> joinColumns,
       bool keepJoinColumn = true,
       bool allowSwappingChildrenOnlyForTesting = true);

  // Convenience constructor for a join on a single join column.
  Join(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> t1,
       std::shared_ptr<QueryExecutionTree> t2, ColumnIndex t1JoinCol,
       ColumnIndex t2JoinCol, bool keepJoinColumn = true,
       bool allowSwappingChildrenOnlyForTesting = true);

  // Internal constructor used for the implementation of `clone`.
  Join(QueryExecutionContext* qec, std::unique_ptr<JoinImpl>&& impl);

  // Destructor and move operators.
  ~Join() override;
  Join(Join&&);
  Join& operator=(Join&&);

  // Virtual functions inherited from the 'Operation' base class.
  std::string getDescriptor() const override;
  size_t getResultWidth() const override;
  qlm::vector<ColumnIndex> resultSortedOn() const override;
  size_t getCostEstimate() override;
  std::vector<size_t> getCostEstimatesChargedForChildren() override;
  bool knownEmptyResult() override;
  float getMultiplicity(size_t col) override;

  // Return the join columns as pairs `(leftColumn, rightColumn)`, where left
  // and right refer to the order of the children in `getChildren()`.
  ql::span<const std::array<ColumnIndex, 2>> getJoinColumns() const;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

 public:
  // Forward prefilters to the children. This is an inner join, so a
  // (conservative) prefilter on a child's variable only removes rows whose
  // value can never satisfy the downstream filter; the join rows built from
  // them would be removed by that filter as well.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithPrefilterApplied(
      const std::vector<PrefilterVariablePair>& prefilters) const override;
  bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const override;
  qlm::string getCacheKeyImpl() const override;
  std::unique_ptr<Operation> cloneImpl() const override;
  Result computeResult(bool requestLaziness) override;

 private:
  std::unique_ptr<JoinImpl> impl_;

  // Delegate to the `isDeterministicImpl()` of the implementation only. The
  // subtree is covered by `Operation::isDeterministic()` via the forwarded
  // children, see the comment in `GroupBy.h`.
  [[nodiscard]] bool isDeterministicImpl() const override;
  VariableToColumnMap computeVariableToColumnMap() const override;
  uint64_t getSizeEstimateBeforeLimit() override;

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_JOIN_H
