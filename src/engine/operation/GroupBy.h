// Copyright 2025, University of Freiburg
// Chair of Algorithms and Data Structures.
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_OPERATION_GROUPBY_H
#define QLEVER_SRC_ENGINE_OPERATION_GROUPBY_H

#include <memory>
#include <optional>
#include <vector>

#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "parser/Alias.h"
#include "util/ContainersWithAllocator.h"

// This is a class that follows the PIMPL idiom and wraps the actual
// `GroupByImpl` class. It exposes only the constructors and virtual member
// functions. Forward declaration of the impl class
class GroupByImpl;
class GroupBy : public Operation {
 public:
  // Constructors.
  GroupBy(QueryExecutionContext* qec, std::vector<Variable> groupByVariables,
          std::vector<Alias> aliases,
          std::shared_ptr<QueryExecutionTree> subtree);

  ~GroupBy() override;
  GroupBy(GroupBy&&);
  GroupBy& operator=(GroupBy&&);

  // Internal constructor used for the implementation of `clone`.
  GroupBy(QueryExecutionContext* qec, std::unique_ptr<GroupByImpl>&& impl);

  // Virtual functions inherited from the `Operation` base class.
  std::string getDescriptor() const override;
  qlm::string getCacheKeyImpl() const override;
  size_t getResultWidth() const override;
  qlm::vector<ColumnIndex> resultSortedOn() const override;
  bool knownEmptyResult() override;
  float getMultiplicity(size_t col) override;
  ad_utility::Estimate getSizeEstimateBeforeLimit() override;
  ad_utility::Estimate getCostEstimate() override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

 public:
  VariableToColumnMap computeVariableToColumnMap() const override;
  Result computeResult(bool requestLaziness) override;
  std::unique_ptr<Operation> cloneImpl() const override;
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

  // Getters for testing.
  const std::vector<Variable>& groupByVariables() const;
  const std::vector<Alias>& aliases() const;

  // Get access to the implementation. Can only be used if the (more expensive)
  // `GroupByImpl.h` header is included. Can be used to get access to internal
  // functions and data members, for example in unit tests.
  const GroupByImpl& getImpl() const;
  GroupByImpl& getImpl();

 private:
  // Delegates to the implementation's `isDeterministicImpl()`, which only
  // checks the alias expressions. The subtree is covered by
  // `Operation::isDeterministic()` via the forwarded children. Delegating to
  // the full (recursive) `isDeterministic()` of the implementation instead
  // would visit the subtree twice per nesting level, which leads to runtime
  // exponential in the number of nested `GROUP BY`s.
  [[nodiscard]] bool isDeterministicImpl() const override;

  std::unique_ptr<GroupByImpl> _impl;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_GROUPBY_H
