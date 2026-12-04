// Copyright 2018, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Florian Kramer (florian.kramer@netpun.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_MULTICOLUMNJOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_MULTICOLUMNJOIN_H

#include <array>
#include <vector>

#include "backports/span.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

class MultiColumnJoin : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> _left;
  std::shared_ptr<QueryExecutionTree> _right;

  qlm::vector<std::array<ColumnIndex, 2>> _joinColumns{allocator()};

  std::vector<float> _multiplicities;
  size_t _sizeEstimate;
  bool _multiplicitiesComputed = false;

 public:
  // `allowSwappingChildrenOnlyForTesting` should only ever be changed by tests.
  MultiColumnJoin(QueryExecutionContext* qec,
                  std::shared_ptr<QueryExecutionTree> t1,
                  std::shared_ptr<QueryExecutionTree> t2,
                  bool allowSwappingChildrenOnlyForTesting = true);

 protected:
  qlm::string getCacheKeyImpl() const override;

 public:
  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  bool knownEmptyResult() override {
    return _left->knownEmptyResult() || _right->knownEmptyResult();
  }

  float getMultiplicity(size_t col) override;

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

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
  bool columnContainsOnlyActiveGraphs(
      const Variable& variable) const override;

  /**
   * @brief Joins left and right using the column defined int joinColumns,
   *storing the resultMightBeUnsorted in resultMightBeUnsorted. R should have
   *width resultWidth (or be left vector that should have resultWidth entries).
   *This method is made public here for unit testing purposes.
   **/
  void computeMultiColumnJoin(
      const IdTableView<0>& left, const IdTableView<0>& right,
      ql::span<const std::array<ColumnIndex, 2>> joinColumns,
      IdTable* resultMightBeUnsorted);

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  Result computeResult([[maybe_unused]] bool requestLaziness) override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  void computeSizeEstimateAndMultiplicities();
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_MULTICOLUMNJOIN_H
