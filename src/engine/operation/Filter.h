// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author:
//   2015-2017 Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//   2020-     Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_FILTER_H
#define QLEVER_SRC_ENGINE_OPERATION_FILTER_H

#include <utility>
#include <vector>

#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

class Filter : public Operation {
  using PrefilterVariablePair = sparqlExpression::PrefilterExprVariablePair;

 private:
  std::shared_ptr<QueryExecutionTree> _subtree;
  sparqlExpression::SparqlExpressionPimpl _expression;

 public:
  size_t getResultWidth() const override;

 public:
  // If `prefilterSubtree` is false, the prefilters of the `expression` are not
  // applied to the `subtree`, because the caller already did that (see
  // `QueryPlanner::applyPrefiltersToIndexScans`).
  Filter(QueryExecutionContext* qec,
         std::shared_ptr<QueryExecutionTree> subtree,
         sparqlExpression::SparqlExpressionPimpl expression,
         bool prefilterSubtree = true);

 private:
  qlm::string getCacheKeyImpl() const override;

 public:
  std::string getDescriptor() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return _subtree->resultSortedOn();
  }

 private:
  uint64_t getSizeEstimateBeforeLimit() override;

 public:
  size_t getCostEstimate() override;

  std::shared_ptr<QueryExecutionTree> getSubtree() const { return _subtree; }

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{_subtree.get()}, allocator()};
  }

 public:
  bool knownEmptyResult() override { return _subtree->knownEmptyResult(); }

  float getMultiplicity(size_t col) override {
    return _subtree->getMultiplicity(col);
  }

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;

  // Pass the facts of a FILTER above this one on to the `subtree_`. Two
  // FILTERs keep the same rows in either order, so this is always correct.
  // Return a copy of this FILTER on the updated subtree, or `std::nullopt` if
  // the subtree does not change.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithFilterFactsApplied(
      const std::vector<filterFacts::Conjunct>& conjuncts) const override;

  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override;

  std::unique_ptr<Operation> cloneImpl() const override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // The method is directly invoked with the construction of this `Filter`
  // object. Its implementation retrieves <PrefilterExpression, Variable> pairs
  // from the corresponding `SparqlExpression` and uses them to call
  // `QueryExecutionTree::getUpdatedQueryExecutionTreeWithPrefilterApplied()` on
  // the `subtree_`. If necessary the `QueryExecutionTree` for this entity will
  // be updated.
  void setPrefilterExpressionForChildren();

  // Offer the facts of this FILTER (see `filterFacts::canonicalize`) to the
  // `subtree_`, so that it can skip work. If the subtree uses them, it is
  // replaced by its updated version. The FILTER itself stays unchanged.
  void setFilterFactsForChildren();

  Result computeResult(bool requestLaziness) override;

  // Perform the actual filter operation of the data provided.
  CPP_template(int WIDTH, typename Table)(requires IdTableLike<Table>)
  void computeFilterImpl(IdTable& dynamicResultTable, Table&& input,
                         qlm::vector<ColumnIndex> sortedBy) const;

  // Run `computeFilterImpl` on the provided IdTable.
  CPP_template(typename Table)(requires IdTableLike<Table>)
  IdTable
      filterIdTable(qlm::vector<ColumnIndex> sortedBy, Table&& idTable) const;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_FILTER_H
