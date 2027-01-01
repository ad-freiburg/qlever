//  Copyright 2020, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_OPERATION_BIND_H
#define QLEVER_SRC_ENGINE_OPERATION_BIND_H

#include "engine/operation/Operation.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "parser/ParsedQuery.h"
#include "util/ContainersWithAllocator.h"

// BIND operation.
class Bind : public Operation {
 public:
  static constexpr size_t CHUNK_SIZE = 10'000;

  // ____________________________________________________________________________
  Bind(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> subtree,
       parsedQuery::Bind b);

 private:
  std::shared_ptr<QueryExecutionTree> _subtree;
  parsedQuery::Bind _bind;
  // For the documentation of the overridden members, see Operation.h
 protected:
  [[nodiscard]] qlm::string getCacheKeyImpl() const override;

 public:
  const parsedQuery::Bind& bind() const { return _bind; }
  [[nodiscard]] std::string getDescriptor() const override;
  [[nodiscard]] size_t getResultWidth() const override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

 public:
  size_t getCostEstimate() override;
  LimitOffsetHandling handlesLimitOffset() const override;
  void onLimitOffsetChanged(const LimitOffsetClause& limitOffset,
                            bool childrenAreExclusivelyOwned) override;

  // `BIND` needs to be able to push down other `BIND`s if the query contains
  // multiple `BIND`s of which only some can be rewritten.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  // A `BIND` that only renames a variable, e.g. `BIND(?x AS ?y)`, keeps the
  // guarantee of the renamed variable. The query planner uses such a `BIND`
  // for the graph variable of a subquery inside a `GRAPH ?var {...}` clause.
  bool columnContainsOnlyActiveGraphs(const Variable& variable) const override;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override;
  std::unique_ptr<Operation> cloneImpl() const override;
  uint64_t getSizeEstimateBeforeLimit() override;

 public:
  float getMultiplicity(size_t col) override;
  bool knownEmptyResult() override;
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

 protected:
  [[nodiscard]] qlm::vector<ColumnIndex> resultSortedOn() const override;

 private:
  Result computeResult(bool requestLaziness) override;

  static IdTable cloneSubView(const IdTableView<0>& idTable,
                              const std::pair<size_t, size_t>& subrange);

  // Implementation for the binding of arbitrary expressions.
  IdTable computeExpressionBind(
      LocalVocab* localVocab, IdTable idTable,
      const sparqlExpression::SparqlExpression* expression) const;

  [[nodiscard]] VariableToColumnMap computeVariableToColumnMap() const override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_BIND_H
