// Copyright 2025, University of Freiburg
// Chair of Algorithms and Data Structures.
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include "engine/operation/GroupBy.h"

#include "engine/operation/GroupByImpl.h"

// _____________________________________________________________________________
GroupBy::GroupBy(QueryExecutionContext* qec,
                 std::unique_ptr<GroupByImpl>&& impl)
    : Operation{qec}, _impl{std::move(impl)} {}

// _____________________________________________________________________________
GroupBy::GroupBy(QueryExecutionContext* qec,
                 std::vector<Variable> groupByVariables,
                 std::vector<Alias> aliases,
                 std::shared_ptr<QueryExecutionTree> subtree)
    : Operation{qec},
      _impl{std::make_unique<GroupByImpl>(qec, std::move(groupByVariables),
                                          std::move(aliases),
                                          std::move(subtree))} {}

// _____________________________________________________________________________
GroupBy::~GroupBy() = default;
GroupBy::GroupBy(GroupBy&&) = default;
GroupBy& GroupBy::operator=(GroupBy&&) = default;

// _____________________________________________________________________________
std::string GroupBy::getDescriptor() const { return _impl->getDescriptor(); }

// _____________________________________________________________________________
qlm::string GroupBy::getCacheKeyImpl() const {
  return _impl->getCacheKeyImpl();
}

// _____________________________________________________________________________
size_t GroupBy::getResultWidth() const { return _impl->getResultWidth(); }

// _____________________________________________________________________________
qlm::vector<ColumnIndex> GroupBy::resultSortedOn() const {
  return _impl->resultSortedOn();
}

// _____________________________________________________________________________
bool GroupBy::knownEmptyResult() { return _impl->knownEmptyResult(); }

// _____________________________________________________________________________
float GroupBy::getMultiplicity(size_t col) {
  return _impl->getMultiplicity(col);
}

// _____________________________________________________________________________
ad_utility::Estimate GroupBy::getSizeEstimateBeforeLimit() {
  return _impl->getSizeEstimateBeforeLimit();
}

// _____________________________________________________________________________
ad_utility::Estimate GroupBy::getCostEstimate() {
  return _impl->getCostEstimate();
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> GroupBy::getChildrenImpl() const {
  return _impl->getChildren();
}

// _____________________________________________________________________________
VariableToColumnMap GroupBy::computeVariableToColumnMap() const {
  return _impl->computeVariableToColumnMap();
}

// _____________________________________________________________________________
Result GroupBy::computeResult(bool requestLaziness) {
  return _impl->computeResult(requestLaziness);
}

// _____________________________________________________________________________
const std::vector<Variable>& GroupBy::groupByVariables() const {
  return _impl->groupByVariables();
}

// _____________________________________________________________________________
const std::vector<Alias>& GroupBy::aliases() const { return _impl->aliases(); }

// _____________________________________________________________________________
bool GroupBy::isDeterministicImpl() const {
  return _impl->isDeterministicImpl();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> GroupBy::cloneImpl() const {
  // We need to return a `unique_ptr<GroupBy>` to let the unit tests for `clone`
  // pass and to make `GroupByImpl` a true hidden implementation.
  auto ptr = std::unique_ptr<GroupByImpl>{
      static_cast<GroupByImpl*>(_impl->cloneImpl().release())};
  return std::make_unique<GroupBy>(_impl->getExecutionContext(),
                                   std::move(ptr));
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
GroupBy::makeTreeWithStrippedColumns(
    const std::set<Variable>& requestedVariables) const {
  return _impl->makeTreeWithStrippedColumns(requestedVariables);
}

// _____________________________________________________________________________
const GroupByImpl& GroupBy::getImpl() const { return *_impl; }

// _____________________________________________________________________________
GroupByImpl& GroupBy::getImpl() { return *_impl; }
