// Copyright 2015 - 2026 The QLever Authors, in particular:

// 2015-2017 Björn Buchhold (buchhold@informatik.uni-freiburg.de)
// 2018-2026 Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de), UFR
// 2025 Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
// 2026 Mark Veser (mark.veser87@gmail.com)

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/Join.h"

#include "engine/operation/JoinImpl.h"

using std::string;

// _____________________________________________________________________________
Join::Join(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> t1,
           std::shared_ptr<QueryExecutionTree> t2,
           ql::span<const std::array<ColumnIndex, 2>> joinColumns,
           bool keepJoinColumn, bool allowSwappingChildrenOnlyForTesting)
    : Operation(qec),
      impl_(std::make_unique<JoinImpl>(qec, std::move(t1), std::move(t2),
                                       joinColumns, keepJoinColumn,
                                       allowSwappingChildrenOnlyForTesting)) {}

// _____________________________________________________________________________
Join::Join(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> t1,
           std::shared_ptr<QueryExecutionTree> t2, ColumnIndex t1JoinCol,
           ColumnIndex t2JoinCol, bool keepJoinColumn,
           bool allowSwappingChildrenOnlyForTesting)
    : Join(qec, std::move(t1), std::move(t2),
           std::array<std::array<ColumnIndex, 2>, 1>{{{t1JoinCol, t2JoinCol}}},
           keepJoinColumn, allowSwappingChildrenOnlyForTesting) {}

// _____________________________________________________________________________
Join::Join(QueryExecutionContext* qec, std::unique_ptr<JoinImpl>&& impl)
    : Operation(qec), impl_(std::move(impl)) {}

// _____________________________________________________________________________
Join::~Join() = default;
Join::Join(Join&&) = default;
Join& Join::operator=(Join&&) = default;

// _____________________________________________________________________________
string Join::getDescriptor() const { return impl_->getDescriptor(); }

// _____________________________________________________________________________
size_t Join::getResultWidth() const { return impl_->getResultWidth(); }

// _____________________________________________________________________________
qlm::vector<ColumnIndex> Join::resultSortedOn() const {
  return impl_->resultSortedOn();
}

// _____________________________________________________________________________
size_t Join::getCostEstimate() { return impl_->getCostEstimate(); }

// _____________________________________________________________________________
std::vector<size_t> Join::getCostEstimatesChargedForChildren() {
  return impl_->getCostEstimatesChargedForChildren();
}

// _____________________________________________________________________________
bool Join::knownEmptyResult() { return impl_->knownEmptyResult(); }

// _____________________________________________________________________________
float Join::getMultiplicity(size_t col) { return impl_->getMultiplicity(col); }

// _____________________________________________________________________________
ql::span<const std::array<ColumnIndex, 2>> Join::getJoinColumns() const {
  return impl_->getJoinColumns();
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> Join::getChildrenImpl() const {
  return impl_->getChildren();
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Join::getUpdatedQueryExecutionTreeWithPrefilterApplied(
    const std::vector<PrefilterVariablePair>& prefilters) const {
  return impl_->getUpdatedQueryExecutionTreeWithPrefilterApplied(prefilters);
}

// _____________________________________________________________________________
bool Join::columnContainsOnlyKnowledgeGraphNodes(
    const Variable& variable) const {
  return impl_->columnContainsOnlyKnowledgeGraphNodes(variable);
}

// _____________________________________________________________________________
qlm::string Join::getCacheKeyImpl() const { return impl_->getCacheKeyImpl(); }

// _____________________________________________________________________________
bool Join::isDeterministicImpl() const { return impl_->isDeterministicImpl(); }

// _____________________________________________________________________________
std::unique_ptr<Operation> Join::cloneImpl() const {
  auto ptr = std::unique_ptr<JoinImpl>{
      static_cast<JoinImpl*>(impl_->cloneImpl().release())};
  return std::make_unique<Join>(impl_->getExecutionContext(), std::move(ptr));
}

// _____________________________________________________________________________
Result Join::computeResult(bool requestLaziness) {
  return impl_->computeResult(requestLaziness);
}

// _____________________________________________________________________________
VariableToColumnMap Join::computeVariableToColumnMap() const {
  return impl_->computeVariableToColumnMap();
}

// _____________________________________________________________________________
uint64_t Join::getSizeEstimateBeforeLimit() {
  return impl_->getSizeEstimateBeforeLimit();
}

// ____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Join::makeTreeWithStrippedColumns(const std::set<Variable>& variables) const {
  return impl_->makeTreeWithStrippedColumns(variables);
}

// ____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> Join::makeTreeWithBindColumn(
    const parsedQuery::Bind& bind) const {
  return impl_->makeTreeWithBindColumn(bind);
}
