//   Copyright 2025, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_OPERATION_NEUTRALOPTIONAL_H
#define QLEVER_SRC_ENGINE_OPERATION_NEUTRALOPTIONAL_H

#include "engine/operation/Operation.h"

// Implement the case where an `OPTIONAL` clause is joined with the empty
// pattern. Conceptually this is the same as an optional join with the neutral
// element, but specialized and more efficient.
//
// NOTE: `NeutralOptional` does not override `makeTreeWithBindColumn`. When
// `tree_` is empty, `computeResult` fabricates a single all-`UNDEF` row, on
// which a `BIND` pushed into `tree_` would never be evaluated (e.g. a constant
// `BIND` would become `UNDEF`). Whether `tree_` is non-empty is not known at
// planning time, so the push down is refused.
class NeutralOptional : public Operation {
  std::shared_ptr<QueryExecutionTree> tree_;

 public:
  NeutralOptional(QueryExecutionContext* qec,
                  std::shared_ptr<QueryExecutionTree> tree);

 private:
  qlm::string getCacheKeyImpl() const override;
  ad_utility::Estimate getSizeEstimateBeforeLimit() override;
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }
  std::unique_ptr<Operation> cloneImpl() const override;
  Result computeResult(bool requestLaziness) override;
  VariableToColumnMap computeVariableToColumnMap() const override;

  // Return true, if `_limit` is configured in a way that will prevent the
  // neutral element from ever appearing in the result.
  bool singleRowCroppedByLimit() const;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

 public:
  std::string getDescriptor() const override;
  size_t getResultWidth() const override;
  ad_utility::Estimate getCostEstimate() override;
  float getMultiplicity(size_t col) override;
  bool knownEmptyResult() override;
  LimitOffsetHandling handlesLimitOffset() const override;
  void onLimitOffsetChanged(const LimitOffsetClause& limitOffset,
                            bool childrenAreExclusivelyOwned) override;

 protected:
  qlm::vector<ColumnIndex> resultSortedOn() const override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_NEUTRALOPTIONAL_H
