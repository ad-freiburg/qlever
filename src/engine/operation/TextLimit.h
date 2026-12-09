//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Nick Göckel <nick.goeckel@students.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_OPERATION_TEXTLIMIT_H
#define QLEVER_SRC_ENGINE_OPERATION_TEXTLIMIT_H

#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

// This class implements the TextLimit operation. It limits the number of texts
// that are returned for each unique entity combination. The texts are selected
// based on the score columns.
// Note that this does not mean that the result will only have n entries for
// each entity combination (where n is the limit). It will have n texts for each
// entity combination. But there can be multiple entries with the same entities
// and text.
class TextLimit : public Operation {
 private:
  const size_t limit_;
  std::shared_ptr<QueryExecutionTree> child_;
  const ColumnIndex textRecordColumn_;
  const qlm::vector<ColumnIndex> entityColumns_;
  const qlm::vector<ColumnIndex> scoreColumns_;

 public:
  TextLimit(QueryExecutionContext* qec, const size_t limit,
            std::shared_ptr<QueryExecutionTree> child,
            const ColumnIndex& textRecordColumn,
            ql::span<const ColumnIndex> entityColumns,
            ql::span<const ColumnIndex> scoreColumns);

  ~TextLimit() override = default;

  qlm::string getCacheKeyImpl() const override;

  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  ad_utility::Estimate getCostEstimate() override;

  size_t getTextLimit() const { return limit_; }

  Variable getTextRecordVariable() const;

  std::vector<Variable> getEntityVariables() const;

  std::vector<Variable> getScoreVariables() const;

  ad_utility::Estimate getSizeEstimateBeforeLimit() override;

  float getMultiplicity(size_t col) override {
    return child_->getMultiplicity(col);
  }

  bool knownEmptyResult() override {
    return limit_ == 0 || child_->knownEmptyResult();
  }

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  VariableToColumnMap computeVariableToColumnMap() const override;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  Result computeResult([[maybe_unused]] bool requestLaziness) override;

  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{child_.get()}, allocator()};
  }
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_TEXTLIMIT_H
