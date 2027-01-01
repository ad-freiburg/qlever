// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_GRAPHFILTERJOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_GRAPHFILTERJOIN_H

#include <memory>

#include "engine/operation/Operation.h"

// Join an `IndexScan` on its graph variable with a subtree that yields one
// column of distinct graphs. The join is computed by restricting the scan to
// these graphs. The result has the columns and the sort order of the scan.
//
// NOTE: A regular `Join` first has to sort the result of the scan by its graph
// column, which is expensive for a large scan and destroys its sort order.
class GraphFilterJoin : public Operation {
  // The scan and the subtree that yields the graphs.
  std::shared_ptr<QueryExecutionTree> scan_;
  std::shared_ptr<QueryExecutionTree> graphs_;
  // The index of the graph column in the result of the scan.
  ColumnIndex graphColumn_;

 public:
  // The arguments must fulfill `isApplicable` (see below).
  GraphFilterJoin(QueryExecutionContext* qec,
                  std::shared_ptr<QueryExecutionTree> scan,
                  ColumnIndex graphColumn,
                  std::shared_ptr<QueryExecutionTree> graphs);

  // Return true iff `scan` is an `IndexScan` without `LIMIT` or `OFFSET` that
  // has its graph variable in column `graphColumn`, and `graphs` yields a
  // single column of distinct values, none of which is undefined.
  static bool isApplicable(const QueryExecutionTree& scan,
                           ColumnIndex graphColumn,
                           const QueryExecutionTree& graphs);

  std::string getDescriptor() const override;
  size_t getResultWidth() const override;
  size_t getCostEstimate() override;
  float getMultiplicity(size_t col) override;
  bool knownEmptyResult() override;

 protected:
  qlm::vector<ColumnIndex> resultSortedOn() const override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;
  qlm::string getCacheKeyImpl() const override;
  uint64_t getSizeEstimateBeforeLimit() override;
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }
  std::unique_ptr<Operation> cloneImpl() const override;
  Result computeResult(bool requestLaziness) override;
  VariableToColumnMap computeVariableToColumnMap() const override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_GRAPHFILTERJOIN_H
