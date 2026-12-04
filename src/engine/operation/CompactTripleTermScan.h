// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Prashanth Premakumar <prashanthp0703@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_COMPACTTRIPLETERMSCAN_H
#define QLEVER_SRC_ENGINE_OPERATION_COMPACTTRIPLETERMSCAN_H

#include <array>
#include <optional>

#include "engine/operation/Operation.h"
#include "parser/TripleComponent.h"

// Scan the compact dictionary for a pattern's components and return the term
// ID used by the report link. Columns are ordered by first occurrence in SPO.
class CompactTripleTermScan final : public Operation {
 public:
  // Resolve the fixed components and determine how many entries to scan.
  CompactTripleTermScan(QueryExecutionContext* qec,
                        const std::array<TripleComponent, 3>& components,
                        const Variable& termVariable);

  // Identify the pattern, including its variable names and repeated positions.
  qlm::string getCacheKeyImpl() const override;

  // Name this operation in the execution plan.
  std::string getDescriptor() const override;

  // Count the distinct component variables and the term ID column.
  size_t getResultWidth() const override;

  // Estimate the cost by the number of candidate dictionary entries.
  size_t getCostEstimate() override;

  // Return the lookup range size before filtering components not in its key.
  uint64_t getSizeEstimateBeforeLimit() override;

  // Use one as the multiplicity estimate in the absence of statistics.
  float getMultiplicity(size_t) override;

  // A missing fixed component or an empty range guarantees an empty result.
  bool knownEmptyResult() override;

  // Copy the resolved pattern and range without scanning the dictionary.
  std::unique_ptr<Operation> cloneImpl() const override;

  // The term IDs are returned in dictionary offset order.
  qlm::vector<ColumnIndex> resultSortedOn() const override;

  // Repeated variables share one always-defined column.
  VariableToColumnMap computeVariableToColumnMap() const override;

  // Read and filter the dictionary range during execution.
  Result computeResult(bool requestLaziness) override;

 private:
  // Copy the scan's configuration for cloning.
  CompactTripleTermScan(const CompactTripleTermScan& other);

  // A dictionary scan has no child operations.
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

  // The index and fixed pattern determine the result.
  bool isDeterministicImpl() const override { return true; }

  // The output columns of the component variables and of the term ID.
  VariableToColumnMap variables_;
  // The IDs of the fixed subject, predicate and object, if any. A fixed
  // component that is not in the vocabulary makes the result empty.
  std::array<std::optional<Id>, 3> fixed_{};
  // The output column of each variable component. Repeated variables share a
  // column, and the scan keeps only terms with equal IDs at those positions.
  std::array<std::optional<ColumnIndex>, 3> columns_{};
  // The output column of the term ID, after all component columns.
  ColumnIndex termColumn_ = 0;
  std::string cacheKey_ = "Compact triple-term scan";
  // The candidate range, computed by binary search in the constructor. These
  // are positions in the object order if `useObjectOrder_`, and dictionary
  // offsets otherwise.
  size_t begin_ = 0;
  size_t end_ = 0;
  bool useObjectOrder_ = false;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_COMPACTTRIPLETERMSCAN_H
