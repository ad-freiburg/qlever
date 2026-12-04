// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Tanmay Garg <gargt@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_RASTERLOOKUP_H
#define QLEVER_SRC_ENGINE_OPERATION_RASTERLOOKUP_H

#include <memory>
#include <optional>
#include <string>

#include "engine/RasterLookupConfig.h"
#include "engine/operation/Operation.h"

// For each row of the child, looks up the pixels under its geometry and
// returns one row per pixel: the child's columns plus one value per band (and
// center).
class RasterLookup : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> subtree_;
  RasterLookupConfiguration config_;
  // The file of `config_.dataset_`, determined once by the constructor. Empty
  // if the dataset is a variable, whose files are only known per row.
  std::optional<std::string> path_;

 public:
  RasterLookup(QueryExecutionContext* qec,
               std::shared_ptr<QueryExecutionTree> subtree,
               RasterLookupConfiguration config);

  size_t getResultWidth() const override;
  std::string getDescriptor() const override;
  size_t getCostEstimate() override;
  float getMultiplicity(size_t col) override;
  bool knownEmptyResult() override;

  // Turn the bounds of a FILTER on the band variables into rules of the bands
  // (see `RasterLookupConfiguration::Band::allowedValues_`). Return a copy of
  // this lookup with the new rules, or `std::nullopt` if no rule changes.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithFilterFactsApplied(
      const std::vector<filterFacts::Conjunct>& conjuncts) const override;

 protected:
  qlm::vector<ColumnIndex> resultSortedOn() const override;

 private:
  uint64_t getSizeEstimateBeforeLimit() override;
  VariableToColumnMap computeVariableToColumnMap() const override;
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;
  qlm::string getCacheKeyImpl() const override;
  std::unique_ptr<Operation> cloneImpl() const override;
  bool isDeterministicImpl() const override;
  Result computeResult(bool requestLaziness) override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_RASTERLOOKUP_H
