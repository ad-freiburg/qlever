// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_SRC_ENGINE_OPERATION_DISTINCT_H
#define QLEVER_SRC_ENGINE_OPERATION_DISTINCT_H

#include <vector>

#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

class Distinct : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> subtree_;
  qlm::vector<ColumnIndex> keepIndices_;

 public:
  static constexpr int64_t CHUNK_SIZE = 100'000;

  Distinct(QueryExecutionContext* qec,
           std::shared_ptr<QueryExecutionTree> subtree,
           ql::span<const ColumnIndex> keepIndices);

  [[nodiscard]] size_t getResultWidth() const override;

  [[nodiscard]] std::string getDescriptor() const override;

  [[nodiscard]] qlm::vector<ColumnIndex> resultSortedOn() const override {
    return subtree_->resultSortedOn();
  }

  // Get all columns that need to be distinct.
  const qlm::vector<ColumnIndex>& getDistinctColumns() const {
    return keepIndices_;
  }

  // The result of a `Distinct` contains no two rows that agree on all columns
  // in `keepIndices_`, hence it is also distinct wrt any superset of
  // `keepIndices_`.
  bool isDistinctByImpl(
      ql::span<const ColumnIndex> distinctIndices) const override;

  // Non-template wrapper around `outOfPlaceDistinct` for use in unit tests.
  // Dispatches to the right WIDTH via `callFixedSizeVi`.
  IdTable outOfPlaceDistinctForTesting(const IdTable& input) const;

 private:
  // The estimated number of distinct rows is the product of the estimated
  // numbers of distinct values of the columns in `keepIndices_`, but at most
  // the size estimate of the subtree.
  //
  // NOTE: For a single column, this is its number of distinct values. For
  // several columns, the product assumes that the columns are independent and
  // is usually larger than the subtree (the estimate is then that of the
  // subtree).
  uint64_t getSizeEstimateBeforeLimit() override;

 public:
  // The cost is linear in the size of the subtree (not in the size of the
  // result).
  size_t getCostEstimate() override {
    return subtree_->getSizeEstimate() + subtree_->getCostEstimate();
  }

  // The multiplicity of a column in the subtree, scaled down by the estimated
  // fraction of rows that remain (and at least one).
  float getMultiplicity(size_t col) override;

  bool knownEmptyResult() override { return subtree_->knownEmptyResult(); }

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{subtree_.get()}, allocator()};
  }

 protected:
  [[nodiscard]] qlm::string getCacheKeyImpl() const override;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }
  std::unique_ptr<Operation> cloneImpl() const override;
  Result computeResult(bool requestLaziness) override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // Helper function that only compares rows on the columns in `keepIndices_`.
  template <typename T1, typename T2>
  bool matchesRow(const T1& a, const T2& b) const;

  // Return a generator that applies an in-place unique algorithm to the
  // `IdTables`s yielded by the input generator. The `yieldOnce` flag controls
  // if every `IdTable` from `input` should yield it's own `IdTable` or if all
  // of them should get aggregated into a single big `IdTable`.
  template <size_t WIDTH>
  Result::LazyResult lazyDistinct(Result::LazyResult input,
                                  bool yieldOnce) const;

  // Removes all duplicates from input with regards to the columns
  // in keepIndices. The input needs to be sorted on the keep indices,
  // otherwise the result of this function is undefined. The argument
  // `previousRow` might hold a row representing the last row of the previous
  // `IdTable`, so that the `IdTable` that will be returned doesn't return
  // values that were already returned in the previous `IdTable`.
  template <size_t WIDTH>
  IdTable distinct(
      IdTable dynInput,
      std::optional<typename IdTableStatic<WIDTH>::row_type> previousRow) const;

  // Out-of-place implementation of the unique algorithm. Does only copy values
  // if they're actually unique.
  template <size_t WIDTH>
  IdTable outOfPlaceDistinct(const IdTableView<0>& dynInput) const;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_DISTINCT_H
