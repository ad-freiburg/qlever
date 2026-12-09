// Copyright 2020, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Florian Kramer (florian.kramer@netpun.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_MINUS_H
#define QLEVER_SRC_ENGINE_OPERATION_MINUS_H

#include <array>
#include <vector>

#include "backports/span.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"
#include "util/VectorWithMemoryLimit.h"

class Minus : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> _left;
  std::shared_ptr<QueryExecutionTree> _right;

  std::vector<float> _multiplicities;
  qlm::vector<std::array<ColumnIndex, 2>> _matchedColumns{allocator()};

  enum class RowComparison { EQUAL, LEFT_SMALLER, RIGHT_SMALLER };

 public:
  Minus(QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> left,
        std::shared_ptr<QueryExecutionTree> right);

 protected:
  qlm::string getCacheKeyImpl() const override;

 public:
  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  bool knownEmptyResult() override { return _left->knownEmptyResult(); }

  float getMultiplicity(size_t col) override;

 private:
  uint64_t getSizeEstimateBeforeLimit() override;

  // Create a variant of functions that find undefined values in a range. In
  // case the selected operation (via `left`) might conceptually contain
  // undefined values all values are checked for undef values. If undef values
  // are found an instance of `ad_utility::FindSmallerUndefRanges` will be
  // returned, otherwise the function will be replaced with `ad_utility::Noop`,
  // each wrapped in a `std::variant` respectively.
  // `auto` is used instead of
  // `std::variant<ad_utility::Noop, ad_utility::FindSmallerUndefRanges>` to
  // avoid including expensive headers that are only relevant for the
  // implementation of this function.
  auto makeUndefRangesChecker(bool left, const IdTableView<0>& idTable) const;

  // Helper function to copy all rows from `left` that have a corresponding
  // value of `reference` in `keepEntry`.
  template <typename IdTableT, typename T>
  IdTable copyMatchingRows(
      const IdTableT& left, T reference,
      const ad_utility::VectorWithMemoryLimit<T>& keepEntry) const;

 public:
  size_t getCostEstimate() override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{_left.get(), _right.get()}, allocator()};
  }

 public:
  bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const override;

  /**
   * @brief Joins a and b using the column defined int joinColumns, storing the
   *        result in result. R should have width resultWidth (or be a vector
   *        that should have resultWidth entries).
   *        This method is made public here for unit testing purposes.
   **/
  IdTable computeMinus(
      const IdTableView<0>& a, const IdTableView<0>& b,
      ql::span<const std::array<ColumnIndex, 2>> matchedColumns) const;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  // Return true if the size estimate for the right side is smaller or equal
  // than the estimate of the left side, a sort on the left can be skipped and
  // all join columns are statically guaranteed to not contain undef values.
  bool rightIndexNestedLoopJoinIsPossible() const;

  // Specialized algorithm that performs a join when the left side is fully
  // materialized and sorted, and the right side is unsorted. Only returns a
  // result when the size estimate for the left side is smaller or equal than
  // the estimate of the right side and a sort on the right can be skipped.
  std::optional<Result> tryLeftIndexNestedLoopJoinIfSuitable();

  // Specialized algorithm that performs a join when the right side is fully
  // materialized and sorted, and the left side is unsorted. Only returns a
  // result when `rightIndexNestedLoopJoinIsPossible()` returns true, in this
  // case the result is also unsorted.
  std::optional<Result> tryRightIndexNestedLoopJoinIfSuitable(
      bool requestLaziness);

  // Nested loop join optimization than can apply when a memory intensive sort
  // can be avoided this way. This currently only works when we can statically
  // guarantee that no undef values are found in the join columns. The
  // implementation first tries `tryRightIndexNestedLoopJoinIfSuitable` and then
  // `tryLeftIndexNestedLoopJoinIfSuitable`.
  std::optional<Result> tryIndexNestedLoopJoinIfSuitable(bool requestLaziness);

  // Lazily compute the minus join of two results when at least one of the
  // results is computed lazily. This currently only works if we have just a
  // single join column, otherwise this function will throw.
  Result lazyMinusJoin(std::shared_ptr<const Result> left,
                       std::shared_ptr<const Result> right,
                       bool requestLaziness);

  Result computeResult(bool requestLaziness) override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // Only the left child's columns appear in the result, so we need special
  // treatment of the `MINUS` operation for `BIND` push down.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  std::optional<TreeAndScanForRuntimeJoinFilter> makeTreeWithRuntimeJoinFilter(
      const Variable& variable) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_MINUS_H
