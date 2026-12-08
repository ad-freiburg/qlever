// Copyright 2018, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Florian Kramer (florian.kramer@mail.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_UNION_H
#define QLEVER_SRC_ENGINE_OPERATION_UNION_H

#include <array>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"
#include "util/HashMap.h"

class Union : public Operation {
 private:
  /**
   * @brief This stores the input column from each of the two subtrees or
   * NO_COLUMN if the subtree does not have a matching column for each result
   * column.
   */
  std::vector<std::array<size_t, 2>> _columnOrigins;
  std::array<std::shared_ptr<QueryExecutionTree>, 2> _subtrees;
  // Stores the indices of the columns that the result of this operation should
  // be sorted on. If set, the expensive union with merge implementation has to
  // be used (which is most likely cheaper than sorting afterwards).
  qlm::vector<ColumnIndex> targetOrder_;

 public:
  Union(QueryExecutionContext* qec,
        const std::shared_ptr<QueryExecutionTree>& t1,
        const std::shared_ptr<QueryExecutionTree>& t2,
        qlm::vector<ColumnIndex> targetOrder);

  // Construct with an empty `targetOrder`, i.e., the result is not sorted.
  Union(QueryExecutionContext* qec,
        const std::shared_ptr<QueryExecutionTree>& t1,
        const std::shared_ptr<QueryExecutionTree>& t2);

 protected:
  virtual qlm::string getCacheKeyImpl() const override;

 public:
  virtual std::string getDescriptor() const override;

  virtual size_t getResultWidth() const override;

  virtual qlm::vector<ColumnIndex> resultSortedOn() const override;

  virtual bool knownEmptyResult() override;

  virtual float getMultiplicity(size_t col) override;

 private:
  ad_utility::Estimate getSizeEstimateBeforeLimit() override;

 public:
  virtual ad_utility::Estimate getCostEstimate() override;

  const static size_t NO_COLUMN;

  static constexpr size_t chunkSize = 1'000'000;

  // The method is declared here to make it unit testable.
  IdTable computeUnion(
      const IdTableView<0>& left, const IdTableView<0>& right,
      const std::vector<std::array<size_t, 2>>& columnOrigins) const;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{_subtrees[0].get(), _subtrees[1].get()}, allocator()};
  }

 public:
  // Create a sorted variant of this operation. This can be more efficient than
  // stacking a `Sort` operation on top of this one because Union can simply
  // push the sort down to its children. If one of the children is already
  // sorted properly then it is way cheaper to sort the other child and then
  // merge the two sorted results.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeSortedTree(
      ql::span<const ColumnIndex> sortColumns) const override;

  // Provide access the the left child of this union.
  const std::shared_ptr<QueryExecutionTree>& leftChild() const {
    return _subtrees[0];
  }

  // Provide access the the right child of this union.
  const std::shared_ptr<QueryExecutionTree>& rightChild() const {
    return _subtrees[1];
  }

  // Return the original index of the column in the left or right child that the
  // respective column of this union maps to. If the index does not map to the
  // respective child, std::nullopt is returned.
  std::optional<ColumnIndex> getOriginalColumn(bool leftChild,
                                               ColumnIndex unionColumn) const;

  // We propagate part of the `LimitOffsetClause` to both children to
  // potentially speed them up and save memory, but `Union` does not actually
  // apply its own `LimitOffsetClause` to itself, this still needs to be done by
  // the `Operation` base class.
  //
  // Concretely, each child gets a `LIMIT` of `limit + offset` and no `OFFSET`
  // (see `onLimitOffsetChanged`). This is always correct, because every row of
  // the union's result consumes exactly one row of one of the children, so the
  // first `limit + offset` rows of this operation can never require more than
  // the first `limit + offset` rows of either child. It is however only a good
  // optimization for small `OFFSET` values: the `OFFSET` cannot be pushed down,
  // as we don't know upfront how the skipped rows are distributed between the
  // two children, so for a large `OFFSET` both children still have to compute
  // almost all of their rows.
  LimitOffsetHandling handlesLimitOffset() const override {
    return LimitOffsetHandling::PARTIAL;
  }

 private:
  void onLimitOffsetChanged(const LimitOffsetClause&,
                            bool childrenAreExclusivelyOwned) override;

  // The columns that the subtree with index `subtreeIndex` has to be sorted on,
  // such that merging the two subtrees yields a result that is sorted according
  // to `targetOrder_`. Only meaningful if `targetOrder_` is not empty.
  std::vector<ColumnIndex> sortOrderForSubtree(size_t subtreeIndex) const;

  // Return true iff the result column `column` is missing in one of the
  // children and can never be UNDEF in the other child. Such a column decides
  // the comparison of a row of the left child with a row of the right child,
  // because it is UNDEF for all rows of the one child and UNDEF is smaller
  // than every other `Id`.
  bool isDecidingColumn(ColumnIndex column) const;

  // Return true iff the concatenation of the (sorted) children is already
  // sorted according to `targetOrder_`, so that the merge is not needed. This
  // is the case if `targetOrder_` is empty, or if the first sort column is
  // missing in the left child and a deciding column (see `isDecidingColumn`).
  bool isSortedByConcatenation() const;

  // Return the prefix of `targetOrder_` that the merge of the two children has
  // to compare, namely up to and including the first deciding column (see
  // `isDecidingColumn`). The columns after it never matter.
  ql::span<const ColumnIndex> comparatorOrder() const;

  FRIEND_TEST(Union, isDecidingColumnAndComparatorOrder);
  FRIEND_TEST(Union, isSortedByConcatenation);

  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  Result computeResult(bool requestLaziness) override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // Compute the permutation of the `IdTable` being yielded for the left or
  // right child depending on `left`. This permutation can then be used to swap
  // the columns without any copy operations.
  template <bool left>
  std::vector<ColumnIndex> computePermutation() const;

  // Take the given `IdTable`, add any missing columns to it (filled with
  // undefined values) and permutate the columns to match the end result.
  IdTable transformToCorrectColumnFormat(
      IdTable idTable, const std::vector<ColumnIndex>& permutation) const;

  // Create a lazy result that yields the `IdTable` for the left or right child
  // one after another and apply a potential differing permutation to it. Write
  // the merged LocalVocab to the given `LocalVocab` object at the end.
  Result::LazyResult computeResultLazily(
      std::shared_ptr<const Result> result1,
      std::shared_ptr<const Result> result2) const;

  // Similar to `computeResultLazily` but it keeps the order of the results.
  // This means that instead of just returning the results of the left and right
  // child one after another, the results are merged in a way that the order of
  // the results is preserved.
  Result::LazyResult computeResultKeepOrder(
      bool requestLaziness, std::shared_ptr<const Result> result1,
      std::shared_ptr<const Result> result2) const;

  // If a `BIND` is to be pushed down into a `UNION`, it must be pushed into all
  // children of the `UNION`.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;

  // ___________________________________________________________________________
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  // ___________________________________________________________________________
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_UNION_H
