// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2023 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_CARTESIANPRODUCTJOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_CARTESIANPRODUCTJOIN_H

#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

// An operation that takes a set of subresults that pairwise-disjoint sets of
// bound variables and materializes the full Cartesian product of these
// operations.
class CartesianProductJoin : public Operation {
 public:
  using Children = qlm::vector<std::shared_ptr<QueryExecutionTree>>;

 private:
  Children children_;
  size_t chunkSize_;
  // If `true` calls to `computeResult` and `cloneImpl` will result in an
  // exception. This is because this flag indicates that a limit has been
  // dynamically applied to the children of this operation and we currently have
  // to mechanism to reverse this.
  bool forbiddenToRecompute_ = false;

  // Access to the actual operations of the children.
  // TODO<joka921> We can move this whole children management into a base class
  // and clean up the implementation of several other children.
  auto childView() {
    return ql::views::transform(children_, [](auto& child) -> Operation& {
      return *child->getRootOperation();
    });
  }
  auto childView() const {
    return ql::views::transform(children_, [](auto& child) -> const Operation& {
      return *child->getRootOperation();
    });
  }

 public:
  // Constructor. `children` must not be empty and the variables of all the
  // children must be disjoint, else an `AD_CONTRACT_CHECK` fails. Accept a
  // custom `chunkSize` for chunking lazy results.
  explicit CartesianProductJoin(QueryExecutionContext* executionContext,
                                Children children,
                                size_t chunkSize = 1'000'000);

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

  // The individual implementation of `getCacheKey` (see above) that has to be
  // customized by every child class.
  qlm::string getCacheKeyImpl() const override;

 public:
  // Gets a very short (one line without line ending) descriptor string for
  // this Operation.  This string is used in the RuntimeInformation
  std::string getDescriptor() const override {
    return "Cartesian Product Join";
  }
  size_t getResultWidth() const override;

  ad_utility::Estimate getCostEstimate() override;

 private:
  ad_utility::Estimate getSizeEstimateBeforeLimit() override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  std::unique_ptr<Operation> cloneImpl() const override;

  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

 public:
  float getMultiplicity([[maybe_unused]] size_t col) override;

  bool knownEmptyResult() override;

  // The Cartesian product join can efficiently evaluate a limited result.
  [[nodiscard]] LimitOffsetHandling handlesLimitOffset() const override {
    return LimitOffsetHandling::FULL;
  }

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  // The Cartesian product is distinct wrt `distinctIndices` iff every child is
  // distinct wrt the subset of `distinctIndices` that falls into its columns
  // (because the children have disjoint columns). A child without any such
  // column must have at most one row.
  bool isDistinctByImpl(
      ql::span<const ColumnIndex> distinctIndices) const override;

  // Push a `DISTINCT` over `distinctIndices` down into the children. Because
  // the children have disjoint sets of columns, making each child distinct on
  // its slice of `distinctIndices` and then forming the Cartesian product
  // yields a result that is already distinct wrt `distinctIndices`.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeDistinctTree(
      ql::span<const ColumnIndex> distinctIndices) const override;

 protected:
  // Don't promise any sorting of the result.
  // TODO<joka921> Depending on the implementation we could propagate sorted
  // columns from either the first or the last input, but it is questionable if
  // there would be any real benefit from this and it would only increase the
  // complexity of the query planning and required testing.
  // NOTE: Reporting a sort order here would additionally require revisiting
  // `calculateSubResults`, which pushes a `LIMIT` into the children while the
  // result is already being computed, at which point an invalidated sort order
  // could no longer be repaired (see the caution note on
  // `Operation::applyLimitOffset`).
  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return qlm::vector<ColumnIndex>{allocator()};
  }

 private:
  //! Compute the result of the query-subtree rooted at this element..
  Result computeResult(bool requestLaziness) override;

  // For each child, compute the subset of `distinctIndices` that falls into
  // that child's columns, translated into the child's local column indices.
  std::vector<std::vector<ColumnIndex>> perChildDistinctIndices(
      ql::span<const ColumnIndex> distinctIndices) const;

  // Copy each element from the `inputColumn` `groupSize` times to the
  // `targetColumn`. Repeat until the `targetColumn` is completely filled. Skip
  // the first `offset` write operations to the `targetColumn`. Call
  // `checkCancellation` after each write.
  void writeResultColumn(IdColumnRef targetColumn, ConstIdColumnRef inputColumn,
                         size_t groupSize, size_t offset) const;

  // Write all columns of the subresults into an `IdTable` and return it.
  // `offset` indicates how many rows to skip in the result and `limit` how many
  // rows to write at most. `lastTableOffset` is the offset of the last table,
  // to account for cases where the last table does not cover the whole result
  // and so index 0 of a table does not correspond to row 0 of the result.
  CPP_template(typename R)(requires ql::ranges::random_access_range<R>)
  IdTable writeAllColumns(R idTables, size_t offset, size_t limit,
                          size_t lastTableOffset = 0) const;

  // Calculate the subresults of the children and store them into a vector. If
  // the rightmost child can produce a lazy result, it will be stored outside of
  // the vector and returned as the first element of the pair. Otherwise this
  // will be an empty shared_ptr. The vector is guaranteed to only contain fully
  // materialized results.
  std::pair<std::vector<std::shared_ptr<const Result>>,
            std::shared_ptr<const Result>>
  calculateSubResults(bool requestLaziness);

  // Take a range of `IdTable`s and a corresponding `LocalVocab` and yield
  // `IdTable`s with sizes up to `chunkSize_` until the limit is reached.
  // `offset` indicates the total offset of the desired result.
  // `limit` is the maximum number of rows to yield.
  // `lastTableOffset` is the offset of the last table in the range. This is
  // used to handle `IdTable`s yielded by generators where the range of indices
  // they represent do not cover the whole result.
  CPP_template(typename R)(requires ql::ranges::range<R>)
  Result::LazyResult
      produceTablesLazily(LocalVocab mergedVocab, R idTables, size_t offset,
                          size_t limit, size_t lastTableOffset = 0) const;

  // Similar to `produceTablesLazily` but can handle a single lazy result.
  Result::LazyResult createLazyConsumer(
      LocalVocab staticMergedVocab,
      std::vector<std::shared_ptr<const Result>> subresults,
      std::shared_ptr<const Result> lazyResult) const;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_CARTESIANPRODUCTJOIN_H
