// Copyright 2016, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//         Florian Kramer (florian.kramer@netpun.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOIN_H

#include "backports/span.h"
#include "engine/AddCombinedRowToTable.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "util/ContainersWithAllocator.h"
#include "util/joinAlgorithms/JoinColumnMapping.h"

// Forward declaration
class IndexScan;
class OptionalJoinConditionEvaluator;
class OptionalJoin : public Operation {
 public:
  // The condition of the left join: the conjunction (see
  // `SparqlExpressionPimpl::makeConjunction`) of the FILTERs of the OPTIONAL
  // group that use variables of the left side (see
  // `isPartOfOptionalJoinCondition`), or `std::nullopt` if there are none.
  using JoinCondition = std::optional<sparqlExpression::SparqlExpressionPimpl>;

 private:
  std::shared_ptr<QueryExecutionTree> _left;
  std::shared_ptr<QueryExecutionTree> _right;

  // This `enum` keeps track of which columns in the input contain UNDEF values.
  // This is then used to choose the cheapest possible implementation.
  enum struct Implementation {
    GeneralCase,  // No special implementation possible
    NoUndef,      // None of the join columns contains UNDEF
    OnlyUndefInLastJoinColumnOfLeft
  };

  Implementation implementation_ = Implementation::GeneralCase;

  qlm::vector<std::array<ColumnIndex, 2>> _joinColumns;

  std::vector<float> _multiplicities;
  size_t _sizeEstimate = 0;
  std::optional<size_t> _costEstimate;
  bool _multiplicitiesComputed = false;

  // Specify whether the join columns should be part of the result.
  bool keepJoinColumns_ = true;

  // A pair of a left and a right row is only part of the result if the
  // `condition_` is true for the joined row. A left row without a partner for
  // which this holds is part of the result once, with UNDEF on the right. The
  // joins evaluate this expression with an `OptionalJoinConditionEvaluator`,
  // which refers to it, see `makeConditionEvaluator`.
  // It contains no `EXISTS`, see `throwIfConditionContainsExists`.
  JoinCondition condition_;

  // The buffer size of the `AddCombinedRowToIdTable`, can be changed for
  // testing.
  size_t rowAdderBufferSize_ =
      ad_utility::AddCombinedRowToIdTable::DEFAULT_BUFFER_SIZE;

 public:
  OptionalJoin(QueryExecutionContext* qec,
               std::shared_ptr<QueryExecutionTree> t1,
               std::shared_ptr<QueryExecutionTree> t2,
               bool keepJoinColumns = true,
               JoinCondition condition = std::nullopt);

  const JoinCondition& condition() const { return condition_; }

  void setRowAdderBufferSizeForTesting(size_t bufferSize) {
    AD_CONTRACT_CHECK(bufferSize > 0);
    rowAdderBufferSize_ = bufferSize;
  }

 private:
  qlm::string getCacheKeyImpl() const override;

  void onLimitOffsetChanged(const LimitOffsetClause&,
                            bool childrenAreExclusivelyOwned) override;

 public:
  // We propagate part of the `LimitOffsetClause` to the child operation to
  // potentially speed it up and save memory, but `OptionalJoin` does not
  // actually apply its own `LimitOffsetClause` to itself, this still needs to
  // be done by the `Operation` base class.
  LimitOffsetHandling handlesLimitOffset() const override {
    return LimitOffsetHandling::PARTIAL;
  }

  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  bool knownEmptyResult() override { return _left->knownEmptyResult(); }

  float getMultiplicity(size_t col) override;

 private:
  uint64_t getSizeEstimateBeforeLimit() override;

 public:
  size_t getCostEstimate() override;

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{_left.get(), _right.get()}, allocator()};
  }

 public:
  bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const override;

  // Joins the results `left` and `right` of the two children on the
  // `_joinColumns`, inserting the special value `Id::makeUndefined()` for any
  // entries marked as optional.
  void optionalJoin(
      const IdTableView<0>& left, const IdTableView<0>& right,
      IdTable* dynResult,
      Implementation implementation = Implementation::GeneralCase);

  // Joins two results on a single join column lazily, inserting the special
  // value `Id::makeUndefined()` for any entries marked as optional.
  Result lazyOptionalJoin(std::shared_ptr<const Result> left,
                          std::shared_ptr<const Result> right,
                          bool requestLaziness);

  // Compute the result for the result from the `left` subtree
  // and the `rightScan`. This function applied block prefiltering for the
  // `rightScan`. This function currently only supports single-column OPTIONAL
  // joins, or OPTIONAL joins on two columns where UNDEF values are only in the
  // last (i.e. the second) join column. The `left` and `rightScan` have to be
  // obtained from the members `_left` and `_right` respectively, as those
  // members will be used to get additional required metadata for the arguments
  // `left` and `rightScan`.
  Result optionalJoinWithIndexScan(std::shared_ptr<const Result> left,
                                   std::shared_ptr<IndexScan> rightScan,
                                   bool requestLaziness);

 private:
  [[nodiscard]] bool isDeterministicImpl() const override {
    return !condition_.has_value() || condition_->isDeterministic();
  }

  // Get permutation of input and output columns to apply before and after
  // joining, as in `JoinImpl::getJoinColumnMapping`.
  ad_utility::JoinColumnMapping getJoinColumnMapping() const;

  // Return true iff the block-wise zipper joins (`lazyOptionalJoin` and
  // `optionalJoinWithIndexScan`) write the pairs sorted by the join value, as
  // `OptionalJoinConditionFilterSortedByJoinValue` requires for the
  // `condition_`: There has to be exactly one join column, and it must not
  // contain UNDEF on either side. Otherwise, the inputs are materialized and
  // joined by `optionalJoin`.
  //
  // TODO<ninofrey> Allow several join columns. The filter already supports
  // them, but without UNDEF, `lazyOptionalJoin` and `optionalJoinWithIndexScan`
  // join on a single join column so far. This should be easy to add
  // (`specialOptionalJoinForBlocks` already joins blocks on two join columns),
  // and then this function only has to check for `Implementation::NoUndef`.
  bool canEvaluateConditionSortedByJoinValue() const;

  // If there is a `condition_`, give the `rowAdder` a filter that evaluates it
  // and requires the pairs to be sorted by the join value, as the block-wise
  // zipper join in `lazyOptionalJoin` and `optionalJoinWithIndexScan` writes
  // them, see `canEvaluateConditionSortedByJoinValue`, which has to be true
  // then. Otherwise, do nothing.
  void setConditionFilterSortedByJoinValue(
      ad_utility::AddCombinedRowToIdTable& rowAdder) const;

  // Return a filter that applies the `condition_` to the rows that an
  // `AddCombinedRowToIdTable` writes for this join. `Filter` is one of the
  // subclasses of `OptionalJoinConditionFilter`, depending on whether the join
  // writes the left rows in order. Requires a `condition_`, which has to stay
  // alive longer than the filter. The `extraArgs` are passed to the
  // constructor of the `Filter` after the evaluator (the number of join columns
  // for `OptionalJoinConditionFilterSortedByJoinValue`).
  template <typename Filter, typename... ExtraArgs>
  std::unique_ptr<Filter> makeConditionFilter(ExtraArgs... extraArgs) const;

  // Return an evaluator of the `condition_` for the rows that the join
  // algorithms write, see `columnsOfJoinedRows`. Requires a `condition_`, which
  // has to stay alive longer than the evaluator.
  OptionalJoinConditionEvaluator makeConditionEvaluator() const;

  // The variables of the rows that the join algorithms write, in the order of
  // their columns. This is the order before `permutationResult()` of the
  // `getJoinColumnMapping()` is applied.
  VariableToColumnMap columnsOfJoinedRows() const;

  std::unique_ptr<Operation> cloneImpl() const override;

  // Helper function for `tryIndexNestedLoopJoinIfSuitable` which makes the
  // logic reusable. Note that this depends on the size estimates and hence may
  // change when a `LIMIT` is pushed into `_left`, see `onLimitOffsetChanged`.
  bool isIndexNestedLoopJoinSuitable() const;

  // The join columns of the left input, in the order in which `_left` is
  // sorted.
  std::vector<ColumnIndex> leftJoinColumns() const;

  // Nested loop join optimization that can apply when a memory intensive sort
  // can be avoided this way. This also works if a `condition_` has to be
  // evaluated on the joined rows. See `isIndexNestedLoopJoinSuitable` for when
  // this optimization is used.
  std::optional<Result> tryIndexNestedLoopJoinIfSuitable(bool requestLaziness);

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  void computeSizeEstimateAndMultiplicities();

  Result computeResult(bool requestLaziness) override;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // Check which of the join columns in `left` and `right` contain UNDEF values
  // and return the appropriate `Implementation`.
  static Implementation computeImplementationFromIdTables(
      const IdTableView<0>& left, const IdTableView<0>& right,
      ql::span<const std::array<ColumnIndex, 2>>);
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOIN_H
