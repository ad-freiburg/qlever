// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOINWITHOUTJOINCOLUMNS_H
#define QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOINWITHOUTJOINCOLUMNS_H

#include <functional>
#include <optional>
#include <vector>

#include "engine/AddCombinedRowToTable.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"

// The parts of `OptionalJoinWithoutJoinColumns` (see below) that don't need
// the operation, so that they can be tested on their own.
namespace qlever::optionalJoinWithoutJoinColumns {

// Add every pair of a left row (with an index in `[0, numLeftRows)`) and a
// right row (with an index in `[0, numRightRows)`) to the `rowAdder`: the pairs
// of a left row consecutively, and the left rows in order. If there is no
// right row, add each left row once, with UNDEF on the right.
//
// NOTE: The filter of the `rowAdder` (see `AddCombinedRowToIdTable::
// setRowFilter`) evaluates the condition on the pairs. The running time is
// O(numLeftRows * numRightRows), as for a FILTER on a Cartesian product. The
// `rowAdder` checks for cancellation each time it writes its buffer.
void addAllPairs(ad_utility::AddCombinedRowToIdTable& rowAdder,
                 size_t numLeftRows, size_t numRightRows);

// The estimates of an `OptionalJoinWithoutJoinColumns`.
struct Estimates {
  // An upper bound for the number of rows of the result.
  size_t sizeEstimate_;
  // The multiplicities of the columns of the result: first those of the left
  // input, then those of the right input.
  std::vector<float> multiplicities_;
};

// Return the `Estimates` for an `OptionalJoinWithoutJoinColumns` of `left` and
// `right`, which are those of the Cartesian product.
//
// NOTE 1: The size estimate is an upper bound, because each left row gives at
// most one row per right row, or a single row with UNDEF if there is no right
// row.
//
// NOTE 2: Like for an `OptionalJoin`, 1 is added to the size estimate, so that
// it is never 0. It saturates at `ad_utility::SATURATED_ESTIMATE` instead of
// wrapping around.
//
// TODO<ninofrey> Take into account how many pairs the condition removes (see
// `Filter::getSizeEstimateBeforeLimit`), for the size estimate and the
// multiplicities. Each left row is still part of the result at least once.
Estimates computeEstimates(QueryExecutionTree& left, QueryExecutionTree& right);

}  // namespace qlever::optionalJoinWithoutJoinColumns

// The left join for an OPTIONAL with a condition that shares no variable with
// the patterns before it, for example the OPTIONAL in `?x <p> ?y OPTIONAL { ?z
// <q> ?w FILTER(?y < ?w) }`. The condition is the conjunction of the FILTERs of
// the OPTIONAL that use variables of the patterns before it, see
// `isPartOfOptionalJoinCondition`.
//
// Every left row is compatible with every right row, so the result consists
// of the pairs of a left and a right row (the Cartesian product) for which the
// condition holds. A left row without such a pair is part of the result once,
// with UNDEF in the right columns. The result has the columns of the left input
// followed by those of the right input, and it is sorted like the left input.
//
// The left input is read block by block, and the result can be yielded block
// by block. The right input is materialized, because each left row is combined
// with all of its rows.
//
// NOTE: The `QueryPlanner` uses this operation only if the runtime parameter
// `optional-join-condition-enabled` is set, see `createJoinCandidates`.
// Otherwise, or without a condition, an OPTIONAL without a shared variable is
// joined with a `CartesianProductJoin` and a `NeutralOptional`, see
// `QueryPlanner::handleUnconnectedMinusOrOptional`. An OPTIONAL with a shared
// variable is joined with an `OptionalJoin`.
//
// TODO<ninofrey> If the right input is much smaller than the left input, read
// the right input block by block and materialize the left one instead. Then
// the rows of a left row are no longer consecutive, so the result is not
// sorted, and the left rows without a match can only be written after the last
// right block.
class OptionalJoinWithoutJoinColumns : public Operation {
 private:
  std::shared_ptr<QueryExecutionTree> left_;
  std::shared_ptr<QueryExecutionTree> right_;
  // A pair of a left and a right row is only part of the result if the
  // condition is true for the joined row, see the comment of the class.
  sparqlExpression::SparqlExpressionPimpl condition_;

  // The buffer size of the `AddCombinedRowToIdTable`, can be changed for
  // testing. It must be positive, which the `AddCombinedRowToIdTable` checks
  // when its input is set.
  size_t rowAdderBufferSize_ =
      ad_utility::AddCombinedRowToIdTable::DEFAULT_BUFFER_SIZE;

  // Computed on first use, see `getEstimates`.
  std::optional<qlever::optionalJoinWithoutJoinColumns::Estimates> estimates_;

 public:
  // `left` and `right` must not share a variable, and `left` must have at
  // least one column. The `condition` may use variables of both, but must not
  // contain an `EXISTS`. If one of these conditions is violated, the
  // constructor throws an exception.
  OptionalJoinWithoutJoinColumns(
      QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> left,
      std::shared_ptr<QueryExecutionTree> right,
      sparqlExpression::SparqlExpressionPimpl condition);

  void setRowAdderBufferSizeForTesting(size_t bufferSize) {
    rowAdderBufferSize_ = bufferSize;
  }

  // ___________________________________________________________________________
  std::string getDescriptor() const override;

  // ___________________________________________________________________________
  size_t getResultWidth() const override;

  // ___________________________________________________________________________
  qlm::vector<ColumnIndex> resultSortedOn() const override;

  // ___________________________________________________________________________
  bool knownEmptyResult() override { return left_->knownEmptyResult(); }

  // ___________________________________________________________________________
  float getMultiplicity(size_t col) override;

  // ___________________________________________________________________________
  size_t getCostEstimate() override;

 private:
  // ___________________________________________________________________________
  qlm::string getCacheKeyImpl() const override;

  // ___________________________________________________________________________
  uint64_t getSizeEstimateBeforeLimit() override;

  // ___________________________________________________________________________
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{left_.get(), right_.get()}, allocator()};
  }

  // ___________________________________________________________________________
  [[nodiscard]] bool isDeterministicImpl() const override {
    return condition_.isDeterministic();
  }

  // ___________________________________________________________________________
  std::unique_ptr<Operation> cloneImpl() const override;

  // ___________________________________________________________________________
  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  // ___________________________________________________________________________
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;

  // ___________________________________________________________________________
  Result computeResult(bool requestLaziness) override;

  // Compute the result from the `left` input, which is read block by block,
  // and the fully materialized `right` input, see the comment of the class.
  // Each time the `AddCombinedRowToIdTable` has written its buffer, it passes
  // the rows of the result to `yieldTable`, which may move them out (see
  // `qlever::joinHelpers::createResultFromAction`). Return the rows that are
  // left at the end.
  Result::IdTableVocabPair joinInputs(
      const Result& left, const Result& right,
      std::function<void(IdTable&, LocalVocab&)> yieldTable) const;

  // ___________________________________________________________________________
  VariableToColumnMap computeVariableToColumnMap() const override;

  // Return the `Estimates`, compute them on the first call.
  const qlever::optionalJoinWithoutJoinColumns::Estimates& getEstimates();
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_OPTIONALJOINWITHOUTJOINCOLUMNS_H
