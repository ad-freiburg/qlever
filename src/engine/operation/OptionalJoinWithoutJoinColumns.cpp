// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/OptionalJoinWithoutJoinColumns.h"

#include <algorithm>

#include "backports/algorithm.h"
#include "engine/JoinHelpers.h"
#include "engine/OptionalJoinConditionEvaluator.h"
#include "engine/OptionalJoinConditionFilter.h"
#include "engine/operation/ColumnStrippingHelpers.h"
#include "util/Math.h"
#include "util/Views.h"

namespace qlever::optionalJoinWithoutJoinColumns {

// _____________________________________________________________________________
void addAllPairs(ad_utility::AddCombinedRowToIdTable& rowAdder,
                 size_t numLeftRows, size_t numRightRows) {
  auto leftRowIndices = ad_utility::integerRange(numLeftRows);
  if (numRightRows == 0) {
    rowAdder.addOptionalRows(leftRowIndices);
  } else {
    // `addRows` adds the pairs of a left row consecutively and the left rows
    // in order.
    rowAdder.addRows(leftRowIndices, ad_utility::integerRange(numRightRows));
  }
}

// _____________________________________________________________________________
Estimates computeEstimates(QueryExecutionTree& left,
                           QueryExecutionTree& right) {
  size_t numLeftRows = left.getSizeEstimate();
  // A left row without a right row still gives one row of the result.
  size_t numRowsPerLeftRow = std::max(size_t{1}, right.getSizeEstimate());
  // Each value of a column of one side occurs once per row of the other side.
  // An empty left side counts as one row, so that no multiplicity becomes 0.
  auto multiplicitiesOf = [](const QueryExecutionTree& tree,
                             size_t numRowsOfOtherSide) {
    return ad_utility::integerRange(tree.getResultWidth()) |
           ql::views::transform(
               [&tree, factor = static_cast<float>(numRowsOfOtherSide)](
                   size_t columnIdx) {
                 return tree.getMultiplicity(columnIdx) * factor;
               });
  };
  // The size estimate saturates, because a product that wraps around can
  // become arbitrarily small.
  return {ad_utility::addWithSaturation(ad_utility::multiplyWithSaturation(
                                            numLeftRows, numRowsPerLeftRow),
                                        1),
          ::ranges::to_vector(::ranges::views::concat(
              multiplicitiesOf(left, numRowsPerLeftRow),
              multiplicitiesOf(right, std::max(size_t{1}, numLeftRows))))};
}

}  // namespace qlever::optionalJoinWithoutJoinColumns

using namespace qlever::optionalJoinWithoutJoinColumns;

// _____________________________________________________________________________
OptionalJoinWithoutJoinColumns::OptionalJoinWithoutJoinColumns(
    QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> left,
    std::shared_ptr<QueryExecutionTree> right,
    sparqlExpression::SparqlExpressionPimpl condition)
    : Operation(qec),
      left_{std::move(left)},
      right_{std::move(right)},
      condition_{std::move(condition)} {
  AD_CONTRACT_CHECK(QueryExecutionTree::getJoinColumns(*left_, *right_).empty(),
                    "The inputs of an `OptionalJoinWithoutJoinColumns` must "
                    "not share a variable");
  // The number of rows of a left block is read from its columns, see
  // `joinInputs`. The query planner never builds a join with a left input
  // without columns, because the condition uses a variable of the left input.
  AD_CONTRACT_CHECK(left_->getResultWidth() > 0,
                    "The left input of an `OptionalJoinWithoutJoinColumns` "
                    "must have at least one column");
  // An `EXISTS` in the condition would have to be evaluated on the joined
  // rows, which is not supported yet, as for the `OptionalJoin`.
  AD_CONTRACT_CHECK(condition_.getExistsExpressions().empty(),
                    "The condition of an `OptionalJoinWithoutJoinColumns` "
                    "must not contain an `EXISTS`");
}

// _____________________________________________________________________________
qlm::string OptionalJoinWithoutJoinColumns::getCacheKeyImpl() const {
  qlm::ostringstream os{allocator()};
  os << "OPTIONAL_JOIN_WITHOUT_JOIN_COLUMNS\n"
     << left_->getCacheKey() << "\n|X|\n"
     << right_->getCacheKey() << "\ncondition: ["
     << condition_.getCacheKey(computeVariableToColumnMap()) << "]";
  return std::move(os).str();
}

// _____________________________________________________________________________
std::string OptionalJoinWithoutJoinColumns::getDescriptor() const {
  return "Cartesian Optional Join with condition " + condition_.getDescriptor();
}

// _____________________________________________________________________________
size_t OptionalJoinWithoutJoinColumns::getResultWidth() const {
  return left_->getResultWidth() + right_->getResultWidth();
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> OptionalJoinWithoutJoinColumns::resultSortedOn()
    const {
  // The left columns come first and the left rows stay in order, see
  // `joinInputs`.
  return left_->resultSortedOn();
}

// _____________________________________________________________________________
const Estimates& OptionalJoinWithoutJoinColumns::getEstimates() {
  if (!estimates_.has_value()) {
    estimates_ = computeEstimates(*left_, *right_);
  }
  return estimates_.value();
}

// _____________________________________________________________________________
float OptionalJoinWithoutJoinColumns::getMultiplicity(size_t col) {
  return getEstimates().multiplicities_.at(col);
}

// _____________________________________________________________________________
uint64_t OptionalJoinWithoutJoinColumns::getSizeEstimateBeforeLimit() {
  return getEstimates().sizeEstimate_;
}

// _____________________________________________________________________________
size_t OptionalJoinWithoutJoinColumns::getCostEstimate() {
  // The condition is evaluated on every pair, so the size of the Cartesian
  // product dominates the cost.
  //
  // NOTE: The costs of the children are added without saturation, as in
  // `TransitivePathBase::getCostEstimate`. Otherwise the total could be smaller
  // than their sum, and `RuntimeInformation::getOperationCostEstimate`, which
  // subtracts the costs of the children from the total, would wrap around. The
  // size estimate saturates at `ad_utility::SATURATED_ESTIMATE`, which leaves
  // room for this sum.
  return left_->getCostEstimate() + right_->getCostEstimate() +
         getSizeEstimateBeforeLimit();
}

// _____________________________________________________________________________
VariableToColumnMap OptionalJoinWithoutJoinColumns::computeVariableToColumnMap()
    const {
  return makeVarToColMapForJoinOperation(
      left_->getVariableColumns(), right_->getVariableColumns(), {},
      BinOpType::OptionalJoin, left_->getResultWidth(), true);
}

// _____________________________________________________________________________
Result OptionalJoinWithoutJoinColumns::computeResult(bool requestLaziness) {
  // The result is empty if the left input is, so the right input is not
  // computed then, as in the `Join`.
  auto createEmptyResult = [this]() -> Result {
    right_->getRootOperation()->updateRuntimeInformationWhenOptimizedOut();
    return {IdTable{getResultWidth(), allocator()}, resultSortedOn(),
            LocalVocab{allocator()}};
  };
  if (left_->knownEmptyResult()) {
    left_->getRootOperation()->updateRuntimeInformationWhenOptimizedOut();
    return createEmptyResult();
  }
  // Each left row is combined with all right rows, so only the left input can
  // be lazy.
  auto left = left_->getResult(true);
  checkCancellation();
  if (left->isFullyMaterialized() && left->idTableView().empty()) {
    return createEmptyResult();
  }
  auto right = right_->getResult(false);
  checkCancellation();

  auto action = [this, left = std::move(left), right = std::move(right)](
                    std::function<void(IdTable&, LocalVocab&)> yieldTable) {
    return joinInputs(*left, *right, std::move(yieldTable));
  };
  return qlever::joinHelpers::createResultFromAction(
      requestLaziness, std::move(action), resultSortedOn(), std::nullopt);
}

// _____________________________________________________________________________
Result::IdTableVocabPair OptionalJoinWithoutJoinColumns::joinInputs(
    const Result& left, const Result& right,
    std::function<void(IdTable&, LocalVocab&)> yieldTable) const {
  ad_utility::AddCombinedRowToIdTable rowAdder{
      0,
      IdTable{getResultWidth(), allocator()},
      cancellationHandle(),
      true,
      rowAdderBufferSize_,
      std::move(yieldTable)};
  // The rows that the `rowAdder` writes consist of the left columns followed
  // by the right columns, the condition is evaluated on these rows.
  //
  // NOTE 1: `addAllPairs` adds the pairs of a left row consecutively and the
  // left rows in order, as `OptionalJoinConditionFilterInOrder` requires. It
  // writes the row with UNDEF of a left row without a match in place of its
  // pairs, so the left rows stay in order.
  //
  // NOTE 2: Besides the inputs and the result, only the pairs that are not
  // filtered yet (at most `rowAdderBufferSize_`) and at most one left row (in
  // the filter) are stored.
  rowAdder.setRowFilter(std::make_unique<OptionalJoinConditionFilterInOrder>(
      OptionalJoinConditionEvaluator{*getExecutionContext(), condition_,
                                     computeVariableToColumnMap(),
                                     cancellationHandle(), allocator()},
      allocator()));

  auto allColumns = [](size_t numColumns) {
    return ::ranges::to_vector(
        ad_utility::integerRange(ColumnIndex{numColumns}));
  };
  auto rightView = qlever::joinHelpers::asSingleTableView(
      right, allColumns(right_->getResultWidth()));
  const size_t numRightRows = right.idTableView().numRows();
  auto leftBlocks = qlever::joinHelpers::resultToView(
      left, allColumns(left_->getResultWidth()));
  std::visit(
      [&](auto& blocks) {
        for (const auto& leftBlock : blocks) {
          rowAdder.setInput(leftBlock, rightView.at(0));
          addAllPairs(rowAdder, leftBlock.size(), numRightRows);
          // The left rows of this block get no more partners, and the block
          // may be gone before the next one is read.
          rowAdder.finishPreviousLeftRows();
        }
      },
      leftBlocks);
  return std::move(rowAdder).toIdTableVocabPair();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> OptionalJoinWithoutJoinColumns::cloneImpl() const {
  return cloneWithNewChildren({{left_->clone(), right_->clone()}, allocator()});
}

// _____________________________________________________________________________
std::unique_ptr<Operation> OptionalJoinWithoutJoinColumns::cloneWithNewChildren(
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const {
  return std::make_unique<OptionalJoinWithoutJoinColumns>(
      _executionContext, std::move(children.at(0)), std::move(children.at(1)),
      condition_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
OptionalJoinWithoutJoinColumns::makeTreeWithStrippedColumns(
    const std::set<Variable>& variables) const {
  // The children have to provide the requested variables and the variables of
  // the condition.
  columnStrippingHelpers::VarsRequiredFromSubtree vars{&variables};
  AD_CORRECTNESS_CHECK(
      vars.addVarsFromExpression(condition_) ==
          columnStrippingHelpers::VarsRequiredFromSubtree::AddVarsResult::
              Success,
      "Aggregate functions are not allowed in a `FILTER` clause");
  // The new `OptionalJoinWithoutJoinColumns` also exports the variables of the
  // condition that the parent did not request, the helper adds a
  // `StripColumns` operation for them.
  return columnStrippingHelpers::makeTreeWithOptionalStripOperation<
      OptionalJoinWithoutJoinColumns>(getExecutionContext(), variables,
                                      vars.stripSubtree(left_),
                                      vars.stripSubtree(right_), condition_);
}
