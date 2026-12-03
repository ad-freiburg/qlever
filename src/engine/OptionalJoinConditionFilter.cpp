// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/OptionalJoinConditionFilter.h"

#include <array>

#include "engine/QueryExecutionContext.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"

// _____________________________________________________________________________
OptionalJoinConditionFilter::OptionalJoinConditionFilter(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns, size_t firstRightColumn,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : qec_{qec},
      condition_{condition},
      columns_{std::move(columns)},
      firstRightColumn_{firstRightColumn},
      cancellationHandle_{std::move(cancellationHandle)},
      allocator_{std::move(allocator)} {}

// _____________________________________________________________________________
std::vector<char> OptionalJoinConditionFilter::evaluateCondition(
    const IdTable& result, size_t begin) const {
  // Strings that are created while the condition is evaluated are not part of
  // the result.
  LocalVocab localVocab{allocator_};
  sparqlExpression::EvaluationContext context{
      qec_,       columns_,   result.asStaticView<0>(),
      allocator_, localVocab, cancellationHandle_};
  context._beginIndex = begin;
  context._endIndex = result.size();
  std::vector<char> conditionHolds(result.size() - begin);
  using ValueGetter = sparqlExpression::detail::EffectiveBooleanValueGetter;
  auto storeWhetherConditionHolds = [&](auto&& expressionResult) {
    auto values = sparqlExpression::detail::makeGenerator(
        AD_FWD(expressionResult), context.size(), &context);
    size_t i = 0;
    for (auto&& value : values) {
      conditionHolds[i] =
          ValueGetter{}(value, &context) == ValueGetter::Result::True;
      ++i;
    }
  };
  std::visit(storeWhetherConditionHolds,
             condition_.getPimpl()->evaluate(&context));
  cancellationHandle_->throwIfCancelled();
  return conditionHolds;
}

// _____________________________________________________________________________
std::vector<char> OptionalJoinConditionFilter::rowsToKeep(
    const IdTable& result, size_t begin, Matches matches) const {
  std::vector<char> isKept(result.size() - begin, 1);
  if (matches.empty()) {
    return isKept;
  }
  // The condition is evaluated for all rows, also for those that are not in
  // `matches`, because the evaluation needs a contiguous range of rows.
  auto conditionHolds = evaluateCondition(result, begin);
  for (const auto& match : matches) {
    isKept[match.targetIndex_] = conditionHolds[match.targetIndex_];
  }
  return isKept;
}

// _____________________________________________________________________________
void OptionalJoinConditionFilter::writeRowWithoutMatch(
    IdTable& result, size_t row, const IdTableView<0>& leftColumns,
    size_t leftRow) const {
  auto resultColumns = result.getColumns();
  // The columns from the left are copied (`zip` stops after the last of them).
  for (auto&& [target, source] :
       ::ranges::views::zip(resultColumns, leftColumns.getColumns())) {
    target[row] = source[leftRow];
  }
  for (auto&& column : resultColumns | ql::views::drop(firstRightColumn_)) {
    column[row] = Id::makeUndefined();
  }
}

// _____________________________________________________________________________
void OptionalJoinConditionFilter::appendRowsWithoutMatch(
    IdTable& result, const IdTable& candidates,
    ql::span<const size_t> candidateRows) const {
  const size_t oldSize = result.size();
  result.resize(oldSize + candidateRows.size());
  auto resultColumns = result.getColumns();
  auto candidateColumns = candidates.getColumns();
  // The columns from the left are copied from the candidates (`zip` stops
  // after the last of them).
  for (auto&& [target, source] :
       ::ranges::views::zip(resultColumns, candidateColumns)) {
    ql::ranges::transform(candidateRows, target.begin() + oldSize,
                          [&source](size_t row) { return source[row]; });
  }
  for (auto&& column : resultColumns | ql::views::drop(firstRightColumn_)) {
    ql::ranges::fill(column.subspan(oldSize), Id::makeUndefined());
  }
}

// _____________________________________________________________________________
OptionalJoinConditionFilterInOrder::OptionalJoinConditionFilterInOrder(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns, size_t firstRightColumn,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : OptionalJoinConditionFilter{qec,
                                  condition,
                                  std::move(columns),
                                  firstRightColumn,
                                  std::move(cancellationHandle),
                                  std::move(allocator)},
      candidate_{firstRightColumn_, allocator_} {}

// _____________________________________________________________________________
void OptionalJoinConditionFilterInOrder::beforeWritingRows(
    IdTable& result, LeftRowId firstLeftRow) {
  // If this call starts with another left row than the last one so far, the
  // left row of the candidate (if there is one) has ended exactly with the
  // previous call, so its row with UNDEF comes right before the rows of this
  // call.
  if (firstLeftRow != lastLeftRow_) {
    appendCandidate(result);
  }
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterInOrder::filterWrittenRows(
    IdTable& result, size_t begin, Matches matches,
    const Id* leftTableIdentifier, const IdTableView<0>& leftColumns,
    [[maybe_unused]] const LocalVocab& localVocab) {
  AD_CORRECTNESS_CHECK(leftColumns.numColumns() == firstRightColumn_);
  auto isKept = rowsToKeep(result, begin, matches);
  // Handle the pairs of each left row at once.
  size_t i = 0;
  while (i < matches.size()) {
    const size_t leftRow = matches[i].rowIndices_[0];
    const size_t end = std::find_if(matches.begin() + i, matches.end(),
                                    [leftRow](const auto& match) {
                                      return match.rowIndices_[0] != leftRow;
                                    }) -
                       matches.begin();
    filterPairsOfLeftRow(result, begin, matches.subspan(i, end - i),
                         {leftTableIdentifier, leftRow}, end == matches.size(),
                         leftColumns, isKept);
    i = end;
  }
  result.keepOnlyRows(begin, isKept);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterInOrder::filterPairsOfLeftRow(
    IdTable& result, size_t begin, Matches pairs, LeftRowId leftRow,
    bool isLastLeftRow, const IdTableView<0>& leftColumns,
    std::vector<char>& isKept) {
  AD_CORRECTNESS_CHECK(
      !lastLeftRow_.has_value() ||
          (lastLeftRow_->leftTableIdentifier_ == leftRow.leftTableIdentifier_ &&
           lastLeftRow_->rowIdx_ <= leftRow.rowIdx_),
      "The left rows are not written in order");
  // If there is a candidate, `beforeWritingRows` has made sure that these are
  // further pairs of its left row.
  AD_CORRECTNESS_CHECK(candidate_.empty() || leftRow == lastLeftRow_.value());
  lastLeftRow_ = leftRow;
  const bool hasMatch = ql::ranges::any_of(
      pairs, [&isKept](const auto& pair) { return isKept[pair.targetIndex_]; });
  if (hasMatch) {
    candidate_.clear();
  } else if (isLastLeftRow) {
    // The left row might get more pairs in the next call. It is already the
    // candidate if its pairs continue.
    if (candidate_.empty()) {
      candidate_.push_back(leftColumns[leftRow.rowIdx_]);
    }
  } else {
    // The left row has ended without a match, so its first pair in this call
    // becomes its row with UNDEF on the right.
    const size_t firstPair = pairs.front().targetIndex_;
    writeRowWithoutMatch(result, begin + firstPair, leftColumns,
                         leftRow.rowIdx_);
    isKept[firstPair] = 1;
    candidate_.clear();
  }
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterInOrder::finishPreviousLeftRows(
    IdTable& result, [[maybe_unused]] LocalVocab& localVocab) {
  appendCandidate(result);
  lastLeftRow_.reset();
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterInOrder::appendCandidate(IdTable& result) {
  if (candidate_.empty()) {
    return;
  }
  static constexpr std::array<size_t, 1> onlyRow{0};
  appendRowsWithoutMatch(result, candidate_, onlyRow);
  candidate_.clear();
}

// _____________________________________________________________________________
OptionalJoinConditionFilterOutOfOrder::OptionalJoinConditionFilterOutOfOrder(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns, size_t firstRightColumn,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : OptionalJoinConditionFilter{qec,
                                  condition,
                                  std::move(columns),
                                  firstRightColumn,
                                  std::move(cancellationHandle),
                                  std::move(allocator)},
      stateOfLeftRow_{allocator_},
      candidates_{firstRightColumn_, allocator_},
      candidatesVocab_{allocator_} {}

// _____________________________________________________________________________
void OptionalJoinConditionFilterOutOfOrder::filterWrittenRows(
    IdTable& result, size_t begin, Matches matches,
    const Id* leftTableIdentifier, const IdTableView<0>& leftColumns,
    const LocalVocab& localVocab) {
  AD_CORRECTNESS_CHECK(leftColumns.numColumns() == firstRightColumn_);
  auto isKept = rowsToKeep(result, begin, matches);
  const size_t numCandidatesBefore = candidates_.size();
  for (const auto& [targetIndex, rowIndices] : matches) {
    const LeftRowId leftRow{leftTableIdentifier, rowIndices[0]};
    if (isKept[targetIndex]) {
      // The pair matches. If an earlier pair of its left row has added a
      // candidate, that candidate is now invalid.
      auto& state = stateOfLeftRow_.try_emplace(leftRow, MATCHED).first->second;
      if (state != MATCHED) {
        isCandidateValid_.at(state) = 0;
        state = MATCHED;
      }
    } else if (stateOfLeftRow_.try_emplace(leftRow, candidates_.size())
                   .second) {
      // The pair doesn't match, and it is the first pair of its left row, so
      // the left row becomes a candidate.
      candidates_.push_back(leftColumns[leftRow.rowIdx_]);
      isCandidateValid_.push_back(1);
    }
  }
  if (candidates_.size() > numCandidatesBefore) {
    candidatesVocab_.mergeWith(localVocab);
  }
  result.keepOnlyRows(begin, isKept);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterOutOfOrder::finishPreviousLeftRows(
    IdTable& result, LocalVocab& localVocab) {
  auto validRows = ::ranges::to_vector(
      ql::views::iota(size_t{0}, isCandidateValid_.size()) |
      ql::views::filter([this](size_t row) { return isCandidateValid_[row]; }));
  if (!validRows.empty()) {
    appendRowsWithoutMatch(result, candidates_, validRows);
    localVocab.mergeWith(candidatesVocab_);
    numRowsWithoutMatch_ += validRows.size();
  }
  // The finished left rows get no more pairs, so their state is no longer
  // needed.
  stateOfLeftRow_.clear();
  candidates_.clear();
  isCandidateValid_.clear();
  candidatesVocab_ = LocalVocab{allocator_};
}
