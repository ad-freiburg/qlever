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

#include "backports/algorithm.h"
#include "engine/QueryExecutionContext.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "util/Views.h"

// _____________________________________________________________________________
OptionalJoinConditionFilter::OptionalJoinConditionFilter(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : qec_{qec},
      condition_{condition},
      columns_{std::move(columns)},
      cancellationHandle_{std::move(cancellationHandle)},
      allocator_{std::move(allocator)} {}

// _____________________________________________________________________________
std::vector<char> OptionalJoinConditionFilter::evaluateCondition(
    const IdTable& result, size_t beginIdx) const {
  // Strings that are created while the condition is evaluated are not part of
  // the result.
  LocalVocab localVocab{allocator_};
  sparqlExpression::EvaluationContext context{
      qec_,       columns_,   result.asStaticView<0>(),
      allocator_, localVocab, cancellationHandle_};
  context._beginIndex = beginIdx;
  context._endIndex = result.size();
  std::vector<char> conditionHolds(result.size() - beginIdx);
  using ValueGetter = sparqlExpression::detail::EffectiveBooleanValueGetter;
  auto storeWhetherConditionHolds = [&](auto&& expressionResult) {
    auto values = sparqlExpression::detail::makeGenerator(
        AD_FWD(expressionResult), context.size(), &context);
    size_t rowIdx = 0;
    for (auto&& value : values) {
      conditionHolds[rowIdx] =
          ValueGetter{}(value, &context) == ValueGetter::Result::True;
      ++rowIdx;
    }
  };
  std::visit(storeWhetherConditionHolds,
             condition_.getPimpl()->evaluate(&context));
  cancellationHandle_->throwIfCancelled();
  return conditionHolds;
}

// _____________________________________________________________________________
std::vector<char> OptionalJoinConditionFilter::rowsToKeep(
    const IdTable& result, size_t beginIdx, Matches matches) const {
  std::vector<char> isKept(result.size() - beginIdx, 1);
  if (matches.empty()) {
    return isKept;
  }
  // The condition is evaluated for all rows, also for those that are not in
  // `matches`, because the evaluation needs a contiguous range of rows. So the
  // result is only used for the rows in `matches`, all other rows (from
  // `addOptionalRow`) stay.
  auto conditionHolds = evaluateCondition(result, beginIdx);
  for (const auto& match : matches) {
    isKept[match.targetIndex_] = conditionHolds[match.targetIndex_];
  }
  return isKept;
}

// _____________________________________________________________________________
void OptionalJoinConditionFilter::writeRowWithoutMatch(
    IdTable& result, size_t rowIdx, const IdTableView<0>& leftColumns,
    size_t leftRowIdx) const {
  // The values from the left row come first, the rest is UNDEF.
  IdTable::row_reference targetRow = result[rowIdx];
  auto rightColumnsBegin =
      ql::ranges::copy(leftColumns[leftRowIdx], targetRow.begin()).out;
  std::fill(rightColumnsBegin, targetRow.end(), Id::makeUndefined());
}

// _____________________________________________________________________________
void OptionalJoinConditionFilter::addCandidate(
    IdTable& candidates, const IdTableView<0>& leftColumns, size_t leftRowIdx) {
  if (candidates.numColumns() == 0) {
    candidates.setNumColumns(leftColumns.numColumns());
  }
  AD_CORRECTNESS_CHECK(candidates.numColumns() == leftColumns.numColumns());
  candidates.push_back(leftColumns[leftRowIdx]);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilter::appendRowsWithoutMatch(
    IdTable& result, const IdTable& candidates,
    ql::span<const size_t> candidateRowIndices) const {
  const size_t oldSize = result.size();
  result.resize(oldSize + candidateRowIndices.size());
  auto resultColumns = result.getColumns();
  auto candidateColumns = candidates.getColumns();
  // The columns from the left are copied from the candidates (`zip` stops
  // after the last of them).
  for (auto&& [target, source] :
       ::ranges::views::zip(resultColumns, candidateColumns)) {
    ql::ranges::transform(candidateRowIndices, target.begin() + oldSize,
                          [&source](size_t rowIdx) { return source[rowIdx]; });
  }
  for (auto&& column :
       resultColumns | ql::views::drop(candidates.numColumns())) {
    ql::ranges::fill(column.subspan(oldSize), Id::makeUndefined());
  }
}

// _____________________________________________________________________________
OptionalJoinConditionFilterInOrder::OptionalJoinConditionFilterInOrder(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : OptionalJoinConditionFilter{qec, condition, std::move(columns),
                                  std::move(cancellationHandle),
                                  std::move(allocator)},
      candidate_{0, allocator_} {}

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
    IdTable& result, size_t beginIdx, Matches matches,
    std::uintptr_t leftTableIdentifier, const IdTableView<0>& leftColumns,
    [[maybe_unused]] const IdTableView<0>& leftInput,
    [[maybe_unused]] const LocalVocab* localVocabOfLeftInput,
    [[maybe_unused]] LocalVocab& localVocab) {
  checkLeftRowsInOrder(matches, leftTableIdentifier);
  auto isKept = rowsToKeep(result, beginIdx, matches);
  // The first pair in this call of the `lastLeftRow_` (relative to `beginIdx`)
  // if that left row has no match so far, else `std::nullopt`. If the candidate
  // continues in this call, its first pair here is the first row of the call
  // (see `beforeWritingRows`). It stays the candidate until it ends or
  // matches, so its left row is copied only once.
  std::optional<size_t> firstPairIdxWithoutMatch;
  if (!candidate_.empty()) {
    AD_CORRECTNESS_CHECK(!matches.empty() && matches.front().targetIndex_ == 0);
    firstPairIdxWithoutMatch = 0;
  }
  // Called when the `lastLeftRow_` has ended: Without a match, its first pair
  // in this call becomes its row with UNDEF on the right, so it is no longer
  // the candidate.
  auto endLastLeftRow = [&]() {
    if (firstPairIdxWithoutMatch.has_value()) {
      writeRowWithoutMatch(result, beginIdx + firstPairIdxWithoutMatch.value(),
                           leftColumns, lastLeftRow_->rowIdx_);
      isKept[firstPairIdxWithoutMatch.value()] = 1;
    }
    candidate_.clear();
  };
  // TODO<ninofrey> Assess the performance for left rows with very few pairs
  // (e.g. 1 to 3). It might be faster to first collect them and then write
  // their rows with UNDEF and handle the candidate in a batch.
  for (const auto& [targetIdx, rowIndices] : matches) {
    const LeftRowId leftRow{leftTableIdentifier, rowIndices[0]};
    if (leftRow != lastLeftRow_) {
      endLastLeftRow();
      lastLeftRow_ = leftRow;
      firstPairIdxWithoutMatch = targetIdx;
    }
    if (isKept[targetIdx]) {
      firstPairIdxWithoutMatch.reset();
    }
  }
  // The `lastLeftRow_` has ended iff the last row of this call is not one of
  // its pairs, because rows from `addOptionalRow` after it belong to later left
  // rows. Otherwise, it might get more pairs in the next call.
  lastLeftRowHasEnded_ =
      matches.empty() || matches.back().targetIndex_ + 1 != isKept.size();
  if (lastLeftRowHasEnded_) {
    endLastLeftRow();
  } else if (!firstPairIdxWithoutMatch.has_value()) {
    // The `lastLeftRow_` has a match, possibly the candidate in this call.
    candidate_.clear();
  } else if (candidate_.empty()) {
    addCandidate(candidate_, leftColumns, lastLeftRow_->rowIdx_);
  }
  result.keepOnlyRows(beginIdx, isKept);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterInOrder::checkLeftRowsInOrder(
    Matches matches, std::uintptr_t leftTableIdentifier) const {
  // `AddCombinedRowToIdTable` writes the pairs in the order in which they were
  // added, so they are sorted by their row in `result`.
  AD_EXPENSIVE_CHECK(
      ql::ranges::is_sorted(matches, ql::ranges::less{},
                            &ad_utility::AddCombinedRowToIdTable::
                                TargetIndexAndRowIndices::targetIndex_));
  // The left row of the previous pair, and the row in this call that the next
  // pair of that left row must have. Before the first pair, this is the
  // `lastLeftRow_`, which can only continue with the first row of this call.
  std::optional<LeftRowId> previousLeftRow = lastLeftRow_;
  std::optional<size_t> nextPairIdxOfPreviousLeftRow;
  if (!lastLeftRowHasEnded_) {
    nextPairIdxOfPreviousLeftRow = 0;
  }
  for (const auto& [targetIdx, rowIndices] : matches) {
    const LeftRowId leftRow{leftTableIdentifier, rowIndices[0]};
    if (leftRow == previousLeftRow) {
      // Otherwise a row of a later left row (from `addOptionalRow`, or at the
      // start of this call) came between this pair and the previous one.
      AD_CORRECTNESS_CHECK(targetIdx == nextPairIdxOfPreviousLeftRow,
                           "The pairs of a left row are not consecutive");
    } else {
      AD_CORRECTNESS_CHECK(
          !previousLeftRow.has_value() ||
              (previousLeftRow->leftTableIdentifier_ == leftTableIdentifier &&
               previousLeftRow->rowIdx_ < leftRow.rowIdx_),
          "The left rows are not written in order");
    }
    previousLeftRow = leftRow;
    nextPairIdxOfPreviousLeftRow = targetIdx + 1;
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
OptionalJoinConditionFilterWithStatePerLeftRow::
    OptionalJoinConditionFilterWithStatePerLeftRow(
        const QueryExecutionContext& qec,
        const sparqlExpression::SparqlExpressionPimpl& condition,
        VariableToColumnMap columns,
        ad_utility::SharedCancellationHandle cancellationHandle,
        ad_utility::AllocatorWithLimit<Id> allocator)
    : OptionalJoinConditionFilter{qec, condition, std::move(columns),
                                  std::move(cancellationHandle),
                                  std::move(allocator)},
      stateOfLeftRow_{allocator_},
      candidates_{0, allocator_},
      candidatesVocab_{allocator_} {}

// _____________________________________________________________________________
void OptionalJoinConditionFilterWithStatePerLeftRow::updateStateOfLeftRows(
    const std::vector<char>& isKept, Matches matches,
    std::uintptr_t leftTableIdentifier, const IdTableView<0>& leftColumns,
    const LocalVocab* localVocabOfLeftInput) {
  const size_t numCandidatesBefore = candidates_.size();
  for (const auto& [targetIdx, rowIndices] : matches) {
    const LeftRowId leftRow{leftTableIdentifier, rowIndices[0]};
    if (isKept[targetIdx]) {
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
      addCandidate(candidates_, leftColumns, leftRow.rowIdx_);
      isCandidateValid_.push_back(1);
    }
  }
  if (candidates_.size() > numCandidatesBefore &&
      localVocabOfLeftInput != nullptr) {
    candidatesVocab_.mergeWith(*localVocabOfLeftInput);
  }
}

// _____________________________________________________________________________
size_t OptionalJoinConditionFilterWithStatePerLeftRow::finishLeftRowsWithState(
    IdTable& result, LocalVocab& localVocab) {
  auto validRowIndices =
      ::ranges::to_vector(ad_utility::integerRange(isCandidateValid_.size()) |
                          ql::views::filter([this](size_t rowIdx) {
                            return isCandidateValid_[rowIdx];
                          }));
  if (!validRowIndices.empty()) {
    appendRowsWithoutMatch(result, candidates_, validRowIndices);
    localVocab.mergeWith(candidatesVocab_);
  }
  // The finished left rows get no more pairs, so their state is no longer
  // needed.
  stateOfLeftRow_.clear();
  candidates_.clear();
  isCandidateValid_.clear();
  // An empty `candidatesVocab_` is kept, because a new `LocalVocab` allocates.
  // It covers no Ids, since `mergeWith` doesn't add empty word sets.
  if (!candidatesVocab_.empty()) {
    candidatesVocab_ = LocalVocab{allocator_};
  }
  return validRowIndices.size();
}

// _____________________________________________________________________________
OptionalJoinConditionFilterOutOfOrder::OptionalJoinConditionFilterOutOfOrder(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : OptionalJoinConditionFilterWithStatePerLeftRow{
          qec, condition, std::move(columns), std::move(cancellationHandle),
          std::move(allocator)} {}

// _____________________________________________________________________________
void OptionalJoinConditionFilterOutOfOrder::filterWrittenRows(
    IdTable& result, size_t beginIdx, Matches matches,
    std::uintptr_t leftTableIdentifier, const IdTableView<0>& leftColumns,
    [[maybe_unused]] const IdTableView<0>& leftInput,
    const LocalVocab* localVocabOfLeftInput,
    [[maybe_unused]] LocalVocab& localVocab) {
  auto isKept = rowsToKeep(result, beginIdx, matches);
  updateStateOfLeftRows(isKept, matches, leftTableIdentifier, leftColumns,
                        localVocabOfLeftInput);
  result.keepOnlyRows(beginIdx, isKept);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterOutOfOrder::finishPreviousLeftRows(
    IdTable& result, LocalVocab& localVocab) {
  numRowsWithoutMatch_ += finishLeftRowsWithState(result, localVocab);
}

namespace {
// The join value of the left row `leftRowIdx` of the `leftInput`, that is, its
// values in the first `numJoinColumns` columns, as a view.
auto joinValueOf(const IdTableView<0>& leftInput, size_t leftRowIdx,
                 size_t numJoinColumns) {
  return ad_utility::integerRange(numJoinColumns) |
         ql::views::transform([&leftInput, leftRowIdx](size_t columnIdx) {
           return leftInput(leftRowIdx, columnIdx);
         });
}
}  // namespace

// _____________________________________________________________________________
OptionalJoinConditionFilterSortedByJoinValue::
    OptionalJoinConditionFilterSortedByJoinValue(
        const QueryExecutionContext& qec,
        const sparqlExpression::SparqlExpressionPimpl& condition,
        VariableToColumnMap columns, size_t numJoinColumns,
        ad_utility::SharedCancellationHandle cancellationHandle,
        ad_utility::AllocatorWithLimit<Id> allocator)
    : OptionalJoinConditionFilterWithStatePerLeftRow{qec, condition,
                                                     std::move(columns),
                                                     std::move(
                                                         cancellationHandle),
                                                     std::move(allocator)},
      numJoinColumns_{numJoinColumns},
      lastJoinValueVocab_{allocator_} {
  AD_CONTRACT_CHECK(numJoinColumns_ > 0);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterSortedByJoinValue::filterWrittenRows(
    IdTable& result, size_t beginIdx, Matches matches,
    std::uintptr_t leftTableIdentifier, const IdTableView<0>& leftColumns,
    const IdTableView<0>& leftInput, const LocalVocab* localVocabOfLeftInput,
    LocalVocab& localVocab) {
  AD_CORRECTNESS_CHECK(leftInput.numColumns() >= numJoinColumns_);
  auto isKept = rowsToKeep(result, beginIdx, matches);
  auto joinValue = [this, &leftInput](const auto& pair) {
    return joinValueOf(leftInput, pair.rowIndices_[0], numJoinColumns_);
  };
  auto haveSameJoinValue = [&joinValue](const auto& a, const auto& b) {
    return ql::ranges::equal(joinValue(a), joinValue(b));
  };
  RowsWithoutMatch rowsWithoutMatch{IdTable{result.numColumns(), allocator_},
                                    {}};
  // The end of the pairs of the `lastJoinValue_` in this call (relative to
  // `beginIdx`), or 0 if it has no pairs in this call.
  size_t endOfLastJoinValue = 0;
  for (auto pairsOfJoinValue :
       ::ranges::views::chunk_by(matches, haveSameJoinValue)) {
    Matches pairs{pairsOfJoinValue.begin(), pairsOfJoinValue.end()};
    auto value = joinValue(pairs.front());
    const bool continuesLastJoinValue =
        ql::ranges::equal(value, lastJoinValue_);
    checkOrderOfPairs(pairs, leftInput, continuesLastJoinValue);
    if (!continuesLastJoinValue) {
      finishLastJoinValue(rowsWithoutMatch, endOfLastJoinValue, localVocab);
      lastJoinValue_.assign(value.begin(), value.end());
    }
    endOfLastJoinValue = pairs.back().targetIndex_ + 1;
    if (finishLeftRowsInPlaceIfPossible(result, beginIdx, pairs,
                                        continuesLastJoinValue, leftColumns,
                                        isKept)) {
      continue;
    }
    lastJoinValueHasState_ = true;
    updateStateOfLeftRows(isKept, pairs, leftTableIdentifier, leftColumns,
                          localVocabOfLeftInput);
  }
  // If the last row of this call is not a pair of the `lastJoinValue_`, finish
  // that join value now. This happens iff the call ends with rows from
  // `addOptionalRow` (left rows without a partner, which have larger join
  // values), in particular if it has no pairs at all (then `endOfLastJoinValue`
  // is 0, and the rows with UNDEF come before all rows of this call). Since the
  // rows are sorted by the join value, no more pairs of the `lastJoinValue_`
  // can follow. Otherwise, they may continue in the next call, and the join
  // value is finished there or by `finishPreviousLeftRows`.
  lastRowIsPairOfLastJoinValue_ = endOfLastJoinValue == isKept.size();
  if (!lastRowIsPairOfLastJoinValue_) {
    finishLastJoinValue(rowsWithoutMatch, endOfLastJoinValue, localVocab);
  }
  keepRowsAndInsert(result, beginIdx, isKept, std::move(rowsWithoutMatch));
}

// _____________________________________________________________________________
bool OptionalJoinConditionFilterSortedByJoinValue::
    finishLeftRowsInPlaceIfPossible(IdTable& result, size_t beginIdx,
                                    Matches pairs, bool continuesLastJoinValue,
                                    const IdTableView<0>& leftColumns,
                                    std::vector<char>& isKept) const {
  auto leftRowIdxOf = [](const auto& pair) { return pair.rowIndices_[0]; };
  // If the pairs are sorted by their left row, the pairs of each left row are
  // consecutive. The joins write the left rows of a join value in order, so
  // this is the case unless the pairs of the left rows are interleaved.
  if (continuesLastJoinValue ||
      pairs.back().targetIndex_ + 1 == isKept.size() ||
      !ql::ranges::is_sorted(pairs, ql::ranges::less{}, leftRowIdxOf)) {
    return false;
  }
  auto haveSameLeftRow = [&leftRowIdxOf](const auto& a, const auto& b) {
    return leftRowIdxOf(a) == leftRowIdxOf(b);
  };
  auto isPairKept = [&isKept](const auto& pair) {
    return isKept[pair.targetIndex_] != 0;
  };
  for (auto pairsOfLeftRow :
       ::ranges::views::chunk_by(pairs, haveSameLeftRow)) {
    if (ql::ranges::any_of(pairsOfLeftRow, isPairKept)) {
      continue;
    }
    // The left row has no match, so its first pair becomes its row with UNDEF.
    const auto& firstPair = *pairsOfLeftRow.begin();
    const size_t rowWithUndefIdx = firstPair.targetIndex_;
    writeRowWithoutMatch(result, beginIdx + rowWithUndefIdx, leftColumns,
                         leftRowIdxOf(firstPair));
    isKept[rowWithUndefIdx] = 1;
  }
  return true;
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterSortedByJoinValue::checkOrderOfPairs(
    Matches pairs, const IdTableView<0>& leftInput,
    bool continuesLastJoinValue) const {
  if (continuesLastJoinValue) {
    // The pairs of the `lastJoinValue_` continue those of the previous call
    // (maybe after `finishPreviousLeftRows`), so no other row may come before
    // them.
    AD_CORRECTNESS_CHECK(
        lastRowIsPairOfLastJoinValue_ && pairs.front().targetIndex_ == 0,
        "The pairs of a join value are not consecutive");
  } else {
    auto joinValue =
        joinValueOf(leftInput, pairs.front().rowIndices_[0], numJoinColumns_);
    AD_CORRECTNESS_CHECK(ql::ranges::none_of(joinValue, Id::isUndefinedL),
                         "A join column of a left row is UNDEF");
    // An empty `lastJoinValue_` (before the first pair) is smaller than any
    // join value.
    AD_CORRECTNESS_CHECK(
        ql::ranges::lexicographical_compare(lastJoinValue_, joinValue),
        "The pairs are not written sorted by the join value");
  }
  // The rows from `addOptionalRow` have other join values, so they never come
  // between the pairs of a join value.
  AD_CORRECTNESS_CHECK(pairs.back().targetIndex_ + 1 ==
                           pairs.front().targetIndex_ + pairs.size(),
                       "The pairs of a join value are not consecutive");
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterSortedByJoinValue::finishLastJoinValue(
    RowsWithoutMatch& rowsWithoutMatch, size_t beforeRowIdx,
    LocalVocab& localVocab) {
  if (!lastJoinValueHasState_) {
    return;
  }
  auto& [rows, beforeRowIdxOfRows] = rowsWithoutMatch;
  finishLeftRowsWithState(rows, localVocab);
  // All rows that were just appended are inserted before `beforeRowIdx`.
  beforeRowIdxOfRows.resize(rows.size(), beforeRowIdx);
  lastJoinValueHasState_ = false;
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterSortedByJoinValue::keepRowsAndInsert(
    IdTable& result, size_t beginIdx, const std::vector<char>& isKept,
    RowsWithoutMatch rowsWithoutMatch) {
  result.keepOnlyRows(beginIdx, isKept);
  // Turn each `beforeRowIdx` (a written row) into the index in `result` before
  // which `insertRows` inserts the row: After `keepOnlyRows`, a row of
  // `rowsWithoutMatch` comes right after the kept rows before its written row.
  // `numKeptRows` counts the kept rows before the written row `rowIdx`.
  size_t rowIdx = 0;
  size_t numKeptRows = 0;
  for (size_t& beforeRowIdx : rowsWithoutMatch.beforeRowIdx_) {
    numKeptRows += std::count(isKept.begin() + rowIdx,
                              isKept.begin() + beforeRowIdx, char{1});
    rowIdx = beforeRowIdx;
    beforeRowIdx = beginIdx + numKeptRows;
  }
  result.insertRows(rowsWithoutMatch.rows_, rowsWithoutMatch.beforeRowIdx_);
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterSortedByJoinValue::finishPreviousLeftRows(
    IdTable& result, LocalVocab& localVocab) {
  // The left rows with a state belong to the `lastJoinValue_`, whose last pair
  // is the last row written so far, so their rows with UNDEF come right after
  // it.
  finishLeftRowsWithState(result, localVocab);
  lastJoinValueHasState_ = false;
  copyLocalVocabEntriesOfLastJoinValue();
}

// _____________________________________________________________________________
void OptionalJoinConditionFilterSortedByJoinValue::
    copyLocalVocabEntriesOfLastJoinValue() {
  auto isLocalVocabEntry = [](Id id) {
    return id.getDatatype() == Datatype::LocalVocabIndex;
  };
  if (ql::ranges::none_of(lastJoinValue_, isLocalVocabEntry)) {
    return;
  }
  // The entries might be owned by the old `lastJoinValueVocab_`, so it is only
  // replaced after the copy.
  LocalVocab vocab{allocator_};
  for (Id& id : lastJoinValue_ | ql::views::filter(isLocalVocabEntry)) {
    id = Id::makeFromLocalVocabIndex(
        vocab.getIndexAndAddIfNotContained(*id.getLocalVocabIndex()));
  }
  lastJoinValueVocab_ = std::move(vocab);
}
