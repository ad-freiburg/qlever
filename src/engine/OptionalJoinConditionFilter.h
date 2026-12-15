// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONFILTER_H
#define QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONFILTER_H

#include <cstdint>
#include <limits>
#include <optional>
#include <vector>

#include "engine/AddCombinedRowToTable.h"
#include "engine/VariableToColumnMap.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/HashMap.h"

class QueryExecutionContext;

// Applies the condition of an `OptionalJoin` (the FILTERs of the OPTIONAL group
// that use variables from the left, see `isPartOfOptionalJoinCondition`) to the
// rows that an `AddCombinedRowToIdTable` writes, see `OptionalJoinRowFilter`
// for how the two work together. By the SPARQL standard, a pair of a left and
// a right row is only part of the result if the condition holds for the joined
// row. A left row for which this holds for none of its pairs is part of the
// result once, with UNDEF in all columns from the right.
//
// Terminology:
// - A *pair* is a row that the join writes from a left and a right row.
// - A pair *matches* if the condition holds for it.
// - A left row *has a match* if one of its pairs matches. Pairs that don't
//   match are removed.
// - A *candidate* is a left row that has pairs, but none of them has matched
//   so far. If it is finished without a match, it becomes its row with UNDEF on
//   the right. Until then, it is stored outside the result (only its columns
//   from the left), because the rows it would be written next to might already
//   be passed on.
//
// This is the common part of the three implementations below. Which one is
// used depends on the order in which the left rows are written.
class OptionalJoinConditionFilter
    : public ad_utility::AddCombinedRowToIdTable::OptionalJoinRowFilter {
 public:
  using LeftRowId = ad_utility::AddCombinedRowToIdTable::LeftRowId;
  using Matches = ql::span<
      const ad_utility::AddCombinedRowToIdTable::TargetIndexAndRowIndices>;

 private:
  const QueryExecutionContext& qec_;
  // A pair matches iff the effective boolean value of the `condition_` is
  // `true` for it. Several FILTERs are combined with `&&`. The object this
  // reference refers to has to stay alive longer than this filter.
  const sparqlExpression::SparqlExpressionPimpl& condition_;
  // The variables of the rows that the `AddCombinedRowToIdTable` writes, in
  // the order of its columns.
  VariableToColumnMap columns_;

 protected:
  ad_utility::SharedCancellationHandle cancellationHandle_;
  ad_utility::AllocatorWithLimit<Id> allocator_;

  OptionalJoinConditionFilter(
      const QueryExecutionContext& qec,
      const sparqlExpression::SparqlExpressionPimpl& condition,
      VariableToColumnMap columns,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator);

  // Return for each row in `[beginIdx, result.size())` of `result` whether the
  // condition holds for it, that is, whether its effective boolean value is
  // `true` (not `false` or an error).
  std::vector<char> evaluateCondition(const IdTable& result,
                                      size_t beginIdx) const;

  // Return for each row in `[beginIdx, result.size())` of `result` whether it
  // stays: The pairs in `matches` stay iff they match, all other rows (from
  // `addOptionalRow`) stay anyway.
  std::vector<char> rowsToKeep(const IdTable& result, size_t beginIdx,
                               Matches matches) const;

  // Overwrite row `rowIdx` of `result` with the row with UNDEF on the right
  // for row `leftRowIdx` of `leftColumns`.
  void writeRowWithoutMatch(IdTable& result, size_t rowIdx,
                            const IdTableView<0>& leftColumns,
                            size_t leftRowIdx) const;

  // Append row `leftRowIdx` of `leftColumns` to `candidates`. The
  // `candidates` are created without columns and get those of the
  // `leftColumns` with their first row, which is the first time that the
  // number of columns from the left is known. All later rows need the same
  // number of columns.
  static void addCandidate(IdTable& candidates,
                           const IdTableView<0>& leftColumns,
                           size_t leftRowIdx);

  // Append a row with UNDEF on the right to `result` for each of the
  // `candidateRowIndices` of `candidates`, which hold the columns from the
  // left.
  void appendRowsWithoutMatch(IdTable& result, const IdTable& candidates,
                              ql::span<const size_t> candidateRowIndices) const;
};

// The implementation for the case that the left rows are written in order:
// The pairs of a left row are written consecutively, and the indices of the
// left rows increase. The left input may only change after
// `finishPreviousLeftRows`.
//
// Then the result stays in order, and no row is ever inserted:
// `filterWrittenRows` goes once through the pairs. A left row ends when a row
// of another left row follows its last pair. If this happens in the same call
// and the left row has no match, its first pair in this call becomes its row
// with UNDEF.
//
// Only a left row whose pair is the last row of a call might get more pairs in
// the next call. Without a match so far, it becomes the only candidate. If the
// next call starts with another left row, `beforeWritingRows` appends the row
// with UNDEF of the candidate, otherwise `filterWrittenRows` continues it.
class OptionalJoinConditionFilterInOrder : public OptionalJoinConditionFilter {
  // The left row of the last pair written so far.
  std::optional<LeftRowId> lastLeftRow_;
  // False iff the last row written so far is a pair of the `lastLeftRow_`, so
  // that it might continue in the next call. Only for `checkLeftRowsInOrder`.
  bool lastLeftRowHasEnded_ = false;
  // The only candidate (zero or one row), which is the `lastLeftRow_`. If the
  // `lastLeftRow_` continues in the next call, it has a match so far iff there
  // is no candidate.
  //
  // NOTE: The candidate is a copy of its left row, because the hooks that
  // write it (`beforeWritingRows`, `finishPreviousLeftRows`) don't get the
  // left input. Its local vocab is covered by that of the current left input,
  // which doesn't change before the candidate is written.
  IdTable candidate_;

 public:
  OptionalJoinConditionFilterInOrder(
      const QueryExecutionContext& qec,
      const sparqlExpression::SparqlExpressionPimpl& condition,
      VariableToColumnMap columns,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator);

  // ___________________________________________________________________________
  void beforeWritingRows(IdTable& result, LeftRowId firstLeftRow) override;

  // ___________________________________________________________________________
  void filterWrittenRows(IdTable& result, size_t beginIdx, Matches matches,
                         std::uintptr_t leftTableIdentifier,
                         const IdTableView<0>& leftColumns,
                         const IdTableView<0>& leftInput,
                         const LocalVocab* localVocabOfLeftInput,
                         LocalVocab& localVocab) override;

  // ___________________________________________________________________________
  void finishPreviousLeftRows(IdTable& result, LocalVocab& localVocab) override;

 private:
  // Throw if the `matches` of a call to `filterWrittenRows` with the left input
  // `leftTableIdentifier` break the order that this class needs: The left
  // rows don't decrease, the left input only changes after
  // `finishPreviousLeftRows`, and the pairs of a left row are consecutive, also
  // across calls (no row of another left row between them).
  void checkLeftRowsInOrder(Matches matches,
                            std::uintptr_t leftTableIdentifier) const;

  // Append the single `candidate_` (if it exists) to the `result`, with the
  // columns of the right input filled with UNDEF. Remove that candidate
  // afterwards.
  void appendCandidate(IdTable& result);
};

// The common part of the two implementations below, which store a state for
// each left row that has pairs and is not finished. It doesn't implement the
// hooks of `OptionalJoinRowFilter`, so it is abstract.
class OptionalJoinConditionFilterWithStatePerLeftRow
    : public OptionalJoinConditionFilter {
  // For each left row that has pairs and is not finished: `MATCHED` if it has
  // a match, else the row of its candidate in `candidates_`.
  static constexpr size_t MATCHED = std::numeric_limits<size_t>::max();
  ad_utility::HashMapWithMemoryLimit<LeftRowId, size_t> stateOfLeftRow_;
  // The candidates, only the columns from the left. A candidate is invalid if
  // its left row has found a match after the candidate was added.
  IdTable candidates_;
  std::vector<char> isCandidateValid_;
  // Covers the Ids of the `candidates_`, whose left inputs might be gone when
  // they are written. It only contains the local vocabs of the left inputs of
  // the `candidates_`.
  LocalVocab candidatesVocab_;

 protected:
  OptionalJoinConditionFilterWithStatePerLeftRow(
      const QueryExecutionContext& qec,
      const sparqlExpression::SparqlExpressionPimpl& condition,
      VariableToColumnMap columns,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator);

  // Update the state of the left rows of the `matches` from the left input
  // `leftTableIdentifier`. `isKept` says for each of the written rows whether
  // it matches (see `rowsToKeep`). A left row without a match so far becomes a
  // candidate, its columns are taken from `leftColumns`. If there is a new
  // candidate, the `localVocabOfLeftInput` (if not `nullptr`) is added to the
  // `candidatesVocab_`.
  void updateStateOfLeftRows(const std::vector<char>& isKept, Matches matches,
                             std::uintptr_t leftTableIdentifier,
                             const IdTableView<0>& leftColumns,
                             const LocalVocab* localVocabOfLeftInput);

  // All left rows with a state are finished: Append a row with UNDEF on the
  // right to `result` for each valid candidate, add the local vocab of the
  // candidates to `localVocab`, and forget the state of these left rows.
  // Return the number of appended rows.
  size_t finishLeftRowsWithState(IdTable& result, LocalVocab& localVocab);
};

// The implementation for left rows in any order, for example if the left
// input has UNDEF in a join column. Then a left row can get more pairs until
// `finishPreviousLeftRows`, and only then the rows with UNDEF of the candidates
// are appended. So the result is no longer sorted if there are such rows, see
// `numRowsWithoutMatch()`.
//
// TODO<ninofrey> Until `finishPreviousLeftRows`, the state has an entry for
// each left row with pairs, and the invalid candidates are kept.
// `zipperJoinWithUndef` could often say earlier that a single left row is
// finished (e.g. one without UNDEF), but this needs changes in the join
// algorithm, the `OptionalJoin` and this interface.
class OptionalJoinConditionFilterOutOfOrder
    : public OptionalJoinConditionFilterWithStatePerLeftRow {
  // See `numRowsWithoutMatch()`.
  size_t numRowsWithoutMatch_ = 0;

 public:
  OptionalJoinConditionFilterOutOfOrder(
      const QueryExecutionContext& qec,
      const sparqlExpression::SparqlExpressionPimpl& condition,
      VariableToColumnMap columns,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator);

  // The left rows are only finished in `finishPreviousLeftRows`, so nothing is
  // done here.
  void beforeWritingRows([[maybe_unused]] IdTable& result,
                         [[maybe_unused]] LeftRowId firstLeftRow) override {}

  // ___________________________________________________________________________
  void filterWrittenRows(IdTable& result, size_t beginIdx, Matches matches,
                         std::uintptr_t leftTableIdentifier,
                         const IdTableView<0>& leftColumns,
                         const IdTableView<0>& leftInput,
                         const LocalVocab* localVocabOfLeftInput,
                         LocalVocab& localVocab) override;

  // ___________________________________________________________________________
  void finishPreviousLeftRows(IdTable& result, LocalVocab& localVocab) override;

  // The number of rows that `finishPreviousLeftRows` has appended so far, that
  // is, of left rows that have pairs, but no match. These rows are out of
  // order.
  size_t numRowsWithoutMatch() const { return numRowsWithoutMatch_; }
};

// The implementation for the case that the join writes the pairs sorted by
// their join value. The join value of a pair consists of the values of its
// left row in the join columns, which are the first `numJoinColumns` columns of
// the left input. It must not contain UNDEF. The join has to write the pairs in
// ascending order of their join value, and all pairs of a join value one after
// the other, without a row from `addOptionalRow` between them. The pairs of a
// left row, however, may be interleaved with those of other left rows: If the
// right rows of a join value span several blocks, the join pairs the left rows
// with one right block after the other.
//
// The result is then also sorted by its join columns, if it keeps them: In
// each join column, the row adder writes the value of the left row unless it
// is UNDEF. So the result row of a pair contains its join value there.
//
// In principle, every join whose left input has no UNDEF in the join columns
// writes the pairs in this order, even if the right input has UNDEF there: It
// pairs a left row with the right rows that have UNDEF while it handles this
// left row. This is not the case if the left input has UNDEF: The join pairs
// a left row that has UNDEF while it handles the matching right rows.
//
// TODO<ninofrey> So far, `OptionalJoin` uses this class only for one join
// column and if neither input has UNDEF. For UNDEF in the right input, the
// block-wise join first has to keep the order of the remaining left rows (see
// #4126). For several join columns, the join with UNDEF is not yet efficient.
//
// The left rows of a join value are finished as soon as a row after their last
// pair is written (a row of a later join value), or with
// `finishPreviousLeftRows`. Their rows with UNDEF are then inserted right after
// their last pair, so the result stays sorted by the join columns. Until then,
// each of them has a state, like for `OptionalJoinConditionFilterOutOfOrder`.
// This state has at most one entry and one candidate per left row of the
// current join value, and it is freed when the join value is finished.
//
// NOTE 1: The left rows of a join value that is complete in one call need no
// state if the pairs of each left row are consecutive. They are finished right
// away, see `finishLeftRowsInPlaceIfPossible`.
//
// NOTE 2: As for all filters, the join has to call `finishPreviousLeftRows`
// before it destroys a left input from which rows were added, see `LeftRowId`.
// This class needs it for two reasons: A left row with a state is identified
// by the address of its left input, and the `lastJoinValue_` may point into
// the local vocab of that input until `finishPreviousLeftRows` copies it. If
// the left rows of a join value span several blocks, the join therefore calls
// `finishPreviousLeftRows` also in the middle of the join value. The later left
// rows of that join value then get a new state.
class OptionalJoinConditionFilterSortedByJoinValue
    : public OptionalJoinConditionFilterWithStatePerLeftRow {
  // The number of join columns, see above.
  //
  // TODO<ninofrey> The number of join columns is only known at runtime, so each
  // comparison of two join values loops over the join columns, and
  // `filterWrittenRows` compares the join values of all neighboring pairs.
  // With many join values (few rows per join value), this might be slow.
  // Assess the performance, and consider making the number of join columns a
  // template parameter (via `ad_utility::callFixedSize`), also for the
  // `lastJoinValue_`.
  size_t numJoinColumns_;
  // The join value of the last pair written so far, with one entry per join
  // column. Empty before the first pair.
  std::vector<Id> lastJoinValue_;
  // Owns copies of the local vocab entries of the `lastJoinValue_` after
  // `finishPreviousLeftRows`, at most one per join column. Until then, the left
  // input that the `lastJoinValue_` comes from is alive (see `LeftRowId`).
  // Afterwards it may be destroyed, together with its local vocab, while the
  // `lastJoinValue_` is still compared to the join values of later inputs.
  LocalVocab lastJoinValueVocab_;
  // True iff the left rows with the `lastJoinValue_` are not yet finished, so
  // they have a state.
  bool lastJoinValueHasState_ = false;
  // True iff the last row written so far is a pair of the `lastJoinValue_`.
  // Only then may the next call continue with pairs of that join value. This
  // also holds after `finishPreviousLeftRows`, which only finishes the left
  // rows so far: more left rows of the same join value may follow.
  bool lastRowIsPairOfLastJoinValue_ = false;

 public:
  // The `numJoinColumns` (at least one) are the first columns of each left
  // input. The other arguments are those of `OptionalJoinConditionFilter`.
  OptionalJoinConditionFilterSortedByJoinValue(
      const QueryExecutionContext& qec,
      const sparqlExpression::SparqlExpressionPimpl& condition,
      VariableToColumnMap columns, size_t numJoinColumns,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator);

  // ___________________________________________________________________________
  void beforeWritingRows([[maybe_unused]] IdTable& result,
                         [[maybe_unused]] LeftRowId firstLeftRow) override {
    // Nothing to do: The left rows of a join value are finished in
    // `filterWrittenRows` as soon as a row of a later join value is written.
  }

  // ___________________________________________________________________________
  void filterWrittenRows(IdTable& result, size_t beginIdx, Matches matches,
                         std::uintptr_t leftTableIdentifier,
                         const IdTableView<0>& leftColumns,
                         const IdTableView<0>& leftInput,
                         const LocalVocab* localVocabOfLeftInput,
                         LocalVocab& localVocab) override;

  // ___________________________________________________________________________
  void finishPreviousLeftRows(IdTable& result, LocalVocab& localVocab) override;

 private:
  // The rows with UNDEF of the join values that one call to
  // `filterWrittenRows` finishes, and where they are inserted.
  struct RowsWithoutMatch {
    IdTable rows_;
    // For each of the `rows_`, the written row (relative to the first written
    // row of the call) right before which it is inserted. Sorted, because the
    // join values are finished in order.
    std::vector<size_t> beforeRowIdx_;
  };

  // Throw if the `pairs`, which are all pairs of one join value in the current
  // call (with their left rows in the `leftInput`), break the order that this
  // class needs: The join values increase (lexicographically) and have no
  // UNDEF, and the pairs of a join value are consecutive, also across calls.
  // `continuesLastJoinValue` says whether their join value is the
  // `lastJoinValue_`.
  void checkOrderOfPairs(Matches pairs, const IdTableView<0>& leftInput,
                         bool continuesLastJoinValue) const;

  // Finish the left rows of the `pairs` of a join value right away, if the
  // join value is complete in this call and the pairs of each left row are
  // consecutive. Return false and do nothing otherwise. The join value is not
  // complete if it continues from the previous call (`continuesLastJoinValue`)
  // or if its last pair is the last written row of this call (it might
  // continue in the next call). For each left row none of whose pairs is
  // kept, the first of its pairs becomes its row with UNDEF on the right (taken
  // from `leftColumns`), and it is marked as kept in `isKept`.
  //
  // NOTE: This is a shortcut for the most common case, which needs neither a
  // state nor candidates. The pairs of each left row are consecutive in a
  // materialized join, and in a block-wise join if the join value has its rows
  // in one block of each input. A row with UNDEF then stays among the pairs of
  // its join value instead of following them, so the result is still sorted by
  // the join columns.
  bool finishLeftRowsInPlaceIfPossible(IdTable& result, size_t beginIdx,
                                       Matches pairs,
                                       bool continuesLastJoinValue,
                                       const IdTableView<0>& leftColumns,
                                       std::vector<char>& isKept) const;

  // Replace each local vocab entry of the `lastJoinValue_` by a copy in a new
  // `lastJoinValueVocab_`. Called by `finishPreviousLeftRows`, after which the
  // left inputs seen so far may be destroyed.
  //
  // NOTE: This happens once per call of `finishPreviousLeftRows` (for a lazy
  // join about once per left block), not once per join value. It allocates
  // only if the `lastJoinValue_` contains a local vocab entry.
  void copyLocalVocabEntriesOfLastJoinValue();

  // Finish the left rows of the `lastJoinValue_`, if they have a state. Their
  // rows with UNDEF are added to `rowsWithoutMatch`, to be inserted right
  // before the written row `beforeRowIdx`, which follows the last pair of the
  // `lastJoinValue_`.
  void finishLastJoinValue(RowsWithoutMatch& rowsWithoutMatch,
                           size_t beforeRowIdx, LocalVocab& localVocab);

  // Replace the rows `[beginIdx, result.size())` of `result` by those for
  // which `isKept` is true, with the `rowsWithoutMatch` inserted. This happens
  // in place, without a second table.
  static void keepRowsAndInsert(IdTable& result, size_t beginIdx,
                                const std::vector<char>& isKept,
                                RowsWithoutMatch rowsWithoutMatch);
};

#endif  // QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONFILTER_H
