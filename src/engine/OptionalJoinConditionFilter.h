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

#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "engine/RowFilter.h"
#include "engine/VariableToColumnMap.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/HashMap.h"

class QueryExecutionContext;

// Applies the condition of an `OptionalJoin` (the FILTERs of the OPTIONAL group
// that use variables from the left, see `isPartOfOptionalJoinCondition`) to the
// rows that an `AddCombinedRowToIdTable` writes. By the SPARQL standard, a pair
// of a left and a right row is only part of the result if the condition holds
// for the joined row. A left row without such a pair is part of the result
// once, with UNDEF in all columns from the right.
//
// The pairs for which the condition doesn't hold are removed when they are
// written. For the first such pair of a left row, the left row is stored as a
// candidate for its row with UNDEF on the right. The candidate becomes invalid
// as soon as the condition holds for another pair of the same left row. The
// valid candidates are written when the left rows are finished and get no
// more partners (`finishPreviousLeftRows`), at the latest when the result is
// moved out of the `AddCombinedRowToIdTable`. These rows are appended, so the
// result is no longer sorted. A left row is identified by its input and its
// index, see `WrittenRow`.
//
// The filter is deliberately more general than the materialized `optionalJoin`
// needs, so that a lazy `OptionalJoin` with a condition can build on it. The
// materialized join finishes all left rows at the end, when the left input is
// still complete, so a flag per left row would suffice there. The candidates
// (with their own local vocab), the address of the left input in `WrittenRow`,
// and `finishPreviousLeftRows` are only needed for the lazy join, which
// finishes the left rows per block, when the block may already be gone.
//
// Terminology:
// - A *pair* is a row that the join writes from a left and a right row.
// - A pair *matches* if the condition holds for it.
// - A *candidate* is a left row (only its columns from the left) that has at
//   least one pair, but no matching pair so far. It is stored outside of the
//   result (in `candidates_`) and becomes a row with UNDEF on the right when
//   its left row is *finished* (gets no more partners, see
//   `finishPreviousLeftRows`) without a match. If a matching pair comes later,
//   the candidate becomes invalid.
// - The *state* of a left row is `MATCHED` or the index of its candidate.
//
// If the left rows are written in order (`leftRowsInOrder`), the filter needs
// neither the state of all left rows nor more than one candidate. Then the
// pairs of a left row are written consecutively, and the rows of the left input
// come in increasing order. If a left row ends without a match, its first pair
// becomes the row with UNDEF on the right, so the order of the result is kept.
// Only the last left row of a call might get more pairs in the next call. If
// none of its pairs matches so far, it becomes the only candidate, so there is
// a candidate iff the last left row has no match so far. If one of its pairs
// in the next call matches, the candidate is dropped. Otherwise, its row with
// UNDEF is inserted at `begin` of the call in which the next left row starts,
// or appended by `finishPreviousLeftRows`. So the filter never changes
// a row that an earlier call has written, which might already be passed on by
// the blockwise callback of the `AddCombinedRowToIdTable`. The left input may
// only change after `finishPreviousLeftRows`, so the local vocab of the current
// left input covers the candidate.
class OptionalJoinConditionFilter : public ad_utility::RowFilter {
 public:
  using Condition = std::vector<sparqlExpression::SparqlExpressionPimpl>;

 private:
  const QueryExecutionContext& qec_;
  // The expressions of the condition. All of them have to evaluate to `true`
  // for a row to match (like several FILTER clauses, which behave like a
  // logical AND). The object this reference refers to has to stay alive longer
  // than this `OptionalJoinConditionFilter`.
  const Condition& condition_;
  // The variables of the rows that the `AddCombinedRowToIdTable` writes, in
  // the order of its columns.
  VariableToColumnMap columns_;
  // The columns from this one on come from the right input.
  size_t firstRightColumn_;
  ad_utility::SharedCancellationHandle cancellationHandle_;
  ad_utility::AllocatorWithLimit<Id> allocator_;

  // For each left row that has a partner and is not finished: `MATCHED` if the
  // condition holds for one of its pairs, else the row of its candidate in
  // `candidates_`.
  static constexpr size_t MATCHED = std::numeric_limits<size_t>::max();
  ad_utility::HashMapWithMemoryLimit<std::pair<const Id*, size_t>, size_t>
      stateOfLeftRow_;
  // The candidates, only the columns from the left (the columns from the right
  // are UNDEF). A candidate is invalid if its left row has found a match after
  // the candidate was added.
  IdTable candidates_;
  std::vector<char> isCandidateValid_;
  // Covers the Ids of the `candidates_`.
  LocalVocab candidatesVocab_;
  // See `numRowsWithoutMatch()`.
  size_t numRowsWithoutMatch_ = 0;

  // See the comment above the class.
  bool leftRowsInOrder_;
  // Only used if `leftRowsInOrder_`: the left row of the last written row.
  std::optional<std::pair<const Id*, size_t>> lastLeftRow_;

 public:
  OptionalJoinConditionFilter(
      const QueryExecutionContext& qec, const Condition& condition,
      VariableToColumnMap columns, size_t firstRightColumn,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator,
      bool leftRowsInOrder = false);

  void filterWrittenRows(IdTable& result, size_t begin,
                         ql::span<const ad_utility::WrittenRow> writtenRows,
                         const IdTableView<0>& leftColumns,
                         const LocalVocab& localVocab) override;
  void finishPreviousLeftRows(IdTable& result, LocalVocab& localVocab) override;

  // The number of rows that `finishPreviousLeftRows` has appended so far, that
  // is, of left rows that have partners, but none for which the condition
  // holds. These rows are out of order. With `leftRowsInOrder`, this is always
  // zero.
  size_t numRowsWithoutMatch() const { return numRowsWithoutMatch_; }

 private:
  // Return for each row in `[begin, end)` of `table` whether the condition
  // holds for it. Like for a `FILTER`, this is the case iff the effective
  // boolean value of all expressions is `true` (not `false` or an error).
  std::vector<char> evaluateCondition(const IdTable& table, size_t begin,
                                      size_t end) const;

  // Store row `row` of `leftColumns` as a new candidate.
  void addCandidate(const IdTableView<0>& leftColumns, size_t row);

  // Keep only the rows `begin + i` of `result` for which `isKept[i]` is true.
  // The order of the kept rows stays the same.
  void removeRowsThatAreNotKept(IdTable& result, size_t begin,
                                ql::span<const char> isKept) const;

  // The part of `filterWrittenRows` for `leftRowsInOrder_`, see the comment
  // above the class. `isKept` is as in `filterWrittenRows`.
  void filterLeftRowsInOrder(IdTable& result, size_t begin,
                             ql::span<const ad_utility::WrittenRow> writtenRows,
                             const IdTableView<0>& leftColumns,
                             const LocalVocab& localVocab,
                             std::vector<char> isKept);

  // Insert the only candidate as a row with UNDEF on the right at row `row` of
  // `result`. The rows from `row` on move back by one.
  void insertCandidate(IdTable& result, size_t row) const;

  // Append a row with UNDEF on the right to `result` for each valid candidate.
  void appendValidCandidates(IdTable& result, LocalVocab& localVocab);

  // Remove all candidates.
  void clearCandidates();
};

#endif  // QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONFILTER_H
