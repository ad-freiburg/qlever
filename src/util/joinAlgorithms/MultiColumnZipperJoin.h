// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_JOINALGORITHMS_MULTICOLUMNZIPPERJOIN_H
#define QLEVER_SRC_UTIL_JOINALGORITHMS_MULTICOLUMNZIPPERJOIN_H

#include <cstddef>

#include "backports/span.h"
#include "util/Exception.h"

namespace ad_utility {

namespace multiColumnZipperJoin::detail {
// The number of steps of the join between two calls of `checkCancellation`.
inline constexpr size_t STEPS_PER_CANCELLATION_CHECK = size_t{1} << 12;

// The implementation of `multiColumnZipperJoin` below.
template <typename Column, typename AddRows, typename CheckCancellation>
class Impl {
 private:
  ql::span<const Column> columnsA_;
  ql::span<const Column> columnsB_;
  const AddRows& addRows_;
  const CheckCancellation& checkCancellation_;
  size_t numSteps_ = 0;

 public:
  Impl(ql::span<const Column> columnsA, ql::span<const Column> columnsB,
       const AddRows& addRows, const CheckCancellation& checkCancellation)
      : columnsA_{columnsA},
        columnsB_{columnsB},
        addRows_{addRows},
        checkCancellation_{checkCancellation} {}

  // Join the rows `[beginA, endA)` of the first input with the rows `[beginB,
  // endB)` of the second input, which are known to be equal in all the columns
  // before `columnIndex`, and thus are sorted by the remaining columns.
  void join(size_t columnIndex, size_t beginA, size_t endA, size_t beginB,
            size_t endB) {
    const Column& columnA = columnsA_[columnIndex];
    const Column& columnB = columnsB_[columnIndex];
    bool isLastColumn = columnIndex + 1 == columnsA_.size();
    size_t a = beginA;
    size_t b = beginB;
    while (a < endA && b < endB) {
      step();
      // NOTE: For `Id`s, `==` and `<` are reliably inlined and cheap, which is
      // not the case for `ql::compareThreeWay`.
      if (!(columnA[a] == columnB[b])) {
        if (columnA[a] < columnB[b]) {
          ++a;
        } else {
          ++b;
        }
        continue;
      }
      // Find the rows of both inputs that are equal in this column.
      size_t endSameA = a + 1;
      while (endSameA < endA && columnA[endSameA] == columnA[a]) {
        step();
        ++endSameA;
      }
      size_t endSameB = b + 1;
      while (endSameB < endB && columnB[endSameB] == columnB[b]) {
        step();
        ++endSameB;
      }
      if (isLastColumn) {
        addRows_(a, endSameA, b, endSameB);
      } else {
        join(columnIndex + 1, a, endSameA, b, endSameB);
      }
      a = endSameA;
      b = endSameB;
    }
  }

 private:
  // Count one step of the join, and regularly check for cancellation.
  void step() {
    ++numSteps_;
    if (numSteps_ % STEPS_PER_CANCELLATION_CHECK == 0) {
      checkCancellation_();
    }
  }
};
}  // namespace multiColumnZipperJoin::detail

// Join two inputs on several columns: `columnsA` are the join columns of the
// first input, and `columnsB` the corresponding join columns of the second
// input. Both inputs have to be sorted lexicographically by their join columns
// (in the given order), and must not contain UNDEF values in the join columns.
//
// For each maximal range `[beginA, endA)` of rows of the first input and
// `[beginB, endB)` of rows of the second input that are equal in all the join
// columns, call `addRows(beginA, endA, beginB, endB)`. The calls are in
// ascending order of the rows. Call `checkCancellation()` regularly.
//
// NOTE: The join works column by column: it first finds the ranges of rows that
// are equal in the first column, and then joins them recursively on the
// remaining columns. This needs only comparisons of single entries of single
// columns, which is much cheaper than the lexicographic comparison of rows
// that a general zipper join on rows needs for each step.
template <typename Column, typename AddRows, typename CheckCancellation>
void multiColumnZipperJoinWithoutUndef(
    ql::span<const Column> columnsA, ql::span<const Column> columnsB,
    const AddRows& addRows, const CheckCancellation& checkCancellation) {
  AD_CONTRACT_CHECK(columnsA.size() == columnsB.size());
  AD_CONTRACT_CHECK(!columnsA.empty());
  multiColumnZipperJoin::detail::Impl impl{columnsA, columnsB, addRows,
                                           checkCancellation};
  impl.join(0, 0, columnsA.front().size(), 0, columnsB.front().size());
}
}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_JOINALGORITHMS_MULTICOLUMNZIPPERJOIN_H
