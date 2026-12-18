// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORROWS_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORROWS_H

#include <array>
#include <cstddef>
#include <cstdint>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include "global/Id.h"

// EXPERIMENTAL: The building blocks for an external sorter that stores its
// blocks as contiguous rows (and not as columns like an `IdTable`), so that a
// block can be sorted in place without first gathering the keys of the rows.
//
// A `Row<N>` holds the `N` `Id`s of a row of the `IdTable`, but in
// a different order: first the key columns of the sort (most significant key
// first), then all the other columns (see `columnOrder`). The order of the
// rows is then the lexicographic order of the first `NumKeys` entries, which
// `LessBranchless` computes without any branches.
namespace ad_utility::rowMajorRows {

template <size_t N>
using Row = std::array<Id, N>;

// Return the order in which the columns of an `IdTable` with `N` columns are
// stored in a `Row<N>` for a sort by the `keyColumns`: entry `i` of the row is
// column `result[i]` of the table.
template <size_t N, size_t NumKeys>
constexpr std::array<size_t, N> columnOrder(
    const std::array<size_t, NumKeys>& keyColumns) {
  std::array<size_t, N> result{};
  size_t next = 0;
  for (size_t key : keyColumns) {
    result[next++] = key;
  }
  for (size_t c = 0; c < N; ++c) {
    bool isKey = false;
    for (size_t key : keyColumns) {
      isKey = isKey || key == c;
    }
    if (!isKey) {
      result[next++] = c;
    }
  }
  return result;
}

// Compare the bits of the first `NumKeys` entries of two rows
// lexicographically, without branches (via the borrow of a multi-word
// subtraction on x86-64).
template <size_t N, size_t NumKeys>
struct LessBranchless {
  bool operator()(const Row<N>& a, const Row<N>& b) const {
#if defined(__x86_64__)
    unsigned char borrow = 0;
    unsigned long long difference;
    for (size_t k = NumKeys; k-- > 0;) {
      borrow =
          _subborrow_u64(borrow, a[k].getBits(), b[k].getBits(), &difference);
    }
    return borrow != 0;
#else
    bool less = false;
    for (size_t k = NumKeys; k-- > 0;) {
      const auto x = a[k].getBits();
      const auto y = b[k].getBits();
      less = (x < y) | ((x == y) & less);
    }
    return less;
#endif
  }
};

// The same comparison with an early exit at the first key that differs.
template <size_t N, size_t NumKeys>
struct LessBranchy {
  bool operator()(const Row<N>& a, const Row<N>& b) const {
    for (size_t k = 0; k < NumKeys; ++k) {
      if (a[k].getBits() != b[k].getBits()) {
        return a[k].getBits() < b[k].getBits();
      }
    }
    return false;
  }
};

// Write the `numRows` rows whose `i`-th entries are the elements of
// `columns[i]` to `rows`.
template <size_t N>
void columnsToRows(const std::array<const Id*, N>& columns,
                   Id* __restrict__ rows, size_t numRows) {
  for (size_t i = 0; i < numRows; ++i) {
    for (size_t c = 0; c < N; ++c) {
      rows[i * N + c] = columns[c][i];
    }
  }
}

// Write entry `position` of each of the `numRows` rows of width `N` that start
// at `rows` to `column`.
template <size_t N>
void rowsToColumn(const Id* rows, size_t position, Id* __restrict__ column,
                  size_t numRows) {
  for (size_t i = 0; i < numRows; ++i) {
    column[i] = rows[i * N + position];
  }
}

// Write entry `i` of each of the `numRows` rows of width `N` that start at
// `rows` to `columns[i]`, in a single pass over the rows.
template <size_t N>
void rowsToColumns(const Id* rows, const std::array<Id*, N>& columns,
                   size_t numRows) {
  // NOTE: The local copies tell the compiler that the pointers do not change
  // in the loop.
  std::array<Id* __restrict__, N> targets;
  for (size_t c = 0; c < N; ++c) {
    targets[c] = columns[c];
  }
  for (size_t i = 0; i < numRows; ++i) {
    for (size_t c = 0; c < N; ++c) {
      targets[c][i] = rows[i * N + c];
    }
  }
}

}  // namespace ad_utility::rowMajorRows

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORROWS_H
