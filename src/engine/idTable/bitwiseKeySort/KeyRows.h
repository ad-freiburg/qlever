// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_KEYROWS_H
#define QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_KEYROWS_H

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "engine/idTable/bitwiseKeySort/Parallelism.h"
#include "global/Id.h"
#include "util/Exception.h"

// The conversion between the column-major layout of an `IdTable` and the
// row-major key rows that `sortByBitwiseKeys` (see `BitwiseKeySort.h`) sorts:
// the bits of the key columns of each row are gathered into a contiguous
// `KeyRow`, and after the sort, the key rows are scattered back into the key
// columns, while the other columns are permuted via the index of the original
// row that each key row carries.
namespace ad_utility::bitwiseKeySort {

// The bits of the `NumKeys` key columns of a row of a table and, if
// `WithIndex` is `true`, the index of that row in the table (which is needed to
// permute the columns that are not keys).
template <size_t NumKeys, bool WithIndex>
struct KeyRow {
  std::array<Id::T, NumKeys> keys_;
};
template <size_t NumKeys>
struct KeyRow<NumKeys, true> {
  std::array<Id::T, NumKeys> keys_;
  uint64_t rowIndex_;
};

// Lexicographic comparison of the keys of two `KeyRow`s, with the index of the
// row as the last tie breaker (if there is one, which makes the sort stable).
// The loop over a constant number of keys is unrolled by the compiler. This is
// a function object (and not a function), so that the sorting algorithms can
// inline it.
struct LessKeyRow {
  template <size_t NumKeys, bool WithIndex>
  bool operator()(const KeyRow<NumKeys, WithIndex>& a,
                  const KeyRow<NumKeys, WithIndex>& b) const {
    for (size_t k = 0; k < NumKeys; ++k) {
      if (a.keys_[k] != b.keys_[k]) {
        return a.keys_[k] < b.keys_[k];
      }
    }
    if constexpr (WithIndex) {
      return a.rowIndex_ < b.rowIndex_;
    } else {
      return false;
    }
  }
};

namespace detail {
// Return the columns of the `table` with the given `columnIndices`, as an
// array of column views.
template <typename Table, size_t N, size_t... Is>
auto getColumns(Table& table, const std::array<size_t, N>& columnIndices,
                std::index_sequence<Is...>) {
  return std::array{table.getColumn(columnIndices[Is])...};
}
template <typename Table, size_t N>
auto getColumns(Table& table, const std::array<size_t, N>& columnIndices) {
  static_assert(N > 0);
  return getColumns(table, columnIndices, std::make_index_sequence<N>{});
}
}  // namespace detail

// Write the bits of the `keyColumns` of each row of the `table` (and, if
// `WithIndex` is `true`, the index of the row) to the corresponding element of
// the `keyRows`, which must be exactly as large as the `table`. The key columns
// are read at the same time, row by row, so that each key row is written with
// one contiguous write.
template <size_t NumKeys, bool WithIndex, typename Table>
void gatherKeyRows(const Table& table,
                   const std::array<size_t, NumKeys>& keyColumns,
                   ql::span<KeyRow<NumKeys, WithIndex>> keyRows,
                   const BitwiseKeySortParallelism& parallelism) {
  AD_CONTRACT_CHECK(keyRows.size() == table.numRows());
  const auto columns = detail::getColumns(table, keyColumns);
  forRowRanges(keyRows.size(), parallelism, [&](size_t begin, size_t end) {
    for (size_t i = begin; i < end; ++i) {
      auto& keyRow = keyRows[i];
      for (size_t k = 0; k < NumKeys; ++k) {
        keyRow.keys_[k] = columns[k][i].getBits();
      }
      if constexpr (WithIndex) {
        keyRow.rowIndex_ = i;
      }
    }
  });
}

// The inverse of `gatherKeyRows` for the key columns: write the keys of the
// `keyRows` back to the `keyColumns` of the `table`, row by row.
template <size_t NumKeys, bool WithIndex, typename Table>
void scatterKeyRows(ql::span<const KeyRow<NumKeys, WithIndex>> keyRows,
                    Table& table, const std::array<size_t, NumKeys>& keyColumns,
                    const BitwiseKeySortParallelism& parallelism) {
  AD_CONTRACT_CHECK(keyRows.size() == table.numRows());
  auto columns = detail::getColumns(table, keyColumns);
  forRowRanges(keyRows.size(), parallelism, [&](size_t begin, size_t end) {
    for (size_t i = begin; i < end; ++i) {
      const auto& keyRow = keyRows[i];
      for (size_t k = 0; k < NumKeys; ++k) {
        columns[k][i] = Id::fromBits(keyRow.keys_[k]);
      }
    }
  });
}

// Permute the columns of the `table` that are not among the `keyColumns`
// according to the row indices of the `keyRows`: afterwards, row `i` of such a
// column contains what row `keyRows[i].rowIndex_` contained before. Each
// column is gathered into the `columnBuffer` (which must be at least as large
// as the `table`) and then copied back.
template <size_t NumKeys, typename Table>
void permuteNonKeyColumns(ql::span<const KeyRow<NumKeys, true>> keyRows,
                          Table& table,
                          const std::array<size_t, NumKeys>& keyColumns,
                          ql::span<Id> columnBuffer,
                          const BitwiseKeySortParallelism& parallelism) {
  const size_t numRows = table.numRows();
  AD_CONTRACT_CHECK(keyRows.size() == numRows &&
                    columnBuffer.size() >= numRows);
  for (size_t c = 0; c < table.numColumns(); ++c) {
    if (ql::ranges::find(keyColumns, c) != keyColumns.end()) {
      continue;
    }
    auto column = table.getColumn(c);
    forRowRanges(numRows, parallelism, [&](size_t begin, size_t end) {
      for (size_t i = begin; i < end; ++i) {
        columnBuffer[i] = column[keyRows[i].rowIndex_];
      }
    });
    forRowRanges(numRows, parallelism, [&](size_t begin, size_t end) {
      for (size_t i = begin; i < end; ++i) {
        column[i] = columnBuffer[i];
      }
    });
  }
}

}  // namespace ad_utility::bitwiseKeySort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_KEYROWS_H
