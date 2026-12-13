// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_KEYROWS_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_KEYROWS_H

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>
#include <variant>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "engine/idTable/rowMajorSort/CompareIds.h"
#include "engine/idTable/rowMajorSort/Parallelism.h"
#include "global/Id.h"
#include "util/Algorithm.h"
#include "util/Exception.h"
#include "util/Views.h"

// The conversion between the column-major layout of an `IdTable` and the
// row-major key rows that `sortIdTable` (see `RowMajorSort.h`) sorts: the `Id`s
// of the key columns of each row are gathered into a contiguous `KeyRow`, and
// after the sort, the key rows are scattered back into the key columns, while
// the other columns are permuted via the index of the original row that each
// key row carries.
namespace ad_utility::rowMajorSort {

// The `Id`s of the `NumKeys` key columns of a row of a table and, if
// `WithIndex` is `true`, the index of that row in the table (which is needed to
// permute the columns that are not keys, and to make the sort stable).
//
// NOTE: Without the index, the `rowIndex_` is an empty `std::monostate`, which
// by the `[[no_unique_address]]` takes no space, so that a key row is only as
// large as its keys (8 bytes less per row, which matters for large tables). In
// the C++17 build, where the attribute might be ignored, this might waste 8
// bytes per row, but the code is simpler than with a specialization for each
// case.
template <size_t NumKeys, bool WithIndex>
struct KeyRow {
  static constexpr bool withIndex = WithIndex;
  std::array<Id, NumKeys> keys_;
  [[no_unique_address]] std::conditional_t<WithIndex, uint64_t, std::monostate>
      rowIndex_;
};
#if __cplusplus >= 202002L
static_assert(sizeof(KeyRow<2, false>) == 2 * sizeof(Id));
#endif

// Lexicographic comparison of the keys of two `KeyRow`s, each key compared by
// the `CompareId` (see `CompareIds.h`), with the index of the row as the last
// tie breaker (if there is one, which makes the sort stable). The loop over a
// constant number of keys is unrolled by the compiler. This is a function
// object (and not a function), so that the sorting algorithms can inline it.
//
// NOTE: This is not `ql::ranges::lexicographical_compare`, because that needs
// a `less` comparison, and would thus call the three-way `CompareId` twice for
// each pair of equal keys (`a < b` and `b < a`), which is expensive for
// `CompareIds` with `Id`s of a local vocabulary. The three-way
// `std::lexicographical_compare_three_way` is not available in C++17.
template <typename CompareId = CompareIds>
struct LessKeyRow {
  CompareId compareId_{};

  template <size_t NumKeys, bool WithIndex>
  bool operator()(const KeyRow<NumKeys, WithIndex>& a,
                  const KeyRow<NumKeys, WithIndex>& b) const {
    for (size_t k = 0; k < NumKeys; ++k) {
      const auto order = compareId_(a.keys_[k], b.keys_[k]);
      if (order != 0) {
        return order < 0;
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

// The direction in which `copyKeys` copies the keys.
enum class CopyDirection { ColumnsToKeyRows, KeyRowsToColumns };

// Copy the `Id`s of the key columns between the `columns` (the key columns of
// a table, see `getColumns`) and the `keyRows`, row by row, in the given
// `Direction`. When copying to the key rows, also set the index of the row (if
// the key rows have one).
template <CopyDirection Direction, typename Row, typename Columns>
void copyKeys(ql::span<Row> keyRows, Columns& columns,
              const Parallelism& parallelism) {
  constexpr bool toKeyRows = Direction == CopyDirection::ColumnsToKeyRows;
  forRowRanges(keyRows.size(), parallelism,
               [&keyRows, &columns](size_t begin, size_t end) {
                 for (size_t i = begin; i < end; ++i) {
                   auto& keyRow = keyRows[i];
                   for (size_t k = 0; k < keyRow.keys_.size(); ++k) {
                     if constexpr (toKeyRows) {
                       keyRow.keys_[k] = columns[k][i];
                     } else {
                       columns[k][i] = keyRow.keys_[k];
                     }
                   }
                   if constexpr (toKeyRows && Row::withIndex) {
                     keyRow.rowIndex_ = i;
                   }
                 }
               });
}
}  // namespace detail

// Write the `Id`s of the `keyColumns` of each row of the `table` (and, if
// `WithIndex` is `true`, the index of the row) to the corresponding element of
// the `keyRows`, which must be exactly as large as the `table`. The key columns
// are read at the same time, row by row, so that each key row is written with
// one contiguous write.
template <size_t NumKeys, bool WithIndex, typename Table>
void gatherKeyRows(const Table& table,
                   const std::array<size_t, NumKeys>& keyColumns,
                   ql::span<KeyRow<NumKeys, WithIndex>> keyRows,
                   const Parallelism& parallelism) {
  AD_CONTRACT_CHECK(keyRows.size() == table.numRows());
  const auto columns = detail::getColumns(table, keyColumns);
  detail::copyKeys<detail::CopyDirection::ColumnsToKeyRows>(keyRows, columns,
                                                            parallelism);
}

// The inverse of `gatherKeyRows` for the key columns: write the keys of the
// `keyRows` back to the `keyColumns` of the `table`, row by row.
template <size_t NumKeys, bool WithIndex, typename Table>
void scatterKeyRows(ql::span<const KeyRow<NumKeys, WithIndex>> keyRows,
                    Table& table, const std::array<size_t, NumKeys>& keyColumns,
                    const Parallelism& parallelism) {
  AD_CONTRACT_CHECK(keyRows.size() == table.numRows());
  auto columns = detail::getColumns(table, keyColumns);
  detail::copyKeys<detail::CopyDirection::KeyRowsToColumns>(keyRows, columns,
                                                            parallelism);
}

// Permute the `column` according to the row indices of the `keyRows`:
// afterwards, row `i` of the `column` contains what row `keyRows[i].rowIndex_`
// contained before. The column is gathered into the `columnBuffer` (which must
// be at least as large as the `column`) and then copied back.
template <size_t NumKeys, typename Column>
void permuteColumn(ql::span<const KeyRow<NumKeys, true>> keyRows,
                   Column&& column, ql::span<Id> columnBuffer,
                   const Parallelism& parallelism) {
  forRowRanges(keyRows.size(), parallelism,
               [&keyRows, &column, &columnBuffer](size_t begin, size_t end) {
                 for (size_t i = begin; i < end; ++i) {
                   columnBuffer[i] = column[keyRows[i].rowIndex_];
                 }
               });
  forRowRanges(keyRows.size(), parallelism,
               [&column, &columnBuffer](size_t begin, size_t end) {
                 // NOTE: `std::copy` (unlike `ql::ranges::copy` with some
                 // versions of libstdc++) becomes a `memmove`.
                 std::copy(columnBuffer.begin() + begin,
                           columnBuffer.begin() + end, column.begin() + begin);
               });
}

// Permute the columns of the `table` that are not among the `keyColumns`
// according to the row indices of the `keyRows`, see `permuteColumn`.
template <size_t NumKeys, typename Table>
void permuteNonKeyColumns(ql::span<const KeyRow<NumKeys, true>> keyRows,
                          Table& table,
                          const std::array<size_t, NumKeys>& keyColumns,
                          ql::span<Id> columnBuffer,
                          const Parallelism& parallelism) {
  AD_CONTRACT_CHECK(keyRows.size() == table.numRows() &&
                    columnBuffer.size() >= table.numRows());
  auto isNoKey = [&keyColumns](size_t c) {
    return !ad_utility::contains(keyColumns, c);
  };
  for (size_t c : ad_utility::integerRange(table.numColumns()) |
                      ql::views::filter(isNoKey)) {
    permuteColumn(keyRows, table.getColumn(c), columnBuffer, parallelism);
  }
}

}  // namespace ad_utility::rowMajorSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_KEYROWS_H
