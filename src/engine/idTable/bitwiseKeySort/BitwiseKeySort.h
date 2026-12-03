// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_BITWISEKEYSORT_H
#define QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_BITWISEKEYSORT_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "engine/idTable/bitwiseKeySort/Buffers.h"
#include "engine/idTable/bitwiseKeySort/KeyRows.h"
#include "engine/idTable/bitwiseKeySort/Parallelism.h"
#include "engine/idTable/bitwiseKeySort/SampleSort.h"
#include "global/Id.h"
#include "util/Exception.h"
#include "util/blockSort/BlockIndirectSort.h"
#include "util/blockSort/BoostSortHeaders.h"

// Sort the rows of an `IdTable` by the bits of some of its columns (see
// `sortByBitwiseKeys` below). This is the sort order of all the sorts of the
// index build (there are no local vocab IDs then, so the `Id`s compare by
// their bits), and it can be computed much faster than by comparing the rows
// of the column-based table in place: the keys of each row are gathered into a
// contiguous row-major array (see `KeyRows.h`), which is then sorted with a
// cheap comparison and without any proxy references (in parallel via the
// sample sort in `SampleSort.h`, see `Parallelism.h`), and the columns are
// permuted accordingly. The sort works in reusable memory, see `Buffers.h`.
namespace ad_utility {

// A comparator for the rows of an `IdTable` can declare that it compares the
// bits of certain columns lexicographically by defining a static member
// `bitwiseKeyColumns` of type `std::array<size_t, N>`. A sort with such a
// comparator can then be replaced by `sortByBitwiseKeys`.
template <typename Comparator, typename = void>
constexpr bool hasBitwiseKeyColumns = false;
template <typename Comparator>
constexpr bool hasBitwiseKeyColumns<
    Comparator, std::void_t<decltype(Comparator::bitwiseKeyColumns)>> = true;

// Return `true` if the `keyColumns` are exactly all the `numColumns` columns of
// a table (in any order). Then the key rows of `sortByBitwiseKeys` are the
// complete rows and no index is needed to permute the other columns.
template <size_t NumKeys>
bool bitwiseKeysAreAllColumns(size_t numColumns,
                              const std::array<size_t, NumKeys>& keyColumns) {
  auto sortedKeys = keyColumns;
  ql::ranges::sort(sortedKeys);
  return numColumns == NumKeys &&
         ql::ranges::adjacent_find(sortedKeys) == sortedKeys.end();
}

// Return the memory in bytes per row that `sortByBitwiseKeys` needs in addition
// to the table, for a table with `numColumns` columns and the given
// `keyColumns`: the key rows (see `KeyRow`, with the index of the row unless
// the keys are all the columns), a second buffer of the same size (for the
// parallel sample sort, or for permuting the columns that are not keys, which
// needs less), and one byte per row for the bucket indices of the sample sort.
template <size_t NumKeys>
size_t bitwiseKeySortBytesPerRow(
    size_t numColumns, const std::array<size_t, NumKeys>& keyColumns) {
  using namespace bitwiseKeySort;
  static_assert(sizeof(Id) <= sizeof(KeyRow<NumKeys, true>));
  size_t keyRowBytes = bitwiseKeysAreAllColumns(numColumns, keyColumns)
                           ? sizeof(KeyRow<NumKeys, false>)
                           : sizeof(KeyRow<NumKeys, true>);
  return 2 * keyRowBytes + 1;
}

namespace bitwiseKeySort {

// Below this many rows, a parallel `sortKeyRows` uses `blockIndirectSort`,
// above it the sample sort.
constexpr size_t MIN_ROWS_FOR_SAMPLE_SORT = 1 << 20;

// Sort the `keyRows` by `LessKeyRow`: serially with `pdqsort`, or in parallel
// (if the `parallelism` allows it) with `blockIndirectSort` for small inputs
// and with the sample sort for large ones, which works in the `scratch_` and
// the `buckets_` of the `buffers`.
template <size_t NumKeys, bool WithIndex>
void sortKeyRows(ql::span<KeyRow<NumKeys, WithIndex>> keyRows,
                 const BitwiseKeySortParallelism& parallelism,
                 BitwiseKeySortBuffers& buffers) {
  using Row = KeyRow<NumKeys, WithIndex>;
  const size_t numRows = keyRows.size();
  if (parallelism.isParallel() && numRows >= MIN_ROWS_FOR_SAMPLE_SORT) {
    sampleSortInParallel(keyRows, buffers.scratch_.getAs<Row>(numRows),
                         buffers.buckets_.getAs<uint8_t>(numRows), LessKeyRow{},
                         parallelism.executor_, parallelism.numThreads_);
  } else if (parallelism.isParallel()) {
    blockSort::blockIndirectSort(keyRows, LessKeyRow{},
                                 static_cast<uint32_t>(parallelism.numThreads_),
                                 parallelism.executor_);
  } else {
    boost::sort::pdqsort(keyRows.begin(), keyRows.end(), LessKeyRow{});
  }
}

// The implementation of `sortByBitwiseKeys` below. If `WithIndex` is `true`,
// the key rows carry the index of their row, via which the columns that are
// not keys are permuted.
template <size_t NumKeys, bool WithIndex, typename Table>
void sortByBitwiseKeysImpl(Table& table,
                           const std::array<size_t, NumKeys>& keyColumns,
                           const BitwiseKeySortParallelism& parallelism,
                           BitwiseKeySortBuffers& buffers) {
  using Row = KeyRow<NumKeys, WithIndex>;
  const size_t numRows = table.numRows();
  ql::span<Row> keyRows = buffers.keys_.getAs<Row>(numRows);
  gatherKeyRows(table, keyColumns, keyRows, parallelism);
  sortKeyRows(keyRows, parallelism, buffers);
  ql::span<const Row> sortedKeyRows{keyRows};
  if constexpr (WithIndex) {
    // NOTE: The `scratch_` is not needed anymore after the sort.
    permuteNonKeyColumns(sortedKeyRows, table, keyColumns,
                         buffers.scratch_.getAs<Id>(numRows), parallelism);
  }
  scatterKeyRows(sortedKeyRows, table, keyColumns, parallelism);
}

}  // namespace bitwiseKeySort

// Sort the rows of the `table` (an `IdTable` or `IdTableStatic`, not a view)
// by the bits of the `keyColumns`, compared lexicographically (for each key
// column, the comparison of the bits is the one of `Id::T`). This is the order
// of `Id::compareWithoutLocalVocab` (which is only defined if there are no
// `Id`s of a local vocabulary). The sort is stable. It runs serially in the
// calling thread, unless the `parallelism` says otherwise.
//
// The sort works in the `buffers` (see `BitwiseKeySortBuffers`), which keep
// their memory for the next sort of the caller. Without `buffers`, the sort
// uses buffers of its own that are freed when it returns. The memory that the
// sort needs per row is `bitwiseKeySortBytesPerRow`, see there.
template <size_t NumKeys, typename Table>
void sortByBitwiseKeys(Table& table,
                       const std::array<size_t, NumKeys>& keyColumns,
                       const BitwiseKeySortParallelism& parallelism = {},
                       BitwiseKeySortBuffers* buffers = nullptr) {
  static_assert(NumKeys > 0);
  for (size_t c : keyColumns) {
    AD_CONTRACT_CHECK(c < table.numColumns());
  }
  if (table.numRows() < 2) {
    return;
  }
  BitwiseKeySortBuffers localBuffers;
  auto& usedBuffers = buffers != nullptr ? *buffers : localBuffers;
  // NOTE: If the keys are all the columns, then the key rows are the complete
  // rows, and rows with equal keys are equal, so the sort is stable without
  // the index.
  if (bitwiseKeysAreAllColumns(table.numColumns(), keyColumns)) {
    bitwiseKeySort::sortByBitwiseKeysImpl<NumKeys, false>(
        table, keyColumns, parallelism, usedBuffers);
  } else {
    bitwiseKeySort::sortByBitwiseKeysImpl<NumKeys, true>(
        table, keyColumns, parallelism, usedBuffers);
  }
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_BITWISEKEYSORT_H
