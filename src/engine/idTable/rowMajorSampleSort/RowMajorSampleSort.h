// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_ROWMAJORSAMPLESORT_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_ROWMAJORSAMPLESORT_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "engine/idTable/rowMajorSampleSort/Buffers.h"
#include "engine/idTable/rowMajorSampleSort/CompareIds.h"
#include "engine/idTable/rowMajorSampleSort/KeyRows.h"
#include "engine/idTable/rowMajorSampleSort/Parallelism.h"
#include "engine/idTable/rowMajorSampleSort/SampleSort.h"
#include "global/Id.h"
#include "util/Exception.h"
#include "util/blockSort/BlockIndirectSort.h"
#include "util/blockSort/BoostSortHeaders.h"

// Sort the rows of an `IdTable` by some of its columns (see `sortIdTable`
// below). This is much faster than comparing the rows of the column-based
// table in place: the keys of each row are gathered into a contiguous
// row-major array (see `KeyRows.h`), which is then sorted with a cheap
// comparison and without any proxy references (in parallel via the sample sort
// in `SampleSort.h`, see `Parallelism.h`), and the columns are permuted
// accordingly. The sort works in reusable memory, see `Buffers.h`.
namespace ad_utility::rowMajorSampleSort {

// A comparator for the rows of an `IdTable` can declare that it compares
// certain columns lexicographically, each of them by a `CompareId` (see
// `CompareIds.h`), by defining a static member `rowMajorKeyColumns` of type
// `std::array<size_t, N>` and a member type `RowMajorCompareId`. A sort with
// such a comparator can then be replaced by `sortIdTable`.
template <typename Comparator, typename = void>
constexpr bool hasRowMajorKeyColumns = false;
template <typename Comparator>
constexpr bool hasRowMajorKeyColumns<
    Comparator, std::void_t<decltype(Comparator::rowMajorKeyColumns),
                            typename Comparator::RowMajorCompareId>> = true;

// Return `true` if the `keyColumns` are exactly all the `numColumns` columns of
// a table (in any order).
template <size_t NumKeys>
bool keysAreAllColumns(size_t numColumns,
                       const std::array<size_t, NumKeys>& keyColumns) {
  auto sortedKeys = keyColumns;
  ql::ranges::sort(sortedKeys);
  return numColumns == NumKeys &&
         ql::ranges::adjacent_find(sortedKeys) == sortedKeys.end();
}

// Return `true` if the key rows of `sortIdTable` have to carry the index of
// their row (see `KeyRow`). This is not the case if the key rows are the
// complete rows, and rows that are equal by the `CompareId` are identical (see
// `equivalentIdsAreIdentical`). Then there are no other columns to permute,
// and the sort is stable without the index.
template <typename CompareId, size_t NumKeys>
bool keyRowsNeedRowIndex(size_t numColumns,
                         const std::array<size_t, NumKeys>& keyColumns) {
  return !(equivalentIdsAreIdentical<CompareId> &&
           keysAreAllColumns(numColumns, keyColumns));
}

// Return the memory in bytes per row that `sortIdTable` with the `CompareId`
// needs in addition to the table, for a table with `numColumns` columns and
// the given `keyColumns`: the key rows (see `KeyRow` and
// `keyRowsNeedRowIndex`), a second buffer of the same size (for the parallel
// sample sort, or for permuting the columns that are not keys, which needs
// less), and one byte per row for the bucket indices of the sample sort.
template <typename CompareId = CompareIds, size_t NumKeys>
size_t bytesPerRow(size_t numColumns,
                   const std::array<size_t, NumKeys>& keyColumns) {
  static_assert(sizeof(Id) <= sizeof(KeyRow<NumKeys, true>));
  size_t keyRowBytes = keyRowsNeedRowIndex<CompareId>(numColumns, keyColumns)
                           ? sizeof(KeyRow<NumKeys, true>)
                           : sizeof(KeyRow<NumKeys, false>);
  return 2 * keyRowBytes + 1;
}

// Below this many rows, a parallel `sortKeyRows` uses `blockIndirectSort`,
// above it the sample sort.
constexpr size_t MIN_ROWS_FOR_SAMPLE_SORT = 1 << 20;

// Sort the `keyRows` by the `less` comparator: serially with `pdqsort`, or in
// parallel (if the `parallelism` allows it) with `blockIndirectSort` for small
// inputs and with the sample sort for large ones, which works in the
// `scratch_` and the `buckets_` of the `buffers`.
template <typename Row, typename Less>
void sortKeyRows(ql::span<Row> keyRows, const Less& less,
                 const Parallelism& parallelism, Buffers& buffers) {
  const size_t numRows = keyRows.size();
  if (!parallelism.isParallel()) {
    boost::sort::pdqsort(keyRows.begin(), keyRows.end(), less);
  } else if (numRows < MIN_ROWS_FOR_SAMPLE_SORT) {
    blockSort::blockIndirectSort(keyRows, less,
                                 static_cast<uint32_t>(parallelism.numThreads_),
                                 parallelism.executor_);
  } else {
    sampleSortInParallel(keyRows, buffers.scratch_.getAs<Row>(numRows),
                         buffers.buckets_.getAs<uint8_t>(numRows), less,
                         parallelism.executor_, parallelism.numThreads_);
  }
}

// The implementation of `sortIdTable` below. If `WithIndex` is `true`, the key
// rows carry the index of their row, via which the columns that are not keys
// are permuted.
template <bool WithIndex, size_t NumKeys, typename Table, typename CompareId>
void sortIdTableImpl(Table& table,
                     const std::array<size_t, NumKeys>& keyColumns,
                     const CompareId& compareId, const Parallelism& parallelism,
                     Buffers& buffers) {
  using Row = KeyRow<NumKeys, WithIndex>;
  const size_t numRows = table.numRows();
  ql::span<Row> keyRows = buffers.keys_.getAs<Row>(numRows);
  gatherKeyRows(table, keyColumns, keyRows, parallelism);
  sortKeyRows(keyRows, LessKeyRow<CompareId>{compareId}, parallelism, buffers);
  ql::span<const Row> sortedKeyRows{keyRows};
  if constexpr (WithIndex) {
    // NOTE: The `scratch_` is not needed anymore after the sort.
    permuteNonKeyColumns(sortedKeyRows, table, keyColumns,
                         buffers.scratch_.getAs<Id>(numRows), parallelism);
  }
  scatterKeyRows(sortedKeyRows, table, keyColumns, parallelism);
}

// Sort the rows of the `table` (an `IdTable` or `IdTableStatic`, not a view)
// by the `keyColumns`, compared lexicographically, each of them by the
// `compareId` (see `CompareIds.h`). By default, this is the order of the
// `operator<` of `Id`, which is also correct for `Id`s of a local vocabulary.
// For a sort without such `Id`s, `CompareIdsByBits` gives the same order and
// needs less memory if the keys are all the columns (see `bytesPerRow`). The
// sort is stable. It runs serially in the calling thread, unless the
// `parallelism` says otherwise.
//
// The sort works in the `buffers` (see `Buffers`), which keep their memory for
// the next sort of the caller. Without `buffers`, the sort uses buffers of its
// own that are freed when it returns. The memory that the sort needs per row
// is `bytesPerRow`, see there.
template <size_t NumKeys, typename Table, typename CompareId = CompareIds>
void sortIdTable(Table& table, const std::array<size_t, NumKeys>& keyColumns,
                 const CompareId& compareId = {},
                 const Parallelism& parallelism = {},
                 Buffers* buffers = nullptr) {
  static_assert(NumKeys > 0);
  for (size_t c : keyColumns) {
    AD_CONTRACT_CHECK(c < table.numColumns());
  }
  if (table.numRows() < 2) {
    return;
  }
  Buffers localBuffers;
  auto& usedBuffers = buffers != nullptr ? *buffers : localBuffers;
  if (keyRowsNeedRowIndex<CompareId>(table.numColumns(), keyColumns)) {
    sortIdTableImpl<true>(table, keyColumns, compareId, parallelism,
                          usedBuffers);
  } else {
    sortIdTableImpl<false>(table, keyColumns, compareId, parallelism,
                           usedBuffers);
  }
}

}  // namespace ad_utility::rowMajorSampleSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_ROWMAJORSAMPLESORT_H
