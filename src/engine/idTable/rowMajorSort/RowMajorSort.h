// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_ROWMAJORSORT_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_ROWMAJORSORT_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "engine/idTable/rowMajorSort/Buffers.h"
#include "engine/idTable/rowMajorSort/CompareIds.h"
#include "engine/idTable/rowMajorSort/KeyRows.h"
#include "engine/idTable/rowMajorSort/Parallelism.h"
#include "global/Id.h"
#include "util/Algorithm.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"
#include "util/TransparentFunctors.h"
#include "util/Views.h"
#include "util/blockSort/BlockIndirectSort.h"
#include "util/blockSort/BoostSortHeaders.h"
#include "util/sampleSort/SampleSort.h"

// Sort the rows of an `IdTable` by some of its columns (see `sortIdTable`
// below). This is much faster than comparing the rows of the column-based
// table in place: the keys of each row are gathered into a contiguous
// row-major array (see `KeyRows.h`), which is then sorted with a cheap
// comparison and without any proxy references (in parallel via
// `blockIndirectSort` or, for large tables, via the generic sample sort in
// `util/sampleSort/SampleSort.h`, see `Parallelism.h`), and the columns are
// permuted accordingly. The sort works in reusable memory, see `Buffers.h`.
namespace ad_utility::rowMajorSort {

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

// Whether `sortIdTable` keeps the order of rows that are equal by the
// comparison.
//
// NOTE: A `Stable` sort needs the index of each row in its key row (see
// `KeyRow`). An `Unstable` sort can drop that index if the keys are all the
// columns, because then the key rows are the complete rows and are written back
// directly, without a permutation of other columns. If there are columns that
// are not keys, they are permuted via the row index, so that an `Unstable` sort
// is then stable, too.
enum class Stability { Stable, Unstable };

// Return `true` if each of the `numColumns` columns of a table is among the
// `keyColumns` (in any order, possibly more than once).
template <size_t NumKeys>
bool keysAreAllColumns(size_t numColumns,
                       const std::array<size_t, NumKeys>& keyColumns) {
  return ql::ranges::all_of(
      ad_utility::integerRange(numColumns),
      [&keyColumns](size_t c) { return ad_utility::contains(keyColumns, c); });
}

// Call `function(withIndex)`, where `withIndex` is `std::true_type` if the key
// rows of `sortIdTable` have to carry the index of their row (see `KeyRow` and
// `Stability`), else `std::false_type`, and return the result. The index is
// needed if there are columns that are not keys, which are permuted via the
// index, or if the sort has to be `Stable`.
template <size_t NumKeys, typename Function>
decltype(auto) callWithRowIndexOrNot(
    size_t numColumns, const std::array<size_t, NumKeys>& keyColumns,
    Stability stability, const Function& function) {
  if (stability == Stability::Stable ||
      !keysAreAllColumns(numColumns, keyColumns)) {
    return function(std::true_type{});
  }
  return function(std::false_type{});
}

// Return the memory in bytes per row that `sortIdTable` with the `stability`
// needs in addition to the table, for a table with `numColumns` columns and
// the given `keyColumns`: the key rows (see `KeyRow` and
// `callWithRowIndexOrNot`), and a second buffer of the same size plus one
// `sampleSort::BucketIndex` per row for the parallel sample sort (its scatter
// buffer and the bucket indices). After the sort, the second buffer is also
// used for permuting the columns that are not keys, which needs less.
template <size_t NumKeys>
size_t bytesPerRow(size_t numColumns,
                   const std::array<size_t, NumKeys>& keyColumns,
                   Stability stability = Stability::Stable) {
  static_assert(sizeof(Id) <= sizeof(KeyRow<NumKeys, false>));
  size_t keyRowBytes = callWithRowIndexOrNot(
      numColumns, keyColumns, stability, [](auto withIndex) {
        return sizeof(KeyRow<NumKeys, decltype(withIndex)::value>);
      });
  return 2 * keyRowBytes + sizeof(sampleSort::BucketIndex);
}

// Below this many rows, a parallel `sortKeyRows` uses `blockIndirectSort`,
// above it the sample sort.
constexpr size_t MIN_ROWS_FOR_SAMPLE_SORT = 1 << 20;

// Return a callable that throws if the `cancellationHandle` is cancelled.
inline auto makeCancellationCheck(CancellationHandle<>& cancellationHandle) {
  return [&cancellationHandle]() { cancellationHandle.throwIfCancelled(); };
}
// Return a callable that does nothing, for a sort that can't be cancelled.
inline Noop makeCancellationCheck(const Noop&) { return {}; }

// Sort the `keyRows` by the `less` comparator: serially with `pdqsort`, or in
// parallel (if the `parallelism` allows it) with `blockIndirectSort` for small
// inputs and with the sample sort for large ones, which works in the
// `scratch_` and the `buckets_` of the `buffers` and allocates its other
// (small) memory with the `allocator`. The `cancellation` is either a
// `CancellationHandle<>`, which the parallel sorts check while they run (and
// throw if it is cancelled), or `Noop` for a sort that can't be cancelled.
template <typename Row, typename Less, typename Cancellation>
void sortKeyRows(ql::span<Row> keyRows, const Less& less,
                 const Parallelism& parallelism, Buffers& buffers,
                 const qlm::Allocator<Row>& allocator,
                 Cancellation& cancellation) {
  constexpr bool canBeCancelled = !std::is_same_v<Cancellation, const Noop>;
  const size_t numRows = keyRows.size();
  const auto numThreads = static_cast<uint32_t>(parallelism.numThreads_);
  if (!parallelism.isParallel()) {
    boost::sort::pdqsort(keyRows.begin(), keyRows.end(), less);
  } else if (numRows < MIN_ROWS_FOR_SAMPLE_SORT) {
    if constexpr (canBeCancelled) {
      blockSort::blockIndirectSort(keyRows, less, numThreads,
                                   parallelism.executor_, cancellation);
    } else {
      blockSort::blockIndirectSort(keyRows, less, numThreads,
                                   parallelism.executor_);
    }
  } else {
    sampleSort::sampleSortInParallel(
        keyRows, buffers.scratch_.getAs<Row>(numRows),
        buffers.buckets_.getAs<sampleSort::BucketIndex>(numRows), less,
        parallelism.executor_, parallelism.numThreads_, allocator,
        makeCancellationCheck(cancellation));
  }
}

// The implementation of `sortIdTable` below. If `WithIndex` is `true`, the key
// rows carry the index of their row, via which the columns that are not keys
// are permuted. For the `cancellation`, see `sortKeyRows`.
template <bool WithIndex, size_t NumKeys, typename Table, typename CompareId,
          typename Cancellation>
void sortIdTableImpl(Table& table,
                     const std::array<size_t, NumKeys>& keyColumns,
                     const CompareId& compareId, const Parallelism& parallelism,
                     Buffers& buffers, Cancellation& cancellation) {
  using Row = KeyRow<NumKeys, WithIndex>;
  const size_t numRows = table.numRows();
  ql::span<Row> keyRows = buffers.keys_.getAs<Row>(numRows);
  gatherKeyRows(table, keyColumns, keyRows, parallelism);
  sortKeyRows(keyRows, LessKeyRow<CompareId>{compareId}, parallelism, buffers,
              qlm::Allocator<Row>{table.getAllocator()}, cancellation);
  // NOTE: The `table` is only changed below, so a cancelled sort leaves it
  // unchanged.
  makeCancellationCheck(cancellation)();
  ql::span<const Row> sortedKeyRows{keyRows};
  if constexpr (WithIndex) {
    // NOTE: The `scratch_` is not needed by the sort anymore, so we can use it
    // for applying the permutation.
    if (!keysAreAllColumns(table.numColumns(), keyColumns)) {
      permuteNonKeyColumns(sortedKeyRows, table, keyColumns,
                           buffers.scratch_.getAs<Id>(numRows), parallelism);
    }
  }
  scatterKeyRows(sortedKeyRows, table, keyColumns, parallelism);
}

namespace detail {
// The implementation of both overloads of `sortIdTable` below, for the
// `cancellation`, see `sortKeyRows`.
template <size_t NumKeys, typename Table, typename CompareId,
          typename Cancellation>
void sortIdTable(Table& table, const std::array<size_t, NumKeys>& keyColumns,
                 const CompareId& compareId, Stability stability,
                 const Parallelism& parallelism, Buffers* buffers,
                 Cancellation& cancellation) {
  static_assert(NumKeys > 0);
  for (size_t c : keyColumns) {
    AD_CONTRACT_CHECK(c < table.numColumns());
  }
  if (table.numRows() < 2) {
    return;
  }
  Buffers localBuffers;
  auto& usedBuffers = buffers != nullptr ? *buffers : localBuffers;
  // TODO<joka921> A table with a single column could be sorted directly as a
  // `ql::span<Id>`, without the key rows and the gathering and scattering
  // (for an `Unstable` sort, and also for a `Stable` one if equal `Id`s are
  // identical, as for `CompareIdsByBits`).
  callWithRowIndexOrNot(table.numColumns(), keyColumns, stability,
                        [&table, &keyColumns, &compareId, &parallelism,
                         &usedBuffers, &cancellation](auto withIndex) {
                          sortIdTableImpl<decltype(withIndex)::value>(
                              table, keyColumns, compareId, parallelism,
                              usedBuffers, cancellation);
                        });
}
}  // namespace detail

// Sort the rows of the `table` (an `IdTable` or `IdTableStatic`, not a view)
// by the `keyColumns`, compared lexicographically, each of them by the
// `compareId` (see `CompareIds.h`). By default, this is the order of the
// `operator<` of `Id`, which is also correct for `Id`s of a local vocabulary.
// For a sort without such `Id`s, `CompareIdsByBits` gives the same order.
//
// By default, the sort is stable. An `Unstable` sort needs less memory if the
// keys are all the columns (see `Stability` and `bytesPerRow`). The sort runs
// serially in the calling thread, unless the `parallelism` says otherwise.
//
// The sort works in the `buffers` (see `Buffers`), which keep their memory for
// the next sort of the caller. Without `buffers`, the sort uses buffers of its
// own that are freed when it returns. The memory that the sort needs per row
// is `bytesPerRow`, see there. The parallel sample sort also needs a little
// memory that only depends on the number of threads, which it allocates with
// the allocator of the `table`.
//
// This overload can't be cancelled, see the overload below for one that can.
template <size_t NumKeys, typename Table, typename CompareId = CompareIds>
void sortIdTable(Table& table, const std::array<size_t, NumKeys>& keyColumns,
                 const CompareId& compareId = {},
                 Stability stability = Stability::Stable,
                 const Parallelism& parallelism = {},
                 Buffers* buffers = nullptr) {
  detail::sortIdTable(table, keyColumns, compareId, stability, parallelism,
                      buffers, noop);
}

// Like above, but if the `cancellationHandle` is cancelled while the key rows
// are sorted, the sort throws the `CancellationException`, and the `table` is
// unchanged. The parallel sorts check the handle while they run, the serial
// sort only when it is done. The handle is passed by reference, because the
// sort is synchronous.
template <size_t NumKeys, typename Table, typename CompareId>
void sortIdTable(Table& table, const std::array<size_t, NumKeys>& keyColumns,
                 const CompareId& compareId, Stability stability,
                 const Parallelism& parallelism, Buffers* buffers,
                 CancellationHandle<>& cancellationHandle) {
  detail::sortIdTable(table, keyColumns, compareId, stability, parallelism,
                      buffers, cancellationHandle);
}

}  // namespace ad_utility::rowMajorSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_ROWMAJORSORT_H
