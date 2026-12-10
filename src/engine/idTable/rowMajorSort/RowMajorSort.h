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
#include "util/Views.h"
#include "util/ips4oOnExecutor/Ips4oSort.h"

// Sort the rows of an `IdTable` by some of its columns (see `sortIdTable`
// below). This is much faster than comparing the rows of the column-based
// table in place: the keys of each row are gathered into a contiguous
// row-major array (see `KeyRows.h`), which is then sorted with a cheap
// comparison and without any proxy references (in place with IPS⁴o, in parallel
// on an executor, see `util/ips4oOnExecutor/`), and the columns are permuted
// accordingly. The sort works in reusable memory, see `Buffers.h`.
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
// `callWithRowIndexOrNot`), and one `Id` per row as the buffer for permuting
// the columns that are not keys (if there are any). On top of that, IPS⁴o
// needs a few buffers of key rows per thread, which are independent of the
// size of the table.
template <size_t NumKeys>
size_t bytesPerRow(size_t numColumns,
                   const std::array<size_t, NumKeys>& keyColumns,
                   Stability stability = Stability::Stable) {
  size_t keyRowBytes = callWithRowIndexOrNot(
      numColumns, keyColumns, stability, [](auto withIndex) {
        return sizeof(KeyRow<NumKeys, decltype(withIndex)::value>);
      });
  size_t columnBufferBytes =
      keysAreAllColumns(numColumns, keyColumns) ? 0 : sizeof(Id);
  return keyRowBytes + columnBufferBytes;
}

// Sort the `keyRows` by the `less` comparator in place with IPS⁴o, in
// parallel on the executor if the `parallelism` allows it (see
// `ips4oOnExecutor::sort`, which also checks the `cancellationHandle`).
template <typename Row, typename Less>
void sortKeyRows(ql::span<Row> keyRows, const Less& less,
                 const Parallelism& parallelism,
                 const SharedCancellationHandle& cancellationHandle) {
  const size_t numThreads =
      parallelism.isParallel() ? parallelism.numThreads_ : 1;
  ips4oOnExecutor::sort(keyRows, less, parallelism.executor_, numThreads,
                        cancellationHandle);
}

// The implementation of `sortIdTable` below. If `WithIndex` is `true`, the key
// rows carry the index of their row, via which the columns that are not keys
// are permuted.
template <bool WithIndex, size_t NumKeys, typename Table, typename CompareId>
void sortIdTableImpl(Table& table,
                     const std::array<size_t, NumKeys>& keyColumns,
                     const CompareId& compareId, const Parallelism& parallelism,
                     Buffers& buffers,
                     const SharedCancellationHandle& cancellationHandle) {
  using Row = KeyRow<NumKeys, WithIndex>;
  const size_t numRows = table.numRows();
  ql::span<Row> keyRows = buffers.keys_.getAs<Row>(numRows);
  gatherKeyRows(table, keyColumns, keyRows, parallelism);
  sortKeyRows(keyRows, LessKeyRow<CompareId>{compareId}, parallelism,
              cancellationHandle);
  ql::span<const Row> sortedKeyRows{keyRows};
  if constexpr (WithIndex) {
    if (!keysAreAllColumns(table.numColumns(), keyColumns)) {
      permuteNonKeyColumns(sortedKeyRows, table, keyColumns,
                           buffers.columnBuffer_.getAs<Id>(numRows),
                           parallelism);
    }
  }
  scatterKeyRows(sortedKeyRows, table, keyColumns, parallelism);
}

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
// is `bytesPerRow`, see there.
//
// If the `cancellationHandle` (which may be `nullptr`) is cancelled during the
// sort, a `CancellationException` is thrown, and the rows of the `table` are
// then in an unspecified order (but they are still the same rows).
template <size_t NumKeys, typename Table, typename CompareId = CompareIds>
void sortIdTable(Table& table, const std::array<size_t, NumKeys>& keyColumns,
                 const CompareId& compareId = {},
                 Stability stability = Stability::Stable,
                 const Parallelism& parallelism = {},
                 Buffers* buffers = nullptr,
                 const SharedCancellationHandle& cancellationHandle = nullptr) {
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
                         &usedBuffers, &cancellationHandle](auto withIndex) {
                          sortIdTableImpl<decltype(withIndex)::value>(
                              table, keyColumns, compareId, parallelism,
                              usedBuffers, cancellationHandle);
                        });
}

}  // namespace ad_utility::rowMajorSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_ROWMAJORSORT_H
