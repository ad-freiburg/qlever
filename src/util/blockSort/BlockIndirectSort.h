// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.
//
// Derived from Boost.Sort, file
// `boost/sort/block_indirect_sort/block_indirect_sort.hpp`:
// Copyright (c) 2016 Francisco Jose Tapia (fjtapia@gmail.com)
// Distributed under the Boost Software License, Version 1.0. (See the
// accompanying file `LICENSE_1_0.txt` or copy at
// http://www.boost.org/LICENSE_1_0.txt)

#ifndef QLEVER_SRC_UTIL_BLOCKSORT_BLOCKINDIRECTSORT_H
#define QLEVER_SRC_UTIL_BLOCKSORT_BLOCKINDIRECTSORT_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <type_traits>
#include <utility>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "backports/concepts.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"
#include "util/Forward.h"
#include "util/TransparentFunctors.h"
#include "util/blockSort/BoostSortHeaders.h"

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include <bit>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>

#include "util/blockSort/MergeBlocks.h"
#include "util/blockSort/MoveBlocks.h"
#include "util/blockSort/ParallelQuicksort.h"
#include "util/blockSort/SortState.h"
#include "util/blockSort/TaskGroup.h"
#endif

// `boost::sort::block_indirect_sort` (by Francisco Jose Tapia), ported to
// Boost.Asio coroutines so that it runs on an existing executor instead of
// spawning its own threads.
//
// The input is divided into blocks, which are sorted in parallel
// (`ParallelQuicksort.h`). The sorted parts are then merged pairwise by
// permuting an index of the blocks; elements only move between neighbouring
// blocks that overlap (`MergeBlocks.h`). Finally the blocks are moved to where
// the index says (`MoveBlocks.h`). The extra memory is one block per thread.
//
// Differences to Boost: a task waiting for its children suspends
// (`TaskGroup.h`) instead of spinning on a shared work stack, and the
// `thread_local` scratch buffer is replaced by `ScratchBuffers` (`SortState.h`)
// because a coroutine may change threads.
namespace ad_utility::blockSort {

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
namespace detail {

namespace net = boost::asio;

// Below this many threads, only the parallel quicksort is used. This is
// Boost's `BOOST_NTHREAD_BORDER`.
constexpr uint32_t minNumThreadsForBlocks = 6;

// Sort the blocks `[posIndexBegin, posIndexEnd)`: split them in half
// `numRecursionsLeft` more times, sort each part with `parallelQuicksort`, then
// merge the halves on the way back up.
template <typename State>
net::awaitable<void> sortRecursively(State& state, size_t posIndexBegin,
                                     size_t posIndexEnd,
                                     uint32_t numRecursionsLeft) {
  // `sortOnExecutor` limits the number of threads such that every part has at
  // least `BLOCKS_PER_TASK` blocks, see `mergeTail` for why this matters.
  AD_CORRECTNESS_CHECK(posIndexEnd - posIndexBegin >= BLOCKS_PER_TASK);
  if (numRecursionsLeft == 0) {
    // No block has been moved yet, so physical and logical positions agree.
    co_await parallelQuicksort(state, state.getBlockBegin(posIndexBegin),
                               state.getBlockBegin(posIndexEnd));
    co_return;
  }
  size_t posIndexMid = std::midpoint(posIndexBegin, posIndexEnd);
  co_await state.runConcurrently(
      sortRecursively(state, posIndexBegin, posIndexMid, numRecursionsLeft - 1),
      sortRecursively(state, posIndexMid, posIndexEnd, numRecursionsLeft - 1));
  co_await mergeSortedHalves(state, posIndexBegin, posIndexMid, posIndexEnd);
}

// The root task of a sort, Boost's `start_function`.
template <typename State>
net::awaitable<void> startSort(State& state, uint32_t numThreads) {
  if (numThreads < minNumThreadsForBlocks) {
    co_await parallelQuicksort(state, state.globalRange_.first,
                               state.globalRange_.last);
    co_return;
  }
  // Split into the largest power of two of parts that is smaller than
  // `numThreads` (e.g. 4 parts for 6 to 8 threads), like Boost. Each part is
  // sorted by a parallel quicksort, so the other threads are used too.
  auto numRecursions =
      static_cast<uint32_t>(std::bit_width(numThreads - 1)) - 1;
  co_await sortRecursively(state, 0, state.numBlocks_, numRecursions);
  co_await moveBlocks(state);
}

// The default tuning parameters for elements of type `Value`.
template <typename Value>
[[nodiscard]] constexpr SortParams defaultSortParams() {
  return {blockSizeFor<Value>(), defaultMaxElementsPerTask<Value>()};
}

// Sort `[begin, end)` with the given tuning parameters in a single task in the
// calling thread, without any executor. A cancellable sort is split into parts
// between which the cancellation is checked, a sort that can't be cancelled is
// one `pdqsort` (the split costs 5-10% on a big input of `IdTable` rows).
template <typename Iterator, typename Compare, typename CheckCancellation>
void sortInCallingThread(Iterator begin, Iterator end, const Compare& comp,
                         SortParams params,
                         const CheckCancellation& checkCancellation) {
  // Cheap special cases: already sorted (including empty), or sorted in
  // reverse.
  if (isSorted(begin, end, comp, checkCancellation)) {
    return;
  }
  if (isDescending(begin, end, comp, checkCancellation)) {
    reverseRange(begin, end, checkCancellation);
    return;
  }
  if constexpr (std::is_same_v<CheckCancellation, ad_utility::Noop>) {
    boost::sort::pdqsort(begin, end, comp);
  } else {
    serialQuicksort(begin, end, comp, params.maxElementsPerTask,
                    checkCancellation);
  }
}

// Sort `[begin, end)` with the given tuning parameters, see
// `blockIndirectSort` below. Should run on `exec`: the tasks of the sort resume
// their parents on the executor of the parent, so running elsewhere is correct,
// but costs a hop between the executors for every join.
template <typename Iterator, typename Compare, typename CheckCancellation>
net::awaitable<void> sortOnExecutor(Iterator begin, Iterator end, Compare comp,
                                    uint32_t numThreads,
                                    ql::any_io_executor exec, SortParams params,
                                    CheckCancellation checkCancellation) {
  AD_CORRECTNESS_CHECK(params.blockSize > 0);
  AD_CORRECTNESS_CHECK(params.maxElementsPerTask >= 16);
  // At most one thread per group of blocks.
  size_t numElements = static_cast<size_t>(end - begin);
  numThreads = std::min(
      numThreads, static_cast<uint32_t>(
                      numElements / (params.blockSize * BLOCKS_PER_TASK) + 1));

  // Sort small inputs (or without threads) in a single task.
  if (numElements < params.maxElementsPerTask || numThreads < 2) {
    sortInCallingThread(begin, end, comp, params, checkCancellation);
    co_return;
  }

  // Cheap special cases: already sorted, or sorted in reverse.
  if (isSorted(begin, end, comp, checkCancellation)) {
    co_return;
  }
  if (isDescending(begin, end, comp, checkCancellation)) {
    reverseRange(begin, end, checkCancellation);
    co_return;
  }

  BlockSortState<Iterator, Compare, CheckCancellation> state{
      begin, end, std::move(comp), params, exec, std::move(checkCancellation)};
  co_await startSort(state, numThreads);
}

// Blocking version of `sortOnExecutor`, see the note at `blockIndirectSort`.
// Rethrows the first exception of any task.
template <typename Iterator, typename Compare, typename CheckCancellation>
void runSort(Iterator begin, Iterator end, Compare comp, uint32_t numThreads,
             ql::any_io_executor exec, SortParams params,
             CheckCancellation checkCancellation) {
  net::co_spawn(exec,
                sortOnExecutor(begin, end, std::move(comp), numThreads, exec,
                               params, std::move(checkCancellation)),
                net::use_future)
      .get();
}

}  // namespace detail
#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

namespace detail {
// The cancellation check of the overloads of `blockIndirectSort` and
// `blockIndirectSortAsync` that take a `cancellationHandle`. Keeps the handle
// alive.
struct ThrowIfCancelled {
  ad_utility::SharedCancellationHandle handle_;
  void operator()() const { handle_->throwIfCancelled(); }
};

// Like `ThrowIfCancelled`, but for the overload of `blockIndirectSort` that
// takes the handle by reference (the handle outlives the synchronous sort).
struct ThrowIfCancelledRef {
  ad_utility::CancellationHandle<>* handle_;
  void operator()() const { handle_->throwIfCancelled(); }
};

// The implementation of all overloads of `blockIndirectSort` below.
// `checkCancellation` is `ad_utility::Noop`, a `ThrowIfCancelled`, or a
// `ThrowIfCancelledRef`.
template <typename Range, typename Compare, typename CheckCancellation>
void blockIndirectSortImpl(
    Range&& range, Compare comp, [[maybe_unused]] uint32_t numThreads,
    ql::any_io_executor exec,
    [[maybe_unused]] CheckCancellation checkCancellation) {
  AD_CONTRACT_CHECK(static_cast<bool>(exec));
  auto begin = ql::ranges::begin(range);
  auto end = begin + ql::ranges::distance(range);
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  boost::sort::pdqsort(begin, end, comp);
#else
  using Value = ql::ranges::range_value_t<Range>;
  // Without parallelism, the sort runs in the calling thread, so that it can
  // also be called from a thread of the `exec` itself.
  if (numThreads < 2) {
    sortInCallingThread(begin, end, comp, defaultSortParams<Value>(),
                        checkCancellation);
    return;
  }
  runSort(begin, end, std::move(comp), numThreads, std::move(exec),
          defaultSortParams<Value>(), std::move(checkCancellation));
#endif
}
}  // namespace detail

// Sort `range` by `comp` (a strict weak ordering) on `exec`, which must not be
// empty. The sort is not stable. Small inputs are sorted by a single task, and
// below `minNumThreadsForBlocks` threads only the parallel quicksort is used.
// With `numThreads < 2`, the sort runs completely in the calling thread and
// doesn't use the `exec` at all.
//
// `numThreads` is a hint for how many tasks of the sort run at the same time.
// For the best performance, `exec` should be run by at least that many threads.
// It determines the number of parts of the sort.
//
// IMPORTANT: Unless `numThreads < 2`, the calling thread blocks until the sort
// is done, so `exec` has to be run by other threads (e.g. a
// `boost::asio::thread_pool` that this thread is not part of), and must not be
// a strand. From a coroutine, prefer `blockIndirectSortAsync` below, which
// doesn't block.
//
// The iterators may hand out proxy references, like those of `IdTable`. The
// elements are sorted in place, so sorting a temporary container (e.g. a
// `std::vector` rvalue) has no visible effect.
//
// If an exception is thrown (e.g. by `comp`), it is rethrown once all tasks
// have finished, and the contents of `range` are unspecified.
//
// In C++17 mode (no coroutines), this always sorts single-threaded in the
// calling thread; `numThreads` and `exec` are then not used.
CPP_template(typename Range, typename Compare)(
    requires ql::ranges::random_access_range<Range>)
void blockIndirectSort(Range&& range, Compare comp, uint32_t numThreads,
                       ql::any_io_executor exec) {
  detail::blockIndirectSortImpl(AD_FWD(range), std::move(comp), numThreads,
                                std::move(exec), ad_utility::noop);
}

// Like above, but the sort can be cancelled via `cancellationHandle` (must not
// be `nullptr`): it then throws a `CancellationException`, like any other
// exception (see above).
//
// The handle is checked often enough for its watchdog: at the start of every
// task (a task sorts at most `defaultMaxElementsPerTask` elements, or merges
// or moves at most `BLOCKS_PER_TASK` blocks), for every element that a
// partition scans, and every `ELEMENTS_PER_CANCELLATION_CHECK` elements of the
// other linear passes over a bigger range (scans and reversals). A sort in a
// single task (`numThreads < 2`) is split into parts of the size of a task,
// see `serialQuicksort`.
//
// NOTE: In C++17 mode, the sort can't be cancelled.
CPP_template(typename Range, typename Compare)(
    requires ql::ranges::random_access_range<Range>)
void blockIndirectSort(
    Range&& range, Compare comp, uint32_t numThreads, ql::any_io_executor exec,
    ad_utility::SharedCancellationHandle cancellationHandle) {
  AD_CONTRACT_CHECK(cancellationHandle != nullptr);
  detail::blockIndirectSortImpl(
      AD_FWD(range), std::move(comp), numThreads, std::move(exec),
      detail::ThrowIfCancelled{std::move(cancellationHandle)});
}

// Like above, but the `cancellationHandle` is passed by reference. This is
// enough, because the sort is synchronous.
CPP_template(typename Range, typename Compare)(
    requires ql::ranges::random_access_range<Range>)
void blockIndirectSort(Range&& range, Compare comp, uint32_t numThreads,
                       ql::any_io_executor exec,
                       ad_utility::CancellationHandle<>& cancellationHandle) {
  detail::blockIndirectSortImpl(
      AD_FWD(range), std::move(comp), numThreads, std::move(exec),
      detail::ThrowIfCancelledRef{&cancellationHandle});
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
namespace detail {
// The implementation of both overloads of `blockIndirectSortAsync` below, see
// `blockIndirectSortImpl`.
template <typename Range, typename Compare, typename CheckCancellation>
net::awaitable<void> blockIndirectSortAsyncImpl(
    Range&& range, Compare comp, uint32_t numThreads, ql::any_io_executor exec,
    CheckCancellation checkCancellation) {
  AD_CONTRACT_CHECK(static_cast<bool>(exec));
  auto begin = ql::ranges::begin(range);
  auto end = begin + ql::ranges::distance(range);
  using Value = ql::ranges::range_value_t<Range>;
  // The sort runs on `exec`, see `sortOnExecutor`, and the `co_spawn` brings
  // us back to our own executor.
  co_await net::co_spawn(
      exec,
      sortOnExecutor(begin, end, std::move(comp), numThreads, exec,
                     defaultSortParams<Value>(), std::move(checkCancellation)),
      net::use_awaitable);
}
}  // namespace detail

// Like `blockIndirectSort`, but the calling coroutine suspends until the sort
// is done instead of blocking its thread, so it may also run on `exec` (e.g. on
// a `boost::asio::thread_pool` with a single thread). Afterwards, it resumes on
// its own executor.
//
// NOTE: `range` is only accessed once the result is awaited, so it has to stay
// alive until then. Temporaries in `co_await blockIndirectSortAsync(...)` do.
CPP_template(typename Range, typename Compare)(
    requires ql::ranges::random_access_range<Range>)
boost::asio::awaitable<void> blockIndirectSortAsync(Range&& range, Compare comp,
                                                    uint32_t numThreads,
                                                    ql::any_io_executor exec) {
  return detail::blockIndirectSortAsyncImpl(AD_FWD(range), std::move(comp),
                                            numThreads, std::move(exec),
                                            ad_utility::noop);
}

// Like above, but cancellable, see the second overload of `blockIndirectSort`.
CPP_template(typename Range, typename Compare)(
    requires ql::ranges::random_access_range<Range>)
boost::asio::awaitable<void> blockIndirectSortAsync(
    Range&& range, Compare comp, uint32_t numThreads, ql::any_io_executor exec,
    ad_utility::SharedCancellationHandle cancellationHandle) {
  AD_CONTRACT_CHECK(cancellationHandle != nullptr);
  return detail::blockIndirectSortAsyncImpl(
      AD_FWD(range), std::move(comp), numThreads, std::move(exec),
      detail::ThrowIfCancelled{std::move(cancellationHandle)});
}
#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

}  // namespace ad_utility::blockSort

#endif  // QLEVER_SRC_UTIL_BLOCKSORT_BLOCKINDIRECTSORT_H
