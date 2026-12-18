// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.
#ifndef QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OSORT_H
#define QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OSORT_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>

#include "backports/span.h"
#include "util/CancellationHandle.h"
#include "util/Executor.h"
#include "util/ips4oOnExecutor/ExecutorThreadPool.h"
#include "util/ips4oOnExecutor/Ips4oHeaders.h"

// Sort with IPS⁴o (in-place parallel super scalar samplesort, see
// https://github.com/ips4o/ips4o) on the threads of an executor (see
// `ExecutorThreadPool`), and with a cancellation handle.
namespace ad_utility::ips4oOnExecutor {

// The number of comparisons of a thread between two checks of the
// cancellation handle by `CancellableLess`.
constexpr uint32_t COMPARISONS_PER_CANCELLATION_CHECK = 1 << 10;

namespace detail {
// The number of comparisons of the calling thread since the last check of a
// cancellation handle, see `CancellableLess`. Per thread, because the copies
// of a comparator are used concurrently by several threads.
inline thread_local uint32_t comparisonsSinceCancellationCheck = 0;
}  // namespace detail

// A comparator that compares like `Less`, and returns `false` for every
// comparison once the `cancellationHandle_` has been cancelled (which is
// checked every `COMPARISONS_PER_CANCELLATION_CHECK` comparisons per thread).
// So a sort with this comparator finishes quickly after a cancellation: all
// the remaining elements are then equal, and IPS⁴o detects that a range of
// equal elements is sorted. The result is then of course not sorted, which the
// caller has to check (see `sort` below).
//
// NOTE: This is safe, because the loops of the sorting algorithms run while the
// comparator returns `true` (and an element is not less than itself). An
// exception thrown by the comparator could deadlock IPS⁴o, which waits for
// all threads at barriers.
template <typename Less>
struct CancellableLess {
  Less less_;
  CancellationHandle<>* cancellationHandle_;
  // Set once a check of the `cancellationHandle_` has found it cancelled, so
  // that all threads stop comparing right away.
  std::atomic<bool>* isCancelled_;

  template <typename T>
  bool operator()(const T& a, const T& b) const {
    if (isCancelled_->load(std::memory_order_relaxed)) [[unlikely]] {
      return false;
    }
    if (++detail::comparisonsSinceCancellationCheck >=
        COMPARISONS_PER_CANCELLATION_CHECK) [[unlikely]] {
      detail::comparisonsSinceCancellationCheck = 0;
      if (cancellationHandle_->isCancelled()) {
        isCancelled_->store(true, std::memory_order_relaxed);
        return false;
      }
    }
    return less_(a, b);
  }
};

// Sort the `elements` by the `less` comparator in place with IPS⁴o: in
// parallel on up to `numThreads` threads (including the calling thread) of the
// `executor` (see `ExecutorThreadPool` for which threads are actually used),
// or serially if `numThreads` is `1` or there are too few elements for a
// parallel sort. The sort is not stable.
//
// If the `cancellationHandle` (which may be `nullptr`) is cancelled during the
// sort, the sort stops early, and a `CancellationException` is thrown (the
// `elements` are then permuted, but not sorted).
//
// NOTE: Don't call this on a thread of the `executor` with `numThreads > 1`
// if the threads of the executor might all be waiting for the calling thread:
// the helpers that the sort posts to the executor would never run, and the
// sort would then wait for them for the timeout of `ExecutorThreadPool`
// before it runs serially. It would not deadlock though.
template <typename T, typename Less>
void sort(ql::span<T> elements, const Less& less,
          const qlever::Executor& executor, size_t numThreads,
          const SharedCancellationHandle& cancellationHandle = nullptr) {
  auto sortWith = [&elements, &executor, numThreads](const auto& comparator) {
    using Config = ips4o::Config<>;
    const int maxNumThreads = Config::numThreadsFor(
        elements.begin(), elements.end(), static_cast<int>(numThreads));
    if (maxNumThreads < 2 || !executor) {
      ips4o::sort(elements.begin(), elements.end(), comparator);
      return;
    }
    // EXPERIMENTAL: Wait longer for the threads of the executor to join the
    // team if the input is large. If the threads of the executor are all busy
    // with other (long) tasks when the sort starts, the team otherwise only
    // consists of the calling thread, and a large input is then sorted
    // serially while the rest of the pipeline waits for the sort. The time is
    // a few percent of what the serial sort would take. The environment
    // variable `QLEVER_SORT_JOIN_TIMEOUT_NS_PER_ELEMENT` overrides the factor.
    static const size_t nanosecondsPerElement = []() -> size_t {
      const char* value =
          std::getenv("QLEVER_SORT_JOIN_TIMEOUT_NS_PER_ELEMENT");
      return value == nullptr ? 3 : std::strtoull(value, nullptr, 10);
    }();
    auto joinTimeout =
        std::max(DEFAULT_JOIN_TIMEOUT,
                 std::chrono::microseconds{elements.size() *
                                           nanosecondsPerElement / 1000});
    ExecutorThreadPool threadPool{executor, maxNumThreads, joinTimeout};
    if (std::getenv("QLEVER_SORTER_STATISTICS") != nullptr) {
      std::cerr << "Parallel sort of " << elements.size()
                << " elements with a team of " << threadPool.numThreads()
                << " of " << maxNumThreads << " threads" << std::endl;
    }
    ips4o::parallel::sort(elements.begin(), elements.end(), comparator,
                          threadPool);
  };
  if (cancellationHandle == nullptr) {
    sortWith(less);
    return;
  }
  std::atomic<bool> isCancelled = false;
  sortWith(CancellableLess<Less>{less, cancellationHandle.get(), &isCancelled});
  cancellationHandle->throwIfCancelled();
}

}  // namespace ad_utility::ips4oOnExecutor

#endif  // QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OSORT_H
