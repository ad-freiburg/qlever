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

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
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

// The time that a parallel sort of `numElements` elements waits for the threads
// of the executor to join its team (see `ExecutorThreadPool`): 3 ns per
// element, but at least the `DEFAULT_JOIN_TIMEOUT`.
//
// The threads of an executor that is busy with long tasks (for example the
// compression and the merging of an index build) often need longer than the
// `DEFAULT_JOIN_TIMEOUT` until they are free. A sort that gives up on them
// after that time runs serially, or with a small team, which costs a large
// sort far more time than a longer wait would have. So the timeout grows with
// the input: it is a few percent of the time that a serial sort of the
// elements takes, which is what the sort can lose by waiting, whereas it can
// win most of that time if the threads join. If the executor is idle, the
// timeout does not matter, because the wait ends as soon as the team is
// complete.
constexpr std::chrono::microseconds joinTimeoutFor(size_t numElements) {
  constexpr size_t NANOSECONDS_PER_ELEMENT = 3;
  return std::max(
      DEFAULT_JOIN_TIMEOUT,
      std::chrono::microseconds{numElements * NANOSECONDS_PER_ELEMENT / 1000});
}

// Sort the `elements` by the `less` comparator in place with IPS⁴o: in
// parallel on up to `numThreads` threads (including the calling thread) of the
// `executor` (see `ExecutorThreadPool` for which threads are actually used),
// or serially if `numThreads` is `1` or there are too few elements for a
// parallel sort. The sort is not stable.
//
// The `numThreads` are an upper bound that is independent of the number of
// threads of the `executor`. More threads are not always faster: a sort of
// many large elements is limited by the memory bandwidth of the machine, and
// then only uses more CPU time with more threads.
//
// Cancellation: The `cancellationHandle` (which may be `nullptr`) is checked
// before and after the sort, but not during the sort. So if it is already
// cancelled when the sort starts, a `CancellationException` is thrown, and the
// `elements` are not modified. If it is cancelled during the sort, the sort
// runs to its end nevertheless, and the `CancellationException` is thrown
// afterwards (the `elements` are then sorted).
//
// NOTE: A running sort of IPS⁴o cannot be stopped from the outside without
// modifying IPS⁴o. The only code of the caller that runs during the sort is
// the comparator, and it can neither throw (the other threads of a parallel
// sort would wait forever at a barrier for the thread that threw, and a
// serial sort would lose the elements that are in its buffers), nor can it
// make the sort finish early by treating all elements as equal from some
// point on: a partitioning step of IPS⁴o classifies elements several times
// (when it distributes them to the buckets, and again when it permutes the
// blocks), and writes out of bounds if these classifications are not
// consistent. A check of the handle in the comparator would also be
// expensive compared to a comparator of only a few branch-free instructions.
// So a caller that needs a sort that reacts quickly to a cancellation has to
// sort smaller parts, or use another algorithm.
//
// NOTE: Don't call this on a thread of the `executor` with `numThreads > 1`
// if the threads of the executor might all be waiting for the calling thread:
// the helpers that the sort posts to the executor would never run, and the
// sort would then wait for them for the timeout (see `joinTimeoutFor`) before
// it runs serially. It would not deadlock though.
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
    ExecutorThreadPool threadPool{executor, maxNumThreads,
                                  joinTimeoutFor(elements.size())};
    ips4o::parallel::sort(elements.begin(), elements.end(), comparator,
                          threadPool);
  };
  if (cancellationHandle == nullptr) {
    sortWith(less);
    return;
  }
  cancellationHandle->throwIfCancelled();
  sortWith(less);
  cancellationHandle->throwIfCancelled();
}

}  // namespace ad_utility::ips4oOnExecutor

#endif  // QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OSORT_H
