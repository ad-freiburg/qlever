// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_PARALLELISM_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_PARALLELISM_H

#include <algorithm>
#include <boost/asio/thread_pool.hpp>
#include <cstddef>

#include "backports/asio.h"
#include "util/ParallelExecutor.h"

namespace ad_utility::rowMajorSort {

// Where, and with how many threads, a `sortIdTable` (see
// `RowMajorSort.h`) runs. By default it runs serially in the calling
// thread.
struct Parallelism {
  ql::any_io_executor executor_{};
  size_t numThreads_ = 1;

  // Return whether the sort runs in parallel. This is never the case on a
  // thread that runs the `executor_` itself, because a parallel sort waits for
  // its tasks on the executor, and these might never run if all the threads of
  // the executor wait like this.
  bool isParallel() const {
    return numThreads_ > 1 && static_cast<bool>(executor_) &&
           !runsInThisThread();
  }

 private:
  // Return whether the calling thread is one of the threads of the
  // `executor_`. This can only be determined for the executor of a
  // `boost::asio::thread_pool` (which the global executor is); for all other
  // executors, assume that it is the case, which is the safe choice (see
  // `isParallel`).
  bool runsInThisThread() const {
    using PoolExecutor = boost::asio::thread_pool::executor_type;
    const auto* poolExecutor = executor_.target<PoolExecutor>();
    return poolExecutor == nullptr || poolExecutor->running_in_this_thread();
  }
};

// The minimal number of rows per task of `forRowRanges`. Below twice this
// number, `forRowRanges` runs serially.
constexpr size_t MIN_ROWS_PER_TASK = 1 << 14;

// Call `processRange(begin, end)` for disjoint non-empty ranges `[begin, end)`
// that cover
// `[0, numRows)`, in parallel if the `parallelism` allows it. Return only when
// all the calls are done.
template <typename ProcessRange>
void forRowRanges(size_t numRows, const Parallelism& parallelism,
                  const ProcessRange& processRange) {
  if (!parallelism.isParallel() || numRows < 2 * MIN_ROWS_PER_TASK) {
    if (numRows > 0) {
      processRange(size_t{0}, numRows);
    }
    return;
  }
  const size_t maxNumChunks =
      std::min(numRows / MIN_ROWS_PER_TASK, parallelism.numThreads_ * 4);
  forEachChunkOnExecutor(
      parallelism.executor_, parallelism.numThreads_,
      splitIntoChunks(numRows, maxNumChunks),
      [&processRange]([[maybe_unused]] size_t chunkIdx, size_t begin,
                      size_t end) { processRange(begin, end); });
}

}  // namespace ad_utility::rowMajorSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_PARALLELISM_H
