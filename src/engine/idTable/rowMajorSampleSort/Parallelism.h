// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_PARALLELISM_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_PARALLELISM_H

#include <algorithm>
#include <boost/asio/thread_pool.hpp>
#include <cstddef>
#include <range/v3/range/primitives.hpp>

#include "backports/asio.h"
#include "util/Exception.h"
#include "util/Math.h"
#include "util/ParallelExecutor.h"
#include "util/views/ChunkedIotaView.h"

namespace ad_utility::rowMajorSampleSort {

// Where, and with how many threads, a `sortIdTable` (see
// `RowMajorSampleSort.h`) runs. By default it runs serially in the calling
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

// Split `[0, numRows)` into at most `maxNumChunks` consecutive, non-empty
// chunks of (almost) the same size, and return them as a random-access view of
// `std::pair{begin, end}` (see `chunkedIotaView`).
inline auto splitIntoChunks(size_t numRows, size_t maxNumChunks) {
  AD_CONTRACT_CHECK(maxNumChunks > 0);
  const size_t chunkSize = std::max(ceilDiv(numRows, maxNumChunks), size_t{1});
  return chunkedIotaView(size_t{0}, numRows, chunkSize);
}

// Call `f(chunkIdx, begin, end)` for each chunk `chunks[chunkIdx] == {begin,
// end}` of the `chunks` (see `splitIntoChunks`), as one task per chunk on up to
// `numThreads` threads of the `executor` and in the calling thread (see
// `runIndexedTasksOnExecutor`). Return only when all the calls are done.
template <typename Chunks, typename F>
void forEachChunkOnExecutor(const ql::any_io_executor& executor,
                            size_t numThreads, const Chunks& chunks,
                            const F& f) {
  runIndexedTasksOnExecutor(executor, numThreads, ::ranges::size(chunks),
                            [&chunks, &f](size_t chunkIdx) {
                              auto [begin, end] = chunks[chunkIdx];
                              f(chunkIdx, begin, end);
                            });
}

// Call `f(begin, end)` for disjoint non-empty ranges `[begin, end)` that cover
// `[0, numRows)`, in parallel if the `parallelism` allows it. Return only when
// all the calls are done.
template <typename F>
void forRowRanges(size_t numRows, const Parallelism& parallelism, const F& f) {
  if (!parallelism.isParallel() || numRows < 2 * MIN_ROWS_PER_TASK) {
    if (numRows > 0) {
      f(size_t{0}, numRows);
    }
    return;
  }
  const size_t maxNumChunks =
      std::min(numRows / MIN_ROWS_PER_TASK, parallelism.numThreads_ * 4);
  forEachChunkOnExecutor(parallelism.executor_, parallelism.numThreads_,
                         splitIntoChunks(numRows, maxNumChunks),
                         [&f]([[maybe_unused]] size_t chunkIdx, size_t begin,
                              size_t end) { f(begin, end); });
}

}  // namespace ad_utility::rowMajorSampleSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_PARALLELISM_H
