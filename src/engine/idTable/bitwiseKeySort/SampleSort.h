// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_SAMPLESORT_H
#define QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_SAMPLESORT_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "backports/span.h"
#include "util/Exception.h"
#include "util/ParallelExecutor.h"
#include "util/blockSort/BoostSortHeaders.h"

namespace ad_utility::bitwiseKeySort {

// The maximal number of buckets of `sampleSortInParallel`, such that the index
// of a bucket fits into a byte.
constexpr size_t MAX_NUM_BUCKETS = 256;

// Sort the `rows` by the `less` comparator, in parallel with a sample sort:
// pick splitters from a random sample, partition the rows into buckets by the
// splitters (a histogram pass and a scatter pass, both parallel over ranges of
// rows), and sort each bucket with `pdqsort`, in parallel over the buckets.
// The partitioning is only two passes of sequential memory access, and the
// buckets are sorted completely independently of each other, which is what
// makes this faster than a parallel quicksort (whose top-level partitions are
// sequential) or a merge of sorted parts.
//
// The rows are scattered into the `scratch`, sorted there, and copied back.
// The `buckets` hold the bucket index of each row. Both have to be at least as
// large as the `rows`. The sort runs on up to `numThreads` threads of the
// `executor`, and in the calling thread (see `runIndexedTasksOnExecutor`, so
// it is correct, but serial, if the calling thread is a thread of the
// `executor`). The sort is not stable. `T` has to be trivially copyable.
template <typename T, typename Less>
void sampleSortInParallel(ql::span<T> rows, ql::span<T> scratch,
                          ql::span<uint8_t> buckets, Less less,
                          const ql::any_io_executor& executor,
                          size_t numThreads) {
  const size_t numRows = rows.size();
  AD_CONTRACT_CHECK(scratch.size() >= numRows && buckets.size() >= numRows);
  AD_CONTRACT_CHECK(numThreads > 0);
  if (numRows < 2) {
    return;
  }
  // Several buckets per thread, so that buckets of different sizes still
  // balance well.
  const size_t numBuckets = std::min(MAX_NUM_BUCKETS, numThreads * 8);
  constexpr size_t oversampling = 32;

  // The splitters: a sorted random sample, of which every `oversampling`-th
  // element is taken.
  std::vector<T> sample;
  sample.reserve(numBuckets * oversampling);
  {
    // A cheap fixed-seed generator suffices (the sort is correct for any
    // splitters, they only affect the balance of the buckets).
    uint64_t state = 0x9E3779B97F4A7C15ull;
    for (size_t i = 0; i < numBuckets * oversampling; ++i) {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      sample.push_back(rows[state % numRows]);
    }
  }
  boost::sort::pdqsort(sample.begin(), sample.end(), less);
  std::vector<T> splitters;
  splitters.reserve(numBuckets - 1);
  for (size_t b = 1; b < numBuckets; ++b) {
    splitters.push_back(sample[b * oversampling]);
  }
  // The bucket of a row is the number of splitters that are not greater than
  // it (so rows equal to a splitter go to the bucket after it).
  auto bucketOf = [&splitters, &less](const T& row) -> uint8_t {
    return static_cast<uint8_t>(
        std::upper_bound(splitters.begin(), splitters.end(), row, less) -
        splitters.begin());
  };

  // Pass 1: the bucket of each row, and a histogram per task.
  const size_t numTasks = numThreads * 4;
  const size_t rowsPerTask = (numRows + numTasks - 1) / numTasks;
  std::vector<std::vector<size_t>> histograms(
      numTasks, std::vector<size_t>(numBuckets, 0));
  auto taskRange = [&](size_t taskIdx) {
    size_t begin = std::min(taskIdx * rowsPerTask, numRows);
    size_t end = std::min(begin + rowsPerTask, numRows);
    return std::pair{begin, end};
  };
  runIndexedTasksOnExecutor(executor, numThreads, numTasks,
                            [&](size_t taskIdx) {
                              auto [begin, end] = taskRange(taskIdx);
                              auto& histogram = histograms[taskIdx];
                              for (size_t i = begin; i < end; ++i) {
                                uint8_t bucket = bucketOf(rows[i]);
                                buckets[i] = bucket;
                                ++histogram[bucket];
                              }
                            });

  // The offsets: bucket by bucket, task by task (so that the rows of a bucket
  // keep the order of the tasks, which doesn't matter for the sort, but makes
  // the scatter sequential per task and bucket).
  std::vector<std::vector<size_t>> offsets(numTasks,
                                           std::vector<size_t>(numBuckets, 0));
  std::vector<size_t> bucketBegin(numBuckets + 1, 0);
  {
    size_t offset = 0;
    for (size_t b = 0; b < numBuckets; ++b) {
      bucketBegin[b] = offset;
      for (size_t t = 0; t < numTasks; ++t) {
        offsets[t][b] = offset;
        offset += histograms[t][b];
      }
    }
    bucketBegin[numBuckets] = offset;
    AD_CORRECTNESS_CHECK(offset == numRows);
  }

  // Pass 2: scatter the rows into the buckets of the `scratch`.
  runIndexedTasksOnExecutor(executor, numThreads, numTasks,
                            [&](size_t taskIdx) {
                              auto [begin, end] = taskRange(taskIdx);
                              auto& offset = offsets[taskIdx];
                              for (size_t i = begin; i < end; ++i) {
                                scratch[offset[buckets[i]]++] = rows[i];
                              }
                            });

  // Pass 3: sort the buckets, largest first (for the balance), and copy each
  // sorted bucket back.
  std::vector<size_t> bucketOrder(numBuckets);
  std::iota(bucketOrder.begin(), bucketOrder.end(), size_t{0});
  ql::ranges::sort(bucketOrder, [&bucketBegin](size_t a, size_t b) {
    return bucketBegin[a + 1] - bucketBegin[a] >
           bucketBegin[b + 1] - bucketBegin[b];
  });
  runIndexedTasksOnExecutor(
      executor, numThreads, numBuckets, [&](size_t taskIdx) {
        size_t b = bucketOrder[taskIdx];
        auto begin = scratch.begin() + bucketBegin[b];
        auto end = scratch.begin() + bucketBegin[b + 1];
        boost::sort::pdqsort(begin, end, less);
        std::copy(begin, end, rows.begin() + bucketBegin[b]);
      });
}

}  // namespace ad_utility::bitwiseKeySort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_SAMPLESORT_H
