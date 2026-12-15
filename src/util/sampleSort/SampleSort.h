// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_SAMPLESORT_SAMPLESORT_H
#define QLEVER_SRC_UTIL_SAMPLESORT_SAMPLESORT_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <random>
#include <range/v3/range/conversion.hpp>
#include <range/v3/view/drop.hpp>
#include <range/v3/view/stride.hpp>
#include <type_traits>
#include <utility>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "backports/span.h"
#include "util/ContainersWithAllocator.h"
#include "util/Exception.h"
#include "util/ParallelExecutor.h"
#include "util/Random.h"
#include "util/TransparentFunctors.h"
#include "util/Views.h"
#include "util/blockSort/BoostSortHeaders.h"

// A parallel sample sort of a span of trivially copyable elements, whose tasks
// run on an executor. See `sampleSortInParallel` at the end of this file for
// the algorithm and its terminology (sample, splitter, bucket, chunk,
// histogram).
namespace ad_utility::sampleSort {

// The type of the index of a bucket of `sampleSortInParallel`.
using BucketIndex = uint16_t;
// The maximal number of buckets of `sampleSortInParallel`, such that the index
// of each bucket fits into a `BucketIndex`.
constexpr size_t MAX_NUM_BUCKETS =
    size_t{std::numeric_limits<BucketIndex>::max()} + 1;
// The number of buckets per thread of `sampleSortInParallel`. Several buckets
// per thread balance well, also if the buckets have different sizes.
constexpr size_t NUM_BUCKETS_PER_THREAD = 8;
// The number of chunks per thread into which the rows are split for the
// partitioning passes of `sampleSortInParallel`.
constexpr size_t NUM_CHUNKS_PER_THREAD = 4;
// The size of the random sample per splitter (more precisely, per bucket),
// from which the splitters are chosen.
constexpr size_t NUM_SAMPLES_PER_SPLITTER = 32;
// The default for the minimal number of rows per chunk of
// `sampleSortInParallel`. For smaller inputs, the sort uses fewer threads (and
// therefore fewer chunks and buckets), or sorts serially, because the
// overhead of the tasks and of the sample would dominate the time. With this
// value, the sort was never slower than a serial `pdqsort` in our measurements
// (24-byte rows, 4 to 32 threads, 100 to 1M rows).
constexpr size_t DEFAULT_MIN_NUM_ROWS_PER_CHUNK = 1024;

// Return the number of threads that `sampleSortInParallel` uses for `numRows`
// rows: as many as possible (at most `numThreads`) such that each of the
// `NUM_CHUNKS_PER_THREAD` chunks per thread has at least `minNumRowsPerChunk`
// rows, but at least one. With one thread, the sort is serial.
inline size_t numThreadsForNumRows(size_t numRows, size_t numThreads,
                                   size_t minNumRowsPerChunk) {
  const size_t numRowsPerThread =
      std::max(minNumRowsPerChunk, size_t{1}) * NUM_CHUNKS_PER_THREAD;
  return std::clamp(numRows / numRowsPerThread, size_t{1}, numThreads);
}

namespace detail {

// Return the `numBuckets - 1` splitters for the `rows`, sorted by `less`: every
// `NUM_SAMPLES_PER_SPLITTER`-th element of a sorted random sample of
// `numBuckets * NUM_SAMPLES_PER_SPLITTER` rows, drawn uniformly. The sample is
// drawn with a fixed seed: the sort is correct for any splitters, they only
// affect the balance of the buckets. The sample and the splitters are
// allocated with the `allocator`.
template <typename T, typename Less>
qlm::vector<T> chooseSplitters(ql::span<const T> rows, size_t numBuckets,
                               Less less, const qlm::Allocator<T>& allocator) {
  AD_CORRECTNESS_CHECK(!rows.empty() && numBuckets > 0);
  FastRandomIntGenerator<uint64_t> random{RandomSeed::make(42)};
  std::uniform_int_distribution<size_t> randomIndex{0, rows.size() - 1};
  const size_t numSamples = numBuckets * NUM_SAMPLES_PER_SPLITTER;
  qlm::vector<T> sample{allocator};
  sample.reserve(numSamples);
  std::generate_n(
      std::back_inserter(sample), numSamples,
      [&rows, &randomIndex, &random]() { return rows[randomIndex(random)]; });
  boost::sort::pdqsort(sample.begin(), sample.end(), less);
  return sample | ::ranges::views::drop(NUM_SAMPLES_PER_SPLITTER) |
         ::ranges::views::stride(NUM_SAMPLES_PER_SPLITTER) |
         ::ranges::to<qlm::vector>(allocator);
}

// Return the bucket of the `row` for the sorted `splitters`: the number of
// splitters that are not greater than the `row` (so a row that is equal to a
// splitter goes to the bucket after it).
template <typename Splitters, typename T, typename Less>
BucketIndex bucketOf(const Splitters& splitters, const T& row, Less less) {
  AD_CORRECTNESS_CHECK(ql::ranges::size(splitters) < MAX_NUM_BUCKETS);
  return static_cast<BucketIndex>(
      ql::ranges::upper_bound(splitters, row, less) -
      ql::ranges::begin(splitters));
}

// A number for each pair of a chunk and a bucket, for example the histograms
// of the chunks (see `sampleSortInParallel`).
class PerChunkAndBucket {
 private:
  size_t numBuckets_;
  // The numbers of chunk `c` are `values_[c * numBuckets_ + b]`.
  qlm::vector<size_t> values_;

 public:
  // All numbers are initially zero, and are allocated with the `allocator`.
  PerChunkAndBucket(size_t numChunks, size_t numBuckets,
                    const qlm::Allocator<size_t>& allocator)
      : numBuckets_{numBuckets},
        values_(numChunks * numBuckets, size_t{0}, allocator) {}

  size_t numChunks() const {
    return numBuckets_ == 0 ? 0 : values_.size() / numBuckets_;
  }
  size_t numBuckets() const { return numBuckets_; }
  qlm::Allocator<size_t> getAllocator() const {
    return values_.get_allocator();
  }

  // Return the number of the `chunk` and the `bucket`.
  size_t& at(size_t chunk, size_t bucket) {
    return values_[chunk * numBuckets_ + bucket];
  }
  size_t at(size_t chunk, size_t bucket) const {
    return values_[chunk * numBuckets_ + bucket];
  }
};

// Where the buckets of the sample sort are in the `scratch`, see
// `computeBucketLayout`.
struct BucketLayout {
  // The beginning of each bucket in the `scratch`, plus the end of the last
  // bucket, so bucket `b` is `[bucketBegin_[b], bucketBegin_[b + 1])`.
  qlm::vector<size_t> bucketBegin_;
  // The offset in the `scratch` from which each chunk writes its rows of each
  // bucket.
  PerChunkAndBucket chunkWriteOffsets_;

  size_t numBuckets() const { return bucketBegin_.size() - 1; }
  size_t numRows() const { return bucketBegin_.back(); }
  size_t bucketSize(size_t bucket) const {
    return bucketBegin_[bucket + 1] - bucketBegin_[bucket];
  }
  // Return the `bucket` of the `scratch`.
  template <typename T>
  ql::span<T> getBucket(ql::span<T> scratch, size_t bucket) const {
    return scratch.subspan(bucketBegin_[bucket], bucketSize(bucket));
  }
};

// Compute the `BucketLayout` from the `histograms` of the chunks: the buckets
// are laid out one after the other, and within a bucket, the rows of the chunks
// are laid out in the order of the chunks (which makes the scatter of each
// chunk sequential per bucket). The layout is allocated with the allocator of
// the `histograms`.
inline BucketLayout computeBucketLayout(const PerChunkAndBucket& histograms) {
  const size_t numChunks = histograms.numChunks();
  const size_t numBuckets = histograms.numBuckets();
  AD_CORRECTNESS_CHECK(numChunks > 0 && numBuckets > 0);
  const auto allocator = histograms.getAllocator();
  BucketLayout result{qlm::vector<size_t>(numBuckets + 1, size_t{0}, allocator),
                      PerChunkAndBucket{numChunks, numBuckets, allocator}};
  size_t offset = 0;
  for (size_t b = 0; b < numBuckets; ++b) {
    result.bucketBegin_[b] = offset;
    for (size_t c = 0; c < numChunks; ++c) {
      result.chunkWriteOffsets_.at(c, b) = offset;
      offset += histograms.at(c, b);
    }
  }
  result.bucketBegin_[numBuckets] = offset;
  return result;
}

// The state of one call of `sampleSortInParallel` (see there), whose passes
// are the member functions.
template <typename T, typename Less, typename CheckCancellation>
class SampleSorter {
 private:
  ql::span<T> rows_;
  ql::span<T> scratch_;
  ql::span<BucketIndex> buckets_;
  Less less_;
  CheckCancellation checkCancellation_;
  ql::any_io_executor executor_;
  size_t numThreads_;
  qlm::Allocator<size_t> allocator_;
  qlm::vector<T> splitters_;
  decltype(splitIntoChunks(size_t{}, size_t{})) chunks_;

 public:
  // The `rows` must not be empty, see `sampleSortInParallel` for the other
  // arguments.
  SampleSorter(ql::span<T> rows, ql::span<T> scratch,
               ql::span<BucketIndex> buckets, Less less,
               ql::any_io_executor executor, size_t numThreads,
               const qlm::Allocator<T>& allocator,
               CheckCancellation checkCancellation)
      : rows_{rows},
        scratch_{scratch},
        buckets_{buckets},
        less_{std::move(less)},
        checkCancellation_{std::move(checkCancellation)},
        executor_{std::move(executor)},
        numThreads_{numThreads},
        allocator_{allocator},
        splitters_{chooseSplitters(
            ql::span<const T>{rows_},
            std::min(MAX_NUM_BUCKETS, numThreads_ * NUM_BUCKETS_PER_THREAD),
            less_, allocator)},
        chunks_{splitIntoChunks(rows_.size(),
                                numThreads_ * NUM_CHUNKS_PER_THREAD)} {}

  // Run all the passes of the sort.
  void sort() {
    auto layout = computeBucketLayout(computeBucketsAndHistograms());
    AD_CORRECTNESS_CHECK(layout.numRows() == rows_.size());
    // NOTE: This advances the `chunkWriteOffsets_`, which are not needed
    // afterwards.
    scatterIntoBuckets(layout.chunkWriteOffsets_);
    sortBucketsAndCopyBack(layout);
  }

  // Pass 1: for each of the `rows_`, determine its bucket (using the
  // `splitters_`), and write the index of that bucket to the corresponding
  // position of the `buckets_`. Return the histogram of each chunk: the number
  // of its rows in each bucket. Runs one task per chunk.
  PerChunkAndBucket computeBucketsAndHistograms() {
    PerChunkAndBucket histograms{ql::ranges::size(chunks_),
                                 splitters_.size() + 1, allocator_};
    forEachChunkOnExecutor(
        executor_, numThreads_, chunks_,
        [this, &histograms](size_t chunkIdx, size_t begin, size_t end) {
          for (size_t i = begin; i < end; ++i) {
            BucketIndex bucket = bucketOf(splitters_, rows_[i], less_);
            buckets_[i] = bucket;
            ++histograms.at(chunkIdx, bucket);
          }
        });
    return histograms;
  }

  // Pass 2: copy each of the `rows_` to the next free position of its bucket in
  // the `scratch_`, as given by the `chunkWriteOffsets` (which are advanced).
  // Runs one task per chunk.
  void scatterIntoBuckets(PerChunkAndBucket& chunkWriteOffsets) {
    forEachChunkOnExecutor(
        executor_, numThreads_, chunks_,
        [this, &chunkWriteOffsets](size_t chunkIdx, size_t begin, size_t end) {
          for (size_t i = begin; i < end; ++i) {
            scratch_[chunkWriteOffsets.at(chunkIdx, buckets_[i])++] = rows_[i];
          }
        });
  }

  // Pass 3: sort each bucket of the `scratch_` (see the `layout`) and copy it
  // back to the same position of the `rows_`. Runs one task per bucket. The
  // largest buckets are sorted first, so that the work is balanced well
  // between the threads. Each task first calls `checkCancellation_`. If that
  // throws, the buckets that have not been started yet are skipped (see
  // `runIndexedTasksOnExecutor`), and the exception is rethrown.
  void sortBucketsAndCopyBack(const BucketLayout& layout) {
    auto largestFirst = integerRange(layout.numBuckets()) |
                        ::ranges::to<qlm::vector>(allocator_);
    boost::sort::pdqsort(largestFirst.begin(), largestFirst.end(),
                         [&layout](size_t a, size_t b) {
                           return layout.bucketSize(a) > layout.bucketSize(b);
                         });
    runIndexedTasksOnExecutor(
        executor_, numThreads_, layout.numBuckets(),
        [this, &largestFirst, &layout](size_t taskIdx) {
          checkCancellation_();
          const size_t b = largestFirst[taskIdx];
          auto bucket = layout.getBucket(scratch_, b);
          boost::sort::pdqsort(bucket.begin(), bucket.end(), less_);
          ql::ranges::copy(bucket, rows_.begin() + layout.bucketBegin_[b]);
        });
  }
};

}  // namespace detail

// Sort the `rows` by the `less` comparator, in parallel with a sample sort. The
// algorithm and its terminology:
//
// - A random *sample* of the rows is drawn and sorted. Every
//   `NUM_SAMPLES_PER_SPLITTER`-th element of the sample is a *splitter*.
// - The splitters divide the possible values into *buckets*: bucket `b` holds
//   the rows between splitter `b - 1` and splitter `b`. There are
//   `NUM_BUCKETS_PER_THREAD` buckets per thread, at most `MAX_NUM_BUCKETS`.
// - For the partitioning, the rows are split into *chunks*, contiguous ranges
//   of the input that are processed by one task each, independently of the
//   buckets. Pass 1 writes the index of the bucket of each row to the `buckets`
//   and counts the rows of each bucket per chunk (the *histogram* of the
//   chunk). Pass 2 copies each row into its bucket in the `scratch`, where the
//   buckets are contiguous, one after the other.
// - Pass 3 sorts each bucket with `pdqsort` and copies it back to the `rows`,
//   in parallel over the buckets.
//
// The partitioning is only two passes of sequential memory access, and the
// buckets are sorted completely independently of each other, which is what
// makes this faster than a parallel quicksort (whose top-level partitions are
// sequential) or a merge of sorted parts.
//
// The `scratch` and the `buckets` have to be at least as large as the `rows`.
// All other memory of the sort (the sample, the splitters, the histograms and
// the layout of the buckets) is allocated with the `allocator`. Its size only
// depends on `numThreads`, not on the number of `rows`.
//
// The sort runs on up to `numThreads` threads of the `executor`, but on fewer
// for small inputs, such that each chunk has at least `minNumRowsPerChunk` rows
// (see `numThreadsForNumRows`). If this is only one thread, the `rows` are
// sorted serially with `pdqsort` in the calling thread, without the `scratch`
// and the `buckets`. The parallel sort also runs in the calling thread (see
// `runIndexedTasksOnExecutor`, so it is correct, but serial, if the calling
// thread is a thread of the `executor`). The sort is not stable.
//
// Before the sort of each bucket (or once before the serial sort), the sort
// calls `checkCancellation()`, which may throw to cancel the sort (for example,
// by calling `throwIfCancelled` on a `CancellationHandle`). The exception is
// rethrown once all running tasks are done, and the content of the `rows` is
// then unspecified (in particular, it is not necessarily a permutation of the
// input). The default `Noop` check is optimized away.
template <typename T, typename Less, typename CheckCancellation = Noop>
void sampleSortInParallel(
    ql::span<T> rows, ql::span<T> scratch, ql::span<BucketIndex> buckets,
    Less less, const ql::any_io_executor& executor, size_t numThreads,
    const qlm::Allocator<T>& allocator,
    CheckCancellation checkCancellation = {},
    size_t minNumRowsPerChunk = DEFAULT_MIN_NUM_ROWS_PER_CHUNK) {
  // The `scratch` may be uninitialized memory (as in
  // `rowMajorSort::sortIdTable`), into which the rows are copied by
  // assignment. Non-trivial types would need a different kind of scratch
  // buffer, into which the rows are constructed and later destroyed.
  static_assert(std::is_trivially_copyable_v<T>);
  AD_CONTRACT_CHECK(scratch.size() >= rows.size() &&
                    buckets.size() >= rows.size());
  AD_CONTRACT_CHECK(numThreads > 0);
  if (rows.size() < 2) {
    return;
  }
  const size_t numThreadsToUse =
      numThreadsForNumRows(rows.size(), numThreads, minNumRowsPerChunk);
  if (numThreadsToUse == 1) {
    checkCancellation();
    boost::sort::pdqsort(rows.begin(), rows.end(), less);
    return;
  }
  detail::SampleSorter<T, Less, CheckCancellation>{
      rows,     scratch,         buckets,   std::move(less),
      executor, numThreadsToUse, allocator, std::move(checkCancellation)}
      .sort();
}

}  // namespace ad_utility::sampleSort

#endif  // QLEVER_SRC_UTIL_SAMPLESORT_SAMPLESORT_H
