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
#include <range/v3/range/conversion.hpp>
#include <range/v3/range/primitives.hpp>
#include <range/v3/view/drop.hpp>
#include <range/v3/view/iota.hpp>
#include <range/v3/view/stride.hpp>
#include <vector>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "backports/span.h"
#include "util/Exception.h"
#include "util/ParallelExecutor.h"
#include "util/Random.h"
#include "util/blockSort/BoostSortHeaders.h"

// A parallel sample sort of a span of trivially copyable elements, whose tasks
// run on an executor (see `sampleSortInParallel` at the end of this file).
namespace ad_utility::sampleSort {

// The maximal number of buckets of `sampleSortInParallel`, such that the index
// of a bucket fits into a byte.
constexpr size_t MAX_NUM_BUCKETS = 256;
// The number of buckets per thread of `sampleSortInParallel`. Several buckets
// per thread balance well, also if the buckets have different sizes.
constexpr size_t BUCKETS_PER_THREAD = 8;
// The number of chunks per thread into which the rows are split for the
// partitioning passes of `sampleSortInParallel`.
constexpr size_t CHUNKS_PER_THREAD = 4;
// The size of the random sample per bucket, from which the splitters are
// chosen.
constexpr size_t OVERSAMPLING = 32;

namespace detail {

// Return the `numBuckets - 1` splitters for the `rows`, sorted by `less`: every
// `OVERSAMPLING`-th element of a sorted random sample of `numBuckets *
// OVERSAMPLING` rows. The sample is drawn with a fixed seed: the sort is
// correct for any splitters, they only affect the balance of the buckets.
template <typename T, typename Less>
std::vector<T> chooseSplitters(ql::span<const T> rows, size_t numBuckets,
                               const Less& less) {
  AD_CORRECTNESS_CHECK(!rows.empty() && numBuckets > 0);
  FastRandomIntGenerator<uint64_t> random{RandomSeed::make(42)};
  std::vector<T> sample;
  sample.reserve(numBuckets * OVERSAMPLING);
  std::generate_n(std::back_inserter(sample), numBuckets * OVERSAMPLING,
                  [&rows, &random]() { return rows[random() % rows.size()]; });
  ql::ranges::sort(sample, less);
  return sample | ::ranges::views::drop(OVERSAMPLING) |
         ::ranges::views::stride(OVERSAMPLING) | ::ranges::to<std::vector>();
}

// Return the bucket of the `row` for the sorted `splitters`: the number of
// splitters that are not greater than the `row` (so a row that is equal to a
// splitter goes to the bucket after it).
template <typename T, typename Less>
uint8_t bucketOf(const std::vector<T>& splitters, const T& row,
                 const Less& less) {
  static_assert(MAX_NUM_BUCKETS - 1 <= UINT8_MAX);
  return static_cast<uint8_t>(ql::ranges::upper_bound(splitters, row, less) -
                              splitters.begin());
}

// Pass 1 of the sample sort: write the bucket of each of the `rows` to the
// `buckets`, and return a histogram of the buckets per chunk (see
// `splitIntoChunks`), with one task per chunk.
template <typename T, typename Less, typename Chunks>
std::vector<std::vector<size_t>> computeBucketsAndHistograms(
    ql::span<const T> rows, ql::span<uint8_t> buckets,
    const std::vector<T>& splitters, const Less& less, const Chunks& chunks,
    const ql::any_io_executor& executor, size_t numThreads) {
  std::vector<std::vector<size_t>> histograms(
      ::ranges::size(chunks), std::vector<size_t>(splitters.size() + 1, 0));
  forEachChunkOnExecutor(executor, numThreads, chunks,
                         [&histograms, &splitters, &rows, &buckets, &less](
                             size_t chunkIdx, size_t begin, size_t end) {
                           auto& histogram = histograms[chunkIdx];
                           for (size_t i = begin; i < end; ++i) {
                             uint8_t bucket =
                                 bucketOf(splitters, rows[i], less);
                             buckets[i] = bucket;
                             ++histogram[bucket];
                           }
                         });
  return histograms;
}

// Where the buckets of the sample sort begin in the `scratch`, see
// `computeBucketOffsets`.
struct BucketOffsets {
  // The offset in the `scratch` from which each chunk writes the rows of each
  // bucket: `chunkOffsets_[chunkIdx][bucket]`.
  std::vector<std::vector<size_t>> chunkOffsets_;
  // The beginning of each bucket in the `scratch`, plus the end of the last
  // bucket, so bucket `b` is `[bucketBegin_[b], bucketBegin_[b + 1])`.
  std::vector<size_t> bucketBegin_;
};

// Compute the `BucketOffsets` from the `histograms` of the chunks: the buckets
// are laid out one after the other, and within a bucket, the rows of the chunks
// are laid out in the order of the chunks (which makes the scatter of each
// chunk sequential per bucket).
inline BucketOffsets computeBucketOffsets(
    const std::vector<std::vector<size_t>>& histograms) {
  AD_CORRECTNESS_CHECK(!histograms.empty());
  const size_t numChunks = histograms.size();
  const size_t numBuckets = histograms.front().size();
  BucketOffsets result{std::vector<std::vector<size_t>>(
                           numChunks, std::vector<size_t>(numBuckets)),
                       std::vector<size_t>(numBuckets + 1)};
  size_t offset = 0;
  for (size_t b = 0; b < numBuckets; ++b) {
    result.bucketBegin_[b] = offset;
    for (size_t c = 0; c < numChunks; ++c) {
      result.chunkOffsets_[c][b] = offset;
      offset += histograms[c][b];
    }
  }
  result.bucketBegin_[numBuckets] = offset;
  return result;
}

// Pass 2 of the sample sort: copy each of the `rows` to the next free position
// of its bucket in the `scratch`, as given by the `chunkOffsets` (which are
// advanced), with one task per chunk.
template <typename T, typename Chunks>
void scatterIntoBuckets(ql::span<const T> rows, ql::span<const uint8_t> buckets,
                        ql::span<T> scratch,
                        std::vector<std::vector<size_t>>& chunkOffsets,
                        const Chunks& chunks,
                        const ql::any_io_executor& executor,
                        size_t numThreads) {
  forEachChunkOnExecutor(executor, numThreads, chunks,
                         [&chunkOffsets, &scratch, &buckets, &rows](
                             size_t chunkIdx, size_t begin, size_t end) {
                           auto& offsets = chunkOffsets[chunkIdx];
                           for (size_t i = begin; i < end; ++i) {
                             scratch[offsets[buckets[i]]++] = rows[i];
                           }
                         });
}

// Pass 3 of the sample sort: sort each bucket of the `scratch` (see
// `BucketOffsets::bucketBegin_`) by `less` and copy it back to the same
// position of the `rows`, with one task per bucket. The largest buckets are
// sorted first, so that the work is balanced well between the threads.
template <typename T, typename Less>
void sortBucketsAndCopyBack(ql::span<T> scratch, ql::span<T> rows,
                            const std::vector<size_t>& bucketBegin,
                            const Less& less,
                            const ql::any_io_executor& executor,
                            size_t numThreads) {
  const size_t numBuckets = bucketBegin.size() - 1;
  auto bucketSize = [&bucketBegin](size_t b) {
    return bucketBegin[b + 1] - bucketBegin[b];
  };
  auto largestFirst = ::ranges::views::iota(size_t{0}, numBuckets) |
                      ::ranges::to<std::vector>();
  ql::ranges::sort(largestFirst, std::greater<>{}, bucketSize);
  runIndexedTasksOnExecutor(
      executor, numThreads, numBuckets,
      [&largestFirst, &bucketBegin, &bucketSize, &scratch, &rows,
       &less](size_t taskIdx) {
        const size_t b = largestFirst[taskIdx];
        auto bucket = scratch.subspan(bucketBegin[b], bucketSize(b));
        boost::sort::pdqsort(bucket.begin(), bucket.end(), less);
        ql::ranges::copy(bucket, rows.begin() + bucketBegin[b]);
      });
}

}  // namespace detail

// Sort the `rows` by the `less` comparator, in parallel with a sample sort:
// pick splitters from a random sample, partition the rows into buckets by the
// splitters (a histogram pass and a scatter pass, both parallel over chunks of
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
  ql::span<const T> constRows{rows};
  const size_t numBuckets =
      std::min(MAX_NUM_BUCKETS, numThreads * BUCKETS_PER_THREAD);
  const auto splitters = detail::chooseSplitters(constRows, numBuckets, less);
  const auto chunks = splitIntoChunks(numRows, numThreads * CHUNKS_PER_THREAD);
  const auto histograms = detail::computeBucketsAndHistograms(
      constRows, buckets, splitters, less, chunks, executor, numThreads);
  auto offsets = detail::computeBucketOffsets(histograms);
  AD_CORRECTNESS_CHECK(offsets.bucketBegin_.back() == numRows);
  detail::scatterIntoBuckets(constRows, ql::span<const uint8_t>{buckets},
                             scratch, offsets.chunkOffsets_, chunks, executor,
                             numThreads);
  detail::sortBucketsAndCopyBack(scratch, rows, offsets.bucketBegin_, less,
                                 executor, numThreads);
}

}  // namespace ad_utility::sampleSort

#endif  // QLEVER_SRC_UTIL_SAMPLESORT_SAMPLESORT_H
