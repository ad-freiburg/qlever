// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <cstdint>
#include <functional>
#include <numeric>
#include <random>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "../util/IndexTestHelpers.h"
#include "backports/algorithm.h"
#include "util/Allocator.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"
#include "util/MemoryLimitTracker.h"
#include "util/sampleSort/SampleSort.h"

using ad_utility::sampleSort::BucketIndex;
using ad_utility::sampleSort::DEFAULT_MIN_NUM_ROWS_PER_CHUNK;
using ad_utility::sampleSort::MAX_NUM_BUCKETS;
using ad_utility::sampleSort::NUM_BUCKETS_PER_THREAD;
using ad_utility::sampleSort::NUM_CHUNKS_PER_THREAD;
using ad_utility::sampleSort::numThreadsForNumRows;
using ad_utility::sampleSort::sampleSortInParallel;
using ad_utility::sampleSort::detail::bucketOf;
using ad_utility::sampleSort::detail::chooseSplitters;
using ad_utility::sampleSort::detail::computeBucketLayout;
using ad_utility::sampleSort::detail::PerChunkAndBucket;
using ad_utility::testing::multiThreadExecutor;

namespace {

// Return `n` random numbers from a small domain (so that there are many
// duplicates).
std::vector<uint64_t> randomNumbers(size_t n, unsigned seed) {
  std::mt19937_64 engine{seed};
  std::uniform_int_distribution<uint64_t> value{0, 1000};
  std::vector<uint64_t> result(n);
  for (auto& x : result) {
    x = value(engine);
  }
  return result;
}

// An allocator without a memory limit.
template <typename T>
qlm::Allocator<T> unlimited() {
  return qlever::makeUnlimitedAllocator<T>();
}

// Sort the `input` with `sampleSortInParallel` on the `executor` with
// `numThreads`, and check that the result is the one of `ql::ranges::sort`. By
// default, the `minNumRowsPerChunk` is `1`, so that also small inputs are
// sorted in parallel.
template <typename T, typename Less = std::less<>>
void testSort(std::vector<T> input, const ql::any_io_executor& executor,
              size_t numThreads, Less less = {},
              size_t minNumRowsPerChunk = 1) {
  auto expected = input;
  ql::ranges::sort(expected, less);
  std::vector<T> scratch(input.size());
  std::vector<BucketIndex> buckets(input.size());
  sampleSortInParallel(ql::span<T>{input}, ql::span<T>{scratch},
                       ql::span<BucketIndex>{buckets}, less, executor,
                       numThreads, unlimited<T>(), ad_utility::noop,
                       minNumRowsPerChunk);
  EXPECT_EQ(input, expected);
}

// A trivially copyable type other than an integer (unlike `std::pair`, which
// is not trivially copyable).
struct KeyAndPayload {
  uint64_t key_;
  uint64_t payload_;
  bool operator==(const KeyAndPayload& other) const {
    return key_ == other.key_ && payload_ == other.payload_;
  }
};
static_assert(std::is_trivially_copyable_v<KeyAndPayload>);

// Compare `KeyAndPayload`s descending by their key, then by their payload.
struct GreaterKeyAndPayload {
  bool operator()(const KeyAndPayload& a, const KeyAndPayload& b) const {
    return std::tie(a.key_, a.payload_) > std::tie(b.key_, b.payload_);
  }
};
}  // namespace

// Test that the sort is correct for inputs of 0 to 100,000 elements on 1 to 100
// threads.
TEST(SampleSort, sortsCorrectly) {
  // With 100 threads, there are more buckets than fit into a byte.
  for (size_t numThreads : {1u, 2u, 8u, 100u}) {
    for (size_t n : {0u, 1u, 2u, 17u, 1000u, 100'000u}) {
      testSort(randomNumbers(n, static_cast<unsigned>(n + numThreads)),
               multiThreadExecutor(), numThreads);
    }
  }
}

// Test that the number of threads is bounded such that each chunk has at least
// `minNumRowsPerChunk` rows, and that it is at least one and at most
// `numThreads`.
TEST(SampleSort, numThreadsForNumRows) {
  constexpr size_t perThread = 100 * NUM_CHUNKS_PER_THREAD;
  EXPECT_EQ(numThreadsForNumRows(0, 8, 100), 1u);
  EXPECT_EQ(numThreadsForNumRows(2 * perThread - 1, 8, 100), 1u);
  EXPECT_EQ(numThreadsForNumRows(2 * perThread, 8, 100), 2u);
  EXPECT_EQ(numThreadsForNumRows(5 * perThread + 3, 8, 100), 5u);
  EXPECT_EQ(numThreadsForNumRows(100 * perThread, 8, 100), 8u);
  // A `minNumRowsPerChunk` of zero is treated as one.
  EXPECT_EQ(numThreadsForNumRows(17, 100, 0), 17 / NUM_CHUNKS_PER_THREAD);
  EXPECT_EQ(numThreadsForNumRows(1'000'000, 100, 0), 100u);
}

// Test that inputs with too few rows for two threads (with the default
// `minNumRowsPerChunk`) are sorted serially, which calls the cancellation check
// only once, and that larger inputs are sorted in parallel, with one check per
// bucket.
TEST(SampleSort, smallInputsAreSortedSerially) {
  constexpr size_t minRowsForTwoThreads =
      2 * DEFAULT_MIN_NUM_ROWS_PER_CHUNK * NUM_CHUNKS_PER_THREAD;
  auto numChecksForSort = [](size_t numRows) {
    auto numbers = randomNumbers(numRows, 7);
    std::vector<uint64_t> scratch(numRows);
    std::vector<BucketIndex> buckets(numRows);
    // The parallel sort calls the check concurrently from several threads.
    std::atomic<size_t> numChecks = 0;
    sampleSortInParallel(
        ql::span<uint64_t>{numbers}, ql::span<uint64_t>{scratch},
        ql::span<BucketIndex>{buckets}, std::less<>{}, multiThreadExecutor(),
        32, unlimited<uint64_t>(), [&numChecks]() { ++numChecks; });
    EXPECT_TRUE(ql::ranges::is_sorted(numbers));
    return numChecks.load();
  };
  EXPECT_EQ(numChecksForSort(2), 1u);
  EXPECT_EQ(numChecksForSort(1000), 1u);
  EXPECT_EQ(numChecksForSort(minRowsForTwoThreads - 1), 1u);
  EXPECT_EQ(numChecksForSort(minRowsForTwoThreads), 2 * NUM_BUCKETS_PER_THREAD);

  // The default `minNumRowsPerChunk` also sorts correctly.
  for (size_t n : {17u, 1000u, 100'000u}) {
    testSort(randomNumbers(n, static_cast<unsigned>(n)), multiThreadExecutor(),
             8, std::less<>{}, DEFAULT_MIN_NUM_ROWS_PER_CHUNK);
  }
}

// Test the sort of inputs whose elements are all equal, already sorted, or
// reversed.
TEST(SampleSort, specialInputs) {
  // All equal, so all rows end up in a single bucket.
  testSort(std::vector<uint64_t>(50'000, 42), multiThreadExecutor(), 4);
  // Already sorted and reversed.
  auto numbers = randomNumbers(50'000, 1);
  ql::ranges::sort(numbers);
  testSort(numbers, multiThreadExecutor(), 4);
  ql::ranges::reverse(numbers);
  testSort(numbers, multiThreadExecutor(), 4);
}

// Test that the sort works for other types and comparators.
TEST(SampleSort, customTypeAndComparator) {
  auto numbers = randomNumbers(30'000, 2);
  std::vector<KeyAndPayload> rows;
  for (size_t i = 0; i < numbers.size(); ++i) {
    rows.push_back({numbers[i], i % 7});
  }
  testSort(rows, multiThreadExecutor(), 4, GreaterKeyAndPayload{});
}

// Test that the sort is correct (and terminates) when it is called from a
// thread of its own executor. This uses a pool of its own with a single
// thread, which is busy with the outer task, so that no other thread of the
// executor is available to the sort.
TEST(SampleSort, onAThreadOfTheExecutor) {
  boost::asio::thread_pool pool{1};
  auto future = boost::asio::post(
      pool.get_executor(), boost::asio::use_future([&pool]() {
        testSort(randomNumbers(50'000, 3), pool.get_executor(), 2);
      }));
  future.get();
  pool.join();
}

// Test that the sort throws if the `scratch` or the `buckets` are smaller than
// the `rows`, or if `numThreads` is zero.
TEST(SampleSort, contractChecks) {
  std::vector<uint64_t> rows(10);
  std::vector<uint64_t> scratch(10);
  std::vector<BucketIndex> buckets(10);
  std::vector<uint64_t> tooSmall(9);
  std::vector<BucketIndex> tooFewBuckets(9);
  auto sort = [&](auto& scratchVec, auto& bucketVec, size_t numThreads) {
    sampleSortInParallel(
        ql::span<uint64_t>{rows}, ql::span<uint64_t>{scratchVec},
        ql::span<BucketIndex>{bucketVec}, std::less<>{}, multiThreadExecutor(),
        numThreads, unlimited<uint64_t>());
  };
  EXPECT_THROW(sort(tooSmall, buckets, 2), ad_utility::Exception);
  EXPECT_THROW(sort(scratch, tooFewBuckets, 2), ad_utility::Exception);
  EXPECT_THROW(sort(scratch, buckets, 0), ad_utility::Exception);
  EXPECT_NO_THROW(sort(scratch, buckets, 2));
}

// Test that the sort allocates its memory (other than the `scratch` and the
// `buckets`) with the given allocator, so that it respects its memory limit.
TEST(SampleSort, allocatorWithLimit) {
  using namespace ad_utility::memory_literals;
  auto numbers = randomNumbers(10'000, 5);
  std::vector<uint64_t> scratch(numbers.size());
  std::vector<BucketIndex> buckets(numbers.size());
  auto sort = [&](const qlm::Allocator<uint64_t>& allocator) {
    sampleSortInParallel(ql::span<uint64_t>{numbers},
                         ql::span<uint64_t>{scratch},
                         ql::span<BucketIndex>{buckets}, std::less<>{},
                         multiThreadExecutor(), 4, allocator);
  };
  EXPECT_THROW(sort(qlever::makeAllocatorWithLimit<uint64_t>(100_B)),
               ad_utility::detail::AllocationExceedsLimitException);
  sort(qlever::makeAllocatorWithLimit<uint64_t>(1_MB));
  EXPECT_TRUE(ql::ranges::is_sorted(numbers));
}

// Test that the sort calls the cancellation check once before the sort of each
// bucket, and that an exception from the check cancels the sort and is
// rethrown.
TEST(SampleSort, cancellation) {
  auto numbers = randomNumbers(100'000, 6);
  std::vector<uint64_t> scratch(numbers.size());
  std::vector<BucketIndex> buckets(numbers.size());
  // There are `NUM_BUCKETS_PER_THREAD` buckets per thread.
  constexpr size_t numThreads = 4;
  constexpr size_t numBuckets = numThreads * NUM_BUCKETS_PER_THREAD;
  std::atomic<size_t> numChecks = 0;
  auto sort = [&](auto checkCancellation) {
    auto input = numbers;
    numChecks = 0;
    sampleSortInParallel(ql::span<uint64_t>{input}, ql::span<uint64_t>{scratch},
                         ql::span<BucketIndex>{buckets}, std::less<>{},
                         multiThreadExecutor(), numThreads,
                         unlimited<uint64_t>(), checkCancellation);
    return input;
  };

  // A check that never throws is called once per bucket.
  auto sorted = sort([&numChecks]() { ++numChecks; });
  EXPECT_TRUE(ql::ranges::is_sorted(sorted));
  EXPECT_EQ(numChecks, numBuckets);

  // A check that throws from its third call on (like a cancelled
  // `CancellationHandle`): the remaining buckets are skipped. Each of the (at
  // most `numThreads + 1`) threads makes at most one more call after the first
  // throw.
  auto throwAtThirdCall = [&numChecks]() {
    if (++numChecks >= 3) {
      throw ad_utility::CancellationException{
          ad_utility::CancellationState::MANUAL};
    }
  };
  EXPECT_THROW(sort(throwAtThirdCall), ad_utility::CancellationException);
  EXPECT_LE(numChecks, 3 + numThreads);
}

// Test that the splitters are sorted, are elements of the rows, and that there
// is one fewer splitter than buckets.
TEST(SampleSort, chooseSplitters) {
  auto numbers = randomNumbers(10'000, 4);
  for (size_t numBuckets : {1u, 2u, 17u, 256u, 1000u}) {
    auto splitters =
        chooseSplitters(ql::span<const uint64_t>{numbers}, numBuckets,
                        std::less<>{}, unlimited<uint64_t>());
    EXPECT_EQ(splitters.size(), numBuckets - 1);
    EXPECT_TRUE(ql::ranges::is_sorted(splitters));
    for (uint64_t splitter : splitters) {
      EXPECT_NE(ql::ranges::find(numbers, splitter), numbers.end());
    }
  }
}

// Test that a row goes to the bucket after all splitters that are not greater
// than it.
TEST(SampleSort, bucketOf) {
  std::vector<uint64_t> splitters{10, 20, 20, 30};
  auto bucket = [&splitters](uint64_t row) {
    return bucketOf(splitters, row, std::less<>{});
  };
  EXPECT_EQ(bucket(0), 0);
  EXPECT_EQ(bucket(10), 1);
  EXPECT_EQ(bucket(15), 1);
  EXPECT_EQ(bucket(20), 3);
  EXPECT_EQ(bucket(29), 3);
  EXPECT_EQ(bucket(30), 4);
  EXPECT_EQ(bucket(1000), 4);

  // The largest bucket index that fits into a `BucketIndex`.
  std::vector<uint64_t> manySplitters(MAX_NUM_BUCKETS - 1);
  std::iota(manySplitters.begin(), manySplitters.end(), uint64_t{0});
  EXPECT_EQ(bucketOf(manySplitters, uint64_t{1'000'000}, std::less<>{}),
            MAX_NUM_BUCKETS - 1);
}

// Test the layout of the buckets: bucket by bucket, and within a bucket chunk
// by chunk.
TEST(SampleSort, computeBucketLayout) {
  using ::testing::ElementsAre;
  // Two chunks, three buckets.
  PerChunkAndBucket histograms{2, 3, unlimited<size_t>()};
  EXPECT_EQ(histograms.numChunks(), 2u);
  EXPECT_EQ(histograms.numBuckets(), 3u);
  std::vector<std::vector<size_t>> counts{{1, 0, 2}, {3, 4, 5}};
  for (size_t c = 0; c < 2; ++c) {
    for (size_t b = 0; b < 3; ++b) {
      histograms.at(c, b) = counts[c][b];
    }
  }
  auto layout = computeBucketLayout(histograms);
  EXPECT_THAT(layout.bucketBegin_, ElementsAre(0, 4, 8, 15));
  EXPECT_EQ(layout.numBuckets(), 3u);
  EXPECT_EQ(layout.numRows(), 15u);
  EXPECT_EQ(layout.bucketSize(2), 7u);
  const auto& offsets = layout.chunkWriteOffsets_;
  EXPECT_THAT(
      (std::vector{offsets.at(0, 0), offsets.at(0, 1), offsets.at(0, 2)}),
      ElementsAre(0, 4, 8));
  EXPECT_THAT(
      (std::vector{offsets.at(1, 0), offsets.at(1, 1), offsets.at(1, 2)}),
      ElementsAre(1, 4, 10));

  // `getBucket` returns the part of the scratch that belongs to a bucket.
  std::vector<int> scratch(15);
  std::iota(scratch.begin(), scratch.end(), 0);
  auto bucket = layout.getBucket(ql::span<int>{scratch}, 1);
  EXPECT_THAT(bucket, ElementsAre(4, 5, 6, 7));
}
