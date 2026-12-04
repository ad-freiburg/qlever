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

#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <mutex>
#include <range/v3/range/conversion.hpp>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "engine/idTable/rowMajorSampleSort/Parallelism.h"
#include "util/Exception.h"

using ad_utility::rowMajorSampleSort::forEachChunkOnExecutor;
using ad_utility::rowMajorSampleSort::forRowRanges;
using ad_utility::rowMajorSampleSort::MIN_ROWS_PER_TASK;
using ad_utility::rowMajorSampleSort::Parallelism;
using ad_utility::rowMajorSampleSort::splitIntoChunks;

namespace {
// Return the ranges for which `forRowRanges` with the given arguments calls
// its function, sorted by their beginning.
std::vector<std::pair<size_t, size_t>> rangesOfForRowRanges(
    size_t numRows, const Parallelism& parallelism) {
  std::mutex mutex;
  std::vector<std::pair<size_t, size_t>> ranges;
  forRowRanges(numRows, parallelism, [&](size_t begin, size_t end) {
    std::lock_guard lock{mutex};
    ranges.emplace_back(begin, end);
  });
  ql::ranges::sort(ranges);
  return ranges;
}

// Check that the `ranges` are non-empty and cover `[0, numRows)` without gaps
// or overlaps.
void expectCover(const std::vector<std::pair<size_t, size_t>>& ranges,
                 size_t numRows) {
  size_t expectedBegin = 0;
  for (auto [begin, end] : ranges) {
    EXPECT_EQ(begin, expectedBegin);
    EXPECT_LT(begin, end);
    expectedBegin = end;
  }
  EXPECT_EQ(expectedBegin, numRows);
}
}  // namespace

// _____________________________________________________________________________
TEST(Parallelism, isParallel) {
  EXPECT_FALSE(Parallelism{}.isParallel());
  boost::asio::thread_pool pool{4};
  EXPECT_TRUE((Parallelism{pool.get_executor(), 4}.isParallel()));
  // A single thread is never parallel.
  EXPECT_FALSE((Parallelism{pool.get_executor(), 1}.isParallel()));
  // For an executor that is not the one of a `thread_pool`, it cannot be
  // determined whether the calling thread runs it, so the sort is serial.
  boost::asio::io_context ioContext;
  EXPECT_FALSE((Parallelism{ioContext.get_executor(), 4}.isParallel()));
  // On a thread of the pool itself, the sort is serial.
  auto isParallelInPool = boost::asio::post(
      pool.get_executor(), boost::asio::use_future([&pool]() {
        return Parallelism{pool.get_executor(), 4}.isParallel();
      }));
  EXPECT_FALSE(isParallelInPool.get());
  pool.join();
}

// _____________________________________________________________________________
TEST(Parallelism, forRowRangesSerial) {
  using ::testing::ElementsAre;
  using ::testing::IsEmpty;
  using ::testing::Pair;
  Parallelism serial;
  EXPECT_THAT(rangesOfForRowRanges(0, serial), IsEmpty());
  EXPECT_THAT(rangesOfForRowRanges(17, serial), ElementsAre(Pair(0, 17)));
  constexpr size_t large = 10 * MIN_ROWS_PER_TASK;
  EXPECT_THAT(rangesOfForRowRanges(large, serial), ElementsAre(Pair(0, large)));

  // A parallel `forRowRanges` with few rows is also serial.
  boost::asio::thread_pool pool{4};
  Parallelism parallel{pool.get_executor(), 4};
  EXPECT_THAT(rangesOfForRowRanges(2 * MIN_ROWS_PER_TASK - 1, parallel),
              ElementsAre(Pair(0, 2 * MIN_ROWS_PER_TASK - 1)));
  pool.join();
}

// _____________________________________________________________________________
TEST(Parallelism, forRowRangesParallel) {
  boost::asio::thread_pool pool{4};
  Parallelism parallel{pool.get_executor(), 4};
  for (size_t numRows : {2 * MIN_ROWS_PER_TASK, 10 * MIN_ROWS_PER_TASK + 7,
                         100 * MIN_ROWS_PER_TASK + 3}) {
    auto ranges = rangesOfForRowRanges(numRows, parallel);
    EXPECT_GT(ranges.size(), 1u);
    // At most four tasks per thread.
    EXPECT_LE(ranges.size(), 16u);
    expectCover(ranges, numRows);
  }
  pool.join();
}

// _____________________________________________________________________________
TEST(Parallelism, splitIntoChunks) {
  using ::testing::ElementsAre;
  using ::testing::IsEmpty;
  using ::testing::Pair;
  auto chunks = [](size_t numRows, size_t maxNumChunks) {
    return splitIntoChunks(numRows, maxNumChunks) |
           ::ranges::to<std::vector<std::pair<size_t, size_t>>>();
  };
  EXPECT_THAT(chunks(0, 4), IsEmpty());
  EXPECT_THAT(chunks(3, 4), ElementsAre(Pair(0, 1), Pair(1, 2), Pair(2, 3)));
  EXPECT_THAT(chunks(10, 4),
              ElementsAre(Pair(0, 3), Pair(3, 6), Pair(6, 9), Pair(9, 10)));
  // Rounding up the chunk size can yield fewer chunks than allowed.
  EXPECT_THAT(chunks(9, 4), ElementsAre(Pair(0, 3), Pair(3, 6), Pair(6, 9)));
  EXPECT_THAT(chunks(7, 1), ElementsAre(Pair(0, 7)));
  for (size_t numRows : {1u, 17u, 1000u, 12345u}) {
    for (size_t maxNumChunks : {1u, 2u, 7u, 32u}) {
      auto result = chunks(numRows, maxNumChunks);
      EXPECT_LE(result.size(), maxNumChunks);
      expectCover(result, numRows);
    }
  }
  EXPECT_THROW(splitIntoChunks(10, 0), ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Parallelism, forEachChunkOnExecutor) {
  boost::asio::thread_pool pool{4};
  auto chunks = splitIntoChunks(1000, 16);
  std::vector<std::pair<size_t, size_t>> calls(::ranges::size(chunks));
  forEachChunkOnExecutor(pool.get_executor(), 4, chunks,
                         [&calls](size_t chunkIdx, size_t begin, size_t end) {
                           calls[chunkIdx] = {begin, end};
                         });
  using Chunks = std::vector<std::pair<size_t, size_t>>;
  EXPECT_EQ(calls, chunks | ::ranges::to<Chunks>());
  pool.join();
}
