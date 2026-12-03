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
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "engine/idTable/bitwiseKeySort/Parallelism.h"

using ad_utility::BitwiseKeySortParallelism;
using ad_utility::bitwiseKeySort::forRowRanges;
using ad_utility::bitwiseKeySort::MIN_ROWS_PER_TASK;

namespace {
// Return the ranges for which `forRowRanges` with the given arguments calls
// its function, sorted by their beginning.
std::vector<std::pair<size_t, size_t>> rangesOfForRowRanges(
    size_t numRows, const BitwiseKeySortParallelism& parallelism) {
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
TEST(BitwiseKeySortParallelism, isParallel) {
  EXPECT_FALSE(BitwiseKeySortParallelism{}.isParallel());
  boost::asio::thread_pool pool{4};
  EXPECT_TRUE((BitwiseKeySortParallelism{pool.get_executor(), 4}.isParallel()));
  // A single thread is never parallel.
  EXPECT_FALSE(
      (BitwiseKeySortParallelism{pool.get_executor(), 1}.isParallel()));
  // For an executor that is not the one of a `thread_pool`, it cannot be
  // determined whether the calling thread runs it, so the sort is serial.
  boost::asio::io_context ioContext;
  EXPECT_FALSE(
      (BitwiseKeySortParallelism{ioContext.get_executor(), 4}.isParallel()));
  // On a thread of the pool itself, the sort is serial.
  auto isParallelInPool = boost::asio::post(
      pool.get_executor(), boost::asio::use_future([&pool]() {
        return BitwiseKeySortParallelism{pool.get_executor(), 4}.isParallel();
      }));
  EXPECT_FALSE(isParallelInPool.get());
  pool.join();
}

// _____________________________________________________________________________
TEST(BitwiseKeySortParallelism, forRowRangesSerial) {
  using ::testing::ElementsAre;
  using ::testing::IsEmpty;
  using ::testing::Pair;
  BitwiseKeySortParallelism serial;
  EXPECT_THAT(rangesOfForRowRanges(0, serial), IsEmpty());
  EXPECT_THAT(rangesOfForRowRanges(17, serial), ElementsAre(Pair(0, 17)));
  constexpr size_t large = 10 * MIN_ROWS_PER_TASK;
  EXPECT_THAT(rangesOfForRowRanges(large, serial), ElementsAre(Pair(0, large)));

  // A parallel `forRowRanges` with few rows is also serial.
  boost::asio::thread_pool pool{4};
  BitwiseKeySortParallelism parallel{pool.get_executor(), 4};
  EXPECT_THAT(rangesOfForRowRanges(2 * MIN_ROWS_PER_TASK - 1, parallel),
              ElementsAre(Pair(0, 2 * MIN_ROWS_PER_TASK - 1)));
  pool.join();
}

// _____________________________________________________________________________
TEST(BitwiseKeySortParallelism, forRowRangesParallel) {
  boost::asio::thread_pool pool{4};
  BitwiseKeySortParallelism parallel{pool.get_executor(), 4};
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
