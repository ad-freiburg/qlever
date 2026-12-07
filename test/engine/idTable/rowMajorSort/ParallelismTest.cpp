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
#include <boost/asio/use_future.hpp>
#include <utility>
#include <vector>

#include "../../../util/IndexTestHelpers.h"
#include "backports/algorithm.h"
#include "engine/idTable/rowMajorSort/Parallelism.h"
#include "util/Synchronized.h"

using ad_utility::rowMajorSort::forRowRanges;
using ad_utility::rowMajorSort::MIN_ROWS_PER_TASK;
using ad_utility::rowMajorSort::Parallelism;
using ad_utility::testing::multiThreadExecutor;

namespace {
// Return the ranges for which `forRowRanges` with the given arguments calls
// its function, sorted by their beginning.
std::vector<std::pair<size_t, size_t>> rangesOfForRowRanges(
    size_t numRows, const Parallelism& parallelism) {
  ad_utility::Synchronized<std::vector<std::pair<size_t, size_t>>> ranges;
  forRowRanges(numRows, parallelism, [&](size_t begin, size_t end) {
    ranges.wlock()->emplace_back(begin, end);
  });
  auto result = std::move(*ranges.wlock());
  ql::ranges::sort(result);
  return result;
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

// Test that `isParallel` requires more than one thread and the executor of a
// thread pool, and that it is `false` on a thread of that pool.
TEST(Parallelism, isParallel) {
  EXPECT_FALSE(Parallelism{}.isParallel());
  auto executor = multiThreadExecutor();
  EXPECT_TRUE((Parallelism{executor, 4}.isParallel()));
  // A single thread is never parallel.
  EXPECT_FALSE((Parallelism{executor, 1}.isParallel()));
  // For an executor that is not the one of a `thread_pool`, it cannot be
  // determined whether the calling thread runs it, so the sort is serial.
  boost::asio::io_context ioContext;
  EXPECT_FALSE((Parallelism{ioContext.get_executor(), 4}.isParallel()));
  // On a thread of the pool itself, the sort is serial.
  auto isParallelInPool =
      boost::asio::post(executor, boost::asio::use_future([&executor]() {
                          return Parallelism{executor, 4}.isParallel();
                        }));
  EXPECT_FALSE(isParallelInPool.get());
}

// Test that a serial `forRowRanges`, and a parallel one with few rows, calls
// its function once for all the rows (and not at all for zero rows).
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
  Parallelism parallel{multiThreadExecutor(), 4};
  EXPECT_THAT(rangesOfForRowRanges(2 * MIN_ROWS_PER_TASK - 1, parallel),
              ElementsAre(Pair(0, 2 * MIN_ROWS_PER_TASK - 1)));
}

// Test that a parallel `forRowRanges` splits the rows into several ranges that
// cover them exactly.
TEST(Parallelism, forRowRangesParallel) {
  Parallelism parallel{multiThreadExecutor(), 4};
  for (size_t numRows : {2 * MIN_ROWS_PER_TASK, 10 * MIN_ROWS_PER_TASK + 7,
                         100 * MIN_ROWS_PER_TASK + 3}) {
    auto ranges = rangesOfForRowRanges(numRows, parallel);
    EXPECT_GT(ranges.size(), 1u);
    // At most four tasks per thread.
    EXPECT_LE(ranges.size(), 16u);
    expectCover(ranges, numRows);
  }
}
