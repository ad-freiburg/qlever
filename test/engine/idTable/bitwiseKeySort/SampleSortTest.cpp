// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <algorithm>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <cstdint>
#include <functional>
#include <random>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "engine/idTable/bitwiseKeySort/SampleSort.h"
#include "util/Exception.h"

using ad_utility::bitwiseKeySort::sampleSortInParallel;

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

// Sort the `input` with `sampleSortInParallel` on the `executor` with
// `numThreads`, and check that the result is the one of `std::sort`.
template <typename T, typename Less = std::less<>>
void testSort(std::vector<T> input, const ql::any_io_executor& executor,
              size_t numThreads, Less less = {}) {
  auto expected = input;
  std::sort(expected.begin(), expected.end(), less);
  std::vector<T> scratch(input.size());
  std::vector<uint8_t> buckets(input.size());
  sampleSortInParallel(ql::span<T>{input}, ql::span<T>{scratch},
                       ql::span<uint8_t>{buckets}, less, executor, numThreads);
  EXPECT_EQ(input, expected);
}
}  // namespace

// _____________________________________________________________________________
TEST(SampleSort, sortsCorrectly) {
  boost::asio::thread_pool pool{8};
  for (size_t numThreads : {1u, 2u, 8u, 100u}) {
    for (size_t n : {0u, 1u, 2u, 17u, 1000u, 100'000u}) {
      testSort(randomNumbers(n, static_cast<unsigned>(n + numThreads)),
               pool.get_executor(), numThreads);
    }
  }
  pool.join();
}

// _____________________________________________________________________________
TEST(SampleSort, specialInputs) {
  boost::asio::thread_pool pool{4};
  // All equal, so all rows end up in a single bucket.
  testSort(std::vector<uint64_t>(50'000, 42), pool.get_executor(), 4);
  // Already sorted and reversed.
  auto numbers = randomNumbers(50'000, 1);
  ql::ranges::sort(numbers);
  testSort(numbers, pool.get_executor(), 4);
  ql::ranges::reverse(numbers);
  testSort(numbers, pool.get_executor(), 4);
  pool.join();
}

// Test that the sort works for other types and comparators.
TEST(SampleSort, customTypeAndComparator) {
  boost::asio::thread_pool pool{4};
  auto numbers = randomNumbers(30'000, 2);
  std::vector<std::pair<uint64_t, uint64_t>> pairs;
  for (size_t i = 0; i < numbers.size(); ++i) {
    pairs.emplace_back(numbers[i], i % 7);
  }
  testSort(pairs, pool.get_executor(), 4, std::greater<>{});
  pool.join();
}

// Test that the sort is correct (and terminates) when it is called from a
// thread of its own executor.
TEST(SampleSort, onAThreadOfTheExecutor) {
  boost::asio::thread_pool pool{2};
  auto future = boost::asio::post(
      pool.get_executor(), boost::asio::use_future([&pool]() {
        testSort(randomNumbers(50'000, 3), pool.get_executor(), 2);
      }));
  future.get();
  pool.join();
}

// _____________________________________________________________________________
TEST(SampleSort, contractChecks) {
  boost::asio::thread_pool pool{2};
  std::vector<uint64_t> rows(10);
  std::vector<uint64_t> scratch(10);
  std::vector<uint8_t> buckets(10);
  std::vector<uint64_t> tooSmall(9);
  std::vector<uint8_t> tooFewBuckets(9);
  auto sort = [&](auto& scratchVec, auto& bucketVec, size_t numThreads) {
    sampleSortInParallel(ql::span<uint64_t>{rows},
                         ql::span<uint64_t>{scratchVec},
                         ql::span<uint8_t>{bucketVec}, std::less<>{},
                         pool.get_executor(), numThreads);
  };
  EXPECT_THROW(sort(tooSmall, buckets, 2), ad_utility::Exception);
  EXPECT_THROW(sort(scratch, tooFewBuckets, 2), ad_utility::Exception);
  EXPECT_THROW(sort(scratch, buckets, 0), ad_utility::Exception);
  EXPECT_NO_THROW(sort(scratch, buckets, 2));
  pool.join();
}
