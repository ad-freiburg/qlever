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
#include <array>
#include <atomic>
#include <boost/asio/thread_pool.hpp>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <random>
#include <thread>
#include <vector>

#include "util/CancellationHandle.h"
#include "util/ips4oOnExecutor/Ips4oSort.h"

using ad_utility::CancellationException;
using ad_utility::CancellationHandle;
using ad_utility::CancellationState;
using ad_utility::SharedCancellationHandle;
using ad_utility::ips4oOnExecutor::CancellableLess;
namespace ips4oOnExecutor = ad_utility::ips4oOnExecutor;

namespace {
// Return `n` random numbers from a domain of the given size.
std::vector<uint64_t> randomNumbers(size_t n, uint64_t domainSize,
                                    unsigned seed) {
  std::mt19937_64 engine{seed};
  std::uniform_int_distribution<uint64_t> value{0, domainSize - 1};
  std::vector<uint64_t> result(n);
  for (auto& x : result) {
    x = value(engine);
  }
  return result;
}

// Return whether `a` is a permutation of `b` (in O(n log n), unlike
// `std::is_permutation`).
template <typename T>
bool isPermutation(std::vector<T> a, std::vector<T> b) {
  std::sort(a.begin(), a.end());
  std::sort(b.begin(), b.end());
  return a == b;
}

// Sort the `input` with `ips4oOnExecutor::sort` and check that the result is
// the one of `std::sort`.
template <typename T, typename Less = std::less<>>
void testSort(std::vector<T> input, const qlever::Executor& executor,
              size_t numThreads, const SharedCancellationHandle& handle,
              Less less = {}) {
  auto expected = input;
  std::sort(expected.begin(), expected.end(), less);
  ips4oOnExecutor::sort(ql::span<T>{input}, less, executor, numThreads, handle);
  EXPECT_EQ(input, expected);
}
}  // namespace

// Test serial and parallel sorts of different sizes, with few and with many
// duplicates, with and without a cancellation handle.
TEST(Ips4oSort, sortsCorrectly) {
  boost::asio::thread_pool pool{8};
  auto handle = std::make_shared<CancellationHandle<>>();
  for (size_t numThreads : {1u, 2u, 8u}) {
    for (size_t n : {0u, 1u, 2u, 17u, 1000u, 100'000u, 2'000'000u}) {
      for (uint64_t domainSize : {uint64_t{3}, uint64_t{1} << 40}) {
        auto input = randomNumbers(n, domainSize, static_cast<unsigned>(n));
        testSort(input, pool.get_executor(), numThreads, nullptr);
        testSort(input, pool.get_executor(), numThreads, handle);
      }
    }
  }
  // Without an executor, the sort is serial.
  testSort(randomNumbers(500'000, 100, 3), {}, 8, nullptr);
  pool.join();
}

// Test a type that is larger than a word, with a custom comparator.
TEST(Ips4oSort, customTypeAndComparator) {
  boost::asio::thread_pool pool{4};
  using Row = std::array<uint64_t, 3>;
  auto numbers = randomNumbers(3 * 500'000, 50, 4);
  std::vector<Row> rows(500'000);
  for (size_t i = 0; i < rows.size(); ++i) {
    rows[i] = {numbers[3 * i], numbers[3 * i + 1], numbers[3 * i + 2]};
  }
  auto bySecondThenFirst = [](const Row& a, const Row& b) {
    return std::tie(a[1], a[0]) < std::tie(b[1], b[0]);
  };
  auto expected = rows;
  std::sort(expected.begin(), expected.end(), bySecondThenFirst);
  ips4oOnExecutor::sort(ql::span<Row>{rows}, bySecondThenFirst,
                        pool.get_executor(), 4);
  // The sort is not stable, so only the keys are compared.
  EXPECT_TRUE(std::is_sorted(rows.begin(), rows.end(), bySecondThenFirst));
  EXPECT_TRUE(isPermutation(rows, expected));
  pool.join();
}

// Test that `CancellableLess` compares like the wrapped comparator until the
// handle is cancelled, and returns `false` afterwards.
TEST(Ips4oSort, cancellableLess) {
  auto handle = std::make_shared<CancellationHandle<>>();
  std::atomic<bool> isCancelled = false;
  CancellableLess<std::less<>> less{{}, handle.get(), &isCancelled};
  for (uint32_t i = 0;
       i < 2 * ips4oOnExecutor::COMPARISONS_PER_CANCELLATION_CHECK; ++i) {
    EXPECT_TRUE(less(1, 2));
    EXPECT_FALSE(less(2, 1));
  }
  handle->cancel(CancellationState::MANUAL);
  // The cancellation is found by the next check.
  for (uint32_t i = 0; i < ips4oOnExecutor::COMPARISONS_PER_CANCELLATION_CHECK;
       ++i) {
    std::ignore = less(1, 2);
  }
  EXPECT_TRUE(isCancelled.load());
  EXPECT_FALSE(less(1, 2));
  EXPECT_FALSE(less(2, 1));
}

// Test that a sort with a cancelled handle throws, also if the handle is
// cancelled during the sort (which then stops early).
TEST(Ips4oSort, cancellation) {
  boost::asio::thread_pool pool{8};
  auto input = randomNumbers(4'000'000, uint64_t{1} << 40, 5);
  for (size_t numThreads : {1u, 8u}) {
    // Cancelled before the sort.
    auto handle = std::make_shared<CancellationHandle<>>();
    handle->cancel(CancellationState::MANUAL);
    auto copy = input;
    EXPECT_THROW(ips4oOnExecutor::sort(ql::span<uint64_t>{copy}, std::less<>{},
                                       pool.get_executor(), numThreads, handle),
                 CancellationException);
    EXPECT_TRUE(isPermutation(copy, input));

    // Cancelled during the sort, by a comparator that cancels the handle after
    // some comparisons.
    handle = std::make_shared<CancellationHandle<>>();
    std::atomic<size_t> numComparisons = 0;
    auto cancellingLess = [&handle, &numComparisons](uint64_t a, uint64_t b) {
      if (++numComparisons == 100'000) {
        handle->cancel(CancellationState::MANUAL);
      }
      return a < b;
    };
    copy = input;
    EXPECT_THROW(ips4oOnExecutor::sort(ql::span<uint64_t>{copy}, cancellingLess,
                                       pool.get_executor(), numThreads, handle),
                 CancellationException);
    // The sort stopped early: a complete sort needs far more comparisons.
    EXPECT_LT(numComparisons.load(), 10'000'000u);
  }
  pool.join();
}
