// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <array>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <future>
#include <vector>

#include "./BitwiseKeySortTestHelpers.h"
#include "backports/algorithm.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/bitwiseKeySort/BitwiseKeySort.h"
#include "global/Id.h"
#include "util/Exception.h"

using namespace ad_utility;
using bitwiseKeySortTestHelpers::randomTable;

namespace {

// The expected result: a stable sort by the bits of the `keyColumns`.
template <size_t NumKeys>
IdTable expectedResult(const IdTable& table,
                       const std::array<size_t, NumKeys>& keyColumns) {
  IdTable result = table.clone();
  auto keys = [&keyColumns](const auto& row) {
    std::array<Id::T, NumKeys> result;
    for (size_t k = 0; k < NumKeys; ++k) {
      result[k] = row[keyColumns[k]].getBits();
    }
    return result;
  };
  ql::ranges::stable_sort(result, [&keys](const auto& a, const auto& b) {
    return keys(a) < keys(b);
  });
  return result;
}

// Sort a random table with the given `keyColumns` and `parallelism`, both as
// a dynamic and (if `NumStaticCols != 0`) as a static table, and compare the
// results to the expected result.
template <size_t NumKeys, size_t NumStaticCols = 0>
void testSort(size_t numRows, size_t numColumns,
              const std::array<size_t, NumKeys>& keyColumns,
              const BitwiseKeySortParallelism& parallelism, unsigned seed) {
  auto input = randomTable(numRows, numColumns, seed);
  auto expected = expectedResult(input, keyColumns);
  {
    IdTable table = input.clone();
    sortByBitwiseKeys(table, keyColumns, parallelism);
    EXPECT_EQ(table, expected);
  }
  if constexpr (NumStaticCols != 0) {
    auto table = input.clone().toStatic<NumStaticCols>();
    sortByBitwiseKeys(table, keyColumns, parallelism);
    EXPECT_EQ(std::move(table).toDynamic(), expected);
  }
}

// Run the `test` serially and in parallel on a thread pool.
template <typename Test>
void seriallyAndInParallel(const Test& test) {
  test(BitwiseKeySortParallelism{});
  boost::asio::thread_pool pool{8};
  test(BitwiseKeySortParallelism{pool.get_executor(), 8});
  // A parallelism of one is serial, whatever the executor.
  test(BitwiseKeySortParallelism{pool.get_executor(), 1});
  pool.join();
}
}  // namespace

// _____________________________________________________________________________
TEST(BitwiseKeySort, keysAreAllColumns) {
  seriallyAndInParallel([](const auto& parallelism) {
    testSort<4, 4>(1000, 4, {2, 0, 1, 3}, parallelism, 1);
    testSort<1, 1>(1000, 1, {0}, parallelism, 2);
    testSort<2, 2>(777, 2, {1, 0}, parallelism, 3);
  });
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, keysAreSomeColumns) {
  seriallyAndInParallel([](const auto& parallelism) {
    // Payload columns that are not keys.
    testSort<4, 6>(1000, 6, {1, 0, 2, 3}, parallelism, 4);
    testSort<1, 3>(1000, 3, {2}, parallelism, 5);
    // A duplicate key column.
    testSort<3, 3>(1000, 3, {0, 0, 1}, parallelism, 6);
    // All columns are keys, but one of them twice.
    testSort<3, 2>(1000, 2, {1, 0, 1}, parallelism, 7);
  });
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, smallTables) {
  seriallyAndInParallel([](const auto& parallelism) {
    testSort<2, 3>(0, 3, {0, 1}, parallelism, 8);
    testSort<2, 3>(1, 3, {0, 1}, parallelism, 9);
    testSort<2, 2>(2, 2, {1, 0}, parallelism, 10);
  });
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, largeTables) {
  // Large enough for the parallel sort to use `blockIndirectSort` and for the
  // parallel gathering of the keys.
  seriallyAndInParallel([](const auto& parallelism) {
    testSort<4, 4>(300'000, 4, {0, 1, 2, 3}, parallelism, 11);
    testSort<3, 5>(200'000, 5, {4, 2, 0}, parallelism, 12);
  });
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, veryLargeTables) {
  // Large enough for the parallel sample sort, see `MIN_ROWS_FOR_SAMPLE_SORT`.
  constexpr size_t numRows = bitwiseKeySort::MIN_ROWS_FOR_SAMPLE_SORT + 12345;
  seriallyAndInParallel([](const auto& parallelism) {
    testSort<4, 4>(numRows, 4, {3, 1, 2, 0}, parallelism, 14);
    testSort<2, 5>(numRows, 5, {4, 0}, parallelism, 15);
  });
}

// Test that the sorts work in the given `BitwiseKeySortBuffers`, reuse them
// for the next sort, need exactly or at most `bitwiseKeySortBytesPerRow`, and
// that `release` frees them.
TEST(BitwiseKeySort, explicitBuffers) {
  // Large enough for the parallel sample sort, which uses all three buffers.
  constexpr size_t numRows = bitwiseKeySort::MIN_ROWS_FOR_SAMPLE_SORT + 12345;
  constexpr std::array<size_t, 4> keyColumns{3, 1, 2, 0};
  boost::asio::thread_pool pool{8};
  BitwiseKeySortParallelism parallelism{pool.get_executor(), 8};
  BitwiseKeySortBuffers buffers;
  EXPECT_EQ(buffers.numBytes(), 0u);

  // The keys are all the columns, and the sample sort uses all the buffers.
  const size_t expectedBytes =
      numRows * bitwiseKeySortBytesPerRow(4, keyColumns);
  for (unsigned seed : {16u, 17u}) {
    auto input = randomTable(numRows, 4, seed);
    auto expected = expectedResult(input, keyColumns);
    sortByBitwiseKeys(input, keyColumns, parallelism, &buffers);
    EXPECT_EQ(input, expected);
    // The second sort of the same size does not allocate anything new.
    EXPECT_EQ(buffers.numBytes(), expectedBytes);
  }
  buffers.release();
  EXPECT_EQ(buffers.numBytes(), 0u);

  // A serial sort with a payload column uses the second buffer to permute the
  // payload, and needs less memory.
  constexpr std::array<size_t, 2> twoKeys{1, 0};
  auto input = randomTable(1000, 3, 18);
  auto expected = expectedResult(input, twoKeys);
  sortByBitwiseKeys(input, twoKeys, {}, &buffers);
  EXPECT_EQ(input, expected);
  EXPECT_GT(buffers.numBytes(), 0u);
  EXPECT_LE(buffers.numBytes(), 1000 * bitwiseKeySortBytesPerRow(3, twoKeys));
  EXPECT_EQ(buffers.buckets_.numBytes(), 0u);
  pool.join();
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, bytesPerRow) {
  using namespace bitwiseKeySort;
  // All the columns are keys: two key rows of the keys, and a bucket index.
  EXPECT_EQ(bitwiseKeySortBytesPerRow(3, std::array<size_t, 3>{2, 0, 1}),
            2 * 3 * sizeof(Id::T) + 1);
  // Otherwise, the key rows also contain the index of the row.
  EXPECT_EQ(bitwiseKeySortBytesPerRow(4, std::array<size_t, 3>{2, 0, 1}),
            2 * sizeof(KeyRow<3, true>) + 1);
  EXPECT_EQ(bitwiseKeySortBytesPerRow(2, std::array<size_t, 2>{0, 0}),
            2 * sizeof(KeyRow<2, true>) + 1);
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, keysAreAllColumnsHelper) {
  EXPECT_TRUE(bitwiseKeysAreAllColumns(3, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_FALSE(bitwiseKeysAreAllColumns(4, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_FALSE(bitwiseKeysAreAllColumns(2, std::array<size_t, 2>{1, 1}));
}

// _____________________________________________________________________________
TEST(BitwiseKeySort, invalidKeyColumn) {
  IdTable table = randomTable(10, 2, 13);
  EXPECT_THROW(sortByBitwiseKeys(table, std::array<size_t, 1>{2}),
               ad_utility::Exception);
}

namespace {
struct WithKeys {
  static constexpr std::array<size_t, 2> bitwiseKeyColumns{0, 1};
};
struct WithoutKeys {};
}  // namespace

// _____________________________________________________________________________
TEST(BitwiseKeySort, hasBitwiseKeyColumns) {
  static_assert(hasBitwiseKeyColumns<WithKeys>);
  static_assert(!hasBitwiseKeyColumns<WithoutKeys>);
}

// A sort that runs on a thread of the executor of its `parallelism` falls back
// to the serial sort (see `BitwiseKeySortParallelism::isParallel`). It must
// still produce the correct result (and must not wait for the tasks of a
// parallel sort, which might never run, because all the threads of the pool
// might be busy with such sorts).
TEST(BitwiseKeySort, sortOnAThreadOfTheExecutor) {
  boost::asio::thread_pool pool{2};
  std::vector<std::future<void>> futures;
  for (unsigned seed = 0; seed < 4; ++seed) {
    futures.push_back(boost::asio::post(
        pool.get_executor(), boost::asio::use_future([&pool, seed]() {
          BitwiseKeySortParallelism parallelism{pool.get_executor(), 2};
          testSort<2, 3>(200'000, 3, {2, 0}, parallelism, 100 + seed);
          testSort<3, 3>(50'000, 3, {2, 0, 1}, parallelism, 200 + seed);
        })));
  }
  for (auto& future : futures) {
    future.get();
  }
  pool.join();
}
