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
#include <random>
#include <range/v3/range/conversion.hpp>
#include <range/v3/view/iota.hpp>
#include <string>
#include <vector>

#include "../../../util/IndexTestHelpers.h"
#include "../../../util/LocalVocabEntryTestHelpers.h"
#include "./RowMajorSampleSortTestHelpers.h"
#include "absl/strings/str_cat.h"
#include "backports/algorithm.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/rowMajorSampleSort/RowMajorSampleSort.h"
#include "global/Id.h"
#include "util/Exception.h"

using namespace ad_utility::rowMajorSampleSort;
using rowMajorSampleSortTestHelpers::randomId;
using rowMajorSampleSortTestHelpers::randomTable;

namespace {

// The expected result: a stable sort by the `keyColumns`, each compared by the
// `compareId`. The indices of the rows are sorted (which is much faster than
// sorting the rows of the `table` in place), and then the rows are copied.
template <size_t NumKeys, typename CompareId>
IdTable expectedResult(const IdTable& table,
                       const std::array<size_t, NumKeys>& keyColumns,
                       const CompareId& compareId) {
  auto less = [&table, &keyColumns, &compareId](size_t a, size_t b) {
    for (size_t k : keyColumns) {
      auto order = compareId(table(a, k), table(b, k));
      if (order != 0) {
        return order < 0;
      }
    }
    return false;
  };
  auto indices = ::ranges::views::iota(size_t{0}, table.numRows()) |
                 ::ranges::to<std::vector>();
  ql::ranges::stable_sort(indices, less);
  IdTable result{table.numColumns(), table.getAllocator()};
  result.resize(table.numRows());
  for (size_t c = 0; c < table.numColumns(); ++c) {
    auto source = table.getColumn(c);
    auto target = result.getColumn(c);
    for (size_t i = 0; i < indices.size(); ++i) {
      target[i] = source[indices[i]];
    }
  }
  return result;
}

// Return the bits of all the `Id`s of the `table`, column by column. Two tables
// with equal bits are identical, also if they contain `Id`s of a local
// vocabulary that are equal (by `operator==`), but not identical.
std::vector<Id::T> bitsOf(const IdTable& table) {
  std::vector<Id::T> result;
  for (const auto& column : table.getColumns()) {
    for (Id id : column) {
      result.push_back(id.getBits());
    }
  }
  return result;
}

// Sort the `input` with the given `keyColumns`, `compareId`, and
// `parallelism`, both as a dynamic and (if `NumStaticCols != 0`) as a static
// table, and check that the result is identical to the expected result.
template <size_t NumKeys, size_t NumStaticCols = 0, typename CompareId>
void testSort(const IdTable& input,
              const std::array<size_t, NumKeys>& keyColumns,
              const CompareId& compareId, const Parallelism& parallelism) {
  auto expected = bitsOf(expectedResult(input, keyColumns, compareId));
  {
    IdTable table = input.clone();
    sortIdTable(table, keyColumns, compareId, parallelism);
    EXPECT_EQ(bitsOf(table), expected);
  }
  if constexpr (NumStaticCols != 0) {
    auto table = input.clone().toStatic<NumStaticCols>();
    sortIdTable(table, keyColumns, compareId, parallelism);
    EXPECT_EQ(bitsOf(std::move(table).toDynamic()), expected);
  }
}

// Like `testSort` above, for a table of random `Id`s (see `randomTable`).
template <size_t NumKeys, size_t NumStaticCols = 0, typename CompareId>
void testSort(size_t numRows, size_t numColumns,
              const std::array<size_t, NumKeys>& keyColumns,
              const CompareId& compareId, const Parallelism& parallelism,
              unsigned seed) {
  testSort<NumKeys, NumStaticCols>(randomTable(numRows, numColumns, seed),
                                   keyColumns, compareId, parallelism);
}

// Run the `test(compareId, parallelism)` with both `CompareIds` and
// `CompareIdsByBits`, each in parallel on a thread pool and, unless
// `onlyParallel` is `true`, serially.
template <typename Test>
void forAllComparisonsAndParallelisms(const Test& test,
                                      bool onlyParallel = false) {
  boost::asio::thread_pool pool{8};
  auto forAllParallelisms = [&test, &pool,
                             onlyParallel](const auto& compareId) {
    test(compareId, Parallelism{pool.get_executor(), 8});
    if (!onlyParallel) {
      test(compareId, Parallelism{});
      // A parallelism of one is serial, whatever the executor.
      test(compareId, Parallelism{pool.get_executor(), 1});
    }
  };
  forAllParallelisms(CompareIds{});
  forAllParallelisms(CompareIdsByBits{});
  pool.join();
}

// Return a random `Id` that is either a `randomId` or an `Id` of a local
// vocabulary. The words of the local vocabularies are from a small domain, and
// each word is in two different local vocabularies, so that there are `Id`s
// that are equal, but not identical.
Id randomIdWithLocalVocab(std::mt19937_64& engine) {
  static auto getIdA = ad_utility::testing::makeGetLocalVocabId();
  static auto getIdB = ad_utility::testing::makeGetLocalVocabId();
  std::uniform_int_distribution<int> kind{0, 2};
  std::uniform_int_distribution<int> word{0, 20};
  auto entry = [&engine, &word]() {
    return ad_utility::testing::iriLocalVocabEntry(
        absl::StrCat("<word", word(engine), ">"),
        ad_utility::testing::getQec()->getLocalVocabContext());
  };
  switch (kind(engine)) {
    case 0:
      return getIdA(entry());
    case 1:
      return getIdB(entry());
    default:
      return randomId(engine);
  }
}
}  // namespace

// _____________________________________________________________________________
TEST(RowMajorSampleSort, keysAreAllColumns) {
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<4, 4>(1000, 4, {2, 0, 1, 3}, compareId, parallelism, 1);
        testSort<1, 1>(1000, 1, {0}, compareId, parallelism, 2);
        testSort<2, 2>(777, 2, {1, 0}, compareId, parallelism, 3);
      });
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, keysAreSomeColumns) {
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        // Payload columns that are not keys.
        testSort<4, 6>(1000, 6, {1, 0, 2, 3}, compareId, parallelism, 4);
        testSort<1, 3>(1000, 3, {2}, compareId, parallelism, 5);
        // A duplicate key column.
        testSort<3, 3>(1000, 3, {0, 0, 1}, compareId, parallelism, 6);
        // All columns are keys, but one of them twice.
        testSort<3, 2>(1000, 2, {1, 0, 1}, compareId, parallelism, 7);
      });
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, smallTables) {
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<2, 3>(0, 3, {0, 1}, compareId, parallelism, 8);
        testSort<2, 3>(1, 3, {0, 1}, compareId, parallelism, 9);
        testSort<2, 2>(2, 2, {1, 0}, compareId, parallelism, 10);
      });
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, largeTables) {
  // Large enough for the parallel sort to use `blockIndirectSort` and for the
  // parallel gathering of the keys.
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<4, 4>(300'000, 4, {0, 1, 2, 3}, compareId, parallelism, 11);
        testSort<3, 5>(200'000, 5, {4, 2, 0}, compareId, parallelism, 12);
      });
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, veryLargeTables) {
  // Large enough for the parallel sample sort, see `MIN_ROWS_FOR_SAMPLE_SORT`.
  // The serial sort does not depend on the size, see `largeTables` above.
  constexpr size_t numRows = MIN_ROWS_FOR_SAMPLE_SORT + 12345;
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<4, 4>(numRows, 4, {3, 1, 2, 0}, compareId, parallelism, 14);
        testSort<2, 5>(numRows, 5, {4, 0}, compareId, parallelism, 15);
      },
      true);
}

// Test the default comparison (the `operator<` of `Id`) with `Id`s of local
// vocabularies, some of which are equal, but not identical. The sort must
// still be stable, also if the keys are all the columns.
TEST(RowMajorSampleSort, localVocab) {
  boost::asio::thread_pool pool{8};
  for (const Parallelism& parallelism :
       {Parallelism{}, Parallelism{pool.get_executor(), 8}}) {
    for (size_t numRows : {1000u, 200'000u}) {
      auto input = randomTable(numRows, 3, 20, &randomIdWithLocalVocab);
      testSort<3, 3>(input, {2, 0, 1}, CompareIds{}, parallelism);
      testSort<1, 3>(input, {1}, CompareIds{}, parallelism);
      // The defaulted comparison is `CompareIds`.
      IdTable table = input.clone();
      sortIdTable(table, std::array<size_t, 1>{1}, {}, parallelism);
      EXPECT_EQ(bitsOf(table),
                bitsOf(expectedResult(input, std::array<size_t, 1>{1},
                                      CompareIds{})));
    }
  }
  pool.join();
}

// Test that the sorts work in the given `Buffers`, reuse them for the next
// sort, need exactly or at most `bytesPerRow`, and that `release` frees them.
TEST(RowMajorSampleSort, explicitBuffers) {
  // Large enough for the parallel sample sort, which uses all three buffers.
  constexpr size_t numRows = MIN_ROWS_FOR_SAMPLE_SORT + 12345;
  constexpr std::array<size_t, 4> keyColumns{3, 1, 2, 0};
  boost::asio::thread_pool pool{8};
  Parallelism parallelism{pool.get_executor(), 8};
  Buffers buffers;
  EXPECT_EQ(buffers.numBytes(), 0u);

  // The sample sort uses all the buffers. With `CompareIdsByBits`, the keys
  // are the complete rows, with `CompareIds` they also need the row index.
  auto testBytes = [&](const auto& compareId, size_t expectedBytesPerRow) {
    for (unsigned seed : {16u, 17u}) {
      auto input = randomTable(numRows, 4, seed);
      auto expected = expectedResult(input, keyColumns, compareId);
      sortIdTable(input, keyColumns, compareId, parallelism, &buffers);
      EXPECT_EQ(input, expected);
      // The second sort of the same size does not allocate anything new.
      EXPECT_EQ(buffers.numBytes(), numRows * expectedBytesPerRow);
    }
    buffers.release();
    EXPECT_EQ(buffers.numBytes(), 0u);
  };
  testBytes(CompareIdsByBits{}, bytesPerRow<CompareIdsByBits>(4, keyColumns));
  testBytes(CompareIds{}, bytesPerRow(4, keyColumns));
  EXPECT_LT(bytesPerRow<CompareIdsByBits>(4, keyColumns),
            bytesPerRow(4, keyColumns));

  // A serial sort with a payload column uses the second buffer to permute the
  // payload, and needs less memory.
  constexpr std::array<size_t, 2> twoKeys{1, 0};
  auto input = randomTable(1000, 3, 18);
  auto expected = expectedResult(input, twoKeys, CompareIds{});
  sortIdTable(input, twoKeys, CompareIds{}, {}, &buffers);
  EXPECT_EQ(input, expected);
  EXPECT_GT(buffers.numBytes(), 0u);
  EXPECT_LE(buffers.numBytes(), 1000 * bytesPerRow(3, twoKeys));
  EXPECT_EQ(buffers.buckets_.numBytes(), 0u);
  pool.join();
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, bytesPerRow) {
  // All the columns are keys, compared by their bits: two key rows of the
  // keys, and a bucket index.
  EXPECT_EQ(bytesPerRow<CompareIdsByBits>(3, std::array<size_t, 3>{2, 0, 1}),
            2 * 3 * sizeof(Id) + 1);
  // Otherwise, the key rows also contain the index of the row.
  EXPECT_EQ(bytesPerRow(3, std::array<size_t, 3>{2, 0, 1}),
            2 * sizeof(KeyRow<3, true>) + 1);
  EXPECT_EQ(bytesPerRow<CompareIdsByBits>(4, std::array<size_t, 3>{2, 0, 1}),
            2 * sizeof(KeyRow<3, true>) + 1);
  EXPECT_EQ(bytesPerRow<CompareIdsByBits>(2, std::array<size_t, 2>{0, 0}),
            2 * sizeof(KeyRow<2, true>) + 1);
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, keysAreAllColumnsAndRowIndex) {
  EXPECT_TRUE(keysAreAllColumns(3, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_FALSE(keysAreAllColumns(4, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_FALSE(keysAreAllColumns(2, std::array<size_t, 2>{1, 1}));

  EXPECT_FALSE(
      keyRowsNeedRowIndex<CompareIdsByBits>(3, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_TRUE(
      keyRowsNeedRowIndex<CompareIdsByBits>(4, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_TRUE(
      keyRowsNeedRowIndex<CompareIds>(3, std::array<size_t, 3>{2, 0, 1}));
}

// _____________________________________________________________________________
TEST(RowMajorSampleSort, invalidKeyColumn) {
  IdTable table = randomTable(10, 2, 13);
  EXPECT_THROW(sortIdTable(table, std::array<size_t, 1>{2}),
               ad_utility::Exception);
}

namespace {
struct WithKeys {
  static constexpr std::array<size_t, 2> rowMajorKeyColumns{0, 1};
  using RowMajorCompareId = CompareIdsByBits;
};
struct WithoutCompareId {
  static constexpr std::array<size_t, 2> rowMajorKeyColumns{0, 1};
};
struct WithoutKeys {};
}  // namespace

// _____________________________________________________________________________
TEST(RowMajorSampleSort, hasRowMajorKeyColumns) {
  static_assert(hasRowMajorKeyColumns<WithKeys>);
  static_assert(!hasRowMajorKeyColumns<WithoutCompareId>);
  static_assert(!hasRowMajorKeyColumns<WithoutKeys>);
}

// A sort that runs on a thread of the executor of its `parallelism` falls back
// to the serial sort (see `Parallelism::isParallel`). It must still produce the
// correct result (and must not wait for the tasks of a parallel sort, which
// might never run, because all the threads of the pool might be busy with such
// sorts).
TEST(RowMajorSampleSort, sortOnAThreadOfTheExecutor) {
  boost::asio::thread_pool pool{2};
  std::vector<std::future<void>> futures;
  for (unsigned seed = 0; seed < 4; ++seed) {
    futures.push_back(boost::asio::post(
        pool.get_executor(), boost::asio::use_future([&pool, seed]() {
          Parallelism parallelism{pool.get_executor(), 2};
          testSort<2, 3>(200'000, 3, {2, 0}, CompareIds{}, parallelism,
                         100 + seed);
          testSort<3, 3>(50'000, 3, {2, 0, 1}, CompareIdsByBits{}, parallelism,
                         200 + seed);
        })));
  }
  for (auto& future : futures) {
    future.get();
  }
  pool.join();
}
