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
#include <type_traits>
#include <vector>

#include "../../../util/IndexTestHelpers.h"
#include "../../../util/LocalVocabEntryTestHelpers.h"
#include "./RowMajorSortTestHelpers.h"
#include "absl/strings/str_cat.h"
#include "backports/algorithm.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/rowMajorSort/RowMajorSort.h"
#include "global/Id.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"

using namespace ad_utility::rowMajorSort;
using ad_utility::sampleSort::BucketIndex;
using ad_utility::testing::multiThreadExecutor;
using rowMajorSortTestHelpers::randomId;
using rowMajorSortTestHelpers::randomTable;

namespace {

// The expected result: a stable sort by the `keyColumns`, each compared by the
// `compareId`. The indices of the rows are sorted (which is much faster than
// sorting the rows of the `table` in place), and then the rows are copied.
template <size_t NumKeys, typename CompareId>
IdTable expectedResult(const IdTable& table,
                       const std::array<size_t, NumKeys>& keyColumns,
                       const CompareId& compareId) {
  auto less = [&table, &keyColumns, &compareId](size_t a, size_t b) {
    auto lessId = [&compareId](Id x, Id y) { return compareId(x, y) < 0; };
    return ql::ranges::lexicographical_compare(
        keyColumns, keyColumns, lessId,
        [&table, a](size_t k) { return table(a, k); },
        [&table, b](size_t k) { return table(b, k); });
  };
  auto indices =
      ad_utility::integerRange(table.numRows()) | ::ranges::to<std::vector>();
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

// Return `true` if the `Id`s of the two tables have the same bits. Then the
// tables are identical, also if they contain `Id`s of a local vocabulary that
// are equal (by `operator==`), but not identical.
bool areIdentical(const IdTable& a, const IdTable& b) {
  auto sameBits = [](Id x, Id y) { return x.getBits() == y.getBits(); };
  return a.numColumns() == b.numColumns() &&
         ql::ranges::all_of(ad_utility::integerRange(a.numColumns()),
                            [&a, &b, &sameBits](size_t c) {
                              return ql::ranges::equal(
                                  a.getColumn(c), b.getColumn(c), sameBits);
                            });
}

// Sort the `input` with the given `keyColumns`, `compareId`, and
// `parallelism`, both as a dynamic and (if `NumStaticCols != 0`) as a static
// table, and check that the result is identical to the expected result of a
// stable sort. Also check that an `Unstable` sort of the dynamic table is
// sorted correctly: its rows are equal (by `operator==`) to the expected
// result, but rows that are equal, yet not identical, may be in another order.
template <size_t NumKeys, size_t NumStaticCols = 0, typename CompareId>
void testSort(const IdTable& input,
              const std::array<size_t, NumKeys>& keyColumns,
              const CompareId& compareId, const Parallelism& parallelism) {
  auto expectedTable = expectedResult(input, keyColumns, compareId);
  {
    IdTable table = input.clone();
    sortIdTable(table, keyColumns, compareId, Stability::Stable, parallelism);
    EXPECT_TRUE(areIdentical(table, expectedTable));
  }
  {
    IdTable table = input.clone();
    sortIdTable(table, keyColumns, compareId, Stability::Unstable, parallelism);
    EXPECT_EQ(table, expectedTable);
    // With `CompareIdsByBits`, rows that are equal are identical.
    if constexpr (std::is_same_v<CompareId, CompareIdsByBits>) {
      EXPECT_TRUE(areIdentical(table, expectedTable));
    }
  }
  if constexpr (NumStaticCols != 0) {
    auto table = input.clone().toStatic<NumStaticCols>();
    sortIdTable(table, keyColumns, compareId, Stability::Stable, parallelism);
    EXPECT_TRUE(areIdentical(std::move(table).toDynamic(), expectedTable));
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
  auto forAllParallelisms = [&test, onlyParallel](const auto& compareId) {
    test(compareId, Parallelism{multiThreadExecutor(), 4});
    if (!onlyParallel) {
      test(compareId, Parallelism{});
      // A parallelism of one is serial, whatever the executor.
      test(compareId, Parallelism{multiThreadExecutor(), 1});
    }
  };
  forAllParallelisms(CompareIds{});
  forAllParallelisms(CompareIdsByBits{});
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

// Test the sort of tables where all the columns are keys, in different orders
// of the keys.
TEST(RowMajorSort, keysAreAllColumns) {
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<4, 4>(1000, 4, {2, 0, 1, 3}, compareId, parallelism, 1);
        testSort<1, 1>(1000, 1, {0}, compareId, parallelism, 2);
        testSort<2, 2>(777, 2, {1, 0}, compareId, parallelism, 3);
      });
}

// Test the sort of tables with columns that are not keys, and with a key
// column that appears twice.
TEST(RowMajorSort, keysAreSomeColumns) {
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

// Test the sort of tables with zero, one, and two rows.
TEST(RowMajorSort, smallTables) {
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<2, 3>(0, 3, {0, 1}, compareId, parallelism, 8);
        testSort<2, 3>(1, 3, {0, 1}, compareId, parallelism, 9);
        testSort<2, 2>(2, 2, {1, 0}, compareId, parallelism, 10);
      });
}

// Test the sort of tables that are large enough for the parallel code paths.
TEST(RowMajorSort, largeTables) {
  // Large enough for the parallel sort to use `blockIndirectSort` and for the
  // parallel gathering of the keys.
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        testSort<4, 4>(300'000, 4, {0, 1, 2, 3}, compareId, parallelism, 11);
        testSort<3, 5>(200'000, 5, {4, 2, 0}, compareId, parallelism, 12);
      });
}

// Test the parallel sort of tables with more than a million rows.
TEST(RowMajorSort, veryLargeTables) {
  forAllComparisonsAndParallelisms(
      [](const auto& compareId, const auto& parallelism) {
        // Large enough for the parallel sample sort, see
        // `MIN_ROWS_FOR_SAMPLE_SORT`. The serial sort does not depend on the
        // size, see `largeTables` above.
        //
        // NOTE: The constant is defined inside the lambda, because GCC warns
        // that it is unused if it is defined outside of the (capture-less)
        // lambda.
        constexpr size_t numRows = MIN_ROWS_FOR_SAMPLE_SORT + 12345;
        testSort<4, 4>(numRows, 4, {3, 1, 2, 0}, compareId, parallelism, 14);
        testSort<2, 5>(numRows, 5, {4, 0}, compareId, parallelism, 15);
      },
      true);
}

// Test the default comparison (the `operator<` of `Id`) with `Id`s of local
// vocabularies, some of which are equal, but not identical. The sort must
// still be stable, also if the keys are all the columns.
TEST(RowMajorSort, localVocab) {
  for (const Parallelism& parallelism :
       {Parallelism{}, Parallelism{multiThreadExecutor(), 4}}) {
    for (size_t numRows : {1000u, 200'000u}) {
      auto input = randomTable(numRows, 3, 20, &randomIdWithLocalVocab);
      testSort<3, 3>(input, {2, 0, 1}, CompareIds{}, parallelism);
      testSort<1, 3>(input, {1}, CompareIds{}, parallelism);
      // The defaulted comparison is `CompareIds`.
      IdTable table = input.clone();
      sortIdTable(table, std::array<size_t, 1>{1}, {}, Stability::Stable,
                  parallelism);
      EXPECT_TRUE(areIdentical(
          table,
          expectedResult(input, std::array<size_t, 1>{1}, CompareIds{})));
    }
  }
}

// Test that the sorts work in the given `Buffers`, reuse them for the next
// sort, need exactly or at most `bytesPerRow`, and that `release` frees them.
TEST(RowMajorSort, explicitBuffers) {
  // Large enough for the parallel sample sort, which uses all three buffers.
  constexpr size_t numRows = MIN_ROWS_FOR_SAMPLE_SORT + 12345;
  constexpr std::array<size_t, 4> keyColumns{3, 1, 2, 0};
  Parallelism parallelism{multiThreadExecutor(), 4};
  Buffers buffers;
  EXPECT_EQ(buffers.numBytes(), 0u);

  // The sample sort uses all the buffers. For an `Unstable` sort, the key rows
  // are the complete rows, for a `Stable` sort they also need the row index.
  auto testBytes = [&](const auto& compareId, Stability stability) {
    const size_t expectedBytesPerRow = bytesPerRow(4, keyColumns, stability);
    for (unsigned seed : {16u, 17u}) {
      auto input = randomTable(numRows, 4, seed);
      auto expected = expectedResult(input, keyColumns, compareId);
      sortIdTable(input, keyColumns, compareId, stability, parallelism,
                  &buffers);
      EXPECT_EQ(input, expected);
      // The second sort of the same size does not allocate anything new.
      EXPECT_EQ(buffers.numBytes(), numRows * expectedBytesPerRow);
    }
    buffers.release();
    EXPECT_EQ(buffers.numBytes(), 0u);
  };
  testBytes(CompareIdsByBits{}, Stability::Unstable);
  testBytes(CompareIds{}, Stability::Stable);
  EXPECT_LT(bytesPerRow(4, keyColumns, Stability::Unstable),
            bytesPerRow(4, keyColumns, Stability::Stable));

  // A serial sort with a payload column uses the second buffer to permute the
  // payload, and needs less memory.
  constexpr std::array<size_t, 2> twoKeys{1, 0};
  auto input = randomTable(1000, 3, 18);
  auto expected = expectedResult(input, twoKeys, CompareIds{});
  sortIdTable(input, twoKeys, CompareIds{}, Stability::Stable, {}, &buffers);
  EXPECT_EQ(input, expected);
  EXPECT_GT(buffers.numBytes(), 0u);
  EXPECT_LE(buffers.numBytes(), 1000 * bytesPerRow(3, twoKeys));
  EXPECT_EQ(buffers.scratch_.numBytes(), 1000 * sizeof(Id));
  EXPECT_EQ(buffers.buckets_.numBytes(), 0u);
}

// Test that a sort with a cancellation handle sorts as usual unless the handle
// is cancelled. Then it throws, and the table is unchanged. This covers the
// serial sort, the parallel `blockIndirectSort`, and the parallel sample sort.
TEST(RowMajorSort, cancellation) {
  using ad_utility::CancellationException;
  using ad_utility::CancellationHandle;
  constexpr std::array<size_t, 2> keyColumns{1, 0};
  for (const Parallelism& parallelism :
       {Parallelism{}, Parallelism{multiThreadExecutor(), 4}}) {
    for (size_t numRows : {size_t{1000}, MIN_ROWS_FOR_SAMPLE_SORT + 12345}) {
      auto input = randomTable(numRows, 3, 19);
      auto handle = std::make_shared<CancellationHandle<>>();
      IdTable table = input.clone();
      sortIdTable(table, keyColumns, CompareIds{}, Stability::Stable,
                  parallelism, nullptr, handle);
      EXPECT_EQ(table, expectedResult(input, keyColumns, CompareIds{}));

      handle->cancel(ad_utility::CancellationState::MANUAL);
      table = input.clone();
      EXPECT_THROW(sortIdTable(table, keyColumns, CompareIds{},
                               Stability::Stable, parallelism, nullptr, handle),
                   CancellationException);
      EXPECT_EQ(table, input);
    }
  }
}

// Test that `bytesPerRow` counts the row index exactly when the sort needs it.
TEST(RowMajorSort, bytesPerRow) {
  // All the columns are keys, and the sort is `Unstable`: two key rows of only
  // the keys (see `KeyRow` for the C++17 build), and a bucket index.
  EXPECT_EQ(bytesPerRow(3, std::array<size_t, 3>{2, 0, 1}, Stability::Unstable),
            2 * sizeof(KeyRow<3, false>) + sizeof(BucketIndex));
  // A `Stable` sort (the default) also needs the index of the row.
  EXPECT_EQ(bytesPerRow(3, std::array<size_t, 3>{2, 0, 1}),
            2 * sizeof(KeyRow<3, true>) + sizeof(BucketIndex));
  // A column that is not a key needs the row index to be permuted, also for an
  // `Unstable` sort.
  EXPECT_EQ(bytesPerRow(4, std::array<size_t, 3>{2, 0, 1}, Stability::Unstable),
            2 * sizeof(KeyRow<3, true>) + sizeof(BucketIndex));
  EXPECT_EQ(bytesPerRow(2, std::array<size_t, 2>{0, 0}, Stability::Unstable),
            2 * sizeof(KeyRow<2, true>) + sizeof(BucketIndex));
  // A key column that appears twice does not add a column to permute.
  EXPECT_EQ(bytesPerRow(2, std::array<size_t, 3>{0, 1, 1}, Stability::Unstable),
            2 * sizeof(KeyRow<3, false>) + sizeof(BucketIndex));
}

// Test `keysAreAllColumns`, and that `callWithRowIndexOrNot` drops the row
// index only for an `Unstable` sort where all the columns are keys.
TEST(RowMajorSort, keysAreAllColumnsAndRowIndex) {
  EXPECT_TRUE(keysAreAllColumns(3, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_FALSE(keysAreAllColumns(4, std::array<size_t, 3>{2, 0, 1}));
  EXPECT_FALSE(keysAreAllColumns(2, std::array<size_t, 2>{1, 1}));
  EXPECT_FALSE(keysAreAllColumns(2, std::array<size_t, 2>{0, 0}));
  EXPECT_TRUE(keysAreAllColumns(2, std::array<size_t, 3>{0, 1, 1}));

  // Return whether `callWithRowIndexOrNot` calls its function with the row
  // index.
  auto withIndex = [](size_t numColumns, Stability stability) {
    return callWithRowIndexOrNot(
        numColumns, std::array<size_t, 3>{2, 0, 1}, stability,
        [](auto withIndex) { return decltype(withIndex)::value; });
  };
  EXPECT_FALSE(withIndex(3, Stability::Unstable));
  EXPECT_TRUE(withIndex(4, Stability::Unstable));
  EXPECT_TRUE(withIndex(3, Stability::Stable));
  EXPECT_TRUE(withIndex(4, Stability::Stable));
}

// Test that a key column that the table does not have is rejected.
TEST(RowMajorSort, invalidKeyColumn) {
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

// Test that `hasRowMajorKeyColumns` requires both the key columns and the
// comparison of the `Id`s.
TEST(RowMajorSort, hasRowMajorKeyColumns) {
  static_assert(hasRowMajorKeyColumns<WithKeys>);
  static_assert(!hasRowMajorKeyColumns<WithoutCompareId>);
  static_assert(!hasRowMajorKeyColumns<WithoutKeys>);
}

// A sort that runs on a thread of the executor of its `parallelism` falls back
// to the serial sort (see `Parallelism::isParallel`). It must still produce the
// correct result (and must not wait for the tasks of a parallel sort, which
// might never run, because all the threads of the pool might be busy with such
// sorts).
TEST(RowMajorSort, sortOnAThreadOfTheExecutor) {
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
