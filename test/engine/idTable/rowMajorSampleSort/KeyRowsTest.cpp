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
#include <boost/asio/thread_pool.hpp>
#include <cstdint>
#include <vector>

#include "../../../util/IndexTestHelpers.h"
#include "../../../util/LocalVocabEntryTestHelpers.h"
#include "./RowMajorSampleSortTestHelpers.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/rowMajorSampleSort/KeyRows.h"
#include "global/Id.h"
#include "util/Exception.h"

using namespace ad_utility::rowMajorSampleSort;
using rowMajorSampleSortTestHelpers::randomTable;

namespace {
// Return a key row with the given keys (and row index).
template <size_t NumKeys>
KeyRow<NumKeys, false> keyRow(std::array<Id, NumKeys> keys) {
  return {keys};
}
template <size_t NumKeys>
KeyRow<NumKeys, true> keyRow(std::array<Id, NumKeys> keys, uint64_t index) {
  return {keys, index};
}

// Run the `test` serially and in parallel on a thread pool.
template <typename Test>
void seriallyAndInParallel(const Test& test) {
  test(Parallelism{});
  boost::asio::thread_pool pool{4};
  test(Parallelism{pool.get_executor(), 4});
  pool.join();
}
}  // namespace

// Test `LessKeyRow` with both comparisons of the `Id`s, which agree for `Id`s
// that are not of a local vocabulary.
TEST(KeyRows, lessKeyRow) {
  auto test = [](auto less) {
    auto i = [](int64_t v) { return Id::makeFromInt(v); };
    // Without index: lexicographic by the keys.
    EXPECT_TRUE(less(keyRow<2>({i(1), i(5)}), keyRow<2>({i(2), i(0)})));
    EXPECT_TRUE(less(keyRow<2>({i(1), i(5)}), keyRow<2>({i(1), i(6)})));
    EXPECT_FALSE(less(keyRow<2>({i(1), i(5)}), keyRow<2>({i(1), i(5)})));
    EXPECT_FALSE(less(keyRow<2>({i(2), i(0)}), keyRow<2>({i(1), i(5)})));
    // With index: the index is the last tie breaker.
    EXPECT_TRUE(less(keyRow<2>({i(1), i(5)}, 7), keyRow<2>({i(1), i(5)}, 8)));
    EXPECT_FALSE(less(keyRow<2>({i(1), i(5)}, 8), keyRow<2>({i(1), i(5)}, 7)));
    EXPECT_TRUE(less(keyRow<2>({i(1), i(5)}, 8), keyRow<2>({i(1), i(6)}, 7)));
    // The datatype is more significant than the value.
    EXPECT_EQ(less(keyRow<1>({Id::makeFromBool(true)}), keyRow<1>({i(-3)})),
              Id::makeFromBool(true).getBits() < i(-3).getBits());
  };
  test(LessKeyRow<CompareIdsByBits>{});
  test(LessKeyRow<CompareIds>{});
  // `CompareIds` is the default.
  static_assert(std::is_same_v<LessKeyRow<>, LessKeyRow<CompareIds>>);
}

// Test that `CompareIds` compares `Id`s of a local vocabulary by their words,
// while `CompareIdsByBits` compares their bits.
TEST(KeyRows, compareIdsWithLocalVocab) {
  auto getIdA = ad_utility::testing::makeGetLocalVocabId();
  auto getIdB = ad_utility::testing::makeGetLocalVocabId();
  const auto& context = ad_utility::testing::getQec()->getLocalVocabContext();
  auto word = [&context](std::string_view iri) {
    return ad_utility::testing::iriLocalVocabEntry(iri, context);
  };
  // The same word in two different local vocabularies.
  Id a = getIdA(word("<a>"));
  Id otherA = getIdB(word("<a>"));
  Id b = getIdA(word("<b>"));
  ASSERT_NE(a.getBits(), otherA.getBits());
  EXPECT_TRUE(CompareIds{}(a, otherA) == 0);
  EXPECT_TRUE(CompareIds{}(a, b) < 0);
  EXPECT_TRUE(CompareIds{}(b, otherA) > 0);
  EXPECT_TRUE(CompareIdsByBits{}(a, otherA) != 0);
  EXPECT_TRUE(CompareIdsByBits{}(a, a) == 0);

  // Only `CompareIdsByBits` declares that equal `Id`s are identical.
  static_assert(equivalentIdsAreIdentical<CompareIdsByBits>);
  static_assert(!equivalentIdsAreIdentical<CompareIds>);
}

// Test that `gatherKeyRows` writes the `Id`s of the key columns (and the row
// index), and that `scatterKeyRows` writes them back.
TEST(KeyRows, gatherAndScatter) {
  seriallyAndInParallel([](const Parallelism& parallelism) {
    // Large enough for the parallel `forRowRanges`.
    const IdTable input = randomTable(100'000, 4, 1);
    constexpr std::array<size_t, 2> keyColumns{3, 1};
    std::vector<KeyRow<2, true>> rows(input.numRows());
    gatherKeyRows(input, keyColumns, ql::span<KeyRow<2, true>>{rows},
                  parallelism);
    for (size_t i = 0; i < input.numRows(); ++i) {
      ASSERT_EQ(rows[i].keys_[0], input(i, 3));
      ASSERT_EQ(rows[i].keys_[1], input(i, 1));
      ASSERT_EQ(rows[i].rowIndex_, i);
    }

    // Scatter the key rows into a table with different keys, which is then
    // equal to the input in the key columns only.
    IdTable table = randomTable(input.numRows(), 4, 2);
    scatterKeyRows(ql::span<const KeyRow<2, true>>{rows}, table, keyColumns,
                   parallelism);
    for (size_t i = 0; i < input.numRows(); ++i) {
      ASSERT_EQ(table(i, 3), input(i, 3));
      ASSERT_EQ(table(i, 1), input(i, 1));
    }
  });
}

// _____________________________________________________________________________
TEST(KeyRows, gatherWithoutIndexFromStaticTable) {
  const auto input = randomTable(1000, 2, 3).toStatic<2>();
  constexpr std::array<size_t, 2> keyColumns{1, 0};
  std::vector<KeyRow<2, false>> rows(input.numRows());
  gatherKeyRows(input, keyColumns, ql::span<KeyRow<2, false>>{rows},
                Parallelism{});
  for (size_t i = 0; i < input.numRows(); ++i) {
    ASSERT_EQ(rows[i].keys_[0], input(i, 1));
    ASSERT_EQ(rows[i].keys_[1], input(i, 0));
  }
}

// Test that `permuteNonKeyColumns` permutes exactly the columns that are not
// keys, according to the row indices.
TEST(KeyRows, permuteNonKeyColumns) {
  seriallyAndInParallel([](const Parallelism& parallelism) {
    const IdTable input = randomTable(100'000, 4, 4);
    const size_t numRows = input.numRows();
    constexpr std::array<size_t, 2> keyColumns{0, 2};
    // Reverse the rows.
    std::vector<KeyRow<2, true>> rows(numRows);
    for (size_t i = 0; i < numRows; ++i) {
      rows[i].rowIndex_ = numRows - 1 - i;
    }
    IdTable table = input.clone();
    std::vector<Id> columnBuffer(numRows);
    permuteNonKeyColumns(ql::span<const KeyRow<2, true>>{rows}, table,
                         keyColumns, ql::span<Id>{columnBuffer}, parallelism);
    for (size_t i = 0; i < numRows; ++i) {
      // The key columns are untouched.
      ASSERT_EQ(table(i, 0), input(i, 0));
      ASSERT_EQ(table(i, 2), input(i, 2));
      // The other columns are reversed.
      ASSERT_EQ(table(i, 1), input(numRows - 1 - i, 1));
      ASSERT_EQ(table(i, 3), input(numRows - 1 - i, 3));
    }
  });
}

// _____________________________________________________________________________
TEST(KeyRows, contractChecks) {
  IdTable table = randomTable(10, 3, 5);
  constexpr std::array<size_t, 1> keyColumns{0};
  std::vector<KeyRow<1, true>> tooFewRows(9);
  std::vector<KeyRow<1, true>> rows(10);
  std::vector<Id> tooSmallBuffer(9);
  Parallelism serial;
  EXPECT_THROW(gatherKeyRows(table, keyColumns,
                             ql::span<KeyRow<1, true>>{tooFewRows}, serial),
               ad_utility::Exception);
  EXPECT_THROW(scatterKeyRows(ql::span<const KeyRow<1, true>>{tooFewRows},
                              table, keyColumns, serial),
               ad_utility::Exception);
  EXPECT_THROW(
      permuteNonKeyColumns(ql::span<const KeyRow<1, true>>{rows}, table,
                           keyColumns, ql::span<Id>{tooSmallBuffer}, serial),
      ad_utility::Exception);
}
