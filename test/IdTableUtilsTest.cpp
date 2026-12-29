// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
// Co-Author: Andre Schlegel (November of 2022,
// schlegea@informatik.uni-freiburg.de)

#include <gtest/gtest.h>

#include <algorithm>
#include <random>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "index/IdTableUtils.h"
#include "util/AllocatorTestHelpers.h"
#include "util/IdTableHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"

// _____________________________________________________________________________
TEST(IdTableUtils, countDistinct) {
  auto alloc = ad_utility::testing::makeAllocator();
  IdTable t1(alloc);
  t1.setNumColumns(0);
  auto noop = []() {};
  EXPECT_EQ(0u, IdTableUtils::countDistinct(t1, noop));
  t1.setNumColumns(3);
  EXPECT_EQ(0u, IdTableUtils::countDistinct(t1, noop));

  // 0 columns, but multiple rows;
  t1.setNumColumns(0);
  t1.resize(1);
  EXPECT_EQ(1u, IdTableUtils::countDistinct(t1, noop));
  t1.resize(5);
  EXPECT_EQ(1u, IdTableUtils::countDistinct(t1, noop));

  t1 = makeIdTableFromVector(
      {{0, 0}, {0, 0}, {1, 3}, {1, 4}, {1, 4}, {4, 4}, {4, 5}, {4, 7}});
  EXPECT_EQ(6u, IdTableUtils::countDistinct(t1, noop));

  t1 = makeIdTableFromVector(
      {{0, 0}, {1, 4}, {1, 3}, {1, 4}, {1, 4}, {4, 4}, {4, 5}, {4, 7}});

  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    AD_EXPECT_THROW_WITH_MESSAGE(IdTableUtils::countDistinct(t1, noop),
                                 ::testing::HasSubstr("must be sorted"));
  }
}

// _____________________________________________________________________________
TEST(IdTableUtils, containsLocalVocabIds) {
  // An empty table and a table without `Id`s of type `LocalVocabIndex`.
  IdTable table{2, ad_utility::testing::makeAllocator()};
  EXPECT_FALSE(IdTableUtils::containsLocalVocabIds(table));
  table = makeIdTableFromVector({{0, 1}, {2, 3}});
  EXPECT_FALSE(IdTableUtils::containsLocalVocabIds(table));
  EXPECT_FALSE(IdTableUtils::containsLocalVocabIds(table.asStaticView<0>()));

  // An `Id` of type `LocalVocabIndex` in the last row of the last column, and
  // in the first row of the first column.
  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  LocalVocabEntry entry = LocalVocabEntry::literalWithoutQuotes(
      "word", ad_utility::testing::getQec()->getLocalVocabContext());
  Id localVocabId = getLocalVocabId(entry);
  table(1, 1) = localVocabId;
  EXPECT_TRUE(IdTableUtils::containsLocalVocabIds(table));
  EXPECT_TRUE(IdTableUtils::containsLocalVocabIds(table.asStaticView<0>()));
  table(1, 1) = Id::makeFromInt(3);
  table(0, 0) = localVocabId;
  EXPECT_TRUE(IdTableUtils::containsLocalVocabIds(table));
}

// Test that `IdTableUtils::sort` sorts lexicographically by the given columns
// (in the given order), for one, two, and more columns, which are three
// different implementations.
TEST(IdTableUtils, sortByColumns) {
  std::mt19937_64 engine{42};
  std::uniform_int_distribution<int64_t> value{0, 3};
  IdTable table{4, ad_utility::testing::makeAllocator()};
  for (size_t i = 0; i < 500; ++i) {
    table.emplace_back();
    for (size_t c = 0; c < 4; ++c) {
      table(i, c) = Id::makeFromInt(value(engine));
    }
  }
  auto test = [&table](std::vector<ColumnIndex> columns) {
    IdTable sorted = table.clone();
    IdTableUtils::sort(sorted, columns,
                       ad_utility::testing::getQec()->sortConfig());
    auto project = [&columns](const auto& row) {
      std::vector<Id> result;
      for (auto col : columns) {
        result.push_back(row[col]);
      }
      return result;
    };
    for (size_t i = 0; i + 1 < sorted.numRows(); ++i) {
      ASSERT_LE(project(sorted[i]), project(sorted[i + 1]));
    }
    // The sort only permutes the rows.
    auto asVectors = [](const IdTable& t) {
      std::vector<std::vector<Id>> rows;
      for (const auto& row : t) {
        rows.emplace_back(row.begin(), row.end());
      }
      ql::ranges::sort(rows);
      return rows;
    };
    EXPECT_EQ(asVectors(sorted), asVectors(table));
  };
  test({2});
  test({3, 1});
  test({0, 1, 2});
  test({3, 0, 2, 1});
}
