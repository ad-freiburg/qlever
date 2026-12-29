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
#include <random>
#include <vector>

#include "./util/IndexTestHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "global/Id.h"
#include "util/LexicographicLess.h"
#include "util/LocalVocabEntryTestHelpers.h"

using ad_utility::lexicographicLess;

// Test that `lexicographicLess` agrees with `std::lexicographical_compare` for
// all pairs of rows of the same size from a few values, so that many pairs
// are equal in some or all positions.
TEST(LexicographicLess, agreesWithLexicographicalCompare) {
  std::mt19937 gen{42};
  std::uniform_int_distribution<int> value(0, 2);
  for (size_t size = 0; size < 5; ++size) {
    std::vector<std::vector<int>> rows(50, std::vector<int>(size));
    for (auto& row : rows) {
      ql::ranges::generate(row, [&] { return value(gen); });
    }
    for (const auto& a : rows) {
      for (const auto& b : rows) {
        ASSERT_EQ(lexicographicLess(a, b),
                  std::lexicographical_compare(a.begin(), a.end(), b.begin(),
                                               b.end()));
      }
    }
  }
}

// Test that `lexicographicLess` compares rows of `Id`s correctly, also with
// `Id`s of type `LocalVocabIndex`, which are compared by their words and not by
// their bits, and for rows of different types.
TEST(LexicographicLess, rowsOfIds) {
  // Two `LocalVocab`s, so that the same word gets `Id`s with different bits.
  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  auto getOtherLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  const auto& ctx = ad_utility::testing::getQec()->getLocalVocabContext();
  auto x = ad_utility::testing::iriLocalVocabEntry("<x>", ctx);
  auto y = ad_utility::testing::iriLocalVocabEntry("<y>", ctx);
  Id idX = getLocalVocabId(x);
  Id idY = getLocalVocabId(y);
  // The same word as `idX`, but from another `LocalVocab`, so with other bits.
  Id otherIdX = getOtherLocalVocabId(x);
  ASSERT_NE(idX.getBits(), otherIdX.getBits());
  Id one = Id::makeFromInt(1);
  Id two = Id::makeFromInt(2);

  using Row = std::array<Id, 2>;
  EXPECT_TRUE(lexicographicLess(Row{one, idY}, Row{two, idX}));
  EXPECT_FALSE(lexicographicLess(Row{two, idX}, Row{one, idY}));
  EXPECT_TRUE(lexicographicLess(Row{one, idX}, Row{one, idY}));
  EXPECT_FALSE(lexicographicLess(Row{one, idY}, Row{one, idX}));
  EXPECT_FALSE(lexicographicLess(Row{idX, one}, Row{otherIdX, one}));
  EXPECT_FALSE(lexicographicLess(Row{otherIdX, one}, Row{idX, one}));
  EXPECT_TRUE(lexicographicLess(Row{idX, one}, Row{otherIdX, two}));

  // Rows of different types, but the same size.
  std::vector<Id> vectorRow{one, idX};
  EXPECT_TRUE(lexicographicLess(vectorRow, Row{one, idY}));
  EXPECT_FALSE(lexicographicLess(Row{one, idY}, vectorRow));
}
