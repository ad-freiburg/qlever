// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <gtest/gtest.h>

#include <array>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "util/IdComparisonHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LexicographicLess.h"
#include "util/LocalVocabEntryTestHelpers.h"

using ad_utility::isRowOfIds;
using ad_utility::makeEqualityFromLessThan;

// Test that the equality that the join algorithms derive from their `lessThan`
// is correct for `Id`s, for rows of `Id`s (both also with `Id`s of type
// `LocalVocabIndex` that are equal, but have different bits), and for other
// elements and comparators.
TEST(IdComparisonHelpers, makeEqualityFromLessThan) {
  // Two `LocalVocab`s, so that the same word gets `Id`s with different bits.
  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  auto getOtherLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  const auto& ctx = ad_utility::testing::getQec()->getLocalVocabContext();
  auto x = ad_utility::testing::iriLocalVocabEntry("<x>", ctx);
  auto y = ad_utility::testing::iriLocalVocabEntry("<y>", ctx);
  // Two `Id`s with different bits, but the same word, are equal.
  Id idX = getLocalVocabId(x);
  Id otherIdX = getOtherLocalVocabId(x);
  Id idY = getLocalVocabId(y);
  Id one = Id::makeFromInt(1);
  ASSERT_NE(idX.getBits(), otherIdX.getBits());

  // `Id`s, compared via `operator==`.
  auto testIds = [&](auto lessThan) {
    auto eq = makeEqualityFromLessThan(lessThan);
    EXPECT_TRUE(eq(one, one));
    EXPECT_FALSE(eq(one, Id::makeFromInt(2)));
    EXPECT_TRUE(eq(idX, otherIdX));
    EXPECT_FALSE(eq(idX, idY));
    EXPECT_FALSE(eq(idX, one));
  };
  testIds(std::less{});
  testIds(ql::ranges::less{});

  // Rows of `Id`s, compared via `ql::ranges::equal`.
  auto testRows = [&](auto lessThan) {
    auto eq = makeEqualityFromLessThan(lessThan);
    using Row = std::array<Id, 2>;
    EXPECT_TRUE(eq(Row{one, idX}, Row{one, otherIdX}));
    EXPECT_FALSE(eq(Row{one, idX}, Row{one, idY}));
    EXPECT_FALSE(eq(Row{one, idX}, Row{idX, one}));
  };
  testRows(ad_utility::lexicographicLess);
  testRows(ql::ranges::lexicographical_compare);

  // Any other `lessThan`: two elements are equal iff neither is smaller.
  auto lessModuloTen = [](int a, int b) { return a % 10 < b % 10; };
  auto eqModuloTen = makeEqualityFromLessThan(lessModuloTen);
  EXPECT_TRUE(eqModuloTen(3, 13));
  EXPECT_FALSE(eqModuloTen(3, 14));
  EXPECT_FALSE(eqModuloTen(14, 3));
  // `std::less` on elements that are not `Id`s.
  auto eqInts = makeEqualityFromLessThan(std::less{});
  EXPECT_TRUE(eqInts(3, 3));
  EXPECT_FALSE(eqInts(3, 13));
  EXPECT_FALSE(eqInts(13, 3));
}

// Test that `isRowOfIds` is true for the rows of an `IdTable`, its views, and
// other ranges of `Id`s, and false for a single `Id` and for ranges of other
// elements.
//
// NOTE: The checks run at runtime and not in a `static_assert`, because the
// coverage tool does not count a call at compile time.
TEST(IdComparisonHelpers, isRowOfIds) {
  // The rows that the join algorithms get from an `IdTable` or its views.
  EXPECT_TRUE(isRowOfIds<ql::ranges::range_reference_t<IdTable&>>());
  EXPECT_TRUE(isRowOfIds<ql::ranges::range_reference_t<const IdTable&>>());
  EXPECT_TRUE(
      isRowOfIds<ql::ranges::range_reference_t<const IdTableView<0>&>>());
  EXPECT_TRUE((isRowOfIds<std::array<Id, 2>>()));
  EXPECT_TRUE(isRowOfIds<std::vector<Id>>());
  // A single `Id` is not a row.
  EXPECT_FALSE(isRowOfIds<Id>());
  // Ranges of other elements, also a range of rows of `Id`s.
  EXPECT_FALSE(isRowOfIds<std::vector<int>>());
  EXPECT_FALSE((isRowOfIds<std::vector<std::array<Id, 2>>>()));
  EXPECT_FALSE(isRowOfIds<int>());
}
