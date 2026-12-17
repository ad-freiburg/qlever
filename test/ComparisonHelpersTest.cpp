// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <gtest/gtest.h>

#include <array>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "util/ComparisonHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LexicographicLess.h"
#include "util/LocalVocabEntryTestHelpers.h"

using ad_utility::areRowsWithConsistentEquality;
using ad_utility::hasConsistentEquality;
using ad_utility::makeEqualityFromLessThan;

namespace {
enum class Color { Red, Green };

constexpr double notANumber = std::numeric_limits<double>::quiet_NaN();
}  // namespace

// Test that the equality derived from `<` is correct for `Id`s and for rows of
// `Id`s, also with `Id`s of type `LocalVocabIndex` that are equal, but have
// different bits.
TEST(ComparisonHelpers, makeEqualityFromLessThanForIds) {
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

  // Single `Id`s.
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

  // Rows of `Id`s.
  auto testRows = [&](auto lessThan) {
    auto eq = makeEqualityFromLessThan(lessThan);
    using Row = std::array<Id, 2>;
    EXPECT_TRUE(eq(Row{one, idX}, Row{one, otherIdX}));
    EXPECT_FALSE(eq(Row{one, idX}, Row{one, idY}));
    EXPECT_FALSE(eq(Row{one, idX}, Row{idX, one}));
  };
  testRows(ad_utility::lexicographicLess);
  testRows(ql::ranges::lexicographical_compare);

  // The rows of an `IdTable`, compared with each other and with an array.
  IdTable table{2, ad_utility::testing::makeAllocator()};
  table.push_back(std::array{one, idX});
  table.push_back(std::array{one, otherIdX});
  table.push_back(std::array{one, idY});
  auto eqRows = makeEqualityFromLessThan(ad_utility::lexicographicLess);
  EXPECT_TRUE(eqRows(table[0], table[1]));
  EXPECT_FALSE(eqRows(table[0], table[2]));
  EXPECT_TRUE(eqRows(table[1], (std::array<Id, 2>{one, idX})));
}

// Test that the equality derived from `<` is correct for other types, with a
// strong ordering (integers of different types, enums, strings, pairs,
// tuples, optionals, and arrays) and without (floating points and pairs with a
// floating point, where `NaN` is equal to every value, because it is neither
// smaller nor greater).
TEST(ComparisonHelpers, makeEqualityFromLessThanForOtherTypes) {
  auto eq = makeEqualityFromLessThan(std::less{});
  // Integers, also of different types, and enums.
  EXPECT_TRUE(eq(3, 3));
  EXPECT_FALSE(eq(3, 13));
  EXPECT_TRUE(eq(3, 3L));
  EXPECT_FALSE(eq(char{'a'}, char{'b'}));
  EXPECT_TRUE(eq(true, true));
  EXPECT_TRUE(eq(Color::Red, Color::Red));
  EXPECT_FALSE(eq(Color::Red, Color::Green));
  // Strings, also a `std::string` with a `std::string_view`.
  EXPECT_TRUE(eq(std::string{"a"}, std::string{"a"}));
  EXPECT_FALSE(eq(std::string{"a"}, std::string{"b"}));
  EXPECT_TRUE(eq(std::string{"a"}, std::string_view{"a"}));
  EXPECT_FALSE(eq(std::string_view{"a"}, std::string{"ab"}));
  // Pairs, tuples, optionals, and arrays.
  EXPECT_TRUE(
      eq(std::pair{1, std::string{"a"}}, std::pair{1, std::string{"a"}}));
  EXPECT_FALSE(
      eq(std::pair{1, std::string{"a"}}, std::pair{2, std::string{"a"}}));
  EXPECT_TRUE(eq(std::tuple{1, 'a', 2L}, std::tuple{1, 'a', 2L}));
  EXPECT_FALSE(eq(std::tuple{1, 'a', 2L}, std::tuple{1, 'b', 2L}));
  EXPECT_TRUE(eq(std::optional<int>{}, std::optional<int>{}));
  EXPECT_FALSE(eq(std::optional<int>{}, std::optional<int>{0}));
  EXPECT_TRUE(eq((std::array{1, 2}), (std::array{1, 2})));
  EXPECT_FALSE(eq((std::array{1, 2}), (std::array{2, 1})));

  // Floating points, also inside a pair.
  EXPECT_TRUE(eq(1.0, 1.0));
  EXPECT_FALSE(eq(1.0, 2.0));
  EXPECT_FALSE(eq(2.0, 1.0));
  EXPECT_TRUE(eq(notANumber, 1.0));
  EXPECT_TRUE(eq(notANumber, notANumber));
  EXPECT_TRUE(eq(std::pair{1, notANumber}, std::pair{1, 2.0}));
  EXPECT_FALSE(eq(std::pair{1, notANumber}, std::pair{2, 2.0}));
  EXPECT_FALSE(eq(std::pair{2, 2.0}, std::pair{1, notANumber}));

  // Rows of other types, compared lexicographically.
  auto eqRows = makeEqualityFromLessThan(ad_utility::lexicographicLess);
  EXPECT_TRUE(eqRows(std::vector{1, 2}, std::vector{1, 2}));
  EXPECT_FALSE(eqRows(std::vector{1, 2}, std::vector{1, 2, 3}));
  EXPECT_TRUE(
      eqRows(std::vector<std::string>{"a"}, std::array<std::string, 1>{"a"}));
  EXPECT_TRUE(eqRows(std::vector{notANumber, 1.0}, std::vector{2.0, 1.0}));
  EXPECT_FALSE(
      eqRows(std::vector{1.0, notANumber}, std::vector{2.0, notANumber}));
  EXPECT_FALSE(
      eqRows(std::vector{2.0, notANumber}, std::vector{1.0, notANumber}));

  // Any other `lessThan`: two elements are equal iff neither is smaller.
  auto lessModuloTen = [](int a, int b) { return a % 10 < b % 10; };
  auto eqModuloTen = makeEqualityFromLessThan(lessModuloTen);
  EXPECT_TRUE(eqModuloTen(3, 13));
  EXPECT_FALSE(eqModuloTen(3, 14));
  EXPECT_FALSE(eqModuloTen(14, 3));
}

// Test that `hasConsistentEquality` is true for types with a strong ordering
// (`Id`s, also with the references into an `IdTable`, integers, and enums, and
// in C++20 also strings, pairs, tuples, optionals, and pointers), and false
// for floating points, pairs with a floating point, and types without `<`.
// Test that `areRowsWithConsistentEquality` is true for ranges of such
// elements, for example the rows of an `IdTable` and its views, and false for
// single elements and ranges of floating points.
//
// NOTE: The checks run at runtime and not in a `static_assert`, because the
// coverage tool does not count a call at compile time.
TEST(ComparisonHelpers, hasConsistentEquality) {
  using Ref =
      ql::ranges::range_reference_t<ql::ranges::range_reference_t<IdTable&>>;
  EXPECT_TRUE((hasConsistentEquality<Id, Id>));
  EXPECT_TRUE((hasConsistentEquality<Id, std::decay_t<Ref>>));
  using ConstRef = ql::ranges::range_reference_t<
      ql::ranges::range_reference_t<const IdTable&>>;
  EXPECT_TRUE((hasConsistentEquality<std::decay_t<ConstRef>, Id>));
  EXPECT_TRUE((hasConsistentEquality<Id, std::decay_t<ConstRef>>));
  EXPECT_TRUE((hasConsistentEquality<int, int>));
  EXPECT_TRUE((hasConsistentEquality<int, long>));
  EXPECT_TRUE((hasConsistentEquality<Color, Color>));
#ifndef QLEVER_CPP_17
  EXPECT_TRUE((hasConsistentEquality<std::string, std::string>));
  EXPECT_TRUE((hasConsistentEquality<std::string, std::string_view>));
  EXPECT_TRUE((hasConsistentEquality<std::pair<int, std::string>,
                                     std::pair<int, std::string>>));
  EXPECT_TRUE(
      (hasConsistentEquality<std::tuple<int, char>, std::tuple<int, char>>));
  EXPECT_TRUE((hasConsistentEquality<std::optional<int>, std::optional<int>>));
  EXPECT_TRUE((hasConsistentEquality<const int*, const int*>));
#endif
  EXPECT_FALSE((hasConsistentEquality<double, double>));
  EXPECT_FALSE((hasConsistentEquality<int, double>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::pair<int, double>, std::pair<int, double>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::optional<double>, std::optional<double>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<double>, Id>));

  // The rows that the join algorithms get from an `IdTable` or its views.
  using Row = ql::ranges::range_reference_t<IdTable&>;
  using ConstRow = ql::ranges::range_reference_t<const IdTable&>;
  using ViewRow = ql::ranges::range_reference_t<const IdTableView<0>&>;
  EXPECT_TRUE((areRowsWithConsistentEquality<Row, ConstRow>()));
  EXPECT_TRUE((areRowsWithConsistentEquality<ViewRow, std::array<Id, 2>>()));
  EXPECT_TRUE((areRowsWithConsistentEquality<std::vector<Id>, Row>()));
  EXPECT_TRUE(
      (areRowsWithConsistentEquality<std::vector<int>, std::vector<int>>()));
  // Single elements are not rows, and floating points are not consistent.
  EXPECT_FALSE((areRowsWithConsistentEquality<Id, Id>()));
  EXPECT_FALSE((areRowsWithConsistentEquality<Row, Id>()));
  EXPECT_FALSE((areRowsWithConsistentEquality<std::vector<double>,
                                              std::vector<double>>()));
}
