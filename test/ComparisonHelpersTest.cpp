// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <array>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "backports/three_way_comparison.h"
#include "engine/idTable/IdTable.h"
#include "util/ComparisonHelpers.h"
#include "util/GTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LexicographicLess.h"
#include "util/LocalVocabEntryTestHelpers.h"

using ad_utility::makeEqualityFromLessThan;

namespace {
enum class Color { Red, Green };

constexpr double notANumber = std::numeric_limits<double>::quiet_NaN();

// A value whose `compareThreeWay` returns an `Ordering`, and that counts the
// calls of `operator==` and of `compareThreeWay` (which `<` also calls).
template <typename Ordering>
struct CountingValue {
  int value_;
  static inline size_t numEquals_ = 0;
  static inline size_t numCompares_ = 0;
  bool operator==(const CountingValue& other) const {
    ++numEquals_;
    return value_ == other.value_;
  }
  // NOTE: Needed by `ql::ranges::equal` in C++17.
  bool operator!=(const CountingValue& other) const {
    return !(*this == other);
  }
  Ordering compareThreeWay(const CountingValue& other) const {
    ++numCompares_;
    return ql::compareThreeWay(value_, other.value_);
  }
  QL_DEFINE_CUSTOM_THREEWAY_OPERATOR_LOCAL(CountingValue)
};
using Strong = CountingValue<ql::strong_ordering>;
using Weak = CountingValue<ql::weak_ordering>;

// Check that `equal(a, b)` returns `expected`, and that it calls `operator==`
// of `T` `numEquals` times and `compareThreeWay` of `T` `numCompares` times.
template <typename T, typename Equal, typename A, typename B>
void expectCalls(const Equal& equal, const A& a, const B& b, bool expected,
                 size_t numEquals, size_t numCompares,
                 ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  T::numEquals_ = 0;
  T::numCompares_ = 0;
  EXPECT_EQ(equal(a, b), expected);
  EXPECT_EQ(T::numEquals_, numEquals);
  EXPECT_EQ(T::numCompares_, numCompares);
}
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
  std::less<> less;
  auto eq = makeEqualityFromLessThan(less);
  // Integers, also of different types, and enums.
  EXPECT_TRUE(eq(3, 3));
  EXPECT_FALSE(eq(3, 13));
  EXPECT_FALSE(eq(13, 3));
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

// Test that `makeEqualityFromLessThan` calls `operator==` exactly for the
// elements and rows with a consistent equality (see `hasConsistentEquality`),
// and `lessThan` otherwise.
TEST(ComparisonHelpers, makeEqualityFromLessThanCallsEqualityIfConsistent) {
  // Elements with a strong ordering, also inside a pair, a tuple, and a
  // vector, are compared once via `operator==` and never via `<`.
  std::less<> less;
  auto eq = makeEqualityFromLessThan(less);
  expectCalls<Strong>(eq, Strong{1}, Strong{1}, true, 1, 0);
  expectCalls<Strong>(eq, Strong{1}, Strong{2}, false, 1, 0);
  expectCalls<Strong>(eq, std::pair{1, Strong{1}}, std::pair{1, Strong{1}},
                      true, 1, 0);
  expectCalls<Strong>(eq, std::tuple{Strong{1}, 2}, std::tuple{Strong{1}, 3},
                      false, 1, 0);
  expectCalls<Strong>(eq, std::vector{Strong{1}, Strong{2}},
                      std::vector{Strong{1}, Strong{2}}, true, 2, 0);
  // Rows of such elements are compared via `ql::ranges::equal`.
  using StrongRow = std::array<Strong, 2>;
  expectCalls<Strong>(makeEqualityFromLessThan(ad_utility::lexicographicLess),
                      StrongRow{Strong{1}, Strong{2}},
                      StrongRow{Strong{1}, Strong{3}}, false, 2, 0);

  // Elements with only a weak ordering are compared via `<`, twice if they are
  // equal, and once if the first `<` is true.
  expectCalls<Weak>(eq, Weak{1}, Weak{1}, true, 0, 2);
  expectCalls<Weak>(eq, Weak{1}, Weak{2}, false, 0, 1);

  // Inside a pair, they are also compared via `<`. With the C++17 backports and
  // a C++20 standard library, `Weak` has no `<=>`, so the `<=>` of `std::pair`
  // calls the `<` of `Weak` twice per `<` of the pair.
#if defined(QLEVER_CPP_17) && __cplusplus >= 202002L
  constexpr size_t numComparesInPair = 4;
#else
  constexpr size_t numComparesInPair = 2;
#endif
  expectCalls<Weak>(eq, std::pair{1, Weak{1}}, std::pair{1, Weak{1}}, true, 0,
                    numComparesInPair);
}
