// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <gtest/gtest.h>

#include <array>
#include <deque>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "backports/three_way_comparison.h"
#include "engine/idTable/IdTable.h"
#include "util/ConsistentEquality.h"

using ad_utility::areRowsWithConsistentEquality;
using ad_utility::hasConsistentEquality;

namespace {
enum class Color { Red, Green };
enum class Shape { Circle, Square };

// A value whose `compareThreeWay` returns an `Ordering`.
template <typename Ordering>
struct ValueWithOrdering {
  int value_;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(ValueWithOrdering, value_)
  Ordering compareThreeWay(const ValueWithOrdering& other) const {
    return ql::compareThreeWay(value_, other.value_);
  }
  QL_DEFINE_CUSTOM_THREEWAY_OPERATOR_LOCAL(ValueWithOrdering)
};
using Strong = ValueWithOrdering<ql::strong_ordering>;
using Weak = ValueWithOrdering<ql::weak_ordering>;
}  // namespace

// Test that `hasConsistentEquality` is true for types with a strong ordering
// (`Id`s, also with the references into an `IdTable`, integers, enums,
// pointers, strings, and containers, pairs, and tuples of them, and in C++20
// also optionals and `std::string` with `const char*`), and false for floating
// points, containers, pairs, and tuples with a floating point, and types
// without `<`.
//
// NOTE: The checks run at runtime and not in a `static_assert`, because the
// coverage tool does not count a call at compile time.
TEST(ConsistentEquality, hasConsistentEquality) {
  using Ref =
      ql::ranges::range_reference_t<ql::ranges::range_reference_t<IdTable&>>;
  EXPECT_TRUE((hasConsistentEquality<Id, Id>));
  EXPECT_TRUE((hasConsistentEquality<Id, std::decay_t<Ref>>));
  EXPECT_TRUE((hasConsistentEquality<std::decay_t<Ref>, Id>));
  using ConstRef = ql::ranges::range_reference_t<
      ql::ranges::range_reference_t<const IdTable&>>;
  EXPECT_TRUE((hasConsistentEquality<std::decay_t<ConstRef>, Id>));
  EXPECT_TRUE((hasConsistentEquality<Id, std::decay_t<ConstRef>>));
  EXPECT_TRUE((hasConsistentEquality<int, int>));
  EXPECT_TRUE((hasConsistentEquality<int, long>));
  EXPECT_TRUE((hasConsistentEquality<Color, Color>));
  EXPECT_TRUE((hasConsistentEquality<const int*, const int*>));
  EXPECT_TRUE((hasConsistentEquality<std::string, std::string>));
  EXPECT_TRUE((hasConsistentEquality<std::wstring, std::wstring>));
  EXPECT_TRUE((hasConsistentEquality<std::string, std::string_view>));
  EXPECT_TRUE((hasConsistentEquality<std::vector<std::vector<int>>,
                                     std::vector<std::vector<int>>>));
  EXPECT_TRUE((hasConsistentEquality<std::deque<int>, std::deque<int>>));
  EXPECT_TRUE((hasConsistentEquality<std::array<Id, 2>, std::array<Id, 2>>));
  EXPECT_TRUE((hasConsistentEquality<std::pair<int, std::string>,
                                     std::pair<int, std::string>>));
  EXPECT_TRUE(
      (hasConsistentEquality<std::tuple<int, Id>, std::tuple<int, Id>>));
  EXPECT_TRUE((hasConsistentEquality<std::vector<std::pair<int, Id>>,
                                     std::vector<std::pair<int, Id>>>));
#ifndef QLEVER_CPP_17
  // In C++17, these are compared via `lessThan`.
  EXPECT_TRUE((hasConsistentEquality<std::optional<int>, std::optional<int>>));
  EXPECT_TRUE((hasConsistentEquality<std::string, const char*>));
#endif
  EXPECT_FALSE((hasConsistentEquality<double, double>));
  EXPECT_FALSE((hasConsistentEquality<int, double>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::pair<int, double>, std::pair<int, double>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::optional<double>, std::optional<double>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::vector<double>, std::vector<double>>));
  EXPECT_FALSE((hasConsistentEquality<std::tuple<int, std::pair<Id, double>>,
                                      std::tuple<int, std::pair<Id, double>>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<double>, Id>));
  EXPECT_FALSE((hasConsistentEquality<std::nullptr_t, std::nullptr_t>));
}

// Test that `hasConsistentEquality` covers each kind of type, also nested and
// mixed: scalars, types with a `compareThreeWay`, containers, pairs, and
// tuples.
TEST(ConsistentEquality, hasConsistentEqualityForAllKindsOfTypes) {
  // Scalars, and types with a `compareThreeWay`, also mixed.
  EXPECT_TRUE((hasConsistentEquality<char, char>));
  EXPECT_TRUE((hasConsistentEquality<bool, bool>));
  EXPECT_TRUE((hasConsistentEquality<int*, const int*>));
  EXPECT_TRUE((hasConsistentEquality<Strong, Strong>));
  EXPECT_FALSE((hasConsistentEquality<Weak, Weak>));
  EXPECT_FALSE((hasConsistentEquality<Strong, int>));
  // Mixed scalars, in both directions: integers of different types and
  // pointers with the same pointee (up to `const` and `void`) are comparable.
  EXPECT_TRUE((hasConsistentEquality<int, long>));
  EXPECT_TRUE((hasConsistentEquality<long, int>));
  EXPECT_TRUE((hasConsistentEquality<char, int>));
  EXPECT_TRUE((hasConsistentEquality<int, char>));
  EXPECT_TRUE((hasConsistentEquality<const int*, int*>));
  EXPECT_TRUE((hasConsistentEquality<void*, int*>));
  EXPECT_TRUE((hasConsistentEquality<int*, void*>));
  // C++20 rejects `<=>` on integers of different signedness and on a `bool`
  // with an integer, while in C++17, `<` and `==` on them are consistent.
#ifndef QLEVER_CPP_17
  constexpr bool mixedIntegersAreConsistent = false;
#else
  constexpr bool mixedIntegersAreConsistent = true;
#endif
  EXPECT_EQ((hasConsistentEquality<int, unsigned>), mixedIntegersAreConsistent);
  EXPECT_EQ((hasConsistentEquality<unsigned, int>), mixedIntegersAreConsistent);
  EXPECT_EQ((hasConsistentEquality<bool, int>), mixedIntegersAreConsistent);
  EXPECT_EQ((hasConsistentEquality<int, bool>), mixedIntegersAreConsistent);

  // Scalars for which `<` does not compile or is not a total order, in both
  // directions.
  EXPECT_FALSE((hasConsistentEquality<int*, long>));
  EXPECT_FALSE((hasConsistentEquality<long, int*>));
  EXPECT_FALSE((hasConsistentEquality<int*, long*>));
  EXPECT_FALSE((hasConsistentEquality<long*, int*>));
  EXPECT_FALSE((hasConsistentEquality<int*, double>));
  EXPECT_FALSE((hasConsistentEquality<double, int*>));
  EXPECT_FALSE((hasConsistentEquality<int*, std::nullptr_t>));
  EXPECT_FALSE((hasConsistentEquality<std::nullptr_t, int*>));
  EXPECT_FALSE((hasConsistentEquality<std::nullptr_t, std::nullptr_t>));
  EXPECT_FALSE((hasConsistentEquality<int Strong::*, int Strong::*>));
  EXPECT_FALSE((hasConsistentEquality<Color, int>));
  EXPECT_FALSE((hasConsistentEquality<int, Color>));
  EXPECT_FALSE((hasConsistentEquality<Color, Shape>));
  EXPECT_FALSE((hasConsistentEquality<Shape, Color>));
  EXPECT_FALSE((hasConsistentEquality<int, double>));
  EXPECT_FALSE((hasConsistentEquality<double, int>));
  EXPECT_FALSE((hasConsistentEquality<float, double>));

  // An `Id` or a type with a `compareThreeWay` together with a type that is
  // not comparable with it, with the `Id` on the left and on the right.
  EXPECT_FALSE((hasConsistentEquality<Id, double>));
  EXPECT_FALSE((hasConsistentEquality<double, Id>));
  EXPECT_FALSE((hasConsistentEquality<Id, int>));
  EXPECT_FALSE((hasConsistentEquality<int, Id>));
  EXPECT_FALSE((hasConsistentEquality<Id, int*>));
  EXPECT_FALSE((hasConsistentEquality<int*, Id>));
  EXPECT_FALSE((hasConsistentEquality<Id, Color>));
  EXPECT_FALSE((hasConsistentEquality<Color, Id>));
  EXPECT_FALSE((hasConsistentEquality<Id, std::string>));
  EXPECT_FALSE((hasConsistentEquality<std::string, Id>));
  EXPECT_FALSE((hasConsistentEquality<Id, Strong>));
  EXPECT_FALSE((hasConsistentEquality<Strong, Id>));
  EXPECT_FALSE((hasConsistentEquality<Id, std::vector<Id>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<Id>, Id>));
  EXPECT_FALSE((hasConsistentEquality<Strong, int>));
  EXPECT_FALSE((hasConsistentEquality<int, Strong>));
  EXPECT_FALSE((hasConsistentEquality<Strong, Weak>));
  EXPECT_FALSE((hasConsistentEquality<Weak, Strong>));
  // The same inside containers and pairs.
  EXPECT_FALSE((hasConsistentEquality<std::vector<Id>, std::vector<double>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<double>, std::vector<Id>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<int*>, std::vector<long>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::pair<Id, int>, std::pair<double, int>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::pair<double, int>, std::pair<Id, int>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::tuple<int, Id>, std::tuple<int, int>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::tuple<int, int>, std::tuple<int, Id>>));

  // Containers, also nested and with a single element on one side.
  EXPECT_TRUE(
      (hasConsistentEquality<std::vector<Strong>, std::vector<Strong>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::array<Weak, 1>, std::array<Weak, 1>>));
  EXPECT_TRUE(
      (hasConsistentEquality<std::vector<std::tuple<Strong, std::string>>,
                             std::vector<std::tuple<Strong, std::string>>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<int>, int>));
  EXPECT_FALSE((hasConsistentEquality<int, std::vector<int>>));
  // Pairs and tuples, also empty, of different element types, of different
  // sizes, and mixed with a container.
  EXPECT_TRUE((hasConsistentEquality<std::tuple<>, std::tuple<>>));
  EXPECT_TRUE(
      (hasConsistentEquality<std::tuple<int, Id>, std::tuple<long, Id>>));
  EXPECT_FALSE((hasConsistentEquality<std::tuple<int, int>, std::tuple<int>>));
  EXPECT_FALSE(
      (hasConsistentEquality<std::pair<int, Weak>, std::pair<int, Weak>>));
  EXPECT_FALSE((hasConsistentEquality<std::vector<int>, std::pair<int, int>>));
}

// Test that `areRowsWithConsistentEquality` is true for ranges of elements with
// a consistent equality, for example the rows of an `IdTable` and its views,
// and false for single elements and ranges of floating points or of elements
// with only a weak ordering.
//
// NOTE: The checks run at runtime and not in a `static_assert`, because the
// coverage tool does not count a call at compile time.
TEST(ConsistentEquality, areRowsWithConsistentEquality) {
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
  // Rows of elements with and without a strong ordering.
  EXPECT_TRUE((areRowsWithConsistentEquality<std::vector<Strong>,
                                             std::array<Strong, 1>>()));
  EXPECT_FALSE(
      (areRowsWithConsistentEquality<std::vector<Weak>, std::vector<Weak>>()));
}
