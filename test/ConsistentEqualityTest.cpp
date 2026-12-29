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
#include <deque>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <typeinfo>
#include <utility>
#include <vector>

#include "backports/three_way_comparison.h"
#include "engine/idTable/IdTable.h"
#include "util/ConsistentEquality.h"
#include "util/ConstexprUtils.h"
#include "util/GTestHelpers.h"
#include "util/TypeIdentity.h"

using ad_utility::areRowsWithConsistentEquality;
using ad_utility::forEachTypeInTemplateTypeWithTI;
using ad_utility::hasConsistentEquality;
using ad_utility::use_type_identity::ti;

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

// A value with only `<` and `==`, which may not be consistent, for example for
// a case-insensitive `<`.
//
// NOTE: The operators of `OnlyLess` and `OwnLess` are members, because Clang
// warns about unused `friend` functions in an anonymous namespace.
struct OnlyLess {
  int value_;
  bool operator<(const OnlyLess& other) const { return value_ < other.value_; }
  bool operator==(const OnlyLess& other) const {
    return value_ == other.value_;
  }
};

// The `IdRef`s that a column of an `IdTable` yields.
using IdRef = std::decay_t<
    ql::ranges::range_reference_t<ql::ranges::range_reference_t<IdTable&>>>;
using ConstIdRef = std::decay_t<ql::ranges::range_reference_t<
    ql::ranges::range_reference_t<const IdTable&>>>;

// A value with a strong `compareThreeWay` and `<`, but without `==`.
struct NoEqual {
  int value_;
  ql::strong_ordering compareThreeWay(const NoEqual& other) const {
    return ql::compareThreeWay(value_, other.value_);
  }
  QL_DEFINE_CUSTOM_THREEWAY_OPERATOR_LOCAL(NoEqual)
};

// A value with a strong `compareThreeWay`, `<`, and `==`, but without `!=`,
// which C++20 derives from `==`.
struct NoNotEqual {
  int value_;
  ql::strong_ordering compareThreeWay(const NoNotEqual& other) const {
    return ql::compareThreeWay(value_, other.value_);
  }
  QL_DEFINE_CUSTOM_THREEWAY_OPERATOR_LOCAL(NoNotEqual)
  bool operator==(const NoNotEqual& other) const;
};

// A value with a strong `<=>` and an `==` with a `Strong` (in C++20), but
// without a common reference with it, which `ql::ranges::equal` requires.
struct ComparableWithStrong {
  int value_;
  bool operator==(const Strong& other) const;
#ifndef QLEVER_CPP_17
  ql::strong_ordering operator<=>(const Strong& other) const;
#endif
};

// A value whose `compareThreeWay`, `<`, and `==` accept any type, like those of
// `Id`.
struct AnyCompare {
  int value_;
  template <typename T>
  ql::strong_ordering compareThreeWay(const T& other) const {
    return ql::compareThreeWay(value_, other.value_);
  }
  template <typename T>
  bool operator<(const T& other) const {
    return compareThreeWay(other) < 0;
  }
  template <typename T>
  bool operator==(const T& other) const {
    return value_ == other.value_;
  }
};

// A value with an own `<` with an `AnyCompare`, which is not consistent with
// the `compareThreeWay` of `AnyCompare`.
struct OwnLess {
  int value_;
  bool operator<(const AnyCompare& other) const {
    return value_ > other.value_;
  }
};

// Groups of types, such that `hasConsistentEquality` must be true for two
// types of the same group, because `<` and `==` on them are consistent, and
// false for two types of different groups, which are not comparable with `<`.
using ComparableGroups = std::tuple<
    // Scalars.
    std::tuple<char, unsigned char, short, int, long>,
    std::tuple<int*, const int*>, std::tuple<long*>, std::tuple<Color>,
    std::tuple<Shape>,
    // `Id`s and other types with a `compareThreeWay`.
    std::tuple<Id, IdRef, ConstIdRef>, std::tuple<Strong>,
    // Containers, also nested and of the same template with other elements or
    // another size.
    std::tuple<std::string, std::string_view>, std::tuple<std::wstring>,
    std::tuple<std::vector<int>>, std::tuple<std::vector<long>>,
    std::tuple<std::vector<std::vector<int>>>, std::tuple<std::vector<Id>>,
    std::tuple<std::array<Id, 2>>, std::tuple<std::array<Id, 3>>,
    std::tuple<std::deque<int>>,
    std::tuple<std::vector<std::tuple<Strong, std::string>>>,
    // Pairs and tuples, also nested, empty, and of other sizes.
    std::tuple<std::pair<int, Id>>,
    std::tuple<std::tuple<int, Strong>, std::tuple<long, Strong>>,
    std::tuple<std::tuple<int, std::pair<Id, Strong>>>,
    std::tuple<std::tuple<>>, std::tuple<std::tuple<int>>>;

// Types for which `hasConsistentEquality` must be false with any type, because
// `<` and `==` on them are not consistent (`NaN`, `Weak`), it is unknown
// whether they are (`OnlyLess`), the built-in `<` is no total order (pointers
// to functions), or they have no `<` (`int Strong::*`) or no `==` (`NoEqual`),
// also inside containers, pairs, and tuples.
using Inconsistent =
    std::tuple<double, float, void (*)(), int Strong::*, Weak, OnlyLess,
               NoEqual, std::vector<NoEqual>, std::pair<int, NoEqual>,
               std::vector<OnlyLess>, std::optional<double>,
               std::vector<double>, std::array<Weak, 1>, std::pair<int, double>,
               std::pair<int, Weak>, std::tuple<int, std::pair<Id, double>>>;

// Check `hasConsistentEquality<X, Y>` for each `X` of the tuple `Xs` and each
// `Y` of the tuple `Ys`.
template <typename Xs, typename Ys>
void expectForAllPairs(
    bool expected, ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  forEachTypeInTemplateTypeWithTI(ti<Xs>, [expected](auto x) {
    forEachTypeInTemplateTypeWithTI(ti<Ys>, [expected](auto y) {
      using X = typename decltype(x)::type;
      using Y = typename decltype(y)::type;
      EXPECT_EQ((hasConsistentEquality<X, Y>), expected)
          << typeid(X).name() << " and " << typeid(Y).name();
    });
  });
}
}  // namespace

// Test that `hasConsistentEquality` is true for all pairs of types of the same
// group of `ComparableGroups`, and false for all pairs of different groups and
// all pairs with a type of `Inconsistent`, in both directions.
//
// NOTE: Consistent pairs that the check may not recognize, for example an
// `int` and an `unsigned` in C++20, are in no group, because both results are
// correct for them.
TEST(ConsistentEquality, hasConsistentEqualityForAllPairs) {
  size_t i = 0;
  forEachTypeInTemplateTypeWithTI(ti<ComparableGroups>, [&i](auto group1) {
    using Group1 = typename decltype(group1)::type;
    size_t j = 0;
    forEachTypeInTemplateTypeWithTI(ti<ComparableGroups>, [&](auto group2) {
      using Group2 = typename decltype(group2)::type;
      expectForAllPairs<Group1, Group2>(i == j);
      ++j;
    });
    expectForAllPairs<Group1, Inconsistent>(false);
    expectForAllPairs<Inconsistent, Group1>(false);
    ++i;
  });
  expectForAllPairs<Inconsistent, Inconsistent>(false);
}

// Test that `hasConsistentEquality` is correct for the types that do not fit
// into the groups of `ComparableGroups`, because they are comparable with
// types from several groups.
TEST(ConsistentEquality, hasConsistentEqualityOutsideOfTheGroups) {
  // `void*` is comparable with any pointer to an object.
  EXPECT_TRUE((hasConsistentEquality<void*, void*>));
  EXPECT_TRUE((hasConsistentEquality<void*, int*>));
  EXPECT_TRUE((hasConsistentEquality<long*, void*>));
  EXPECT_FALSE((hasConsistentEquality<void*, long>));
  // `nullptr` has no `<`, also not with a pointer.
  EXPECT_FALSE((hasConsistentEquality<std::nullptr_t, std::nullptr_t>));
  EXPECT_FALSE((hasConsistentEquality<int*, std::nullptr_t>));
  EXPECT_FALSE((hasConsistentEquality<std::nullptr_t, int*>));
  // `a < b` calls the `compareThreeWay` of `AnyCompare`, but `b < a` calls the
  // own `<` of `OwnLess`.
  EXPECT_FALSE((hasConsistentEquality<AnyCompare, OwnLess>));
  EXPECT_FALSE((hasConsistentEquality<OwnLess, AnyCompare>));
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
  // Rows whose elements have a consistent equality, but no `!=` before C++20,
  // so that `ql::ranges::equal` cannot compare them. C++20 derives `!=` from
  // `==`, also with the C++17 backports.
  EXPECT_TRUE((hasConsistentEquality<NoNotEqual, NoNotEqual>));
  EXPECT_EQ((areRowsWithConsistentEquality<std::vector<NoNotEqual>,
                                           std::vector<NoNotEqual>>()),
            __cplusplus >= 202002L);
  // Rows whose elements have a consistent equality in C++20, but no common
  // reference, so that `ql::ranges::equal` cannot compare them.
#ifndef QLEVER_CPP_17
  EXPECT_TRUE((hasConsistentEquality<ComparableWithStrong, Strong>));
#endif
  EXPECT_FALSE((areRowsWithConsistentEquality<std::vector<ComparableWithStrong>,
                                              std::vector<Strong>>()));
}
