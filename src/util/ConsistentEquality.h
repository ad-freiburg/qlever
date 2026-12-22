// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_CONSISTENTEQUALITY_H
#define QLEVER_SRC_UTIL_CONSISTENTEQUALITY_H

#include <type_traits>

#include "backports/algorithm.h"
#include "backports/concepts.h"
#include "backports/three_way_comparison.h"
#include "util/TypeTraits.h"

#ifdef QLEVER_CPP_17
#include <array>
#include <deque>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>
#endif

namespace ad_utility {

// True only if `a == b` compiles and is the same as `!(a < b) && !(b < a)` for
// each `a` of type `A` and each `b` of type `B`, so that `a == b` can replace
// the two calls of `<`. This holds if `a <=> b` is a `strong_ordering`, for
// example for integers, strings, `Id`s, and pairs of them, but not if it is
// only a `partial_ordering`, for example for floating points and pairs with a
// floating point (`NaN` is neither smaller, greater, nor equal). For types
// that are not comparable with `<` and `==`, it is false.
//
// NOTE 1: A false only costs the faster `==`, so the check may be false for
// consistent types that it does not recognize, for example in C++20 for an
// `int` and an `unsigned` (`<=>` is ill-formed), and in C++17 for a
// `std::string` and a `const char*` or for a `std::optional<int>`.
//
// NOTE 2: For a type with a `<=>` or a `compareThreeWay`, the check relies on
// `<` and `==` being defined by it, as with the comparison macros of QLever.
//
// NOTE 3: This checks the result of `<=>` and not
// `std::three_way_comparable_with`, because the latter also requires a
// `std::common_reference` of `A` and `B`, which libstdc++ does not find for
// `Id` and `IdRef`. `QLEVER_CPP_17` is also defined for C++20 builds with the
// C++17 backports, where the comparison macros of QLever define
// `compareThreeWay` instead of `operator<=>`.
#ifndef QLEVER_CPP_17
template <typename A, typename B>
constexpr bool hasConsistentEquality = requires(const A& a, const B& b) {
  { a <=> b } -> std::same_as<std::strong_ordering>;
  { a == b } -> std::convertible_to<bool>;
};

#else
namespace detail {
// True iff `a < b`, `b < a`, and `a == b` compile for an `A` and a `B`. This is
// not the case, for example, for an `Id` and a `double`, an `int*` and a
// `long`, an `enum class` and an `int`, a `std::vector<int>` and a
// `std::deque<int>`, or a type without `==`.
template <typename A, typename B>
CPP_requires(comparableRequires,
             requires(const A& a, const B& b)(a < b, b < a, a == b));
template <typename A, typename B>
CPP_concept AreComparable = CPP_requires_ref(comparableRequires, A, B);

// True iff `A` and `B` are integers, enums, or pointers to an object or
// `void`, for which the built-in `<` is a total order and the built-in `==` is
// the identity (unlike for floating points and pointers to functions).
template <typename T>
constexpr bool isTotallyOrderedScalar =
    std::is_integral_v<T> || std::is_enum_v<T> ||
    (std::is_pointer_v<T> && !std::is_function_v<std::remove_pointer_t<T>>);
template <typename A, typename B>
constexpr bool areTotallyOrderedScalars =
    isTotallyOrderedScalar<A> && isTotallyOrderedScalar<B>;

// True iff `a.compareThreeWay(b)` returns a `ql::strong_ordering`, for example
// for `Id`s.
template <typename A, typename B>
CPP_requires(strongMemberCompareRequires,
             requires(const A& a, const B& b)(
                 ::concepts::requires_<ql::concepts::same_as<
                     decltype(a.compareThreeWay(b)), ql::strong_ordering>>));
template <typename A, typename B>
CPP_concept HasStrongMemberCompare =
    CPP_requires_ref(strongMemberCompareRequires, A, B);

// True iff both `a < b` and `b < a` call a `compareThreeWay` that returns a
// `ql::strong_ordering`.
//
// NOTE: One direction is not enough, because `b < a` may call an own `<` of
// `B`. Also, the member `compareThreeWay` of `IdReadMixin` is a template, so
// `HasStrongMemberCompare<Id, B>` holds for any `B`.
template <typename A, typename B>
constexpr bool haveStrongMemberCompares =
    HasStrongMemberCompare<A, B> && HasStrongMemberCompare<B, A>;

// True iff `A` and `B` are standard containers, whose `<` is lexicographic
// and whose `==` compares the elements, so that they are consistent iff their
// elements are.
template <typename T>
constexpr bool isLexicographicContainer =
    isArray<T> ||
    similarToAnyInstantiationOf<T, std::vector, std::deque, std::basic_string,
                                std::basic_string_view>;
template <typename A, typename B>
constexpr bool areLexicographicContainers =
    isLexicographicContainer<A> && isLexicographicContainer<B>;

// True iff `A` and `B` are pairs or tuples, which, like the containers above,
// are consistent iff their elements are.
template <typename T>
constexpr bool isPairOrTuple =
    similarToAnyInstantiationOf<T, std::pair, std::tuple>;
template <typename A, typename B>
constexpr bool arePairsOrTuples = isPairOrTuple<A> && isPairOrTuple<B>;

template <typename A, typename B>
constexpr bool hasConsistentEqualityImpl();

// True iff the pairs or tuples `A` and `B` have the same size, and each
// element of `A` has a consistent equality with the element of `B` at the same
// position.
//
// NOTE: The size is checked here, because the `<` of `std::tuple` compiles
// for tuples of different sizes and only fails in its body.
template <typename A, typename B, size_t... Is>
constexpr bool tupleElementsHaveConsistentEquality(std::index_sequence<Is...>) {
  return (hasConsistentEqualityImpl<std::tuple_element_t<Is, A>,
                                    std::tuple_element_t<Is, B>>() &&
          ...);
}
template <typename A, typename B>
constexpr bool tuplesHaveConsistentEquality() {
  if constexpr (std::tuple_size_v<A> != std::tuple_size_v<B>) {
    return false;
  } else {
    return tupleElementsHaveConsistentEquality<A, B>(
        std::make_index_sequence<std::tuple_size_v<A>>{});
  }
}

// The C++17 version of `hasConsistentEquality`: true iff `A` and `B` are
// comparable, and they are scalars or types with a strong `compareThreeWay`,
// or containers, pairs, or tuples of such types.
//
// NOTE: `AreComparable` is checked last, only for types whose kind and
// elements already fit. Otherwise, GCC 9 fails on elements without `==`,
// because it instantiates the body of the `constexpr` `==` of `std::pair`
// already when it checks whether `a == b` compiles, and Clang warns about `<`
// on pointers to functions.
template <typename A, typename B>
constexpr bool hasConsistentEqualityImpl() {
  if constexpr (areLexicographicContainers<A, B>) {
    if constexpr (!hasConsistentEqualityImpl<typename A::value_type,
                                             typename B::value_type>()) {
      return false;
    } else {
      return AreComparable<A, B>;
    }
  } else if constexpr (arePairsOrTuples<A, B>) {
    if constexpr (!tuplesHaveConsistentEquality<A, B>()) {
      return false;
    } else {
      return AreComparable<A, B>;
    }
  } else if constexpr (!areTotallyOrderedScalars<A, B> &&
                       !haveStrongMemberCompares<A, B>) {
    return false;
  } else {
    return AreComparable<A, B>;
  }
}
}  // namespace detail

template <typename A, typename B>
constexpr bool hasConsistentEquality =
    detail::hasConsistentEqualityImpl<A, B>();
#endif

// True iff `A` and `B` are ranges whose elements have a consistent equality
// (see `hasConsistentEquality`), for example the rows of an `IdTable`, and
// `ql::ranges::equal` can compare them.
//
// NOTE: `ql::ranges::equal` compares the elements via `ql::ranges::equal_to`,
// which also needs `!=` in both directions.
template <typename A, typename B>
constexpr bool areRowsWithConsistentEquality() {
  if constexpr (ql::ranges::range<const A&> && ql::ranges::range<const B&>) {
    return hasConsistentEquality<ql::ranges::range_value_t<const A&>,
                                 ql::ranges::range_value_t<const B&>> &&
           ql::concepts::equality_comparable_with<
               ql::ranges::range_reference_t<const A&>,
               ql::ranges::range_reference_t<const B&>>;
  } else {
    return false;
  }
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_CONSISTENTEQUALITY_H
