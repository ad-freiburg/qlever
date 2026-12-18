// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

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

// True iff `a == b` is the same as `!(a < b) && !(b < a)` for an `a` of type
// `A` and a `b` of type `B`. This holds if `a <=> b` is a `strong_ordering`,
// for example for integers, strings, `Id`s, and pairs of them, but not if it is
// only a `partial_ordering`, for example for floating points and pairs with a
// floating point (`NaN` is neither smaller, greater, nor equal).
//
// NOTE: This checks the result of `<=>` and not
// `std::three_way_comparable_with`, because the latter also requires a
// `std::common_reference` of `A` and `B`, which libstdc++ does not find for
// `Id` and `IdRef`. `QLEVER_CPP_17` is also defined for C++20 builds with the
// C++17 backports, where the comparison macros of QLever define
// `compareThreeWay` instead of `operator<=>`.
#ifndef QLEVER_CPP_17
template <typename A, typename B>
constexpr bool hasConsistentEquality = requires(const A& a, const B& b) {
  { a <=> b } -> std::same_as<std::strong_ordering>;
};
#else
namespace detail {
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

// True iff `T` is an integer, an enum, or a pointer, for which the built-in
// `<` is a total order (unlike for floating points).
template <typename T>
constexpr bool isTotallyOrderedScalar =
    std::is_integral_v<T> || std::is_enum_v<T> || std::is_pointer_v<T>;

// True iff `A` and `B` are such scalars and `<` on an `A` and a `B` compiles,
// which is not the case, for example, for an `int*` and a `long`, two
// different pointer types, or an `enum class` and an `int`.
template <typename A, typename B>
constexpr bool areTotallyOrderedScalars =
    isTotallyOrderedScalar<A> && isTotallyOrderedScalar<B> &&
    ql::concepts::totally_ordered_with<A, B>;

// True iff `T` is a standard container whose `<` is lexicographic.
template <typename T>
constexpr bool isLexicographicContainer =
    isArray<T> ||
    similarToAnyInstantiationOf<T, std::vector, std::deque, std::basic_string,
                                std::basic_string_view>;

// True iff `T` is a `std::pair` or a `std::tuple`.
template <typename T>
constexpr bool isPairOrTuple =
    similarToAnyInstantiationOf<T, std::pair, std::tuple>;

template <typename A, typename B>
constexpr bool hasConsistentEqualityImpl();

// True iff each element of the tuple `A` has a consistent equality with the
// element of the tuple `B` at the same position.
template <typename A, typename B, size_t... Is>
constexpr bool tupleElementsHaveConsistentEquality(std::index_sequence<Is...>) {
  return (hasConsistentEqualityImpl<std::tuple_element_t<Is, A>,
                                    std::tuple_element_t<Is, B>>() &&
          ...);
}

// The C++17 version of `hasConsistentEquality`: true for the types above, and
// recursively for containers, pairs, and tuples of them.
template <typename A, typename B>
constexpr bool hasConsistentEqualityImpl() {
  if constexpr (isLexicographicContainer<A> && isLexicographicContainer<B>) {
    return hasConsistentEqualityImpl<typename A::value_type,
                                     typename B::value_type>();
  } else if constexpr (isPairOrTuple<A> && isPairOrTuple<B>) {
    if constexpr (std::tuple_size_v<A> != std::tuple_size_v<B>) {
      return false;
    } else {
      return tupleElementsHaveConsistentEquality<A, B>(
          std::make_index_sequence<std::tuple_size_v<A>>{});
    }
  } else {
    // NOTE: The member `compareThreeWay` of `IdReadMixin` is a template with
    // a declared return type, so `HasStrongMemberCompare<Id, B>` holds for any
    // `B`. Requiring it in both directions rules out a `B` that is not an `Id`.
    return areTotallyOrderedScalars<A, B> ||
           (HasStrongMemberCompare<A, B> && HasStrongMemberCompare<B, A>);
  }
}
}  // namespace detail

template <typename A, typename B>
constexpr bool hasConsistentEquality =
    detail::hasConsistentEqualityImpl<A, B>();
#endif

// True iff `A` and `B` are ranges whose elements have a consistent equality
// (see `hasConsistentEquality`), for example the rows of an `IdTable`.
template <typename A, typename B>
constexpr bool areRowsWithConsistentEquality() {
  if constexpr (ql::ranges::range<const A&> && ql::ranges::range<const B&>) {
    return hasConsistentEquality<ql::ranges::range_value_t<const A&>,
                                 ql::ranges::range_value_t<const B&>>;
  } else {
    return false;
  }
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_CONSISTENTEQUALITY_H
