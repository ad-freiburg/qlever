// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#ifndef QLEVER_SRC_UTIL_COMPARISONHELPERS_H
#define QLEVER_SRC_UTIL_COMPARISONHELPERS_H

#include <functional>
#include <type_traits>

#include "backports/algorithm.h"
#include "backports/three_way_comparison.h"
#include "util/LexicographicLess.h"
#include "util/TypeTraits.h"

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
// `Id` and `IdRef`. In C++17, which has no `operator<=>`, this holds for
// integral types, enums, and types with a `compareThreeWay` that returns a
// `ql::strong_ordering`.
#ifndef QLEVER_CPP_17
template <typename A, typename B>
constexpr bool hasConsistentEquality = requires(const A& a, const B& b) {
  { a <=> b } -> std::same_as<std::strong_ordering>;
};
#else
template <typename A, typename B>
constexpr bool hasConsistentEquality = [] {
  if constexpr (ql::hasAnyCompareThreeWayV<A, B>) {
    return std::is_same_v<decltype(ql::compareThreeWay(
                              std::declval<const A&>(),
                              std::declval<const B&>())),
                          ql::strong_ordering>;
  } else {
    return (std::is_integral_v<A> || std::is_enum_v<A>) &&
           (std::is_integral_v<B> || std::is_enum_v<B>);
  }
}();
#endif

// True iff `A` and `B` are ranges whose elements have a consistent equality
// (see `hasConsistentEquality`).
template <typename A, typename B>
constexpr bool areRowsWithConsistentEquality() {
  if constexpr (ql::ranges::range<const A&> && ql::ranges::range<const B&>) {
    return hasConsistentEquality<ql::ranges::range_value_t<const A&>,
                                 ql::ranges::range_value_t<const B&>>;
  } else {
    return false;
  }
}

// True iff `LessThan` is `<` on single elements.
template <typename LessThan>
constexpr bool isLess =
    isSimilar<LessThan, std::less<>> || isSimilar<LessThan, ql::ranges::less>;

// True iff `LessThan` is the lexicographic `<` on ranges.
template <typename LessThan>
constexpr bool isLexicographicLess =
    isSimilar<LessThan, LexicographicLess> ||
    isSimilar<LessThan, decltype(ql::ranges::lexicographical_compare)>;

// Return a function that checks two elements for equality, consistently with
// `lessThan`, so two elements are equal iff neither is smaller than the other.
// For `<` on elements with a consistent `operator==` (see
// `hasConsistentEquality`), for example `Id`s, and for the lexicographic `<`
// on ranges of such elements, this is done via `operator==`, otherwise via
// `lessThan`.
//
// NOTE: Comparing two `Id`s via `operator==` is cheaper than calling `<` twice,
// which needs two comparisons and two branches. GCC only merges them into one
// comparison if `<` is derived from `operator<=>`.
template <typename LessThan>
auto makeEqualityFromLessThan(const LessThan& lessThan) {
  return [&lessThan](const auto& a, const auto& b) -> bool {
    using A = std::decay_t<decltype(a)>;
    using B = std::decay_t<decltype(b)>;
    // NOTE: The nested `if constexpr` checks the traits only for the matching
    // `lessThan`. For other comparators, `A` and `B` can be rows of an
    // `IdTable`, for which `ql::hasAnyCompareThreeWayV` in C++17 instantiates
    // itself recursively, which is a compile error.
    if constexpr (isLess<LessThan>) {
      if constexpr (hasConsistentEquality<A, B>) {
        return a == b;
      }
    } else if constexpr (isLexicographicLess<LessThan>) {
      if constexpr (areRowsWithConsistentEquality<A, B>()) {
        return ql::ranges::equal(a, b);
      }
    }
    return !lessThan(a, b) && !lessThan(b, a);
  };
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_COMPARISONHELPERS_H
