// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#ifndef QLEVER_SRC_UTIL_IDCOMPARISONHELPERS_H
#define QLEVER_SRC_UTIL_IDCOMPARISONHELPERS_H

#include <functional>
#include <type_traits>

#include "backports/algorithm.h"
#include "global/Id.h"
#include "util/LexicographicLess.h"
#include "util/TypeTraits.h"

namespace ad_utility {

// True iff `T` is an `Id` or a row of `Id`s, for which `operator==` is
// consistent with `operator<`.
template <typename T>
constexpr bool isIdLike = std::is_convertible_v<const T&, Id>;

template <typename T>
constexpr bool isRowOfIds() {
  if constexpr (ql::ranges::range<const T&>) {
    return isIdLike<std::decay_t<ql::ranges::range_reference_t<const T&>>>;
  } else {
    return false;
  }
}

// True iff `LessThan` is the `<` of the engine on single elements.
template <typename LessThan>
constexpr bool isLess =
    isSimilar<LessThan, std::less<>> || isSimilar<LessThan, ql::ranges::less>;

// True iff `LessThan` is the lexicographic `<` of the engine on rows.
template <typename LessThan>
constexpr bool isLexicographicLess =
    isSimilar<LessThan, LexicographicLess> ||
    isSimilar<LessThan, decltype(ql::ranges::lexicographical_compare)>;

// Return a function that checks two elements for equality, consistently with
// the `lessThan` by which the inputs of a join are sorted, so two elements are
// equal iff neither is smaller than the other. For the comparators of the
// engine (`<` on `Id`s and the lexicographic `<` on rows of `Id`s), this is
// done via `operator==` of the `Id`s, otherwise via `lessThan`.
//
// NOTE: Comparing two `Id`s via `operator==` is cheaper than calling `<` twice,
// which needs two comparisons and two branches. GCC only merges them into one
// comparison if `<` is derived from `operator<=>`.
template <typename LessThan>
auto makeEqualityFromLessThan(const LessThan& lessThan) {
  return [&lessThan](const auto& a, const auto& b) -> bool {
    using A = std::decay_t<decltype(a)>;
    using B = std::decay_t<decltype(b)>;
    if constexpr (isLess<LessThan> && isIdLike<A> && isIdLike<B>) {
      return a == b;
    } else if constexpr (isLexicographicLess<LessThan> && isRowOfIds<A>() &&
                         isRowOfIds<B>()) {
      return ql::ranges::equal(a, b);
    } else {
      return !lessThan(a, b) && !lessThan(b, a);
    }
  };
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_IDCOMPARISONHELPERS_H
