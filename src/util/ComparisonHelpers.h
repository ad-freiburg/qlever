// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_COMPARISONHELPERS_H
#define QLEVER_SRC_UTIL_COMPARISONHELPERS_H

#include <functional>
#include <type_traits>

#include "backports/algorithm.h"
#include "util/ConsistentEquality.h"
#include "util/LexicographicLess.h"
#include "util/TypeTraits.h"

namespace ad_utility {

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
// the `lessThan` by which the inputs of a join are sorted, so two elements are
// equal iff neither is smaller than the other. For `<` on elements with a
// consistent `operator==` (see `hasConsistentEquality`), for example `Id`s, and
// for the lexicographic `<` on ranges of such elements, this is done via
// `operator==`, otherwise via `lessThan`.
//
// NOTE 1: Comparing two `Id`s via `operator==` is cheaper than calling `<`
// twice, which needs two comparisons and two branches. GCC only merges them
// into one comparison if `<` is derived from `operator<=>`.
//
// NOTE 2: The returned function holds a reference to `lessThan`, which
// therefore has to outlive it. A temporary `lessThan` is rejected by the
// deleted overload below.
template <typename LessThan>
auto makeEqualityFromLessThan(const LessThan& lessThan) {
  return [&lessThan](const auto& a, const auto& b) -> bool {
    using A = std::decay_t<decltype(a)>;
    using B = std::decay_t<decltype(b)>;
    if constexpr (isLess<LessThan> && hasConsistentEquality<A, B>) {
      return a == b;
    } else if constexpr (isLexicographicLess<LessThan> &&
                         areRowsWithConsistentEquality<A, B>()) {
      return ql::ranges::equal(a, b);
    } else {
      return !lessThan(a, b) && !lessThan(b, a);
    }
  };
}

// A temporary `lessThan` would dangle, see `NOTE 2` above.
template <typename LessThan>
void makeEqualityFromLessThan(const LessThan&&) = delete;

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_COMPARISONHELPERS_H
