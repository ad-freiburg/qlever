// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_LEXICOGRAPHICLESS_H
#define QLEVER_SRC_UTIL_LEXICOGRAPHICLESS_H

#include <cstddef>

#include "backports/algorithm.h"
#include "backports/three_way_comparison.h"
#include "util/CompilerExtensions.h"
#include "util/Exception.h"

namespace ad_utility {

// The lexicographic `<` of two random-access ranges of the same size, for
// example two rows of an `IdTable`. All elements but the last are compared via
// `ql::compareThreeWay`, which stops at the first element that is not equal,
// and the last element via `<`.
//
// NOTE: This is faster than `ql::ranges::lexicographical_compare` for elements
// like `Id`s, for which `<` is cheaper than `<=>`, but `<=>` is cheaper than
// two calls of `<`: `lexicographical_compare` calls `a[i] < b[i]` and
// `b[i] < a[i]` for every element `i` until the first one that differs.
struct LexicographicLess {
  template <typename A, typename B>
  AD_ALWAYS_INLINE constexpr bool operator()(const A& a, const B& b) const {
    const size_t size = ql::ranges::size(a);
    AD_EXPENSIVE_CHECK(size == static_cast<size_t>(ql::ranges::size(b)));
    if (size == 0) {
      return false;
    }
    auto itA = ql::ranges::begin(a);
    auto itB = ql::ranges::begin(b);
    for (size_t i = 0; i + 1 < size; ++i) {
      auto order = ql::compareThreeWay(itA[i], itB[i]);
      if (order != 0) {
        return order < 0;
      }
    }
    return itA[size - 1] < itB[size - 1];
  }
};

inline constexpr LexicographicLess lexicographicLess;

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_LEXICOGRAPHICLESS_H
