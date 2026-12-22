// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_MATH_H
#define QLEVER_SRC_UTIL_MATH_H

#include <cstddef>
#include <cstdint>
#include <limits>

#include "util/Exception.h"

namespace ad_utility {

// Return `numerator / denominator`, rounded up. The `denominator` must be
// positive. Unlike the common `(numerator + denominator - 1) / denominator`,
// this cannot overflow.
constexpr size_t ceilDiv(size_t numerator, size_t denominator) {
  AD_CONTRACT_CHECK(denominator > 0);
  return numerator / denominator + (numerator % denominator != 0);
}

// The value at which `multiplyWithSaturation` and `addWithSaturation`
// saturate: a quarter of the largest `uint64_t`, which leaves room for adding
// up several saturated estimates (like `toSaturatedInt` in
// `TransitivePathBase.cpp`).
constexpr uint64_t SATURATED_ESTIMATE =
    std::numeric_limits<uint64_t>::max() / 4;

// Return `a * b`, or `SATURATED_ESTIMATE` if the product is larger than that.
//
// NOTE: A size or cost estimate that wraps around can become arbitrarily small,
// and the query planner then prefers the operation to every reasonable plan.
constexpr uint64_t multiplyWithSaturation(uint64_t a, uint64_t b) {
  constexpr auto max = SATURATED_ESTIMATE;
  return b != 0 && a > max / b ? max : a * b;
}

// Return `a + b`, or `SATURATED_ESTIMATE` if the sum is larger than that.
constexpr uint64_t addWithSaturation(uint64_t a, uint64_t b) {
  constexpr auto max = SATURATED_ESTIMATE;
  return b >= max || a >= max - b ? max : a + b;
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_MATH_H
