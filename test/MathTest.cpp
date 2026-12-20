// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <limits>

#include "util/Math.h"

using ad_utility::addWithSaturation;
using ad_utility::ceilDiv;
using ad_utility::multiplyWithSaturation;
using ad_utility::SATURATED_ESTIMATE;

// Test that `ceilDiv` rounds up, does not overflow for large numerators, and
// rejects a zero denominator.
TEST(Math, ceilDiv) {
  static_assert(ceilDiv(0, 3) == 0);
  static_assert(ceilDiv(1, 3) == 1);
  static_assert(ceilDiv(3, 3) == 1);
  static_assert(ceilDiv(4, 3) == 2);
  static_assert(ceilDiv(7, 1) == 7);
  EXPECT_EQ(ceilDiv(10, 4), 3u);
  EXPECT_EQ(ceilDiv(12, 4), 3u);
  // No overflow for large numerators.
  constexpr size_t max = std::numeric_limits<size_t>::max();
  EXPECT_EQ(ceilDiv(max, 2), max / 2 + 1);
  EXPECT_EQ(ceilDiv(max, max), 1u);
  EXPECT_ANY_THROW(ceilDiv(1, 0));
}

// Test that `multiplyWithSaturation` returns the product if it is at most
// `SATURATED_ESTIMATE`, and `SATURATED_ESTIMATE` otherwise.
TEST(Math, multiplyWithSaturation) {
  static_assert(multiplyWithSaturation(0, 7) == 0);
  static_assert(multiplyWithSaturation(7, 0) == 0);
  static_assert(multiplyWithSaturation(3, 4) == 12);
  static_assert(multiplyWithSaturation(SATURATED_ESTIMATE, 1) ==
                SATURATED_ESTIMATE);
  // 2^32 * 2^32 would wrap around to 0.
  constexpr uint64_t twoToThe32 = uint64_t{1} << 32;
  EXPECT_EQ(multiplyWithSaturation(twoToThe32, twoToThe32), SATURATED_ESTIMATE);
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  EXPECT_EQ(multiplyWithSaturation(max, max), SATURATED_ESTIMATE);
}

// Test that `addWithSaturation` returns the sum if it is at most
// `SATURATED_ESTIMATE`, and `SATURATED_ESTIMATE` otherwise.
TEST(Math, addWithSaturation) {
  static_assert(addWithSaturation(0, 0) == 0);
  static_assert(addWithSaturation(3, 4) == 7);
  static_assert(addWithSaturation(SATURATED_ESTIMATE - 1, 0) ==
                SATURATED_ESTIMATE - 1);
  static_assert(addWithSaturation(SATURATED_ESTIMATE - 1, 1) ==
                SATURATED_ESTIMATE);
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  EXPECT_EQ(addWithSaturation(max, 1), SATURATED_ESTIMATE);
  EXPECT_EQ(addWithSaturation(1, max), SATURATED_ESTIMATE);
  EXPECT_EQ(addWithSaturation(max, max), SATURATED_ESTIMATE);
}
