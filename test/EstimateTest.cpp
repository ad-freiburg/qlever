// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <limits>

#include "util/Estimate.h"

using ad_utility::Estimate;

// Test that the arithmetic of `Estimate` saturates at `Estimate::max()` (and
// subtraction at zero) instead of wrapping around.
TEST(Estimate, arithmeticSaturates) {
  constexpr auto max = std::numeric_limits<uint64_t>::max();

  // Results that fit are exact.
  EXPECT_EQ(Estimate{3} + 4, 7);
  EXPECT_EQ(Estimate{3} * 4, 12);
  EXPECT_EQ(Estimate{12} / 4, 3);
  EXPECT_EQ(Estimate{12} - 4, 8);

  // Results that do not fit saturate. The product of the numbers of geometries
  // of OSM (`1.5 * 10^20`) wrapped around to `2.8 * 10^18` before.
  constexpr uint64_t numGeometries = 12'263'925'132;
  EXPECT_EQ(Estimate{numGeometries} * numGeometries, Estimate::max());
  EXPECT_EQ(Estimate{max - 1} + 2, Estimate::max());
  EXPECT_EQ(Estimate{3} - 4, 0);

  // A saturated estimate stays saturated in sums and products, also with the
  // compound assignment operators.
  auto estimate = Estimate::max();
  estimate += 1;
  EXPECT_EQ(estimate, Estimate::max());
  estimate *= 2;
  EXPECT_EQ(estimate, Estimate::max());
  EXPECT_EQ(estimate.get(), max);
}

// Test the conversions of `Estimate` from and to integers and `double`s.
TEST(Estimate, conversions) {
  // Negative integers become zero.
  EXPECT_EQ(Estimate{-5}, 0);
  EXPECT_EQ(Estimate{5}.toDouble(), 5.0);

  // `fromDouble` rounds down, and saturates at `max()` for values that are too
  // large and at zero for negative values and NaN.
  EXPECT_EQ(Estimate::fromDouble(2.9), 2);
  EXPECT_EQ(Estimate::fromDouble(1e30), Estimate::max());
  EXPECT_EQ(Estimate::fromDouble(-1.0), 0);
  EXPECT_EQ(Estimate::fromDouble(std::numeric_limits<double>::quiet_NaN()), 0);

  // There is no implicit conversion from `double` or to an integer.
  static_assert(!std::is_convertible_v<double, Estimate>);
  static_assert(!std::is_convertible_v<Estimate, uint64_t>);
}
