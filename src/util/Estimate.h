// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_ESTIMATE_H
#define QLEVER_SRC_UTIL_ESTIMATE_H

#include <cstdint>
#include <limits>
#include <ostream>
#include <type_traits>

#include "backports/concepts.h"
#include "backports/three_way_comparison.h"

namespace ad_utility {

// A size or cost estimate of an `Operation`. Its arithmetic saturates at
// `Estimate::max()` (and subtraction at zero) instead of wrapping around.
//
// NOTE: An estimate that wraps around can become arbitrarily small. The query
// planner then prefers a plan with a huge result (for example, a `SpatialJoin`
// of all geometries of OSM with themselves) to every reasonable plan. Once an
// estimate is `max()`, it stays `max()` in every sum and product (with a
// nonzero factor), so parents cannot wrap it around either.
class Estimate {
 private:
  uint64_t value_ = 0;

 public:
  constexpr Estimate() = default;

  // Implicit conversion from integers, so that estimates can be returned and
  // combined with integers as before. Negative integers become zero.
  //
  // NOTE: There is deliberately no conversion from floating-point numbers
  // (which would silently truncate) and no implicit conversion back to an
  // integer (which would make the arithmetic wrap around again). Use
  // `fromDouble` and `get` for these.
  CPP_template(typename T)(requires ql::concepts::integral<T>)
  constexpr Estimate(T value)
      : value_{value < 0 ? uint64_t{0} : static_cast<uint64_t>(value)} {}

  // Round `value` down to an `Estimate`, saturating at `max()` for values that
  // are too large and at zero for negative values and NaN.
  static constexpr Estimate fromDouble(double value) {
    // `2^64` is exactly representable as a `double`, whereas `2^64 - 1` is not.
    constexpr double maxPlusOne = 18446744073709551616.0;
    if (!(value > 0)) {
      return Estimate{};
    }
    return value >= maxPlusOne ? max() : Estimate{static_cast<uint64_t>(value)};
  }

  static constexpr Estimate max() {
    return Estimate{std::numeric_limits<uint64_t>::max()};
  }

  // The estimate as an integer or as a `double`.
  constexpr uint64_t get() const { return value_; }
  constexpr double toDouble() const { return static_cast<double>(value_); }

  // Saturating arithmetic.
  friend constexpr Estimate operator+(Estimate a, Estimate b) {
    uint64_t result;
    return __builtin_add_overflow(a.value_, b.value_, &result)
               ? max()
               : Estimate{result};
  }
  friend constexpr Estimate operator*(Estimate a, Estimate b) {
    uint64_t result;
    return __builtin_mul_overflow(a.value_, b.value_, &result)
               ? max()
               : Estimate{result};
  }
  friend constexpr Estimate operator-(Estimate a, Estimate b) {
    return a.value_ < b.value_ ? Estimate{} : Estimate{a.value_ - b.value_};
  }
  friend constexpr Estimate operator/(Estimate a, Estimate b) {
    return Estimate{a.value_ / b.value_};
  }
  constexpr Estimate& operator+=(Estimate other) {
    return *this = *this + other;
  }
  constexpr Estimate& operator*=(Estimate other) {
    return *this = *this * other;
  }

  QL_DEFINE_DEFAULTED_THREEWAY_OPERATOR_CONSTEXPR(Estimate, value_)

  friend std::ostream& operator<<(std::ostream& os, Estimate estimate) {
    return os << estimate.value_;
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_ESTIMATE_H
