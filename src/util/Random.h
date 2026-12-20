// Copyright 2021, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

// Simple interfaces for the random facilities from the STL

#ifndef QLEVER_SRC_UTIL_RANDOM_H
#define QLEVER_SRC_UTIL_RANDOM_H

#include <array>
#include <cstring>
#include <limits>
#include <random>
#include <vector>

#include "backports/algorithm.h"
#include "backports/type_traits.h"
#include "global/TypedIndex.h"

namespace ad_utility {
// The seed type for random number generators.
inline constexpr IndexTag randomSeedTag = "Seed";
using RandomSeed = ad_utility::TypedIndex<unsigned int, randomSeedTag>;

/**
 * A simple and fast Pseudo-Random-Number-Generator called Xoroshiro128+,
 * for details see
 * https://thompsonsed.co.uk/random-number-generators-for-c-performance-tested
 * Limiting the range of the generated numbers is currently not supported.
 * Requires that `Int` is an integral type that fits into 64 bits. If used
 * with a type that does not fulfill this property, the template will not
 * match (because of the std::enable_if) and there will be a compile-time
 * error.
 */
CPP_template(typename Int)(requires std::is_integral_v<Int> &&
                                 (sizeof(Int) <= sizeof(uint64_t)))
class FastRandomIntGenerator {
 public:
  // The interface of a uniform random bit generator, so that the generator can
  // be used with the distributions of the standard library, for example
  // `std::uniform_int_distribution`.
  //
  // NOTE: The standard requires the `result_type` to be unsigned for this, so
  // only use an unsigned `Int` with a distribution.
  using result_type = Int;
  static constexpr Int min() { return std::numeric_limits<Int>::min(); }
  static constexpr Int max() { return std::numeric_limits<Int>::max(); }

  explicit FastRandomIntGenerator(
      RandomSeed seed = RandomSeed::make(std::random_device{}())) {
    // Randomly initialize the shuffleTable
    std::mt19937_64 randomEngine{seed.get()};
    std::uniform_int_distribution<uint64_t> distribution;
    for (auto& el : _shuffleTable) {
      el = distribution(randomEngine);
    }
  }

  // Generate a random number
  Int operator()() {
    uint64_t s1 = _shuffleTable[0];
    uint64_t s0 = _shuffleTable[1];
    uint64_t result = s0 + s1;
    _shuffleTable[0] = s0;
    s1 ^= s1 << 23;
    _shuffleTable[1] = s1 ^ s0 ^ (s1 >> 18) ^ (s0 >> 5);

    // keep the bits.
    // TODO<C++20>: std::bit_cast
    Int convertedResult;
    std::memcpy(&convertedResult, &result, sizeof(Int));
    return convertedResult;
  }

 private:
  std::array<uint64_t, 4> _shuffleTable;
};

/*
 * @brief Create random integers from a given range [min, max].
 * @tparam Int an integral type like int, unsigned int, size_t, etc...
 *
 * This generator is much slower than the FastRandomIntGenerator, but has
 * more flexibility and stronger probabilistic guarantees
 */
template <typename Int, typename = std::enable_if_t<std::is_integral_v<Int>>>
class SlowRandomIntGenerator {
 public:
  explicit SlowRandomIntGenerator(
      Int min = std::numeric_limits<Int>::min(),
      Int max = std::numeric_limits<Int>::max(),
      RandomSeed seed = RandomSeed::make(std::random_device{}()))
      : _randomEngine{seed.get()}, _distribution{min, max} {}

  Int operator()() { return _distribution(_randomEngine); }

 private:
  std::mt19937_64 _randomEngine;
  std::uniform_int_distribution<Int> _distribution;
};

/*
 * @brief Create random doubles from a given range [min, max].
 */
class RandomDoubleGenerator {
 public:
  explicit RandomDoubleGenerator(
      double min = std::numeric_limits<double>::min(),
      double max = std::numeric_limits<double>::max(),
      RandomSeed seed = RandomSeed::make(std::random_device{}()))
      : _randomEngine{seed.get()}, _distribution{min, max} {}

  double operator()() { return _distribution(_randomEngine); }

 private:
  std::mt19937_64 _randomEngine;
  std::uniform_real_distribution<double> _distribution;
};

/// Randomly shuffle range denoted by `[begin, end)`
template <typename RandomIt>
void randomShuffle(RandomIt begin, RandomIt end,
                   RandomSeed seed = RandomSeed::make(std::random_device{}())) {
  std::mt19937 g(seed.get());
  std::shuffle(begin, end, g);
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_RANDOM_H
