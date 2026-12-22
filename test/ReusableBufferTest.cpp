// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <utility>

#include "util/ReusableBuffer.h"

using ad_utility::ReusableBuffer;

// Test that `getAs` reuses the memory for requests that fit into it, and grows
// it for larger requests.
TEST(ReusableBuffer, getAsGrowsAndReuses) {
  // A new buffer holds no memory.
  ReusableBuffer buffer;
  EXPECT_EQ(buffer.numBytes(), 0u);
  EXPECT_TRUE(buffer.getAs<uint64_t>(0).empty());

  // The first request allocates exactly the requested memory.
  auto first = buffer.getAs<uint64_t>(100);
  ASSERT_EQ(first.size(), 100u);
  EXPECT_EQ(buffer.numBytes(), 100 * sizeof(uint64_t));
  first[0] = 42;
  first[99] = 43;

  // A smaller or equally large request reuses the memory (and keeps the
  // content).
  auto second = buffer.getAs<uint64_t>(100);
  EXPECT_EQ(second.data(), first.data());
  EXPECT_EQ(second[0], 42u);
  EXPECT_EQ(second[99], 43u);
  EXPECT_EQ(buffer.getAs<uint8_t>(800).data(),
            reinterpret_cast<uint8_t*>(first.data()));
  auto arrays = buffer.getAs<std::array<uint64_t, 2>>(50);
  EXPECT_EQ(arrays.size(), 50u);
  EXPECT_EQ(buffer.numBytes(), 100 * sizeof(uint64_t));

  // A larger request grows the buffer.
  auto third = buffer.getAs<uint64_t>(1000);
  EXPECT_EQ(third.size(), 1000u);
  EXPECT_EQ(buffer.numBytes(), 1000 * sizeof(uint64_t));

  // After a `release`, the buffer holds no memory.
  buffer.release();
  EXPECT_EQ(buffer.numBytes(), 0u);
}

// Test that a moved-from buffer is empty and can be used again.
TEST(ReusableBuffer, moveLeavesAnEmptyBuffer) {
  // A buffer with 100 bytes, the first of which is set.
  ReusableBuffer buffer;
  auto bytes = buffer.getAs<uint8_t>(100);
  bytes[0] = 42;

  // The move constructor transfers the memory and leaves an empty buffer.
  ReusableBuffer moved{std::move(buffer)};
  EXPECT_EQ(moved.numBytes(), 100u);
  EXPECT_EQ(moved.getAs<uint8_t>(100).data(), bytes.data());
  EXPECT_EQ(moved.getAs<uint8_t>(100)[0], 42);
  EXPECT_EQ(buffer.numBytes(), 0u);

  // The moved-from buffer allocates new memory for the next request.
  auto fresh = buffer.getAs<uint8_t>(50);
  ASSERT_NE(fresh.data(), nullptr);
  EXPECT_NE(fresh.data(), bytes.data());
  fresh[49] = 43;
  EXPECT_EQ(buffer.numBytes(), 50u);

  // The same holds for the move assignment.
  buffer = std::move(moved);
  EXPECT_EQ(buffer.numBytes(), 100u);
  EXPECT_EQ(buffer.getAs<uint8_t>(100).data(), bytes.data());
  EXPECT_EQ(moved.numBytes(), 0u);
  EXPECT_NE(moved.getAs<uint8_t>(10).data(), nullptr);
}
