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

#include "engine/idTable/bitwiseKeySort/Buffers.h"

using ad_utility::BitwiseKeySortBuffers;
using ad_utility::bitwiseKeySort::ReusableBuffer;

// _____________________________________________________________________________
TEST(ReusableBuffer, getAsGrowsAndReuses) {
  ReusableBuffer buffer;
  EXPECT_EQ(buffer.numBytes(), 0u);
  EXPECT_TRUE(buffer.getAs<uint64_t>(0).empty());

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

  buffer.release();
  EXPECT_EQ(buffer.numBytes(), 0u);
}

// _____________________________________________________________________________
TEST(BitwiseKeySortBuffers, numBytesAndRelease) {
  BitwiseKeySortBuffers buffers;
  EXPECT_EQ(buffers.numBytes(), 0u);
  buffers.keys_.getAs<uint64_t>(10);
  buffers.scratch_.getAs<uint64_t>(20);
  buffers.buckets_.getAs<uint8_t>(30);
  EXPECT_EQ(buffers.numBytes(), 30 * sizeof(uint64_t) + 30);
  buffers.release();
  EXPECT_EQ(buffers.numBytes(), 0u);
  EXPECT_EQ(buffers.keys_.numBytes(), 0u);
  EXPECT_EQ(buffers.scratch_.numBytes(), 0u);
  EXPECT_EQ(buffers.buckets_.numBytes(), 0u);
}
