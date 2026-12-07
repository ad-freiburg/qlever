// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <cstdint>

#include "engine/idTable/rowMajorSort/Buffers.h"

using ad_utility::rowMajorSort::Buffers;

// Test that `numBytes` is the sum over both buffers and that `release` frees
// both of them.
TEST(Buffers, numBytesAndRelease) {
  Buffers buffers;
  EXPECT_EQ(buffers.numBytes(), 0u);
  buffers.keys_.getAs<uint64_t>(10);
  buffers.columnBuffer_.getAs<uint64_t>(20);
  EXPECT_EQ(buffers.numBytes(), 30 * sizeof(uint64_t));
  buffers.release();
  EXPECT_EQ(buffers.numBytes(), 0u);
  EXPECT_EQ(buffers.keys_.numBytes(), 0u);
  EXPECT_EQ(buffers.columnBuffer_.numBytes(), 0u);
}
