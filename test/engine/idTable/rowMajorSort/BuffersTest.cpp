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
#include "util/sampleSort/SampleSort.h"

using ad_utility::rowMajorSort::Buffers;

// Test that `numBytes` is the sum over all three buffers and that `release`
// frees all of them.
TEST(Buffers, numBytesAndRelease) {
  using ad_utility::sampleSort::BucketIndex;
  Buffers buffers;
  EXPECT_EQ(buffers.numBytes(), 0u);
  buffers.keys_.getAs<uint64_t>(10);
  buffers.scratch_.getAs<uint64_t>(20);
  buffers.buckets_.getAs<BucketIndex>(30);
  EXPECT_EQ(buffers.numBytes(),
            (10 + 20) * sizeof(uint64_t) + 30 * sizeof(BucketIndex));
  buffers.release();
  EXPECT_EQ(buffers.numBytes(), 0u);
  EXPECT_EQ(buffers.keys_.numBytes(), 0u);
  EXPECT_EQ(buffers.scratch_.numBytes(), 0u);
  EXPECT_EQ(buffers.buckets_.numBytes(), 0u);
}
