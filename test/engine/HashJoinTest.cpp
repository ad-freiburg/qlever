// Copyright 2026 The QLever Authors, in particular:

// 2026 Mark Veser (mark.veser87@gmail.com)

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "../util/AllocatorTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "engine/HashJoin.h"

namespace ad_utility {

// _____________________________________________________________________________
TEST(HashJoin, saltBits) {
  static_assert(HashJoin::getSaltBits(0xFFFF'FFFF'FFFF'FFFF) ==
                0xFFFF'0000'0000'0000);
  static_assert(HashJoin::getSaltBits(0xFFFF'0000'0000'0000) ==
                0xFFFF'0000'0000'0000);
  static_assert(HashJoin::getSaltBits(0x7FFF'FFFF'FFFF'FFFF) ==
                0x7FFF'0000'0000'0000);
  static_assert(HashJoin::getSaltBits(0x7FFF'0000'0000'0000) ==
                0x7FFF'0000'0000'0000);
  static_assert(HashJoin::getSaltBits(0x0000'FFFF'FFFF'FFFF) ==
                0x0000'0000'0000'0000);
}

// _____________________________________________________________________________
TEST(HashJoin, radixBits) {
  HashJoin join = HashJoin(1, testing::makeAllocator());
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.setNumRadixBits(3),
      ::testing::HasSubstr(
          "numRadixBits must be at most 12 and larger than 4, but was 3"));
  EXPECT_EQ(join.getRadixBits(0xFFFF'FFFF'FFFF'FFFF), 0b1111);
  EXPECT_EQ(join.getRadixBits(0xFFFF'F000'0000'0000), 0b1111);
  EXPECT_EQ(join.getRadixBits(0xFFFF'0000'0000'0000), 0b0000);
  EXPECT_EQ(join.getRadixBits(0xFFFF'0FFF'FFFF'FFFF), 0b0000);
  EXPECT_EQ(join.getRadixBits(0xFFFF'7FFF'FFFF'FFFF), 0b0111);
  join.setNumRadixBits(8);
  EXPECT_EQ(join.getRadixBits(0xFFFF'FFFF'FFFF'FFFF), 0b1111'1111);
  EXPECT_EQ(join.getRadixBits(0xFFFF'F000'0000'0000), 0b1111'0000);
  EXPECT_EQ(join.getRadixBits(0xFFFF'FF00'0000'0000), 0b1111'1111);
  EXPECT_EQ(join.getRadixBits(0xFFFF'7FFF'FFFF'FFFF), 0b0111'1111);
  EXPECT_EQ(join.getRadixBits(0xFFFF'7000'0000'0000), 0b0111'0000);
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.setNumRadixBits(13),
      ::testing::HasSubstr("numRadixBits must be at most 12 and larger "
                           "than 8, but was 13"));
  join.setNumRadixBits(12);
  EXPECT_EQ(join.getRadixBits(0xFFFF'FFFF'FFFF'FFFF), 0b1111'1111'1111);
}

// _____________________________________________________________________________
TEST(HashJoin, bucketBits) {
  HashJoin join = HashJoin(1, testing::makeAllocator());
  join.setNumBucketBits(4);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFFF), 0b1111);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFF0), 0b0000);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFF7), 0b0111);
  join.setNumBucketBits(8);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFFF), 0b1111'1111);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FF00), 0b0000'0000);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFF7), 0b1111'0111);
  join.setNumBucketBits(16);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFFF), 0b1111'1111'1111'1111);
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.setNumBucketBits(45),
      ::testing::HasSubstr("numBucketBits would overlap with radix bits."));
  join.setNumBucketBits(44);
  EXPECT_EQ(join.getBucketBits(0xFFFF'FFFF'FFFF'FFFF), 0xFFF'FFFF'FFFF);
}

// _____________________________________________________________________________
TEST(HashJoin, constructor) {
  HashJoin join = HashJoin(1, testing::makeAllocator());
  EXPECT_EQ(join.partitions_.size(), 16);
  for (const auto& partition : join.partitions_) {
    EXPECT_EQ(partition.size(), 0);
    EXPECT_EQ(partition.numColumns(), 2);
  }
}

// _____________________________________________________________________________
TEST(HashJoin, constructorRequiresColumns) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      HashJoin(0, testing::makeAllocator()),
      ::testing::HasSubstr("HashJoin requires at least one column"));
}

}  // namespace ad_utility
