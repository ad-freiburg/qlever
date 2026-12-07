// Copyright 2026 The QLever Authors, in particular:

// 2026 Mark Veser (mark.veser87@gmail.com)

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "../util/AllocatorTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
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

// _____________________________________________________________________________
TEST(HashJoin, addBuildChunkNumColumns) {
  LocalVocab vocab = testing::makeLocalVocab();
  VectorTable table{{{1, 1}}};
  IdTable buildChunk = makeIdTableFromVector(table);
  HashJoin join = HashJoin(1, testing::makeAllocator());
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.addBuildChunk(buildChunk.asStaticView<0>(), vocab),
      ::testing::HasSubstr("same number of columns as the partitions, "));
  for (const auto& partition : join.partitions_) {
    EXPECT_EQ(partition.size(), 0);
    EXPECT_EQ(partition.numColumns(), 2);
  }
  HashJoin join2 = HashJoin(3, testing::makeAllocator());
  AD_EXPECT_THROW_WITH_MESSAGE(
      join2.addBuildChunk(buildChunk.asStaticView<0>(), vocab),
      ::testing::HasSubstr("same number of columns as the partitions, "));
  for (const auto& partition : join2.partitions_) {
    EXPECT_EQ(partition.size(), 0);
    EXPECT_EQ(partition.numColumns(), 4);
  }
  HashJoin join3 = HashJoin(2, testing::makeAllocator());
  EXPECT_NO_THROW(join3.addBuildChunk(buildChunk.asStaticView<0>(), vocab));
  size_t totalEntries = 0;
  for (const auto& partition : join3.partitions_) {
    totalEntries += partition.size();
    EXPECT_EQ(partition.numColumns(), 3);
  }
  EXPECT_EQ(totalEntries, 1);
}

// _____________________________________________________________________________
TEST(HashJoin, addBuildChunkUndefValues) {
  LocalVocab vocab = testing::makeLocalVocab();
  auto U = Id::makeUndefined();
  VectorTable table1{{{U, 1}}};
  IdTable buildChunk1 = makeIdTableFromVector(table1);
  HashJoin join = HashJoin(2, testing::makeAllocator());
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.addBuildChunk(buildChunk1.asStaticView<0>(), vocab),
      ::testing::HasSubstr("UNDEF values not supported in the join"));
  for (const auto& partition : join.partitions_) {
    EXPECT_EQ(partition.size(), 0);
    EXPECT_EQ(partition.numColumns(), 3);
  }
  VectorTable table2{{{1, U}}};
  IdTable buildChunk2 = makeIdTableFromVector(table2);
  EXPECT_NO_THROW(join.addBuildChunk(buildChunk2.asStaticView<0>(), vocab));
}

// _____________________________________________________________________________
TEST(HashJoin, addBuildChunkEmpty) {
  LocalVocab vocab = testing::makeLocalVocab();
  IdTable buildChunk{2, testing::makeAllocator()};
  HashJoin join = HashJoin(buildChunk.numColumns(), testing::makeAllocator());
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.addBuildChunk(buildChunk.asStaticView<0>(), vocab),
      ::testing::HasSubstr("Empty buildChunk not supported"));
}

// _____________________________________________________________________________
TEST(HashJoin, addBuildChunk) {
  LocalVocab vocab = testing::makeLocalVocab();
  VectorTable table{{{1, 1}, {1, 2}, {1, 3}, {2, 1}, {2, 2}, {3, 1}}};
  IdTable buildChunk = makeIdTableFromVector(table);
  HashJoin join = HashJoin(buildChunk.numColumns(), testing::makeAllocator());
  EXPECT_NO_THROW(join.addBuildChunk(buildChunk.asStaticView<0>(), vocab));
  size_t totalEntries = 0;
  for (const auto& partition : join.partitions_) {
    totalEntries += partition.size();
  }
  EXPECT_EQ(totalEntries, 6);
  // Next row to check in each partition; rows keep the order of the chunk.
  std::vector<size_t> nextRowInPartition(join.partitions_.size(), 0);
  for (const auto& row : buildChunk) {
    uint64_t hash = join.hashKey(row[0]);
    size_t partitionIdx = join.getRadixBits(hash);
    auto rowIdx = nextRowInPartition[partitionIdx];
    EXPECT_EQ(join.partitions_[partitionIdx].at(rowIdx)[0].getBits(), hash);
    for (size_t i = 0; i < row.size(); ++i) {
      EXPECT_EQ(join.partitions_[partitionIdx].at(rowIdx)[i + 1], row[i]);
    }
    ++nextRowInPartition[partitionIdx];
  }
}

// _____________________________________________________________________________
TEST(HashJoin, addBuildChunkWithLocalVocab) {
  const auto& context = testing::getQec()->getLocalVocabContext();
  auto iri = triple_component::Iri::fromIriref("<foo>");
  LocalVocabEntry lve1 = testing::localVocabEntry(iri, context);
  LocalVocabEntry lve2 = testing::localVocabEntry(iri, context);
  auto LVID = [](const LocalVocabEntry& lve, LocalVocab& lv) {
    return Id::makeFromLocalVocabIndex(lv.getIndexAndAddIfNotContained(lve));
  };
  HashJoin join = HashJoin(1, testing::makeAllocator());
  uint64_t hash = 0;
  {
    LocalVocab localVocab1 = testing::makeLocalVocab();
    LocalVocab localVocab2 = testing::makeLocalVocab();
    Id id1 = LVID(lve1, localVocab1);
    Id id2 = LVID(lve2, localVocab2);
    // Premise of this test: the same word from two different `LocalVocab`s
    // gives two `Id`s with different bits that are still equal via
    // `operator==`. Only then does the test show that `HashJoin` hashes by word
    // and not by bits.
    EXPECT_EQ(id1, id2);
    EXPECT_NE(id1.getBits(), id2.getBits());
    IdTable buildChunk1 = makeIdTableFromVector(VectorTable{{{id1}}});
    IdTable buildChunk2 = makeIdTableFromVector(VectorTable{{{id2}}});
    join.addBuildChunk(buildChunk1.asStaticView<0>(), localVocab1);
    join.addBuildChunk(buildChunk2.asStaticView<0>(), localVocab2);
    hash = join.hashKey(id1);
  }
  // The chunks and their `LocalVocab`s are destroyed now. The `Id`s in the
  // partitions must still be valid, because `join` has merged the vocabs.
  size_t totalRows = 0;
  for (const auto& partition : join.partitions_) {
    totalRows += partition.size();
  }
  EXPECT_EQ(totalRows, 2);
  const auto& partition = join.partitions_[join.getRadixBits(hash)];
  EXPECT_EQ(partition.size(), 2);
  // // The chunks and their `LocalVocab`s are destroyed now. The `Id`s in the
  // partitions must still be valid, because `join` has merged the vocabs.
  EXPECT_EQ(partition.at(0)[0].getBits(), hash);
  EXPECT_EQ(partition.at(1)[0].getBits(), hash);
  // `operator==` reads the words, so this only works if `join.localVocab_`
  // keeps them alive.
  EXPECT_EQ(partition.at(0)[1], partition.at(1)[1]);
  EXPECT_THAT(join.localVocab_.getAllWordsForTesting(),
              ::testing::Contains(lve1));
}

}  // namespace ad_utility
