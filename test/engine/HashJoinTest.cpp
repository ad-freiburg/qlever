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
#include "backports/algorithm.h"
#include "engine/HashJoin.h"
#include "global/Id.h"
#include "util/Algorithm.h"

namespace ad_utility {

namespace {
// Add word to localVocab (if not contained) and return its Id. The Id is only
// valid as long as localVocab lives.
Id addWordAndGetId(const LocalVocabEntry& lve, LocalVocab& lv) {
  return Id::makeFromLocalVocabIndex(lv.getIndexAndAddIfNotContained(lve));
}
// Build rows shared by the tests `buildHashTable` and `findSlot`.
// The hashes are chosen by hand to control where each row is inserted: the
// first 4 hexes are the salt, the next hex the partition. 8 rows lead to
// 16 slots, so the last hex digit is the start slot. The rows are ordered by
// partition, so row `i` has the global row number `i + 1`.
const std::vector<int> testKeys = {22, 22, 22, 1255, 9, 6, 4, 72};
const std::vector<uint64_t> testHashes = {
    0xFFFF'0000'0000'000F, 0xFFFF'0000'0000'000F, 0xFFFF'0000'0000'000F,
    0x1111'1000'0000'000F, 0x1234'A000'0000'0005, 0xF234'B000'0000'0005,
    0xEEA4'C000'0000'0009, 0xEEA4'D000'0000'0009};
const size_t numTestRows = testKeys.size();
}  // namespace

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
      ::testing::HasSubstr("numBucketBits must be at most"));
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
  HashJoin join = HashJoin(1, testing::makeAllocator());
  uint64_t hash = 0;
  {
    LocalVocab localVocab1 = testing::makeLocalVocab();
    LocalVocab localVocab2 = testing::makeLocalVocab();
    Id id1 = addWordAndGetId(lve1, localVocab1);
    Id id2 = addWordAndGetId(lve2, localVocab2);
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
  EXPECT_EQ(partition.at(0)[0].getBits(), hash);
  EXPECT_EQ(partition.at(1)[0].getBits(), hash);
  // `operator==` reads the words, so this only works if `join.localVocab_`
  // keeps them alive.
  EXPECT_EQ(partition.at(0)[1], partition.at(1)[1]);
  EXPECT_THAT(join.localVocab_.getAllWordsForTesting(),
              ::testing::Contains(lve1));
}

// _____________________________________________________________________________
TEST(HashJoin, computeNumBucketBits) {
  static_assert(HashJoin::computeNumBucketBits(0) == 0);
  static_assert(HashJoin::computeNumBucketBits(1) == 0);
  static_assert(HashJoin::computeNumBucketBits(8) == 3);
  static_assert(HashJoin::computeNumBucketBits(9) == 4);
  static_assert(HashJoin::computeNumBucketBits(10) == 4);
  static_assert(HashJoin::computeNumBucketBits(20) == 5);
}

// _____________________________________________________________________________
TEST(HashJoin, prepareHashTable) {
  HashJoin join = HashJoin(1, testing::makeAllocator());
  EXPECT_EQ(join.numRadixBits_, 4);
  EXPECT_EQ(join.slotsPerRow_, 2.0);
  const std::vector<size_t> partitionSizes = {1, 0, 7,  15, 2, 4,  39, 8,
                                              0, 0, 11, 2,  0, 44, 10, 7};
  const std::vector<size_t> expectedOffsets = {
      1, 2, 2, 9, 24, 26, 30, 69, 77, 77, 77, 88, 90, 90, 134, 144};
  for (const auto& [i, partition] :
       ::ranges::views::enumerate(join.partitions_)) {
    partition.resize(partitionSizes[i]);
  }
  join.prepareHashTable();
  // 150 rows * 2.0 slotsPerRow_ = 300 slots, rounded up to 512 = 2^9.
  EXPECT_EQ(join.numBucketBits_, 9);
  EXPECT_EQ(join.partitionOffsets_, expectedOffsets);
  EXPECT_EQ(join.hashTable_.size(), 512);
  EXPECT_THAT(join.hashTable_, ::testing::Each(uint64_t{0}));
  // 150 rows + 1, index 0 is unused
  EXPECT_EQ(join.next_.size(), 151);
  EXPECT_THAT(join.next_, ::testing::Each(uint64_t{0}));
}

// _____________________________________________________________________________
TEST(HashJoin, getGlobalRowNumber) {
  static_assert(HashJoin::numRowNumberBits_ == 48);
  static_assert(HashJoin::getGlobalRowNumber(0x0000'0000'0000'0001) ==
                0x0000'0000'0000'0001);
  static_assert(HashJoin::getGlobalRowNumber(0x0000'FFFF'FFFF'FFFF) ==
                0x0000'FFFF'FFFF'FFFF);
  static_assert(HashJoin::getGlobalRowNumber(0x0001'0000'0000'0000) ==
                0x0000'0000'0000'0000);
  static_assert(HashJoin::getGlobalRowNumber(0xFFFF'0000'0000'0001) ==
                0x0000'0000'0000'0001);
  static_assert(HashJoin::getGlobalRowNumber(0xFFFF'FFFF'FFFF'FFFF) ==
                0x0000'FFFF'FFFF'FFFF);
  static_assert(HashJoin::getGlobalRowNumber(0x0000'0000'0000'0000) ==
                0x0000'0000'0000'0000);
}

// _____________________________________________________________________________
TEST(HashJoin, buildEntry) {
  static_assert(HashJoin::numSaltBits_ == 16);
  // The maximal row number keeps all 48 bits.
  static_assert(
      HashJoin::buildEntry(0x0000'FFFF'FFFF'FFFF, 0x0000'FFFF'FFFF'FFFF) ==
      0x0000'FFFF'FFFF'FFFF);
  // Hash bits below the salt must not leak into the entry.
  static_assert(
      HashJoin::buildEntry(0x0000'FFFF'FFFF'FFFF, 0x0000'123A'123A'123A) ==
      0x0000'123A'123A'123A);
  // The full salt is kept; hash bits below the salt must not leak.
  static_assert(
      HashJoin::buildEntry(0xFFFF'FFFF'FFFF'FFFF, 0x0000'123A'123A'123A) ==
      0xFFFF'123A'123A'123A);
  // Row number 0 leaves only the salt.
  static_assert(
      HashJoin::buildEntry(0xFFFF'FFFF'FFFF'FFFF, 0x0000'0000'0000'0000) ==
      0xFFFF'0000'0000'0000);
  // Typical case: full salt and the smallest valid row number.
  static_assert(
      HashJoin::buildEntry(0xFFFF'FFFF'FFFF'FFFF, 0x0000'0000'0000'0001) ==
      0xFFFF'0000'0000'0001);
  // Overflow beyond 48 bits must not leak into the salt; the salt is kept.
  static_assert(
      HashJoin::buildEntry(0x123A'123A'123A'123A, 0x0001'FFFF'FFFF'FFFF) ==
      0x123A'FFFF'FFFF'FFFF);
  // A valid row with salt 0 must not look like an empty slot.
  static_assert(
      HashJoin::buildEntry(0x0000'FFFF'FFFF'FFFF, 0x0000'0000'0000'0001) ==
      0x0000'0000'0000'0001);
}

// _____________________________________________________________________________
TEST(HashJoin, buildEntryRoundtrip) {
  static_assert(HashJoin::getGlobalRowNumber(HashJoin::buildEntry(
                    0x123A'9ABC'DEF0'1234, 0x0000'4321'8765'0BCD)) ==
                0x0000'4321'8765'0BCD);
  static_assert(HashJoin::getGlobalRowNumber(HashJoin::buildEntry(
                    0xFFFF'FFFF'FFFF'FFFF, 0x0000'FFFF'FFFF'FFFF)) ==
                0x0000'FFFF'FFFF'FFFF);
  static_assert(HashJoin::getGlobalRowNumber(HashJoin::buildEntry(
                    0x0000'FFFF'FFFF'FFFF, 0x0000'0000'0000'0001)) ==
                0x0000'0000'0000'0001);
  static_assert(HashJoin::getSaltBits(HashJoin::buildEntry(
                    0x123A'9ABC'DEF0'1234, 0x0000'4321'8765'0BCD)) ==
                HashJoin::getSaltBits(0x123A'0000'0000'0000));
  static_assert(HashJoin::getSaltBits(HashJoin::buildEntry(
                    0xFFFF'FFFF'FFFF'FFFF, 0x0000'FFFF'FFFF'FFFF)) ==
                HashJoin::getSaltBits(0xFFFF'0000'0000'0000));
  static_assert(HashJoin::getSaltBits(HashJoin::buildEntry(
                    0x0000'FFFF'FFFF'FFFF, 0x0000'0000'0000'0001)) ==
                HashJoin::getSaltBits(0x0000'0000'0000'0000));
}

// _____________________________________________________________________________
TEST(HashJoin, getJoinKey) {
  const std::vector<int> keys = {1, 2, 3, 4, 5, 6};
  const std::vector<int> partitionIndices = {1, 1, 4, 7, 14, 14};
  // Global row numbers are assigned partition by partition, so the i-th key
  // gets the global row number i + 1 only if the partition indices ascend.
  ASSERT_TRUE(ql::ranges::is_sorted(partitionIndices));
  const std::vector<Id> keysAsIds =
      ad_utility::transform(keys, Id::makeFromInt);
  // Each key needs exactly one partition index.
  ASSERT_EQ(partitionIndices.size(), keysAsIds.size());
  HashJoin join{1, testing::makeAllocator()};
  // `partitionIndices` assume 2^4 = 16 partitions.
  ASSERT_EQ(join.numRadixBits_, 4);
  for (const auto& [i, index] : ::ranges::views::enumerate(partitionIndices)) {
    auto& partition = join.partitions_[index];
    partition.emplace_back();
    partition.back()[0] = Id::fromBits(HashJoin::hashKey(keysAsIds[i]));
    partition.back()[1] = keysAsIds[i];
  }
  join.prepareHashTable();
  for (const auto& [i, key] : ::ranges::views::enumerate(keysAsIds)) {
    EXPECT_EQ(join.getJoinKey(i + 1), key);
  }
  AD_EXPECT_THROW_WITH_MESSAGE(join.getJoinKey(0),
                               ::testing::HasSubstr("globalRowNumber >= 1"));
}

// _____________________________________________________________________________
TEST(HashJoin, buildHashTable) {
  ASSERT_EQ(testKeys.size(), testHashes.size());
  HashJoin join{1, testing::makeAllocator()};
  for (size_t i = 0; i < numTestRows; ++i) {
    auto& partition = join.partitions_[join.getRadixBits(testHashes[i])];
    partition.emplace_back();
    partition.back()[0] = Id::fromBits(testHashes[i]);
    partition.back()[1] = Id::makeFromInt(testKeys[i]);
  }
  join.buildHashTable();
  std::vector<uint64_t> expectedHashTable(16, 0);
  // Key 1255: start slot 15 is occupied by key 22, wraps around to slot 0.
  expectedHashTable[0] = 0x1111'0000'0000'0004;
  // Keys 9 and 6: same start slot, different salt.
  expectedHashTable[5] = 0x1234'0000'0000'0005;
  expectedHashTable[6] = 0xF234'0000'0000'0006;
  // Keys 4 and 72: same start slot and same salt, but different keys.
  expectedHashTable[9] = 0xEEA4'0000'0000'0007;
  expectedHashTable[10] = 0xEEA4'0000'0000'0008;
  // Key 22: three duplicates share one slot, the last row is the chain head.
  expectedHashTable[15] = 0xFFFF'0000'0000'0003;
  EXPECT_THAT(join.hashTable_, ::testing::ElementsAreArray(expectedHashTable));
  // Only key 22 has a chain with more than one row: 3 -> 2 -> 1.
  std::vector<uint64_t> expectedNext(numTestRows + 1, 0);
  expectedNext[2] = 1;
  expectedNext[3] = 2;
  EXPECT_THAT(join.next_, ::testing::ElementsAreArray(expectedNext));
}

// _____________________________________________________________________________
TEST(HashJoin, findSlot) {
  ASSERT_EQ(testKeys.size(), testHashes.size());
  HashJoin join{1, testing::makeAllocator()};
  for (size_t i = 0; i < numTestRows; ++i) {
    auto& partition = join.partitions_[join.getRadixBits(testHashes[i])];
    partition.emplace_back();
    partition.back()[0] = Id::fromBits(testHashes[i]);
    partition.back()[1] = Id::makeFromInt(testKeys[i]);
  }
  join.buildHashTable();
  const std::vector<size_t> expectedSlots = {15, 15, 15, 0, 5, 6, 9, 10};
  for (size_t i = 0; i < numTestRows; ++i) {
    EXPECT_EQ(join.findSlot(testHashes[i], Id::makeFromInt(testKeys[i])),
              expectedSlots[i]);
  }
  // Missing key whose start slot 3 is empty: the search ends immediately.
  int key = 99;
  uint64_t hash = 0x5555'0000'0000'0003;
  auto slot = join.findSlot(hash, Id::makeFromInt(key));
  EXPECT_EQ(slot, 3);
  // Returns a slot, but actual value in the hashTable is 0, thus empty.
  EXPECT_EQ(join.hashTable_[slot], 0);
  // Missing key with the same start slot and salt as keys 4 and 72 in slots 9
  // and 10: both are skipped because the keys differ, so slot 11 is returned.
  hash = 0xEEA4'0000'0000'0009;
  slot = join.findSlot(hash, Id::makeFromInt(key));
  EXPECT_EQ(slot, 11);
  EXPECT_EQ(join.hashTable_[slot], 0);
}

// _____________________________________________________________________________
TEST(HashJoin, probeChunkNoMatch) {
  const auto& context = testing::getQec()->getLocalVocabContext();
  LocalVocabEntry buildWord = testing::localVocabEntry(
      triple_component::Iri::fromIriref("<build>"), context);
  LocalVocabEntry probeWord = testing::localVocabEntry(
      triple_component::Iri::fromIriref("<probe>"), context);

  // Build side: key 1, the second column holds a word from `buildVocab`.
  LocalVocab buildVocab = testing::makeLocalVocab();
  IdTable buildTable = makeIdTableFromVector(
      VectorTable{{{1, addWordAndGetId(buildWord, buildVocab)}}});
  // Probe side: keys 2 and 3, none of them matches.
  LocalVocab probeVocab = testing::makeLocalVocab();
  Id probeWordId = addWordAndGetId(probeWord, probeVocab);
  IdTable probeTable = makeIdTableFromVector(
      VectorTable{{{2, probeWordId}}, {{3, probeWordId}}});

  HashJoin join{buildTable.numColumns(), testing::makeAllocator()};
  join.addBuildChunk(buildTable.asStaticView<0>(), buildVocab);
  join.buildHashTable();

  IdTable result{3, testing::makeAllocator()};
  LocalVocab resultVocab = testing::makeLocalVocab();
  join.probeChunk(probeTable.asStaticView<0>(), probeVocab, result, resultVocab,
                  true);

  EXPECT_TRUE(result.empty());
  // Without a result row, neither vocab must be merged.
  EXPECT_THAT(resultVocab.getAllWordsForTesting(), ::testing::IsEmpty());
}

}  // namespace ad_utility
