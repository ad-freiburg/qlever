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

namespace {
// One test case for `probeChunk`. The join column of all tables is column 0.
// Each case runs twice, once with the left and once with the right side as
// build side. The expected result is the same in both runs.
struct ProbeChunkTestCase {
  std::string name;
  LocalVocab leftVocab;
  LocalVocab rightVocab;
  // The ids in `leftTable` (`rightTable`) point into `leftVocab`
  // (`rightVocab`).
  IdTable leftTable;
  IdTable rightTable;
  // Layout: join column, non-join columns of left, then those of right.
  IdTable expectedResult;
  std::vector<LocalVocabEntry> expectedWords;
};

// Return the `LocalVocabEntry` for the IRI `iri`, e.g. `<foo>`.
LocalVocabEntry makeWord(std::string_view iri) {
  return testing::localVocabEntry(triple_component::Iri::fromIriref(iri),
                                  testing::getQec()->getLocalVocabContext());
}

std::vector<ProbeChunkTestCase> createJoinTestSet() {
  const auto& context = testing::getQec()->getLocalVocabContext();
  std::vector<ProbeChunkTestCase> testSet;
  // Append a test case. `left` and `right` must not be empty (`addBuildChunk`
  // and `probeChunk` require non-empty chunks), so the number of result columns
  // can be taken from their first rows. This also works for an empty
  // `expected`, from which `makeIdTableFromVector` cannot read it.
  auto addCase = [&testSet](std::string name, LocalVocab leftVocab,
                            LocalVocab rightVocab, const VectorTable& left,
                            const VectorTable& right,
                            const VectorTable& expected,
                            std::vector<LocalVocabEntry> expectedWords) {
    size_t numResultColumns = left.at(0).size() + right.at(0).size() - 1;
    IdTable expectedResult =
        expected.empty() ? IdTable{numResultColumns, testing::makeAllocator()}
                         : makeIdTableFromVector(expected);
    testSet.push_back(ProbeChunkTestCase{
        std::move(name), std::move(leftVocab), std::move(rightVocab),
        makeIdTableFromVector(left), makeIdTableFromVector(right),
        std::move(expectedResult), std::move(expectedWords)});
  };

  // No match. Without a result row, neither vocab must be merged.
  {
    LocalVocab leftVocab = testing::makeLocalVocab();
    LocalVocab rightVocab = testing::makeLocalVocab();
    Id left = addWordAndGetId(makeWord("<left>"), leftVocab);
    Id right = addWordAndGetId(makeWord("<right>"), rightVocab);
    addCase("noMatch", std::move(leftVocab), std::move(rightVocab), {{1, left}},
            {{2, right}, {3, right}}, {}, {});
  }

  // One match: both vocabs are merged.
  {
    LocalVocab leftVocab = testing::makeLocalVocab();
    LocalVocab rightVocab = testing::makeLocalVocab();
    Id left = addWordAndGetId(makeWord("<left>"), leftVocab);
    Id right = addWordAndGetId(makeWord("<right>"), rightVocab);
    addCase("oneMatch", std::move(leftVocab), std::move(rightVocab),
            {{1, left}}, {{1, right}}, {{1, left, right}},
            {makeWord("<left>"), makeWord("<right>")});
  }

  // Some rows match, some don't. The vocabs are merged as a whole, also the
  // words of rows without a match.
  {
    LocalVocab leftVocab = testing::makeLocalVocab();
    LocalVocab rightVocab = testing::makeLocalVocab();
    Id left = addWordAndGetId(makeWord("<left>"), leftVocab);
    Id leftNoMatch = addWordAndGetId(makeWord("<leftNoMatch>"), leftVocab);
    Id right = addWordAndGetId(makeWord("<right>"), rightVocab);
    addCase(
        "partialMatch", std::move(leftVocab), std::move(rightVocab),
        {{1, leftNoMatch}, {2, left}, {4, 10}}, {{2, right}, {3, 20}, {4, 21}},
        {{2, left, right}, {4, 10, 21}},
        {makeWord("<left>"), makeWord("<leftNoMatch>"), makeWord("<right>")});
  }

  // Duplicates on one side (3 x 1). Build side left: the chain in `next_` is
  // walked. Build side right: every probe row finds the same entry again.
  addCase("duplicatesOnOneSide", testing::makeLocalVocab(),
          testing::makeLocalVocab(), {{1, 10}, {1, 11}, {1, 12}}, {{1, 20}},
          {{1, 10, 20}, {1, 11, 20}, {1, 12, 20}}, {});

  // Duplicates on both sides: key 1 is 2 x 3, key 2 is 1 x 1.
  addCase("duplicatesOnBothSides", testing::makeLocalVocab(),
          testing::makeLocalVocab(), {{1, 10}, {1, 11}, {2, 12}},
          {{1, 20}, {1, 21}, {1, 22}, {2, 23}},
          {{1, 10, 20},
           {1, 10, 21},
           {1, 10, 22},
           {1, 11, 20},
           {1, 11, 21},
           {1, 11, 22},
           {2, 12, 23}},
          {});

  // All rows have the same key: one long chain, full cross product.
  addCase("allRowsOneKey", testing::makeLocalVocab(), testing::makeLocalVocab(),
          {{5, 10}, {5, 11}, {5, 12}, {5, 13}}, {{5, 20}, {5, 21}, {5, 22}},
          {{5, 10, 20},
           {5, 10, 21},
           {5, 10, 22},
           {5, 11, 20},
           {5, 11, 21},
           {5, 11, 22},
           {5, 12, 20},
           {5, 12, 21},
           {5, 12, 22},
           {5, 13, 20},
           {5, 13, 21},
           {5, 13, 22}},
          {});

  // LocalVocab ids in the join column: the same word in two vocabs gives two
  // ids with different bits that must still match (hash and `operator==` look
  // at the word). The result's join column holds the id of the probe side; it
  // compares equal to `leftShared` in both runs. `<shared>` is expected twice:
  // `getAllWordsForTesting` lists the words of every merged word set.
  {
    LocalVocab leftVocab = testing::makeLocalVocab();
    LocalVocab rightVocab = testing::makeLocalVocab();
    Id leftShared = addWordAndGetId(makeWord("<shared>"), leftVocab);
    Id leftOnly = addWordAndGetId(makeWord("<onlyLeft>"), leftVocab);
    Id rightShared = addWordAndGetId(makeWord("<shared>"), rightVocab);
    addCase(
        "localVocabIdsInJoinColumn", std::move(leftVocab),
        std::move(rightVocab), {{leftShared, 10}, {leftOnly, 11}},
        {{rightShared, 20}}, {{leftShared, 10, 20}},
        {makeWord("<shared>"), makeWord("<onlyLeft>"), makeWord("<shared>")});
  }

  // Different numbers of columns, so that `buildStartColumn` and
  // `probeStartColumn` differ in both runs. Left has only the join column: the
  // copy loop for its non-join columns does not run.
  addCase("onlyJoinColumnLeft", testing::makeLocalVocab(),
          testing::makeLocalVocab(), {{1}, {2}}, {{1, 20, 21}, {3, 22, 23}},
          {{1, 20, 21}}, {});

  // Left has more columns than right.
  addCase("moreColumnsLeft", testing::makeLocalVocab(),
          testing::makeLocalVocab(), {{1, 10, 11}, {2, 12, 13}},
          {{1, 20}, {4, 21}}, {{1, 10, 11, 20}}, {});

  return testSet;
}
}  // namespace

// _____________________________________________________________________________
TEST(HashJoin, probeChunk) {
  for (const ProbeChunkTestCase& testCase : createJoinTestSet()) {
    SCOPED_TRACE(testCase.name);
    for (bool leftIsBuildSide : {true, false}) {
      SCOPED_TRACE(leftIsBuildSide ? "build side: left" : "build side: right");
      const auto& [buildTable, buildVocab, probeTable, probeVocab] =
          leftIsBuildSide ? std::tie(testCase.leftTable, testCase.leftVocab,
                                     testCase.rightTable, testCase.rightVocab)
                          : std::tie(testCase.rightTable, testCase.rightVocab,
                                     testCase.leftTable, testCase.leftVocab);

      HashJoin join{buildTable.numColumns(), testing::makeAllocator()};
      join.addBuildChunk(buildTable.asStaticView<0>(), buildVocab);
      join.buildHashTable();

      IdTable result{testCase.expectedResult.numColumns(),
                     testing::makeAllocator()};
      LocalVocab resultVocab = testing::makeLocalVocab();
      join.probeChunk(probeTable.asStaticView<0>(), probeVocab, result,
                      resultVocab, leftIsBuildSide);

      compareIdTableWithExpectedContent(result, testCase.expectedResult);
      EXPECT_THAT(resultVocab.getAllWordsForTesting(),
                  ::testing::UnorderedElementsAreArray(testCase.expectedWords));
    }
  }
}

// _____________________________________________________________________________
TEST(HashJoin, probeChunkContractChecks) {
  auto U = Id::makeUndefined();
  LocalVocab vocab = testing::makeLocalVocab();
  IdTable buildTable = makeIdTableFromVector({{1, 10}});
  IdTable probeTable = makeIdTableFromVector({{1, 20}});
  IdTable result{3, testing::makeAllocator()};
  LocalVocab resultVocab = testing::makeLocalVocab();

  // `buildHashTable` has not been called yet.
  HashJoin join{buildTable.numColumns(), testing::makeAllocator()};
  join.addBuildChunk(buildTable.asStaticView<0>(), vocab);
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.probeChunk(probeTable.asStaticView<0>(), vocab, result, resultVocab,
                      true),
      ::testing::HasSubstr("hashTable_.size() != 0"));
  join.buildHashTable();

  // Empty chunk.
  IdTable emptyChunk{2, testing::makeAllocator()};
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.probeChunk(emptyChunk.asStaticView<0>(), vocab, result, resultVocab,
                      true),
      ::testing::HasSubstr("Empty chunk not supported"));

  // Wrong number of columns of `result`: 2 + 2 - 1 = 3 are required.
  IdTable wrongResult{2, testing::makeAllocator()};
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.probeChunk(probeTable.asStaticView<0>(), vocab, wrongResult,
                      resultVocab, true),
      ::testing::HasSubstr("result must have 3 columns"));

  // UNDEF in the join column. The first row would match, so the check must
  // run before any row is appended.
  IdTable undefChunk = makeIdTableFromVector({{1, 20}, {U, 21}});
  AD_EXPECT_THROW_WITH_MESSAGE(
      join.probeChunk(undefChunk.asStaticView<0>(), vocab, result, resultVocab,
                      true),
      ::testing::HasSubstr("UNDEF values not supported in the join column"));

  // None of the failed calls has appended a row.
  EXPECT_TRUE(result.empty());

  // UNDEF outside the join column is allowed.
  IdTable undefOutsideJoinColumn = makeIdTableFromVector({{1, U}});
  EXPECT_NO_THROW(join.probeChunk(undefOutsideJoinColumn.asStaticView<0>(),
                                  vocab, result, resultVocab, true));
  EXPECT_THAT(result, matchesIdTableFromVector({{1, 10, U}}));
}

// _____________________________________________________________________________
TEST(HashJoin, probeChunkAppendsToResult) {
  LocalVocab buildVocab = testing::makeLocalVocab();
  Id buildWord = addWordAndGetId(makeWord("<build>"), buildVocab);
  IdTable buildTable = makeIdTableFromVector({{1, buildWord}});
  HashJoin join{buildTable.numColumns(), testing::makeAllocator()};
  join.addBuildChunk(buildTable.asStaticView<0>(), buildVocab);
  join.buildHashTable();

  // `result` already contains rows, `resultVocab` is still empty.
  IdTable result = makeIdTableFromVector({{7, 70, 71}, {8, 80, 81}});
  LocalVocab resultVocab = testing::makeLocalVocab();

  // A chunk without a match leaves `result` unchanged and must not merge any
  // vocab, even though `result` is not empty.
  LocalVocab noMatchVocab = testing::makeLocalVocab();
  Id noMatchWord = addWordAndGetId(makeWord("<noMatch>"), noMatchVocab);
  IdTable noMatchChunk = makeIdTableFromVector({{2, noMatchWord}});
  join.probeChunk(noMatchChunk.asStaticView<0>(), noMatchVocab, result,
                  resultVocab, true);
  EXPECT_THAT(result, matchesIdTableFromVector({{7, 70, 71}, {8, 80, 81}}));
  EXPECT_THAT(resultVocab.getAllWordsForTesting(), ::testing::IsEmpty());

  // A chunk with a match appends its rows behind the old ones, which stay
  // unchanged, and merges both vocabs.
  LocalVocab matchVocab = testing::makeLocalVocab();
  Id matchWord = addWordAndGetId(makeWord("<match>"), matchVocab);
  IdTable matchChunk = makeIdTableFromVector({{1, matchWord}});
  join.probeChunk(matchChunk.asStaticView<0>(), matchVocab, result, resultVocab,
                  true);
  EXPECT_THAT(result,
              matchesIdTableFromVector(
                  {{7, 70, 71}, {8, 80, 81}, {1, buildWord, matchWord}}));
  EXPECT_THAT(resultVocab.getAllWordsForTesting(),
              ::testing::UnorderedElementsAre(makeWord("<build>"),
                                              makeWord("<match>")));
}

// _____________________________________________________________________________
TEST(HashJoin, probeChunkMultipleChunks) {
  LocalVocab buildVocab = testing::makeLocalVocab();
  Id buildWord = addWordAndGetId(makeWord("<build>"), buildVocab);
  IdTable buildTable = makeIdTableFromVector({{1, buildWord}, {2, 10}});
  HashJoin join{buildTable.numColumns(), testing::makeAllocator()};
  join.addBuildChunk(buildTable.asStaticView<0>(), buildVocab);
  join.buildHashTable();

  IdTable result{3, testing::makeAllocator()};
  LocalVocab resultVocab = testing::makeLocalVocab();
  // Probe the chunks one after the other, as `hashJoinNew` does with a lazy
  // probe side. Each chunk and its vocab are destroyed right after
  // `probeChunk`: the ids in `result` must stay valid via `resultVocab`.
  Id firstWord;
  Id thirdWord;
  {
    // One match, one row without a match.
    LocalVocab vocab = testing::makeLocalVocab();
    firstWord = addWordAndGetId(makeWord("<first>"), vocab);
    IdTable chunk = makeIdTableFromVector({{1, firstWord}, {3, 30}});
    join.probeChunk(chunk.asStaticView<0>(), vocab, result, resultVocab, true);
  }
  {
    // No match: `<second>` must not be merged.
    LocalVocab vocab = testing::makeLocalVocab();
    Id secondWord = addWordAndGetId(makeWord("<second>"), vocab);
    IdTable chunk = makeIdTableFromVector({{4, secondWord}});
    join.probeChunk(chunk.asStaticView<0>(), vocab, result, resultVocab, true);
  }
  {
    // Two matches.
    LocalVocab vocab = testing::makeLocalVocab();
    thirdWord = addWordAndGetId(makeWord("<third>"), vocab);
    IdTable chunk = makeIdTableFromVector({{2, thirdWord}, {1, 31}});
    join.probeChunk(chunk.asStaticView<0>(), vocab, result, resultVocab, true);
  }

  // The rows of each chunk are appended in the order of the chunks.
  EXPECT_THAT(result, matchesIdTableFromVector({{1, buildWord, firstWord},
                                                {2, 10, thirdWord},
                                                {1, buildWord, 31}}));
  // The build vocab is merged twice (first and third chunk), but its words are
  // listed only once.
  EXPECT_THAT(
      resultVocab.getAllWordsForTesting(),
      ::testing::UnorderedElementsAre(makeWord("<build>"), makeWord("<first>"),
                                      makeWord("<third>")));
}

}  // namespace ad_utility
