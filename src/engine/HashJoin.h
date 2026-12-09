// Copyright 2026 The QLever Authors, in particular:

// 2026 Mark Veser <mark.veser87@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_HASHJOIN_H
#define QLEVER_SRC_ENGINE_HASHJOIN_H

#include <absl/hash/hash.h>
#include <absl/numeric/bits.h>
#include <gtest/gtest_prod.h>

#include <cmath>
#include <utility>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "global/Id.h"
#include "index/LocalVocab.h"
#include "util/AllocatorWithLimit.h"
#include "util/BitUtils.h"

namespace ad_utility {

// Helpers for the hash join in `JoinImpl`, following the layout described in
// "Saving Private Hash Join" (Kuiper et al., PVLDB 2025).
// Each join key is hashed to 64 bits, which are split into three disjoint
// ranges (salt, radix, bucket). Continue later...
class HashJoin {
 private:
  // Stored in the upper bits of each hash table entry and compared before the
  // actual join keys, which avoids most random memory accesses on collisions.
  static constexpr uint64_t numSaltBits_ = 16;

  // There are 2^numRadixBits_ partitions.
  uint64_t numRadixBits_ = 4;

  // copied DuckDB's limit:
  // https://github.com/duckdb/duckdb/blob/main/src/include/duckdb/common/radix_partitioning.hpp
  static constexpr uint64_t maxNumRadixBits_ = 12;

  // log2 of the hash table capacity, determined at runtime from the total
  // number of build-side rows.
  uint64_t numBucketBits_ = 0;
  AllocatorWithLimit<Id> allocator_;
  LocalVocab localVocab_{allocator_};

  // Stores each row from the build side according to the radix bits of the hash
  // of the join column
  std::vector<IdTable> partitions_;
  // store information regarding the global row number, defined as which number
  // a partition starts with
  std::vector<size_t> partitionOffsets_;
  // stores an entry containing: salt (upper 16 bits) | globalRowNumber (lower
  // numRowNumberBits_ bits)
  VectorWithMemoryLimit<uint64_t> hashTable_{allocator_.as<uint64_t>()};
  // used for linear probing. stores at each index the information which global
  // row number is next in line. 0 meaning there is none.
  VectorWithMemoryLimit<uint64_t> next_{allocator_.as<uint64_t>()};
  // Number of hash table slots per build-side row, i.e. the inverse of the
  // maximal load factor (here 1/2). Keeps linear probing chains short and
  // guarantees an empty slot.
  double slotsPerRow_ = 2.0;
  // limit for size of global row number
  static constexpr uint64_t numRowNumberBits_ = 64 - numSaltBits_;

 public:
  HashJoin(size_t numColumns, AllocatorWithLimit<Id> allocator)
      : allocator_(std::move(allocator)) {
    AD_CONTRACT_CHECK(numColumns > 0, "HashJoin requires at least one column");
    for (size_t i = 0; i < (size_t{1} << numRadixBits_); ++i) {
      partitions_.emplace_back(numColumns + 1, allocator_);
    }
  }

  // Add all rows of `buildChunk` to the partition given by the radix bits of
  // the hash of their join column. The hash is stored as an additional column
  // at index 0, followed by the columns of `buildChunk`. `localVocab` is merged
  // into the vocab of this `HashJoin`, so `buildChunk` may be destroyed
  // afterwards. Can be called once per chunk of the build side.
  //
  // Requires: the join column is at index 0, `buildChunk` has the number of
  // columns given in the constructor, and the join column contains no UNDEF.
  // buildChunk must not be empty.
  void addBuildChunk(const IdTableView<0>& buildChunk,
                     const LocalVocab& localVocab) {
    AD_CONTRACT_CHECK(!buildChunk.empty(),
                      "Empty buildChunk not supported, should be filtered out "
                      "before calling addBuildChunk()");
    AD_CONTRACT_CHECK(
        buildChunk.numColumns() + 1 == partitions_[0].numColumns(),
        "buildChunk should have the same number of columns as the partitions, "
        "minus one for the hash");
    AD_CONTRACT_CHECK(
        !ql::ranges::any_of(buildChunk.getColumn(0), Id::isUndefinedL),
        "UNDEF values not supported in the join column.");
    for (const auto& row : buildChunk) {
      uint64_t hash = hashKey(row[0]);
      auto& partition = partitions_[getRadixBits(hash)];
      partition.emplace_back();
      partition.back()[0] = Id::fromBits(hash);
      for (size_t i = 0; i < row.numColumns(); ++i) {
        partition.back()[i + 1] = row[i];
      }
    }
    localVocab_.mergeWith(localVocab);
  }

  // Fills the hash table from the partition.
  // TODO: Partition / Repartitioning:
  // Repartition with more radix bits if the largest partition (estimated hash
  // table size + probe-side requirement) exceeds the memory budget. Skipped
  // if one partition holds >= 80% of the rows: such skew stems from duplicate
  // join keys, which share a hash and cannot be split by more radix bits.
  void buildHashTable() {
    prepareHashTable();
    size_t globalRowNumber = 1;
    for (const auto& partition : partitions_) {
      for (const auto& row : partition) {
        uint64_t hash = row[0].getBits();
        size_t slot = getBucketBits(hash);
        uint64_t entry = buildEntry(hash, globalRowNumber);
        while (true) {
          const uint64_t entryInSlot = hashTable_[slot];
          if (entryInSlot == 0) {
            hashTable_[slot] = entry;
            break;
          } else if (getSaltBits(entryInSlot) == getSaltBits(hash) &&
                     getJoinKey(getGlobalRowNumber(entryInSlot)) == row[1]) {
            next_[globalRowNumber] = getGlobalRowNumber(entryInSlot);
            hashTable_[slot] = entry;
            break;
          } else {
            slot = (slot >= (hashTable_.size() - 1)) ? 0 : slot + 1;
          }
        }
        ++globalRowNumber;
      }
    }
  }

 private:
  // `absl::Hash` returns a `size_t`. The hash layout requires all 64 bits:
  // Salt in bits 48-63, radix bits directly below. With a smaller `size_t`,
  // the conversion to `uint64_t` would leave these bits zero.
  // Therefore the efficiency of the hash join would be reduced, since all rows
  // would end up in the same partition and salt would not be used at all.
  static_assert(sizeof(size_t) == 8, "`size_t` must have 8 bytes");
  static uint64_t hashKey(const Id val) { return absl::HashOf(val); }

  // Return the salt bits of `hash` at their original position (not shifted),
  // so they can be compared directly with the salt of a hash table entry.
  static constexpr uint64_t getSaltBits(uint64_t hash) {
    return bitMaskForHigherBits(numSaltBits_) & hash;
  }

  // Return the partition index of `hash`, in [0, 2^numRadixBits_).
  size_t getRadixBits(uint64_t hash) const {
    return (hash >> (64 - numSaltBits_ - numRadixBits_)) &
           bitMaskForLowerBits(numRadixBits_);
  }

  // Return start slot of `hash` in the hash table, in [0, 2^numBucketBits_).
  size_t getBucketBits(uint64_t hash) const {
    return bitMaskForLowerBits(numBucketBits_) & hash;
  }

  // Only called by the repartitioning step, which rebuilds `partitions_`.
  // Not built yet.
  void setNumRadixBits(uint64_t numRadixBits) {
    bool isValid =
        numRadixBits <= maxNumRadixBits_ && numRadixBits > numRadixBits_;
    AD_CONTRACT_CHECK(isValid, "numRadixBits must be at most ",
                      maxNumRadixBits_, " and larger than ", numRadixBits_,
                      ", but was ", numRadixBits);
    numRadixBits_ = numRadixBits;
  }

  // Only called after the partitioning phase. TODO: more details
  void setNumBucketBits(uint64_t numBucketBits) {
    bool isValid = 64 - numSaltBits_ - numRadixBits_ >= numBucketBits;
    AD_CONTRACT_CHECK(isValid, "numBucketBits would overlap with radix bits.");
    numBucketBits_ = numBucketBits;
  }

  // void setSlotsPerRow(double slotsPerRow) {
  //   AD_CONTRACT_CHECK(slotsPerRow > 1.0,
  //                     "slotsPerRow must be greater than 1.0.");
  //   slotsPerRow_ = slotsPerRow;
  // }

  // initializes all membervariables
  void prepareHashTable() {
    size_t globalRowNumber = 1;
    partitionOffsets_.assign(partitions_.size(), 0);
    for (const auto& [i, partition] : ::ranges::views::enumerate(partitions_)) {
      partitionOffsets_[i] = globalRowNumber;
      globalRowNumber += partition.size();
    }
    size_t numRows = globalRowNumber - 1;
    AD_CORRECTNESS_CHECK(numRows < (size_t{1} << numRowNumberBits_));
    size_t numSlots = static_cast<size_t>(std::ceil(numRows * slotsPerRow_));
    setNumBucketBits(computeNumBucketBits(numSlots));
    hashTable_.assign(size_t{1} << numBucketBits_, 0);
    next_.assign(numRows + 1, 0);
  }

  // Return the smallest `k` such that 2^`k` >= `numSlots`.
  static constexpr uint64_t computeNumBucketBits(size_t numSlots) {
    return absl::countr_zero<uint64_t>(absl::bit_ceil(numSlots));
  }

  // An entry contains the salt bits in the upper 16 bits and the global row
  // number in the lower 48 bits.
  static constexpr uint64_t buildEntry(uint64_t hash, size_t globalRowNumber) {
    return getSaltBits(hash) |
           (globalRowNumber & bitMaskForLowerBits(numRowNumberBits_));
  }

  // Return the global row number stored in the lower bits of entry.
  static constexpr size_t getGlobalRowNumber(uint64_t entry) {
    return entry & bitMaskForLowerBits(numRowNumberBits_);
  }

  // Return the join key from column 1 in the partitions_.
  Id getJoinKey(size_t globalRowNumber) const {
    AD_CORRECTNESS_CHECK(globalRowNumber >= 1);
    for (size_t i = partitionOffsets_.size(); i > 0; --i) {
      size_t partitionIndex = i - 1;
      if (partitionOffsets_[partitionIndex] <= globalRowNumber) {
        size_t rowIndex = globalRowNumber - partitionOffsets_[partitionIndex];
        return partitions_[partitionIndex](rowIndex, 1);
      }
    }
    AD_FAIL();
  }

  FRIEND_TEST(HashJoin, saltBits);
  FRIEND_TEST(HashJoin, radixBits);
  FRIEND_TEST(HashJoin, bucketBits);
  FRIEND_TEST(HashJoin, constructor);
  FRIEND_TEST(HashJoin, addBuildChunkNumColumns);
  FRIEND_TEST(HashJoin, addBuildChunkUndefValues);
  FRIEND_TEST(HashJoin, addBuildChunkEmpty);
  FRIEND_TEST(HashJoin, addBuildChunk);
  FRIEND_TEST(HashJoin, addBuildChunkWithLocalVocab);
  FRIEND_TEST(HashJoin, computeNumBucketBits);
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_HASHJOIN_H
