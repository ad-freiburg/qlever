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
  // Number of upper hash bits used as salt. The salt is stored in the upper
  // bits of each `hashTable_` entry and compared before the join keys, which
  // avoids most random memory accesses into `partitions_` on collisions.
  static constexpr uint64_t numSaltBits_ = 16;

  // Number of lower bits of a `hashTable_` entry that hold the global row
  // number; the upper `numSaltBits_` bits hold the salt. Hence at most
  // 2^`numRowNumberBits_` - 1 build rows can be addressed.
  static constexpr uint64_t numRowNumberBits_ = 64 - numSaltBits_;

  // There are 2^`numRadixBits_` partitions.
  uint64_t numRadixBits_ = 4;

  // Copied DuckDB's limit:
  // https://github.com/duckdb/duckdb/blob/main/src/include/duckdb/common/radix_partitioning.hpp
  static constexpr uint64_t maxNumRadixBits_ = 12;

  // Log2 of the hash table capacity, determined at runtime from the total
  // number of build rows.
  uint64_t numBucketBits_ = 0;

  // Minimal number of hash table slots per build row, i.e. the inverse of the
  // maximal load factor (here 1/2). Keeps probe sequences short and
  // guarantees an empty slot, so that probing for a missing key terminates.
  // Must be > 1.
  // TODO: add setter
  double slotsPerRow_ = 2.0;

  AllocatorWithLimit<Id> allocator_;

  // The merged local vocabs of all build chunks (see `addBuildChunk`). The
  // LocalVocab ids in `partitions_` point into it, so it must live at least as
  // long as `partitions_`: hashing and comparing join keys dereference them.
  LocalVocab localVocab_{allocator_};

  // The rows of the build side, split into 2^`numRadixBits_` partitions by
  // the radix bits of the hash of their join key. Column 0 holds this hash,
  // followed by the columns of the build side, so the join column is at
  // index 1. The hash is not a valid `Id`: read it only via `getBits()`.
  std::vector<IdTable> partitions_;

  // Build rows are addressed by a global row number: the rows of all
  // partitions are numbered consecutively, starting at 1, so 0 can mean
  // "no row". `partitionOffsets_[p]` is the global row number of the first
  // row of partition `p`. Row `n` belongs to the last partition `p` with
  // `partitionOffsets_[p] <= n`, at position `n - partitionOffsets_[p]`. An
  // empty partition has the same offset as the partition following it.
  std::vector<size_t> partitionOffsets_;

  // Open-addressing hash table with linear probing and 2^`numBucketBits_`
  // slots. Each occupied slot belongs to exactly one join key and stores the
  // salt of its hash (upper `numSaltBits_` bits) and the global row number of
  // the head of its chain in `next_` (lower `numRowNumberBits_` bits). A key
  // is stored in the first free slot at or after the bucket bits of its hash
  // (wrapping around). 0 marks an empty slot.
  VectorWithMemoryLimit<uint64_t> hashTable_{allocator_.as<uint64_t>()};

  // Chains of build rows with the same join key. The head of each chain is
  // stored in `hashTable_`. `next_[n]` is the global row number of the next
  // row with the same join key as row `n`, or 0 at the end of the chain.
  // Indexed directly by the global row number, so index 0 is unused.
  VectorWithMemoryLimit<uint64_t> next_{allocator_.as<uint64_t>()};

 public:
  HashJoin(size_t numBuildColumns, AllocatorWithLimit<Id> allocator)
      : allocator_(std::move(allocator)) {
    AD_CONTRACT_CHECK(numBuildColumns > 0,
                      "HashJoin requires at least one column");
    for (size_t i = 0; i < (size_t{1} << numRadixBits_); ++i) {
      partitions_.emplace_back(numBuildColumns + 1, allocator_);
    }
  }

  // Add all rows of `buildChunk` to the partition given by the radix bits of
  // the hash of their join column. The hash is stored as an additional column
  // at index 0, followed by the columns of `buildChunk`. `localVocab` is merged
  // into `localVocab_`, so `buildChunk` and `localVocab` may be destroyed
  // afterwards. Can be called once per chunk of the build side.
  //
  // Requires: the join column is at index 0, `buildChunk` has the number of
  // columns given in the constructor, and the join column contains no UNDEF.
  // `buildChunk` must not be empty.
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

  // Insert all rows of `partitions_` into `hashTable_`. Must be called after
  // all build chunks have been added; `partitions_` must not change
  // afterwards. Each row is prepended to the chain of its join key, so chains
  // are in reverse insertion order.
  void buildHashTable() {
    prepareHashTable();
    // TODO: Partition / Repartitioning:
    // Repartition with more radix bits if the largest partition (estimated hash
    // table size + probe-side requirement) exceeds the memory budget. Skipped
    // if one partition holds >= 80% of the rows: such skew stems from duplicate
    // join keys, which share a hash and cannot be split by more radix bits.
    size_t globalRowNumber = 1;
    for (const auto& partition : partitions_) {
      for (const auto& row : partition) {
        uint64_t hash = row[0].getBits();
        Id key = row[1];
        size_t slot = findSlot(hash, key);
        uint64_t entry = buildEntry(hash, globalRowNumber);
        // Prepend the row to the chain of its key. If the slot is empty, its
        // value 0 becomes the end of the new chain.
        next_[globalRowNumber] = getGlobalRowNumber(hashTable_[slot]);
        hashTable_[slot] = entry;
        ++globalRowNumber;
      }
    }
  }

  // Probe `hashTable_` with all rows of `chunk`: for each probe row, append
  // one row to `result` per build row with the same join key. A result row
  // consists of the join column, the non-join columns of the left side and
  // then those of the right side; `leftIsBuildSide` says which side is left.
  // If at least one row is appended, `localVocab_` and `chunkVocab` are merged
  // into `resultVocab`, so `chunk` and `chunkVocab` may be destroyed
  // afterwards. Can be called once per chunk of the probe side.
  //
  // Requires: `buildHashTable` has been called, the join column of `chunk` is
  // at index 0 and contains no UNDEF, `chunk` is not empty, and `result` has
  // the number of build columns plus the number of probe columns minus 1
  // columns.
  void probeChunk(const IdTableView<0>& chunk, const LocalVocab& chunkVocab,
                  IdTable& result, LocalVocab& resultVocab,
                  bool leftIsBuildSide) const {
    const size_t expectedNumColumns =
        getNumBuildColumns() + chunk.numColumns() - 1;
    AD_CONTRACT_CHECK(!chunk.empty(),
                      "Empty chunk not supported, should be filtered out "
                      "before calling probeChunk");
    AD_CONTRACT_CHECK(result.numColumns() == expectedNumColumns,
                      "result must have ", expectedNumColumns,
                      " columns (build + probe - 1 join column), but has ",
                      result.numColumns());
    AD_CONTRACT_CHECK(!ql::ranges::any_of(chunk.getColumn(0), Id::isUndefinedL),
                      "UNDEF values not supported in the join column.");
    AD_CONTRACT_CHECK(hashTable_.size() != 0);
    const size_t resultSizeBefore = result.size();
    // Each result row consists of the join column, the non-join columns of the
    // left side and then those of the right side.
    const size_t buildStartColumn = leftIsBuildSide ? 1 : chunk.numColumns();
    const size_t probeStartColumn = leftIsBuildSide ? getNumBuildColumns() : 1;
    for (const auto& row : chunk) {
      size_t slot = findSlot(hashKey(row[0]), row[0]);
      // One result row per build row with the same join key. For an empty slot,
      // the global row number is 0 and the loop does not run.
      for (size_t globalRowNumber = getGlobalRowNumber(hashTable_[slot]);
           globalRowNumber != 0; globalRowNumber = next_[globalRowNumber]) {
        auto [partitionIndex, rowIndex] = findPartitionAndRow(globalRowNumber);
        size_t backIndex = result.size();
        result.emplace_back();
        result(backIndex, 0) = row[0];
        // Skip the hash (column 0) and the join column (column 1).
        for (size_t i = 2; i < partitions_[partitionIndex].numColumns(); ++i) {
          result(backIndex, buildStartColumn + i - 2) =
              partitions_[partitionIndex](rowIndex, i);
        }
        // Skip the join column (column 0).
        for (size_t i = 1; i < chunk.numColumns(); ++i) {
          result(backIndex, probeStartColumn + i - 1) = row[i];
        }
      }
    }
    if (result.size() > resultSizeBefore) {
      resultVocab.mergeWith(localVocab_);
      resultVocab.mergeWith(chunkVocab);
    }
  }

 private:
  // `absl::Hash` returns a `size_t`. The hash layout requires all 64 bits: the
  // salt in the upper `numSaltBits_` bits, the radix bits directly below.
  // With a smaller `size_t`, the conversion to `uint64_t` would leave these
  // bits zero: all rows would end up in the same partition, and all salts
  // would be equal, so the salt would filter nothing.
  static_assert(sizeof(size_t) == 8, "`size_t` must have 8 bytes");
  static uint64_t hashKey(const Id val) { return absl::HashOf(val); }
  size_t getNumBuildColumns() const { return partitions_[0].numColumns() - 1; }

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

  // Return the start slot of `hash` in the hash table, in [0,
  // 2^numBucketBits_).
  size_t getBucketBits(uint64_t hash) const {
    return bitMaskForLowerBits(numBucketBits_) & hash;
  }

  // Only called by the repartitioning step, which rebuilds `partitions_`.
  // Not yet implemented.
  void setNumRadixBits(uint64_t numRadixBits) {
    bool isValid =
        numRadixBits <= maxNumRadixBits_ && numRadixBits > numRadixBits_;
    AD_CONTRACT_CHECK(isValid, "numRadixBits must be at most ",
                      maxNumRadixBits_, " and larger than ", numRadixBits_,
                      ", but was ", numRadixBits);
    numRadixBits_ = numRadixBits;
  }

  // Set the hash table size to 2^`numBucketBits` slots. The bucket bits must
  // not overlap with the radix bits, i.e. `numBucketBits` is at most
  // 64 - `numSaltBits_` - `numRadixBits_`. Only called by `prepareHashTable`,
  // once the number of build rows is known.
  void setNumBucketBits(uint64_t numBucketBits) {
    const uint64_t maxNumBucketBits = 64 - numSaltBits_ - numRadixBits_;
    AD_CONTRACT_CHECK(numBucketBits <= maxNumBucketBits,
                      "numBucketBits must be at most ", maxNumBucketBits,
                      " to not overlap with the radix bits, but was ",
                      numBucketBits);
    numBucketBits_ = numBucketBits;
  }

  // Prepare the hash table for the rows currently in `partitions_`: compute
  // `partitionOffsets_`, choose `numBucketBits_` such that there are at least
  // `slotsPerRow_` slots per row (rounded up to a power of two), and allocate
  // `hashTable_` and `next_` with all entries 0 (empty). Only called by
  // `buildHashTable`, after all build chunks have been added.
  // TODO: decide how to handle empty partitions. For now Contract Check.
  void prepareHashTable() {
    size_t globalRowNumber = 1;
    partitionOffsets_.assign(partitions_.size(), 0);
    for (const auto& [i, partition] : ::ranges::views::enumerate(partitions_)) {
      partitionOffsets_[i] = globalRowNumber;
      globalRowNumber += partition.size();
    }
    AD_CONTRACT_CHECK(globalRowNumber > 1);
    size_t numRows = globalRowNumber - 1;
    // The global row number must fit into the lower bits of an entry.
    AD_CONTRACT_CHECK(numRows < (size_t{1} << numRowNumberBits_));
    size_t numSlots = static_cast<size_t>(std::ceil(numRows * slotsPerRow_));
    setNumBucketBits(computeNumBucketBits(numSlots));
    hashTable_.assign(size_t{1} << numBucketBits_, 0);
    next_.assign(numRows + 1, 0);
  }

  // Return the smallest `k` such that 2^`k` >= `numSlots`.
  static constexpr uint64_t computeNumBucketBits(size_t numSlots) {
    return absl::countr_zero<uint64_t>(absl::bit_ceil(numSlots));
  }

  // Return the `hashTable_` entry for the build row with the given global row
  // number, using the salt of `hash`. Requires that `globalRowNumber` fits
  // into `numRowNumberBits_` bits (checked in `prepareHashTable`).
  static constexpr uint64_t buildEntry(uint64_t hash, size_t globalRowNumber) {
    return getSaltBits(hash) |
           (globalRowNumber & bitMaskForLowerBits(numRowNumberBits_));
  }

  // Return the global row number stored in the lower bits of `entry`.
  static constexpr size_t getGlobalRowNumber(uint64_t entry) {
    return entry & bitMaskForLowerBits(numRowNumberBits_);
  }

  // The row is located via findPartitionAndRow.
  Id getJoinKey(size_t globalRowNumber) const {
    auto [partitionIndex, rowIndex] = findPartitionAndRow(globalRowNumber);
    return partitions_[partitionIndex](rowIndex, 1);
  }

  // Return the partition index and the row index within that partition of the
  // build row with the given global row number (> 0), see partitionOffsets_.
  std::pair<size_t, size_t> findPartitionAndRow(size_t globalRowNumber) const {
    AD_CORRECTNESS_CHECK(globalRowNumber >= 1);
    for (size_t i = partitionOffsets_.size(); i > 0; --i) {
      size_t partitionIndex = i - 1;
      if (partitionOffsets_[partitionIndex] <= globalRowNumber) {
        size_t rowIndex = globalRowNumber - partitionOffsets_[partitionIndex];
        return {partitionIndex, rowIndex};
      }
    }
    AD_FAIL();
  }

  // Return the slot of `hashTable_` that contains `key` or, if `key` is not in
  // the table, the empty slot where it would be inserted. Slots are probed
  // linearly from the start slot of `hash`; join keys are only compared if the
  // salts are equal. Requires that `hash` is the hash of `key` and that
  // `prepareHashTable` has been called.
  size_t findSlot(uint64_t hash, Id key) const {
    size_t slot = getBucketBits(hash);
    while (true) {
      const uint64_t entryInSlot = hashTable_[slot];
      if (entryInSlot == 0 ||
          (getSaltBits(entryInSlot) == getSaltBits(hash) &&
           getJoinKey(getGlobalRowNumber(entryInSlot)) == key)) {
        return slot;
      } else {
        slot = (slot >= (hashTable_.size() - 1)) ? 0 : slot + 1;
      }
    }
  }

  void appendResultRow() const {}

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
  FRIEND_TEST(HashJoin, getGlobalRowNumber);
  FRIEND_TEST(HashJoin, buildEntry);
  FRIEND_TEST(HashJoin, buildEntryRoundtrip);
  FRIEND_TEST(HashJoin, getJoinKey);
  FRIEND_TEST(HashJoin, prepareHashTable);
  FRIEND_TEST(HashJoin, findSlot);
  FRIEND_TEST(HashJoin, buildHashTable);
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_HASHJOIN_H
