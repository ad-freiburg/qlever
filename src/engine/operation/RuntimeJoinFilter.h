// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_RUNTIMEJOINFILTER_H
#define QLEVER_SRC_ENGINE_OPERATION_RUNTIMEJOINFILTER_H

#include <absl/container/inlined_vector.h>
#include <absl/functional/any_invocable.h>

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "engine/Result.h"
#include "index/Permutation.h"
#include "util/AllocatorWithLimit.h"
#include "util/ContainersWithAllocator.h"
#include "util/NoCopyNoMove.h"

// The lazy input of a join (the "join side") that restricts an `IndexScan`
// (the "scan side") to the blocks that can match one of its values in the join
// column, and vice versa. The scan can be anywhere in the other input of the
// join, see `Operation::getLazyResultWithRuntimeJoinFilter`.
//
// Both sides read the input via this class: whichever side needs the next
// table pulls it from the input, and the table stays buffered until the join
// side yields it. Likewise, the blocks found for the scan stay buffered until
// the scan side reads them. This is cheap as long as both sides are consumed in
// step (see `Operation::tryCopyPathToStreamedScan`). But one side may still be
// consumed far ahead of the other, e.g. if a selective `FILTER` between the
// scan and the join discards all rows of many blocks: then the join reads the
// scan side until the `FILTER` yields a row, and all tables of the input that
// were needed to find these blocks are buffered. The memory of the buffers is
// limited in two ways:
//
// 1. By the runtime parameter `runtime-join-filter-max-buffer-size` (default
//    10 MB), a fixed limit for each filter.
// 2. By `1 / maxShareOfMemoryLeft` of the memory that the query would have
//    left without the buffers (see `allocator_`). This limit is smaller than
//    the first one if the query is close to its memory limit, e.g. because
//    it already holds large results or the server has little memory for
//    queries.
//
// If either limit is exceeded, the filter is disabled (see `disable()`), and a
// warning is logged and passed to `addWarning` (see the constructor). This
// keeps the memory bounded. A single buffered table of the input doesn't count
// against the limits, because the join side yields it next, so the join holds
// it also without the filter.
//
// NOTE 1: Both sides must be consumed from the same thread or with proper
// synchronization between the threads (as given by the lazy joins, which never
// run the producing and the consuming thread at the same time).
//
// NOTE 2: `metaBlocks_` may refer to `blocksMatchingOtherScan_` of the same
// object, so the class can't be copied or moved.
class RuntimeJoinFilter : public ad_utility::NoCopyNoMove {
 public:
  // `input` yields the tables of the join side, `joinColumn` is their join
  // column, and `metaBlocks` are the blocks of the scan. If `filterJoinSide` is
  // true, then the join side skips the tables of the input that can't match any
  // block of the scan. This is only correct if the join drops the rows of the
  // join side that have no match (inner join). `allocator` tells how much
  // memory is left for the buffers. If `blocksOfOtherScan` is set, the scan is
  // also joined with another scan, which has these blocks, and only reads the
  // blocks that can match them (see `JoinImpl::copyPathToStreamedScan`). These
  // blocks are stored in this filter and allocated with `allocator`.
  // `addWarning` is called with a warning when the filter is disabled because
  // its buffers grow too large (see above).
  RuntimeJoinFilter(
      Result::LazyResult input, ColumnIndex joinColumn,
      Permutation::MetadataAndBlocks metaBlocks, bool filterJoinSide,
      ad_utility::AllocatorWithLimit<Id> allocator,
      std::optional<Permutation::MetadataAndBlocks> blocksOfOtherScan,
      absl::AnyInvocable<void(std::string)> addWarning);

  // Like the above, but for a `Result`. If `input` is fully materialized, then
  // there is no join side (the join uses `input` as it is), and the scan only
  // reads the blocks that match `materializedJoinColumn()`.
  RuntimeJoinFilter(
      std::shared_ptr<const Result> input, ColumnIndex joinColumn,
      Permutation::MetadataAndBlocks metaBlocks, bool filterJoinSide,
      ad_utility::AllocatorWithLimit<Id> allocator,
      std::optional<Permutation::MetadataAndBlocks> blocksOfOtherScan,
      absl::AnyInvocable<void(std::string)> addWarning);

  // For the scan: The join column of the input if it is fully materialized,
  // else `std::nullopt`. The scan then reads the blocks of
  // `metadataAndBlocks()` that match this column directly, without
  // `nextBlocksForScan` (see `IndexScan::computeResult`).
  std::optional<ConstIdColumnRef> materializedJoinColumn() const;

  // For the scan with a fully materialized input: The blocks it may read (see
  // the constructor).
  const Permutation::MetadataAndBlocks& metadataAndBlocks() const {
    return metaBlocks_;
  }

  // Return the join side. Must be called at most once.
  static Result::LazyResult joinSide(std::shared_ptr<RuntimeJoinFilter> self);

  // For the scan: Return true if the input has UNDEF values in the join column
  // (the scan then has to read all its blocks).
  bool hasUndef();

  // For the scan: Return the next blocks to read, or an empty vector if there
  // are no more matching blocks.
  std::vector<CompressedBlockMetadata> nextBlocksForScan();

  // For the scan: Return the total number of blocks of the scan.
  size_t numBlocksAll() const { return numBlocksAll_; }

  // Stop restricting: From now on, the scan reads all its remaining blocks, and
  // the join side yields all remaining tables of the input. The tables and
  // blocks that are already buffered are still handed out. This is used when
  // one side will never be consumed (e.g. because the result of the scan is
  // read from the cache), and when the buffers grow too large.
  void disable();

 private:
  enum struct Status { Running, ScanSideExhausted, BothSidesExhausted };

  // See the class comment. The buffered tables are only released when the join
  // reads them, also after the filter is disabled, so the rest of the query
  // still needs most of the memory.
  static constexpr size_t maxShareOfMemoryLeft = 8;

  // The number of blocks that `nextBlocksForScan` returns at once after
  // `disable()`, so that the metadata of all blocks isn't copied at once.
  static constexpr size_t numBlocksPerChunkWhenDisabled = 100;

  // The input that yields the tables to be joined with the index scan.
  Result::LazyResult generator_;
  // The input if it is fully materialized (then `generator_` is empty).
  std::shared_ptr<const Result> materializedInput_;
  // The column index of the join column in the tables of the input.
  ColumnIndex joinColumn_;
  // Metadata and blocks of the scan that are still to be considered. Its block
  // ranges don't own the blocks: they refer to the block metadata of the
  // permutation (owned by the index), or to `blocksMatchingOtherScan_`.
  Permutation::MetadataAndBlocks metaBlocks_;
  // See `numBlocksAll()`.
  size_t numBlocksAll_;
  // Only used if the constructor gets `blocksOfOtherScan`: copies of the blocks
  // of the scan that can match these blocks, to which `metaBlocks_` then
  // refers. This takes one `CompressedBlockMetadata` per block, up to all
  // blocks of the scan if the join with the other scan is not selective. The
  // join of the two scans without this filter stores the same blocks (see
  // `JoinImpl::computeResultForTwoIndexScans`).
  qlm::vector<CompressedBlockMetadata> blocksMatchingOtherScan_;
  // See the constructor.
  bool filterJoinSide_ = true;
  // True once `joinSide()` has been called.
  bool joinSideWasCreated_ = false;
  // The iterator of the generator that is currently being consumed.
  std::optional<Result::LazyResult::iterator> iterator_ = std::nullopt;
  // Values returned by the generator that have not been re-yielded yet.
  // Typically we expect only 3 or less values to be prefetched (this is an
  // implementation detail of `BlockZipperJoinImpl`).
  using PrefetchStorage = absl::InlinedVector<Result::IdTableVocabPair, 3>;
  PrefetchStorage prefetchedValues_{};
  // Metadata of blocks that still need to be read.
  std::vector<CompressedBlockMetadata> pendingBlocks_{};
  // The join column entry in the last block that has already been fetched.
  std::optional<Id> lastEntryInBlocks_ = std::nullopt;
  // Indicates if the generator has yielded any undefined values.
  bool hasUndef_ = false;
  // The state of the two sides.
  //
  // NOTE: `ScanSideExhausted` is needed because when all blocks of the scan
  // have been handed out, the following tables of the join side might still
  // match the last of these blocks.
  Status status_ = Status::Running;
  // See `disable()`.
  bool disabled_ = false;
  // The memory of the tables in `prefetchedValues_` (approximate, see
  // `Result::IdTableVocabPair::approximateNumBytes`) and of the blocks in
  // `pendingBlocks_`, and the limit for their sum (see the class comment).
  size_t bytesOfPrefetchedValues_ = 0;
  size_t bytesOfPendingBlocks_ = 0;
  size_t maxBytesBuffered_;
  ad_utility::AllocatorWithLimit<Id> allocator_;
  // See the constructor.
  absl::AnyInvocable<void(std::string)> addWarning_;

  // Disable the filter with a warning if the buffers are too large (see the
  // class comment).
  void disableIfBuffersAreTooLarge();

  // Advance `iterator_` by one table (or set it to the first table). Does
  // nothing if the input is exhausted.
  void advanceInput();

  // Advance `iterator_` to the next non-empty table. For the first such table,
  // set `hasUndef_` to true if its first join column entry is undefined. Set
  // `status_` to `BothSidesExhausted` if the generator has been fully consumed.
  void advanceInputToNextNonEmptyTable();

  // If the buffer for the tables from the join side has grown too large
  // (typically when the join side is not filtered), add a dummy block to the
  // pending blocks, that is, the next block of the scan, which might match
  // nothing on the join side. This is used in `fetch()` to enforce the
  // invariant that it returns with non-empty next values for both sides.
  void pushDummyBlockIfBufferTooLarge();

  // Consume the next non-empty table from the generator and calculate the next
  // matching blocks from the index scan. This function guarantees that after
  // it returns, both `prefetchedValues_` and `pendingBlocks_` contain at least
  // one element, unless the respective side is exhausted or the filter is
  // disabled.
  void fetch();
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_RUNTIMEJOINFILTER_H
