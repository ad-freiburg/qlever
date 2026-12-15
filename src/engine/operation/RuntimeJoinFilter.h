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

// The lazy input of a join (the "join side") that restricts an `IndexScan`
// (the "scan side") to the blocks that can match one of its values in the join
// column, and vice versa. The scan can be anywhere in the other input of the
// join, see `Operation::getLazyResultWithRuntimeJoinFilter`.
//
// Both sides read the input via this class: whichever side needs the next
// table pulls it from the input, and the table stays buffered until the join
// side yields it. Likewise, the blocks found for the scan stay buffered until
// the scan side reads them. This is cheap as long as both sides are consumed in
// step, which `Operation::tryCopyPathToStreamedScan` makes sure of in all cases
// we know of. If one side is still consumed far ahead of the other, the buffers
// grow beyond the runtime parameter `runtime-join-filter-max-buffer-size`. The
// filter is then disabled (see `disable()`), and a warning is logged and added
// via the callback of `setWarningCallback`. This keeps the memory bounded.
//
// NOTE: Both sides must be consumed from the same thread or with proper
// synchronization between the threads (as given by the lazy joins, which never
// run the producing and the consuming thread at the same time).
class RuntimeJoinFilter {
 public:
  // `input` yields the tables of the join side, `joinColumn` is their join
  // column, and `metaBlocks` are the blocks of the scan. If `filterJoinSide` is
  // true, then the join side skips the tables of the input that can't match any
  // block of the scan. This is only correct if the join drops the rows of the
  // join side that have no match (inner join).
  RuntimeJoinFilter(Result::LazyResult input, ColumnIndex joinColumn,
                    Permutation::MetadataAndBlocks metaBlocks,
                    bool filterJoinSide);

  // Like the above, but for a `Result`. If `input` is fully materialized, then
  // there is no join side (the join uses `input` as it is), and the scan only
  // reads the blocks that match `materializedJoinColumn()`.
  RuntimeJoinFilter(std::shared_ptr<const Result> input, ColumnIndex joinColumn,
                    Permutation::MetadataAndBlocks metaBlocks,
                    bool filterJoinSide);

  // For the scan: The join column of the input if it is fully materialized,
  // else `std::nullopt`. The scan then reads the blocks that match this column
  // directly, without `nextBlocksForScan` (see `IndexScan::computeResult`).
  std::optional<ConstIdColumnRef> materializedJoinColumn() const;

  // Return the join side. Must be called at most once.
  static Result::LazyResult joinSide(std::shared_ptr<RuntimeJoinFilter> self);

  // For the scan: Return true if the input has UNDEF values in the join column
  // (the scan then has to read all its blocks).
  bool hasUndef();

  // For the scan: Return the next blocks to read, or an empty vector if there
  // are no more matching blocks.
  std::vector<CompressedBlockMetadata> nextBlocksForScan();

  // For the scan: Return the total number of blocks of the scan.
  size_t numBlocksAll() const { return metaBlocks_.sizeBlockMetadata_; }

  // Stop restricting: From now on, the scan reads all its remaining blocks, and
  // the join side yields all remaining tables of the input. The tables and
  // blocks that are already buffered are still handed out. This is used when
  // one side will never be consumed (e.g. because the result of the scan is
  // read from the cache), and when the buffers grow too large.
  void disable();

  // Return true if `disable()` has been called and had an effect.
  bool isDisabled() const { return disabled_; }

  // Set the function that is called with a warning when the buffers grow too
  // large (see above).
  void setWarningCallback(absl::AnyInvocable<void(std::string)> addWarning) {
    addWarning_ = std::move(addWarning);
  }

 private:
  enum struct Status { Running, ScanSideExhausted, BothSidesExhausted };

  // The number of blocks that `nextBlocksForScan` returns at once after
  // `disable()`, so that the metadata of all blocks isn't copied at once.
  static constexpr size_t numBlocksPerChunkWhenDisabled = 100;

  // The input that yields the tables to be joined with the index scan.
  Result::LazyResult generator_;
  // The input if it is fully materialized (then `generator_` is empty).
  std::shared_ptr<const Result> materializedInput_;
  // The column index of the join column in the tables of the input.
  ColumnIndex joinColumn_;
  // Metadata and blocks of the scan.
  Permutation::MetadataAndBlocks metaBlocks_;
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
  // The (approximate) memory of the tables in `prefetchedValues_` and the
  // blocks in `pendingBlocks_`, and the limit for their sum.
  size_t bytesOfPrefetchedValues_ = 0;
  size_t bytesOfPendingBlocks_ = 0;
  size_t maxBytesBuffered_;
  // See `setWarningCallback`.
  absl::AnyInvocable<void(std::string)> addWarning_;

  // Disable the filter with a warning if the buffers are larger than
  // `maxBytesBuffered_`.
  void disableIfBuffersAreTooLarge();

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
