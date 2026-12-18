// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/RuntimeJoinFilter.h"

#include <absl/strings/str_cat.h>

#include "global/RuntimeParameters.h"
#include "util/InputRangeUtils.h"
#include "util/Iterators.h"
#include "util/Log.h"

// _____________________________________________________________________________
RuntimeJoinFilter::RuntimeJoinFilter(
    Result::LazyResult input, ColumnIndex joinColumn,
    Permutation::MetadataAndBlocks metaBlocks, bool filterJoinSide,
    ad_utility::AllocatorWithLimit<Id> allocator,
    std::optional<Permutation::MetadataAndBlocks> blocksOfOtherScan,
    absl::AnyInvocable<void(std::string)> addWarning)
    : generator_{std::move(input)},
      joinColumn_{joinColumn},
      metaBlocks_{std::move(metaBlocks)},
      numBlocksAll_{metaBlocks_.sizeBlockMetadata_},
      blocksMatchingOtherScan_{
          qlm::Allocator<CompressedBlockMetadata>{allocator}},
      filterJoinSide_{filterJoinSide},
      maxBytesBuffered_{
          getRuntimeParameter<
              &RuntimeParameters::runtimeJoinFilterMaxBufferSize_>()
              .getBytes()},
      allocator_{std::move(allocator)},
      addWarning_{std::move(addWarning)} {
  if (!blocksOfOtherScan.has_value()) {
    return;
  }
  // `getBlocksForJoin` returns copies of the matching blocks. They are moved
  // to `blocksMatchingOtherScan_`, so that they count against the memory limit
  // of the query, and `metaBlocks_` then refers to them instead of the blocks
  // of the permutation.
  auto blocks = std::move(CompressedRelationReader::getBlocksForJoin(
      metaBlocks_, blocksOfOtherScan.value())[0]);
  blocksMatchingOtherScan_.assign(std::make_move_iterator(blocks.begin()),
                                  std::make_move_iterator(blocks.end()));
  BlockMetadataSpan span{blocksMatchingOtherScan_};
  metaBlocks_.blockMetadata_ = {BlockMetadataRange{span.begin(), span.end()}};
  metaBlocks_.sizeBlockMetadata_ = blocksMatchingOtherScan_.size();
}

// _____________________________________________________________________________
RuntimeJoinFilter::RuntimeJoinFilter(
    std::shared_ptr<const Result> input, ColumnIndex joinColumn,
    Permutation::MetadataAndBlocks metaBlocks, bool filterJoinSide,
    ad_utility::AllocatorWithLimit<Id> allocator,
    std::optional<Permutation::MetadataAndBlocks> blocksOfOtherScan,
    absl::AnyInvocable<void(std::string)> addWarning)
    : RuntimeJoinFilter{input->isFullyMaterialized() ? Result::LazyResult{}
                                                     : input->idTables(),
                        joinColumn,
                        std::move(metaBlocks),
                        filterJoinSide,
                        std::move(allocator),
                        std::move(blocksOfOtherScan),
                        std::move(addWarning)} {
  if (input->isFullyMaterialized()) {
    materializedInput_ = std::move(input);
  }
}

// _____________________________________________________________________________
std::optional<ConstIdColumnRef> RuntimeJoinFilter::materializedJoinColumn()
    const {
  if (!materializedInput_) {
    return std::nullopt;
  }
  return materializedInput_->idTableView().getColumn(joinColumn_);
}

// _____________________________________________________________________________
void RuntimeJoinFilter::advanceInput() {
  if (!iterator_.has_value()) {
    iterator_ = generator_.begin();
  } else if (iterator_.value() != generator_.end()) {
    ++iterator_.value();
  }
}

// _____________________________________________________________________________
void RuntimeJoinFilter::advanceInputToNextNonEmptyTable() {
  bool firstStep = !iterator_.has_value();
  advanceInput();
  auto& iterator = iterator_.value();
  iterator = ql::ranges::find_if(
      iterator, generator_.end(),
      [](const auto& pair) { return !pair.idTable_.empty(); });
  bool foundNonEmptyTable = iterator_ != generator_.end();
  if (!foundNonEmptyTable) {
    status_ = Status::BothSidesExhausted;
  }
  // Set the undef flag if the first table is undefined.
  if (firstStep) {
    hasUndef_ = foundNonEmptyTable &&
                iterator->idTable_.at(0, joinColumn_).isUndefined();
  }
}

// _____________________________________________________________________________
void RuntimeJoinFilter::pushDummyBlockIfBufferTooLarge() {
  constexpr int maxBufferSize = 5;
  if (prefetchedValues_.size() <= maxBufferSize) {
    return;
  }
  // Find the last value in the join column of the last prefetched table.
  const auto& lastPrefetched = prefetchedValues_.back();
  auto lastJoinColumn = lastPrefetched.idTable_.getColumn(joinColumn_);
  AD_CORRECTNESS_CHECK(!lastJoinColumn.empty());
  Id lastValue = lastJoinColumn.back();
  const auto& metaBlockView = metaBlocks_.getBlockMetadataView();

  // If there are no more blocks left in the index scan, we can't push a
  // dummy block. This should never happen, as `pushDummyBlock...` is never
  // called under these conditions.
  AD_CORRECTNESS_CHECK(!ql::ranges::empty(metaBlockView));

  const auto& block = *metaBlockView.begin();
  AD_CORRECTNESS_CHECK(CompressedRelationReader::getRelevantIdFromTriple(
                           block.firstTriple_, metaBlocks_) > lastValue);
  // Found a suitable block, add it to pendingBlocks.
  bytesOfPendingBlocks_ += block.numBytes();
  pendingBlocks_.push_back(block);
  lastEntryInBlocks_ = CompressedRelationReader::getRelevantIdFromTriple(
      block.lastTriple_, metaBlocks_);
  metaBlocks_.removePrefix(1);
}

// _____________________________________________________________________________
void RuntimeJoinFilter::fetch() {
  while (!disabled_ &&
         (prefetchedValues_.empty() ||
          (pendingBlocks_.empty() && status_ == Status::Running))) {
    advanceInputToNextNonEmptyTable();
    if (status_ == Status::BothSidesExhausted) {
      return;
    }
    auto& idTable = iterator_.value()->idTable_;
    auto joinColumn = idTable.getColumn(joinColumn_);
    AD_EXPENSIVE_CHECK(ql::ranges::is_sorted(joinColumn));
    AD_CORRECTNESS_CHECK(!joinColumn.empty());
    // Skip processing for undef case, it will be handled differently
    if (hasUndef_) {
      return;
    }
    AD_CORRECTNESS_CHECK(!joinColumn[0].isUndefined());
    auto [newBlocks, numBlocksCompletelyHandled] =
        CompressedRelationReader::getBlocksForJoin(joinColumn, metaBlocks_);
    // The first `numBlocksCompletelyHandled` are either contained in
    // `newBlocks` or can never match any entry that is larger than the
    // entries in `joinColumn` and thus can be ignored from now on.
    metaBlocks_.removePrefix(numBlocksCompletelyHandled);

    const bool newBlockWasFound = !newBlocks.empty();
    const bool joinColumnMatchesPreviouslyYieldedBlock =
        joinColumn[0] <= lastEntryInBlocks_.value_or(Id::makeUndefined());

    bool joinSideMatches =
        newBlockWasFound || joinColumnMatchesPreviouslyYieldedBlock;
    bool joinSideBlockWillBeYielded = !filterJoinSide_ || joinSideMatches;
    bool scanSideExhausted = metaBlocks_.blockMetadata_.empty();

    if (newBlockWasFound) {
      lastEntryInBlocks_ = CompressedRelationReader::getRelevantIdFromTriple(
          newBlocks.back().lastTriple_, metaBlocks_);
      for (auto& block : newBlocks) {
        bytesOfPendingBlocks_ += block.numBytes();
        pendingBlocks_.push_back(std::move(block));
      }
    }
    if (joinSideBlockWillBeYielded) {
      bytesOfPrefetchedValues_ += iterator_.value()->approximateNumBytes();
      prefetchedValues_.push_back(std::move(*iterator_.value()));
    }

    if (scanSideExhausted) {
      // The `!joinSideMatches` condition is important, because following
      // `joinColumns` from the join side might still match the last block
      // that we previously have yielded.
      //
      // NOTE: If we don't filter the join side, then its remaining elements
      // still have to be yielded, but this is done by the generator for the
      // join side.
      if (!joinSideMatches) {
        status_ = Status::BothSidesExhausted;
        return;
      }
      status_ = Status::ScanSideExhausted;
    }

    if (!newBlockWasFound && joinSideBlockWillBeYielded && !scanSideExhausted) {
      pushDummyBlockIfBufferTooLarge();
    }
    disableIfBuffersAreTooLarge();
  }
}

// _____________________________________________________________________________
void RuntimeJoinFilter::disableIfBuffersAreTooLarge() {
  // A single buffered table doesn't count, however large it is: the join side
  // reads it next and then holds it anyway, so neither side is ahead of the
  // other.
  size_t bytesBuffered =
      bytesOfPendingBlocks_ +
      (prefetchedValues_.size() > 1 ? bytesOfPrefetchedValues_ : 0);
  // The two limits from the class comment. The buffered tables are allocated by
  // the allocator, so the second one is `bytesBuffered <= (bytesBuffered +
  // memoryLeft) / maxShareOfMemoryLeft`, written such that it doesn't overflow
  // for an unlimited allocator.
  size_t memoryLeft = allocator_.amountMemoryLeft().getBytes();
  if (bytesBuffered <= maxBytesBuffered_ &&
      bytesBuffered * (maxShareOfMemoryLeft - 1) <= memoryLeft) {
    return;
  }
  disable();
  auto warning = absl::StrCat(
      "A runtime join filter was disabled, because one side of the join was "
      "consumed far ahead of the other, e.g. because of a selective FILTER, so "
      "that ",
      ad_utility::MemorySize::bytes(bytesBuffered).asString(),
      " had to be buffered (", prefetchedValues_.size(),
      " tables of the input, ", pendingBlocks_.size(),
      " blocks of the scan). The scan now reads all its remaining blocks. The "
      "buffers may use at most 1/",
      maxShareOfMemoryLeft,
      " of the memory that is left for queries, and at most the value of the "
      "runtime parameter `runtime-join-filter-max-buffer-size`.");
  AD_LOG_WARN << warning << std::endl;
  addWarning_(std::move(warning));
}

// _____________________________________________________________________________
void RuntimeJoinFilter::disable() {
  // If the input is exhausted, then nothing more is buffered, and the scan only
  // has to read the blocks that are already pending. A fully materialized
  // input is never buffered.
  if (status_ == Status::BothSidesExhausted || materializedInput_) {
    return;
  }
  disabled_ = true;
}

// _____________________________________________________________________________
bool RuntimeJoinFilter::hasUndef() {
  if (!iterator_.has_value()) {
    fetch();
  }
  return hasUndef_;
}

// _____________________________________________________________________________
std::vector<CompressedBlockMetadata> RuntimeJoinFilter::nextBlocksForScan() {
  while (pendingBlocks_.empty() && !disabled_) {
    // The scan side also ends when only the scan side is exhausted.
    if (status_ != Status::Running) {
      return {};
    }
    fetch();
  }
  if (pendingBlocks_.empty()) {
    // The filter is disabled. Hand out the remaining blocks in chunks.
    std::vector<CompressedBlockMetadata> result;
    ql::ranges::copy(metaBlocks_.getBlockMetadataView() |
                         ql::views::take(numBlocksPerChunkWhenDisabled),
                     std::back_inserter(result));
    metaBlocks_.removePrefix(result.size());
    return result;
  }
  bytesOfPendingBlocks_ = 0;
  return std::exchange(pendingBlocks_, {});
}

// _____________________________________________________________________________
Result::LazyResult RuntimeJoinFilter::joinSide(
    std::shared_ptr<RuntimeJoinFilter> self) {
  AD_CONTRACT_CHECK(!self->joinSideWasCreated_,
                    "`joinSide()` must be called at most once.");
  AD_CORRECTNESS_CHECK(!self->materializedInput_,
                       "A fully materialized input has no join side.");
  self->joinSideWasCreated_ = true;
  using LoopControl = ad_utility::LoopControl<Result::IdTableVocabPair>;

  auto range = ad_utility::InputRangeFromLoopControlGet{[state = std::move(
                                                             self)]() mutable {
    // Handle UNDEF case: pass through remaining input
    if (state->hasUndef()) {
      if (!state->iterator_.has_value()) {
        state->iterator_ = state->generator_.begin();
      }
      return LoopControl::breakWithYieldAll(ql::ranges::subrange(
          state->iterator_.value(), state->generator_.end()));
    }

    auto& prefetched = state->prefetchedValues_;

    if (prefetched.empty() && state->status_ != Status::BothSidesExhausted) {
      state->fetch();
    }

    if (prefetched.empty()) {
      AD_CORRECTNESS_CHECK(state->status_ == Status::BothSidesExhausted ||
                           state->disabled_);
      // The remaining tables of the input can't match the scan, unless the
      // join side isn't filtered or the filter is disabled.
      if (state->filterJoinSide_ && !state->disabled_) {
        return LoopControl::makeBreak();
      }
      // The table at `iterator_` has already been handled by `fetch()`.
      state->advanceInput();
      return LoopControl::breakWithYieldAll(
          ql::ranges::subrange(state->iterator_.value(),
                               state->generator_.end()) |
          ql::views::filter(
              [](const auto& block) { return !block.idTable_.empty(); }));
    }

    // Make a defensive copy of the values to avoid modification during
    // iteration when yielding.
    auto copy = std::move(prefetched);
    prefetched.clear();
    state->bytesOfPrefetchedValues_ = 0;

    // Yield all the newly found values
    return LoopControl::yieldAll(std::move(copy));
  }};
  return Result::LazyResult{std::move(range)};
}
