// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/RuntimeJoinFilter.h"

#include "util/InputRangeUtils.h"
#include "util/Iterators.h"

// _____________________________________________________________________________
RuntimeJoinFilter::RuntimeJoinFilter(Result::LazyResult input,
                                     ColumnIndex joinColumn,
                                     Permutation::MetadataAndBlocks metaBlocks,
                                     bool filterJoinSide)
    : generator_{std::move(input)},
      joinColumn_{joinColumn},
      metaBlocks_{std::move(metaBlocks)},
      filterJoinSide_{filterJoinSide} {}

// _____________________________________________________________________________
RuntimeJoinFilter::RuntimeJoinFilter(std::shared_ptr<const Result> input,
                                     ColumnIndex joinColumn,
                                     Permutation::MetadataAndBlocks metaBlocks,
                                     bool filterJoinSide)
    : RuntimeJoinFilter{input->isFullyMaterialized() ? Result::LazyResult{}
                                                     : input->idTables(),
                        joinColumn, std::move(metaBlocks), filterJoinSide} {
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
void RuntimeJoinFilter::advanceInputToNextNonEmptyTable() {
  bool firstStep = !iterator_.has_value();
  if (iterator_.has_value()) {
    ++iterator_.value();
  } else {
    iterator_ = generator_.begin();
  }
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
  pendingBlocks_.push_back(block);
  lastEntryInBlocks_ = CompressedRelationReader::getRelevantIdFromTriple(
      block.lastTriple_, metaBlocks_);
  metaBlocks_.removePrefix(1);
}

// _____________________________________________________________________________
void RuntimeJoinFilter::fetch() {
  while (prefetchedValues_.empty() ||
         (pendingBlocks_.empty() && status_ == Status::Running)) {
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
      ql::ranges::move(newBlocks, std::back_inserter(pendingBlocks_));
    }
    if (joinSideBlockWillBeYielded) {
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
  }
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
  while (pendingBlocks_.empty()) {
    // The scan side also ends when only the scan side is exhausted.
    if (status_ != Status::Running) {
      return {};
    }
    fetch();
  }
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
      AD_CORRECTNESS_CHECK(state->status_ == Status::BothSidesExhausted);
      // If not filtering join side, yield all remaining elements.
      AD_CORRECTNESS_CHECK(state->iterator_.has_value());
      auto it = state->iterator_.value();
      if (!state->filterJoinSide_ && it != state->generator_.end()) {
        // Advance the iterator past the last value we already yielded.
        ++it;
        return LoopControl::breakWithYieldAll(
            ql::ranges::subrange(it, state->generator_.end()) |
            ql::views::filter(
                [](const auto& block) { return !block.idTable_.empty(); }));
      } else {
        return LoopControl::makeBreak();
      }
    }

    // Make a defensive copy of the values to avoid modification during
    // iteration when yielding.
    auto copy = std::move(prefetched);
    prefetched.clear();

    // Yield all the newly found values
    return LoopControl::yieldAll(std::move(copy));
  }};
  return Result::LazyResult{std::move(range)};
}
