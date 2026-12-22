// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RECURSIVECHUNKMERGER_H
#define QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RECURSIVECHUNKMERGER_H

#include <cstddef>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "backports/span.h"
#include "util/Exception.h"
#include "util/Iterators.h"
#include "util/NoCopyNoMove.h"
#include "util/memorySize/MemorySize.h"
#include "util/parallelBlockMerge/ChunkMerger.h"
#include "util/parallelBlockMerge/RecursiveMerger.h"
#include "util/parallelBlockMerge/RunsInputPolicy.h"

namespace ad_utility::parallelBlockMerge::detail {

// The counterpart of the `ChunkMerger` for inputs for which
// `mergesChunksRecursively` holds: merge a single chunk with a
// `RecursiveMerger` instead of a heap over all the runs. The interface is the
// same as that of the `ChunkMerger`.
//
// NOTE: The first call to `get()` reads all the blocks of the chunk and merges
// all of its elements, so in contrast to the `ChunkMerger` the memory is
// proportional to the size of the chunk (in addition to one block per run,
// which is shared with the other chunks, see `SharedInputBlocks`).
template <typename Input, typename Comparator>
class RecursiveChunkMerger
    : public ad_utility::InputRangeFromGet<OutputBlockT<Input>>,
      public ad_utility::NoCopyNoMove {
 public:
  using Block = typename Input::Block;
  using OutputBlock = OutputBlockT<Input>;
  using Element = typename Input::Element;
  using State = MergeState<Input, Comparator>;

 private:
  std::shared_ptr<const State> state_;
  size_t chunkIdx_;
  // The blocks that hold the elements of this chunk, and the merger that refers
  // to these elements. Both are empty before the first call to `get()`, and
  // after all the elements have been copied to output blocks.
  std::vector<std::shared_ptr<const Block>> blocks_;
  std::optional<RecursiveMerger<Element>> merger_;
  bool isInitialized_ = false;

 public:
  // Construct from the shared `state` (which must not be `nullptr`) and the
  // index of the chunk to merge.
  RecursiveChunkMerger(std::shared_ptr<const State> state, size_t chunkIdx)
      : state_{std::move(state)}, chunkIdx_{chunkIdx} {
    AD_CONTRACT_CHECK(state_ != nullptr);
    AD_CONTRACT_CHECK(chunkIdx_ < state_->chunkBoundaries_.size());
  }

  // Return the next output block, or `std::nullopt` if the chunk is exhausted,
  // see `ChunkMerger::get`.
  std::optional<OutputBlock> get() override {
    if (!std::exchange(isInitialized_, true)) {
      initialize();
    }
    if (!merger_.has_value()) {
      return std::nullopt;
    }
    const Input& input = state_->input_;
    const auto& outputBlockSize = state_->options_.outputBlockSize;
    auto block = input.makeEmptyBlock();
    ChunkMerger<false, Input, Comparator>::reserveBlockIfPossible(
        input, block, state_->options_);
    size_t numElements = 0;
    MemorySize memory = MemorySize::bytes(0);
    while (!merger_->empty() &&
           !outputBlockSize.isBlockLargeEnough(numElements, memory)) {
      const Element& element = merger_->next();
      memory += input.memorySizeOfElement(element);
      input.appendToBlock(block, element);
      ++numElements;
    }
    if (merger_->empty()) {
      releaseInput();
    }
    state_->cancellationHandle_->throwIfCancelled();
    return block;
  }

 private:
  // Read all the blocks of this chunk and merge them.
  void initialize() {
    const auto& sharedBlocks = state_->sharedBlocks_.value();
    const size_t numRuns = state_->input_.numRuns();
    std::vector<ql::span<const Element>> sequences;
    sequences.reserve(numRuns);
    blocks_.reserve(numRuns);
    // Neighboring chunks are typically initialized at the same time and need
    // the same blocks. Each of them starts with a different run, so that they
    // share the work of reading these blocks instead of waiting for each other.
    const size_t firstRun =
        numRuns * chunkIdx_ / state_->chunkBoundaries_.size();
    for (size_t i = 0; i < numRuns; ++i) {
      const size_t runIdx = (firstRun + i) % numRuns;
      auto [beginBlock, endBlock] = sharedBlocks.blockRange(runIdx, chunkIdx_);
      for (size_t blockIdx = beginBlock; blockIdx < endBlock; ++blockIdx) {
        auto [block, begin, end] =
            sharedBlocks.acquire(runIdx, blockIdx, chunkIdx_);
        if (begin < end) {
          sequences.emplace_back(&(*block)[begin], end - begin);
          blocks_.push_back(std::move(block));
        }
      }
      if (i % 256 == 0) {
        state_->cancellationHandle_->throwIfCancelled();
      }
    }
    merger_.emplace(sequences, state_->comparator_,
                    [](const Element& a, const Element& b) {
                      return Input::areIdentical(a, b);
                    });
    if (merger_->empty()) {
      releaseInput();
    }
  }

  // Release the memory of the input as soon as it has been merged, and not only
  // when the output of this chunk has been consumed.
  void releaseInput() {
    merger_.reset();
    blocks_ = {};
  }
};

// The class that merges a single chunk of a merge of the `Input`.
template <bool moveElements, typename Input, typename Comparator>
using ChunkMergerFor =
    std::conditional_t<mergesChunksRecursively<Input>,
                       RecursiveChunkMerger<Input, Comparator>,
                       ChunkMerger<moveElements, Input, Comparator>>;

}  // namespace ad_utility::parallelBlockMerge::detail

#endif  // QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RECURSIVECHUNKMERGER_H
