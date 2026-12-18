// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_CHUNKMERGER_H
#define QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_CHUNKMERGER_H

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "backports/concepts.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"
#include "util/Forward.h"
#include "util/Iterators.h"
#include "util/NoCopyNoMove.h"
#include "util/memorySize/MemorySize.h"
#include "util/parallelBlockMerge/MergeHelpers.h"
#include "util/parallelBlockMerge/MergeOptions.h"
#include "util/parallelBlockMerge/RunsInputPolicy.h"

// The merger of a single chunk, together with the state that the mergers of all
// chunks of a merge share. For the terminology (runs, blocks, and chunks) see
// `util/parallelBlockMerge/ParallelBlockMerge.h`, which is the header to read
// first.
namespace ad_utility::parallelBlockMerge {
namespace detail {

// EXPERIMENTAL: Count how many blocks (and elements) the chunks of all merges
// read from their inputs, and how many of these elements they actually use
// (the first and the last block of a run that a chunk reads typically also
// contain elements of the neighboring chunks, which read those blocks again).
// The numbers are printed when the process exits if the environment variable
// `QLEVER_MERGE_STATISTICS` is set.
struct MergeReadStatistics {
  std::atomic<size_t> numBlocksRead_ = 0;
  std::atomic<size_t> numElementsRead_ = 0;
  std::atomic<size_t> numElementsUsed_ = 0;
  // The number of blocks that were actually read from the input, which is
  // smaller than `numBlocksRead_` if the chunks share blocks.
  std::atomic<size_t> numBlocksLoaded_ = 0;
  std::atomic<size_t> numElementsLoaded_ = 0;
  // Count a block with `numElements` that was read from the input.
  template <typename Block>
  Block&& countLoad(Block&& block) {
    numBlocksLoaded_.fetch_add(1, std::memory_order_relaxed);
    numElementsLoaded_.fetch_add(ql::ranges::size(block),
                                 std::memory_order_relaxed);
    return AD_FWD(block);
  }

  static MergeReadStatistics& instance() {
    static MergeReadStatistics statistics;
    return statistics;
  }
  void add(size_t numRead, size_t numUsed) {
    numBlocksRead_.fetch_add(1, std::memory_order_relaxed);
    numElementsRead_.fetch_add(numRead, std::memory_order_relaxed);
    numElementsUsed_.fetch_add(numUsed, std::memory_order_relaxed);
  }
  ~MergeReadStatistics() {
    if (std::getenv("QLEVER_MERGE_STATISTICS") != nullptr) {
      std::cerr << "Merge read statistics: blocks loaded " << numBlocksLoaded_
                << ", elements loaded " << numElementsLoaded_
                << ", blocks read " << numBlocksRead_ << ", elements read "
                << numElementsRead_ << ", elements used " << numElementsUsed_
                << std::endl;
    }
  }
};

// EXPERIMENTAL: The blocks of the input of a merge that several of its chunks
// need: the block of a run that contains the boundary between two chunks is
// the last block of that run for the first chunk and the first one for the
// second chunk (and a block may even contain many chunks completely). Without
// this cache, each of those chunks reads (and decompresses) that block again,
// which costs a multiple of the necessary work as soon as the part of a run
// that a chunk merges is not much larger than a block.
//
// Each block is registered together with the number of chunks that need it
// (`addUser`, before the merge starts). It is then read by the first chunk
// that needs it and kept until the last one has acquired it (`acquire`).
template <typename Block>
class SharedBlockCache {
 private:
  struct Entry {
    std::shared_ptr<const Block> block_;
    size_t numRemainingUsers_ = 0;
    bool isLoading_ = false;
  };
  using Key = std::pair<size_t, size_t>;
  struct Hash {
    size_t operator()(const Key& key) const {
      return std::hash<size_t>{}(key.first * 0x9E3779B97F4A7C15ull +
                                 key.second);
    }
  };
  mutable std::mutex mutex_;
  mutable std::condition_variable loaded_;
  // NOTE: A node-based map, because `acquire` relies on stable references.
  mutable std::unordered_map<Key, Entry, Hash> entries_;

 public:
  // Register one more chunk that needs the `block` of the `run`. Not
  // thread-safe, to be called before the merge starts.
  void addUser(size_t run, size_t block) {
    ++entries_[Key{run, block}].numRemainingUsers_;
  }

  // Remove the blocks that only a single chunk needs, which need no cache.
  void removeExclusiveBlocks() {
    std::erase_if(entries_, [](const auto& keyAndEntry) {
      return keyAndEntry.second.numRemainingUsers_ < 2;
    });
  }

  // Return the `block` of the `run`, which is read via `load()` if no other
  // chunk has read it before. Thread-safe.
  template <typename Load>
  std::shared_ptr<const Block> acquire(size_t run, size_t block,
                                       const Load& load) const {
    std::unique_lock lock{mutex_};
    auto it = entries_.find(Key{run, block});
    if (it == entries_.end()) {
      lock.unlock();
      return std::make_shared<const Block>(load());
    }
    Entry& entry = it->second;
    loaded_.wait(lock, [&entry]() { return !entry.isLoading_; });
    if (entry.block_ == nullptr) {
      entry.isLoading_ = true;
      lock.unlock();
      std::shared_ptr<const Block> loadedBlock;
      try {
        loadedBlock = std::make_shared<const Block>(load());
      } catch (...) {
        lock.lock();
        entry.isLoading_ = false;
        loaded_.notify_all();
        throw;
      }
      lock.lock();
      entry.block_ = std::move(loadedBlock);
      entry.isLoading_ = false;
      loaded_.notify_all();
    }
    auto result = entry.block_;
    AD_CORRECTNESS_CHECK(entry.numRemainingUsers_ > 0);
    if (--entry.numRemainingUsers_ == 0) {
      entries_.erase(it);
    }
    return result;
  }
};

// Everything that a single merge consists of, and that the mergers of its
// chunks share. It is always held by a `shared_ptr`, so that a `ChunkMerger`
// (of which there is one per chunk, created lazily) can keep it alive, no
// matter in which order and on which thread the chunks are merged. This is also
// the only owner of the `input` and the `comparator`, both of which the
// `ChunkMerger`s only refer to.
template <typename Input, typename Comparator>
struct MergeState {
  using Element = typename Input::Element;

  Input input_;
  Comparator comparator_;
  MergeOptions options_;
  // Never `nullptr`, see the constructor below.
  ad_utility::SharedCancellationHandle cancellationHandle_;
  // The boundaries of the chunks, which partition the whole range of elements.
  // Never empty, see `computeChunkBoundaries`.
  std::vector<ChunkBoundary<Element>> chunkBoundaries_;
  // The blocks that several chunks need, see `SharedBlockCache`. Only used if
  // `sharesInputBlocks<Input>`.
  SharedBlockCache<typename Input::Block> blockCache_;

  // NOTE: An explicit constructor (instead of aggregate initialization) is
  // needed so that `std::make_shared` can be used.
  MergeState(Input input, Comparator comparator, MergeOptions options,
             ad_utility::SharedCancellationHandle cancellationHandle,
             std::vector<ChunkBoundary<Element>> chunkBoundaries)
      : input_{std::move(input)},
        comparator_{std::move(comparator)},
        options_{std::move(options)},
        cancellationHandle_{std::move(cancellationHandle)},
        chunkBoundaries_{std::move(chunkBoundaries)} {
    AD_CONTRACT_CHECK(cancellationHandle_ != nullptr);
    AD_CONTRACT_CHECK(!chunkBoundaries_.empty());
    if constexpr (sharesInputBlocks<Input>) {
      registerSharedBlocks();
    }
  }

 private:
  // Register the first and the last block of each run for each chunk in the
  // `blockCache_`. These are the only blocks that several chunks can need,
  // all the other blocks of a chunk lie completely inside of it.
  void registerSharedBlocks() {
    if (chunkBoundaries_.size() < 2) {
      return;
    }
    const size_t numRuns = input_.numRuns();
    for (const auto& boundary : chunkBoundaries_) {
      for (size_t runIdx = 0; runIdx < numRuns; ++runIdx) {
        auto blockRange =
            blockRangeForRun(input_, comparator_, boundary, runIdx);
        if (blockRange.empty()) {
          continue;
        }
        blockCache_.addUser(runIdx, blockRange.firstBlockIdx_);
        if (blockRange.endBlockIdx_ - 1 != blockRange.firstBlockIdx_) {
          blockCache_.addUser(runIdx, blockRange.endBlockIdx_ - 1);
        }
      }
    }
    blockCache_.removeExclusiveBlocks();
  }
};

// Merge that part of the runs of a `MergeState` that lies in the range of the
// chunk with the index `chunkIdx` and yield the result as a lazy range of
// output blocks (see `get()`).
//
// The blocks of the input are read lazily and one at a time per run, and the
// last block of a run is released as soon as that run is exhausted, so the
// memory that a single `ChunkMerger` requires is one input block per run that
// still contributes plus a single output block.
//
// The `Comparator` has to be able to compare two elements. It is also applied
// to the bounds of the chunk, which the `InputConcept` requires to be
// equivalent to actual elements.
//
// If `moveElements` is `true`, then the elements are moved out of the input
// blocks into the output blocks.
CPP_template(bool moveElements, typename Input, typename Comparator)(
            requires InputConcept<Input>)
class ChunkMerger : public ad_utility::InputRangeFromGet<OutputBlockT<Input>>,
                    public ad_utility::NoCopyNoMove {
 public:
  using Block = typename Input::Block;
  using OutputBlock = OutputBlockT<Input>;
  using Element = typename Input::Element;
  using State = MergeState<Input, Comparator>;

 private:
  // The lazy cursor over that part of a single run that lies in the range of
  // the chunk. The current element is `*it_`, and the cursor is exhausted if
  // it has no `block_` (or `it_ == end_`) and there is no further block to
  // read. The `block_` is empty until the first block is read, and again
  // after the cursor is exhausted (so that `Block` need not be default
  // constructible, and so that no dead block is kept alive).
  //
  // NOTE: `it_` and `end_` are iterators into `block_`, so a `Cursor` must not
  // be relocated once it has been set up. This is guaranteed because
  // `cursors_` is reserved to its final capacity before the first
  // `emplace_back` (the `heap_` relies on the very same property).
  // Whether the blocks of the input are shared with the other chunks, see
  // `SharedBlockCache`.
  static constexpr bool sharesBlocks = sharesInputBlocks<Input>;
  struct Cursor {
    using Iterator = ql::ranges::iterator_t<
        std::conditional_t<sharesBlocks, const Block, Block>>;
    using BlockHolder =
        std::conditional_t<sharesBlocks, std::shared_ptr<const Block>,
                           std::optional<Block>>;

    size_t runIdx_;
    size_t nextBlockIdx_;
    size_t endBlockIdx_;
    BlockHolder block_;
    Iterator it_{};
    Iterator end_{};

    Cursor(size_t runIdx, size_t firstBlockIdx, size_t endBlockIdx)
        : runIdx_{runIdx},
          nextBlockIdx_{firstBlockIdx},
          endBlockIdx_{endBlockIdx} {}

    // Whether the cursor currently points to an element of its `block_`.
    bool hasElement() const { return static_cast<bool>(block_) && it_ != end_; }
  };

  std::shared_ptr<const State> state_;
  size_t chunkIdx_;
  std::vector<Cursor> cursors_;
  // The min-heap over the cursors, see `heapComparator()`.
  std::vector<Cursor*> heap_;
  bool isInitialized_ = false;

 public:
  // Construct from the shared `state` (which must not be `nullptr`) and the
  // index of the chunk to merge.
  //
  // NOTE: The merger holds pointers into itself (the `heap_` points into
  // `cursors_`), which is why it is a `NoCopyNoMove`.
  ChunkMerger(std::shared_ptr<const State> state, size_t chunkIdx)
      : state_{std::move(state)}, chunkIdx_{chunkIdx} {
    AD_CONTRACT_CHECK(state_ != nullptr);
    AD_CONTRACT_CHECK(chunkIdx_ < state_->chunkBoundaries_.size());
  }

  // If the number of elements per output block is bounded, reserve the memory
  // of a complete output block up front via `input.reserveBlock`, so that the
  // block doesn't grow in several steps.
  static void reserveBlockIfPossible(const Input& input, OutputBlock& block,
                                     const MergeOptions& options) {
    size_t maxNumElements = options.outputBlockSize.maxNumElements();
    if (maxNumElements != std::numeric_limits<size_t>::max()) {
      input.reserveBlock(block, maxNumElements);
    }
  }

  // Return the next output block, or `std::nullopt` if the chunk is exhausted
  // (the `ChunkMerger` is itself a lazy range of the output blocks of its
  // chunk). The returned block is never empty, because an `OutputBlockSize` is
  // never satisfied by an empty block. This is the only function that performs
  // I/O and it must not be called concurrently for the same `ChunkMerger`.
  std::optional<OutputBlock> get() override {
    initializeIfNecessary();
    if (heap_.empty()) {
      return std::nullopt;
    }
    const Input& input = state_->input_;
    auto block = input.makeEmptyBlock();
    reserveBlockIfPossible(input, block, state_->options_);
    size_t numElements = 0;
    MemorySize memory = MemorySize::bytes(0);
    auto comparator = heapComparator();
    while (!heap_.empty() &&
           !state_->options_.outputBlockSize.isBlockLargeEnough(numElements,
                                                                memory)) {
      ql::ranges::pop_heap(heap_, comparator);
      Cursor* cursor = heap_.back();
      // The cursor with the smallest element among the other cursors (if
      // any): as long as the next element of the `cursor` is not greater than
      // the element of that cursor, the `cursor` also has the next element of
      // the result. This avoids the (much more expensive) operations on the
      // heap for inputs where many consecutive elements of the result come
      // from the same run, and in particular for a single run.
      const Cursor* next = heap_.size() > 1 ? heap_.front() : nullptr;
      const Comparator& less = state_->comparator_;
      do {
        auto&& element = *cursor->it_;
        memory += input.memorySizeOfElement(element);
        input.appendToBlock(block, ad_utility::moveIf<moveElements>(element));
        ++numElements;
        ++cursor->it_;
      } while (cursor->it_ != cursor->end_ &&
               !state_->options_.outputBlockSize.isBlockLargeEnough(numElements,
                                                                    memory) &&
               (next == nullptr || !less(*next->it_, *cursor->it_)));
      // NOTE: `readNextBlockIfNecessary` may replace `cursor->block_`, which
      // invalidates `element`. This is fine, because the element was already
      // appended.
      if (readNextBlockIfNecessary(*cursor)) {
        ql::ranges::push_heap(heap_, comparator);
      } else {
        heap_.pop_back();
      }
    }
    state_->cancellationHandle_->throwIfCancelled();
    return block;
  }

 private:
  // The boundary of the chunk that this merger covers.
  const ChunkBoundary<Element>& boundary() const {
    return state_->chunkBoundaries_[chunkIdx_];
  }

  // Return the comparator of the `heap_`. Its arguments are reversed, such that
  // the max-heap of the standard library acts as a min-heap.
  auto heapComparator() const {
    return
        [comparator = &state_->comparator_](const Cursor* a, const Cursor* b) {
          return (*comparator)(*b->it_, *a->it_);
        };
  }

  // Set up the cursors of all runs that contribute to this chunk and build the
  // initial heap, unless that was already done.
  void initializeIfNecessary() {
    if (std::exchange(isInitialized_, true)) {
      return;
    }
    const Input& input = state_->input_;
    size_t numRuns = input.numRuns();
    cursors_.reserve(numRuns);
    for (size_t runIdx = 0; runIdx < numRuns; ++runIdx) {
      auto blockRange =
          blockRangeForRun(input, state_->comparator_, boundary(), runIdx);
      if (blockRange.empty()) {
        continue;
      }
      cursors_.emplace_back(runIdx, blockRange.firstBlockIdx_,
                            blockRange.endBlockIdx_);
    }
    heap_.reserve(cursors_.size());
    for (auto& cursor : cursors_) {
      // This is the only place where the *first* block of a cursor is read.
      if (readNextBlockIfNecessary(cursor, true)) {
        heap_.push_back(&cursor);
      }
    }
    ql::ranges::make_heap(heap_, heapComparator());
  }

  // Make sure that the `cursor` points to a valid element, reading further
  // blocks if necessary. Return `false` if the `cursor` is exhausted. Pass
  // `isFirstBlock == true` if the next block that is read is the first block of
  // the cursor, which is the only one that may have to be trimmed at the front;
  // note that this only applies to the first iteration of the loop below,
  // because a first block that is trimmed away completely is directly followed
  // by the second one.
  bool readNextBlockIfNecessary(Cursor& cursor, bool isFirstBlock = false) {
    using Iterator = typename Cursor::Iterator;
    const Input& input = state_->input_;
    const Comparator& comparator = state_->comparator_;
    while (!cursor.hasElement()) {
      if (cursor.nextBlockIdx_ == cursor.endBlockIdx_) {
        // The cursor is exhausted. Release its last block right away instead
        // of keeping it alive until the whole chunk is merged, so that a chunk
        // whose runs finish early does not hold one dead block per such run.
        // The iterators are reset as well, so that they never dangle.
        cursor.it_ = Iterator{};
        cursor.end_ = Iterator{};
        cursor.block_.reset();
        return false;
      }
      size_t blockIdx = cursor.nextBlockIdx_;
      ++cursor.nextBlockIdx_;
      if constexpr (sharesBlocks) {
        cursor.block_ = state_->blockCache_.acquire(
            cursor.runIdx_, blockIdx, [&input, &cursor, blockIdx]() {
              return MergeReadStatistics::instance().countLoad(
                  input.getBlock(cursor.runIdx_, blockIdx));
            });
      } else {
        cursor.block_ = MergeReadStatistics::instance().countLoad(
            input.getBlock(cursor.runIdx_, blockIdx));
      }
      auto& block = *cursor.block_;
      cursor.it_ = ql::ranges::begin(block);
      cursor.end_ = cursor.it_ + ql::ranges::size(block);
      // Only the very first block of the chunk can contain elements that are
      // smaller than `lo_`, and only the very last one can contain elements
      // that are not smaller than `hi_`.
      if (std::exchange(isFirstBlock, false) && boundary().lo_.has_value()) {
        cursor.it_ =
            ql::ranges::lower_bound(block, boundary().lo_.value(), comparator);
      }
      if (blockIdx + 1 == cursor.endBlockIdx_ && boundary().hi_.has_value()) {
        cursor.end_ =
            ql::ranges::lower_bound(block, boundary().hi_.value(), comparator);
      }
      AD_CORRECTNESS_CHECK(cursor.it_ <= cursor.end_);
      MergeReadStatistics::instance().add(
          ql::ranges::size(block),
          static_cast<size_t>(cursor.end_ - cursor.it_));
    }
    return true;
  }
};
}  // namespace detail
}  // namespace ad_utility::parallelBlockMerge

#endif  // QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_CHUNKMERGER_H
