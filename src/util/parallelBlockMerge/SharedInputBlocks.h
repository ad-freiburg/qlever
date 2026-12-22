// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_SHAREDINPUTBLOCKS_H
#define QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_SHAREDINPUTBLOCKS_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "util/Exception.h"
#include "util/NoCopyNoMove.h"
#include "util/parallelBlockMerge/MergeHelpers.h"
#include "util/parallelBlockMerge/RunsInputPolicy.h"

namespace ad_utility::parallelBlockMerge::detail {

// Return the index in `[0, numRuns)` of the run whose blocks the chunk should
// acquire first (`0` if there are no runs). Chunks that are started at the same
// time need the same blocks. If they all acquired them in the same order, all
// but one of them would always wait for the block that is currently being read.
// With different starts they share the work of reading the blocks instead.
//
// NOTE: The chunks that are started at the same time are consecutive, so the
// starts of any few consecutive chunks have to be spread over all the runs. The
// multiples of the golden ratio (modulo one, here as a 32-bit fixed-point
// number) have this property.
inline size_t firstRunOfChunk(size_t chunkIdx, size_t numRuns) {
  const auto fraction = static_cast<uint32_t>(chunkIdx * 2'654'435'769u);
  return static_cast<size_t>((uint64_t{fraction} * numRuns) >> 32);
}

// The work that the chunks of a merge have in common, for an input that opts
// into sharing it (see `sharesInputBlocks`).
//
// The block of a run that contains the boundary between two chunks is needed by
// both of them. With many runs, the part of a run that belongs to a chunk is
// much smaller than a block, and a single block contains many chunks. If the
// chunks were independent, each of them would read (and parse or decompress)
// all these blocks again, hold a copy of its own in memory, and search again
// for its boundaries in each of them. This class does all of that once:
//
// 1. A block is read by the first chunk that needs it, and is kept alive until
//    the last chunk that needs it has acquired it. From then on only the chunks
//    that still use the block keep it alive.
// 2. The positions of all the chunk boundaries in a block are determined when
//    the block is read, so a chunk only has to look them up.
// 3. The chunks that need the blocks of a run are determined once per run, when
//    the first chunk asks for that run.
//
// NOTE 1: The blocks that are alive at any point in time are those that overlap
// with the chunks between the oldest and the newest chunk in flight. For `n`
// chunks in flight that is about one block per run (no matter how large `n`
// is), plus the input of the `n` chunks, and not `n` blocks per run. If a merge
// is abandoned, the blocks that still have users are only released together
// with this object.
//
// NOTE 2: Nothing is computed when this object is constructed, because the
// merge has not started its threads at that point.
template <typename Input, typename Comparator>
class SharedInputBlocks : public ad_utility::NoCopyNoMove {
 public:
  using Block = typename Input::Block;
  using Element = typename Input::Element;
  using Boundaries = std::vector<ChunkBoundary<Element>>;

  // The part of a block that belongs to a chunk: the elements with the indices
  // `[begin_, end_)`, which may be empty.
  struct BlockPart {
    std::shared_ptr<const Block> block_;
    size_t begin_;
    size_t end_;
  };

 private:
  // The consecutive chunks `[first_, last_]` (inclusive) that need a block.
  struct ChunkRange {
    size_t first_;
    size_t last_;
  };
  // A block that has been read and that further chunks need.
  struct LoadedBlock {
    size_t blockIdx_;
    // The number of chunks that still have to acquire the block (never zero).
    size_t numRemainingUsers_;
    std::shared_ptr<const Block> block_;
    // The position in the block at which the chunk `first_ + i + 1` starts
    // (and the chunk `first_ + i` ends), where `first_` is the first chunk that
    // needs the block.
    std::vector<size_t> splitPositions_;
  };
  struct Run {
    std::mutex mutex_;
    // The chunks that need each of the blocks, empty until the first access.
    std::vector<ChunkRange> chunksOfBlocks_;
    // The chunks in flight are adjacent, so these are very few blocks, which
    // are searched linearly.
    std::vector<LoadedBlock> loadedBlocks_;
  };

  const Input& input_;
  const Comparator& comparator_;
  const Boundaries& boundaries_;
  mutable std::vector<Run> runs_;

 public:
  // The arguments have to outlive this object.
  SharedInputBlocks(const Input& input, const Comparator& comparator,
                    const Boundaries& boundaries)
      : input_{input},
        comparator_{comparator},
        boundaries_{boundaries},
        runs_(input.numRuns()) {}

  // Return the blocks of the run that the chunk needs, with the same semantics
  // as `blockRangeForRun`. Thread-safe.
  BlockRange blockRange(size_t runIdx, size_t chunkIdx) const {
    Run& run = runs_.at(runIdx);
    std::lock_guard lock{run.mutex_};
    const auto& chunks = chunksOfBlocks(run, runIdx);
    auto begin = ql::ranges::partition_point(
        chunks, [chunkIdx](const auto& c) { return c.last_ < chunkIdx; });
    auto end = std::partition_point(
        begin, chunks.end(),
        [chunkIdx](const auto& c) { return c.first_ <= chunkIdx; });
    return {static_cast<size_t>(begin - chunks.begin()),
            static_cast<size_t>(end - chunks.begin())};
  }

  // Return the part of the block that belongs to the chunk. The block has to be
  // in the `blockRange` of that chunk, and a chunk should acquire each of these
  // blocks exactly once (acquiring a block more often is correct, but the block
  // is possibly read again). Thread-safe. If reading the block throws, the
  // exception is propagated, and the next chunk that acquires the block tries
  // to read it again.
  //
  // NOTE: A shared block is read while the mutex of its run is held, so a chunk
  // that needs a block that another chunk is currently reading blocks its
  // thread until the block is available. This is acceptable even on the threads
  // of an executor, because the alternative is to read the block a second time,
  // which takes just as long, and because the thread that is waited for never
  // waits for anything but the I/O of `getBlock`.
  BlockPart acquire(size_t runIdx, size_t blockIdx, size_t chunkIdx) const {
    Run& run = runs_.at(runIdx);
    std::unique_lock lock{run.mutex_};
    const ChunkRange chunks = chunksOfBlocks(run, runIdx).at(blockIdx);
    AD_CONTRACT_CHECK(chunks.first_ <= chunkIdx && chunkIdx <= chunks.last_);
    if (chunks.first_ == chunks.last_) {
      // No other chunk needs this block, so nobody has to wait for it.
      lock.unlock();
      auto block = readBlock(runIdx, blockIdx);
      const size_t size = ql::ranges::size(*block);
      return {std::move(block), 0, size};
    }
    auto& loaded = run.loadedBlocks_;
    auto it = ql::ranges::find(loaded, blockIdx, &LoadedBlock::blockIdx_);
    if (it == loaded.end()) {
      auto block = readBlock(runIdx, blockIdx);
      auto splitPositions = computeSplitPositions(*block, chunks);
      loaded.push_back(LoadedBlock{blockIdx, chunks.last_ - chunks.first_ + 1,
                                   std::move(block),
                                   std::move(splitPositions)});
      it = std::prev(loaded.end());
    }
    const auto& positions = it->splitPositions_;
    const size_t i = chunkIdx - chunks.first_;
    BlockPart result{it->block_, i == 0 ? 0 : positions.at(i - 1),
                     i == positions.size() ? ql::ranges::size(*it->block_)
                                           : positions.at(i)};
    if (--it->numRemainingUsers_ == 0) {
      loaded.erase(it);
    }
    return result;
  }

 private:
  // ___________________________________________________________________________
  std::shared_ptr<const Block> readBlock(size_t runIdx, size_t blockIdx) const {
    return std::make_shared<const Block>(input_.getBlock(runIdx, blockIdx));
  }

  // Return the index of the chunk that contains the `element`, which must not
  // be smaller than the start of the chunk `firstCandidate`. This is an
  // exponential search, because the result is typically close to the
  // `firstCandidate`.
  size_t chunkOf(const Element& element, size_t firstCandidate) const {
    // Whether the `element` belongs to a chunk behind the given one.
    auto isBehind = [this, &element](size_t chunkIdx) {
      const auto& hi = boundaries_[chunkIdx].hi_;
      return hi.has_value() && !comparator_(element, hi.value());
    };
    size_t begin = firstCandidate;
    size_t step = 1;
    // Invariant: the result is at least `begin`.
    while (begin + step < boundaries_.size() && isBehind(begin + step - 1)) {
      begin += step;
      step *= 2;
    }
    size_t end = std::min(begin + step, boundaries_.size());
    while (begin + 1 < end) {
      size_t middle = begin + (end - begin) / 2;
      if (isBehind(middle - 1)) {
        begin = middle;
      } else {
        end = middle;
      }
    }
    return begin;
  }

  // Return the chunks that need each of the blocks of the `run`, and compute
  // them if necessary. The mutex of the `run` has to be held.
  const std::vector<ChunkRange>& chunksOfBlocks(Run& run, size_t runIdx) const {
    const size_t numBlocks = input_.numBlocks(runIdx);
    if (run.chunksOfBlocks_.size() != numBlocks) {
      std::vector<ChunkRange> result;
      result.reserve(numBlocks);
      size_t chunkIdx = 0;
      for (size_t blockIdx = 0; blockIdx < numBlocks; ++blockIdx) {
        const size_t first =
            chunkOf(input_.firstElement(runIdx, blockIdx), chunkIdx);
        chunkIdx = chunkOf(input_.lastElement(runIdx, blockIdx), first);
        result.push_back({first, chunkIdx});
      }
      run.chunksOfBlocks_ = std::move(result);
    }
    return run.chunksOfBlocks_;
  }

  // Return the positions at which the `chunks` but the first one start in the
  // `block`, see `LoadedBlock::splitPositions_`.
  std::vector<size_t> computeSplitPositions(const Block& block,
                                            const ChunkRange& chunks) const {
    std::vector<size_t> result;
    result.reserve(chunks.last_ - chunks.first_);
    auto begin = ql::ranges::begin(block);
    auto it = begin;
    auto end = begin + ql::ranges::size(block);
    for (size_t i = chunks.first_; i < chunks.last_; ++i) {
      it = ql::ranges::lower_bound(it, end, boundaries_[i].hi_.value(),
                                   std::cref(comparator_));
      result.push_back(static_cast<size_t>(it - begin));
    }
    return result;
  }
};

}  // namespace ad_utility::parallelBlockMerge::detail

#endif  // QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_SHAREDINPUTBLOCKS_H
