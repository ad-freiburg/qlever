// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_CHUNKWISEPERMUTATIONWRITER_CHUNKHOOK_H
#define QLEVER_SRC_INDEX_CHUNKWISEPERMUTATIONWRITER_CHUNKHOOK_H

#include <cstddef>
#include <memory>

#include "engine/idTable/IdTable.h"

namespace chunkwisePermutationWriter {

// The blocks of sorted triples that the writer consumes, and a block that is
// shared with other consumers, which may hold on to it asynchronously.
using Block = IdTableStatic<0>;
using SharedBlock = std::shared_ptr<const Block>;

// A hook into the chunkwise permutation writer (see
// `ChunkwisePermutationWriter.h`) for consumers that need to see the blocks
// of every chunk *in order*, which the `ConcurrentBlockCallback`s don't (they
// are invoked concurrently and in an arbitrary order, also for the blocks of
// the same chunk). The writer calls the functions of the hook as follows:
//
// * `start` exactly once, before any other function, with the number of
//   chunks of the merge.
// * `transformInputBlock` and `processBlock` for the blocks of every chunk, in
//   the order of the blocks of the chunk, from the thread that currently
//   drives the chunk. The calls for the same chunk are never concurrent, but
//   the calls for different chunks are. `finishChunk` once after the last block
//   of a chunk (also for a chunk without blocks).
// * `consolidateChunk` once per chunk, in the order of the chunks, from the
//   thread that drives the merge (which is not a thread of the pool), after
//   `finishChunk` for that chunk has returned.
//
// If the writer is stopped by an exception, then the remaining calls may be
// missing. In the C++17 mode of the build, where there is no chunkwise writer,
// the sequential fallback calls the functions in the same way for a single
// chunk (see `IndexImpl::createPermutationPairImpl`), except that it calls
// `transformInputBlock` after the duplicates have been removed, which makes
// no difference for a transformation that maps equal rows to equal rows.
class ChunkHook {
 public:
  virtual ~ChunkHook() = default;

  // Prepare the hook for a merge with `numChunks` chunks.
  virtual void start([[maybe_unused]] size_t numChunks) {}

  // Transform an input block of the chunk with the given `chunkIndex` before
  // anything else is done with it. The result is written to the permutations
  // and handed to `processBlock`. It must have as many columns as the
  // permutations, and it must still be sorted by the permutation. The
  // transformation happens before the removal of duplicates (see
  // `Options::removeDuplicates_`), so it must map equal rows to equal rows.
  virtual Block transformInputBlock([[maybe_unused]] size_t chunkIndex,
                                    Block block) {
    return block;
  }

  // Process a block of the chunk with the given `chunkIndex` after it has
  // been handed to the writer of the chunk (the result of
  // `transformInputBlock`, with duplicates removed if requested). Return the
  // block that is passed on to the `ConcurrentBlockCallback`s instead of the
  // `block`, or `nullptr` if nothing is to be passed on for this block.
  virtual SharedBlock processBlock([[maybe_unused]] size_t chunkIndex,
                                   SharedBlock block) {
    return block;
  }

  // Finish the chunk with the given `chunkIndex` after its last block. Return
  // a last block that is passed on to the `ConcurrentBlockCallback`s, or
  // `nullptr`.
  virtual SharedBlock finishChunk([[maybe_unused]] size_t chunkIndex) {
    return nullptr;
  }

  // Consolidate the chunk with the given `chunkIndex`, see above for the order
  // and the thread of these calls.
  virtual void consolidateChunk([[maybe_unused]] size_t chunkIndex) {}
};

}  // namespace chunkwisePermutationWriter

#endif  // QLEVER_SRC_INDEX_CHUNKWISEPERMUTATIONWRITER_CHUNKHOOK_H
