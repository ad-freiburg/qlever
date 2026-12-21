// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_PERMUTATIONSORTER_H
#define QLEVER_SRC_INDEX_PERMUTATIONSORTER_H

#include <memory>
#include <string>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "global/Id.h"
#include "index/KeyOrder.h"
#include "index/Permutation.h"
#include "index/chunkwisePermutationWriter/Options.h"
#include "index/compressedRelationWriter/CompressedRelationWriter.h"
#include "util/AllocatorWithLimit.h"
#include "util/InputRangeUtils.h"
#include "util/memorySize/MemorySize.h"

// The external sorter for a permutation during the index build, with its
// sort order and its number of columns erased, such that the order in which
// the permutations are written can be chosen at runtime (see
// `PermutationsBuilder::permutationPairsToBuild`).
//
// NOTE: Every function of this interface handles complete blocks or even the
// complete sorted output, so the costs of the virtual calls are negligible.
// The work per row (sorting the blocks and merging them) is done by the
// concrete `CompressedExternalIdTableSorter`, for which the comparator and the
// number of columns are known at compile time.
class PermutationSorter {
 public:
  using Block = IdTableStatic<0>;

  virtual ~PermutationSorter() = default;

  // Return the number of columns of the sorted triples.
  virtual size_t numColumns() const = 0;

  // Push a complete block.
  virtual void pushBlock(const IdTableView<0>& block) = 0;

  // Return a callback that pushes complete blocks asynchronously, see
  // `CompressedExternalIdTableSorter::makeAsyncPushBlockCallback`.
  virtual chunkwisePermutationWriter::ConcurrentBlockCallback
  makeAsyncPushBlockCallback() = 0;

  // Return the sorted blocks, see
  // `CompressedExternalIdTableSorter::getSortedBlocks`.
  virtual ad_utility::InputRangeTypeErased<Block> getSortedBlocks() = 0;

  // Write the permutation by which this sorter sorts AND its twin (see
  // `Permutation::TWIN_PAIRS`) directly from the chunks of the merge of this
  // sorter. For example, a sorter that sorts by SPO writes the SPO and the SOP
  // permutation, and a sorter that sorts by PSO writes the PSO and the POS
  // permutation. The `writerAndCallback1` is for the permutation of this
  // sorter (SPO and PSO in the examples), and the `writerAndCallback2` is for
  // its twin (SOP and POS in the examples). The `permutation` is the
  // `KeyOrder` of the permutation of this sorter. See
  // `chunkwisePermutationWriter::createPermutationPair` for the other
  // arguments.
  virtual CompressedRelationWriter::PermutationPairResult
  writePermutationPairChunkwise(
      const std::string& basename,
      CompressedRelationWriter::WriterAndCallback writerAndCallback1,
      CompressedRelationWriter::WriterAndCallback writerAndCallback2,
      qlever::KeyOrder permutation,
      std::vector<chunkwisePermutationWriter::ConcurrentBlockCallback>
          callbacks,
      const chunkwisePermutationWriter::Options& options) = 0;

  // Delete the contents of the sorter, including its file on disk.
  virtual void clear() = 0;
};

// Create the sorter that sorts by the `permutation` (`Permutation::SPO`,
// `Permutation::OSP`, or `Permutation::PSO`), with `numColumns` columns. The
// `numColumns` must be `NumColumnsIndexBuilding`, or
// `NumColumnsIndexBuilding + 2` for the PSO permutation with the additional
// columns of the patterns. The `filename`, `memory`, and `allocator` are passed
// on to the constructor of the `CompressedExternalIdTableSorter`.
std::unique_ptr<PermutationSorter> makePermutationSorter(
    Permutation::Enum permutation, size_t numColumns, std::string filename,
    ad_utility::MemorySize memory,
    ad_utility::AllocatorWithLimit<Id> allocator);

#endif  // QLEVER_SRC_INDEX_PERMUTATIONSORTER_H
