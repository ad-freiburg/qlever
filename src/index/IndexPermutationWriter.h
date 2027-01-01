// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_INDEXPERMUTATIONWRITER_H
#define QLEVER_SRC_INDEX_INDEXPERMUTATIONWRITER_H

#include <functional>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "index/IndexMetaData.h"
#include "index/KeyOrder.h"
#include "index/Permutation.h"
#include "index/PermutationSorter.h"
#include "index/compressedRelationWriter/CompressedRelationWriter.h"
#include "util/Executor.h"
#include "util/Iterators.h"
#include "util/memorySize/MemorySize.h"

// Write the permutations of an index to disk, including their metadata. Most
// permutations are written as a pair of twins (two permutations that only
// differ in the order of their last two key columns, like PSO and POS, see
// `Permutation::TWIN_PAIRS`). See `PermutationsBuilder` for the final pass of
// the index build, which writes all the permutations of a new index.
class IndexPermutationWriter {
 public:
  using BlocksOfTriples = ad_utility::InputRangeTypeErased<IdTableStatic<0>>;

  // The sorted input of a pair of permutations as a sequential range of sorted
  // blocks, each of which has `numColumns_` columns.
  struct SequentialInput {
    BlocksOfTriples blocks_;
    size_t numColumns_;
  };

  // The sorted input of a pair of permutations that is written directly from
  // the chunks of the parallel merge of the `sorter_` (instead of from a
  // sequential range of sorted blocks), see
  // `index/chunkwisePermutationWriter/ChunkwisePermutationWriter.h`. The
  // callbacks for such an input are invoked concurrently and in an arbitrary
  // order of the blocks (see `writePermutationPair`). With `removeDuplicates_`
  // set to `RemoveDuplicates::True`, consecutive duplicate rows are removed
  // first (like `ad_utility::uniqueBlockView` does for a sequential input).
  // The number of columns is that of the `sorter_`.
  enum struct RemoveDuplicates { False, True };
  struct ChunkwiseInput {
    PermutationSorter& sorter_;
    RemoveDuplicates removeDuplicates_;
  };

  // The sorted input of a pair of permutations: either a `SequentialInput`, or
  // a `ChunkwiseInput`.
  using SortedTriples = std::variant<SequentialInput, ChunkwiseInput>;

  // A callback that is invoked for every block of the input of a pair of
  // permutations, see `writePermutationPair`.
  using BlockCallback = std::function<void(const IdTableStatic<0>&)>;

  // The settings of the writer.
  struct Config {
    // The base name of the files of the index.
    std::string onDiskBase_;
    // The name of the knowledge base, which is stored in the metadata of the
    // permutations.
    std::string kbName_;
    // The number of rows per block of the permutations.
    size_t rowsPerBlock_;
    // The memory of a single external sorter of the index build. The chunkwise
    // writer of a pair of permutations uses it for its twin sorters, because
    // they share the memory of the sorter that is being consumed.
    ad_utility::MemorySize maxMemPerSorter_;
  };

 private:
  Config config_;

 public:
  explicit IndexPermutationWriter(Config config) : config_{std::move(config)} {}

  // Return the name of the file of the `permutation`. With `internal` set,
  // return the name of the file of the permutation of the QLever-internal
  // triples.
  std::string filename(Permutation::Enum permutation, bool internal) const;

  // Write the `permutation` and its twin completely (including their metadata)
  // from the `sortedTriples`, which have to be sorted by the `permutation`. All
  // blocks of the input are pushed to the `nextSorter` (if it is not
  // `nullptr`), and each of the `callbacks` is invoked for every block of the
  // input. For a `ChunkwiseInput`, this happens concurrently for several blocks
  // and in an arbitrary order of the blocks, so the `callbacks` have to be
  // thread-safe. With `internal` set, the permutations of the QLever-internal
  // triples are written. Return the number of distinct values in the first
  // column.
  size_t writePermutationPair(SortedTriples sortedTriples,
                              Permutation::Enum permutation, bool internal,
                              PermutationSorter* nextSorter = nullptr,
                              std::vector<BlockCallback> callbacks = {}) const;

  // Write the single `permutation` from the `sortedTriples`, which have to be
  // sorted by it and already be in its column order, without its metadata.
  // That has to be written by calling `writeMetaData` after the multiplicities
  // of the twin permutations have been exchanged. With `internal` set, the
  // permutation of the QLever-internal triples is written. The blocks are
  // compressed and written on the `executor`. Return the number of distinct
  // values in the first column and the metadata of the permutation.
  std::pair<size_t, IndexMetaData> writePermutationWithoutMetaData(
      size_t numColumns, BlocksOfTriples sortedTriples,
      Permutation::Enum permutation, bool internal,
      qlever::Executor executor) const;

  // Append the `metaData` of the `permutation` to its file (see
  // `writePermutationWithoutMetaData`).
  void writeMetaData(IndexMetaData& metaData, Permutation::Enum permutation,
                     bool internal) const;

  // Write the (non-internal) `permutation` completely (including its
  // metadata) from the `sortedTriples`, which have to be sorted by it and
  // already be in its column order (like the result of a full scan). The
  // blocks are compressed and written on the `executor`.
  //
  // The multiplicities of the last column can only be computed from the twin
  // (the permutation with the same first column and the other two columns
  // swapped), so the twin is written to a temporary file as well, which is
  // deleted afterwards.
  //
  // TODO<joka921> Implement a more efficient variant that builds only the
  // single `permutation`, at the cost of slightly less accurate multiplicity
  // estimates for its last column.
  void writePermutationWithoutTwin(size_t numColumns,
                                   BlocksOfTriples sortedTriples,
                                   Permutation::Enum permutation,
                                   qlever::Executor executor) const;

 private:
  // Create a `CompressedRelationWriter` and a callback that adds the metadata
  // of large relations to the `metaData` object. The writer compresses and
  // writes its blocks on the `executor` (see the `CompressedRelationWriter`
  // constructor).
  CompressedRelationWriter::WriterAndCallback getWriterAndCallback(
      IndexMetaData& metaData, size_t numColumns, const std::string& fileName,
      qlever::Executor executor) const;

  // Write a pair of permutations with the sort order `permutation` from the
  // `sortedTriples` to the files `fileName1` and `fileName2`, without their
  // metadata. The `nextSorter` and the `callbacks` are as for
  // `writePermutationPair`. The blocks are compressed and written on the
  // `executor`. Return the number of distinct values in the first column and
  // the metadata of the two permutations.
  std::tuple<size_t, IndexMetaData, IndexMetaData> writePermutationPairImpl(
      const std::string& fileName1, const std::string& fileName2,
      SortedTriples sortedTriples, qlever::KeyOrder permutation,
      qlever::Executor executor, PermutationSorter* nextSorter = nullptr,
      std::vector<BlockCallback> callbacks = {}) const;

  // Append the `metaData` to the permutation file with the given `filename`.
  void writeMetaDataToFile(IndexMetaData& metaData,
                           const std::string& filename) const;
};

#endif  // QLEVER_SRC_INDEX_INDEXPERMUTATIONWRITER_H
