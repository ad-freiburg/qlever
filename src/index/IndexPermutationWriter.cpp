// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/IndexPermutationWriter.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

#include "global/FileSuffixConstants.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/chunkwisePermutationWriter/Options.h"
#include "util/File.h"
#include "util/GlobalExecutor.h"
#include "util/Log.h"

#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "util/views/UniqueBlockView.h"
#endif

namespace {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// Return the blocks of the `input` as a sequential range, with the duplicates
// removed if `removeDuplicates_` is `RemoveDuplicates::True`. Only needed in
// the C++17 mode, which has no chunkwise writer.
IndexPermutationWriter::SequentialInput toSequentialInput(
    const IndexPermutationWriter::ChunkwiseInput& input) {
  IndexPermutationWriter::BlocksOfTriples blocks =
      input.sorter_.getSortedBlocks();
  if (input.removeDuplicates_ ==
      IndexPermutationWriter::RemoveDuplicates::True) {
    blocks = ad_utility::uniqueBlockView(std::move(blocks));
  }
  return {std::move(blocks), input.sorter_.numColumns()};
}
#endif

// Calculate the statistics of the `metaData` of the permutation with the given
// `name`, which has `numDistinctCol0` distinct IDs in its first column, and log
// them.
void calculateAndLogStatistics(IndexMetaData& metaData, size_t numDistinctCol0,
                               std::string_view name) {
  metaData.calculateStatistics(numDistinctCol0);
  AD_LOG_INFO << "Statistics for " << name << ": " << metaData.statistics()
              << std::endl;
}

// Return the number of columns of the `sortedTriples`.
size_t numColumnsOf(
    const IndexPermutationWriter::SortedTriples& sortedTriples) {
  if (auto* chunkwise =
          std::get_if<IndexPermutationWriter::ChunkwiseInput>(&sortedTriples)) {
    return chunkwise->sorter_.numColumns();
  }
  return std::get<IndexPermutationWriter::SequentialInput>(sortedTriples)
      .numColumns_;
}
}  // namespace

// _____________________________________________________________________________
std::string IndexPermutationWriter::filename(Permutation::Enum permutation,
                                             bool internal) const {
  auto onDiskBase = absl::StrCat(config_.onDiskBase_,
                                 internal ? QLEVER_INTERNAL_INDEX_INFIX : "");
  return Permutation::fileNames(permutation, onDiskBase).at(0).string();
}

// _____________________________________________________________________________
size_t IndexPermutationWriter::writePermutationPair(
    SortedTriples sortedTriples, Permutation::Enum permutation, bool internal,
    PermutationSorter* nextSorter, std::vector<BlockCallback> callbacks) const {
  auto twin = Permutation::twin(permutation);
  auto name = Permutation::toString(permutation);
  auto twinName = Permutation::toString(twin);
  AD_LOG_INFO << "Creating permutations " << name << " and " << twinName
              << " ..." << std::endl;
  auto fileName = filename(permutation, internal);
  auto twinFileName = filename(twin, internal);
  auto [numDistinctCol0, metaData, twinMetaData] = writePermutationPairImpl(
      fileName, twinFileName, std::move(sortedTriples),
      Permutation::toKeyOrder(permutation), ad_utility::globalExecutor(),
      nextSorter, std::move(callbacks));
  calculateAndLogStatistics(metaData, numDistinctCol0, name);
  calculateAndLogStatistics(twinMetaData, numDistinctCol0, twinName);
  AD_LOG_DEBUG << "Writing meta data for " << name << " and " << twinName
               << " ..." << std::endl;
  writeMetaDataToFile(metaData, fileName);
  writeMetaDataToFile(twinMetaData, twinFileName);
  return numDistinctCol0;
}

// _____________________________________________________________________________
std::pair<size_t, IndexMetaData>
IndexPermutationWriter::writePermutationWithoutMetaData(
    size_t numColumns, BlocksOfTriples sortedTriples,
    Permutation::Enum permutation, bool internal,
    qlever::Executor executor) const {
  auto name = Permutation::toString(permutation);
  AD_LOG_INFO << "Creating permutation " << name << " ..." << std::endl;
  IndexMetaData metaData;
  auto writerAndCallback = getWriterAndCallback(metaData, numColumns,
                                                filename(permutation, internal),
                                                std::move(executor));

  // We can always supply the tables with the correct permutation. No need to
  // re-order everything.
  auto [numDistinctCol0, blockData] =
      CompressedRelationWriter::createPermutation(std::move(writerAndCallback),
                                                  std::move(sortedTriples),
                                                  {0, 1, 2, 3}, {});
  metaData.blockData() = std::move(blockData);
  calculateAndLogStatistics(metaData, numDistinctCol0, name);
  return {numDistinctCol0, std::move(metaData)};
}

// _____________________________________________________________________________
void IndexPermutationWriter::writeMetaData(IndexMetaData& metaData,
                                           Permutation::Enum permutation,
                                           bool internal) const {
  writeMetaDataToFile(metaData, filename(permutation, internal));
}

// _____________________________________________________________________________
void IndexPermutationWriter::writePermutationWithoutTwin(
    size_t numColumns, BlocksOfTriples sortedTriples,
    Permutation::Enum permutation, qlever::Executor executor) const {
  auto name = Permutation::toString(permutation);
  AD_LOG_INFO << "Creating permutation " << name << " ..." << std::endl;
  auto fileName = filename(permutation, false);
  auto twinFileName = absl::StrCat(fileName, ".twin-tmp");
  absl::Cleanup deleteTwin = [&twinFileName]() {
    ad_utility::deleteFile(twinFileName, false);
  };
  // The `sortedTriples` are already in the column order of the `permutation`.
  auto [numDistinctCol0, metaData, twinMetaData] = writePermutationPairImpl(
      fileName, twinFileName,
      SequentialInput{std::move(sortedTriples), numColumns},
      qlever::KeyOrder{0, 1, 2, 3}, std::move(executor));
  calculateAndLogStatistics(metaData, numDistinctCol0, name);
  writeMetaDataToFile(metaData, fileName);
}

// _____________________________________________________________________________
CompressedRelationWriter::WriterAndCallback
IndexPermutationWriter::getWriterAndCallback(IndexMetaData& metaData,
                                             size_t numColumns,
                                             const std::string& fileName,
                                             qlever::Executor executor) const {
  auto writer = std::make_unique<CompressedRelationWriter>(
      numColumns, ad_utility::File(fileName, "w"), config_.rowsPerBlock_,
      std::move(executor));
  auto callback = [&metaData](const auto& relationMetaData) {
    for (const auto& relation : relationMetaData) {
      metaData.add(relation);
    }
  };
  return {std::move(writer), std::move(callback)};
}

// _____________________________________________________________________________
std::tuple<size_t, IndexMetaData, IndexMetaData>
IndexPermutationWriter::writePermutationPairImpl(
    const std::string& fileName1, const std::string& fileName2,
    SortedTriples sortedTriples, qlever::KeyOrder permutation,
    qlever::Executor executor, PermutationSorter* nextSorter,
    std::vector<BlockCallback> callbacks) const {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // There is no chunkwise writer in this mode (see
  // `chunkwisePermutationWriter::createPermutationPair`), so the sorted blocks
  // are consumed sequentially by the classical writer.
  if (auto* chunkwise = std::get_if<ChunkwiseInput>(&sortedTriples)) {
    sortedTriples = toSequentialInput(*chunkwise);
  }
#endif
  const size_t numColumns = numColumnsOf(sortedTriples);
  IndexMetaData metaData1;
  auto writerAndCallback1 =
      getWriterAndCallback(metaData1, numColumns, fileName1, executor);
  IndexMetaData metaData2;
  auto writerAndCallback2 = getWriterAndCallback(
      metaData2, numColumns, fileName2, std::move(executor));

  CompressedRelationWriter::PermutationPairResult result;
  if (auto* chunkwise = std::get_if<ChunkwiseInput>(&sortedTriples)) {
    // The input is a sorter whose chunks are written directly, see
    // `ChunkwiseInput`. The callbacks are invoked concurrently, and the blocks
    // are pushed to the `nextSorter` asynchronously.
    std::vector<chunkwisePermutationWriter::ConcurrentBlockCallback>
        concurrentCallbacks;
    if (nextSorter != nullptr) {
      concurrentCallbacks.push_back(nextSorter->makeAsyncPushBlockCallback());
    }
    for (auto& callback : callbacks) {
      concurrentCallbacks.push_back(
          chunkwisePermutationWriter::toConcurrentBlockCallback(
              std::move(callback)));
    }
    chunkwisePermutationWriter::Options options;
    options.removeDuplicates_ =
        chunkwise->removeDuplicates_ == RemoveDuplicates::True;
    // The twin sorters of the chunks share the memory of the sorter that is
    // being consumed, and the consolidation of the boundary relations (which
    // runs while the chunks are suspended) may use all of it, see
    // `CHUNKWISE_WRITER_MIN_TWIN_SORTER_MEMORY_PER_CHUNK`.
    const auto sorterMemory = config_.maxMemPerSorter_;
    options.twinSorterMemoryPerChunk_ =
        std::clamp(sorterMemory / ad_utility::globalExecutorNumThreads(),
                   CHUNKWISE_WRITER_MIN_TWIN_SORTER_MEMORY_PER_CHUNK,
                   CHUNKWISE_WRITER_MAX_TWIN_SORTER_MEMORY_PER_CHUNK);
    options.boundaryTwinMergeMemory_ = sorterMemory;
    result = chunkwise->sorter_.writePermutationPairChunkwise(
        fileName1, std::move(writerAndCallback1), std::move(writerAndCallback2),
        permutation, std::move(concurrentCallbacks), options);
  } else {
    if (nextSorter != nullptr) {
      // Pushing a complete block into an external sorter is much more
      // efficient than pushing its rows one by one, because the `IdTable`s are
      // stored column-based.
      callbacks.insert(callbacks.begin(),
                       [nextSorter](const IdTableStatic<0>& block) {
                         nextSorter->pushBlock(block.asStaticView<0>());
                       });
    }
    result = CompressedRelationWriter::createPermutationPair(
        fileName1, std::move(writerAndCallback1), std::move(writerAndCallback2),
        std::move(std::get<SequentialInput>(sortedTriples).blocks_),
        permutation, callbacks);
  }
  metaData1.blockData() = std::move(result.blockMetadata_);
  metaData2.blockData() = std::move(result.blockMetadataSwitched_);

  return {result.numDistinctCol0_, std::move(metaData1), std::move(metaData2)};
}

// _____________________________________________________________________________
void IndexPermutationWriter::writeMetaDataToFile(
    IndexMetaData& metaData, const std::string& filename) const {
  metaData.setName(config_.kbName_);
  ad_utility::File f(filename, "r+");
  ad_utility::File metaFile(filename + META_FILE_SUFFIX, "w");
  metaData.appendToFile(f, metaFile);
}
