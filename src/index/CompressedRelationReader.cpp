// Copyright 2021 - 2026 The QLever Authors, in particular:
//
// 2021 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2023 - 2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
// 2023 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2025        Hannes Baumann <baumannh@cs.uni-freiburg.de>, UFR
// 2025        Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
// 2026        Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
// 2026        Mete Tolga Gonultas <mg885@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/CompressedRelationReader.h"

#include <algorithm>
#include <numeric>
#include <range/v3/view/chunk_by.hpp>

#include "backports/functional.h"
#include "engine/idTable/IdColumnByteIO.h"
#include "global/RuntimeParameters.h"
#include "index/DistinctCol0Ids.h"
#include "index/LocatedTriples.h"
#include "index/compressedRelationWriter/CompressedRelationWriter.h"
#include "util/Algorithm.h"
#include "util/HashSet.h"
#include "util/Iterators.h"
#include "util/Timer.h"
#include "util/Views.h"
#include "util/compressionUsingZstd/ZstdWrapper.h"
#include "util/views/AsyncTransformView.h"

using namespace std::chrono_literals;

// Return true iff the `triple` is contained in the `scanSpec`. For example, the
// triple ` 42 0 3 ` is contained in the specs `U U U`, `42 U U` and `42 0 U` ,
// but not in `42 2 U` where `U` means "scan for all possible values".
static auto isTripleInSpecification =
    [](const ScanSpecification& scanSpec,
       const CompressedBlockMetadata::PermutedTriple& triple) {
      enum struct M { GuaranteedMatch, Mismatch, MustCheckNextElement };
      auto checkElement = [](const auto& optId, Id id) {
        if (!optId.has_value()) {
          return M::GuaranteedMatch;
        } else if (optId.value() != id) {
          return M::Mismatch;
        } else {
          return M::MustCheckNextElement;
        }
      };
      auto result = checkElement(scanSpec.col0Id(), triple.col0Id_);
      if (result == M::MustCheckNextElement) {
        result = checkElement(scanSpec.col1Id(), triple.col1Id_);
      }
      if (result == M::MustCheckNextElement) {
        result = checkElement(scanSpec.col2Id(), triple.col2Id_);
      }
      // The case `result == M::MustCheckNextElement` can happen in the unlikely
      // case that there only is a single triple in the block, which is scanned
      // for explicitly.
      return result != M::Mismatch;
    };

// modify the `block` according to the `limitOffset`. Also modify the
// `limitOffset` to reflect the parts of the LIMIT and OFFSET that have been
// performed by pruning this `block`.
template <typename T>
static void pruneBlock(T& block, LimitOffsetClause& limitOffset) {
  auto& offset = limitOffset._offset;
  auto offsetInBlock = std::min(static_cast<size_t>(offset), block.size());
  if (offsetInBlock == block.size()) {
    block.clear();
  } else {
    block.erase(block.begin(), block.begin() + offsetInBlock);
  }
  offset -= offsetInBlock;
  auto& limit = limitOffset._limit;
  auto limitInBlock =
      std::min(block.size(), static_cast<size_t>(limit.value_or(block.size())));
  block.resize(limitInBlock);
  if (limit.has_value()) {
    limit.value() -= limitInBlock;
  }
}

// _____________________________________________________________________________
auto CompressedRelationReader::FilterDuplicatesAndGraphs::isGraphAllowedLambda()
    const {
  return [this](Id graph) { return graphFilter_.isGraphAllowed(graph); };
}

// Return true iff, by its metadata, the block may contain graphs that the
// `graphFilter` does not allow.
static bool blockMayContainDisallowedGraphs(
    const ScanSpecification::GraphFilter& graphFilter,
    const CompressedBlockMetadata& metadata) {
  if (graphFilter.areAllGraphsAllowed()) {
    return false;
  }
  if (!metadata.graphInfo_.has_value()) {
    return true;
  }
  return !ql::ranges::all_of(
      metadata.graphInfo_.value(),
      [&graphFilter](Id graph) { return graphFilter.isGraphAllowed(graph); });
}

// _____________________________________________________________________________
bool CompressedRelationReader::FilterDuplicatesAndGraphs::
    blockNeedsFilteringByGraph(const CompressedBlockMetadata& metadata) const {
  return blockMayContainDisallowedGraphs(graphFilter_, metadata);
}

// _____________________________________________________________________________
bool CompressedRelationReader::FilterDuplicatesAndGraphs::
    filterByGraphIfNecessary(
        IdTable& block, const CompressedBlockMetadata& blockMetadata) const {
  bool needsFilteringByGraph = blockNeedsFilteringByGraph(blockMetadata);
  auto graphIdFromRow = [graphColumn = graphColumn_](const auto& row) {
    return row[graphColumn];
  };
  if (needsFilteringByGraph) {
    auto removedRange = ql::ranges::remove_if(
        block, std::not_fn(isGraphAllowedLambda()), graphIdFromRow);
#ifdef QLEVER_CPP_17
    block.erase(removedRange, block.end());
#else
    block.erase(removedRange.begin(), block.end());
#endif
  } else {
    AD_EXPENSIVE_CHECK(
        graphFilter_.areAllGraphsAllowed() ||
        ql::ranges::all_of(block, isGraphAllowedLambda(), graphIdFromRow));
  }
  return needsFilteringByGraph;
}

// _____________________________________________________________________________
bool CompressedRelationReader::FilterDuplicatesAndGraphs::
    filterDuplicatesIfNecessary(IdTable& block,
                                const CompressedBlockMetadata& blockMetadata) {
  if (!blockMetadata.containsDuplicatesWithDifferentGraphs_) {
    AD_EXPENSIVE_CHECK(std::unique(block.begin(), block.end()) == block.end());
    return false;
  }
  auto endUnique = std::unique(block.begin(), block.end());
  block.erase(endUnique, block.end());
  return true;
}

// _____________________________________________________________________________
void CompressedRelationReader::FilterDuplicatesAndGraphs::
    deleteGraphColumnIfNecessary(IdTable& block) const {
  if (deleteGraphColumn_) {
    block.deleteColumn(graphColumn_);
  }
}

// _____________________________________________________________________________
bool CompressedRelationReader::FilterDuplicatesAndGraphs::blockMightBeFiltered(
    const CompressedBlockMetadata& blockMetadata) const {
  return blockNeedsFilteringByGraph(blockMetadata) ||
         blockMetadata.containsDuplicatesWithDifferentGraphs_;
}

// _____________________________________________________________________________
bool CompressedRelationReader::FilterDuplicatesAndGraphs::postprocessBlock(
    IdTable& block, const CompressedBlockMetadata& blockMetadata) const {
  bool filteredByGraph = filterByGraphIfNecessary(block, blockMetadata);
  deleteGraphColumnIfNecessary(block);
  bool filteredByDuplicates = filterDuplicatesIfNecessary(block, blockMetadata);
  return filteredByGraph || filteredByDuplicates;
}

// ______________________________________________________________________________
bool CompressedRelationReader::FilterDuplicatesAndGraphs::canBlockBeSkipped(
    const CompressedBlockMetadata& block) const {
  if (graphFilter_.areAllGraphsAllowed()) {
    return false;
  }
  if (!block.graphInfo_.has_value()) {
    return false;
  }
  return ql::ranges::none_of(block.graphInfo_.value(), isGraphAllowedLambda());
}

// _____________________________________________________________________________
template <typename Transform>
auto CompressedRelationReader::readBlocksConcurrently(
    const ScanSpecification& scanSpec,
    std::vector<CompressedBlockMetadata> relevantBlockMetadata,
    ColumnIndicesRef additionalColumns, CancellationHandle cancellationHandle,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    qlever::Executor executor, std::optional<ColumnIndices> columnSubset,
    Transform transform) const {
  const size_t numBlocks = relevantBlockMetadata.size();

  // Read, decompress, and postprocess the `i`-th of the relevant blocks, apply
  // the `transform`, and return the result together with the statistics of
  // reading the block. The result is `std::nullopt` if the block was skipped
  // because of its graphs. This runs on the `executor`, concurrently for
  // several blocks.
  auto readBlock = [this, scanSpec,
                    config = getScanConfig(scanSpec, additionalColumns,
                                           locatedTriplesPerBlock,
                                           std::move(columnSubset)),
                    cancellationHandle, &locatedTriplesPerBlock,
                    blocks = std::move(relevantBlockMetadata),
                    transform = std::move(transform)](size_t i) {
    using Result = std::optional<std::decay_t<
        std::invoke_result_t<const Transform&, DecompressedBlock>>>;
    cancellationHandle->throwIfCancelled();
    LazyScanMetadata stats;
    const auto& blockMetadata = blocks.at(i);
    // Only the first and the last block may contain triples that don't match
    // the `scanSpec`, all the blocks in between are read completely.
    if (i == 0 || i + 1 == blocks.size()) {
      auto block =
          readPossiblyIncompleteBlock(scanSpec, config, blockMetadata,
                                      std::ref(stats), locatedTriplesPerBlock);
      return std::pair{Result{transform(std::move(block))}, stats};
    }
    auto block = readAndDecompressBlock(blockMetadata, config);
    stats.update(block);
    return std::pair{block.has_value()
                         ? Result{transform(std::move(block.value().block_))}
                         : Result{},
                     stats};
  };
  // The block that the consumer is currently processing still counts as in
  // flight for the `AsyncTransformView`, so one more block is needed to read
  // and decompress `numBlocksAhead` blocks while the consumer is busy.
  size_t numBlocksAhead = getRuntimeParameter<
      &RuntimeParameters::lazyIndexScanNumBlocksInFlight_>();
  size_t numBlocksInFlight = numBlocksAhead + 1;
  using BlocksView = ad_utility::AsyncTransformView<
      decltype(ad_utility::integerRange(numBlocks)), decltype(readBlock)>;
  return std::make_unique<BlocksView>(
      ad_utility::integerRange(numBlocks), std::move(readBlock),
      numBlocksInFlight, std::move(executor),
      // The `executor` runs at most this many tasks of the query at the same
      // time, so more runners would only wait in its queue.
      getRuntimeParameter<&RuntimeParameters::maxNumThreadsPerQuery_>());
}

// _____________________________________________________________________________
CompressedRelationReader::IdTableGeneratorInputRange
CompressedRelationReader::lazyScan(
    const ScanSpecification& scanSpec,
    std::vector<CompressedBlockMetadata> relevantBlockMetadata,
    ColumnIndices additionalColumns, CancellationHandle cancellationHandle,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    qlever::Executor executor, const LimitOffsetClause& limitOffset,
    std::optional<ColumnIndices> columnSubset) const {
  AD_CONTRACT_CHECK(cancellationHandle);

  if (relevantBlockMetadata.empty()) {
    return IdTableGeneratorInputRange{};
  }
  const size_t numBlocks = relevantBlockMetadata.size();
  auto blocks = readBlocksConcurrently(
      scanSpec, std::move(relevantBlockMetadata), additionalColumns,
      cancellationHandle, locatedTriplesPerBlock, std::move(executor),
      std::move(columnSubset), ql::identity{});
  using BlocksView = typename decltype(blocks)::element_type;

  // Yield the blocks in order, apply the `limitOffset`, and keep track of the
  // statistics.
  struct Generator : ad_utility::InputRangeFromGet<IdTable, LazyScanMetadata> {
    std::unique_ptr<BlocksView> blocks_;
    size_t numBlocks_;
    CancellationHandle cancellationHandle_;
    LimitOffsetClause limitOffset_;
    ad_utility::Timer blockingTimer_{ad_utility::Timer::Stopped};

    Generator(std::unique_ptr<BlocksView> blocks, size_t numBlocks,
              CancellationHandle cancellationHandle,
              LimitOffsetClause limitOffset)
        : blocks_{std::move(blocks)},
          numBlocks_{numBlocks},
          cancellationHandle_{std::move(cancellationHandle)},
          limitOffset_{std::move(limitOffset)} {}

    std::optional<IdTable> get() override {
      // Once the LIMIT is reached, no further blocks are read.
      while (limitOffset_._limit.value_or(1) > 0) {
        blockingTimer_.cont();
        auto blockAndStats = blocks_->get();
        blockingTimer_.stop();
        details().blockingTime_ = blockingTimer_.value();
        cancellationHandle_->throwIfCancelled();
        if (!blockAndStats.has_value()) {
          AD_CORRECTNESS_CHECK(numBlocks_ ==
                               details().numBlocksRead_ +
                                   details().numBlocksSkippedBecauseOfGraph_);
          return std::nullopt;
        }
        auto& [optBlock, stats] = blockAndStats.value();
        details().aggregate(stats);
        if (!optBlock.has_value()) {
          continue;
        }
        auto& block = optBlock.value();
        pruneBlock(block, limitOffset_);
        if (!block.empty()) {
          details().numElementsYielded_ += block.numRows();
          return std::move(block);
        }
      }
      return std::nullopt;
    }
  };

  return IdTableGeneratorInputRange{Generator{std::move(blocks), numBlocks,
                                              std::move(cancellationHandle),
                                              limitOffset}};
}

// _____________________________________________________________________________
IdTable CompressedRelationReader::readBlockWithoutLocatedTriples(
    CompressedBlockMetadata block, ColumnIndices additionalColumns) const {
  auto config = getScanConfig({std::nullopt, std::nullopt, std::nullopt},
                              std::move(additionalColumns), {});
  CompressedBlock compressedColumns =
      readCompressedBlockFromFile(block, config.scanColumns_);
  auto decompressedBlock = decompressBlock(compressedColumns, block.numRows_);
  return decompressedBlock;
}

// _____________________________________________________________________________
IdTable CompressedRelationReader::scan(
    const ScanSpecAndBlocks& scanSpecAndBlocks,
    ColumnIndicesRef additionalColumns,
    const CancellationHandle& cancellationHandle,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    qlever::Executor executor, const LimitOffsetClause& limitOffset,
    std::optional<ColumnIndices> columnSubset) const {
  const auto& scanSpec = scanSpecAndBlocks.scanSpec_;
  auto numColumns =
      columnSubset.has_value()
          ? columnSubset.value().size()
          : prepareColumnIndices(scanSpec, additionalColumns).size();
  IdTable result(numColumns, allocator_);
  // Compute an upper bound for the size and reserve enough space in the
  // result.
  auto sizes = scanSpecAndBlocks.getBlockMetadataView() |
               ql::views::transform(&CompressedBlockMetadata::numRows_);
  auto upperBoundSize = std::accumulate(sizes.begin(), sizes.end(), size_t{0});
  if (limitOffset._limit.has_value()) {
    upperBoundSize = std::min(upperBoundSize,
                              static_cast<size_t>(limitOffset._limit.value()));
  }
  result.reserve(upperBoundSize);

  for (const auto& block : lazyScan(
           scanSpec,
           convertBlockMetadataRangesToVector(scanSpecAndBlocks.blockMetadata_),
           {additionalColumns.begin(), additionalColumns.end()},
           cancellationHandle, locatedTriplesPerBlock, std::move(executor),
           limitOffset, std::move(columnSubset))) {
    result.insertAtEnd(block);
  }
  cancellationHandle->throwIfCancelled();
  return result;
}

// ____________________________________________________________________________
DecompressedBlock CompressedRelationReader::readPossiblyIncompleteBlock(
    const ScanSpecification& scanSpec, const ScanImplConfig& scanConfig,
    const CompressedBlockMetadata& blockMetadata,
    std::optional<std::reference_wrapper<LazyScanMetadata>> scanMetadata,
    const LocatedTriplesPerBlock& locatedTriples) const {
  bool manuallyDeleteGraphColumn = scanConfig.graphFilter_.deleteGraphColumn_;
  // We first scan the complete block including ALL columns with the following
  // exception: If `manuallyDeleteGraphColumn` is true, then the `graphColumn`
  // is contained inside `scanConfig.scanColumns`, but this function is supposed
  // to delete it. In this case we will not scan the graph column, that way the
  // `readAndDecompressBlock` function will correctly delete all duplicates from
  // the block. The downside of this approach is that further down we have to be
  // aware of this already dropped column when assembling the final result.
  std::vector<ColumnIndex> allAdditionalColumns;
  if (!manuallyDeleteGraphColumn) {
    allAdditionalColumns.push_back(ADDITIONAL_COLUMN_GRAPH_ID);
  }
  for (ColumnIndex index : scanConfig.scanColumns_) {
    if (index > ADDITIONAL_COLUMN_GRAPH_ID) {
      allAdditionalColumns.push_back(index);
    }
  }
  ScanSpecification specForAllColumns{std::nullopt,
                                      std::nullopt,
                                      std::nullopt,
                                      {},
                                      scanConfig.graphFilter_.graphFilter_};
  auto config = getScanConfig(specForAllColumns,
                              std::move(allAdditionalColumns), locatedTriples);

  // Helper lambda that returns the decompressed block or an empty block if
  // `readAndDecompressBlock` returns `std::nullopt`.
  DecompressedBlock block = [&]() {
    auto result = readAndDecompressBlock(blockMetadata, config);
    if (scanMetadata.has_value()) {
      scanMetadata.value().get().update(result);
    }
    if (result.has_value()) {
      return std::move(result.value().block_);
    } else {
      return DecompressedBlock{config.outputColumns_.size(), allocator_};
    }
  }();

  // We now compute the range of the block according to the `scanSpec`. We
  // start with the full range of the block.
  size_t beginIdx = 0;
  size_t endIdx = block.numRows();

  // Set `beginIdx` and `endIdx` s.t. that they only represent the range in
  // `block` where the column with the `columnIdx` matches the `relevantId`.

  // Those are the column indices from the scanned result (which might be
  // different from the original indices, because additional columns might be
  // missing) that will become part of the final result.
  std::vector<ColumnIndex> indicesToCopy;
  indicesToCopy.reserve(scanConfig.scanColumns_.size());
  // Helper lambda that narrows down the range of the block so that all values
  // in column `columnIdx` are equal to `relevantId`. If `relevantId` is
  // `std::nullopt`, the range is not narrowed down.
  auto filterColumn = [&block, &beginIdx, &endIdx, &indicesToCopy, &scanConfig](
                          std::optional<Id> relevantId, ColumnIndex columnIdx) {
    if (!relevantId.has_value()) {
      indicesToCopy.push_back(columnIdx);
      return;
    }
    const auto& column = block.getColumn(columnIdx);
    auto matchingRange = ql::ranges::equal_range(
        column.begin() + beginIdx, column.begin() + endIdx, relevantId.value());
    beginIdx = matchingRange.begin() - column.begin();
    endIdx = matchingRange.end() - column.begin();
    // The function `getFirstAndLastTripleIgnoringGraph` is the only function
    // where the passed `scanConfig` isn't created from the passed `scanSpec`.
    // Handle this case so that we don't drop the fixed columns in that case.
    if (ad_utility::contains(scanConfig.scanColumns_, columnIdx)) {
      indicesToCopy.push_back(columnIdx);
    }
  };

  // Now narrow down the range of the block by first `scanSpec.col0Id()`,
  // then `scanSpec.col1Id()`, and then `scanSpec.col2Id()`. This order is
  // important because the rows are sorted in that order.
  filterColumn(scanSpec.col0Id(), 0);
  filterColumn(scanSpec.col1Id(), 1);
  filterColumn(scanSpec.col2Id(), 2);

  // Copy all additional columns as-is.
  for (ColumnIndex i : ad_utility::integerRange(allAdditionalColumns.size())) {
    indicesToCopy.push_back(3 + i);
  }

  // Copy only the `columnSubset_` of the columns (if any).
  if (scanConfig.columnSubset_.has_value()) {
    indicesToCopy = ::ranges::to<std::vector>(
        scanConfig.columnSubset_.value() |
        ql::views::transform(
            [&indicesToCopy](ColumnIndex i) { return indicesToCopy.at(i); }));
  }

  // Now copy the range `[beginIdx, endIdx)` from `block` to `result`.
  DecompressedBlock result{indicesToCopy.size(), allocator_};
  result.insertAtEnd(block, beginIdx, endIdx, indicesToCopy);

  // Return the result.
  return result;
}

// ____________________________________________________________________________
template <bool exactSize>
std::pair<size_t, size_t> CompressedRelationReader::getResultSizeImpl(
    const ScanSpecAndBlocks& scanSpecAndBlocks,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    const CancellationHandle& cancellationHandle) const {
  const auto& blocks = scanSpecAndBlocks.getBlockMetadataView();
  auto beginBlock = ql::ranges::begin(blocks);
  auto endBlock = ql::ranges::end(blocks);
  const auto& scanSpec = scanSpecAndBlocks.scanSpec_;
  auto config = getScanConfig(scanSpec, {}, locatedTriplesPerBlock);

  // The first and the last block might be incomplete (that is, only
  // a part of these blocks is actually part of the result,
  // set up a lambda which allows us to read these blocks, and returns
  // the size of the result.
  size_t numResults = 0;
  // Determine the total size of the result.
  // First accumulate the complete blocks in the "middle"
  std::size_t inserted = 0;
  std::size_t deleted = 0;

  auto readSizeOfPossiblyIncompleteBlock = [&](const auto& block) {
    if (exactSize) {
      cancellationHandle->throwIfCancelled();
      numResults +=
          readPossiblyIncompleteBlock(scanSpec, config, block, std::nullopt,
                                      locatedTriplesPerBlock)
              .numRows();
    } else {
      // If the first and last triple of the block match, then we know that
      // the whole block belongs to the result.
      bool isComplete = isBlockCompletelyInScan(scanSpec, block);
      size_t divisor =
          isComplete
              ? 1
              : getRuntimeParameter<
                    &RuntimeParameters::smallIndexScanSizeEstimateDivisor_>();
      const auto [ins, del] =
          locatedTriplesPerBlock.numTriples(block.blockIndex_);
      auto trunc = [divisor](size_t num) {
        return std::max<size_t>(std::min<size_t>(num, 1), num / divisor);
      };
      inserted += trunc(ins);
      deleted += trunc(del);
      numResults += trunc(block.numRows_);
    }
  };

  // The first and the last block might be incomplete, compute
  // and store the partial results from them.
  if (beginBlock != endBlock) {
    readSizeOfPossiblyIncompleteBlock(*beginBlock);
    ++beginBlock;
  }
  if (beginBlock != endBlock) {
    readSizeOfPossiblyIncompleteBlock(*(std::prev(endBlock)));
    --endBlock;
  }

  ql::ranges::for_each(
      ql::ranges::subrange{beginBlock, endBlock}, [&](const auto& block) {
        const auto [ins, del] =
            locatedTriplesPerBlock.numTriples(block.blockIndex_);
        // For the exact size, a block with delta triples or with a triple that
        // occurs in several graphs (which the scan yields only once) has to be
        // read.
        if (!exactSize || (ins == 0 && del == 0 &&
                           !block.containsDuplicatesWithDifferentGraphs_)) {
          inserted += ins;
          deleted += del;
          numResults += block.numRows_;
        } else {
          // TODO<joka921> We could cache the exact size as soon as we
          // have merged the block once since the last update.
          cancellationHandle->throwIfCancelled();
          auto b = readAndDecompressBlock(block, config);
          numResults += b.has_value() ? b.value().block_.numRows() : 0u;
        }
      });
  return {numResults - std::min(deleted, numResults), numResults + inserted};
}

// ____________________________________________________________________________
std::pair<size_t, size_t> CompressedRelationReader::getSizeEstimateForScan(
    const ScanSpecAndBlocks& scanSpecAndBlocks,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock) const {
  // Without `exactSize`, no blocks are read, so there is nothing to cancel and
  // a handle that is never cancelled suffices.
  static const CancellationHandle neverCancelled =
      std::make_shared<ad_utility::CancellationHandle<>>();
  return getResultSizeImpl<false>(scanSpecAndBlocks, locatedTriplesPerBlock,
                                  neverCancelled);
}

// ____________________________________________________________________________
size_t CompressedRelationReader::getResultSizeOfScan(
    const ScanSpecAndBlocks& scanSpecAndBlocks,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    const CancellationHandle& cancellationHandle) const {
  auto [lower, upper] = getResultSizeImpl<true>(
      scanSpecAndBlocks, locatedTriplesPerBlock, cancellationHandle);
  AD_CORRECTNESS_CHECK(lower == upper);
  return lower;
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// ____________________________________________________________________________
cppcoro::generator<IdTable, CompressedRelationReader::LazyScanMetadata>
CompressedRelationReader::getDistinctCol0Ids(
    ScanSpecAndBlocks scanSpecAndBlocks, bool addGraphColumn,
    std::optional<std::vector<Id>> idFilter,
    CancellationHandle cancellationHandle,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    qlever::Executor executor) const {
  using namespace distinctCol0Ids;
  AD_CONTRACT_CHECK(cancellationHandle != nullptr);
  AD_CONTRACT_CHECK(scanSpecAndBlocks.scanSpec_.firstFreeColIndex() == 0,
                    "`getDistinctCol0Ids` only supports full scans.");
  AD_EXPENSIVE_CHECK(!idFilter.has_value() ||
                     ql::ranges::is_sorted(idFilter.value()));

  ColumnIndices additionalColumns =
      addGraphColumn ? ColumnIndices{ADDITIONAL_COLUMN_GRAPH_ID}
                     : ColumnIndices{};
  // Set up the same scan configuration that the actual scan below will use.
  // Out of that configuration we only need the `graphFilter_`, which knows
  // which blocks can be skipped entirely and which graphs are allowed; the
  // columns that `getScanConfig` also computes are only relevant for the scan
  // itself, which computes them again for its own blocks.
  auto scanConfig = getScanConfig(scanSpecAndBlocks.scanSpec_,
                                  additionalColumns, locatedTriplesPerBlock);
  auto [blocksToRead, fromMetadata] =
      BlockSelector{scanConfig.graphFilter_, addGraphColumn,     idFilter,
                    locatedTriplesPerBlock,  cancellationHandle, allocator_}
          .select(scanSpecAndBlocks);

  // Let the inner scan write its statistics (most importantly the number of
  // blocks it actually read) directly into our own details, such that the
  // consumer of this generator sees them.
  auto& details = co_await cppcoro::getDetails;
  details.numBlocksAll_ = scanSpecAndBlocks.sizeBlockMetadata_;
  auto scan = lazyScan(scanSpecAndBlocks.scanSpec_, std::move(blocksToRead),
                       std::move(additionalColumns), cancellationHandle,
                       locatedTriplesPerBlock, std::move(executor));
  scan.setDetailsPointer(&details);

  // The IDs are computed by merging two ascending sources: the IDs that are
  // known from the block metadata alone, and the IDs from the blocks that had
  // to be read. We process one ID at a time and collect its graph IDs (if
  // requested) from both sources before appending it to the result.
  IdCursor fromMetadataCursor{
      std::move(fromMetadata),
      graphColumnIfRequested(addGraphColumn, graphColumnInResult)};
  IdCursor fromBlocksCursor{
      [&scan]() { return scan.get(); },
      graphColumnIfRequested(addGraphColumn, graphColumnInBlock)};
  RequestedIdsCursor requestedIds{idFilter};

  GraphSet graphs{allocator_};
  ResultBuilder result{addGraphColumn, idFilter, allocator_};
  for (;;) {
    cancellationHandle->throwIfCancelled();
    auto id = smallerId(fromMetadataCursor.peek(), fromBlocksCursor.peek());
    if (!id.has_value()) {
      break;
    }
    graphs.clear();
    fromMetadataCursor.consumeId(id.value(), graphs);
    fromBlocksCursor.consumeId(id.value(), graphs);
    // Blocks that had to be read can contain IDs that weren't requested.
    if (requestedIds.advanceTo(id.value())) {
      result.addId(id.value(), graphs);
    }
    if (result.chunkIsFull()) {
      co_yield result.extractChunk();
    }
  }
  if (!result.chunkIsEmpty()) {
    co_yield result.extractChunk();
  }
}
#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

// ____________________________________________________________________________
bool CompressedRelationReader::columnValuesAreKnownFromMetadata(
    const CompressedBlockMetadata& block, size_t numColumns,
    const LocatedTriplesPerBlock& locatedTriples) {
  if (block.containsInconsistentTriples(numColumns)) {
    return false;
  }
  // Each of the delta triples can delete at most one of the block's triples, so
  // if there are fewer of them than the block has rows, then at least one of
  // its triples remains. Note that `numTriples` only returns an upper bound
  // (which is on the safe side here), and that the block that purely consists
  // of delta triples has `numRows_ == 0` and is thus handled correctly, too.
  return locatedTriples.numTriples(block.blockIndex_).numDeleted_ <
         block.numRows_;
}

// ____________________________________________________________________________
bool CompressedRelationReader::isBlockCompletelyInScan(
    const ScanSpecification& scanSpec, const CompressedBlockMetadata& block) {
  return isTripleInSpecification(scanSpec, block.firstTriple_) &&
         isTripleInSpecification(scanSpec, block.lastTriple_);
}

// ____________________________________________________________________________
size_t CompressedRelationReader::getNumRowsLowerBound(
    const ScanSpecification& scanSpec, const CompressedBlockMetadata& block,
    const LocatedTriplesPerBlock& locatedTriples) {
  if (!isBlockCompletelyInScan(scanSpec, block) ||
      block.containsDuplicatesWithDifferentGraphs_ ||
      blockMayContainDisallowedGraphs(scanSpec.graphFilter(), block)) {
    return 0;
  }
  size_t numDeleted = locatedTriples.numTriples(block.blockIndex_).numDeleted_;
  return block.numRows_ - std::min(block.numRows_, numDeleted);
}

// ____________________________________________________________________________
bool CompressedRelationReader::contentsAreKnownFromMetadata(
    const CompressedBlockMetadata& block, size_t numColumns,
    const LocatedTriplesPerBlock& locatedTriples) {
  return !block.containsInconsistentTriples(numColumns) &&
         !block.containsDuplicatesWithDifferentGraphs_ &&
         !locatedTriples.containsTriples(block.blockIndex_);
}

// ____________________________________________________________________________
IdTable CompressedRelationReader::getDistinctColIdsAndCounts(
    ColumnIndex columnIndex, const ScanSpecAndBlocks& scanSpecAndBlocks,
    const CancellationHandle& cancellationHandle,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    qlever::Executor executor, const LimitOffsetClause& limitOffset) const {
  AD_CORRECTNESS_CHECK(columnIndex <= 1, "Only column 0 and 1 are supported");
  const auto& scanSpec = scanSpecAndBlocks.scanSpec_;
  AD_CORRECTNESS_CHECK(scanSpec.firstFreeColIndex() == columnIndex);
  // The result has two columns: one for the distinct `Id`s and one for their
  // counts.
  IdTableStatic<2> table(allocator_);

  // For LIMIT 0 we need to abort early for correctness (and it is also more
  // efficient).
  if (limitOffset.limitOrDefault() == 0) {
    return std::move(table).toDynamic();
  }

  // Get the `colId` and the count of each block from its metadata if its
  // contents are known from the metadata (in particular, all its rows have the
  // same `colId`). Collect the other blocks, which have to be read. Stop after
  // the blocks that yield at least the rows up to the end of the LIMIT.
  std::vector<std::pair<Id, size_t>> countsFromMetadata;
  std::vector<CompressedBlockMetadata> blocksToRead;
  const uint64_t numRowsNeeded =
      limitOffset.upperBound(std::numeric_limits<uint64_t>::max());
  uint64_t numRowsLowerBound = 0;
  for (const auto& block : scanSpecAndBlocks.getBlockMetadataView()) {
    if (numRowsLowerBound >= numRowsNeeded) {
      break;
    }
    cancellationHandle->throwIfCancelled();
    numRowsLowerBound +=
        getNumRowsLowerBound(scanSpec, block, locatedTriplesPerBlock);
    if (contentsAreKnownFromMetadata(block, columnIndex + 1,
                                     locatedTriplesPerBlock)) {
      countsFromMetadata.emplace_back(block.firstTriple_.getId(columnIndex),
                                      block.numRows_);
    } else {
      blocksToRead.push_back(block);
    }
  }

  // Read and decompress these blocks concurrently on the `executor`, with only
  // the grouped column. This is the first column of the scan result, because
  // the `columnIndex` is the first column that the `scanSpec` doesn't fix.
  // Also on the `executor`, turn each block into its runs of equal `colId`s,
  // one row with the `colId` and the length of the run per run.
  auto runsOfBlocks = readBlocksConcurrently(
      scanSpec, std::move(blocksToRead), {}, cancellationHandle,
      locatedTriplesPerBlock, std::move(executor), ColumnIndices{0},
      [this](const DecompressedBlock& block) {
        IdTableStatic<2> runs(allocator_);
        for (auto run :
             ::ranges::views::chunk_by(block.getColumn(0), std::equal_to{})) {
          runs.push_back({run.front(), Id::makeFromInt(static_cast<int64_t>(
                                           ::ranges::distance(run)))});
        }
        return runs;
      });

  // Append a run of `count` rows with the given `colId` to the result. If the
  // last row of the result has the same `colId`, add the `count` to it instead
  // (a run can continue in the next block).
  auto appendRun = [&table](Id colId, int64_t count) {
    size_t numRows = table.numRows();
    if (numRows > 0 && table(numRows - 1, 0) == colId) {
      table(numRows - 1, 1) =
          Id::makeFromInt(table(numRows - 1, 1).getInt() + count);
    } else {
      table.push_back({colId, Id::makeFromInt(count)});
    }
  };

  // Append the counts from the metadata in order up to (and including) the
  // `bound` (all of them if it is `std::nullopt`).
  auto nextFromMetadata = countsFromMetadata.begin();
  auto appendCountsFromMetadataUpTo = [&nextFromMetadata, &countsFromMetadata,
                                       &appendRun](std::optional<Id> bound) {
    for (; nextFromMetadata != countsFromMetadata.end() &&
           (!bound.has_value() || nextFromMetadata->first <= bound.value());
         ++nextFromMetadata) {
      appendRun(nextFromMetadata->first,
                static_cast<int64_t>(nextFromMetadata->second));
    }
  };

  // Append the runs of all `colId`s in ascending order, by merging the counts
  // from the metadata with the runs of the blocks that were read. Only the
  // first run of a block can continue a previous run, the others are appended
  // as a whole.
  //
  // NOTE: Before each block that was read, it suffices to append the counts
  // from the metadata up to its first `colId`, because the blocks are sorted
  // and only overlap in their first and last `colId`.
  while (auto runsAndStats = runsOfBlocks->get()) {
    cancellationHandle->throwIfCancelled();
    const auto& runs = runsAndStats.value().first;
    if (!runs.has_value() || runs.value().empty()) {
      continue;
    }
    Id firstColId = runs.value()(0, 0);
    appendCountsFromMetadataUpTo(firstColId);
    appendRun(firstColId, runs.value()(0, 1).getInt());
    table.insertAtEnd(runs.value(), 1);
  }
  appendCountsFromMetadataUpTo(std::nullopt);

  // Apply the `limitOffset` to the rows of the scan that the counts stand for.
  // Each group stands for the rows [groupBegin, groupEnd) of the scan. Keep
  // the groups that intersect the rows [offset, numRowsNeeded) of the
  // `limitOffset`, with the size of that intersection as their count.
  if (limitOffset.isUnconstrained()) {
    return std::move(table).toDynamic();
  }
  const uint64_t offset = limitOffset._offset;
  auto counts = table.getColumn(1);
  uint64_t groupBegin = 0;
  size_t firstRow = 0;
  size_t endRow = 0;
  for (; endRow < table.numRows() && groupBegin < numRowsNeeded; ++endRow) {
    uint64_t groupEnd =
        groupBegin + static_cast<uint64_t>(counts[endRow].getInt());
    if (groupEnd <= offset) {
      firstRow = endRow + 1;
    } else {
      counts[endRow] = Id::makeFromInt(static_cast<int64_t>(
          std::min(groupEnd, numRowsNeeded) - std::max(groupBegin, offset)));
    }
    groupBegin = groupEnd;
  }
  table.erase(table.begin() + endRow, table.end());
  table.erase(table.begin(), table.begin() + firstRow);
  return std::move(table).toDynamic();
}

// _____________________________________________________________________________
IdTable CompressedRelationReader::getDistinctCol1IdsAndCountsForAllCol0(
    const ScanSpecAndBlocks& scanSpecAndBlocks,
    const CancellationHandle& cancellationHandle,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    qlever::Executor executor) const {
  const auto& scanSpec = scanSpecAndBlocks.scanSpec_;
  AD_CONTRACT_CHECK(!scanSpec.col0Id().has_value() &&
                    !scanSpec.col1Id().has_value() &&
                    !scanSpec.col2Id().has_value() &&
                    scanSpec.graphFilter().areAllGraphsAllowed());
  IdTable col0Ids = getDistinctColIdsAndCounts(
      0, scanSpecAndBlocks, cancellationHandle, locatedTriplesPerBlock,
      executor, LimitOffsetClause{});
  // Concatenate the distinct column-1 values (and their counts) of all the
  // column-0 values, then sort them and add up the counts of equal values.
  IdTableStatic<2> result{allocator_};
  for (Id col0Id : col0Ids.getColumn(0)) {
    cancellationHandle->throwIfCancelled();
    IdTable col1Ids = getDistinctColIdsAndCounts(
        1,
        ScanSpecAndBlocks{ScanSpecification{col0Id, std::nullopt, std::nullopt},
                          scanSpecAndBlocks.blockMetadata_},
        cancellationHandle, locatedTriplesPerBlock, executor,
        LimitOffsetClause{});
    result.insertAtEnd(col1Ids);
  }
  ql::ranges::sort(result,
                   [](const auto& a, const auto& b) { return a[0] < b[0]; });
  // Add up the counts of equal values in place.
  size_t numDistinct = 0;
  for (size_t i = 0; i < result.numRows(); ++i) {
    if (numDistinct > 0 && result(numDistinct - 1, 0) == result(i, 0)) {
      result(numDistinct - 1, 1) = Id::makeFromInt(
          result(numDistinct - 1, 1).getInt() + result(i, 1).getInt());
    } else {
      result(numDistinct, 0) = result(i, 0);
      result(numDistinct, 1) = result(i, 1);
      ++numDistinct;
    }
  }
  result.resize(numDistinct);
  return std::move(result).toDynamic();
}
// _____________________________________________________________________________
CompressedBlock CompressedRelationReader::readCompressedBlockFromFile(
    const CompressedBlockMetadata& blockMetaData,
    ColumnIndicesRef columnIndices) const {
  CompressedBlock compressedBuffer;
  compressedBuffer.resize(columnIndices.size());
  // TODO<C++23> Use `ql::views::zip`
  for (size_t i = 0; i < compressedBuffer.size(); ++i) {
    const auto& offset =
        blockMetaData.getOffsetAndCompressedSizeForColumn(columnIndices[i]);
    auto& currentCol = compressedBuffer[i];
    currentCol.resize(offset.compressedSize_);
    file_.read(currentCol.data(), offset.compressedSize_, offset.offsetInFile_);
  }
  return compressedBuffer;
}

// ____________________________________________________________________________
DecompressedBlock CompressedRelationReader::decompressBlock(
    const CompressedBlock& compressedBlock, size_t numRowsToRead) const {
  DecompressedBlock decompressedBlock{compressedBlock.size(), allocator_};
  decompressedBlock.resize(numRowsToRead);
  for (size_t i = 0; i < compressedBlock.size(); ++i) {
    decompressColumn(compressedBlock[i], decompressedBlock.getColumn(i));
  }
  return decompressedBlock;
}

// ____________________________________________________________________________
DecompressedBlockAndMetadata
CompressedRelationReader::decompressAndPostprocessBlock(
    const CompressedBlock& compressedBlock, size_t numRowsToRead,
    const CompressedRelationReader::ScanImplConfig& scanConfig,
    const CompressedBlockMetadata& metadata) const {
  auto decompressedBlock = decompressBlock(compressedBlock, numRowsToRead);
  auto [numIndexColumns, includeGraphColumn] =
      prepareLocatedTriples(scanConfig.scanColumns_);
  bool hasUpdates = false;
  if (scanConfig.locatedTriples_.containsTriples(metadata.blockIndex_)) {
    decompressedBlock = scanConfig.locatedTriples_.mergeTriples(
        metadata.blockIndex_, decompressedBlock, numIndexColumns,
        includeGraphColumn);
    hasUpdates = true;
  }
  bool wasPostprocessed = false;
  if (useGraphPostProcessing_) {
    wasPostprocessed =
        scanConfig.graphFilter_.postprocessBlock(decompressedBlock, metadata);
  } else {
    // If we do not use graph postprocessing, we might still need to remove the
    // extra column.
    scanConfig.graphFilter_.deleteGraphColumnIfNecessary(decompressedBlock);
  }
  if (scanConfig.columnSubset_.has_value()) {
    decompressedBlock.setColumnSubset(scanConfig.columnSubset_.value());
  }
  return {std::move(decompressedBlock), wasPostprocessed, hasUpdates};
}

// ____________________________________________________________________________
void CompressedRelationReader::decompressColumn(
    const std::vector<char>& compressedBlock, IdColumnRef column) const {
  ad_utility::idColumnByteIO::decode(
      column, [this, &compressedBlock](const auto& buffers) {
        zstdContext_->decompressChunks(compressedBlock, buffers);
      });
}

// ____________________________________________________________________________
std::optional<DecompressedBlockAndMetadata>
CompressedRelationReader::readAndDecompressBlock(
    const CompressedBlockMetadata& blockMetaData,
    const ScanImplConfig& scanConfig) const {
  if (scanConfig.graphFilter_.canBlockBeSkipped(blockMetaData)) {
    return std::nullopt;
  }

  // If the block has no located triples and is not filtered by graph or
  // because of duplicates, read and decompress only the `outputColumns_` (in
  // particular not the graph column if it is deleted anyway). Otherwise read
  // all the `scanColumns_` and postprocess the block.
  bool needsPostprocessing =
      scanConfig.locatedTriples_.containsTriples(blockMetaData.blockIndex_) ||
      (useGraphPostProcessing_ &&
       scanConfig.graphFilter_.blockMightBeFiltered(blockMetaData));
  CompressedBlock compressedColumns = readCompressedBlockFromFile(
      blockMetaData, needsPostprocessing ? scanConfig.scanColumns_
                                         : scanConfig.outputColumns_);
  const auto numRowsToRead = blockMetaData.numRows_;
  if (!needsPostprocessing) {
    return DecompressedBlockAndMetadata{
        decompressBlock(compressedColumns, numRowsToRead), false, false};
  }
  return decompressAndPostprocessBlock(compressedColumns, numRowsToRead,
                                       scanConfig, blockMetaData);
}
// _____________________________________________________________________________
auto CompressedRelationReader::getFirstAndLastTripleIgnoringGraph(
    const ScanSpecAndBlocks& metadataAndBlocks,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock) const
    -> std::optional<ScanSpecAndBlocksAndBounds::FirstAndLastTriple> {
  if (metadataAndBlocks.sizeBlockMetadata_ == 0) {
    return std::nullopt;
  }
  const auto& blocks = metadataAndBlocks.getBlockMetadataView();
  const auto& scanSpec = metadataAndBlocks.scanSpec_;

  ScanSpecification scanSpecForAllColumns{std::nullopt, std::nullopt,
                                          std::nullopt};
  auto config =
      getScanConfig(scanSpecForAllColumns,
                    std::array{ColumnIndex{ADDITIONAL_COLUMN_GRAPH_ID}},
                    locatedTriplesPerBlock);
  auto scanBlock = [this, &scanSpec, &config, &locatedTriplesPerBlock](
                       const CompressedBlockMetadata& block) {
    // Note: the following call only returns the part of the block that
    // matches the `col0` and `col1`.
    return readPossiblyIncompleteBlock(scanSpec, config, block, std::nullopt,
                                       locatedTriplesPerBlock);
  };

  auto rowToTriple =
      [&](const auto& row) -> CompressedBlockMetadata::PermutedTriple {
    AD_CORRECTNESS_CHECK(!scanSpec.col0Id().has_value() ||
                         row[0] == scanSpec.col0Id().value());
    return {row[0], row[1], row[2], row[ADDITIONAL_COLUMN_GRAPH_ID]};
  };

  // NOTE: Without updates, it would suffice to look at the first and last
  // block in order to determine the first and last triple. However, with
  // updates, all triples in a block might be deleted.

  // Find the first non-empty block.
  auto [firstBlock, firstBlockIt] = [&]() {
    auto last = std::prev(blocks.end());
    for (auto it = blocks.begin(); it != blocks.end(); ++it) {
      auto block = scanBlock(*it);
      if (!block.empty() || it == last) {
        return std::pair{std::move(block), it};
      }
    }
    AD_FAIL();
  }();

  // If we did not find a non-empty block, the scan result is empty and there
  // is no first or last triple.
  if (firstBlock.empty()) {
    return std::nullopt;
  }

  // Find the last non-empty block. Avoid reading the first non-empty block
  // again.
  DecompressedBlock lastBlock{allocator_};
  for (auto it = std::prev(blocks.end());
       it != firstBlockIt && lastBlock.empty(); --it) {
    lastBlock = scanBlock(*it);
  }

  // Handle the case where the first and last non-empty block are the same.
  const auto& actualLastBlock = lastBlock.empty() ? firstBlock : lastBlock;

  AD_CORRECTNESS_CHECK(!actualLastBlock.empty());
  return ScanSpecAndBlocksAndBounds::FirstAndLastTriple{
      rowToTriple(firstBlock.front()), rowToTriple(actualLastBlock.back())};
}

// ____________________________________________________________________________
ad_utility::HashSetWithMemoryLimit<Id::T>
CompressedRelationReader::computeUniqueGraphIds(
    const CompressedRelationReader::ScanSpecAndBlocks& scanSpecAndBlocks,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock,
    const CancellationHandle& cancellationHandle,
    const Allocator& allocator) const {
  ad_utility::HashSetWithMemoryLimit<Id::T> graphIds{allocator.as<Id::T>()};
  std::array<ColumnIndex, 1> additionalColumns{ADDITIONAL_COLUMN_GRAPH_ID};
  const auto scanConfig =
      getScanConfig(ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
                    additionalColumns, locatedTriplesPerBlock);

  for (const auto& metadata : scanSpecAndBlocks.getBlockMetadataView()) {
    bool shouldScan =
        !metadata.graphInfo_.has_value() ||
        ql::ranges::any_of(metadata.graphInfo_.value(), [&graphIds](Id id) {
          return !ad_utility::contains(graphIds, id.getBits());
        });
    if (shouldScan) {
      auto block = readAndDecompressBlock(metadata, scanConfig);
      cancellationHandle->throwIfCancelled();
      AD_CORRECTNESS_CHECK(block.has_value());
      for (Id id : block->block_.getColumn(ADDITIONAL_COLUMN_GRAPH_ID)) {
        graphIds.insert(id.getBits());
      }
    }
  }
  return graphIds;
}

// ____________________________________________________________________________
std::vector<ColumnIndex> CompressedRelationReader::prepareColumnIndices(
    std::initializer_list<ColumnIndex> baseColumns,
    ColumnIndicesRef additionalColumns) {
  std::vector<ColumnIndex> result;
  result.reserve(baseColumns.size() + additionalColumns.size());
  ql::ranges::copy(baseColumns, std::back_inserter(result));
  ql::ranges::copy(additionalColumns, std::back_inserter(result));
  return result;
}

// ____________________________________________________________________________
std::vector<ColumnIndex> CompressedRelationReader::prepareColumnIndices(
    const ScanSpecification& scanSpec, ColumnIndicesRef additionalColumns) {
  if (scanSpec.col2Id().has_value()) {
    return prepareColumnIndices({}, additionalColumns);
  } else if (scanSpec.col1Id().has_value()) {
    return prepareColumnIndices({2}, additionalColumns);
  } else if (scanSpec.col0Id().has_value()) {
    return prepareColumnIndices({1, 2}, additionalColumns);
  } else {
    return prepareColumnIndices({0, 1, 2}, additionalColumns);
  }
}

// ___________________________________________________________________________
std::pair<size_t, bool> CompressedRelationReader::prepareLocatedTriples(
    ColumnIndicesRef columns) {
  AD_CORRECTNESS_CHECK(ql::ranges::is_sorted(columns));
  // Compute number of columns that should be read (except the graph column
  // and any payload columns).
  size_t numScanColumns = [&]() -> size_t {
    if (columns.empty() || columns[0] > 3) {
      return 0;
    } else {
      return 3 - columns[0];
    }
  }();
  // Check if one of the columns is the graph column.
  auto it = ql::ranges::find(columns, ADDITIONAL_COLUMN_GRAPH_ID);
  bool containsGraphId = it != columns.end();
  if (containsGraphId) {
    AD_CORRECTNESS_CHECK(it - columns.begin() ==
                         static_cast<int>(numScanColumns));
  }
  return {numScanColumns, containsGraphId};
}

// _____________________________________________________________________________
std::optional<CompressedRelationMetadata>
CompressedRelationReader::getMetadataForSmallRelation(
    const ScanSpecAndBlocks& scanSpecAndBlocks, Id col0Id,
    const LocatedTriplesPerBlock& locatedTriplesPerBlock) const {
  CompressedRelationMetadata metadata;
  metadata.col0Id_ = col0Id;
  metadata.offsetInBlock_ = 0;
  const auto& scanSpec = scanSpecAndBlocks.scanSpec_;
  auto config = getScanConfig(scanSpec, {}, locatedTriplesPerBlock);
  const auto& blocks = scanSpecAndBlocks.getBlockMetadataView();
  // For relations that already span more than one block when the index is first
  // built, this function should never be called. With SPARQL UPDATE it might
  // happen that a relation starts in a single block, but added triples land in
  // an adjacent block (because the relation was right at the end of a block).
  // In this case we might also see two blocks here.
  AD_CONTRACT_CHECK(scanSpecAndBlocks.sizeBlockMetadata_ <= 2,
                    "Should only be called for small relations (contained in "
                    "at most one block), or relations that started in a single "
                    "block, but were extended into the adjacent block by "
                    "SPARQL UPDATE, but found a relation which spans ",
                    scanSpecAndBlocks.sizeBlockMetadata_, "block.");

  ad_utility::HashSet<Id> distinctCol2;
  size_t numRowsTotal = 0;
  size_t numDistinct = 0;
  for (const auto& blockMetadata : blocks) {
    auto block = readPossiblyIncompleteBlock(
        scanSpec, config, blockMetadata, std::nullopt, locatedTriplesPerBlock);

    numRowsTotal += block.numRows();
    // The `col1` is sorted, so we compute the multiplicity using `unique`.
    //
    // NOTE 1: `ql::ranges::unique` does not work because of a discrepancy in
    // the return types between `std::ranges` and `range-v3`.
    //
    // NOTE 2: The distinct count might be off by one in the case of two
    // blocks, because we perform the `unique` separately for both blocks. But
    // as the multiplicity is only an approximate measure used for query
    // planning statistics, this is not an issue.
    const auto& blockCol = block.getColumn(0);
    auto endOfUnique = ::ranges::unique(blockCol);
    numDistinct += endOfUnique - blockCol.begin();

    // The `col2` is unsorted, so we use a hash map.
    for (auto id : block.getColumn(1)) {
      distinctCol2.insert(id);
    }
  };

  if (numRowsTotal == 0) {
    return std::nullopt;
  }
  metadata.numRows_ = numRowsTotal;
  metadata.multiplicityCol1_ =
      CompressedRelationWriter::computeMultiplicity(numRowsTotal, numDistinct);
  metadata.multiplicityCol2_ = CompressedRelationWriter::computeMultiplicity(
      numRowsTotal, distinctCol2.size());
  return metadata;
}

// _____________________________________________________________________________
auto CompressedRelationReader::getScanConfig(
    const ScanSpecification& scanSpec, ColumnIndicesRef additionalColumns,
    const LocatedTriplesPerBlock& locatedTriples,
    std::optional<ColumnIndices> columnSubset) -> ScanImplConfig {
  auto columnIndices = prepareColumnIndices(scanSpec, additionalColumns);

  // Determine the columns of the result, that is, the `columnIndices` (which
  // do not contain the graph column yet) restricted to the `columnSubset`.
  auto outputColumns = [&columnSubset, &columnIndices]() -> ColumnIndices {
    if (!columnSubset.has_value()) {
      return columnIndices;
    }
    const auto& subset = columnSubset.value();
    AD_CONTRACT_CHECK(
        ql::ranges::adjacent_find(subset, std::greater_equal{}) ==
                subset.end() &&
            (subset.empty() || subset.back() < columnIndices.size()),
        "The `columnSubset` of a scan must be strictly increasing and only "
        "contain indices of result columns.");
    return ::ranges::to<std::vector>(
        subset | ql::views::transform([&columnIndices](ColumnIndex i) {
          return columnIndices.at(i);
        }));
  }();

  // Determine the index of the graph column (which we need either for
  // filtering or for the output or both) and whether we we need it for
  // the output or not.
  //
  // NOTE: The graph column has to come directly after the triple columns and
  // before any additional payload columns. Otherwise `prepareLocatedTriples`
  // will throw an assertion.
  auto [graphColumnIndex,
        deleteGraphColumn] = [&]() -> std::pair<size_t, bool> {
    auto it = ql::ranges::find(columnIndices, ADDITIONAL_COLUMN_GRAPH_ID);
    if (it == columnIndices.end()) {
      size_t idx = columnIndices.size() - additionalColumns.size();
      columnIndices.insert(columnIndices.begin() + idx,
                           ADDITIONAL_COLUMN_GRAPH_ID);
      return {idx, true};
    }
    return {ql::ranges::distance(columnIndices.begin(), it), false};
  }();
  FilterDuplicatesAndGraphs graphFilter{scanSpec.graphFilter(),
                                        graphColumnIndex, deleteGraphColumn};
  return {std::move(columnIndices), std::move(outputColumns),
          std::move(columnSubset), std::move(graphFilter), locatedTriples};
}

// _____________________________________________________________________________
void CompressedRelationReader::LazyScanMetadata::update(
    const DecompressedBlockAndMetadata& blockAndMetadata) {
  numBlocksPostprocessed_ +=
      static_cast<size_t>(blockAndMetadata.wasPostprocessed_);
  numBlocksWithUpdate_ +=
      static_cast<size_t>(blockAndMetadata.containsUpdates_);
  ++numBlocksRead_;
  numElementsRead_ += blockAndMetadata.block_.numRows();
}

// _____________________________________________________________________________
void CompressedRelationReader::LazyScanMetadata::update(
    const std::optional<DecompressedBlockAndMetadata>& blockAndMetadata) {
  if (blockAndMetadata.has_value()) {
    update(blockAndMetadata.value());
  } else {
    ++numBlocksSkippedBecauseOfGraph_;
  }
}

// _____________________________________________________________________________
void CompressedRelationReader::LazyScanMetadata::aggregate(
    const LazyScanMetadata& newValue) {
  numElementsYielded_ += newValue.numElementsYielded_;
  blockingTime_ += newValue.blockingTime_;
  numBlocksRead_ += newValue.numBlocksRead_;
  numBlocksAll_ += newValue.numBlocksAll_;
  numElementsRead_ += newValue.numElementsRead_;
  numBlocksSkippedBecauseOfGraph_ += newValue.numBlocksSkippedBecauseOfGraph_;
  numBlocksPostprocessed_ += newValue.numBlocksPostprocessed_;
  numBlocksWithUpdate_ += newValue.numBlocksWithUpdate_;
}
