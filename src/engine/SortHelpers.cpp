// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold <buchhold@cs.uni-freiburg.de>, UFR
// 2023 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/SortHelpers.h"

#include "engine/ResultPrefix.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "global/RuntimeParameters.h"
#include "index/ExternalSortFunctors.h"
#include "index/IdTableUtils.h"
#include "util/StringWithAllocator.h"
#include "util/UuidGenerator.h"

namespace qlever::sortHelpers {

namespace {
// Type alias for the external sorter.
//
// TODO: The `SortByColumns` has runtime state (the vector of column indices).
// This could be made more efficient by using `ad_utility::callFixedSize` on
// the number of sort columns and permuting the columns such that the sort
// columns come first.
using Sorter = ad_utility::CompressedExternalIdTableSorter<SortByColumns, 0>;

// The context in which the sorting happens.
struct SortContext {
  const Operation& operation_;
  qlm::vector<ColumnIndex> sortColumns_;
  size_t numColumns_;

  // Check the cancellation via the `operation_`, s.t. a cancellation message
  // contains its descriptor and the `location` of the check.
  void checkCancellation(
      ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) const {
    operation_.checkCancellation(location);
  }

  // Sort in memory, using `IdTableUtils::sort`.
  Result sortInMemory(IdTable idTable, LocalVocab localVocab) const {
    operation_.runtimeInfo().addDetail("is-external", "false");
    IdTableUtils::sort(idTable, sortColumns_, operation_.sortConfig());
    return {std::move(idTable), sortColumns_, std::move(localVocab)};
  }

  // Sort externally, using `CompressedExternalIdTableSorter`, using the value
  // of `sort-in-memory-threshold` as memory limit.
  //
  // The `collectedBlocks` are the blocks that have already been read from
  // `input` (until the `sort-in-memory-threshold` was exceeded), and the
  // remaining blocks to be read are provided via `it` and `end`. The local
  // vocabs of all these blocks are merged into `mergedLocalVocab` (which
  // already contains the local vocab of a fully materialized `input`). The
  // shared pointer `input` is provided so that its resources can be freed once
  // all blocks have been pushed to the external sorter.
  //
  // NOTE: `Iterator` and `Sentinel` are separate template types because C++20
  // ranges (like `InputRangeFromGet`) use different types for begin and end.
  template <typename Iterator, typename Sentinel>
  Result sortExternally(qlm::vector<Result::IdTableVocabPair> collectedBlocks,
                        LocalVocab mergedLocalVocab, Iterator it, Sentinel end,
                        std::shared_ptr<const Result> input,
                        bool requestLaziness) const {
    operation_.runtimeInfo().addDetail("is-external", "true");

    // Create a unique temporary filename in the index directory.
    const std::string& onDiskBase =
        operation_.getExecutionContext()->getIndex().getOnDiskBase();
    ad_utility::UuidGenerator uuidGen;
    std::string tempFilename =
        absl::StrCat(onDiskBase, ".sort.", uuidGen(), ".dat");

    // Use the value of `sort-in-memory-threshold` also as memory limit for the
    // external sorter.
    ad_utility::MemorySize memoryLimit =
        getRuntimeParameter<&RuntimeParameters::sortInMemoryThreshold_>();
    const auto& allocator = operation_.allocator();

    // We use a `unique_ptr` because the `Sorter` is not moveable (contains
    // `std::atomic`), but the `unique_ptr` can be moved into the lambda below.
    auto sorter = std::make_unique<Sorter>(
        tempFilename, numColumns_, memoryLimit, allocator,
        ad_utility::DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
        SortByColumns{sortColumns_}, operation_.cancellationHandle());

    // Let the sorter do its parallel work on the executor of the query, exactly
    // like the in-memory sort (by default, a sorter uses all the threads of the
    // global thread pool, which is not bound by `max-num-threads-per-query`).
    sorter->setExecutor(operation_.sortConfig().executor_,
                        operation_.sortConfig().numTasksInFlight_);

    // Push the already collected blocks and the remaining blocks from the
    // iterator. For lazy input, the iterator yields `IdTableVocabPair` (move
    // the table, merge the local vocab). For materialized input, the iterator
    // yields `const IdTable&` (pass to `pushBlock`, which handles chunking
    // internally).
    for (auto& [block, localVocab] : collectedBlocks) {
      sorter->pushBlock(std::move(block));
      mergedLocalVocab.mergeWith(localVocab);
    }
    collectedBlocks.clear();
    while (it != end) {
      checkCancellation();
      if constexpr (ad_utility::isSimilar<ql::iter_value_t<Iterator>,
                                          Result::IdTableVocabPair>) {
        auto& idTableAndLocalVocab = *it;
        sorter->pushBlock(std::move(idTableAndLocalVocab.idTable_));
        mergedLocalVocab.mergeWith(idTableAndLocalVocab.localVocab_);
      } else {
        // NOTE: `pushBlock` copies the columns of the input into the sorter's
        // internal buffer and flushes that buffer to disk when it is full. This
        // avoids having to clone the (potentially large) input table.
        sorter->pushBlock(*it);
      }
      ++it;
    }

    // The `input` has served its purpose; we can (and should) free its
    // resources.
    input.reset();

    // If laziness is not requested, materialize the result. The sorter knows
    // the size of the result, so we can reserve exactly the right amount of
    // space.
    //
    // NOTE: The sorter cannot cheaply yield the result as a single block: if
    // there are several sorted runs, the parallel merge yields separate blocks
    // for each of its chunks. (If there is only a single run, it is yielded as
    // a single block anyway.)
    if (!requestLaziness) {
      IdTable result{numColumns_, allocator};
      result.reserve(sorter->size());
      for (auto& block : sorter->getSortedBlocks<0>()) {
        checkCancellation();
        result.insertAtEnd(block);
      }
      checkCancellation();
      return {std::move(result), sortColumns_, std::move(mergedLocalVocab)};
    }

    // Otherwise, return a lazy result that yields sorted blocks. Each block
    // gets a clone of the merged local vocab because the consumers may read
    // only a subset of blocks.
    auto sortedBlocks = sorter->getSortedBlocks<0>();
    return {Result::LazyResult{ad_utility::CachingTransformInputRange{
                std::move(sortedBlocks),
                [sorter = std::move(sorter),
                 mergedLocalVocab =
                     std::move(mergedLocalVocab)](IdTableStatic<0>& block) {
                  IdTable idTable = std::move(block).toDynamic();
                  return Result::IdTableVocabPair{std::move(idTable),
                                                  mergedLocalVocab.clone()};
                }}},
            sortColumns_};
  }
};
}  // namespace

// _____________________________________________________________________________
bool isSortedBy(ql::span<const ColumnIndex> sortedBy,
                ql::span<const ColumnIndex> sortColumns) {
  return sortColumns.size() <= sortedBy.size() &&
         ql::ranges::equal(sortColumns, sortedBy.first(sortColumns.size()));
}

// _____________________________________________________________________________
qlm::string makeSortCacheKey(ql::span<const ColumnIndex> sortColumns,
                             std::string_view subtreeCacheKey,
                             const ad_utility::AllocatorWithLimit<Id>& alloc) {
  auto key = qlm::StrCat(alloc, "SORT(internal) on columns:");
  for (const auto& sortCol : sortColumns) {
    qlm::StrAppend(&key, "asc(", sortCol, ") ");
  }
  qlm::StrAppend(&key, "\n", subtreeCacheKey);
  return key;
}

// _____________________________________________________________________________
size_t maxNumRowsToSortInMemory(size_t numColumns) {
  return getRuntimeParameter<&RuntimeParameters::sortInMemoryThreshold_>()
             .getBytes() /
         (std::max(numColumns, size_t{1}) * BYTES_PER_ID_COLUMN_ENTRY);
}

// _____________________________________________________________________________
Result sortResult(const Operation& operation,
                  std::shared_ptr<const Result> input,
                  ql::span<const ColumnIndex> sortColumns,
                  bool requestLaziness) {
  AD_CONTRACT_CHECK(input != nullptr);
  const size_t numColumns = operation.getResultWidth();
  SortContext context{
      operation,
      qlm::vector<ColumnIndex>{sortColumns.begin(), sortColumns.end(),
                               operation.allocator()},
      numColumns};
  // Maximum number of rows that can be sorted in memory.
  size_t maxNumRowsToBeSortedInMemory = maxNumRowsToSortInMemory(numColumns);

  // For fully materialized input, we know the size upfront.
  if (input->isFullyMaterialized()) {
    if (input->idTableView().numRows() <= maxNumRowsToBeSortedInMemory) {
      return context.sortInMemory(
          input->cloneIdTable(operation.cancellationChecker()),
          input->getCopyOfLocalVocab());
    }
    LocalVocab localVocab = input->getCopyOfLocalVocab();
    ql::span<const IdTableView<0>> inputViewSpan{&input->idTableView(), 1};
    return context.sortExternally(
        qlm::vector<Result::IdTableVocabPair>{operation.allocator()},
        std::move(localVocab), inputViewSpan.begin(), inputViewSpan.end(),
        std::move(input), requestLaziness);
  }

  // For lazy input, collect blocks until we exceed the threshold. Note that we
  // may exceed the threshold by the size of one block.
  auto checkCancellation = operation.cancellationChecker();
  ResultPrefix prefix{*input, numColumns, maxNumRowsToBeSortedInMemory,
                      operation.allocator(), checkCancellation};

  // If we exceeded the threshold (by one block), use external sort.
  if (!prefix.fitsIntoLimit(maxNumRowsToBeSortedInMemory)) {
    auto& remainder = prefix.remainder();
    // The `ResultPrefix` stays alive (and with it the `remainder`) until the
    // external sorter has consumed all blocks.
    auto collectedBlocks = std::move(prefix).moveMaterializedBlocks();
    return context.sortExternally(
        std::move(collectedBlocks), LocalVocab{operation.allocator()},
        remainder.begin(), remainder.end(), std::move(input), requestLaziness);
  }

  // Stayed under threshold: concatenate and sort in-memory.
  auto [combined, localVocab] =
      std::move(prefix).concatenateMaterializedBlocks(checkCancellation);
  return context.sortInMemory(std::move(combined), std::move(localVocab));
}

}  // namespace qlever::sortHelpers
