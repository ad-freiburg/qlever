//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "index/IndexRebuilder.h"

#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <array>
#include <atomic>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "backports/algorithm.h"
#include "engine/idTable/IdTable.h"
#include "global/FileSuffixConstants.h"
#include "global/Id.h"
#include "global/RuntimeParameters.h"
#include "index/IndexImpl.h"
#include "index/IndexRebuilderImpl.h"
#include "index/LocalVocabEntry.h"
#include "index/Permutation.h"
#include "index/vocabulary/PolymorphicVocabulary.h"
#include "util/CancellationHandle.h"
#include "util/ConcurrencyLimitedExecutor.h"
#include "util/Exception.h"
#include "util/ExceptionHandling.h"
#include "util/FairShareExecutor.h"
#include "util/InputRangeUtils.h"
#include "util/Log.h"
#include "util/ProgressBar.h"
#include "util/StringUtils.h"
#include "util/Timer.h"

namespace qlever::indexRebuilder {

namespace {

// Helper struct that stores where a local vocab entry should be inserted into
// the original vocab and what the original `Id` of the local vocab entry was
// (so that we can create the mapping from old.
struct InsertionInfo {
  // The position indicates the gap between the actual values, so 0 means that
  // the local vocab entry should be inserted before the first entry of the
  // original vocab, 1 means that it should be inserted between the first and
  // second entry of the original vocab, etc.
  VocabIndex insertionPosition_;
  std::string_view word_;
  Id originalId_;
};

// Merge the local vocab entries with the original vocab and write a new
// vocabulary. Returns a mapping from the old local vocab `Id`s bit
// representation (for cheaper hash functions) to new `Id`s.
LocalVocabMapping mergeVocabs(const std::string& vocabularyName,
                              const Index::Vocab& vocab,
                              const std::vector<InsertionInfo>& insertInfo,
                              const std::function<void(size_t)>& progress) {
  auto vocabWriter = vocab.makeWordWriterPtr(vocabularyName);
  LocalVocabMapping localVocabMapping;
  // Report the number of written words to `progress` in batches: each report
  // is a mutex-protected addition on a shared counter (see
  // `ad_utility::ConcurrentProgressBar`), so reporting every single word
  // would be needlessly expensive. The exact batch size is not important.
  size_t wordsSinceLastProgress = 0;
  auto noteWord = [&progress, &wordsSinceLastProgress]() {
    if (++wordsSinceLastProgress == 65536) {
      progress(wordsSinceLastProgress);
      wordsSinceLastProgress = 0;
    }
  };
  auto writeWordFromVocab = [&vocab, &vocabWriter,
                             &noteWord](const IndexAndWord& indexAndWord) {
    const auto& [_, word] = indexAndWord;
    (*vocabWriter)(word, vocab.shouldBeExternalized(word));
    noteWord();
  };
  auto writeWordFromLocalVocab = [&vocab, &vocabWriter, &localVocabMapping,
                                  &noteWord](const InsertionInfo& info) {
    const auto& [_, word, originalId] = info;
    auto newIndex = (*vocabWriter)(word, vocab.shouldBeExternalized(word));
    localVocabMapping.emplace(
        originalId.getBits(),
        Id::makeFromVocabIndex(VocabIndex::make(newIndex)));
    noteWord();
  };
  ad_utility::OverloadCallOperator writer{std::move(writeWordFromVocab),
                                          std::move(writeWordFromLocalVocab)};
  ql::ranges::merge(
      vocab.scanAll(), insertInfo,
      ad_utility::IteratorForAssigmentOperator{writer}, {},
      // The tags ensure that the local vocab entries are sorted before all the
      // original vocab entries, even if they share the same vocab index as
      // insertion position.
      [tag = 1](const IndexAndWord& indexAndWord) {
        return std::tie(indexAndWord.index_, tag);
      },
      [tag = 0](const InsertionInfo& info) {
        return std::tie(info.insertionPosition_.get(), tag);
      });
  if (wordsSinceLastProgress > 0) {
    progress(wordsSinceLastProgress);
  }
  return localVocabMapping;
}
}  // namespace

// _____________________________________________________________________________
std::tuple<InsertionPositions, LocalVocabMapping> materializeLocalVocab(
    const std::vector<LocalVocabIndex>& entries, const Index::Vocab& vocab,
    const std::string& newIndexName,
    const std::function<void(size_t)>& progress) {
  std::vector<InsertionInfo> insertInfo;
  insertInfo.reserve(entries.size());

  for (auto* entry : entries) {
    // All entries have to be words that are not yet part of `vocab` (an equal
    // range means "not contained"), because they are about to be added to it.
    // `LocalVocab::getIdAndAddIfNotContained` guarantees this.
    const auto& [lower, upper] = entry->positionInVocab();
    AD_CORRECTNESS_CHECK(lower == upper, "The word ",
                         entry->asLiteralOrIri().toStringRepresentation(),
                         " is stored in a local vocab although it already is "
                         "part of the vocabulary of the index");
    Id id = Id::fromBits(upper.get());
    AD_CORRECTNESS_CHECK(id.getDatatype() == Datatype::VocabIndex);
    insertInfo.emplace_back(id.getVocabIndex(),
                            entry->asLiteralOrIri().toStringRepresentation(),
                            Id::makeFromLocalVocabIndex(entry));
  }
  // Sort by insertion position, then by the original `Id`. It would probably
  // suffice to just sort by `Id`, but it is faster to check the two numbers
  // first that we already computed.
  ql::ranges::sort(insertInfo, {}, [](const InsertionInfo& info) {
    return std::tie(info.insertionPosition_, info.originalId_);
  });

  LocalVocabMapping localVocabMapping =
      mergeVocabs(newIndexName + VOCAB_SUFFIX, vocab, insertInfo, progress);
  auto denseInfo = insertInfo |
                   ql::views::transform(&InsertionInfo::insertionPosition_) |
                   ::ranges::to<std::vector>;
  return std::make_tuple(std::move(denseInfo), std::move(localVocabMapping));
}

// _____________________________________________________________________________
BlankNodeBlocks flattenBlankNodeBlocks(const OwnedBlocks& ownedBlocks) {
  auto result = ownedBlocks |
                ql::views::transform(&OwnedBlocksEntry::blockIndices_) |
                ql::views::join | ::ranges::to<std::vector>;
  ql::ranges::sort(result);
  return result;
}

// _____________________________________________________________________________
namespace {
// Return the number of `insertionPositions` that are not larger than `value`.
size_t numInsertionsUpTo(VocabIndex value,
                         const InsertionPositions& insertionPositions) {
  return ql::ranges::distance(
      insertionPositions.begin(),
      ql::ranges::upper_bound(insertionPositions, value, std::less{}));
}

// Return the number of `insertionPositions` that belong to another vocabulary
// than `value`, namely to one of the underlying vocabularies of a split
// vocabulary that come before the one of `value`. For a vocabulary that is not
// split, and for the first underlying vocabulary, this is zero.
//
// NOTE: Each underlying vocabulary numbers its words on its own, so these
// insertions must not shift the index of `value`.
size_t numInsertionsIntoPreviousVocabularies(
    VocabIndex value, const InsertionPositions& insertionPositions) {
  uint64_t firstIndexOfVocabulary =
      value.get() & PolymorphicVocabulary::splitVocabularyMarkerBitMask;
  if (firstIndexOfVocabulary == 0) [[likely]] {
    return 0;
  }
  return ql::ranges::distance(
      insertionPositions.begin(),
      ql::ranges::lower_bound(insertionPositions,
                              VocabIndex::make(firstIndexOfVocabulary),
                              std::less{}));
}

// Apply `offset` to `value` and return the new `Id` resulting from this.
Id applyOffset(VocabIndex value, size_t offset) {
  return Id::makeFromVocabIndex(VocabIndex::make(value.get() + offset));
}

// The implementation of the two overloads of `remapVocabId` with a `hint`.
// The `numInsertionsBefore` is called with the vocab index of `original` and
// returns the number of insertions into the underlying vocabularies before
// its own.
template <typename F>
Id remapVocabIdWithHint(Id original,
                        const InsertionPositions& insertionPositions,
                        size_t& hint, const F& numInsertionsBefore) {
  AD_EXPENSIVE_CHECK(
      original.getDatatype() == Datatype::VocabIndex,
      "Only ids resembling a vocab index can be remapped with this function.");
  AD_EXPENSIVE_CHECK(hint <= insertionPositions.size(),
                     "Hint must be a valid index into the insertion positions "
                     "or equal to its size.");
  auto value = original.getVocabIndex();
  auto isUpperBound = [value, &insertionPositions](size_t candidate) {
    return candidate == insertionPositions.size() ||
           insertionPositions[candidate] > value;
  };

  // Update `hint` to the correct upper bound for `value`. Avoid writing `hint`
  // in cases where that's not necessary.
  [&hint, &isUpperBound, &value, &insertionPositions]() {
    // Check if the cached hint is still the upper bound for `value`.
    if (isUpperBound(hint)) [[likely]] {
      // `hint` is an upper bound, so check if `hint - 1` is not an upper bound.
      if (hint == 0 || !isUpperBound(hint - 1)) [[likely]] {
        // `hint` still is the correct upper bound, so there is nothing to do.
        return;
      }
    } else {
      // Check if `hint + 1` is an upper bound. This is the case when we just
      // move the hint forward by one position.
      size_t next = hint + 1;
      if (isUpperBound(next)) [[likely]] {
        hint = next;
        return;
      }
    }

    // Fallback and write the hint for the next iteration.
    hint = numInsertionsUpTo(value, insertionPositions);
  }();

  return applyOffset(value, hint - numInsertionsBefore(value));
}
}  // namespace

// _____________________________________________________________________________
NumInsertionsIntoPreviousVocabularies::NumInsertionsIntoPreviousVocabularies(
    const InsertionPositions& insertionPositions) {
  for (size_t i = 0; i < numInsertions_.size(); ++i) {
    numInsertions_[i] = numInsertionsIntoPreviousVocabularies(
        VocabIndex::make(
            i << PolymorphicVocabulary::splitVocabularyMarkerShift),
        insertionPositions);
  }
}

// _____________________________________________________________________________
Id remapVocabId(Id original, const InsertionPositions& insertionPositions) {
  AD_EXPENSIVE_CHECK(
      original.getDatatype() == Datatype::VocabIndex,
      "Only ids resembling a vocab index can be remapped with this function.");
  auto value = original.getVocabIndex();
  return applyOffset(value, numInsertionsUpTo(value, insertionPositions) -
                                numInsertionsIntoPreviousVocabularies(
                                    value, insertionPositions));
}

// _____________________________________________________________________________
Id remapVocabId(Id original, const InsertionPositions& insertionPositions,
                size_t& hint) {
  return remapVocabIdWithHint(original, insertionPositions, hint,
                              [&insertionPositions](VocabIndex value) {
                                return numInsertionsIntoPreviousVocabularies(
                                    value, insertionPositions);
                              });
}

// _____________________________________________________________________________
Id remapVocabId(
    Id original, const InsertionPositions& insertionPositions, size_t& hint,
    const NumInsertionsIntoPreviousVocabularies& numInsertionsBefore) {
  return remapVocabIdWithHint(original, insertionPositions, hint,
                              numInsertionsBefore);
}

// _____________________________________________________________________________
std::optional<Id> tryRemapBlankNodeId(Id original,
                                      const BlankNodeBlocks& blankNodeBlocks,
                                      uint64_t minBlankNodeIndex) {
  AD_EXPENSIVE_CHECK(
      original.getDatatype() == Datatype::BlankNodeIndex,
      "Only ids resembling a blank node index can be remapped with this "
      "function.");
  auto rawId = original.getBlankNodeIndex().get();
  if (rawId < minBlankNodeIndex) {
    return original;
  }
  auto normalizedId = rawId - minBlankNodeIndex;
  auto blockIndex = normalizedId / ad_utility::BlankNodeManager::blockSize_;
  auto it = ql::ranges::lower_bound(blankNodeBlocks, blockIndex);
  if (it == blankNodeBlocks.end() || *it != blockIndex) {
    return std::nullopt;
  }
  auto relativeId = normalizedId % ad_utility::BlankNodeManager::blockSize_;
  auto blockOffset = ql::ranges::distance(blankNodeBlocks.begin(), it) *
                     ad_utility::BlankNodeManager::blockSize_;
  return Id::makeFromBlankNodeIndex(
      BlankNodeIndex::make(relativeId + blockOffset + minBlankNodeIndex));
}

// _____________________________________________________________________________
Id remapBlankNodeId(Id original, const BlankNodeBlocks& blankNodeBlocks,
                    uint64_t minBlankNodeIndex) {
  auto value =
      tryRemapBlankNodeId(original, blankNodeBlocks, minBlankNodeIndex);
  AD_CORRECTNESS_CHECK(value.has_value(),
                       "Could not find block index of blank node.");
  return value.value();
}

// _____________________________________________________________________________
ad_utility::InputRangeTypeErased<IdTableStatic<0>>
RemappingContext::readIndexAndRemap(
    const Permutation& permutation,
    const BlockMetadataRanges& blockMetadataRanges,
    ql::span<const ColumnIndex> additionalColumns) const {
  AD_CORRECTNESS_CHECK(ql::ranges::is_sorted(insertionPositions_));
  AD_CORRECTNESS_CHECK(ql::ranges::is_sorted(blankNodeBlocks_));
  Permutation::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      blockMetadataRanges};
  auto [reader, fullScan] = permutation.lazyScanWithUnlimitedReader(
      scanSpecAndBlocks, additionalColumns, cancellationHandle_,
      *locatedTriplesSharedState_, executor_);

  auto remapId = [this, lastId = Id::makeUndefined(),
                  mappedId = Id::makeUndefined(), vocabHint = size_t{0},
                  numInsertionsBefore = NumInsertionsIntoPreviousVocabularies{
                      insertionPositions_}](IdRef id) mutable {
    if (lastId.getBits() == id.getBits()) {
      id = mappedId;
      return;
    }
    lastId = id;
    using enum Datatype;
    auto datatype = id.getDatatype();
    if (datatype == VocabIndex) [[likely]] {
      id =
          remapVocabId(id, insertionPositions_, vocabHint, numInsertionsBefore);
    } else if (datatype == LocalVocabIndex) {
      id = localVocabMapping_.at(id.getBits());
    } else if (datatype == BlankNodeIndex) {
      id = remapBlankNodeId(id, blankNodeBlocks_, minBlankNodeIndex_);
    }
    mappedId = id;
  };

  return ad_utility::InputRangeTypeErased{
      ad_utility::CachingTransformInputRange{
          std::move(fullScan), [remapId = std::move(remapId),
                                reader = std::move(reader)](IdTable& idTable) {
            auto allCols = idTable.getColumns();
            // Extra columns beyond the graph column only contain integers (or
            // undefined for triples added via UPDATE) and thus don't need to be
            // remapped.
            constexpr size_t REGULAR_COLUMNS = 4;
            for (auto col : allCols | ::ranges::views::take(REGULAR_COLUMNS)) {
              ql::ranges::for_each(col, remapId);
            }
            AD_EXPENSIVE_CHECK(ql::ranges::all_of(
                allCols | ::ranges::views::drop(REGULAR_COLUMNS), [](auto col) {
                  return ql::ranges::all_of(col, [](Id id) {
                    return id.getDatatype() == Datatype::Int ||
                           id.isUndefined();
                  });
                }));
            return IdTableStatic<0>{std::move(idTable)};
          }}};
}

// _____________________________________________________________________________
size_t getNumColumns(const BlockMetadataRanges& blockMetadataRanges) {
  if (!blockMetadataRanges.empty()) {
    const auto& first = blockMetadataRanges.at(0);
    if (!first.empty()) {
      const auto& offsets = first[0].offsetsAndCompressedSize_;
      if (offsets.has_value()) {
        return offsets.value().size();
      }
    }
  }
  return 4;
}

// _____________________________________________________________________________
std::pair<size_t, std::vector<ColumnIndex>>
getNumberOfColumnsAndAdditionalColumns(
    const BlockMetadataRanges& blockMetadataRanges) {
  size_t numColumns = getNumColumns(blockMetadataRanges);
  std::vector<ColumnIndex> additionalColumns;
  additionalColumns.push_back(ADDITIONAL_COLUMN_GRAPH_ID);
  for (ColumnIndex col : {ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN,
                          ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN}) {
    if (additionalColumns.size() >= numColumns - 3) {
      break;
    }
    additionalColumns.push_back(col);
  }
  AD_CORRECTNESS_CHECK(additionalColumns.size() == numColumns - 3);
  return std::make_pair(numColumns, additionalColumns);
}

namespace {
// Run the synchronous `func` as a distinct task on the current executor. The
// initial `post` is essential and easy to overlook: `co_spawn` (used by the
// `&&` operator below) starts a child coroutine *inline* via `dispatch()` on
// the spawning thread. Because `func` is fully synchronous and never suspends,
// without this reschedule the first sibling task would run to completion before
// the second is even started, serializing work that is meant to run in
// parallel. Posting first yields the thread immediately, so the siblings are
// queued onto the pool and actually spread across its threads.
template <typename Func>
boost::asio::awaitable<std::invoke_result_t<Func>> asCoroutine(Func func) {
  namespace net = boost::asio;
  co_await net::post(co_await net::this_coro::executor, net::use_awaitable);
  co_return std::invoke(func);
}
}  // namespace

// _____________________________________________________________________________
std::pair<size_t, ad_utility::InputRangeTypeErased<IdTableStatic<0>>>
RemappingContext::readPermutationWithProgress(
    const Permutation& permutation,
    absl::FunctionRef<void(size_t)> progress) const {
  auto blockMetadataRanges = permutation.getAugmentedMetadataForPermutation(
      *locatedTriplesSharedState_);
  auto [numColumns, additionalColumns] =
      getNumberOfColumnsAndAdditionalColumns(blockMetadataRanges);
  return {numColumns,
          ad_utility::InputRangeTypeErased<IdTableStatic<0>>{
              ad_utility::CachingTransformInputRange{
                  readIndexAndRemap(permutation, blockMetadataRanges,
                                    additionalColumns),
                  [progress](IdTableStatic<0>& table) {
                    progress(table.numRows());
                    return std::move(table);
                  }}}};
}

// _____________________________________________________________________________
boost::asio::awaitable<void> createPermutationWriterTask(
    IndexImpl& newIndex, const Permutation& permutationA,
    const Permutation& permutationB, bool isInternal,
    const RemappingContext& context,
    absl::AnyInvocable<void(size_t) const> progress) {
  namespace net = boost::asio;
  using namespace net::experimental::awaitable_operators;
  // NOTE: The tasks refer to `progress`, which lives in the frame of this
  // coroutine, and are completed before this coroutine finishes.
  auto makeTaskForPermutation = [&](const Permutation& permutation) {
    return [&newIndex, &permutation, isInternal, &context, &progress]() {
      auto [numColumns, countingStream] =
          context.readPermutationWithProgress(permutation, progress);
      return newIndex.createPermutationWithoutMetadata(
          numColumns, std::move(countingStream), permutation, isInternal,
          context.executor_);
    };
  };
  // Workaround for a GCC 15/16 bug: the hidden object of a by-value
  // structured binding in a coroutine is not always destroyed at the end
  // of its scope, for example when it is initialized by a `co_await` or
  // lives across one (gcc.gnu.org bug 124584).
  auto results = co_await (asCoroutine(makeTaskForPermutation(permutationA)) &&
                           asCoroutine(makeTaskForPermutation(permutationB)));
  auto& [resultA, resultB] = results;
  auto& [_, metaA] = resultA;
  auto& [__, metaB] = resultB;
  metaA.exchangeMultiplicities(metaB);

  auto makeFinalizerTasks = [&newIndex, isInternal](
                                IndexMetaData& meta,
                                const Permutation& permutation) {
    return [&newIndex, &meta, &permutation, isInternal]() {
      return newIndex.finalizePermutation(meta, permutation, isInternal);
    };
  };
  co_await (asCoroutine(makeFinalizerTasks(metaA, permutationA)) &&
            asCoroutine(makeFinalizerTasks(metaB, permutationB)));
}

// _____________________________________________________________________________
boost::asio::awaitable<void> createSinglePermutationWriterTask(
    IndexImpl& newIndex, const Permutation& permutation,
    const RemappingContext& context,
    absl::AnyInvocable<void(size_t) const> progress) {
  auto task = [&newIndex, &permutation, &context,
               progress = std::move(progress)]() {
    auto [numColumns, countingStream] =
        context.readPermutationWithProgress(permutation, progress);
    newIndex.createPermutationWithoutTwin(numColumns, std::move(countingStream),
                                          permutation, context.executor_);
  };
  co_await asCoroutine(std::move(task));
}
}  // namespace qlever::indexRebuilder

// _____________________________________________________________________________
namespace qlever {
indexRebuilder::IndexRebuildMapping materializeToIndex(
    const IndexImpl& index, const std::string& newIndexName,
    const LocatedTriplesSharedState& locatedTriplesSharedState,
    const std::vector<LocalVocabIndex>& entries,
    const indexRebuilder::OwnedBlocks& ownedBlocks,
    const ad_utility::SharedCancellationHandle& cancellationHandle,
    qlever::Executor executor, const std::string& logFileName) {
  using namespace indexRebuilder;
  AD_CONTRACT_CHECK(!logFileName.empty(), "Log file name must not be empty");
  // TODO<hannahbast> Support this. The remap of the old IDs below adds an
  // offset to a vocabulary index, which is wrong for a WKT literal whose index
  // carries its grid cell in the upper bits (only the position part must be
  // shifted).
  AD_CONTRACT_CHECK(!index.getVocab().getGeoCellGrid().has_value(),
                    "Rebuilding an index whose vocabulary has a geo cell grid "
                    "is not supported yet");

  // All the work of the rebuild on the `executor` (the scans of the old
  // permutations and the writers of the new ones) shares a single limit, see
  // the runtime parameter `rebuild-index-max-num-threads`.
  //
  // Under contention, the rebuild gets the share of the `Background` class, see
  // the runtime parameter `background-thread-share-percent` and
  // `FairShareExecutor.h`.
  executor = ad_utility::makeFairShareClientExecutor(
      executor, ad_utility::FairShareClass::Background,
      getRuntimeParameterAsOptional<
          &RuntimeParameters::rebuildIndexMaxNumThreads_>());

  // The rebuilt index gets its own build date, namely the time when the
  // rebuild started (the statistics below are derived from the configuration
  // of the old index and hence contain the old date).
  auto dateOfIndexBuild = IndexImpl::formatIndexBuildTime(absl::Now());

  auto logFile = ad_utility::makeOfstream(logFileName);

  // Macro for rebuild-specific logging with the same syntax as AD_LOG_INFO
#define REBUILD_LOG_INFO \
  logFile << ad_utility::Log::getTimeStamp() << " - INFO: "

  REBUILD_LOG_INFO << "Rebuilding index from current data (including updates)"
                   << std::endl;

  // Pass `numSteps` newly processed steps on to `progressBar` and write a
  // progress line to the rebuild's log file whenever one is due.
  // NOTE: `REBUILD_LOG_INFO` writes to the captured `logFile`.
  auto progressCallbackFor =
      [&logFile](ad_utility::ConcurrentProgressBar& progressBar) {
        return [&logFile, &progressBar](size_t numSteps) {
          progressBar.add(numSteps);
          if (auto update = progressBar.update()) {
            REBUILD_LOG_INFO << update->getProgressString() << std::flush;
          }
        };
      };

  // Choose the batch size of each phase's progress bar such that about 50
  // progress lines are written per phase (but no more often than the default
  // batch size).
  auto batchSizeFor = [](size_t total) {
    return std::max(DEFAULT_PROGRESS_BAR_BATCH_SIZE, total / 50);
  };

  // Phase 1: write the new vocabulary.
  REBUILD_LOG_INFO << "Writing new vocabulary (merging existing and new "
                      "words) ..."
                   << std::endl;
  auto blankNodeBlocks = flattenBlankNodeBlocks(ownedBlocks);
  size_t vocabTotal = index.getVocab().size() + entries.size();
  ad_utility::ConcurrentProgressBar vocabProgress{"Words written: ", vocabTotal,
                                                  batchSizeFor(vocabTotal)};
  auto [insertionPositions, localVocabMapping] =
      materializeLocalVocab(entries, index.getVocab(), newIndexName,
                            progressCallbackFor(vocabProgress));
  REBUILD_LOG_INFO << vocabProgress.getFinalProgressString() << std::flush;

  // Phase 2: recompute statistics.
  //
  // NOTE: The totals for the progress bar are taken from the statistics
  // of the old index; they are exact up to the delta triples, which is good
  // enough for a progress bar.
  // The number of normal (non-internal) permutations; there are always two
  // internal permutations (PSO and POS) in addition.
  const auto loadedPermutations = index.loadedPermutations();
  size_t numNormalPermutations = loadedPermutations.size();
  // The statistics scan one normal permutation per distinct first column of the
  // loaded permutations, plus the internal PSO permutation.
  size_t numStatsScans = index.numDistinctFirstColumnsOfLoadedPermutations();
  REBUILD_LOG_INFO << "Recomputing statistics (from " << numStatsScans + 1
                   << " permutations, " << numStatsScans
                   << " normal and 1 internal) ..." << std::endl;
  auto numTriplesOld = index.numTriples();
  size_t statsTotal =
      numStatsScans * numTriplesOld.normal + numTriplesOld.internal;
  ad_utility::ConcurrentProgressBar statsProgress{
      "Triples counted: ", statsTotal, batchSizeFor(statsTotal)};
  auto newStats = index.recomputeStatistics(locatedTriplesSharedState, executor,
                                            progressCallbackFor(statsProgress));
  REBUILD_LOG_INFO << statsProgress.getFinalProgressString() << std::flush;
  newStats[DATE_OF_INDEX_BUILD_KEY] = dateOfIndexBuild;
  // The new index has exactly the permutations that are loaded (which may be
  // fewer than the old index has, see `IndexImpl::permutationsToBuildOrLoad`).
  IndexImpl::writePermutationsToJson(newStats,
                                     ::ranges::to_vector(loadedPermutations));

  // Set newer lower bound for dynamic blank node indices.
  auto minBlankNodeIndex = index.getBlankNodeManager()->minIndex_;
  newStats["num-blank-nodes-total"] =
      minBlankNodeIndex +
      blankNodeBlocks.size() * ad_utility::BlankNodeManager::blockSize_;

  // Pass a 0-byte allocator as a sanity check: nothing below allocates
  // through `newIndex`'s allocator, and if a future change ever does, this
  // will throw immediately rather than silently using whatever allocator
  // the source index happens to have.
  IndexImpl newIndex{ad_utility::makeAllocatorWithLimit<Id>(0_B)};
  newIndex.loadConfigFromOldIndex(newIndexName, index, newStats);

  // Phase 3: write the new index (permutations and patterns).
  REBUILD_LOG_INFO << "Writing new index (" << numNormalPermutations + 2
                   << " permutations, " << numNormalPermutations
                   << " normal and 2 internal) ..." << std::endl;
  // Each triple is written once per permutation.
  size_t permutationsTotal =
      numNormalPermutations * numTriplesOld.normal + 2 * numTriplesOld.internal;
  ad_utility::ConcurrentProgressBar permutationsProgress{
      "Triples written: ", permutationsTotal, batchSizeFor(permutationsTotal)};
  auto permutationsProgressCallback = progressCallbackFor(permutationsProgress);

  auto patternThreads = static_cast<size_t>(index.usePatterns());
  // The loaded permutations are written as pairs of twins (PSO+POS, SPO+SOP,
  // OPS+OSP, and the internal PSO+POS), each pair using two threads (one per
  // permutation). A permutation whose twin is not loaded is written on its own
  // (see `createSinglePermutationWriterTask`), using one thread. So there is
  // one thread per written permutation.
  //
  // TODO<joka921> Currently, `createSinglePermutationWriterTask` also writes
  // the twin of the permutation to a temporary file (to obtain the
  // multiplicities of the last column), so it does the work of two
  // permutations on its one thread. Remove this note once the follow-up writes
  // a single permutation without its twin.
  size_t numPermutationThreads = numNormalPermutations + 2;
  // Limit how many pairs run in parallel (see the runtime parameter
  // `rebuild-max-concurrent-permutation-pairs`; 0 means "no limit"). Sizing
  // the thread pool accordingly is all that is needed: with two threads per
  // pair, a smaller pool simply lets fewer pairs make progress at a time.
  // This is the knob for trading rebuild duration against interference with
  // concurrent queries and updates.
  size_t maxConcurrentPairs = getRuntimeParameter<
      &RuntimeParameters::rebuildMaxConcurrentPermutationPairs_>();
  if (maxConcurrentPairs != 0) {
    numPermutationThreads =
        std::min(numPermutationThreads, 2 * maxConcurrentPairs);
  }
  namespace net = boost::asio;

  // Bundle the state that the writer tasks of all permutations share.
  //
  // NOTE:
  // Like the `exceptionCollector` below, the `remappingContext` must be
  // declared before `threadPool`, because the workers refer to it.
  RemappingContext remappingContext{locatedTriplesSharedState,
                                    localVocabMapping,
                                    insertionPositions,
                                    blankNodeBlocks,
                                    minBlankNodeIndex,
                                    cancellationHandle,
                                    executor};

  // Collect the first exception thrown by any worker so it can be rethrown to
  // the caller after `threadPool.join()`. Without this, exceptions escaping a
  // `net::post` handler call `std::terminate` and exceptions from a detached
  // `co_spawn` are silently swallowed.
  //
  // NOTE: `exceptionCollector` must be declared before `threadPool`, since the
  // worker callables capture a pointer to it via `wrap()` / `std::ref`. If an
  // exception unwinds this scope while workers are still running, the
  // destructor of `threadPool` joins them, and they must still find a live
  // collector.
  ad_utility::ExceptionCollector exceptionCollector;
  net::thread_pool threadPool{patternThreads + numPermutationThreads};

  if (index.usePatterns()) {
    net::post(threadPool, exceptionCollector.wrap([&newIndex, &index,
                                                   &insertionPositions]() {
      newIndex.getPatterns() = index.getPatterns().cloneAndRemap(
          [&insertionPositions](const Id& oldId) {
            return remapVocabId(oldId, insertionPositions);
          });
      newIndex.writePatternsToFile();
    }));
  }

  // The pairs of twins of which both permutations are loaded, with the
  // information whether the attached internal permutations should be used.
  // These are written together, the `singlePermutations` (whose twin is not
  // loaded) one by one (see `createSinglePermutationWriterTask`).
  std::vector<std::pair<std::pair<Permutation::Enum, Permutation::Enum>, bool>>
      permutationPairs;
  std::vector<Permutation::Enum> singlePermutations;
  auto isLoaded = [&loadedPermutations](Permutation::Enum p) {
    return ad_utility::contains(loadedPermutations, p);
  };
  AD_CORRECTNESS_CHECK(Permutation::containsPsoAndPos(loadedPermutations));
  for (auto [a, b] : Permutation::TWIN_PAIRS) {
    if (isLoaded(a) && isLoaded(b)) {
      permutationPairs.push_back({{a, b}, false});
      // The PSO and POS permutations (which are always loaded) additionally
      // have internal permutations.
      if (ad_utility::contains(Permutation::INTERNAL, a)) {
        AD_CORRECTNESS_CHECK(ad_utility::contains(Permutation::INTERNAL, b));
        permutationPairs.push_back({{a, b}, true});
      }
    } else if (isLoaded(a)) {
      singlePermutations.push_back(a);
    } else if (isLoaded(b)) {
      singlePermutations.push_back(b);
    }
  }
  for (auto permutation : singlePermutations) {
    net::co_spawn(threadPool,
                  createSinglePermutationWriterTask(
                      newIndex, index.getPermutation(permutation),
                      remappingContext, permutationsProgressCallback),
                  std::ref(exceptionCollector));
  }

  for (const auto& [permutationEnums, isInternal] : permutationPairs) {
    auto [a, b] = permutationEnums;
    auto getPermutation =
        [&index, isInternal](Permutation::Enum permEnum) -> const Permutation& {
      const auto& perm = index.getPermutation(permEnum);
      return isInternal ? perm.internalPermutation() : perm;
    };

    net::co_spawn(threadPool,
                  createPermutationWriterTask(newIndex, getPermutation(a),
                                              getPermutation(b), isInternal,
                                              remappingContext,
                                              permutationsProgressCallback),
                  std::ref(exceptionCollector));
  }

  threadPool.join();
  exceptionCollector.rethrowIfException();
  REBUILD_LOG_INFO << permutationsProgress.getFinalProgressString()
                   << std::flush;

  REBUILD_LOG_INFO << "Index rebuild completed" << std::endl;

#undef REBUILD_LOG_INFO
  return {std::move(insertionPositions), std::move(localVocabMapping),
          std::move(blankNodeBlocks), minBlankNodeIndex};
}

}  // namespace qlever

#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
