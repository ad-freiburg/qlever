// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/PermutationsBuilder.h"

#include <absl/strings/str_cat.h>

#include <atomic>
#include <utility>

#include "index/PatternJoinHelpers.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "util/Algorithm.h"
#include "util/Exception.h"
#include "util/Iterators.h"
#include "util/Log.h"
#include "util/ThreadSafeQueue.h"
#include "util/Views.h"
#include "util/jthread.h"
#include "util/views/UniqueBlockView.h"

namespace {
// Lift a callback that works on single elements to a callback that works on
// blocks.
template <typename Callback>
auto liftCallback(Callback callback) {
  return [callback = std::move(callback)](const auto& block) mutable {
    ql::ranges::for_each(block, callback);
  };
}

// Raise the `maximum` atomically to the `value` if it is smaller.
inline void atomicMax(std::atomic<uint64_t>& maximum, uint64_t value) {
  uint64_t current = maximum.load();
  while (current < value && !maximum.compare_exchange_weak(current, value)) {
  }
}
}  // namespace

// _____________________________________________________________________________
PermutationsBuilder::PermutationsBuilder(Config config)
    : config_{std::move(config)}, writer_{config_.writer_} {
  // Only all six permutations or only PSO and POS can currently be built.
  AD_CONTRACT_CHECK(
      Permutation::isSameSet(config_.permutationsToBuild_,
                             Permutation::PERMUTATIONS_WITHOUT_GRAPH) ||
      Permutation::isSameSet(config_.permutationsToBuild_,
                             Permutation::PSO_AND_POS));
  // The patterns need all six permutations.
  AD_CONTRACT_CHECK(
      !config_.patterns_.has_value() ||
      Permutation::isSameSet(config_.permutationsToBuild_,
                             Permutation::PERMUTATIONS_WITHOUT_GRAPH));
}

// _____________________________________________________________________________
FirstPermutationSorterAndInternalTriplesAsPso
PermutationsBuilder::makeInputSorters(
    ad_utility::MemorySize memoryPerSorter) const {
  auto firstPair = permutationPairsToBuild().front();
  return {
      makeSorterForPair(firstPair, NumColumnsIndexBuilding, memoryPerSorter),
      std::make_unique<InternalTriplesSorter>(sorterFilename("internalTriples"),
                                              memoryPerSorter,
                                              config_.allocator_)};
}

// _____________________________________________________________________________
PermutationsBuilder::Statistics PermutationsBuilder::build(
    FirstPermutationSorterAndInternalTriplesAsPso sorters) {
  auto& firstSorter = sorters.firstPermutationSorter_;
  auto& internalTriplesSorter = *sorters.internalTriplesPso_;
  if (config_.patterns_.has_value()) {
    // The `createSPOAndSOP` returns the sorters of the pattern creation, from
    // which `buildOspWithPatterns` writes the OSP and OPS permutations. That
    // function returns the sorter for the PSO and POS permutations, already
    // enriched with the patterns of the subjects and objects.
    //
    // NOTE: The pattern creation needs the triples in order, so the first
    // pair of permutations is written from the sequential (deduplicated)
    // output of the sorter, and the second pair from the output of the join
    // with the patterns (see `buildOspWithPatterns`). Only the last pair is
    // written directly from the chunks of the merge of its sorter.
    BlocksOfTriples firstSorterWithUnique =
        ad_utility::uniqueBlockView(firstSorter->getSortedBlocks());
    auto patternOutput = createSPOAndSOP(SequentialInput{
        std::move(firstSorterWithUnique), NumColumnsIndexBuilding});
    firstSorter->clear();
    auto thirdSorter = buildOspWithPatterns(std::move(patternOutput.value()),
                                            internalTriplesSorter);
    // The internal permutations have to be created AFTER all triples have been
    // added to the `internalTriplesSorter`, in particular, after the patterns
    // have been created.
    createInternalPSOandPOS(internalTriplesSorter);
    createPSOAndPOS(ChunkwiseInput{*thirdSorter, RemoveDuplicates::False},
                    false);
  } else {
    createInternalPSOandPOS(internalTriplesSorter);
    createPermutationPairs(std::move(firstSorter));
  }
  return statistics_;
}

// _____________________________________________________________________________
std::vector<Permutation::Enum> PermutationsBuilder::permutationPairsToBuild()
    const {
  const auto& permutations = config_.permutationsToBuild_;
  auto isBuilt = [&permutations](Permutation::Enum permutation) {
    return ad_utility::contains(permutations, permutation);
  };
  auto result = ::ranges::to_vector(
      PERMUTATION_PAIRS | ql::views::filter([&isBuilt](auto pair) {
        return isBuilt(pair) || isBuilt(Permutation::twin(pair));
      }));
  AD_CORRECTNESS_CHECK(!result.empty() && result.back() == Permutation::PSO);
  return result;
}

// _____________________________________________________________________________
std::string PermutationsBuilder::sorterFilename(std::string_view name) const {
  return absl::StrCat(config_.writer_.onDiskBase_, ".", name, "-sorter.dat");
}

// _____________________________________________________________________________
std::unique_ptr<PermutationSorter> PermutationsBuilder::makeSorterForPair(
    Permutation::Enum pair, size_t numColumns,
    std::optional<ad_utility::MemorySize> memory) const {
  return makePermutationSorter(
      pair, numColumns, sorterFilename(Permutation::toString(pair)),
      memory.value_or(config_.writer_.maxMemPerSorter_), config_.allocator_);
}

// _____________________________________________________________________________
std::optional<PatternCreator::TripleSorter>
PermutationsBuilder::createSPOAndSOP(SortedTriples sortedTriples,
                                     PermutationSorter* nextSorter) {
  if (!config_.patterns_.has_value()) {
    AD_CORRECTNESS_CHECK(nextSorter != nullptr);
    statistics_.numSubjects_ = writer_.writePermutationPair(
        std::move(sortedTriples), Permutation::SPO, false, nextSorter);
    return std::nullopt;
  }
  // The pattern creation needs the triples in order.
  AD_CORRECTNESS_CHECK(
      !std::holds_alternative<ChunkwiseInput>(sortedTriples),
      "The patterns can't be built while the SPO and SOP permutations are "
      "written chunkwise");
  // We will return the next sorter.
  AD_CORRECTNESS_CHECK(nextSorter == nullptr);
  // For now (especially for testing) We build the new pattern format as well
  // as the old one to see that they match.
  const auto& patterns = config_.patterns_.value();
  PatternCreator patternCreator{patterns.filename_,
                                patterns.hasPatternPredicate_,
                                config_.writer_.maxMemPerSorter_};
  auto pushTriplesToPatterns =
      [&patternCreator](const IdTableStatic<0>& block) {
        static_assert(NumColumnsIndexBuilding == 4,
                      "this place probably has to be changed when additional "
                      "payload columns are added");
        for (const auto& triple : block) {
          auto tripleArr =
              std::array<Id, 4>{triple[0], triple[1], triple[2], triple[3]};
          patternCreator.processTriple(tripleArr);
        }
      };
  statistics_.numSubjects_ =
      writer_.writePermutationPair(std::move(sortedTriples), Permutation::SPO,
                                   false, nullptr, {pushTriplesToPatterns});
  patternCreator.finish();
  return std::move(patternCreator).getTripleSorter();
}

// _____________________________________________________________________________
void PermutationsBuilder::createOSPAndOPS(SortedTriples sortedTriples,
                                          PermutationSorter* nextSorter) {
  statistics_.numObjects_ = writer_.writePermutationPair(
      std::move(sortedTriples), Permutation::OSP, false, nextSorter);
}

// _____________________________________________________________________________
void PermutationsBuilder::createPSOAndPOS(SortedTriples sortedTriples,
                                          bool internal,
                                          PermutationSorter* nextSorter) {
  // NOTE: For a `ChunkwiseInput` the callbacks are invoked concurrently, hence
  // the atomics (which are only accessed once per block).
  std::atomic<size_t> numTriples = 0;
  auto countTriples = [&numTriples](const IdTableStatic<0>& block) {
    numTriples.fetch_add(block.numRows());
  };
  std::atomic<uint64_t> nextAvailableIndex = 1;
  auto newGraphPrefixIdx = config_.newGraphPrefixIndex_;
  auto determineNextAvailableInternalGraph =
      [&nextAvailableIndex, newGraphPrefixIdx](const auto& triple) mutable {
        const auto& graph = triple[3];
        if (graph.getDatatype() != Datatype::EncodedVal) {
          return;
        }
        // NOTE: The payload may only be decoded after the prefix has been
        // checked, because the payload of a general pattern is not a single
        // decimal number (see `EncodedIriManager`).
        auto [prefix, payload] =
            EncodedIriManager::splitIntoPrefixIdxAndPayload(graph);
        if (prefix != newGraphPrefixIdx) {
          return;
        }
        atomicMax(nextAvailableIndex,
                  EncodedIriManager::decodeDecimalFrom64Bit(payload) + 1);
      };
  size_t numPredicates = writer_.writePermutationPair(
      std::move(sortedTriples), Permutation::PSO, internal, nextSorter,
      {countTriples, liftCallback(determineNextAvailableInternalGraph)});
  if (internal) {
    statistics_.numPredicatesInternal_ = numPredicates;
    statistics_.numTriplesInternal_ = numTriples.load();
  } else {
    statistics_.numPredicates_ = numPredicates;
    statistics_.numTriples_ = numTriples.load();
    statistics_.nextAvailableGraphIndex_ = nextAvailableIndex.load();
  }
}

// _____________________________________________________________________________
void PermutationsBuilder::createPermutationPairStartingWith(
    Permutation::Enum pair, SortedTriples sortedTriples,
    PermutationSorter* nextSorter) {
  switch (pair) {
    case Permutation::SPO:
      createSPOAndSOP(std::move(sortedTriples), nextSorter);
      return;
    case Permutation::OSP:
      createOSPAndOPS(std::move(sortedTriples), nextSorter);
      return;
    case Permutation::PSO:
      createPSOAndPOS(std::move(sortedTriples), false, nextSorter);
      return;
    default:      // LCOV_EXCL_LINE
      AD_FAIL();  // LCOV_EXCL_LINE
  }
}

// _____________________________________________________________________________
void PermutationsBuilder::createPermutationPairs(
    std::unique_ptr<PermutationSorter> firstSorter) {
  auto pairs = permutationPairsToBuild();
  auto sorter = std::move(firstSorter);
  auto removeDuplicates = RemoveDuplicates::True;
  for (size_t i = 0; i < pairs.size(); ++i) {
    // The last pair doesn't need a sorter for a next pair.
    bool isLastPair = i + 1 == pairs.size();
    auto nextSorter = isLastPair ? nullptr : makeSorterForPair(pairs.at(i + 1));
    createPermutationPairStartingWith(pairs.at(i),
                                      ChunkwiseInput{*sorter, removeDuplicates},
                                      nextSorter.get());
    sorter->clear();
    sorter = std::move(nextSorter);
    removeDuplicates = RemoveDuplicates::False;
  }
}

// _____________________________________________________________________________
void PermutationsBuilder::createInternalPSOandPOS(
    InternalTriplesSorter& internalTriplesSorter) {
  BlocksOfTriples internalTriplesUnique =
      ad_utility::uniqueBlockView(internalTriplesSorter.getSortedBlocks<0>());
  createPSOAndPOS(SequentialInput{std::move(internalTriplesUnique),
                                  NumColumnsIndexBuilding},
                  true);
}

// _____________________________________________________________________________
std::unique_ptr<PermutationSorter> PermutationsBuilder::buildOspWithPatterns(
    PatternCreator::TripleSorter sortersFromPatternCreator,
    InternalTriplesSorter& internalTripleSorter) {
  using namespace qlever::patternJoin;
  auto&& [hasPatternPredicateSortedByPSO, secondSorter] =
      sortersFromPatternCreator;
  // We need the patterns twice: once for the additional column, and once for
  // the additional permutation.
  hasPatternPredicateSortedByPSO->moveResultOnMerge() = false;

  // Lambda that creates and returns a generator that reads the `has-pattern`
  // relation. Only reads columns 0 and 2 (subject and object pattern), since
  // column 1 is always the `has-pattern` predicate. The relation is sorted by
  // PSO, so the result is sorted by subject and then object.
  //
  // NOTE: We will iterate over the `hasPatternPredicateSortedByPSO` twice. It
  // is important that the respective generators are not active at the same
  // time, otherwise the assertion `!mergeIsActive_.load()` in
  // `CompressedExternalIdTableSorter::getSortedBlocks` will fail. We therefore
  // scope the lifetime of this generator inside the `joinWithPatternThread`.
  // That is, when we are done with the join (which we now explicitly wait
  // for before starting the second generator, see below), the generator is
  // destroyed.
  auto getLazyPatternScan = [&sorter = hasPatternPredicateSortedByPSO]() {
    return lazyScanWithPermutedColumns(sorter,
                                       std::array<ColumnIndex, 2>{0, 2});
  };

  // Create a producer-consumer queue with space for up to four `IdTable`s.
  ad_utility::data_structures::ThreadSafeQueue<IdTable> queue{4};

  // The permutation (2, 1, 0, 3) switches the third column (the object) with
  // the first column (where the join column is expected by the algorithms).
  // This permutation is reverted as part of the `fixBlockAfterPatternJoin`
  // function.
  auto ospAsBlocksTransformed = lazyScanWithPermutedColumns(
      secondSorter,
      makePermutationFirstThirdSwitched<NumColumnsIndexBuilding + 1>());

  // Run the actual join between the OSP permutation and the `has-pattern`
  // predicate on a background thread. The result will be pushed to the `queue`
  // so that we can consume it asynchronously.
  ad_utility::JThread joinWithPatternThread{
      [&queue, &ospAsBlocksTransformed,
       lazyPatternScan = getLazyPatternScan()]() mutable {
        // Setup the callback for the join that will buffer the results and push
        // them to the queue.
        IdTable outputBufferTable{NumColumnsIndexBuilding + 2,
                                  ad_utility::makeUnlimitedAllocator<Id>()};
        // Push the buffered results (if any) to the queue.
        auto flushBuffer = [&queue, &outputBufferTable]() {
          if (!outputBufferTable.empty()) {
            queue.push(std::move(outputBufferTable));
            outputBufferTable.clear();
          }
        };
        auto pushToQueue = [&queue, &outputBufferTable, &flushBuffer,
                            bufferSize =
                                BUFFER_SIZE_JOIN_PATTERNS_WITH_OSP().load()](
                               IdTable& table, LocalVocab&) {
          if (table.numRows() >= bufferSize) {
            flushBuffer();
            queue.push(std::move(table));
          } else {
            outputBufferTable.insertAtEnd(table);
            if (outputBufferTable.size() >= bufferSize) {
              flushBuffer();
            }
          }
          table.clear();
        };

        lazyOptionalJoinOnFirstColumn(ospAsBlocksTransformed, lazyPatternScan,
                                      pushToQueue);

        // We still might have some buffered results left, push them to the
        // queue and then finish the queue.
        flushBuffer();
        queue.finish();
      }};

  // Set up a generator that yields blocks with the following columns:
  // S P O PatternOfS PatternOfO, sorted by OPS.
  // If an exception occurs in the block that is consuming the blocks yielded
  // from this generator, we have to explicitly finish the `queue`, otherwise
  // there will be a deadlock because the threads involved in the queue can
  // never join.
  auto get{[&queue]() -> std::optional<IdTableStatic<0>> {
    if (auto block = queue.pop()) {
      return fixBlockAfterPatternJoin(std::move(block));
    }
    return std::nullopt;
  }};
  using namespace ad_utility;
  auto blockGenerator = InputRangeTypeErased{
      CallbackOnEndView{InputRangeFromGetCallable{std::move(get)},
                        [&queue]() noexcept { queue.finish(); }}};
  // Actually create the permutations.
  auto thirdSorter =
      makeSorterForPair(Permutation::PSO, NumColumnsIndexBuilding + 2);
  createOSPAndOPS(
      SequentialInput{std::move(blockGenerator), NumColumnsIndexBuilding + 2},
      thirdSorter.get());
  joinWithPatternThread.join();
  secondSorter->clear();
  // Add the `ql:has-pattern` predicate to the sorter such that it will become
  // part of the PSO and POS permutation.
  AD_LOG_INFO << "Adding " << hasPatternPredicateSortedByPSO->size()
              << " triples to the POS and PSO permutation for "
                 "the internal `ql:has-pattern` ..."
              << std::endl;
  static_assert(NumColumnsIndexBuilding == 4,
                "When adding additional payload columns, the following code "
                "has to be changed");
  Id internalGraph = config_.patterns_.value().internalGraph_;
  // Note: We are getting the patterns sorted by PSO and then sorting them again
  // by PSO.
  // TODO<joka921> Simply get the output unsorted (should be cheaper).
  for (const auto& row : hasPatternPredicateSortedByPSO->sortedView()) {
    internalTripleSorter.push(
        std::array<Id, 4>{row[0], row[1], row[2], internalGraph});
  }
  hasPatternPredicateSortedByPSO->clear();
  return thirdSorter;
}
