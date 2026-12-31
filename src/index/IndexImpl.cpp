// Copyright 2014 - 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de> [2014-2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include "index/IndexImpl.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <sys/stat.h>

#include <array>
#include <atomic>
#include <cstdio>
#include <functional>
#include <future>
#include <numeric>
#include <optional>
#include <type_traits>
#include <utility>

#include "CompilationInfo.h"
#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "backports/filesystem.h"
#include "engine/AddCombinedRowToTable.h"
#include "global/FileSuffixConstants.h"
#include "global/RuntimeParameters.h"
#include "index/Index.h"
#include "index/IndexFormatConverter.h"
#include "index/IndexFormatVersion.h"
#include "index/PartialVocabularyBuilder.h"
#include "index/TripleComponentConversions.h"
#include "index/VocabularyMerger.h"
#include "index/chunkwisePermutationWriter/ChunkwisePermutationWriter.h"
#include "parser/AsyncRdfParserBase.h"
#include "parser/AsyncSerialParserAdapter.h"
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "parser/RdfAsyncMultifileParser.h"
#endif
#include "parser/WordsAndDocsFileParser.h"
#include "util/CancellationHandle.h"
#include "util/FilesystemHelpers.h"
#include "util/GlobalExecutor.h"
#include "util/HashMap.h"
#include "util/InputRangeUtils.h"
#include "util/Iterators.h"
#include "util/ParallelExecutor.h"
#include "util/ProgressBar.h"
#include "util/Synchronized.h"
#include "util/ThreadSafeQueue.h"
#include "util/Timer.h"
#include "util/TypeTraits.h"
#include "util/UnicodeSupport.h"
#include "util/Views.h"
#include "util/blockSort/BoostSortHeaders.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"
#include "util/json.h"
#include "util/views/UniqueBlockView.h"

using std::array;
using namespace ad_utility::memory_literals;

// During the index building we typically have two permutations present at the
// same time, as we directly push the triples from the first sorting to the
// second sorting. We therefore have to adjust the amount of memory per external
// sorter.
static constexpr size_t NUM_EXTERNAL_SORTERS_AT_SAME_TIME = 2u;

// The name of this JSON property no longer holds up as soon as blank nodes are
// added or removed via updates. For backwards compatibility we keep the name.
constexpr std::string_view BLANK_NODE_ALLOCATION_START =
    "num-blank-nodes-total";

// _____________________________________________________________________________
IndexImpl::IndexImpl(ad_utility::AllocatorWithLimit<Id> allocator)
    : allocator_{std::move(allocator)} {
  deltaTriples_.emplace(*this);
}

// _____________________________________________________________________________
IndexBuilderDataAsFirstPermutationSorter IndexImpl::createIdTriplesAndVocab(
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
    size_t numThreads) {
  auto indexBuilderData =
      passFileForVocabulary(std::move(files), numTriplesPerBatch_, numThreads);

  auto isQleverInternalTriple = [&indexBuilderData](const auto& triple) {
    auto internal = [&indexBuilderData](Id id) {
      return indexBuilderData.vocabularyMetaData_.isQleverInternalId(id);
    };
    return internal(triple[0]) || internal(triple[1]) || internal(triple[2]);
  };

  auto firstSorter = convertPartialToGlobalIds(
      indexBuilderData.parsedTriples_, indexBuilderData.vocabularyMetaData_,
      isQleverInternalTriple, numThreads);

  return {std::move(indexBuilderData.vocabularyMetaData_),
          std::move(firstSorter)};
}

// _____________________________________________________________________________
std::unique_ptr<AsyncRdfParserBase> IndexImpl::makeRdfParser(
    const ql::any_io_executor& executor,
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files)
    const {
  AD_CONTRACT_CHECK(
      parserBufferSize().getBytes() > 0,
      "The buffer size of the RDF parser must be greater than zero");
  AD_CONTRACT_CHECK(
      memoryLimitIndexBuilding().getBytes() > 0,
      " memory limit for index building must be greater than zero");
  // NOTE: The settings have to be passed to the constructor, because the
  // parsers start parsing immediately when they are constructed.
  RdfParserSettings parserSettings{turtleParserIntegerOverflowBehavior_,
                                   turtleParserSkipIllegalLiterals_,
                                   onlyAsciiTurtlePrefixes_};
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // The reduced feature set has no coroutines (and only Boost 1.71), so the
  // asynchronous multifile parser is not available. Fall back to the
  // synchronous `RdfMultifileParser` behind an `AsyncSerialParserAdapter`. That
  // parser has no parallel parser for a single file and therefore ignores
  // `parseInParallel_` (with a warning, see the comment on that class). The
  // files are still produced lazily.
  // NOTE: The adapter creates the parser lazily on the first `asyncGetBatch()`
  // call, see the constructor of `AsyncSerialParserAdapter`.
  return std::make_unique<AsyncSerialParserAdapter>(
      executor,
      [files = std::move(files), encodedIriManager = &encodedIriManager(),
       bufferSize = parserBufferSize(),
       parserSettings]() mutable -> std::unique_ptr<RdfParserBase> {
        return std::make_unique<RdfMultifileParser>(
            std::move(files), encodedIriManager, bufferSize, parserSettings);
      });
#else
  return std::make_unique<RdfAsyncMultifileParser>(
      executor, std::move(files), &encodedIriManager(), parserBufferSize(),
      parserSettings);
#endif
}

// Several helper functions for joining the OSP permutation with the patterns.
namespace {
// Return an input range of the blocks that are returned by the external sorter
// to which `sorterPtr` points. Only the subset/permutation specified by the
// `columnIndices` will be returned for each block.
template <typename T1, typename T2>
static auto lazyScanWithPermutedColumns(T1& sorterPtr, T2 columnIndices) {
  auto setSubset = [columnIndices](auto& idTable) {
    idTable.setColumnSubset(columnIndices);
    return std::move(idTable);
  };

  return ad_utility::CachingTransformInputRange{
      sorterPtr->template getSortedBlocks<0>(), setSubset};
}

// Perform a lazy optional block join on the first column of `leftInput` and
// `rightInput`. The `resultCallback` will be called for each block of resulting
// rows. Assumes that `leftInput` and `rightInput` have 6 columns in total, so
// the result will have 5 columns.
template <typename T1, typename T2, typename F>
static auto lazyOptionalJoinOnFirstColumn(T1& leftInput, T2& rightInput,
                                          F resultCallback) {
  auto projection = [](const auto& row) -> Id { return row[0]; };
  auto projectionForComparator = [](const auto& rowOrId) -> ConstIdRef {
    using T = std::decay_t<decltype(rowOrId)>;
    if constexpr (ad_utility::SimilarTo<T, Id>) {
      return rowOrId;
    } else {
      return rowOrId[0];
    }
  };
  auto comparator = [&projectionForComparator](const auto& l, const auto& r) {
    return projectionForComparator(l).compareWithoutLocalVocab(
               projectionForComparator(r)) < 0;
  };

  // There are 6 columns in the result (4 from the triple + graph ID, as well as
  // subject patterns of the subject and object).
  IdTable outputTable{NumColumnsIndexBuilding + 2,
                      ad_utility::makeUnlimitedAllocator<Id>()};
  // The first argument is the number of join columns.
  auto rowAdder = ad_utility::AddCombinedRowToIdTable{
      1,
      std::move(outputTable),
      std::make_shared<ad_utility::CancellationHandle<>>(),
      true,
      BUFFER_SIZE_JOIN_PATTERNS_WITH_OSP(),
      resultCallback};

  ad_utility::zipperJoinForBlocksWithoutUndef(leftInput, rightInput, comparator,
                                              rowAdder, projection, projection,
                                              ad_utility::OptionalJoinTag{});
  rowAdder.flush();
}

// Return the array {2, 1, 0, 3, 4, 5, ..., numColumns - 1};
template <size_t numColumns>
constexpr auto makePermutationFirstThirdSwitched = []() {
  static_assert(numColumns >= 3);
  std::array<ColumnIndex, numColumns> permutation{};
  std::iota(permutation.begin(), permutation.end(), ColumnIndex{0});
  std::swap(permutation[0], permutation[2]);
  return permutation;
};
// In the pattern column replace UNDEF (which is created by the optional join)
// by the special `NoPattern` ID and undo the permutation of the columns that
// was only needed for the join algorithm.
template <typename T>
static auto fixBlockAfterPatternJoin(T block) {
  // The permutation must be the inverse of the original permutation, which just
  // switches the third column (the object) into the first column (where the
  // join column is expected by the algorithms).
  static QL_CONSTEXPR auto permutation =
      makePermutationFirstThirdSwitched<NumColumnsIndexBuilding + 2>();
  block.value().setColumnSubset(permutation);
  ql::ranges::for_each(
      block.value().getColumn(ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN),
      [](IdRef id) {
        if (id.isUndefined()) {
          id = Id::makeFromInt(Pattern::NoPattern);
        }
      });
  return std::move(block.value()).template toStatic<0>();
}
}  // namespace

// ____________________________________________________________________________
template <typename InternalTripleSorter>
std::unique_ptr<ExternalSorter<SortByPSO, NumColumnsIndexBuilding + 2>>
IndexImpl::buildOspWithPatterns(
    PatternCreator::TripleSorter sortersFromPatternCreator,
    InternalTripleSorter& internalTripleSorter) {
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
  auto getLazyPatternScan = [&]() {
    return lazyScanWithPermutedColumns(hasPatternPredicateSortedByPSO,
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
        auto pushToQueue = [&, bufferSize =
                                   BUFFER_SIZE_JOIN_PATTERNS_WITH_OSP().load()](
                               IdTable& table, LocalVocab&) {
          if (table.numRows() >= bufferSize) {
            if (!outputBufferTable.empty()) {
              queue.push(std::move(outputBufferTable));
              outputBufferTable.clear();
            }
            queue.push(std::move(table));
          } else {
            outputBufferTable.insertAtEnd(table);
            if (outputBufferTable.size() >= bufferSize) {
              queue.push(std::move(outputBufferTable));
              outputBufferTable.clear();
            }
          }
          table.clear();
        };

        lazyOptionalJoinOnFirstColumn(ospAsBlocksTransformed, lazyPatternScan,
                                      pushToQueue);

        // We still might have some buffered results left, push them to the
        // queue and then finish the queue.
        if (!outputBufferTable.empty()) {
          queue.push(std::move(outputBufferTable));
          outputBufferTable.clear();
        }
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
      makeSorterPtr<ThirdPermutation, NumColumnsIndexBuilding + 2>("third");
  createSecondPermutationPair(NumColumnsIndexBuilding + 2,
                              std::move(blockGenerator), *thirdSorter);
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
  Id internalGraph = idOfInternalGraphDuringIndexBuilding_.value();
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

// _____________________________________________________________________________
template <typename InternalTriplePsoSorter>
std::pair<size_t, size_t> IndexImpl::createInternalPSOandPOS(
    InternalTriplePsoSorter&& internalTriplesPsoSorter) {
  auto onDiskBaseBackup = onDiskBase_;
  auto configurationJsonBackup = configurationJson_;
  onDiskBase_.append(QLEVER_INTERNAL_INDEX_INFIX);

  BlocksOfTriples internalTriplesUnique = ad_utility::uniqueBlockView(
      internalTriplesPsoSorter.template getSortedBlocks<0>());
  createPSOAndPOSImpl(NumColumnsIndexBuilding, std::move(internalTriplesUnique),
                      false);
  onDiskBase_ = std::move(onDiskBaseBackup);
  // The "normal" triples from the "internal" index builder are actually
  // internal.
  size_t numTriplesInternal =
      static_cast<NumNormalAndInternal>(configurationJson_["num-triples"])
          .normal;
  size_t numPredicatesInternal =
      static_cast<NumNormalAndInternal>(configurationJson_["num-predicates"])
          .normal;
  configurationJson_ = std::move(configurationJsonBackup);
  return {numTriplesInternal, numPredicatesInternal};
}

// _____________________________________________________________________________
void IndexImpl::updateInputFileSpecificationsAndLog(
    std::vector<Index::InputFileSpecification>& spec,
    std::optional<bool> parallelParsingSpecifiedViaJson) {
  std::string pleaseUseParallelParsingOption =
      "please use the command-line option --parallel-parsing or -p";
  // Parallel parsing specified in the settings JSON. This is deprecated for a
  // single input stream and forbidden for multiple input streams.
  if (parallelParsingSpecifiedViaJson.has_value()) {
    if (spec.size() == 1) {
      AD_LOG_WARN << "Parallel parsing set in the settings JSON "
                     "(`--settings-file`); this is deprecated, "
                  << pleaseUseParallelParsingOption << std::endl;
      spec.at(0).parseInParallel_ = parallelParsingSpecifiedViaJson.value();
    } else {
      throw std::runtime_error{
          absl::StrCat("Parallel parsing set in the settings JSON "
                       "(`--settings-file`); this is forbidden for multiple "
                       "input streams, ",
                       pleaseUseParallelParsingOption)};
    }
  }
  // For a single input stream, if parallel parsing is not specified explicitly
  // on the command line, we set if implicitly for backward compatibility.
  if (!parallelParsingSpecifiedViaJson.has_value() && spec.size() == 1 &&
      !spec.at(0).parseInParallelSetExplicitly_) {
    AD_LOG_WARN
        << "Implicitly using the parallel parser for a single input file "
           "for reasons of backward compatibility; this is deprecated, "
        << pleaseUseParallelParsingOption << std::endl;
    spec.at(0).parseInParallel_ = true;
  }
  // For a single input stream, show the name and whether we parse in parallel.
  // For multiple input streams, only show the number of streams.
  if (spec.size() == 1) {
    AD_LOG_INFO << "Processing triples from single input stream "
                << spec.at(0).filename() << " (parallel = "
                << (spec.at(0).parseInParallel_ ? "true" : "false") << ") ..."
                << std::endl;
  } else {
    AD_LOG_INFO << "Processing triples from " << spec.size()
                << " input streams ..." << std::endl;
  }
}

// _____________________________________________________________________________
void IndexImpl::createFromFiles(
    std::vector<Index::InputFileSpecification> files, size_t numThreads) {
  // The settings JSON (read by `prepareIndexBuild`) may set
  // `useParallelParser_`, so it must be read before the file specifications
  // are updated.
  prepareIndexBuild();
  updateInputFileSpecificationsAndLog(files, useParallelParser_);
  createFromFilesAfterPreparation(
      ad_utility::InputRangeTypeErased{std::move(files)}, numThreads);
}

// _____________________________________________________________________________
void IndexImpl::createFromFiles(
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
    size_t numThreads) {
  prepareIndexBuild();
  createFromFilesAfterPreparation(std::move(files), numThreads);
}

// _____________________________________________________________________________
void IndexImpl::prepareIndexBuild() {
  if (!buildsAllNonGraphPermutations() && usePatterns_) {
    throw std::runtime_error{
        "The patterns can only be built when all 6 permutations are created"};
  }

  configurationJson_["encoded-iri-prefixes"] = encodedIriManager();
  configurationJson_[DATE_OF_INDEX_BUILD_KEY] =
      formatIndexBuildTime(absl::Now());
  // The block size is stored so that everything that writes sorted lists of
  // this index later on (the server for a materialized view, the index format
  // converter) uses the same block size as this build.
  configurationJson_[INDEX_ROWS_PER_BLOCK_KEY] = rowsPerBlock_;
  // The normalization of the words of the `ql:has-word` triples is stored so
  // that the server can later normalize the words of queries and updates in
  // the same way.
  configurationJson_[std::string{ad_utility::HAS_WORD_NORMALIZATION_KEY}] =
      hasWordNormalization_;
  // Whether the index has `ql:has-word` triples is stored so that the server
  // can later add them for the literals that are inserted by an update.
  configurationJson_[std::string{ad_utility::ADD_HAS_WORD_TRIPLES_KEY}] =
      addHasWordTriples_;
  // The predicates to which the `ql:has-word` triples are restricted are
  // stored, so that the configuration of the index records for which literals
  // it has `ql:has-word` triples.
  configurationJson_[std::string{
      ad_utility::HAS_WORD_RESTRICT_PREDICATES_KEY}] =
      hasWordRestrictPredicates_;

  // Use the encoding of the index for all points that the index build creates
  // (`writeConfiguration` records it), and warn if it is the deprecated
  // `LatMajor`.
  GeoPoint::setEncoding(geoPointEncodingForIndexBuilding_);
  if (geoPointEncodingForIndexBuilding_ ==
      ad_utility::GeoPointEncoding::LatMajor) {
    AD_LOG_WARN << ad_utility::LAT_MAJOR_GEO_POINT_ENCODING_WARNING
                << std::endl;
  }

  vocab_.resetToType(vocabularyTypeForIndexBuilding_);

  // Build the geometry store of the geo vocabulary if requested, and record
  // this in the configuration, so that a rebuild of the index (see
  // `IndexRebuilder`) builds it as well.
  vocab_.setBuildGeometryStore(buildGeometryStoreForIndexBuilding_);
  configurationJson_["build-geometry-store"] =
      buildGeometryStoreForIndexBuilding_;

  readIndexBuilderSettings();
}

// _____________________________________________________________________________
void IndexImpl::createFromFilesAfterPreparation(
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
    size_t numThreads) {
  IndexBuilderDataAsFirstPermutationSorter indexBuilderData =
      createIdTriplesAndVocab(std::move(files), numThreads);

  // Write the configuration already at this point, so we have it available in
  // case any of the permutations fail.
  writeConfiguration();

  auto& firstSorter = *indexBuilderData.sorter_.firstPermutationSorter_;

  size_t numTriplesInternal = 0;
  size_t numPredicatesInternal = 0;

  // Create the internal PSO and POS permutations. This has to be called AFTER
  // all triples have been added to the `internalTriplesPso_` sorter, in
  // particular, after the patterns have been created.
  auto createInternalPsoAndPosAndSetMetadata = [this, &numTriplesInternal,
                                                &numPredicatesInternal,
                                                &indexBuilderData]() {
    std::tie(numTriplesInternal, numPredicatesInternal) =
        createInternalPSOandPOS(*indexBuilderData.sorter_.internalTriplesPso_);
  };

  // The `firstSorter` is type-erased, because it sorts by PSO if only two
  // permutations are built, and by SPO otherwise (see
  // `IndexBuilderDataAsFirstPermutationSorter`). The chunkwise writer needs
  // the concrete sorter, so it is cast back here.
  if (!buildsAllNonGraphPermutations()) {
    createInternalPsoAndPosAndSetMetadata();
    // Only two permutations, no patterns, in this case the `firstSorter` is a
    // PSO sorter, and `createPSOAndPOS` creates PSO/POS permutations.
    auto& firstSorterPso =
        dynamic_cast<ExternalSorter<SortByPSO>&>(firstSorter);
    // The first sorter may yield duplicate triples, which are removed by the
    // writer of the first pair of permutations (also below).
    createPSOAndPOS(NumColumnsIndexBuilding,
                    ChunkwiseInput{firstSorterPso, RemoveDuplicates::True});
  } else if (!usePatterns_) {
    createInternalPsoAndPosAndSetMetadata();
    // Without patterns, we explicitly have to pass in the next sorters to all
    // permutation creating functions. All the pairs are written directly from
    // the chunks of the merge of the respective sorter.
    auto& firstSorterSpo =
        dynamic_cast<ExternalSorter<FirstPermutation>&>(firstSorter);
    auto secondSorter = makeSorter<SecondPermutation>("second");
    createFirstPermutationPair(
        NumColumnsIndexBuilding,
        ChunkwiseInput{firstSorterSpo, RemoveDuplicates::True}, secondSorter);
    firstSorter.clearUnderlying();

    auto thirdSorter = makeSorter<ThirdPermutation>("third");
    createSecondPermutationPair(
        NumColumnsIndexBuilding,
        ChunkwiseInput{secondSorter, RemoveDuplicates::False}, thirdSorter);
    secondSorter.clear();
    createThirdPermutationPair(
        NumColumnsIndexBuilding,
        ChunkwiseInput{thirdSorter, RemoveDuplicates::False});
  } else {
    // Load all permutations and also load the patterns. In this case the
    // `createFirstPermutationPair` function returns the next sorter, already
    // enriched with the patterns of the subjects in the triple.
    //
    // NOTE: The pattern creation needs the triples in order, so the first
    // pair of permutations is written from the sequential (deduplicated)
    // output of the sorter, and the second pair from the output of the join
    // with the patterns (see `buildOspWithPatterns`). Only the last pair is
    // written directly from the chunks of the merge of its sorter.
    BlocksOfTriples firstSorterWithUnique =
        ad_utility::uniqueBlockView(firstSorter.getSortedOutput());
    auto patternOutput = createFirstPermutationPair(
        NumColumnsIndexBuilding, std::move(firstSorterWithUnique));
    firstSorter.clearUnderlying();
    auto thirdSorterPtr =
        buildOspWithPatterns(std::move(patternOutput.value()),
                             *indexBuilderData.sorter_.internalTriplesPso_);
    createInternalPsoAndPosAndSetMetadata();
    createThirdPermutationPair(
        NumColumnsIndexBuilding + 2,
        ChunkwiseInput{*thirdSorterPtr, RemoveDuplicates::False});
  }
  setPermutationsInConfiguration(permutationsToBuild());

  configurationJson_[BLANK_NODE_ALLOCATION_START] =
      indexBuilderData.vocabularyMetaData_.getNextBlankNodeIndex();

  addInternalStatisticsToConfiguration(numTriplesInternal,
                                       numPredicatesInternal);
  AD_LOG_INFO << "Index build completed" << std::endl;
}

// _____________________________________________________________________________
void IndexImpl::addInternalStatisticsToConfiguration(
    size_t numTriplesInternal, size_t numPredicatesInternal) {
  // Combine the number of normal triples and predicates with their internal
  // counterparts.
  auto numTriples =
      static_cast<NumNormalAndInternal>(configurationJson_["num-triples"]);
  auto numPredicates =
      static_cast<NumNormalAndInternal>(configurationJson_["num-predicates"]);
  numTriples.internal = numTriplesInternal;
  numPredicates.internal = numPredicatesInternal;
  configurationJson_["num-triples"] = numTriples;
  configurationJson_["num-predicates"] = numPredicates;
  writeConfiguration();
}

// _____________________________________________________________________________
bool IndexImpl::buildsAllNonGraphPermutations() const {
  auto permutations = permutationsToBuild();
  if (Permutation::isSameSet(permutations,
                             Permutation::PERMUTATIONS_WITHOUT_GRAPH)) {
    return true;
  }
  if (Permutation::isSameSet(permutations, Permutation::PSO_AND_POS)) {
    return false;
  }
  throw std::runtime_error{
      "Building an index with only some of the permutations is currently only "
      "supported for the PSO and POS permutations (or all six)"};
}

// _____________________________________________________________________________
void IndexImpl::writePermutationsToJson(
    nlohmann::json& json, const std::vector<Permutation::Enum>& permutations) {
  json["permutations"] = Permutation::toStrings(permutations);
  // Also write the key that older versions of QLever use.
  json["has-all-permutations"] = Permutation::isSameSet(
      permutations, Permutation::PERMUTATIONS_WITHOUT_GRAPH);
}

// _____________________________________________________________________________
void IndexImpl::setPermutationsInConfiguration(
    const std::vector<Permutation::Enum>& permutations) {
  writePermutationsToJson(configurationJson_, permutations);
  writeConfiguration();
}

// _____________________________________________________________________________
BuildPartialVocabulariesResult IndexImpl::buildPartialVocabularies(
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
    size_t linesPerPartial, size_t numThreads) {
  AD_CONTRACT_CHECK(numThreads > 0,
                    "The number of threads for the index build must be at "
                    "least 1");

  AD_LOG_INFO << "Parsing input triples and creating partial vocabularies, one "
                 "per batch, using "
              << numThreads << " threads ..." << std::endl;

  using namespace qlever::partialVocabularyBuilder;
  FirstPassSharedState<IndexImpl> shared{this, &vocab_.getCaseComparator(),
                                         linesPerPartial};
  // The thread pool and the parser are owned by `runTaskChains`, which only
  // returns once no asynchronous operation is left.
  runTaskChains(shared, numThreads,
                [this, &files](const ql::any_io_executor& executor) {
                  return makeRdfParser(executor, std::move(files));
                });

  // If the input didn't contain a single triple, we still have to write one
  // partial vocabulary, because the vocabulary has to contain the special IDs
  // (which every `ItemMapManager` adds to its map).
  if (shared.nextPartialVocabIdx_ == 0) {
    ItemMapManager itemMap{0, &vocab_.getCaseComparator()};
    std::vector<IdRow> noTriples;
    writePartialVocabulary(shared.nextPartialVocabIdx_++, itemMap.map_,
                           noTriples);
  }

  // The task chains have claimed all the indices below the counter, and each
  // of them exactly once (see `BuildPartialVocabulariesResult`).
  BuildPartialVocabulariesResult result{
      shared.nextPartialVocabIdx_.load(), shared.numTriples_.load(),
      shared.numTripleTermOccurrences_.load()};

  shared.progressBar_.logFinalProgressString();
  AD_LOG_INFO << "Number of triples created (including QLever-internal ones): "
              << result.numTriples_ << " [may contain duplicates]" << std::endl;
  if (addHasWordTriples_) {
    AD_LOG_INFO << "Number of `ql:has-word` triples created: "
                << shared.numHasWordTriples_.load() << std::endl;
  }
  if (result.numTripleTermOccurrences_ > 0) {
    AD_LOG_INFO << "Number of RDF 1.2 triple-term occurrences: "
                << result.numTripleTermOccurrences_
                << " [their triples are created after the vocabulary merge]"
                << std::endl;
  }
  AD_LOG_INFO << "Number of partial vocabularies created: "
              << result.numPartialVocabularies_ << std::endl;
  return result;
}

// _____________________________________________________________________________
IndexBuilderDataAsExternalVector IndexImpl::passFileForVocabulary(
    ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
    size_t linesPerPartial, size_t numThreads) {
  auto parsedTriples =
      buildPartialVocabularies(std::move(files), linesPerPartial, numThreads);
  size_t numPartialVocabularies = parsedTriples.numPartialVocabularies_;

  size_t sizeInternalVocabulary = 0;
  std::vector<std::string> prefixes;

  AD_LOG_INFO << "Merging partial vocabularies ..." << std::endl;
  ad_utility::vocabulary_merger::VocabularyMetaData mergeRes = [&]() {
    auto sortPred = [&cmp = vocab_.getCaseComparator()](std::string_view a,
                                                        std::string_view b) {
      return cmp(a, b, TripleComponentComparator::Level::TOTAL);
    };
    auto writer = vocab_.makeParallelWriterPtr(onDiskBase_ + VOCAB_SUFFIX);
    writer->readableName() = "internal vocabulary";
    return ad_utility::vocabulary_merger::mergeVocabulary(
        onDiskBase_, numPartialVocabularies, sortPred, *writer,
        memoryLimitIndexBuilding(), blankNodeIriRegexes_);
  }();
  AD_LOG_DEBUG << "Finished merging partial vocabularies" << std::endl;
  idOfHasPatternDuringIndexBuilding_ =
      mergeRes.specialIdMapping().at(HAS_PATTERN_PREDICATE);
  idOfInternalGraphDuringIndexBuilding_ =
      mergeRes.specialIdMapping().at(QLEVER_INTERNAL_GRAPH_IRI);
  AD_LOG_INFO << "Number of words in external vocabulary: "
              << mergeRes.numWordsTotal() - sizeInternalVocabulary << std::endl;

  deletePartialVocabularyWordsFiles(
      onDiskBase_, numPartialVocabularies,
      [this](const std::string& filename) { deleteTemporaryFile(filename); });

  AD_LOG_DEBUG << "Triples per partial vocabulary: " << linesPerPartial
               << std::endl;

  return {std::move(mergeRes), std::move(parsedTriples)};
}

namespace {
// A block of triples as `IndexImpl::convertPartialToGlobalIds` handles it, and
// a non-owning view of a part of such a block.
using Buffer = IdTableStatic<NumColumnsIndexBuilding>;
using BufferView = IdTableView<NumColumnsIndexBuilding>;

// Replace the local IDs in all the columns of the `triples` by the global IDs
// from the `idMap` (see `IdMapFromPartialIdMapFile`).
void transformTriples(Buffer& triples,
                      const ad_utility::HashMap<VocabIndex, Id>& idMap) {
  for (IdColumnRef column : triples.getColumns()) {
    for (IdRef id : column) {
      if (id.getDatatype() != Datatype::VocabIndex) {
        // Check that all the internal, special IDs which we have introduced
        // for performance reasons are eliminated.
        AD_CORRECTNESS_CHECK(id.getDatatype() != Datatype::Undefined);
        continue;
      }
      auto iterator = idMap.find(id.getVocabIndex());
      AD_CORRECTNESS_CHECK(iterator != idMap.end());
      id = iterator->second;
    }
  }
}

// The occurrences of RDF 1.2 triple terms, with global IDs. The input triple
// `<subject> <predicate> <<( <s> <p> <o> )>>` in graph `<g>` is one
// occurrence, stored as the row {<s>, <p>, <o>, <g>, <subject>, <predicate>}:
// the three components of the triple term, the graph, and the subject and
// predicate of the triple that has the triple term as its object.
constexpr size_t NumColumnsTripleTermOccurrence = NumColumnsIndexBuilding + 2;
using TripleTermOccurrences = IdTableStatic<NumColumnsTripleTermOccurrence>;

// The `triples` of a batch (with global IDs) contain the two adjacent triple-
// term occurrence rows {<s>, <p>, <o>, M} and {<subject>, <predicate>, M, <g>}
// for each occurrence (`M` is the `TRIPLE_TERM_OCCURRENCE_MARKER`, see
// `appendTripleTermOccurrenceRows` in `IndexBuilderTypes.h`). Return one
// `TripleTermOccurrences` row per occurrence, and the number of the other rows.
// The `triples` are reordered such that the other rows come first (in an
// unspecified order); the occurrence rows behind them are no longer needed.
std::pair<TripleTermOccurrences, size_t> extractTripleTermOccurrences(
    Buffer& triples, const ad_utility::AllocatorWithLimit<Id>& allocator) {
  static constexpr auto marker = TRIPLE_TERM_OCCURRENCE_MARKER;
  static constexpr size_t g = ADDITIONAL_COLUMN_GRAPH_ID;
  static_assert(g == 3, "The occurrence records are sorted by `SortBySPO`");
  TripleTermOccurrences result{allocator};
  size_t numRows = triples.numRows();
  for (size_t i = 0; i < numRows; ++i) {
    if (triples(i, g) != marker) {
      continue;
    }
    const size_t link = i + 1;
    AD_CORRECTNESS_CHECK(link < numRows && triples(link, 2) == marker &&
                         triples(link, g) != marker);
    result.push_back({triples(i, 0), triples(i, 1), triples(i, 2),
                      triples(link, g), triples(link, 0), triples(link, 1)});
    triples(link, g) = marker;
    ++i;
  }
  if (result.empty()) {
    return {std::move(result), numRows};
  }
  const size_t numRowsWithoutTripleTermOccurrences =
      std::partition(triples.begin(), triples.end(),
                     [](const auto& row) { return row[g] != marker; }) -
      triples.begin();
  return {std::move(result), numRowsWithoutTripleTermOccurrences};
}

// The output of `IndexImpl::convertPartialToGlobalIds`: the sorter for the
// normal triples, the sorter for the QLever-internal triples, and the progress
// bar. None of them is thread-safe, and they always have to be updated
// together, so the workers access them exclusively via a single
// `ad_utility::Synchronized` object.
class ConversionOutput {
 private:
  using Sorters = FirstPermutationSorterAndInternalTriplesAsPso;
  Sorters sorters_;
  // The records of the RDF 1.2 triple-term occurrences, sorted by the triple
  // term and then by the graph (see `extractTripleTermOccurrences`). Created
  // when the first occurrence is found.
  using TripleTermOccurrenceSorter =
      ExternalSorter<SortBySPO, NumColumnsTripleTermOccurrence>;
  std::unique_ptr<TripleTermOccurrenceSorter> tripleTermOccurrences_;
  ad_utility::MemorySize sorterMemory_;
  size_t numTriplesConverted_ = 0;
  ad_utility::ProgressBar progressBar_{numTriplesConverted_,
                                       "Triples converted: "};

  // The sorter for the first permutation. Its type is erased, because its
  // comparator depends on the subset of permutations that is built and hence
  // is only known at runtime.
  static Sorters::SorterPtr makeFirstPermutationSorter(
      IndexImpl& index, std::string_view permutationName,
      ad_utility::MemorySize memory) {
    if (index.buildsAllNonGraphPermutations()) {
      return index.makeSorterPtr<FirstPermutation>(permutationName, memory);
    }
    return index.makeSorterPtr<SortByPSO>(permutationName, memory);
  }

 public:
  // Create the two sorters. The names have to be unique for one index build
  // (see `IndexImpl::makeSorter`). Each sorter, including the one for the
  // RDF 1.2 triple-term occurrences, gets `sorterMemory`.
  ConversionOutput(IndexImpl& index, std::string_view firstPermutationName,
                   std::string_view internalTriplesName,
                   ad_utility::MemorySize sorterMemory)
      : sorters_{makeFirstPermutationSorter(index, firstPermutationName,
                                            sorterMemory),
                 index.makeSorterPtr<SortByPSO, NumColumnsIndexBuilding>(
                     internalTriplesName, sorterMemory)},
        sorterMemory_{sorterMemory} {}

  // Push a block of normal `triples` and a block of `internalTriples` to their
  // respective sorters and report the progress. Both blocks are views, because
  // the caller obtains them by partitioning a single block (see
  // `convertPartialToGlobalIds`); the sorters copy the rows they are given.
  void push(const BufferView& triples, const BufferView& internalTriples) {
    sorters_.firstPermutationSorter_->pushBlock(triples.asStaticView<0>());
    sorters_.internalTriplesPso_->pushBlock(internalTriples.asStaticView<0>());
    numTriplesConverted_ += triples.numRows() + internalTriples.numRows();
    if (progressBar_.update()) {
      AD_LOG_INFO << progressBar_.getProgressString() << std::flush;
    }
  }

  // Push the RDF 1.2 triple-term `occurrences` of one partial vocabulary (see
  // `extractTripleTermOccurrences`) to the occurrence sorter.
  void pushTripleTermOccurrences(IndexImpl& index,
                                 const TripleTermOccurrences& occurrences) {
    if (occurrences.empty()) {
      return;
    }
    if (!tripleTermOccurrences_) {
      tripleTermOccurrences_ =
          index.makeSorterPtr<SortBySPO, NumColumnsTripleTermOccurrence>(
              "triple-term-occurrences", sorterMemory_);
    }
    tripleTermOccurrences_->pushBlock(occurrences.asStaticView<0>());
  }

  // Turn the triple-term occurrences from `pushTripleTermOccurrences` into
  // triples and return the number of distinct triple terms. The occurrences
  // are read sorted by the components {<s>, <p>, <o>} and then by the graph.
  //
  // 1. Each distinct triple term {<s>, <p>, <o>} gets the next
  //    `TripleTermIndex` `T`, starting from 0.
  // 2. Each occurrence `<subject> <predicate> <<( <s> <p> <o> )>>` in graph
  //    `<g>` adds the ordinary triple `<subject> <predicate> T` in `<g>` to
  //    the sorter for the ordinary triples.
  // 3. Each triple term adds, for each graph in which it occurs, the three
  //    component triples `T ql:tt-subject <s>`, `T ql:tt-predicate <p>`, and
  //    `T ql:tt-object <o>` in that graph (with the `componentPredicates`) to
  //    the sorter for the internal triples.
  //
  // For example, the occurrences (already sorted)
  //   <r1> <says> <<( <a> <p> <b> )>>  in graph <g1>
  //   <r2> <says> <<( <a> <p> <b> )>>  in graph <g1>
  //   <r3> <says> <<( <a> <p> <b> )>>  in graph <g2>
  //   <r4> <says> <<( <a> <p> <c> )>>  in graph <g1>
  // give the triple term `<<( <a> <p> <b> )>>` the ID T0 and the triple term
  // `<<( <a> <p> <c> )>>` the ID T1, and the following triples:
  //   <r1> <says> T0, <r2> <says> T0  in graph <g1> (ordinary triples)
  //   <r3> <says> T0                  in graph <g2>
  //   <r4> <says> T1                  in graph <g1>
  //   T0 ql:tt-subject <a>, T0 ql:tt-predicate <p>, T0 ql:tt-object <b>
  //                                   in graph <g1> (component triples)
  //   the same three triples          in graph <g2>
  //   T1 ql:tt-subject <a>, T1 ql:tt-predicate <p>, T1 ql:tt-object <c>
  //                                   in graph <g1>
  //
  // NOTE: A triple term gets its component triples in each graph in which it
  // occurs, because a hop that is restricted to a graph (via `GRAPH` or
  // `FROM`) only sees the component triples of that graph.
  //
  // TODO<Prashanth0703> Storing the component triples only once, independent
  // of the graph, would save space for terms that occur in several graphs, but
  // it must keep the results of graph-restricted hops unchanged.
  template <typename Func>
  size_t assignTripleTermIdsAndEmitTriples(
      IndexImpl& index, const Func& isQLeverInternalTriple,
      const std::array<Id, 3>& componentPredicates,
      size_t numTripleTermOccurrences) {
    if (!tripleTermOccurrences_) {
      AD_CORRECTNESS_CHECK(numTripleTermOccurrences == 0);
      return 0;
    }
    const auto [subjectPredicate, predicatePredicate, objectPredicate] =
        componentPredicates;
    // A single sorted block can be much larger than this output buffer.
    constexpr size_t maxBufferedRows = 16'384;
    Buffer rows{index.allocator()};
    rows.reserve(maxBufferedRows);
    auto pushRows = [this, &rows, &isQLeverInternalTriple]() {
      auto normalTriples =
          std::partition(rows.begin(), rows.end(), isQLeverInternalTriple);
      size_t numInternalTriples = normalTriples - rows.begin();
      push(
          rows.subView(numInternalTriples, rows.numRows() - numInternalTriples),
          rows.subView(0, numInternalTriples));
      rows.clear();
    };
    size_t numOccurrences = 0;
    size_t numTerms = 0;
    size_t numComponentTriples = 0;
    std::optional<std::array<Id, 3>> previousTerm;
    std::optional<Id> previousGraph;
    Id term = Id::makeUndefined();
    for (const auto& block : tripleTermOccurrences_->getSortedBlocks()) {
      for (const auto& record : block) {
        if (rows.numRows() + 4 > maxBufferedRows) {
          pushRows();
        }
        std::array<Id, 3> components{record[0], record[1], record[2]};
        Id graph = record[ADDITIONAL_COLUMN_GRAPH_ID];
        // The first occurrence of a triple term gets the next ID (all the
        // occurrences of one triple term are adjacent).
        if (components != previousTerm) {
          term = Id::makeFromTripleTermIndex(TripleTermIndex::make(numTerms));
          previousTerm = components;
          previousGraph.reset();
          ++numTerms;
        }
        // The first occurrence of a triple term in a graph adds the three
        // component triples in that graph.
        if (graph != previousGraph) {
          rows.push_back({term, subjectPredicate, components[0], graph});
          rows.push_back({term, predicatePredicate, components[1], graph});
          rows.push_back({term, objectPredicate, components[2], graph});
          numComponentTriples += 3;
          previousGraph = graph;
        }
        // Each occurrence adds its ordinary triple.
        rows.push_back({record[4], record[5], term, graph});
        ++numOccurrences;
      }
    }
    if (!rows.empty()) {
      pushRows();
    }
    tripleTermOccurrences_.reset();
    AD_CORRECTNESS_CHECK(numOccurrences == numTripleTermOccurrences);
    AD_LOG_INFO << "Number of RDF 1.2 triple terms: " << numTerms
                << " [created " << numOccurrences << " outer triples and "
                << numComponentTriples << " `ql:tt-*` triples]" << std::endl;
    return numTerms;
  }

  // Log the final progress and hand out the sorters with all the blocks that
  // were pushed. After this, no more blocks may be pushed.
  Sorters finish() {
    AD_LOG_INFO << progressBar_.getFinalProgressString() << std::flush;
    return std::move(sorters_);
  }
};
}  // namespace

// _____________________________________________________________________________
template <typename Func>
auto IndexImpl::convertPartialToGlobalIds(
    const BuildPartialVocabulariesResult& data,
    const ad_utility::vocabulary_merger::VocabularyMetaData& vocabularyMetaData,
    Func isQLeverInternalTriple,
    size_t numThreads) -> FirstPermutationSorterAndInternalTriplesAsPso {
  AD_LOG_INFO << "Converting triples from local IDs to global IDs ..."
              << std::endl;

  // The two sorters of the output share the memory limit like every pair of
  // sorters that are alive at the same time. If there are triple-term
  // objects, their occurrence sorter gets an equal share.
  size_t numSorters = NUM_EXTERNAL_SORTERS_AT_SAME_TIME +
                      (data.numTripleTermOccurrences_ > 0 ? 1 : 0);
  ad_utility::Synchronized<ConversionOutput> output{
      *this, "first", "internalTriples",
      memoryLimitIndexBuilding() / numSorters};

  // Convert the triples that were mapped using the partial vocabulary with
  // index `partialVocabIdx` and push them to the sorters. The partial
  // vocabulary and its triples were written as a pair by a single worker in
  // `buildPartialVocabularies`, so this function needs nothing but the
  // `partialVocabIdx`.
  auto convertTriplesOfPartialVocabulary = [this, &output,
                                            &isQLeverInternalTriple](
                                               size_t partialVocabIdx) {
    // The mapping from the partial IDs of this partial vocabulary to the global
    // IDs. Its file is not needed anymore once the mapping has been read.
    std::string idMapFilename =
        partialVocabularyIdMapFilename(onDiskBase_, partialVocabIdx);
    auto idMap =
        ad_utility::vocabulary_merger::IdMapFromPartialIdMapFile(idMapFilename);
    deleteTemporaryFile(idMapFilename);

    // The triples are only needed for this conversion step.
    std::string triplesFilename =
        unsortedTriplesFilename(onDiskBase_, partialVocabIdx);
    Buffer triples =
        ad_utility::vocabulary_merger::readMappedIdsFromFile(triplesFilename);
    deleteTemporaryFile(triplesFilename);

    transformTriples(triples, idMap);

    // The RDF 1.2 triple-term occurrences are removed here and only become
    // triples once all of them are known (see
    // `assignTripleTermIdsAndEmitTriples`).
    auto [tripleTermOccurrences, numRowsWithoutTripleTermOccurrences] =
        extractTripleTermOccurrences(triples, allocator());
    // Partitioning makes each of the two kinds of triples contiguous, so that
    // each of them can be copied to its sorter in one go. The QLever-internal
    // triples come first.
    auto normalTriples = std::partition(
        triples.begin(), triples.begin() + numRowsWithoutTripleTermOccurrences,
        isQLeverInternalTriple);
    size_t numInternalTriples = normalTriples - triples.begin();
    size_t numNormalTriples =
        numRowsWithoutTripleTermOccurrences - numInternalTriples;
    auto lock = output.wlock();
    lock->pushTripleTermOccurrences(*this, tripleTermOccurrences);
    lock->push(triples.subView(numInternalTriples, numNormalTriples),
               triples.subView(0, numInternalTriples));
  };

  // Each worker repeatedly claims the next partial vocabulary from a shared
  // counter and holds the ID map and all the triples of that partial
  // vocabulary in RAM. Their number is therefore bounded by `numThreads`, and
  // additionally such that the triples of all the workers together fit into
  // the memory limit of the index build (the ID maps are much smaller than the
  // triples and are not accounted for). There is always at least one worker.
  // NOTE: For the usual batch sizes (5 to 10 million triples) and the default
  // memory limit, the memory bound is far above the usual number of threads
  // and hence irrelevant.
  std::atomic<size_t> nextPartialVocabIdx = 0;
  size_t triplesBytesPerWorker =
      numTriplesPerBatch_ * NumColumnsIndexBuilding * BYTES_PER_ID_COLUMN_ENTRY;
  size_t numWorkersThatFitInMemory =
      std::max<size_t>(1, memoryLimitIndexBuilding().getBytes() /
                              std::max<size_t>(1, triplesBytesPerWorker));
  size_t numWorkers = std::min(
      {data.numPartialVocabularies_, numThreads, numWorkersThatFitInMemory});
  auto tasks =
      ad_utility::integerRange(numWorkers) |
      ql::views::transform([&convertTriplesOfPartialVocabulary,
                            &nextPartialVocabIdx, &data](size_t) {
        return std::packaged_task<void()>([&convertTriplesOfPartialVocabulary,
                                           &nextPartialVocabIdx, &data]() {
          for (;;) {
            size_t partialVocabIdx = nextPartialVocabIdx.fetch_add(1);
            if (partialVocabIdx >= data.numPartialVocabularies_) {
              return;
            }
            convertTriplesOfPartialVocabulary(partialVocabIdx);
          }
        });
      }) |
      ::ranges::to<std::vector>();
  // Waits for all the workers to finish, and rethrows an exception if one of
  // them has thrown.
  ad_utility::runTasksInParallel(std::move(tasks));

  auto lock = output.wlock();
  // Record the allocated count. Reopening reads the typed IDs from the
  // permutations and does not allocate additional term IDs.
  const auto& specialIds = vocabularyMetaData.specialIdMapping();
  const std::array componentPredicates{
      specialIds.at(TRIPLE_TERM_SUBJECT_PREDICATE),
      specialIds.at(TRIPLE_TERM_PREDICATE_PREDICATE),
      specialIds.at(TRIPLE_TERM_OBJECT_PREDICATE)};
  configurationJson_["num-triple-terms"] =
      lock->assignTripleTermIdsAndEmitTriples(*this, isQLeverInternalTriple,
                                              componentPredicates,
                                              data.numTripleTermOccurrences_);
  return lock->finish();
}

// _____________________________________________________________________________

namespace {
// Lift a callback that works on single elements to a callback that works on
// blocks.
template <typename Callback>
auto liftCallback(Callback callback) {
  return [callback = std::move(callback)](const auto& block) mutable {
    ql::ranges::for_each(block, callback);
  };
}

// A callback for `IndexImpl::createPermutationPairImpl` that pushes each block
// of the input to the external sorter for the next pair of permutations, see
// `pushToNextSorter` below.
//
// NOTE: This struct only holds a reference, so `std::reference_wrapper` could
// be used instead. It is used as a tag for the overload resolution of the
// callbacks (see `toSequentialBlockCallback` and `toConcurrentBlockCallback`),
// which we want to be explicitly visible.
template <typename Sorter>
struct PushToNextSorter {
  Sorter& sorter_;
};

// Return a `PushToNextSorter` for the `sorter`.
template <typename Sorter>
PushToNextSorter<Sorter> pushToNextSorter(Sorter& sorter) {
  return {sorter};
}

// Turn one of the callbacks of `IndexImpl::createPermutationPairImpl` into a
// callback for the classical sequential writer, see
// `CompressedRelationWriter::createPermutationPair`.
template <typename Callback>
std::function<void(const IdTableStatic<0>&)> toSequentialBlockCallback(
    Callback callback) {
  if constexpr (ad_utility::isInstantiation<Callback, PushToNextSorter>) {
    // Pushing a complete block into an external sorter is much more efficient
    // than pushing its rows one by one, because the `IdTable`s are stored
    // column-based.
    return callback.sorter_.makePushBlockCallback();
  } else {
    return callback;
  }
}

// Turn one of the callbacks of `IndexImpl::createPermutationPairImpl` into a
// callback for the chunkwise writer, see
// `chunkwisePermutationWriter::ConcurrentBlockCallback`.
template <typename Callback>
chunkwisePermutationWriter::ConcurrentBlockCallback toConcurrentBlockCallback(
    Callback callback) {
  if constexpr (ad_utility::isInstantiation<Callback, PushToNextSorter>) {
    return callback.sorter_.makeAsyncPushBlockCallback();
  } else {
    return chunkwisePermutationWriter::toConcurrentBlockCallback(
        std::move(callback));
  }
}

// Return the blocks of the `input` as a sequential range, with the duplicates
// removed if `removeDuplicates_` is `RemoveDuplicates::True`.
template <typename Sorter>
IndexImpl::BlocksOfTriples toSequentialInput(
    const IndexImpl::ChunkwiseInput<Sorter>& input) {
  IndexImpl::BlocksOfTriples blocks =
      input.sorter_.template getSortedBlocks<0>();
  if (input.removeDuplicates_ == IndexImpl::RemoveDuplicates::True) {
    blocks = ad_utility::uniqueBlockView(std::move(blocks));
  }
  return blocks;
}

// Raise the `maximum` atomically to the `value` if it is smaller.
inline void atomicMax(std::atomic<uint64_t>& maximum, uint64_t value) {
  uint64_t current = maximum.load();
  while (current < value && !maximum.compare_exchange_weak(current, value)) {
  }
}
}  // namespace

// _____________________________________________________________________________
std::string IndexImpl::getFilenameForPermutation(const Permutation& permutation,
                                                 bool internal) const {
  return absl::StrCat(onDiskBase_, internal ? QLEVER_INTERNAL_INDEX_INFIX : "",
                      ".index", permutation.fileSuffix());
}

// _____________________________________________________________________________
CompressedRelationWriter::WriterAndCallback IndexImpl::getWriterAndCallback(
    IndexMetaData& metaData, size_t numColumns, const std::string& fileName,
    qlever::Executor executor) const {
  auto writer = std::make_unique<CompressedRelationWriter>(
      numColumns, ad_utility::File(fileName, "w"), rowsPerBlock_,
      std::move(executor));

  auto callback =
      liftCallback([&metaData](const auto& md) { metaData.add(md); });
  return {std::move(writer), std::move(callback)};
}

// _____________________________________________________________________________
template <typename T, typename... Callbacks>
std::tuple<size_t, IndexMetaData, IndexMetaData>
IndexImpl::createPermutationPairImpl(size_t numColumns,
                                     const std::string& fileName1,
                                     const std::string& fileName2,
                                     T&& sortedTriples,
                                     Permutation::KeyOrder permutation,
                                     qlever::Executor executor,
                                     Callbacks&&... callbacks) {
  constexpr bool isChunkwise =
      ad_utility::isInstantiation<std::decay_t<T>, ChunkwiseInput>;
  static_assert(isChunkwise ||
                std::is_same_v<std::decay_t<T>, BlocksOfTriples>);
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // There is no chunkwise writer in this mode (see
  // `chunkwisePermutationWriter::createPermutationPair`), so the sorted blocks
  // are consumed sequentially by the classical writer.
  if constexpr (isChunkwise) {
    return createPermutationPairImpl(
        numColumns, fileName1, fileName2, toSequentialInput(sortedTriples),
        permutation, std::move(executor), AD_FWD(callbacks)...);
  }
#endif
  IndexMetaData metaData1;
  auto writerAndCallback1 =
      getWriterAndCallback(metaData1, numColumns, fileName1, executor);
  IndexMetaData metaData2;
  auto writerAndCallback2 = getWriterAndCallback(
      metaData2, numColumns, fileName2, std::move(executor));

  auto writePermutations = [&]() {
    if constexpr (isChunkwise) {
      // The input is a sorter whose chunks are written directly, see
      // `ChunkwiseInput`. The callbacks are invoked concurrently.
      //
      // NOTE: The callbacks are move-only, so they cannot be passed via an
      // `std::initializer_list`.
      std::vector<chunkwisePermutationWriter::ConcurrentBlockCallback>
          concurrentCallbacks;
      (concurrentCallbacks.push_back(
           toConcurrentBlockCallback(AD_FWD(callbacks))),
       ...);
      chunkwisePermutationWriter::Options options;
      options.removeDuplicates_ =
          sortedTriples.removeDuplicates_ == RemoveDuplicates::True;
      // The twin sorters of the chunks share the memory of the sorter that is
      // being consumed, and the consolidation of the boundary relations (which
      // runs while the chunks are suspended) may use all of it, see
      // `CHUNKWISE_WRITER_MIN_TWIN_SORTER_MEMORY_PER_CHUNK`.
      const auto sorterMemory =
          memoryLimitIndexBuilding() / NUM_EXTERNAL_SORTERS_AT_SAME_TIME;
      options.twinSorterMemoryPerChunk_ =
          std::clamp(sorterMemory / ad_utility::globalExecutorNumThreads(),
                     CHUNKWISE_WRITER_MIN_TWIN_SORTER_MEMORY_PER_CHUNK,
                     CHUNKWISE_WRITER_MAX_TWIN_SORTER_MEMORY_PER_CHUNK);
      options.boundaryTwinMergeMemory_ = sorterMemory;
      return chunkwisePermutationWriter::createPermutationPair(
          fileName1, std::move(writerAndCallback1),
          std::move(writerAndCallback2), sortedTriples.sorter_, permutation,
          std::move(concurrentCallbacks), options);
    } else {
      std::vector<std::function<void(const IdTableStatic<0>&)>>
          sequentialCallbacks{toSequentialBlockCallback(AD_FWD(callbacks))...};
      return CompressedRelationWriter::createPermutationPair(
          fileName1, std::move(writerAndCallback1),
          std::move(writerAndCallback2), AD_FWD(sortedTriples), permutation,
          sequentialCallbacks);
    }
  };
  auto [numDistinctCol0, blockData1, blockData2] = writePermutations();
  metaData1.blockData() = std::move(blockData1);
  metaData2.blockData() = std::move(blockData2);

  return {numDistinctCol0, std::move(metaData1), std::move(metaData2)};
}

// _____________________________________________________________________________
std::tuple<size_t, IndexMetaData> IndexImpl::createPermutationImpl(
    size_t numColumns, const std::string& fileName,
    ad_utility::InputRangeTypeErased<IdTableStatic<0>> sortedTriples,
    qlever::Executor executor) {
  IndexMetaData metaData;
  auto writerAndCallback =
      getWriterAndCallback(metaData, numColumns, fileName, std::move(executor));

  // We can always supply the tables with the correct permutation. No need to
  // re-order everything.
  auto [numDistinctCol0, blockData] =
      CompressedRelationWriter::createPermutation(std::move(writerAndCallback),
                                                  std::move(sortedTriples),
                                                  {0, 1, 2, 3}, {});
  metaData.blockData() = std::move(blockData);

  return {numDistinctCol0, std::move(metaData)};
}

// ________________________________________________________________________
template <typename T, typename... Callbacks>
std::tuple<size_t, IndexMetaData, IndexMetaData> IndexImpl::createPermutations(
    size_t numColumns, T&& sortedTriples, const Permutation& p1,
    const Permutation& p2, Callbacks&&... callbacks) {
  AD_LOG_INFO << "Creating permutations " << p1.readableName() << " and "
              << p2.readableName() << " ..." << std::endl;
  auto metaData = createPermutationPairImpl(
      numColumns, getFilenameForPermutation(p1, false),
      getFilenameForPermutation(p2, false), AD_FWD(sortedTriples),
      p1.keyOrder(), ad_utility::globalExecutor(), AD_FWD(callbacks)...);

  auto& [numDistinctCol0, meta1, meta2] = metaData;
  meta1.calculateStatistics(numDistinctCol0);
  meta2.calculateStatistics(numDistinctCol0);
  AD_LOG_INFO << "Statistics for " << p1.readableName() << ": "
              << meta1.statistics() << std::endl;
  AD_LOG_INFO << "Statistics for " << p2.readableName() << ": "
              << meta2.statistics() << std::endl;

  return metaData;
}

// _____________________________________________________________________________
void IndexImpl::writeMetaData(IndexMetaData& metaData,
                              const std::string& filename) const {
  metaData.setName(getKbName());
  ad_utility::File f(filename, "r+");
  ad_utility::File metaFile(filename + META_FILE_SUFFIX, "w");
  metaData.appendToFile(f, metaFile);
}

// _____________________________________________________________________________
std::pair<size_t, IndexMetaData> IndexImpl::createPermutationWithoutMetadata(
    size_t numColumns,
    ad_utility::InputRangeTypeErased<IdTableStatic<0>> sortedTriples,
    const Permutation& permutation, bool internal, qlever::Executor executor) {
  AD_LOG_INFO << "Creating permutation " << permutation.readableName() << " ..."
              << std::endl;
  std::string fileName = getFilenameForPermutation(permutation, internal);
  auto metaData = createPermutationImpl(
      numColumns, fileName, std::move(sortedTriples), std::move(executor));

  auto& [numDistinctCol0, meta] = metaData;
  meta.calculateStatistics(numDistinctCol0);
  AD_LOG_INFO << "Statistics for " << permutation.readableName() << ": "
              << meta.statistics() << std::endl;

  return std::make_pair(numDistinctCol0, std::move(meta));
}

// _____________________________________________________________________________
void IndexImpl::finalizePermutation(IndexMetaData& meta,
                                    const Permutation& permutation,
                                    bool internal) const {
  std::string fileName = getFilenameForPermutation(permutation, internal);

  writeMetaData(meta, fileName);
}

// ________________________________________________________________________
template <typename SortedTriplesType, typename... CallbackTypes>
size_t IndexImpl::createPermutationPair(size_t numColumns,
                                        SortedTriplesType&& sortedTriples,
                                        const Permutation& p1,
                                        const Permutation& p2,
                                        CallbackTypes&&... callbacks) {
  auto [numDistinctC0, metaData1, metaData2] = createPermutations(
      numColumns, AD_FWD(sortedTriples), p1, p2, AD_FWD(callbacks)...);
  AD_LOG_DEBUG << "Writing meta data for " << p1.readableName() << " and "
               << p2.readableName() << " ..." << std::endl;
  writeMetaData(metaData1, getFilenameForPermutation(p1, false));
  writeMetaData(metaData2, getFilenameForPermutation(p2, false));
  return numDistinctC0;
}

// _____________________________________________________________________________
void IndexImpl::createPermutationWithoutTwin(size_t numColumns,
                                             BlocksOfTriples sortedTriples,
                                             const Permutation& permutation,
                                             qlever::Executor executor) {
  AD_LOG_INFO << "Creating permutation " << permutation.readableName() << " ..."
              << std::endl;
  auto fileName = getFilenameForPermutation(permutation, false);
  auto twinFileName = absl::StrCat(fileName, ".twin-tmp");
  absl::Cleanup deleteTwin = [&twinFileName]() {
    ad_utility::deleteFile(twinFileName, false);
  };
  // The `sortedTriples` are already in the column order of the `permutation`.
  auto [numDistinctCol0, metaData, twinMetaData] = createPermutationPairImpl(
      numColumns, fileName, twinFileName, std::move(sortedTriples),
      qlever::KeyOrder{0, 1, 2, 3}, std::move(executor));
  metaData.calculateStatistics(numDistinctCol0);
  AD_LOG_INFO << "Statistics for " << permutation.readableName() << ": "
              << metaData.statistics() << std::endl;
  writeMetaData(metaData, fileName);
}

// _____________________________________________________________________________
void IndexImpl::createFromOnDiskIndex(const std::string& onDiskBase,
                                      bool persistUpdatesOnDisk) {
  setOnDiskBase(onDiskBase);
  readConfiguration();
  vocab_.readFromFile(onDiskBase_ + VOCAB_SUFFIX);

  AD_LOG_DEBUG << "Number of words in internal and external vocabulary: "
               << vocab_.size() << std::endl;

  // Load the permutations and register the original metadata for the delta
  // triples.
  // The setting of the metadata doesn't affect the contents of the delta
  // triples, so we don't need to call `writeToDisk`, therefore the second
  // argument to `modify` is `false`.
  auto setMetadata = [this](const Permutation& permutation) {
    deltaTriplesManager().modify<void>(
        [&permutation](DeltaTriples& deltaTriples) {
          permutation.setOriginalMetadataForDeltaTriples(deltaTriples);
        },
        false, false);
  };

  auto load = [this, &setMetadata](PermutationPtr permutation,
                                   bool loadInternalPermutation = false) {
    permutation->loadFromDisk(onDiskBase_, loadInternalPermutation);
    setMetadata(*permutation);
  };

  if (doNotLoadPermutations_) {
    // Set all permutations to nullptr to indicate they are not loaded.
    pso_ = nullptr;
    pos_ = nullptr;
    ops_ = nullptr;
    osp_ = nullptr;
    spo_ = nullptr;
    sop_ = nullptr;
    AD_LOG_INFO
        << "No permutations were loaded due to `doNotLoadPermutations` "
           "being set to true. Only queries that don't contain any triples "
           "can be executed."
        << std::endl;
  } else {
    // The permutations in `Permutation::INTERNAL` are loaded together with
    // their internal permutations.
    for (auto permutation : permutationsToLoad()) {
      load(permutationMember(permutation),
           ad_utility::contains(Permutation::INTERNAL, permutation));
    }
  }

  // Record which permutations are loaded, see `loadedPermutations()`. With
  // `doNotLoadPermutations_`, none of them are.
  auto recordLoadedPermutations = [this](auto allPermutations,
                                         auto& loadedPermutations) {
    loadedPermutations.clear();
    ql::ranges::copy_if(
        allPermutations, std::back_inserter(loadedPermutations),
        [this](auto permutation) { return hasPermutation(permutation); });
  };
  recordLoadedPermutations(Permutation::all<false>(), loadedPermutations_);
  recordLoadedPermutations(Permutation::all<true>(),
                           loadedInternalPermutations_);
  if (!doNotLoadPermutations_ && !hasAllPermutations()) {
    AD_LOG_INFO << "Loaded permutations: "
                << absl::StrJoin(loadedPermutations(), ", ",
                                 [](std::string* out, Permutation::Enum p) {
                                   out->append(Permutation::toString(p));
                                 })
                << "; queries for which none of these permutations is a "
                   "good fit will be slow"
                << std::endl;
  }

  // We have to load the patterns first to figure out if the patterns were built
  // at all.
  if (usePatterns_) {
    try {
      PatternCreator::readPatternsFromFile(
          getPatternFilename(), avgNumDistinctSubjectsPerPredicate_,
          avgNumDistinctPredicatesPerSubject_,
          numDistinctSubjectPredicatePairs_, patterns_);
    } catch (const std::exception& e) {
      AD_LOG_WARN
          << "Could not load the patterns. The internal predicate "
             "`ql:has-predicate` is therefore not available (and certain "
             "queries that benefit from that predicate will be slower)."
             "To suppress this warning, start the server with "
             "the `--no-patterns` option. The error message was "
          << e.what() << std::endl;
      usePatterns_ = false;
    }
  }
  if (persistUpdatesOnDisk) {
    setFilenamesForPersistentUpdates(true);
  }

  // Warn if the index uses the deprecated `LatMajor` encoding and may contain
  // points (an index without points does not depend on the encoding). This is
  // done after reading the updates, which may contain points as well.
  if (geoPointEncodingOfLoadedIndex_ ==
          ad_utility::GeoPointEncoding::LatMajor &&
      mayContainGeoPoints()) {
    AD_LOG_WARN << ad_utility::LAT_MAJOR_GEO_POINT_ENCODING_WARNING
                << std::endl;
  }

  // Only set at the very end, so that an index that failed to load (for
  // example, because it has an incompatible format) does not count as loaded
  // and the destructor does not log that it was unloaded.
  wasLoadedFromDisk_ = true;
}

// _____________________________________________________________________________
bool IndexImpl::mayContainGeoPoints() const {
  // Return true if the `OSP` permutation is not loaded (without it, there is
  // no cheap way to tell).
  if (doNotLoadPermutations_ || !hasPermutation(Permutation::OSP)) {
    return true;
  }

  // Get the blocks of the `OSP` permutation, which is sorted by the object, so
  // that the points (the objects of type `GeoPoint`) form one contiguous range
  // of it. The first and last object of each block include the updates.
  auto locatedTriplesState =
      deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  BlockMetadataSpan blocks =
      osp_->getLocatedTriplesForPermutation(*locatedTriplesState)
          .getAugmentedMetadata();

  // Find the first block whose last object is not of a datatype before
  // `GeoPoint`. Return false if there is none or if its first object is of a
  // datatype after `GeoPoint`.
  auto block = ql::ranges::find_if(blocks, [](const auto& block) {
    return block.lastTriple_.col0Id_.getDatatype() >= Datatype::GeoPoint;
  });
  if (block == blocks.end() ||
      block->firstTriple_.col0Id_.getDatatype() > Datatype::GeoPoint) {
    return false;
  }

  // Otherwise, read the objects of that block and check whether one of them is
  // a point. This block contains a point if there is any: either its last
  // object is a point, or it ends after the points.
  //
  // NOTE: The metadata alone cannot decide this, because in most indexes
  // without points, some block starts before and ends after the points (the
  // datatypes before, e.g. `VocabIndex`, and after, e.g. `BlankNodeIndex`, are
  // common).
  CompressedRelationReader::ScanSpecAndBlocks blockOnly{
      {std::nullopt, std::nullopt, std::nullopt},
      {BlockMetadataRange{block, block + 1}}};
  auto objects = osp_->scan(
      blockOnly, {}, std::make_shared<ad_utility::CancellationHandle<>>(),
      *locatedTriplesState, ad_utility::globalExecutor());
  return ql::ranges::any_of(objects.getColumn(0), [](Id id) {
    return id.getDatatype() == Datatype::GeoPoint;
  });
}

// _____________________________________________________________________________
void IndexImpl::setFilenamesForPersistentUpdates(bool readFromDisk) {
  deltaTriplesManager().setFilenameForPersistentUpdates(
      absl::StrCat(onDiskBase_, UPDATE_TRIPLES_SUFFIX), readFromDisk);
  graphNameManager_.setFilenameForPersisting(
      absl::StrCat(onDiskBase_, ALLOCATED_GRAPHS_SUFFIX), readFromDisk);
}

// _____________________________________________________________________________
void IndexImpl::throwExceptionIfNoPatterns() const {
  AD_CONTRACT_CHECK(
      usePatterns_,
      "The requested feature requires a loaded patterns file ("
      "do not specify the --no-patterns option for this to work)");
}

// _____________________________________________________________________________
const Permutation& IndexImpl::getPermutationImpl(
    const PermutationPtr& permutation, std::string_view permutationName) {
  if (!permutation) {
    throw std::runtime_error{
        absl::StrCat("The requested operation requires the ", permutationName,
                     " permutation to be loaded, but it was not loaded. This "
                     "typically happens when the index was loaded with the "
                     "`doNotLoadPermutations` option set to true.")};
  }
  return *permutation;
}

// _____________________________________________________________________________
const CompactVectorOfStrings<Id>& IndexImpl::getPatterns() const {
  throwExceptionIfNoPatterns();
  return patterns_;
}

// _____________________________________________________________________________
CompactVectorOfStrings<Id>& IndexImpl::getPatterns() { return patterns_; }

// _____________________________________________________________________________
double IndexImpl::getAvgNumDistinctPredicatesPerSubject() const {
  throwExceptionIfNoPatterns();
  return avgNumDistinctPredicatesPerSubject_;
}

// _____________________________________________________________________________
double IndexImpl::getAvgNumDistinctSubjectsPerPredicate() const {
  throwExceptionIfNoPatterns();
  return avgNumDistinctSubjectsPerPredicate_;
}

// _____________________________________________________________________________
size_t IndexImpl::getNumDistinctSubjectPredicatePairs() const {
  throwExceptionIfNoPatterns();
  return numDistinctSubjectPredicatePairs_;
}

// _____________________________________________________________________________
bool IndexImpl::isLiteral(std::string_view object) const {
  return decltype(vocab_)::stringIsLiteral(object);
}

// _____________________________________________________________________________
void IndexImpl::setKbName(const std::string& name) {
  if (pos_) pos_->setKbName(name);
  if (pso_) pso_->setKbName(name);
  if (sop_) sop_->setKbName(name);
  if (spo_) spo_->setKbName(name);
  if (ops_) ops_->setKbName(name);
  if (osp_) osp_->setKbName(name);
}

// ____________________________________________________________________________
void IndexImpl::setOnDiskBase(const std::string& onDiskBase) {
  onDiskBase_ = onDiskBase;
}

// ____________________________________________________________________________
std::vector<ql::filesystem::path> IndexImpl::allIndexFiles(
    std::string_view onDiskBase) {
  std::vector<ql::filesystem::path> result;
  auto addIfExists = [&result](ql::filesystem::path file) {
    if (ql::filesystem::exists(file)) {
      result.push_back(std::move(file));
    }
  };

  // The six permutations and the two internal permutations, each with their
  // `.meta` file. `isInternal` is passed as a `std::bool_constant` (a type that
  // carries the `bool` value) because C++17 does not support explicitly
  // templated lambdas.
  auto addPermutationFiles = [&addIfExists](auto isInternal,
                                            std::string_view base) {
    for (auto permutation : Permutation::all<isInternal>()) {
      for (auto& file : Permutation::fileNames(permutation, base)) {
        addIfExists(std::move(file));
      }
    }
  };
  addPermutationFiles(std::bool_constant<false>{}, onDiskBase);
  addPermutationFiles(std::bool_constant<true>{},
                      absl::StrCat(onDiskBase, QLEVER_INTERNAL_INDEX_INFIX));

  // Files with a fixed name. The optional ones (settings, persisted updates,
  // text index) are simply skipped by `addIfExists` when they do not exist.
  for (auto suffix :
       {PATTERNS_FILE_SUFFIX, CONFIGURATION_FILE, SETTINGS_FILE_SUFFIX,
        UPDATE_TRIPLES_SUFFIX, ALLOCATED_GRAPHS_SUFFIX, TEXT_INDEX_FILE_SUFFIX,
        TEXT_VOCAB_FILE_SUFFIX, TEXT_DOCS_DB_FILE_SUFFIX}) {
    addIfExists(absl::StrCat(onDiskBase, suffix));
  }

  // The set of vocabulary files depends on the vocabulary type, but they all
  // start with `<onDiskBase>.vocabulary`, so enumerate them via that prefix
  // (the same mechanism as `MaterializedViewsManager::viewFilesOnDisk`). The
  // helper only returns files that exist, so no extra existence check is
  // needed here.
  ql::ranges::move(
      qlever::util::filesWithBaseNameAndSuffix(onDiskBase, VOCAB_SUFFIX),
      std::back_inserter(result));

  return result;
}

// ____________________________________________________________________________
void IndexImpl::setKeepTempFiles(bool keepTempFiles) {
  keepTempFiles_ = keepTempFiles;
}

// _____________________________________________________________________________
bool& IndexImpl::usePatterns() { return usePatterns_; }

// _____________________________________________________________________________
bool IndexImpl::usePatterns() const { return usePatterns_; }

// _____________________________________________________________________________
bool& IndexImpl::addHasWordTriples() { return addHasWordTriples_; }

// _____________________________________________________________________________
bool IndexImpl::addHasWordTriples() const { return addHasWordTriples_; }

// _____________________________________________________________________________
bool& IndexImpl::doNotLoadPermutations() { return doNotLoadPermutations_; }

// ____________________________________________________________________________
void IndexImpl::setSettingsJson(nlohmann::json settingsJson) {
  // Treat `null` like an empty object, because `nlohmann::json{}` is `null`.
  if (settingsJson.is_null()) {
    settingsJson = nlohmann::json::object();
  }
  if (!settingsJson.is_object()) {
    throw std::runtime_error{
        absl::StrCat("The settings of the index build must be a JSON object, "
                     "but they have the type `",
                     jsonToTypeString(settingsJson), "`")};
  }
  settingsJson_ = std::move(settingsJson);
}

// ____________________________________________________________________________
void IndexImpl::writeConfiguration() const {
  // Copy the configuration and add the current commit hash.
  auto configuration = configurationJson_;
  configuration["git-hash"] =
      *qlever::version::gitShortHashWithoutLinking.wlock();
  // Record the order of the vocabulary (see `qlever::vocabularyOrderSetting`).
  // This is a critical setting, so it has to be set before the index format
  // version, which depends on it.
  setVocabularyOrder(configuration, legacyVocabularyOrder_,
                     collationForLanguageTags_);
  configuration["index-format-version"] =
      qlever::indexFormatVersionForConfiguration(configuration);
  // Record the encoding of the geo points, which is the encoding of the index
  // that this process builds or has loaded (see `GeoPoint::encoding`). This
  // also adds the entry when the configuration of an index in the previous
  // format is written in the current format (for example, when the index is
  // rebuilt or a text index is added to it).
  configuration[std::string{ad_utility::GEO_POINT_ENCODING_KEY}] =
      ad_utility::GeoPointEncoding{GeoPoint::encoding()};
  // Record whether the vocabulary is sorted by ICU collation (`true`) or by
  // codepoints (`false`), see `applyConfiguration` for how this is used when
  // the index is loaded.
  configuration[HAS_ICU_SUPPORT_KEY] = !codepointOrder_;
  // Write the file atomically, so that a failure while it is written (for
  // example when it is rewritten for an existing index that a text index is
  // added to) does not leave an index that cannot be loaded anymore.
  std::string serialized = configuration.dump();
  qlever::util::writeFileAtomically(onDiskBase_ + CONFIGURATION_FILE,
                                    serialized);
}

// ____________________________________________________________________________
std::string IndexImpl::dateOfIndexBuild() const {
  return dateOfIndexBuild(configurationJson_, onDiskBase_);
}

// ____________________________________________________________________________
std::string IndexImpl::dateOfIndexBuild(const nlohmann::json& configurationJson,
                                        const std::string& onDiskBase) {
  if (configurationJson.contains(DATE_OF_INDEX_BUILD_KEY)) {
    return configurationJson[DATE_OF_INDEX_BUILD_KEY].get<std::string>();
  }
  // For indexes that were built before the build date was recorded in the
  // configuration, fall back to the last modification time of the
  // configuration file, which is written at the end of the index build. We
  // deliberately use `stat` and not `std::filesystem::last_write_time`: the
  // latter returns a time point on the `file_clock`, which cannot be
  // converted portably to a wall-clock time in C++17 (`clock_cast` requires
  // C++20), and `std::filesystem` is not available on all toolchains that
  // QLever targets.
  struct stat fileStat {};
  auto configFilename = onDiskBase + CONFIGURATION_FILE;
  AD_CONTRACT_CHECK(stat(configFilename.c_str(), &fileStat) == 0);
  return formatIndexBuildTime(absl::FromTimeT(fileStat.st_mtime));
}

// ____________________________________________________________________________
size_t IndexImpl::rowsPerBlock(const nlohmann::json& configurationJson) {
  size_t rowsPerBlock = configurationJson.value(INDEX_ROWS_PER_BLOCK_KEY,
                                                DEFAULT_INDEX_ROWS_PER_BLOCK);
  if (rowsPerBlock == 0 || rowsPerBlock > MAX_INDEX_ROWS_PER_BLOCK) {
    throw std::runtime_error{
        absl::StrCat("Invalid value ", rowsPerBlock, " for the key \"",
                     INDEX_ROWS_PER_BLOCK_KEY,
                     "\" in the `meta-data.json`, it must be between 1 and ",
                     MAX_INDEX_ROWS_PER_BLOCK)};
  }
  return rowsPerBlock;
}

// ____________________________________________________________________________
std::string IndexImpl::formatIndexBuildTime(absl::Time time) {
  return absl::FormatTime(DATE_OF_INDEX_BUILD_FORMAT, time,
                          absl::UTCTimeZone());
}

// ___________________________________________________________________________
void IndexImpl::readConfiguration() {
  applyConfiguration(
      fileToJson<nlohmann::json>(onDiskBase_ + CONFIGURATION_FILE));

  // Compute unique ID for this index.
  //
  // TODO: This is a simplistic way. It would be better to incorporate bytes
  // from the index files.
  //
  // NOTE: This is computed here rather than in `applyConfiguration`, because
  // `getKbName` reads from the `PSO` permutation, which is only available on
  // the on-disk load path (`applyConfiguration` is also used when loading from
  // a blob, where no permutations are loaded).
  indexId_ = absl::StrCat("#", getKbName(), ".", numTriples_.normal, ".",
                          numSubjects_.normal, ".", numPredicates_.normal, ".",
                          numObjects_.normal);
}

// ___________________________________________________________________________
std::optional<std::string> IndexImpl::checkIndexFormatVersion(
    const nlohmann::json& configuration) const {
  // NOTE: Only non-throwing accessors of `nlohmann::json` are used below (in
  // particular, `find` simply returns `end()` if `configuration` is not an
  // object).
  auto versionIt = configuration.find("index-format-version");
  if (versionIt == configuration.end()) {
    return std::string{
        "This index was built before versioning was introduced for QLever's "
        "index format. Please rebuild your index using the current version of "
        "QLever."};
  }
  const auto& currentVersion = qlever::indexFormatVersion;
  if (*versionIt == nlohmann::json(currentVersion)) {
    return qlever::checkCriticalSettings(configuration);
  }

  // The version is not the current one. Parse it (without throwing) to check
  // whether it is one of the other loadable versions, or to give a more
  // specific message otherwise.
  auto prNumberIt = versionIt->find("pull-request-number");
  auto dateIt = versionIt->find("date");
  std::optional<DateYearOrDuration> date;
  if (prNumberIt != versionIt->end() && prNumberIt->is_number_unsigned() &&
      dateIt != versionIt->end() && dateIt->is_string()) {
    date = DateYearOrDuration::parseXsdDateGetOptDate(
        dateIt->get_ref<const std::string&>());
  }
  if (!date.has_value()) {
    return absl::StrCat(
        "The index format version stored in the index metadata is malformed: ",
        versionIt->dump(),
        ". Please rebuild your index using the current "
        "version of QLever.");
  }
  qlever::IndexFormatVersion indexFormatVersion{prNumberIt->get<uint64_t>(),
                                                date.value()};
  if (qlever::isLoadableIndexFormatVersion(indexFormatVersion)) {
    return qlever::checkCriticalSettings(configuration);
  }
  auto versionDescription = absl::StrCat(
      "(PR = ", indexFormatVersion.prNumber_,
      ", Date = ", indexFormatVersion.date_.toStringAndType().first, ").");
  if (indexFormatVersion.date_.toBits() > currentVersion.date_.toBits()) {
    return absl::StrCat(
        "The version of QLever you are using is too old for this index. Please "
        "use a version of QLever that is compatible with this index ",
        versionDescription);
  }
  // If the index is in exactly the format that the `qlever-upgrade-index`
  // binary upgrades from, return one dedicated message instead of the generic
  // advice below, so that the upgrade option is not buried among the generic
  // alternatives. That the current version of QLever can load the upgraded
  // index is checked by `convertIndexToCurrentFormat` (and by a unit test).
  using namespace qlever::indexFormatConverter;
  if (indexFormatVersion == sourceVersion) {
    return absl::StrCat(
        "The index format changed on ",
        targetVersion.date_.toStringAndType().first,
        " (PR = ", targetVersion.prNumber_,
        "), but your index uses the previous format\n\nWe do our best "
        "to keep index format changes rare, but sometimes they are "
        "unavoidable. Either use an older version of QLever, or rebuild "
        "the index from scratch with the version of QLever you are "
        "currently using, or upgrade your index with the following "
        "command. Upgrading your index is more than 10 times faster "
        "than rebuilding it from scratch, and the old index is "
        "preserved in a subdirectory of your index directory in case "
        "something goes wrong.\n\nqlever upgrade-index ",
        std::string(onDiskBase_.size(), ' '),
        "   (if you use the qlever CLI)\n", "qlever-upgrade-index ",
        onDiskBase_, "   (if the qlever-* binaries are in your PATH)\n");
  }
  return absl::StrCat(
      "The index is too old for this version of QLever. Either rebuild the "
      "index from scratch with the version of QLever you are currently using, "
      "or use an older version of QLever that is compatible with this index ",
      versionDescription);
}

// ___________________________________________________________________________
void IndexImpl::applyGeoPointEncoding() {
  // Determine the encoding of the index. An index in the format that predates
  // the entry for the encoding always uses `LatMajor`. Throw if an index in
  // the current format has no entry (its points could then not be decoded
  // reliably).
  const std::string key{ad_utility::GEO_POINT_ENCODING_KEY};
  auto version = static_cast<qlever::IndexFormatVersion>(
      configurationJson_["index-format-version"]);
  auto encoding = ad_utility::GeoPointEncoding::LatMajor;
  if (version != qlever::indexFormatVersionWithLatMajorGeoPoints) {
    if (!configurationJson_.contains(key)) {
      throw std::runtime_error{absl::StrCat(
          "The configuration of the index (\"", onDiskBase_, CONFIGURATION_FILE,
          "\") has no entry \"", key,
          "\", which every index in the current format has; please rebuild "
          "the index")};
    }
    encoding = configurationJson_[key].get<ad_utility::GeoPointEncoding>();
  }

  // Use that encoding for all points of this process.
  GeoPoint::setEncoding(encoding);
  geoPointEncodingOfLoadedIndex_ = encoding;
}

// ___________________________________________________________________________
void IndexImpl::setVocabularyOrder(nlohmann::json& configuration,
                                   bool legacyOrder,
                                   bool collationForLanguageTags) {
  const auto& setting = qlever::vocabularyOrderSetting;
  AD_CONTRACT_CHECK(!(legacyOrder && collationForLanguageTags));
  qlever::setCriticalSetting(configuration, setting,
                             legacyOrder ? setting.legacyValue_
                             : collationForLanguageTags
                                 ? "collation-for-language-tags"
                                 : "codepoint");
}

// ___________________________________________________________________________
bool IndexImpl::codepointOrderForBuilding(bool codepointOrder,
                                          bool binaryHasIcu) {
  return codepointOrder || !binaryHasIcu;
}

// ___________________________________________________________________________
bool IndexImpl::codepointOrderForLoading(const nlohmann::json& configuration,
                                         bool binaryHasIcu) {
  // An index is sorted either by ICU collation or by codepoints (the latter
  // if it was built without ICU, or with another order than the legacy one).
  // Indexes built before this was recorded were always sorted by ICU
  // collation, hence the default of `true`. A binary with ICU can use both
  // orders, a binary without ICU only the codepoint order.
  bool indexHasIcuSupport = configuration.value(HAS_ICU_SUPPORT_KEY, true);
  if (indexHasIcuSupport && !binaryHasIcu) {
    throw std::runtime_error{
        "This index was built with ICU (Unicode) support, but the QLever "
        "binary you are using was built without it. The index is sorted by "
        "the ICU collation, which a binary without ICU cannot reproduce. "
        "Please rebuild the index or use a QLever binary with ICU support."};
  }
  return !indexHasIcuSupport;
}

// _____________________________________________________________________________
void IndexImpl::applyConfiguration(const nlohmann::json& configuration) {
  configurationJson_ = configuration;
  if (configurationJson_.find("git-hash") != configurationJson_.end()) {
    AD_LOG_INFO << "The git hash used to build this index was "
                << configurationJson_["git-hash"] << std::endl;
  } else {
    AD_LOG_INFO
        << "The index was built before git commit hashes were stored in "
           "the index meta data"
        << std::endl;
  }

  if (auto error = checkIndexFormatVersion(configurationJson_);
      error.has_value()) {
    throw std::runtime_error{std::move(error).value()};
  }

  applyGeoPointEncoding();

  codepointOrder_ =
      codepointOrderForLoading(configurationJson_, ad_utility::useICUDefault);
  if (codepointOrder_) {
    AD_LOG_INFO << "The vocabulary of this index is sorted by Unicode "
                   "codepoints"
                << std::endl;
  }

  // Indexes built without `setVocabularyOrderForIndexBuilding` (and all indexes
  // from before the setting existed) have the legacy order of the vocabulary
  // (see `legacyVocabularyOrder_`). The value was already checked by
  // `checkIndexFormatVersion` above.
  auto vocabularyOrder = qlever::getCriticalSetting(
      configurationJson_, qlever::vocabularyOrderSetting);
  legacyVocabularyOrder_ =
      vocabularyOrder == qlever::vocabularyOrderSetting.legacyValue_;
  collationForLanguageTags_ = vocabularyOrder == "collation-for-language-tags";
  AD_CORRECTNESS_CHECK(
      legacyVocabularyOrder_ || codepointOrder_ != collationForLanguageTags_,
      "An index with `vocabulary-order: codepoint` must have "
      "`has-icu-support: false`, and one with `vocabulary-order: "
      "collation-for-language-tags` must have `has-icu-support: true`");

  if (configurationJson_.find("prefixes-external") !=
      configurationJson_.end()) {
    vocab_.initializeExternalizePrefixes(
        configurationJson_["prefixes-external"]);
  }

  if (configurationJson_.count("ignore-case")) {
    AD_LOG_ERROR << ERROR_IGNORE_CASE_UNSUPPORTED << '\n';
    throw std::runtime_error("Deprecated key \"ignore-case\" in index build");
  }

  if (configurationJson_.count("locale")) {
    std::string lang{configurationJson_["locale"]["language"]};
    std::string country{configurationJson_["locale"]["country"]};
    bool ignorePunctuation{configurationJson_["locale"]["ignore-punctuation"]};
    LocaleConfig localeConfig{lang,
                              country,
                              ignorePunctuation,
                              codepointOrder_,
                              legacyVocabularyOrder_,
                              collationForLanguageTags_};
    vocab_.setLocale(localeConfig);
    textVocab_.setLocale(localeConfig);
  } else {
    AD_LOG_ERROR
        << "Key \"locale\" is missing in the metadata. This is probably "
           "an old index build that is no longer supported by QLever. "
           "Please rebuild your index\n";
    throw std::runtime_error(
        "Missing required key \"locale\" in index build's metadata");
  }

  if (configurationJson_.find("languages-internal") !=
      configurationJson_.end()) {
    vocab_.initializeInternalizedLangs(
        configurationJson_["languages-internal"]);
  }

  auto loadDataMember = [this](std::string_view key, auto& target,
                               std::optional<ql::type_identity_t<
                                   std::decay_t<decltype(target)>>>
                                   defaultValue = std::nullopt) {
    using Target = std::decay_t<decltype(target)>;
    auto it = configurationJson_.find(key);
    if (it == configurationJson_.end()) {
      if (defaultValue.has_value()) {
        target = std::move(defaultValue.value());
      } else {
        throw std::runtime_error{absl::StrCat(
            "The required key \"", key,
            "\" was not found in the `meta-data.json`. Most likely this index "
            "was built with an older version of QLever and should be rebuilt")};
      }
    } else {
      target = it->get<Target>();
    }
  };

  loadDataMember("git-hash", gitShortHash_);
  // Read the permutations of the index from the key `permutations`. Older
  // indexes do not have it, they only store whether they have all six
  // permutations or only PSO and POS.
  if (auto it = configurationJson_.find("permutations");
      it != configurationJson_.end()) {
    permutationsAvailableOnDisk_ =
        ::ranges::to_vector(it->get<std::vector<std::string>>() |
                            ql::views::transform([](const std::string& name) {
                              return Permutation::fromString(name);
                            }));
  } else {
    bool hasAllPermutations = true;
    loadDataMember("has-all-permutations", hasAllPermutations, true);
    permutationsAvailableOnDisk_ =
        hasAllPermutations
            ? ::ranges::to_vector(Permutation::PERMUTATIONS_WITHOUT_GRAPH)
            : ::ranges::to_vector(Permutation::PSO_AND_POS);
  }
  AD_CORRECTNESS_CHECK(
      Permutation::containsPsoAndPos(permutationsAvailableOnDisk_), [this]() {
        return absl::StrCat(
            "The configuration of the index is corrupt: every index has the "
            "PSO and POS permutations, but its key `permutations` only "
            "contains ",
            absl::StrJoin(Permutation::toStrings(permutationsAvailableOnDisk_),
                          ", "));
      });
  loadDataMember("num-predicates", numPredicates_);
  // These might be missing if there are only two permutations.
  loadDataMember("num-subjects", numSubjects_, NumNormalAndInternal{});
  loadDataMember("num-objects", numObjects_, NumNormalAndInternal{});
  loadDataMember("num-triples", numTriples_, NumNormalAndInternal{});
  loadDataMember("num-non-literals-text-index", nofNonLiteralsInTextIndex_, 0);
  loadDataMember("text-scoring-metric", textScoringMetric_,
                 TextScoringMetric::EXPLICIT);
  loadDataMember("b-and-k-parameter-for-text-scoring",
                 bAndKParamForTextScoring_, std::make_pair(0.75, 1.75));

  ad_utility::VocabularyType vocabType(
      ad_utility::VocabularyType::Enum::OnDiskCompressed);
  loadDataMember("vocabulary-type", vocabType, vocabType);
  vocab_.resetToType(vocabType);

  // Whether the geo vocabulary of this index has a geometry store, so that the
  // writers of a rebuild (see `IndexRebuilder`) build one as well (an index
  // built before this key existed has none).
  bool buildGeometryStore = false;
  loadDataMember("build-geometry-store", buildGeometryStore, false);
  vocab_.setBuildGeometryStore(buildGeometryStore);

  // The normalization of the words of the `ql:has-word` triples of this index
  // (an index built before this key existed uses `Lowercase`).
  loadDataMember(ad_utility::HAS_WORD_NORMALIZATION_KEY, hasWordNormalization_,
                 ad_utility::HasWordNormalization::Lowercase);

  // Whether this index has `ql:has-word` triples (an index built before this
  // key existed is treated as having none).
  loadDataMember(ad_utility::ADD_HAS_WORD_TRIPLES_KEY, addHasWordTriples_,
                 false);

  // The predicates to which the `ql:has-word` triples of this index are
  // restricted. They were stored sorted and without duplicates.
  //
  // NOTE: `std::greater_equal` finds the first pair that is not strictly
  // increasing, so the check covers both the sortedness (needed for the binary
  // search in `hasWordTriplesForPredicate`) and the uniqueness.
  loadDataMember(ad_utility::HAS_WORD_RESTRICT_PREDICATES_KEY,
                 hasWordRestrictPredicates_, std::vector<std::string>{});
  AD_CORRECTNESS_CHECK(ql::ranges::adjacent_find(hasWordRestrictPredicates_,
                                                 std::greater_equal<>{}) ==
                       hasWordRestrictPredicates_.end());

  // The block size with which the permutations of this index were written. It
  // is needed when further permutations of this index are written later on (a
  // materialized view, for example), so that all permutations of an index have
  // the same block size. Indexes that were built before this key existed were
  // built with the default.
  rowsPerBlock_ = rowsPerBlock(configurationJson_);

  // The geo cell grid of the geo vocabulary, if the index was built with one
  // (see `GeoCellGrid`). The vocabulary needs it before it is opened, because
  // the grid determines how its indices are composed.
  uint64_t geoCellGridLevel = 0;
  loadDataMember("geo-cell-grid-level", geoCellGridLevel, geoCellGridLevel);
  if (geoCellGridLevel > 0) {
    if (geoCellGridLevel > std::numeric_limits<uint8_t>::max()) {
      throw std::runtime_error{absl::StrCat(
          "Invalid value ", geoCellGridLevel,
          " for the key \"geo-cell-grid-level\" in the `meta-data.json`")};
    }
    ad_utility::GeoCellGridScheme geoCellGridScheme =
        ad_utility::GeoCellGridScheme::Flat;
    loadDataMember("geo-cell-grid-scheme", geoCellGridScheme,
                   geoCellGridScheme);
    vocab_.setGeoCellGrid(ad_utility::GeoCellGrid{
        static_cast<uint8_t>(geoCellGridLevel), geoCellGridScheme});
    // Setting the grid is a no-op for a vocabulary type without a
    // `GeoVocabulary` that could hold it.
    if (!vocab_.getGeoCellGrid().has_value()) {
      throw std::runtime_error{
          "A geo cell grid requires the vocabulary type "
          "`on-disk-compressed-geo-split`"};
    }
  }

  // Initialize BlankNodeManager
  uint64_t numBlankNodesTotal;
  loadDataMember(BLANK_NODE_ALLOCATION_START, numBlankNodesTotal);
  blankNodeManager_ =
      std::make_unique<ad_utility::BlankNodeManager>(numBlankNodesTotal);

  auto encodedIriManager = std::make_shared<EncodedIriManager>();
  loadDataMember("encoded-iri-prefixes", *encodedIriManager,
                 EncodedIriManager{});
  encodedIriManager_ = std::move(encodedIriManager);
  loadDataMember("graphNameManager", graphNameManager_,
                 GraphNameManager(std::string(QLEVER_NEW_GRAPH_PREFIX), 1));
}

// _____________________________________________________________________________
ad_utility::HashMap<std::string, size_t> IndexImpl::computeHasWordFrequencies(
    std::string_view content) const {
  // With `LowercaseNoAccents`, remove the accents before the tokenization
  // (combining marks are not alphanumeric and would otherwise split words).
  // `contentWithoutAccents` owns the result, so that `content` stays valid
  // during the tokenization.
  std::string contentWithoutAccents;
  if (hasWordNormalization_ ==
      ad_utility::HasWordNormalization::LowercaseNoAccents) {
    contentWithoutAccents = ad_utility::removeAccentsUtf8(content);
    content = contentWithoutAccents;
  }

  // Count the occurrences of each normalized word.
  ad_utility::HashMap<std::string, size_t> wordFrequencies;
  for (auto&& word :
       tokenizeAndNormalizeText(content, vocab_.getLocaleManager())) {
    ++wordFrequencies[std::move(word)];
  }
  return wordFrequencies;
}

// ___________________________________________________________________________
PossiblyExternalizedTripleComponent IndexImpl::prepareTripleComponent(
    TripleComponent component, size_t position) const {
  // An IRI is either stored as such or, if it matches one of the prefixes for
  // encoded IRIs, already encoded as an `Id` by the parser.
  const bool isIri = component.isIri() ||
                     (component.isId() &&
                      component.getId().getDatatype() == Datatype::EncodedVal);
  if (position == 0) {
    // The message is a callable, so that it is only built if the check fails.
    AD_CORRECTNESS_CHECK(isIri || component.isBlankNode(),
                         "The subject of a triple must be an IRI or a blank "
                         "node, but is ",
                         [&component] { return component.toString(); });
  } else if (position == 1) {
    AD_CORRECTNESS_CHECK(isIri,
                         "The predicate of a triple must be an IRI, "
                         "but is ",
                         [&component] { return component.toString(); });
  }
  if (auto id = toValueIdIfNotString(component, &encodedIriManager())) {
    return {TripleComponent{*id}, false};
  }
  const bool isExternal =
      vocab_.shouldBeExternalized(toRdfLiteralView(component).value());
  return {std::move(component), isExternal};
}

// ___________________________________________________________________________
std::array<PossiblyExternalizedTripleComponent, 3>
IndexImpl::extractTripleTermComponents(TurtleTriple& triple) const {
  AD_CONTRACT_CHECK(triple.object_.isTripleTerm());
  // Return the IRI `component` as a string, or `std::nullopt` if it is not an
  // IRI. The parser may already have encoded an IRI as an `Id`.
  auto iriString =
      [this](const TripleComponent& component) -> std::optional<std::string> {
    if (component.isIri()) {
      return component.getIri().toStringRepresentation();
    }
    if (component.isId() &&
        component.getId().getDatatype() == Datatype::EncodedVal) {
      return encodedIriManager().toString(component.getId());
    }
    return std::nullopt;
  };
  const auto& term = triple.object_.getTripleTerm();
  // The parser accepts a nested triple term as the object of a triple term,
  // but indexing it is not supported yet.
  // TODO<Prashanth0703> Assign the IDs of inner triple terms before those of
  // the outer ones to support nested triple terms.
  if (term.object().isTripleTerm()) {
    throw std::runtime_error{absl::StrCat(
        "QLever currently doesn't support nested RDF 1.2 triple terms (triple "
        "terms which are the objects of other triple terms), but the object "
        "of a triple term referenced by ",
        iriString(triple.subject_).value_or("a blank node"),
        " is a nested triple term")};
  }
  // The positions of the subject and the predicate are checked by
  // `prepareTripleComponent`, just like for an ordinary triple.
  // A literal object has been parsed and is prepared exactly like the
  // literal object of an ordinary triple, so it gets the same ID. For
  // example, `"01"^^xsd:integer` and `"1"^^xsd:integer` give the same
  // component and hence the same triple term.
  std::array<PossiblyExternalizedTripleComponent, 3> result{
      prepareTripleComponent(term.subject(), 0),
      prepareTripleComponent(term.predicate(), 1),
      prepareTripleComponent(term.object(), 2)};

  // The triple-term node is only assigned after the vocabulary merge (see
  // `appendTripleTermOccurrenceRows` in `IndexBuilderTypes.h`).
  triple.object_ = TripleComponent{TRIPLE_TERM_OCCURRENCE_MARKER};
  return result;
}

// ___________________________________________________________________________
ProcessedTriple IndexImpl::processTriple(TurtleTriple&& triple) const {
  ProcessedTriple result;
  // Store the language tag of the `object` if it is a literal that has one.
  auto addLangtagIfPresent = [&result](const TripleComponent& object) {
    if (object.isLiteral() && object.getLiteral().hasLanguageTag()) {
      result.langtag_ = std::string(object.getLiteral().getLanguageTag());
    }
  };
  if (triple.object_.isTripleTerm()) {
    // The language tag of a literal object of the triple term is needed for
    // its `ql:langtag` triple (see `mapTripleToIds`).
    addLangtagIfPresent(triple.object_.getTripleTerm().object());
    result.tripleTermComponents_ = extractTripleTermComponents(triple);
  }
  auto& resultTriple = result.triple_;
  if (triple.object_.isLiteral()) {
    addLangtagIfPresent(triple.object_);
    const auto& lit = triple.object_.getLiteral();
    // Return the predicate as a string. The predicate is an `Id` if the parser
    // has encoded it, see `EncodedIriManager`. In this case,
    // `decodedPredicate` owns its string, so that the result is a reference in
    // both cases (no copy of the IRI).
    std::string decodedPredicate;
    auto getPredicate = [this, &predicate = triple.predicate_,
                         &decodedPredicate]() -> const std::string& {
      return predicate.isIri()
                 ? predicate.getIri().toStringRepresentation()
                 : (decodedPredicate =
                        encodedIriManager().toString(predicate.getId()));
    };

    // Extract the words of the literal for the `ql:has-word` triples and count
    // their term frequencies (only if the predicate is one of the
    // `hasWordRestrictPredicates_`, or none are set).
    if (addHasWordTriples_ && hasWordTriplesForPredicate(getPredicate)) {
      result.wordFrequencies_ = computeHasWordFrequencies(lit.getContent());
    }
  }

  // If we ever add additional elements to the triples then we have to change
  // this position.
  static_assert(NumColumnsIndexBuilding == 4,
                "This place probably has to be changed when additional payload "
                "columns are added to the index");
  resultTriple = {prepareTripleComponent(std::move(triple.subject_), 0),
                  prepareTripleComponent(std::move(triple.predicate_), 1),
                  prepareTripleComponent(std::move(triple.object_), 2),
                  prepareTripleComponent(std::move(triple.graphIri_), 3)};
  return result;
}

// ___________________________________________________________________________
void IndexImpl::readIndexBuilderSettings() {
  // A copy, because `operator[]` below is not allowed on a `const` JSON for a
  // missing key. If there are no settings, then default values are used.
  nlohmann::json j = settingsJson_;

  if (j.find("prefixes-external") != j.end()) {
    vocab_.initializeExternalizePrefixes(j["prefixes-external"]);
    configurationJson_["prefixes-external"] = j["prefixes-external"];
  }

  if (j.count("ignore-case")) {
    AD_LOG_ERROR << ERROR_IGNORE_CASE_UNSUPPORTED << '\n';
    throw std::runtime_error("Deprecated key \"ignore-case\" in settings JSON");
  }

  /**
   * ICU uses two separate arguments for each Locale, the language ("en" or
   * "fr"...) and the country ("GB", "CA"...). The encoding has to be known at
   * compile time for ICU and will always be UTF-8 so it is not part of the
   * locale setting.
   */

  {
    std::string lang{LOCALE_DEFAULT_LANG};
    std::string country{LOCALE_DEFAULT_COUNTRY};
    bool ignorePunctuation = LOCALE_DEFAULT_IGNORE_PUNCTUATION;
    if (j.count("locale")) {
      lang = std::string{j["locale"]["language"]};
      country = std::string{j["locale"]["country"]};
      ignorePunctuation = bool{j["locale"]["ignore-punctuation"]};
    } else {
      AD_LOG_INFO << "Locale was not specified in the settings, default is "
                     "en_US"
                  << std::endl;
    }
    AD_LOG_INFO << "You specified \"locale = " << lang << "_" << country
                << "\" " << "and \"ignore-punctuation = " << ignorePunctuation
                << "\"" << std::endl;

    if (lang != LOCALE_DEFAULT_LANG || country != LOCALE_DEFAULT_COUNTRY) {
      AD_LOG_WARN
          << "You are using a locale other than the default "
          << LOCALE_DEFAULT_LANG << "_" << LOCALE_DEFAULT_COUNTRY
          << ". Other locales are not tested by the QLever team.\n\t"
          << "In particular, prefix filters (`STRSTARTS` or `REGEX` with "
             "`^`) may miss matching values for some of them.\n\t"
          << "When you report a bug, please mention the locale. Note that "
             "changing the locale requires a complete rebuild of the index."
          << std::endl;
    }
    bool codepointOrderRequested = vocabularyOrderForIndexBuilding_ ==
                                   ad_utility::VocabularyOrder::Codepoint;
    codepointOrder_ = codepointOrderForBuilding(codepointOrderRequested,
                                                ad_utility::useICUDefault);
    if (codepointOrder_) {
      AD_LOG_INFO << "The vocabulary will be sorted by Unicode codepoints, "
                     "the locale is only used for the conversion to lowercase"
                  << std::endl;
    }
    // Only an index for which the codepoint order was requested gets the
    // new order. In particular, an index built without ICU and without that
    // request is sorted by codepoints in the legacy way, so that older
    // versions of QLever without ICU still load it correctly.
    collationForLanguageTags_ =
        vocabularyOrderForIndexBuilding_ ==
        ad_utility::VocabularyOrder::CollationForLanguageTags;
    if (collationForLanguageTags_ && !ad_utility::useICUDefault) {
      throw std::runtime_error{
          "The vocabulary order `collation-for-language-tags` needs a QLever "
          "binary with ICU support"};
    }
    legacyVocabularyOrder_ =
        vocabularyOrderForIndexBuilding_ == ad_utility::VocabularyOrder::Legacy;
    LocaleConfig localeConfig{lang,
                              country,
                              ignorePunctuation,
                              codepointOrder_,
                              legacyVocabularyOrder_,
                              collationForLanguageTags_};
    vocab_.setLocale(localeConfig);
    textVocab_.setLocale(localeConfig);
    configurationJson_["locale"]["language"] = lang;
    configurationJson_["locale"]["country"] = country;
    configurationJson_["locale"]["ignore-punctuation"] = ignorePunctuation;
    // Also store this in the configuration (and not only when it is written
    // by `writeConfiguration`), because the configuration is also used
    // directly, for example, as the metadata of a blob.
    configurationJson_[HAS_ICU_SUPPORT_KEY] = !codepointOrder_;
    setVocabularyOrder(configurationJson_, legacyVocabularyOrder_,
                       collationForLanguageTags_);
  }

  if (j.find("languages-internal") != j.end()) {
    vocab_.initializeInternalizedLangs(j["languages-internal"]);
    configurationJson_["languages-internal"] = j["languages-internal"];
  }
  if (j.count("ascii-prefixes-only")) {
    onlyAsciiTurtlePrefixes_ = static_cast<bool>(j["ascii-prefixes-only"]);
  }
  if (onlyAsciiTurtlePrefixes_) {
    AD_LOG_INFO << WARNING_ASCII_ONLY_PREFIXES << std::endl;
  }

  if (j.count("parallel-parsing")) {
    useParallelParser_ = static_cast<bool>(j["parallel-parsing"]);
  }
  if (useParallelParser_.value_or(false)) {
    AD_LOG_INFO << WARNING_PARALLEL_PARSING << std::endl;
  }

  if (j.count("num-triples-per-batch")) {
    numTriplesPerBatch_ = size_t{j["num-triples-per-batch"]};
    AD_LOG_INFO
        << "You specified \"num-triples-per-batch = " << numTriplesPerBatch_
        << "\", choose a lower value if the index builder runs out of memory"
        << std::endl;
  }

  std::string overflowingIntegersThrow = "overflowing-integers-throw";
  std::string overflowingIntegersBecomeDoubles =
      "overflowing-integers-become-doubles";
  std::string allIntegersBecomeDoubles = "all-integers-become-doubles";
  std::vector<std::string_view> allModes{overflowingIntegersThrow,
                                         overflowingIntegersBecomeDoubles,
                                         allIntegersBecomeDoubles};
  std::string key = "parser-integer-overflow-behavior";
  if (j.count(key)) {
    auto value = static_cast<std::string>(j[key]);
    if (value == overflowingIntegersThrow) {
      AD_LOG_INFO << "Integers that cannot be represented by QLever will throw "
                     "an exception"
                  << std::endl;
      turtleParserIntegerOverflowBehavior_ =
          TurtleParserIntegerOverflowBehavior::Error;
    } else if (value == overflowingIntegersBecomeDoubles) {
      AD_LOG_INFO << "Integers that cannot be represented by QLever will be "
                     "converted to doubles"
                  << std::endl;
      turtleParserIntegerOverflowBehavior_ =
          TurtleParserIntegerOverflowBehavior::OverflowingToDouble;
    } else if (value == allIntegersBecomeDoubles) {
      AD_LOG_INFO << "All integers will be converted to doubles" << std::endl;
      turtleParserIntegerOverflowBehavior_ =
          TurtleParserIntegerOverflowBehavior::AllToDouble;
    } else {
      AD_CONTRACT_CHECK(ql::ranges::find(allModes, value) == allModes.end());
      AD_LOG_ERROR << "Invalid value for " << key << std::endl;
      AD_LOG_INFO << "The currently supported values are "
                  << absl::StrJoin(allModes, ",") << std::endl;
    }
  } else {
    turtleParserIntegerOverflowBehavior_ =
        TurtleParserIntegerOverflowBehavior::Error;
    AD_LOG_INFO << "By default, integers that cannot be represented by QLever "
                   "will throw an "
                   "exception"
                << std::endl;
  }
}

// ___________________________________________________________________________
void IndexImpl::writePartialVocabulary(
    size_t partialVocabIdx, const ItemMapAndBuffer& items,
    std::vector<std::array<Id, NumColumnsIndexBuilding>>& localIds) const {
  using namespace ad_utility::vocabulary_merger;
  AD_LOG_DEBUG
      << "Triples processed, also counting internal triples added by QLever: "
      << localIds.size() << std::endl;
  std::string partialFilename =
      partialVocabularyWordsFilename(onDiskBase_, partialVocabIdx);

  auto vec = [&]() {
    ad_utility::TimeBlockAndLog l{"vocab map to vector"};
    return vocabMapsToVector(items);
  }();
  {
    ad_utility::TimeBlockAndLog l{"sorting by unicode order"};
    // This sort is single-threaded because this function runs on the shared
    // thread pool of `buildPartialVocabularies`, which already keeps all cores
    // busy. The sort uses `pdqsort` because it is about 10% faster than
    // `ql::ranges::sort` here (measured on DBLP).
    boost::sort::pdqsort(
        vec.begin(), vec.end(),
        [&c = vocab_.getCaseComparator()](const auto& a, const auto& b) {
          return c.isLessInTotalWithExternalFlag(
              a.word_, a.indexAndFlag_.isExternal(), b.word_,
              b.indexAndFlag_.isExternal());
        });
  }
  auto mapping = [&]() {
    ad_utility::TimeBlockAndLog l{"creating internal mapping"};
    return createInternalMapping(vec);
  }();
  AD_LOG_TRACE << "Finished creating of Mapping vocabulary" << std::endl;
  // since now adjacent duplicates also have the same Ids, it suffices to
  // compare those
  {
    ad_utility::TimeBlockAndLog l{"removing duplicates from the input"};
    vec.erase(std::unique(vec.begin(), vec.end(),
                          [](const auto& a, const auto& b) {
                            return a.indexAndFlag_.index() ==
                                   b.indexAndFlag_.index();
                          }),
              vec.end());
  }
  {
    ad_utility::TimeBlockAndLog l{"writing to file"};
    writeMappedIdsToFile(localIds, mapping,
                         unsortedTriplesFilename(onDiskBase_, partialVocabIdx));
  }
  {
    ad_utility::TimeBlockAndLog l{"write partial vocabulary"};
    writePartialVocabularyToFile(vec, partialFilename);
  }
  AD_LOG_TRACE << "Finished writing the partial vocabulary" << std::endl;
}

// ____________________________________________________________________________
IndexImpl::NumNormalAndInternal IndexImpl::numTriples() const {
  return numTriples_;
}

// ____________________________________________________________________________
const IndexImpl::PermutationPtr& IndexImpl::permutationMember(
    Permutation::Enum p) const {
  using enum Permutation::Enum;
  switch (p) {  // LCOV_EXCL_BR_LINE
    case PSO:
      return pso_;
    case POS:
      return pos_;
    case SPO:
      return spo_;
    case SOP:
      return sop_;
    case OSP:
      return osp_;
    case OPS:
      return ops_;
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

// ____________________________________________________________________________
Permutation& IndexImpl::getPermutation(Permutation::Enum p) {
  // Note: the `const_cast` is fine here, we only access objects, that are
  // actually mutable.
  return const_cast<Permutation&>(
      getPermutationImpl(permutationMember(p), Permutation::toString(p)));
}

// ____________________________________________________________________________
const Permutation& IndexImpl::getPermutation(Permutation::Enum p) const {
  return const_cast<IndexImpl&>(*this).getPermutation(p);
}

// ____________________________________________________________________________
std::shared_ptr<const Permutation> IndexImpl::getPermutationPtr(
    Permutation::Enum p) const {
  const auto& permutationPtr = permutationMember(p);
  // Throw the descriptive exception if the permutation is not loaded.
  getPermutationImpl(permutationPtr, Permutation::toString(p));
  return permutationPtr;
}

// ____________________________________________________________________________
bool IndexImpl::hasPermutation(Permutation::Enum permutation) const {
  const auto& permutationPtr = permutationMember(permutation);
  return permutationPtr != nullptr && permutationPtr->isLoaded();
}

// ____________________________________________________________________________
bool IndexImpl::hasAllPermutations() const {
  return ql::ranges::all_of(Permutation::ALL, [this](auto permutation) {
    return hasPermutation(permutation);
  });
}

// ____________________________________________________________________________
const Permutation* IndexImpl::firstLoadedPermutation(
    const PermutationList& permutations) const {
  for (auto permutation : permutations) {
    if (hasPermutation(permutation)) {
      return &getPermutation(permutation);
    }
  }
  return nullptr;
}

// _____________________________________________________________________________
size_t IndexImpl::numDistinctFirstColumnsOfLoadedPermutations() const {
  std::array<bool, 3> isFirstColumn{};
  for (auto permutation : loadedPermutations()) {
    isFirstColumn.at(Permutation::toKeyOrder(permutation).keys()[0]) = true;
  }
  return static_cast<size_t>(ql::ranges::count(isFirstColumn, true));
}

// ____________________________________________________________________________
const Permutation& IndexImpl::getFirstLoadedPermutation(
    const PermutationList& permutations) const {
  const auto* result = firstLoadedPermutation(permutations);
  if (result == nullptr) {
    throw std::runtime_error{absl::StrCat(
        "None of the permutations ",
        absl::StrJoin(permutations, ", ",
                      [](std::string* out, Permutation::Enum p) {
                        out->append(Permutation::toString(p));
                      }),
        " is loaded, but one of them is required for this operation")};
  }
  return *result;
}

// _____________________________________________________________________________
std::vector<Permutation::Enum> IndexImpl::permutationsToBuild() const {
  auto result = permutationsToBuildOrLoad_.value_or(
      ::ranges::to_vector(Permutation::PERMUTATIONS_WITHOUT_GRAPH));
  AD_CORRECTNESS_CHECK(Permutation::containsPsoAndPos(result));
  return result;
}

// _____________________________________________________________________________
std::vector<Permutation::Enum> IndexImpl::permutationsToLoad() const {
  const auto& toLoad =
      permutationsToBuildOrLoad_.value_or(permutationsAvailableOnDisk_);
  AD_CORRECTNESS_CHECK(Permutation::containsPsoAndPos(toLoad));
  for (auto permutation : toLoad) {
    if (!ad_utility::contains(permutationsAvailableOnDisk_, permutation)) {
      throw std::runtime_error{absl::StrCat(
          "The permutation ", Permutation::toString(permutation),
          " was requested to be loaded, but the index only has the "
          "permutations ",
          absl::StrJoin(Permutation::toStrings(permutationsAvailableOnDisk_),
                        ", "))};
    }
  }
  // Normalize to the order of `Permutation::ALL` and remove duplicates, as
  // documented for `loadedPermutations_`. The `toLoad` can be in any order
  // (e.g. the order of the `permutations` key of the configuration).
  return ::ranges::to_vector(Permutation::ALL |
                             ql::views::filter([&toLoad](auto permutation) {
                               return ad_utility::contains(toLoad, permutation);
                             }));
}

// __________________________________________________________________________
std::optional<Index::NumNormalAndInternal> IndexImpl::numDistinctSubjects()
    const {
  if (firstLoadedPermutation({Permutation::SPO, Permutation::SOP}) == nullptr) {
    return std::nullopt;
  }
  return numSubjects_;
}

// __________________________________________________________________________
std::optional<Index::NumNormalAndInternal> IndexImpl::numDistinctObjects()
    const {
  if (firstLoadedPermutation({Permutation::OSP, Permutation::OPS}) == nullptr) {
    return std::nullopt;
  }
  return numObjects_;
}

// __________________________________________________________________________
Index::NumNormalAndInternal IndexImpl::numDistinctPredicates() const {
  return numPredicates_;
}

// __________________________________________________________________________
Index::NumNormalAndInternal IndexImpl::numDistinctCol0(
    Permutation::Enum permutation) const {
  switch (permutation) {
    case Permutation::SOP:
    case Permutation::SPO:
      return numDistinctSubjects().value();
    case Permutation::OPS:
    case Permutation::OSP:
      return numDistinctObjects().value();
    case Permutation::POS:
    case Permutation::PSO:
      return numDistinctPredicates();
    default:
      AD_FAIL();
  }
}

// ___________________________________________________________________________
RdfsVocabulary::AccessReturnType IndexImpl::indexToString(VocabIndex id) const {
  return vocab_[id];
}

// ___________________________________________________________________________
TextVocabulary::AccessReturnType IndexImpl::indexToString(
    WordVocabIndex id) const {
  return textVocab_[id];
}

// ___________________________________________________________________________
Index::Vocab::PrefixRanges IndexImpl::prefixRanges(
    std::string_view prefix) const {
  // TODO<joka921> Do we need prefix ranges for numbers?
  return vocab_.prefixRanges(prefix);
}

// _____________________________________________________________________________
std::vector<float> IndexImpl::getMultiplicities(
    const TripleComponent& key, const Permutation& permutation,
    const LocatedTriplesState& locatedTriplesState) const {
  if (auto keyId = toValueId(key, *this)) {
    auto meta = permutation.getMetadata(keyId.value(), locatedTriplesState);
    if (meta.has_value()) {
      return {meta.value().getCol1Multiplicity(),
              meta.value().getCol2Multiplicity()};
    }
  }
  return {1.0f, 1.0f};
}

// _____________________________________________________________________________
std::vector<float> IndexImpl::getMultiplicities(
    const Permutation& permutation) const {
  auto numTriples = static_cast<float>(this->numTriples().normal);
  // If the number of distinct subjects (objects) is not known, we
  // (optimistically) assume that they are all distinct.
  auto multiplicity =
      [numTriples](const std::optional<NumNormalAndInternal>& numDistinct) {
        return numDistinct.has_value()
                   ? numTriples / static_cast<float>(numDistinct->normal)
                   : 1.0f;
      };
  std::array multiplicities{
      multiplicity(numDistinctSubjects()),
      numTriples / static_cast<float>(numDistinctPredicates().normal),
      multiplicity(numDistinctObjects())};
  auto permuted = permutation.keyOrder().permuteTriple(multiplicities);
  return {permuted.begin(), permuted.end()};
}

// _____________________________________________________________________________
void IndexImpl::deleteTemporaryFile(const std::string& path) {
  if (!keepTempFiles_) {
    ad_utility::deleteFile(path);
  }
}

// _____________________________________________________________________________
std::string IndexImpl::getPatternFilename() const {
  return absl::StrCat(onDiskBase_, PATTERNS_FILE_SUFFIX);
}

// _____________________________________________________________________________
CPP_template_def(typename Input, typename... NextSorter)(
    requires(sizeof...(NextSorter) <= 1))
void IndexImpl::createPSOAndPOSImpl(size_t numColumns, Input sortedTriples,
                                    bool doWriteConfiguration,
                                    NextSorter&... nextSorter) {
  // NOTE: For a `ChunkwiseInput` the callbacks are invoked concurrently, hence
  // the atomics (which are only accessed once per block).
  std::atomic<size_t> numTriples = 0;
  auto countTriples = [&numTriples](const IdTableStatic<0>& block) {
    numTriples.fetch_add(block.numRows());
  };
  std::atomic<uint64_t> nextAvailableIndex = 1;
  auto newGraphPrefixIdx = [this]() {
    auto prefix = encodedIriManager_->getIndexOfPrefix(QLEVER_NEW_GRAPH_PREFIX);
    AD_CORRECTNESS_CHECK(prefix.has_value());
    return std::move(prefix).value();
  }();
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
  size_t numPredicates =
      createPermutationPair(numColumns, std::move(sortedTriples), *pso_, *pos_,
                            pushToNextSorter(nextSorter)..., countTriples,
                            liftCallback(determineNextAvailableInternalGraph));
  configurationJson_["num-predicates"] =
      NumNormalAndInternal::fromNormal(numPredicates);
  configurationJson_["num-triples"] =
      NumNormalAndInternal::fromNormal(numTriples.load());
  graphNameManager_ = GraphNameManager(std::string(QLEVER_NEW_GRAPH_PREFIX),
                                       nextAvailableIndex.load());
  configurationJson_["graphNameManager"] = graphNameManager_;
  if (doWriteConfiguration) {
    writeConfiguration();
  }
}

// _____________________________________________________________________________
CPP_template_def(typename Input, typename... NextSorter)(
    requires(sizeof...(NextSorter) <= 1))
void IndexImpl::createPSOAndPOS(size_t numColumns, Input sortedTriples,
                                NextSorter&... nextSorter) {
  createPSOAndPOSImpl(numColumns, std::move(sortedTriples), true,
                      nextSorter...);
}

// _____________________________________________________________________________
CPP_template_def(typename Input, typename... NextSorter)(
    requires(sizeof...(NextSorter) <= 1))
std::optional<PatternCreator::TripleSorter> IndexImpl::createSPOAndSOP(
    size_t numColumns, Input sortedTriples, NextSorter&... nextSorter) {
  std::optional<PatternCreator::TripleSorter> result;
  if (usePatterns_) {
    // The pattern creation needs the triples in order.
    AD_CORRECTNESS_CHECK(
        (!ad_utility::isInstantiation<Input, ChunkwiseInput>),
        "The patterns can't be built while the SPO and SOP permutations are "
        "written chunkwise");
    // We will return the next sorter.
    AD_CORRECTNESS_CHECK(sizeof...(nextSorter) == 0);
    // For now (especially for testing) We build the new pattern format as well
    // as the old one to see that they match.
    PatternCreator patternCreator{
        getPatternFilename(), idOfHasPatternDuringIndexBuilding_.value(),
        memoryLimitIndexBuilding() / NUM_EXTERNAL_SORTERS_AT_SAME_TIME};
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
    size_t numSubjects =
        createPermutationPair(numColumns, std::move(sortedTriples), *spo_,
                              *sop_, pushTriplesToPatterns);
    patternCreator.finish();
    configurationJson_["num-subjects"] =
        NumNormalAndInternal::fromNormal(numSubjects);
    writeConfiguration();
    result = std::move(patternCreator).getTripleSorter();
  } else {
    AD_CORRECTNESS_CHECK(sizeof...(nextSorter) == 1);
    size_t numSubjects =
        createPermutationPair(numColumns, std::move(sortedTriples), *spo_,
                              *sop_, pushToNextSorter(nextSorter)...);
    configurationJson_["num-subjects"] =
        NumNormalAndInternal::fromNormal(numSubjects);
    writeConfiguration();
  }
  return result;
}

// _____________________________________________________________________________
CPP_template_def(typename Input, typename... NextSorter)(
    requires(sizeof...(NextSorter) <= 1))
void IndexImpl::createOSPAndOPS(size_t numColumns, Input sortedTriples,
                                NextSorter&... nextSorter) {
  // For the last pair of permutations we don't need a next sorter, so we
  // have no fourth argument.
  size_t numObjects =
      createPermutationPair(numColumns, std::move(sortedTriples), *osp_, *ops_,
                            pushToNextSorter(nextSorter)...);
  configurationJson_["num-objects"] =
      NumNormalAndInternal::fromNormal(numObjects);
  writeConfiguration();
}

// _____________________________________________________________________________
template <typename Comparator, size_t I, bool returnPtr>
auto IndexImpl::makeSorterImpl(
    std::string_view permutationName,
    std::optional<ad_utility::MemorySize> memory) const {
  using Sorter = ExternalSorter<Comparator, I>;
  auto apply = [](auto&&... args) {
    if constexpr (returnPtr) {
      return std::make_unique<Sorter>(AD_FWD(args)...);
    } else {
      return Sorter{AD_FWD(args)...};
    }
  };
  return apply(absl::StrCat(onDiskBase_, ".", permutationName, "-sorter.dat"),
               memory.value_or(memoryLimitIndexBuilding() /
                               NUM_EXTERNAL_SORTERS_AT_SAME_TIME),
               allocator_);
}

// _____________________________________________________________________________
template <typename Comparator, size_t I>
ExternalSorter<Comparator, I> IndexImpl::makeSorter(
    std::string_view permutationName) const {
  return makeSorterImpl<Comparator, I, false>(permutationName);
}
// _____________________________________________________________________________
template <typename Comparator, size_t I>
std::unique_ptr<ExternalSorter<Comparator, I>> IndexImpl::makeSorterPtr(
    std::string_view permutationName,
    std::optional<ad_utility::MemorySize> memory) const {
  return makeSorterImpl<Comparator, I, true>(permutationName, memory);
}

// _____________________________________________________________________________
ad_utility::BlankNodeManager* IndexImpl::getBlankNodeManager() const {
  AD_CONTRACT_CHECK(blankNodeManager_);
  return blankNodeManager_.get();
}

// _____________________________________________________________________________
void IndexImpl::setPrefixesForEncodedValues(
    std::vector<std::string> prefixesWithoutAngleBrackets,
    std::vector<encodedIri::Pattern> patterns) {
  encodedIriManager_ = std::make_shared<const EncodedIriManager>(
      std::move(prefixesWithoutAngleBrackets), std::move(patterns));
}

// _____________________________________________________________________________
void IndexImpl::setHasWordRestrictPredicates(
    const std::vector<std::string>& predicates) {
  // Validate the predicates (which throws for an invalid one, before anything
  // is changed).
  std::vector<std::string> validated;
  for (const std::string& predicate : predicates) {
    validated.push_back(
        ad_utility::triple_component::Iri::fromIrirefValidated(predicate)
            .toStringRepresentation());
  }

  // Sort them (for the binary search in `hasWordTriplesForPredicate`) and
  // remove duplicates (the stored predicates are checked to be strictly
  // increasing when they are loaded, see `applyConfiguration`).
  ql::ranges::sort(validated);
  validated.erase(std::unique(validated.begin(), validated.end()),
                  validated.end());
  hasWordRestrictPredicates_ = std::move(validated);
}

// _____________________________________________________________________________
void IndexImpl::setBlankNodeIriRegexes(
    std::vector<std::string> blankNodeIriRegexes) {
  ql::ranges::for_each(blankNodeIriRegexes, [](const std::string& regex) {
    // The regexes are matched against the full IRI text (including the angle
    // brackets), so each of them has to describe an IRI and must therefore
    // start with `<`.
    if (!ql::starts_with(regex, '<')) {
      throw std::runtime_error{absl::StrCat(
          "A regex for treating IRIs as blank nodes has to match a full "
          "IRI and must therefore start with `<`, but got: ",
          regex)};
    }
  });
  // The compilation of the regexes (which also reports those that are not valid
  // regular expressions) is done by `ad_utility::RegexSet`.
  blankNodeIriRegexes_ =
      ad_utility::RegexSet{std::move(blankNodeIriRegexes),
                           "passed to `--iri-as-blank-node-regexes`"};
}

// _____________________________________________________________________________
void IndexImpl::writePatternsToFile() const {
  PatternStatistics statistics;
  statistics.numDistinctSubjectPredicatePairs_ =
      numDistinctSubjectPredicatePairs_;
  statistics.avgNumDistinctSubjectsPerPredicate_ =
      avgNumDistinctSubjectsPerPredicate_;
  statistics.avgNumDistinctPredicatesPerSubject_ =
      avgNumDistinctPredicatesPerSubject_;
  PatternCreator::writePatternsToFile(getPatternFilename(), patterns_,
                                      statistics);
}

// _____________________________________________________________________________
void IndexImpl::loadConfigFromOldIndex(const std::string& newName,
                                       const IndexImpl& other,
                                       const nlohmann::json& newStats) {
  // Copy the relevant information from an existing index to rebuild the new
  // index and write a fresh configuration file for a new index.
  setOnDiskBase(newName);
  setKbName(other.getKbName());
  rowsPerBlock() = other.rowsPerBlock();
  configurationJson_ = newStats;
  numTriples_ = static_cast<NumNormalAndInternal>(newStats.at("num-triples"));
  numPredicates_ =
      static_cast<NumNormalAndInternal>(newStats.at("num-predicates"));
  numSubjects_ = newStats.value("num-subjects", NumNormalAndInternal{});
  numObjects_ = newStats.value("num-objects", NumNormalAndInternal{});
  avgNumDistinctPredicatesPerSubject_ =
      other.avgNumDistinctPredicatesPerSubject_;
  avgNumDistinctSubjectsPerPredicate_ =
      other.avgNumDistinctSubjectsPerPredicate_;
  numDistinctSubjectPredicatePairs_ = other.numDistinctSubjectPredicatePairs_;
  // The rebuilt index keeps the order of the vocabulary of the existing index
  // (`writeConfiguration` writes it).
  codepointOrder_ = other.codepointOrder_;
  legacyVocabularyOrder_ = other.legacyVocabularyOrder_;
  collationForLanguageTags_ = other.collationForLanguageTags_;
  writeConfiguration();
}

// _____________________________________________________________________________
void IndexImpl::countDistinct(std::optional<Id>& lastId, size_t& counter,
                              const IdTable& table) {
  AD_CORRECTNESS_CHECK(
      !table.empty(), "Empty tables should never be yielded by the lazy scan.");
  auto col = table.getColumn(0);
  counter += ql::ranges::distance(col | ::ranges::views::unique([](Id a, Id b) {
                                    return a.getBits() == b.getBits();
                                  }));
  if (lastId == col.front()) {
    // Avoid double counting in case the last id of the previous block is the
    // same as the first id of this block.
    counter--;
  }
  lastId = col.back();
}

namespace {
// Helper function that returns a packaged task that computes distinct counts
// over all tables produced by scanning the given permutation. The customAction
// is invoked for each table to allow for additional computations while
// scanning.
template <typename CustomAction>
std::packaged_task<void()> computeStatistics(
    const LocatedTriplesSharedState& locatedTriplesSharedState, size_t& counter,
    const Permutation& permutation, qlever::Executor executor,
    CustomAction customAction, const std::function<void(size_t)>& progress) {
  return std::packaged_task<void()>{[&counter, &permutation,
                                     &locatedTriplesSharedState,
                                     executor = std::move(executor), progress,
                                     customAction =
                                         std::move(customAction)]() mutable {
    auto cancellationHandle =
        std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
    ScanSpecification scanSpec{std::nullopt, std::nullopt, std::nullopt};
    std::array<ColumnIndex, 1> additionalColumns{ADDITIONAL_COLUMN_GRAPH_ID};
    auto [reader, tables] = permutation.lazyScanWithUnlimitedReader(
        permutation.getScanSpecAndBlocks(scanSpec, *locatedTriplesSharedState),
        additionalColumns, cancellationHandle, *locatedTriplesSharedState,
        std::move(executor));
    std::optional<Id> lastCol0 = std::nullopt;
    for (const auto& table : tables) {
      std::invoke(customAction, table);
      IndexImpl::countDistinct(lastCol0, counter, table);
      progress(table.numRows());
    }
  }};
}
}  // namespace

// _____________________________________________________________________________
nlohmann::json IndexImpl::recomputeStatistics(
    const LocatedTriplesSharedState& locatedTriplesSharedState,
    qlever::Executor executor,
    const std::function<void(size_t)>& progress) const {
  size_t numTriples = 0;
  size_t numTriplesInternal = 0;
  size_t numSubjects = 0;
  size_t numPredicates = 0;
  size_t numPredicatesInternal = 0;
  size_t numObjects = 0;

  std::vector<std::packaged_task<void()>> tasks;

  auto getCounterTask = [&locatedTriplesSharedState, &executor, &progress](
                            size_t& counter, const Permutation& permutation,
                            auto customAction) {
    return computeStatistics(locatedTriplesSharedState, counter, permutation,
                             executor, customAction, progress);
  };

  tasks.push_back(getCounterTask(
      numPredicates, *pso_,
      [&numTriples](const IdTable& table) { numTriples += table.numRows(); }));

  tasks.push_back(getCounterTask(numPredicatesInternal,
                                 pso_->internalPermutation(),
                                 [&numTriplesInternal](const IdTable& table) {
                                   numTriplesInternal += table.numRows();
                                 }));

  // The distinct subjects (objects) can be counted on any loaded permutation
  // that starts with the subject (object). Add a task that counts into
  // `counter` on the first loaded of the `permutations`, if there is one, and
  // return that permutation (or `nullptr`).
  auto addCounterTaskIfLoaded =
      [this, &tasks, &getCounterTask](
          size_t& counter,
          const PermutationList& permutations) -> const Permutation* {
    const Permutation* permutation = firstLoadedPermutation(permutations);
    if (permutation) {
      tasks.push_back(getCounterTask(counter, *permutation, ad_utility::noop));
    }
    return permutation;
  };
  const Permutation* subjectPermutation =
      addCounterTaskIfLoaded(numSubjects, {Permutation::SPO, Permutation::SOP});
  const Permutation* objectPermutation =
      addCounterTaskIfLoaded(numObjects, {Permutation::OSP, Permutation::OPS});
  ad_utility::runTasksInParallel(std::move(tasks));
  auto configuration = configurationJson_;
  configuration["num-triples"] =
      NumNormalAndInternal{numTriples, numTriplesInternal};
  configuration["num-predicates"] =
      NumNormalAndInternal{numPredicates, numPredicatesInternal};
  // These are unused.
  AD_CORRECTNESS_CHECK(numSubjects_.internal == 0);
  AD_CORRECTNESS_CHECK(numObjects_.internal == 0);
  if (subjectPermutation) {
    configuration["num-subjects"] = NumNormalAndInternal{numSubjects, 0};
  }
  if (objectPermutation) {
    configuration["num-objects"] = NumNormalAndInternal{numObjects, 0};
  }
  // Note: We don't update the key represented by `BLANK_NODE_ALLOCATION_START`,
  // because during index rebuilding blank nodes are remapped to sequentially
  // incrementing values instead of using the randomly allocated ids from
  // before. If we updated this value here, it would lead to an incorrect
  // allocation start value during the next index rebuild.
  return configuration;
}
