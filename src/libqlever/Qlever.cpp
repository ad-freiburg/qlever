// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include "libqlever/Qlever.h"

#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <boost/optional.hpp>
#include <functional>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string_view>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "backports/filesystem.h"
#include "engine/ExecuteUpdate.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/MaterializedViews.h"
#include "engine/QueryExecutionContext.h"
#include "engine/UpdateMetadata.h"
#include "global/Constants.h"
#include "global/FileSuffixConstants.h"
#include "index/IndexImpl.h"
#include "index/IndexRebuilder.h"
#include "index/TextIndexBuilder.h"
#include "libqlever/QleverTypes.h"
#include "libqlever/blobDiff/TurtleDelta.h"
#include "parser/SparqlParser.h"
#include "util/Exception.h"
#include "util/ExceptionHandling.h"
#include "util/FairShareExecutor.h"
#include "util/File.h"
#include "util/FilesystemHelpers.h"
#include "util/GlobalExecutor.h"
#include "util/Log.h"
#include "util/TimeTracer.h"
#include "util/UninitializedAllocator.h"

namespace qlever {

namespace {
// Return the permutations to build or load that are specified by the
// `config` (see `CommonConfig::permutations_` and
// `CommonConfig::onlyPsoAndPos_`).
std::optional<std::vector<Permutation::Enum>> getPermutationsFromConfig(
    const CommonConfig& config) {
  if (config.onlyPsoAndPos_) {
    if (!config.permutations_.empty()) {
      throw std::runtime_error{
          "The option to only use the PSO and POS permutations must not be "
          "combined with an explicit list of permutations"};
    }
    return ::ranges::to_vector(Permutation::PSO_AND_POS);
  }
  if (config.permutations_.empty()) {
    return std::nullopt;
  }
  auto result = ::ranges::to_vector(
      config.permutations_ | ql::views::transform([](const std::string& name) {
        return Permutation::fromString(name);
      }));
  // The order and duplicates are irrelevant, so normalize them.
  ql::ranges::sort(result);
  result.erase(std::unique(result.begin(), result.end()), result.end());
  Permutation::checkContainsPsoAndPos(result);
  return result;
}
}  // namespace

// _____________________________________________________________________________
Qlever::Qlever(const EngineConfig& config, bool skipLoading)
    : Qlever(config, skipLoading, ad_utility::globalExecutor(),
             ad_utility::globalExecutorNumThreads()) {}

// _____________________________________________________________________________
Qlever::Qlever(const EngineConfig& config, bool skipLoading,
               Allocator<Id> allocator)
    : Qlever(config, skipLoading, std::move(allocator),
             ad_utility::globalExecutor(),
             ad_utility::globalExecutorNumThreads()) {}

// _____________________________________________________________________________
Qlever::Qlever(const EngineConfig& config, bool skipLoading,
               qlever::Executor executor, size_t executorNumThreads)
    : Qlever(config, skipLoading, std::make_shared<CacheForMemoryHook>(nullptr),
             std::move(executor), executorNumThreads) {}

// _____________________________________________________________________________
Qlever::Qlever(const EngineConfig& config, bool skipLoading,
               std::shared_ptr<CacheForMemoryHook> cacheForMemoryHook,
               qlever::Executor executor, size_t executorNumThreads)
    : Qlever(
          config, skipLoading,
          qlever::makeAllocatorWithLimit<Id>(
              config.memoryLimit_.value_or(DEFAULT_MEM_FOR_QUERIES),
              [cacheForMemoryHook](ad_utility::MemorySize numMemoryToAllocate) {
                auto cache = cacheForMemoryHook->rlock();
                if (*cache != nullptr) {
                  (*cache)->makeRoomAsMuchAsPossible(MAKE_ROOM_SLACK_FACTOR *
                                                     numMemoryToAllocate);
                }
              }),
          std::move(executor), executorNumThreads) {
  // From now on, allocations that would exceed the memory limit first evict
  // results from the `cache_`. The destructor ends this again.
  *cacheForMemoryHook->wlock() = &cache_;
  cacheForMemoryHook_ = std::move(cacheForMemoryHook);
  // Mirror the configured memory limit in the runtime parameter
  // `memory-for-queries`, and apply later changes of the parameter to the
  // allocator as the difference to the current limit. Registering triggers
  // the action once, which is a no-op because the difference is zero.
  //
  // NOTE: The action holds an owning copy of the allocator, which shares the
  // limit with `allocator_` and keeps it alive, so the action never dangles.
  // The destructor removes the action again.
  auto memoryLimit = config.memoryLimit_.value_or(DEFAULT_MEM_FOR_QUERIES);
  auto runtimeParameters = globalRuntimeParameters.wlock();
  runtimeParameters->memoryForQueries_.set(memoryLimit);
  runtimeParameters->memoryForQueries_.setOnUpdateAction(
      [allocator = owningAllocator_,
       currentLimit = memoryLimit](ad_utility::MemorySize newLimit) mutable {
        if (newLimit >= currentLimit) {
          allocator.increaseMemoryLimit(newLimit - currentLimit);
        } else {
          allocator.decreaseMemoryLimit(currentLimit - newLimit);
        }
        currentLimit = newLimit;
      });
}

// _____________________________________________________________________________
Qlever::Qlever(const EngineConfig& config, bool skipLoading,
               Allocator<Id> allocator, qlever::Executor executor,
               size_t executorNumThreads)
    : owningAllocator_{std::move(allocator)},
      allocator_{owningAllocator_.nonOwningCopy()},
      executor_{ad_utility::makeFairShareExecutor(std::move(executor),
                                                  executorNumThreads)},
      indexAndViews_{std::allocate_shared<IndexAndViews>(
          allocator_, Index{allocator_}, MaterializedViewsManager{allocator_})},
      enablePatternTrick_{!config.noPatterns_},
      disableCaching_{config.disableCaching_} {
  // Reject invalid configurations before loading anything.
  config.validate();
  // Set runtime parameters relevant for caching and propagate them to the
  // cache.
  globalRuntimeParameters.wlock()->cacheMaxNumEntries_.setOnUpdateAction(
      [this](size_t newValue) { cache_.setMaxNumEntries(newValue); });
  globalRuntimeParameters.wlock()->cacheMaxSize_.setOnUpdateAction(
      [this](ad_utility::MemorySize newValue) { cache_.setMaxSize(newValue); });
  globalRuntimeParameters.wlock()->cacheMaxSizeSingleEntry_.setOnUpdateAction(
      [this](ad_utility::MemorySize newValue) {
        cache_.setMaxSizeSingleEntry(newValue);
      });

  // Split the threads of the `executor_` between the background work (e.g. an
  // index rebuild) and the foreground work according to the runtime parameter
  // `background-thread-share-percent`. The action holds a copy of the
  // executor, which keeps the scheduler alive, so it never dangles. The
  // destructor removes it again.
  globalRuntimeParameters.wlock()
      ->backgroundThreadSharePercent_.setOnUpdateAction(
          [executor = executor_](double percent) {
            double share = percent / 100.0;
            ad_utility::setFairShare(
                executor, ad_utility::FairShareClass::Background, share);
            ad_utility::setFairShare(
                executor, ad_utility::FairShareClass::Foreground, 1.0 - share);
          });

  // The memory limit of a caller-provided allocator is unknown, so only the
  // other constructor binds the runtime parameter `memory-for-queries` to the
  // allocator. Clear the action of a previous instance, so that the parameter
  // is bound to nothing.
  globalRuntimeParameters.wlock()->memoryForQueries_.clearOnUpdateAction();

  // If `skipLoading` is set, we do not touch the on-disk index at all; the
  // instance is expected to be populated later from a blob (see
  // `deserializeVocabAndNamedCacheFromCompressedBlob`). A blob file from the
  // `config` is loaded in any case (see below).
  if (skipLoading && !config.compressedBlobFilename_.has_value()) {
    return;
  }

  // Grab the freshly constructed `Index` and `MaterializedViewsManager` once.
  // No other thread can observe them yet, so reading the snapshot here is safe.
  // `snapshot` keeps the `shared_ptr`s alive for the references below.
  auto snapshot = indexAndViewsSnapshot();
  auto& [index, materializedViewsManager] = *snapshot;

  // Load the index from the blob file if one is given, and from disk
  // otherwise. A blob has no text index (`validate` has checked that
  // `loadTextIndex_` is not set in this case).
  if (config.compressedBlobFilename_.has_value()) {
    const auto& filename = config.compressedBlobFilename_.value();
    AD_LOG_INFO << "Loading the index from the blob file \"" << filename
                << "\" ..." << std::endl;
    // The buffer is not zero-initialized, because it is completely
    // overwritten by the read.
    deserializeVocabAndNamedCacheFromCompressedBlob(
        qlever::util::readBinaryFile<
            std::vector<char, ad_utility::default_init_allocator<char>>>(
            filename));
    loadedFromBlob_ = true;
  } else {
    index.usePatterns() = enablePatternTrick_;
    // Without any permutations, the options that select them are ignored
    // (see `CommonConfig::permutations_`).
    if (!config.doNotLoadPermutations_) {
      index.permutationsToBuildOrLoad() = getPermutationsFromConfig(config);
    }
    index.doNotLoadPermutations() = config.doNotLoadPermutations_;
    index.createFromOnDiskIndex(config.baseName_, config.persistUpdates_);
    if (config.loadTextIndex_) {
      index.addTextFromOnDiskIndex();
    }
  }
  if (config.indexDescription_.has_value()) {
    index.setKbName(config.indexDescription_.value());
  }
  if (config.textDescription_.has_value()) {
    index.setTextName(config.textDescription_.value());
  }

  // An index that is loaded from a blob has no files on disk, and hence no
  // materialized views (`validate` has checked that none are to be preloaded).
  if (loadedFromBlob_) {
    return;
  }

  materializedViewsManager.setOnDiskBase(config.baseName_);

  // Preload materialized views as requested by the user.
  for (const auto& viewName : config.preloadMaterializedViews_) {
    try {
      auto qec =
          createQueryExecutionContext(indexAndViewsSnapshot(), executor_);
      materializedViewsManager.loadView(viewName, qec.get());
    } catch (const std::exception& ex) {
      AD_LOG_ERROR << "Preloading materialized view '" << viewName
                   << "' failed: " << ex.what() << "." << std::endl;
    }
  }
}

// _____________________________________________________________________________
Qlever::~Qlever() {
  // Acquiring the locks might throw in theory, but never does in practice.
  ad_utility::terminateIfThrows(
      [this]() {
        // The memory limit (and thus the hook that evicts from the `cache_`)
        // may outlive this instance, e.g. in the containers of a `ParsedQuery`
        // from `parseQuery`. Wait until a concurrent call of the hook has
        // finished.
        if (cacheForMemoryHook_ != nullptr) {
          *cacheForMemoryHook_->wlock() = nullptr;
        }
        auto runtimeParameters = globalRuntimeParameters.wlock();
        runtimeParameters->cacheMaxNumEntries_.clearOnUpdateAction();
        runtimeParameters->cacheMaxSize_.clearOnUpdateAction();
        runtimeParameters->cacheMaxSizeSingleEntry_.clearOnUpdateAction();
        runtimeParameters->memoryForQueries_.clearOnUpdateAction();
        runtimeParameters->backgroundThreadSharePercent_.clearOnUpdateAction();
      },
      "The destructor of `Qlever` failed to detach the instance from the "
      "memory limit and the runtime parameters.");
}

// _____________________________________________________________________________
void Qlever::buildIndex(IndexBuilderConfig config) {
  // Reject invalid configurations early and with an informative error message.
  config.validate();
  // Make the size of the global thread pool respect the number of threads that
  // was configured for the index build. The pool is created on its first use
  // and cannot be resized afterwards, so a process that has already used it
  // (for example because it has built an index before) has to live with the
  // existing pool. That is not an error, but it is worth a warning.
  if (!ad_utility::trySetGlobalExecutorNumThreads(config.numThreads_)) {
    AD_LOG_WARN << "The global thread pool already exists with "
                << ad_utility::globalExecutorNumThreads() << " threads, so the "
                << config.numThreads_
                << " threads that were configured for this index build cannot "
                   "be applied to it"
                << std::endl;
  }
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};

  // Set memory limit and parser buffer size if specified.
  if (config.memoryLimit_.has_value()) {
    index.memoryLimitIndexBuilding() = config.memoryLimit_.value();
  }
  index.memoryLimitVocabularyMerge() = config.vocabularyMergeMemoryLimit_;
  if (config.parserBufferSize_.has_value()) {
    index.parserBufferSize() = config.parserBufferSize_.value();
  }
  if (config.indexRowsPerBlock_.has_value()) {
    index.rowsPerBlock() = config.indexRowsPerBlock_.value();
  }

  // If no text index name was specified, take the part of the wordsfile after
  // the last slash.
  if (config.textIndexName_.empty() && !config.wordsfile_.empty()) {
    config.textIndexName_ =
        ad_utility::getLastPartOfString(config.wordsfile_, '/');
  }

  // Set all other configuration options.
  index.setKbName(config.kbIndexName_);
  index.setTextName(config.textIndexName_);
  index.usePatterns() = !config.noPatterns_;
  index.setOnDiskBase(config.baseName_);
  index.setKeepTempFiles(config.keepTemporaryFiles_);
  index.setSettingsJson(std::move(config.settingsJson_));
  index.permutationsToBuildOrLoad() = getPermutationsFromConfig(config);
  index.addHasWordTriples() = config.addHasWordTriples_;
  index.getImpl().setHasWordNormalization(config.hasWordNormalization_);
  index.getImpl().setHasWordRestrictPredicates(
      config.hasWordRestrictPredicates_);
  index.getImpl().setVocabularyTypeForIndexBuilding(config.vocabType_);
  if (config.geoCellGridLevel_ > 0) {
    index.getImpl().setGeoCellGridForIndexBuilding(
        ad_utility::GeoCellGrid{static_cast<uint8_t>(config.geoCellGridLevel_),
                                config.geoCellGridScheme_});
  }
  index.getImpl().setGeoPointEncodingForIndexBuilding(config.geoPointEncoding_);
  index.getImpl().setBuildGeometryStoreForIndexBuilding(
      config.buildGeometryStore_);
  index.getImpl().setPrefixesForEncodedValues(config.prefixesForIdEncodedIris_,
                                              config.patternsForIdEncodedIris_);
  index.getImpl().setBlankNodeIriRegexes(
      std::move(config.blankNodeIriRegexes_));

  // Build text index if requested (various options).
  if (!config.onlyAddTextIndex_) {
    AD_CONTRACT_CHECK(!config.inputFiles_.empty());
    index.createFromFiles(config.inputFiles_, config.numThreads_);
  }

  if (config.wordsAndDocsFileSpecified() || config.addWordsFromLiterals_) {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
    auto textIndexBuilder = TextIndexBuilder(
        ad_utility::makeUnlimitedAllocator<Id>(), index.getOnDiskBase());
    textIndexBuilder.buildTextIndexFile(
        config.wordsAndDocsFileSpecified()
            ? std::optional{std::pair{config.wordsfile_, config.docsfile_}}
            : std::nullopt,
        config.addWordsFromLiterals_, config.textScoringMetric_,
        {config.bScoringParam_, config.kScoringParam_});
    if (!config.docsfile_.empty()) {
      textIndexBuilder.buildDocsDB(config.docsfile_);
    }
#else
    throw std::runtime_error(
        "Building a fulltext index is not supported using this restricted "
        "version of QLever");
#endif
  }

  // Build materialized views if requested.
  if (!config.writeMaterializedViews_.empty()) {
    std::cout << std::endl;
    AD_LOG_INFO << "Loading the new index to execute materialized view write "
                   "queries ..."
                << std::endl;
    Qlever engine{EngineConfig{config}};
    for (auto& [viewName, query] : config.writeMaterializedViews_) {
      engine.writeMaterializedView(viewName, query);
    }
    AD_LOG_INFO << "All materialized views written successfully" << std::endl;
  }
}

// ___________________________________________________________________________
std::string Qlever::query(std::string queryString,
                          ad_utility::MediaType mediaType) const {
  return query(parseAndPlanQuery(std::move(queryString)), mediaType);
}

// ___________________________________________________________________________
std::string Qlever::query(const PlannedQuery& plannedQuery,
                          ad_utility::MediaType mediaType) const {
  ad_utility::Timer timer{ad_utility::Timer::Started};

  const auto& sharedCancellationHandle =
      plannedQuery.queryExecutionContext().cancellationHandle();
  std::string result;
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  auto responseGenerator = ExportQueryExecutionTrees::computeResult(
      plannedQuery.parsedQuery(), plannedQuery.queryExecutionTree(), mediaType,
      timer, sharedCancellationHandle);
  for (const auto& batch : responseGenerator) {
    result += batch;
  }
#else
  ad_utility::streams::StringBatcher yielder{
      [&result](std::string_view batch) { result.append(batch); }};
  ExportQueryExecutionTrees::computeResult(
      plannedQuery.parsedQuery(), plannedQuery.queryExecutionTree(), mediaType,
      timer, sharedCancellationHandle, std::ref(yielder));

#endif
  return result;
}

// _____________________________________________________________________________
UpdateMetadata Qlever::applyToDeltaTriplesImpl(
    std::string_view operation, DeltaTriples& deltaTriples,
    absl::FunctionRef<UpdateMetadata(DeltaTriples&)> modification,
    ad_utility::timer::TimeTracer& tracer) {
  throwIfLoadedFromBlob(operation);
  DeltaTriplesCount countBefore = deltaTriples.getCounts();
  UpdateMetadata updateMetadata = modification(deltaTriples);
  updateMetadata.countBefore_ = countBefore;
  updateMetadata.countAfter_ = deltaTriples.getCounts();

  tracer.beginTrace("clearCache");
  // Clear the cache, because all cache entries have been invalidated by
  // the update anyway (The index of the located triples snapshot is
  // part of the cache key). The only exception are the results of queries
  // without delta triples (see `use-delta-triples-default`), which are
  // cleared as well.
  cache_.clearAll();
  namedResultCache_.clear();
  tracer.endTrace("clearCache");

  return updateMetadata;
}

// _____________________________________________________________________________
UpdateMetadata Qlever::applyUpdate(
    const PlannedQuery& plannedUpdate,
    ad_utility::SharedCancellationHandle cancellationHandle,
    DeltaTriples& deltaTriples, ad_utility::timer::TimeTracer& tracer) {
  AD_CORRECTNESS_CHECK(plannedUpdate.parsedQuery().hasUpdateClause());
  AD_CORRECTNESS_CHECK(&plannedUpdate.getIndex().getImpl() ==
                       &deltaTriples.getIndex());
  return applyToDeltaTriplesImpl(
      "An update", deltaTriples,
      [&plannedUpdate, &cancellationHandle, &tracer](DeltaTriples& triples) {
        return ExecuteUpdate::executeUpdate(
            plannedUpdate.getIndex(), plannedUpdate.parsedQuery(),
            plannedUpdate.queryExecutionTree(), triples, cancellationHandle,
            tracer);
      },
      tracer);
}

// _____________________________________________________________________________
UpdateMetadata Qlever::applyTripleDelta(blobDiff::TripleDelta delta) {
  auto snapshot = indexAndViewsSnapshot();
  // Both the index of the `snapshot` and the locked index of the `delta` are
  // alive, so equal addresses mean the same index.
  auto deltaIndex = delta.index_.lock();
  if (deltaIndex.get() != &snapshot->index_) {
    throw std::runtime_error(
        "The triple delta was not computed for the current index of this "
        "`Qlever` instance (or that index no longer exists)");
  }
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  // The deletions come first, as in `ExecuteUpdate::executeUpdate`. The sets
  // are disjoint by construction.
  auto deleteAndInsert = [&handle, &delta](DeltaTriples& deltaTriples) {
    if (!delta.toDelete_.empty()) {
      deltaTriples.deleteTriples<DeltaTriples::Consolidate::No>(
          handle, std::move(delta.toDelete_));
    }
    if (!delta.toInsert_.empty()) {
      deltaTriples.insertTriples<DeltaTriples::Consolidate::No>(
          handle, std::move(delta.toInsert_));
    }
    deltaTriples.consolidateAll();
    return UpdateMetadata{};
  };
  return snapshot->index_.deltaTriplesManager().modify<UpdateMetadata>(
      [this, &deleteAndInsert](DeltaTriples& deltaTriples) {
        return applyToDeltaTriplesImpl("Applying a triple delta", deltaTriples,
                                       deleteAndInsert,
                                       ad_utility::timer::DEFAULT_TIME_TRACER);
      });
}

// _____________________________________________________________________________
void Qlever::queryAndPinResultWithName(
    QueryExecutionContext::PinResultWithName options, std::string query) {
  if (options.geoIndexSimplificationInMeters_.has_value() &&
      options.geoIndexSimplificationInMeters_.value() <= 0.0) {
    throw std::runtime_error(
        "`geoIndexSimplificationInMeters_` must be a positive "
        "floating-point number of meters.");
  }
  auto plannedQuery = parseAndPlanQuery(std::move(query));
  plannedQuery.queryExecutionContext().pinResultWithName() = std::move(options);
  [[maybe_unused]] auto result = this->query(plannedQuery);
}

// _____________________________________________________________________________
void Qlever::queryAndPinResultWithName(std::string name, std::string query) {
  queryAndPinResultWithName(
      QueryExecutionContext::PinResultWithName{std::move(name)},
      std::move(query));
}

// _____________________________________________________________________________
void Qlever::clearNamedResultCache() { namedResultCache_.clear(); }

// _____________________________________________________________________________
void Qlever::clearQueryResultCache() { cache_.clearAll(); }

// _____________________________________________________________________________
DeltaTriplesCount Qlever::clearDeltaTriples() const {
  auto snapshot = indexAndViewsSnapshot();
  return snapshot->index_.deltaTriplesManager().modify<DeltaTriplesCount>(
      [](auto& deltaTriples) {
        deltaTriples.clear();
        return deltaTriples.getCounts();
      });
}

// _____________________________________________________________________________
nlohmann::json Qlever::vacuumDeltaTriples(
    SharedCancellationHandle handle) const {
  throwIfLoadedFromBlob("Vacuuming the delta triples");
  auto snapshot = indexAndViewsSnapshot();
  return snapshot->index_.deltaTriplesManager().modify<nlohmann::json>(
      [handle](auto& deltaTriples) { return deltaTriples.vacuum(handle); });
}

// _____________________________________________________________________________
void Qlever::eraseResultWithName(std::string name) {
  namedResultCache_.erase(name);
}

// ___________________________________________________________________________
PlannedQuery Qlever::planQuery(
    ParsedQuery&& parsedQuery, QueryExecutionContext& qec,
    boost::optional<const ad_utility::Timer&> requestTimer) const {
  const auto& handle = qec.cancellationHandle();
  handle->throwIfCancelled();
  QueryPlanner qp{&qec, handle};

  qp.setEnablePatternTrick(enablePatternTrick_);
  auto qet = qp.createExecutionTree(parsedQuery);
  qet->isRoot() = true;
  PlannedQuery plannedQuery = {std::move(parsedQuery), std::move(qet), qec};

  auto& rootOperation = *plannedQuery.queryExecutionTree().getRootOperation();

  auto& queryPlanningInfo = rootOperation.getQueryPlanningInfo();
  if (requestTimer.has_value()) {
    queryPlanningInfo.timeQueryPlanning = requestTimer->msecs();
  }
  queryPlanningInfo.queryPlanning = qp.planningInfo();
  // The runtime information that is sent over the websocket during the
  // execution also carries this information about the query planning.
  qec.setQueryPlanningInfo(queryPlanningInfo);
  return plannedQuery;
}

// ___________________________________________________________________________
PlannedQuery Qlever::planQuery(
    ParsedQueryAndContext parsedQuery,
    boost::optional<const ad_utility::Timer&> requestTimer) const {
  // NOTE: `qec` is a reference into `parsedQuery`, which is alive for the
  // duration of this call, and the resulting `PlannedQuery` takes its own
  // `shared_ptr` to the context.
  auto& qec = parsedQuery.queryExecutionContext();
  return planQuery(std::move(parsedQuery.parsedQuery()), qec, requestTimer);
}

// ___________________________________________________________________________
ParsedQueryAndContext Qlever::parseQuery(
    std::string query, const std::vector<DatasetClause>& datasetClauses,
    std::function<void(std::string)> updateCallback, bool pinSubtrees,
    bool pinResult, SharedCancellationHandle handle) const {
  auto qecPtr = createQueryExecutionContext(
      indexAndViewsSnapshot(), executor_, std::move(updateCallback),
      pinSubtrees, pinResult, disableCaching_, std::move(handle));

  // Parse with the owning allocator, so that the `ParsedQuery` keeps the memory
  // limit of this instance alive. This is required because the `ParsedQuery`
  // may outlive this instance, see the note on reusing a parsed query in
  // `Qlever.h`.
  auto parsedQuery = SparqlParser::parseQuery(
      qecPtr->getIndex().getImpl().sharedEncodedIriManager(), owningAllocator_,
      std::move(query), datasetClauses);

  return ParsedQueryAndContext{std::move(parsedQuery), std::move(qecPtr)};
}

// ___________________________________________________________________________
ParsedQueryAndContext Qlever::bindParsedQuery(
    ParsedQuery parsedQuery, std::function<void(std::string)> updateCallback,
    bool pinSubtrees, bool pinResult, SharedCancellationHandle handle) const {
  auto qecPtr = createQueryExecutionContext(
      indexAndViewsSnapshot(), executor_, std::move(updateCallback),
      pinSubtrees, pinResult, disableCaching_, std::move(handle));
  // The query may contain IRIs that were encoded directly into an `Id` when it
  // was parsed, which are only valid for an index that encodes the same IRIs.
  const auto& encodedIriManager = parsedQuery.encodedIriManager_;
  AD_CONTRACT_CHECK(encodedIriManager != nullptr,
                    "The `ParsedQuery` doesn't know the `EncodedIriManager` "
                    "it was parsed with, so it can't be bound to this "
                    "instance. Please use the `SparqlParser` or `parseQuery`.");
  AD_CONTRACT_CHECK(
      *encodedIriManager == qecPtr->getIndex().getImpl().encodedIriManager(),
      "The `ParsedQuery` was parsed for an index that encodes different "
      "IRIs directly in an `Id` than the index of this instance (see "
      "`IndexBuilderConfig::prefixesForIdEncodedIris_`), so it can't be "
      "bound to this instance.");
  return ParsedQueryAndContext{std::move(parsedQuery), std::move(qecPtr)};
}

// ___________________________________________________________________________
PlannedQuery Qlever::parseAndPlanQuery(
    std::string query, const std::vector<DatasetClause>& datasetClauses,
    SharedCancellationHandle handle,
    boost::optional<const ad_utility::Timer&> requestTimer,
    std::function<void(std::string)> updateCallback, bool pinSubtrees,
    bool pinResult) const {
  return planQuery(
      parseQuery(std::move(query), datasetClauses, std::move(updateCallback),
                 pinSubtrees, pinResult, std::move(handle)),
      requestTimer);
}

// ___________________________________________________________________________
void IndexBuilderConfig::validate() const {
  // NOTE: The vocabulary types with "holes" (see `VocabularyInMemoryBinSearch`)
  // cannot be built word by word and hence must not be used for index building.
  // They are accepted by the command-line parser (which knows all vocabulary
  // types), so we have to reject them explicitly here.
  if (!vocabType_.isSupportedForIndexBuilding()) {
    throw std::invalid_argument(absl::StrCat(
        "The vocabulary type \"", vocabType_.toString(),
        "\" cannot be used for index building, the supported types are ",
        ad_utility::VocabularyType::getListOfValuesForIndexBuilding()));
  }
  if (geoCellGridLevel_ > 0) {
    if (vocabType_ !=
        ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit) {
      throw std::invalid_argument(
          "A geo cell grid (option --geo-cell-grid-level) requires the "
          "vocabulary type on-disk-compressed-geo-split");
    }
    if (geoCellGridLevel_ > std::numeric_limits<uint8_t>::max()) {
      throw std::invalid_argument("The geo cell grid level is too large");
    }
  }
  if (numThreads_ == 0) {
    throw std::invalid_argument(
        "The number of threads for the index build (`num-threads`) must be at "
        "least 1");
  }
  if (indexRowsPerBlock_ == 0 ||
      indexRowsPerBlock_ > MAX_INDEX_ROWS_PER_BLOCK) {
    throw std::invalid_argument(absl::StrCat(
        "The number of rows per block of the index (`index-rows-per-block`) "
        "must be between 1 and ",
        MAX_INDEX_ROWS_PER_BLOCK));
  }
  if (!hasWordRestrictPredicates_.empty() && !addHasWordTriples_) {
    throw std::invalid_argument(
        "The predicates to which the `ql:has-word` triples are restricted "
        "(`has-word-restrict-predicates`) require the option "
        "`add-has-word-triples`");
  }
  if (kScoringParam_ < 0) {
    throw std::invalid_argument("The value of bm25-k must be >= 0");
  }
  if (bScoringParam_ < 0 || bScoringParam_ > 1) {
    throw std::invalid_argument(
        "The value of bm25-b must be between and "
        "including 0 and 1");
  }
  if (!(wordsAndDocsFileSpecified() ||
        (wordsfile_.empty() && docsfile_.empty()))) {
    throw std::runtime_error(absl::StrCat(
        "Only specified ", wordsfile_.empty() ? "docsfile" : "wordsfile",
        ". Both or none of docsfile and wordsfile have to be given to build "
        "text index. If none are given the option to add words from literals "
        "has to be true. For details see --help."));
  }
}

// ___________________________________________________________________________
void EngineConfig::validate() const {
  if (!compressedBlobFilename_.has_value()) {
    return;
  }
  auto throwUnsupported = [](std::string_view option) {
    throw std::invalid_argument(absl::StrCat(
        "An index that is loaded from a blob (`compressedBlobFilename_`, "
        "`--read-from-blob-file` of `qlever-server`) has no permutations and "
        "no files on disk, so it cannot be combined with ",
        option));
  };
  if (persistUpdates_) {
    throwUnsupported(
        "persisting updates (`persistUpdates_`, which is true by default, or "
        "`--persist-updates`)");
  }
  if (loadTextIndex_) {
    throwUnsupported("loading a text index (`loadTextIndex_`, `--text`)");
  }
  if (rebuildIndexStrategy_.has_value()) {
    throwUnsupported(
        "automatic index rebuilds (`rebuildIndexStrategy_`, "
        "`--rebuild-index-strategy`)");
  }
  if (!preloadMaterializedViews_.empty()) {
    throwUnsupported(
        "preloading materialized views (`preloadMaterializedViews_`, "
        "`--preload-materialized-views`)");
  }
}

// ___________________________________________________________________________
void Qlever::throwIfLoadedFromBlob(std::string_view operation) const {
  if (loadedFromBlob_) {
    throw std::runtime_error(
        absl::StrCat(operation,
                     " is not supported for an index that is loaded from a "
                     "blob, because it has no permutations and no files on "
                     "disk"));
  }
}

// ___________________________________________________________________________
void Qlever::writeMaterializedView(
    std::string name, std::string query,
    const std::vector<DatasetClause>& datasetClauses,
    SharedCancellationHandle cancellationHandle,
    boost::optional<const ad_utility::Timer&> requestTimer) const {
  throwIfLoadedFromBlob("Writing a materialized view");
  auto plan = parseAndPlanQuery(std::move(query), datasetClauses,
                                std::move(cancellationHandle), requestTimer);
  const auto& viewsManager =
      plan.queryExecutionContext().materializedViewsManager();
  auto memoryLimit =
      getRuntimeParameter<&RuntimeParameters::materializedViewWriterMemory_>();
  viewsManager.writeViewToDisk(std::move(name), plan, memoryLimit);
}

// ___________________________________________________________________________
bool Qlever::isMaterializedViewLoaded(const std::string& name) const {
  const auto indexAndViews = indexAndViewsSnapshot();
  return indexAndViews->materializedViewsManager_.isViewLoaded(name);
}

// ___________________________________________________________________________
bool Qlever::unloadMaterializedView(const std::string& name) const {
  const auto indexAndViews = indexAndViewsSnapshot();
  return indexAndViews->materializedViewsManager_.unloadViewIfLoaded(name);
}

// ___________________________________________________________________________
void Qlever::loadMaterializedView(std::string name) const {
  throwIfLoadedFromBlob("Loading a materialized view");
  auto indexAndViews = indexAndViewsSnapshot();
  auto qec = createQueryExecutionContext(indexAndViews, executor_);
  indexAndViews->materializedViewsManager_.loadView(name, qec.get());
}

// ___________________________________________________________________________
void Qlever::deleteMaterializedView(std::string name) const {
  throwIfLoadedFromBlob("Deleting a materialized view");
  const auto indexAndViews = indexAndViewsSnapshot();
  indexAndViews->materializedViewsManager_.deleteView(name);
}

// ___________________________________________________________________________
std::shared_ptr<QueryExecutionContext> Qlever::createQueryExecutionContext(
    std::shared_ptr<IndexAndViews> indexAndViews, qlever::Executor executor,
    std::function<void(std::string)> updateCallback, bool pinSubtrees,
    bool pinResult, QueryExecutionContext::DisableCaching disableCaching,
    SharedCancellationHandle handle) const {
  auto [index, viewsManager] = getPointerPair(std::move(indexAndViews));
  return std::make_shared<QueryExecutionContext>(
      std::move(index), &cache_, allocator_, &namedResultCache_,
      std::move(viewsManager), std::move(executor), std::move(updateCallback),
      pinSubtrees, pinResult, disableCaching, false, std::move(handle));
}

// ___________________________________________________________________________
IndexSwapConfig Qlever::makeIndexRebuildConfig(
    const Index& index, std::optional<std::string> rebuildTmpDir,
    std::optional<std::string> rebuildPreviousIndexDir) {
  // The new index is built in `rebuild.<current datetime>.tmp` and the old
  // index is moved to `previous.<datetime of the build of the current
  // index>`. The base name the current index is served from is where the new
  // index has to end up, so that a later restart loads it.
  //
  // NOTE: The non-atomic check-then-use of the default directory names inside
  // `makeIndexSwapConfig` is fine here, because rebuilds are serialized (see
  // `Server::rebuildInProgress_`).
  IndexSwapNaming naming{"rebuild.", "previous.",
                         index.getImpl().dateOfIndexBuild(),
                         " or specify a directory explicitly via "
                         "`rebuild-previous-index-dir`"};
  return makeIndexSwapConfig(index.getOnDiskBase(), naming,
                             std::move(rebuildTmpDir),
                             std::move(rebuildPreviousIndexDir));
}

// ___________________________________________________________________________
void Qlever::cleanUpPreviousIndexDirs(const std::string& indexBaseName,
                                      KeepPreviousIndexDirs policy) {
  if (policy == KeepPreviousIndexDirs::All) {
    return;
  }
  // Nothing in here may throw: when this runs, the rebuild has already
  // succeeded, so a failure of the cleanup must only be logged. Deletion
  // failures are handled (and skipped) individually below; the catch covers
  // everything else (e.g. a failure while enumerating the directories or
  // opening the log file).
  try {
    cleanUpPreviousIndexDirsImpl(indexBaseName, policy);
  } catch (const std::exception& e) {
    AD_LOG_ERROR << "Failed to clean up the previous index directories: "
                 << e.what() << std::endl;
  }
}

// ___________________________________________________________________________
void Qlever::cleanUpPreviousIndexDirsImpl(const std::string& indexBaseName,
                                          KeepPreviousIndexDirs policy) {
  namespace fs = ql::filesystem;
  // Collect the `previous.*` directories in the directory of the index. The
  // parent path is empty if the base name lies in the working directory
  // itself.
  fs::path indexDir = fs::path{indexBaseName}.parent_path();
  if (indexDir.empty()) {
    indexDir = fs::current_path();
  }
  auto previousDirs =
      qlever::util::directoriesWithPrefix(indexDir, "previous.");

  // Order the directories from the oldest to the newest by the time they were
  // last written to. Nothing writes into such a directory after the rebuild
  // that created it, so this is the order in which they were created. Two
  // rebuilds within the same second can produce equal timestamps (depending
  // on the filesystem backend); such ties are broken by name, which contains
  // the build date of the retired index (with a numeric suffix for repeated
  // dates, see `makeIndexRebuildConfig`) and hence also increases from the
  // oldest to the newest.
  auto sortKey = [](const fs::path& dir) {
    return std::pair{fs::last_write_time(dir), dir.filename().string()};
  };
  ql::ranges::sort(previousDirs, std::less{}, sortKey);

  // Keep or delete each directory according to the policy. The decisions are
  // written to the log file of the rebuild that has just finished (which was
  // moved into place together with the index), not to the server log.
  auto logFile = ad_utility::makeOfstream(
      absl::StrCat(indexBaseName, REBUILD_INDEX_LOG_SUFFIX), std::ios::app);
  auto log = [&logFile](std::string_view severity = "INFO") -> std::ostream& {
    return logFile << ad_utility::Log::getTimeStamp() << " - " << severity
                   << ": ";
  };
  log() << "Checking which previous index directories to keep or delete ("
        << policy << ")" << std::endl;
  for (size_t i = 0; i < previousDirs.size(); ++i) {
    const fs::path& dir = previousDirs[i];
    bool keep = keepPreviousIndexDir(policy, i, previousDirs.size());
    log() << dir.filename().string() << " -> " << (keep ? "KEEP" : "DELETE")
          << std::endl;
    if (!keep) {
      ql::error_code errorCode;
      fs::remove_all(dir, errorCode);
      if (errorCode) {
        // A failed deletion additionally goes to the server log, where
        // operators look for errors.
        log("ERROR") << "Failed to delete \"" << dir.filename().string()
                     << "\": " << errorCode.message() << std::endl;
        AD_LOG_ERROR << "Failed to delete \"" << dir.filename().string()
                     << "\": " << errorCode.message() << std::endl;
      }
    }
  }
}

// ___________________________________________________________________________
void Qlever::moveRebuiltIndexIntoPlace(IndexAndViews& newIndexAndViews,
                                       const IndexSwapConfig& config,
                                       KeepPreviousIndexDirs policy) {
  auto& [newIndex, newManager] = newIndexAndViews;
  AD_CORRECTNESS_CHECK(newIndex.getOnDiskBase() == config.newIndexSource());

  // The on-disk part of the swap: retire the old index, move the new index to
  // its final place, and remove the directory in which the new index was
  // built (typically a temporary directory created exclusively for the
  // rebuild, see `rebuildIndexToDisk`).
  moveIndexIntoPlace(config);

  // Re-anchor the path-derived state of the new index.
  newIndex.setOnDiskBase(config.newIndexTarget());
  if (newIndex.deltaTriplesManager().persists()) {
    newIndex.getImpl().setFilenamesForPersistentUpdates(false);
  }
  newManager.setOnDiskBase(config.newIndexTarget());

  // Apply the configured policy for which `previous.*` index directories to
  // keep, right after the move that has just retired the old index into such
  // a directory. A failure is only logged (`cleanUpPreviousIndexDirs` never
  // throws): the new index is already in place, so the rebuild as a whole has
  // succeeded.
  cleanUpPreviousIndexDirs(config.newIndexTarget(), policy);
}

// ___________________________________________________________________________
std::vector<std::string> Qlever::rewriteMaterializedViews(
    const std::string& oldOnDiskBase,
    const std::shared_ptr<IndexAndViews>& newIndexAndViews,
    const ad_utility::SharedCancellationHandle& handle) const {
  auto& [newIndex, newManager] = *newIndexAndViews;
  auto memoryLimit =
      getRuntimeParameter<&RuntimeParameters::materializedViewWriterMemory_>();
  std::vector<std::string> writtenViews;
  for (const auto& [name, query] :
       MaterializedViewsManager::viewNamesAndQueriesOnDisk(oldOnDiskBase)) {
    if (!query.has_value()) {
      AD_LOG_WARN << "The materialized view \"" << name
                  << "\" does not store its query, so it is not available "
                     "for the rebuilt index"
                  << std::endl;
      continue;
    }

    // Run the query of the view on the new index and write the result (the
    // query cache is not used, because it holds results for the old index).
    try {
      auto qec = createQueryExecutionContext(
          newIndexAndViews, executor_, ad_utility::noop, false, false,
          QueryExecutionContext::DisableCaching::True, handle);
      auto parsedQuery =
          SparqlParser::parseQuery(&newIndex.getImpl().encodedIriManager(),
                                   allocator(), query.value(), {});
      auto plannedQuery = planQuery(std::move(parsedQuery), *qec, boost::none);
      newManager.writeViewToDisk(name, plannedQuery, memoryLimit);
    } catch (const std::exception& e) {
      AD_LOG_ERROR << "Failed to write the materialized view \"" << name
                   << "\" for the rebuilt index: " << e.what() << std::endl;
      continue;
    }

    // Unload the view again (writing a view also loads it, see NOTE 2 in the
    // header).
    newManager.unloadViewIfLoaded(name);
    writtenViews.push_back(name);
  }
  return writtenViews;
}

// ___________________________________________________________________________
// The two functions below rely on `materializeToIndex` and
// `DeltaTriples::addFromSnapshotDiff`, which are only available in the C++20
// build, so they are not compiled in the reduced C++17 feature set.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
Qlever::RebuildResult Qlever::rebuildIndexToDisk(
    Index& index, const MaterializedViewsManager& viewsManager,
    const IndexSwapConfig& config,
    const ad_utility::SharedCancellationHandle& handle) const {
  throwIfLoadedFromBlob("An index rebuild");
  const std::string& indexBaseName = config.newIndexSource();
  ql::filesystem::path directory =
      ql::filesystem::path{indexBaseName}.parent_path();
  if (!directory.empty()) {
    ql::filesystem::create_directories(directory);
  }
  auto logFileName = absl::StrCat(indexBaseName, REBUILD_INDEX_LOG_SUFFIX);
  auto [currentSnapshot, localVocabCopy, ownedBlocks] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  auto mapping =
      materializeToIndex(index, indexBaseName, currentSnapshot, localVocabCopy,
                         ownedBlocks, handle, executor_, logFileName);
  auto indexAndViews = std::allocate_shared<IndexAndViews>(
      allocator(), Index{allocator()}, MaterializedViewsManager{allocator()});
  auto& [newIndex, newManager] = *indexAndViews;
  newIndex.usePatterns() = index.usePatterns();
  newIndex.permutationsToBuildOrLoad() =
      ::ranges::to_vector(index.loadedPermutations());
  newIndex.createFromOnDiskIndex(indexBaseName,
                                 index.deltaTriplesManager().persists());
  // The rebuilt index has to encode exactly the same IRIs directly in an `Id`,
  // otherwise the `Id`s and `LocalVocabEntry`s of the old index cannot be
  // carried over (see `LocalVocabEntry::reanchoredTo`).
  AD_CORRECTNESS_CHECK(index.getImpl().encodedIriManager() ==
                       newIndex.getImpl().encodedIriManager());
  newManager.setOnDiskBase(indexBaseName);

  // Write the views of `index` again for the new index, and remember those
  // that are loaded for `index`.
  auto viewsToLoad =
      rewriteMaterializedViews(index.getOnDiskBase(), indexAndViews, handle);
  ql::erase_if(viewsToLoad, [&viewsManager](const std::string& name) {
    return !viewsManager.isViewLoaded(name);
  });
  return {std::move(currentSnapshot), std::move(mapping),
          std::move(indexAndViews), std::move(viewsToLoad)};
}

// ___________________________________________________________________________
void Qlever::swapInRebuiltIndex(
    const Index& index, RebuildResult rebuildResult,
    const ad_utility::SharedCancellationHandle& handle,
    const IndexSwapConfig& config,
    KeepPreviousIndexDirs keepPreviousIndexDirs) {
  auto& [oldSnapshot, mapping, newIndexAndViews, viewsToLoad] = rebuildResult;
  auto newSnapshot =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();

  // Calling this function also persists the remapped delta triples to
  // disk so that they are not lost if the engine is later restarted on
  // the rebuilt index. The triples that were persisted for the old index
  // are not compatible with the freshly built index (their `Id`s refer to
  // the old vocabulary), so they have to be regenerated.
  newIndexAndViews->index_.deltaTriplesManager().modify<void>(
      [&index, &oldSnapshot, &newSnapshot, &mapping,
       &handle](DeltaTriples& deltaTriples) {
        ad_utility::timer::TimeTracer tracer{"swapIndex"};
        deltaTriples.addFromSnapshotDiff(index.getImpl(), *oldSnapshot,
                                         *newSnapshot, mapping, handle, tracer);
      },
      true);
  // Move the old index out of the way and the new index into its final
  // place, which by default is the place of the old index (in particular, a
  // subsequent restart of the server then loads the latest index).
  //
  // NOTE: If this throws halfway through, the server keeps running
  // consistently on the old index (the swap below has not happened and open
  // file handles survive the renames), but the on-disk layout has to be
  // repaired manually before the next restart.
  moveRebuiltIndexIntoPlace(*newIndexAndViews, config, keepPreviousIndexDirs);

  // Load the views that were loaded for the old index, so that the index and
  // its views are swapped in together.
  auto qec = createQueryExecutionContext(newIndexAndViews, executor_);
  for (const auto& name : viewsToLoad) {
    newIndexAndViews->materializedViewsManager_.loadView(name, qec.get());
  }
  swapIndexAndViews(std::move(newIndexAndViews));
  // Clear the query cache, including pinned entries, to free the memory of
  // the results that were computed against the old index. They can never be
  // hit again, because `addFromSnapshotDiff` above continued the snapshot
  // index of the old index in the new one. This also holds for the results
  // that queries still running on the old index insert after this point.
  cache_.clearAll();
}
#endif
}  // namespace qlever
