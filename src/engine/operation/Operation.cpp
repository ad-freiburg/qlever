// Copyright 2020-2026 The QLever Authors, in particular:
//
// 2020 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/Operation.h"

#include "engine/NamedResultCache.h"
#include "engine/QueryExecutionTree.h"
#include "engine/ResultPrefix.h"
#include "engine/SortHelpers.h"
#include "engine/SpatialJoinCachedIndex.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Service.h"
#include "global/RuntimeParameters.h"
#include "parser/GraphPatternOperation.h"
#include "util/Algorithm.h"
#include "util/OnDestructionDontThrowDuringStackUnwinding.h"
#include "util/ParseException.h"
#include "util/Views.h"

using namespace std::chrono_literals;

namespace {
// Keep track of some statistics about the local vocabs of the results.
struct LocalVocabTracking {
  size_t maxSize_ = 0;
  size_t sizeSum_ = 0;
  size_t totalVocabs_ = 0;
  size_t nonEmptyVocabs_ = 0;

  float avgSize() const {
    return nonEmptyVocabs_ == 0 ? 0
                                : static_cast<float>(sizeSum_) /
                                      static_cast<float>(nonEmptyVocabs_);
  }
};

// Merge the stats of a single local vocab into the overall stats.
void mergeStats(LocalVocabTracking& stats, const LocalVocab& vocab) {
  stats.maxSize_ = std::max(stats.maxSize_, vocab.size());
  stats.sizeSum_ += vocab.size();
  ++stats.totalVocabs_;
  if (!vocab.empty()) {
    ++stats.nonEmptyVocabs_;
  }
}
}  // namespace

// _____________________________________________________________________________
std::vector<std::string> Operation::collectWarnings() const {
  // TODO<ullingerc> Warnings of the original computation of a result that was
  // read from the cache are only part of the runtime information (see
  // `addWarning`) and are thus missing here.
  std::vector<std::string> res{*getWarnings().rlock()};
  for (auto child : getChildren()) {
    if (!child) {
      continue;
    }
    auto recursive = child->collectWarnings();
    res.insert(res.end(), ql::make_move_iterator(recursive.begin()),
               ql::make_move_iterator(recursive.end()));
  }

  return res;
}

// _____________________________________________________________________________
void Operation::addWarning(std::string warning) const {
  auto warnings = warnings_.wlock();
  if (ad_utility::contains(*warnings, warning)) {
    return;
  }
  _runtimeInfo->details_["warnings"].push_back(warning);
  warnings->push_back(std::move(warning));
}

// _____________________________________________________________________________
void Operation::addUnboundVariableWarningOrThrow(std::string warning) const {
  if (getRuntimeParameter<&RuntimeParameters::throwOnUnboundVariables_>()) {
    throw InvalidSparqlQueryException(std::move(warning));
  } else {
    addWarning(std::move(warning));
  }
}

// _____________________________________________________________________________
void Operation::updateRuntimeStats(bool applyToLimit, uint64_t numRows,
                                   uint64_t numCols,
                                   std::chrono::microseconds duration) const {
  // `applyLimitOffset` only calls back if a limit is applied.
  AD_CORRECTNESS_CHECK(!applyToLimit ||
                       externalLimit_ != ExternalLimit::NOT_APPLIED);
  bool isRtiWrappedInLimit =
      !applyToLimit && externalLimit_ == ExternalLimit::APPLIED_WITH_LIMIT_ROW;
  auto& rti =
      isRtiWrappedInLimit ? *runtimeInfo().children_.at(0) : runtimeInfo();
  rti.updateTotalTimeOfOptimizedOutChildren();
  rti.totalTime_ += duration;
  rti.originalTotalTime_ = rti.totalTime_;
  rti.originalOperationTime_ = rti.getOperationTime();
  // Without a `LIMIT` row, only the rows after the `LIMIT` are counted.
  if (applyToLimit ||
      externalLimit_ != ExternalLimit::APPLIED_WITHOUT_LIMIT_ROW) {
    rti.numRows_ += numRows;
    rti.numCols_ = numCols;
  }
  if (isRtiWrappedInLimit) {
    runtimeInfo().totalTime_ += duration;
    runtimeInfo().originalTotalTime_ = runtimeInfo().totalTime_;
    runtimeInfo().originalOperationTime_ = runtimeInfo().getOperationTime();
  }
}

// _____________________________________________________________________________
Result Operation::runComputation(const ad_utility::Timer& timer,
                                 ComputationMode computationMode) {
  AD_CONTRACT_CHECK(computationMode != ComputationMode::ONLY_IF_CACHED);
  checkCancellation();
  runtimeInfo().status_ =
      RuntimeInformation::Status::fullyMaterializedInProgress;
  signalQueryUpdate(RuntimeInformation::SendPriority::Always);
  Result result =
      computeResult(computationMode == ComputationMode::LAZY_IF_SUPPORTED);
  AD_CONTRACT_CHECK(computationMode == ComputationMode::LAZY_IF_SUPPORTED ||
                    result.isFullyMaterialized());

  checkCancellation();
  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    // Compute the datatypes that occur in each column of the result.
    // Also assert, that if a column contains UNDEF values, then the
    // `mightContainUndef` flag for that columns is set.
    // TODO<joka921> It is cheaper to move this calculation into the
    // individual results, but that requires changes in each individual
    // operation, therefore we currently only perform this expensive
    // change in the DEBUG builds.
    result.checkDefinedness(getExternallyVisibleVariableColumns());
  }
  // Make sure that the results that are written to the cache have the
  // correct runtimeInfo. The children of the runtime info are already set
  // correctly because the result was computed, so we can pass `nullopt` as
  // the last argument.
  if (result.isFullyMaterialized()) {
    size_t vocabSize = result.localVocab().size();
    if (vocabSize > 1) {
      runtimeInfo().addDetail("local-vocab-size", vocabSize);
    }
    AD_CORRECTNESS_CHECK(result.idTableView().numColumns() == getResultWidth());
    updateRuntimeInformationOnSuccess(result.idTableView().size(),
                                      ad_utility::CacheStatus::computed,
                                      timer.msecs(), std::nullopt);
    AD_CORRECTNESS_CHECK(
        result.idTableView().empty() || !knownEmptyResult(), [&]() {
          return absl::StrCat("Operation ", getDescriptor(),
                              "returned non-empty result, but "
                              "knownEmptyResult() returned true");
        });
  } else {
    auto& rti = runtimeInfo();
    rti.status_ = RuntimeInformation::lazilyMaterializedInProgress;
    rti.totalTime_ = timer.msecs();
    rti.originalTotalTime_ = rti.totalTime_;
    rti.originalOperationTime_ = rti.getOperationTime();
    // NOTE: A lazy result can outlive this operation (for example, when the
    // worker thread of a lazy join tears down its generators after the query
    // has already been destroyed), and the following callbacks are then
    // still called. They therefore hold a `weak_ptr` to this operation and do
    // nothing if it no longer exists.
    result.runOnNewChunkComputed(
        [this, self = weak_from_this(), vocabStats = LocalVocabTracking{},
         ker = knownEmptyResult()](const Result::IdTableVocabPair& pair,
                                   std::chrono::microseconds duration) mutable {
          auto keepAlive = self.lock();
          if (!keepAlive) {
            return;
          }
          const IdTable& idTable = pair.idTable_;
          AD_CORRECTNESS_CHECK(idTable.empty() || !ker,
                               "Operation returned non-empty result, but "
                               "knownEmptyResult() returned true");
          updateRuntimeStats(false, idTable.numRows(), idTable.numColumns(),
                             duration);
          AD_CORRECTNESS_CHECK(idTable.numColumns() == getResultWidth());
          AD_LOG_DEBUG << "Computed partial chunk of size " << idTable.numRows()
                       << " x " << idTable.numColumns() << std::endl;
          mergeStats(vocabStats, pair.localVocab_);
          if (vocabStats.sizeSum_ > 0) {
            runtimeInfo().addDetail(
                "non-empty-local-vocabs",
                absl::StrCat(vocabStats.nonEmptyVocabs_, " / ",
                             vocabStats.totalVocabs_,
                             ", Ø = ", vocabStats.avgSize(),
                             ", max = ", vocabStats.maxSize_));
          }
          signalQueryUpdate(RuntimeInformation::SendPriority::IfDue);
        },
        [this, self = weak_from_this()](Result::GeneratorState state,
                                        std::chrono::microseconds duration) {
          auto keepAlive = self.lock();
          if (!keepAlive) {
            return;
          }
          // The call that exhausted the generator did not yield a chunk, but
          // its time still belongs to this operation.
          updateRuntimeStats(false, 0, getResultWidth(), duration);
          runtimeInfo().status_ = [state]() {
            using enum Result::GeneratorState;
            switch (state) {
              case FINISHED:
                return RuntimeInformation::lazilyMaterializedCompleted;
              case CANCELLED:
                return RuntimeInformation::cancelled;
              default:
                AD_CORRECTNESS_CHECK(state == FAILED);
                return RuntimeInformation::failed;
            }
          }();
          signalQueryUpdate(RuntimeInformation::SendPriority::Always);
        });
  }
  // Apply LIMIT and OFFSET unless the operation already handled it itself
  // (`handlesLimitOffset() == FULL`). An example of an operation that handles
  // it directly is a full index scan with three variables. Note that the
  // `QueryPlanner` only forwards the limit to operations that handle it at
  // all (`FULL` or `PARTIAL`), except for operations in subqueries. This
  // means that a lot of the time the limit is only artificially applied
  // during export, allowing the cache to reuse the same operation for
  // different limits and offsets.
  if (handlesLimitOffset() != LimitOffsetHandling::FULL) {
    AD_CONTRACT_CHECK(externalLimit_ == ExternalLimit::NOT_APPLIED);
    if (!limitOffset_.isUnconstrained()) {
      if (handlesLimitOffset() == LimitOffsetHandling::NONE) {
        externalLimit_ = ExternalLimit::APPLIED_WITH_LIMIT_ROW;
        runtimeInfo().addLimitOffsetRow(limitOffset_, true);
      } else {
        externalLimit_ = ExternalLimit::APPLIED_WITHOUT_LIMIT_ROW;
      }
    }
    // See the NOTE above `runOnNewChunkComputed` for the `weak_ptr`.
    result.applyLimitOffset(
        limitOffset_,
        [this, self = weak_from_this()](std::chrono::microseconds limitTime,
                                        const IdTableView<0>& idTable) {
          if (auto keepAlive = self.lock()) {
            updateRuntimeStats(true, idTable.numRows(), idTable.numColumns(),
                               limitTime);
          }
        });
  } else {
    result.assertThatLimitWasRespected(limitOffset_);
  }
  return result;
}

// _____________________________________________________________________________
CacheValue Operation::runComputationAndPrepareForCache(
    const ad_utility::Timer& timer, ComputationMode computationMode,
    const QueryCacheKey& cacheKey, bool pinned, bool isRoot) {
  auto& cache = _executionContext->getQueryTreeCache();
  auto result = runComputation(timer, computationMode);
  auto maxSize =
      isRoot ? cache.getMaxSizeSingleEntry()
             : std::min(getRuntimeParameter<
                            &RuntimeParameters::cacheMaxSizeLazyResult_>(),
                        cache.getMaxSizeSingleEntry());
  if (canResultBeCached() && !result.isFullyMaterialized() &&
      !unlikelyToFitInCache(maxSize)) {
    AD_CONTRACT_CHECK(!pinned);
    result.cacheDuringConsumption(
        [maxSize](
            const std::optional<Result::IdTableVocabPair>& currentIdTablePair,
            const Result::IdTableVocabPair& newIdTable) {
          auto currentSize =
              currentIdTablePair.has_value()
                  ? CacheValue::getSize(currentIdTablePair.value().idTable_)
                  : 0_B;
          return maxSize >=
                 currentSize + CacheValue::getSize(newIdTable.idTable_);
        },
        [runtimeInfo = getRuntimeInfoPointer(), &cache,
         cacheKey](Result aggregatedResult) {
          auto copy = *runtimeInfo;
          copy.status_ = RuntimeInformation::Status::fullyMaterializedCompleted;
          cache.tryInsertIfNotPresent(
              false, cacheKey,
              std::make_shared<CacheValue>(std::move(aggregatedResult),
                                           std::move(copy)));
        });
  }
  if (result.isFullyMaterialized()) {
    auto resultNumRows = result.idTableView().size();
    auto resultNumCols = result.idTableView().numColumns();
    AD_LOG_DEBUG << "Computed result of size " << resultNumRows << " x "
                 << resultNumCols << std::endl;
  }

  return CacheValue{std::move(result), runtimeInfo()};
}

// ________________________________________________________________________
std::shared_ptr<const Result> Operation::materializeLazyResult(
    const Result& lazyResult) {
  // Set before the conversion, so it is also visible if the conversion fails.
  runtimeInfo().addDetail("lazy-result-materialized-for-parent", true);
  return makeShared<const Result>(ResultPrefix::materialize(
      lazyResult, getResultWidth(), allocator(), cancellationChecker()));
}

// ________________________________________________________________________
std::shared_ptr<const Result> Operation::getResult(
    bool isRoot, ComputationMode computationMode) {
  // Use the precomputed Result if it exists.
  if (precomputedResultBecauseSiblingOfService_.has_value()) {
    auto result = std::move(precomputedResultBecauseSiblingOfService_).value();
    precomputedResultBecauseSiblingOfService_.reset();
    // The precomputed result may be lazy (see
    // `Service::precomputeSiblingResult`) even if the caller requested a fully
    // materialized result. Converting it here is not ideal and only required
    // for correctness: it copies the whole result once more, which is slower
    // than computing it fully materialized in the first place.
    if (computationMode == ComputationMode::FULLY_MATERIALIZED &&
        !result->isFullyMaterialized()) {
      return materializeLazyResult(*result);
    }
    return result;
  }

  ad_utility::Timer timer{ad_utility::Timer::Started};

  if (isRoot) {
    // Reset runtime info, tests may reuse Operation objects.
    _runtimeInfo = makeShared<RuntimeInformation>();
    // Start with an estimated runtime info which will be updated as we go.
    createRuntimeInfoFromEstimates(getRuntimeInfoPointer());
    signalQueryUpdate(RuntimeInformation::SendPriority::Always);
  }
  auto& cache = _executionContext->getQueryTreeCache();
  const QueryCacheKey cacheKey = {
      std::string{getCacheKey()},
      _executionContext->locatedTriplesState().index_};
  const bool pinFinalResultButNotSubtrees =
      _executionContext->_pinResult && isRoot;
  const bool pinResult =
      _executionContext->_pinSubtrees || pinFinalResultButNotSubtrees;

  const bool pinResultWithName =
      _executionContext->pinResultWithName().has_value() && isRoot;

  if (pinResultWithName) {
    computationMode = ComputationMode::FULLY_MATERIALIZED;
  }

  // If pinned there's no point in computing the result lazily.
  if (pinResult && computationMode == ComputationMode::LAZY_IF_SUPPORTED) {
    computationMode = ComputationMode::FULLY_MATERIALIZED;
  }

  try {
    // In case of an exception, create the correct runtime info, no matter which
    // exception handler is called.
    // We cannot simply use `absl::Cleanup` because
    // `updateRuntimeInformationOnFailure` might (at least theoretically) throw
    // an exception.
    auto onDestruction =
        ad_utility::makeOnDestructionDontThrowDuringStackUnwinding(
            [this, &timer]() {
              if (std::uncaught_exceptions()) {
                updateRuntimeInformationOnFailure(timer.msecs());
              }
            });

    if (_executionContext->disableCaching()) {
      if (computationMode == ComputationMode::ONLY_IF_CACHED) {
        return nullptr;
      }
      return makeShared<Result>(runComputation(timer, computationMode));
    }

    auto cacheSetup = [this, &timer, computationMode, &cacheKey, pinResult,
                       isRoot]() {
      return runComputationAndPrepareForCache(timer, computationMode, cacheKey,
                                              pinResult, isRoot);
    };

    auto suitedForCache = [](const CacheValue& cacheValue) {
      return cacheValue.resultTable().isFullyMaterialized();
    };

    bool onlyReadFromCache = computationMode == ComputationMode::ONLY_IF_CACHED;

    auto result = [&]() {
      auto compute = [&](auto&&... args) {
        if (!canResultBeCached()) {
          return cache.computeButDontStore(AD_FWD(args)...);
        }
        return pinResult ? cache.computeOncePinned(AD_FWD(args)...)
                         : cache.computeOnce(AD_FWD(args)...);
      };
      return compute(cacheKey, cacheSetup, onlyReadFromCache, suitedForCache);
    }();

    if (result._resultPointer == nullptr) {
      AD_CORRECTNESS_CHECK(onlyReadFromCache);
      return nullptr;
    }

    if (result._resultPointer->resultTable().isFullyMaterialized()) {
      AD_CORRECTNESS_CHECK(
          result._resultPointer->resultTable().idTableView().numColumns() ==
              getResultWidth(),
          result._cacheStatus == ad_utility::CacheStatus::computed
              ? "This should never happen, non-matching result widths should "
                "have been caught earlier"
              : "Retrieved result from cache with a different number of "
                "columns than expected. There's something wrong with the cache "
                "key.");
      updateRuntimeInformationOnSuccess(result, timer.msecs());
    }

    // Pin result to the named result cache if requested.
    if (pinResultWithName) {
      storeToNamedResultCache(result._resultPointer->resultTable());
    }

    return result._resultPointer->resultTablePtr();
  } catch (ad_utility::CancellationException& e) {
    e.setOperation(getDescriptor());
    runtimeInfo().status_ = RuntimeInformation::Status::cancelled;
    throw;
  } catch (const ad_utility::AbortException& e) {
    // A child Operation was aborted, do not print the information again.
    runtimeInfo().status_ =
        RuntimeInformation::Status::failedBecauseChildFailed;
    throw;
  } catch (const ad_utility::WaitedForResultWhichThenFailedException& e) {
    // Here and in the following, show the detailed information (it's the
    // runtime info) only in the DEBUG log. Note that the exception will be
    // caught by the `processQuery` method, where the error message will be
    // printed *and* included in an error response sent to the client.
    AD_LOG_ERROR << "Waited for a result from another thread which then failed"
                 << std::endl;
    AD_LOG_DEBUG << getCacheKey();
    throw ad_utility::AbortException(e);
  } catch (const std::exception& e) {
    // We are in the innermost level of the exception, so print
    AD_LOG_ERROR << "Aborted Operation" << std::endl;
    AD_LOG_DEBUG << getCacheKey() << std::endl;
    // Rethrow as QUERY_ABORTED allowing us to print the Operation
    // only at innermost failure of a recursive call
    throw ad_utility::AbortException(e);
  } catch (...) {
    // We are in the innermost level of the exception, so print
    AD_LOG_ERROR << "Aborted Operation" << std::endl;
    AD_LOG_DEBUG << getCacheKey() << std::endl;
    // Rethrow as QUERY_ABORTED allowing us to print the Operation
    // only at innermost failure of a recursive call
    throw ad_utility::AbortException(
        "Unexpected exception that is not a subclass of std::exception");
  }
}

// _____________________________________________________________________________
void Operation::storeToNamedResultCache(const Result& result) {
  // The query result is to be pinned in the named query cache.
  const auto& [name, geoIndexVar, simplificationInMeters] =
      _executionContext->pinResultWithName().value();
  AD_CORRECTNESS_CHECK(result.isFullyMaterialized());

  // If a geo index is to be cached, get the respective column using the
  // given variable and compute the index.
  auto geoIndex = [&]() -> std::optional<SpatialJoinCachedIndex> {
    if (!geoIndexVar.has_value()) {
      return std::nullopt;
    }
    auto colIndex = getExternallyVisibleVariableColumns()
                        .at(geoIndexVar.value())
                        .columnIndex_;
    return SpatialJoinCachedIndex{
        geoIndexVar.value(), colIndex, result.idTableView(),
        _executionContext->getIndex(), simplificationInMeters};
  };

  // TODO<joka921> The explicit `clone` here is unfortunate, but addressing
  // it would require a major refactoring of the `Result` class.
  auto valueForNamedResultCache =
      NamedResultCache::Value{std::make_shared<const IdTable>(
                                  result.cloneIdTable(cancellationChecker())),
                              getExternallyVisibleVariableColumns(),
                              result.sortedBy(),
                              result.localVocab().clone(),
                              std::string{getCacheKey()},
                              geoIndex()};
  _executionContext->namedResultCache().store(
      name, std::move(valueForNamedResultCache));

  runtimeInfo().addDetail("pinned-with-name", name);
  if (geoIndexVar.has_value()) {
    runtimeInfo().addDetail("pinned-geo-index-on-var",
                            geoIndexVar.value().name());
  }
}

// _______________________________________________________________________
void Operation::updateRuntimeInformationOnSuccess(
    size_t numRows, ad_utility::CacheStatus cacheStatus, Milliseconds duration,
    std::optional<RuntimeInformation> runtimeInfo) {
  _runtimeInfo->totalTime_ = duration;
  _runtimeInfo->numRows_ = numRows;
  _runtimeInfo->cacheStatus_ = cacheStatus;

  _runtimeInfo->status_ =
      RuntimeInformation::Status::fullyMaterializedCompleted;

  bool wasCached = cacheStatus != ad_utility::CacheStatus::computed;
  // If the result was read from the cache, then we need the additional
  // runtime info for the correct child information etc.
  AD_CONTRACT_CHECK(!wasCached || runtimeInfo.has_value());

  if (runtimeInfo.has_value()) {
    if (wasCached) {
      _runtimeInfo->originalTotalTime_ = runtimeInfo->totalTime_;
      _runtimeInfo->originalOperationTime_ = runtimeInfo->getOperationTime();
      _runtimeInfo->details_ = std::move(runtimeInfo->details_);
      // Add the warnings of this operation that are not yet part of the
      // cached details (the cached details only contain the warnings of the
      // original computation).
      //
      // NOTE: For example, a query using the deprecated
      // `<nearest-neighbors:...>` predicate gets a deprecation warning during
      // the query planning. If its result is read from the cache because it
      // was previously computed by an equivalent query using the `SERVICE`
      // syntax, the cached details don't contain this warning.
      if (auto warnings = warnings_.rlock(); !warnings->empty()) {
        auto& warningsDetail = _runtimeInfo->details_["warnings"];
        for (const auto& warning : *warnings) {
          if (std::find(warningsDetail.begin(), warningsDetail.end(),
                        warning) == warningsDetail.end()) {
            warningsDetail.push_back(warning);
          }
        }
      }
    }
    // Only the result that was actually computed (or read from cache) knows
    // the correct information about the children computations.
    _runtimeInfo->children_ = std::move(runtimeInfo->children_);
  } else {
    // The result was computed by this operation (not read from the cache).
    // Therefore, for each child of this operation the correct runtime is
    // available.
    _runtimeInfo->children_.clear();
    for (auto* child : getChildren()) {
      AD_CONTRACT_CHECK(child);
      _runtimeInfo->children_.push_back(
          child->getRootOperation()->getRuntimeInfoPointer());
    }
  }
  // The runtime information of a cached result is final, and its children
  // are shared with the cache entry (and with every other query that reads
  // it), so they are only updated for a computed result.
  if (!wasCached) {
    _runtimeInfo->updateTotalTimeOfOptimizedOutChildren();
  }
  signalQueryUpdate(RuntimeInformation::SendPriority::Always);
}

// _____________________________________________________________________________
void Operation::updateRuntimeInformationOnSuccess(
    const QueryResultCache::ResultAndCacheStatus& resultAndCacheStatus,
    Milliseconds duration) {
  const auto& result = resultAndCacheStatus._resultPointer->resultTable();
  AD_CONTRACT_CHECK(result.isFullyMaterialized());
  updateRuntimeInformationOnSuccess(
      result.idTableView().size(), resultAndCacheStatus._cacheStatus, duration,
      resultAndCacheStatus._resultPointer->runtimeInfo());
}

// _____________________________________________________________________________
void Operation::updateRuntimeInformationWhenOptimizedOut(
    std::vector<std::shared_ptr<RuntimeInformation>> children) {
  _runtimeInfo->status_ = RuntimeInformation::Status::optimizedOut;
  _runtimeInfo->children_ = std::move(children);
  // This operation was optimized out, so its operation time (the total time
  // minus the total times of the children, see `getOperationTime`) is zero.
  _runtimeInfo->totalTime_ = _runtimeInfo->getTotalTimeOfChildren();

  signalQueryUpdate(RuntimeInformation::SendPriority::Always);
}

// _____________________________________________________________________________
void Operation::updateRuntimeInformationWhenOptimizedOut() {
  auto setStatus = [](RuntimeInformation& rti, const auto& self) -> void {
    rti.status_ = RuntimeInformation::Status::optimizedOut;
    rti.totalTime_ = 0ms;
    for (auto& child : rti.children_) {
      self(*child, self);
    }
  };
  setStatus(*_runtimeInfo, setStatus);

  signalQueryUpdate(RuntimeInformation::SendPriority::Always);
}

// _______________________________________________________________________
void Operation::updateRuntimeInformationOnFailure(Milliseconds duration) {
  _runtimeInfo->children_.clear();
  for (auto child : getChildren()) {
    _runtimeInfo->children_.push_back(child->getRootOperation()->_runtimeInfo);
  }

  _runtimeInfo->updateTotalTimeOfOptimizedOutChildren();
  _runtimeInfo->totalTime_ = duration;
  _runtimeInfo->status_ = RuntimeInformation::Status::failed;

  signalQueryUpdate(RuntimeInformation::SendPriority::Always);
}

// __________________________________________________________________
void Operation::applyLimitOffset(const LimitOffsetClause& limitOffsetClause,
                                 bool childrenAreExclusivelyOwned) {
  limitOffset_.mergeLimitAndOffset(limitOffsetClause);
  // The new limit changes the size estimates and thereby possibly the sort
  // order (see the caution note in the header), so a previously cached value
  // must be discarded. Operations that merely forward the claim of a child
  // (e.g. `Bind`) read the child's cache via
  // `QueryExecutionTree::resultSortedOn`, so a stale value would otherwise
  // survive the re-reading during the repair described in the header.
  {
    std::lock_guard l{_resultSortedColumnsMutex};
    _resultSortedColumns.reset();
  }
  // We can safely ignore members that are not `_offset` and `_limit` since
  // they are unused by subclasses of `Operation`.
  onLimitOffsetChanged(limitOffsetClause, childrenAreExclusivelyOwned);
}

// _____________________________________________________________________________
void Operation::applyLimitOffsetToChild(
    std::shared_ptr<QueryExecutionTree>& child,
    const LimitOffsetClause& limitOffset, bool childIsExclusivelyOwned) {
  if (!childIsExclusivelyOwned) {
    child = child->clone();
  }
  child->applyLimitOffset(limitOffset, true);
}

// _____________________________________________________________________________
std::vector<size_t> Operation::getCostEstimatesChargedForChildren() {
  // Not piped as a temporary: libc++ would then wrap it in an `owning_view`,
  // which requires the (deleted) default constructor of the allocator.
  auto children = getChildren();
  return ::ranges::to_vector(
      children | ql::views::transform(&QueryExecutionTree::getCostEstimate));
}

// __________________________________________________________________
void Operation::createRuntimeInfoFromEstimates(
    std::shared_ptr<const RuntimeInformation> root, bool skipExistingChildren) {
  _rootRuntimeInfo = root;
  _runtimeInfo->setColumnNames(getInternallyVisibleVariableColumns());
  const auto numCols = getResultWidth();
  _runtimeInfo->numCols_ = numCols;
  _runtimeInfo->descriptor_ = getDescriptor();

  // Start with an empty list of children (this function is called once for
  // each place where this operation occurs in the tree, and the same subtree
  // can occur in several places).
  _runtimeInfo->children_.clear();
  auto chargedCosts = getCostEstimatesChargedForChildren();
  auto children = getChildren();
  AD_CORRECTNESS_CHECK(chargedCosts.size() == children.size());
  for (const auto& [child, chargedCost] :
       ::ranges::views::zip(children, chargedCosts)) {
    AD_CONTRACT_CHECK(child);
    // A child that is already set up for `root` is an unchanged subtree of a
    // rebuilt tree (see the header). Its runtime information stays as it is
    // and is only linked to this operation below.
    auto& childOperation = *child->getRootOperation();
    if (!skipExistingChildren || childOperation._rootRuntimeInfo != root) {
      childOperation.createRuntimeInfoFromEstimates(root, skipExistingChildren);
    }
    auto childInfo = childOperation.getRuntimeInfoPointer();
    // Show the cost that this operation charges for the child, so that the
    // operation costs in the runtime information add up to the total cost.
    // NOTE: The runtime information of a child is updated in place, so the
    // detail of a previous computation is erased if it no longer applies.
    if (chargedCost != childInfo->costEstimate_) {
      childInfo->addDetail("standalone-cost-estimate",
                           childInfo->costEstimate_);
      childInfo->costEstimate_ = chargedCost;
    } else {
      childInfo->eraseDetail("standalone-cost-estimate");
    }
    _runtimeInfo->children_.push_back(std::move(childInfo));
  }

  _runtimeInfo->costEstimate_ = getCostEstimate();
  _runtimeInfo->sizeEstimate_ = getSizeEstimateBeforeLimit();
  // We are interested only in the first two elements of the limit tuple.
  const auto& [limit, offset, _1, _2] = getLimitOffset();
  if (limit.has_value()) {
    _runtimeInfo->addDetail("limit", limit.value());
  }
  if (offset > 0) {
    _runtimeInfo->addDetail("offset", offset);
  }

  _runtimeInfo->multiplicityEstimates_ =
      ad_utility::integerRange(numCols) |
      ql::views::transform([this](size_t i) { return getMultiplicity(i); }) |
      ::ranges::to_vector;

  // Add the warnings that were added before the runtime information was
  // (re)created, e.g. during the query planning.
  if (auto warnings = warnings_.rlock(); !warnings->empty()) {
    _runtimeInfo->addDetail("warnings", *warnings);
  }

  // TODO<RobinTF> Avoid the copy of the cache key, see `QueryCacheKey`.
  auto cachedResult = _executionContext->getQueryTreeCache().getIfContained(
      {std::string{getCacheKey()}, locatedTriplesState().index_});
  if (cachedResult.has_value()) {
    const auto& [resultPointer, cacheStatus] = cachedResult.value();
    _runtimeInfo->cacheStatus_ = cacheStatus;
    const auto& rtiFromCache = resultPointer->runtimeInfo();

    _runtimeInfo->numRows_ = rtiFromCache.numRows_;
    _runtimeInfo->originalTotalTime_ = rtiFromCache.totalTime_;
    _runtimeInfo->originalOperationTime_ = rtiFromCache.getOperationTime();
  }
}

// ___________________________________________________________________________
const VariableToColumnMap& Operation::getInternallyVisibleVariableColumns()
    const {
  // TODO<joka921> Once the operation class is based on a variant rather than
  // on inheritance, we can get rid of the locking here because we can enforce
  // that `computeVariableToColumnMap` is always called in the constructor of
  // each `Operation`.
  std::lock_guard l{variableToColumnMapMutex_};
  if (!variableToColumnMap_.has_value()) {
    variableToColumnMap_ = computeVariableToColumnMap();
  }
  return variableToColumnMap_.value();
}

// ___________________________________________________________________________
const VariableToColumnMap& Operation::getExternallyVisibleVariableColumns()
    const {
  // TODO<joka921> Once the operation class is based on a variant rather than
  // on inheritance, we can get rid of the locking here because we can enforce
  // that `computeVariableToColumnMap` is always called in the constructor of
  // each `Operation`.
  std::lock_guard l{variableToColumnMapMutex_};
  if (!externallyVisibleVariableToColumnMap_.has_value()) {
    externallyVisibleVariableToColumnMap_ = computeVariableToColumnMap();
  }
  return externallyVisibleVariableToColumnMap_.value();
}

// ___________________________________________________________________________
void Operation::setSelectedVariablesForSubquery(
    const std::vector<Variable>& selectedVariables) {
  const auto& internalVariables = getInternallyVisibleVariableColumns();
  externallyVisibleVariableToColumnMap_.emplace(allocator());
  auto& externalVariables = externallyVisibleVariableToColumnMap_.value();
  for (const Variable& variable : selectedVariables) {
    if (internalVariables.contains(variable)) {
      externalVariables[variable] = internalVariables.at(variable);
    }
  }
}

// ___________________________________________________________________________
std::optional<Variable> Operation::getPrimarySortKeyVariable() const {
  const auto& varToColMap = getExternallyVisibleVariableColumns();
  const auto& sortedIndices = getResultSortedOn();

  if (sortedIndices.empty()) {
    return std::nullopt;
  }

  auto it = ql::ranges::find(
      varToColMap, sortedIndices.front(),
      [](const auto& keyValue) { return keyValue.second.columnIndex_; });
  if (it == varToColMap.end()) {
    return std::nullopt;
  }
  return it->first;
}

// ___________________________________________________________________________
const qlm::vector<ColumnIndex>& Operation::getResultSortedOn() const {
  // TODO<joka921> refactor this without a mutex (for details see the
  // `getVariableColumns` method for details.
  std::lock_guard l{_resultSortedColumnsMutex};
  if (!_resultSortedColumns.has_value()) {
    _resultSortedColumns = resultSortedOn();
  }
  return _resultSortedColumns.value();
}

// _____________________________________________________________________________

void Operation::signalQueryUpdate(
    RuntimeInformation::SendPriority sendPriority) const {
  if (_executionContext->areWebsocketUpdatesEnabled()) {
    _executionContext->signalQueryUpdate(*_rootRuntimeInfo, sendPriority);
  }
}

// _____________________________________________________________________________
qlm::string Operation::getCacheKey() const {
  if (_executionContext->disableCaching()) {
    // Cache key computation is costly, so we can save it when caching is
    // disabled.
    return qlm::string{allocator()};
  }
  auto result = getCacheKeyImpl();
  if (limitOffset_._limit.has_value()) {
    qlm::StrAppend(&result, " LIMIT ", limitOffset_._limit.value());
  }
  if (limitOffset_._offset != 0) {
    qlm::StrAppend(&result, " OFFSET ", limitOffset_._offset);
  }
  return result;
}

// _____________________________________________________________________________
uint64_t Operation::getSizeEstimate() {
  if (limitOffset_._limit.has_value()) {
    return std::min(limitOffset_._limit.value(), getSizeEstimateBeforeLimit());
  } else {
    return getSizeEstimateBeforeLimit();
  }
}

// _____________________________________________________________________________
void Operation::keepHiddenVariablesHidden(
    Operation& replacement,
    std::optional<Variable> additionalVisibleVariable) const {
  // Nothing is hidden if the externally visible variables were never set.
  if (!variableToColumnMap_ || !externallyVisibleVariableToColumnMap_) {
    return;
  }
  std::vector<Variable> visibleVariables;
  ql::ranges::copy(getExternallyVisibleVariableColumns() | ql::views::keys,
                   std::back_inserter(visibleVariables));
  if (additionalVisibleVariable.has_value()) {
    visibleVariables.push_back(std::move(additionalVisibleVariable).value());
  }
  replacement.setSelectedVariablesForSubquery(visibleVariables);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Operation::clone() const {
  auto result = cloneImpl();
  keepHiddenVariablesHidden(*result);
  result->limitOffset_ = limitOffset_;
  // Give the clone its own `RuntimeInformation` (a `cloneImpl` that uses the
  // copy constructor shares it with the original, and both operations would
  // then write their children and statistics to the same object).
  result->_runtimeInfo = makeShared<RuntimeInformation>();
  result->_rootRuntimeInfo = result->_runtimeInfo;

  auto compareTypes = [this, &result]() {
    const auto& reference = *result;
    return typeid(*this) == typeid(reference);
  };
  AD_CORRECTNESS_CHECK(compareTypes());
  AD_CORRECTNESS_CHECK(result->_executionContext == _executionContext);
  auto areChildrenDifferent = [this, &result]() {
    auto ownChildren = getChildren();
    auto otherChildren = result->getChildren();
    if (ownChildren.size() != otherChildren.size()) {
      return false;
    }
    for (size_t i = 0; i < ownChildren.size(); i++) {
      if (ownChildren.at(i) == otherChildren.at(i)) {
        return false;
      }
    }
    return true;
  };
  AD_CORRECTNESS_CHECK(areChildrenDifferent());
  // Compare the actual mappings, not the lazily computed caches: the original
  // might already have computed its mapping, while the clone has not. The
  // externally visible mappings differ if the clone lost hidden variables.
  AD_CORRECTNESS_CHECK(getInternallyVisibleVariableColumns() ==
                       result->getInternallyVisibleVariableColumns());
  AD_CORRECTNESS_CHECK(getExternallyVisibleVariableColumns() ==
                       result->getExternallyVisibleVariableColumns());
  // For deterministic operations the cache key must be identical in the clone.
  // Non-deterministic operations (BNODE, RAND, UUID, SERVICE, LOAD) may
  // legitimately produce a different cache key on each instantiation, so we
  // do not enforce the equality there.
  AD_EXPENSIVE_CHECK(!isDeterministic() ||
                     getCacheKey() == result->getCacheKey());
  return result;
}

// _____________________________________________________________________________
void Operation::getExternalValues(
    std::vector<ExternalValues*>& externalValues) {
  // Recursively process all children. This is the correct behavior for all
  // classes except `ExternalValues` itself, which overrides this
  // method.
  for (auto* child : getChildren()) {
    AD_CORRECTNESS_CHECK(child != nullptr);
    child->getRootOperation()->getExternalValues(externalValues);
  }
}

// _____________________________________________________________________________
bool Operation::isSortedBy(ql::span<const ColumnIndex> sortColumns) const {
  return qlever::sortHelpers::isSortedBy(resultSortedOn(), sortColumns);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> Operation::makeSortedTree(
    ql::span<const ColumnIndex> sortColumns) const {
  AD_CONTRACT_CHECK(!isSortedBy(sortColumns));
  return std::nullopt;
}

// _____________________________________________________________________________
bool Operation::isDistinctBy(
    ql::span<const ColumnIndex> distinctIndices) const {
  const auto& limit = getLimitOffset()._limit;
  if (limit.has_value() && limit.value() <= 1) {
    return true;
  }
  return isDistinctByImpl(distinctIndices);
}

// _____________________________________________________________________________
bool Operation::isDistinctByImpl(
    [[maybe_unused]] ql::span<const ColumnIndex> distinctIndices) const {
  return false;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> Operation::makeDistinctTree(
    ql::span<const ColumnIndex> distinctIndices) const {
  AD_CONTRACT_CHECK(!isDistinctBy(distinctIndices));
  return std::nullopt;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Operation::makeTreeWithStrippedColumns(
    [[maybe_unused]] const std::set<Variable>& variables) const {
  return std::nullopt;
}

// _____________________________________________________________________________
bool Operation::isDeterministic() const {
  if (!isDeterministicImpl()) {
    return false;
  }
  return ql::ranges::all_of(getChildren(), [](const QueryExecutionTree* child) {
    return child->getRootOperation()->isDeterministic();
  });
}

// _____________________________________________________________________________
bool Operation::isVariableAlwaysDefined(const Variable& variable) const {
  auto columnInfo =
      ad_utility::findOptional(getExternallyVisibleVariableColumns(), variable);
  return columnInfo.has_value() &&
         columnInfo->mightContainUndef_ ==
             ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined;
}

// _____________________________________________________________________________
bool Operation::areVariablesAlwaysDefined(
    const std::vector<const Variable*>& variables) const {
  return ql::ranges::all_of(
      variables, [this](const auto v) { return isVariableAlwaysDefined(*v); });
}

// _____________________________________________________________________________
bool Operation::areVariablesVisible(
    const std::vector<const Variable*>& variables) const {
  const auto& visibleVariables = getExternallyVisibleVariableColumns();
  return ql::ranges::all_of(variables, [&visibleVariables](const auto v) {
    return visibleVariables.contains(*v);
  });
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Operation::cloneWithNewChildren(
    qlm::vector<std::shared_ptr<QueryExecutionTree>>) const {
  AD_THROW(absl::StrCat("`cloneWithNewChildren` is not implemented for ",
                        getDescriptor()));
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Operation::pushDownBindToChild(
    const parsedQuery::Bind& bind,
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children,
    size_t childIndex) const {
  auto& child = children.at(childIndex);
  AD_CORRECTNESS_CHECK(child != nullptr);

  // Refuse a `BIND` of a constant (see the header).
  if (bind._expression.getConstantValue().has_value()) {
    return std::nullopt;
  }

  // Return true iff any of the `children` (except the one at `excludedIndex`,
  // if given) contains `var`. Compare by position, not by identity: the same
  // tree might be used twice.
  auto childrenContain = [&children](const Variable& var,
                                     std::optional<size_t> excludedIndex) {
    for (size_t i = 0; i < children.size(); ++i) {
      const auto& c = children[i];
      if (i != excludedIndex && c != nullptr && c->containsVariable(var)) {
        return true;
      }
    }
    return false;
  };

  // Refuse if any child contains the target.
  //
  // NOTE: For the chosen child, this is also checked (including its hidden
  // variables) by `QueryExecutionTree::makeTreeWithBindColumn` below, but we
  // check all children here for clarity.
  if (childrenContain(bind._target, std::nullopt)) {
    return std::nullopt;
  }

  // Refuse if the chosen child might see different values for the expression
  // variables than this operation does (see the header).
  auto canComputeExpression = ql::ranges::all_of(
      bind._expression.containedVariables(),
      [&child, &childrenContain, childIndex](const Variable* var) {
        return child->getRootOperation()->isVariableAlwaysDefined(*var) ||
               (child->containsVariable(*var) &&
                !childrenContain(*var, childIndex));
      });
  if (!canComputeExpression) {
    return std::nullopt;
  }

  // Push the `BIND` into the chosen child and rebuild this operation with the
  // new child.
  auto newChild = child->makeTreeWithBindColumn(bind);
  if (!newChild.has_value()) {
    return std::nullopt;
  }
  child = std::move(newChild.value());
  return _executionContext->makeShared<QueryExecutionTree>(
      _executionContext, cloneWithNewChildren(std::move(children)));
}

// _____________________________________________________________________________
std::optional<Operation::TreeWithStreamedScan>
Operation::tryCopyPathToStreamedScan(const QueryExecutionTree& tree,
                                     const Variable& variable) {
  const auto& root = *tree.getRootOperation();
  // The common conditions from the header.
  auto column = tree.getVariableColumnOrNullopt(variable);
  const auto& sortedOn = tree.resultSortedOn();
  bool isSortedOnVariable = column.has_value() && !sortedOn.empty() &&
                            sortedOn.front() == column.value();
  if (!isSortedOnVariable || !root.getLimitOffset().isUnconstrained() ||
      root.precomputedResultBecauseSiblingOfService_.has_value() ||
      root.isResultInCache()) {
    return std::nullopt;
  }
  auto result = root.copyPathToStreamedScan(variable);
  if (!result.has_value()) {
    return std::nullopt;
  }
  auto& newRoot = *result->tree_->getRootOperation();
  // The new root is built from scratch, so it has to hide the variables that
  // `root` hides (if `root` is the root of a subquery).
  root.keepHiddenVariablesHidden(newRoot);
  AD_CORRECTNESS_CHECK(result->tree_->getVariableColumns() ==
                       tree.getVariableColumns());
  // Each new operation below `newRoot` is the root of a result of this
  // function, because the overrides of `copyPathToStreamedScan` rebuild
  // their child via this function. So none of the new operations stores its
  // result in the cache.
  newRoot.disableStoringInCache();
  auto oldChildren = root.getChildren();
  AD_CORRECTNESS_CHECK(ql::ranges::all_of(
      newRoot.getChildren(), [&oldChildren](const QueryExecutionTree* child) {
        return ad_utility::contains(oldChildren, child) ||
               !child->getRootOperation()->canResultBeCached_;
      }));
  return result;
}

// _____________________________________________________________________________
std::optional<Operation::TreeWithStreamedScan>
Operation::copyPathToStreamedScanInChild(
    const Variable& variable,
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children,
    size_t childIndex) const {
  // A `SERVICE` sibling may compute the chosen child before the join reads it
  // (see `Service::precomputeSiblingResult`), which would consume the scan
  // ahead of the join.
  for (size_t i = 0; i < children.size(); ++i) {
    if (i != childIndex &&
        Service::mayPrecomputeSibling(children.at(i)->getRootOperation())) {
      return std::nullopt;
    }
  }
  auto& child = children.at(childIndex);
  AD_CORRECTNESS_CHECK(child != nullptr);
  auto newChild = tryCopyPathToStreamedScan(*child, variable);
  if (!newChild.has_value()) {
    return std::nullopt;
  }
  child = newChild->tree_;
  auto result = _executionContext->makeShared<QueryExecutionTree>(
      _executionContext, cloneWithNewChildren(std::move(children)));
  // The parent of this operation has already computed its columns, so they
  // must not change. Neither must the rebuilt operation replace the new child
  // (then the new scan wouldn't be computed). For the overrides so far, this
  // never happens: the new child has the same cache key and columns as the old
  // one, so e.g. `Join` makes the same choices when ordering its children.
  // This check is a safeguard for future overrides. The hidden variables are
  // hidden by `tryCopyPathToStreamedScan`.
  const auto& newRoot = *result->getRootOperation();
  if (newRoot.getInternallyVisibleVariableColumns() !=
          getInternallyVisibleVariableColumns() ||
      newRoot.getResultSortedOn() != getResultSortedOn() ||
      !ad_utility::contains(newRoot.getChildren(), newChild->tree_.get())) {
    return std::nullopt;
  }
  return TreeWithStreamedScan{std::move(result), std::move(newChild->scan_)};
}

// _____________________________________________________________________________
std::shared_ptr<const Result> Operation::getLazyResultWithRuntimeJoinFilter(
    std::shared_ptr<const Result>& left, ColumnIndex leftJoinColumn,
    std::shared_ptr<QueryExecutionTree>& right, const Variable& joinVariable,
    bool filterJoinSide) {
  // With `pinSubtrees`, `right` is computed fully materialized (which ignores
  // the filter) and pinned in the cache, which the copy of `right` isn't.
  auto& oldRoot = *right->getRootOperation();
  if (!getRuntimeParameter<&RuntimeParameters::runtimeJoinFilter_>() ||
      _executionContext->_pinSubtrees ||
      oldRoot.runtimeInfo().status_ != RuntimeInformation::Status::notStarted) {
    return right->getResult(true);
  }
  auto newRight = tryCopyPathToStreamedScan(*right, joinVariable);
  if (!newRight.has_value()) {
    return right->getResult(true);
  }
  // The filter is only added once the tree is final, so it always restricts
  // the scan that is computed.
  auto& scan = *newRight->scan_;
  auto newLeft =
      scan.addRuntimeJoinFilterIfPresent(left, leftJoinColumn, filterJoinSide);
  if (!newLeft) {
    return right->getResult(true);
  }
  left = std::move(newLeft);

  // The new subtree replaces the old one also in the runtime information: its
  // root takes over the runtime information of the old root, which the runtime
  // information of this operation points to. Only the operations on the path
  // to the new scan are new, the others keep their runtime information.
  auto& newRoot = *newRight->tree_->getRootOperation();
  newRoot._runtimeInfo = oldRoot._runtimeInfo;
  newRoot.createRuntimeInfoFromEstimates(oldRoot._rootRuntimeInfo, true);
  right = std::move(newRight->tree_);

  auto result = right->getResult(true);
  // A fully materialized result is complete, so the scan won't be read any
  // more, or has never been read, e.g. because an operation on the path to it
  // was read from the cache after all (by a race with another query). Then the
  // filter must not wait for the scan.
  if (result->isFullyMaterialized()) {
    scan.disableRuntimeJoinFilterIfPresent();
  }
  return result;
}

// _____________________________________________________________________________
bool Operation::isResultInCache() const {
  if (_executionContext->disableCaching()) {
    return false;
  }
  return _executionContext->getQueryTreeCache().cacheContains(
      {std::string{getCacheKey()}, locatedTriplesState().index_});
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Operation::pushDownBindToAnyChild(
    const parsedQuery::Bind& bind,
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const {
  AD_CORRECTNESS_CHECK(ql::ranges::all_of(
      children, [](const auto& child) { return child != nullptr; }));
  for (size_t i = 0; i < children.size(); ++i) {
    if (auto result = pushDownBindToChild(bind, children, i)) {
      return result;
    }
  }
  return std::nullopt;
}

// _____________________________________________________________________________
bool Operation::columnContainsOnlyKnowledgeGraphNodes(
    const Variable& variable) const {
  AD_CONTRACT_CHECK(getExternallyVisibleVariableColumns().contains(variable));
  // Returning false never leads to a wrong result, but it might be
  // inefficient.
  if (!isVariableAlwaysDefined(variable) ||
      ql::ranges::none_of(getChildren(), [&variable](const auto* child) {
        return child->getVariableColumnOrNullopt(variable).has_value();
      })) {
    return false;
  }
  return ql::ranges::all_of(getChildren(), [&variable](const auto* child) {
    return !child->getVariableColumnOrNullopt(variable).has_value() ||
           child->getRootOperation()->columnContainsOnlyKnowledgeGraphNodes(
               variable);
  });
}
