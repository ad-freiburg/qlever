// Copyright 2011 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de> [2011 - 2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de> [2017 - 2024]

#ifndef QLEVER_SRC_ENGINE_QUERYEXECUTIONCONTEXT_H
#define QLEVER_SRC_ENGINE_QUERYEXECUTIONCONTEXT_H

#include <gtest/gtest_prod.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "backports/asio.h"
#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "engine/Result.h"
#include "engine/operation/RuntimeInformation.h"
#include "global/Id.h"
#include "index/DeltaTriples.h"
#include "index/Index.h"
#include "index/SortConfig.h"
#include "util/AllocateShared.h"
#include "util/Cache.h"
#include "util/CancellationHandle.h"
#include "util/ConcurrentCache.h"
#include "util/DefaultedHash.h"
#include "util/Executor.h"

// The value of the `QueryResultCache` below. It consists of a `Result` together
// with its `RuntimeInfo`.
class CacheValue {
 private:
  std::shared_ptr<Result> result_;
  RuntimeInformation runtimeInfo_;

 public:
  explicit CacheValue(Result result, RuntimeInformation runtimeInfo)
      : result_{std::make_shared<Result>(std::move(result))},
        runtimeInfo_{std::move(runtimeInfo)} {}

  CacheValue(CacheValue&&) = default;
  CacheValue(const CacheValue&) = delete;
  CacheValue& operator=(CacheValue&&) = default;
  CacheValue& operator=(const CacheValue&) = delete;

  const Result& resultTable() const noexcept { return *result_; }

  std::shared_ptr<const Result> resultTablePtr() const noexcept {
    return result_;
  }

  const RuntimeInformation& runtimeInfo() const noexcept {
    return runtimeInfo_;
  }

  CPP_template(typename IdTableT)(requires IdTableLike<IdTableT>)
  static ad_utility::MemorySize getSize(const IdTableT& idTable) {
    return ad_utility::MemorySize::bytes(idTable.size() * idTable.numColumns() *
                                         BYTES_PER_ID_COLUMN_ENTRY);
  }

  // Calculates the `MemorySize` taken up by an instance of `CacheValue`.
  struct SizeGetter {
    ad_utility::MemorySize operator()(const CacheValue& cacheValue) const {
      if (const auto& resultPtr = cacheValue.result_; resultPtr) {
        return getSize(resultPtr->idTableView());
      } else {
        return 0_B;
      }
    }
  };
};

// The key for the `QueryResultCache` below. It consists of a `string` (the
// actual cache key of a `QueryExecutionTree`), the index of the
// `LocatedTriplesSnapshot` that was used to create the corresponding value, and
// a sort order. That way, two identical trees with different snapshot indices
// will have a different cache key. This has the (desired!) effect that UPDATE
// requests correctly invalidate preexisting cache results.
//
// The cache key of a `QueryExecutionTree` doesn't contain the order of the
// rows of its result (for example, a `Sort` has the same cache key as its
// child), so the cache can contain the result of the same cache key in
// several sort orders. For a lookup, the `sortedOn_` columns are the required
// sort order: every cached result for the same `key_` and
// `locatedTriplesSnapshotIndex_` that is sorted by `sortedOn_` (or by more
// columns that start with `sortedOn_`) is a match, in particular, every cached
// result matches an empty `sortedOn_`. For a cached result, the `sortedOn_`
// columns are its actual sort order (see `QueryCacheKeyVariantTraits`).
//
// TODO<RobinTF> Support heterogeneous lookup in the `QueryResultCache` (e.g.
// with a key that holds a `std::string_view`), s.t. the lookups (e.g. in
// `QueryExecutionTree::readFromCache`) don't have to copy the cache key of
// the operation (which is a `qlm::string`) into a `std::string`. This also
// applies to the index of the sort orders in the `ConcurrentCache`, whose
// lookups copy the key once more (see `QueryCacheKeyVariantTraits::baseKey`).
struct QueryCacheKey {
  std::string key_;
  size_t locatedTriplesSnapshotIndex_ = 0;
  std::vector<ColumnIndex> sortedOn_;

  // Required by the priority queue of the `LRUCache`.
  QueryCacheKey() = default;
  // The `sortedOn` columns have no default on purpose, because an empty sort
  // order matches the results in all sort orders.
  QueryCacheKey(std::string key, size_t locatedTriplesSnapshotIndex,
                ql::span<const ColumnIndex> sortedOn)
      : key_{std::move(key)},
        locatedTriplesSnapshotIndex_{locatedTriplesSnapshotIndex},
        sortedOn_{sortedOn.begin(), sortedOn.end()} {}

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(QueryCacheKey, key_,
                                              locatedTriplesSnapshotIndex_,
                                              sortedOn_)

  QL_DEFINE_DEFAULTED_HASH(QueryCacheKey, key_, locatedTriplesSnapshotIndex_,
                           sortedOn_)
};

// The `VariantTraits` (see `ad_utility::ConcurrentCache`) of the
// `QueryResultCache` below, which make the cache store a result under its
// actual sort order and return it for every lookup of a sort order that is a
// prefix of it (see `QueryCacheKey`).
struct QueryCacheKeyVariantTraits {
  static constexpr bool hasVariants = true;
  using BaseKey = std::pair<std::string, size_t>;

  // Return the cache key without the sort order.
  static BaseKey baseKey(const QueryCacheKey& key) {
    return {key.key_, key.locatedTriplesSnapshotIndex_};
  }

  // Return `true` iff the sort order of the `requestedKey` is a prefix of the
  // sort order of the `entryKey`.
  static bool satisfies(const QueryCacheKey& entryKey,
                        const QueryCacheKey& requestedKey);

  // Return the `requestedKey` with the actual sort order of the `value`.
  static QueryCacheKey storageKey(const QueryCacheKey& requestedKey,
                                  const CacheValue& value);
};

// Threadsafe LRU cache for (partial) query results, that
// checks on insertion, if the result is currently being computed
// by another query.
using QueryResultCache = ad_utility::ConcurrentCache<
    ad_utility::LRUCache<QueryCacheKey, CacheValue, CacheValue::SizeGetter>,
    QueryCacheKeyVariantTraits>;

// Forward declaration because of cyclic dependency
class NamedResultCache;
class MaterializedViewsManager;

// Execution context for queries. Holds a `std::shared_ptr` to the `Index`
// and `MaterializedViewsManager` to ensure that they stay alive as long as
// this context is alive.
class QueryExecutionContext
    : public std::enable_shared_from_this<QueryExecutionContext> {
 public:
  enum struct DisableCaching { True, False, FromRuntimeParameter };
  QueryExecutionContext(
      std::shared_ptr<const Index> index, QueryResultCache* const cache,
      ad_utility::AllocatorWithLimit<Id> allocator,
      NamedResultCache* namedResultCache,
      std::shared_ptr<MaterializedViewsManager> materializedViewsManager,
      qlever::Executor executor,
      std::function<void(std::string)> updateCallback =
          [](std::string) { /* No-op by default for testing */ },
      bool pinSubtrees = false, bool pinResult = false,
      DisableCaching = DisableCaching::FromRuntimeParameter,
      bool disableMaterializedViewRewriting = false,
      ad_utility::SharedCancellationHandle cancellationHandle =
          std::make_shared<ad_utility::CancellationHandle<>>());

  QueryResultCache& getQueryTreeCache() { return *_subtreeCache; }

  [[nodiscard]] const Index& getIndex() const { return *_index; }

  const LocatedTriplesState& locatedTriplesState() const {
    AD_CORRECTNESS_CHECK(locatedTriplesSharedState_ != nullptr);
    return *locatedTriplesSharedState_;
  }

  LocatedTriplesSharedState locatedTriplesSharedState() const {
    return locatedTriplesSharedState_;
  }

  // Set the `LocatedTriplesSharesdState` for evaluating queries. The new
  // state will be used for evaluating queries after this call.
  //
  // NOTE: This is a dangerous function. It may only be called if no query with
  // the context is currently running.
  //
  // This function is only needed for chained updates, which have to see the
  // effect of previous updates but use the same execution context. Chained
  // updates are processed strictly sequentially, so this use case works.
  void setLocatedTriplesForEvaluation(
      LocatedTriplesSharedState locatedTriplesSharedState) {
    locatedTriplesSharedState_ = std::move(locatedTriplesSharedState);
  }

  void clearCacheUnpinnedOnly() { getQueryTreeCache().clearUnpinnedOnly(); }

  const ad_utility::AllocatorWithLimit<Id>& getAllocator() const {
    return _allocator;
  }

  // define a `makeShared` member function that has the same interface as
  // `std::make_shared`, but allocates via the `getAllocator()` (see
  // `util/AllocateShared.h`).
  DEFINE_MAKE_SHARED_MEMBER(getAllocator())

  // Serialize the given `runtimeInformation` to a JSON string and send it
  // using `updateCallback_`. If `sendPriority` is set to `IfDue`, this only
  // happens if the last update was sent more than `websocketUpdateInterval_`
  // ago; if it is set to `Always`, the update is always sent.
  void signalQueryUpdate(const RuntimeInformation& runtimeInformation,
                         RuntimeInformation::SendPriority sendPriority) const;

  // Information about the planning of the query (the time and the details).
  // Once set, `signalQueryUpdate` sends it along with every
  // update, as the key `meta` of the runtime information, like the result in
  // the `application/qlever-results+json` format does.
  void setQueryPlanningInfo(QueryPlanningInfo info) {
    queryPlanningInfo_ = std::move(info);
  }

  bool _pinSubtrees;
  bool _pinResult;

  // If true, then caching is disabled for all operations. This means that all
  // operations that use this `QueryExecutionContext` will neither read from nor
  // write to the cache. This avoids in particular the overhead of computing
  // cache keys for operations.
  bool disableCaching() const { return disableCaching_; }

  void setDisableCachingOnlyForTesting(bool disableCaching) {
    disableCaching_ = disableCaching;
  }

  // If materialized view rewriting is active. The global configuration is
  // already taken into account by the return value.
  bool disableMaterializedViewRewriting() const {
    return disableMaterializedViewRewriting_;
  }

  // Set this to `true` to enforce materialized view rewriting to be disabled.
  // If set to `false`, the global configuration will be used. In particular, if
  // the global configuration disables rewriting, setting this to `false` does
  // not enable rewriting.
  void setDisableMaterializedViewRewriting(
      bool disableMaterializedViewRewriting);

  // Whether a materialized view's own defining query is currently being
  // planned to compute its cache key (see `MaterializedView::computeCacheKey`).
  // This is unrelated to the `enable-materialized-view-query-rewrite` runtime
  // parameter: it is only used to detect (and reject) the case where a view's
  // query references another materialized view, which would otherwise
  // deadlock on the write lock for the loaded views.
  bool isAnalyzingMaterializedViewQuery() const {
    return isAnalyzingMaterializedViewQuery_;
  }

  void setIsAnalyzingMaterializedViewQuery(bool isAnalyzing) {
    isAnalyzingMaterializedViewQuery_ = isAnalyzing;
  }

  // If false, then no updates of the runtime information should be sent via the
  // websocket connection for performance reasons.
  bool areWebsocketUpdatesEnabled() const {
    return areWebsocketUpdatesEnabled_;
  }

  // Access the cache for explicitly named query.
  NamedResultCache& namedResultCache() { return *namedResultCache_; }

  // Get a reference to the `MaterializedViewsManager`.
  const MaterializedViewsManager& materializedViewsManager() const {
    return *materializedViewsManager_;
  }

  // If `pinResultWithName_` is set, then the result of the query that is
  // executed using this context will be stored in the `namedQueryCache()` using
  // the string given in `PinResultWithName` as the query name. If
  // `geoIndexVar_` is also set, a geo index is built and cached in-memory on
  // the column of this variable. If `geoIndexSimplificationInMeters_` is also
  // set, the indexed geometries are simplified before indexing using the
  // Douglas-Peucker algorithm with the given maximum error in meters.
  // If `pinResultWithName_` is `nullopt`, no pinning is done.
  struct PinResultWithName {
    std::string name_;
    std::optional<Variable> geoIndexVar_ = std::nullopt;
    std::optional<double> geoIndexSimplificationInMeters_ = std::nullopt;

    QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(PinResultWithName, name_,
                                                geoIndexVar_,
                                                geoIndexSimplificationInMeters_)
  };

  // Accessors; see `pinResultWithName_` for an explanation.
  auto& pinResultWithName() { return pinResultWithName_; }
  const auto& pinResultWithName() const { return pinResultWithName_; }

  // The context of the `LocalVocabEntry`s that belong to this query's index.
  const LocalVocabContext& getLocalVocabContext() const {
    return getIndex().getLocalVocabContext();
  }

  // The executor on which the operations of this query run their parallel
  // work (for example, the reading and decompressing of the blocks of lazy
  // index scans). The server uses an executor that limits the number of
  // threads that a single query may use at the same time (see
  // `max-num-threads-per-query`).
  const qlever::Executor& executor() const { return executor_; }

  // How the in-memory sorts of this query run in parallel (see
  // `IdTableUtils::sort`), created by
  // `makeSortConfig(executor(), cancellationHandle())` when this context is
  // constructed, such that the sorts can be cancelled together with the query.
  const SortConfig& sortConfig() const { return sortConfig_; }

  // Return a `SortConfig` for sorting on the `executor`, the number of tasks
  // of which is the runtime parameter `sort-num-tasks-in-flight`, and which
  // checks the `cancellationHandle`.
  static SortConfig makeSortConfig(
      qlever::Executor executor,
      ad_utility::SharedCancellationHandle cancellationHandle);

  // The cancellation handle of the query that is executed using this context.
  // All operations of the query (including the ones that are created during
  // its execution) check this handle. By default (see the constructor), this
  // is a handle that is never cancelled.
  const ad_utility::SharedCancellationHandle& cancellationHandle() const {
    return cancellationHandle_;
  }

 private:
  // Helper functions to avoid including `global/RuntimeParameters.h` in this
  // header.
  static bool areWebSocketUpdatesEnabled();
  static std::chrono::milliseconds websocketUpdateInterval();

  // Shared pointer to the `Index` to ensure that it stays alive as long as
  // this context is alive.
  std::shared_ptr<const Index> _index;

  // When the `QueryExecutionContext` is constructed, get a stable read-only
  // snapshot of the current (located) delta triples. These can then be used
  // by the respective query without interfering with further incoming
  // update operations.
  LocatedTriplesSharedState locatedTriplesSharedState_{
      _index->deltaTriplesManager().getCurrentLocatedTriplesSharedState()};
  QueryResultCache* const _subtreeCache;
  // allocators are copied but hold shared state
  ad_utility::AllocatorWithLimit<Id> _allocator;
  std::function<void(std::string)> updateCallback_;

  // Cache the state of both runtime parameters to reduce the contention of the
  // mutex. `areWebsocketUpdatesEnabled_` is exposed so it can be disabled at a
  // later point in time.
 public:
  // Store the value of the `websocketUpdatesEnabled` runtime parameter. This
  // avoid synchronization overhead on each access and allows us to change the
  // value during query execution.
  bool areWebsocketUpdatesEnabled_ = areWebSocketUpdatesEnabled();

 private:
  // Store the value of the `websocketUpdateInterval` runtime parameter, for
  // the same reasons as above.
  std::chrono::milliseconds websocketUpdateInterval_ =
      websocketUpdateInterval();

  // The cache for named results.
  NamedResultCache* namedResultCache_;

  // Name (and optional variable for geometry index) under which the result of
  // the query that is executed using this context should be cached. When
  // `std::nullopt`, the result is not cached.
  std::optional<PinResultWithName> pinResultWithName_ = std::nullopt;

  // Shared pointer to the `MaterializedViewsManager` to ensure that it stays
  // alive as long as this context is alive.
  std::shared_ptr<MaterializedViewsManager> materializedViewsManager_;

  // See the documentation for the getter with the same name above;
  bool disableCaching_ = false;

  // The last point in time when a websocket update was sent. This is used for
  // limiting the update frequency when `sendPriority` is `IfDue`.
  mutable std::chrono::steady_clock::time_point lastWebsocketUpdate_ =
      std::chrono::steady_clock::time_point::min();

  // See `setQueryPlanningInfo`.
  std::optional<QueryPlanningInfo> queryPlanningInfo_;

  // Disable the automatic rewriting of joins to materialized views. This also
  // deactivates the check for materialized view rewriting of
  // `QueryExecutionTree` by cache key. This is needed in
  // `MaterializedView::computeCacheKey` to prevent a deadlock.
  bool disableMaterializedViewRewriting_ = false;

  // See the documentation for the getter with the same name above.
  bool isAnalyzingMaterializedViewQuery_ = false;

  // See the documentation for the getter with the same name above.
  qlever::Executor executor_;

  // See the documentation for the getter with the same name above.
  ad_utility::SharedCancellationHandle cancellationHandle_;

  // See the documentation for the getter with the same name above. Declared
  // after `executor_` and `cancellationHandle_`, from which it is created.
  SortConfig sortConfig_ = makeSortConfig(executor_, cancellationHandle_);
};

#endif  // QLEVER_SRC_ENGINE_QUERYEXECUTIONCONTEXT_H
