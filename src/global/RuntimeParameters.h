//   Copyright 2024, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#ifndef QLEVER_RUNTIMEPARAMETERS_H
#define QLEVER_RUNTIMEPARAMETERS_H

#include <algorithm>
#include <optional>

#include "global/Constants.h"
#include "index/ConstantsIndexBuilding.h"
#include "util/Log.h"
#include "util/Parameters.h"
#include "util/Synchronized.h"

// A set of parameters that can be accessed with a runtime and a compile time
// interface. They are currently managed using a synchronized singleton for the
// complete QLever instance.
struct RuntimeParameters {
  using Bool = ad_utility::detail::parameterShortNames::Bool;
  template <typename DurationTp>
  using Duration =
      ad_utility::detail::parameterShortNames::DurationParameter<DurationTp>;
  using MemorySizeParameter =
      ad_utility::detail::parameterShortNames::MemorySizeParameter;
  using Double = ad_utility::detail::parameterShortNames::Double;
  using SizeT = ad_utility::detail::parameterShortNames::SizeT;
  using String = ad_utility::detail::parameterShortNames::String;
  using SpaceSeparatedStrings =
      ad_utility::detail::parameterShortNames::SpaceSeparatedStrings;
  using DeduplicationMode = ad_utility::DeduplicationMode;
  using DeduplicationModeParameter =
      ad_utility::detail::parameterShortNames::DeduplicationModeParameter;

  using LogLevelParameter =
      ad_utility::Parameter<LogLevel, LogLevel::FromString, LogLevel::ToString>;

  // ___________________________________________________________________________
  // IMPORTANT NOTE: IF YOU ADD PARAMETERS BELOW, ALSO REGISTER THEM IN THE
  // CONSTRUCTOR, S.T. THEY CAN ALSO BE ACCESSED VIA THE RUNTIME INTERFACE.
  // ___________________________________________________________________________

  // If set, then unneeded variables will not be emitted as the result of
  // each operation.
  // This makes the queries faster, but leads to more cache misses if e.g.
  // variables in a SELECT clause change
  // between otherwise equal queries.
  Bool stripColumns_{false, "strip-columns"};

  SizeT cacheMaxNumEntries_{1000, "cache-max-num-entries"};

  // The total amount of memory that may be used for query processing and
  // caching (the `--memory-for-queries` option of `qlever-server`, called
  // `MEMORY_FOR_QUERIES` in a Qleverfile). Increasing it at runtime always
  // succeeds. Decreasing it requires the freed part to be currently unused,
  // otherwise the change is rejected.
  MemorySizeParameter memoryForQueries_{DEFAULT_MEM_FOR_QUERIES,
                                        "memory-for-queries"};

  MemorySizeParameter cacheMaxSize_{ad_utility::MemorySize::gigabytes(30),
                                    "cache-max-size"};
  MemorySizeParameter cacheMaxSizeSingleEntry_{
      ad_utility::MemorySize::gigabytes(5), "cache-max-size-single-entry"};
  // The number of blocks that a lazy index scan reads and decompresses on the
  // global thread pool ahead of its consumer. The value must be at least `1`
  // (enforced by a parameter constraint). The default of `20` keeps the
  // prefetch depth that the scans had with threads of their own (2 threads
  // plus a queue of 20 blocks). Smaller values measurably slow down queries
  // with prefiltered joins on large relations, because their consumer
  // processes the blocks in bursts.
  SizeT lazyIndexScanNumBlocksInFlight_{20,
                                        "lazy-index-scan-num-blocks-in-flight"};
  // The maximum number of tasks that a single query runs at the same time on
  // the global thread pool (for example, reading and decompressing the blocks
  // of its lazy index scans). This keeps a single expensive query from
  // occupying all the threads of the pool. The value must be at least `1`
  // (enforced by a parameter constraint).
  SizeT maxNumThreadsPerQuery_{6, "max-num-threads-per-query"};
  // The maximum number of tasks that a runtime index rebuild (see
  // `IndexRebuilder`) runs at the same time on the global thread pool. A value
  // of 0 means "no limit".
  //
  // NOTE 1: The limit applies to the rebuild as a whole and not to its
  // individual scans and writers: the reading and decompressing of the blocks
  // of the old permutations (also for the recomputation of the statistics) and
  // the compressing and writing of the blocks of the new ones share it, so
  // each of them may use as many threads as are currently free within it. Not
  // covered are the threads that remap the triples of each permutation (they
  // are not on the pool) and the sorting of the twin relations of large
  // relations (see `PermutationWriter`), which uses the pool directly.
  //
  // NOTE 2: This is the analogue of `max-num-threads-per-query` for the
  // rebuild. When the pool is idle, the rebuild uses this many of its threads,
  // and when the pool is busy, it shares them with the queries.
  SizeT rebuildIndexMaxNumThreads_{0, "rebuild-index-max-num-threads"};
  // The share (in percent) of the threads of the executor of the `Qlever`
  // instance that the background work gets when the foreground work (all the
  // rest, in particular the queries) competes for the threads. The foreground
  // work gets the rest. When there is no competition, either of them may use
  // all the threads. Currently, the only background work is a runtime index
  // rebuild (see also `rebuild-index-max-num-threads`), but more may be added
  // in the future. Must be strictly between 0 and 100, fractions like `12.5`
  // are allowed.
  Double backgroundThreadSharePercent_{25.0, "background-thread-share-percent"};
  // The maximum number of permutation pairs (PSO+POS, SPO+SOP, OPS+OSP, and
  // the internal PSO+POS) that a runtime index rebuild processes in
  // parallel. Each pair costs several CPU cores, several GB/s of memory
  // bandwidth, and L3 cache, so lowering this value is THE knob for trading
  // rebuild duration against interference with concurrent queries and
  // updates. A value of 0 means "no limit" (all pairs in parallel).
  SizeT rebuildMaxConcurrentPermutationPairs_{
      0, "rebuild-max-concurrent-permutation-pairs"};
  Duration<std::chrono::seconds> defaultQueryTimeout_{std::chrono::seconds(30),
                                                      "default-query-timeout"};
  // If set to `false`, the queries sent to the server are executed without
  // the delta triples, that is, on the index as it was built (or last
  // rebuilt). Updates are still processed and always see the delta triples.
  // Can be overridden for a single query with the URL parameter
  // `use-delta-triples`.
  Bool useDeltaTriplesDefault_{true, "use-delta-triples-default"};
  // When all threads of the query thread pool (`-j`, `NUM_THREADS` in the
  // Qleverfile) are busy, a query waits at most this long for one of them to
  // become free. After that, it is rejected with the HTTP status code
  // `query-queue-full-status-code` and a `Retry-After` header of
  // `query-queue-full-retry-after`. A value of 0 means "wait indefinitely".
  // Queries with a valid access token always wait indefinitely.
  //
  // NOTE: Without the limit, the queries of an overloaded server pile up in
  // the queue of the pool, where each of them uses up its timeout without
  // doing any work, and the clients see slow answers instead of a fast
  // rejection that they can react to.
  Duration<std::chrono::milliseconds> queryQueueMaxWait_{
      std::chrono::milliseconds(1000), "query-queue-max-wait"};
  SizeT queryQueueFullStatusCode_{429, "query-queue-full-status-code"};
  Duration<std::chrono::seconds> queryQueueFullRetryAfter_{
      std::chrono::seconds(5), "query-queue-full-retry-after"};
  // The queries of one client (identified by the `X-Client-Entity` header of
  // the request, or by its `X-Real-IP` header if there is none) may run for at
  // most `client-query-time-budget` in total during
  // any time window of length `client-query-time-window`. A further query of
  // that client is rejected with the HTTP status code 429 and a `Retry-After`
  // header that says when the client is within its budget again. A budget of
  // 0 means "no limit". Queries with a valid access token and requests without
  // both headers are never limited.
  //
  // NOTE: Both headers must be set by a proxy in front of the server that
  // overwrites what the client sends. With `X-Client-Entity`, the proxy can
  // give several addresses (for example, those of one crawler) one budget.
  //
  // NOTE: The time that counts is the time from when the query starts to run
  // on a thread of the query thread pool until its result has been sent, in
  // particular a query that runs into its timeout counts with the whole
  // timeout.
  Duration<std::chrono::seconds> clientQueryTimeBudget_{
      std::chrono::seconds(0), "client-query-time-budget"};
  Duration<std::chrono::seconds> clientQueryTimeWindow_{
      std::chrono::seconds(180), "client-query-time-window"};
  // A second budget of the same kind, which holds in addition to the first.
  // It is meant for a longer window with a budget that is proportionally
  // smaller (for example, 30 seconds per minute and 10 minutes per hour). This
  // limits a client that uses up the first budget all the time (a crawler),
  // but not a client that does so only now and then (a person).
  Duration<std::chrono::seconds> clientQueryTimeLongBudget_{
      std::chrono::seconds(0), "client-query-time-long-budget"};
  Duration<std::chrono::seconds> clientQueryTimeLongWindow_{
      std::chrono::seconds(3600), "client-query-time-long-window"};
  SizeT lazyIndexScanMaxSizeMaterialization_{
      1'000'000, "lazy-index-scan-max-size-materialization"};
  Bool useBinsearchTransitivePath_{true, "use-binsearch-transitive-path"};
  Bool groupByHashMapEnabled_{false, "group-by-hash-map-enabled"};
  Bool groupByDisableIndexScanOptimizations_{
      false, "group-by-disable-index-scan-optimizations"};
  SizeT serviceMaxValueRows_{10'000, "service-max-value-rows"};
  SizeT serviceMaxRedirects_{1, "service-max-redirects"};
  SizeT queryPlanningBudget_{1500, "query-planning-budget"};
  Bool throwOnUnboundVariables_{false, "throw-on-unbound-variables"};

  // Control up until which size lazy results should be cached. Caching
  // does cause significant overhead for this case.
  MemorySizeParameter cacheMaxSizeLazyResult_{
      ad_utility::MemorySize::megabytes(5), "cache-max-size-lazy-result"};

  // Control if websockets are enable to post live query updates, and if they
  // are control the throttle of how many request can be sent at once.
  Bool websocketUpdatesEnabled_{true, "websocket-updates-enabled"};
  Duration<std::chrono::milliseconds> websocketUpdateInterval_{
      std::chrono::milliseconds(50), "websocket-update-interval"};
  // When the result of an index scan is smaller than a single block, then
  // its size estimate will be the size of the block divided by this
  // value.
  SizeT smallIndexScanSizeEstimateDivisor_{
      5, "small-index-scan-size-estimate-divisor"};
  // Determines whether the cost estimate for a cached subtree should be
  // set to zero in query planning.
  Bool zeroCostEstimateForCachedSubtree_{
      false, "zero-cost-estimate-for-cached-subtree"};
  // Maximum size for the body of requests that the server will process.
  MemorySizeParameter requestBodyLimit_{ad_utility::MemorySize::gigabytes(1),
                                        "request-body-limit"};
  // SERVICE operations are not cached by default, but can be enabled
  // which has the downside that the sibling optimization where VALUES are
  // dynamically pushed into `SERVICE` is no longer used.
  Bool cacheServiceResults_{false, "cache-service-results"};
  // If set to `true`, we expect the contents of URLs loaded via a LOAD to
  // not change over time. This enables caching of LOAD operations.
  Bool cacheLoadResults_{false, "cache-load-results"};
  // If set to `true`, several exceptions will silently be ignored and a
  // dummy result will be returned instead.
  // This mode should only be activated when running the syntax tests of
  // the SPARQL conformance test suite.
  Bool syntaxTestMode_{false, "syntax-test-mode"};
  // If set to `true`, then a division by zero in an expression will lead
  // to an
  // expression error, meaning that the result is undefined. If set to
  // false,
  // the result will be `NaN` or `infinity` respectively.
  Bool divisionByZeroIsUndef_{true, "division-by-zero-is-undef"};

  // If set to `true`, an invalid WKT literal that is given inline in the query
  // (directly or via `VALUES`) as an argument of a GeoSPARQL function is an
  // error during query parsing. If set to `false`, the function call is an
  // expression error (the result is undefined), as specified by GeoSPARQL 1.1.
  Bool throwOnInvalidWkt_{false, "throw-on-invalid-wkt"};

  // If set to `true`, the contained `FILTER` expressions in the query
  // try to set and apply a corresponding `PrefilterExpression` (see
  // `PrefilterExpressionIndex.h`) on its variable-related `IndexScan`
  // operation.
  //
  // If set to `false`, the queries `FILTER` expressions omit setting and
  // applying `PrefilterExpression`s. This is useful to set a
  // prefilter-free baseline, or for debugging, as wrong results may be
  // related to the `PrefilterExpression`s.
  Bool enablePrefilterOnIndexScans_{true, "enable-prefilter-on-index-scans"};
  // The query planner evaluates a small part of a query at planning time if
  // that gives it the rectangle of a geometry variable of a spatial join
  // (see `QueryPlanner::applyGeoRectanglePrefilters`), but only if the size
  // and the cost estimates of the cheapest plan of that part are at most
  // these values.
  SizeT geoPrefilterPlanningMaxRows_{1'000, "geo-prefilter-planning-max-rows"};
  SizeT geoPrefilterPlanningMaxCost_{10'000'000,
                                     "geo-prefilter-planning-max-cost"};
  // The maximum number of threads to be used by the spatial join algorithms.
  SizeT spatialJoinMaxNumThreads_{8, "spatial-join-max-num-threads"};
  // If `true`, a spatial join with the `libspatialjoin` algorithm whose one
  // side is a single point or polygon and whose other side consists of
  // points checks the points directly, without `libspatialjoin` (see
  // `FixedGeometryAlgorithm`). The results are the same; `false` is useful
  // for comparing the two.
  Bool spatialJoinFixedGeometryAlgorithm_{
      true, "spatial-join-fixed-geometry-algorithm"};
  // The maximum number of tasks of the parallel counting loops of the pattern
  // trick (see `CountAvailablePredicates`) that run at the same time. They run
  // on the query's executor, so `max-num-threads-per-query` still bounds the
  // threads. The value `0` means the number of logical cores of the machine.
  // The default of `3` captures most of the speedup, with quickly diminishing
  // returns for more tasks.
  SizeT patternTrickNumTasksInFlight_{3, "pattern-trick-num-tasks-in-flight"};
  // A hint for how many tasks of the in-memory sort of intermediate results
  // (see `IdTableUtils::sort`) run at the same time. They run on the query's
  // executor, so `max-num-threads-per-query` still bounds the threads. Must be
  // strictly positive; `1` means that the sort runs sequentially.
  SizeT sortNumTasksInFlight_{3, "sort-num-tasks-in-flight"};
  // The maximum size of the `prefilterBox` for
  // `LibspatialjoinAlgorithm::parse()`.
  SizeT spatialJoinPrefilterMaxSize_{2'500, "spatial-join-prefilter-max-size"};
  // Writable directory for the temporary files written by `SpatialJoin` when
  // using the `libspatialjoin` algorithm. If empty (the default), the index
  // directory is used.
  String spatialJoinTmpDir_{"", "spatial-join-tmp-dir"};
  // Push joins into both children of unions if this leads to a cheaper
  // cost-estimate.
  Bool enableDistributiveUnion_{true, "enable-distributive-union"};
  // If set, the FILTERs of an OPTIONAL that are the condition of the left join
  // (see `isPartOfOptionalJoinCondition`) are evaluated by the `OptionalJoin`
  // on the joined rows, as the SPARQL standard requires. Otherwise, they are
  // evaluated on the content of the OPTIONAL alone, with a warning.
  //
  // NOTE 1: This is experimental and therefore disabled by default. With a
  // condition, the `OptionalJoin` is always computed fully materialized.
  //
  // NOTE 2: Also if this is set, the condition of an OPTIONAL that shares no
  // variable with the patterns before it, and a FILTER of the condition that is
  // computed by a `SpatialJoin`, are evaluated on the content of the OPTIONAL
  // alone, with a warning (see `ConditionInGroupReason`).
  Bool optionalJoinConditionEnabled_{false, "optional-join-condition-enabled"};

  // If set, the query `SELECT * { GRAPH ?g { ?s ?p ?o } }` will return
  // triples from the default graph, otherwise it will follow the
  // behaviour defined by the SPARQL standard which filters them out.
  Bool treatDefaultGraphAsNamedGraph_{false,
                                      "treat-default-graph-as-named-graph"};

  // If set, each `sparql-results+json` result includes a top-level "meta" field
  // with the query execution time, the result size, and the warnings.
  Bool sparqlResultsJsonWithMeta_{true, "sparql-results-json-with-meta"};

  // Memory limit for sorting rows during the writing of materialized views.
  MemorySizeParameter materializedViewWriterMemory_{
      ad_utility::MemorySize::gigabytes(4), "materialized-view-writer-memory"};

  // The number of rows per block of the materialized views that are written
  // from now on. The blocks of the views that already exist do not change.
  //
  // NOTE: The default is a tenth of the default for the index. A join with a
  // view typically needs few rows per block (it looks up the entities of the
  // other side), so it profits from small blocks. A view has far fewer blocks
  // than the index, so the metadata per block (held in RAM) remains small.
  SizeT materializedViewRowsPerBlock_{DEFAULT_INDEX_ROWS_PER_BLOCK / 10,
                                      "materialized-view-rows-per-block"};

  // Memory threshold for switching from in-memory to external sort.
  // If the input size exceeds this threshold, external sort is used.
  MemorySizeParameter sortInMemoryThreshold_{
      ad_utility::MemorySize::gigabytes(5), "sort-in-memory-threshold"};

  Bool prefilteredOptionalJoin_{true, "prefiltered-optional-join"};

  // If set, the query planner checks if suitable materialized views are loaded
  // to substitute more expensive query plans.
  Bool enableMaterializedViewQueryRewrite_{
      true, "enable-materialized-view-query-rewrite"};

  // When matching materialized views using pattern-based query rewriting, the
  // maximum number of candidate assignments tried by the backtracking
  // algorithm. `0` disables pattern-based rewriting.
  SizeT materializedViewPatternMatchNumAssignments_{
      100'000, "materialized-view-pattern-match-num-assignments"};

  // When matching materialized views using pattern-based query rewriting, the
  // maximum number of replacement plans collected.
  SizeT materializedViewPatternMatchNumReplacementPlans_{
      500, "materialized-view-pattern-match-num-replacement-plans"};

  // A list of IRI prefixes that are allowed as `SERVICE` endpoints. If empty
  // (the default), all IRIs are allowed. If non-empty, `SERVICE` requests to
  // IRIs that do not start with any of the given prefixes are rejected.
  SpaceSeparatedStrings serviceAllowedIriPrefixes_{
      {}, "service-allowed-iri-prefixes"};

  // If set to true, then all queries and operations created afterward will
  // neither read from nor write to QLever's subtree cache. This can be used to
  // debug caching issues, and to get rid of the overhead of caching (in
  // particular the computation of cache keys) when caching is not required.
  Bool disableCaching_{false, "disable-caching"};

  // The maximal number of blocks per permutation that are queued for or
  // currently being compressed and written (see
  // `CompressedRelationWriter::makeBlockWriteQueue`). Each of them is held in
  // memory until it has been written. How many of them are compressed at the
  // same time is not determined by this parameter, but by the executor on
  // which they are written (for the runtime index rebuild, see
  // `rebuild-index-max-num-threads`). The value must be at least `1`
  // (enforced by a parameter constraint). Even though this influences the
  // logic of regular index building, `qlever-index` doesn't expose a CLI flag
  // to set this parameter, but derives it from its `--num-threads` option.
  SizeT permutationWriterNumBlocksInFlight_{
      4, "permutation-writer-num-blocks-in-flight"};

  // Only blocks of this size or larger will be considered for vacuuming.
  SizeT vacuumMinimumBlockSize_{100, "vacuum-minimum-block-size"};

  // The runtime log level. Messages with a higher level are suppressed. The
  // compile-time level (CMake LOGLEVEL) still applies as an upper bound.
  LogLevelParameter logLevel_{LogLevel{ad_utility::detail::defaultLogLevel},
                              "log-level"};

  // Controls deduplication of triples in CONSTRUCT query results.
  // "false" (default): no deduplication, every triple is emitted.
  // "global": a triple is emitted at most once across the entire result.
  // N (positive integer): deduplicate against the N most recently seen unique
  // triples (per template triple); bounded memory, partial deduplication.
  DeduplicationModeParameter constructDeduplication_{
      DeduplicationMode{DeduplicationMode::None{}}, "construct-deduplication"};

  // If set to `true`, a `SERVICE` requests the result in QLever's binary format
  // (see `engine/binaryExport/BinaryExport.h`), which is much more efficient
  // than JSON. Only QLever endpoints that support the same version of the
  // format respond in that format, all others respond with JSON as before.
  Bool binaryServiceEnabled_{true, "binary-service-enabled"};

  // The maximum size of a single batch of strings (and of a single string) of
  // a `SERVICE` result in QLever's binary format. The exporting instance sends
  // batches with about 16 MB of strings, plus the strings of at most one row
  // that can be larger (like the WKT literal of a large polygon, which can take
  // up tens of megabytes). The limit protects against allocating huge amounts
  // of memory for an invalid or malicious response.
  MemorySizeParameter serviceMaxBinaryBatchSize_{
      ad_utility::MemorySize::megabytes(256), "service-max-binary-batch-size"};

  // ___________________________________________________________________________
  // IMPORTANT NOTE: IF YOU ADD PARAMETERS ABOVE, ALSO REGISTER THEM IN THE
  // CONSTRUCTOR, S.T. THEY CAN ALSO BE ACCESSED VIA THE RUNTIME INTERFACE.
  // (With C++26 reflection, the constructor checks this.)
  // ___________________________________________________________________________

  std::map<std::string, ad_utility::ParameterBase*, std::less<>> runtimeMap_;

  // Constructor: Add all parameters to the map.
  RuntimeParameters();

  // Obtain a map from parameter names to parameter values.
  // This map only contains strings and is purely for logging
  // to human users.
  [[nodiscard]] ad_utility::HashMap<std::string, std::string> toMap() const;

  //  Set a parameter from a string.
  // Throws if the parameter does not exist or if the value is invalid.
  void setFromString(const std::string& parameterName,
                     const std::string& value);

  // Set a parameter from a single string of the form `<name>=<value>` (split
  // at the first `=`). Throws if the string contains no `=`, if the parameter
  // does not exist, or if the value is invalid. Used for the
  // `--set-runtime-parameter` option of `qlever-server`.
  void setFromAssignment(const std::string& assignment);

  // Get all parameter names.
  std::vector<std::string> getKeys() const;

  // Copy and move are disallowed.
  RuntimeParameters(const RuntimeParameters&) = delete;
  RuntimeParameters& operator=(const RuntimeParameters&) = delete;
  RuntimeParameters(RuntimeParameters&&) = delete;
  RuntimeParameters& operator=(RuntimeParameters&&) = delete;
};

// Get synchronized access to the global runtime parameter singleton.
inline ad_utility::Synchronized<RuntimeParameters> globalRuntimeParameters;

// Set a parameter, specified by a pointer-to-member to the `RuntimeParameters`
// struct to the specified `value`, e.g.
// `setRuntimeParameter<&RuntimeParameters::nameOfParameter>(42)`.
template <auto ParameterPtr, typename ValueType>
void setRuntimeParameter(const ValueType& value) {
  std::invoke(ParameterPtr, *globalRuntimeParameters.wlock()).set(value);
}

// Get the current value of the runtime parameter specified by the
// `ParameterPtr` (see `setRuntimeParameter` above for details).
// The value has to be returned as an object, otherwise we might get data races.
// That's why the return type is `auto` and not `decltype(auto)` or `const
// auto&`.
template <auto ParameterPtr>
auto getRuntimeParameter() {
  // It is important that we make the deep copy of the reference that `get()`
  // returns before the lock is released because the `rlock()` object is
  // destroyed. This is achieved by directly returning a copy of the parameter
  // value (the function returns `auto`, see above).
  return std::invoke(ParameterPtr, *globalRuntimeParameters.rlock()).get();
}

// Get the current value of the numeric runtime parameter specified by the
// `ParameterPtr`, translated to an optional override: the value 0, which for
// such parameters means "fall back to the corresponding general parameter",
// becomes `std::nullopt`.
template <auto ParameterPtr>
std::optional<size_t> getRuntimeParameterAsOptional() {
  size_t value = getRuntimeParameter<ParameterPtr>();
  return value == 0 ? std::nullopt : std::optional<size_t>{value};
}

#endif  // QLEVER_RUNTIMEPARAMETERS_H
