// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#ifndef QLEVER_SRC_LIBQLEVER_QLEVER_H
#define QLEVER_SRC_LIBQLEVER_QLEVER_H

#include <absl/functional/function_ref.h>
#include <gtest/gtest_prod.h>

#include <algorithm>
#include <boost/optional.hpp>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "backports/filesystem.h"
#include "backports/memory_resource.h"
#include "backports/span.h"
#include "engine/KeepPreviousIndexDirs.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/NamedResultCacheSerializer.h"
#include "engine/QueryExecutionContext.h"
#include "engine/QueryPlanner.h"
#include "engine/RebuildIndexStrategy.h"
#include "engine/UpdateMetadata.h"
#include "global/RuntimeParameters.h"
#include "index/DeltaTriples.h"
#include "index/GeoPointEncoding.h"
#include "index/HasWordNormalization.h"
#include "index/Index.h"
#include "index/IndexRebuilderTypes.h"
#include "index/IndexSwap.h"
#include "index/InputFileSpecification.h"
#include "index/vocabulary/EncodedIriPattern.h"
#include "libqlever/NamedCachedQueryBlobManager.h"
#include "libqlever/QleverTypes.h"
#include "rdfTypes/GeoCellGrid.h"
#include "util/Allocator.h"
#include "util/Executor.h"
#include "util/GlobalExecutor.h"
#include "util/NoCopyNoMove.h"
#include "util/Synchronized.h"
#include "util/TimeTracer.h"
#include "util/TransparentFunctors.h"
#include "util/http/MediaTypes.h"
#include "util/json.h"
#include "util/memorySize/MemorySize.h"

namespace qlever {

namespace blobDiff {
// Forward declaration, see `libqlever/blobDiff/TurtleDelta.h`.
struct TripleDelta;
}  // namespace blobDiff

// The common configuration shared by the index building and query execution.
struct CommonConfig {
  // The basename of all files that QLever will write as part of the index
  // building.
  std::string baseName_;

  // The name of the index that will be built for a given dataset. This has no
  // particular semantics, except that it will be returned when asked for.
  std::string kbIndexName_ = "no index name specified";

  // An upper bound on the amount of memory that QLever will use during index
  // building and query processing. If more memory is required, an exception
  // is thrown.
  std::optional<ad_utility::MemorySize> memoryLimit_ = std::nullopt;

  // The amount of memory that the merge of the partial vocabularies may use
  // during index building, `std::nullopt` means the `memoryLimit_`. With
  // thousands of partial vocabularies, the merge is faster with more memory
  // (see `inputPerChunkOfVocabularyMerge` in `index/VocabularyMergerImpl.h`).
  std::optional<ad_utility::MemorySize> vocabularyMergeMemoryLimit_ =
      std::nullopt;

  // Option to disable the pre-computation of QLever's so-called "patterns". If
  // enabled, QLever pre-computes the set of distinct predicates for each
  // subject, the pattern of the subject. These patterns are stored along with
  // each triple in each of the pre-computed permutations. This makes queries
  // like the following, which are useful but extremely hard, feasible:
  //
  // SELECT ?p (COUNT(DISTINCT ?s) AS ?count) WHERE {
  //   [group graph pattern containing ?s but not ?p or ?o]
  //   ?s ?p ?o .
  // } GROUP BY ?p
  bool noPatterns_ = false;

  // Option to build only the PSO and POS permutations of the triples. These
  // two permutations are sufficient to efficiently answer queries, where the
  // predicate is fixed in all triple patterns. Other triple patterns are
  // answered with a scan and a filter (see
  // `QueryPlanner::seedWithoutSuitablePermutation`).
  bool onlyPsoAndPos_ = false;

  // The permutations to load (when an index is loaded) or to build (for an
  // index build), by name (e.g. "SPO" or "PSO", see `Permutation::fromString`).
  // If not empty, the list must contain PSO and POS, and it must not be
  // combined with `onlyPsoAndPos_`.
  //
  // Load: The index must have all the permutations in the list. If the list is
  // empty, all permutations of the index are loaded. A rebuild of the index
  // only writes the loaded permutations, so the rebuilt index no longer has
  // the others.
  //
  // Build: Only all six permutations (also if the list is empty) or only PSO
  // and POS are currently supported.
  //
  // NOTE: This option and `onlyPsoAndPos_` are ignored (and not validated) if
  // no permutations are loaded, that is, with
  // `EngineConfig::doNotLoadPermutations_` or
  // `EngineConfig::compressedBlobFilename_`.
  std::vector<std::string> permutations_;

  // Option to add `ql:has-word` triples for each word in each literal. For
  // each literal, a triple `<literal> ql:has-word "word"` is added for each
  // word in the literal. This is useful for keyword search in literals.
  bool addHasWordTriples_ = false;

  // The normalization that is applied to the words of the `ql:has-word`
  // triples, see `ad_utility::HasWordNormalization`.
  ad_utility::HasWordNormalization hasWordNormalization_{
      ad_utility::HasWordNormalization::Lowercase};

  // If not empty, only add the `ql:has-word` triples for literals that are the
  // object of a triple with one of these predicates.
  std::vector<std::string> hasWordRestrictPredicates_;
};

// Additional configuration used for building an index for a given dataset.
struct IndexBuilderConfig : CommonConfig {
  // The specification of the input files, for which the index is built. See
  // `src/libqlever/LibQLeverExample.cpp` for an example use.
  std::vector<InputFileSpecification> inputFiles_;

  // QLever's parses the input in chunks of this size. The chunk size must be
  // large enough, so that every statement from the input data (triple, quad,
  // or subject with predicate-object list in Turtle) fits into a single chunk.
  // The default chunk size is large enough for most input sets.
  std::optional<ad_utility::MemorySize> parserBufferSize_;

  // The number of rows of one block of the permutations (and of the other
  // sorted lists of the index). It determines the granularity at which they
  // are read: an index scan always reads whole blocks, so smaller blocks make
  // selective scans read fewer rows, at the price of more block metadata
  // (which is held in RAM) and a slightly larger index. The default is a
  // compromise that favors large scans; see `DEFAULT_INDEX_ROWS_PER_BLOCK`.
  std::optional<size_t> indexRowsPerBlock_;

  // Additional settings as a JSON object, typically the content of the file
  // `--settings-file` of `qlever-index`. With the default `{}`, the default
  // settings are used, and `null` is treated like `{}`. Examples can be seen in
  // https://github.com/ad-freiburg/qlever-control/tree/main/src/qlever/Qleverfiles
  //
  // NOTE 1: In the WASM bindings, this is the property `settingsJson`. It
  // takes the JSON as a string, where the empty string means `{}`.
  //
  // NOTE 2: The practically most relevant key, for which a non-default value is
  // often needed, is `num-triples-per-batch`. It determines the number of
  // triples processed at once during index building by a single thread. If this
  // batch size is too small, there is an overhead of merging the related
  // intermediate files. If this batch size is too large, then the memory
  // consumption might be too large.
  //
  // TODO: The reason for this JSON is historical. We should have an own
  // parameter for each of the possible settings in the JSON file.
  nlohmann::json settingsJson_ = nlohmann::json::object();

  // Specify how Qlever stores its mapping from IRIs and literals to internal
  // IDs. See `src/index/vocabulary/VocabularyType.h` for the possible options.
  ad_utility::VocabularyType vocabType_{
      ad_utility::VocabularyType::Enum::OnDiskCompressed};

  // The level of the geo cell grid for WKT literals (see `GeoCellGrid`), 0
  // means no grid. A grid requires the `OnDiskCompressedGeoSplit` vocabulary
  // type and is the basis for the geo cell prefilter of spatial joins.
  size_t geoCellGridLevel_ = 0;

  // The scheme of the geo cell grid (see `GeoCellGridScheme`), only relevant
  // with a grid level > 0.
  ad_utility::GeoCellGridScheme geoCellGridScheme_ =
      ad_utility::GeoCellGridScheme::Flat;

  // How geo points are encoded in the `Id`s of the index, see
  // `ad_utility::GeoPointEncoding`. The encoding `LatMajor` is deprecated.
  ad_utility::GeoPointEncoding geoPointEncoding_{
      ad_utility::GeoPointEncoding::ZOrder};

  // If set to true, the WKT literals are parsed into a persistent geometry
  // store at index build, such that spatial joins do not have to parse them
  // again (only with a geo split vocabulary, see `GeoVocabulary`).
  bool buildGeometryStore_ = false;

  // If set to true, then certain temporary files which are created while
  // building the index are not deleted. This can be useful for debugging.
  bool keepTemporaryFiles_ = false;

  // The number of threads used during the index build (see
  // `Index::createFromFiles`). Must be at least 1. Defaults to the number of
  // hardware threads of the machine (`std::thread::hardware_concurrency()`
  // returns `0` if that number cannot be determined, hence the `max`).
  size_t numThreads_ = std::max<size_t>(1, std::thread::hardware_concurrency());

  // A list of regexes for IRIs that should be treated as blank nodes. During
  // index building, an IRI that is fully matched by one of these regexes (via
  // `RE2::FullMatch`, applied to the full IRI text including the angle
  // brackets) is not stored in the vocabulary, but converted to a blank node.
  // The match has to cover the entire IRI, so each regex must describe a full
  // IRI and therefore has to start with `<`; to allow an arbitrary suffix, end
  // it with `.*` (e.g. `<https://example\.org/statement/.*>`). This is useful
  // for IRIs that only act as internal connector nodes (e.g. statement nodes),
  // to save vocabulary memory. Only IRIs are affected; literals are never
  // converted.
  //
  // NOTE: This is an experimental feature. The affected IRIs behave as ordinary
  // blank nodes, so they are no longer recognized as those IRIs if used, e.g.,
  // in a query or an update. See `TripleComponentWithIndex::isBlankNode`.
  std::vector<std::string> blankNodeIriRegexes_;

  // A list of IRI prefixes (without angle brackets). IRIs that start with one
  // of these prefixes, followed by a sequence of a bounded number of digits
  // are encoded directly in the internal ID. This reduces the size of the
  // vocabulary (see above) and the time for exporting results involving
  // such IRIs.
  //
  // NOTE: Read the description of
  // https://github.com/ad-freiburg/qlever/pull/2299 for the details and
  // limitations regarding the correctness of FILTER and ORDER BY.
  std::vector<std::string> prefixesForIdEncodedIris_;

  // Patterns for IRIs that are more complex than a prefix followed by a single
  // number, for example `<http://example.org/range_536870912_50_25P>`, where
  // several numbers are separated by fixed strings, and where the individual
  // numbers may have bits that are always known (see
  // `encodedIri::Pattern` in `index/vocabulary/EncodedIriPattern.h`
  // for the details and for an example). Such IRIs are also encoded directly in
  // the internal ID, with the same benefits and limitations as the
  // `prefixesForIdEncodedIris_` above. The patterns are stored in the index
  // and restored from it, so they don't have to be specified again when the
  // index is loaded. The order of the patterns determines the IDs of the
  // encoded IRIs, so two index builds only produce the same IDs if the
  // patterns are given in the same order.
  std::vector<encodedIri::Pattern> patternsForIdEncodedIris_;

  // The remaining members of this class, are only relevant if a full-text
  // index is built in addition to the RDF index. By default, no fulltext index
  // is built. The full-text index enables efficient keyword search in text
  // records specified by the user.

  // If set, build a full-text index for all literals from the input data.
  bool addWordsFromLiterals_ = false;

  // If set, build a full-text index for the text records specified by the
  // following two files. See `https://github.com/ad-freiburg/qlever` for
  // documentation and examples.
  std::string wordsfile_;
  std::string docsfile_;

  // The name of the full-text index, analogously to `kbIndexName_` above.
  std::string textIndexName_;

  // If set to true, add a text index to an already existing RDF index.
  bool onlyAddTextIndex_ = false;

  // Configuration of the parameters of the BM25 scoring function. See
  // `src/index/IndexBuilderMain.cpp` for details.
  TextScoringMetric textScoringMetric_ = TextScoringMetric::EXPLICIT;
  float bScoringParam_ = 0.75;
  float kScoringParam_ = 1.75;

  // Materialized views to be written after normal index build is complete.
  using WriteMaterializedViews =
      std::vector<std::pair<std::string, std::string>>;
  WriteMaterializedViews writeMaterializedViews_;

  // Assert that the given configuration is valid.
  void validate() const;

  // True if both of the `wordsfile_` and `docsfile_` are nonempty.
  bool wordsAndDocsFileSpecified() const {
    return !(wordsfile_.empty() || docsfile_.empty());
  }
};

// Additional configuration used for executing queries based on a previously
// built index.
struct EngineConfig : CommonConfig {
  explicit EngineConfig(const IndexBuilderConfig& c)
      : CommonConfig{static_cast<const CommonConfig&>(c)} {}
  EngineConfig() = default;

  // If set to true, the full-text index (with the same basename as the RDF
  // index) will be loaded. The requires that a full-text index has previously
  // been built.
  bool loadTextIndex_ = false;

  // If set to true, updates will be persisted on disk in a file
  // `basename.update-triples` (which will be read when the index is loaded
  // after a restart). To revert to the state of the index without updates,
  // simply delete this file.
  bool persistUpdates_ = true;

  // If set, an index rebuild (the same operation as the `cmd=rebuild-index`
  // HTTP request) is triggered automatically in the background after an update,
  // whenever `RebuildIndexStrategy::shouldTriggerRebuild` says so. If `nullopt`
  // (the default), rebuilds are only triggered manually.
  std::optional<RebuildIndexStrategy> rebuildIndexStrategy_ = std::nullopt;

  // Which `previous.*` index directories to keep after a successful index
  // rebuild (manual or automatic), see `KeepPreviousIndexDirs`. The default
  // keeps the original and the most recent one.
  KeepPreviousIndexDirs keepPreviousIndexDirs_ =
      KeepPreviousIndexDirs::OriginalAndMostRecent;

  // If set to true, no permutations will be loaded from disk. This is useful
  // when only queries that don't require accessing the permutations need to be
  // executed (e.g., queries that only compute constant expressions, or query
  // that only rely on the `NamedQueryCache` which can be populated
  // separately).
  bool doNotLoadPermutations_ = false;

  // If set, load the vocabulary and the named result cache from the
  // compressed blob in this file instead of loading the index from the files
  // with the `baseName_`. The blob is written by
  // `Qlever::serializeVocabAndNamedCacheToCompressedBlob` and read by
  // `Qlever::deserializeVocabAndNamedCacheFromCompressedBlob`.
  //
  // NOTE: The blob contains no permutations, so such an instance can only
  // answer queries that read from the named result cache (via `SERVICE
  // ql:cached-result-with-name-...`) or that need no triples at all. It does
  // not support updates, materialized views, or index rebuilds. Hence
  // `persistUpdates_`, `loadTextIndex_`, `rebuildIndexStrategy_`, and
  // `preloadMaterializedViews_` must not be set (see `validate`).
  std::optional<std::string> compressedBlobFilename_;

  // A list of IRI prefixes that are allowed as `SERVICE` endpoints. If empty
  // (the default), all IRIs are allowed. If non-empty, `SERVICE` requests to
  // IRIs that do not start with any of the given prefixes are rejected.
  std::vector<std::string> serviceAllowedIriPrefixes_;

  // If set to true, caching is disabled for all operations. Default is
  // to for each operation query the corresponding runtime parameter.
  QueryExecutionContext::DisableCaching disableCaching_ =
      QueryExecutionContext::DisableCaching::FromRuntimeParameter;

  // Names of materialized views to load from disk during initialization.
  // If a view doesn't exist, a warning is logged and startup continues.
  std::vector<std::string> preloadMaterializedViews_ = {};

  // Descriptions of the index and of the text index. They are returned by the
  // API (`cmd=stats`, fields `name-index` and `name-text-index`), which is
  // used, for example, by the QLever UI. If set, they replace the names stored
  // in the index files. Both can also be changed while the server is running,
  // via the `index-description` and `text-description` API commands.
  std::optional<std::string> indexDescription_;
  std::optional<std::string> textDescription_;

  // Throw if the given configuration is invalid, in particular if
  // `compressedBlobFilename_` is combined with an option that a `Qlever`
  // instance that is loaded from a blob does not support.
  void validate() const;
};

// Class to use QLever as an embedded database, without the HTTP server. See
// `src/libqlever/LibQLeverExample.cpp` for an example use. If you extend the
// interface of this class, consider also adding bindings to
// `QleverEmscriptenBindings.cpp` so it can be used by JS code.
//
// NOTE: Neither copyable nor movable, because the constructors register
// callbacks (on the allocator and the global runtime parameters) that refer to
// this instance.
class Qlever : public ad_utility::NoCopyNoMove {
 public:
  using PlannedQuery = qlever::PlannedQuery;

  // Bundle the `Index` and the `MaterializedViewsManager` under a single mutex
  // so that an index rebuild can atomically swap both in, while other threads
  // continue to read the previous instances via the `shared_ptr`s they hold.
  // Not copyable or movable, so it is only passed around as a `shared_ptr` or
  // reference.
  struct IndexAndViews : public ad_utility::NoCopyNoMove {
    Index index_;
    MaterializedViewsManager materializedViewsManager_;

    // Create an instance.
    IndexAndViews(Index index,
                  MaterializedViewsManager materializedViewsManager)
        : index_{std::move(index)},
          materializedViewsManager_{std::move(materializedViewsManager)} {}

    // Helper function to decompose `self` into a pair of two shared pointers
    // pointing to the individual members via aliasing semantics.
    friend std::pair<std::shared_ptr<Index>,
                     std::shared_ptr<MaterializedViewsManager>>
    getPointerPair(std::shared_ptr<IndexAndViews> self) {
      std::shared_ptr<Index> index{self, &self->index_};
      auto& viewsManagerRef = self->materializedViewsManager_;
      return std::pair{std::move(index),
                       std::shared_ptr<MaterializedViewsManager>{
                           std::move(self), &viewsManagerRef}};
    }
  };

 private:
  // The owner of the memory limit of this instance. It is declared first, so
  // that it is destroyed last, after all the members that hold copies of
  // `allocator_` or memory allocated by it (e.g. the results in `cache_`).
  qlever::Allocator<Id> owningAllocator_;
  using CacheForMemoryHook =
      ad_utility::Synchronized<QueryResultCache*, std::shared_mutex>;
  // A pointer to the `cache_` of this instance, from which the hook of the
  // memory limit of `owningAllocator_` evicts results when the limit would be
  // exceeded. The destructor sets the pointer to `nullptr`. The member itself
  // is `nullptr` if this instance uses a caller-provided allocator.
  //
  // NOTE: The memory limit is shared with the `ParsedQuery`s from `parseQuery`,
  // which may outlive this instance, so the hook must not refer to this
  // instance directly.
  std::shared_ptr<CacheForMemoryHook> cacheForMemoryHook_;
  // The cache is threadsafe, so making it `mutable` is reasonably safe.
  mutable QueryResultCache cache_;
  // A non-owning copy of `owningAllocator_`, which is passed to the query
  // engine. Copying it costs no atomic operation, which matters because
  // allocators are copied very often (e.g. with every string).
  qlever::Allocator<Id> allocator_;
  // The executor on which the queries and index rebuilds of this instance run
  // their parallel work, see `executor()`. It is the default client of this
  // instance's own `FairScheduler`.
  qlever::Executor executor_;
  mutable NamedResultCache namedResultCache_;
  ad_utility::Synchronized<std::shared_ptr<IndexAndViews>> indexAndViews_;
  bool enablePatternTrick_;
  QueryExecutionContext::DisableCaching disableCaching_;
  using SharedCancellationHandle = ad_utility::SharedCancellationHandle;

  // Handles the (de)serialization of the vocabulary and the `NamedResultCache`
  // to and from a compressed blob (see the delegating public methods
  // `serializeVocabAndNamedCacheToCompressedBlob` /
  // `deserializeVocabAndNamedCacheFromCompressedBlob` below). It is a friend of
  // this class so that it can access the internals it needs.
  NamedCachedQueryBlobManager blobManager_;
  friend class NamedCachedQueryBlobManager;

  // True if this instance was populated from the blob file given by
  // `EngineConfig::compressedBlobFilename_`, see `isLoadedFromBlob`.
  bool loadedFromBlob_ = false;

  FRIEND_TEST(LibQlever, swapIndexAndViewsThrowsWithNonEmptyNamedCache);

  // Throw if `isLoadedFromBlob()`, with a message that says that the given
  // `operation` is not supported for such an instance.
  void throwIfLoadedFromBlob(std::string_view operation) const;

  // The common part of `applyUpdate` and `applyTripleDelta`: throw if
  // `isLoadedFromBlob()` (with the `operation` in the message), apply the
  // `modification` to the `deltaTriples`, add the counts before and after to
  // the `UpdateMetadata` it returns, and clear the query and named-result
  // caches, because all their entries have been invalidated by the
  // modification.
  UpdateMetadata applyToDeltaTriplesImpl(
      std::string_view operation, DeltaTriples& deltaTriples,
      absl::FunctionRef<UpdateMetadata(DeltaTriples&)> modification,
      ad_utility::timer::TimeTracer& tracer);

 public:
  // Build an index, using an `IndexBuilderConfig` as explained above.
  static void buildIndex(IndexBuilderConfig config);

  // Create a QLever instance for querying using an `EngineConfig` as
  // explained above. The memory limit from `config` is enforced and cache
  // eviction is wired into the allocator. The queries and index rebuilds of
  // this instance run their parallel work on the global thread pool (see
  // `util/GlobalExecutor.h`), fairly scheduled between the foreground work
  // (e.g. the queries) and the background work (e.g. an index rebuild), see
  // `util/FairShareExecutor.h`.
  //
  // If `skipLoading` is true, no index is loaded from disk (in particular,
  // none of the on-disk index files, not even the vocabulary or the
  // `.meta-data.json`, need to exist); the instance must then be populated
  // from a blob via `deserializeVocabAndNamedCacheFromCompressedBlob` before
  // it can answer queries. If `config.compressedBlobFilename_` is set, the
  // instance is populated from that blob file instead of from the on-disk
  // index, independent of `skipLoading`.
  //
  // NOTE: Neither this constructor nor the computation of a query must be
  // called from a thread of the executor on which the parallel work runs,
  // because they block while waiting for work on that executor (e.g. the sorts
  // of `IdTableUtils::sort`).
  explicit Qlever(const EngineConfig& config, bool skipLoading = false);

  // Same as above, but the parallel work runs on the `executor`, which must
  // have `executorNumThreads` threads (an executor can't be asked for its
  // number of threads). At most that many tasks of this instance are handed
  // to the `executor` at the same time. With a smaller number, threads of the
  // `executor` stay idle while tasks are queued. With a larger one, tasks wait
  // in the FIFO queue of the `executor`, so they no longer run in the fair
  // order (see `ad_utility::makeFairShareExecutor`).
  Qlever(const EngineConfig& config, bool skipLoading,
         qlever::Executor executor, size_t executorNumThreads);

  // Same as the two constructors above, but with a caller-provided allocator
  // (e.g. a platform-injected memory pool). The allocator is used as-is; the
  // memory limit from `config` is *not* applied on top of it.
  Qlever(const EngineConfig& config, bool skipLoading, Allocator<Id> allocator);
  Qlever(const EngineConfig& config, bool skipLoading, Allocator<Id> allocator,
         qlever::Executor executor, size_t executorNumThreads);

 private:
  // The implementation of the constructor with an `executor` above. The memory
  // limit from the `config` evicts results from the `cache_` via the
  // `cacheForMemoryHook` (see `cacheForMemoryHook_`).
  Qlever(const EngineConfig& config, bool skipLoading,
         std::shared_ptr<CacheForMemoryHook> cacheForMemoryHook,
         qlever::Executor executor, size_t executorNumThreads);

 public:
  // Remove the actions that the constructors registered on the global runtime
  // parameters, as they refer to this instance, and detach the memory limit
  // from the `cache_` (see `cacheForMemoryHook_`).
  //
  // NOTE: The parameters are global, so only the most recently constructed
  // instance is bound to them, and destroying any instance unbinds all of
  // them.
  ~Qlever();

  // The executor on which the queries and index rebuilds of this instance run
  // their parallel work (unless a different one is passed to
  // `createQueryExecutionContext`).
  const qlever::Executor& executor() const { return executor_; }

  // Return true if this instance was populated from the blob file given by
  // `EngineConfig::compressedBlobFilename_`. Such an instance has no
  // permutations and no files on disk, so `applyUpdate`,
  // `vacuumDeltaTriples`, `writeMaterializedView`, `loadMaterializedView`,
  // `deleteMaterializedView`, and `rebuildIndexToDisk` throw.
  bool isLoadedFromBlob() const { return loadedFromBlob_; }

  // Run the query planner on `parsedQuery`. Despite the name, `ParsedQuery`
  // is also used to represent SPARQL update operations (see
  // ParsedQuery::hasUpdateClause()); this function handles both cases
  // uniformly.
  //
  // If `requestTimer` is set, the elapsed time of that timer at the end of
  // query planning is stored in the query's runtime information as
  // `timeQueryPlanning`. This information can be accessed via the
  // query execution tree's root operation.
  //
  // The query planning and the execution use the cancellation handle of the
  // `qec` (see `QueryExecutionContext::cancellationHandle`).
  PlannedQuery planQuery(ParsedQuery&& parsedQuery, QueryExecutionContext& qec,
                         boost::optional<const ad_utility::Timer&>
                             requestTimer = boost::none) const;

  // Plan a query that was parsed by `parseQuery` (or bundled by
  // `bindParsedQuery`, both see below). The query is planned against the
  // `QueryExecutionContext` that `parsedQuery` carries, so the two can not get
  // out of sync. Implemented in terms of the `planQuery` overload above.
  //
  // For the semantics of `requestTimer`, see `planQuery` above.
  PlannedQuery planQuery(ParsedQueryAndContext parsedQuery,
                         boost::optional<const ad_utility::Timer&>
                             requestTimer = boost::none) const;

  // Parse the given `query` (despite the name, `query` may also be a SPARQL
  // update operation) and return it together with the
  // `QueryExecutionContext` to plan and execute it against, see
  // `ParsedQueryAndContext`.
  //
  // This is the first half of `parseAndPlanQuery`, the second half being the
  // `planQuery` overload above. Calling the two separately is useful to inspect
  // or modify the `ParsedQuery` before it is planned, to measure the time for
  // the parsing and the planning separately, and to reuse a parsed query (see
  // below).
  //
  // NOTE ON REUSING A PARSED QUERY: The `ParsedQuery` depends on the
  // `QueryExecutionContext` it was parsed with, but only through that context's
  // `EncodedIriManager` (which determines which IRIs are encoded directly in
  // the ID). It is therefore valid, and saves the repeated parsing of the same
  // query, to take the `ParsedQuery` out of the result and plan it against a
  // *different* context, as long as that context has an equivalent
  // `EncodedIriManager` (see `bindParsedQuery`). This is in particular the case
  // for several `Qlever` instances whose indexes were built with the same
  // `IndexBuilderConfig::prefixesForIdEncodedIris_`; `bindParsedQuery` checks
  // this.
  //
  // The `ParsedQuery` may outlive the instance that parsed it, so it can e.g.
  // be stored and reused after that instance was destroyed (the containers of
  // the `ParsedQuery` keep the memory limit of that instance alive, which no
  // longer evicts from the cache of that instance once it is destroyed).
  //
  // The planning and the execution of the query can be cancelled via `handle`,
  // which is stored in the `QueryExecutionContext`.
  ParsedQueryAndContext parseQuery(
      std::string query, const std::vector<DatasetClause>& datasetClauses = {},
      std::function<void(std::string)> updateCallback = ad_utility::noop,
      bool pinSubtrees = false, bool pinResult = false,
      SharedCancellationHandle handle =
          std::make_shared<ad_utility::CancellationHandle<>>()) const;

  // Bundle an already-parsed query with a fresh `QueryExecutionContext` of this
  // instance, so that it can be planned here. Together with `parseQuery` this
  // makes it possible to parse a query once and plan it on several instances.
  //
  // PRECONDITION: `parsedQuery` must have been parsed with a context whose
  // `EncodedIriManager` is equivalent to this instance's; see the note on
  // reusing a parsed query in `parseQuery` above. Throw an exception if it
  // isn't (see `ParsedQuery::encodedIriManager_`).
  //
  // For the semantics of `handle`, see `parseQuery` above.
  ParsedQueryAndContext bindParsedQuery(
      ParsedQuery parsedQuery,
      std::function<void(std::string)> updateCallback = ad_utility::noop,
      bool pinSubtrees = false, bool pinResult = false,
      SharedCancellationHandle handle =
          std::make_shared<ad_utility::CancellationHandle<>>()) const;

  // Parse and plan the given `query` (see `planQuery` above; despite the
  // name, `query` may also be a SPARQL update operation). This is exactly
  // `parseQuery` followed by `planQuery`.
  //
  // NOTES: This is useful as a separate function for the following reasons.
  //
  // 1. Using a `PlannedQuery`, one can execute a `query` multiple times without
  // having to parse and plan it again.
  //
  // 2. It helps measuring the time for the parsing and planning separately
  // from the time for the execution.
  //
  // 3. It enables an inspection or even modification of the query plan before
  // executing it (this requires some expertise).
  PlannedQuery parseAndPlanQuery(
      std::string query, const std::vector<DatasetClause>& datasetClauses = {},
      SharedCancellationHandle handle =
          std::make_shared<ad_utility::CancellationHandle<>>(),
      boost::optional<const ad_utility::Timer&> requestTimer = boost::none,
      std::function<void(std::string)> updateCallback = ad_utility::noop,
      bool pinSubtrees = false, bool pinResult = false) const;

  // Run the given parsed and planned query. The result is returned as a
  // string; see `src/util/http/MediaTypes.h` for the supported formats.
  //
  // NOTE: With `ad_utility::MediaType::qleverJson`, the result also contains
  // detailed information on the query execution, including timings of the
  // various parts of the query plan.
  std::string query(const PlannedQuery& plannedQuery,
                    ad_utility::MediaType mediaType =
                        ad_utility::MediaType::sparqlJson) const;

  // Plan, parse, and execute a query using a single function call. This is
  // equivalent to calling `parseAndPlanQuery` followed by `query`.
  //
  // TODO: Also support timeouts, manual cancellation, updates, live timings
  // while the query is running, etc, These are all supported by QLever, but
  // not by this class yet.
  std::string query(std::string query,
                    ad_utility::MediaType mediaType =
                        ad_utility::MediaType::sparqlJson) const;

  // Execute `plannedUpdate` (a `PlannedQuery` for which
  // `ParsedQuery::hasUpdateClause()` holds) against `deltaTriples`, and
  // return metadata about the update (timing, number of triples changed,
  // etc.). Also clear the query and named-result caches, because all cache
  // entries have been invalidated by the update anyway (the located-triples
  // snapshot is part of the cache key).
  //
  // `deltaTriples` must be obtained from the same `Index` that
  // `plannedUpdate` was planned against (i.e. `plannedUpdate.getIndex()`),
  // via `Index::deltaTriplesManager().modify(...)`, which also gives the
  // caller the required exclusive access to it.
  //
  // NOTE: This is currently a low-level API, used internally by `Server`,
  // which already has to obtain the `DeltaTriples` this way to plan the
  // update against the correct `QueryExecutionContext` in the first place.
  // A higher-level API that parses and executes an update in one call
  // (without the caller having to manage the `DeltaTriples` reference itself)
  // will be added in the future.
  UpdateMetadata applyUpdate(
      const PlannedQuery& plannedUpdate,
      ad_utility::SharedCancellationHandle cancellationHandle,
      DeltaTriples& deltaTriples,
      ad_utility::timer::TimeTracer& tracer =
          ad_utility::timer::DEFAULT_TIME_TRACER);

  // Apply the `delta` (see `blobDiff::computeTripleDelta`) to the delta triples
  // of the current index in a single modification, and return metadata about
  // the update (the counts before and after). Like `applyUpdate`, also clear
  // the query and named-result caches, and throw if the index was loaded from a
  // blob. The `delta` must have been computed for the current index, that is
  // `indexSnapshot()`, which is checked.
  UpdateMetadata applyTripleDelta(blobDiff::TripleDelta delta);

  // Plan, parse, and execute the given `query` and pin the result to the cache
  // with the given options (name and possibly request for building a geometry
  // index). This result can then be reused in a query as follows: `SERVICE
  // ql:cached-result-with-name-<name> {}`.
  void queryAndPinResultWithName(
      QueryExecutionContext::PinResultWithName options, std::string query);
  // Shorthand using only the name and no geo index for convenience and
  // compatibility.
  void queryAndPinResultWithName(std::string name, std::string query);

  // Clear the result with the given `name` from the cache.
  void eraseResultWithName(std::string name);
  // Completely clear the `NamedResultCache`.
  void clearNamedResultCache();
  // Completely clear the `QueryResultCache` (non-named).
  void clearQueryResultCache();

  // Clear the delta triples of the index snapshot that is active when this
  // is called, and return the resulting counts. This function is threadsafe
  // against queries and updates, but not against a concurrent index rebuild
  // swapping out `indexAndViewsSnapshot()`'s current snapshot. Since delta
  // triples can be populated directly through `Qlever` via `applyUpdate`
  // (see above), this is tested independently of the HTTP `Server` layer in
  // `LibQlever.clearDeltaTriples`.
  DeltaTriplesCount clearDeltaTriples() const;

  // Remove redundant delta triples of the index snapshot that is active when
  // this is called, and return aggregated statistics about the removal.
  // Cancellable via `handle`. Has the same concurrent-rebuild caveat as
  // `clearDeltaTriples`, and is likewise tested directly in
  // `LibQlever.vacuumDeltaTriples`.
  nlohmann::json vacuumDeltaTriples(SharedCancellationHandle handle) const;

  // Write a new materialized view with `name` to disk and store the result of
  // `query`.
  //
  // `requestTimer` and `handle` are forwarded to `planQuery` (see there for
  // their exact semantics). If omitted, the query is planned and executed
  // without a timer and with a fresh, never-triggered cancellation handle, i.e.
  // it always runs to completion.
  void writeMaterializedView(
      std::string name, std::string query,
      const std::vector<DatasetClause>& datasetClauses = {},
      SharedCancellationHandle handle =
          std::make_shared<ad_utility::CancellationHandle<>>(),
      boost::optional<const ad_utility::Timer&> requestTimer =
          boost::none) const;

  // Preload a materialized view s.t. the first query to the view does not have
  // to load the view.
  void loadMaterializedView(std::string name) const;

  // Unload a materialized view that was previously loaded via
  // `loadMaterializedView` and return `true`. Return `false` (and do nothing
  // else) if the view is not currently loaded.
  bool unloadMaterializedView(const std::string& name) const;

  // Check if a materialized view with the given name is currently loaded.
  bool isMaterializedViewLoaded(const std::string& name) const;

  // Delete the materialized view with the given name: unload it if loaded and
  // delete its files from disk. Throws if the view does not exist.
  void deleteMaterializedView(std::string name) const;

  // Serialize the index metadata JSON, the vocabulary, and the
  // `NamedResultCache` of this instance into a single, self-contained,
  // ZSTD-compressed blob that can later be loaded via
  // `deserializeVocabAndNamedCacheFromCompressedBlob` (e.g. by a different
  // process, without needing access to the on-disk index). Via the `config`,
  // vocabulary entries that are not needed in the blob can be excluded from it
  // (see `BlobSerializationConfig`). For details see
  // `NamedCachedQueryBlobManager::serialize`.
  std::vector<char> serializeVocabAndNamedCacheToCompressedBlob(
      const BlobSerializationConfig& config = {}) const {
    return blobManager_.serialize(*this, config);
  }

  // Load a blob previously written by
  // `serializeVocabAndNamedCacheToCompressedBlob`, and return an error instead
  // of throwing if the blob cannot be decompressed, or if its header or its
  // index format version is missing or incompatible. For details (in
  // particular which failures are still reported by an exception) see
  // `NamedCachedQueryBlobManager::tryToDeserialize`.
  //
  // PRECONDITION: Must only be called while no other thread can concurrently
  // access this instance, e.g. right after construction and before the first
  // query is answered. Must not be called more than once on the same instance,
  // except after a call that left this instance unchanged (see
  // `NamedCachedQueryBlobManager::tryToDeserialize`).
  std::optional<NamedCachedQueryBlobManager::BlobError>
  tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
      ql::span<const char> blob,
      ql::pmr::polymorphic_allocator<char> allocator = {}) {
    // Note: `polymorphic_allocator` is cheap to copy and has no
    // dedicated move operations.
    return blobManager_.tryToDeserialize(*this, blob, allocator);
  }

  // Same as `tryToDeserializeVocabAndNamedCacheFromCompressedBlob`, but throw
  // instead of returning an error. For details see
  // `NamedCachedQueryBlobManager::deserialize`.
  void deserializeVocabAndNamedCacheFromCompressedBlob(
      ql::span<const char> blob,
      ql::pmr::polymorphic_allocator<char> allocator = {}) {
    blobManager_.deserialize(*this, blob, allocator);
  }

  // Clear the query result cache.
  void clearCache() { cache_.clearAll(); }

  // Create a Query Execution Context needed for execution of single SPARQL
  // query. Use an explicitly snapshotted `IndexAndViews` to make sure we have a
  // consistent state. The `executor` is the one on which the query runs its
  // parallel work (see `QueryExecutionContext::executor`), and the query can
  // be cancelled via `handle` (see
  // `QueryExecutionContext::cancellationHandle`).
  std::shared_ptr<QueryExecutionContext> createQueryExecutionContext(
      std::shared_ptr<IndexAndViews> indexAndViews, qlever::Executor executor,
      std::function<void(std::string)> updateCallback = ad_utility::noop,
      bool pinSubtrees = false, bool pinResult = false,
      QueryExecutionContext::DisableCaching disableCaching =
          QueryExecutionContext::DisableCaching::FromRuntimeParameter,
      SharedCancellationHandle handle =
          std::make_shared<ad_utility::CancellationHandle<>>()) const;

  // Atomically snapshot both the `Index` and the `MaterializedViewsManager`
  // under a single read lock, so that all code paths handling a single request
  // observe a matching pair even if a concurrent rebuild swaps the pointers
  // between two reads.
  std::shared_ptr<IndexAndViews> indexAndViewsSnapshot() const {
    return *indexAndViews_.rlock();
  }

  // Return the `Index` of `indexAndViewsSnapshot()`. The returned pointer keeps
  // the complete snapshot alive (via the aliasing constructor of `shared_ptr`).
  std::shared_ptr<const Index> indexSnapshot() const {
    return getPointerPair(indexAndViewsSnapshot()).first;
  }

  // Atomically swap in a freshly built `IndexAndViews`. The old instance stays
  // alive as long as some `shared_ptr` (e.g. obtained via
  // `indexAndViewsSnapshot()`) still references it.
  //
  // PRECONDITION: The `NamedResultCache` must be empty. Its entries reference
  // IDs (and possibly zero-copy views) that are only valid for the specific
  // index snapshot they were created against; swapping in a different index
  // would silently invalidate them. Callers that want to swap the index must
  // therefore clear the named result cache first. (This is a deliberately
  // minimally invasive guard; full support for keeping the named result cache
  // across index snapshots is future work.)
  void swapIndexAndViews(std::shared_ptr<IndexAndViews> indexAndViews) {
    AD_CONTRACT_CHECK(
        namedResultCache_.numEntries() == 0,
        "The index snapshot must not be swapped while the named result cache "
        "is not empty");
    *indexAndViews_.wlock() = std::move(indexAndViews);
  }

  // Assemble the `IndexSwapConfig` for a rebuild of `index` (which has to be
  // the index that is currently being served) from the two directories a
  // rebuild can be configured with: `rebuildTmpDir`, in which the new index
  // is built, and `rebuildPreviousIndexDir`, to which the old index is retired.
  // Both default (if `std::nullopt`) to `rebuild.<current datetime>.tmp` resp.
  // `previous.<build date of the current index>`. This is a thin wrapper
  // around `makeIndexSwapConfig` (see `index/IndexSwap.h`, in particular for
  // the requirements on the two directories and the errors that are thrown
  // when they are violated).
  static IndexSwapConfig makeIndexRebuildConfig(
      const Index& index, std::optional<std::string> rebuildTmpDir,
      std::optional<std::string> rebuildPreviousIndexDir);

  // Apply the given `policy` to the `previous.*` directories in the directory
  // of the index with the base name `indexBaseName` (each successful rebuild
  // retires the index that was served so far into such a directory, see
  // `makeIndexRebuildConfig`): keep or delete each of them according to
  // `keepPreviousIndexDir`, where the directories are ordered from the oldest
  // to the newest. Each decision is appended to the `rebuild-index` log of
  // the index with the base name `indexBaseName` (the log of the rebuild that
  // has just finished), not to the server log. This function never throws
  // (when this is called, the rebuild has already succeeded): a directory
  // that cannot be deleted is logged as an error in the server log and
  // skipped, and any other filesystem failure is also only logged.
  static void cleanUpPreviousIndexDirs(const std::string& indexBaseName,
                                       KeepPreviousIndexDirs policy);

 private:
  // The implementation of `cleanUpPreviousIndexDirs` above, which wraps this
  // function in a try-catch.
  static void cleanUpPreviousIndexDirsImpl(const std::string& indexBaseName,
                                           KeepPreviousIndexDirs policy);

  // Write each materialized view that exists on disk for the index with the
  // base name `oldOnDiskBase` again for the index in `newIndexAndViews`, by
  // running the query of the view on that index. Return the names of the
  // views that were written.
  //
  // NOTE 1: The `Id`s in the files of a view refer to the vocabulary of the
  // index the view was written for, so the files cannot be reused for a
  // rebuilt index.
  //
  // NOTE 2: A view that cannot be written (it stores no query, or its query
  // fails) is skipped with a message in the log, so that the rebuild as a
  // whole still succeeds. The views are not loaded when this function
  // returns, because `moveRebuiltIndexIntoPlace` requires that.
  std::vector<std::string> rewriteMaterializedViews(
      const std::string& oldOnDiskBase,
      const std::shared_ptr<IndexAndViews>& newIndexAndViews,
      const ad_utility::SharedCancellationHandle& handle) const;

 public:
  // Move a freshly rebuilt index into the place of the old one. There are two
  // indices involved, both with base names given by `config`: the old index
  // that is currently being served (at `config.oldIndexSource()`), and the
  // freshly rebuilt index `newIndexAndViews` (built in a temporary location at
  // `config.newIndexSource()`). This function performs two renames and then
  // re-anchors the new index in memory:
  //
  // 1. Move the files of the old index (including its materialized views and
  //    its build log) from `config.oldIndexSource()` to
  //    `config.oldIndexTarget()`.
  // 2. Move the files of the freshly rebuilt index from
  //    `config.newIndexSource()` to `config.newIndexTarget()`.
  // 3. Remove the directory that contained `config.newIndexSource()`, which
  //    step 2 has emptied (if it is actually empty). A failure here is only
  //    logged as a warning.
  // 4. Re-anchor all path-derived state of the new index in memory (on-disk
  //    base name, files for persisted updates and graph names, and the views
  //    manager) to `config.newIndexTarget()`.
  // 5. Apply the `policy` for which `previous.*` index directories to keep
  //    (see `cleanUpPreviousIndexDirs` above), right after step 1 has retired
  //    the old index into such a directory. The default policy `all` keeps
  //    everything, i.e. performs no cleanup.
  //
  // Steps 1 to 3 are the pure on-disk part of the swap and are performed by
  // `qlever::moveIndexIntoPlace` (see `index/IndexSwap.h`), which is shared
  // with `qlever-upgrade-index`.
  //
  // Typically, `config.newIndexTarget()` is `config.oldIndexSource()`, i.e. the
  // new index is served from the place of the old index (so that a later
  // restart loads the latest index); this works because step 1 has already
  // freed that place. Existing files that may still exist at
  // `config.oldIndexTarget()` or `config.newIndexTarget()` may be overwritten,
  // so callers have to make sure the directories to write to are safe. The
  // renames keep the open file handles of both indices valid, so running
  // queries are not affected. This must be called BEFORE swapping in the new
  // `IndexAndViews`, and with the guarantee that no updates are added
  // concurrently (an update between the renames and the re-anchoring would
  // persist to the old path). If this throws halfway through, the in-memory
  // state still refers to a consistent old index, but some files will have been
  // moved and others won't, so when restarting, files need to be moved into the
  // proper directory first. This should realistically never happen since all
  // this function does is string concatenation and moving files around. This
  // function assumes that file handles are never reopened, so moving the files
  // while the file handle is still open is fine in POSIX compliant systems.
  static void moveRebuiltIndexIntoPlace(
      IndexAndViews& newIndexAndViews, const IndexSwapConfig& config,
      KeepPreviousIndexDirs policy = KeepPreviousIndexDirs::All);

  // The result of the first phase of an index rebuild (see
  // `rebuildIndexToDisk`): a snapshot of the delta triples taken at the start
  // of the rebuild, the mapping from the old vocabulary `Id`s to the new ones,
  // the freshly built index (loaded from disk) paired with a
  // `MaterializedViewsManager` without loaded views, and the names of the
  // views that `swapInRebuiltIndex` has to load (see `rebuildIndexToDisk`).
  using RebuildResult =
      std::tuple<LocatedTriplesSharedState, indexRebuilder::IndexRebuildMapping,
                 std::shared_ptr<IndexAndViews>, std::vector<std::string>>;

  // The two functions below implement an index rebuild. They are only available
  // in the C++20 build. They rely on `materializeToIndex` and
  // `DeltaTriples::addFromSnapshotDiff`, which are excluded from the reduced
  // C++17 feature set.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

  // Build a new index from the current state of `index` and write it to disk
  // under the base name `config.newIndexSource()` (the containing directory is
  // created if it does not exist), then load it into a fresh `IndexAndViews`.
  // This is the expensive, read-only first phase of an index rebuild. It
  // returns the data required by `swapInRebuiltIndex` to atomically switch over
  // to the new index. `handle` can be used to cancel the rebuild. The reason
  // why `index` has to be passed in manually instead of using
  // `indexAndViewsSnapshot()` is to avoid a TOCTOU class of bugs.
  //
  // The materialized views of `index` are written again for the new index (see
  // `rewriteMaterializedViews`). Those of them that are loaded in
  // `viewsManager`, which has to be the manager that belongs to `index`, are
  // loaded for the new index by `swapInRebuiltIndex`.
  [[nodiscard]] RebuildResult rebuildIndexToDisk(
      Index& index, const MaterializedViewsManager& viewsManager,
      const IndexSwapConfig& config,
      const ad_utility::SharedCancellationHandle& handle) const;

  // Remap the delta triples that accumulated on the old `index` (which has to
  // be the exact same index that was used to create `rebuildResult`) onto the
  // freshly built index (using the `rebuildResult` produced by
  // `rebuildIndexToDisk`) and atomically swap the new index in. Calling this
  // also persists the remapped delta triples to disk so that they are not lost
  // if the engine is later restarted on the rebuilt index. The reason why
  // `index` has to be passed in manually instead of using
  // `indexAndViewsSnapshot()` is to avoid a TOCTOU class of bugs. It is crucial
  // that this function is only called when you can guarantee no updates are
  // added during the duration of this function call.
  //
  // Before the swap, `moveRebuiltIndexIntoPlace` is called, which moves the
  // files of the old index to `config.oldIndexTarget()` and the files of the
  // new index from `config.newIndexSource()` to `config.newIndexTarget()` (by
  // default the place of the old index), removes the directory in which the
  // new index was built, and applies the policy from `keepPreviousIndexDirs`
  // for which `previous.*` index directories to keep. Then the views that
  // were loaded for the old index are loaded for the new one.
  void swapInRebuiltIndex(const Index& index, RebuildResult rebuildResult,
                          const ad_utility::SharedCancellationHandle& handle,
                          const IndexSwapConfig& config,
                          KeepPreviousIndexDirs keepPreviousIndexDirs);
#endif

  QueryResultCache& cache() { return cache_; }
  const QueryResultCache& cache() const { return cache_; }

  // The allocator of the query engine. It is a non-owning copy (see
  // `nonOwningCopy()`), so neither it, nor any of its copies, nor memory
  // allocated by them may outlive this instance.
  Allocator<Id>& allocator() { return allocator_; }
  const Allocator<Id>& allocator() const { return allocator_; }

  NamedResultCache& namedResultCache() { return namedResultCache_; }
  const NamedResultCache& namedResultCache() const { return namedResultCache_; }
};
}  // namespace qlever

#endif  // QLEVER_SRC_LIBQLEVER_QLEVER_H
