// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_MATERIALIZEDVIEWS_H_
#define QLEVER_SRC_ENGINE_MATERIALIZEDVIEWS_H_

#include <absl/strings/str_cat.h>
#include <gtest/gtest_prod.h>

#include <stdexcept>

#include "backports/filesystem.h"
#include "engine/MaterializedViewsQueryAnalysis.h"
#include "engine/VariableToColumnMap.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "global/Constants.h"
#include "global/MaterializedViewConstants.h"
#include "index/DeltaTriples.h"
#include "index/ExternalSortFunctors.h"
#include "index/Permutation.h"
#include "libqlever/QleverTypes.h"
#include "parser/GraphPatternOperation.h"
#include "parser/MaterializedViewQuery.h"
#include "parser/ParsedQuery.h"
#include "parser/SparqlTriple.h"
#include "util/HashMap.h"
#include "util/Synchronized.h"

// Forward declarations
class QueryExecutionContext;
class QueryExecutionTree;
class IndexScan;

// NOTE: The version of the on-disk representation of a materialized view and
// the filenames of its files are declared in
// `global/MaterializedViewConstants.h`, which is included above, because they
// are also needed by code that must not depend on the query engine.

// The `MaterializedViewWriter` can be used to write a new materialized view to
// disk, given an already planned query. The query will be executed lazily and
// the results will be written to the view.
class MaterializedViewWriter {
 private:
  // Filename components for writing the view to disk.
  std::string onDiskBase_;
  std::string name_;

  // Query plan to retrieve the view's rows.
  std::shared_ptr<const QueryExecutionTree> qet_;
  std::shared_ptr<const QueryExecutionContext> qec_;
  ParsedQuery parsedQuery_;

  // Memory limit and allocator for `CompressedExternalIdTableSorter`, which is
  // used if the query result is not correctly sorted.
  ad_utility::MemorySize memoryLimit_;
  ad_utility::AllocatorWithLimit<Id> allocator_;

  // The number of rows per block of the view (the value of the runtime
  // parameter `materialized-view-rows-per-block` when the writer was created).
  size_t rowsPerBlock_;

  // The correctly ordered column names of the view.
  std::vector<Variable> columnNames_;

  // The columns of the `IdTable`s we get when executing the query can be in
  // arbitrary order. This permutation needs to be applied to get `IdTable`s
  // with the same column ordering as the `SELECT` statement.
  std::vector<ColumnIndex> columnPermutation_;

  // The number of empty columns to add to the query result such that the
  // resulting table has at least four columns.
  uint8_t numAddEmptyColumns_;

  using RangeOfIdTables = ad_utility::InputRangeTypeErased<IdTableStatic<0>>;
  // A view is stored sorted lexicographically by all its columns in the
  // internal order of the `Id`s, so the comparator compares whole rows.
  using Comparator = SortText;
  // Sorter for the view's permutation with a dynamic number of columns
  // (template argument `NumStaticCols == 0`).
  using Sorter = ad_utility::CompressedExternalIdTableSorter<Comparator, 0>;

  using PlannedQuery = qlever::PlannedQuery;

  // Initialize a writer given the base filename of the view and a planned
  // query. The view will be written to files prefixed with the index basename
  // followed by the view name.
  MaterializedViewWriter(std::string onDiskBase, std::string name,
                         const PlannedQuery& plannedQuery,
                         ad_utility::MemorySize memoryLimit,
                         ad_utility::AllocatorWithLimit<Id> allocator);

  // Called from the constructor. A view is always stored sorted by the
  // internal order of all its columns. An `ORDER BY`, which requests the
  // semantic order, is therefore never consistent with the view's storage
  // order and always rejected; an `INTERNAL SORT BY` that does not request a
  // prefix of the view's columns would have its requested order silently
  // discarded when writing the view and is therefore also rejected.
  void throwIfOrderByInconsistentWithViewOrder() const;

  // Called from the constructor. A view is always re-sorted by all its columns
  // for on-disk storage, so a `LIMIT`/`OFFSET` in the defining query would not
  // even consistently determine which rows end up in the view. It is therefore
  // rejected. If the user wants to circumvent this, they can use an explicit
  // subquery.
  void throwIfLimitOffset() const;

  // Get the base filename for the view's permutation and metadata files. This
  // name is the result of concatenating `onDiskBase` and `name`.
  std::string getFilenameBase() const;

  // Helper that computes the column ordering how the `IdTable`s from executing
  // the `QueryExecutionTree` must be permuted to match the requested target
  // columns and column ordering. This is called in the constructor to populate
  // `columnNamesAndPermutation_`.
  using ColumnNameAndIndex = std::pair<Variable, ColumnIndex>;
  struct ColumnNamesAndPermutation {
    std::vector<ColumnNameAndIndex> columnNamesAndIndices_;
    uint8_t numAddEmptyColumns_;
  };
  ColumnNamesAndPermutation getIdTableColumnNamesAndPermutation() const;

  // The number of columns of the view.
  size_t numCols() const {
    return columnPermutation_.size() + numAddEmptyColumns_;
  }

  // Helper to permute an `IdTable` according to `columnPermutation_` and verify
  // that there are no `LocalVocabEntry` values in any of the selected columns.
  void permuteIdTableAndCheckNoLocalVocabEntries(IdTable& block) const;

  // Helper for `computeResultAndWritePermutation`: If the query given by the
  // user is already sorted correctly, this function can be used to obtain the
  // permuted blocks.
  RangeOfIdTables getBlocksForAlreadySortedResult(
      std::shared_ptr<const Result> result) const;

  // Helper for `computeResultAndWritePermutation`: If the query given by the
  // user is not sorted correctly, this function can be used to invoke the
  // external sorted and obtain sorted and correctly permuted blocks.
  RangeOfIdTables getBlocksForUnsortedResult(
      Sorter& spoSorter, std::shared_ptr<const Result> result) const;

  // Helper for `computeResultAndWritePermutation`: Checks if the result is
  // correctly sorted and invokes `getBlocksForAlreadySortedResult` or
  // `getBlocksForUnsortedResult` accordingly.
  RangeOfIdTables getSortedBlocks(Sorter& spoSorter,
                                  std::shared_ptr<const Result> result) const;

  // Helper for `computeResultAndWritePermutation`: given sorted and permuted
  // blocks from `getSortedBlocks`, write the `Permutation` to disk using
  // `CompressedRelationWriter`. Returns the permutation metadata.
  IndexMetaData writePermutation(RangeOfIdTables sortedBlocksSPO) const;

  // Helper for `computeResultAndWritePermutation`: Writes the metadata JSON
  // files with column names, ordering and the given number of distinct values
  // (one per column in `columnNames_`) to disk.
  void writeViewMetadata(const std::vector<size_t>& numDistinct) const;

  // Actually computes, permutes and if needed externally sorts the query result
  // and writes the view (SPO permutation and metadata) to disk.
  void computeResultAndWritePermutation() const;

  friend MaterializedViewsManager;
};

// This class represents a single loaded `MaterializedView`. It can be used for
// `IndexScan`s.
class MaterializedView : public std::enable_shared_from_this<MaterializedView> {
 private:
  std::string onDiskBase_;
  std::string name_;
  // The permutation of the view. Its allocator is the one that all scans of
  // the view allocate through, so it has to be the allocator of the query
  // memory limit (see the constructor below), else scans of views are not
  // counted against the limit.
  std::shared_ptr<Permutation> permutation_;
  VariableToColumnMap varToColMap_;
  // The number of distinct values of each column over the whole view (if
  // stored in the view's info JSON), see `numDistinct` below.
  std::vector<std::optional<size_t>> numDistinct_;
  // Whether the view is stored sorted by all its columns, see
  // `isSortedOnAllColumns` below.
  bool isSortedOnAllColumns_ = false;
  // The number of rows per block that the view was written with (if stored in
  // the view's info JSON), see `rowsPerBlock` below.
  std::optional<size_t> rowsPerBlock_;
  std::shared_ptr<LocatedTriplesState> locatedTriplesState_;
  std::optional<std::string> originalQuery_;
  std::optional<ParsedQuery> parsedQuery_;

  // Lookup table for `BIND` statements from the view's query. Maps the cache
  // keys of the `BIND` expressions (based on the column indices in the view) to
  // the target column index.
  materializedViewsQueryAnalysis::BindExpressionAndTargetCol coveredBinds_;

  using AdditionalScanColumns = SparqlTripleSimple::AdditionalScanColumns;

  // Helper to create an empty `LocatedTriplesState` for `IndexScan`s as
  // materialized views do not support updates yet.
  std::shared_ptr<LocatedTriplesState> makeEmptyLocatedTriplesState(
      const ad_utility::AllocatorWithLimit<Id>& allocator) const;

  FRIEND_TEST(MaterializedViewsTest, ManualConfigurations);

 public:
  // Load a materialized view from disk given the filename components. The
  // constructor will throw an exception if the name is invalid or the view does
  // not exist. All scans of the view allocate through `allocator`, which
  // therefore should be the allocator of the query memory limit whenever the
  // view is used to answer queries. The overload without an allocator (for
  // uses outside an engine, currently only tests) does not limit the memory.
  MaterializedView(std::string onDiskBase, std::string name,
                   ad_utility::AllocatorWithLimit<Id> allocator);
  MaterializedView(std::string onDiskBase, std::string name)
      : MaterializedView{std::move(onDiskBase), std::move(name),
                         ad_utility::makeUnlimitedAllocator<Id>()} {}

  // Connect the permutation's back-reference to this view. Must be called
  // after the `MaterializedView` is managed by a `shared_ptr`.
  void connectPermutationBackReference();

  // Get the name of the view.
  const std::string& name() const { return name_; }

  // Get the variable to column map.
  const VariableToColumnMap& variableToColumnMap() const {
    return varToColMap_;
  }

  // Get the number of distinct values of a column over the whole view, or
  // `std::nullopt` if it is unknown (e.g. for views written by older versions
  // of QLever or for the empty columns added to views with fewer than four
  // columns). It is used to estimate multiplicities (see `IndexScan`).
  std::optional<size_t> numDistinct(ColumnIndex col) const {
    return col < numDistinct_.size() ? numDistinct_[col] : std::nullopt;
  }

  // Return true iff the view is stored sorted by all its columns. Views written
  // by older versions of QLever are only sorted by their first four columns.
  bool isSortedOnAllColumns() const { return isSortedOnAllColumns_; }

  // Get the number of rows per block that the view was written with, or
  // `std::nullopt` if it is unknown. Views written by older versions of QLever
  // have the block size of the index.
  std::optional<size_t> rowsPerBlock() const { return rowsPerBlock_; }

  // Get the original query string used for writing the view.
  const std::optional<std::string>& originalQuery() const {
    return originalQuery_;
  }

  // Get a parsed version of the original query, used for query analysis.
  const std::optional<ParsedQuery>& parsedQuery() const { return parsedQuery_; }

  // Return the combined filename from the index' `onDiskBase` and the name of
  // the view. Note that this function does not check for validity or existence.
  static std::string getFilenameBase(std::string_view onDiskBase,
                                     std::string_view name);

  // Return a pointer to the open `Permutation` object for this view. Note that
  // this is always an SPO permutation because materialized views are indexed on
  // the first column. The result of this function is guaranteed to never be
  // `nullptr`.
  std::shared_ptr<const Permutation> permutation() const;

  // Return a reference to the `LocatedTriplesSnapshot` for the permutation. For
  // now this is always an empty snapshot but with the correct permutation
  // metadata.
  LocatedTriplesSharedState locatedTriplesState() const;

  // Checks if the given name is allowed for a materialized view. Currently only
  // alphanumerics, underscores, and hyphens are allowed. This is relevant for
  // safe filenames and for correctly splitting the special predicate.
  static bool isValidName(std::string_view name);
  static void throwIfInvalidName(std::string_view name);

  // Given a `MaterializedViewQuery` obtained from a special `SERVICE` or
  // predicate, compute the `SparqlTripleSimple` to be passed to the constructor
  // of `IndexScan` such that the columns requested by the user are returned.
  SparqlTripleSimple makeScanConfig(
      const parsedQuery::MaterializedViewQuery& viewQuery) const;

  // Helpers for checking metadata-dependent invariants of
  // `MaterializedViewQuery` in `makeScanConfig`.
  void throwIfScanColumnMissing(const std::optional<TripleComponent>& s) const;
  void throwIfColumnsHaveIllegalFixedValues(
      const std::optional<TripleComponent>& s, const TripleComponent& p,
      const TripleComponent& o) const;
  void throwIfColumnNotInView(const Variable& column) const;
  void throwIfAdditionalColumnIsNotVariable(const Variable& column,
                                            const TripleComponent& value) const;
  void throwIfScanColumnIsSetTwice(const std::optional<TripleComponent>& s,
                                   const TripleComponent& value) const;
  void throwIfVariableUsedTwice(
      const ad_utility::HashSet<Variable>& variablesSeen,
      const TripleComponent& target) const;

  // Given a `QueryExecutionContext` and the arguments for `makeScanConfig`
  // construct an `IndexScan` operation for scanning the requested columns
  // of this view. The result of this function is guaranteed to never be
  // `nullptr`.
  std::shared_ptr<IndexScan> makeIndexScan(
      QueryExecutionContext* qec,
      const parsedQuery::MaterializedViewQuery& viewQuery) const;

  using ColumnMapping = ad_utility::HashMap<size_t, size_t>;
  std::shared_ptr<IndexScan> makeIndexScan(QueryExecutionContext* qec,
                                           const VariableToColumnMap& varToCol,
                                           const ColumnMapping& colMap) const;

  // Compute the cache key corresponding to the query of this materialized view.
  // Requires a `QueryExecutionContext` to access the index, and the
  // materialized view must know its original query. If `qec` is `nullptr` or
  // the view does not know its original query, both members of the returned
  // struct are `nullopt` (currently used by tests).
  struct CacheKeyAndColumnMapping {
    std::string cacheKey_;
    ColumnMapping columnMapping_;
  };
  struct CacheKeyWithAndWithoutInvariantPatterns {
    std::optional<CacheKeyAndColumnMapping> full_;
    std::optional<CacheKeyAndColumnMapping> withoutInvariants_;
  };
  CacheKeyWithAndWithoutInvariantPatterns computeCacheKey(
      const QueryExecutionContext* qec) const;

  // If the materialized view contains a top-level `BIND` statement where the
  // expression matches the given cache key, return the column index of the
  // `BIND`'s target variable.
  //
  // IMPORTANT: This works only if the caller can guarantee that the variables
  // in the `BIND` expression have been mapped to exactly the same column
  // indices as in the view while generating the cache key.
  std::optional<size_t> lookupBindTargetColumn(
      const std::string& bindCacheKey) const;

  // Dummy variables for internal use.
  static const Variable& dummySubject();
  static const Variable& dummyPredicate();
  static const Variable& dummyObject();
};

// Shorthand for query rewriting helper class.
using materializedViewsQueryAnalysis::MaterializedViewJoinReplacement;

// The `MaterializedViewsManager` is part of the `QueryExecutionContext` and is
// used to manage the currently loaded `MaterializedViews` in a `Server` or
// `Qlever` instance.
class MaterializedViewsManager {
 private:
  std::string onDiskBase_;

  // The allocator that the views loaded by this manager allocate through when
  // they are scanned (see `MaterializedView`). It is the allocator of the
  // query memory limit when the manager belongs to a `Qlever` engine.
  ad_utility::AllocatorWithLimit<Id> allocator_ =
      ad_utility::makeUnlimitedAllocator<Id>();

  // Set by `retireOnDiskFiles` (see there) once the files of the index this
  // manager belongs to have been moved away by an index rebuild, after which
  // this manager must not create or delete any file under `onDiskBase_`
  // anymore. Accessed only through `lockIfNotRetired` below, whose shared lock
  // makes the "not retired" answer stay valid for as long as it is held.
  //
  // NOTE: Whenever this and `loadedViews_` are held at the same time, this one
  // has to be locked first, otherwise `retireOnDiskFiles` can deadlock against
  // a concurrent write or deletion of a view. Since `lockIfNotRetired` is
  // private and used only by `writeViewToDisk` and `deleteView`, which both
  // take it before touching `loadedViews_`, no code holding `loadedViews_` can
  // ask for this lock, so the two can not be acquired in the opposite order.
  //
  // NOTE: This deliberately is a separate `Synchronized` and not a member of
  // `LoadedViews` below, although that would make the above ordering rule
  // unnecessary. The two locks have very different hold times: this one is held
  // in shared mode for the whole duration of writing a view (query execution,
  // external sorting and writing the permutation), whereas `loadedViews_` is
  // held only for the short lookups and updates of the loaded views. Merging
  // them would mean that `getView`, which needs the exclusive lock to load a
  // view lazily, has to wait for a concurrent view write to finish.
  ad_utility::Synchronized<bool> onDiskFilesRetired_{false};

  // Return a lock that blocks `retireOnDiskFiles` for as long as it is held, or
  // throw if the on-disk files have already been retired. Every operation that
  // creates or deletes a file under `onDiskBase_` has to hold such a lock for
  // its whole duration: only then is it guaranteed that the files it touches
  // still belong to this manager's index, and not to a rebuilt index that has
  // taken over `onDiskBase_` in the meantime. `description` is a verb phrase
  // naming the operation and is only used for the error message.
  [[nodiscard]] auto lockIfNotRetired(std::string_view description) const {
    auto lock = onDiskFilesRetired_.rlock();
    if (*lock) {
      throw std::runtime_error{absl::StrCat(
          "Cannot ", description,
          " because the files of the index it belongs to have been moved away "
          "by an index rebuild. Please retry the operation, it will then be "
          "applied to the rebuilt index.")};
    }
    return lock;
  }

  // Helper struct to unify the locking of loaded views and `QueryPatternCache`.
  struct LoadedViews {
    ad_utility::HashMap<std::string, std::shared_ptr<MaterializedView>> views_;
    materializedViewsQueryAnalysis::QueryPatternCache queryPatternCache_;
  };

  mutable ad_utility::Synchronized<LoadedViews> loadedViews_;

  // Load the given view into `state` if it isn't loaded yet and return it.
  // Requires `state` to be the locked contents of `loadedViews_` (this is a
  // helper for `loadView` and `getView`, so that the latter can look up the
  // view atomically with loading it, without releasing the lock in between).
  std::shared_ptr<MaterializedView> loadViewIntoLockedState(
      const std::string& name, LoadedViews& state,
      const QueryExecutionContext* qec) const;

 public:
  MaterializedViewsManager() = default;
  explicit MaterializedViewsManager(std::string onDiskBase)
      : onDiskBase_{std::move(onDiskBase)} {}
  explicit MaterializedViewsManager(
      ad_utility::AllocatorWithLimit<Id> allocator)
      : allocator_{std::move(allocator)} {}

  // For use with the default constructor: set the index basename after creation
  // of the `MaterializedViewsManager`. This should only be called once and
  // before any calls to `loadView` and `getView`.
  void setOnDiskBase(const std::string& onDiskBase);

  // Permanently prevent this manager from creating or deleting any further view
  // file under `onDiskBase_`. This has to be called before the files of the
  // index this manager belongs to are moved away by an index rebuild (see
  // `Server::rebuildIndex`, which is the only caller, and
  // `Qlever::moveRebuiltIndexIntoPlace`, which performs the move). Otherwise a
  // view that is written concurrently with that move can end up under the base
  // name that the rebuilt index has just taken over, even though its `Id`s
  // refer to the vocabulary of the old index.
  //
  // Taking the exclusive lock is what makes this airtight: it blocks until a
  // concurrent `writeViewToDisk` or `deleteView` has finished, so that the
  // files of such an operation are complete before the move enumerates them and
  // are therefore moved along with the rest of the old index (where they
  // belong). Every later attempt throws. Everything else, in particular
  // scanning views that are already loaded, keeps working, so that queries
  // which still hold a snapshot of the old index can finish.
  void retireOnDiskFiles() { *onDiskFilesRetired_.wlock() = true; }

  // Check if a materialized view is currently loaded.
  bool isViewLoaded(const std::string& name) const;

  // Return the names of all view files (of all views, loaded or not) that exist
  // on disk for the given index base name. Views are loaded lazily by name, so
  // the only way to enumerate them is to scan the directory for files with the
  // `<base>.view.` prefix (see `MaterializedView::getFilenameBase`). This is
  // used to move the views together with their index after a rebuild.
  static std::vector<ql::filesystem::path> viewFilesOnDisk(
      const ql::filesystem::path& onDiskBase);

  // Return the name and the query of each view (loaded or not) that exists on
  // disk for the given index base name, sorted by name. The query is
  // `std::nullopt` for a view written by an older version of QLever, which did
  // not store it. This is used to write the views again after an index rebuild.
  static std::vector<std::pair<std::string, std::optional<std::string>>>
  viewNamesAndQueriesOnDisk(const ql::filesystem::path& onDiskBase);

  // Since we don't want to break the const-ness in a lot of places just for the
  // loading of views, `loadedViews_` is mutable. Note that this is okay,
  // because the views themselves aren't changed (only loaded on-demand).
  // `qec` is forwarded to `MaterializedView::computeCacheKey` for cache-key
  // based query rewriting; passing `nullptr` skips that analysis (currently
  // used by tests that do not care about it).
  void loadView(const std::string& name,
                const QueryExecutionContext* qec) const;

  // Unload a materialized view if it is loaded and return `true`. Return
  // `false` (and do nothing else) if it is not loaded. It is `const` for the
  // same reason described above.
  bool unloadViewIfLoaded(const std::string& name) const;

  // Delete a materialized view: unload it if loaded and delete all of its files
  // from disk. Throws if the view does not exist.
  void deleteView(const std::string& name) const;

  // Load the given view if it is not already loaded and return it. This pointer
  // is never `nullptr`. If the view does not exist, the function throws. See
  // `loadView` above for details on the use of the `QueryExecutionContext`.
  std::shared_ptr<const MaterializedView> getView(
      const std::string& name, const QueryExecutionContext* qec) const;

  // The same as `MaterializedView::makeIndexScan` above, but load and use the
  // right view automatically as requested in the `MaterializedViewQuery`.
  std::shared_ptr<IndexScan> makeIndexScan(
      QueryExecutionContext* qec,
      const parsedQuery::MaterializedViewQuery& viewQuery) const;

  // Given a set of triples, check if some join operations that would be
  // required when evaluating them can be replaced by scans on materialized
  // views that are currently loaded. This is implemented using the
  // `queryPatternCache_`.
  std::vector<MaterializedViewJoinReplacement> makeJoinReplacementIndexScans(
      QueryExecutionContext* qec,
      const parsedQuery::BasicGraphPattern& triples) const;

  //  Check if there is a materialized view that can be used to replace a query
  //  with the given cache key. The `VariableToColumnMap` needs to be provided
  //  to apply the view's column permutation.
  std::shared_ptr<IndexScan> makeIndexScan(
      QueryExecutionContext* qec, std::string_view cacheKey,
      const VariableToColumnMap& varToCol) const;

  // Write a `MaterializedView` given a valid `name` (consisting only of
  // alphanumerics, underscores, and hyphens) and a `plannedQuery` to be
  // executed. The query's result is written to the view. The view is then
  // loaded automatically.
  //
  // If a view with the same name is already loaded, it is unloaded before
  // writing.
  //
  // The `memoryLimit` and `allocator` are used only for sorting the
  // permutation if the query result is not correctly sorted already. The
  // `plannedQuery` is executed with the normal query memory limit.
  void writeViewToDisk(
      std::string name, const qlever::PlannedQuery& plannedQuery,
      ad_utility::MemorySize memoryLimit = ad_utility::MemorySize::gigabytes(4),
      ad_utility::AllocatorWithLimit<Id> allocator =
          ad_utility::makeUnlimitedAllocator<Id>()) const;
};

#endif  // QLEVER_SRC_ENGINE_MATERIALIZEDVIEWS_H_
