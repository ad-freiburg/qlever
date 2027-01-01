// Copyright 2015 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de>
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_QUERYEXECUTIONTREE_H
#define QLEVER_SRC_ENGINE_QUERYEXECUTIONTREE_H

#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "backports/span.h"
#include "engine/QueryExecutionContext.h"
#include "engine/operation/Operation.h"
#include "parser/ParsedQuery.h"
#include "parser/data/Types.h"
#include "util/AllocateShared.h"
#include "util/ContainersWithAllocator.h"
#include "util/HashSet.h"
#include "util/StringWithAllocator.h"

// Strongly typed enum for controlling whether stripped variables are explicitly
// stored as stripped in this class, or completely hidden. (this is used to
// distinguish between subqueries and "ordinary" operations that just strip
// columns for efficiency reasons.
enum class HideStrippedColumns { False, True };

// A query execution tree. Processed bottom up, which gives an ordering to the
// operations needed to solve a query.
class QueryExecutionTree {
 public:
  QueryExecutionTree(QueryExecutionContext* qec,
                     std::shared_ptr<Operation> operation);

  const qlm::string& getCacheKey() const;

  // The cache key of the same tree without any prefilter, that is, without
  // the kept blocks in the keys of its index scans (see
  // `IndexScan::appendKeptBlocksToCacheKey`). Materialized views are stored
  // and looked up by this key.
  //
  // NOTE 1: Replacing a tree with dropped blocks by a view of the unfiltered
  // tree is correct for a prefilter, because its `Filter` is always applied
  // further up (see `QueryPlanner::applyPrefiltersToIndexScans`).
  //
  // NOTE 2: An `OrderBy` with a `LIMIT` also drops blocks of its child scan
  // (see `OrderBy::onLimitOffsetChanged`). The `OrderBy` and every tree above
  // it have the same result without that restriction, and the scan itself is
  // not replaced, because no view matched it before the restriction either.
  const qlm::string& getCacheKeyWithoutKeptBlocks() const;

  // True while this thread computes a `getCacheKeyWithoutKeptBlocks`. The
  // index scans then omit their kept blocks, and `getCacheKey` of each child
  // returns the key without the kept blocks.
  //
  // NOTE 1: This flag is an interim mechanism. The clean solution is a second
  // key function in the `Operation` interface, which each operation builds
  // explicitly from the corresponding keys of its children. Then remove this
  // function, the thread-local flag behind it, its use in `getCacheKey`, and
  // the check in `IndexScan::appendKeptBlocksToCacheKey`.
  //
  // NOTE 2: Until then, an operation must never store the result of its
  // `getCacheKeyImpl`, and must build it only from the `getCacheKey` of its
  // children. Otherwise, the key without the kept blocks is wrong for every
  // tree above it, and a materialized view is then not used although it
  // matches (the results stay correct).
  static bool isComputingCacheKeyWithoutKeptBlocks();

  const QueryExecutionContext* getQec() const { return qec_; }

  const VariableToColumnMap& getVariableColumns() const {
    return rootOperation_->getExternallyVisibleVariableColumns();
  }

  // For a given `ColumnIndex` return the corresponding `pair<Variable,
  // ColumnIndexAndTypeInfo>` by searching the `VariableToColumnMap`. If the
  // given column index does not exist, an `AD_CONTRACT_CHECK` fails. This runs
  // in O(numVariables) because it does a linear search over the
  // `VariableToColumnMap`.
  const VariableToColumnMap::value_type& getVariableAndInfoByColumnIndex(
      ColumnIndex colIdx) const;

  std::shared_ptr<Operation> getRootOperation() const { return rootOperation_; }

  // Get the column index that the given `variable` will have in the result of
  // this query. Throw if the variable is not part of the `VariableToColumnMap`.
  size_t getVariableColumn(const Variable& variable) const;

  // Similar to `getVariableColumn` above, but return `nullopt` if the variable
  // is not part of the `VariableToColumnMap`.
  std::optional<size_t> getVariableColumnOrNullopt(
      const Variable& variable) const;

  size_t getResultWidth() const { return resultWidth_.value(); }

  std::shared_ptr<const Result> getResult(bool requestLaziness = false) const {
    return rootOperation_->getResult(
        isRoot(), requestLaziness ? ComputationMode::LAZY_IF_SUPPORTED
                                  : ComputationMode::FULLY_MATERIALIZED);
  }

  // A variable, its column index in the Id space result, and the `ResultType`
  // of this column.
  struct VariableAndColumnIndex {
    std::string variable_;
    size_t columnIndex_;
    AD_SERIALIZE_FRIEND_FUNCTION(VariableAndColumnIndex) {
      serializer | arg.variable_;
      serializer | arg.columnIndex_;
    }
  };

  using ColumnIndicesAndTypes =
      std::vector<std::optional<VariableAndColumnIndex>>;

  // Returns a vector where the i-th element contains the column index and
  // `ResultType` of the i-th `selectVariable` in the `resultTable`
  ColumnIndicesAndTypes selectedVariablesToColumnIndices(
      const parsedQuery::SelectClause& selectClause,
      bool includeQuestionMark = true) const;

  const qlm::vector<ColumnIndex>& resultSortedOn() const {
    return rootOperation_->getResultSortedOn();
  }

  size_t getCostEstimate();

  size_t getSizeEstimate();

  float getMultiplicity(size_t col) const {
    return rootOperation_->getMultiplicity(col);
  }

  // The implementation of this method calls
  // `Operation::getUpdatedQueryExecutionTreeWithPrefilterApplied()` for the
  // root operation. Only `<PrefilterExpression, Variable>` pairs are passed,
  // where the corresponding `Variable` is visible in the `VariableToColumnMap`.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithPrefilterApplied(
      std::vector<Operation::PrefilterVariablePair> prefilterPairs) const;

  // The implementation of this method calls
  // `Operation::getUpdatedQueryExecutionTreeWithFilterFactsApplied()` for the
  // root operation. Only the `conjuncts` whose variables are all visible in the
  // `VariableToColumnMap` are passed.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithFilterFactsApplied(
      std::vector<filterFacts::Conjunct> conjuncts) const;

  // Call `Operation::makeTreeWithBindColumn` for the root operation, but only
  // if all the variables of the `BIND` expression are visible in this tree and
  // the target is not even a hidden variable of it. The variables that are
  // hidden in this tree (see `Operation::setSelectedVariablesForSubquery`)
  // remain hidden in the result, and the `LIMIT`/`OFFSET` of the root is
  // preserved.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const;

  // Check whether the result of this tree has a column for the given variable.
  // Note that this says nothing about whether that column might be UNDEF; use
  // `Operation::isVariableAlwaysDefined` if that distinction matters.
  bool containsVariable(Variable variable) const;

  bool knownEmptyResult();

  // Try to find the result for this tree in the LRU cache
  // of our qec. If found, we store a shared ptr to pin it
  // and set the size estimate correctly and the cost estimate
  // to zero. Currently multiplicities are not affected
  bool readFromCache();

  // Check whether the cache key of this `QueryExecutionTree` matches a loaded
  // materialized view. If yes, replace the `rootOperation_` with an `IndexScan`
  // on that view with a result equivalent to the current `rootOperation_`.
  void readFromMaterializedView();

  // recursively get all warnings from descendant operations
  std::vector<std::string> collectWarnings() const {
    return rootOperation_->collectWarnings();
  }

  bool& isRoot() noexcept { return isRoot_; }
  [[nodiscard]] const bool& isRoot() const noexcept { return isRoot_; }

  // Create a `QueryExecutionTree` that produces exactly the same result as
  // `qet`, but sorted according to the `sortColumns`. If `qet` is already
  // sorted accordingly, or sorted by another permutation of the same columns,
  // it is simply returned. The second overload is for braced lists like
  // `{0, 1}`, which do not convert to a `ql::span`.
  static std::shared_ptr<QueryExecutionTree> createSortedTreeAnyPermutation(
      std::shared_ptr<QueryExecutionTree> qet,
      ql::span<const ColumnIndex> sortColumns);
  static std::shared_ptr<QueryExecutionTree> createSortedTreeAnyPermutation(
      std::shared_ptr<QueryExecutionTree> qet,
      std::initializer_list<ColumnIndex> sortColumns);

  // Create a `QueryExecutionTree` that produces exactly the same result as
  // `qet`, but sorted according to the `sortColumns`. If `qet` is already
  // sorted accordingly, it is simply returned. If `explicitSort` is `true` and
  // a `Sort` operation has to be created, that `Sort` will not propagate a
  // `LIMIT`/`OFFSET` to its subtree. This is used for explicit `INTERNAL SORT
  // BY` clauses, where the complete sorted result is requested and the
  // limit-pushdown optimization is undesired. The second overload is for braced
  // lists (see above).
  static std::shared_ptr<QueryExecutionTree> createSortedTree(
      std::shared_ptr<QueryExecutionTree> qet,
      ql::span<const ColumnIndex> sortColumns, bool explicitSort = false);
  static std::shared_ptr<QueryExecutionTree> createSortedTree(
      std::shared_ptr<QueryExecutionTree> qet,
      std::initializer_list<ColumnIndex> sortColumns,
      bool explicitSort = false);

  // Create a `QueryExecutionTree` that produces the same set of results as
  // applying a `DISTINCT` on the columns `distinctIndices` to `qet`. In order
  // of preference:
  //  - If `qet` is already distinct wrt `distinctIndices` (e.g. a full index
  //    scan `?s ?p ?o`), `qet` is returned unchanged.
  //  - If `distinctIndices` is empty, the `DISTINCT` keeps at most one row and
  //    is realized as a `LIMIT 1` on (a clone of) `qet`.
  //  - If the root operation can push the `DISTINCT` down into its subtree(s)
  //    more efficiently (e.g. a `CartesianProductJoin`), that rewritten tree is
  //    returned.
  //  - Otherwise a `Distinct` operation is added on top.
  // The returned tree always exposes the same set of variables as `qet`, but
  // the column order may differ. The `distinctIndices` must not contain
  // duplicates.
  static std::shared_ptr<QueryExecutionTree> createDistinctTree(
      std::shared_ptr<QueryExecutionTree> qet,
      ql::span<const ColumnIndex> distinctIndices);

  // Similar to `createSortedTree` (see directly above), but create the sorted
  // trees for two different trees, the sort columns of which are specified as
  // a vector of two-dimensional arrays. This format often appears in
  // `QueryPlanner.cpp`.
  static std::pair<std::shared_ptr<QueryExecutionTree>,
                   std::shared_ptr<QueryExecutionTree>>
  createSortedTrees(std::shared_ptr<QueryExecutionTree> qetA,
                    std::shared_ptr<QueryExecutionTree> qetB,
                    ql::span<const std::array<ColumnIndex, 2>> sortColumns);

  // The return type of the `getSortedTreesAndJoinColumns` function below. It is
  // deliberately stored as a tuple vs. a struct with named members, so that we
  // can use `std::tie` on it (see for example `Minus.cpp`).
  using SortedTreesAndJoinColumns =
      std::tuple<std::shared_ptr<QueryExecutionTree>,
                 std::shared_ptr<QueryExecutionTree>,
                 qlm::vector<std::array<ColumnIndex, 2>>>;

  // First compute the join columns of the two trees, and then sort the trees by
  // those join columns. Return the sorted trees as well as the join columns.
  // Throw an exception if the two trees have no join columns in common.
  static SortedTreesAndJoinColumns getSortedSubtreesAndJoinColumns(
      std::shared_ptr<QueryExecutionTree> qetA,
      std::shared_ptr<QueryExecutionTree> qetB);

  // Return a clone/ deep copy of `qet` that only returns the specified
  // `variables` in its result. The variables that are stripped are stored in
  // the `strippedVariables_` of the result unless `hideStrippedColumns` is
  // `True`.
  static std::shared_ptr<QueryExecutionTree> makeTreeWithStrippedColumns(
      std::shared_ptr<QueryExecutionTree> qet,
      const std::set<Variable>& variablesToKeep,
      HideStrippedColumns hideStrippedColumns = HideStrippedColumns::False);

  // Return the column pairs where the two `QueryExecutionTree`s have the
  // same variable. The result is sorted by the column indices, so that it is
  // deterministic when called repeatedly. This is important to find a
  // `QueryExecutionTree` in the cache.
  static qlm::vector<std::array<ColumnIndex, 2>> getJoinColumns(
      const QueryExecutionTree& qetA, const QueryExecutionTree& qetB);

  // If the result of this `Operation` is sorted (either because this
  // `Operation` enforces this sorting, or because it preserves the sorting of
  // its children), return the variable that is the primary sort key. Else
  // return nullopt.
  std::optional<Variable> getPrimarySortKeyVariable() const {
    return getRootOperation()->getPrimarySortKeyVariable();
  }

  // Get the set of variables that were stripped from this tree when created
  // via `makeTreeWithStrippedColumns`. These are variables that were present
  // before stripping but are gone afterwards.
  const ad_utility::HashSet<Variable>& getStrippedVariables() const {
    return strippedVariables_;
  }

  // _____________________________________________________________
  friend void PrintTo(const QueryExecutionTree& tree, std::ostream* os) {
    auto& s = *os;
    s << tree.getRootOperation()->getDescriptor();
  }

  LimitOffsetHandling handlesLimitOffset() const {
    return getRootOperation()->handlesLimitOffset();
  }

  // Set the value of the `LIMIT`/`OFFSET` clause that will be applied to the
  // result of this operation. For `childrenAreExclusivelyOwned` see
  // `Operation::applyLimitOffset`.
  void applyLimitOffset(const LimitOffsetClause& limitOffsetClause,
                        bool childrenAreExclusivelyOwned) {
    getRootOperation()->applyLimitOffset(limitOffsetClause,
                                         childrenAreExclusivelyOwned);
    updateCacheKeyAndSizeEstimate();
  }

 private:
  // Directly set the `LIMIT`/`OFFSET` on the root operation without merging
  // and without calling `onLimitOffsetChanged`. This is the only intended way
  // to restore a previously set limit/offset that was removed by a
  // cloning/rewriting operation (e.g. column stripping).
  void setLimitOffsetDirectlyWithoutTriggeringHooks(
      const LimitOffsetClause& limitOffsetClause) {
    getRootOperation()->setLimitOffsetDirectlyWithoutTriggeringHooks(
        limitOffsetClause);
    updateCacheKeyAndSizeEstimate();
  }

  // Compute `cacheKey_` and `cacheKeyWithoutKeptBlocks_` from the root
  // operation.
  void updateCacheKeys();

  // After any change to the limit/offset of the root operation, the cached
  // `cacheKey_` and `sizeEstimate_` must be refreshed.
  void updateCacheKeyAndSizeEstimate() {
    updateCacheKeys();
    sizeEstimate_ = getRootOperation()->getSizeEstimate();
  }

  QueryExecutionContext* qec_;  // No ownership
  std::shared_ptr<Operation> rootOperation_ =
      nullptr;  // Owned child. Will be deleted at deconstruction.
  std::optional<size_t> sizeEstimate_ = std::nullopt;
  std::optional<qlm::string> cacheKey_ = std::nullopt;
  // Only set if it differs from `cacheKey_`, that is, if a prefilter dropped
  // blocks of an index scan in this tree.
  std::optional<qlm::string> cacheKeyWithoutKeptBlocks_ = std::nullopt;
  std::optional<size_t> resultWidth_ = std::nullopt;
  bool isRoot_ = false;  // used to distinguish the root from child
                         // operations/subtrees when pinning only the result.

  std::shared_ptr<const Result> cachedResult_ = nullptr;

  // The variables that this tree semantically could expose, but has stripped
  // away for performance reasons.
  ad_utility::HashSet<Variable> strippedVariables_;

 public:
  // Helper class to avoid bug in g++ that leads to memory corruption when
  // used inside of coroutines when using srd::array<std::string, 3> instead
  // see https://gcc.gnu.org/bugzilla/show_bug.cgi?id=103909 for more
  // information
  struct StringTriple {
    std::string subject_;
    std::string predicate_;
    std::string object_;
    StringTriple(std::string subject, std::string predicate, std::string object)
        : subject_{std::move(subject)},
          predicate_{std::move(predicate)},
          object_{std::move(object)} {}
    StringTriple() = default;
  };

  // define a `makeShared` member function that has the same interface as
  // `std::make_shared`, but allocates via the `qec_->getAllocator()` (see
  // `util/AllocateShared.h`).
  DEFINE_MAKE_SHARED_MEMBER(qec_->getAllocator())

  std::shared_ptr<QueryExecutionTree> clone() const {
    return makeShared<QueryExecutionTree>(qec_, rootOperation_->clone());
  }
};

namespace ad_utility {
// Create a `QueryExecutionTree` with `Operation` at the root.
// The `Operation` is created using `qec` and `args...` as constructor
// arguments.
//
// NOTE: Both the tree and the operation are allocated with the memory limited
// allocator of the query, such that they count towards its memory limit.
template <typename Operation, typename... Args>
std::shared_ptr<QueryExecutionTree> makeExecutionTree(
    QueryExecutionContext* qec, Args&&... args) {
  return qec->makeShared<QueryExecutionTree>(
      qec, qec->makeShared<Operation>(qec, AD_FWD(args)...));
}
}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_QUERYEXECUTIONTREE_H
