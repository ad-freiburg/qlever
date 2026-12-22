// Copyright 2015 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de>    [2015 - 2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de> [2018 - 2024]

#ifndef QLEVER_SRC_ENGINE_OPERATION_OPERATION_H
#define QLEVER_SRC_ENGINE_OPERATION_OPERATION_H

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest_prod.h>

#include <memory>

#include "backports/span.h"
#include "engine/QueryExecutionContext.h"
#include "engine/Result.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/RuntimeInformation.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "parser/data/LimitOffsetClause.h"
#include "rdfTypes/Variable.h"
#include "util/AllocateShared.h"
#include "util/CancellationHandle.h"
#include "util/CompilerExtensions.h"
#include "util/ContainersWithAllocator.h"
#include "util/CopyableSynchronization.h"
#include "util/Exception.h"
#include "util/StringWithAllocator.h"
#include "util/Synchronized.h"
#include "util/TypeTraits.h"

// forward declaration needed to break dependencies
class QueryExecutionTree;
class IndexScan;
class ExternalValues;
namespace parsedQuery {
struct Bind;
}

enum class ComputationMode {
  FULLY_MATERIALIZED,
  ONLY_IF_CACHED,
  LAZY_IF_SUPPORTED
};

enum class LimitOffsetHandling {
  // The operation does not handle `LIMIT`/`OFFSET` itself; it must be applied
  // externally on the result.
  NONE,
  // The operation propagates `LIMIT`/`OFFSET` to its children to reduce their
  // work, but does not enforce it on its own output — an external apply is
  // still required.
  PARTIAL,
  // The operation handles `LIMIT`/`OFFSET` end-to-end so that no external
  // apply is needed. This can mean applying it during its own processing
  // (e.g. `IndexScan` stops scanning after N rows), forwarding it to a child
  // that handles it (e.g. `Bind`, `Sort`), or both.
  FULL
};

class Operation : public std::enable_shared_from_this<Operation> {
 private:
  using SharedCancellationHandle = ad_utility::SharedCancellationHandle;
  using Milliseconds = std::chrono::milliseconds;

 protected:
  // The `QueryExecutionContext` for this particular element. No ownership.
  //
  // NOTE: This has to be the first data member of this class, because the
  // default member initializers of the members below use it (via
  // `makeShared`), and data members are initialized in declaration order.
  QueryExecutionContext* _executionContext;

 private:
  // Return the given `executionContext`, or throw if it is `nullptr` (see the
  // constructor below).
  static QueryExecutionContext* checkNotNull(
      QueryExecutionContext* executionContext) {
    AD_CONTRACT_CHECK(executionContext != nullptr,
                      "An `Operation` requires a `QueryExecutionContext`");
    return executionContext;
  }

  // Holds a precomputed Result of this operation if it is the sibling of a
  // Service operation.
  std::optional<std::shared_ptr<const Result>>
      precomputedResultBecauseSiblingOfService_;

  std::shared_ptr<RuntimeInformation> _runtimeInfo =
      makeShared<RuntimeInformation>();

  // Pointer to the `RuntimeInformation` tree; used in `signalQueryUpdate()`,
  // and reset in `createRuntimeInfoFromEstimates()`.
  std::shared_ptr<const RuntimeInformation> _rootRuntimeInfo = _runtimeInfo;
  QueryPlanningInfo queryPlanningInfo_;

  // Collect all the warnings that were created during the creation or
  // execution of this operation. This attribute is declared mutable in order to
  // allow const-functions in subclasses of Operation to add warnings.
  using ThreadsafeWarnings = ad_utility::Synchronized<std::vector<std::string>>;
  mutable ThreadsafeWarnings warnings_;

  // The limit from a SPARQL `LIMIT` clause.

  // Note: This limit will only be set in the following cases:
  // 1. This operation is the last operation of a subquery
  // 2. This operation is the last operation of a query AND it supports an
  //    efficient calculation of the limit (see also the `handlesLimitOffset()`
  //    function).
  // We have chosen this design (in contrast to a dedicated subclass
  // of `Operation`) to favor such efficient implementations of a limit in the
  // future.
  LimitOffsetClause limitOffset_;

  // Mutex that protects the `variableToColumnMap_` below.
  mutable ad_utility::CopyableMutex variableToColumnMapMutex_;
  // Store the mapping from variables to column indices. `nullopt` means that
  // this map has not yet been computed. This computation is typically performed
  // in the const member function `getInternallyVisibleVariableColumns`, so we
  // have to make it threadsafe.
  mutable std::optional<VariableToColumnMap> variableToColumnMap_;

  // Store the mapping from variables to column indices that is externally
  // visible. This might be different from the `variableToColumnMap_` in case of
  // a subquery that doesn't select all variables.
  mutable std::optional<VariableToColumnMap>
      externallyVisibleVariableToColumnMap_;

  // Mutex that protects the `_resultSortedColumns` below.
  mutable ad_utility::CopyableMutex _resultSortedColumnsMutex;

  // Store the list of columns by which the result is sorted.
  mutable std::optional<qlm::vector<ColumnIndex>> _resultSortedColumns =
      std::nullopt;

  // Whether a limit/offset that this operation does not fully handle itself is
  // applied post computation, and if so, whether the runtime information is
  // wrapped in a `LIMIT` row (only for `LimitOffsetHandling::NONE`). Set by
  // `runComputation` and used by `updateRuntimeStats`.
  enum class ExternalLimit {
    NOT_APPLIED,
    APPLIED_WITH_LIMIT_ROW,
    APPLIED_WITHOUT_LIMIT_ROW
  };
  ExternalLimit externalLimit_ = ExternalLimit::NOT_APPLIED;

  // See the documentation of the getter function below.
  bool canResultBeCached_ = true;

 public:
  // Holds a `PrefilterExpression` with its corresponding `Variable`.
  using PrefilterVariablePair = sparqlExpression::PrefilterExprVariablePair;

  // Constructor. The `executionContext` must not be `nullptr`, as it is
  // required by the default member initializers of the members above, so it
  // is checked before those are initialized.
  explicit Operation(QueryExecutionContext* executionContext)
      : _executionContext(checkNotNull(executionContext)) {}

  // Destructor.
  virtual ~Operation() {
    // Do NOT delete _executionContext, since
    // there is no ownership.
  }

 private:
  // The individual implementation of `getChildren` (see below) that has to be
  // customized by every child class. Note that it is deliberately `const`, but
  // hands out non-const pointers: computing the set of children doesn't modify
  // the operation, but the children themselves may well be modified by the
  // caller (e.g. by the `QueryPlanner`). The result is allocator-aware so that
  // its memory counts against the query's memory limit.
  virtual qlm::vector<QueryExecutionTree*> getChildrenImpl() const = 0;

 public:
  // Get non-owning pointers to all the held subtrees to actually use the
  // execution trees as trees.
  qlm::vector<QueryExecutionTree*> getChildren() { return getChildrenImpl(); }

  // Same as above, but for a `const Operation`, where the children may only be
  // read.
  qlm::vector<const QueryExecutionTree*> getChildren() const {
    qlm::vector<QueryExecutionTree*> children = getChildrenImpl();
    return {children.begin(), children.end(), allocator()};
  }

  // Recursively collect the warnings of this operation and all its
  // descendants.
  std::vector<std::string> collectWarnings() const;

  // Add a warning to the `Operation`. The warning will be returned by
  // `collectWarnings()` above. It is also added to the `warnings` detail of the
  // runtime information, so that it is part of the live updates (e.g. via
  // websocket) and survives cache hits. Duplicate warnings are ignored.
  void addWarning(std::string warning) const;

  // If unbound variables that are used in a query are supposed to throw because
  // the corresponding `RuntimeParameter` is set, then throw. Else add a
  // warning. Only use this for warnings about unbound variables.
  void addUnboundVariableWarningOrThrow(std::string warning) const;

  /**
   * @return A list of columns on which the result of this operation is sorted.
   */
  const qlm::vector<ColumnIndex>& getResultSortedOn() const;

  const Index& getIndex() const { return _executionContext->getIndex(); }

  virtual const LocatedTriplesState& locatedTriplesState() const {
    return _executionContext->locatedTriplesState();
  }

  // Get an updated `QueryExecutionTree` that applies as many of the given
  // `prefilters` as possible. If none of them applies, return `std::nullopt`,
  // signaling that the `QueryExecutionTree` will not be changed. This is the
  // default implementation.
  virtual std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithPrefilterApplied(
      [[maybe_unused]] const std::vector<PrefilterVariablePair>& prefilters)
      const {
    return std::nullopt;
  }

  // Runtime join filters: A lazy join of a computed input `left` with an
  // uncomputed subtree `right` restricts an `IndexScan` in `right` to the
  // blocks that can match `left` (see `RuntimeJoinFilter` and
  // `getLazyResultWithRuntimeJoinFilter`). This only works well if the scan is
  // *streamed* in `right` on the join variable: computing `right` lazily reads
  // the scan lazily, in the order of the join variable, and in step with the
  // result of `right`. That is, each operation from the root of `right` down to
  // the scan is sorted on the join variable and passes the rows of its child on
  // as soon as it has read them, without blocking on, re-sorting, or fully
  // materializing its child. Then the join reads `left` in step with the scan,
  // and the filter only has to buffer a few tables of `left` and blocks of the
  // scan.
  //
  // Otherwise the filter has to buffer the tables of `left` that it reads to
  // find the blocks of the scan, until the join reads them. This is no problem
  // if `left` is small or fully materialized (then nothing is buffered). But if
  // `left` is large and lazy, and the scan is consumed far ahead of the join,
  // e.g. because an operation on the path to the scan reads it completely
  // first, or discards all rows of many blocks (a selective `FILTER`), then a
  // large part of `left` would be buffered. This is guarded by a memory limit
  // in `RuntimeJoinFilter`, which disables the filter.
  //
  // The functions below find such a scan and copy the path to it.
  //
  // TODO<RobinTF> It might still pay off to add the filter to a scan that is
  // not streamed, e.g. below a `Sort` or in the right child of an `OPTIONAL`,
  // and rely on the memory limit if it fails.

  // A plain pair of an execution tree and an `IndexScan` in it (possibly deep
  // below its root), such that the scan is streamed in `tree_` (see above).
  // Returned by `tryCopyPathToStreamedScan` and `copyPathToStreamedScan`. The
  // operations from the root of `tree_` down to `scan_` are new copies, all
  // other operations are shared with the original tree. The copies are needed
  // because restricting the scan changes the results of all operations on this
  // path (but not their cache keys), so they must not share the state of the
  // original operations, and must not store their results in the cache.
  struct TreeWithStreamedScan {
    std::shared_ptr<QueryExecutionTree> tree_;
    std::shared_ptr<IndexScan> scan_;
  };

  // Return a copy of `tree` with a new scan that is streamed in it on
  // `variable` (see above), or `std::nullopt` if there is none. This checks the
  // conditions that hold for every operation on the path and then calls the
  // override of `copyPathToStreamedScan` of the root of `tree`, which checks
  // the conditions that are specific to the operation, and calls this function
  // again for the child that contains the scan. The common conditions are:
  // - `tree` is sorted on `variable` (else it can't stream the scan in the
  //   order of `variable`; e.g. a `Sort` on top of the scan, or a `Join` on
  //   another variable, would have to read the scan completely first),
  // - `tree` has no `LIMIT`/`OFFSET` (the restricted tree would yield other
  //   rows),
  // - `tree` is not the precomputed sibling of a `SERVICE`, and
  // - the result of `tree` is not in the cache (else it is read from there, and
  //   the scan is never computed).
  // The result has the same visible columns as `tree`. Its new operations don't
  // store their results in the cache, as these only contain the rows that can
  // match the other input of the join.
  static std::optional<TreeWithStreamedScan> tryCopyPathToStreamedScan(
      const QueryExecutionTree& tree, const Variable& variable);

 private:
  // Return a copy of this operation with a new scan that is streamed in it on
  // `variable`, or `std::nullopt` if there is none. Only call this via
  // `tryCopyPathToStreamedScan`, which has already checked the common
  // conditions. An operation may forward this to a child (via
  // `copyPathToStreamedScanInChild`) if
  // 1. removing the rows of the child whose `variable` doesn't match the other
  //    input of the join only removes rows of its own result whose `variable`
  //    doesn't match, and leaves the other rows unchanged, and
  // 2. it computes that child lazily whenever it is computed lazily itself, and
  //    passes on the rows of the child in step (see above).
  // The default implementation doesn't forward, which is correct for every
  // operation.
  //
  // NOTE: Only one scan gets the filter, and a scan only takes one filter. For
  // the joins, which forward to their left child and restrict the right one
  // themselves, see `JoinImpl::copyPathToStreamedScan`.
  // TODO<RobinTF> Restrict several scans with the same filter, e.g. all scans
  // of a star of joins on the same variable.
  virtual std::optional<TreeWithStreamedScan> copyPathToStreamedScan(
      [[maybe_unused]] const Variable& variable) const {
    return std::nullopt;
  }

 public:
  // Get a unique, not ambiguous string representation for a subtree.
  // This should act like an ID for each subtree.
  // Calls  `getCacheKeyImpl` and adds the information about the `LIMIT` clause.
  virtual qlm::string getCacheKey() const final;

  // Return true iff this operation and all of its children are guaranteed to
  // produce the same result on every invocation, OR are explicitly configured
  // to be treated as reproducible (e.g. SERVICE/LOAD with result caching
  // enabled, where the user guarantees that the remote endpoint returns a
  // stable result). A tree containing BNODE(), RAND(), UUID(), STRUUID(), or a
  // non-cached SERVICE/LOAD is not deterministic. Operations for which this
  // returns false must not be cloned (or only cloned if you can prove only one
  // of the clones will ever be used in the same query tree), as the clone would
  // share the same cache key but might compute a different result.
  [[nodiscard]] bool isDeterministic() const;

  // If this function returns `false`, then the result of this `Operation` will
  // never be stored in the cache. It might however be read from the cache. A
  // result is not stored if any of the following holds:
  //   - the operation is not deterministic (see `isDeterministic()`), because
  //     such a result could never be retrieved anyway: its cache key is either
  //     unique per instantiation, or the operation is not meant to be reused;
  //   - `disableStoringInCache()` was called on this operation;
  //   - `resultDoesMatchCacheKey()` returns `false`, i.e. the operation only
  //     returns a subset of the actual result associated with its cache key
  //     because it has been constrained by a parent operation (e.g. an
  //     `IndexScan` that has been prefiltered by another operation which it is
  //     joined with).
  virtual bool canResultBeCached() const final {
    return resultDoesMatchCacheKey() && canResultBeCached_ && isDeterministic();
  }

  // After calling this function, `canResultBeCached()` will return `false` (see
  // above for details).
  virtual void disableStoringInCache() final { canResultBeCached_ = false; }

 private:
  // Return whether the result produced by this `Operation` actually matches the
  // result associated with its cache key. This is `true` for almost all
  // operations, but `false` e.g. for an `IndexScan` that has been prefiltered
  // by a parent operation: such a scan shares the cache key of the unfiltered
  // scan but only produces a subset of its result, so storing it would poison
  // the cache entry for the full scan. This is independent of
  // `disableStoringInCache()` and of `isDeterministic()`; see
  // `canResultBeCached()` for how the three are combined.
  virtual bool resultDoesMatchCacheKey() const { return true; }

  // Per-class component of `isDeterministic()`. Return true iff this specific
  // operation (ignoring children) is deterministic. Override and return false
  // for operations that evaluate non-deterministic expressions (BIND/FILTER
  // with BNODE, RAND, UUID, or STRUUID). Operations that perform network
  // requests (SERVICE, LOAD) are non-deterministic by default, but report
  // `true` when their result caching is explicitly enabled, in which case the
  // user guarantees that the remote endpoint returns a stable result (and the
  // cache key becomes reproducible accordingly).
  [[nodiscard]] virtual bool isDeterministicImpl() const = 0;

  // The individual implementation of `getCacheKey` (see above) that has to
  // be customized by every child class.
  virtual qlm::string getCacheKeyImpl() const = 0;

 public:
  // Gets a very short (one line without line ending) descriptor string for
  // this Operation.  This string is used in the RuntimeInformation
  virtual std::string getDescriptor() const = 0;
  virtual size_t getResultWidth() const = 0;

  virtual size_t getCostEstimate() = 0;

  // The costs that `getCostEstimate` charges for the children (in the order of
  // `getChildren()`). By default, these are the cost estimates of the children,
  // but they can be lower, e.g. because a join reads only some blocks of an
  // index scan. `createRuntimeInfoFromEstimates` shows these costs in the
  // runtime information of the children.
  virtual std::vector<size_t> getCostEstimatesChargedForChildren();

  virtual uint64_t getSizeEstimate() final;

  // The cancellation handle of the query, which is stored in the
  // `QueryExecutionContext`.
  const SharedCancellationHandle& cancellationHandle() const {
    return _executionContext->cancellationHandle();
  }

 private:
  virtual uint64_t getSizeEstimateBeforeLimit() = 0;

 public:
  virtual float getMultiplicity(size_t col) = 0;
  virtual bool knownEmptyResult() = 0;

  // Get the mapping from variables to columns but without the variables that
  // are not visible to the outside because they were not selected by a
  // subquery.
  virtual const VariableToColumnMap& getExternallyVisibleVariableColumns()
      const final;

  // If this operation is the root of a subquery, it hides the variables that
  // the subquery does not select. Hide the same variables in `replacement`,
  // which was built from scratch to replace this operation (e.g. a clone or a
  // copy with a pushed-down `BIND`). The `additionalVisibleVariable` (e.g. the
  // target of the pushed-down `BIND`) stays visible.
  void keepHiddenVariablesHidden(
      Operation& replacement,
      std::optional<Variable> additionalVisibleVariable = std::nullopt) const;

  virtual void setSelectedVariablesForSubquery(
      const std::vector<Variable>& selectedVariables) final;

  /// Return true if this object is an instance of `IndexScan` and has the
  /// specified number of variables. For this to work this function needs to
  /// be overridden by `IndexScan` to do the right thing.
  virtual bool isIndexScanWithNumVariables(
      [[maybe_unused]] size_t target) const {
    return false;
  }

  // Check whether the given variable is part of the result of this `Operation`
  // and is always defined (that is, it is never UNDEF in the result). Note the
  // difference to `QueryExecutionTree::containsVariable`, which only checks for
  // the presence of the variable, no matter whether it might be UNDEF.
  bool isVariableAlwaysDefined(const Variable& variable) const;

  // Check whether all the given variables are part of the result of this
  // `Operation` and are always defined.
  bool areVariablesAlwaysDefined(
      const std::vector<const Variable*>& variables) const;

  // Check whether all the given variables are externally visible in the result
  // of this `Operation`, that is, neither hidden by a subquery nor stripped
  // away. In contrast to `areVariablesAlwaysDefined`, the variables may be
  // UNDEF.
  bool areVariablesVisible(const std::vector<const Variable*>& variables) const;

  // See the member variable with the same name below for documentation.
  std::optional<std::shared_ptr<const Result>>&
  precomputedResultBecauseSiblingOfService() {
    return precomputedResultBecauseSiblingOfService_;
  }

  RuntimeInformation& runtimeInfo() const { return *_runtimeInfo; }

  std::shared_ptr<RuntimeInformation> getRuntimeInfoPointer() {
    return _runtimeInfo;
  }

  QueryPlanningInfo& getQueryPlanningInfo() { return queryPlanningInfo_; }

  // Notify the `QueryExecutionContext` of the latest `RuntimeInformation` with
  // the given `sendPriority` (`Always` or `IfDue`).
  void signalQueryUpdate(RuntimeInformation::SendPriority sendPriority) const;

  /**
   * @brief Get the result for the subtree rooted at this element. Use existing
   * results if they are already available, otherwise trigger computation.
   * Always returns a non-null pointer, except for when `onlyReadFromCache` is
   * true (see below).
   * @param isRoot Has be set to `true` iff this is the root operation of a
   * complete query to obtain the expected behavior wrt cache pinning and
   * runtime information in error cases.
   * @param computationMode If set to `CACHE_ONLY` the result is only returned
   * if it can be read from the cache without any computation. If the result is
   * not in the cache, `nullptr` will be returned. If set to `LAZY` this will
   * request the result to be computable at request in chunks. If the operation
   * does not support this, it will do nothing.
   * @return A shared pointer to the result. May only be `nullptr` if
   * `onlyReadFromCache` is true.
   */
  std::shared_ptr<const Result> getResult(
      bool isRoot = false,
      ComputationMode computationMode = ComputationMode::FULLY_MATERIALIZED);

  // Optimization for lazy operations where the very nature of the operation
  // makes it unlikely to ever fit in cache when completely materialized.
  virtual bool unlikelyToFitInCache(
      [[maybe_unused]] ad_utility::MemorySize maxCacheableSize) const {
    return false;
  }

  // Return how this operation handles `LIMIT` and `OFFSET`. See the docs of
  // `LimitOffsetHandling` for the meaning of `NONE` / `PARTIAL` / `FULL`.
  [[nodiscard]] virtual LimitOffsetHandling handlesLimitOffset() const {
    return LimitOffsetHandling::NONE;
  }

 private:
  // Concatenate the chunks of the lazy `lazyResult` (the result of this
  // operation) into a single fully materialized `Result`. This is only a
  // fallback required for correctness (see `getResult`), as the extra copy
  // makes it slower than computing the result fully materialized directly.
  std::shared_ptr<const Result> materializeLazyResult(const Result& lazyResult);

  // This function is called each time `applyLimitOffset` is called. It can be
  // overridden by subclasses to e.g. implement the LIMIT in a more efficient
  // way. An implementation that pushes the `LIMIT`/`OFFSET` into a child should
  // do so via `applyLimitOffsetToChild`, passing on
  // `childrenAreExclusivelyOwned` (see `applyLimitOffset`), and has to repair
  // the child afterwards, see the caution note on `applyLimitOffset`.
  virtual void onLimitOffsetChanged(const LimitOffsetClause&, bool) {
    // By default, do nothing. The `LIMIT`/`OFFSET` will be applied externally
    // after the computation of the result. Make sure to also override
    // `handlesLimitOffset()` if this function is overridden, otherwise the
    // `LIMIT`/`OFFSET` might not be applied correctly.
  }

 protected:
  // Push `limitOffset` into `child`, for the overrides of
  // `onLimitOffsetChanged`. The child is cloned first unless it is exclusively
  // owned, and the pushdown then continues in place.
  //
  // NOTE: A child may be shared with other trees (e.g. other candidate plans of
  // the query planner), hence the clone. The clone is a deep copy, so from
  // there on the whole subtree is exclusively owned and needs no further
  // clones. Cloning at every level made the pushdown quadratic in the depth of
  // the tree, see #3474.
  static void applyLimitOffsetToChild(
      std::shared_ptr<QueryExecutionTree>& child,
      const LimitOffsetClause& limitOffset, bool childIsExclusivelyOwned);

 private:
  // This function is called when the operation's result is requested to be
  // cached and pinned to a name.
  void storeToNamedResultCache(const Result& result);

 public:
  // Set the value of the `LIMIT`/`OFFSET` clause that will be applied to the
  // result of this operation. If a `LIMIT`/`OFFSET` was previously set, this
  // `LIMIT`/`OFFSET` will not be replaced, but the new `LIMIT`/`OFFSET` will be
  // applied additionally after the previous `LIMIT`s/`OFFSET`s. This might
  // happen e.g. for nested subqueries.
  //
  // CAUTION: This mutates the operation and, via `onLimitOffsetChanged`,
  // possibly its whole subtree. It is typically called on a plan that is
  // already complete, so callers have to be aware of two side effects:
  //
  // 1. `getSizeEstimate()` becomes smaller. Operations that pick their
  //    algorithm based on the size estimates of their children may thus pick a
  //    different one than they would have during query planning, and with it a
  //    different sort order (see
  //    `OptionalJoin::isIndexNestedLoopJoinSuitable`). Every operation that
  //    relies on a property of a subtree it applied a limit to therefore has to
  //    restore that property afterwards. For a required sort order that means
  //    calling `QueryExecutionTree::createSortedTree` again; it is a no-op if
  //    the order still matches. As the change may originate arbitrarily deep in
  //    the subtree, the sort order has to be re-read rather than reasoned
  //    about. See `OptionalJoin` and `Union` for examples.
  // 2. `isDistinctBy()` starts to report `true` for a limit of at most one row,
  //    which `QueryExecutionTree::createDistinctTree` bases its decisions on.
  //
  // Repairing is only possible while the plan is still being assembled. Calling
  // this during result computation is therefore safe only for operations that
  // neither require nor report a sort order (see `CartesianProductJoin`).
  //
  // If `childrenAreExclusivelyOwned` is true, the children of this operation
  // are not shared with any other tree (because this operation is part of a
  // fresh clone), so the pushdown may modify them in place, see
  // `applyLimitOffsetToChild`.
  void applyLimitOffset(const LimitOffsetClause& limitOffsetClause,
                        bool childrenAreExclusivelyOwned);

  // Create and return the runtime information wrt the size and cost estimates
  // without actually executing the query. If `skipExistingChildren` is true,
  // the subtrees that are already set up for `root` are skipped. This is for a
  // rebuilt tree that shares most of its subtrees with the tree it replaces
  // (see `getLazyResultWithRuntimeJoinFilter`): only the new operations are set
  // up, so repeated rebuilds don't take time quadratic in the size of the tree.
  virtual void createRuntimeInfoFromEstimates(
      std::shared_ptr<const RuntimeInformation> root,
      bool skipExistingChildren = false) final;

  QueryExecutionContext* getExecutionContext() const {
    return _executionContext;
  }

  const ad_utility::AllocatorWithLimit<Id>& allocator() const {
    return getExecutionContext()->getAllocator();
  }

  // The executor on which this `Operation` runs its parallel work, see
  // `QueryExecutionContext::executor`.
  const qlever::Executor& executor() const {
    return getExecutionContext()->executor();
  }

  // How the in-memory sorts of this `Operation` run in parallel and are
  // cancelled, see `QueryExecutionContext::sortConfig`.
  const SortConfig& sortConfig() const {
    return getExecutionContext()->sortConfig();
  }

  // define a `makeShared` member function that has the same interface as
  // `std::make_shared`, but allocates via the `allocator()` (see
  // `util/AllocateShared.h`).
  DEFINE_MAKE_SHARED_MEMBER(allocator())

  // If the result of this `Operation` is sorted (either because this
  // `Operation` enforces this sorting, or because it preserves the sorting of
  // its children), return the variable that is the primary sort key. Else
  // return nullopt.
  virtual std::optional<Variable> getPrimarySortKeyVariable() const final;

  // Direct access to the `computeResult()` method. This should be only used for
  // testing, otherwise the `getResult()` function should be used which also
  // sets the runtime info and uses the cache.
  virtual Result computeResultOnlyForTesting(
      bool requestLaziness = false) final {
    return computeResult(requestLaziness);
  }

  const auto& getLimitOffset() const { return limitOffset_; }

  // Directly set the `limitOffset_` without merging and without calling
  // `onLimitOffsetChanged`. The only intended use case is to restore a
  // previously set limit/offset that was removed by a cloning/rewriting
  // operation (e.g. column stripping). In almost all other cases, use
  // `applyLimitOffset` instead.
  void setLimitOffsetDirectlyWithoutTriggeringHooks(
      const LimitOffsetClause& limitOffsetClause) {
    limitOffset_ = limitOffsetClause;
  }

 private:
  // Actual implementation of `clone()` without extra checks.
  virtual std::unique_ptr<Operation> cloneImpl() const = 0;

 public:
  // Create a deep copy of this operation.
  std::unique_ptr<Operation> clone() const;

  // Recursively collect all `ExternalValues` operations in this
  // operation tree. This allows the following pattern:
  // 1. Parse and plan a query that contains an `ExternalValues`
  //    clause.
  // 2. Modify the contents of the `ExternalValues` after obtaining
  //    them from the planned `QueryExecutionTree` via this function.
  // 3. Execute the query.
  // 4. Repeat steps 2 and 3 with different values. This does not require
  //    running the parser and query planner again (which is the point of the
  //    whole `ExternalValues` feature). For a complete E2E example,
  //    see QleverTest.cpp.
  virtual void getExternalValues(std::vector<ExternalValues*>& externalValues);

  // Return true iff the result of this operation is sorted by `sortColumns`
  // (that is, iff `sortColumns` is a prefix of `resultSortedOn()`).
  virtual bool isSortedBy(ql::span<const ColumnIndex> sortColumns) const final;

  // Try to create a version of this operation that is sorted on the given
  // `sortColumns`. The default implementation returns `std::nullopt`, assuming
  // most operations can't efficiently produce a sorted result. Subclasses may
  // override this function if they are able to provide more efficient
  // implementations.
  virtual std::optional<std::shared_ptr<QueryExecutionTree>> makeSortedTree(
      ql::span<const ColumnIndex> sortColumns) const;

  // Return true iff the result of this operation is guaranteed to contain no
  // two rows that agree on all columns in `distinctIndices`. In other words,
  // applying a `DISTINCT` on `distinctIndices` to this operation would be a
  // no-op. Any result with at most one row is trivially distinct wrt any
  // columns; beyond that, the per-class `isDistinctByImpl` decides.
  virtual bool isDistinctBy(
      ql::span<const ColumnIndex> distinctIndices) const final;

  // Per-class component of `isDistinctBy` (see above). The default
  // conservatively returns `false`. Subclasses that can guarantee distinctness
  // (e.g. a full `IndexScan` for `?s ?p ?o`) should override this.
  virtual bool isDistinctByImpl(
      ql::span<const ColumnIndex> distinctIndices) const;

  // Try to create a version of this operation with a `DISTINCT` over the given
  // `distinctIndices` pushed down into the tree, if that makes the operation
  // more efficient. The returned tree must already be distinct wrt
  // `distinctIndices`, so that no external `Distinct` has to be applied on top
  // of it. The default implementation returns `std::nullopt`, meaning that the
  // `DISTINCT` cannot be pushed down and has to be applied externally
  // (typically via a `Distinct` operation). Subclasses may override this to
  // provide more optimal ways to ensure distinct values. This function must
  // only be called on operations that are not already distinct wrt
  // `distinctIndices`.
  virtual std::optional<std::shared_ptr<QueryExecutionTree>> makeDistinctTree(
      ql::span<const ColumnIndex> distinctIndices) const;

  // Try to create a version of this operation that only contains the given
  // `variables`, and therefore strips away all other columns. The default
  // implementation returns `std::nullopt`.
  // TODO<joka921/RobinTF> Would it make the code simpler or be beneficial in
  // any other way, if the default implementation would add a `StripColumns`
  // operation? The the result wouldn't have to be `optional`.
  virtual std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(const std::set<Variable>& variables) const;

  // Try to create a version of this operation with an additional column from a
  // `BIND` pushed down into the tree. The default is to disallow push down. All
  // operations where a `BIND` push down is semantically possible should
  // override this method. Pushing a `BIND` down to a materialized view might
  // produce a cheaper query plan for example. This function is tested in the
  // `BindRewrite` test case in `MaterializedViewsTest`.
  //
  // Precondition: The `BIND`'s target is not a variable of this operation (not
  // even a hidden one), and all variables of the `BIND` expression are visible
  // (not hidden by a subquery). This is checked by
  // `QueryExecutionTree::makeTreeWithBindColumn`, which should be used instead
  // of calling this function directly. It also takes care of hiding the hidden
  // variables of this operation again in the returned tree, so implementations
  // don't have to.
  virtual std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithBindColumn(const parsedQuery::Bind&) const {
    return std::nullopt;
  }

  // Return true iff `variable` is a column of this operation, including
  // columns that are hidden from the outside (e.g. by the `SELECT` clause of a
  // subquery).
  bool containsVariableInternally(const Variable& variable) const {
    return getInternallyVisibleVariableColumns().contains(variable);
  }

  // Create a new operation of the same type and with the same parameters as
  // this one, but with the given `children` (in the order of `getChildren()`).
  // In contrast to `clone()`, the new operation is constructed from scratch, so
  // it is suitable for children with different columns. Operations that use
  // `pushDownBindToAnyChild` or `pushDownBindToChild` have to override this.
  // The default implementation throws.
  virtual std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const;

  // Check if the cancellation flag has been set and throw an exception if
  // that's the case. This will be called at strategic places on code that
  // potentially can take a (too) long time. This function is designed to be
  // as lightweight as possible because of that.
  AD_ALWAYS_INLINE void checkCancellation(
      ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) const {
    cancellationHandle()->throwIfCancelled(
        location, [this]() { return getDescriptor(); });
  }

  // Return a function that calls `checkCancellation` (with the location of the
  // caller of this function), e.g. as the `chunkOperation` of
  // `ad_utility::chunkedForLoop`.
  auto cancellationChecker(
      ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) const {
    return [this, location]() { checkCancellation(location); };
  }

 protected:
  /**
   * @brief Compute and return the columns on which the result will be sorted
   * @return The columns on which the result will be sorted.
   */
  [[nodiscard]] virtual qlm::vector<ColumnIndex> resultSortedOn() const = 0;

  // get access to the generated warnings of this operation.
  const ThreadsafeWarnings& getWarnings() const { return warnings_; }

  // Get the mapping from variables to column indices. This mapping may only be
  // used internally, because the actually visible variables might be different
  // in case of a subquery.
  virtual const VariableToColumnMap& getInternallyVisibleVariableColumns()
      const final;

  // Try to push `bind` into `children.at(childIndex)`, leave the other
  // `children` (which must be the children of this operation, in the order of
  // `getChildren()`) unchanged, and return `cloneWithNewChildren` of the
  // result. The push down is refused if it would change the values the `BIND`
  // expression sees, if any child contains the `BIND`'s target, or if the
  // `BIND` expression is a constant. The other `children` may be `nullptr`
  // (they are then ignored), but the chosen child must not be.
  //
  // NOTE 1: Each variable of the expression must be contained in the chosen
  // child, and if it might be `UNDEF` there, no other child may contain it.
  // Otherwise a join could fill in the other child's value for an `UNDEF`,
  // which the original `BIND` would see, but the pushed-down `BIND` wouldn't.
  //
  // NOTE 2: A child can only contain the target if its variables are not
  // visible outside of this operation (e.g. the right child of `MINUS`). After
  // the push down, the target would then wrongly become a join column.
  //
  // NOTE 3: A constant `BIND` on top of this operation is computed only for the
  // rows of its result. Pushed down, it would be computed for all rows of the
  // child (e.g. for a whole relation as a constant column of an `IndexScan`)
  // and then copied by this operation.
  std::optional<std::shared_ptr<QueryExecutionTree>> pushDownBindToChild(
      const parsedQuery::Bind& bind,
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children,
      size_t childIndex) const;

  // Helper for implementing `copyPathToStreamedScan`: Call
  // `tryCopyPathToStreamedScan` on `children.at(childIndex)` and return
  // `cloneWithNewChildren` of the result. The other `children` must be the
  // unchanged children of this operation, in the order of `getChildren()`.
  std::optional<TreeWithStreamedScan> copyPathToStreamedScanInChild(
      const Variable& variable,
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children,
      size_t childIndex) const;

  // Return the lazy result of `right` for a lazy join with `left` on
  // `joinVariable`, where `right` is a child of this operation that hasn't been
  // computed yet, and `left` is the result of the other child, with the join
  // column `leftJoinColumn`. Before computing `right`, try to restrict a scan
  // that is streamed in `right` to the blocks that can match `left` (see
  // `RuntimeJoinFilter`). Then `right` is replaced by the copy with the
  // restricted scan, and `left` by what the join has to read instead (see
  // `IndexScan::addRuntimeJoinFilterIfPresent`). Set `filterJoinSide` only for
  // an inner join: then the rows of `left` that can't match the scan are
  // dropped as well. This is in the base class, because all the lazy joins
  // (`Join`, `OptionalJoin`, `Minus`, `ExistsJoin`) use it.
  std::shared_ptr<const Result> getLazyResultWithRuntimeJoinFilter(
      std::shared_ptr<const Result>& left, ColumnIndex leftJoinColumn,
      std::shared_ptr<QueryExecutionTree>& right, const Variable& joinVariable,
      bool filterJoinSide);

  // Return true if the result of this operation is in the cache.
  bool isResultInCache() const;

  // Opt-in helper for implementing `makeTreeWithBindColumn`: Push the `bind`
  // into the first of the `children` that accepts it (see
  // `pushDownBindToChild`). This is the correct behavior for various operations
  // like `Join`, which explicitly use this function in their
  // `makeTreeWithBindColumn` override.
  std::optional<std::shared_ptr<QueryExecutionTree>> pushDownBindToAnyChild(
      const parsedQuery::Bind& bind,
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const;

 private:
  //! Compute the result of the query-subtree rooted at this element..
  virtual Result computeResult(bool requestLaziness) = 0;

  // Update the runtime information of this operation according to the given
  // arguments, considering the possibility that the initial runtime information
  // was replaced by calling `RuntimeInformation::addLimitOffsetRow`.
  // `applyToLimit` indicates if the stats should be applied to the runtime
  // information of the limit, or the runtime information of the actual
  // operation. If `handlesLimitOffset() == LimitOffsetHandling::FULL`, then
  // the operation already tracks the limit stats correctly and there's no
  // need to keep track of both. Otherwise `externalLimit_` decides how stat
  // tracking should be handled.
  void updateRuntimeStats(bool applyToLimit, uint64_t numRows, uint64_t numCols,
                          std::chrono::microseconds duration) const;

  // Perform the expensive computation modeled by the subclass of this
  // `Operation`. The value provided by `computationMode` decides if lazy
  // results are preferred. It must not be `ONLY_IF_CACHED`, this will lead to
  // an `ad_utility::Exception`.
  Result runComputation(const ad_utility::Timer& timer,
                        ComputationMode computationMode);

  // Call `runComputation` and transform it into a value that could be inserted
  // into the cache.
  CacheValue runComputationAndPrepareForCache(const ad_utility::Timer& timer,
                                              ComputationMode computationMode,
                                              const QueryCacheKey& cacheKey,
                                              bool pinned, bool isRoot);

  // Create and store the complete runtime information for this operation after
  // it has either been successfully computed or read from the cache.
  virtual void updateRuntimeInformationOnSuccess(
      const QueryResultCache::ResultAndCacheStatus& resultAndCacheStatus,
      Milliseconds duration) final;

  // Similar to the function above, but the components are specified manually.
  // If nullopt is specified for the last argument, then the `_runtimeInfo` is
  // expected to already have the correct children information. This is only
  // allowed when `cacheStatus` is `cachedPinned` or `cachedNotPinned`,
  // otherwise a runtime check will fail.
  virtual void updateRuntimeInformationOnSuccess(
      size_t numRows, ad_utility::CacheStatus cacheStatus,
      Milliseconds duration,
      std::optional<RuntimeInformation> runtimeInfo) final;

 public:
  // This function has to be called when this `Operation` was not executed,
  // because one of its ancestors used a special implementation that did not
  // evaluate the full query execution tree. Calling this function sets the
  // actual operation time to zero and the status to `optimizedOut`. The
  // runtime information of the children is set to the argument `children`.
  // This is useful in case this operation was optimized out, but some of the
  // children were evaluated nevertheless. For an example usage of this feature
  // see `GroupBy.cpp`
  virtual void updateRuntimeInformationWhenOptimizedOut(
      std::vector<std::shared_ptr<RuntimeInformation>> children);

  // Use the already stored runtime info for the children,
  // but set all of them to `optimizedOut`. This can be used, when a complete
  // tree was optimized out. For example when one child of a JOIN operation is
  // empty, the result will be empty, and it is not necessary to evaluate the
  // other child.
  virtual void updateRuntimeInformationWhenOptimizedOut();

  // Return true if the `variable` is never UNDEF and all its values are nodes
  // of the knowledge graph, i.e. occur as a subject or object of a triple. This
  // is e.g. true for the subject and object columns of an `IndexScan`, but not
  // for its predicate or graph column, for `VALUES` clauses, or for expression
  // results. `TransitivePath` uses this to skip the check that the bound values
  // of the empty path are nodes of the knowledge graph.
  //
  // NOTE: The default implementation returns true if the column is always
  // defined and some children contain the `variable`, all of which return true
  // for it. It assumes that newly created variables (e.g. by `BIND`) contain
  // arbitrary values and that the values of all other variables are taken from
  // the children. Operations that modify the values of their children have to
  // override this function, and operations that only pass on the values of
  // some of their children (e.g. the left side of a `MINUS`) should override it
  // to be less conservative.
  virtual bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const;

  // The context of the `LocalVocabEntry`s that belong to this operation.
  const LocalVocabContext& getLocalVocabContext() const {
    return _executionContext->getLocalVocabContext();
  }

 private:
  // Create the runtime information in case the evaluation of this operation has
  // failed.
  void updateRuntimeInformationOnFailure(Milliseconds duration);

  // Compute the variable to column index mapping. Is used internally by
  // `getInternallyVisibleVariableColumns`.
  virtual VariableToColumnMap computeVariableToColumnMap() const = 0;

  FRIEND_TEST(Operation, updateRuntimeStatsWorksCorrectly);
  FRIEND_TEST(Operation, updateRuntimeInformationUpdatesOptimizedOutChildren);
  FRIEND_TEST(Operation, verifyRuntimeInformationIsUpdatedForLazyOperations);
  FRIEND_TEST(Operation, ensureFailedStatusIsSetWhenGeneratorThrowsException);
  FRIEND_TEST(Operation, ensureFailedStatusIsSetWhenGeneratorIsCancelled);
  FRIEND_TEST(Operation, testSubMillisecondsIncrementsAreStillTracked);
  FRIEND_TEST(Operation, ensureSignalUpdateIsOnlyCalledEvery50msAndAtTheEnd);
  FRIEND_TEST(Operation, verifyTimeAfterLastChunkIsAddedToRuntimeInformation);
  FRIEND_TEST(Operation,
              ensureSignalUpdateIsCalledAtTheEndOfPartialConsumption);
  FRIEND_TEST(Operation,
              verifyLimitIsProperlyAppliedAndUpdatesRuntimeInfoCorrectly);
  FRIEND_TEST(Operation, ensureLazyOperationIsCachedIfSmallEnough);
  FRIEND_TEST(Operation, checkLazyOperationIsNotCachedIfTooLarge);
  FRIEND_TEST(Operation, checkLazyOperationIsNotCachedIfUnlikelyToFitInCache);
  FRIEND_TEST(Operation, checkMaxCacheSizeIsComputedCorrectly);
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_OPERATION_H
