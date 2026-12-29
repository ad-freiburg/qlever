// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_INDEXSCAN_H
#define QLEVER_SRC_ENGINE_OPERATION_INDEXSCAN_H

#include <absl/functional/function_ref.h>

#include <optional>
#include <string>
#include <vector>

#include "engine/operation/Operation.h"
#include "index/CompressedRelationReader.h"
#include "index/DeltaTriples.h"
#include "util/ContainersWithAllocator.h"
#include "util/HashMap.h"

class SparqlTriple;
class SparqlTripleSimple;
class RuntimeJoinFilter;

class IndexScan final : public Operation {
 public:
  using Graphs = ScanSpecificationAsTripleComponent::GraphFilter;
  using PermutationPtr = std::shared_ptr<const Permutation>;
  using ConstantColumns = std::vector<std::pair<Id, Variable>>;

  // A prefiltered scan with more ranges of kept blocks has their hash in its
  // cache key (see `appendKeptBlocksToCacheKey`).
  static constexpr size_t maxVerbatimRangesInCacheKey = 16;

 private:
  using ScanSpecAndBlocks = Permutation::ScanSpecAndBlocks;

 private:
  PermutationPtr permutation_;
  LocatedTriplesSharedState locatedTriplesSharedState_;
  TripleComponent subject_;
  TripleComponent predicate_;
  TripleComponent object_;
  Graphs graphsToFilter_;
  ScanSpecAndBlocks scanSpecAndBlocks_;
  bool scanSpecAndBlocksIsPrefiltered_;
  size_t numVariables_;
  size_t sizeEstimate_;
  bool sizeEstimateIsExact_;
  std::vector<float> multiplicity_;

  // If set, the next lazy computation of this scan only reads the blocks that
  // match the input of this filter (see `addRuntimeJoinFilterIfPresent`).
  std::shared_ptr<RuntimeJoinFilter> runtimeJoinFilter_;
  // See `restrictToBlocksOfOtherScan`.
  std::shared_ptr<const IndexScan> otherScanOfJoin_;

  // Additional columns (e.g. patterns) that are being retrieved in addition to
  // the "ordinary" subjects, predicates, or objects, as well as the variables
  // that they are bound to.
  std::vector<ColumnIndex> additionalColumns_;
  std::vector<Variable> additionalVariables_;

  // Fixed components of the scan triple that are also part of the result, each
  // as a column with the `Id` of the component in every row, bound to a
  // variable (see `makeTreeWithBindColumn`).
  //
  // NOTE: These columns come after the additional columns. A column that is not
  // needed is removed instead of stripped (see `makeTreeWithStrippedColumns`).
  // The `Id` is never undefined, a `LocalVocabIndex`, or a `BlankNodeIndex`
  // (the latter two might have to be kept alive by a `LocalVocab`, which the
  // result doesn't have).
  ConstantColumns constantColumns_;

  // If set, then only the specified variables will be part of the result.
  // Can be used to strip some columns that are not needed by the remainder
  // of the query.
  using VarsToKeep = std::optional<ad_utility::HashSet<Variable>>;
  VarsToKeep varsToKeep_;

 public:
  IndexScan(QueryExecutionContext* qec, PermutationPtr permutation,
            LocatedTriplesSharedState locatedTriplesSharedState,
            const SparqlTripleSimple& triple,
            Graphs graphsToFilter = Graphs::All(),
            std::optional<ScanSpecAndBlocks> scanSpecAndBlocks = std::nullopt,
            VarsToKeep varsToKeep = std::nullopt);

  // For backward compatibility: construct an `IndexScan` from a
  // `Permutation::Enum`. The actual `Permutation` and `LocatedTriplesSnapshot`
  // are then retrieved from the `QueryExecutionContext` automatically.
  IndexScan(QueryExecutionContext* qec, Permutation::Enum permutationType,
            const SparqlTripleSimple& triple,
            Graphs graphsToFilter = Graphs::All(),
            std::optional<ScanSpecAndBlocks> scanSpecAndBlocks = std::nullopt);

  // Constructor that takes all members explicitly. In particular, the last two
  // arguments avoid that we have to recompute the size estimate (which can be
  // expensive for many blocks) when we already know it.
  IndexScan(QueryExecutionContext* qec, PermutationPtr permutation,
            LocatedTriplesSharedState locatedTriplesSharedState,
            const TripleComponent& s, const TripleComponent& p,
            const TripleComponent& o,
            std::vector<ColumnIndex> additionalColumns,
            std::vector<Variable> additionalVariables,
            ConstantColumns constantColumns, Graphs graphsToFilter,
            ScanSpecAndBlocks scanSpecAndBlocks,
            bool scanSpecAndBlocksIsPrefiltered, VarsToKeep varsToKeep,
            bool sizeEstimateIsExact, size_t sizeEstimate);

  ~IndexScan() override = default;

  // Const getters for testing.
  const TripleComponent& predicate() const { return predicate_; }
  const TripleComponent& subject() const { return subject_; }
  const TripleComponent& object() const { return object_; }
  const auto& graphsToFilter() const { return graphsToFilter_; }
  const std::vector<Variable>& additionalVariables() const {
    return additionalVariables_;
  }

  const std::vector<ColumnIndex>& additionalColumns() const {
    return additionalColumns_;
  }
  const ConstantColumns& constantColumns() const { return constantColumns_; }

  // The variables of the additional columns followed by those of the constant
  // columns, in the order of the (unstripped) result columns after the triple
  // variables.
  auto additionalAndConstantVariables() const {
    return ::ranges::views::concat(additionalVariables_,
                                   constantColumns_ | ql::views::values);
  }
  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  // The metadata of the blocks of this scan, as passed to the block selector
  // of `makeCopyWithSelectedBlocks` below. For each block: the first and the
  // last value of the first sorted variable in the block, the number of rows
  // of the block that are guaranteed to be in the result of the scan (see
  // `CompressedRelationReader::getNumRowsLowerBound`), and whether the block
  // is completely inside the scanned relation. A block at the border of the
  // relation also holds triples of other relations, so its `first_` or `last_`
  // may belong to another relation and its rows only partially to this scan.
  // `firstIdOfScan_` and `lastIdOfScan_` are the values of the sorted variable
  // in the first and the last row of the scan result.
  struct BlockOfSortedVariable {
    Id first_;
    Id last_;
    size_t numRowsLowerBound_;
    bool completelyInsideScan_;
  };
  struct BlocksOfSortedVariable {
    Id firstIdOfScan_;
    Id lastIdOfScan_;
    std::vector<BlockOfSortedVariable> blocks_;
  };
  // Given the metadata of all blocks of this scan in scan order, return the
  // indices of the blocks to keep (sorted, unique), or `std::nullopt` to keep
  // all blocks. Not stored beyond the call.
  using BlockSelector = absl::FunctionRef<std::optional<std::vector<size_t>>(
      const BlocksOfSortedVariable&)>;

  // Return a copy of this scan that only reads the blocks chosen by
  // `selectBlocks`, or `std::nullopt` if no restriction was made. No
  // restriction is possible if the scan has no variable, or has a
  // `LIMIT`/`OFFSET` of its own (which is applied while scanning and does not
  // combine with a block restriction), or if the scan result is empty. The
  // caller is responsible for the correctness of the selection, i.e. that the
  // rows it needs are contained in the kept blocks.
  std::optional<std::shared_ptr<QueryExecutionTree>> makeCopyWithSelectedBlocks(
      BlockSelector selectBlocks) const;

  // Return a new `QueryExecutionTree` with prefiltered `scanSpecAndBlocks`. If
  // none of the prefilters in `prefilterVariablePairs` applies, return
  // `std::nullopt`.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  getUpdatedQueryExecutionTreeWithPrefilterApplied(
      const std::vector<PrefilterVariablePair>& prefilterVariablePairs)
      const override;

  size_t numVariables() const { return numVariables_; }

  // Return the exact result size of the index scan. This is always known as it
  // can be read from the Metadata.
  size_t getExactSize() const;

  // Return two generators that lazily yield the results of `s1` and `s2` in
  // blocks, but only the blocks that can theoretically contain matching rows
  // when performing a join on the first column of the result of `s1` with the
  // first column of the result of `s2`.
  static std::array<CompressedRelationReader::IdTableGeneratorInputRange, 2>
  lazyScanForJoinOfTwoScans(const IndexScan& s1, const IndexScan& s2);

  // Return a generator that lazily yields the result in blocks, but only
  // the blocks that can theoretically contain matching rows when performing a
  // join between the first column of the result with the `joinColumn`.
  // Requires that the `joinColumn` is sorted, else the behavior is undefined.
  CompressedRelationReader::IdTableGeneratorInputRange
  lazyScanForJoinOfColumnWithScan(ConstIdColumnRef joinColumn) const;

  // Like the above, but only for the given `metaBlocks` of this scan, which
  // has `numBlocksAll` blocks in total.
  CompressedRelationReader::IdTableGeneratorInputRange
  lazyScanForJoinOfColumnWithBlocks(
      ConstIdColumnRef joinColumn,
      const Permutation::MetadataAndBlocks& metaBlocks,
      size_t numBlocksAll) const;

  // Return two generators, the first of which yields exactly the elements of
  // `input` and the second of which yields the matching blocks, skipping the
  // blocks consisting only of rows that don't match the tables yielded by
  // `input` to speed up join algorithms when no undef values are present. When
  // there are undef values or this scan has a LIMIT or OFFSET, the second
  // generator represents the full index scan.
  std::pair<Result::LazyResult, Result::LazyResult> prefilterTables(
      Result::LazyResult input, ColumnIndex joinColumn,
      bool filterJoinSide = true);

  // Return the root operation of `tree` if it is an `IndexScan` that supports
  // the prefiltered joins above, else `nullptr`. Scans without variables are
  // not supported; they read at most one block, as a triple is never split
  // across blocks, so prefiltering wouldn't help.
  static std::shared_ptr<IndexScan> getIfSupportsPrefilteredJoin(
      const QueryExecutionTree& tree);

  // Restrict the next lazy computation of this scan to the blocks that can
  // match `input` in column `joinColumn` (see `RuntimeJoinFilter`). Return what
  // the join has to read instead of `input`, or `nullptr` if this scan has no
  // blocks (then nothing changes). Only for a scan from
  // `Operation::tryCopyPathToStreamedScan` that has not been computed
  // yet. For `filterJoinSide`, see `RuntimeJoinFilter`.
  std::shared_ptr<const Result> addRuntimeJoinFilterIfPresent(
      std::shared_ptr<const Result> input, ColumnIndex joinColumn,
      bool filterJoinSide);

  // Disable the filter of `addRuntimeJoinFilterIfPresent` if this scan hasn't
  // been computed yet (see `RuntimeJoinFilter::disable`). For a scan that will
  // never be computed, e.g. because the result of its parent is read from the
  // cache.
  void disableRuntimeJoinFilterIfPresent();

  // For a scan that is joined with another scan `other`, and that also gets
  // the filter of a join further up via `addRuntimeJoinFilterIfPresent`.
  // Without that filter, the join of the two scans reads only those blocks of
  // each scan that overlap with the blocks of the other scan (see
  // `JoinImpl::computeResultForTwoIndexScans`). With this function, the scan
  // keeps that restriction: it reads only the blocks that the filter allows
  // and that overlap with the blocks of `other` (see
  // `JoinImpl::copyPathToStreamedScan`). Only call this on a copy of a scan
  // made by `Operation::tryCopyPathToStreamedScan`, never on a scan of the
  // query plan itself.
  void restrictToBlocksOfOtherScan(std::shared_ptr<const IndexScan> other) {
    otherScanOfJoin_ = std::move(other);
  }

  // Only for testing: see `getMetadataForScan`.
  std::optional<Permutation::MetadataAndBlocks>
  getMetadataForScanOnlyForTesting() const {
    return getMetadataForScan();
  }

 private:
  // Return a copy of this scan if `variable` is the variable the scan is
  // sorted on (see `Operation::copyPathToStreamedScan`).
  std::optional<TreeWithStreamedScan> copyPathToStreamedScan(
      const Variable& variable) const override;

  // Create a `RuntimeJoinFilter` whose warnings are added to this scan.
  // `Input` is a `Result::LazyResult` or a `std::shared_ptr<const Result>`.
  template <typename Input>
  std::shared_ptr<RuntimeJoinFilter> makeRuntimeJoinFilter(
      Input input, ColumnIndex joinColumn,
      Permutation::MetadataAndBlocks metaBlocks, bool filterJoinSide);

  // Which parts of the runtime info a lazy scan keeps up to date. A scan that
  // is consumed via `Operation::getResult` only updates its block statistics
  // (`DetailsOnly`), because `getResult` already tracks the number of rows, the
  // time, and the status.
  enum class LazyScanRuntimeInfo { Full, DetailsOnly };

  // Helper function that creates a lazy range yielding prefiltered rows of
  // this index scan according to the block metadata, that match the tables
  // yielded by the join side of `filter`.
  Result::LazyResult createPrefilteredIndexScanSide(
      std::shared_ptr<RuntimeJoinFilter> filter,
      LazyScanRuntimeInfo runtimeInfoMode = LazyScanRuntimeInfo::Full);

  // Like `chunkedIndexScan`, but keep the runtime info up to date while the
  // result is consumed. `numBlocksAll` is the total number of blocks of the
  // scan.
  Result::LazyResult chunkedIndexScanWithRuntimeInfo(
      size_t numBlocksAll,
      LazyScanRuntimeInfo runtimeInfoMode = LazyScanRuntimeInfo::Full);

  // Turn `lazyScan` into a `LazyResult` that keeps the runtime info up to date
  // while it is consumed.
  Result::LazyResult lazyScanWithRuntimeInfo(
      CompressedRelationReader::IdTableGeneratorInputRange lazyScan,
      LazyScanRuntimeInfo runtimeInfoMode);

  // TODO<joka921> Make the `getSizeEstimateBeforeLimit()` function `const` for
  // ALL the `Operations`.
  uint64_t getSizeEstimateBeforeLimit() override { return sizeEstimate_; }

 public:
  size_t getCostEstimate() override;

  void determineMultiplicities();

  float getMultiplicity(size_t col) override {
    if (multiplicity_.empty()) {
      determineMultiplicities();
    }
    AD_CORRECTNESS_CHECK(col < multiplicity_.size());
    return multiplicity_[col];
  }

  // Return the internal flag for testing purposes.
  bool sizeEstimateIsExactForTesting() const { return sizeEstimateIsExact_; }

  // True iff this scan was created with the blocks that a prefilter kept.
  bool isPrefilteredForTesting() const {
    return scanSpecAndBlocksIsPrefiltered_;
  }

  bool knownEmptyResult() override {
    return sizeEstimateIsExact_ && sizeEstimate_ == 0;
  }

  bool isIndexScanWithNumVariables(size_t target) const override {
    return numVariables() == target;
  }

  // The result of an index scan contains every matching triple (or quad, if a
  // graph column is present) exactly once, so it is already distinct as soon as
  // `distinctIndices` covers the identifying columns (the variable columns and
  // the graph column). This also works when columns were stripped, as long as
  // no identifying column was stripped away. Scans of materialized views are
  // never known to be distinct, because they are not deduplicated. See the
  // implementation for details.
  bool isDistinctByImpl(
      ql::span<const ColumnIndex> distinctIndices) const override;

  // Full index scans will never be able to fit in the cache on datasets the
  // size of wikidata, so we don't even need to try and waste performance.
  bool unlikelyToFitInCache(
      ad_utility::MemorySize maxCacheableSize) const override {
    return ad_utility::MemorySize::bytes(sizeEstimate_ * getResultWidth() *
                                         BYTES_PER_ID_COLUMN_ENTRY) >
           maxCacheableSize;
  }

  // An index scan applies LIMIT and OFFSET directly while scanning.
  [[nodiscard]] LimitOffsetHandling handlesLimitOffset() const override {
    return LimitOffsetHandling::FULL;
  }

  // Instead of using the `LocatedTriplesSnapshot` of the `Operation` base
  // class, which accesses the one stored in the `QueryExecutionContext`, use
  // the `LocatedTriplesSnapshot` held in this object. This might be a different
  // one if a custom permutation is used.
  const LocatedTriplesState& locatedTriplesState() const override;

  // Return the stored triple in the order that corresponds to the
  // `permutation_`. For example if `permutation_ == PSO` then the result is
  // {&predicate_, &subject_, &object_}
  std::array<const TripleComponent* const, 3> getPermutedTriple() const;
  ScanSpecification getScanSpecification() const;
  ScanSpecificationAsTripleComponent getScanSpecificationTc() const;

  // Set the runtime info of the `scanTree` when it was lazily executed during a
  // join.
  void updateRuntimeInfoForLazyScan(
      const CompressedRelationReader::LazyScanMetadata& metadata,
      RuntimeInformation::SendPriority sendPriority,
      LazyScanRuntimeInfo runtimeInfoMode = LazyScanRuntimeInfo::Full);

  bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const override;

  // Retrieve the `Permutation` entity for this `IndexScan`.
  const Permutation& permutation() const;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  Result computeResult(bool requestLaziness) override;

  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return qlm::vector<QueryExecutionTree*>{allocator()};
  }

  // Compute the size estimate of the index scan, taking delta triples (from
  // the `queryExecutionContext_`) into account. The `bool` is true iff the
  // estimate is exact. If not, the estimate is the mean of the lower and upper
  // bound.
  //
  // NOTE: For full index scans (think `?s ?p ?o`), we simply take the total
  // number of triples from the permutation's metadata as an estimate,
  // because summing up all the block sizes and numbers of located triples per
  // block is expensive for large datasets (with millions of blocks). The
  // estimate is an approximation, but a reasonably good one when the number of
  // delta triples is small compared to the total number of triples and there
  // is not a lot of redundant triples in different graphs in the data set.
  std::pair<bool, size_t> computeSizeEstimate() const;

  // For a prefiltered scan with a fixed first column that keeps most of the
  // blocks of its relation (e.g. after a `!=` prefilter), the number of rows of
  // the relation (from its `metadata`) minus the rows of the dropped blocks.
  // This is cheap when few blocks were dropped, whereas summing the rows of the
  // kept blocks walks almost the whole relation. Like `computeSizeEstimate`,
  // the `bool` is true iff the estimate is exact, which is the case iff the
  // relation has no updates. `std::nullopt` if the relation lost at least as
  // many blocks as it kept; the caller then sums the kept blocks.
  std::optional<std::pair<bool, size_t>> sizeEstimateFromDroppedBlocks(
      const CompressedRelationMetadata& metadata) const;

  qlm::string getCacheKeyImpl() const override;

  // Append the blocks kept by a prefilter to the cache key `os`, so that a
  // prefiltered scan, and every operation above it, has a key of its own.
  // Nothing is appended if all blocks of the unfiltered scan are kept. Up to
  // `maxVerbatimRangesInCacheKey` ranges of block indices are written as they
  // are, more as their number and the SHA-256 of their bounds, which keeps the
  // key short for scans of millions of blocks.
  void appendKeptBlocksToCacheKey(qlm::ostringstream& os) const;

  VariableToColumnMap computeVariableToColumnMap() const override;

  // Return a new `QueryExecutionTree` with prefiltered `scanSpecAndBlocks`. If
  // no prefiltering is applied, return `std::nullopt`.
  std::shared_ptr<QueryExecutionTree> makeCopyWithPrefilteredScanSpecAndBlocks(
      ScanSpecAndBlocks scanSpecAndBlocks) const;

  // Return the (lazy) `IdTable` for this `IndexScan` in chunks.
  Result::LazyResult chunkedIndexScan() const;
  // Get the `IdTable` for this `IndexScan` in one piece.
  IdTable materializedIndexScan() const;

  // Returns the first sorted 'Variable' with corresponding `ColumnIndex`. If
  // `numVariables_` is 0, `std::nullopt` is returned. The returned
  // `ColumnIndex` corresponds to the `CompressedBlockMetadata` blocks, NOT to a
  // column of the resulting `IdTable`.
  std::optional<std::pair<Variable, ColumnIndex>>
  getSortedVariableAndMetadataColumnIndexForPrefiltering() const;

  // Return the result of
  // `getSortedVariableAndMetadataColumnIndexForPrefiltering` if the blocks of
  // this scan can be restricted (by prefiltering or by
  // `makeCopyWithSelectedBlocks`), else `std::nullopt`. They cannot be
  // restricted if the scan has a `LIMIT`/`OFFSET` of its own (which is applied
  // while scanning all blocks, see `getLazyScan`), if there are no blocks, or
  // if the scan has no variable to restrict by.
  std::optional<std::pair<Variable, ColumnIndex>>
  getSortedVariableAndMetadataColumnIndexIfBlocksCanBeRestricted() const;

  // Access the `ScanSpecAndBlocks` associated with this `IndexScan` via the
  // `Permutation` class.
  ScanSpecAndBlocks getScanSpecAndBlocks() const;

  // Helper functions for the public `getLazyScanFor...` methods and
  // `chunkedIndexScan` (see above).
  CompressedRelationReader::IdTableGeneratorInputRange getLazyScan(
      std::optional<std::vector<CompressedBlockMetadata>> blocks =
          std::nullopt) const;
  std::optional<Permutation::MetadataAndBlocks> getMetadataForScan() const;

  // Return the columns of the "full" result (without any columns stripped) that
  // hold the variables of the scan triple and the graph, in this order. These
  // are exactly the columns by which the full result is sorted. The combination
  // of the values in these columns is unique for each row of the full result.
  qlm::vector<ColumnIndex> variableAndGraphColumns() const;

  // If the `varsToKeep_` member is set, meaning that this `IndexScan` only
  // returns a subset of this actual columns, return the subset of columns that
  // has to be applied to the "full" result (without any columns stripped) to
  // get the final result. Throws if `varsToKee_` is `nullopt`.
  std::vector<ColumnIndex> getSubsetForStrippedColumns() const;

  // Helpers for `determineMultiplicities`: Return the multiplicities of the
  // full result (without any columns stripped) for a scan of a regular index
  // permutation or of a materialized view, respectively.
  std::vector<float> computeMultiplicitiesForIndex() const;
  std::vector<float> computeMultiplicitiesForView(
      const MaterializedView& view) const;

  // Implementation of `makeTreeWithBindColumn` for a `bind` of a constant that
  // equals a fixed component of the scan triple: Return a copy of this scan
  // with an additional constant column for the target of the `bind`. If the
  // `bind` is not of this form, return `std::nullopt`.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithConstantBindColumn(const parsedQuery::Bind& bind) const;

  // Return the subset of the columns read from the permutation (the variables
  // of the permuted triple followed by the additional columns) that are not
  // stripped, or `std::nullopt` if `varsToKeep_` is `nullopt`. This subset is
  // passed to the `CompressedRelationReader`, so that the stripped columns are
  // not read at all for the blocks that need no postprocessing (see there).
  std::optional<std::vector<ColumnIndex>> getSubsetOfPermutationColumns() const;

  // Return a lambda that takes an `idTable` as read from the permutation (with
  // `getSubsetOfPermutationColumns()` already applied) and appends the
  // `constantColumns_` (which are never stripped, see there) in place.
  auto makeAppendConstantColumns() const {
    auto ids = ::ranges::to<std::vector>(constantColumns_ | ql::views::keys);
    return [ids = std::move(ids)](IdTable& table) {
      for (Id id : ids) {
        table.addEmptyColumn();
        ql::ranges::fill(table.getColumn(table.numColumns() - 1), id);
      }
    };
  }

 public:
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& variables) const override;

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;

  // Returns a `VariableToColumnMap` that maps all variables read by this
  // `IndexScan` (also those hidden by a subquery) not to result column indices
  // but to column indices in the underlying `Permutation`. This differs from
  // the regular `VariableToColumnMap` if some columns are not read. Used for
  // `makeTreeWithBindColumn`.
  //
  // Example: We select the first three columns and an additional column at
  // index 5. Then the regular column index for the additional column is 3 but
  // the permutation column index is 5.
  VariableToColumnMap computePermutationColumnIndices() const;

  // Call `f(variable, column)` for each variable read by this `IndexScan`
  // (also those stripped from the result or hidden by a subquery), first for
  // the variables of the permuted triple, then for the additional variables.
  // `column` is the index of the column of the `Permutation` that the variable
  // is read from (its position in the permuted triple, or its entry in
  // `additionalColumns_`), which for a materialized view is the index of the
  // view column.
  void forEachVariableAndPermutationColumn(
      absl::FunctionRef<void(const Variable&, ColumnIndex)> f) const;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_INDEXSCAN_H
