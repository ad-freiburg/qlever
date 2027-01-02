// Copyright 2019, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Florian Kramer (florian.kramer@neptun.uni-freiburg.de)
//         Johannes Herrmann (johannes.r.herrmann(at)gmail.com)

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

#ifndef QLEVER_SRC_ENGINE_OPERATION_TRANSITIVEPATHBASE_H
#define QLEVER_SRC_ENGINE_OPERATION_TRANSITIVEPATHBASE_H

#include <absl/hash/hash.h>

#include <memory>

#include "backports/functional.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "index/TripleComponentConversions.h"
#include "util/ContainersWithAllocator.h"

using TreeAndCol = std::pair<std::shared_ptr<QueryExecutionTree>, size_t>;
struct TransitivePathSide {
  // treeAndCol contains the QueryExecutionTree of this side and the column
  // where the Ids of this side are located. This member only has a value if
  // this side was bound.
  std::optional<TreeAndCol> treeAndCol_;
  // Column of the sub table where the Ids of this side are located
  size_t subCol_;
  TripleComponent value_;
  // The column in the output table where this side Ids are written to.
  // This member is set by the TransitivePath class
  size_t outputCol_ = 0;

  bool isVariable() const { return value_.isVariable(); }

  bool isBoundVariable() const { return treeAndCol_.has_value(); }

  bool isUnboundVariable() const { return isVariable() && !isBoundVariable(); }

  qlm::string getCacheKey(const qlm::Allocator<char>& allocator) const {
    qlm::ostringstream os{allocator};
    // Write a fixed value with `toCacheKey`, so that different values always
    // give different cache keys.
    if (!isVariable()) {
      os << "Value " << toCacheKey(value_);
    }

    os << ", subColumn: " << subCol_ << "to " << outputCol_;

    if (treeAndCol_.has_value()) {
      const auto& [tree, col] = treeAndCol_.value();
      os << ", Subtree:\n";
      os << tree->getCacheKey() << "with join column " << col << "\n";
    }
    return std::move(os).str();
  }

  std::optional<ColumnIndex> getJoinColumnIfPresent() const {
    return isBoundVariable() ? treeAndCol_->second
                             : std::optional<ColumnIndex>();
  }

  bool isSortedOnInputCol() const {
    if (!treeAndCol_.has_value()) {
      return false;
    }

    auto [tree, col] = treeAndCol_.value();
    const qlm::vector<ColumnIndex>& sortedOn =
        tree->getRootOperation()->getResultSortedOn();

    // If the column contains undef values, we can't guarantee the output order.
    return !sortedOn.empty() && sortedOn[0] == col &&
           tree->getVariableAndInfoByColumnIndex(col)
                   .second.mightContainUndef_ ==
               ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined;
  }

  TransitivePathSide clone() const {
    TransitivePathSide copy = *this;
    if (copy.treeAndCol_.has_value()) {
      copy.treeAndCol_.value().first = treeAndCol_.value().first->clone();
    }
    return copy;
  }

  // Overload of `clone()`, but instead of creating a new tree, use a given
  // one to slot in. Requires side to be bound.
  TransitivePathSide clone(
      std::shared_ptr<QueryExecutionTree> foreignTree) const {
    AD_CORRECTNESS_CHECK(isBoundVariable());
    TransitivePathSide copy = *this;
    copy.treeAndCol_->first = std::move(foreignTree);
    return copy;
  }

  // Return the variable of the column of `treeAndCol_` that the side is joined
  // on. Requires that the side is bound.
  Variable joinVariable() const {
    AD_CORRECTNESS_CHECK(treeAndCol_.has_value());
    const auto& [tree, col] = treeAndCol_.value();
    return tree->getVariableAndInfoByColumnIndex(col).first;
  }

  // Return the variable of `subCol_` in the given `subtree`.
  Variable subtreeVariable(const QueryExecutionTree& subtree) const {
    return subtree.getVariableAndInfoByColumnIndex(subCol_).first;
  }
};

// We deliberately use the `std::` variants of a hash set because `absl`s types
// are not exception safe.
using Set = std::unordered_set<Id, absl::Hash<Id>, std::equal_to<Id>,
                               ad_utility::AllocatorWithLimit<Id>>;
using SetWithGraph =
    std::unordered_set<std::pair<Id, Id>, absl::Hash<std::pair<Id, Id>>,
                       std::equal_to<std::pair<Id, Id>>,
                       ad_utility::AllocatorWithLimit<std::pair<Id, Id>>>;

// Alias for common type
using PayloadTable = std::optional<IdTableView<0>>;

// Helper struct, that allows a generator to yield a a node and all its
// connected nodes (the `targets`), along with a local vocabulary and the row
// index of the node in the input table. The `IdTable` pointer might be null if
// the `Id` is not associated with a table. In this case the `row` value does
// not represent anything meaningful and should not be used.
struct NodeWithTargets {
  Id node_;
  // Graph id, undefined if no graph is set.
  Id graph_;
  // Set of target ids.
  Set targets_;
  LocalVocab localVocab_;
  PayloadTable idTable_;
  // Corresponding row in `idTable_`.
  size_t row_;

  // Explicit to prevent issues with co_yield and lifetime.
  // See https://gcc.gnu.org/bugzilla/show_bug.cgi?id=103909 for more info.
  NodeWithTargets(Id node, Id graph, Set targets, LocalVocab localVocab,
                  PayloadTable idTable, size_t row)
      : node_{node},
        graph_{graph},
        targets_{std::move(targets)},
        localVocab_{std::move(localVocab)},
        idTable_{std::move(idTable)},
        row_{row} {}
};

using NodeGenerator = cppcoro::generator<NodeWithTargets>;

/**
 * @class TransitivePathBase
 * @brief A common base class for different implementations of the Transitive
 * Path operation. To create an actual object use the static factory function
 * `makeStaticPath`.
 *
 */
class TransitivePathBase : public Operation {
 protected:
  using Graphs = ScanSpecificationAsTripleComponent::GraphFilter;

  std::shared_ptr<QueryExecutionTree> subtree_;
  TransitivePathSide lhs_;
  TransitivePathSide rhs_;
  size_t resultWidth_ = 2;
  size_t minDist_;
  size_t maxDist_;
  VariableToColumnMap variableColumns_{allocator()};
  // Indicate that the variable is only bound because the path is empty, not
  // because `bindSides` was called. This means that it is bound to a
  // full scan of all subjects and objects in the knowledge graph, but can be
  // re-bound to something cheaper later if the query permits it.
  bool boundVariableIsForEmptyPath_ = false;

  // Store the active graphs for the transitive path operation. This is used to
  // correctly match against the proper graph when the minimum distance is 0.
  Graphs activeGraphs_;
  std::optional<Variable> graphVariable_;

  // Helper variable to allow joining a graph column without name clashes in
  // case the graph variable is the same as the join variable when the graph is
  // bound in `minDist_ == 0` scenarios. This is necessary for queries of the
  // form `?x wdt:P31 ?g . GRAPH ?g { ?g wdt:P279* ?y }`.
  static const Variable internalGraphHelper_;

  // Set the tree and sides of a clone of one of the implemented types of
  // transitive paths (`TransitivePathHashMap` or `TransitivePathBinSearch`).
  // Unites shared logic from their `cloneImpl` members.
  void setTreeAndChildrenToClone(TransitivePathBase& copy) const;

 public:
  TransitivePathBase(QueryExecutionContext* qec,
                     std::shared_ptr<QueryExecutionTree> child,
                     TransitivePathSide leftSide, TransitivePathSide rightSide,
                     size_t minDist, size_t maxDist, Graphs activeGraphs,
                     const std::optional<Variable>& graphVariable);

  ~TransitivePathBase() override = 0;

  // Return a new transitive path `Operation` that uses the fact that either
  // the left, right or both input columns (each given by their index) generate
  // all possible values of their corresponding side. If they are
  // `std::nullopt`, this side is not bound. This may result in a faster
  // transitive path operation if the amount of those values is smaller than all
  // possible values (as the transitive path has to be computed for fewer
  // elements).
  std::shared_ptr<TransitivePathBase> bindSides(
      std::shared_ptr<QueryExecutionTree> op, std::optional<size_t> leftCol,
      std::optional<size_t> rightCol = std::nullopt) const;

  bool isBoundOrId() const;

  /**
   * Getters, mainly necessary for testing
   */
  size_t getMinDist() const { return minDist_; }
  size_t getMaxDist() const { return maxDist_; }
  const TransitivePathSide& getLeft() const { return lhs_; }
  const TransitivePathSide& getRight() const { return rhs_; }

 protected:
  qlm::string getCacheKeyImpl() const override;

  // Throw if the hull computation that starts at the `startSide` requires an
  // `EmptyPath` (to match paths of length zero), but the index lacks the
  // permutations that it requires (e.g. an index with only PSO and POS, see
  // `EmptyPath::hasSubjectAndObjectPermutations`). Called at the beginning of
  // `computeResult`, so that a query plan that is never executed doesn't fail.
  void throwIfEmptyPathCannotBeComputed(
      const TransitivePathSide& startSide) const;

  /**
   * @brief Decide on which transitive path side the hull computation should
   * start and where it should end. The start and target side are chosen by
   * the following criteria:
   *
   * 1. If one side is bound, then this side will be the start side.
   * 2. If one side is an id, then this side will be the start side.
   * 3. If both sides are variables and optionally bound, the left side is
   * chosen as start (arbitrarily).
   *
   * @return std::pair<TransitivePathSide&, TransitivePathSide&> The first entry
   * of the pair is the start side, the second entry is the target side.
   */
  std::pair<TransitivePathSide&, TransitivePathSide&> decideDirection();

  /**
   * @brief Fill the given table with the transitive hull and use the
   * startSideTable to fill in the rest of the columns.
   *
   * @param hull The transitive hull, represented by a generator that yields
   * sets of connected nodes with some metadata.
   * @param startSideCol The column of the result table for the startSide of the
   * hull
   * @param targetSideCol The column of the result table for the targetSide of
   * the hull
   * @param yieldOnce If true, the generator will yield only a single time.
   * @param inputWidth The width of the input table that is referenced by the
   * elements of `hull`.
   */
  Result::Generator fillTableWithHull(NodeGenerator hull, size_t startSideCol,
                                      size_t targetSideCol, bool yieldOnce,
                                      size_t inputWidth) const;

  // Copy the columns from the input table to the output table
  template <size_t INPUT_WIDTH, size_t OUTPUT_WIDTH>
  void copyColumns(const IdTableView<INPUT_WIDTH>& inputTable,
                   IdTableStatic<OUTPUT_WIDTH>& outputTable, size_t inputRow,
                   size_t outputRow) const;

  // Return the actual index of the graph column in `tree`. If
  // `internalGraphHelper_` is present it takes precedence over
  // `graphVariable_`. If this instance does not use graph variables, or none of
  // the variables is present in the `tree`, return `std::nullopt`;
  std::optional<ColumnIndex> getActualGraphColumnIndex(
      const std::shared_ptr<QueryExecutionTree>& tree) const;

  // Return the indices of the payload columns of `op`, that is, all columns
  // except the bound side columns `leftCol` and `rightCol` and the graph
  // column, in ascending order.
  std::vector<ColumnIndex> computePayloadColumns(
      const std::shared_ptr<QueryExecutionTree>& op,
      const std::optional<ColumnIndex>& leftCol,
      const std::optional<ColumnIndex>& rightCol) const;

 public:
  std::string getDescriptor() const override;

  size_t getResultWidth() const override;

  qlm::vector<ColumnIndex> resultSortedOn() const override;

  bool knownEmptyResult() override;

  float getMultiplicity(size_t col) override;

  // Strip the `subtree_` to the columns of the path relation, rebuild the path
  // unbound, strip and re-bind the side tree (if any), and remove the remaining
  // unrequested variables with a `StripColumns`.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

 private:
  uint64_t getSizeEstimateBeforeLimit() override;

  // Return true iff `side` is bound by an actual join with another operation,
  // and not just by the internal `EmptyPath` placeholder that the constructor
  // creates when both sides are unbound variables.
  bool isBoundByJoin(const TransitivePathSide& side) const;

  // Return the tree that the sides are bound to, as it was before `bindSides`
  // wrapped it into an `EmptyPath` with a `CheckedChild`. Such an `EmptyPath`
  // is only created by `matchWithKnowledgeGraph`, so if it is the root of the
  // tree in the `treeAndCol_` of a bound side, it is always that wrapper.
  // Requires that at least one side is bound by a join.
  std::shared_ptr<QueryExecutionTree> originalSideTree() const;

  // Return the original side tree (see `originalSideTree`), stripped to the
  // `requestedVariables`, the join variables and the graph variable.
  std::shared_ptr<QueryExecutionTree> stripSideTree(
      const std::set<Variable>& requestedVariables) const;

  // Return true iff operation is of type `TransitivePathBinSearch`.
  bool useBinSearch() const;

  // Return a new path of the same implementation (`TransitivePathHashMap` or
  // `TransitivePathBinSearch`) whose `subtree_` only has the start, target and
  // graph column, and whose sides are unbound.
  //
  // NOTE: This also drops side trees that were not created by `bindSides`: the
  // starting point of a fixed side (e.g. `<x> <p>* ?y`) and the `EmptyPath`
  // placeholder if both sides are unbound. The constructor recreates both. For
  // `TransitivePathBinSearch`, the subtree is first sorted for a left-to-right
  // path; for a right-bound path, the subsequent `bindSides` picks the right
  // orientation again from the alternative subtrees.
  std::shared_ptr<TransitivePathBase> makeUnboundPathWithStrippedSubtree()
      const;

  // Estimates from which the size, cost and multiplicity estimates are
  // derived, see `computeEstimates` for details.
  struct Estimates {
    double size_;
    // The number of graph nodes that are visited when computing the hull.
    double numVisitedNodes_;
    // The average number of result rows per row of the start side.
    double rowsPerStartRow_;
    double startMultiplicity_;
    double targetMultiplicity_;
  };
  Estimates computeEstimates();

  template <size_t INPUT_WIDTH, size_t OUTPUT_WIDTH>
  Result::Generator fillTableWithHullImpl(NodeGenerator hull,
                                          size_t startSideCol,
                                          size_t targetSideCol,
                                          bool yieldOnce) const;

  // Return an execution tree that yields the given `tripleComponent` as the
  // single starting point of the empty path. If a `graphVariable` is set, the
  // value is combined with all the graphs of `activeGraphs` via a cartesian
  // product, because the implementations require a graph id for every starting
  // point.
  static std::shared_ptr<QueryExecutionTree> makeStartingPoint(
      QueryExecutionContext* qec, const Graphs& activeGraphs,
      const std::optional<Variable>& graphVariable,
      const TripleComponent& tripleComponent);

  // Make sure that all values in `inputCol` returned by `leftOrRightOp` can be
  // found in the knowledge graph. In many cases we can statically guarantee
  // this and just return the `leftOrRightOp` unchanged, in all other cases the
  // result will be an `EmptyPath` operation that performs the existence check
  // (and adds the graph column if required).
  std::shared_ptr<QueryExecutionTree> matchWithKnowledgeGraph(
      size_t& inputCol,
      std::shared_ptr<QueryExecutionTree> leftOrRightOp) const;

  // Add the variables of the `payloadCols` of `op` (see
  // `computePayloadColumns`) to the variable columns of `plan`, after the two
  // side columns and in the order of `op`. Called from `bindSides`.
  static void setPayloadColumnIndices(
      const std::shared_ptr<QueryExecutionTree>& op,
      const std::vector<ColumnIndex>& payloadCols,
      const std::shared_ptr<TransitivePathBase>& plan);

 public:
  size_t getCostEstimate() override;

  /**
   * @brief Make a concrete TransitivePath object using the given parameters.
   * The concrete object will either be TransitivePathHashMap or
   * TransitivePathBinSearch, depending on the useBinSearch flag.
   *
   * @param qec QueryExecutionContext for the TransitivePath Operation
   * @param child QueryExecutionTree for the subquery of the TransitivePath
   * @param leftSide Settings for the left side of the TransitivePath
   * @param rightSide Settings for the right side of the TransitivePath
   * @param minDist Minimum distance a resulting path may have (distance =
   * number of nodes)
   * @param maxDist Maximum distance a resulting path may have (distance =
   * number of nodes)
   * @param useBinSearch If true, the returned object will be a
   * TransitivePathBinSearch. Else it will be a TransitivePathHashMap
   * @param activeGraphs Contains the graphs that are active in the current
   * context.
   * @param graphVariable Set a graph variable when inside a `GRAPH ?g { ... }`.
   */
  static std::shared_ptr<TransitivePathBase> makeTransitivePath(
      QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> child,
      TransitivePathSide leftSide, TransitivePathSide rightSide, size_t minDist,
      size_t maxDist, bool useBinSearch, Graphs activeGraphs = Graphs::All(),
      const std::optional<Variable>& graphVariable = std::nullopt);

  /**
   * @brief Make a concrete TransitivePath object using the given parameters.
   * The concrete object will either be TransitivePathHashMap or
   * TransitivePathBinSearch, depending on the runtime constant "use-binsearch".
   *
   * @param qec QueryExecutionContext for the TransitivePath Operation
   * @param child QueryExecutionTree for the subquery of the TransitivePath
   * @param leftSide Settings for the left side of the TransitivePath
   * @param rightSide Settings for the right side of the TransitivePath
   * @param minDist Minimum distance a resulting path may have (distance =
   * number of nodes)
   * @param maxDist Maximum distance a resulting path may have (distance =
   * number of nodes)
   * @param activeGraphs Contains the graphs that are active in the current
   * context.
   * @param graphVariable Set a graph variable when inside a `GRAPH ?g { ... }`.
   */
  static std::shared_ptr<TransitivePathBase> makeTransitivePath(
      QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> child,
      TransitivePathSide leftSide, TransitivePathSide rightSide, size_t minDist,
      size_t maxDist, Graphs activeGraphs = Graphs::All(),
      const std::optional<Variable>& graphVariable = std::nullopt);

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

 public:
  VariableToColumnMap computeVariableToColumnMap() const override;

  bool columnContainsOnlyKnowledgeGraphNodes(
      const Variable& variable) const override;

  // Return a set of subtrees that can be used alternatively when the left or
  // right side is bound. This is used by the `TransitivePathBinSearch` class,
  // which has to store both ways to sort the subtree until it knows which side
  // becomes bound.
  virtual ql::span<const std::shared_ptr<QueryExecutionTree>>
  alternativeSubtrees() const {
    return {};
  }

  // For an unbound transitive path with a graph variable, return the column
  // index of the graph variable. For a bound transitive path the return value
  // represents the first column of the payload. The graph follows after that
  // (if present).
  static size_t firstGraphOrPayloadColumnIndex() { return 2; }
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_TRANSITIVEPATHBASE_H

#endif
