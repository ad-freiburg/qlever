// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold <buchhold@informatik.uni-freiburg.de>, UFR
// 2018 - 2026 Johannes Kalmbach <kalmbach@informatik.uni-freiburg.de>, UFR
// 2025 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
// 2025        Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_QUERYPLANNER_H
#define QLEVER_SRC_ENGINE_QUERYPLANNER_H

#include <gtest/gtest_prod.h>

#include <boost/optional.hpp>
#include <vector>

#include "backports/span.h"
#include "engine/CheckUsePatternTrick.h"
#include "engine/OptionalJoinConditionPlanning.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/RuntimeInformation.h"
#include "parser/GraphPattern.h"
#include "parser/GraphPatternOperation.h"
#include "parser/ParsedQuery.h"
#include "parser/data/Types.h"
#include "util/ContainersWithAllocator.h"

class QueryPlanner {
  using TextLimitMap =
      ad_utility::HashMap<Variable, parsedQuery::TextLimitMetaObject>;
  using TextLimitVec =
      qlm::vector<std::pair<Variable, parsedQuery::TextLimitMetaObject>>;
  using CancellationHandle = ad_utility::SharedCancellationHandle;

  ParsedQuery::DatasetClauses activeDatasetClauses_;
  // The variable of the innermost `GRAPH ?var` clause that the planner
  // currently is planning.
  // Note: The behavior of only taking the innermost graph variable into account
  // for nested `GRAPH` clauses is compliant with SPARQL 1.1.
  std::optional<Variable> activeGraphVariable_;
  // Store a flag that decides if only named graphs or all graphs including the
  // default graph are supposed to be bound to the graph variable.
  parsedQuery::GroupGraphPattern::GraphVariableBehaviour
      defaultGraphBehaviour_ =
          parsedQuery::GroupGraphPattern::GraphVariableBehaviour::ALL;

 public:
  using JoinColumns = qlm::vector<std::array<ColumnIndex, 2>>;

  explicit QueryPlanner(QueryExecutionContext* qec,
                        CancellationHandle cancellationHandle);

  virtual ~QueryPlanner() = default;

  // Create the best execution tree for the given query according to the
  // optimization algorithm and cost estimates of the QueryPlanner.
  std::shared_ptr<QueryExecutionTree> createExecutionTree(
      ParsedQuery& pq, bool isSubquery = false);

  class TripleGraph {
   public:
    explicit TripleGraph(qlever::Allocator<size_t> allocator);

    TripleGraph(const TripleGraph& other);

    TripleGraph& operator=(const TripleGraph& other);

    TripleGraph(const TripleGraph& other, qlm::vector<size_t> keepNodes);

    struct Node {
      Node(size_t id, SparqlTriple t,
           std::optional<Variable> graphVariable = std::nullopt)
          : id_(id), triple_(std::move(t)) {
        triple_.forEachVariable(
            [this](const auto& var) { _variables.insert(var); });
        if (graphVariable.has_value()) {
          _variables.insert(std::move(graphVariable).value());
        }
      }

      Node(size_t id, Variable cvar, std::string word, SparqlTriple t)
          : Node(id, std::move(t)) {
        cvar_ = std::move(cvar);
        wordPart_ = std::move(word);
      }

      Node(const Node& other) = default;

      Node& operator=(const Node& other) = default;

      // Returns true if the two nodes equal apart from the id
      // and the order of variables
      bool isSimilar(const Node& other) const {
        return triple_ == other.triple_ && cvar_ == other.cvar_ &&
               wordPart_ == other.wordPart_ && _variables == other._variables;
      }

      bool isTextNode() const { return cvar_.has_value(); }

      friend std::ostream& operator<<(std::ostream& out, const Node& n) {
        out << "id: " << n.id_ << " triple: " << n.triple_.asString()
            << " vars_ ";
        for (const auto& s : n._variables) {
          out << s.name() << ", ";
        }
        // TODO<joka921> Should the `cvar` and the `wordPart` be stored
        // together?
        if (n.cvar_.has_value()) {
          out << " cvar " << n.cvar_.value().name() << " wordPart "
              << n.wordPart_.value();
        }
        return out;
      }

      size_t id_;
      SparqlTriple triple_;
      ad_utility::HashSet<Variable> _variables;
      std::optional<Variable> cvar_ = std::nullopt;
      std::optional<std::string> wordPart_ = std::nullopt;
    };

    // Allows for manually building triple graphs for testing
    TripleGraph(const std::vector<std::pair<Node, std::vector<size_t>>>& init,
                qlever::Allocator<size_t> allocator);

    // Checks for id and order independent equality
    bool isSimilar(const TripleGraph& other) const;
    std::string asString() const;

    qlm::vector<qlm::vector<size_t>> _adjLists;
    ad_utility::HashMap<size_t, Node*> _nodeMap;
    qlm::list<TripleGraph::Node> _nodeStorage;

    qlm::vector<size_t> bfsLeaveOut(size_t startNode,
                                    ad_utility::HashSet<size_t> leaveOut) const;

   private:
    FRIEND_TEST(QueryPlanner, splitAtContextVars);

    qlm::vector<std::pair<TripleGraph, qlm::vector<SparqlFilter>>>
    splitAtContextVars(const qlm::vector<SparqlFilter>& origFilters,
                       ad_utility::HashMap<std::string, qlm::vector<size_t>>&
                           contextVarTotextNodes) const;

    qlm::vector<SparqlFilter> pickFilters(
        const qlm::vector<SparqlFilter>& origFilters,
        const qlm::vector<size_t>& nodes) const;
  };

  class SubtreePlan {
   public:
    enum Type { BASIC, OPTIONAL, MINUS };

    explicit SubtreePlan(std::shared_ptr<QueryExecutionTree> qet)
        : _qet{std::move(qet)} {}

    template <typename Operation>
    SubtreePlan(QueryExecutionContext* qec,
                std::shared_ptr<Operation> operation)
        : _qet{qec->makeShared<QueryExecutionTree>(qec, std::move(operation))} {
    }

    std::shared_ptr<QueryExecutionTree> _qet;
    std::shared_ptr<Result> _cachedResult;
    uint64_t _idsOfIncludedNodes = 0;
    uint64_t _idsOfIncludedFilters = 0;
    // The filters whose prefilters were already applied to the `IndexScan` of
    // this plan (see `applyPrefiltersToIndexScans`), so that the `Filter` on
    // top doesn't apply them again. Only set for the seed scans.
    uint64_t idsOfPrefilteredFilters_ = 0;
    uint64_t idsOfIncludedTextLimits_ = 0;
    // The filters whose rectangle the result of this plan is already
    // restricted to (by the block prefilter of a scan or a
    // `GeoRectangleRowFilter`, see `applyGeoRectanglePrefilters`), although
    // the filter itself is not applied yet. Such a plan computes a subset of
    // the rows of the same plan without the restriction, so the two must not
    // be compared by cost before the filter is applied to both; see
    // `getPruningKey`.
    uint64_t idsOfPartiallyAppliedFilters_ = 0;
    bool containsFilterSubstitute_ = false;
    bool containsBindSubstitute_ = false;
    Type type = Type::BASIC;
    // Only for the plans of the group of an OPTIONAL: The conjunction of the
    // FILTERs of the group that are the condition of the left join and thus
    // have not been applied to the plan (see `isPartOfOptionalJoinCondition`),
    // or `std::nullopt` if there are none.
    std::optional<sparqlExpression::SparqlExpressionPimpl>
        optionalJoinCondition_;

    size_t getCostEstimate() const;

    size_t getSizeEstimate() const;
  };

  using SubtreePlanVec = qlm::vector<SubtreePlan>;
  using SubtreePlanMatrix = qlm::vector<SubtreePlanVec>;

  // This struct represents a single SPARQL FILTER. Additionally, it has the
  // option to also store a subtree plan, which is semantically equivalent to
  // the filter, but might be cheaper to compute. This is currently used to
  // rewrite FILTERs on geof: functions to spatial join operations.
  struct FilterAndOptionalSubstitute {
    SparqlFilter filter_;
    std::optional<SubtreePlan> substitute_;

    // Enforce filter substitution. Replace the existing plan by the filtered
    // one instead of adding the filtered plan as a candidate. In the
    // `KeepUnfiltered` mode of the dynamic programming, the unfiltered plan is
    // kept as a candidate nevertheless, and the substitute is enforced on the
    // final plans of the component, see `applyFiltersIfPossible`.
    //
    // NOTE: This may not be used for a `SpatialJoin` that has no child yet, as
    // it will otherwise never have its second child attached.
    bool forceSubstitution_ = false;

    // The variable for the column added by the `ExistsJoin` if the filter is
    // applied to a single plan via its substitute (see
    // `createSemiJoinWithSubstitute`), `std::nullopt` if this is not done.
    std::optional<Variable> semiJoinVariable_ = std::nullopt;

    bool hasSubstitute() const { return substitute_.has_value(); }
  };

  using FiltersAndOptionalSubstitutes =
      qlm::vector<FilterAndOptionalSubstitute>;

  // A helper class to find connected components of an RDF query using DFS.
  class QueryGraph {
   private:
    // A simple class to represent a graph node as well as some data for a DFS.
    class Node {
     public:
      const SubtreePlan* plan_;
      ad_utility::HashSet<Node*> adjacentNodes_{};
      // Was this node already visited during DFS.
      bool visited_ = false;
      // Index of the connected component of this node (will be set to a value
      // >= 0 by the DFS.
      int64_t componentIndex_ = -1;
      // Construct from a non-owning pointer.
      explicit Node(const SubtreePlan* plan) : plan_{plan} {}
    };
    // Storage for all the `Node`s that a graph contains.
    qlm::vector<std::shared_ptr<Node>> nodes_;

    // Construct an empty graph whose nodes are allocated via the `allocator`.
    explicit QueryGraph(qlever::Allocator<std::shared_ptr<Node>> allocator)
        : nodes_{allocator} {}

   public:
    // Return the indices of the connected component for each of the `node`s.
    // The return value will have exactly the same size as `node`s and
    // `result[i]` will be the index of the connected component of `nodes[i]`.
    // The connected components will be contiguous and start at 0.
    static qlm::vector<size_t> computeConnectedComponents(
        const SubtreePlanVec& nodes,
        const FiltersAndOptionalSubstitutes& filtersAndOptionalSubstitutes) {
      QueryGraph graph{nodes.get_allocator()};
      graph.setupGraph(nodes, filtersAndOptionalSubstitutes);
      return graph.dfsForAllNodes();
    }

   private:
    // The actual implementation of `setupGraph`. First build a
    // graph from the `leafOperations` and then run DFS and return the result.
    void setupGraph(
        const SubtreePlanVec& leafOperations,
        const FiltersAndOptionalSubstitutes& filtersAndOptionalSubstitutes);

    // Run a single DFS startint at the `startNode`. All nodes that are
    // connected to this node (including the node itself) will have
    // `visited_ == true` and  `componentIndex_ == componentIndex` after the
    // call. Only works if `dfs` hasn't been called before on the `startNode` or
    // any node connected to it. (Exceptions to this rule are the recursive
    // calls from `dfs` itself).
    void dfs(Node* startNode, size_t componentIndex);

    // Run `dfs` repeatedly on nodes that were so far undiscovered until all
    // nodes are discovered, which means that all connected components have been
    // identified. Then return the indices of the connected components.
    qlm::vector<size_t> dfsForAllNodes();
  };

  TripleGraph createTripleGraph(
      const parsedQuery::BasicGraphPattern* pattern) const;

  void addNodeToTripleGraph(const TripleGraph::Node&, TripleGraph&) const;

  void setEnablePatternTrick(bool enablePatternTrick);

  // How each connected component of the query graph was planned, in the order
  // in which they were planned (see `ConnectedComponentPlanningInfo`).
  const std::vector<ConnectedComponentPlanningInfo>& planningInfo() const {
    return planningInfo_;
  }

  // Create a set of possible execution trees for the given parsed query. The
  // best (cheapest) execution tree according to the QueryPlanner is part of
  // that set. When the query has no `ORDER BY` clause, the set contains one
  // optimal execution tree for each possible ordering (by one column) of the
  // result. This is relevant for subqueries, which are currently optimized
  // independently of the rest of the query, but where it depends on the rest
  // of the query, which ordering of the result is best.
  SubtreePlanVec createExecutionTrees(ParsedQuery& pq, bool isSubquery = false);

  // The permutation (and the length of its fixed prefix) that is chosen by
  // `choosePermutationForFallback`.
  struct PermutationAndPrefixLength {
    Permutation::Enum permutation_;
    size_t prefixLength_;
  };

  // Of the `permutations` (which must not be empty), return the one for which
  // the longest prefix of its columns is fixed (that is, not a variable) in the
  // `triple`, together with the length of that prefix. In case of a tie,
  // return the first of the tied `permutations`. This is used by
  // `seedWithoutSuitablePermutation`.
  static PermutationAndPrefixLength choosePermutationForFallback(
      const SparqlTripleSimple& triple,
      ql::span<const Permutation::Enum> permutations);

 protected:
  QueryExecutionContext* getQec() const { return _qec; }

 private:
  QueryExecutionContext* _qec;

  auto allocator() const { return _qec->getAllocator(); }

  SubtreePlanVec singlePlanVec(SubtreePlan plan) const {
    return SubtreePlanVec{{std::move(plan)}, allocator()};
  }

  // Used to count the number of unique variables created using
  // generateUniqueVarName
  size_t _internalVarCount = 0;

  bool _enablePatternTrick = true;

  CancellationHandle cancellationHandle_;

  std::optional<size_t> textLimit_ = std::nullopt;

  // Used to collect warnings (created by the parser or the query planner) which
  // are then passed on to the created `QueryExecutionTree` such that they can
  // be reported as part of the query result if desired.
  std::vector<std::string> warnings_;

  // See `planningInfo()`.
  std::vector<ConnectedComponentPlanningInfo> planningInfo_;

  // The number of candidate plans that `merge` created so far, for the
  // `numCandidatePlans_` of `planningInfo_`. It is `mutable` because `merge`
  // and the functions that call it are `const`.
  mutable size_t numCandidatePlans_ = 0;

  // Plan the `rootPattern`. If it is the group of an OPTIONAL, then
  // `variablesOfLeftSideOfOptional` has to contain the variables of the
  // patterns that precede the OPTIONAL. The FILTERs of the group that are the
  // condition of the left join are then not applied, but stored in the
  // `optionalJoinCondition_` of the returned plans.
  SubtreePlanVec optimize(ParsedQuery::GraphPattern* rootPattern,
                          const std::optional<ad_utility::HashSet<Variable>>&
                              variablesOfLeftSideOfOptional = std::nullopt);

  // Apply all FILTERs to the final `plans` of a group that have not been
  // applied yet, except for the FILTERs that are the condition of an OPTIONAL
  // (see `optimize`).
  void applyRemainingFilters(SubtreePlanVec& plans,
                             const FiltersAndOptionalSubstitutes& filters,
                             const std::optional<ad_utility::HashSet<Variable>>&
                                 variablesOfLeftSideOfOptional) const;

  // Return the bit map of the `filters` (same format as
  // `SubtreePlan::_idsOfIncludedFilters`) that are the condition of the left
  // join, if `plan` is a final plan of the group of an OPTIONAL, see
  // `isPartOfOptionalJoinCondition`.
  uint64_t getIdsOfOptionalJoinConditionFilters(
      const SubtreePlan& plan, const FiltersAndOptionalSubstitutes& filters,
      const ad_utility::HashSet<Variable>& variablesOfLeftSideOfOptional) const;

  // Add all the possible index scans for the triple represented by the node.
  // The triple is "ordinary" in the sense that it is neither a text triple with
  // ql:contains-word nor a special pattern trick triple.
  template <typename AddedIndexScanFunction, typename AddFilterFunction>
  void seedFromOrdinaryTriple(const TripleGraph::Node& node,
                              const AddedIndexScanFunction& addIndexScan,
                              const AddFilterFunction& addFilter);

  // Add an index scan for the `triple` (plus filters) for the case that none
  // of the permutations that `seedFromOrdinaryTriple` would use is loaded.
  // The scan is on the loaded permutation for which the longest prefix of its
  // columns is fixed in the `triple`, the remaining fixed columns and repeated
  // variables are checked by filters. This can be very slow, so a warning is
  // added.
  template <typename AddedIndexScanFunction, typename AddFilterFunction>
  void seedWithoutSuitablePermutation(
      const SparqlTripleSimple& triple,
      const AddedIndexScanFunction& addIndexScan,
      const AddFilterFunction& addFilter);

  // Create a `SparqlFilter` that corresponds to the expression
  // `sameTerm(variable, constant)`.
  SparqlFilter createSameTermFilterWithConstant(
      const Variable& variable, const TripleComponent& constant) const;

  // Helper function used by the seedFromOrdinaryTriple function
  template <typename AddedIndexScanFunction>
  void indexScanSingleVarCase(const SparqlTripleSimple& triple,
                              const AddedIndexScanFunction& addIndexScan) const;

  // Helper function used by the seedFromOrdinaryTriple function
  template <typename AddedIndexScanFunction, typename AddedFilter>
  void indexScanTwoVarsCase(const SparqlTripleSimple& triple,
                            const AddedIndexScanFunction& addIndexScan,
                            const AddedFilter& addFilter);

  // Helper function used by the seedFromOrdinaryTriple function
  template <typename AddedIndexScanFunction, typename AddedFilter>
  void indexScanThreeVarsCase(const SparqlTripleSimple& triple,
                              const AddedIndexScanFunction& addIndexScan,
                              const AddedFilter& addFilter);

  /**
   * @brief Fills children with all operations that are associated with a single
   * node in the triple graph (e.g. IndexScans).
   */
  struct PlansAndFilters {
    SubtreePlanVec plans_;
    qlm::vector<SparqlFilter> filters_;
  };

  PlansAndFilters seedWithScansAndText(const TripleGraph& tg,
                                       const SubtreePlanMatrix& children,
                                       TextLimitMap& textLimits);

  // Function for optimization query rewrites: The function returns pairs of
  // filters with the corresponding substitute subtree plan. This is currently
  // used to translate GeoSPARQL filters to spatial join operations.
  virtual FiltersAndOptionalSubstitutes seedFilterSubstitutes(
      ql::span<const SparqlFilter> filters);

  // Prefilter the seeds of the triples that bind a geometry variable of a
  // spatial join (a filter substitute) with a rectangle that is known for
  // that variable at planning time: the scan that is sorted by the variable
  // gets its blocks pruned, every scan that binds the variable gets a row
  // filter with the same size estimate (both as alternatives to the
  // unprefiltered scans, the dynamic programming decides by cost), and
  // replacement plans (from materialized views) get the prefilter forwarded
  // to their scans. A
  // rectangle is known for the fixed side of a spatial join (a one-row
  // `VALUES` created by the rewriting of the filter, or a variable bound by a
  // `BIND` of a constant expression), and for a geometry variable that is
  // bound by a small part of the query that is cheap to evaluate (which is
  // then evaluated here, see the runtime parameters
  // `geo-prefilter-planning-max-rows` and `geo-prefilter-planning-max-cost`),
  // and it carries over to the other side of that join and from there along
  // further spatial joins (see the implementation for the rules). A spatial
  // join between a fixed side and a prefiltered side is told the selectivity
  // within the remaining rows (see `SpatialJoin::setGeometrySideSelectivity`).
  // This is done once, before the dynamic programming, so that it costs one
  // prefilter evaluation per permutation of the triple and not one per
  // candidate plan; the DP then decides by cost where the spatial joins go.
  void applyGeoRectanglePrefilters(SubtreePlanVec& seeds,
                                   FiltersAndOptionalSubstitutes& filters,
                                   SubtreePlanMatrix& replacementPlans,
                                   const TripleGraph& tg) const;

  // Wrap `filters` as `FiltersAndOptionalSubstitutes` without computing any
  // substitutes. This is sufficient for the filter modes that never apply
  // substitutes and avoids constructing throwaway substitute plans (which
  // would also consume internal variable names).
  FiltersAndOptionalSubstitutes wrapFiltersWithoutSubstitutes(
      ql::span<const SparqlFilter> filters) const;

  // TODO<RobinTF> Extract to dedicated module, this has little to do with
  // actual query planning.
  // Turn a generic `PropertyPath` into a `GraphPattern` that can be used for
  // further planning.
  ParsedQuery::GraphPattern seedFromPropertyPath(const TripleComponent& left,
                                                 const PropertyPath& path,
                                                 const TripleComponent& right);

  // Turn a sequence of `PropertyPath`s into a `GraphPattern` that can be used
  // for further planning. This handles the case for predicates separated by
  // `/`, for example in `SELECT ?x { ?x <a>/<b> ?y }`.
  ParsedQuery::GraphPattern seedFromSequence(
      const TripleComponent& left, const std::vector<PropertyPath>& paths,
      const TripleComponent& right);

  // Turn a union of `PropertyPath`s into a `GraphPattern` that can be used for
  // further planning. This handles the case for predicates separated by `|`,
  // for example in `SELECT ?x { ?x <a>|<b> ?y }`.
  ParsedQuery::GraphPattern seedFromAlternative(
      const TripleComponent& left, const std::vector<PropertyPath>& paths,
      const TripleComponent& right);

  // Create `GraphPattern` for property paths of the form `<a>+`, `<a>?` or
  // `<a>*`, where `<a>` can also be a complex `PropertyPath` (e.g. a sequence
  // or an alternative).
  ParsedQuery::GraphPattern seedFromTransitive(const TripleComponent& left,
                                               const PropertyPath& path,
                                               const TripleComponent& right,
                                               size_t min, size_t max);
  // Create `GraphPattern` for property paths of the form `!(<a> | ^<b>)` or
  // `!<a>` and similar.
  ParsedQuery::GraphPattern seedFromNegated(
      const TripleComponent& left, const std::vector<PropertyPath>& paths,
      const TripleComponent& right);
  ParsedQuery::GraphPattern seedFromVarOrIri(
      const TripleComponent& left,
      const ad_utility::sparql_types::VarOrIri& varOrIri,
      const TripleComponent& right);

  Variable generateUniqueVarName();

  // Creates a tree of unions with the given patterns as the trees leaves
  ParsedQuery::GraphPattern uniteGraphPatterns(
      std::vector<ParsedQuery::GraphPattern>&& patterns);

  /**
   * @brief Merges two rows of the dp optimization table using various types of
   * joins.
   * @return A new row for the dp table that contains plans created by joining
   * the result of a plan in a and a plan in b, also via the substitutes of
   * the `filters` (see `createJoinsWithSubstitutes`).
   */
  SubtreePlanVec merge(const SubtreePlanVec& a, const SubtreePlanVec& b,
                       const TripleGraph& tg,
                       const FiltersAndOptionalSubstitutes& filters) const;

  // Create `SubtreePlan`s that join `a` and `b` together. The columns are
  // computed automatically.
  SubtreePlanVec createJoinCandidates(
      const SubtreePlan& a, const SubtreePlan& b,
      boost::optional<const TripleGraph&> tg) const;

  // Create `SubtreePlan`s that join `a` and `b` together. The columns are
  // configured by `jcs`.
  SubtreePlanVec createJoinCandidates(const SubtreePlan& a,
                                      const SubtreePlan& b,
                                      const JoinColumns& jcs) const;

  // Same as `createJoinCandidates(SubtreePlan, SubtreePlan, JoinColumns)`, but
  // creates a cartesian product when `jcs` is empty.
  SubtreePlanVec createJoinCandidatesAllowEmpty(const SubtreePlan& a,
                                                const SubtreePlan& b,
                                                const JoinColumns& jcs) const;

  // Whenever a join is applied to a `Union`, add candidates that try applying
  // join to the children of the union directly, which can be more efficient if
  // one of the children has an optimized join, which can happen for
  // `TransitivePath` for example.
  SubtreePlanVec applyJoinDistributivelyToUnion(const SubtreePlan& a,
                                                const SubtreePlan& b,
                                                const JoinColumns& jcs) const;

  // The columns of the other operation that are joined with the left and the
  // right side of a transitive path, `std::nullopt` for a side that is not
  // joined.
  struct TransitivePathJoinCols {
    std::optional<size_t> left;
    std::optional<size_t> right;
  };

  // Return the columns of the other operation that are joined with the left
  // and the right side of the transitive path (see `TransitivePathJoinCols`).
  // If the Boolean `leftSideTransitivePath` is true, the column indices of the
  // transitive path are on the "left side" of the pairs from `jcs`, otherwise
  // they are on the "right side". A pair for the graph variable is ignored.
  static TransitivePathJoinCols getJoinColumnsForTransitivePath(
      const JoinColumns& jcs, bool leftSideTransitivePath);

  // Used internally by `createJoinCandidates`. If `a` or `b` is a transitive
  // path operation and the other input can be bound to this transitive path
  // (see `TransitivePath.cpp` for details), then returns that bound transitive
  // path. Else returns `std::nullopt`.
  static std::optional<SubtreePlan> createJoinWithTransitivePath(
      const SubtreePlan& a, const SubtreePlan& b, const JoinColumns& jcs);

  // Used internally by `createJoinCandidates`. If  `a` or `b` is a
  // `HasPredicateScan` with a variable as a subject (`?x ql:has-predicate
  // <VariableOrIri>`) and `a` and `b` can be joined on that subject variable,
  // then returns a `HasPredicateScan` that takes the other input as a subtree.
  // Else returns `std::nullopt`.
  static std::optional<SubtreePlan> createJoinWithHasPredicateScan(
      const SubtreePlan& a, const SubtreePlan& b, const JoinColumns& jcs);

  static std::optional<SubtreePlan> createJoinWithPathSearch(
      const SubtreePlan& a, const SubtreePlan& b, const JoinColumns& jcs);

  // Helper that returns `true` for each of the subtree plans `a` and `b` iff
  // the subtree plan is a spatial join and it is not yet fully constructed
  // (it does not have both children set)
  static std::pair<bool, bool> checkSpatialJoin(const SubtreePlan& a,
                                                const SubtreePlan& b);

  // if one of the inputs is a spatial join which is compatible with the other
  // input, then add that other input to the spatial join as a child instead of
  // creating a normal join.
  static std::optional<SubtreePlan> createSpatialJoin(const SubtreePlan& a,
                                                      const SubtreePlan& b,
                                                      const JoinColumns& jcs);

  // Join `a` and `b` via each filter substitute among the `filters` that is
  // connected to both of them, for example, a `SpatialJoin` with the left
  // variable in `a` and the right variable in `b`. This is done only if `a` and
  // `b` share no variable, otherwise no candidate is returned.
  //
  // NOTE: This is the only way in which a non-enforced substitute is applied.
  // Applied to a single plan, it would give a partial `SpatialJoin` with one
  // child and a dummy size estimate of 1. The greedy planner would choose such
  // a partial `SpatialJoin` right away, and two of them for the same filter,
  // one on each side, could never be merged (see #4015).
  SubtreePlanVec createJoinsWithSubstitutes(
      const SubtreePlan& a, const SubtreePlan& b,
      const FiltersAndOptionalSubstitutes& filters) const;

  // Apply the filter of `filterAndSubst` to `plan`, which binds all of its
  // variables, via its substitute: a semi-join of `plan` with the substitute,
  // whose children are the distinct values of these variables in `plan`.
  // Return `std::nullopt` if the filter has no `semiJoinVariable_` (see
  // `seedFilterSubstitutes`) or if `plan` is not deterministic.
  //
  // NOTE: This is needed for a `SpatialJoin` substitute that cannot connect two
  // plans, because its variables were bound together by other joins or
  // substitutes (for example, for a cycle of geometric relations, or when its
  // two sides share a variable). The geometric relations like
  // `geof:sfContains` cannot be evaluated as a regular filter, and a
  // `geof:distance` filter is slow as a regular filter.
  std::optional<SubtreePlan> createSemiJoinWithSubstitute(
      const SubtreePlan& plan,
      const FilterAndOptionalSubstitute& filterAndSubst) const;

  // Helper that generates `IndexScan` query plans on materialized views if they
  // can be used to avoid joins between some of the `triples`. The resulting
  // plans for part of the `triples` are given in a vector of query planning
  // rounds in which they should be added to the planner.
  //
  // For example, at index 1 there is a vector of query plans that should be
  // added in round 1 of the dynamic programming algorithm. For the greedy
  // algorithm, the `prepareReplacementPlansForGreedyPlanner` helper handles the
  // necessary steps.
  using ReplacementPlans = SubtreePlanMatrix;
  ReplacementPlans createMaterializedViewJoinReplacements(
      const parsedQuery::BasicGraphPattern& triples) const;

  SubtreePlanVec getOrderByRow(const ParsedQuery& pq,
                               const SubtreePlanMatrix& dpTab) const;

  SubtreePlanVec getGroupByRow(const ParsedQuery& pq,
                               const SubtreePlanMatrix& dpTab) const;

  SubtreePlanVec getDistinctRow(const parsedQuery::SelectClause& selectClause,
                                const SubtreePlanMatrix& dpTab) const;

  SubtreePlanVec getPatternTrickRow(
      ql::span<const Alias> aliases, const SubtreePlanMatrix& dpTab,
      const checkUsePatternTrick::PatternTrickTuple& patternTrickTuple);

  SubtreePlanVec getHavingRow(const ParsedQuery& pq,
                              const SubtreePlanMatrix& dpTab) const;

  // Apply the passed `VALUES` clause to the current plans.
  SubtreePlanVec applyPostQueryValues(const parsedQuery::Values& values,
                                      const SubtreePlanVec& currentPlans) const;

  JoinColumns connected(const SubtreePlan& a, const SubtreePlan& b,
                        boost::optional<const TripleGraph&> tg) const;

  static JoinColumns getJoinColumns(const SubtreePlan& a, const SubtreePlan& b);

  std::string getPruningKey(
      const SubtreePlan& plan,
      const qlm::vector<ColumnIndex>& orderedOnColumns) const;

  // Keep only the cheapest plan of each entry of `candidatesByKey` (the plans
  // with the same pruning key) and return them.
  SubtreePlanVec keepCheapestPerKey(
      ad_utility::HashMap<std::string, SubtreePlanVec> candidatesByKey) const;

  // Keep only the cheapest plan per pruning key (see `getPruningKey`) in
  // `row`. The rows of the dynamic programming have this property by
  // construction (see `merge`), the rows for the query-level modifiers
  // (`GROUP BY`, `DISTINCT`, `ORDER BY`, ...) only after this function.
  void pruneByPruningKey(SubtreePlanVec& row) const;

  // Configure the behavior of the `applyFiltersIfPossible` function below.
  enum class FilterMode {
    // Only apply matching filters, that is filters are only added to plans that
    // already bind all the variables that are used in the filter. The plans
    // with the added filters are added to the candidate set. This mode is used
    // in the dynamic programming approach, where we don't apply the filters
    // greedily. The enforced filter substitutes are applied in this mode, too.
    KeepUnfiltered,
    // Only apply matching filters (see above), but the plans with added filters
    // replace the plans without filters. Filter substitutes are not applied,
    // except as a semi-join (see `createSemiJoinWithSubstitute`), which is
    // possible in all modes that apply matching filters. This is used in the
    // greedy approach, where filters are always applied as early as possible,
    // and for the final plans of the dynamic programming.
    ReplaceUnfilteredNoSubstitutes,
    // Only apply the enforced filter substitutes (currently a `SpatialJoin`
    // with a fixed-value side), but do not apply regular filters. Used by the
    // greedy approach and for the final plans of the dynamic programming.
    SeedSubstitutesOnly,
    // Apply all filters (also the nonmatching ones) and replace the unfiltered
    // plans. This has to be called at the end of parsing a group graph pattern
    // where we have to make sure that all filters are applied.
    ApplyAllFiltersAndReplaceUnfiltered,
  };
  // The filters in `idsOfFiltersToSkip` (same format as
  // `SubtreePlan::_idsOfIncludedFilters`) are not applied, although they have
  // not been applied yet. This is used for the FILTERs that are the condition
  // of an OPTIONAL, see `applyRemainingFilters`.
  template <FilterMode mode = FilterMode::KeepUnfiltered>
  void applyFiltersIfPossible(SubtreePlanVec& row,
                              const FiltersAndOptionalSubstitutes& filters,
                              uint64_t idsOfFiltersToSkip = 0) const;

  // Apply text limits if possible.
  // A text limit can be applied to a plan if:
  // 1) There is no text operation for the text record column left.
  // 2) The text limit has not already been applied to the plan.
  void applyTextLimitsIfPossible(SubtreePlanVec& row,
                                 const TextLimitVec& textLimits,
                                 bool replaceInsteadOfAddPlans) const;

  /**
   * @brief Optimize a set of triples, filters and precomputed candidates
   * for child graph patterns
   *
   *
   * Optimize every GraphPattern starting with the leaves of the
   * GraphPattern tree.

   * Strategy:
   * Create a graph.
   * Each triple corresponds to a node, there is an edge between two nodes
   * iff they share a variable.

   * TripleGraph tg = createTripleGraph(&arg);

   * Each node/triple corresponds to a scan (more than one way possible),
   * each edge corresponds to a possible join.

   * Enumerate and judge possible query plans using a DP table.
   * Each ExecutionTree for a sub-problem gives an estimate:
   * There are estimates for cost and size ( and multiplicity per column).
   * Start bottom up, i.e. with the scans for triples.
   * Always merge two solutions from the table by picking one possible
   * join. A join is possible, if there is an edge between the results.
   * Therefore we keep track of all edges that touch a sub-result.
   * When joining two sub-results, the results edges are those that belong
   * to exactly one of the two input sub-trees.
   * If two of them have the same target, only one out edge is created.
   * All edges that are shared by both subtrees, are checked if they are
   * covered by the join or if an extra filter/select is needed.

   * The algorithm then creates all possible plans for 1 to n triples.
   * To generate a plan for k triples, all subsets between i and k-i are
   * joined.

   * Filters are now added to the mix when building execution plans.
   * Without them, a plan has an execution tree and a set of
   * covered triple nodes.
   * With them, it also has a set of covered filters.
   * A filter can be applied as soon as all variables that occur in the
   * filter Are covered by the query. This is also always the place where
   * this is done.

   * Text operations form cliques (all triples connected via the context
   * cvar). Detect them and turn them into nodes with stored word part and
   * edges to connected variables.

   * Each text operation has two ways how it can be used.
   * 1) As leave in the bottom row of the tab.
   * According to the number of connected variables, the operation creates
   * a cross product with n entities that can be used in subsequent joins.
   * 2) as intermediate unary (downwards) nodes in the execution tree.
   * This is a bit similar to sorts: they can be applied after each step
   * and will filter on one variable.
   * Cycles have to be avoided (by previously removing a triple and using
   * it as a filter later on).
   */
  SubtreePlanMatrix fillDpTab(const TripleGraph& graph,
                              qlm::vector<SparqlFilter> fs,
                              TextLimitMap& textLimits,
                              const SubtreePlanMatrix& children,
                              ReplacementPlans replacementPlans);

  // Apply the prefilters of `filters` to the seed scans of this group graph
  // pattern's own triples (the first `numTripleNodes` node ids), once, before
  // the dynamic programming starts. A prefiltered scan is semantically
  // interchangeable with the original one within the group, because every
  // filter is applied to each final plan of the group at the latest at its
  // end, and prefiltering only drops blocks without matching rows. Doing it
  // here instead of in the `Filter` of every candidate plan evaluates each
  // prefilter once per scan, not once per candidate, and gives the dynamic
  // programming the prefiltered size estimates from the first round on. The
  // `Filter`s on top of these scans skip the prefilters (see
  // `SubtreePlan::idsOfPrefilteredFilters_`). The
  // plans of nested groups (`OPTIONAL`, `MINUS`, subqueries) are left alone,
  // and so are filters with a substitute (see `seedFilterSubstitutes`).
  void applyPrefiltersToIndexScans(
      SubtreePlanVec& seeds, size_t numTripleNodes,
      const FiltersAndOptionalSubstitutes& filters) const;

  // Internal subroutine of `fillDpTab` that  only works on a single connected
  // component of the input. Throws if the subtrees in the `connectedComponent`
  // are not in fact connected (via their variables).
  SubtreePlanVec runDynamicProgrammingOnConnectedComponent(
      SubtreePlanVec connectedComponent,
      const FiltersAndOptionalSubstitutes& filters,
      const TextLimitVec& textLimits, const TripleGraph& tg,
      ReplacementPlans&& replacementPlans) const;

  // Same as `runDynamicProgrammingOnConnectedComponent`, but uses a greedy
  // algorithm that always greedily chooses the smallest result of the possible
  // join operations using the "Greedy Operator Ordering (GOO)" algorithm.
  SubtreePlanVec runGreedyPlanningOnConnectedComponent(
      SubtreePlanVec connectedComponent,
      const FiltersAndOptionalSubstitutes& filters,
      const TextLimitVec& textLimits, const TripleGraph& tg,
      ReplacementPlans&& replacementPlans) const;

  // Return the number of connected subgraphs is the `graph`, or `budget + 1`,
  // if the number of subgraphs is `> budget`. This is used to analyze the
  // complexity of the query graph and to choose between the DP and the greedy
  // query planner see above.
  // Note: We also need the added filters, because they behave like additional
  // graph nodes wrt the performance of the DP based query planner.
  size_t countSubgraphs(std::vector<const SubtreePlan*> graph,
                        ql::span<const SparqlFilter> filters, size_t budget);

  // Creates a SubtreePlan for the given text leaf node in the triple graph.
  // While doing this the TextLimitMetaObjects are created and updated according
  // to the text leaf node.
  SubtreePlan getTextLeafPlan(const TripleGraph::Node& node,
                              TextLimitMap& textLimits) const;

  // Given a `MaterializedViewQuery` construct a `SubtreePlan` for an
  // `IndexScan` operation on the requested materialized view.
  SubtreePlan getMaterializedViewIndexScanPlan(
      const parsedQuery::MaterializedViewQuery& viewQuery) const;

  // An internal helper class that encapsulates the functionality to optimize
  // a single graph pattern. It tightly interacts with the outer `QueryPlanner`
  // for example when optimizing a Subquery.
  struct GraphPatternPlanner {
    // References to the outer planner and the graph pattern that is being
    // optimized.
    QueryPlanner& planner_;
    ParsedQuery::GraphPattern* rootPattern_;
    QueryExecutionContext* qec_;

    auto allocator() const { return qec_->getAllocator(); }

    SubtreePlanVec singlePlanVec(SubtreePlan plan) const {
      return SubtreePlanVec{{std::move(plan)}, allocator()};
    }

    // Used to store the set of candidate plans for the already processed parts
    // of the graph pattern. Each row stores different plans for the same graph
    // pattern, and plans from different rows can be joined in an arbitrary
    // order.
    SubtreePlanMatrix candidatePlans_;

    // Triples from BasicGraphPatterns that can be joined arbitrarily
    // with each other and with the contents of  `candidatePlans_`
    parsedQuery::BasicGraphPattern candidateTriples_;

    // The variables that have been used by the children of the `rootPattern_`
    // which we have dealt with so far. They must not be the target of a later
    // BIND.
    //
    // NOTE: This includes the variables of MINUS clauses, which are not part
    // of the result, see `getVariablesOfPreviousPatterns` for those.
    ad_utility::HashSet<Variable> boundVariables_{};

    // The filters of the `rootPattern_`, wrapped for `applyFiltersIfPossible`.
    // No substitutes are computed here: this member is only used with
    // `FilterMode::ApplyAllFiltersAndReplaceUnfiltered`, which never applies
    // substitutes. The substitutes for the actual planning are seeded in
    // `fillDpTab`.
    FiltersAndOptionalSubstitutes filtersAndSubst_;

    // ________________________________________________________________________
    GraphPatternPlanner(QueryPlanner& planner,
                        ParsedQuery::GraphPattern* rootPattern)
        : planner_{planner},
          rootPattern_{rootPattern},
          qec_{planner._qec},
          candidatePlans_{allocator()},
          candidateTriples_{{{}, allocator()}},
          filtersAndSubst_{
              planner.wrapFiltersWithoutSubstitutes(rootPattern->_filters)} {}

    // This function is called for each of the graph patterns that are contained
    // in the `rootPattern_`. It dispatches to the various `visit...`functions
    // below depending on the type of the pattern.
    template <typename T>
    void graphPatternOperationVisitor(T& arg);

    // The following functions all handle a single type of graph pattern.
    // Typically, they create a set of candidate plans for the individual
    // patterns and then add them to the `candidatePlans_` s.t. they can be
    // commutatively joined with other plans.
    void visitBasicGraphPattern(const parsedQuery::BasicGraphPattern& pattern);
    void visitBind(const parsedQuery::Bind& bind);
    void visitTransitivePath(parsedQuery::TransPath& transitivePath);
    void visitPathSearch(parsedQuery::PathQuery& config);
    void visitSpatialSearch(parsedQuery::SpatialQuery& config);
    void visitTextSearch(const parsedQuery::TextSearchQuery& config);
    void visitExternalValues(const parsedQuery::ExternalValuesQuery& config);
    void visitRowNumber(parsedQuery::RowNumberQuery& config);
    void visitNamedCachedResult(const parsedQuery::NamedCachedResult& config);
    void visitMaterializedViewQuery(
        const parsedQuery::MaterializedViewQuery& viewQuery);
    void visitUnion(parsedQuery::Union& un);
    void visitSubquery(parsedQuery::Subquery& subquery);
    void visitDescribe(parsedQuery::Describe& describe);

    // Return the variables of the results of the children of the
    // `rootPattern_` which we have dealt with so far. Such a variable might be
    // undefined in all rows of the result, which is fine, as only the absence
    // of shared variables leads to a special case. Inside of `GRAPH ?g {...}`,
    // this includes `?g` if one of these children is a triple, because its
    // index scan has a column for `?g`.
    ad_utility::HashSet<Variable> getVariablesOfPreviousPatterns() const;

    // Helper function for `visitGroupOptionalOrMinus`. SPARQL queries like
    // `SELECT * { OPTIONAL { ?a ?b ?c }}`, `SELECT * { MINUS { ?a ?b ?c }}` or
    // `SELECT * { ?x ?y ?z . OPTIONAL { ?a ?b ?c }}` need special handling.
    // For the meaning of `isGraphVariableInScopeOnBothSidesOfMinus` see
    // `visitGroupOptionalOrMinus`. For an OPTIONAL, also decide whether its
    // `optionalJoinCondition_` is applied to the group, see
    // `applyOptionalJoinConditionToGroup`. In that case, the `candidates` are
    // replaced by new plans, so a reference into one of the previous plans
    // (for example, to its `VariableToColumnMap`) must not be used after this
    // call.
    bool handleUnconnectedMinusOrOptional(
        SubtreePlanVec& candidates,
        bool isGraphVariableInScopeOnBothSidesOfMinus);

    // Helper function for `handleUnconnectedMinusOrOptional`, for the
    // `candidates` (the plans of the group of an OPTIONAL) if their
    // `optionalJoinCondition_` is not evaluated by an `OptionalJoin`, for the
    // given `reason`. Apply the condition as a FILTER to the group, like it was
    // done before the condition was determined, and add a warning that names
    // the `reason`. Afterwards, the `candidates` have no condition.
    void applyOptionalJoinConditionToGroup(
        SubtreePlanVec& candidates,
        const ad_utility::HashSet<Variable>& variablesOfLeftSideOfOptional,
        qlever::queryPlanner::ConditionInGroupReason reason);

    // This function is called for groups, optional, or minus clauses.
    // The `candidates` are the result of planning the pattern inside the
    // braces. This leads to all of those clauses currently being an
    // optimization border (The braces are planned individually).
    // The distinction between "normal" groups, OPTIONALs and MINUS clauses
    // is made via the type member of the `SubtreePlan`s. For a MINUS clause
    // inside a `GRAPH ?g {...}` clause,
    // `isGraphVariableInScopeOnBothSidesOfMinus` has to be true iff `?g` is in
    // scope in the MINUS clause and in the patterns before it. For all other
    // clauses it is ignored.
    void visitGroupOptionalOrMinus(
        SubtreePlanVec&& candidates,
        bool isGraphVariableInScopeOnBothSidesOfMinus = false);

    // Helper function for `graphPatternOperationVisitor`. For a
    // `GRAPH ?graphVar {...}` clause, make sure that `graphVar` is bound in
    // every candidate: if a candidate does not already contain a column for
    // `graphVar`, cross-join it with all graphs that could possibly match (see
    // `DistinctGraphs::makeAllGraphs`).
    void bindGraphVariableIfUnbound(const Variable& graphVar,
                                    SubtreePlanVec& candidates);

    // This function finds a set of candidates that unite all the different
    // `candidatePlans_` and `candidateTriples_`. It then replaces the contents
    // of `candidatePlans_` with those plans and clears the `candidateTriples_`.
    // It is called when a non-commuting pattern (like OPTIONAL or BIND) is
    // encountered. We then first optimize the previous candidates using this
    // function, and then combine the result with the OPTIONAL etc. clause.
    void optimizeCommutatively();

    // Find a single best candidate for a given graph pattern.
    template <typename Pattern>
    SubtreePlan optimizeSingle(const Pattern& pattern) {
      auto v = planner_.optimize(pattern);
      auto idx = planner_.findCheapestExecutionTree(v);
      return std::move(v[idx]);
    }
  };

  /**
   * @brief return the index of the cheapest execution tree in the argument.
   *
   * If we are in the unit test mode, this is deterministic by additionally
   * sorting by the cache key when comparing equally cheap indices, else the
   * first element that has the minimum index is returned.
   */
  size_t findCheapestExecutionTree(const SubtreePlanVec& lastRow) const;
  static size_t findSmallestExecutionTree(const SubtreePlanVec& lastRow);
  static size_t findUniqueNodeIds(const SubtreePlanVec& connectedComponent,
                                  bool allowReplacementPlans = false);

  // Helper for `fillDpTab` that extracts a subset of possible
  // `ReplacementPlans` that is applicable to a connected component given by the
  // covered node ids of the component.
  //
  // If the greedy query planning mode is active, this function guarantees that
  // the returned replacement plans are disjunctive with regard to their covered
  // node ids.
  //
  // The function returns the applicable replacement plans and a boolean for
  // quickly checking whether any were found.
  //
  // NOTE: This function is destructive w.r.t. `allReplacementPlans`: the used
  // replacement plans are moved out.
  static std::pair<ReplacementPlans, bool> findApplicableReplacementPlans(
      ReplacementPlans& allReplacementPlans, uint64_t coveredNodeIds,
      bool useGreedyPlanning);
  FRIEND_TEST(MaterializedViewsGreedyPlanningTest,
              findApplicableReplacementPlansGreedyOverlap);
  FRIEND_TEST(GeoRectanglePrefilter, pruningKeyOfPartiallyAppliedFilter);

  // Helper for `fillDpTab` that inserts replacement plans into a connected
  // component for greedy query planning. The `IndexScan` plans for triples
  // covered by the replacement plans are filtered out, s.t. the greedy planner
  // is forced to use the replacement plans.
  //
  // NOTE: For this to work correctly the nodes covered by the replacement plans
  // must be disjunctive.
  static void prepareReplacementPlansForGreedyPlanner(
      ReplacementPlans& applicableReplacementPlans,
      SubtreePlanVec& connectedComponent);

  /// Helper function to check if the assigned `cancellationHandle_` has
  /// been cancelled yet and throw an exception if this is the case.
  void checkCancellation(
      ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) const;

  // Return a filter that filters the active graphs. Outside of `GRAPH` clauses,
  // the default graphs (implicit, or specified via `FROM`) are active, and
  // inside a `GRAPH` clause, the named graphs are active (specified via an
  // explicit IRI in the `GRAPH` clause, or via `FROM NAMED`).
  qlever::index::GraphFilter<TripleComponent> getActiveGraphs() const;
};

#endif  // QLEVER_SRC_ENGINE_QUERYPLANNER_H
