// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold <buchhold@informatik.uni-freiburg.de>, UFR
// 2018 - 2026 Johannes Kalmbach <kalmbach@informatik.uni-freiburg.de>, UFR
// 2025 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
// 2026        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2025        Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/QueryPlanner.h"

#include <absl/numeric/bits.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <memory>
#include <optional>
#include <range/v3/view/cartesian_product.hpp>
#include <variant>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "backports/type_traits.h"
#include "engine/CheckUsePatternTrick.h"
#include "engine/CountConnectedSubgraphs.h"
#include "engine/GeoRectangleRowFilter.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/OptionalJoinConditionPlanning.h"
#include "engine/PermutationSelector.h"
#include "engine/QueryExecutionContext.h"
#include "engine/QueryExecutionTree.h"
#include "engine/QueryRewriteUtils.h"
#include "engine/filterFacts/Canonicalizer.h"
#include "engine/operation/Bind.h"
#include "engine/operation/CartesianProductJoin.h"
#include "engine/operation/CountAvailablePredicates.h"
#include "engine/operation/Describe.h"
#include "engine/operation/Distinct.h"
#include "engine/operation/DistinctGraphs.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/operation/ExternalValues.h"
#include "engine/operation/Filter.h"
#include "engine/operation/GroupBy.h"
#include "engine/operation/HasPredicateScan.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/Load.h"
#include "engine/operation/Minus.h"
#include "engine/operation/NeutralElementOperation.h"
#include "engine/operation/NeutralOptional.h"
#include "engine/operation/OptionalJoin.h"
#include "engine/operation/OrderBy.h"
#include "engine/operation/PathSearch.h"
#include "engine/operation/RowNumber.h"
#include "engine/operation/Service.h"
#include "engine/operation/Sort.h"
#include "engine/operation/SpatialJoin.h"
#include "engine/operation/TextIndexScanForEntity.h"
#include "engine/operation/TextIndexScanForWord.h"
#include "engine/operation/TextLimit.h"
#include "engine/operation/TransitivePathBase.h"
#include "engine/operation/Union.h"
#include "engine/operation/Values.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/PrefilterExpressionIndex.h"
#include "engine/sparqlExpressions/QueryRewriteExpressionHelpers.h"
#include "engine/sparqlExpressions/RelationalExpressions.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/TripleComponentExpression.h"
#include "global/Id.h"
#include "global/RuntimeParameters.h"
#include "parser/Alias.h"
#include "parser/GraphPatternOperation.h"
#include "parser/MagicServiceIriConstants.h"
#include "parser/MaterializedViewQuery.h"
#include "parser/SparqlParserHelpers.h"
#include "rdfTypes/Variable.h"
#include "util/Algorithm.h"
#include "util/CompilerWarnings.h"
#include "util/Exception.h"
#include "util/Log.h"
#include "util/ParseException.h"

namespace p = parsedQuery;
namespace {

using ad_utility::makeExecutionTree;
using SubtreePlan = QueryPlanner::SubtreePlan;
using SubtreePlanVec = QueryPlanner::SubtreePlanVec;
using SubtreePlanMatrix = QueryPlanner::SubtreePlanMatrix;

template <typename Operation, typename... Args>
SubtreePlan makeSubtreePlan(QueryExecutionContext* qec, Args&&... args) {
  return {qec, qec->makeShared<Operation>(qec, AD_FWD(args)...)};
}

// Create a `SubtreePlan` that holds the given `operation`. `Op` must be a class
// inheriting from `Operation`.
template <typename Op>
SubtreePlan makeSubtreePlan(std::shared_ptr<Op> operation) {
  auto* qec = operation->getExecutionContext();
  return {qec, std::move(operation)};
}

// Update the `target` query plan such that it knows that it includes all the
// nodes and filters from `a` and `b`. NOTE: This does not actually merge
// the plans from `a` and `b`.
void mergeSubtreePlanIds(SubtreePlan& target, const SubtreePlan& a,
                         const SubtreePlan& b) {
  target._idsOfIncludedNodes = a._idsOfIncludedNodes | b._idsOfIncludedNodes;
  target._idsOfIncludedFilters =
      a._idsOfIncludedFilters | b._idsOfIncludedFilters;
  target.idsOfIncludedTextLimits_ =
      a.idsOfIncludedTextLimits_ | b.idsOfIncludedTextLimits_;
  target.idsOfPartiallyAppliedFilters_ =
      a.idsOfPartiallyAppliedFilters_ | b.idsOfPartiallyAppliedFilters_;
  target.containsFilterSubstitute_ =
      a.containsFilterSubstitute_ || b.containsFilterSubstitute_;
  target.containsBindSubstitute_ =
      a.containsBindSubstitute_ || b.containsBindSubstitute_;
}

// Return a predicate that is true for a `variable` iff it is always defined in
// the result of the `plan`.
auto makeIsAlwaysDefined(const SubtreePlan& plan) {
  return [&plan](const Variable& variable) {
    return plan._qet->getRootOperation()->isVariableAlwaysDefined(variable);
  };
}

// Helper function that assigns the node, filter and text limit ids from
// `source` to `target`.
void assignNodesFilterAndTextLimitIds(QueryPlanner::SubtreePlan& target,
                                      const QueryPlanner::SubtreePlan& source) {
  target._idsOfIncludedNodes = source._idsOfIncludedNodes;
  target._idsOfIncludedFilters = source._idsOfIncludedFilters;
  target.idsOfIncludedTextLimits_ = source.idsOfIncludedTextLimits_;
  target.idsOfPartiallyAppliedFilters_ = source.idsOfPartiallyAppliedFilters_;
  target.containsFilterSubstitute_ = source.containsFilterSubstitute_;
  target.containsBindSubstitute_ = source.containsBindSubstitute_;
}
}  // namespace

// _____________________________________________________________________________
QueryPlanner::QueryPlanner(QueryExecutionContext* qec,
                           CancellationHandle cancellationHandle)
    : _qec{qec}, cancellationHandle_{std::move(cancellationHandle)} {
  AD_CONTRACT_CHECK(_qec);
  AD_CONTRACT_CHECK(cancellationHandle_);
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::createExecutionTrees(ParsedQuery& pq,
                                                  bool isSubquery) {
  // Store the dataset clause (FROM and FROM NAMED clauses), s.t. we have access
  // to them down the callstack. Subqueries can't have their own dataset clause,
  // but inherit it from the parent query.
  if (!isSubquery) {
    AD_CORRECTNESS_CHECK(activeDatasetClauses_.isUnconstrainedOrWithClause());
    activeDatasetClauses_ = pq.datasetClauses_;
  } else {
    AD_CORRECTNESS_CHECK(pq.datasetClauses_.isUnconstrainedOrWithClause());
  }

  // Look for ql:has-predicate to determine if the pattern trick should be used.
  // If the pattern trick is used, the ql:has-predicate triple will be removed
  // from the list of where clause triples. Otherwise, the ql:has-predicate
  // triple will be handled using a `HasPredicateScan`.

  using checkUsePatternTrick::PatternTrickTuple;
  const auto patternTrickTuple =
      _enablePatternTrick ? checkUsePatternTrick::checkUsePatternTrick(&pq)
                          : std::nullopt;

  // Do GROUP BY if one of the following applies:
  // 1. There is an explicit group by
  // 2. The pattern trick is applied
  // 3. There is an alias with an aggregate expression
  // TODO<joka921> Non-aggretating aliases (for example (?x AS ?y)) are
  // currently not handled properly. When fixing this you have to distinguish
  // the following two cases:
  // 1. Mix of aggregating and non-aggregating aliases without GROUP BY.
  // 2. Only non-aggretating aliases without GROUP BY.
  // Note: When a GROUP BY is present, then all aliases have to be aggregating,
  // this is handled correctly in all cases.
  bool doGroupBy = pq.isAggregatingQuery() || patternTrickTuple.has_value();

  // Set TEXTLIMIT
  textLimit_ = pq._limitOffset.textLimit_;

  // Optimize the graph pattern tree
  SubtreePlanMatrix plans{allocator()};
  plans.push_back(optimize(&pq._rootGraphPattern));
  checkCancellation();

  // Add the query level modifications

  // GROUP BY (Either the pattern trick or a "normal" GROUP BY)
  if (patternTrickTuple.has_value()) {
    plans.emplace_back(
        getPatternTrickRow(pq.getAliases(), plans, patternTrickTuple.value()));
  } else if (doGroupBy) {
    plans.emplace_back(getGroupByRow(pq, plans));
  }
  checkCancellation();

  // HAVING
  if (!pq._havingClauses.empty()) {
    plans.emplace_back(getHavingRow(pq, plans));
    checkCancellation();
  }

  // Apply trailing `VALUES` clause of a query with `GROUP BY` (without
  // `GROUP BY`, it is part of the root graph pattern). As in the SPARQL 1.1
  // spec (sec. 18.2.4.3), this happens after `GROUP BY` and `HAVING`, but
  // before `DISTINCT` and `ORDER BY`. Then compute the aliases that use its
  // variables.
  auto& postValues = pq.postQueryValuesClause_;
  if (postValues.has_value()) {
    plans.emplace_back(applyPostQueryValues(postValues.value(), plans.back()));
    checkCancellation();
  }
  for (const auto& bind : pq.postQueryValuesBinds_) {
    SubtreePlanVec row{allocator()};
    for (const auto& plan : plans.back()) {
      row.push_back(makeSubtreePlan<Bind>(_qec, plan._qet, bind));
    }
    plans.push_back(std::move(row));
    checkCancellation();
  }

  // DISTINCT
  if (pq.hasSelectClause()) {
    const auto& selectClause = pq.selectClause();
    if (selectClause.distinct_) {
      plans.emplace_back(getDistinctRow(selectClause, plans));
      checkCancellation();
    }
  }

  // ORDER BY
  if (!pq._orderBy.empty()) {
    // If there is an order by clause, add another row to the table and
    // just add an order by / sort to every previous result if needed.
    // If the ordering is perfect already, just copy the plan.
    plans.emplace_back(getOrderByRow(pq, plans));
    checkCancellation();
  }

  // The rows above (GROUP BY, HAVING, VALUES, DISTINCT, ORDER BY) add the same
  // operation to every plan of the previous row, so plans that differed only
  // in their sort order become indistinguishable (for example, every plan of
  // a `SELECT DISTINCT` subquery ends in the same `Sort` + `Distinct`). The
  // rows of the dynamic programming keep only the cheapest plan per pruning
  // key, and so should the last row: for a subquery or a group, all its plans
  // become candidates of the outer planning, where every pair of plans of
  // two children is tried, so duplicates multiply the planning time there.
  if (plans.size() > 1) {
    pruneByPruningKey(plans.back());
  }

  // Now find the cheapest execution plan and store that as the optimal
  // plan for this graph pattern.
  SubtreePlanVec& lastRow = plans.back();

  for (auto& plan : lastRow) {
    // For subqueries the limit has already been applied, for the root query the
    // exporter will apply LIMIT and OFFSET if `handlesLimitOffset()` returns
    // `NONE` for the `Operation`. Check the documentation of
    // `ExportQueryExecutionTrees::compensateForLimitOffsetClause` to see how
    // this is handled in the exporter.
    if (plan._qet->handlesLimitOffset() != LimitOffsetHandling::NONE &&
        !isSubquery) {
      plan._qet->applyLimitOffset(pq._limitOffset, false);
    }
  }

  AD_CONTRACT_CHECK(!lastRow.empty());
  AD_CORRECTNESS_CHECK(!pq._rootGraphPattern._optional,
                       "The root graph pattern of a query is never OPTIONAL, "
                       "only the children of an OPTIONAL clause are");

  checkCancellation();

  for (const auto& warning : pq.warnings()) {
    warnings_.push_back(warning);
  }
  return lastRow;
}

// _____________________________________________________________________________
std::shared_ptr<QueryExecutionTree> QueryPlanner::createExecutionTree(
    ParsedQuery& pq, bool isSubquery) {
  try {
    auto lastRow = createExecutionTrees(pq, isSubquery);
    auto minInd = findCheapestExecutionTree(lastRow);
    AD_LOG_DEBUG << "Done creating execution plan" << std::endl;
    auto result = std::move(lastRow[minInd]._qet);
    auto& rootOperation = *result->getRootOperation();
    // Collect all the warnings and pass them to the created tree such that
    // they become visible to the user once the query is executed.
    for (const auto& warning : warnings_) {
      rootOperation.addWarning(warning);
    }
    warnings_.clear();
    return result;
  } catch (ad_utility::CancellationException& e) {
    e.setOperation("Query planning");
    throw;
  }
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::optimize(
    ParsedQuery::GraphPattern* rootPattern,
    const std::optional<ad_utility::HashSet<Variable>>&
        variablesOfLeftSideOfOptional) {
  // Split each FILTER with a conjunct that is a fact (e.g. a maximum
  // distance, also one given by a `VALUES` or `BIND` clause of the group) into
  // its conjuncts, so that the fact can be rewritten on its own (e.g. to a
  // `SpatialJoin`).
  rewriteFiltersWithFacts(
      rootPattern->_filters,
      filterFacts::collectDefinitions(rootPattern->_graphPatterns));
  QueryPlanner::GraphPatternPlanner optimizer{*this, rootPattern};
  for (auto& child : rootPattern->_graphPatterns) {
    child.visit([&optimizer](auto& arg) {
      return optimizer.graphPatternOperationVisitor(arg);
    });
    checkCancellation();
  }
  // one last pass in case the last one was not an optional
  // if the last child was not an optional clause we still have unjoined
  // candidates. Do one last pass over them.
  optimizer.optimizeCommutatively();
  auto& candidatePlans = optimizer.candidatePlans_;
  AD_CORRECTNESS_CHECK(
      candidatePlans.size() == 1,
      "optimizeCommutatively always leaves exactly one row of candidates");

  // If there are no candidates, use the neutral element (the graph pattern is
  // an empty group or consists only of a MINUS clause, which has no effect).
  // The neutral element can potentially still get filtered out.
  if (candidatePlans[0].empty()) {
    candidatePlans[0] =
        singlePlanVec(makeSubtreePlan<NeutralElementOperation>(_qec));
  }

  // Apply the filters and text limits that have not been applied yet (the last
  // join might have been an OPTIONAL join that introduced new variables).
  applyRemainingFilters(candidatePlans[0], optimizer.filtersAndSubst_,
                        variablesOfLeftSideOfOptional);
  applyTextLimitsIfPossible(
      candidatePlans[0],
      TextLimitVec{rootPattern->textLimits_.begin(),
                   rootPattern->textLimits_.end(), allocator()},
      true);
  checkCancellation();
  return candidatePlans[0];
}

// _____________________________________________________________________________
void QueryPlanner::applyRemainingFilters(
    SubtreePlanVec& plans, const FiltersAndOptionalSubstitutes& filters,
    const std::optional<ad_utility::HashSet<Variable>>&
        variablesOfLeftSideOfOptional) const {
  // The FILTERs that are the condition of an OPTIONAL are not applied to its
  // group, but stored in the plans, because they have to be evaluated on the
  // joined rows.
  uint64_t idsOfConditionFilters = 0;
  if (variablesOfLeftSideOfOptional.has_value()) {
    AD_CORRECTNESS_CHECK(!plans.empty());
    const auto& variablesOfLeftSide = variablesOfLeftSideOfOptional.value();
    // Whether a FILTER is part of the condition only depends on the group and
    // not on the plan, because all plans compute the same result. This is
    // checked in expensive builds.
    idsOfConditionFilters = getIdsOfOptionalJoinConditionFilters(
        plans.front(), filters, variablesOfLeftSide);
    AD_EXPENSIVE_CHECK(ql::ranges::all_of(plans, [&](const SubtreePlan& plan) {
      return getIdsOfOptionalJoinConditionFilters(
                 plan, filters, variablesOfLeftSide) == idsOfConditionFilters;
    }));

    // Store the FILTERs of the condition in each plan, except for those that
    // are already part of the plan.
    //
    // NOTE: A FILTER of the condition can already be part of a plan if
    // `applyFiltersIfPossible` has replaced it by a `SpatialJoin`. Such a plan
    // doesn't get the FILTER as part of its condition, and it evaluates the
    // FILTER on the content of the group, like before the condition was
    // determined. The other plans evaluate it on the joined rows, so the result
    // may depend on the chosen plan. Therefore, such a plan gets a warning,
    // which only reaches the user if this plan is chosen.
    //
    // If the runtime parameter `optional-join-condition-enabled` is not set and
    // such a plan is chosen, the user also gets the warning from
    // `applyOptionalJoinConditionToGroup` for the condition of the other plans.
    // It names the parameter, although the parameter doesn't change how this
    // plan evaluates the FILTER.
    //
    // This only happens if the variable of the left side occurs in the group,
    // but might be UNDEF there (for example, from `VALUES ?y { <a> UNDEF }`).
    // The substitute is added as soon as one of the variables of the FILTER is
    // bound, but it is only completed by a join with a plan that binds the
    // other one, and plans with an incomplete `SpatialJoin` never reach the
    // final row of the dynamic programming.
    //
    // TODO<ninofrey> Don't replace a FILTER that uses a variable of the left
    // side which might be UNDEF in the group by a `SpatialJoin`, so that all
    // plans evaluate it on the joined rows.
    for (auto& plan : plans) {
      std::vector<sparqlExpression::SparqlExpressionPimpl> conditionFilters;
      for (const auto& [i, filterAndSubst] :
           ::ranges::views::enumerate(filters)) {
        if (((idsOfConditionFilters >> i) & 1) == 0) {
          continue;
        }
        const auto& expression = filterAndSubst.filter_.expression_;
        if (((plan._idsOfIncludedFilters >> i) & 1) == 0) {
          conditionFilters.push_back(expression);
        } else {
          plan._qet->getRootOperation()->addWarning(
              qlever::queryPlanner::getOptionalJoinConditionWarning(
                  expression, variablesOfLeftSide, makeIsAlwaysDefined(plan),
                  qlever::queryPlanner::ConditionInGroupReason::SpatialJoin));
        }
      }
      if (!conditionFilters.empty()) {
        plan.optionalJoinCondition_ =
            sparqlExpression::SparqlExpressionPimpl::makeConjunction(
                conditionFilters);
      }
    }
  }
  applyFiltersIfPossible<FilterMode::ApplyAllFiltersAndReplaceUnfiltered>(
      plans, filters, idsOfConditionFilters);
}

// _____________________________________________________________________________
uint64_t QueryPlanner::getIdsOfOptionalJoinConditionFilters(
    const SubtreePlan& plan, const FiltersAndOptionalSubstitutes& filters,
    const ad_utility::HashSet<Variable>& variablesOfLeftSideOfOptional) const {
  auto isAlwaysDefined = makeIsAlwaysDefined(plan);
  // All FILTERs are checked, also those that have been applied before, see
  // the NOTE in `applyRemainingFilters`. The only exception are the FILTERs
  // that are only for a rewrite (they are never applied themselves, so they
  // are never part of the condition).
  uint64_t ids = 0;
  for (const auto& [i, filterAndSubst] : ::ranges::views::enumerate(filters)) {
    if (!filterAndSubst.filter_.isOnlyForRewrite_ &&
        qlever::queryPlanner::isPartOfOptionalJoinCondition(
            filterAndSubst.filter_.expression_, variablesOfLeftSideOfOptional,
            isAlwaysDefined)) {
      ids |= uint64_t{1} << i;
    }
  }
  return ids;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::getDistinctRow(
    const p::SelectClause& selectClause, const SubtreePlanMatrix& dpTab) const {
  const SubtreePlanVec& previous = dpTab[dpTab.size() - 1];
  SubtreePlanVec added{allocator()};
  added.reserve(previous.size());
  for (const auto& parent : previous) {
    qlm::vector<ColumnIndex> keepIndices{allocator()};
    ad_utility::HashSet<ColumnIndex> indDone;
    const auto& colMap = parent._qet->getVariableColumns();
    for (const auto& var : selectClause.getSelectedVariables()) {
      // There used to be a special treatment for `?ql_textscore_` variables
      // which was considered a bug.
      if (auto it = colMap.find(var); it != colMap.end()) {
        auto ind = it->second.columnIndex_;
        if (indDone.count(ind) == 0) {
          keepIndices.push_back(ind);
          indDone.insert(ind);
        }
      }
    }
    added.push_back(SubtreePlan{
        QueryExecutionTree::createDistinctTree(parent._qet, keepIndices)});
  }
  return added;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::getPatternTrickRow(
    ql::span<const Alias> aliases, const SubtreePlanMatrix& dpTab,
    const checkUsePatternTrick::PatternTrickTuple& patternTrickTuple) {
  AD_CORRECTNESS_CHECK(!dpTab.empty());
  const SubtreePlanVec& previous = dpTab.back();

  SubtreePlanVec added{allocator()};

  Variable predicateVariable = patternTrickTuple.predicate_;
  Variable countVariable =
      aliases.empty() ? generateUniqueVarName() : aliases[0]._target;
  // Pattern tricks always contain at least one triple, otherwise something
  // has gone wrong inside the `CheckUsePatternTrick` module.
  AD_CORRECTNESS_CHECK(!previous.empty());
  added.reserve(previous.size());
  for (const auto& parent : previous) {
    // Determine the column containing the subjects for which we are
    // interested in their predicates.
    // TODO<joka921> Move this lookup from subjects to columns
    // into the `CountAvailablePredicates` class where it belongs
    auto subjectColumn =
        parent._qet->getVariableColumn(patternTrickTuple.subject_);
    added.push_back(makeSubtreePlan<CountAvailablePredicates>(
        _qec, parent._qet, subjectColumn, predicateVariable, countVariable));
  }
  return added;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::getHavingRow(
    const ParsedQuery& pq, const SubtreePlanMatrix& dpTab) const {
  const SubtreePlanVec& previous = dpTab[dpTab.size() - 1];
  SubtreePlanVec added{allocator()};
  added.reserve(previous.size());
  for (const auto& parent : previous) {
    SubtreePlan filtered = parent;
    for (const SparqlFilter& filter : pq._havingClauses) {
      filtered =
          makeSubtreePlan<Filter>(_qec, filtered._qet, filter.expression_);
    }
    added.push_back(std::move(filtered));
  }
  return added;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::applyPostQueryValues(
    const parsedQuery::Values& values,
    const SubtreePlanVec& currentPlans) const {
  SubtreePlanVec result{allocator()};

  auto valuesPlan = makeSubtreePlan<::Values>(_qec, values._inlineValues);
  for (auto& plan : currentPlans) {
    ql::ranges::move(createJoinCandidatesAllowEmpty(
                         plan, valuesPlan, getJoinColumns(plan, valuesPlan)),
                     std::back_inserter(result));
  }
  return result;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::getGroupByRow(
    const ParsedQuery& pq, const SubtreePlanMatrix& dpTab) const {
  const SubtreePlanVec& previous = dpTab[dpTab.size() - 1];
  SubtreePlanVec added{allocator()};
  added.reserve(previous.size());
  const auto& aliases = pq.getAliases();
  for (auto& parent : previous) {
    // Inside a `GRAPH ?var {....}` clause,  a `GROUP BY` must implicitly (also)
    // group by the graph variable.
    // TODO<vrbommireddy> Remove the conversions to `std::vector` when the
    // constructor of `GroupBy` takes `qlm::vector`s.
    std::vector<Variable> groupVariables(pq._groupByVariables.begin(),
                                         pq._groupByVariables.end());
    if (activeGraphVariable_.has_value()) {
      AD_CORRECTNESS_CHECK(
          !ad_utility::contains(groupVariables, activeGraphVariable_.value()),
          "Graph variable used inside the GRAPH clause, this "
          "should have thrown an exception earlier");
      groupVariables.push_back(activeGraphVariable_.value());
    }
    // Create a group by operation to determine on which columns the input
    // needs to be sorted
    SubtreePlan groupByPlan = makeSubtreePlan<GroupBy>(
        _qec, groupVariables,
        std::vector<Alias>(aliases.begin(), aliases.end()), parent._qet);
    assignNodesFilterAndTextLimitIds(groupByPlan, parent);
    added.push_back(std::move(groupByPlan));
  }
  return added;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::getOrderByRow(
    const ParsedQuery& pq, const SubtreePlanMatrix& dpTab) const {
  const SubtreePlanVec& previous = dpTab[dpTab.size() - 1];
  SubtreePlanVec added{allocator()};
  added.reserve(previous.size());
  for (const auto& parent : previous) {
    std::vector<std::pair<ColumnIndex, bool>> sortIndices;
    // Collect the variables of the ORDER BY or INTERNAL SORT BY clause. Ignore
    // variables that are not visible in the query body (according to the
    // SPARQL standard, they are allowed but have no effect).
    for (auto& ord : pq._orderBy) {
      auto idx = parent._qet->getVariableColumnOrNullopt(ord.variable_);
      if (!idx.has_value()) {
        if (pq.orderByVariablesMustBeBound_) {
          throw InvalidSparqlQueryException(absl::StrCat(
              "Variable ", ord.variable_.name(),
              " is used in the ORDER BY clause of the subquery of a row number "
              "SERVICE, but is not bound, so the row numbers would not follow "
              "the requested order."));
        }
        continue;
      }
      sortIndices.emplace_back(idx.value(), ord.isDescending_);
    }

    // If none of these variables was bound, we can omit the whole ORDER BY
    // or INTERNAL SORT BY clause.
    if (sortIndices.empty()) {
      return previous;
    }

    auto plan = [this, &pq, &parent, &sortIndices]() -> SubtreePlan {
      if (pq._isInternalSort == IsInternalSort::True) {
        qlm::vector<ColumnIndex> sortColumns{allocator()};
        for (auto& [index, isDescending] : sortIndices) {
          AD_CONTRACT_CHECK(!isDescending);
          sortColumns.push_back(index);
        }
        // An explicit `INTERNAL SORT BY` requests the complete sorted result,
        // so we must not let the `Sort` propagate a `LIMIT`/`OFFSET` to its
        // subtree.
        return SubtreePlan{QueryExecutionTree::createSortedTree(
            parent._qet, sortColumns, true)};
      }
      AD_CONTRACT_CHECK(pq._isInternalSort == IsInternalSort::False);
      // Note: As the internal ordering is different from the semantic ordering
      // needed by `OrderBy`, we always have to instantiate the `OrderBy`
      // operation.
      return makeSubtreePlan<OrderBy>(_qec, parent._qet, sortIndices);
    }();
    assignNodesFilterAndTextLimitIds(plan, parent);
    added.push_back(std::move(plan));
  }
  return added;
}

// _____________________________________________________________________________
void QueryPlanner::addNodeToTripleGraph(const TripleGraph::Node& node,
                                        QueryPlanner::TripleGraph& tg) const {
  // TODO<joka921> This needs quite some refactoring: The IDs of the nodes have
  // to be ascending as an invariant, so we can store all the nodes in a
  // vector<unique_ptr> or even a plain vector.
  tg._nodeStorage.emplace_back(node);
  auto& addedNode = tg._nodeStorage.back();
  tg._nodeMap[addedNode.id_] = &addedNode;
  tg._adjLists.emplace_back(tg._adjLists.get_allocator());
  AD_CORRECTNESS_CHECK(tg._adjLists.size() == tg._nodeStorage.size());
  AD_CORRECTNESS_CHECK(tg._adjLists.size() == addedNode.id_ + 1);
  // Now add an edge between the added node and every node sharing a var.
  for (auto& addedNodevar : addedNode._variables) {
    for (size_t i = 0; i < addedNode.id_; ++i) {
      auto& otherNode = *tg._nodeMap[i];
      if (otherNode._variables.contains(addedNodevar)) {
        // There is an edge between *it->second and the node with id "id".
        tg._adjLists[addedNode.id_].push_back(otherNode.id_);
        tg._adjLists[otherNode.id_].push_back(addedNode.id_);
      }
    }
  }
}

// _____________________________________________________________________________
QueryPlanner::TripleGraph QueryPlanner::createTripleGraph(
    const p::BasicGraphPattern* pattern) const {
  TripleGraph tg{allocator()};
  size_t numNodesInTripleGraph = 0;
  // Adding a node takes time linear in the number of nodes so far, so reject
  // too many nodes before adding them all.
  auto countNode = [&numNodesInTripleGraph]() {
    if (++numNodesInTripleGraph > 64) {
      AD_THROW("At most 64 triples allowed at the moment.");
    }
  };
  ad_utility::HashMap<Variable, std::string> optTermForCvar;
  ad_utility::HashMap<Variable, std::vector<std::string>> potentialTermsForCvar;
  std::vector<const SparqlTriple*> entityTriples;
  // Add one or more nodes for each triple.
  for (auto& t : pattern->_triples) {
    if (t.getSimplePredicate() == CONTAINS_WORD_PREDICATE) {
      std::string buffer = t.o_.toString();
      std::string_view sv{buffer};
      // Add one node for each word
      for (const auto& term :
           absl::StrSplit(sv.substr(1, sv.size() - 2), ' ')) {
        std::string s{ad_utility::utf8ToLower(term)};
        potentialTermsForCvar[t.s_.getVariable()].push_back(s);
        if (activeGraphVariable_.has_value() ||
            activeDatasetClauses_.activeDefaultGraphs().has_value()) {
          AD_THROW(
              "contains-word is not allowed inside GRAPH clauses or in queries "
              "with FROM/FROM NAMED clauses.");
        }
        countNode();
        addNodeToTripleGraph(
            TripleGraph::Node{tg._nodeStorage.size(), t.s_.getVariable(), s, t},
            tg);
      }
    } else if (t.getSimplePredicate() == CONTAINS_ENTITY_PREDICATE) {
      entityTriples.push_back(&t);
    } else {
      countNode();
      addNodeToTripleGraph(
          TripleGraph::Node{tg._nodeStorage.size(), t, activeGraphVariable_},
          tg);
    }
  }
  for (const auto& [cvar, terms] : potentialTermsForCvar) {
    optTermForCvar[cvar] =
        terms[_qec->getIndex().getIndexOfBestSuitedElTerm(terms)];
  }
  for (const SparqlTriple* t : entityTriples) {
    Variable currentVar = t->s_.getVariable();
    if (!optTermForCvar.contains(currentVar)) {
      AD_THROW(
          "Missing ql:contains-word statement. A ql:contains-entity "
          "statement always also needs corresponding ql:contains-word "
          "statement.");
    }
    countNode();
    addNodeToTripleGraph(TripleGraph::Node(tg._nodeStorage.size(), currentVar,
                                           optTermForCvar[currentVar], *t),
                         tg);
  }
  return tg;
}

namespace {
// A `TriplePosition` is a function that takes a triple and returns a
// `TripleComponent`, typically the subject, predicate, or object of the triple,
// hence the name.
template <typename Function>
CPP_concept TriplePosition =
    ad_utility::InvocableWithExactReturnType<Function, TripleComponent&,
                                             SparqlTripleSimple&>;

// Create a `SparqlFilter` that corresponds to the expression
// `sameTerm(var1, var2)`. Used as a helper function below for a variable that
// occurs more than once in a triple pattern, so the filter has to match exactly
// the rows that a scan with the variable in both positions would match. The `=`
// of SPARQL compares values (for example, `1 = 1.0` is true), which is why
// `sameTerm` is used instead.
SparqlFilter createSameTermFilter(const Variable& var1, const Variable& var2,
                                  qlever::Allocator<Id> allocator) {
  std::string filterString =
      absl::StrCat("FILTER sameTerm(", var1.name(), ", ", var2.name(), ")");

  ad_utility::BlankNodeManager bn;
  static EncodedIriManager ev;
  auto result =
      sparqlParserHelpers::ParserAndVisitor{&bn, &ev, std::move(allocator),
                                            filterString}
          .parseTypesafe(&SparqlAutomaticParser::filterR)
          .resultOfParse_;

  // The `filter` rule never adds blank nodes.
  AD_CORRECTNESS_CHECK(bn.numBlocksUsed() == 0u);
  return result;
}

// Helper function for `handleRepeatedVariables` below. Replace a single
// position of the `scanTriple`, denoted by the `rewritePosition` by a new
// variable, and add a filter, that checks the old and the new value for
// equality.
constexpr auto rewriteSingle = CPP_template_lambda()(typename T)(
    T rewritePosition, SparqlTripleSimple& scanTriple, const auto& addFilter,
    const auto& generateUniqueVarName,
    const qlever::Allocator<Id>& allocator)(requires TriplePosition<T>) {
  Variable filterVar = generateUniqueVarName();
  auto& target = std::invoke(rewritePosition, scanTriple).getVariable();
  addFilter(createSameTermFilter(filterVar, target, allocator));
  target = filterVar;
};

// Replace the positions of the `triple` that are specified by the
// `rewritePositions` with a new variable, and add a filter, which checks the
// old and the new value for equality for each of these rewrites. Then also
// add an index scan for the rewritten triple.
constexpr auto handleRepeatedVariablesImpl =
    [](const auto& triple, auto& addIndexScan,
       const auto& generateUniqueVarName, const auto& addFilter,
       const qlever::Allocator<Id>& allocator,
       ql::span<const Permutation::Enum> permutations, auto... rewritePositions)
    -> CPP_ret(void)(
        requires(TriplePosition<decltype(rewritePositions)>&&...)) {
  auto scanTriple = triple;
  (..., rewriteSingle(rewritePositions, scanTriple, addFilter,
                      generateUniqueVarName, allocator));
  for (const auto& permutation : permutations) {
    addIndexScan(permutation, scanTriple);
  }
};

}  // namespace

// _____________________________________________________________________________
template <typename AddedIndexScanFunction>
void QueryPlanner::indexScanSingleVarCase(
    const SparqlTripleSimple& triple,
    const AddedIndexScanFunction& addIndexScan) const {
  using enum Permutation::Enum;

  if (triple.s_.isVariable()) {
    addIndexScan(POS);
  } else if (triple.p_.isVariable()) {
    addIndexScan(SOP);
  } else {
    addIndexScan(PSO);
  }
}

// _____________________________________________________________________________
template <typename AddedIndexScanFunction, typename AddedFilter>
void QueryPlanner::indexScanTwoVarsCase(
    const SparqlTripleSimple& triple,
    const AddedIndexScanFunction& addIndexScan, const AddedFilter& addFilter) {
  using enum Permutation::Enum;

  // Replace the position of the `triple` that is specified by the
  // `rewritePosition` with a new variable, and add a filter, that checks the
  // old and the new value for equality for this rewrite. Then also
  // add an index scan for the rewritten triple.
  auto generate = [this]() { return generateUniqueVarName(); };
  auto handleRepeatedVariables =
      [this, &triple, &addIndexScan, &addFilter, &generate](
          ql::span<const Permutation::Enum> permutations,
          auto... rewritePositions)
      -> CPP_ret(void)(
          requires(TriplePosition<decltype(rewritePositions)>&&...)) {
    return handleRepeatedVariablesImpl(triple, addIndexScan, generate,
                                       addFilter, allocator(), permutations,
                                       rewritePositions...);
  };

  const auto& [s, p, o, _] = triple;

  using Tr = SparqlTripleSimple;

  if (!s.isVariable()) {
    if (p == o) {
      handleRepeatedVariables({{SPO}}, &Tr::o_);
    } else {
      addIndexScan(SPO);
      addIndexScan(SOP);
    }
  } else if (!p.isVariable()) {
    if (s == o) {
      handleRepeatedVariables({{PSO}}, &Tr::o_);
    } else {
      addIndexScan(PSO);
      addIndexScan(POS);
    }
  } else {
    AD_CORRECTNESS_CHECK(!o.isVariable());
    if (s == p) {
      handleRepeatedVariables({{OPS}}, &Tr::s_);
    } else {
      addIndexScan(OSP);
      addIndexScan(OPS);
    }
  }
}

// _____________________________________________________________________________
template <typename AddedIndexScanFunction, typename AddedFilter>
void QueryPlanner::indexScanThreeVarsCase(
    const SparqlTripleSimple& triple,
    const AddedIndexScanFunction& addIndexScan, const AddedFilter& addFilter) {
  using enum Permutation::Enum;
  auto generate = [this]() { return generateUniqueVarName(); };

  // Replace the position of the `triple` that is specified by the
  // `rewritePosition` with a new variable, and add a filter, that checks the
  // old and the new value for equality for this rewrite. Then also
  // add an index scan for the rewritten triple.
  auto handleRepeatedVariables =
      [this, &triple, &addIndexScan, &addFilter, &generate](
          ql::span<const Permutation::Enum> permutations,
          auto... rewritePositions)
      -> CPP_ret(void)(
          requires(TriplePosition<decltype(rewritePositions)>&&...)) {
    return handleRepeatedVariablesImpl(triple, addIndexScan, generate,
                                       addFilter, allocator(), permutations,
                                       rewritePositions...);
  };

  using Tr = SparqlTripleSimple;
  const auto& [s, p, o, _] = triple;

  if (s == o) {
    if (s == p) {
      handleRepeatedVariables({{PSO}}, &Tr::o_, &Tr::s_);
    } else {
      handleRepeatedVariables({{POS, OPS}}, &Tr::s_);
    }
  } else if (s == p) {
    handleRepeatedVariables({{OPS, POS}}, &Tr::s_);
  } else if (o == p) {
    handleRepeatedVariables({{PSO, SPO}}, &Tr::o_);
  } else {
    // Three distinct variables
    // Add plans for all six permutations.
    addIndexScan(OPS);
    addIndexScan(OSP);
    addIndexScan(PSO);
    addIndexScan(POS);
    addIndexScan(SPO);
    addIndexScan(SOP);
  }
}

// _____________________________________________________________________________
template <typename AddedIndexScanFunction, typename AddFilter>
void QueryPlanner::seedFromOrdinaryTriple(
    const TripleGraph::Node& node, const AddedIndexScanFunction& addIndexScan,
    const AddFilter& addFilter) {
  auto triple = node.triple_.getSimple();
  const size_t numVars = static_cast<size_t>(triple.s_.isVariable()) +
                         static_cast<size_t>(triple.p_.isVariable()) +
                         static_cast<size_t>(triple.o_.isVariable());
  // Of the scans that would be used if all permutations were loaded, add those
  // whose permutation is loaded. If there is none, fall back to
  // `seedWithoutSuitablePermutation`.
  //
  // NOTE 1: If no permutation is loaded at all (for example, for an index that
  // was loaded from a blob), all the scans are added. The creation of the
  // first one then throws an exception that names the missing permutation.
  //
  // NOTE 2: The filters that these scans require only depend on the triple,
  // not on the permutation. They are only recorded here and added below,
  // because they are not needed for the fallback.
  const auto& index = _qec->getIndex();
  bool noPermutationIsLoaded = index.loadedPermutations().empty();
  bool anyScanWasAdded = false;
  std::vector<SparqlFilter> filters;
  auto recordScan =
      [&index, noPermutationIsLoaded, &anyScanWasAdded, &addIndexScan](
          Permutation::Enum permutation,
          std::optional<SparqlTripleSimple> scanTriple = std::nullopt) {
        if (noPermutationIsLoaded || index.hasPermutation(permutation)) {
          addIndexScan(permutation, std::move(scanTriple));
          anyScanWasAdded = true;
        }
      };
  auto recordFilter = [&filters](SparqlFilter filter) {
    filters.push_back(std::move(filter));
  };
  if (numVars == 0) {
    // We could read this from any of the permutations.
    recordScan(Permutation::Enum::PSO);
  } else if (numVars == 1) {
    indexScanSingleVarCase(triple, recordScan);
  } else if (numVars == 2) {
    indexScanTwoVarsCase(triple, recordScan, recordFilter);
  } else {
    AD_CORRECTNESS_CHECK(numVars == 3);
    indexScanThreeVarsCase(triple, recordScan, recordFilter);
  }

  if (!anyScanWasAdded) {
    // The recorded `filters` are deliberately dropped: they check the equality
    // of repeated variables, and `seedWithoutSuitablePermutation` adds its own
    // filter for each repeated variable.
    seedWithoutSuitablePermutation(triple, addIndexScan, addFilter);
    return;
  }
  for (auto& filter : filters) {
    addFilter(std::move(filter));
  }
}

// _____________________________________________________________________________
template <typename AddedIndexScanFunction, typename AddFilter>
void QueryPlanner::seedWithoutSuitablePermutation(
    const SparqlTripleSimple& triple,
    const AddedIndexScanFunction& addIndexScan, const AddFilter& addFilter) {
  auto scanTriple = triple;
  std::array<TripleComponent*, 3> components{&scanTriple.s_, &scanTriple.p_,
                                             &scanTriple.o_};

  auto [best, prefixLength] = choosePermutationForFallback(
      triple, _qec->getIndex().loadedPermutations());
  auto keyOrder = Permutation::toKeyOrder(best);
  const auto& keys = keyOrder.keys();

  // Replace each fixed column after the prefix and each repeated occurrence of
  // a variable by a new variable, and add a filter that checks for the
  // equality with the original value.
  ad_utility::HashSet<Variable> seenVariables;
  for (size_t i = prefixLength; i < 3; ++i) {
    TripleComponent& component = *components.at(keys.at(i));
    bool isNewVariable = component.isVariable() &&
                         seenVariables.insert(component.getVariable()).second;
    if (isNewVariable) {
      continue;
    }
    Variable newVariable = generateUniqueVarName();
    addFilter(component.isVariable()
                  ? createSameTermFilter(newVariable, component.getVariable(),
                                         allocator())
                  : createSameTermFilterWithConstant(newVariable, component));
    component = std::move(newVariable);
  }
  warnings_.push_back(absl::StrCat(
      "None of the loaded permutations is suitable for the triple pattern ",
      triple.s_.toString(), " ", triple.p_.toString(), " ",
      triple.o_.toString(), ", it is therefore evaluated by a scan of the ",
      Permutation::toString(best),
      " permutation followed by a FILTER, which can be very slow. To make "
      "this efficient, build and load an index with a permutation that starts "
      "with the fixed positions of this triple pattern"));
  addIndexScan(best, std::move(scanTriple));
}

// _____________________________________________________________________________
auto QueryPlanner::choosePermutationForFallback(
    const SparqlTripleSimple& triple,
    ql::span<const Permutation::Enum> permutations)
    -> PermutationAndPrefixLength {
  std::array<const TripleComponent*, 3> components{&triple.s_, &triple.p_,
                                                   &triple.o_};
  auto numFixedPrefixColumns = [&components](Permutation::Enum permutation) {
    auto keyOrder = Permutation::toKeyOrder(permutation);
    const auto& keys = keyOrder.keys();
    size_t result = 0;
    while (result < 3 && !components.at(keys.at(result))->isVariable()) {
      ++result;
    }
    return result;
  };
  AD_CORRECTNESS_CHECK(!permutations.empty());
  auto best = *ql::ranges::max_element(permutations, std::less{},
                                       numFixedPrefixColumns);
  return {best, numFixedPrefixColumns(best)};
}

// _____________________________________________________________________________
SparqlFilter QueryPlanner::createSameTermFilterWithConstant(
    const Variable& variable, const TripleComponent& constant) const {
  using namespace sparqlExpression;
  auto variableExpression = std::make_unique<VariableExpression>(variable);
  auto constantExpression = makeExpressionFromTripleComponent(
      constant, &_qec->getIndex().encodedIriManager());
  // The filter has to match exactly the rows that the index scan would match
  // if the `constant` was a fixed column, so `sameTerm` is used and not `=`,
  // which compares the values of terms (for example, the integer `1` is equal
  // to the decimal `1.0`, and `true` is equal to `"1"^^xsd:boolean`).
  return SparqlFilter{SparqlExpressionPimpl{
      std::shared_ptr<SparqlExpression>{makeSameTermExpression(
          std::move(variableExpression), std::move(constantExpression))},
      absl::StrCat("sameTerm(", variable.name(), ", ", constant.toString(),
                   ")")}};
}

// _____________________________________________________________________________
auto QueryPlanner::seedWithScansAndText(
    const QueryPlanner::TripleGraph& tg, const SubtreePlanMatrix& children,
    TextLimitMap& textLimits) -> PlansAndFilters {
  PlansAndFilters result{SubtreePlanVec{allocator()}, {{}, allocator()}};
  SubtreePlanVec& seeds = result.plans_;
  // add all child plans as seeds
  uint64_t idShift = tg._nodeMap.size();
  for (const auto& vec : children) {
    AD_CONTRACT_CHECK(
        idShift < 64,
        absl::StrCat("Group graph pattern too large: QLever currently supports "
                     "at most 64 elements (like triples), but found ",
                     idShift));
    for (const SubtreePlan& plan : vec) {
      SubtreePlan newIdPlan = plan;
      // give the plan a unique id bit
      newIdPlan._idsOfIncludedNodes = uint64_t(1) << idShift;

      // Helper to check if the query execution tree of the plan holds a given
      // operation type as its root
      auto is = [&](auto ti) {
        using T = typename decltype(ti)::type;
        return dynamic_cast<const T*>(
                   newIdPlan._qet->getRootOperation().get()) != nullptr;
      };

      // Either the _idsOfIncludedFilters and idsOfIncludedTextLimits_ of the
      // plan are all `0`, or the plan is either a MINUS, OPTIONAL, or BIND or
      // BIND substitute (for which we have special handling).
      using namespace ad_utility::use_type_identity;
      AD_CORRECTNESS_CHECK(
          (newIdPlan._idsOfIncludedFilters == 0 &&
           newIdPlan.idsOfIncludedTextLimits_ == 0 &&
           newIdPlan.idsOfPartiallyAppliedFilters_ == 0) ||
              is(ti<Bind>) || newIdPlan.containsBindSubstitute_ ||
              is(ti<OptionalJoin>) || is(ti<Minus>),
          "Bit map _idsOfIncludedFilters or idsOfIncludedTextLimits_ illegal");

      seeds.emplace_back(newIdPlan);
    }
    idShift++;
    checkCancellation();
  }

  for (size_t i = 0; i < tg._nodeMap.size(); ++i) {
    checkCancellation();
    const TripleGraph::Node& node = *tg._nodeMap.find(i)->second;

    auto pushPlan = [&seeds, i](SubtreePlan plan) {
      plan._idsOfIncludedNodes = (uint64_t(1) << i);
      seeds.push_back(std::move(plan));
    };

    using enum Permutation::Enum;

    if (node.isTextNode()) {
      seeds.push_back(getTextLeafPlan(node, textLimits));
      continue;
    }

    // Backward compatibility with spatial search predicates.
    // GCC's `-Wdangling-reference` cannot trace through `std::visit` to see
    // that the returned reference points into the variant, not the visitor.
    DISABLE_DANGLING_REFERENCE_WARNINGS
    const auto& input = std::visit(
        ad_utility::OverloadCallOperator{
            [](const PropertyPath& propertyPath) -> const std::string& {
              AD_CORRECTNESS_CHECK(propertyPath.isIri());
              return propertyPath.getIri().toStringRepresentation();
            },
            [](const Variable& var) -> const std::string& {
              return var.name();
            }},
        node.triple_.p_);
    GCC_REENABLE_WARNINGS
    if ((ql::starts_with(input, MAX_DIST_IN_METERS) ||
         ql::starts_with(input, NEAREST_NEIGHBORS)) &&
        ql::ends_with(input, '>')) {
      parsedQuery::SpatialQuery config{node.triple_};
      auto plan = makeSubtreePlan<SpatialJoin>(
          _qec, config.toSpatialJoinConfiguration(), std::nullopt,
          std::nullopt);
      if (ql::starts_with(input, NEAREST_NEIGHBORS)) {
        plan._qet->getRootOperation()->addWarning(absl::StrCat(
            "The special predicate <nearest-neighbors:...> is deprecated due "
            "to confusing semantics. Please upgrade your query to the new "
            "syntax 'SERVICE ",
            SPATIAL_SEARCH_IRI,
            " { ... }'. For more information, please see the QLever Docs "
            "(https://docs.qlever.dev/geosparql/)."));
      }
      pushPlan(plan);
      continue;
    }

    if (ql::starts_with(input, MATERIALIZED_VIEW_IRI_WITHOUT_CLOSING_BRACKET)) {
      parsedQuery::MaterializedViewQuery config{node.triple_};
      pushPlan(getMaterializedViewIndexScanPlan(config));
      continue;
    }

    if (input == HAS_PREDICATE_PREDICATE) {
      pushPlan(makeSubtreePlan<HasPredicateScan>(_qec, node.triple_));
      continue;
    }

    auto addFilter = [&filters = result.filters_](SparqlFilter filter) {
      filters.push_back(std::move(filter));
    };

    auto addIndexScan = [this, pushPlan, node,
                         relevantGraphs = getActiveGraphs(), &addFilter](
                            Permutation::Enum permutation,
                            std::optional<SparqlTripleSimple> optTriple =
                                std::nullopt) {
      if (!optTriple.has_value()) {
        optTriple = node.triple_.getSimple();
      }

      // We are inside a `GRAPH ?var {...}` clause, so all index scans have
      // to add the graph variable as an additional column.
      auto& triple = optTriple.value();
      auto& additionalColumns = triple.additionalScanColumns_;
      AD_CORRECTNESS_CHECK(!ad_utility::contains(
          additionalColumns | ql::views::keys, ADDITIONAL_COLUMN_GRAPH_ID));
      if (activeGraphVariable_.has_value()) {
        const auto& graphVariable = activeGraphVariable_.value();
        bool tripleContainsGraphVariable = triple.s_ == graphVariable ||
                                           triple.p_ == graphVariable ||
                                           triple.o_ == graphVariable;
        auto internalVariable = tripleContainsGraphVariable
                                    ? generateUniqueVarName()
                                    : graphVariable;
        // If the pattern contains the graph variable, make sure to apply a
        // proper filter.
        // TODO<joka921> This filter has to check that the graph and the
        // triple component are the same term, which is `sameTerm`, not `=`.
        // Use `sameTerm` once it is supported (see PR
        // ad-freiburg/qlever#3730).
        if (tripleContainsGraphVariable) {
          using namespace sparqlExpression;
          auto makeVarExpr = [](Variable variable) {
            return std::make_unique<VariableExpression>(std::move(variable));
          };
          addFilter(SparqlFilter{
              SparqlExpressionPimpl{_qec->makeShared<EqualExpression>(
                                        std::array<SparqlExpression::Ptr, 2>{
                                            makeVarExpr(graphVariable),
                                            makeVarExpr(internalVariable)}),
                                    absl::StrCat(graphVariable.name(), " = ",
                                                 internalVariable.name())}});
        }
        additionalColumns.emplace_back(ADDITIONAL_COLUMN_GRAPH_ID,
                                       std::move(internalVariable));
        checkCancellation();
      }

      auto actualPermutation = qlever::getPermutationForTriple(
          permutation, _qec->getIndex(), triple);

      pushPlan(makeSubtreePlan<IndexScan>(_qec, std::move(actualPermutation),
                                          _qec->locatedTriplesSharedState(),
                                          std::move(triple), relevantGraphs));
    };
    seedFromOrdinaryTriple(node, addIndexScan, addFilter);
  }

  // If there is no score variable, there is no ql:contains-entity for this text
  // variable, so we don't need a text limit and we can delete the object
  std::vector<Variable> toDelete;
  for (const auto& [textVar, textLimitMetaObject] : textLimits) {
    if (textLimitMetaObject.scoreVars_.empty()) {
      toDelete.push_back(textVar);
    }
  }
  for (const auto& var : toDelete) {
    textLimits.erase(var);
  }

  checkCancellation();
  return result;
}

// _____________________________________________________________________________
ParsedQuery::GraphPattern QueryPlanner::seedFromPropertyPath(
    const TripleComponent& left, const PropertyPath& path,
    const TripleComponent& right) {
  return path.handlePath<ParsedQuery::GraphPattern>(
      [this, &left, &right](const ad_utility::triple_component::Iri& iri) {
        return seedFromVarOrIri(left, iri, right);
      },
      [this, &left, &right](const std::vector<PropertyPath>& children,
                            PropertyPath::Modifier modifier) {
        using enum PropertyPath::Modifier;
        switch (modifier) {
          case ALTERNATIVE:
            return seedFromAlternative(left, children, right);
          case INVERSE:
            AD_CORRECTNESS_CHECK(children.size() == 1);
            return seedFromPropertyPath(right, children.at(0), left);
          case NEGATED:
            return seedFromNegated(left, children, right);
          case SEQUENCE:
            return seedFromSequence(left, children, right);
          default:      // LCOV_EXCL_LINE
            AD_FAIL();  // LCOV_EXCL_LINE
        }
      },
      [this, &left, &right](const PropertyPath& basePath, size_t min,
                            size_t max) {
        return seedFromTransitive(left, basePath, right, min, max);
      });
}

// _____________________________________________________________________________
ParsedQuery::GraphPattern QueryPlanner::seedFromSequence(
    const TripleComponent& left, const std::vector<PropertyPath>& paths,
    const TripleComponent& right) {
  AD_CORRECTNESS_CHECK(paths.size() > 1);

  ParsedQuery::GraphPattern joinPattern{allocator()};
  TripleComponent innerLeft = left;
  TripleComponent innerRight = generateUniqueVarName();
  for (size_t i = 0; i < paths.size(); i++) {
    const auto& child = paths[i];

    if (i == paths.size() - 1) {
      innerRight = right;
    }

    auto pattern = seedFromPropertyPath(innerLeft, child, innerRight);
    joinPattern._graphPatterns.insert(joinPattern._graphPatterns.end(),
                                      pattern._graphPatterns.begin(),
                                      pattern._graphPatterns.end());
    innerLeft = innerRight;
    innerRight = generateUniqueVarName();
  }

  return joinPattern;
}

// _____________________________________________________________________________
ParsedQuery::GraphPattern QueryPlanner::seedFromAlternative(
    const TripleComponent& left, const std::vector<PropertyPath>& paths,
    const TripleComponent& right) {
  AD_CONTRACT_CHECK(paths.size() > 1,
                    "Tried processing an alternative property path node with 0 "
                    "or 1 children.");

  std::vector<ParsedQuery::GraphPattern> childPlans;
  childPlans.reserve(paths.size());
  for (const auto& child : paths) {
    childPlans.push_back(seedFromPropertyPath(left, child, right));
  }
  return uniteGraphPatterns(std::move(childPlans));
}

// _____________________________________________________________________________
ParsedQuery::GraphPattern QueryPlanner::seedFromTransitive(
    const TripleComponent& left, const PropertyPath& path,
    const TripleComponent& right, size_t min, size_t max) {
  Variable innerLeft = generateUniqueVarName();
  Variable innerRight = generateUniqueVarName();
  ParsedQuery::GraphPattern childPlan =
      seedFromPropertyPath(innerLeft, path, innerRight);
  ParsedQuery::GraphPattern p{allocator()};
  p::TransPath transPath{left, right, innerLeft,           innerRight,
                         min,  max,   std::move(childPlan)};
  p._graphPatterns.emplace_back(std::move(transPath));
  return p;
}

namespace {
using std::string_view;
// Split the children of a property path into forward and inverse children.
std::pair<std::vector<string_view>, std::vector<string_view>> splitChildren(
    const std::vector<PropertyPath>& children) {
  std::vector<string_view> forwardIris;
  std::vector<string_view> inverseIris;
  for (const auto& child : children) {
    if (auto unwrapped = child.getChildOfInvertedPath()) {
      const PropertyPath& path = unwrapped.value();
      AD_CORRECTNESS_CHECK(path.isIri());
      inverseIris.emplace_back(path.getIri().toStringRepresentation());
    } else {
      AD_CORRECTNESS_CHECK(child.isIri());
      forwardIris.emplace_back(child.getIri().toStringRepresentation());
    }
  }
  return {std::move(forwardIris), std::move(inverseIris)};
}

// Create a `SparqlExpression` that represents the expression `iri != variable`.
std::unique_ptr<sparqlExpression::SparqlExpression> makeNotEqualExpression(
    const Variable& variable, std::string_view iri) {
  using namespace sparqlExpression;
  return std::make_unique<NotEqualExpression>(NotEqualExpression::Children{
      std::make_unique<IriExpression>(
          TripleComponent::Iri::fromStringRepresentation(std::string{iri})),
      std::make_unique<VariableExpression>(variable)});
}

// Appends a string to `os` that represents the expression `iri != variable`.
void appendNotEqualString(std::ostream& os, std::string_view iri,
                          const Variable& variable) {
  os << iri << " != " << variable.name();
}
}  // namespace

// _____________________________________________________________________________
ParsedQuery::GraphPattern QueryPlanner::seedFromNegated(
    const TripleComponent& left, const std::vector<PropertyPath>& paths,
    const TripleComponent& right) {
  AD_CORRECTNESS_CHECK(!paths.empty());
  const auto& [forwardIris, inverseIris] = splitChildren(paths);
  auto makeFilterPattern = [this](const TripleComponent& left,
                                  const TripleComponent& right,
                                  const std::vector<string_view>& iris) {
    using namespace sparqlExpression;
    Variable variable = generateUniqueVarName();
    ParsedQuery::GraphPattern pattern = seedFromVarOrIri(left, variable, right);
    std::ostringstream descriptor;
    auto expression = makeNotEqualExpression(variable, iris.at(0));
    appendNotEqualString(descriptor, iris.at(0), variable);
    // Combine subsequent iris with a logical AND.
    for (const auto& iri : ql::views::drop(iris, 1)) {
      expression = makeAndExpression(std::move(expression),
                                     makeNotEqualExpression(variable, iri));
      descriptor << " && ";
      appendNotEqualString(descriptor, iri, variable);
    }
    pattern._filters.push_back({SparqlExpressionPimpl{
        std::move(expression), std::move(descriptor).str()}});
    return pattern;
  };
  // If only one direction is negated, only return the pattern for that
  // direction. Only if both are given we apply a union.
  if (inverseIris.empty()) {
    return makeFilterPattern(left, right, forwardIris);
  }
  if (forwardIris.empty()) {
    return makeFilterPattern(right, left, inverseIris);
  }
  return uniteGraphPatterns({makeFilterPattern(left, right, forwardIris),
                             makeFilterPattern(right, left, inverseIris)});
}

// _____________________________________________________________________________
ParsedQuery::GraphPattern QueryPlanner::seedFromVarOrIri(
    const TripleComponent& left,
    const ad_utility::sparql_types::VarOrIri& varOrIri,
    const TripleComponent& right) {
  ParsedQuery::GraphPattern p{allocator()};
  p::BasicGraphPattern basic{{{}, allocator()}};
  basic._triples.emplace_back(
      left,
      std::visit(
          ad_utility::OverloadCallOperator{
              [](const Variable& variable)
                  -> ad_utility::sparql_types::VarOrPath { return variable; },
              [](const ad_utility::triple_component::Iri& iri)
                  -> ad_utility::sparql_types::VarOrPath {
                return PropertyPath::fromIri(iri);
              }},
          varOrIri),
      right);
  p._graphPatterns.emplace_back(std::move(basic));

  return p;
}

ParsedQuery::GraphPattern QueryPlanner::uniteGraphPatterns(
    std::vector<ParsedQuery::GraphPattern>&& patterns) {
  using GraphPattern = ParsedQuery::GraphPattern;
  // Build a tree of union operations
  auto p = GraphPattern{allocator()};
  p._graphPatterns.emplace_back(
      p::Union{std::move(patterns[0]), std::move(patterns[1])});

  for (size_t i = 2; i < patterns.size(); i++) {
    GraphPattern next{allocator()};
    next._graphPatterns.emplace_back(
        p::Union{std::move(p), std::move(patterns[i])});
    p = std::move(next);
  }
  return p;
}

// _____________________________________________________________________________
Variable QueryPlanner::generateUniqueVarName() {
  return Variable{absl::StrCat(QLEVER_INTERNAL_VARIABLE_QUERY_PLANNER_PREFIX,
                               _internalVarCount++)};
}

// _____________________________________________________________________________
SubtreePlan QueryPlanner::getTextLeafPlan(
    const QueryPlanner::TripleGraph::Node& node,
    TextLimitMap& textLimits) const {
  AD_CONTRACT_CHECK(node.wordPart_.has_value());
  std::string word = node.wordPart_.value();
  const auto& cvar = node.cvar_.value();
  if (!textLimits.contains(cvar)) {
    textLimits[cvar] = parsedQuery::TextLimitMetaObject{{}, {}, 0};
  }
  auto plan = [this, &node, &textLimits, &cvar, &word]() {
    if (node.triple_.getSimplePredicate() != CONTAINS_ENTITY_PREDICATE) {
      return makeSubtreePlan<TextIndexScanForWord>(_qec, cvar, word);
    }
    if (node._variables.size() == 2) {
      // TODO<joka921>: This is not nice, refactor the whole TripleGraph class
      // to make these checks more explicitly.
      Variable evar = *(node._variables.begin()) == cvar
                          ? *(++node._variables.begin())
                          : *(node._variables.begin());
      textLimits[cvar].entityVars_.push_back(evar);
      textLimits[cvar].scoreVars_.push_back(cvar.getEntityScoreVariable(evar));
      return makeSubtreePlan<TextIndexScanForEntity>(_qec, cvar, evar, word);
    }
    // Fixed entity case
    AD_CORRECTNESS_CHECK(node._variables.size() == 1);
    textLimits[cvar].scoreVars_.push_back(
        cvar.getEntityScoreVariable(node.triple_.o_.toString()));
    return makeSubtreePlan<TextIndexScanForEntity>(
        _qec, cvar, node.triple_.o_.toString(), word);
  }();
  textLimits[cvar].idsOfMustBeFinishedOperations_ |= (size_t(1) << node.id_);
  plan._idsOfIncludedNodes |= (size_t(1) << node.id_);
  return plan;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::merge(
    const SubtreePlanVec& a, const SubtreePlanVec& b,
    const QueryPlanner::TripleGraph& tg,
    const FiltersAndOptionalSubstitutes& filters) const {
  // TODO: Add the following features:
  // If a join is supposed to happen, always check if it happens between
  // a scan with a relatively large result size
  // esp. with an entire relation but also with something like is-a Person
  // If that is the case look at the size estimate for the other side,
  // if that is rather small, replace the join and scan by a combination.
  ad_utility::HashMap<std::string, SubtreePlanVec> candidates;
  // Find all pairs between a and b that are connected by an edge.
  AD_LOG_TRACE << "Considering joins that merge " << a.size() << " and "
               << b.size() << " plans...\n";
  for (const auto& ai : a) {
    for (const auto& bj : b) {
      auto newPlans = createJoinCandidates(ai, bj, tg);
      ql::ranges::move(createJoinsWithSubstitutes(ai, bj, filters),
                       std::back_inserter(newPlans));
      for (auto& plan : newPlans) {
        ++numCandidatePlans_;
        candidates
            .try_emplace(getPruningKey(plan, plan._qet->resultSortedOn()),
                         allocator())
            .first->second.emplace_back(std::move(plan));
        checkCancellation();
      }
    }
  }

  // Duplicates are removed if the same triples are touched,
  // the ordering is the same. Only the best is kept then.

  // Therefore we mapped plans and use contained triples + ordering var
  // as key.
  AD_LOG_TRACE << "Pruning...\n";
  SubtreePlanVec prunedPlans = keepCheapestPerKey(std::move(candidates));

  AD_LOG_TRACE << "Got " << prunedPlans.size() << " pruned plans from \n";
  return prunedPlans;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::keepCheapestPerKey(
    ad_utility::HashMap<std::string, SubtreePlanVec> candidatesByKey) const {
  SubtreePlanVec prunedPlans{allocator()};
  for (auto& [key, value] : candidatesByKey) {
    (void)key;  // silence unused warning
    size_t minIndex = findCheapestExecutionTree(value);
    prunedPlans.push_back(std::move(value[minIndex]));
    checkCancellation();
  }
  return prunedPlans;
}

// _____________________________________________________________________________
void QueryPlanner::pruneByPruningKey(SubtreePlanVec& row) const {
  if (row.size() <= 1) {
    return;
  }
  ad_utility::HashMap<std::string, SubtreePlanVec> candidatesByKey;
  for (auto& plan : row) {
    candidatesByKey
        .try_emplace(getPruningKey(plan, plan._qet->resultSortedOn()),
                     allocator())
        .first->second.push_back(std::move(plan));
  }
  row = keepCheapestPerKey(std::move(candidatesByKey));
}

// _____________________________________________________________________________
std::string QueryPlanner::TripleGraph::asString() const {
  std::ostringstream os;
  for (size_t i = 0; i < _adjLists.size(); ++i) {
    if (!_nodeMap.find(i)->second->cvar_.has_value()) {
      os << i << " " << _nodeMap.find(i)->second->triple_.asString() << " : (";
    } else {
      os << i << " {TextOP for "
         << _nodeMap.find(i)->second->cvar_.value().name() << ", wordPart: \""
         << _nodeMap.find(i)->second->wordPart_.value() << "\"} : (";
    }

    for (size_t j = 0; j < _adjLists[i].size(); ++j) {
      os << _adjLists[i][j];
      if (j < _adjLists[i].size() - 1) {
        os << ", ";
      }
    }
    os << ')';
    if (i < _adjLists.size() - 1) {
      os << '\n';
    }
  }
  return std::move(os).str();
}

// _____________________________________________________________________________
size_t SubtreePlan::getCostEstimate() const { return _qet->getCostEstimate(); }

// _____________________________________________________________________________
size_t SubtreePlan::getSizeEstimate() const { return _qet->getSizeEstimate(); }

// _____________________________________________________________________________
QueryPlanner::JoinColumns QueryPlanner::connected(
    const SubtreePlan& a, const SubtreePlan& b,
    boost::optional<const QueryPlanner::TripleGraph&> tg) const {
  // Check if there is overlap.
  // If so, don't consider them as properly connected.
  if ((a._idsOfIncludedNodes & b._idsOfIncludedNodes) != 0) {
    return JoinColumns{allocator()};
  }

  // If a substitute is contained, do not use the triple graph. This is because
  // a substitute might connect triples that are otherwise unconnected but the
  // connection is not part of the triple graph.
  if (!tg || a.containsFilterSubstitute_ || b.containsFilterSubstitute_) {
    return getJoinColumns(a, b);
  }

  auto scope = 1ULL << tg->_nodeMap.size();
  if (a._idsOfIncludedNodes >= scope || b._idsOfIncludedNodes >= scope) {
    return getJoinColumns(a, b);
  }

  for (size_t i = 0; i < tg->_nodeMap.size(); ++i) {
    if (((a._idsOfIncludedNodes >> i) & 1) == 0) {
      continue;
    }
    auto& connectedNodes = tg->_adjLists[i];
    for (auto targetNodeId : connectedNodes) {
      if ((((a._idsOfIncludedNodes >> targetNodeId) & 1) == 0) &&
          (((b._idsOfIncludedNodes >> targetNodeId) & 1) != 0)) {
        return getJoinColumns(a, b);
      }
    }
  }
  return JoinColumns{allocator()};
}

// _____________________________________________________________________________
QueryPlanner::JoinColumns QueryPlanner::getJoinColumns(const SubtreePlan& a,
                                                       const SubtreePlan& b) {
  AD_CORRECTNESS_CHECK(a._qet && b._qet);
  return QueryExecutionTree::getJoinColumns(*a._qet, *b._qet);
}

// _____________________________________________________________________________
std::string QueryPlanner::getPruningKey(
    const SubtreePlan& plan,
    const qlm::vector<ColumnIndex>& orderedOnColumns) const {
  // Get the ordered var
  std::ostringstream os;
  const auto& varCols = plan._qet->getVariableColumns();
  for (ColumnIndex orderedOnCol : orderedOnColumns) {
    for (const auto& [variable, columnIndexWithType] : varCols) {
      if (columnIndexWithType.columnIndex_ == orderedOnCol) {
        os << variable.name() << ", ";
        break;
      }
    }
  }

  os << ' ' << plan._idsOfIncludedNodes;
  os << " f: ";
  os << ' ' << plan._idsOfIncludedFilters;
  os << " t: ";
  os << ' ' << plan.idsOfIncludedTextLimits_;
  // A plan that is restricted to the rectangle of a filter computes a subset
  // of the rows of a plan that is not, so the two may only compete once the
  // filter is applied to both (then both compute the same rows, and the
  // restriction no longer matters).
  os << " p: ";
  os << ' '
     << (plan.idsOfPartiallyAppliedFilters_ & ~plan._idsOfIncludedFilters);
  os << " s: ";
  os << ' ' << plan.containsFilterSubstitute_;
  os << " b: ";
  os << ' ' << plan.containsBindSubstitute_;

  return std::move(os).str();
}

// _____________________________________________________________________________
template <QueryPlanner::FilterMode mode>
void QueryPlanner::applyFiltersIfPossible(
    SubtreePlanVec& row, const FiltersAndOptionalSubstitutes& filters,
    uint64_t idsOfFiltersToSkip) const {
  // For each plan in `row`, apply every filter that is not applied to it yet
  // and whose variables are all always defined in the plan (not just present,
  // see the NOTE at the check below). Whether the unfiltered plan is kept or
  // replaced depends on `mode`, see `FilterMode`.
  //
  // NOTE 1: In the `KeepUnfiltered` mode, the filtered plan is added as a
  // candidate next to the unfiltered one, because applying a filter later can
  // be cheaper (for example, when a join with a small result makes the large
  // side much smaller first). Each row must be passed to this function only
  // once, otherwise such candidates are added twice.
  //
  // NOTE 2: The `ApplyAllFiltersAndReplaceUnfiltered` mode applies all
  // remaining filters regardless of their variables. It is used for the final
  // plans of a group graph pattern, so that no filter is missed.

  // The new plans are collected first and added to `row` in one go at the
  // end, because adding them inside the loop would invalidate the iterators.
  SubtreePlanVec addedPlans{row.get_allocator()};
  for (auto& plan : row) {
    for (const auto& [i, filterAndSubst] :
         ::ranges::views::enumerate(filters)) {
      checkCancellation();
      if ((((plan._idsOfIncludedFilters | idsOfFiltersToSkip) >> i) & 1) != 0) {
        continue;
      }

      if constexpr (mode == FilterMode::KeepUnfiltered) {
        if (!filterAndSubst.filter_.expression_.getExistsExpressions()
                 .empty()) {
          // Speculatively applying a filter that contains `EXISTS` to every
          // candidate subplan multiplies the DP row (the unfiltered plans are
          // kept alongside) and wraps each candidate in the `ExistsJoin`s for
          // the filter's argument, which together make planning exponential
          // in the number of `FILTER (NOT) EXISTS` clauses in a group. Leave
          // such filters to the final `ReplaceUnfiltered*` passes, which
          // apply them exactly once per surviving plan.
          continue;
        }
      }

      // Attach only enforced substitutes to a single plan, because they are
      // complete as soon as `plan` is attached. The other substitutes connect
      // two plans and are applied by `merge`, see `createJoinsWithSubstitutes`
      // (or as a semi-join below, if `plan` already binds all their variables).
      constexpr bool modeAllowsSubstitutes =
          ad_utility::contains(std::array{FilterMode::KeepUnfiltered,
                                          FilterMode::SeedSubstitutesOnly},
                               mode);
      const bool allowSubstitutes =
          modeAllowsSubstitutes && filterAndSubst.forceSubstitution_;
      if (allowSubstitutes && filterAndSubst.hasSubstitute() &&
          (filterAndSubst.filter_.expression_.containedVariables().empty() ||
           ql::ranges::any_of(
               filterAndSubst.filter_.expression_.containedVariables(),
               [&plan](const auto& variable) {
                 return plan._qet->getRootOperation()->isVariableAlwaysDefined(
                     *variable);
               }))) {
        // Apply filter substitution
        auto jcs = getJoinColumns(filterAndSubst.substitute_.value(), plan);
        auto substPlans =
            createJoinCandidates(filterAndSubst.substitute_.value(), plan, jcs);
        for (auto& newPlan : substPlans) {
          mergeSubtreePlanIds(newPlan, newPlan, plan);
          newPlan.type = plan.type;
          newPlan.containsFilterSubstitute_ = true;
        }
        // In the `KeepUnfiltered` mode, keep `plan` and add the candidates,
        // also if we need to enforce substitution.
        //
        // NOTE: This way, `plan` can first be joined with other plans (for
        // example, a scan of all geometries with a small set of entities
        // before the `SpatialJoin` with a constant geometry). The final
        // `SeedSubstitutesOnly` pass applies an enforced substitute to every
        // plan that still lacks it.
        if constexpr (mode == FilterMode::KeepUnfiltered) {
          ql::ranges::move(substPlans, std::back_inserter(addedPlans));
          continue;
        }

        // Otherwise, replace `plan` with the first candidate.
        if (!substPlans.empty()) {
          plan = std::move(substPlans.front());
          substPlans.erase(substPlans.begin());
        }
        ql::ranges::move(substPlans, std::back_inserter(addedPlans));
        continue;
      }

      // A FILTER that is only for a rewrite is never applied itself.
      if (filterAndSubst.filter_.isOnlyForRewrite_) {
        continue;
      }

      constexpr bool applyAll =
          mode == FilterMode::ApplyAllFiltersAndReplaceUnfiltered;
      if constexpr (mode == FilterMode::SeedSubstitutesOnly) {
        continue;
      } else if constexpr (!applyAll) {
        if (filterAndSubst.forceSubstitution_) {
          // An enforced substitute must have already been replaced by now. Do
          // not generate a regular `FILTER` for it.
          continue;
        }
        // Apply a non-deterministic filter (e.g. `RAND() < 0.5`) only at the
        // end of the group graph pattern, so that it's evaluated per result
        // row.
        if (!filterAndSubst.filter_.expression_.isDeterministic()) {
          continue;
        }
      }
      // Apply the filter to `plan` only if all its variables are always
      // defined there, not just present (see
      // `Operation::areVariablesAlwaysDefined`).
      //
      // NOTE: A variable that might be UNDEF in `plan` (for example, from a
      // `VALUES` clause with `UNDEF`, a `UNION`, or an `OPTIONAL` in a
      // subquery) can still be bound by a later join. The filter has to see
      // the bound value, so it may only be applied after that join. This
      // happens at the latest at the end of the group graph pattern, in the
      // `ApplyAllFiltersAndReplaceUnfiltered` mode.
      bool isAlwaysDefined =
          plan._qet->getRootOperation()->areVariablesAlwaysDefined(
              filterAndSubst.filter_.expression_.containedVariables());
      if (applyAll || isAlwaysDefined) {
        // Apply this filter via its substitute if it cannot be evaluated
        // regularly (see `createSemiJoinWithSubstitute`), otherwise regularly.
        auto semiJoin = isAlwaysDefined
                            ? createSemiJoinWithSubstitute(plan, filterAndSubst)
                            : std::nullopt;
        bool isPrefiltered = ((plan.idsOfPrefilteredFilters_ >> i) & 1) != 0;
        SubtreePlan newPlan =
            semiJoin.has_value()
                ? std::move(semiJoin.value())
                : makeSubtreePlan<Filter>(_qec, plan._qet,
                                          filterAndSubst.filter_.expression_,
                                          !isPrefiltered);
        mergeSubtreePlanIds(newPlan, newPlan, plan);
        newPlan._idsOfIncludedFilters |= (size_t(1) << i);
        newPlan.type = plan.type;
        if constexpr (mode != FilterMode::KeepUnfiltered) {
          plan = std::move(newPlan);
        } else {
          addedPlans.push_back(std::move(newPlan));
        }
      }
    }
  }
  row.insert(row.end(), addedPlans.begin(), addedPlans.end());
}

// _____________________________________________________________________________
void QueryPlanner::applyTextLimitsIfPossible(SubtreePlanVec& row,
                                             const TextLimitVec& textLimits,
                                             bool replace) const {
  // Apply text limits if possible.
  // A text limit can be applied to a plan if:
  // 1) There is no text operation for the text record column left.
  // 2) The text limit has not already been applied to the plan.

  // Note: we are first collecting the newly added plans and then adding them
  // in one go. Changing `row` inside the loop would invalidate the iterators.
  if (!textLimit_.has_value()) {
    return;
  }
  SubtreePlanVec addedPlans{row.get_allocator()};
  for (auto& plan : row) {
    size_t i = 0;
    for (const auto& [textVar, textLimit] : textLimits) {
      if (((plan.idsOfIncludedTextLimits_ >> i) & 1) != 0) {
        // The text limit has already been applied to the plan.
        i++;
        continue;
      }
      if (((plan._idsOfIncludedNodes &
            textLimit.idsOfMustBeFinishedOperations_) ^
           textLimit.idsOfMustBeFinishedOperations_) != 0) {
        // There is still an operation that needs to be finished before this
        // text limit can be applied
        i++;
        continue;
      }
      // TODO<C++23> simplify using ranges::to
      auto getVarColumns = [&plan](const std::vector<Variable>& vars) {
        std::vector<ColumnIndex> result;
        for (const auto& var : vars) {
          result.push_back(plan._qet->getVariableColumn(var));
        }
        return result;
      };
      SubtreePlan newPlan = makeSubtreePlan<TextLimit>(
          _qec, textLimit_.value(), plan._qet,
          plan._qet.get()->getVariableColumn(textVar),
          getVarColumns(textLimit.entityVars_),
          getVarColumns(textLimit.scoreVars_));
      newPlan.idsOfIncludedTextLimits_ = plan.idsOfIncludedTextLimits_;
      newPlan.idsOfIncludedTextLimits_ |= (size_t(1) << i);
      newPlan._idsOfIncludedNodes = plan._idsOfIncludedNodes;
      newPlan.containsFilterSubstitute_ = plan.containsFilterSubstitute_;
      newPlan.containsBindSubstitute_ = plan.containsBindSubstitute_;
      newPlan.type = plan.type;
      i++;
      if (replace) {
        plan = std::move(newPlan);
      } else {
        addedPlans.push_back(std::move(newPlan));
      }
    }
  }
  row.insert(row.end(), addedPlans.begin(), addedPlans.end());
}

// _____________________________________________________________________________
size_t QueryPlanner::findUniqueNodeIds(const SubtreePlanVec& connectedComponent,
                                       bool allowReplacementPlans) {
  ad_utility::HashSet<uint64_t> uniqueNodeIds;
  auto nodeIds = connectedComponent |
                 ql::views::transform(&SubtreePlan::_idsOfIncludedNodes);
  // Check that all the `_idsOfIncludedNodes` are one-hot encodings of a single
  // value, i.e. they have exactly one bit set. If replacement plans are allowed
  // this constraint is not applicable.
  AD_CORRECTNESS_CHECK(allowReplacementPlans ||
                       ql::ranges::all_of(nodeIds, [](auto nodeId) {
                         return absl::popcount(nodeId) == 1;
                       }));
  ql::ranges::copy(nodeIds, std::inserter(uniqueNodeIds, uniqueNodeIds.end()));
  return uniqueNodeIds.size();
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::runDynamicProgrammingOnConnectedComponent(
    SubtreePlanVec connectedComponent,
    const FiltersAndOptionalSubstitutes& filters,
    const TextLimitVec& textLimits, const TripleGraph& tg,
    ReplacementPlans&& replacementPlans) const {
  SubtreePlanMatrix dpTab{allocator()};
  // find the unique number of nodes in the current connected component
  // (there might be duplicates because we already have multiple candidates
  // for each index scan with different permutations.
  dpTab.push_back(std::move(connectedComponent));
  size_t numSeeds = findUniqueNodeIds(dpTab.back(), false);

  for (size_t k = 2; k <= numSeeds; ++k) {
    AD_LOG_TRACE << "Producing plans that unite " << k << " triples."
                 << std::endl;
    applyFiltersIfPossible<FilterMode::KeepUnfiltered>(dpTab.back(), filters);
    applyTextLimitsIfPossible(dpTab.back(), textLimits, false);
    dpTab.emplace_back(allocator());

    // Helper to add plans new plans to the current round.
    auto& dpRow = dpTab[k - 1];
    auto extendDpRow = [&dpRow](SubtreePlanVec& newPlans) {
      dpRow.reserve(dpRow.size() + newPlans.size());
      ql::ranges::move(newPlans, std::back_inserter(dpRow));
    };

    // Regular query planning round for connected component.
    for (size_t i = 1; i * 2 <= k; ++i) {
      checkCancellation();
      auto newPlans = merge(dpTab[i - 1], dpTab[k - i - 1], tg, filters);
      extendDpRow(newPlans);
    }
    // As we only passed in connected components, we expect the result to always
    // be nonempty.
    AD_CORRECTNESS_CHECK(!dpRow.empty());
    // If we have replacement plans for this round, we add them now, s.t. the
    // next level can make use of them.
    if (replacementPlans.size() > k - 1) {
      extendDpRow(replacementPlans[k - 1]);
    }
    checkCancellation();
  }
  auto& result = dpTab.back();
  // Apply enforced filter substitutes (currently `SpatialJoin` with a
  // fixed-value side) to every final plan that still lacks them. These are
  // the plans that kept the unfiltered side in the `KeepUnfiltered` rounds
  // above, as well as a connected component with a single seed and a
  // full-cover replacement plan, which land in the final row without passing
  // through a DP round at all.
  applyFiltersIfPossible<FilterMode::SeedSubstitutesOnly>(result, filters);
  applyFiltersIfPossible<FilterMode::ReplaceUnfilteredNoSubstitutes>(result,
                                                                     filters);
  applyTextLimitsIfPossible(result, textLimits, true);
  checkCancellation();
  return std::move(result);
}

// _____________________________________________________________________________
size_t QueryPlanner::countSubgraphs(std::vector<const SubtreePlan*> graph,
                                    ql::span<const SparqlFilter> filters,
                                    size_t budget) {
  // Remove duplicate plans from `graph`.
  auto getId = [](const SubtreePlan* v) { return v->_idsOfIncludedNodes; };
  ql::ranges::sort(graph, ql::ranges::less{}, getId);
  auto uniqueIter = ql::ranges::unique(graph, ql::ranges::equal_to{}, getId);
#ifdef QLEVER_CPP_17
  graph.erase(uniqueIter, graph.end());
#else
  graph.erase(uniqueIter.begin(), graph.end());
#endif

  // We also have to consider the `filters`. To make life easy, we temporarily
  // create simple `SubtreePlans` for them which just have the correct
  // variables. We only create one subtree plan for each set of variables that
  // is contained in the `filters`, because this will bring the estimate of this
  // function closer to the actual behavior of the DP query planner (it always
  // applies either all possible filters at once, or none of them).
  SubtreePlanVec dummyPlansForFilter{allocator()};
  ad_utility::HashSet<ad_utility::HashSet<Variable>>
      deduplicatedFilterVariables;
  for (const auto& filter : filters) {
    const auto& vars = filter.expression_.containedVariables();
    ad_utility::HashSet<Variable> varSet;
    // We use a `VALUES` clause as the dummy because this operation is the
    // easiest to setup for a number of given variables.
    parsedQuery::SparqlValues values;
    for (auto* var : vars) {
      values._variables.push_back(*var);
      varSet.insert(*var);
    }
    if (deduplicatedFilterVariables.insert(std::move(varSet)).second) {
      dummyPlansForFilter.push_back(
          makeSubtreePlan<Values>(_qec, std::move(values)));
    }
  }

  const size_t numPlansWithoutFilters = graph.size();
  for (const auto& filterPlan : dummyPlansForFilter) {
    graph.push_back(&filterPlan);
  }

  // Qlever currently limits the number of triples etc. per group to be <= 64
  // anyway, so we can simply assert here.
  AD_CORRECTNESS_CHECK(graph.size() <= 64,
                       "Should qlever ever support more than 64 elements per "
                       "group graph pattern, then the `countSubgraphs` "
                       "functionality also has to be changed");

  // Compute the bit representation needed for the call to
  // `countConnectedSubgraphs::countSubgraphs` below.
  countConnectedSubgraphs::Graph g;
  for (size_t i = 0; i < graph.size(); ++i) {
    countConnectedSubgraphs::Node v{0};
    for (size_t k = 0; k < graph.size(); ++k) {
      // Don't connect nodes to themselves, don't connect filters with other
      // filters, otherwise connect `i` and `k` if they have at least one
      // variable in common.
      if ((k != i) &&
          (k < numPlansWithoutFilters || i < numPlansWithoutFilters) &&
          !QueryPlanner::getJoinColumns(*graph.at(k), *graph.at(i)).empty()) {
        v.neighbors_ |= (1ULL << k);
      }
    }
    g.push_back(v);
  }

  return countConnectedSubgraphs::countSubgraphs(g, budget);
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::runGreedyPlanningOnConnectedComponent(
    SubtreePlanVec connectedComponent,
    const FiltersAndOptionalSubstitutes& filters,
    const TextLimitVec& textLimits, const TripleGraph& tg,
    ReplacementPlans&& replacementPlans) const {
  const size_t numSeeds =
      findUniqueNodeIds(connectedComponent, !replacementPlans.empty());
  // Apply the filters and text limits to the `plans` as early as possible.
  auto applyFiltersAndTextLimits = [this, &filters,
                                    &textLimits](SubtreePlanVec& plans) {
    applyFiltersIfPossible<FilterMode::SeedSubstitutesOnly>(plans, filters);
    applyFiltersIfPossible<FilterMode::ReplaceUnfilteredNoSubstitutes>(plans,
                                                                       filters);
    applyTextLimitsIfPossible(plans, textLimits, true);
  };
  applyFiltersAndTextLimits(connectedComponent);
  if (numSeeds <= 1) {
    // Only 0 or 1 nodes in the input, nothing to plan.
    return connectedComponent;
  }

  // Perform a single step of greedy query planning.
  // `nextBestPlan` contains the result of the last step of greedy query
  // planning. `currentPlans` contains all plans that have been chosen/combined
  // so far (which might still be the initial start plans), except for the most
  // recently chosen plan, which is stored in `nextResult`. `cache` contains all
  // the plans that can be obtained by combining two plans in `input`. The
  // function then performs one additional step of greedy planning and
  // reinforces the above pre-/postconditions. Exception: if `isFirstStep` then
  // `cache` and `nextResult` must be empty, and the first step of greedy
  // planning is performed, which also establishes the pre-/postconditions.
  auto greedyStep = [this, &tg, &filters, &applyFiltersAndTextLimits,
                     currentPlans = std::move(connectedComponent),
                     cache = SubtreePlanVec{allocator()}](
                        SubtreePlanVec& nextBestPlan,
                        bool isFirstStep) mutable {
    checkCancellation();
    // Normally, we already have all combinations of two nodes in `currentPlans`
    // in the cache, so we only have to add the combinations between
    // `currentPlans` and `nextResult`. In the first step, we need to initially
    // compute all possible combinations.
    auto newPlans = isFirstStep
                        ? merge(currentPlans, currentPlans, tg, filters)
                        : merge(currentPlans, nextBestPlan, tg, filters);
    applyFiltersAndTextLimits(newPlans);
    AD_CORRECTNESS_CHECK(!newPlans.empty());
    ql::ranges::move(newPlans, std::back_inserter(cache));
    ql::ranges::move(nextBestPlan, std::back_inserter(currentPlans));

    // All candidates for the next greedy step are in the `cache`, choose the
    // cheapest one, remove it from the cache and make it the `nextResult`
    {
      auto smallestIdxNew = findSmallestExecutionTree(cache);
      auto& cheapestNewTree = cache.at(smallestIdxNew);
      std::swap(cheapestNewTree, cache.back());
      nextBestPlan.clear();
      nextBestPlan.push_back(std::move(cache.back()));
      cache.pop_back();
    }

    // All plans which have a node in common with the chosen plan have to be
    // deleted from the `currentPlans` and therefore also from the `cache`.
    auto shouldBeErased = [&nextTree = nextBestPlan.front()](const auto& plan) {
      return (nextTree._idsOfIncludedNodes & plan._idsOfIncludedNodes) != 0;
    };
    ql::erase_if(currentPlans, shouldBeErased);
    ql::erase_if(cache, shouldBeErased);
  };

  SubtreePlanVec result{allocator()};
  for (size_t i : ad_utility::integerRange(numSeeds - 1)) {
    greedyStep(result, i == 0);
  }
  // TODO<joka921> Assert that all seeds are covered by the result.
  return result;
}

// _____________________________________________________________________________
QueryPlanner::FiltersAndOptionalSubstitutes QueryPlanner::seedFilterSubstitutes(
    ql::span<const SparqlFilter> filters) {
  FiltersAndOptionalSubstitutes plans{allocator()};
  plans.reserve(filters.size());

  for (const auto& [i, filterExpression] :
       ::ranges::views::enumerate(filters)) {
    // Check if the filter expression is suitable for spatial join rewriting.
    auto sj = rewriteFilterToSpatialJoin(
        filterExpression, _qec, [this] { return generateUniqueVarName(); });
    if (!sj) {
      plans.push_back({filterExpression, std::nullopt});
    } else {
      // Substitution of a `SpatialJoin` plan may be forced only if attaching
      // one more child completes it.
      bool forceSubstitution = sj->getChildren().size() == 1;
      // A substitute that is not enforced can also be applied to a single plan
      // as a semi-join (see `createSemiJoinWithSubstitute`).
      //
      // NOTE: This also holds for a `geof:distance` filter. It could be
      // evaluated regularly, but that computes the distance for each row of
      // the plan, which is much slower than a `SpatialJoin` when the plan has
      // many rows.
      std::optional<Variable> semiJoinVariable;
      if (!forceSubstitution) {
        semiJoinVariable = generateUniqueVarName();
      }
      auto plan = makeSubtreePlan(std::move(sj));
      // Mark that this subtree plan handles (that is, substitutes) the filter,
      // and also the FILTER before it if this one is only for the rewrite.
      plan._idsOfIncludedFilters |= 1ULL << i;
      if (filterExpression.isOnlyForRewrite_) {
        AD_CORRECTNESS_CHECK(i > 0);
        plan._idsOfIncludedFilters |= 1ULL << (i - 1);
      }
      plan.containsFilterSubstitute_ = true;
      plans.push_back({filterExpression, std::move(plan), forceSubstitution,
                       std::move(semiJoinVariable)});
    }
  }
  return plans;
}

// _____________________________________________________________________________
QueryPlanner::FiltersAndOptionalSubstitutes
QueryPlanner::wrapFiltersWithoutSubstitutes(
    ql::span<const SparqlFilter> filters) const {
  return filters | ql::views::transform([](const auto& filter) {
           return FilterAndOptionalSubstitute{filter, std::nullopt};
         }) |
         ::ranges::to<qlm::vector>(allocator());
}

// _____________________________________________________________________________
void QueryPlanner::applyPrefiltersToIndexScans(
    SubtreePlanVec& seeds, size_t numTripleNodes,
    const FiltersAndOptionalSubstitutes& filters) const {
  if (filters.empty() ||
      !getRuntimeParameter<
          &RuntimeParameters::enablePrefilterOnIndexScans_>()) {
    return;
  }

  // The prefilters of all filters, computed once. Filters with a substitute (a
  // special join) are handled by the substitute's own logic. A
  // non-deterministic filter is only applied at the end of the group (see
  // `applyFiltersIfPossible`), but its prefilter is still sound: it only stems
  // from deterministic parts, e.g. `?x > 3` in `?x > 3 && RAND() < 0.5`.
  using PrefilterVariablePair = sparqlExpression::PrefilterExprVariablePair;
  std::vector<std::vector<PrefilterVariablePair>> prefilters;
  uint64_t idsOfPrefilteredFilters = 0;
  for (const auto& [i, filterAndSubst] : ::ranges::views::enumerate(filters)) {
    const auto& expression = filterAndSubst.filter_.expression_;
    if (!filterAndSubst.hasSubstitute()) {
      prefilters.push_back(expression.getPrefilterExpressionForMetadata(
          _qec->getLocalVocabContext()));
      idsOfPrefilteredFilters |= uint64_t{1} << i;
    } else {
      prefilters.emplace_back();
    }
  }
  if (ql::ranges::all_of(prefilters, ql::ranges::empty)) {
    return;
  }

  // Prefilter each seed scan of the group's own triples. These have a single
  // node id below `numTripleNodes`; the plans of nested groups have higher ids
  // (with 64 triples there are none, and the shift would be undefined).
  for (auto& seed : seeds) {
    if ((numTripleNodes < 64 &&
         seed._idsOfIncludedNodes >= (uint64_t{1} << numTripleNodes)) ||
        dynamic_cast<const IndexScan*>(seed._qet->getRootOperation().get()) ==
            nullptr) {
      continue;
    }
    for (const auto& pairs : prefilters) {
      auto prefiltered =
          seed._qet->getRootOperation()
              ->getUpdatedQueryExecutionTreeWithPrefilterApplied(pairs);
      if (prefiltered.has_value()) {
        seed._qet = std::move(prefiltered.value());
      }
    }
    seed.idsOfPrefilteredFilters_ = idsOfPrefilteredFilters;
    checkCancellation();
  }
}

// _____________________________________________________________________________
SubtreePlanMatrix QueryPlanner::fillDpTab(const QueryPlanner::TripleGraph& tg,
                                          qlm::vector<SparqlFilter> filters,
                                          TextLimitMap& textLimits,
                                          const SubtreePlanMatrix& children,
                                          ReplacementPlans replacementPlans) {
  auto [initialPlans, additionalFilters] =
      seedWithScansAndText(tg, children, textLimits);
  ql::ranges::move(additionalFilters, std::back_inserter(filters));

  // If we have FILTER statements that can also be answered by a special join,
  // add the respective query plans as filter substitutes.
  auto filtersAndOptSubstitutes = seedFilterSubstitutes(filters);

  // The scans of the geometry variables of the spatial joins are prefiltered
  // with the rectangles known for them once, here, and not once per
  // candidate plan.
  applyGeoRectanglePrefilters(initialPlans, filtersAndOptSubstitutes,
                              replacementPlans, tg);

  if (filters.size() > 64) {
    AD_THROW("At most 64 filters allowed at the moment.");
  }
  applyPrefiltersToIndexScans(initialPlans, tg._nodeMap.size(),
                              filtersAndOptSubstitutes);

  auto componentIndices = QueryGraph::computeConnectedComponents(
      initialPlans, filtersAndOptSubstitutes);

  ad_utility::HashMap<size_t, SubtreePlanVec> components;
  for (size_t i = 0; i < componentIndices.size(); ++i) {
    components.try_emplace(componentIndices.at(i), allocator())
        .first->second.push_back(std::move(initialPlans.at(i)));
  }
  SubtreePlanMatrix lastDpRowFromComponents{allocator()};
  TextLimitVec textLimitVec(textLimits.begin(), textLimits.end(), allocator());
  for (auto& component : components | ql::views::values) {
    std::vector<const SubtreePlan*> g;
    uint64_t coveredNodes = 0;
    for (const auto& plan : component) {
      g.push_back(&plan);
      coveredNodes |= plan._idsOfIncludedNodes;
    }

    const size_t budget =
        getRuntimeParameter<&RuntimeParameters::queryPlanningBudget_>();
    size_t numConnectedSubgraphs = countSubgraphs(g, filters, budget);
    bool useGreedyPlanning = numConnectedSubgraphs > budget;
    size_t numCandidatePlansBefore = numCandidatePlans_;
    if (useGreedyPlanning) {
      AD_LOG_INFO
          << "Using the greedy query planner for a large connected component"
          << std::endl;
    }

    auto [applicableReplacementPlans, hasApplicableReplacementPlans] =
        findApplicableReplacementPlans(replacementPlans, coveredNodes,
                                       useGreedyPlanning);

    auto impl = useGreedyPlanning
                    ? &QueryPlanner::runGreedyPlanningOnConnectedComponent
                    : &QueryPlanner::runDynamicProgrammingOnConnectedComponent;

    SubtreePlanVec lastDpRow{allocator()};

    auto addCandidates = [&lastDpRow](SubtreePlanVec candidates) {
      std::move(candidates.begin(), candidates.end(),
                std::back_inserter(lastDpRow));
    };

    // Greedy planning needs special logic to properly handle replacement plans.
    if (useGreedyPlanning && hasApplicableReplacementPlans) {
      // Plan once with a copy of `components` and without replacements to have
      // a baseline plan. This plan may be better than the replacement if a
      // certain sorting is required that the replacement doesn't provide.
      addCandidates(std::invoke(impl, this, component, filtersAndOptSubstitutes,
                                textLimitVec, tg,
                                ReplacementPlans{allocator()}));

      // Then remove the plans for the nodes covered by replacement plans and
      // insert the replacement plans.
      prepareReplacementPlansForGreedyPlanner(applicableReplacementPlans,
                                              component);
    }

    addCandidates(std::invoke(impl, this, std::move(component),
                              filtersAndOptSubstitutes, textLimitVec, tg,
                              std::move(applicableReplacementPlans)));
    planningInfo_.push_back(ConnectedComponentPlanningInfo{
        useGreedyPlanning ? PlanningAlgorithm::GREEDY
                          : PlanningAlgorithm::DYNAMIC_PROGRAMMING,
        static_cast<size_t>(absl::popcount(coveredNodes)),
        numConnectedSubgraphs, budget,
        numCandidatePlans_ - numCandidatePlansBefore});
    lastDpRowFromComponents.push_back(std::move(lastDpRow));
    checkCancellation();
  }
  size_t numConnectedComponents = lastDpRowFromComponents.size();
  if (numConnectedComponents == 0) {
    // This happens for example if there is a BIND right at the beginning of the
    // query
    lastDpRowFromComponents.emplace_back(allocator());
    return lastDpRowFromComponents;
  }
  if (numConnectedComponents == 1) {
    // A Cartesian product is not needed if there is only one component.
    applyFiltersIfPossible<FilterMode::ReplaceUnfilteredNoSubstitutes>(
        lastDpRowFromComponents.back(), filtersAndOptSubstitutes);
    applyTextLimitsIfPossible(lastDpRowFromComponents.back(), textLimitVec,
                              true);
    return lastDpRowFromComponents;
  }
  // More than one connected component, set up a Cartesian product.
  SubtreePlanMatrix result{allocator()};
  result.emplace_back(allocator());
  CartesianProductJoin::Children subtrees{allocator()};
  // We need to manually inform the cartesian produce about
  // its included nodes and filters and text limits to make the
  // `applyTextLimitsIfPossible` call below work correctly.
  uint64_t nodes = 0;
  uint64_t filterIds = 0;
  uint64_t textLimitIds = 0;
  uint64_t partiallyAppliedFilterIds = 0;
  bool containsFilterSubstitute = false;
  bool containsBindSubstitute = false;
  ql::ranges::for_each(
      lastDpRowFromComponents |
          ql::views::transform([this](auto& vec) -> decltype(auto) {
            return vec.at(findCheapestExecutionTree(vec));
          }),
      [&](SubtreePlan& plan) {
        nodes |= plan._idsOfIncludedNodes;
        filterIds |= plan._idsOfIncludedFilters;
        textLimitIds |= plan.idsOfIncludedTextLimits_;
        partiallyAppliedFilterIds |= plan.idsOfPartiallyAppliedFilters_;
        containsFilterSubstitute |= plan.containsFilterSubstitute_;
        containsBindSubstitute |= plan.containsBindSubstitute_;
        subtrees.push_back(std::move(plan._qet));
      });
  result.at(0).push_back(
      makeSubtreePlan<CartesianProductJoin>(_qec, std::move(subtrees)));
  auto& plan = result.at(0).back();
  plan._idsOfIncludedNodes = nodes;
  plan._idsOfIncludedFilters = filterIds;
  plan.idsOfIncludedTextLimits_ = textLimitIds;
  plan.idsOfPartiallyAppliedFilters_ = partiallyAppliedFilterIds;
  plan.containsFilterSubstitute_ = containsFilterSubstitute;
  plan.containsBindSubstitute_ = containsBindSubstitute;
  applyFiltersIfPossible<FilterMode::ReplaceUnfilteredNoSubstitutes>(
      result.at(0), filtersAndOptSubstitutes);
  applyTextLimitsIfPossible(result.at(0), textLimitVec, true);
  return result;
}

// _____________________________________________________________________________
qlm::vector<std::pair<QueryPlanner::TripleGraph, qlm::vector<SparqlFilter>>>
QueryPlanner::TripleGraph::splitAtContextVars(
    const qlm::vector<SparqlFilter>& origFilters,
    ad_utility::HashMap<std::string, qlm::vector<size_t>>&
        contextVarToTextNodes) const {
  qlm::vector<std::pair<QueryPlanner::TripleGraph, qlm::vector<SparqlFilter>>>
      retVal{_adjLists.get_allocator()};
  // Recursively split the graph a context nodes.
  // Base-case: No no context nodes, return the graph itself.
  if (contextVarToTextNodes.size() == 0) {
    retVal.emplace_back(make_pair(*this, origFilters));
  } else {
    // Just take the first contextVar and split at it.
    ad_utility::HashSet<size_t> textNodeIds;
    textNodeIds.insert(contextVarToTextNodes.begin()->second.begin(),
                       contextVarToTextNodes.begin()->second.end());

    // For the next iteration / recursive call(s):
    // Leave out the first one because it has been worked on in this call.
    ad_utility::HashMap<std::string, qlm::vector<size_t>> cTMapNextIteration;
    cTMapNextIteration.insert(++contextVarToTextNodes.begin(),
                              contextVarToTextNodes.end());

    // Find a node to start the split.
    size_t startNode = 0;
    while (startNode < _adjLists.size() && textNodeIds.count(startNode) > 0) {
      ++startNode;
    }
    // If no start node was found, this means only text triples left.
    // --> don't enter code block below and return empty vector.
    if (startNode != _adjLists.size()) {
      // If we have a start node, do a BFS to obtain a set of reachable nodes
      auto reachableNodes = bfsLeaveOut(startNode, textNodeIds);
      if (reachableNodes.size() == _adjLists.size() - textNodeIds.size()) {
        // Case: cyclic or text operation was on the "outside"
        // -> only one split to work with further.
        // Recursively solve this split
        // (because there may be another context var in it)
        TripleGraph withoutText(*this, reachableNodes);
        qlm::vector<SparqlFilter> filters =
            pickFilters(origFilters, reachableNodes);
        auto recursiveResult =
            withoutText.splitAtContextVars(filters, cTMapNextIteration);
        retVal.insert(retVal.begin(), recursiveResult.begin(),
                      recursiveResult.end());
      } else {
        // Case: The split created two or more non-empty parts.
        // Find all parts so that the number of triples in them plus
        // the number of text triples equals the number of total triples.
        qlm::vector<qlm::vector<size_t>> setsOfReachablesNodes{
            _adjLists.get_allocator()};
        ad_utility::HashSet<size_t> nodesDone;
        nodesDone.insert(textNodeIds.begin(), textNodeIds.end());
        nodesDone.insert(reachableNodes.begin(), reachableNodes.end());
        setsOfReachablesNodes.emplace_back(reachableNodes);
        assert(nodesDone.size() < _adjLists.size());
        while (nodesDone.size() < _adjLists.size()) {
          while (startNode < _adjLists.size() &&
                 nodesDone.count(startNode) > 0) {
            ++startNode;
          }
          reachableNodes = bfsLeaveOut(startNode, textNodeIds);
          nodesDone.insert(reachableNodes.begin(), reachableNodes.end());
          setsOfReachablesNodes.emplace_back(reachableNodes);
        }
        // Recursively split each part because there may be other context
        // vars.
        for (const auto& rNodes : setsOfReachablesNodes) {
          TripleGraph smallerGraph(*this, rNodes);
          qlm::vector<SparqlFilter> filters = pickFilters(origFilters, rNodes);
          auto recursiveResult =
              smallerGraph.splitAtContextVars(filters, cTMapNextIteration);
          retVal.insert(retVal.begin(), recursiveResult.begin(),
                        recursiveResult.end());
        }
      }
    }
  }
  return retVal;
}

// _____________________________________________________________________________
qlm::vector<size_t> QueryPlanner::TripleGraph::bfsLeaveOut(
    size_t startNode, ad_utility::HashSet<size_t> leaveOut) const {
  qlm::vector<size_t> res{_adjLists.get_allocator()};
  ad_utility::HashSet<size_t> visited;
  std::list<size_t> queue;
  queue.push_back(startNode);
  visited.insert(startNode);
  while (!queue.empty()) {
    size_t n = queue.front();
    queue.pop_front();
    res.push_back(n);
    auto& neighbors = _adjLists[n];
    for (size_t v : neighbors) {
      if (visited.count(v) == 0 && leaveOut.count(v) == 0) {
        visited.insert(v);
        queue.push_back(v);
      }
    }
  }
  return res;
}

// _____________________________________________________________________________
qlm::vector<SparqlFilter> QueryPlanner::TripleGraph::pickFilters(
    const qlm::vector<SparqlFilter>& origFilters,
    const qlm::vector<size_t>& nodes) const {
  qlm::vector<SparqlFilter> ret{_adjLists.get_allocator()};
  ad_utility::HashSet<Variable> coveredVariables;
  for (auto n : nodes) {
    auto& node = *_nodeMap.find(n)->second;
    coveredVariables.insert(node._variables.begin(), node._variables.end());
  }
  for (auto& f : origFilters) {
    if (ql::ranges::any_of(
            f.expression_.containedVariables(),
            [&](const auto* var) { return coveredVariables.contains(*var); })) {
      ret.push_back(f);
    }
  }
  return ret;
}

// _____________________________________________________________________________
QueryPlanner::TripleGraph::TripleGraph(
    const std::vector<std::pair<Node, std::vector<size_t>>>& init,
    qlever::Allocator<size_t> allocator)
    : _adjLists(allocator), _nodeStorage(allocator) {
  for (const std::pair<Node, std::vector<size_t>>& p : init) {
    _nodeStorage.push_back(p.first);
    _nodeMap[p.first.id_] = &_nodeStorage.back();
    _adjLists.emplace_back(p.second.begin(), p.second.end(), allocator);
  }
}

// _____________________________________________________________________________
QueryPlanner::TripleGraph::TripleGraph(const QueryPlanner::TripleGraph& other,
                                       qlm::vector<size_t> keepNodes)
    : _adjLists(other._adjLists.get_allocator()),
      _nodeStorage(other._nodeStorage.get_allocator()) {
  ad_utility::HashSet<size_t> keep;
  for (auto v : keepNodes) {
    keep.insert(v);
  }
  // Copy nodes to be kept and assign new node id's.
  // Keep information about the id change in a map.
  ad_utility::HashMap<size_t, size_t> idChange;
  for (size_t i = 0; i < other._nodeMap.size(); ++i) {
    if (keep.count(i) > 0) {
      _nodeStorage.push_back(*other._nodeMap.find(i)->second);
      idChange[i] = _nodeMap.size();
      _nodeStorage.back().id_ = _nodeMap.size();
      _nodeMap[idChange[i]] = &_nodeStorage.back();
    }
  }
  // Adjust adjacency lists accordingly.
  for (size_t i = 0; i < other._adjLists.size(); ++i) {
    if (keep.count(i) > 0) {
      qlm::vector<size_t> adjList{other._adjLists.get_allocator()};
      for (size_t v : other._adjLists[i]) {
        if (keep.count(v) > 0) {
          adjList.push_back(idChange[v]);
        }
      }
      _adjLists.push_back(adjList);
    }
  }
}

// _____________________________________________________________________________
QueryPlanner::TripleGraph::TripleGraph(const TripleGraph& other)
    : _adjLists(other._adjLists),
      _nodeMap(),
      _nodeStorage(other._nodeStorage.get_allocator()) {
  for (auto it : other._nodeMap) {
    _nodeStorage.push_back(*it.second);
    _nodeMap[it.first] = &_nodeStorage.back();
  }
}

// _____________________________________________________________________________
QueryPlanner::TripleGraph& QueryPlanner::TripleGraph::operator=(
    const TripleGraph& other) {
  _adjLists = other._adjLists;
  for (auto it : other._nodeMap) {
    _nodeStorage.push_back(*it.second);
    _nodeMap[it.first] = &_nodeStorage.back();
  }
  return *this;
}

// _____________________________________________________________________________
QueryPlanner::TripleGraph::TripleGraph(qlever::Allocator<size_t> allocator)
    : _adjLists(allocator), _nodeMap(), _nodeStorage(allocator) {}

// _____________________________________________________________________________
bool QueryPlanner::TripleGraph::isSimilar(
    const QueryPlanner::TripleGraph& other) const {
  // This method is very verbose as it is currently only intended for
  // testing
  if (_nodeStorage.size() != other._nodeStorage.size()) {
    AD_LOG_INFO << asString() << std::endl;
    AD_LOG_INFO << other.asString() << std::endl;
    AD_LOG_INFO << "The two triple graphs are not of the same size: "
                << _nodeStorage.size() << " != " << other._nodeStorage.size()
                << std::endl;
    return false;
  }
  ad_utility::HashMap<size_t, size_t> id_map;
  ad_utility::HashMap<size_t, size_t> id_map_reverse;
  for (const Node& n : _nodeStorage) {
    bool hasMatch = false;
    for (const Node& n2 : other._nodeStorage) {
      if (n.isSimilar(n2)) {
        id_map[n.id_] = n2.id_;
        id_map_reverse[n2.id_] = n.id_;
        hasMatch = true;
        break;
      } else {
      }
    }
    if (!hasMatch) {
      AD_LOG_INFO << asString() << std::endl;
      AD_LOG_INFO << other.asString() << std::endl;
      AD_LOG_INFO << "The node " << n << " has no match in the other graph"
                  << std::endl;
      return false;
    }
  }
  if (id_map.size() != _nodeStorage.size() ||
      id_map_reverse.size() != _nodeStorage.size()) {
    AD_LOG_INFO << asString() << std::endl;
    AD_LOG_INFO << other.asString() << std::endl;
    AD_LOG_INFO << "Two nodes in this graph were matches to the same node in "
                   "the other graph"
                << std::endl;
    return false;
  }
  for (size_t id = 0; id < _adjLists.size(); ++id) {
    size_t other_id = id_map[id];
    ad_utility::HashSet<size_t> adj_set;
    ad_utility::HashSet<size_t> other_adj_set;
    for (size_t a : _adjLists[id]) {
      adj_set.insert(a);
    }
    for (size_t a : other._adjLists[other_id]) {
      other_adj_set.insert(a);
    }
    for (size_t a : _adjLists[id]) {
      if (other_adj_set.count(id_map[a]) == 0) {
        AD_LOG_INFO << asString() << std::endl;
        AD_LOG_INFO << other.asString() << std::endl;
        AD_LOG_INFO << "The node with id " << id << " is connected to " << a
                    << " in this graph graph but not to the equivalent "
                       "node in the other graph."
                    << std::endl;
        return false;
      }
    }
    for (size_t a : other._adjLists[other_id]) {
      if (adj_set.count(id_map_reverse[a]) == 0) {
        AD_LOG_INFO << asString() << std::endl;
        AD_LOG_INFO << other.asString() << std::endl;
        AD_LOG_INFO << "The node with id " << id << " is connected to " << a
                    << " in the other graph graph but not to the equivalent "
                       "node in this graph."
                    << std::endl;
        return false;
      }
    }
  }
  return true;
}

// _____________________________________________________________________________
void QueryPlanner::setEnablePatternTrick(bool enablePatternTrick) {
  _enablePatternTrick = enablePatternTrick;
}

// _____________________________________________________________________________
void QueryPlanner::applyGeoRectanglePrefilters(
    SubtreePlanVec& seeds, FiltersAndOptionalSubstitutes& filters,
    ReplacementPlans& replacementPlans, const TripleGraph& tg) const {
  if (!getRuntimeParameter<
          &RuntimeParameters::enablePrefilterOnIndexScans_>()) {
    return;
  }
  using ad_utility::GeoRectangle;

  // The spatial joins among the filter substitutes, with their two geometry
  // variables and the index of their filter in `filters`.
  struct SpatialJoinEdge {
    SpatialJoin* join_;
    Variable left_;
    Variable right_;
    size_t filterIndex_;
  };
  std::vector<SpatialJoinEdge> edges;
  for (size_t i = 0; i < filters.size(); ++i) {
    if (!filters[i].hasSubstitute()) {
      continue;
    }
    auto* spatialJoin = dynamic_cast<SpatialJoin*>(
        filters[i].substitute_->_qet->getRootOperation().get());
    if (spatialJoin == nullptr) {
      continue;
    }
    auto [left, right] = spatialJoin->getSpatialJoinVariables();
    edges.push_back({spatialJoin, std::move(left), std::move(right), i});
  }
  if (edges.empty()) {
    return;
  }
  ad_utility::HashSet<Variable> edgeVariables;
  for (const auto& edge : edges) {
    edgeVariables.insert(edge.left_);
    edgeVariables.insert(edge.right_);
  }

  // What is known about the geometries of a variable: a rectangle that every
  // geometry intersects (`any_`, which is what the prefilters below need),
  // and a rectangle that contains every geometry (`contained_`, which is
  // what carries over to the other side of a spatial join, see
  // `impliedRectangle` below). Each is the intersection of all rectangles of
  // its kind known for the variable.
  //
  // A rectangle holds for the geometries of a variable only once certain
  // filters are applied: the rectangle carried over along a spatial join
  // holds once that spatial join is applied, and the rectangle of a part of
  // the query that is evaluated with filters (see below) holds once those
  // filters are applied. `anyFilters_` and `containedFilters_` are the ids
  // of these filters for `any_` and `contained_`; a plan whose scans are
  // prefiltered with `any_` is marked with `anyFilters_` as partially
  // applied, see `SubtreePlan::idsOfPartiallyAppliedFilters_`. The rectangle
  // of a fixed side holds unconditionally (no filters).
  struct KnownRectangles {
    std::optional<GeoRectangle> any_;
    std::optional<GeoRectangle> contained_;
    uint64_t anyFilters_ = 0;
    uint64_t containedFilters_ = 0;
  };
  ad_utility::HashMap<Variable, KnownRectangles> known;
  // Add `rectangle`, which holds once the filters in `filterIds` are applied,
  // to what is known about `variable`. Return true iff this changed
  // something. A rectangle that does not shrink the known rectangle adds
  // nothing, also no filters: the known rectangle then lies inside it, so the
  // geometries lie in it regardless of its filters.
  auto addRectangle = [&known](const Variable& variable,
                               const GeoRectangle& rectangle, bool contained,
                               uint64_t filterIds) {
    auto intersectInto = [&rectangle](std::optional<GeoRectangle>& target) {
      if (!target.has_value()) {
        target = rectangle;
        return true;
      }
      auto intersection =
          ad_utility::intersectGeoRectangles(target.value(), rectangle);
      // An empty intersection means that the query has no results; the
      // previous rectangle is still valid, so keep it.
      if (!intersection.has_value() || intersection.value() == target.value()) {
        return false;
      }
      target = intersection.value();
      return true;
    };
    auto& entry = known[variable];
    bool changed = intersectInto(entry.any_);
    if (changed) {
      entry.anyFilters_ |= filterIds;
    }
    if (contained) {
      bool changedContained = intersectInto(entry.contained_);
      if (changedContained) {
        entry.containedFilters_ |= filterIds;
      }
      changed = changed || changedContained;
    }
    return changed;
  };

  // The fixed sides of the spatial joins: a one-row `VALUES` that the
  // rewriting of the filter attached as a child (the only kind of child a
  // substitute has, see `resolveGeoOperand`), or a variable bound by a `BIND`
  // of a constant expression among the `seeds` (such a `BIND` is evaluated
  // here, which is cheap: it has one row). The rectangle of a fixed side
  // contains all of its geometries.
  ad_utility::HashSet<Variable> fixedVariables;
  for (const auto& edge : edges) {
    for (const auto* child : edge.join_->getChildren()) {
      const auto* values =
          dynamic_cast<const Values*>(child->getRootOperation().get());
      AD_CORRECTNESS_CHECK(values != nullptr);
      const auto& parsed = values->parsedValues();
      AD_CORRECTNESS_CHECK(parsed._variables.size() == 1 &&
                           parsed._values.size() == 1 &&
                           parsed._values.at(0).size() == 1);
      const auto& var = parsed._variables.at(0);
      AD_CORRECTNESS_CHECK(var == edge.left_ || var == edge.right_);
      if (auto rectangle = sparqlExpression::geoRectangleOfConstantGeometry(
              parsed._values.at(0).at(0))) {
        addRectangle(var, rectangle.value(), true, 0);
        fixedVariables.insert(var);
      }
    }
  }
  for (const auto& plan : seeds) {
    const auto* bind =
        dynamic_cast<const Bind*>(plan._qet->getRootOperation().get());
    if (bind == nullptr) {
      continue;
    }
    const auto& target = bind->bind()._target;
    if (!edgeVariables.contains(target) ||
        !bind->bind()._expression.getPimpl()->isConstantExpression()) {
      continue;
    }
    auto result = plan._qet->getRootOperation()->getResult(
        false, ComputationMode::FULLY_MATERIALIZED);
    if (auto rectangle = SpatialJoin::boundingRectangleOfColumn(
            result->idTableView(), plan._qet->getVariableColumn(target),
            _qec->getIndex())) {
      addRectangle(target, rectangle.value(), true, 0);
      fixedVariables.insert(target);
    }
  }

  // The plans of the parts of the query that are evaluated below, see there.
  std::vector<SubtreePlan> evaluatedComponentPlans;

  // A geometry variable that is not fixed may still be bound by a small part
  // of the query that is cheap to evaluate, for example the geometry of one
  // fixed subject (`<region> geo:hasGeometry/geo:asWKT ?g`) or a subquery
  // with a small `LIMIT`. Such a part is a connected component of the seeds
  // (where the spatial joins do not count as connections). It is planned on
  // its own and, if the size and the cost estimates of its cheapest plan are
  // within the budgets, evaluated now. The bounding rectangle of its
  // geometries then contains all of them, like the rectangle of a fixed side.
  //
  // A spatial join whose one side lies in the component and whose other side
  // is fixed (by a `VALUES` or the `BIND` of a constant) is evaluated together
  // with the component, so that the rectangle is that of the geometries near
  // the fixed side (for example, the lakes near a given point, not all lakes).
  // The other spatial joins are left out, because their other side may lie
  // outside the component.
  //
  // NOTE: The result of the evaluation stays in the cache, so the work is not
  // lost if the final plan computes the component in the same way.
  {
    // Only components of at most this many triples are planned here (the
    // dynamic programming is exponential in their number).
    constexpr size_t maxNodes = 4;
    size_t maxRows =
        getRuntimeParameter<&RuntimeParameters::geoPrefilterPlanningMaxRows_>();
    size_t maxCost =
        getRuntimeParameter<&RuntimeParameters::geoPrefilterPlanningMaxCost_>();
    auto componentOfSeed = QueryGraph::computeConnectedComponents(
        seeds, FiltersAndOptionalSubstitutes{allocator()});
    // The filters that a component is evaluated with: those without a
    // substitute. A filter with a substitute is a spatial join, whose other
    // side may lie outside the component, and which may not be evaluable as
    // a plain filter at all. Leaving it out only makes the result larger,
    // which keeps the rectangle valid.
    FiltersAndOptionalSubstitutes filtersWithoutSubstitutes{allocator()};
    // The index in `filters` of each filter in `filtersWithoutSubstitutes`.
    std::vector<size_t> originalFilterIndex;
    for (size_t i = 0; i < filters.size(); ++i) {
      if (!filters[i].hasSubstitute()) {
        filtersWithoutSubstitutes.push_back(filters[i]);
        originalFilterIndex.push_back(i);
      }
    }
    // The seeds that fix a variable by the `BIND` of a constant (see above).
    ad_utility::HashMap<Variable, size_t> bindSeedOfFixedVariable;
    for (size_t i = 0; i < seeds.size(); ++i) {
      const auto* bind =
          dynamic_cast<const Bind*>(seeds[i]._qet->getRootOperation().get());
      if (bind != nullptr && fixedVariables.contains(bind->bind()._target)) {
        bindSeedOfFixedVariable.emplace(bind->bind()._target, i);
      }
    }
    ad_utility::HashSet<size_t> consideredComponents;
    for (const auto& variable : edgeVariables) {
      if (fixedVariables.contains(variable)) {
        continue;
      }
      // The component of the seeds that bind the variable, unless it was
      // considered already.
      std::optional<size_t> componentIndex;
      for (size_t i = 0; i < seeds.size(); ++i) {
        if (seeds[i]._qet->containsVariable(variable)) {
          componentIndex = componentOfSeed.at(i);
          break;
        }
      }
      if (!componentIndex.has_value() ||
          !consideredComponents.insert(componentIndex.value()).second) {
        continue;
      }
      SubtreePlanVec component{allocator()};
      for (size_t i = 0; i < seeds.size(); ++i) {
        if (componentOfSeed.at(i) == componentIndex.value()) {
          component.push_back(seeds[i]);
        }
      }
      if (ql::ranges::any_of(component,
                             [](const SubtreePlan& plan) {
                               return plan.type != SubtreePlan::Type::BASIC;
                             }) ||
          findUniqueNodeIds(component, false) > maxNodes) {
        continue;
      }

      // Add each spatial join between a variable of the component and a fixed
      // variable to the filters of the component. If the fixed variable is
      // bound by a `BIND`, also add the seed of that `BIND` to the component
      // (a fixed `VALUES` is already a child of the spatial join).
      auto componentFilters = filtersWithoutSubstitutes;
      auto componentFilterIndex = originalFilterIndex;
      for (const auto& edge : edges) {
        const auto& [spatialJoin, left, right, filterIndex] = edge;
        auto inComponent = [&component](const Variable& var) {
          return ql::ranges::any_of(component, [&var](const SubtreePlan& plan) {
            return plan._qet->containsVariable(var);
          });
        };
        bool leftInComponent = inComponent(left);
        const auto& fixedVariable = leftInComponent ? right : left;
        if ((!leftInComponent && !inComponent(right)) ||
            !fixedVariables.contains(fixedVariable)) {
          continue;
        }
        if (auto it = bindSeedOfFixedVariable.find(fixedVariable);
            it != bindSeedOfFixedVariable.end()) {
          if (!inComponent(fixedVariable)) {
            component.push_back(seeds.at(it->second));
          }
        } else if (ql::ranges::none_of(
                       spatialJoin->getChildren(), [&](const auto* child) {
                         return child->containsVariable(fixedVariable);
                       })) {
          continue;
        }
        componentFilters.push_back(filters[filterIndex]);
        componentFilterIndex.push_back(filterIndex);
        // The substitute carries the bit of its index in `filters`; in
        // `componentFilters` the filter has another index, and a plan with
        // the substitute must carry that bit, or the component planning
        // applies the substitute to such a plan a second time.
        componentFilters.back().substitute_.value()._idsOfIncludedFilters =
            uint64_t{1} << (componentFilters.size() - 1);
      }

      // Plan the component with the replacement plans that lie within it (for
      // example, the scan of a materialized view), from a copy, because
      // `findApplicableReplacementPlans` moves them.
      uint64_t componentNodes = 0;
      for (const auto& plan : component) {
        componentNodes |= plan._idsOfIncludedNodes;
      }
      auto replacementPlansCopy = replacementPlans;
      auto componentReplacementPlans =
          findApplicableReplacementPlans(replacementPlansCopy, componentNodes,
                                         false)
              .first;
      auto plans = runDynamicProgrammingOnConnectedComponent(
          std::move(component), componentFilters, TextLimitVec{allocator()}, tg,
          std::move(componentReplacementPlans));
      applyFiltersIfPossible<FilterMode::ReplaceUnfilteredNoSubstitutes>(
          plans, componentFilters);
      const auto& cheapest = plans.at(findCheapestExecutionTree(plans));
      if (cheapest.getSizeEstimate() > maxRows ||
          cheapest.getCostEstimate() > maxCost) {
        continue;
      }
      auto operation = cheapest._qet->getRootOperation();
      // NOTE: An error during the evaluation (for example, because the memory
      // limit is exceeded) is not caught here, so that the plan of a query
      // never depends on whether an evaluation happened to fail. The part is
      // computed by the query anyway.
      auto result =
          operation->getResult(false, ComputationMode::FULLY_MATERIALIZED);
      if (result->idTableView().numRows() > maxRows) {
        continue;
      }
      // The filter ids of the evaluated plan refer to `componentFilters` and
      // are translated back to `filters`.
      uint64_t filterIds = 0;
      for (size_t j = 0; j < componentFilterIndex.size(); ++j) {
        if (cheapest._idsOfIncludedFilters & (uint64_t{1} << j)) {
          filterIds |= uint64_t{1} << componentFilterIndex[j];
        }
      }
      // Every geometry variable that the component binds is fixed now (its
      // values are known, so prefiltering its scans would be pointless),
      // and gets the bounding rectangle of its geometries, if it has any.
      // The rectangle holds once the filters of the component are applied:
      // the main planning may also build the component from its seeds, and
      // such a plan binds more geometries until these filters are applied.
      for (const auto& boundVariable : edgeVariables) {
        if (!cheapest._qet->containsVariable(boundVariable)) {
          continue;
        }
        fixedVariables.insert(boundVariable);
        if (auto rectangle = SpatialJoin::boundingRectangleOfColumn(
                result->idTableView(),
                cheapest._qet->getVariableColumn(boundVariable),
                _qec->getIndex())) {
          addRectangle(boundVariable, rectangle.value(), true, filterIds);
        }
      }
      // The evaluated plan becomes a candidate for the whole component in
      // the main planning, with its exact size as its size estimate. The
      // estimate of the plan that the main planning builds from the seeds
      // can be far off (437 rows for the one geometry of a fixed subject on
      // the OSM planet), and the cost of the spatial join above grows with
      // it, which can make the planner prefer a worse plan for the other
      // side.
      SubtreePlan evaluated = cheapest;
      evaluated._qet->setSizeEstimate(result->idTableView().numRows());
      evaluated._idsOfIncludedFilters = filterIds;
      evaluatedComponentPlans.push_back(std::move(evaluated));
    }
  }

  // What follows for the geometries of one side of a spatial join (the
  // target) from a rectangle that contains all geometries of its other side
  // (the source): they intersect that rectangle, padded by the maximal
  // distance for a distance join. If the join requires the source to contain
  // the target (`CONTAINS` or `COVERS` with the source on the left, `WITHIN`
  // with the source on the right, or `EQUALS`), they even lie inside it, so
  // that the rectangle carries over to further spatial joins of the target.
  // Returns the rectangle and whether it contains the geometries of the
  // target.
  //
  // NOTE: Every spatial join that substitutes a filter requires its two
  // geometries to intersect, also a `DE9IM` one, because the rewriting of
  // `geof:relate` only accepts patterns that imply an intersection (see
  // `getDe9imRelationExpressionParameters`).
  auto impliedRectangle =
      [](const SpatialJoinEdge& edge, bool sourceIsLeft,
         const GeoRectangle& sourceRectangle) -> std::pair<GeoRectangle, bool> {
    const auto& join = *edge.join_;
    auto type = join.getJoinType();
    if (!type.has_value() || type.value() == SpatialJoinType::WITHIN_DIST) {
      return {ad_utility::padGeoRectangle(sourceRectangle,
                                          join.getMaxDist().value_or(0.0)),
              false};
    }
    bool sourceContainsTarget =
        type.value() == SpatialJoinType::EQUALS ||
        ((type.value() == SpatialJoinType::CONTAINS ||
          type.value() == SpatialJoinType::COVERS) &&
         sourceIsLeft) ||
        (type.value() == SpatialJoinType::WITHIN && !sourceIsLeft);
    return {sourceRectangle, sourceContainsTarget};
  };

  // Carry the rectangles over along the spatial joins until nothing changes
  // (every round shrinks some rectangle, so this terminates; the bound on the
  // rounds is only a safety net, stopping early is sound).
  bool changed = true;
  for (size_t round = 0; changed && round < 100; ++round) {
    changed = false;
    for (const auto& edge : edges) {
      for (bool sourceIsLeft : {true, false}) {
        const auto& source = sourceIsLeft ? edge.left_ : edge.right_;
        const auto& target = sourceIsLeft ? edge.right_ : edge.left_;
        auto it = known.find(source);
        if (it == known.end() || !it->second.contained_.has_value()) {
          continue;
        }
        auto [rectangle, contained] =
            impliedRectangle(edge, sourceIsLeft, it->second.contained_.value());
        bool changedTarget = addRectangle(
            target, rectangle, contained,
            (uint64_t{1} << edge.filterIndex_) | it->second.containedFilters_);
        changed = changed || changedTarget;
      }
    }
  }

  // The index scans among the `seeds` that bind `variable`, together with
  // whether the scan is sorted by it (then its blocks can be pruned).
  auto scanBindsVariable = [](const SubtreePlan& plan,
                              const Variable& variable) -> std::optional<bool> {
    const auto* scan =
        dynamic_cast<const IndexScan*>(plan._qet->getRootOperation().get());
    if (scan == nullptr || !plan._qet->containsVariable(variable)) {
      return std::nullopt;
    }
    auto sortedVariable =
        scan->getSortedVariableAndMetadataColumnIndexForPrefiltering();
    return sortedVariable.has_value() &&
           sortedVariable.value().first == variable;
  };

  // Prefilter the scans of every variable with a known rectangle, except the
  // fixed variables: those are bound by a `VALUES`, a `BIND`, or a part of
  // the query that was evaluated above, and their rectangle is their own.
  ad_utility::HashSet<Variable> prefilteredVariables;
  for (const auto& [geometryVariable, rectangles] : known) {
    if (fixedVariables.contains(geometryVariable)) {
      continue;
    }
    const auto& rectangle = rectangles.any_.value();
    const uint64_t partiallyAppliedFilters = rectangles.anyFilters_;
    auto makePrefilter = [&rectangle, &geometryVariable]() {
      std::vector<Operation::PrefilterVariablePair> pairs;
      pairs.emplace_back(
          std::make_unique<prefilterExpressions::GeoRectangleExpression>(
              rectangle),
          geometryVariable);
      return pairs;
    };

    // Prune the blocks of the scans that are sorted by the geometry variable
    // (the result also carries the row filter). Their estimate, the number
    // of remaining candidates, is then the estimate of every scan that binds
    // the variable, so that it does not depend on the permutation.
    //
    // NOTE: The prefiltered scans are added as alternatives to the seeds and
    // do not replace the unprefiltered ones, so that the dynamic programming
    // decides by cost whether the prefilter pays off. With a large rectangle
    // it does not: the join of the unprefiltered scan with a small other
    // side reads only the blocks of that side's values, whereas the
    // prefiltered scan reads, filters, and re-sorts all candidates of the
    // rectangle. The prefiltered plans are marked as partially applying the
    // filters of the rectangle, so that they are not compared by cost with
    // the unprefiltered plans (which compute more rows) before the spatial
    // join is applied to both.
    std::optional<uint64_t> numCandidates;
    std::vector<SubtreePlan> prefilteredSeeds;
    for (const auto& plan : seeds) {
      if (scanBindsVariable(plan, geometryVariable) != std::optional{true}) {
        continue;
      }
      if (auto prefiltered =
              plan._qet->getRootOperation()
                  ->getUpdatedQueryExecutionTreeWithPrefilterApplied(
                      makePrefilter())) {
        prefilteredSeeds.push_back(plan);
        prefilteredSeeds.back()._qet = std::move(prefiltered.value());
        prefilteredSeeds.back().idsOfPartiallyAppliedFilters_ |=
            partiallyAppliedFilters;
        numCandidates = std::min<uint64_t>(
            numCandidates.value_or(prefilteredSeeds.back().getSizeEstimate()),
            prefilteredSeeds.back().getSizeEstimate());
      }
    }
    if (!numCandidates.has_value()) {
      continue;
    }
    prefilteredVariables.insert(geometryVariable);
    for (const auto& plan : seeds) {
      if (scanBindsVariable(plan, geometryVariable) != std::optional{false}) {
        continue;
      }
      prefilteredSeeds.push_back(plan);
      prefilteredSeeds.back()._qet =
          ad_utility::makeExecutionTree<GeoRectangleRowFilter>(
              _qec, plan._qet, plan._qet->getVariableColumn(geometryVariable),
              rectangle, numCandidates);
      prefilteredSeeds.back().idsOfPartiallyAppliedFilters_ |=
          partiallyAppliedFilters;
    }
    ql::ranges::move(prefilteredSeeds, std::back_inserter(seeds));
    for (auto& row : replacementPlans) {
      for (auto& plan : row) {
        if (auto prefiltered =
                plan._qet->getUpdatedQueryExecutionTreeWithPrefilterApplied(
                    makePrefilter())) {
          plan._qet = std::move(prefiltered.value());
          plan.idsOfPartiallyAppliedFilters_ |= partiallyAppliedFilters;
        }
      }
    }
  }

  // A spatial join between a fixed side and a prefiltered side is told the
  // selectivity within the remaining rows of the prefiltered side. For a
  // join between two prefiltered sides, the generic selectivity constant of
  // the spatial join stays in place.
  for (const auto& edge : edges) {
    bool leftFixed = fixedVariables.contains(edge.left_);
    bool rightFixed = fixedVariables.contains(edge.right_);
    if (leftFixed == rightFixed) {
      continue;
    }
    const auto& other = leftFixed ? edge.right_ : edge.left_;
    if (!prefilteredVariables.contains(other)) {
      continue;
    }
    edge.join_->setGeometrySideSelectivity(ad_utility::geoRectangleSelectivity(
        known.at(other).any_.value(),
        _qec->getIndex().getVocab().getGeoCellGrid()));
  }

  // The evaluated parts of the query join the replacement plans (like the
  // scans of a materialized view, they cover several triples at once), in the
  // row of the number of triples they cover. This happens after the prefilters
  // above, which do not concern them: their variables are fixed.
  for (auto& plan : evaluatedComponentPlans) {
    size_t numNodes = absl::popcount(plan._idsOfIncludedNodes);
    AD_CORRECTNESS_CHECK(numNodes > 0);
    if (replacementPlans.size() < numNodes) {
      replacementPlans.resize(numNodes, SubtreePlanVec{allocator()});
    }
    replacementPlans[numNodes - 1].push_back(std::move(plan));
  }
}

// _________________________________________________________________________________
size_t QueryPlanner::findCheapestExecutionTree(
    const SubtreePlanVec& lastRow) const {
  AD_CONTRACT_CHECK(!lastRow.empty());
  checkCancellation();
  auto compare = [](const auto& a, const auto& b) {
    return a.getCostEstimate() < b.getCostEstimate();
  };
  return ql::ranges::min_element(lastRow, compare) - lastRow.begin();
}

// _________________________________________________________________________________
size_t QueryPlanner::findSmallestExecutionTree(const SubtreePlanVec& lastRow) {
  AD_CONTRACT_CHECK(!lastRow.empty());
  auto compare = [](const auto& a, const auto& b) {
    auto tie = [](const auto& x) {
      return std::make_tuple(x.getSizeEstimate(), x.getCostEstimate());
    };
    return tie(a) < tie(b);
  };
  return ql::ranges::min_element(lastRow, compare) - lastRow.begin();
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::createJoinCandidates(
    const SubtreePlan& a, const SubtreePlan& b,
    boost::optional<const TripleGraph&> tg) const {
  return createJoinCandidates(a, b, connected(a, b, tg));
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::createJoinCandidatesAllowEmpty(
    const SubtreePlan& ain, const SubtreePlan& bin,
    const JoinColumns& jcs) const {
  if (jcs.empty()) {
    return singlePlanVec(makeSubtreePlan<CartesianProductJoin>(
        _qec,
        CartesianProductJoin::Children{{ain._qet, bin._qet}, allocator()}));
  }
  return createJoinCandidates(ain, bin, jcs);
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::createJoinCandidates(
    const SubtreePlan& a, const SubtreePlan& b, const JoinColumns& jcs) const {
  checkCancellation();
  SubtreePlanVec candidates{allocator()};

  if (jcs.empty()) {
    // The candidates are not connected
    return candidates;
  }

  // If both sides are spatial joins that are still missing children, return
  // immediately to prevent a regular join on the variables, which would lead to
  // the spatial join never having children.
  if (checkSpatialJoin(a, b) == std::pair<bool, bool>{true, true}) {
    return candidates;
  }

  // if one of the inputs is the spatial join and the other input is compatible
  // with the SpatialJoin, add it as a child to the spatialJoin. As unbound
  // SpatialJoin operations are incompatible with normal join operations, we
  // return immediately instead of creating a normal join below as well.
  // Note, that this if statement should be evaluated first, such that no other
  // join options get considered, when one of the candidates is a SpatialJoin.
  if (auto opt = createSpatialJoin(a, b, jcs)) {
    candidates.push_back(std::move(opt.value()));
    return candidates;
  }

  // This case shouldn't happen. If the first pattern is OPTIONAL or MINUS, it
  // is made non optional (or ignored) earlier, see
  // `handleUnconnectedMinusOrOptional`. If a minus occurs after an optional
  // further into the query that optional should be resolved by now.
  AD_CORRECTNESS_CHECK(a.type != SubtreePlan::OPTIONAL &&
                       a.type != SubtreePlan::MINUS);
  if (b.type == SubtreePlan::MINUS) {
    return singlePlanVec(makeSubtreePlan<Minus>(_qec, a._qet, b._qet));
  }

  // OPTIONAL JOINS are not symmetric!
  if (b.type == SubtreePlan::OPTIONAL) {
    // Join the two optional columns using an optional join, which evaluates
    // the condition of the OPTIONAL (see `applyRemainingFilters`). Without the
    // runtime parameter, `handleUnconnectedMinusOrOptional` has already applied
    // the condition to the group, so `b` must not have one anymore.
    AD_CORRECTNESS_CHECK(
        !b.optionalJoinCondition_.has_value() ||
            getRuntimeParameter<
                &RuntimeParameters::optionalJoinConditionEnabled_>(),
        "The condition of an OPTIONAL is passed to the `OptionalJoin` "
        "although the runtime parameter `optional-join-condition-enabled` is "
        "not set.");
    qlever::queryPlanner::throwIfConditionContainsExists(
        b.optionalJoinCondition_);
    return singlePlanVec(makeSubtreePlan<OptionalJoin>(
        _qec, a._qet, b._qet, true, b.optionalJoinCondition_));
  }

  if (auto opt = createJoinWithPathSearch(a, b, jcs)) {
    candidates.push_back(std::move(opt.value()));
    return candidates;
  }

  // Test if one of `a` or `b` is a transitive path to which we can bind the
  // other one.
  if (auto opt = createJoinWithTransitivePath(a, b, jcs)) {
    candidates.push_back(std::move(opt.value()));
  }

  // Test if one of `a` or `b` is a union whose children can each have the joins
  // applied individually. This works for any number of join columns.
  for (SubtreePlan& plan : applyJoinDistributivelyToUnion(a, b, jcs)) {
    candidates.push_back(std::move(plan));
  }

  // Check if one of the two operations is a HAS_PREDICATE_SCAN.
  // If the join column corresponds to the has-predicate scan's
  // subject column we can use a specialized join that avoids
  // loading the full has-predicate predicate.
  if (jcs.size() == 1) {
    if (auto opt = createJoinWithHasPredicateScan(a, b, jcs)) {
      candidates.push_back(std::move(opt.value()));
    }
  }

  // "NORMAL" CASE:
  // The join class takes care of sorting the subtrees if necessary.
  SubtreePlan plan = makeSubtreePlan<Join>(_qec, a._qet, b._qet, jcs);
  mergeSubtreePlanIds(plan, a, b);
  candidates.push_back(std::move(plan));

  return candidates;
}

// _____________________________________________________________________________
std::pair<bool, bool> QueryPlanner::checkSpatialJoin(const SubtreePlan& a,
                                                     const SubtreePlan& b) {
  auto isIncompleteSpatialJoin = [](const SubtreePlan& sj) {
    auto sjCasted = std::dynamic_pointer_cast<const SpatialJoin>(
        sj._qet->getRootOperation());
    return sjCasted != nullptr && !sjCasted->isConstructed();
  };
  return {isIncompleteSpatialJoin(a), isIncompleteSpatialJoin(b)};
}

// _____________________________________________________________________________
auto QueryPlanner::createSpatialJoin(const SubtreePlan& a, const SubtreePlan& b,
                                     const JoinColumns& jcs)
    -> std::optional<SubtreePlan> {
  auto [aIs, bIs] = checkSpatialJoin(a, b);

  // Exactly one of the inputs must be a SpatialJoin that is not yet
  // constructed (see `checkSpatialJoin`).
  if (aIs == bIs) {
    return std::nullopt;
  }

  const SubtreePlan& spatialSubtreePlan = aIs ? a : b;
  const SubtreePlan& otherSubtreePlan = aIs ? b : a;

  std::shared_ptr<Operation> op = spatialSubtreePlan._qet->getRootOperation();
  auto spatialJoin = static_cast<SpatialJoin*>(op.get());
  AD_CORRECTNESS_CHECK(
      !spatialJoin->isConstructed(),
      "checkSpatialJoin only selects a SpatialJoin whose children are not yet "
      "set");

  if (jcs.size() > 1) {
    // If a spatial join operation substitutes a geometric relation filter,
    // we might have multiple spatial joins for different pairs of variables
    // that share some variable.
    if (spatialJoin->getSubstitutesFilterOp()) {
      return std::nullopt;
    }
    // TODO<ullingerc> Handle this case for a non-substitute spatial join (e.g.
    // a `SpatialQuery` as `SERVICE qlss:`, explicitly given by the user's
    // query): If multiple such spatial joins occur on the same pair of
    // variables, all except for one should be rewritten to a FILTER if they
    // request a maximum distance search (for nearest neighbor search this is
    // not possible). This however requires changes to `geof:distance` first.
    AD_THROW(
        "Currently, if both sides of a SpatialJoin are variables, then the"
        "SpatialJoin must be the only connection between these variables");
  }
  ColumnIndex ind = aIs ? jcs[0][1] : jcs[0][0];
  const Variable& var =
      otherSubtreePlan._qet->getVariableAndInfoByColumnIndex(ind).first;

  auto newSpatialJoin = spatialJoin->addChild(otherSubtreePlan._qet, var);

  SubtreePlan plan = makeSubtreePlan<SpatialJoin>(std::move(newSpatialJoin));
  mergeSubtreePlanIds(plan, a, b);
  return plan;
}

// _____________________________________________________________________________
SubtreePlanVec QueryPlanner::createJoinsWithSubstitutes(
    const SubtreePlan& a, const SubtreePlan& b,
    const FiltersAndOptionalSubstitutes& filters) const {
  SubtreePlanVec candidates{allocator()};
  if ((a._idsOfIncludedNodes & b._idsOfIncludedNodes) != 0 ||
      !getJoinColumns(a, b).empty()) {
    return candidates;
  }

  // Join `plan` to `substitute`.
  //
  // NOTE: This also joins on a variable that is possibly undefined in `plan`.
  // This is needed when the filter is the only connection between `a` and `b`
  // (for example, when `b` is an `OPTIONAL` that shares no variable with the
  // rest). The `SpatialJoin` drops the rows where the variable is undefined.
  //
  // TODO<ullingerc> This is wrong when a pattern outside of `a` and `b` binds
  // the variable for these rows (for example, when `b` is a `UNION` with the
  // variable in only one branch, followed by a triple with the variable). It
  // was already wrong before the substitutes were applied here.
  auto join = [this](const SubtreePlan& substitute, const SubtreePlan& plan) {
    auto newPlans = createJoinCandidates(substitute, plan,
                                         getJoinColumns(substitute, plan));
    for (auto& newPlan : newPlans) {
      mergeSubtreePlanIds(newPlan, newPlan, plan);
    }
    return newPlans;
  };

  // Join each substitute none of whose FILTERs is applied to `a` or `b` yet
  // with both of them. (An enforced substitute is complete after `a` and gets
  // no join with `b`, which shares no variable with it.)
  for (const auto& filterAndSubst : filters) {
    if (!filterAndSubst.hasSubstitute() ||
        (filterAndSubst.substitute_->_idsOfIncludedFilters &
         (a._idsOfIncludedFilters | b._idsOfIncludedFilters)) != 0) {
      continue;
    }
    for (const auto& withA : join(filterAndSubst.substitute_.value(), a)) {
      ql::ranges::move(join(withA, b), std::back_inserter(candidates));
    }
  }
  return candidates;
}

// _____________________________________________________________________________
std::optional<SubtreePlan> QueryPlanner::createSemiJoinWithSubstitute(
    const SubtreePlan& plan,
    const FilterAndOptionalSubstitute& filterAndSubst) const {
  // Return `std::nullopt` if `plan` is not deterministic, because its clones
  // below could then have other rows than `plan` itself.
  if (!filterAndSubst.semiJoinVariable_.has_value() ||
      !plan._qet->getRootOperation()->isDeterministic()) {
    return std::nullopt;
  }

  // Find the `base` of `plan` below the semi-joins (a `Filter` of an
  // `ExistsJoin`) directly on top of it, for example for the other filters of
  // a cycle. A `Sort` between two semi-joins (added by an `ExistsJoin` with
  // other join columns than the one below) is skipped.
  //
  // NOTE 1: The values of `base` are a superset of those of `plan`, because a
  // semi-join only removes rows, so the `ExistsJoin` with `plan` below still
  // keeps exactly the right rows. With the clones of `plan` instead, each
  // further semi-join would contain three copies of the previous one, and the
  // size of the tree would grow exponentially with the number of semi-joins.
  //
  // NOTE 2: This still happens for semi-joins with another operation in
  // between (for example, the `SpatialJoin` for one more geometry of a clique
  // of geometric relations).
  const QueryExecutionTree* base = plan._qet.get();
  for (;;) {
    const QueryExecutionTree* tree = base;
    if (std::dynamic_pointer_cast<const Sort>(tree->getRootOperation())) {
      tree = tree->getRootOperation()->getChildren().front();
    }
    auto filter =
        std::dynamic_pointer_cast<const Filter>(tree->getRootOperation());
    auto existsJoin = filter == nullptr
                          ? nullptr
                          : std::dynamic_pointer_cast<const ExistsJoin>(
                                filter->getSubtree()->getRootOperation());
    if (existsJoin == nullptr) {
      break;
    }
    base = existsJoin->getChildren().front();
  }

  // Attach the distinct values of each variable of the filter in `base` as a
  // child to the substitute. For example, for `geof:sfContains(?x, ?y)`, this
  // gives a `SpatialJoin` of the distinct values of `?x` and `?y` in `base`,
  // with one row per pair of values in the relation.
  //
  // NOTE 1: Without the `Distinct`, a value that occurs in `k` rows of `base`
  // would occur `k` times in a column, and the `SpatialJoin` would return each
  // pair of values as often as the product of their numbers of occurrences.
  //
  // NOTE 2: Each column is stripped from a clone of `base` (see
  // `makeTreeWithStrippedColumns`), so that each operation occurs only once in
  // the tree (for example, with its own runtime information). If the stripping
  // adds a `StripColumns` on top, the clone has the same cache key as `base`,
  // so `base` is usually computed only once (not if its result is too large
  // for the cache).
  SubtreePlan substitute = filterAndSubst.substitute_.value();
  for (const auto* variable :
       filterAndSubst.filter_.expression_.containedVariables()) {
    auto stripped = QueryExecutionTree::makeTreeWithStrippedColumns(
        base->clone(), std::set<Variable>{*variable});
    SubtreePlan column{QueryExecutionTree::createDistinctTree(
        stripped,
        std::array<ColumnIndex, 1>{stripped->getVariableColumn(*variable)})};
    auto candidates = createJoinCandidates(substitute, column,
                                           getJoinColumns(substitute, column));
    AD_CORRECTNESS_CHECK(!candidates.empty());
    substitute = std::move(candidates.front());
  }

  // Keep the rows of `plan` that are also in the result of the substitute, via
  // an `ExistsJoin` and a `Filter` on its added column (like for `FILTER
  // EXISTS`). The `Filter` gets the descriptor of the original filter.
  const auto& exists = filterAndSubst.semiJoinVariable_.value();
  auto existsJoin =
      makeExecutionTree<ExistsJoin>(_qec, plan._qet, substitute._qet, exists);
  return makeSubtreePlan<Filter>(
      _qec, std::move(existsJoin),
      sparqlExpression::SparqlExpressionPimpl{
          std::make_unique<sparqlExpression::VariableExpression>(exists),
          filterAndSubst.filter_.expression_.getDescriptor()});
}

// _____________________________________________________________________________________________________________________

namespace {
// Helper function that maps the indices from the unions' columns to the
// children's columns if possible. Otherwise the entry in `jcs` is dropped.
std::pair<QueryPlanner::JoinColumns, QueryPlanner::JoinColumns>
mapColumnsInUnion(size_t columnIndex, const Union& unionOperation,
                  const QueryPlanner::JoinColumns& jcs) {
  QueryPlanner::JoinColumns leftMapping{jcs.get_allocator()};
  leftMapping.reserve(jcs.size());
  QueryPlanner::JoinColumns rightMapping{jcs.get_allocator()};
  rightMapping.reserve(jcs.size());
  auto mapColumns = [columnIndex, &unionOperation](
                        bool isLeft, std::array<ColumnIndex, 2> columns)
      -> std::optional<std::array<ColumnIndex, 2>> {
    ColumnIndex& column = columns.at(columnIndex);
    auto tmp = unionOperation.getOriginalColumn(isLeft, column);
    if (tmp.has_value()) {
      column = tmp.value();
      return columns;
    }
    return std::nullopt;
  };
  for (const auto& joinColumns : jcs) {
    if (auto mappedColumn = mapColumns(true, joinColumns)) {
      leftMapping.push_back(mappedColumn.value());
    }
    if (auto mappedColumn = mapColumns(false, joinColumns)) {
      rightMapping.push_back(mappedColumn.value());
    }
  }
  return {std::move(leftMapping), std::move(rightMapping)};
}

// Helper function that clones a SubtreePlan with a new QueryExecutionTree.
SubtreePlan cloneWithNewTree(const SubtreePlan& plan,
                             std::shared_ptr<QueryExecutionTree> newTree) {
  SubtreePlan newPlan = plan;
  newPlan._qet = std::move(newTree);
  return newPlan;
}

// Return the `child` of `unionOperation`, with the variables that the
// `unionOperation` hides (because it is the root of a subquery) also hidden.
// Otherwise a join with the child would also join on (or duplicate) these
// variables.
std::shared_ptr<QueryExecutionTree> childWithHiddenVariablesHidden(
    const Union& unionOperation,
    const std::shared_ptr<QueryExecutionTree>& child) {
  const auto& visibleInUnion =
      unionOperation.getExternallyVisibleVariableColumns();
  std::vector<Variable> visibleVariables;
  ql::ranges::copy(
      child->getVariableColumns() | ql::views::keys |
          ql::views::filter([&visibleInUnion](const Variable& var) {
            return visibleInUnion.contains(var);
          }),
      std::back_inserter(visibleVariables));
  if (visibleVariables.size() == child->getVariableColumns().size()) {
    return child;
  }
  // The child might be shared with other plans, so we must not modify it.
  auto result = child->clone();
  result->getRootOperation()->setSelectedVariablesForSubquery(visibleVariables);
  return result;
}
}  // namespace

// _____________________________________________________________________________________________________________________
auto QueryPlanner::applyJoinDistributivelyToUnion(
    const SubtreePlan& a, const SubtreePlan& b,
    const JoinColumns& jcs) const -> SubtreePlanVec {
  AD_CORRECTNESS_CHECK(!jcs.empty());
  AD_CORRECTNESS_CHECK(a.type == SubtreePlan::BASIC &&
                       b.type == SubtreePlan::BASIC);
  SubtreePlanVec candidates{allocator()};
  // Disable this optimization.
  if (!getRuntimeParameter<&RuntimeParameters::enableDistributiveUnion_>()) {
    return candidates;
  }
  auto findCandidates = [this, &candidates, &jcs](const SubtreePlan& thisPlan,
                                                  const SubtreePlan& other,
                                                  bool flipped) {
    auto unionOperation =
        std::dynamic_pointer_cast<Union>(thisPlan._qet->getRootOperation());

    // Prevent multiplying out two `UNION`s that are joined with each other.
    // This can create too many possibilities and make the query planner run out
    // of memory and crash the system.
    if (!unionOperation ||
        std::dynamic_pointer_cast<Union>(other._qet->getRootOperation())) {
      return;
    }

    // Don't distribute over a UNION if the other operand is non-deterministic
    // (e.g. contains BIND(BNODE(...))). Cloning a non-deterministic tree would
    // produce a copy with the same cache key but potentially different results.
    if (!other._qet->getRootOperation()->isDeterministic()) {
      return;
    }

    // Don't distribute over a UNION that has a LIMIT or OFFSET attached to it.
    // Such a LIMIT/OFFSET applies to the union of both children and can neither
    // be pushed into the individual children nor be applied to the result of
    // the join, so the optimization is simply not applicable here.
    if (!unionOperation->getLimitOffset().isUnconstrained()) {
      return;
    }

    auto findJoinCandidates = [this, flipped](const SubtreePlan& plan1,
                                              const SubtreePlan& plan2,
                                              const JoinColumns& jcs) {
      return createJoinCandidatesAllowEmpty(flipped ? plan2 : plan1,
                                            flipped ? plan1 : plan2, jcs);
    };

    auto [leftMapping, rightMapping] =
        mapColumnsInUnion(flipped, *unionOperation, jcs);

    auto joinedLeft = findJoinCandidates(
        cloneWithNewTree(thisPlan,
                         childWithHiddenVariablesHidden(
                             *unionOperation, unionOperation->leftChild())),
        other, leftMapping);
    auto joinedRight = findJoinCandidates(
        cloneWithNewTree(thisPlan,
                         childWithHiddenVariablesHidden(
                             *unionOperation, unionOperation->rightChild())),
        cloneWithNewTree(other, other._qet->clone()), rightMapping);

    for (const auto& leftPlan : joinedLeft) {
      for (const auto& rightPlan : joinedRight) {
        SubtreePlan candidate =
            makeSubtreePlan<Union>(_qec, leftPlan._qet, rightPlan._qet);
        mergeSubtreePlanIds(candidate, thisPlan, other);
        candidates.push_back(std::move(candidate));
      }
    }
  };
  findCandidates(a, b, false);
  findCandidates(b, a, true);
  return candidates;
}

// _____________________________________________________________________________
QueryPlanner::TransitivePathJoinCols
QueryPlanner::getJoinColumnsForTransitivePath(const JoinColumns& jcs,
                                              bool leftSideTransitivePath) {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  (void)jcs;
  (void)leftSideTransitivePath;
  return TransitivePathJoinCols{std::nullopt, std::nullopt};
#else
  // The index in a pair of join columns from `jcs` of the transitive path side
  // and the other side.
  auto transitivePathIndex = static_cast<size_t>(!leftSideTransitivePath);
  auto otherIndex = static_cast<size_t>(leftSideTransitivePath);

  // The left and the right side are the columns 0 and 1 of the transitive
  // path, a pair for its graph column (index 2) is ignored.
  TransitivePathJoinCols cols;
  for (const auto& jc : jcs) {
    size_t transCol = jc[transitivePathIndex];
    size_t otherCol = jc[otherIndex];
    if (transCol == 0) {
      AD_CORRECTNESS_CHECK(!cols.left.has_value());
      cols.left = otherCol;
    } else if (transCol == 1) {
      AD_CORRECTNESS_CHECK(!cols.right.has_value());
      cols.right = otherCol;
    }
  }
  return cols;
#endif
}

// __________________________________________________________________________________________________________________
auto QueryPlanner::createJoinWithTransitivePath(
    const SubtreePlan& a, const SubtreePlan& b,
    const JoinColumns& jcs) -> std::optional<SubtreePlan> {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  (void)a;
  (void)b;
  (void)jcs;
  return std::nullopt;
#else
  auto aTransPath = std::dynamic_pointer_cast<const TransitivePathBase>(
      a._qet->getRootOperation());
  auto bTransPath = std::dynamic_pointer_cast<const TransitivePathBase>(
      b._qet->getRootOperation());

  if (!(aTransPath || bTransPath)) {
    return std::nullopt;
  }
  const auto& otherTree = aTransPath ? b._qet : a._qet;
  const auto& transPathOperation = aTransPath ? aTransPath : bTransPath;

  // Do not bind the side of a path twice
  if (transPathOperation->isBoundOrId()) {
    return std::nullopt;
  }

  // The columns of `otherTree` that bind the left and the right side of the
  // path. If only the graph variable is joined, the path is not bound.
  auto [leftCol, rightCol] =
      getJoinColumnsForTransitivePath(jcs, aTransPath != nullptr);
  if (!leftCol.has_value() && !rightCol.has_value()) {
    return std::nullopt;
  }
  SubtreePlan plan = makeSubtreePlan(
      transPathOperation->bindSides(otherTree, leftCol, rightCol));
  mergeSubtreePlanIds(plan, a, b);
  return plan;
#endif
}

// _____________________________________________________________________________
auto QueryPlanner::createMaterializedViewJoinReplacements(
    const parsedQuery::BasicGraphPattern& triples) const -> ReplacementPlans {
  ReplacementPlans plans{allocator()};

  // Check if query rewriting is allowed.
  if (_qec->disableMaterializedViewRewriting()) {
    return plans;
  }

  // Materialized view write queries that are allowed for pattern-based
  // rewriting are guaranteed to use no named graph. Rewriting triples inside a
  // `GRAPH ... { ... }` clause or in a query with an active `FROM`/`FROM NAMED`
  // clause would therefore ignore the graph restriction and generate wrong
  // results.
  if (activeGraphVariable_.has_value() ||
      activeDatasetClauses_.activeDefaultGraphs().has_value()) {
    return plans;
  }

  // The `MaterializedViewsManager` provides `IndexScan` instances for all the
  // subsets of `triples` it can rewrite. The individual results do not cover
  // all items of `triples`, instead each has a bitmask of the triple indices
  // it covers (matching `_idsOfIncludedNodes`'s representation).
  auto scans = _qec->materializedViewsManager().makeJoinReplacementIndexScans(
      _qec, triples);
  plans.reserve(triples._triples.size());

  // Convert all the `IndexScan`s to `SubtreePlan`s with the appropriate ids
  // set.
  for (const auto& [scan, coveredTriples] : scans) {
    auto plan = makeSubtreePlan<IndexScan>(scan);
    // This is equivalent to a join between the covered triples, so we must mark
    // all included nodes.
    plan._idsOfIncludedNodes |= coveredTriples;
    size_t numCoveredTriples = absl::popcount(coveredTriples);
    // Empty vectors of replacement plans for smaller numbers of triples.
    for (size_t i = plans.size(); i < numCoveredTriples; ++i) {
      plans.emplace_back(allocator());
    }
    plans.at(numCoveredTriples - 1).push_back(std::move(plan));
  }
  return plans;
}

// ______________________________________________________________________________________
auto QueryPlanner::createJoinWithHasPredicateScan(
    const SubtreePlan& a, const SubtreePlan& b,
    const JoinColumns& jcs) -> std::optional<SubtreePlan> {
  // Check if one of the two operations is a HAS_PREDICATE_SCAN.
  // If the join column corresponds to the has-predicate scan's
  // subject column we can use a specialized join that avoids
  // loading the full has-predicate predicate.
  auto isSuitablePredicateScan = [](const auto& tree, size_t joinColumn) {
    if (joinColumn == 0) {
      auto rootOperation = std::dynamic_pointer_cast<HasPredicateScan>(
          tree._qet->getRootOperation());
      return rootOperation &&
             rootOperation->getType() == HasPredicateScan::ScanType::FULL_SCAN;
    }
    return false;
  };

  const bool aIsSuitablePredicateScan = isSuitablePredicateScan(a, jcs[0][0]);
  const bool bIsSuitablePredicateScan = isSuitablePredicateScan(b, jcs[0][1]);
  if (!(aIsSuitablePredicateScan || bIsSuitablePredicateScan)) {
    return std::nullopt;
  }
  auto hasPredicateScanTree = aIsSuitablePredicateScan ? a._qet : b._qet;
  auto otherTree = aIsSuitablePredicateScan ? b._qet : a._qet;
  size_t otherTreeJoinColumn = aIsSuitablePredicateScan ? jcs[0][1] : jcs[0][0];
  auto qec = otherTree->getRootOperation()->getExecutionContext();
  // Note that this is a new operation.
  auto object = static_cast<HasPredicateScan*>(
                    hasPredicateScanTree->getRootOperation().get())
                    ->getObject()
                    .getVariable();
  auto plan = makeSubtreePlan<HasPredicateScan>(
      qec, std::move(otherTree), otherTreeJoinColumn, std::move(object));
  mergeSubtreePlanIds(plan, a, b);
  return plan;
}

// _____________________________________________________________________
auto QueryPlanner::createJoinWithPathSearch(
    const SubtreePlan& a, const SubtreePlan& b,
    const JoinColumns& jcs) -> std::optional<SubtreePlan> {
  auto aRootOp =
      std::dynamic_pointer_cast<PathSearch>(a._qet->getRootOperation());
  auto bRootOp =
      std::dynamic_pointer_cast<PathSearch>(b._qet->getRootOperation());

  // Exactly one of the two Operations can be a path search.
  if (static_cast<bool>(aRootOp) == static_cast<bool>(bRootOp)) {
    return std::nullopt;
  }
  const PathSearch& pathSearch = aRootOp ? *aRootOp : *bRootOp;
  const SubtreePlan& sibling = aRootOp ? b : a;

  // The path search replaces the join with the sibling, so the sibling must
  // not have any columns other than the join columns.
  if (sibling._qet->getVariableColumns().size() != jcs.size()) {
    return std::nullopt;
  }

  // Only unbound source and target columns can be bound to the sibling, and
  // only to columns that are always defined, because an undefined value would
  // match paths from or to any node.
  std::optional<ColumnIndex> siblingSourceCol;
  std::optional<ColumnIndex> siblingTargetCol;
  for (const auto& [aCol, bCol] : jcs) {
    auto [pathSearchCol, siblingCol] =
        aRootOp ? std::pair{aCol, bCol} : std::pair{bCol, aCol};
    const auto& info =
        sibling._qet->getVariableAndInfoByColumnIndex(siblingCol).second;
    if (info.mightContainUndef_ != ColumnIndexAndTypeInfo::AlwaysDefined) {
      return std::nullopt;
    }
    if (pathSearchCol == pathSearch.getSourceColumn() &&
        !pathSearch.isSourceBound()) {
      siblingSourceCol = siblingCol;
    } else if (pathSearchCol == pathSearch.getTargetColumn() &&
               !pathSearch.isTargetBound()) {
      siblingTargetCol = siblingCol;
    } else {
      return std::nullopt;
    }
  }

  // `jcs` is never empty, so at least one side is bound.
  auto boundPathSearch =
      pathSearch.bindSides(sibling._qet, siblingSourceCol, siblingTargetCol);

  SubtreePlan plan = makeSubtreePlan(boundPathSearch);
  mergeSubtreePlanIds(plan, a, b);
  return plan;
}

// _____________________________________________________________________
void QueryPlanner::QueryGraph::setupGraph(
    const SubtreePlanVec& leafOperations,
    const FiltersAndOptionalSubstitutes& filtersAndOptionalSubstitutes) {
  // Prepare the `nodes_` vector for the graph. We have one node for each leaf
  // of what later becomes the `QueryExecutionTree`.
  for (const auto& leafOperation : leafOperations) {
    nodes_.push_back(
        qlm::makeShared<Node>(nodes_.get_allocator(), &leafOperation));
  }

  // Set up a hash map from variables to nodes that contain this variable.
  const ad_utility::HashMap<Variable, std::vector<Node*>> varToNode = [this]() {
    ad_utility::HashMap<Variable, std::vector<Node*>> result;
    for (const auto& node : nodes_) {
      const auto& variableColumns = node->plan_->_qet->getVariableColumns();
      // Make sure plans with the same id without variables count as
      // connected.
      if (variableColumns.empty()) {
        // Dummy variable that can not be created using the SPARQL grammar.
        result[Variable{absl::StrCat("??", node->plan_->_idsOfIncludedNodes),
                        false}]
            .push_back(node.get());
      }
      for (const auto& var : variableColumns | ql::views::keys) {
        result[var].push_back(node.get());
      }
    }
    return result;
  }();
  // Set up a hash map from nodes to their adjacentNodes_. Two nodes are
  // adjacent if they share a variable. The adjacentNodes_ are stored as hash
  // sets so we don't need to worry about duplicates.
  ad_utility::HashMap<Node*, ad_utility::HashSet<Node*>> adjacentNodes =
      [&varToNode, &filtersAndOptionalSubstitutes]() {
        ad_utility::HashMap<Node*, ad_utility::HashSet<Node*>> result;
        for (auto& nodesThatContainSameVar : varToNode | ql::views::values) {
          // TODO<C++23> Use ql::views::cartesian_product
          for (auto* n1 : nodesThatContainSameVar) {
            for (auto* n2 : nodesThatContainSameVar) {
              if (n1 != n2) {
                result[n1].insert(n2);
                result[n2].insert(n1);
              }
            }
          }
        }

        // Add additional edges to the graph representing the connections
        // between variables given by joins substituting cartesian product +
        // filter.
        for (auto& [filter, substitute, forceSubstitution, semiJoinVariable] :
             filtersAndOptionalSubstitutes) {
          if (!substitute.has_value()) {
            // This filter cannot be substituted: add no edges.
            continue;
          }
          absl::InlinedVector<const Variable*, 4> varsToBeConnected;

          const auto& substituteVariables =
              substitute.value()
                  ._qet->getRootOperation()
                  ->getExternallyVisibleVariableColumns();

          for (auto var : filter.expression_.containedVariables()) {
            if (varToNode.contains(*var)) {
              varsToBeConnected.push_back(var);
              AD_CORRECTNESS_CHECK(substituteVariables.contains(*var));
            }
          }

          if (varsToBeConnected.size() < 2) {
            // There is no variables to connect, because this filter has one or
            // zero variables.
            continue;
          }

          AD_CORRECTNESS_CHECK(substituteVariables.size() ==
                               varsToBeConnected.size());

          auto first = varsToBeConnected[0];
          for (size_t i = 1; i < varsToBeConnected.size(); i++) {
            auto second = varsToBeConnected[i];

            for (auto [n1, n2] :
                 ::ranges::views::cartesian_product(varToNode.at(*first),
                                                    varToNode.at(*second)) |
                     ::ranges::views::filter([](const auto& pair) {
                       return std::get<0>(pair) != std::get<1>(pair);
                     })) {
              result[n1].insert(n2);
              result[n2].insert(n1);
            }
            first = second;
          }
        }
        return result;
      }();
  // For each node move the set of adjacentNodes_ from the global hash map to
  // the node itself.
  for (const auto& node : nodes_) {
    if (adjacentNodes.contains(node.get())) {
      node->adjacentNodes_ = std::move(adjacentNodes.at(node.get()));
    }
  }
}

// _______________________________________________________________
void QueryPlanner::QueryGraph::dfs(Node* startNode, size_t componentIndex) {
  // Simple recursive DFS.
  if (startNode->visited_) {
    return;
  }
  startNode->componentIndex_ = componentIndex;
  startNode->visited_ = true;
  for (auto* adjacentNode : startNode->adjacentNodes_) {
    dfs(adjacentNode, componentIndex);
  }
}
// _______________________________________________________________
qlm::vector<size_t> QueryPlanner::QueryGraph::dfsForAllNodes() {
  qlm::vector<size_t> result{nodes_.get_allocator()};
  size_t nextIndex = 0;
  for (const auto& node : nodes_) {
    if (node->visited_) {
      // The node is part of a connected component that was already found.
      result.push_back(node->componentIndex_);
    } else {
      // The node is part of a yet unknown component, run a DFS.
      dfs(node.get(), nextIndex);
      result.push_back(node->componentIndex_);
      ++nextIndex;
    }
  }
  return result;
}

// _____________________________________________________________________________
void QueryPlanner::checkCancellation(
    ad_utility::source_location location) const {
  cancellationHandle_->throwIfCancelled(location);
}

// _____________________________________________________________________________
qlever::index::GraphFilter<TripleComponent> QueryPlanner::getActiveGraphs()
    const {
  using Filter = qlever::index::GraphFilter<TripleComponent>;
  auto activeGraphs = activeDatasetClauses_.activeDefaultGraphs();
  if (activeGraphs.has_value()) {
    return Filter::Whitelist(std::move(activeGraphs).value());
  }
  if (defaultGraphBehaviour_ ==
      parsedQuery::GroupGraphPattern::GraphVariableBehaviour::NAMED) {
    return Filter::Blacklist(TripleComponent{
        ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI)});
  }
  return Filter::All();
}

// _____________________________________________________________________________
ad_utility::HashSet<Variable>
QueryPlanner::GraphPatternPlanner::getVariablesOfPreviousPatterns() const {
  ad_utility::HashSet<Variable> variables;
  // The triples have not been turned into plans yet.
  candidateTriples_.collectAllContainedVariables(variables);
  for (const auto& row : candidatePlans_) {
    AD_CORRECTNESS_CHECK(!row.empty());
    // All plans of a row bind the same variables, up to internal ones, see the
    // TODO in `visitGroupOptionalOrMinus`.
    for (const auto& variable :
         row.front()._qet->getVariableColumns() | ql::views::keys) {
      variables.insert(variable);
    }
  }
  // The index scan of a triple inside of `GRAPH ?g {...}` has a column for
  // `?g`, but only once the triple is planned (contains-word and materialized
  // views are not allowed inside a `GRAPH` clause). The planned triples are
  // among the `candidatePlans_` and have this column, but the triples in
  // `candidateTriples_` are not planned yet.
  if (const auto& graphVariable = planner_.activeGraphVariable_;
      graphVariable.has_value() && !candidateTriples_._triples.empty()) {
    variables.insert(graphVariable.value());
  }
  return variables;
}

// _____________________________________________________________________________
void QueryPlanner::GraphPatternPlanner::applyOptionalJoinConditionToGroup(
    SubtreePlanVec& candidates,
    const ad_utility::HashSet<Variable>& variablesOfLeftSideOfOptional,
    qlever::queryPlanner::ConditionInGroupReason reason) {
  // All plans that have a condition have the same one (a plan without one is
  // the case in the NOTE in `applyRemainingFilters`), so the warning is created
  // for the first of them only.
  auto firstPlanWithCondition =
      ql::ranges::find_if(candidates, [](const SubtreePlan& plan) {
        return plan.optionalJoinCondition_.has_value();
      });
  if (firstPlanWithCondition != candidates.end()) {
    planner_.warnings_.push_back(
        qlever::queryPlanner::getOptionalJoinConditionWarning(
            firstPlanWithCondition->optionalJoinCondition_.value(),
            variablesOfLeftSideOfOptional,
            makeIsAlwaysDefined(*firstPlanWithCondition), reason));
  }
  for (auto& plan : candidates) {
    if (auto condition = std::exchange(plan.optionalJoinCondition_, {})) {
      SubtreePlan newPlan = makeSubtreePlan<Filter>(
          qec_, plan._qet, std::move(condition.value()));
      mergeSubtreePlanIds(newPlan, newPlan, plan);
      newPlan.type = plan.type;
      plan = std::move(newPlan);
    }
  }
}

// _____________________________________________________________________________
bool QueryPlanner::GraphPatternPlanner::handleUnconnectedMinusOrOptional(
    SubtreePlanVec& candidates, bool isGraphVariableInScopeOnBothSidesOfMinus) {
  using enum SubtreePlan::Type;
  auto type = candidates[0].type;
  if (type != MINUS && type != OPTIONAL) {
    return false;
  }
  // Inside `GRAPH ?g {...}` the patterns are evaluated per graph, so an
  // OPTIONAL has to be joined on `?g` if the previous patterns bind it, see
  // `getVariablesOfPreviousPatterns`.
  //
  // For a MINUS on the other hand, `?g` only counts as a shared variable if it
  // is in scope on both sides without the implicit graph columns of the index
  // scans. Otherwise, the MINUS would remove all rows of every graph in which
  // its pattern matches. If the MINUS is connected via other variables, it
  // is still joined on `?g`, as the patterns are evaluated per graph.
  auto previousVariables = getVariablesOfPreviousPatterns();
  if (const auto& graphVariable = planner_.activeGraphVariable_;
      graphVariable.has_value() && type == MINUS &&
      !isGraphVariableInScopeOnBothSidesOfMinus) {
    previousVariables.erase(graphVariable.value());
  }
  bool areVariablesUnconnected = ql::ranges::none_of(
      candidates[0]._qet->getVariableColumns() | ql::views::keys,
      [&previousVariables](const Variable& var) {
        return previousVariables.contains(var);
      });
  if (!areVariablesUnconnected) {
    // A connected OPTIONAL is joined with an `OptionalJoin`, which only
    // evaluates the condition if the runtime parameter is set. Otherwise, the
    // condition is applied to the group with a warning.
    if (type == OPTIONAL &&
        !getRuntimeParameter<
            &RuntimeParameters::optionalJoinConditionEnabled_>()) {
      applyOptionalJoinConditionToGroup(
          candidates, previousVariables,
          qlever::queryPlanner::ConditionInGroupReason::ParameterNotSet);
    }
    return false;
  }
  // A MINUS clause that doesn't share any variable with the preceding
  // patterns behaves as if it isn't there.
  if (type == MINUS) {
    planner_.warnings_.emplace_back(
        "A MINUS clause that shares no variables with the patterns before it "
        "has no effect and is ignored. Use FILTER NOT EXISTS if you want to "
        "remove all results whenever the pattern of the MINUS clause matches.");
    return true;
  }
  // There is no `OptionalJoin`, which could evaluate the condition of the
  // OPTIONAL, so the condition is applied to the group with a warning.
  //
  // TODO<ninofrey> Evaluate the condition on all pairs of a row of the
  // preceding patterns and a row of the OPTIONAL, as the SPARQL standard
  // requires.
  applyOptionalJoinConditionToGroup(
      candidates, previousVariables,
      qlever::queryPlanner::ConditionInGroupReason::NoSharedVariable);
  // An OPTIONAL clause that doesn't share any variable with the preceding
  // patterns behaves as if it is joined with the neutral element.
  //
  // NOTE: The filter and text limit IDs of the plans are deliberately not
  // copied. They originate from the inner scope of the OPTIONAL clause and have
  // already been dealt with completely, copying them was the cause of
  // https://github.com/ad-freiburg/qlever/issues/2194.
  auto& newPlans = candidatePlans_.emplace_back(allocator());
  ql::ranges::for_each(candidates, [this, &newPlans](const SubtreePlan& plan) {
    newPlans.push_back(makeSubtreePlan<NeutralOptional>(qec_, plan._qet));
  });
  return true;
}

// _____________________________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitGroupOptionalOrMinus(
    SubtreePlanVec&& candidates,
    bool isGraphVariableInScopeOnBothSidesOfMinus) {
  // Empty group graph patterns should have been handled previously.
  AD_CORRECTNESS_CHECK(!candidates.empty());

  // Optionals that occur before any of their variables have been bound,
  // actually behave like ordinary (Group)GraphPatterns.
  bool specialCaseHandled = handleUnconnectedMinusOrOptional(
      candidates, isGraphVariableInScopeOnBothSidesOfMinus);

  // All variables seen so far are considered bound and cannot appear as the
  // RHS of a BIND operation. This is also true for variables from OPTIONALs
  // and MINUS clauses (this used to be a bug in an old version of the code).
  //
  // NOTE: The variables are only taken from the `candidates` now, because
  // `handleUnconnectedMinusOrOptional` may have replaced the candidates of an
  // OPTIONAL by plans that apply its condition to the group. These plans have
  // the same variables, but a replaced plan may already be destroyed, together
  // with its `VariableToColumnMap` (for example, if the new `Filter` replaced
  // its child by a prefiltered index scan).
  //
  // TODO<RobinTF> The candidates can differ in their internal variables (e.g.
  // the bounding box columns of a `SpatialJoin`), so taking the variables of
  // the first candidate (here, in `handleUnconnectedMinusOrOptional`, and in
  // `getVariablesOfPreviousPatterns`) is not clean. This should be fixed.
  ql::ranges::for_each(
      candidates[0]._qet->getVariableColumns() | ql::views::keys,
      [this](const Variable& var) { boundVariables_.insert(var); });

  if (specialCaseHandled) {
    return;
  }

  // If our input is not OPTIONAL and not a MINUS, this means that we can still
  // arbitrarily optimize among our candidates and just append our new
  // candidates.
  if (candidates[0].type == SubtreePlan::BASIC) {
    candidatePlans_.push_back(std::move(candidates));

    // We have finished a nested GroupGraphPattern, reset the filter and text
    // limit IDs, s.t. they don't leak into other groups
    for (auto& plan : candidatePlans_.back()) {
      plan._idsOfIncludedFilters = 0;
      plan.idsOfIncludedTextLimits_ = 0;
      plan.idsOfPartiallyAppliedFilters_ = 0;
    }

    return;
  }

  // For OPTIONAL or MINUS, optimization "across" the OPTIONAL or MINUS is
  // forbidden. Optimize all previously collected candidates, and then perform
  // an optional or minus join.
  optimizeCommutatively();
  AD_CORRECTNESS_CHECK(candidatePlans_.size() == 1);
  SubtreePlanVec nextCandidates{allocator()};
  // For each candidate plan, and each plan from the OPTIONAL or MINUS, create
  // a new plan with an optional join. Note that `createJoinCandidates` will
  // whether `b` is from an OPTIONAL or MINUS.
  for (auto& a : candidatePlans_.at(0)) {
    for (auto& b : candidates) {
      a._idsOfIncludedNodes = 1;
      b._idsOfIncludedNodes = 2;
      auto vec = planner_.createJoinCandidates(a, b, boost::none);
      // This is not yet the end of a group (but just an optimization barrier
      // within the group), so we have to remember which filters have already
      // been applied
      for (auto& plan : vec) {
        plan._idsOfIncludedFilters = a._idsOfIncludedFilters;
        plan.idsOfPartiallyAppliedFilters_ = a.idsOfPartiallyAppliedFilters_;
        plan.containsFilterSubstitute_ = a.containsFilterSubstitute_;
        plan.containsBindSubstitute_ = a.containsBindSubstitute_;
      }
      nextCandidates.insert(nextCandidates.end(),
                            ql::make_move_iterator(vec.begin()),
                            ql::make_move_iterator(vec.end()));
    }
  }

  // Keep the best found candidate, which can then be combined with potentially
  // following children, until we hit the next OPTIONAL or MINUS.
  // TODO<joka921> Also keep one candidate per ordering to make even
  // better plans at this step
  AD_CORRECTNESS_CHECK(
      !nextCandidates.empty(),
      "Could not find a single candidate join for two optimized graph "
      "patterns");
  auto idx = planner_.findCheapestExecutionTree(nextCandidates);
  candidatePlans_.clear();
  candidatePlans_.push_back(singlePlanVec(std::move(nextCandidates[idx])));
}

// ____________________________________________________________
void QueryPlanner::GraphPatternPlanner::bindGraphVariableIfUnbound(
    const Variable& graphVar, SubtreePlanVec& candidates) {
  // Inside a `GRAPH ?var {...}` clause the active graphs are exactly the graphs
  // that `?var` ranges over.
  auto graphsCand = SubtreePlan{DistinctGraphs::makeAllGraphs(
      qec_, graphVar, planner_.getActiveGraphs())};
  for (auto& innerCand : candidates) {
    if (!innerCand._qet->getVariableColumns().contains(graphVar)) {
      innerCand = makeSubtreePlan<CartesianProductJoin>(
          planner_._qec, CartesianProductJoin::Children{
                             {graphsCand._qet, innerCand._qet}, allocator()});
    }
    // TODO<metetolga> queries of the form SELECT * { GRAPH ?g { VALUES ?g
    // { <doesnotexist> } } } are not correctly handled.
  }
}

// ____________________________________________________________
template <typename Arg>
void QueryPlanner::GraphPatternPlanner::graphPatternOperationVisitor(Arg& arg) {
  using T = std::decay_t<Arg>;
  planner_.checkCancellation();
  if constexpr (std::is_same_v<T, p::Optional> ||
                std::is_same_v<T, p::GroupGraphPattern>) {
    // If this is a `GRAPH <graph> {...}` clause, then we have to overwrite the
    // default graphs while planning this clause, and reset them when leaving
    // the clause.
    std::optional<ParsedQuery::DatasetClauses> datasetBackup;
    // Reset values back to original value after this.
    absl::Cleanup resetGraphVariable{
        [this, variable = planner_.activeGraphVariable_,
         behaviour = planner_.defaultGraphBehaviour_]() mutable {
          planner_.activeGraphVariable_ = std::move(variable);
          planner_.defaultGraphBehaviour_ = behaviour;
        }};
    auto& activeDatasets = planner_.activeDatasetClauses_;
    if constexpr (std::is_same_v<T, p::GroupGraphPattern>) {
      if (const auto* graphIri =
              std::get_if<TripleComponent::Iri>(&arg.graphSpec_)) {
        datasetBackup = std::exchange(
            activeDatasets,
            activeDatasets.getDatasetClauseForGraphClause(*graphIri));
      } else if (const auto* graphPair = std::get_if<std::pair<
                     Variable, p::GroupGraphPattern::GraphVariableBehaviour>>(
                     &arg.graphSpec_)) {
        datasetBackup = std::exchange(
            activeDatasets,
            activeDatasets.getDatasetClauseForVariableGraphClause());

        // We already have backed up the `activeGraphVariable_` and
        // `defaultGraphBehaviour_`.
        std::tie(planner_.activeGraphVariable_,
                 planner_.defaultGraphBehaviour_) = *graphPair;
      } else {
        AD_CORRECTNESS_CHECK(
            std::holds_alternative<std::monostate>(arg.graphSpec_));
      }
    }

    std::optional<ad_utility::HashSet<Variable>> variablesOfLeftSideOfOptional;
    if constexpr (std::is_same_v<T, p::Optional>) {
      variablesOfLeftSideOfOptional = getVariablesOfPreviousPatterns();
    }
    auto candidates =
        planner_.optimize(&arg._child, variablesOfLeftSideOfOptional);

    if constexpr (std::is_same_v<T, p::GroupGraphPattern>) {
      if (const auto* graphPair = std::get_if<std::pair<
              Variable, p::GroupGraphPattern::GraphVariableBehaviour>>(
              &arg.graphSpec_)) {
        bindGraphVariableIfUnbound(graphPair->first, candidates);
      }
    }

    if constexpr (std::is_same_v<T, p::Optional>) {
      for (auto& c : candidates) {
        c.type = SubtreePlan::OPTIONAL;
      }
    }
    visitGroupOptionalOrMinus(std::move(candidates));
    if (datasetBackup.has_value()) {
      planner_.activeDatasetClauses_ = std::move(datasetBackup.value());
    }
  } else if constexpr (std::is_same_v<T, p::Union>) {
    visitUnion(arg);
  } else if constexpr (std::is_same_v<T, p::Subquery>) {
    visitSubquery(arg);
  } else if constexpr (std::is_same_v<T, p::TransPath>) {
    return visitTransitivePath(arg);
  } else if constexpr (std::is_same_v<T, p::Values>) {
    SubtreePlan valuesPlan = makeSubtreePlan<Values>(qec_, arg._inlineValues);
    visitGroupOptionalOrMinus(singlePlanVec(std::move(valuesPlan)));
  } else if constexpr (std::is_same_v<T, p::Service>) {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
    SubtreePlan servicePlan = makeSubtreePlan<Service>(qec_, arg);
    visitGroupOptionalOrMinus(singlePlanVec(std::move(servicePlan)));
#else
    throw std::runtime_error(
        "SERVICE is not supported in this restricted version of QLever");
#endif
  } else if constexpr (std::is_same_v<T, p::Load>) {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
    SubtreePlan loadPlan = makeSubtreePlan<Load>(qec_, arg);
    visitGroupOptionalOrMinus(singlePlanVec(std::move(loadPlan)));
#else
    throw std::runtime_error(
        "LOAD is not supported in this restricted version of QLever");
#endif
  } else if constexpr (std::is_same_v<T, p::Bind>) {
    visitBind(arg);
  } else if constexpr (std::is_same_v<T, p::Minus>) {
    const auto& graphVariable = planner_.activeGraphVariable_;
    bool isGraphVariableInScopeOnBothSides =
        graphVariable.has_value() &&
        ad_utility::contains(arg.visibleVariables_, graphVariable.value()) &&
        ad_utility::contains(arg.visibleVariablesOfPrecedingPatterns_,
                             graphVariable.value());
    auto candidates = planner_.optimize(&arg._child);
    for (auto& c : candidates) {
      c.type = SubtreePlan::MINUS;
    }
    visitGroupOptionalOrMinus(std::move(candidates),
                              isGraphVariableInScopeOnBothSides);
  } else if constexpr (std::is_same_v<T, p::PathQuery>) {
    visitPathSearch(arg);
  } else if constexpr (std::is_same_v<T, p::Describe>) {
    visitDescribe(arg);
  } else if constexpr (std::is_same_v<T, p::SpatialQuery>) {
    visitSpatialSearch(arg);
  } else if constexpr (std::is_same_v<T, p::TextSearchQuery>) {
    visitTextSearch(arg);
  } else if constexpr (std::is_same_v<T, p::ExternalValuesQuery>) {
    visitExternalValues(arg);
  } else if constexpr (std::is_same_v<T, p::RowNumberQuery>) {
    visitRowNumber(arg);
  } else if constexpr (std::is_same_v<T, p::NamedCachedResult>) {
    visitNamedCachedResult(arg);
  } else if constexpr (std::is_same_v<T, p::MaterializedViewQuery>) {
    visitMaterializedViewQuery(arg);
  } else {
    static_assert(std::is_same_v<T, p::BasicGraphPattern>);
    visitBasicGraphPattern(arg);
  }
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitBasicGraphPattern(
    const parsedQuery::BasicGraphPattern& v) {
  // A basic graph patterns consists only of triples. First collect all
  // the bound variables.
  v.collectAllContainedVariables(boundVariables_);

  // Then collect the triples. Transform each triple with a property path to
  // an equivalent form without property path (using `seedFromPropertyPath`).
  for (const auto& triple : v._triples) {
    if (std::holds_alternative<Variable>(triple.p_) ||
        triple.getSimplePredicate().has_value()) {
      candidateTriples_._triples.push_back(triple);
    } else {
      auto children = planner_.seedFromPropertyPath(
          triple.s_, std::get<PropertyPath>(triple.p_), triple.o_);
      for (auto& child : children._graphPatterns) {
        child.visit([self = this](auto& arg) {
          self->graphPatternOperationVisitor(arg);
        });
      }
      // Negated property paths can contain filters
      ql::ranges::move(children._filters,
                       std::back_inserter(rootPattern_->_filters));
    }
    planner_.checkCancellation();
  }
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitBind(const parsedQuery::Bind& v) {
  if (boundVariables_.contains(v._target)) {
    AD_THROW(
        "The target variable of a BIND must not be used before the "
        "BIND clause");
  }
  boundVariables_.insert(v._target);

  // Assumption for now: BIND does not commute. This is always safe.
  optimizeCommutatively();
  AD_CORRECTNESS_CHECK(candidatePlans_.size() == 1);
  auto lastRow = std::move(candidatePlans_.at(0));
  candidatePlans_.at(0).clear();
  for (const auto& a : lastRow) {
    // Consider pushing down the `BIND` into the subtree. Each operation that
    // can provide the `BIND` column itself checks whether it is allowed to do
    // so (e.g. an `IndexScan` of a materialized view checks
    // `disableMaterializedViewRewriting`).
    auto pushedDownPlan = a._qet->makeTreeWithBindColumn(v);
    if (pushedDownPlan.has_value()) {
      // We can replace this `BIND` with a plan that contains an additional
      // column with equivalent values, for example from a materialized view.
      auto plan = a;
      plan._qet = pushedDownPlan.value();
      plan.containsBindSubstitute_ = true;
      candidatePlans_.back().push_back(std::move(plan));
      continue;
    }

    // Add the query plan for the BIND.
    SubtreePlan plan = makeSubtreePlan<Bind>(qec_, a._qet, v);
    plan._idsOfIncludedFilters = a._idsOfIncludedFilters;
    plan.idsOfIncludedTextLimits_ = a.idsOfIncludedTextLimits_;
    plan.idsOfPartiallyAppliedFilters_ = a.idsOfPartiallyAppliedFilters_;
    plan.containsFilterSubstitute_ = a.containsFilterSubstitute_;
    plan.containsBindSubstitute_ = a.containsBindSubstitute_;
    candidatePlans_.back().push_back(std::move(plan));
  }
  // Handle the case where the BIND clause is the first clause (which is
  // equivalent to `lastRow` being empty).
  if (lastRow.empty()) {
    auto neutralElement = makeExecutionTree<NeutralElementOperation>(qec_);
    candidatePlans_.back().push_back(
        makeSubtreePlan<Bind>(qec_, std::move(neutralElement), v));
  }
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitTransitivePath(
    parsedQuery::TransPath& arg) {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  (void)arg;
  throw std::runtime_error(
      "Transitive Paths are not supported in this restricted version of "
      "QLever");
#else
  auto candidatesIn = planner_.optimize(&arg._childGraphPattern);
  SubtreePlanVec candidatesOut{allocator()};

  for (auto& sub : candidatesIn) {
    TransitivePathSide left;
    TransitivePathSide right;

    left.subCol_ = sub._qet->getVariableColumn(arg._innerLeft.getVariable());
    left.value_ = arg._left;
    right.subCol_ = sub._qet->getVariableColumn(arg._innerRight.getVariable());
    right.value_ = arg._right;
    size_t min = arg._min;
    size_t max = arg._max;
    auto transitivePath = TransitivePathBase::makeTransitivePath(
        qec_, std::move(sub._qet), std::move(left), std::move(right), min, max,
        planner_.getActiveGraphs(), planner_.activeGraphVariable_);
    auto plan = makeSubtreePlan<TransitivePathBase>(std::move(transitivePath));
    candidatesOut.push_back(std::move(plan));
  }
  visitGroupOptionalOrMinus(std::move(candidatesOut));
#endif
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitPathSearch(
    parsedQuery::PathQuery& pathQuery) {
  auto config = pathQuery.toPathSearchConfiguration(planner_._qec->getIndex());

  // The path search requires a child graph pattern
  AD_CORRECTNESS_CHECK(pathQuery.childGraphPattern_.has_value());
  SubtreePlanVec candidatesIn =
      planner_.optimize(&pathQuery.childGraphPattern_.value());
  SubtreePlanVec candidatesOut{allocator()};

  for (auto& sub : candidatesIn) {
    auto pathSearch =
        qec_->makeShared<PathSearch>(qec_, std::move(sub._qet), config);
    auto plan = makeSubtreePlan<PathSearch>(std::move(pathSearch));
    candidatesOut.push_back(std::move(plan));
  }
  visitGroupOptionalOrMinus(std::move(candidatesOut));
}

// _______________________________________________________________
SubtreePlan QueryPlanner::getMaterializedViewIndexScanPlan(
    const parsedQuery::MaterializedViewQuery& viewQuery) const {
  return makeSubtreePlan<IndexScan>(
      _qec->materializedViewsManager().makeIndexScan(_qec, viewQuery));
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitMaterializedViewQuery(
    const parsedQuery::MaterializedViewQuery& viewQuery) {
  candidatePlans_.push_back(
      singlePlanVec(planner_.getMaterializedViewIndexScanPlan(viewQuery)));
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitSpatialSearch(
    parsedQuery::SpatialQuery& spatialQuery) {
  auto config = spatialQuery.toSpatialJoinConfiguration();
  if (config.algo_ == SpatialJoinAlgorithm::BOUNDING_BOX) {
    planner_.warnings_.push_back(
        "The spatial search algorithm `<boundingBox>` is deprecated and will "
        "be removed in a future version of QLever. Please use "
        "`<libspatialjoin>` or `<s2>` instead. For more information, please "
        "see the QLever Docs (https://docs.qlever.dev/geosparql/).");
  }

  // If there is no child graph pattern, we need to construct a neutral element
  SubtreePlanVec candidatesIn{allocator()};
  if (spatialQuery.childGraphPattern_.has_value()) {
    candidatesIn = planner_.optimize(&spatialQuery.childGraphPattern_.value());
  } else {
    candidatesIn =
        singlePlanVec(makeSubtreePlan<NeutralElementOperation>(qec_));
  }
  SubtreePlanVec candidatesOut{allocator()};

  for (auto& sub : candidatesIn) {
    // This helper function adds a subtree plan to the output candidates, which
    // either has the child graph pattern as a right child or no child at all.
    // If it has no child at all, the query planner may look for the right child
    // of the SpatialJoin outside of the SERVICE. This is allowed for all joins
    // except for nearest neighbors joins.
    auto addCandidateSpatialJoin = [this, &sub, &config,
                                    &candidatesOut](bool rightVarOutside) {
      std::optional<std::shared_ptr<QueryExecutionTree>> right = std::nullopt;
      if (!rightVarOutside) {
        right = std::move(sub._qet);
      }
      auto spatialJoin =
          qec_->makeShared<SpatialJoin>(qec_, config, std::nullopt, right);
      auto plan = makeSubtreePlan<SpatialJoin>(std::move(spatialJoin));
      candidatesOut.push_back(std::move(plan));
    };

    if (spatialQuery.childGraphPattern_.has_value()) {
      // The version using the child graph pattern
      addCandidateSpatialJoin(false);
    } else {
      // The version without using the child graph pattern (a nearest neighbors
      // search without child graph pattern is already rejected by
      // `SpatialQuery::toSpatialJoinConfiguration`).
      AD_CORRECTNESS_CHECK(
          !std::holds_alternative<NearestNeighborsConfig>(config.task_));
      addCandidateSpatialJoin(true);
    }
  }
  visitGroupOptionalOrMinus(std::move(candidatesOut));
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitTextSearch(
    const parsedQuery::TextSearchQuery& textSearchQuery) {
  auto visitor = [this](auto& arg) -> SubtreePlan {
    using T = std::decay_t<decltype(arg)>;
    static_assert(
        ad_utility::SimilarToAny<T, TextIndexScanForEntityConfiguration,
                                 TextIndexScanForWordConfiguration>);
    using Op = std::conditional_t<
        ad_utility::isSimilar<T, TextIndexScanForEntityConfiguration>,
        TextIndexScanForEntity, TextIndexScanForWord>;
    return makeSubtreePlan<Op>(this->qec_, std::move(arg));
  };
  for (auto config : textSearchQuery.toConfigs(qec_)) {
    candidatePlans_.push_back(singlePlanVec(std::visit(visitor, config)));
  }
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitExternalValues(
    const parsedQuery::ExternalValuesQuery& externalValuesQuery) {
  auto externalValues =
      qec_->makeShared<ExternalValues>(qec_, externalValuesQuery);
  auto candidate = makeSubtreePlan<ExternalValues>(std::move(externalValues));
  visitGroupOptionalOrMinus(singlePlanVec(std::move(candidate)));
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitRowNumber(
    parsedQuery::RowNumberQuery& rowNumberQuery) {
  // Require all variables of the `ORDER BY` of the sorted subquery (see
  // `RowNumberQuery::validate`) to be bound (the row numbers depend on the
  // order).
  //
  // NOTE: The flag is a member of the `ParsedQuery` of this subquery and only
  // read when planning its `ORDER BY` clause, so it does not leak into nested
  // subqueries or row number services, which have their own `ParsedQuery`.
  AD_CORRECTNESS_CHECK(rowNumberQuery.childGraphPattern_.has_value());
  std::get<parsedQuery::Subquery>(
      rowNumberQuery.childGraphPattern_->_graphPatterns.at(0))
      .get()
      .orderByVariablesMustBeBound_ = true;

  // Plan the subquery and add the row numbers on top of its cheapest plan.
  SubtreePlan child =
      optimizeSingle(&rowNumberQuery.childGraphPattern_.value());
  auto candidate = makeSubtreePlan<RowNumber>(
      qec_, std::move(child._qet), rowNumberQuery.rowNumberVariable_.value(),
      rowNumberQuery.offset_);
  visitGroupOptionalOrMinus(singlePlanVec(std::move(candidate)));
}

// _____________________________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitNamedCachedResult(
    const parsedQuery::NamedCachedResult& arg) {
  auto candidate =
      makeSubtreePlan(planner_._qec->namedResultCache().getOperation(
          arg.identifier(), planner_._qec));
  visitGroupOptionalOrMinus(singlePlanVec(std::move(candidate)));
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitUnion(parsedQuery::Union& arg) {
  // TODO<joka921> here we could keep all the candidates, and create a
  // "sorted union" by merging as additional candidates if the inputs
  // are presorted.
  SubtreePlan left = optimizeSingle(&arg._child1);
  SubtreePlan right = optimizeSingle(&arg._child2);

  // create a new subtree plan
  SubtreePlan candidate =
      makeSubtreePlan<Union>(planner_._qec, left._qet, right._qet);
  visitGroupOptionalOrMinus(singlePlanVec(std::move(candidate)));
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitSubquery(
    parsedQuery::Subquery& arg) {
  std::optional<Variable> outerGraphVariable = planner_.activeGraphVariable_;
  absl::Cleanup resetActiveGraphs{[this, &outerGraphVariable]() mutable {
    // Reset back to original
    planner_.activeGraphVariable_ = std::move(outerGraphVariable);
  }};

  ParsedQuery& subquery = arg.get();
  const auto& select = subquery.selectClause();
  std::optional<Variable> internalGraphVariable;
  if (outerGraphVariable.has_value() && !select.isAsterisk() &&
      !ad_utility::contains(select.getSelectedVariables(),
                            outerGraphVariable.value())) {
    internalGraphVariable = planner_.generateUniqueVarName();
    planner_.activeGraphVariable_ = internalGraphVariable;
  }
  // TODO<joka921> We currently do not optimize across subquery borders
  // but abuse them as "optimization hints". In theory, one could even
  // remove the ORDER BY clauses of a subquery if we can prove that
  // the results will be reordered anyway.

  // For a subquery, make sure that one optimal result for each ordering
  // of the result (by a single column) is contained.
  auto candidatesForSubquery = planner_.createExecutionTrees(subquery, true);
  // Make sure that variables that are not selected by the subquery are not
  // visible.

  // Conceptually this just "renames" the internal graph variable to the
  // outer graph variable. Using a `Bind` for this is more expensive than
  // necessary, but it's the best we can do for now.
  auto renameInternalVariable = [&internalGraphVariable, &outerGraphVariable,
                                 this](SubtreePlan& plan) {
    if (internalGraphVariable.has_value() &&
        plan._qet->getVariableColumns().contains(
            internalGraphVariable.value())) {
      using namespace sparqlExpression;
      parsedQuery::Bind bindGraphVar{
          SparqlExpressionPimpl{std::make_unique<VariableExpression>(
                                    internalGraphVariable.value()),
                                internalGraphVariable.value().name()},
          outerGraphVariable.value()};
      plan._qet = makeExecutionTree<Bind>(qec_, plan._qet, bindGraphVar);
    }
  };
  auto setSelectedVariables = [&select, &internalGraphVariable,
                               &renameInternalVariable](SubtreePlan& plan) {
    const auto& selected = select.getSelectedVariables();
    std::set<Variable> selectedVariables{selected.begin(), selected.end()};
    if (internalGraphVariable.has_value()) {
      selectedVariables.insert(internalGraphVariable.value());
    }
    if (getRuntimeParameter<&RuntimeParameters::stripColumns_>()) {
      plan._qet = QueryExecutionTree::makeTreeWithStrippedColumns(
          std::move(plan._qet), selectedVariables, HideStrippedColumns::True);
    } else {
      plan._qet->getRootOperation()->setSelectedVariablesForSubquery(
          {selectedVariables.begin(), selectedVariables.end()});
    }
    renameInternalVariable(plan);
  };
  ql::ranges::for_each(candidatesForSubquery, setSelectedVariables);
  // A subquery must also respect LIMIT and OFFSET clauses
  ql::ranges::for_each(candidatesForSubquery, [&](SubtreePlan& plan) {
    plan._qet->applyLimitOffset(arg.get()._limitOffset, false);
  });
  visitGroupOptionalOrMinus(std::move(candidatesForSubquery));
}
// _______________________________________________________________

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::optimizeCommutatively() {
  auto replacementPlans =
      planner_.createMaterializedViewJoinReplacements(candidateTriples_);
  auto tg = planner_.createTripleGraph(&candidateTriples_);
  auto lastRow =
      planner_
          .fillDpTab(tg, rootPattern_->_filters, rootPattern_->textLimits_,
                     candidatePlans_, std::move(replacementPlans))
          .back();
  candidateTriples_._triples.clear();
  candidatePlans_.clear();
  candidatePlans_.push_back(std::move(lastRow));
  planner_.checkCancellation();
}

// _______________________________________________________________
void QueryPlanner::GraphPatternPlanner::visitDescribe(
    parsedQuery::Describe& describe) {
  auto tree = planner_.createExecutionTree(describe.whereClause_.get(), true);
  // Like for a subquery, LIMIT and OFFSET apply to the WHERE clause.
  tree->applyLimitOffset(describe.whereClause_.get()._limitOffset, false);
  auto describeOp =
      makeSubtreePlan<Describe>(planner_._qec, std::move(tree), describe);
  candidatePlans_.push_back(singlePlanVec(std::move(describeOp)));
  planner_.checkCancellation();
}

// _______________________________________________________________
std::pair<QueryPlanner::ReplacementPlans, bool>
QueryPlanner::findApplicableReplacementPlans(
    ReplacementPlans& allReplacementPlans, uint64_t coveredNodeIds,
    bool useGreedyPlanning) {
  // TODO<ullingerc> This could be hash-map based if we would return the
  // indices in the create helper and pass them as part of `replacementPlans`.

  // Extract the subset of replacement plans that is applicable to the connected
  // component given by `coveredNodeIds`. If a basic graph pattern contains
  // multiple disjunctive connected components, each of them may contain sets of
  // triples that can be rewritten. This extracts the replacement plans for the
  // component that is currently being planned.
  bool hasApplicableReplacementPlans = false;
  ReplacementPlans applicableReplacementPlans{
      allReplacementPlans.get_allocator()};
  for (auto& rPlans : allReplacementPlans) {
    SubtreePlanVec applicable{rPlans.get_allocator()};
    for (auto& plan : rPlans) {
      // Nodes covered by plan must be a subset of the covered nodes.
      if ((plan._idsOfIncludedNodes & coveredNodeIds) ==
          plan._idsOfIncludedNodes) {
        applicable.push_back(std::move(plan));
        hasApplicableReplacementPlans = true;
      }
    }
    applicableReplacementPlans.push_back(std::move(applicable));
  }

  // Filter the plans to be disjunctive for greedy planning. This is done in
  // reversed order of the number of triples they cover, s.t. plans covering
  // more triples are preferred over smaller ones.
  if (useGreedyPlanning) {
    uint64_t nodesCoveredByReplacementPlans = 0;
    for (auto& plans : applicableReplacementPlans | ql::views::reverse) {
      ql::erase_if(plans, [&](SubtreePlan& plan) {
        // Only plans that are kept may block later plans.
        if (plan._idsOfIncludedNodes & nodesCoveredByReplacementPlans) {
          return true;
        }
        nodesCoveredByReplacementPlans |= plan._idsOfIncludedNodes;
        return false;
      });
    }
  }

  return {std::move(applicableReplacementPlans), hasApplicableReplacementPlans};
}

// _______________________________________________________________
void QueryPlanner::prepareReplacementPlansForGreedyPlanner(
    ReplacementPlans& applicableReplacementPlans,
    SubtreePlanVec& connectedComponent) {
  // Remove nodes from the `connectedComponent` that are covered by replacement
  // plans.
  for (const auto& plans : applicableReplacementPlans) {
    for (const auto& plan : plans) {
      ql::erase_if(connectedComponent, [&plan](const auto& c) {
        return (plan._idsOfIncludedNodes & c._idsOfIncludedNodes) != 0;
      });
    }
  }

  // Insert replacement plans as leaf plans.
  for (auto& plans : applicableReplacementPlans) {
    for (auto& plan : plans) {
      connectedComponent.push_back(std::move(plan));
    }
  }
}
