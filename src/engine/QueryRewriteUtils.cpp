// Copyright 2025, University of Freiburg,
// Chair of Algorithms and Data Structures
// Author: Christoph Ullinger <ullingec@cs.uni-freiburg.de>

#include "engine/QueryRewriteUtils.h"

#include <stdexcept>

#include "engine/QueryExecutionTree.h"
#include "engine/filterFacts/Recognizers.h"
#include "engine/operation/SpatialJoin.h"
#include "engine/operation/Values.h"
#include "engine/sparqlExpressions/QueryRewriteExpressionHelpers.h"
#include "engine/sparqlExpressions/RelationalExpressions.h"

namespace {

// A `TripleComponent` geo function operand resolved to a `Variable` (for
// `SpatialJoinConfiguration`) together with, for a fixed value, the one-row
// `VALUES` tree that binds it to a fresh internal variable.
struct ResolvedGeoOperand {
  Variable variable_;
  std::optional<std::shared_ptr<QueryExecutionTree>> child_ = std::nullopt;
};

// _____________________________________________________________________________
ResolvedGeoOperand resolveGeoOperand(
    const TripleComponent& operand, QueryExecutionContext* qec,
    absl::FunctionRef<Variable()> generateUniqueVarName) {
  if (operand.isVariable()) {
    return {operand.getVariable()};
  }
  Variable var = generateUniqueVarName();
  auto tree = makeValuesForSingleValue(qec, var, operand);
  return {std::move(var), std::move(tree)};
}

}  // namespace

// Return the configuration and the operands of a `SpatialJoin` that implements
// the fact of `conjunct` (a `GeoRelation` or a `DistanceBound`), and
// `std::nullopt` if `conjunct` has no such fact.
//
// NOTE: The join type, the maximum distance and the DE-9IM filter pattern
// depend on each other, so they are returned together in a single consistent
// `LibSpatialJoinConfig`.
static std::optional<
    std::pair<LibSpatialJoinConfig, sparqlExpression::GeoFunctionCall>>
getSpatialJoinConfig(const filterFacts::Conjunct& conjunct) {
  if (auto relation = filterFacts::recognizeGeoRelation(conjunct)) {
    return std::pair{LibSpatialJoinConfig{relation->function_, std::nullopt,
                                          relation->pattern_},
                     sparqlExpression::GeoFunctionCall{
                         relation->function_, std::move(relation->a_),
                         std::move(relation->b_)}};
  }
  if (auto bound = filterFacts::recognizeDistanceBound(conjunct)) {
    using enum SpatialJoinType::Enum;
    return std::pair{
        LibSpatialJoinConfig{WITHIN_DIST, bound->maxMeters_, std::nullopt},
        sparqlExpression::GeoFunctionCall{WITHIN_DIST,
                                          std::move(bound->distance_.a_),
                                          std::move(bound->distance_.b_)}};
  }
  return std::nullopt;
}

// _____________________________________________________________________________
std::shared_ptr<SpatialJoin> rewriteFilterToSpatialJoin(
    const SparqlFilter& filter, QueryExecutionContext* qec,
    absl::FunctionRef<Variable()> generateUniqueVarName) {
  // Only a FILTER whose single conjunct is a fact can be rewritten.
  auto conjuncts = filterFacts::canonicalize(filter.expression_);
  if (conjuncts.size() != 1) {
    return nullptr;
  }
  auto configAndCall = getSpatialJoinConfig(conjuncts[0]);
  if (!configAndCall.has_value()) {
    return nullptr;
  }
  auto& [config, call] = configAndCall.value();

  // Report the same variable on both sides as an error (each fact has a
  // variable on at least one side).
  if (call.left_ == call.right_) {
    // TODO<ullingerc> As soon as we have a baseline implementation of
    // `WktGeometricRelation`, replace this `throw` by `return nullptr;`.
    throw std::runtime_error(
        absl::StrCat("Unsupported GeoSPARQL filter: Variable ",
                     call.left_.getVariable().name(),
                     " on both sides. Is this what you intended?"));
  }

  auto left = resolveGeoOperand(call.left_, qec, generateUniqueVarName);
  auto right = resolveGeoOperand(call.right_, qec, generateUniqueVarName);
  return qec->makeShared<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{
          std::move(config), std::move(left.variable_),
          std::move(right.variable_), std::nullopt, PayloadVariables::all(),
          SpatialJoinAlgorithm::LIBSPATIALJOIN, std::nullopt},
      std::move(left.child_), std::move(right.child_), true);
}

// _____________________________________________________________________________
void splitFiltersWithFacts(qlm::vector<SparqlFilter>& filters) {
  qlm::vector<SparqlFilter> result{filters.get_allocator()};
  for (auto& filter : filters) {
    auto conjuncts = filterFacts::canonicalize(filter.expression_);
    bool hasFact = ql::ranges::any_of(conjuncts, [](const auto& conjunct) {
      return getSpatialJoinConfig(conjunct).has_value();
    });

    // Split the FILTER only if one of its conjuncts is a fact.
    //
    // NOTE: This is for efficiency, not for correctness. Splitting every
    // FILTER would also be correct (a FILTER holds iff all its conjuncts
    // hold), but each conjunct would then become its own `Filter` operation
    // and its own filter in the query planning, without any rewrite.
    if (conjuncts.size() > 1 && hasFact) {
      for (auto& conjunct : conjuncts) {
        result.push_back(SparqlFilter{std::move(conjunct.expression_)});
      }
    } else {
      result.push_back(std::move(filter));
    }
  }
  filters = std::move(result);
}
