// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONPLANNING_H
#define QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONPLANNING_H

#include <absl/functional/function_ref.h>

#include <optional>
#include <string>

#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "rdfTypes/Variable.h"
#include "util/HashSet.h"

// By the SPARQL standard, `A OPTIONAL { B FILTER(expr) }` is
// `LeftJoin(A, B, expr)`, so `expr` has to be evaluated on the joined rows
// and not on the rows of `B` alone. This module decides for which FILTERs
// this makes a difference.

namespace qlever::queryPlanner {

// Return true iff `filter`, one of the outermost FILTERs of an OPTIONAL
// group, has to be evaluated on the joined rows. This is the case if it uses
// a variable that can have a different value in the joined row than in the
// row of the group:
// - `variablesOfLeftSide`: the variables of the patterns that precede the
//   OPTIONAL. Only they can get a value from the left side.
// - `isAlwaysDefinedInGroup`: whether a variable is never UNDEF in the result
//   of the group. Then both sides of the join agree on its value.
//
// Throw a `NotSupportedException` if the argument of an `EXISTS` in `filter`
// uses such a variable, because the `ExistsJoin` is computed on the group
// alone.
bool isPartOfOptionalJoinCondition(
    const sparqlExpression::SparqlExpressionPimpl& filter,
    const ad_utility::HashSet<Variable>& variablesOfLeftSide,
    absl::FunctionRef<bool(const Variable&)> isAlwaysDefinedInGroup);

// Throw a `NotSupportedException` if the `condition` of an OPTIONAL (the
// conjunction of the FILTERs for which `isPartOfOptionalJoinCondition` returns
// true), which is passed to the `OptionalJoin` or the
// `OptionalJoinWithoutJoinColumns`, contains an `EXISTS`. Do nothing if there
// is no `condition`.
//
// NOTE: The SPARQL standard evaluates such an `EXISTS` on the joined rows, like
// the rest of the condition. A FILTER with an `EXISTS` that uses no variable of
// the left side is not part of the condition, so its `EXISTS` is computed on
// the group as usual. The same holds for a condition that is applied to the
// group instead of being passed to the join, for one of the
// `ConditionInGroupReason`s.
//
// TODO<ninofrey> Evaluate an `EXISTS` of the condition on the joined rows.
void throwIfConditionContainsExists(
    const std::optional<sparqlExpression::SparqlExpressionPimpl>& condition);

// Check the `condition` of an OPTIONAL that is passed to the `OptionalJoin` or
// the `OptionalJoinWithoutJoinColumns`. Do nothing if there is no `condition`.
// Otherwise, throw a `NotSupportedException` if it contains an `EXISTS` (see
// `throwIfConditionContainsExists`).
//
// NOTE: Without the runtime parameter `optional-join-condition-enabled`,
// `QueryPlanner::handleUnconnectedMinusOrOptional` has already applied the
// condition to the group, so there must be none. This is checked by an
// `AD_CORRECTNESS_CHECK`.
void checkConditionPassedToJoin(
    const std::optional<sparqlExpression::SparqlExpressionPimpl>& condition);

// The reason why the condition of an OPTIONAL, or a FILTER of it, is
// evaluated on the content of the OPTIONAL alone, see
// `getOptionalJoinConditionWarning`.
enum class ConditionInGroupReason {
  // The runtime parameter `optional-join-condition-enabled` is not set, so the
  // planner applies the whole condition to the group.
  ParameterNotSet,
  // The FILTER is computed by a `SpatialJoin` in the group, see the NOTE in
  // `QueryPlanner::applyRemainingFilters`.
  SpatialJoin,
};

// Return the warning for the `condition` of an OPTIONAL (the conjunction of
// the FILTERs for which `isPartOfOptionalJoinCondition` returns true, or one of
// these FILTERs) if it is evaluated on the content of the OPTIONAL alone for
// the given `reason`. The warning names the `condition` and the variables that
// make it part of the condition. The other arguments are the same as for
// `isPartOfOptionalJoinCondition`.
std::string getOptionalJoinConditionWarning(
    const sparqlExpression::SparqlExpressionPimpl& condition,
    const ad_utility::HashSet<Variable>& variablesOfLeftSide,
    absl::FunctionRef<bool(const Variable&)> isAlwaysDefinedInGroup,
    ConditionInGroupReason reason);

}  // namespace qlever::queryPlanner

#endif  // QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONPLANNING_H
