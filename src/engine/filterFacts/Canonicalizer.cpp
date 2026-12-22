// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/filterFacts/Canonicalizer.h"

#include <cmath>

#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/QueryRewriteExpressionHelpers.h"
#include "engine/sparqlExpressions/RelationalExpressionHelpers.h"
#include "engine/sparqlExpressions/RelationalExpressions.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "parser/ParsedQuery.h"
#include "parser/VariableCounter.h"
#include "util/Algorithm.h"
#include "util/UnitOfMeasurement.h"

namespace filterFacts {

using sparqlExpression::SparqlExpression;
using valueIdComparators::Comparison;

namespace {

// For `BIND(expression AS ?v)`, return true if a FILTER of the group that
// contains `?v` may substitute `expression` for `?v`. This holds if
// `expression` is deterministic, contains no `EXISTS`, and only contains
// variables from `alwaysBound` (the variables that are bound in every row
// before the `BIND`). Then `expression` has the same value at the FILTER as
// at the `BIND` in every row.
//
// NOTE: For example, a variable that is only bound after the `BIND` is unbound
// at the `BIND` (so `?v` is unbound), but bound at the FILTER.
bool canSubstituteForTarget(
    const sparqlExpression::SparqlExpressionPimpl& expression,
    const ad_utility::HashSet<Variable>& alwaysBound) {
  return expression.isDeterministic() &&
         expression.getExistsExpressions().empty() &&
         ql::ranges::all_of(expression.containedVariables(),
                            [&alwaysBound](const Variable* variable) {
                              return alwaysBound.contains(*variable);
                            });
}

// Remove the expressions of the `BIND`s from `defs` whose target is contained
// in `operation`, because `operation` may bind the target in the rows where the
// expression is undefined.
//
// NOTE 1: For example, in `?a <p> ?x . BIND(?x + 1 AS ?v) ?b <q> ?v`, the
// `BIND` leaves `?v` unbound in a row where `?x` is not a number, and the
// triple `?b <q> ?v` then binds `?v` to any object of `<q>`. So a FILTER may
// no longer substitute `?x + 1` for `?v`.
//
// NOTE 2: A later `BIND` cannot bind the target again (the target of a `BIND`
// must not be in scope before it), so its expression may use the target.
//
// NOTE 3: The variables of a named cached result are not known at parse time
// (its body is empty), so it may bind any target.
void removeRedefinedTargets(const parsedQuery::GraphPatternOperation& operation,
                            Definitions& defs) {
  if (defs.expressions_.empty() ||
      std::holds_alternative<parsedQuery::Bind>(operation)) {
    return;
  }
  if (std::holds_alternative<parsedQuery::NamedCachedResult>(operation)) {
    defs.expressions_.clear();
    return;
  }
  parsedQuery::VariableCounter variables;
  variables(operation);
  ql::erase_if(defs.expressions_, [&variables](const auto& definition) {
    return variables.counts().contains(definition.first);
  });
}

// Add the values of each variable of `values` without `UNDEF` in its column to
// `defs`, and the variable to `alwaysBound`. If `defs` already has values for
// the variable, keep only the values that are in both (the `VALUES` clauses
// are joined, with a hash set, so that this is linear in the number of values).
void addValues(const parsedQuery::Values& values, Definitions& defs,
               ad_utility::HashSet<Variable>& alwaysBound) {
  const auto& [variables, rows] = values._inlineValues;
  for (size_t i = 0; i < variables.size(); ++i) {
    auto column =
        ad_utility::transform(rows, [i](const auto& row) { return row.at(i); });
    if (ql::ranges::any_of(column, &TripleComponent::isUndef)) {
      continue;
    }
    alwaysBound.insert(variables[i]);
    auto [it, isNew] = defs.constants_.try_emplace(variables[i], column);
    if (!isNew) {
      ad_utility::HashSet<TripleComponent> inColumn(column.begin(),
                                                    column.end());
      ql::erase_if(it->second, [&inColumn](const auto& value) {
        return !inColumn.contains(value);
      });
    }
  }
}

// Add the definition of `bind` to `defs`. The target of a constant other than
// `UNDEF` is always bound to it, like a `VALUES` clause with a single row. The
// target of any other expression is not always bound (the expression may be
// undefined), so its expression is only added if a FILTER may substitute it
// for the target.
void addBind(const parsedQuery::Bind& bind, Definitions& defs,
             ad_utility::HashSet<Variable>& alwaysBound) {
  auto constant = bind._expression.getConstantValue();
  if (constant.has_value() &&
      !(constant->isId() && constant->getId().isUndefined())) {
    alwaysBound.insert(bind._target);
    defs.constants_.emplace(bind._target,
                            std::vector{std::move(constant).value()});
  } else if (canSubstituteForTarget(bind._expression, alwaysBound)) {
    defs.expressions_.emplace(bind._target, bind._expression.getPimpl());
  }
}

}  // namespace

// _____________________________________________________________________________
Definitions collectDefinitions(
    ql::span<const parsedQuery::GraphPatternOperation> group) {
  Definitions defs;
  // The variables that are always bound by the patterns so far. Only triples,
  // `VALUES` and `BIND`s of constants count (ignoring nested groups etc. is
  // conservative).
  ad_utility::HashSet<Variable> alwaysBound;
  for (const auto& operation : group) {
    removeRedefinedTargets(operation, defs);
    if (const auto* bgp =
            std::get_if<parsedQuery::BasicGraphPattern>(&operation)) {
      bgp->collectAllContainedVariables(alwaysBound);
    } else if (const auto* values =
                   std::get_if<parsedQuery::Values>(&operation)) {
      addValues(*values, defs, alwaysBound);
    } else if (const auto* bind = std::get_if<parsedQuery::Bind>(&operation)) {
      addBind(*bind, defs, alwaysBound);
    }
  }
  return defs;
}

namespace {

// Return `expression`, or the expression of the `BIND` in `defs` if it is a
// variable with such a definition.
const SparqlExpression& resolve(const SparqlExpression& expression,
                                const Definitions& defs) {
  if (auto variable = expression.getVariableOrNullopt()) {
    if (auto it = defs.expressions_.find(variable.value());
        it != defs.expressions_.end()) {
      return resolve(*it->second, defs);
    }
  }
  return expression;
}

// Return the values of `variable` in `defs` (from `VALUES` or a `BIND` of a
// constant), and `std::nullopt` if it has none.
std::optional<std::vector<TripleComponent>> getConstants(
    const Variable& variable, const Definitions& defs) {
  auto it = defs.constants_.find(variable);
  if (it == defs.constants_.end() || it->second.empty()) {
    return std::nullopt;
  }
  return it->second;
}

// Return the possible values of `expression` if it is a constant or a variable
// with values in `defs`, and `std::nullopt` otherwise.
std::optional<std::vector<TripleComponent>> getConstants(
    const SparqlExpression& expression, const Definitions& defs) {
  const auto& resolved = resolve(expression, defs);
  if (auto variable = resolved.getVariableOrNullopt()) {
    return getConstants(variable.value(), defs);
  }
  if (auto constant = resolved.getConstantValue()) {
    return std::vector{std::move(constant).value()};
  }
  return std::nullopt;
}

// Return the possible values of `expression` if it is a number (an `Int` or
// `Double` `Id`, e.g. `500` or `0.5`) or a variable with only numbers in
// `defs`, and `std::nullopt` otherwise (e.g. for the string "500").
std::optional<std::vector<double>> getNumbers(
    const SparqlExpression& expression, const Definitions& defs) {
  auto constants = getConstants(expression, defs);
  if (!constants.has_value()) {
    return std::nullopt;
  }
  std::vector<double> numbers;
  for (const auto& constant : constants.value()) {
    auto number = constant.getNumber();
    if (!number.has_value()) {
      return std::nullopt;
    }
    numbers.push_back(number.value());
  }
  return numbers;
}

// Return the canonical form of `LANG(?x) = c`, `c = LANG(?x)`,
// `LANG(?x) IN (c1, c2, ...)` and `||` of such comparisons for the same `?x`,
// and `std::nullopt` for every other expression.
std::optional<LangEquals> toLangEquals(const SparqlExpression& expression,
                                       const Definitions& defs) {
  using namespace sparqlExpression;
  auto children = expression.children();

  // Merge the constants of the two sides of `||` (`LANG(?x) = "en" ||
  // LANG(?x) = "de"` is `LANG(?x) IN ("en", "de")`).
  if (isOrExpression(expression)) {
    auto left = toLangEquals(*children[0], defs);
    auto right = toLangEquals(*children[1], defs);
    if (!left.has_value() || !right.has_value() || left->var_ != right->var_) {
      return std::nullopt;
    }
    ql::ranges::move(right->rhs_, std::back_inserter(left->rhs_));
    left->exact_ = left->exact_ && right->exact_;
    return left;
  }

  // Find `LANG(?x)` and the operands that it is compared with.
  auto getLangVariable = [&defs](const SparqlExpression& operand) {
    return getVariableFromLangExpression(&resolve(operand, defs));
  };
  bool isEqual = dynamic_cast<const EqualExpression*>(&expression);
  if (!isEqual && !dynamic_cast<const InExpression*>(&expression)) {
    return std::nullopt;
  }
  auto variable = getLangVariable(*children[0]);
  auto constants = children.subspan(1);
  if (isEqual && !variable.has_value()) {
    variable = getLangVariable(*children[1]);
    constants = children.first(1);
  }
  if (!variable.has_value()) {
    return std::nullopt;
  }

  // Collect the values of these operands. The comparison is not exact if an
  // operand has different values in different rows.
  LangEquals result{variable.value(), {}};
  for (const auto& constant : constants) {
    auto values = getConstants(*constant, defs);
    if (!values.has_value()) {
      return std::nullopt;
    }
    result.exact_ =
        result.exact_ &&
        ql::ranges::all_of(values.value(), [&values](const auto& value) {
          return value == values->front();
        });
    ql::ranges::move(values.value(), std::back_inserter(result.rhs_));
  }
  return result;
}

// Return `distance < number` and `distance <= number` as a
// `DistanceComparison`, and `std::nullopt` for every other expression.
std::optional<DistanceComparison> toDistanceComparison(
    const SparqlExpression& expression, const Definitions& defs) {
  // Match `distance op number` for a distance in a unit of length.
  auto op = sparqlExpression::getComparison(expression);
  if (op != Comparison::LT && op != Comparison::LE) {
    return std::nullopt;
  }
  auto call = sparqlExpression::getGeoDistanceExpressionParameters(
      resolve(*expression.children()[0], defs));
  auto numbers = getNumbers(*expression.children()[1], defs);
  if (!call.has_value() || !ad_utility::detail::isLengthUnit(call->unit_) ||
      !numbers.has_value() || numbers->size() != 1) {
    return std::nullopt;
  }

  // Convert the number from the unit of the distance to meters.
  //
  // NOTE: A number in meters is not converted to kilometers and back (which may
  // change it). For the other units, the conversion is exact only up to the
  // rounding of the conversion factor.
  double number = numbers->front();
  double meters =
      call->unit_ == UnitOfMeasurement::METERS
          ? number
          : ad_utility::detail::valueInUnitToKilometer(number, call->unit_) *
                1000;
  return DistanceComparison{Distance{call->left_, call->right_}, op.value(),
                            meters};
}

// Return `variable op number` as a `VariableComparison`, also when the number
// is on the left (then the comparison is turned around), and `std::nullopt`
// for every other expression. The variable is not replaced by its definition,
// because the comparison holds for the variable however it is bound.
std::optional<VariableComparison> toVariableComparison(
    const SparqlExpression& expression, const Definitions& defs) {
  auto op = sparqlExpression::getComparison(expression);
  if (!op.has_value()) {
    return std::nullopt;
  }
  // Return `variableSide comparison numberSide` if `variableSide` is a
  // variable and `numberSide` is a single number.
  auto match = [&defs](
                   const SparqlExpression& variableSide,
                   const SparqlExpression& numberSide,
                   Comparison comparison) -> std::optional<VariableComparison> {
    auto variable = variableSide.getVariableOrNullopt();
    auto numbers = getNumbers(numberSide, defs);
    // A comparison with NaN stays `Opaque`, because NaN cannot be sorted with
    // other numbers.
    if (!variable.has_value() || !numbers.has_value() || numbers->size() != 1 ||
        std::isnan(numbers->front())) {
      return std::nullopt;
    }
    return VariableComparison{std::move(variable).value(), comparison,
                              numbers->front()};
  };
  const SparqlExpression& left = *expression.children()[0];
  const SparqlExpression& right = *expression.children()[1];
  if (auto result = match(left, right, op.value())) {
    return result;
  }
  return match(right, left,
               sparqlExpression::getComparisonForSwappedArguments(op.value()));
}

// Append the comparisons of `expression` to `comparisons` and return true if it
// is a comparison of a variable with a number (but not `!=`), an `IN` of a
// variable with numbers, or an `||` of such expressions. Return false for every
// other expression.
bool collectComparisons(const SparqlExpression& expression,
                        const Definitions& defs,
                        std::vector<VariableComparison>& comparisons) {
  if (sparqlExpression::isOrExpression(expression)) {
    return ql::ranges::all_of(
        expression.children(), [&defs, &comparisons](const auto& child) {
          return collectComparisons(*child, defs, comparisons);
        });
  }
  if (auto comparison = toVariableComparison(expression, defs)) {
    if (comparison->op_ == Comparison::NE) {
      return false;
    }
    comparisons.push_back(std::move(comparison).value());
    return true;
  }
  // `?x IN (1, 2)` has the children `?x`, `1`, and `2`.
  if (dynamic_cast<const sparqlExpression::InExpression*>(&expression)) {
    auto variable = expression.children()[0]->getVariableOrNullopt();
    if (!variable.has_value()) {
      return false;
    }
    for (const auto& child : expression.children().subspan(1)) {
      auto numbers = getNumbers(*child, defs);
      if (!numbers.has_value() || numbers->size() != 1 ||
          std::isnan(numbers->front())) {
        return false;
      }
      comparisons.push_back(VariableComparison{variable.value(), Comparison::EQ,
                                               numbers->front()});
    }
    return true;
  }
  return false;
}

// Return `expression` as a `VariableComparisonDisjunction` if it is one of the
// expressions of `collectComparisons` on a single variable, or the negation
// (`!`) of one. Return `std::nullopt` for every other expression.
std::optional<VariableComparisonDisjunction> toVariableComparisonDisjunction(
    const SparqlExpression& expression, const Definitions& defs) {
  VariableComparisonDisjunction result;
  const SparqlExpression* inner = &expression;
  if (sparqlExpression::isUnaryNegateExpression(expression)) {
    result.isNegated_ = true;
    inner = expression.children()[0].get();
  }
  // `?x IN ()` has no comparisons. It is always false and stays `Opaque`.
  if (!collectComparisons(*inner, defs, result.comparisons_) ||
      result.comparisons_.empty()) {
    return std::nullopt;
  }
  // All comparisons must have the same variable, unlike `?x > 5 || ?y < 3`.
  const Variable& variable = result.comparisons_.front().variable_;
  if (!ql::ranges::all_of(result.comparisons_,
                          [&variable](const VariableComparison& comparison) {
                            return comparison.variable_ == variable;
                          })) {
    return std::nullopt;
  }
  return result;
}

// Return the canonical form of a single conjunct: one of the comparisons
// above, or `Opaque` for every other expression. A comparison of `LANG(?x)`
// never matches the others. A distance is tried before a variable, so that
// `?d < 500` for `BIND(geof:distance(?a, ?b) AS ?d)` stays a distance. A single
// comparison is tried before a disjunction, so that it stays one.
std::variant<DistanceComparison, VariableComparison,
             VariableComparisonDisjunction, LangEquals, Opaque>
toCanonicalForm(const SparqlExpression& expression, const Definitions& defs) {
  if (auto langEquals = toLangEquals(expression, defs)) {
    return std::move(langEquals).value();
  }
  if (auto comparison = toDistanceComparison(expression, defs)) {
    return std::move(comparison).value();
  }
  if (auto comparison = toVariableComparison(expression, defs)) {
    return std::move(comparison).value();
  }
  if (auto disjunction = toVariableComparisonDisjunction(expression, defs)) {
    return std::move(disjunction).value();
  }
  return Opaque{};
}

}  // namespace

// _____________________________________________________________________________
std::vector<Conjunct> canonicalize(
    const sparqlExpression::SparqlExpressionPimpl& filter,
    const Definitions& defs) {
  return ad_utility::transform(
      filter.splitConjunction(),
      [&defs](sparqlExpression::SparqlExpressionPimpl conjunct) {
        auto canonical = toCanonicalForm(*conjunct.getPimpl(), defs);
        return Conjunct{std::move(conjunct), std::move(canonical)};
      });
}

}  // namespace filterFacts
