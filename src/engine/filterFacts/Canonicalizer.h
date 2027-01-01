// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_FILTERFACTS_CANONICALIZER_H
#define QLEVER_SRC_ENGINE_FILTERFACTS_CANONICALIZER_H

#include <variant>
#include <vector>

#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "global/ValueIdComparators.h"
#include "parser/GraphPatternOperation.h"
#include "parser/TripleComponent.h"
#include "util/HashMap.h"

// The recognition of facts in FILTERs. Each FILTER is brought into a canonical
// form (`canonicalize`, this file), in which typed facts are recognized (see
// `Recognizers.h`). The rewrites of the query (e.g. to a `SpatialJoin`) only
// use these facts.
//
// NOTE 1: A FILTER can be written in many equivalent ways, for example
// `geof:distance(?a, ?b, unit:M) <= 500`, `geof:distance(?a, ?b) <= 0.5`, or
// as one of several conditions combined with `&&`. A rewrite should not have
// to match each of them.
//
// NOTE 2: The canonical form only models the shapes that the recognizers need.
// Every other expression stays `Opaque`, so it is never rewritten.
namespace filterFacts {

// What is statically known about the variables of a group graph pattern, from
// its `VALUES` and `BIND` clauses (but not from nested groups).
struct Definitions {
  // The values of a variable from the `VALUES` clauses of the group without
  // `UNDEF` in the column of the variable (the values in all of them), or the
  // value of a `BIND` of a constant (see
  // `SparqlExpressionPimpl::getConstantValue`). Every result row of the group
  // binds the variable to one of these values.
  ad_utility::HashMap<Variable, std::vector<TripleComponent>> constants_;
  // The expressions of the other `BIND(e AS ?v)` clauses of the group that are
  // equivalent to their target `?v`: `e` is deterministic, its variables are
  // always bound before the `BIND`, and no later pattern of the group may bind
  // `?v`. The pointers point into the group, which must outlive this struct.
  ad_utility::HashMap<Variable, const sparqlExpression::SparqlExpression*>
      expressions_;
};

// Collect the `Definitions` from the direct children of a group graph pattern.
Definitions collectDefinitions(
    ql::span<const parsedQuery::GraphPatternOperation> group);

// `geof:distance(a_, b_)` in meters. `a_` and `b_` are variables or constants.
struct Distance {
  TripleComponent a_;
  TripleComponent b_;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(Distance, a_, b_)
};

// The comparison `lhs_ op_ rhs_` of a distance with a number `rhs_` (in
// meters), where `op_` is `<` or `<=`.
struct DistanceComparison {
  Distance lhs_;
  valueIdComparators::Comparison op_;
  double rhs_;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(DistanceComparison, lhs_, op_, rhs_)
};

// The comparison `variable_ op_ number_` of a variable with a number, where
// `op_` is any of the six comparisons. A comparison with the number on the
// left, like `35 < ?x`, is turned around (to `?x > 35`).
struct VariableComparison {
  Variable variable_;
  valueIdComparators::Comparison op_;
  double number_;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(VariableComparison, variable_, op_,
                                        number_)
};

// A disjunction (an `||`) of comparisons of the same variable, which holds if
// at least one of them holds. For example, `?x IN (1, 2)` holds if `?x = 1` or
// `?x = 2` holds, and `?x < 10 || ?x > 50` if `?x < 10` or `?x > 50` holds.
// None of the comparisons is `!=`.
struct VariableComparisonDisjunction {
  std::vector<VariableComparison> comparisons_;
  // Whether the disjunction is negated, so that it holds if none of the
  // comparisons holds. For example `?x NOT IN (1, 2)` or `!(?x > 35)`.
  bool isNegated_ = false;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(VariableComparisonDisjunction,
                                        comparisons_, isNegated_)
};

// The comparison `LANG(var_) = c` for at least one of the constants `c` in
// `rhs_` (from `=`, `IN`, or `||` of such comparisons). The conjunct implies
// the comparison.
//
// NOTE: If `exact_` is true, the conjunct and the comparison are equivalent. It
// is false if a constant is a variable from a `VALUES` clause with different
// values in different rows. Then `rhs_` contains all of them, and the
// comparison may also hold in a row where the conjunct does not.
struct LangEquals {
  Variable var_;
  std::vector<TripleComponent> rhs_;
  bool exact_ = true;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(LangEquals, var_, rhs_, exact_)
};

// Any other expression.
struct Opaque {};

// A conjunct of a FILTER (the FILTER holds iff all its conjuncts hold): its
// expression and its canonical form.
struct Conjunct {
  sparqlExpression::SparqlExpressionPimpl expression_;
  std::variant<DistanceComparison, VariableComparison,
               VariableComparisonDisjunction, LangEquals, Opaque>
      canonical_;
};

// Bring the expression of a FILTER into canonical form: split it at `&&` into
// its conjuncts, and bring each comparison `distance < number` or
// `distance <= number` into a `DistanceComparison` (with the number in meters),
// each comparison of a variable with a number into a `VariableComparison`,
// each `IN` or `||` of such comparisons on one variable, or its negation with
// `!`, into a `VariableComparisonDisjunction`, and each comparison of
// `LANG(?x)` with constants into a `LangEquals`. A variable with a definition
// in `defs` is replaced by its definition (for the distance, the number,
// `LANG(?x)` and the constants).
std::vector<Conjunct> canonicalize(
    const sparqlExpression::SparqlExpressionPimpl& filter,
    const Definitions& defs = {});

}  // namespace filterFacts

#endif  // QLEVER_SRC_ENGINE_FILTERFACTS_CANONICALIZER_H
