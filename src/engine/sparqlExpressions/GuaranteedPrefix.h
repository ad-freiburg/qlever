// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_GUARANTEEDPREFIX_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_GUARANTEEDPREFIX_H

#include <absl/functional/function_ref.h>

#include <optional>
#include <string>
#include <vector>

#include "engine/sparqlExpressions/SparqlExpression.h"

namespace sparqlExpression::detail {

// A literal prefix with which every string starts on which a string function
// (`REGEX` with a prefix regex, `STRSTARTS`) can be true, for a first argument
// `?var` or `STR(?var)`. It is exploited in two ways:
//
// 1. Prefiltering: blocks of an index scan whose values all lie outside the
//    range of the prefix are skipped (see `getPrefilterExpressionForMetadata`).
//
// 2. Vocabulary entries outside the range of the prefix are rejected via their
//    `Id`, without looking up their string (see `evaluateOrNullopt`). This
//    matters when the input is not sorted by the variable, because the lookups
//    are then random accesses, which are expensive for a vocabulary on disk.
//
// The range is computed on the PRIMARY level of the collation, so it contains
// every entry that starts with the prefix, but also others (e.g. "ABC" for
// "abc"). The actual function therefore still has to be evaluated on all
// values that are not rejected.
class GuaranteedPrefix {
 private:
  Variable variable_;
  std::string prefix_;
  bool childIsStrExpression_;
  // True iff the function can be true for an IRI (then IRIs outside the range
  // are rejected as well). Otherwise IRIs are never rejected, as the function
  // may then yield UNDEF for them, not `false`.
  bool irisCanMatch_;
  // If true, the strings only start with a case variant of the prefix (for a
  // `REGEX` with the `i` flag). The prefix is then shortened to the part whose
  // case variants lie in the same ranges, which depends on the locale of the
  // index (see `getLongestPrefixWithCaseInvariantSortKey`).
  bool caseInsensitive_;

 public:
  // Return the `GuaranteedPrefix` for the first argument `child` of the
  // function, or `std::nullopt` if `child` is neither `?var` nor `STR(?var)`
  // or if `prefix` is empty (which restricts nothing). With `STR()`, IRIs can
  // always match. Without it, iff `irisCanMatchWithoutStr`.
  static std::optional<GuaranteedPrefix> fromChildOrNullopt(
      const SparqlExpression& child, std::string prefix,
      bool irisCanMatchWithoutStr, bool caseInsensitive);

  const Variable& variable() const { return variable_; }
  const std::string& prefix() const { return prefix_; }
  bool childIsStrExpression() const { return childIsStrExpression_; }

  // Evaluate the function of `expression` on `context`: rows whose value is a
  // vocabulary entry outside the range of the prefix are `false`, all other
  // rows are `evaluateOnId` of their value. Return `std::nullopt` if this is
  // not applicable (aggregated data, unbound variable, or no prefix left after
  // shortening a case-insensitive one), then the caller has to evaluate
  // `expression` as usual.
  std::optional<ExpressionResult> evaluateOrNullopt(
      const SparqlExpression& expression, EvaluationContext* context,
      absl::FunctionRef<Id(Id)> evaluateOnId) const;

  // Return the prefilter for the non-negated function on `?var`. Return
  // nothing for `STR(?var)`, which would also have to match "Bob"@en,
  // "Bob"^^<iri>, and so on for "Bob", which the prefilter expressions do not
  // consider.
  //
  // NOTE: A negated function is not prefiltered. That would require that no
  // block which may contain a *non*-match is dropped, which does not hold, as
  // the range also contains values that do not start with the prefix (e.g.
  // "ABC" for "abc"). Such values satisfy the negated function, but their
  // block would be dropped.
  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      bool isNegated) const;

 private:
  GuaranteedPrefix(Variable variable, std::string prefix,
                   bool childIsStrExpression, bool irisCanMatch,
                   bool caseInsensitive)
      : variable_{std::move(variable)},
        prefix_{std::move(prefix)},
        childIsStrExpression_{childIsStrExpression},
        irisCanMatch_{irisCanMatch},
        caseInsensitive_{caseInsensitive} {}
};

}  // namespace sparqlExpression::detail

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_GUARANTEEDPREFIX_H
