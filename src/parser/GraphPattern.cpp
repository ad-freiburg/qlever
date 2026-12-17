//  Copyright 2021, University of Freiburg, Chair of Algorithms and Data
//  Structures. Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#include "parser/GraphPattern.h"

#include "backports/algorithm.h"
#include "engine/sparqlExpressions/BlankNodeExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"

// These includes are required because of the forward declarations of
// `GraphPatternOperation` in `GraphPattern.h` and of `SparqlTriple` in
// `GraphPatternOperation.h`. Both types are stored inside a `std::vector`, so
// they must be complete for the defaulted special member functions below.
#include "parser/GraphPatternOperation.h"
#include "parser/SparqlTriple.h"

namespace parsedQuery {
GraphPattern::GraphPattern(GraphPattern&& other) noexcept = default;
GraphPattern::GraphPattern(const GraphPattern& other) = default;
GraphPattern& GraphPattern::operator=(const GraphPattern& other) = default;
GraphPattern& GraphPattern::operator=(GraphPattern&& other) noexcept = default;
GraphPattern::~GraphPattern() = default;

// _____________________________________________________________________________
void GraphPattern::shareLabeledBlankNodes(
    absl::FunctionRef<Variable()> internalVariableGenerator) {
  using sparqlExpression::SparqlExpression;
  auto isBind = [](const GraphPatternOperation& operation) {
    return std::holds_alternative<Bind>(operation);
  };
  auto getExpression =
      [](GraphPatternOperation& operation) -> SparqlExpression& {
    return *std::get<Bind>(operation)._expression.getPimpl();
  };
  auto hasLabeledBlankNode =
      [&isBind, &getExpression](GraphPatternOperation& operation) {
        return isBind(operation) &&
               sparqlExpression::countLabeledBlankNodeExpressions(
                   getExpression(operation)) > 0;
      };
  auto isTokenBind = [&getExpression](GraphPatternOperation& operation) {
    return sparqlExpression::isBlankNodeExpressionWithoutArgument(
        getExpression(operation));
  };

  // The new `BIND(BNODE() AS ?token)`s, with the positions at which they have
  // to be inserted. They are inserted after the loop, which must not modify
  // `_graphPatterns`.
  qlm::vector<std::pair<size_t, Variable>> newTokens{
      _graphPatterns.get_allocator()};

  // Handle each maximal sequence of consecutive `BIND`s separately, they are
  // directly nested `Extend` operations in the SPARQL algebra. (The other
  // operations end up in sequences of length one, which are skipped below.)
  for (auto binds : ::ranges::views::chunk_by(
           _graphPatterns, [&isBind](const auto& a, const auto& b) {
             return isBind(a) && isBind(b);
           })) {
    // The calls within a single `BIND` already share their blank nodes via the
    // `EvaluationContext`, so a solution token is only needed for several
    // `BIND`s.
    if (ql::ranges::count_if(binds, hasLabeledBlankNode) < 2) {
      continue;
    }
    // Reuse an existing `BIND(BNODE() AS ?token)` before the first `BIND` with
    // `BNODE(label)` (in particular one that was inserted by a previous call to
    // this function), otherwise insert a new one.
    auto firstBind = ql::ranges::find_if(binds, hasLabeledBlankNode);
    auto existingToken =
        ql::ranges::find_if(binds.begin(), firstBind, isTokenBind);
    bool hasToken = existingToken != firstBind;
    Variable token = hasToken ? std::get<Bind>(*existingToken)._target
                              : internalVariableGenerator();
    if (!hasToken) {
      newTokens.emplace_back(
          static_cast<size_t>(firstBind - _graphPatterns.begin()), token);
    }
    for (auto& bind : binds | ql::views::filter(hasLabeledBlankNode)) {
      sparqlExpression::shareLabeledBlankNodesViaSolutionToken(
          getExpression(bind), token);
    }
  }

  // Insert from back to front, so that the positions remain valid.
  for (auto& [position, token] : newTokens | ql::views::reverse) {
    _graphPatterns.insert(
        _graphPatterns.begin() + position,
        Bind{{sparqlExpression::makeUniqueBlankNodeExpression(), "BNODE()"},
             std::move(token)});
  }
}
}  // namespace parsedQuery
