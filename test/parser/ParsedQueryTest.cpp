// Copyright 2026, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Tomas Damek <tomas.damek@email.uni-freiburg.de>

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include <optional>

#include "../util/GTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "backports/StartsWithAndEndsWith.h"
#include "engine/sparqlExpressions/BlankNodeExpression.h"
#include "global/Constants.h"
#include "parser/ParsedQuery.h"

using ad_utility::testing::parseQuery;

// _____________________________________________________________________________
TEST(ParsedQueryTest, updateExportLimit) {
  auto expectExportLimit =
      [](std::optional<uint64_t> limit,
         std::string operation =
             "SELECT * WHERE { <a> <b> ?c } LIMIT 10 OFFSET 15",
         std::optional<uint64_t> sendLimit = 12,
         ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(l);
        ParsedQuery pq = parseQuery(std::move(operation));
        pq.updateExportLimit(sendLimit);
        EXPECT_THAT(pq._limitOffset.exportLimit_, testing::Eq(limit));
      };
  // Use different queries with and without LIMIT/OFFSET to ensure that the
  // export limit is not affected by query-specific LIMIT/OFFSET clauses.
  std::string complexQuery{
      "SELECT * WHERE { ?a ?b ?c . FILTER(LANG(?a) = 'en') . "
      "BIND(RAND() as ?r) . } OFFSET 5"};

  // The export limit is set to `sendLimit` when it is given.
  expectExportLimit(12);
  expectExportLimit(13, "SELECT * WHERE { <a> <b> ?c }", 13);
  expectExportLimit(13, complexQuery, 13);

  // No export limit is set when no send limit is given.
  expectExportLimit(std::nullopt, "SELECT * WHERE { <a> <b> ?c }",
                    std::nullopt);
}

namespace {
// Return the `Bind`s of the root graph pattern of the parsed `query`.
std::vector<parsedQuery::Bind> getRootBinds(const ParsedQuery& query) {
  std::vector<parsedQuery::Bind> binds;
  for (const auto& operation : query._rootGraphPattern._graphPatterns) {
    if (auto* bind = std::get_if<parsedQuery::Bind>(&operation)) {
      binds.push_back(*bind);
    }
  }
  return binds;
}

// Return true iff the `bind` is a `BIND(BNODE() AS ?token)` with an internal
// variable.
bool isSolutionTokenBind(const parsedQuery::Bind& bind) {
  return sparqlExpression::isBlankNodeExpressionWithoutArgument(
             *bind._expression.getPimpl()) &&
         ql::starts_with(bind._target.name(), QLEVER_INTERNAL_VARIABLE_PREFIX);
}
}  // namespace

// Test that the parser inserts a `BIND` for the solution token of `BNODE` with
// an argument exactly when several consecutive `BIND`s contain such a call, see
// `GraphPattern::shareLabeledBlankNodes`.
TEST(ParsedQueryTest, shareLabeledBlankNodes) {
  auto expectNumBinds =
      [](const std::string& query, size_t numBinds, size_t numTokens,
         ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
        auto t = generateLocationTrace(loc);
        auto binds = getRootBinds(parseQuery(query));
        ASSERT_EQ(binds.size(), numBinds);
        EXPECT_EQ(ql::ranges::count_if(binds, &isSolutionTokenBind), numTokens);
      };
  // Consecutive `BIND`s, also with a `FILTER` in between.
  expectNumBinds(
      "SELECT * { BIND(BNODE(\"a\") AS ?x) FILTER(true) "
      "BIND(BNODE(\"a\") AS ?y) }",
      3, 1);
  // A single `BIND` (the calls within it share their blank nodes via the
  // `EvaluationContext`).
  expectNumBinds("SELECT * { BIND(BNODE(\"a\") = BNODE(\"a\") AS ?x) }", 1, 0);
  // A `BIND` and a `SELECT` expression.
  expectNumBinds("SELECT (BNODE(\"a\") AS ?y) { BIND(BNODE(\"a\") AS ?x) }", 3,
                 1);
  // Two `SELECT` expressions.
  expectNumBinds("SELECT (BNODE(\"a\") AS ?x) (BNODE(\"b\") AS ?y) {}", 3, 1);
  // `BIND`s that are separated by a triple are not consecutive.
  expectNumBinds(
      "SELECT * { BIND(BNODE(\"a\") AS ?x) ?s ?p ?o BIND(BNODE(\"a\") AS ?y) "
      "}",
      2, 0);
  // `BIND`s without `BNODE` with an argument.
  expectNumBinds("SELECT * { BIND(BNODE() AS ?x) BIND(3 AS ?y) }", 2, 0);

  // Two sequences of `BIND`s in the same group get a token each, which is
  // inserted directly before the first `BIND` with `BNODE(label)`.
  {
    auto binds = getRootBinds(parseQuery(
        "SELECT * { BIND(BNODE(\"a\") AS ?a) BIND(BNODE(\"a\") AS ?b) "
        "?s ?p ?o BIND(3 AS ?x) BIND(BNODE(\"a\") AS ?c) "
        "BIND(BNODE(\"a\") AS ?d) }"));
    ASSERT_EQ(binds.size(), 7);
    EXPECT_TRUE(isSolutionTokenBind(binds.at(0)));
    EXPECT_FALSE(isSolutionTokenBind(binds.at(3)));
    EXPECT_TRUE(isSolutionTokenBind(binds.at(4)));
    for (auto [bind, token] : std::vector<std::pair<size_t, size_t>>{
             {1, 0}, {2, 0}, {5, 4}, {6, 4}}) {
      EXPECT_THAT(
          binds.at(bind)._expression.containedVariables(),
          ::testing::Contains(::testing::Pointee(binds.at(token)._target)));
    }
    EXPECT_NE(binds.at(0)._target, binds.at(4)._target);
  }

  // An existing `BIND(BNODE() AS ?t)` is reused as the solution token.
  auto query = parseQuery(
      "SELECT * { BIND(BNODE() AS ?t) BIND(BNODE(\"a\") AS ?x) "
      "BIND(BNODE(\"a\") AS ?y) }");
  auto binds = getRootBinds(query);
  ASSERT_EQ(binds.size(), 3);
  for (size_t i : {1, 2}) {
    EXPECT_THAT(binds.at(i)._expression.containedVariables(),
                ::testing::Contains(::testing::Pointee(Variable{"?t"})));
  }

  // Calling `shareLabeledBlankNodes` again doesn't insert another token.
  size_t numInternalVariables = 0;
  query._rootGraphPattern.shareLabeledBlankNodes([&numInternalVariables]() {
    return Variable{absl::StrCat("?internal", numInternalVariables++)};
  });
  EXPECT_EQ(getRootBinds(query).size(), 3);
  EXPECT_EQ(numInternalVariables, 0);
}
