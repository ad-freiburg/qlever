// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for the `OptionalJoinConditionEvaluator`, which evaluates the condition
// of an OPTIONAL join on joined rows.

#include <gmock/gmock.h>

#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "engine/OptionalJoinConditionEvaluator.h"

using namespace ad_utility::testing;
using ::testing::ElementsAre;

namespace {

constexpr auto U = Id::makeUndefined();

// An evaluator of the SPARQL expression `condition` (e.g. `?y < ?z`) for
// joined rows with the columns `?x ?y ?z`. The `condition` has to stay alive
// longer than the evaluator.
OptionalJoinConditionEvaluator makeEvaluator(
    const sparqlExpression::SparqlExpressionPimpl& condition) {
  VariableToColumnMap columns{
      {{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
       {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
       {Variable{"?z"}, makePossiblyUndefinedColumn(2)}},
      makeAllocator()};
  return OptionalJoinConditionEvaluator{
      *getQec(), condition, std::move(columns),
      std::make_shared<ad_utility::CancellationHandle<>>(), makeAllocator()};
}

// Parse a SPARQL expression, e.g. `?y < ?z`.
sparqlExpression::SparqlExpressionPimpl parseExpression(
    const std::string& expression) {
  auto query = parseQuery(
      absl::StrCat("SELECT * { ?s ?p ?o FILTER(", expression, ") }"));
  return query._rootGraphPattern._filters.at(0).expression_;
}

}  // namespace

// Test that `evaluate` returns for each row from `beginIdx` on whether the
// condition holds for it, and nothing for the rows before `beginIdx`.
TEST(OptionalJoinConditionEvaluator, evaluatesRowsFromBeginIdx) {
  auto condition = parseExpression("?y < ?z");
  auto evaluator = makeEvaluator(condition);
  auto table = makeIdTableFromVector(
      {{1, 10, 5}, {1, 10, 15}, {2, 20, 1}, {2, 20, 25}}, IntId);
  EXPECT_THAT(evaluator.evaluate(table, 0), ElementsAre(0, 1, 0, 1));
  EXPECT_THAT(evaluator.evaluate(table, 2), ElementsAre(0, 1));
  EXPECT_THAT(evaluator.evaluate(table, 4), ElementsAre());
}

// Test that the condition doesn't hold for a row on which it gives an error,
// like for a FILTER.
//
// NOTE: `?y < ?z` gives an error if `?z` is unbound.
TEST(OptionalJoinConditionEvaluator, errorMeansConditionDoesNotHold) {
  auto condition = parseExpression("?y < ?z");
  auto evaluator = makeEvaluator(condition);
  auto table = makeIdTableFromVector({{1, 10, U}, {1, 10, 15}}, IntId);
  EXPECT_THAT(evaluator.evaluate(table, 0), ElementsAre(0, 1));
}

// Test that the `table` can have a column that belongs to no variable.
//
// NOTE: This happens, for example, if a subquery doesn't select a variable.
TEST(OptionalJoinConditionEvaluator, columnWithoutVariable) {
  auto condition = parseExpression("?y < ?z");
  auto evaluator = makeEvaluator(condition);
  auto table = makeIdTableFromVector({{1, 10, 5, 7}, {1, 10, 15, 7}}, IntId);
  EXPECT_THAT(evaluator.evaluate(table, 0), ElementsAre(0, 1));
}

// Test that `evaluate` throws if the `table` has no column for one of the
// variables.
TEST(OptionalJoinConditionEvaluator, throwIfColumnIsMissing) {
  auto condition = parseExpression("?y < ?z");
  auto evaluator = makeEvaluator(condition);
  auto table = makeIdTableFromVector({{1, 10}}, IntId);
  AD_EXPECT_THROW_WITH_MESSAGE(
      evaluator.evaluate(table, 0),
      ::testing::HasSubstr("info.columnIndex_ < table.numColumns()"));
}
