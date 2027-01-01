// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include "./SparqlExpressionTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IdTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/ParsedQueryTestHelpers.h"
#include "./util/VariableToColumnMapTestHelpers.h"
#include "engine/sparqlExpressions/AggregateExpression.h"
#include "engine/sparqlExpressions/CountStarExpression.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"

// Tests for `SparqlExpressionPimpl::makeConjunction`.

namespace {
using namespace sparqlExpression;
auto B = ad_utility::testing::BoolId;

// Return the expression of `FILTER(expression)`.
SparqlExpressionPimpl parseFilter(const std::string& expression) {
  auto query = ad_utility::testing::parseQuery(
      absl::StrCat("SELECT * { ?s ?p ?o FILTER(", expression, ") }"));
  return query._rootGraphPattern._filters.at(0).expression_;
}

// Return the cache key of `expression`, which may use `?a` to `?d`.
std::string cacheKey(const SparqlExpressionPimpl& expression) {
  return expression.getCacheKey(
      makeVariableToColumnMap({{Variable{"?a"}, makeAlwaysDefinedColumn(0)},
                               {Variable{"?b"}, makeAlwaysDefinedColumn(1)},
                               {Variable{"?c"}, makeAlwaysDefinedColumn(2)},
                               {Variable{"?d"}, makeAlwaysDefinedColumn(3)}}));
}

// Test that two expressions become one `&&`, which is the same as the parsed
// `&&`.
TEST(MakeConjunction, twoExpressionsAreOneAnd) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c")};
  auto conjunction = SparqlExpressionPimpl::makeConjunction(expressions);
  EXPECT_TRUE(isAndExpression(*conjunction.getPimpl()));
  EXPECT_EQ(conjunction.getDescriptor(), "(?a < ?b) && (?b < ?c)");
  EXPECT_EQ(cacheKey(conjunction), cacheKey(parseFilter("?a < ?b && ?b < ?c")));
}

// Test that the conjunction is evaluated as an `&&`. In the rows of the
// `TestContext`, `?ints >= 0` holds for the first two, `?doubles > 0` for the
// first and the last.
TEST(MakeConjunction, isEvaluatedAsAnd) {
  TestContext testContext;
  std::vector expressions{parseFilter("?ints >= 0"),
                          parseFilter("?doubles > 0")};
  auto conjunction = SparqlExpressionPimpl::makeConjunction(expressions);
  EXPECT_THAT(conjunction.getPimpl()->evaluate(&testContext.context),
              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                  ::testing::ElementsAre(B(true), B(false), B(false))));
}

// Test that a single expression is returned as is.
TEST(MakeConjunction, oneExpressionIsReturnedAsIs) {
  auto expression = parseFilter("?a < ?b");
  auto conjunction =
      SparqlExpressionPimpl::makeConjunction(ql::span{&expression, 1});
  EXPECT_EQ(conjunction.getPimpl(), expression.getPimpl());
}

// Test that three expressions are nested from the left, like the parsed `&&`.
TEST(MakeConjunction, threeExpressions) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c"),
                          parseFilter("?c < ?d")};
  auto conjunction = SparqlExpressionPimpl::makeConjunction(expressions);
  EXPECT_EQ(conjunction.getDescriptor(), "(?a < ?b) && (?b < ?c) && (?c < ?d)");
  EXPECT_EQ(cacheKey(conjunction),
            cacheKey(parseFilter("?a < ?b && ?b < ?c && ?c < ?d")));
}

// Test that the conjunction shares the expressions, so it can be used when the
// expressions it was made of are gone. The cache key is computed from them.
TEST(MakeConjunction, outlivesTheExpressions) {
  auto conjunction = [] {
    std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c")};
    return SparqlExpressionPimpl::makeConjunction(expressions);
  }();
  EXPECT_EQ(cacheKey(conjunction), cacheKey(parseFilter("?a < ?b && ?b < ?c")));
}

// Test that splitting the conjunction gives back the expressions themselves
// (not wrappers around them, which would hide their type from the caller).
TEST(MakeConjunction, splitIsTheInverse) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c"),
                          parseFilter("?c < ?d")};
  auto split =
      SparqlExpressionPimpl::makeConjunction(expressions).splitConjunction();
  ASSERT_EQ(split.size(), 3);
  for (size_t i = 0; i < split.size(); ++i) {
    EXPECT_EQ(split[i].getPimpl(), expressions[i].getPimpl());
    EXPECT_EQ(split[i].getDescriptor(), expressions[i].getDescriptor());
  }
}

// Test that an expression that is an `&&` itself is split into its conjuncts
// when the conjunction is split.
TEST(MakeConjunction, splitAlsoSplitsTheExpressions) {
  std::vector expressions{parseFilter("?a < ?b && ?b < ?c"),
                          parseFilter("?c < ?d")};
  auto split =
      SparqlExpressionPimpl::makeConjunction(expressions).splitConjunction();
  ASSERT_EQ(split.size(), 3);
  EXPECT_EQ(cacheKey(split[0]), cacheKey(parseFilter("?a < ?b")));
  EXPECT_EQ(cacheKey(split[1]), cacheKey(parseFilter("?b < ?c")));
  EXPECT_EQ(split[2].getPimpl(), expressions[1].getPimpl());
}

// Test that the conjuncts of a split conjunction can be used when the
// conjunction and the expressions it was made of are gone.
TEST(MakeConjunction, splitOutlivesTheConjunction) {
  auto split = [] {
    std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c")};
    return SparqlExpressionPimpl::makeConjunction(expressions)
        .splitConjunction();
  }();
  ASSERT_EQ(split.size(), 2);
  EXPECT_EQ(cacheKey(split[1]), cacheKey(parseFilter("?b < ?c")));
}

// Test that in the expression tree, the conjuncts have the children of their
// expressions.
TEST(MakeConjunction, conjunctsHaveTheChildrenOfTheirExpressions) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c")};
  auto conjunction = SparqlExpressionPimpl::makeConjunction(expressions);
  auto conjuncts = conjunction.getPimpl()->childrenForTesting();
  ASSERT_EQ(conjuncts.size(), 2);
  for (size_t i = 0; i < conjuncts.size(); ++i) {
    EXPECT_EQ(conjuncts[i]->childrenForTesting().data(),
              expressions[i].getPimpl()->childrenForTesting().data());
  }
}

// Return the names of `expression.containedVariables(excludeExists)`.
std::vector<std::string> variableNames(const SparqlExpressionPimpl& expression,
                                       bool excludeExists = false) {
  std::vector<std::string> names;
  for (const Variable* variable :
       expression.containedVariables(excludeExists)) {
    names.push_back(variable->name());
  }
  return names;
}

// Test that the conjunction contains the variables of all its expressions.
TEST(MakeConjunction, containsTheVariablesOfAllExpressions) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("?b < ?c")};
  EXPECT_THAT(
      variableNames(SparqlExpressionPimpl::makeConjunction(expressions)),
      ::testing::ElementsAre("?a", "?b", "?b", "?c"));
}

// Test a conjunct that is only a variable, which has no children.
TEST(MakeConjunction, variableAsConjunct) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("?c")};
  EXPECT_THAT(
      variableNames(SparqlExpressionPimpl::makeConjunction(expressions)),
      ::testing::ElementsAre("?a", "?b", "?c"));
}

// Test that the `ExistsExpression`s of the conjuncts are found in the
// conjunction, also if a conjunct is an `EXISTS` itself.
TEST(MakeConjunction, existsAsConjunctIsFound) {
  std::vector expressions{parseFilter("?a < ?b"),
                          parseFilter("EXISTS { ?a ?p ?o }"),
                          parseFilter("!EXISTS { ?b ?p ?o }")};
  auto conjunction = SparqlExpressionPimpl::makeConjunction(expressions);
  EXPECT_THAT(
      conjunction.getExistsExpressions(),
      ::testing::ElementsAre(expressions[1].getExistsExpressions().at(0),
                             expressions[2].getExistsExpressions().at(0)));
  EXPECT_THAT(std::as_const(conjunction).getExistsExpressions(),
              ::testing::ElementsAre(
                  std::as_const(expressions[1]).getExistsExpressions().at(0),
                  std::as_const(expressions[2]).getExistsExpressions().at(0)));
}

// Test that an `EXISTS` that is a conjunct is still a scope boundary. The
// variables of an `EXISTS` are those of its body that are also visible outside
// of it (here `?p` and `?o`).
TEST(MakeConjunction, variablesOfExistsAsConjunct) {
  std::vector expressions{parseFilter("?a < ?b"),
                          parseFilter("EXISTS { ?c ?p ?o }")};
  auto conjunction = SparqlExpressionPimpl::makeConjunction(expressions);
  EXPECT_THAT(variableNames(conjunction),
              ::testing::ElementsAre("?a", "?b", "?p", "?o"));
  EXPECT_THAT(variableNames(conjunction, true),
              ::testing::ElementsAre("?a", "?b"));
}

// Test that a conjunction with a nondeterministic conjunct is nondeterministic.
TEST(MakeConjunction, nondeterministicConjunct) {
  std::vector expressions{parseFilter("?a < ?b"), parseFilter("RAND() < 0.5")};
  EXPECT_TRUE(expressions[0].isDeterministic());
  EXPECT_FALSE(
      SparqlExpressionPimpl::makeConjunction(expressions).isDeterministic());
}

// Test that a conjunct that reads all visible columns (`COUNT(DISTINCT *)`)
// makes the conjunction read them.
TEST(MakeConjunction, conjunctThatReadsAllVisibleColumns) {
  std::vector expressions{parseFilter("?a < ?b"),
                          SparqlExpressionPimpl{makeCountStarExpression(true),
                                                "COUNT(DISTINCT *)"}};
  EXPECT_FALSE(expressions[0].readsAllVisibleColumns());
  EXPECT_TRUE(SparqlExpressionPimpl::makeConjunction(expressions)
                  .readsAllVisibleColumns());
}

// Test that a conjunction with an aggregate as conjunct (`COUNT(DISTINCT *)`)
// contains an aggregate.
TEST(MakeConjunction, aggregateAsConjunct) {
  std::vector expressions{parseFilter("?a < ?b"),
                          SparqlExpressionPimpl{makeCountStarExpression(true),
                                                "COUNT(DISTINCT *)"}};
  EXPECT_FALSE(expressions[0].containsAggregate());
  EXPECT_TRUE(
      SparqlExpressionPimpl::makeConjunction(expressions).containsAggregate());
}

// Return the conjunct for `expression` in a conjunction with `?a < ?b`, as it
// is in the expression tree (the child of the `&&` that wraps `expression`). It
// keeps the conjunction alive.
SparqlExpressionPimpl makeConjunct(const SparqlExpressionPimpl& expression) {
  std::vector expressions{parseFilter("?a < ?b"), expression};
  auto conjunction = std::make_shared<SparqlExpressionPimpl>(
      SparqlExpressionPimpl::makeConjunction(expressions));
  SparqlExpression* conjunct = conjunction->getPimpl()->children()[1].get();
  return {std::shared_ptr<SparqlExpression>{std::move(conjunction), conjunct},
          conjunct->descriptor()};
}

// Test that the conjuncts also forward the functions that have a default
// implementation in `SparqlExpression`. Each expression is chosen such that its
// result differs from the default.
TEST(MakeConjunction, conjunctsForwardFunctionsWithDefault) {
  auto language = makeConjunct(parseFilter("LANG(?c) = \"en\""))
                      .getLanguageFilterExpression();
  ASSERT_TRUE(language.has_value());
  EXPECT_EQ(language->variable_, Variable{"?c"});

  EXPECT_EQ(makeConjunct(parseFilter("?c")).getPimpl()->getVariableOrNullopt(),
            Variable{"?c"});
  EXPECT_TRUE(
      makeConjunct(parseFilter("true")).getPimpl()->isConstantExpression());

  auto prefilters =
      makeConjunct(parseFilter("?c > 3"))
          .getPrefilterExpressionForMetadata(
              ad_utility::testing::getQec()->getLocalVocabContext());
  ASSERT_EQ(prefilters.size(), 1);
  EXPECT_EQ(prefilters[0].second, Variable{"?c"});

  EXPECT_TRUE(
      makeConjunct(parseFilter("YEAR(?c)")).getPimpl()->isYearExpression());
  EXPECT_TRUE(
      makeConjunct(parseFilter("STR(?c)")).getPimpl()->isStrExpression());
  EXPECT_TRUE(makeConjunct(parseFilter("RAND()"))
                  .isResultAlwaysDefined(makeVariableToColumnMap()));

  auto constant = parseFilter("42");
  ASSERT_TRUE(constant.getPimpl()->getConstantValue().has_value());
  EXPECT_EQ(makeConjunct(constant).getPimpl()->getConstantValue(),
            constant.getPimpl()->getConstantValue());

  auto count = makeConjunct(SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          false, std::make_unique<VariableExpression>(Variable{"?c"})),
      "COUNT(?c)"});
  auto variableForCount = count.getVariableForCount();
  ASSERT_TRUE(variableForCount.has_value());
  EXPECT_EQ(variableForCount->variable_, Variable{"?c"});

  // The default estimates would be 1000 for the size.
  auto equality = parseFilter("?c = 3");
  auto estimates = makeConjunct(equality).getEstimatesForFilterExpression(
      1000, std::nullopt);
  EXPECT_LT(estimates.sizeEstimate, 1000);
  EXPECT_EQ(estimates.sizeEstimate,
            equality.getEstimatesForFilterExpression(1000, std::nullopt)
                .sizeEstimate);
}

// Test that splitting an expression doesn't write to it, because it might be
// shared with copies of the same query that are used by other threads.
TEST(SplitConjunction, doesNotModifyTheExpression) {
  auto expression = parseFilter("?c > 3 && ?d > 4");
  auto& conjunct = *expression.getPimpl()->children()[0];
  // Make the descriptor too long for the small string optimization, s.t. each
  // assignment of a new value changes the address of its characters.
  conjunct.descriptor() = std::string(100, 'x');
  const auto* address = conjunct.descriptor().data();
  auto conjuncts = expression.splitConjunction();
  ASSERT_EQ(conjuncts.size(), 2);
  EXPECT_EQ(conjuncts[0].getDescriptor(), std::string(100, 'x'));
  EXPECT_EQ(conjunct.descriptor().data(), address);
}

// Test that a conjunct has the unaggregated variables of its expression.
TEST(MakeConjunction, conjunctsForwardUnaggregatedVariables) {
  EXPECT_THAT(makeConjunct(parseFilter("?c > ?d")).getUnaggregatedVariables(),
              ::testing::ElementsAre(Variable{"?c"}, Variable{"?d"}));
}

// Test that replacing a child of a conjunct replaces it in the wrapped
// expression, which is shared with the original.
TEST(MakeConjunction, replaceChildOfConjunctChangesWrappedExpression) {
  auto expression = parseFilter("?c > 3");
  auto conjunct = makeConjunct(expression);
  auto oldChild = conjunct.getPimpl()->replaceChild(
      1, std::make_unique<VariableExpression>(Variable{"?d"}));
  EXPECT_TRUE(oldChild->isConstantExpression());
  EXPECT_EQ(
      expression.getPimpl()->childrenForTesting()[1]->getVariableOrNullopt(),
      Variable{"?d"});
}

// Test that the conjuncts forward the descriptor and the aggregate flag, which
// are not computed from the children.
TEST(MakeConjunction, conjunctsForwardDescriptorAndAggregateFlag) {
  auto expression = parseFilter("?c > 3");
  auto conjunct = makeConjunct(expression);
  EXPECT_EQ(conjunct.getPimpl()->descriptor(), expression.getDescriptor());
  EXPECT_EQ(std::as_const(*conjunct.getPimpl()).descriptor(),
            expression.getDescriptor());
  EXPECT_FALSE(conjunct.getPimpl()->isInsideAggregate());

  auto aggregate = makeConjunct(SparqlExpressionPimpl{
      makeCountStarExpression(true), "COUNT(DISTINCT *)"});
  EXPECT_EQ(aggregate.getPimpl()->descriptor(), "COUNT(DISTINCT *)");
  EXPECT_TRUE(aggregate.getPimpl()->isInsideAggregate());
}

// Test that marking a conjunct as inside an aggregate marks the wrapped
// expression and its children.
TEST(MakeConjunction, conjunctsForwardSetIsInsideAggregate) {
  auto expression = parseFilter("?c > 3");
  auto conjunct = makeConjunct(expression);
  conjunct.getPimpl()->setIsInsideAggregate();
  EXPECT_TRUE(conjunct.getPimpl()->isInsideAggregate());
  EXPECT_TRUE(expression.getPimpl()->isInsideAggregate());
  for (const auto& child : expression.getPimpl()->childrenForTesting()) {
    EXPECT_TRUE(child->isInsideAggregate());
  }
}

// Test that an empty list of expressions is rejected.
TEST(MakeConjunction, emptyListThrows) {
  AD_EXPECT_THROW_WITH_MESSAGE(SparqlExpressionPimpl::makeConjunction({}),
                               ::testing::HasSubstr("!expressions.empty()"));
}

}  // namespace
