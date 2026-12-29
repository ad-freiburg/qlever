//   Copyright 2025, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#include <gmock/gmock.h>

#include "../QueryPlannerTestHelpers.h"
#include "../SparqlExpressionTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/VariableToColumnMapTestHelpers.h"
#include "engine/sparqlExpressions/BlankNodeExpression.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/SampleExpression.h"

using namespace sparqlExpression;
using namespace ad_utility::triple_component;
using ::testing::Each;
using ::testing::ElementsAre;
using ::testing::Eq;
using ::testing::Ne;
using ::testing::VariantWith;

namespace {
// Return `BNODE("label")`.
SparqlExpression::Ptr makeLabeledBlankNode(std::string_view label) {
  return makeBlankNodeExpression(std::make_unique<StringLiteralExpression>(
      ad_utility::triple_component::Literal::literalWithoutQuotes(label)));
}

// Return the result of the evaluation of `expression` as a vector of `Id`s.
std::vector<Id> evaluateToIds(SparqlExpression& expression,
                              EvaluationContext& context) {
  auto result = expression.evaluate(&context);
  if (std::holds_alternative<Id>(result)) {
    return {std::get<Id>(result)};
  }
  const auto& ids = std::get<VectorWithMemoryLimit<Id>>(result);
  return {ids.begin(), ids.end()};
}

// Matchers for the `Id` of a blank node and for an undefined `Id`.
auto isBlankNode() {
  return AD_PROPERTY(Id, getDatatype, Eq(Datatype::BlankNodeIndex));
}
auto isUndefined() { return Eq(Id::makeUndefined()); }

// Expect that all the `ids` are blank nodes that are pairwise distinct.
void expectDistinctBlankNodes(
    const std::vector<Id>& ids,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(loc);
  EXPECT_THAT(ids, Each(isBlankNode()));
  EXPECT_EQ(ad_utility::HashSet<Id>(ids.begin(), ids.end()).size(), ids.size());
}
}  // namespace

// Test that `BNODE(label)` without sharing creates a new blank node for each
// row and call, like `BNODE()`.
TEST(BlankNodeExpression, labeledBlankNodesAreNewBlankNodes) {
  TestContext context;
  auto expression1 = makeLabeledBlankNode("Test");
  auto expression2 = makeLabeledBlankNode("Test");
  auto result1 = evaluateToIds(*expression1, context.context);
  auto result2 = evaluateToIds(*expression2, context.context);
  ASSERT_EQ(result1.size(), context.context.size());
  // Without sharing, each call creates a new blank node, also for the same
  // label.
  auto all = result1;
  ql::ranges::copy(result2, std::back_inserter(all));
  expectDistinctBlankNodes(all);

  // An invalid constant label leads to a single undefined value.
  auto expression0 = makeBlankNodeExpression(
      std::make_unique<IdExpression>(Id::makeUndefined()));
  EXPECT_THAT(expression0->evaluate(&context.context),
              VariantWith<Id>(isUndefined()));
}

// Test that only simple literals are valid labels, and that `BNODE` is
// undefined otherwise.
TEST(BlankNodeExpression, onlySimpleLiteralsAreValidLabels) {
  TestContext context;
  const auto& localVocabContext = context.qec->getLocalVocabContext();
  VectorWithMemoryLimit<IdOrLocalVocabEntry> vector{context.context._allocator};
  vector.emplace_back(
      LocalVocabEntry::literalWithoutQuotes("label", localVocabContext));
  vector.emplace_back(ad_utility::testing::iriLocalVocabEntry(
      "<http://example.com>", localVocabContext));
  vector.emplace_back(
      ad_utility::testing::localVocabEntryFromStringRepresentation(
          "\"label\"@en", localVocabContext));
  context.table.resize(vector.size());
  context.context._endIndex = vector.size();
  auto expression =
      makeBlankNodeExpression(std::make_unique<SingleUseExpression>(
          ExpressionResult{std::move(vector)}));
  EXPECT_THAT(evaluateToIds(*expression, context.context),
              ElementsAre(isBlankNode(), isUndefined(), isUndefined()));

  // Numbers are also invalid.
  auto number = makeBlankNodeExpression(
      std::make_unique<IdExpression>(Id::makeFromInt(42)));
  EXPECT_THAT(number->evaluate(&context.context),
              VariantWith<Id>(isUndefined()));
}

// Test that an undefined label leads to an undefined result in the same row.
TEST(BlankNodeExpression, undefinedLabels) {
  TestContext context;
  const auto& localVocabContext = context.qec->getLocalVocabContext();
  VectorWithMemoryLimit<IdOrLocalVocabEntry> vector{context.context._allocator};
  vector.emplace_back(
      LocalVocabEntry::literalWithoutQuotes("T1", localVocabContext));
  vector.emplace_back(Id::makeUndefined());
  vector.emplace_back(
      LocalVocabEntry::literalWithoutQuotes("T2", localVocabContext));
  auto expression =
      makeBlankNodeExpression(std::make_unique<SingleUseExpression>(
          ExpressionResult{std::move(vector)}));
  EXPECT_THAT(evaluateToIds(*expression, context.context),
              ElementsAre(isBlankNode(), isUndefined(), isBlankNode()));
}

// Test that calls that share their blank nodes within an evaluation return the
// same blank node for the same label and row.
TEST(BlankNodeExpression, shareWithinEvaluation) {
  TestContext context;
  auto a1 = makeLabeledBlankNode("a");
  auto a2 = makeLabeledBlankNode("a");
  auto b = makeLabeledBlankNode("b");
  for (auto* expression : {a1.get(), a2.get(), b.get()}) {
    shareLabeledBlankNodesWithinEvaluation(*expression);
  }
  auto resultA1 = evaluateToIds(*a1, context.context);
  auto resultA2 = evaluateToIds(*a2, context.context);
  auto resultB = evaluateToIds(*b, context.context);
  EXPECT_EQ(resultA1, resultA2);
  auto all = resultA1;
  ql::ranges::copy(resultB, std::back_inserter(all));
  expectDistinctBlankNodes(all);

  // A different evaluation context creates new blank nodes.
  TestContext otherContext;
  auto otherResult = evaluateToIds(*a1, otherContext.context);
  ql::ranges::copy(otherResult, std::back_inserter(all));
  expectDistinctBlankNodes(all);
}

// Test that calls that share their blank nodes via a solution token return the
// same blank node for the same label and token, also when they are evaluated
// with different `LocalVocab`s, as long as one is merged into the other.
TEST(BlankNodeExpression, shareViaSolutionToken) {
  TestContext context;
  // The `?ints` column has a distinct value in each row, so it can serve as a
  // solution token.
  Variable token{"?ints"};
  auto makeExpression = [&token](std::string_view label) {
    auto expression = makeLabeledBlankNode(label);
    shareLabeledBlankNodesViaSolutionToken(*expression, token);
    // Setting the token again doesn't add another child.
    shareLabeledBlankNodesViaSolutionToken(*expression, token);
    EXPECT_EQ(expression->children().size(), 2);
    return expression;
  };
  auto evaluateWithVocab = [&context](SparqlExpression& expression,
                                      LocalVocab& localVocab) {
    EvaluationContext evaluationContext{
        *context.qec,
        context.varToColMap,
        context.table.asStaticView<0>(),
        context.qec->getAllocator(),
        localVocab,
        std::make_shared<ad_utility::CancellationHandle<>>()};
    return evaluateToIds(expression, evaluationContext);
  };

  LocalVocab vocab1 = ad_utility::testing::makeLocalVocab();
  auto a1 = evaluateWithVocab(*makeExpression("a"), vocab1);
  auto b1 = evaluateWithVocab(*makeExpression("b"), vocab1);
  LocalVocab vocab2 = vocab1.clone();
  auto a2 = evaluateWithVocab(*makeExpression("a"), vocab2);
  EXPECT_EQ(a1, a2);
  auto all = a1;
  ql::ranges::copy(b1, std::back_inserter(all));
  expectDistinctBlankNodes(all);

  // Without merging, the blank nodes are new.
  LocalVocab vocab3 = ad_utility::testing::makeLocalVocab();
  auto a3 = evaluateWithVocab(*makeExpression("a"), vocab3);
  ql::ranges::copy(a3, std::back_inserter(all));
  expectDistinctBlankNodes(all);
}

// Test that `BNODE` outside of an aggregate returns a single blank node per
// group of a `GROUP BY`, which shared calls with the same label have in common.
TEST(BlankNodeExpression, groupByReturnsSingleBlankNodePerGroup) {
  TestContext context;
  context.context._isPartOfGroupBy = true;

  // `BNODE()` returns a single, constant blank node `Id`.
  EXPECT_THAT(makeUniqueBlankNodeExpression()->evaluate(&context.context),
              VariantWith<Id>(isBlankNode()));

  // `BNODE(<constant>)` returns a single, constant blank node.
  auto a1 = makeLabeledBlankNode("a");
  auto a2 = makeLabeledBlankNode("a");
  auto b = makeLabeledBlankNode("b");
  auto unshared = makeLabeledBlankNode("a");
  for (auto* expression : {a1.get(), a2.get(), b.get()}) {
    shareLabeledBlankNodesWithinEvaluation(*expression);
  }
  auto resultA1 = evaluateToIds(*a1, context.context);
  ASSERT_EQ(resultA1.size(), 1);
  EXPECT_EQ(resultA1, evaluateToIds(*a2, context.context));
  auto all = resultA1;
  ql::ranges::copy(evaluateToIds(*b, context.context), std::back_inserter(all));
  ql::ranges::copy(evaluateToIds(*unshared, context.context),
                   std::back_inserter(all));
  // The next group gets new blank nodes.
  context.context._beginIndex = 1;
  ql::ranges::copy(evaluateToIds(*a1, context.context),
                   std::back_inserter(all));
  expectDistinctBlankNodes(all);
}

// Test that `BNODE` inside of an aggregate returns one blank node per input
// row, which shared calls with the same label have in common.
TEST(BlankNodeExpression, insideAggregateReturnsOnePerRow) {
  TestContext context;
  context.context._isPartOfGroupBy = true;
  const size_t numRows = context.context.size();

  // `BNODE()` (no arguments), wrapped in an aggregate.
  {
    auto aggregate = std::make_unique<SampleExpression>(
        false, makeUniqueBlankNodeExpression());
    auto* blankNode = aggregate->children()[0].get();
    ASSERT_TRUE(blankNode->isInsideAggregate());
    auto result = evaluateToIds(*blankNode, context.context);
    EXPECT_EQ(result.size(), numRows);
    expectDistinctBlankNodes(result);
  }
  // `BNODE(<constant>)`, wrapped in two aggregates, shares the blank nodes per
  // row, but not with the same call outside of an aggregate.
  {
    auto aggregate1 =
        std::make_unique<SampleExpression>(false, makeLabeledBlankNode("a"));
    auto aggregate2 =
        std::make_unique<SampleExpression>(false, makeLabeledBlankNode("a"));
    auto outside = makeLabeledBlankNode("a");
    for (SparqlExpression* expression :
         {static_cast<SparqlExpression*>(aggregate1.get()),
          static_cast<SparqlExpression*>(aggregate2.get()), outside.get()}) {
      shareLabeledBlankNodesWithinEvaluation(*expression);
    }
    auto* blankNode1 = aggregate1->children()[0].get();
    auto* blankNode2 = aggregate2->children()[0].get();
    ASSERT_TRUE(blankNode1->isInsideAggregate());
    auto result1 = evaluateToIds(*blankNode1, context.context);
    EXPECT_EQ(result1.size(), numRows);
    EXPECT_EQ(result1, evaluateToIds(*blankNode2, context.context));
    auto all = result1;
    ql::ranges::copy(evaluateToIds(*outside, context.context),
                     std::back_inserter(all));
    expectDistinctBlankNodes(all);
  }
}

// Test that the cache key is different for each call (`BNODE` is not
// deterministic) and contains the solution token.
TEST(BlankNodeExpression, uniqueCacheKey) {
  const auto emptyMap = makeVariableToColumnMap();
  auto expression0 = makeUniqueBlankNodeExpression();
  auto expression1 = makeUniqueBlankNodeExpression();
  EXPECT_EQ(expression0->getCacheKey(emptyMap),
            expression1->getCacheKey(emptyMap));
  EXPECT_NE(expression1->getCacheKey(emptyMap),
            expression1->getCacheKey(emptyMap));

  auto expression2 = makeLabeledBlankNode("Test");
  EXPECT_THAT(
      expression2->getCacheKey(emptyMap),
      ::testing::HasSubstr(expression2->children()[0]->getCacheKey(emptyMap)));
  EXPECT_NE(expression1->getCacheKey(emptyMap),
            expression2->getCacheKey(emptyMap));
  EXPECT_NE(expression2->getCacheKey(emptyMap),
            expression2->getCacheKey(emptyMap));

  // The solution token is also part of the cache key.
  auto map = makeVariableToColumnMap();
  map[Variable{"?token"}] = makeAlwaysDefinedColumn(0);
  shareLabeledBlankNodesViaSolutionToken(*expression2, Variable{"?token"});
  EXPECT_THAT(
      expression2->getCacheKey(map),
      ::testing::HasSubstr(expression2->children()[1]->getCacheKey(map)));
}

// Test that the children are the label and, if set, the solution token.
TEST(BlankNodeExpression, correctChildren) {
  auto expression0 = makeUniqueBlankNodeExpression();
  EXPECT_TRUE(expression0->children().empty());
  auto expression1 = makeLabeledBlankNode("Test");
  EXPECT_EQ(expression1->children().size(), 1);
  shareLabeledBlankNodesViaSolutionToken(*expression1, Variable{"?token"});
  EXPECT_EQ(expression1->children().size(), 2);
  EXPECT_THAT(expression1->containedVariables(),
              ElementsAre(::testing::Pointee(Variable{"?token"})));
}

// Test that two instances of `BNODE` return different blank nodes.
TEST(BlankNodeExpression, uniqueValuesAcrossInstances) {
  TestContext context;
  auto expression0 = makeUniqueBlankNodeExpression();
  auto expression1 = makeUniqueBlankNodeExpression();
  auto result = evaluateToIds(*expression0, context.context);
  ql::ranges::copy(evaluateToIds(*expression1, context.context),
                   std::back_inserter(result));
  EXPECT_EQ(result.size(), 2 * context.context.size());
  expectDistinctBlankNodes(result);
}

// Test that only `BNODE()` is always defined (a label can be invalid).
TEST(BlankNodeExpression, isResultAlwaysDefined) {
  const auto emptyMap = makeVariableToColumnMap();
  EXPECT_FALSE(makeBlankNodeExpression(
                   std::make_unique<IdExpression>(Id::makeFromInt(42)))
                   ->isResultAlwaysDefined(emptyMap));

  EXPECT_TRUE(makeUniqueBlankNodeExpression()->isResultAlwaysDefined(emptyMap));
}

// Test the functions that the parser uses to find the calls of `BNODE`.
TEST(BlankNodeExpression, helperFunctions) {
  auto withoutArgument = makeUniqueBlankNodeExpression();
  auto withArgument = makeLabeledBlankNode("a");
  EXPECT_TRUE(isBlankNodeExpressionWithoutArgument(*withoutArgument));
  EXPECT_FALSE(isBlankNodeExpressionWithoutArgument(*withArgument));
  EXPECT_FALSE(
      isBlankNodeExpressionWithoutArgument(IdExpression{Id::makeFromInt(42)}));

  EXPECT_EQ(countLabeledBlankNodeExpressions(*withoutArgument), 0);
  EXPECT_EQ(countLabeledBlankNodeExpressions(*withArgument), 1);
  // `BNODE(BNODE("a"))` contains two calls with an argument.
  auto nested = makeBlankNodeExpression(std::move(withArgument));
  EXPECT_EQ(countLabeledBlankNodeExpressions(*nested), 2);
}

namespace {
// Run the `query` on the `kg` and return the values of the `variables` for
// each row of the result.
std::vector<std::vector<Id>> runQuery(
    const std::string& kg, const std::string& query,
    const std::vector<std::string>& variables) {
  auto tree = queryPlannerTestHelpers::parseAndPlan(
      query, ad_utility::testing::getQec(kg));
  auto result = tree->getResult();
  auto table = result->idTableView();
  std::vector<std::vector<Id>> rows(table.numRows());
  for (const auto& variable : variables) {
    auto column = tree->getVariableColumn(Variable{variable});
    for (size_t i = 0; i < table.numRows(); ++i) {
      rows.at(i).push_back(table(i, column));
    }
  }
  return rows;
}

// Return the `i`-th column of the `rows`.
std::vector<Id> getColumn(const std::vector<std::vector<Id>>& rows, size_t i) {
  return ad_utility::transform(rows,
                               [i](const auto& row) { return row.at(i); });
}

const std::string kg =
    "<s1> <str> \"foo\" . <s2> <str> \"bar\" . <s1> <p> <o1> . <s1> <p> <o2> .";
}  // namespace

// Test the semantics of `BNODE` with an argument in complete queries, see
// `BlankNodeExpression.cpp` for details.
TEST(BlankNodeExpression, queries) {
  auto trueId = Id::makeFromBool(true);

  // The original bug: `BNODE` with an argument returns a blank node.
  {
    auto rows = runQuery(kg,
                         "SELECT ?b ?isBlank ?isIri { "
                         "BIND(BNODE(\"abc\") AS ?b) "
                         "BIND(ISBLANK(?b) AS ?isBlank) "
                         "BIND(ISIRI(?b) AS ?isIri) }",
                         {"?b", "?isBlank", "?isIri"});
    EXPECT_THAT(rows, ElementsAre(ElementsAre(isBlankNode(), Eq(trueId),
                                              Eq(Id::makeFromBool(false)))));
  }

  // Test `bnode01` of the W3C test suite: two `SELECT` expressions return the
  // same blank node iff the labels are the same, and different blank nodes in
  // different rows.
  {
    auto rows = runQuery(kg,
                         "SELECT ?s1 ?s2 (BNODE(?s1) AS ?b1) (BNODE(?s2) AS "
                         "?b2) { ?a <str> ?s1 . ?b <str> ?s2 }",
                         {"?s1", "?s2", "?b1", "?b2"});
    ASSERT_EQ(rows.size(), 4);
    for (const auto& row : rows) {
      EXPECT_EQ(row.at(0) == row.at(1), row.at(2) == row.at(3));
    }
    expectDistinctBlankNodes(getColumn(rows, 2));
    expectDistinctBlankNodes(getColumn(rows, 3));
  }

  // The same for `BIND`s in the `WHERE` clause, with a `FILTER` in between,
  // and with nested calls whose result is not a blank node.
  {
    auto rows = runQuery(kg,
                         "SELECT ?b1 ?b2 ?equal { ?s <p> ?o "
                         "BIND(STR(BNODE(\"a\")) AS ?str) "
                         "BIND(BNODE(\"a\") AS ?b1) FILTER(?o != <o3>) "
                         "BIND(BNODE(\"a\") AS ?b2) "
                         "BIND(STR(?b1) = ?str AS ?equal) }",
                         {"?b1", "?b2", "?equal"});
    ASSERT_EQ(rows.size(), 2);
    for (const auto& row : rows) {
      EXPECT_EQ(row.at(0), row.at(1));
      EXPECT_EQ(row.at(2), trueId);
    }
    expectDistinctBlankNodes(getColumn(rows, 0));
  }

  // `BIND`s that are separated by a triple (which is a join in the SPARQL
  // algebra) return different blank nodes.
  {
    auto rows = runQuery(kg,
                         "SELECT ?b1 ?b2 { BIND(BNODE(\"a\") AS ?b1) "
                         "?s <p> ?o BIND(BNODE(\"a\") AS ?b2) }",
                         {"?b1", "?b2"});
    ASSERT_EQ(rows.size(), 2);
    EXPECT_EQ(rows.at(0).at(0), rows.at(1).at(0));
    auto blankNodes = getColumn(rows, 1);
    blankNodes.push_back(rows.at(0).at(0));
    expectDistinctBlankNodes(blankNodes);
  }

  // The same holds for a nested group graph pattern, which is joined with the
  // outer one.
  {
    auto rows = runQuery(kg,
                         "SELECT ?b1 ?b2 { BIND(BNODE(\"a\") AS ?b1) "
                         "{ BIND(BNODE(\"a\") AS ?b2) } }",
                         {"?b1", "?b2"});
    ASSERT_EQ(rows.size(), 1);
    expectDistinctBlankNodes(rows.at(0));
  }

  // Calls within the same `FILTER`.
  {
    auto rows = runQuery(
        kg, "SELECT ?o { ?s <p> ?o FILTER(BNODE(\"a\") = BNODE(\"a\")) }",
        {"?o"});
    EXPECT_EQ(rows.size(), 2);
    rows = runQuery(
        kg, "SELECT ?o { ?s <p> ?o FILTER(BNODE(\"a\") = BNODE(\"b\")) }",
        {"?o"});
    EXPECT_EQ(rows.size(), 0);
  }

  // The `SELECT` expressions of a query with `GROUP BY` (outside and inside of
  // aggregates).
  {
    auto rows =
        runQuery(kg,
                 "SELECT ?s (BNODE(\"a\") AS ?b1) (BNODE(\"a\") AS ?b2) "
                 "(COUNT(DISTINCT BNODE(\"a\")) AS ?count) "
                 "{ ?s ?p ?o } GROUP BY ?s",
                 {"?b1", "?b2", "?count"});
    ASSERT_EQ(rows.size(), 2);
    for (const auto& row : rows) {
      EXPECT_EQ(row.at(0), row.at(1));
    }
    expectDistinctBlankNodes(getColumn(rows, 0));
    EXPECT_THAT(getColumn(rows, 2),
                ::testing::UnorderedElementsAre(Id::makeFromInt(3),
                                                Id::makeFromInt(1)));
  }

  // Different subqueries return different blank nodes (see
  // https://github.com/w3c/sparql-query/issues/292).
  {
    auto rows = runQuery(kg,
                         "SELECT * { "
                         "{ SELECT ?s ?b1 { ?s <str> ?o BIND(BNODE(\"a\") AS "
                         "?b1) } } "
                         "{ SELECT ?s ?b2 { ?s <str> ?o BIND(BNODE(\"a\") AS "
                         "?b2) } } }",
                         {"?b1", "?b2"});
    ASSERT_EQ(rows.size(), 2);
    auto blankNodes = getColumn(rows, 0);
    ql::ranges::copy(getColumn(rows, 1), std::back_inserter(blankNodes));
    expectDistinctBlankNodes(blankNodes);
  }

  // Only simple literals (and equivalently `xsd:string`s) are valid labels.
  {
    auto rows = runQuery(
        kg,
        "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> "
        "SELECT * { BIND(BNODE(1) AS ?b1) BIND(BNODE(<x>) AS ?b2) "
        "BIND(BNODE(\"a\"@en) AS ?b3) BIND(BNODE(\"a\"^^xsd:string) AS ?b4) "
        "BIND(BNODE(\"a\") AS ?b5) }",
        {"?b1", "?b2", "?b3", "?b4", "?b5"});
    ASSERT_EQ(rows.size(), 1);
    EXPECT_THAT(rows.at(0),
                ElementsAre(isUndefined(), isUndefined(), isUndefined(),
                            isBlankNode(), isBlankNode()));
    EXPECT_EQ(rows.at(0).at(3), rows.at(0).at(4));
  }
}

// Test that the `SELECT` expressions of a query with `GROUP BY` share their
// blank nodes per group for all the strategies of the `GroupBy`.
TEST(BlankNodeExpression, groupByStrategies) {
  // Expect that `BNODE(?x)` and `BNODE("foo")` return the same blank node iff
  // `?x` is "foo", and that all calls return different blank nodes for
  // different groups.
  auto expectSharedPerGroup = [](const std::string& query,
                                 ad_utility::source_location loc =
                                     AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(loc);
    auto rows = runQuery(kg, query, {"?isFoo", "?b1", "?b2", "?b3"});
    ASSERT_EQ(rows.size(), 2);
    for (const auto& row : rows) {
      EXPECT_EQ(row.at(0) == Id::makeFromBool(true), row.at(1) == row.at(2));
    }
    for (size_t i : {1, 2, 3}) {
      expectDistinctBlankNodes(getColumn(rows, i));
    }
  };
  const std::string aliases =
      "SELECT (?x = \"foo\" AS ?isFoo) (BNODE(?x) AS ?b1) "
      "(BNODE(\"foo\") AS ?b2) (BNODE() AS ?b3) (COUNT(*) AS ?count) ";

  // The input is sorted by `?x`, so with a cold cache, the input is lazy and
  // the `GroupBy` is computed lazily. With a warm cache, the input is
  // materialized.
  ad_utility::testing::getQec(kg)->clearCacheUnpinnedOnly();
  expectSharedPerGroup(aliases + "{ ?s <str> ?x } GROUP BY ?x");
  expectSharedPerGroup(aliases + "{ ?s <str> ?x } GROUP BY ?x");

  // The hash map `GroupBy` (which requires a `Sort` as input), which evaluates
  // the aliases for blocks of several groups.
  const std::string unsortedQuery =
      aliases + "{ ?s <str> ?o BIND(STR(?o) AS ?x) } GROUP BY ?x";
  expectSharedPerGroup(unsortedQuery);
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);
  expectSharedPerGroup(unsortedQuery);
}

// Test the sharing per group with more labels than the `GroupBy` keeps from
// one group to the next (it keeps them only if there are few).
TEST(BlankNodeExpression, groupByWithManyLabels) {
  std::string values;
  for (size_t i = 0; i < 40; ++i) {
    absl::StrAppend(&values, "\"", i, "\" ");
  }
  auto rows = runQuery(kg,
                       "SELECT (BNODE(?x) AS ?b1) (BNODE(?x) AS ?b2) "
                       "{ VALUES ?x { " +
                           values + "} } GROUP BY ?x",
                       {"?b1", "?b2"});
  ASSERT_EQ(rows.size(), 40);
  for (const auto& row : rows) {
    EXPECT_EQ(row.at(0), row.at(1));
  }
  expectDistinctBlankNodes(getColumn(rows, 0));
}
