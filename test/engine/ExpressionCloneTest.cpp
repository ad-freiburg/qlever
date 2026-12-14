// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <range/v3/view/enumerate.hpp>
#include <thread>
#include <typeinfo>

#include "../util/GTestHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "backports/StartsWithAndEndsWith.h"
#include "engine/QueryExecutionContext.h"
#include "engine/QueryPlanner.h"
#include "engine/sparqlExpressions/ExpressionCloneContext.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NowDatetimeExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "index/TripleComponentConversions.h"
#include "parser/GraphPatternOperation.h"
#include "parser/ParsedQuery.h"

namespace {
using namespace sparqlExpression;
using ad_utility::testing::getQec;
using ad_utility::testing::parseQuery;

// The index of the tests, which contains the IRIs and literals of the queries
// below.
const std::string turtle =
    "<s> <p> <o> . <s> <p> \"lit\" . <s> <p> \"3\"^^<http://www.w3.org/2001/"
    "XMLSchema#int> .";

// Return the expression of the first `BIND` of the root graph pattern of `pq`.
const SparqlExpressionPimpl& getFirstBind(const ParsedQuery& pq) {
  for (const auto& op : pq._rootGraphPattern._graphPatterns) {
    if (const auto* bind = std::get_if<parsedQuery::Bind>(&op)) {
      return bind->_expression;
    }
  }
  throw std::runtime_error("The query has no BIND");
}

// Check that `clone` is a deep copy of `original`: All the expressions of
// `clone` are different objects of the same type as the corresponding
// expressions of `original`, with the same descriptor and the same
// `isInsideAggregate()`.
void expectIsDeepCopy(
    const SparqlExpression& original, const SparqlExpression& clone,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto l = generateLocationTrace(loc);
  EXPECT_NE(&original, &clone);
  EXPECT_EQ(typeid(original), typeid(clone));
  EXPECT_EQ(original.descriptor(), clone.descriptor());
  EXPECT_EQ(original.isInsideAggregate(), clone.isInsideAggregate());
  auto originalChildren = original.children();
  auto cloneChildren = clone.children();
  ASSERT_EQ(originalChildren.size(), cloneChildren.size());
  for (size_t i = 0; i < originalChildren.size(); ++i) {
    expectIsDeepCopy(*originalChildren[i], *cloneChildren[i]);
  }
}

// Clone the `expression` and check that the clone is a deep copy (see
// `expectIsDeepCopy`) with the same cache key, unless the expression is not
// deterministic, contains an `EXISTS` (the cache key of which is random
// before planning), or is `NOW()` (which has no value before cloning, see the
// `nowIsTheStartTimeOfTheContext` test below).
void testClone(const SparqlExpressionPimpl& expression,
               ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto l = generateLocationTrace(loc);
  auto* qec = getQec(turtle);
  ExpressionCloneContext context{*qec};
  auto clone = expression;
  clone.cloneFor(context);
  ASSERT_NE(clone.getPimpl(), expression.getPimpl());
  EXPECT_TRUE(clone.isClonedFor(context.id()));
  EXPECT_FALSE(expression.isClonedFor(context.id()));
  expectIsDeepCopy(*expression.getPimpl(), *clone.getPimpl());
  VariableToColumnMap map{qec->getAllocator()};
  for (const auto& [i, name] : ::ranges::views::enumerate(
           std::vector<std::string>{"?s", "?p", "?o", "?x", "?y"})) {
    map.emplace(Variable{name}, makePossiblyUndefinedColumn(i));
  }
  if (expression.isDeterministic() &&
      expression.getExistsExpressions().empty() &&
      typeid(*expression.getPimpl()) != typeid(NowDatetimeExpression)) {
    EXPECT_EQ(clone.getCacheKey(map), expression.getCacheKey(map));
  }
}

}  // namespace

// Clone (at least) one expression of each class and check that the clone is a
// deep copy. In particular, `SparqlExpression::clone` checks that the clone
// has the same type as the original, so this fails for a class that doesn't
// implement `cloneImpl` itself.
TEST(ExpressionClone, cloneOfEachKindOfExpression) {
  std::vector<std::string> expressions{
      "?s",
      "<o>",
      "\"lit\"",
      "\"lit\"@en",
      "42",
      "4.2",
      "true",
      "\"2025-01-01\"^^<http://www.w3.org/2001/XMLSchema#date>",
      "?o + 3 * ?s - (4 / 2)",
      "-?o",
      "!BOUND(?o)",
      "?o = <o> && ?s != \"lit\" || ?o < 3 && ?o <= 3 && ?o > 3 && ?o >= 3",
      "?o IN (<o>, \"lit\", 3)",
      "?o NOT IN (<o>, \"lit\", 3)",
      "IF(BOUND(?o), ?o, 3)",
      "COALESCE(?x, ?o, 3)",
      "CONCAT(STR(?o), \"a\", LCASE(?o), UCASE(?o))",
      "STRLEN(STR(?o)) + STRLEN(?o)",
      "SUBSTR(?o, 1, 2)",
      "STRSTARTS(?o, \"a\") && STRENDS(?o, \"a\") && CONTAINS(?o, \"a\")",
      "STRBEFORE(?o, \"a\")",
      "STRAFTER(?o, \"a\")",
      "REPLACE(?o, \"a\", \"b\")",
      "REGEX(?o, \"^a\")",
      "REGEX(STR(?o), \"^a\")",
      "REGEX(?o, \"a.*b\", \"i\")",
      "LANG(?o) = \"en\" && LANGMATCHES(LANG(?o), \"en\")",
      "DATATYPE(?o)",
      "isIRI(?o) || isBLANK(?o) || isLITERAL(?o) || isNUMERIC(?o)",
      "IRI(?o)",
      "STRDT(\"3\", <http://www.w3.org/2001/XMLSchema#int>)",
      "STRLANG(\"a\", \"en\")",
      "sameTerm(?o, ?s)",
      "YEAR(?o) + MONTH(?o) + DAY(?o) + HOURS(?o) + MINUTES(?o) + "
      "SECONDS(?o)",
      "TZ(?o)",
      "NOW()",
      "RAND()",
      "UUID()",
      "STRUUID()",
      "BNODE()",
      "BNODE(?o)",
      "ABS(?o) + CEIL(?o) + FLOOR(?o) + ROUND(?o)",
      "MD5(?o)",
      "SHA256(?o)",
      "ENCODE_FOR_URI(?o)",
      "<http://www.w3.org/2001/XMLSchema#int>(?o)",
      "<http://www.w3.org/2001/XMLSchema#double>(?o)",
      "<http://www.w3.org/2001/XMLSchema#string>(?o)",
      "<http://www.w3.org/2001/XMLSchema#boolean>(?o)",
      "<http://www.w3.org/2005/xpath-functions/math#pow>(?o, 2)",
      "<http://www.w3.org/2005/xpath-functions/math#sqrt>(?o)",
      "<http://www.w3.org/2005/xpath-functions/math#log>(?o)",
      "<http://www.opengis.net/def/function/geosparql/distance>(?o, ?s)",
      "<http://www.opengis.net/def/function/geosparql/latitude>(?o)",
      "<http://www.opengis.net/def/function/geosparql/sfIntersects>(?o, ?s)",
      "<http://www.opengis.net/def/function/geosparql/centroid>(?o)",
      "<http://www.opengis.net/def/function/geosparql/envelope>(?o)",
      "EXISTS { ?s ?p <o> FILTER(?p != <p>) }",
      "NOT EXISTS { ?s ?p <o> }",
  };
  for (const auto& expression : expressions) {
    auto pq = parseQuery(absl::StrCat("SELECT * WHERE { ?s ?p ?o BIND(",
                                      expression, " AS ?y) }"));
    testClone(getFirstBind(pq));
  }

  std::vector<std::string> aggregates{
      "COUNT(?o)",  "COUNT(DISTINCT ?o)",
      "COUNT(*)",   "COUNT(DISTINCT *)",
      "SUM(?o)",    "AVG(?o) + 1",
      "MIN(?o)",    "MAX(?o)",
      "SAMPLE(?o)", "GROUP_CONCAT(?o; separator=\";\")",
      "STDEV(?o)",
  };
  for (const auto& aggregate : aggregates) {
    auto pq = parseQuery(absl::StrCat(
        "SELECT ?s (", aggregate, " AS ?y) WHERE { ?s ?p ?o } GROUP BY ?s"));
    auto aliases = pq.getAliases();
    ASSERT_EQ(aliases.size(), 1);
    testClone(aliases[0]._expression);
  }
}

// An expression is cloned once per context: copies of it share the clone, and
// cloning a clone for the same context (even with a different
// `ExpressionCloneContext` object) does nothing.
TEST(ExpressionClone, cloneForClonesOncePerContext) {
  auto pq = parseQuery("SELECT * WHERE { ?s ?p ?o BIND(?o + 3 AS ?y) }");
  const auto& original = getFirstBind(pq);
  auto copy1 = original;
  auto copy2 = original;
  auto* qec = getQec(turtle);
  ExpressionCloneContext context{*qec};
  copy1.cloneFor(context);
  copy2.cloneFor(context);
  EXPECT_NE(copy1.getPimpl(), original.getPimpl());
  EXPECT_EQ(copy1.getPimpl(), copy2.getPimpl());
  EXPECT_EQ(context.numClonedSharedExpressions(), 1);

  // The same context again, and a different `ExpressionCloneContext` for the
  // same `QueryExecutionContext`.
  const auto* clone = copy1.getPimpl();
  copy1.cloneFor(context);
  ExpressionCloneContext context2{*qec};
  copy1.cloneFor(context2);
  EXPECT_EQ(copy1.getPimpl(), clone);
  EXPECT_EQ(context2.numClonedSharedExpressions(), 0);

  // A different `QueryExecutionContext`.
  auto* otherQec = getQec("<a> <b> <c> .");
  ExpressionCloneContext otherContext{*otherQec};
  EXPECT_NE(otherContext.id(), context.id());
  copy1.cloneFor(otherContext);
  EXPECT_NE(copy1.getPimpl(), clone);
  EXPECT_NE(copy1.getPimpl(), original.getPimpl());
  EXPECT_TRUE(copy1.isClonedFor(otherContext.id()));
  EXPECT_FALSE(copy1.isClonedFor(context.id()));
}

// The id of a context also contains the `uniqueId()` of the
// `QueryExecutionContext`, so that a context that is created at the address of
// a destroyed one has a different id.
TEST(ExpressionClone, idDistinguishesContextsAtTheSameAddress) {
  auto* qec = getQec(turtle);
  using Id = ExpressionCloneContext::Id;
  EXPECT_EQ((Id{qec, 3}), (Id{qec, 3}));
  EXPECT_NE((Id{qec, 3}), (Id{qec, 4}));
  EXPECT_NE((Id{qec, 3}), (Id{nullptr, 3}));
  ExpressionCloneContext context{*qec};
  EXPECT_EQ(context.id(), (Id{qec, qec->uniqueId()}));
  EXPECT_NE(qec->uniqueId(), getQec("<a> <b> <c> .")->uniqueId());
}

// Expressions that are shared before the cloning are also shared after it, and
// the parts of a split cloned expression (and their conjunction) are still
// clones for the same context.
TEST(ExpressionClone, sharingAndSplitConjunction) {
  auto pq = parseQuery(
      "SELECT * WHERE { ?s ?p ?o BIND(?o > 3 && ?s = <s> && BOUND(?p) AS ?y) "
      "}");
  auto expression = getFirstBind(pq);
  auto* qec = getQec(turtle);
  ExpressionCloneContext context{*qec};

  // Parts that are split before the cloning are not clones, and neither is
  // their conjunction.
  auto parts = expression.splitConjunction();
  ASSERT_EQ(parts.size(), 3);
  auto conjunction = SparqlExpressionPimpl::makeConjunction(parts);
  EXPECT_FALSE(conjunction.isClonedFor(context.id()));

  // Clone the conjunction (which wraps the parts) and the parts.
  auto parts2 = parts;
  for (auto& part : parts2) {
    part.cloneFor(context);
  }
  conjunction.cloneFor(context);
  auto clonedParts = conjunction.splitConjunction();
  ASSERT_EQ(clonedParts.size(), 3);
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_TRUE(clonedParts[i].isClonedFor(context.id()));
    // The clones of the parts are shared with the clone of the conjunction.
    EXPECT_EQ(clonedParts[i].getPimpl(), parts2[i].getPimpl());
    EXPECT_NE(clonedParts[i].getPimpl(), parts[i].getPimpl());
  }
  EXPECT_TRUE(SparqlExpressionPimpl::makeConjunction(clonedParts)
                  .isClonedFor(context.id()));
  // A conjunction of a clone and a non-clone is no clone.
  std::vector mixed{clonedParts[0], parts[1]};
  EXPECT_FALSE(
      SparqlExpressionPimpl::makeConjunction(mixed).isClonedFor(context.id()));
}

// The clone of a constant IRI or literal is evaluated for the index of the
// context it was cloned for, even if the original was already evaluated for a
// different index.
TEST(ExpressionClone, constantsBelongToTheIndexOfTheContext) {
  auto* qecA = getQec(turtle);
  auto* qecB = getQec(
      "<a> <b> <o> . <a> <b> \"aaa\" . <a> <b> \"lit\" . <a> <b> <zz> .");
  for (const std::string& constant : {"<o>", "\"lit\"", "<notInAnyIndex>"}) {
    auto pq = parseQuery(
        absl::StrCat("SELECT * WHERE { ?s ?p ?o BIND(", constant, " AS ?y) }"));
    const auto& original = getFirstBind(pq);

    auto evaluate = [](const SparqlExpressionPimpl& expression,
                       QueryExecutionContext* qec) {
      VariableToColumnMap map{qec->getAllocator()};
      LocalVocab localVocab{ad_utility::testing::makeAllocator()};
      IdTable table{0, qec->getAllocator()};
      EvaluationContext context{
          *qec,
          map,
          table.asStaticView<0>(),
          qec->getAllocator(),
          localVocab,
          std::make_shared<ad_utility::CancellationHandle<>>()};
      auto result = expression.getPimpl()->evaluate(&context);
      return std::get<IdOrLocalVocabEntry>(std::move(result));
    };
    auto expected = [&constant](QueryExecutionContext* qec) {
      TripleComponent tc =
          ql::starts_with(constant, "<")
              ? TripleComponent{TripleComponent::Iri::fromIriref(constant)}
              : TripleComponent{
                    TripleComponent::Literal::fromStringRepresentation(
                        constant)};
      auto id = toValueId(tc, qec->getIndex());
      return id.has_value()
                 ? IdOrLocalVocabEntry{id.value()}
                 : toIdOrLocalVocabEntry(
                       tc.isIri() ? ad_utility::triple_component::
                                        LiteralOrIri{tc.getIri()}
                                  : ad_utility::triple_component::
                                        LiteralOrIri{tc.getLiteral()},
                       qec->getLocalVocabContext());
    };

    // The constants that are contained in both indexes have different IDs,
    // so that this test detects a clone that uses the wrong index.
    if (constant != "<notInAnyIndex>") {
      EXPECT_NE(expected(qecA), expected(qecB));
    }

    // Fill the cache of the original with the value for `qecA`.
    EXPECT_EQ(evaluate(original, qecA), expected(qecA));

    auto clone = original;
    ExpressionCloneContext context{*qecB};
    clone.cloneFor(context);
    EXPECT_EQ(evaluate(clone, qecB), expected(qecB));
    // The original is unchanged.
    EXPECT_EQ(evaluate(original, qecA), expected(qecA));
  }
}

// `ParsedQuery::cloneExpressionsFor` clones the expressions of all the parts of
// a query. Each query has its expression(s) in a different part, so this fails
// if `cloneExpressionsFor` misses one of them.
TEST(ExpressionClone, parsedQueryClonesAllExpressions) {
  auto* qec = getQec(turtle);
  // Each query and the number of its expressions (including internal ones
  // that the parser adds, e.g. for `ORDER BY` with an expression, or the
  // internal alias and the filter on its variable for `HAVING`).
  std::vector<std::pair<std::string, size_t>> queries{
      {"SELECT * { ?s ?p ?o FILTER(?o != <o>) }", 1},
      {"SELECT * { ?s ?p ?o BIND(?o AS ?x) }", 1},
      {"SELECT * { ?s ?p ?o OPTIONAL { ?s ?p ?x FILTER(?x != ?o) } }", 1},
      {"SELECT * { ?s ?p ?o MINUS { ?s ?p ?x FILTER(?x != <o>) } }", 1},
      {"SELECT * { { ?s ?p ?o FILTER(?o != <o>) } UNION { ?s ?p ?o } }", 1},
      {"SELECT * { { ?s ?p ?o } UNION { ?s ?p ?o FILTER(?o != <o>) } }", 1},
      {"SELECT * { GRAPH ?g { ?s ?p ?o FILTER(?o != <o>) } }", 1},
      {"SELECT * { { SELECT ?s { ?s ?p ?o FILTER(?o != <o>) } } }", 1},
      {"SELECT * { ?s ?p ?o FILTER EXISTS { ?s ?p ?x FILTER(?x != <o>) } }", 2},
      {"SELECT (?s AS ?x) { ?s ?p ?o }", 1},
      {"SELECT ?s (COUNT(?o) AS ?c) { ?s ?p ?o } GROUP BY ?s HAVING (?c > 1)",
       3},
      {"SELECT ?s (COUNT(?o) AS ?c) { ?s ?p ?o } GROUP BY ?s "
       "VALUES ?s { <s> }",
       1},
      {"CONSTRUCT { ?s ?p ?o } { ?s ?p ?o } GROUP BY ?s ?p ?o "
       "HAVING (COUNT(?o) > 1)",
       2},
      {"DESCRIBE ?s { ?s ?p ?o FILTER(?o != <o>) }", 1},
      {"SELECT * { ?s ?p ?o } ORDER BY (?o + 1)", 1},
  };
  for (const auto& [query, numExpressions] : queries) {
    auto pq = parseQuery(query);
    ExpressionCloneContext context{*qec};
    pq.cloneExpressionsFor(context);
    EXPECT_EQ(context.numClonedSharedExpressions(), numExpressions) << query;
    // All the expressions are now clones for `context`, so nothing is cloned
    // again.
    ExpressionCloneContext context2{*qec};
    pq.cloneExpressionsFor(context2);
    EXPECT_EQ(context2.numClonedSharedExpressions(), 0) << query;
  }
}

// The `QueryPlanner` plans a query with clones of its expressions, so that two
// plans of copies of the same `ParsedQuery` don't share their expressions.
TEST(ExpressionClone, queryPlannerClonesTheExpressions) {
  auto* qec = getQec(turtle);
  auto pq = parseQuery(
      "SELECT ?s (SUM(?x) AS ?sum) { ?s ?p ?o BIND(STRLEN(STR(?o)) AS ?x) "
      "FILTER(?o != <s> && EXISTS { ?s ?p <o> }) } GROUP BY ?s");
  const auto* original = getFirstBind(pq).getPimpl();
  auto copy1 = pq;
  auto copy2 = pq;
  QueryPlanner{qec, std::make_shared<ad_utility::CancellationHandle<>>()}
      .createExecutionTree(copy1);
  QueryPlanner{qec, std::make_shared<ad_utility::CancellationHandle<>>()}
      .createExecutionTree(copy2);
  EXPECT_NE(getFirstBind(copy1).getPimpl(), original);
  EXPECT_NE(getFirstBind(copy2).getPimpl(), original);
  EXPECT_NE(getFirstBind(copy1).getPimpl(), getFirstBind(copy2).getPimpl());
  EXPECT_EQ(getFirstBind(pq).getPimpl(), original);
}

// Test that `NOW()` has no value after parsing, and gets the start time of
// the `QueryExecutionContext` for which it is cloned.
TEST(ExpressionClone, nowIsTheStartTimeOfTheContext) {
  auto pq = parseQuery("SELECT * WHERE { ?s ?p ?o BIND(NOW() AS ?y) }");
  const auto& original = getFirstBind(pq);
  auto* qec = getQec(turtle);
  VariableToColumnMap map{qec->getAllocator()};

  // Without a value, there is no result, and the cache key is unique.
  auto getValue = [](const SparqlExpressionPimpl& expression) {
    return dynamic_cast<const NowDatetimeExpression&>(*expression.getPimpl())
        .date();
  };
  AD_EXPECT_THROW_WITH_MESSAGE(getValue(original),
                               ::testing::HasSubstr("was not cloned"));
  auto otherParsedQuery =
      parseQuery("SELECT * WHERE { ?s ?p ?o BIND(NOW() AS ?y) }");
  EXPECT_NE(original.getCacheKey(map),
            getFirstBind(otherParsedQuery).getCacheKey(map));
  EXPECT_EQ(original.getCacheKey(map), original.getCacheKey(map));

  // The value of a clone is the start time of the `QueryExecutionContext`.
  ExpressionCloneContext context{*qec};
  auto clone = original;
  clone.cloneFor(context);
  EXPECT_EQ(getValue(clone),
            NowDatetimeExpression::dateFromTime(qec->startTime()));
  EXPECT_THAT(clone.getCacheKey(map), ::testing::StartsWith("NOW "));
  EXPECT_NE(clone.getCacheKey(map), original.getCacheKey(map));

  // A context that is created later has a later start time (the value of
  // `NOW()` has a precision of milliseconds). Cloning the clone for it again
  // takes the new start time, not the one of the first clone.
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  auto* laterQec = getQec(absl::StrCat(turtle, " <later> <p> <o> ."));
  ASSERT_GT(laterQec->startTime(), qec->startTime());
  ExpressionCloneContext laterContext{*laterQec};
  auto laterClone = clone;
  laterClone.cloneFor(laterContext);
  EXPECT_EQ(getValue(laterClone),
            NowDatetimeExpression::dateFromTime(laterQec->startTime()));
  EXPECT_NE(getValue(laterClone), getValue(clone));
  EXPECT_NE(laterClone.getCacheKey(map), clone.getCacheKey(map));
}
