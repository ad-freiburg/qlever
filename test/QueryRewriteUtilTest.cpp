// Copyright 2025, University of Freiburg,
// Chair of Algorithms and Data Structures
// Author: Christoph Ullinger <ullingec@cs.uni-freiburg.de>

#include <gtest/gtest.h>

#include "./QueryRewriteUtilTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/ParsedQueryTestHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/QueryRewriteUtils.h"
#include "engine/filterFacts/Canonicalizer.h"
#include "engine/operation/SpatialJoin.h"
#include "engine/operation/Values.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "parser/data/SparqlFilter.h"

namespace {

using namespace queryRewriteUtilTestHelpers;

using Literal = ad_utility::triple_component::Literal;

// Helper wrapping `rewriteFilterToSpatialJoin` with a test
// `QueryExecutionContext` and a trivial internal-variable generator, so that
// individual test cases can call it with just a `SparqlFilter`.
std::shared_ptr<SpatialJoin> rewrite(const SparqlFilter& filter) {
  size_t count = 0;
  auto* qec = ad_utility::testing::getQec();
  auto generateUniqueVarName = [&count] {
    return Variable{absl::StrCat("?_test_internal_", count++)};
  };
  return rewriteFilterToSpatialJoin(filter, qec, generateUniqueVarName);
}

// _____________________________________________________________________________
TEST(QueryRewriteUtilTest, GetGeoDistanceExpressionParameters) {
  auto [expr1, exp1] = makeTwoArgumentDist();
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*expr1), exp1);

  auto [expr2, exp2] = makeThreeArgumentDist();
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*expr2), exp2);

  auto [expr3, exp3] = makeMetricDist();
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*expr3), exp3);

  auto [expr4, exp4] = makeUnrelated();
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*expr4), exp4);

  // An unsupported expression type (neither a variable, `IdExpression`, nor
  // `StringLiteralExpression`) as the left or right argument is rejected.
  auto unsupportedLeftPtr = makeMetricDistExpression(
      makePowExpression(getExpr(V{"?a"}), getExpr(V{"?c"})), getExpr(V{"?b"}));
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*unsupportedLeftPtr),
                       std::nullopt);
  auto unsupportedRightPtr = makeMetricDistExpression(
      getExpr(V{"?a"}), makePowExpression(getExpr(V{"?b"}), getExpr(V{"?c"})));
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*unsupportedRightPtr),
                       std::nullopt);
}

// Test that a unit given as a variable is replaced by its constant from
// `constantOfVariable`.
TEST(QueryRewriteUtilTest, GetGeoDistanceExpressionParametersUnitVariable) {
  // `geof:distance(?a, ?b, ?u)` and the constants of `?u`.
  auto expr = makeDistWithUnitExpression(getExpr(V{"?a"}), getExpr(V{"?b"}),
                                         getExpr(V{"?u"}));
  auto miles = TripleComponent{
      Iri::fromIrirefWithoutBrackets("http://qudt.org/vocab/unit/MI")};
  auto meters = TripleComponent{Literal::fromStringRepresentation(absl::StrCat(
      "\"http://qudt.org/vocab/unit/M\"^^<", XSD_ANYURI_TYPE, ">"))};
  auto constantOf = [](std::optional<TripleComponent> constant) {
    return [constant](const Variable& variable) {
      EXPECT_EQ(variable, V{"?u"});
      return constant;
    };
  };

  // The unit is the IRI or the `xsd:anyURI` literal of `?u`.
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(*expr, constantOf(miles)),
      GeoDistanceCall{{WITHIN_DIST, V{"?a"}, V{"?b"}}, MILES});
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(*expr, constantOf(meters)),
      GeoDistanceCall{{WITHIN_DIST, V{"?a"}, V{"?b"}}, METERS});

  // Without a constant of `?u` (no `constantOfVariable`, `std::nullopt`, a
  // number or `UNDEF`), the call is not recognized.
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(*expr), std::nullopt);
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(*expr, constantOf(std::nullopt)),
      std::nullopt);
  checkGeoDistanceCall(getGeoDistanceExpressionParameters(
                           *expr, constantOf(TripleComponent{int64_t{5}})),
                       std::nullopt);
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(
          *expr, constantOf(TripleComponent{TripleComponent::UNDEF{}})),
      std::nullopt);

  // A unit that is neither a constant nor a variable is not recognized.
  auto unitPow = makeDistWithUnitExpression(
      getExpr(V{"?a"}), getExpr(V{"?b"}),
      makePowExpression(getExpr(V{"?u"}), getExpr(V{"?c"})));
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(*unitPow, constantOf(miles)),
      std::nullopt);

  // An IRI or literal of `?u` that is not a unit gives `UNKNOWN`, as for a unit
  // written directly in the call.
  auto unknown = GeoDistanceCall{{WITHIN_DIST, V{"?a"}, V{"?b"}}, UNKNOWN};
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(
          *expr, constantOf(TripleComponent{Iri::fromIrirefWithoutBrackets(
                     "http://example.org/nexistepas")})),
      unknown);
  checkGeoDistanceCall(
      getGeoDistanceExpressionParameters(
          *expr, constantOf(TripleComponent{
                     Literal::fromStringRepresentation("\"m\"")})),
      unknown);
}

// _____________________________________________________________________________
TEST(QueryRewriteUtilTest, GetDe9imRelationExpressionParameters) {
  auto [expr1, exp1] = makeDe9imRelation();
  checkDe9imRelationCall(getDe9imRelationExpressionParameters(*expr1), exp1);

  // Not a `geof:relate` call
  auto [expr2, exp2] = makeUnrelated();
  checkDe9imRelationCall(getDe9imRelationExpressionParameters(*expr2),
                         std::nullopt);

  // Invalid DE-9IM pattern (wrong length / characters) is rejected
  auto invalidPtr = makeDe9imRelationExpression(
      getExpr(V{"?a"}), getExpr(V{"?b"}),
      getExpr(Literal::literalWithoutQuotes("invalid")));
  checkDe9imRelationCall(getDe9imRelationExpressionParameters(*invalidPtr),
                         std::nullopt);

  // The third argument must be a fixed string literal: a variable is
  // rejected, even if it happens to be bound to a valid pattern at runtime.
  auto variablePatternPtr = makeDe9imRelationExpression(
      getExpr(V{"?a"}), getExpr(V{"?b"}), getExpr(V{"?pattern"}));
  checkDe9imRelationCall(
      getDe9imRelationExpressionParameters(*variablePatternPtr), std::nullopt);

  // A constant left argument.
  auto nonVarLeftPtr = makeDe9imRelationExpression(
      getExpr(ValueId::makeFromInt(42)), getExpr(V{"?b"}),
      getExpr(Literal::literalWithoutQuotes("T*T***T**")));
  De9imRelationCall nonVarLeftExp{
      {DE9IM, TripleComponent{ValueId::makeFromInt(42)}, V{"?b"}},
      parseDe9imFilterString("T*T***T**").value()};
  checkDe9imRelationCall(getDe9imRelationExpressionParameters(*nonVarLeftPtr),
                         nonVarLeftExp);

  // A constant right argument.
  auto nonVarRightPtr = makeDe9imRelationExpression(
      getExpr(V{"?a"}), getExpr(ValueId::makeFromInt(42)),
      getExpr(Literal::literalWithoutQuotes("T*T***T**")));
  De9imRelationCall nonVarRightExp{
      {DE9IM, V{"?a"}, TripleComponent{ValueId::makeFromInt(42)}},
      parseDe9imFilterString("T*T***T**").value()};
  checkDe9imRelationCall(getDe9imRelationExpressionParameters(*nonVarRightPtr),
                         nonVarRightExp);

  // An unsupported expression type (neither a variable, `IdExpression`, nor
  // `StringLiteralExpression`) as an argument is rejected. This also covers
  // `IriExpression`, since no GeoSPARQL predicate supported here operates on
  // IRIs.
  auto unsupportedArgPtr = makeDe9imRelationExpression(
      makePowExpression(getExpr(V{"?a"}), getExpr(V{"?c"})), getExpr(V{"?b"}),
      getExpr(Literal::literalWithoutQuotes("T*T***T**")));
  checkDe9imRelationCall(
      getDe9imRelationExpressionParameters(*unsupportedArgPtr), std::nullopt);
  auto unsupportedRightArgPtr = makeDe9imRelationExpression(
      getExpr(V{"?a"}), makePowExpression(getExpr(V{"?b"}), getExpr(V{"?c"})),
      getExpr(Literal::literalWithoutQuotes("T*T***T**")));
  checkDe9imRelationCall(
      getDe9imRelationExpressionParameters(*unsupportedRightArgPtr),
      std::nullopt);

  // A syntactically valid pattern that could still match disjoint geometries
  // is rejected, because `geof:relate` currently only supports patterns that
  // already imply an intersection.
  auto disjointPatternPtr = makeDe9imRelationExpression(
      getExpr(V{"?a"}), getExpr(V{"?b"}),
      getExpr(Literal::literalWithoutQuotes("FF*FF****")));
  checkDe9imRelationCall(
      getDe9imRelationExpressionParameters(*disjointPatternPtr), std::nullopt);
}

// _____________________________________________________________________________
TEST(QueryRewriteUtilTest, RewriteFilterToSpatialJoin) {
  auto D = &ValueId::makeFromDouble;

  // Construct `FILTER(geof:metricDistance(?a, ?b) <= 10.0)`
  auto [distExpr, distCall] = makeMetricDist();
  auto exprSharedPtr = makeLessEqualSharedPtr(std::move(distExpr), D(10.0));
  SparqlFilter filter{
      SparqlExpressionPimpl{std::move(exprSharedPtr),
                            "<http://www.opengis.net/def/function/geosparql/"
                            "metricDistance>(?a, ?b) <= 10.0"}};

  // Convert to `SpatialJoinConfiguration`
  auto sj = rewrite(filter);
  ASSERT_NE(sj, nullptr);
  const auto& sjConf = sj->onlyForTestingGetConfig();
  EXPECT_EQ(sjConf.left_, V{"?a"});
  EXPECT_EQ(sjConf.right_, V{"?b"});
  EXPECT_EQ(sjConf.getJoinType(), WITHIN_DIST);
  EXPECT_EQ(sj->getMaxDist(), 10.0);
  // Both sides are variables, so no child is prebuilt.
  EXPECT_EQ(sj->onlyForTestingGetLeftChild(), nullptr);
  EXPECT_EQ(sj->onlyForTestingGetRightChild(), nullptr);

  // Unrelated `FILTER(math:pow(?a, ?b) <= 10.0)` results in `nullptr`
  auto [unrelExpr, unrelCall] = makeUnrelated();
  auto unrelExprSharedPtr =
      makeLessEqualSharedPtr(std::move(unrelExpr), D(10.0));
  SparqlFilter unrelFilter{SparqlExpressionPimpl{
      std::move(unrelExprSharedPtr),
      "<http://www.w3.org/2005/xpath-functions/math#pow>(?a, ?b) <= 10.0"}};
  EXPECT_EQ(rewrite(unrelFilter), nullptr);

  // Construct `FILTER(geof:relate(?a, ?b, "T*T***T**"))`
  auto [de9imExpr, de9imCall] = makeDe9imRelation();
  std::shared_ptr<SparqlExpression> de9imSharedPtr = std::move(de9imExpr);
  SparqlFilter de9imFilter{
      SparqlExpressionPimpl{std::move(de9imSharedPtr),
                            "<http://www.opengis.net/def/function/geosparql/"
                            "relate>(?a, ?b, \"T*T***T**\")"}};

  auto de9imSj = rewrite(de9imFilter);
  ASSERT_NE(de9imSj, nullptr);
  const auto& de9imSjConf = de9imSj->onlyForTestingGetConfig();
  EXPECT_EQ(de9imSjConf.left_, V{"?a"});
  EXPECT_EQ(de9imSjConf.right_, V{"?b"});
  EXPECT_EQ(de9imSjConf.getJoinType(), DE9IM);
  const auto& de9imTask = std::get<LibSpatialJoinConfig>(de9imSjConf.task_);
  EXPECT_EQ(de9imTask.de9imFilter_, parseDe9imFilterString("T*T***T**"));
}

// _____________________________________________________________________________
TEST(QueryRewriteUtilTest, RewriteFilterToSpatialJoinWithFixedValue) {
  auto D = &ValueId::makeFromDouble;
  auto point = ValueId::makeFromGeoPoint({1, 1});

  // `FILTER(geof:metricDistance(?a, <fixed point>) <= 10.0)`: the right-hand
  // side is a fixed value, so it must be resolved to a fresh internal
  // variable together with a one-row `VALUES` tree binding it.
  auto distExpr = makeMetricDistExpression(getExpr(V{"?a"}), getExpr(point));
  auto exprSharedPtr = makeLessEqualSharedPtr(std::move(distExpr), D(10.0));
  SparqlFilter filter{
      SparqlExpressionPimpl{std::move(exprSharedPtr),
                            "<http://www.opengis.net/def/function/geosparql/"
                            "metricDistance>(?a, <fixed point>) <= 10.0"}};

  auto sj = rewrite(filter);
  ASSERT_NE(sj, nullptr);
  const auto& sjConf = sj->onlyForTestingGetConfig();
  EXPECT_EQ(sjConf.left_, V{"?a"});
  EXPECT_NE(sjConf.right_, V{"?a"});
  EXPECT_EQ(sj->onlyForTestingGetLeftChild(), nullptr);
  ASSERT_NE(sj->onlyForTestingGetRightChild(), nullptr);

  // The prebuilt child is a one-row `VALUES` clause binding `sjConf.right_`
  // to the fixed point.
  const auto* values = dynamic_cast<const Values*>(
      sj->onlyForTestingGetRightChild()->getRootOperation().get());
  ASSERT_NE(values, nullptr);
  EXPECT_EQ(values->getResultWidth(), 1u);

  // Both sides fixed: nothing to join on, so this is left to ordinary
  // `FILTER` evaluation.
  auto bothFixedExpr = makeMetricDistExpression(getExpr(point), getExpr(point));
  auto bothFixedSharedPtr =
      makeLessEqualSharedPtr(std::move(bothFixedExpr), D(10.0));
  SparqlFilter bothFixedFilter{SparqlExpressionPimpl{
      std::move(bothFixedSharedPtr),
      "<http://www.opengis.net/def/function/geosparql/"
      "metricDistance>(<fixed point>, <fixed point>) <= 10.0"}};
  EXPECT_EQ(rewrite(bothFixedFilter), nullptr);
}

// _____________________________________________________________________________
TEST(QueryRewriteUtilTest, GetGeoFunctionExpressionParametersWithFixedValue) {
  // A fixed IRI operand is rejected: no GeoSPARQL predicate supported here
  // operates on IRIs (only variables, `ValueId`s, and string/WKT literals).
  auto iriPtr = makeGeoRelationExpression<INTERSECTS>(
      getExpr(V{"?a"}),
      getExpr(Iri::fromIrirefWithoutBrackets("http://example.com/geom")));
  checkGeoFunctionCall(getGeoFunctionExpressionParameters(*iriPtr),
                       std::nullopt);

  // An unsupported expression type (neither a variable, `IdExpression`, nor
  // `StringLiteralExpression`) as an argument is rejected.
  auto unsupportedArgPtr = makeGeoRelationExpression<INTERSECTS>(
      makePowExpression(getExpr(V{"?a"}), getExpr(V{"?c"})), getExpr(V{"?b"}));
  checkGeoFunctionCall(getGeoFunctionExpressionParameters(*unsupportedArgPtr),
                       std::nullopt);
}

// Test that a FILTER is split into its conjuncts iff one of them is a fact,
// that each conjunct keeps its original input as descriptor, and that a
// conjunct which is a fact only with the definitions of its group is followed
// by an equivalent FILTER without them, which is only for the rewrite.
TEST(QueryRewriteUtilTest, RewriteFiltersWithFacts) {
  // The descriptors of the FILTERs after the rewrite (with a prefix for those
  // that are only for the rewrite).
  auto rewrite = [](std::string_view filter,
                    std::string_view definitions = "") {
    auto query = ad_utility::testing::parseQuery(absl::StrCat(
        "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
        "SELECT * { ?a <p> ?b . ?x <p> ?y . ",
        definitions, " FILTER(", filter, ") }"));
    auto filters = query._rootGraphPattern._filters;
    rewriteFiltersWithFacts(filters,
                            filterFacts::collectDefinitions(
                                query._rootGraphPattern._graphPatterns));
    std::vector<std::string> descriptors;
    for (const auto& f : filters) {
      descriptors.push_back(
          absl::StrCat(f.isOnlyForRewrite_ ? "only for rewrite: " : "",
                       f.expression_.getDescriptor()));
    }
    return descriptors;
  };
  using ::testing::ElementsAre;

  // A conjunct that is a fact, also in a nested `&&`.
  EXPECT_THAT(rewrite("geof:distance(?y, ?b) <= 0.5 && ?x != ?a"),
              ElementsAre("geof:distance(?y, ?b) <= 0.5", "?x != ?a"));
  EXPECT_THAT(
      rewrite("?x != ?a && (geof:distance(?y, ?b) < 0.5 && ?x != <c>)"),
      ElementsAre("?x != ?a", "geof:distance(?y, ?b) < 0.5", "?x != <c>"));

  // No conjunct is a fact, or the FILTER is no `&&`.
  for (std::string_view filter : {"geof:distance(?y, ?b) > 0.5 && ?x != ?a",
                                  "geof:distance(?y, ?b) <= 0.5 || ?x != ?a"}) {
    EXPECT_THAT(rewrite(filter), ElementsAre(absl::StrCat("(", filter, ")")));
  }

  // A fact with the maximum distance from `VALUES` is followed by the
  // equivalent FILTER without it, which is a regular FILTER if the maximum
  // distance differs between the rows.
  EXPECT_THAT(
      rewrite("geof:distance(?y, ?b) <= ?r && ?x != ?a", "VALUES ?r { 0.5 }"),
      ElementsAre("geof:distance(?y, ?b) <= ?r",
                  "only for rewrite: geof:metricDistance(?y, ?b) <= 500",
                  "?x != ?a"));
  EXPECT_THAT(rewrite("geof:distance(?y, ?b) <= ?r", "VALUES ?r { 0.5 1 }"),
              ElementsAre("(geof:distance(?y, ?b) <= ?r)",
                          "geof:metricDistance(?y, ?b) <= 1000"));

  // The same with a constant geometry that is not a point (which stays a
  // literal, while a point becomes an `Id`).
  std::string line =
      "\"LINESTRING(7.8 48.0, 7.8 48.1)\"^^"
      "<http://www.opengis.net/ont/geosparql#wktLiteral>";
  EXPECT_THAT(
      rewrite(absl::StrCat("geof:distance(?y, ", line, ") <= ?r && ?x != ?a"),
              "VALUES ?r { 0.5 }"),
      ElementsAre(absl::StrCat("geof:distance(?y, ", line, ") <= ?r"),
                  absl::StrCat("only for rewrite: geof:metricDistance(?y, ",
                               line, ") <= 500"),
                  "?x != ?a"));
}

}  // namespace
