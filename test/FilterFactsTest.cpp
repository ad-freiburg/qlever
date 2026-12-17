// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include <cmath>
#include <limits>

#include "./util/GTestHelpers.h"
#include "./util/ParsedQueryTestHelpers.h"
#include "engine/filterFacts/Canonicalizer.h"
#include "engine/filterFacts/Recognizers.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "util/RuntimeParametersTestHelpers.h"

namespace {

using namespace filterFacts;
using ::testing::ElementsAre;
using valueIdComparators::Comparison;
using V = Variable;
using Literal = ad_utility::triple_component::Literal;

// A parsed query and the canonical form of the FILTERs of its root group
// graph pattern (which shares the expressions of the query).
struct Canonical {
  ParsedQuery query_;
  std::vector<Conjunct> conjuncts_;
};

// Parse `SELECT * { ?a <p> ?ga . ?b <p> ?gb . <definitions> FILTER(<filter>)
// }` and canonicalize its FILTER with the definitions of the group.
Canonical canonical(std::string_view filter,
                    std::string_view definitions = "") {
  Canonical result{
      ad_utility::testing::parseQuery(absl::StrCat(
          "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
          "PREFIX unit: <http://qudt.org/vocab/unit/> "
          "SELECT * { ?a <p> ?ga . ?b <p> ?gb . ",
          definitions, " FILTER(", filter, ") }")),
      {}};
  const auto& group = result.query_._rootGraphPattern;
  auto defs = collectDefinitions(group._graphPatterns);
  for (const auto& f : group._filters) {
    ql::ranges::move(canonicalize(f.expression_, defs),
                     std::back_inserter(result.conjuncts_));
  }
  return result;
}

// A constant `point` as a WKT literal.
std::string wkt(std::string_view point) {
  return absl::StrCat("\"", point,
                      "\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
}

// Matcher for a `Conjunct` whose canonical form is `distance op meters`
// (compared with a tolerance, because the factors of the conversion of units
// are rounded).
auto distanceComparison(Comparison op, double meters, double tolerance = 1e-3) {
  using namespace ::testing;
  return Field(
      &Conjunct::canonical_,
      VariantWith<DistanceComparison>(AllOf(
          Field(&DistanceComparison::lhs_, Eq(Distance{V{"?ga"}, V{"?gb"}})),
          Field(&DistanceComparison::op_, op),
          Field(&DistanceComparison::rhs_, DoubleNear(meters, tolerance)))));
}

// Matcher for a `Conjunct` whose canonical form is the `relation`.
auto geoRelation(const GeoRelation& relation) {
  return ::testing::Field(&Conjunct::canonical_,
                          ::testing::VariantWith<GeoRelation>(relation));
}

// Matcher for a `Conjunct` that is `Opaque` with the given `expression`.
auto opaque(const sparqlExpression::SparqlExpression* expression) {
  using namespace ::testing;
  return AllOf(
      Field(&Conjunct::canonical_, VariantWith<Opaque>(_)),
      Field(&Conjunct::expression_,
            ResultOf(
                [](const sparqlExpression::SparqlExpressionPimpl& pimpl) {
                  return pimpl.getPimpl();
                },
                expression)));
}

// Test that `distance < number` and `distance <= number` become a
// `DistanceComparison` with the number in meters, also in a nested `&&`.
TEST(FilterFactsCanonicalizer, Distance) {
  // Expect that `filter` is a single `DistanceComparison` `distance op meters`.
  auto expect = [](std::string_view filter, Comparison op, double meters,
                   ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    EXPECT_THAT(canonical(filter).conjuncts_,
                ElementsAre(distanceComparison(op, meters)));
  };

  // Different distance functions and units.
  expect("geof:distance(?ga, ?gb, unit:M) <= 500", Comparison::LE, 500);
  expect("geof:distance(?ga, ?gb) <= 0.5", Comparison::LE, 500);
  expect("geof:metricDistance(?ga, ?gb) < 500", Comparison::LT, 500);
  expect("geof:distance(?ga, ?gb, unit:MI) < 1", Comparison::LT, 1609.344);

  // A number in meters is exactly the number of the FILTER (whereas
  // `1001 / 1000 * 1000` and `63.7 / 1000 * 1000` are not). The number `63.7`
  // of the FILTER is stored as an `Id`, which rounds its mantissa.
  EXPECT_THAT(canonical("geof:metricDistance(?ga, ?gb) <= 1001").conjuncts_,
              ElementsAre(distanceComparison(Comparison::LE, 1001, 0)));
  EXPECT_THAT(canonical("geof:distance(?ga, ?gb, unit:M) < 63.7").conjuncts_,
              ElementsAre(distanceComparison(
                  Comparison::LT, Id::makeFromDouble(63.7).getDouble(), 0)));

  // Each conjunct of `&&` is canonicalized on its own, and the `Opaque` one
  // has its subexpression.
  auto result = canonical(
      "geof:metricDistance(?ga, ?gb) <= 500 && "
      "(?a != ?b && geof:metricDistance(?ga, ?gb) < 400)");
  const auto& root =
      *result.query_._rootGraphPattern._filters[0].expression_.getPimpl();
  const auto* notEqual = root.children()[1]->children()[0].get();
  EXPECT_THAT(
      result.conjuncts_,
      ElementsAre(distanceComparison(Comparison::LE, 500), opaque(notEqual),
                  distanceComparison(Comparison::LT, 400)));
}

// Test that a variable is replaced by its definition from `VALUES` or `BIND`
// (for the distance and the number).
TEST(FilterFactsCanonicalizer, Definitions) {
  auto expect = [](std::string_view definitions, std::string_view filter,
                   Comparison op, double meters,
                   ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    EXPECT_THAT(canonical(filter, definitions).conjuncts_,
                ElementsAre(distanceComparison(op, meters)));
  };
  expect("VALUES ?r { 500 }", "geof:metricDistance(?ga, ?gb) <= ?r",
         Comparison::LE, 500);
  expect("BIND(0.5 AS ?r)", "geof:distance(?ga, ?gb) < ?r", Comparison::LT,
         500);
  expect("BIND(geof:metricDistance(?ga, ?gb) AS ?d)", "?d <= 500",
         Comparison::LE, 500);

  // A variable with several values is not replaced.
  auto several =
      canonical("geof:metricDistance(?ga, ?gb) <= ?r", "VALUES ?r { 500 600 }");
  EXPECT_THAT(several.conjuncts_,
              ElementsAre(opaque(several.query_._rootGraphPattern._filters[0]
                                     .expression_.getPimpl())));

  // A variable without a value (two `VALUES` clauses without a common value) is
  // not replaced.
  auto none = canonical("geof:metricDistance(?ga, ?gb) <= ?r",
                        "VALUES ?r { 500 } VALUES ?r { 600 }");
  EXPECT_THAT(
      none.conjuncts_,
      ElementsAre(opaque(
          none.query_._rootGraphPattern._filters[0].expression_.getPimpl())));
}

// Test that a comparison of `LANG(?x)` with constants (also with `IN`, `||`,
// swapped operands, and definitions) becomes a `LangEquals`, which is not
// exact if a constant has different values in different rows.
TEST(FilterFactsCanonicalizer, Lang) {
  // `?y` is bound by `VALUES` (if it was bound by a triple, the parser would
  // already apply the language filters).
  auto expect = [](std::string_view definitions, std::string_view filter,
                   std::vector<std::string_view> langs, bool exact = true,
                   ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    std::vector<TripleComponent> rhs;
    for (auto lang : langs) {
      rhs.emplace_back(Literal::literalWithoutQuotes(lang));
    }
    EXPECT_THAT(
        canonical(filter, absl::StrCat("VALUES ?y { \"a\"@en } ", definitions))
            .conjuncts_,
        ElementsAre(::testing::Field(&Conjunct::canonical_,
                                     ::testing::VariantWith<LangEquals>(
                                         LangEquals{V{"?y"}, rhs, exact}))));
  };

  // `=` with the operands in either order, `IN` and `||`, also with a
  // definition for `LANG(?y)` or for the constant.
  expect("", "LANG(?y) = \"en\"", {"en"});
  expect("", "\"en\" = LANG(?y)", {"en"});
  expect("BIND(LANG(?y) AS ?l)", "?l = \"en\"", {"en"});
  expect("BIND(\"en\" AS ?l)", "LANG(?y) = ?l", {"en"});
  expect("", "LANG(?y) IN (\"en\", \"de\")", {"en", "de"});
  expect("BIND(LANG(?y) AS ?l)", "?l IN (\"en\", \"de\")", {"en", "de"});
  expect("", "LANG(?y) = \"en\" || LANG(?y) = \"de\"", {"en", "de"});

  // A constant with different values in different rows makes the comparison
  // not exact, also in `IN` and on either side of `||`.
  std::string_view values = "VALUES ?l { \"en\" \"de\" }";
  expect(values, "LANG(?y) = ?l", {"en", "de"}, false);
  expect(values, "LANG(?y) IN (?l, \"fr\")", {"en", "de", "fr"}, false);
  expect(values, "LANG(?y) = ?l || LANG(?y) = \"fr\"", {"en", "de", "fr"},
         false);
  expect(values, "LANG(?y) = \"fr\" || LANG(?y) = ?l", {"fr", "en", "de"},
         false);

  // Different variables, other comparisons, or an operand that is not a
  // constant.
  for (std::string_view filter : {"LANG(?y) = \"en\" || LANG(?ga) = \"de\"",
                                  "LANG(?y) = \"en\" || LANG(?y) != \"de\"",
                                  "LANG(?y) != \"en\"", "LANG(?y) = ?ga"}) {
    EXPECT_THAT(canonical(filter, "VALUES ?y { \"a\"@en }").conjuncts_,
                ElementsAre(::testing::Field(
                    &Conjunct::canonical_,
                    ::testing::VariantWith<Opaque>(::testing::_))))
        << filter;
  }
}

// Test that only the columns of `VALUES` without `UNDEF`, the `BIND`s of
// constants and the `BIND`s whose target is equivalent to their expression are
// definitions.
TEST(FilterFactsCanonicalizer, CollectDefinitions) {
  using ::testing::Key;
  using ::testing::UnorderedElementsAre;
  auto query = ad_utility::testing::parseQuery(
      "SELECT * { ?a <p> ?ga . BIND(?ga AS ?x) BIND(STR(?x) AS ?u) "
      "BIND(?gb AS ?y) ?b <p> ?gb . "
      "BIND(RAND() AS ?z) BIND(NOW() AS ?n) BIND(?ga AS ?w) ?w <q> ?o . "
      "VALUES (?r ?s) { (1 UNDEF) } BIND(500 AS ?c) ?c <q> ?o2 }");
  auto defs = collectDefinitions(query._rootGraphPattern._graphPatterns);

  // `?x` is only used by a later `BIND` and `NOW()` is the same in all rows,
  // but `?u` uses `?x`, which may be unbound, `?y` is bound before `?gb`, `?z`
  // is not deterministic, and `?w` is bound again by a later triple.
  EXPECT_THAT(defs.expressions_,
              UnorderedElementsAre(Key(V{"?x"}), Key(V{"?n"})));

  // The target of a `BIND` of a constant has this value, even if a later
  // triple binds it again.
  EXPECT_THAT(defs.constants_,
              UnorderedElementsAre(Key(V{"?r"}), Key(V{"?c"})));

  // A later subquery with a `GROUP BY` may bind the target by an alias of its
  // `SELECT` clause, and a later named cached result may bind any variable.
  auto subquery = ad_utility::testing::parseQuery(
      "SELECT * { ?a <p> ?ga . BIND(?ga AS ?x) BIND(?ga AS ?y) "
      "{ SELECT (MIN(?o) AS ?x) { ?s <q> ?o } GROUP BY ?s } }");
  EXPECT_THAT(collectDefinitions(subquery._rootGraphPattern._graphPatterns)
                  .expressions_,
              UnorderedElementsAre(Key(V{"?y"})));
  auto cached = ad_utility::testing::parseQuery(
      "SELECT * { ?a <p> ?ga . BIND(?ga AS ?x) "
      "SERVICE ql:cached-result-with-name-foo {} }");
  EXPECT_THAT(
      collectDefinitions(cached._rootGraphPattern._graphPatterns).expressions_,
      ::testing::IsEmpty());

  // A variable of several `VALUES` clauses has the values in all of them
  // without `UNDEF` in its column.
  auto values = ad_utility::testing::parseQuery(
      "SELECT * { VALUES ?r { 1 2 3 } VALUES ?r { UNDEF 1 4 } "
      "VALUES ?r { 3 4 2 } }");
  EXPECT_THAT(
      collectDefinitions(values._rootGraphPattern._graphPatterns).constants_,
      UnorderedElementsAre(::testing::Pair(
          V{"?r"}, ElementsAre(TripleComponent{2}, TripleComponent{3}))));

  // A `BIND` of `UNDEF` (here of an unknown function in the syntax test mode)
  // is not a constant, because a later triple binds its target freely.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::syntaxTestMode_>(true);
  auto undef = ad_utility::testing::parseQuery(
      "SELECT * { BIND(<unknown>() AS ?u) ?u <q> ?o }");
  EXPECT_THAT(
      collectDefinitions(undef._rootGraphPattern._graphPatterns).constants_,
      ::testing::IsEmpty());
}

// Test that a relation `geof:sf...(a, b)` or `geof:relate(a, b, pattern)` with
// a constant DE-9IM pattern becomes a `GeoRelation`, also in a `&&`.
TEST(FilterFactsCanonicalizer, GeoRelation) {
  using enum SpatialJoinType::Enum;
  GeoRelation intersects{INTERSECTS, V{"?ga"}, V{"?gb"}, std::nullopt};

  // A `geof:sf...` function.
  EXPECT_THAT(canonical("geof:sfIntersects(?ga, ?gb)").conjuncts_,
              ElementsAre(geoRelation(intersects)));
  EXPECT_THAT(canonical("geof:sfWithin(?gb, ?ga)").conjuncts_,
              ElementsAre(geoRelation(
                  GeoRelation{WITHIN, V{"?gb"}, V{"?ga"}, std::nullopt})));

  // `geof:relate` with a constant DE-9IM pattern.
  EXPECT_THAT(
      canonical("geof:relate(?ga, ?gb, \"T*T***T**\")").conjuncts_,
      ElementsAre(geoRelation(GeoRelation{
          DE9IM, V{"?ga"}, V{"?gb"},
          De9imFilterString{'T', '*', 'T', '*', '*', '*', 'T', '*', '*'}})));

  // A relation as a conjunct of `&&`.
  auto result = canonical("?a != ?b && geof:sfIntersects(?ga, ?gb)");
  const auto& root =
      *result.query_._rootGraphPattern._filters[0].expression_.getPimpl();
  EXPECT_THAT(result.conjuncts_, ElementsAre(opaque(root.children()[0].get()),
                                             geoRelation(intersects)));
}

// Test that every other expression stays `Opaque`.
TEST(FilterFactsCanonicalizer, Opaque) {
  // Expect that `filter` is a single `Opaque` conjunct with the whole
  // expression of the FILTER.
  auto expectOpaque = [](std::string_view filter,
                         ad_utility::source_location l =
                             AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto result = canonical(filter);
    EXPECT_THAT(result.conjuncts_,
                ElementsAre(opaque(result.query_._rootGraphPattern._filters[0]
                                       .expression_.getPimpl())));
  };

  // A comparison other than `distance < number` or `distance <= number`.
  expectOpaque("geof:metricDistance(?ga, ?gb) > 500");
  expectOpaque("500 >= geof:metricDistance(?ga, ?gb)");

  // A right side that is not a number.
  expectOpaque("geof:metricDistance(?ga, ?gb) <= \"500\"");
  expectOpaque("geof:metricDistance(?ga, ?gb) <= ?a");
  expectOpaque("geof:metricDistance(?ga, ?gb) <= STRLEN(?a)");

  // A left side that is not a distance in a unit of length.
  expectOpaque("geof:metricDistance(?ga, ?gb) + 1 <= 500");
  expectOpaque("?a <= 500");
  expectOpaque("geof:distance(?ga, ?gb, unit:M2) <= 500");

  // A `geof:relate` whose DE-9IM pattern is not a constant, or can match
  // disjoint geometries.
  expectOpaque("geof:relate(?ga, ?gb, ?a)");
  expectOpaque("geof:relate(?ga, ?gb, \"FF*FF****\")");

  // No comparison, or a comparison inside `||`.
  expectOpaque("BOUND(?a)");
  expectOpaque("geof:metricDistance(?ga, ?gb) <= 500 || ?a = 1");
}

// Test that `distance <= c` and `distance < c` for a finite number `c >= 0`
// between two different operands (at least one of them a variable) are
// recognized as `DistanceBound`.
TEST(FilterFactsRecognizers, DistanceBound) {
  // Recognize the `DistanceBound` of the single conjunct of `filter`, and a
  // constant point.
  auto recognize = [](std::string_view filter) {
    auto result = canonical(filter);
    EXPECT_EQ(result.conjuncts_.size(), 1u) << filter;
    return recognizeDistanceBound(result.conjuncts_.at(0));
  };
  auto point = wkt("POINT(7.8 48.0)");
  Distance distance{V{"?ga"}, V{"?gb"}};

  // `<=` and `<` (where the maximum distance is the largest `double` below
  // the number).
  EXPECT_THAT(recognize("geof:distance(?ga, ?gb, unit:M) <= 500"),
              ::testing::Optional(DistanceBound{distance, 500}));
  EXPECT_THAT(
      recognize("geof:metricDistance(?ga, ?gb) < 500"),
      ::testing::Optional(DistanceBound{
          distance,
          std::nextafter(500.0, -std::numeric_limits<double>::infinity())}));

  // A constant geometry on either side.
  EXPECT_THAT(
      recognize(absl::StrCat("geof:metricDistance(?ga, ", point, ") <= 500")),
      ::testing::Optional(::testing::Field(
          &DistanceBound::distance_,
          ::testing::Field(&Distance::a_, TripleComponent{V{"?ga"}}))));
  EXPECT_THAT(
      recognize(absl::StrCat("geof:metricDistance(", point, ", ?gb) <= 500")),
      ::testing::Optional(::testing::Field(
          &DistanceBound::distance_,
          ::testing::Field(&Distance::b_, TripleComponent{V{"?gb"}}))));

  // A negative, infinite (also after the conversion to meters) or NaN maximum
  // distance, the same variable or two constants, or no `DistanceComparison` at
  // all.
  auto xsdDouble = std::string{"^^<http://www.w3.org/2001/XMLSchema#double>"};
  for (std::string filter :
       {std::string{"geof:metricDistance(?ga, ?gb) <= -1"},
        std::string{"geof:metricDistance(?ga, ?gb) < 0"},
        absl::StrCat("geof:metricDistance(?ga, ?gb) <= \"INF\"", xsdDouble),
        absl::StrCat("geof:metricDistance(?ga, ?gb) < \"INF\"", xsdDouble),
        std::string{"geof:distance(?ga, ?gb) < 1e306"},
        absl::StrCat("geof:metricDistance(?ga, ?gb) <= \"NaN\"", xsdDouble),
        std::string{"geof:metricDistance(?ga, ?ga) <= 500"},
        absl::StrCat("geof:metricDistance(", point, ", ",
                     wkt("POINT(7.9 48.1)"), ") <= 500"),
        std::string{"BOUND(?a)"}}) {
    EXPECT_EQ(recognize(filter), std::nullopt) << filter;
  }
}

// Test that a `LangEquals` with plain string literals is recognized as
// `LangIn`.
TEST(FilterFactsRecognizers, LangIn) {
  // Return the `LangIn` of `filter`, which must be a single conjunct. `?y` is
  // bound by `VALUES`, like in the test `Lang` above.
  auto recognize = [](std::string_view filter,
                      std::string_view definitions = "") {
    auto conjuncts =
        canonical(filter, absl::StrCat("VALUES ?y { \"a\"@en } ", definitions))
            .conjuncts_;
    EXPECT_EQ(conjuncts.size(), 1u) << filter;
    return recognizeLangIn(conjuncts.at(0));
  };

  // Plain string literals, also with the datatype `xsd:string` (which is the
  // same RDF term as the plain literal).
  EXPECT_THAT(recognize("LANG(?y) IN (\"en\", \"de\")"),
              ::testing::Optional(LangIn{V{"?y"}, {"en", "de"}}));
  EXPECT_THAT(recognize("LANG(?y) = "
                        "\"en\"^^<http://www.w3.org/2001/XMLSchema#string>"),
              ::testing::Optional(LangIn{V{"?y"}, {"en"}}));

  // A `LangIn` from a `LangEquals` that is not exact is not exact.
  EXPECT_THAT(recognize("LANG(?y) = ?l", "VALUES ?l { \"en\" \"de\" }"),
              ::testing::Optional(LangIn{V{"?y"}, {"en", "de"}, false}));

  // A literal with a language tag or a datatype, no literal, no constant at
  // all, or no `LangEquals`.
  for (std::string_view filter :
       {"LANG(?y) = \"en\"@de", "LANG(?y) = \"en\"^^<x>", "LANG(?y) = <en>",
        "LANG(?y) IN ()", "LANGMATCHES(LANG(?y), \"en\")"}) {
    EXPECT_EQ(recognize(filter), std::nullopt) << filter;
  }
}

// Test that a `GeoRelation` with a variable on at least one side is
// recognized, also with the same variable on both sides.
TEST(FilterFactsRecognizers, GeoRelation) {
  using enum SpatialJoinType::Enum;
  // Recognize the `GeoRelation` of the single conjunct of `filter`.
  auto recognize = [](std::string_view filter) {
    auto result = canonical(filter);
    EXPECT_EQ(result.conjuncts_.size(), 1u) << filter;
    return recognizeGeoRelation(result.conjuncts_.at(0));
  };
  auto point = wkt("POINT(7.8 48.0)");

  // A variable on both sides, or on one side.
  EXPECT_THAT(recognize("geof:sfIntersects(?ga, ?gb)"),
              ::testing::Optional(
                  GeoRelation{INTERSECTS, V{"?ga"}, V{"?gb"}, std::nullopt}));
  EXPECT_THAT(recognize(absl::StrCat("geof:sfContains(", point, ", ?gb)")),
              ::testing::Optional(::testing::Field(&GeoRelation::b_,
                                                   TripleComponent{V{"?gb"}})));

  // The same variable on both sides (which the rewrite to a `SpatialJoin`
  // reports as an error).
  EXPECT_THAT(recognize("geof:sfIntersects(?ga, ?ga)"),
              ::testing::Optional(::testing::Field(&GeoRelation::a_,
                                                   TripleComponent{V{"?ga"}})));

  // Two constants, or no `GeoRelation` at all.
  for (std::string filter :
       {absl::StrCat("geof:sfIntersects(", point, ", ", wkt("POINT(7.9 48.1)"),
                     ")"),
        std::string{"geof:metricDistance(?ga, ?gb) <= 500"}}) {
    EXPECT_EQ(recognize(filter), std::nullopt) << filter;
  }
}

}  // namespace
