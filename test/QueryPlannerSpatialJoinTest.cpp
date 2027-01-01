// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <gmock/gmock.h>

#include "./printers/PayloadVariablePrinters.h"
#include "QueryPlannerTestHelpers.h"
#include "engine/SpatialJoinConfig.h"
#include "engine/operation/Distinct.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/operation/SpatialJoin.h"
#include "global/Constants.h"
#include "parser/MagicServiceQuery.h"
#include "parser/PayloadVariables.h"
#include "parser/SpatialQuery.h"
#include "rdfTypes/GeoSparqlHelpers.h"
#include "util/ColumnStrippingTestHelpers.h"
#include "util/IdTableHelpers.h"
#include "util/ParseException.h"
#include "util/TripleComponentTestHelpers.h"

namespace h = queryPlannerTestHelpers;
namespace {
using Var = Variable;
constexpr auto iri = ad_utility::testing::iri;
using queryPlannerTestHelpers::NamedTag;
}  // namespace
using ::testing::HasSubstr;

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinService) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto S2 = SpatialJoinAlgorithm::S2_GEOMETRY;
  auto Basel = SpatialJoinAlgorithm::BASELINE;
  auto BBox = SpatialJoinAlgorithm::BOUNDING_BOX;
  auto SJ = SpatialJoinAlgorithm::LIBSPATIALJOIN;
  PayloadVariables emptyPayload{};

  // Simple base cases
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 1 . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, S2,
                     std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
                     scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:baseline ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 1 . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, Basel,
                     std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
                     scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:boundingBox ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 100 . "
      "{ ?a <p> ?b } }}",
      h::QetWithWarnings(
          {"`<boundingBox>` is deprecated"},
          h::spatialJoin(100, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload,
                         BBox, std::nullopt, std::nullopt,
                         scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b"))));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:within-dist ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 100 . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(100, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::WITHIN_DIST, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ."
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::INTERSECTS, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:de9im ;"
      "spatialSearch:de9imFilter \"2FFF1FFF2\" ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ."
      "{ ?a <p> ?b } }}",
      h::spatialJoin(
          -1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
          SpatialJoinType::DE9IM,
          De9imFilterString{'2', 'F', 'F', 'F', '1', 'F', 'F', 'F', '2'},
          scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:intersects ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b  . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::INTERSECTS, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:covers ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::COVERS, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:contains ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::CONTAINS, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:touches ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::TOUCHES, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:crosses ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::CROSSES, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:overlaps ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::OVERLAPS, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:within ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::WITHIN, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:equals ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b  . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::EQUALS, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:within ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, SJ,
                     SpatialJoinType::WITHIN, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 100 ;"
      "spatialSearch:numNearestNeighbors 2 ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ."
      "{ ?a <p> ?b } }}",
      h::spatialJoin(100, 2, V{"?y"}, V{"?b"}, V{"?dist"}, emptyPayload, S2,
                     std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
                     scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, 5, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, S2,
                     std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
                     scan("?a", "<p>", "?b")));

  // Floating point as maximum distance
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 0.5 . "
      "{ ?a <p> ?b } }}",
      h::spatialJoin(0.5, -1, V{"?y"}, V{"?b"}, std::nullopt, emptyPayload, S2,
                     std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
                     scan("?a", "<p>", "?b")));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinServicePayloadVars) {
  // Test the <payload> option which allows selecting columns from the graph
  // pattern inside the service.

  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto S2 = SpatialJoinAlgorithm::S2_GEOMETRY;
  using PV = PayloadVariables;

  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "_:config spatialSearch:payload ?a ."
      "{ ?a <p> ?b } }}",
      h::spatialJoin(-1, 5, V{"?y"}, V{"?b"}, V{"?dist"},
                     PV{std::vector<V>{V{"?a"}}}, S2, std::nullopt,
                     std::nullopt, scan("?x", "<p>", "?y"),
                     scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "_:config spatialSearch:payload ?a , ?a2 ."
      "{ ?a <p> ?a2 . ?a2 <p> ?b } }}",
      h::spatialJoin(
          -1, 5, V{"?y"}, V{"?b"}, V{"?dist"},
          PV{std::vector<V>{V{"?a"}, V{"?a2"}}}, S2, std::nullopt, std::nullopt,
          scan("?x", "<p>", "?y"),
          h::Join(scan("?a", "<p>", "?a2"), scan("?a2", "<p>", "?b"))));

  // Right variable and duplicates are possible (silently deduplicated during
  // query result computation)
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "_:config spatialSearch:payload ?a, ?a, ?b, ?a2 ."
      "{ ?a <p> ?a2 . ?a2 <p> ?b } }}",
      h::spatialJoin(
          -1, 5, V{"?y"}, V{"?b"}, V{"?dist"},
          PV{std::vector<V>{V{"?a"}, V{"?a"}, V{"?b"}, V{"?a2"}}}, S2,
          std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
          h::Join(scan("?a", "<p>", "?a2"), scan("?a2", "<p>", "?b"))));

  // Selecting all payload variables using "all"
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "_:config spatialSearch:payload <all> ."
      "{ ?a <p> ?a2 . ?a2 <p> ?b } }}",
      h::spatialJoin(
          -1, 5, V{"?y"}, V{"?b"}, V{"?dist"}, PayloadVariables::all(), S2,
          std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
          h::Join(scan("?a", "<p>", "?a2"), scan("?a2", "<p>", "?b"))));
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "_:config spatialSearch:payload spatialSearch:all ."
      "{ ?a <p> ?a2 . ?a2 <p> ?b } }}",
      h::spatialJoin(
          -1, 5, V{"?y"}, V{"?b"}, V{"?dist"}, PayloadVariables::all(), S2,
          std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
          h::Join(scan("?a", "<p>", "?a2"), scan("?a2", "<p>", "?b"))));

  // All and explicitly named ones just select all
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "spatialSearch:bindDistance ?dist ;"
      "spatialSearch:numNearestNeighbors 5 . "
      "_:config spatialSearch:left ?y ."
      "_:config spatialSearch:payload <all> ."
      "_:config spatialSearch:payload ?a ."
      "{ ?a <p> ?a2 . ?a2 <p> ?b } }}",
      h::spatialJoin(
          -1, 5, V{"?y"}, V{"?b"}, V{"?dist"}, PayloadVariables::all(), S2,
          std::nullopt, std::nullopt, scan("?x", "<p>", "?y"),
          h::Join(scan("?a", "<p>", "?a2"), scan("?a2", "<p>", "?b"))));
}

// Test that the right variable of a spatial search may be declared outside the
// `SERVICE`, unless the search is a nearest neighbors search.
TEST(QueryPlanner, SpatialJoinServiceRightVarOutside) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto S2 = SpatialJoinAlgorithm::S2_GEOMETRY;

  // If only maxDistance is used but not numNearestNeighbors, the right variable
  // must not come from inside the SERVICE
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 1 . "
      " } }",
      h::spatialJoin(1, -1, V{"?y"}, V{"?b"}, std::nullopt,
                     // Payload variables have the default all instead of empty
                     // in this case
                     PayloadVariables::all(), S2, std::nullopt, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  // If the user explicitly states that they want all payload variables (which
  // is enforced and the default anyway), this should also work
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 1 ; "
      "spatialSearch:payload spatialSearch:all ."
      " } }",
      h::spatialJoin(1, -1, V{"?y"}, V{"?b"}, std::nullopt,
                     PayloadVariables::all(), S2, std::nullopt, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  // A `libspatialjoin` search without `maxDistance` may also have its right
  // variable outside the `SERVICE` (this used to fail, see #3981).
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:libspatialjoin ;"
      "spatialSearch:joinType spatialSearch:contains ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b . "
      " } }",
      h::spatialJoin(
          -1, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
          SpatialJoinAlgorithm::LIBSPATIALJOIN, SpatialJoinType::CONTAINS,
          std::nullopt, scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  // Nearest neighbors search requires the right child to be defined inside the
  // service
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?a <p> ?b ."
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:maxDistance 1 ; "
                "spatialSearch:numNearestNeighbors 5 ."
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "must have its right "
          "variable declared inside the service using a graph pattern"));

  // The user may not select specific payload variables if the right join table
  // is declared outside because this would mess up the query semantics and may
  // not have deterministic results on different inputs because of query planner
  // decisions
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?a <p> ?b ."
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:maxDistance 1 ; "
                "spatialSearch:payload ?a ."
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "right variable for the spatial search is declared outside the "
          "SERVICE, but the <payload> parameter was set"));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinMultipleServiceSharedLeft) {
  // Test two spatial join SERVICEs that share a common ?left variable

  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto S2 = SpatialJoinAlgorithm::S2_GEOMETRY;
  using PV = PayloadVariables;

  h::expect(
      "SELECT * WHERE {"
      "?x <p> ?y ."
      "?y <max-distance-in-meters:100> ?b ."
      "?ab <p1> ?b ."
      "?y <max-distance-in-meters:500> ?c ."
      "?ac <p2> ?c ."
      "}",
      // Use two matchers using AnyOf here because the query planner may add the
      // children one way or the other depending on cost estimates. Both
      // versions are semantically correct.
      ::testing::AnyOf(
          h::spatialJoin(100, -1, V{"?y"}, V{"?b"}, std::nullopt, PV::all(), S2,
                         std::nullopt, std::nullopt,
                         h::spatialJoin(500, -1, V{"?y"}, V{"?c"}, std::nullopt,
                                        PV::all(), S2, std::nullopt,
                                        std::nullopt, scan("?x", "<p>", "?y"),
                                        scan("?ac", "<p2>", "?c")),
                         scan("?ab", "<p1>", "?b")),
          h::spatialJoin(500, -1, V{"?y"}, V{"?c"}, std::nullopt, PV::all(), S2,
                         std::nullopt, std::nullopt,
                         h::spatialJoin(100, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                        PV::all(), S2, std::nullopt,
                                        std::nullopt, scan("?x", "<p>", "?y"),
                                        scan("?ab", "<p1>", "?b")),
                         scan("?ac", "<p2>", "?c"))));
  h::expect(
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y ."
      "SERVICE spatialSearch: {"
      "  _:config1 spatialSearch:algorithm spatialSearch:s2 ;"
      "    spatialSearch:left ?y ;"
      "    spatialSearch:right ?b ;"
      "    spatialSearch:numNearestNeighbors 5 ; "
      "    spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "    spatialSearch:bindDistance ?db ."
      "  { ?ab <p1> ?b } "
      "}"
      "SERVICE spatialSearch: {"
      "  _:config2 spatialSearch:algorithm spatialSearch:s2 ;"
      "    spatialSearch:left ?y ;"
      "    spatialSearch:right ?c ;"
      "    spatialSearch:numNearestNeighbors 5 ; "
      "    spatialSearch:maxDistance 500 ; "
      "    spatialSearch:payload ?ac ; "
      "    spatialSearch:distanceUnit <http://qudt.org/vocab/unit/KiloM> ;"
      "    spatialSearch:bindDistance ?dc ."
      "  { ?ac <p2> ?c }"
      " }"
      "}",
      // Use two matchers using AnyOf here because the query planner may add the
      // children one way or the other depending on cost estimates. Both
      // versions are semantically correct.
      ::testing::AnyOf(
          h::spatialJoin(500, 5, V{"?y"}, V{"?c"}, V{"?dc"},
                         PV{std::vector<V>{V{"?ac"}}}, S2, std::nullopt,
                         std::nullopt,
                         h::spatialJoin(-1, 5, V{"?y"}, V{"?b"}, V{"?db"}, PV{},
                                        S2, std::nullopt, std::nullopt,
                                        scan("?x", "<p>", "?y"),
                                        scan("?ab", "<p1>", "?b")),
                         scan("?ac", "<p2>", "?c")),
          h::spatialJoin(
              -1, 5, V{"?y"}, V{"?b"}, V{"?db"}, PV{}, S2, std::nullopt,
              std::nullopt,
              h::spatialJoin(500, 5, V{"?y"}, V{"?c"}, V{"?dc"},
                             PV{std::vector<V>{V{"?ac"}}}, S2, std::nullopt,
                             std::nullopt, scan("?x", "<p>", "?y"),
                             scan("?ac", "<p2>", "?c")),
              scan("?ab", "<p1>", "?b"))));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinMissingConfig) {
  // Tests with incomplete config
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:maxDistance 5 . "
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Missing parameter `<left>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:numNearestNeighbors 5 . "
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Missing parameter `<left>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 . "
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Missing parameter `<right>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:numNearestNeighbors 5 . "
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Missing parameter `<right>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                " spatialSearch:right ?b ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Neither `<numNearestNeighbors>` nor "
                               "`<maxDistance>` were provided"));
  // The `<algorithm>` parameter is mandatory and must be set explicitly.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:left ?y ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:maxDistance 5 . "
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Missing parameter `<algorithm>`"));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinInvalidOperationsInService) {
  // Test that unallowed operations inside the SERVICE statement throw
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:maxDistance 1 . "
                "{ ?a <p> ?b }"
                "SERVICE <http://example.com/> { ?a <something> <else> }"
                " }}",
                ::testing::_),
      ::testing::ContainsRegex("Unsupported element in a magic service query "
                               "of type `spatial join`"));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinServiceMultipleGraphPatterns) {
  // Test that the SERVICE statement may only contain at most one graph pattern
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:right ?b ;"
                "spatialSearch:maxDistance 1 . "
                "{ ?a <p> ?b }"
                "{ ?a <p2> ?c } }}",
                ::testing::_),
      ::testing::ContainsRegex("A magic SERVICE query must not contain more "
                               "than one nested group graph pattern"));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinIncorrectConfigValues) {
  // Tests with mistakes in the config
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance \"5\" . "
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("`<maxDistance>` expects an integer"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:numNearestNeighbors \"1\" ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "`<numNearestNeighbors>` expects a positive integer"));
  // Zero and negative limits are rejected (zero used to crash the `s2`
  // algorithm, which pops an empty result queue for `max_results == 0`).
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:numNearestNeighbors 0 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "`<numNearestNeighbors>` expects a positive integer"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:numNearestNeighbors -1 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "`<numNearestNeighbors>` expects a positive integer"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:algorithm \"1\" ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("parameter `<algorithm>` needs an IRI"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:algorithm <http://example.com/some-nonsense> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("`<algorithm>` does not refer to a supported "
                               "spatial search algorithm"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "<http://example.com/some-nonsense> 123 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("Unsupported argument"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:bindDistance 123 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("`<bindDistance>` has to be a variable"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:payload 123 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "`<payload>` parameter must be either a variable "
          "to be selected or `<all>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:payload <http://some.iri.that.is.not.all> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex(
          "`<payload>` parameter must be either a variable "
          "to be selected or `<all>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:bindDistance ?dist_a ;"
                "spatialSearch:bindDistance ?dist_b ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("`<bindDistance>` has already been set"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right 123 ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("`<right>` has to be a variable"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left \"abc\" ;"
                "spatialSearch:maxDistance 5 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("`<left>` has to be a variable"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType 5 ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("parameter `<joinType>` needs an IRI"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType <http://example.com/some-nonsense> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::ContainsRegex("parameter `<joinType>` does not refer to"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType <intersects> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr(
          "The algorithm `<libspatialjoin>` supports the "
          "`<maxDistance>` option only if `<joinType>` is set to "
          "`<within-dist>`"));
  // `<within-dist>` join type requires the `<maxDistance>` parameter.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType <within-dist> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr("`<within-dist>` requires the `<maxDistance>` "
                           "parameter"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:numNearestNeighbors 5 ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType <within-dist> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr(
          "The algorithm `<libspatialjoin>` does not support the option "
          "`<numNearestNeighbors>`"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:numNearestNeighbors 5 ;"
                "spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:joinType <within-dist> ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr(
          "The selected algorithm does not support the `<joinType>` option"));

  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:maxDistance 5 ;"
                "spatialSearch:algorithm spatialSearch:s2 ;"
                "spatialSearch:experimentalRightCacheName \"dummy\" . "
                "}}",
                ::testing::_),
      ::testing::HasSubstr(
          "`<experimentalRightCacheName>` is only supported by the "
          "`<experimentalPointPolyline>` algorithm"));

  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect(
          "PREFIX spatialSearch: "
          "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
          "SELECT * WHERE {"
          "?x <p> ?y ."
          "SERVICE spatialSearch: {"
          "_:config spatialSearch:right ?b ;"
          "spatialSearch:left ?y ;"
          "spatialSearch:maxDistance 5 ;"
          "spatialSearch:algorithm spatialSearch:experimentalPointPolyline ;"
          "spatialSearch:experimentalRightCacheName <http://example.com> . "
          "}}",
          ::testing::_),
      ::testing::HasSubstr(
          "must be the name of a pinned cache entry as a string literal"));

  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect(
          "PREFIX spatialSearch: "
          "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
          "SELECT * WHERE {"
          "?x <p> ?y ."
          "SERVICE spatialSearch: {"
          "_:config spatialSearch:right ?b ;"
          "spatialSearch:left ?y ;"
          "spatialSearch:maxDistance 5 ;"
          "spatialSearch:algorithm spatialSearch:experimentalPointPolyline ."
          "}}",
          ::testing::_),
      ::testing::HasSubstr(
          "parameter `<experimentalRightCacheName>` is mandatory"));

  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect(
          "PREFIX spatialSearch: "
          "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
          "SELECT * WHERE {"
          "?x <p> ?y ."
          "SERVICE spatialSearch: {"
          "_:config spatialSearch:right ?b ;"
          "spatialSearch:left ?y ;"
          "spatialSearch:maxDistance 5 ;"
          "spatialSearch:algorithm spatialSearch:experimentalPointPolyline ;"
          "spatialSearch:experimentalRightCacheName \"dummy\" . "
          " { ?a <p> ?b . }"
          "}}",
          ::testing::_),
      ::testing::HasSubstr(
          "a group graph pattern for the right side may not be specified"));

  // `<de9im>` join type requires the `<de9imFilter>` parameter.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType spatialSearch:de9im ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr("`<de9im>` requires the `<de9imFilter>` "
                           "parameter"));

  // `<de9imFilter>` without `<joinType>` set to `<de9im>` is an error.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:de9imFilter \"2FFF1FFF2\" ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr(
          "`<de9imFilter>` may only be set if `<joinType>` is set to "
          "`<de9im>`"));

  // The `<de9imFilter>` literal must be a syntactically valid pattern.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX spatialSearch: "
                "<https://qlever.cs.uni-freiburg.de/spatialSearch/>"
                "SELECT * WHERE {"
                "?x <p> ?y ."
                "SERVICE spatialSearch: {"
                "_:config spatialSearch:right ?b ;"
                "spatialSearch:left ?y ;"
                "spatialSearch:algorithm spatialSearch:libspatialjoin ;"
                "spatialSearch:joinType spatialSearch:de9im ;"
                "spatialSearch:de9imFilter \"notAValidPattern\" ."
                " { ?a <p> ?b . }"
                "}}",
                ::testing::_),
      ::testing::HasSubstr("parameter `<de9imFilter>` expects a string "
                           "literal with exactly 9 characters"));
}

// Test that the parameter `<distanceUnit>` of the spatial search `SERVICE` sets
// the unit of the `SpatialJoin`, the default unit per algorithm, and the errors
// for a unit without a distance variable and for a unit that is not a length.
TEST(QueryPlanner, SpatialJoinServiceDistanceUnit) {
  auto query = [](std::string_view algorithm, std::string_view config) {
    return absl::StrCat(
        "PREFIX spatialSearch: "
        "<https://qlever.cs.uni-freiburg.de/spatialSearch/> "
        "SELECT * WHERE { ?x <p> ?y . SERVICE spatialSearch: { "
        "_:config spatialSearch:left ?y ; spatialSearch:right ?b ; "
        "spatialSearch:maxDistance 500 ; spatialSearch:algorithm ",
        algorithm, " ; ", config, " . { ?a <p> ?b } } }");
  };
  auto s2 = "spatialSearch:s2";
  auto libspatialjoin =
      "spatialSearch:libspatialjoin ; spatialSearch:joinType "
      "spatialSearch:within-dist";
  auto bind = "spatialSearch:bindDistance ?dist";
  auto unit = [](std::string_view unitIri) {
    return absl::StrCat("spatialSearch:distanceUnit <", unitIri, ">");
  };
  auto hasUnit = [](std::optional<UnitOfMeasurement> expected) {
    return h::RootOperation<SpatialJoin>(
        AD_PROPERTY(SpatialJoin, onlyForTestingGetConfig,
                    AD_FIELD(SpatialJoinConfiguration, distanceUnit_,
                             ::testing::Eq(expected))));
  };
  using enum UnitOfMeasurement;

  // The unit is taken from the `<distanceUnit>` parameter.
  h::expect(query(s2, absl::StrCat(bind, " ; ", unit(UNIT_MILE_IRI))),
            hasUnit(MILES));
  h::expect(query(libspatialjoin,
                  absl::StrCat(bind, " ; ", unit(UNIT_KILOMETER_IRI))),
            hasUnit(KILOMETERS));

  // `libspatialjoin` defaults to meters, all other algorithms to kilometers.
  h::expect(query(libspatialjoin, bind), hasUnit(METERS));
  h::expect(query(s2, bind), hasUnit(KILOMETERS));

  // Without a distance variable, there is no unit.
  h::expect(query(s2, "spatialSearch:numNearestNeighbors 5"),
            hasUnit(std::nullopt));

  // A unit requires a distance variable.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect(query(s2, unit(UNIT_METER_IRI)), ::testing::_),
      ::testing::HasSubstr("`<distanceUnit>` requires the parameter "
                           "`<bindDistance>`"));

  // The unit must be the IRI of a unit of length.
  for (std::string_view invalidUnit :
       {"spatialSearch:distanceUnit <http://qudt.org/vocab/unit/M2>",
        "spatialSearch:distanceUnit <http://example.com/unit>",
        "spatialSearch:distanceUnit \"M\""}) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        h::expect(query(s2, absl::StrCat(bind, " ; ", invalidUnit)),
                  ::testing::_),
        ::testing::HasSubstr("`<distanceUnit>` expects the IRI of a unit of "
                             "length"));
  }
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinS2PointPolylineAndCachedIndex) {
  using V = Variable;
  using PV = PayloadVariables;
  auto scan = h::IndexScanFromStrings;
  using enum SpatialJoinAlgorithm::Enum;

  std::string kb =
      "<s> <p> \"LINESTRING(1.5 2.5, 1.55 2.5)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral> . "
      "<s> <p> \"LINESTRING(15.5 2.5, 16.0 3.0)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral> . "
      "<s2> <p> \"LINESTRING(11.5 21.5, 11.5 22.0)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral> . "
      "<s3> <p2> <o2>.";
  size_t numLineStrings = 3;
  std::string pinned = "SELECT * { ?s <p> ?o }";

  std::string testQuery =
      "PREFIX qlss: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE {"
      "?x <p> ?y ."
      "SERVICE qlss: {"
      "_:config qlss:right ?o ;"
      "qlss:left ?y ;"
      "qlss:maxDistance 500 ;"
      "qlss:algorithm qlss:experimentalPointPolyline ;"
      "qlss:experimentalRightCacheName \"dummy\" ."
      "} }";

  // Requested query for right child not pinned
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect(testQuery, ::testing::_),
      ::testing::HasSubstr(
          "\"dummy\" is not contained in the named result cache"));

  // Requested query for right child pinned but without the cached geometry
  // index
  {
    auto qec = ad_utility::testing::getQec(kb);
    qec->pinResultWithName() = {"dummy", std::nullopt};
    auto plan = h::parseAndPlan(pinned, qec);
    [[maybe_unused]] auto pinResult = plan->getResult();

    AD_EXPECT_THROW_WITH_MESSAGE(
        h::expect(testQuery, ::testing::_, qec),
        ::testing::HasSubstr("no cached geometry index was found"));
  }

  // Requested query for right child correctly pinned
  {
    auto qec = ad_utility::testing::getQec(kb);
    qec->pinResultWithName() = {"dummy", V{"?o"}};
    auto plan = h::parseAndPlan(pinned, qec);
    [[maybe_unused]] auto pinResult = plan->getResult();

    h::expect(
        "PREFIX qlss: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
        "SELECT * WHERE {"
        "?x <p> ?y ."
        "SERVICE qlss: {"
        "_:config qlss:right ?o ;"
        "qlss:left ?y ;"
        "qlss:maxDistance 500 ;"
        "qlss:algorithm qlss:experimentalPointPolyline ;"
        "qlss:experimentalRightCacheName \"dummy\" ."
        "} }",
        h::spatialJoin(500, -1, V{"?y"}, V{"?o"}, std::nullopt, PV::all(),
                       S2_POINT_POLYLINE, std::nullopt, std::nullopt,
                       scan("?x", "<p>", "?y"),
                       h::ExplicitIdTableOperation(numLineStrings)),
        qec);

    // Payload variables from the cached right side are allowed
    h::expect(
        "PREFIX qlss: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
        "SELECT * WHERE {"
        "?x <p> ?y ."
        "SERVICE qlss: {"
        "_:config qlss:right ?o ;"
        "qlss:left ?y ;"
        "qlss:maxDistance 500 ;"
        "qlss:algorithm qlss:experimentalPointPolyline ;"
        "qlss:experimentalRightCacheName \"dummy\" ;"
        "qlss:payload ?s ."
        "} }",
        h::spatialJoin(500, -1, V{"?y"}, V{"?o"}, std::nullopt, PV::all(),
                       S2_POINT_POLYLINE, std::nullopt, std::nullopt,
                       scan("?x", "<p>", "?y"),
                       h::ExplicitIdTableOperation(numLineStrings)),
        qec);
  }

  // Query is pinned correctly with geometry index, but the user does not
  // request the correct column to be used
  {
    auto qec = ad_utility::testing::getQec(kb);
    qec->pinResultWithName() = {"dummy", V{"?o"}};
    auto plan = h::parseAndPlan(pinned, qec);
    [[maybe_unused]] auto pinResult = plan->getResult();

    AD_EXPECT_THROW_WITH_MESSAGE(
        h::expect(
            "PREFIX qlss: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
            "SELECT * WHERE {"
            "?x <p> ?y ."
            "SERVICE qlss: {"
            "_:config qlss:right ?wrongVariableHere ;"
            "qlss:left ?y ;"
            "qlss:maxDistance 500 ;"
            "qlss:algorithm qlss:experimentalPointPolyline ;"
            "qlss:experimentalRightCacheName \"dummy\" ."
            "} }",
            ::testing::_, qec),
        ::testing::HasSubstr(
            "built on the column \"?o\" but this query requests "
            "\"?wrongVariableHere\" as the right join variable"));
  }
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinFromGeofDistanceFilter) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto algo = SpatialJoinAlgorithm::LIBSPATIALJOIN;
  auto type = SpatialJoinType::WITHIN_DIST;

  // Basic test with 2-argument geof:distance
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b) <= 0.5)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));

  // Comparison with `<` (the maximum distance of the `SpatialJoin` is the
  // largest `double` below 500)
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b) < 0.5)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));

  // A distance conjunct of a FILTER with `&&` (the other conjunct is applied
  // as a FILTER on top)
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(?x != ?a && geof:distance(?y, ?b) <= 0.5)"
      " }",
      h::Filter("?x != ?a",
                h::spatialJoinFilterSubstitute(
                    500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                    PayloadVariables::all(), algo, type, std::nullopt,
                    scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b"))));

  // Metric distance function
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:metricDistance(?y, ?b) <= 500)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));

  // Distance function with unit
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b, <http://qudt.org/vocab/unit/M>) <= 500)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b, <http://qudt.org/vocab/unit/MI>) <= 1)"
      " }",
      h::spatialJoinFilterSubstitute(
          1609.344, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
          algo, type, std::nullopt, scan("?x", "<p>", "?y"),
          scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b, <http://qudt.org/vocab/unit/KiloM>) <= 0.5)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));

  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b, "
      "\"http://qudt.org/vocab/unit/M\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>) <= 500)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b, "
      "\"http://qudt.org/vocab/unit/MI\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>) <= 1)"
      " }",
      h::spatialJoinFilterSubstitute(
          1609.344, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
          algo, type, std::nullopt, scan("?x", "<p>", "?y"),
          scan("?a", "<p>", "?b")));
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b, "
      "\"http://qudt.org/vocab/unit/KiloM\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>) <= 0.5)"
      " }",
      h::spatialJoinFilterSubstitute(500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                                     PayloadVariables::all(), algo, type,
                                     std::nullopt, scan("?x", "<p>", "?y"),
                                     scan("?a", "<p>", "?b")));

  // Two distance filters
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b) <= 0.5)"
      "?m <p> ?n ."
      "FILTER(geof:distance(?y, ?n) <= 1)"
      " }",
      ::testing::AnyOf(
          h::spatialJoinFilterSubstitute(
              1000, -1, V{"?y"}, V{"?n"}, std::nullopt, PayloadVariables::all(),
              algo, type, std::nullopt,
              h::spatialJoinFilterSubstitute(
                  500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                  PayloadVariables::all(), algo, type, std::nullopt,
                  scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")),
              scan("?m", "<p>", "?n")),
          h::spatialJoinFilterSubstitute(
              500, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
              algo, type, std::nullopt,
              h::spatialJoinFilterSubstitute(
                  1000, -1, V{"?y"}, V{"?n"}, std::nullopt,
                  PayloadVariables::all(), algo, type, std::nullopt,
                  scan("?x", "<p>", "?y"), scan("?m", "<p>", "?n")),
              scan("?a", "<p>", "?b"))));

  // Regression test: two distance filters and unrelated bind operation
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "BIND(1 AS ?unrelated)"
      "FILTER(geof:distance(?y, ?b) <= 0.5)"
      "?m <p> ?n ."
      "FILTER(geof:distance(?y, ?n) <= 1)"
      " }",
      ::testing::AnyOf(
          h::Bind(h::spatialJoinFilterSubstitute(
                      1000, -1, V{"?y"}, V{"?n"}, std::nullopt,
                      PayloadVariables::all(), algo, type, std::nullopt,
                      h::spatialJoinFilterSubstitute(
                          500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                          PayloadVariables::all(), algo, type, std::nullopt,
                          scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")),
                      scan("?m", "<p>", "?n")),
                  "1", Variable{"?unrelated"}),
          h::spatialJoinFilterSubstitute(
              1000, -1, V{"?y"}, V{"?n"}, std::nullopt, PayloadVariables::all(),
              algo, type, std::nullopt,
              h::Bind(h::spatialJoinFilterSubstitute(
                          500, -1, V{"?y"}, V{"?b"}, std::nullopt,
                          PayloadVariables::all(), algo, type, std::nullopt,
                          scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")),
                      "1", Variable{"?unrelated"}),
              scan("?m", "<p>", "?n")),
          h::spatialJoinFilterSubstitute(
              500, -1, V{"?y"}, V{"?b"},
              std::nullopt, PayloadVariables::all(), algo, type, std::nullopt,
              h::Bind(h::spatialJoinFilterSubstitute(
                          1000, -1, V{"?y"}, V{"?n"}, std::nullopt,
                          PayloadVariables::all(), algo, type, std::nullopt,
                          scan("?x", "<p>", "?y"), scan("?m", "<p>", "?n")),
                      "1", Variable{"?unrelated"}),
              scan("?a", "<p>", "?b")),
          h::Bind(h::spatialJoinFilterSubstitute(
                      500, -1, V{"?y"}, V{"?b"},
                      std::nullopt, PayloadVariables::all(), algo, type,
                      std::nullopt,
                      h::spatialJoinFilterSubstitute(
                          1000, -1, V{"?y"}, V{"?n"}, std::nullopt,
                          PayloadVariables::all(), algo, type, std::nullopt,
                          scan("?x", "<p>", "?y"), scan("?m", "<p>", "?n")),
                      scan("?a", "<p>", "?b")),
                  "1", Variable{"?unrelated"})));
}

// Test that a `BIND` of the distance between the join variables of a
// `SpatialJoin` that computes exact distances is replaced by the distance
// variable of the `SpatialJoin`, with the unit of the `BIND` expression, and
// that any other `BIND` is kept.
TEST(QueryPlanner, SpatialJoinDistanceVariableFromBind) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto query = [](std::string_view filter, std::string_view bind) {
    return absl::StrCat(
        "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
        "SELECT * WHERE { ?a <p> ?b . ?x <p> ?y . FILTER(",
        filter, ") BIND(", bind, " AS ?d) }");
  };
  // Match the `SpatialJoin` from the `FILTER` with the given distance variable
  // and unit of the distance column.
  auto sj = [&](std::optional<V> distanceVariable,
                std::optional<UnitOfMeasurement> unit = std::nullopt) {
    return ::testing::AllOf(
        h::spatialJoinFilterSubstitute(
            500, -1, V{"?y"}, V{"?b"}, std::move(distanceVariable),
            PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN,
            SpatialJoinType::WITHIN_DIST, std::nullopt, scan("?x", "<p>", "?y"),
            scan("?a", "<p>", "?b")),
        h::RootOperation<SpatialJoin>(
            AD_PROPERTY(SpatialJoin, onlyForTestingGetConfig,
                        AD_FIELD(SpatialJoinConfiguration, distanceUnit_,
                                 ::testing::Eq(unit)))));
  };
  std::string_view filter = "geof:distance(?y, ?b) <= 0.5";

  // The `BIND` is replaced by the distance variable of the `SpatialJoin`, with
  // the unit of the `BIND` expression, and the arguments in any order.
  h::expect(query(filter, "geof:distance(?y, ?b)"),
            sj(V{"?d"}, UnitOfMeasurement::KILOMETERS));
  h::expect(query(filter, "geof:distance(?b, ?y)"),
            sj(V{"?d"}, UnitOfMeasurement::KILOMETERS));
  h::expect(query(filter, "geof:metricDistance(?y, ?b)"),
            sj(V{"?d"}, UnitOfMeasurement::METERS));
  h::expect(query("geof:metricDistance(?y, ?b) <= 500",
                  "geof:distance(?y, ?b, <http://qudt.org/vocab/unit/MI>)"),
            sj(V{"?d"}, UnitOfMeasurement::MILES));

  // The `BIND` is not replaced if its expression is not the distance between
  // the join variables in a known unit of length.
  auto notReplaced = [&](std::string_view bind) {
    h::expect(query(filter, bind), h::Bind(sj(std::nullopt), bind, V{"?d"}));
  };
  notReplaced("geof:distance(?y, ?a)");
  notReplaced("geof:distance(?y, ?y)");
  notReplaced("geof:distance(?y, ?b, ?a)");
  notReplaced("geof:distance(?y, ?b, <http://qudt.org/vocab/unit/M2>)");
  notReplaced("geof:distance(?y, \"POINT(1 2)\")");
  notReplaced("STR(?y)");
  notReplaced("geof:distance(?y, ?b) + 0");
  notReplaced("geof:distance(\"POINT(1 2)\", ?b)");
  notReplaced("geof:distance(?b, ?a)");

  // The `BIND` is not replaced if the `SpatialJoin` does not compute the
  // distances.
  h::expect(
      query("geof:sfIntersects(?y, ?b)", "geof:distance(?y, ?b)"),
      h::Bind(
          h::spatialJoinFilterSubstitute(
              -1, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
              SpatialJoinAlgorithm::LIBSPATIALJOIN, SpatialJoinType::INTERSECTS,
              std::nullopt, scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")),
          "geof:distance(?y, ?b)", V{"?d"}));

  // Only the first `BIND` is replaced, because the `SpatialJoin` then already
  // has a distance variable.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE { ?a <p> ?b . ?x <p> ?y . "
      "FILTER(geof:distance(?y, ?b) <= 0.5) "
      "BIND(geof:distance(?y, ?b) AS ?d) "
      "BIND(geof:distance(?y, ?b) AS ?e) }",
      h::Bind(sj(V{"?d"}, UnitOfMeasurement::KILOMETERS),
              "geof:distance(?y, ?b)", V{"?e"}));

  // The `BIND` is not replaced for algorithms other than `libspatialjoin`.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>"
      "SELECT * WHERE { ?x <p> ?y . "
      "SERVICE spatialSearch: {"
      "_:config spatialSearch:algorithm spatialSearch:s2 ;"
      "spatialSearch:left ?y ;"
      "spatialSearch:right ?b ;"
      "spatialSearch:maxDistance 100 ."
      "{ ?a <p> ?b } } BIND(geof:distance(?y, ?b) AS ?d) }",
      h::Bind(h::spatialJoin(
                  100, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables{},
                  SpatialJoinAlgorithm::S2_GEOMETRY, std::nullopt, std::nullopt,
                  scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")),
              "geof:distance(?y, ?b)", V{"?d"}));
}

// Test that the distances bound by the `SpatialJoin` are equal to the distances
// computed by the `BIND` expression, for all supported units.
TEST(QueryPlanner, SpatialJoinDistanceVariableFromBindResult) {
  std::string kg;
  auto addPoint = [&kg](std::string_view subject, std::string_view predicate,
                        std::string_view point) {
    absl::StrAppend(&kg, subject, " ", predicate, " \"POINT(", point, ")\"^^<",
                    GEO_WKT_LITERAL, "> .\n");
  };
  addPoint("<a1>", "<p>", "7.83505 48.01267");
  addPoint("<a2>", "<p>", "7.85298 47.99557");
  addPoint("<a3>", "<p>", "7.80000 48.10000");
  addPoint("<b1>", "<q>", "7.84000 48.00000");
  addPoint("<b2>", "<q>", "7.90000 47.98000");
  addPoint("<b3>", "<q>", "8.40000 48.00000");
  auto qec = ad_utility::testing::getQec(kg);

  // Compute the result of the query with the given `BIND` expression, which is
  // expected to be replaced by the distance variable of the `SpatialJoin` iff
  // `expectReplaced` is true.
  auto compute = [&](std::string_view bind, bool expectReplaced) {
    qec->clearCacheUnpinnedOnly();
    auto qet = h::parseAndPlan(
        absl::StrCat(
            "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
            "SELECT ?a ?b ?d WHERE { ?a <p> ?x . ?b <q> ?y . "
            "FILTER(geof:distance(?x, ?y) <= 10) BIND(",
            bind, " AS ?d) } ORDER BY ?a ?b"),
        qec);
    EXPECT_EQ(absl::StrContains(qet->getCacheKey(), "withDistanceVariable"),
              expectReplaced);
    return qet->getResult()->idTableView().clone();
  };

  for (std::string_view bind :
       {"geof:distance(?x, ?y)", "geof:distance(?y, ?x)",
        "geof:metricDistance(?x, ?y)",
        "geof:distance(?x, ?y, <http://qudt.org/vocab/unit/MI>)"}) {
    auto trace = generateLocationTrace(AD_CURRENT_SOURCE_LOC(), bind);
    // Adding `0` prevents the replacement, but doesn't change the values.
    auto expected = compute(absl::StrCat(bind, " + 0"), false);
    auto actual = compute(bind, true);
    // `<a3>` and `<b3>` are too far away from the others.
    ASSERT_EQ(expected.numRows(), 4);
    ASSERT_EQ(actual.numRows(), expected.numRows());
    for (size_t row = 0; row < expected.numRows(); ++row) {
      EXPECT_EQ(actual(row, 0), expected(row, 0));
      EXPECT_EQ(actual(row, 1), expected(row, 1));
      auto expectedDist = expected(row, 2).getDouble();
      EXPECT_NEAR(actual(row, 2).getDouble(), expectedDist,
                  1e-6 * expectedDist);
    }
  }
}

// Test that the children of a `SpatialJoin` share no variable other than via
// the spatial condition, because the `SpatialJoin` would not check that the
// values of such a variable are equal.
TEST(QueryPlanner, SpatialJoinChildrenShareNoVariable) {
  // A region `<f1>` that contains 50 points `<r...> <p> ...` and 50 points
  // `<t...> <q> ...`, of which only `<t0>` is close to the `<r...>`. A second
  // region `<f2>` contains `<t0>` and the `<r...>` as well. Further points
  // `<u...> <q> ...` in no region make it cheap to join `?f <contains> ?t` and
  // `?t <q> ?tg` before the `SpatialJoin`.
  std::string kg = "<f1> <name> \"x\" . <f2> <name> \"y\" . ";
  auto addPoint = [&kg](std::string_view region, std::string_view subject,
                        std::string_view predicate, std::string_view point) {
    if (!region.empty()) {
      absl::StrAppend(&kg, region, " <contains> ", subject, " .\n");
    }
    absl::StrAppend(&kg, subject, " ", predicate, " \"POINT(", point, ")\"^^<",
                    GEO_WKT_LITERAL, "> .\n");
  };
  for (size_t i = 0; i < 50; ++i) {
    addPoint("<f1>", absl::StrCat("<r", i, ">"), "<p>", "7.835 48.012");
    absl::StrAppend(&kg, "<f2> <contains> <r", i, "> .\n");
    addPoint("<f1>", absl::StrCat("<t", i, ">"), "<q>",
             i == 0 ? "7.84 48.0" : "9.0 50.0");
  }
  absl::StrAppend(&kg, "<f2> <contains> <t0> .\n");
  for (size_t i = 0; i < 200; ++i) {
    addPoint("", absl::StrCat("<u", i, ">"), "<q>", "8.0 40.0");
  }
  auto qec = ad_utility::testing::getQec(kg);

  // Each `<r...>` is paired with `<t0>` once (not once more for `<f2>`).
  auto qet = h::parseAndPlan(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT ?f ?r ?t WHERE { ?f <name> \"x\" . ?f <contains> ?r . "
      "?f <contains> ?t . ?r <p> ?rg . ?t <q> ?tg . "
      "FILTER(geof:distance(?rg, ?tg) <= 10) }",
      qec);
  EXPECT_EQ(qet->getResult()->idTableView().numRows(), 50);
}

// Test that the geometric relations that cannot connect two plans (because
// their variables are already bound together, for example in a cycle) are
// evaluated as a semi-join with a `SpatialJoin` of the distinct values of
// their variables (their regular filter is not implemented), and only those.
TEST(QueryPlanner, SpatialJoinCycleAsSemiJoin) {
  using column_stripping_test_helpers::countOperations;

  // A region `<f1>` that contains the smaller region `<r1>` and the point
  // `<t3>`, and a region `<f2>` that contains nothing. `<r1>` contains the
  // point `<t1>`, the point `<t2>` is outside of all regions.
  std::string kg;
  auto add = [&kg](std::string_view subject, std::string_view predicate,
                   std::string_view wkt) {
    absl::StrAppend(&kg, subject, " ", predicate, " \"", wkt, "\"^^<",
                    GEO_WKT_LITERAL, "> .\n");
  };
  add("<f1>", "<g>",
      "POLYGON((7.8 47.9, 7.85 47.9, 7.85 48.1, 7.8 48.1, 7.8 47.9))");
  add("<f2>", "<g>", "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))");
  add("<r1>", "<p>",
      "POLYGON((7.83 47.99, 7.845 47.99, 7.845 48.02, 7.83 48.02, "
      "7.83 47.99))");
  add("<t1>", "<q>", "POINT(7.84 48.0)");
  add("<t2>", "<q>", "POINT(7.86 48.0)");
  add("<t3>", "<q>", "POINT(7.81 48.05)");
  auto qec = ad_utility::testing::getQec(kg);
  auto id = ad_utility::testing::makeGetId(qec->getIndex());

  // Plan the query with the triples and filters in `body`, which selects and
  // is ordered by the `variables`, with the dynamic programming planner or
  // with the greedy planner.
  auto plan = [qec](std::string_view body,
                    const std::vector<std::string>& variables,
                    bool greedy = false) {
    auto budget =
        setRuntimeParameterForTest<&RuntimeParameters::queryPlanningBudget_>(
            greedy ? 0 : 1500);
    qec->clearCacheUnpinnedOnly();
    auto selected = absl::StrJoin(variables, " ");
    return h::parseAndPlan(
        absl::StrCat(
            "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
            "SELECT ",
            selected, " WHERE { ?f <g> ?fg . ?r <p> ?rg . ", body,
            " } ORDER BY ", selected),
        qec);
  };
  // Return the columns of the result of `qet` for the `variables`.
  auto columns = [](const std::shared_ptr<QueryExecutionTree>& qet,
                    const std::vector<std::string>& variables) {
    std::vector<ColumnIndex> indices;
    for (const auto& variable : variables) {
      indices.push_back(qet->getVariableColumn(Variable{variable}));
    }
    return IdTable{
        qet->getResult()->idTableView().asColumnSubsetView(indices).clone()};
  };

  // A triangle: `<t1>` is the only point in `<r1>` in `<f1>`, with both
  // planners. The `SpatialJoin` of the semi-join gets the distinct values of
  // each of its two variables.
  std::vector<std::string> frt{"?f", "?r", "?t"};
  for (bool greedy : {false, true}) {
    auto qet = plan(
        "?t <q> ?tg . FILTER geof:sfContains(?fg, ?rg) "
        "FILTER geof:sfContains(?fg, ?tg) FILTER geof:sfContains(?rg, ?tg)",
        frt, greedy);
    EXPECT_EQ(countOperations<ExistsJoin>(*qet), 1);
    EXPECT_EQ(countOperations<Distinct>(*qet), 2);
    EXPECT_THAT(columns(qet, frt), matchesIdTableFromVector(
                                       {{id("<f1>"), id("<r1>"), id("<t1>")}}));
  }

  // Two geometric relations between the same two variables: one is a
  // semi-join.
  auto parallel = plan(
      "FILTER geof:sfIntersects(?fg, ?rg) FILTER geof:sfContains(?fg, ?rg)",
      {"?f", "?r"});
  EXPECT_EQ(countOperations<ExistsJoin>(*parallel), 1);
  EXPECT_EQ(countOperations<Distinct>(*parallel), 2);
  EXPECT_THAT(columns(parallel, {"?f", "?r"}),
              matchesIdTableFromVector({{id("<f1>"), id("<r1>")}}));

  // Three geometric relations between the same two variables: two are
  // semi-joins, and both take their columns from the plan below the
  // semi-joins (with one `SpatialJoin`), so there are 1 + 2 * 3 of them.
  auto three = plan(
      "FILTER geof:sfIntersects(?fg, ?rg) FILTER geof:sfContains(?fg, ?rg) "
      "FILTER geof:sfCovers(?fg, ?rg)",
      {"?f", "?r"});
  EXPECT_EQ(countOperations<ExistsJoin>(*three), 2);
  EXPECT_EQ(countOperations<SpatialJoin>(*three), 7);
  EXPECT_THAT(columns(three, {"?f", "?r"}),
              matchesIdTableFromVector({{id("<f1>"), id("<r1>")}}));

  // A clique of four variables: three of the six relations are semi-joins
  // with different pairs of variables (so there is a `Sort` between them),
  // and all three take their columns from the plan below the semi-joins (with
  // three `SpatialJoin`s), so there are 3 + 3 * 7 of them.
  std::vector<std::string> fhrt{"?f", "?h", "?r", "?t"};
  auto clique = plan(
      "?h <g> ?hg . ?t <q> ?tg . FILTER geof:sfIntersects(?fg, ?hg) "
      "FILTER geof:sfContains(?fg, ?rg) FILTER geof:sfContains(?fg, ?tg) "
      "FILTER geof:sfContains(?hg, ?rg) FILTER geof:sfContains(?hg, ?tg) "
      "FILTER geof:sfContains(?rg, ?tg)",
      fhrt);
  EXPECT_EQ(countOperations<ExistsJoin>(*clique), 3);
  EXPECT_EQ(countOperations<SpatialJoin>(*clique), 24);
  EXPECT_THAT(columns(clique, fhrt),
              matchesIdTableFromVector(
                  {{id("<f1>"), id("<f1>"), id("<r1>"), id("<t1>")}}));

  // A plan that is not deterministic (here because of `RAND()`): no
  // semi-join, because its clones could have other rows, so the regular
  // filter fails.
  auto random = h::parseAndPlan(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE { { SELECT ?fg ?rg (RAND() AS ?x) WHERE { "
      "?f <g> ?fg . ?r <p> ?rg . FILTER geof:sfIntersects(?fg, ?rg) } } "
      "FILTER geof:sfContains(?fg, ?rg) }",
      qec);
  EXPECT_EQ(countOperations<ExistsJoin>(*random), 0);
  AD_EXPECT_THROW_WITH_MESSAGE(random->getResult(),
                               ::testing::HasSubstr("only implemented"));

  // Two relations with the same region but without a cycle: no semi-join.
  auto chain = plan(
      "?t <q> ?tg . FILTER geof:sfContains(?fg, ?rg) "
      "FILTER geof:sfContains(?fg, ?tg)",
      frt);
  EXPECT_EQ(countOperations<ExistsJoin>(*chain), 0);
  EXPECT_THAT(columns(chain, frt),
              matchesIdTableFromVector({{id("<f1>"), id("<r1>"), id("<t1>")},
                                        {id("<f1>"), id("<r1>"), id("<t3>")}}));
}

// _____________________________________________________________________________
TEST(QueryPlanner, FilterIsNotRewritten) {
  auto scan = h::IndexScanFromStrings;

  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b) > 0.5)"
      " }",
      h::Filter("geof:distance(?y, ?b) > 0.5",
                h::CartesianProductJoin(scan("?x", "<p>", "?y"),
                                        scan("?a", "<p>", "?b"))));

  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?b, ?y, ?a) <= 0.5)"
      " }",
      h::Filter("geof:distance(?b, ?y, ?a) <= 0.5",
                h::CartesianProductJoin(scan("?x", "<p>", "?y"),
                                        scan("?a", "<p>", "?b"))));

  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER((?b + ?y) <= 0.5)"
      " }",
      h::Filter("(?b + ?y) <= 0.5",
                h::CartesianProductJoin(scan("?x", "<p>", "?y"),
                                        scan("?a", "<p>", "?b"))));

  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b) <= ?a)"
      " }",
      h::Filter("geof:distance(?y, ?b) <= ?a",
                h::CartesianProductJoin(scan("?x", "<p>", "?y"),
                                        scan("?a", "<p>", "?b"))));

  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:distance(?y, ?b) <= \"abc\")"
      " }",
      h::Filter("geof:distance(?y, ?b) <= \"abc\"",
                h::CartesianProductJoin(scan("?x", "<p>", "?y"),
                                        scan("?a", "<p>", "?b"))));

  // `geof:relate` requires a fixed string literal as its third argument: if
  // it is a variable instead, the filter is not rewritten into a spatial
  // join.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:relate(?y, ?b, ?a))"
      " }",
      h::Filter("geof:relate(?y, ?b, ?a)",
                h::CartesianProductJoin(scan("?x", "<p>", "?y"),
                                        scan("?a", "<p>", "?b"))));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinFromGeofRelationFilter) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto algo = SpatialJoinAlgorithm::LIBSPATIALJOIN;
  using enum SpatialJoinType::Enum;

  std::vector<std::pair<std::string, SpatialJoinType>>
      geofFunctionNameAndSJType{
          {"sfIntersects", INTERSECTS}, {"sfContains", CONTAINS},
          {"sfCovers", COVERS},         {"sfCrosses", CROSSES},
          {"sfTouches", TOUCHES},       {"sfEquals", EQUALS},
          {"sfOverlaps", OVERLAPS},     {"sfWithin", WITHIN}};

  // Run basic query planner test for each of the geo relation functions
  for (const auto& [funcName, sjType] : geofFunctionNameAndSJType) {
    std::string query = absl::StrCat(
        "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
        "SELECT * WHERE {"
        "?a <p> ?b ."
        "?x <p> ?y ."
        "FILTER(geof:",
        funcName, "(?y, ?b))  }");
    h::expect(query, h::spatialJoinFilterSubstitute(
                         -1, -1, V{"?y"}, V{"?b"}, std::nullopt,
                         PayloadVariables::all(), algo, sjType, std::nullopt,
                         scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));
  }

  // Combination of two geo relation filters
  for (const auto& [a, b] : ::ranges::views::cartesian_product(
           geofFunctionNameAndSJType, geofFunctionNameAndSJType)) {
    const auto& [funcName1, sjType1] = a;
    const auto& [funcName2, sjType2] = b;
    std::string query = absl::StrCat(
        "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
        "SELECT * WHERE {"
        "?a <p> ?b ."
        "?x <p> ?y ."
        "FILTER geof:",
        funcName1,
        "(?y, ?b)  ."
        "?m <p> ?n ."
        "FILTER geof:",
        funcName2, "(?y, ?n) .  }");
    h::expect(query,
              ::testing::AnyOf(
                  h::spatialJoinFilterSubstitute(
                      -1, -1, V{"?y"}, V{"?n"}, std::nullopt,
                      PayloadVariables::all(), algo, sjType2, std::nullopt,
                      h::spatialJoinFilterSubstitute(
                          -1, -1, V{"?y"}, V{"?b"}, std::nullopt,
                          PayloadVariables::all(), algo, sjType1, std::nullopt,
                          scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")),
                      scan("?m", "<p>", "?n")),
                  h::spatialJoinFilterSubstitute(
                      -1, -1, V{"?y"}, V{"?b"}, std::nullopt,
                      PayloadVariables::all(), algo, sjType1, std::nullopt,
                      h::spatialJoinFilterSubstitute(
                          -1, -1, V{"?y"}, V{"?n"}, std::nullopt,
                          PayloadVariables::all(), algo, sjType2, std::nullopt,
                          scan("?x", "<p>", "?y"), scan("?m", "<p>", "?n")),
                      scan("?a", "<p>", "?b"))));
  }

  // Two geo relation filters on the same variables: The second one is a
  // semi-join with its substitute.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?m <p> ?n ."
      "FILTER geof:sfCovers(?n, ?b) ."
      "FILTER geof:sfContains(?n, ?b) .  }",
      ::testing::AnyOf(
          h::Filter("geof:sfCovers(?n, ?b)",
                    h::ExistsJoin(h::Sort(h::spatialJoinFilterSubstitute(
                                      -1, -1, V{"?n"}, V{"?b"}, std::nullopt,
                                      PayloadVariables::all(), algo, CONTAINS,
                                      std::nullopt, scan("?m", "<p>", "?n"),
                                      scan("?a", "<p>", "?b"))),
                                  ::testing::_)),
          h::Filter("geof:sfContains(?n, ?b)",
                    h::ExistsJoin(
                        h::Sort(h::spatialJoinFilterSubstitute(
                            -1, -1, V{"?n"}, V{"?b"}, std::nullopt,
                            PayloadVariables::all(), algo, COVERS, std::nullopt,
                            scan("?m", "<p>", "?n"), scan("?a", "<p>", "?b"))),
                        ::testing::_))));

  // Combination of geo relation filter and geo distance filter
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "?m <p> ?n ."
      "FILTER(geof:metricDistance(?b, ?y) <= 1000) ."
      "FILTER geof:sfContains(?n, ?b) .  }",
      ::testing::AnyOf(
          h::spatialJoinFilterSubstitute(
              1000, -1, V{"?b"}, V{"?y"}, std::nullopt, PayloadVariables::all(),
              algo, WITHIN_DIST, std::nullopt,
              h::spatialJoinFilterSubstitute(
                  -1, -1, V{"?n"}, V{"?b"}, std::nullopt,
                  PayloadVariables::all(), algo, CONTAINS, std::nullopt,
                  scan("?m", "<p>", "?n"), scan("?a", "<p>", "?b")),
              scan("?x", "<p>", "?y")),
          h::spatialJoinFilterSubstitute(
              -1, -1, V{"?n"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
              algo, CONTAINS, std::nullopt, scan("?m", "<p>", "?n"),
              h::spatialJoinFilterSubstitute(
                  1000, -1, V{"?b"}, V{"?y"}, std::nullopt,
                  PayloadVariables::all(), algo, WITHIN_DIST, std::nullopt,
                  scan("?a", "<p>", "?b"), scan("?x", "<p>", "?y")))));

  // Geo relation filter with the same variable twice is not allowed
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
                "SELECT * WHERE {"
                "?a <p> ?b ."
                "FILTER geof:sfContains(?b, ?b) . }",
                ::testing::_),
      ::testing::HasSubstr("Variable ?b on both sides"));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinFromFilterWithFixedValue) {
  auto scan = h::IndexScanFromStrings;
  auto algo = SpatialJoinAlgorithm::LIBSPATIALJOIN;
  using enum SpatialJoinType::Enum;
  // The filter substitutes are seeded exactly once per planning (in
  // `fillDpTab`), and the queries below contain no other construct that
  // generates an internal variable, so the fixed side is bound to the first
  // internal variable.
  Var internalVar{
      absl::StrCat(QLEVER_INTERNAL_VARIABLE_QUERY_PLANNER_PREFIX, 0)};

  // Fixed values during `FILTER` rewriting are replaced by a single-row
  // `VALUES`. Construct matchers for this.
  auto valuesForLiteral = [&internalVar](const std::string& literal) {
    return h::ValuesClause(
        absl::StrCat("VALUES (", internalVar.name(), ") { (", literal, ") }"));
  };
  std::string point =
      "\"POINT(1 1)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  auto valuesPoint =
      valuesForLiteral(toCacheKey(TripleComponent{GeoPoint{1, 1}}));
  std::string line =
      "\"LINESTRING(0 0, 1 1)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  auto valuesLine = valuesForLiteral(line);

  // `geof:sfIntersects` with a fixed geometry on the right side.
  h::expect(absl::StrCat("PREFIX geof: "
                         "<http://www.opengis.net/def/function/geosparql/> "
                         "SELECT * WHERE {"
                         "?a <p> ?b ."
                         "FILTER(geof:sfIntersects(?b, ",
                         point, ")) }"),
            h::spatialJoinFilterSubstitute(
                -1, -1, Var{"?b"}, internalVar, std::nullopt,
                PayloadVariables::all(), algo, INTERSECTS, std::nullopt,
                scan("?a", "<p>", "?b"), valuesPoint));

  // Non-point fixed geometry.
  h::expect(
      absl::StrCat(
          "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
          "SELECT * WHERE {"
          "?a <p> ?b ."
          "FILTER(geof:sfCrosses(?b, ",
          line, ")) }"),
      h::spatialJoinFilterSubstitute(
          -1, -1, Var{"?b"}, internalVar, std::nullopt, PayloadVariables::all(),
          algo, CROSSES, std::nullopt, scan("?a", "<p>", "?b"), valuesLine));

  // `geof:metricDistance(...) <= constant` with a fixed geometry on the
  // left side.
  h::expect(absl::StrCat("PREFIX geof: "
                         "<http://www.opengis.net/def/function/geosparql/> "
                         "SELECT * WHERE {"
                         "?a <p> ?b ."
                         "FILTER(geof:metricDistance(",
                         point, ", ?b) <= 500) }"),
            h::spatialJoinFilterSubstitute(
                500, -1, internalVar, Var{"?b"}, std::nullopt,
                PayloadVariables::all(), algo, WITHIN_DIST, std::nullopt,
                valuesPoint, scan("?a", "<p>", "?b")));

  // Same fixed-value substitution, but with an unrelated triple `?x <p> ?y`
  // elsewhere in the query. That triple forms its own connected component,
  // so the two components are combined via a `CartesianProductJoin` above
  // the substitute.
  h::expect(absl::StrCat("PREFIX geof: "
                         "<http://www.opengis.net/def/function/geosparql/> "
                         "SELECT * WHERE {"
                         "?a <p> ?b ."
                         "?x <p> ?y ."
                         "FILTER(geof:distance(",
                         point, ", ?b) <= 0.5) }"),
            h::CartesianProductJoin(
                scan("?x", "<p>", "?y"),
                h::spatialJoinFilterSubstitute(
                    500, -1, internalVar, Var{"?b"}, std::nullopt,
                    PayloadVariables::all(), algo, WITHIN_DIST, std::nullopt,
                    valuesPoint, scan("?a", "<p>", "?b"))));
  // Same but on the right side.
  h::expect(absl::StrCat("PREFIX geof: "
                         "<http://www.opengis.net/def/function/geosparql/> "
                         "SELECT * WHERE {"
                         "?a <p> ?b ."
                         "?x <p> ?y ."
                         "FILTER(geof:distance(?b, ",
                         point, ") <= 0.5) }"),
            h::CartesianProductJoin(
                scan("?x", "<p>", "?y"),
                h::spatialJoinFilterSubstitute(
                    500, -1, Var{"?b"}, internalVar, std::nullopt,
                    PayloadVariables::all(), algo, WITHIN_DIST, std::nullopt,
                    scan("?a", "<p>", "?b"), valuesPoint)));

  // Both sides fixed: there is nothing left to join on, so the ordinary
  // `FILTER` remains instead of being substituted by a `SpatialJoin`.
  h::expect(absl::StrCat("PREFIX geof: "
                         "<http://www.opengis.net/def/function/geosparql/> "
                         "SELECT * WHERE {"
                         "?a <p> ?b ."
                         "FILTER(geof:sfIntersects(",
                         point, ", ", point, ")) }"),
            h::Filter("sfIntersects", scan("?a", "<p>", "?b")));

  // Rewriting with a fixed side under greedy query planning.
  h::expectGreedy(
      absl::StrCat("PREFIX geof: "
                   "<http://www.opengis.net/def/function/geosparql/> "
                   "SELECT * WHERE {"
                   "?a <p> ?b ."
                   "FILTER(geof:sfIntersects(?b, ",
                   point, ")) }"),
      h::spatialJoinFilterSubstitute(-1, -1, Var{"?b"}, internalVar,
                                     std::nullopt, PayloadVariables::all(),
                                     algo, INTERSECTS, std::nullopt,
                                     scan("?a", "<p>", "?b"), valuesPoint));
}

// _____________________________________________________________________________
TEST(QueryPlanner, FilterWithoutForcedSubstituteInSingleSeedComponent) {
  auto scan = h::IndexScanFromStrings;
  // A substitute without a fixed side has no child yet, so its substitution
  // cannot be forced. In a component with a single seed, such a substitute
  // could never be completed and must therefore not be applied at all; the
  // ordinary `FILTER` has to remain. This is checked on a non-empty index:
  // an incomplete `SpatialJoin` has a dummy cost estimate of 1, so on an
  // empty index it would lose the plan selection by accident even if it were
  // wrongly applied.
  auto* qec = ad_utility::testing::getQec(
      "<x1> <p> \"POINT(1 1)\"^^<http://www.opengis.net/ont/geosparql#"
      "wktLiteral> . <x2> <p> \"POINT(2 2)\"^^<http://www.opengis.net/ont/"
      "geosparql#wktLiteral> . <x3> <p> \"POINT(3 3)\"^^<http://"
      "www.opengis.net/ont/geosparql#wktLiteral> .");

  // The second variable of the filter is not bound anywhere in the query.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "FILTER(geof:sfIntersects(?b, ?nowhere)) }",
      h::Filter("geof:sfIntersects(?b, ?nowhere)", scan("?a", "<p>", "?b")),
      qec);

  // Both variables of the filter are bound by the same single triple: the
  // filter is a semi-join with the substitute.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "FILTER(geof:sfIntersects(?b, ?a)) }",
      h::Filter("geof:sfIntersects(?b, ?a)",
                h::ExistsJoin(scan("?a", "<p>", "?b"), ::testing::_)),
      qec);

  // The same for a `geof:distance` filter, which is evaluated regularly.
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "FILTER(geof:distance(?b, ?a) <= 5) }",
      h::Filter("geof:distance(?b, ?a) <= 5", scan("?a", "<p>", "?b")), qec);
}

// Test that an enforced filter substitute with a fixed side is applied after
// a join that makes its other side small, and not to the seed directly.
TEST(QueryPlanner, ForcedSubstituteAfterSelectiveJoin) {
  auto scan = h::IndexScanFromStrings;
  using enum SpatialJoinType::Enum;

  // Many geometries `<p>` and a single entity `<x1>` with `<q> <o>`.
  std::string kb = "<x1> <q> <o> .\n";
  for (size_t i = 1; i <= 100; ++i) {
    absl::StrAppend(
        &kb, "<x", i, "> <p> \"POINT(", i, " ", i,
        ")\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n");
  }
  auto* qec = ad_utility::testing::getQec(kb);
  Var internalVar{
      absl::StrCat(QLEVER_INTERNAL_VARIABLE_QUERY_PLANNER_PREFIX, 0)};
  auto valuesPoint = h::ValuesClause(
      absl::StrCat("VALUES (", internalVar.name(), ") { (",
                   toCacheKey(TripleComponent{GeoPoint{1, 1}}), ") }"));

  std::string query =
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <q> <o> ."
      "?a <p> ?b ."
      "FILTER(geof:sfIntersects(?b, \"POINT(1 1)\"^^"
      "<http://www.opengis.net/ont/geosparql#wktLiteral>)) }";

  // The `SpatialJoin` with the constant point is above the join of the
  // geometries with the single entity.
  h::expectDynamicProgramming(
      query,
      h::spatialJoinFilterSubstitute(
          -1, -1, Var{"?b"}, internalVar, std::nullopt, PayloadVariables::all(),
          SpatialJoinAlgorithm::LIBSPATIALJOIN, INTERSECTS, std::nullopt,
          h::Join(scan("?a", "<q>", "<o>"), scan("?a", "<p>", "?b")),
          valuesPoint),
      qec);

  // The greedy planner still applies the `SpatialJoin` to the scan of the
  // geometries and joins the single entity afterwards.
  h::expectGreedy(
      query,
      h::Join(
          scan("?a", "<q>", "<o>"),
          h::Sort(h::spatialJoinFilterSubstitute(
              -1, -1, Var{"?b"}, internalVar, std::nullopt,
              PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN,
              INTERSECTS, std::nullopt, scan("?a", "<p>", "?b"), valuesPoint))),
      qec);
}

// Test that the greedy planner substitutes a filter with a `SpatialJoin` when
// both of its sides are joins of two triples (see #4015).
TEST(QueryPlanner, SpatialJoinFromFilterBetweenJoinsGreedy) {
  auto scan = h::IndexScanFromStrings;
  using enum SpatialJoinType::Enum;

  // A geometry `<g0>` of `<r>` and many geometries `<gi>` of entities `<wi>`.
  std::string kb =
      "<r> <geom> <g0> . <g0> <wkt> \"POLYGON((0 0,2 0,2 2,0 0))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n";
  for (size_t i = 1; i <= 60; ++i) {
    absl::StrAppend(
        &kb, "<w", i, "> <geom> <g", i, "> . <g", i, "> <wkt> \"POINT(", i, " ",
        i, ")\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n");
  }
  auto* qec = ad_utility::testing::getQec(kb);

  // The greedy planner joins the two triples of `<r>`, then the `SpatialJoin`
  // with the geometries of the other side, and then the remaining triple.
  h::expectGreedy(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "<r> <geom> ?ga . ?ga <wkt> ?a ."
      "?w <geom> ?gw . ?gw <wkt> ?b ."
      "FILTER(geof:sfIntersects(?a, ?b)) }",
      h::Join(
          h::Sort(h::spatialJoinFilterSubstitute(
              -1, -1, Var{"?a"}, Var{"?b"}, std::nullopt,
              PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN,
              INTERSECTS, std::nullopt,
              h::Join(scan("<r>", "<geom>", "?ga"), scan("?ga", "<wkt>", "?a")),
              scan("?gw", "<wkt>", "?b"))),
          scan("?w", "<geom>", "?gw")),
      qec);
}

// Test that both planners substitute a filter with a `SpatialJoin` when one
// side of the filter is possibly undefined, here bound in an `OPTIONAL` that
// shares no variable with the rest.
TEST(QueryPlanner, SpatialJoinFromFilterWithPossiblyUndefinedSide) {
  auto scan = h::IndexScanFromStrings;
  using enum SpatialJoinType::Enum;
  h::expect(
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE { ?x <wkt> ?a . OPTIONAL { ?y <wkt> ?b } "
      "FILTER(geof:sfIntersects(?a, ?b)) }",
      h::spatialJoinFilterSubstitute(
          -1, -1, Var{"?a"}, Var{"?b"}, std::nullopt, PayloadVariables::all(),
          SpatialJoinAlgorithm::LIBSPATIALJOIN, INTERSECTS, std::nullopt,
          scan("?x", "<wkt>", "?a"),
          h::NeutralOptional(scan("?y", "<wkt>", "?b"))));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinFromGeofRelateFilter) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto algo = SpatialJoinAlgorithm::LIBSPATIALJOIN;
  using enum SpatialJoinType::Enum;

  std::string query =
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?x <p> ?y ."
      "FILTER(geof:relate(?y, ?b, \"T*T***T**\"))  }";
  h::expect(query,
            h::spatialJoinFilterSubstitute(
                -1, -1, V{"?y"}, V{"?b"}, std::nullopt, PayloadVariables::all(),
                algo, DE9IM, parseDe9imFilterString("T*T***T**"),
                scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  // Geo relate filter with the same variable twice is not allowed
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("PREFIX geof: <http://www.opengis.net/def/function/geosparql/> "
                "SELECT * WHERE {"
                "?a <p> ?b ."
                "FILTER geof:relate(?b, ?b, \"T*T***T**\") . }",
                ::testing::_),
      ::testing::HasSubstr("Variable ?b on both sides"));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinLegacyPredicateSupport) {
  auto scan = h::IndexScanFromStrings;
  using V = Variable;
  auto S2 = SpatialJoinAlgorithm::S2_GEOMETRY;

  // For maxDistance the special predicate remains supported
  h::expect(
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?y <max-distance-in-meters:1> ?b ."
      "?x <p> ?y ."
      " }",
      h::spatialJoin(1, -1, V{"?y"}, V{"?b"}, std::nullopt,
                     PayloadVariables::all(), S2, std::nullopt, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));
  h::expect(
      "SELECT * WHERE {"
      "?a <p> ?b ."
      "?y <max-distance-in-meters:5000> ?b ."
      "?x <p> ?y ."
      " }",
      h::spatialJoin(5000, -1, V{"?y"}, V{"?b"}, std::nullopt,
                     PayloadVariables::all(), S2, std::nullopt, std::nullopt,
                     scan("?x", "<p>", "?y"), scan("?a", "<p>", "?b")));

  // Test that invalid triples throw an error
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <max-distance-in-meters:1> ?b ."
                "?y <a> ?b}",
                ::testing::_),
      ::testing::ContainsRegex(
          "Currently, if both sides of a SpatialJoin are variables, then the"
          "SpatialJoin must be the only connection between these variables"));

  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("SELECT ?x ?y WHERE {"
                "?y <p> ?b."
                "?y <max-distance-in-meters:1> ?b }",
                ::testing::_),
      ::testing::ContainsRegex(
          "Currently, if both sides of a SpatialJoin are variables, then the"
          "SpatialJoin must be the only connection between these variables"));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?y <max-distance-in-meters:1> <a> }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "<a> <max-distance-in-meters:1> ?y }",
                ::testing::_));

  AD_EXPECT_THROW_WITH_MESSAGE(h::expect("SELECT ?x ?y WHERE {"
                                         "?x <p> ?y."
                                         "?a <p> ?b."
                                         "?y <max-distance-in-meters:-1> ?b }",
                                         ::testing::_),
                               ::testing::ContainsRegex("unknown triple"));

  // Test that the nearest neighbors special predicate is still accepted but
  // produces a warning
  h::expect(
      "SELECT ?x ?y WHERE {"
      "?x <p> ?y."
      "?a <p> ?b."
      "?y <nearest-neighbors:2:500> ?b }",
      h::QetWithWarnings(
          {"special predicate <nearest-neighbors:...> is deprecated"},
          h::spatialJoin(500, 2, V{"?y"}, V{"?b"}, std::nullopt,
                         PayloadVariables::all(), S2, std::nullopt,
                         std::nullopt, scan("?x", "<p>", "?y"),
                         scan("?a", "<p>", "?b"))));
  h::expect(
      "SELECT ?x ?y WHERE {"
      "?x <p> ?y."
      "?a <p> ?b."
      "?y <nearest-neighbors:20> ?b }",
      h::QetWithWarnings(
          {"special predicate <nearest-neighbors:...> is deprecated"},
          h::spatialJoin(-1, 20, V{"?y"}, V{"?b"}, std::nullopt,
                         PayloadVariables::all(), S2, std::nullopt,
                         std::nullopt, scan("?x", "<p>", "?y"),
                         scan("?a", "<p>", "?b"))));

  AD_EXPECT_THROW_WITH_MESSAGE(h::expect("SELECT ?x ?y WHERE {"
                                         "?x <p> ?y."
                                         "?a <p> ?b."
                                         "?y <nearest-neighbors:1:-200> ?b }",
                                         ::testing::_),
                               ::testing::ContainsRegex("unknown triple"));

  AD_EXPECT_THROW_WITH_MESSAGE(h::expect("SELECT ?x ?y WHERE {"
                                         "?x <p> ?y."
                                         "?a <p> ?b."
                                         "?y <nearest-neighbors:0:-1> ?b }",
                                         ::testing::_),
                               ::testing::ContainsRegex("unknown triple"));

  // A limit of zero matches the regex but is rejected like for the `SERVICE`
  // syntax, also when it stems from a number too large for `size_t`.
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:0> ?b }",
                ::testing::_),
      ::testing::ContainsRegex("must be a positive integer"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:99999999999999999999> ?b }",
                ::testing::_),
      ::testing::ContainsRegex("must be a positive integer"));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:2:500> ?b ."
                "?y <a> ?b}",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?y <p> ?b."
                "?y <nearest-neighbors:1> ?b }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?y <nearest-neighbors:2:500> <a> }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "<a> <nearest-neighbors:2:500> ?y }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:> ?b }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:-50:500> ?b }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:1:-200> ?b }",
                ::testing::_));

  EXPECT_ANY_THROW(
      h::expect("SELECT ?x ?y WHERE {"
                "?x <p> ?y."
                "?a <p> ?b."
                "?y <nearest-neighbors:0:-1> ?b }",
                ::testing::_));
}

// _____________________________________________________________________________
TEST(QueryPlanner, SpatialJoinLegacyMaxDistanceParsing) {
  // test if the SpatialJoin operation parses the maximum distance correctly
  auto testMaxDistance = [](std::string distanceIRI, long long distance,
                            bool shouldThrow) {
    auto qec = ad_utility::testing::getQec();
    TripleComponent subject{Variable{"?subject"}};
    TripleComponent object{Variable{"?object"}};
    if (shouldThrow) {
      ASSERT_ANY_THROW((parsedQuery::SpatialQuery{
                            SparqlTriple{subject, iri(distanceIRI), object}})
                           .toSpatialJoinConfiguration());
    } else {
      auto config = parsedQuery::SpatialQuery{
          SparqlTriple{
              subject, iri(distanceIRI),
              object}}.toSpatialJoinConfiguration();
      std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
          ad_utility::makeExecutionTree<SpatialJoin>(qec, config, std::nullopt,
                                                     std::nullopt);
      std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
      SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
      ASSERT_TRUE(spatialJoin->getMaxDist().has_value());
      ASSERT_EQ(spatialJoin->getMaxDist(), distance);
      ASSERT_FALSE(spatialJoin->getMaxResults().has_value());
    }
  };

  testMaxDistance("<max-distance-in-meters:1000>", 1000, false);

  testMaxDistance("<max-distance-in-meters:0>", 0, false);

  testMaxDistance("<max-distance-in-meters:20000000>", 20000000, false);

  testMaxDistance("<max-distance-in-meters:123456789>", 123456789, false);

  // the following distance is slightly bigger than earths circumference.
  // This distance should still be representable
  testMaxDistance("<max-distance-in-meters:45000000000>", 45000000000, false);

  // distance must be positive
  testMaxDistance("<max-distance-in-meters:-10>", -10, true);

  // some words start with an upper case
  testMaxDistance("<max-Distance-In-Meters:1000>", 1000, true);

  // wrong keyword for the spatialJoin operation
  testMaxDistance("<maxDistanceInMeters:1000>", 1000, true);

  // "M" in meters is upper case
  testMaxDistance("<max-distance-in-Meters:1000>", 1000, true);

  // two > at the end
  testMaxDistance("<maxDistanceInMeters:1000>>", 1000, true);

  // distance must be given as integer
  testMaxDistance("<maxDistanceInMeters:oneThousand>", 1000, true);

  // distance must be given as integer
  testMaxDistance("<maxDistanceInMeters:1000.54>>", 1000, true);

  // missing > at the end
  testMaxDistance("<maxDistanceInMeters:1000", 1000, true);

  // prefix before correct iri
  testMaxDistance("<asdfmax-distance-in-meters:1000>", 1000, true);

  // suffix after correct iri
  testMaxDistance("<max-distance-in-metersjklö:1000>", 1000, true);

  // suffix after correct iri
  testMaxDistance("<max-distance-in-meters:qwer1000>", 1000, true);

  // suffix after number.
  // Note that the usual stoll function would return
  // 1000 instead of throwing an exception. To fix this mistake, a for loop
  // has been added to the parsing, which checks, if each character (which
  // should be converted to a number) is a digit
  testMaxDistance("<max-distance-in-meters:1000asff>", 1000, true);

  // prefix before <
  testMaxDistance("yxcv<max-distance-in-metersjklö:1000>", 1000, true);

  // suffix after >
  testMaxDistance("<max-distance-in-metersjklö:1000>dfgh", 1000, true);
}

// Test that an inline WKT literal that is invalid in the strict parsing mode
// matches nothing in a spatial join and makes the other geo functions evaluate
// to UNDEF.
TEST(QueryPlanner, InvalidInlineWktIsUndef) {
  auto qec = ad_utility::testing::getQec(
      "<a> <p> \"POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral> .");
  // Run `SELECT * { ?a <p> ?b <body> }` and return the result and the column of
  // `?x` (if any).
  auto run = [&qec](std::string_view body) {
    auto plan = h::parseAndPlan(
        absl::StrCat("PREFIX geof: "
                     "<http://www.opengis.net/def/function/geosparql/> "
                     "PREFIX geo: <http://www.opengis.net/ont/geosparql#> "
                     "SELECT * { ?a <p> ?b ",
                     body, " }"),
        qec);
    auto col = plan->getVariableColumnOrNullopt(Var{"?x"});
    return std::pair{plan->getResult(), col};
  };
  std::string valid = "\"LINESTRING(1 1, 3 3)\"^^geo:wktLiteral";
  // In lenient parsing mode, this would be the same line as `valid`.
  std::string invalid = "\"LINESTRING(1 1, 3 3, 4 a)\"^^geo:wktLiteral";

  // `FILTER` (rewritten to a `SpatialJoin` with a `VALUES` clause).
  for (auto filter : {"FILTER geof:sfIntersects(?b, {})",
                      "VALUES ?g { {} } FILTER geof:sfIntersects(?b, ?g)"}) {
    auto withWkt = [&filter](const std::string& wkt) {
      return absl::StrReplaceAll(filter, {{"{}", wkt}});
    };
    EXPECT_EQ(run(withWkt(valid)).first->idTableView().size(), 1);
    EXPECT_EQ(run(withWkt(invalid)).first->idTableView().size(), 0);
  }

  // Expressions evaluate to UNDEF.
  for (auto expr : {"geof:metricLength({})", "geof:envelope({})",
                    "geof:distance(?b, {})"}) {
    auto bind = absl::StrCat(
        "BIND(", absl::StrReplaceAll(expr, {{"{}", invalid}}), " AS ?x)");
    auto [result, col] = run(bind);
    ASSERT_EQ(result->idTableView().size(), 1);
    ASSERT_TRUE(col.has_value());
    EXPECT_TRUE(result->idTableView()(0, col.value()).isUndefined()) << expr;
  }
}

// Test that a spatial search with a variable that is not bound in its scope
// gives a clear error message during query planning (instead of a failed
// assertion when the incomplete `SpatialJoin` is computed).
TEST(QueryPlanner, SpatialJoinWithUnboundVariable) {
  auto expectUnbound = [](std::string query, std::string_view message,
                          ad_utility::source_location loc =
                              AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(loc);
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        h::expect(std::move(query), ::testing::_),
        ::testing::HasSubstr(message), InvalidSparqlQueryException);
  };
  std::string prefix =
      "PREFIX spatialSearch: "
      "<https://qlever.cs.uni-freiburg.de/spatialSearch/> ";
  std::string rightUnbound =
      "The spatial search on the variables ?ga and ?gb cannot be computed, "
      "because the variable ?gb is not bound in the scope of the spatial "
      "search. Both variables of a spatial search must be bound in the same "
      "scope as the spatial search, for example by a triple pattern that binds "
      "them to geometries. Bindings from a different scope, for example from "
      "outside of a subquery that contains the spatial search, are not visible "
      "to it.";
  std::string leftUnbound =
      "The spatial search on the variables ?ga and ?gb cannot be computed, "
      "because the variable ?ga is not bound in the scope of the spatial "
      "search.";

  // The legacy special predicates, with and without a subquery.
  expectUnbound(
      "SELECT ?a WHERE { ?a <p> ?ga . ?ga <nearest-neighbors:2> ?gb }",
      rightUnbound);
  expectUnbound(
      "SELECT ?a WHERE { { SELECT ?a WHERE { ?a <type> <A> . ?a <p> ?ga . "
      "?ga <nearest-neighbors:2> ?gb } } }",
      rightUnbound);
  // `?gb` is bound in the query, but only outside of the subquery.
  expectUnbound(
      "SELECT ?a ?b WHERE { { SELECT ?a WHERE { ?a <p> ?ga . "
      "?ga <nearest-neighbors:2> ?gb } } ?b <p> ?gb }",
      rightUnbound);
  expectUnbound(
      "SELECT ?b WHERE { ?b <p> ?gb . ?ga <max-distance-in-meters:5> ?gb }",
      leftUnbound);
  expectUnbound(
      "SELECT * WHERE { ?ga <max-distance-in-meters:5> ?gb }",
      "The spatial search on the variables ?ga and ?gb cannot be computed, "
      "because the variables ?ga and ?gb are not bound in the scope "
      "of the spatial search.");

  // The `SERVICE` syntax with the left variable not bound, and with the right
  // variable declared outside of the `SERVICE`, but not bound.
  expectUnbound(absl::StrCat(prefix,
                             "SELECT * WHERE { SERVICE spatialSearch: {"
                             "_:c spatialSearch:algorithm spatialSearch:s2 ;"
                             "spatialSearch:left ?ga ;"
                             "spatialSearch:right ?gb ;"
                             "spatialSearch:numNearestNeighbors 2 ."
                             "{ ?b <p> ?gb } } }"),
                leftUnbound);
  expectUnbound(absl::StrCat(prefix,
                             "SELECT * WHERE { ?a <p> ?ga ."
                             "SERVICE spatialSearch: {"
                             "_:c spatialSearch:algorithm spatialSearch:s2 ;"
                             "spatialSearch:left ?ga ;"
                             "spatialSearch:right ?gb ;"
                             "spatialSearch:maxDistance 5 . } }"),
                rightUnbound);

  // The right variable is not bound by the group graph pattern inside of the
  // `SERVICE`.
  expectUnbound(absl::StrCat(prefix,
                             "SELECT * WHERE { ?a <p> ?ga ."
                             "SERVICE spatialSearch: {"
                             "_:c spatialSearch:algorithm spatialSearch:s2 ;"
                             "spatialSearch:left ?ga ;"
                             "spatialSearch:right ?gb ;"
                             "spatialSearch:maxDistance 5 ."
                             "{ ?b <p> ?gx } } }"),
                "The right variable ?gb of the spatial search is not bound by "
                "the group graph pattern inside the SERVICE. If a spatial "
                "search has a group graph pattern, this pattern must bind the "
                "right variable.");

  // Inside of an `EXISTS`.
  expectUnbound(
      "SELECT * WHERE { ?x <p> ?y FILTER EXISTS { ?a <p> ?ga . "
      "?ga <max-distance-in-meters:5> ?gb } }",
      rightUnbound);
}
