// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2026 Yannik Schnell github@yarox-1, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <gmock/gmock.h>
#include <util/geo/Geo.h>

#include <cstring>
#include <range/v3/numeric/accumulate.hpp>
#include <stdexcept>

#include "./printers/GeometryInfoPrinters.h"
#include "GeometryInfoTestHelpers.h"
#include "rdfTypes/GeometryInfo.h"
#include "rdfTypes/GeometryInfoHelpersImpl.h"
#include "util/GTestHelpers.h"
#include "util/GeoConverters.h"
#include "util/geo/Collection.h"
#include "util/geo/Geo.h"

namespace {

using namespace ad_utility;
using namespace geoInfoTestHelpers;

// Example WKT literals for all supported geometry types
constexpr std::string_view litPoint =
    "\"POINT(3 4)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litPointWGS84 =
    "\"<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(4 "
    "3)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litPointWebMerc =
    "\"<http://www.opengis.net/def/crs/EPSG/0/3857> POINT(333958.47238 "
    "445640.109656)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DPoint expectedPoint{3, 4};
constexpr std::string_view litLineString =
    "\"LINESTRING(2 2,4 4)\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view emptyLitLineString =
    "\"LINESTRING()\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DLine expectedLine{{2, 2}, {4, 4}};
constexpr std::string_view litPolygon =
    "\"POLYGON((2 2,4 2,4 4,2 4,2 2))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DPolygon expectedPolygon{{{2, 2}, {4, 2}, {4, 4}, {2, 4}}};
constexpr std::string_view litMultiPoint =
    "\"MULTIPOINT(2 2,4 4)\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DMultiPoint expectedMultiPoint{{2, 2}, {4, 4}};
constexpr std::string_view litMultiLineString =
    "\"MULTILINESTRING((2 2,4 4),(2 2,6 8))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DMultiLine expectedMultiLineString{{{2, 2}, {4, 4}}, {{2, 2}, {6, 8}}};
constexpr std::string_view litMultiPolygon =
    "\"MULTIPOLYGON(((2 4,8 4,8 6,2 6,2 4)),((2 2,4 2,4 4,2 4,2 2)))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DMultiPolygon expectedMultiPolygon{
    DPolygon{{{2, 4}, {8, 4}, {8, 6}, {2, 6}, {2, 4}}},
    DPolygon{{{2, 2}, {4, 2}, {4, 4}, {2, 4}, {2, 2}}}};
constexpr std::string_view litCollection =
    "\"GEOMETRYCOLLECTION(POLYGON((2 4,8 4,8 6,2 6,2 4)),LINESTRING(2 2,4 4),"
    "POINT(3 4))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const DPolygon expectedCollectionElement1{
    {{2, 4}, {8, 4}, {8, 6}, {2, 6}, {2, 4}}};
const DLine expectedCollectionElement2{{2, 2}, {4, 4}};
const DPoint expectedCollectionElement3{3, 4};
const DCollection expectedCollection{DAnyGeometry{expectedCollectionElement1},
                                     DAnyGeometry{expectedCollectionElement2},
                                     DAnyGeometry{expectedCollectionElement3}};

constexpr std::string_view litInvalidType =
    "\"BLABLIBLU(xyz)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litInvalidBrackets =
    "\"POLYGON)2 4, 4 4, 4 2, 2 2(\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litInvalidNumCoords =
    "\"LINESTRING(1)\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litInvalidCoord =
    "\"LINESTRING(2 2, 4 a)\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litCoordOutOfRange =
    "\"LINESTRING(2 -500, 4 4)\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litUnsupportedCrsIri =
    "\"<http://www.opengis.net/def/crs/EPSG/0/5070> LINESTRING(2 2,4 "
    "4)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litInvalidCrsIri =
    "\"<http://www.opengis.net/def/crs/EPSG/0/3485 LINESTRING(2 2,4 "
    "4)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";

constexpr std::string_view litLineStringEmpty =
    "\"LINESTRING EMPTY\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
constexpr std::string_view litPointEmpty =
    "\"POINT EMPTY\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";

constexpr std::string_view litShortRealWorldLine =
    "\"LINESTRING(7.8412948 47.9977308, 7.8450491 47.9946000)\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";

const DLine expectLitShortRealWorldLine{DPoint{7.8412948, 47.9977308},
                                        DPoint{7.8450491, 47.9946000}};

// University building 101 in Freiburg: ca. 1611 square-meters (osmway:33903391)
constexpr std::string_view litSmallRealWorldPolygon1 =
    "\"POLYGON((7.8346338 48.0126612,7.8348921 48.0123905,7.8349457 "
    "48.0124216,7.8349855 48.0124448,7.8353244 48.0126418,7.8354091 "
    "48.0126911,7.8352246 48.0129047,7.8351623 48.012879,7.8350687 "
    "48.0128404,7.8347244 48.0126985,7.8346338 48.0126612))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaSmallRealWorldPolygon1 = 1611.0;
const DPolygon expectedSmallRealWorldPolygon1{
    {{7.8346338, 48.0126612},
     {7.8348921, 48.0123905},
     {7.8349457, 48.0124216},
     {7.8349855, 48.0124448},
     {7.8353244, 48.0126418},
     {7.8354091, 48.0126911},
     {7.8352246, 48.0129047},
     {7.8351623, 48.012879},
     {7.8350687, 48.0128404},
     {7.8347244, 48.0126985}},
};
const DPolygon expectedSmallRealWorldPolygon1WebMerc{
    {{872147.445168, 6108961.465963},
     {872176.198992, 6108916.420191},
     {872182.165717, 6108921.595367},
     {872186.596233, 6108925.455951},
     {872224.322408, 6108958.237703},
     {872233.751169, 6108966.441481},
     {872213.212723, 6109001.985728},
     {872206.277519, 6108997.709095},
     {872195.858014, 6108991.285829},
     {872157.530714, 6108967.672880}},
};

// University building 106 in Freiburg: ca. 491 square-meters (osmway:33903567)
constexpr std::string_view litSmallRealWorldPolygon2 =
    "\"POLYGON((7.8333378 48.0146547,7.8334932 48.0144793,7.833657 "
    "48.0145439,7.8336726 48.01455,7.8336875 48.0145564,7.8337433 "
    "48.0145785,7.8335879 48.0147539,7.8335143 48.0147242,7.8333378 "
    "48.0146547))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaSmallRealWorldPolygon2 = 491.0;
constexpr std::string_view litSmallRealWorldPolygon2AsMulti =
    "\"MULTIPOLYGON(((7.8333378 48.0146547,7.8334932 48.0144793,7.833657 "
    "48.0145439,7.8336726 48.01455,7.8336875 48.0145564,7.8337433 "
    "48.0145785,7.8335879 48.0147539,7.8335143 48.0147242,7.8333378 "
    "48.0146547)))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";

// The outer boundary of this polygon is a triangle between Freiburg Central
// Railway Station, Freiburg University Library and Freiburg Cathedral, ca.
// 117122 square-meters. It has a hole consisting of a smaller triangle ca.
// 15103 square-meters. Therefore the area is 117122 - 15103 = 102019 sq.-m.
constexpr std::string_view litSmallRealWorldPolygonWithHole =
    "\"POLYGON((7.8412948 47.9977308, 7.8450491 47.9946, 7.852918  47.995562, "
    "7.8412948 47.9977308),(7.847796 47.995486, 7.844982 47.995615, 7.8447057 "
    "47.9969221))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaSmallRealWorldPolygonWithHole = 102019.0;

// This example multipolygon uses the same coordinates as the one with a hole
// above. Therefore the union of them is just the first polygon with size ca.
// 117122 square meters.
constexpr std::string_view litRealWorldMultiPolygonFullyContained =
    "\"MULTIPOLYGON(((7.8412948 47.9977308, 7.8450491 47.9946, 7.852918 "
    "47.995562, 7.8412948 47.9977308)),((7.847796 47.995486, 7.844982 "
    "47.995615, 7.8447057 47.9969221)))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaRealWorldMultiPolygonFullyContained = 117122.0;

// This multipolygon contains two non-intersecting polygons (university
// buildings 101 and 106 in Freiburg), thus its size is the sum of the member
// polygons, that is ca. 1611 + 491 = 2102 square meters.
constexpr std::string_view litRealWorldMultiPolygonNonIntersecting =
    "\"MULTIPOLYGON(((7.8346338 48.0126612,7.8348921 48.0123905,7.8349457 "
    "48.0124216,7.8349855 48.0124448,7.8353244 48.0126418,7.8354091 "
    "48.0126911,7.8352246 48.0129047,7.8351623 48.012879,7.8350687 "
    "48.0128404,7.8347244 48.0126985,7.8346338 48.0126612)),((7.8333378 "
    "48.0146547,7.8334932 48.0144793,7.833657 48.0145439,7.8336726 "
    "48.01455,7.8336875 48.0145564,7.8337433 48.0145785,7.8335879 "
    "48.0147539,7.8335143 48.0147242,7.8333378 48.0146547)))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaRealWorldMultiPolygonNonIntersecting = 2102.0;

// Two polygons which intersect each other. Their sizes are ca. 117122 and 18962
// square meters, so their union must be smaller than the sum of these (which
// would be 136084 square meters): it is ca. 119319 square meters.
constexpr std::string_view litRealWorldMultiPolygonIntersecting =
    "\"MULTIPOLYGON(((7.847796 47.995486, 7.844982 47.995615,  7.844529 "
    "47.995205, 7.844933 47.994211)),((7.8412948 47.9977308, 7.8450491 "
    "47.9946, 7.852918 47.995562, 7.8412948 47.9977308)))\""
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaRealWorldMultiPolygonIntersecting = 119319.0;
const size_t numRealWorldMultiPolygonIntersecting = 2;

// Two polygons which intersect each other. This is equivalent to the one above
// but contains an additional ca. 15103 square meter hole which has to be
// considered correctly during the computation of the polygons' union for
// determining the area.
constexpr std::string_view litRealWorldMultiPolygonHoleIntersection =
    "\"MULTIPOLYGON(((7.8412948 47.9977308, 7.8450491 47.9946, 7.852918 "
    "47.995562, 7.8412948 47.9977308),(7.847796 47.995486, 7.844982 47.995615, "
    "7.8447057 47.9969221)),((7.847796 47.995486, 7.844529 47.995205, 7.844933 "
    "47.994211)))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
const double areaRealWorldMultiPolygonHoleIntersection =
    areaRealWorldMultiPolygonIntersecting - 15103.0;

const auto getAllTestLiterals = []() {
  return std::vector<std::string_view>{
      litPoint,           litPointWGS84,   litPointWebMerc,
      litLineString,      litPolygon,      litMultiPoint,
      litMultiLineString, litMultiPolygon, litCollection};
};

const auto getAllExpectedParseResults = []() {
  using enum WKTType;
  return std::vector<ParseResult>{
      {expectedPoint, POINT, CRSType::CRS84, CRSType::CRS84},
      {expectedPoint, POINT, CRSType::CRS84, CRSType::WGS84},
      {expectedPoint, POINT, CRSType::CRS84, CRSType::WEB_MERCATOR},
      {expectedLine, LINESTRING, CRSType::CRS84, CRSType::CRS84},
      {expectedPolygon, POLYGON, CRSType::CRS84, CRSType::CRS84},
      {expectedMultiPoint, MULTIPOINT, CRSType::CRS84, CRSType::CRS84},
      {expectedMultiLineString, MULTILINESTRING, CRSType::CRS84,
       CRSType::CRS84},
      {expectedMultiPolygon, MULTIPOLYGON, CRSType::CRS84, CRSType::CRS84},
      {expectedCollection, COLLECTION, CRSType::CRS84, CRSType::CRS84}};
};

constexpr std::array<uint32_t, 9> allTestLiteralNumGeometries{1, 1, 1, 1, 1,
                                                              2, 2, 2, 3};

// Test the constructor and the getters of `GeometryInfo` and that the value
// types reject out-of-range values.
TEST(GeometryInfoTest, BasicTests) {
  // Constructor and getters
  GeometryInfo g{5,
                 {{1, 1}, {2, 2}},
                 {1.5, 1.5},
                 {2},
                 SourceCrsType{util::geo::CRSType::WGS84},
                 MetricLength{900},
                 MetricArea{5}};
  ASSERT_EQ(g.getWktType().type(), 5);
  ASSERT_NEAR(g.getCentroid().centroid().getLat(), 1.5, 0.0001);
  ASSERT_NEAR(g.getCentroid().centroid().getLng(), 1.5, 0.0001);
  auto [lowerLeft, upperRight] = g.getBoundingBox().pair();
  ASSERT_NEAR(lowerLeft.getLat(), 1, 0.0001);
  ASSERT_NEAR(lowerLeft.getLng(), 1, 0.0001);
  ASSERT_NEAR(upperRight.getLat(), 2, 0.0001);
  ASSERT_NEAR(upperRight.getLng(), 2, 0.0001);
  ASSERT_EQ(g.getNumGeometries().numGeometries(), 2);
  ASSERT_NEAR(g.getMetricLength().length(), 900, 0.0001);
  ASSERT_NEAR(g.getMetricArea().area(), 5, 0.0001);
  EXPECT_THAT(g.getSourceCrsType(),
              Optional(SourceCrsType{util::geo::CRSType::WGS84}));

  // Too large wkt type value
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(120, {{1, 1}, {2, 2}}, {1.5, 1.5}, {1}, SourceCrsType{1},
                   MetricLength{1}, MetricArea{5}),
      ::testing::HasSubstr("WKT Type out of range"));

  // Too large crs type value
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(5, {{1, 1}, {2, 2}}, {1.5, 1.5}, {1}, SourceCrsType{7},
                   MetricLength{1}, MetricArea{5}),
      ::testing::HasSubstr("CRS Type out of range"));

  // Crs type value for an invalid or unsupported CRS
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(5, {{1, 1}, {2, 2}}, {1.5, 1.5}, {1}, SourceCrsType{0},
                   MetricLength{1}, MetricArea{5}),
      ::testing::HasSubstr("CRS Type indicates invalid/unsupported geometry"));

  // Wrong bounding box point ordering
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(1, {{2, 2}, {1, 1}}, {1.5, 1.5}, {1}, SourceCrsType{1},
                   MetricLength{1}, MetricArea{0}),
      ::testing::HasSubstr("Bounding box coordinates invalid"));

  // Zero geometries
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(1, {{2, 2}, {3, 3}}, {1.5, 1.5}, {0}, SourceCrsType{1},
                   MetricLength{1}, MetricArea{5}),
      ::testing::HasSubstr("Number of geometries must be strictly positive"));

  // Negative length
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(5, {{1, 1}, {2, 2}}, {1.5, 1.5}, {1}, SourceCrsType{1},
                   MetricLength{-900}, MetricArea{5}),
      ::testing::HasSubstr("Metric length must be positive"));

  // Negative area
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo(5, {{1, 1}, {2, 2}}, {1.5, 1.5}, {1}, SourceCrsType{1},
                   MetricLength{0}, MetricArea{-900}),
      ::testing::HasSubstr("Metric area must be positive"));
}

// Test that `fromWktLiteral` computes the expected `GeometryInfo` for a literal
// of each geometry type and each supported CRS, and `std::nullopt` for an
// invalid geometry type.
TEST(GeometryInfoTest, FromWktLiteral) {
  // To avoid hard-coding lengths for unit tests unrelated to actual length
  // computation, we compute the expected values.
  auto len = getLengthForTesting;
  auto area = getAreaForTesting;

  auto g = GeometryInfo::fromWktLiteral(litPoint);
  GeometryInfo exp{1,
                   {{4, 3}, {4, 3}},
                   {4, 3},
                   {1},
                   SourceCrsType{util::geo::CRSType::CRS84},
                   MetricLength{0},
                   MetricArea{0}};
  EXPECT_THAT(g, geoInfoMatcher(exp));

  auto g2 = GeometryInfo::fromWktLiteral(litLineString);
  GeometryInfo exp2{2,
                    {{2, 2}, {4, 4}},
                    {3, 3},
                    {1},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    len(litLineString),
                    MetricArea{0}};
  EXPECT_THAT(g2, geoInfoMatcher(exp2));

  auto g3 = GeometryInfo::fromWktLiteral(litPolygon);
  GeometryInfo exp3{3,
                    {{2, 2}, {4, 4}},
                    {3, 3},
                    {1},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    len(litPolygon),
                    area(litPolygon)};
  EXPECT_THAT(g3, geoInfoMatcher(exp3));

  auto g4 = GeometryInfo::fromWktLiteral(litMultiPoint);
  GeometryInfo exp4{4,
                    {{2, 2}, {4, 4}},
                    {3, 3},
                    {2},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    MetricLength{0},
                    MetricArea{0}};
  EXPECT_THAT(g4, geoInfoMatcher(exp4));

  auto g5 = GeometryInfo::fromWktLiteral(litMultiLineString);
  GeometryInfo exp5{5,
                    {{2, 2}, {8, 6}},
                    {4.436542, 3.718271},
                    {2},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    len(litMultiLineString),
                    MetricArea{0}};
  EXPECT_THAT(g5, geoInfoMatcher(exp5));

  auto g6 = GeometryInfo::fromWktLiteral(litMultiPolygon);
  GeometryInfo exp6{6,
                    {{2, 2}, {6, 8}},
                    {4.5, 4.5},
                    {2},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    len(litMultiPolygon),
                    area(litMultiPolygon)};
  EXPECT_THAT(g6, geoInfoMatcher(exp6));

  auto g7 = GeometryInfo::fromWktLiteral(litCollection);
  GeometryInfo exp7{7,
                    {{2, 2}, {6, 8}},
                    {5, 5},
                    {3},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    len(litCollection),
                    area(litCollection)};
  EXPECT_THAT(g7, geoInfoMatcher(exp7));

  auto g8 = GeometryInfo::fromWktLiteral(litInvalidType);
  EXPECT_THAT(g8, geoInfoMatcher(std::nullopt));

  auto g9 = GeometryInfo::fromWktLiteral(litPointWGS84);
  GeometryInfo exp9{1,
                    {{4, 3}, {4, 3}},
                    {4, 3},
                    {1},
                    SourceCrsType{util::geo::CRSType::WGS84},
                    MetricLength{0},
                    MetricArea{0}};
  EXPECT_THAT(g9, geoInfoMatcher(exp9));

  auto g10 = GeometryInfo::fromWktLiteral(litPointWebMerc);
  GeometryInfo exp10{1,
                     {{4, 3}, {4, 3}},
                     {4, 3},
                     {1},
                     SourceCrsType{util::geo::CRSType::WEB_MERCATOR},
                     MetricLength{0},
                     MetricArea{0}};
  EXPECT_THAT(g10, geoInfoMatcher(exp10));

  // The centroid of a Web Mercator polygon is computed in Web Mercator (the
  // center of this square is `POINT(5000000 5000000)`) and stored in CRS84.
  auto g11 = GeometryInfo::fromWktLiteral(
      "\"<http://www.opengis.net/def/crs/EPSG/0/3857> POLYGON((0 0,10000000 "
      "0,10000000 10000000,0 10000000,0 0))\"^^<http://www.opengis.net/ont/"
      "geosparql#wktLiteral>");
  ASSERT_TRUE(g11.has_value());
  EXPECT_THAT(g11.value().getCentroid(),
              centroidNear(Centroid{40.916274, 44.915764}));

  // An unsupported CRS is reported as the reason for the missing result, an
  // invalid WKT type is not.
  bool containedUnsupported = false;
  auto g12 =
      GeometryInfo::fromWktLiteral(litUnsupportedCrsIri, containedUnsupported);
  EXPECT_THAT(g12, geoInfoMatcher(std::nullopt));
  EXPECT_TRUE(containedUnsupported);

  containedUnsupported = true;
  auto g13 = GeometryInfo::fromWktLiteral(litInvalidType, containedUnsupported);
  EXPECT_THAT(g13, geoInfoMatcher(std::nullopt));
  EXPECT_FALSE(containedUnsupported);

  // For a valid literal, the flag is reset.
  containedUnsupported = true;
  auto g14 = GeometryInfo::fromWktLiteral(litPoint, containedUnsupported);
  EXPECT_TRUE(g14.has_value());
  EXPECT_FALSE(containedUnsupported);
}

// Test that `isValidWktStrict` accepts well-formed literals and rejects
// malformed ones.
TEST(GeometryInfoTest, IsValidWktStrict) {
  // All supported geometry types.
  for (auto lit :
       {litPoint, litPointWGS84, litLineString, litPolygon, litMultiPoint,
        litMultiLineString, litMultiPolygon, litCollection}) {
    EXPECT_TRUE(GeometryInfo::isValidWktStrict(lit)) << lit;
  }

  // Syntactically valid literals without a geometry: `EMPTY`, an unsupported
  // CRS, coordinates out of range.
  for (auto lit : {litLineStringEmpty, litPointEmpty, litUnsupportedCrsIri,
                   litCoordOutOfRange}) {
    EXPECT_TRUE(GeometryInfo::isValidWktStrict(lit)) << lit;
    EXPECT_EQ(GeometryInfo::fromWktLiteral(lit), std::nullopt) << lit;
  }

  // Malformed literals.
  for (auto lit : {litInvalidType, litInvalidBrackets, litInvalidNumCoords,
                   litInvalidCoord, litInvalidCrsIri}) {
    EXPECT_FALSE(GeometryInfo::isValidWktStrict(lit)) << lit;
  }

  // Edge cases from https://github.com/ad-freiburg/util/issues/20 and
  // https://github.com/ad-freiburg/util/pull/21: signed and exponent notation
  // and nested collections are valid, degenerate geometries, trailing garbage,
  // a missing closing bracket and a malformed number are not.
  auto wkt = [](std::string_view s) {
    return absl::StrCat(
        "\"", s, "\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
  };
  for (auto s :
       {"POINT(1e3 2)", "POINT(1.5e-3 2)", "POINT(+1 -2)",
        "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 2)),POINT(3 4))"}) {
    EXPECT_TRUE(GeometryInfo::isValidWktStrict(wkt(s))) << s;
  }
  for (auto s : {"POINT(1 2, 3 4)", "POINT(1 2 foo)", "LINESTRING(1 2)",
                 "MULTILINESTRING((1 1, 2 2), (3 3))", "POINT(1.1.1)",
                 "GEOMETRYCOLLECTION(POINT(1 1)"}) {
    EXPECT_FALSE(GeometryInfo::isValidWktStrict(wkt(s))) << s;
  }

  // All geometry computations use the strict mode, so they don't skip the
  // invalid coordinate (as the lenient mode would), but yield no result.
  EXPECT_EQ(GeometryInfo::getNumGeometries(litInvalidCoord), std::nullopt);
  EXPECT_EQ(GeometryInfo::fromWktLiteral(litInvalidCoord), std::nullopt);
  EXPECT_EQ(GeometryInfo::getBoundingBox(litInvalidCoord), std::nullopt);
}

// Test that `fromGeoPoint` yields the `GeometryInfo` of a point.
TEST(GeometryInfoTest, FromGeoPoint) {
  GeoPoint p{1.234, 5.678};
  auto g = GeometryInfo::fromGeoPoint(p);
  GeometryInfo exp{1,
                   {p, p},
                   Centroid{p},
                   {1},
                   SourceCrsType{util::geo::CRSType::CRS84},
                   MetricLength{0},
                   MetricArea{0}};
  EXPECT_THAT(g, geoInfoMatcher(exp));

  GeoPoint p2{0, 0};
  auto g2 = GeometryInfo::fromGeoPoint(p2);
  GeometryInfo exp2{1,
                    {p2, p2},
                    Centroid{p2},
                    {1},
                    SourceCrsType{util::geo::CRSType::CRS84},
                    MetricLength{0},
                    MetricArea{0}};
  EXPECT_THAT(g2, geoInfoMatcher(exp2));
}

// Test that `getRequestedInfo` on a `GeometryInfo` instance returns the values
// of the respective getters.
TEST(GeometryInfoTest, RequestedInfoInstance) {
  for (auto lit : getAllTestLiterals()) {
    auto gi = GeometryInfo::fromWktLiteral(lit);
    ASSERT_TRUE(gi.has_value());
    EXPECT_THAT(gi.value(), requestedInfoMatches<GeometryInfo>(gi.value()));
  }
}

// Test that `getRequestedInfo` on a WKT literal returns the respective parts of
// the full `GeometryInfo` of the literal.
TEST(GeometryInfoTest, RequestedInfoLiteral) {
  for (auto lit : getAllTestLiterals()) {
    auto gi = GeometryInfo::fromWktLiteral(lit);
    ASSERT_TRUE(gi.has_value());
    EXPECT_THAT(lit, requestedInfoMatches<std::string_view>(gi.value()));
  }
}

// Test the WKT representation of a `BoundingBox` and a `Centroid`, in CRS84
// and projected to another CRS.
TEST(GeometryInfoTest, BoundingBoxAndCentroidAsWKT) {
  BoundingBox bb1{{0, 0}, {1, 1}};
  ASSERT_EQ(bb1.asWkt(), "POLYGON((0 0,1 0,1 1,0 1,0 0))");
  BoundingBox bb2{{0, 0}, {0, 0}};
  ASSERT_EQ(bb2.asWkt(), "POLYGON((0 0,0 0,0 0,0 0,0 0))");
  auto bb3 = GeometryInfo::getBoundingBox(
      "\"LINESTRING(2 4,8 8)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
  ASSERT_TRUE(bb3.has_value());
  EXPECT_EQ(bb3.value().asWkt(), "POLYGON((2 4,8 4,8 8,2 8,2 4))");

  // Projected to another CRS (with its IRI, swapped axes for WGS84).
  using util::geo::CRSType;
  EXPECT_EQ(bb3.value().asWkt(SourceCrsType{CRSType::WGS84}),
            "<http://www.opengis.net/def/crs/EPSG/0/4326> "
            "POLYGON((4 2,4 8,8 8,8 2,4 2))");
  EXPECT_EQ(bb1.asWkt(SourceCrsType{CRSType::CRS84}),
            "POLYGON((0 0,1 0,1 1,0 1,0 0))");
  Centroid centroid{2, 1};
  EXPECT_EQ(centroid.asWkt(SourceCrsType{CRSType::CRS84}), "POINT(1 2)");
  EXPECT_EQ(centroid.asWkt(SourceCrsType{CRSType::WEB_MERCATOR}),
            "<http://www.opengis.net/def/crs/EPSG/0/3857> "
            "POINT(111319.490793 222684.208506)");
}

// Test that the bounding coordinates of a `BoundingBox` are returned in the
// requested CRS.
TEST(GeometryInfoTest, BoundingBoxGetBoundingCoordinate) {
  using enum ad_utility::BoundingCoordinate;
  using util::geo::CRSType;

  // Check all four bounding coordinates of `box` in the given `crs`.
  auto expectCoordinates = [](const BoundingBox& box, CRSType crs, double minX,
                              double minY, double maxX, double maxY,
                              ad_utility::source_location l =
                                  AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    SourceCrsType crsType{crs};
    EXPECT_NEAR(box.getBoundingCoordinate<MIN_X>(crsType), minX, 0.0001);
    EXPECT_NEAR(box.getBoundingCoordinate<MIN_Y>(crsType), minY, 0.0001);
    EXPECT_NEAR(box.getBoundingCoordinate<MAX_X>(crsType), maxX, 0.0001);
    EXPECT_NEAR(box.getBoundingCoordinate<MAX_Y>(crsType), maxY, 0.0001);
  };

  // Two bounding boxes, given by (latitude, longitude) of their corners.
  BoundingBox bb1{{2, 1}, {4, 3}};
  BoundingBox bb2{{-20, -5}, {-4, -3}};

  // In CRS84, X is the longitude.
  expectCoordinates(bb1, CRSType::CRS84, 1, 2, 3, 4);
  expectCoordinates(bb2, CRSType::CRS84, -5, -20, -3, -4);

  // In WGS84, X is the latitude.
  expectCoordinates(bb1, CRSType::WGS84, 2, 1, 4, 3);
  expectCoordinates(bb2, CRSType::WGS84, -20, -5, -4, -3);

  // In Web Mercator, the coordinates are in meters.
  expectCoordinates(bb1, CRSType::WEB_MERCATOR, 111319.49079, 222684.20851,
                    333958.47238, 445640.10966);

  // An unsupported CRS yields NaN.
  SourceCrsType unsupported{CRSType::UNSUPPORTED};
  EXPECT_TRUE(std::isnan(bb1.getBoundingCoordinate<MIN_X>(unsupported)));
  EXPECT_TRUE(std::isnan(bb1.getBoundingCoordinate<MIN_Y>(unsupported)));
  EXPECT_TRUE(std::isnan(bb1.getBoundingCoordinate<MAX_X>(unsupported)));
  EXPECT_TRUE(std::isnan(bb1.getBoundingCoordinate<MAX_Y>(unsupported)));
}

// Test the IRI of each `GeometryType`.
TEST(GeometryInfoTest, GeometryTypeAsIri) {
  EXPECT_THAT(GeometryType{1}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#Point")));
  EXPECT_THAT(GeometryType{2}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#LineString")));
  EXPECT_THAT(GeometryType{3}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#Polygon")));
  EXPECT_THAT(GeometryType{4}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#MultiPoint")));
  EXPECT_THAT(GeometryType{5}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#MultiLineString")));
  EXPECT_THAT(GeometryType{6}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#MultiPolygon")));
  EXPECT_THAT(GeometryType{7}.asIri(),
              Optional(Eq("http://www.opengis.net/ont/sf#GeometryCollection")));
  EXPECT_EQ(GeometryType{8}.asIri(), std::nullopt);
}

// ____________________________________________________________________________
TEST(GeometryInfoTest, CrsTypeAsIri) {
  EXPECT_EQ(SourceCrsType{util::geo::CRSType::UNSUPPORTED}.asIri(),
            std::nullopt);
  EXPECT_EQ(SourceCrsType{util::geo::CRSType::CRS84}.asIri(),
            "http://www.opengis.net/def/crs/OGC/1.3/CRS84");
  EXPECT_EQ(SourceCrsType{util::geo::CRSType::WGS84}.asIri(),
            "http://www.opengis.net/def/crs/EPSG/0/4326");
  EXPECT_EQ(SourceCrsType{util::geo::CRSType::WEB_MERCATOR}.asIri(),
            "http://www.opengis.net/def/crs/EPSG/0/3857");
  EXPECT_EQ(SourceCrsType{4}.asIri(), std::nullopt);
}

// ____________________________________________________________________________
TEST(GeometryInfoTest, GetSourceCrsTypeFromWkt) {
  EXPECT_EQ(GeometryInfo::getSourceCrsType(litUnsupportedCrsIri), std::nullopt);
  EXPECT_EQ(GeometryInfo::getSourceCrsType(litPoint),
            SourceCrsType{util::geo::CRSType::CRS84});
  EXPECT_EQ(GeometryInfo::getSourceCrsType(litPointWGS84),
            SourceCrsType{util::geo::CRSType::WGS84});
  EXPECT_EQ(GeometryInfo::getSourceCrsType(litPointWebMerc),
            SourceCrsType{util::geo::CRSType::WEB_MERCATOR});
}

namespace {
constexpr std::string_view example = "Example";
}

// Test the helper functions of `GeometryInfoHelpersImpl.h` (point conversion,
// parsing, centroid, bounding box, IRIs, length and area, `getWithSourceCrs`).
TEST(GeometryInfoTest, GeometryInfoHelpers) {
  using namespace ad_utility::detail;
  Point<double> p{50, 60};
  auto g = utilPointToGeoPoint(p);
  EXPECT_NEAR(g.getLng(), p.getX(), 0.0001);
  EXPECT_NEAR(g.getLat(), p.getY(), 0.0001);

  auto p2 = geoPointToUtilPoint(g);
  EXPECT_NEAR(g.getLng(), p2.getX(), 0.0001);
  EXPECT_NEAR(g.getLat(), p2.getY(), 0.0001);

  // Test projection to WGS84 (swapped coordinates).
  auto p3 = geoPointToUtilPoint(g, CRSType::WGS84);
  EXPECT_NEAR(g.getLng(), p3.getY(), 0.0001);
  EXPECT_NEAR(g.getLat(), p3.getX(), 0.0001);

  EXPECT_EQ(removeDatatype(litPoint), "POINT(3 4)");

  auto parseRes1 = parseWkt(litPoint);
  EXPECT_THAT(parseRes1, parseResultNear(ParseResult{expectedPoint, POINT,
                                                     defaultCrs, defaultCrs}));
  ASSERT_TRUE(parseRes1.parsedWkt_.has_value());
  auto parsed1 = parseRes1.parsedWkt_.value();

  auto centroid1 = centroidAsGeoPoint(parsed1, parseRes1.sourceCrs_);
  Centroid centroidExp1{{4, 3}};
  EXPECT_THAT(centroid1, centroidNear(centroidExp1));

  auto bb1 = boundingBoxAsGeoPoints(parsed1);
  BoundingBox bbExp1{{4, 3}, {4, 3}};
  EXPECT_THAT(bb1, boundingBoxNear(bbExp1));

  auto bb1Wkt =
      boundingBoxAsWkt(bb1.value().lowerLeft(), bb1.value().upperRight());
  EXPECT_EQ(bb1Wkt, "POLYGON((3 4,3 4,3 4,3 4,3 4))");

  EXPECT_EQ(addSfPrefix<example>(), "http://www.opengis.net/ont/sf#Example");
  EXPECT_EQ(wktTypeToIri(0), std::nullopt);
  EXPECT_EQ(wktTypeToIri(8), std::nullopt);
  EXPECT_THAT(wktTypeToIri(1),
              Optional(Eq("http://www.opengis.net/ont/sf#Point")));

  EXPECT_EQ(countChildGeometries(parsed1), 1);

  EXPECT_EQ(computeMetricLength(parsed1).length(), 0);
  auto parseRes2 = parseWkt(litShortRealWorldLine);
  EXPECT_THAT(parseRes2,
              parseResultNear(ParseResult{expectLitShortRealWorldLine,
                                          LINESTRING, defaultCrs, defaultCrs}));
  ASSERT_TRUE(parseRes2.parsedWkt_.has_value());
  auto parsed2 = parseRes2.parsedWkt_.value();
  EXPECT_NEAR(computeMetricLength(parsed2).length(), 446.363, 1);
  EXPECT_EQ(GeometryInfo::getMetricLength(litInvalidType), std::nullopt);

  EXPECT_EQ(computeMetricArea(ParsedWkt{DPoint{4, 5}}), 0);
  EXPECT_EQ(computeMetricArea(ParsedWkt{DLine{DPoint{1, 2}, DPoint{3, 4}}}), 0);

  // Test literals with a CRS IRI.
  auto parseRes3 = parseWkt(litPointWGS84);
  EXPECT_THAT(parseRes3,
              parseResultNear(ParseResult{expectedPoint, POINT, defaultCrs,
                                          CRSType::WGS84}));

  auto parseRes4 = parseWkt(litPointWebMerc);
  EXPECT_THAT(parseRes4,
              parseResultNear(ParseResult{expectedPoint, POINT, defaultCrs,
                                          CRSType::WEB_MERCATOR}));

  // Test a literal with an unsupported CRS IRI.
  auto parseRes5 = parseWkt(litUnsupportedCrsIri);
  EXPECT_THAT(parseRes5, parseResultNear(ParseResult{
                             std::nullopt, WKTType::NONE, CRSType::UNSUPPORTED,
                             CRSType::UNSUPPORTED, true}));

  // A malformed CRS IRI makes the whole literal invalid, which does not count
  // as an unsupported CRS.
  auto parseRes6 = parseWkt(litInvalidCrsIri);
  EXPECT_THAT(parseRes6, parseResultNear(ParseResult{
                             std::nullopt, WKTType::NONE, CRSType::UNSUPPORTED,
                             CRSType::UNSUPPORTED, false}));

  // Test empty geometries, which lead to a `std::runtime_error`. In
  // particular, `POINT EMPTY` must not yield a point with sentinel
  // coordinates.
  for (auto lit : {emptyLitLineString, litLineStringEmpty, litPointEmpty}) {
    EXPECT_THAT(parseWkt(lit), parseResultNear(ParseResult{
                                   std::nullopt, WKTType::NONE,
                                   CRSType::UNSUPPORTED, CRSType::UNSUPPORTED}))
        << lit;
  }

  // Test `getWithSourceCrs`.
  EXPECT_THAT(
      getWithSourceCrs<Centroid>(centroidExp1, SourceCrsType{CRSType::CRS84}),
      withSourceCrsNear<Centroid>(WithSourceCrs<Centroid>{
          centroidExp1, SourceCrsType{CRSType::CRS84}}));
  EXPECT_THAT(
      getWithSourceCrs<BoundingBox>(bbExp1, SourceCrsType{CRSType::CRS84}),
      withSourceCrsNear<BoundingBox>(
          WithSourceCrs<BoundingBox>{bbExp1, SourceCrsType{CRSType::CRS84}}));
  // No CRS type given.
  EXPECT_FALSE(getWithSourceCrs<Centroid>(centroidExp1, std::nullopt));
  EXPECT_FALSE(getWithSourceCrs<BoundingBox>(bbExp1, std::nullopt));
  // No `Centroid`/`BoundingBox` given.
  EXPECT_FALSE(
      getWithSourceCrs<Centroid>(std::nullopt, SourceCrsType{CRSType::CRS84}));
  EXPECT_FALSE(getWithSourceCrs<BoundingBox>(std::nullopt,
                                             SourceCrsType{CRSType::CRS84}));

  // Test `getWithSourceCrsFromWkt`.
  EXPECT_THAT(getWithSourceCrsFromWkt<Centroid>(litPoint),
              withSourceCrsNear<Centroid>(WithSourceCrs<Centroid>{
                  centroidExp1, SourceCrsType{CRSType::CRS84}}));
  EXPECT_THAT(getWithSourceCrsFromWkt<BoundingBox>(litPoint),
              withSourceCrsNear<BoundingBox>(WithSourceCrs<BoundingBox>{
                  bbExp1, SourceCrsType{CRSType::CRS84}}));
  EXPECT_FALSE(getWithSourceCrsFromWkt<Centroid>(litInvalidType));
  EXPECT_FALSE(getWithSourceCrsFromWkt<BoundingBox>(litInvalidCrsIri));
}

// ____________________________________________________________________________
TEST(GeometryInfoTest, MetricLength) {
  MetricLength m1{5};
  EXPECT_EQ(m1.length(), 5);

  AD_EXPECT_THROW_WITH_MESSAGE(
      MetricLength{-500},
      ::testing::HasSubstr("Metric length must be positive"));
}

// Test the metric area of polygons.
TEST(GeometryInfoTest, ComputeMetricAreaPolygon) {
  using namespace ad_utility::detail;
  using Poly = Polygon<CoordType>;

  EXPECT_THAT(litSmallRealWorldPolygon1,
              metricAreaOfWktNear<Poly>(areaSmallRealWorldPolygon1));
  EXPECT_THAT(litSmallRealWorldPolygon2,
              metricAreaOfWktNear<Poly>(areaSmallRealWorldPolygon2));
  EXPECT_THAT(litSmallRealWorldPolygonWithHole,
              metricAreaOfWktNear<Poly>(areaSmallRealWorldPolygonWithHole));
}

// Test the metric area of multipolygons.
TEST(GeometryInfoTest, ComputeMetricAreaMultipolygon) {
  using namespace ad_utility::detail;
  using MultiP = MultiPolygon<CoordType>;

  EXPECT_THAT(
      litRealWorldMultiPolygonFullyContained,
      metricAreaOfWktNear<MultiP>(areaRealWorldMultiPolygonFullyContained));
  EXPECT_THAT(
      litRealWorldMultiPolygonNonIntersecting,
      metricAreaOfWktNear<MultiP>(areaRealWorldMultiPolygonNonIntersecting));
  EXPECT_THAT(
      litRealWorldMultiPolygonIntersecting,
      metricAreaOfWktNear<MultiP>(areaRealWorldMultiPolygonIntersecting));
  EXPECT_THAT(
      litRealWorldMultiPolygonHoleIntersection,
      metricAreaOfWktNear<MultiP>(areaRealWorldMultiPolygonHoleIntersection));

  // Edge case: empty multipolygon
  EXPECT_EQ(computeMetricArea(MultiP{}), 0);

  // Edge case: multipolygon with only one member
  EXPECT_THAT(litSmallRealWorldPolygon2AsMulti,
              metricAreaOfWktNear<MultiP>(areaSmallRealWorldPolygon2));
}

// Test the metric area of geometry collections.
TEST(GeometryInfoTest, ComputeMetricAreaCollection) {
  using namespace ad_utility::detail;
  using Coll = Collection<CoordType>;

  // Join two polygons and a line (no area) to a geometry collection literal
  auto collection1 = absl::StrCat(
      "GEOMETRYCOLLECTION(", removeDatatype(litSmallRealWorldPolygon1), ", ",
      removeDatatype(litLineString), ", ",
      removeDatatype(litSmallRealWorldPolygon2), ")");
  const double expectedCollection1 =
      areaSmallRealWorldPolygon1 + areaSmallRealWorldPolygon2;
  EXPECT_THAT(addDatatype(collection1),
              metricAreaOfWktNear<Coll>(expectedCollection1, 2));

  // Collection with only one member (polygon)
  auto collection2 = absl::StrCat(
      "GEOMETRYCOLLECTION(", removeDatatype(litSmallRealWorldPolygon1), ")");
  EXPECT_THAT(addDatatype(collection2),
              metricAreaOfWktNear<Coll>(areaSmallRealWorldPolygon1, 1));

  // Collection with only one member (non-polygon)
  auto collection3 =
      absl::StrCat("GEOMETRYCOLLECTION(", removeDatatype(litLineString), ")");
  EXPECT_THAT(addDatatype(collection3), metricAreaOfWktNear<Coll>(0, 0));

  // Collection containing a multipolygon and a point to be ignored
  auto collection4 =
      absl::StrCat("GEOMETRYCOLLECTION(",
                   removeDatatype(litRealWorldMultiPolygonIntersecting),
                   ", POINT(1.0 2.0))");
  EXPECT_THAT(addDatatype(collection4),
              metricAreaOfWktNear<Coll>(areaRealWorldMultiPolygonIntersecting,
                                        numRealWorldMultiPolygonIntersecting));

  // Collection containing a nested collection and a further point
  auto collection5 =
      absl::StrCat("GEOMETRYCOLLECTION(POINT(3 4),", collection4, ")");
  EXPECT_THAT(addDatatype(collection5),
              metricAreaOfWktNear<Coll>(areaRealWorldMultiPolygonIntersecting,
                                        numRealWorldMultiPolygonIntersecting));

  // The same case of a nested collection but the collection is not flattened
  // during parsing
  {
    Coll inner = getGeometryOfTypeOrThrow<Coll>(addDatatype(collection4));
    Coll outer{DAnyGeometry{DPoint{3, 4}}, DAnyGeometry{inner}};
    auto expected = areaRealWorldMultiPolygonIntersecting;
    EXPECT_NEAR(computeMetricArea(outer), expected, 0.01 * expected);
  }
}

// ____________________________________________________________________________
TEST(GeometryInfoTest, MetricArea) {
  MetricArea a1{500};
  EXPECT_EQ(a1.area(), 500);

  AD_EXPECT_THROW_WITH_MESSAGE(
      MetricArea{-1}, ::testing::HasSubstr("Metric area must be positive"));
}

// Test that no geometry information except for the geometry type can be
// computed for invalid literals.
TEST(GeometryInfoTest, InvalidLiteralAdHocCompuation) {
  EXPECT_THAT(litInvalidType, isInvalidWktLiteral());
  EXPECT_THAT(litInvalidBrackets, isInvalidWktLiteral(true));
  EXPECT_THAT(litInvalidNumCoords, isInvalidWktLiteral(true));
}

// Test that a literal with coordinates out of range is invalid, but its
// geometry type and number of geometries can be computed.
TEST(GeometryInfoTest, CoordinateOutOfRangeDoesNotThrow) {
  EXPECT_THAT(litCoordOutOfRange, isInvalidWktLiteral(true, true));
  EXPECT_THAT(GeometryInfo::getWktType(litCoordOutOfRange),
              Optional(GeometryType{2}));
  EXPECT_THAT(GeometryInfo::getRequestedInfo<GeometryType>(litCoordOutOfRange),
              Optional(GeometryType{2}));
  EXPECT_EQ(GeometryInfo::getRequestedInfo<NumGeometries>(litCoordOutOfRange),
            NumGeometries{1});
}

// Test that projecting a bounding box to web mercator and back yields the
// original bounding box.
TEST(GeometryInfoTest, WebMercProjection) {
  util::geo::DBox b1{{1, 2}, {3, 4}};
  auto b1WebMerc = boxToWebMerc(b1);
  auto result1 =
      ad_utility::detail::projectInt32WebMercToDoubleLatLng(b1WebMerc);
  EXPECT_THAT(result1, utilBoxNear(b1));
}

// Test that the padded bounding box of a `GeometryInfo` in web mercator
// contains the original bounding box (before rounding to `GeoPoint`s), also at
// the 180th meridian and at the poles.
TEST(GeometryInfoTest, PaddedBoundingBoxToInt32WebMerc) {
  auto check = [](DPoint lowerLeft, DPoint upperRight) {
    auto padded = ad_utility::detail::paddedBoundingBoxToInt32WebMerc(
        BoundingBox{GeoPoint{lowerLeft.getY(), lowerLeft.getX()},
                    GeoPoint{upperRight.getY(), upperRight.getX()}});
    auto lowerLeftWebMerc = latLngToWebMerc(lowerLeft);
    auto upperRightWebMerc = latLngToWebMerc(upperRight);
    EXPECT_LE(padded.getLowerLeft().getX(), lowerLeftWebMerc.getX() * PREC);
    EXPECT_LE(padded.getLowerLeft().getY(), lowerLeftWebMerc.getY() * PREC);
    EXPECT_GE(padded.getUpperRight().getX(), upperRightWebMerc.getX() * PREC);
    EXPECT_GE(padded.getUpperRight().getY(), upperRightWebMerc.getY() * PREC);
  };

  // A box in Freiburg with coordinates that are not exact `GeoPoint`s.
  check({7.8350512, 48.0126734}, {7.8529871, 48.0155729});

  // Boxes that touch the 180th meridian on either side and the poles.
  check({179, 0}, {180, 1});
  check({-180, -1}, {-179, 0});
  check({0, -90}, {1, -89});
  check({0, 89}, {1, 90});
}

// Test the number of geometries of each test literal, computed from the
// literal and from its `GeometryInfo`.
TEST(GeometryInfoTest, NumGeometries) {
  const auto testLiterals = getAllTestLiterals();
  ASSERT_EQ(testLiterals.size(), allTestLiteralNumGeometries.size());

  for (size_t i = 0; i < testLiterals.size(); ++i) {
    const auto& lit = testLiterals[i];
    NumGeometries expected{allTestLiteralNumGeometries[i]};

    EXPECT_EQ(GeometryInfo::getNumGeometries(lit), expected);

    EXPECT_THAT(
        GeometryInfo::fromWktLiteral(lit),
        Optional(Property(&GeometryInfo::getNumGeometries, Eq(expected))));
  }
}

// Test that the `AnyGeometryMember` enum corresponds to the geometry type
// identifiers used by `libspatialjoin`.
TEST(GeometryInfoTest, AnyGeometryMember) {
  using namespace util::geo;
  using enum AnyGeometryMember;

  EXPECT_THAT(DAnyGeometry{DPoint{}}, anyGeometryMemberIs(POINT));
  EXPECT_THAT(DAnyGeometry{DLine{}}, anyGeometryMemberIs(LINE));
  EXPECT_THAT(DAnyGeometry{DPolygon{}}, anyGeometryMemberIs(POLYGON));
  EXPECT_THAT(DAnyGeometry{DMultiLine{}}, anyGeometryMemberIs(MULTILINE));
  EXPECT_THAT(DAnyGeometry{DMultiPolygon{}}, anyGeometryMemberIs(MULTIPOLYGON));
  EXPECT_THAT(DAnyGeometry{DMultiPoint{}}, anyGeometryMemberIs(MULTIPOINT));
  EXPECT_THAT(DAnyGeometry{DCollection{}}, anyGeometryMemberIs(COLLECTION));
}

// Test `computeMetricLength` on a geometry collection that contains one
// geometry of every supported geometry type.
TEST(GeometryInfoTest, ComputeMetricLengthCollectionAnyGeom) {
  using namespace ad_utility::detail;

  double expected = 0.0;
  DCollection collection;

  for (const auto& lit : getAllTestLiterals()) {
    expected += getLengthForTesting(lit).length();

    auto parsed = parseWkt(lit);
    ASSERT_TRUE(parsed.parsedWkt_.has_value());
    std::visit(
        [&](const auto& value) -> void {
          collection.push_back(AnyGeometry<CoordType>{value});
        },
        parsed.parsedWkt_.value());
  }

  MetricLength result{computeMetricLength(collection)};
  EXPECT_THAT(result, metricLengthNear(MetricLength{expected}));
}

// _____________________________________________________________________________
TEST(GeometryInfoTest, SizeOfAndAlignmentBytes) {
  // These assertions check that we are not wasting space with alignment bytes
  // when serializing `GeometryInfo` objects.
  static_assert(sizeof(EncodedBoundingBox) == 16);
  static_assert(sizeof(GeometryType) == 1);
  static_assert(sizeof(MetricLength) == sizeof(double));
  static_assert(sizeof(NumGeometries) == 4);
  static_assert(sizeof(SourceCrsType) == 2);
  static_assert(sizeof(MetricArea) == sizeof(double));
  static_assert(sizeof(SerializationType) == 1);

  using EncodedCentroid = uint64_t;
  using WktType = uint8_t;
  using EncodedGeometryStoreId = uint64_t;
  static_assert(sizeof(GeometryInfo) ==
                sizeof(EncodedCentroid) + sizeof(EncodedBoundingBox) +
                    sizeof(NumGeometries) + sizeof(SourceCrsType) +
                    sizeof(SerializationType) + sizeof(WktType) +
                    sizeof(MetricLength) + sizeof(MetricArea) +
                    sizeof(EncodedGeometryStoreId));
}

// Test that the largest WKT type and a centroid with all
// `GeoPoint::numDataBits` set (the corner `POINT(180 90)`) do not overlap, also
// with the 64-bit points of the split layout.
TEST(GeometryInfoTest, LargestWktTypeAndCentroid) {
  GeometryInfo g{7,
                 {{-90, -180}, {90, 180}},
                 {90, 180},
                 {1},
                 SourceCrsType{util::geo::CRSType::WGS84},
                 MetricLength{0},
                 MetricArea{0}};
  EXPECT_EQ(g.getWktType().type(), 7);
  EXPECT_DOUBLE_EQ(g.getCentroid().centroid().getLat(), 90);
  EXPECT_DOUBLE_EQ(g.getCentroid().centroid().getLng(), 180);
  auto upperRight = g.getBoundingBox().pair().second;
  EXPECT_DOUBLE_EQ(upperRight.getLat(), 90);
  EXPECT_DOUBLE_EQ(upperRight.getLng(), 180);
}

// Test that `fromSerialized` rejects a version outside the loadable range and a
// record of the wrong size.
TEST(GeometryInfoTest, FromSerializedInvalidInput) {
  std::array<uint8_t, sizeof(GeometryInfo)> bytes{};
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo::fromSerialized(bytes,
                                   MIN_LOADABLE_GEOMETRY_INFO_VERSION - 1),
      ::testing::HasSubstr("isLoadableGeometryInfoVersion"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo::fromSerialized(bytes, GEOMETRY_INFO_VERSION + 1),
      ::testing::HasSubstr("isLoadableGeometryInfoVersion"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GeometryInfo::fromSerialized(ql::span<const uint8_t>{bytes}.first(1),
                                   GEOMETRY_INFO_VERSION),
      ::testing::HasSubstr("geometryInfoSize"));
}

// Test that the ID in the geometry store is set and returned, and that the
// largest `uint64_t` is rejected (it cannot be stored as `id + 1`).
TEST(GeometryInfoTest, GeometryStoreId) {
  // A record of zeros has no ID.
  std::array<uint8_t, sizeof(GeometryInfo)> bytes{};
  auto info = GeometryInfo::fromSerialized(bytes, GEOMETRY_INFO_VERSION);
  EXPECT_EQ(info.getGeometryStoreId(), std::nullopt);

  // The smallest and the largest valid ID.
  info.setGeometryStoreId(0);
  EXPECT_EQ(info.getGeometryStoreId(), GeometryStoreId{0});
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  info.setGeometryStoreId(max - 1);
  EXPECT_EQ(info.getGeometryStoreId(), GeometryStoreId{max - 1});

  // The largest `uint64_t` is rejected.
  AD_EXPECT_THROW_WITH_MESSAGE(info.setGeometryStoreId(max),
                               ::testing::HasSubstr("max"));

  // The ID is also the requested info `GeometryStoreId`, which a WKT literal
  // without a `GeometryInfo` does not have.
  EXPECT_EQ(info.getRequestedInfo<GeometryStoreId>(), GeometryStoreId{max - 1});
  info = GeometryInfo::fromSerialized(bytes, GEOMETRY_INFO_VERSION);
  EXPECT_EQ(info.getRequestedInfo<GeometryStoreId>(), std::nullopt);
  EXPECT_EQ(GeometryInfo::getRequestedInfo<GeometryStoreId>("POINT(1 2)"),
            std::nullopt);
}

// Test that the WKT type and the centroid of a record of the versions 5, 6, and
// 7 are read correctly with the legacy layout. With the split layout, the
// centroid is read wrongly, which this test only documents.
TEST(GeometryInfoTest, FromSerializedBeforeVersion8) {
  // A record for `POINT(0 0)`: the WKT type 1 (point) is in the upper 4 bits of
  // the centroid. Both coordinates of the centroid are quantized to 2^29 (the
  // middle of their 30-bit range) and interleaved (Z-order) to the bits 59 and
  // 58.
  ASSERT_EQ(GeoPoint::encoding(), GeoPointEncodingEnum::ZOrder);
  const uint64_t typeAndCentroid = (uint64_t{1} << 60) | (uint64_t{0b11} << 58);
  for (uint64_t version : {5, 6, 7}) {
    std::vector<uint8_t> bytes(geometryInfoSize(version));
    std::memcpy(bytes.data() + 16, &typeAndCentroid, sizeof(typeAndCentroid));
    auto info = GeometryInfo::fromSerialized(bytes, version);
    EXPECT_EQ(info.getWktType().type(), 1);
    auto centroid = info.getCentroid().centroid();
    if constexpr (GeoPoint::numDataBits == 60) {
      EXPECT_NEAR(centroid.getLat(), 0, 1e-6);
      EXPECT_NEAR(centroid.getLng(), 0, 1e-6);
    } else {
      // TODO<pas-kes> With the split layout, the 60-bit points of these
      // versions are not converted (see `GeometryInfo::fromSerialized`), so
      // both coordinates are read as 2^29 of 32 bits, an eighth of their range.
      // Expect `POINT(0 0)` here, too, once the points are converted.
      EXPECT_NEAR(centroid.getLat(), -67.5, 1e-6);
      EXPECT_NEAR(centroid.getLng(), -135, 1e-6);
    }
  }
}

// _____________________________________________________________________________
TEST(GeometryInfoTest, ParseGeoPointOrWktVisitor) {
  using namespace ad_utility::detail;
  auto fromSV = [](std::string_view lit) {
    return GeoPointOrWkt{std::string{lit}};
  };

  // Test for `GeoPoint`.
  EXPECT_THAT(parseGeoPointOrWkt(GeoPoint{1, 2}),
              parseResultNear(
                  ParseResult{DPoint(2, 1), POINT, defaultCrs, defaultCrs}));

  // Explicit test for a real-world WKT string.
  EXPECT_THAT(parseGeoPointOrWkt(std::string{litSmallRealWorldPolygon1}),
              parseResultNear(ParseResult{expectedSmallRealWorldPolygon1,
                                          POLYGON, defaultCrs, defaultCrs}));

  // Tests for other geometry types (WKT strings).
  auto literals = getAllTestLiterals();
  auto geometries = getAllExpectedParseResults();
  ASSERT_EQ(literals.size(), geometries.size());

  for (size_t i = 0; i < literals.size(); ++i) {
    EXPECT_THAT(parseGeoPointOrWkt(fromSV(literals[i])),
                parseResultNear(geometries[i]));
  }
}

// _____________________________________________________________________________
TEST(GeometryInfoTest, UtilGeomToWktVisitor) {
  using namespace ad_utility::detail;

  auto literals = getAllTestLiterals();
  auto geometries = getAllExpectedParseResults();
  ASSERT_EQ(literals.size(), geometries.size());

  for (size_t i = 0; i < literals.size(); ++i) {
    auto parsedWkt = geometries[i].parsedWkt_;
    auto sourceCrs = geometries[i].sourceCrs_;
    auto expected = removeDatatype(literals[i]);
    ASSERT_TRUE(parsedWkt.has_value());

    // Test with `ParsedWKT` input.
    EXPECT_EQ(utilGeomToWkt(parsedWkt.value(), sourceCrs), expected);

    // Test with optional input.
    EXPECT_EQ(utilGeomToWkt(parsedWkt, sourceCrs), expected);

    // Test with individual geometry type as input.
    std::visit(
        [&](const auto& geom) -> void {
          EXPECT_EQ(utilGeomToWkt(geom, sourceCrs), expected);
          EXPECT_EQ(utilGeomToWkt(DAnyGeometry{geom}, sourceCrs), expected);
        },
        parsedWkt.value());
  }
}

// _____________________________________________________________________________
TEST(GeometryInfoTest, GeometryN) {
  using namespace ad_utility::detail;

  using s = std::string;
  std::vector<ExpectedGeometryN> expected{
      // Single geometries, valid index.
      {1, s{litPoint}, {expectedPoint}},
      {1, s{litLineString}, {expectedLine}},
      {1, s{litPolygon}, {expectedPolygon}},
      // Single geometries, invalid index.
      {2, s{litPoint}, std::nullopt},
      {2, s{litLineString}, std::nullopt},
      {2, s{litPolygon}, std::nullopt},
      // Collection geometries, valid index.
      {1, s{litMultiPoint}, {expectedMultiPoint.at(0)}},
      {1, s{litMultiLineString}, {expectedMultiLineString.at(0)}},
      {1, s{litMultiPolygon}, {expectedMultiPolygon.at(0)}},
      {1, s{litCollection}, {expectedCollectionElement1}},
      {2, s{litMultiPoint}, {expectedMultiPoint.at(1)}},
      {2, s{litMultiLineString}, {expectedMultiLineString.at(1)}},
      {2, s{litMultiPolygon}, {expectedMultiPolygon.at(1)}},
      {2, s{litCollection}, {expectedCollectionElement2}},
      {3, s{litCollection}, {expectedCollectionElement3}},
      // Collection geometries, invalid index.
      {3, s{litMultiPoint}, std::nullopt},
      {3, s{litMultiLineString}, std::nullopt},
      {3, s{litMultiPolygon}, std::nullopt},
      {4, s{litCollection}, std::nullopt},
  };

  auto noGeom = parsedWktNear(std::nullopt);
  EXPECT_THAT(getGeometryN(std::optional<ParsedWkt>{}, 1), noGeom);

  for (const auto& [n, wkt, expectedGeom] : expected) {
    // Test with `GeoPointOrWkt` (not parsed).
    EXPECT_THAT(getGeometryN(GeoPointOrWkt{wkt}, n),
                parsedWktNear(expectedGeom));

    // Test with already parsed geometry.
    auto [parsed, wktType, crsType, sourceCrs, unsupportedCrsFail] =
        parseWkt(wkt);
    EXPECT_THAT(getGeometryN(parsed, n), parsedWktNear(expectedGeom));

    // Invalid indexes.
    EXPECT_THAT(getGeometryN(parsed, 0), noGeom);
    EXPECT_THAT(getGeometryN(parsed, 10'000), noGeom);
  }
}

// _____________________________________________________________________________
TEST(GeometryInfoTest, ProjectionVisitor) {
  using namespace ad_utility::detail;

  EXPECT_THAT(
      projectWebMerc(GeoPointOrWkt{std::string{litInvalidType}}),
      parseResultNear(ParseResult{std::nullopt, NONE, CRSType::WEB_MERCATOR,
                                  CRSType::UNSUPPORTED}));
  EXPECT_EQ(projectWebMerc(std::optional<ParsedWkt>{}), std::nullopt);
  EXPECT_THAT(
      projectWebMerc(GeoPointOrWkt{std::string{litSmallRealWorldPolygon1}}),
      parseResultNear(
          ParseResult{projectWebMerc(expectedSmallRealWorldPolygon1), POLYGON,
                      CRSType::WEB_MERCATOR, defaultCrs}));
  EXPECT_THAT(projectWebMerc(GeoPointOrWkt{std::string{litCollection}}),
              parseResultNear(ParseResult{projectWebMerc(expectedCollection),
                                          COLLECTION, CRSType::WEB_MERCATOR,
                                          defaultCrs}));
  EXPECT_THAT(projectWebMerc(expectedLine),
              utilLineNear(DLine{{222638.9816, 222684.2085},
                                 {445277.9632, 445640.1097}}));

  EXPECT_THAT(
      projectWebMerc(GeoPointOrWkt{std::string{litPointWGS84}}),
      parseResultNear(ParseResult{projectWebMerc(expectedPoint), POINT,
                                  CRSType::WEB_MERCATOR, CRSType::WGS84}));

  constexpr UtilGeomProjectionVisitor projectWebMercToCRS84{
      CRSType::WEB_MERCATOR, CRSType::CRS84};
  EXPECT_THAT(
      projectWebMercToCRS84(GeoPointOrWkt{std::string{litPointWebMerc}}),
      parseResultNear(ParseResult{expectedPoint, POINT, CRSType::CRS84,
                                  CRSType::WEB_MERCATOR}));
}

// _____________________________________________________________________________
TEST(GeometryInfoTest, MetricDistanceVisitor) {
  using namespace ad_utility::detail;
  // Distance between points (Freiburg Central Railway Station and Freiburg
  // Cathedral).
  EXPECT_THAT(
      computeMetricDistance(GeoPointOrWkt{GeoPoint{47.997731, 7.841295}},
                            GeoPointOrWkt{GeoPoint{47.995562, 7.852918}}),
      Optional(DoubleNear(900, 25)));

  // Distance between same points (in WGS84).
  EXPECT_THAT(
      computeMetricDistance(
          GeoPointOrWkt{std::string{
              "\"<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(47.997731 "
              "7.841295)\"^^<http://www.opengis.net/ont/"
              "geosparql#wktLiteral>"}},
          GeoPointOrWkt{std::string{
              "\"<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(47.995562 "
              "7.852918)\"^^<http://www.opengis.net/ont/"
              "geosparql#wktLiteral>"}}),
      Optional(DoubleNear(900, 25)));

  // Distance between same points (in WebMercator).
  EXPECT_THAT(
      computeMetricDistance(GeoPointOrWkt{std::string{
                                "\"<http://www.opengis.net/def/crs/EPSG/0/"
                                "3857> POINT(872888.9665598421 "
                                "6106477.362433697)\"^^<http://www.opengis.net/"
                                "ont/geosparql#wktLiteral>"}},
                            GeoPointOrWkt{std::string{
                                "\"<http://www.opengis.net/def/crs/EPSG/0/"
                                "3857> POINT(874182.8330013324 "
                                "6106116.541572356)\"^^<http://www.opengis.net/"
                                "ont/geosparql#wktLiteral>"}}),
      Optional(DoubleNear(900, 25)));

  // Distance between a multi-polygon (university buildings 101 and 106) and
  // Freiburg Cathedral.
  EXPECT_THAT(
      computeMetricDistance(
          GeoPointOrWkt{std::string{litRealWorldMultiPolygonNonIntersecting}},
          GeoPointOrWkt{GeoPoint{47.995562, 7.852918}}),
      Optional(DoubleNear(2'300, 50)));

  // Distance between a multi-polygon (university buildings 101 and 106) and
  // a short line in Freiburg.
  EXPECT_THAT(
      computeMetricDistance(
          GeoPointOrWkt{std::string{litRealWorldMultiPolygonNonIntersecting}},
          GeoPointOrWkt{std::string{litShortRealWorldLine}}),
      Optional(DoubleNear(1'700, 50)));

  // One polygon is contained in the larger multi-polygon.
  EXPECT_THAT(
      computeMetricDistance(
          GeoPointOrWkt{std::string{litRealWorldMultiPolygonNonIntersecting}},
          GeoPointOrWkt{std::string{litSmallRealWorldPolygon1}}),
      Optional(Eq(0.0)));

  // A small square and a line that passes it at a distance of about 111 m,
  // but whose vertices are more than 1 km away. The distance must be the same
  // if the line is a member of a collection or of a multi-line with many
  // members. Regression test for a bug in `pb_util`, where such lines were
  // reduced to their vertices.
  {
    auto wkt = [](std::string_view content) {
      return GeoPointOrWkt{
          absl::StrCat("\"", content, "\"", GEO_LITERAL_SUFFIX)};
    };
    auto square = wkt("POLYGON((0 0,0.001 0,0.001 0.001,0 0.001,0 0))");
    std::string line = "(-0.01 0.002,0.01 0.002)";
    std::vector<std::string> lines(17, line);
    for (const auto& other :
         {wkt(absl::StrCat("LINESTRING", line)),
          wkt(absl::StrCat("GEOMETRYCOLLECTION(LINESTRING", line, ")")),
          wkt(absl::StrCat("MULTILINESTRING(", absl::StrJoin(lines, ","),
                           ")"))}) {
      EXPECT_THAT(computeMetricDistance(square, other),
                  Optional(DoubleNear(111.32, 0.01)));
    }
  }

  // Test invalid case.
  EXPECT_EQ(computeMetricDistance(
                GeoPointOrWkt{std::string{litInvalidType}},
                GeoPointOrWkt{std::string{litSmallRealWorldPolygon1}}),
            std::nullopt);

  // Test case with unsupported CRS IRI.
  EXPECT_EQ(computeMetricDistance(
                GeoPointOrWkt{std::string{litUnsupportedCrsIri}},
                GeoPointOrWkt{std::string{litSmallRealWorldPolygon1}}),
            std::nullopt);

  // Test case with invalid CRS IRI.
  EXPECT_EQ(computeMetricDistance(
                GeoPointOrWkt{std::string{litInvalidCrsIri}},
                GeoPointOrWkt{std::string{litSmallRealWorldPolygon1}}),
            std::nullopt);
}

// Test `isWktLiteral` on positive and negative examples.
TEST(GeometryInfoTest, IsWktLiteral) {
  auto wkt = [](std::string_view content) {
    return absl::StrCat("\"", content, "\"", GEO_LITERAL_SUFFIX);
  };

  // WKT literals. The check is purely syntactic (quotes plus the WKT datatype
  // suffix), so invalid WKT content also counts.
  for (const std::string& word : {wkt("POINT(1 2)"), wkt("NOTAGEOMETRY")}) {
    EXPECT_TRUE(ad_utility::isWktLiteral(word)) << word;
  }

  // Not WKT literals: a plain literal, an IRI, a language-tagged literal.
  for (const std::string& word :
       {std::string{"\"foo\""}, std::string{"<http://example.org>"},
        std::string{"\"foo\"@en"}}) {
    EXPECT_FALSE(ad_utility::isWktLiteral(word)) << word;
  }
}

}  // namespace
