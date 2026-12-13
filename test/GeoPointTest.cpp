//  Copyright 2024, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Christoph Ullinger <ullingec@informatik.uni-freiburg.de>

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <vector>

#include "backports/algorithm.h"
#include "global/Constants.h"
#include "index/GeoPointEncoding.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/GeoSparqlHelpers.h"
#include "util/GTestHelpers.h"
#include "util/HashSet.h"

// _____________________________________________________________________________
TEST(GeoPoint, GeoPoint) {
  GeoPoint g = GeoPoint(70.5, 130.2);

  ASSERT_DOUBLE_EQ(g.getLat(), 70.5);
  ASSERT_DOUBLE_EQ(g.getLng(), 130.2);

  ASSERT_THROW(GeoPoint(-99.5, 1.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(99.5, 1.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(9.5, -185.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(9.5, 185.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(0, 185.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(90.1, 180.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(90.1, 180.0), CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(ad_utility::detail::invalidCoordinate, 20.0),
               CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(20.0, ad_utility::detail::invalidCoordinate),
               CoordinateOutOfRangeException);
  ASSERT_THROW(GeoPoint(ad_utility::detail::invalidCoordinate,
                        ad_utility::detail::invalidCoordinate),
               CoordinateOutOfRangeException);
  AD_EXPECT_THROW_WITH_MESSAGE(GeoPoint(100, 200),
                               ::testing::ContainsRegex("out of range"));

  ASSERT_NO_THROW(GeoPoint(0, 180));
  ASSERT_NO_THROW(GeoPoint(0, -180));
  ASSERT_NO_THROW(GeoPoint(90, 0));
  ASSERT_NO_THROW(GeoPoint(90, 180));
  ASSERT_NO_THROW(GeoPoint(90, -180));
  ASSERT_NO_THROW(GeoPoint(-90, 0));
  ASSERT_NO_THROW(GeoPoint(-90, 180));
  ASSERT_NO_THROW(GeoPoint(-90, -180));
  ASSERT_NO_THROW(GeoPoint(0, 1.0));
  ASSERT_NO_THROW(GeoPoint(1.0, -180.0));
  ASSERT_NO_THROW(GeoPoint(0, 0));

  g = GeoPoint(0, 0);
  ASSERT_DOUBLE_EQ(g.getLat(), 0);
  ASSERT_DOUBLE_EQ(g.getLng(), 0);
  g = GeoPoint(90, 180);
  ASSERT_DOUBLE_EQ(g.getLat(), 90);
  ASSERT_DOUBLE_EQ(g.getLng(), 180);
  g = GeoPoint(-90, -180);
  ASSERT_DOUBLE_EQ(g.getLat(), -90);
  ASSERT_DOUBLE_EQ(g.getLng(), -180);
  g = GeoPoint(-90, 180);
  ASSERT_DOUBLE_EQ(g.getLat(), -90);
  ASSERT_DOUBLE_EQ(g.getLng(), 180);
  g = GeoPoint(90, -180);
  ASSERT_DOUBLE_EQ(g.getLat(), 90);
  ASSERT_DOUBLE_EQ(g.getLng(), -180);
  g = GeoPoint(0, 180);
  ASSERT_DOUBLE_EQ(g.getLat(), 0);
  ASSERT_DOUBLE_EQ(g.getLng(), 180);
  g = GeoPoint(90, 0);
  ASSERT_DOUBLE_EQ(g.getLat(), 90);
  ASSERT_DOUBLE_EQ(g.getLng(), 0);
}

// _____________________________________________________________________________
TEST(GeoPoint, string) {
  GeoPoint g = GeoPoint(-70.5, -130.2);
  ASSERT_EQ(g.toStringRepresentation(), "POINT(-130.200000 -70.500000)");

  g = GeoPoint(90, 180);
  ASSERT_EQ(g.toStringRepresentation(), "POINT(180.000000 90.000000)");

  g = GeoPoint(0, 0);
  ASSERT_EQ(g.toStringRepresentation(), "POINT(0.000000 0.000000)");

  // Coordinates with seven decimals need the seventh decimal, and the result
  // then parses to the same point again. Two points that are 2e-7 degrees
  // apart keep distinct representations.
  auto roundTrip = [](const GeoPoint& p) {
    return GeoPoint::fromBitRepresentation(p.toBitRepresentation());
  };
  g = roundTrip(GeoPoint(47.4733608, 8.3076639));
  auto g2 = roundTrip(GeoPoint(47.4733607, 8.3076641));
  EXPECT_THAT(g.toStringRepresentation(),
              ::testing::MatchesRegex(R"(POINT\(8\.[0-9]{7} 47\.[0-9]{7}\))"));
  EXPECT_NE(g.toStringRepresentation(), g2.toStringRepresentation());
  for (const auto& p : {g, g2, roundTrip(GeoPoint(1, 1)),
                        roundTrip(GeoPoint(-89.9999999, 179.9999999))}) {
    auto [lng, lat] =
        ad_utility::detail::parseWktPoint(p.toStringRepresentation());
    EXPECT_EQ(GeoPoint(lat, lng).toBitRepresentation(),
              p.toBitRepresentation());
  }
  // A point with at most six decimals keeps them, also after quantization.
  EXPECT_EQ(roundTrip(GeoPoint(1, 1)).toStringRepresentation(),
            "POINT(1.000000 1.000000)");
  EXPECT_EQ(roundTrip(GeoPoint(70.5, 130.2)).toStringRepresentation(),
            "POINT(130.200000 70.500000)");

  g = GeoPoint(-70.5, -130.2);
  auto strpair = g.toStringAndType();
  ASSERT_EQ(strpair.first, "POINT(-130.200000 -70.500000)");
  ASSERT_EQ(strpair.second, GEO_WKT_LITERAL);
}

// Test the bit representation of a point in the `ZOrder` encoding (for the
// `LatMajor` encoding, see the test `latMajorEncoding` below).
TEST(GeoPoint, bitRepresentation) {
  using T = GeoPoint::T;
  absl::Cleanup restoreEncoding{
      [encoding = GeoPoint::encoding()] { GeoPoint::setEncoding(encoding); }};
  GeoPoint::setEncoding(GeoPointEncodingEnum::ZOrder);

  // A point and its two quantized coordinates.
  GeoPoint g{-70.5, -130.2};
  const auto lat = static_cast<T>(
      std::round(((-70.5 + 90) / (2 * 90)) * GeoPoint::maxCoordinateEncoded));
  const auto lng = static_cast<T>(std::round(((-130.2 + 180) / (2 * 180)) *
                                             GeoPoint::maxCoordinateEncoded));

  // The two quantized coordinates are bit-interleaved, the latitude in the odd
  // bits.
  EXPECT_EQ(GeoPoint::deinterleaveCoordinates(g.toBitRepresentation()),
            std::pair(lat, lng));
  EXPECT_EQ(GeoPoint::interleaveCoordinates(lat, lng), g.toBitRepresentation());
  EXPECT_EQ(GeoPoint::interleaveCoordinates(1, 0), 0b10u);
  EXPECT_EQ(GeoPoint::interleaveCoordinates(0, 1), 0b01u);
  EXPECT_EQ(GeoPoint::interleaveCoordinates(0b11, 0b01), 0b1011u);

  // The corners of the coordinate space have all 60 bits set, no bit set, only
  // the longitude bits (the even positions), or only the latitude bits (the
  // odd positions). The upper 4 bits are never set (they hold the datatype of
  // an `Id`).
  constexpr T allBits = ad_utility::bitMaskForLowerBits(GeoPoint::numDataBits);
  constexpr T lngBits = 0x0555555555555555ULL;
  EXPECT_EQ(GeoPoint(90, 180).toBitRepresentation(), allBits);
  EXPECT_EQ(GeoPoint(-90, -180).toBitRepresentation(), 0u);
  EXPECT_EQ(GeoPoint(-90, 180).toBitRepresentation(), lngBits);
  EXPECT_EQ(GeoPoint(90, -180).toBitRepresentation(), lngBits << 1);

  // Decoding gives the point back up to the precision of the quantization, and
  // exactly for a corner of the coordinate space.
  g = GeoPoint::fromBitRepresentation(
      GeoPoint::interleaveCoordinates(lat, lng));
  EXPECT_NEAR(g.getLat(), -70.5, 1e-5);
  EXPECT_NEAR(g.getLng(), -130.2, 1e-5);
  g = GeoPoint::fromBitRepresentation(0);
  EXPECT_DOUBLE_EQ(g.getLat(), -90);
  EXPECT_DOUBLE_EQ(g.getLng(), -180);

  // The quantization is idempotent, so the round trip through the bits is
  // exact for every representable point.
  for (T bits : {T{0}, T{1}, T{12345678901ULL}, lngBits, allBits}) {
    EXPECT_EQ(GeoPoint::fromBitRepresentation(bits).toBitRepresentation(),
              bits);
  }
}

// _____________________________________________________________________________
TEST(GeoPoint, parseFromLiteral) {
  constexpr auto testParseFromLiteral = [](const char* input, bool hasVal,
                                           double lng = 0.0, double lat = 0.0) {
    std::string content = absl::StrCat(
        "\"", input, "\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
    auto value =
        ad_utility::triple_component::Literal::fromStringRepresentation(
            content);
    auto g = GeoPoint::parseFromLiteral(value);
    ASSERT_EQ(g.has_value(), hasVal);
    if (g.has_value()) {
      ASSERT_DOUBLE_EQ(g.value().getLat(), lat);
      ASSERT_DOUBLE_EQ(g.value().getLng(), lng);
    }
  };

  // Tests for Literals with wkt type
  testParseFromLiteral("POINT(24.3 26.8)", true, 24.3, 26.8);
  testParseFromLiteral("POINT (24.3   26.8)", true, 24.3, 26.8);
  testParseFromLiteral("point(24.3 26.8)", true, 24.3, 26.8);
  testParseFromLiteral(" pOiNt (24.3 26.8 )", true, 24.3, 26.8);
  testParseFromLiteral("POINT(0.3 -90.0)", true, 0.3, -90.0);
  testParseFromLiteral("POINT(-180.0 90.0)", true, -180, 90);
  testParseFromLiteral("POINT(0.0 0.0)", true);
  testParseFromLiteral(" POiNT ( 0.0  0.0 ) ", true);
  testParseFromLiteral("POLYGON(0.0 0.0, 1.1 1.1, 2.2 2.2)", false);
  testParseFromLiteral(
      "MULTIPOLYGON((0.0 0.0, 1.1 1.1, 2.2 2.2),(3.3 3.3, 4.4 4.4, 5.5 5.5))",
      false);
  testParseFromLiteral("POINT(24.326.8)", false);
  testParseFromLiteral("POINT(24.326.8)", false);
  testParseFromLiteral("POINT()", false);
  testParseFromLiteral("()", false);
  testParseFromLiteral("(2.3 5.6)", false);
  testParseFromLiteral("notapoint", false);
  testParseFromLiteral("", false);

  // Literals of different type
  ASSERT_FALSE(
      GeoPoint::parseFromLiteral(
          ad_utility::triple_component::Literal::fromStringRepresentation(
              "\"123\"^^xsd:integer"))
          .has_value());
  ASSERT_FALSE(
      GeoPoint::parseFromLiteral(
          ad_utility::triple_component::Literal::fromStringRepresentation(
              "\"hi\"@en"))
          .has_value());
}

// _____________________________________________________________________________
TEST(GeoPoint, equal) {
  auto g1 = GeoPoint(-70.5, -130.2);
  auto g2 = GeoPoint(90, 180);
  auto g3 = GeoPoint(-90, -180);
  auto g4 = GeoPoint(-90, 180);
  auto g5 = GeoPoint::fromBitRepresentation(0);
  auto g6 = GeoPoint(-70.5, -130.2);
  auto g7 = GeoPoint(0, 0);
  auto g8 = GeoPoint(0, 0);
  auto g9 = GeoPoint(-90, -180);

  std::vector<GeoPoint> f = {g1, g2, g3, g4, g7};
  for (size_t i = 0; i < f.size(); i++) {
    for (size_t j = 0; j < f.size(); j++) {
      if (i != j) {
        ASSERT_FALSE(f[i] == f[j]);
      }
    }
  }

  ASSERT_TRUE(g1 == g6);
  ASSERT_TRUE(g7 == g8);
  ASSERT_TRUE(g5 == g3);
  ASSERT_TRUE(g3 == g9);
}

// _____________________________________________________________________________
TEST(GeoPoint, Hashing) {
  GeoPoint g1{50.0, 50.0};
  GeoPoint g2{10.5, 80.5};
  ad_utility::HashSet<GeoPoint> set{g1, g2};
  EXPECT_THAT(set, ::testing::UnorderedElementsAre(g1, g2));
}

// _____________________________________________________________________________
TEST(GeoPoint, quantizeCoordinate) {
  using T = GeoPoint::T;
  constexpr T max = GeoPoint::maxCoordinateEncoded;
  EXPECT_EQ(GeoPoint::quantizeCoordinate(-90, 90), 0u);
  EXPECT_EQ(GeoPoint::quantizeCoordinate(90, 90), max);
  EXPECT_DOUBLE_EQ(GeoPoint::dequantizeCoordinate(0, 180), -180);
  EXPECT_DOUBLE_EQ(GeoPoint::dequantizeCoordinate(max, 180), 180);
  // The quantization is idempotent.
  for (T q : {T{0}, T{1}, T{123456789}, max}) {
    EXPECT_EQ(
        GeoPoint::quantizeCoordinate(GeoPoint::dequantizeCoordinate(q, 90), 90),
        q);
  }
  // Values out of range violate the preconditions.
  EXPECT_ANY_THROW(GeoPoint::quantizeCoordinate(-90.5, 90));
  EXPECT_ANY_THROW(GeoPoint::quantizeCoordinate(90.5, 90));
  EXPECT_ANY_THROW(GeoPoint::dequantizeCoordinate(max + 1, 90));
}

// Test the `LatMajor` encoding of a point, and that `toBitRepresentation` and
// `fromBitRepresentation` use the encoding of the process.
TEST(GeoPoint, latMajorEncoding) {
  using T = GeoPoint::T;
  using E = GeoPointEncodingEnum;
  absl::Cleanup restoreEncoding{
      [encoding = GeoPoint::encoding()] { GeoPoint::setEncoding(encoding); }};

  // In `LatMajor`, the latitude is in the upper and the longitude in the lower
  // 30 bits, in `ZOrder`, the bits are interleaved. Splitting is the inverse
  // of combining.
  constexpr T lat = 0b101;
  constexpr T lng = 0b11;
  static_assert(GeoPoint::combineCoordinates(lat, lng, E::LatMajor) ==
                ((lat << 30) | lng));
  static_assert(GeoPoint::combineCoordinates(lat, lng, E::ZOrder) ==
                GeoPoint::interleaveCoordinates(lat, lng));
  for (auto encoding : {E::ZOrder, E::LatMajor}) {
    EXPECT_EQ(GeoPoint::splitCoordinates(
                  GeoPoint::combineCoordinates(lat, lng, encoding), encoding),
              std::pair(lat, lng));
  }

  // A point is encoded and decoded with the encoding of the process.
  GeoPoint point{48.0, 7.8};
  T latQuantized = GeoPoint::quantizeCoordinate(48.0, 90);
  T lngQuantized = GeoPoint::quantizeCoordinate(7.8, 180);
  for (auto encoding : {E::ZOrder, E::LatMajor}) {
    GeoPoint::setEncoding(encoding);
    T bits = point.toBitRepresentation();
    EXPECT_EQ(bits, GeoPoint::combineCoordinates(latQuantized, lngQuantized,
                                                 encoding));
    EXPECT_NEAR(GeoPoint::fromBitRepresentation(bits).getLat(), 48.0, 1e-6);
    EXPECT_NEAR(GeoPoint::fromBitRepresentation(bits).getLng(), 7.8, 1e-6);
  }
}

// Test the intervals of bit representations that contain all points of a
// rectangle, for both encodings.
TEST(GeoPoint, intervalsForRectangle) {
  using T = GeoPoint::T;
  using E = GeoPointEncodingEnum;
  auto quantize = [](double lat, double lng) {
    return std::pair(GeoPoint::quantizeCoordinate(lat, 90),
                     GeoPoint::quantizeCoordinate(lng, 180));
  };
  auto point = [](T lat, T lng) {
    return GeoPoint{GeoPoint::dequantizeCoordinate(lat, 90),
                    GeoPoint::dequantizeCoordinate(lng, 180)};
  };

  // For `LatMajor`, the one interval of the latitude band, from the westmost
  // point of the lower latitude to the eastmost point of the upper latitude.
  GeoPoint lowerLeft{48.0, 7.8};
  GeoPoint upperRight{48.1, 7.9};
  auto [latMin, lngMin] = quantize(48.0, 7.8);
  auto [latMax, lngMax] = quantize(48.1, 7.9);
  auto band =
      GeoPoint::intervalsForRectangle(lowerLeft, upperRight, E::LatMajor);
  ASSERT_EQ(band.size(), 1);
  EXPECT_EQ(band[0].first,
            GeoPoint::combineCoordinates(latMin, 0, E::LatMajor));
  EXPECT_EQ(band[0].second,
            GeoPoint::combineCoordinates(latMax, GeoPoint::maxCoordinateEncoded,
                                         E::LatMajor));

  // For `ZOrder`, a rectangle that is exactly one aligned quadtree cell (of
  // side 2^20 here) yields the one interval of that cell.
  constexpr T side = T{1} << 20;
  auto cell = GeoPoint::intervalsForRectangle(
      point(100 * side, 200 * side), point(101 * side - 1, 201 * side - 1),
      E::ZOrder);
  ASSERT_EQ(cell.size(), 1);
  EXPECT_EQ(cell[0].first,
            GeoPoint::interleaveCoordinates(100 * side, 200 * side));
  EXPECT_EQ(cell[0].second,
            GeoPoint::interleaveCoordinates(101 * side - 1, 201 * side - 1));

  // Two cells that are siblings in the quadtree (adjacent in Z-order) are
  // merged into one interval, two cells that are not remain two intervals.
  auto siblings = GeoPoint::intervalsForRectangle(
      point(100 * side, 200 * side), point(101 * side - 1, 202 * side - 1),
      E::ZOrder);
  ASSERT_EQ(siblings.size(), 1);
  EXPECT_EQ(siblings[0].second,
            GeoPoint::interleaveCoordinates(101 * side - 1, 202 * side - 1));
  auto nonSiblings = GeoPoint::intervalsForRectangle(
      point(100 * side, 201 * side), point(101 * side - 1, 203 * side - 1),
      E::ZOrder);
  EXPECT_EQ(nonSiblings.size(), 2);

  // For a rectangle that is not aligned to the quadtree (the one from above,
  // about 11 km by 7 km), the intervals are ascending and disjoint, at most a
  // few hundred, and cover at most 13 percent more than the rectangle
  // (border cells of at most 1/32 of the smaller side on each side).
  auto intervals =
      GeoPoint::intervalsForRectangle(lowerLeft, upperRight, E::ZOrder);
  EXPECT_GT(intervals.size(), 10);
  EXPECT_LT(intervals.size(), 300);
  double covered = 0;
  for (size_t i = 0; i < intervals.size(); ++i) {
    EXPECT_LE(intervals[i].first, intervals[i].second);
    if (i > 0) {
      EXPECT_GT(intervals[i].first, intervals[i - 1].second + 1);
    }
    covered +=
        static_cast<double>(intervals[i].second - intervals[i].first) + 1;
  }
  double area = static_cast<double>(latMax - latMin + 1) *
                static_cast<double>(lngMax - lngMin + 1);
  EXPECT_GE(covered, area);
  EXPECT_LE(covered, 1.13 * area);

  // Every point of the rectangle (here: its corners and a grid of points
  // inside) lies in one of the intervals, and a point outside the rectangle by
  // more than 1/32 of its side lies in none.
  auto contained = [&intervals](const GeoPoint& p) {
    T bits = GeoPoint::combineCoordinates(
        GeoPoint::quantizeCoordinate(p.getLat(), 90),
        GeoPoint::quantizeCoordinate(p.getLng(), 180), E::ZOrder);
    return ql::ranges::any_of(intervals, [bits](const auto& interval) {
      return interval.first <= bits && bits <= interval.second;
    });
  };
  for (int i = 0; i <= 10; ++i) {
    for (int j = 0; j <= 10; ++j) {
      EXPECT_TRUE(contained(GeoPoint{48.0 + 0.01 * i, 7.8 + 0.01 * j}));
    }
  }
  EXPECT_FALSE(contained(GeoPoint{47.995, 7.85}));
  EXPECT_FALSE(contained(GeoPoint{48.105, 7.85}));
  EXPECT_FALSE(contained(GeoPoint{48.05, 7.795}));
  EXPECT_FALSE(contained(GeoPoint{48.05, 7.905}));

  // The lower left corner must not be above or right of the upper right one.
  EXPECT_ANY_THROW(
      GeoPoint::intervalsForRectangle(upperRight, lowerLeft, E::ZOrder));
}

// Test that `convertEncoding` converts the bit representation of a point
// between the two encodings without loss.
TEST(GeoPoint, convertEncoding) {
  using T = GeoPoint::T;
  using E = GeoPointEncodingEnum;

  // Two small coordinates, whose bit representations differ between the two
  // encodings.
  constexpr T lat = 0b101;
  constexpr T lng = 0b11;
  constexpr T zOrder = GeoPoint::combineCoordinates(lat, lng, E::ZOrder);
  constexpr T latMajor = GeoPoint::combineCoordinates(lat, lng, E::LatMajor);
  static_assert(zOrder != latMajor);

  // Converting between the encodings gives the representation of the target.
  static_assert(GeoPoint::convertEncoding(zOrder, E::ZOrder, E::LatMajor) ==
                latMajor);
  static_assert(GeoPoint::convertEncoding(latMajor, E::LatMajor, E::ZOrder) ==
                zOrder);

  // Converting to the same encoding leaves the bits unchanged.
  static_assert(GeoPoint::convertEncoding(zOrder, E::ZOrder, E::ZOrder) ==
                zOrder);
  static_assert(GeoPoint::convertEncoding(latMajor, E::LatMajor, E::LatMajor) ==
                latMajor);

  // The conversion is lossless in both directions, also for the extreme
  // coordinates.
  for (auto [latitude, longitude] : std::vector<std::pair<double, double>>{
           {48.0, 7.8}, {-90.0, -180.0}, {90.0, 180.0}, {0.0, 0.0}}) {
    T latQuantized = GeoPoint::quantizeCoordinate(latitude, 90);
    T lngQuantized = GeoPoint::quantizeCoordinate(longitude, 180);
    for (auto from : {E::ZOrder, E::LatMajor}) {
      for (auto to : {E::ZOrder, E::LatMajor}) {
        T bits = GeoPoint::combineCoordinates(latQuantized, lngQuantized, from);
        T converted = GeoPoint::convertEncoding(bits, from, to);
        EXPECT_EQ(converted,
                  GeoPoint::combineCoordinates(latQuantized, lngQuantized, to));
        EXPECT_EQ(GeoPoint::convertEncoding(converted, to, from), bits);
      }
    }
  }
}

// Test the names of the two encodings in the configuration of an index and in
// the option of `qlever-index`.
TEST(GeoPoint, encodingNames) {
  using ad_utility::GeoPointEncoding;
  EXPECT_EQ(GeoPointEncoding::fromString("z-order"), GeoPointEncoding::ZOrder);
  EXPECT_EQ(GeoPointEncoding::fromString("lat-major"),
            GeoPointEncoding::LatMajor);
  EXPECT_ANY_THROW(GeoPointEncoding::fromString("lng-major"));
}
