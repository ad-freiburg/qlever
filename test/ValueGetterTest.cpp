//  Copyright 2025, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Authors: @DuDaAG,
//           Christoph Ullinger <ullingec@cs.uni-freiburg.de>

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cmath>
#include <string>
#include <utility>
#include <vector>

#include "../test/printers/UnitOfMeasurementPrinters.h"
#include "./ValueGetterTestHelpers.h"
#include "GeometryInfoTestHelpers.h"
#include "rdfTypes/GeometryInfo.h"

namespace {

using namespace valueGetterTestHelpers;
using namespace enumVGTestHelpers;
using namespace geoInfoVGTestHelpers;

// One input for the two `LiteralValueGetter`s below, together with the content
// that each of them is expected to extract from it. The two getters see exactly
// the same inputs and differ only in those expectations, so they share this
// table.
struct LiteralGetterTestCase {
  // The word, and whether it is a word of the secondary vocabulary (as opposed
  // to one of the vocabulary of the main index).
  std::string word_;
  bool isFromSecondaryVocab_;
  std::optional<std::string> expectedWithStrFunction_;
  std::optional<std::string> expectedWithoutStrFunction_;
};

// The words of the secondary vocabulary are deliberately handled just like the
// words of the vocabulary of the main index.
const std::vector<LiteralGetterTestCase> literalGetterTestCases{
    {"\"noType\"", false, "noType", "noType"},
    {"\"someType\"^^<someType>", false, "someType", std::nullopt},
    {"\"anXsdString\"^^<http://www.w3.org/2001/XMLSchema#string>", false,
     "anXsdString", "anXsdString"},
    {"<x>", false, "x", std::nullopt},
    {secondaryPlainLiteral, true, "noSecondaryType", "noSecondaryType"},
    {secondaryTypedLiteral, true, "someSecondaryType", std::nullopt},
    {secondaryIri, true, "https://example.com/secondary", std::nullopt}};

// Run all of `literalGetterTestCases` against `getter`, where `getExpected`
// selects the expectation that belongs to that getter.
template <typename GetExpected>
void checkAllLiteralGetterTestCases(LiteralValueGetterVariant getter,
                                    const GetExpected& getExpected) {
  for (const auto& testCase : literalGetterTestCases) {
    SCOPED_TRACE(testCase.word_);
    const auto& expected = getExpected(testCase);
    if (testCase.isFromSecondaryVocab_) {
      checkLiteralContentAndDatatypeFromSecondaryVocabId(
          testCase.word_, expected, std::nullopt, getter);
    } else {
      checkLiteralContentAndDatatypeFromId(testCase.word_, expected,
                                           std::nullopt, getter);
    }
  }
}

// _____________________________________________________________________________
TEST(LiteralValueGetterWithStrFunction, OperatorWithId) {
  checkAllLiteralGetterTestCases(
      sparqlExpression::detail::LiteralValueGetterWithStrFunction{},
      [](const LiteralGetterTestCase& testCase) {
        return testCase.expectedWithStrFunction_;
      });
}

// Test that the `LiteralValueGetterWithStrFunction` returns the result of
// `STR()` also for the values where it differs from the string that is used
// for the export.
TEST(LiteralValueGetterWithStrFunction, sameContentAsStringValueGetter) {
  TestContextWithGivenTTl testContext{ttl};
  sparqlExpression::detail::LiteralValueGetterWithStrFunction literalGetter;
  sparqlExpression::detail::StringValueGetter stringGetter;
  auto check = [&](Id id, const std::string& expected) {
    EXPECT_EQ(stringGetter(id, &testContext.context), expected);
    checkLiteralContentAndDatatypeForId(testContext, id, expected, std::nullopt,
                                        literalGetter);
  };

  // A double without a fractional part has no trailing `.0`.
  check(Id::makeFromDouble(1.0), "1");
  check(Id::makeFromDouble(-2.0), "-2");
  check(Id::makeFromDouble(1.5), "1.5");

  // A boolean is `true` or `false`, also if it was written as `1` or `0`.
  check(Id::makeFromBool(true), "true");
  check(Id::makeBoolFromZeroOrOne(true), "true");
  check(Id::makeBoolFromZeroOrOne(false), "false");

  // Other values are not affected.
  check(Id::makeFromInt(42), "42");
}

// _____________________________________________________________________________
TEST(LiteralValueGetterWithStrFunction, OperatorWithLiteralOrIri) {
  using Iri = ad_utility::triple_component::Iri;
  sparqlExpression::detail::LiteralValueGetterWithStrFunction
      literalValueGetter;
  checkLiteralContentAndDatatypeFromLiteralOrIri("noType", std::nullopt, false,
                                                 "noType", std::nullopt,
                                                 literalValueGetter);
  checkLiteralContentAndDatatypeFromLiteralOrIri(
      "someType", Iri::fromIriref("<someType>"), false, "someType",
      std::nullopt, literalValueGetter);
  checkLiteralContentAndDatatypeFromLiteralOrIri(
      "anXsdString",
      Iri::fromIriref("<http://www.w3.org/2001/XMLSchema#string>"), false,
      "anXsdString", std::nullopt, literalValueGetter);
  checkLiteralContentAndDatatypeFromLiteralOrIri(
      "<x>", std::nullopt, true, "x", std::nullopt, literalValueGetter);
}

// _____________________________________________________________________________
TEST(LiteralValueGetterWithoutStrFunction, OperatorWithId) {
  checkAllLiteralGetterTestCases(
      sparqlExpression::detail::LiteralValueGetterWithoutStrFunction{},
      [](const LiteralGetterTestCase& testCase) {
        return testCase.expectedWithoutStrFunction_;
      });
}

// _____________________________________________________________________________
TEST(LiteralValueGetterWithoutStrFunction, OperatorWithLiteralOrIri) {
  using Iri = ad_utility::triple_component::Iri;
  sparqlExpression::detail::LiteralValueGetterWithoutStrFunction
      literalValueGetter;
  checkLiteralContentAndDatatypeFromLiteralOrIri("noType", std::nullopt, false,
                                                 "noType", std::nullopt,
                                                 literalValueGetter);
  checkLiteralContentAndDatatypeFromLiteralOrIri(
      "someType", Iri::fromIriref("<someType>"), false, std::nullopt,
      std::nullopt, literalValueGetter);
  checkLiteralContentAndDatatypeFromLiteralOrIri(
      "anXsdString",
      Iri::fromIriref("<http://www.w3.org/2001/XMLSchema#string>"), false,
      "anXsdString", std::nullopt, literalValueGetter);
  checkLiteralContentAndDatatypeFromLiteralOrIri("<x>", std::nullopt, true,
                                                 std::nullopt, std::nullopt,
                                                 literalValueGetter);
}

// Test that the `UnitOfMeasurementValueGetter` turns IDs into the corresponding
// `UnitOfMeasurement` value.
TEST(UnitOfMeasurementValueGetter, OperatorWithId) {
  sparqlExpression::detail::UnitOfMeasurementValueGetter unitValueGetter;
  checkEnumValueGetterFromId("<http://qudt.org/vocab/unit/M>",
                             UnitOfMeasurement::METERS, unitValueGetter);
  checkEnumValueGetterFromId("<http://qudt.org/vocab/unit/KiloM>",
                             UnitOfMeasurement::KILOMETERS, unitValueGetter);
  checkEnumValueGetterFromId("<http://qudt.org/vocab/unit/MI>",
                             UnitOfMeasurement::MILES, unitValueGetter);
  checkEnumValueGetterFromId(
      "\"http://qudt.org/vocab/unit/M\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>",
      UnitOfMeasurement::METERS, unitValueGetter);
  checkEnumValueGetterFromId(
      "\"http://qudt.org/vocab/unit/KiloM\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>",
      UnitOfMeasurement::KILOMETERS, unitValueGetter);
  checkEnumValueGetterFromId(
      "\"http://qudt.org/vocab/unit/MI\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>",
      UnitOfMeasurement::MILES, unitValueGetter);

  checkEnumValueGetterFromId(
      "\"http://qudt.org/vocab/unit/example\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>",
      UnitOfMeasurement::UNKNOWN, unitValueGetter);

  checkEnumValueGetterFromId(
      "\"http://example.com\"^^<http://www.w3.org/2001/XMLSchema#anyURI>",
      UnitOfMeasurement::UNKNOWN, unitValueGetter);
  checkEnumValueGetterFromId("\"x\"", UnitOfMeasurement::UNKNOWN,
                             unitValueGetter);
  checkEnumValueGetterFromId("\"1.5\"^^<http://example.com>",
                             UnitOfMeasurement::UNKNOWN, unitValueGetter);
  checkEnumValueGetterFromId("\"http://qudt.org/vocab/unit/MI\"",
                             UnitOfMeasurement::UNKNOWN, unitValueGetter);

  // A word of a secondary vocabulary is resolved just like a word of the
  // vocabulary of the main index.
  checkEnumValueGetterFromSecondaryVocabId(
      secondaryUnitIri, UnitOfMeasurement::METERS, unitValueGetter);
  checkEnumValueGetterFromSecondaryVocabId(
      secondaryIri, UnitOfMeasurement::UNKNOWN, unitValueGetter);
  checkEnumValueGetterFromSecondaryVocabId(
      secondaryPlainLiteral, UnitOfMeasurement::UNKNOWN, unitValueGetter);
}

// Test that the `UnitOfMeasurementValueGetter` skips encoded values.
TEST(UnitOfMeasurementValueGetter, OperatorWithIdSkipEncodedValue) {
  sparqlExpression::detail::UnitOfMeasurementValueGetter getter;
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromBool(true), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromBool(false), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromInt(-50), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromInt(1000), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromDouble(1000.5),
                                         getter);
  checkEnumValueGetterFromIdEncodedValue(
      ValueId::makeFromGeoPoint(GeoPoint{20.0, 20.0}), getter);
}

// Test that the `UnitOfMeasurementValueGetter` turns a `LiteralOrIri` into the
// corresponding `UnitOfMeasurement` value.
TEST(UnitOfMeasurementValueGetter, OperatorWithLiteralOrIri) {
  sparqlExpression::detail::UnitOfMeasurementValueGetter unitValueGetter;
  checkEnumValueGetterFromLiteralOrIri("http://qudt.org/vocab/unit/M",
                                       UnitOfMeasurement::METERS,
                                       unitValueGetter);
  checkEnumValueGetterFromLiteralOrIri("http://qudt.org/vocab/unit/MI",
                                       UnitOfMeasurement::MILES,
                                       unitValueGetter);
  checkEnumValueGetterFromLiteralOrIri("http://qudt.org/vocab/unit/KiloM",
                                       UnitOfMeasurement::KILOMETERS,
                                       unitValueGetter);

  checkEnumValueGetterFromLiteralOrIri("http://qudt.org/vocab/unit/m",
                                       UnitOfMeasurement::UNKNOWN,
                                       unitValueGetter);
  checkEnumValueGetterFromLiteralOrIri("http://qudt.org/vocab/unit/",
                                       UnitOfMeasurement::UNKNOWN,
                                       unitValueGetter);
  checkEnumValueGetterFromLiteralOrIri(
      "http://example.com/", UnitOfMeasurement::UNKNOWN, unitValueGetter);
  checkEnumValueGetterFromLiteralOrIri("", UnitOfMeasurement::UNKNOWN,
                                       unitValueGetter);
  checkEnumValueGetterFromLiteralOrIri("x", UnitOfMeasurement::UNKNOWN,
                                       unitValueGetter);
}

// Test that the `CRSTypeValueGetter` turns IDs into the corresponding `CRSType`
// value.
TEST(CRSTypeValueGetter, OperatorWithId) {
  sparqlExpression::detail::CRSTypeValueGetter crsValueGetter;
  using CRSType = ::util::geo::CRSType;
  checkEnumValueGetterFromId("<http://www.opengis.net/def/crs/OGC/1.3/CRS84>",
                             CRSType::CRS84, crsValueGetter);
  checkEnumValueGetterFromId("<http://www.opengis.net/def/crs/EPSG/0/4326>",
                             CRSType::WGS84, crsValueGetter);
  checkEnumValueGetterFromId("<http://www.opengis.net/def/crs/EPSG/0/3857>",
                             CRSType::WEB_MERCATOR, crsValueGetter);
  checkEnumValueGetterFromId(
      "\"http://www.opengis.net/def/crs/OGC/1.3/CRS84\"^^<http://www.w3.org/"
      "2001/"
      "XMLSchema#anyURI>",
      CRSType::CRS84, crsValueGetter);
  checkEnumValueGetterFromId(
      "\"http://www.opengis.net/def/crs/EPSG/0/4326\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>",
      CRSType::WGS84, crsValueGetter);
  checkEnumValueGetterFromId(
      "\"http://www.opengis.net/def/crs/EPSG/0/3857\"^^<http://www.w3.org/2001/"
      "XMLSchema#anyURI>",
      CRSType::WEB_MERCATOR, crsValueGetter);
  checkEnumValueGetterFromId(
      "\"http://www.opengis.net/def/crs/EPSG/0/unsupported\"^^<http://"
      "www.w3.org/2001/"
      "XMLSchema#anyURI>",
      CRSType::UNSUPPORTED, crsValueGetter);

  checkEnumValueGetterFromId("\"x\"", CRSType::UNSUPPORTED, crsValueGetter);
  checkEnumValueGetterFromId("\"1.5\"^^<http://example.com>",
                             CRSType::UNSUPPORTED, crsValueGetter);

  // A word of a secondary vocabulary is resolved just like a word of the
  // vocabulary of the main index.
  checkEnumValueGetterFromSecondaryVocabId(secondaryCrsIri, CRSType::WGS84,
                                           crsValueGetter);
  checkEnumValueGetterFromSecondaryVocabId(
      secondaryUnitIri, CRSType::UNSUPPORTED, crsValueGetter);
  checkEnumValueGetterFromSecondaryVocabId(secondaryIri, CRSType::UNSUPPORTED,
                                           crsValueGetter);
  checkEnumValueGetterFromSecondaryVocabId(
      secondaryPlainLiteral, CRSType::UNSUPPORTED, crsValueGetter);
}

// Test that the `CRSTypeValueGetter` skips encoded values.
TEST(CRSTypeValueGetter, OperatorWithIdSkipEncodedValue) {
  sparqlExpression::detail::CRSTypeValueGetter getter;
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromBool(true), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromBool(false), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromInt(-50), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromInt(1000), getter);
  checkEnumValueGetterFromIdEncodedValue(ValueId::makeFromDouble(1000.5),
                                         getter);
  checkEnumValueGetterFromIdEncodedValue(
      ValueId::makeFromGeoPoint(GeoPoint{20.0, 20.0}), getter);
}

// Test that the `CRSTypeValueGetter` turns a `LiteralOrIri` into the
// corresponding `CRSType` value.
TEST(CRSTypeValueGetter, OperatorWithLiteralOrIri) {
  sparqlExpression::detail::CRSTypeValueGetter crsValueGetter;
  using CRSType = ::util::geo::CRSType;
  checkEnumValueGetterFromLiteralOrIri(
      "http://www.opengis.net/def/crs/OGC/1.3/CRS84", CRSType::CRS84,
      crsValueGetter);
  checkEnumValueGetterFromLiteralOrIri(
      "http://www.opengis.net/def/crs/EPSG/0/4326", CRSType::WGS84,
      crsValueGetter);
  checkEnumValueGetterFromLiteralOrIri(
      "http://www.opengis.net/def/crs/EPSG/0/3857", CRSType::WEB_MERCATOR,
      crsValueGetter);

  checkEnumValueGetterFromLiteralOrIri(
      "http://www.opengis.net/def/crs/EPSG/0/unsupported", CRSType::UNSUPPORTED,
      crsValueGetter);
  checkEnumValueGetterFromLiteralOrIri("http://www.opengis.net/def/crs/EPSG/0/",
                                       CRSType::UNSUPPORTED, crsValueGetter);
  checkEnumValueGetterFromLiteralOrIri("http://example.com/",
                                       CRSType::UNSUPPORTED, crsValueGetter);
  checkEnumValueGetterFromLiteralOrIri("", CRSType::UNSUPPORTED,
                                       crsValueGetter);
  checkEnumValueGetterFromLiteralOrIri("x", CRSType::UNSUPPORTED,
                                       crsValueGetter);
}

// _____________________________________________________________________________
TEST(GeometryInfoValueGetterTest, OperatorWithVocabIdOrLiteral) {
  GeoInfoTester t;
  auto noGeoInfo = geoInfoMatcher(std::nullopt);
  static constexpr std::string_view line =
      "\"LINESTRING(2 2, 4 4)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  t.checkFromLocalAndNormalVocabAndLiteral(
      std::string{line},
      geoInfoMatcher(ad_utility::GeometryInfo{2,
                                              {{2, 2}, {4, 4}},
                                              {3, 3},
                                              {1},
                                              SourceCrsType{1},
                                              getLengthForTesting(line),
                                              MetricArea{0}}));
  static constexpr std::string_view polygon =
      "\"POLYGON((2 4, 4 4, 4 2, 2 2))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  t.checkFromLocalAndNormalVocabAndLiteral(
      std::string{polygon},
      geoInfoMatcher(ad_utility::GeometryInfo{3,
                                              {{2, 2}, {4, 4}},
                                              {3, 3},
                                              {1},
                                              SourceCrsType{1},
                                              getLengthForTesting(polygon),
                                              getAreaForTesting(polygon)}));
  static constexpr std::string_view lineWGS84 =
      "\"<http://www.opengis.net/def/crs/EPSG/0/4326> LINESTRING(2 3, 4 5)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  t.checkFromLocalAndNormalVocabAndLiteral(
      std::string{lineWGS84},
      geoInfoMatcher(ad_utility::GeometryInfo{2,
                                              {{2, 3}, {4, 5}},
                                              {3, 4},
                                              {1},
                                              SourceCrsType{2},
                                              getLengthForTesting(lineWGS84),
                                              MetricArea{0}}));
  t.checkFromLocalAndNormalVocabAndLiteral("\"someType\"^^<someType>",
                                           noGeoInfo);
  t.checkFromLocalAndNormalVocabAndLiteral("\"noType\"", noGeoInfo);
  t.checkFromLocalAndNormalVocabAndLiteral("<https://example.com/test>",
                                           noGeoInfo);

  // The WKT literals of a secondary vocabulary are parsed just like those of
  // the vocabulary of the main index. NOTE: The placeholder
  // `SecondaryVocabulary` stores no precomputed `GeometryInfo`, so it is
  // computed from the string.
  t.checkFromSecondaryVocab(secondaryWktLiteral,
                            geoInfoMatcher(ad_utility::GeometryInfo{
                                2,
                                {{6, 6}, {8, 8}},
                                {7, 7},
                                {1},
                                SourceCrsType{1},
                                getLengthForTesting(secondaryWktLiteral),
                                MetricArea{0}}));
  t.checkFromSecondaryVocab(secondaryPlainLiteral, noGeoInfo);
  t.checkFromSecondaryVocab(secondaryIri, noGeoInfo);
}

// Build an index that contains the WKT literal `lit`, with the given vocabulary
// type and with or without the geometry store, and apply the
// `GeometryInfoValueGetter` for `RequestedInfo` to its id.
template <typename RequestedInfo>
std::optional<RequestedInfo> getGeoInfoFromIndex(
    std::string_view lit, ad_utility::VocabularyType::Enum type,
    bool buildGeometryStore = false) {
  ad_utility::testing::TestIndexConfig config{
      absl::StrCat("<s> <p> ", lit, " .")};
  config.vocabularyType = ad_utility::VocabularyType{type};
  config.buildGeometryStore = buildGeometryStore;
  TestContextWithGivenTTl testContext{std::move(config)};
  VocabIndex idx;
  AD_CORRECTNESS_CHECK(testContext.qec->getIndex().getVocab().getId(lit, &idx));
  return sparqlExpression::detail::GeometryInfoValueGetter<RequestedInfo>{}(
      ValueId::makeFromVocabIndex(idx), &testContext.context);
}

// Test that a WKT literal that only the lenient parsing mode accepts has no
// geometry info, with and without a `GeoVocabulary` and as a plain literal.
TEST(GeometryInfoValueGetterTest, LenientOnlyWkt) {
  // A literal with a non-numeric coordinate, which the lenient mode skips.
  static constexpr std::string_view lit =
      "\"LINESTRING(2 2, 3 a, 4 4)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  using Getter = sparqlExpression::detail::GeometryInfoValueGetter<
      ad_utility::GeometryInfo>;
  // The literal is parsed strictly, both when building the `GeoVocabulary` and
  // when there is no precomputed geometry info, so the geometry is invalid.
  EXPECT_EQ(
      getGeoInfoFromIndex<ad_utility::GeometryInfo>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      std::nullopt);
  EXPECT_EQ(getGeoInfoFromIndex<ad_utility::GeometryInfo>(
                lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
            std::nullopt);
  // The same holds for a literal that is not in the vocabulary.
  EXPECT_EQ(
      Getter{}(
          ad_utility::triple_component::LiteralOrIri::fromStringRepresentation(
              std::string{lit}),
          nullptr),
      std::nullopt);
}

// Test that a valid WKT literal without precomputed geometry info gets its
// geometry type from the string, with and without a `GeoVocabulary`.
TEST(GeometryInfoValueGetterTest, ValidWktWithoutGeometryInfo) {
  // An empty geometry, which has no bounding box or centroid and hence no
  // `GeometryInfo` in the `GeoVocabulary`.
  static constexpr std::string_view lit =
      "\"LINESTRING EMPTY\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  // The type is a `LineString` with both vocabulary types.
  auto expected = ad_utility::GeometryType{2};
  EXPECT_EQ(
      getGeoInfoFromIndex<ad_utility::GeometryType>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      expected);
  EXPECT_EQ(getGeoInfoFromIndex<ad_utility::GeometryType>(
                lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
            expected);
}

// Test that a valid WKT literal with precomputed geometry info gets its source
// CRS, its geometry type and its centroid and bounding box with source CRS from
// the `GeoVocabulary`, with the same values as computed from the string without
// a `GeoVocabulary`.
TEST(GeometryInfoValueGetterTest, ValidWktWithGeometryInfo) {
  // A line with an explicit WGS84 CRS, which the `GeoVocabulary` stores.
  static constexpr std::string_view lit =
      "\"<http://www.opengis.net/def/crs/EPSG/0/4326> LINESTRING(2 3, 4 5)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  // The source CRS is WGS84 (type 2) with both vocabulary types.
  EXPECT_EQ(
      getGeoInfoFromIndex<SourceCrsType>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      SourceCrsType{2});
  EXPECT_EQ(getGeoInfoFromIndex<SourceCrsType>(
                lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
            SourceCrsType{2});
  // The geometry type is a `LineString` with both vocabulary types.
  auto expected = ad_utility::GeometryType{2};
  EXPECT_EQ(
      getGeoInfoFromIndex<ad_utility::GeometryType>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      expected);
  EXPECT_EQ(getGeoInfoFromIndex<ad_utility::GeometryType>(
                lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
            expected);

  // The centroid and the bounding box come with the source CRS WGS84, with both
  // vocabulary types.
  auto expectedCentroid = withSourceCrsNear<Centroid>(
      WithSourceCrs<Centroid>{Centroid{3, 4}, SourceCrsType{2}});
  auto expectedBoundingBox =
      withSourceCrsNear<BoundingBox>(WithSourceCrs<BoundingBox>{
          BoundingBox{{2, 3}, {4, 5}}, SourceCrsType{2}});
  EXPECT_THAT(
      getGeoInfoFromIndex<WithSourceCrs<Centroid>>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      expectedCentroid);
  EXPECT_THAT(getGeoInfoFromIndex<WithSourceCrs<Centroid>>(
                  lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
              expectedCentroid);
  EXPECT_THAT(
      getGeoInfoFromIndex<WithSourceCrs<BoundingBox>>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      expectedBoundingBox);
  EXPECT_THAT(getGeoInfoFromIndex<WithSourceCrs<BoundingBox>>(
                  lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
              expectedBoundingBox);
}

// Test that a WKT literal has a geometry store ID only in a `GeoVocabulary`
// whose writers build the geometry store, not without the store, not in
// another vocabulary and not as a plain literal.
TEST(GeometryInfoValueGetterTest, GeometryStoreId) {
  // A line across several boxes of the grid of `libspatialjoin`, which the
  // geometry store stores (see `GeoVocabulary::parseGeometries`).
  static constexpr std::string_view lit =
      "\"LINESTRING(2 3, 4 5)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  using ad_utility::GeometryStoreId;

  // In a `GeoVocabulary`, it has an ID only if the store is built.
  EXPECT_TRUE(
      getGeoInfoFromIndex<GeometryStoreId>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit, true)
          .has_value());
  EXPECT_EQ(
      getGeoInfoFromIndex<GeometryStoreId>(
          lit, ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit),
      std::nullopt);

  // In another vocabulary and as a plain literal, it has no ID.
  EXPECT_EQ(getGeoInfoFromIndex<GeometryStoreId>(
                lit, ad_utility::VocabularyType::Enum::OnDiskCompressed),
            std::nullopt);
  EXPECT_EQ(
      sparqlExpression::detail::GeometryInfoValueGetter<GeometryStoreId>{}(
          ad_utility::triple_component::LiteralOrIri::fromStringRepresentation(
              std::string{lit}),
          nullptr),
      std::nullopt);
}

// _____________________________________________________________________________
TEST(GeometryInfoValueGetterTest, OperatorWithIdGeoPoint) {
  GeoInfoTester t;
  auto noGeoInfo = geoInfoMatcher(std::nullopt);
  t.checkFromValueId(ValueId::makeFromGeoPoint({3, 2}),
                     geoInfoMatcher(GeometryInfo{1,
                                                 {{3, 2}, {3, 2}},
                                                 {3, 2},
                                                 {1},
                                                 SourceCrsType{1},
                                                 ad_utility::MetricLength{0},
                                                 MetricArea{0}}));
  t.checkFromValueId(ValueId::makeUndefined(), noGeoInfo);
  t.checkFromValueId(ValueId::makeFromBool(true), noGeoInfo);
  t.checkFromValueId(ValueId::makeFromInt(42), noGeoInfo);
  t.checkFromValueId(ValueId::makeFromDouble(42.01), noGeoInfo);
}

// _____________________________________________________________________________
TEST(GeometryInfoValueGetterTest, OperatorWithUnrelatedId) {
  GeoInfoTester t;
  auto noGeoInfo = geoInfoMatcher(std::nullopt);
  t.checkFromValueId(
      ValueId::makeFromTripleTermIndex(TripleTermIndex::make(17)), noGeoInfo);
  t.checkFromValueId(ValueId::makeUndefined(), noGeoInfo);
  t.checkFromValueId(ValueId::makeFromBool(true), noGeoInfo);
  t.checkFromValueId(ValueId::makeFromInt(42), noGeoInfo);
  t.checkFromValueId(ValueId::makeFromDouble(42.01), noGeoInfo);
}

// _____________________________________________________________________________
TEST(GeoPointOrWktValueGetterTest, OperatorWithIdGeoPoint) {
  GeoPointOrWktTester t;

  GeoPoint p1{20, 30};
  auto p1id = ValueId::makeFromGeoPoint(p1);
  t.checkFromValueId(p1id, geoPointOrWktMatcher(p1));

  GeoPoint p2{0, 0};
  auto p2id = ValueId::makeFromGeoPoint(p2);
  t.checkFromValueId(p2id, geoPointOrWktMatcher(p2));

  auto noGeoInfoOrWkt = geoPointOrWktMatcher(std::nullopt);
  t.checkFromValueId(
      ValueId::makeFromTripleTermIndex(TripleTermIndex::make(17)),
      noGeoInfoOrWkt);
  t.checkFromValueId(ValueId::makeUndefined(), noGeoInfoOrWkt);
  t.checkFromValueId(ValueId::makeFromBool(true), noGeoInfoOrWkt);
  t.checkFromValueId(ValueId::makeFromInt(42), noGeoInfoOrWkt);
  t.checkFromValueId(ValueId::makeFromDouble(42.01), noGeoInfoOrWkt);
}

// _____________________________________________________________________________
TEST(GeoPointOrWktValueGetterTest, OperatorWithLit) {
  checkGeoPointOrWktFromLocalAndNormalVocabAndLiteralForValid(
      "\"LINESTRING(2 2, 4 4)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
  checkGeoPointOrWktFromLocalAndNormalVocabAndLiteralForValid(
      "\"POLYGON((2 4, 4 4, 4 2, 2 2))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>");

  GeoPointOrWktTester t;
  auto noGeoInfoOrWkt = geoPointOrWktMatcher(std::nullopt);
  t.checkFromLocalAndNormalVocabAndLiteral("\"someType\"^^<someType>",
                                           noGeoInfoOrWkt);
  t.checkFromLocalAndNormalVocabAndLiteral("\"noType\"", noGeoInfoOrWkt);
  t.checkFromLocalAndNormalVocabAndLiteral("<https://example.com/test>",
                                           noGeoInfoOrWkt);

  // A WKT literal of a secondary vocabulary is returned as it is, just like
  // one of the vocabulary of the main index.
  t.checkFromSecondaryVocab(secondaryWktLiteral,
                            geoPointOrWktMatcher(secondaryWktLiteral));
  t.checkFromSecondaryVocab(secondaryPlainLiteral, noGeoInfoOrWkt);
  t.checkFromSecondaryVocab(secondaryIri, noGeoInfoOrWkt);
}

// _____________________________________________________________________________
TEST(IntValueGetterTest, OperatorWithId) {
  IntValueGetterTester t;
  t.checkFromValueId(ValueId::makeFromInt(42), Eq(42));
  t.checkFromValueId(ValueId::makeFromInt(-500), Eq(-500));
  t.checkFromValueId(ValueId::makeFromBool(true), Eq(std::nullopt));
  t.checkFromValueId(ValueId::makeUndefined(), Eq(std::nullopt));
  t.checkFromValueId(ValueId::makeFromDouble(4.5), Eq(std::nullopt));
  t.checkFromValueId(ValueId::makeFromGeoPoint({3, 4}), Eq(std::nullopt));
  // No word of a vocabulary is an integer, not even a word of a secondary
  // vocabulary.
  t.checkFromAllSecondaryVocabWords(Eq(std::nullopt));
}

// _____________________________________________________________________________
TEST(IntValueGetterTest, OperatorWithLit) {
  IntValueGetterTester t;
  auto noInt = Eq(std::nullopt);
  t.checkFromLocalAndNormalVocabAndLiteral("\"someType\"^^<someType>", noInt);
  t.checkFromLocalAndNormalVocabAndLiteral("\"noType\"", noInt);
  t.checkFromLocalAndNormalVocabAndLiteral("<https://example.com/test>", noInt);
}

// _____________________________________________________________________________
TEST(NumericOrDateValueGetterTest, OperatorWithId) {
  NumericOrDateValueGetterTester t;
  auto expectDouble = [](double value)
      -> Matcher<std::optional<sparqlExpression::detail::NumericOrDateValue>> {
    return Optional(VariantWith<double>(DoubleNear(value, 0.01)));
  };
  auto expectInt = [](int64_t value)
      -> Matcher<std::optional<sparqlExpression::detail::NumericOrDateValue>> {
    return Optional(VariantWith<int64_t>(Eq(value)));
  };
  auto expectDateYearOrDuration = [](DateYearOrDuration value)
      -> Matcher<std::optional<sparqlExpression::detail::NumericOrDateValue>> {
    return Optional(VariantWith<DateYearOrDuration>(Eq(value)));
  };

  t.checkFromValueId(ValueId::makeFromInt(-42), expectInt(-42));
  t.checkFromValueId(ValueId::makeFromDouble(50.2), expectDouble(50.2));
  t.checkFromValueId(ValueId::makeFromBool(true), expectInt(1));
  t.checkFromValueId(
      ValueId::makeFromDate(DateYearOrDuration(Date(2013, 5, 16))),
      expectDateYearOrDuration(DateYearOrDuration(Date(2013, 5, 16))));
  t.checkFromValueId(
      ValueId::makeFromDate(DateYearOrDuration(
          DayTimeDuration(DayTimeDuration::Type::Positive, 102))),
      expectDateYearOrDuration(DateYearOrDuration(
          DayTimeDuration(DayTimeDuration::Type::Positive, 102))));
  auto isNotNumeric =
      Optional(VariantWith<sparqlExpression::detail::NotNumeric>(_));
  t.checkFromValueId(
      ValueId::makeFromTripleTermIndex(TripleTermIndex::make(17)),
      isNotNumeric);
  t.checkFromValueId(ValueId::makeUndefined(), isNotNumeric);
  t.checkFromValueId(ValueId::makeFromGeoPoint({3, 4}), isNotNumeric);

  // `LiteralOrIri`.
  t.checkFromLocalAndNormalVocabAndLiteral("\"someType\"^^<someType>",
                                           isNotNumeric);
  t.checkFromLocalAndNormalVocabAndLiteral("\"noType\"", isNotNumeric);
  t.checkFromLocalAndNormalVocabAndLiteral("<https://example.com/test>",
                                           isNotNumeric);

  // No word of a secondary vocabulary is numeric either.
  t.checkFromAllSecondaryVocabWords(isNotNumeric);
}

// The value getters below had no test of their own in this file yet. Each of
// them is now tested for an `Id` of every `Datatype` (including the
// `SecondaryVocabIndex` of a secondary vocabulary), using the fixture below.

// A test fixture that provides an `Id` of every `Datatype` that a value getter
// can encounter, together with the context in which those `Id`s are valid (see
// `AllDatatypesTestContext`). The `Id`s are created once per test, such that
// the tests below can simply use them.
class ValueGetterFixture : public ::testing::Test {
 protected:
  AllDatatypesTestContext context_;

  // The `Id`s that encode their value directly in the `Id`.
  Id undefined_ = Id::makeUndefined();
  Id boolTrue_ = Id::makeFromBool(true);
  Id boolFalse_ = Id::makeFromBool(false);
  Id int_ = Id::makeFromInt(42);
  Id intZero_ = Id::makeFromInt(0);
  Id double_ = Id::makeFromDouble(4.5);
  Id doubleZero_ = Id::makeFromDouble(0.0);
  Id date_ = Id::makeFromDate(DateYearOrDuration{Date{2013, 5, 16}});
  Id geoPoint_ = Id::makeFromGeoPoint(GeoPoint{3, 4});

  // The `Id`s that point into a data structure of the index, but that denote
  // neither a literal nor an IRI of its vocabulary. NOTE: The knowledge graph
  // contains no blank node, so `blankNode_` must only be used with a value
  // getter that does not resolve it. That is the case for every getter below:
  // all of them either ignore that datatype outright, or resolve it via
  // `idToStringAndType` with `returnOnlyLiterals`, which discards it before the
  // lookup.
  Id blankNode_ = Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0));
  Id textRecord_ = Id::makeFromTextRecordIndex(TextRecordIndex::make(0));
  Id wordVocab_ = Id::makeFromWordVocabIndex(WordVocabIndex::make(0));
  Id tripleTerm_ = Id::makeFromTripleTermIndex(TripleTermIndex::make(17));

  // An IRI that is encoded directly in the `Id`.
  Id encodedIri_ = context_.encodedIriId();

  // The words of the vocabulary of the index.
  Id plainLiteral_ = context_.getId(vocabPlainLiteral);
  Id typedLiteral_ = context_.getId(vocabTypedLiteral);
  Id langLiteral_ = context_.getId(vocabLangLiteral);
  Id wktLiteral_ = context_.getId(vocabWktLiteral);
  Id iri_ = context_.getId(vocabIri);

  // The same kinds of word, but from the secondary vocabulary.
  Id secondaryEmptyLiteral_ = context_.secondaryVocabId(secondaryEmptyLiteral);
  Id secondaryPlainLiteral_ = context_.secondaryVocabId(secondaryPlainLiteral);
  Id secondaryTypedLiteral_ = context_.secondaryVocabId(secondaryTypedLiteral);
  Id secondaryLangLiteral_ = context_.secondaryVocabId(secondaryLangLiteral);
  Id secondaryWktLiteral_ = context_.secondaryVocabId(secondaryWktLiteral);
  Id secondaryIri_ = context_.secondaryVocabId(secondaryIri);

  // And from the local vocabulary, which holds the words that are contained in
  // none of the vocabularies of the index.
  Id localEmptyLiteral_ = context_.localVocabId("\"\"");
  Id localPlainLiteral_ = context_.localVocabId("\"noLocalType\"");
  Id localTypedLiteral_ =
      context_.localVocabId("\"someLocalType\"^^<someType>");
  Id localLangLiteral_ = context_.localVocabId("\"withLocalLang\"@en");
  Id localIri_ = context_.localVocabId("<https://example.com/local>");

  // The `Id`s of the plain literals of the three vocabularies that store
  // strings, together with the content of the literal.
  std::vector<std::pair<Id, std::string>> plainLiterals_{
      {plainLiteral_, "noVocabType"},
      {localPlainLiteral_, "noLocalType"},
      {secondaryPlainLiteral_, "noSecondaryType"}};
  // The same for the literals with a datatype or a language tag, and for the
  // IRIs.
  std::vector<std::pair<Id, std::string>> typedLiterals_{
      {typedLiteral_, "someVocabType"},
      {localTypedLiteral_, "someLocalType"},
      {secondaryTypedLiteral_, "someSecondaryType"}};
  std::vector<std::pair<Id, std::string>> langLiterals_{
      {langLiteral_, "withVocabLang"},
      {localLangLiteral_, "withLocalLang"},
      {secondaryLangLiteral_, "withSecondaryLang"}};
  std::vector<std::pair<Id, std::string>> iris_{
      {iri_, "https://example.com/vocab"},
      {localIri_, "https://example.com/local"},
      {secondaryIri_, "https://example.com/secondary"}};

  // Apply the `ValueGetter` to `id` in the context of this fixture.
  template <typename ValueGetter>
  auto get(Id id) {
    return ValueGetter{}(id, &context_.context);
  }

  // Check that the `ValueGetter` maps every `Id` in `ids` to a value that
  // matches `expected`.
  template <typename ValueGetter, typename Matcher>
  void expectAll(std::initializer_list<Id> ids, const Matcher& expected,
                 ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    for (Id id : ids) {
      EXPECT_THAT(get<ValueGetter>(id), expected) << id;
    }
  }

  // Same as `expectAll` above, but for the `Id`s of the given words (see
  // `plainLiterals_` and friends above), where the expected value depends on
  // the content of the word: `makeMatcher` is called with that content.
  template <typename ValueGetter, typename MatcherFactory>
  void expectAllWords(
      const std::vector<std::pair<Id, std::string>>& words,
      const MatcherFactory& makeMatcher,
      ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    for (const auto& [id, content] : words) {
      EXPECT_THAT(get<ValueGetter>(id), makeMatcher(content)) << content;
    }
  }
};

// One fixture per value getter, such that each test suite below is named after
// the getter that it tests.
class NumericValueGetterTest : public ValueGetterFixture {};
class EffectiveBooleanValueGetterTest : public ValueGetterFixture {};
class DatatypeValueGetterTest : public ValueGetterFixture {};
class LanguageTagValueGetterTest : public ValueGetterFixture {};
class ToNumericValueGetterTest : public ValueGetterFixture {};
class IsIriAndIsLiteralValueGetterTest : public ValueGetterFixture {};
class IriOrUriValueGetterTest : public ValueGetterFixture {};

// _____________________________________________________________________________
TEST_F(NumericValueGetterTest, OperatorWithId) {
  using namespace sparqlExpression::detail;
  using Getter = NumericValueGetter;
  EXPECT_THAT(get<Getter>(int_), VariantWith<int64_t>(42));
  EXPECT_THAT(get<Getter>(double_), VariantWith<double>(DoubleNear(4.5, 0.01)));
  EXPECT_THAT(get<Getter>(boolTrue_), VariantWith<int64_t>(1));
  EXPECT_THAT(get<Getter>(boolFalse_), VariantWith<int64_t>(0));
  // Nothing else is numeric, in particular no word of one of the three
  // vocabularies that store strings, and no encoded IRI.
  expectAll<Getter>({undefined_, date_, geoPoint_, blankNode_, textRecord_,
                     wordVocab_, encodedIri_, plainLiteral_, localPlainLiteral_,
                     secondaryPlainLiteral_, wktLiteral_, secondaryWktLiteral_,
                     iri_, localIri_, secondaryIri_, tripleTerm_},
                    VariantWith<NotNumeric>(_));
}

// _____________________________________________________________________________
TEST_F(EffectiveBooleanValueGetterTest, OperatorWithId) {
  using Getter = sparqlExpression::detail::EffectiveBooleanValueGetter;
  using Result = Getter::Result;
  // Numbers are `true` iff they are not zero, booleans are themselves. A word
  // of a local or a secondary vocabulary is `true` iff its content is not
  // empty. The remaining datatypes are unconditionally `true`, except for the
  // ones that have no truth value at all.
  expectAll<Getter>({int_,
                     double_,
                     boolTrue_,
                     plainLiteral_,
                     typedLiteral_,
                     langLiteral_,
                     wktLiteral_,
                     iri_,
                     localPlainLiteral_,
                     localTypedLiteral_,
                     localLangLiteral_,
                     localIri_,
                     secondaryPlainLiteral_,
                     secondaryTypedLiteral_,
                     secondaryLangLiteral_,
                     secondaryWktLiteral_,
                     secondaryIri_,
                     encodedIri_,
                     date_,
                     geoPoint_,
                     textRecord_,
                     wordVocab_},
                    Eq(Result::True));
  expectAll<Getter>(
      {intZero_, doubleZero_, boolFalse_, Id::makeFromDouble(std::nan("")),
       localEmptyLiteral_, secondaryEmptyLiteral_},
      Eq(Result::False));
  // A triple term is a bound RDF term, but its EBV is an error because it is
  // not a literal (SPARQL 1.2 section 17.2.3).
  expectAll<Getter>({undefined_, blankNode_, tripleTerm_}, Eq(Result::Undef));
}

// _____________________________________________________________________________
TEST_F(DatatypeValueGetterTest, OperatorWithId) {
  using Getter = sparqlExpression::detail::DatatypeValueGetter;
  using Iri = ad_utility::triple_component::Iri;
  auto iriMatcher = [](std::string_view iri) {
    return Optional(Iri::fromIrirefWithoutBrackets(iri));
  };
  // The datatypes of the values that are encoded directly in the `Id`.
  EXPECT_THAT(get<Getter>(boolTrue_), iriMatcher(XSD_BOOLEAN_TYPE));
  EXPECT_THAT(get<Getter>(int_), iriMatcher(XSD_INT_TYPE));
  EXPECT_THAT(get<Getter>(double_), iriMatcher(XSD_DOUBLE_TYPE));
  EXPECT_THAT(get<Getter>(geoPoint_), iriMatcher(GEO_WKT_LITERAL));
  EXPECT_THAT(get<Getter>(date_),
              iriMatcher(date_.getDate().toStringAndType().second));

  // For a word of one of the three vocabularies that store strings, the
  // datatype is the one of the literal, `xsd:string` if it has none, or
  // `rdf:langString` if it has a language tag.
  // The datatype is the same for all the words of one group, so ignore the
  // content that `expectAllWords` passes to the matcher factory.
  auto ignoreContent = [](auto matcher) {
    return [matcher](const std::string&) { return matcher; };
  };
  expectAllWords<Getter>(plainLiterals_, ignoreContent(iriMatcher(XSD_STRING)));
  expectAllWords<Getter>(typedLiterals_, ignoreContent(iriMatcher("someType")));
  expectAllWords<Getter>(langLiterals_,
                         ignoreContent(iriMatcher(RDF_LANGTAG_STRING)));
  expectAll<Getter>({wktLiteral_, secondaryWktLiteral_},
                    iriMatcher(GEO_WKT_LITERAL));

  // An IRI has no datatype, and neither have the remaining datatypes.
  expectAllWords<Getter>(iris_, ignoreContent(Eq(std::nullopt)));
  expectAll<Getter>({encodedIri_, undefined_, blankNode_, textRecord_,
                     wordVocab_, tripleTerm_},
                    Eq(std::nullopt));
}

// _____________________________________________________________________________
// NOTE: There are additional tests for this getter in the `LanguageTagGetter`
// suite in `LanguageExpressionsTest.cpp`, which covers the words of the
// vocabulary of the index and of a local vocabulary.
TEST_F(LanguageTagValueGetterTest, OperatorWithId) {
  using Getter = sparqlExpression::detail::LanguageTagValueGetter;
  // Only a literal with a language tag has one.
  expectAllWords<Getter>(langLiterals_, [](const std::string&) {
    return Optional(std::string{"en"});
  });
  // For a literal without a language tag the standard requires the empty
  // string, and the values that are encoded directly in the `Id` all are
  // literals.
  expectAll<Getter>(
      {boolTrue_, int_, double_, date_, geoPoint_, plainLiteral_, typedLiteral_,
       wktLiteral_, localEmptyLiteral_, localPlainLiteral_, localTypedLiteral_,
       secondaryEmptyLiteral_, secondaryPlainLiteral_, secondaryTypedLiteral_,
       secondaryWktLiteral_},
      Optional(::testing::IsEmpty()));
  // An IRI is not a literal, so it has no language tag at all, and neither have
  // the remaining datatypes.
  expectAll<Getter>({iri_, localIri_, secondaryIri_, encodedIri_, undefined_,
                     blankNode_, textRecord_, wordVocab_, tripleTerm_},
                    Eq(std::nullopt));
}

// _____________________________________________________________________________
TEST_F(ToNumericValueGetterTest, OperatorWithId) {
  using Getter = sparqlExpression::detail::ToNumericValueGetter;
  EXPECT_THAT(get<Getter>(int_), VariantWith<int64_t>(42));
  EXPECT_THAT(get<Getter>(double_), VariantWith<double>(DoubleNear(4.5, 0.01)));
  EXPECT_THAT(get<Getter>(boolTrue_), VariantWith<int64_t>(1));
  EXPECT_THAT(get<Getter>(geoPoint_),
              VariantWith<std::string>(
                  geoPoint_.getGeoPoint().toStringRepresentation()));

  // For a literal of one of the three vocabularies that store strings, the
  // getter falls back to its content.
  for (const auto& literals : {plainLiterals_, typedLiterals_, langLiterals_}) {
    expectAllWords<Getter>(literals, [](const std::string& content) {
      return VariantWith<std::string>(content);
    });
  }

  // An IRI is not a literal, so there is nothing to convert, and the remaining
  // datatypes have no string representation that this getter uses.
  expectAll<Getter>({iri_, localIri_, secondaryIri_, encodedIri_, undefined_,
                     date_, blankNode_, textRecord_, wordVocab_, tripleTerm_},
                    VariantWith<std::monostate>(_));
}

// _____________________________________________________________________________
TEST_F(IsIriAndIsLiteralValueGetterTest, OperatorWithId) {
  using namespace sparqlExpression::detail;
  auto expectIsIriAndIsLiteral = [this](std::initializer_list<Id> ids,
                                        bool isIri, bool isLiteral) {
    expectAll<IsIriValueGetter>(ids, Eq(Id::makeFromBool(isIri)));
    expectAll<IsLiteralValueGetter>(ids, Eq(Id::makeFromBool(isLiteral)));
  };
  // The literals of the three vocabularies that store strings.
  //
  // NOTE: `wktLiteral_` (the WKT literal of the vocabulary of the index) is
  // deliberately absent, because `Vocabulary::isLiteral` misclassifies it as
  // soon as that vocabulary is geo-split (which `makeTestIndex` chooses at
  // random unless the vocabulary type is set explicitly):
  // `Vocabulary::prefixRanges` describes the literals by a single contiguous
  // range of indices, but the indices of a `SplitVocabulary` are
  // marker-encoded, so the words of the geo sub-vocabulary lie far outside that
  // range. The WKT literal of the secondary vocabulary is unaffected, because
  // that vocabulary does not split its words.
  // TODO<joka921> Fix that bug, then add `wktLiteral_` here.
  expectIsIriAndIsLiteral(
      {plainLiteral_, typedLiteral_, langLiteral_, localEmptyLiteral_,
       localPlainLiteral_, localTypedLiteral_, localLangLiteral_,
       secondaryEmptyLiteral_, secondaryPlainLiteral_, secondaryTypedLiteral_,
       secondaryLangLiteral_, secondaryWktLiteral_},
      false, true);
  // Their IRIs, and the IRIs that are encoded directly in the `Id`.
  expectIsIriAndIsLiteral({iri_, localIri_, secondaryIri_, encodedIri_}, true,
                          false);
  // The values that are encoded directly in the `Id` are literals.
  expectIsIriAndIsLiteral({boolTrue_, int_, double_, date_, geoPoint_}, false,
                          true);
  // The remaining datatypes are neither.
  expectIsIriAndIsLiteral({blankNode_, textRecord_, wordVocab_}, false, false);
  // A triple term is bound, but is neither an IRI nor a literal.
  expectIsIriAndIsLiteral({tripleTerm_}, false, false);
  // An unbound argument is an error.
  expectAll<IsIriValueGetter>({undefined_}, Eq(Id::makeUndefined()));
  expectAll<IsLiteralValueGetter>({undefined_}, Eq(Id::makeUndefined()));
}

// _____________________________________________________________________________
TEST_F(IriOrUriValueGetterTest, OperatorWithId) {
  using Getter = sparqlExpression::detail::IriOrUriValueGetter;
  // The getter turns a literal or an IRI into an IRI, which is a plain
  // `LiteralOrIri`. It is only converted to an `Id` or a `LocalVocabEntry`
  // later (see `promoteToLocalVocabEntry`), which also encodes it if possible.
  using ad_utility::triple_component::LiteralOrIri;
  auto isIriEntry = [](const std::string& expected) {
    return VariantWith<LiteralOrIri>(
        AD_PROPERTY(LiteralOrIri, toStringRepresentation,
                    Eq(absl::StrCat("<", expected, ">"))));
  };
  for (const auto& words : {plainLiterals_, typedLiterals_, iris_}) {
    expectAllWords<Getter>(words, isIriEntry);
  }
  EXPECT_THAT(get<Getter>(encodedIri_),
              isIriEntry("https://encoded.example.com/123"));

  // For all the other datatypes there is no IRI, which the getter signals with
  // an undefined `Id`.
  expectAll<Getter>({undefined_, boolTrue_, int_, double_, date_, geoPoint_,
                     blankNode_, textRecord_, wordVocab_, tripleTerm_},
                    VariantWith<Id>(Eq(Id::makeUndefined())));
}
};  // namespace
