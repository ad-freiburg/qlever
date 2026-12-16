// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "./SpatialJoinPrefilterTestHelpers.h"
#include "./SpatialJoinTestHelpers.h"
#include "engine/spatialJoinAlgorithms/LibspatialjoinAlgorithm.h"

// _____________________________________________________________________________
namespace {

using namespace SpatialJoinPrefilterTestHelpers;
using enum SpatialJoinType::Enum;

// Each of the following tests creates a `QueryExecutionContext` on a
// `GeoVocabulary` which holds various carefully selected literals. It
// then performs a spatial join and examines the result as well as the
// prefiltering during the geometry parsing.

// _____________________________________________________________________________
TEST(SpatialJoinTest, BoundingBoxPrefilterNoIntersections) {
  // Case 1: No intersections
  // Left: Three geometries in Germany (3x Freiburg)
  // Right: Three geometries outside of Germany (London, Paris, New York)
  auto kg = buildLibSJTestDataset();
  auto qec = buildQec(kg, true);
  auto [vMap, nMap] = resolveValIdTable(qec, 6);

  // With prefilter: No results but one entire side gets filtered out by
  // bounding box
  SweeperTestResult testResult;
  runParsingAndSweeper(qec, "de", "other", LibSpatialJoinConfig{INTERSECTS},
                       testResult, true);
  checkSweeperTestResult(vMap, testResult,
                         {{}, boundingBoxGermanPlaces, {}, 3, 3, 3, 0},
                         INTERSECTS, true);

  // Without prefilter: No results but everything has to be checked
  SweeperTestResult testResultNoFilter;
  runParsingAndSweeper(qec, "de", "other", LibSpatialJoinConfig{INTERSECTS},
                       testResultNoFilter, false);
  checkSweeperTestResult(
      vMap, testResultNoFilter,
      {{}, boundingBoxGermanPlaces, boundingBoxOtherPlaces, 6, 0, 3, 3},
      INTERSECTS, true);
}

// _____________________________________________________________________________
TEST(SpatialJoinTest, BoundingBoxPrefilterIntersectsCoversAndNonIntersects) {
  // Case 2: Intersections, coverage and non-intersection
  // Left: University Freiburg, Campus Faculty of Engineering
  // Right: Three geometries in Freiburg: Road through the campus (intersection,
  // but not contained), main building on campus (contained) and Freiburg
  // Minster (no intersection)
  auto kg = buildLibSJTestDataset(false, true, true);
  auto qec = buildQec(kg, true);

  auto [vMap, nMap] = resolveValIdTable(qec, 7);

  auto vIdCampus = getValId(nMap, "uni-separate");
  auto vIdGkAllee = getValId(nMap, "gk-allee");
  auto vIdUni = getValId(nMap, "uni");
  auto vIdMinster = getValId(nMap, "minster");

  // Intersects: Campus intersects road and main building
  SweeperTestResult testResultIntersects;
  runParsingAndSweeper(qec, "uni-separate", "de",
                       LibSpatialJoinConfig{INTERSECTS}, testResultIntersects,
                       true);
  checkSweeperTestResult(vMap, testResultIntersects,
                         {{{INTERSECTS, vIdCampus, vIdGkAllee, 0},
                           {INTERSECTS, vIdCampus, vIdUni, 0}},
                          {},
                          {},
                          3,
                          1,
                          1,
                          2},
                         INTERSECTS);

  // Contains: Campus contains main building
  SweeperTestResult testResultContains;
  runParsingAndSweeper(qec, "uni-separate", "de",
                       LibSpatialJoinConfig{CONTAINS}, testResultContains,
                       true);
  checkSweeperTestResult(vMap, testResultContains,
                         {{
                              {CONTAINS, vIdCampus, vIdUni, 0},
                          },
                          {},
                          {},
                          3,
                          1,
                          1,
                          2},
                         CONTAINS);

  // The complete algorithm decides the prefilter mode from the join type. For
  // `INTERSECTS` only the Minster is dropped by its bounding box. For
  // `CONTAINS` the right side has to lie inside the campus, so the road, whose
  // bounding box only overlaps the campus, is dropped as well. Same for
  // `WITHIN` with the sides swapped, where the left side has to be contained.
  // The mock parsing above does not populate the other counters.
  SweeperTestResult testResultIntersectsRegular;
  runParsingAndSweeper(qec, "uni-separate", "de",
                       LibSpatialJoinConfig{INTERSECTS},
                       testResultIntersectsRegular, true, false, true);
  checkSweeperTestResult(vMap, testResultIntersectsRegular,
                         {{{INTERSECTS, vIdCampus, vIdGkAllee, 0},
                           {INTERSECTS, vIdCampus, vIdUni, 0}},
                          {},
                          {},
                          0,
                          1,
                          0,
                          0},
                         INTERSECTS);

  SweeperTestResult testResultContainsRegular;
  runParsingAndSweeper(qec, "uni-separate", "de",
                       LibSpatialJoinConfig{CONTAINS},
                       testResultContainsRegular, true, false, true);
  checkSweeperTestResult(
      vMap, testResultContainsRegular,
      {{{CONTAINS, vIdCampus, vIdUni, 0}}, {}, {}, 0, 2, 0, 0}, CONTAINS);

  SweeperTestResult testResultWithinRegular;
  runParsingAndSweeper(qec, "de", "uni-separate", LibSpatialJoinConfig{WITHIN},
                       testResultWithinRegular, true, false, true);
  checkSweeperTestResult(vMap, testResultWithinRegular,
                         {{{WITHIN, vIdUni, vIdCampus, 0}}, {}, {}, 0, 2, 0, 0},
                         WITHIN);

  // Within distance 5km: Minster satisfies this, s.t. all three geometries
  // from the right are expected to be returned.
  SweeperTestResult testResultWithinDist;
  runParsingAndSweeper(qec, "uni-separate", "de",
                       LibSpatialJoinConfig{WITHIN_DIST, 5000, std::nullopt},
                       testResultWithinDist, true);
  checkSweeperTestResult(vMap, testResultWithinDist,
                         {{{WITHIN_DIST, vIdCampus, vIdGkAllee, 0},
                           {WITHIN_DIST, vIdCampus, vIdUni, 0},
                           {WITHIN_DIST, vIdCampus, vIdMinster, 2224.7948}},
                          {},
                          {},
                          4,
                          0,
                          1,
                          3},
                         WITHIN_DIST);
}

// Test the prefilter with a large bounding box on the left side, which
// contains half of the geometries on the right side.
TEST(SpatialJoinTest, BoundingBoxPrefilterLargeContainsNotContains) {
  // Left: Approximate boundary of Germany. Right: All other test geometries
  // (3x in Freiburg, 1x in London, Paris and New York).
  auto kg = buildLibSJTestDataset(true, false, false);
  auto qec = buildQec(kg, true);

  auto [vMap, nMap] = resolveValIdTable(qec, 7);

  auto vIdGermany = getValId(nMap, "approx-de");
  auto vIdMinster = getValId(nMap, "minster");
  auto vIdUni = getValId(nMap, "uni");
  auto vIdGkAllee = getValId(nMap, "gk-allee");
  auto vIdLondon = getValId(nMap, "london");
  auto vIdParis = getValId(nMap, "eiffel");

  // Intersects with prefiltering: Three geometries in Germany intersect, the
  // other three don't and can be excluded by prefiltering
  SweeperTestResult testResultIntersects;
  runParsingAndSweeper(qec, "approx-de", "other",
                       LibSpatialJoinConfig{INTERSECTS}, testResultIntersects,
                       true);
  const SweeperResultWithIds expectedResultIntersects{
      {INTERSECTS, vIdGermany, vIdMinster, 0},
      {INTERSECTS, vIdGermany, vIdUni, 0},
      {INTERSECTS, vIdGermany, vIdGkAllee, 0}};
  checkSweeperTestResult(vMap, testResultIntersects,
                         {expectedResultIntersects, boundingBoxGermany,
                          boundingBoxGermanPlaces, 4, 3, 1, 3},
                         INTERSECTS, true);

  // Intersects without prefiltering: Same result but all geometries are checked
  SweeperTestResult testResultNoFilter;
  runParsingAndSweeper(qec, "approx-de", "other",
                       LibSpatialJoinConfig{INTERSECTS}, testResultNoFilter,
                       false);
  checkSweeperTestResult(vMap, testResultNoFilter,
                         {expectedResultIntersects, boundingBoxGermany,
                          boundingBoxAllPlaces, 7, 0, 1, 6},
                         INTERSECTS, true);

  // Within distance of 1 000 km: London and Paris are outside of the bounding
  // box of the left side (Germany) but within the distance range, New York is
  // outside
  SweeperTestResult testResultWithinDist;
  runParsingAndSweeper(
      qec, "approx-de", "other",
      LibSpatialJoinConfig{WITHIN_DIST, 1'000'000, std::nullopt},
      testResultWithinDist, true);
  checkSweeperTestResult(vMap, testResultWithinDist,
                         {{{WITHIN_DIST, vIdGermany, vIdUni, 0},
                           {WITHIN_DIST, vIdGermany, vIdMinster, 0},
                           {WITHIN_DIST, vIdGermany, vIdGkAllee, 0},
                           {WITHIN_DIST, vIdGermany, vIdLondon, 426521.2131},
                           {WITHIN_DIST, vIdGermany, vIdParis, 314975.6111}},
                          {},
                          {},
                          6,
                          1,
                          1,
                          5},
                         WITHIN_DIST);
}

// _____________________________________________________________________________
TEST(SpatialJoinTest, BoundingBoxPrefilterDeactivatedTooLargeBox) {
  // Case 4: Very large bounding box, such that prefiltering is deactivated
  // automatically because it will likely not provide a performance gain
  // Left + Right: All geometries in Germany, France, UK, USA and South Africa
  auto kg = buildLibSJTestDataset(false, false, true, false, true);
  auto qec = buildQec(kg, true);
  auto [vMap, nMap] = resolveValIdTable(qec, 8);

  auto vIdUniSep = getValId(nMap, "uni-separate");
  auto vIdUni = getValId(nMap, "uni");
  auto vIdGkAllee = getValId(nMap, "gk-allee");

  {
    auto cleanUp = setRuntimeParameterForTest<
        &RuntimeParameters::spatialJoinPrefilterMaxSize_>(2'500);

    // Intersects with prefiltering, but prefiltering is not used due to too
    // large bounding box
    SweeperTestResult testResult;
    runParsingAndSweeper(qec, "other", "uni-separate",
                         LibSpatialJoinConfig{INTERSECTS}, testResult, true,
                         true);
    checkSweeperTestResult(vMap, testResult,
                           {{{INTERSECTS, vIdUni, vIdUniSep, 0},
                             {INTERSECTS, vIdGkAllee, vIdUniSep, 0}},
                            boundingBoxVeryLarge,
                            boundingBoxUniSeparate,
                            8,
                            0,
                            7,
                            1},
                           INTERSECTS, true);
  }

  // Update runtime parameter for second test
  double bbSize = util::geo::area(boundingBoxVeryLarge);
  EXPECT_GT(bbSize, 2'500);
  EXPECT_LT(bbSize, 10'000);

  {
    auto cleanUp = setRuntimeParameterForTest<
        &RuntimeParameters::spatialJoinPrefilterMaxSize_>(10'000);

    // Using the custom max size of the prefilter box, prefiltering should now
    // be used again.
    SweeperTestResult testResultCustomMax;
    runParsingAndSweeper(qec, "other", "uni-separate",
                         LibSpatialJoinConfig{INTERSECTS}, testResultCustomMax,
                         true, false);
    checkSweeperTestResult(vMap, testResultCustomMax,
                           {{{INTERSECTS, vIdUni, vIdUniSep, 0},
                             {INTERSECTS, vIdGkAllee, vIdUniSep, 0}},
                            boundingBoxVeryLarge,
                            boundingBoxUniSeparate,
                            8,
                            0,
                            7,
                            1},
                           INTERSECTS, true);
  }
}

// _____________________________________________________________________________
TEST(SpatialJoinTest, BoundingBoxPrefilterRegularImplementation) {
  // Case 5: Test that the regular implementation `LibspatialjoinAlgorithm()`
  // instead of the test mock version calls the parsing and prefiltering
  // correctly
  // Left: All other test geometries (3x in Freiburg, 1x in London, Paris and
  // New York)
  // Right: Approximate boundary of Germany
  auto kg = buildLibSJTestDataset(true, false, false);
  auto qec = buildQec(kg, true);

  auto [vMap, nMap] = resolveValIdTable(qec, 7);
  auto vIdGermany = getValId(nMap, "approx-de");
  auto vIdUni = getValId(nMap, "uni");
  auto vIdGkAllee = getValId(nMap, "gk-allee");
  auto vIdMinster = getValId(nMap, "minster");

  // Within search: Geometry inside of Germany
  SweeperTestResult testResultRegularImpl;
  runParsingAndSweeper(qec, "other", "approx-de", LibSpatialJoinConfig{WITHIN},
                       testResultRegularImpl, true, false, true);
  // Here we can only check the results and the number of geometries skipped by
  // prefilter, because we are not using the mock algorithm which captures the
  // other information.
  checkSweeperTestResult(vMap, testResultRegularImpl,
                         {{
                              {WITHIN, vIdUni, vIdGermany, 0},
                              {WITHIN, vIdGkAllee, vIdGermany, 0},
                              {WITHIN, vIdMinster, vIdGermany, 0},
                          },
                          {},
                          {},
                          0,
                          3,
                          0,
                          0});

  // One child is an empty index scan
  SweeperTestResult testResultEmpty;
  runParsingAndSweeper(qec, "does-not-exist", "approx-de",
                       LibSpatialJoinConfig{INTERSECTS}, testResultEmpty, true,
                       false, true);
  checkSweeperTestResult(vMap, testResultEmpty, {{}, {}, {}, 0, 0, 0, 0});
}

// Test for other utility functions related to geometry prefiltering

// _____________________________________________________________________________
enum class PrefilterTestMode { GEO_VOCAB, PRECOMPUTED };
class SpatialJoinPrefilterGeoByBoundingBoxTest
    : public ::testing::TestWithParam<PrefilterTestMode> {
 protected:
  // Get the bounding box, if precomputation is the current test mode.
  std::optional<ad_utility::BoundingBox> getPrecomputedBoundingBox(
      std::string_view wkt) {
    if (GetParam() != PrefilterTestMode::PRECOMPUTED) {
      return std::nullopt;
    }
    return ad_utility::GeometryInfo::getBoundingBox(wkt);
  };
};

// _____________________________________________________________________________
TEST_P(SpatialJoinPrefilterGeoByBoundingBoxTest, Test) {
  auto kg = buildLibSJTestDataset(true, false, false, true);
  auto qec = buildQec(kg, GetParam() == PrefilterTestMode::GEO_VOCAB);
  const auto& index = qec->getIndex();

  auto [vMap, nMap] = resolveValIdTable(qec, 8);

  auto idxUni = getValId(nMap, "uni").getVocabIndex();
  auto bbUni = getPrecomputedBoundingBox(areaUniFreiburg);
  auto idxLondon = getValId(nMap, "london").getVocabIndex();
  auto bbLondon = getPrecomputedBoundingBox(areaLondonEye);
  auto idxNewYork = getValId(nMap, "lib").getVocabIndex();
  auto bbNewYork = getPrecomputedBoundingBox(areaStatueOfLiberty);
  auto idxInvalid = getValId(nMap, "invalid").getVocabIndex();

  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxUni, bbUni));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxLondon, bbLondon));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxNewYork, bbNewYork));

  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxUniAndLondon, index, idxUni, bbUni));
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxUniAndLondon, index, idxLondon, bbLondon));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxUniAndLondon, index, idxNewYork, bbNewYork));

  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxOtherPlaces, index, idxUni, bbUni));

  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxUniAndLondon, index, idxInvalid, std::nullopt));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxInvalid, std::nullopt));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxOtherPlaces, index, idxInvalid, std::nullopt));

  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      std::nullopt, index, idxUni, bbUni));
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      std::nullopt, index, idxLondon, bbLondon));
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      std::nullopt, index, idxNewYork, bbNewYork));
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      std::nullopt, index, idxInvalid, std::nullopt));

  // With `requireContainment`, a geometry is also discarded if its bounding
  // box only overlaps the prefilter box. Build a box that covers the lower
  // left quarter of the bounding box of the university.
  auto uniBox = ad_utility::detail::boundingBoxToUtilBox(
      ad_utility::GeometryInfo::getBoundingBox(areaUniFreiburg).value());
  util::geo::DBox quarterOfUni{
      uniBox.getLowerLeft(),
      {(uniBox.getLowerLeft().getX() + uniBox.getUpperRight().getX()) / 2,
       (uniBox.getLowerLeft().getY() + uniBox.getUpperRight().getY()) / 2}};
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      quarterOfUni, index, idxUni, bbUni, false));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      quarterOfUni, index, idxUni, bbUni, true));
  // A box that contains the geometry keeps it in both modes, and so does a
  // box that is exactly its bounding box.
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxUni, bbUni, true));
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      uniBox, index, idxUni, bbUni, true));
  // Geometries outside the box, invalid geometries and a missing box behave
  // as without `requireContainment`.
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxLondon, bbLondon, true));
  EXPECT_TRUE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      boundingBoxGermany, index, idxInvalid, std::nullopt, true));
  EXPECT_FALSE(LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
      std::nullopt, index, idxUni, bbUni, true));
}

// _____________________________________________________________________________
INSTANTIATE_TEST_SUITE_P(SpatialJoinPrefilterGeoByBoundingBoxTest,
                         SpatialJoinPrefilterGeoByBoundingBoxTest,
                         ::testing::Values(PrefilterTestMode::GEO_VOCAB,
                                           PrefilterTestMode::PRECOMPUTED));

// Test that the size limit of the geometry cache is never 0, which means
// "unlimited" in `libspatialjoin`.
TEST(SpatialJoinTest, GeometryCacheLimitIsNeverUnlimited) {
  using ad_utility::MemorySize;

  // Half of the memory, divided between 7 caches with 2 buckets each.
  EXPECT_EQ(LibspatialjoinAlgorithm::sweeperConfig(2, MemorySize::bytes(2800))
                .geomCacheMaxSize,
            100);

  // Too little memory for 1 byte per bucket still gives a limit of 1 byte.
  EXPECT_EQ(LibspatialjoinAlgorithm::sweeperConfig(2, MemorySize::bytes(27))
                .geomCacheMaxSize,
            1);
}

}  // namespace
