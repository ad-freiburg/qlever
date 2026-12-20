// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <spatialjoin/GeometryStore.h>
#include <spatialjoin/SweepEventList.h>
#include <spatialjoin/WKTParse.h>
#include <util/geo/Geo.h>

#include <chrono>
#include <thread>

#include "../util/LocalVocabEntryTestHelpers.h"
#include "./SpatialJoinPrefilterTestHelpers.h"
#include "./SpatialJoinTestHelpers.h"
#include "engine/SpatialJoinConfig.h"
#include "engine/SpatialJoinParser.h"
#include "index/LocalVocab.h"
#include "rdfTypes/GeometryInfo.h"

// _____________________________________________________________________________
namespace {

using namespace SpatialJoinPrefilterTestHelpers;
using namespace ad_utility::detail::parallel_wkt_parser;

// Test that `addValueIdToQueue` parses or prefilters the geometries and that
// the bounding box of the parsed geometries is computed.
TEST(SpatialJoinParser, AddValueIdToQueue) {
  using enum SpatialJoinType::Enum;

  // Prepare test index
  auto kg = buildLibSJTestDataset();
  auto qec = buildQec(kg, true);
  const auto& index = qec->getIndex();

  auto [vMap, nMap] = resolveValIdTable(qec, 6);
  auto idxUni = getValId(nMap, "uni");
  auto idxLondon = getValId(nMap, "london");
  auto idxNewYork = getValId(nMap, "lib");

  // A geometry store and an event list, to which all parsers below add.
  SweeperResult results;
  SweeperDistResult resultDists;
  auto cfg = makeSweeperCfg(LibSpatialJoinConfig{INTERSECTS}, results,
                            resultDists, -1);
  std::string sweeperPath = qec->getIndex().getOnDiskBase() + ".spatialjoin";
  sj::GeometryStore store{cfg, ".", sweeperPath, false};
  sj::SweepEventList events{cfg, ".", sweeperPath};

  // Without a prefilter box, all geometries are parsed.
  std::optional<util::geo::DBox> prefilterBox = std::nullopt;
  WKTParser parser1(&store, events.addCb(0), 5, true, prefilterBox, false,
                    index);
  EXPECT_EQ(parser1.getParseCounter(), 0);
  EXPECT_EQ(parser1.getPrefilterCounter(), 0);
  parser1.addValueIdToQueue(idxUni, 0, std::nullopt);
  parser1.addValueIdToQueue(idxUni, 1, std::nullopt);
  parser1.addValueIdToQueue(idxLondon, 2, std::nullopt);
  parser1.done();
  EXPECT_EQ(parser1.getParseCounter(), 3);
  EXPECT_EQ(parser1.getPrefilterCounter(), 0);
  checkPrefilterBox(ad_utility::detail::projectInt32WebMercToDoubleLatLng(
                        parser1.getBoundingBox()),
                    boundingBoxUniAndLondon);

  // With a prefilter box around New York, only New York is parsed, also if
  // the bounding box of a geometry is given explicitly.
  auto newYorkBox =
      ad_utility::GeometryInfo::getBoundingBox(areaStatueOfLiberty);
  ASSERT_TRUE(newYorkBox.has_value());
  std::optional<util::geo::DBox> newYorkUtilBox =
      ad_utility::detail::boundingBoxToUtilBox(newYorkBox.value());

  WKTParser parser2(&store, events.addCb(0), 5, true, newYorkUtilBox, false,
                    index);
  EXPECT_EQ(parser2.getParseCounter(), 0);
  EXPECT_EQ(parser2.getPrefilterCounter(), 0);
  parser2.addValueIdToQueue(idxUni, 0, std::nullopt);
  parser2.addValueIdToQueue(idxUni, 1, std::nullopt);
  parser2.addValueIdToQueue(idxLondon, 2, std::nullopt);
  parser2.addValueIdToQueue(idxNewYork, 3, std::nullopt);
  auto uniGeoInfo = ad_utility::GeometryInfo::fromWktLiteral(areaUniFreiburg);
  ASSERT_TRUE(uniGeoInfo.has_value());
  parser2.addValueIdToQueue(idxUni, 4, uniGeoInfo.value().getBoundingBox());
  parser2.done();

  // New York is parsed, the other four geometries are skipped.
  EXPECT_EQ(parser2.getParseCounter(), 1);
  EXPECT_EQ(parser2.getPrefilterCounter(), 4);
  auto actualBox = ad_utility::detail::projectInt32WebMercToDoubleLatLng(
      parser2.getBoundingBox());
  checkPrefilterBox(actualBox, newYorkUtilBox.value());

  // The same with more geometries than fit into two batches (of 10'000 each)
  // and a prefilter box around Uni Freiburg and London.
  WKTParser parser3(&store, events.addCb(0), 5, true, boundingBoxUniAndLondon,
                    false, index);
  EXPECT_EQ(parser3.getParseCounter(), 0);
  EXPECT_EQ(parser3.getPrefilterCounter(), 0);
  for (size_t i = 0; i < 25'000; ++i) {
    parser3.addValueIdToQueue(idxNewYork, i, std::nullopt);
  }
  parser3.addValueIdToQueue(idxLondon, 25'000, std::nullopt);
  parser3.addValueIdToQueue(idxUni, 25'001, std::nullopt);
  parser3.done();

  // Uni and London are parsed, the 25'000 New York geometries are skipped.
  EXPECT_EQ(parser3.getParseCounter(), 2);
  EXPECT_EQ(parser3.getPrefilterCounter(), 25'000);
  auto actualBox2 = ad_utility::detail::projectInt32WebMercToDoubleLatLng(
      parser3.getBoundingBox());
  checkPrefilterBox(actualBox2, boundingBoxUniAndLondon);
}

// Test that the ID and the bounding box of a geometry in the persisted geometry
// store are taken from the job if it has both (as precomputed in a
// materialized view), and otherwise from the `GeometryInfo`.
TEST(SpatialJoinParser, StoredGeometryFromPrecomputedColumns) {
  using enum SpatialJoinType::Enum;

  // An index with a geometry store, and the ID of Uni Freiburg in it.
  ad_utility::testing::TestIndexConfig config{buildLibSJTestDataset()};
  config.vocabularyType = ad_utility::VocabularyType{
      ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit};
  config.buildGeometryStore = true;
  config.parserBufferSize = 10_kB;
  auto qec = ad_utility::testing::getQec(std::move(config));
  const auto& index = qec->getIndex();
  auto [vMap, nMap] = resolveValIdTable(qec, 6);
  auto idxUni = getValId(nMap, "uni");
  auto uniInfo = index.getVocab().getGeoInfo(idxUni.getVocabIndex());
  ASSERT_TRUE(uniInfo.has_value());
  auto uniId = uniInfo.value().getGeometryStoreId();
  ASSERT_TRUE(uniId.has_value());
  constexpr uint64_t otherId = 4711;
  ASSERT_NE(uniId.value().id_, otherId);

  // A parser that uses the persisted geometry store.
  SweeperResult results;
  SweeperDistResult resultDists;
  auto cfg = makeSweeperCfg(LibSpatialJoinConfig{INTERSECTS}, results,
                            resultDists, -1);
  std::string sweeperPath = qec->getIndex().getOnDiskBase() + ".spatialjoin";
  sj::GeometryStore store{cfg, ".", sweeperPath, false};
  sj::SweepEventList events{cfg, ".", sweeperPath};
  WKTParser parser(&store, events.addCb(0), 1, false, std::nullopt, false,
                   index, true);

  // Uni Freiburg three times: without precomputed values, with only the ID,
  // and with the ID and a bounding box that are both not the ones of Uni
  // Freiburg.
  ad_utility::BoundingBox otherBox{GeoPoint{1, 2}, GeoPoint{3, 4}};
  parser.addValueIdToQueue(idxUni, 0, std::nullopt);
  parser.addValueIdToQueue(idxUni, 1, std::nullopt, otherId);
  parser.addValueIdToQueue(idxUni, 2, otherBox, otherId);
  parser.done();
  auto rows = parser.collectRowsFromGeometryStore();
  ql::ranges::sort(rows, {}, &GeometryStoreRow::row_);
  ASSERT_EQ(rows.size(), 3);

  // Only the last row takes the ID and the bounding box from the job (so the
  // `GeometryInfo` was not read for it).
  EXPECT_EQ(rows[0].geometryStoreId_, uniId.value().id_);
  EXPECT_EQ(rows[1].geometryStoreId_, uniId.value().id_);
  EXPECT_EQ(rows[2].geometryStoreId_, otherId);
  EXPECT_EQ(rows[1].boundingBox_, rows[0].boundingBox_);
  EXPECT_NE(rows[2].boundingBox_, rows[0].boundingBox_);
}

// Test that the rows whose geometry is in the persisted geometry store are
// allocated with the allocator of the parser, so that they count against the
// memory limit.
TEST(SpatialJoinParser, RowsFromGeometryStoreUseAllocator) {
  using enum SpatialJoinType::Enum;

  // An index with a geometry store, which contains Uni Freiburg.
  ad_utility::testing::TestIndexConfig config{buildLibSJTestDataset()};
  config.vocabularyType = ad_utility::VocabularyType{
      ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit};
  config.buildGeometryStore = true;
  config.parserBufferSize = 10_kB;
  auto qec = ad_utility::testing::getQec(std::move(config));
  auto [vMap, nMap] = resolveValIdTable(qec, 6);
  auto idxUni = getValId(nMap, "uni");
  SweeperResult results;
  SweeperDistResult resultDists;
  auto cfg = makeSweeperCfg(LibSpatialJoinConfig{INTERSECTS}, results,
                            resultDists, -1);
  std::string sweeperPath = qec->getIndex().getOnDiskBase() + ".spatialjoin";

  // Parse Uni Freiburg twice with a parser that uses the persisted store and
  // the given memory limit, and return its rows from the store.
  auto parse = [&](ad_utility::MemorySize limit) {
    sj::GeometryStore store{cfg, ".", sweeperPath, false};
    sj::SweepEventList events{cfg, ".", sweeperPath};
    WKTParser parser(
        &store, events.addCb(0), 1, false, std::nullopt, false, qec->getIndex(),
        true, ad_utility::makeAllocatorWithLimit<GeometryStoreRow>(limit));
    parser.addValueIdToQueue(idxUni, 0, std::nullopt);
    parser.addValueIdToQueue(idxUni, 1, std::nullopt);
    parser.done();
    return parser.collectRowsFromGeometryStore();
  };

  // With enough memory, both rows are collected. With only enough memory for
  // the outer vector of the per-thread rows, the parsing throws.
  EXPECT_EQ(parse(1_MB).size(), 2);
  EXPECT_THROW(parse(ad_utility::MemorySize::bytes(
                   sizeof(qlm::vector<GeometryStoreRow>))),
               ad_utility::detail::AllocationExceedsLimitException);
}

// Test that a parser can be destroyed without `done()` while its worker
// threads still have work, as happens when a query is cancelled during the
// parsing. The threads must stop before the members of the parser that they
// use are destroyed (otherwise they write to freed memory, which only a
// sanitizer build detects reliably).
TEST(SpatialJoinParser, DestroyWithoutDone) {
  using enum SpatialJoinType::Enum;
  auto kg = buildLibSJTestDataset();
  auto qec = buildQec(kg, true);
  const auto& index = qec->getIndex();
  auto [vMap, nMap] = resolveValIdTable(qec, 6);
  auto idxUni = getValId(nMap, "uni");

  SweeperResult results;
  SweeperDistResult resultDists;
  auto cfg = makeSweeperCfg(LibSpatialJoinConfig{INTERSECTS}, results,
                            resultDists, -1);
  std::string sweeperPath = qec->getIndex().getOnDiskBase() + ".spatialjoin";
  sj::GeometryStore store{cfg, ".", sweeperPath, false};
  sj::SweepEventList events{cfg, ".", sweeperPath};

  for (size_t numBatches : {0, 1, 5}) {
    WKTParser parser(&store, events.addCb(0), 4, true, std::nullopt, false,
                     index);
    for (size_t i = 0; i < numBatches * WKT_PARSER_BATCH_SIZE; ++i) {
      parser.addValueIdToQueue(idxUni, i, std::nullopt);
    }
    // The parser goes out of scope here without `done()`.
  }
}

// Test that invalid WKT literals from the index and from the local vocabulary
// are skipped by the strict parsing and counted by `getNumInvalid`.
TEST(SpatialJoinParser, InvalidWktIsSkipped) {
  auto lit = [](std::string_view wkt) {
    return absl::StrCat("\"", wkt, "\"^^<", GEO_WKT_LITERAL, ">");
  };
  // Literals from the index (`VocabIndex`). Not points, as they would be
  // folded into `GeoPoint` IDs.
  std::vector<std::string> indexWkts{"LINESTRING(1 1, 3 3)",
                                     "LINESTRING(1 1, 3 3, 4 a)"};
  std::string kg;
  for (const auto& wkt : indexWkts) {
    absl::StrAppend(&kg, "<s> <p> ", lit(wkt), " .\n");
  }
  auto qec = ad_utility::testing::getQec(kg);
  auto getId = ad_utility::testing::makeGetId(qec->getIndex());

  SweeperResult results;
  SweeperDistResult resultDists;
  auto cfg =
      makeSweeperCfg(LibSpatialJoinConfig{SpatialJoinType::Enum::INTERSECTS},
                     results, resultDists, -1);
  std::string sweeperPath = qec->getIndex().getOnDiskBase() + ".spatialjoin";
  sj::GeometryStore store{cfg, ".", sweeperPath, false};
  sj::SweepEventList events{cfg, ".", sweeperPath};
  WKTParser parser(&store, events.addCb(0), 2, false, std::nullopt, false,
                   qec->getIndex());

  size_t row = 0;
  for (const auto& wkt : indexWkts) {
    auto id = getId(lit(wkt));
    ASSERT_EQ(id.getDatatype(), Datatype::VocabIndex);
    parser.addValueIdToQueue(id, row++, std::nullopt);
  }
  // Literals from the query (`LocalVocabIndex`): The first two are valid
  // (exponent notation and a leading `+` are allowed in the strict mode). The
  // last one has an unsupported CRS.
  LocalVocab localVocab{ad_utility::testing::makeAllocator()};
  for (auto wkt : {"POINT(1 2)", "POINT(1e1 +2)", "POINT(1 2, 3 4)",
                   "LINESTRING(1 1, 3 3, 4 a)", "not wkt",
                   "<http://example.com/crs> POINT(1 2)"}) {
    auto idx = localVocab.getIndexAndAddIfNotContained(
        ad_utility::testing::localVocabEntryFromStringRepresentation(
            lit(wkt), qec->getLocalVocabContext()));
    parser.addValueIdToQueue(Id::makeFromLocalVocabIndex(idx), row++,
                             std::nullopt);
  }
  parser.done();

  EXPECT_EQ(parser.getParseCounter(), 8);
  EXPECT_EQ(parser.getNumInvalid(), 5);
  EXPECT_EQ(events.numObjects(), 3);
}

// Test that an exception on a worker thread of the parser is thrown on the main
// thread by `done()` and `throwIfWorkerFailed()` (instead of terminating the
// program).
TEST(SpatialJoinParser, WorkerExceptionIsRethrown) {
  auto qec = buildQec(buildLibSJTestDataset(), true);
  auto [vMap, nMap] = resolveValIdTable(qec, 6);
  SweeperResult results;
  SweeperDistResult resultDists;
  auto cfg =
      makeSweeperCfg(LibSpatialJoinConfig{SpatialJoinType::Enum::INTERSECTS},
                     results, resultDists, -1);
  std::string sweeperPath = qec->getIndex().getOnDiskBase() + ".spatialjoin";
  sj::SweepEventList events{cfg, ".", sweeperPath};
  auto uni = getValId(nMap, "uni");
  auto matcher = ::testing::HasSubstr("Could not open geometry store file");

  // Each block below uses a new geometry store in a directory that does not
  // exist, which writes its geometries to a file right away (maximum memory
  // size `0`). The worker thread that adds a geometry to it fails.

  // With a single geometry, `done()` throws the exception of the worker.
  {
    sj::GeometryStore store{cfg, "/nonexistent-directory", sweeperPath, false,
                            0};
    WKTParser parser(&store, events.addCb(0), 2, true, std::nullopt, false,
                     qec->getIndex());
    parser.addValueIdToQueue(uni, 0, std::nullopt);
    AD_EXPECT_THROW_WITH_MESSAGE(parser.done(), matcher);
  }

  // With a full batch, the worker thread fails before `done()`, and
  // `throwIfWorkerFailed()` throws its exception (wait at most 10 seconds).
  {
    sj::GeometryStore store{cfg, "/nonexistent-directory", sweeperPath, false,
                            0};
    WKTParser parser(&store, events.addCb(0), 2, true, std::nullopt, false,
                     qec->getIndex());
    for (size_t row = 0; row < WKT_PARSER_BATCH_SIZE; ++row) {
      parser.addValueIdToQueue(uni, row, std::nullopt);
    }
    auto waitForFailure = [&parser]() {
      for (size_t i = 0; i < 1000; ++i) {
        parser.throwIfWorkerFailed();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
    };
    AD_EXPECT_THROW_WITH_MESSAGE(waitForFailure(), matcher);
  }
}

// Test that `SpatialJoinParseJob`s are compared by their `ValueId` and row,
// but not by their bounding box.
TEST(SpatialJoinParser, SpatialJoinTaskOperatorEq) {
  // Jobs that differ in the row, the `ValueId` or the bounding box.
  auto point = ValueId::makeFromGeoPoint({1, 1});
  auto undef = ValueId::makeUndefined();
  SpatialJoinParseJob job1{point, 5, "", std::nullopt};
  SpatialJoinParseJob job2{point, 7, "", std::nullopt};
  SpatialJoinParseJob job3{undef, 5, "", std::nullopt};
  SpatialJoinParseJob job4{point, 5, "",
                           ad_utility::BoundingBox{{1, 1}, {1, 1}}};

  // A job is equal to itself, a different row or `ValueId` makes the jobs
  // different.
  EXPECT_EQ(job1, job1);
  EXPECT_NE(job1, job2);
  EXPECT_NE(job1, job3);
  EXPECT_NE(job2, job3);

  // The bounding box is ignored.
  EXPECT_EQ(job1, job4);
}

}  // namespace
