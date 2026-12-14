// Copyright 2025, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Christoph Ullinger <ullingec@cs.uni-freiburg.de>

#include <absl/base/casts.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <gtest/gtest.h>
#include <spatialjoin/GeometryCache.h>
#include <spatialjoin/GeometryStore.h>
#include <spatialjoin/SweepEventList.h>
#include <spatialjoin/Sweeper.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <set>

#include "../../GeometryInfoTestHelpers.h"
#include "VocabularyTestHelpers.h"
#include "backports/StartsWithAndEndsWith.h"
#include "gmock/gmock.h"
#include "index/vocabulary/CompressedVocabulary.h"
#include "index/vocabulary/GeoVocabulary.h"
#include "index/vocabulary/Vocabulary.h"
#include "index/vocabulary/VocabularyInMemory.h"
#include "index/vocabulary/VocabularyInternalExternal.h"
#include "rdfTypes/GeometryInfoHelpersImpl.h"
#include "rdfTypes/ParsedGeometry.h"
#include "util/File.h"
#include "util/FilesystemHelpers.h"

namespace {

using namespace geoInfoTestHelpers;
using namespace ad_utility;
using namespace std::string_view_literals;
using AnyGeoVocab = GeoVocabulary<VocabularyInMemory>;

// Define a typed test suite to test the `GeoVocabulary` on different types of
// underlying vocabularies.
using GeoVocabularyUnderlyingVocabTypes =
    ::testing::Types<VocabularyInMemory,
                     CompressedVocabulary<VocabularyInternalExternal>>;
template <typename T>
class GeoVocabularyUnderlyingVocabTypedTest : public ::testing::Test {
 public:
  // The base filename of the `GeoVocabulary` that the tests below write, and an
  // `absl::Cleanup` that deletes all the files of that vocabulary.
  static std::string filename() {
    return absl::StrCat(gtestCurrentTestName(), ".dat");
  }
  static auto getFileCleanup() {
    return vocabulary_test::makeVocabFileCleanup<GeoVocabulary<T>>(filename());
  }

  // A function to test that a `GeoVocabulary` can correctly insert and
  // lookup literals and precompute geometry information. This test is
  // generic on the type of the underlying vocabulary, because the
  // `GeoVocabulary` should behave exactly the same no matter which underlying
  // vocabulary implementation is used.
  void testGeoVocabulary() {
    using GV = GeoVocabulary<T>;
    auto cleanup = getFileCleanup();
    GV geoVocab;
    const std::string fn = filename();
    auto ww = geoVocab.makeDiskWriterPtr(fn);
    ww->readableName() = "test";

    std::vector<std::string> testLiterals{
        // Invalid literal
        "\"Example non-geometry literal\"@en",
        "\"BLABLIBLU(1 2, 3 4, 5 6, 7 8, 9 0)\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        // Out of range literal
        "\"POLYGON((1 1, 2 2, 3 450))\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        // Literal that is only valid in lenient parsing mode
        "\"LINESTRING(1 1, 2 a, 3 3)\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        // Valid WKT literals
        "\"GEOMETRYCOLLECTION(LINESTRING(2 2, 4 4), "
        "POLYGON((2 4, 4 4, 4 2, 2 2)))\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        "\"LINESTRING(1 1, 2 2, 3 3)\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        "\"POLYGON((1 1, 2 2, 3 3))\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
    };
    ql::ranges::sort(testLiterals);

    for (size_t i = 0; i < testLiterals.size(); i++) {
      auto lit = testLiterals[i];
      auto idx = (*ww)(lit, true);
      ASSERT_EQ(i, idx);
    }

    ww->finish();

    geoVocab.open(fn);

    auto checkGeoVocabContents = [&testLiterals](GV& geoVocab) {
      ASSERT_EQ(geoVocab.size(), testLiterals.size());
      for (size_t i = 0; i < testLiterals.size(); i++) {
        ASSERT_EQ(geoVocab[i], testLiterals[i]);
        ASSERT_EQ(geoVocab.getUnderlyingVocabulary()[i], testLiterals[i]);
        EXPECT_THAT(
            geoVocab.getGeoInfo(i),
            geoInfoMatcher(GeometryInfo::fromWktLiteral(testLiterals[i])));
      }
    };

    checkGeoVocabContents(geoVocab);

    // The literal that is only valid in lenient parsing mode is treated as an
    // invalid geometry.
    auto leniencyIdx =
        geoVocab.lower_bound("\"LINESTRING(1 1, 2 a"sv, ql::ranges::less{});
    ASSERT_EQ(leniencyIdx.word(),
              "\"LINESTRING(1 1, 2 a, 3 3)\""
              "^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
    EXPECT_EQ(geoVocab.getGeoInfo(leniencyIdx.index()), std::nullopt);

    // Test further methods
    ASSERT_EQ(geoVocab.size(), testLiterals.size());
    ASSERT_EQ(geoVocab.getUnderlyingVocabulary().size(), testLiterals.size());
    const auto& geoVocabConstRef = geoVocab;
    ASSERT_EQ(geoVocabConstRef.getUnderlyingVocabulary().size(),
              testLiterals.size());

    auto wI = geoVocab.lower_bound("\"LINE"sv, ql::ranges::less{});
    ASSERT_EQ(wI.index(), 3);
    ASSERT_EQ(wI.word(),
              "\"LINESTRING(1 1, 2 2, 3 3)\""
              "^^<http://www.opengis.net/ont/geosparql#wktLiteral>");

    wI = geoVocab.upper_bound("\"XYZ"sv, ql::ranges::less{});
    ASSERT_TRUE(wI.isEnd());

    geoVocab.close();
  };

  // Build a `GeoVocabulary` on disk , fill it with a small set of WKT literals.
  GeoVocabulary<T> setupGeoVocab() {
    GeoVocabulary<T> geoVocab;
    auto ww = geoVocab.makeDiskWriterPtr(filename());
    ww->readableName() = "test";
    std::vector<std::string> testLiterals{
        "\"LINESTRING(1 1, 2 2, 3 3)\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        "\"POINT(1 1)\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        "\"POLYGON((1 1, 2 2, 3 3))\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
        "\"POINT(2 2)\""
        "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
    };
    // The underlying vocabularies require sorted input at write time.
    ql::ranges::sort(testLiterals);
    for (const auto& [i, literal] : ::ranges::views::enumerate(testLiterals)) {
      EXPECT_EQ(static_cast<uint64_t>(i), (*ww)(literal, true));
    }
    ww->finish();
    geoVocab.open(filename());
    EXPECT_GE(geoVocab.size(), 4u);
    return geoVocab;
  }

  // `lookupBatch` must yield exactly the same strings as looking each index up
  // individually via `operator[]`.
  void testLookupBatch() {
    auto cleanup = getFileCleanup();
    auto geoVocab = setupGeoVocab();
    std::array<size_t, 5> indices{2, 0, 3, 1, 0};
    auto result = geoVocab.lookupBatch(indices);
    vocabulary_test::assertLookupResultMatchesVocabularyAtIndices(
        geoVocab, result, indices);
  }

  // `lookupBatchesStreamed` must yield, for each batch, exactly the same
  // strings as the individual `operator[]` lookups for that batch's indices.
  void testLookupBatchesStreamed() {
    auto cleanup = getFileCleanup();
    auto geoVocab = setupGeoVocab();

    std::vector<std::vector<size_t>> batches{{2, 0, 3}, {1}, {0, 0}};
    // `VocabLookupInput` takes ownership of the batches, so keep a copy of the
    // indices to compare against.
    const auto expectedBatches = batches;
    auto streamedResults =
        geoVocab.lookupBatchesStreamed(VocabLookupInput{std::move(batches)});
    vocabulary_test::assertStreamedLookupMatchesVocabularyAtIndices(
        geoVocab, streamedResults, expectedBatches);
  }
};

TYPED_TEST_SUITE(GeoVocabularyUnderlyingVocabTypedTest,
                 GeoVocabularyUnderlyingVocabTypes);

// An `absl::Cleanup` that deletes all the files that an `RdfsVocabulary` of the
// given `type` with the given base `filename` consists of.
auto getFileCleanup(VocabularyType type, const std::string& filename) {
  return vocabulary_test::makeVocabFileCleanup(
      filename, PolymorphicVocabulary::fileSuffixes(type));
}

// _____________________________________________________________________________
TYPED_TEST(GeoVocabularyUnderlyingVocabTypedTest, TypedTest) {
  this->testGeoVocabulary();
}

// _____________________________________________________________________________
TYPED_TEST(GeoVocabularyUnderlyingVocabTypedTest, LookupBatch) {
  this->testLookupBatch();
}

// _____________________________________________________________________________
TYPED_TEST(GeoVocabularyUnderlyingVocabTypedTest, LookupBatchesStreamed) {
  this->testLookupBatchesStreamed();
}

// Test that a `PolymorphicVocabulary` returns the precomputed `GeometryInfo`
// of a WKT literal iff its underlying vocabulary is a `GeoVocabulary`.
TEST(GeoVocabularyTest, VocabularyGetGeoInfoFromUnderlyingGeoVocab) {
  const VocabularyType geoSplitVocabType{
      VocabularyType::Enum::OnDiskCompressedGeoSplit};
  const VocabularyType nonGeoVocabType{VocabularyType::Enum::OnDiskCompressed};

  // Generate test vocabulary
  const std::string filename = absl::StrCat(gtestCurrentTestName(), ".geo");
  auto cleanup = getFileCleanup(geoSplitVocabType, filename);
  RdfsVocabulary vocabulary;
  vocabulary.resetToType(geoSplitVocabType);
  ASSERT_TRUE(vocabulary.isGeoInfoAvailable());
  auto wordCallback = vocabulary.makeWordWriterPtr(filename);
  auto nonGeoIdx = (*wordCallback)("<http://example.com/abc>", true);
  static constexpr std::string_view exampleGeoLit =
      "\"LINESTRING(2 2, 4 "
      "4)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  auto geoIdx = (*wordCallback)(exampleGeoLit, true);
  wordCallback->finish();

  // Load test vocabulary and try to retrieve precomputed `GeometryInfo`
  vocabulary.readFromFile(filename);
  ASSERT_TRUE(vocabulary.isGeoInfoAvailable());
  ASSERT_FALSE(vocabulary.getGeoInfo(VocabIndex::make(nonGeoIdx)).has_value());
  auto gi = vocabulary.getGeoInfo(VocabIndex::make(geoIdx));
  ASSERT_TRUE(gi.has_value());
  GeometryInfo exp{2,
                   {{2, 2}, {4, 4}},
                   {3, 3},
                   {1},
                   SourceCrsType{util::geo::CRSType::CRS84},
                   getLengthForTesting(exampleGeoLit),
                   getAreaForTesting(exampleGeoLit)};
  EXPECT_THAT(gi.value(), geoInfoMatcher(exp));

  // Cannot get `GeometryInfo` from `PolymorphicVocabulary` with no underlying
  // `GeoVocabulary`
  const std::string nonGeoFilename =
      absl::StrCat(gtestCurrentTestName(), ".nonGeo");
  auto nonGeoCleanup = getFileCleanup(nonGeoVocabType, nonGeoFilename);
  RdfsVocabulary nonGeoVocab;
  nonGeoVocab.resetToType(nonGeoVocabType);
  ASSERT_FALSE(nonGeoVocab.isGeoInfoAvailable());
  auto ngWordCallback = nonGeoVocab.makeWordWriterPtr(nonGeoFilename);
  (*ngWordCallback)("<http://example.com/abc>", true);
  ngWordCallback->finish();
  nonGeoVocab.readFromFile(nonGeoFilename);
  ASSERT_FALSE(nonGeoVocab.getGeoInfo(VocabIndex::make(0)).has_value());
}

// Test that a geoinfo file whose version is outside the loadable range cannot
// be opened.
TEST(GeoVocabularyTest, InvalidGeometryInfoVersion) {
  const VocabularyType geoSplitVocabType{
      VocabularyType::Enum::OnDiskCompressedGeoSplit};

  // Generate test vocabulary
  const std::string filename = absl::StrCat(gtestCurrentTestName(), ".geo");
  auto cleanup = getFileCleanup(geoSplitVocabType, filename);
  RdfsVocabulary vocabulary;
  vocabulary.resetToType(geoSplitVocabType);
  auto wordCallback = vocabulary.makeWordWriterPtr(filename);
  (*wordCallback)("\"test\"@en", true);
  wordCallback->finish();

  // Overwrite the geoinfo file with an invalid header, too old or too new.
  const std::string geometryFilename = absl::StrCat(filename, ".geometry");
  for (uint64_t fakeHeader :
       {uint64_t{0}, MIN_LOADABLE_GEOMETRY_INFO_VERSION - 1,
        GEOMETRY_INFO_VERSION + 1}) {
    ad_utility::File geoInfoFile{
        AnyGeoVocab::getGeoInfoFilename(geometryFilename), "w"};
    geoInfoFile.write(&fakeHeader, 8);
    geoInfoFile.close();

    // Opening the vocabulary should throw an exception
    AD_EXPECT_THROW_WITH_MESSAGE(
        vocabulary.readFromFile(filename),
        ::testing::HasSubstr(
            absl::StrCat("The geometry info version of ",
                         AnyGeoVocab::getGeoInfoFilename(geometryFilename),
                         " is ", fakeHeader, ", which is incompatible")));
  }
}

// Test that a geoinfo file of version 5, whose padding bytes may hold arbitrary
// content, is read with the source CRS zeroed, the serialization type `WKT` and
// no geometry store ID.
TEST(GeoVocabularyTest, ReadVersion5) {
  // Write a `GeoVocabulary` of the current version.
  const std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  auto cleanup = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename);
  std::vector<std::string> literals{
      "\"LINESTRING(1 1, 2 2, 3 3)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"Invalid\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"POINT(3 4)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
  };
  ql::ranges::sort(literals);
  {
    AnyGeoVocab writerVocab;
    auto ww = writerVocab.makeDiskWriterPtr(filename);
    for (const auto& lit : literals) {
      (*ww)(lit, true);
    }
    ww->finish();
  }

  // Turn the geoinfo file into one of version 5: its records are the first
  // `geometryInfoSize(5)` bytes of the records of the current version (the
  // fields of later versions are appended), and in version 5, the bytes
  // `[28, 32)` of a valid record could contain arbitrary content.
  const std::string geoInfoFilename = AnyGeoVocab::getGeoInfoFilename(filename);
  std::string currentContents;
  {
    std::ifstream in{geoInfoFilename, std::ios::binary};
    currentContents.assign(std::istreambuf_iterator<char>{in}, {});
  }
  constexpr size_t recordSize = 48;
  static_assert(geometryInfoSize(5) == recordSize);
  constexpr size_t currentRecordSize = sizeof(GeometryInfo);
  ASSERT_EQ(currentContents.size(),
            sizeof(uint64_t) + literals.size() * currentRecordSize);
  std::string contents = currentContents.substr(0, sizeof(uint64_t));
  for (size_t i = 0; i < literals.size(); ++i) {
    contents.append(currentContents, sizeof(uint64_t) + i * currentRecordSize,
                    recordSize);
  }
  const uint64_t version5 = 5;
  std::string contents5(reinterpret_cast<const char*>(&version5),
                        sizeof(version5));
  for (size_t i = 0; i < literals.size(); ++i) {
    std::string record(contents.data() + sizeof(uint64_t) + i * recordSize,
                       recordSize);
    if (std::any_of(record.begin(), record.end(),
                    [](char c) { return c != 0; })) {
      std::fill(record.begin() + 28, record.begin() + 32, '\xab');
    }
    contents5 += record;
  }
  qlever::util::writeFileAtomically(geoInfoFilename, contents5);

  // Read the version 5 file. The fields in the bytes `[28, 32)` must be zero:
  // the source CRS "not computed" and the serialization type `WKT`. The
  // geometry is not in the geometry store, which version 5 did not have.
  AnyGeoVocab geoVocab;
  geoVocab.open(filename);
  using Bytes = std::array<uint8_t, sizeof(GeometryInfo)>;
  for (size_t i = 0; i < literals.size(); ++i) {
    auto expected = GeometryInfo::fromWktLiteral(literals[i]);
    auto actual = geoVocab.getGeoInfo(i);
    ASSERT_EQ(actual.has_value(), expected.has_value());
    if (expected.has_value()) {
      EXPECT_EQ(actual.value().getSourceCrsType(), std::nullopt);
      EXPECT_EQ(actual.value().getRequestedInfo<SourceCrsType>(), std::nullopt);
      EXPECT_EQ(actual.value().getGeometryStoreId(), std::nullopt);
      auto expectedBytes = absl::bit_cast<Bytes>(expected.value());
      std::fill(expectedBytes.begin() + 28, expectedBytes.begin() + 32, 0);
      EXPECT_EQ(absl::bit_cast<Bytes>(actual.value()), expectedBytes);
    }
  }
}

// Test that a geoinfo file whose size does not match its version and the number
// of words is rejected.
TEST(GeoVocabularyTest, RejectFileWithWrongRecordSize) {
  const std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  auto cleanup = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename);
  std::vector<std::string> literals{
      "\"LINESTRING(1 1, 2 2, 3 3)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"POINT(3 4)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
  };
  ql::ranges::sort(literals);
  {
    AnyGeoVocab writerVocab;
    auto ww = writerVocab.makeDiskWriterPtr(filename);
    for (const auto& lit : literals) {
      (*ww)(lit, true);
    }
    ww->finish();
  }
  static_assert(sizeof(GeometryInfo) != geometryInfoSize(5));

  // Change only the version in the header of the geoinfo file to 5.
  const std::string geoInfoFilename = AnyGeoVocab::getGeoInfoFilename(filename);
  {
    std::fstream file{geoInfoFilename,
                      std::ios::binary | std::ios::in | std::ios::out};
    const uint64_t version5 = 5;
    file.write(reinterpret_cast<const char*>(&version5), sizeof(version5));
  }
  AnyGeoVocab geoVocab;
  AD_EXPECT_THROW_WITH_MESSAGE(
      geoVocab.open(filename),
      ::testing::AllOf(::testing::HasSubstr("geometry info version 5"),
                       ::testing::HasSubstr("Please rebuild your index")));
}

// Test that a geoinfo file of the serving branch before 2026-10-19 (version 6
// in the header, records of version 7, arbitrary content in the bytes
// `[28, 32)`) is read as version 7 with these bytes zeroed, and that its
// parsed geometries can be used.
TEST(GeoVocabularyTest, ReadOldServingFile) {
  const std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  auto cleanup = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename);
  std::vector<std::string> literals{
      "\"POLYGON((7.8 48.0, 7.9 48.0, 7.9 48.1, 7.8 48.1, 7.8 48.0))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"LINESTRING(1 1, 2 2, 3 3)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"Invalid\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
  };
  ql::ranges::sort(literals);
  {
    AnyGeoVocab writerVocab;
    writerVocab.setParsedGeometriesMinLength(100);
    auto ww = writerVocab.makeDiskWriterPtr(filename);
    for (const auto& lit : literals) {
      (*ww)(lit, true);
    }
    ww->finish();
  }

  // Remember the records as written, then turn the file into one of the old
  // serving branch.
  using Bytes = std::array<uint8_t, sizeof(GeometryInfo)>;
  std::vector<std::optional<Bytes>> expected;
  {
    AnyGeoVocab geoVocab;
    geoVocab.open(filename);
    for (size_t i = 0; i < literals.size(); ++i) {
      auto info = geoVocab.getGeoInfo(i);
      expected.push_back(
          info.has_value() ? std::optional{absl::bit_cast<Bytes>(info.value())}
                           : std::nullopt);
    }
  }
  const std::string geoInfoFilename = AnyGeoVocab::getGeoInfoFilename(filename);
  constexpr size_t oldRecordSize = 56;
  static_assert(geometryInfoSize(7) == oldRecordSize);
  {
    std::string current;
    {
      std::ifstream in{geoInfoFilename, std::ios::binary};
      current.assign(std::istreambuf_iterator<char>{in}, {});
    }
    const uint64_t version6 = 6;
    std::string old(reinterpret_cast<const char*>(&version6), sizeof(version6));
    for (size_t i = 0; i < literals.size(); ++i) {
      std::string record = current.substr(
          sizeof(uint64_t) + i * sizeof(GeometryInfo), oldRecordSize);
      if (expected[i].has_value()) {
        record.replace(28, 4, "\x97\x70\x00\x00", 4);
      }
      old += record;
    }
    std::ofstream out{geoInfoFilename, std::ios::binary | std::ios::trunc};
    out.write(old.data(), old.size());
  }

  // Read the file: the bytes `[28, 32)` are zero, everything else (including
  // the offset of the parsed geometry) is as written.
  AnyGeoVocab geoVocab;
  geoVocab.open(filename);
  size_t numParsed = 0;
  for (size_t i = 0; i < literals.size(); ++i) {
    auto actual = geoVocab.getGeoInfo(i);
    ASSERT_EQ(actual.has_value(), expected[i].has_value());
    if (!actual.has_value()) {
      continue;
    }
    EXPECT_EQ(actual.value().getSourceCrsType(), std::nullopt);
    EXPECT_EQ(actual.value().getSerializationType(), SerializationType::WKT);
    auto expectedBytes = expected[i].value();
    std::fill(expectedBytes.begin() + 28, expectedBytes.begin() + 32, 0);
    EXPECT_EQ(absl::bit_cast<Bytes>(actual.value()), expectedBytes);
    numParsed += geoVocab.getParsedGeometry(i).has_value();
  }
  EXPECT_EQ(numParsed, 1);
  geoVocab.close();
}

// Test that the vocabulary stores the parsed geometries (see `ParsedGeometry`)
// of exactly the valid literals with at least the configured length.
TEST(GeoVocabularyTest, ParsedGeometries) {
  // A polygon with two rings, a shorter line, and an invalid literal longer
  // than the polygon.
  std::vector<std::string> literals{
      "\"POLYGON((7.8 48.0, 7.9 48.0, 7.9 48.1, 7.8 48.1, 7.8 48.0), "
      "(7.82 48.02, 7.88 48.02, 7.88 48.08, 7.82 48.08, 7.82 48.02))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"LINESTRING(7.8 48.0, 7.9 48.1)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>",
      "\"POLYGON((1 1, 2 2, 3 450, 1 1, 2 2, 3 450, 1 1, 2 2, 3 450, 1 1, "
      "2 2, 3 450, 1 1, 2 2, 3 450, 1 1, 2 2, 3 450, 1 1, 2 2, 3 450))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>"};
  ql::ranges::sort(literals);
  const std::string filename = gtestCurrentTestName();
  auto cleanup = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename);

  // Build the vocabulary with a minimum length between the line and the
  // polygon.
  AnyGeoVocab geoVocab;
  geoVocab.setParsedGeometriesMinLength(100);
  auto wordWriter = geoVocab.makeDiskWriterPtr(filename);
  for (const auto& literal : literals) {
    (*wordWriter)(literal, true);
  }
  wordWriter->finish();
  geoVocab.open(filename);

  // Only the polygon has a parsed geometry (one part), and only its geometry
  // info has an offset.
  for (size_t i = 0; i < literals.size(); ++i) {
    bool isPolygon = ql::starts_with(literals[i], "\"POLYGON((7.8");
    auto parsed = geoVocab.getParsedGeometry(i);
    EXPECT_EQ(parsed.has_value(), isPolygon) << literals[i];
    if (parsed.has_value()) {
      EXPECT_EQ(parsed.value().parts().size(), 1);
    }
    auto info = geoVocab.getGeoInfo(i);
    if (info.has_value()) {
      EXPECT_EQ(info.value().getParsedGeometryOffset() >= 0, isPolygon);
    }
  }
  geoVocab.close();
}

// Test that the parsed geometries are read back correctly when they fill many
// write buffers of the `ParsedGeometriesWriter`, and when one of them is larger
// than a write buffer.
TEST(GeoVocabularyTest, ParsedGeometriesInManyWriteBuffers) {
  // 1,000 polygons with 1,500 points each and one polygon with 1.2 million
  // points, all of them circles with different radii around the same center.
  auto circle = [](size_t numPoints, double radius) {
    std::string wkt = "\"POLYGON((";
    for (size_t i = 0; i <= numPoints; ++i) {
      double angle = 2 * M_PI * static_cast<double>(i % numPoints) /
                     static_cast<double>(numPoints);
      absl::StrAppendFormat(&wkt, "%s%.7f %.7f", i == 0 ? "" : ", ",
                            7.8 + radius * std::cos(angle),
                            48.0 + radius * std::sin(angle));
    }
    return wkt + "))\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  };
  std::vector<std::string> literals;
  for (size_t i = 0; i < 1000; ++i) {
    literals.push_back(circle(1500, 0.01 + 0.0001 * static_cast<double>(i)));
  }
  literals.push_back(circle(1'200'000, 0.5));
  ql::ranges::sort(literals);
  const std::string filename = gtestCurrentTestName();
  auto cleanup = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename);

  // Build the vocabulary.
  AnyGeoVocab geoVocab;
  geoVocab.setParsedGeometriesMinLength(100);
  auto wordWriter = geoVocab.makeDiskWriterPtr(filename);
  for (const auto& literal : literals) {
    (*wordWriter)(literal, true);
  }
  wordWriter->finish();
  geoVocab.open(filename);

  // Each polygon has the parsed geometry that `ParsedGeometry` computes for
  // it directly.
  sj::GeometryStore store{ParsedGeometry::spatialJoinConfig(), ".",
                          filename + ".expected", false};
  for (size_t i = 0; i < literals.size(); ++i) {
    auto parsed = geoVocab.getParsedGeometry(i);
    auto expected = ParsedGeometry::fromWktLiteral(literals[i], store);
    ASSERT_TRUE(parsed.has_value());
    ASSERT_TRUE(expected.has_value());
    EXPECT_EQ(parsed.value().toBytes(), expected.value().toBytes()) << i;
  }
  geoVocab.close();
}

// _____________________________________________________________________________
TEST(GeoVocabularyTest, WordWriterDestructor) {
  const std::string lit =
      "\"LINESTRING(1 1, 2 2, 3 3)\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";

  // Create a `GeoVocabulary::WordWriter` and destruct it without a call to
  // `finish()`.
  const std::string filename1 = absl::StrCat(gtestCurrentTestName(), ".1");
  auto cleanup1 = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename1);
  AnyGeoVocab sv1;
  auto wordWriter1 = sv1.makeDiskWriterPtr(filename1);
  (*wordWriter1)(lit, true);
  ASSERT_FALSE(wordWriter1->finishWasCalled());
  wordWriter1.reset();

  // Create a `GeoVocabulary::WordWriter` and destruct it after an explicit
  // call to `finish()`.
  const std::string filename2 = absl::StrCat(gtestCurrentTestName(), ".2");
  auto cleanup2 = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename2);
  AnyGeoVocab sv2;
  auto wordWriter2 = sv2.makeDiskWriterPtr(filename2);
  (*wordWriter2)(lit, true);
  wordWriter2->finish();
  ASSERT_TRUE(wordWriter2->finishWasCalled());
  wordWriter2.reset();
}

// Test that a `GeoVocabulary` with a geo cell grid hands out indices with the
// cell index in the upper bits and translates between indices and positions
// in all its operations.
TYPED_TEST(GeoVocabularyUnderlyingVocabTypedTest, GeoCellGridIndices) {
  using GV = GeoVocabulary<TypeParam>;
  GeoCellGrid grid{2};
  const std::string fn = this->filename();
  auto cleanup = this->getFileCleanup();
  auto cleanupBad = vocabulary_test::makeVocabFileCleanup<GV>(fn + ".bad");
  auto cleanupEmpty = vocabulary_test::makeVocabFileCleanup<GV>(fn + ".empty");
  auto cleanupFull = vocabulary_test::makeVocabFileCleanup<GV>(fn + ".full");
  auto wkt = [](std::string_view content) {
    return absl::StrCat("\"", content, GEO_LITERAL_SUFFIX);
  };

  // Words in (cell index, lexicographic) order: cell 3, cell 12 (twice), the
  // sentinel cell (for the unparsable literal).
  std::string w0 = wkt("POINT(170 -80)");  // cell 3
  std::string w1 = wkt("POINT(-170 80)");  // cell 12
  std::string w2 = wkt("POINT(-171 80)");  // cell 12
  std::string w3 = wkt("NOTAGEOMETRY");    // sentinel (invalid)
  std::vector<std::string> words{w0, w1, w2, w3};
  std::vector<uint64_t> expectedIndices{
      grid.indexFromCellAndPosition(3, 0), grid.indexFromCellAndPosition(12, 1),
      grid.indexFromCellAndPosition(12, 2),
      grid.indexFromCellAndPosition(grid.sentinelCell(), 3)};

  // The writer assigns the indices.
  {
    GV writeVocab;
    writeVocab.setGeoCellGrid(grid);
    auto ww = writeVocab.makeDiskWriterPtr(fn);
    ww->readableName() = "test";
    for (size_t i = 0; i < words.size(); ++i) {
      EXPECT_EQ((*ww)(words[i], false), expectedIndices[i]);
    }
    ww->finish();
  }

  // The grid is not stored with the vocabulary, it has to be set before
  // opening (the index configuration does this).
  GV geoVocab;
  geoVocab.setGeoCellGrid(grid);
  geoVocab.open(fn);
  ASSERT_TRUE(geoVocab.getGeoCellGrid().has_value());
  EXPECT_EQ(geoVocab.getGeoCellGrid().value(), grid);
  EXPECT_EQ(geoVocab.size(), words.size());

  // Retrieval by index, and the translation between index and position in
  // both directions (the cell is recomputed from the stored bounding box, or
  // from the word for the invalid geometry).
  for (size_t i = 0; i < words.size(); ++i) {
    EXPECT_EQ(geoVocab[expectedIndices[i]], words[i]);
    EXPECT_EQ(geoVocab.positionFromIndex(expectedIndices[i]), i);
    EXPECT_EQ(geoVocab.indexFromPosition(i, words[i]), expectedIndices[i]);
  }
  EXPECT_TRUE(geoVocab.getGeoInfo(expectedIndices[0]).has_value());
  EXPECT_FALSE(geoVocab.getGeoInfo(expectedIndices[3]).has_value());
  // NOTE: `lookupBatch` takes `size_t` indices, which is not the same type as
  // `uint64_t` on all platforms.
  std::vector<size_t> batchIndices(expectedIndices.begin(),
                                   expectedIndices.end());
  vocabulary_test::assertLookupResultMatchesVocabularyAtIndices(
      geoVocab, geoVocab.lookupBatch(batchIndices), batchIndices);

  // An index whose position part is out of range is rejected.
  EXPECT_ANY_THROW(geoVocab[grid.indexFromCellAndPosition(3, words.size())]);
  EXPECT_ANY_THROW(
      geoVocab.getGeoInfo(grid.indexFromCellAndPosition(3, words.size())));

  // The grid of an opened vocabulary cannot be changed anymore.
  EXPECT_ANY_THROW(geoVocab.setGeoCellGrid(std::nullopt));
  EXPECT_EQ(geoVocab.getGeoCellGrid(), std::optional{grid});

  // The past-the-end index is larger than every valid index.
  EXPECT_EQ(geoVocab.endIndex(),
            grid.indexFromCellAndPosition(grid.sentinelCell(), words.size()));

  // `scanAll` yields the indices.
  std::vector<uint64_t> scannedIndices;
  for (const auto& indexAndWord : geoVocab.scanAll()) {
    scannedIndices.push_back(indexAndWord.index_);
  }
  EXPECT_THAT(scannedIndices, ::testing::ElementsAreArray(expectedIndices));

  // Binary search returns the indices. The comparator orders WKT literals by
  // cell index first; here it is written by hand, in a follow-up change the
  // `TripleComponentComparator` produces this order.
  auto comparator = [&grid](std::string_view a, std::string_view b) {
    auto key = [&grid](std::string_view w) {
      return std::pair{grid.cellIndexFromWktLiteral(w), w};
    };
    return key(a) < key(b);
  };
  for (size_t i = 0; i < words.size(); ++i) {
    auto wordAndIndex = geoVocab.lower_bound(words[i], comparator);
    ASSERT_FALSE(wordAndIndex.isEnd());
    EXPECT_EQ(wordAndIndex.index(), expectedIndices[i]);
    EXPECT_EQ(wordAndIndex.word(), words[i]);
  }
  // A word larger than all words (same sentinel cell, but lexicographically
  // larger) yields the past-the-end result. `upper_bound` translates the
  // same way.
  EXPECT_TRUE(geoVocab.lower_bound(wkt("ZZZ"), comparator).isEnd());
  EXPECT_EQ(geoVocab.upper_bound(w0, comparator).index(), expectedIndices[1]);
  EXPECT_TRUE(geoVocab.upper_bound(w3, comparator).isEnd());

  // The streamed batch lookup translates the indices, too.
  std::vector<std::vector<size_t>> batches{
      {expectedIndices[2]}, {expectedIndices[0], expectedIndices[3]}};
  const auto expectedBatches = batches;
  auto streamedResults =
      geoVocab.lookupBatchesStreamed(VocabLookupInput{std::move(batches)});
  vocabulary_test::assertStreamedLookupMatchesVocabularyAtIndices(
      geoVocab, streamedResults, expectedBatches);

  // Without the grid, the same files are read with plain positions as
  // indices.
  GV plainVocab;
  plainVocab.open(fn);
  EXPECT_FALSE(plainVocab.getGeoCellGrid().has_value());
  EXPECT_EQ(plainVocab.endIndex(), words.size());
  for (size_t i = 0; i < words.size(); ++i) {
    EXPECT_EQ(plainVocab[i], words[i]);
    EXPECT_EQ(plainVocab.indexFromPosition(i, words[i]), i);
  }

  // Feeding words out of cell order must fail.
  {
    GV badVocab;
    badVocab.setGeoCellGrid(grid);
    auto ww = badVocab.makeDiskWriterPtr(fn + ".bad");
    ww->readableName() = "test";
    (*ww)(w1, false);
    EXPECT_ANY_THROW((*ww)(w0, false));
    ww->finish();
  }

  // The past-the-end index of an empty vocabulary with a grid is 0.
  {
    GV emptyVocab;
    emptyVocab.setGeoCellGrid(grid);
    emptyVocab.makeDiskWriterPtr(fn + ".empty")->finish();
    emptyVocab.open(fn + ".empty");
    EXPECT_EQ(emptyVocab.endIndex(), 0u);
  }

  // The finest grid leaves only two position bits, so the fourth word does
  // not fit anymore (one position stays free for the past-the-end index).
  {
    GV fullVocab;
    fullVocab.setGeoCellGrid(GeoCellGrid{28});
    auto ww = fullVocab.makeDiskWriterPtr(fn + ".full");
    ww->readableName() = "test";
    for (size_t i = 0; i < 3; ++i) {
      (*ww)(w0, false);
    }
    AD_EXPECT_THROW_WITH_MESSAGE((*ww)(w0, false),
                                 ::testing::HasSubstr("Too many WKT literals"));
    ww->finish();
  }
}

// Test that the `WordWriter` parses the valid geometries into the geometry
// store under their position, except for points and short lines with two
// points, such that a spatial join can use them via the ID and the bounding
// box in their `GeometryInfo`, without parsing.
TEST(GeoVocabularyTest, GeometryStore) {
  // Two overlapping squares, a line that crosses both, a multipolygon with one
  // part inside the second square, a square far away, a point, a short line
  // with two points, a line with trailing input (which only `libspatialjoin`
  // rejects) and an invalid literal, and the `gid` of each of them in the
  // geometry store (from its position).
  auto wkt = [](std::string_view content) {
    return absl::StrCat("\"", content, GEO_LITERAL_SUFFIX);
  };
  std::string line = wkt("LINESTRING(1.5 0, 1.6 1.5, 1.5 3)");
  std::string square1 = wkt("POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))");
  std::string square2 = wkt("POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))");
  std::string multi =
      wkt("MULTIPOLYGON(((10 10, 11 10, 11 11, 10 11, 10 10)), "
          "((2.5 2.5, 2.8 2.5, 2.8 2.8, 2.5 2.8, 2.5 2.5)))");
  std::string farSquare = wkt("POLYGON((50 50, 51 50, 51 51, 50 51, 50 50))");
  std::string point = wkt("POINT(1.5 1.5)");
  std::string segment = wkt("LINESTRING(20.3 20.3, 20.3001 20.3001)");
  std::string trailing = wkt("LINESTRING(1.5 0, 1.6 1.5, 1.5 3) x");
  std::string invalid = wkt("NOTAGEOMETRY");
  std::vector<std::string> literals{line,  square1, square2,  multi,  farSquare,
                                    point, segment, trailing, invalid};
  ql::ranges::sort(literals);
  auto gidOf = [&literals](const std::string& literal) {
    return AnyGeoVocab::geometryStoreGid(ql::ranges::find(literals, literal) -
                                         literals.begin());
  };

  // Write the literals with the `WordWriter` and open the vocabulary.
  const std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  auto cleanup = vocabulary_test::makeVocabFileCleanup<AnyGeoVocab>(filename);
  {
    AnyGeoVocab writerVocab;
    writerVocab.setBuildGeometryStore(true);
    auto ww = writerVocab.makeDiskWriterPtr(filename);
    for (const auto& lit : literals) {
      (*ww)(lit, true);
    }
    ww->finish();
  }
  AnyGeoVocab geoVocab;
  geoVocab.open(filename);

  // Every valid geometry except the point, the short line with two points and
  // the line with trailing input is in the store.
  for (size_t i = 0; i < literals.size(); ++i) {
    auto info = geoVocab.getGeoInfo(i);
    EXPECT_EQ(info.has_value(), literals[i] != invalid);
    if (info.has_value()) {
      EXPECT_EQ(info.value().getGeometryStoreId().has_value(),
                literals[i] != point && literals[i] != segment &&
                    literals[i] != trailing)
          << literals[i];
    }
  }

  // The `gid` of a position is translated back, other strings are not.
  EXPECT_EQ(AnyGeoVocab::positionOfGeometryStoreGid(
                AnyGeoVocab::geometryStoreGid(42)),
            42u);
  EXPECT_EQ(AnyGeoVocab::positionOfGeometryStoreGid("42"), std::nullopt);
  EXPECT_EQ(AnyGeoVocab::positionOfGeometryStoreGid("vx"), std::nullopt);

  // A spatial join that collects the pairs of different geometries that
  // intersect, by their `gid`s.
  sj::SpatialJoinCfg cfg;
  cfg.numThreads = 1;
  cfg.numCacheBuckets = 1;
  const std::string sepIntersects = cfg.sepIsect;
  std::set<std::pair<std::string, std::string>> intersecting;
  cfg.writeRelCb = [&](size_t, const char* a, size_t aSize, const char* b,
                       size_t bSize, const char* pred, size_t predSize) {
    std::string first{a, aSize};
    std::string second{b, bSize};
    if (std::string_view{pred, predSize} == sepIntersects && first != second) {
      intersecting.insert(std::minmax(first, second));
    }
  };

  // One sweep event per stored geometry, from the ID and the bounding box in
  // its `GeometryInfo`, without parsing.
  sj::GeometryStore store{cfg, "",
                          AnyGeoVocab::getGeometryStorePrefix(filename)};
  sj::GeometryCache cache{cfg};
  const uint8_t storeId = cache.addStore(&store);
  sj::SweepEventList events{cfg, ".", filename};
  for (size_t i = 0; i < literals.size(); ++i) {
    auto info = geoVocab.getGeoInfo(i);
    if (info.has_value() && info.value().getGeometryStoreId().has_value()) {
      events.add(info.value().getGeometryStoreId().value().id_,
                 ad_utility::detail::boundingBoxToUtilBox(
                     info.value().getBoundingBox()),
                 ::util::geo::CRSType::CRS84, storeId);
    }
  }
  events.finalize(1);

  // A self join reports the pairs among the line and the two squares, and the
  // multipolygon with the second square, but nothing for the far square.
  sj::Sweeper{cfg, &cache}.sweep(&events);
  std::set<std::pair<std::string, std::string>> expected{
      std::minmax(gidOf(line), gidOf(square1)),
      std::minmax(gidOf(line), gidOf(square2)),
      std::minmax(gidOf(square1), gidOf(square2)),
      std::minmax(gidOf(multi), gidOf(square2))};
  EXPECT_EQ(intersecting, expected);
}

}  // namespace
