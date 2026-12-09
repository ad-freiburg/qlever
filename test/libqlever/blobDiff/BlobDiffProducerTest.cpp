// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <gmock/gmock.h>
#include <sectioned_zstd/SectionedDiff.h>

#include <fstream>
#include <iostream>
#include <iterator>
#include <regex>
#include <set>
#include <string>
#include <variant>
#include <vector>

#include "../../util/GTestHelpers.h"
#include "backports/algorithm.h"
#include "backports/filesystem.h"
#include "libqlever/BlobCompression.h"
#include "libqlever/NamedCachedQueryBlobManager.h"
#include "libqlever/Qlever.h"
#include "libqlever/blobDiff/BlobDiff.h"
#include "libqlever/blobDiff/BlobDiffProducer.h"
#include "util/File.h"
#include "util/FilesystemHelpers.h"
#include "util/SourceLocation.h"
#include "util/json.h"

using namespace qlever;
using namespace testing;
using qlever::util::readBinaryFile;

namespace {
namespace fs = ql::filesystem;

// The path of a file in the directory with the test data.
std::string dataFile(std::string_view name) {
  return absl::StrCat(QLEVER_LIBQLEVER_TEST_DATA_DIR, "/", name);
}

// The Turtle file of the weekly snapshot `week` (0 to 3) of the synthetic
// street network (see `data/snapshot_v*.ttl`).
std::string snapshotFile(size_t week) {
  return dataFile(absl::StrCat("snapshot_v", week, ".ttl"));
}

// The config that is used by all the tests.
BlobDiffConfig snapshotConfig() {
  return BlobDiffConfig::fromFile(dataFile("snapshot-config.yaml"));
}

// The same config, but without any automatic compaction of the geo indices, so
// that the sizes of the diffs do not depend on the compaction policy.
BlobDiffConfig snapshotConfigWithoutCompaction() {
  auto config = snapshotConfig();
  config.maxGeoSegments_ = 100;
  config.maxDeadShapeRatio_ = 1.0;
  return config;
}

// Return the name of a directory that is named after the running test, and
// make sure that it does not exist. `suffix` allows for several directories.
std::string freshDirectory(std::string_view suffix = "") {
  std::string result = absl::StrCat(gtestCurrentTestName(), suffix);
  fs::remove_all(result);
  return result;
}

// Read the whole file `path` as a string.
std::string readTextFile(const std::string& path) {
  auto bytes = readBinaryFile(path);
  return {bytes.begin(), bytes.end()};
}

// Return the lines of `text` in sorted order.
std::vector<std::string> sortedLines(std::string_view text) {
  std::vector<std::string> lines = absl::StrSplit(text, '\n');
  ql::ranges::sort(lines);
  return lines;
}

// Expect that `actual` and `expected` consist of the same lines (in any order,
// but with the same multiplicities). On a mismatch, report the lines that are
// only in one of them (the first few of them, abbreviated).
void expectSameLines(std::string_view actual, std::string_view expected,
                     std::string_view context) {
  auto actualLines = sortedLines(actual);
  auto expectedLines = sortedLines(expected);
  if (actualLines == expectedLines) {
    return;
  }
  auto difference = [](const std::vector<std::string>& a,
                       const std::vector<std::string>& b) {
    std::vector<std::string> result;
    ql::ranges::set_difference(a, b, std::back_inserter(result));
    if (result.size() > 5) {
      result.resize(5);
    }
    for (auto& line : result) {
      line = line.substr(0, 250);
    }
    return result;
  };
  ADD_FAILURE()
      << context << ": the answers differ (" << actualLines.size() << " vs "
      << expectedLines.size() << " lines). Only in the actual answer: "
      << ::testing::PrintToString(difference(actualLines, expectedLines))
      << ". Only in the expected answer: "
      << ::testing::PrintToString(difference(expectedLines, actualLines));
}

// Load the compressed blob into a fresh `Qlever` instance without index.
std::unique_ptr<Qlever> loadBlob(ql::span<const char> compressedBlob) {
  auto result = std::make_unique<Qlever>(EngineConfig{}, /*skipLoading=*/true);
  EXPECT_NO_THROW(
      result->deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob));
  return result;
}

// The variables that are selected by `query` (separated by spaces), e.g.
// `?street ?wkt`.
std::string selectedVariables(const std::string& query) {
  std::smatch match;
  EXPECT_TRUE(std::regex_search(query, match,
                                std::regex{R"(SELECT\s+((?:\?\w+\s+)+)WHERE)"}))
      << query;
  return match[1];
}

// The query that reads all columns of the pinned result of `query`.
std::string readPinnedQuery(const BlobDiffConfig::NamedQuery& query) {
  return absl::StrCat("SELECT ", selectedVariables(query.query_),
                      "WHERE { SERVICE ql:cached-result-with-name-",
                      query.name_, " {} }");
}

// The variable that is selected first by `query`, e.g. `?street`.
std::string firstSelectedVariable(const std::string& query) {
  auto variables = selectedVariables(query);
  return variables.substr(0, variables.find(' '));
}

// A spatial join of the single `point` (given as `x y`) with the geo index of
// the pinned result `name`, which has the geometries in `geoVar`. Return the
// variable `selected`.
std::string spatialJoinQuery(const BlobDiffConfig::NamedQuery& query,
                             std::string_view point, size_t maxDistance) {
  return absl::StrCat(
      "PREFIX qlss: <https://qlever.cs.uni-freiburg.de/spatialSearch/> "
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#> SELECT ",
      firstSelectedVariable(query.query_), " WHERE { VALUES ?geo1 { \"POINT(",
      point, ")\"^^geo:wktLiteral } SERVICE qlss: { _:config qlss:right ",
      query.geoIndexVar_.value(), " ; qlss:left ?geo1 ; qlss:maxDistance ",
      maxDistance,
      " ; qlss:algorithm qlss:experimentalPointPolyline ; "
      "qlss:experimentalRightCacheName \"",
      query.name_, "\" . } }");
}

// The first vertex of the first geometry of each of the weekly snapshots (as
// `x y`), and one vertex from the middle of the first snapshot.
std::vector<std::string> samplePoints() {
  std::vector<std::string> result;
  std::regex vertex{R"(LINESTRING\(([0-9.]+) ([0-9.]+)[,)])"};
  for (size_t week = 0; week < 4; ++week) {
    auto text = readTextFile(snapshotFile(week));
    std::smatch match;
    EXPECT_TRUE(std::regex_search(text, match, vertex));
    result.push_back(absl::StrCat(match[1].str(), " ", match[2].str()));
    if (week == 0) {
      auto it = std::sregex_iterator(text.begin(), text.end(), vertex);
      std::advance(it, 5);
      result.push_back(absl::StrCat((*it)[1].str(), " ", (*it)[2].str()));
    }
  }
  return result;
}

// Expect that the two compressed blobs yield the same answers (as sets of
// lines) for the contents of all named queries and for spatial joins with the
// sample points on all geo indices.
void expectSameAnswers(const BlobDiffConfig& config,
                       ql::span<const char> actualBlob,
                       ql::span<const char> expectedBlob,
                       std::string_view context) {
  auto actual = loadBlob(actualBlob);
  auto expected = loadBlob(expectedBlob);
  size_t numNonEmptySpatialAnswers = 0;
  for (const auto& query : config.namedQueries_) {
    auto read = readPinnedQuery(query);
    expectSameLines(actual->query(read, ad_utility::MediaType::tsv),
                    expected->query(read, ad_utility::MediaType::tsv),
                    absl::StrCat(context, ", named query ", query.name_));
    if (!query.geoIndexVar_.has_value()) {
      continue;
    }
    for (const auto& point : samplePoints()) {
      auto spatial = spatialJoinQuery(query, point, 300);
      auto expectedSpatial =
          expected->query(spatial, ad_utility::MediaType::tsv);
      // The header line and the final empty line are always there.
      numNonEmptySpatialAnswers += sortedLines(expectedSpatial).size() > 2;
      expectSameLines(actual->query(spatial, ad_utility::MediaType::tsv),
                      expectedSpatial,
                      absl::StrCat(context, ", spatial join with ", query.name_,
                                   " at ", point));
    }
  }
  // The comparison would be meaningless if all answers were empty.
  EXPECT_GT(numNonEmptySpatialAnswers, 0u) << context;
}

// The result of `init` and of all weekly steps.
struct Weeks {
  // `blobs_[k]` is the blob of week `k`, and `diffs_[k]` the diff file that
  // turns `blobs_[k - 1]` into it (empty for `k == 0`).
  std::vector<std::vector<char>> blobs_;
  std::vector<std::vector<char>> diffs_;
  std::vector<std::string> statistics_;
  std::vector<blobDiff::BlobDiffApplicationCost> costs_;
  std::vector<size_t> numInserted_;
  std::vector<size_t> numDeleted_;
};

// Apply the `diffFile` to the compressed `baseBlob` and return the result,
// compressed with the `compressionLevel` (fail the test on error).
std::vector<char> applyOrFail(
    ql::span<const char> baseBlob, ql::span<const char> diffFile,
    int compressionLevel = defaultBlobCompressionLevel,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  auto result = blobDiff::applyBlobDiffToCompressedBase(
      baseBlob, diffFile, ad_utility::MemorySize::gigabytes(1),
      compressionLevel);
  if (const auto* error = std::get_if<blobDiff::BlobDiffError>(&result)) {
    ADD_FAILURE() << error->message_;
    return {};
  }
  return std::get<std::vector<char>>(std::move(result));
}

// Run `init` with the first and `step` with the following weekly snapshots
// (up to and including `lastWeek`), and check the self-consistency of every
// step.
Weeks runWeeks(const BlobDiffConfig& config, const std::string& stateDir,
               size_t lastWeek, std::set<size_t> compactedWeeks = {}) {
  Weeks weeks;
  weeks.blobs_.push_back(
      BlobDiffProducer::init(config, snapshotFile(0), stateDir));
  weeks.diffs_.emplace_back();
  weeks.statistics_.emplace_back();
  weeks.costs_.emplace_back();
  weeks.numInserted_.push_back(0);
  weeks.numDeleted_.push_back(0);
  EXPECT_EQ(readBinaryFile(absl::StrCat(stateDir, "/current.blob")),
            weeks.blobs_[0]);
  for (size_t week = 1; week <= lastWeek; ++week) {
    auto result = BlobDiffProducer::step(config, snapshotFile(week), stateDir,
                                         compactedWeeks.contains(week));
    EXPECT_EQ(applyOrFail(weeks.blobs_.back(), result.diffFile_), result.blob_)
        << "week " << week;
    EXPECT_EQ(readBinaryFile(absl::StrCat(stateDir, "/current.blob")),
              result.blob_);
    std::cout << "Week " << week << ": compressed blob " << result.blob_.size()
              << " bytes, diff file " << result.diffFile_.size() << " bytes, "
              << result.numInsertedTriples_ << " triples inserted, "
              << result.numDeletedTriples_ << " triples deleted\n"
              << result.statistics_ << std::endl;
    weeks.blobs_.push_back(std::move(result.blob_));
    weeks.diffs_.push_back(std::move(result.diffFile_));
    weeks.statistics_.push_back(std::move(result.statistics_));
    weeks.costs_.push_back(result.applicationCost_);
    weeks.numInserted_.push_back(result.numInsertedTriples_);
    weeks.numDeleted_.push_back(result.numDeletedTriples_);
  }
  return weeks;
}

// Decompress the compressed `blob` (fail the test on error).
std::vector<char> decompress(ql::span<const char> blob) {
  auto result = NamedCachedQueryBlobManager::tryToDecompressBlob(blob, {});
  if (const auto* error =
          std::get_if<NamedCachedQueryBlobManager::BlobError>(&result)) {
    ADD_FAILURE() << error->message_;
    return {};
  }
  const auto& bytes = std::get<0>(result);
  return {bytes.begin(), bytes.end()};
}

// The ratio of the size of the diff file to the size of the compressed blob of
// the `week`.
double diffRatio(const Weeks& weeks, size_t week) {
  return static_cast<double>(weeks.diffs_[week].size()) /
         static_cast<double>(weeks.blobs_[week].size());
}

// The number of segments of the geo index of the pinned result `name`.
size_t numGeoSegments(const Qlever& qlever, std::string_view name) {
  auto entry = qlever.namedResultCache().get(std::string{name});
  AD_CORRECTNESS_CHECK(entry != nullptr && entry->cachedGeoIndex_.has_value());
  return entry->cachedGeoIndex_->numSegments();
}
}  // namespace

// Test that the blob of every week answers like the blob of an index that was
// built from the snapshot of that week, that every diff only applies to the
// blob of the week before, and the output of `inspect`.
TEST(BlobDiffProducer, weeklyStepsAreSelfConsistentAndEquivalentToFreshBuilds) {
  auto config = snapshotConfig();
  std::string stateDir = freshDirectory();
  std::string referenceDir = freshDirectory("_reference");
  absl::Cleanup cleanup = [&] {
    fs::remove_all(stateDir);
    fs::remove_all(referenceDir);
  };
  auto weeks = runWeeks(config, stateDir, 3);

  // The `inspect` function describes the blob and the diff.
  auto description = BlobDiffProducer::inspect(
      weeks.blobs_[3], ql::span<const char>{weeks.diffs_[3]});
  EXPECT_THAT(description, HasSubstr("Blob: "));
  EXPECT_THAT(description, HasSubstr("SHA-256"));
  // Without checksums in the diff (the default), only the sizes are compared.
  EXPECT_THAT(description,
              HasSubstr("The diff probably yields this blob (same size)."));
  EXPECT_THAT(description, HasSubstr("checksums: none"));
  EXPECT_THAT(BlobDiffProducer::inspect(weeks.blobs_[2],
                                        ql::span<const char>{weeks.diffs_[3]}),
              HasSubstr("The diff probably applies to this blob (same size)."));
  EXPECT_THAT(BlobDiffProducer::inspect(weeks.blobs_[0],
                                        ql::span<const char>{weeks.diffs_[3]}),
              HasSubstr("The diff is unrelated to this blob."));
  EXPECT_THAT(BlobDiffProducer::inspect(weeks.blobs_[3], std::nullopt),
              Not(HasSubstr("The diff")));
  // A diff file with an invalid header is reported, but does not throw.
  std::vector<char> garbage{'n', 'o', ' ', 'd', 'i', 'f', 'f'};
  auto garbageDescription =
      BlobDiffProducer::inspect(weeks.blobs_[3], ql::span<const char>{garbage});
  EXPECT_THAT(garbageDescription, HasSubstr("Blob: "));
  EXPECT_THAT(garbageDescription, HasSubstr("The diff file is invalid"));

  // The diff of a week only applies to the blob of the week before.
  auto wrongBase = blobDiff::applyBlobDiffToCompressedBase(
      weeks.blobs_[0], weeks.diffs_[3], ad_utility::MemorySize::gigabytes(1));
  ASSERT_TRUE(std::holds_alternative<blobDiff::BlobDiffError>(wrongBase));
  EXPECT_EQ(std::get<blobDiff::BlobDiffError>(wrongBase).type_,
            blobDiff::BlobDiffErrorType::wrongBase);

  // Each blob answers the same as the blob of a freshly built index of the
  // same snapshot, which was serialized without a base.
  for (size_t week = 0; week <= 3; ++week) {
    auto reference = BlobDiffProducer::init(
        config, snapshotFile(week), absl::StrCat(referenceDir, "/week", week));
    expectSameAnswers(config, weeks.blobs_[week], reference,
                      absl::StrCat("week ", week));
  }

  // The data changes in every week.
  for (size_t week = 1; week <= 3; ++week) {
    EXPECT_GT(weeks.numInserted_[week], 0u);
    EXPECT_GT(weeks.numDeleted_[week], 0u);
  }
}

// Test the producer with sectioned blobs: every blob is a sectioned blob that
// answers like the ordinary blob of the same week, every diff is a
// sectioned diff that copies the header and the vocabulary, and the sectioned
// blobs can be switched on for an existing state directory.
TEST(BlobDiffProducer, sectionedBlobsAndDiffs) {
  auto ordinaryConfig = snapshotConfig();
  auto config = ordinaryConfig;
  config.sectionedBlobs_ = true;
  // The blobs of the test data are small.
  config.averageSectionSize_ = blobCompression::minAverageSectionSize;
  std::string stateDir = freshDirectory();
  std::string ordinaryDir = freshDirectory("_ordinary");
  std::string switchedDir = freshDirectory("_switched");
  absl::Cleanup cleanup = [&] {
    fs::remove_all(stateDir);
    fs::remove_all(ordinaryDir);
    fs::remove_all(switchedDir);
  };
  auto weeks = runWeeks(config, stateDir, 2);
  auto ordinaryWeeks = runWeeks(ordinaryConfig, ordinaryDir, 2);
  for (size_t week = 0; week <= 2; ++week) {
    EXPECT_TRUE(blobCompression::isSectionedBlob(weeks.blobs_[week]));
    EXPECT_FALSE(blobCompression::isSectionedBlob(ordinaryWeeks.blobs_[week]));
    // The blobs of two state directories are not byte for byte the same (the
    // index metadata differs), but they answer the same.
    expectSameAnswers(config, weeks.blobs_[week], ordinaryWeeks.blobs_[week],
                      absl::StrCat("week ", week));
  }
  for (size_t week = 1; week <= 2; ++week) {
    const auto& diff = weeks.diffs_[week];
    EXPECT_TRUE(blobDiff::isSectionedBlobDiff(diff));
    auto summary = sectioned_zstd::describeDiff(
                       sectioned_zstd::ConstBytes{diff.data(), diff.size()})
                       .value();
    std::cout << "Week " << week << ": " << summary.toString() << std::endl;
    // At least the header and the vocabulary are copied.
    EXPECT_GE(summary.numCopiedSections_, 2u);
    EXPECT_GT(summary.copiedBytes_, 0u);
    EXPECT_THAT(weeks.statistics_[week], StartsWith("Sectioned diff of"));
    EXPECT_THAT(weeks.statistics_[week],
                HasSubstr("Applying the sectioned diff decompresses"));
    const auto& cost = weeks.costs_[week];
    EXPECT_TRUE(cost.isSectioned_);
    EXPECT_GT(cost.copiedTargetBytes_, 0u);
    EXPECT_LT(cost.fractionOfTargetCompressed(), 1.0);
  }
  // The ordinary diffs decompress and compress everything.
  for (size_t week = 1; week <= 2; ++week) {
    EXPECT_FALSE(ordinaryWeeks.costs_[week].isSectioned_);
    EXPECT_DOUBLE_EQ(ordinaryWeeks.costs_[week].fractionOfBaseDecompressed(),
                     1.0);
  }

  // `inspect` describes the sectioned blob, and whether the diff applies.
  auto description = BlobDiffProducer::inspect(
      weeks.blobs_[1], ql::span<const char>{weeks.diffs_[2]});
  EXPECT_THAT(description, HasSubstr("sectioned blob with"));
  EXPECT_THAT(description, HasSubstr("Sectioned diff of"));
  EXPECT_THAT(description, HasSubstr("The diff applies to this blob."));
  EXPECT_THAT(BlobDiffProducer::inspect(weeks.blobs_[2],
                                        ql::span<const char>{weeks.diffs_[2]}),
              HasSubstr("The diff does not apply to this blob"));
  // A truncated sectioned diff is reported, but does not throw.
  std::vector<char> truncated(weeks.diffs_[2].begin(),
                              weeks.diffs_[2].begin() + 20);
  EXPECT_THAT(BlobDiffProducer::inspect(weeks.blobs_[1],
                                        ql::span<const char>{truncated}),
              HasSubstr("The diff file is invalid"));

  // Switch on the sectioned blobs after the first week of an ordinary state
  // directory: the first sectioned diff applies to the ordinary blob.
  auto initial =
      BlobDiffProducer::init(ordinaryConfig, snapshotFile(0), switchedDir);
  auto switched =
      BlobDiffProducer::step(config, snapshotFile(1), switchedDir, false);
  EXPECT_TRUE(blobCompression::isSectionedBlob(switched.blob_));
  EXPECT_TRUE(blobDiff::isSectionedBlobDiff(switched.diffFile_));
  EXPECT_EQ(applyOrFail(initial, switched.diffFile_), switched.blob_);
  expectSameAnswers(config, switched.blob_, weeks.blobs_[1], "switched on");
  // And off again: the diff is an ordinary diff from the sectioned blob.
  auto switchedBack = BlobDiffProducer::step(ordinaryConfig, snapshotFile(2),
                                             switchedDir, false);
  EXPECT_FALSE(blobCompression::isSectionedBlob(switchedBack.blob_));
  EXPECT_FALSE(blobDiff::isSectionedBlobDiff(switchedBack.diffFile_));
  EXPECT_EQ(applyOrFail(switched.blob_, switchedBack.diffFile_),
            switchedBack.blob_);
  expectSameAnswers(config, switchedBack.blob_, ordinaryWeeks.blobs_[2],
                    "switched off");
}

// Test that the diff of a week is small compared to the blob, and much smaller
// than the diff to a blob that was built from scratch.
TEST(BlobDiffProducer, diffsAreSmallAndIdsAreStable) {
  auto config = snapshotConfigWithoutCompaction();
  std::string stateDir = freshDirectory();
  std::string referenceDir = freshDirectory("_reference");
  absl::Cleanup cleanup = [&] {
    fs::remove_all(stateDir);
    fs::remove_all(referenceDir);
  };
  auto weeks = runWeeks(config, stateDir, 3);

  for (size_t week = 1; week <= 3; ++week) {
    std::cout << "Week " << week << ": diff file " << weeks.diffs_[week].size()
              << " of " << weeks.blobs_[week].size() << " compressed bytes ("
              << diffRatio(weeks, week) << ")" << std::endl;
  }
  // The observed ratios (week 1 to 3) are about 0.13, 0.28, and 0.04: the
  // blob is small, so the cache keys and the maps of the entries (which change
  // every week) are a noticeable part of the diff, and week 2 replaces about
  // half of the data. The bounds have about twice the observed values.
  EXPECT_LT(diffRatio(weeks, 1), 0.3);
  EXPECT_LT(diffRatio(weeks, 2), 0.6);
  EXPECT_LT(diffRatio(weeks, 3), 0.08);

  // The diffs are only small because the blobs are written incrementally,
  // which keeps the `Id`s of all words and the segments of the secondary
  // vocabulary and of the geo indices stable: the diff between the blob of
  // week 2 and a freshly built blob of week 3 (same data, but the words of
  // all weeks are in the main vocabulary) is many times larger (observed:
  // about six times).
  auto reference =
      BlobDiffProducer::init(config, snapshotFile(3), referenceDir);
  auto freshDiff = blobDiff::computeBlobDiff(decompress(weeks.blobs_[2]),
                                             decompress(reference));
  std::cout << "Diff to a fresh build of week 3: " << freshDiff.size()
            << " bytes, incremental: " << weeks.diffs_[3].size() << " bytes"
            << std::endl;
  EXPECT_GT(freshDiff.size(), 3 * weeks.diffs_[3].size());
}

// Test that a step with the Turtle file of the previous week gives the same
// decompressed blob and a diff of a few bytes.
TEST(BlobDiffProducer, stepWithoutChangesGivesTinyDiff) {
  auto config = snapshotConfig();
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  auto weeks = runWeeks(config, stateDir, 1);
  auto unchanged =
      BlobDiffProducer::step(config, snapshotFile(1), stateDir, false);
  EXPECT_EQ(unchanged.numInsertedTriples_, 0u);
  EXPECT_EQ(unchanged.numDeletedTriples_, 0u);
  std::cout << "Diff file for no changes: " << unchanged.diffFile_.size()
            << " bytes for a blob of " << unchanged.blob_.size() << " bytes"
            << std::endl;
  // Observed: about 120 bytes, mostly the header of the diff file.
  EXPECT_LT(unchanged.diffFile_.size(), 1000u);
  EXPECT_EQ(decompress(unchanged.blob_), decompress(weeks.blobs_[1]));
}

// Test that `diffBetween` gives a diff between the blobs of two arbitrary
// weeks, and that it rejects blobs that it cannot reproduce byte for byte.
TEST(BlobDiffProducer, diffBetweenSkipsWeeks) {
  auto config = snapshotConfig();
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  auto weeks = runWeeks(config, stateDir, 3);

  // A consumer with the blob of week 0 directly obtains the blob of week 2 or
  // 3, byte for byte.
  for (size_t target : {2, 3}) {
    auto result = BlobDiffProducer::diffBetween(config, weeks.blobs_[0],
                                                weeks.blobs_[target]);
    EXPECT_EQ(result.blob_, weeks.blobs_[target]);
    EXPECT_EQ(applyOrFail(weeks.blobs_[0], result.diffFile_),
              weeks.blobs_[target])
        << target;
    EXPECT_EQ(result.statistics_,
              absl::StrCat(blobDiff::describeBlobDiff(result.diffFile_), "\n",
                           result.applicationCost_.toString()));
    // An ordinary diff decompresses the whole base.
    EXPECT_FALSE(result.applicationCost_.isSectioned_);
    EXPECT_EQ(result.applicationCost_.fractionOfBaseDecompressed(), 1.0);
    EXPECT_EQ(result.numInsertedTriples_, 0u);
    EXPECT_EQ(result.numDeletedTriples_, 0u);
    // The diff only applies to the blob of week 0.
    auto wrongBase = blobDiff::applyBlobDiffToCompressedBase(
        weeks.blobs_[1], result.diffFile_,
        ad_utility::MemorySize::gigabytes(1));
    EXPECT_TRUE(std::holds_alternative<blobDiff::BlobDiffError>(wrongBase));
  }

  // The diff of consecutive weeks is the same as the one of `step`, and the
  // diff options of the config are used.
  EXPECT_EQ(
      BlobDiffProducer::diffBetween(config, weeks.blobs_[2], weeks.blobs_[3])
          .diffFile_,
      weeks.diffs_[3]);
  auto withChecksums = config;
  withChecksums.diffChecksumType_ = blobDiff::BlobChecksumType::crc32c;
  auto checked = BlobDiffProducer::diffBetween(withChecksums, weeks.blobs_[3],
                                               weeks.blobs_[1]);
  EXPECT_THAT(checked.statistics_, HasSubstr("checksums: crc32c"));
  EXPECT_EQ(applyOrFail(weeks.blobs_[3], checked.diffFile_), weeks.blobs_[1]);

  // Blobs that cannot be decompressed, or a target that is not compressed with
  // the compression level of the config, are rejected.
  std::vector<char> garbage(200, 'x');
  EXPECT_ANY_THROW(
      BlobDiffProducer::diffBetween(config, garbage, weeks.blobs_[1]));
  EXPECT_ANY_THROW(
      BlobDiffProducer::diffBetween(config, weeks.blobs_[1], garbage));
  auto otherLevel = NamedCachedQueryBlobManager::compressBlob(
      decompress(weeks.blobs_[1]), 19);
  AD_EXPECT_THROW_WITH_MESSAGE(
      BlobDiffProducer::diffBetween(config, weeks.blobs_[0], otherLevel),
      HasSubstr("does not yield the target compressed blob byte for byte"));
}

// Test that a literal that only changes its lexical form but not its value is
// neither inserted nor deleted (its `Id` is the same), whereas a change of the
// value or of the type is.
TEST(BlobDiffProducer, lexicalChangeOfLiteralIsNoDelta) {
  auto config = BlobDiffConfig::fromYaml(R"(
index:
  numThreads: 2
namedQueries:
  - name: all
    query: SELECT ?s ?o WHERE { ?s <p> ?o }
)");
  std::string stateDir = freshDirectory();
  std::string base = gtestCurrentTestName();
  std::vector<std::string> files;
  absl::Cleanup cleanup = [&] {
    fs::remove_all(stateDir);
    for (const auto& file : files) {
      ad_utility::deleteFile(file);
    }
  };
  auto writeTurtle = [&](std::string_view suffix, std::string_view content) {
    std::string file = absl::StrCat(base, "-", suffix, ".ttl");
    files.push_back(file);
    auto stream = ad_utility::makeOfstream(file);
    stream << content;
    return file;
  };
  constexpr std::string_view xsd = "^^<http://www.w3.org/2001/XMLSchema#";
  auto turtle = [&](std::string_view intLiteral,
                    std::string_view doubleLiteral) {
    return absl::StrCat("<a> <p> \"", intLiteral, "\"", xsd,
                        "int> .\n<a> <p> \"", doubleLiteral, "\"", xsd,
                        "double> .\n<b> <p> <c> .\n");
  };
  BlobDiffProducer::init(config, writeTurtle("week0", turtle("1", "1.0")),
                         stateDir);

  // Only the lexical forms change.
  auto lexical = BlobDiffProducer::step(
      config, writeTurtle("week1", turtle("01", "1.0e0")), stateDir);
  EXPECT_EQ(lexical.numInsertedTriples_, 0u);
  EXPECT_EQ(lexical.numDeletedTriples_, 0u);

  // A change of the value.
  auto changed = BlobDiffProducer::step(
      config, writeTurtle("week2", turtle("2", "1.0e0")), stateDir);
  EXPECT_EQ(changed.numInsertedTriples_, 1u);
  EXPECT_EQ(changed.numDeletedTriples_, 1u);
  EXPECT_EQ(applyOrFail(lexical.blob_, changed.diffFile_), changed.blob_);

  // A change of the type with the same number (`2` to `2.0`) is a change as
  // well.
  auto retyped = BlobDiffProducer::step(
      config,
      writeTurtle("week3", absl::StrCat("<a> <p> \"2.0\"", xsd,
                                        "double> .\n<a> <p> \"1.0e0\"", xsd,
                                        "double> .\n<b> <p> <c> .\n")),
      stateDir);
  EXPECT_EQ(retyped.numInsertedTriples_, 1u);
  EXPECT_EQ(retyped.numDeletedTriples_, 1u);
  EXPECT_EQ(applyOrFail(changed.blob_, retyped.diffFile_), retyped.blob_);
}

// Test that every week adds a segment to each geo index, and that a forced
// compaction rebuilds each of them as a single segment.
TEST(BlobDiffProducer, geoIndicesAreSegmentedAndCanBeCompacted) {
  auto config = snapshotConfigWithoutCompaction();
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  auto weeks = runWeeks(config, stateDir, 2);
  const std::vector<std::string> geoEntries{"streetGeometries", "districts"};

  // Without compaction, each week adds a segment (every snapshot has new
  // geometries in every week), and the old segments stay.
  auto afterWeek0 = loadBlob(weeks.blobs_[0]);
  auto afterWeek1 = loadBlob(weeks.blobs_[1]);
  auto afterWeek2 = loadBlob(weeks.blobs_[2]);
  for (const auto& name : geoEntries) {
    EXPECT_EQ(numGeoSegments(*afterWeek0, name), 1u) << name;
    EXPECT_EQ(numGeoSegments(*afterWeek1, name), 2u) << name;
    EXPECT_EQ(numGeoSegments(*afterWeek2, name), 3u) << name;
  }

  // A forced compaction rebuilds each geo index as a single segment, and the
  // blob still answers like a fresh build of the same snapshot.
  auto compacted =
      BlobDiffProducer::step(config, snapshotFile(3), stateDir, true);
  auto afterCompaction = loadBlob(compacted.blob_);
  for (const auto& name : geoEntries) {
    EXPECT_EQ(numGeoSegments(*afterCompaction, name), 1u) << name;
  }
  EXPECT_EQ(applyOrFail(weeks.blobs_[2], compacted.diffFile_), compacted.blob_);
  std::string referenceDir = freshDirectory("_reference");
  absl::Cleanup cleanupReference = [&] { fs::remove_all(referenceDir); };
  auto reference =
      BlobDiffProducer::init(config, snapshotFile(3), referenceDir + "/week3");
  expectSameAnswers(config, compacted.blob_, reference, "compacted week 3");
  std::cout << "Compacted diff: " << compacted.diffFile_.size()
            << " bytes for a blob of " << compacted.blob_.size() << " bytes\n"
            << compacted.statistics_ << std::endl;

  // Afterwards the next step extends the compact indices again.
  auto next = BlobDiffProducer::step(config, snapshotFile(2), stateDir, false);
  auto afterNext = loadBlob(next.blob_);
  for (const auto& name : geoEntries) {
    EXPECT_EQ(numGeoSegments(*afterNext, name), 2u) << name;
  }
  expectSameAnswers(
      config, next.blob_,
      BlobDiffProducer::init(config, snapshotFile(2), referenceDir + "/week2"),
      "week 2 again");
}

// Test that the geo indices are compacted when they exceed one of the two
// thresholds of the config.
TEST(BlobDiffProducer, compactionPolicyOfTheConfigIsApplied) {
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  const std::vector<std::string> geoEntries{"streetGeometries", "districts"};

  // Compaction because of too many segments: after the week 2, the extended
  // indices would have three segments.
  auto config = snapshotConfigWithoutCompaction();
  config.maxGeoSegments_ = 2;
  auto weeks = runWeeks(config, stateDir, 2);
  auto afterWeek1 = loadBlob(weeks.blobs_[1]);
  auto afterWeek2 = loadBlob(weeks.blobs_[2]);
  for (const auto& name : geoEntries) {
    EXPECT_EQ(numGeoSegments(*afterWeek1, name), 2u) << name;
    EXPECT_EQ(numGeoSegments(*afterWeek2, name), 1u) << name;
  }

  // Compaction because of too many dead shapes: week 2 deletes more than 30
  // percent of the shapes that were indexed up to then.
  fs::remove_all(stateDir);
  config = snapshotConfigWithoutCompaction();
  config.maxDeadShapeRatio_ = 0.3;
  weeks = runWeeks(config, stateDir, 2);
  afterWeek2 = loadBlob(weeks.blobs_[2]);
  for (const auto& name : geoEntries) {
    EXPECT_EQ(numGeoSegments(*afterWeek2, name), 1u) << name;
  }
}

// Test the contents of the state directory after `init` and after a step, that
// a failed step leaves it unchanged, and which changes of the config are
// accepted between two weeks.
TEST(BlobDiffProducer, stateDirectoryBookkeeping) {
  auto config = snapshotConfig();
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  auto blob0 = BlobDiffProducer::init(config, snapshotFile(0), stateDir);

  auto readState = [&stateDir] {
    auto stream = ad_utility::makeIfstream(stateDir + "/state.json");
    return nlohmann::json::parse(stream);
  };
  auto state = readState();
  EXPECT_EQ(state.at("week"), 0);
  EXPECT_EQ(state.at("configFingerprint"), config.fingerprint());
  EXPECT_EQ(state.at("blobSizeCompressed"), blob0.size());
  EXPECT_EQ(state.at("turtleSize"), fs::file_size(snapshotFile(0)));
  EXPECT_FALSE(state.at("createdAt").get<std::string>().empty());
  EXPECT_TRUE(fs::exists(stateDir + "/current.blob"));
  EXPECT_EQ(readTextFile(stateDir + "/current.ttl"),
            readTextFile(snapshotFile(0)));
  EXPECT_TRUE(fs::exists(stateDir + "/index/index.meta-data.json"));
  EXPECT_FALSE(fs::exists(stateDir + "/index/index.update-triples"));

  // A second `init` into the non-empty directory is rejected and changes
  // nothing.
  AD_EXPECT_THROW_WITH_MESSAGE(
      BlobDiffProducer::init(config, snapshotFile(1), stateDir),
      HasSubstr("not empty"));
  EXPECT_EQ(readBinaryFile(stateDir + "/current.blob"), blob0);
  EXPECT_EQ(readState(), state);

  // After a step, the week counter is increased, the delta triples are
  // persisted, and the files are rotated.
  auto result = BlobDiffProducer::step(config, snapshotFile(1), stateDir);
  auto state1 = readState();
  EXPECT_EQ(state1.at("week"), 1);
  EXPECT_EQ(state1.at("createdAt"), state.at("createdAt"));
  EXPECT_EQ(state1.at("blobSizeCompressed"), result.blob_.size());
  EXPECT_EQ(state1.at("lastDiffSizeCompressed"), result.diffFile_.size());
  EXPECT_EQ(state1.at("turtleSize"), fs::file_size(snapshotFile(1)));
  EXPECT_TRUE(fs::exists(stateDir + "/index/index.update-triples"));
  EXPECT_FALSE(fs::exists(stateDir + "/index/index.update-triples.backup"));
  EXPECT_EQ(readBinaryFile(stateDir + "/current.blob"), result.blob_);
  EXPECT_EQ(readTextFile(stateDir + "/current.ttl"),
            readTextFile(snapshotFile(1)));

  // A step that fails does not change the state.
  std::string garbage = stateDir + "/garbage.ttl";
  {
    auto stream = ad_utility::makeOfstream(garbage);
    stream << "this is not <valid> turtle";
  }
  auto updatesBefore = readBinaryFile(stateDir + "/index/index.update-triples");
  EXPECT_ANY_THROW(BlobDiffProducer::step(config, garbage, stateDir));
  EXPECT_EQ(readState().at("week"), 1);
  EXPECT_EQ(readBinaryFile(stateDir + "/current.blob"), result.blob_);
  EXPECT_EQ(readBinaryFile(stateDir + "/index/index.update-triples"),
            updatesBefore);
  EXPECT_EQ(readTextFile(stateDir + "/current.ttl"),
            readTextFile(snapshotFile(1)));

  // A step that fails while it rotates the state does not change the state
  // either. The failure is forced by a non-empty directory with the name of
  // the temporary copy of the new Turtle file, which is written after the new
  // blob.
  std::string blocker = stateDir + "/next.ttl";
  fs::create_directory(blocker);
  { ad_utility::makeOfstream(blocker + "/file") << "x"; }
  EXPECT_ANY_THROW(BlobDiffProducer::step(config, snapshotFile(2), stateDir));
  EXPECT_EQ(readState().at("week"), 1);
  EXPECT_EQ(readBinaryFile(stateDir + "/current.blob"), result.blob_);
  EXPECT_EQ(readBinaryFile(stateDir + "/index/index.update-triples"),
            updatesBefore);
  EXPECT_EQ(readTextFile(stateDir + "/current.ttl"),
            readTextFile(snapshotFile(1)));
  EXPECT_FALSE(fs::exists(stateDir + "/next.blob"));
  fs::remove_all(blocker);

  // The state is still usable.
  auto next = BlobDiffProducer::step(config, snapshotFile(2), stateDir);
  EXPECT_EQ(applyOrFail(result.blob_, next.diffFile_), next.blob_);
  EXPECT_EQ(readState().at("week"), 2);

  // A different config is rejected, as is a missing state directory.
  auto otherConfig = snapshotConfig();
  otherConfig.namedQueries_.pop_back();
  AD_EXPECT_THROW_WITH_MESSAGE(
      BlobDiffProducer::step(otherConfig, snapshotFile(3), stateDir),
      HasSubstr("config differs"));
  // The compaction thresholds, the number of threads, the compression levels,
  // and the checksums of the diffs do not matter, and can change between two
  // weeks.
  auto sameConfig = snapshotConfig();
  sameConfig.maxGeoSegments_ = 3;
  sameConfig.numThreads_ = 1;
  sameConfig.diffCompressionLevel_ = 3;
  sameConfig.blobCompressionLevel_ = 5;
  sameConfig.diffChecksumType_ = blobDiff::BlobChecksumType::sha256;
  EXPECT_EQ(sameConfig.fingerprint(), config.fingerprint());
  auto changed = BlobDiffProducer::step(sameConfig, snapshotFile(3), stateDir);
  EXPECT_EQ(applyOrFail(next.blob_, changed.diffFile_, 5), changed.blob_);
  // The new blob is compressed with the level of the config.
  EXPECT_EQ(changed.blob_, NamedCachedQueryBlobManager::compressBlob(
                               decompress(changed.blob_), 5));
  auto description = BlobDiffProducer::inspect(
      changed.blob_, ql::span<const char>{changed.diffFile_});
  EXPECT_THAT(description, HasSubstr("The diff yields this blob."));
  EXPECT_THAT(description, HasSubstr("checksums: sha256"));
  // With checksums, `inspect` also recognizes the base of the diff for sure,
  // and a blob with the same size as the target, but a different content, is
  // recognized as unrelated.
  EXPECT_THAT(BlobDiffProducer::inspect(
                  next.blob_, ql::span<const char>{changed.diffFile_}),
              HasSubstr("The diff applies to this blob."));
  auto tampered = decompress(changed.blob_);
  tampered.back() ^= 1;
  auto tamperedBlob = NamedCachedQueryBlobManager::compressBlob(tampered, 5);
  EXPECT_THAT(BlobDiffProducer::inspect(
                  tamperedBlob, ql::span<const char>{changed.diffFile_}),
              HasSubstr("The diff is unrelated to this blob."));
  AD_EXPECT_THROW_WITH_MESSAGE(
      BlobDiffProducer::step(config, snapshotFile(3), stateDir + "_missing"),
      HasSubstr("Run `init` first"));
}

// Test that `init` accepts an existing state directory if it is empty.
TEST(BlobDiffProducer, initIntoExistingEmptyDirectory) {
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  fs::create_directory(stateDir);
  auto blob =
      BlobDiffProducer::init(snapshotConfig(), snapshotFile(0), stateDir);
  EXPECT_EQ(readBinaryFile(stateDir + "/current.blob"), blob);
}

// Test that a failed first `step` (before which there are no persisted delta
// triples yet) removes the delta triples that it has already persisted, such
// that the state stays consistent with `current.ttl` and `current.blob`.
TEST(BlobDiffProducer, failedFirstStepRemovesItsDeltaTriples) {
  auto config = snapshotConfig();
  std::string stateDir = freshDirectory();
  absl::Cleanup cleanup = [&] { fs::remove_all(stateDir); };
  auto blob0 = BlobDiffProducer::init(config, snapshotFile(0), stateDir);
  std::string updateTriples = stateDir + "/index/index.update-triples";
  ASSERT_FALSE(fs::exists(updateTriples));

  // Force a failure while the state is rotated, that is after the delta
  // triples have been persisted (see the same blocker in
  // `stateDirectoryBookkeeping`).
  std::string blocker = stateDir + "/next.ttl";
  fs::create_directory(blocker);
  { ad_utility::makeOfstream(blocker + "/file") << "x"; }
  EXPECT_ANY_THROW(BlobDiffProducer::step(config, snapshotFile(1), stateDir));
  EXPECT_FALSE(fs::exists(updateTriples));
  EXPECT_EQ(readBinaryFile(stateDir + "/current.blob"), blob0);
  EXPECT_EQ(readTextFile(stateDir + "/current.ttl"),
            readTextFile(snapshotFile(0)));
  auto stream = ad_utility::makeIfstream(stateDir + "/state.json");
  EXPECT_EQ(nlohmann::json::parse(stream).at("week"), 0);

  // After the blocker is removed, the same step succeeds.
  fs::remove_all(blocker);
  auto result = BlobDiffProducer::step(config, snapshotFile(1), stateDir);
  EXPECT_TRUE(fs::exists(updateTriples));
  EXPECT_EQ(applyOrFail(blob0, result.diffFile_), result.blob_);
}

// Test that `init` rejects settings of the index build with which the RDF
// parser of the weekly steps would give other `Id`s than the index build.
TEST(BlobDiffProducer, nonDefaultParserSettingsAreRejected) {
  std::string stateDir = freshDirectory();
  std::string settingsFile = absl::StrCat(gtestCurrentTestName(), ".json");
  absl::Cleanup cleanup = [&] {
    fs::remove_all(stateDir);
    ad_utility::deleteFile(settingsFile);
  };
  auto config = snapshotConfig();
  config.settingsFile_ = settingsFile;
  auto writeSettings = [&settingsFile](std::string_view settings) {
    ad_utility::makeOfstream(settingsFile) << settings;
  };

  // A value that is not the default is rejected before anything is written.
  writeSettings(
      R"({"parser-integer-overflow-behavior": "all-integers-become-doubles"})");
  AD_EXPECT_THROW_WITH_MESSAGE(
      BlobDiffProducer::init(config, snapshotFile(0), stateDir),
      HasSubstr("parser-integer-overflow-behavior"));
  EXPECT_FALSE(fs::exists(stateDir));

  // The default value and other settings are accepted.
  writeSettings(
      R"({"parser-integer-overflow-behavior": "overflowing-integers-throw",
          "num-triples-per-batch": 10000})");
  EXPECT_NO_THROW(BlobDiffProducer::init(config, snapshotFile(0), stateDir));
}
