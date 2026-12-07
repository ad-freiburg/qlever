// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <gmock/gmock.h>
#include <sectioned_zstd/SectionedFrame.h>

#include <array>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "../engine/SpatialJoinCachedIndexTestHelpers.h"
#include "../index/SecondaryVocabularyTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "./QleverTestHelpers.h"
#include "backports/memory_resource.h"
#include "backports/span.h"
#include "index/vocabulary/SecondaryVocabulary.h"
#include "index/vocabulary/VocabularyTypes.h"
#include "libqlever/BlobCompression.h"
#include "libqlever/CanonicalRowOrder.h"
#include "libqlever/NamedCacheSecondaryVocabRewriter.h"
#include "libqlever/NamedCachedQueryBlobManager.h"
#include "libqlever/Qlever.h"
#include "util/Exception.h"
#include "util/File.h"
#include "util/compressionUsingZstd/ZstdWrapper.h"
#include "util/json.h"
#include "util/serializer/ByteBufferSerializer.h"

using namespace qlever;
using namespace testing;
using secondaryVocabTestHelpers::secondaryVocabIs;
using spatialJoinCachedIndexTestHelpers::hasStats;

namespace {
using Manager = NamedCachedQueryBlobManager;
using ErrorType = Manager::BlobErrorType;
using ad_utility::VocabularyType;
using ad_utility::testing::decompressOrFail;

// Build an index via `ad_utility::testing::buildTestIndex` with the
// `InMemoryUncompressed` vocabulary, which the serialization of blobs currently
// requires (see the comment there).
const auto buildTestIndex = [](std::string_view turtleContents) {
  return ad_utility::testing::buildTestIndex(
      turtleContents, VocabularyType::InMemoryUncompressed);
};

// A `ql::pmr::memory_resource` that counts the allocations routed through it,
// used to verify that a caller-provided allocator is actually used for the
// decompressed blob buffer.
class CountingMemoryResource : public ql::pmr::memory_resource {
 public:
  size_t numAllocations_ = 0;
  size_t bytesAllocated_ = 0;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    ++numAllocations_;
    bytesAllocated_ += bytes;
    return ql::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    ql::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
  }
  bool do_is_equal(
      const ql::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }
};

// The serializer that reads a decompressed blob (see
// `Manager::tryToSkipAndVerifyBlobHeader`).
using BlobReader =
    ad_utility::serialization::ByteBufferReadSerializerT<true,
                                                         ql::span<const char>>;

// The magic bytes that `Manager::writeBlobHeader` writes (see
// `blobMagicBytes`).
constexpr std::array<char, 8> correctMagicBytes{'Q', 'L', 'V', 'R',
                                                'B', 'L', 'O', 'B'};

// Return a validly ZSTD-compressed blob whose decompressed contents consist of
// the given magic bytes followed by the given format version, and nothing else.
std::vector<char> compressedBlobWithHeader(std::array<char, 8> magicBytes,
                                           uint16_t formatVersion) {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  writer << magicBytes;
  writer << formatVersion;
  auto data = std::move(writer).data();
  return Manager::compressBlob(ql::span<const char>{data});
}

// Return a validly ZSTD-compressed blob that consists of nothing but a valid
// header, so that reading the index metadata JSON that is expected to follow it
// fails.
std::vector<char> compressedBlobWithOnlyHeader() {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  Manager::writeBlobHeader(writer, Manager::formatVersionWithSecondaryVocab);
  auto data = std::move(writer).data();
  return Manager::compressBlob(ql::span<const char>{data});
}

// Return a matcher for a `Manager::BlobError` of the given `type` whose message
// contains the `messageSubstring`.
auto blobErrorWith(ErrorType type, std::string_view messageSubstring = {}) {
  return AllOf(Field(&Manager::BlobError::type_, type),
               Field(&Manager::BlobError::message_,
                     HasSubstr(std::string{messageSubstring})));
}

// Return a matcher for a `std::optional<Manager::BlobError>` that holds an
// error of the given `type` whose message contains the `messageSubstring`.
auto isBlobError(ErrorType type, std::string_view messageSubstring = {}) {
  return Optional(blobErrorWith(type, messageSubstring));
}

// Return a matcher for the result of `Manager::tryToSkipAndVerifyBlobHeader`
// that holds an error of the given `type` whose message contains
// `messageSubstring`.
auto isHeaderError(ErrorType type, std::string_view messageSubstring = {}) {
  return VariantWith<Manager::BlobError>(blobErrorWith(type, messageSubstring));
}

// Return a matcher for the result of `Manager::tryToSkipAndVerifyBlobHeader`
// that holds the given `formatVersion`.
auto isFormatVersion(uint16_t formatVersion) {
  return VariantWith<uint16_t>(formatVersion);
}

// Return a matcher for the result of `Manager::tryToDecompressBlob` that holds
// an error of type `notDecompressible` with our own message.
auto isNotDecompressible() {
  return VariantWith<Manager::BlobError>(
      blobErrorWith(ErrorType::notDecompressible, "was not written by"));
}

// Return a validly ZSTD-compressed blob with a valid header, followed by an
// index metadata JSON whose index format version is incompatible with the
// current version of QLever, and nothing else.
std::vector<char> compressedBlobWithIncompatibleIndexFormat() {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  Manager::writeBlobHeader(writer, Manager::formatVersionWithSecondaryVocab);
  nlohmann::json metadata;
  metadata["index-format-version"] =
      nlohmann::json{{"date", "1900-01-01"}, {"pull-request-number", 42}};
  writer << metadata.dump();
  auto data = std::move(writer).data();
  return Manager::compressBlob(ql::span<const char>{data});
}

// The turtle data used by the tests for the filtered vocabulary export below:
// one triple whose subject and object survive the filtering, and one whose
// subject and object are excluded from the blob (they contain `dropped`, which
// is what the regexes below match).
constexpr std::string_view filterTestData =
    "<keptSubject> <filterPredicate> \"kept literal\".\n"
    "<droppedSubject> <filterPredicate> \"dropped literal\".";

// The name under which the tests below pin the result of their source query.
constexpr std::string_view filterPinName = "filterPin";

// The query whose result the tests below pin under `filterPinName`.
constexpr std::string_view filterSourceQuery =
    "SELECT ?s ?o WHERE { ?s <filterPredicate> ?o }";

// The query that returns the pinned result (see `filterPinName`) of a blob.
constexpr std::string_view filterPinQuery =
    "SELECT ?s ?o WHERE { SERVICE ql:cached-result-with-name-filterPin {}}";

// The regex with which the tests below exclude the vocabulary entries of
// `filterTestData` that contain `dropped`.
constexpr std::string_view droppedEntriesRegex = ".*dropped.*";

// Return a `BlobSerializationConfig` that excludes all vocabulary entries
// matching one of the given `regexes`. Note that the regexes are matched
// against the complete entry, hence the leading and trailing `.*` of
// `droppedEntriesRegex` above, which thus excludes the IRI `<droppedSubject>`
// as well as the literal `"dropped literal"`.
BlobSerializationConfig excludeConfig(std::vector<std::string> regexes) {
  BlobSerializationConfig config;
  config.excludedEntryRegexes_ = std::move(regexes);
  return config;
}

// Return the vocabulary index of the unique vocabulary entry of `qlever` that
// contains the `substring`.
uint64_t vocabIndexOfEntryContaining(const Qlever& qlever,
                                     std::string_view substring) {
  std::optional<uint64_t> result;
  const auto& vocabulary = qlever.indexAndViewsSnapshot()->index_.getVocab();
  for (const IndexAndWord& entry : vocabulary.scanAll()) {
    if (absl::StrContains(entry.word_, substring)) {
      EXPECT_FALSE(result.has_value()) << entry.word_;
      result = entry.index_;
    }
  }
  EXPECT_TRUE(result.has_value()) << substring;
  return result.value_or(0);
}

// Return a read serializer for the (already decompressed) blob in `data`. Note
// that the serializer only stores a view of the `data`, which therefore has to
// outlive it.
auto makeBlobReader(ql::span<const char> data) {
  return ad_utility::serialization::ByteBufferReadSerializerT<
      true, ql::span<const char>>{data};
}

// Decompress the `compressedBlob`, skip its header, and return the index
// metadata JSON that is stored directly after that header (see
// `NamedCachedQueryBlobManager::serialize`).
nlohmann::json metadataFromBlob(ql::span<const char> compressedBlob) {
  auto uncompressed = decompressOrFail(compressedBlob);
  auto reader = makeBlobReader(uncompressed);
  EXPECT_THAT(Manager::tryToSkipAndVerifyBlobHeader(reader),
              VariantWith<uint16_t>(_));
  std::string metadataJson;
  reader >> metadataJson;
  return nlohmann::json::parse(metadataJson);
}

// Decompress the `compressedBlob` and expect that the format version from its
// header is the `expectedVersion`.
void expectBlobFormatVersion(
    ql::span<const char> compressedBlob, uint16_t expectedVersion,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  auto uncompressed = decompressOrFail(compressedBlob);
  auto reader = makeBlobReader(uncompressed);
  EXPECT_THAT(Manager::tryToSkipAndVerifyBlobHeader(reader),
              VariantWith<uint16_t>(expectedVersion));
}

// Return the secondary vocabulary of the index of `qlever`, or `nullptr` if it
// has none.
const SecondaryVocabulary* secondaryVocabOf(const Qlever& qlever) {
  return qlever.indexAndViewsSnapshot()->index_.getImpl().secondaryVocab();
}

// Return the columns of the result of the named cache entry `name` of
// `qlever`.
std::vector<std::vector<Id>> columnsOfPinnedResult(const Qlever& qlever,
                                                   const std::string& name) {
  auto view = ExplicitIdTableOperation::viewOf(
      qlever.namedResultCache().get(name)->result_);
  return ::ranges::to<std::vector<std::vector<Id>>>(view.getColumns());
}

// Return the result (as TSV) of the query that selects the `variables` (for
// example `"?s ?o"`) from the named cache entry `name` of `qlever`.
std::string queryPinnedResult(const Qlever& qlever, std::string_view variables,
                              std::string_view name) {
  return qlever.query(
      absl::StrCat("SELECT ", variables,
                   " WHERE { SERVICE ql:cached-result-with-name-", name,
                   " {}}"),
      ad_utility::MediaType::tsv);
}

// The data and the update of the tests below for blobs with new words: the
// update inserts the new words `<a>`, `<y>`, and `"new literal"`, which are
// not part of the vocabulary of the index. In the order of the index, `<a>` is
// sorted before `<m>`, but its `Id` in the secondary vocabulary is sorted after
// all `Id`s of the main vocabulary, so the pinned result has to be sorted
// again when it is written to a blob.
constexpr std::string_view newWordsTestData = "<m> <p> \"old literal\" .";
constexpr std::string_view newWordsUpdate =
    "INSERT DATA { <a> <p> \"new literal\" . <m> <p> <y> }";
constexpr std::string_view newWordsPinQuery =
    "SELECT ?s ?o WHERE { ?s <p> ?o }";
constexpr std::string_view newWordsCachedQuery =
    "SELECT ?s ?o WHERE { SERVICE ql:cached-result-with-name-pin {}}";

// The result of `newWordsCachedQuery` on a blob written from the data of
// `newWordsTestData` and `newWordsUpdate`. The rows are sorted by the `Id`s,
// so the rows with the new subject `<a>` come last, and in the rows with
// subject `<m>`, the new word `<y>` comes after `"old literal"`.
constexpr std::string_view newWordsExpectedResult =
    "?s\t?o\n<m>\t\"old literal\"\n<m>\t<y>\n<a>\t\"new literal\"\n";

// Open a `Qlever` instance on the index described by `sourceConfig`, apply
// `newWordsUpdate`, pin the result of `newWordsPinQuery` under the name `pin`,
// and return the blob written from that instance.
std::vector<char> serializeNewWordsTestBlob(
    const IndexBuilderConfig& sourceConfig) {
  Qlever source{EngineConfig{sourceConfig}};
  ad_utility::testing::applyUpdateToEngine(source, std::string{newWordsUpdate});
  source.queryAndPinResultWithName("pin", std::string{newWordsPinQuery});
  auto entry = source.namedResultCache().get("pin");
  EXPECT_TRUE(namedCacheSecondaryVocab::containsLocalVocabIds(*entry));
  EXPECT_FALSE(entry->resultSortedOn_.empty());
  auto columnsBefore = columnsOfPinnedResult(source, "pin");

  auto blob = source.serializeVocabAndNamedCacheToCompressedBlob();

  // Writing the blob does not change the named cache entry of the source.
  EXPECT_EQ(source.namedResultCache().get("pin"), entry);
  EXPECT_EQ(columnsOfPinnedResult(source, "pin"), columnsBefore);
  EXPECT_EQ(secondaryVocabOf(source), nullptr);
  return blob;
}

// Two rail segments `<s1>` and `<s2>` in Freiburg (linestrings), which the
// tests for blobs with a spatial index below use.
constexpr std::string_view freiburgSegmentsS1S2 =
    "<s1> <asWKT> \"LINESTRING(7.8428469 47.9995367,7.8413293 "
    "47.9974942)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"
    "<s2> <asWKT> \"LINESTRING(7.8409068 47.9975041,7.8420114 "
    "47.9989233)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n";

// Return a spatial join whose right side is the cached geometry index with the
// name `geoPin` (from a blob), and whose left side is the single `point`
// (a WKT string) provided inline via `VALUES`, so that no permutations (and
// hence no on-disk index) are needed. The result consists of the subjects of
// all segments within 1 km of the `point`, sorted.
std::string spatialJoinQuery(std::string_view point) {
  return absl::StrCat(
      "PREFIX qlss: <https://qlever.cs.uni-freiburg.de/spatialSearch/> "
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#> "
      "SELECT ?s2 WHERE { "
      "VALUES ?geo1 { \"",
      point,
      "\"^^geo:wktLiteral } "
      "SERVICE qlss: { "
      "_:config qlss:right ?geo2 ; "
      "qlss:left ?geo1 ; "
      "qlss:maxDistance 1000 ; "
      "qlss:algorithm qlss:experimentalPointPolyline ; "
      "qlss:experimentalRightCacheName \"geoPin\" . "
      "} } ORDER BY ?s2");
}

// A point in Freiburg that lies within 1 km of the segments `<s1>` and `<s2>`
// of `freiburgSegmentsS1S2`, which the tests use for `spatialJoinQuery`.
constexpr std::string_view freiburgPoint = "POINT(7.841295 47.997731)";

// Pin the result of the query `SELECT * { ?s2 <asWKT> ?geo2 }` on `qlever`
// under the name `geoPin`, with a cached geometry index on `?geo2` with the
// given `simplificationErrorInMeters`. If a different `geoVariable` is given,
// it is used instead of `?geo2` (also in the query).
void pinGeoResult(
    Qlever& qlever,
    std::optional<double> simplificationErrorInMeters = std::nullopt,
    std::string_view geoVariable = "?geo2") {
  qlever.queryAndPinResultWithName(
      QueryExecutionContext::PinResultWithName{
          "geoPin", Variable{std::string{geoVariable}},
          simplificationErrorInMeters},
      absl::StrCat("SELECT * { ?s2 <asWKT> ", geoVariable, " }"));
}

// Load the `compressedBlob` into a fresh `Qlever` instance that has NO index
// files on disk at all (constructed with `skipLoading`), and return the result
// of running the `query` on that instance in TSV format.
std::string queryBlobInFreshInstance(ql::span<const char> compressedBlob,
                                     std::string_view query) {
  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  EXPECT_NO_THROW(
      target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob));
  return target.query(std::string{query}, ad_utility::MediaType::tsv);
}

// The result of `serializeFilterTestBlob` below.
struct FilterTestBlob {
  std::vector<char> blob_;
  uint64_t droppedSubjectIndex_ = 0;
  uint64_t droppedObjectIndex_ = 0;
  uint64_t keptSubjectIndex_ = 0;
};

// Open a `Qlever` instance on the index described by `sourceConfig`, pin the
// result of `filterSourceQuery` under `filterPinName`, and serialize the
// vocabulary and the named result cache to a blob from which all entries
// matching `droppedEntriesRegex` are excluded. Also return the original
// vocabulary indices of the entries that the tests below inspect.
FilterTestBlob serializeFilterTestBlob(const IndexBuilderConfig& sourceConfig) {
  Qlever source{EngineConfig{sourceConfig}};
  source.queryAndPinResultWithName(std::string{filterPinName},
                                   std::string{filterSourceQuery});
  FilterTestBlob result;
  result.droppedSubjectIndex_ =
      vocabIndexOfEntryContaining(source, "droppedSubject");
  result.droppedObjectIndex_ =
      vocabIndexOfEntryContaining(source, "dropped literal");
  result.keptSubjectIndex_ = vocabIndexOfEntryContaining(source, "keptSubject");
  result.blob_ = source.serializeVocabAndNamedCacheToCompressedBlob(
      excludeConfig({std::string{droppedEntriesRegex}}));
  return result;
}
}  // namespace

// _____________________________________________________________________________
// Test the compression utility and its inverse in isolation, for several
// buffer sizes (including the empty buffer).
TEST(NamedCachedQueryBlobManager, compressAndDecompressBlob) {
  for (const std::string& original :
       {std::string{}, std::string{"x"}, std::string{"a short blob"},
        std::string(100'000, 'q')}) {
    std::vector<char> compressed =
        Manager::compressBlob(ql::span<const char>{original});
    // The size of the uncompressed data is stored in the ZSTD frame header, so
    // the compressed blob is a plain ZSTD frame without any extra bookkeeping.
    EXPECT_EQ(
        ZstdWrapper::getUncompressedSize(compressed.data(), compressed.size()),
        original.size());

    auto roundTripped = decompressOrFail(compressed);
    EXPECT_THAT(roundTripped, ::testing::ElementsAreArray(original));
  }
}

// Test that the compression level is honored by `compressBlob` and by
// `serialize`, and that a blob can be loaded regardless of its level.
TEST(NamedCachedQueryBlobManager, compressionLevel) {
  // Compressible data that is not trivially compressible, so that the levels
  // make a difference.
  std::string original;
  for (size_t i = 0; i < 20'000; ++i) {
    absl::StrAppend(&original, "<entry", i % 1'000, "> \"literal ", i * 7,
                    "\" .\n");
  }

  // Return `original` compressed with the given `level`, and check that it
  // decompresses to `original` again.
  auto compressWithLevel = [&original](int level) {
    auto compressed =
        Manager::compressBlob(ql::span<const char>{original}, level);
    EXPECT_THAT(decompressOrFail(compressed),
                ::testing::ElementsAreArray(original));
    // The blob is exactly the ZSTD frame of the given level.
    EXPECT_EQ(compressed,
              ZstdWrapper::compress(original.data(), original.size(), level));
    return compressed;
  };

  // The level makes a difference, and the level of `compressBlob` defaults to
  // `defaultBlobCompressionLevel`.
  auto fast = compressWithLevel(-50);
  auto defaultLevel = compressWithLevel(defaultBlobCompressionLevel);
  auto strong = compressWithLevel(19);
  EXPECT_EQ(Manager::compressBlob(ql::span<const char>{original}),
            defaultLevel);
  EXPECT_GT(fast.size(), defaultLevel.size());
  // A higher level does not necessarily give a smaller result (e.g. with
  // ZSTD 1.4.8, level 19 is larger than level 1 for this input), so only check
  // that the level makes a difference.
  EXPECT_NE(strong, defaultLevel);

  // An index with one pinned result, and a function that serializes it with
  // the given `level`.
  IndexBuilderConfig config =
      buildTestIndex("<s> <p> \"a literal\" . <s> <p> \"another literal\" .");
  Qlever source{EngineConfig{config}};
  source.queryAndPinResultWithName("pin", "SELECT ?o WHERE { <s> <p> ?o }");
  auto serialize = [&source](int level) {
    BlobSerializationConfig serializationConfig;
    serializationConfig.compressionLevel_ = level;
    return source.serializeVocabAndNamedCacheToCompressedBlob(
        serializationConfig);
  };

  // The level of `serialize` defaults to `defaultBlobCompressionLevel`.
  auto defaultBlob = source.serializeVocabAndNamedCacheToCompressedBlob();
  EXPECT_EQ(serialize(defaultBlobCompressionLevel), defaultBlob);

  // Blobs of all levels have the same decompressed content and can be loaded.
  for (int level : {-50, 1, 19}) {
    auto blob = serialize(level);
    EXPECT_EQ(decompressOrFail(blob), decompressOrFail(defaultBlob));
    Qlever target{EngineConfig{}, /*skipLoading=*/true};
    target.deserializeVocabAndNamedCacheFromCompressedBlob(blob);
    EXPECT_EQ(target.query("SELECT ?o WHERE { SERVICE "
                           "ql:cached-result-with-name-pin {}} ORDER BY ?o",
                           ad_utility::MediaType::tsv),
              "?o\n\"a literal\"\n\"another literal\"\n");
  }
}

// Test that `serialize` writes a sectioned blob if requested: it has the same
// content as an ordinary blob and can be loaded like one, the header and the
// vocabulary are single sections, and the vocabulary is a unit of its own.
TEST(NamedCachedQueryBlobManager, sectionedBlob) {
  std::string turtle;
  for (size_t i = 0; i < 2000; ++i) {
    absl::StrAppend(&turtle, "<s", i, "> <p> \"literal number ", i, "\" .\n");
  }
  IndexBuilderConfig config = buildTestIndex(turtle);
  Qlever source{EngineConfig{config}};
  source.queryAndPinResultWithName("pin", "SELECT ?s ?o WHERE { ?s <p> ?o }");
  auto ordinary = source.serializeVocabAndNamedCacheToCompressedBlob();
  BlobSerializationConfig sectionedConfig;
  sectionedConfig.sectioned_ = blobCompression::SectionedBlobOptions{
      blobCompression::minAverageSectionSize, {}};
  auto sectioned =
      source.serializeVocabAndNamedCacheToCompressedBlob(sectionedConfig);
  EXPECT_FALSE(blobCompression::isSectionedBlob(ordinary));
  ASSERT_TRUE(blobCompression::isSectionedBlob(sectioned));
  auto content = decompressOrFail(sectioned);
  EXPECT_EQ(content, decompressOrFail(ordinary));

  auto frame =
      sectioned_zstd::SectionedFrame::read(
          sectioned_zstd::ConstBytes{sectioned.data(), sectioned.size()})
          .value();
  // The header (magic bytes and format version), then the metadata JSON and
  // the vocabulary, then the (here empty) secondary vocabulary, then the
  // automatic sections of the named results.
  ASSERT_GT(frame.numSections(), 3u);
  EXPECT_EQ(frame.section(0).size_, 10u);
  EXPECT_EQ(frame.section(2).size_, 0u);
  // The vocabulary contains all the literals.
  auto vocabularyBegin = content.begin() + frame.sectionBegin(1);
  std::string vocabulary(vocabularyBegin,
                         vocabularyBegin + frame.section(1).size_);
  EXPECT_THAT(vocabulary, HasSubstr("literal number 1999"));
  auto vocabularyUnit = frame.unitOfSection(1).value();
  EXPECT_EQ(frame.firstSectionOfUnit(vocabularyUnit), 1u);
  EXPECT_EQ(frame.firstSectionOfUnit(vocabularyUnit + 1), 2u);

  // Writing it again with the sectioned blob as the reusable base gives the
  // same blob, and the blob can be loaded.
  sectionedConfig.sectioned_->reusableBase_ = sectioned;
  EXPECT_EQ(source.serializeVocabAndNamedCacheToCompressedBlob(sectionedConfig),
            sectioned);
  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  target.deserializeVocabAndNamedCacheFromCompressedBlob(sectioned);
  EXPECT_THAT(
      target.query("SELECT ?o WHERE { SERVICE "
                   "ql:cached-result-with-name-pin {} FILTER(?s = <s7>)}",
                   ad_utility::MediaType::tsv),
      HasSubstr("literal number 7"));
}

// _____________________________________________________________________________
// Test that `writeBlobHeader` and `tryToSkipAndVerifyBlobHeader` mirror each
// other, and that an invalid header is rejected.
TEST(NamedCachedQueryBlobManager, writeAndVerifyBlobHeader) {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  Manager::writeBlobHeader(writer, Manager::formatVersionWithSecondaryVocab);
  // Append a payload so that we can check the reader is positioned correctly
  // after the header.
  writer << std::string_view{"payload"};
  auto data = std::move(writer).data();

  BlobReader reader{ql::span<const char>{data}};
  EXPECT_THAT(Manager::tryToSkipAndVerifyBlobHeader(reader),
              isFormatVersion(Manager::formatVersionWithSecondaryVocab));
  std::string payload;
  reader >> payload;
  EXPECT_EQ(payload, "payload");

  // A blob of the old format version (without a secondary vocabulary) is
  // accepted as well.
  ad_utility::serialization::AlignedByteBufferWriteSerializer oldWriter;
  Manager::writeBlobHeader(oldWriter,
                           Manager::formatVersionWithoutSecondaryVocab);
  auto oldData = std::move(oldWriter).data();
  BlobReader oldReader{ql::span<const char>{oldData}};
  EXPECT_THAT(Manager::tryToSkipAndVerifyBlobHeader(oldReader),
              isFormatVersion(Manager::formatVersionWithoutSecondaryVocab));

  // Only the known format versions can be written.
  ad_utility::serialization::AlignedByteBufferWriteSerializer unknownWriter;
  EXPECT_ANY_THROW(Manager::writeBlobHeader(unknownWriter, 3));

  // A buffer that does not start with the expected magic header is rejected.
  ad_utility::serialization::AlignedByteBufferWriteSerializer wrongWriter;
  wrongWriter << std::array<char, 8>{'X', 'X', 'X', 'X', 'X', 'X', 'X', 'X'};
  wrongWriter << uint16_t{1};
  auto wrongData = std::move(wrongWriter).data();
  BlobReader wrongReader{ql::span<const char>{wrongData}};
  EXPECT_THAT(
      Manager::tryToSkipAndVerifyBlobHeader(wrongReader),
      isHeaderError(ErrorType::invalidMagicBytes, "was not written by"));
}

// _____________________________________________________________________________
// Test that a blob with the correct magic bytes but an incompatible format
// version is rejected.
TEST(NamedCachedQueryBlobManager, skipAndVerifyBlobHeaderRejectsWrongVersion) {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  // The correct magic bytes (see `blobMagicBytes`), followed by a format
  // version that is definitely not one of the known ones.
  writer << std::array<char, 8>{'Q', 'L', 'V', 'R', 'B', 'L', 'O', 'B'};
  writer << uint16_t{63999};
  auto data = std::move(writer).data();

  BlobReader reader{ql::span<const char>{data}};
  auto error = Manager::tryToSkipAndVerifyBlobHeader(reader);
  EXPECT_THAT(error,
              isHeaderError(ErrorType::invalidVersion, "incompatible version"));
  // The message also names the version that was found.
  EXPECT_THAT(error,
              isHeaderError(ErrorType::invalidVersion, "format version 63999"));
}

// _____________________________________________________________________________
// Test that a blob with the correct magic bytes but a truncated header is
// rejected with our own message, instead of with a cryptic message from the
// serializer.
TEST(NamedCachedQueryBlobManager, skipAndVerifyBlobHeaderRejectsShortInput) {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  writer << std::array<char, 4>{'Q', 'L', 'V', 'R'};
  auto data = std::move(writer).data();

  BlobReader reader{ql::span<const char>{data}};
  EXPECT_THAT(
      Manager::tryToSkipAndVerifyBlobHeader(reader),
      isHeaderError(ErrorType::invalidMagicBytes, "was not written by"));
}

// _____________________________________________________________________________
// Test that a completely empty blob is rejected (and in particular without
// throwing).
TEST(NamedCachedQueryBlobManager, skipAndVerifyBlobHeaderRejectsEmptyInput) {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  auto data = std::move(writer).data();
  ASSERT_TRUE(data.empty());

  BlobReader reader{ql::span<const char>{data}};
  EXPECT_THAT(
      Manager::tryToSkipAndVerifyBlobHeader(reader),
      isHeaderError(ErrorType::invalidMagicBytes, "was not written by"));
}

// _____________________________________________________________________________
// Test that the header is also correctly verified if it is not at the very
// beginning of the buffer, and that the reader is positioned after the header
// if the header is valid.
TEST(NamedCachedQueryBlobManager, verifyBlobHeaderAtNonZeroPosition) {
  ad_utility::serialization::AlignedByteBufferWriteSerializer writer;
  writer << uint64_t{42};
  Manager::writeBlobHeader(writer, Manager::formatVersionWithSecondaryVocab);
  auto data = std::move(writer).data();

  BlobReader reader{ql::span<const char>{data}};
  uint64_t prefix = 0;
  reader >> prefix;
  ASSERT_EQ(prefix, 42u);
  size_t positionBeforeHeader = reader.getCurrentPosition();
  EXPECT_THAT(Manager::tryToSkipAndVerifyBlobHeader(reader),
              isFormatVersion(Manager::formatVersionWithSecondaryVocab));
  // The reader has been advanced past the magic bytes and the version, and the
  // buffer is exhausted.
  EXPECT_EQ(reader.getCurrentPosition() - positionBeforeHeader, 10u);
  EXPECT_EQ(reader.getCurrentPosition(), data.size());
}

// _____________________________________________________________________________
// Test that input which is not a ZSTD frame at all is rejected with our own
// message, rather than with a cryptic ZSTD error, and that in particular no
// attempt is made to allocate a buffer of an arbitrary size read from garbage.
TEST(NamedCachedQueryBlobManager, decompressBlobRejectsNonZstdInput) {
  // Input that is too short to even hold a ZSTD frame header.
  std::vector<char> tooShort(3, 'x');
  EXPECT_THAT(Manager::tryToDecompressBlob(tooShort, {}),
              isNotDecompressible());

  // Longer input that does not start with the ZSTD magic number. Note that
  // interpreting any eight of its bytes as the size of the uncompressed data
  // would yield about 18 exabytes.
  std::vector<char> garbage(1024, '\xFF');
  EXPECT_THAT(Manager::tryToDecompressBlob(garbage, {}), isNotDecompressible());
}

// _____________________________________________________________________________
// Test that a truncated blob (the typical result of an incomplete download) is
// rejected with our own message, rather than with a cryptic ZSTD error. Note
// that the frame header of such a blob is intact, so the size of the
// uncompressed data can be read, and the failure only occurs during the actual
// decompression.
TEST(NamedCachedQueryBlobManager, decompressBlobRejectsTruncatedInput) {
  const std::string original(10'000, 'q');
  std::vector<char> compressed =
      Manager::compressBlob(ql::span<const char>{original});
  ASSERT_GT(compressed.size(), 1u);
  EXPECT_EQ(ZstdWrapper::getUncompressedSize(compressed.data(),
                                             compressed.size() - 1),
            original.size());

  compressed.pop_back();
  // Note that the failure occurs during the decompression itself here, not
  // while reading the frame header.
  EXPECT_THAT(Manager::tryToDecompressBlob(compressed, {}),
              isNotDecompressible());
}

// _____________________________________________________________________________
// Test that a blob (index metadata + vocabulary + named result cache), written
// from one `Qlever` instance, can be loaded into a completely separate instance
// that has NO index files on disk at all (constructed with `skipLoading`), and
// there produce correct query results without loading any permutations.
TEST(NamedCachedQueryBlobManager, combinedBlob) {
  IndexBuilderConfig sourceConfig = buildTestIndex(
      "<combinedBlobSubject> <combinedBlobPredicate> "
      "\"combined blob literal\".");

  const std::vector<char> compressedBlob = [&sourceConfig]() {
    Qlever source{EngineConfig{sourceConfig}};
    source.queryAndPinResultWithName(
        "blobPin", "SELECT ?s ?o WHERE { ?s <combinedBlobPredicate> ?o }");
    auto blob = source.serializeVocabAndNamedCacheToCompressedBlob();
    EXPECT_FALSE(blob.empty());
    return blob;
  }();

  // Without any new words, the blob is written in the old format without a
  // secondary vocabulary.
  expectBlobFormatVersion(compressedBlob,
                          Manager::formatVersionWithoutSecondaryVocab);

  // A completely fresh instance with NO index files on disk (`skipLoading`);
  // everything needed to answer the cached-result query comes from the blob.
  Qlever target{EngineConfig{}, /*skipLoading=*/true};

  // Before loading the blob, the named result cache is empty.
  std::string cachedResultQuery =
      "SELECT ?s ?o WHERE { SERVICE ql:cached-result-with-name-blobPin {}}";
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.query(cachedResultQuery, ad_utility::MediaType::tsv),
      HasSubstr("is not contained in the named result cache"));

  EXPECT_NO_THROW(
      target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob));

  // The named cached result, and the vocabulary needed to correctly export
  // its IDs as strings, now come entirely from the blob.
  auto res = target.query(cachedResultQuery, ad_utility::MediaType::tsv);
  EXPECT_EQ(res, "?s\t?o\n<combinedBlobSubject>\t\"combined blob literal\"\n");

  // Permutations are not part of the blob, so a query that needs them (i.e.
  // any query with actual triples) fails with a readable error.
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.query("SELECT ?s WHERE { ?s <combinedBlobPredicate> ?o }",
                   ad_utility::MediaType::tsv),
      HasSubstr("This query requires the permutation PSO, which was not "
                "loaded"));

  // Loading a second blob on the same instance must throw.
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob),
      HasSubstr("must not be called more than once"));
}

// _____________________________________________________________________________
// Test that the `allocator` passed to
// `deserializeVocabAndNamedCacheFromCompressedBlob` is in fact used to allocate
// the (large) decompressed blob buffer.
TEST(NamedCachedQueryBlobManager, blobUsesProvidedAllocator) {
  IndexBuilderConfig sourceConfig = buildTestIndex(
      "<allocatorBlobSubject> <allocatorBlobPredicate> "
      "\"allocator blob literal\".");

  const std::vector<char> compressedBlob = [&sourceConfig]() {
    Qlever source{EngineConfig{sourceConfig}};
    source.queryAndPinResultWithName(
        "blobPin", "SELECT ?s ?o WHERE { ?s <allocatorBlobPredicate> ?o }");
    return source.serializeVocabAndNamedCacheToCompressedBlob();
  }();

  CountingMemoryResource resource;
  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  EXPECT_NO_THROW(target.deserializeVocabAndNamedCacheFromCompressedBlob(
      compressedBlob, ql::pmr::polymorphic_allocator<char>{&resource}));

  // The decompressed blob buffer must have been allocated via `resource`.
  EXPECT_GT(resource.numAllocations_, 0u);
  EXPECT_GT(resource.bytesAllocated_, 0u);

  // The instance still answers queries correctly from the resource-backed
  // buffer.
  auto res = queryPinnedResult(target, "?s ?o", "blobPin");
  EXPECT_EQ(res,
            "?s\t?o\n<allocatorBlobSubject>\t\"allocator blob literal\"\n");
}

// _____________________________________________________________________________
// Test that loading a blob that does not carry a valid header is rejected.
TEST(NamedCachedQueryBlobManager, deserializeRejectsInvalidBlob) {
  // A validly ZSTD-compressed blob whose decompressed content does not start
  // with the expected magic header.
  std::vector<char> bogus(64, 'X');
  std::vector<char> compressedBlob = Manager::compressBlob(bogus);

  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob),
      HasSubstr("was not written by"));
}

// _____________________________________________________________________________
// Test that a blob with a valid header, but with contents that cannot be read,
// is rejected with our own message, rather than with a cryptic message from
// deep inside the deserialization.
TEST(NamedCachedQueryBlobManager, deserializeRejectsBlobWithInvalidContents) {
  // A blob that consists of nothing but a valid header, so that reading the
  // index metadata JSON that is expected to follow it fails.
  std::vector<char> compressedBlob = compressedBlobWithOnlyHeader();

  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob),
      HasSubstr("Error while reading the contents of a blob"));
}

// _____________________________________________________________________________
// Test that `tryToDeserializeVocabAndNamedCacheFromCompressedBlob` reports the
// details of a failure in the message of the returned error, and also writes
// that message to the error log, and that
// `deserializeVocabAndNamedCacheFromCompressedBlob` throws with the same
// message.
TEST(NamedCachedQueryBlobManager, tryToDeserializeReportsFailureDetails) {
  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  // Load the `compressedBlob`, expect an error of the `expectedType`, and
  // return its message. Also check that the message was written to the log,
  // and that the throwing version throws with the same message.
  auto loadAndGetMessage = [&target](ql::span<const char> compressedBlob,
                                     ErrorType expectedType) {
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    auto error = target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
        compressedBlob);
    EXPECT_THAT(error, isBlobError(expectedType));
    std::string message = error.has_value() ? error.value().message_ : "";
    EXPECT_THAT(logStream.str(), ifLogLevelIsCompiledIn<LogLevel::Enum::ERROR>(
                                     HasSubstr(message)));
    AD_EXPECT_THROW_WITH_MESSAGE(
        target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob),
        HasSubstr(message));
    return message;
  };

  // The underlying ZSTD error, both for input that does not start with the
  // ZSTD magic number, and for a validly compressed but truncated blob.
  std::vector<char> garbage(1024, '\xFF');
  EXPECT_THAT(loadAndGetMessage(garbage, ErrorType::notDecompressible),
              AllOf(HasSubstr("was not written by"),
                    HasSubstr("does not start with a valid ZSTD frame")));
  std::vector<char> truncated = Manager::compressBlob(garbage);
  truncated.pop_back();
  EXPECT_THAT(loadAndGetMessage(truncated, ErrorType::notDecompressible),
              HasSubstr("was not written by"));

  // The invalid magic bytes.
  std::vector<char> bogus(64, 'X');
  EXPECT_THAT(loadAndGetMessage(Manager::compressBlob(bogus),
                                ErrorType::invalidMagicBytes),
              HasSubstr("was not written by"));

  // The blob format version that was found.
  EXPECT_THAT(
      loadAndGetMessage(compressedBlobWithHeader(correctMagicBytes, 63999),
                        ErrorType::invalidVersion),
      AllOf(HasSubstr("incompatible version"),
            HasSubstr("format version 63999")));

  // The details of the incompatible index format.
  EXPECT_THAT(loadAndGetMessage(compressedBlobWithIncompatibleIndexFormat(),
                                ErrorType::incompatibleIndexFormat),
              AllOf(HasSubstr("incompatible index format"),
                    HasSubstr("The index is too old for this version of "
                              "QLever"),
                    HasSubstr("PR = 42")));
}

// _____________________________________________________________________________
// Test that a blob whose header is rejected by
// `tryToDeserializeVocabAndNamedCacheFromCompressedBlob` leaves the instance
// completely unchanged, so that a valid blob can still be loaded afterwards,
// and that a second valid blob is then rejected.
TEST(NamedCachedQueryBlobManager, tryToDeserializeLeavesInstanceUsable) {
  IndexBuilderConfig sourceConfig =
      buildTestIndex("<retrySubject> <retryPredicate> \"retry literal\".");

  const std::vector<char> compressedBlob = [&sourceConfig]() {
    Qlever source{EngineConfig{sourceConfig}};
    source.queryAndPinResultWithName(
        "blobPin", "SELECT ?s ?o WHERE { ?s <retryPredicate> ?o }");
    return source.serializeVocabAndNamedCacheToCompressedBlob();
  }();

  Qlever target{EngineConfig{}, /*skipLoading=*/true};

  // None of an undecompressible, an unrecognized, an incompatible blob, or a
  // blob with an incompatible index format throws, and none of them counts as
  // the one allowed load.
  std::vector<char> garbage(1024, '\xFF');
  EXPECT_THAT(
      target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(garbage),
      isBlobError(ErrorType::notDecompressible));
  std::vector<char> bogus(64, 'X');
  EXPECT_THAT(target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
                  Manager::compressBlob(bogus)),
              isBlobError(ErrorType::invalidMagicBytes));
  EXPECT_THAT(target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
                  compressedBlobWithHeader(correctMagicBytes, uint16_t{63999})),
              isBlobError(ErrorType::invalidVersion));
  EXPECT_THAT(target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
                  compressedBlobWithIncompatibleIndexFormat()),
              isBlobError(ErrorType::incompatibleIndexFormat));

  // A blob whose metadata JSON cannot be read throws, but it does not count as
  // the one allowed load either, because nothing of the instance has been
  // modified yet.
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
          compressedBlobWithOnlyHeader()),
      HasSubstr("Error while reading the contents of a blob"));

  // The valid blob can still be loaded, and the instance then answers the query
  // from the named result cache and the vocabulary in the blob.
  EXPECT_EQ(target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
                compressedBlob),
            std::nullopt);
  EXPECT_EQ(queryPinnedResult(target, "?s ?o", "blobPin"),
            "?s\t?o\n<retrySubject>\t\"retry literal\"\n");

  // After a successful load, a second blob is rejected, also by the
  // non-throwing version (a violated precondition is not a blob error).
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.tryToDeserializeVocabAndNamedCacheFromCompressedBlob(
          compressedBlob),
      HasSubstr("must not be called more than once"));
}

// _____________________________________________________________________________
// End-to-end test for a blob that carries a spatial (s2) index in its named
// result cache: build an index (with in-memory vocabulary), pin a query result
// together with a cached geometry index, serialize everything to a blob, load
// it into a fresh instance that has NO index files on disk, and run a spatial
// join that uses the cached geometry index from the blob.
TEST(NamedCachedQueryBlobManager, blobWithSpatialIndex) {
  // Four rail segments (linestrings) that are pinned as a cached s2 geometry
  // index. The query point used below lies within 1 km of all four segments
  // (see `SpatialJoinCachedIndexTest`).
  IndexBuilderConfig sourceConfig = buildTestIndex(absl::StrCat(
      freiburgSegmentsS1S2,
      "<s3> <asWKT> \"LINESTRING(7.8427369 47.9995806,7.8411672 "
      "47.9975175)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"
      "<s4> <asWKT> \"LINESTRING(7.8422376 47.9990144,7.8411016 "
      "47.9975307)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"));

  const std::vector<char> compressedBlob = [&sourceConfig]() {
    Qlever source{EngineConfig{sourceConfig}};
    // Pin the linestrings together with a cached s2 geometry index on `?geo2`.
    pinGeoResult(source);
    auto blob = source.serializeVocabAndNamedCacheToCompressedBlob();
    EXPECT_FALSE(blob.empty());
    return blob;
  }();
  // A geo index with a single segment and no new words can be written in the
  // old blob format.
  expectBlobFormatVersion(compressedBlob,
                          Manager::formatVersionWithoutSecondaryVocab);

  // A spatial join with the cached geometry index (from the blob).
  std::string spatialQuery = spatialJoinQuery(freiburgPoint);

  // A fresh instance with no index files on disk. Before loading the blob the
  // cached geometry index does not exist, so the spatial query fails.
  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  AD_EXPECT_THROW_WITH_MESSAGE(
      target.query(spatialQuery, ad_utility::MediaType::tsv),
      HasSubstr("is not contained in the named result cache"));

  // After loading the blob, the cached geometry index comes from the blob and
  // the spatial join succeeds, relating the query point to all four segments.
  EXPECT_NO_THROW(
      target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob));
  auto res = target.query(spatialQuery, ad_utility::MediaType::tsv);
  EXPECT_THAT(res, HasSubstr("<s1>"));
  EXPECT_THAT(res, HasSubstr("<s2>"));
  EXPECT_THAT(res, HasSubstr("<s3>"));
  EXPECT_THAT(res, HasSubstr("<s4>"));

  // The pinned result itself is also queryable directly from the blob.
  auto cachedRes = queryPinnedResult(target, "?s2 ?geo2", "geoPin");
  EXPECT_THAT(cachedRes, HasSubstr("<s1>"));
}

// A test suite for the round trip of a blob from which some of the vocabulary
// entries were excluded, parameterized by the vocabulary type of the source
// index and the vocabulary type that the resulting blob is expected to have.
class BlobFilterTest
    : public testing::TestWithParam<std::pair<VocabularyType, VocabularyType>> {
};

// _____________________________________________________________________________
// Test a round trip of a blob from which some of the vocabulary entries were
// excluded, for each of the source vocabulary types that supports the
// filtering. The pinned query result references both a kept and an excluded
// entry, so that the preservation of the original vocabulary indices is
// actually exercised: the kept entries have to resolve to their original
// strings, the excluded ones to `placeholderForMissingVocabIndex`.
TEST_P(BlobFilterTest, blobWithExcludedVocabularyEntries) {
  const auto& [sourceType, expectedBlobType] = GetParam();
  auto sourceConfig =
      ad_utility::testing::buildTestIndex(filterTestData, sourceType);
  auto [compressedBlob, droppedSubjectIndex, droppedObjectIndex,
        keptSubjectIndex] = serializeFilterTestBlob(sourceConfig);

  // The type of the vocabulary in the blob is recorded in its metadata JSON,
  // so that the reading side does not need to know about the filtering.
  EXPECT_EQ(metadataFromBlob(compressedBlob)["vocabulary-type"],
            expectedBlobType.toString());

  auto result = queryBlobInFreshInstance(compressedBlob, filterPinQuery);
  // The kept entries resolve to their original strings, and in particular the
  // kept subject kept its original vocabulary index (which is larger than the
  // index of the dropped subject, so the surviving vocabulary has a hole).
  EXPECT_GT(keptSubjectIndex, droppedSubjectIndex);
  EXPECT_THAT(result, HasSubstr("<keptSubject>\t\"kept literal\""));
  // The excluded entries resolve to the placeholder for their original index.
  EXPECT_THAT(result,
              HasSubstr(ad_utility::vocabulary::placeholderForMissingVocabIndex(
                  droppedSubjectIndex)));
  EXPECT_THAT(result,
              HasSubstr(ad_utility::vocabulary::placeholderForMissingVocabIndex(
                  droppedObjectIndex)));
}

INSTANTIATE_TEST_SUITE_P(
    VocabularyTypes, BlobFilterTest,
    testing::ValuesIn(std::vector<std::pair<VocabularyType, VocabularyType>>{
        {VocabularyType::InMemoryUncompressed,
         VocabularyType::InMemoryUncompressedWithHoles},
        {VocabularyType::OnDiskUncompressed,
         VocabularyType::InMemoryUncompressedWithHoles},
        {VocabularyType::InMemoryCompressed,
         VocabularyType::InMemoryCompressedWithHoles},
        {VocabularyType::OnDiskCompressed,
         VocabularyType::InMemoryCompressedWithHoles}}),
    [](const testing::TestParamInfo<BlobFilterTest::ParamType>& info) {
      // A gtest test name may only consist of alphanumeric characters and
      // underscores, so the `-` of the string representation of the vocabulary
      // type has to be replaced.
      return absl::StrReplaceAll(info.param.first.toString(), {{"-", "_"}});
    });

// _____________________________________________________________________________
// Test that a blob written with a list of regexes that matches no vocabulary
// entry at all is functionally equivalent to (though not byte-identical with)
// the unfiltered blob, and that an empty list of regexes produces a blob in the
// original format (i.e. with the original vocabulary type).
TEST(NamedCachedQueryBlobManager, blobWithRegexesThatMatchNothing) {
  auto sourceConfig = buildTestIndex(filterTestData);

  std::vector<char> unfilteredBlob;
  std::vector<char> filteredBlob;
  {
    Qlever source{EngineConfig{sourceConfig}};
    source.queryAndPinResultWithName(std::string{filterPinName},
                                     std::string{filterSourceQuery});
    unfilteredBlob = source.serializeVocabAndNamedCacheToCompressedBlob();
    filteredBlob = source.serializeVocabAndNamedCacheToCompressedBlob(
        excludeConfig({"thisMatchesNoVocabularyEntry"}));
  }

  // An empty list of regexes leaves the format (and hence the vocabulary type
  // in the metadata JSON) untouched, a non-empty list switches to a vocabulary
  // with holes, so the two blobs are not byte-identical.
  EXPECT_EQ(metadataFromBlob(unfilteredBlob)["vocabulary-type"],
            ad_utility::VocabularyType::InMemoryUncompressed.toString());
  EXPECT_EQ(
      metadataFromBlob(filteredBlob)["vocabulary-type"],
      ad_utility::VocabularyType::InMemoryUncompressedWithHoles.toString());
  EXPECT_NE(unfilteredBlob, filteredBlob);

  // Both blobs are functionally equivalent: no entry was excluded, so all
  // strings resolve to their original values.
  std::string expected =
      "?s\t?o\n<droppedSubject>\t\"dropped literal\"\n<keptSubject>\t\"kept "
      "literal\"\n";
  for (const std::vector<char>& blob : {unfilteredBlob, filteredBlob}) {
    EXPECT_EQ(queryBlobInFreshInstance(blob, filterPinQuery), expected);
  }
}

// _____________________________________________________________________________
// Test that excluding vocabulary entries from a blob is rejected with a
// descriptive message if the source vocabulary is a geo-split vocabulary (whose
// marker-encoded indices cannot be represented by a vocabulary with holes).
TEST(NamedCachedQueryBlobManager, blobWithExcludedEntriesRejectsGeoSplitVocab) {
  auto sourceConfig = ad_utility::testing::buildTestIndex(
      filterTestData, VocabularyType::OnDiskCompressedGeoSplit);

  Qlever source{EngineConfig{sourceConfig}};
  source.queryAndPinResultWithName(std::string{filterPinName},
                                   std::string{filterSourceQuery});
  AD_EXPECT_THROW_WITH_MESSAGE(
      source.serializeVocabAndNamedCacheToCompressedBlob(
          excludeConfig({std::string{droppedEntriesRegex}})),
      HasSubstr("on-disk-compressed-geo-split"));
}

// _____________________________________________________________________________
// Test a round trip of a blob whose named cache entry contains new words
// (inserted by a SPARQL UPDATE), which are written to the secondary vocabulary
// of the blob.
TEST(NamedCachedQueryBlobManager, blobWithNewWords) {
  auto sourceConfig = buildTestIndex(newWordsTestData);
  auto compressedBlob = serializeNewWordsTestBlob(sourceConfig);
  expectBlobFormatVersion(compressedBlob,
                          Manager::formatVersionWithSecondaryVocab);

  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob);

  // The new words form a single sorted segment of the secondary vocabulary.
  EXPECT_THAT(secondaryVocabOf(target),
              Pointee(secondaryVocabIs(1, {"\"new literal\"", "<a>", "<y>"})));

  // The pinned result refers to the words of the secondary vocabulary, and is
  // still sorted in the order of its `Id`s.
  auto entry = target.namedResultCache().get("pin");
  EXPECT_FALSE(namedCacheSecondaryVocab::containsLocalVocabIds(*entry));
  EXPECT_EQ(target.query(std::string{newWordsCachedQuery},
                         ad_utility::MediaType::tsv),
            newWordsExpectedResult);

  // A join with the pinned result relies on it being sorted. NOTE: `ORDER BY`
  // puts IRIs before literals.
  auto joinResult = target.query(
      "SELECT ?s ?o ?x WHERE { SERVICE ql:cached-result-with-name-pin {} "
      "VALUES (?s ?x) { (<a> 1) (<m> 2) } } ORDER BY ?x ?o",
      ad_utility::MediaType::tsv);
  EXPECT_EQ(joinResult,
            "?s\t?o\t?x\n<a>\t\"new literal\"\t1\n<m>\t<y>\t2\n<m>\t\"old "
            "literal\"\t2\n");
}

// _____________________________________________________________________________
// Test that a blob can be written from an instance that was itself loaded from
// a blob with a secondary vocabulary: the words of that secondary vocabulary
// keep their `Id`s, and the new words form one additional segment.
TEST(NamedCachedQueryBlobManager, blobWithPreexistingSecondaryVocab) {
  auto sourceConfig = buildTestIndex(newWordsTestData);
  auto firstBlob = serializeNewWordsTestBlob(sourceConfig);

  Qlever intermediate{EngineConfig{}, /*skipLoading=*/true};
  intermediate.deserializeVocabAndNamedCacheFromCompressedBlob(firstBlob);
  // Pin another result with a word of the main vocabulary (`<m>`), a word of
  // the secondary vocabulary (`<a>`), and a new word (`<z>`).
  intermediate.queryAndPinResultWithName(
      "second", "SELECT ?s WHERE { VALUES ?s { <z> <a> <m> } }");
  auto secondBlob = intermediate.serializeVocabAndNamedCacheToCompressedBlob();
  expectBlobFormatVersion(secondBlob, Manager::formatVersionWithSecondaryVocab);

  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  target.deserializeVocabAndNamedCacheFromCompressedBlob(secondBlob);
  EXPECT_THAT(
      secondaryVocabOf(target),
      Pointee(secondaryVocabIs(2, {"\"new literal\"", "<a>", "<y>", "<z>"})));

  // The entry from the first blob is carried over unchanged.
  EXPECT_EQ(columnsOfPinnedResult(target, "pin"),
            columnsOfPinnedResult(intermediate, "pin"));
  EXPECT_EQ(target.query(std::string{newWordsCachedQuery},
                         ad_utility::MediaType::tsv),
            newWordsExpectedResult);
  EXPECT_EQ(queryPinnedResult(target, "?s", "second"),
            // The result is in canonical order (see `CanonicalRowOrder.h`).
            "?s\n<m>\n<a>\n<z>\n");
}

// _____________________________________________________________________________
// Test a round trip of a blob whose named cache entry has a geo index and
// contains a new word that is sorted before all other rows, so that the rows
// and hence the rows of the geo index are permuted when the entry is written.
TEST(NamedCachedQueryBlobManager, blobWithNewWordsAndSpatialIndex) {
  // Two rail segments in Freiburg, and a new one in Berlin (inserted below),
  // whose subject `<a>` sorts before `<s1>` and `<s2>`.
  IndexBuilderConfig sourceConfig = buildTestIndex(freiburgSegmentsS1S2);

  const std::vector<char> compressedBlob = [&sourceConfig]() {
    Qlever source{EngineConfig{sourceConfig}};
    ad_utility::testing::applyUpdateToEngine(
        source,
        "INSERT DATA { <a> <asWKT> \"LINESTRING(13.4363731 52.5100129,"
        "13.4350587 52.5105704)\"^^"
        "<http://www.opengis.net/ont/geosparql#wktLiteral> }");
    pinGeoResult(source);
    return source.serializeVocabAndNamedCacheToCompressedBlob();
  }();
  expectBlobFormatVersion(compressedBlob,
                          Manager::formatVersionWithSecondaryVocab);

  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  target.deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob);
  // If the rows of the geo index were not permuted together with the rows of
  // the result, then the segment in Berlin would be reported as `<s1>`.
  EXPECT_EQ(target.query(spatialJoinQuery("POINT(13.4357 52.5103)"),
                         ad_utility::MediaType::tsv),
            "?s2\n<a>\n");
  EXPECT_EQ(
      target.query(spatialJoinQuery(freiburgPoint), ad_utility::MediaType::tsv),
      "?s2\n<s1>\n<s2>\n");
}

namespace {
// Helpers for the tests of incremental blobs below, which simulate a producer
// of a sequence of blobs: one `Qlever` instance (the "source") receives two
// updates, after each of which it pins the same named results again, and each
// blob is written with the previous blob (loaded into another `Qlever`
// instance) as its base.

constexpr std::string_view wktSuffix =
    "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";

// The data of the index of the source: two rail segments in Freiburg, and
// triples that are not touched by the updates.
std::string incrementalTestData() {
  return absl::StrCat(freiburgSegmentsS1S2,
                      "<m> <p> \"old literal\" .\n<m> <q> <fixed> .\n");
}

// The first and the second update. The first update adds the new words `<a>`,
// `"new literal"` and a linestring in Berlin (which is a new word as well). The
// second update deletes the segment `<s1>`, adds a linestring in Hamburg, and
// the new words `<b>`, `<y>`, and `"another"`, where the latter is sorted
// before the new words of the first update in the secondary vocabulary.
std::string firstUpdate() {
  return absl::StrCat(
      "INSERT DATA { <a> <p> \"new literal\" . <a> <asWKT> "
      "\"LINESTRING(13.4363731 52.5100129,13.4350587 52.5105704)\"",
      wktSuffix, " }");
}
std::string secondUpdateDelete() {
  return absl::StrCat(
      "DELETE DATA { <s1> <asWKT> \"LINESTRING(7.8428469 47.9995367,7.8413293 "
      "47.9974942)\"",
      wktSuffix, " }");
}
std::string secondUpdateInsert() {
  return absl::StrCat(
      "INSERT DATA { <b> <asWKT> \"LINESTRING(9.9 53.5,9.91 53.51)\"",
      wktSuffix, " . <b> <p> \"another\" . <m> <p> <y> }");
}

// Create the `Qlever` source instance for the incremental tests. The updates
// are not persisted, so that the instance can be created repeatedly from the
// same index.
std::unique_ptr<Qlever> makeIncrementalSource(
    const IndexBuilderConfig& config) {
  EngineConfig engineConfig{config};
  engineConfig.persistUpdates_ = false;
  return std::make_unique<Qlever>(engineConfig);
}

// The options for the entry "geoPin" of the incremental tests (see
// `pinGeoResult`).
struct GeoPinOptions {
  std::optional<double> simplificationErrorInMeters_ = std::nullopt;
  std::string variable_ = "?geo2";
};

// Drop and recompute the named results of the incremental tests: one with a geo
// index (with the `geoPinOptions`, see `pinGeoResult`), one with new words, one
// that is unaffected by the updates, and one that is neither sorted nor
// affected by the updates.
void pinIncrementalResults(Qlever& source,
                           const GeoPinOptions& geoPinOptions = {}) {
  source.clearNamedResultCache();
  source.clearQueryResultCache();
  pinGeoResult(source, geoPinOptions.simplificationErrorInMeters_,
               geoPinOptions.variable_);
  source.queryAndPinResultWithName(
      "plain", "SELECT ?s ?o WHERE { ?s <p> ?o } ORDER BY DESC(?o)");
  source.queryAndPinResultWithName("stable",
                                   "SELECT ?s ?p WHERE { ?s ?p <fixed> }");
  source.queryAndPinResultWithName(
      "ints",
      "SELECT ?x ?y { VALUES (?x ?y) { (3 1) (1 2) (2 0) (1 1) (1 2) } }");
}

// The names of the entries that `pinIncrementalResults` pins.
const std::vector<std::string> pinnedEntryNames{"geoPin", "plain", "stable",
                                                "ints"};

// Load the `compressedBlob` into a fresh `Qlever` instance without index.
std::unique_ptr<Qlever> loadBlob(ql::span<const char> compressedBlob) {
  auto result = std::make_unique<Qlever>(EngineConfig{}, /*skipLoading=*/true);
  EXPECT_NO_THROW(
      result->deserializeVocabAndNamedCacheFromCompressedBlob(compressedBlob));
  return result;
}

// Write a blob from the `source` with the `config`, and load it into a fresh
// `Qlever` instance without index (see `loadBlob`).
std::unique_ptr<Qlever> roundTrip(const Qlever& source,
                                  const BlobSerializationConfig& config = {}) {
  return loadBlob(source.serializeVocabAndNamedCacheToCompressedBlob(config));
}

// Return the config for writing an incremental blob with the given `base`.
BlobSerializationConfig incrementalConfig(const Qlever& base,
                                          size_t maxGeoSegments = 8,
                                          double maxDeadShapeRatio = 0.3) {
  BlobSerializationConfig config;
  config.incremental_ = BlobSerializationConfig::IncrementalBase{
      &base, maxGeoSegments, maxDeadShapeRatio};
  return config;
}

// Return the decompressed `compressedBlob` as a string.
std::string decompressedBytes(ql::span<const char> compressedBlob) {
  auto bytes = decompressOrFail(compressedBlob);
  return std::string{bytes.data(), bytes.size()};
}

// The result of the cached entry `name` in TSV format, sorted by `columns`.
std::string sortedPinnedResult(Qlever& qlever, std::string_view name,
                               std::string_view columns) {
  return qlever.query(absl::StrCat("SELECT ", columns,
                                   " WHERE { SERVICE "
                                   "ql:cached-result-with-name-",
                                   name, " {}} ORDER BY ", columns),
                      ad_utility::MediaType::tsv);
}

// The geo index of the entry "geoPin" of `qlever`.
const SpatialJoinCachedIndex& geoIndexOf(const Qlever& qlever) {
  auto entry = qlever.namedResultCache().get("geoPin");
  AD_CORRECTNESS_CHECK(entry != nullptr && entry->cachedGeoIndex_.has_value());
  // The `Value` is kept alive by the cache.
  return entry->cachedGeoIndex_.value();
}

// Return a matcher for a `SpatialJoinCachedIndex` with the given
// `simplificationErrorInMeters`.
auto hasSimplification(std::optional<double> simplificationErrorInMeters) {
  return AD_PROPERTY(SpatialJoinCachedIndex, simplificationErrorInMeters,
                     Eq(simplificationErrorInMeters));
}

// Store a copy of the named cache `entry` under the `name` in the named result
// cache of `qlever`, after `modify` has been applied to the copy.
template <typename Modify>
void storeModifiedCopy(Qlever& qlever, const std::string& name,
                       const NamedResultCache::Value& entry,
                       const Modify& modify) {
  NamedResultCache::Value copy{entry.result_,         entry.varToColMap_,
                               entry.resultSortedOn_, entry.localVocab_.clone(),
                               entry.cacheKey_,       entry.cachedGeoIndex_};
  modify(copy);
  qlever.namedResultCache().store(name, std::move(copy));
}

// Store a copy of the named cache `entry` under the `name` in the named result
// cache of `qlever`, in which the geo index is replaced by the `geoIndex`, and
// the table by the `table` (if given).
void storeWithGeoIndex(Qlever& qlever, const std::string& name,
                       const NamedResultCache::Value& entry,
                       std::optional<SpatialJoinCachedIndex> geoIndex,
                       std::optional<ExplicitIdTableOperation::IdTableOrView>
                           table = std::nullopt) {
  storeModifiedCopy(qlever, name, entry, [&](NamedResultCache::Value& copy) {
    copy.cachedGeoIndex_ = std::move(geoIndex);
    if (table.has_value()) {
      copy.result_ = std::move(table).value();
    }
  });
}

// Write a blob from the `source` with the `config`, and expect that it is
// written with the `formatVersion`. Then load it into a fresh instance and
// expect that the geo index of its entry "geoPin" matches the
// `geoIndexMatcher`, and that the spatial join around the `freiburgPoint`
// returns the `expectedSpatialResult`. Return the loaded instance.
std::unique_ptr<Qlever> expectGeoBlobRoundTrip(
    const Qlever& source, const BlobSerializationConfig& config,
    uint16_t formatVersion,
    const Matcher<const SpatialJoinCachedIndex&>& geoIndexMatcher,
    std::string_view expectedSpatialResult,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  auto blob = source.serializeVocabAndNamedCacheToCompressedBlob(config);
  expectBlobFormatVersion(blob, formatVersion);
  auto loaded = loadBlob(blob);
  EXPECT_THAT(geoIndexOf(*loaded), geoIndexMatcher);
  EXPECT_EQ(loaded->query(spatialJoinQuery(freiburgPoint),
                          ad_utility::MediaType::tsv),
            expectedSpatialResult);
  return loaded;
}

// Expect that both `Qlever`s answer all queries of the incremental tests
// equally. The answers are compared as (sorted) TSV strings, because the two
// instances are different and in general assign different `Id`s to the same
// words, so there is no easier way to compare them.
void expectSameAnswers(
    Qlever& a, Qlever& b,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  for (std::string_view point :
       {"POINT(13.4357 52.5103)", "POINT(7.841295 47.997731)",
        "POINT(9.905 53.505)"}) {
    EXPECT_EQ(a.query(spatialJoinQuery(point), ad_utility::MediaType::tsv),
              b.query(spatialJoinQuery(point), ad_utility::MediaType::tsv))
        << point;
  }
  EXPECT_EQ(sortedPinnedResult(a, "plain", "?s ?o"),
            sortedPinnedResult(b, "plain", "?s ?o"));
  EXPECT_EQ(sortedPinnedResult(a, "stable", "?s ?p"),
            sortedPinnedResult(b, "stable", "?s ?p"));
  EXPECT_EQ(sortedPinnedResult(a, "ints", "?x ?y"),
            sortedPinnedResult(b, "ints", "?x ?y"));
}

// Expect that the table of each entry of `qlever` is in canonical order.
void expectAllEntriesCanonical(
    const Qlever& qlever,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  for (const auto& name : pinnedEntryNames) {
    auto entry = qlever.namedResultCache().get(name);
    ASSERT_NE(entry, nullptr) << name;
    EXPECT_TRUE(canonicalRowOrder::isInCanonicalOrder(
        ExplicitIdTableOperation::viewOf(entry->result_),
        entry->resultSortedOn_))
        << name;
  }
}

// The state of the incremental tests after the first update: the `source_`
// (with the first update applied and the named results pinned), the blob
// `baseBlob_` written from it, and the `base_` into which that blob was loaded.
struct AfterFirstUpdate {
  std::unique_ptr<Qlever> source_;
  std::vector<char> baseBlob_;
  std::unique_ptr<Qlever> base_;
};

// Build the index of the incremental tests and return the state after the
// first update, where the entry "geoPin" is pinned with the `geoPinOptions`.
AfterFirstUpdate setUpAfterFirstUpdate(
    const GeoPinOptions& geoPinOptions = {}) {
  auto source = makeIncrementalSource(buildTestIndex(incrementalTestData()));
  ad_utility::testing::applyUpdateToEngine(*source, firstUpdate());
  pinIncrementalResults(*source, geoPinOptions);
  auto baseBlob = source->serializeVocabAndNamedCacheToCompressedBlob();
  auto base = loadBlob(baseBlob);
  return {std::move(source), std::move(baseBlob), std::move(base)};
}

// Apply the second update to the `source`, and pin the named results of the
// incremental tests again.
void applySecondUpdate(Qlever& source) {
  ad_utility::testing::applyUpdateToEngine(source, secondUpdateDelete());
  ad_utility::testing::applyUpdateToEngine(source, secondUpdateInsert());
  pinIncrementalResults(source);
}
}  // namespace

// _____________________________________________________________________________
// Test that an incremental blob of an unchanged state is byte-identical to its
// base. This also shows that the encoding of the segments of a geo index is
// stable under a decode-encode round trip.
TEST(NamedCachedQueryBlobManager, incrementalBlobWithoutChangesIsIdentical) {
  auto [source, baseBlob, base] = setUpAfterFirstUpdate();
  expectAllEntriesCanonical(*base);

  // The base has to be a blob with a secondary vocabulary and a geo index.
  expectBlobFormatVersion(baseBlob, Manager::formatVersionWithSecondaryVocab);
  EXPECT_THAT(geoIndexOf(*base), hasStats(1, 3, 3, 3));

  auto sameBlob = source->serializeVocabAndNamedCacheToCompressedBlob(
      incrementalConfig(*base));
  EXPECT_EQ(decompressedBytes(sameBlob), decompressedBytes(baseBlob));

  // The same holds for a blob that is written from the loaded base itself and
  // that therefore starts from the segments as they were read from the blob.
  auto sameBlob2 = base->serializeVocabAndNamedCacheToCompressedBlob();
  EXPECT_EQ(decompressedBytes(sameBlob2), decompressedBytes(baseBlob));
}

// _____________________________________________________________________________
// Test that a `LINESTRING Z` literal is indexed like a `LINESTRING`.
TEST(NamedCachedQueryBlobManager, geoIndexOfLineStringZ) {
  auto sourceConfig = buildTestIndex(
      absl::StrCat(freiburgSegmentsS1S2,
                   "<s3> <asWKT> \"LINESTRING Z(7.8 48.0 268.7, 7.81 "
                   "48.01 268.9)\"",
                   wktSuffix, " .\n"));
  Qlever source{EngineConfig{sourceConfig}};
  pinGeoResult(source);
  // Two shapes for `<s1>` and `<s2>`, and a third one for `<s3>`.
  EXPECT_THAT(geoIndexOf(*roundTrip(source)), hasStats(1, 3, 3, 3));
}

// _____________________________________________________________________________
// Test that after an update that inserts and deletes rows of the geo-indexed
// result, the incremental blob extends the geo index of the base, and answers
// all queries like a blob that was written without a base.
TEST(NamedCachedQueryBlobManager, incrementalBlobAfterUpdate) {
  auto [source, baseBlob, base] = setUpAfterFirstUpdate();
  applySecondUpdate(*source);
  auto incrementalBlob = source->serializeVocabAndNamedCacheToCompressedBlob(
      incrementalConfig(*base));
  EXPECT_NE(decompressedBytes(incrementalBlob), decompressedBytes(baseBlob));

  auto incremental = loadBlob(incrementalBlob);
  auto plain = roundTrip(*source);
  expectSameAnswers(*incremental, *plain);
  expectAllEntriesCanonical(*incremental);
  expectAllEntriesCanonical(*plain);

  // The geo index of the new blob consists of the segment of the base, one of
  // its shapes (for `<s1>`) is dead, and a new segment with the new shape.
  EXPECT_THAT(geoIndexOf(*incremental), hasStats(2, 4, 3, 3));
  // The index that was written without a base has a single segment.
  EXPECT_THAT(geoIndexOf(*plain), hasStats(1, 3, 3, 3));

  // The unchanged entries are the same in the base and in the new blob.
  EXPECT_EQ(columnsOfPinnedResult(*incremental, "stable"),
            columnsOfPinnedResult(*base, "stable"));
  EXPECT_EQ(columnsOfPinnedResult(*incremental, "ints"),
            columnsOfPinnedResult(*base, "ints"));

  // The subjects of the geo entry that are in both tables (here only `<s2>`,
  // which is a word of the main vocabulary) have the same `Id` in both.
  auto subjectsOf = [](const Qlever& qlever) {
    return columnsOfPinnedResult(qlever, "geoPin").at(0);
  };
  auto baseSubjects = subjectsOf(*base);
  auto newSubjects = subjectsOf(*incremental);
  EXPECT_EQ(baseSubjects.size(), 3);
  EXPECT_EQ(newSubjects.size(), 3);
  for (Id id : newSubjects) {
    // Every subject that is in both tables has the same `Id`.
    if (id.getDatatype() == Datatype::VocabIndex) {
      EXPECT_THAT(baseSubjects, Contains(id));
    }
  }
}

// _____________________________________________________________________________
// Test that the geo index is compacted if it would consist of too many
// segments or have too many dead shapes.
TEST(NamedCachedQueryBlobManager, incrementalBlobCompactsGeoIndex) {
  auto [source, baseBlob, base] = setUpAfterFirstUpdate();
  applySecondUpdate(*source);
  auto plain = roundTrip(*source);

  // Too many segments.
  auto tooManySegments =
      roundTrip(*source, incrementalConfig(*base, /*maxGeoSegments=*/1));
  EXPECT_THAT(geoIndexOf(*tooManySegments), hasStats(1, 3, 3, 3));
  expectSameAnswers(*tooManySegments, *plain);

  // Too many dead shapes (one of four shapes is dead).
  auto tooManyDead =
      roundTrip(*source, incrementalConfig(*base, /*maxGeoSegments=*/8,
                                           /*maxDeadShapeRatio=*/0.2));
  EXPECT_THAT(geoIndexOf(*tooManyDead), hasStats(1, 3, 3, 3));
  expectSameAnswers(*tooManyDead, *plain);

  // The threshold is not exceeded (the ratio is exactly 0.25).
  auto keep = roundTrip(*source, incrementalConfig(*base, /*maxGeoSegments=*/2,
                                                   /*maxDeadShapeRatio=*/0.25));
  EXPECT_THAT(geoIndexOf(*keep), hasStats(2, 4, 3, 3));
}

// _____________________________________________________________________________
// Test that the words of the secondary vocabulary of the base keep their
// `Id`s.
TEST(NamedCachedQueryBlobManager, incrementalBlobKeepsSecondaryVocabIds) {
  auto [source, baseBlob, base] = setUpAfterFirstUpdate();
  applySecondUpdate(*source);
  auto next = roundTrip(*source, incrementalConfig(*base));

  const auto* baseVocab = secondaryVocabOf(*base);
  const auto* nextVocab = secondaryVocabOf(*next);
  ASSERT_NE(baseVocab, nullptr);
  ASSERT_NE(nextVocab, nullptr);
  // The Hamburg linestring of the second update is sorted before the words of
  // the first update, but the words of the first update keep their `Id`s.
  const std::string berlin = absl::StrCat(
      "\"LINESTRING(13.4363731 52.5100129,13.4350587 52.5105704)\"", wktSuffix);
  const std::string hamburg =
      absl::StrCat("\"LINESTRING(9.9 53.5,9.91 53.51)\"", wktSuffix);
  EXPECT_THAT(baseVocab,
              Pointee(secondaryVocabIs(1, {berlin, "\"new literal\"", "<a>"})));
  EXPECT_THAT(nextVocab, Pointee(secondaryVocabIs(
                             2, {berlin, "\"new literal\"", "<a>", hamburg,
                                 "\"another\"", "<b>", "<y>"})));
  for (const auto& word :
       {std::string{"\"new literal\""}, std::string{"<a>"}}) {
    ASSERT_TRUE(baseVocab->getId(word).has_value()) << word;
    EXPECT_EQ(baseVocab->getId(word), nextVocab->getId(word)) << word;
  }
  // The `Id`s in the entries are stable as well: all rows after the first
  // update that still exist after the second update are the same `Id`s.
  auto subjectsOf = [](const Qlever& qlever) {
    return columnsOfPinnedResult(qlever, "plain").at(0);
  };
  auto baseSubjects = subjectsOf(*base);
  for (Id id : subjectsOf(*next)) {
    if (id.getDatatype() == Datatype::SecondaryVocabIndex &&
        id.getSecondaryVocabIndex() == *baseVocab->getId("<a>")) {
      EXPECT_THAT(baseSubjects, Contains(id));
    }
  }
}

// _____________________________________________________________________________
// Test that an entry without a counterpart in the base is written with a fresh
// geo index.
TEST(NamedCachedQueryBlobManager, incrementalBlobWithoutMatchingBaseEntry) {
  auto sourceConfig = buildTestIndex(incrementalTestData());
  auto source = makeIncrementalSource(sourceConfig);
  source->queryAndPinResultWithName("stable",
                                    "SELECT ?s ?p WHERE { ?s ?p <fixed> }");
  auto base = roundTrip(*source);
  pinIncrementalResults(*source);
  auto blob = roundTrip(*source, incrementalConfig(*base));
  EXPECT_THAT(geoIndexOf(*blob), hasStats(1, 2, 2, 2));
  expectAllEntriesCanonical(*blob);
}

namespace {
// Write the blob after the second update of the incremental tests
// incrementally against a base that was written after the first update with
// the given `baseGeoPinOptions` for the entry "geoPin" (see
// `setUpAfterFirstUpdate`), where `modifyBase` is applied to the instance that
// the base blob was loaded into.
// Expect that the geo index of the entry "geoPin" is not extended from the base
// (and hence has a single segment, in contrast to the extension, see
// `incrementalBlobAfterUpdate`), and that the blob answers all queries like a
// blob that was written without a base.
template <typename ModifyBase>
void expectGeoIndexNotExtended(
    const ModifyBase& modifyBase, const GeoPinOptions& baseGeoPinOptions = {},
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  auto [source, baseBlob, base] = setUpAfterFirstUpdate(baseGeoPinOptions);
  modifyBase(*base);
  applySecondUpdate(*source);
  auto incremental = roundTrip(*source, incrementalConfig(*base));
  auto plain = roundTrip(*source);
  EXPECT_THAT(geoIndexOf(*incremental), hasStats(1, 3, 3, 3));
  expectSameAnswers(*incremental, *plain);
  expectAllEntriesCanonical(*incremental);
}
}  // namespace

// _____________________________________________________________________________
// Test that the geo index is not extended if the entry of the base has no geo
// index.
TEST(NamedCachedQueryBlobManager, incrementalBlobWithBaseEntryWithoutGeoIndex) {
  expectGeoIndexNotExtended([](Qlever& base) {
    auto entry = base.namedResultCache().get("geoPin");
    ASSERT_TRUE(entry->cachedGeoIndex_.has_value());
    storeWithGeoIndex(base, "geoPin", *entry, std::nullopt);
  });
}

// _____________________________________________________________________________
// Test that the geo index is not extended if the structure of the base entry
// differs (here: the simplification of the geo index).
TEST(NamedCachedQueryBlobManager, incrementalBlobWithDifferentSimplification) {
  expectGeoIndexNotExtended(
      [](Qlever& base) {
        EXPECT_THAT(geoIndexOf(base), hasSimplification(50.0));
      },
      GeoPinOptions{50.0});
}

// _____________________________________________________________________________
// Test that the geo index is not extended if the table of the base entry has a
// different number of columns (here: an additional column without a variable).
TEST(NamedCachedQueryBlobManager, incrementalBlobWithDifferentNumberOfColumns) {
  expectGeoIndexNotExtended([](Qlever& base) {
    auto entry = base.namedResultCache().get("geoPin");
    storeModifiedCopy(
        base, "geoPin", *entry, [](NamedResultCache::Value& copy) {
          auto view = ExplicitIdTableOperation::viewOf(copy.result_);
          IdTable table{view.numColumns() + 1,
                        ad_utility::makeUnlimitedAllocator<Id>()};
          table.resize(view.numRows());
          for (size_t col = 0; col < view.numColumns(); ++col) {
            ql::ranges::copy(view.getColumn(col), table.getColumn(col).begin());
          }
          ql::ranges::copy(view.getColumn(0),
                           table.getColumn(view.numColumns()).begin());
          copy.result_ = std::make_shared<const IdTable>(std::move(table));
        });
  });
}

// _____________________________________________________________________________
// Test that the geo index is not extended if the geo index of the base entry
// is on a different variable (here: `?geom` instead of `?geo2`, with the same
// number of columns).
TEST(NamedCachedQueryBlobManager, incrementalBlobWithDifferentGeometryColumn) {
  expectGeoIndexNotExtended(
      [](Qlever& base) {
        EXPECT_EQ(geoIndexOf(base).getGeometryColumn(), Variable{"?geom"});
      },
      GeoPinOptions{std::nullopt, "?geom"});
}

// _____________________________________________________________________________
// Test that the geo index is not extended if the variables of the base entry
// differ (here: `?s2` is renamed).
TEST(NamedCachedQueryBlobManager, incrementalBlobWithDifferentVariables) {
  expectGeoIndexNotExtended([](Qlever& base) {
    auto entry = base.namedResultCache().get("geoPin");
    storeModifiedCopy(base, "geoPin", *entry,
                      [](NamedResultCache::Value& copy) {
                        auto column = copy.varToColMap_.at(Variable{"?s2"});
                        copy.varToColMap_.erase(Variable{"?s2"});
                        copy.varToColMap_[Variable{"?subject"}] = column;
                      });
  });
}

// _____________________________________________________________________________
// Test that the geo index is not extended if the sort order of the base entry
// differs.
TEST(NamedCachedQueryBlobManager, incrementalBlobWithDifferentSortOrder) {
  expectGeoIndexNotExtended([](Qlever& base) {
    auto entry = base.namedResultCache().get("geoPin");
    storeModifiedCopy(base, "geoPin", *entry,
                      [](NamedResultCache::Value& copy) {
                        if (copy.resultSortedOn_.empty()) {
                          copy.resultSortedOn_.push_back(0);
                        } else {
                          copy.resultSortedOn_.clear();
                        }
                      });
  });
}

// _____________________________________________________________________________
// Test that the geo index is not extended (and no error occurs) if the table
// of the base entry is not in canonical order (for example because the base
// was written by an older writer).
TEST(NamedCachedQueryBlobManager, incrementalBlobWithNonCanonicalBase) {
  expectGeoIndexNotExtended([](Qlever& base) {
    auto entry = base.namedResultCache().get("geoPin");
    ASSERT_TRUE(entry->cachedGeoIndex_.has_value());
    auto view = ExplicitIdTableOperation::viewOf(entry->result_);
    // Reverse the order of the rows (a table with at least two different rows
    // is then not in canonical order).
    std::vector<size_t> oldRowOfNewRow(view.numRows());
    std::iota(oldRowOfNewRow.rbegin(), oldRowOfNewRow.rend(), size_t{0});
    auto table = canonicalRowOrder::permuteRows(
        view, oldRowOfNewRow, ad_utility::makeUnlimitedAllocator<Id>());
    ASSERT_FALSE(canonicalRowOrder::isInCanonicalOrder(table.asStaticView<0>(),
                                                       entry->resultSortedOn_));
    auto geoIndex = entry->cachedGeoIndex_->withPermutedRows(
        canonicalRowOrder::invertPermutation(oldRowOfNewRow));
    storeWithGeoIndex(base, "geoPin", *entry, std::move(geoIndex),
                      std::make_shared<const IdTable>(std::move(table)));
  });
}

// _____________________________________________________________________________
// Test that the geo index is extended from the base without permuting the rows
// of the updated entry if an update only deletes a row of the geo-indexed
// result (its rows then stay in canonical order, because no `Id` has to be
// rewritten).
TEST(NamedCachedQueryBlobManager, incrementalBlobOfEntryInCanonicalOrder) {
  auto source = makeIncrementalSource(buildTestIndex(absl::StrCat(
      freiburgSegmentsS1S2,
      "<s3> <asWKT> \"LINESTRING(7.8427369 47.9995806,7.8411672 47.9975175)\"",
      wktSuffix, " .\n",
      "<s4> <asWKT> \"LINESTRING(7.8422376 47.9990144,7.8411016 47.9975307)\"",
      wktSuffix, " .\n")));
  pinGeoResult(*source);
  auto base = roundTrip(*source);
  ASSERT_THAT(geoIndexOf(*base), hasStats(1, 4, 4, 4));

  ad_utility::testing::applyUpdateToEngine(*source, secondUpdateDelete());
  source->clearNamedResultCache();
  source->clearQueryResultCache();
  pinGeoResult(*source);
  // The rows of the updated entry need no permutation, which is the case that
  // this test is about.
  auto updated = source->namedResultCache().get("geoPin");
  ASSERT_FALSE(namedCacheSecondaryVocab::canonicalizeWithPermutation(
                   *updated, SecondaryVocabulary{}, source->allocator())
                   .oldRowOfNewRow_.has_value());

  // The segment of the base is reused, the shape of `<s1>` is dead.
  const std::string expected = "?s2\n<s2>\n<s3>\n<s4>\n";
  expectGeoBlobRoundTrip(*source, incrementalConfig(*base),
                         Manager::formatVersionWithSecondaryVocab,
                         hasStats(1, 4, 3, 3), expected);
  expectGeoBlobRoundTrip(*source, {},
                         Manager::formatVersionWithoutSecondaryVocab,
                         hasStats(1, 3, 3, 3), expected);
}

// _____________________________________________________________________________
// Test that a geo index without any shapes (the pinned query has an empty
// result) can be extended, and is not compacted.
TEST(NamedCachedQueryBlobManager, incrementalBlobWithEmptyGeoIndex) {
  auto source = makeIncrementalSource(buildTestIndex("<m> <p> <o> ."));
  pinGeoResult(*source);
  ASSERT_THAT(geoIndexOf(*source), hasStats(1, 0, 0, 0));
  auto base = roundTrip(*source);
  // Both thresholds are as strict as possible, so any dead shape or additional
  // segment would lead to a compaction.
  auto incremental =
      roundTrip(*source, incrementalConfig(*base, /*maxGeoSegments=*/1,
                                           /*maxDeadShapeRatio=*/0.0));
  EXPECT_THAT(geoIndexOf(*incremental), hasStats(1, 0, 0, 0));
  EXPECT_EQ(incremental->query(spatialJoinQuery(freiburgPoint),
                               ad_utility::MediaType::tsv),
            "?s2\n");
}

// _____________________________________________________________________________
// Test that a base can only be used if the instance that is serialized has no
// secondary vocabulary, and that the base must not be null.
TEST(NamedCachedQueryBlobManager, incrementalBlobRejectsSecondaryVocab) {
  auto sourceConfig = buildTestIndex(newWordsTestData);
  auto loaded = loadBlob(serializeNewWordsTestBlob(sourceConfig));
  ASSERT_NE(secondaryVocabOf(*loaded), nullptr);
  AD_EXPECT_THROW_WITH_MESSAGE(
      loaded->serializeVocabAndNamedCacheToCompressedBlob(
          incrementalConfig(*loaded)),
      ::testing::HasSubstr("without a secondary vocabulary"));
  BlobSerializationConfig nullBase;
  nullBase.incremental_ = BlobSerializationConfig::IncrementalBase{};
  AD_EXPECT_THROW_WITH_MESSAGE(
      loaded->serializeVocabAndNamedCacheToCompressedBlob(nullBase),
      ::testing::HasSubstr("must not be null"));
}

// _____________________________________________________________________________
// Test that the compaction thresholds of an incremental blob are rejected if
// they are not in a valid range.
TEST(NamedCachedQueryBlobManager, incrementalBlobRejectsInvalidThresholds) {
  auto source = makeIncrementalSource(buildTestIndex("<m> <p> <o> ."));
  auto base = roundTrip(*source);
  auto expectThrows = [&](size_t maxGeoSegments, double maxDeadShapeRatio,
                          std::string_view message,
                          ad_utility::source_location loc =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    AD_EXPECT_THROW_WITH_MESSAGE(
        source->serializeVocabAndNamedCacheToCompressedBlob(
            incrementalConfig(*base, maxGeoSegments, maxDeadShapeRatio)),
        ::testing::HasSubstr(message));
  };
  expectThrows(0, 0.3, "must be at least 1");
  expectThrows(8, -0.1, "must be between 0 and 1");
  expectThrows(8, 1.1, "must be between 0 and 1");
  expectThrows(8, std::numeric_limits<double>::quiet_NaN(),
               "must be between 0 and 1");
  // The boundaries of the valid range are allowed.
  EXPECT_NO_THROW(source->serializeVocabAndNamedCacheToCompressedBlob(
      incrementalConfig(*base, 1, 0.0)));
  EXPECT_NO_THROW(source->serializeVocabAndNamedCacheToCompressedBlob(
      incrementalConfig(*base, 1, 1.0)));
}

// _____________________________________________________________________________
// Test a spatial join on a cached geometry index that consists of two segments
// and has dead shapes (as created by
// `SpatialJoinCachedIndex::forUpdatedTable`), both directly and after a round
// trip through a blob, which then requires the new blob format.
TEST(NamedCachedQueryBlobManager, blobWithSegmentedSpatialIndex) {
  IndexBuilderConfig sourceConfig = buildTestIndex(absl::StrCat(
      freiburgSegmentsS1S2,
      "<s3> <asWKT> \"LINESTRING(7.8427369 47.9995806,7.8411672 "
      "47.9975175)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"
      "<s4> <asWKT> \"LINESTRING(7.8422376 47.9990144,7.8411016 "
      "47.9975307)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"
      "<s5> <asWKT> \"LINESTRING(8.8422376 48.9990144,8.8411016 "
      "48.9975307)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"));
  Qlever source{EngineConfig{sourceConfig}};
  pinGeoResult(source);
  ASSERT_THAT(geoIndexOf(source), hasStats(1, 5, 5, 5));
  auto value = source.namedResultCache().get("geoPin");

  // Replace the shapes of the first and last row by new shapes in a second
  // segment. Their shapes in the first segment become dead and must not be
  // found by the spatial join.
  constexpr size_t NO_ROW = SpatialJoinCachedIndex::NO_ROW;
  auto view = ExplicitIdTableOperation::viewOf(value->result_);
  auto col = value->varToColMap_.at(Variable{"?geo2"}).columnIndex_;
  auto updated = SpatialJoinCachedIndex::forUpdatedTable(
      value->cachedGeoIndex_.value(),
      std::vector{NO_ROW, size_t{1}, size_t{2}, size_t{3}, NO_ROW}, view, col,
      source.indexAndViewsSnapshot()->index_);
  ASSERT_THAT(updated, hasStats(2, 7, 5, 5));
  storeWithGeoIndex(source, "geoPin", *value, std::move(updated));

  // Each of the four segments near the point is found exactly once, the far
  // away fifth one is not found.
  const std::string expected = "?s2\n<s1>\n<s2>\n<s3>\n<s4>\n";
  EXPECT_EQ(
      source.query(spatialJoinQuery(freiburgPoint), ad_utility::MediaType::tsv),
      expected);

  // A geo index with more than one segment requires the new blob format, and
  // gives the same result after loading the blob.
  expectGeoBlobRoundTrip(source, {}, Manager::formatVersionWithSecondaryVocab,
                         hasStats(2, 7, 5, 5), expected);
}

// _____________________________________________________________________________
// Test that a geo index with a single segment but dead shapes (as created by
// `SpatialJoinCachedIndex::forUpdatedTable` when rows are deleted) requires the
// new blob format, because older versions of QLever would fail on a dead shape.
TEST(NamedCachedQueryBlobManager, blobWithDeadShapesInSingleSegment) {
  auto sourceConfig = buildTestIndex(absl::StrCat(
      freiburgSegmentsS1S2,
      "<s3> <asWKT> \"LINESTRING(7.8427369 47.9995806,7.8411672 "
      "47.9975175)\"^^<http://www.opengis.net/ont/geosparql#wktLiteral> .\n"));
  Qlever source{EngineConfig{sourceConfig}};
  pinGeoResult(source);
  source.queryAndPinResultWithName(
      "subset", "SELECT * { ?s2 <asWKT> ?geo2 FILTER(?s2 != <s3>) }");
  ASSERT_THAT(geoIndexOf(source), hasStats(1, 3, 3, 3));
  auto base = source.namedResultCache().get("geoPin");
  auto subset = source.namedResultCache().get("subset");

  // Map each row of the subset to the row of `base` with the same geometry.
  auto baseView = ExplicitIdTableOperation::viewOf(base->result_);
  auto subsetView = ExplicitIdTableOperation::viewOf(subset->result_);
  auto baseCol = base->varToColMap_.at(Variable{"?geo2"}).columnIndex_;
  auto subsetCol = subset->varToColMap_.at(Variable{"?geo2"}).columnIndex_;
  std::vector<size_t> baseRowOfNewRow;
  for (size_t row = 0; row < subsetView.size(); ++row) {
    auto baseRow = ql::ranges::find_if(
        ql::views::iota(size_t{0}, baseView.size()), [&](size_t candidate) {
          return baseView(candidate, baseCol) == subsetView(row, subsetCol);
        });
    ASSERT_NE(*baseRow, baseView.size());
    baseRowOfNewRow.push_back(*baseRow);
  }
  auto updated = SpatialJoinCachedIndex::forUpdatedTable(
      base->cachedGeoIndex_.value(), baseRowOfNewRow, subsetView, subsetCol,
      source.indexAndViewsSnapshot()->index_);
  ASSERT_THAT(updated, hasStats(1, 3, 2, 2));
  storeWithGeoIndex(source, "geoPin", *subset, std::move(updated));
  source.namedResultCache().erase("subset");

  const std::string expected = "?s2\n<s1>\n<s2>\n";
  EXPECT_EQ(
      source.query(spatialJoinQuery(freiburgPoint), ad_utility::MediaType::tsv),
      expected);
  expectGeoBlobRoundTrip(source, {}, Manager::formatVersionWithSecondaryVocab,
                         hasStats(1, 3, 2, 2), expected);
}

// _____________________________________________________________________________
// Test that a geo index with a simplification and a single segment is
// deliberately still written in the old blob format, which drops the
// simplification (see the NOTE 2 of `needsNewFormat` in
// `NamedCachedQueryBlobManager.cpp`), and that with more than one segment the
// new format is used, which keeps the simplification.
TEST(NamedCachedQueryBlobManager, blobWithSimplifiedSpatialIndex) {
  auto sourceConfig = buildTestIndex(std::string{freiburgSegmentsS1S2});
  Qlever source{EngineConfig{sourceConfig}};
  pinGeoResult(source, 2.5);
  ASSERT_THAT(geoIndexOf(source),
              AllOf(hasStats(1, 2, 2, 2), hasSimplification(2.5)));
  const std::string expected = "?s2\n<s1>\n<s2>\n";

  // A single segment: the old format, the simplification is dropped.
  expectGeoBlobRoundTrip(
      source, {}, Manager::formatVersionWithoutSecondaryVocab,
      AllOf(hasStats(1, 2, 2, 2), hasSimplification(std::nullopt)), expected);

  // Replace the shape of the first row by a new shape in a second segment,
  // which requires the new format, which keeps the simplification.
  auto value = source.namedResultCache().get("geoPin");
  auto view = ExplicitIdTableOperation::viewOf(value->result_);
  auto col = value->varToColMap_.at(Variable{"?geo2"}).columnIndex_;
  auto updated = SpatialJoinCachedIndex::forUpdatedTable(
      value->cachedGeoIndex_.value(),
      std::vector{SpatialJoinCachedIndex::NO_ROW, size_t{1}}, view, col,
      source.indexAndViewsSnapshot()->index_);
  ASSERT_THAT(updated, AllOf(hasStats(2, 3, 2, 2), hasSimplification(2.5)));
  storeWithGeoIndex(source, "geoPin", *value, std::move(updated));
  expectGeoBlobRoundTrip(source, {}, Manager::formatVersionWithSecondaryVocab,
                         AllOf(hasStats(2, 3, 2, 2), hasSimplification(2.5)),
                         expected);
}

// _____________________________________________________________________________
// Test that `BlobSerializationConfig::alwaysUseNewFormat_` forces the new blob
// format also for a blob that the old format could represent (no secondary
// vocabulary, a geo index with a single segment), and that the new format
// keeps the simplification of the geo index, which the old format drops (see
// `blobWithSimplifiedSpatialIndex` above).
TEST(NamedCachedQueryBlobManager, blobWithAlwaysUseNewFormat) {
  auto sourceConfig = buildTestIndex(std::string{freiburgSegmentsS1S2});
  Qlever source{EngineConfig{sourceConfig}};
  pinGeoResult(source, 2.5);
  auto isSingleSimplifiedSegment =
      AllOf(hasStats(1, 2, 2, 2), hasSimplification(2.5));
  ASSERT_THAT(geoIndexOf(source), isSingleSimplifiedSegment);

  // The default config still writes the old format.
  expectBlobFormatVersion(source.serializeVocabAndNamedCacheToCompressedBlob(),
                          Manager::formatVersionWithoutSecondaryVocab);

  // With `alwaysUseNewFormat_`, the new format is written, with an empty
  // secondary vocabulary, and the simplification survives the round trip.
  BlobSerializationConfig config;
  config.alwaysUseNewFormat_ = true;
  auto loaded = expectGeoBlobRoundTrip(
      source, config, Manager::formatVersionWithSecondaryVocab,
      isSingleSimplifiedSegment, "?s2\n<s1>\n<s2>\n");
  EXPECT_THAT(secondaryVocabOf(*loaded), Pointee(secondaryVocabIs(0, {})));
}

// _____________________________________________________________________________
// Test that every entry (also one without local vocab `Id`s) is written in
// canonical order with respect to the sort order of the plan, and that the
// entries of the source stay unchanged.
TEST(NamedCachedQueryBlobManager, blobEntriesAreInCanonicalOrder) {
  auto sourceConfig =
      buildTestIndex("<m> <p> <b> . <m> <p> <a> . <n> <p> <a> .");
  Qlever source{EngineConfig{sourceConfig}};
  // The result of the `VALUES` clause is not sorted, and contains a duplicate
  // row.
  source.queryAndPinResultWithName(
      "ints",
      "SELECT ?x ?y { VALUES (?x ?y) { (3 1) (1 2) (2 0) (1 1) (1 2) } }");
  // The result of the index scan is sorted by `?s` and then by `?o`. In the
  // blob, the columns are in the order `?o`, `?s` (see `canonicalColumnOrder`).
  source.queryAndPinResultWithName("sorted",
                                   "SELECT ?s ?o WHERE { ?s <p> ?o }");
  auto intsBefore = columnsOfPinnedResult(source, "ints");
  auto sortedEntry = source.namedResultCache().get("sorted");
  ASSERT_THAT(sortedEntry->resultSortedOn_, ElementsAre(0, 1));

  auto expectCanonical = [](const Qlever& qlever, const std::string& name,
                            const std::vector<ColumnIndex>& sortedOn,
                            ad_utility::source_location loc =
                                AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    auto entry = qlever.namedResultCache().get(name);
    ASSERT_NE(entry, nullptr) << name;
    EXPECT_THAT(entry->resultSortedOn_, ::testing::ElementsAreArray(sortedOn))
        << name;
    EXPECT_TRUE(canonicalRowOrder::isInCanonicalOrder(
        ExplicitIdTableOperation::viewOf(entry->result_),
        entry->resultSortedOn_))
        << name;
  };

  // The sort order of the plan is kept, and the rows are in canonical order
  // with respect to it.
  auto blob = source.serializeVocabAndNamedCacheToCompressedBlob();
  Qlever target{EngineConfig{}, /*skipLoading=*/true};
  target.deserializeVocabAndNamedCacheFromCompressedBlob(blob);
  expectCanonical(target, "ints", {});
  expectCanonical(target, "sorted", {1, 0});
  EXPECT_EQ(queryPinnedResult(target, "?x ?y", "ints"),
            "?x\t?y\n1\t1\n1\t2\n1\t2\n2\t0\n3\t1\n");
  EXPECT_EQ(queryPinnedResult(target, "?s ?o", "sorted"),
            "?s\t?o\n<m>\t<a>\n<m>\t<b>\n<n>\t<a>\n");

  // The entries of the source are unchanged.
  EXPECT_EQ(columnsOfPinnedResult(source, "ints"), intsBefore);
  EXPECT_EQ(source.namedResultCache().get("sorted"), sortedEntry);
}
