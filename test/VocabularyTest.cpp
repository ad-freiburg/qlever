// Copyright 2011, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold <buchholb>

#include <absl/cleanup/cleanup.h>
#include <gmock/gmock.h>

#include <cstdio>
#include <vector>

#include "global/Constants.h"
#include "index/vocabulary/CompressedVocabulary.h"
#include "index/vocabulary/SplitVocabulary.h"
#include "index/vocabulary/Vocabulary.h"
#include "index/vocabulary/VocabularyInternalExternal.h"
#include "index/vocabulary/VocabularyTestHelpers.h"
#include "index/vocabulary/VocabularyType.h"
#include "rdfTypes/GeoCellGrid.h"
#include "util/GTestHelpers.h"
#include "util/json.h"
#include "util/serializer/ByteBufferSerializer.h"

using json = nlohmann::json;
using std::string;
using ::testing::ElementsAre;

namespace {
using ad_utility::VocabularyType;

// RAII helper that gives a test an on-disk `RdfsVocabulary` and cleans up its
// backing files (the `.words`, `.words.offsets`, `.codebooks` sidecards)
// afterward.
class RdfsVocabularyCreator {
  std::string filename_;
  void deleteFiles() const {
    for (std::string_view suffix : {".words", ".words.offsets", ".codebooks"}) {
      ad_utility::deleteFile(absl::StrCat(filename_, suffix), false);
    }
  }

 public:
  explicit RdfsVocabularyCreator(std::string filename)
      : filename_{std::move(filename)} {
    deleteFiles();  // clear any leftovers from a previous run.
  }

  RdfsVocabularyCreator(const RdfsVocabularyCreator&) = delete;
  RdfsVocabularyCreator& operator=(const RdfsVocabularyCreator&) = delete;
  ~RdfsVocabularyCreator() { deleteFiles(); }

  RdfsVocabulary createVocabulary(const ad_utility::HashSet<std::string>& words,
                                  VocabularyType type) {
    RdfsVocabulary v;
    v.resetToType(type);
    v.createFromSet(words, filename_);
    return v;
  }
};

// Owns an `RdfsVocabulary` together with the creator that manages its files,
// so the files live exactly as long as the vocabulary and are removed on
// destruction.
class RdfsVocabularyHandle {
 public:
  RdfsVocabularyHandle(std::string filename,
                       const ad_utility::HashSet<std::string>& words,
                       VocabularyType type =
                           VocabularyType{
                               VocabularyType::Enum::OnDiskCompressed})
      : creator_{std::move(filename)},
        vocabulary_{creator_.createVocabulary(words, type)} {}

  // Non-copyable/movable: exactly one owner of the backing files.
  RdfsVocabularyHandle(const RdfsVocabularyHandle&) = delete;
  RdfsVocabularyHandle& operator=(const RdfsVocabularyHandle&) = delete;
  RdfsVocabularyHandle(RdfsVocabularyHandle&&) = delete;
  RdfsVocabularyHandle& operator=(const RdfsVocabularyHandle&&) = delete;

  RdfsVocabulary& operator*() { return vocabulary_; }
  RdfsVocabulary* operator->() { return &vocabulary_; }

 private:
  // `vocabulary_` listed after `creator_`, so `vocabulary_` is destroyed first,
  // releasing the files before `creator_` removes them.
  RdfsVocabularyCreator creator_;
  RdfsVocabulary vocabulary_;
};

RdfsVocabularyHandle createExampleVocabulary(
    const ad_utility::HashSet<std::string>& words = {"a", "ab", "ba", "car"}) {
  return RdfsVocabularyHandle{absl::StrCat(gtestCurrentTestName(), ".dat"),
                              words};
}
}  // namespace

// Test that the geo cell grid (see `GeoVocabulary`) is forwarded through the
// `Vocabulary` to a geo split vocabulary, and that the indices of such a
// vocabulary carry the grid cell. Other vocabularies have no grid.
TEST(VocabularyTest, geoCellGrid) {
  using ad_utility::GeoCellGrid;
  VocabularyType type{VocabularyType::Enum::OnDiskCompressedGeoSplit};
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  auto deleteFiles = [&filename, &type]() {
    for (std::string_view suffix : PolymorphicVocabulary::fileSuffixes(type)) {
      ad_utility::deleteFile(absl::StrCat(filename, suffix), false);
    }
  };
  deleteFiles();
  absl::Cleanup cleanup{deleteFiles};

  // With a grid of level 2, the first literal is in cell 3, the other two in
  // cell 12. The words have to be written in this order.
  auto wkt = [](std::string_view content) {
    return absl::StrCat("\"", content, GEO_LITERAL_SUFFIX);
  };
  std::string w3 = wkt("LINESTRING(170 -80, 171 -81)");
  std::string w12 = wkt("LINESTRING(-170 80, -171 81)");
  std::string w12b = wkt("LINESTRING(-170 80, -172 82)");
  GeoCellGrid grid{2};

  RdfsVocabulary vocab;
  vocab.resetToType(type);
  EXPECT_FALSE(vocab.getGeoCellGrid().has_value());
  vocab.setGeoCellGrid(grid);
  EXPECT_EQ(vocab.getGeoCellGrid(), std::optional{grid});
  {
    auto writer = vocab.makeWordWriterPtr(filename);
    writer->readableName() = "test";
    for (const auto& word : {"<a>", w3.c_str(), w12.c_str(), w12b.c_str()}) {
      (*writer)(word, false);
    }
    writer->finish();
  }
  vocab.readFromFile(filename);
  EXPECT_EQ(vocab.getGeoCellGrid(), std::optional{grid});

  // The WKT literals are found under their cell-carrying indices, the other
  // word in the main vocabulary.
  using SGV =
      SplitGeoVocabulary<CompressedVocabulary<VocabularyInternalExternal>>;
  auto indexOf = [&grid](uint64_t cell, uint64_t position) {
    return VocabIndex::make(
        SGV::addMarker(grid.indexFromCellAndPosition(cell, position), 1));
  };
  EXPECT_EQ(vocab[indexOf(3, 0)], w3);
  EXPECT_EQ(vocab[indexOf(12, 1)], w12);
  EXPECT_EQ(vocab[indexOf(12, 2)], w12b);
  VocabIndex idx;
  ASSERT_TRUE(vocab.getId("<a>", &idx));
  EXPECT_EQ(vocab[idx], "<a>");

  // A vocabulary that cannot hold a `GeoVocabulary` ignores the grid, and has
  // no geometry store and no positions in a geo vocabulary.
  TextVocabulary textVocab;
  textVocab.setGeoCellGrid(grid);
  EXPECT_FALSE(textVocab.getGeoCellGrid().has_value());
  EXPECT_FALSE(textVocab.getGeometryStorePrefix().has_value());
  EXPECT_FALSE(
      textVocab.getGeoVocabularyPosition(WordVocabIndex::make(0)).has_value());
}

// _____________________________________________________________________________
TEST(VocabularyTest, getIdForWordTest) {
  std::vector<TextVocabulary> vec(2);

  ad_utility::HashSet<std::string> s{"a", "ab", "ba", "car"};
  for (auto& v : vec) {
    auto filename = "vocTest1.dat";
    v.createFromSet(s, filename);
    WordVocabIndex idx;
    ASSERT_TRUE(v.getId("ba", &idx));
    ASSERT_EQ(2u, idx.get());
    ASSERT_TRUE(v.getId("a", &idx));
    ASSERT_EQ(0u, idx.get());
    ASSERT_FALSE(v.getId("foo", &idx));
    ad_utility::deleteFile(filename);
  }

  // with case-insensitive ordering
  TextVocabulary voc;
  voc.setLocale(LocaleConfig{"en", "US", false});
  ad_utility::HashSet<string> s2{"a", "A", "Ba", "car"};
  auto filename = "vocTest2.dat";
  voc.createFromSet(s2, filename);
  WordVocabIndex idx;
  ASSERT_TRUE(voc.getId("Ba", &idx));
  ASSERT_EQ(2u, idx.get());
  ASSERT_TRUE(voc.getId("a", &idx));
  ASSERT_EQ(0u, idx.get());
  // getId only gets exact matches;
  ASSERT_FALSE(voc.getId("ba", &idx));
  ad_utility::deleteFile(filename);

  // A TextVocabulary does not return anything for getGeoInfo
  ASSERT_EQ(voc.getGeoInfo(WordVocabIndex::make(0)), std::nullopt);
  ASSERT_EQ(voc.getGeoInfo(WordVocabIndex::make(1)), std::nullopt);
  ASSERT_EQ(voc.getGeoInfo(WordVocabIndex::make(2)), std::nullopt);
}

// _____________________________________________________________________________
TEST(VocabularyTest, getIdRangeForFullTextPrefixTest) {
  TextVocabulary v;
  ad_utility::HashSet<string> s{"wordA0", "wordA1", "wordB2", "wordB3",
                                "wordB4"};
  auto filename = "vocTest3.dat";
  v.createFromSet(s, filename);

  uint64_t word0 = 0;
  // Match exactly one
  auto retVal = v.getIdRangeForFullTextPrefix("wordA1*");
  ASSERT_TRUE(retVal.has_value());
  ASSERT_EQ(word0 + 1, retVal.value().first().get());
  ASSERT_EQ(word0 + 1, retVal.value().last().get());

  // Match all
  retVal = v.getIdRangeForFullTextPrefix("word*");
  ASSERT_TRUE(retVal.has_value());
  ASSERT_EQ(word0, retVal.value().first().get());
  ASSERT_EQ(word0 + 4, retVal.value().last().get());

  // Match first two
  retVal = v.getIdRangeForFullTextPrefix("wordA*");
  ASSERT_TRUE(retVal.has_value());
  ASSERT_EQ(word0, retVal.value().first().get());
  ASSERT_EQ(word0 + 1, retVal.value().last().get());

  // Match last three
  retVal = v.getIdRangeForFullTextPrefix("wordB*");
  ASSERT_TRUE(retVal.has_value());
  ASSERT_EQ(word0 + 2, retVal.value().first().get());
  ASSERT_EQ(word0 + 4, retVal.value().last().get());

  retVal = v.getIdRangeForFullTextPrefix("foo*");
  ASSERT_FALSE(retVal.has_value());
  ad_utility::deleteFile(filename);
}

// Test that `getIdRangeForFullTextPrefix` finds nothing in an empty text
// vocabulary (the state on a server without a text index), in particular for
// the bare `*`, whose range used to underflow to `[0, UINT64_MAX]`.
TEST(VocabularyTest, getIdRangeForFullTextPrefixEmptyVocabulary) {
  TextVocabulary v;
  EXPECT_FALSE(v.getIdRangeForFullTextPrefix("*").has_value());
  EXPECT_FALSE(v.getIdRangeForFullTextPrefix("word*").has_value());
}

// Test that a vocabulary of plain words (which has no literals) has an empty
// range of literals with a datatype, at its end.
TEST(VocabularyTest, prefixRangesOfLiteralsWithDatatypeForPlainWords) {
  TextVocabulary v;
  ad_utility::HashSet<std::string> words{"#ab", "ab", "abc"};
  auto filename = "vocTestPlainWordsDatatype.dat";
  v.createFromSet(words, filename);

  for (std::string_view prefix : {"", "ab"}) {
    auto [begin, end] =
        v.prefixRangesOfLiteralsWithDatatype(prefix).ranges()[0];
    EXPECT_EQ(begin.get(), 3u) << prefix;
    EXPECT_EQ(end.get(), 3u) << prefix;
  }
  ad_utility::deleteFile(filename);
}

// _____________________________________________________________________________
TEST(VocabularyTest, createFromSetTest) {
  ad_utility::HashSet<string> s;
  s.insert("a");
  s.insert("ab");
  s.insert("ba");
  s.insert("car");
  TextVocabulary v;
  auto filename = "vocTest4.dat";
  v.createFromSet(s, filename);
  WordVocabIndex idx;
  ASSERT_TRUE(v.getId("ba", &idx));
  ASSERT_EQ(2u, idx.get());
  ASSERT_TRUE(v.getId("a", &idx));
  ASSERT_EQ(0u, idx.get());
  ASSERT_FALSE(v.getId("foo", &idx));
  ad_utility::deleteFile(filename);
}

// _____________________________________________________________________________
TEST(VocabularyTest, IncompleteLiterals) {
  TripleComponentComparator comp(LocaleConfig{"en", "US", false});

  ASSERT_TRUE(comp("\"fieldofwork", "\"GOLD\"@en"));
}

// _____________________________________________________________________________
TEST(Vocabulary, PrefixFilter) {
  RdfsVocabulary vocabulary;
  vocabulary.setLocale(LocaleConfig{"en", "US", true});
  ad_utility::HashSet<string> words;

  words.insert("\"exa\"");
  words.insert("\"exp\"");
  words.insert("\"ext\"");
  words.insert(R"("["Ex-vivo" renal artery revascularization]"@en)");
  auto filename = "vocTest5.dat";
  vocabulary.createFromSet(words, filename);

  // Found in internal but not in external vocabulary.
  auto ranges = vocabulary.prefixRanges("\"exp");
  RdfsVocabulary::PrefixRanges expectedRanges{
      {std::pair{VocabIndex::make(1u), VocabIndex::make(2u)}}};
  ASSERT_EQ(ranges, expectedRanges);
  ad_utility::deleteFile(filename);
}

// Test the prefix range of a prefix whose sort key ends with the byte `0xFF`
// (see `LocaleManagerBase::SortKey::upperBoundOfExtensionsOrNullopt`).
TEST(Vocabulary, PrefixFilterSortKeyEndsWithMaxByte) {
  RdfsVocabulary vocabulary;
  ad_utility::HashSet<string> words{"\"abc\"", "\"ቻ\"", "\"ቻይና\"", "\"ቻድ\"@am",
                                    "\"ቼ\""};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup{[filename]() { ad_utility::deleteFile(filename); }};
  vocabulary.createFromSet(words, filename);
  RdfsVocabulary::PrefixRanges expectedRanges{
      {std::pair{VocabIndex::make(1u), VocabIndex::make(4u)}}};
  EXPECT_EQ(vocabulary.prefixRanges("\"ቻ"), expectedRanges);
}

// Test the same for the `TextVocabulary`, and that a prefix with an empty
// sort key matches all words.
TEST(VocabularyTest, getIdRangeForFullTextPrefixSortKeyEndsWithMaxByte) {
  TextVocabulary v;
  v.setLocale(LocaleConfig{"en", "US", true});
  ad_utility::HashSet<string> words{"abc", "ቻ", "ቻይና", "ቻድ", "ቼ"};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup{[filename]() { ad_utility::deleteFile(filename); }};
  v.createFromSet(words, filename);
  auto range = v.getIdRangeForFullTextPrefix("ቻ*");
  ASSERT_TRUE(range.has_value());
  EXPECT_EQ(range.value().first().get(), 1u);
  EXPECT_EQ(range.value().last().get(), 3u);
  // The sort key of "-" is empty, because punctuation is ignored.
  range = v.getIdRangeForFullTextPrefix("-*");
  ASSERT_TRUE(range.has_value());
  EXPECT_EQ(range.value().first().get(), 0u);
  EXPECT_EQ(range.value().last().get(), 4u);
}

// Test that a `TextVocabulary` (which has no literals) has an empty range at
// its end for the literals with a datatype and for those with a language tag.
TEST(VocabularyTest, prefixRangesOfLiteralsWithDatatypeForTextVocabulary) {
  TextVocabulary v;
  ad_utility::HashSet<string> words{"abc", "abx"};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup{[filename]() { ad_utility::deleteFile(filename); }};
  v.createFromSet(words, filename);
  for (const auto& ranges : {v.prefixRangesOfLiteralsWithDatatype("ab"),
                             v.prefixRangesOfLiteralsWithLanguageTag("ab")}) {
    auto [begin, end] = ranges.ranges()[0];
    EXPECT_EQ(begin.get(), 2u);
    EXPECT_EQ(end.get(), 2u);
  }
}

// _____________________________________________________________________________
TEST(Vocabulary, IsGeoInfoAvailable) {
  using ad_utility::VocabularyType;
  using enum VocabularyType::Enum;

  RdfsVocabulary v1;
  v1.resetToType(VocabularyType{OnDiskCompressed});
  ASSERT_FALSE(v1.isGeoInfoAvailable());

  RdfsVocabulary v2;
  v2.resetToType(VocabularyType{InMemoryUncompressed});
  ASSERT_FALSE(v2.isGeoInfoAvailable());

  RdfsVocabulary v3;
  v3.resetToType(VocabularyType{OnDiskCompressedGeoSplit});
  ASSERT_TRUE(v3.isGeoInfoAvailable());

  TextVocabulary v4;
  ASSERT_FALSE(v4.isGeoInfoAvailable());
}

// _____________________________________________________________________________
TEST(VocabularyTest, LookupBatch) {
  auto v = createExampleVocabulary();
  std::vector<size_t> indices{2, 0, 3, 1};
  auto result = v->lookupBatch(indices);
  EXPECT_THAT((*result), ::testing::ElementsAre("ba", "a", "car", "ab"));
  vocabulary_test::assertLookupResultMatchesVocabularyAtIndices(*v, result,
                                                                indices);
  // An empty batch is an invalid request and must throw.
  EXPECT_ANY_THROW(v->lookupBatch(ql::span<const size_t>{}));

  // Duplicate indices: each position resolved independently.
  std::vector<size_t> dup{1, 1, 0};
  auto dupResult = v->lookupBatch(dup);
  EXPECT_THAT((*dupResult), ::testing::ElementsAre("ab", "ab", "a"));
}

// Each streamed result must equal the eager `lookupBatch` for that batch's
// indices, and the batches must be yielded in input order.
TEST(VocabularyTest, LookupBatchesStreamed) {
  auto v = createExampleVocabulary();
  std::vector<std::vector<size_t>> batches{{2, 0}, {3}};
  // `VocabLookupInput` takes ownership, so keep a copy to compare against.
  const auto expectedBatches = batches;
  auto streamed =
      v->lookupBatchesStreamed(VocabLookupInput{std::move(batches)});
  vocabulary_test::assertStreamedLookupMatchesVocabularyAtIndices(
      *v, streamed, expectedBatches);
}

// An empty batch within the stream is invalid and must throw when pulled.
TEST(VocabularyTest, LookupBatchesStreamedEmptyBatchThrows) {
  auto v = createExampleVocabulary();
  std::vector<std::vector<size_t>> batches{{2, 0}, {}, {3}};
  auto streamed =
      v->lookupBatchesStreamed(VocabLookupInput{std::move(batches)});
  EXPECT_ANY_THROW({
    for ([[maybe_unused]] auto& r : streamed) {
    }
  });
}

// An empty input stream (no batches) yields no results.
TEST(VocabularyTest, LookupBatchesStreamedEmptyStreamYieldsNothing) {
  auto v = createExampleVocabulary();
  std::vector<std::vector<size_t>> noBatches;
  auto streamed =
      v->lookupBatchesStreamed(VocabLookupInput{std::move(noBatches)});
  EXPECT_EQ(ql::ranges::distance(streamed), 0);
}

namespace {
// Write an `RdfsVocabulary` of the given `type` to an aligned buffer via
// `writeAsZeroCopyBlob`, read it back via `loadFromZeroCopyDeserializer`, and
// check that the round trip preserves all words. Use this for all vocabulary
// types that support zero-copy (de)serialization, so that the same code tests
// the compressed as well as the uncompressed in-memory vocabulary.
void testZeroCopyRoundTripPolymorphic(
    ad_utility::VocabularyType type,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);

  RdfsVocabulary vocabulary;
  vocabulary.resetToType(type);
  ad_utility::HashSet<string> words{"alpha", "beta", "car", "delta"};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename]() { ad_utility::deleteFile(filename); };
  vocabulary.createFromSet(words, filename);

  ad_utility::serialization::AlignedByteBufferWriteSerializer writeSerializer;
  vocabulary.writeAsZeroCopyBlob(writeSerializer);

  ad_utility::serialization::AlignedByteBufferReadSerializer readSerializer{
      std::move(writeSerializer).data()};
  // The reader has to select the matching type before loading, exactly as with
  // the regular `open` mechanism.
  RdfsVocabulary readVocabulary;
  readVocabulary.resetToType(type);
  readVocabulary.loadFromZeroCopyDeserializer(readSerializer);

  ASSERT_EQ(vocabulary.size(), readVocabulary.size());
  for (size_t i = 0; i < vocabulary.size(); ++i) {
    EXPECT_EQ(vocabulary[VocabIndex::make(i)],
              readVocabulary[VocabIndex::make(i)]);
  }
}
}  // namespace

// _____________________________________________________________________________
TEST(Vocabulary, ZeroCopyRoundTripPolymorphicUncompressed) {
  testZeroCopyRoundTripPolymorphic(
      ad_utility::VocabularyType::InMemoryUncompressed);
}

// _____________________________________________________________________________
TEST(Vocabulary, ZeroCopyRoundTripPolymorphicCompressed) {
  testZeroCopyRoundTripPolymorphic(
      ad_utility::VocabularyType::InMemoryCompressed);
}

// _____________________________________________________________________________
TEST(Vocabulary, ZeroCopyBlobThrowsWhenNotInMemory) {
  RdfsVocabulary vocabulary;
  vocabulary.resetToType(ad_utility::VocabularyType::OnDiskCompressed);

  // Note that the messages only differ in their first few words, which is
  // exactly what distinguishes the two directions.
  ad_utility::serialization::AlignedByteBufferWriteSerializer writeSerializer;
  AD_EXPECT_THROW_WITH_MESSAGE(
      vocabulary.writeAsZeroCopyBlob(writeSerializer),
      ::testing::HasSubstr(
          "Writing a vocabulary to a zero-copy blob is only supported for the "
          "in-memory (uncompressed or compressed) vocabulary implementations"));

  // Reading throws before the buffer is touched at all, so the (empty) buffer
  // of the write serializer above is sufficient here.
  ad_utility::serialization::AlignedByteBufferReadSerializer readSerializer{
      std::move(writeSerializer).data()};
  AD_EXPECT_THROW_WITH_MESSAGE(
      vocabulary.loadFromZeroCopyDeserializer(readSerializer),
      ::testing::HasSubstr(
          "Loading a vocabulary from a zero-copy blob is only supported for "
          "the in-memory (uncompressed or compressed) vocabulary "
          "implementations"));
}

// _____________________________________________________________________________
TEST(Vocabulary, ScanAll) {
  using ad_utility::VocabularyType;
  using enum VocabularyType::Enum;
  // `scanAll` delegates to the underlying vocabulary and must yield all words
  // in order, matching `operator[]`.
  RdfsVocabulary vocabulary;
  vocabulary.resetToType(VocabularyType{OnDiskCompressed});
  ad_utility::HashSet<string> words{"alpha", "beta", "car", "delta"};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename]() { ad_utility::deleteFile(filename); };
  vocabulary.createFromSet(words, filename);

  std::vector<std::string> scanned;
  for (const IndexAndWord& indexAndWord : vocabulary.scanAll()) {
    // For a non-split vocabulary the indices are contiguous and `scanAll` must
    // agree with `operator[]`.
    EXPECT_EQ(indexAndWord.word_,
              vocabulary[VocabIndex::make(indexAndWord.index_)])
        << "at index " << indexAndWord.index_;
    scanned.emplace_back(indexAndWord.word_);
  }
  ASSERT_EQ(scanned.size(), vocabulary.size());
  EXPECT_THAT(scanned, ::testing::ElementsAre("alpha", "beta", "car", "delta"));
}

// _____________________________________________________________________________
TEST(Vocabulary, ZeroCopyRoundTripDirectVocabularyInMemory) {
  TextVocabulary vocabulary;
  ad_utility::HashSet<string> words{"wordA", "wordB", "wordC"};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename]() { ad_utility::deleteFile(filename); };
  vocabulary.createFromSet(words, filename);

  ad_utility::serialization::AlignedByteBufferWriteSerializer writeSerializer;
  vocabulary.writeAsZeroCopyBlob(writeSerializer);

  ad_utility::serialization::AlignedByteBufferReadSerializer readSerializer{
      std::move(writeSerializer).data()};
  TextVocabulary readVocabulary;
  readVocabulary.loadFromZeroCopyDeserializer(readSerializer);

  ASSERT_EQ(vocabulary.size(), readVocabulary.size());
  for (size_t i = 0; i < vocabulary.size(); ++i) {
    EXPECT_EQ(vocabulary[WordVocabIndex::make(i)],
              readVocabulary[WordVocabIndex::make(i)]);
  }
}
