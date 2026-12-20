//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/time/time.h>
#include <gmock/gmock.h>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <fstream>
#include <future>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <thread>

#include "../ServerTestHelpers.h"
#include "../libqlever/QleverTestHelpers.h"
#include "../util/AsioTestHelpers.h"
#include "../util/FileTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/HttpRequestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IdTestHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/TripleComponentTestHelpers.h"
#include "backports/algorithm.h"
#include "backports/filesystem.h"
// The `server` library is not built under Emscripten (`Server.cpp` crashes
// emsdk 6.0.2's clang backend, see `src/engine/CMakeLists.txt`), so the
// server-integration test below is compiled out there.
#ifndef __EMSCRIPTEN__
#include "engine/MaterializedViews.h"
#include "engine/Server.h"
#include "util/ResourceMonitor.h"
#endif
#include "global/Constants.h"
#include "global/FileSuffixConstants.h"
#include "index/IndexFormatVersion.h"
#include "index/IndexRebuilder.h"
#include "index/IndexRebuilderImpl.h"
#include "index/TripleComponentConversions.h"
#include "index/vocabulary/VocabularyType.h"
#include "util/File.h"
#include "util/FilesystemHelpers.h"
#include "util/SourceLocation.h"

using ad_utility::testing::makeLocalVocab;

using ad_utility::testing::iriLocalVocabEntry;
using ad_utility::testing::localVocabEntry;

// Multi-threaded, to exercise the concurrency of the tested code.
static constexpr auto executor = &ad_utility::testing::multiThreadExecutor;

using namespace qlever::indexRebuilder;
using namespace std::string_literals;

namespace {
auto V = ad_utility::testing::VocabId;
auto B = ad_utility::testing::BlankNodeId;

// Select the correct suffixes.
std::vector<std::string> getVocabSuffixesForType(
    ad_utility::VocabularyType::Enum type) {
  using enum ad_utility::VocabularyType::Enum;
  switch (type) {
    case InMemoryUncompressed:
      return {""};
    case OnDiskUncompressed:
      return {".external", ".external.offsets", ".internal", ".internal.ids"};
    case InMemoryCompressed:
      return {".codebooks", ".words"};
    case OnDiskCompressed:
      return {".codebooks", ".words.external", ".words.external.offsets",
              ".words.internal", ".words.internal.ids"};
    case OnDiskCompressedGeoSplit:
      return {".codebooks",
              ".words.external",
              ".words.external.offsets",
              ".words.internal",
              ".words.internal.ids",
              ".geometry.codebooks",
              ".geometry.geoinfo",
              ".geometry.words.external",
              ".geometry.words.external.offsets",
              ".geometry.words.internal",
              ".geometry.words.internal.ids"};
    default:
      AD_FAIL();
  }
}

// Helper function to clean up all vocabulary related files.
void deleteVocabFiles(const std::string& vocabBasename,
                      ad_utility::VocabularyType::Enum type) {
  for (const auto& suffix : getVocabSuffixesForType(type)) {
    ad_utility::deleteFile(vocabBasename + suffix);
  }
}
}  // namespace

// _____________________________________________________________________________
TEST(IndexRebuilder, materializeEmptyLocalVocab) {
  auto type = ad_utility::VocabularyType::randomForIndexBuilding();
  ad_utility::testing::TestIndexConfig config{"<a> <c> <e> . <g> <i> <k> ."};
  config.vocabularyType = type;
  auto oldIndex = ad_utility::testing::makeTestIndex(
      "materializeEmptyLocalVocab", std::move(config));
  std::string vocabPrefix = gtestCurrentTestName();
  std::string vocabFileName = vocabPrefix + VOCAB_SUFFIX;
  absl::Cleanup removeVocabFiles{[&vocabFileName, &type] {
    deleteVocabFiles(vocabFileName, type.value());
  }};

  auto getId = ad_utility::testing::makeGetId(oldIndex);
  auto [insertionPositions, localVocabMapping] =
      materializeLocalVocab({}, oldIndex.getVocab(), vocabPrefix);
  EXPECT_THAT(insertionPositions, ::testing::ElementsAre());
  EXPECT_THAT(localVocabMapping, ::testing::UnorderedElementsAre());

  for (const auto& suffix : getVocabSuffixesForType(type.value())) {
    EXPECT_EQ(qlever::util::readBinaryFile("materializeEmptyLocalVocab"s +
                                           VOCAB_SUFFIX + suffix),
              qlever::util::readBinaryFile(vocabFileName + suffix));
  }
}

// _____________________________________________________________________________
TEST(IndexRebuilder, materializeLocalVocab) {
  auto type = ad_utility::VocabularyType::randomForIndexBuilding();
  ad_utility::testing::TestIndexConfig config{"<a> <c> <e> . <g> <i> <k> ."};
  config.vocabularyType = type;
  auto oldIndex = ad_utility::testing::makeTestIndex("materializeLocalVocab",
                                                     std::move(config));
  std::string vocabPrefix = gtestCurrentTestName();
  absl::Cleanup removeVocabFiles{[&vocabPrefix, &type] {
    deleteVocabFiles(vocabPrefix + VOCAB_SUFFIX, type.value());
  }};

  auto makeVocabEntry = [&oldIndex](std::string_view str) {
    return localVocabEntry(ad_utility::testing::iri(str),
                           oldIndex.getLocalVocabContext());
  };

  auto getId = ad_utility::testing::makeGetId(oldIndex);
  auto b = makeVocabEntry("<b>");
  auto c = getId("<c>");
  auto d = makeVocabEntry("<d>");
  auto e = getId("<e>");
  auto f = makeVocabEntry("<f>");
  auto g = getId("<g>");
  auto h = makeVocabEntry("<h>");
  auto j = makeVocabEntry("<j>");
  auto k = getId("<k>");
  auto l = makeVocabEntry("<l>");
  auto m = makeVocabEntry("<m>");
  LocalVocab localVocab = makeLocalVocab();
  auto add = [&localVocab](const LocalVocabEntry& entry) {
    return localVocab.getIndexAndAddIfNotContained(entry);
  };
  std::vector<LocalVocabIndex> entries{add(b), add(d), add(f), add(h),
                                       add(j), add(l), add(m)};

  auto [insertionPositions, localVocabMapping] =
      materializeLocalVocab(entries, oldIndex.getVocab(), vocabPrefix);
  EXPECT_THAT(
      insertionPositions,
      ::testing::ElementsAre(
          c.getVocabIndex(), e.getVocabIndex(), g.getVocabIndex(),
          Id::fromBits(h.positionInVocab().upperBound_.get()).getVocabIndex(),
          k.getVocabIndex(),
          Id::fromBits(l.positionInVocab().upperBound_.get()).getVocabIndex(),
          Id::fromBits(l.positionInVocab().upperBound_.get()).getVocabIndex()));
  auto toBits = [&localVocab](const LocalVocabEntry& entry) {
    return Id::makeFromLocalVocabIndex(
               localVocab.getIndexOrNullopt(entry).value())
        .getBits();
  };
  EXPECT_THAT(localVocabMapping,
              ::testing::UnorderedElementsAre(
                  std::make_pair(toBits(b),
                                 Id::makeFromVocabIndex(VocabIndex::make(1))),
                  std::make_pair(toBits(d),
                                 Id::makeFromVocabIndex(VocabIndex::make(3))),
                  std::make_pair(toBits(f),
                                 Id::makeFromVocabIndex(VocabIndex::make(5))),
                  std::make_pair(toBits(h),
                                 Id::makeFromVocabIndex(VocabIndex::make(7))),
                  std::make_pair(toBits(j),
                                 Id::makeFromVocabIndex(VocabIndex::make(13))),
                  std::make_pair(toBits(l),
                                 Id::makeFromVocabIndex(VocabIndex::make(15))),
                  std::make_pair(toBits(m), Id::makeFromVocabIndex(
                                                VocabIndex::make(16)))));

  Index::Vocab newVocab;
  newVocab.resetToType(type);
  newVocab.readFromFile(vocabPrefix + VOCAB_SUFFIX);

  EXPECT_EQ(newVocab[VocabIndex::make(0)], "<a>");
  EXPECT_EQ(newVocab[VocabIndex::make(1)], "<b>");
  EXPECT_EQ(newVocab[VocabIndex::make(2)], "<c>");
  EXPECT_EQ(newVocab[VocabIndex::make(3)], "<d>");
  EXPECT_EQ(newVocab[VocabIndex::make(4)], "<e>");
  EXPECT_EQ(newVocab[VocabIndex::make(5)], "<f>");
  EXPECT_EQ(newVocab[VocabIndex::make(6)], "<g>");
  EXPECT_EQ(newVocab[VocabIndex::make(7)], "<h>");
  EXPECT_EQ(newVocab[VocabIndex::make(8)], DEFAULT_GRAPH_IRI);
  EXPECT_EQ(newVocab[VocabIndex::make(9)], HAS_PATTERN_PREDICATE);
  EXPECT_EQ(newVocab[VocabIndex::make(10)], HAS_PREDICATE_PREDICATE);
  EXPECT_EQ(newVocab[VocabIndex::make(11)], QLEVER_INTERNAL_GRAPH_IRI);
  EXPECT_EQ(newVocab[VocabIndex::make(12)], "<i>");
  EXPECT_EQ(newVocab[VocabIndex::make(13)], "<j>");
  EXPECT_EQ(newVocab[VocabIndex::make(14)], "<k>");
  EXPECT_EQ(newVocab[VocabIndex::make(15)], "<l>");
  EXPECT_EQ(newVocab[VocabIndex::make(16)], "<m>");
}

// With more words than the progress batch size, the progress callback is
// called once per full batch plus once for the remainder, and the reported
// numbers add up to the total number of written words.
TEST(IndexRebuilder, materializeLocalVocabProgressBatches) {
  // Must match the reporting batch size in `mergeVocabs` in
  // `IndexRebuilder.cpp`.
  constexpr size_t batchSize = 65'536;
  constexpr size_t numEntries = batchSize + 1'000;

  auto type = ad_utility::VocabularyType::randomForIndexBuilding();
  ad_utility::testing::TestIndexConfig config{"<a> <c> <e> . <g> <i> <k> ."};
  config.vocabularyType = type;
  auto oldIndex = ad_utility::testing::makeTestIndex(
      gtestCurrentTestName() + "-index", std::move(config));
  std::string vocabPrefix = gtestCurrentTestName();
  absl::Cleanup removeVocabFiles{[&vocabPrefix, &type] {
    deleteVocabFiles(vocabPrefix + VOCAB_SUFFIX, type.value());
  }};

  // `materializeLocalVocab` takes pointers to the entries, which are stored in
  // a `LocalVocab`.
  LocalVocab localVocab = makeLocalVocab();
  std::vector<LocalVocabIndex> entries;
  for (size_t i = 0; i < numEntries; ++i) {
    entries.push_back(localVocab.getIndexAndAddIfNotContained(
        localVocabEntry(ad_utility::testing::iri(absl::StrFormat("<z%06d>", i)),
                        oldIndex.getLocalVocabContext())));
  }

  std::vector<size_t> reportedBatches;
  auto [insertionPositions, localVocabMapping] =
      materializeLocalVocab(entries, oldIndex.getVocab(), vocabPrefix,
                            [&reportedBatches](size_t numWords) {
                              reportedBatches.push_back(numWords);
                            });
  EXPECT_EQ(insertionPositions.size(), numEntries);
  EXPECT_EQ(localVocabMapping.size(), numEntries);
  ASSERT_GE(reportedBatches.size(), 2u);
  EXPECT_EQ(reportedBatches.front(), batchSize);
  EXPECT_EQ(std::accumulate(reportedBatches.begin(), reportedBatches.end(),
                            size_t{0}),
            oldIndex.getVocab().size() + numEntries);
}

// _____________________________________________________________________________
TEST(IndexRebuilder, flattenBlankNodeBlocks) {
  using OBE =
      ad_utility::BlankNodeManager::LocalBlankNodeManager::OwnedBlocksEntry;
  std::vector ownedBlocks{OBE{{}, {4, 42}}, OBE{{}, {7, 77}}};

  auto flatBlockIndices = flattenBlankNodeBlocks(ownedBlocks);
  EXPECT_THAT(flatBlockIndices, ::testing::ElementsAre(4, 7, 42, 77));
}

// _____________________________________________________________________________
TEST(IndexRebuilder, remapVocabId) {
  std::vector insertionPositionsA{VocabIndex::make(3), VocabIndex::make(5),
                                  VocabIndex::make(7)};

  EXPECT_EQ(remapVocabId(V(0), insertionPositionsA), V(0));
  EXPECT_EQ(remapVocabId(V(1), insertionPositionsA), V(1));
  EXPECT_EQ(remapVocabId(V(2), insertionPositionsA), V(2));
  EXPECT_EQ(remapVocabId(V(3), insertionPositionsA), V(4));
  EXPECT_EQ(remapVocabId(V(4), insertionPositionsA), V(5));
  EXPECT_EQ(remapVocabId(V(5), insertionPositionsA), V(7));
  EXPECT_EQ(remapVocabId(V(6), insertionPositionsA), V(8));
  EXPECT_EQ(remapVocabId(V(7), insertionPositionsA), V(10));
  EXPECT_EQ(remapVocabId(V(8), insertionPositionsA), V(11));

  std::vector insertionPositionsB{VocabIndex::make(0), VocabIndex::make(1)};
  EXPECT_EQ(remapVocabId(V(0), insertionPositionsB), V(1));
  EXPECT_EQ(remapVocabId(V(1), insertionPositionsB), V(3));
  EXPECT_EQ(remapVocabId(V(2), insertionPositionsB), V(4));
}

// _____________________________________________________________________________
// Same expected values as `remapVocabId`, but exercising the hinted overload.
// The hint is intentionally reused across all calls (the same way the
// production call site does it) and across non-monotone inputs to verify that
// it self-corrects.
TEST(IndexRebuilder, remapVocabIdHinted) {
  std::vector insertionPositionsA{VocabIndex::make(3), VocabIndex::make(5),
                                  VocabIndex::make(7)};

  size_t hint = 0;
  // Monotone forward sweep.
  EXPECT_EQ(remapVocabId(V(0), insertionPositionsA, hint), V(0));
  EXPECT_EQ(0, hint);
  EXPECT_EQ(remapVocabId(V(1), insertionPositionsA, hint), V(1));
  EXPECT_EQ(0, hint);
  EXPECT_EQ(remapVocabId(V(2), insertionPositionsA, hint), V(2));
  EXPECT_EQ(0, hint);
  EXPECT_EQ(remapVocabId(V(3), insertionPositionsA, hint), V(4));
  EXPECT_EQ(1, hint);
  EXPECT_EQ(remapVocabId(V(4), insertionPositionsA, hint), V(5));
  EXPECT_EQ(1, hint);
  EXPECT_EQ(remapVocabId(V(5), insertionPositionsA, hint), V(7));
  EXPECT_EQ(2, hint);
  EXPECT_EQ(remapVocabId(V(6), insertionPositionsA, hint), V(8));
  EXPECT_EQ(2, hint);
  EXPECT_EQ(remapVocabId(V(7), insertionPositionsA, hint), V(10));
  EXPECT_EQ(3, hint);
  EXPECT_EQ(remapVocabId(V(8), insertionPositionsA, hint), V(11));
  EXPECT_EQ(3, hint);

  // Backward jump (hint is now too high) - must self-correct.
  EXPECT_EQ(remapVocabId(V(2), insertionPositionsA, hint), V(2));
  EXPECT_EQ(0, hint);
  // Forward jump that lands several insertions later.
  EXPECT_EQ(remapVocabId(V(8), insertionPositionsA, hint), V(11));
  EXPECT_EQ(3, hint);
  // Repeated value (hint already correct).
  EXPECT_EQ(remapVocabId(V(8), insertionPositionsA, hint), V(11));
  EXPECT_EQ(3, hint);
  EXPECT_EQ(remapVocabId(V(8), insertionPositionsA, hint), V(11));
  EXPECT_EQ(3, hint);

  // Independent insertion-position vector with a fresh hint.
  std::vector insertionPositionsB{VocabIndex::make(0), VocabIndex::make(1)};
  size_t hintB = 0;
  EXPECT_EQ(remapVocabId(V(0), insertionPositionsB, hintB), V(1));
  EXPECT_EQ(1, hintB);
  EXPECT_EQ(remapVocabId(V(1), insertionPositionsB, hintB), V(3));
  EXPECT_EQ(2, hintB);
  EXPECT_EQ(remapVocabId(V(2), insertionPositionsB, hintB), V(4));
  EXPECT_EQ(2, hintB);

  // Empty insertion positions: every id is unchanged regardless of pattern.
  std::vector<VocabIndex> insertionPositionsEmpty;
  size_t hintE = 0;
  EXPECT_EQ(remapVocabId(V(0), insertionPositionsEmpty, hintE), V(0));
  EXPECT_EQ(0, hintE);
  EXPECT_EQ(remapVocabId(V(42), insertionPositionsEmpty, hintE), V(42));
  EXPECT_EQ(0, hintE);
  EXPECT_EQ(remapVocabId(V(7), insertionPositionsEmpty, hintE), V(7));
  EXPECT_EQ(0, hintE);
}

// Test that for a split vocabulary, `remapVocabId` (both overloads) shifts an
// `Id` only by the insertions into its own underlying vocabulary.
TEST(IndexRebuilder, remapVocabIdForSplitVocabulary) {
  // Two insertions into the first underlying vocabulary (before the words 1
  // and 4) and one into the second (before its word 1).
  uint64_t marker = PolymorphicVocabulary::splitVocabularyMarkerBitMask;
  std::vector insertionPositions{VocabIndex::make(1), VocabIndex::make(4),
                                 VocabIndex::make(marker | 1)};

  // The words of the first vocabulary are shifted as without a split.
  size_t hint = 0;
  EXPECT_EQ(remapVocabId(V(0), insertionPositions), V(0));
  EXPECT_EQ(remapVocabId(V(0), insertionPositions, hint), V(0));
  EXPECT_EQ(remapVocabId(V(5), insertionPositions), V(7));
  EXPECT_EQ(remapVocabId(V(5), insertionPositions, hint), V(7));

  // The words of the second vocabulary are only shifted by its one insertion.
  EXPECT_EQ(remapVocabId(V(marker | 0), insertionPositions), V(marker | 0));
  EXPECT_EQ(remapVocabId(V(marker | 0), insertionPositions, hint),
            V(marker | 0));
  EXPECT_EQ(remapVocabId(V(marker | 1), insertionPositions), V(marker | 2));
  EXPECT_EQ(remapVocabId(V(marker | 1), insertionPositions, hint),
            V(marker | 2));

  // The hinted overload is also correct when going back to the first
  // vocabulary.
  EXPECT_EQ(remapVocabId(V(2), insertionPositions, hint), V(3));

  // The numbers of insertions into the previous vocabularies can be computed
  // once, and the overload that takes them gives the same results.
  NumInsertionsIntoPreviousVocabularies numInsertionsBefore{insertionPositions};
  EXPECT_EQ(numInsertionsBefore(VocabIndex::make(5)), 0);
  EXPECT_EQ(numInsertionsBefore(VocabIndex::make(marker | 1)), 2);
  size_t otherHint = 0;
  for (uint64_t index : std::vector<uint64_t>{0, 5, marker, marker | 1, 2}) {
    EXPECT_EQ(remapVocabId(V(index), insertionPositions, otherHint,
                           numInsertionsBefore),
              remapVocabId(V(index), insertionPositions));
  }
}

// _____________________________________________________________________________
TEST(IndexRebuilder, remapBlankNodeId) {
  std::vector<uint64_t> blankNodeBlocks{4, 42, 77};
  auto s = ad_utility::BlankNodeManager::blockSize_;

  EXPECT_EQ(remapBlankNodeId(B(4 * s), blankNodeBlocks, 0), B(0));
  EXPECT_EQ(remapBlankNodeId(B(4 * s + 1), blankNodeBlocks, 0), B(1));
  EXPECT_EQ(remapBlankNodeId(B(42 * s), blankNodeBlocks, 0), B(s));
  EXPECT_EQ(remapBlankNodeId(B(42 * s + 1), blankNodeBlocks, 0), B(s + 1));
  EXPECT_EQ(remapBlankNodeId(B(77 * s), blankNodeBlocks, 0), B(2 * s));
  EXPECT_EQ(remapBlankNodeId(B(77 * s + 1), blankNodeBlocks, 0), B(2 * s + 1));

  EXPECT_EQ(remapBlankNodeId(B(4 * s), blankNodeBlocks, 100000), B(4 * s));
  EXPECT_EQ(remapBlankNodeId(B(4 * s + 1), blankNodeBlocks, 100000),
            B(4 * s + 1));
  EXPECT_EQ(remapBlankNodeId(B(42 * s), blankNodeBlocks, 100000), B(42 * s));
  EXPECT_EQ(remapBlankNodeId(B(42 * s + 1), blankNodeBlocks, 100000),
            B(42 * s + 1));
  EXPECT_EQ(remapBlankNodeId(B(77 * s), blankNodeBlocks, 100000), B(77 * s));
  EXPECT_EQ(remapBlankNodeId(B(77 * s + 1), blankNodeBlocks, 100000),
            B(77 * s + 1));

  uint64_t o = 1337;
  EXPECT_EQ(remapBlankNodeId(B(0), blankNodeBlocks, o), B(0));
  EXPECT_EQ(remapBlankNodeId(B(o - 1), blankNodeBlocks, o), B(o - 1));
  EXPECT_EQ(remapBlankNodeId(B(4 * s + o), blankNodeBlocks, o), B(0 + o));
  EXPECT_EQ(remapBlankNodeId(B(4 * s + 1 + o), blankNodeBlocks, o), B(1 + o));
  EXPECT_EQ(remapBlankNodeId(B(42 * s + o), blankNodeBlocks, o), B(s + o));
  EXPECT_EQ(remapBlankNodeId(B(42 * s + 1 + o), blankNodeBlocks, o),
            B(s + 1 + o));
  EXPECT_EQ(remapBlankNodeId(B(77 * s + o), blankNodeBlocks, o), B(2 * s + o));
  EXPECT_EQ(remapBlankNodeId(B(77 * s + 1 + o), blankNodeBlocks, o),
            B(2 * s + 1 + o));

  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    EXPECT_THROW(remapBlankNodeId(B(0), blankNodeBlocks, 0),
                 ad_utility::Exception);
    EXPECT_THROW(remapBlankNodeId(B(100000), blankNodeBlocks, 0),
                 ad_utility::Exception);
  }
}

// _____________________________________________________________________________
TEST(IndexRebuilder, readIndexAndRemap) {
  auto index = ad_utility::testing::makeTestIndex(
      "readIndexAndRemap", "<a> <b> <c> . <d> <e> _:f .");
  const auto& permutation =
      index.getImpl().getPermutation(Permutation::Enum::PSO);
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();

  auto g =
      toValueId(TripleComponent{ad_utility::triple_component::Iri::fromIriref(
                    DEFAULT_GRAPH_IRI)},
                index)
          .value();

  index.deltaTriplesManager().modify<void>(
      [&cancellationHandle, g, &index](DeltaTriples& deltaTriples) {
        LocalVocabEntry entry1 =
            iriLocalVocabEntry("<a2>", index.getLocalVocabContext());
        LocalVocabEntry entry2 =
            iriLocalVocabEntry("<d2>", index.getLocalVocabContext());
        auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
        auto a2 = getLocalVocabId(entry1);
        auto d2 = getLocalVocabId(entry2);
        deltaTriples.insertTriples(
            cancellationHandle,
            {IdTriple<0>{std::array{V(0), a2, Id::makeFromInt(1337), g}},
             IdTriple<0>{std::array{V(0), d2, B(1), g}}});
      });

  auto [state, vocabEntries, rawBlocks] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  auto blockMetadataRanges =
      permutation.getAugmentedMetadataForPermutation(*state);

  ql::ranges::sort(vocabEntries, {}, [](LocalVocabIndex entry) {
    return Id::makeFromLocalVocabIndex(entry);
  });

  ad_utility::HashMap<Id::T, Id> localVocabMapping{
      {Id::makeFromLocalVocabIndex(vocabEntries.at(0)).getBits(),
       Id::makeFromVocabIndex(VocabIndex::make(1))},
      {Id::makeFromLocalVocabIndex(vocabEntries.at(1)).getBits(),
       Id::makeFromVocabIndex(VocabIndex::make(5))}};

  std::vector<VocabIndex> insertionPositions{VocabIndex::make(1),
                                             VocabIndex::make(4)};
  std::vector<uint64_t> blankNodeBlocks{rawBlocks.at(0).blockIndices_.at(0)};
  uint64_t minBlankNodeIndex = 1;
  std::vector<ColumnIndex> additionalColumns{
      ADDITIONAL_COLUMN_GRAPH_ID, ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN,
      ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN};

  RemappingContext context{
      state,           localVocabMapping, insertionPositions,
      blankNodeBlocks, minBlankNodeIndex, cancellationHandle,
      executor()};
  auto range = context.readIndexAndRemap(permutation, blockMetadataRanges,
                                         additionalColumns);

  std::vector<IdTableStatic<0>> idTables = ::ranges::to<std::vector>(
      ql::views::transform(range, ad_utility::staticCast<IdTableStatic<0>&&>));

  auto U = Id::makeUndefined();
  auto patternId = Id::makeFromInt(std::numeric_limits<int32_t>::max());
  auto newG = remapVocabId(g, insertionPositions);

  ASSERT_EQ(idTables.size(), 1);
  EXPECT_EQ(idTables.at(0),
            makeIdTableFromVector(
                {{V(1), V(0), Id::makeFromInt(1337), newG, U, U},
                 {V(2), V(0), V(3), newG, Id::makeFromInt(0), patternId},
                 {V(5), V(0), B(1), newG, U, U},
                 {V(6), V(4), B(0), newG, Id::makeFromInt(1), patternId}}));
}

// _____________________________________________________________________________
TEST(IndexRebuilder, getNumColumns) {
  EXPECT_EQ(getNumColumns({}), 4);
  ql::span<const CompressedBlockMetadata> emptySpan;
  EXPECT_EQ(
      getNumColumns({ql::ranges::subrange{emptySpan.begin(), emptySpan.end()}}),
      4);
  using C = CompressedBlockMetadataNoBlockIndex;
  std::array metadata{
      CompressedBlockMetadata{
          C{std::optional{std::vector<C::OffsetAndCompressedSize>(4)}, 0,
            C::PermutedTriple{}, C::PermutedTriple{}, std::nullopt, false},
          0},
      CompressedBlockMetadata{
          C{std::optional{std::vector<C::OffsetAndCompressedSize>(6)}, 0,
            C::PermutedTriple{}, C::PermutedTriple{}, std::nullopt, false},
          0},
      CompressedBlockMetadata{C{std::nullopt, 0, C::PermutedTriple{},
                                C::PermutedTriple{}, std::nullopt, false},
                              0}};
  ql::span<const CompressedBlockMetadata> metaSpan{metadata};

  EXPECT_EQ(getNumColumns(
                {ql::ranges::subrange{metaSpan.begin(), metaSpan.begin() + 1}}),
            4);
  EXPECT_EQ(getNumColumns({ql::ranges::subrange{metaSpan.begin() + 1,
                                                metaSpan.begin() + 2}}),
            6);
  EXPECT_EQ(getNumColumns({ql::ranges::subrange{metaSpan.begin() + 2,
                                                metaSpan.begin() + 3}}),
            4);
  EXPECT_EQ(getNumColumns({ql::ranges::subrange{metaSpan.begin() + 1,
                                                metaSpan.begin() + 3}}),
            6);
  EXPECT_EQ(
      getNumColumns(
          {ql::ranges::subrange{emptySpan.begin(), emptySpan.end()},
           ql::ranges::subrange{metaSpan.begin() + 1, metaSpan.begin() + 2}}),
      4);
}

// _____________________________________________________________________________
TEST(IndexRebuilder, getNumberOfColumnsAndAdditionalColumns) {
  using C = CompressedBlockMetadataNoBlockIndex;
  CompressedBlockMetadata metadata{
      C{std::optional{std::vector<C::OffsetAndCompressedSize>(6)}, 0,
        C::PermutedTriple{}, C::PermutedTriple{}, std::nullopt, false},
      0};

  ql::span<const CompressedBlockMetadata> metaSpan{&metadata, 1};

  auto result = getNumberOfColumnsAndAdditionalColumns({});
  EXPECT_EQ(result.first, 4);
  EXPECT_EQ(result.second,
            (std::vector<ColumnIndex>{ADDITIONAL_COLUMN_GRAPH_ID}));

  result = getNumberOfColumnsAndAdditionalColumns(
      {ql::ranges::subrange{metaSpan.begin(), metaSpan.end()}});
  EXPECT_EQ(result.first, 6);
  EXPECT_EQ(result.second,
            (std::vector<ColumnIndex>{ADDITIONAL_COLUMN_GRAPH_ID,
                                      ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN,
                                      ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN}));
}

// _____________________________________________________________________________
TEST(IndexRebuilder, createPermutationWriterTask) {
  auto* qec = ad_utility::testing::getQec("<a> <b> <c> . <d> <e> _:f .");
  const auto& index = qec->getIndex();
  IndexImpl newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  std::string prefix = gtestCurrentTestName();
  std::array<std::string_view, 4> suffixes{".index.pos", ".index.pos.meta",
                                           ".index.pso", ".index.pso.meta"};
  newIndex.setOnDiskBase(prefix);
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  auto state =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  ad_utility::HashMap<Id::T, Id> localVocabMapping;
  std::vector<VocabIndex> insertionPositions;
  std::vector<uint64_t> blankNodeBlocks;
  RemappingContext context{
      state, localVocabMapping,  insertionPositions, blankNodeBlocks,
      1,     cancellationHandle, executor()};
  auto task = createPermutationWriterTask(
      newIndex, index.getImpl().getPermutation(Permutation::Enum::PSO),
      index.getImpl().getPermutation(Permutation::Enum::POS), false, context);

  // Assert nothing has happened yet
  for (std::string_view suffix : suffixes) {
    EXPECT_FALSE(ql::filesystem::exists(prefix + suffix))
        << "File " << prefix + suffix
        << " should not exist before the task is executed.";
  }

  absl::Cleanup removePermutationFiles{[&prefix, &suffixes] {
    for (std::string_view suffix : suffixes) {
      ad_utility::deleteFile(prefix + suffix);
    }
  }};

  namespace net = boost::asio;
  net::thread_pool threadPool{1};

  net::co_spawn(threadPool, std::move(task), net::detached);
  threadPool.join();
  for (std::string_view suffix : suffixes) {
    EXPECT_TRUE(ql::filesystem::exists(prefix + suffix));
    EXPECT_EQ(qlever::util::readBinaryFile(index.getOnDiskBase() + suffix),
              qlever::util::readBinaryFile(prefix + suffix));
  }
}

// _____________________________________________________________________________
TEST(IndexRebuilder, materializeToIndex) {
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  std::string baseFolder = gtestCurrentTestName();
  std::string newIndexName = baseFolder + "/index";
  std::string logFile = newIndexName + ".log";

  for (auto [usePatterns, loadAllPermutations] :
       {std::pair{false, false}, std::pair{false, true},
        std::pair{true, true}}) {
    // Also exercise the fully sequential processing of the permutation pairs
    // (`rebuild-max-concurrent-permutation-pairs = 1`) and the limits of the
    // threads of the whole rebuild (`rebuild-index-max-num-threads`); the
    // result must be the same as with the defaults (0 = no limit). In
    // particular, a limit of 1 with all pairs in parallel lets all the scans
    // and writers of the rebuild share a single thread, which must not
    // deadlock.
    for (auto [maxConcurrentPairs, maxNumThreads] :
         {std::pair<size_t, size_t>{0, 0}, std::pair<size_t, size_t>{1, 0},
          std::pair<size_t, size_t>{0, 1}, std::pair<size_t, size_t>{0, 2}}) {
      auto cleanupMaxPairs = setRuntimeParameterForTest<
          &RuntimeParameters::rebuildMaxConcurrentPermutationPairs_>(
          maxConcurrentPairs);
      auto cleanupMaxNumThreads = setRuntimeParameterForTest<
          &RuntimeParameters::rebuildIndexMaxNumThreads_>(maxNumThreads);
      ad_utility::testing::TestIndexConfig config;
      config.turtleInput = "<a> <b> <c> . <d> <e> _:f .";
      config.loadAllPermutations = loadAllPermutations;
      config.usePatterns = usePatterns;
      auto index = ad_utility::testing::makeTestIndex("materializeToIndex",
                                                      std::move(config));
      index.deltaTriplesManager().modify<void>([&cancellationHandle, &index](
                                                   DeltaTriples& deltaTriples) {
        auto g =
            toValueId(
                TripleComponent{ad_utility::triple_component::Iri::fromIriref(
                    DEFAULT_GRAPH_IRI)},
                index)
                .value();
        deltaTriples.insertTriples(
            cancellationHandle, {IdTriple<0>{std::array{V(2), V(1), V(0), g}},
                                 IdTriple<0>{std::array{B(1), B(2), B(3), g}}});
        // Also insert `<a> <b> <c>` with the subject given as the local-vocab
        // spelling of `<a>`, as an update with `BIND(IRI(...))` would produce
        // it. The `Id` must be normalized to the `VocabIndex` `Id` of `<a>`,
        // otherwise the rebuild below fails on the assertion in
        // `materializeLocalVocab` (regression test for issue #3172). The
        // triple already exists in the index, so the expected counts below
        // are unchanged.
        LocalVocab outsideVocab = makeLocalVocab();
        Id localA = Id::makeFromLocalVocabIndex(
            outsideVocab.getIndexAndAddIfNotContained(
                iriLocalVocabEntry("<a>", index.getLocalVocabContext())));
        deltaTriples.insertTriples(
            cancellationHandle,
            {IdTriple<0>{std::array{localA, V(1), V(2), g}}});
      });

      auto [state, vocab, blankNodes] =
          index.deltaTriplesManager()
              .getCurrentLocatedTriplesSharedStateWithVocab();

      ql::filesystem::create_directory(baseFolder);
      absl::Cleanup removeIndexFiles{
          [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};

      auto sourceDate = index.getImpl().dateOfIndexBuild();

      qlever::materializeToIndex(index.getImpl(), newIndexName, state, vocab,
                                 blankNodes, cancellationHandle, executor(),
                                 logFile);
      EXPECT_TRUE(ql::filesystem::exists(logFile));

      // Each phase writes its header (which says what is being processed,
      // depending on which permutations the index has) and at least its final
      // progress line (with a percentage and an average speed) to the rebuild's
      // log file.
      {
        auto logContent = qlever::util::readBinaryFile<std::string>(logFile);
        using ::testing::HasSubstr;
        EXPECT_THAT(logContent, HasSubstr("Writing new vocabulary (merging "
                                          "existing and new words) ..."));
        EXPECT_THAT(
            logContent,
            HasSubstr(loadAllPermutations
                          ? "Recomputing statistics (from 4 permutations, 3 "
                            "normal and 1 internal) ..."
                          : "Recomputing statistics (from 2 permutations, 1 "
                            "normal and 1 internal) ..."));
        EXPECT_THAT(logContent,
                    HasSubstr(loadAllPermutations
                                  ? "Writing new index (8 permutations, 6 "
                                    "normal and 2 internal) ..."
                                  : "Writing new index (4 permutations, 2 "
                                    "normal and 2 internal) ..."));
        EXPECT_THAT(logContent, HasSubstr("Words written: "));
        EXPECT_THAT(logContent, HasSubstr("Triples counted: "));
        EXPECT_THAT(logContent, HasSubstr("Triples written: "));
        EXPECT_THAT(logContent, HasSubstr("(100.0%)"));
        EXPECT_THAT(logContent, HasSubstr("[average speed "));
      }

      IndexImpl newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
      newIndex.usePatterns() = usePatterns;
      newIndex.createFromOnDiskIndex(newIndexName, false);
      EXPECT_EQ(newIndex.hasAllPermutations(), loadAllPermutations);

      // The rebuilt index gets its own, more recent build date. Both dates are
      // recorded with second resolution, so the rebuild may happen within the
      // same second as the original build; hence we only assert "not older".
      auto parseDate = [](const std::string& date) {
        absl::Time result;
        std::string error;
        EXPECT_TRUE(absl::ParseTime(DATE_OF_INDEX_BUILD_FORMAT, date,
                                    absl::UTCTimeZone(), &result, &error))
            << error;
        return result;
      };
      EXPECT_GE(parseDate(newIndex.dateOfIndexBuild()), parseDate(sourceDate));

      EXPECT_EQ(newIndex.getBlankNodeManager()->minIndex_,
                index.getBlankNodeManager()->minIndex_ +
                    ad_utility::BlankNodeManager::blockSize_);
      EXPECT_EQ(newIndex.numTriples().normal, 4);
      EXPECT_EQ(newIndex.numTriples().internal, usePatterns ? 2 : 0);
      EXPECT_EQ(newIndex.numDistinctPredicates().normal, 3);
      EXPECT_EQ(newIndex.numDistinctPredicates().internal, usePatterns ? 1 : 0);
      if (newIndex.hasAllPermutations()) {
        EXPECT_EQ(newIndex.numDistinctSubjects().value().normal, 4);
        EXPECT_EQ(newIndex.numDistinctSubjects().value().internal, 0);
        EXPECT_EQ(newIndex.numDistinctObjects().value().normal, 4);
        EXPECT_EQ(newIndex.numDistinctObjects().value().internal, 0);
      }
      // The patterns are copied from the old index, and so are their
      // statistics.
      if (usePatterns) {
        const auto& oldImpl = index.getImpl();
        EXPECT_EQ(newIndex.getNumDistinctSubjectPredicatePairs(),
                  oldImpl.getNumDistinctSubjectPredicatePairs());
        EXPECT_EQ(newIndex.getAvgNumDistinctPredicatesPerSubject(),
                  oldImpl.getAvgNumDistinctPredicatesPerSubject());
        EXPECT_EQ(newIndex.getAvgNumDistinctSubjectsPerPredicate(),
                  oldImpl.getAvgNumDistinctSubjectsPerPredicate());
        EXPECT_EQ(newIndex.getNumDistinctSubjectPredicatePairs(), 2);
      }
    }
  }
}

// Rebuild an index of which only the `expectedPermutations` are loaded, in
// particular permutations without their twin (see
// `createSinglePermutationWriterTask`). The rebuilt index must have exactly the
// loaded permutations with the same contents (including the delta triples) and
// multiplicities as an index that is built from scratch. The `suffix` makes
// the names of the index files unique.
void testMaterializeToIndexWithSomePermutations(
    const std::vector<Permutation::Enum>& expectedPermutations,
    std::string_view suffix) {
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  std::string indexName = absl::StrCat(gtestCurrentTestName(), suffix);
  std::string baseFolder = absl::StrCat(indexName, "-new");
  std::string newIndexName = baseFolder + "/index";
  const std::string originalTriples =
      "<a> <b> <c> . <a> <b> <d> . <a> <e> <c> . <d> <e> <a> . ";
  const std::string insertedTriples = "<c> <b> <a> . <a> <b> <a> . ";
  auto makeIndex = [](std::string name, std::string turtle) {
    ad_utility::testing::TestIndexConfig config{std::move(turtle)};
    config.usePatterns = false;
    return ad_utility::testing::makeTestIndex(name, std::move(config));
  };
  // Build an index with all six permutations, but only load some of them.
  makeIndex(indexName, originalTriples);
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.usePatterns() = false;
  index.permutationsToBuildOrLoad() = expectedPermutations;
  index.createFromOnDiskIndex(indexName, false);
  // An index that is built from scratch from all the triples, for reference.
  auto reference = makeIndex(absl::StrCat(indexName, "-ref"),
                             originalTriples + insertedTriples);
  ASSERT_THAT(::ranges::to_vector(index.loadedPermutations()),
              ::testing::ElementsAreArray(expectedPermutations));

  index.deltaTriplesManager().modify<void>(
      [&cancellationHandle, &index](DeltaTriples& deltaTriples) {
        auto id = ad_utility::testing::makeGetId(index);
        auto g = id(std::string{DEFAULT_GRAPH_IRI});
        deltaTriples.insertTriples(
            cancellationHandle,
            {IdTriple<0>{std::array{id("<a>"), id("<b>"), id("<a>"), g}},
             IdTriple<0>{std::array{id("<c>"), id("<b>"), id("<a>"), g}}});
      });
  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();

  ql::filesystem::create_directory(baseFolder);
  absl::Cleanup removeIndexFiles{
      [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};
  qlever::materializeToIndex(index.getImpl(), newIndexName, state, vocab,
                             blankNodes, cancellationHandle, executor(),
                             newIndexName + ".log");

  IndexImpl newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  newIndex.createFromOnDiskIndex(newIndexName, false);
  EXPECT_THAT(::ranges::to_vector(newIndex.loadedPermutations()),
              ::testing::ElementsAreArray(expectedPermutations));
  // The permutations that were not loaded do not exist.
  for (auto permutation : Permutation::PERMUTATIONS_WITHOUT_GRAPH) {
    if (ad_utility::contains(expectedPermutations, permutation)) {
      continue;
    }
    for (const auto& file : Permutation::fileNames(permutation, newIndexName)) {
      EXPECT_FALSE(ql::filesystem::exists(file)) << file;
    }
  }
  // No temporary file of the twins (whose names all start with the name of the
  // file of the permutation, followed by `.twin`) is left over.
  for (const auto& entry : ql::filesystem::directory_iterator(baseFolder)) {
    EXPECT_THAT(entry.path().filename().string(),
                ::testing::Not(::testing::HasSubstr(".twin")));
  }
  EXPECT_EQ(newIndex.numTriples().normal, 6);
  EXPECT_EQ(newIndex.numDistinctSubjects().value().normal, 3);
  EXPECT_EQ(newIndex.numDistinctObjects().value().normal, 3);

  // Compare the contents and the metadata of the relations of each
  // permutation with those of the `reference`. The vocabularies are the same,
  // so are the IDs.
  const auto& referenceImpl = reference.getImpl();
  auto emptyState =
      newIndex.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  auto referenceState =
      reference.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  for (auto permutation : expectedPermutations) {
    SCOPED_TRACE(Permutation::toString(permutation));
    const auto& referencePermutation =
        referenceImpl.getPermutation(permutation);
    const auto& newPermutation = newIndex.getPermutation(permutation);
    ScanSpecification fullScan{std::nullopt, std::nullopt, std::nullopt};
    auto expected = referencePermutation.scan(
        referencePermutation.getScanSpecAndBlocks(fullScan, *referenceState),
        {}, cancellationHandle, *referenceState, executor());
    auto actual = newPermutation.scan(
        newPermutation.getScanSpecAndBlocks(fullScan, *emptyState), {},
        cancellationHandle, *emptyState, executor());
    EXPECT_EQ(actual, expected);
    for (Id col0 : expected.getColumn(0)) {
      auto expectedMetadata =
          referencePermutation.getMetadata(col0, *referenceState);
      auto actualMetadata = newPermutation.getMetadata(col0, *emptyState);
      ASSERT_TRUE(expectedMetadata.has_value());
      ASSERT_TRUE(actualMetadata.has_value());
      EXPECT_EQ(actualMetadata->numRows_, expectedMetadata->numRows_);
      EXPECT_EQ(actualMetadata->getCol1Multiplicity(),
                expectedMetadata->getCol1Multiplicity());
      EXPECT_EQ(actualMetadata->getCol2Multiplicity(),
                expectedMetadata->getCol2Multiplicity());
    }
  }
}

// Test `materializeToIndex` for an index of which only some of the
// permutations are loaded. The single permutations are the second (SOP, OSP)
// or the first (SPO, OPS) of their pair of twins in `Permutation::TWIN_PAIRS`.
TEST(IndexRebuilder, materializeToIndexWithSomePermutations) {
  testMaterializeToIndexWithSomePermutations(
      {Permutation::PSO, Permutation::POS, Permutation::SOP, Permutation::OSP},
      "-sop-osp");
  testMaterializeToIndexWithSomePermutations(
      {Permutation::PSO, Permutation::POS, Permutation::SPO, Permutation::OPS},
      "-spo-ops");

  // All the scans and writers share a single thread, which must not deadlock.
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::rebuildIndexMaxNumThreads_>(1);
  testMaterializeToIndexWithSomePermutations(
      {Permutation::PSO, Permutation::POS, Permutation::SPO, Permutation::OSP},
      "-spo-osp-one-thread");
}

// _____________________________________________________________________________
TEST(IndexRebuilder, materializeToIndexWithZeroMemorySourceIndex) {
  // Build a regular source index (with the default, unlimited allocator), but
  // then load it with an allocator that has zero available memory. Rebuilding
  // such an index should still succeed, because the rebuild streams the data
  // and does not rely on the source index's allocator.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  std::string sourceIndexName = gtestCurrentTestName();
  std::string baseFolder = absl::StrCat(sourceIndexName, "-new");
  std::string newIndexName = baseFolder + "/index";
  std::string logFile = newIndexName + ".log";

  // Build the on-disk source index using the default unlimited allocator.
  ad_utility::testing::makeTestIndex(sourceIndexName,
                                     "<a> <b> <c> . <d> <e> _:f .");

  // Load the source index with a zero-memory allocator.
  Index index{ad_utility::makeAllocatorWithLimit<Id>(0_B)};
  index.createFromOnDiskIndex(sourceIndexName, false);

  index.deltaTriplesManager().modify<void>([&cancellationHandle, &index](
                                               DeltaTriples& deltaTriples) {
    auto g =
        toValueId(TripleComponent{ad_utility::triple_component::Iri::fromIriref(
                      DEFAULT_GRAPH_IRI)},
                  index)
            .value();
    deltaTriples.insertTriples(
        cancellationHandle,
        {IdTriple<0>{std::array{Id::makeFromInt(1), Id::makeFromInt(2),
                                Id::makeFromInt(3), g}}});
  });

  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();

  ql::filesystem::create_directory(baseFolder);
  absl::Cleanup removeIndexFiles{
      [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};

  EXPECT_NO_THROW(qlever::materializeToIndex(
      index.getImpl(), newIndexName, state, vocab, blankNodes,
      cancellationHandle, executor(), logFile));

  IndexImpl newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  newIndex.createFromOnDiskIndex(newIndexName, false);
  EXPECT_EQ(newIndex.numTriples().normal, 3);
}

// Test that rebuilding an index in the previous format (whose configuration has
// no entry for the encoding of the geo points) gives an index in the current
// format that keeps the `LatMajor` encoding of its points.
TEST(IndexRebuilder, materializeToIndexKeepsGeoPointEncoding) {
  absl::Cleanup restoreEncoding{
      [encoding = GeoPoint::encoding()] { GeoPoint::setEncoding(encoding); }};

  // The names of the index and of the rebuilt index.
  std::string sourceIndexName = gtestCurrentTestName();
  std::string baseFolder = absl::StrCat(sourceIndexName, "-new");
  std::string newIndexName = baseFolder + "/index";

  // An index with one point in the previous format.
  ad_utility::testing::TestIndexConfig config{
      "<a> <b> \"POINT(7.8 48.0)\"^^"
      "<http://www.opengis.net/ont/geosparql#wktLiteral> ."};
  config.geoPointEncoding = ad_utility::GeoPointEncoding::LatMajor;
  ad_utility::testing::makeTestIndex(sourceIndexName, std::move(config));
  nlohmann::json configuration;
  ad_utility::makeIfstream(sourceIndexName + CONFIGURATION_FILE) >>
      configuration;
  configuration.erase("geo-point-encoding");
  configuration["index-format-version"] =
      qlever::indexFormatVersionWithLatMajorGeoPoints;
  ad_utility::makeOfstream(sourceIndexName + CONFIGURATION_FILE)
      << configuration;

  // Load it, insert a second point, and rebuild it.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  GeoPoint::setEncoding(GeoPointEncodingEnum::ZOrder);
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.createFromOnDiskIndex(sourceIndexName, false);
  index.deltaTriplesManager().modify<void>([&cancellationHandle, &index](
                                               DeltaTriples& deltaTriples) {
    auto g =
        toValueId(TripleComponent{ad_utility::triple_component::Iri::fromIriref(
                      DEFAULT_GRAPH_IRI)},
                  index)
            .value();
    deltaTriples.insertTriples(
        cancellationHandle,
        {IdTriple<0>{std::array{Id::makeFromInt(1), Id::makeFromInt(2),
                                Id::makeFromGeoPoint(GeoPoint{-33.9, 18.4}),
                                g}}});
  });
  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  ql::filesystem::create_directory(baseFolder);
  absl::Cleanup removeIndexFiles{
      [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};
  qlever::materializeToIndex(index.getImpl(), newIndexName, state, vocab,
                             blankNodes, cancellationHandle, executor(),
                             newIndexName + ".log");

  // The rebuilt index is in the current format with the entry `lat-major`, and
  // both points are decoded correctly (the only objects are the two points, so
  // `OSP` begins with the southern and ends with the northern one).
  GeoPoint::setEncoding(GeoPointEncodingEnum::ZOrder);
  IndexImpl newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  newIndex.createFromOnDiskIndex(newIndexName, false);
  ad_utility::makeIfstream(newIndexName + CONFIGURATION_FILE) >> configuration;
  EXPECT_EQ(
      configuration["index-format-version"].get<qlever::IndexFormatVersion>(),
      qlever::indexFormatVersion);
  EXPECT_EQ(configuration["geo-point-encoding"], "lat-major");
  const auto& blocks =
      newIndex.getPermutation(Permutation::OSP).metaData().blockData();
  GeoPoint south = blocks.front().firstTriple_.col0Id_.getGeoPoint();
  GeoPoint north = blocks.back().lastTriple_.col0Id_.getGeoPoint();
  EXPECT_NEAR(south.getLat(), -33.9, 1e-6);
  EXPECT_NEAR(south.getLng(), 18.4, 1e-6);
  EXPECT_NEAR(north.getLat(), 48.0, 1e-6);
  EXPECT_NEAR(north.getLng(), 7.8, 1e-6);
}

// Test that rebuilding an index with a split vocabulary keeps the geometries of
// the old index intact when new geometries and new other words were inserted
// (regression test for issue #4178).
TEST(IndexRebuilder, materializeToIndexWithSplitVocabulary) {
  // The names of the index and of the rebuilt index.
  std::string sourceIndexName = gtestCurrentTestName();
  std::string baseFolder = absl::StrCat(sourceIndexName, "-new");
  std::string newIndexName = baseFolder + "/index";

  // An index with two geometries that are stored in the vocabulary (unlike
  // points, which are encoded directly in the `Id`).
  auto wkt = [](std::string_view coordinates) {
    return absl::StrCat(
        "\"LINESTRING(", coordinates,
        ")\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
  };
  ad_utility::testing::TestIndexConfig config{absl::StrCat(
      "<s1> <p> ", wkt("1 1,1 0"), " . <s3> <p> ", wkt("3 3,3 0"), " .")};
  config.vocabularyType = ad_utility::VocabularyType{
      ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit};
  auto index =
      ad_utility::testing::makeTestIndex(sourceIndexName, std::move(config));

  // Insert a triple with a new subject and a new geometry that lies between
  // the two others, and rebuild the index.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  LocalVocab localVocab = makeLocalVocab();
  auto toLocalId = [&localVocab, &index](std::string word) {
    return Id::makeFromLocalVocabIndex(localVocab.getIndexAndAddIfNotContained(
        ad_utility::testing::localVocabEntryFromStringRepresentation(
            std::move(word), index.getLocalVocabContext())));
  };
  auto toId = [&index](std::string_view iriref) {
    return toValueId(
               TripleComponent{
                   ad_utility::triple_component::Iri::fromIriref(iriref)},
               index)
        .value();
  };
  index.deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    deltaTriples.insertTriples(
        cancellationHandle,
        {IdTriple<0>{std::array{toLocalId("<s0>"), toId("<p>"),
                                toLocalId(wkt("2 2,2 0")),
                                toId(DEFAULT_GRAPH_IRI)}}});
  });
  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  ql::filesystem::create_directory(baseFolder);
  absl::Cleanup removeIndexFiles{
      [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};
  qlever::materializeToIndex(index.getImpl(), newIndexName, state, vocab,
                             blankNodes, cancellationHandle, executor(),
                             newIndexName + ".log");

  // The objects of the rebuilt index are the three geometries in their order
  // (the first and the last one are those of the old index).
  IndexImpl newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  newIndex.createFromOnDiskIndex(newIndexName, false);
  const auto& blocks =
      newIndex.getPermutation(Permutation::OSP).metaData().blockData();
  auto toString = [&newIndex](Id id) {
    return std::string{newIndex.indexToString(id.getVocabIndex())};
  };
  EXPECT_EQ(toString(blocks.front().firstTriple_.col0Id_), wkt("1 1,1 0"));
  EXPECT_EQ(toString(blocks.back().lastTriple_.col0Id_), wkt("3 3,3 0"));
  EXPECT_EQ(newIndex.numTriples().normal, 3);
}

// Test that rebuilding an index with a geometry store gives an index with a
// geometry store.
TEST(IndexRebuilder, materializeToIndexKeepsGeometryStore) {
  // The names of the index and of the rebuilt index.
  std::string sourceIndexName = gtestCurrentTestName();
  std::string baseFolder = absl::StrCat(sourceIndexName, "-new");
  std::string newIndexName = baseFolder + "/index";

  // An index with a polygon in its geo vocabulary and its geometry store.
  std::string polygon =
      "\"POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))\"^^"
      "<http://www.opengis.net/ont/geosparql#wktLiteral>";
  ad_utility::testing::TestIndexConfig config{
      absl::StrCat("<a> <b> ", polygon, " .")};
  config.vocabularyType = ad_utility::VocabularyType::OnDiskCompressedGeoSplit;
  config.buildGeometryStore = true;
  ad_utility::testing::makeTestIndex(sourceIndexName, std::move(config));

  // Load it and rebuild it.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.createFromOnDiskIndex(sourceIndexName, false);
  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  ql::filesystem::create_directory(baseFolder);
  absl::Cleanup removeIndexFiles{
      [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};
  qlever::materializeToIndex(index.getImpl(), newIndexName, state, vocab,
                             blankNodes, cancellationHandle, executor(),
                             newIndexName + ".log");

  // The polygon has an ID in the geometry store of the rebuilt index.
  Index newIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  newIndex.createFromOnDiskIndex(newIndexName, false);
  VocabIndex polygonIndex;
  ASSERT_TRUE(newIndex.getVocab().getId(polygon, &polygonIndex));
  auto info = newIndex.getVocab().getGeoInfo(polygonIndex);
  ASSERT_TRUE(info.has_value());
  EXPECT_TRUE(info->getGeometryStoreId().has_value());
}

// _____________________________________________________________________________
TEST(IndexRebuilder, materializeToIndexNoLogFileName) {
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();

  auto qec = ad_utility::testing::getQec();
  const auto& index = qec->getIndex();

  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();

  EXPECT_THROW(qlever::materializeToIndex(index.getImpl(), "nexIndex", state,
                                          vocab, blankNodes, cancellationHandle,
                                          executor(), ""),
               ad_utility::Exception);
}

// Test that with a geo cell grid, the index of a WKT literal only grows by the
// number of WKT literals that are inserted before it, and that its grid cell
// in the bits above the position stays as it is (see
// `remapVocabIdForSplitVocabulary` for the case without a grid). The end-to-end
// test for the rebuild of such an index is
// `LibQlever.rebuildIndexWithGeoVocabulary`.
TEST(IndexRebuilder, remapVocabIdWithGeoCellGrid) {
  // The marker bit of an index says to which of the two underlying
  // vocabularies the word belongs.
  constexpr uint64_t mask = PolymorphicVocabulary::splitVocabularyMarkerBitMask;
  auto I = [](uint64_t index) { return VocabIndex::make(index); };
  // The indices of the second vocabulary additionally have a cell in the bits
  // from 20 on.
  auto G = [](uint64_t cell, uint64_t position) {
    return mask | (cell << 20) | position;
  };

  // Check both variants of `remapVocabId`, the hinted one with every possible
  // value for the hint.
  auto expectRemap = [](const InsertionPositions& insertionPositions,
                        uint64_t oldIndex, uint64_t newIndex,
                        ad_utility::source_location location =
                            AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);
    EXPECT_EQ(remapVocabId(V(oldIndex), insertionPositions), V(newIndex));
    for (size_t i = 0; i <= insertionPositions.size(); ++i) {
      size_t hint = i;
      EXPECT_EQ(remapVocabId(V(oldIndex), insertionPositions, hint),
                V(newIndex));
    }
  };

  // Three new words in the first vocabulary (two of them after its last word,
  // which has the index 9) and four in the second: one before the first word,
  // two before the word at position 2 (which is the first word of cell 7, the
  // new words can be in any cell from 3 to 7), and one after the last word.
  InsertionPositions both{I(3),       I(10),      I(10),     I(G(3, 0)),
                          I(G(7, 2)), I(G(7, 2)), I(G(9, 5))};
  expectRemap(both, 0, 0);
  expectRemap(both, 2, 2);
  expectRemap(both, 3, 4);
  expectRemap(both, 9, 10);
  expectRemap(both, G(3, 0), G(3, 1));
  expectRemap(both, G(3, 1), G(3, 2));
  expectRemap(both, G(7, 2), G(7, 5));
  expectRemap(both, G(7, 3), G(7, 6));
  expectRemap(both, G(8, 4), G(8, 7));

  // New words only in the first vocabulary leave the second one unchanged.
  InsertionPositions onlyFirst{I(0), I(3)};
  expectRemap(onlyFirst, 0, 1);
  expectRemap(onlyFirst, 3, 5);
  expectRemap(onlyFirst, G(0, 0), G(0, 0));
  expectRemap(onlyFirst, G(7, 3), G(7, 3));

  // New words only in the second vocabulary leave the first one unchanged.
  InsertionPositions onlySecond{I(G(3, 1)), I(G(8, 4))};
  expectRemap(onlySecond, 0, 0);
  expectRemap(onlySecond, 9, 9);
  expectRemap(onlySecond, G(3, 0), G(3, 0));
  expectRemap(onlySecond, G(3, 1), G(3, 2));
  expectRemap(onlySecond, G(8, 4), G(8, 6));

  // No new words at all.
  InsertionPositions none;
  expectRemap(none, 5, 5);
  expectRemap(none, G(7, 3), G(7, 3));
}

namespace {
// Return the directories in the current directory whose name starts with
// `prefix`.
std::vector<ql::filesystem::path> dirsWithPrefix(std::string_view prefix) {
  return qlever::util::directoriesWithPrefix(".", prefix);
}

// Remove all directories in the current directory whose name starts with
// `prefix` (e.g. the `previous.*` directories created by the rebuild-index
// tests below).
void cleanDirsWithPrefix(std::string_view prefix) {
  AD_CONTRACT_CHECK(!prefix.empty(),
                    "This function is not meant to delete all directories in "
                    "the current directory. Please specify a prefix.");
  for (const auto& dir : dirsWithPrefix(prefix)) {
    ql::filesystem::remove_all(dir);
  }
}
}  // namespace

// _____________________________________________________________________________
// All of the server-integration tests below are compiled out under
// Emscripten: the `server` library they need is not built there (see the
// include of `engine/Server.h` above), and the tests hang under Emscripten
// anyway (threaded server integration).
#ifndef __EMSCRIPTEN__
TEST(IndexRebuilder, serverIntegration) {
  namespace fs = ql::filesystem;
  // The rebuilds below use the default names for the temporary directory and
  // for the directory the old index is moved to, and the checks below inspect
  // all directories with a given prefix. Use a fresh working directory, so that
  // neither can collide with the directories of another test. It is declared
  // first, so that it is restored and removed last, i.e. after the `server` and
  // the `threadPool` below have been destroyed.
  auto cleanup = ad_utility::testing::useFreshWorkingDirectory();
  namespace net = boost::asio;
  net::thread_pool threadPool{1};

  std::string indexName = "IndexRebuilder_serverIntegration";
  ad_utility::testing::makeTestIndex(indexName, "<a> <b> <c> .");

  qlever::EngineConfig config;
  config.baseName_ = indexName;
  // Keep all previous index directories; the checks below expect one
  // directory per rebuild. The cleanup policy itself is tested by
  // `serverIntegrationKeepPreviousIndexDirs` below.
  config.keepPreviousIndexDirs_ = qlever::KeepPreviousIndexDirs::All;
  constexpr std::string_view accessToken = "accessToken";
  // Assigns the IDs for the `index_rebuild_id` column of the resource-usage
  // log. The test reads it in place of the `ResourceMonitor`.
  auto indexRebuildIdTracker =
      std::make_shared<ad_utility::IndexRebuildIdTracker>();
  Server server{4321,  1,       std::string{accessToken}, config,
                false, nullptr, indexRebuildIdTracker};

  // No rebuild has run yet.
  EXPECT_FALSE(indexRebuildIdTracker->currentId().has_value());

  // Create a GET request that triggers a rebuild of the index. The
  // `additionalParameters` are appended to the URL as they are, and the access
  // token is added unless `withAccessToken` is false.
  auto makeRebuildRequest = [accessToken](
                                std::string_view additionalParameters = "",
                                bool withAccessToken = true) {
    return ad_utility::testing::makeGetRequest(absl::StrCat(
        "/?cmd=rebuild-index", additionalParameters,
        withAccessToken ? absl::StrCat("&access-token=", accessToken) : ""));
  };

  // Create the coroutine that lets the `server` process the given `request`
  // and returns the response that would have been sent.
  auto makeTask = [&server](serverTestHelpers::ReqT& request) {
    return serverTestHelpers::ServerForTesting::process(server, request);
  };

  // Perform the given `request` on the `threadPool` and return a future for the
  // response.
  auto performRequest = [&threadPool,
                         &makeTask](serverTestHelpers::ReqT& request) {
    return net::co_spawn(threadPool, makeTask(request), net::use_future);
  };

  // Perform the given `request` on the `threadPool`, expect it to fail, and
  // check the message of the resulting exception against the `matcher`. NOTE:
  // The exception must not be handed out of the coroutine (in particular not
  // via `net::use_future` + `AD_EXPECT_THROW_WITH_MESSAGE`), see
  // `AsioTestHelpers.h` for the reason.
  auto expectRequestFailsWith =
      [&threadPool, &makeTask](
          serverTestHelpers::ReqT& request, const auto& matcher,
          ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(location);
        EXPECT_THAT(ad_utility::testing::getErrorMessageOfCoroutine(
                        threadPool, makeTask(request)),
                    ::testing::Optional(matcher));
      };

  // Without access token this operation is not allowed!
  auto request0 = makeRebuildRequest("", false);
  expectRequestFailsWith(request0, ::testing::HasSubstr("access token"));

  // Two rebuilds with default parameters at the same time: the first
  // succeeds, the second is rejected because a rebuild is in progress.
  auto request1 = makeRebuildRequest();
  auto future1 = performRequest(request1);
  auto request2 = makeRebuildRequest();
  auto future2 = performRequest(request2);

  auto response1 = future1.get();
  auto response2 = future2.get();

  EXPECT_EQ(response1.base().result(), boost::beast::http::status::ok);
  EXPECT_EQ(response2.base().result(),
            boost::beast::http::status::too_many_requests);
  // Both rebuilds are over, so no ID is reported any more.
  EXPECT_FALSE(indexRebuildIdTracker->currentId().has_value());
  // The rebuild that ran took the ID 1, and the rejected one took none
  // because it was turned away before an ID was given out. So the next
  // rebuild gets the ID 2.
  indexRebuildIdTracker->markStart();
  EXPECT_THAT(indexRebuildIdTracker->currentId(), ::testing::Optional(2u));
  // End it again, so that the assertion after the failing rebuilds below sees
  // a tracker that reports no ID.
  indexRebuildIdTracker->markEnd();

  // With the default parameters, the old index was moved to a
  // `previous.<datetime>` directory, the new index took over the base name of
  // the old index, and the temporary rebuild directory was removed again.
  EXPECT_TRUE(fs::exists(indexName + ".meta-data.json"));
  auto previousDirs = dirsWithPrefix("previous.");
  ASSERT_EQ(previousDirs.size(), 1u);
  EXPECT_TRUE(
      fs::exists(previousDirs.front() / (indexName + ".meta-data.json")));
  EXPECT_TRUE(dirsWithPrefix("rebuild.").empty());

  // Rebuild with explicitly given directories.
  auto request3 = makeRebuildRequest(
      "&rebuild-tmp-dir=serverIntegration.tmp"
      "&rebuild-previous-index-dir=serverIntegration.old");
  auto response3 = performRequest(request3).get();
  EXPECT_EQ(response3.base().result(), boost::beast::http::status::ok);
  EXPECT_TRUE(fs::exists(fs::path{"serverIntegration.old"} /
                         (indexName + ".meta-data.json")));
  EXPECT_FALSE(fs::exists("serverIntegration.tmp"));

  // Rebuild with `rebuild-target-dir`. The new index stays in that directory
  // and can be loaded from there, and the current index is not moved.
  auto requestTarget =
      makeRebuildRequest("&rebuild-target-dir=serverIntegration.target");
  auto responseTarget = performRequest(requestTarget).get();
  EXPECT_EQ(responseTarget.base().result(), boost::beast::http::status::ok);
  EXPECT_TRUE(fs::exists(indexName + ".meta-data.json"));
  EXPECT_EQ(dirsWithPrefix("previous.").size(), 1u);
  qlever::EngineConfig targetConfig;
  targetConfig.baseName_ =
      (fs::path{"serverIntegration.target"} / indexName).string();
  EXPECT_NO_THROW(qlever::Qlever{targetConfig});

  // The directory for the old index must be empty or non-existing.
  auto request4 =
      makeRebuildRequest("&rebuild-previous-index-dir=serverIntegration.old");
  expectRequestFailsWith(
      request4, ::testing::HasSubstr("already exists and is not empty"));

  // The directories must be relative paths and located inside the directory
  // of the current index.
  auto request5 =
      makeRebuildRequest("&rebuild-previous-index-dir=%2Fabsolute-path");
  expectRequestFailsWith(request5,
                         ::testing::HasSubstr("must be a relative path"));

  auto request6 = makeRebuildRequest("&rebuild-tmp-dir=..%2Fother");
  expectRequestFailsWith(request6, ::testing::HasSubstr("not a subdirectory"));

  // With `rebuild-target-dir`, there is no temporary directory and no
  // directory for the old index.
  auto request7 = makeRebuildRequest(
      "&rebuild-target-dir=serverIntegration.target2"
      "&rebuild-tmp-dir=serverIntegration.tmp");
  expectRequestFailsWith(request7, ::testing::HasSubstr("cannot be combined"));

  // Three of these rebuilds threw after they had started. The cleanup in
  // `rebuildIndexUnlessInProgress` cleared the ID, which the log would
  // otherwise report forever.
  EXPECT_FALSE(indexRebuildIdTracker->currentId().has_value());

  threadPool.join();
}

// _____________________________________________________________________________
TEST(IndexRebuilder, serverIntegrationDroppedStateWarnings) {
  ENFORCE_LOG_LEVEL_OR_SKIP(WARN);
  cleanDirsWithPrefix("droppedState.");
  namespace net = boost::asio;
  net::thread_pool threadPool{1};

  std::string indexName =
      "IndexRebuilder_serverIntegrationDroppedStateWarnings";
  ad_utility::testing::TestIndexConfig indexConfig{
      "<a> <b> \"some literal text\" ."};
  indexConfig.createTextIndex = true;
  ad_utility::testing::makeTestIndex(indexName, std::move(indexConfig));

  qlever::EngineConfig config;
  config.baseName_ = indexName;
  config.persistUpdates_ = false;
  // Keep all previous index directories, see `serverIntegration` above.
  config.keepPreviousIndexDirs_ = qlever::KeepPreviousIndexDirs::All;

  // Write a materialized view to disk so it can be preloaded below.
  {
    qlever::Qlever engine{config};
    engine.writeMaterializedView("keptView", "SELECT * { ?s ?p ?o }");
  }

  // Load both the text index and the materialized view. The rebuild warns
  // that the text index will be dropped, and it keeps the view.
  config.loadTextIndex_ = true;
  config.preloadMaterializedViews_ = {"keptView"};
  Server server{4321, 1, "accessToken", config};

  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
  auto performRequest = [&threadPool, &server](std::string_view parameters) {
    auto request = ad_utility::testing::makeGetRequest(absl::StrCat(
        "/?cmd=rebuild-index&access-token=accessToken", parameters));
    return net::co_spawn(
               threadPool,
               serverTestHelpers::ServerForTesting::process(server, request),
               net::use_future)
        .get();
  };

  // A rebuild with `rebuild-target-dir` drops nothing, so it does not warn.
  auto responseTarget =
      performRequest("&rebuild-target-dir=droppedState.target");
  EXPECT_EQ(responseTarget.base().result(), boost::beast::http::status::ok);
  EXPECT_THAT(logStream.str(),
              ::testing::Not(::testing::HasSubstr("no longer")));

  auto response = performRequest(
      "&rebuild-tmp-dir=droppedState.tmp"
      "&rebuild-previous-index-dir=droppedState.old");
  EXPECT_EQ(response.base().result(), boost::beast::http::status::ok);

  EXPECT_THAT(logStream.str(),
              ::testing::HasSubstr("text search will no longer work"));
  EXPECT_TRUE(server.qlever().isMaterializedViewLoaded("keptView"));

  threadPool.join();
  cleanDirsWithPrefix("droppedState.");
}

// Test that an index rebuild writes the materialized views again for the
// rebuilt index and loads those that were loaded for the old index.
TEST(IndexRebuilder, materializedViews) {
  // An index with one triple and four views of it: one that is loaded, one
  // that is not loaded, one that stores no query (like a view written by an
  // older version of QLever), and one with a query that cannot be parsed.
  auto cleanup = ad_utility::testing::useFreshWorkingDirectory();
  std::string indexName = gtestCurrentTestName();
  ad_utility::testing::makeTestIndex(indexName, "<a> <p> <b> .");
  qlever::EngineConfig config;
  config.baseName_ = indexName;
  config.persistUpdates_ = false;
  qlever::Qlever engine{config};
  auto viewInfoFile = [&indexName](std::string_view name) {
    return absl::StrCat(MaterializedView::getFilenameBase(indexName, name),
                        VIEW_INFO_SUFFIX);
  };
  auto changeViewInfo = [&viewInfoFile](std::string_view name,
                                        const auto& change) {
    nlohmann::json viewInfo;
    ad_utility::makeIfstream(viewInfoFile(name)) >> viewInfo;
    change(viewInfo);
    ad_utility::makeOfstream(viewInfoFile(name)) << viewInfo;
  };
  for (std::string name : {"loaded", "unloaded", "noQuery", "badQuery"}) {
    engine.writeMaterializedView(name, "SELECT ?s ?o { ?s <p> ?o }");
  }
  for (std::string name : {"unloaded", "noQuery", "badQuery"}) {
    engine.unloadMaterializedView(name);
  }
  changeViewInfo("noQuery", [](auto& viewInfo) { viewInfo.erase("query"); });
  changeViewInfo("badQuery",
                 [](auto& viewInfo) { viewInfo["query"] = "SELECT"; });

  // Insert a second triple, then rebuild the index.
  ad_utility::testing::applyUpdateToEngine(engine,
                                           "INSERT DATA { <c> <p> <d> }");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto old = engine.indexAndViewsSnapshot();
  auto swapConfig = qlever::Qlever::makeIndexRebuildConfig(
      old->index_, std::nullopt, std::nullopt);
  auto rebuildResult = engine.rebuildIndexToDisk(
      old->index_, old->materializedViewsManager_, swapConfig, handle);
  engine.swapInRebuiltIndex(old->index_, std::move(rebuildResult), handle,
                            swapConfig, qlever::KeepPreviousIndexDirs::All);

  // The view that was loaded is loaded again and has both triples.
  EXPECT_TRUE(engine.isMaterializedViewLoaded("loaded"));
  EXPECT_EQ(
      engine.query(
          "PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/> "
          "SELECT ?s ?o { ?s view:loaded-o ?o } ORDER BY ?s",
          ad_utility::MediaType::tsv),
      "?s\t?o\n<a>\t<b>\n<c>\t<d>\n");

  // The view that was not loaded exists for the rebuilt index and is still
  // not loaded.
  EXPECT_TRUE(ql::filesystem::exists(viewInfoFile("unloaded")));
  EXPECT_FALSE(engine.isMaterializedViewLoaded("unloaded"));

  // The two views that cannot be written do not exist for the rebuilt index.
  EXPECT_FALSE(ql::filesystem::exists(viewInfoFile("noQuery")));
  EXPECT_FALSE(ql::filesystem::exists(viewInfoFile("badQuery")));
}

// _____________________________________________________________________________
TEST(IndexRebuilder, serverIntegrationAutomaticRebuild) {
  // The automatic rebuild below uses the default directory names and the checks
  // below inspect all directories with a given prefix, see the comment in
  // `serverIntegration` above for why this needs a fresh working directory.
  auto cleanup = ad_utility::testing::useFreshWorkingDirectory();

  std::string indexName = gtestCurrentTestName();
  ad_utility::testing::makeTestIndex(indexName, "<a> <b> <c> .");

  qlever::EngineConfig config;
  config.baseName_ = indexName;
  config.persistUpdates_ = false;
  // Keep all previous index directories, see `serverIntegration` above.
  config.keepPreviousIndexDirs_ = qlever::KeepPreviousIndexDirs::All;
  // `min == max == 3` makes the threshold a fixed three delta triples,
  // independent of the index size: trigger an automatic rebuild as soon as the
  // number of delta triples reaches three.
  config.rebuildIndexStrategy_ = qlever::RebuildIndexStrategy{3, 3, 1.0};
  serverTestHelpers::ServerForTesting server{1, "accessToken", config};

  auto performUpdate = [&server](std::string_view update) {
    auto request = ad_utility::testing::makePostRequest(
        "/?access-token=accessToken", "application/sparql-update",
        std::string{update});
    auto response = server.process(request);
    EXPECT_EQ(response.base().result(), boost::beast::http::status::ok);
  };

  // The number of delta triples of the currently active index.
  auto numDeltaTriples = [&server]() -> int64_t {
    auto counts = server.deltaTriplesManager()
                      .getCurrentLocatedTriplesSharedState()
                      ->counts_;
    AD_CORRECTNESS_CHECK(counts.has_value());
    auto [inserted, deleted] = counts.value();
    return inserted + deleted;
  };

  // Two delta triples do not reach the threshold of three, so no rebuild is
  // triggered. This is checked race-free: the trigger decision is made before
  // the response is sent, so after the update has returned, the flag can only
  // be set if a rebuild was started.
  performUpdate("INSERT DATA { <d> <e> <f> . <g> <h> <i> . }");
  EXPECT_EQ(numDeltaTriples(), 2);
  EXPECT_FALSE(server.server().rebuildInProgress_.load());
  EXPECT_TRUE(dirsWithPrefix("previous.").empty());

  // The third delta triple reaches the threshold and triggers a rebuild in
  // the background. Wait until it has completed, which is observable by the
  // delta triples being merged into the new index (their number drops to
  // zero) and the old index appearing in a `previous.<datetime>` directory.
  performUpdate("INSERT DATA { <j> <k> <l> . }");
  auto deadline = std::chrono::steady_clock::now() + std::chrono::minutes(2);
  while (
      (numDeltaTriples() != 0 || server.server().rebuildInProgress_.load()) &&
      std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  EXPECT_EQ(numDeltaTriples(), 0);
  EXPECT_FALSE(server.server().rebuildInProgress_.load());
  EXPECT_EQ(dirsWithPrefix("previous.").size(), 1u);
  EXPECT_TRUE(ql::filesystem::exists(indexName + ".meta-data.json"));

  // The rebuilt index answers queries and contains the update triples.
  auto request = ad_utility::testing::makeGetRequest(
      "/?query=SELECT%20%2A%20WHERE%20%7B%20%3Cj%3E%20%3Fp%20%3Fo%20%7D");
  auto response = server.process(request);
  EXPECT_EQ(response.base().result(), boost::beast::http::status::ok);
  EXPECT_THAT(
      serverTestHelpers::responseBodyToString(std::move(response.body())),
      ::testing::HasSubstr("\"value\":\"l\""));

  // The remaining paths of the trigger machinery, each deterministically:
  // without a strategy (manual mode) the trigger does nothing; while a
  // rebuild is (apparently) in progress, it returns early without spawning
  // anything, and the background coroutine logs that it skipped; the
  // completion handler logs a failure and ignores the no-exception case.
  {
    auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();
    DeltaTriplesCount hugeCount{1000, 1000};
    auto strategy =
        std::exchange(server.server().rebuildIndexStrategy_, std::nullopt);
    server.server().triggerRebuildIfStrategySaysSo(hugeCount, 1);
    server.server().rebuildIndexStrategy_ = strategy;
    server.server().rebuildInProgress_.store(true);
    server.server().triggerRebuildIfStrategySaysSo(hugeCount, 1);
    EXPECT_THAT(logStream.str(),
                ::testing::Not(::testing::HasSubstr("Triggering")));

    boost::asio::thread_pool threadPool{1};
    boost::asio::co_spawn(threadPool, server.server().runAutomaticRebuild(),
                          boost::asio::use_future)
        .get();
    EXPECT_THAT(
        logStream.str(),
        ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(::testing::HasSubstr(
            "Automatic index rebuild skipped, another rebuild "
            "started concurrently")));
    server.server().rebuildInProgress_.store(false);

    Server::logAutomaticRebuildFailure(
        std::make_exception_ptr(std::runtime_error{"boom"}));
    EXPECT_THAT(
        logStream.str(),
        ifLogLevelIsCompiledIn<LogLevel::Enum::ERROR>(
            ::testing::HasSubstr("Automatic index rebuild failed: boom")));
    Server::logAutomaticRebuildFailure(nullptr);
  }
}
// _____________________________________________________________________________
TEST(IndexRebuilder, serverIntegrationKeepPreviousIndexDirs) {
  // Run in a fresh working directory: this test creates and deletes
  // `previous.*` directories, which would interfere with the
  // server-integration tests above when the tests run concurrently in the
  // same working directory. Declared first, so that it is restored and
  // removed last, i.e. after the `server` and the `threadPool` below have
  // been destroyed.
  auto restoreWorkingDir = ad_utility::testing::useFreshWorkingDirectory();
  namespace net = boost::asio;
  net::thread_pool threadPool{1};

  std::string indexName = gtestCurrentTestName();
  ad_utility::testing::makeTestIndex(indexName, "<a> <b> <c> .");

  qlever::EngineConfig config;
  config.baseName_ = indexName;
  config.keepPreviousIndexDirs_ =
      qlever::KeepPreviousIndexDirs::OriginalAndMostRecent;
  Server server{4321, 1, "accessToken", config};

  // Perform the given request on the `threadPool` (like in `serverIntegration`
  // above) and return the response. NOTE: A fresh, request-local `io_context`
  // (as used by `ServerForTesting::process`) would be destroyed right after
  // the response future resolves, while the server-pool thread that posted the
  // final coroutine resumption can still be inside the signal on that
  // context's scheduler event; the thread sanitizer reports this as a race
  // between `pthread_cond_signal` and `pthread_cond_destroy`.
  auto performRequest = [&server,
                         &threadPool](serverTestHelpers::ReqT& request) {
    return net::co_spawn(
               threadPool,
               serverTestHelpers::ServerForTesting::process(server, request),
               net::use_future)
        .get();
  };

  // Trigger a manual rebuild and wait for it (the request only returns after
  // the new index has been swapped in, which includes the cleanup).
  auto rebuild = [&performRequest]() {
    auto request = ad_utility::testing::makeGetRequest(
        "/?cmd=rebuild-index&access-token=accessToken");
    auto response = performRequest(request);
    EXPECT_EQ(response.base().result(), boost::beast::http::status::ok);
  };

  // The names of the `previous.*` directories, sorted. The sort order is the
  // order from oldest to newest here: the names contain the build date of the
  // retired index (uniquified with a numeric suffix for rebuilds within the
  // same second, see `Qlever::makeIndexRebuildConfig`).
  auto previousDirNames = []() {
    std::vector<std::string> result;
    for (const auto& dir : dirsWithPrefix("previous.")) {
      result.push_back(dir.filename().string());
    }
    ql::ranges::sort(result);
    return result;
  };

  // After the first rebuild, there is one previous index directory (the
  // original index the server was started on), which the policy keeps.
  rebuild();
  auto afterFirst = previousDirNames();
  ASSERT_EQ(afterFirst.size(), 1u);
  std::string originalDir = afterFirst.front();

  // After the second rebuild, the directory added by it is the most recent
  // one, so both are kept.
  rebuild();
  auto afterSecond = previousDirNames();
  ASSERT_EQ(afterSecond.size(), 2u);
  EXPECT_EQ(afterSecond.front(), originalDir);
  std::string middleDir = afterSecond.back();

  // The third rebuild adds another directory, so now the one added by the
  // second rebuild is neither the original nor the most recent and is
  // deleted.
  rebuild();
  auto afterThird = previousDirNames();
  ASSERT_EQ(afterThird.size(), 2u);
  EXPECT_EQ(afterThird.front(), originalDir);
  EXPECT_NE(afterThird.back(), middleDir);

  // The rebuilt index still answers queries. Unlike the `cmd=rebuild-index`
  // requests above, a query needs the query hub (for the live runtime
  // information via websocket).
  auto queryHub = std::make_shared<ad_utility::websocket::QueryHub>(
      threadPool.get_executor());
  server.queryHub_ = queryHub;
  auto request = ad_utility::testing::makeGetRequest(
      "/?query=SELECT%20%2A%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D");
  auto response = performRequest(request);
  EXPECT_EQ(response.base().result(), boost::beast::http::status::ok);

  threadPool.join();
}
#endif  // __EMSCRIPTEN__
