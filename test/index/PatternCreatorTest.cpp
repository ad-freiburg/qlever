//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <map>
#include <set>

#include "../util/GTestHelpers.h"
#include "../util/IdTestHelpers.h"
#include "../util/PermutationPairTestHelpers.h"
#include "index/PatternCreator.h"
#include "util/serializer/ByteBufferSerializer.h"
#include "util/serializer/Serializer.h"

namespace {
using chunkwisePermutationWriter::Block;
using chunkwisePermutationWriter::SharedBlock;
using PatternId = Pattern::PatternId;
auto I = ad_utility::testing::IntId;
using permutationPairTestHelpers::V;

// A quad `S P O G`, given by the indices of `VocabId`s.
using Quad = std::array<int64_t, 4>;
// A row of the OSP and OPS permutations: `S P O G PatternOfS PatternOfO`.
using RowWithPatterns = std::array<Id, NumColumnsIndexBuilding + 2>;

using ad_utility::source_location;

// Convert the `quads` to a block with the columns `S P O G`.
Block makeBlock(ql::span<const Quad> quads) {
  Block block{NumColumnsIndexBuilding,
              ad_utility::makeUnlimitedAllocator<Id>()};
  block.resize(quads.size());
  for (size_t i = 0; i < quads.size(); ++i) {
    for (size_t col = 0; col < NumColumnsIndexBuilding; ++col) {
      block(i, col) = V(quads[i][col]);
    }
  }
  return block;
}

// Convert the rows of the `table` to `std::array`s with `N` columns.
template <size_t N, typename Table>
std::vector<std::array<Id, N>> toArrays(const Table& table) {
  std::vector<std::array<Id, N>> result;
  for (const auto& row : table) {
    std::array<Id, N> array;
    for (size_t col = 0; col < N; ++col) {
      array[col] = row[col];
    }
    result.push_back(array);
  }
  return result;
}

// The expected result of the pattern creation for a set of `quads` (sorted
// by SPO and without duplicates), computed in the most straightforward way.
struct ExpectedPatterns {
  // The patterns, in the order of their IDs.
  std::vector<std::vector<Id>> patterns_;
  // The subjects with their pattern IDs, in the order of the subjects.
  std::vector<std::pair<Id, PatternId>> subjects_;
  // All the rows with both patterns, sorted by OSP.
  std::vector<RowWithPatterns> rows_;
  uint64_t numSubjectPredicatePairs_ = 0;
  size_t numDistinctPredicates_ = 0;

  explicit ExpectedPatterns(const std::vector<Quad>& quads) {
    std::map<int64_t, std::vector<Id>> patternOfSubject;
    std::set<int64_t> predicates;
    for (const auto& [s, p, o, g] : quads) {
      auto& pattern = patternOfSubject[s];
      if (pattern.empty() || pattern.back() != V(p)) {
        pattern.push_back(V(p));
      }
      predicates.insert(p);
    }
    numDistinctPredicates_ = predicates.size();
    std::map<int64_t, PatternId> idOfSubject;
    std::map<std::vector<Id>, PatternId> idOfPattern;
    for (const auto& [subject, pattern] : patternOfSubject) {
      auto [it, isNew] = idOfPattern.try_emplace(
          pattern, static_cast<PatternId>(patterns_.size()));
      if (isNew) {
        patterns_.push_back(pattern);
      }
      idOfSubject[subject] = it->second;
      subjects_.emplace_back(V(subject), it->second);
      numSubjectPredicatePairs_ += pattern.size();
    }
    for (const auto& [s, p, o, g] : quads) {
      auto objectIt = idOfSubject.find(o);
      rows_.push_back({V(s), V(p), V(o), V(g), I(idOfSubject.at(s)),
                       I(objectIt == idOfSubject.end() ? Pattern::NoPattern
                                                       : objectIt->second)});
    }
    ql::ranges::sort(rows_, SortByOSP{});
  }
};

// Check the patterns file `filename` and the `subjectPatterns` against the
// `expected` result.
void checkPatternsAndSubjects(const std::string& filename,
                              const SubjectPatterns& subjectPatterns,
                              const ExpectedPatterns& expected,
                              source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  double avgNumSubjectsPerPredicate;
  double avgNumPredicatesPerSubject;
  uint64_t numDistinctSubjectPredicatePairs;
  CompactVectorOfStrings<Id> patterns;
  PatternCreator::readPatternsFromFile(
      filename, avgNumSubjectsPerPredicate, avgNumPredicatesPerSubject,
      numDistinctSubjectPredicatePairs, patterns);
  EXPECT_EQ(numDistinctSubjectPredicatePairs,
            expected.numSubjectPredicatePairs_);
  // Without subjects, the averages are NaN, which never compares equal.
  if (!expected.subjects_.empty()) {
    EXPECT_FLOAT_EQ(avgNumPredicatesPerSubject,
                    static_cast<double>(expected.numSubjectPredicatePairs_) /
                        static_cast<double>(expected.subjects_.size()));
    EXPECT_FLOAT_EQ(avgNumSubjectsPerPredicate,
                    static_cast<double>(expected.numSubjectPredicatePairs_) /
                        static_cast<double>(expected.numDistinctPredicates_));
  }
  ASSERT_EQ(patterns.size(), expected.patterns_.size());
  for (size_t i = 0; i < patterns.size(); ++i) {
    EXPECT_THAT(patterns[i],
                ::testing::ElementsAreArray(expected.patterns_.at(i)));
  }

  EXPECT_EQ(subjectPatterns.numSubjects(), expected.subjects_.size());
  std::vector<std::pair<Id, PatternId>> subjects;
  subjectPatterns.forEachSubject([&subjects](Id subject, PatternId pattern) {
    subjects.emplace_back(subject, pattern);
  });
  EXPECT_THAT(subjects, ::testing::ElementsAreArray(expected.subjects_));
}

// Run the `PatternCreator` on the `quads` (sorted by SPO, without duplicates)
// as the `ChunkHook` of a (simulated) chunkwise writer: the quads are split
// into chunks at the `chunkEnds` (the end index of each chunk, so there may be
// empty chunks), each chunk is split into blocks of (at most)
// `rowsPerBlock` rows, and the chunks are processed in reverse order (to
// make sure that nothing relies on the order of the chunks), before they are
// consolidated in order. Then run the resulting `SubjectPatterns` as the hook
// of the OSP permutation on the blocks that the `PatternCreator` has passed on
// (sorted by OSP, as a single chunk), and check everything against the
// `ExpectedPatterns`.
void runAndCheck(const std::vector<Quad>& quads,
                 const std::vector<size_t>& chunkEnds, size_t rowsPerBlock,
                 size_t maxBufferedRowsPerSubject,
                 source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  std::string filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  ExpectedPatterns expected{quads};

  PatternCreator creator{filename, maxBufferedRowsPerSubject};
  creator.start(chunkEnds.size());
  std::vector<std::array<Id, NumColumnsIndexBuilding + 1>> passedOn;
  auto collect = [&passedOn](const SharedBlock& block) {
    if (block == nullptr) {
      return;
    }
    // No empty blocks are passed on.
    EXPECT_FALSE(block->empty());
    auto rows = toArrays<NumColumnsIndexBuilding + 1>(*block);
    passedOn.insert(passedOn.end(), rows.begin(), rows.end());
  };
  for (size_t chunk = chunkEnds.size(); chunk-- > 0;) {
    size_t begin = chunk == 0 ? 0 : chunkEnds.at(chunk - 1);
    size_t end = chunkEnds.at(chunk);
    for (size_t i = begin; i < end; i += rowsPerBlock) {
      auto quadsOfBlock = ql::span<const Quad>{quads}.subspan(
          i, std::min(rowsPerBlock, end - i));
      collect(creator.processBlock(
          chunk, std::make_shared<const Block>(makeBlock(quadsOfBlock))));
    }
    collect(creator.finishChunk(chunk));
  }
  for (size_t chunk = 0; chunk < chunkEnds.size(); ++chunk) {
    creator.consolidateChunk(chunk);
  }
  auto subjectPatterns = creator.finish();
  checkPatternsAndSubjects(filename, *subjectPatterns, expected);

  // Every row is passed on exactly once.
  ASSERT_EQ(passedOn.size(), quads.size());
  ql::ranges::sort(passedOn, SortByOSP{});
  IdTable input{NumColumnsIndexBuilding + 1,
                ad_utility::makeUnlimitedAllocator<Id>()};
  for (const auto& row : passedOn) {
    input.push_back(row);
  }
  subjectPatterns->start(1);
  auto output = subjectPatterns->transformInputBlock(0, std::move(input));
  EXPECT_EQ(subjectPatterns->finishChunk(0), nullptr);
  EXPECT_THAT(toArrays<NumColumnsIndexBuilding + 2>(output),
              ::testing::ElementsAreArray(expected.rows_));
}

// A small example: the subjects 0 and 3 have the same pattern, the subject 1
// has a different one, and the subject 2 has no triples. Some objects are
// subjects as well.
const std::vector<Quad> exampleQuads{
    {0, 10, 1, 7},  {0, 10, 21, 7}, {0, 11, 18, 7},
    {1, 10, 18, 7}, {1, 12, 0, 7},  {1, 13, 18, 7},
    {3, 10, 3, 7},  {3, 11, 29, 7}, {3, 11, 45, 7}};
}  // namespace

// _____________________________________________________________________________
TEST(PatternStatistics, Initialization) {
  PatternStatistics patternStatistics{50, 25, 4};
  ASSERT_EQ(patternStatistics.numDistinctSubjectPredicatePairs_, 50u);
  ASSERT_FLOAT_EQ(patternStatistics.avgNumDistinctPredicatesPerSubject_, 2.0);
  ASSERT_FLOAT_EQ(patternStatistics.avgNumDistinctSubjectsPerPredicate_, 12.5);
}

// _____________________________________________________________________________
TEST(PatternStatistics, Serialization) {
  PatternStatistics patternStatistics{50, 25, 4};
  ad_utility::serialization::ByteBufferWriteSerializer writer;
  writer << patternStatistics;
  ad_utility::serialization::ByteBufferReadSerializer reader{
      std::move(writer).data()};

  PatternStatistics statistics2;
  reader >> statistics2;

  ASSERT_EQ(statistics2.numDistinctSubjectPredicatePairs_, 50u);
  ASSERT_FLOAT_EQ(statistics2.avgNumDistinctPredicatesPerSubject_, 2.0);
  ASSERT_FLOAT_EQ(statistics2.avgNumDistinctSubjectsPerPredicate_, 12.5);
}

// Test the example as a single chunk, which is how the sequential fallback of
// the index build uses the `PatternCreator`.
TEST(PatternCreator, singleChunk) {
  for (size_t rowsPerBlock : {1, 2, 4, 100}) {
    for (size_t maxBuffered : {1, 2, 100}) {
      runAndCheck(exampleQuads, {exampleQuads.size()}, rowsPerBlock,
                  maxBuffered);
    }
  }
}

// Test all the ways to split the example into (possibly empty) chunks and
// blocks, which covers subjects that span several chunks, chunks that only
// consist of the rows of a single subject, and empty chunks.
TEST(PatternCreator, allSplitsIntoChunks) {
  const size_t numQuads = exampleQuads.size();
  // Each bit of the `mask` says whether a chunk ends after the respective
  // quad (the last chunk always ends after the last quad).
  for (size_t mask = 0; mask < (size_t{1} << (numQuads - 1)); ++mask) {
    std::vector<size_t> chunkEnds;
    for (size_t i = 0; i + 1 < numQuads; ++i) {
      if (mask & (size_t{1} << i)) {
        chunkEnds.push_back(i + 1);
      }
    }
    chunkEnds.push_back(numQuads);
    for (size_t rowsPerBlock : {1, 2}) {
      for (size_t maxBuffered : {1, 100}) {
        runAndCheck(exampleQuads, chunkEnds, rowsPerBlock, maxBuffered);
      }
    }
  }
  // Empty chunks at the beginning, between, and at the end.
  runAndCheck(exampleQuads, {0, 0, 2, 2, 2, 7, 9, 9}, 2, 100);
  runAndCheck(exampleQuads, {0, 9, 9}, 3, 1);
  runAndCheck(exampleQuads, {0, 0, 9}, 3, 1);
  runAndCheck({}, {0, 0, 0}, 3, 1);
}

// Test that the `PatternCreator` and the `SubjectPatterns` can't be used
// incorrectly: `finish` needs all the chunks to be consolidated (and can only
// be called once), `start` can only be called once, and the chunks have to be
// consolidated in order.
TEST(PatternCreator, contractChecks) {
  std::string filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  {
    PatternCreator creator{filename, 100};
    creator.start(2);
    AD_EXPECT_THROW_WITH_MESSAGE(creator.start(2),
                                 ::testing::HasSubstr("single merge"));
    creator.finishChunk(0);
    creator.finishChunk(1);
    EXPECT_ANY_THROW(creator.consolidateChunk(1));
    creator.consolidateChunk(0);
    AD_EXPECT_THROW_WITH_MESSAGE(
        creator.finish(), ::testing::HasSubstr("have to be consolidated"));
    creator.consolidateChunk(1);
    auto subjectPatterns = creator.finish();
    EXPECT_EQ(subjectPatterns->numSubjects(), 0);
    AD_EXPECT_THROW_WITH_MESSAGE(creator.finish(),
                                 ::testing::HasSubstr("called twice"));
  }
  // A `PatternCreator` that is destroyed without `finish` deletes its
  // temporary file.
  {
    PatternCreator creator{filename, 100};
    EXPECT_TRUE(ql::filesystem::exists(filename + ".subject-patterns.tmp"));
  }
  EXPECT_FALSE(ql::filesystem::exists(filename + ".subject-patterns.tmp"));
}

// `printStatistics` (which is called by `finish`) prints the averages with a
// reduced precision. Check that this is done without changing the state of the
// global log stream, which would also affect everything that is logged later.
TEST(PatternCreator, printStatisticsFloatFormat) {
  ENFORCE_LOG_LEVEL_OR_SKIP(INFO);
  std::string filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();

  PatternCreator creator{filename, 100};
  creator.start(1);
  creator.processBlock(0,
                       std::make_shared<const Block>(makeBlock(exampleQuads)));
  creator.finishChunk(0);
  creator.consolidateChunk(0);
  [[maybe_unused]] auto subjectPatterns = creator.finish();

  // The averages are `7 / 3` with one digit and `7 / 4` with no digit after
  // the decimal point.
  EXPECT_THAT(
      logStream.str(),
      ::testing::HasSubstr("Average number of predicates per subject: 2.3"));
  EXPECT_THAT(
      logStream.str(),
      ::testing::HasSubstr("Average number of subjects per predicate: 2\n"));

  // The float format of the log stream is untouched, so a number that is
  // logged afterwards still has the default precision of six.
  logStream.str("");
  AD_LOG_INFO << 1.0 / 3.0 << std::endl;
  EXPECT_THAT(logStream.str(), ::testing::HasSubstr("0.333333"));
}

// NOTE: The chunkwise writer needs the parallel merge, which only exists in the
// C++20 mode of the build.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
namespace {
// A `ChunkHook` that forwards all calls to another hook, and records the
// number of chunks.
struct CountingHook : chunkwisePermutationWriter::ChunkHook {
  ChunkHook& hook_;
  size_t numChunks_ = 0;
  explicit CountingHook(ChunkHook& hook) : hook_{hook} {}
  void start(size_t numChunks) override {
    numChunks_ = numChunks;
    hook_.start(numChunks);
  }
  Block transformInputBlock(size_t chunkIndex, Block block) override {
    return hook_.transformInputBlock(chunkIndex, std::move(block));
  }
  SharedBlock processBlock(size_t chunkIndex, SharedBlock block) override {
    return hook_.processBlock(chunkIndex, std::move(block));
  }
  SharedBlock finishChunk(size_t chunkIndex) override {
    return hook_.finishChunk(chunkIndex);
  }
  void consolidateChunk(size_t chunkIndex) override {
    hook_.consolidateChunk(chunkIndex);
  }
};
}  // namespace

// Test the `PatternCreator` and the `SubjectPatterns` as the hooks of the real
// chunkwise writer, for the SPO and SOP permutations and for the OSP and OPS
// permutations, with an input that is split into many chunks. The input
// contains many small subjects, and a few subjects with many triples, which
// span several chunks and exceed the buffer of a chunk.
TEST(PatternCreator, withChunkwisePermutationWriter) {
  using namespace permutationPairTestHelpers;
  ScopedIgnoreMemoryLimit ignoreMemoryLimit;
  std::string basename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&basename] {
    for (std::string_view suffix : {".spo", ".sop", ".osp", ".ops", ""}) {
      ad_utility::deleteFile(absl::StrCat(basename, suffix));
    }
  };
  auto allocator = ad_utility::makeUnlimitedAllocator<Id>();
  auto executor = ad_utility::testing::multiThreadExecutor();

  std::vector<Quad> quads;
  ad_utility::SlowRandomIntGenerator<int64_t> random{
      0, 999, ad_utility::RandomSeed::make(42)};
  int64_t subject = 0;
  for (size_t i = 0; i < 2'000; ++i) {
    size_t numTriples = i % 400 == 17 ? 30'000 : 1 + random() % 20;
    for (size_t j = 0; j < numTriples; ++j) {
      // The predicates are taken from a small set, such that patterns repeat.
      quads.push_back(
          {subject, 100'000 + random() % 8, random() % 3'000, random() % 2});
    }
    subject += 1 + random() % 3;
  }
  // Sort and remove the duplicates (the writer of the SPO permutation removes
  // duplicates as well).
  ql::ranges::sort(quads);
  quads.erase(std::unique(quads.begin(), quads.end()), quads.end());
  ExpectedPatterns expected{quads};

  auto makeWriter = [&executor](const std::string& filename,
                                size_t numColumns) {
    return CompressedRelationWriter::WriterAndCallback{
        std::make_unique<CompressedRelationWriter>(
            numColumns, ad_utility::File{filename, "w"}, 100, executor),
        [](ql::span<const CompressedRelationMetadata>) {}};
  };
  chunkwisePermutationWriter::Options options{
      .removeDuplicates_ = true,
      .twinSorterMemoryPerChunk_ = ad_utility::MemorySize::kilobytes(200),
      .boundaryTwinMergeMemory_ = ad_utility::MemorySize::megabytes(10),
      .numCallbackBlocksInFlight_ = 3};

  // The SPO and SOP permutations with the `PatternCreator`, which passes the
  // rows with the patterns of the subjects on to the `ospSorter`.
  ad_utility::CompressedExternalIdTableSorter<SortBySPO, 0> spoSorter{
      basename + ".spo-sorter", NumColumnsIndexBuilding,
      ad_utility::MemorySize::kilobytes(500), allocator};
  spoSorter.setMergeExecutor(executor, 8);
  spoSorter.pushBlock(makeBlock(quads));
  // Push the quads a second time, to test the removal of the duplicates.
  spoSorter.pushBlock(makeBlock(ql::span<const Quad>{quads}.first(5'000)));
  PatternCreator::OSPSorter4Cols ospSorter{
      basename + ".osp-sorter", ad_utility::MemorySize::kilobytes(500),
      allocator};
  ospSorter.setMergeExecutor(executor, 8);
  PatternCreator creator{basename, 1'000};
  CountingHook countingCreator{creator};
  options.hook_ = &countingCreator;
  std::vector<chunkwisePermutationWriter::ConcurrentBlockCallback> callbacks;
  callbacks.push_back(ospSorter.makeAsyncPushBlockCallback());
  chunkwisePermutationWriter::createPermutationPair(
      basename, makeWriter(basename + ".spo", NumColumnsIndexBuilding),
      makeWriter(basename + ".sop", NumColumnsIndexBuilding), spoSorter,
      qlever::KeyOrder{0, 1, 2, 3}, std::move(callbacks), options, executor);
  // Make sure that the test covers many chunks.
  EXPECT_GT(countingCreator.numChunks_, 4);
  auto subjectPatterns = creator.finish();
  checkPatternsAndSubjects(basename, *subjectPatterns, expected);

  // The OSP and OPS permutations with the `SubjectPatterns`, which add the
  // patterns of the objects.
  std::mutex mutex;
  std::vector<RowWithPatterns> rows;
  callbacks.clear();
  callbacks.push_back(chunkwisePermutationWriter::toConcurrentBlockCallback(
      [&mutex, &rows](const Block& block) {
        auto arrays = toArrays<NumColumnsIndexBuilding + 2>(block);
        std::lock_guard lock{mutex};
        rows.insert(rows.end(), arrays.begin(), arrays.end());
      }));
  CountingHook countingSubjectPatterns{*subjectPatterns};
  options.hook_ = &countingSubjectPatterns;
  options.removeDuplicates_ = false;
  chunkwisePermutationWriter::createPermutationPair(
      basename, makeWriter(basename + ".osp", NumColumnsIndexBuilding + 2),
      makeWriter(basename + ".ops", NumColumnsIndexBuilding + 2), ospSorter,
      qlever::KeyOrder{2, 0, 1, 3}, std::move(callbacks), options, executor);
  EXPECT_GT(countingSubjectPatterns.numChunks_, 4);
  ql::ranges::sort(rows, SortByOSP{});
  EXPECT_THAT(rows, ::testing::ElementsAreArray(expected.rows_));
}
#endif
