//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <string>

#include "index/ConstantsIndexBuilding.h"
#include "index/VocabularyMergerImpl.h"
#include "util/GlobalExecutor.h"
#include "util/memorySize/MemorySize.h"
#include "util/serializer/FileSerializer.h"
#include "util/serializer/SerializeString.h"

namespace {
using ad_utility::vocabulary_merger::writePartialVocabularyToFile;

// Helper to conveniently create an entry for `ItemVec`.
ItemVec::value_type makeEntry(std::string_view word, bool isExternalized,
                              uint64_t index) {
  return {word, PartialVocabIndexWithExternalFlag{index, isExternalized}};
}

// Read back a file written by `writePartialVocabularyToFile` and return its
// contents as a vector of (word, isExternalized, id) tuples.
std::vector<std::tuple<std::string, bool, uint64_t>> readBack(
    const std::string& fileName) {
  ad_utility::serialization::FileReadSerializer reader{fileName};
  std::vector<std::tuple<std::string, bool, uint64_t>> result;
  reader >> result;
  return result;
}
}  // namespace

// _____________________________________________________________________________
TEST(IndexVocabularyMergerImpl, writePartialVocabularyToFile) {
  std::string fileName =
      absl::StrCat(::testing::TempDir(), "/writePartialVocabularyToFile.tmp");
  absl::Cleanup cleanup{[&fileName]() { ad_utility::deleteFile(fileName); }};

  // A word large enough to cross the 16 MB flush threshold inside the function,
  // exercising the mid-loop flush in addition to the final flush.
  std::string bigWord(17ULL * 1024 * 1024, 'x');

  ItemVec els{
      makeEntry("\"alpha\"", false, 7),
      makeEntry("\"beta\"", true, 42),
      makeEntry("_:blank", false, 0),
      makeEntry(bigWord, true, 99),
  };

  writePartialVocabularyToFile(els, fileName);

  auto roundtrip = readBack(fileName);
  ASSERT_EQ(roundtrip.size(), els.size());
  EXPECT_EQ(roundtrip.at(0),
            std::make_tuple(std::string{"\"alpha\""}, false, uint64_t{7}));
  EXPECT_EQ(roundtrip.at(1),
            std::make_tuple(std::string{"\"beta\""}, true, uint64_t{42}));
  EXPECT_EQ(roundtrip.at(2),
            std::make_tuple(std::string{"_:blank"}, false, uint64_t{0}));
  EXPECT_EQ(roundtrip.at(3), std::make_tuple(bigWord, true, uint64_t{99}));

  // Empty input: only the size header (zero) is written.
  ItemVec empty;
  writePartialVocabularyToFile(empty, fileName);
  EXPECT_TRUE(readBack(fileName).empty());
}

// Test the options of the parallel merge of the partial vocabularies: the
// output block size, the number of chunks and the number of chunks in flight.
TEST(IndexVocabularyMergerImpl, vocabularyMergeOptions) {
  using ad_utility::MemorySize;
  using ad_utility::vocabulary_merger::vocabularyMergeOptions;
  using Statistics =
      ad_utility::vocabulary_merger::PartialVocabularyRunsInput::Statistics;
  const size_t parallelism = ad_utility::globalExecutorNumThreads();
  const size_t maxInFlight =
      VOCAB_MERGER_CHUNKS_IN_FLIGHT_PER_THREAD * parallelism;
  const size_t maxInput = VOCAB_MERGER_INPUT_PER_CHUNK.getBytes();
  // The statistics of partial vocabularies with 50 bytes per word.
  auto statistics = [](size_t numBytes) {
    Statistics result;
    result.numBytes_ = numBytes;
    result.numWords_ = numBytes / 50;
    result.numBlocks_ = numBytes / PARTIAL_VOCAB_BLOCK_SIZE.getBytes();
    return result;
  };

  // The output blocks are cut into segments behind the merge. No input still
  // gives one chunk per thread.
  auto options =
      vocabularyMergeOptions(3, statistics(0), MemorySize::gigabytes(4));
  EXPECT_EQ(options.outputBlockSize.maxNumElements(),
            VOCAB_MERGER_WORD_BATCH_SIZE);
  EXPECT_EQ(options.outputBlockSize.maxMemory(),
            VOCAB_MERGER_WORD_BATCH_MEMORY_SIZE);
  EXPECT_EQ(options.parallelism(), parallelism);
  EXPECT_EQ(options.targetChunksPerThread, 1u);

  // With unlimited memory, the chunks have the maximal size, and their number
  // in flight is only bounded by the threads. `10.5` chunks worth of input
  // give `11` chunks, distributed over the threads.
  options = vocabularyMergeOptions(3, statistics(10 * maxInput + maxInput / 2),
                                   MemorySize::terabytes(100));
  EXPECT_EQ(options.targetChunksPerThread,
            (11 + parallelism - 1) / parallelism);
  EXPECT_EQ(options.maxNumChunksInFlight, maxInFlight);

  // With (almost) no memory, there still is a chunk in flight.
  const auto large = statistics(1'000'000'000'000);
  options = vocabularyMergeOptions(3, large, MemorySize::bytes(1));
  EXPECT_EQ(options.maxNumChunksInFlight, 1u);

  // The average input of a chunk and of all the chunks in flight.
  auto inputPerChunk = [&large](const auto& options) {
    return large.numBytes_ / options.targetNumChunks();
  };
  auto inputInFlight = [&inputPerChunk](const auto& options) {
    return inputPerChunk(options) * options.maxNumChunksInFlight;
  };

  // With less memory, the chunks first become smaller, such that all threads
  // still have enough of them.
  options =
      vocabularyMergeOptions(3, large, MemorySize::megabytes(20 * parallelism));
  EXPECT_EQ(options.maxNumChunksInFlight, maxInFlight);
  EXPECT_LT(inputPerChunk(options), maxInput * 3 / 4);
  // The minimal size is reached, so there are fewer chunks in flight.
  options =
      vocabularyMergeOptions(3, large, MemorySize::megabytes(5 * parallelism));
  EXPECT_LT(options.maxNumChunksInFlight, maxInFlight);
  EXPECT_GE(options.maxNumChunksInFlight, 1u);
  EXPECT_NEAR(static_cast<double>(inputPerChunk(options)),
              static_cast<double>(maxInput) / 4, 1e4);

  // The chunks in flight fit into the memory, but also make use of it.
  for (size_t megabytesPerThread : {5, 10, 20, 40}) {
    auto memory = MemorySize::megabytes(megabytesPerThread * parallelism);
    options = vocabularyMergeOptions(3, large, memory);
    EXPECT_LT(inputInFlight(options), memory.getBytes() / 2);
    EXPECT_GT(inputInFlight(options), memory.getBytes() / 10);
  }

  // For many partial vocabularies, the chunks are larger. The memory for a
  // block of each of them is only subtracted once, and not once per chunk in
  // flight.
  const size_t numMany = 10'000;
  const auto memory =
      MemorySize::gigabytes(1) + MemorySize::megabytes(100) * parallelism;
  options = vocabularyMergeOptions(numMany, large, memory);
  EXPECT_EQ(options.maxNumChunksInFlight, maxInFlight);
  EXPECT_NEAR(static_cast<double>(inputPerChunk(options)), 4e6, 1e5);

  // With too little memory even for these blocks, the chunks get a quarter of
  // the memory.
  options = vocabularyMergeOptions(numMany, large, MemorySize::megabytes(100));
  EXPECT_NEAR(static_cast<double>(inputPerChunk(options)), 1e6, 1e4);
  EXPECT_GT(inputInFlight(options), 25'000'000u / 10);
  EXPECT_LT(inputInFlight(options), 25'000'000u);
}

// Test that the memory of the vocabulary merge is split between the chunks of
// the merge and the data behind it, without losing or adding any byte.
TEST(IndexVocabularyMergerImpl, splitMemoryOfVocabularyMerge) {
  using ad_utility::MemorySize;
  using ad_utility::vocabulary_merger::splitMemoryOfVocabularyMerge;
  for (auto memory : {MemorySize::bytes(0), MemorySize::bytes(1),
                      MemorySize::bytes(1001), MemorySize::gigabytes(5)}) {
    auto [forChunks, forSegments] = splitMemoryOfVocabularyMerge(memory);
    EXPECT_EQ(forChunks + forSegments, memory);
    EXPECT_LE(forChunks, memory);
  }
  auto [forChunks, forSegments] =
      splitMemoryOfVocabularyMerge(MemorySize::gigabytes(4));
  EXPECT_EQ(forChunks,
            MemorySize::gigabytes(4) * VOCAB_MERGER_MEMORY_SHARE_OF_CHUNKS);
  EXPECT_GT(forSegments, MemorySize::bytes(0));
}
