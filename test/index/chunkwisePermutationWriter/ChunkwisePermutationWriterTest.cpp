// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <boost/asio/use_future.hpp>
#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "../../util/GTestHelpers.h"
#include "../../util/PermutationPairTestHelpers.h"
#include "../../util/TestException.h"
#include "index/chunkwisePermutationWriter/Options.h"

// The tests of the chunkwise permutation writer that are specific to it: many
// chunks, relations that span several chunks, the serial merge, failing
// callbacks, and the interface of the sink driven directly (invalid arguments,
// exceptions and stops from the merge, failing operations of a chunk). The
// tests that apply to both the classical and the chunkwise writer are
// parameterized in `test/index/PermutationPairWriterTest.cpp`.
//
// NOTE: The chunkwise writer needs the parallel merge, which only exists in the
// C++20 mode of the build.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

namespace {
using namespace permutationPairTestHelpers;

using chunkwisePermutationWriter::ChunkwisePermutationWriter;
namespace net = boost::asio;

// Run `writeAndCheck` with the chunkwise writer.
void writeAndCheckChunkwise(const TestRows& rows, const Config& config,
                            source_location l = AD_CURRENT_SOURCE_LOC()) {
  writeAndCheck(rows, config, Mode::Chunkwise, l);
}

// The number of columns and the blocksize of the writers that `makeWriter`
// creates.
constexpr size_t NUM_COLUMNS = 4;
constexpr size_t BLOCKSIZE = 20;

// Create a chunkwise writer with `numChunks` chunks for the permutations at
// `basename`, without any callbacks. The tests that use it drive the writer
// directly via the interface of the sink, instead of via a merge.
std::shared_ptr<ChunkwisePermutationWriter> makeWriter(
    size_t numChunks, const std::string& basename,
    chunkwisePermutationWriter::Options options = {},
    ql::any_io_executor executor = ad_utility::globalExecutor()) {
  auto writerAndCallback = [](const std::string& filename) {
    return CompressedRelationWriter::WriterAndCallback{
        std::make_unique<CompressedRelationWriter>(
            NUM_COLUMNS, ad_utility::File{filename, "w"}, BLOCKSIZE,
            ad_utility::testing::multiThreadExecutor()),
        [](ql::span<const CompressedRelationMetadata>) {}};
  };
  return ChunkwisePermutationWriter::create(
      numChunks, basename, writerAndCallback(basename + ".perm1"),
      writerAndCallback(basename + ".perm2"), qlever::KeyOrder{0, 1, 2, 3}, {},
      options, std::move(executor));
}

// Convert the `rows` to a block with `NUM_COLUMNS` columns.
chunkwisePermutationWriter::Block makeBlock(const TestRows& rows) {
  chunkwisePermutationWriter::Block block{
      NUM_COLUMNS, ad_utility::makeUnlimitedAllocator<Id>()};
  block.resize(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    for (size_t col = 0; col < NUM_COLUMNS; ++col) {
      block(i, col) = V(rows[i][col]);
    }
  }
  return block;
}

// Return a future that is already completed, as the `mergeCompletion` for
// `ChunkwisePermutationWriter::finish` if there is no merge.
std::future<void> completedFuture() {
  std::promise<void> promise;
  promise.set_value();
  return promise.get_future();
}
}  // namespace

// Test random rows that are split into many chunks.
TEST(ChunkwisePermutationWriter, randomRowsManyChunks) {
  writeAndCheckChunkwise(randomRows(300'000, 4, 42), Config{});
}

// Test a few small relations, then one relation that is much larger than a
// chunk, then a few small relations again.
TEST(ChunkwisePermutationWriter, relationSpanningManyChunks) {
  TestRows rows;
  for (int64_t i = 0; i < 20; ++i) {
    rows.push_back({i, i, i, 0});
  }
  for (int64_t i = 0; i < 400'000; ++i) {
    rows.push_back({100, i % 1'000, i % 777, i % 3});
  }
  for (int64_t i = 0; i < 20; ++i) {
    rows.push_back({200 + i, i, i, 0});
  }
  writeAndCheckChunkwise(rows, Config{});
}

// Test two relations that span several chunks each, separated by a single
// tiny relation, so that the boundary between the two large ones falls into a
// chunk that contains the end of the first, the tiny one, and the beginning of
// the second.
TEST(ChunkwisePermutationWriter, twoSpanningRelationsAndTinyRelationsBetween) {
  TestRows rows;
  for (int64_t i = 0; i < 150'000; ++i) {
    rows.push_back({1, i % 500, i % 333, i % 2});
  }
  rows.push_back({2, 1, 1, 0});
  for (int64_t i = 0; i < 150'000; ++i) {
    rows.push_back({3, i % 500, i % 333, i % 2});
  }
  writeAndCheckChunkwise(rows, Config{});
}

// Test a merge with a parallelism of one, which merges serially.
TEST(ChunkwisePermutationWriter, serialMergeParallelismOne) {
  Config config;
  config.parallelism_ = 1;
  writeAndCheckChunkwise(randomRows(50'000, 4, 47), config);
}

// Test that the exception of a failing callback is propagated, both if it is
// reported via `done` and if the callback throws.
TEST(ChunkwisePermutationWriter, failingCallbackPropagates) {
  for (bool throws : {false, true}) {
    Config config;
    config.failingCallbackBlock_ = 2;
    config.failingCallbackThrows_ = throws;
    ScopedIgnoreMemoryLimit ignoreMemoryLimit;
    auto [basename, cleanup] = permutationFilesWithCleanup(
        absl::StrCat(gtestCurrentTestName(), throws));
    auto rows = randomRows(100'000, 4, 48);
    AD_EXPECT_THROW_WITH_MESSAGE(
        writeRows(rows, basename, config, Mode::Chunkwise),
        ::testing::HasSubstr("callback failed"));
  }
}

namespace {
// A `ChunkHook` that checks the guarantees of the writer for the calls of a
// hook (see `chunkwisePermutationWriter::ChunkHook`). It transforms the input
// blocks by setting the graph column of all the rows to `V(0)`, passes on only
// every second block of each chunk, and an additional block of one row per
// chunk (from `finishChunk`).
struct CheckingHook : chunkwisePermutationWriter::ChunkHook {
  using Block = chunkwisePermutationWriter::Block;
  using SharedBlock = chunkwisePermutationWriter::SharedBlock;
  struct Chunk {
    std::atomic<bool> inCall_ = false;
    bool isFinished_ = false;
    size_t numBlocks_ = 0;
    std::optional<Id> lastCol0_;
  };
  std::vector<std::unique_ptr<Chunk>> chunks_;
  std::atomic<size_t> numRowsPassedOn_ = 0;
  size_t numChunksConsolidated_ = 0;

  // Return the chunk with the given `chunkIndex`, which must not be finished.
  Chunk& unfinishedChunk(size_t chunkIndex) {
    Chunk& chunk = *chunks_.at(chunkIndex);
    EXPECT_FALSE(chunk.isFinished_);
    return chunk;
  }

  void start(size_t numChunks) override {
    EXPECT_TRUE(chunks_.empty());
    for (size_t i = 0; i < numChunks; ++i) {
      chunks_.push_back(std::make_unique<Chunk>());
    }
  }

  Block transformInputBlock(size_t chunkIndex, Block block) override {
    Chunk& chunk = unfinishedChunk(chunkIndex);
    // The calls for the same chunk are never concurrent.
    EXPECT_FALSE(chunk.inCall_.exchange(true));
    // The blocks of a chunk arrive in order.
    EXPECT_FALSE(block.empty());
    if (chunk.lastCol0_.has_value()) {
      EXPECT_LE(chunk.lastCol0_->getBits(), block(0, 0).getBits());
    }
    chunk.lastCol0_ = block(block.numRows() - 1, 0);
    ql::ranges::fill(block.getColumn(ADDITIONAL_COLUMN_GRAPH_ID), V(0));
    chunk.inCall_ = false;
    return block;
  }

  SharedBlock processBlock(size_t chunkIndex, SharedBlock block) override {
    Chunk& chunk = unfinishedChunk(chunkIndex);
    EXPECT_FALSE(chunk.inCall_.exchange(true));
    // The block has been transformed before.
    EXPECT_THAT(block->getColumn(ADDITIONAL_COLUMN_GRAPH_ID),
                ::testing::Each(V(0)));
    chunk.inCall_ = false;
    if (chunk.numBlocks_++ % 2 == 1) {
      return nullptr;
    }
    numRowsPassedOn_ += block->numRows();
    return block;
  }

  SharedBlock finishChunk(size_t chunkIndex) override {
    Chunk& chunk = unfinishedChunk(chunkIndex);
    chunk.isFinished_ = true;
    numRowsPassedOn_ += 1;
    return std::make_shared<const Block>(makeBlock({{1, 2, 3, 0}}));
  }

  void consolidateChunk(size_t chunkIndex) override {
    // The chunks are consolidated in order, after they are finished.
    EXPECT_EQ(chunkIndex, numChunksConsolidated_++);
    EXPECT_TRUE(chunks_.at(chunkIndex)->isFinished_);
  }
};
}  // namespace

// Test a `ChunkHook`: the guarantees for its calls (see `CheckingHook`), the
// transformation of the input blocks, and the replacement of the blocks that
// are passed on to the callbacks.
TEST(ChunkwisePermutationWriter, hook) {
  ScopedIgnoreMemoryLimit ignoreMemoryLimit;
  auto [basename, cleanup] =
      permutationFilesWithCleanup(gtestCurrentTestName());
  auto rows = randomRows(100'000, 4, 49);
  CheckingHook hook;
  Config config;
  config.options_.hook_ = &hook;
  auto result = writeRows(rows, basename, config, Mode::Chunkwise);
  EXPECT_GT(hook.chunks_.size(), 1);
  EXPECT_EQ(hook.numChunksConsolidated_, hook.chunks_.size());
  EXPECT_EQ(result.numRowsSeenByCallbacks_, hook.numRowsPassedOn_.load());

  // The permutations contain the transformed rows.
  for (auto& row : rows) {
    row.at(ADDITIONAL_COLUMN_GRAPH_ID) = 0;
  }
  auto expected = expectedRows(rows, config.permutation_);
  EXPECT_EQ(result.result_.numDistinctCol0_, numDistinctCol0(expected));
  checkPermutation(basename + ".perm1", result.result_.blockMetadata_, expected,
                   config.numColumns_);
  checkPermutation(basename + ".perm2", result.result_.blockMetadataSwitched_,
                   twinRows(expected), config.numColumns_);
}

// Test that a writer needs at least one chunk and a (non-empty) executor.
TEST(ChunkwisePermutationWriter, invalidArguments) {
  auto [basename, cleanup] =
      permutationFilesWithCleanup(gtestCurrentTestName());
  AD_EXPECT_THROW_WITH_MESSAGE(makeWriter(0, basename),
                               ::testing::HasSubstr("at least one chunk"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeWriter(1, basename, {}, ql::any_io_executor{}),
      ::testing::HasSubstr("must not be empty"));
}

// Test the sink directly: a push after which nothing is left of the block
// (because it only consists of duplicates of the previous one) dispatches
// nothing, but the writing goes on.
TEST(ChunkwisePermutationWriter, pushOfDuplicatesOnly) {
  auto [basename, cleanup] =
      permutationFilesWithCleanup(gtestCurrentTestName());
  chunkwisePermutationWriter::Options options;
  options.removeDuplicates_ = true;
  auto writer = makeWriter(1, basename, options);
  TestRows rows{{1, 2, 3, 0}, {1, 2, 4, 0}};
  EXPECT_TRUE(writer->asyncPush(0, makeBlock(rows), net::use_future).get());
  EXPECT_TRUE(
      writer->asyncPush(0, makeBlock({rows.back()}), net::use_future).get());
  EXPECT_TRUE(writer->asyncFinishChunk(0, net::use_future).get());
  auto result = writer->finish(completedFuture());
  EXPECT_EQ(writer->numInputRows(), 3);
  checkPermutation(basename + ".perm1", result.blockMetadata_,
                   expectedRows(rows, qlever::KeyOrder{0, 1, 2, 3}),
                   NUM_COLUMNS);
}

// Test the sink directly: the first exception that the merge pushes to the
// sink is rethrown by `finish`, later ones are ignored.
TEST(ChunkwisePermutationWriter, exceptionsPushedByTheMerge) {
  auto [basename, cleanup] =
      permutationFilesWithCleanup(gtestCurrentTestName());
  auto writer = makeWriter(2, basename);
  for (const char* message : {"first failure", "second failure"}) {
    writer
        ->asyncPushException(std::make_exception_ptr(TestException{message}),
                             net::use_future)
        .get();
    EXPECT_TRUE(writer->stopRequested());
  }
  AD_EXPECT_THROW_WITH_MESSAGE(writer->finish(completedFuture()),
                               ::testing::HasSubstr("first failure"));
}

// Test the sink directly: if the merge stops the sink before all the chunks
// are done, `finish` throws.
TEST(ChunkwisePermutationWriter, stoppedByTheMerge) {
  auto [basename, cleanup] =
      permutationFilesWithCleanup(gtestCurrentTestName());
  auto writer = makeWriter(2, basename);
  writer->asyncStop(net::use_future).get();
  EXPECT_TRUE(writer->stopRequested());
  // After the stop, the operations of the chunks do nothing.
  EXPECT_FALSE(
      writer->asyncPush(0, makeBlock({{1, 2, 3, 0}}), net::use_future).get());
  EXPECT_FALSE(writer->asyncFinishChunk(0, net::use_future).get());
  EXPECT_THROW(writer->finish(completedFuture()),
               ad_utility::ThreadSafeReorderBufferStopped);
}

// Test the sink directly: an exception of the operation of a chunk stops the
// writer and is rethrown by `finish`. The operations fail because of an input
// block with the wrong number of columns, and because of an invalid chunk
// index.
TEST(ChunkwisePermutationWriter, failingOperationOfChunk) {
  auto [basename, cleanup] =
      permutationFilesWithCleanup(gtestCurrentTestName());
  {
    auto writer = makeWriter(2, basename);
    chunkwisePermutationWriter::Block block{
        NUM_COLUMNS - 1, ad_utility::makeUnlimitedAllocator<Id>()};
    block.resize(1);
    EXPECT_FALSE(writer->asyncPush(0, std::move(block), net::use_future).get());
    EXPECT_TRUE(writer->stopRequested());
    EXPECT_ANY_THROW(writer->finish(completedFuture()));
  }
  {
    auto writer = makeWriter(2, basename);
    EXPECT_FALSE(writer->asyncFinishChunk(2, net::use_future).get());
    EXPECT_TRUE(writer->stopRequested());
    EXPECT_THROW(writer->finish(completedFuture()), std::out_of_range);
  }
}

// Test that `toConcurrentBlockCallback` invokes the wrapped callback for each
// block and then `done` exactly once, with `nullptr` if the callback succeeds
// and with the exception of the callback if it throws.
TEST(ChunkwisePermutationWriter, toConcurrentBlockCallback) {
  using chunkwisePermutationWriter::Block;
  using chunkwisePermutationWriter::DoneCallback;

  // Return a block with `numRows` rows.
  auto makeBlock = [](size_t numRows) {
    auto block = std::make_shared<Block>(
        NUM_COLUMNS, ad_utility::makeUnlimitedAllocator<Id>());
    block->resize(numRows);
    return block;
  };

  // The wrapped callback sums up the sizes of the blocks (so its state is kept
  // across invocations) and throws for an empty block.
  size_t numRowsSeen = 0;
  auto callback = chunkwisePermutationWriter::toConcurrentBlockCallback(
      [&numRowsSeen](const Block& block) {
        if (block.empty()) {
          throw std::runtime_error("empty block");
        }
        numRowsSeen += block.numRows();
      });

  // Each `done` callback appends the exception that it is invoked with to
  // `doneResults`.
  std::vector<std::exception_ptr> doneResults;
  auto makeDone = [&doneResults]() -> DoneCallback {
    return [&doneResults](std::exception_ptr e) {
      doneResults.push_back(std::move(e));
    };
  };

  // Two successful invocations: both blocks are seen and each `done` is
  // invoked with `nullptr`.
  callback(makeBlock(3), makeDone());
  callback(makeBlock(4), makeDone());
  EXPECT_EQ(numRowsSeen, 7);
  ASSERT_EQ(doneResults.size(), 2);
  EXPECT_EQ(doneResults[0], nullptr);
  EXPECT_EQ(doneResults[1], nullptr);

  // A throwing invocation: the exception does not escape, but is passed to
  // `done`.
  callback(makeBlock(0), makeDone());
  EXPECT_EQ(numRowsSeen, 7);
  ASSERT_EQ(doneResults.size(), 3);
  ASSERT_NE(doneResults[2], nullptr);
  AD_EXPECT_THROW_WITH_MESSAGE(std::rethrow_exception(doneResults[2]),
                               ::testing::HasSubstr("empty block"));
}

#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
