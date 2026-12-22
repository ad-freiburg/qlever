// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "./util/LocalVocabTestHelpers.h"
#include "engine/ResultPrefix.h"
#include "util/IdTableHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/TransparentFunctors.h"

using ad_utility::testing::makeLocalVocab;

namespace {
using IdTableVocabPair = Result::IdTableVocabPair;

// Return a lazy `Result` that is sorted by `sortedBy` and yields `numBlocks`
// copies of `block`, each with a local vocab that contains `word`.
Result makeLazyResult(const IdTable& block, size_t numBlocks,
                      const std::vector<ColumnIndex>& sortedBy,
                      const std::string& word = "word") {
  std::vector<IdTableVocabPair> pairs;
  for (size_t i = 0; i < numBlocks; ++i) {
    auto localVocab = makeLocalVocab();
    localVocab.getIndexAndAddIfNotContained(
        LocalVocabEntry::literalWithoutQuotes(
            word, ad_utility::testing::getQec()->getLocalVocabContext()));
    pairs.emplace_back(block.clone(), std::move(localVocab));
  }
  return Result{Result::LazyResult{std::move(pairs)},
                qlm::vector<ColumnIndex>{
                    sortedBy.begin(), sortedBy.end(),
                    ad_utility::makeUnlimitedAllocator<ColumnIndex>()}};
}

// Consume the lazy `result` and return the concatenation of its blocks.
IdTable consume(const Result& result) {
  return aggregateTables(result.idTables(), 2).first;
}

// Return `numBlocks` copies of `block`, concatenated into a single `IdTable`.
IdTable repeatBlock(const IdTable& block, size_t numBlocks) {
  IdTable expected{block.numColumns(),
                   ad_utility::makeUnlimitedAllocator<Id>()};
  for (size_t i = 0; i < numBlocks; ++i) {
    expected.insertAtEnd(block);
  }
  return expected;
}

// A matcher for a local vocab that contains the literal `word`.
auto containsWord(const std::string& word) {
  return ::testing::Contains(LocalVocabEntry::literalWithoutQuotes(
      word, ad_utility::testing::getQec()->getLocalVocabContext()));
}

// All blocks are equal, so they are sorted by the first column.
IdTable makeBlock() { return makeIdTableFromVector({{1, 7}, {1, 6}}); }

// The allocator that is passed to the `ResultPrefix`.
ad_utility::AllocatorWithLimit<Id> alloc() {
  return ad_utility::testing::makeAllocator();
}

}  // namespace

// Test the reading of a `ResultPrefix` and its lazy continuation. Note that the
// limit can be exceeded by the size of one block.
TEST(ResultPrefix, readAndContinueLazily) {
  auto block = makeBlock();
  for (size_t numBlocks : {0, 1, 2, 3, 5}) {
    for (size_t maxNumMaterializedRows : {0, 1, 2, 3, 4, 100}) {
      auto input = makeLazyResult(block, numBlocks, {0});
      ResultPrefix prefix{input, 2, maxNumMaterializedRows, alloc(),
                          ad_utility::noop};
      size_t expectedNumBlocksRead =
          std::min(numBlocks, maxNumMaterializedRows / 2 + 1);
      EXPECT_EQ(prefix.numMaterializedRows(), 2 * expectedNumBlocksRead);
      bool fits = 2 * numBlocks <= maxNumMaterializedRows;
      EXPECT_EQ(prefix.fitsIntoLimit(maxNumMaterializedRows), fits);
      EXPECT_THAT(prefix.sortedBy(), ::testing::ElementsAre(0));

      // The lazy continuation yields all the blocks of the input.
      auto lazy = std::move(prefix).toLazyResult();
      EXPECT_THAT(lazy.sortedBy(), ::testing::ElementsAre(0));
      EXPECT_EQ(consume(lazy), repeatBlock(block, numBlocks));
    }
  }
}

// Test that concatenating the blocks requires that the input is exhausted, and
// merges the local vocabs.
TEST(ResultPrefix, concatenateMaterializedBlocks) {
  auto block = makeBlock();

  // An input that fits into the limit is concatenated into a single table.
  {
    auto input = makeLazyResult(block, 2, {0}, "abc");
    ResultPrefix prefix{input, 2, 100, alloc(), ad_utility::noop};
    ASSERT_TRUE(prefix.fitsIntoLimit(100));
    auto [table, localVocab] =
        std::move(prefix).concatenateMaterializedBlocks(ad_utility::noop);
    EXPECT_EQ(table, repeatBlock(block, 2));
    EXPECT_THAT(localVocab.getAllWordsForTesting(), containsWord("abc"));
  }

  // An input that was not exhausted cannot be concatenated.
  {
    auto input = makeLazyResult(block, 3, {0});
    ResultPrefix prefix{input, 2, 1, alloc(), ad_utility::noop};
    ASSERT_FALSE(prefix.fitsIntoLimit(1));
    EXPECT_ANY_THROW(
        std::move(prefix).concatenateMaterializedBlocks(ad_utility::noop));
  }

  // The same holds for `toFullyMaterializedResult`.
  {
    auto input = makeLazyResult(block, 3, {0});
    ResultPrefix prefix{input, 2, 1, alloc(), ad_utility::noop};
    EXPECT_ANY_THROW(
        std::move(prefix).toFullyMaterializedResult(ad_utility::noop));
  }
}

// Test that `remainder` and `moveMaterializedBlocks` give access to the unread
// and the read blocks.
TEST(ResultPrefix, remainderAndMaterializedBlocks) {
  // Three blocks of two rows each and a limit of one row, so that only the
  // first block is read.
  auto input = makeLazyResult(makeBlock(), 3, {0});
  ResultPrefix prefix{input, 2, 1, alloc(), ad_utility::noop};

  // The remainder yields the other two blocks.
  size_t numRemainingBlocks = 0;
  for ([[maybe_unused]] auto& pair : prefix.remainder()) {
    ++numRemainingBlocks;
  }
  EXPECT_EQ(numRemainingBlocks, 2);
  EXPECT_EQ(std::move(prefix).moveMaterializedBlocks().size(), 1);
}

// Test that the cancellation is checked after each block.
TEST(ResultPrefix, cancellationIsChecked) {
  // Three blocks that all fit into the limit, so there is one check per block
  // and one when the end of the input is reached.
  auto input = makeLazyResult(makeBlock(), 3, {0});
  size_t numChecks = 0;
  ResultPrefix prefix{input, 2, 100, alloc(), [&numChecks]() { ++numChecks; }};
  EXPECT_EQ(numChecks, 4);
}

// Test that each block that is read must have the number of columns that was
// passed to the constructor.
TEST(ResultPrefix, numColumnsIsChecked) {
  auto input = makeLazyResult(makeBlock(), 3, {0});
  EXPECT_ANY_THROW((ResultPrefix{input, 3, 100, alloc(), ad_utility::noop}));
}

// Test that a materialized `Result` keeps the sort order and the local vocab.
TEST(ResultPrefix, materialize) {
  auto block = makeBlock();
  auto expectMaterialized = [&block](const Result& result) {
    ASSERT_TRUE(result.isFullyMaterialized());
    EXPECT_EQ(result.idTableView(), repeatBlock(block, 3));
    EXPECT_THAT(result.sortedBy(), ::testing::ElementsAre(0));
    EXPECT_THAT(result.localVocab().getAllWordsForTesting(),
                containsWord("abc"));
  };

  // Materialize a prefix that contains the complete input.
  {
    auto input = makeLazyResult(block, 3, {0}, "abc");
    ResultPrefix prefix{input, 2, 100, alloc(), ad_utility::noop};
    expectMaterialized(
        std::move(prefix).toFullyMaterializedResult(ad_utility::noop));
  }

  // Materialize the lazy input directly.
  {
    auto input = makeLazyResult(block, 3, {0}, "abc");
    expectMaterialized(
        ResultPrefix::materialize(input, 2, alloc(), ad_utility::noop));
  }
}
