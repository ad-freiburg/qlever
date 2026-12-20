// Copyright 2023 - 2025 The QLever Authors, in particular:
//
// 2023 - 2025 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2024 - 2025 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include "./util/AllocatorTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "index/CompressedRelationMetadata.h"
#include "index/DeltaTriples.h"
#include "index/IndexImpl.h"
#include "index/LocatedTriples.h"
#include "index/Permutation.h"
#include "index/TripleComponentConversions.h"
#include "parser/RdfParser.h"
#include "parser/Tokenizer.h"

namespace {
auto V = ad_utility::testing::VocabId;
// A default graph used in this test.
int g = 123948;

void addGraphColumn(IdTable& block) {
  block.addEmptyColumn();
  ql::ranges::fill(block.getColumn(block.numColumns() - 1), V(g));
}

auto IT = [](const auto& c1, const auto& c2, const auto& c3, int graph = g) {
  return IdTriple{std::array<Id, 4>{V(c1), V(c2), V(c3), V(graph)}};
};
auto PT = [](const auto& c1, const auto& c2, const auto& c3, int graph = g) {
  return CompressedBlockMetadata::PermutedTriple{V(c1), V(c2), V(c3), V(graph)};
};
auto CBM = [](const auto firstTriple, const auto lastTriple,
              CompressedBlockMetadata::GraphInfo graphs = std::nullopt) {
  size_t dummyBlockIndex = 0;
  return CompressedBlockMetadata{
      {{}, 0, firstTriple, lastTriple, std::move(graphs), false},
      dummyBlockIndex};
};

auto numBlocks =
    [](size_t numBlocks) -> testing::Matcher<const LocatedTriplesPerBlock&> {
  return AD_PROPERTY(LocatedTriplesPerBlock, LocatedTriplesPerBlock::numBlocks,
                     testing::Eq(numBlocks));
};

auto numTriplesTotal =
    [](size_t numTriples) -> testing::Matcher<const LocatedTriplesPerBlock&> {
  return AD_PROPERTY(LocatedTriplesPerBlock, numTriplesForTesting,
                     testing::Eq(numTriples));
};

auto numTriplesInBlock = [](size_t blockIndex,
                            NumAddedAndDeleted insertsAndDeletes)
    -> testing::Matcher<const LocatedTriplesPerBlock&> {
  return testing::ResultOf(
      absl::StrCat(".numTriplesTotal(", std::to_string(blockIndex), ")"),
      [blockIndex](const LocatedTriplesPerBlock& ltpb) {
        return ltpb.numTriples(blockIndex);
      },
      testing::Eq(insertsAndDeletes));
};

auto numTriplesBlockwise =
    [](const ad_utility::HashMap<size_t, NumAddedAndDeleted>&
           numTriplesBlockwise)
    -> testing::Matcher<const LocatedTriplesPerBlock&> {
  auto blockMatchers = ad_utility::transform(
      numTriplesBlockwise,
      [](auto p) -> testing::Matcher<const LocatedTriplesPerBlock&> {
        auto [blockIndex, insertsAndDeletes] = p;
        return numTriplesInBlock(blockIndex, insertsAndDeletes);
      });
  return testing::AllOfArray(blockMatchers);
};

const qlever::KeyOrder keyOrder{0, 1, 2, 3};
}  // namespace

// Fixture with helper functions.
class LocatedTriplesTest : public ::testing::Test {
 protected:
  // Make `LocatedTriplesPerBlock` from a list of `LocatedTriple` objects (the
  // order in which the objects are given does not matter).
  LocatedTriplesPerBlock makeLocatedTriplesPerBlock(
      const std::vector<LocatedTriple>& locatedTriples) {
    LocatedTriplesPerBlock result;
    result.add(locatedTriples);
    result.consolidateAllBlocks();
    return result;
  }

  // Return the located triples of the block with the given index by value
  // (the block must have located triples).
  static std::vector<LocatedTriple> locatedTriplesOfBlock(
      const LocatedTriplesPerBlock& ltpb, size_t blockIndex) {
    std::vector<LocatedTriple> result;
    for (const LocatedTripleRef& lt :
         ltpb.getUpdatesIfPresent(blockIndex).value().getSortedView()) {
      result.push_back({blockIndex, lt.triple(), lt.insertOrDelete()});
    }
    return result;
  }
};

// Test the check whether a range of blocks has located triples.
TEST_F(LocatedTriplesTest, containsLocatedTriplesInBlockRange) {
  // Located triples in the blocks 2, 5 and 9. Both ends of a range are
  // inclusive.
  using LT = LocatedTriple;
  auto ltpb = makeLocatedTriplesPerBlock(
      {LT{2, IT(10, 1, 0), true}, LT{5, IT(20, 4, 0), true},
       LT{5, IT(21, 5, 0), false}, LT{9, IT(30, 6, 0), true}});

  // A range with at most three blocks is checked block by block.
  EXPECT_TRUE(ltpb.containsLocatedTriplesInBlockRange(2, 2));
  EXPECT_TRUE(ltpb.containsLocatedTriplesInBlockRange(3, 5));
  EXPECT_FALSE(ltpb.containsLocatedTriplesInBlockRange(3, 4));

  // A larger range is checked via the blocks with located triples.
  EXPECT_TRUE(ltpb.containsLocatedTriplesInBlockRange(6, 9));
  EXPECT_TRUE(ltpb.containsLocatedTriplesInBlockRange(9, 12));
  EXPECT_FALSE(ltpb.containsLocatedTriplesInBlockRange(10, 100));

  // An inverted range is rejected.
  EXPECT_ANY_THROW(ltpb.containsLocatedTriplesInBlockRange(3, 2));
}

// Test the method that counts the number of `LocatedTriple's in a block.
TEST_F(LocatedTriplesTest, numTriplesInBlock) {
  auto locatedTriplesInBlock = [](const size_t blockIndex,
                                  const std::vector<LocatedTriple>& expectedLTs)
      -> testing::Matcher<const LocatedTriplesPerBlock&> {
    return testing::ResultOf(
        absl::StrCat(".map_.at(", std::to_string(blockIndex), ")"),
        [blockIndex](const LocatedTriplesPerBlock& ltpb) {
          return locatedTriplesOfBlock(ltpb, blockIndex);
        },
        testing::ElementsAreArray(expectedLTs));
  };

  auto locatedTriplesAre =
      [&locatedTriplesInBlock](
          const ad_utility::HashMap<size_t, std::vector<LocatedTriple>>&
              locatedTriplesBlockwise) {
        auto blockMatchers = ad_utility::transform(
            locatedTriplesBlockwise,
            [&locatedTriplesInBlock](
                auto p) -> testing::Matcher<const LocatedTriplesPerBlock&> {
              auto [blockIndex, expectedLTs] = p;
              return locatedTriplesInBlock(blockIndex, expectedLTs);
            });
        // The macro does not work with templated types.
        using HashMapType =
            ad_utility::HashMap<size_t,
                                ad_utility::CopyOnWritePtr<LocatedTriples>>;
        return testing::AllOf(
            AD_FIELD(LocatedTriplesPerBlock, map_,
                     AD_PROPERTY(HashMapType, size,
                                 testing::Eq(locatedTriplesBlockwise.size()))),
            testing::AllOfArray(blockMatchers));
      };
  using LT = LocatedTriple;

  std::vector<CompressedBlockMetadata> metadata{
      CBM(PT(5, 1, 1), PT(15, 1, 1)), CBM(PT(15, 1, 2), PT(25, 1, 1)),
      CBM(PT(25, 1, 2), PT(30, 1, 1)), CBM(PT(30, 1, 2), PT(35, 1, 1))};
  // Set up lists of located triples for three blocks.
  auto LT1 = LT{0, IT(10, 1, 0), false};
  auto LT2 = LT{0, IT(10, 2, 1), false};
  auto LT3 = LT{0, IT(11, 3, 0), true};
  auto LT4 = LT{1, IT(20, 4, 0), true};
  auto LT5 = LT{1, IT(21, 5, 0), true};
  auto LT6 = LT{3, IT(30, 6, 0), true};
  auto LT7 = LT{3, IT(32, 7, 0), false};
  auto LT8 = LT{2, IT(25, 5, 0), true};
  auto LT9 = LT{3, IT(31, 6, 1), false};
  auto locatedTriplesPerBlock =
      makeLocatedTriplesPerBlock({LT1, LT2, LT3, LT4, LT5, LT6, LT7});
  locatedTriplesPerBlock.setOriginalMetadata(metadata);

  EXPECT_THAT(locatedTriplesPerBlock, numBlocks(3));
  EXPECT_THAT(locatedTriplesPerBlock, numTriplesTotal(7));
  EXPECT_THAT(locatedTriplesPerBlock,
              numTriplesBlockwise({{0, {3, 3}}, {1, {2, 2}}, {3, {2, 2}}}));
  EXPECT_THAT(locatedTriplesPerBlock, locatedTriplesAre({{0, {{LT1, LT2, LT3}}},
                                                         {1, {{LT4, LT5}}},
                                                         {3, {{LT6, LT7}}}}));

  locatedTriplesPerBlock.add(std::vector{LT8, LT9});
  locatedTriplesPerBlock.consolidateAllBlocks();

  EXPECT_THAT(locatedTriplesPerBlock, numBlocks(4));
  EXPECT_THAT(locatedTriplesPerBlock, numTriplesTotal(9));
  EXPECT_THAT(locatedTriplesPerBlock,
              numTriplesBlockwise(
                  {{0, {3, 3}}, {1, {2, 2}}, {2, {1, 1}}, {3, {3, 3}}}));
  EXPECT_THAT(locatedTriplesPerBlock,
              locatedTriplesAre({{0, {{LT1, LT2, LT3}}},
                                 {1, {{LT4, LT5}}},
                                 {2, {{LT8}}},
                                 {3, {{LT6, LT9, LT7}}}}));

  locatedTriplesPerBlock.erase(2, LT8);
  locatedTriplesPerBlock.updateAugmentedMetadata();

  EXPECT_THAT(locatedTriplesPerBlock, numBlocks(3));
  EXPECT_THAT(locatedTriplesPerBlock, numTriplesTotal(8));
  EXPECT_THAT(locatedTriplesPerBlock,
              numTriplesBlockwise(
                  {{0, {3, 3}}, {1, {2, 2}}, {2, {0, 0}}, {3, {3, 3}}}));
  EXPECT_THAT(
      locatedTriplesPerBlock,
      locatedTriplesAre(
          {{0, {{LT1, LT2, LT3}}}, {1, {{LT4, LT5}}}, {3, {{LT6, LT9, LT7}}}}));

  // Erasing in a block that does not exist, raises an exception.
  EXPECT_THROW(locatedTriplesPerBlock.erase(100, LT9), ad_utility::Exception);
  locatedTriplesPerBlock.updateAugmentedMetadata();

  // Nothing changed.
  EXPECT_THAT(locatedTriplesPerBlock, numBlocks(3));
  EXPECT_THAT(locatedTriplesPerBlock, numTriplesTotal(8));
  EXPECT_THAT(locatedTriplesPerBlock,
              numTriplesBlockwise(
                  {{0, {3, 3}}, {1, {2, 2}}, {2, {0, 0}}, {3, {3, 3}}}));
  EXPECT_THAT(
      locatedTriplesPerBlock,
      locatedTriplesAre(
          {{0, {{LT1, LT2, LT3}}}, {1, {{LT4, LT5}}}, {3, {{LT6, LT9, LT7}}}}));

  locatedTriplesPerBlock.erase(3, LT9);
  locatedTriplesPerBlock.updateAugmentedMetadata();

  EXPECT_THAT(locatedTriplesPerBlock, numBlocks(3));
  EXPECT_THAT(locatedTriplesPerBlock, numTriplesTotal(7));
  EXPECT_THAT(locatedTriplesPerBlock,
              numTriplesBlockwise(
                  {{0, {3, 3}}, {1, {2, 2}}, {2, {0, 0}}, {3, {2, 2}}}));
  EXPECT_THAT(locatedTriplesPerBlock, locatedTriplesAre({{0, {{LT1, LT2, LT3}}},
                                                         {1, {{LT4, LT5}}},
                                                         {3, {{LT6, LT7}}}}));

  locatedTriplesPerBlock.clear();

  EXPECT_THAT(locatedTriplesPerBlock, numBlocks(0));
  EXPECT_THAT(locatedTriplesPerBlock, numTriplesTotal(0));
  EXPECT_THAT(locatedTriplesPerBlock,
              numTriplesBlockwise(
                  {{1, {0, 0}}, {2, {0, 0}}, {3, {0, 0}}, {4, {0, 0}}}));
  EXPECT_THAT(locatedTriplesPerBlock, locatedTriplesAre({}));
}

// Test that a copy of a `LocatedTriplesPerBlock` shares its blocks with the
// original and is not affected by later modifications of the original.
TEST_F(LocatedTriplesTest, copyOnWrite) {
  // Located triples in the blocks 2 and 5, and a copy of them.
  using LT = LocatedTriple;
  LT lt1{2, IT(10, 1, 0), true};
  LT lt2{5, IT(20, 4, 0), true};
  LT lt3{5, IT(21, 5, 0), false};
  auto original = makeLocatedTriplesPerBlock({lt1, lt2, lt3});
  auto copy = original;

  // The copy shares both blocks with the original.
  EXPECT_TRUE(original.map_.at(2).isShared());
  EXPECT_TRUE(original.map_.at(5).isShared());

  // Adding a triple to block 2 clones that block, block 5 stays shared.
  LT lt4{2, IT(11, 2, 0), false};
  original.add(std::vector{lt4});
  original.consolidateAllBlocks();
  EXPECT_FALSE(original.map_.at(2).isShared());
  EXPECT_TRUE(original.map_.at(5).isShared());
  EXPECT_THAT(locatedTriplesOfBlock(original, 2),
              testing::ElementsAre(lt1, lt4));
  EXPECT_THAT(locatedTriplesOfBlock(copy, 2), testing::ElementsAre(lt1));

  // Erasing all triples of block 5 removes the block from the original only.
  original.erase(5, lt2);
  original.erase(5, lt3);
  original.consolidateAllBlocks();
  EXPECT_FALSE(original.containsTriples(5));
  EXPECT_THAT(locatedTriplesOfBlock(copy, 5), testing::ElementsAre(lt2, lt3));
  EXPECT_EQ(copy.numTriplesForTesting(), 3u);
}

// Test the method that merges the matching `LocatedTriple`s from a block into
// an `IdTable`.
TEST_F(LocatedTriplesTest, mergeTriples) {
  using LT = LocatedTriple;
  std::vector<CompressedBlockMetadata> emptyMetadata;

  // Merge the `LocatesTriples` into a block with 3 index columns.
  {
    IdTable block = makeIdTableFromVector({
        {1, 10, 10},  // Row 0
        {2, 15, 20},  // Row 1
        {2, 15, 30},  // Row 2
        {2, 20, 10},  // Row 3
        {2, 30, 20},  // Row 4
        {3, 30, 30}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 5, 10), true},    // Insert before row 0
        LT{1, IT(1, 10, 10), false},  // Delete row 0
        LT{1, IT(1, 10, 11), true},   // Insert before row 1
        LT{1, IT(2, 11, 10), true},   // Insert before row 1
        LT{1, IT(2, 30, 10), true},   // Insert before row 4
        LT{1, IT(2, 30, 20), false},  // Delete row 4
        LT{1, IT(3, 30, 25), false},  // Delete non-existent row
        LT{1, IT(3, 30, 30), false},  // Delete row 5
        LT{1, IT(4, 10, 10), true},   // Insert after row 5
    });
    IdTable resultExpected = makeIdTableFromVector({
        {1, 5, 10},   // LT 1
        {1, 10, 11},  // LT 2
        {2, 11, 10},  // LT 3
        {2, 15, 20},  // orig. Row 1
        {2, 15, 30},  // orig. Row 2
        {2, 20, 10},  // orig. Row 3
        {2, 30, 10},  // LT 4
        {4, 10, 10}   // LT 7
    });

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, false);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));

    // Run the same test with a constant graph column that is part of the
    // result.
    addGraphColumn(block);
    addGraphColumn(resultExpected);
    merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merge the `LocatesTriples` into a block with 2 index columns. This may
  // happen if all triples in a block have the same value for the first column.
  {
    IdTable block = makeIdTableFromVector({
        {10, 10},  // Row 0
        {15, 20},  // Row 1
        {15, 30},  // Row 2
        {20, 10},  // Row 3
        {30, 20},  // Row 4
        {30, 30}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 10, 10), false},  // Delete row 0
        LT{1, IT(1, 10, 11), true},   // Insert before row 1
        LT{1, IT(1, 11, 10), true},   // Insert before row 1
        LT{1, IT(1, 21, 11), true},   // Insert before row 4
        LT{1, IT(1, 30, 10), true},   // Insert before row 4
        LT{1, IT(1, 30, 20), false},  // Delete row 4
        LT{1, IT(1, 30, 25), false},  // Delete non-existent row
        LT{1, IT(1, 30, 30), false}   // Delete row 5
    });
    IdTable resultExpected = makeIdTableFromVector({
        {10, 11},  // LT 2
        {11, 10},  // LT 3
        {15, 20},  // orig. Row 1
        {15, 30},  // orig. Row 2
        {20, 10},  // orig. Row 3
        {21, 11},  // LT 4
        {30, 10}   // LT 5
    });

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 2, false);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));

    // Run the same test with a constant graph column that is part of the
    // result.
    addGraphColumn(block);
    addGraphColumn(resultExpected);
    merged = locatedTriplesPerBlock.mergeTriples(1, block, 2, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merge the `LocatesTriples` into a block with 1 index column.
  {
    IdTable block = makeIdTableFromVector({
        {10},  // Row 0
        {11},  // Row 1
        {12},  // Row 2
        {20},  // Row 3
        {23},  // Row 4
        {30}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 10, 12), false},  // Delete row 2
        LT{1, IT(1, 10, 13), true},   // Insert before row 3
    });
    IdTable resultExpected = makeIdTableFromVector({
        {10},  // orig. Row 0
        {11},  // orig. Row 1
        {13},  // LT 2
        {20},  // orig. Row 3
        {23},  // orig. Row 4
        {30}   // orig. Row 5
    });

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 1, false);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));

    // Run the same test with a constant graph column that is part of the
    // result.
    addGraphColumn(block);
    addGraphColumn(resultExpected);
    merged = locatedTriplesPerBlock.mergeTriples(1, block, 1, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Inserting a Triple that already exists should have no effect.
  {
    IdTable block = makeIdTableFromVector({{1, 2, 3}, {1, 3, 5}, {1, 7, 9}});
    auto locatedTriplesPerBlock =
        makeLocatedTriplesPerBlock({LT{1, IT(1, 3, 5), true}});
    IdTable resultExpected = block.clone();

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, false);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));

    // Run the same test with a constant graph column that is part of the
    // result.
    addGraphColumn(block);
    addGraphColumn(resultExpected);
    merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Inserting a Triple that already exists should have no effect.
  {
    IdTable block = makeIdTableFromVector({{1, 2, 3}, {1, 3, 5}, {1, 7, 9}});
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock(
        {LT{1, IT(1, 2, 4), false}, LT{1, IT(1, 2, 5), false},
         LT{1, IT(1, 3, 5), false}});
    IdTable resultExpected = makeIdTableFromVector({{1, 2, 3}, {1, 7, 9}});

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, false);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));

    // Run the same test with a constant graph column that is part of the
    // result.
    addGraphColumn(block);
    addGraphColumn(resultExpected);
    merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merging if the block has additional columns.
  {
    auto IntId = ad_utility::testing::IntId;
    auto UndefId = ad_utility::testing::UndefId;

    IdTable block = makeIdTableFromVector({{1, 2, 3, IntId(10), IntId(11)},
                                           {1, 3, 5, IntId(12), IntId(11)},
                                           {1, 7, 9, IntId(13), IntId(14)}});
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock(
        {LT{1, IT(1, 3, 5), false}, LT{1, IT(1, 3, 6), true}});
    IdTable resultExpected =
        makeIdTableFromVector({{1, 2, 3, IntId(10), IntId(11)},
                               {1, 3, 6, UndefId(), UndefId()},
                               {1, 7, 9, IntId(13), IntId(14)}});

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, false);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));

    // Run the same test with a constant graph column that is part of the
    // result.
    addGraphColumn(block);
    addGraphColumn(resultExpected);
    block.setColumnSubset(std::array<ColumnIndex, 6>{0u, 1u, 2u, 5u, 3u, 4u});
    resultExpected.setColumnSubset(
        std::array<ColumnIndex, 6>{0u, 1u, 2u, 5u, 3u, 4u});
    merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merging for a block that has no located triples returns an error.
  {
    IdTable block = makeIdTableFromVector({
        {4, 10, 10},  // Row 0
        {5, 15, 20},  // Row 1
        {5, 15, 30},  // Row 2
        {5, 20, 10},  // Row 3
        {5, 30, 20},  // Row 4
        {6, 30, 30}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 5, 10), true},    // Insert before row 0
        LT{1, IT(1, 10, 10), false},  // Delete row 0
        LT{1, IT(1, 10, 11), true},   // Insert before row 1
        LT{1, IT(2, 11, 10), true},   // Insert before row 1
        LT{1, IT(2, 30, 10), true},   // Insert before row 4
        LT{1, IT(2, 30, 20), false},  // Delete row 4
        LT{1, IT(3, 30, 30), false},  // Delete row 5
        LT{1, IT(4, 10, 10), true},   // Insert after row 5
    });

    EXPECT_THROW(locatedTriplesPerBlock.mergeTriples(2, block, 3, false),
                 ad_utility::Exception);
  }

  // There cannot be fewer index columns in the block than there are columns in
  // total.
  {
    IdTable block = makeIdTableFromVector({
        {10, 10},  // Row 0
        {15, 20},  // Row 1
        {15, 30},  // Row 2
        {20, 10},  // Row 3
        {30, 20},  // Row 4
        {30, 30}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 5, 10), true},    // Insert before row 0
        LT{1, IT(1, 10, 10), false},  // Delete row 0
        LT{1, IT(1, 10, 11), true},   // Insert before row 1
        LT{1, IT(2, 11, 10), true},   // Insert before row 1
        LT{1, IT(2, 30, 10), true},   // Insert before row 4
        LT{1, IT(2, 30, 20), false},  // Delete row 4
        LT{1, IT(3, 30, 25), false},  // Delete non-existent row
        LT{1, IT(3, 30, 30), false},  // Delete row 5
        LT{1, IT(4, 10, 10), true},   // Insert after row 5
    });
    EXPECT_THROW(locatedTriplesPerBlock.mergeTriples(1, block, 3, false),
                 ad_utility::Exception);
  }

  // There can be at most 3 index columns.
  {
    IdTable block = makeIdTableFromVector({
        {1, 10, 10},  // Row 0
        {2, 15, 20},  // Row 1
        {2, 15, 30},  // Row 2
        {2, 20, 10},  // Row 3
        {2, 30, 20},  // Row 4
        {3, 30, 30}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 5, 10), true},    // Insert before row 0
        LT{1, IT(1, 10, 10), false},  // Delete row 0
        LT{1, IT(1, 10, 11), true},   // Insert before row 1
        LT{1, IT(2, 11, 10), true},   // Insert before row 1
        LT{1, IT(2, 30, 10), true},   // Insert before row 4
        LT{1, IT(2, 30, 20), false},  // Delete row 4
        LT{1, IT(3, 30, 25), false},  // Delete non-existent row
        LT{1, IT(3, 30, 30), false},  // Delete row 5
        LT{1, IT(4, 10, 10), true},   // Insert after row 5
    });
    EXPECT_THROW(locatedTriplesPerBlock.mergeTriples(1, block, 4, false),
                 ad_utility::Exception);
  }

  // There has to be at least one index row.
  {
    IdTable block = makeIdTableFromVector({
        {},  // Row 0
        {},  // Row 1
        {},  // Row 2
        {},  // Row 3
        {},  // Row 4
        {}   // Row 5
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 5, 10), true},   // Insert before row 0
        LT{1, IT(2, 11, 10), true},  // Insert before row 1
    });
    EXPECT_THROW(locatedTriplesPerBlock.mergeTriples(1, block, 0, false),
                 ad_utility::Exception);
  }
}

// Test the `mergeTriples` functions with inputs that contain different graphs.
TEST_F(LocatedTriplesTest, mergeTriplesWithGraph) {
  using LT = LocatedTriple;
  std::vector<CompressedBlockMetadata> emptyMetadata;

  // Merge the `LocatesTriples` into a block with 3 index columns.
  {
    IdTable block = makeIdTableFromVector({
        {1, 10, 10, 0},  // Row 0
        {2, 15, 20, 0},  // Row 1
        {2, 15, 20, 1},  // Row 2
        {2, 15, 20, 2},  // Row 3
        {2, 15, 30, 1},  // Row 4
        {2, 15, 30, 3},  // Row 5
        {3, 30, 30, 0}   // Row 6
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 5, 10, 3), true},    // Insert before row 0
        LT{1, IT(2, 15, 20, 1), false},  // Delete row 2
        LT{1, IT(2, 15, 20, 3), false},  // Delete non-existent row
        LT{1, IT(2, 15, 30, 2), true},   //  Insert between 4 and 5

    });
    IdTable resultExpected = makeIdTableFromVector({
        {1, 5, 10, 3},  // LT 0
        {1, 10, 10, 0},
        {2, 15, 20, 0},  // Row 1
        {2, 15, 20, 2},  // Row 3
        {2, 15, 30, 1},  // Row 4
        {2, 15, 30, 2},  // LT 3
        {2, 15, 30, 3},  // Row 5
        {3, 30, 30, 0}   // Row 6
    });

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merge the `LocatesTriples` into a block with 2 index columns. This may
  // happen if all triples in a block have the same value for the first column.
  {
    IdTable block = makeIdTableFromVector({
        {10, 10, 1},  // Row 0
        {15, 20, 2},  // Row 1
        {15, 30, 1},  // Row 2
        {20, 10, 2},  // Row 3
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 10, 10, 1), false},  // Delete row 0
        LT{1, IT(1, 13, 20, 3), true},   // Insert before row 1
        LT{1, IT(1, 15, 20, 1), true},   // Insert before row 1
        LT{1, IT(1, 15, 20, 2), true},   // Insert already existing row
        LT{1, IT(1, 20, 10, 1), false},  // Delete non-existent row
    });

    IdTable resultExpected = makeIdTableFromVector({{13, 20, 3},    // LT 1
                                                    {15, 20, 1},    // LT 2
                                                    {15, 20, 2},    // Row 1
                                                    {15, 30, 1},    // Row 2
                                                    {20, 10, 2}});  // Row 3

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 2, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merge the `LocatesTriples` into a block with 1 index column.
  {
    IdTable block = makeIdTableFromVector({
        {10, 0},  // Row 0
        {10, 1},  // Row 1
        {12, 1},  // Row 2
        {20, 0},  // Row 3
    });
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock({
        LT{1, IT(1, 1, 10, 1), false},  // Delete row 1
        LT{1, IT(1, 1, 12, 0), true},   // Insert before row 2
    });
    IdTable resultExpected = makeIdTableFromVector({
        {10, 0},  // Row 0
        {12, 0},  // LT 1
        {12, 1},  // Row 2
        {20, 0}   // Row 3
    });

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 1, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }

  // Merging if the block has additional columns.
  {
    auto IntId = ad_utility::testing::IntId;
    auto UndefId = ad_utility::testing::UndefId;

    IdTable block = makeIdTableFromVector({{1, 2, 3, 0, IntId(10), IntId(11)},
                                           {1, 2, 3, 2, IntId(12), IntId(11)},
                                           {1, 7, 9, 1, IntId(13), IntId(14)}});
    auto locatedTriplesPerBlock = makeLocatedTriplesPerBlock(
        {LT{1, IT(1, 2, 3, 1), true}, LT{1, IT(1, 7, 9, 1), false}});
    IdTable resultExpected =
        makeIdTableFromVector({{1, 2, 3, 0, IntId(10), IntId(11)},
                               {1, 2, 3, 1, UndefId(), UndefId()},
                               {1, 2, 3, 2, IntId(12), IntId(11)}});

    auto merged = locatedTriplesPerBlock.mergeTriples(1, block, 3, true);
    EXPECT_THAT(merged, testing::ElementsAreArray(resultExpected));
  }
}

// Test the locating of triples in a permutation using `locatedTriple`.
TEST_F(LocatedTriplesTest, locatedTriple) {
  using LT = LocatedTriple;
  // Create a vector that is automatically converted to a span. Spans can only
  // be created from initializer lists beginning with C++26.
  using Span = std::vector<CompressedBlockMetadata>;

  // Locate the following triples, some of which exist in the relation and
  // some of which do not, and which cover a variety of positions, including
  // triples that are larger than all existing triples.
  auto T1 = IT(1, 5, 10);   // Before PT1
  auto T2 = IT(1, 15, 10);  // Before PT2
  auto T3 = IT(2, 10, 10);  // Equals PT2
  auto T4 = IT(2, 14, 20);  // Before PT3
  auto T5 = IT(2, 20, 10);  // Equals PT5
  auto T6 = IT(2, 30, 30);  // Equals PT7
  auto T7 = IT(2, 30, 31);  // Before PT8
  auto T8 = IT(9, 30, 32);  // Larger than all
  std::vector<IdTriple<0>> triplesToLocate{T1, T2, T3, T4, T5, T6, T7, T8};
  std::vector<IdTriple<0>> triplesToLocateReverse{T8, T7, T6, T5,
                                                  T4, T3, T2, T1};

  auto PT1 = PT(1, 10, 10);
  auto PT2 = PT(2, 10, 10);
  auto PT3 = PT(2, 15, 20);
  auto PT4 = PT(2, 15, 30);
  auto PT5 = PT(2, 20, 10);
  auto PT6 = PT(2, 30, 20);
  auto PT7 = PT(2, 30, 30);
  auto PT8 = PT(3, 10, 10);

  ad_utility::SharedCancellationHandle handle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  {
    // Each PTn defines a block with only a single triple.
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        triplesToLocate,
        Span{CBM(PT1, PT1), CBM(PT2, PT2), CBM(PT3, PT3), CBM(PT4, PT4),
             CBM(PT5, PT5), CBM(PT6, PT6), CBM(PT7, PT7), CBM(PT8, PT8)},
        keyOrder, false, handle);
    EXPECT_THAT(locatedTriples,
                testing::ElementsAreArray(
                    {LT(0, T1, false), LT(1, T2, false), LT(1, T3, false),
                     LT(2, T4, false), LT(4, T5, false), LT(6, T6, false),
                     LT(7, T7, false), LT(8, T8, false)}));
  }

  {
    // Block 1: PT1
    // Block 2: PT2 - PT3
    // Block 3: PT4 - PT5
    // Block 4: PT6 - PT7
    // Block 8: PT8
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        triplesToLocate,
        Span{CBM(PT1, PT1), CBM(PT2, PT3), CBM(PT4, PT5), CBM(PT6, PT7),
             CBM(PT8, PT8)},
        keyOrder, true, handle);
    EXPECT_THAT(locatedTriples,
                testing::ElementsAreArray({LT(0, T1, true), LT(1, T2, true),
                                           LT(1, T3, true), LT(1, T4, true),
                                           LT(2, T5, true), LT(3, T6, true),
                                           LT(4, T7, true), LT(5, T8, true)}));
  }

  {
    // The relations (identical first column) are in a block each.
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        triplesToLocate, Span{CBM(PT1, PT1), CBM(PT2, PT7), CBM(PT8, PT8)},
        keyOrder, false, handle);
    EXPECT_THAT(locatedTriples,
                testing::ElementsAreArray(
                    {LT(0, T1, false), LT(1, T2, false), LT(1, T3, false),
                     LT(1, T4, false), LT(1, T5, false), LT(1, T6, false),
                     LT(2, T7, false), LT(3, T8, false)}));
  }

  {
    // Blocks are identical to previous test, but the triples to locate are not
    // sorted. We will probably require a sorted input later, but for now this
    // is supported.
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        triplesToLocateReverse,
        Span{CBM(PT1, PT1), CBM(PT2, PT7), CBM(PT8, PT8)}, keyOrder, false,
        handle);
    EXPECT_THAT(locatedTriples,
                testing::ElementsAreArray(
                    {LT(3, T8, false), LT(2, T7, false), LT(1, T6, false),
                     LT(1, T5, false), LT(1, T4, false), LT(1, T3, false),
                     LT(1, T2, false), LT(0, T1, false)}));
  }

  {
    // All triples are in one block.
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        triplesToLocate, Span{CBM(PT1, PT8)}, keyOrder, false, handle);
    EXPECT_THAT(locatedTriples,
                testing::ElementsAreArray(
                    {LT(0, T1, false), LT(0, T2, false), LT(0, T3, false),
                     LT(0, T4, false), LT(0, T5, false), LT(0, T6, false),
                     LT(0, T7, false), LT(1, T8, false)}));
  }
}

TEST_F(LocatedTriplesTest, augmentedMetadata) {
  // Create a vector that is automatically converted to a span.
  using Span = std::vector<IdTriple<0>>;

  {
    auto PT1 = PT(1, 10, 10);
    auto PT2 = PT(2, 10, 10);
    auto PT3 = PT(2, 15, 20);
    auto PT4 = PT(2, 15, 30);
    auto PT5 = PT(2, 20, 10);
    auto PT6 = PT(2, 30, 20);
    auto PT7 = PT(2, 30, 30);
    auto PT8 = PT(3, 10, 10);
    const std::vector<CompressedBlockMetadata> metadata = {
        CBM(PT1, PT1), CBM(PT2, PT3), CBM(PT4, PT5), CBM(PT6, PT7),
        CBM(PT8, PT8)};
    std::vector<CompressedBlockMetadata> expectedAugmentedMetadata{metadata};

    auto T1 = IT(1, 5, 10);   // Before block 0
    auto T2 = IT(2, 12, 10);  // Inside block 1
    auto T3 = IT(2, 15, 30);  // Equal PT4, beginning of block 2
    auto T4 = IT(2, 40, 30);  // Before block 4

    ad_utility::SharedCancellationHandle handle =
        std::make_shared<ad_utility::CancellationHandle<>>();

    // At the beginning the augmented metadata is equal to the block metadata.
    LocatedTriplesPerBlock locatedTriplesPerBlock;
    locatedTriplesPerBlock.setOriginalMetadata(metadata);

    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // Adding no triples does no changed the augmented metadata.
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        Span{}, metadata, keyOrder, true, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // T1 is before block 0. The beginning of block 0 changes.
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        Span{T1}, metadata, keyOrder, false, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    expectedAugmentedMetadata[0] = CBM(T1.toPermutedTriple(), PT1);
    expectedAugmentedMetadata[0].containsDuplicatesWithDifferentGraphs_ = false;
    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // T2 is inside block 1. Borders don't change.
    expectedAugmentedMetadata[1].containsDuplicatesWithDifferentGraphs_ = true;
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        Span{T2}, metadata, keyOrder, true, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // T3 is equal to PT4, the beginning of block 2. All update (update and
    // delete) add to the block borders. Borders don't change.
    expectedAugmentedMetadata[2].containsDuplicatesWithDifferentGraphs_ = false;
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        Span{T3}, metadata, keyOrder, false, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // T4 is before block 4. The beginning of block 4 changes.
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        Span{T4}, metadata, keyOrder, true, handle);
    locatedTriplesPerBlock.add(locatedTriples);
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    expectedAugmentedMetadata[4] = CBM(T4.toPermutedTriple(), PT8);
    expectedAugmentedMetadata[4].containsDuplicatesWithDifferentGraphs_ = true;
    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // Erasing the update of T4 restores the beginning of block 4.
    locatedTriplesPerBlock.erase(4, locatedTriples[0]);
    locatedTriplesPerBlock.updateAugmentedMetadata();

    expectedAugmentedMetadata[4] = CBM(PT8, PT8);
    // The block 4 has no more updates, so we restore the info about the block
    // having no duplicates from the original metadata.
    expectedAugmentedMetadata[4].containsDuplicatesWithDifferentGraphs_ = false;
    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // Clearing the updates restores the original block borders.
    locatedTriplesPerBlock.clear();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(metadata));
  }

  {
    LocatedTriplesPerBlock ltpb;
    EXPECT_THROW(ltpb.getAugmentedMetadataForTesting(), ad_utility::Exception);
  }
}

// Test the augmented metadata with more blocks than fit into one chunk: the
// metadata then comes in several chunks, and an update clones only the chunks
// of the blocks that it touches.
TEST_F(LocatedTriplesTest, augmentedMetadataInChunks) {
  // 1100 blocks, where block `i` spans the triples (i, 10, 10) to (i, 20, 20).
  std::vector<CompressedBlockMetadata> metadata;
  for (int i = 1; i <= 1100; ++i) {
    metadata.push_back(CBM(PT(i, 10, 10), PT(i, 20, 20)));
  }
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  LocatedTriplesPerBlock ltpb;
  ltpb.setOriginalMetadata(metadata);

  // Without updates, the metadata is one span of all blocks.
  auto chunks = ltpb.getAugmentedMetadata();
  ASSERT_EQ(chunks.size(), 1u);
  EXPECT_EQ(chunks[0].size(), 1100u);

  // Two inserted triples, before the blocks with index 1 and 999, change the
  // first triple of these blocks. The metadata now comes in chunks of 512.
  auto T1 = IT(2, 5, 5);
  auto T2 = IT(1000, 5, 5);
  auto located = LocatedTriple::locateTriplesInPermutation(
      std::vector<IdTriple<0>>{T1, T2}, metadata, keyOrder, true, handle);
  ltpb.add(located);
  ltpb.consolidateAllBlocks();
  ltpb.updateAugmentedMetadata();
  chunks = ltpb.getAugmentedMetadata();
  ASSERT_EQ(chunks.size(), 3u);
  EXPECT_EQ(chunks[0].size(), 512u);
  EXPECT_EQ(chunks[1].size(), 512u);
  EXPECT_EQ(chunks[2].size(), 76u);
  auto expected = metadata;
  expected[1].firstTriple_ = T1.toPermutedTriple();
  expected[999].firstTriple_ = T2.toPermutedTriple();
  // Without graph info, an insert may create duplicates in different graphs.
  expected[1].containsDuplicatesWithDifferentGraphs_ = true;
  expected[999].containsDuplicatesWithDifferentGraphs_ = true;
  EXPECT_THAT(ltpb.getAugmentedMetadataForTesting(),
              testing::ElementsAreArray(expected));

  // Erasing the triple of block 999 while a copy exists clones only the second
  // chunk and restores the original metadata of that block. The copy keeps the
  // previous metadata.
  auto copy = ltpb;
  ltpb.erase(located[1].blockIndex_, located[1]);
  ltpb.updateAugmentedMetadata();
  auto chunksAfter = ltpb.getAugmentedMetadata();
  ASSERT_EQ(chunksAfter.size(), 3u);
  EXPECT_EQ(chunksAfter[0].data(), chunks[0].data());
  EXPECT_NE(chunksAfter[1].data(), chunks[1].data());
  EXPECT_EQ(chunksAfter[2].data(), chunks[2].data());
  expected[999] = metadata[999];
  EXPECT_THAT(ltpb.getAugmentedMetadataForTesting(),
              testing::ElementsAreArray(expected));
  EXPECT_EQ(copy.getAugmentedMetadataForTesting()[999].firstTriple_,
            T2.toPermutedTriple());
}

// Test that the augmented metadata is kept up to date residually: the block
// after the last original block comes and goes with its triples, and new
// original metadata discards the augmented metadata.
TEST_F(LocatedTriplesTest, augmentedMetadataResidual) {
  using Span = std::vector<IdTriple<0>>;
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto locate = [&](const IdTriple<0>& triple,
                    const std::vector<CompressedBlockMetadata>& metadata) {
    return LocatedTriple::locateTriplesInPermutation(Span{triple}, metadata,
                                                     keyOrder, true, handle);
  };

  // Two blocks, a triple before the first block, and two triples after the
  // last block.
  auto PT1 = PT(1, 10, 10);
  auto PT2 = PT(1, 20, 20);
  auto PT3 = PT(2, 10, 10);
  auto PT4 = PT(2, 20, 20);
  const std::vector<CompressedBlockMetadata> metadata = {CBM(PT1, PT2),
                                                         CBM(PT3, PT4)};
  auto T1 = IT(1, 5, 5);
  auto T2 = IT(3, 10, 10);
  auto T3 = IT(3, 20, 20);
  LocatedTriplesPerBlock ltpb;
  ltpb.setOriginalMetadata(metadata);

  // The triples after the last block add a block after the last original
  // block that spans exactly these triples.
  auto located1 = locate(T1, metadata);
  auto located2 = locate(T2, metadata);
  auto located3 = locate(T3, metadata);
  ltpb.add(located1);
  ltpb.add(located2);
  ltpb.add(located3);
  ltpb.consolidateAllBlocks();
  ltpb.updateAugmentedMetadata();
  {
    const auto& augmented = ltpb.getAugmentedMetadataForTesting();
    ASSERT_EQ(augmented.size(), 3u);
    EXPECT_EQ(augmented[0].firstTriple_, T1.toPermutedTriple());
    EXPECT_EQ(augmented[2].firstTriple_, T2.toPermutedTriple());
    EXPECT_EQ(augmented[2].lastTriple_, T3.toPermutedTriple());
  }

  // Erasing one of the two triples after the last block shrinks that block,
  // erasing the other one removes it.
  ltpb.erase(2, located3[0]);
  ltpb.updateAugmentedMetadata();
  {
    const auto& augmented = ltpb.getAugmentedMetadataForTesting();
    ASSERT_EQ(augmented.size(), 3u);
    EXPECT_EQ(augmented[2].lastTriple_, T2.toPermutedTriple());
  }
  ltpb.erase(2, located2[0]);
  ltpb.updateAugmentedMetadata();
  EXPECT_EQ(ltpb.getAugmentedMetadataForTesting().size(), 2u);

  // New original metadata replaces the augmented metadata, and the next update
  // recomputes the blocks that still have triples (here block 0 with `T1`).
  const std::vector<CompressedBlockMetadata> newMetadata = {CBM(PT1, PT3),
                                                            CBM(PT4, PT4)};
  ltpb.setOriginalMetadata(newMetadata);
  EXPECT_THAT(ltpb.getAugmentedMetadataForTesting(),
              testing::ElementsAreArray(newMetadata));
  ltpb.updateAugmentedMetadata();
  {
    const auto& augmented = ltpb.getAugmentedMetadataForTesting();
    ASSERT_EQ(augmented.size(), 2u);
    EXPECT_EQ(augmented[0].firstTriple_, T1.toPermutedTriple());
    EXPECT_EQ(augmented[0].lastTriple_, PT3);
    EXPECT_EQ(augmented[1], newMetadata[1]);
  }
}

// _____________________________________________________________________________
TEST_F(LocatedTriplesTest, augmentedMetadataGraphInfo) {
  // Create a vector that is automatically converted to a span.
  using Span = std::vector<IdTriple<0>>;

  auto PT1 = PT(1, 10, 10);
  auto PT2 = PT(2, 10, 10);
  auto PT3 = PT(2, 15, 20);
  // Two blocks, one without graph info, and one with graph info.
  const std::vector<CompressedBlockMetadata> metadata = {
      CBM(PT1, PT1), CBM(PT2, PT3, std::vector<Id>{V(13)})};
  std::vector<CompressedBlockMetadata> expectedAugmentedMetadata{metadata};

  // Before block0 (because `12` is smaller than the default graph)
  auto T1 = IT(1, 10, 10, 12);

  // Becomes the last triple of block 0, because it only differs in the graph
  // info.
  auto T2 = IT(1, 10, 10, 99999999);
  auto T3 = IT(2, 12, 10, 17);  // Inside block 1, add graph 17.
  auto T4 = IT(2, 12, 10, 18);  // Inside block 1, add graph 18.

  auto T5 = IT(20, 30, 40, 19);  // After the last block.

  ad_utility::SharedCancellationHandle handle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  {
    LocatedTriplesPerBlock locatedTriplesPerBlock;
    locatedTriplesPerBlock.setOriginalMetadata(metadata);

    // Delete the located triples {T1 ... T4}
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        Span{T1, T2, T3, T4}, metadata, keyOrder, false, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    // All the blocks have updates, so their value of `containsDuplicates..` is
    // set to `true` if triples from new graphs are added.
    expectedAugmentedMetadata[0] =
        CBM(T1.toPermutedTriple(), T2.toPermutedTriple());
    expectedAugmentedMetadata[0].containsDuplicatesWithDifferentGraphs_ = false;
    expectedAugmentedMetadata[1].containsDuplicatesWithDifferentGraphs_ = false;

    // Note: the GraphInfo hasn't changed, because the new triples all were
    // deleted.
    EXPECT_THAT(locatedTriplesPerBlock.getAugmentedMetadataForTesting(),
                testing::ElementsAreArray(expectedAugmentedMetadata));
  }
  {
    expectedAugmentedMetadata = metadata;
    LocatedTriplesPerBlock locatedTriplesPerBlock;
    locatedTriplesPerBlock.setOriginalMetadata(metadata);

    // Add the located triples {T1 ... T5}
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        Span{T1, T2, T3, T4, T5}, metadata, keyOrder, true, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();

    expectedAugmentedMetadata[0] =
        CBM(T1.toPermutedTriple(), T2.toPermutedTriple());
    // Note: Although the graph `9999999` is added to block 0, the graph info
    // remains unchanged, because it was set to `nullopt` which means "too many
    // graphs to keep track of them manually".
    expectedAugmentedMetadata[1].graphInfo_.value() =
        std::vector{V(13), V(17), V(18)};

    // We have added a triple `T5` after the last block, so there now is an
    // additional block, which also stores the correct graph info.
    expectedAugmentedMetadata.push_back(
        CBM(T5.toPermutedTriple(), T5.toPermutedTriple(), std::vector{V(19)}));

    // The automatically added metadata for the last block also has the correct
    // block index and number of columns, so we have to properly initialize it.
    expectedAugmentedMetadata.back().blockIndex_ = 2;
    expectedAugmentedMetadata.back().offsetsAndCompressedSize_ = std::nullopt;

    // All the blocks have updates, so their value of `containsDuplicates..` is
    // set to `true`.
    expectedAugmentedMetadata[0].containsDuplicatesWithDifferentGraphs_ = true;
    expectedAugmentedMetadata[1].containsDuplicatesWithDifferentGraphs_ = true;
    expectedAugmentedMetadata[2].containsDuplicatesWithDifferentGraphs_ = true;

    // Note: the GraphInfo hasn't changed, because the new triples all were
    // deleted.
    auto actualMetadata =
        locatedTriplesPerBlock.getAugmentedMetadataForTesting();
    EXPECT_THAT(actualMetadata,
                testing::ElementsAreArray(expectedAugmentedMetadata));

    // Test the case that a block loses its graph info if the added located
    // triples have too many distinct graphs.
    ASSERT_TRUE(actualMetadata[1].graphInfo_.has_value());
    std::vector<IdTriple<0>> triples;
    // Note: The `30` is an offset to guarantee that the added graphs are not
    // contained in the located triples before.
    for (size_t i = 30; i < 30 + 2 * MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA;
         ++i) {
      auto tr = T3;
      tr.ids().at(ADDITIONAL_COLUMN_GRAPH_ID) = V(i);
      triples.push_back(tr);
    }

    size_t numGraphsBefore = actualMetadata[1].graphInfo_.value().size();
    size_t numGraphsToMax =
        MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA - numGraphsBefore;

    // Add the exact amount of graphs such that we are at the maximum number of
    // stored graphs.
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        ql::span{triples}.subspan(0, numGraphsToMax), metadata, keyOrder, true,
        handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();
    actualMetadata = locatedTriplesPerBlock.getAugmentedMetadataForTesting();
    ASSERT_TRUE(actualMetadata[1].graphInfo_.has_value());

    // Adding one more graph will exceed the maximum.
    locatedTriplesPerBlock.add(LocatedTriple::locateTriplesInPermutation(
        ql::span{triples}.subspan(numGraphsToMax, numGraphsToMax + 1), metadata,
        keyOrder, true, handle));
    locatedTriplesPerBlock.consolidateAllBlocks();
    locatedTriplesPerBlock.updateAugmentedMetadata();
    actualMetadata = locatedTriplesPerBlock.getAugmentedMetadataForTesting();
    ASSERT_FALSE(actualMetadata[1].graphInfo_.has_value());
  }
}

// Test that the triples of a `DeltaTripleStore` are aligned and keep their
// address when the store grows.
TEST_F(LocatedTriplesTest, deltaTripleStore) {
  // 1000 triples, which is more than the first chunks of the store hold.
  DeltaTripleStore store;
  std::vector<const IdTriple<0>*> pointers;
  for (int i = 0; i < 1000; ++i) {
    pointers.push_back(store.add(IT(i, 2 * i, 3 * i)));
  }
  EXPECT_EQ(store.size(), 1000u);
  EXPECT_GE(store.heapMemoryInBytes(), 1000 * sizeof(IdTriple<0>));

  // Each pointer is aligned and still points to its triple.
  for (int i = 0; i < 1000; ++i) {
    EXPECT_EQ(
        reinterpret_cast<uintptr_t>(pointers[i]) % DeltaTripleStore::alignment,
        0u);
    EXPECT_EQ(*pointers[i], IT(i, 2 * i, 3 * i));
  }
}

// Test that a `LocatedTripleRef` returns its triple in the order of the
// permutation and whether it is inserted, and that it compares by value.
TEST_F(LocatedTriplesTest, locatedTripleRef) {
  // A stored triple in SPO order, and a reference to it for a key order.
  using KO = qlever::KeyOrder;
  DeltaTripleStore store;
  const IdTriple<0>* spo = store.add(IT(1, 2, 3));
  auto ref = [](const IdTriple<0>* triple, const KO& keyOrder,
                bool insertOrDelete) {
    return LocatedTripleRef{triple, LocatedTripleRef::keyOrderCode(keyOrder),
                            insertOrDelete};
  };

  // The six key orders with the graph last.
  EXPECT_EQ(ref(spo, KO{0, 1, 2, 3}, true).triple(), IT(1, 2, 3));
  EXPECT_EQ(ref(spo, KO{0, 2, 1, 3}, true).triple(), IT(1, 3, 2));
  EXPECT_EQ(ref(spo, KO{1, 0, 2, 3}, true).triple(), IT(2, 1, 3));
  EXPECT_EQ(ref(spo, KO{1, 2, 0, 3}, true).triple(), IT(2, 3, 1));
  EXPECT_EQ(ref(spo, KO{2, 0, 1, 3}, true).triple(), IT(3, 1, 2));
  EXPECT_EQ(ref(spo, KO{2, 1, 0, 3}, true).triple(), IT(3, 2, 1));

  // A key order with the graph elsewhere is rejected.
  EXPECT_ANY_THROW(LocatedTripleRef::keyOrderCode(KO{0, 1, 3, 2}));

  // The status and the stored triple are returned unchanged.
  KO pos{1, 2, 0, 3};
  EXPECT_TRUE(ref(spo, pos, true).insertOrDelete());
  EXPECT_FALSE(ref(spo, pos, false).insertOrDelete());
  EXPECT_EQ(&ref(spo, pos, true).storedTriple(), spo);

  // References are equal if triple and status are equal, also for different
  // stored triples. A deleted triple sorts before the same inserted triple,
  // and otherwise the order is that of the permuted triples.
  const IdTriple<0>* copy = store.add(IT(1, 2, 3));
  const IdTriple<0>* larger = store.add(IT(0, 2, 4));
  EXPECT_EQ(ref(spo, pos, true), ref(copy, pos, true));
  EXPECT_NE(ref(spo, pos, true), ref(copy, pos, false));
  EXPECT_LT(ref(spo, pos, false), ref(copy, pos, true));
  EXPECT_LT(ref(spo, pos, true), ref(larger, pos, false));
}

// Test that located triples that are added together with their stored triples
// refer to these (so that several permutations share them), and that each
// permutation reads them in its own order.
TEST_F(LocatedTriplesTest, addWithStoredTriples) {
  // Two triples in SPO order in a store. The first is inserted, the second
  // deleted, both in block 0 of the permutations SPO and POS.
  using KO = qlever::KeyOrder;
  using LT = LocatedTriple;
  DeltaTripleStore store;
  std::vector<IdTriple<0>> triples{IT(1, 10, 100), IT(2, 20, 200)};
  std::vector<const IdTriple<0>*> stored{store.add(triples[0]),
                                         store.add(triples[1])};
  auto makeLocatedTriples = [&triples, &stored](const KO& keyOrder) {
    LocatedTriplesPerBlock result;
    result.add(std::vector{LT{0, triples[0].permute(keyOrder), true},
                           LT{0, triples[1].permute(keyOrder), false}},
               stored, keyOrder);
    result.consolidateAllBlocks();
    return result;
  };
  auto spo = makeLocatedTriples(KO{0, 1, 2, 3});
  auto pos = makeLocatedTriples(KO{1, 2, 0, 3});

  // No triple was copied, both permutations refer to the stored triples.
  EXPECT_EQ(store.size(), 2u);
  auto firstStoredTriple = [](const LocatedTriplesPerBlock& ltpb) {
    const LocatedTripleRef& first =
        *ltpb.getUpdatesIfPresent(0).value().getSortedView().begin();
    return &first.storedTriple();
  };
  EXPECT_EQ(firstStoredTriple(spo), stored[0]);
  EXPECT_EQ(firstStoredTriple(pos), stored[0]);

  // Each permutation sees the triples in its own order.
  EXPECT_THAT(locatedTriplesOfBlock(spo, 0),
              testing::ElementsAre(LT{0, IT(1, 10, 100), true},
                                   LT{0, IT(2, 20, 200), false}));
  EXPECT_THAT(locatedTriplesOfBlock(pos, 0),
              testing::ElementsAre(LT{0, IT(10, 100, 1), true},
                                   LT{0, IT(20, 200, 2), false}));

  // Merging into a block of POS inserts the first and deletes the second.
  IdTable block = makeIdTableFromVector({{20, 200, 2}, {30, 300, 3}});
  EXPECT_EQ(pos.mergeTriples(0, block, 3, false),
            makeIdTableFromVector({{10, 100, 1}, {30, 300, 3}}));
}

TEST_F(LocatedTriplesTest, debugPrints) {
  using LT = LocatedTriple;

  {
    LocatedTriples lts;
    EXPECT_THAT(lts, InsertIntoStream(testing::StrEq("{ }")));
    DeltaTripleStore store;
    lts.insert(LocatedTripleRef{store.add(IT(1, 1, 1, 28)),
                                LocatedTripleRef::identityOrder, true});
    lts.consolidate();
    EXPECT_THAT(lts, InsertIntoStream(testing::StrEq(
                         "{ LT(IdTriple(V:1, V:1, V:1, V:28, ) 1) }")));
  }

  {
    LocatedTriplesPerBlock ltpb;
    ltpb.setOriginalMetadata(std::vector{CBM(PT(1, 1, 1), PT(1, 10, 15))});
    EXPECT_THAT(ltpb, InsertIntoStream(testing::StrEq("")));
    ltpb.add(std::vector{LT(0, IT(1, 1, 1), true)});
    ltpb.consolidateAllBlocks();
    EXPECT_THAT(ltpb, InsertIntoStream(
                          testing::StrEq("LTs in Block #0: { LT(IdTriple(V:1, "
                                         "V:1, V:1, V:123948, ) 1) }\n")));
  }

  {
    std::vector<IdTriple<0>> idts{IT(0, 0, 0), IT(1, 2, 3)};
    EXPECT_THAT(idts, InsertIntoStream(testing::StrEq(
                          "IdTriple(V:0, V:0, V:0, V:123948, ), IdTriple(V:1, "
                          "V:2, V:3, V:123948, ), ")));
  }
}

// _____________________________________________________________________________
TEST_F(LocatedTriplesTest, identifyTriplesToVacuum) {
  static constexpr const char* testTurtle =
      "<a> <upp> <A> . <b> <upp> <B> . <c> <upp> <C> .";
  auto config = ad_utility::testing::TestIndexConfig{testTurtle};
  config.rowsPerBlock = 125;
  auto* qec = ad_utility::testing::getQec(config);

  const auto& index = qec->getIndex().getImpl();
  auto& perm = index.getPermutation(Permutation::PSO);

  LocalVocab lv{ad_utility::testing::makeAllocator()};
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  using TC = TripleComponent;
  auto Iri = ad_utility::testing::iri;
  auto getId = [&lv, &index](TC&& tc) {
    return toValueId(std::move(tc), index, lv);
  };
  auto defaultGraph = getId(Iri(DEFAULT_GRAPH_IRI));
  auto makeTriple = [&getId, &defaultGraph](TC&& s, TC&& p,
                                            TC&& o) -> IdTriple<0> {
    return IdTriple<0>{{getId(std::move(s)), getId(std::move(p)),
                        getId(std::move(o)), defaultGraph}};
  };

  // Triples that exist in the index.
  auto tInIdx1 = makeTriple(Iri("<a>"), Iri("<upp>"), Iri("<A>"));
  auto tInIdx2 = makeTriple(Iri("<b>"), Iri("<upp>"), Iri("<B>"));
  // Triples that do NOT exist in the index.
  auto tNotIdx1 = makeTriple(Iri("<a>"), Iri("<upp>"), Iri("<b>"));
  auto tNotIdx2 = makeTriple(Iri("<b>"), Iri("<upp>"), Iri("<a>"));
  auto tNotIdx3 = makeTriple(Iri("<d>"), Iri("<upp>"), Iri("<f>"));
  auto tNotIdx4 = makeTriple(Iri("<d>"), Iri("<upp>"), Iri("<g>"));
  auto tNotIdx5 = makeTriple(Iri("<d>"), Iri("<upp>"), Iri("<h>"));

  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();

  {
    DeltaTriples dt(index);
    dt.insertTriples(handle, {tInIdx1, tInIdx2});
    const auto& ltpb = dt.getLocatedTriplesForPermutation(Permutation::PSO);

    {
      // Block has less than the threshold.
      auto cleanup = setRuntimeParameterForTest<
          &RuntimeParameters::vacuumMinimumBlockSize_>(size_t{3});
      auto result = ltpb.identifyTriplesToVacuum(perm, cancellationHandle);
      EXPECT_THAT(result.insertionsToRemove_, testing::IsEmpty());
      EXPECT_THAT(result.deletionsToRemove_, testing::IsEmpty());
      EXPECT_EQ(result.stats_.totalRemoved(), 0u);
      EXPECT_EQ(result.stats_.totalKept(), 0u);
    }

    {
      // Block has more than the threshold.
      auto cleanup = setRuntimeParameterForTest<
          &RuntimeParameters::vacuumMinimumBlockSize_>(size_t{1});
      auto result = ltpb.identifyTriplesToVacuum(perm, cancellationHandle);
      EXPECT_THAT(result.insertionsToRemove_,
                  testing::UnorderedElementsAre(tInIdx1, tInIdx2));
      EXPECT_THAT(result.deletionsToRemove_, testing::IsEmpty());
      EXPECT_EQ(result.stats_.numInsertionsRemoved_, 2u);
      EXPECT_EQ(result.stats_.numDeletionsRemoved_, 0u);
      EXPECT_EQ(result.stats_.numInsertionsKept_, 0u);
      EXPECT_EQ(result.stats_.numDeletionsKept_, 0u);
    }
  }

  // Also has inserts and deletes past the last block with index triples. This
  // is also checked for POS, which (unlike PSO) is not its own inverse, so that
  // the conversion of the identified triples back to SPO is checked.
  for (auto permutation : {Permutation::PSO, Permutation::POS}) {
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::vacuumMinimumBlockSize_>(
            size_t{2});
    DeltaTriples dt(index);
    dt.insertTriples(handle, {tInIdx1, tNotIdx1, tNotIdx3, tNotIdx5});
    dt.deleteTriples(handle, {tNotIdx2, tInIdx2, tNotIdx4});
    const auto& ltpb4 = dt.getLocatedTriplesForPermutation(permutation);
    auto result = ltpb4.identifyTriplesToVacuum(
        index.getPermutation(permutation), cancellationHandle);
    EXPECT_THAT(result.insertionsToRemove_,
                testing::UnorderedElementsAre(tInIdx1));
    EXPECT_THAT(result.deletionsToRemove_,
                testing::UnorderedElementsAre(tNotIdx2, tNotIdx4));
    EXPECT_EQ(result.stats_.numInsertionsRemoved_, 1u);
    EXPECT_EQ(result.stats_.numDeletionsRemoved_, 2u);
    EXPECT_EQ(result.stats_.numInsertionsKept_, 3u);
    EXPECT_EQ(result.stats_.numDeletionsKept_, 1u);
  }
}

// Test that `updateAugmentedMetadata` does nothing for a permutation that is
// not loaded (which has neither original metadata nor located triples).
TEST_F(LocatedTriplesTest,
       updateAugmentedMetadataForPermutationThatIsNotLoaded) {
  LocatedTriplesPerBlock locatedTriplesPerBlock;
  locatedTriplesPerBlock.updateAugmentedMetadata();
  // No augmented metadata was set, so there is still no metadata at all.
  EXPECT_ANY_THROW(locatedTriplesPerBlock.getAugmentedMetadata());
}

// _____________________________________________________________________________
TEST_F(LocatedTriplesTest, computeDiff) {
  auto I = &Id::makeFromInt;
  std::vector<LocatedTriple> locatedTriples;
  locatedTriples.push_back(
      LocatedTriple{0, IdTriple<0>{std::array{I(0), I(0), I(0), I(0)}}, true});
  locatedTriples.push_back(
      LocatedTriple{0, IdTriple<0>{std::array{I(1), I(0), I(0), I(0)}}, true});
  locatedTriples.push_back(
      LocatedTriple{1, IdTriple<0>{std::array{I(2), I(0), I(0), I(0)}}, true});
  locatedTriples.push_back(
      LocatedTriple{1, IdTriple<0>{std::array{I(3), I(0), I(0), I(0)}}, false});

  auto originalTriples = makeLocatedTriplesPerBlock(locatedTriples);
  locatedTriples.at(0).insertOrDelete_ = false;
  locatedTriples.at(3).insertOrDelete_ = true;
  locatedTriples.push_back(
      LocatedTriple{1, IdTriple<0>{std::array{I(3), I(1), I(0), I(0)}}, true});
  locatedTriples.push_back(
      LocatedTriple{2, IdTriple<0>{std::array{I(4), I(0), I(0), I(0)}}, false});

  auto newTriples = makeLocatedTriplesPerBlock(locatedTriples);
  auto result = newTriples.computeDiff(
      originalTriples, Permutation::toKeyOrder(Permutation::SPO));
  EXPECT_THAT(result,
              ::testing::ElementsAre(
                  ::testing::ElementsAre(
                      IdTriple<0>{std::array{I(3), I(0), I(0), I(0)}},
                      IdTriple<0>{std::array{I(3), I(1), I(0), I(0)}}),
                  ::testing::ElementsAre(
                      IdTriple<0>{std::array{I(0), I(0), I(0), I(0)}},
                      IdTriple<0>{std::array{I(4), I(0), I(0), I(0)}})));

  // For a permutation other than SPO, the located triples are stored in the
  // order of that permutation, and the result is converted back to SPO (and
  // sorted in SPO order). Here, the same located triples are interpreted as
  // located triples of the POS permutation, so `(p, o, s)` becomes
  // `(s, p, o)`.
  result = newTriples.computeDiff(originalTriples,
                                  Permutation::toKeyOrder(Permutation::POS));
  EXPECT_THAT(result,
              ::testing::ElementsAre(
                  ::testing::ElementsAre(
                      IdTriple<0>{std::array{I(0), I(3), I(0), I(0)}},
                      IdTriple<0>{std::array{I(0), I(3), I(1), I(0)}}),
                  ::testing::ElementsAre(
                      IdTriple<0>{std::array{I(0), I(0), I(0), I(0)}},
                      IdTriple<0>{std::array{I(0), I(4), I(0), I(0)}})));
}
