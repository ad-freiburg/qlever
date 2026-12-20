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

#include <numeric>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "../../util/AllocatorTestHelpers.h"
#include "../../util/GTestHelpers.h"
#include "../../util/IdTableHelpers.h"
#include "../../util/IdTestHelpers.h"
#include "engine/idTable/rowMajorSort/RowMajorSort.h"
#include "index/compressedRelationWriter/CompressedRelationHelpersImpl.h"
#include "index/compressedRelationWriter/RelationBlockCutter.h"
#include "index/compressedRelationWriter/SmallRelationsBlockBuilder.h"

using namespace compressedRelationHelpers;

namespace {
auto V = ad_utility::testing::VocabId;

// Return the `col0` column of a table with the given `col0` IDs.
std::vector<Id> col0Column(const std::vector<int64_t>& ids) {
  return ids | ql::views::transform(V) | ::ranges::to_vector;
}
}  // namespace

// Test the `<= 0.8 * blocksize` rule for small relations at the boundary.
TEST(CompressedRelationHelpers, isSmallRelation) {
  EXPECT_TRUE(isSmallRelation(0, 10));
  EXPECT_TRUE(isSmallRelation(8, 10));
  EXPECT_FALSE(isSmallRelation(9, 10));
  EXPECT_FALSE(isSmallRelation(100, 10));
}

// Test that `findEndOfRun` finds the end of a run of equal `col0` IDs, for
// short and for long runs.
TEST(CompressedRelationHelpers, findEndOfRun) {
  auto col0 = col0Column({1, 1, 2, 3, 3, 3, 3, 3, 3, 3, 4});
  EXPECT_EQ(findEndOfRun(col0, 0), 2);
  EXPECT_EQ(findEndOfRun(col0, 1), 2);
  EXPECT_EQ(findEndOfRun(col0, 2), 3);
  EXPECT_EQ(findEndOfRun(col0, 3), 10);
  EXPECT_EQ(findEndOfRun(col0, 10), 11);
}

// Test that `findFirstTripleChange` ignores the graph column and returns
// `end` if there is no change.
TEST(CompressedRelationHelpers, findFirstTripleChange) {
  // The fourth column (the graph) is ignored.
  auto rows = makeIdTableFromVector(
      {{1, 2, 3, 0}, {1, 2, 3, 1}, {1, 2, 3, 2}, {1, 2, 4, 0}, {1, 3, 0, 0}});
  auto triple = pickFirstThreeColumnsOfIdsWithoutLocalVocab(rows[0]);
  EXPECT_EQ(findFirstTripleChange(rows, 0, 5, triple), 3);
  EXPECT_EQ(findFirstTripleChange(rows, 1, 5, triple), 3);
  EXPECT_EQ(findFirstTripleChange(rows, 3, 5, triple), 3);
  // No change within the range.
  EXPECT_EQ(findFirstTripleChange(rows, 0, 2, triple), 2);
  auto lastTriple = pickFirstThreeColumnsOfIdsWithoutLocalVocab(rows[4]);
  EXPECT_EQ(findFirstTripleChange(rows, 4, 5, lastTriple), 5);
}

// Test that `forEachSliceOfLargeBlock` cuts slices of about `blocksize` rows
// and never splits equal triples.
TEST(CompressedRelationHelpers, forEachSliceOfLargeBlock) {
  auto slices = [](const IdTable& rows, size_t blocksize) {
    std::vector<std::pair<size_t, size_t>> result;
    forEachSliceOfLargeBlock(rows, blocksize, [&](size_t begin, size_t end) {
      result.emplace_back(begin, end);
    });
    return result;
  };
  using P = std::pair<size_t, size_t>;
  // All triples are distinct.
  auto distinct = makeIdTableFromVector(
      {{1, 1, 1}, {1, 1, 2}, {1, 1, 3}, {1, 1, 4}, {1, 2, 0}});
  EXPECT_THAT(slices(distinct, 2),
              ::testing::ElementsAre(P{0, 2}, P{2, 4}, P{4, 5}));
  EXPECT_THAT(slices(distinct, 5), ::testing::ElementsAre(P{0, 5}));
  EXPECT_THAT(slices(distinct, 10), ::testing::ElementsAre(P{0, 5}));

  // Equal triples (which differ only in the fourth column) are never split.
  auto withEqualTriples = makeIdTableFromVector({{1, 1, 1, 0},
                                                 {1, 1, 2, 0},
                                                 {1, 1, 2, 1},
                                                 {1, 1, 2, 2},
                                                 {1, 1, 3, 0},
                                                 {1, 1, 4, 0}});
  EXPECT_THAT(slices(withEqualTriples, 2),
              ::testing::ElementsAre(P{0, 4}, P{4, 6}));
  EXPECT_THAT(slices(withEqualTriples, 1),
              ::testing::ElementsAre(P{0, 1}, P{1, 4}, P{4, 5}, P{5, 6}));
}

// Test that the `TripleAlignedBlockBuffer` keeps the equal triples at the
// boundaries of the input blocks in one block.
TEST(CompressedRelationHelpers, TripleAlignedBlockBuffer) {
  auto toVector = [](const std::optional<IdTable>& block) {
    std::vector<int64_t> result;
    for (const auto& row : block.value()) {
      result.push_back(row[2].getVocabIndex().get() * 10 +
                       row[3].getVocabIndex().get());
    }
    return result;
  };
  // Encode a row by its third (`c`) and fourth (`g`) column only.
  auto block = [](std::vector<std::pair<int64_t, int64_t>> cAndG) {
    VectorTable rows;
    for (auto [c, g] : cAndG) {
      rows.push_back({1, 1, c, g});
    }
    return makeIdTableFromVector(rows);
  };

  TripleAlignedBlockBuffer<IdTable> buffer;
  EXPECT_FALSE(buffer.push(block({{1, 0}, {2, 0}})).has_value());
  // The next block starts with a different triple, so the first one is
  // complete.
  auto complete = buffer.push(block({{3, 0}, {4, 0}, {4, 1}}));
  EXPECT_THAT(toVector(complete), ::testing::ElementsAre(10, 20));
  // Empty blocks are ignored.
  EXPECT_FALSE(buffer.push(block({})).has_value());
  // A block that consists only of rows that continue the buffered block
  // completes nothing.
  EXPECT_FALSE(buffer.push(block({{4, 2}, {4, 3}})).has_value());
  // A block that partially continues the buffered block.
  complete = buffer.push(block({{4, 4}, {5, 0}, {6, 0}}));
  EXPECT_THAT(toVector(complete),
              ::testing::ElementsAre(30, 40, 41, 42, 43, 44));
  auto last = buffer.finish();
  EXPECT_THAT(toVector(last), ::testing::ElementsAre(50, 60));
  EXPECT_FALSE(buffer.finish().has_value());

  // Nothing pushed at all.
  TripleAlignedBlockBuffer<IdTable> emptyBuffer;
  EXPECT_FALSE(emptyBuffer.finish().has_value());
}

// Test the metadata of a large relation (the multiplicities and the missing
// offset).
TEST(CompressedRelationWriter, makeLargeRelationMetadata) {
  auto md = CompressedRelationWriter::makeLargeRelationMetadata(V(7), 10, 5);
  EXPECT_EQ(md.col0Id_, V(7));
  EXPECT_EQ(md.numRows_, 10);
  EXPECT_FLOAT_EQ(md.multiplicityCol1_, 2.0f);
  EXPECT_FLOAT_EQ(md.multiplicityCol2_, 2.0f);
  EXPECT_EQ(md.offsetInBlock_, std::numeric_limits<uint64_t>::max());
  // All IDs of column 1 are distinct, so the relation is functional.
  EXPECT_FLOAT_EQ(
      CompressedRelationWriter::makeLargeRelationMetadata(V(7), 10, 10)
          .multiplicityCol1_,
      1.0f);
  AD_EXPECT_THROW_WITH_MESSAGE(
      CompressedRelationWriter::makeLargeRelationMetadata(V(7), 0, 0),
      ::testing::HasSubstr("numRows != 0"));
}

// Test that `permutedColIndices` permutes the first three columns and keeps
// the graph column and the payload columns in place.
TEST(CompressedRelationHelpers, permutedColIndices) {
  using compressedRelationHelpers::permutedColIndices;
  using ::testing::ElementsAre;
  EXPECT_THAT(permutedColIndices(qlever::KeyOrder{1, 0, 2, 3}, 5),
              ElementsAre(1, 0, 2, 3, 4));
  EXPECT_THAT(permutedColIndices(qlever::KeyOrder{2, 0, 1, 3}, 4),
              ElementsAre(2, 0, 1, 3));
  // The graph column must not be permuted.
  AD_EXPECT_THROW_WITH_MESSAGE(
      permutedColIndices(qlever::KeyOrder{0, 1, 3, 2}, 4),
      ::testing::HasSubstr("graph column"));
}

// Test that `ComparatorForConstCol0::rowMajorKeyColumns` describes exactly the
// order of its comparison (on tables with a constant `c0Idx` column, which is
// how the twin sorters of the permutation writer use it): sorting a random
// table with the comparator and via `sortIdTable` with these key columns gives
// the same key columns. The values come from a small domain, so that there are
// many ties, which the (also random) payload column doesn't break.
TEST(CompressedRelationHelpers, comparatorForConstCol0RowMajorKeyColumns) {
  using namespace ad_utility::rowMajorSort;
  static_assert(hasRowMajorKeyColumns<ComparatorForConstCol0>);
  static_assert(std::is_same_v<ComparatorForConstCol0::RowMajorCompareId,
                               CompareIdsByBits>);
  constexpr auto keyColumns = ComparatorForConstCol0::rowMajorKeyColumns;

  std::mt19937_64 engine{42};
  std::uniform_int_distribution<int64_t> value{0, 3};
  std::bernoulli_distribution isInt{0.3};
  auto randomId = [&]() {
    int64_t v = value(engine);
    return isInt(engine) ? Id::makeFromInt(v - 1) : V(v);
  };
  constexpr size_t numCols = ADDITIONAL_COLUMN_GRAPH_ID + 2;
  IdTable table{numCols, ad_utility::testing::makeAllocator()};
  for (size_t i : ad_utility::integerRange(size_t{1000})) {
    table.emplace_back();
    table(i, c0Idx) = V(17);
    for (size_t col : {c1Idx, c2Idx, ADDITIONAL_COLUMN_GRAPH_ID,
                       ADDITIONAL_COLUMN_GRAPH_ID + 1}) {
      table(i, col) = randomId();
    }
  }

  IdTable sortedByComparator = table.clone();
  ql::ranges::sort(sortedByComparator, ComparatorForConstCol0{});
  IdTable sortedByKeys = table.clone();
  sortIdTable(sortedByKeys, keyColumns, CompareIdsByBits{},
              Stability::Unstable);
  for (size_t col : keyColumns) {
    EXPECT_THAT(sortedByKeys.getColumn(col),
                ::testing::ElementsAreArray(sortedByComparator.getColumn(col)))
        << "column " << col;
  }
  // The payload column is permuted along with the rows.
  auto sortedRows = [](IdTable t) {
    static constexpr auto allBits = pickBitsOfColumns<0, 1, 2, 3, 4>;
    ql::ranges::sort(t, [](const auto& a, const auto& b) {
      return allBits(a) < allBits(b);
    });
    return t;
  };
  EXPECT_EQ(sortedRows(sortedByKeys.clone()), sortedRows(table.clone()));
}

// Test the capacity rules and the checks of the `SmallRelationsBlockBuilder`.
TEST(SmallRelationsBlockBuilder, buildBlocks) {
  // Three small relations with the `col0` IDs 1, 2, and 3.
  auto relations = makeIdTableFromVector(
      {{1, 0, 0}, {1, 1, 0}, {2, 0, 0}, {3, 0, 0}, {3, 1, 0}, {3, 2, 0}});
  auto freshBuffer = [&]() { return IdTable{3, relations.getAllocator()}; };
  // The capacity is 1.5 times the blocksize.
  SmallRelationsBlockBuilder builder{freshBuffer(), 4};
  EXPECT_EQ(builder.capacity(), 6);
  EXPECT_TRUE(builder.empty());
  EXPECT_EQ(builder.numRowsUntilFull(), 6);
  EXPECT_TRUE(builder.fits(6));
  EXPECT_FALSE(builder.fits(7));

  builder.add(V(1), V(2), relations, 0, 3);
  EXPECT_FALSE(builder.empty());
  EXPECT_EQ(builder.numRows(), 3);
  EXPECT_EQ(builder.numRowsUntilFull(), 3);
  EXPECT_TRUE(builder.fits(3));
  EXPECT_FALSE(builder.fits(4));
  // A batch whose first relation still fits may use the remaining rows of
  // the current block, otherwise a complete fresh block is available.
  EXPECT_EQ(builder.capacityForBatch(3), 3);
  EXPECT_EQ(builder.capacityForBatch(4), 6);
  // The `col0` IDs have to match the rows.
  AD_EXPECT_THROW_WITH_MESSAGE(
      builder.add(V(2), V(3), relations, 3, 6),
      ::testing::HasSubstr("firstCol0Id == relations(beginIdx, 0)"));
  // A batch that doesn't fit into a non-empty block is rejected.
  AD_EXPECT_THROW_WITH_MESSAGE(
      builder.add(
          V(3), V(3),
          makeIdTableFromVector({{3, 0, 0}, {3, 1, 0}, {3, 2, 0}, {3, 3, 0}}),
          0, 4),
      ::testing::HasSubstr("empty() || fits(endIdx - beginIdx)"));

  auto block = builder.takeBlock(freshBuffer());
  EXPECT_EQ(block.firstCol0_, V(1));
  EXPECT_EQ(block.lastCol0_, V(2));
  EXPECT_EQ(block.rows_,
            makeIdTableFromVector({{1, 0, 0}, {1, 1, 0}, {2, 0, 0}}));
  EXPECT_TRUE(builder.empty());
  EXPECT_EQ(builder.numRowsUntilFull(), 6);
  // An empty block can't be taken.
  AD_EXPECT_THROW_WITH_MESSAGE(builder.takeBlock(freshBuffer()),
                               ::testing::HasSubstr("!empty()"));

  // A batch that exceeds the capacity on its own is allowed into an empty
  // block.
  SmallRelationsBlockBuilder smallBuilder{freshBuffer(), 2};
  EXPECT_EQ(smallBuilder.capacity(), 3);
  smallBuilder.add(V(1), V(3), relations, 0, 6);
  EXPECT_EQ(smallBuilder.numRowsUntilFull(), 0);
  EXPECT_FALSE(smallBuilder.fits(1));
  auto bigBlock = smallBuilder.takeBlock(freshBuffer());
  EXPECT_EQ(bigBlock.firstCol0_, V(1));
  EXPECT_EQ(bigBlock.lastCol0_, V(3));
  EXPECT_EQ(bigBlock.rows_, relations);

  // The buffer of the builder and the fresh buffers have to be empty and
  // have to have the right number of columns.
  AD_EXPECT_THROW_WITH_MESSAGE(
      (SmallRelationsBlockBuilder{relations.clone(), 4}),
      ::testing::HasSubstr("buffer_.empty()"));
  smallBuilder.add(V(1), V(1), relations, 0, 1);
  AD_EXPECT_THROW_WITH_MESSAGE(smallBuilder.takeBlock(relations.clone()),
                               ::testing::HasSubstr("freshBuffer.empty()"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      smallBuilder.takeBlock(IdTable{2, relations.getAllocator()}),
      ::testing::HasSubstr("freshBuffer.numColumns()"));

  // The buffer can only be released if it is empty.
  AD_EXPECT_THROW_WITH_MESSAGE(std::move(smallBuilder).releaseBuffer(),
                               ::testing::HasSubstr("empty()"));
  SmallRelationsBlockBuilder emptyBuilder{freshBuffer(), 4};
  IdTable released = std::move(emptyBuilder).releaseBuffer();
  EXPECT_TRUE(released.empty());
  EXPECT_EQ(released.numColumns(), 3);
}

namespace {
// A `RelationBlockCutter` that records all the calls of its hooks as strings,
// such that the cutting can be checked. With `allowShortcuts == false`, the
// two optional hooks forbid writing blocks directly from the input and
// writing complete small relations without buffering them.
class RecordingCutter : public RelationBlockCutter<RecordingCutter> {
 public:
  using Base = RelationBlockCutter<RecordingCutter>;
  friend Base;
  std::vector<std::string> events_;
  size_t numTriples_ = 0;
  bool allowShortcuts_;
  size_t numColumns_;
  SmallRelationsBlockBuilder builder_;

  RecordingCutter(size_t blocksize, bool allowShortcuts, size_t numColumns = 3)
      : Base{blocksize, emptyTable(numColumns)},
        allowShortcuts_{allowShortcuts},
        numColumns_{numColumns},
        builder_{emptyTable(numColumns), blocksize} {}

  // Process the given `rows` (all their columns in their order), see
  // `RelationBlockCutter::addInputBlock`.
  void add(const IdTable& rows) {
    AD_CONTRACT_CHECK(rows.numColumns() == numColumns_);
    std::vector<ColumnIndex> allColumns(numColumns_);
    std::iota(allColumns.begin(), allColumns.end(), 0);
    addInputBlock(
        std::make_shared<const IdTableStatic<0>>(rows.clone().toStatic<0>()), 0,
        allColumns);
  }

  // Finish the last relation, as a permutation writer does at the end.
  void finish() { finishRelation(); }

 private:
  static IdTable emptyTable(size_t numColumns) {
    return IdTable{numColumns, ad_utility::makeUnlimitedAllocator<Id>()};
  }

  static std::string col0(Id id) {
    return std::to_string(id.getVocabIndex().get());
  }

  void addBlockForLargeRelation() {
    if (relation_.empty()) {
      return;
    }
    events_.push_back(absl::StrCat("buffered ", relation_.numRows()));
    ++numBlocksCurrentRel_;
    relation_.clear();
  }

  void addBlockOfLargeRelationWithoutCopying(IdTableView<0> block) {
    AD_CORRECTNESS_CHECK(inputBlock_ != nullptr);
    events_.push_back(absl::StrCat("direct ", block.numRows()));
    ++numBlocksCurrentRel_;
  }

  void finishRelation() {
    if (!col0IdCurrentRelation_.has_value()) {
      events_.push_back("finish none");
      return;
    }
    events_.push_back(absl::StrCat(
        "finish ", col0(col0IdCurrentRelation_.value()),
        currentRelationIsLarge() ? " large " : " small ", relation_.numRows()));
    relation_.clear();
    numBlocksCurrentRel_ = 0;
  }

  template <typename PermutedCols>
  void addCompleteSmallRelations(Id firstCol0Id, Id lastCol0Id,
                                 const PermutedCols& permutedCols, size_t begin,
                                 size_t end, size_t numRelations) {
    events_.push_back(absl::StrCat("small ", col0(firstCol0Id), "-",
                                   col0(lastCol0Id), " ", end - begin, " ",
                                   numRelations));
    if (!builder_.fits(end - begin)) {
      builder_.takeBlock(emptyTable(numColumns_));
    }
    builder_.add(firstCol0Id, lastCol0Id, permutedCols, begin, end);
  }

  const SmallRelationsBlockBuilder& smallRelationsBlockBuilder() const {
    return builder_;
  }

  bool mayWriteDirectly() const { return allowShortcuts_; }
  bool mayWriteCompleteSmallRelations() const { return allowShortcuts_; }
  void increaseTripleCounter(size_t numTriples) { numTriples_ += numTriples; }
};

// The input for the tests of the `RelationBlockCutter`: two small relations
// (1 and 2), a large relation (3) with 9 distinct triples, and two more small
// relations (4 and 5), the last of which reaches the end of the block.
IdTable cutterInput() {
  VectorTable rows{{1, 0, 0}, {1, 1, 0}, {2, 0, 0}};
  for (int64_t i = 0; i < 9; ++i) {
    rows.push_back({3, i, 0});
  }
  rows.push_back({4, 0, 0});
  rows.push_back({5, 0, 0});
  return makeIdTableFromVector(rows);
}
}  // namespace

// Test the cutting of an input block with the optional hooks enabled (the
// default of the `PermutationWriter`).
TEST(RelationBlockCutter, withShortcuts) {
  RecordingCutter cutter{4, true};
  cutter.add(cutterInput());
  cutter.finish();
  // The complete small relations 1 and 2 are written as one batch, the large
  // relation is written directly from the input as far as possible, and the
  // relation 5 is buffered, because it may continue in the next input block.
  EXPECT_THAT(
      cutter.events_,
      ::testing::ElementsAre("small 1-2 3 2", "finish none", "direct 4",
                             "direct 4", "finish 3 large 1", "small 4-4 1 1",
                             "finish none", "finish 5 small 1"));
  EXPECT_EQ(cutter.numTriples_, 14);
}

// Test the cutting of the same input block with the optional hooks disabled,
// where everything goes through the `relation_` buffer.
TEST(RelationBlockCutter, withoutShortcuts) {
  RecordingCutter cutter{4, false};
  cutter.add(cutterInput());
  cutter.finish();
  // Everything goes through the `relation_` buffer.
  EXPECT_THAT(
      cutter.events_,
      ::testing::ElementsAre("finish 1 small 2", "finish 2 small 1",
                             "buffered 4", "buffered 4", "finish 3 large 1",
                             "finish 4 small 1", "finish 5 small 1"));
  EXPECT_EQ(cutter.numTriples_, 14);
}

// Test a large relation that spans two input blocks, where the buffer is full
// at the boundary and the equal triples of the next input block grow it
// beyond the `blocksize`.
TEST(RelationBlockCutter, relationContinuesInNextBlock) {
  // The large relation 1 spans two input blocks with four columns (the fourth
  // is the graph), with the equal triples `{1, 3, 0, 0}` and `{1, 3, 0, 1}` at
  // the boundary.
  RecordingCutter cutter{2, true, 4};
  cutter.add(makeIdTableFromVector(
      {{1, 0, 0, 0}, {1, 1, 0, 0}, {1, 2, 0, 0}, {1, 3, 0, 0}}));
  cutter.add(makeIdTableFromVector({{1, 3, 0, 1}, {1, 4, 0, 0}, {2, 0, 0, 0}}));
  cutter.finish();
  // In the first block, the first two rows are written directly, and the other
  // two fill the buffer, which cannot be written yet, because `{1, 3, 0, 0}`
  // may continue in the next block. There, `{1, 3, 0, 1}` is equal to the last
  // buffered triple and grows the buffer to three rows before the block is
  // written.
  EXPECT_THAT(cutter.events_,
              ::testing::ElementsAre("direct 2", "buffered 3",
                                     "finish 1 large 1", "finish 2 small 1"));
  EXPECT_EQ(cutter.numTriples_, 7);
}
