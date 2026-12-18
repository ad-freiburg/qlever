//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <optional>

#include "./util/IdTableHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "backports/concepts.h"
#include "backports/type_traits.h"
#include "engine/AddCombinedRowToTable.h"
#include "util/IndexTestHelpers.h"

using ad_utility::testing::makeLocalVocab;
using ::testing::ElementsAre;
using ::testing::FieldsAre;

namespace {
static constexpr auto U = Id::makeUndefined();

class RowAdderTest : public ::testing::TestWithParam<std::tuple<size_t, bool>> {
};

// Check that the result of the `adder` matches the `expectedResult` and that
// the number of undefined values per columns (as reported by the `adder`) match
// the `expectedNumUndefined`. If `keepJoinColumns` is `false`, then the first
// `numJoinColumns` columns will be removed from `expectedResult` and
// `expectedNumUndefined`respectively before comparing them to the actual
// result.
void testAdder(ad_utility::AddCombinedRowToIdTable& adder,
               IdTable& expectedResult,
               std::vector<size_t> expectedNumUndefined, size_t numJoinColumns,
               bool keepJoinColumns) {
  auto numUndefined = adder.numUndefinedPerColumn();
  auto result = std::move(adder).resultTable();
  if (!keepJoinColumns) {
    for ([[maybe_unused]] auto i : ad_utility::integerRange(numJoinColumns)) {
      expectedResult.deleteColumn(0);
      expectedNumUndefined.erase(expectedNumUndefined.begin());
    }
  }
  EXPECT_EQ(result, expectedResult);

  EXPECT_EQ(numUndefined, expectedNumUndefined);
}

// _______________________________________________________________________________
TEST_P(RowAdderTest, OneJoinColumn) {
  auto [bufferSize, keepJoinColumns] = GetParam();
  auto left = makeIdTableFromVector({{3, 4}, {7, 8}, {11, 10}, {14, 11}});
  auto right =
      makeIdTableFromVector({{7, 14, 0}, {9, 10, 1}, {14, 8, 2}, {33, 5, 3}});
  auto result = makeIdTableFromVector({});
  size_t numColsResult = keepJoinColumns ? 4 : 3;
  result.setNumColumns(numColsResult);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinColumns,
      bufferSize);
  adder.addRow(1, 0);
  adder.setOnlyLeftInputForOptionalJoin(left);
  adder.addOptionalRow(2);
  adder.setInput(left, right);
  adder.addRow(3, 2);

  auto expected =
      makeIdTableFromVector({{7, 8, 14, 0}, {11, 10, U, U}, {14, 11, 8, 2}});
  auto expectedUndefined = std::vector<size_t>{0, 0, 1, 1};
  testAdder(adder, expected, expectedUndefined, 1, keepJoinColumns);
};

// _______________________________________________________________________________
TEST_P(RowAdderTest, AddRows) {
  auto [bufferSize, keepJoinColumns] = GetParam();
  auto left = makeIdTableFromVector({{3, 4}, {7, 8}, {7, 10}, {14, 11}});
  auto right =
      makeIdTableFromVector({{7, 14, 0}, {7, 12, 1}, {14, 8, 2}, {33, 5, 3}});
  auto result = makeIdTableFromVector({});
  size_t numColsResult = keepJoinColumns ? 4 : 3;
  result.setNumColumns(numColsResult);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinColumns,
      bufferSize);
  adder.addOptionalRow(0);
  adder.addRows(ql::views::iota(1u, 3u), ql::views::iota(0u, 2u));

  auto expected = makeIdTableFromVector({{3, 4, U, U},
                                         {7, 8, 14, 0},
                                         {7, 8, 12, 1},
                                         {7, 10, 14, 0},
                                         {7, 10, 12, 1}});
  auto expectedUndefined = std::vector<size_t>{0, 0, 1, 1};
  testAdder(adder, expected, expectedUndefined, 1, keepJoinColumns);
}

// Test that `addOptionalRows` adds the given left rows with UNDEF on the right,
// also after a matching row, for an empty range, and across a `flush`.
TEST_P(RowAdderTest, AddOptionalRows) {
  auto [bufferSize, keepJoinColumns] = GetParam();
  auto left = makeIdTableFromVector({{3, 4}, {7, 8}, {7, 10}, {14, 11}});
  auto right = makeIdTableFromVector({{7, 14, 0}, {33, 5, 3}});
  auto result = makeIdTableFromVector({});
  size_t numColsResult = keepJoinColumns ? 4 : 3;
  result.setNumColumns(numColsResult);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinColumns,
      bufferSize);

  // One matching row, then the left rows 2, 3, and 0 without a partner. With a
  // buffer size of 1, there is a `flush` within the first range.
  adder.addRow(1, 0);
  adder.setOnlyLeftInputForOptionalJoin(left);
  adder.addOptionalRows(ql::views::iota(2u, 4u));
  adder.addOptionalRows(ql::views::iota(0u, 0u));
  adder.addOptionalRows(ql::views::iota(0u, 1u));

  auto expected = makeIdTableFromVector(
      {{7, 8, 14, 0}, {7, 10, U, U}, {14, 11, U, U}, {3, 4, U, U}});
  auto expectedUndefined = std::vector<size_t>{0, 0, 3, 3};
  testAdder(adder, expected, expectedUndefined, 1, keepJoinColumns);
}

// Test that `addOptionalRows` gives the same result as `addOptionalRow` for
// each index, also for indices that are not sorted or repeat, and for ranges
// that go over several `flush`es and start in the middle of the buffer.
TEST_P(RowAdderTest, AddOptionalRowsSameAsSingleRows) {
  auto [bufferSize, keepJoinColumns] = GetParam();
  auto left = makeIdTableFromVector({{1, 10},
                                     {2, 20},
                                     {3, 30},
                                     {4, 40},
                                     {5, 50},
                                     {6, 60},
                                     {7, 70},
                                     {8, 80},
                                     {9, 90},
                                     {10, 100}});
  auto right = makeIdTableFromVector({{2, 200, 2000}});
  const std::vector<size_t> unsortedRows{9, 0, 4, 4, 7, 2, 8};

  // Add the same rows, either with `addOptionalRows` or one by one. Return the
  // result and the number of UNDEF values per column.
  auto addRows = [&](bool asRanges) {
    auto result = makeIdTableFromVector({});
    result.setNumColumns(keepJoinColumns ? 4 : 3);
    auto adder = ad_utility::AddCombinedRowToIdTable(
        1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
        std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinColumns,
        bufferSize);
    adder.addRow(1, 0);
    adder.setOnlyLeftInputForOptionalJoin(left);
    if (asRanges) {
      adder.addOptionalRows(unsortedRows);
      adder.addOptionalRow(3);
      adder.addOptionalRows(ql::views::iota(5u, 10u));
    } else {
      for (size_t row : unsortedRows) {
        adder.addOptionalRow(row);
      }
      adder.addOptionalRow(3);
      for (size_t row = 5; row < 10; ++row) {
        adder.addOptionalRow(row);
      }
    }
    auto numUndefined = adder.numUndefinedPerColumn();
    return std::pair{std::move(adder).resultTable(), numUndefined};
  };

  // One matching row and 7 + 1 + 5 rows without a partner.
  auto [resultFromRanges, undefinedFromRanges] = addRows(true);
  auto [resultFromSingleRows, undefinedFromSingleRows] = addRows(false);
  EXPECT_EQ(resultFromRanges.numRows(), 14u);
  EXPECT_EQ(resultFromRanges, resultFromSingleRows);
  EXPECT_EQ(undefinedFromRanges, undefinedFromSingleRows);
}

// _______________________________________________________________________________
TEST_P(RowAdderTest, AddRowsZeroColumns) {
  auto [bufferSize, keepJoinColumns] = GetParam();
  auto left = makeIdTableFromVector({{3}, {3}, {3}, {7}});
  auto right = makeIdTableFromVector({{2}, {3}, {3}, {5}});
  auto result = makeIdTableFromVector({});
  size_t numColsResult = keepJoinColumns ? 1 : 0;
  result.setNumColumns(numColsResult);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinColumns,
      bufferSize);
  adder.addRows(ql::views::iota(0u, 3u), ql::views::iota(1u, 3u));
  adder.addOptionalRow(3);

  auto expected = makeIdTableFromVector({{3}, {3}, {3}, {3}, {3}, {3}, {7}});
  auto expectedUndefined = std::vector<size_t>{0};
  testAdder(adder, expected, expectedUndefined, 1, keepJoinColumns);
}

// _______________________________________________________________________________
TEST_P(RowAdderTest, TwoJoinColumns) {
  auto [bufferSize, keepJoinColumns] = GetParam();
  auto left = makeIdTableFromVector({{3, 4}, {7, 8}, {11, 10}, {14, U}});
  auto right =
      makeIdTableFromVector({{U, 8, 0}, {9, 10, 1}, {14, 11, 2}, {33, 5, 3}});
  auto result = makeIdTableFromVector({});
  static constexpr size_t numJoinCols = 2;
  size_t numColsResult = keepJoinColumns ? 3 : 1;
  result.setNumColumns(numColsResult);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      numJoinCols, left.asStaticView<0>(), right.asStaticView<0>(),
      std::move(result), std::make_shared<ad_utility::CancellationHandle<>>(),
      keepJoinColumns, bufferSize);
  adder.addRow(1, 0);
  adder.addOptionalRow(2);
  adder.addRow(3, 2);

  auto expected = makeIdTableFromVector({{7, 8, 0}, {11, 10, U}, {14, 11, 2}});
  auto expectedUndefined = std::vector<size_t>{0, 0, 1};
  testAdder(adder, expected, expectedUndefined, numJoinCols, keepJoinColumns);
}

// _______________________________________________________________________________
TEST_P(RowAdderTest, UndefInInput) {
  auto [bufferSize, keepJoinCol] = GetParam();
  auto left = makeIdTableFromVector({{U, 5}, {2, U}, {3, U}, {4, U}});
  auto right = makeIdTableFromVector({{1}, {3}, {4}, {U}});
  auto result = makeIdTableFromVector({});
  result.setNumColumns(keepJoinCol ? 2 : 1);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinCol,
      bufferSize);
  adder.addRow(0, 0);
  adder.addRow(0, 1);
  adder.addRow(2, 1);
  adder.addRow(0, 2);
  adder.addRow(3, 2);
  adder.addRow(0, 3);

  auto expected =
      makeIdTableFromVector({{1, 5}, {3, 5}, {3, U}, {4, 5}, {4, U}, {U, 5}});
  auto expectedUndefined = std::vector<size_t>{1, 2};
  testAdder(adder, expected, expectedUndefined, 1, keepJoinCol);
}

// _______________________________________________________________________________
TEST_P(RowAdderTest, setInput) {
  auto [bufferSize, keepJoinCol] = GetParam();
  {
    auto result = makeIdTableFromVector({});
    result.setNumColumns(keepJoinCol ? 2 : 1);
    auto adder = ad_utility::AddCombinedRowToIdTable(
        1, std::move(result),
        std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinCol,
        bufferSize);
    // It is okay to flush even if no inputs were specified, as long as we
    // haven't pushed any rows yet.
    EXPECT_NO_THROW(adder.flush());

    if (ad_utility::areExpensiveChecksEnabled || bufferSize <= 1) {
      EXPECT_ANY_THROW(adder.addRow(0, 0));
    } else {
      adder.addRow(0, 0);
      EXPECT_ANY_THROW(adder.flush());
    }
  }

  auto result = makeIdTableFromVector({});
  result.setNumColumns(keepJoinCol ? 3 : 2);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      1, std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinCol,
      bufferSize);
  auto left = makeIdTableFromVector({{U, 5}, {2, U}, {3, U}, {4, U}});
  auto right = makeIdTableFromVector({{1, 2}, {3, 4}, {4, 7}, {U, 8}});
  adder.setInput(left, right);
  adder.addRow(0, 0);
  adder.addRow(0, 1);
  adder.addRow(2, 1);
  adder.addRow(0, 2);
  adder.addRow(3, 2);
  adder.addRow(0, 3);
  adder.setInput(right, left);
  adder.addRow(0, 0);
  adder.addRow(1, 0);
  adder.addRow(1, 2);
  adder.addRow(2, 0);
  adder.addRow(2, 3);
  adder.addRow(3, 0);

  auto expected = makeIdTableFromVector({{1, 5, 2},
                                         {3, 5, 4},
                                         {3, U, 4},
                                         {4, 5, 7},
                                         {4, U, 7},
                                         {U, 5, 8},
                                         {1, 2, 5},
                                         {3, 4, 5},
                                         {3, 4, U},
                                         {4, 7, 5},
                                         {4, 7, U},
                                         {U, 8, 5}});
  std::vector<size_t> expectedUndefined{2, 2, 2};
  testAdder(adder, expected, expectedUndefined, 1, keepJoinCol);
}

// _______________________________________________________________________________
TEST_P(RowAdderTest, cornerCases) {
  auto [bufferSize, keepJoinCol] = GetParam();
  auto result = makeIdTableFromVector({});
  result.setNumColumns(keepJoinCol ? 3 : 1);
  auto adder = ad_utility::AddCombinedRowToIdTable(
      2, std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), keepJoinCol,
      bufferSize);
  auto left = makeIdTableFromVector({{U, 5}, {2, U}, {3, U}, {4, U}});
  auto right = makeIdTableFromVector({{1, 2}, {3, 4}, {4, 7}, {U, 8}});
  // We have specified two join columns and our inputs have two columns each,
  // so the result should also have two columns, but it has three.
  EXPECT_ANY_THROW(adder.setInput(left, right));

  left = makeIdTableFromVector({{1}, {2}, {3}});

  // Left has only one column, but we have specified two join columns.
  EXPECT_ANY_THROW(adder.setInput(left, right));
  // The same test with the arguments switched.
  EXPECT_ANY_THROW(adder.setInput(right, left));
}
// _______________________________________________________________________________
TEST(AddCombinedRowToTable, BufferSizeZeroThrows) {
  auto left = makeIdTableFromVector({{3, 4}, {7, 8}, {11, 10}, {14, 11}});
  auto right =
      makeIdTableFromVector({{7, 14, 0}, {9, 10, 1}, {14, 8, 2}, {33, 5, 3}});
  auto result = makeIdTableFromVector({});
  result.setNumColumns(4);
  EXPECT_ANY_THROW(ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), true, 0));
  EXPECT_ANY_THROW(ad_utility::AddCombinedRowToIdTable(
      1, left.asStaticView<0>(), right.asStaticView<0>(), std::move(result),
      std::make_shared<ad_utility::CancellationHandle<>>(), false, 0));
};

// _______________________________________________________________________________
TEST(AddCombinedRowToTable, flushDoesCheckCancellation) {
  auto result = makeIdTableFromVector({});
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ad_utility::AddCombinedRowToIdTable adder{0, std::move(result),
                                            cancellationHandle, true, 10};

  cancellationHandle->cancel(ad_utility::CancellationState::MANUAL);
  EXPECT_THROW(adder.flush(), ad_utility::CancellationException);
}

namespace {
struct IdTableWithVocab {
  IdTable idTable_;
  LocalVocab localVocab_ = makeLocalVocab();

  const LocalVocab& getLocalVocab() const { return localVocab_; }

  template <size_t I = 0>
  IdTableView<I> asStaticView() const {
    return idTable_.asStaticView<I>();
  }
};

using ad_utility::triple_component::Literal;

Literal fromString(std::string_view string) {
  return Literal::fromStringRepresentation(absl::StrCat("\"", string, "\""));
}

// _____________________________________________________________________________
LocalVocab createVocabWithSingleString(std::string_view string,
                                       const LocalVocabContext& context) {
  LocalVocab localVocab = makeLocalVocab();
  localVocab.getIndexAndAddIfNotContained(
      LocalVocabEntry{fromString(string), context});
  return localVocab;
}

// _____________________________________________________________________________
bool vocabContainsString(const LocalVocab& vocab, std::string_view string,
                         const LocalVocabContext& context) {
  return ad_utility::contains(vocab.getAllWordsForTesting(),
                              LocalVocabEntry{fromString(string), context});
}
}  // namespace

// _____________________________________________________________________________
TEST(AddCombinedRowToTable, verifyLocalVocabIsUpdatedCorrectly) {
  auto* qec = ad_utility::testing::getQec();
  const auto& localVocabContext = qec->getLocalVocabContext();
  auto outputTable = makeIdTableFromVector({});
  outputTable.setNumColumns(3);
  std::vector<LocalVocab> localVocabs;
  ad_utility::AddCombinedRowToIdTable adder{
      1,
      std::move(outputTable),
      std::make_shared<ad_utility::CancellationHandle<>>(),
      true,
      2,
      [&localVocabs](IdTable& idTable, LocalVocab& localVocab) {
        localVocabs.push_back(std::move(localVocab));
        // Clear to trigger new merging of local vocabs, in practice
        // `localVocab` is not altered without altering `idTable` as well.
        idTable.clear();
      }};

  IdTableWithVocab input1{makeIdTableFromVector({{0, 1}}),
                          createVocabWithSingleString("a", localVocabContext)};
  IdTableWithVocab input2{makeIdTableFromVector({{0, 2}}),
                          createVocabWithSingleString("b", localVocabContext)};
  IdTableWithVocab input3{makeIdTableFromVector({{0, 3}}),
                          createVocabWithSingleString("c", localVocabContext)};

  using ::testing::SizeIs;

  adder.setInput(input1, input2);
  adder.addRow(0, 0);
  adder.addRow(0, 0);
  EXPECT_THAT(localVocabs, SizeIs(1));
  adder.addRow(0, 0);

  adder.setInput(input2, input3);
  EXPECT_THAT(localVocabs, SizeIs(2));
  adder.addRow(0, 0);
  adder.flush();
  EXPECT_THAT(localVocabs, SizeIs(3));

  adder.setOnlyLeftInputForOptionalJoin(input1);
  adder.addOptionalRow(0);
  adder.addOptionalRow(0);
  EXPECT_THAT(localVocabs, SizeIs(4));
  adder.addOptionalRow(0);

  localVocabs.push_back(std::move(adder.localVocab()));

  ASSERT_THAT(localVocabs, SizeIs(5));

  EXPECT_TRUE(vocabContainsString(localVocabs[0], "a", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocabs[0], "b", localVocabContext));
  EXPECT_FALSE(vocabContainsString(localVocabs[0], "c", localVocabContext));

  EXPECT_TRUE(vocabContainsString(localVocabs[1], "a", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocabs[1], "b", localVocabContext));
  EXPECT_FALSE(vocabContainsString(localVocabs[1], "c", localVocabContext));

  EXPECT_FALSE(vocabContainsString(localVocabs[2], "a", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocabs[2], "b", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocabs[2], "c", localVocabContext));

  EXPECT_TRUE(vocabContainsString(localVocabs[3], "a", localVocabContext));
  EXPECT_FALSE(vocabContainsString(localVocabs[3], "b", localVocabContext));
  EXPECT_FALSE(vocabContainsString(localVocabs[3], "c", localVocabContext));

  EXPECT_TRUE(vocabContainsString(localVocabs[4], "a", localVocabContext));
  EXPECT_FALSE(vocabContainsString(localVocabs[4], "b", localVocabContext));
  EXPECT_FALSE(vocabContainsString(localVocabs[4], "c", localVocabContext));
}

// _____________________________________________________________________________
TEST(AddCombinedRowToTable, verifyLocalVocabIsRetainedWhenNotMoving) {
  auto* qec = ad_utility::testing::getQec();
  const auto& localVocabContext = qec->getLocalVocabContext();
  auto outputTable = makeIdTableFromVector({});
  outputTable.setNumColumns(3);
  ad_utility::AddCombinedRowToIdTable adder{
      1, std::move(outputTable),
      std::make_shared<ad_utility::CancellationHandle<>>(), 1};

  IdTableWithVocab input1{makeIdTableFromVector({{0, 1}}),
                          createVocabWithSingleString("a", localVocabContext)};
  IdTableWithVocab input2{makeIdTableFromVector({{0, 2}}),
                          createVocabWithSingleString("b", localVocabContext)};

  adder.setInput(input1, input2);
  adder.addRow(0, 0);
  adder.flush();
  adder.addRow(0, 0);

  LocalVocab localVocab = std::move(adder.localVocab());

  EXPECT_TRUE(vocabContainsString(localVocab, "a", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocab, "b", localVocabContext));
  EXPECT_THAT(localVocab.getAllWordsForTesting(), ::testing::SizeIs(2));
}

// _____________________________________________________________________________
TEST(AddCombinedRowToTable, localVocabIsOnlyClearedWhenLegal) {
  auto* qec = ad_utility::testing::getQec();
  const auto& localVocabContext = qec->getLocalVocabContext();
  auto outputTable = makeIdTableFromVector({});
  outputTable.setNumColumns(3);
  ad_utility::AddCombinedRowToIdTable adder{
      1, std::move(outputTable),
      std::make_shared<ad_utility::CancellationHandle<>>(), 1};

  IdTableWithVocab input1{makeIdTableFromVector({{0, 1}}),
                          createVocabWithSingleString("a", localVocabContext)};
  IdTableWithVocab input2{makeIdTableFromVector({{0, 2}}),
                          createVocabWithSingleString("b", localVocabContext)};

  adder.setInput(input1, input2);
  adder.addRow(0, 0);
  IdTableWithVocab input3{makeIdTableFromVector({{3, 1}}),
                          createVocabWithSingleString("c", localVocabContext)};
  IdTableWithVocab input4{makeIdTableFromVector({{3, 2}}),
                          createVocabWithSingleString("d", localVocabContext)};
  // NOTE: This seemingly redundant call to `setInput` is important, as it tests
  // a previous bug: Each call to `setInput` implicitly also calls `flush` and
  // also possibly clears the local vocab if it is not used anymore. In this
  // case however we may not clear the local vocab, as the result of the
  // previous calls to `addRow` has not yet been extracted.
  adder.setInput(input1, input2);
  adder.setInput(input3, input4);
  adder.addRow(0, 0);
  auto localVocab = adder.localVocab().clone();

  EXPECT_TRUE(vocabContainsString(localVocab, "a", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocab, "b", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocab, "c", localVocabContext));
  EXPECT_TRUE(vocabContainsString(localVocab, "d", localVocabContext));
  EXPECT_THAT(localVocab.getAllWordsForTesting(), ::testing::SizeIs(4));
}

using LeftRowId = ad_utility::AddCombinedRowToIdTable::LeftRowId;
using TargetIndexAndRowIndices =
    ad_utility::AddCombinedRowToIdTable::TargetIndexAndRowIndices;

// An `OptionalJoinRowFilter` that removes the pairs of the left rows in
// `removedLeftRows_` and records what it gets. Before the rows of a `flush` are
// written, it appends `rowsToAppendBeforeWriting_`, and when the left rows are
// finished, it appends `rowsToAppend_`.
struct TestRowFilter
    : ad_utility::AddCombinedRowToIdTable::OptionalJoinRowFilter {
  std::vector<size_t> removedLeftRows_;
  std::optional<IdTable> rowsToAppendBeforeWriting_;
  std::optional<IdTable> rowsToAppend_;
  std::vector<LeftRowId> firstLeftRows_;
  std::vector<TargetIndexAndRowIndices> matches_;
  std::vector<std::uintptr_t> leftTableIdentifiers_;
  std::vector<const LocalVocab*> localVocabsOfLeftInput_;
  std::optional<IdTable> leftColumns_;
  std::optional<IdTable> leftInput_;

  void beforeWritingRows(IdTable& result, LeftRowId firstLeftRow) override {
    firstLeftRows_.push_back(firstLeftRow);
    if (rowsToAppendBeforeWriting_.has_value()) {
      result.insertAtEnd(rowsToAppendBeforeWriting_.value());
    }
  }

  void filterWrittenRows(IdTable& result, size_t beginIdx,
                         ql::span<const TargetIndexAndRowIndices> matches,
                         std::uintptr_t leftTableIdentifier,
                         const IdTableView<0>& leftColumns,
                         const IdTableView<0>& leftInput,
                         const LocalVocab* localVocabOfLeftInput,
                         LocalVocab&) override {
    ql::ranges::copy(matches, std::back_inserter(matches_));
    localVocabsOfLeftInput_.push_back(localVocabOfLeftInput);
    leftTableIdentifiers_.push_back(leftTableIdentifier);
    leftColumns_ = leftColumns.clone();
    leftInput_ = leftInput.clone();
    std::vector<char> isKept(result.size() - beginIdx, 1);
    for (const auto& [targetIdx, rowIndices] : matches) {
      if (ad_utility::contains(removedLeftRows_, rowIndices[0])) {
        isKept[targetIdx] = 0;
      }
    }
    result.keepOnlyRows(beginIdx, isKept);
  }

  void finishPreviousLeftRows(IdTable& result, LocalVocab&) override {
    if (rowsToAppend_.has_value()) {
      result.insertAtEnd(rowsToAppend_.value());
    }
  }
};

// Give the `adder` a new `TestRowFilter` and return it. The `adder` owns the
// filter, so the reference stays valid as long as the `adder` is alive.
TestRowFilter& setTestRowFilter(ad_utility::AddCombinedRowToIdTable& adder) {
  auto filter = std::make_unique<TestRowFilter>();
  auto& result = *filter;
  adder.setRowFilter(std::move(filter));
  return result;
}

// An `AddCombinedRowToIdTable` with one join column, which is kept, for two
// inputs with two columns each.
ad_utility::AddCombinedRowToIdTable makeAdderWithThreeColumns(
    const IdTable& left, const IdTable& right, size_t bufferSize = 100,
    ad_utility::AddCombinedRowToIdTable::BlockwiseCallback callback =
        ad_utility::noop) {
  return ad_utility::AddCombinedRowToIdTable{
      1,
      left.asStaticView<0>(),
      right.asStaticView<0>(),
      IdTable{3, ad_utility::testing::makeAllocator()},
      std::make_shared<ad_utility::CancellationHandle<>>(),
      true,
      bufferSize,
      std::move(callback)};
}

// Test that the `OptionalJoinRowFilter` gets the pairs (not the rows from
// `addOptionalRow`), the identifier of the left input, the columns of the left
// input that are part of the result (here without the join column), and the
// whole left input (with the join column).
TEST(AddCombinedRowToTable, rowFilterGetsThePairs) {
  auto left = makeIdTableFromVector({{1, 10}, {2, 20}});
  auto right = makeIdTableFromVector({{1, 100}});
  ad_utility::AddCombinedRowToIdTable adder{
      1,
      left.asStaticView<0>(),
      right.asStaticView<0>(),
      IdTable{2, ad_utility::testing::makeAllocator()},
      std::make_shared<ad_utility::CancellationHandle<>>(),
      false};
  auto& filter = setTestRowFilter(adder);
  adder.addRow(0, 0);
  adder.addOptionalRow(1);
  EXPECT_EQ(std::move(adder).resultTable(),
            makeIdTableFromVector({{10, 100}, {20, U}}));

  EXPECT_THAT(filter.matches_, ElementsAre(FieldsAre(0u, ElementsAre(0u, 0u))));
  // The left input is identified by the address of its first column.
  EXPECT_THAT(filter.leftTableIdentifiers_,
              ElementsAre(reinterpret_cast<std::uintptr_t>(
                  memoryOf(left.getColumn(0)))));
  EXPECT_EQ(filter.leftColumns_, makeIdTableFromVector({{10}, {20}}));
  EXPECT_EQ(filter.leftInput_, left);
  // The left input is an `IdTable` without a local vocab.
  EXPECT_THAT(filter.localVocabsOfLeftInput_, ElementsAre(nullptr));
}

// Test that the `OptionalJoinRowFilter` gets the local vocab of the current
// left input, also with the last `flush` for a left input, which happens when
// the next input is set.
TEST(AddCombinedRowToTable, rowFilterGetsTheLocalVocabOfTheLeftInput) {
  IdTableWithVocab left1{makeIdTableFromVector({{1, 10}})};
  IdTableWithVocab left2{makeIdTableFromVector({{2, 20}})};
  IdTableWithVocab right{makeIdTableFromVector({{1, 100}, {2, 200}})};
  ad_utility::AddCombinedRowToIdTable adder{
      1, IdTable{3, ad_utility::testing::makeAllocator()},
      std::make_shared<ad_utility::CancellationHandle<>>(), true, 100};
  auto& filter = setTestRowFilter(adder);
  adder.setInput(left1, right);
  adder.addRow(0, 0);
  // The row with `left1` is written when the input changes.
  adder.setInput(left2, right);
  adder.addRow(0, 1);
  EXPECT_EQ(std::move(adder).resultTable(),
            makeIdTableFromVector({{1, 10, 100}, {2, 20, 200}}));
  EXPECT_THAT(filter.localVocabsOfLeftInput_,
              ElementsAre(&left1.localVocab_, &left2.localVocab_));
}

// Test that before the rows of a `flush` are written, the
// `OptionalJoinRowFilter` gets the left row of the first of them, also if it
// comes from `addOptionalRow`.
TEST(AddCombinedRowToTable, beforeWritingRowsGetsTheFirstLeftRow) {
  auto left = makeIdTableFromVector({{1, 10}, {2, 20}});
  auto right = makeIdTableFromVector({{1, 100}});
  auto adder = makeAdderWithThreeColumns(left, right, 1);
  auto& filter = setTestRowFilter(adder);
  adder.addOptionalRow(1);
  adder.addRow(0, 0);
  const auto leftInput =
      reinterpret_cast<std::uintptr_t>(memoryOf(left.getColumn(0)));
  EXPECT_THAT(filter.firstLeftRows_,
              ElementsAre(FieldsAre(leftInput, 1u), FieldsAre(leftInput, 0u)));
}

// Test that a `flush` in the middle of `addOptionalRows` also tells the
// `OptionalJoinRowFilter` the first left row of each written chunk.
TEST(AddCombinedRowToTable, addOptionalRowsGivesTheFirstLeftRowOfEachChunk) {
  auto left = makeIdTableFromVector({{1, 10}, {2, 20}, {3, 30}});
  auto right = makeIdTableFromVector({{1, 100}});
  auto adder = makeAdderWithThreeColumns(left, right, 2);
  auto& filter = setTestRowFilter(adder);
  adder.addOptionalRows(ql::views::iota(0u, 3u));
  adder.addRow(0, 0);
  const auto leftInput =
      reinterpret_cast<std::uintptr_t>(memoryOf(left.getColumn(0)));
  EXPECT_THAT(filter.firstLeftRows_,
              ElementsAre(FieldsAre(leftInput, 0u), FieldsAre(leftInput, 2u)));
}

// Test that the rows that the `OptionalJoinRowFilter` appends before the rows
// of a `flush` are written come before them and are not filtered.
TEST(AddCombinedRowToTable, rowsAppendedBeforeWritingComeFirst) {
  auto left = makeIdTableFromVector({{1, 10}, {1, 20}});
  auto right = makeIdTableFromVector({{1, 100}});
  auto adder = makeAdderWithThreeColumns(left, right);
  auto& filter = setTestRowFilter(adder);
  // The explicit `std::vector<size_t>` avoids a false positive of GCC 12's
  // `-Warray-bounds`.
  filter.removedLeftRows_ = std::vector<size_t>{0};
  filter.rowsToAppendBeforeWriting_ = makeIdTableFromVector({{0, 5, U}});
  adder.addRow(0, 0);
  adder.addRow(1, 0);
  EXPECT_EQ(std::move(adder).resultTable(),
            makeIdTableFromVector({{0, 5, U}, {1, 20, 100}}));
}

// Test that the rows that the `OptionalJoinRowFilter` removes are not part of
// the result.
TEST(AddCombinedRowToTable, rowFilterRemovesRows) {
  auto left = makeIdTableFromVector({{1, 10}, {1, 20}, {1, 30}});
  auto right = makeIdTableFromVector({{1, 100}});
  // With a small buffer, the filter gets the rows in several calls.
  for (size_t bufferSize : {1, 2, 100}) {
    auto adder = makeAdderWithThreeColumns(left, right, bufferSize);
    // The explicit `std::vector<size_t>` avoids a false positive of GCC 12's
    // `-Warray-bounds`.
    setTestRowFilter(adder).removedLeftRows_ = std::vector<size_t>{1};
    adder.addRows(std::vector<size_t>{0, 1, 2}, std::vector<size_t>{0});
    EXPECT_EQ(std::move(adder).resultTable(),
              makeIdTableFromVector({{1, 10, 100}, {1, 30, 100}}))
        << "buffer size " << bufferSize;
  }
}

// Test that `finishPreviousLeftRows` writes the buffered rows and lets the
// filter append rows, which are passed to the blockwise callback with the next
// `flush`.
TEST(AddCombinedRowToTable, appendedRowsArePassedOnWithTheNextFlush) {
  auto left = makeIdTableFromVector({{1, 10}});
  auto right = makeIdTableFromVector({{1, 100}});
  IdTable seenByCallback{3, ad_utility::testing::makeAllocator()};
  auto adder = makeAdderWithThreeColumns(
      left, right, 100, [&seenByCallback](IdTable& table, LocalVocab&) {
        seenByCallback = table.clone();
      });
  setTestRowFilter(adder).rowsToAppend_ = makeIdTableFromVector({{1, 10, U}});
  adder.addRow(0, 0);
  adder.finishPreviousLeftRows();
  EXPECT_EQ(seenByCallback, makeIdTableFromVector({{1, 10, 100}}));
  adder.addRow(0, 0);
  adder.flush();
  EXPECT_EQ(seenByCallback,
            makeIdTableFromVector({{1, 10, 100}, {1, 10, U}, {1, 10, 100}}));
}

// Test that moving the result out finishes the left rows, so the rows that the
// filter appends then are part of the result.
TEST(AddCombinedRowToTable, resultTableFinishesTheLeftRows) {
  auto left = makeIdTableFromVector({{1, 10}});
  auto right = makeIdTableFromVector({{1, 100}});
  auto adder = makeAdderWithThreeColumns(left, right);
  setTestRowFilter(adder).rowsToAppend_ = makeIdTableFromVector({{1, 10, U}});
  adder.addRow(0, 0);
  EXPECT_EQ(std::move(adder).resultTable(),
            makeIdTableFromVector({{1, 10, 100}, {1, 10, U}}));
}

// Test that a filter can only be set before the first row is added, and it must
// not be `nullptr`.
TEST(AddCombinedRowToTable, setRowFilterBeforeTheFirstRow) {
  auto left = makeIdTableFromVector({{1, 10}});
  auto right = makeIdTableFromVector({{1, 100}});
  auto adder = makeAdderWithThreeColumns(left, right);
  EXPECT_THROW(adder.setRowFilter(nullptr), ad_utility::Exception);
  adder.addRow(0, 0);
  EXPECT_THROW(adder.setRowFilter(std::make_unique<TestRowFilter>()),
               ad_utility::Exception);
}

INSTANTIATE_TEST_SUITE_P(AddCombinedRowToTable, RowAdderTest,
                         ::testing::Combine(::testing::Values(1u, 2u, 3u, 4u,
                                                              5u, 6u, 7u, 8u,
                                                              9u, 10u, 100000u),
                                            ::testing::Values(true, false)));
}  // namespace
