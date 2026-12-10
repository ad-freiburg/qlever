// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "../util/AllocatorTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IdTestHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
#include "../util/OperationTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/TripleComponentTestHelpers.h"
#include "./LazyJoinTestHelpers.h"
#include "./ValuesForTesting.h"
#include "engine/CallFixedSize.h"
#include "engine/JoinHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/idTable/IdTable.h"
#include "engine/operation/Bind.h"
#include "engine/operation/Filter.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/NeutralOptional.h"
#include "engine/operation/OptionalJoin.h"
#include "engine/operation/Sort.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "index/TripleComponentConversions.h"
#include "util/joinAlgorithms/IndexNestedLoopJoin.h"

using ad_utility::testing::makeLocalVocab;

using ad_utility::testing::makeAllocator;
using namespace ad_utility::testing;
namespace {
auto V = VocabId;
constexpr auto U = Id::makeUndefined();
using JoinColumns = std::vector<std::array<ColumnIndex, 2>>;

// Return the rows of `table`.
template <typename Table>
std::vector<std::vector<Id>> getRows(const Table& table) {
  std::vector<std::vector<Id>> rows;
  for (const auto& row : table) {
    rows.emplace_back(row.begin(), row.end());
  }
  return rows;
}

// Return a matcher that checks that an `IdTableView<0>` contains the same rows
// as `expected`, but in an arbitrary order.
auto matchesUnordered(const IdTable& expected) {
  return ::testing::ResultOf(
      [](const auto& table) { return getRows(table); },
      ::testing::UnorderedElementsAreArray(getRows(expected)));
}

// Return `true` iff the rows of `table` are sorted by the `sortColumns`.
bool isSortedBy(const IdTableView<0>& table,
                std::vector<ColumnIndex> sortColumns) {
  return ql::ranges::is_sorted(
      table, [&sortColumns](const auto& rowA, const auto& rowB) {
        for (auto col : sortColumns) {
          if (rowA[col] != rowB[col]) {
            return rowA[col] < rowB[col];
          }
        }
        return false;
      });
}

void testOptionalJoin(const IdTable& inputA, const IdTable& inputB,
                      JoinColumns jcls, const IdTable& expectedResult) {
  auto* qec = ad_utility::testing::getQec();
  {
    IdTable result{inputA.numColumns() + inputB.numColumns() - jcls.size(),
                   makeAllocator()};
    // Join a and b on the column pairs 1,2 and 2,1 (entries from columns 1 of
    // a have to equal those of column 2 of b and vice versa).
    OptionalJoin{qec, idTableToExecutionTree(qec, inputA),
                 idTableToExecutionTree(qec, inputB)}
        .optionalJoin(inputA.asStaticView<0>(), inputB.asStaticView<0>(), jcls,
                      &result);
    ASSERT_EQ(expectedResult, result);
  }

  {
    std::vector<std::optional<Variable>> varsLeft;
    for (size_t i = 0; i < inputA.numColumns(); ++i) {
      varsLeft.emplace_back(absl::StrCat("?left_", i));
    }
    std::vector<std::optional<Variable>> varsRight;
    for (size_t i = 0; i < inputB.numColumns(); ++i) {
      varsRight.emplace_back(absl::StrCat("?right_", i));
    }
    std::vector<ColumnIndex> leftSorted;
    std::vector<ColumnIndex> rightSorted;
    size_t idx = 0;
    for (auto [left, right] : jcls) {
      varsLeft.at(left) = Variable(absl::StrCat("?joinColumn_", idx));
      varsRight.at(right) = Variable(absl::StrCat("?joinColumn_", idx));
      leftSorted.push_back(left);
      rightSorted.push_back(right);
      ++idx;
    }
    auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputA.clone(), varsLeft, false, std::move(leftSorted));
    auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputB.clone(), varsRight, false, std::move(rightSorted));
    OptionalJoin opt{qec, left, right};

    auto result = opt.computeResultOnlyForTesting();
    ASSERT_EQ(result.idTableView(), expectedResult);
  }
}

// Helper function to test lazy join implementations.
void testLazyOptionalJoin(
    std::vector<IdTable> leftTables, std::vector<IdTable> rightTables,
    const std::vector<IdTable>& expectedResult, bool singleVar = false,
    ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) {
  auto g = generateLocationTrace(location);
  auto qec = ad_utility::testing::getQec();

  auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(leftTables),
      singleVar ? std::vector<std::optional<Variable>>{Variable{"?x"}}
                : std::vector<std::optional<Variable>>{Variable{"?x"},
                                                       Variable{"?y"}},
      false, std::vector<ColumnIndex>{0});
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(rightTables),
      singleVar ? std::vector<std::optional<Variable>>{Variable{"?x"}}
                : std::vector<std::optional<Variable>>{Variable{"?x"},
                                                       Variable{"?z"}},
      false, std::vector<ColumnIndex>{0});
  OptionalJoin opt{qec, left, right};

  {
    qec->getQueryTreeCache().clearAll();

    auto result = opt.computeResultOnlyForTesting(true);

    ASSERT_FALSE(result.isFullyMaterialized());

    std::vector<IdTable> actualResult;

    for (auto& [idTable, _] : result.idTables()) {
      actualResult.push_back(std::move(idTable));
    }

    // Provide nicer error messages
    EXPECT_EQ(actualResult.size(), expectedResult.size());
    EXPECT_EQ(actualResult, expectedResult);
  }

  {
    qec->getQueryTreeCache().clearAll();

    auto result = opt.computeResultOnlyForTesting(false);

    ASSERT_TRUE(result.isFullyMaterialized());

    IdTable expected{opt.getResultWidth(), qec->getAllocator()};

    for (const IdTable& idTable : expectedResult) {
      expected.insertAtEnd(idTable);
    }

    EXPECT_EQ(result.idTableView(), expected);
  }
}
}  // namespace

TEST(OptionalJoin, singleColumnRightIsEmpty) {
  auto a = makeIdTableFromVector({{U}, {2}, {3}});
  IdTable b(1, makeAllocator());
  auto expected = makeIdTableFromVector({{U}, {2}, {3}});
  testOptionalJoin(a, b, {{0, 0}}, expected);
}

TEST(OptionalJoin, singleColumnLeftIsEmpty) {
  IdTable a(1, makeAllocator());
  auto b = makeIdTableFromVector({{U}, {2}, {3}});
  testOptionalJoin(a, b, {{0, 0}}, a);
}

TEST(OptionalJoin, singleColumnPreexistingNulloptsLeft) {
  auto a = makeIdTableFromVector({{U}, {U}, {2}, {3}, {4}});
  auto b = makeIdTableFromVector({{3}, {5}});
  auto expected = makeIdTableFromVector({{2}, {3}, {3}, {3}, {4}, {5}, {5}});
  testOptionalJoin(a, b, {{0, 0}}, expected);
}

TEST(OptionalJoin, singleColumnPreexistingNulloptsRight) {
  auto a = makeIdTableFromVector({{0}, {3}, {5}});
  auto b = makeIdTableFromVector({{U}, {U}, {2}, {3}, {4}});
  auto expected = makeIdTableFromVector({{0}, {0}, {3}, {3}, {3}, {5}, {5}});
  testOptionalJoin(a, b, {{0, 0}}, expected);
}

TEST(OptionalJoin, singleColumnPreexistingNulloptsBoth) {
  auto a = makeIdTableFromVector({{U}, {U}, {0}, {3}, {3}, {5}, {6}});
  auto b = makeIdTableFromVector({{U}, {2}, {3}, {5}});
  auto expected = makeIdTableFromVector({{U},
                                         {U},
                                         {0},
                                         {2},
                                         {2},
                                         {3},
                                         {3},
                                         {3},
                                         {3},
                                         {3},
                                         {3},
                                         {5},
                                         {5},
                                         {5},
                                         {5},
                                         {6}});
  testOptionalJoin(a, b, {{0, 0}}, expected);
}

TEST(OptionalJoin, twoColumnsPreexistingUndefLeft) {
  {
    auto a = makeIdTableFromVector({{U, U}, {U, 3}, {3, U}, {3, U}});
    auto b = makeIdTableFromVector({{3, 3}});
    auto expected = makeIdTableFromVector({{3, 3}, {3, 3}, {3, 3}, {3, 3}});
    testOptionalJoin(a, b, {{0, 0}, {1, 1}}, expected);
  }

  {
    auto a = makeIdTableFromVector({{U, U},
                                    {U, 2},
                                    {U, 3},
                                    {U, 123},
                                    {0, 1},
                                    {3, U},
                                    {3, U},
                                    {3, 7},
                                    {4, U},
                                    {5, 2},
                                    {6, U},
                                    {18, U}});
    auto b = makeIdTableFromVector(
        {{0, 0}, {0, 1}, {0, 1}, {3, 3}, {5, 2}, {6, 12}, {20, 3}});
    // TODO<joka921> This is the result for the case that the sorting is not
    // corrected.
    /*
    auto expected = makeIdTableFromVector({{0, 0},  {0, 1},  {0, 1},   {0, 1},
    {0, 1}, {3, 3},  {3, 3},  {3, 3},   {3, 3},  {3, 7}, {5, 2},  {5, 2},  {5,
    2},   {6, 12}, {6, 12}, {20, 3}, {20, 3}, {U, 123}, {4, U},  {18, U}});
                                */
    auto expected = makeIdTableFromVector(
        {{U, 123}, {0, 0},  {0, 1},  {0, 1},  {0, 1},  {0, 1}, {3, 3},
         {3, 3},   {3, 3},  {3, 3},  {3, 7},  {4, U},  {5, 2}, {5, 2},
         {5, 2},   {6, 12}, {6, 12}, {18, U}, {20, 3}, {20, 3}});
    testOptionalJoin(a, b, {{0, 0}, {1, 1}}, expected);
  }
}

TEST(OptionalJoin, twoColumnsPreexistingUndefRight) {
  {
    auto a = makeIdTableFromVector(
        {{0, 0}, {0, 1}, {0, 1}, {3, 3}, {5, 2}, {6, 12}, {20, 3}});
    auto b = makeIdTableFromVector({{U, U},
                                    {U, 2},
                                    {U, 3},
                                    {U, 123},
                                    {0, 1},
                                    {3, U},
                                    {3, U},
                                    {3, 7},
                                    {4, U},
                                    {5, 2},
                                    {6, U},
                                    {18, U}});
    auto expected = makeIdTableFromVector({{0, 0},
                                           {0, 1},
                                           {0, 1},
                                           {0, 1},
                                           {0, 1},
                                           {3, 3},
                                           {3, 3},
                                           {3, 3},
                                           {3, 3},
                                           {5, 2},
                                           {5, 2},
                                           {5, 2},
                                           {6, 12},
                                           {6, 12},
                                           {20, 3},
                                           {20, 3}});

    testOptionalJoin(a, b, {{0, 0}, {1, 1}}, expected);
  }
}

TEST(OptionalJoin, twoColumnsPreexistingUndefBoth) {
  {
    auto a = makeIdTableFromVector({{12, U}});
    auto b = makeIdTableFromVector({{U, U}, {U, 3}, {U, 123}});
    auto expected = makeIdTableFromVector({{12, U}, {12, 3}, {12, 123}});

    testOptionalJoin(a, b, {{0, 0}, {1, 1}}, expected);
  }
  {
    auto a = makeIdTableFromVector(
        {{0, 0}, {0, 1}, {0, 1}, {3, 3}, {5, U}, {6, 12}, {12, U}, {20, 3}});
    auto b = makeIdTableFromVector({{U, U},
                                    {U, 2},
                                    {U, 3},
                                    {U, 123},
                                    {0, 1},
                                    {3, U},
                                    {3, U},
                                    {3, 7},
                                    {4, U},
                                    {5, 2},
                                    {6, U},
                                    {18, U}});
    auto expected = makeIdTableFromVector(
        {{0, 0},  {0, 1},    {0, 1},  {0, 1},  {0, 1},  {3, 3},
         {3, 3},  {3, 3},    {3, 3},  {5, U},  {5, 2},  {5, 2},
         {5, 3},  {5, 123},  {6, 12}, {6, 12}, {12, U}, {12, 2},
         {12, 3}, {12, 123}, {20, 3}, {20, 3}});

    testOptionalJoin(a, b, {{0, 0}, {1, 1}}, expected);
  }
}

TEST(OptionalJoin, multipleColumnsNoUndef) {
  {
    IdTable a{makeIdTableFromVector(
        {{4, 1, 2}, {2, 1, 3}, {1, 1, 4}, {2, 2, 1}, {1, 3, 1}})};
    IdTable b{
        makeIdTableFromVector({{3, 3, 1}, {1, 8, 1}, {4, 2, 2}, {1, 1, 3}})};
    // Join a and b on the column pairs 1,2 and 2,1 (entries from columns 1 of
    // a have to equal those of column 2 of b and vice versa).
    JoinColumns jcls{{1, 2}, {2, 1}};

    IdTable expectedResult = makeIdTableFromVector(
        {{4, 1, 2, U}, {2, 1, 3, 3}, {1, 1, 4, U}, {2, 2, 1, U}, {1, 3, 1, 1}});

    testOptionalJoin(a, b, jcls, expectedResult);
  }

  {
    // Test the optional join with variable sized data.
    IdTable va{makeIdTableFromVector(
        {{1, 2, 3, 4, 5, 6}, {1, 2, 3, 7, 5, 6}, {7, 6, 5, 4, 3, 2}})};

    IdTable vb{makeIdTableFromVector({{2, 3, 4}, {2, 3, 5}, {6, 7, 4}})};

    JoinColumns jcls{{1, 0}, {2, 1}};

    // For easier checking.
    auto expectedResult = makeIdTableFromVector({{1, 2, 3, 4, 5, 6, 4},
                                                 {1, 2, 3, 4, 5, 6, 5},
                                                 {1, 2, 3, 7, 5, 6, 4},
                                                 {1, 2, 3, 7, 5, 6, 5},
                                                 {7, 6, 5, 4, 3, 2, U}});

    testOptionalJoin(va, vb, jcls, expectedResult);
  }
}

TEST(OptionalJoin, specialOptionalJoinTwoColumns) {
  {
    IdTable a{makeIdTableFromVector({{V(4), V(1), V(2)},
                                     {V(2), V(1), V(3)},
                                     {V(1), V(1), V(4)},
                                     {V(2), V(2), U},
                                     {V(1), V(3), V(1)}})};
    IdTable b{
        makeIdTableFromVector({{3, 3, 1}, {1, 8, 1}, {4, 2, 2}, {1, 1, 3}})};
    // Join a and b on the column pairs 1,2 and 2,1 (entries from columns 1 of
    // a have to equal those of column 2 of b and vice versa).
    JoinColumns jcls{{1, 2}, {2, 1}};

    IdTable expectedResult = makeIdTableFromVector(
        {{4, 1, 2, U}, {2, 1, 3, 3}, {1, 1, 4, U}, {2, 2, 2, 4}, {1, 3, 1, 1}});

    testOptionalJoin(a, b, jcls, expectedResult);
  }
  {
    // Test a corner case that previously contained a bug.
    IdTable a{makeIdTableFromVector({{4, U, 2}})};
    IdTable b{makeIdTableFromVector({{3, 3, 1}})};
    // Join a and b on the column pairs 1,2 and 2,1 (entries from columns 1 of
    // a have to equal those of column 2 of b and vice versa).
    JoinColumns jcls{{1, 2}, {2, 1}};

    IdTable expectedResult = makeIdTableFromVector({{4, U, 2, U}});

    testOptionalJoin(a, b, jcls, expectedResult);
  }
}

TEST(OptionalJoin, gallopingJoin) {
  {
    IdTable a{makeIdTableFromVector({{5}, {327}, {4938}, {100000000}})};
    IdTable expectedResult{makeIdTableFromVector(
        {{5, 17}, {327, U}, {4938, 4950}, {100000000, U}})};

    VectorTable bInput;
    for (int64_t i = 0; i < 300; ++i) {
      bInput.emplace_back(std::vector<IntOrId>{i, i + 12});
    }
    auto numElementsInLarger =
        std::max<int64_t>(10000, a.numRows() * GALLOP_THRESHOLD + 1);
    for (int64_t i = 400; i < numElementsInLarger; ++i) {
      bInput.emplace_back(std::vector<IntOrId>{i, i + 12});
    }
    IdTable b{makeIdTableFromVector(bInput)};
    // Join on the first column
    JoinColumns jcls{{0, 0}};

    testOptionalJoin(a, b, jcls, expectedResult);
  }
  // Also test the case that the largest element of `a` is less than the largest
  // element of `b`.
  {
    IdTable a{makeIdTableFromVector({{5}, {327}, {328}})};
    IdTable expectedResult{
        makeIdTableFromVector({{5, 17}, {327, U}, {328, U}})};

    VectorTable bInput;
    for (int64_t i = 0; i < 300; ++i) {
      bInput.emplace_back(std::vector<IntOrId>{i, i + 12});
    }
    auto numElementsInLarger =
        std::max<int64_t>(10000, a.numRows() * GALLOP_THRESHOLD + 1);
    for (int64_t i = 400; i < numElementsInLarger; ++i) {
      bInput.emplace_back(std::vector<IntOrId>{i, i + 12});
    }
    IdTable b{makeIdTableFromVector(bInput)};
    // Join on the first column
    JoinColumns jcls{{0, 0}};

    testOptionalJoin(a, b, jcls, expectedResult);
  }
}

// _____________________________________________________________________________
TEST(OptionalJoin, computeOptionalJoinIndexNestedLoopJoinOptimization) {
  auto* qec = ad_utility::testing::getQec();
  LocalVocabEntry entryA = localVocabEntryFromStringRepresentation(
      "\"a\"", qec->getLocalVocabContext());
  LocalVocabEntry entryB = localVocabEntryFromStringRepresentation(
      "\"b\"", qec->getLocalVocabContext());

  LocalVocab leftVocab = makeLocalVocab();
  leftVocab.getIndexAndAddIfNotContained(entryA);
  LocalVocab rightVocab = makeLocalVocab();
  rightVocab.getIndexAndAddIfNotContained(entryB);

  // From this table columns 1 and 2 will be used for the join.
  IdTable a = makeIdTableFromVector(
      {{1, 1, 2}, {4, 2, 1}, {2, 8, 1}, {3, 8, 2}, {4, 8, 2}});

  // From this table columns 2 and 1 will be used for the join.
  // This is deliberately not sorted to check the optimization that avoids
  // sorting on the right if bigger
  IdTable b = makeIdTableFromVector({{7, 2, 1, 5},
                                     {1, 3, 3, 5},
                                     {1, 8, 1, 5},
                                     {7, 2, 8, 14},
                                     {6, 2, 8, 12},
                                     {14, 15, 16, 17}});
  IdTable expected = makeIdTableFromVector({{1, 1, 2, 7, 5},
                                            {3, 8, 2, 7, 14},
                                            {4, 8, 2, 7, 14},
                                            {3, 8, 2, 6, 12},
                                            {4, 8, 2, 6, 12},
                                            {4, 2, 1, U, U},
                                            {2, 8, 1, U, U}});

  for (bool forceFullyMaterialized : {false, true}) {
    for (bool sortedOutputRequired : {false, true}) {
      OptionalJoin optionalJoin{
          qec,
          ad_utility::makeExecutionTree<ValuesForTesting>(
              qec, a.clone(),
              std::vector<std::optional<Variable>>{std::nullopt, Variable{"?a"},
                                                   Variable{"?b"}},
              false, std::vector<ColumnIndex>{1, 2}, leftVocab.clone()),
          ad_utility::makeExecutionTree<ValuesForTesting>(
              qec, b.clone(),
              std::vector<std::optional<Variable>>{
                  std::nullopt, Variable{"?b"}, Variable{"?a"}, std::nullopt},
              false, std::vector<ColumnIndex>{}, rightVocab.clone(),
              std::nullopt, forceFullyMaterialized),
          true, sortedOutputRequired};
      auto result = optionalJoin.computeResultOnlyForTesting(false);
      ASSERT_TRUE(result.isFullyMaterialized());
      EXPECT_EQ(optionalJoin.runtimeInfo().details_["algorithm"],
                "index-nested-loop-join");

      if (sortedOutputRequired) {
        // The output of the index nested loop join is sorted afterwards.
        EXPECT_THAT(result.sortedBy(), ::testing::ElementsAre(1, 2));
        EXPECT_THAT(result.idTableView(), matchesUnordered(expected));
        EXPECT_TRUE(isSortedBy(result.idTableView(), {1, 2}));
      } else {
        EXPECT_THAT(result.sortedBy(), ::testing::IsEmpty());
        EXPECT_EQ(result.idTableView(), expected);
      }
      EXPECT_THAT(result.localVocab().getAllWordsForTesting(),
                  ::testing::UnorderedElementsAre(entryA, entryB));

      const auto& runtimeInfo =
          optionalJoin.getChildren().at(1)->getRootOperation()->runtimeInfo();
      EXPECT_EQ(runtimeInfo.status_, RuntimeInformation::Status::optimizedOut);
      EXPECT_EQ(runtimeInfo.numRows_, 0);
    }
  }
}

// _____________________________________________________________________________
TEST(OptionalJoin, computeLazyOptionalJoinIndexNestedLoopJoinOptimization) {
  auto* qec = ad_utility::testing::getQec();
  LocalVocabEntry entryA = localVocabEntryFromStringRepresentation(
      "\"a\"", qec->getLocalVocabContext());
  LocalVocabEntry entryB = localVocabEntryFromStringRepresentation(
      "\"b\"", qec->getLocalVocabContext());

  LocalVocab leftVocab = makeLocalVocab();
  leftVocab.getIndexAndAddIfNotContained(entryA);
  LocalVocab rightVocab = makeLocalVocab();
  rightVocab.getIndexAndAddIfNotContained(entryB);

  // From this table columns 1 and 2 will be used for the join.
  IdTable a = makeIdTableFromVector(
      {{1, 1, 2}, {4, 2, 1}, {2, 8, 1}, {3, 8, 2}, {4, 8, 2}});

  // From these tables columns 2 and 1 will be used for the join.
  // This is deliberately not sorted to check the optimization that avoids
  // sorting on the right if bigger
  std::vector<IdTable> rightTables;
  rightTables.push_back(makeIdTableFromVector(
      {{7, 2, 1, 5}, {1, 3, 3, 5}, {1, 8, 1, 5}, {7, 2, 8, 14}}));
  rightTables.push_back(
      makeIdTableFromVector({{6, 2, 8, 12}, {14, 15, 16, 17}}));

  auto expected0 = makeIdTableFromVector(
      {{1, 1, 2, 7, 5}, {3, 8, 2, 7, 14}, {4, 8, 2, 7, 14}});
  auto expected1 = makeIdTableFromVector({{3, 8, 2, 6, 12}, {4, 8, 2, 6, 12}});
  auto expected2 = makeIdTableFromVector({{4, 2, 1, U, U}, {2, 8, 1, U, U}});

  OptionalJoin optionalJoin{
      qec,
      ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, std::move(a),
          std::vector<std::optional<Variable>>{std::nullopt, Variable{"?a"},
                                               Variable{"?b"}},
          false, std::vector<ColumnIndex>{1, 2}, std::move(leftVocab)),
      ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, std::move(rightTables),
          std::vector<std::optional<Variable>>{std::nullopt, Variable{"?b"},
                                               Variable{"?a"}, std::nullopt},
          false, std::vector<ColumnIndex>{}, std::move(rightVocab)),
      true, false};
  auto result = optionalJoin.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());

  std::vector<IdTable> actualTables;
  std::vector<LocalVocab> actualVocabs;
  for (auto& [idTable, localVocab] : result.idTables()) {
    actualTables.emplace_back(std::move(idTable));
    actualVocabs.emplace_back(std::move(localVocab));
  }

  using namespace ::testing;

  EXPECT_THAT(actualTables,
              ElementsAre(Eq(std::cref(expected0)), Eq(std::cref(expected1)),
                          Eq(std::cref(expected2))));
  ASSERT_EQ(actualVocabs.size(), 3);
  EXPECT_THAT(actualVocabs.at(0).getAllWordsForTesting(),
              UnorderedElementsAre(entryA, entryB));
  EXPECT_THAT(actualVocabs.at(1).getAllWordsForTesting(),
              UnorderedElementsAre(entryA, entryB));
  EXPECT_THAT(actualVocabs.at(2).getAllWordsForTesting(),
              UnorderedElementsAre(entryA));

  const auto& runtimeInfo =
      optionalJoin.getChildren().at(1)->getRootOperation()->runtimeInfo();
  EXPECT_EQ(runtimeInfo.status_, RuntimeInformation::Status::optimizedOut);
  EXPECT_EQ(runtimeInfo.numRows_, 0);
}

// _____________________________________________________________________________
TEST(OptionalJoin, clone) {
  auto qec = ad_utility::testing::getQec();
  auto a = makeIdTableFromVector({{0}});
  auto left = idTableToExecutionTree(qec, a);
  auto right = idTableToExecutionTree(qec, a);
  OptionalJoin opt{qec, left, right};

  auto clone = opt.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(opt, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), opt.getDescriptor());
}

// _____________________________________________________________________________
TEST(OptionalJoin, limitAndOffsetArePushedDownToLeftChild) {
  auto qec = ad_utility::testing::getQec();
  auto a = makeIdTableFromVector({{0}});
  auto makeOptionalJoin = [&qec, &a]() {
    return OptionalJoin{qec, idTableToExecutionTree(qec, a),
                        idTableToExecutionTree(qec, a)};
  };
  auto expectChildLimits = [](OptionalJoin& optionalJoin,
                              std::optional<uint64_t> limit,
                              ad_utility::source_location loc =
                                  AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    auto children = optionalJoin.getChildren();
    EXPECT_EQ(children.at(0)->getRootOperation()->getLimitOffset(),
              LimitOffsetClause{limit});
    // The right side is optional, so reducing it could drop matches.
    EXPECT_TRUE(
        children.at(1)->getRootOperation()->getLimitOffset().isUnconstrained());
  };

  {
    // The left child only has to supply `limit + offset` rows.
    auto optionalJoin = makeOptionalJoin();
    optionalJoin.applyLimitOffset({2, 3}, false);
    expectChildLimits(optionalJoin, 5);
  }
  {
    // A `LIMIT`/`OFFSET` that is applied on top of a previous one (which
    // happens for nested subqueries) must not shrink the limit of the left
    // child too much. Here the result consists of the rows 5 and 6, so the
    // left child still has to supply 7 rows.
    auto optionalJoin = makeOptionalJoin();
    optionalJoin.applyLimitOffset({10, 5}, false);
    expectChildLimits(optionalJoin, 15);
    optionalJoin.applyLimitOffset({2, 0}, false);
    expectChildLimits(optionalJoin, 7);
  }
  {
    // Adding up the limit and the offset must not overflow.
    auto optionalJoin = makeOptionalJoin();
    optionalJoin.applyLimitOffset({std::numeric_limits<uint64_t>::max(), 1},
                                  false);
    expectChildLimits(optionalJoin, std::nullopt);
  }
  {
    // Without a limit there is no bound that could be pushed down.
    auto optionalJoin = makeOptionalJoin();
    optionalJoin.applyLimitOffset({std::nullopt, 8}, false);
    expectChildLimits(optionalJoin, std::nullopt);
  }
}

// Test that the runtime information of a lazy `OptionalJoin` with a `LIMIT`
// counts only the rows after the `LIMIT`, has no `LIMIT` row as its parent, and
// does not count its rows for its left child.
//
// NOTE: `OptionalJoin` pushes a `LIMIT` down to its left child, but still
// applies it to its own result (`LimitOffsetHandling::PARTIAL`).
TEST(OptionalJoin, lazyResultWithLimitCountsRowsAfterLimit) {
  using Vars = std::vector<std::optional<Variable>>;
  auto qec = ad_utility::testing::getQec();
  auto makeLazyChild = [qec](IdTable table, Vars variables) {
    std::vector<IdTable> tables;
    tables.push_back(std::move(table));
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(tables), std::move(variables), false,
        std::vector<ColumnIndex>{0});
  };
  // The runtime information of a lazy result is only updated if the operation
  // is owned by a `shared_ptr`.
  auto optionalJoin = std::make_shared<OptionalJoin>(
      qec, makeLazyChild(makeIdTableFromVector({{1}, {2}}), {Variable{"?x"}}),
      makeLazyChild(makeIdTableFromVector({{1, 10}, {1, 20}}),
                    {Variable{"?x"}, Variable{"?y"}}));
  optionalJoin->applyLimitOffset({1}, false);

  auto result =
      optionalJoin->getResult(true, ComputationMode::LAZY_IF_SUPPORTED);
  ASSERT_FALSE(result->isFullyMaterialized());
  // The left child yields one row because of the pushed-down `LIMIT`, which
  // has two partners, so the `OptionalJoin` has two rows before its own
  // `LIMIT` and one after it.
  EXPECT_EQ(aggregateTables(result->idTables(), 2).first,
            makeIdTableFromVector({{1, 10}}));

  const auto& rti = optionalJoin->runtimeInfo();
  EXPECT_EQ(rti.descriptor_, optionalJoin->getDescriptor());
  EXPECT_EQ(rti.numRows_, 1);
  ASSERT_EQ(rti.children_.size(), 2);
  EXPECT_EQ(rti.children_.at(0)->numRows_, 1);
}

// _____________________________________________________________________________
TEST(OptionalJoin, lazyOptionalJoin) {
  std::vector<IdTable> expected;
  expected.push_back(makeIdTableFromVector({{V(1), V(11), U},
                                            {V(2), V(10), V(22)},
                                            {V(2), V(12), V(22)},
                                            {V(3), V(10), V(23)},
                                            {V(3), V(13), V(23)},
                                            {V(4), V(14), U},
                                            {V(5), V(15), U}}));

  std::vector<IdTable> leftTables;
  leftTables.push_back(makeIdTableFromVector({{U, V(10)}, {V(1), V(11)}}));
  leftTables.push_back(makeIdTableFromVector({{2, 12}, {3, 13}}));
  leftTables.push_back(makeIdTableFromVector({{4, 14}, {5, 15}}));
  std::vector<IdTable> rightTables;
  rightTables.push_back(makeIdTableFromVector({{V(2), V(22)}}));
  rightTables.push_back(makeIdTableFromVector({{3, 23}}));

  testLazyOptionalJoin(std::move(leftTables), std::move(rightTables),
                       std::move(expected));
}

// Test that a left row is not added a second time with UNDEF when its matches
// end inside the last of the `FETCH_BLOCKS` (3) right blocks fetched at once
// and the right input continues beyond that block.
TEST(OptionalJoin, lazyOptionalJoinMatchesEndInThirdFetchedBlock) {
  // The number of fetched blocks is based on this constant in the code.
  static_assert(ad_utility::detail::FETCH_BLOCKS == 3);
  // One left row and the right blocks [1] [1] [1] [1, 2] [3]. The join reads
  // the first right block and then fetches three more, so the rows with 1 end
  // in the last fetched block without the join knowing it, and the next fetch
  // finds no more rows with 1. Without the block [3], all blocks are read at
  // once.
  std::vector<IdTable> leftTables;
  leftTables.push_back(makeIdTableFromVector({{1, 11}}));
  std::vector<IdTable> rightTables;
  rightTables.push_back(makeIdTableFromVector({{1, 21}}));
  rightTables.push_back(makeIdTableFromVector({{1, 22}}));
  rightTables.push_back(makeIdTableFromVector({{1, 23}}));
  rightTables.push_back(makeIdTableFromVector({{1, 24}, {2, 25}}));
  rightTables.push_back(makeIdTableFromVector({{3, 26}}));

  // The left row is joined with its four matches and nothing else.
  std::vector<IdTable> expected;
  expected.push_back(makeIdTableFromVector(
      {{1, 11, 21}, {1, 11, 22}, {1, 11, 23}, {1, 11, 24}}));

  testLazyOptionalJoin(std::move(leftTables), std::move(rightTables),
                       std::move(expected));
}

// _____________________________________________________________________________
TEST(OptionalJoin, lazyOptionalJoinWithUndefRight) {
  std::vector<IdTable> expected;
  expected.push_back(makeIdTableFromVector({{U, V(10), V(20)},
                                            {V(1), V(11), V(20)},
                                            {V(2), V(12), V(20)},
                                            {V(2), V(10), V(22)},
                                            {V(2), V(12), V(22)},
                                            {V(3), V(13), V(20)}}));

  std::vector<IdTable> leftTables;
  leftTables.push_back(makeIdTableFromVector({{U, V(10)}, {V(1), V(11)}}));
  leftTables.push_back(makeIdTableFromVector({{2, 12}, {3, 13}}));
  std::vector<IdTable> rightTables;
  rightTables.push_back(makeIdTableFromVector({{U, V(20)}, {V(2), V(22)}}));

  testLazyOptionalJoin(std::move(leftTables), std::move(rightTables),
                       std::move(expected));
}

// _____________________________________________________________________________
TEST(OptionalJoin, lazyOptionalJoinWithUndefLeft) {
  std::vector<IdTable> expected;
  expected.push_back(makeIdTableFromVector({{V(1), V(10), V(101)},
                                            {V(1), V(11), V(101)},
                                            {V(3), V(10), V(303)},
                                            {V(3), V(12), V(303)}}));

  std::vector<IdTable> leftTables;
  leftTables.push_back(
      makeIdTableFromVector({{U, V(10)}, {V(1), V(11)}, {V(3), V(12)}}));
  std::vector<IdTable> rightTables;
  rightTables.push_back(
      makeIdTableFromVector({{V(1), V(101)}, {V(3), V(303)}}));

  testLazyOptionalJoin(std::move(leftTables), std::move(rightTables),
                       std::move(expected));
}

// _____________________________________________________________________________
TEST(OptionalJoin, lazyOptionalJoinWithUndefLeftInSeparateTable) {
  std::vector<IdTable> expected;
  expected.push_back(makeIdTableFromVector({{V(1), V(10), V(101)},
                                            {V(1), V(11), V(101)},
                                            {V(3), V(10), V(303)},
                                            {V(3), V(12), V(303)}}));

  std::vector<IdTable> leftTables;
  leftTables.push_back(makeIdTableFromVector({{U, V(10)}}));
  leftTables.push_back(makeIdTableFromVector({{1, 11}, {3, 12}}));
  std::vector<IdTable> rightTables;
  rightTables.push_back(makeIdTableFromVector({{1, 101}, {3, 303}}));

  testLazyOptionalJoin(std::move(leftTables), std::move(rightTables),
                       std::move(expected));
}

// _____________________________________________________________________________
TEST(OptionalJoin, lazyOptionalJoinWithOneMaterializedTable) {
  auto qec = ad_utility::testing::getQec();

  auto expected = makeIdTableFromVector({{U, V(10), V(20)},
                                         {V(1), V(11), V(20)},
                                         {V(2), V(12), V(20)},
                                         {V(2), V(10), V(22)},
                                         {V(2), V(12), V(22)},
                                         {V(3), V(13), V(20)}});

  {
    std::vector<IdTable> rightTables;
    rightTables.push_back(makeIdTableFromVector({{U, V(20)}, {V(2), V(22)}}));

    auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec,
        makeIdTableFromVector({{U, V(10)}, {V(1), V(11)}, {2, 12}, {3, 13}}),
        std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}},
        false, std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt,
        true);
    auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(rightTables),
        std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?z"}},
        false, std::vector<ColumnIndex>{0});
    OptionalJoin opt{qec, left, right};

    qec->getQueryTreeCache().clearAll();

    auto result = opt.computeResultOnlyForTesting(true);

    ASSERT_FALSE(result.isFullyMaterialized());

    auto lazyResult = result.idTables();
    auto it = lazyResult.begin();
    ASSERT_NE(it, lazyResult.end());

    EXPECT_EQ(it->idTable_, expected);

    EXPECT_EQ(++it, lazyResult.end());
  }

  {
    std::vector<IdTable> leftTables;
    leftTables.push_back(makeIdTableFromVector({{U, V(10)}, {V(1), V(11)}}));
    leftTables.push_back(makeIdTableFromVector({{2, 12}, {3, 13}}));

    auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(leftTables),
        std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}},
        false, std::vector<ColumnIndex>{0});
    auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{U, V(20)}, {V(2), V(22)}}),
        std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?z"}},
        false, std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt,
        true);
    OptionalJoin opt{qec, left, right};

    qec->getQueryTreeCache().clearAll();

    auto result = opt.computeResultOnlyForTesting(true);

    ASSERT_FALSE(result.isFullyMaterialized());

    auto lazyResult = result.idTables();
    auto it = lazyResult.begin();
    ASSERT_NE(it, lazyResult.end());

    EXPECT_EQ(it->idTable_, expected);

    EXPECT_EQ(++it, lazyResult.end());
  }
}

// _____________________________________________________________________________
TEST(OptionalJoin, lazyOptionalJoinExceedingChunkSize) {
  std::vector<IdTable> expected;
  expected.push_back(createIdTableOfSizeWithValue(
      qlever::joinHelpers::CHUNK_SIZE, Id::makeFromInt(1)));
  expected.push_back(createIdTableOfSizeWithValue(
      qlever::joinHelpers::CHUNK_SIZE, Id::makeFromInt(2)));

  std::vector<IdTable> leftTables;
  leftTables.push_back(
      makeIdTableFromVector({{Id::makeFromInt(1)}, {Id::makeFromInt(2)}}));
  std::vector<IdTable> rightTables;
  rightTables.push_back(createIdTableOfSizeWithValue(
      qlever::joinHelpers::CHUNK_SIZE, Id::makeFromInt(1)));
  rightTables.push_back(createIdTableOfSizeWithValue(
      qlever::joinHelpers::CHUNK_SIZE, Id::makeFromInt(2)));

  testLazyOptionalJoin(std::move(leftTables), std::move(rightTables),
                       std::move(expected), true);
}

// _____________________________________________________________________________
TEST(OptionalJoin, columnContainsOnlyKnowledgeGraphNodes) {
  using ad_utility::triple_component::Iri;
  auto* qec = getQec();
  auto values1 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?b"}});
  auto values2 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?c"}});
  auto index1 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                         Variable{"?c"}});
  auto index2 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                         Variable{"?b"}});
  auto index3 = ad_utility::makeExecutionTree<NeutralOptional>(
      qec, ad_utility::makeExecutionTree<IndexScan>(
               qec, Permutation::PSO,
               SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                                  Variable{"?c"}}));

  auto testWithTrees =
      [qec](std::shared_ptr<QueryExecutionTree> left,
            std::shared_ptr<QueryExecutionTree> right, bool a, bool b, bool c,
            ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(location);

        OptionalJoin optional{qec, std::move(left), std::move(right)};
        EXPECT_EQ(
            optional.columnContainsOnlyKnowledgeGraphNodes(Variable{"?a"}), a);
        EXPECT_EQ(
            optional.columnContainsOnlyKnowledgeGraphNodes(Variable{"?b"}), b);
        EXPECT_EQ(
            optional.columnContainsOnlyKnowledgeGraphNodes(Variable{"?c"}), c);
        EXPECT_THROW(optional.columnContainsOnlyKnowledgeGraphNodes(
                         Variable{"?notExisting"}),
                     ad_utility::Exception);
      };

  OptionalJoin optional{qec, values1, values1};
  EXPECT_FALSE(optional.columnContainsOnlyKnowledgeGraphNodes(Variable{"?a"}));
  EXPECT_FALSE(optional.columnContainsOnlyKnowledgeGraphNodes(Variable{"?b"}));
  EXPECT_THROW(
      optional.columnContainsOnlyKnowledgeGraphNodes(Variable{"?notExisting"}),
      ad_utility::Exception);

  testWithTrees(values1, values2, false, false, false);
  testWithTrees(index1, values1, true, false, true);
  // Variables that only occur on the right side might be UNDEF.
  testWithTrees(values1, index1, false, false, false);
  testWithTrees(index1, index2, true, false, true);
  testWithTrees(index3, index2, false, false, false);
  testWithTrees(index3, values1, false, false, false);
}

// _____________________________________________________________________________
TEST(OptionalJoin, limitOffsetIsPropagated) {
  auto qec = ad_utility::testing::getQec();
  auto inputTable = makeIdTableFromVector({{1}, {2}, {3}});

  std::vector<std::optional<Variable>> vars = {Variable{"?x"}};

  {
    auto subtree1 = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputTable.clone(), vars);
    auto subtree2 = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputTable.clone(), vars);

    OptionalJoin optionalJoin{qec, subtree1, subtree2};
    optionalJoin.applyLimitOffset({2, 1}, false);

    EXPECT_EQ(
        optionalJoin.getChildren().at(0)->getRootOperation()->getLimitOffset(),
        LimitOffsetClause(3, 0));
    EXPECT_TRUE(optionalJoin.getChildren()
                    .at(1)
                    ->getRootOperation()
                    ->getLimitOffset()
                    .isUnconstrained());
    // We expect that the original subtree is unchanged.
    EXPECT_TRUE(
        subtree1->getRootOperation()->getLimitOffset().isUnconstrained());
    EXPECT_TRUE(
        subtree2->getRootOperation()->getLimitOffset().isUnconstrained());
  }

  // Only an offset should be no-op.
  {
    auto subtree1 = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputTable.clone(), vars);
    auto subtree2 = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputTable.clone(), vars);

    OptionalJoin optionalJoin{qec, subtree1, subtree2};
    optionalJoin.applyLimitOffset({std::nullopt, 1337}, false);

    EXPECT_TRUE(optionalJoin.getChildren()
                    .at(0)
                    ->getRootOperation()
                    ->getLimitOffset()
                    .isUnconstrained());
    EXPECT_TRUE(optionalJoin.getChildren()
                    .at(1)
                    ->getRootOperation()
                    ->getLimitOffset()
                    .isUnconstrained());
    // We expect that the original subtree is unchanged.
    EXPECT_TRUE(
        subtree1->getRootOperation()->getLimitOffset().isUnconstrained());
    EXPECT_TRUE(
        subtree2->getRootOperation()->getLimitOffset().isUnconstrained());
  }

  // Test correct overflow handling when the offset is very large.
  {
    auto subtree1 = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, inputTable.clone(), vars);
    auto subtree2 = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(inputTable), vars);

    OptionalJoin optionalJoin{qec, subtree1, subtree2};
    optionalJoin.applyLimitOffset({1, std::numeric_limits<uint64_t>::max()},
                                  false);

    EXPECT_TRUE(optionalJoin.getChildren()
                    .at(0)
                    ->getRootOperation()
                    ->getLimitOffset()
                    .isUnconstrained());
    EXPECT_TRUE(optionalJoin.getChildren()
                    .at(1)
                    ->getRootOperation()
                    ->getLimitOffset()
                    .isUnconstrained());
    // We expect that the original subtree is unchanged.
    EXPECT_TRUE(
        subtree1->getRootOperation()->getLimitOffset().isUnconstrained());
    EXPECT_TRUE(
        subtree2->getRootOperation()->getLimitOffset().isUnconstrained());
  }
}
// Test fixture for testing optionalJoinWithIndexScan with prefiltering.
// The first test parameter controls whether the result of the join is requested
// lazily, the second one whether the left input of the join is a fully
// materialized result. The latter selects between the two implementations
// inside `OptionalJoin::optionalJoinWithIndexScan`.
class OptionalJoinWithIndexScan
    : public ::testing::TestWithParam<std::tuple<bool, bool>>,
      public ad_utility::testing::LazyJoinTestHelper {
 protected:
  // Whether the result of the join is requested lazily.
  bool requestLaziness() const { return std::get<0>(GetParam()); }

  // Whether the left input of the join is a fully materialized result.
  bool materializeLeft() const { return std::get<1>(GetParam()); }

  void SetUp() override {
    // Create a small knowledge graph with controlled block structure.
    // One row per block gives us a single triple per block.
    std::string kg =
        "<a> <p> <A> . <a> <p> <A2> . "
        "<b> <p> <B> . <b> <p> <B2> . "
        "<c> <p> <C> . <c> <p> <C2> . "
        "<d> <p> <D> . "
        "<e> <p> <E> . ";
    setupQecWithKnowledgeGraph(kg, 1);
  }

  // Create a common IndexScan instance for the right side.
  std::shared_ptr<QueryExecutionTree> makeIndexScan() const {
    using Tc = TripleComponent;
    using Var = Variable;
    SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<p>"), Tc{Var{"?y"}}};
    return ad_utility::makeExecutionTree<IndexScan>(qec_, Permutation::PSO,
                                                    xpy);
  }

  // Create a `ValuesForTesting` instance for the left side of the join from the
  // given constructor arguments. Depending on the test parameter the operation
  // is forced to return a fully materialized result.
  template <typename... Args>
  std::shared_ptr<QueryExecutionTree> makeLeftSideValues(
      QueryExecutionContext* qec, Args&&... args) const {
    auto values = std::make_shared<ValuesForTesting>(qec, AD_FWD(args)...);
    values->forceFullyMaterialized() = materializeLeft();
    return std::make_shared<QueryExecutionTree>(qec, std::move(values));
  }

  // Create a ValuesForTesting instance for the left side (single column).
  std::shared_ptr<QueryExecutionTree> makeLeftSide(
      IdTable table, std::vector<ColumnIndex> sortedColumns = {0}) const {
    return makeLeftSideValues(
        qec_, std::move(table),
        std::vector<std::optional<Variable>>{Variable{"?x"}}, false,
        std::move(sortedColumns));
  }

  // Turn the `result` into an `IdTable`, no matter whether it was materialized
  // or not.
  IdTable materializeResult(OptionalJoin& optJoin, const Result& result,
                            bool requestLaziness) const {
    EXPECT_EQ(requestLaziness, !result.isFullyMaterialized());
    if (!result.isFullyMaterialized()) {
      IdTable lazyResult{optJoin.getResultWidth(), qec_->getAllocator()};
      for (auto& [idTable, localVocab] : result.idTables()) {
        for (Id id : idTable.getColumns() | ql::views::join) {
          if (id.getDatatype() == Datatype::LocalVocabIndex) {
            EXPECT_TRUE(
                localVocab.isLocalVocabIndexContained(id.getLocalVocabIndex()));
          }
        }
        lazyResult.insertAtEnd(idTable);
      }
      return lazyResult;
    } else {
      return result.cloneIdTable();
    }
  }
  // Helper to verify that lazy and materialized results match.
  void verifyLazyAndMaterializedMatch(OptionalJoin& optJoin,
                                      const IdTable& expected) const {
    auto result = optJoin.computeResultOnlyForTesting(requestLaziness());
    auto actual = materializeResult(optJoin, result, requestLaziness());
    EXPECT_EQ(actual, expected);
  }

  // Helper to check runtime info for prefiltering statistics.
  void checkPrefilteringStats(OptionalJoin& optJoin, size_t expectedBlocksRead,
                              size_t expectedBlocksAll) const {
    const auto& rightOp = optJoin.getChildren().at(1)->getRootOperation();
    const auto& rti = rightOp->runtimeInfo();
    EXPECT_EQ(rti.details_["num-blocks-read"], expectedBlocksRead);
    EXPECT_EQ(rti.details_["num-blocks-all"], expectedBlocksAll);
    // We have configured a single triple per block, so those numbers should be
    // equal.
    EXPECT_EQ(rti.details_["num-elements-read"], expectedBlocksRead);
  }
};

// _____________________________________________________________________________
TEST_P(OptionalJoinWithIndexScan, singleColumnBasicFiltering) {
  // Test basic prefiltered optional join with single join column.
  // Left side has entries that match some (but not all) blocks on the right.
  auto left = makeLeftSide(makeIdTable({iri("<a>"), iri("<c>"), iri("<e>")}));
  auto right = makeIndexScan();

  OptionalJoin optJoin{qec_, left, right};
  qec_->getQueryTreeCache().clearAll();

  auto expected =
      makeIdTableFromVector({{toValueId(iri("<a>")), toValueId(iri("<A>"))},
                             {toValueId(iri("<a>")), toValueId(iri("<A2>"))},
                             {toValueId(iri("<c>")), toValueId(iri("<C>"))},
                             {toValueId(iri("<c>")), toValueId(iri("<C2>"))},
                             {toValueId(iri("<e>")), toValueId(iri("<E>"))}});

  verifyLazyAndMaterializedMatch(optJoin, expected);

  // Verify prefiltering occurred: blocks read should be less than total blocks.
  // Each result is equal to one block (one triple per block in the
  // configuration), so 5 results means 5 blocks read.
  checkPrefilteringStats(optJoin, 5, 8);
}

// _____________________________________________________________________________
TEST_P(OptionalJoinWithIndexScan, singleColumnWithUndef) {
  // Test with UNDEF values on the left side.
  // Note: UNDEF values must be at the front to keep the table sorted.
  // With prefiltered optional join, UNDEFs work correctly.
  IdTable leftTable{1, makeAllocator()};
  leftTable.push_back({Id::makeUndefined()});
  leftTable.push_back({toValueId(iri("<a>"))});

  auto left = makeLeftSide(std::move(leftTable));
  auto right = makeIndexScan();

  OptionalJoin optJoin{qec_, left, right};
  qec_->getQueryTreeCache().clearAll();

  auto result = optJoin.computeResultOnlyForTesting(requestLaziness());

  IdTable actual = materializeResult(optJoin, result, requestLaziness());

  // UNDEF matches all 8 rows, and `<a>` matches 2 rows.
  EXPECT_EQ(actual.numRows(), 10);
  EXPECT_EQ(actual.numColumns(), 2);

  // All blocks are read, because undef matches everything.
  checkPrefilteringStats(optJoin, 8, 8);
}

// _____________________________________________________________________________
TEST_P(OptionalJoinWithIndexScan, singleColumnEmptyLeft) {
  // Test with empty left side.
  IdTable emptyTable{1, makeAllocator()};
  auto left = makeLeftSide(std::move(emptyTable));
  auto right = makeIndexScan();

  OptionalJoin optJoin{qec_, left, right};
  qec_->getQueryTreeCache().clearAll();

  IdTable expected{2, makeAllocator()};
  verifyLazyAndMaterializedMatch(optJoin, expected);
}

// _____________________________________________________________________________
TEST_P(OptionalJoinWithIndexScan, singleColumnAllBlocksMatch) {
  // Test when all blocks on right are needed.
  auto left = makeLeftSide(makeIdTable(
      {iri("<a>"), iri("<b>"), iri("<c>"), iri("<d>"), iri("<e>")}));
  auto right = makeIndexScan();

  OptionalJoin optJoin{qec_, left, right};
  qec_->getQueryTreeCache().clearAll();

  auto expected =
      makeIdTableFromVector({{toValueId(iri("<a>")), toValueId(iri("<A>"))},
                             {toValueId(iri("<a>")), toValueId(iri("<A2>"))},
                             {toValueId(iri("<b>")), toValueId(iri("<B>"))},
                             {toValueId(iri("<b>")), toValueId(iri("<B2>"))},
                             {toValueId(iri("<c>")), toValueId(iri("<C>"))},
                             {toValueId(iri("<c>")), toValueId(iri("<C2>"))},
                             {toValueId(iri("<d>")), toValueId(iri("<D>"))},
                             {toValueId(iri("<e>")), toValueId(iri("<E>"))}});

  verifyLazyAndMaterializedMatch(optJoin, expected);

  // All blocks should be read.
  checkPrefilteringStats(optJoin, 8, 8);
}

// _____________________________________________________________________________
TEST_P(OptionalJoinWithIndexScan, twoColumnsBasicFiltering) {
  // Test with two join columns where UNDEF is only in the last column.
  // Create knowledge graph with two-column structure.
  std::string kg2 =
      "<s0> <p> <o1> .<s1> <p> <o1> . <s1> <p> <o2> . <s2> <p> <o3> .<s3> <p> "
      "<o3>. ";
  TestIndexConfig config{kg2};
  config.rowsPerBlock = 1;
  auto qec2 = getQec(std::move(config));

  // Left side: two columns with UNDEF in second column.
  IdTable leftTable{2, makeAllocator()};
  auto s1 =
      ::toValueId(TripleComponent{TripleComponent::Iri::fromIriref("<s1>")},
                  qec2->getIndex())
          .value();
  auto s3 =
      ::toValueId(TripleComponent{TripleComponent::Iri::fromIriref("<s3>")},
                  qec2->getIndex())
          .value();
  auto o1 =
      ::toValueId(TripleComponent{TripleComponent::Iri::fromIriref("<o1>")},
                  qec2->getIndex())
          .value();

  leftTable.push_back({s1, o1});  // matches 1 row
  leftTable.push_back({s3, U});   // matches 1 row.

  auto left = makeLeftSideValues(
      qec2, std::move(leftTable),
      std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}},
      false, std::vector<ColumnIndex>{0, 1});

  // Right side: IndexScan with two output columns.
  SparqlTripleSimple triple{TripleComponent{Variable{"?x"}}, iri("<p>"),
                            TripleComponent{Variable{"?y"}}};
  auto right =
      ad_utility::makeExecutionTree<IndexScan>(qec2, Permutation::PSO, triple);

  OptionalJoin optJoin{qec2, left, right};
  qec2->getQueryTreeCache().clearAll();

  auto result = optJoin.computeResultOnlyForTesting(requestLaziness());

  IdTable actual = materializeResult(optJoin, result, requestLaziness());

  // Result should have 2 rows (one for each left entry matched with <p>
  // predicate).
  EXPECT_EQ(actual.numRows(), 2);
  EXPECT_EQ(actual.numColumns(), 2);
  // There is a nonmatching block for `s1, o1`, but currently we only filter on
  // the first columns.
  checkPrefilteringStats(optJoin, 3, 5);
}

// This is a regression test for the missing local vocab propagation in the
// lazy `SpecialOptionalJoin`.
TEST_P(OptionalJoinWithIndexScan, twoColumnsLocalVocabPropagation) {
  // Test with two join columns where UNDEF is only in the last column.
  // Create knowledge graph with two-column structure.
  std::string kg2 =
      "<s0> <p> <o1> .<s1> <p> <o1> . <s1> <p> <o2> . <s2> <p> <o3> .<s3> <p> "
      "<o3>. ";
  TestIndexConfig config{kg2};
  config.rowsPerBlock = 1;
  auto qec2 = getQec(std::move(config));

  // Left side: two columns with UNDEF in second column.
  auto getId = makeGetId(qec2->getIndex());
  auto s1 = getId("<s1>");
  auto o2 = getId("<o2>");
  // Set up three input tables for the left side with one row each.
  // The first two columns are join columns, the third column is a local vocab
  // payload.
  std::vector<Result::IdTableVocabPair> tAndV;

  auto i = [&qec2](int i) {
    return localVocabEntry(iri(absl::StrCat("<local-payload-", i, ">")),
                           qec2->getLocalVocabContext());
  };
  LocalVocab v = makeLocalVocab();
  auto l1 = Id::makeFromLocalVocabIndex(v.getIndexAndAddIfNotContained(i(1)));
  tAndV.emplace_back(makeIdTableFromVector({{s1, U, l1}}), std::move(v));

  LocalVocab v2 = makeLocalVocab();
  auto l2 = Id::makeFromLocalVocabIndex(v2.getIndexAndAddIfNotContained(i(2)));
  tAndV.emplace_back(makeIdTableFromVector({{s1, U, l2}}), std::move(v2));

  LocalVocab v3 = makeLocalVocab();
  auto l3 = Id::makeFromLocalVocabIndex(v3.getIndexAndAddIfNotContained(i(3)));
  tAndV.emplace_back(makeIdTableFromVector({{s1, o2, l3}}), std::move(v3));

  auto left = makeLeftSideValues(
      qec2, std::move(tAndV),
      std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"},
                                           Variable{"?payload"}},
      false, std::vector<ColumnIndex>{0, 1});

  // Right side: IndexScan with two output columns.
  SparqlTripleSimple triple{TripleComponent{Variable{"?x"}}, iri("<p>"),
                            TripleComponent{Variable{"?y"}}};
  auto right =
      ad_utility::makeExecutionTree<IndexScan>(qec2, Permutation::PSO, triple);

  OptionalJoin optJoin{qec2, left, right};
  qec2->getQueryTreeCache().clearAll();

  auto result = optJoin.computeResultOnlyForTesting(requestLaziness());

  // `materializeResult` also verifies that each local vocab entry is in fact
  // being kep alive by the `LocalVocab`.
  IdTable actual = materializeResult(optJoin, result, requestLaziness());

  // Result should have 2 rows (one for each left entry matched with <p>
  // predicate).
  EXPECT_EQ(actual.numRows(), 5);
  EXPECT_EQ(actual.numColumns(), 3);

  const auto& payload = actual.getColumn(2);
  const auto& payloadBits = payload | ql::views::transform(Id::getBitsL);
  EXPECT_TRUE(ad_utility::contains(payloadBits, l1.getBits()));
  EXPECT_TRUE(ad_utility::contains(payloadBits, l2.getBits()));
  EXPECT_TRUE(ad_utility::contains(payloadBits, l3.getBits()));

  // There is a nonmatching block for `s1, o1`, but currently we only filter on
  // the first columns.
  checkPrefilteringStats(optJoin, 2, 5);
}

// _____________________________________________________________________________
TEST_P(OptionalJoinWithIndexScan, twoColumnsMultipleMatches) {
  // Test two-column optional join with multiple matches for one subject.
  std::string kg2 = "<s0> <p> 1. <s1> <p> 2 . <s1> <p> 3 . <s2> <p> 4 .";
  TestIndexConfig config{kg2};
  config.rowsPerBlock = 1;
  auto qec2 = getQec(std::move(config));

  auto s1 =
      ::toValueId(TripleComponent{TripleComponent::Iri::fromIriref("<s1>")},
                  qec2->getIndex())
          .value();
  auto s2 =
      ::toValueId(TripleComponent{TripleComponent::Iri::fromIriref("<s2>")},
                  qec2->getIndex())
          .value();
  auto o1 = Id::makeFromInt(2);
  auto o3 = Id::makeFromInt(4);

  // Left side with UNDEF in second column.
  IdTable leftTable{2, makeAllocator()};
  leftTable.push_back({s1, U});
  leftTable.push_back({s1, o1});  // matches
  leftTable.push_back({s1, o3});  // doesn't match, but is added as undefined.
  leftTable.push_back({s2, U});

  auto left = makeLeftSideValues(
      qec2, std::move(leftTable),
      std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}},
      false, std::vector<ColumnIndex>{0, 1});

  SparqlTripleSimple triple{TripleComponent{Variable{"?x"}}, iri("<p>"),
                            TripleComponent{Variable{"?y"}}};
  auto right =
      ad_utility::makeExecutionTree<IndexScan>(qec2, Permutation::PSO, triple);

  OptionalJoin optJoin{qec2, left, right};
  qec2->getQueryTreeCache().clearAll();

  auto result = optJoin.computeResultOnlyForTesting(requestLaziness());

  IdTable actual = materializeResult(optJoin, result, requestLaziness());

  // Should have 5 rows total (s1,U) with 2 matches, (s1,o1) with 1 match,, (s1,
  // o2) with zero matches, but optional;  s2 with 1 match).
  EXPECT_EQ(actual.numRows(), 5) << actual;
  EXPECT_EQ(actual.numColumns(), 2);
  checkPrefilteringStats(optJoin, 3, 4);
}

INSTANTIATE_TEST_SUITE_P(
    OptionalJoinWithIndexScanSuite, OptionalJoinWithIndexScan,
    ::testing::Combine(::testing::Bool(), ::testing::Bool()),
    ([](const ::testing::TestParamInfo<OptionalJoinWithIndexScan::ParamType>&
            info) {
      const auto& [requestLaziness, materializeLeft] = info.param;
      return absl::StrCat(requestLaziness ? "LazyResult" : "MaterializedResult",
                          materializeLeft ? "MaterializedLeft" : "LazyLeft");
    }));

// Test the optional join with an `IndexScan` without variables on the right,
// which must not use the prefiltered join (regression test for
// https://github.com/ad-freiburg/qlever/issues/3574).
TEST(OptionalJoin, rightIsScanWithoutVariables) {
  TestIndexConfig config{"<a> <b> <c> <g1> . <a> <b> <c> <g2> ."};
  config.indexType = qlever::Filetype::NQuad;
  auto* qec = getQec(config);
  auto getId = makeGetId(qec->getIndex());
  // `<g1>` is matched by the right side, `<c>` is not.
  auto [first, second] = std::minmax({getId("<g1>"), getId("<c>")});
  auto leftTable = makeIdTableFromVector({{first}, {second}});

  for (bool materializeLeft : {false, true}) {
    for (bool requestLaziness : {false, true}) {
      auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, leftTable.clone(),
          std::vector<std::optional<Variable>>{Variable{"?g"}}, false,
          std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt,
          materializeLeft);
      // `GRAPH ?g { <a> <b> <c> }`
      auto right = ad_utility::makeExecutionTree<IndexScan>(
          qec, Permutation::PSO,
          SparqlTripleSimple{
              iri("<a>"),
              iri("<b>"),
              iri("<c>"),
              {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, Variable{"?g"}}}});
      OptionalJoin optJoin{qec, std::move(left), std::move(right)};
      qec->getQueryTreeCache().clearAll();
      auto result = optJoin.computeResultOnlyForTesting(requestLaziness);
      IdTable actual =
          result.isFullyMaterialized()
              ? result.cloneIdTable()
              : aggregateTables(result.idTables(), optJoin.getResultWidth())
                    .first;
      EXPECT_EQ(actual, leftTable) << "materializeLeft: " << materializeLeft
                                   << ", requestLaziness: " << requestLaziness;
    }
  }
}

namespace {
// Build an `OptionalJoin` on `?a` that is required to be sorted on `?a`, and
// that uses the index nested loop join (which does not preserve the order of
// its left input) if its left input is smaller than its right input.
// `leftSize` rows are used for the left input, `rightSize` for the right one,
// and all values of `?a` are matched by both inputs. Note: Formerly, the
// guaranteed sort order of an `OptionalJoin` depended on the size estimates,
// so a `LIMIT` could remove it. Now the output of the index nested loop join is
// sorted afterwards if a sorted output is required, so the tests that use this
// function are regression tests.
std::shared_ptr<QueryExecutionTree> makeOptionalJoinThatIsResortedOnLimit(
    QueryExecutionContext* qec, size_t leftSize, size_t rightSize) {
  using Var = Variable;
  using Vars = std::vector<std::optional<Variable>>;
  auto makeTable = [](size_t numRows, size_t offset, bool ascending) {
    VectorTable table;
    for (size_t i = 0; i < numRows; ++i) {
      auto value = static_cast<long long>(ascending ? i : numRows - 1 - i);
      table.push_back({value, value + static_cast<long long>(offset)});
    }
    return makeIdTableFromVector(table);
  };
  auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeTable(leftSize, 100, true), Vars{Var{"?a"}, Var{"?b"}}, false,
      std::vector<ColumnIndex>{0});
  // Deliberately unsorted, so that the `OptionalJoin` wraps it in a `Sort`,
  // which is a precondition for the index nested loop join, and so that the
  // reordering by that join is actually observable.
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeTable(rightSize, 200, false), Vars{Var{"?a"}, Var{"?c"}});
  auto result = ad_utility::makeExecutionTree<OptionalJoin>(
      qec, std::move(left), std::move(right), true, true);
  // The result is sorted, independent of the sizes of the inputs.
  EXPECT_TRUE(
      result->getRootOperation()->isSortedBy(std::vector<ColumnIndex>{0}));
  return result;
}
}  // namespace

// Test that an `OptionalJoin` that drops its join columns is not sorted by any
// column, while one that keeps them is sorted by the join column.
TEST(OptionalJoin, resultSortedOnDependsOnKeepJoinColumns) {
  // Two inputs that share the variable `?a` in their first column and are
  // sorted by it.
  using Vars = std::vector<std::optional<Variable>>;
  auto* qec = ad_utility::testing::getQec();
  auto makeInput = [&](const Variable& otherVariable) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{0, 1}, {1, 2}}),
        Vars{Variable{"?a"}, otherVariable}, false,
        std::vector<ColumnIndex>{0});
  };
  auto left = makeInput(Variable{"?b"});
  auto right = makeInput(Variable{"?c"});

  // The join on `?a` is sorted by `?a` only if the join column is kept.
  OptionalJoin keepJoinColumns{qec, left, right};
  EXPECT_THAT(keepJoinColumns.resultSortedOn(), ::testing::ElementsAre(0));
  OptionalJoin dropJoinColumns{qec, left, right, false};
  EXPECT_THAT(dropJoinColumns.resultSortedOn(), ::testing::IsEmpty());
}

// Pushing a `LIMIT` into the left input could change the sort order of an
// operation inside that input, see the caution note on
// `Operation::applyLimitOffset`. Check that the sort order this operation
// requires of its left input is kept in that case.
TEST(OptionalJoin, limitPushdownRestoresSortOrderOfLeftInput) {
  using Var = Variable;
  using Vars = std::vector<std::optional<Variable>>;
  auto* qec = ad_utility::testing::getQec();
  auto left = makeOptionalJoinThatIsResortedOnLimit(qec, 10, 5);
  // Matches every value of `?a` in `left`, so that no row of the result may
  // contain an UNDEF.
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector({{0, 7},
                             {1, 7},
                             {2, 7},
                             {3, 7},
                             {4, 7},
                             {5, 7},
                             {6, 7},
                             {7, 7},
                             {8, 7},
                             {9, 7}}),
      Vars{Var{"?a"}, Var{"?d"}}, false, std::vector<ColumnIndex>{0});

  OptionalJoin optionalJoin{qec, std::move(left), std::move(right)};
  // The limit is small enough to make the left input of the inner
  // `OptionalJoin` smaller than its right input, which formerly changed its
  // sort order.
  optionalJoin.applyLimitOffset({3}, false);

  EXPECT_TRUE(optionalJoin.getChildren().at(0)->getRootOperation()->isSortedBy(
      std::vector<ColumnIndex>{0}));

  qec->getQueryTreeCache().clearAll();
  // Required because the children apply their `LIMIT` externally, which updates
  // their runtime information.
  optionalJoin.createRuntimeInfoFromEstimates(
      optionalJoin.getRuntimeInfoPointer());
  auto result = optionalJoin.computeResultOnlyForTesting();
  for (const auto& row : result.idTableView()) {
    for (ConstIdRef id : row) {
      EXPECT_NE(id, Id::makeUndefined());
    }
  }
}

// Same as the test above, but with a `Bind` between this operation and the
// inner `OptionalJoin`, as in the query of issue #3241. `Bind` forwards the
// sort order claim of its child tree, which is cached, so this checks that
// applying a limit invalidates the cached claim (otherwise the repair reads a
// stale "sorted" claim and restores nothing).
TEST(OptionalJoin, limitPushdownRestoresSortOrderOfLeftInputThroughBind) {
  using Var = Variable;
  using Vars = std::vector<std::optional<Variable>>;
  auto* qec = ad_utility::testing::getQec();
  auto left = ad_utility::makeExecutionTree<Bind>(
      qec, makeOptionalJoinThatIsResortedOnLimit(qec, 10, 5),
      parsedQuery::Bind{
          sparqlExpression::SparqlExpressionPimpl::makeVariableExpression(
              Var{"?b"}),
          Var{"?e"}});
  // Fill the cached sort order claims, like query planning does.
  (void)left->resultSortedOn();
  // Matches every value of `?a` in `left`, so that no row of the result may
  // contain an UNDEF.
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector({{0, 7},
                             {1, 7},
                             {2, 7},
                             {3, 7},
                             {4, 7},
                             {5, 7},
                             {6, 7},
                             {7, 7},
                             {8, 7},
                             {9, 7}}),
      Vars{Var{"?a"}, Var{"?d"}}, false, std::vector<ColumnIndex>{0});

  OptionalJoin optionalJoin{qec, std::move(left), std::move(right)};
  // The limit is small enough to make the left input of the inner
  // `OptionalJoin` smaller than its right input, which formerly changed its
  // sort order.
  optionalJoin.applyLimitOffset({3}, false);

  EXPECT_TRUE(optionalJoin.getChildren().at(0)->getRootOperation()->isSortedBy(
      std::vector<ColumnIndex>{0}));

  qec->getQueryTreeCache().clearAll();
  // Required because the children apply their `LIMIT` externally, which updates
  // their runtime information.
  optionalJoin.createRuntimeInfoFromEstimates(
      optionalJoin.getRuntimeInfoPointer());
  auto result = optionalJoin.computeResultOnlyForTesting();
  for (const auto& row : result.idTableView()) {
    for (ConstIdRef id : row) {
      EXPECT_NE(id, Id::makeUndefined());
    }
  }
}

// Test that `IndexNestedLoopJoin` requires a cancellation handle.
TEST(OptionalJoin, indexNestedLoopJoinRequiresCancellationHandle) {
  auto makeResult = []() {
    return std::make_shared<const Result>(
        makeIdTableFromVector({{1}}),
        qlm::vector<ColumnIndex>(
            {0}, ad_utility::makeUnlimitedAllocator<ColumnIndex>()),
        makeLocalVocab());
  };
  auto makeJoin = [&makeResult](ad_utility::SharedCancellationHandle handle) {
    joinAlgorithms::indexNestedLoop::IndexNestedLoopJoin join(
        {{{0, 0}}, makeAllocator()}, makeResult(), makeResult(),
        std::move(handle));
  };
  EXPECT_NO_THROW(
      makeJoin(std::make_shared<ad_utility::CancellationHandle<>>()));
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeJoin(nullptr),
      ::testing::HasSubstr("cancellationHandle_ != nullptr"));
}

// Test that the probe loop of the index nested loop join checks the
// cancellation handle: with a cancelled handle, `computeLeftExistance` throws
// instead of finishing the loop.
TEST(OptionalJoin, indexNestedLoopJoinProbeLoopChecksCancellation) {
  auto makeResult = []() {
    return std::make_shared<const Result>(
        makeIdTableFromVector({{1}, {2}}),
        qlm::vector<ColumnIndex>(
            {0}, ad_utility::makeUnlimitedAllocator<ColumnIndex>()),
        makeLocalVocab());
  };
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  joinAlgorithms::indexNestedLoop::IndexNestedLoopJoin join(
      {{{0, 0}}, makeAllocator()}, makeResult(), makeResult(), handle);
  EXPECT_THROW(join.computeLeftExistance(), ad_utility::CancellationException);
}

namespace {
// Inputs for an `OptionalJoin` on `?a` for which the index nested loop join is
// possible: the right input is deliberately unsorted, so that the
// `OptionalJoin` wraps it in a `Sort`. The left input has `leftSize` rows with
// the values `0, ..., leftSize - 1` for `?a` (sorted), the right input has
// `rightSize` rows with the values `rightSize - 1, ..., 0` for `?a`. If
// `numLeftBlocks > 1`, the left input is lazy and consists of that many blocks.
struct IndexNestedLoopJoinInputs {
  std::shared_ptr<QueryExecutionTree> left_;
  std::shared_ptr<QueryExecutionTree> right_;
  IdTable expected_;
};

IndexNestedLoopJoinInputs makeIndexNestedLoopJoinInputs(
    QueryExecutionContext* qec, size_t leftSize, size_t rightSize,
    size_t numLeftBlocks = 1) {
  using Var = Variable;
  using Vars = std::vector<std::optional<Variable>>;
  VectorTable leftRows;
  VectorTable expectedRows;
  for (size_t i = 0; i < leftSize; ++i) {
    auto value = static_cast<int64_t>(i);
    leftRows.push_back({value, value + 100});
    if (i < rightSize) {
      expectedRows.push_back({value, value + 100, value + 200});
    } else {
      expectedRows.push_back({value, value + 100, U});
    }
  }
  VectorTable rightRows;
  for (size_t i = 0; i < rightSize; ++i) {
    auto value = static_cast<int64_t>(rightSize - 1 - i);
    rightRows.push_back({value, value + 200});
  }
  std::shared_ptr<QueryExecutionTree> left;
  if (numLeftBlocks == 1) {
    left = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector(leftRows), Vars{Var{"?a"}, Var{"?b"}}, false,
        std::vector<ColumnIndex>{0});
  } else {
    std::vector<IdTable> blocks;
    size_t blockSize = (leftSize + numLeftBlocks - 1) / numLeftBlocks;
    for (size_t i = 0; i < leftSize; i += blockSize) {
      VectorTable block{leftRows.begin() + i,
                        leftRows.begin() + std::min(i + blockSize, leftSize)};
      blocks.push_back(makeIdTableFromVector(block));
    }
    left = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(blocks), Vars{Var{"?a"}, Var{"?b"}}, false,
        std::vector<ColumnIndex>{0});
  }
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector(rightRows), Vars{Var{"?a"}, Var{"?c"}});
  return {std::move(left), std::move(right),
          makeIdTableFromVector(expectedRows)};
}
}  // namespace

// Test that an `OptionalJoin` for which the index nested loop join is possible
// guarantees no sort order by default, independent of the size estimates, and
// that `QueryExecutionTree::createSortedTree` yields an `OptionalJoin` that
// guarantees to be sorted by the join columns.
TEST(OptionalJoin, sortOrderIsOnlyGuaranteedIfRequired) {
  auto* qec = ad_utility::testing::getQec();
  // The left input is smaller than the right one, which in the past changed
  // the sort order.
  for (size_t leftSize : {3, 10}) {
    auto [left, right, expected] =
        makeIndexNestedLoopJoinInputs(qec, leftSize, 5);
    auto unsorted =
        ad_utility::makeExecutionTree<OptionalJoin>(qec, left, right);
    EXPECT_THAT(unsorted->resultSortedOn(), ::testing::IsEmpty());

    // Requiring the order of the join column yields an `OptionalJoin` that is
    // sorted, and not a `Sort`.
    auto sorted = QueryExecutionTree::createSortedTree(unsorted, {0});
    EXPECT_TRUE(
        std::dynamic_pointer_cast<OptionalJoin>(sorted->getRootOperation()));
    EXPECT_THAT(sorted->resultSortedOn(), ::testing::ElementsAre(0));
    EXPECT_EQ(sorted->getVariableColumns(), unsorted->getVariableColumns());
    auto explicitlySorted = ad_utility::makeExecutionTree<OptionalJoin>(
        qec, left, right, true, true);
    EXPECT_EQ(sorted->getCacheKey(), explicitlySorted->getCacheKey());

    // For any other order, a `Sort` is added on top.
    auto sortedOnOtherColumn =
        QueryExecutionTree::createSortedTree(unsorted, {1});
    auto sortOperation = std::dynamic_pointer_cast<Sort>(
        sortedOnOtherColumn->getRootOperation());
    ASSERT_TRUE(sortOperation);
    EXPECT_EQ(sortOperation->getChildren().at(0), unsorted.get());

    // A `LIMIT` doesn't change the guaranteed sort order, and it is kept when
    // the sorted variant is created.
    auto withLimit = unsorted->clone();
    withLimit->applyLimitOffset({2}, true);
    EXPECT_THAT(withLimit->resultSortedOn(), ::testing::IsEmpty());
    auto sortedWithLimit = QueryExecutionTree::createSortedTree(withLimit, {0});
    EXPECT_THAT(sortedWithLimit->resultSortedOn(), ::testing::ElementsAre(0));
    EXPECT_EQ(sortedWithLimit->getRootOperation()->getLimitOffset()._limit, 2);
    explicitlySorted->applyLimitOffset({2}, true);
    EXPECT_THAT(explicitlySorted->resultSortedOn(), ::testing::ElementsAre(0));
  }
}

// Test that the sort order is always guaranteed if only the merge join can be
// used, and never if the join columns are dropped.
TEST(OptionalJoin, sortOrderWithoutIndexNestedLoopJoin) {
  using Vars = std::vector<std::optional<Variable>>;
  auto* qec = ad_utility::testing::getQec();
  auto [left, right, expected] = makeIndexNestedLoopJoinInputs(qec, 3, 5);
  // A right input that is already sorted, so it isn't wrapped in a `Sort`.
  auto sortedRight = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}, {1, 2}}),
      Vars{Variable{"?a"}, Variable{"?c"}}, false, std::vector<ColumnIndex>{0});
  OptionalJoin mergeJoinOnly{qec, left, sortedRight};
  EXPECT_THAT(mergeJoinOnly.resultSortedOn(), ::testing::ElementsAre(0));
  // The cache key is not affected by the requirement.
  OptionalJoin mergeJoinOnlySorted{qec, left, sortedRight, true, true};
  EXPECT_EQ(mergeJoinOnly.getCacheKey(), mergeJoinOnlySorted.getCacheKey());
  EXPECT_THAT(mergeJoinOnlySorted.resultSortedOn(), ::testing::ElementsAre(0));

  // Without join columns the result is never sorted.
  OptionalJoin dropJoinColumns{qec, left, right, false, true};
  EXPECT_THAT(dropJoinColumns.resultSortedOn(), ::testing::IsEmpty());

  // An `OptionalJoin` can only be sorted by its join columns.
  OptionalJoin unsorted{qec, left, right};
  EXPECT_EQ(unsorted.makeSortedTree(std::vector<ColumnIndex>{1}), std::nullopt);
  EXPECT_NE(unsorted.makeSortedTree(std::vector<ColumnIndex>{0}), std::nullopt);
}

// Test that the cache key of an `OptionalJoin` with a required sort order is
// the cache key of an explicit `Sort` of the `OptionalJoin` without that
// requirement, and that these two thus share their cache entries.
TEST(OptionalJoin, sortedResultSharesCacheEntryWithExplicitSort) {
  auto* qec = ad_utility::testing::getQec();
  auto [left, right, expected] = makeIndexNestedLoopJoinInputs(qec, 3, 5);
  auto sorted =
      ad_utility::makeExecutionTree<OptionalJoin>(qec, left, right, true, true);
  auto unsorted = ad_utility::makeExecutionTree<OptionalJoin>(qec, left, right);
  auto explicitSort = ad_utility::makeExecutionTree<Sort>(
      qec, unsorted, qlm::vector<ColumnIndex>{{0}, qec->getAllocator()});
  EXPECT_EQ(sorted->getCacheKey(), explicitSort->getCacheKey());
  EXPECT_NE(sorted->getCacheKey(), unsorted->getCacheKey());

  // A `LIMIT` is applied to the sorted result.
  auto sortedWithLimit = sorted->clone();
  sortedWithLimit->applyLimitOffset({2}, true);
  EXPECT_THAT(sortedWithLimit->getCacheKey(),
              ::testing::StartsWith("SORT(internal)"));
  EXPECT_THAT(sortedWithLimit->getCacheKey(), ::testing::EndsWith(" LIMIT 2"));

  // Computing the explicit `Sort` makes the result of `sorted` available.
  qec->getQueryTreeCache().clearAll();
  auto sortResult = explicitSort->getResult();
  EXPECT_EQ(sortResult->idTableView(), expected);
  auto cachedResult = sorted->getRootOperation()->getResult(
      false, ComputationMode::ONLY_IF_CACHED);
  ASSERT_NE(cachedResult, nullptr);
  EXPECT_EQ(cachedResult->idTableView(), expected);

  // And vice versa.
  qec->getQueryTreeCache().clearAll();
  auto sortedResult = sorted->getResult();
  EXPECT_EQ(sortedResult->idTableView(), expected);
  EXPECT_NE(explicitSort->getRootOperation()->getResult(
                false, ComputationMode::ONLY_IF_CACHED),
            nullptr);
}

// Test that the index nested loop join is only used if the left input is not
// larger than the size estimate of the right input and fits into memory.
// Otherwise the merge join is used, the result of which is sorted even if this
// is not required. The blocks of a lazy left input that were already read
// for the decision are passed on to the merge join.
TEST(OptionalJoin, indexNestedLoopJoinFallsBackToMergeJoin) {
  // The inputs of this test are so small that the memory limit of the
  // external sorter would report false positives.
  auto ignoreMemoryLimit = ad_utility::testing::setIgnoreMemoryLimit(true);
  auto* qec = ad_utility::testing::getQec();
  struct TestCase {
    size_t leftSize_;
    size_t rightSize_;
    ad_utility::MemorySize sortInMemoryThreshold_;
    std::string expectedAlgorithm_;
  };
  using namespace ad_utility::memory_literals;
  std::vector<TestCase> testCases{
      {3, 5, 1_MB, "index-nested-loop-join"},
      // The left input is larger than the right one.
      {10, 5, 1_MB, "merge-join"},
      // The left input does not fit into memory (with 2 columns, 64 bytes are
      // 4 rows).
      {5, 10, 64_B, "merge-join"},
      {4, 10, 64_B, "index-nested-loop-join"}};
  for (const auto& [leftSize, rightSize, threshold, algorithm] : testCases) {
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::sortInMemoryThreshold_>(
            threshold);
    for (size_t numLeftBlocks : {1, 2, 3}) {
      for (bool requestLaziness : {false, true}) {
        auto [left, right, expected] = makeIndexNestedLoopJoinInputs(
            qec, leftSize, rightSize, numLeftBlocks);
        qec->getQueryTreeCache().clearAll();
        OptionalJoin optionalJoin{qec, left, right};
        optionalJoin.createRuntimeInfoFromEstimates(
            optionalJoin.getRuntimeInfoPointer());
        auto result = optionalJoin.computeResultOnlyForTesting(requestLaziness);
        EXPECT_EQ(optionalJoin.runtimeInfo().details_["algorithm"], algorithm);
        const auto& sortRuntimeInfo =
            optionalJoin.getChildren().at(1)->getRootOperation()->runtimeInfo();
        IdTable actual = result.isFullyMaterialized()
                             ? result.idTableView().clone()
                             : aggregateTables(result.idTables(), 3).first;
        if (algorithm == "merge-join") {
          // The merge join produces a sorted result, even if this is not
          // required.
          EXPECT_THAT(result.sortedBy(), ::testing::ElementsAre(0));
          EXPECT_EQ(actual, expected);
          EXPECT_NE(sortRuntimeInfo.status_,
                    RuntimeInformation::Status::optimizedOut);
        } else {
          EXPECT_THAT(result.sortedBy(), ::testing::IsEmpty());
          EXPECT_THAT(actual, matchesUnordered(expected));
          EXPECT_EQ(sortRuntimeInfo.status_,
                    RuntimeInformation::Status::optimizedOut);
        }
      }
    }
  }
}

// Test that a `Sort` passes the result of its input through if that result is
// already sorted, even if the input doesn't guarantee this (here: an
// `OptionalJoin` without a required sort order that uses the merge join,
// because the left input is larger than the right one). This also works through
// a `BIND` or a `FILTER`, which preserve the order of their input.
TEST(OptionalJoin, sortPassesThroughResultThatIsSortedAtRuntime) {
  auto* qec = ad_utility::testing::getQec();
  auto [left, right, expected] = makeIndexNestedLoopJoinInputs(qec, 10, 5);
  auto unsorted = ad_utility::makeExecutionTree<OptionalJoin>(qec, left, right);
  auto withBind = ad_utility::makeExecutionTree<Bind>(
      qec, unsorted,
      parsedQuery::Bind{
          sparqlExpression::SparqlExpressionPimpl::makeVariableExpression(
              Variable{"?b"}),
          Variable{"?e"}});
  // All values of `?b` are bound, so the `FILTER` keeps all rows.
  auto withFilter = ad_utility::makeExecutionTree<Filter>(
      qec, unsorted,
      sparqlExpression::SparqlExpressionPimpl{
          sparqlExpression::makeBoundExpression(
              std::make_unique<sparqlExpression::VariableExpression>(
                  Variable{"?b"})),
          "BOUND(?b)"});
  for (const auto& input : {unsorted, withBind, withFilter}) {
    for (bool requestLaziness : {false, true}) {
      qec->getQueryTreeCache().clearAll();
      Sort sort{qec, input, qlm::vector<ColumnIndex>{{0}, qec->getAllocator()}};
      sort.createRuntimeInfoFromEstimates(sort.getRuntimeInfoPointer());
      auto result = sort.computeResultOnlyForTesting(requestLaziness);
      EXPECT_EQ(sort.runtimeInfo().details_["input-was-already-sorted"], true);
      EXPECT_THAT(result.sortedBy(), ::testing::ElementsAre(0));
      if (input == unsorted && result.isFullyMaterialized()) {
        EXPECT_EQ(result.idTableView(), expected);
      }
    }
  }
}
