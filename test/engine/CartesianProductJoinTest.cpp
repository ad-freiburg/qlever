// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "../engine/ValuesForTesting.h"
#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/OperationTestHelpers.h"
#include "../util/VariableToColumnMapTestHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/CartesianProductJoin.h"
#include "engine/operation/Distinct.h"
#include "engine/operation/IndexScan.h"

using namespace ad_utility::testing;
using ad_utility::source_location;
constexpr size_t CHUNK_SIZE = 1'000;
using O = std::optional<size_t>;

// Create a `CartesianProductJoin` the children of which are `ValuesForTesting`
// with results create from the `inputs`. The children will have disjoint sets
// of variable as required by the `CartesianProductJoin`. If
// `useLimitInSuboperations` is true, then the `ValuesForTesting` handles
// `LIMIT` directly (this makes a difference in the `computeResult` method of
// `CartesianProductJoin`).
CartesianProductJoin makeJoin(const std::vector<VectorTable>& inputs,
                              bool useLimitInSuboperations = false) {
  auto qec =
      ad_utility::testing::getQec("<only> <for> <cartesianProductJoinTests>");
  CartesianProductJoin::Children valueOperations{qec->getAllocator()};
  size_t i = 0;
  auto v = [&i]() mutable { return Variable{"?" + std::to_string(i++)}; };
  for (const auto& input : inputs) {
    std::vector<std::optional<Variable>> vars;
    std::generate_n(std::back_inserter(vars),
                    input.empty() ? 0 : input.at(0).size(), std::ref(v));
    valueOperations.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector(input), std::move(vars),
        useLimitInSuboperations));
    // Make sure size estimates are increasing to ensure the order stays the
    // same.
    std::dynamic_pointer_cast<ValuesForTesting>(
        valueOperations.back()->getRootOperation())
        ->sizeEstimate() = i;
  }
  // Test that passing the same subtree in twice is illegal because it leads to
  // non-disjoint variable sets.
  if (!valueOperations.empty() && i > 0) {
    auto subtrees2 = valueOperations;
    subtrees2.insert(subtrees2.end(), valueOperations.begin(),
                     valueOperations.end());
    EXPECT_ANY_THROW(CartesianProductJoin(qec, std::move(subtrees2)));
  }
  return CartesianProductJoin{qec, std::move(valueOperations)};
}

// Test that a Cartesian product between the `inputs` yields the `expected`
// result. For the meaning of the `useLimitInSuboperations` see `makeJoin`
// above.
void testCartesianProductImpl(VectorTable expected,
                              std::vector<VectorTable> inputs,
                              bool useLimitInSuboperations = false,
                              source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  {
    auto join = makeJoin(inputs, useLimitInSuboperations);
    EXPECT_EQ(makeIdTableFromVector(expected),
              join.computeResultOnlyForTesting().idTableView());
  }

  for (size_t limit = 0; limit < expected.size(); ++limit) {
    for (size_t offset = 0; offset < expected.size(); ++offset) {
      LimitOffsetClause limitClause{limit, 0, offset};
      auto join = makeJoin(inputs, useLimitInSuboperations);
      join.applyLimitOffset(limitClause, false);
      VectorTable partialResult;
      std::copy(expected.begin() + limitClause.actualOffset(expected.size()),
                expected.begin() + limitClause.upperBound(expected.size()),
                std::back_inserter(partialResult));
      EXPECT_EQ(makeIdTableFromVector(partialResult),
                join.computeResultOnlyForTesting().idTableView())
          << "failed at offset " << offset << " and limit " << limit;
    }
  }
}
// Test that a Cartesian product between the `inputs` yields the `expected`
// result. Perform the test for children that directly handle `LIMIT` as well
// as for children that don't (see `makeJoin` above for details).
void testCartesianProduct(VectorTable expected, std::vector<VectorTable> inputs,
                          source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  testCartesianProductImpl(expected, inputs, true);
  testCartesianProductImpl(expected, inputs, false);
}

// ______________________________________________________________
TEST(CartesianProductJoin, computeResult) {
  // Simple base cases.
  VectorTable v{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}};
  VectorTable empty{};
  testCartesianProduct(v, {v});
  testCartesianProduct(empty, {empty, v, empty});
  testCartesianProduct(empty, {empty, empty});

  // Test cases where some or all of the inputs are Neutral elements (1 row,
  // zero columns) that are automatically filtered out by the
  // `CartesianProductJoin`.
  VectorTable neutral{{}};
  testCartesianProduct(neutral, {neutral});
  testCartesianProduct(v, {v, neutral});
  testCartesianProduct(v, {neutral, v, neutral});
  testCartesianProduct(neutral, {neutral, neutral, neutral});
  testCartesianProduct(empty, {neutral, empty, neutral});
  testCartesianProduct(empty, {neutral, empty, v});

  // Fails because of an empty input.
  EXPECT_ANY_THROW(makeJoin({}));

  // Fails because of the nullptrs.
  EXPECT_ANY_THROW(CartesianProductJoin(
      getQec(), CartesianProductJoin::Children{{nullptr, nullptr},
                                               getQec()->getAllocator()}));

  // Join with a single result.
  VectorTable v2{{1, 2, 3, 7}, {4, 5, 6, 7}, {7, 8, 9, 7}};
  testCartesianProduct(v2, {v, {{7}}});

  // A classic pattern.
  testCartesianProduct({{0, 2, 4},
                        {1, 2, 4},
                        {0, 3, 4},
                        {1, 3, 4},
                        {0, 2, 5},
                        {1, 2, 5},
                        {0, 3, 5},
                        {1, 3, 5}},
                       {{{0}, {1}}, {{2}, {3}}, {{4}, {5}}});

  // Heterogeneous sizes.
  testCartesianProduct(
      {{0, 2, 4}, {1, 2, 4}, {0, 2, 5}, {1, 2, 5}, {0, 2, 6}, {1, 2, 6}},
      {{{0}, {1}}, {{2}}, {{4}, {5}, {6}}});

  // A larger input to cover the `CALL_FIXED_SIZE` optimization for the stride.
  testCartesianProduct(
      {{0, 0},
       {1, 0},
       {2, 0},
       {3, 0},
       {4, 0},
       {5, 0},
       {6, 0},
       {7, 0},
       {8, 0},
       {9, 0},
       {10, 0},
       {11, 0}},
      {{{0}, {1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, {9}, {10}, {11}}, {{0}}});
}

// Test the throwing of the custom out of memory exception inside the
// cartesian product join.
TEST(CartesianProductJoin, outOfMemoryException) {
  std::vector<VectorTable> tables;
  // The cross product of 10 tables with 10 rows each has 10^10 rows.
  VectorTable largeTable;
  for (size_t i = 0; i < 10; ++i) {
    largeTable.push_back({0});
  }
  for (size_t i = 0; i < 10; ++i) {
    tables.push_back(largeTable);
  }
  auto largeJoin = makeJoin(tables);
  auto allocator = largeJoin.getExecutionContext()->getAllocator();
  // Manually deplete the allocator, but leave some memory for the cache keys of
  // the children.
  auto left = (allocator.amountMemoryLeft().getBytes() - 100'000) / sizeof(Id);
  auto ptr = allocator.allocate(left);
  AD_EXPECT_THROW_WITH_MESSAGE(largeJoin.computeResultOnlyForTesting(),
                               ::testing::HasSubstr("cross-product"));
  // Avoid memory leaks and failures of unit tests that reuse the (static)
  // allocator.
  allocator.deallocate(ptr, left);
}

// ______________________________________________________________
TEST(CartesianProductJoin, basicMemberFunctions) {
  auto join = makeJoin({{{3, 5}, {7, 9}}, {{4}, {5}, {2}}});
  EXPECT_EQ(join.getDescriptor(), "Cartesian Product Join");
  EXPECT_FALSE(join.knownEmptyResult());
  EXPECT_EQ(join.getSizeEstimate(), 6);
  EXPECT_EQ(join.getResultWidth(), 3);
  EXPECT_EQ(join.getCostEstimate(), 11);
  EXPECT_EQ(join.getMultiplicity(1023), 1.0f);
  EXPECT_EQ(join.getMultiplicity(0), 1.0f);

  auto children = join.getChildren();
  EXPECT_THAT(join.getCacheKey(),
              ::testing::ContainsRegex("CARTESIAN PRODUCT JOIN"));
  EXPECT_THAT(join.getCacheKey(),
              ::testing::ContainsRegex("Values for testing with 2 columns"));
  EXPECT_THAT(join.getCacheKey(),
              ::testing::ContainsRegex("Values for testing with 1 col"));
  EXPECT_EQ(children.size(), 2u);
  EXPECT_NE(children.at(0), join.getChildren().at(1));
}

// Test that the `variableToColumnMap` is also correct if the sub results have
// columns that are not connected to a variable (can happen when subqueries are
// present).
TEST(CartesianProductJoin, variableColumnMap) {
  auto qec = getQec();
  CartesianProductJoin::Children subtrees{qec->getAllocator()};
  using Vars = std::vector<std::optional<Variable>>;
  subtrees.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3, 4}, {4, 7}}),
      Vars{Variable{"?x"}, std::nullopt}));
  subtrees.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3, 4, 3, Id::makeUndefined()}}),
      Vars{std::nullopt, Variable{"?y"}, std::nullopt, Variable{"?z"}}));
  CartesianProductJoin join{qec, std::move(subtrees)};

  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?x"}, {4, AlwaysDefined}},
                               {Variable{"?y"}, {1, AlwaysDefined}},
                               {Variable{"?z"}, {3, PossiblyUndefined}}});
  EXPECT_THAT(join.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
}

// First parameter indicates "seed" for splitting the last input table.
// Second parameter indicates the offset for the LIMIT clause.
// Third parameter indicates the limit for the LIMIT clause.
class CartesianProductJoinLazyTest
    : public testing::TestWithParam<
          std::tuple<uint64_t, size_t, std::optional<size_t>>> {
  // Randomly split `idTable` into equivalent subsets of itself at pseudo-random
  // positions.
  static std::vector<IdTable> splitIntoRandomSubtables(const IdTable& idTable) {
    // Ensure results are reproducible.
    std::mt19937_64 generator{std::get<0>(GetParam())};
    // The average size of splits.
    size_t averageSplitSize =
        std::uniform_int_distribution<size_t>{0, idTable.size()}(generator);
    std::uniform_int_distribution<size_t> distribution{0, averageSplitSize};
    std::vector<IdTable> result;
    result.emplace_back(idTable.numColumns(), idTable.getAllocator());
    for (const auto& row : idTable) {
      result.back().emplace_back();
      result.back().back() = row;
      if (distribution(generator) == 0) {
        result.emplace_back(idTable.numColumns(), idTable.getAllocator());
      }
    }
    return result;
  }

  // Counter to ensure unique variables.
  static size_t varIndex;

  // Create a unique variable with the scheme: ?v0, ?v1, ...
  static std::vector<std::optional<Variable>> makeUniqueVariables(
      const IdTable& idTable) {
    std::vector<std::optional<Variable>> result;
    for (size_t i = 0; i < idTable.numColumns(); ++i) {
      result.emplace_back(Variable{"?v" + std::to_string(varIndex++)});
    }
    return result;
  }

 protected:
  // Create a join instance with the given `tables`. The last table is split for
  // tests cases with a non-zero seed.
  static CartesianProductJoin makeJoin(std::vector<IdTable> tables) {
    AD_CONTRACT_CHECK(tables.size() >= 2);
    auto* qec = ad_utility::testing::getQec();
    size_t counter = 0;
    CartesianProductJoin::Children children{qec->getAllocator()};
    for (IdTable& table : ql::span{tables}.subspan(0, tables.size() - 1)) {
      children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, table.clone(), makeUniqueVariables(table)));
      // Make sure size estimates are increasing to ensure the order stays the
      // same.
      std::dynamic_pointer_cast<ValuesForTesting>(
          children.back()->getRootOperation())
          ->sizeEstimate() = counter;
      counter++;
    }
    if (std::get<0>(GetParam()) == 0) {
      children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, tables.back().clone(), makeUniqueVariables(tables.back()), false,
          std::vector<ColumnIndex>{}, ad_utility::testing::makeLocalVocab(),
          std::nullopt, true));
    } else {
      children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, splitIntoRandomSubtables(tables.back()),
          makeUniqueVariables(tables.back())));
    }
    std::dynamic_pointer_cast<ValuesForTesting>(
        children.back()->getRootOperation())
        ->sizeEstimate() = counter;
    CartesianProductJoin join{qec, std::move(children), CHUNK_SIZE};
    join.applyLimitOffset(
        LimitOffsetClause{std::get<2>(GetParam()), getOffset()}, false);
    return join;
  }

  // Get the offset.
  static size_t getOffset() { return std::get<1>(GetParam()); }

  // Get the limit if present, otherwise return the maximum size_t value.
  static size_t getLimit() {
    return std::get<2>(GetParam()).has_value()
               ? std::get<2>(GetParam()).value()
               : std::numeric_limits<size_t>::max();
  }

  // Clamp `maximum` size to account for the limit and offset.
  static size_t clampSize(size_t maximum) {
    // Apply offset
    maximum -= std::min(maximum, getOffset());
    // Apply limit
    maximum = std::min(maximum, getLimit());
    return maximum;
  }

  // Calculate the expected size of the Cartesian product without considering
  // limit and offset.
  static size_t getExpectedSize(const std::vector<IdTable>& idTables) {
    size_t totalExpectedSize = 1;
    for (const auto& idTable : idTables) {
      totalExpectedSize *= idTable.size();
    }
    return totalExpectedSize;
  }

  // Count how many times a certain id is expected to occur in the Cartesian
  // product within the respective column without considering limit and offset.
  static std::vector<size_t> getOccurenceCountWithoutLimit(
      const std::vector<IdTable>& idTables) {
    size_t totalExpectedSize = getExpectedSize(idTables);
    std::vector<size_t> result;
    for (const auto& idTable : idTables) {
      for (size_t i = 0; i < idTable.numColumns(); ++i) {
        result.push_back(totalExpectedSize / idTable.size());
      }
    }
    return result;
  }

  // Return the expected number of unique for every column in the result set.
  static std::vector<size_t> getValueCount(
      const std::vector<IdTable>& idTables) {
    std::vector<size_t> result;
    for (const auto& idTable : idTables) {
      for (size_t i = 0; i < idTable.numColumns(); ++i) {
        result.push_back(idTable.size());
      }
    }
    return result;
  }

  // Trim the `idTable` to the given `offset` and `limit`.
  static IdTable trimToLimitAndOffset(IdTable idTable, size_t offset,
                                      size_t limit) {
    idTable.erase(idTable.begin(),
                  idTable.begin() + std::min(idTable.size(), offset));
    idTable.erase(idTable.begin() + std::min(idTable.size(), limit),
                  idTable.end());
    return idTable;
  }

  // Count the individual entries in the result set and check those counts match
  // the expected counts. For results with limit and offset it can't make strict
  // checks because the order is not guaranteed by the operation so we have to
  // check if the error is within a certain error margin.
  static void expectCorrectResult(
      CartesianProductJoin& join, size_t expectedSize,
      const std::vector<size_t>& occurenceCounts,
      const std::vector<size_t>& valueCount,
      source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    join.getExecutionContext()->getQueryTreeCache().clearAll();
    Result result = join.computeResultOnlyForTesting(true);
    ASSERT_FALSE(result.isFullyMaterialized());
    std::vector<std::unordered_map<Id::T, size_t>> counter{
        occurenceCounts.size()};
    size_t elementCounter = 0;
    for (auto& [idTable, localVocab] : result.idTables()) {
      EXPECT_FALSE(idTable.empty());
      EXPECT_LE(idTable.size(), CHUNK_SIZE);
      for (size_t i = 0; i < idTable.numColumns(); ++i) {
        for (Id id : idTable.getColumn(i)) {
          counter.at(i)[id.getBits()]++;
        }
      }
      elementCounter += idTable.size();
    }
    EXPECT_EQ(elementCounter, clampSize(expectedSize));
    size_t penalty = expectedSize - clampSize(expectedSize);
    using namespace ::testing;
    for (size_t col = 0; col < occurenceCounts.size(); col++) {
      for (const auto& [id, count] : counter.at(col)) {
        size_t occurenceCount = occurenceCounts.at(col);
        EXPECT_LE(count, occurenceCount)
            << "Column " << col << " did contain too many occurrences for id "
            << Id::fromBits(id);
        EXPECT_GE(count, occurenceCount - std::min(occurenceCount, penalty))
            << "Column " << col << " did contain too few occurrences for id "
            << Id::fromBits(id);
      }
      size_t expectedCount = valueCount.at(col);
      EXPECT_LE(counter.at(col).size(), expectedCount)
          << "The id table did contain too many unique values "
             "for column "
          << col;
      EXPECT_GE(counter.at(col).size(),
                expectedCount - std::min(expectedCount, penalty))
          << "The id table did contain too few unique values "
             "for column "
          << col;
    }
  }

  // Fills the column with index `column` in the `table` with the values from
  // `start` to `end` wrapped as Ids.
  static void fillColumn(IdTable& table, size_t column, int64_t start,
                         int64_t end) {
    ql::ranges::copy(
        ql::views::iota(start, end) | ql::views::transform(Id::makeFromInt),
        table.getColumn(column).begin());
  }
};

// Out of line initialization because C++ needs this for some reason.
size_t CartesianProductJoinLazyTest::varIndex = 0;

// _____________________________________________________________________________
TEST_P(CartesianProductJoinLazyTest, allTablesSmallerThanChunk) {
  // All tables combined smaller than chunk size
  std::vector<IdTable> tables;
  tables.push_back(makeIdTableFromVector({{0, 10}, {1, 11}}));
  tables.push_back(makeIdTableFromVector({{100}, {101}, {102}}));
  tables.push_back(makeIdTableFromVector({{1000}}));
  tables.push_back(makeIdTableFromVector({{10000, 100000}, {10001, 100001}}));

  auto occurenceCounts = getOccurenceCountWithoutLimit(tables);
  auto valueCount = getValueCount(tables);
  size_t expectedSize = getExpectedSize(tables);
  auto join = makeJoin(std::move(tables));
  expectCorrectResult(join, expectedSize, occurenceCounts, valueCount);

  join.getExecutionContext()->getQueryTreeCache().clearAll();
  // For a table this small we can assert the result directly
  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());
  IdTable reference = makeIdTableFromVector({
      {0, 10, 100, 1000, 10000, 100000},
      {1, 11, 100, 1000, 10000, 100000},
      {0, 10, 101, 1000, 10000, 100000},
      {1, 11, 101, 1000, 10000, 100000},
      {0, 10, 102, 1000, 10000, 100000},
      {1, 11, 102, 1000, 10000, 100000},
      {0, 10, 100, 1000, 10001, 100001},
      {1, 11, 100, 1000, 10001, 100001},
      {0, 10, 101, 1000, 10001, 100001},
      {1, 11, 101, 1000, 10001, 100001},
      {0, 10, 102, 1000, 10001, 100001},
      {1, 11, 102, 1000, 10001, 100001},
  });

  auto materializedResult = aggregateTables(result.idTables(), 6);
  EXPECT_EQ(
      materializedResult.first,
      trimToLimitAndOffset(std::move(reference), getOffset(), getLimit()));
}

// _____________________________________________________________________________
TEST_P(CartesianProductJoinLazyTest, leftTableBiggerThanChunk) {
  // Leftmost table individually larger than chunk size
  IdTable bigTable{1, ad_utility::testing::makeAllocator()};
  bigTable.resize(CHUNK_SIZE + 1);
  fillColumn(bigTable, 0, 0, CHUNK_SIZE + 1);
  std::vector<IdTable> tables;
  tables.push_back(bigTable.clone());
  tables.push_back(makeIdTableFromVector({{0, 10}, {1, 11}, {2, 12}}));
  tables.push_back(makeIdTableFromVector({{100}}));

  auto occurenceCounts = getOccurenceCountWithoutLimit(tables);
  auto valueCount = getValueCount(tables);
  size_t expectedSize = getExpectedSize(tables);
  auto join = makeJoin(std::move(tables));
  expectCorrectResult(join, expectedSize, occurenceCounts, valueCount);

  bigTable.addEmptyColumn();
  bigTable.addEmptyColumn();
  bigTable.addEmptyColumn();
  auto fillWithVocabValue = [&bigTable](size_t column, uint64_t vocabIndex) {
    ql::ranges::fill(bigTable.getColumn(column),
                     Id::makeFromVocabIndex(VocabIndex::make(vocabIndex)));
  };
  fillWithVocabValue(3, 100);

  join.getExecutionContext()->getQueryTreeCache().clearAll();
  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());

  fillWithVocabValue(1, 0);
  fillWithVocabValue(2, 10);
  IdTable reference = bigTable.clone();

  fillWithVocabValue(1, 1);
  fillWithVocabValue(2, 11);
  reference.insertAtEnd(bigTable);

  fillWithVocabValue(1, 2);
  fillWithVocabValue(2, 12);
  reference.insertAtEnd(bigTable);

  auto materializedResult = aggregateTables(result.idTables(), 4);
  EXPECT_EQ(
      materializedResult.first,
      trimToLimitAndOffset(std::move(reference), getOffset(), getLimit()));
}

// _____________________________________________________________________________
TEST_P(CartesianProductJoinLazyTest, tablesAccumulatedBiggerThanChunk) {
  // All tables individually smaller than chunk size, but larger when combined.
  size_t rootSize = std::sqrt(CHUNK_SIZE) + 1;
  IdTable table1{2, ad_utility::testing::makeAllocator()};
  table1.resize(rootSize);
  fillColumn(table1, 0, 0, rootSize);
  fillColumn(table1, 1, -rootSize, 0);

  IdTable table2{2, ad_utility::testing::makeAllocator()};
  table2.resize(rootSize);
  fillColumn(table2, 0, rootSize, rootSize * 2);
  fillColumn(table2, 1, -rootSize * 2, -rootSize);

  std::vector<IdTable> tables;
  tables.push_back(std::move(table1));
  tables.push_back(std::move(table2));
  tables.push_back(makeIdTableFromVector({{0, 10}, {1, 11}, {2, 12}}));
  tables.push_back(
      makeIdTableFromVector({{100, 1000}, {101, 1001}, {102, 1002}}));

  auto occurenceCounts = getOccurenceCountWithoutLimit(tables);
  auto valueCount = getValueCount(tables);
  size_t expectedSize = getExpectedSize(tables);
  auto join = makeJoin(std::move(tables));
  expectCorrectResult(join, expectedSize, occurenceCounts, valueCount);
}

// _____________________________________________________________________________
TEST_P(CartesianProductJoinLazyTest, twoTablesMatchChunkSize) {
  // 2 tables multiplied together match chunk size exactly
  size_t rootSize = std::sqrt(CHUNK_SIZE);
  IdTable table1{2, ad_utility::testing::makeAllocator()};
  table1.resize(rootSize);
  fillColumn(table1, 0, 0, rootSize);
  fillColumn(table1, 1, -rootSize, 0);

  IdTable table2{2, ad_utility::testing::makeAllocator()};
  table2.resize(rootSize);
  fillColumn(table2, 0, rootSize, rootSize * 2);
  fillColumn(table2, 1, -rootSize * 2, -rootSize);

  std::vector<IdTable> tables;
  tables.push_back(std::move(table1));
  tables.push_back(std::move(table2));

  auto occurenceCounts = getOccurenceCountWithoutLimit(tables);
  auto valueCount = getValueCount(tables);
  size_t expectedSize = getExpectedSize(tables);
  auto join = makeJoin(std::move(tables));
  expectCorrectResult(join, expectedSize, occurenceCounts, valueCount);
}

// _____________________________________________________________________________
TEST(CartesianProductJoinLazy, lazyTableTurnsOutEmpty) {
  // Test we get an empty lazy result when the lazy table is empty.
  auto* qec = ad_utility::testing::getQec();
  IdTable nonEmpty = makeIdTableFromVector({{1}});
  IdTable empty{1, ad_utility::testing::makeAllocator()};
  CartesianProductJoin::Children children{qec->getAllocator()};
  children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(nonEmpty),
      std::vector<std::optional<Variable>>{{Variable{"?a"}}}));
  children.push_back(
      ad_utility::makeExecutionTree<ValuesForTestingNoKnownEmptyResult>(
          qec, std::move(empty),
          std::vector<std::optional<Variable>>{{Variable{"?b"}}}));
  CartesianProductJoin join{qec, std::move(children)};

  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());
  auto generator = result.idTables();
  ASSERT_EQ(generator.begin(), generator.end());
}

// _____________________________________________________________________________
TEST(CartesianProductJoinLazy, lazyTableTurnsOutEmptyWithEmptyGenerator) {
  // Test we get an empty lazy result when the lazy operation returns an empty
  // generator.
  auto* qec = ad_utility::testing::getQec();
  IdTable nonEmpty = makeIdTableFromVector({{1}});
  IdTable empty{1, ad_utility::testing::makeAllocator()};
  CartesianProductJoin::Children children{qec->getAllocator()};
  children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(nonEmpty),
      std::vector<std::optional<Variable>>{{Variable{"?a"}}}));
  children.push_back(
      ad_utility::makeExecutionTree<ValuesForTestingNoKnownEmptyResult>(
          qec, std::vector<IdTable>{},
          std::vector<std::optional<Variable>>{{Variable{"?b"}}}));
  CartesianProductJoin join{qec, std::move(children)};

  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());
  auto generator = result.idTables();
  ASSERT_EQ(generator.begin(), generator.end());
}

// _____________________________________________________________________________

using ::testing::Range;
using ::testing::Values;
INSTANTIATE_TEST_SUITE_P(
    CartesianProdctJoinTestSuite, CartesianProductJoinLazyTest,
    ::testing::Combine(
        Range<uint64_t>(0, 5),
        Values(0, 1, 25, CHUNK_SIZE, CHUNK_SIZE + 1, CHUNK_SIZE * 2),
        Values(O{0}, O{1}, O{25}, O{CHUNK_SIZE}, O{CHUNK_SIZE * 2},
               O{CHUNK_SIZE * 10}, std::nullopt)),
    [](const testing::TestParamInfo<
        std::tuple<uint64_t, size_t, std::optional<size_t>>>& info) {
      std::ostringstream stream;
      if (std::get<0>(info.param) == 0) {
        stream << "FullyMaterialized";
      } else {
        stream << "WithSplitSeed_" << std::get<0>(info.param);
      }
      stream << "_Offset_" << std::get<1>(info.param);
      stream << "_Limit_";
      if (std::get<2>(info.param).has_value()) {
        stream << std::get<2>(info.param).value();
      } else {
        stream << "None";
      }
      return std::move(stream).str();
    });

// Test that `CartesianProductJoin::createLazyConsumer` keeps the materialized
// child results alive even after the cache evicts them.
//
// NOTE: This is part of https://github.com/ad-freiburg/qlever/pull/2684, which
// fixes the regression from https://github.com/ad-freiburg/qlever/issues/2307,
// where `createLazyConsumer` stored `reference_wrapper<const IdTable>` without
// capturing the owning `shared_ptr<const Result>`, leading to use-after-free
// when the cache evicted the child results under concurrent load.
TEST(CartesianProductJoin, createLazyConsumerKeepsChildResultsAlive) {
  auto* qec = ad_utility::testing::getQec();
  using Vars = std::vector<std::optional<Variable>>;

  // Clear the cache to avoid interference from other tests.
  qec->getQueryTreeCache().clearAll();

  // Create two inputs for a `CartesianProductJoin`, a materialized input with
  // small size estimate, and a lazy input with larger size estimate.
  //
  // NOTE: The `CartesianProductJoin` sorts its children by size estimate,
  // and consumes only the child with the largest size estimate lazily.
  CartesianProductJoin::Children children{qec->getAllocator()};
  IdTable materializedInput = makeIdTableFromVector({{1}, {2}, {3}});
  children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, materializedInput.clone(), Vars{Variable{"?a"}}));
  std::dynamic_pointer_cast<ValuesForTesting>(
      children.back()->getRootOperation())
      ->sizeEstimate() = 1;
  std::vector<IdTable> lazyInput;
  lazyInput.push_back(makeIdTableFromVector({{10}, {11}}));
  lazyInput.push_back(makeIdTableFromVector({{12}, {13}}));
  children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(lazyInput), Vars{Variable{"?b"}}));
  std::dynamic_pointer_cast<ValuesForTesting>(
      children.back()->getRootOperation())
      ->sizeEstimate() = 100;

  // Pre-populate the cache with the materialized input and keep a `weak_ptr`
  // to track its lifetime.
  auto childResult = children[0]->getRootOperation()->getResult(
      false, ComputationMode::FULLY_MATERIALIZED);
  std::weak_ptr<const Result> weakChildResult = childResult;
  childResult.reset();

  // Now perform the Cartesian product join and get the lazy result.
  // Internally, `calculateSubResults` finds the materialized input in the
  // cache, and `createLazyConsumer` stores a `reference_wrapper` to the
  // `IdTable` of the materialized input.
  CartesianProductJoin join{qec, std::move(children)};
  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());

  // Clear the cache and check that the materialized input has been
  // kept alive by the lazy consumer. In an earlier version of the code, any
  // reference to it would have been dangling at this point.
  qec->getQueryTreeCache().clearAll();
  ASSERT_FALSE(weakChildResult.expired());
}

// _____________________________________________________________________________
TEST(CartesianProductJoin, clone) {
  auto qec = getQec();
  CartesianProductJoin::Children subtrees{qec->getAllocator()};
  using Vars = std::vector<std::optional<Variable>>;
  subtrees.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3, 4}}),
      Vars{Variable{"?x"}, std::nullopt}));
  CartesianProductJoin join{qec, std::move(subtrees)};

  auto clone = join.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(join, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), join.getDescriptor());
}

// _____________________________________________________________________________
TEST(CartesianProductJoin, childrenAreOrdered) {
  auto* qec = getQec();
  std::mt19937 rng{std::random_device{}()};
  for (size_t i = 0; i < 100; i++) {
    CartesianProductJoin::Children children{qec->getAllocator()};
    for (size_t j = 0; j < 10; j++) {
      IdTable idTable{1, qec->getAllocator()};
      idTable.resize(j);
      ql::ranges::fill(idTable.getColumn(0), Id::makeUndefined());
      children.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, std::move(idTable),
          std::vector<std::optional<Variable>>{{std::nullopt}}));
    }
    ql::ranges::shuffle(children, rng);

    CartesianProductJoin join{qec, std::move(children)};
    std::vector<size_t> actualSizeEstimates;
    for (QueryExecutionTree* child : join.getChildren()) {
      actualSizeEstimates.push_back(child->getSizeEstimate());
    }
    EXPECT_THAT(actualSizeEstimates,
                ::testing::ElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  }
}

// _____________________________________________________________________________
TEST(CartesianProductJoin, recomputationIsPreventedAfterApplyingLimit) {
  using Vars = std::vector<std::optional<Variable>>;
  auto* qec = getQec();
  // When the child does not handle the limit, it should always work
  {
    CartesianProductJoin::Children subtrees{qec->getAllocator()};
    subtrees.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{3, 4}}),
        Vars{Variable{"?x"}, std::nullopt}));

    CartesianProductJoin join{qec, std::move(subtrees)};

    // Should work with and without limit
    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());

    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());

    join.applyLimitOffset({1}, false);

    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());

    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());
  }
  // When the child handles the limit, it should stop working the second time
  {
    CartesianProductJoin::Children subtrees{qec->getAllocator()};
    subtrees.push_back(ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{3, 4}}),
        Vars{Variable{"?x"}, std::nullopt}, true));

    CartesianProductJoin join{qec, std::move(subtrees)};

    // Should work without limit
    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());

    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());

    // Should not work with limit
    join.applyLimitOffset({1}, false);

    EXPECT_NO_THROW(join.clone());
    EXPECT_NO_THROW(join.computeResultOnlyForTesting());

    EXPECT_THROW(join.clone(), ad_utility::Exception);
    EXPECT_THROW(join.computeResultOnlyForTesting(), ad_utility::Exception);
  }
}

// _____________________________________________________________________________
TEST(CartesianProductJoin, distinctIsPushedDownIntoChildren) {
  using Vars = std::vector<std::optional<Variable>>;
  using SC = std::vector<ColumnIndex>;
  auto qec = getQec();

  auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0}, {0}, {1}}), Vars{Variable{"?a"}});
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{5}, {5}}), Vars{Variable{"?b"}});
  auto cartesian = ad_utility::makeExecutionTree<CartesianProductJoin>(
      qec, CartesianProductJoin::Children{{left, right}, qec->getAllocator()});

  // A `DISTINCT` over all columns is pushed into the children: the root stays a
  // `CartesianProductJoin`, each child is made distinct, and no `Distinct` is
  // added on top.
  auto tree = QueryExecutionTree::createDistinctTree(cartesian, SC{0, 1});
  ASSERT_TRUE(std::dynamic_pointer_cast<CartesianProductJoin>(
      tree->getRootOperation()));
  for (auto* child : tree->getRootOperation()->getChildren()) {
    EXPECT_TRUE(std::dynamic_pointer_cast<Distinct>(child->getRootOperation()));
  }

  // `right` (size 2) sorts before `left` (size 3), so the result columns are
  // `(?b, ?a)` with `?b` deduplicated to `5` and `?a` to `{0, 1}`.
  EXPECT_EQ(tree->getResult(false)->idTableView(),
            makeIdTableFromVector({{5, 0}, {5, 1}}));
}

// _____________________________________________________________________________
TEST(CartesianProductJoin, distinctIsNoOpWhenChildrenAlreadyDistinct) {
  using TC = TripleComponent;
  using SC = std::vector<ColumnIndex>;
  auto qec = getQec();

  // Each full index scan is distinct over its own three columns, so the
  // Cartesian product is distinct over all six columns.
  auto left = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{TC{Variable{"?s"}}, TC{Variable{"?p"}},
                         TC{Variable{"?o"}}});
  auto right = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{TC{Variable{"?a"}}, TC{Variable{"?b"}},
                         TC{Variable{"?c"}}});
  auto cartesian = ad_utility::makeExecutionTree<CartesianProductJoin>(
      qec, CartesianProductJoin::Children{{left, right}, qec->getAllocator()});
  ASSERT_EQ(cartesian->getResultWidth(), 6u);

  // `DISTINCT *` is a no-op and returns the tree unchanged.
  EXPECT_EQ(
      QueryExecutionTree::createDistinctTree(cartesian, SC{0, 1, 2, 3, 4, 5}),
      cartesian);

  // If only some columns are covered, the product is not distinct, so the
  // `DISTINCT` is pushed down (the root stays a `CartesianProductJoin`).
  auto tree = QueryExecutionTree::createDistinctTree(cartesian, SC{0, 1, 2});
  EXPECT_NE(tree, cartesian);
  EXPECT_TRUE(std::dynamic_pointer_cast<CartesianProductJoin>(
      tree->getRootOperation()));
}

// _____________________________________________________________________________
TEST(CartesianProductJoin, distinctCollapsesChildWithoutSelectedColumn) {
  using Vars = std::vector<std::optional<Variable>>;
  using SC = std::vector<ColumnIndex>;
  auto qec = getQec();

  // The `?a` child has the actual multiplicity 1.5 (three rows with two
  // distinct values), so that its `Distinct` has a size estimate of 2.
  auto left = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0}, {0}, {1}}), Vars{Variable{"?a"}}, false,
      std::vector<ColumnIndex>{}, ad_utility::testing::makeLocalVocab(), 1.5f);
  auto right = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{5}, {6}}), Vars{Variable{"?b"}});
  auto cartesian = ad_utility::makeExecutionTree<CartesianProductJoin>(
      qec, CartesianProductJoin::Children{{left, right}, qec->getAllocator()});

  // Only `?a` is selected, so the `?b` child contributes no column. It is
  // collapsed to a single row via `LIMIT 1`, while the `?a` child is made
  // distinct; no `Distinct` is added on top.
  SC distinctIndices{cartesian->getVariableColumn(Variable{"?a"})};
  auto tree =
      QueryExecutionTree::createDistinctTree(cartesian, distinctIndices);
  auto cpj =
      std::dynamic_pointer_cast<CartesianProductJoin>(tree->getRootOperation());
  ASSERT_TRUE(cpj);
  for (auto* child : cpj->getChildren()) {
    if (child->containsVariable(Variable{"?a"})) {
      EXPECT_TRUE(
          std::dynamic_pointer_cast<Distinct>(child->getRootOperation()));
    } else {
      EXPECT_EQ(child->getRootOperation()->getLimitOffset()._limit, 1u);
    }
  }

  // `?b` is collapsed to its first row `5`; `?a` is deduplicated to `{0, 1}`.
  // The collapsed child (size 1) sorts first, so the columns are `(?b, ?a)`.
  EXPECT_EQ(tree->getResult(false)->idTableView(),
            makeIdTableFromVector({{5, 0}, {5, 1}}));
}
