// Copyright 2023 - 2025 The QLever Authors, in particular:
//
// 2023 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "./util/ColumnStrippingTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "engine/SortHelpers.h"
#include "engine/ValuesForTesting.h"
#include "engine/operation/OrderBy.h"
#include "engine/operation/Sort.h"
#include "engine/operation/StripColumns.h"
#include "global/RuntimeParameters.h"
#include "global/ValueIdComparators.h"
#include "index/IdTableUtils.h"
#include "util/IndexTestHelpers.h"
#include "util/OperationTestHelpers.h"
#include "util/Tie.h"

using ad_utility::testing::makeLocalVocab;

using namespace std::string_literals;
using ad_utility::source_location;
using ad_utility::testing::colIndices;
using V = Variable;

namespace {

// Create a `Sort` operation that sorts the `input` by the `sortColumns`.
Sort makeSort(IdTable input, const std::vector<ColumnIndex>& sortColumns,
              bool explicitSort = false) {
  std::vector<std::optional<Variable>> vars;
  auto qec = ad_utility::testing::getQec();
  for (ColumnIndex i = 0; i < input.numColumns(); ++i) {
    vars.emplace_back("?"s + std::to_string(i));
  }
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      ad_utility::testing::getQec(), std::move(input), vars);
  return Sort{qec, subtree,
              qlm::vector<ColumnIndex>{sortColumns.begin(), sortColumns.end(),
                                       qec->getAllocator()},
              explicitSort};
}

// Test that the `input`, when being sorted by its 0-th column as its primary
// key, its 1st column as its secondary key etc. using a `Sort` operation,
// yields the `expected` result. The test is performed for all possible
// permutations of the sort columns by also permuting `input` and `expected`
// accordingly.
void testSort(IdTable input, const IdTable& expected,
              source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  auto qec = ad_utility::testing::getQec();

  // Set up the vector of sort columns. Those will later be permuted.
  std::vector<ColumnIndex> sortColumns;
  for (ColumnIndex i = 0; i < input.numColumns(); ++i) {
    sortColumns.push_back(i);
  }

  // This loop runs over all possible permutations of the sort columns.
  do {
    IdTable permutedInput{input.numColumns(), qec->getAllocator()};
    IdTable permutedExpected{expected.numColumns(), qec->getAllocator()};
    permutedInput.resize(input.numRows());
    permutedExpected.resize(expected.numRows());
    // Apply the current permutation of the `sortColumns` to `expected` and
    // `input`.
    for (size_t i = 0; i < sortColumns.size(); ++i) {
      ql::ranges::copy(input.getColumn(sortColumns[i]),
                       permutedInput.getColumn(i).begin());
      ql::ranges::copy(expected.getColumn(sortColumns[i]),
                       permutedExpected.getColumn(i).begin());
    }

    for (size_t i = 0; i < 5; ++i) {
      randomShuffle(permutedInput.begin(), permutedInput.end());
      Sort s = makeSort(permutedInput.clone(), sortColumns);
      auto result = s.getResult();
      const auto& resultTable = result->idTableView();
      ASSERT_EQ(resultTable, permutedExpected);
    }
  } while (std::next_permutation(sortColumns.begin(), sortColumns.end()));
}
}  // namespace

// Test that the result of `IdTableUtils::sort` is the same for any number of
// tasks of the `SortConfig`. With two columns, `blockIndirectSort` uses at most
// one task per 131,072 rows, so the 1M rows allow all `8` tasks, which also
// exercises the sorting in blocks (6 or more tasks, see `blockIndirectSort`).
TEST(Sort, sortNumTasksInFlight) {
  constexpr int64_t numRows = 1'000'000;
  IdTable shuffled{2, ad_utility::testing::makeAllocator()};
  IdTable expected{2, ad_utility::testing::makeAllocator()};
  for (int64_t i = 0; i < numRows; ++i) {
    // `7919` is coprime to `numRows`, so this is a permutation of the rows.
    int64_t j = (i * 7919) % numRows;
    shuffled.push_back({Id::makeFromInt(j), Id::makeFromInt(-j)});
    expected.push_back({Id::makeFromInt(i), Id::makeFromInt(-i)});
  }
  for (uint32_t numTasks : {0, 1, 2, 3, 8}) {
    IdTable input = shuffled.clone();
    IdTableUtils::sort(
        input, colIndices({0}),
        SortConfig{ad_utility::testing::multiThreadExecutor(), numTasks});
    EXPECT_EQ(input, expected) << "numTasks = " << numTasks;
  }
}

// Test that the number of tasks of the `SortConfig` of a query is the runtime
// parameter `sort-num-tasks-in-flight`, not capped by
// `max-num-threads-per-query` (which limits the threads of the query's executor
// instead), and that it checks the given cancellation handle.
TEST(Sort, makeSortConfig) {
  auto numTasks = [](size_t sortNumTasks, size_t maxNumThreadsPerQuery) {
    auto cleanup1 =
        setRuntimeParameterForTest<&RuntimeParameters::sortNumTasksInFlight_>(
            sortNumTasks);
    auto cleanup2 =
        setRuntimeParameterForTest<&RuntimeParameters::maxNumThreadsPerQuery_>(
            maxNumThreadsPerQuery);
    auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
    auto config = QueryExecutionContext::makeSortConfig(
        ad_utility::testing::singleThreadExecutor(), handle);
    EXPECT_TRUE(static_cast<bool>(config.executor_));
    EXPECT_EQ(config.cancellationHandle_, handle);
    return config.numTasksInFlight_;
  };
  EXPECT_EQ(numTasks(3, 6), 3);
  EXPECT_EQ(numTasks(10, 4), 10);
  EXPECT_EQ(numTasks(1, 6), 1);
}

TEST(Sort, ComputeSortSingleIntColumn) {
  VectorTable input{{0},   {1},       {-1},  {3},
                    {-17}, {1230957}, {123}, {-1249867132}};
  VectorTable expected{{0},       {1},           {3},   {123},
                       {1230957}, {-1249867132}, {-17}, {-1}};
  auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
  auto expectedTable = makeIdTableFromVector(expected, &Id::makeFromInt);
  testSort(std::move(inputTable), expectedTable);
}

TEST(Sort, TwoColumnsIntAndFloat) {
  auto qec = ad_utility::testing::getQec();
  IdTable input{2, qec->getAllocator()};
  IdTable expected{2, qec->getAllocator()};

  std::vector<std::pair<int64_t, double>> intsAndFloats{
      {-3, 1.0}, {-3, 0.5}, {0, 7.0}, {0, 2.8}};
  std::vector<std::pair<int64_t, double>> intsAndFloatsExpected{
      {0, 2.8}, {0, 7}, {-3, 0.5}, {-3, 1.0}};

  AD_CONTRACT_CHECK(intsAndFloats.size() == intsAndFloatsExpected.size());
  input.resize(intsAndFloats.size());
  expected.resize(intsAndFloatsExpected.size());

  ASSERT_FALSE(Id::makeFromDouble(1.0) < Id::makeFromDouble(0.5));

  for (size_t i = 0; i < intsAndFloats.size(); ++i) {
    input(i, 0) = Id::makeFromInt(intsAndFloats[i].first);
    input(i, 1) = Id::makeFromDouble(intsAndFloats[i].second);
    expected(i, 0) = Id::makeFromInt(intsAndFloatsExpected[i].first);
    expected(i, 1) = Id::makeFromDouble(intsAndFloatsExpected[i].second);
  }

  testSort(std::move(input), expected);
}

TEST(Sort, ComputeSortThreeColumns) {
  VectorTable input{
      {-1, 12, -3}, {1, 7, 11}, {-1, 12, -4}, {1, 6, 0}, {1, 7, 11}};
  VectorTable expected{
      {1, 6, 0}, {1, 7, 11}, {1, 7, 11}, {-1, 12, -4}, {-1, 12, -3}};
  auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
  auto expectedTable = makeIdTableFromVector(expected, &Id::makeFromInt);
  testSort(std::move(inputTable), expectedTable);
}

TEST(Sort, mixedDatatypes) {
  auto I = ad_utility::testing::IntId;
  auto V = ad_utility::testing::VocabId;
  auto D = ad_utility::testing::DoubleId;
  auto U = Id::makeUndefined();

  VectorTable input{{I(13)}, {I(-7)}, {U}, {I(0)}, {D(12.3)}, {U},
                    {V(12)}, {V(0)},  {U}, {U},    {D(-2e-4)}};
  VectorTable expected{{U},     {U},       {U},        {U},    {I(0)}, {I(13)},
                       {I(-7)}, {D(12.3)}, {D(-2e-4)}, {V(0)}, {V(12)}};
  testSort(makeIdTableFromVector(input), makeIdTableFromVector(expected));
}

TEST(Sort, SimpleMemberFunctions) {
  {
    VectorTable input{{0},   {1},       {-1},  {3},
                      {-17}, {1230957}, {123}, {-1249867132}};
    auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
    Sort s = makeSort(std::move(inputTable), {0});
    EXPECT_EQ(1u, s.getResultWidth());
    EXPECT_EQ(8u, s.getSizeEstimate());
    EXPECT_EQ("Sort (internal order) on ?0", s.getDescriptor());

    // The sort order is not part of the cache key.
    EXPECT_EQ(s.getCacheKey(), s.getChildren().at(0)->getCacheKey());
    auto varColMap = s.getExternallyVisibleVariableColumns();
    ASSERT_EQ(1u, varColMap.size());
    ASSERT_EQ(0u, varColMap.at(Variable{"?0"}).columnIndex_);
    EXPECT_FALSE(s.knownEmptyResult());
    EXPECT_EQ(42.0, s.getMultiplicity(0));
  }

  {
    VectorTable input{{0, 1}, {0, 2}};
    auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
    Sort s = makeSort(std::move(inputTable), {1, 0});
    EXPECT_EQ(2u, s.getResultWidth());
    EXPECT_EQ(2u, s.getSizeEstimate());
    EXPECT_FALSE(s.knownEmptyResult());
    EXPECT_EQ("Sort (internal order) on ?1 ?0", s.getDescriptor());

    EXPECT_EQ(s.getCacheKey(), s.getChildren().at(0)->getCacheKey());
    const auto& varColMap = s.getExternallyVisibleVariableColumns();
    ASSERT_EQ(2u, varColMap.size());
    ASSERT_EQ(0u, varColMap.at(Variable{"?0"}).columnIndex_);
    ASSERT_EQ(1u, varColMap.at(Variable{"?1"}).columnIndex_);
    EXPECT_FALSE(s.knownEmptyResult());
    EXPECT_EQ(42.0, s.getMultiplicity(0));
    EXPECT_EQ(84.0, s.getMultiplicity(1));
  }
}

// Test that the cache stores the results of `Sort`s and of their child, which
// all have the same cache key, in their respective sort orders, and that a
// `Sort` reads its input from a cached result in a different sort order.
TEST(Sort, cachingOfDifferentSortOrders) {
  auto qec = ad_utility::testing::getQec();
  auto& cache = qec->getQueryTreeCache();
  cache.clearAll();
  auto child = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3, 1}, {1, 2}, {2, 0}}),
      std::vector<std::optional<Variable>>{V{"?0"}, V{"?1"}});
  ASSERT_TRUE(child->resultSortedOn().empty());
  Sort sort0{qec, child, colIndices({0})};
  Sort sort1{qec, child, colIndices({1})};
  ASSERT_EQ(sort0.getCacheKey(), child->getCacheKey());
  ASSERT_EQ(sort1.getCacheKey(), child->getCacheKey());
  auto key = [&](std::vector<ColumnIndex> sortedOn) {
    return child->getRootOperation()->makeQueryCacheKey(sortedOn);
  };
  auto cacheStatus = [](Operation& operation) {
    return operation.getRuntimeInfoPointer()->cacheStatus_;
  };
  using CS = ad_utility::CacheStatus;

  auto expected0 = makeIdTableFromVector({{1, 2}, {2, 0}, {3, 1}});
  auto expected1 = makeIdTableFromVector({{2, 0}, {3, 1}, {1, 2}});
  auto result0 = sort0.getResult();
  EXPECT_EQ(result0->idTableView(), expected0);
  EXPECT_THAT(result0->sortedBy(), ::testing::ElementsAre(0));
  // The sorted result makes the unsorted result of the child redundant.
  EXPECT_EQ(cache.numNonPinnedEntries(), 1u);
  EXPECT_TRUE(cache.cacheContains(key({0})));
  EXPECT_FALSE(cache.cacheContains(key({1})));

  // The child (which requires no sort order) is read from the cache.
  auto childResult = child->getResult();
  EXPECT_EQ(cacheStatus(*child->getRootOperation()), CS::cachedNotPinned);
  EXPECT_EQ(childResult->idTableView(), expected0);

  // The `Sort` by column 1 reads its input from the cached result that is
  // sorted by column 0, and adds a second sort order to the cache.
  auto result1 = sort1.getResult();
  EXPECT_EQ(cacheStatus(sort1), CS::computed);
  ASSERT_EQ(sort1.getRuntimeInfoPointer()->children_.size(), 1u);
  EXPECT_EQ(sort1.getRuntimeInfoPointer()->children_.at(0)->cacheStatus_,
            CS::cachedNotPinned);
  EXPECT_EQ(result1->idTableView(), expected1);
  EXPECT_THAT(result1->sortedBy(), ::testing::ElementsAre(1));
  EXPECT_EQ(cache.numNonPinnedEntries(), 2u);
  EXPECT_TRUE(cache.cacheContains(key({1})));

  // Both `Sort`s are now read from the cache in their respective order.
  EXPECT_EQ(sort0.getResult()->idTableView(), expected0);
  EXPECT_EQ(cacheStatus(sort0), CS::cachedNotPinned);
  EXPECT_EQ(sort1.getResult()->idTableView(), expected1);
  EXPECT_EQ(cacheStatus(sort1), CS::cachedNotPinned);
}

// _____________________________________________________________________________
TEST(Sort, checkSortedCloneIsProperlyHandled) {
  {
    VectorTable input{{0},   {1},       {-1},  {3},
                      {-17}, {1230957}, {123}, {-1249867132}};
    auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
    Sort sort = makeSort(std::move(inputTable), {0});
    EXPECT_THROW(sort.makeSortedTree(colIndices({0})), ad_utility::Exception);
    EXPECT_THROW(sort.makeSortedTree({}), ad_utility::Exception);
    // Check that we don't double sort
    auto operation = sort.makeSortedTree(colIndices({0, 1}));
    ASSERT_TRUE(operation.has_value());
    const auto& childReference =
        *operation.value()->getRootOperation()->getChildren().at(0);
    EXPECT_NE(typeid(childReference), typeid(Sort));
  }
  {
    VectorTable input{{0, 0}, {1, 1}};
    auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
    Sort sort = makeSort(std::move(inputTable), {0, 1});
    // Check that we don't double sort
    auto operation = sort.makeSortedTree(colIndices({1, 0}));
    ASSERT_TRUE(operation.has_value());
    const auto& childReference =
        *operation.value()->getRootOperation()->getChildren().at(0);
    EXPECT_NE(typeid(childReference), typeid(Sort));
  }
}

// _____________________________________________________________________________
TEST(Sort, explicitSortIsOnlyKeptIfALimitIsPresent) {
  VectorTable input{{0, 0}, {1, 1}};
  auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);
  Sort sort = makeSort(std::move(inputTable), {0, 1}, true);
  // Without a `LIMIT`/`OFFSET` the sort order of an explicit `INTERNAL SORT BY`
  // is not observable, so it may be replaced by a different one.
  EXPECT_TRUE(sort.makeSortedTree(colIndices({1, 0})).has_value());
  // With a `LIMIT` the sort order determines which rows are part of the result,
  // so an additional `Sort` has to be placed on top of this operation instead.
  sort.applyLimitOffset({1}, false);
  EXPECT_FALSE(sort.makeSortedTree(colIndices({1, 0})).has_value());
}

// Test that `IdTableUtils::sort` (the in-memory sort of `Sort`, `OrderBy`,
// ...) throws when its cancellation handle has been cancelled.
TEST(Sort, inMemorySortIsCancellable) {
  // The same permutation of 1M rows as in `sortNumTasksInFlight` above.
  constexpr int64_t numRows = 1'000'000;
  IdTable table{2, ad_utility::testing::makeAllocator()};
  for (int64_t i = 0; i < numRows; ++i) {
    int64_t j = (i * 7919) % numRows;
    table.push_back({Id::makeFromInt(j), Id::makeFromInt(-j)});
  }

  // A sort with a cancelled handle throws, in a single task and in parallel.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  for (uint32_t numTasks : {1, 8}) {
    IdTable input = table.clone();
    EXPECT_THROW(IdTableUtils::sort(
                     input, colIndices({0}),
                     SortConfig{ad_utility::testing::multiThreadExecutor(),
                                numTasks, handle}),
                 ad_utility::CancellationException)
        << "numTasks = " << numTasks;
  }
}

// _____________________________________________________________________________
TEST(Sort, clone) {
  Sort sort = makeSort(makeIdTableFromVector({{0, 0}}), {0});

  auto clone = sort.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(sort, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), sort.getDescriptor());
}

// Test that cloning also works if the original has already computed its
// mapping from variables to columns (here via the runtime information), while
// the freshly constructed clone has not (regression test for #3568). A `Sort`
// is used because its constructor does not compute the mapping.
TEST(Sort, cloneAfterVariableColumnsWereComputed) {
  Sort sort = makeSort(makeIdTableFromVector({{0, 0}}), {0});
  sort.createRuntimeInfoFromEstimates(sort.getRuntimeInfoPointer());

  auto clone = sort.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(sort, IsDeepCopy(*clone));
}

// Test that a clone hides the same variables as the original (see #1943).
TEST(Sort, cloneKeepsHiddenVariablesHidden) {
  // A `Sort` with the variables `?0` and `?1`, of which the enclosing subquery
  // selects only `?0`.
  Sort sort = makeSort(makeIdTableFromVector({{0, 0}}), {0});
  sort.setSelectedVariablesForSubquery({Variable{"?0"}});

  auto clone = sort.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(sort, IsDeepCopy(*clone));
  EXPECT_FALSE(
      clone->getExternallyVisibleVariableColumns().contains(Variable{"?1"}));
}

// Test external sorting with lazy input (multiple IdTable blocks). The test
// uses 4 blocks where block 3 exceeds the threshold, so block 4 exercises the
// "remaining blocks" loop in `SortContext::sortExternally`.
TEST(Sort, externalSortLazyInput) {
  // The inputs of this test are so small that the memory limit of the external
  // sorter would report false positives.
  auto ignoreMemoryLimit = ad_utility::testing::setIgnoreMemoryLimit(true);
  auto qec = ad_utility::testing::getQec();

  // Create multiple tables to simulate lazy input. Total size needs to exceed
  // the threshold. 4 batches × 2000 rows × 3 cols × 8 bytes = 192 KB.
  std::vector<IdTable> tables;
  std::vector<std::optional<Variable>> vars = {Variable{"?0"}, Variable{"?1"},
                                               Variable{"?2"}};
  for (int64_t batch = 0; batch < 4; ++batch) {
    VectorTable batchInput;
    for (int64_t i = 0; i < 2000; ++i) {
      int64_t val = batch * 2000 + i;
      batchInput.push_back({val % 10, val % 7, val});
    }
    tables.push_back(makeIdTableFromVector(batchInput, &Id::makeFromInt));
  }

  // Create a `ValuesForTesting` that produces lazy output (multiple tables).
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(tables), vars);

  // Set threshold to 100 KB so that the 192 KB input triggers external sort.
  // The threshold is exceeded after block 3 (144 KB > 100 KB), so block 4 is
  // processed by the "remaining blocks" loop.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::sortInMemoryThreshold_>(
          ad_utility::MemorySize::kilobytes(100));

  // Create the `Sort` operation and get the result.
  Sort externalSort{qec, subtree, colIndices({0, 1, 2})};
  auto result = externalSort.getResult();

  // Verify the result is sorted correctly.
  const auto& table = result->idTableView();
  EXPECT_EQ(8000u, table.numRows());
  for (size_t i = 1; i < table.numRows(); ++i) {
    bool isLessOrEqual =
        ad_utility::tie(table(i - 1, 0), table(i - 1, 1), table(i - 1, 2)) <=
        ad_utility::tie(table(i, 0), table(i, 1), table(i, 2));
    EXPECT_TRUE(isLessOrEqual) << "Row " << i << " is not in order";
  }
}

// Test external sorting with fully materialized input.
TEST(Sort, externalSortMaterializedInput) {
  // The inputs of this test are so small that the memory limit of the external
  // sorter would report false positives.
  auto ignoreMemoryLimit = ad_utility::testing::setIgnoreMemoryLimit(true);
  auto qec = ad_utility::testing::getQec();

  // Clear cache to avoid hits from previous tests.
  qec->getQueryTreeCache().clearAll();

  // Set in-memory threshold to 100 KB, and create input table large enough to
  // exceed that threshold: 5000 rows × 3 cols × 8 bytes = 120 KB.
  //
  // NOTE: `int64_t` is needed here and in the following tests because
  // `VectorTable` expects `int64_t` values.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::sortInMemoryThreshold_>(
          ad_utility::MemorySize::kilobytes(100));
  VectorTable input;
  for (int64_t i = 0; i < 5000; ++i) {
    input.push_back({i % 13, i % 11, i + 2000});
  }
  auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);

  // Create a `ValuesForTesting` operation with `forceFullyMaterialized = true`
  // (the last argument) to ensure the subtree returns a fully materialized
  // result even when lazy is requested.
  std::vector<std::optional<Variable>> vars = {Variable{"?0"}, Variable{"?1"},
                                               Variable{"?2"}};
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(inputTable), vars, false, std::vector<ColumnIndex>{},
      makeLocalVocab(), std::nullopt, true);

  // Create the `Sort` operation and get the result.
  Sort externalSort{qec, subtree, colIndices({0, 1, 2})};
  auto result = externalSort.getResult();

  // Verify the result is sorted correctly.
  const auto& table = result->idTableView();
  EXPECT_EQ(5000u, table.numRows());
  for (size_t i = 1; i < table.numRows(); ++i) {
    bool isLessOrEqual =
        ad_utility::tie(table(i - 1, 0), table(i - 1, 1), table(i - 1, 2)) <=
        ad_utility::tie(table(i, 0), table(i, 1), table(i, 2));
    EXPECT_TRUE(isLessOrEqual) << "Row " << i << " is not in order";
  }
}

// Test external sorting with lazy output.
TEST(Sort, externalSortLazyOutput) {
  // The inputs of this test are so small that the memory limit of the external
  // sorter would report false positives.
  auto ignoreMemoryLimit = ad_utility::testing::setIgnoreMemoryLimit(true);
  auto qec = ad_utility::testing::getQec();

  // Clear cache at start to avoid hits from previous tests.
  qec->getQueryTreeCache().clearAll();

  // Create an input table large enough to exceed the second threshold of 100 KB
  // below: 5000 rows × 3 cols × 8 bytes = 120 KB.
  VectorTable input;
  for (int64_t i = 0; i < 5000; ++i) {
    input.push_back({i % 11, i % 9, i + 1000});
  }
  auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);

  // First compute the expected result using in-memory sort (large threshold).
  auto cleanup1 =
      setRuntimeParameterForTest<&RuntimeParameters::sortInMemoryThreshold_>(
          ad_utility::MemorySize::megabytes(10));
  Sort inMemorySort = makeSort(inputTable.clone(), {0, 1, 2});
  auto inMemoryResult = inMemorySort.getResult();
  EXPECT_EQ(inMemorySort.runtimeInfo().details_["is-external"], "false");

  // Clear cache again before external sort.
  qec->getQueryTreeCache().clearAll();

  // Set threshold to 100 KB so that the 120 KB input triggers external sort.
  auto cleanup2 =
      setRuntimeParameterForTest<&RuntimeParameters::sortInMemoryThreshold_>(
          ad_utility::MemorySize::kilobytes(100));

  // Create the `Sort` operation and get the result lazily.
  Sort externalSort = makeSort(inputTable.clone(), {0, 1, 2});
  auto lazyResult =
      externalSort.getResult(false, ComputationMode::LAZY_IF_SUPPORTED);
  EXPECT_EQ(externalSort.runtimeInfo().details_["is-external"], "true");

  // Lazy results are not fully materialized.
  EXPECT_FALSE(lazyResult->isFullyMaterialized());

  // Consume the lazy result and collect all rows.
  IdTable externalResultIdTable{3, qec->getAllocator()};
  for (auto& idTableAndLocalVocab : lazyResult->idTables()) {
    externalResultIdTable.insertAtEnd(idTableAndLocalVocab.idTable_);
  }

  // Compare with in-memory result.
  EXPECT_EQ(inMemoryResult->idTableView(), externalResultIdTable);
}

// Test in-memory sorting with fully materialized input (exercises the code path
// where the subtree returns a materialized result that fits in memory).
TEST(Sort, inMemorySortMaterializedInput) {
  auto qec = ad_utility::testing::getQec();

  // Clear cache to avoid hits from previous tests.
  qec->getQueryTreeCache().clearAll();

  // Set threshold to 100 KB, and create input table small enough to stay under
  // that threshold: 100 rows × 3 cols × 8 bytes = 2.4 KB.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::sortInMemoryThreshold_>(
          ad_utility::MemorySize::kilobytes(100));
  VectorTable input;
  for (int64_t i = 0; i < 100; ++i) {
    input.push_back({i % 7, i % 5, i});
  }
  auto inputTable = makeIdTableFromVector(input, &Id::makeFromInt);

  // Create a `ValuesForTesting` operation with `forceFullyMaterialized = true`
  // (the last argument) to ensure the subtree returns a fully materialized
  // result.
  std::vector<std::optional<Variable>> vars = {Variable{"?0"}, Variable{"?1"},
                                               Variable{"?2"}};
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(inputTable), vars, false, std::vector<ColumnIndex>{},
      makeLocalVocab(), std::nullopt, true);

  // Create the `Sort` operation and get the result.
  Sort inMemorySort{qec, subtree, colIndices({0, 1, 2})};
  auto result = inMemorySort.getResult();

  // Verify the result is sorted correctly.
  const auto& table = result->idTableView();
  EXPECT_EQ(100u, table.numRows());
  for (size_t i = 1; i < table.numRows(); ++i) {
    bool isLessOrEqual =
        ad_utility::tie(table(i - 1, 0), table(i - 1, 1), table(i - 1, 2)) <=
        ad_utility::tie(table(i, 0), table(i, 1), table(i, 2));
    EXPECT_TRUE(isLessOrEqual) << "Row " << i << " is not in order";
  }
}

// _____________________________________________________________________________
TEST(Sort, limitOffsetIsPropagated) {
  auto qec = ad_utility::testing::getQec();
  auto inputTable = makeIdTableFromVector({{1}, {2}, {3}});

  std::vector<std::optional<Variable>> vars = {Variable{"?x"}};
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(inputTable), vars);

  Sort sort{qec, subtree, colIndices({0})};
  sort.applyLimitOffset({2, 1}, false);

  EXPECT_EQ(sort.getChildren().at(0)->getRootOperation()->getLimitOffset(),
            LimitOffsetClause(2, 1));
  // We expect that the original subtree is unchanged.
  EXPECT_TRUE(subtree->getRootOperation()->getLimitOffset().isUnconstrained());
}

// _____________________________________________________________________________
TEST(Sort, limitOffsetIsNotPropagatedForExplicitSort) {
  auto qec = ad_utility::testing::getQec();
  auto inputTable = makeIdTableFromVector({{1}, {2}, {3}});

  std::vector<std::optional<Variable>> vars = {Variable{"?x"}};
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(inputTable), vars);

  auto tree = QueryExecutionTree::createSortedTree(subtree, {0}, true);
  auto sort = std::dynamic_pointer_cast<Sort>(tree->getRootOperation());
  ASSERT_NE(sort, nullptr);
  EXPECT_EQ(sort->handlesLimitOffset(), LimitOffsetHandling::NONE);

  sort->applyLimitOffset({2, 1}, false);

  EXPECT_EQ(sort->getLimitOffset(), LimitOffsetClause(2, 1));
  EXPECT_TRUE(sort->getChildren()
                  .at(0)
                  ->getRootOperation()
                  ->getLimitOffset()
                  .isUnconstrained());
  EXPECT_TRUE(subtree->getRootOperation()->getLimitOffset().isUnconstrained());
}

// Test that `makeTreeWithStrippedColumns` strips the subtree to the requested
// variables plus the variables the `Sort` sorts by, translates
// `sortColumnIndices_` accordingly, and adds a `StripColumns` operation for
// the sort variables that the parent did not request.
TEST(Sort, makeTreeWithStrippedColumns) {
  using ::column_stripping_test_helpers::isStrippedColumns;
  using ::testing::ElementsAre;
  using ::testing::Key;
  using ::testing::UnorderedElementsAre;
  // A subtree with the variables `?a`, `?b`, `?c` and `?d`.
  auto qec = ad_utility::testing::getQec();
  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector(
          {{6, 1, 3, 6}, {2, 6, 3, 5}, {3, 5, 5, 4}, {1, 2, 5, 1}}),
      std::vector<std::optional<V>>{V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}});
  auto strip = [&](std::vector<ColumnIndex> sortColumnIndices,
                   std::set<V> requestedVariables) {
    Sort sort{
        qec, values,
        qlm::vector<ColumnIndex>{sortColumnIndices.begin(),
                                 sortColumnIndices.end(), qec->getAllocator()}};
    auto tree = sort.makeTreeWithStrippedColumns(requestedVariables);
    AD_CONTRACT_CHECK(tree.has_value() && tree.value() != nullptr);
    return std::move(tree).value();
  };

  // `Sort` on `?b`, only `?b` requested: the result has only `?b`, the
  // `Sort` now sorts by column 0.
  {
    auto tree = strip({1}, {V{"?b"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<Sort>(
                    {V{"?b"}}, matchesIdTableFromVector({{1}, {2}, {5}, {6}})));
  }

  // `Sort` by `?b` and `?d`, `?a`, `?b` and `?d` requested: `?c` is stripped
  // and the columns are renumbered.
  {
    auto tree = strip({1, 3}, {V{"?a"}, V{"?b"}, V{"?d"}});
    auto sort = std::dynamic_pointer_cast<Sort>(tree->getRootOperation());
    ASSERT_TRUE(sort);
    EXPECT_THAT(sort->resultSortedOn(), ElementsAre(1, 2));
    EXPECT_EQ(tree->getVariableColumn(V{"?a"}), 0u);
    EXPECT_EQ(tree->getVariableColumn(V{"?b"}), 1u);
    EXPECT_EQ(tree->getVariableColumn(V{"?d"}), 2u);
  }

  // A requested variable that the subtree does not have is ignored.
  {
    auto tree = strip({1}, {V{"?a"}, V{"?b"}, V{"?d"}, V{"?notIncluded"}});
    EXPECT_THAT(tree->getVariableColumns(),
                UnorderedElementsAre(Key(V{"?a"}), Key(V{"?b"}), Key(V{"?d"})));
  }

  // `Sort` on `?b`, only `?c` requested: the `Sort` keeps `?b` and `?c`,
  // a `StripColumns` on top removes `?b`.
  {
    auto tree = strip({1}, {V{"?c"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?c"}}, matchesIdTableFromVector({{3}, {5}, {5}, {3}})));

    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                isStrippedColumns<Sort>({V{"?b"}, V{"?c"}},
                                        matchesIdTableFromVector(
                                            {{1, 3}, {2, 5}, {5, 5}, {6, 3}})));
  }

  // All variables requested: nothing is stripped and the indices stay.
  {
    auto tree = strip({0}, {V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}});
    EXPECT_THAT(
        tree.get(),
        isStrippedColumns<Sort>(
            {V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}},
            matchesIdTableFromVector(
                {{1, 2, 5, 1}, {2, 6, 3, 5}, {3, 5, 5, 4}, {6, 1, 3, 6}})));
  }
}

// Test that the sort columns are part of the cache key of a `Sort` with a
// `LIMIT` or `OFFSET` (they determine which rows are in the result) and of a
// `Sort` above an `OrderBy` (the order of its result is part of its result),
// but not otherwise.
TEST(Sort, sortColumnsInCacheKey) {
  auto qec = ad_utility::testing::getQec();
  auto child = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3, 1}, {1, 2}, {2, 0}}),
      std::vector<std::optional<Variable>>{V{"?0"}, V{"?1"}});
  auto expectKey = [&qec](std::shared_ptr<QueryExecutionTree> subtree,
                          std::optional<uint64_t> limit, bool keyHasColumns) {
    Sort sort{qec, subtree, colIndices({1, 0}), true};
    if (limit.has_value()) {
      sort.applyLimitOffset(LimitOffsetClause{limit.value()}, true);
    }
    auto expected =
        keyHasColumns
            ? qlever::sortHelpers::makeSortCacheKey(colIndices({1, 0}),
                                                    subtree->getCacheKey(),
                                                    qec->getAllocator())
            : qlm::string{subtree->getCacheKey(), qec->getAllocator()};
    if (limit.has_value()) {
      qlm::StrAppend(&expected, " LIMIT ", limit.value());
    }
    EXPECT_EQ(sort.getCacheKey(), expected);
  };
  expectKey(child, std::nullopt, false);
  expectKey(child, 2, true);
  auto orderBy = ad_utility::makeExecutionTree<OrderBy>(
      qec, child, OrderBy::SortIndices{{0, true}});
  expectKey(orderBy, std::nullopt, true);
  // Also if the `OrderBy` is further below.
  auto sortOfOrderBy =
      ad_utility::makeExecutionTree<Sort>(qec, orderBy, colIndices({0}));
  expectKey(sortOfOrderBy, std::nullopt, true);
}

// Test that a `Sort` directly below another `Sort` (which has the same cache
// key) is skipped, instead of deadlocking on the computation of the outer
// `Sort`.
TEST(Sort, sortOfSortIsSkipped) {
  auto qec = ad_utility::testing::getQec();
  qec->getQueryTreeCache().clearAll();
  auto child = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3, 1}, {1, 2}, {2, 0}}),
      std::vector<std::optional<Variable>>{V{"?0"}, V{"?1"}});
  auto inner = ad_utility::makeExecutionTree<Sort>(qec, child, colIndices({0}));
  Sort outer{qec, inner, colIndices({1})};
  auto result = outer.getResult();
  EXPECT_EQ(result->idTableView(),
            makeIdTableFromVector({{2, 0}, {3, 1}, {1, 2}}));
  EXPECT_EQ(inner->getRootOperation()->getRuntimeInfoPointer()->status_,
            RuntimeInformation::Status::optimizedOut);

  // A `Sort` with a `LIMIT` is not skipped, because it determines the rows.
  qec->getQueryTreeCache().clearAll();
  auto innerWithLimit =
      ad_utility::makeExecutionTree<Sort>(qec, child, colIndices({0}), true);
  innerWithLimit->applyLimitOffset(LimitOffsetClause{2}, true);
  Sort outer2{qec, innerWithLimit, colIndices({1})};
  EXPECT_EQ(outer2.getResult()->idTableView(),
            makeIdTableFromVector({{2, 0}, {1, 2}}));
}
