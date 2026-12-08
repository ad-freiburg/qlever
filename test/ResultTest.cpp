//   Copyright 2024, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#include <gtest/gtest.h>

#include "./util/LocalVocabTestHelpers.h"
#include "engine/Result.h"
#include "engine/ResultPrefix.h"
#include "util/ContainersWithAllocator.h"
#include "util/IdTableHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/VariableToColumnMapTestHelpers.h"

using ad_utility::testing::makeLocalVocab;

using namespace std::chrono_literals;
using ::testing::AnyOf;
using ::testing::Combine;
using ::testing::HasSubstr;
using ::testing::Not;
using ::testing::Values;

namespace {
using IdTableVocabPair = Result::IdTableVocabPair;

// The `qlm::vector` of sort columns that the `Result` constructors expect.
qlm::vector<ColumnIndex> sortOrder(
    const std::vector<ColumnIndex>& columns = {}) {
  return {columns.begin(), columns.end(),
          ad_utility::makeUnlimitedAllocator<ColumnIndex>()};
}

// Helper function to generate all possible splits of an IdTable in order to
// exhaustively test generator variants.
std::vector<Result::Generator> getAllSubSplits(const IdTable& idTable) {
  std::vector<Result::Generator> result;
  for (size_t i = 0; i < std::pow(idTable.size() - 1, 2); ++i) {
    std::vector<size_t> reverseIndex{};
    size_t copy = i;
    for (size_t index = 0; index < idTable.size(); ++index) {
      if (copy % 2 == 1) {
        reverseIndex.push_back(index);
      }
      copy /= 2;
    }
    result.push_back([](auto split, IdTable clone) -> Result::Generator {
      IdTable subSplit{clone.numColumns(),
                       ad_utility::makeUnlimitedAllocator<IdTable>()};
      size_t splitIndex = 0;
      for (size_t i = 0; i < clone.size(); ++i) {
        subSplit.push_back(clone[i]);
        if (splitIndex < split.size() && split[splitIndex] == i) {
          IdTableVocabPair pair{std::move(subSplit), makeLocalVocab()};
          co_yield pair;
          // Move back if not moved out to reuse buffer.
          subSplit = std::move(pair.idTable_);
          subSplit.clear();
          ++splitIndex;
        }
      }
      if (subSplit.size() > 0) {
        co_yield {std::move(subSplit), makeLocalVocab()};
      }
    }(std::move(reverseIndex), idTable.clone()));
  }

  return result;
}

// _____________________________________________________________________________
void consumeGenerator(Result::LazyResult generator) {
  for ([[maybe_unused]] IdTableVocabPair& _ : generator) {
  }
}
}  // namespace

TEST(Result, verifyIdTableThrowsWhenActuallyLazy) {
  Result result{[]() -> Result::Generator { co_return; }(), sortOrder()};
  EXPECT_FALSE(result.isFullyMaterialized());
  EXPECT_THROW(result.idTableView(), ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, idTableViewReturnsViewOfMaterializedTable) {
  auto idTable = makeIdTableFromVector({{1, 2}, {3, 4}});
  Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
  ASSERT_TRUE(result.isFullyMaterialized());
  IdTableView<0> view = result.idTableView();
  EXPECT_EQ(view.numRows(), 2u);
  EXPECT_EQ(view.numColumns(), 2u);
  EXPECT_EQ(view(0, 0), idTable(0, 0));
  EXPECT_EQ(view(1, 1), idTable(1, 1));
}

// _____________________________________________________________________________
TEST(Result, idTableViewThrowsWhenActuallyLazy) {
  Result result{[]() -> Result::Generator { co_return; }(), sortOrder()};
  EXPECT_FALSE(result.isFullyMaterialized());
  EXPECT_THROW(result.idTableView(), ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, cloneIdTableReturnsCopy) {
  auto idTable = makeIdTableFromVector({{1, 2}, {3, 4}});
  Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
  ASSERT_TRUE(result.isFullyMaterialized());
  IdTable cloned = result.cloneIdTable();
  EXPECT_EQ(cloned, idTable);
  // Verify it is a deep copy, not a reference to the same data.
  EXPECT_NE(memoryOf(cloned.getColumn(0)),
            memoryOf(result.idTableView().getColumn(0)));
}

// _____________________________________________________________________________
TEST(Result, cloneIdTableThrowsWhenActuallyLazy) {
  Result result{[]() -> Result::Generator { co_return; }(), sortOrder()};
  EXPECT_FALSE(result.isFullyMaterialized());
  EXPECT_THROW(result.cloneIdTable(), ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, verifyIdTableThrowsOnSecondAccess) {
  const Result result{[]() -> Result::Generator { co_return; }(), sortOrder()};
  // First access should work
  for ([[maybe_unused]] IdTableVocabPair& _ : result.idTables()) {
    ADD_FAILURE() << "Generator is empty";
  }
  // Now it should throw
  EXPECT_THROW(result.idTables(), ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, verifyIdTablesThrowsWhenFullyMaterialized) {
  Result result1{IdTable{ad_utility::makeUnlimitedAllocator<IdTable>()},
                 sortOrder(), makeLocalVocab()};
  EXPECT_TRUE(result1.isFullyMaterialized());
  EXPECT_THROW(result1.idTables(), ad_utility::Exception);

  Result result2{IdTable{ad_utility::makeUnlimitedAllocator<IdTable>()},
                 sortOrder(), result1.getSharedLocalVocab()};
  EXPECT_TRUE(result2.isFullyMaterialized());
  EXPECT_THROW(result2.idTables(), ad_utility::Exception);
}

// _____________________________________________________________________________
using CIs = std::vector<ColumnIndex>;
class ResultSortTest : public testing::TestWithParam<std::tuple<bool, CIs>> {};

TEST_P(ResultSortTest, verifyAssertSortOrderIsRespectedSucceedsWhenSorted) {
  if constexpr (!ad_utility::areExpensiveChecksEnabled) {
    GTEST_SKIP_("Expensive checks are disabled, skipping test.");
  }
  auto idTable = makeIdTableFromVector({{1, 6, 0}, {2, 5, 0}, {3, 4, 0}});

  for (auto& generator : getAllSubSplits(idTable)) {
    Result result{std::move(generator), sortOrder(std::get<1>(GetParam()))};
    if (std::get<0>(GetParam())) {
      EXPECT_NO_THROW(consumeGenerator(result.idTables()));
    } else {
      AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
          consumeGenerator(result.idTables()),
          HasSubstr("compareRowsBySortColumns"), ad_utility::Exception);
    }
  }

  if (std::get<0>(GetParam())) {
    EXPECT_NO_THROW(
        (Result{std::move(idTable), sortOrder(std::get<1>(GetParam())),
                makeLocalVocab()}));
  } else {
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        (Result{std::move(idTable), sortOrder(std::get<1>(GetParam())),
                makeLocalVocab()}),
        HasSubstr("compareRowsBySortColumns"), ad_utility::Exception);
  }
}

INSTANTIATE_TEST_SUITE_P(SuccessCases, ResultSortTest,
                         Combine(Values(true),
                                 Values(CIs{}, CIs{0}, CIs{0, 1}, CIs{2, 0})));

INSTANTIATE_TEST_SUITE_P(FailureCases, ResultSortTest,
                         Combine(Values(false),
                                 Values(CIs{1}, CIs{1, 0}, CIs{2, 1})));

// _____________________________________________________________________________
TEST(Result,
     verifyAnErrorIsThrownIfSortedByHasHigherIndicesThanTheTableHasColumns) {
  auto idTable = makeIdTableFromVector({{1, 6, 0}, {2, 5, 0}, {3, 4, 0}});
  using ad_utility::Exception;
  auto matcher = HasSubstr("colIndex < idTable.numColumns()");

  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      (Result{idTable.clone(), sortOrder({3}), makeLocalVocab()}), matcher,
      Exception);

  for (auto& generator : getAllSubSplits(idTable)) {
    Result result{std::move(generator), sortOrder({3})};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(consumeGenerator(result.idTables()),
                                          matcher, Exception);
  }

  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      (Result{idTable.clone(), sortOrder({2, 1337}), makeLocalVocab()}),
      matcher, Exception);

  for (auto& generator : getAllSubSplits(idTable)) {
    Result result{std::move(generator), sortOrder({2, 1337})};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(consumeGenerator(result.idTables()),
                                          matcher, Exception);
  }
}

// _____________________________________________________________________________
TEST(Result, verifyRunOnNewChunkComputedThrowsWithFullyMaterializedResult) {
  Result result{makeIdTableFromVector({{}}), sortOrder(), makeLocalVocab()};

  EXPECT_THROW(result.runOnNewChunkComputed(
                   [](const IdTableVocabPair&, std::chrono::microseconds) {},
                   [](Result::GeneratorState, std::chrono::microseconds) {}),
               ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, verifyRunOnNewChunkComputedFiresCorrectly) {
  auto* queryExecutionContext = ad_utility::testing::getQec();
  auto idTable1 = makeIdTableFromVector({{1, 6, 0}, {2, 5, 0}});
  auto idTable2 = makeIdTableFromVector({{3, 4, 0}});
  auto idTable3 = makeIdTableFromVector({{1, 6, 0}, {2, 5, 0}, {3, 4, 0}});

  Result result{
      [](auto* qec, auto& t1, auto& t2, auto& t3) -> Result::Generator {
        std::this_thread::sleep_for(1ms);
        LocalVocab localVocab = makeLocalVocab();
        localVocab.getIndexAndAddIfNotContained(
            LocalVocabEntry::literalWithoutQuotes("Test",
                                                  qec->getLocalVocabContext()));
        co_yield {t1.clone(), std::move(localVocab)};
        std::this_thread::sleep_for(3ms);
        co_yield {t2.clone(), makeLocalVocab()};
        std::this_thread::sleep_for(5ms);
        co_yield {t3.clone(), makeLocalVocab()};
        // Work after the last chunk is reported to `onGeneratorFinished`.
        std::this_thread::sleep_for(5ms);
      }(queryExecutionContext, idTable1, idTable2, idTable3),
      sortOrder()};
  uint32_t callCounter = 0;
  bool finishedConsuming = false;

  result.runOnNewChunkComputed(
      [&](const IdTableVocabPair& pair, std::chrono::microseconds duration) {
        const IdTable& idTable = pair.idTable_;
        ++callCounter;
        if (callCounter == 1) {
          EXPECT_EQ(idTable1, idTable);
          EXPECT_EQ(pair.localVocab_.size(), 1);
          EXPECT_GE(duration, 1ms);
        } else if (callCounter == 2) {
          EXPECT_EQ(idTable2, idTable);
          EXPECT_EQ(pair.localVocab_.size(), 0);
          EXPECT_GE(duration, 3ms);
        } else if (callCounter == 3) {
          EXPECT_EQ(idTable3, idTable);
          EXPECT_EQ(pair.localVocab_.size(), 0);
          EXPECT_GE(duration, 5ms);
        }
      },
      [&](Result::GeneratorState state, std::chrono::microseconds duration) {
        EXPECT_EQ(state, Result::GeneratorState::FINISHED);
        EXPECT_GE(duration, 5ms);
        finishedConsuming = true;
      });

  consumeGenerator(result.idTables());

  EXPECT_EQ(callCounter, 3);
  EXPECT_TRUE(finishedConsuming);
}

// _____________________________________________________________________________
TEST(Result, verifyRunOnNewChunkCallsFinishOnError) {
  Result result{
      []() -> Result::Generator {
        throw std::runtime_error{"verifyRunOnNewChunkCallsFinishOnError"};
        co_return;
      }(),
      sortOrder()};
  uint32_t callCounterGenerator = 0;
  uint32_t callCounterFinished = 0;

  result.runOnNewChunkComputed(
      [&](const IdTableVocabPair&, std::chrono::microseconds) {
        ++callCounterGenerator;
      },
      [&](Result::GeneratorState state, std::chrono::microseconds duration) {
        EXPECT_EQ(state, Result::GeneratorState::FAILED);
        EXPECT_GE(duration, std::chrono::microseconds::zero());
        ++callCounterFinished;
      });

  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      consumeGenerator(result.idTables()),
      HasSubstr("verifyRunOnNewChunkCallsFinishOnError"), std::runtime_error);

  EXPECT_EQ(callCounterGenerator, 0);
  EXPECT_EQ(callCounterFinished, 1);
}

// _____________________________________________________________________________
TEST(Result, verifyRunOnNewChunkCallsFinishOnCancellation) {
  Result result{[]() -> Result::Generator {
                  throw ad_utility::CancellationException{
                      ad_utility::CancellationState::MANUAL,
                      "verifyRunOnNewChunkCallsFinishOnCancellation"};
                  co_return;
                }(),
                sortOrder()};
  uint32_t callCounterGenerator = 0;
  uint32_t callCounterFinished = 0;

  result.runOnNewChunkComputed(
      [&](const IdTableVocabPair&, std::chrono::microseconds) {
        ++callCounterGenerator;
      },
      [&](Result::GeneratorState state, std::chrono::microseconds duration) {
        EXPECT_EQ(state, Result::GeneratorState::CANCELLED);
        EXPECT_GE(duration, std::chrono::microseconds::zero());
        ++callCounterFinished;
      });

  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      consumeGenerator(result.idTables()),
      HasSubstr("verifyRunOnNewChunkCallsFinishOnCancellation"),
      ad_utility::CancellationException);

  EXPECT_EQ(callCounterGenerator, 0);
  EXPECT_EQ(callCounterFinished, 1);
}

// _____________________________________________________________________________
TEST(Result, verifyRunOnNewChunkDoesNotReportChunkTimeTwiceOnError) {
  Result result{[](IdTable idTable) -> Result::Generator {
                  std::this_thread::sleep_for(1ms);
                  co_yield {std::move(idTable), makeLocalVocab()};
                }(makeIdTableFromVector({{}})),
                sortOrder()};
  uint32_t callCounterFinished = 0;

  result.runOnNewChunkComputed(
      [](const IdTableVocabPair&, std::chrono::microseconds) {
        throw std::runtime_error{
            "verifyRunOnNewChunkDoesNotReportChunkTimeTwiceOnError"};
      },
      [&](Result::GeneratorState state, std::chrono::microseconds duration) {
        EXPECT_EQ(state, Result::GeneratorState::FAILED);
        // The time of the chunk was already passed to `onNewChunk`.
        EXPECT_EQ(duration, std::chrono::microseconds::zero());
        ++callCounterFinished;
      });

  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      consumeGenerator(result.idTables()),
      HasSubstr("verifyRunOnNewChunkDoesNotReportChunkTimeTwiceOnError"),
      std::runtime_error);

  EXPECT_EQ(callCounterFinished, 1);
}

// _____________________________________________________________________________
TEST(Result, verifyRunOnNewChunkCallsFinishOnPartialConsumption) {
  uint32_t callCounterGenerator = 0;
  uint32_t callCounterFinished = 0;

  {
    Result result{[](IdTable idTable) -> Result::Generator {
                    co_yield {std::move(idTable), makeLocalVocab()};
                  }(makeIdTableFromVector({{}})),
                  sortOrder()};

    result.runOnNewChunkComputed(
        [&](const IdTableVocabPair&, std::chrono::microseconds) {
          ++callCounterGenerator;
        },
        [&](Result::GeneratorState state, std::chrono::microseconds duration) {
          EXPECT_EQ(state, Result::GeneratorState::FINISHED);
          EXPECT_EQ(duration, std::chrono::microseconds::zero());
          ++callCounterFinished;
        });

    result.idTables().begin();
  }

  EXPECT_EQ(callCounterGenerator, 1);
  EXPECT_EQ(callCounterFinished, 1);
}

// _____________________________________________________________________________
TEST(Result, verifyCacheDuringConsumptionThrowsWhenFullyMaterialized) {
  Result result{makeIdTableFromVector({{}}), sortOrder(), makeLocalVocab()};
  EXPECT_THROW(result.cacheDuringConsumption(
                   [](const std::optional<IdTableVocabPair>&,
                      const IdTableVocabPair&) { return true; },
                   [](Result) {}),
               ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, verifyCacheDuringConsumptionRespectsPassedParameters) {
  auto idTable = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, 4}});

  // Test positive case
  for (auto& generator : getAllSubSplits(idTable)) {
    Result result{std::move(generator), sortOrder({0})};
    result.cacheDuringConsumption(
        [predictedSize = 0](const std::optional<IdTableVocabPair>& aggregator,
                            const IdTableVocabPair& newTable) mutable {
          if (aggregator.has_value()) {
            EXPECT_EQ(aggregator.value().idTable_.numColumns(), predictedSize);
          } else {
            EXPECT_EQ(predictedSize, 0);
          }
          predictedSize += newTable.idTable_.numColumns();
          return true;
        },
        [&](Result aggregatedResult) {
          EXPECT_TRUE(aggregatedResult.isFullyMaterialized());
          EXPECT_EQ(aggregatedResult.idTableView(), idTable);
          EXPECT_THAT(aggregatedResult.sortedBy(), ::testing::ElementsAre(0));
        });
  }

  // Test negative case
  for (auto& generator : getAllSubSplits(idTable)) {
    uint32_t callCounter = 0;
    Result result{std::move(generator), sortOrder()};
    result.cacheDuringConsumption(
        [&](const std::optional<IdTableVocabPair>& aggregator,
            const IdTableVocabPair&) {
          EXPECT_FALSE(aggregator.has_value());
          ++callCounter;
          return false;
        },
        [&](Result) { ++callCounter; });
    EXPECT_EQ(callCounter, 0);
  }
}

// _____________________________________________________________________________
TEST(Result, cacheDuringConsumptionAbortsValueWhenRunningIntoMemoryLimit) {
  bool flag = false;
  Result result{[](bool& innerFlag) -> Result::Generator {
                  co_yield {IdTable{1, ad_utility::makeAllocatorWithLimit<Id>(
                                           ad_utility::MemorySize::bytes(0))},
                            makeLocalVocab()};
                  IdTable idTable{1, ad_utility::makeUnlimitedAllocator<Id>()};
                  idTable.push_back({Id::makeFromBool(true)});
                  co_yield {std::move(idTable), makeLocalVocab()};
                  innerFlag = true;
                }(flag),
                sortOrder({0})};
  result.cacheDuringConsumption(
      [](const std::optional<IdTableVocabPair>&, const IdTableVocabPair&) {
        return true;
      },
      [&](Result) { ADD_FAILURE() << "The result should not get cached."; });
  consumeGenerator(result.idTables());
  EXPECT_TRUE(flag);
}

// _____________________________________________________________________________
TEST(
    Result,
    cacheDuringConsumptionAbortsValueWhenRunningIntoMemoryLimitOnInitialClone) {
  bool flag = false;
  Result result{[](bool& innerFlag) -> Result::Generator {
                  IdTable idTable{1, ad_utility::makeAllocatorWithLimit<Id>(
                                         ad_utility::MemorySize::bytes(1) *
                                         BYTES_PER_ID_COLUMN_ENTRY)};
                  idTable.push_back({Id::makeFromBool(true)});
                  co_yield {std::move(idTable), makeLocalVocab()};
                  innerFlag = true;
                }(flag),
                sortOrder({0})};
  result.cacheDuringConsumption(
      [](const std::optional<IdTableVocabPair>&, const IdTableVocabPair&) {
        return true;
      },
      [&](Result) { ADD_FAILURE() << "The result should not get cached."; });
  consumeGenerator(result.idTables());
  EXPECT_TRUE(flag);
}

// _____________________________________________________________________________
TEST(Result, verifyApplyLimitOffsetDoesCorrectlyApplyLimitAndOffset) {
  auto idTable =
      makeIdTableFromVector({{0, 9}, {1, 8}, {2, 7}, {3, 6}, {4, 5}});
  LimitOffsetClause limitOffset{2, 2};
  {
    auto comparisonTable = makeIdTableFromVector({{2, 7}, {3, 6}});
    uint32_t callCounter = 0;
    auto callback = [&](std::chrono::microseconds,
                        const IdTableView<0>& innerTable) {
      // NOTE: duration can't be tested here, processors are too fast
      EXPECT_EQ(innerTable, comparisonTable);
      ++callCounter;
    };
    {
      Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
      result.applyLimitOffset(limitOffset, callback);
      EXPECT_EQ(callCounter, 1);
      EXPECT_EQ(result.idTableView(), comparisonTable);
    }
    {
      // Now test the limit offset application for shared results;
      Result result2{std::make_shared<const IdTable>(idTable.clone()),
                     sortOrder(), makeLocalVocab()};
      result2.applyLimitOffset(limitOffset, callback);
      EXPECT_EQ(callCounter, 2);
      EXPECT_EQ(result2.idTableView(), comparisonTable);
    }
  }

  for (auto& generator : getAllSubSplits(idTable)) {
    std::vector<size_t> colSizes{};
    uint32_t totalRows = 0;
    Result result{std::move(generator), sortOrder()};
    result.applyLimitOffset(limitOffset, [&](std::chrono::microseconds,
                                             const IdTableView<0>& innerTable) {
      // NOTE: duration can't be tested here, processors are too fast
      for (const auto& row : innerTable) {
        ASSERT_EQ(row.size(), 2);
        // Make sure we never get values that were supposed to be filtered
        // out.
        EXPECT_THAT(row[0].getVocabIndex().get(), Not(AnyOf(0, 1, 4)));
        EXPECT_THAT(row[1].getVocabIndex().get(), Not(AnyOf(9, 8, 5)));
      }
      totalRows += innerTable.size();
      colSizes.push_back(innerTable.numColumns());
    });

    EXPECT_EQ(totalRows, 0);
    EXPECT_TRUE(colSizes.empty());

    for (const auto& innerTable : result.idTables()) {
      for (const auto& row : innerTable.idTable_) {
        ASSERT_EQ(row.size(), 2);
        // Make sure we never get values that were supposed to be filtered
        // out.
        EXPECT_THAT(row[0].getVocabIndex().get(), Not(AnyOf(0, 1, 4)));
        EXPECT_THAT(row[1].getVocabIndex().get(), Not(AnyOf(9, 8, 5)));
      }
    }

    EXPECT_EQ(totalRows, 2);
    EXPECT_THAT(colSizes, ::testing::Each(testing::Eq(2)));
  }
}

// _____________________________________________________________________________
TEST(Result, verifyApplyLimitOffsetHandlesZeroLimitCorrectly) {
  auto idTable = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, 4}});
  LimitOffsetClause limitOffset{0, 1};
  {
    uint32_t callCounter = 0;
    Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
    result.applyLimitOffset(limitOffset, [&](std::chrono::microseconds,
                                             const IdTableView<0>& innerTable) {
      EXPECT_EQ(innerTable.numRows(), 0);
      ++callCounter;
    });
    EXPECT_EQ(callCounter, 1);
  }

  for (auto& generator : getAllSubSplits(idTable)) {
    uint32_t callCounter = 0;
    Result result{std::move(generator), sortOrder()};
    result.applyLimitOffset(
        limitOffset, [&](std::chrono::microseconds, const IdTableView<0>&) {
          ++callCounter;
        });

    consumeGenerator(result.idTables());

    EXPECT_EQ(callCounter, 0);
  }
}

// _____________________________________________________________________________
TEST(Result, verifyApplyLimitOffsetHandlesNonZeroOffsetWithoutLimitCorrectly) {
  auto idTable = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, 4}});
  LimitOffsetClause limitOffset{std::nullopt, 1};
  {
    uint32_t callCounter = 0;
    Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
    result.applyLimitOffset(limitOffset, [&](std::chrono::microseconds,
                                             const IdTableView<0>& innerTable) {
      EXPECT_EQ(innerTable.numRows(), 3);
      ++callCounter;
    });
    EXPECT_EQ(callCounter, 1);
  }

  for (auto& generator : getAllSubSplits(idTable)) {
    uint32_t callCounter = 0;
    Result result{std::move(generator), sortOrder()};
    result.applyLimitOffset(limitOffset, [&](std::chrono::microseconds,
                                             const IdTableView<0>& innerTable) {
      for (const auto& row : innerTable) {
        ASSERT_EQ(row.size(), 2);
        // Make sure we never get values that were supposed to be filtered
        // out.
        EXPECT_NE(row[0].getVocabIndex().get(), 0);
        EXPECT_NE(row[1].getVocabIndex().get(), 7);
      }
      ++callCounter;
    });

    consumeGenerator(result.idTables());

    EXPECT_GE(callCounter, 1);
  }
}

// _____________________________________________________________________________
TEST(Result, verifyApplyLimitOffsetIsNoOpWhenLimitClauseIsRedundant) {
  auto idTable = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, 4}});
  LimitOffsetClause limitOffset{std::nullopt, 0};
  uint32_t callCounter = 0;
  {
    Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
    result.applyLimitOffset(
        limitOffset, [&](std::chrono::microseconds, const IdTableView<0>&) {
          ++callCounter;
        });
    EXPECT_EQ(callCounter, 0);
  }

  for (auto& generator : getAllSubSplits(idTable)) {
    Result result{std::move(generator), sortOrder()};
    result.applyLimitOffset(
        limitOffset, [&](std::chrono::microseconds, const IdTableView<0>&) {
          ++callCounter;
        });

    consumeGenerator(result.idTables());

    EXPECT_EQ(callCounter, 0);
  }
}

// _____________________________________________________________________________
using LIC = LimitOffsetClause;
class ResultLimitTest : public testing::TestWithParam<std::tuple<bool, LIC>> {};

TEST_P(ResultLimitTest,
       verifyAssertThatLimitWasRespectedDoesNotThrowIfLimitWasRespected) {
  auto idTable = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, 4}});
  {
    Result result{idTable.clone(), sortOrder(), makeLocalVocab()};
    if (std::get<0>(GetParam())) {
      EXPECT_NO_THROW(
          result.assertThatLimitWasRespected(std::get<1>(GetParam())));
    } else {
      EXPECT_THROW(result.assertThatLimitWasRespected(std::get<1>(GetParam())),
                   ad_utility::Exception);
    }
  }

  for (auto& generator : getAllSubSplits(idTable)) {
    Result result{std::move(generator), sortOrder()};
    result.assertThatLimitWasRespected(std::get<1>(GetParam()));

    if (std::get<0>(GetParam())) {
      EXPECT_NO_THROW(consumeGenerator(result.idTables()));
    } else {
      EXPECT_THROW(consumeGenerator(result.idTables()), ad_utility::Exception);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(SuccessCases, ResultLimitTest,
                         Combine(Values(true),
                                 Values(LIC{}, LIC{4, 0}, LIC{4, 1337},
                                        LIC{42, 0}, LIC{42, 1337})));

INSTANTIATE_TEST_SUITE_P(FailureCases, ResultLimitTest,
                         Combine(Values(false),
                                 Values(LIC{3, 0}, LIC{3, 1}, LIC{3, 2})));

// _____________________________________________________________________________
class ResultDefinednessTest
    : public testing::TestWithParam<std::tuple<bool, const IdTable*>> {};

auto u = Id::makeUndefined();
auto correctTable1 = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, 4}});
auto correctTable2 = makeIdTableFromVector({{0, u}, {1, 6}, {2, 5}, {3, 4}});
auto correctTable3 = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {3, u}});
auto correctTable4 = makeIdTableFromVector({{0, u}, {1, u}, {2, u}, {3, u}});
auto wrongTable1 = makeIdTableFromVector({{u, 7}, {1, 6}, {2, 5}, {3, 4}});
auto wrongTable2 = makeIdTableFromVector({{u, 7}, {u, 6}, {u, 5}, {u, 4}});
auto wrongTable3 = makeIdTableFromVector({{0, 7}, {1, 6}, {2, 5}, {u, 4}});

TEST_P(ResultDefinednessTest,
       verifyCheckDefinednessDoesThrowIfColumnIsNotDefinedWhenClaimingItIs) {
  if constexpr (!ad_utility::areExpensiveChecksEnabled) {
    GTEST_SKIP_("Expensive checks are disabled, skipping test.");
  }
  auto map = makeVariableToColumnMap(
      {{Variable{"?a"}, {0, ColumnIndexAndTypeInfo::AlwaysDefined}},
       {Variable{"?b"}, {1, ColumnIndexAndTypeInfo::PossiblyUndefined}}});

  {
    Result result{std::get<1>(GetParam())->clone(), sortOrder(),
                  makeLocalVocab()};
    if (std::get<0>(GetParam())) {
      EXPECT_NO_THROW(result.checkDefinedness(map));
    } else {
      EXPECT_THROW(result.checkDefinedness(map), ad_utility::Exception);
    }
  }
  for (auto& generator : getAllSubSplits(*std::get<1>(GetParam()))) {
    Result result{std::move(generator), sortOrder()};
    result.checkDefinedness(map);
    if (std::get<0>(GetParam())) {
      EXPECT_NO_THROW(consumeGenerator(result.idTables()));
    } else {
      EXPECT_THROW(consumeGenerator(result.idTables()), ad_utility::Exception);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(SuccessCases, ResultDefinednessTest,
                         Combine(Values(true),
                                 Values(&correctTable1, &correctTable2,
                                        &correctTable3, &correctTable4)));

INSTANTIATE_TEST_SUITE_P(
    FailureCases, ResultDefinednessTest,
    Combine(Values(false), Values(&wrongTable1, &wrongTable2, &wrongTable3)));

// _____________________________________________________________________________
TEST(Result, assertionOnNullptrConstruction) {
  EXPECT_ANY_THROW(
      Result(Result::IdTablePtr(nullptr), sortOrder(), makeLocalVocab()));
}

// Test that merging the local vocabs of zero results throws.
TEST(Result, getMergedLocalVocabThrowsWithoutResults) {
  EXPECT_ANY_THROW(Result::getMergedLocalVocab(std::vector<Result>{}));
}

// _____________________________________________________________________________
// Tests for the `IdTableView<0>`-backed `Result` constructor and the
// corresponding `if constexpr` branches in `makeView` and `applyLimitOffset`.

TEST(Result, viewBackedResultIsFullyMaterialized) {
  auto idTable = makeIdTableFromVector({{1, 2}, {3, 4}, {5, 6}});
  IdTableView<0> view = idTable.asStaticView<0>();
  Result result{view, sortOrder(), makeLocalVocab()};
  EXPECT_TRUE(result.isFullyMaterialized());
  // The returned view must alias the original data, not a copy.
  EXPECT_EQ(memoryOf(result.idTableView().getColumn(0)),
            memoryOf(idTable.getColumn(0)));
  EXPECT_EQ(result.idTableView(), idTable);
}

// _____________________________________________________________________________
TEST(Result, viewBackedResultCloneIdTable) {
  auto idTable = makeIdTableFromVector({{1, 2}, {3, 4}});
  IdTableView<0> view = idTable.asStaticView<0>();
  Result result{view, sortOrder(), makeLocalVocab()};
  IdTable cloned = result.cloneIdTable();
  EXPECT_EQ(cloned, idTable);
  // Must be a deep copy, not an alias into the original data.
  EXPECT_NE(memoryOf(cloned.getColumn(0)), memoryOf(idTable.getColumn(0)));
}

// _____________________________________________________________________________
TEST(Result, viewBackedResultThrowsOnIdTables) {
  auto idTable = makeIdTableFromVector({{1, 2}});
  Result result{idTable.asStaticView<0>(), sortOrder(), makeLocalVocab()};
  EXPECT_THROW(result.idTables(), ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(Result, viewBackedApplyLimitOffset) {
  auto idTable =
      makeIdTableFromVector({{0, 9}, {1, 8}, {2, 7}, {3, 6}, {4, 5}});
  IdTableView<0> view = idTable.asStaticView<0>();
  // Skip the first 2 rows, keep 2: expected rows are {{2, 7}, {3, 6}}.
  LimitOffsetClause limitOffset{2, 2};
  auto comparisonTable = makeIdTableFromVector({{2, 7}, {3, 6}});
  uint32_t callCounter = 0;
  Result result{view, sortOrder(), makeLocalVocab()};
  result.applyLimitOffset(limitOffset, [&](std::chrono::microseconds,
                                           const IdTableView<0>& innerTable) {
    EXPECT_EQ(innerTable, comparisonTable);
    // The sub-view must alias the original data at offset 2 (no copy).
    EXPECT_EQ(memoryOf(innerTable.getColumn(0)),
              memoryOf(idTable.getColumn(0).subspan(2)));
    ++callCounter;
  });
  EXPECT_EQ(callCounter, 1);
  EXPECT_EQ(result.idTableView(), comparisonTable);
  // After the limit/offset the result view still aliases the original data.
  EXPECT_EQ(memoryOf(result.idTableView().getColumn(0)),
            memoryOf(idTable.getColumn(0).subspan(2)));
}

// _____________________________________________________________________________
TEST(Result, viewBackedSortOrderIsRespected) {
  if constexpr (!ad_utility::areExpensiveChecksEnabled) {
    GTEST_SKIP_("Expensive checks are disabled, skipping test.");
  }
  // Sorted by column 0 — must not throw.
  auto idTable = makeIdTableFromVector({{1, 6}, {2, 5}, {3, 4}});
  IdTableView<0> view = idTable.asStaticView<0>();
  EXPECT_NO_THROW((Result{view, sortOrder({0}), makeLocalVocab()}));

  // Not sorted by column 1 — must throw.
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      (Result{view, sortOrder({1}), makeLocalVocab()}),
      HasSubstr("compareRowsBySortColumns"), ad_utility::Exception);
}

namespace {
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
  return Result{Result::LazyResult{std::move(pairs)}, sortOrder(sortedBy)};
}

// Consume the lazy `result` and return the concatenation of its blocks.
IdTable consume(const Result& result) {
  return aggregateTables(result.idTables(), 2).first;
}
}  // namespace

// Test that `Result::shareContents` shares the contents of a fully
// materialized result (without copying, except for a non-owning view) and
// consumes the blocks of a lazy result.
TEST(Result, shareContents) {
  auto table = makeIdTableFromVector({{1, 7}, {2, 6}, {3, 5}});
  auto localVocab = makeLocalVocab();
  localVocab.getIndexAndAddIfNotContained(LocalVocabEntry::literalWithoutQuotes(
      "a", ad_utility::testing::getQec()->getLocalVocabContext()));

  auto checkShared = [&table](std::shared_ptr<const Result> input,
                              bool expectSameData) {
    auto shared = Result::shareContents(input);
    ASSERT_TRUE(shared.isFullyMaterialized());
    EXPECT_EQ(shared.idTableView(), table);
    EXPECT_EQ(shared.sortedBy(), input->sortedBy());
    EXPECT_EQ(&shared.localVocab(), &input->localVocab());
    EXPECT_EQ(shared.idTableView().getColumn(0).data() ==
                  input->idTableView().getColumn(0).data(),
              expectSameData);
    // The shared contents stay valid after the input is destroyed.
    input.reset();
    EXPECT_EQ(shared.idTableView(), table);
  };

  checkShared(std::make_shared<const Result>(table.clone(), sortOrder({0}),
                                             localVocab.clone()),
              true);
  checkShared(std::make_shared<const Result>(
                  std::make_shared<const IdTable>(table.clone()),
                  sortOrder({0}), localVocab.clone()),
              true);
  // A view is copied, because its lifetime is not tied to the `Result`.
  checkShared(std::make_shared<const Result>(
                  table.asStaticView<0>(), sortOrder({0}), localVocab.clone()),
              false);

  // A lazy result is consumed.
  auto block = makeIdTableFromVector({{1, 7}, {1, 6}});
  auto lazy = std::make_shared<const Result>(makeLazyResult(block, 2, {0}));
  auto shared = Result::shareContents(lazy);
  EXPECT_THAT(shared.sortedBy(), ::testing::ElementsAre(0));
  ASSERT_FALSE(shared.isFullyMaterialized());
  auto expected = block.clone();
  expected.insertAtEnd(block);
  EXPECT_EQ(consume(shared), expected);
  EXPECT_ANY_THROW(lazy->idTables());

  EXPECT_ANY_THROW(Result::shareContents(nullptr));
}

// Test the reading of a `ResultPrefix` and the two ways of continuing with its
// blocks.
TEST(ResultPrefix, readAndContinue) {
  // All blocks are equal, so they are sorted by the first column.
  auto block = makeIdTableFromVector({{1, 7}, {1, 6}});
  auto noop = []() {};
  auto makeInput = [&block](size_t numBlocks) {
    return makeLazyResult(block, numBlocks, {0});
  };
  auto expectedTable = [&block](size_t numBlocks) {
    IdTable expected{2, ad_utility::makeUnlimitedAllocator<Id>()};
    for (size_t i = 0; i < numBlocks; ++i) {
      expected.insertAtEnd(block);
    }
    return expected;
  };

  // The limit can be exceeded by the size of one block.
  for (size_t numBlocks : {0, 1, 2, 3, 5}) {
    for (size_t maxNumRows : {0, 1, 2, 3, 4, 100}) {
      auto input = makeInput(numBlocks);
      ResultPrefix prefix{input, maxNumRows, noop};
      size_t expectedNumBlocksRead = std::min(numBlocks, maxNumRows / 2 + 1);
      EXPECT_EQ(prefix.numRows(), 2 * expectedNumBlocksRead);
      bool fits = 2 * numBlocks <= maxNumRows;
      EXPECT_EQ(prefix.fitsIntoLimit(maxNumRows), fits);
      EXPECT_THAT(prefix.sortedBy(), ::testing::ElementsAre(0));

      // The lazy continuation yields all the blocks of the input.
      auto lazy = std::move(prefix).toLazyResult();
      EXPECT_THAT(lazy.sortedBy(), ::testing::ElementsAre(0));
      EXPECT_EQ(consume(lazy), expectedTable(numBlocks));
    }
  }

  // Concatenating the blocks requires that the input is exhausted, and merges
  // the local vocabs.
  {
    auto input = makeLazyResult(block, 2, {0}, "abc");
    ResultPrefix prefix{input, 100, noop};
    ASSERT_TRUE(prefix.fitsIntoLimit(100));
    auto [table, localVocab] =
        std::move(prefix).concatenateBlocks(2, block.getAllocator(), noop);
    EXPECT_EQ(table, expectedTable(2));
    EXPECT_THAT(
        localVocab.getAllWordsForTesting(),
        ::testing::Contains(LocalVocabEntry::literalWithoutQuotes(
            "abc", ad_utility::testing::getQec()->getLocalVocabContext())));
  }
  {
    auto input = makeInput(3);
    ResultPrefix prefix{input, 1, noop};
    ASSERT_FALSE(prefix.fitsIntoLimit(1));
    EXPECT_ANY_THROW(
        std::move(prefix).concatenateBlocks(2, block.getAllocator(), noop));
  }

  // The `remainder` and `moveBlocks` give access to the unread and the read
  // blocks.
  {
    auto input = makeInput(3);
    ResultPrefix prefix{input, 1, noop};
    size_t numRemainingBlocks = 0;
    for ([[maybe_unused]] auto& pair : prefix.remainder()) {
      ++numRemainingBlocks;
    }
    EXPECT_EQ(numRemainingBlocks, 2);
    EXPECT_EQ(std::move(prefix).moveBlocks().size(), 1);
  }

  // The cancellation is checked after each block.
  {
    auto input = makeInput(3);
    size_t numChecks = 0;
    ResultPrefix prefix{input, 100, [&numChecks]() { ++numChecks; }};
    EXPECT_EQ(numChecks, 4);
  }

  // A materialized `Result` keeps the sort order and the local vocab.
  auto expectMaterialized = [&expectedTable](const Result& result) {
    ASSERT_TRUE(result.isFullyMaterialized());
    EXPECT_EQ(result.idTableView(), expectedTable(3));
    EXPECT_THAT(result.sortedBy(), ::testing::ElementsAre(0));
    EXPECT_THAT(
        result.localVocab().getAllWordsForTesting(),
        ::testing::Contains(LocalVocabEntry::literalWithoutQuotes(
            "abc", ad_utility::testing::getQec()->getLocalVocabContext())));
  };
  {
    auto input = makeLazyResult(block, 3, {0}, "abc");
    ResultPrefix prefix{input, 100, noop};
    expectMaterialized(
        std::move(prefix).toMaterializedResult(2, block.getAllocator(), noop));
  }
  {
    auto input = makeLazyResult(block, 3, {0}, "abc");
    expectMaterialized(
        ResultPrefix::materialize(input, 2, block.getAllocator(), noop));
  }
}
