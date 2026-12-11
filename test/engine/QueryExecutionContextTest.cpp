// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <gmock/gmock.h>

#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryExecutionContext.h"

using ad_utility::testing::makeLocalVocab;
using ::testing::HasSubstr;

namespace {
// Create a `CacheValue` with a fully materialized result of the given
// `idTable`.
CacheValue makeCacheValue(IdTable idTable) {
  return CacheValue{
      Result{std::move(idTable),
             qlm::vector<ColumnIndex>{
                 ad_utility::makeUnlimitedAllocator<ColumnIndex>()},
             makeLocalVocab()},
      RuntimeInformation{}};
}
}  // namespace

// Test the move assignment of a `CacheValue` and that the `SizeGetter` reports
// a size of zero for a moved-from `CacheValue`.
TEST(CacheValue, moveAssignmentAndSizeGetter) {
  auto value = makeCacheValue(makeIdTableFromVector({{1, 2}, {3, 4}}));
  auto other = makeCacheValue(makeIdTableFromVector({{5}}));
  CacheValue::SizeGetter sizeGetter;
  EXPECT_EQ(sizeGetter(value),
            ad_utility::MemorySize::bytes(4 * BYTES_PER_ID_COLUMN_ENTRY));

  other = std::move(value);
  EXPECT_EQ(other.resultTable().idTableView(),
            makeIdTableFromVector({{1, 2}, {3, 4}}));
  EXPECT_EQ(sizeGetter(other),
            ad_utility::MemorySize::bytes(4 * BYTES_PER_ID_COLUMN_ENTRY));
  // NOTE: The moved-from `CacheValue` holds no result anymore.
  EXPECT_EQ(sizeGetter(value), ad_utility::MemorySize::bytes(0));
}

// Test that the constructor of the `QueryExecutionContext` requires a valid
// executor and cancellation handle.
TEST(QueryExecutionContext, constructorRequiresExecutorAndCancellationHandle) {
  QueryResultCache cache;
  NamedResultCache namedResultCache;
  // A non-owning pointer to the index of the global test context.
  std::shared_ptr<const Index> index{
      std::shared_ptr<const Index>{},
      &ad_utility::testing::getQec()->getIndex()};
  auto makeContext = [&](qlever::Executor executor,
                         ad_utility::SharedCancellationHandle handle) {
    return QueryExecutionContext{index,
                                 &cache,
                                 ad_utility::testing::makeAllocator(),
                                 &namedResultCache,
                                 std::make_shared<MaterializedViewsManager>(),
                                 std::move(executor),
                                 [](std::string) {},
                                 false,
                                 false,
                                 QueryExecutionContext::DisableCaching::False,
                                 false,
                                 std::move(handle)};
  };
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  EXPECT_NO_THROW(
      makeContext(ad_utility::testing::singleThreadExecutor(), handle));
  AD_EXPECT_THROW_WITH_MESSAGE(makeContext(qlever::Executor{}, handle),
                               HasSubstr("executor_"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeContext(ad_utility::testing::singleThreadExecutor(), nullptr),
      HasSubstr("cancellationHandle_ != nullptr"));
}

// Test the `const` accessor for the name of the pinned result.
TEST(QueryExecutionContext, constPinResultWithName) {
  auto* qec = ad_utility::testing::getQec();
  absl::Cleanup cleanup{[qec] { qec->pinResultWithName() = std::nullopt; }};
  const QueryExecutionContext& constQec = *qec;
  EXPECT_FALSE(constQec.pinResultWithName().has_value());
  qec->pinResultWithName() = {"pinned"};
  ASSERT_TRUE(constQec.pinResultWithName().has_value());
  EXPECT_EQ(constQec.pinResultWithName().value().name_, "pinned");
}
