// Copyright 2023, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach (joka921) <kalmbach@cs.uni-freiburg.de>

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include <optional>

#include "./util/LocalVocabTestHelpers.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/ValuesForTesting.h"
#include "engine/operation/Bind.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/NeutralElementOperation.h"
#include "engine/operation/NeutralOptional.h"
#include "engine/operation/OptionalJoin.h"
#include "engine/operation/Sort.h"
#include "engine/operation/Union.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/RandomExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "global/RuntimeParameters.h"
#include "util/ContainersWithAllocator.h"
#include "util/GTestHelpers.h"
#include "util/IdTableHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/OperationTestHelpers.h"
#include "util/RuntimeParametersTestHelpers.h"

using ad_utility::testing::makeLocalVocab;

static constexpr auto executor = &ad_utility::testing::singleThreadExecutor;

using namespace ad_utility::testing;
using namespace ::testing;
using ad_utility::CacheStatus;
using ad_utility::CancellationException;
using ad_utility::CancellationHandle;
using ad_utility::CancellationState;
using Status = RuntimeInformation::Status;

namespace {
// Helper function to perform actions at various stages of a generator
template <typename Range, typename T = ql::ranges::range_value_t<Range>>
auto expectAtEachStageOfGenerator(
    Range generator, std::vector<std::function<void()>> functions,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto locationTrace = generateLocationTrace(l);
  size_t index = 0;
  for ([[maybe_unused]] T& _ : generator) {
    functions.at(index)();
    ++index;
  }
  EXPECT_EQ(index, functions.size());
}

void expectRtiHasDimensions(
    RuntimeInformation& rti, uint64_t cols, uint64_t rows,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto locationTrace = generateLocationTrace(l);
  EXPECT_EQ(rti.numCols_, cols);
  EXPECT_EQ(rti.numRows_, rows);
}
}  // namespace

// _____________________________________________________________________________
TEST(OperationTest, constructorRequiresQueryExecutionContext) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      NeutralElementOperation{nullptr},
      ::testing::HasSubstr(
          "An `Operation` requires a `QueryExecutionContext`"));
}

// _____________________________________________________________________________
TEST(OperationTest, limitIsRepresentedInCacheKey) {
  LimitOffsetClause l;
  {
    NeutralElementOperation n{getQec()};
    EXPECT_THAT(n.getCacheKey(), testing::Not(testing::HasSubstr("LIMIT 20")));
    l._limit = 20;
    n.applyLimitOffset(l, false);
    EXPECT_THAT(n.getCacheKey(), testing::HasSubstr("LIMIT 20"));
    EXPECT_THAT(n.getCacheKey(), testing::Not(testing::HasSubstr("OFFSET 34")));
  }

  {
    NeutralElementOperation n{getQec()};
    l._offset = 34;
    n.applyLimitOffset(l, false);
    EXPECT_THAT(n.getCacheKey(), testing::HasSubstr("OFFSET 34"));
  }
}

// ________________________________________________
TEST(OperationTest, limitAndOffsetAreStacked) {
  NeutralElementOperation n{getQec()};

  n.applyLimitOffset({std::nullopt, 1}, false);
  EXPECT_EQ(n.getLimitOffset(), LimitOffsetClause(std::nullopt, 1));

  n.applyLimitOffset({20, 2}, false);
  EXPECT_EQ(n.getLimitOffset(), LimitOffsetClause(20, 3));

  n.applyLimitOffset({std::nullopt, 4}, false);
  EXPECT_EQ(n.getLimitOffset(), LimitOffsetClause(16, 7));

  n.applyLimitOffset({6, 7}, false);
  EXPECT_EQ(n.getLimitOffset(), LimitOffsetClause(6, 14));
}

// Test that the operations which push a `LIMIT` into a child clone the child
// only if it may be shared, and modify it in place if it is exclusively owned
// (see `Operation::applyLimitOffsetToChild`).
TEST(OperationTest, limitPushdownClonesOnlySharedChildren) {
  auto* qec = getQec();
  // A child that is sorted on its only column `?a`, so that none of the
  // operations below wraps it in a `Sort`.
  auto makeChild = [qec]() {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{1}, {2}, {3}}),
        std::vector<std::optional<Variable>>{Variable{"?a"}}, false,
        std::vector<ColumnIndex>{0});
  };
  // A child with a grandchild, to check that the pushdown also continues in
  // place below the first clone.
  auto makeNestedChild = [qec, &makeChild]() {
    return ad_utility::makeExecutionTree<NeutralOptional>(qec, makeChild());
  };
  auto getLimitOffset = [](const QueryExecutionTree* tree) {
    return tree->getRootOperation()->getLimitOffset();
  };
  auto getGrandchild = [](const QueryExecutionTree* child) {
    return child->getRootOperation()->getChildren().at(0);
  };
  // `makeOperation` gets the children into which the operation pushes the
  // `LIMIT`.
  auto testPushdown = [&makeNestedChild, &getLimitOffset, &getGrandchild](
                          auto makeOperation, size_t numPushedChildren = 1,
                          ad_utility::source_location loc =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    std::vector<std::shared_ptr<QueryExecutionTree>> children;
    for (size_t i = 0; i < numPushedChildren; ++i) {
      children.push_back(makeNestedChild());
    }
    auto operation = makeOperation(children);

    // Children that may be shared are cloned (deeply) before the pushdown and
    // stay unchanged themselves.
    operation->applyLimitOffset({2}, false);
    std::vector<QueryExecutionTree*> clones;
    for (size_t i = 0; i < numPushedChildren; ++i) {
      auto* child = children.at(i).get();
      auto* clone = operation->getChildren().at(i);
      EXPECT_NE(clone, child);
      EXPECT_NE(getGrandchild(clone), getGrandchild(child));
      EXPECT_TRUE(getLimitOffset(child).isUnconstrained());
      EXPECT_TRUE(getLimitOffset(getGrandchild(child)).isUnconstrained());
      EXPECT_EQ(getLimitOffset(clone), LimitOffsetClause(2));
      EXPECT_EQ(getLimitOffset(getGrandchild(clone)), LimitOffsetClause(2));
      clones.push_back(clone);
    }

    // Exclusively owned children are modified in place, and so are their
    // children.
    std::vector<QueryExecutionTree*> grandchildren;
    ql::ranges::transform(clones, std::back_inserter(grandchildren),
                          getGrandchild);
    operation->applyLimitOffset({1}, true);
    for (size_t i = 0; i < numPushedChildren; ++i) {
      auto* clone = operation->getChildren().at(i);
      EXPECT_EQ(clone, clones.at(i));
      EXPECT_EQ(getGrandchild(clone), grandchildren.at(i));
      EXPECT_EQ(getLimitOffset(clone), LimitOffsetClause(1));
      EXPECT_EQ(getLimitOffset(getGrandchild(clone)), LimitOffsetClause(1));
    }
  };

  testPushdown([qec](auto children) {
    return std::make_unique<Sort>(qec, std::move(children.at(0)),
                                  colIndices({0}));
  });
  testPushdown([qec](auto children) {
    using namespace sparqlExpression;
    return std::make_unique<Bind>(
        qec, std::move(children.at(0)),
        parsedQuery::Bind{SparqlExpressionPimpl{std::make_unique<IdExpression>(
                                                    Id::makeFromInt(42)),
                                                "42 AS ?b"},
                          Variable{"?b"}});
  });
  testPushdown([qec](auto children) {
    return std::make_unique<NeutralOptional>(qec, std::move(children.at(0)));
  });
  testPushdown([qec, &makeChild](auto children) {
    return std::make_unique<OptionalJoin>(qec, std::move(children.at(0)),
                                          makeChild());
  });
  testPushdown(
      [qec](auto children) {
        return std::make_unique<Union>(qec, std::move(children.at(0)),
                                       std::move(children.at(1)));
      },
      2);
}

// ________________________________________________
TEST(OperationTest, getResultOnlyCached) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  NeutralElementOperation n{qec};
  // The second `true` means "only read the result if it was cached".
  // We have just cleared the cache, and so this should return `nullptr`.
  EXPECT_EQ(n.getResult(true, ComputationMode::ONLY_IF_CACHED), nullptr);
  EXPECT_EQ(n.runtimeInfo().status_, Status::notStarted);
  // Nothing has been stored in the cache by this call.
  EXPECT_EQ(qec->getQueryTreeCache().numNonPinnedEntries(), 0);
  EXPECT_EQ(qec->getQueryTreeCache().numPinnedEntries(), 0);

  // This "ordinary" call to `getResult` also stores the result in the cache.
  NeutralElementOperation n2{qec};
  auto result = n2.getResult();
  EXPECT_NE(result, nullptr);
  EXPECT_EQ(n2.runtimeInfo().status_, Status::fullyMaterializedCompleted);
  EXPECT_EQ(n2.runtimeInfo().cacheStatus_, CacheStatus::computed);
  EXPECT_EQ(qec->getQueryTreeCache().numNonPinnedEntries(), 1);
  EXPECT_EQ(qec->getQueryTreeCache().numPinnedEntries(), 0);

  // When we now request to only return the result if it is cached, we should
  // get exactly the same `shared_ptr` as with the previous call.
  NeutralElementOperation n3{qec};
  EXPECT_EQ(n3.getResult(true, ComputationMode::ONLY_IF_CACHED), result);
  EXPECT_EQ(n3.runtimeInfo().cacheStatus_, CacheStatus::cachedNotPinned);

  // We can even use the `onlyReadFromCache` case to upgrade a non-pinned
  // cache-entry to a pinned cache entry
  QueryExecutionContext qecCopy{*qec};
  qecCopy._pinResult = true;
  NeutralElementOperation n4{&qecCopy};
  EXPECT_EQ(n4.getResult(true, ComputationMode::ONLY_IF_CACHED), result);

  // The cache status is `cachedNotPinned` because we found the element cached
  // but not pinned (it does reflect the status BEFORE the operation).
  EXPECT_EQ(n4.runtimeInfo().cacheStatus_, CacheStatus::cachedNotPinned);
  EXPECT_EQ(qec->getQueryTreeCache().numNonPinnedEntries(), 0);
  EXPECT_EQ(qec->getQueryTreeCache().numPinnedEntries(), 1);

  // We have pinned the result, so requesting it again should return a pinned
  // result.
  qecCopy._pinResult = false;
  EXPECT_EQ(n4.getResult(true, ComputationMode::ONLY_IF_CACHED), result);
  EXPECT_EQ(n4.runtimeInfo().cacheStatus_, CacheStatus::cachedPinned);

  // Clear the (global) cache again to not possibly interfere with other unit
  // tests.
  qec->getQueryTreeCache().clearAll();
}

// _____________________________________________________________________________
TEST(OperationTest, getLazyResultIsCachedWhenPinned) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  absl::Cleanup restorePinResult{[qec]() { qec->_pinResult = false; }};
  qec->_pinResult = true;
  ValuesForTesting operation{qec, makeIdTableFromVector({{1}}), {std::nullopt}};

  {
    auto result = operation.getResult(true, ComputationMode::LAZY_IF_SUPPORTED);
    EXPECT_TRUE(result->isFullyMaterialized());
    EXPECT_EQ(operation.runtimeInfo().cacheStatus_, CacheStatus::computed);
    EXPECT_EQ(qec->getQueryTreeCache().numNonPinnedEntries(), 0);
    EXPECT_EQ(qec->getQueryTreeCache().numPinnedEntries(), 1);

    qec->getQueryTreeCache().clearAll();
  }

  {
    auto result =
        operation.getResult(true, ComputationMode::FULLY_MATERIALIZED);
    EXPECT_TRUE(result->isFullyMaterialized());
    EXPECT_EQ(operation.runtimeInfo().cacheStatus_, CacheStatus::computed);
    EXPECT_EQ(qec->getQueryTreeCache().numNonPinnedEntries(), 0);
    EXPECT_EQ(qec->getQueryTreeCache().numPinnedEntries(), 1);

    qec->getQueryTreeCache().clearAll();
  }
}

// _____________________________________________________________________________

/// Fixture to work with a generic operation
class OperationTestFixture : public testing::Test {
 protected:
  std::vector<std::string> jsonHistory;

  std::shared_ptr<Index> index = []() {
    TestIndexConfig indexConfig{};
    indexConfig.rowsPerBlock = 4;

    return std::make_shared<Index>(makeTestIndex(std::move(indexConfig)));
  }();
  QueryResultCache cache;
  NamedResultCache namedCache;
  std::shared_ptr<MaterializedViewsManager> materializedViewsManager =
      std::make_shared<MaterializedViewsManager>();
  QueryExecutionContext qec{
      index,
      &cache,
      makeAllocator(),
      &namedCache,
      materializedViewsManager,
      executor(),
      [&](std::string json) { jsonHistory.emplace_back(std::move(json)); }};
  IdTable table = makeIdTableFromVector({{}, {}, {}});
  ValuesForTesting operation{&qec, std::move(table), {}};
};

// _____________________________________________________________________________

TEST_F(OperationTestFixture,
       verifyOperationStatusChangesToInProgressAndComputed) {
  // Ignore result, we only care about the side effects
  operation.getResult(true);

  EXPECT_THAT(
      jsonHistory,
      ElementsAre(ParsedAsJson(HasKeyMatching("status", Eq("not started"))),
                  ParsedAsJson(HasKeyMatching(
                      "status", Eq("fully materialized in progress"))),
                  // Note: Currently the implementation triggers twice if a
                  // value is not cached. This is not a requirement, just an
                  // implementation detail that we account for here.
                  ParsedAsJson(HasKeyMatching(
                      "status", Eq("fully materialized completed"))),
                  ParsedAsJson(HasKeyMatching(
                      "status", Eq("fully materialized completed")))));
}

// Test that the updates of the runtime information carry the information about
// the query planning, once it is set.
TEST_F(OperationTestFixture, updatesCarryInformationAboutTheQueryPlanning) {
  // Without that information, an update is just the runtime information of the
  // operations.
  operation.getResult(true);
  ASSERT_FALSE(jsonHistory.empty());
  EXPECT_FALSE(nlohmann::json::parse(jsonHistory.back()).contains("meta"));

  // With it, every update carries it as the key `meta`, with the same content
  // as in the `application/qlever-results+json` format.
  QueryPlanningInfo queryPlanningInfo;
  queryPlanningInfo.timeQueryPlanning = std::chrono::milliseconds{17};
  queryPlanningInfo.queryPlanning.push_back(
      {PlanningAlgorithm::DYNAMIC_PROGRAMMING, 3, 6, 1500, 42});
  qec.setQueryPlanningInfo(queryPlanningInfo);
  jsonHistory.clear();
  qec.clearCacheUnpinnedOnly();
  operation.getResult(true);
  ASSERT_FALSE(jsonHistory.empty());
  for (const auto& json : jsonHistory) {
    EXPECT_EQ(nlohmann::ordered_json::parse(json)["meta"],
              nlohmann::ordered_json(queryPlanningInfo));
  }
}

// _____________________________________________________________________________

TEST_F(OperationTestFixture, verifyCachePreventsInProgressState) {
  // Run twice and clear history to get cached values
  operation.getResult(true);
  jsonHistory.clear();
  operation.getResult(true);

  EXPECT_THAT(
      jsonHistory,
      ElementsAre(ParsedAsJson(HasKeyMatching("status", Eq("not started"))),
                  ParsedAsJson(HasKeyMatching(
                      "status", Eq("fully materialized completed")))));
}

// _____________________________________________________________________________

TEST_F(OperationTestFixture, getPrecomputedResultBecauseSiblingOfService) {
  // If a precomputedResult is set, it will be returned by `getResult`
  auto idTable = makeIdTableFromVector({{1, 6, 0}, {2, 5, 0}, {3, 4, 0}});
  auto result = std::make_shared<const Result>(idTable.clone(), colIndices({0}),
                                               makeLocalVocab());
  operation.precomputedResultBecauseSiblingOfService() =
      std::make_optional(result);
  EXPECT_EQ(operation.getResult(), result);
  EXPECT_FALSE(
      operation.precomputedResultBecauseSiblingOfService().has_value());
}

// Test that the warnings of an operation are part of the `warnings` detail of
// its runtime information, both when the result is computed and when it is
// read from the cache.
TEST_F(OperationTestFixture, warningsArePartOfRuntimeInformation) {
  // An operation that adds a warning during its computation.
  struct WarningOperation : ValuesForTesting {
    using ValuesForTesting::ValuesForTesting;
    Result computeResult(bool requestLaziness) override {
      addWarning("during computation");
      return ValuesForTesting::computeResult(requestLaziness);
    }
  };
  auto warningsOfUpdate = [this](size_t i) {
    return nlohmann::json::parse(jsonHistory.at(i))["details"]["warnings"];
  };

  // Computed: A warning from before the computation (e.g. from the query
  // planning) is part of all updates, the one from the computation is part of
  // the final update.
  {
    WarningOperation op{&qec, makeIdTableFromVector({{1}}), {Variable{"?x"}}};
    op.addWarning("before computation");
    op.getResult(true);
    ASSERT_FALSE(jsonHistory.empty());
    EXPECT_EQ(warningsOfUpdate(0),
              nlohmann::json(std::vector{"before computation"}));
    EXPECT_EQ(warningsOfUpdate(jsonHistory.size() - 1),
              nlohmann::json(
                  std::vector{"before computation", "during computation"}));
    EXPECT_THAT(op.collectWarnings(),
                ElementsAre("before computation", "during computation"));
  }

  // Read from the cache: The warnings of the original computation are kept in
  // the runtime information, in addition to the new one.
  jsonHistory.clear();
  {
    WarningOperation op{&qec, makeIdTableFromVector({{1}}), {Variable{"?x"}}};
    // Already part of the cached warnings, so it must not be duplicated.
    op.addWarning("before computation");
    op.addWarning("other");
    op.getResult(true);
    EXPECT_NE(op.runtimeInfo().cacheStatus_, CacheStatus::computed);
    EXPECT_EQ(warningsOfUpdate(jsonHistory.size() - 1),
              nlohmann::json(std::vector{"before computation",
                                         "during computation", "other"}));
    // TODO<ullingerc> `collectWarnings` (used for the `warnings` of the
    // result) should also include the warnings of the original computation.
    EXPECT_THAT(op.collectWarnings(),
                ElementsAre("before computation", "other"));
  }
}

// Test that an operation and its child use the cancellation handle of their
// context, and that cancelling the handle aborts the running computation.
TEST(OperationTest, verifyExceptionIsThrownOnCancellation) {
  // Use a separate context, such that the handle of the context that is shared
  // between the tests (see `getQec`) is not cancelled.
  auto index = std::make_shared<Index>(makeTestIndex(
      "verifyExceptionIsThrownOnCancellation", TestIndexConfig{}));
  QueryResultCache cache;
  NamedResultCache namedCache;
  auto handle = std::make_shared<CancellationHandle<>>();
  QueryExecutionContext qec{index,
                            &cache,
                            makeAllocator(),
                            &namedCache,
                            std::make_shared<MaterializedViewsManager>(),
                            executor(),
                            ad_utility::noop,
                            false,
                            false,
                            QueryExecutionContext::DisableCaching::False,
                            false,
                            handle};
  ShallowParentOperation operation =
      ShallowParentOperation::of<StallForeverOperation>(&qec);
  // All operations use the handle of the context.
  EXPECT_EQ(operation.cancellationHandle(), handle);
  EXPECT_EQ(
      operation.getChildren().at(0)->getRootOperation()->cancellationHandle(),
      handle);

  ad_utility::JThread thread{[&]() {
    std::this_thread::sleep_for(5ms);
    handle->cancel(CancellationState::TIMEOUT);
  }};
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(operation.computeResult(false),
                                        ::testing::HasSubstr("timed out"),
                                        ad_utility::CancellationException);
}

// ________________________________________________
TEST(OperationTest, estimatesForCachedResults) {
  // Create an operation with manually specified size and cost estimates which
  // are deliberately wrong, so they can be "corrected" when the operation is
  // read from the cache.
  auto makeQet = []() {
    auto idTable = makeIdTableFromVector({{3, 4}, {7, 8}, {9, 123}});
    auto qet = ad_utility::makeExecutionTree<ValuesForTesting>(
        getQec(), std::move(idTable),
        std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}},
        false);
    auto& op = dynamic_cast<ValuesForTesting&>(*qet->getRootOperation());
    // Set those to some arbitrary values so we can test them.
    op.sizeEstimate() = 24;
    op.costEstimate() = 210;
    return qet;
  };
  {
    auto qet = makeQet();
    EXPECT_EQ(qet->getCacheKey(), qet->getRootOperation()->getCacheKey());
    EXPECT_EQ(qet->getSizeEstimate(), 24u);
    EXPECT_EQ(qet->getCostEstimate(), 210u);

    [[maybe_unused]] auto res = qet->getResult();
  }
  // The result is now cached inside the static execution context. If we create
  // the same operation again and `zero-cost-estimate-for-cached-subtrees` is
  // set to `true`, the cost estimate should be zero. The size estimate does not
  // change (see the `getCostEstimate` function for details on why).
  {
    auto restoreWhenScopeEnds = setRuntimeParameterForTest<
        &RuntimeParameters::zeroCostEstimateForCachedSubtree_>(true);
    auto qet = makeQet();
    EXPECT_EQ(qet->getCacheKey(), qet->getRootOperation()->getCacheKey());
    EXPECT_EQ(qet->getSizeEstimate(), 24u);
    EXPECT_EQ(qet->getCostEstimate(), 0u);
  }
  {
    auto restoreWhenScopeEnds = setRuntimeParameterForTest<
        &RuntimeParameters::zeroCostEstimateForCachedSubtree_>(false);
    auto qet = makeQet();
    EXPECT_EQ(qet->getCacheKey(), qet->getRootOperation()->getCacheKey());
    EXPECT_EQ(qet->getSizeEstimate(), 24u);
    EXPECT_EQ(qet->getCostEstimate(), 210u);
  }
}

// ________________________________________________
TEST(Operation, createRuntimInfoFromEstimates) {
  NeutralElementOperation operation{getQec()};
  operation.applyLimitOffset({12, 3}, false);
  operation.createRuntimeInfoFromEstimates(nullptr);
  EXPECT_EQ(operation.runtimeInfo().details_["limit"], 12);
  EXPECT_EQ(operation.runtimeInfo().details_["offset"], 3);
}

// Test that the clone of an operation has its own `RuntimeInformation`, and
// that the `RuntimeInformation` of an operation contains each child exactly
// once, also when the operation is cloned or occurs twice in a tree.
TEST(Operation, runtimeInformationOfClonedAndSharedOperations) {
  auto* qec = getQec();
  // A `UNION` of two small tables and a clone of it.
  auto makeChild = [qec]() {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{1}, {2}}),
        std::vector<std::optional<Variable>>{Variable{"?a"}});
  };
  auto unionTree =
      ad_utility::makeExecutionTree<Union>(qec, makeChild(), makeChild());
  auto cloneTree = unionTree->clone();
  auto getInfo = [](const std::shared_ptr<QueryExecutionTree>& tree) {
    return tree->getRootOperation()->getRuntimeInfoPointer();
  };
  auto getChildInfo = [](const std::shared_ptr<QueryExecutionTree>& tree) {
    auto* child = tree->getRootOperation()->getChildren().at(0);
    return child->getRootOperation()->getRuntimeInfoPointer();
  };

  // The clone and its children have their own `RuntimeInformation`.
  EXPECT_NE(getInfo(unionTree), getInfo(cloneTree));
  EXPECT_NE(getChildInfo(unionTree), getChildInfo(cloneTree));

  // In a tree with the original and the clone, each of the two has its two
  // children.
  Union root{qec, unionTree, cloneTree};
  root.createRuntimeInfoFromEstimates(root.getRuntimeInfoPointer());
  EXPECT_EQ(root.runtimeInfo().children_.size(), 2u);
  EXPECT_EQ(getInfo(unionTree)->children_.size(), 2u);
  EXPECT_EQ(getInfo(cloneTree)->children_.size(), 2u);

  // In a tree where the same subtree occurs twice, the subtree still has its
  // two children.
  Union rootWithSharedChild{qec, unionTree, unionTree};
  rootWithSharedChild.createRuntimeInfoFromEstimates(
      rootWithSharedChild.getRuntimeInfoPointer());
  EXPECT_EQ(rootWithSharedChild.runtimeInfo().children_.size(), 2u);
  EXPECT_EQ(getInfo(unionTree)->children_.size(), 2u);
}

// Test that with `skipExistingChildren`, `createRuntimeInfoFromEstimates`
// keeps the runtime information of the operations that already belong to the
// root.
TEST(Operation, createRuntimeInfoFromEstimatesOnlyForNewOperations) {
  auto* qec = getQec();
  auto makeValues = [qec]() {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{1}, {2}}),
        std::vector<std::optional<Variable>>{Variable{"?a"}});
  };
  auto oldChild =
      ad_utility::makeExecutionTree<Union>(qec, makeValues(), makeValues());
  Union root{qec, oldChild, makeValues()};
  root.createRuntimeInfoFromEstimates(root.getRuntimeInfoPointer());
  auto& oldInfo = oldChild->getRootOperation()->runtimeInfo();
  oldInfo.descriptor_ = "unchanged";

  // A new root with the old child and a new child.
  auto newChild = makeValues();
  Union newRoot{qec, oldChild, newChild};
  newRoot.createRuntimeInfoFromEstimates(root.getRuntimeInfoPointer(), true);
  EXPECT_EQ(oldInfo.descriptor_, "unchanged");
  const auto& newChildInfo = newChild->getRootOperation()->runtimeInfo();
  EXPECT_EQ(newChildInfo.descriptor_,
            newChild->getRootOperation()->getDescriptor());
  EXPECT_THAT(
      newRoot.runtimeInfo().children_,
      ::testing::UnorderedElementsAre(::testing::Pointer(&oldInfo),
                                      ::testing::Pointer(&newChildInfo)));

  // Without `skipExistingChildren`, all operations are set up.
  newRoot.createRuntimeInfoFromEstimates(root.getRuntimeInfoPointer());
  EXPECT_EQ(oldInfo.descriptor_, oldChild->getRootOperation()->getDescriptor());
}

// _____________________________________________________________________________
TEST(Operation, lazilyEvaluatedOperationIsNotCached) {
  using V = Variable;
  auto qec = getQec();
  SparqlTripleSimple scanTriple{V{"?x"}, V{"?y"}, V{"?z"}};
  IndexScan scan{qec, Permutation::Enum::POS, scanTriple};

  qec->getQueryTreeCache().clearAll();
  auto result = scan.getResult(true, ComputationMode::LAZY_IF_SUPPORTED);
  ASSERT_NE(result, nullptr);
  EXPECT_FALSE(result->isFullyMaterialized());

  EXPECT_EQ(qec->getQueryTreeCache().numNonPinnedEntries(), 0);
  EXPECT_EQ(qec->getQueryTreeCache().numPinnedEntries(), 0);
}

// _____________________________________________________________________________
TEST(Operation, updateRuntimeStatsWorksCorrectly) {
  using ExternalLimit = Operation::ExternalLimit;
  auto qec = getQec();
  auto idTable = makeIdTableFromVector({{3, 4}, {7, 8}, {9, 123}});
  ValuesForTesting valuesForTesting{
      qec, std::move(idTable), {Variable{"?x"}, Variable{"?y"}}};

  auto& rti = valuesForTesting.runtimeInfo();

  // Test operation with built-in filter
  valuesForTesting.externalLimit_ = ExternalLimit::NOT_APPLIED;
  valuesForTesting.updateRuntimeStats(false, 11, 13, 17ms);

  EXPECT_EQ(rti.numCols_, 13);
  EXPECT_EQ(rti.numRows_, 11);
  EXPECT_EQ(rti.totalTime_, 17ms);
  EXPECT_EQ(rti.originalTotalTime_, 17ms);
  EXPECT_EQ(rti.originalOperationTime_, 17ms);

  // The stats of a limit can only be updated if a limit is applied externally.
  AD_EXPECT_THROW_WITH_MESSAGE(
      valuesForTesting.updateRuntimeStats(true, 5, 3, 7ms),
      ::testing::HasSubstr("externalLimit_ != ExternalLimit::NOT_APPLIED"));
  EXPECT_EQ(rti.numRows_, 11);
  EXPECT_EQ(rti.totalTime_, 17ms);

  rti.children_ = {std::make_shared<RuntimeInformation>()};
  rti.numCols_ = 0;
  rti.numRows_ = 0;
  rti.totalTime_ = 0ms;
  rti.originalOperationTime_ = 0ms;
  auto& childRti = *rti.children_.at(0);

  // Test operation with external filter
  valuesForTesting.externalLimit_ = ExternalLimit::APPLIED_WITH_LIMIT_ROW;
  valuesForTesting.updateRuntimeStats(false, 31, 37, 41ms);

  EXPECT_EQ(rti.numCols_, 0);
  EXPECT_EQ(rti.numRows_, 0);
  EXPECT_EQ(rti.totalTime_, 41ms);
  EXPECT_EQ(rti.originalTotalTime_, 41ms);
  EXPECT_EQ(rti.originalOperationTime_, 0ms);

  EXPECT_EQ(childRti.numCols_, 37);
  EXPECT_EQ(childRti.numRows_, 31);
  EXPECT_EQ(childRti.totalTime_, 41ms);
  EXPECT_EQ(childRti.originalTotalTime_, 41ms);
  EXPECT_EQ(childRti.originalOperationTime_, 41ms);

  // Test external filter
  valuesForTesting.externalLimit_ = ExternalLimit::APPLIED_WITH_LIMIT_ROW;
  valuesForTesting.updateRuntimeStats(true, 19, 23, 29ms);

  EXPECT_EQ(rti.numCols_, 23);
  EXPECT_EQ(rti.numRows_, 19);
  EXPECT_EQ(rti.totalTime_, 41ms + 29ms);
  EXPECT_EQ(rti.originalTotalTime_, 41ms + 29ms);
  EXPECT_EQ(rti.originalOperationTime_, 29ms);

  EXPECT_EQ(childRti.numCols_, 37);
  EXPECT_EQ(childRti.numRows_, 31);
  EXPECT_EQ(childRti.totalTime_, 41ms);
  EXPECT_EQ(childRti.originalTotalTime_, 41ms);
  EXPECT_EQ(childRti.originalOperationTime_, 41ms);

  rti.numCols_ = 0;
  rti.numRows_ = 0;
  rti.totalTime_ = 0ms;

  // Test operation with external filter, but without a `LIMIT` row
  // (`LimitOffsetHandling::PARTIAL`). The rows are not counted and the child
  // is not touched.
  valuesForTesting.externalLimit_ = ExternalLimit::APPLIED_WITHOUT_LIMIT_ROW;
  valuesForTesting.updateRuntimeStats(false, 43, 47, 53ms);

  EXPECT_EQ(rti.numCols_, 0);
  EXPECT_EQ(rti.numRows_, 0);
  EXPECT_EQ(rti.totalTime_, 53ms);
  EXPECT_EQ(childRti.numRows_, 31);
  EXPECT_EQ(childRti.totalTime_, 41ms);

  // Test external filter without a `LIMIT` row.
  valuesForTesting.updateRuntimeStats(true, 19, 23, 29ms);

  EXPECT_EQ(rti.numCols_, 23);
  EXPECT_EQ(rti.numRows_, 19);
  EXPECT_EQ(rti.totalTime_, 53ms + 29ms);

  // The total time of an optimized out child is updated from its children,
  // which might have been computed after the child was optimized out.
  auto grandchild = std::make_shared<RuntimeInformation>();
  grandchild->totalTime_ = 5ms;
  auto optimizedOutChild = std::make_shared<RuntimeInformation>();
  optimizedOutChild->status_ = Status::optimizedOut;
  optimizedOutChild->children_ = {grandchild};
  rti.children_ = {optimizedOutChild};
  rti.totalTime_ = 0ms;
  valuesForTesting.externalLimit_ = ExternalLimit::NOT_APPLIED;
  valuesForTesting.updateRuntimeStats(false, 1, 1, 7ms);

  EXPECT_EQ(optimizedOutChild->totalTime_, 5ms);
  EXPECT_EQ(rti.totalTime_, 7ms);
  EXPECT_EQ(rti.originalOperationTime_, 2ms);
}

// Test that the success and the failure update of the runtime information
// refresh the total time of an optimized out child from its children.
TEST(Operation, updateRuntimeInformationUpdatesOptimizedOutChildren) {
  auto qec = getQec();
  Sort sort{qec,
            ad_utility::makeExecutionTree<ValuesForTesting>(
                qec, makeIdTableFromVector({{1}}),
                std::vector<std::optional<Variable>>{Variable{"?x"}}),
            colIndices({0})};
  // The child of the `Sort` was optimized out, but its own child is only
  // computed afterwards.
  auto& childRti = sort.getChildren().at(0)->getRootOperation()->runtimeInfo();
  childRti.status_ = Status::optimizedOut;
  auto grandchild = std::make_shared<RuntimeInformation>();
  childRti.children_ = {grandchild};

  grandchild->totalTime_ = 5ms;
  sort.updateRuntimeInformationOnSuccess(1, CacheStatus::computed, 7ms,
                                         std::nullopt);
  EXPECT_EQ(childRti.totalTime_, 5ms);
  EXPECT_EQ(sort.runtimeInfo().getOperationTime(), 2ms);

  grandchild->totalTime_ = 6ms;
  sort.updateRuntimeInformationOnFailure(7ms);
  EXPECT_EQ(childRti.totalTime_, 6ms);
  EXPECT_EQ(sort.runtimeInfo().getOperationTime(), 1ms);

  // The runtime information of a result read from the cache is final and its
  // children are left untouched.
  grandchild->totalTime_ = 8ms;
  RuntimeInformation cached;
  cached.children_ = {
      sort.getChildren().at(0)->getRootOperation()->getRuntimeInfoPointer()};
  sort.updateRuntimeInformationOnSuccess(1, CacheStatus::cachedNotPinned, 7ms,
                                         std::move(cached));
  EXPECT_EQ(childRti.totalTime_, 6ms);
}

// _____________________________________________________________________________
TEST(Operation, verifyRuntimeInformationIsUpdatedForLazyOperations) {
  auto qec = getQec();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}}));
  LocalVocab localVocab = makeLocalVocab();
  localVocab.getIndexAndAddIfNotContained(LocalVocabEntry{
      ad_utility::triple_component::Literal::literalWithoutQuotes("Test"),
      qec->getLocalVocabContext()});
  auto valuesForTestingPtr = std::make_shared<ValuesForTesting>(
      qec, std::move(idTablesVector),
      std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}},
      false, std::vector<ColumnIndex>{}, std::move(localVocab));
  auto& valuesForTesting = *valuesForTestingPtr;

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};
  EXPECT_THROW(
      valuesForTesting.runComputation(timer, ComputationMode::ONLY_IF_CACHED),
      ad_utility::Exception);
  auto timeout = 3ms;
  std::this_thread::sleep_for(timeout);

  auto result = valuesForTesting.runComputation(
      timer, ComputationMode::LAZY_IF_SUPPORTED);

  auto& rti = valuesForTesting.runtimeInfo();

  EXPECT_EQ(rti.status_, Status::lazilyMaterializedInProgress);
  EXPECT_GE(rti.totalTime_, timeout);
  EXPECT_GE(rti.originalTotalTime_, timeout);
  EXPECT_GE(rti.originalOperationTime_, timeout);

  expectAtEachStageOfGenerator(
      result.idTables(),
      {[&]() {
         EXPECT_EQ(rti.status_, Status::lazilyMaterializedInProgress);
         expectRtiHasDimensions(rti, 2, 1);
         ASSERT_TRUE(rti.details_.contains("non-empty-local-vocabs"));
         EXPECT_EQ(rti.details_["non-empty-local-vocabs"],
                   "1 / 1, Ø = 1, max = 1");
       },
       [&]() {
         EXPECT_EQ(rti.status_, Status::lazilyMaterializedInProgress);
         expectRtiHasDimensions(rti, 2, 2);
         ASSERT_TRUE(rti.details_.contains("non-empty-local-vocabs"));
         EXPECT_EQ(rti.details_["non-empty-local-vocabs"],
                   "2 / 2, Ø = 1, max = 1");
       }});

  EXPECT_EQ(rti.status_, Status::lazilyMaterializedCompleted);
  expectRtiHasDimensions(rti, 2, 2);
  ASSERT_TRUE(rti.details_.contains("non-empty-local-vocabs"));
  EXPECT_EQ(rti.details_["non-empty-local-vocabs"], "2 / 2, Ø = 1, max = 1");
}

// _____________________________________________________________________________
TEST(Operation, ensureFailedStatusIsSetWhenGeneratorThrowsException) {
  bool signaledUpdate = false;
  auto index = std::make_shared<Index>(
      makeTestIndex("ensureFailedStatusIsSetWhenGeneratorThrowsException",
                    TestIndexConfig{}));
  QueryResultCache cache{};
  NamedResultCache namedCache{};
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  QueryExecutionContext context{
      index,
      &cache,
      makeAllocator(ad_utility::MemorySize::megabytes(100)),
      &namedCache,
      materializedViewsManager,
      executor(),
      [&](std::string) { signaledUpdate = true; }};
  auto operationPtr = std::make_shared<AlwaysFailOperation>(&context);
  auto& operation = *operationPtr;
  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};
  auto result =
      operation.runComputation(timer, ComputationMode::LAZY_IF_SUPPORTED);

  EXPECT_EQ(operation.runtimeInfo().status_,
            Status::lazilyMaterializedInProgress);

  EXPECT_THROW(result.idTables().begin(), std::runtime_error);

  EXPECT_EQ(operation.runtimeInfo().status_, Status::failed);
  EXPECT_TRUE(signaledUpdate);
}

// _____________________________________________________________________________
TEST(Operation, ensureFailedStatusIsSetWhenGeneratorIsCancelled) {
  bool signaledUpdate = false;
  auto index = std::make_shared<Index>(makeTestIndex(
      "ensureFailedStatusIsSetWhenGeneratorIsCancelled", TestIndexConfig{}));
  QueryResultCache cache{};
  NamedResultCache namedCache{};
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  QueryExecutionContext context{
      index,
      &cache,
      makeAllocator(ad_utility::MemorySize::megabytes(100)),
      &namedCache,
      materializedViewsManager,
      executor(),
      [&](std::string) { signaledUpdate = true; }};
  auto operationPtr = std::make_shared<CustomGeneratorOperation>(
      &context, []() -> Result::Generator {
        throw CancellationException{CancellationState::MANUAL,
                                    "Operation was cancelled"};
        co_return;
      }());
  auto& operation = *operationPtr;
  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};
  auto result =
      operation.runComputation(timer, ComputationMode::LAZY_IF_SUPPORTED);

  EXPECT_EQ(operation.runtimeInfo().status_,
            Status::lazilyMaterializedInProgress);

  EXPECT_THROW(result.idTables().begin(), ad_utility::CancellationException);

  EXPECT_EQ(operation.runtimeInfo().status_, Status::cancelled);
  EXPECT_TRUE(signaledUpdate);
}

// _____________________________________________________________________________
TEST(Operation, ensureSignalUpdateIsOnlyCalledEvery50msAndAtTheEnd) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  uint32_t updateCallCounter = 0;
  auto idTable = makeIdTableFromVector({{}});
  auto index = std::make_shared<Index>(makeTestIndex(
      "ensureSignalUpdateIsOnlyCalledEvery50msAndAtTheEnd", TestIndexConfig{}));
  QueryResultCache cache{};
  NamedResultCache namedCache{};
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  QueryExecutionContext context{
      index,
      &cache,
      makeAllocator(ad_utility::MemorySize::megabytes(100)),
      &namedCache,
      materializedViewsManager,
      executor(),
      [&](std::string) { ++updateCallCounter; }};
  auto operationPtr = std::make_shared<CustomGeneratorOperation>(
      &context, [](const IdTable& idTable) -> Result::Generator {
        std::this_thread::sleep_for(50ms);
        co_yield {idTable.clone(), makeLocalVocab()};
        // This one should not trigger because it's below the 50ms threshold.
        // The short sleeps leave plenty of slack for a loaded machine (e.g. a
        // CI runner), while `sleep_for` guarantees that the sum of the two
        // sleeps reaches the threshold.
        std::this_thread::sleep_for(10ms);
        co_yield {idTable.clone(), makeLocalVocab()};
        std::this_thread::sleep_for(40ms);
        co_yield {idTable.clone(), makeLocalVocab()};
        // This one should not trigger directly, but trigger because it's the
        // last one
        std::this_thread::sleep_for(10ms);
        co_yield {idTable.clone(), makeLocalVocab()};
      }(idTable));
  auto& operation = *operationPtr;

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};
  auto result =
      operation.runComputation(timer, ComputationMode::LAZY_IF_SUPPORTED);

  EXPECT_EQ(updateCallCounter, 1);

  expectAtEachStageOfGenerator(result.idTables(),
                               {
                                   [&]() { EXPECT_EQ(updateCallCounter, 2); },
                                   [&]() { EXPECT_EQ(updateCallCounter, 2); },
                                   [&]() { EXPECT_EQ(updateCallCounter, 3); },
                                   [&]() { EXPECT_EQ(updateCallCounter, 3); },
                               });

  EXPECT_EQ(updateCallCounter, 4);
}

// _____________________________________________________________________________
TEST(Operation, verifyTimeAfterLastChunkIsAddedToRuntimeInformation) {
  auto idTable = makeIdTableFromVector({{}});
  auto operationPtr = std::make_shared<CustomGeneratorOperation>(
      getQec(), [](const IdTable& idTable) -> Result::Generator {
        co_yield {idTable.clone(), makeLocalVocab()};
        // Work that is done after the last chunk, e.g. a filter that discards
        // the remaining input, has to be accounted for, too.
        std::this_thread::sleep_for(5ms);
      }(idTable));
  auto& operation = *operationPtr;

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};
  auto result =
      operation.runComputation(timer, ComputationMode::LAZY_IF_SUPPORTED);
  auto& rti = operation.runtimeInfo();
  auto totalTimeBefore = rti.totalTime_;

  for ([[maybe_unused]] auto& _ : result.idTables()) {
  }
  EXPECT_EQ(rti.status_, Status::lazilyMaterializedCompleted);
  // Only lower bounds, a high system load can only make the sleep longer.
  EXPECT_GE(rti.totalTime_, totalTimeBefore + 5ms);
  EXPECT_GE(rti.originalTotalTime_, totalTimeBefore + 5ms);
  EXPECT_GE(rti.originalOperationTime_, 5ms);
}

// _____________________________________________________________________________
TEST(Operation, ensureSignalUpdateIsCalledAtTheEndOfPartialConsumption) {
  uint32_t updateCallCounter = 0;
  auto idTable = makeIdTableFromVector({{}});
  auto index = std::make_shared<Index>(
      makeTestIndex("ensureSignalUpdateIsCalledAtTheEndOfPartialConsumption",
                    TestIndexConfig{}));
  QueryResultCache cache{};
  NamedResultCache namedCache{};
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  QueryExecutionContext context{
      index,
      &cache,
      makeAllocator(ad_utility::MemorySize::megabytes(100)),
      &namedCache,
      materializedViewsManager,
      executor(),
      [&](std::string) { ++updateCallCounter; }};
  auto operationPtr = std::make_shared<CustomGeneratorOperation>(
      &context, [](const IdTable& idTable) -> Result::Generator {
        co_yield {idTable.clone(), makeLocalVocab()};
        co_yield {idTable.clone(), makeLocalVocab()};
      }(idTable));
  auto& operation = *operationPtr;

  {
    ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};
    auto result =
        operation.runComputation(timer, ComputationMode::LAZY_IF_SUPPORTED);

    EXPECT_EQ(updateCallCounter, 1);
    auto idTables = result.idTables();
    // Only consume partially
    auto iterator = idTables.begin();
    ASSERT_NE(iterator, idTables.end());
    EXPECT_EQ(updateCallCounter, 1);
  }

  // Destructor of result should call this function
  EXPECT_EQ(updateCallCounter, 2);
}

// _____________________________________________________________________________
TEST(Operation, verifyLimitIsProperlyAppliedAndUpdatesRuntimeInfoCorrectly) {
  auto qec = getQec();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}, {9, 123}}));
  auto valuesForTestingPtr = std::make_shared<ValuesForTesting>(
      qec, std::move(idTablesVector),
      std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}});
  auto& valuesForTesting = *valuesForTestingPtr;

  valuesForTesting.applyLimitOffset({._limit = 1, ._offset = 1}, false);

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};

  auto result = valuesForTesting.runComputation(
      timer, ComputationMode::LAZY_IF_SUPPORTED);

  auto& rti = valuesForTesting.runtimeInfo();
  auto& childRti = *rti.children_.at(0);

  expectRtiHasDimensions(rti, 0, 0);
  expectRtiHasDimensions(childRti, 0, 0);

  expectAtEachStageOfGenerator(result.idTables(),
                               {[&]() {
                                  expectRtiHasDimensions(rti, 2, 0);
                                  expectRtiHasDimensions(childRti, 2, 1);
                                },
                                [&]() {
                                  expectRtiHasDimensions(rti, 2, 1);
                                  expectRtiHasDimensions(childRti, 2, 3);
                                }});

  expectRtiHasDimensions(rti, 2, 1);
  expectRtiHasDimensions(childRti, 2, 3);
}

namespace {
QueryCacheKey makeQueryCacheKey(std::string s) {
  return {std::move(s), 102394857};
}
}  // namespace

// _____________________________________________________________________________
TEST(Operation, ensureLazyOperationIsCachedIfSmallEnough) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}, {9, 123}}));
  ValuesForTesting valuesForTesting{
      qec, std::move(idTablesVector), {Variable{"?x"}, Variable{"?y"}}};

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};

  auto cacheValue = valuesForTesting.runComputationAndPrepareForCache(
      timer, ComputationMode::LAZY_IF_SUPPORTED, makeQueryCacheKey("test"),
      false, false);
  EXPECT_FALSE(
      qec->getQueryTreeCache().cacheContains(makeQueryCacheKey("test")));

  for ([[maybe_unused]] Result::IdTableVocabPair& _ :
       cacheValue.resultTable().idTables()) {
  }

  auto aggregatedValue =
      qec->getQueryTreeCache().getIfContained(makeQueryCacheKey("test"));
  ASSERT_TRUE(aggregatedValue.has_value());

  ASSERT_TRUE(aggregatedValue.value()._resultPointer);

  auto newRti = aggregatedValue.value()._resultPointer->runtimeInfo();
  auto& oldRti = valuesForTesting.runtimeInfo();

  EXPECT_EQ(newRti.descriptor_, oldRti.descriptor_);
  EXPECT_EQ(newRti.numCols_, oldRti.numCols_);
  EXPECT_EQ(newRti.numRows_, oldRti.numRows_);
  EXPECT_EQ(newRti.totalTime_, oldRti.totalTime_);
  EXPECT_EQ(newRti.originalTotalTime_, oldRti.originalTotalTime_);
  EXPECT_EQ(newRti.originalOperationTime_, oldRti.originalOperationTime_);
  EXPECT_EQ(newRti.status_, Status::fullyMaterializedCompleted);

  const auto& aggregatedResult =
      aggregatedValue.value()._resultPointer->resultTable();
  ASSERT_TRUE(aggregatedResult.isFullyMaterialized());

  const auto& idTable = aggregatedResult.idTableView();
  ASSERT_EQ(idTable.numColumns(), 2);
  ASSERT_EQ(idTable.numRows(), 3);

  EXPECT_EQ(idTable, makeIdTableFromVector({{3, 4}, {7, 8}, {9, 123}}));
}

// _____________________________________________________________________________
TEST(Operation, checkLazyOperationIsNotCachedIfTooLarge) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}, {9, 123}}));
  ValuesForTesting valuesForTesting{
      qec, std::move(idTablesVector), {Variable{"?x"}, Variable{"?y"}}};

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};

  std::optional<CacheValue> cacheValue = std::nullopt;
  {
    // Too small for storage, make sure to change back before consuming
    // generator to additionally assert sure it is not re-read on every
    // iteration.
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::cacheMaxSizeLazyResult_>(
            1_B);

    cacheValue = valuesForTesting.runComputationAndPrepareForCache(
        timer, ComputationMode::LAZY_IF_SUPPORTED, makeQueryCacheKey("test"),
        false, false);
    EXPECT_FALSE(
        qec->getQueryTreeCache().cacheContains(makeQueryCacheKey("test")));
  }

  for ([[maybe_unused]] Result::IdTableVocabPair& _ :
       cacheValue->resultTable().idTables()) {
  }

  EXPECT_FALSE(
      qec->getQueryTreeCache().cacheContains(makeQueryCacheKey("test")));
}

// _____________________________________________________________________________
TEST(Operation, checkLazyOperationIsNotCachedIfUnlikelyToFitInCache) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}, {9, 123}}));
  ValuesForTesting valuesForTesting{
      qec, std::move(idTablesVector), {Variable{"?x"}, Variable{"?y"}}, true};

  ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};

  auto cacheValue = valuesForTesting.runComputationAndPrepareForCache(
      timer, ComputationMode::LAZY_IF_SUPPORTED, makeQueryCacheKey("test"),
      false, false);
  EXPECT_FALSE(
      qec->getQueryTreeCache().cacheContains(makeQueryCacheKey("test")));

  for ([[maybe_unused]] Result::IdTableVocabPair& _ :
       cacheValue.resultTable().idTables()) {
  }

  EXPECT_FALSE(
      qec->getQueryTreeCache().cacheContains(makeQueryCacheKey("test")));
}

// _____________________________________________________________________________
TEST(Operation, checkMaxCacheSizeIsComputedCorrectly) {
  auto runTest = [](ad_utility::MemorySize cacheLimit,
                    ad_utility::MemorySize runtimeParameterLimit, bool isRoot,
                    ad_utility::MemorySize expectedSize,
                    ad_utility::source_location sourceLocation =
                        AD_CURRENT_SOURCE_LOC()) {
    auto loc = generateLocationTrace(sourceLocation);
    auto qec = getQec();
    qec->getQueryTreeCache().clearAll();
    std::vector<IdTable> idTablesVector{};
    idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
    ValuesForTesting valuesForTesting{
        qec, std::move(idTablesVector), {Variable{"?x"}, Variable{"?y"}}, true};

    ad_utility::MemorySize actualCacheSize;
    valuesForTesting.setCacheSizeStorage(&actualCacheSize);

    absl::Cleanup restoreOriginalSize{
        [qec, original = qec->getQueryTreeCache().getMaxSizeSingleEntry()]() {
          qec->getQueryTreeCache().setMaxSizeSingleEntry(original);
        }};
    qec->getQueryTreeCache().setMaxSizeSingleEntry(cacheLimit);

    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::cacheMaxSizeLazyResult_>(
            runtimeParameterLimit);

    ad_utility::Timer timer{ad_utility::Timer::InitialStatus::Started};

    auto cacheValue = valuesForTesting.runComputationAndPrepareForCache(
        timer, ComputationMode::LAZY_IF_SUPPORTED, makeQueryCacheKey("test"),
        false, isRoot);

    EXPECT_EQ(actualCacheSize, expectedSize);
  };

  runTest(10_B, 10_B, true, 10_B);
  runTest(10_B, 10_B, false, 10_B);
  runTest(10_B, 1_B, false, 1_B);
  runTest(1_B, 10_B, false, 1_B);
  runTest(10_B, 1_B, true, 10_B);
  runTest(1_B, 10_B, true, 1_B);
}

// _____________________________________________________________________________
TEST(OperationTest, disableCachingForOperation) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}, {9, 123}}));
  ValuesForTesting valuesForTesting{
      qec, std::move(idTablesVector), {Variable{"?x"}, Variable{"?y"}}, true};

  QueryCacheKey cacheKey{std::string{valuesForTesting.getCacheKey()},
                         qec->locatedTriplesState().index_};

  // By default, the result of `valuesForTesting` is cached because it is
  // sufficiently small, no matter if it was computed lazily or fully
  // materialized.
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
  valuesForTesting.getResult(true);
  EXPECT_TRUE(qec->getQueryTreeCache().cacheContains(cacheKey));
  qec->getQueryTreeCache().clearAll();
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
  valuesForTesting.getResult(false);
  EXPECT_TRUE(qec->getQueryTreeCache().cacheContains(cacheKey));

  // We now disable caching for the `valuesForTesting`. Then the result is never
  // cached, no matter if it is computed lazily or fully materialized.
  valuesForTesting.disableStoringInCache();
  qec->getQueryTreeCache().clearAll();

  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
  valuesForTesting.getResult(true);
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
  qec->getQueryTreeCache().clearAll();
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
  valuesForTesting.getResult(false);
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
}

// _____________________________________________________________________________
TEST(OperationTest, disableCachingGlobally) {
  auto qecPtr = getQec();
  auto qecCopy = *qecPtr;
  qecCopy.setDisableCachingOnlyForTesting(true);
  auto* qec = &qecCopy;
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTablesVector{};
  idTablesVector.push_back(makeIdTableFromVector({{3, 4}}));
  idTablesVector.push_back(makeIdTableFromVector({{7, 8}, {9, 123}}));
  ValuesForTesting valuesForTesting{
      qec, std::move(idTablesVector), {Variable{"?x"}, Variable{"?y"}}, true};

  EXPECT_THAT(valuesForTesting.getCacheKey(), ::testing::IsEmpty());

  QueryCacheKey cacheKey{std::string{valuesForTesting.getCacheKey()},
                         qec->locatedTriplesState().index_};

  // Initially not contained in the cache (because we cleared the cache).
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));
  valuesForTesting.getResult(true);
  // Still not stored in the cache, because caching was disabled.
  EXPECT_FALSE(qec->getQueryTreeCache().cacheContains(cacheKey));

  // ONLY_IF_CACHED returns nullptr when caching is disabled.
  EXPECT_EQ(valuesForTesting.getResult(false, ComputationMode::ONLY_IF_CACHED),
            nullptr);
}

// _____________________________________________________________________________
TEST(OperationTest, isDeterministicAlwaysTrueOperations) {
  using namespace ad_utility::testing;
  auto* qec = getQec();

  ValuesForTesting values{qec, IdTable{1, qec->getAllocator()},
                          std::vector<std::optional<Variable>>{Variable{"?x"}}};
  EXPECT_TRUE(values.isDeterministic());

  NeutralElementOperation neutral{qec};
  EXPECT_TRUE(neutral.isDeterministic());

  SparqlTripleSimple scanTriple{Variable{"?s"}, Variable{"?p"}, Variable{"?o"}};
  IndexScan scan{qec, Permutation::Enum::POS, scanTriple};
  EXPECT_TRUE(scan.isDeterministic());
}

// _____________________________________________________________________________
TEST(OperationTest, isDeterministicPropagatesFromChildren) {
  using namespace ad_utility::testing;
  using namespace sparqlExpression;
  auto* qec = getQec();

  // A BIND(RAND()) node is non-deterministic.
  auto randBindTree = ad_utility::makeExecutionTree<Bind>(
      qec,
      ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, IdTable{1, qec->getAllocator()},
          std::vector<std::optional<Variable>>{Variable{"?x"}}),
      parsedQuery::Bind{
          SparqlExpressionPimpl{std::make_unique<RandomExpression>(), "RAND()"},
          Variable{"?r"}});

  EXPECT_FALSE(randBindTree->getRootOperation()->isDeterministic());

  // Wrapping it in a Sort still yields non-deterministic.
  auto sortedTree =
      ad_utility::makeExecutionTree<Sort>(qec, randBindTree, colIndices({}));
  EXPECT_FALSE(sortedTree->getRootOperation()->isDeterministic());
}

// _____________________________________________________________________________
TEST(OperationTest, isDeterministicOfNestedJoins) {
  using namespace ad_utility::testing;
  auto* qec = getQec();
  Variable x{"?x"};

  std::vector<std::shared_ptr<const ValuesForTestingCountingDeterminismChecks>>
      leaves;
  auto makeLeaf = [&]() {
    auto leaf = ad_utility::makeExecutionTree<
        ValuesForTestingCountingDeterminismChecks>(
        qec, makeIdTableFromVector({{1, 2}}),
        std::vector<std::optional<Variable>>{
            x, Variable{absl::StrCat("?o", leaves.size())}},
        false, std::vector<ColumnIndex>{0});
    leaves.push_back(std::dynamic_pointer_cast<
                     const ValuesForTestingCountingDeterminismChecks>(
        leaf->getRootOperation()));
    AD_CORRECTNESS_CHECK(leaves.back() != nullptr);
    return leaf;
  };

  // Each leaf of a left-deep chain of nested joins must be visited exactly
  // once. Previously, `Join::isDeterministicImpl()` recursed into the subtree
  // in addition to `Operation::isDeterministic()`, which made this exponential
  // in the nesting depth, see
  // https://github.com/ad-freiburg/qlever/issues/3557.
  auto tree = makeLeaf();
  for (size_t i = 0; i < 40; ++i) {
    auto leftCol = tree->getVariableColumn(x);
    tree = ad_utility::makeExecutionTree<Join>(qec, std::move(tree), makeLeaf(),
                                               leftCol, 0);
  }
  EXPECT_TRUE(tree->getRootOperation()->isDeterministic());
  for (const auto& leaf : leaves) {
    EXPECT_EQ(leaf->numDeterminismChecks(), 1);
  }
}

// _____________________________________________________________________________
TEST(Operation, isDistinctByRecognizesLimitOne) {
  using Vars = std::vector<std::optional<Variable>>;
  using SC = std::vector<ColumnIndex>;
  auto* qec = getQec();

  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}, {0, 1}}),
      Vars{Variable{"?x"}, Variable{"?y"}});

  // Without a limit, `ValuesForTesting` is not known to be distinct.
  EXPECT_FALSE(values->getRootOperation()->isDistinctBy(SC{0}));

  // A limit greater than one doesn't help, as the result may still contain
  // duplicates.
  values->applyLimitOffset(LimitOffsetClause{._limit = 2}, false);
  EXPECT_FALSE(values->getRootOperation()->isDistinctBy(SC{0}));

  // With `LIMIT 1` the result has at most one row, so it is trivially distinct
  // wrt any set of columns.
  values->applyLimitOffset(LimitOffsetClause{._limit = 1}, false);
  EXPECT_TRUE(values->getRootOperation()->isDistinctBy(SC{0}));
  EXPECT_TRUE(values->getRootOperation()->isDistinctBy(SC{}));
}

// _____________________________________________________________________________
TEST(Operation, makeDistinctTreeDefaultRequiresNotAlreadyDistinct) {
  using TC = TripleComponent;
  using SC = std::vector<ColumnIndex>;
  auto* qec = getQec();

  // `IndexScan` overrides `isDistinctByImpl` but uses the default
  // `makeDistinctTree` (which returns `nullopt`). The default implementation
  // asserts that it is only called on operations that are not already distinct.
  auto scan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{TC{Variable{"?s"}}, TC{Variable{"?p"}},
                         TC{Variable{"?o"}}});
  const auto& scanOp = *scan->getRootOperation();

  ASSERT_TRUE(scanOp.isDistinctBy(SC{0, 1, 2}));
  EXPECT_THROW(scanOp.makeDistinctTree(SC{0, 1, 2}), ad_utility::Exception);

  ASSERT_FALSE(scanOp.isDistinctBy(SC{0}));
  EXPECT_EQ(scanOp.makeDistinctTree(SC{0}), std::nullopt);
}

// Test that the cache keys of operations and the cache key stored in a
// `QueryExecutionTree` are allocated with the allocator of the query and thus
// count toward its memory limit.
TEST(Operation, cacheKeysRespectMemoryLimit) {
  auto qec = getQec();
  auto op = std::make_shared<ValuesForTesting>(
      qec, makeIdTableFromVector({{1}}),
      std::vector<std::optional<Variable>>{Variable{"?x"}});

  QueryExecutionTree tree{qec, op};
  const auto& allocator = qec->getAllocator();
  EXPECT_EQ(tree.getCacheKey().get_allocator(), allocator);
  EXPECT_EQ(op->getCacheKey().get_allocator(), allocator);

  // Use up all the memory that is left.
  std::vector<Id, ad_utility::AllocatorWithLimit<Id>> blocker(
      allocator.amountMemoryLeft().getBytes() / sizeof(Id), allocator);
  EXPECT_THROW(op->getCacheKey(),
               ad_utility::detail::AllocationExceedsLimitException);
  EXPECT_THROW((QueryExecutionTree{qec, op}),
               ad_utility::detail::AllocationExceedsLimitException);
}
