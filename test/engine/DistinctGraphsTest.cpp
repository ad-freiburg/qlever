// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Mete Tolga Gonultas <mg885@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "../util/IndexTestHelpers.h"
#include "../util/OperationTestHelpers.h"
#include "../util/VariableToColumnMapTestHelpers.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/ActiveGraphsValues.h"
#include "engine/operation/DistinctGraphs.h"
#include "global/Constants.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/TripleComponentConversions.h"
#include "rdfTypes/Variable.h"

namespace {

using ad_utility::testing::TestIndexConfig;

// Create a `DistinctGraphs` operation for the graph variable `?g` on a test
// index built from `config`. Without an argument, the default test index is
// used and the default graph is not part of the result. The
// `QueryExecutionContext` and the `Index` of the operation remain accessible
// via `getExecutionContext()` and `getIndex()`.
DistinctGraphs makeDistinctGraphs(TestIndexConfig config = TestIndexConfig{},
                                  bool includeDefaultGraph = false) {
  return DistinctGraphs{ad_utility::testing::getQec(std::move(config)),
                        Variable{"?g"}, includeDefaultGraph};
}

// Same as `makeDistinctGraphs`, but the index is built from NQuad input, which
// is required for an index that actually contains named graphs.
DistinctGraphs makeDistinctGraphsFromQuads(std::string nquads) {
  TestIndexConfig config{std::move(nquads)};
  config.indexType = qlever::Filetype::NQuad;
  return makeDistinctGraphs(std::move(config));
}

using Graphs = qlever::index::GraphFilter<TripleComponent>;
}  // namespace

// _____________________________________________________________________________
TEST(DistinctGraphs, getChildren) {
  auto dg = makeDistinctGraphs();

  EXPECT_THAT(dg.getChildren(), ::testing::IsEmpty());
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getDescriptor) {
  auto dg = makeDistinctGraphs();

  EXPECT_EQ(dg.getDescriptor(), "Distinct Graphs");
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getResultWidth) {
  auto dg = makeDistinctGraphs();

  EXPECT_EQ(dg.getResultWidth(), 1);
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getMultiplicity) {
  auto dg = makeDistinctGraphs();

  EXPECT_EQ(dg.getMultiplicity(0), 1.0f);
}

// _____________________________________________________________________________
TEST(DistinctGraphs, knownEmptyResult) {
  auto dg = makeDistinctGraphs();

  EXPECT_FALSE(dg.knownEmptyResult());
}

// _____________________________________________________________________________
TEST(DistinctGraphs, isDeterministic) {
  auto dg = makeDistinctGraphs();

  EXPECT_TRUE(dg.isDeterministic());
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getCostEstimate) {
  // The cost estimate is the number of blocks of the PSO permutation (two
  // for this input with the block size of the test index).
  {
    auto dg = makeDistinctGraphs(
        TestIndexConfig{"<a> <p1> <b> . <a> <p2> <c> . <b> <p1> <c> ."});

    EXPECT_EQ(dg.getCostEstimate(), 2u);
  }
  {
    auto dg = makeDistinctGraphs(TestIndexConfig{""});

    EXPECT_EQ(dg.getCostEstimate(), 0u);
  }
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getSizeEstimateComputed) {
  absl::Cleanup resetEstimate{
      &DistinctGraphs::resetNumOfDistinctGraphsForTesting};
  auto dg = makeDistinctGraphsFromQuads(
      "<a> <p> <b> <g1> . <c> <p> <d> <g2> . <e> <p> <f> <g3> .");

  dg.getResult();
  EXPECT_EQ(dg.getSizeEstimate(), 3u);
}

// Test that the size estimate, which is shared by all instances, can be reset
// to its initial value.
TEST(DistinctGraphs, resetNumOfDistinctGraphsForTesting) {
  absl::Cleanup resetEstimate{
      &DistinctGraphs::resetNumOfDistinctGraphsForTesting};
  auto dg = makeDistinctGraphsFromQuads(
      "<a> <p> <b> <g1> . <c> <p> <d> <g2> . <e> <p> <f> <g3> .");
  // Compute the result directly, because a cached result doesn't change the
  // estimate.
  dg.computeResultOnlyForTesting();
  ASSERT_EQ(dg.getSizeEstimate(), 3u);

  DistinctGraphs::resetNumOfDistinctGraphsForTesting();
  EXPECT_EQ(dg.getSizeEstimate(), MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA);
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getCacheKey) {
  EXPECT_EQ(makeDistinctGraphs().getCacheKey(),
            "DistinctGraphs includeDefaultGraph=false");
  EXPECT_EQ(makeDistinctGraphs(TestIndexConfig{}, true).getCacheKey(),
            "DistinctGraphs includeDefaultGraph=true");
}

// _____________________________________________________________________________
TEST(DistinctGraphs, getResultSortedOn) {
  auto dg = makeDistinctGraphs();

  EXPECT_THAT(dg.getResultSortedOn(), ::testing::IsEmpty());
}

// _____________________________________________________________________________
TEST(DistinctGraphs, isDistinctBy) {
  auto dg = makeDistinctGraphs();

  EXPECT_TRUE(dg.isDistinctBy(std::vector<ColumnIndex>{0}));
  EXPECT_FALSE(dg.isDistinctBy({}));
}

// _____________________________________________________________________________
TEST(DistinctGraphs, clone) {
  auto dg = makeDistinctGraphs();

  auto clone = dg.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(dg, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), dg.getDescriptor());
}

// _____________________________________________________________________________
TEST(DistinctGraphs, computeVariableToColumnMap) {
  auto dg = makeDistinctGraphs();

  auto expected =
      makeVariableToColumnMap({{Variable{"?g"}, makeAlwaysDefinedColumn(0)}});
  EXPECT_EQ(dg.getExternallyVisibleVariableColumns(), expected);
}

// _____________________________________________________________________________
TEST(DistinctGraphs, computeResultExcludesDefaultGraphByDefault) {
  absl::Cleanup resetEstimate{
      &DistinctGraphs::resetNumOfDistinctGraphsForTesting};
  auto dg =
      makeDistinctGraphs(TestIndexConfig{"<a> <p1> <b> . <a> <p2> <c> ."});

  auto result = dg.getResult();
  ASSERT_TRUE(result->isFullyMaterialized());
  EXPECT_EQ(result->idTableView().size(), 0u);
}

// _____________________________________________________________________________
TEST(DistinctGraphs, computeResultReturnsDistinctGraphIds) {
  absl::Cleanup resetEstimate{
      &DistinctGraphs::resetNumOfDistinctGraphsForTesting};
  auto dg = makeDistinctGraphsFromQuads(
      "<a> <p> <b> <g1> . <a> <p> <c> <g2> . <b> <p> <c> <g1> .");
  auto getId = ad_utility::testing::makeGetId(dg.getIndex());

  auto result = dg.getResult();
  ASSERT_TRUE(result->isFullyMaterialized());

  auto column = result->idTableView().getColumn(0);
  EXPECT_THAT(std::vector<Id>(column.begin(), column.end()),
              ::testing::UnorderedElementsAre(getId("<g1>"), getId("<g2>")));
}

// _____________________________________________________________________________
TEST(DistinctGraphs, computeResultIncludesDefaultGraphIfRequested) {
  absl::Cleanup resetEstimate{
      &DistinctGraphs::resetNumOfDistinctGraphsForTesting};
  auto dg = makeDistinctGraphs(TestIndexConfig{"<x> <p> <y> ."}, true);

  auto result = dg.getResult();
  ASSERT_TRUE(result->isFullyMaterialized());

  auto defaultGraphId = toValueId(
      TripleComponent{
          ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI)},
      dg.getIndex().getImpl());
  auto column = result->idTableView().getColumn(0);
  EXPECT_THAT(std::vector<Id>(column.begin(), column.end()),
              ::testing::ElementsAre(defaultGraphId.value()));
}

// _____________________________________________________________________________
TEST(DistinctGraphs, columnContainsOnlyActiveGraphs) {
  auto dg1 = makeDistinctGraphs({}, false);

  // The result consists of exactly the graphs of the index, so the column is
  // always guaranteed.
  EXPECT_TRUE(dg1.columnContainsOnlyActiveGraphs(Variable{"?g"}));
  EXPECT_THROW(dg1.columnContainsOnlyActiveGraphs(Variable{"?notValid"}),
               ad_utility::Exception);

  auto dg2 = makeDistinctGraphs({}, true);
  // The column is still guaranteed even if the default graph is included.
  EXPECT_TRUE(dg2.columnContainsOnlyActiveGraphs(Variable{"?g"}));
}

// _____________________________________________________________________________
TEST(DistinctGraphs, makeAllGraphsUsesDistinctGraphsIfGraphsAreUnrestricted) {
  auto* qec = ad_utility::testing::getQec();
  auto tree = DistinctGraphs::makeAllGraphs(qec, Variable{"?g"}, Graphs::All());

  auto* distinctGraphs =
      dynamic_cast<DistinctGraphs*>(tree->getRootOperation().get());
  ASSERT_TRUE(distinctGraphs != nullptr);
  // `All()` allows the default graph, so it is part of the result.
  EXPECT_EQ(distinctGraphs->getCacheKey(),
            "DistinctGraphs includeDefaultGraph=true");
  EXPECT_THAT(tree->getVariableColumns(),
              ::testing::ElementsAre(
                  ::testing::Pair(Variable{"?g"}, makeAlwaysDefinedColumn(0))));
}

// _____________________________________________________________________________
TEST(DistinctGraphs, makeAllGraphsExcludesTheBlacklistedDefaultGraph) {
  auto* qec = ad_utility::testing::getQec();
  auto tree = DistinctGraphs::makeAllGraphs(
      qec, Variable{"?g"},
      Graphs::Blacklist(TripleComponent{
          ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI)}));

  auto* distinctGraphs =
      dynamic_cast<DistinctGraphs*>(tree->getRootOperation().get());
  ASSERT_TRUE(distinctGraphs != nullptr);
  EXPECT_EQ(distinctGraphs->getCacheKey(),
            "DistinctGraphs includeDefaultGraph=false");
}

// _____________________________________________________________________________
TEST(DistinctGraphs, makeAllGraphsUsesValuesForAWhitelist) {
  auto* qec = ad_utility::testing::getQec();
  auto var = Variable{"?g"};
  auto tree = DistinctGraphs::makeAllGraphs(
      qec, var,
      Graphs::Whitelist(
          {TripleComponent{TripleComponent::Iri::fromIriref("<g2>")},
           TripleComponent{TripleComponent::Iri::fromIriref("<g1>")}}));

  // The values are exactly the whitelisted graphs, so the result is an
  // `ActiveGraphsValues`, which guarantees that `?g` only contains active
  // graphs.
  auto* activeGraphsValues =
      dynamic_cast<ActiveGraphsValues*>(tree->getRootOperation().get());
  ASSERT_TRUE(activeGraphsValues != nullptr);
  EXPECT_TRUE(activeGraphsValues->columnContainsOnlyActiveGraphs(var));

  // A whitelisted graph is part of the dataset even if it contains no triple,
  // so the graphs are not looked up in the index. The order of the hash set is
  // unspecified, so the values are sorted to keep the cache key deterministic.
  EXPECT_EQ(tree->getCacheKey(), "VALUES (?g) { (<g1>) (<g2>) }");
}

// Test that with only PSO and POS, the distinct graphs are the same as with
// all permutations.
TEST(DistinctGraphs, onlyPsoAndPos) {
  absl::Cleanup resetEstimate{
      &DistinctGraphs::resetNumOfDistinctGraphsForTesting};
  TestIndexConfig config{
      "<a> <p> <b> <g1> . <a> <p> <c> <g2> . <b> <q> <c> <g1> . "
      "<c> <q> <c> ."};
  config.indexType = qlever::Filetype::NQuad;
  for (bool includeDefaultGraph : {false, true}) {
    auto rows = ad_utility::testing::expectSameResultWithOnlyPsoAndPos(
        config, [includeDefaultGraph](QueryExecutionContext* qec) {
          return std::make_shared<DistinctGraphs>(qec, Variable{"?g"},
                                                  includeDefaultGraph);
        });
    EXPECT_EQ(rows.size(), includeDefaultGraph ? 3u : 2u);
  }
}
