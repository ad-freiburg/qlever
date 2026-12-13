// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/OperationTestHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/GraphFilterJoin.h"
#include "engine/operation/IndexScan.h"
#include "global/Constants.h"

namespace {
using ad_utility::makeExecutionTree;
using ad_utility::testing::TestIndexConfig;
using TC = TripleComponent;
using Graphs = IndexScan::Graphs;

// A `QueryExecutionContext` for an index with the predicate `<p>` in the
// graphs `<g1>`, `<g2>`, `<g3>`, where the triple `<s1> <p> <o1>` is in two
// of them. The predicate `<in>` selects the graphs `<g1>` and `<g3>`.
QueryExecutionContext* getQecWithGraphs() {
  TestIndexConfig config{
      "<s1> <p> <o1> <g1> . <s1> <p> <o1> <g2> . <s2> <p> <o2> <g2> . "
      "<s3> <p> <o3> <g3> . <g1> <in> <m> <meta> . <g3> <in> <m> <meta> ."};
  config.indexType = qlever::Filetype::NQuad;
  return ad_utility::testing::getQec(std::move(config));
}

// The scan `?s <p> ?o` with the graph variable `?g`, restricted to
// `graphsToFilter`.
std::shared_ptr<QueryExecutionTree> makeScan(
    QueryExecutionContext* qec, Graphs graphsToFilter = Graphs::All()) {
  return makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{
          TC{Variable{"?s"}},
          TC{TC::Iri::fromIriref("<p>")},
          TC{Variable{"?o"}},
          {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, Variable{"?g"}}}},
      std::move(graphsToFilter));
}

// The scan `?g <in> <m>`, which yields the graphs `<g1>` and `<g3>`.
std::shared_ptr<QueryExecutionTree> makeGraphs(QueryExecutionContext* qec) {
  return makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::POS,
      SparqlTripleSimple{TC{Variable{"?g"}}, TC{TC::Iri::fromIriref("<in>")},
                         TC{TC::Iri::fromIriref("<m>")}});
}

// The rows of the result of `join`, materialized or from the lazy tables.
IdTable getRows(GraphFilterJoin& join, bool requestLaziness) {
  auto result = join.computeResultOnlyForTesting(requestLaziness);
  if (result.isFullyMaterialized()) {
    return result.cloneIdTable();
  }
  IdTable rows{join.getResultWidth(), ad_utility::testing::makeAllocator()};
  for (auto& [idTable, localVocab] : result.idTables()) {
    rows.insertAtEnd(idTable);
  }
  return rows;
}
}  // namespace

// Test that the result consists of the rows of the scan with a graph from the
// other subtree, in the order of the scan.
TEST(GraphFilterJoin, computeResult) {
  auto* qec = getQecWithGraphs();
  auto id = ad_utility::testing::makeGetId(qec->getIndex());
  auto expected = makeIdTableFromVector({{id("<s1>"), id("<o1>"), id("<g1>")},
                                         {id("<s3>"), id("<o3>"), id("<g3>")}});

  // Fully materialized and lazy.
  for (bool requestLaziness : {false, true}) {
    GraphFilterJoin join{qec, makeScan(qec), 2, makeGraphs(qec)};
    EXPECT_EQ(getRows(join, requestLaziness), expected);
  }
}

// Test that the result is also correct when the result of the unrestricted
// scan is in the cache (the restricted scan has the same cache key).
TEST(GraphFilterJoin, unrestrictedScanInCache) {
  auto* qec = getQecWithGraphs();
  auto id = ad_utility::testing::makeGetId(qec->getIndex());

  // The unrestricted scan has four rows and is now cached.
  qec->clearCacheUnpinnedOnly();
  EXPECT_EQ(makeScan(qec)->getResult()->idTableView().numRows(), 4);

  // The join yields the two rows with a graph from the other subtree.
  GraphFilterJoin join{qec, makeScan(qec), 2, makeGraphs(qec)};
  EXPECT_EQ(getRows(join, false),
            makeIdTableFromVector({{id("<s1>"), id("<o1>"), id("<g1>")},
                                   {id("<s3>"), id("<o3>"), id("<g3>")}}));
}

// Test that a scan that is already restricted to certain graphs yields only
// those of the graphs from the other subtree that it allows.
TEST(GraphFilterJoin, scanWithGraphFilter) {
  auto* qec = getQecWithGraphs();
  auto id = ad_utility::testing::makeGetId(qec->getIndex());
  auto iri = [](std::string_view s) { return TC{TC::Iri::fromIriref(s)}; };

  // The scan allows `<g2>` and `<g3>`, the other subtree `<g1>` and `<g3>`.
  GraphFilterJoin join{
      qec, makeScan(qec, Graphs::Whitelist({iri("<g2>"), iri("<g3>")})), 2,
      makeGraphs(qec)};
  EXPECT_EQ(getRows(join, false),
            makeIdTableFromVector({{id("<s3>"), id("<o3>"), id("<g3>")}}));

  // The scan allows all graphs except `<g1>`.
  GraphFilterJoin join2{qec, makeScan(qec, Graphs::Blacklist(iri("<g1>"))), 2,
                        makeGraphs(qec)};
  EXPECT_EQ(getRows(join2, false),
            makeIdTableFromVector({{id("<s3>"), id("<o3>"), id("<g3>")}}));
}

// Test that the join is only applicable to a scan with its graph variable in
// the given column and to a single column of distinct and defined graphs.
TEST(GraphFilterJoin, isApplicable) {
  auto* qec = getQecWithGraphs();
  auto scan = makeScan(qec);
  auto graphs = makeGraphs(qec);

  // The graph variable `?g` of the scan is in column 2.
  EXPECT_TRUE(GraphFilterJoin::isApplicable(*scan, 2, *graphs));
  EXPECT_FALSE(GraphFilterJoin::isApplicable(*scan, 0, *graphs));

  // A scan without graph variable cannot be restricted.
  EXPECT_FALSE(GraphFilterJoin::isApplicable(*graphs, 0, *graphs));

  // Three columns, and a single column that is not known to be distinct.
  auto values = makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{1}, {1}}),
      std::vector<std::optional<Variable>>{Variable{"?g"}});
  EXPECT_FALSE(GraphFilterJoin::isApplicable(*scan, 2, *scan));
  EXPECT_FALSE(GraphFilterJoin::isApplicable(*scan, 2, *values));
  AD_EXPECT_THROW_WITH_MESSAGE(GraphFilterJoin(qec, scan, 0, graphs),
                               ::testing::HasSubstr("isApplicable"));
}

// Test that columns, sort order and estimates are those of the scan.
TEST(GraphFilterJoin, columnsAndEstimates) {
  auto* qec = getQecWithGraphs();
  auto scan = makeScan(qec);
  auto graphs = makeGraphs(qec);
  GraphFilterJoin join{qec, scan, 2, graphs};

  // Columns, variables, and sort order.
  EXPECT_EQ(join.getResultWidth(), 3);
  EXPECT_EQ(join.getExternallyVisibleVariableColumns(),
            scan->getVariableColumns());
  EXPECT_EQ(join.getResultSortedOn(), scan->resultSortedOn());
  EXPECT_THAT(join.getChildren(),
              ::testing::ElementsAre(scan.get(), graphs.get()));
  EXPECT_EQ(join.getDescriptor(), "GraphFilterJoin on ?g");

  // The size of the scan is an upper bound for the size of the result.
  EXPECT_EQ(join.getSizeEstimate(), scan->getSizeEstimate());
  EXPECT_GT(join.getCostEstimate(), scan->getCostEstimate());
  EXPECT_EQ(join.getMultiplicity(0), scan->getMultiplicity(0));
  EXPECT_FALSE(join.knownEmptyResult());
}

// Test that the cache key depends on both subtrees, and that a clone is an
// independent copy.
TEST(GraphFilterJoin, cacheKeyAndClone) {
  auto* qec = getQecWithGraphs();
  auto iri = [](std::string_view s) { return TC{TC::Iri::fromIriref(s)}; };
  GraphFilterJoin join{qec, makeScan(qec), 2, makeGraphs(qec)};
  GraphFilterJoin join2{qec, makeScan(qec, Graphs::Blacklist(iri("<g1>"))), 2,
                        makeGraphs(qec)};

  EXPECT_NE(join.getCacheKey(), join2.getCacheKey());
  EXPECT_THAT(join.getCacheKey(),
              ::testing::HasSubstr(makeGraphs(qec)->getCacheKey()));
  auto clone = join.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(join, IsDeepCopy(*clone));
}
