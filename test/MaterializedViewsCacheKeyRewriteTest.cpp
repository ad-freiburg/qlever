// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/functional/bind_front.h>
#include <gmock/gmock.h>

#include "./MaterializedViewsTestHelpers.h"
#include "./QueryPlannerTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "engine/QueryPlanner.h"
#include "engine/operation/Sort.h"

namespace {

using namespace materializedViewsTestHelpers;
using namespace ad_utility::testing;
using V = Variable;

}  // namespace

// _____________________________________________________________________________
TEST_F(MaterializedViewsCacheKeyRewriteTest, CacheKeyRewrite) {
  auto prepareView = [this](const auto& name, const auto& query,
                            size_t expectedRows, const auto& qpMatcher,
                            source_location sourceLocation =
                                AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(sourceLocation);
    EXPECT_EQ(getQueryResultAsIdTable(query).numRows(), expectedRows);
    qlv().writeMaterializedView(name, query);
    // The view is always detected if the user query is exactly the view query.
    qpExpect<false>(qlv(), query, qpMatcher);
  };

  // Neither a star nor a chain.
  const std::string writeQuery1 = R"(
    SELECT ?s ?m ?o1 ?o2 {
      ?s <p1> ?o1 .
      ?s <p3> ?m .
      ?m <p2> ?o2 .
    }
  )";
  prepareView("testView1", writeQuery1, 2,
              viewScan("testView1", "?s", "?m", "?o1", 4, {{3, V{"?o2"}}}));

  // User query is the view query only with an edge reversed.
  qpExpect<false>(qlv(), R"(
      SELECT * {
        ?s <p1> ?o1 .
        ?s <p3> ?m .
        ?o2 ^<p2> ?m .
      }
    )",
                  viewScan("testView1", "?s", "?m", "?o1", 4, {{3, V{"?o2"}}}));

  // User query is the view query only with a property path instead of a manual
  // join.
  qpExpect<false>(qlv(), R"(
      SELECT * {
        ?s <p1> ?o1 .
        ?s <p3>/<p2> ?o2 .
      }
    )",
                  viewScan("testView1", "?s", "?_QLever_internal_variable_qp_0",
                           "?o1", 4, {{3, V{"?o2"}}}));

  // User query contains an additional filter.
  qpExpect<false>(
      qlv(), R"(
      SELECT * {
        ?s <p1> ?o1 .
        ?s <p3>/<p2> ?o2 .
        FILTER (?o2 > 5)
      }
    )",
      h::Filter("?o2 > 5",
                viewScan("testView1", "?s", "?_QLever_internal_variable_qp_0",
                         "?o1", 4, {{3, V{"?o2"}}})));

  // User query contains an additional join.
  qpExpect<false>(qlv(), R"(
      SELECT * {
        ?s <p1> ?o1 .
        ?s <p3> ?m1 .
        ?m2 <p4> ?o2 .
        ?m1 <p2> ?m2 .
      }
    )",
                  h::Join(h::Sort(viewScan("testView1", "?s", "?m1", "?o1", 4,
                                           {{3, V{"?m2"}}})),
                          h::IndexScanFromStrings("?m2", "<p4>", "?o2")));

  // User query contains an additional `OPTIONAL`.
  const std::string optionalQuery = R"(
      SELECT ?s ?o1 ?m1 ?m2 ?o2 {
        ?s <p1> ?o1 .
        ?s <p3> ?m1 .
        ?m1 <p2> ?m2 .
        OPTIONAL { ?m2 <p4> ?o2 }
      }
    )";
  qpExpect<false>(
      qlv(), optionalQuery,
      h::OptionalJoin(h::Sort(viewScan("testView1", "?s", "?m1", "?o1", 4,
                                       {{3, V{"?m2"}}})),
                      h::IndexScanFromStrings("?m2", "<p4>", "?o2")));

  // Filter in write query.
  qlv().unloadMaterializedView("testView1");
  const std::string writeQuery2 = R"(
    SELECT ?s ?m ?o1 ?o2 {
      ?s <p1> ?o1 .
      ?s <p3> ?m .
      ?m <p2> ?o2 .
      FILTER (?o2 < 6)
    }
  )";
  prepareView("testView2", writeQuery2, 1,
              viewScan("testView2", "?s", "?m", "?o1", 4, {{3, V{"?o2"}}}));

  // Filter in write query and an additional filter in the user query.
  qpExpect<false>(qlv(), R"(
        SELECT ?s ?m ?o1 ?o2 {
          ?s <p1> ?o1 .
          ?s <p3> ?m .
          ?m <p2> ?o2 .
          FILTER (?o2 < 6)
          FILTER (?m != <s1>)
        }
      )",
                  h::Filter("?m != <s1>", viewScan("testView2", "?s", "?m",
                                                   "?o1", 4, {{3, V{"?o2"}}})));

  // Optional in write query.
  qlv().unloadMaterializedView("testView2");
  prepareView("testView3", optionalQuery, 2,
              viewScan("testView3", "?s", "?o1", "?m1", 5,
                       {{3, V{"?m2"}}, {4, V{"?o2"}}}));

  // Write query containing a `BIND`.
  const std::string bindQuery = R"(
    SELECT ?s ?m ?o1 ?o2 ?b {
      ?s <p1> ?o1 .
      ?s <p3> ?m .
      ?m <p2> ?o2 .
      BIND (5 * ?o2 AS ?b)
    }
  )";
  qlv().unloadMaterializedView("testView3");
  prepareView("testView4", bindQuery, 2,
              viewScan("testView4", "?s", "?m", "?o1", 5,
                       {{3, V{"?o2"}}, {4, V{"?b"}}}));

  // User query is the same as the write query but the `BIND` is omitted.
  qpExpect<false>(qlv(), writeQuery1,
                  viewScan("testView4", "?s", "?m", "?o1", 4, {{3, V{"?o2"}}}));

  // User query is the same as the write query but it contains an additional
  // `BIND`.
  qpExpect<false>(qlv(), R"(
      SELECT * {
        ?s <p1> ?o1 .
        ?s <p3> ?m .
        ?m <p2> ?o2 .
        BIND (5 * ?o2 AS ?b1)
        BIND (?o2 + 2 AS ?b2)
      }
    )",
                  h::Bind(viewScan("testView4", "?s", "?m", "?o1", 5,
                                   {{3, V{"?o2"}}, {4, V{"?b1"}}}),
                          "?o2 + 2", V{"?b2"}));
}

// Test that a query tree is only replaced by a scan of a materialized view if
// both its cache key and its sort order are equal to those of the view's query
// tree. In particular, a `Sort`, which has the same cache key as its child, is
// not replaced, because the scan of the view is sorted differently.
TEST_F(MaterializedViewsCacheKeyRewriteTest, SortOrderMustMatch) {
  const std::string query = R"(
    SELECT ?s ?m ?o1 ?o2 {
      ?s <p1> ?o1 .
      ?s <p3> ?m .
      ?m <p2> ?o2 .
    }
  )";
  qlv().writeMaterializedView("sortView", query);
  qlv().clearQueryResultCache();

  // Plan the query of the view without rewriting it.
  auto qec = getQec();
  qec->setDisableMaterializedViewRewriting(true);
  auto encodedIriManager = qec->getIndex().encodedIriManager();
  QueryPlanner qp{qec.get(),
                  std::make_shared<ad_utility::CancellationHandle<>>()};
  auto parsed =
      SparqlParser::parseQuery(&encodedIriManager, qec->getAllocator(), query);
  auto tree = qp.createExecutionTree(parsed);
  ASSERT_THAT(*tree,
              ::testing::Not(viewScanSimple("sortView", "?s", "?m", "?o1")));
  qec->setDisableMaterializedViewRewriting(false);

  // The same tree is replaced by a scan of the view.
  auto rewritten = std::make_shared<QueryExecutionTree>(
      qec.get(), tree->getRootOperation()->clone());
  EXPECT_THAT(*rewritten,
              viewScan("sortView", "?s", "?m", "?o1", 4, {{3, V{"?o2"}}}));

  // The manager finds the view only for the sort order of the view's tree.
  const auto& manager = qec->materializedViewsManager();
  const auto& sortedOn = tree->resultSortedOn();
  EXPECT_NE(manager.makeIndexScan(qec.get(), tree->getCacheKey(), sortedOn,
                                  tree->getVariableColumns()),
            nullptr);
  ColumnIndex otherColumn = sortedOn.empty() ? 0 : (sortedOn.at(0) + 1) % 4;
  std::vector<ColumnIndex> otherSortedOn{otherColumn};
  EXPECT_EQ(manager.makeIndexScan(qec.get(), tree->getCacheKey(), otherSortedOn,
                                  tree->getVariableColumns()),
            nullptr);

  // A `Sort` of the tree has the same cache key as the view's tree, but it is
  // not replaced.
  auto sorted = QueryExecutionTree::createSortedTree(tree, otherSortedOn);
  EXPECT_EQ(sorted->getCacheKey(), tree->getCacheKey());
  EXPECT_NE(dynamic_cast<const Sort*>(sorted->getRootOperation().get()),
            nullptr);
  EXPECT_TRUE(sorted->getRootOperation()->isSortedBy(otherSortedOn));
}
