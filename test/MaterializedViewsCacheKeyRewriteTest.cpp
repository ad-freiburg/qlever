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

// Test that a query that sees delta triples is not rewritten to a materialized
// view, because the view does not contain them.
TEST_F(MaterializedViewsCacheKeyRewriteTest, NoRewriteWithDeltaTriples) {
  // A view for a join of three triples, which has two rows.
  const std::string query = R"(
    SELECT ?s ?m ?o1 ?o2 {
      ?s <p1> ?o1 .
      ?s <p3> ?m .
      ?m <p2> ?o2 .
    }
  )";
  auto scan = viewScan("testView", "?s", "?m", "?o1", 4, {{3, V{"?o2"}}});
  qlv().writeMaterializedView("testView", query);

  // Without delta triples, the query is rewritten to a scan of the view.
  qpExpect<false>(qlv(), query, scan);
  EXPECT_EQ(getQueryResultAsIdTable(query).numRows(), 2);

  // Insert three triples that add a row to the result of the query.
  ad_utility::BlankNodeManager blankNodeManager;
  auto parsedUpdates = SparqlParser::parseUpdate(
      &blankNodeManager, encodedIriManager(), qlv().allocator(),
      "INSERT DATA { <s5> <p1> \"new\" . <s5> <p3> <s6> . <s6> <p2> 9 }");
  auto plannedUpdate =
      qlv().planQuery(qlv().bindParsedQuery(std::move(parsedUpdates.at(0))));
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  qlv().indexAndViewsSnapshot()->index_.deltaTriplesManager().modify<void>(
      [&](DeltaTriples& deltaTriples) {
        qlv().applyUpdate(plannedUpdate, handle, deltaTriples);
      });

  // With delta triples, the query is computed from the index and has the new
  // row.
  qpExpect<false>(qlv(), query, ::testing::Not(scan));
  EXPECT_EQ(getQueryResultAsIdTable(query).numRows(), 3);
}

// Test that a view that is matched by its cache key is also used when the user
// query has an additional `FILTER` that drops blocks of the index scans.
TEST_F(MaterializedViewsCacheKeyRewriteSeveralBlocksTest,
       AdditionalFilterThatDropsBlocks) {
  // The `FILTER` makes sure that the view is matched by its cache key and not
  // by its join pattern.
  const std::string viewPattern = "?x <p> ?o . ?x <q> ?z FILTER(?z > 3)";
  auto viewQuery = absl::StrCat("SELECT ?x ?o ?z { ", viewPattern, " }");
  qlv().writeMaterializedView("testView", viewQuery);
  auto view = viewScan("testView", "?x", "?o", "?z");
  qpExpect<false>(qlv(), viewQuery, view);

  // The additional `FILTER` keeps `<s25>`, ..., `<s29>`, so it drops more than
  // half of the blocks of both index scans.
  auto queryWithFilter =
      absl::StrCat("SELECT ?x ?o ?z { ", viewPattern, " FILTER(?x >= <s25>) }");
  qpExpect<false>(qlv(), queryWithFilter, h::Filter("?x >= <s25>", view));
  EXPECT_EQ(getQueryResultAsIdTable(queryWithFilter).numRows(), 5);
}
