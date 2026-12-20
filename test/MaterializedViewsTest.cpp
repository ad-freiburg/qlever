// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <gmock/gmock.h>

#include <functional>
#include <string_view>

#include "./MaterializedViewsTestHelpers.h"
#include "./PrefilterExpressionTestHelpers.h"
#include "./QueryPlannerTestHelpers.h"
// The `server` library is not built under Emscripten (`Server.cpp` crashes
// emsdk 6.0.2's clang backend, see `src/engine/CMakeLists.txt`), so the
// server-integration test below is compiled out there.
#ifndef __EMSCRIPTEN__
#include "./ServerTestHelpers.h"
#endif
#include "./util/FileTestHelpers.h"
#include "./util/HttpRequestHelpers.h"
#include "./util/OperationTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "engine/MaterializedViews.h"
#include "engine/MaterializedViewsQueryAnalysis.h"
#include "engine/QueryExecutionContext.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/GroupByImpl.h"
#include "engine/operation/IndexScan.h"
#ifndef __EMSCRIPTEN__
#include "engine/Server.h"
#endif
#include "engine/SpatialJoinConfig.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/SpatialJoin.h"
#include "engine/operation/StripColumns.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "global/Constants.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "libqlever/Qlever.h"
#include "parser/MaterializedViewQuery.h"
#include "parser/SparqlParser.h"
#include "parser/SparqlTriple.h"
#include "parser/TripleComponent.h"
#include "parser/sparqlParser/SparqlQleverVisitor.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/Iri.h"
#include "rdfTypes/Literal.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/CompilerWarnings.h"
#include "util/ContainersWithAllocator.h"
#include "util/GTestHelpers.h"
#include "util/IdTableHelpers.h"
#include "util/VariableToColumnMapTestHelpers.h"

namespace {

using namespace materializedViewsTestHelpers;
using namespace ad_utility::testing;
using V = Variable;

}  // namespace

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, Basic) {
  ENFORCE_LOG_LEVEL_OR_SKIP(INFO);
  // Write a simple view.
  clearLog();
  qlv().writeMaterializedView("testView1", simpleWriteQuery_);
  EXPECT_THAT(
      log_.str(),
      ::testing::HasSubstr("Materialized view \"testView1\" written to disk"));
  EXPECT_THAT(log_.str(),
              ::testing::HasSubstr(
                  "Loading materialized view \"testView1\" from disk"));
  EXPECT_TRUE(qlv().isMaterializedViewLoaded("testView1"));

  // Overwriting a materialized view automatically unloads and reloads it.
  qlv().writeMaterializedView("testView1", simpleWriteQuery_);
  EXPECT_TRUE(qlv().isMaterializedViewLoaded("testView1"));

  // Test index scan on materialized view.
  std::vector<std::string> equivalentQueries{
      R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:testView1-g ?x .
      }
    )",
      R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView1 {
          _:config view:column-s ?s ;
                   view:column-g ?x .
        }
      }
    )",
      // Regression test (subquery).
      R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SELECT * {
          ?s view:testView1-g ?x .
        }
      }
    )",
  };

  // Query with the equivalent result to the expected result, but without
  // materialized views.
  auto expectedResult =
      getQueryResultAsIdTable("SELECT ?s ?x { ?s ?p ?o . BIND(1 AS ?x) }");

  for (const auto& query : equivalentQueries) {
    auto plannedQuery = qlv().parseAndPlanQuery(query);
    auto& qet = plannedQuery.queryExecutionTree();

    EXPECT_THAT(qet.getRootOperation()->getCacheKey(),
                ::testing::HasSubstr("testView1"));
    // The view's name is part of the descriptor and only the scanned columns.
    EXPECT_EQ(qet.getRootOperation()->getDescriptor(),
              "IndexScan testView1 ?s ?x");
    // For a full scan on a materialized view, the size estimate should be
    // exactly the number of rows in the view. This is also a regression test
    // for a bug introduced in #2680.
    EXPECT_EQ(qet.getSizeEstimate(), expectedResult.numRows());

    auto res = qet.getResult(false);
    ASSERT_TRUE(res->isFullyMaterialized());
    EXPECT_THAT(res->idTableView(), matchesIdTable(expectedResult));
  }

  AD_EXPECT_THROW_WITH_MESSAGE(
      qlv().loadMaterializedView("doesNotExist"),
      ::testing::HasSubstr(
          "The materialized view 'doesNotExist' does not exist."));

  // Test the `IndexScan` operation's descriptor when reading from columns not
  // within the first three.
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView1 {
          _:config view:column-s ?s ;
                   view:column-p ?p ;
                   view:column-o ?o ;
                   view:column-g ?g .
        }
      }
    )");
    EXPECT_EQ(
        plannedQuery.queryExecutionTree().getRootOperation()->getDescriptor(),
        "IndexScan testView1 ?s ?p ?o ?g");
  }

  // Join between index scan on view and regular index scan.
  qlv().writeMaterializedView(
      "testView2", "SELECT * { ?s <p1> ?o . BIND(42 AS ?g) . BIND(3 AS ?x) }");
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:testView2-o ?x .
        ?s <p2> ?y .
      }
    )");
    auto res = plannedQuery.queryExecutionTree().getResult(false);
    EXPECT_EQ(res->idTableView().numRows(), 1);
  }
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, ViewReferencingAnotherViewDoesNotDeadlock) {
  // A materialized view's defining query may itself scan another materialized
  // view. Analyzing such a view for the (cache-key based) query pattern cache
  // would deadlock on the write lock for `loadedViews_`, so this case must be
  // detected and skipped instead (see `MaterializedView::computeCacheKey`).
  // The view must still load successfully and remain usable.
  qlv().writeMaterializedView("baseView", simpleWriteQuery_);
  qlv().writeMaterializedView("outerView", R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * { ?s view:baseView-g ?x }
    )");
  EXPECT_TRUE(qlv().isMaterializedViewLoaded("outerView"));

  auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * { ?s view:outerView-x ?y }
    )");
  auto expectedResult =
      getQueryResultAsIdTable("SELECT ?s ?y { ?s ?p ?o . BIND(1 AS ?y) }");
  auto res = plannedQuery.queryExecutionTree().getResult(false);
  ASSERT_TRUE(res->isFullyMaterialized());
  EXPECT_THAT(res->idTableView(), matchesIdTable(expectedResult));
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, ExplicitReferenceWorksWhenAutoRewriteDisabled) {
  // The `enable-materialized-view-query-rewrite` runtime parameter only
  // disables the *automatic* substitution of joins/subtrees by materialized
  // views. It must not affect an *explicit* reference to a view (via the
  // `view:<name>-<column>` predicate or the `SERVICE` syntax).
  qlv().writeMaterializedView("testView1", simpleWriteQuery_);

  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::enableMaterializedViewQueryRewrite_>(false);

  auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * { ?s view:testView1-g ?x }
    )");
  EXPECT_EQ(
      plannedQuery.queryExecutionTree().getRootOperation()->getDescriptor(),
      "IndexScan testView1 ?s ?x");
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, ParserConfigChecks) {
  // Helper that checks that parsing the given query produces the expected error
  // message.
  auto expectParserError = [&](std::string query, std::string expectedError,
                               ad_utility::source_location location =
                                   AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);
    EncodedIriManager encodedIriManager;
    AD_EXPECT_THROW_WITH_MESSAGE(
        SparqlParser::parseQuery(&encodedIriManager, makeAllocator(),
                                 std::move(query), {}),
        ::testing::HasSubstr(expectedError));
  };

  expectParserError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view: {
            _:config view:column-s ?s ;
                     view:column-g ?x .
          }
        }
      )",
      "The IRI for the materialized view SERVICE should specify the view name");
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, MetadataDependentConfigChecks) {
  // Simple materialized view for testing the checks when querying.
  auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk("testView1", plan);

  // Helper that parses a query, but doesn't feed it to the `QueryPlanner` but
  // instead inputs the `MaterializedViewQuery` directly into a
  // `MaterializedViewsManager`.
  auto expectMakeIndexScanError = [&](std::string query,
                                      std::string expectedError,
                                      ad_utility::source_location location =
                                          AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);

    // Parse query.
    EncodedIriManager encodedIriManager;
    auto parsed = SparqlParser::parseQuery(&encodedIriManager, makeAllocator(),
                                           std::move(query), {});
    ASSERT_TRUE(parsed.hasSelectClause());
    ASSERT_EQ(parsed.children().size(), 1);

    // Extract `MaterializedViewQuery` from `SERVICE` or special triple.
    auto viewQuery = parsed.children().at(0).visit(
        [](const auto& contained) -> parsedQuery::MaterializedViewQuery {
          using T = std::decay_t<decltype(contained)>;
          if constexpr (std::is_same_v<T, parsedQuery::MaterializedViewQuery>) {
            // `SERVICE` is visited automatically during parsing.
            return contained;
          } else if constexpr (std::is_same_v<T,
                                              parsedQuery::BasicGraphPattern>) {
            // Special triple has to be processed after parsing.
            if (contained._triples.size() != 1) {
              throw std::runtime_error("Invalid graph pattern");
            }
            return parsedQuery::MaterializedViewQuery{contained._triples.at(0)};
          } else {
            throw std::runtime_error(
                "Only for testing materialized view predicate or SERVICE.");
          }
        });

    // Run `makeIndexScan` and check the error message.
    auto qec = getQec();
    AD_EXPECT_THROW_WITH_MESSAGE(manager.makeIndexScan(qec.get(), viewQuery),
                                 ::testing::HasSubstr(expectedError));
  };

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          ?s view:testView1-blabliblu ?x .
        }
      )",
      "The column '?blabliblu' does not exist in the "
      "materialized view 'testView1'");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          ?s view:testViewXYZ-g ?x .
        }
      )",
      "The materialized view 'testViewXYZ' does not exist");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view:testView1 {
            _:config view:column-g ?x .
          }
        }
      )",
      "The first column of a materialized view must always be read to a "
      "variable or restricted to a fixed value");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view:testView1 {
            _:config view:column-s ?s ;
                     view:column-g ?x .
            { ?s ?p ?o }
          }
        }
      )",
      "A materialized view query may not have a child "
      "group graph pattern");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view:testView1 {
            _:config view:column-s ?s ;
                     view:column-g ?s .
          }
        }
      )",
      "Each target variable for a reading from a materialized "
      "view may only be associated with one column. However '?s' was "
      "requested multiple times");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view:testView1 {
            _:config view:column-s ?s ;
                     view:column-g <http://example.com/> .
          }
        }
      )",
      "Currently only the first three columns of a materialized view may "
      "be restricted to fixed values. All other columns must be variables, "
      "but column '?g' was fixed to '<http://example.com/>'.");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view:testView1 {
            _:config view:column-s ?s ;
                     view:column-p <http://example.com/> ;
                     view:column-g ?x .
          }
        }
      )",
      "When setting the second column of a materialized view to a fixed "
      "value, the first column must also be fixed.");

  expectMakeIndexScanError(
      R"(
        PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
        SELECT * {
          SERVICE view:testView1 {
            _:config view:column-s <http://example.com/s> ;
                     view:column-p ?p ;
                     view:column-o <http://example.com/> ;
                     view:column-g ?x .
          }
        }
      )",
      "When setting the third column of a materialized view to a fixed "
      "value, the first two columns must also be fixed.");
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, ColumnPermutation) {
  ENFORCE_LOG_LEVEL_OR_SKIP(INFO);
  MaterializedViewsManager manager{testIndexBase_};

  // Helper to get all column names from a view via its `VariableToColumnMap`.
  auto columnNames = [](const MaterializedView& view) {
    const auto& varToCol = view.variableToColumnMap();
    DISABLE_AGGRESSIVE_LOOP_OPT_WARNINGS
    std::vector<Variable> vars =
        varToCol | ql::views::keys | ::ranges::to<std::vector>();
    GCC_REENABLE_WARNINGS
    ql::ranges::sort(
        vars.begin(), vars.end(), [&](const auto& a, const auto& b) {
          return varToCol.at(a).columnIndex_ < varToCol.at(b).columnIndex_;
        });
    return vars;
  };

  // Test that the names and ordering of the columns in a newly written view
  // matches the names (including aliases) and ordering requested by the
  // `SELECT` statement.
  {
    const std::string reorderedQuery =
        "SELECT ?p ?o (?s AS ?x) ?g { ?s ?p ?o . BIND(3 AS ?g) }";
    manager.writeViewToDisk("testView3",
                            qlv().parseAndPlanQuery(reorderedQuery));
    MaterializedView view{testIndexBase_, "testView3"};
    EXPECT_EQ(columnNames(view).at(0), V{"?p"});
    const auto& map = view.variableToColumnMap();
    EXPECT_EQ(map.at(V{"?p"}).columnIndex_, 0);
    EXPECT_EQ(map.at(V{"?o"}).columnIndex_, 1);
    EXPECT_EQ(map.at(V{"?x"}).columnIndex_, 2);
    EXPECT_EQ(map.at(V{"?g"}).columnIndex_, 3);
  }

  // Test that presorted results are not sorted again and that the presorting
  // check considers the correct columns.
  {
    clearLog();
    const std::string presortedQuery =
        "SELECT * { SELECT ?p ?o (?s AS ?x) ?g { ?s ?p ?o . BIND(3 AS ?g) } "
        "INTERNAL SORT BY ?p ?o ?x ?g }";
    manager.writeViewToDisk("testView4",
                            qlv().parseAndPlanQuery(presortedQuery));
    EXPECT_THAT(log_.str(),
                ::testing::HasSubstr("Query result rows for materialized view "
                                     "\"testView4\" are already sorted"));
    MaterializedView view{testIndexBase_, "testView4"};
    EXPECT_EQ(columnNames(view).at(0), V{"?p"});
    auto res = qlv().query(
        "PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>"
        "SELECT * { <p1> view:testView4-o ?o }",
        ad_utility::MediaType::tsv);
    EXPECT_EQ(res, "?o\n\"abc\"\n\"xyz\"\n");
  }

  // Test that writing and reading from a view with less than four columns is
  // possible.
  {
    clearLog();
    manager.writeViewToDisk("testView5",
                            qlv().parseAndPlanQuery("SELECT * { <s1> ?p ?o }"));
    MaterializedView view{testIndexBase_, "testView5"};
    EXPECT_THAT(columnNames(view),
                ::testing::ElementsAreArray(std::vector<V>{V{"?p"}, V{"?o"}}));
    EXPECT_THAT(log_.str(), ::testing::HasSubstr("2 empty column(s)"));
    auto res = qlv().query(
        "PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>"
        "SELECT * { <p1> view:testView5-o ?o }",
        ad_utility::MediaType::tsv);
    EXPECT_EQ(res, "?o\n\"abc\"\n");
  }

  // Test that the column `UndefStatus` is set correctly in the view's
  // `VariableToColumnMap`. Also test the `UndefStatus` stored in the
  // `Permutation` object and in an `IndexScan`'s `VariableToColumnMap`.
  {
    // In this view, ?s and ?o are always defined, but ?u is undefined for one
    // of the two rows in the view.
    manager.writeViewToDisk("testView6", qlv().parseAndPlanQuery(R"(
      SELECT ?s ?o ?u {
        ?s <p1> ?o .
        OPTIONAL {
          ?s <p2> ?u .
        }
      }
    )"));
    auto view = manager.getView("testView6", nullptr);

    // `UndefStatus` in `VariableToColumnMap`.
    auto map = view->variableToColumnMap();
    auto expected =
        makeVariableToColumnMap({{V{"?s"}, makeAlwaysDefinedColumn(0)},
                                 {V{"?o"}, makeAlwaysDefinedColumn(1)},
                                 {V{"?u"}, makePossiblyUndefinedColumn(2)}});
    EXPECT_THAT(map, ::testing::UnorderedElementsAreArray(expected));

    // `UndefStatus` is stored correctly in `Permutation`.
    auto permutation = view->permutation();
    EXPECT_EQ(permutation->getColumnUndefStatus(0),
              ColumnIndexAndTypeInfo::AlwaysDefined);
    EXPECT_EQ(permutation->getColumnUndefStatus(1),
              ColumnIndexAndTypeInfo::AlwaysDefined);
    EXPECT_EQ(permutation->getColumnUndefStatus(2),
              ColumnIndexAndTypeInfo::PossiblyUndefined);

    // `UndefStatus` in `IndexScan`.
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView6 {
          _:config view:column-s ?s ;
                   view:column-o ?o ;
                   view:column-u ?u .
        }
      }
    )");
    auto& qet = plannedQuery.queryExecutionTree();
    auto scanMap = qet.getVariableColumns();
    // When all columns are requested, the `IndexScan`'s `VariableToColumnMap`
    // should be equal to that of the `MaterializedView` itself.
    EXPECT_THAT(scanMap, ::testing::UnorderedElementsAreArray(expected));

    // Check that `columnContainsOnlyKnowledgeGraphNodes` of `IndexScan` is
    // disabled for the materialized view.
    for (const auto& var : expected | ql::views::keys) {
      EXPECT_FALSE(
          qet.getRootOperation()->columnContainsOnlyKnowledgeGraphNodes(var));
    }
  }

  // Test that an `IndexScan` with a fixed first column or a skipped additional
  // column takes the `UndefStatus` from the view column of each variable.
  {
    // In this view, ?s, ?o and ?d are always defined, but ?u and ?v are
    // undefined for one of the two rows in the view.
    manager.writeViewToDisk("testView7", qlv().parseAndPlanQuery(R"(
      SELECT ?s ?o ?u ?d ?v {
        ?s <p1> ?o .
        BIND(1 AS ?d)
        OPTIONAL { ?s <p2> ?u }
        BIND(?u AS ?v)
      }
    )"));
    auto scanMap = [this](std::string_view triple) {
      return qlv()
          .parseAndPlanQuery(
              absl::StrCat("PREFIX view: <https://qlever.cs.uni-freiburg.de/"
                           "materializedView/> SELECT * { ",
                           triple, " }"))
          .queryExecutionTree()
          .getVariableColumns();
    };

    // The first column is fixed, the view column of `?u` is 2.
    EXPECT_THAT(scanMap("<s1> view:testView7-u ?u"),
                ::testing::UnorderedElementsAre(
                    ::testing::Pair(V{"?u"}, makePossiblyUndefinedColumn(0))));

    // The additional column 3 is skipped, the view column of `?v` is 4.
    EXPECT_THAT(scanMap("?s view:testView7-v ?v"),
                ::testing::UnorderedElementsAre(
                    ::testing::Pair(V{"?s"}, makeAlwaysDefinedColumn(0)),
                    ::testing::Pair(V{"?v"}, makePossiblyUndefinedColumn(1))));
  }
}

// Test that views with underscores and hyphens in their name can be written and
// then queried via the special predicate and via `SERVICE`.
TEST_F(MaterializedViewsTest, UnderscoresAndHyphensInViewName) {
  // The expected result is that of the query without materialized views.
  auto expectedResult =
      getQueryResultAsIdTable("SELECT ?s ?x { ?s ?p ?o . BIND(1 AS ?x) }");

  for (std::string name : {"test_view", "test-view", "_test-view_1-"}) {
    SCOPED_TRACE(name);
    qlv().writeMaterializedView(name, simpleWriteQuery_);
    EXPECT_TRUE(qlv().isMaterializedViewLoaded(name));

    // The special predicate is split at the last hyphen.
    std::string prefix =
        "PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/> ";
    EXPECT_THAT(getQueryResultAsIdTable(absl::StrCat(
                    prefix, "SELECT ?s ?x { ?s view:", name, "-g ?x }")),
                matchesIdTable(expectedResult));

    // `SERVICE` uses the name of the view as is.
    EXPECT_THAT(getQueryResultAsIdTable(absl::StrCat(
                    prefix, "SELECT ?s ?x { SERVICE view:", name,
                    " { _:config view:column-s ?s ; view:column-g ?x } }")),
                matchesIdTable(expectedResult));
  }
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, InvalidInputToWriter) {
  MaterializedViewsManager manager{testIndexBase_};

  AD_EXPECT_THROW_WITH_MESSAGE(
      manager.writeViewToDisk("Something Out!of~the.ordinary",
                              qlv().parseAndPlanQuery(simpleWriteQuery_)),
      ::testing::HasSubstr("not a valid name for a materialized view"));

  // Helper that checks that writing a materialized view for `query` throws an
  // exception whose message contains `expectedError`.
  auto expectWriteViewToDiskError =
      [&](std::string query, std::string expectedError,
          ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(location);
        AD_EXPECT_THROW_WITH_MESSAGE(
            manager.writeViewToDisk("invalidTestView",
                                    qlv().parseAndPlanQuery(std::move(query))),
            ::testing::HasSubstr(expectedError));
      };

  // `LocalVocabularyEntry` is rejected.
  expectWriteViewToDiskError(
      "SELECT * { ?s ?p ?o . BIND(\"localVocabString\" AS ?g) }",
      "The query to write a materialized view returned a string not "
      "contained in the index (local vocabulary entry)");

  // Empty query is rejected.
  expectWriteViewToDiskError("SELECT * { }",
                             "needs to select at least one column");

  // `LIMIT`/`OFFSET` is rejected.
  expectWriteViewToDiskError(simpleWriteQuery_ + " LIMIT 1",
                             "may not contain a `LIMIT` or `OFFSET` clause");
  expectWriteViewToDiskError(simpleWriteQuery_ + " OFFSET 1",
                             "may not contain a `LIMIT` or `OFFSET` clause");
  expectWriteViewToDiskError(simpleWriteQuery_ + " LIMIT 5 OFFSET 10",
                             "may not contain a `LIMIT` or `OFFSET` clause");

  // An explicit `ORDER BY` clause is always rejected, because a view is
  // always stored in the internal order of its columns.
  expectWriteViewToDiskError(simpleWriteQuery_ + " ORDER BY ?p",
                             "may not contain an `ORDER BY` clause");
  expectWriteViewToDiskError(simpleWriteQuery_ + " ORDER BY DESC(?s)",
                             "may not contain an `ORDER BY` clause");

  // An `INTERNAL SORT BY` inconsistent with the view's SPO order is rejected.
  expectWriteViewToDiskError(simpleWriteQuery_ + " INTERNAL SORT BY ?p",
                             "must be a prefix of the view's columns");
  expectWriteViewToDiskError(
      simpleWriteQuery_ + " INTERNAL SORT BY ?doesNotExist",
      "must be a prefix of the view's columns");

  // More `INTERNAL SORT BY` keys than the view has columns.
  expectWriteViewToDiskError(
      "SELECT ?s ?p { ?s ?p ?o } INTERNAL SORT BY ?s ?p ?o",
      "must be a prefix of the view's columns");

  // An `INTERNAL SORT BY` that is consistent with the view's storage order
  // (a prefix of the SELECTed columns) is allowed.
  EXPECT_NO_THROW(manager.writeViewToDisk(
      "testView7", qlv().parseAndPlanQuery(simpleWriteQuery_ +
                                           " INTERNAL SORT BY ?s ?p ?o")));

  // A `LIMIT` inside an explicit subquery is allowed. This is the escape
  // hatch that the error message for a top-level `LIMIT` advertises.
  EXPECT_NO_THROW(manager.writeViewToDisk(
      "testView8",
      qlv().parseAndPlanQuery(
          "SELECT * { { SELECT * { ?s ?p ?o . BIND(1 AS ?g) } LIMIT 2 } }")));
}

// Test that all scans of a view allocate through the allocator the view was
// loaded with, directly or via the engine.
TEST_F(MaterializedViewsTest, ScansAllocateThroughTheGivenAllocator) {
  // A view and a helper that scans the whole view into an `IdTable`.
  qlv().writeMaterializedView("limitedView", simpleWriteQuery_);
  auto scanAll = [](const MaterializedView& view) {
    auto locatedTriples = view.locatedTriplesState();
    const auto& permutation = *view.permutation();
    return permutation.scan(
        permutation.getScanSpecAndBlocks(
            ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
            *locatedTriples),
        {}, std::make_shared<ad_utility::CancellationHandle<>>(),
        *locatedTriples, ad_utility::testing::multiThreadExecutor());
  };

  // Use up all the memory that is left in `allocator`. The memory is released
  // when the returned vector is destroyed.
  auto exhaust = [](const ad_utility::AllocatorWithLimit<Id>& allocator) {
    return std::vector<Id, ad_utility::AllocatorWithLimit<Id>>(
        allocator.amountMemoryLeft().getBytes() / sizeof(Id), allocator);
  };

  // The view itself is allocated through the allocator, so the allocator needs
  // some memory for the view to be loaded. Once the allocator has no memory
  // left, every scan of the view fails with the memory limit error.
  auto allocator = ad_utility::makeAllocatorWithLimit<Id>(
      ad_utility::MemorySize::megabytes(1));
  MaterializedView limited{testIndexBase_, "limitedView", allocator};
  {
    auto blocker = exhaust(allocator);
    EXPECT_THROW(scanAll(limited),
                 ad_utility::detail::AllocationExceedsLimitException);
  }
  // With the memory released again, the same scan succeeds.
  EXPECT_GT(scanAll(limited).numRows(), 0u);
  MaterializedView unlimited{testIndexBase_, "limitedView"};
  EXPECT_GT(scanAll(unlimited).numRows(), 0u);

  // A view loaded by an engine allocates through the engine's allocator, i.e.
  // the query memory limit: with the default limit the scan succeeds, once the
  // engine has no memory left it fails.
  auto viewFromEngine =
      qlv().indexAndViewsSnapshot()->materializedViewsManager_.getView(
          "limitedView", nullptr);
  EXPECT_GT(scanAll(*viewFromEngine).numRows(), 0u);
  qlever::EngineConfig config;
  config.baseName_ = testIndexBase_;
  config.memoryLimit_ = ad_utility::MemorySize::megabytes(1);
  // The engine sets `memory-for-queries` to its memory limit.
  auto restoreMemoryForQueries = restoreRuntimeParameterOnScopeExit<
      &RuntimeParameters::memoryForQueries_>();
  qlever::Qlever limitedEngine{config};
  auto viewFromLimitedEngine =
      limitedEngine.indexAndViewsSnapshot()->materializedViewsManager_.getView(
          "limitedView", nullptr);
  auto blocker = exhaust(limitedEngine.allocator());
  EXPECT_THROW(scanAll(*viewFromLimitedEngine),
               ad_utility::detail::AllocationExceedsLimitException);
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, ManualConfigurations) {
  MaterializedViewsManager manager{testIndexBase_};
  auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
  manager.writeViewToDisk("testView1", plan);
  auto view = manager.getView("testView1", nullptr);
  ASSERT_TRUE(view != nullptr);
  EXPECT_EQ(view->name(), "testView1");
  EXPECT_EQ(view->permutation()->permutation(), Permutation::Enum::SPO);
  EXPECT_EQ(view->permutation()->readableName(), "testView1");
  EXPECT_NE(view->locatedTriplesState(), nullptr);
  EXPECT_EQ(view->permutation()->permutationType(),
            Permutation::Type::MATERIALIZED_VIEW);
  EXPECT_TRUE(manager.isViewLoaded("testView1"));
  EXPECT_FALSE(manager.isViewLoaded("something"));

  // Unloading a view that is not loaded is a no-op, unloading a loaded view
  // reports that it was loaded.
  EXPECT_FALSE(manager.unloadViewIfLoaded("something"));
  EXPECT_FALSE(manager.isViewLoaded("something"));
  EXPECT_TRUE(manager.unloadViewIfLoaded("testView1"));
  EXPECT_FALSE(manager.isViewLoaded("testView1"));
  EXPECT_FALSE(manager.unloadViewIfLoaded("testView1"));
  EXPECT_THAT(view->originalQuery(),
              ::testing::Optional(::testing::Eq(simpleWriteQuery_)));

  MaterializedViewsManager managerNoBaseName;
  AD_EXPECT_THROW_WITH_MESSAGE(
      managerNoBaseName.getView("testView1", nullptr),
      ::testing::HasSubstr("index base filename was not set"));
  managerNoBaseName.setOnDiskBase(testIndexBase_);
  EXPECT_NE(managerNoBaseName.getView("testView1", nullptr), nullptr);

  using ViewQuery = parsedQuery::MaterializedViewQuery;
  using Triple = SparqlTripleSimple;
  using V = Variable;

  const V placeholderP{"?_ql_materialized_view_p"};
  const V placeholderO{"?_ql_materialized_view_o"};

  // Request for reading an extra payload column.
  {
    ViewQuery query{SparqlTriple{
        V{"?s"},
        iri("<https://qlever.cs.uni-freiburg.de/materializedView/testView1-g>"),
        V{"?o"}}};

    auto t = view->makeScanConfig(query);
    Triple expected{V{"?s"}, placeholderP, placeholderO, {{3, V{"?o"}}}};
    EXPECT_EQ(t, expected);
  }
  {
    ViewQuery query{
        iri("<https://qlever.cs.uni-freiburg.de/materializedView/testView1>")};
    query.addParameter(
        SparqlTriple{iri("<config>"), iri("<column-s>"), V{"?s"}});
    query.addParameter(
        SparqlTriple{iri("<config>"), iri("<column-g>"), V{"?o"}});
    AD_EXPECT_THROW_WITH_MESSAGE(
        query.addParameter(
            SparqlTriple{iri("<config>"), iri("<blabliblu>"), V{"?o"}}),
        ::testing::HasSubstr("Unknown parameter"));
    EXPECT_EQ(query.name(), "materialized view query");

    auto t = view->makeScanConfig(query);
    Triple expected{V{"?s"}, placeholderP, placeholderO, {{3, V{"?o"}}}};
    EXPECT_EQ(t, expected);
  }

  // Request for reading a payload column from the first three columns of the
  // view.
  {
    ViewQuery query{SparqlTriple{
        V{"?s"},
        iri("<https://qlever.cs.uni-freiburg.de/materializedView/testView1-o>"),
        V{"?o"}}};

    auto t = view->makeScanConfig(query);
    Triple expected{V{"?s"}, placeholderP, V{"?o"}};
    EXPECT_EQ(t, expected);
    std::vector<Variable> expectedVars{V{"?s"}, V{"?o"}};
    EXPECT_THAT(query.getVarsToKeep(),
                ::testing::UnorderedElementsAreArray(expectedVars));
  }

  // Request for reading from a view with a fixed value for the scan column.
  {
    ViewQuery query{SparqlTriple{
        iri("<s1>"),
        iri("<https://qlever.cs.uni-freiburg.de/materializedView/testView1-p>"),
        V{"?p"}}};
    auto t = view->makeScanConfig(query);
    Triple expected{iri("<s1>"), V{"?p"}, placeholderO};
    EXPECT_EQ(t, expected);
    std::vector<Variable> expectedVars{V{"?p"}};
    EXPECT_THAT(query.getVarsToKeep(),
                ::testing::UnorderedElementsAreArray(expectedVars));
  }

  // Test that we can write a view from a fully materialized result.
  {
    auto plan = qlv().parseAndPlanQuery(
        "SELECT * { BIND(1 AS ?s) BIND(2 AS ?p) BIND(3 AS ?o) BIND(4 AS ?g) }");
    auto res = plan.queryExecutionTree().getResult(true);
    EXPECT_TRUE(res->isFullyMaterialized());
    manager.writeViewToDisk("testView4", plan);
  }

  // Invalid inputs.
  {
    AD_EXPECT_THROW_WITH_MESSAGE(
        ViewQuery(iri("<https://qlever.cs.uni-freiburg.de/materializedView/>")),
        ::testing::HasSubstr("The IRI for the materialized view SERVICE should "
                             "specify the view name"));

    ViewQuery query{
        iri("<https://qlever.cs.uni-freiburg.de/materializedView/testView1>")};
    AD_EXPECT_THROW_WITH_MESSAGE(
        query.addParameter(
            SparqlTriple{iri("<config>"), iri("<blabliblu>"), V{"?o"}}),
        ::testing::HasSubstr("Unknown parameter"));

    query.addParameter(
        SparqlTriple{iri("<config>"), iri("<column-g>"), V{"?o"}});

    AD_EXPECT_THROW_WITH_MESSAGE(
        query.addParameter(
            SparqlTriple{iri("<config>"), iri("<column-g>"), V{"?o"}}),
        ::testing::HasSubstr("Each column may only be requested once"));

    AD_EXPECT_THROW_WITH_MESSAGE(
        ViewQuery(SparqlTriple{V{"?s"},
                               iri("<https://qlever.cs.uni-freiburg.de/"
                                   "materializedView/testView1>"),
                               V{"?o"}}),
        ::testing::HasSubstr("Special triple for materialized view has an "
                             "invalid predicate"));

    AD_EXPECT_THROW_WITH_MESSAGE(
        ViewQuery(SparqlTriple{TripleComponent::UNDEF(),
                               iri("<https://qlever.cs.uni-freiburg.de/"
                                   "materializedView/testView1-o>"),
                               V{"?o"}}),
        ::testing::HasSubstr("The subject of the magic predicate for reading "
                             "from a materialized view may not be undef"));
  }
  {
    ViewQuery query{SparqlTriple{
        V{"?s"},
        iri("<https://qlever.cs.uni-freiburg.de/materializedView/testView1-o>"),
        V{"?o"}}};
    query.addParameter(
        SparqlTriple{iri("<config>"), iri("<column-s>"), V{"?x"}});
    AD_EXPECT_THROW_WITH_MESSAGE(
        view->makeScanConfig(query),
        ::testing::HasSubstr(
            "The first column of a materialized view may not be requested "
            "twice, but '?x' violated this requirement."));
  }

  // Test column stripping helper.
  {
    ViewQuery query{SparqlTriple{V{"?s"},
                                 iri("<https://qlever.cs.uni-freiburg.de/"
                                     "materializedView/testView1-o>"),
                                 V{"?o"}}};
    EXPECT_THAT(query.getVarsToKeep(),
                ::testing::UnorderedElementsAre(::testing::Eq(V{"?s"}),
                                                ::testing::Eq(V{"?o"})));
  }

  // Test internal constructor.
  {
    ViewQuery query{"testView", ViewQuery::RequestedColumns{
                                    {V{"?s"}, V{"?s2"}}, {V{"?o"}, V{"?o2"}}}};
    EXPECT_EQ(query.viewName_, "testView");
    EXPECT_THAT(query.getVarsToKeep(),
                ::testing::UnorderedElementsAre(::testing::Eq(V{"?s2"}),
                                                ::testing::Eq(V{"?o2"})));
  }

  // Unsupported format version.
  {
    auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
    manager.writeViewToDisk("testView5", plan);
    {
      // Write fake view metadata with unsupported version.
      nlohmann::json viewInfo = {{"version", 0}};
      ad_utility::makeOfstream(
          absl::StrCat(testIndexBase_, ".view.testView5.viewinfo.json"))
          << viewInfo.dump() << std::endl;
    }
    AD_EXPECT_THROW_WITH_MESSAGE(
        MaterializedView(testIndexBase_, "testView5"),
        ::testing::HasSubstr(
            "The materialized view 'testView5' is saved with format version "
            "0, however this version of QLever expects"));
  }

  // Backward compatibility: View with no saved query.
  {
    auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
    manager.writeViewToDisk("testView6", plan);
    {
      // Remove the `query` key from the metadata JSON file.
      nlohmann::json viewInfo;
      const std::string metadataFilename =
          absl::StrCat(testIndexBase_, ".view.testView6.viewinfo.json");
      ad_utility::makeIfstream(metadataFilename) >> viewInfo;
      viewInfo.erase("query");
      ad_utility::makeOfstream(metadataFilename)
          << viewInfo.dump() << std::endl;
    }
    // Force a fresh load from the (now hand-edited) disk file:
    // `writeViewToDisk` already auto-loaded the view before the edit above.
    manager.unloadViewIfLoaded("testView6");
    // Load the view: It can be loaded correctly, but does not have an original
    // query set.
    auto view = manager.getView("testView6", nullptr);
    EXPECT_FALSE(view->originalQuery().has_value());
    EXPECT_FALSE(view->parsedQuery().has_value());
  }

  // Backward compatibility: View with columns saved without `UndefStatus`.
  {
    auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
    manager.writeViewToDisk("testView7", plan);
    {
      // Store only the column names in the `columns` array of the metadata JSON
      // file, in particular, no `UndefStatus`.
      nlohmann::json viewInfo;
      const std::string metadataFilename =
          absl::StrCat(testIndexBase_, ".view.testView7.viewinfo.json");
      ad_utility::makeIfstream(metadataFilename) >> viewInfo;
      viewInfo.erase("columns");
      viewInfo["columns"] = std::vector<std::string>{"?s", "?p", "?o", "?g"};
      ad_utility::makeOfstream(metadataFilename)
          << viewInfo.dump() << std::endl;
    }
    // Force a fresh load from the (now hand-edited) disk file:
    // `writeViewToDisk` already auto-loaded the view before the edit above.
    manager.unloadViewIfLoaded("testView7");
    // Load the view: The view can be loaded correctly, but all columns are
    // possibly undefined because the information is missing.
    auto view = manager.getView("testView7", nullptr);
    for (size_t i = 0; i < 4; ++i) {
      EXPECT_EQ(view->permutation()->getColumnUndefStatus(i),
                ColumnIndexAndTypeInfo::UndefStatus::PossiblyUndefined);
    }
  }

  // View with no parsed query is skipped by `QueryPatternCache::analyzeView`.
  {
    qlv().writeMaterializedView("testView7", simpleWriteQuery_);
    auto view = std::make_shared<MaterializedView>(testIndexBase_, "testView7");
    view->parsedQuery_ = std::nullopt;
    materializedViewsQueryAnalysis::QueryPatternCache c;
    EXPECT_FALSE(c.analyzeView(view, nullptr));
  }

  // Test assertions on `Permutation::Type`.
  {
    Permutation testPermutation{Permutation::Enum::SPO,
                                ad_utility::makeUnlimitedAllocator<Id>()};
    const std::string testView1Filename =
        absl::StrCat(testIndexBase_, ".view.testView1");
    // A materialized view permutation does not have a corresponding internal
    // permutation.
    EXPECT_ANY_THROW(testPermutation.loadFromDisk(
        testView1Filename, true, Permutation::Type::MATERIALIZED_VIEW));
    // If a permutation is loaded as `Type::NORMAL`, no reference to an owning
    // materialized view can be set.
    EXPECT_NO_THROW(testPermutation.loadFromDisk(testView1Filename, false,
                                                 Permutation::Type::NORMAL));
    EXPECT_ANY_THROW(testPermutation.setMaterializedView(view));
  }
}

// _____________________________________________________________________________
// Compiled out under Emscripten: the `server` library it needs is not built
// there (see the include of `engine/Server.h` above), and the test hangs
// under Emscripten anyway (threaded server integration).
#ifndef __EMSCRIPTEN__
TEST_F(MaterializedViewsTest, serverIntegration) {
  ENFORCE_LOG_LEVEL_OR_SKIP(INFO);
  using namespace serverTestHelpers;
  // Config for the plain `Server` instances constructed below.
  qlever::EngineConfig config;
  config.baseName_ = testIndexBase_;

  // Write a new materialized view using the `writeMaterializedView` method of
  // the `Qlever` class.
  {
    // Initialize but do not start a `Server` instance on our test index.
    Server server{4321, 1, "accessToken", config};

    ad_utility::url_parser::sparqlOperation::Query query{simpleWriteQuery_, {}};
    ad_utility::Timer requestTimer{ad_utility::Timer::InitialStatus::Started};
    auto cancellationHandle =
        std::make_shared<ad_utility::CancellationHandle<>>();
    server.qlever().writeMaterializedView(
        "testViewFromServer", std::move(query.query_), query.datasetClauses_,
        std::move(cancellationHandle), requestTimer);
  }

  // Test the preloading of materialized views on server start.
  {
    config.preloadMaterializedViews_ = {"testViewForServerPreload"};
    qlv().writeMaterializedView("testViewForServerPreload", simpleWriteQuery_);
    Server server{4321, 1, "accessToken", config};
    EXPECT_TRUE(
        server.qlever_.isMaterializedViewLoaded("testViewForServerPreload"));
  }

  // Try loading the new view.
  {
    qlv().loadMaterializedView("testViewFromServer");
    auto plannedQuery = qlv().parseAndPlanQuery(
        "SELECT * { ?s "
        "<https://qlever.cs.uni-freiburg.de/materializedView/"
        "testViewFromServer-o> ?o }");
    auto expectedIdTable = getQueryResultAsIdTable(
        "SELECT ?s ?o { ?s ?p ?o } INTERNAL SORT BY ?s ?p ?o");
    auto res = plannedQuery.queryExecutionTree().getResult(false);
    ASSERT_TRUE(res->isFullyMaterialized());
    EXPECT_THAT(res->idTableView(), matchesIdTable(expectedIdTable));
  }

  // Write a materialized view through a simulated HTTP POST request.
  {
    clearLog();
    auto request = makePostRequest(
        "/?cmd=write-materialized-view&view-name=testViewFromHTTP&access-token="
        "accessToken",
        "application/sparql-query", simpleWriteQuery_);
    auto response = responseBodyAsJson(
        makeServerForTesting(testIndexBase_).process(request));

    // Check HTTP response.
    ASSERT_TRUE(response.has_value());
    ASSERT_TRUE(response.value().contains("materialized-view-written"));
    EXPECT_EQ(response.value()["materialized-view-written"],
              "testViewFromHTTP");

    // Check correct logging.
    EXPECT_THAT(log_.str(),
                ::testing::HasSubstr(
                    "Materialized view \"testViewFromHTTP\" written to disk"));
  }

  // Write a materialized view through a simulated HTTP GET request.
  {
    clearLog();
    auto request = makeGetRequest(
        "/?cmd=write-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken"
        "&query=SELECT%20*%20%7B%20%3Fs%20%3Fp%20%3Fo%20.%20BIND(1%"
        "20AS%20%3Fg)%20%7D");
    auto response = responseBodyAsJson(
        makeServerForTesting(testIndexBase_).process(request));

    // Check HTTP response.
    ASSERT_TRUE(response.has_value());
    ASSERT_TRUE(response.value().contains("materialized-view-written"));
    EXPECT_EQ(response.value()["materialized-view-written"],
              "testViewFromHTTP2");

    // Check correct logging.
    EXPECT_THAT(log_.str(),
                ::testing::HasSubstr(
                    "Materialized view \"testViewFromHTTP2\" written to disk"));
  }

  // Load a materialized view through a simulated HTTP GET request.
  {
    clearLog();
    auto request = makeGetRequest(
        "/?cmd=load-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken");
    auto response = responseBodyAsJson(
        makeServerForTesting(testIndexBase_).process(request));

    // Check HTTP response.
    ASSERT_TRUE(response.has_value());
    ASSERT_TRUE(response.value().contains("materialized-view-loaded"));
    EXPECT_EQ(response.value()["materialized-view-loaded"],
              "testViewFromHTTP2");

    // Check correct logging.
    EXPECT_THAT(
        log_.str(),
        ::testing::HasSubstr(
            "Loading materialized view \"testViewFromHTTP2\" from disk"));
  }

  // `load-materialized-view` doesn't take a query, so combining it with one
  // is rejected instead of silently ignoring the query.
  {
    auto request = makeGetRequest(
        "/?cmd=load-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken"
        "&query=SELECT%20*%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D");
    expectHttpError(
        [&] {
          responseBodyAsJson(
              makeServerForTesting(testIndexBase_).process(request));
        },
        http::status::bad_request,
        ::testing::HasSubstr("cmd=load-materialized-view does not accept an "
                             "additional query or update"));
  }

  // Unload a materialized view through a simulated HTTP GET request. Reuse
  // one server instance so the unload actually observes a loaded view.
  {
    auto server = makeServerForTesting(testIndexBase_);
    responseBodyAsJson(server.process(makeGetRequest(
        "/?cmd=load-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken")));

    clearLog();
    auto response = responseBodyAsJson(server.process(makeGetRequest(
        "/?cmd=unload-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken")));
    EXPECT_THAT(response,
                ::testing::Optional(::testing::Eq(nlohmann::json{
                    {"materialized-view-unloaded", "testViewFromHTTP2"},
                    {"was-loaded", true}})));

    // The view's files remain on disk, unlike deletion.
    EXPECT_TRUE(ql::filesystem::exists(
        absl::StrCat(testIndexBase_, ".view.testViewFromHTTP2.viewinfo.json")));
    EXPECT_THAT(log_.str(),
                ::testing::HasSubstr(
                    "Materialized view \"testViewFromHTTP2\" unloaded"));

    // Unloading again is a no-op that reports the view as not loaded.
    response = responseBodyAsJson(server.process(makeGetRequest(
        "/?cmd=unload-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken")));
    EXPECT_THAT(response,
                ::testing::Optional(::testing::Eq(nlohmann::json{
                    {"materialized-view-unloaded", "testViewFromHTTP2"},
                    {"was-loaded", false}})));
  }

  // Test access token check for unloading.
  {
    auto request = makeGetRequest(
        "/?cmd=unload-materialized-view&view-name=testViewFromHTTP2");
    expectRequiresValidAccessToken("unload-materialized-view", [&] {
      makeServerForTesting(testIndexBase_).process(request);
    });
  }

  // `unload-materialized-view` doesn't take a query, so combining it with one
  // is rejected instead of silently ignoring the query.
  {
    auto request = makeGetRequest(
        "/?cmd=unload-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken"
        "&query=SELECT%20*%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D");
    expectHttpError(
        [&] {
          responseBodyAsJson(
              makeServerForTesting(testIndexBase_).process(request));
        },
        http::status::bad_request,
        ::testing::HasSubstr("cmd=unload-materialized-view does not accept "
                             "an additional query or update"));
  }

  // Test error message for wrong query type.
  {
    auto request = makePostRequest(
        "/?cmd=write-materialized-view&view-name=testViewFromHTTP3&"
        "access-token=accessToken",
        "application/sparql-update", "INSERT DATA { <a> <b> <c> }");
    AD_EXPECT_THROW_WITH_MESSAGE(
        responseBodyAsJson(
            makeServerForTesting(testIndexBase_).process(request)),
        ::testing::HasSubstr(
            "Action 'write-materialized-view' requires a 'SELECT' query"));
  }

  // Test access token check.
  {
    auto request = makePostRequest(
        "/?cmd=write-materialized-view&view-name=testViewFromHTTP3",
        "application/sparql-query", simpleWriteQuery_);
    expectRequiresValidAccessToken("write-materialized-view", [&] {
      makeServerForTesting(testIndexBase_).process(request);
    });
  }

  // Test check for name of the view (missing).
  {
    auto request = makePostRequest(
        "/?cmd=write-materialized-view&access-token=accessToken",
        "application/sparql-query", simpleWriteQuery_);
    AD_EXPECT_THROW_WITH_MESSAGE(
        responseBodyAsJson(
            makeServerForTesting(testIndexBase_).process(request)),
        ::testing::HasSubstr(
            "Writing a materialized view requires a name to be set "
            "via the 'view-name' parameter"));
  }

  // Test check for name of the view (empty).
  {
    auto request = makePostRequest(
        "/?cmd=write-materialized-view&view-name=&access-token=accessToken",
        "application/sparql-query", simpleWriteQuery_);
    AD_EXPECT_THROW_WITH_MESSAGE(
        responseBodyAsJson(
            makeServerForTesting(testIndexBase_).process(request)),
        ::testing::HasSubstr("The name for the view may not be empty"));
  }

  // Delete a materialized view through a simulated HTTP GET request.
  {
    clearLog();
    ASSERT_TRUE(ql::filesystem::exists(
        absl::StrCat(testIndexBase_, ".view.testViewFromHTTP2.viewinfo.json")));
    auto request = makeGetRequest(
        "/?cmd=delete-materialized-view&view-name=testViewFromHTTP2"
        "&access-token=accessToken");
    auto response = responseBodyAsJson(
        makeServerForTesting(testIndexBase_).process(request));

    // Check HTTP response.
    ASSERT_TRUE(response.has_value());
    ASSERT_TRUE(response.value().contains("materialized-view-deleted"));
    EXPECT_EQ(response.value()["materialized-view-deleted"],
              "testViewFromHTTP2");

    // The view's files have been deleted.
    EXPECT_FALSE(ql::filesystem::exists(
        absl::StrCat(testIndexBase_, ".view.testViewFromHTTP2.viewinfo.json")));
    EXPECT_THAT(log_.str(),
                ::testing::HasSubstr(
                    "Materialized view \"testViewFromHTTP2\" deleted"));
  }

  // `delete-materialized-view` doesn't take a query, so combining it with one
  // is rejected instead of silently ignoring the query.
  {
    auto request = makeGetRequest(
        "/?cmd=delete-materialized-view&view-name=testViewFromHTTP"
        "&access-token=accessToken"
        "&query=SELECT%20*%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D");
    expectHttpError(
        [&] {
          responseBodyAsJson(
              makeServerForTesting(testIndexBase_).process(request));
        },
        http::status::bad_request,
        ::testing::HasSubstr("cmd=delete-materialized-view does not accept "
                             "an additional query or update"));
  }

  // Test access token check for deletion.
  {
    auto request = makeGetRequest(
        "/?cmd=delete-materialized-view&view-name=testViewFromHTTP");
    expectRequiresValidAccessToken("delete-materialized-view", [&] {
      makeServerForTesting(testIndexBase_).process(request);
    });
  }
}
#endif  // __EMSCRIPTEN__

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, Deletion) {
  MaterializedViewsManager manager{testIndexBase_};
  auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);

  // Write and load a view, then delete it.
  manager.writeViewToDisk("testView1", plan);
  EXPECT_NE(manager.getView("testView1", nullptr), nullptr);
  EXPECT_TRUE(manager.isViewLoaded("testView1"));

  manager.deleteView("testView1");

  // The view is unloaded and all of its files are gone.
  EXPECT_FALSE(manager.isViewLoaded("testView1"));
  for (std::string_view suffix : VIEW_ALL_SUFFIXES) {
    EXPECT_FALSE(ql::filesystem::exists(
        absl::StrCat(testIndexBase_, ".view.testView1", suffix)));
  }

  // A view with the same name can be written again afterwards.
  manager.writeViewToDisk("testView1", plan);
  EXPECT_NE(manager.getView("testView1", nullptr), nullptr);

  // Deleting a non-existent view throws.
  AD_EXPECT_THROW_WITH_MESSAGE(
      manager.deleteView("doesNotExist"),
      ::testing::HasSubstr(
          "The materialized view 'doesNotExist' does not exist."));

  // Deleting with an invalid name throws.
  AD_EXPECT_THROW_WITH_MESSAGE(
      manager.deleteView("invalid name!"),
      ::testing::HasSubstr("is not a valid name for a materialized view"));
}

// _____________________________________________________________________________
// Once the on-disk files of a manager have been retired (because an index
// rebuild moved the files of the corresponding index away), no view file may be
// created or deleted anymore, see
// `MaterializedViewsManager::retireOnDiskFiles`. Views that are already loaded
// stay usable, so that queries that still hold a snapshot of the old index can
// finish.
TEST_F(MaterializedViewsTest, RetireOnDiskFiles) {
  MaterializedViewsManager manager{testIndexBase_};
  auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);

  // The view written below deliberately outlives the retirement (a retired
  // manager must not delete it anymore), so its files have to be removed here.
  // `testViewAfterRetirement` must never be created at all, but remove it too
  // so that a failing expectation below does not leave files behind for the
  // other tests on this index.
  auto cleanUp = absl::Cleanup{[this]() {
    for (std::string_view name :
         {".view.testViewRetired", ".view.testViewAfterRetirement"}) {
      for (std::string_view suffix : VIEW_ALL_SUFFIXES) {
        ql::filesystem::remove(absl::StrCat(testIndexBase_, name, suffix));
      }
    }
  }};

  manager.writeViewToDisk("testViewRetired", plan);
  EXPECT_NE(manager.getView("testViewRetired", nullptr), nullptr);

  manager.retireOnDiskFiles();
  // Retiring twice is a no-op.
  manager.retireOnDiskFiles();

  AD_EXPECT_THROW_WITH_MESSAGE(
      manager.writeViewToDisk("testViewAfterRetirement", plan),
      ::testing::HasSubstr(
          "Cannot write the materialized view 'testViewAfterRetirement' "
          "because the files of the index it belongs to have been moved away"));
  EXPECT_FALSE(ql::filesystem::exists(absl::StrCat(
      testIndexBase_, ".view.testViewAfterRetirement", VIEW_INFO_SUFFIX)));

  AD_EXPECT_THROW_WITH_MESSAGE(
      manager.deleteView("testViewRetired"),
      ::testing::HasSubstr("Cannot delete the materialized view "
                           "'testViewRetired' because the files of the index "
                           "it belongs to have been moved away"));
  // In particular, the files of the view were not deleted, and the loaded view
  // is still available.
  EXPECT_TRUE(ql::filesystem::exists(
      absl::StrCat(testIndexBase_, ".view.testViewRetired", VIEW_INFO_SUFFIX)));
  EXPECT_TRUE(manager.isViewLoaded("testViewRetired"));
  EXPECT_NE(manager.getView("testViewRetired", nullptr), nullptr);
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, DeletionFailureThrows) {
  MaterializedViewsManager manager{testIndexBase_};
  auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
  manager.writeViewToDisk("testViewBroken", plan);

  // Replace the view's metadata file by a nonempty directory: the existence
  // check still passes (the path exists), but deleting the "file" fails.
  auto metadataFilename =
      absl::StrCat(testIndexBase_, ".view.testViewBroken", VIEW_INFO_SUFFIX);
  ql::filesystem::remove(metadataFilename);
  ql::filesystem::create_directory(metadataFilename);
  ad_utility::makeOfstream(absl::StrCat(metadataFilename, "/dummy.txt")) << "x";

  AD_EXPECT_THROW_WITH_MESSAGE(manager.deleteView("testViewBroken"),
                               ::testing::HasSubstr("Failed to delete file"));

  // Clean up the remains of the broken view.
  ql::filesystem::remove_all(metadataFilename);
  for (std::string_view suffix : VIEW_ALL_SUFFIXES) {
    ql::filesystem::remove(
        absl::StrCat(testIndexBase_, ".view.testViewBroken", suffix));
  }
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, libqleverDeleteMaterializedView) {
  const std::string metadataFilename =
      absl::StrCat(testIndexBase_, ".view.viewToDelete.viewinfo.json");
  qlv().writeMaterializedView("viewToDelete", simpleWriteQuery_);
  EXPECT_TRUE(ql::filesystem::exists(metadataFilename));

  qlv().deleteMaterializedView("viewToDelete");
  EXPECT_FALSE(ql::filesystem::exists(metadataFilename));
  EXPECT_FALSE(qlv().isMaterializedViewLoaded("viewToDelete"));
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTestLarge, LazyScan) {
  // Write a simple view, inflated 10x using cartesian product with a values
  // clause.
  auto writePlan = qlv().parseAndPlanQuery(
      "SELECT * { ?s ?p ?o ."
      " VALUES ?g { 1 2 3 4 5 6 7 8 9 10 } }");
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk("testView1", writePlan);
  auto view = manager.getView("testView1", nullptr);
  using ViewQuery = parsedQuery::MaterializedViewQuery;

  // Run a simple query and consume its result lazily.
  {
    ViewQuery query{SparqlTriple{Variable{"?s"},
                                 ad_utility::triple_component::Iri::fromIriref(
                                     "<https://qlever.cs.uni-freiburg.de/"
                                     "materializedView/testView1-o>"),
                                 Variable{"?o"}}};
    auto qec = getQec();
    auto scan = manager.makeIndexScan(qec.get(), query);
    auto res = scan->getResult(true, ComputationMode::LAZY_IF_SUPPORTED);
    size_t numRows = 0;
    size_t numBlocks = 0;

    ASSERT_FALSE(res->isFullyMaterialized());

    for (const auto& [idTable, localVocab] : res->idTables()) {
      EXPECT_TRUE(localVocab.empty());
      EXPECT_EQ(idTable.numColumns(), 2);
      numRows += idTable.numRows();
      ++numBlocks;
    }

    EXPECT_EQ(numRows, 20 * numFakeSubjects_);
    AD_LOG_INFO << "Lazy scan had " << numRows << " rows from " << numBlocks
                << " block(s)" << std::endl;

    EXPECT_THAT(scan->getCacheKey(), ::testing::HasSubstr("testView1"));
    EXPECT_THAT(scan->getDescriptor(), ::testing::HasSubstr("testView1"));
  }

  // Regression test for `COUNT(*)`.
  {
    auto plannedQuery = qlv().parseAndPlanQuery(
        "SELECT (COUNT(*) AS ?cnt) { ?s "
        "<https://qlever.cs.uni-freiburg.de/materializedView/testView1-o> ?o "
        "}");
    auto& qet = plannedQuery.queryExecutionTree();
    auto res = qet.getResult();
    ASSERT_TRUE(res->isFullyMaterialized());
    auto col = qet.getVariableColumn(Variable{"?cnt"});
    auto count = res->idTableView().at(0, col);
    ASSERT_TRUE(count.getDatatype() == Datatype::Int);
    EXPECT_EQ(count.getInt(), 20 * numFakeSubjects_);
  }
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTestLarge, Multiplicities) {
  // The view has 200'000 rows: 2 distinct predicates, 10'000 distinct
  // subjects, 10'001 distinct objects and 10 distinct values of `?g`.
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk(
      "multView",
      qlv().parseAndPlanQuery("SELECT ?p ?s ?o ?g { ?s ?p ?o . "
                              "VALUES ?g { 1 2 3 4 5 6 7 8 9 10 } }"));
  auto qec = getQec();
  using ViewQuery = parsedQuery::MaterializedViewQuery;
  using V = Variable;

  // Return the multiplicity of the given variable in the result of `scan`.
  auto multiplicity = [](IndexScan& scan, const V& var) {
    return scan.getMultiplicity(
        scan.getExternallyVisibleVariableColumns().at(var).columnIndex_);
  };

  // The number of distinct values of each column is stored in the info JSON.
  // The first column is exact, the others are estimated.
  auto filename =
      absl::StrCat(testIndexBase_, ".view.multView", VIEW_INFO_SUFFIX);
  nlohmann::json viewInfo;
  ad_utility::makeIfstream(filename) >> viewInfo;
  const auto& columns = viewInfo.at("columns");
  EXPECT_EQ(columns.at(0).at("num_distinct").get<size_t>(), 2);
  EXPECT_NEAR(columns.at(1).at("num_distinct").get<size_t>(), 10'000, 100);
  EXPECT_NEAR(columns.at(2).at("num_distinct").get<size_t>(), 10'001, 100);
  EXPECT_EQ(columns.at(3).at("num_distinct").get<size_t>(), 10);

  // The number of distinct values is loaded with the view.
  auto view = manager.getView("multView", nullptr);
  EXPECT_THAT(view->numDistinct(0), ::testing::Optional(2));
  EXPECT_NEAR(view->numDistinct(1).value(), 10'000, 100);
  EXPECT_NEAR(view->numDistinct(2).value(), 10'001, 100);
  EXPECT_THAT(view->numDistinct(3), ::testing::Optional(10));
  EXPECT_EQ(view->numDistinct(4), std::nullopt);

  // All columns variable: the multiplicities of the whole view.
  {
    auto scan =
        manager.makeIndexScan(qec.get(), ViewQuery{"multView",
                                                   {{V{"?p"}, V{"?P"}},
                                                    {V{"?s"}, V{"?S"}},
                                                    {V{"?o"}, V{"?O"}},
                                                    {V{"?g"}, V{"?G"}}}});
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?P"}), 100'000);
    EXPECT_NEAR(multiplicity(*scan, V{"?S"}), 20, 0.2);
    EXPECT_NEAR(multiplicity(*scan, V{"?O"}), 20, 0.2);
    EXPECT_NEAR(multiplicity(*scan, V{"?G"}), 20'000, 200);
  }

  // Regression test: A prefiltered copy of a scan (the size estimate of which
  // is only set after construction) has the correct multiplicities. As the
  // prefilter has to be on the first column, use a view with integers there.
  {
    manager.writeViewToDisk(
        "multViewNum",
        qlv().parseAndPlanQuery("SELECT ?o ?s ?g { ?s <p2> ?o . "
                                "VALUES ?g { 1 2 3 4 5 6 7 8 9 10 } }"));
    auto scan = manager.makeIndexScan(
        qec.get(),
        ViewQuery{
            "multViewNum",
            {{V{"?o"}, V{"?O"}}, {V{"?s"}, V{"?S"}}, {V{"?g"}, V{"?G"}}}});
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?G"}), 10'000);
    using namespace makeFilterExpression;
    using namespace filterHelper;
    std::vector<sparqlExpression::PrefilterExprVariablePair> prefilters;
    prefilters.push_back(pr(ge(ValueId::makeFromInt(10'000)), Variable{"?O"}));
    auto prefiltered =
        scan->getUpdatedQueryExecutionTreeWithPrefilterApplied(prefilters);
    ASSERT_TRUE(prefiltered.has_value());
    auto& prefilteredScan =
        dynamic_cast<IndexScan&>(*prefiltered.value()->getRootOperation());
    EXPECT_LT(prefilteredScan.getSizeEstimate(), scan->getSizeEstimate());
    EXPECT_GT(prefilteredScan.getSizeEstimate(), 10'000);
    EXPECT_FLOAT_EQ(multiplicity(prefilteredScan, V{"?G"}),
                    prefilteredScan.getSizeEstimate() / 10.0f);

    // Fixed first column with a small relation (10 rows: one subject, 10
    // values of `?g`), which shares its block with other relations: The size
    // estimate of the scan is only a rough guess, but the multiplicities are
    // computed using the exact number of rows of the relation.
    auto smallScan = manager.makeIndexScan(
        qec.get(), ViewQuery{"multViewNum",
                             {{V{"?o"}, TripleComponent{int64_t{2}}},
                              {V{"?s"}, V{"?S"}},
                              {V{"?g"}, V{"?G"}}}});
    EXPECT_GT(smallScan->getSizeEstimate(), 10);
    EXPECT_FLOAT_EQ(multiplicity(*smallScan, V{"?S"}), 10);
    EXPECT_FLOAT_EQ(multiplicity(*smallScan, V{"?G"}), 1);

    // Fixed first column and prefiltered second column: The multiplicities
    // are based on the (smaller) size estimate of the prefiltered scan, not on
    // the number of rows of the whole relation.
    manager.writeViewToDisk(
        "multViewPO",
        qlv().parseAndPlanQuery("SELECT ?p ?o ?s ?g { ?s ?p ?o . "
                                "VALUES ?g { 1 2 3 4 5 6 7 8 9 10 } }"));
    auto relationScan =
        manager.makeIndexScan(qec.get(), ViewQuery{"multViewPO",
                                                   {{V{"?p"}, iri("<p2>")},
                                                    {V{"?o"}, V{"?O"}},
                                                    {V{"?s"}, V{"?S"}},
                                                    {V{"?g"}, V{"?G"}}}});
    EXPECT_EQ(relationScan->getSizeEstimate(), 100'000);
    EXPECT_FLOAT_EQ(multiplicity(*relationScan, V{"?G"}), 10'000);
    auto prefilteredRelation =
        relationScan->getUpdatedQueryExecutionTreeWithPrefilterApplied(
            prefilters);
    ASSERT_TRUE(prefilteredRelation.has_value());
    auto& prefilteredRelationScan = dynamic_cast<IndexScan&>(
        *prefilteredRelation.value()->getRootOperation());
    EXPECT_LT(prefilteredRelationScan.getSizeEstimate(), 100'000);
    EXPECT_FLOAT_EQ(multiplicity(prefilteredRelationScan, V{"?G"}),
                    prefilteredRelationScan.getSizeEstimate() / 10.0f);
  }

  // Fixed first column with a small relation: the multiplicity of the third
  // column is exact, even if the column is not distributed uniformly over the
  // view (here `?o` is constant within each of the relations of 10 rows, but
  // has 10'000 distinct values in the whole view).
  {
    manager.writeViewToDisk(
        "multViewSmall",
        qlv().parseAndPlanQuery("SELECT ?s ?g ?o { ?s <p2> ?o . "
                                "VALUES ?g { 1 2 3 4 5 6 7 8 9 10 } }"));
    auto scan = manager.makeIndexScan(
        qec.get(),
        ViewQuery{
            "multViewSmall",
            {{V{"?s"}, iri("<s1>")}, {V{"?g"}, V{"?G"}}, {V{"?o"}, V{"?O"}}}});
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?G"}), 1);
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?O"}), 10);
  }

  // Fixed first column with a small relation that fills a large part of its
  // block (20'000 of 60'000 rows, the view is written with blocks that are
  // large enough for that): the size estimate of the scan (a fixed fraction of
  // the block) is smaller than the relation, but the multiplicity of the
  // additional column `?o` is computed from the exact number of rows of the
  // relation (about 10'001 distinct values of `?o` in the whole view).
  {
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::materializedViewRowsPerBlock_>(
        DEFAULT_INDEX_ROWS_PER_BLOCK);
    manager.writeViewToDisk(
        "multViewG", qlv().parseAndPlanQuery("SELECT ?g ?s ?p ?o { ?s ?p ?o . "
                                             "VALUES ?g { 1 2 3 } }"));
    auto scan = manager.makeIndexScan(
        qec.get(), ViewQuery{"multViewG",
                             {{V{"?g"}, TripleComponent{int64_t{1}}},
                              {V{"?s"}, V{"?S"}},
                              {V{"?p"}, V{"?P"}},
                              {V{"?o"}, V{"?O"}}}});
    EXPECT_LT(scan->getSizeEstimate(), 20'000);
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?S"}), 2);
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?P"}), 10'000);
    EXPECT_NEAR(multiplicity(*scan, V{"?O"}), 2, 0.05);
  }

  // Fixed first column: the second column is exact (from the metadata of the
  // relation), the others are estimated from the size of the relation and the
  // number of distinct values in the whole view. The latter is exact for `?G`,
  // which is distributed uniformly, but not for `?O`, which is constant in the
  // relation of `<p1>`.
  {
    auto scan =
        manager.makeIndexScan(qec.get(), ViewQuery{"multView",
                                                   {{V{"?p"}, iri("<p1>")},
                                                    {V{"?s"}, V{"?S"}},
                                                    {V{"?o"}, V{"?O"}},
                                                    {V{"?g"}, V{"?G"}}}});
    EXPECT_EQ(scan->getSizeEstimate(), 100'000);
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?S"}), 10);
    EXPECT_NEAR(multiplicity(*scan, V{"?O"}), 10, 0.1);
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?G"}), 10'000);
  }

  // Fixed first and second column: the same estimate, based on the
  // (block-based, thus rough) size estimate of the scan.
  {
    auto scan =
        manager.makeIndexScan(qec.get(), ViewQuery{"multView",
                                                   {{V{"?p"}, iri("<p1>")},
                                                    {V{"?s"}, iri("<s1>")},
                                                    {V{"?g"}, V{"?G"}}}});
    EXPECT_FLOAT_EQ(multiplicity(*scan, V{"?G"}),
                    std::max(1.0f, scan->getSizeEstimate() / 10.0f));
  }

  // Views written without distinct counts (by older versions of QLever) have
  // multiplicity `1.0` for all columns.
  {
    for (auto& column : viewInfo.at("columns")) {
      column.erase("num_distinct");
    }
    ad_utility::makeOfstream(filename) << viewInfo.dump();
    auto oldView =
        std::make_shared<MaterializedView>(testIndexBase_, "multView");
    oldView->connectPermutationBackReference();
    for (ColumnIndex col = 0; col < 4; ++col) {
      EXPECT_EQ(oldView->numDistinct(col), std::nullopt);
    }
    auto scan =
        oldView->makeIndexScan(qec.get(), ViewQuery{"multView",
                                                    {{V{"?p"}, V{"?P"}},
                                                     {V{"?s"}, V{"?S"}},
                                                     {V{"?o"}, V{"?O"}},
                                                     {V{"?g"}, V{"?G"}}}});
    for (const auto& var : {V{"?P"}, V{"?S"}, V{"?O"}, V{"?G"}}) {
      EXPECT_FLOAT_EQ(multiplicity(*scan, var), 1.0f);
    }
  }
}

// Test that a view is written with the number of rows per block given by the
// runtime parameter `materialized-view-rows-per-block`, and that a scan of the
// view knows this number.
TEST_F(MaterializedViewsTestLarge, RowsPerBlock) {
  // A view with 200'000 rows (two predicates with 100'000 rows each), written
  // with 1000 rows per block.
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::materializedViewRowsPerBlock_>(1000);
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk(
      "blocksView",
      qlv().parseAndPlanQuery("SELECT ?p ?s ?o ?g { ?s ?p ?o . "
                              "VALUES ?g { 1 2 3 4 5 6 7 8 9 10 } }"));
  auto qec = getQec();
  using ViewQuery = parsedQuery::MaterializedViewQuery;
  const ViewQuery viewQuery{"blocksView",
                            {{V{"?p"}, V{"?P"}}, {V{"?s"}, V{"?S"}}}};

  // The view has 200 blocks of 1000 rows, although the index has a different
  // number of rows per block.
  auto view = manager.getView("blocksView", nullptr);
  const auto& blocks = view->permutation()->metaData().blockData();
  EXPECT_NE(qec->getIndex().rowsPerBlock(), 1000u);
  EXPECT_EQ(blocks.size(), 200u);
  EXPECT_THAT(blocks, ::testing::Each(
                          AD_FIELD(CompressedBlockMetadata, numRows_, 1000u)));

  // The number of rows per block is stored in the info JSON, loaded with the
  // view, and known to a scan of the view.
  auto filename =
      absl::StrCat(testIndexBase_, ".view.blocksView", VIEW_INFO_SUFFIX);
  nlohmann::json viewInfo;
  ad_utility::makeIfstream(filename) >> viewInfo;
  EXPECT_EQ(viewInfo.at("rows_per_block").get<size_t>(), 1000u);
  EXPECT_THAT(view->rowsPerBlock(), ::testing::Optional(1000u));
  EXPECT_EQ(manager.makeIndexScan(qec.get(), viewQuery)->rowsPerBlock(), 1000u);

  // A view written by an older version of QLever (without the `rows_per_block`
  // entry in its info JSON) has the number of rows per block of the index.
  viewInfo.erase("rows_per_block");
  ad_utility::makeOfstream(filename) << viewInfo.dump();
  auto oldView =
      std::make_shared<MaterializedView>(testIndexBase_, "blocksView");
  oldView->connectPermutationBackReference();
  EXPECT_EQ(oldView->rowsPerBlock(), std::nullopt);
  EXPECT_EQ(oldView->makeIndexScan(qec.get(), viewQuery)->rowsPerBlock(),
            qec->getIndex().rowsPerBlock());
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, BindToColumnMap) {
  const auto emptyMap = makeVariableToColumnMap();
  qlv().writeMaterializedView("testView1", simpleWriteQuery_);
  MaterializedViewsManager manager{testIndexBase_};
  auto view = manager.getView("testView1", nullptr);
  EXPECT_TRUE(view->parsedQuery().has_value());

  // `BIND` is contained.
  {
    auto expr = sparqlExpression::SparqlExpressionPimpl{
        std::make_shared<sparqlExpression::IdExpression>(
            ValueId::makeFromInt(1)),
        "1"};
    auto cacheKey = expr.getCacheKey(emptyMap);
    EXPECT_THAT(view->lookupBindTargetColumn(cacheKey),
                ::testing::Optional(::testing::Eq(3)));
  }

  // `BIND` is not contained.
  {
    auto expr = sparqlExpression::SparqlExpressionPimpl{
        std::make_shared<sparqlExpression::IdExpression>(
            ValueId::makeFromDouble(5.0)),
        "5.0"};
    auto cacheKey = expr.getCacheKey(emptyMap);
    EXPECT_FALSE(view->lookupBindTargetColumn(cacheKey).has_value());
  }

  // Variable in `BIND` must be mapped to the correct column by the caller.
  qlv().writeMaterializedView("testView2", R"(
    SELECT ?s ?p ?o ?g {
      ?s ?p ?o .
      BIND(?o AS ?g)
    }
  )");
  auto view2 = manager.getView("testView2", nullptr);
  {
    auto expr = sparqlExpression::SparqlExpressionPimpl{
        std::make_shared<sparqlExpression::VariableExpression>(V{"?x"}), "?x"};

    // `BIND` is found using correct mapping despite different variable name.
    auto correctVarToCol =
        makeVariableToColumnMap({{V{"?x"}, makeAlwaysDefinedColumn(2)}});
    auto cacheKey1 = expr.getCacheKey(correctVarToCol);
    EXPECT_THAT(view2->lookupBindTargetColumn(cacheKey1),
                ::testing::Optional(::testing::Eq(3)));

    // `BIND` is not found with different column index.
    auto wrongVarToCol =
        makeVariableToColumnMap({{V{"?x"}, makeAlwaysDefinedColumn(1)}});
    auto cacheKey2 = expr.getCacheKey(wrongVarToCol);
    EXPECT_FALSE(view2->lookupBindTargetColumn(cacheKey2).has_value());
  }
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, NoDuplicateRemovalOnScan) {
  // Test that rows from materialized views are not implicitly deduplicated when
  // scanning. If the first three columns have duplicates (differing only in an
  // unselected additional column), all rows should be returned.

  // Write a view where each row is duplicated with two different values of
  // the fourth column `?x`.
  const std::string dupQuery =
      "SELECT ?s ?p ?o ?g { ?s ?p ?o . VALUES ?g { 1 2 } }";
  qlv().writeMaterializedView("dupView", dupQuery);

  // Base case: Query the view selecting all 4 columns: we expect exactly the
  // original result.
  auto allColsExpected =
      getQueryResultAsIdTable(dupQuery + " INTERNAL SORT BY ?s ?p ?o ?g");
  auto allColsResult = getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
      SERVICE view:dupView {
        _:config view:column-s ?s ;
                 view:column-p ?p ;
                 view:column-o ?o ;
                 view:column-g ?g .
      }
    }
  )");
  EXPECT_THAT(allColsResult, matchesIdTable(allColsExpected));

  // No-deduplication case: Select only the first 3 columns, but expect each of
  // them twice.
  auto numRowsDedup =
      getQueryResultAsIdTable("SELECT ?s ?p ?o { ?s ?p ?o }").numRows();
  auto threeColsExpected = getQueryResultAsIdTable(
      "SELECT ?s ?p ?o { ?s ?p ?o . VALUES ?g { 1 2 } } "
      "INTERNAL SORT BY ?s ?p ?o");
  auto threeColsResult = getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
      SERVICE view:dupView {
        _:config view:column-s ?s ;
                 view:column-p ?p ;
                 view:column-o ?o .
      }
    }
  )");
  EXPECT_EQ(threeColsResult.numRows(), 2 * numRowsDedup);
  EXPECT_THAT(threeColsResult, matchesIdTable(threeColsExpected));

  // Graph column regression from #2708: Previously the graph column would
  // overwrite an additional column if it was not selected.
  {
    qlv().writeMaterializedView("graphColRegression", R"(
      SELECT ?a ?b ?c ?d ?e {
        VALUES (?a ?b ?c ?d ?e) {
          (1 2 3 4 5)
          (11 12 13 14 15)
        }
      }
    )");
    auto res = getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?e {
        SERVICE view:graphColRegression {
          [
            view:column-a 1 ;
            view:column-e ?e
          ]
        }
      }
    )");
    // If we always select the graph column, but do not read it into a dummy
    // variable, we would get `4` instead of `5` here.
    auto expected = getQueryResultAsIdTable("SELECT (5 AS ?e) {}");
    EXPECT_THAT(res, matchesIdTable(expected));
  }
}

// Test that a view whose defining query is sorted on the first three columns
// only is still stored sorted on its fourth column, which a scan of the view
// reports as sorted.
TEST_F(MaterializedViewsTest, FourthColumnSortedForResultSortedOnThree) {
  // A view with four columns, the defining query of which is sorted on the
  // first three columns only, with each row repeated for `?x` = 2, 1, 2.
  qlv().writeMaterializedView(
      "sortedOnThree",
      "SELECT * { SELECT ?s ?p ?o ?x { ?s ?p ?o . VALUES ?x { 2 1 2 } } "
      "INTERNAL SORT BY ?s ?p ?o }");

  // A scan of all columns of the view returns the rows sorted by all four
  // columns.
  auto expected = getQueryResultAsIdTable(
      "SELECT ?s ?p ?o ?x { ?s ?p ?o . VALUES ?x { 2 1 2 } } "
      "INTERNAL SORT BY ?s ?p ?o ?x");
  auto result = getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
      SERVICE view:sortedOnThree {
        _:config view:column-s ?s ;
                 view:column-p ?p ;
                 view:column-o ?o ;
                 view:column-x ?x .
      }
    }
  )");
  EXPECT_THAT(result, matchesIdTable(expected));
}

// Test that a view is stored sorted by all its columns and that a scan of the
// view reports the longest sorted prefix of its columns.
TEST_F(MaterializedViewsTest, SortedOnAllColumns) {
  // A view with five columns, the defining query of which is sorted on the
  // first four columns only, with each row repeated for `?y` = 2, 1, 2.
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk(
      "sortedOnAll", qlv().parseAndPlanQuery(
                         "SELECT ?s ?p ?o ?x ?y { ?s ?p ?o . VALUES ?x { 1 } "
                         "VALUES ?y { 2 1 2 } } INTERNAL SORT BY ?s ?p ?o ?x"));
  auto qec = getQec();
  using ViewQuery = parsedQuery::MaterializedViewQuery;
  const ViewQuery::RequestedColumns allColumns{{V{"?s"}, V{"?S"}},
                                               {V{"?p"}, V{"?P"}},
                                               {V{"?o"}, V{"?O"}},
                                               {V{"?x"}, V{"?X"}},
                                               {V{"?y"}, V{"?Y"}}};

  // Return the variables by which the result of `scan` is sorted, in order.
  auto sortedOn = [](const IndexScan& scan) {
    const auto& varToCol = scan.getExternallyVisibleVariableColumns();
    std::vector<V> result;
    for (ColumnIndex col : scan.getResultSortedOn()) {
      auto it = ql::ranges::find(varToCol, col, [](const auto& varAndCol) {
        return varAndCol.second.columnIndex_;
      });
      result.push_back(it->first);
    }
    return result;
  };

  // A scan of all columns returns the rows sorted by all five columns.
  auto expected = getQueryResultAsIdTable(
      "SELECT ?s ?p ?o ?x ?y { ?s ?p ?o . VALUES ?x { 1 } "
      "VALUES ?y { 2 1 2 } } INTERNAL SORT BY ?s ?p ?o ?x ?y");
  auto result = getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
      SERVICE view:sortedOnAll {
        _:config view:column-s ?s ;
                 view:column-p ?p ;
                 view:column-o ?o ;
                 view:column-x ?x ;
                 view:column-y ?y .
      }
    }
  )");
  EXPECT_THAT(result, matchesIdTable(expected));

  // A scan of all columns is sorted by all of them.
  auto scan =
      manager.makeIndexScan(qec.get(), ViewQuery{"sortedOnAll", allColumns});
  EXPECT_THAT(sortedOn(*scan), ::testing::ElementsAre(V{"?S"}, V{"?P"}, V{"?O"},
                                                      V{"?X"}, V{"?Y"}));

  // A scan without the fourth column is only sorted by the first three.
  scan = manager.makeIndexScan(qec.get(), ViewQuery{"sortedOnAll",
                                                    {{V{"?s"}, V{"?S"}},
                                                     {V{"?p"}, V{"?P"}},
                                                     {V{"?o"}, V{"?O"}},
                                                     {V{"?y"}, V{"?Y"}}}});
  EXPECT_THAT(sortedOn(*scan),
              ::testing::ElementsAre(V{"?S"}, V{"?P"}, V{"?O"}));

  // A view written by an older version of QLever (without the
  // `sorted_on_all_columns` entry in its info JSON) is only sorted by the first
  // four columns.
  auto filename =
      absl::StrCat(testIndexBase_, ".view.sortedOnAll", VIEW_INFO_SUFFIX);
  nlohmann::json viewInfo;
  ad_utility::makeIfstream(filename) >> viewInfo;
  EXPECT_TRUE(viewInfo.at("sorted_on_all_columns").get<bool>());
  viewInfo.erase("sorted_on_all_columns");
  ad_utility::makeOfstream(filename) << viewInfo.dump();
  auto oldView =
      std::make_shared<MaterializedView>(testIndexBase_, "sortedOnAll");
  oldView->connectPermutationBackReference();
  EXPECT_FALSE(oldView->isSortedOnAllColumns());
  scan =
      oldView->makeIndexScan(qec.get(), ViewQuery{"sortedOnAll", allColumns});
  EXPECT_THAT(sortedOn(*scan),
              ::testing::ElementsAre(V{"?S"}, V{"?P"}, V{"?O"}, V{"?X"}));
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, DistinctIsNotDroppedForViewScan) {
  // For a regular `IndexScan`, a `DISTINCT` over all of the scan's columns is a
  // no-op, because duplicate triples are removed while scanning. For a scan of
  // a materialized view this deduplication does not happen (see
  // `NoDuplicateRemovalOnScan` above), so the `DISTINCT` must not be dropped.

  // Write a view in which every triple occurs twice, once for each of the two
  // values of the fourth column `?g` (which we do not select below).
  qlv().writeMaterializedView(
      "dupView", "SELECT ?s ?p ?o ?g { ?s ?p ?o . VALUES ?g { 1 2 } }");

  constexpr std::string_view distinctQuery = R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT DISTINCT * {
      SERVICE view:dupView {
        _:config view:column-s ?s ;
                 view:column-p ?p ;
                 view:column-o ?o .
      }
    }
  )";

  // The `DISTINCT` is not a no-op here, so it has to be part of the query plan.
  qpExpect(qlv(), distinctQuery,
           h::Distinct({0, 1, 2}, ::testing::A<const QueryExecutionTree&>()));

  // Consequently the result contains every triple exactly once, and not twice
  // as the view scan itself does.
  auto expected = getQueryResultAsIdTable(
      "SELECT ?s ?p ?o { ?s ?p ?o } INTERNAL SORT BY ?s ?p ?o");
  EXPECT_THAT(getQueryResultAsIdTable(std::string{distinctQuery}),
              matchesIdTable(expected));
}

// Queries for testing `BIND` rewriting.
constexpr std::string_view bindWriteQuery =
    R"(
      PREFIX math: <http://www.w3.org/2005/xpath-functions/math#>
      SELECT ?s ?o ?b1 ?b2 ?b3 {
        ?s <p2> ?o .
        BIND(15 AS ?b1)
        BIND(2 * ?o + 1 AS ?b2)
        BIND(math:cos(?o - 1) + 4 AS ?b3)
      }
    )";

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, BindRewrite) {
  qlv().writeMaterializedView("bindView", std::string{bindWriteQuery});
  // Like `bindView`, but `?o` might be `UNDEF`.
  qlv().writeMaterializedView("undefBindView", R"(
    SELECT ?s ?o ?b2 {
      ?s <p1> ?x .
      OPTIONAL { ?s <p2> ?o }
      BIND(2 * ?o + 1 AS ?b2)
    }
  )");

  // We fix the first columns of the `IndexScan` matcher because we are only
  // interested in the additional columns. The number of columns after stripping
  // is 3, for S, P and one additional column.
  auto bindView = std::bind_front(&viewScan, "bindView", "?s", "?o",
                                  "?_ql_materialized_view_o", 3);
  // Matcher for a view scan with no additional columns.
  auto viewScanNoBind =
      viewScan("bindView", "?s", "?o", "?_ql_materialized_view_o", 2);

  using AC = std::vector<std::pair<ColumnIndex, Variable>>;

  // Simple `BIND` rewrites.
  {
    constexpr std::string_view simpleBind = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?bind {
        ?s view:bindView-o ?o .
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    qpExpect(qlv(), simpleBind, bindView(AC{{3, V{"?bind"}}}));

    auto actual = getQueryResultAsIdTable(std::string{simpleBind});
    auto expected = getQueryResultAsIdTable("SELECT (3 AS ?bind) {}");
    EXPECT_THAT(actual, matchesIdTable(expected));

    // No push down if query rewriting using materialized views is disabled.
    {
      auto cleanup = setRuntimeParameterForTest<
          &RuntimeParameters::enableMaterializedViewQueryRewrite_>(false);
      qpExpect(qlv(), simpleBind,
               h::Bind(viewScanNoBind, "2 * ?o + 1", V{"?bind"}));
    }
  }

  // A `BIND` is pushed down through a `Join` operation.
  {
    constexpr std::string_view bindThroughJoin = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?x ?o ?bind {
        {
          # Force the `JOIN` first, then the `BIND`.
          ?s <p1> ?x .
          ?s view:bindView-o ?o .
        }
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    qpExpect(qlv(), bindThroughJoin,
             h::Join(h::IndexScanFromStrings("?s", "<p1>", "?x"),
                     bindView(AC{{3, V{"?bind"}}})));
  }

  // A `BIND` is not pushed down through a `Join` if its target is hidden in
  // the `Join` by a subquery (with `strip-columns` disabled). Otherwise the
  // `BIND` would yield the values of the hidden `?bind` (here `"abc"`).
  {
    constexpr std::string_view bindTargetHidden = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?bind {
        { SELECT ?s ?o { ?s view:bindView-o ?o . ?s <p1> ?bind } }
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    auto actual = getQueryResultAsIdTable(std::string{bindTargetHidden});
    auto expected = getQueryResultAsIdTable("SELECT (3 AS ?bind) {}");
    EXPECT_THAT(actual, matchesIdTable(expected));
  }

  // A `BIND` is pushed down through a `Join` that is the root of a subquery.
  // The variable hidden by the subquery (here `?x`) stays hidden, so the `?x`
  // of the outer query is a different variable.
  {
    constexpr std::string_view hiddenVarInJoin = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?bind {
        { SELECT ?s ?o { ?s view:bindView-o ?o . ?s <p1> ?x } }
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    qpExpect(qlv(), hiddenVarInJoin,
             h::Join(h::IndexScanFromStrings("?s", "<p1>", "?x"),
                     bindView(AC{{3, V{"?bind"}}})));
    auto qet = qlv()
                   .parseAndPlanQuery(std::string{hiddenVarInJoin})
                   .sharedQueryExecutionTree();
    EXPECT_FALSE(qet->getVariableColumns().contains(V{"?x"}));

    constexpr std::string_view hiddenVarInJoinOuterUse = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?x ?bind {
        { SELECT ?s ?o { ?s view:bindView-o ?o . ?s <p1> ?x } }
        BIND(2 * ?o + 1 AS ?bind)
        ?s <p2> ?x
      }
    )";
    auto actual = getQueryResultAsIdTable(std::string{hiddenVarInJoinOuterUse});
    auto expected =
        getQueryResultAsIdTable("SELECT ?s ?x (3 AS ?bind) { ?s <p2> ?x }");
    EXPECT_THAT(actual, matchesIdTable(expected));
  }

  // A `BIND` is pushed down into a view scan that is the root of a subquery.
  // The variable hidden by the subquery (here `?x`) stays hidden.
  {
    constexpr std::string_view hiddenVarInScan = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?bind {
        { SELECT ?s { ?s view:bindView-o ?x } }
        BIND(15 AS ?bind)
      }
    )";
    qpExpect(qlv(), hiddenVarInScan,
             viewScan("bindView", "?s", "?x", "?bind", 3));
    auto qet = qlv()
                   .parseAndPlanQuery(std::string{hiddenVarInScan})
                   .sharedQueryExecutionTree();
    EXPECT_FALSE(qet->getVariableColumns().contains(V{"?x"}));
    auto actual = getQueryResultAsIdTable(std::string{hiddenVarInScan});
    auto expected =
        getQueryResultAsIdTable("SELECT ?s (15 AS ?bind) { ?s <p2> ?o }");
    EXPECT_THAT(actual, matchesIdTable(expected));
  }

  // A `BIND` is not pushed down into a view scan that already reads the target
  // into a column hidden by a subquery, or stripped away (with `strip-columns`
  // enabled).
  {
    constexpr std::string_view hiddenTargetInScan = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?bind {
        { SELECT ?s { ?s view:bindView-o ?bind } }
        BIND(15 AS ?bind)
      }
    )";
    auto expected = getQueryResultAsIdTable("SELECT (15 AS ?bind) {}");
    EXPECT_THAT(getQueryResultAsIdTable(std::string{hiddenTargetInScan}),
                matchesIdTable(expected));
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::stripColumns_>(true);
    EXPECT_THAT(getQueryResultAsIdTable(std::string{hiddenTargetInScan}),
                matchesIdTable(expected));
  }

  // A `BIND` is not pushed down if a variable of its expression (here `?o`) is
  // hidden by a subquery. The `?o` of the `BIND` is then unbound.
  {
    constexpr std::string_view hiddenExprVarInScan = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?bind {
        { SELECT ?s { ?s view:bindView-o ?o } }
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    auto expected = getQueryResultAsIdTable(
        "SELECT ?s ?bind { ?s <p2> ?o . BIND(2 * ?unbound + 1 AS ?bind) }");
    EXPECT_THAT(getQueryResultAsIdTable(std::string{hiddenExprVarInScan}),
                matchesIdTable(expected));

    constexpr std::string_view hiddenExprVarInJoin = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?bind {
        { SELECT ?s { ?s view:bindView-o ?o . ?s <p1> ?x } }
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    auto expectedJoin = getQueryResultAsIdTable(
        "SELECT ?s ?bind { ?s <p2> ?o . ?s <p1> ?x . "
        "BIND(2 * ?unbound + 1 AS ?bind) }");
    EXPECT_THAT(getQueryResultAsIdTable(std::string{hiddenExprVarInJoin}),
                matchesIdTable(expectedJoin));
  }

  // A `BIND` is pushed down if a variable of its expression (here `?b2`) is
  // visible but may be UNDEF (`?b2` is itself the result of a `BIND`).
  {
    qlv().writeMaterializedView(
        "chainView",
        "SELECT ?s ?o ?b2 ?b3 { ?s <p2> ?o . BIND(2 * ?o + 1 AS ?b2) "
        "BIND(?b2 + 1 AS ?b3) }");
    constexpr std::string_view chainedBind = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?b2 ?b3 {
        ?s view:chainView-b2 ?b2 .
        BIND(?b2 + 1 AS ?b3)
      }
    )";
    qpExpect(qlv(), chainedBind,
             viewScan("chainView", "?s", "?_ql_materialized_view_p", "?b2", 3,
                      AC{{3, V{"?b3"}}}));
    auto expected = getQueryResultAsIdTable(
        "SELECT ?s ?b2 ?b3 { ?s <p2> ?o . BIND(2 * ?o + 1 AS ?b2) "
        "BIND(?b2 + 1 AS ?b3) }");
    EXPECT_THAT(getQueryResultAsIdTable(std::string{chainedBind}),
                matchesIdTable(expected));
  }

  // A `BIND` is pushed down through a `SpatialJoin` operation.
  {
    constexpr std::string_view bindThroughSpatialJoin = R"(
      PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?o ?s2 ?o2 ?bind {
        {
          # Force the `SpatialJoin` first.
          ?s view:bindView-o ?o .
          ?s2 view:bindView-o ?o2 .
          FILTER(geof:metricDistance(?o, ?o2) <= 100)
        }
        BIND(2 * ?o2 + 1 AS ?bind)
      }
    )";
    auto viewScanWithBind =
        viewScan("bindView", "?s2", "?o2", "?_ql_materialized_view_o", 3,
                 AC{{3, V{"?bind"}}});
    qpExpect(qlv(), bindThroughSpatialJoin,
             h::spatialJoinFilterSubstitute(
                 100, -1, V{"?o"}, V{"?o2"}, std::nullopt,
                 PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN,
                 SpatialJoinType::WITHIN_DIST, std::nullopt,
                 // Matcher for left child of `SpatialJoin`: Scan on
                 // view without `BIND` push down.
                 viewScanNoBind,
                 // Matcher for right child of `SpatialJoin`: Scan on
                 // view with `BIND` push down due to matching variables.
                 viewScanWithBind));
  }

  // A `BIND` is not pushed down through a `SpatialJoin` if a variable of its
  // expression (here `?o2`) is hidden by a subquery.
  {
    constexpr std::string_view hiddenExprVarInSpatialJoin = R"(
      PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?o ?bind {
        {
          SELECT ?s ?o {
            ?s view:bindView-o ?o .
            ?s2 view:bindView-o ?o2 .
            FILTER(geof:metricDistance(?o, ?o2) <= 100)
          }
        }
        BIND(2 * ?o2 + 1 AS ?bind)
      }
    )";
    auto spatialJoin = h::spatialJoinFilterSubstitute(
        100, -1, V{"?o"}, V{"?o2"}, std::nullopt, PayloadVariables::all(),
        SpatialJoinAlgorithm::LIBSPATIALJOIN, SpatialJoinType::WITHIN_DIST,
        std::nullopt, viewScanNoBind,
        viewScan("bindView", "?s2", "?o2", "?_ql_materialized_view_o", 2));
    qpExpect(qlv(), hiddenExprVarInSpatialJoin,
             h::Bind(spatialJoin, "2 * ?o2 + 1", V{"?bind"}));

    // With `strip-columns` enabled, the subquery strips `?o2` away in a
    // `StripColumns` operation on top of the `SpatialJoin`.
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::stripColumns_>(true);
    qpExpect(
        qlv(), hiddenExprVarInSpatialJoin,
        h::Bind(h::MatchTypeAndOrderedChildren<::StripColumns>(spatialJoin),
                "2 * ?o2 + 1", V{"?bind"}));
  }

  // A `BIND` is not pushed down through a `SpatialJoin` if its target (here
  // `?d`) is the hidden distance variable of the `SpatialJoin` itself.
  {
    constexpr std::string_view hiddenTargetInSpatialJoin = R"(
      PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?o ?d {
        {
          SELECT ?s ?o {
            ?s view:bindView-o ?o .
            SERVICE spatialSearch: {
              _:config spatialSearch:algorithm spatialSearch:libspatialjoin ;
                       spatialSearch:left ?o ;
                       spatialSearch:right ?o2 ;
                       spatialSearch:joinType spatialSearch:within-dist ;
                       spatialSearch:maxDistance 100 ;
                       spatialSearch:bindDistance ?d .
              { ?s2 view:bindView-o ?o2 }
            }
          }
        }
        BIND(2 * ?o + 1 AS ?d)
      }
    )";
    qpExpect(
        qlv(), hiddenTargetInSpatialJoin,
        h::Bind(h::MatchTypeAndOrderedChildren<::SpatialJoin>(
                    viewScanNoBind, viewScan("bindView", "?s2", "?o2",
                                             "?_ql_materialized_view_o", 2)),
                "2 * ?o + 1", V{"?d"}));
  }

  // A `BIND` is not pushed down through a `SpatialJoin` if its target (here
  // `?s2`) is a variable of a child that the `SpatialJoin` drops, because it is
  // not one of the payload variables.
  {
    constexpr std::string_view droppedTargetInSpatialJoin = R"(
      PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?o ?s2 {
        {
          SELECT ?s ?o {
            ?s view:bindView-o ?o .
            SERVICE spatialSearch: {
              _:config spatialSearch:algorithm spatialSearch:libspatialjoin ;
                       spatialSearch:left ?o ;
                       spatialSearch:right ?o2 ;
                       spatialSearch:joinType spatialSearch:within-dist ;
                       spatialSearch:maxDistance 100 ;
                       spatialSearch:payload ?o2 .
              { ?s2 view:bindView-o ?o2 }
            }
          }
        }
        BIND(2 * ?o + 1 AS ?s2)
      }
    )";
    qpExpect(
        qlv(), droppedTargetInSpatialJoin,
        h::Bind(h::MatchTypeAndOrderedChildren<::SpatialJoin>(
                    viewScanNoBind, viewScan("bindView", "?s2", "?o2",
                                             "?_ql_materialized_view_o", 2)),
                "2 * ?o + 1", V{"?s2"}));
  }

  // A `BIND` pushed into the right child of a `SpatialJoin` with restricted
  // payload variables: its target becomes a payload variable, because the
  // `SpatialJoin` would drop the column otherwise.
  {
    constexpr std::string_view bindIntoPayloadChild = R"(
      PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?o ?o2 ?bind {
        ?s view:bindView-o ?o .
        SERVICE spatialSearch: {
          _:config spatialSearch:algorithm spatialSearch:libspatialjoin ;
                   spatialSearch:left ?o ;
                   spatialSearch:right ?o2 ;
                   spatialSearch:joinType spatialSearch:within-dist ;
                   spatialSearch:maxDistance 100 ;
                   spatialSearch:payload ?o2 .
          { ?s2 view:bindView-o ?o2 }
        }
        BIND(2 * ?o2 + 1 AS ?bind)
      }
    )";
    qpExpect(qlv(), bindIntoPayloadChild,
             h::spatialJoin(
                 100, -1, V{"?o"}, V{"?o2"}, std::nullopt,
                 PayloadVariables{std::vector{V{"?o2"}, V{"?bind"}}},
                 SpatialJoinAlgorithm::LIBSPATIALJOIN,
                 SpatialJoinType::WITHIN_DIST, std::nullopt, viewScanNoBind,
                 viewScan("bindView", "?s2", "?o2", "?_ql_materialized_view_o",
                          3, AC{{3, V{"?bind"}}})));
  }

  // A `BIND` that only uses variables of the left child of a `SpatialJoin` is
  // pushed into the left child.
  {
    constexpr std::string_view bindIntoLeftChild = R"(
      PREFIX spatialSearch: <https://qlever.cs.uni-freiburg.de/spatialSearch/>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ?s ?o ?o2 ?bind {
        ?s view:bindView-o ?o .
        SERVICE spatialSearch: {
          _:config spatialSearch:algorithm spatialSearch:libspatialjoin ;
                   spatialSearch:left ?o ;
                   spatialSearch:right ?o2 ;
                   spatialSearch:joinType spatialSearch:within-dist ;
                   spatialSearch:maxDistance 100 ;
                   spatialSearch:payload ?o2 .
          { ?s2 view:bindView-o ?o2 }
        }
        BIND(2 * ?o + 1 AS ?bind)
      }
    )";
    qpExpect(
        qlv(), bindIntoLeftChild,
        h::spatialJoin(
            100, -1, V{"?o"}, V{"?o2"}, std::nullopt,
            PayloadVariables{std::vector{V{"?o2"}}},
            SpatialJoinAlgorithm::LIBSPATIALJOIN, SpatialJoinType::WITHIN_DIST,
            std::nullopt, bindView(AC{{3, V{"?bind"}}}),
            viewScan("bindView", "?s2", "?o2", "?_ql_materialized_view_o", 2)));
  }

  // `cloneWithNewChildren` throws for operations that don't implement it.
  {
    auto plan = qlv().parseAndPlanQuery("SELECT * { ?s <p1> ?o }");
    AD_EXPECT_THROW_WITH_MESSAGE(
        plan.queryExecutionTree().getRootOperation()->cloneWithNewChildren(
            {{}, plan.queryExecutionContext().getAllocator()}),
        ::testing::HasSubstr("`cloneWithNewChildren` is not implemented"));
  }

  // The `2 * ?o + 1` expression.
  auto bindExpr = sparqlExpression::makeAddExpression(
      sparqlExpression::makeMultiplyExpression(
          std::make_unique<sparqlExpression::IdExpression>(
              ValueId::makeFromInt(2)),
          std::make_unique<sparqlExpression::VariableExpression>(V{"?o"})),
      std::make_unique<sparqlExpression::IdExpression>(
          ValueId::makeFromInt(1)));
  const parsedQuery::Bind bind{sparqlExpression::SparqlExpressionPimpl{
                                   std::move(bindExpr), "2 * ?o + 1"},
                               V{"?bind"}};

  // Trying to push down a `BIND` into a `SpatialJoin` which does not have its
  // children yet is not possible. But the child `nullptr` should not crash.
  {
    SpatialJoinConfiguration config{
        LibSpatialJoinConfig{SpatialJoinType::INTERSECTS}, V{"?a"}, V{"?b"}};
    auto plan = qlv().parseAndPlanQuery("SELECT * { ?s ?p ?o }");
    // `SpatialJoin` has no children.
    SpatialJoin sj{&plan.queryExecutionContext(), config, std::nullopt,
                   std::nullopt};
    EXPECT_FALSE(sj.makeTreeWithBindColumn(bind).has_value());
  }

  // A `BIND` is not pushed down into a `SpatialJoin` with only its left child.
  // The missing right child is skipped, and the left child does not contain
  // `?o` (here the right variable of the `SpatialJoin`, hence visible).
  {
    SpatialJoinConfiguration config{
        LibSpatialJoinConfig{SpatialJoinType::INTERSECTS}, V{"?x"}, V{"?o"}};
    auto plan = qlv().parseAndPlanQuery("SELECT * { ?s ?p ?x }");
    SpatialJoin sj{&plan.queryExecutionContext(), config,
                   plan.queryExecutionTree().clone(), std::nullopt};
    EXPECT_FALSE(sj.makeTreeWithBindColumn(bind).has_value());
  }

  // A `BIND` is pushed down through a `StripColumns` operation.
  const std::set<Variable> varsToKeep{V{"?o"}};
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-o ?o .
      }
    )");
    // `StripColumns` with a single column.
    auto stripCols = ad_utility::makeExecutionTree<StripColumns>(
        &plannedQuery.queryExecutionContext(),
        std::make_shared<QueryExecutionTree>(plannedQuery.queryExecutionTree()),
        varsToKeep);
    EXPECT_EQ(stripCols->getResultWidth(), 1);

    auto stripWithBind =
        stripCols->getRootOperation()->makeTreeWithBindColumn(bind);
    ASSERT_TRUE(stripWithBind.has_value());
    EXPECT_THAT(*stripWithBind.value(),
                h::RootOperation<StripColumns>(::testing::AllOf(
                    // The new `StripColumns` now includes the `BIND` column and
                    // therefore has two columns, while the old `StripColumns`
                    // only had one.
                    AD_PROPERTY(StripColumns, getResultWidth, ::testing::Eq(2)),
                    h::children(bindView(AC{{3, V{"?bind"}}})))));
  }

  // A `BIND` that is pushed down keeps the variables that are hidden by a
  // subquery (with `strip-columns` disabled) hidden, and a `BIND` that uses a
  // hidden variable is not pushed down.
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-o ?o .
      }
    )");
    auto qet =
        std::make_shared<QueryExecutionTree>(plannedQuery.queryExecutionTree());
    qet->getRootOperation()->setSelectedVariablesForSubquery({V{"?o"}});
    auto withBind = qet->makeTreeWithBindColumn(bind);
    ASSERT_TRUE(withBind.has_value());
    EXPECT_THAT(*withBind.value(), bindView(AC{{3, V{"?bind"}}}));
    EXPECT_THAT(withBind.value()->getVariableColumns(),
                ::testing::UnorderedElementsAre(::testing::Key(V{"?o"}),
                                                ::testing::Key(V{"?bind"})));

    // Now `?o` is hidden. The root operation itself still sees it, but the
    // `BIND` must not read its values.
    qet->getRootOperation()->setSelectedVariablesForSubquery({V{"?s"}});
    EXPECT_TRUE(
        qet->getRootOperation()->makeTreeWithBindColumn(bind).has_value());
    EXPECT_FALSE(qet->makeTreeWithBindColumn(bind).has_value());
  }

  // A `BIND` cannot be pushed into a regular `IndexScan` (not a materialized
  // view) or a `StripColumns` operation containing a regular `IndexScan`.
  {
    auto plannedQuery = qlv().parseAndPlanQuery("SELECT * { ?s <p1> ?o }");
    EXPECT_FALSE(plannedQuery.queryExecutionTree()
                     .getRootOperation()
                     ->makeTreeWithBindColumn(bind)
                     .has_value());
    auto stripCols = ad_utility::makeExecutionTree<StripColumns>(
        &plannedQuery.queryExecutionContext(),
        std::make_shared<QueryExecutionTree>(plannedQuery.queryExecutionTree()),
        varsToKeep);
    EXPECT_FALSE(stripCols->getRootOperation()
                     ->makeTreeWithBindColumn(bind)
                     .has_value());
  }

  // A `BIND` cannot be pushed into a scan on a view if the scan doesn't select
  // all columns needed for the `BIND`.
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-b3 ?b3 .
      }
    )");
    EXPECT_FALSE(plannedQuery.queryExecutionTree()
                     .getRootOperation()
                     ->makeTreeWithBindColumn(bind)
                     .has_value());
  }

  // A `BIND` cannot be pushed into a scan on a view if the scan already selects
  // values into the `BIND`'s target column.
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:bindView {
          [
            view:column-s ?s ;
            view:column-o ?o ;
            view:column-b3 ?bind
          ]
        }
      }
    )");

    EXPECT_FALSE(plannedQuery.queryExecutionTree()
                     .getRootOperation()
                     ->makeTreeWithBindColumn(bind)
                     .has_value());
  }

  // A `BIND` cannot be pushed into a scan on a view if the scan already selects
  // the column that contains the `BIND` results into a variable with a
  // different name.
  {
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:bindView {
          [
            view:column-s ?s ;
            view:column-o ?o ;
            view:column-b2 ?other_variable
          ]
        }
      }
    )");
    EXPECT_FALSE(plannedQuery.queryExecutionTree()
                     .getRootOperation()
                     ->makeTreeWithBindColumn(bind)
                     .has_value());
  }

  // A `BIND` that is not contained in the view cannot be pushed down.
  {
    const std::string notContainedBind = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-o ?o .
        BIND(42 * ?o AS ?bind)
      }
    )";
    qpExpect(qlv(), notContainedBind,
             h::Bind(viewScanNoBind, "42 * ?o", V{"?bind"}));
  }

  // The `BIND` is the second column of the view.
  {
    qlv().writeMaterializedView(
        "bindView2",
        "SELECT ?a ?b ?c { <s1> <p2> ?a . BIND(2 * ?a AS ?b) BIND(42 AS ?c) }");
    const std::string secondColBind = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView2-c ?b2 .
        BIND(2 * ?s AS ?b1)
      }
    )";
    qpExpect(qlv(), secondColBind,
             viewScan("bindView2", "?s", "?b1", "?b2", 3));

    // Column already selected: Rewrite is not possible.
    const std::string secondColBindIllegal = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView2-b ?b2 .
        BIND(2 * ?s AS ?b1)
      }
    )";
    qpExpect(qlv(), secondColBindIllegal,
             h::Bind(viewScan("bindView2", "?s", "?b2",
                              "?_ql_materialized_view_o", 2),
                     "2 * ?s", V{"?b1"}));
  }

  // The `BIND` is the third column of the view.
  {
    const std::string thirdColBind = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-o ?o .
        BIND(15 AS ?bind)
      }
    )";
    qpExpect(qlv(), thirdColBind, viewScan("bindView", "?s", "?o", "?bind", 3));

    // Column already selected: Rewrite is not possible.
    const std::string thirdColBindIllegal = R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-b1 ?x2 .
        BIND(2 * ?s AS ?x1)
      }
    )";
    qpExpect(qlv(), thirdColBindIllegal,
             h::Bind(viewScan("bindView", "?s", "?_ql_materialized_view_p",
                              "?x2", 2),
                     "2 * ?s", V{"?x1"}));
  }

  // `BIND` push down through the remaining operations: `ExistsJoin`, `Minus`,
  // `Join` on several columns, `OptionalJoin`, `Union`, `NeutralOptional`,
  // `Bind`, `CartesianProductJoin`, and `Filter`. Each tree is built manually
  // (instead of going through the query planner) so that the test is
  // independent of query planning heuristics.
  {
    namespace tc = ad_utility::triple_component;
    using ad_utility::makeExecutionTree;

    auto planView = [this](std::string_view viewName) {
      return qlv().parseAndPlanQuery(absl::StrCat(
          "PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/> "
          "SELECT * { ?s view:",
          viewName, "-o ?o . }"));
    };
    auto pq = planView("bindView");
    auto pqUndef = planView("undefBindView");
    auto* qec = &pq.queryExecutionContext();
    // A view scan exposing `?s ?o` (no `BIND` pushed down yet).
    auto view = [&pq] {
      return std::make_shared<QueryExecutionTree>(pq.queryExecutionTree());
    };
    // Like `view`, but `?o` might be `UNDEF`.
    auto undefView = [&pqUndef] {
      return std::make_shared<QueryExecutionTree>(pqUndef.queryExecutionTree());
    };
    // A plain (non-view) scan, which never accepts the push down.
    auto scan = [qec](std::string s, std::string_view p, std::string o) {
      return makeExecutionTree<IndexScan>(
          qec, Permutation::PSO,
          SparqlTripleSimple{V{std::move(s)}, tc::Iri::fromIriref(p),
                             V{std::move(o)}});
    };
    auto sharesS = [&] { return scan("?s", "<p1>", "?x"); };
    auto sharesSAndO = [&] { return scan("?s", "<p3>", "?o"); };
    auto sharesNothing = [&] { return scan("?y", "<p1>", "?z"); };
    auto sharesSMatcher = h::IndexScanFromStrings("?s", "<p1>", "?x");
    auto pushedView = bindView(AC{{3, V{"?bind"}}});

    auto exists = [qec](auto left, auto right) {
      return makeExecutionTree<ExistsJoin>(qec, left, right, V{"?exists"});
    };
    auto minus = [qec](auto left, auto right) {
      return makeExecutionTree<Minus>(qec, left, right);
    };
    auto mcj = [qec](auto left, auto right) {
      return makeExecutionTree<Join>(
          qec, left, right, QueryExecutionTree::getJoinColumns(*left, *right));
    };
    auto optional = [qec](auto left, auto right) {
      return makeExecutionTree<OptionalJoin>(qec, left, right);
    };
    auto unionOf = [qec](auto left, auto right) {
      return makeExecutionTree<Union>(qec, left, right);
    };
    auto cartesian = [qec](auto left, auto right) {
      return makeExecutionTree<CartesianProductJoin>(
          qec,
          CartesianProductJoin::Children{{left, right}, qec->getAllocator()});
    };

    // Push the `BIND` into `tree` (like the query planner does) and check the
    // result. `std::nullopt` means refused.
    auto expectPush = [&bind](const std::shared_ptr<QueryExecutionTree>& tree,
                              std::optional<h::QetMatcher> expected,
                              ad_utility::source_location location =
                                  AD_CURRENT_SOURCE_LOC()) {
      auto trace = generateLocationTrace(location);
      auto pushed = tree->makeTreeWithBindColumn(bind);
      ASSERT_EQ(pushed.has_value(), expected.has_value());
      if (expected.has_value()) {
        EXPECT_THAT(*pushed.value(), expected.value());
      }
    };

    // `ExistsJoin` and `Minus`: only into the left child. Also refused if the
    // right child (not visible outside) reuses the `BIND`'s target variable,
    // because it would then become a join column.
    expectPush(exists(view(), sharesS()),
               h::ExistsJoin(pushedView, sharesSMatcher));
    expectPush(exists(sharesS(), view()), std::nullopt);
    expectPush(exists(view(), scan("?s", "<p1>", "?bind")), std::nullopt);
    expectPush(minus(view(), sharesS()), h::Minus(pushedView, sharesSMatcher));
    expectPush(minus(sharesS(), view()), std::nullopt);
    expectPush(minus(view(), scan("?s", "<p1>", "?bind")), std::nullopt);

    // `Join` on several columns: succeeds iff a child covering `?o` accepts.
    expectPush(
        mcj(view(), sharesSAndO()),
        h::Join(pushedView, h::IndexScanFromStrings("?s", "<p3>", "?o")));
    expectPush(mcj(scan("?s", "<p4>", "?w"), scan("?s", "<p5>", "?w")),
               std::nullopt);

    // `OptionalJoin`: only into the left child. For unmatched rows, the right
    // child's columns are filled with `UNDEF` instead of evaluating the `BIND`.
    expectPush(optional(view(), sharesS()),
               h::OptionalJoin(pushedView, sharesSMatcher));
    expectPush(optional(sharesS(), view()), std::nullopt);
    expectPush(optional(sharesS(), sharesS()), std::nullopt);
    // `keepJoinColumns == false` is preserved, so `?s` stays hidden.
    expectPush(
        makeExecutionTree<OptionalJoin>(qec, view(), sharesS(), false),
        ::testing::AllOf(h::OptionalJoin(pushedView, sharesSMatcher),
                         AD_PROPERTY(QueryExecutionTree, getVariableColumns,
                                     ::testing::Not(::testing::Contains(
                                         ::testing::Key(V{"?s"}))))));

    // `Union`: the push down must succeed in all children. Refused if `?bind`
    // is already a variable of the `UNION`, if a child doesn't cover `?o` (it
    // would get `UNDEF` instead of evaluating the `BIND`), if a child rejects,
    // or if the `UNION` is sorted.
    expectPush(unionOf(view(), view()), h::Union(pushedView, pushedView));
    auto bindUnion =
        unionOf(scan("?s", "<p1>", "?bind"), scan("?s", "<p1>", "?bind"));
    expectPush(bindUnion, std::nullopt);
    // Calling the operation directly violates its precondition.
    EXPECT_ANY_THROW(
        bindUnion->getRootOperation()->makeTreeWithBindColumn(bind));
    expectPush(unionOf(view(), sharesS()), std::nullopt);
    expectPush(unionOf(sharesSAndO(), view()), std::nullopt);
    expectPush(makeExecutionTree<Union>(qec, view(), view(), colIndices({0})),
               std::nullopt);

    // `NeutralOptional` refuses: for an empty child it fabricates an
    // all-`UNDEF` row without evaluating the `BIND`.
    expectPush(makeExecutionTree<NeutralOptional>(qec, view()), std::nullopt);

    // `Bind` and `Filter`: succeed iff their only child accepts.
    parsedQuery::Bind innerBind{
        sparqlExpression::SparqlExpressionPimpl{
            std::make_shared<sparqlExpression::IdExpression>(
                ValueId::makeFromInt(1)),
            "1"},
        V{"?other"}};
    expectPush(makeExecutionTree<::Bind>(qec, view(), innerBind),
               h::Bind(pushedView, "1", V{"?other"}));
    expectPush(makeExecutionTree<::Bind>(qec, sharesS(), innerBind),
               std::nullopt);
    sparqlExpression::SparqlExpressionPimpl trueExpr{
        std::make_shared<sparqlExpression::IdExpression>(
            Id::makeFromBool(true)),
        "true"};
    expectPush(makeExecutionTree<Filter>(qec, view(), trueExpr),
               h::Filter("true", pushedView));
    expectPush(makeExecutionTree<Filter>(qec, sharesS(), trueExpr),
               std::nullopt);
    // Refused if their own expression refers to the `BIND`'s target: it sees
    // the target as unbound, but after the push down it wouldn't.
    sparqlExpression::SparqlExpressionPimpl targetExpr{
        std::make_shared<sparqlExpression::VariableExpression>(V{"?bind"}),
        "?bind"};
    expectPush(makeExecutionTree<::Bind>(
                   qec, view(), parsedQuery::Bind{targetExpr, V{"?other"}}),
               std::nullopt);
    expectPush(makeExecutionTree<Filter>(qec, view(), targetExpr),
               std::nullopt);

    // `CartesianProductJoin`: succeeds iff a child covering `?o` accepts.
    auto sharesNothingMatcher = h::IndexScanFromStrings("?y", "<p1>", "?z");
    expectPush(cartesian(view(), sharesNothing()),
               h::CartesianProductJoin(pushedView, sharesNothingMatcher));
    expectPush(cartesian(sharesNothing(), scan("?a", "<p1>", "?b")),
               std::nullopt);

    // `?o` might be `UNDEF` in `undefView`. A join on `?o` could fill in the
    // other child's value, which the original `BIND` would see, but the
    // pushed-down one wouldn't. (The join is on `?s` and `?o` because the view
    // is sorted by them, so no `Sort` is added, which would refuse on its own.)
    expectPush(optional(undefView(), sharesSAndO()), std::nullopt);
    expectPush(mcj(undefView(), sharesSAndO()), std::nullopt);
    // Without such a join, the push down is fine. The view only has three
    // columns, so `?bind` becomes the object.
    auto pushedUndefView = viewScan("undefBindView", "?s", "?o", "?bind", 3);
    expectPush(optional(undefView(), sharesS()),
               h::OptionalJoin(pushedUndefView, sharesSMatcher));
    expectPush(cartesian(undefView(), sharesNothing()),
               h::CartesianProductJoin(pushedUndefView, sharesNothingMatcher));
    expectPush(unionOf(undefView(), undefView()),
               h::Union(pushedUndefView, pushedUndefView));
    // The same tree as both children: `?o` might be `UNDEF` in the other child
    // as well, so this is refused (children are told apart by position).
    auto sameUndefView = undefView();
    expectPush(optional(sameUndefView, sameUndefView), std::nullopt);

    // `QueryExecutionTree::makeTreeWithBindColumn` (the entry point used by the
    // query planner) preserves the `LIMIT` and the visible variables (as
    // restricted by a subquery's `SELECT ?s ?o`) of the original root, and
    // exposes the `BIND`'s target.
    {
      auto tree = optional(view(), sharesS());
      tree->applyLimitOffset(LimitOffsetClause{5}, false);
      tree->getRootOperation()->setSelectedVariablesForSubquery(
          {V{"?s"}, V{"?o"}});
      auto result = tree->makeTreeWithBindColumn(bind);
      ASSERT_TRUE(result.has_value());
      const auto& root = *result.value()->getRootOperation();
      EXPECT_EQ(root.getLimitOffset()._limit, 5ul);
      EXPECT_THAT(root.getExternallyVisibleVariableColumns(),
                  ::testing::UnorderedElementsAre(::testing::Key(V{"?s"}),
                                                  ::testing::Key(V{"?o"}),
                                                  ::testing::Key(V{"?bind"})));
    }

    // It also preserves the variables stripped from the original tree, so that
    // they can still be prefiltered.
    {
      auto stripped =
          QueryExecutionTree::makeTreeWithStrippedColumns(view(), {V{"?o"}});
      ASSERT_THAT(stripped->getStrippedVariables(),
                  ::testing::UnorderedElementsAre(V{"?s"}));
      auto result = stripped->makeTreeWithBindColumn(bind);
      ASSERT_TRUE(result.has_value());
      EXPECT_THAT(result.value()->getStrippedVariables(),
                  ::testing::UnorderedElementsAre(V{"?s"}));
    }
  }

  // Test the variable to permutation column index map.
  {
    // The column `?b3` is the fifth column in the permutation, but the second
    // in the scan result.
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        ?s view:bindView-b3 ?b3 .
      }
    )");
    auto indexScan = dynamic_cast<IndexScan&>(
        *plannedQuery.queryExecutionTree().getRootOperation());

    auto expectedVarToColResult = makeVariableToColumnMap({
        {V{"?s"}, makeAlwaysDefinedColumn(0)},
        {V{"?b3"}, makePossiblyUndefinedColumn(1)},
    });
    EXPECT_THAT(indexScan.getExternallyVisibleVariableColumns(),
                ::testing::UnorderedElementsAreArray(expectedVarToColResult));

    auto expectedVarToColPermutation = makeVariableToColumnMap({
        {V{"?s"}, makeAlwaysDefinedColumn(0)},
        {V{"?b3"}, makePossiblyUndefinedColumn(4)},
    });
    EXPECT_THAT(
        indexScan.computePermutationColumnIndices(),
        ::testing::UnorderedElementsAreArray(expectedVarToColPermutation));
  }
  {
    // The same as above, but including `BIND` rewriting, a fixed subject for
    // the materialized view scan and different variable names.
    auto plannedQuery = qlv().parseAndPlanQuery(R"(
      PREFIX math: <http://www.w3.org/2005/xpath-functions/math#>
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        <s1> view:bindView-o ?x .
        BIND(math:cos(?x - 1) + 4 AS ?y)
      }
    )");
    auto indexScan = dynamic_cast<IndexScan&>(
        *plannedQuery.queryExecutionTree().getRootOperation());

    auto expectedVarToColResult = makeVariableToColumnMap({
        {V{"?x"}, makeAlwaysDefinedColumn(0)},
        {V{"?y"}, makePossiblyUndefinedColumn(1)},
    });
    EXPECT_THAT(indexScan.getExternallyVisibleVariableColumns(),
                ::testing::UnorderedElementsAreArray(expectedVarToColResult));

    auto expectedVarToColPermutation = makeVariableToColumnMap({
        {V{"?x"}, makeAlwaysDefinedColumn(1)},
        {V{"?y"}, makePossiblyUndefinedColumn(4)},
    });
    EXPECT_THAT(
        indexScan.computePermutationColumnIndices(),
        ::testing::UnorderedElementsAreArray(expectedVarToColPermutation));
  }
}

// Example dataset for usage of `MaterializedView` with `SpatialJoin`.
constexpr std::string_view geoTtl = R"'(
    @prefix geo: <http://www.opengis.net/ont/geosparql#> .
    <s1> geo:hasGeometry <m1> .
    <m1> geo:asWKT "POINT(1 2)"^^geo:wktLiteral .
    <s2> geo:hasGeometry <m2> .
    <m2> geo:asWKT "LINESTRING(7.8341918 48.014192,7.8342038 48.0135509)"^^geo:wktLiteral .
    <s3> geo:hasGeometry <m3> .
    <m3> geo:asWKT "POINT(7.841295 47.997731)"^^geo:wktLiteral .
    <s1> <name> "Demo" .
    <s2> <is> <demo> .
    <s3> <is> <demo> .
    <s3> <is> <demo2> .
    <s4> geo:hasGeometry <m4> .
    <m4> geo:asWKT "An Invalid Wkt Literal Does Not Throw"^^geo:wktLiteral .
)'";
constexpr std::string_view geoBoundingBoxesViewQuery = R"(
  PREFIX geo: <http://www.opengis.net/ont/geosparql#>
  PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
  SELECT ?osm_id ?intermediate ?geometry ?lower_left ?upper_right ?centroid {
    ?osm_id geo:hasGeometry ?intermediate .
    ?intermediate geo:asWKT ?geometry .
    BIND (ql:envelopeLowerLeft(?geometry) AS ?lower_left)
    BIND (ql:envelopeUpperRight(?geometry) AS ?upper_right)
    BIND (geof:centroid(?geometry) AS ?centroid)
  }
)";

// Automatic `BIND` push-down for bounding boxes in `SpatialJoin`.
TEST(MaterializedViewsSpatialJoinTest, BoundingBoxBindRewrite) {
  const std::string onDiskBase = gtestCurrentTestName();
  const std::string viewName = "geoms";

  // Initialize engine on test index.
  materializedViewsTestHelpers::makeTestIndex(onDiskBase, std::string{geoTtl});
  auto cleanUp = absl::Cleanup(
      [&]() { materializedViewsTestHelpers::removeTestIndex(onDiskBase); });
  qlever::EngineConfig config;
  config.baseName_ = onDiskBase;
  qlever::Qlever qlv{config};

  // Write geometries view with bounding boxes.
  qlv.writeMaterializedView(viewName, std::string{geoBoundingBoxesViewQuery});

  // Running the same query for reading that was used for writing results in a
  // single `IndexScan` for all columns of the materialized view.
  qpExpect(qlv, geoBoundingBoxesViewQuery,
           viewScan(viewName, "?osm_id", "?intermediate", "?geometry", 6,
                    {
                        {3, V{"?lower_left"}},
                        {4, V{"?upper_right"}},
                        {5, V{"?centroid"}},
                    }));

  // Check for the correct `VariableToColumnMap`, in particular, the correct
  // `UndefStatus`.
  {
    auto plannedQuery =
        qlv.parseAndPlanQuery(std::string{geoBoundingBoxesViewQuery});
    auto expected = makeVariableToColumnMap(
        {{V{"?osm_id"}, makeAlwaysDefinedColumn(0)},
         {V{"?intermediate"}, makeAlwaysDefinedColumn(1)},
         {V{"?geometry"}, makeAlwaysDefinedColumn(2)},
         {V{"?lower_left"}, makePossiblyUndefinedColumn(3)},
         {V{"?upper_right"}, makePossiblyUndefinedColumn(4)},
         {V{"?centroid"}, makePossiblyUndefinedColumn(5)}});
    EXPECT_THAT(plannedQuery.queryExecutionTree().getVariableColumns(),
                ::testing::UnorderedElementsAreArray(expected));
  }

  // A `SpatialJoin` adds the bounding box columns to its child `IndexScan`s
  // automatically, even if there is a `Join` operation in between.
  const std::string spatialJoinQuery = R"(
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
        # Force materialized view (the test dataset is too small for the view's
        # query plan to reliably have lower cost than the standard plan).
        ?osm_id1 view:geoms-geometry ?geometry1 .
        ?osm_id2 view:geoms-geometry ?geometry2 .
        ?osm_id1 <is> <demo> .
        FILTER geof:sfIntersects(?geometry1, ?geometry2)
    }
  )";
  {
    auto plannedQuery = qlv.parseAndPlanQuery(spatialJoinQuery);
    auto& qet = plannedQuery.queryExecutionTree();
    auto sjMatcher = h::spatialJoinFilterSubstitute(
        -1, -1, V{"?geometry1"}, V{"?geometry2"}, std::nullopt,
        PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN,
        SpatialJoinType::INTERSECTS, std::nullopt,
        // Push down of automatic `BIND`s through a `Join`.
        h::Join(viewScan(viewName, "?osm_id1", "?_ql_materialized_view_p",
                         "?geometry1", 4,
                         {{3, V{"?_ql_sj_ll_geometry1"}},
                          {4, V{"?_ql_sj_ur_geometry1"}}}),
                h::IndexScanFromStrings("?osm_id1", "<is>", "<demo>")),
        // Push down of automatic `BIND`s into direct child.
        viewScan(
            viewName, "?osm_id2", "?_ql_materialized_view_p", "?geometry2", 4,
            {{3, V{"?_ql_sj_ll_geometry2"}}, {4, V{"?_ql_sj_ur_geometry2"}}}));
    // The query plan contains the pushed down columns.
    EXPECT_THAT(qet, sjMatcher);

    // Prefiltering using the pushed down columns is actually applied on
    // evaluation of the query plan.
    auto res = qet.getResult();
    const auto& runtimeInfo = qet.getRootOperation()->runtimeInfo().details_;
    ASSERT_TRUE(runtimeInfo.contains("num-geoms-after-block-prefilter"));
    EXPECT_EQ(
        runtimeInfo.at("num-geoms-after-block-prefilter").get<int64_t>() -
            runtimeInfo.at("num-geoms-after-bbox-prefilter").get<int64_t>(),
        2);
  }

  // Return true iff the children of the `SpatialJoin` of the
  // `spatialJoinQuery` have the bounding box columns.
  auto hasBoundingBoxColumns = [&]() {
    auto plannedQuery = qlv.parseAndPlanQuery(spatialJoinQuery);
    auto children =
        plannedQuery.queryExecutionTree().getRootOperation()->getChildren();
    AD_CORRECTNESS_CHECK(children.size() == 2);
    return children[0]->containsVariable(V{"?_ql_sj_ll_geometry1"}) &&
           children[1]->containsVariable(V{"?_ql_sj_ll_geometry2"});
  };
  EXPECT_TRUE(hasBoundingBoxColumns());

  // No bounding box columns if query rewriting using materialized views is
  // disabled.
  {
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::enableMaterializedViewQueryRewrite_>(false);
    EXPECT_FALSE(hasBoundingBoxColumns());
  }
}

// Test that a `SpatialJoin` also adds the column of `ql:geometryStoreId` to
// its child `IndexScan`s if the materialized view has it, with or without the
// bounding box.
TEST(MaterializedViewsSpatialJoinTest, GeometryStoreIdBindRewrite) {
  const std::string onDiskBase = gtestCurrentTestName();
  const std::string viewName = "geoms";

  // A view of the geometries with their bounding boxes and geometry store IDs.
  materializedViewsTestHelpers::makeTestIndex(onDiskBase, std::string{geoTtl});
  auto cleanUp = absl::Cleanup(
      [&]() { materializedViewsTestHelpers::removeTestIndex(onDiskBase); });
  qlever::EngineConfig config;
  config.baseName_ = onDiskBase;
  qlever::Qlever qlv{config};
  qlv.writeMaterializedView(viewName, R"(
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    SELECT ?osm_id ?intermediate ?geometry ?lower_left ?upper_right ?id {
      ?osm_id geo:hasGeometry ?intermediate .
      ?intermediate geo:asWKT ?geometry .
      BIND (ql:envelopeLowerLeft(?geometry) AS ?lower_left)
      BIND (ql:envelopeUpperRight(?geometry) AS ?upper_right)
      BIND (ql:geometryStoreId(?geometry) AS ?id)
    }
  )");

  // Both children of the `SpatialJoin` read the three columns from the view.
  const std::string query = R"(
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
      ?osm_id1 view:geoms-geometry ?geometry1 .
      ?osm_id2 view:geoms-geometry ?geometry2 .
      FILTER geof:sfIntersects(?geometry1, ?geometry2)
    }
  )";
  auto plannedQuery = qlv.parseAndPlanQuery(query);
  auto& qet = plannedQuery.queryExecutionTree();
  auto children = qet.getRootOperation()->getChildren();
  ASSERT_EQ(children.size(), 2);
  for (const auto& [child, i] :
       {std::pair{children[0], "1"}, std::pair{children[1], "2"}}) {
    auto geometry = V{absl::StrCat("?geometry", i)};
    auto [lowerLeft, upperRight] =
        SpatialJoin::getBoundingBoxColumnNames(geometry);
    EXPECT_TRUE(child->containsVariable(lowerLeft));
    EXPECT_TRUE(child->containsVariable(upperRight));
    EXPECT_TRUE(child->containsVariable(
        SpatialJoin::getGeometryStoreIdColumnName(geometry)));
  }

  // With a view of the geometries with only their geometry store IDs, the
  // children read only that column.
  qlv.writeMaterializedView("ids", R"(
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    SELECT ?osm_id ?intermediate ?geometry ?id {
      ?osm_id geo:hasGeometry ?intermediate .
      ?intermediate geo:asWKT ?geometry .
      BIND (ql:geometryStoreId(?geometry) AS ?id)
    }
  )");
  auto plannedIdOnly = qlv.parseAndPlanQuery(R"(
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT * {
      ?osm_id1 view:ids-geometry ?geometry1 .
      ?osm_id2 view:ids-geometry ?geometry2 .
      FILTER geof:sfIntersects(?geometry1, ?geometry2)
    }
  )");
  auto childrenIdOnly =
      plannedIdOnly.queryExecutionTree().getRootOperation()->getChildren();
  ASSERT_EQ(childrenIdOnly.size(), 2);
  auto geometry1 = V{"?geometry1"};
  EXPECT_TRUE(childrenIdOnly[0]->containsVariable(
      SpatialJoin::getGeometryStoreIdColumnName(geometry1)));
  EXPECT_FALSE(childrenIdOnly[0]->containsVariable(
      SpatialJoin::getBoundingBoxColumnNames(geometry1).first));

  // The index has no geometry store, so all IDs are `UNDEF`, and the
  // geometries are parsed as without the columns (with query rewriting using
  // materialized views disabled).
  auto numRows = qet.getResult()->idTableView().numRows();
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::enableMaterializedViewQueryRewrite_>(false);
  auto plannedWithout = qlv.parseAndPlanQuery(query);
  EXPECT_GT(numRows, 0);
  EXPECT_EQ(
      plannedWithout.queryExecutionTree().getResult()->idTableView().numRows(),
      numRows);
}

// _____________________________________________________________________________
TEST(MaterializedViewsSpatialJoinTest, FixedValueFilterOnFullyCoveredView) {
  // A spatial `FILTER` with one fixed side, on a query fully covered by a
  // materialized view, must still be substituted by a `SpatialJoin` even
  // though the view scan only enters the final DP round.
  const std::string onDiskBase = gtestCurrentTestName();
  const std::string viewName = "geoms";

  // Pad with non-joining triples so the view-based plan is cheaper than the
  // standard plan.
  std::string ttl{geoTtl};
  for (size_t i = 0; i < 500; ++i) {
    absl::StrAppend(&ttl, "<pad", i, "> geo:hasGeometry <nowkt", i, "> .\n");
    absl::StrAppend(&ttl, "<nogeom", i, "> geo:asWKT \"POINT(", i % 10, " ",
                    i / 10, ")\"^^geo:wktLiteral .\n");
  }
  materializedViewsTestHelpers::makeTestIndex(onDiskBase, ttl);
  auto cleanUp = absl::Cleanup(
      [&]() { materializedViewsTestHelpers::removeTestIndex(onDiskBase); });
  qlever::EngineConfig config;
  config.baseName_ = onDiskBase;
  qlever::Qlever qlv{config};

  qlv.writeMaterializedView(
      viewName,
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#>\n"
      "SELECT ?osm_id ?intermediate ?geometry {\n"
      "  ?osm_id geo:hasGeometry ?intermediate .\n"
      "  ?intermediate geo:asWKT ?geometry .\n"
      "}");

  const std::string query = R"qy(
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    SELECT * {
      ?osm_id geo:hasGeometry ?intermediate .
      ?intermediate geo:asWKT ?geometry .
      FILTER (geof:metricDistance(
        "POINT(1 1)"^^geo:wktLiteral, ?geometry) <= 500)
    }
  )qy";
  // The fixed side becomes the first internal variable.
  V internalVar{absl::StrCat(QLEVER_INTERNAL_VARIABLE_QUERY_PLANNER_PREFIX, 0)};
  auto valuesPoint = h::ValuesClause(
      absl::StrCat("VALUES (", internalVar.name(), ") { (",
                   toCacheKey(TripleComponent{GeoPoint{1, 1}}), ") }"));
  qpExpect(qlv, query,
           h::spatialJoinFilterSubstitute(
               500, -1, internalVar, V{"?geometry"}, std::nullopt,
               PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN,
               SpatialJoinType::WITHIN_DIST, std::nullopt, valuesPoint,
               viewScan(viewName, "?osm_id", "?intermediate", "?geometry", 3)));
}

// Whether the plan `tree` contains a scan of a materialized view.
bool containsViewScan(const QueryExecutionTree& tree) {
  if (const auto* scan =
          dynamic_cast<const IndexScan*>(tree.getRootOperation().get());
      scan != nullptr && scan->permutation().materializedView() != nullptr) {
    return true;
  }
  return ql::ranges::any_of(
      std::as_const(*tree.getRootOperation()).getChildren(),
      [](const auto* child) { return containsViewScan(*child); });
}

// _____________________________________________________________________________
TEST(MaterializedViewsSpatialJoinTest, EvaluatedPartFilterOnViewCoveredSide) {
  // A spatial `FILTER` whose one side is the geometry of a fixed subject,
  // obtained via `geo:hasGeometry/geo:asWKT`, and whose other side is fully
  // covered by a materialized view. The planner evaluates the fixed side at
  // planning time and prefilters the other side with its rectangle; the
  // prefiltered scan of the view must then be the plan for the other side.
  const std::string onDiskBase = gtestCurrentTestName();
  const std::string viewName = "geoms";
  std::string ttl{geoTtl};
  absl::StrAppend(&ttl,
                  "<region> geo:hasGeometry <rm> .\n<rm> geo:asWKT "
                  "\"POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))\"^^geo:wktLiteral "
                  ".\n");
  for (size_t i = 0; i < 500; ++i) {
    absl::StrAppend(&ttl, "<pad", i, "> geo:hasGeometry <nowkt", i, "> .\n");
    absl::StrAppend(&ttl, "<nogeom", i, "> geo:asWKT \"POINT(", i % 10, " ",
                    i / 10, ")\"^^geo:wktLiteral .\n");
  }
  materializedViewsTestHelpers::makeTestIndex(onDiskBase, ttl);
  auto cleanUp = absl::Cleanup(
      [&]() { materializedViewsTestHelpers::removeTestIndex(onDiskBase); });
  qlever::EngineConfig config;
  config.baseName_ = onDiskBase;
  qlever::Qlever qlv{config};
  qlv.writeMaterializedView(
      viewName,
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#>\n"
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/>\n"
      "PREFIX ql: <http://qlever.cs.uni-freiburg.de/builtin-functions/>\n"
      "SELECT ?g ?o ?m ?ll ?ur ?c {\n"
      "  ?o geo:hasGeometry ?m .\n"
      "  ?m geo:asWKT ?g .\n"
      "  BIND (ql:envelopeLowerLeft(?g) AS ?ll)\n"
      "  BIND (ql:envelopeUpperRight(?g) AS ?ur)\n"
      "  BIND (geof:centroid(?g) AS ?c)\n"
      "}");

  const std::string query = R"qy(
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    SELECT * {
      <region> geo:hasGeometry ?rm . ?rm geo:asWKT ?r .
      ?o geo:hasGeometry ?m . ?m geo:asWKT ?g .
      FILTER geof:sfContains(?r, ?g)
    }
  )qy";
  qlv.clearQueryResultCache();
  auto plannedQuery = qlv.parseAndPlanQuery(query);
  const auto& tree = plannedQuery.queryExecutionTree();
  EXPECT_TRUE(containsViewScan(tree)) << tree.getCacheKey();

  // With a fixed polygon instead of the fixed subject, and without any
  // evaluation at planning time, the scans of the side that the view covers,
  // also the scan of the view, are prefiltered with the rectangle of the
  // polygon. The plan uses the view, and its result is the same as without
  // the prefilter.
  auto noEvaluation = setRuntimeParameterForTest<
      &RuntimeParameters::geoPrefilterPlanningMaxRows_>(0);
  const std::string queryFixedPolygon = R"qy(
    PREFIX geo: <http://www.opengis.net/ont/geosparql#>
    PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
    SELECT * {
      ?o geo:hasGeometry ?m . ?m geo:asWKT ?g .
      FILTER geof:sfContains("POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))"^^geo:wktLiteral, ?g)
    }
  )qy";
  auto numRows = [&qlv](const std::string& q) {
    qlv.clearQueryResultCache();
    auto planned = qlv.parseAndPlanQuery(q);
    EXPECT_TRUE(containsViewScan(planned.queryExecutionTree()));
    return planned.queryExecutionTree().getResult()->idTableView().numRows();
  };
  auto numRowsWithPrefilter = numRows(queryFixedPolygon);
  auto noPrefilter = setRuntimeParameterForTest<
      &RuntimeParameters::enablePrefilterOnIndexScans_>(false);
  EXPECT_EQ(numRows(queryFixedPolygon), numRowsWithPrefilter);
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, JoinBetweenLazyScansWithPlaceholderVars) {
  // Regression test for #2866.
  auto plan = qlv().parseAndPlanQuery(simpleWriteQuery_);
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk("testView1", plan);

  // Test that the placeholder variable for the third column of both views,
  // which is not read, does not trigger an assertion error.
  {
    auto plannedQueryLeft = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView1 {
          _:config view:column-s <s1> ;
                   view:column-p ?p .
        }
      }
    )");
    auto plannedQueryRight = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView1 {
          _:config view:column-s <s2> ;
                   view:column-p ?p .
        }
      }
    )");
    auto indexScanLeft = dynamic_cast<IndexScan&>(
        *plannedQueryLeft.queryExecutionTree().getRootOperation());
    auto indexScanRight = dynamic_cast<IndexScan&>(
        *plannedQueryRight.queryExecutionTree().getRootOperation());
    EXPECT_NO_THROW(
        IndexScan::lazyScanForJoinOfTwoScans(indexScanLeft, indexScanRight));
  }

  // Test that an join column that is not in the first three columns is
  // correctly checked and thus triggers the assertion.
  {
    auto plannedQueryLeft = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView1 {
          _:config view:column-s <s1> ;
                   view:column-p ?p ;
                   view:column-g ?g .
        }
      }
    )");

    auto plannedQueryRight = qlv().parseAndPlanQuery(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT * {
        SERVICE view:testView1 {
          _:config view:column-s <s2> ;
                   view:column-p ?p ;
                   view:column-g ?g .
        }
      }
    )");
    auto indexScanLeft = dynamic_cast<IndexScan&>(
        *plannedQueryLeft.queryExecutionTree().getRootOperation());
    auto indexScanRight = dynamic_cast<IndexScan&>(
        *plannedQueryRight.queryExecutionTree().getRootOperation());
    AD_EXPECT_THROW_WITH_MESSAGE(
        IndexScan::lazyScanForJoinOfTwoScans(indexScanLeft, indexScanRight),
        ::testing::HasSubstr(
            "The two IndexScans for a lazy single-column join have "
            "more than one column in common."));
  }
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest, GroupByOptimizations) {
  // Test that the optimizations for `GROUP BY` do not return wrong results when
  // grouping on materialized views. Regression test for #2918.
  auto plan = qlv().parseAndPlanQuery(
      // The test view contains only the first triple from the index.
      R"(
    SELECT ?s ?p ?o {
      SELECT * {
        ?s ?p ?o
      } INTERNAL SORT BY ?s ?p ?o LIMIT 1
    }
  )");
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk("groupByTestView", plan);

  // Matcher for an `IdTable` containing a single integer.
  auto expectCount = [](size_t count) {
    return matchesIdTableFromVector({{Id::makeFromInt(count)}});
  };

  // Helpers to abbreviate redundant queries.
  auto queryOnMainIndex = [this](std::string_view aggregate) {
    return getQueryResultAsIdTable(
        absl::StrCat("SELECT (", aggregate, " AS ?c) { ?s ?p ?o }"));
  };
  auto queryOnView = [this](std::string_view aggregate) {
    return getQueryResultAsIdTable(absl::StrCat(R"(
      PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
      SELECT ()",
                                                aggregate, R"( AS ?c)  WHERE {
        SERVICE view:groupByTestView {
          [
            view:column-s ?s ;
            view:column-p ?p ;
            view:column-o ?o
          ]
        }
      })"));
  };

  // Test that the optimization does not return the values from the main index
  // for the `IndexScan` on the materialized view.
  EXPECT_THAT(queryOnMainIndex("COUNT(?s)"), expectCount(4));
  EXPECT_THAT(queryOnView("COUNT(?s)"), expectCount(1));

  EXPECT_THAT(queryOnMainIndex("COUNT(DISTINCT ?s)"), expectCount(2));
  EXPECT_THAT(queryOnView("COUNT(DISTINCT ?s)"), expectCount(1));

  EXPECT_THAT(queryOnMainIndex("COUNT(DISTINCT ?p)"), expectCount(3));
  EXPECT_THAT(queryOnView("COUNT(DISTINCT ?p)"), expectCount(1));

  EXPECT_THAT(queryOnMainIndex("COUNT(DISTINCT ?o)"), expectCount(4));
  EXPECT_THAT(queryOnView("COUNT(DISTINCT ?o)"), expectCount(1));

  // Test that the optimizations for a `GROUP BY` on a full scan and on a scan
  // with a fixed first column read the blocks of the materialized view and not
  // those of the main index.
  EXPECT_THAT(getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT (COUNT(?p) AS ?c) WHERE {
      SERVICE view:groupByTestView { [ view:column-s ?s ; view:column-p ?p ] }
    } GROUP BY ?s
  )"),
              expectCount(1));
  EXPECT_THAT(getQueryResultAsIdTable(R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT (COUNT(?o) AS ?c) WHERE {
      SERVICE view:groupByTestView {
        [ view:column-s <s1> ; view:column-p ?p ; view:column-o ?o ]
      }
    } GROUP BY ?p
  )"),
              expectCount(1));

  // Test the optimization of a join with an `IndexScan` on a materialized view.
  EXPECT_THAT(
      getQueryResultAsIdTable(R"(
    SELECT (COUNT(?s) AS ?c) WHERE {
      ?s <p1> ?p1 .
      ?s ?p ?o
    } GROUP BY ?s
  )"),
      matchesIdTableFromVector({{Id::makeFromInt(2)}, {Id::makeFromInt(2)}}));
  EXPECT_THAT(getQueryResultAsIdTable(
                  R"(
    PREFIX view: <https://qlever.cs.uni-freiburg.de/materializedView/>
    SELECT (COUNT(?s) AS ?c) WHERE {
      ?s <p1> ?p1 .
      SERVICE view:groupByTestView {
        [
          view:column-s ?s ;
          view:column-p ?p ;
          view:column-o ?o
        ]
      }
    }
    GROUP BY ?s
  )"),
              expectCount(1));
}

// _____________________________________________________________________________
TEST_F(MaterializedViewsTest,
       GetPermutationForThreeVariableTripleMaterializedView) {
  // Write a three-variable view (writing auto-loads it).
  auto plan = qlv().parseAndPlanQuery("SELECT ?s ?p ?o { ?s ?p ?o }");
  MaterializedViewsManager manager{testIndexBase_};
  manager.writeViewToDisk("threeVarPermTestView", plan);

  // Create a three-variable scan on the view binding all three columns.
  using RCols = parsedQuery::MaterializedViewQuery::RequestedColumns;
  parsedQuery::MaterializedViewQuery viewQuery{
      "threeVarPermTestView", RCols{{V{"?s"}, TripleComponent{V{"?s"}}},
                                    {V{"?p"}, TripleComponent{V{"?p"}}},
                                    {V{"?o"}, TripleComponent{V{"?o"}}}}};
  auto qec = getQec();
  auto indexScanPtr = manager.makeIndexScan(qec.get(), viewQuery);
  auto scanTree = std::make_shared<QueryExecutionTree>(qec.get(), indexScanPtr);

  // Use a GroupByImpl as the holder for getPermutationForThreeVariableTriple.
  GroupByImpl groupBy{qec.get(), {V{"?s"}}, {}, scanTree};

  // Sort by subject: the materialized view case succeeds.
  EXPECT_TRUE(
      groupBy.getPermutationForThreeVariableTriple(*scanTree, V{"?s"}, V{"?s"})
          .has_value());

  // Sort by predicate: materialized view type but variableByWhichToSort is not
  // the subject, so there's no matching permutation.
  AD_EXPECT_NULLOPT(groupBy.getPermutationForThreeVariableTriple(
      *scanTree, V{"?p"}, V{"?s"}));

  // Sort by object: same reasoning as predicate.
  AD_EXPECT_NULLOPT(groupBy.getPermutationForThreeVariableTriple(
      *scanTree, V{"?o"}, V{"?s"}));
}

// _____________________________________________________________________________
TEST(MaterializedViewsManager, viewFilesOnDisk) {
  auto [directory, cleanup] = makeTemporaryDirectory("viewFilesOnDisk");
  std::string base = directory + "/index";
  auto touch = [](const std::string& f) { ad_utility::makeOfstream(f) << "x"; };
  // Two view files for the index, plus files that must be ignored: index files
  // that are not view files, and a view file of a different index.
  touch(MaterializedView::getFilenameBase(base, "viewA"));
  touch(MaterializedView::getFilenameBase(base, "viewB") + ".spo");
  touch(base + ".vocabulary");
  touch(base + ".index.pso");
  touch(directory + "/other.view.x");

  EXPECT_THAT(MaterializedViewsManager::viewFilesOnDisk(base),
              ::testing::UnorderedElementsAre(
                  MaterializedView::getFilenameBase(base, "viewA"),
                  MaterializedView::getFilenameBase(base, "viewB") + ".spo"));
}

// Test that `viewNamesAndQueriesOnDisk` returns the views sorted by name, each
// with the query from its `viewinfo.json` file.
TEST(MaterializedViewsManager, viewNamesAndQueriesOnDisk) {
  // A view with a query, a view without a query, and two files that belong to
  // no view of the index.
  auto [directory, cleanup] =
      makeTemporaryDirectory("viewNamesAndQueriesOnDisk");
  std::string base = directory + "/index";
  auto write = [](const std::string& file, std::string_view content) {
    ad_utility::makeOfstream(file) << content;
  };
  auto viewInfoFile = [](const std::string& base, std::string_view name) {
    return absl::StrCat(MaterializedView::getFilenameBase(base, name),
                        VIEW_INFO_SUFFIX);
  };
  write(viewInfoFile(base, "viewB"), R"({"query": "SELECT * { ?s ?p ?o }"})");
  write(viewInfoFile(base, "viewA"), "{}");
  write(MaterializedView::getFilenameBase(base, "viewA") + ".index.spo", "x");
  write(viewInfoFile(directory + "/other", "viewC"), "{}");

  using V = std::pair<std::string, std::optional<std::string>>;
  EXPECT_THAT(MaterializedViewsManager::viewNamesAndQueriesOnDisk(base),
              ::testing::ElementsAre(V{"viewA", std::nullopt},
                                     V{"viewB", "SELECT * { ?s ?p ?o }"}));
}
