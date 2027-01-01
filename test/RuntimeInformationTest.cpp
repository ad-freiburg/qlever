//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "engine/operation/RuntimeInformation.h"
#include "util/VariableToColumnMapTestHelpers.h"

using namespace std::chrono_literals;

// ________________________________________________________________
TEST(RuntimeInformation, addLimitOffsetRow) {
  RuntimeInformation rti;
  rti.descriptor_ = "BaseOperation";
  rti.totalTime_ = 4ms;
  rti.sizeEstimate_ = 34;

  rti.addLimitOffsetRow(LimitOffsetClause{}, true);
  EXPECT_FALSE(
      rti.details_.contains("not-written-to-cache-because-child-of-limit"));
  EXPECT_FALSE(
      rti.details_.contains("executed-implicitly-during-query-export"));

  rti.addLimitOffsetRow(LimitOffsetClause{}, false);
  EXPECT_FALSE(
      rti.details_.contains("not-written-to-cache-because-child-of-limit"));
  EXPECT_FALSE(
      rti.details_.contains("executed-implicitly-during-query-export"));

  rti.addLimitOffsetRow(LimitOffsetClause{23, 4, 1}, true);
  EXPECT_EQ(rti.descriptor_, "LIMIT 23 OFFSET 4");
  EXPECT_EQ(rti.totalTime_, 4ms);
  EXPECT_EQ(rti.getOperationTime(), 0ms);

  ASSERT_EQ(rti.children_.size(), 1u);
  auto& child = *rti.children_.at(0);
  EXPECT_EQ(child.descriptor_, "BaseOperation");
  EXPECT_EQ(child.totalTime_, 4ms);
  EXPECT_EQ(child.getOperationTime(), 4ms);
  EXPECT_TRUE(child.details_.at("not-written-to-cache-because-child-of-limit"));
  EXPECT_FALSE(rti.details_.at("executed-implicitly-during-query-export"));

  rti.addLimitOffsetRow(LimitOffsetClause{std::nullopt, 17, 1}, false);
  EXPECT_FALSE(rti.children_.at(0)->details_.at(
      "not-written-to-cache-because-child-of-limit"));
  EXPECT_TRUE(rti.details_.at("executed-implicitly-during-query-export"));
  EXPECT_EQ(rti.descriptor_, "OFFSET 17");

  rti.addLimitOffsetRow(LimitOffsetClause{42, 0, 1}, true);
  EXPECT_EQ(rti.descriptor_, "LIMIT 42");
}

// ________________________________________________________________
TEST(RuntimeInformation, getOperationTimeAndCostEstimate) {
  RuntimeInformation child1;
  child1.totalTime_ = 3ms;
  child1.costEstimate_ = 12;
  RuntimeInformation child2;
  child2.totalTime_ = 4ms;
  child2.costEstimate_ = 43;

  RuntimeInformation parent;
  parent.totalTime_ = 10ms;
  parent.costEstimate_ = 100;

  parent.children_.push_back(std::make_shared<RuntimeInformation>(child1));
  parent.children_.push_back(std::make_shared<RuntimeInformation>(child2));

  // 3 == 10 - 4 - 3
  ASSERT_EQ(parent.getOperationTime(), 3ms);

  // 45 == 100 - 43 - 12
  ASSERT_EQ(parent.getOperationCostEstimate(), 45);
}

// Test that the total times of optimized out children are recursively set to
// the sum of the total times of their children.
TEST(RuntimeInformation, updateTotalTimeOfOptimizedOutChildren) {
  auto grandchild = std::make_shared<RuntimeInformation>();
  auto child = std::make_shared<RuntimeInformation>();
  child->status_ = RuntimeInformation::Status::optimizedOut;
  child->children_.push_back(grandchild);
  auto optimizedOutLeaf = std::make_shared<RuntimeInformation>();
  optimizedOutLeaf->status_ = RuntimeInformation::Status::optimizedOut;
  // A stale time that is reset by the recursive update.
  optimizedOutLeaf->totalTime_ = 3ms;
  child->children_.push_back(optimizedOutLeaf);
  RuntimeInformation parent;
  parent.children_.push_back(child);

  // The grandchild is only computed after the child was optimized out (e.g. a
  // skipped `Sort` below an `OptionalJoin`), so the time of the grandchild
  // must not be attributed to the parent.
  grandchild->totalTime_ = 5ms;
  parent.totalTime_ = 7ms;
  parent.updateTotalTimeOfOptimizedOutChildren();
  EXPECT_EQ(child->totalTime_, 5ms);
  EXPECT_EQ(child->getOperationTime(), 0ms);
  EXPECT_EQ(optimizedOutLeaf->totalTime_, 0ms);
  EXPECT_EQ(parent.getOperationTime(), 2ms);

  // Children that were not optimized out are left untouched.
  grandchild->totalTime_ = 6ms;
  child->updateTotalTimeOfOptimizedOutChildren();
  EXPECT_EQ(grandchild->totalTime_, 6ms);
  EXPECT_EQ(child->totalTime_, 5ms);
}

// ________________________________________________________________
TEST(RuntimeInformation, setColumnNames) {
  RuntimeInformation rti;
  rti.columnNames_.push_back("?blimbim");
  rti.setColumnNames(makeVariableToColumnMap());
  EXPECT_TRUE(rti.columnNames_.empty());

  auto col = makeAlwaysDefinedColumn;
  using V = Variable;
  auto m = makeVariableToColumnMap({{V{"?x"}, col(1)}, {V{"?y"}, col(0)}});
  rti.setColumnNames(m);
  EXPECT_THAT(rti.columnNames_, ::testing::ElementsAre("?y", "?x"));
}

// ________________________________________________________________
TEST(RuntimeInformation, statusToString) {
  using enum RuntimeInformation::Status;
  using R = RuntimeInformation;
  EXPECT_EQ(R::toString(fullyMaterializedCompleted),
            "fully materialized completed");
  EXPECT_EQ(R::toString(lazilyMaterializedInProgress),
            "lazily materialized in progress");
  EXPECT_EQ(R::toString(lazilyMaterializedCompleted),
            "lazily materialized completed");
  EXPECT_EQ(R::toString(fullyMaterializedInProgress),
            "fully materialized in progress");
  EXPECT_EQ(R::toString(notStarted), "not started");
  EXPECT_EQ(R::toString(optimizedOut), "optimized out");
  EXPECT_EQ(R::toString(failed), "failed");
  EXPECT_EQ(R::toString(failedBecauseChildFailed),
            "failed because child failed");
  EXPECT_EQ(R::toString(cancelled), "cancelled");
  EXPECT_ANY_THROW(R::toString(static_cast<RuntimeInformation::Status>(72)));
}

// ________________________________________________________________
TEST(RuntimeInformation, formatDetailValue) {
  std::ostringstream s;
  // Imbue with the same locale as std::cout which uses for example
  // thousands separators.
  s.imbue(ad_utility::commaLocale);
  // So floats use fixed precision
  s << std::fixed << std::setprecision(2);
  using R = RuntimeInformation;
  R::formatDetailValue(s, "", 421234u);
  EXPECT_EQ(s.str(), "421,234");
  s.str("");

  R::formatDetailValue(s, "", -421234);
  EXPECT_EQ(s.str(), "-421,234");
  s.str("");

  R::formatDetailValue(s, "", -421.234);
  EXPECT_EQ(s.str(), "-421.23");
  s.str("");

  R::formatDetailValue(s, "", true);
  EXPECT_EQ(s.str(), "true");
  s.str("");

  R::formatDetailValue(s, "someTime", 48);
  EXPECT_EQ(s.str(), "48 ms");
  s.str("");
}

// ________________________________________________________________
TEST(RuntimeInformation, toStringAndJson) {
  RuntimeInformation child;
  child.descriptor_ = "child";
  child.numCols_ = 2;
  child.numRows_ = 7;
  child.columnNames_.emplace_back("?x");
  child.columnNames_.emplace_back("?y");
  child.totalTime_ = 3ms;
  child.cacheStatus_ = ad_utility::CacheStatus::cachedPinned;
  child.status_ = RuntimeInformation::Status::fullyMaterializedCompleted;
  child.addDetail("minor detail", 42);

  RuntimeInformation parent;
  parent.descriptor_ = "parent";
  parent.numCols_ = 6;
  parent.numRows_ = 4;
  parent.columnNames_.push_back("?alpha");
  parent.totalTime_ = 6ms;
  parent.cacheStatus_ = ad_utility::CacheStatus::computed;
  parent.status_ = RuntimeInformation::Status::fullyMaterializedCompleted;

  parent.children_.push_back(std::make_shared<RuntimeInformation>(child));

  auto str = parent.toString();
  ASSERT_EQ(str,
            "│\n"
            R"(├─ parent
│  result_size: 4 x 6
│  columns: ?alpha
│  total_time: 6 ms
│  operation_time: 3 ms
│  status: fully materialized completed
│  cache_status: computed
│  ┬
│  │
│  ├─ child
│  │  result_size: 7 x 2
│  │  columns: ?x, ?y
│  │  total_time: 3 ms
│  │  operation_time: 3 ms
│  │  status: fully materialized completed
│  │  cache_status: cached_pinned
│  │  original_total_time: 0 ms
│  │  original_operation_time: 0 ms
│  │    minor detail: 42
)");
  nlohmann::ordered_json j = parent;
  std::string expectedJson = R"(
{
"description": "parent",
"result_rows": 4,
"result_cols": 6,
"column_names": [
    "?alpha"
],
"total_time": 6,
"operation_time": 3,
"original_total_time": 0,
"original_operation_time": 0,
"cache_status": "computed",
"details": null,
"estimated_total_cost": 0,
"estimated_operation_cost": 0,
"estimated_column_multiplicities": [],
"estimated_size": 0,
"status": "fully materialized completed",
"children": [
    {
        "description": "child",
        "result_rows": 7,
        "result_cols": 2,
        "column_names": [
            "?x",
            "?y"
        ],
        "total_time": 3,
        "operation_time": 3,
        "original_total_time": 0,
        "original_operation_time": 0,
        "cache_status": "cached_pinned",
        "details": {
            "minor detail": 42
        },
        "estimated_total_cost": 0,
        "estimated_operation_cost": 0,
        "estimated_column_multiplicities": [],
        "estimated_size": 0,
        "status": "fully materialized completed",
        "children": []
    }
]
}
)";
  ASSERT_EQ(j, nlohmann::ordered_json::parse(expectedJson));
}

// Test the JSON of the information about the query planning.
TEST(RuntimeInformation, queryPlanningInfoToJson) {
  // Without any information, the planning took no time and has no components.
  QueryPlanningInfo qpi;
  EXPECT_EQ(nlohmann::ordered_json(qpi),
            nlohmann::ordered_json::parse(
                R"({"time_query_planning": 0, "time_query_planner_us": 0,
                    "query_planning": [],
                    "materialized_view_matching": []})"));

  // With two connected components, one planned with dynamic programming and one
  // greedily, and the matching of the materialized views against one basic
  // graph pattern.
  qpi.timeQueryPlanning = std::chrono::milliseconds{12};
  qpi.timeQueryPlanner = std::chrono::microseconds{11500};
  qpi.materializedViewMatching.push_back(
      {5, 2, 7, 1, false, std::chrono::microseconds{30}});
  qpi.queryPlanning.push_back(
      {PlanningAlgorithm::DYNAMIC_PROGRAMMING, 3, 6, 1500, 42});
  qpi.queryPlanning.push_back({PlanningAlgorithm::GREEDY, 20, 1501, 1500, 380});
  auto expected = nlohmann::ordered_json::parse(R"({
    "time_query_planning": 12,
    "time_query_planner_us": 11500,
    "query_planning": [
      {"algorithm": "dynamic-programming", "num_nodes": 3,
       "num_connected_subgraphs": 6, "budget": 1500,
       "num_candidate_plans": 42},
      {"algorithm": "greedy", "num_nodes": 20,
       "num_connected_subgraphs": 1501, "budget": 1500,
       "num_candidate_plans": 380}
    ],
    "materialized_view_matching": [
      {"num_triples": 5, "num_candidate_views": 2, "num_assignments": 7,
       "num_replacement_plans": 1, "truncated": false, "time_us": 30}
    ]
  })");
  EXPECT_EQ(nlohmann::ordered_json(qpi), expected);
}
