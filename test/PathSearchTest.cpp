// Copyright 2024, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Herrmann (johannes.r.herrmann(at)gmail.com)

#include <gtest/gtest.h>

#include "engine/QueryExecutionTree.h"
#include "engine/Result.h"
#include "engine/ValuesForTesting.h"
#include "engine/operation/PathSearch.h"
#include "gmock/gmock.h"
#include "util/IdTableHelpers.h"
#include "util/IdTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/OperationTestHelpers.h"

using ad_utility::testing::getQec;
namespace {
auto V = ad_utility::testing::VocabId;
auto I = ad_utility::testing::IntId;
using Var = Variable;
using Vars = std::vector<std::optional<Variable>>;

}  // namespace

Result performPathSearch(PathSearchConfiguration config, IdTable input,
                         Vars vars) {
  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(input), vars);
  PathSearch p = PathSearch(qec, std::move(subtree), std::move(config));

  return p.computeResult(false);
}

TEST(PathSearchTest, constructor) {
  auto qec = getQec();
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  auto sub = makeIdTableFromVector({});
  sub.setNumColumns(2);
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);

  IdColumn sources{V(0)};
  IdColumn targets{V(1)};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};
  PathSearch p = PathSearch(qec, std::move(subtree), config);
}

// Test that the columns of the start, end, and edge property variables are part
// of the cache key, because the cache key of the subtree doesn't determine
// them.
TEST(PathSearchTest, cacheKeyContainsColumnsOfSubtree) {
  auto qec = getQec();
  qec->getQueryTreeCache().clearAll();
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 IdColumn{V(0)},
                                 IdColumn{V(1)},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};
  // The subtrees are already sorted by the start and end column, so that no
  // `Sort` (whose cache key would contain these columns) is added.
  auto makePathSearch = [&qec, &config](VectorTable table, Vars vars,
                                        std::vector<ColumnIndex> sortedOn) {
    return PathSearch{qec,
                      ad_utility::makeExecutionTree<ValuesForTesting>(
                          qec, makeIdTableFromVector(table), std::move(vars),
                          false, std::move(sortedOn)),
                      config};
  };
  auto expectSameSubtreeKeyButDifferentKey = [](const PathSearch& a,
                                                const PathSearch& b) {
    EXPECT_EQ(a.getChildren().at(0)->getCacheKey(),
              b.getChildren().at(0)->getCacheKey());
    EXPECT_NE(a.getCacheKey(), b.getCacheKey());
  };

  // The same edge (so the same cache key of the subtree) in both directions.
  auto forward = makePathSearch({{0, 1}}, {Var{"?start"}, Var{"?end"}}, {0, 1});
  auto backward =
      makePathSearch({{0, 1}}, {Var{"?end"}, Var{"?start"}}, {1, 0});
  expectSameSubtreeKeyButDifferentKey(forward, backward);
  EXPECT_EQ(forward.getResult()->idTableView().numRows(), 1);
  EXPECT_EQ(backward.getResult()->idTableView().numRows(), 0);

  // The same edge with the edge property in a different column.
  config.edgeProperties_ = {Var{"?property"}};
  auto propertyFirst = makePathSearch(
      {{0, 1, 5, 6}},
      {Var{"?start"}, Var{"?end"}, Var{"?property"}, Var{"?other"}}, {0, 1});
  auto propertySecond = makePathSearch(
      {{0, 1, 5, 6}},
      {Var{"?start"}, Var{"?end"}, Var{"?other"}, Var{"?property"}}, {0, 1});
  expectSameSubtreeKeyButDifferentKey(propertyFirst, propertySecond);
  EXPECT_EQ(propertyFirst.getResult()->idTableView()(0, 4), V(5));
  EXPECT_EQ(propertySecond.getResult()->idTableView()(0, 4), V(6));
}

// Test that the cache key contains the settings `cartesian_` and
// `numPathsPerTarget_`, because they change the result.
TEST(PathSearchTest, cacheKeyContainsCartesianAndNumPathsPerTarget) {
  // A search with the default settings (`cartesian_` is true and
  // `numPathsPerTarget_` is not set) over a single edge.
  auto qec = getQec();
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 IdColumn{V(0)},
                                 IdColumn{V(1)},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};
  auto getKey = [&qec](PathSearchConfiguration config) {
    return PathSearch{qec,
                      ad_utility::makeExecutionTree<ValuesForTesting>(
                          qec, makeIdTableFromVector({{0, 1}}),
                          Vars{Var{"?start"}, Var{"?end"}}),
                      std::move(config)}
        .getCacheKey();
  };

  // The same search with `cartesian_` set to false has a different key.
  auto notCartesian = config;
  notCartesian.cartesian_ = false;
  EXPECT_NE(getKey(config), getKey(notCartesian));

  // The same search with `numPathsPerTarget_` set has a different key.
  auto onePathPerTarget = config;
  onePathPerTarget.numPathsPerTarget_ = 1;
  EXPECT_NE(getKey(config), getKey(onePathPerTarget));
}

TEST(PathSearchTest, emptyGraph) {
  auto sub = makeIdTableFromVector({});
  sub.setNumColumns(2);
  auto expected = makeIdTableFromVector({});
  expected.setNumColumns(4);

  IdColumn sources{V(0)};
  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 * 0 -> 1 -> 2 -> 3 -> 4
 */
TEST(PathSearchTest, singlePath) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0)},
      {V(1), V(2), I(0), I(1)},
      {V(2), V(3), I(0), I(2)},
      {V(3), V(4), I(0), I(3)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, singlePathWithProperties) {
  auto sub =
      makeIdTableFromVector({{0, 1, 10}, {1, 2, 20}, {2, 3, 30}, {3, 4, 40}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(10)},
      {V(1), V(2), I(0), I(1), V(20)},
      {V(2), V(3), I(0), I(2), V(30)},
      {V(3), V(4), I(0), I(3), V(40)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}, Variable{"?edgeProperty"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {Var{"?edgeProperty"}}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, singlePathAllSources) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(0)},
      {V(1), V(2), I(0), I(1), V(0)},
      {V(2), V(3), I(0), I(2), V(0)},
      {V(3), V(4), I(0), I(3), V(0)},
      {V(1), V(2), I(1), I(0), V(1)},
      {V(2), V(3), I(1), I(1), V(1)},
      {V(3), V(4), I(1), I(2), V(1)},
      {V(2), V(3), I(2), I(0), V(2)},
      {V(3), V(4), I(2), I(1), V(2)},
      {V(3), V(4), I(3), I(0), V(3)},
  });

  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?sources"},
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, singlePathAllTargets) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(1)},
      {V(0), V(1), I(1), I(0), V(2)},
      {V(1), V(2), I(1), I(1), V(2)},
      {V(0), V(1), I(2), I(0), V(3)},
      {V(1), V(2), I(2), I(1), V(3)},
      {V(2), V(3), I(2), I(2), V(3)},
      {V(0), V(1), I(3), I(0), V(4)},
      {V(1), V(2), I(3), I(1), V(4)},
      {V(2), V(3), I(3), I(2), V(4)},
      {V(3), V(4), I(3), I(3), V(4)},
  });

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 Var{"?targets"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *      0
 *     / \
 *  1 <   > 3
 *   \     /
 *    > 2 <
 */
TEST(PathSearchTest, twoPathsOneTarget) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {0, 3}, {3, 2}});
  auto expected = makeIdTableFromVector({
      {V(0), V(3), I(0), I(0)},
      {V(3), V(2), I(0), I(1)},
      {V(0), V(1), I(1), I(0)},
      {V(1), V(2), I(1), I(1)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(2)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *          0
 *         / \
 *      1 <   > 3
 *     /        \
 *  2 <          > 4
 */
TEST(PathSearchTest, twoPathsTwoTargets) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {0, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(3), I(0), I(0)},
      {V(3), V(4), I(0), I(1)},
      {V(0), V(1), I(1), I(0)},
      {V(1), V(2), I(1), I(1)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(2), V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *
 *    2<---1
 *     \   ^
 *      \  |
 *       > 0
 */
TEST(PathSearchTest, cycle) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 0}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(1)},
      {V(0), V(1), I(1), I(0), V(2)},
      {V(1), V(2), I(1), I(1), V(2)},
  });

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 Var{"?targets"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *
 *    2<---1--->3
 *     \   ^   /
 *      \  |  /
 *       > 0 <
 */
TEST(PathSearchTest, twoCycle) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 0}, {1, 3}, {3, 0}});
  auto expected = makeIdTableFromVector({{V(0), V(1), I(0), I(0), V(1)},
                                         {V(0), V(1), I(1), I(0), V(3)},
                                         {V(1), V(3), I(1), I(1), V(3)},
                                         {V(0), V(1), I(2), I(0), V(2)},
                                         {V(1), V(2), I(2), I(1), V(2)}});

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 Var{"?targets"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *
 *     0
 *    / \
 *   1   2
 *    \ / \
 *     3   4
 */
TEST(PathSearchTest, allPaths) {
  auto sub = makeIdTableFromVector({{0, 1}, {0, 2}, {1, 3}, {2, 3}, {2, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0), V(2)},
      {V(0), V(2), I(1), I(0), V(4)},
      {V(2), V(4), I(1), I(1), V(4)},
      {V(0), V(2), I(2), I(0), V(3)},
      {V(2), V(3), I(2), I(1), V(3)},
      {V(0), V(1), I(3), I(0), V(1)},
      {V(0), V(1), I(4), I(0), V(3)},
      {V(1), V(3), I(4), I(1), V(3)},
  });

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 Var{"?targets"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, allPathsWithPropertiesSwitched) {
  auto sub = makeIdTableFromVector({{0, 1, 10, 11},
                                    {1, 3, 20, 21},
                                    {0, 2, 30, 31},
                                    {2, 3, 40, 41},
                                    {2, 4, 50, 51}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0), V(2), V(31), V(30)},
      {V(0), V(2), I(1), I(0), V(4), V(31), V(30)},
      {V(2), V(4), I(1), I(1), V(4), V(51), V(50)},
      {V(0), V(2), I(2), I(0), V(3), V(31), V(30)},
      {V(2), V(3), I(2), I(1), V(3), V(41), V(40)},
      {V(0), V(1), I(3), I(0), V(1), V(11), V(10)},
      {V(0), V(1), I(4), I(0), V(3), V(11), V(10)},
      {V(1), V(3), I(4), I(1), V(3), V(21), V(20)},
  });

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}, Variable{"?edgeProperty1"},
               Variable{"?edgeProperty2"}};
  PathSearchConfiguration config{
      PathSearchAlgorithm::ALL_PATHS,
      sources,
      Var{"?targets"},
      Var{"?start"},
      Var{"?end"},
      Var{"?edgeIndex"},
      Var{"?pathIndex"},
      {Var{"?edgeProperty2"}, Var{"?edgeProperty1"}}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *
 *     0
 *     |\
 *     | \
 *     1->2->3
 */
TEST(PathSearchTest, allPathsPartialAllTargets) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {0, 2}, {2, 3}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0), V(2)},
      {V(0), V(2), I(1), I(0), V(3)},
      {V(2), V(3), I(1), I(1), V(3)},
      {V(0), V(1), I(2), I(0), V(1)},
      {V(0), V(1), I(3), I(0), V(2)},
      {V(1), V(2), I(3), I(1), V(2)},
      {V(0), V(1), I(4), I(0), V(3)},
      {V(1), V(2), I(4), I(1), V(3)},
      {V(2), V(3), I(4), I(2), V(3)},
  });

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 Var{"?targets"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, allPathsPartialAllSources) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {0, 2}, {2, 3}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0), V(0)},
      {V(2), V(3), I(0), I(1), V(0)},
      {V(0), V(1), I(1), I(0), V(0)},
      {V(1), V(2), I(1), I(1), V(0)},
      {V(2), V(3), I(1), I(2), V(0)},
      {V(1), V(2), I(2), I(0), V(1)},
      {V(2), V(3), I(2), I(1), V(1)},
      {V(2), V(3), I(3), I(0), V(2)},
  });

  IdColumn targets{V(3)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?sources"},
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 * 0 -> 1 -> 2 -> 3 -> 4
 *                     ^
 *                    /
 *                   5
 */
TEST(PathSearchTest, singlePathWithIrrelevantNode) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}, {5, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0)},
      {V(1), V(2), I(0), I(1)},
      {V(2), V(3), I(0), I(2)},
      {V(3), V(4), I(0), I(3)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *       0
 *       |
 *       1
 *      / \
 *     2   3
 *      \ /
 *       4
 *       |
 *       5
 */
TEST(PathSearchTest, elongatedDiamond) {
  auto sub =
      makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 4}, {3, 4}, {4, 5}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0)},
      {V(1), V(3), I(0), I(1)},
      {V(3), V(4), I(0), I(2)},
      {V(4), V(5), I(0), I(3)},
      {V(0), V(1), I(1), I(0)},
      {V(1), V(2), I(1), I(1)},
      {V(2), V(4), I(1), I(2)},
      {V(4), V(5), I(1), I(3)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(5)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________
TEST(PathSearchTest, numPathsPerTarget) {
  auto sub =
      makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 4}, {3, 4}, {4, 5}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0)},
      {V(1), V(3), I(0), I(1)},
      {V(3), V(4), I(0), I(2)},
      {V(0), V(1), I(1), I(0)},
      {V(1), V(3), I(1), I(1)},
      {V(3), V(4), I(1), I(2)},
      {V(4), V(5), I(1), I(3)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(4), V(5)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 1};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// Graph:
// 0 -> 1 -> 2 -> 3 -> 4
TEST(PathSearchTest, targetBeyondMaxDepth) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({});
  expected.setNumColumns(4);

  IdColumn sources{V(0)};
  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 std::nullopt,
                                 3};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// Graph:
// 0 -> 1 -> 2 -> 3 -> 4
//
// NOTE: Zero-length paths (a source that is itself a target) are never part
// of the result, because a path is represented by its edges. With `maxDepth`
// 0, no paths of length >= 1 are allowed either, so the result is empty.
TEST(PathSearchTest, maxDepthZeroYieldsNoPaths) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({});
  expected.setNumColumns(4);

  IdColumn sources{V(0)};
  IdColumn targets{V(1)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 std::nullopt,
                                 0};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// Graph:
// 0 -> 1 -> 2 -> 3 -> 4
TEST(PathSearchTest, targetWithinMaxDepth) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0)},
      {V(1), V(2), I(0), I(1)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(2)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 std::nullopt,
                                 2};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

/**
 * Graph:
 *  0       4
 *   \     /
 *    2-->3
 *   /     \
 *  1       5
 */
TEST(PathSearchTest, multiSourceMultiTargetallPaths) {
  auto sub = makeIdTableFromVector({{0, 2}, {1, 2}, {2, 3}, {3, 4}, {3, 5}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0)},
      {V(2), V(3), I(0), I(1)},
      {V(3), V(5), I(0), I(2)},
      {V(0), V(2), I(1), I(0)},
      {V(2), V(3), I(1), I(1)},
      {V(3), V(4), I(1), I(2)},
      {V(1), V(2), I(2), I(0)},
      {V(2), V(3), I(2), I(1)},
      {V(3), V(5), I(2), I(2)},
      {V(1), V(2), I(3), I(0)},
      {V(2), V(3), I(3), I(1)},
      {V(3), V(4), I(3), I(2)},
  });

  IdColumn sources{V(0), V(1)};
  IdColumn targets{V(4), V(5)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, multiSourceMultiTargetallPathsNotCartesian) {
  auto sub = makeIdTableFromVector({{0, 2}, {1, 2}, {2, 3}, {3, 4}, {3, 5}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0)},
      {V(2), V(3), I(0), I(1)},
      {V(3), V(4), I(0), I(2)},
      {V(1), V(2), I(1), I(0)},
      {V(2), V(3), I(1), I(1)},
      {V(3), V(5), I(1), I(2)},
  });

  IdColumn sources{V(0), V(1)};
  IdColumn targets{V(4), V(5)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 false};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, sourceBound) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto sourceTable = makeIdTableFromVector({{0}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(0)},
      {V(1), V(2), I(0), I(1), V(0)},
      {V(2), V(3), I(0), I(2), V(0)},
      {V(3), V(4), I(0), I(3), V(0)},
  });

  IdColumn targets{V(4)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);
  auto pathSearch = PathSearch(qec, std::move(subtree), std::move(config));

  Vars sourceTreeVars = {Var{"?source"}};
  auto sourceTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sourceTable), sourceTreeVars);
  auto bound = pathSearch.bindSides(sourceTree, 0);

  auto resultTable = bound->computeResult(false);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, targetBound) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto targetTable = makeIdTableFromVector({{4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(4)},
      {V(1), V(2), I(0), I(1), V(4)},
      {V(2), V(3), I(0), I(2), V(4)},
      {V(3), V(4), I(0), I(3), V(4)},
  });

  IdColumn sources{V(0)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);
  auto pathSearch = PathSearch(qec, std::move(subtree), std::move(config));

  Vars targetTreeVars = {Var{"?target"}};
  auto targetTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(targetTable), targetTreeVars);
  auto bound = pathSearch.bindSides(targetTree, std::nullopt, 0);

  auto resultTable = bound->computeResult(false);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

TEST(PathSearchTest, sourceAndTargetBound) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});
  auto sideTable = makeIdTableFromVector({{0, 4}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(0), V(4)},
      {V(1), V(2), I(0), I(1), V(0), V(4)},
      {V(2), V(3), I(0), I(2), V(0), V(4)},
      {V(3), V(4), I(0), I(3), V(0), V(4)},
  });

  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);
  auto pathSearch = PathSearch(qec, std::move(subtree), std::move(config));

  Vars sideTreeVars = {Var{"?source"}, Var{"?target"}};
  auto sideTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sideTable), sideTreeVars);
  auto bound = pathSearch.bindSides(sideTree, 0, 1);

  auto resultTable = bound->computeResult(false);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// Test that sources and targets from the same tree are pairs, even for a
// cartesian search, and that duplicate pairs yield duplicate paths.
TEST(PathSearchTest, sourceAndTargetBoundArePairs) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {3, 2}});
  auto sideTable = makeIdTableFromVector({{0, 1}, {3, 2}, {3, 2}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(0), V(1)},
      {V(3), V(2), I(1), I(0), V(3), V(2)},
      {V(3), V(2), I(2), I(0), V(3), V(2)},
  });

  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);
  auto pathSearch = PathSearch(qec, std::move(subtree), std::move(config));

  Vars sideTreeVars = {Var{"?source"}, Var{"?target"}};
  auto sideTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sideTable), sideTreeVars);
  auto bound = pathSearch.bindSides(sideTree, 0, 1);

  auto resultTable = bound->computeResult(false);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// Test that a side that is bound to an empty result matches no paths.
TEST(PathSearchTest, boundSideIsEmpty) {
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};
  auto qec = getQec();

  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}, {1, 2}}), vars);
  PathSearch pathSearch{qec, std::move(subtree), std::move(config)};
  auto makeEmptySide = [&qec](size_t numCols) {
    Vars sideVars = {Var{"?source"}, Var{"?target"}};
    sideVars.resize(numCols);
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, IdTable{numCols, ad_utility::testing::makeAllocator()}, sideVars);
  };

  auto sourceBound = pathSearch.bindSides(makeEmptySide(1), 0);
  EXPECT_EQ(sourceBound->computeResult(false).idTableView().numRows(), 0);

  auto targetBound = pathSearch.bindSides(makeEmptySide(1), std::nullopt, 0);
  EXPECT_EQ(targetBound->computeResult(false).idTableView().numRows(), 0);

  auto bothBound = pathSearch.bindSides(makeEmptySide(2), 0, 1);
  EXPECT_EQ(bothBound->computeResult(false).idTableView().numRows(), 0);
}

// Test that the results of the bound trees stay alive during the search when
// they are not cached (the search then holds their only reference).
TEST(PathSearchTest, boundSidesWithoutCaching) {
  // A graph with the edges `i -> i + numNodes` and one row `(i, i + numNodes)`
  // per edge in the side table.
  size_t numNodes = 10'000;
  IdTable sub{2, ad_utility::testing::makeAllocator()};
  for (size_t i = 0; i < numNodes; ++i) {
    sub.push_back({V(i), V(i + numNodes)});
  }
  IdTable sideTable = sub.clone();

  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qecCopy = *getQec();
  qecCopy.setDisableCachingOnlyForTesting(true);
  auto* qec = &qecCopy;
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);
  PathSearch pathSearch{qec, std::move(subtree), std::move(config)};
  Vars sideVars = {Var{"?source"}, Var{"?target"}};
  auto sideTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sideTable), sideVars);

  // Each source has exactly one path, which ends at its target.
  auto sourceBound = pathSearch.bindSides(sideTree, 0);
  EXPECT_EQ(sourceBound->computeResult(false).idTableView().numRows(),
            numNodes);
  auto targetBound = pathSearch.bindSides(sideTree, std::nullopt, 1);
  EXPECT_EQ(targetBound->computeResult(false).idTableView().numRows(),
            numNodes);
  auto bothBound = pathSearch.bindSides(sideTree, 0, 1);
  EXPECT_EQ(bothBound->computeResult(false).idTableView().numRows(), numNodes);
}

// _____________________________________________________________________________
TEST(PathSearchTest, clone) {
  auto sub = makeIdTableFromVector({{0, 1}});

  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(sub), vars);
  PathSearch pathSearch{qec, subtree, std::move(config)};

  auto clone = pathSearch.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(pathSearch, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), pathSearch.getDescriptor());

  std::array bounds{
      pathSearch.bindSides(subtree, 0)->bindSides(subtree, std::nullopt, 0),
      pathSearch.bindSides(subtree, 0, 0)};
  for (const auto& bound : bounds) {
    clone = bound->clone();
    ASSERT_TRUE(clone);
    EXPECT_THAT(*bound, IsDeepCopy(*clone));
    EXPECT_EQ(clone->getDescriptor(), bound->getDescriptor());
  }
}

// Test that `bindSides` binds a copy and leaves the original unbound.
TEST(PathSearchTest, bindSides) {
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}), vars);
  PathSearch pathSearch{qec, subtree, std::move(config)};

  auto sourceBound = pathSearch.bindSides(subtree, 0);
  EXPECT_TRUE(sourceBound->isSourceBound());
  EXPECT_FALSE(sourceBound->isTargetBound());
  EXPECT_FALSE(pathSearch.isSourceBound());

  auto targetBound = pathSearch.bindSides(subtree, std::nullopt, 0);
  EXPECT_FALSE(targetBound->isSourceBound());
  EXPECT_TRUE(targetBound->isTargetBound());
  EXPECT_FALSE(pathSearch.isTargetBound());

  auto bothBound = pathSearch.bindSides(subtree, 0, 1);
  EXPECT_TRUE(bothBound->isSourceBound());
  EXPECT_TRUE(bothBound->isTargetBound());

  // At least one side must be given, and a side cannot be bound twice.
  EXPECT_ANY_THROW(pathSearch.bindSides(subtree, std::nullopt, std::nullopt));
  EXPECT_ANY_THROW(sourceBound->bindSides(subtree, 0));
  EXPECT_ANY_THROW(targetBound->bindSides(subtree, std::nullopt, 0));
  EXPECT_ANY_THROW(sourceBound->bindSides(subtree, 0, 1));
}

// Test that the cache key depends on which columns of the bound tree are the
// sources and the targets.
TEST(PathSearchTest, cacheKeyDependsOnBoundColumns) {
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 Var{"?source"},
                                 Var{"?target"},
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto qec = getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}), vars);
  PathSearch pathSearch{qec, subtree, std::move(config)};

  // The same tree bound as (source, target) pairs in both column orders.
  EXPECT_NE(pathSearch.bindSides(subtree, 0, 1)->getCacheKey(),
            pathSearch.bindSides(subtree, 1, 0)->getCacheKey());

  // The same tree bound as source only and as target only, with each column.
  EXPECT_NE(pathSearch.bindSides(subtree, 0)->getCacheKey(),
            pathSearch.bindSides(subtree, 1)->getCacheKey());
  EXPECT_NE(pathSearch.bindSides(subtree, std::nullopt, 0)->getCacheKey(),
            pathSearch.bindSides(subtree, std::nullopt, 1)->getCacheKey());
}

// _____________________________________________________________________________
// Backtracking removes popped nodes from the active path before recording the
// next edge, so a triangle combined with a 2-cycle yields only simple paths.
TEST(PathSearchTest, triangleWithTwoCycleYieldsOnlySimplePaths) {
  auto sub =
      makeIdTableFromVector({{0, 1}, {0, 2}, {2, 1}, {1, 4}, {4, 1}, {1, 3}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0)},
      {V(2), V(1), I(0), I(1)},
      {V(1), V(3), I(0), I(2)},
      {V(0), V(1), I(1), I(0)},
      {V(1), V(3), I(1), I(1)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(3)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________
// Parallel edges with distinct edge properties into a node with a 2-cycle
// yield only simple paths.
TEST(PathSearchTest, parallelEdgesWithTwoCycleYieldsOnlySimplePaths) {
  auto sub = makeIdTableFromVector(
      {{0, 1, 10}, {0, 1, 11}, {1, 2, 20}, {2, 1, 21}, {1, 3, 30}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0), V(11)},
      {V(1), V(3), I(0), I(1), V(30)},
      {V(0), V(1), I(1), I(0), V(10)},
      {V(1), V(3), I(1), I(1), V(30)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(3)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}, Variable{"?rel"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {Var{"?rel"}}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________
TEST(PathSearchTest, numPathsPerTargetZeroYieldsNoPaths) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}});
  auto expected = makeIdTableFromVector({});
  expected.setNumColumns(4);

  IdColumn sources{V(0)};
  IdColumn targets{V(2)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 0};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________
// A self-loop on the source node is ignored so all emitted paths remain simple.
TEST(PathSearchTest, sourceSelfLoopIsIgnored) {
  auto sub = makeIdTableFromVector({{0, 0}, {0, 1}});
  auto expected = makeIdTableFromVector({
      {V(0), V(1), I(0), I(0)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(1)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {}};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________
// With both `numPathsPerTarget` and `maxDepth` set, reaching an intermediate
// node at `maxDepth` on a longer branch does not prevent a shallower branch
// from expanding that node.
TEST(PathSearchTest, numPathsPerTargetWithMaxDepthDoesNotPruneShorterPath) {
  auto sub = makeIdTableFromVector({{0, 2}, {2, 5}, {0, 9}, {9, 8}, {8, 2}});
  auto expected = makeIdTableFromVector({
      {V(0), V(2), I(0), I(0)},
      {V(2), V(5), I(0), I(1)},
  });

  IdColumn sources{V(0)};
  IdColumn targets{V(5)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 1,
                                 3};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  ASSERT_THAT(resultTable.idTableView(),
              ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________
// When a target node is reached at `maxDepth` before a shallower branch, the
// shallower branch still expands through it to reach downstream targets without
// emitting more than `numPathsPerTarget` paths ending at the intermediate
// target itself. Assertions are independent of which valid path DFS emits first
// for target 2.
TEST(PathSearchTest, numPathsPerTargetWithMaxDepthTargetAsIntermediate) {
  auto sub = makeIdTableFromVector({{0, 2}, {2, 5}, {0, 9}, {9, 8}, {8, 2}});
  IdColumn sources{V(0)};
  IdColumn targets{V(2), V(5)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};
  PathSearchConfiguration config{PathSearchAlgorithm::ALL_PATHS,
                                 sources,
                                 targets,
                                 Var{"?start"},
                                 Var{"?end"},
                                 Var{"?edgeIndex"},
                                 Var{"?pathIndex"},
                                 {},
                                 true,
                                 1,
                                 3};

  auto resultTable = performPathSearch(config, std::move(sub), vars);
  const auto& view = resultTable.idTableView();

  // Reconstruct paths grouped by pathIndex (col 2), ordered by edgeIndex (col
  // 3).
  std::map<int64_t, std::vector<std::pair<Id, Id>>> pathsByIndex;
  for (size_t r = 0; r < view.numRows(); ++r) {
    int64_t pathIdx = view(r, 2).getInt();
    size_t edgeIdx = static_cast<size_t>(view(r, 3).getInt());
    auto& edges = pathsByIndex[pathIdx];
    if (edges.size() <= edgeIdx) {
      edges.resize(edgeIdx + 1);
    }
    edges[edgeIdx] = {view(r, 0), view(r, 1)};
  }

  ASSERT_EQ(pathsByIndex.size(), 2);
  size_t pathsTo2 = 0;
  size_t pathsTo5 = 0;
  for (const auto& [idx, edges] : pathsByIndex) {
    ASSERT_FALSE(edges.empty());
    EXPECT_LE(edges.size(), 3);
    EXPECT_EQ(edges.front().first, V(0));
    if (edges.back().second == V(2)) {
      ++pathsTo2;
    } else if (edges.back().second == V(5)) {
      ++pathsTo5;
      EXPECT_EQ(edges,
                (std::vector<std::pair<Id, Id>>{{V(0), V(2)}, {V(2), V(5)}}));
    } else {
      FAIL() << "Unexpected path target: " << edges.back().second;
    }
  }
  EXPECT_EQ(pathsTo2, 1);
  EXPECT_EQ(pathsTo5, 1);
}

// _____________________________________________________________________________
// Adding a non-binding `maxDepth` produces the same result as an unbounded
// search under `numPathsPerTarget`.
TEST(PathSearchTest, numPathsPerTargetUnbindingMaxDepthMatchesUnbounded) {
  auto sub = makeIdTableFromVector(
      {{0, 1}, {0, 6}, {1, 4}, {4, 6}, {5, 4}, {6, 3}, {6, 4}, {6, 5}});
  IdColumn sources{V(0)};
  IdColumn targets{V(3)};
  Vars vars = {Variable{"?start"}, Variable{"?end"}};

  PathSearchConfiguration unbounded{PathSearchAlgorithm::ALL_PATHS,
                                    sources,
                                    targets,
                                    Var{"?start"},
                                    Var{"?end"},
                                    Var{"?edgeIndex"},
                                    Var{"?pathIndex"},
                                    {},
                                    true,
                                    2,
                                    std::nullopt};
  PathSearchConfiguration nonBindingMaxDepth{PathSearchAlgorithm::ALL_PATHS,
                                             sources,
                                             targets,
                                             Var{"?start"},
                                             Var{"?end"},
                                             Var{"?edgeIndex"},
                                             Var{"?pathIndex"},
                                             {},
                                             true,
                                             2,
                                             10};

  auto resUnbounded = performPathSearch(unbounded, sub.clone(), vars);
  auto resBounded = performPathSearch(nonBindingMaxDepth, std::move(sub), vars);
  ASSERT_THAT(resBounded.idTableView(),
              ::testing::UnorderedElementsAreArray(resUnbounded.idTableView()));
}
