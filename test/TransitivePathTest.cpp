// Copyright 2018, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Florian Kramer (florian.kramer@mail.uni-freiburg.de)
//         Johannes Herrmann (johannes.r.herrmann(at)gmail.com)

#include <gmock/gmock.h>

#include <cstddef>
#include <limits>
#include <memory>

#include "./util/ColumnStrippingTestHelpers.h"
#include "./util/IdTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/ValuesForTesting.h"
#include "engine/operation/EmptyPath.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/NeutralOptional.h"
#include "engine/operation/StripColumns.h"
#include "engine/operation/TransitivePathBase.h"
#include "engine/operation/TransitivePathBinSearch.h"
#include "engine/operation/TransitivePathHashMap.h"
#include "global/Constants.h"
#include "util/GTestHelpers.h"
#include "util/IdTableHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/OperationTestHelpers.h"

using ad_utility::testing::makeLocalVocab;

using ad_utility::testing::getQec;
namespace {
auto V = ad_utility::testing::VocabId;
auto I = ad_utility::testing::IntId;
auto iri = ad_utility::testing::iri;
using Vars = std::vector<std::optional<Variable>>;
using Graphs = qlever::index::GraphFilter<TripleComponent>;
auto U = Id::makeUndefined();
using namespace ::testing;
}  // namespace

// The first bool indicates if binary search should be used (true) or hash map
// based search (false). The second bool indicates if the result should be
// requested lazily.
class TransitivePathTest
    : public testing::TestWithParam<std::tuple<bool, bool>> {
 public:
  [[nodiscard]] static std::pair<std::shared_ptr<TransitivePathBase>,
                                 QueryExecutionContext*>
  makePath(IdTable input, const Vars& vars, TransitivePathSide left,
           TransitivePathSide right, size_t minDist, size_t maxDist,
           std::optional<std::string> turtleInput = std::nullopt,
           const std::optional<Variable>& graphVariable = std::nullopt,
           Graphs activeGraphs = Graphs::All()) {
    bool useBinSearch = std::get<0>(GetParam());
    ad_utility::testing::TestIndexConfig config;
    config.turtleInput = std::move(turtleInput);
    config.indexType = graphVariable.has_value() ? qlever::Filetype::NQuad
                                                 : qlever::Filetype::Turtle;
    auto qec = getQec(std::move(config));
    // Clear the cache to avoid crosstalk between tests.
    qec->clearCacheUnpinnedOnly();
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(input), vars);
    return {
        TransitivePathBase::makeTransitivePath(
            qec, std::move(subtree), std::move(left), std::move(right), minDist,
            maxDist, useBinSearch, std::move(activeGraphs), graphVariable),
        qec};
  }

  // ___________________________________________________________________________
  [[nodiscard]] static std::shared_ptr<TransitivePathBase> makePathUnbound(
      IdTable input, const Vars& vars, TransitivePathSide left,
      TransitivePathSide right, size_t minDist, size_t maxDist,
      std::optional<std::string> turtleInput = std::nullopt,
      const std::optional<Variable>& graphVariable = std::nullopt,
      Graphs activeGraphs = Graphs::All()) {
    auto [T, qec] =
        makePath(std::move(input), vars, std::move(left), std::move(right),
                 minDist, maxDist, std::move(turtleInput), graphVariable,
                 std::move(activeGraphs));
    return T;
  }

  // Create bound transitive path with a side table that is either a single
  // table or multiple ones.
  [[nodiscard]] static std::shared_ptr<TransitivePathBase> makePathBound(
      bool isLeft, IdTable input, Vars vars,
      std::variant<IdTable, std::vector<IdTable>> sideTable,
      size_t sideTableCol, Vars sideVars, TransitivePathSide left,
      TransitivePathSide right, size_t minDist, size_t maxDist,
      bool forceFullyMaterialized = false,
      const std::optional<Variable>& graphVariable = std::nullopt,
      std::optional<std::string> turtleInput = std::nullopt) {
    auto [T, qec] =
        makePath(std::move(input), vars, std::move(left), std::move(right),
                 minDist, maxDist, std::move(turtleInput), graphVariable);
    auto operation = getOperation(qec, sideTable, sideVars, sideTableCol,
                                  std::nullopt, forceFullyMaterialized);
    auto boundPath = isLeft
                         ? T->bindSides(operation, sideTableCol)
                         : T->bindSides(operation, std::nullopt, sideTableCol);

    EXPECT_TRUE(boundPath->isBoundOrId());
    return boundPath;
  }

  // Same as `makePathBound` but binds two columns of one table at once.
  [[nodiscard]] static std::shared_ptr<TransitivePathBase>
  makePathBoundOnBothSides(
      IdTable input, Vars vars,
      std::variant<IdTable, std::vector<IdTable>> sideTable,
      size_t leftSideTableCol, size_t rightSideTableCol, Vars sideVars,
      TransitivePathSide left, TransitivePathSide right, size_t minDist,
      size_t maxDist, bool forceFullyMaterialized = false,
      const std::optional<Variable>& graphVariable = std::nullopt,
      std::optional<std::string> turtleInput = std::nullopt) {
    auto [T, qec] =
        makePath(std::move(input), vars, std::move(left), std::move(right),
                 minDist, maxDist, std::move(turtleInput), graphVariable);
    auto op = getOperation(qec, sideTable, sideVars, leftSideTableCol,
                           rightSideTableCol, forceFullyMaterialized);
    auto boundPath = T->bindSides(op, leftSideTableCol, rightSideTableCol);

    EXPECT_TRUE(boundPath->isBoundOrId());
    return boundPath;
  }

  // Get the `operation` element for a side of a transitive path in form of a
  // `ValuesForTesting` tree. Its `cols` are sorted.
  [[nodiscard]] static std::shared_ptr<QueryExecutionTree> getOperation(
      QueryExecutionContext* qec,
      std::variant<IdTable, std::vector<IdTable>>& sideTable, Vars sideVars,
      size_t sideTableCol, std::optional<size_t> otherSideTableCol,
      bool forceFullyMaterialized) {
    auto cols = std::vector<ColumnIndex>{sideTableCol};
    if (otherSideTableCol.has_value()) {
      cols.emplace_back(otherSideTableCol.value());
    }
    return std::holds_alternative<IdTable>(sideTable)
               ? ad_utility::makeExecutionTree<ValuesForTesting>(
                     qec, std::move(std::get<IdTable>(sideTable)), sideVars,
                     false, std::move(cols), makeLocalVocab(), std::nullopt,
                     forceFullyMaterialized)
               : ad_utility::makeExecutionTree<ValuesForTesting>(
                     qec, std::move(std::get<std::vector<IdTable>>(sideTable)),
                     sideVars, false, std::move(cols));
  }

  // ___________________________________________________________________________
  static std::vector<IdTable> split(const IdTable& idTable) {
    std::vector<IdTable> result;
    for (const auto& row : idTable) {
      result.emplace_back(idTable.numColumns(), idTable.getAllocator());
      result.back().push_back(row);
    }
    return result;
  }

  // ___________________________________________________________________________
  static bool requestLaziness() { return std::get<1>(GetParam()); }

  // ___________________________________________________________________________
  static void assertResultMatchesIdTable(
      const Result& result, const IdTable& expected,
      ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(loc);
    using ::testing::UnorderedElementsAreArray;
    ASSERT_NE(result.isFullyMaterialized(), requestLaziness());
    if (requestLaziness()) {
      const auto& [idTable, localVocab] =
          aggregateTables(result.idTables(), expected.numColumns());
      EXPECT_THAT(idTable, UnorderedElementsAreArray(expected));
    } else {
      EXPECT_THAT(result.idTableView(), UnorderedElementsAreArray(expected));
    }
  }

  // Call testCase three times with differing arguments. This is used to test
  // scenarios where the same input table is delivered in different splits
  // either wrapped within a generator or as a single table.
  static void runTestWithForcedSideTableScenarios(
      const std::invocable<std::variant<IdTable, std::vector<IdTable>>,
                           bool> auto& testCase,
      IdTable idTable,
      ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    testCase(idTable.clone(), false);
    testCase(split(idTable), false);
    testCase(idTable.clone(), true);
  }
};

// _____________________________________________________________________________
TEST_P(TransitivePathTest, idToId) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 3}});

  auto expected = makeIdTableFromVector({{0, 3}});

  TransitivePathSide left(std::nullopt, 0, V(0), 0);
  TransitivePathSide right(std::nullopt, 1, V(3), 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, std::numeric_limits<size_t>::max());

  EXPECT_TRUE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, knownEmptyResult) {
  auto nonEmptySub = makeIdTableFromVector({{1, 1}});
  IdTable emptySub{2, nonEmptySub.getAllocator()};
  Vars vars = {Variable{"?start"}, Variable{"?target"}};

  TransitivePathSide fixedLeft{std::nullopt, 0, V(0), 0};
  TransitivePathSide fixedRight{std::nullopt, 1, V(3), 1};

  {
    auto T = makePathUnbound(emptySub.clone(), vars, fixedLeft, fixedRight, 1,
                             std::numeric_limits<size_t>::max());
    EXPECT_TRUE(T->isBoundOrId());
    EXPECT_TRUE(T->knownEmptyResult());
  }
  {
    auto T = makePathUnbound(nonEmptySub.clone(), vars, fixedLeft, fixedRight,
                             1, std::numeric_limits<size_t>::max());
    EXPECT_TRUE(T->isBoundOrId());
    EXPECT_FALSE(T->knownEmptyResult());
  }

  TransitivePathSide left{std::nullopt, 0, Variable{"?x"}, 0};
  TransitivePathSide right{std::nullopt, 1, Variable{"?y"}, 1};

  {
    auto T = makePathUnbound(emptySub.clone(), vars, left, right, 1,
                             std::numeric_limits<size_t>::max());
    EXPECT_FALSE(T->isBoundOrId());
    EXPECT_TRUE(T->knownEmptyResult());
  }
  {
    auto T = makePathUnbound(nonEmptySub.clone(), vars, left, right, 1,
                             std::numeric_limits<size_t>::max());
    EXPECT_FALSE(T->isBoundOrId());
    EXPECT_FALSE(T->knownEmptyResult());
  }

  for (bool isLeft : {true, false}) {
    {
      auto T = makePathBound(isLeft, emptySub.clone(), vars,
                             nonEmptySub.clone(), 0, vars, left, right, 0,
                             std::numeric_limits<size_t>::max());
      EXPECT_TRUE(T->isBoundOrId());
      EXPECT_FALSE(T->knownEmptyResult());
    }
    {
      auto T = makePathBound(isLeft, nonEmptySub.clone(), vars,
                             nonEmptySub.clone(), 0, vars, left, right, 0,
                             std::numeric_limits<size_t>::max());
      EXPECT_TRUE(T->isBoundOrId());
      EXPECT_FALSE(T->knownEmptyResult());
    }

    {
      auto T = makePathBound(isLeft, emptySub.clone(), vars, emptySub.clone(),
                             0, vars, left, right, 0,
                             std::numeric_limits<size_t>::max());
      EXPECT_TRUE(T->isBoundOrId());
      EXPECT_TRUE(T->knownEmptyResult());
    }
    {
      auto T = makePathBound(isLeft, nonEmptySub.clone(), vars,
                             emptySub.clone(), 0, vars, left, right, 0,
                             std::numeric_limits<size_t>::max());
      EXPECT_TRUE(T->isBoundOrId());
      EXPECT_TRUE(T->knownEmptyResult());
    }
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, idToVar) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 3}});

  auto expected = makeIdTableFromVector({{0, 1}, {0, 2}, {0, 3}});

  TransitivePathSide left(std::nullopt, 0, V(0), 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, std::numeric_limits<size_t>::max());

  EXPECT_TRUE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, varToId) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 3}});

  auto expected = makeIdTableFromVector({
      {2, 3},
      {1, 3},
      {0, 3},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, V(3), 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, std::numeric_limits<size_t>::max());

  EXPECT_TRUE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, idToVarMinLengthZero) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 3}});

  auto expected = makeIdTableFromVector({{0, 0}, {0, 1}, {0, 2}, {0, 3}});

  TransitivePathSide left(std::nullopt, 0, V(0), 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 0, std::numeric_limits<size_t>::max());

  EXPECT_TRUE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, varToIdMinLengthZero) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 3}});

  auto expected = makeIdTableFromVector({
      {3, 3},
      {2, 3},
      {1, 3},
      {0, 3},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, V(3), 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 0, std::numeric_limits<size_t>::max());

  EXPECT_TRUE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, varToVar) {
  auto sub = makeIdTableFromVector({
      {0, 1},
      {1, 2},
      {1, 3},
      {2, 3},
  });

  auto expected = makeIdTableFromVector({
      {0, 1},
      {0, 2},
      {0, 3},
      {1, 2},
      {1, 3},
      {2, 3},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, std::numeric_limits<size_t>::max());

  EXPECT_FALSE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, unlimitedMaxLength) {
  auto sub = makeIdTableFromVector({{0, 2},
                                    {2, 4},
                                    {4, 7},
                                    {0, 7},
                                    {3, 3},
                                    {7, 0},
                                    // Disconnected component.
                                    {V(10), V(11)}});

  auto expected = makeIdTableFromVector({{0, 2},
                                         {0, 4},
                                         {0, 7},
                                         {0, 0},
                                         {2, 4},
                                         {2, 7},
                                         {2, 0},
                                         {2, 2},
                                         {4, 7},
                                         {4, 0},
                                         {4, 2},
                                         {4, 4},
                                         {3, 3},
                                         {7, 0},
                                         {7, 2},
                                         {7, 4},
                                         {7, 7},
                                         {V(10), V(11)}});

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, std::numeric_limits<size_t>::max());

  EXPECT_FALSE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, idToLeftBound) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {1, 3}, {2, 3}, {3, 4}});

  auto leftOpTable = makeIdTableFromVector({
      {0, 1},
      {0, 2},
      {0, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 4, 0},
      {2, 4, 0},
      {3, 4, 0},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, V(4), 1);
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            true, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 1, {Variable{"?x"}, Variable{"?start"}},
            left, right, 0, std::numeric_limits<size_t>::max(),
            forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      leftOpTable.clone());
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            true, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 1, {std::nullopt, Variable{"?start"}},
            left, right, 0, std::numeric_limits<size_t>::max(),
            forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      std::move(leftOpTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, idToRightBound) {
  auto sub = makeIdTableFromVector({
      {0, 1},
      {1, 2},
      {1, 3},
      {2, 3},
      {3, 4},
  });

  auto rightOpTable = makeIdTableFromVector({
      {2, 5},
      {3, 5},
      {4, 5},
  });

  auto expected = makeIdTableFromVector({
      {0, 2, 5},
      {0, 3, 5},
      {0, 4, 5},
  });

  TransitivePathSide left(std::nullopt, 0, V(0), 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            false, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 0, {Variable{"?target"}, Variable{"?x"}},
            left, right, 0, std::numeric_limits<size_t>::max(),
            forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      rightOpTable.clone());
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            false, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 0, {Variable{"?target"}, std::nullopt},
            left, right, 0, std::numeric_limits<size_t>::max(),
            forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      std::move(rightOpTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, leftBoundToVar) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {2, 3},
      {2, 4},
      {3, 4},
  });

  auto leftOpTable = makeIdTableFromVector({
      {0, 1},
      {0, 2},
      {0, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 1, 0},
      {1, 2, 0},
      {1, 3, 0},
      {1, 4, 0},
      {2, 2, 0},
      {2, 3, 0},
      {2, 4, 0},
      {3, 3, 0},
      {3, 4, 0},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            true, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 1, {Variable{"?x"}, Variable{"?start"}},
            left, right, 0, std::numeric_limits<size_t>::max(),
            forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      std::move(leftOpTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, boundToVarWithUndef) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {2, 3},
      {2, 4},
      {3, 4},
  });

  auto rightOpTable = makeIdTableFromVector({
      {Id::makeUndefined(), 10},
      {2, 11},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 10},
      {1, 3, 10},
      {1, 4, 10},
      {2, 3, 10},
      {2, 4, 10},
      {3, 4, 10},
      {2, 3, 11},
      {2, 4, 11},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub), {Variable{"?internal1"}, Variable{"?internal2"}},
      std::move(rightOpTable), 0, {Variable{"?start"}, Variable{"?other"}},
      left, right, 1, std::numeric_limits<size_t>::max());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVarWithUndef) {
  auto sub = makeIdTableFromVector({
      {0, 5},
      {1, 2},
      {1, 4},
      {4, 3},
  });

  auto bindAndCompareResult = [&](auto& opTable, auto& expected) {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}},
        std::move(opTable), 1, 2,
        {Variable{"?side1"}, Variable{"?start"}, Variable{"?target"},
         Variable{"?side2"}},
        left, right, 1, std::numeric_limits<size_t>::max());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  };

  {
    auto opTable = makeIdTableFromVector({
        {10, 0, 2, 20},
        {10, 1, Id::makeUndefined(), 20},
    });
    auto expected = makeIdTableFromVector({
        {1, 4, 10, 20},
        {1, 2, 10, 20},
        {1, 3, 10, 20},
    });
    bindAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector({{10, Id::makeUndefined(), 3, 20}});
    auto expected = makeIdTableFromVector({{1, 3, 10, 20}, {4, 3, 10, 20}});
    bindAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector(
        {{10, Id::makeUndefined(), Id::makeUndefined(), 20}});
    auto expected = makeIdTableFromVector({
        {0, 5, 10, 20},
        {1, 2, 10, 20},
        {1, 3, 10, 20},
        {4, 3, 10, 20},
        {1, 4, 10, 20},
    });
    bindAndCompareResult(opTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, boundToVarWithUndefWithGraph) {
  auto sub = makeIdTableFromVector({
      {1, 2, 100},
      {2, 3, 100},
      {2, 4, 101},
      {3, 4, 101},
  });

  auto rightOpTable = makeIdTableFromVector({
      {Id::makeUndefined(), 10},
      {2, 11},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 10, 100},
      {1, 3, 10, 100},
      {2, 3, 10, 100},
      {2, 4, 10, 101},
      {3, 4, 10, 101},
      {2, 3, 11, 100},
      {2, 4, 11, 101},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(rightOpTable), 0, {Variable{"?start"}, Variable{"?other"}},
      left, right, 1, std::numeric_limits<size_t>::max(), false,
      Variable{"?g"});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVarWithUndefWithGraph) {
  auto sub = makeIdTableFromVector({
      {0, 5, 100},
      {1, 2, 100},
      {1, 4, 101},
      {4, 3, 101},
  });

  auto bindAndCompareResult = [&](auto& opTable, auto& expected) {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?i1"}, Variable{"?i2"}, Variable{"?g"}},
        std::move(opTable), 1, 2,
        {Variable{"?side1"}, Variable{"?start"}, Variable{"?target"},
         Variable{"?side2"}},
        left, right, 1, std::numeric_limits<size_t>::max(), false,
        Variable{"?g"});

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  };

  {
    auto opTable = makeIdTableFromVector({{10, 1, Id::makeUndefined(), 20}});
    auto expected = makeIdTableFromVector({
        {1, 4, 10, 20, 101},
        {1, 3, 10, 20, 101},
        {1, 2, 10, 20, 100},
    });
    bindAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector({{10, Id::makeUndefined(), 4, 20}});
    auto expected = makeIdTableFromVector({
        {1, 4, 10, 20, 101},
    });
    bindAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector(
        {{10, Id::makeUndefined(), Id::makeUndefined(), 20}});
    auto expected = makeIdTableFromVector({
        {0, 5, 10, 20, 100},
        {1, 2, 10, 20, 100},
        {1, 4, 10, 20, 101},
        {1, 3, 10, 20, 101},
        {4, 3, 10, 20, 101},
    });
    bindAndCompareResult(opTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, boundToVarWithUndefGraph) {
  auto sub = makeIdTableFromVector({
      {1, 2, 100},
      {2, 3, 100},
      {2, 4, 101},
      {3, 4, 101},
  });

  auto rightOpTable = makeIdTableFromVector({
      {1, 11, 100},
      {2, 10, Id::makeUndefined()},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 11, 100},
      {1, 3, 11, 100},
      {2, 3, 10, 100},
      {2, 4, 10, 101},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(rightOpTable), 0,
      {Variable{"?start"}, Variable{"?other"}, Variable{"?g"}}, left, right, 1,
      std::numeric_limits<size_t>::max(), false, Variable{"?g"});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVarWithUndefGraph) {
  auto sub = makeIdTableFromVector({
      {1, 2, 100},
      {2, 3, 100},
      {2, 4, 101},
      {3, 4, 100},
      {3, 4, 101},
      {4, 5, 101},
  });

  auto bindAndCompareResult = [&](auto& opTable, auto& expected) {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}, Variable{"?g"}},
        std::move(opTable), 1, 2,
        {Variable{"?side1"}, Variable{"?start"}, Variable{"?target"},
         Variable{"?side2"}, Variable{"?g"}},
        left, right, 1, std::numeric_limits<size_t>::max(), false,
        Variable{"?g"});

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  };
  {
    auto opTable = makeIdTableFromVector({{10, 1, 3, 20, Id::makeUndefined()}});
    auto expected = makeIdTableFromVector({{1, 3, 10, 20, 100}});
    bindAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector({{11, 2, 4, 21, Id::makeUndefined()}});
    auto expected =
        makeIdTableFromVector({{2, 4, 11, 21, 100}, {2, 4, 11, 21, 101}});
    bindAndCompareResult(opTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, rightBoundToVar) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {2, 3},
      {2, 4},
      {3, 4},
  });

  auto rightOpTable = makeIdTableFromVector({
      {2, 5},
      {3, 5},
      {4, 5},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 5},
      {1, 3, 5},
      {1, 4, 5},
      {2, 2, 5},
      {2, 3, 5},
      {2, 4, 5},
      {3, 3, 5},
      {3, 4, 5},
      {4, 4, 5},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            false, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 0, {Variable{"?target"}, Variable{"?x"}},
            left, right, 0, std::numeric_limits<size_t>::max(),
            forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      std::move(rightOpTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVar) {
  auto sub = makeIdTableFromVector({
      {0, 5},
      {1, 2},
      {1, 4},
      {4, 3},
      {4, 4},
  });

  auto opTable = makeIdTableFromVector({
      {10, 0, 2, 20},
      {11, 1, 3, 21},
      {12, 2, 3, 23},
      {13, 4, 4, 24},
  });

  auto expected = makeIdTableFromVector({
      {1, 3, 11, 21},
      {4, 4, 13, 24},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);

  auto testCaseFunc = [&](auto tableVariant, bool forceFullyMaterialized) {
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}},
        std::move(tableVariant), 1, 2,
        {
            Variable{"?side1"},
            Variable{"?start"},
            Variable{"?target"},
            Variable{"?side2"},
        },
        left, right, 1, std::numeric_limits<size_t>::max(),
        forceFullyMaterialized);

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  };

  runTestWithForcedSideTableScenarios(testCaseFunc, opTable.clone());

  runTestWithForcedSideTableScenarios(testCaseFunc, std::move(opTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVarGraphBoundAsAdditionalCol) {
  auto sub = makeIdTableFromVector({
      {1, 2, 10},
      {2, 3, 10},
      {1, 3, 20},
  });
  TransitivePathSide left(std::nullopt, 0, Variable{"?s"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?o"}, 1);

  auto bindPathAndCompareResult = [&](auto& opTable, const auto& expected) {
    runTestWithForcedSideTableScenarios(
        [&](auto tableVariant, bool forceFullyMaterialized) {
          auto T = makePathBoundOnBothSides(
              sub.clone(), {Variable{"?i1"}, Variable{"?i2"}, Variable{"?g"}},
              std::move(tableVariant), 0, 1,
              {Variable{"?s"}, Variable{"?o"}, Variable{"?g"}}, left, right, 1,
              std::numeric_limits<size_t>::max(), forceFullyMaterialized,
              Variable{"?g"});

          auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
          assertResultMatchesIdTable(resultTable, expected);
        },
        std::move(opTable));
  };
  auto expected = makeIdTableFromVector({
      {1, 3, 10},
      {1, 3, 20},
  });

  {
    auto opTable = makeIdTableFromVector({
        {1, 2, 20},
        {1, 3, 10},
        {1, 3, 20},
    });
    bindPathAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector({
        {1, 3, Id::makeUndefined()},
    });
    bindPathAndCompareResult(opTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVarGraphBoundAsSideCol) {
  // Combine the actual running of the test into a helper to reduce duplication
  // for all specific test scenarios tested within.
  auto runTestAndCompareResults = [](const Variable& leftVar,
                                     const Variable& rightVar,
                                     const IdTable& sub, const IdTable& opTable,
                                     const IdTable& expected,
                                     const std::string& index) {
    TransitivePathSide left(std::nullopt, 0, leftVar, 0);
    TransitivePathSide right(std::nullopt, 1, rightVar, 1);
    // Test both the "*" and "+" (min length 0 and 1) cases.
    for (const auto& minDist : {0, 1}) {
      runTestWithForcedSideTableScenarios(
          [&](auto tableVariant, bool forceFullyMaterialized) {
            auto T = makePathBoundOnBothSides(
                sub.clone(), {Variable{"?i1"}, Variable{"?i2"}, Variable{"?g"}},
                std::move(tableVariant), 0, 1, {leftVar, rightVar}, left, right,
                minDist, std::numeric_limits<size_t>::max(),
                forceFullyMaterialized, Variable{"?g"}, index);

            auto resultTable =
                T->computeResultOnlyForTesting(requestLaziness());
            assertResultMatchesIdTable(resultTable, expected);
          },
          opTable.clone());
    }
  };
  // This test has each case containing exactly 2 graph variables named "g1" and
  // "g2", hence we can hard-code a helper to get  exactly those from the index.
  auto getGraph1And2FromIndex = [](std::string index) {
    // Need to have the graphs as IRI for the empty
    // path checks to run correctly.
    ad_utility::testing::TestIndexConfig config;
    config.turtleInput = index;
    // Explicitly state the n-quad (triple + graph col) format.
    config.indexType = qlever::Filetype::NQuad;
    auto* qec = ad_utility::testing::getQec(std::move(config));
    auto getId = ad_utility::testing::makeGetId(qec->getIndex());
    Id g1 = getId("<g1>");
    Id g2 = getId("<g2>");
    return std::pair{g1, g2};
  };

  {
    // Graph variable bound as start column.
    std::string index =
        "<g1> <p> <b> <g1> ."
        "<g1> <p> <c> <g2> .";
    auto [g1, g2] = getGraph1And2FromIndex(index);

    auto sub = makeIdTableFromVector({
        {g1, 2, g1},
        {g1, 3, g2},
    });

    auto opTable = makeIdTableFromVector({
        {g1, 2},
        {g1, 3},
    });
    auto expected = makeIdTableFromVector({{g1, 2, g1}});
    runTestAndCompareResults(Variable{"?g"}, Variable{"?o"}, sub, opTable,
                             expected, index);
  };
  {
    // Graph variable bound as target column.
    std::string index =
        "<a>  <p> <g1> <g1> ."
        "<g2> <q> <z> <g1> . "
        "<a> <q> <z> <g2> .";
    auto [g1, g2] = getGraph1And2FromIndex(index);

    auto sub = makeIdTableFromVector({
        {1, g1, g1},
    });

    auto opTable = makeIdTableFromVector({
        {1, g1},
        {1, g2},
    });
    auto expected = makeIdTableFromVector({{1, g1, g1}});
    runTestAndCompareResults(Variable{"?x"}, Variable{"?g"}, sub, opTable,
                             expected, index);
  };
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, bothBoundToVarFlippedOrder) {
  // Test that the binding (index shifting therein) also works if the target
  // column is located before the start column in the `opTable`.
  auto sub = makeIdTableFromVector({
      {0, 5},
      {1, 2},
      {1, 4},
      {4, 3},
      {4, 4},
  });

  auto opTable = makeIdTableFromVector({
      {10, 2, 30, 0, 20},
      {11, 3, 31, 1, 21},
      {12, 3, 32, 2, 23},
      {13, 4, 33, 4, 24},
  });

  auto expected = makeIdTableFromVector({
      {1, 3, 11, 31, 21},
      {4, 4, 13, 33, 24},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);

  auto testCaseFunc = [&](auto tableVariant, bool forceFullyMaterialized) {
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}},
        std::move(tableVariant), 3, 1,
        {
            Variable{"?side1"},
            Variable{"?target"},
            Variable{"?side3"},
            Variable{"?start"},
            Variable{"?side2"},
        },
        left, right, 1, std::numeric_limits<size_t>::max(),
        forceFullyMaterialized);

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  };

  runTestWithForcedSideTableScenarios(testCaseFunc, opTable.clone());

  runTestWithForcedSideTableScenarios(testCaseFunc, std::move(opTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, amountOfPayloadColumnsExceedsStaticLimit) {
  // This tests the specific behaviour of the code when there are more payload
  // columns given as defined in `DEFAULT_MAX_NUM_COLUMNS_STATIC_ID_TABLE`.
  auto sub = makeIdTableFromVector({
      {1, 2},
      {1, 4},
      {4, 3},
      {4, 4},
  });

  auto rightOpTable = makeIdTableFromVector({{3}});

  auto expected = makeIdTableFromVector({{4, 3}, {1, 3}});

  std::vector<std::optional<Variable>> sideVariables = {Variable{"?target"}};

  for (size_t col = 1; col < DEFAULT_MAX_NUM_COLUMNS_STATIC_ID_TABLE + 2;
       col++) {
    auto colPayloadId = V(10 + col);
    rightOpTable.addEmptyColumn();
    rightOpTable.at(0, col) = colPayloadId;

    expected.addEmptyColumn();
    expected.at(0, col + 1) = colPayloadId;
    expected.at(1, col + 1) = colPayloadId;
    sideVariables.emplace_back(
        std::optional{Variable{"?x" + std::to_string(col)}});
  }

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  runTestWithForcedSideTableScenarios(
      [&](auto tableVariant, bool forceFullyMaterialized) {
        auto T = makePathBound(
            false, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
            std::move(tableVariant), 0, sideVariables, left, right, 1,
            std::numeric_limits<size_t>::max(), forceFullyMaterialized);

        auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
        assertResultMatchesIdTable(resultTable, expected);
      },
      std::move(rightOpTable));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, startNodesWithNoMatchesRightBound) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {3, 4},
  });

  auto rightOpTable = makeIdTableFromVector({
      {2, 5},
      {3, 6},
      {4, 7},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 5},
      {3, 4, 7},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      false, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
      split(rightOpTable), 0, {Variable{"?target"}, Variable{"?x"}}, left,
      right, 1, std::numeric_limits<size_t>::max());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, emptySideTable) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {3, 4},
  });

  auto expected = makeIdTableFromVector({});
  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    // Single side bound to empty side table.
    auto T = makePathBound(true, sub.clone(),
                           {Variable{"?start"}, Variable{"?target"}},
                           std::vector<IdTable>{}, 0, {Variable{"?start"}},
                           left, right, 0, std::numeric_limits<size_t>::max());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    // Both sides bound to empty side table. This should not happen in practice.
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}},
        std::vector<IdTable>{}, 0, 0, {Variable{"?start"}}, left, right, 0,
        std::numeric_limits<size_t>::max());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, startNodesWithNoMatchesLeftBound) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {3, 4},
  });

  auto leftOpTable = makeIdTableFromVector({
      {2, 5},
      {3, 6},
      {4, 7},
  });

  auto expected = makeIdTableFromVector({
      {3, 4, 6},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, sub.clone(), {Variable{"?start"}, Variable{"?target"}},
      split(leftOpTable), 0, {Variable{"?start"}, Variable{"?x"}}, left, right,
      1, std::numeric_limits<size_t>::max());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, maxLength2FromVariable) {
  auto sub = makeIdTableFromVector({
      {0, 2},
      {2, 4},
      {4, 7},
      {0, 7},
      {3, 3},
      {7, 0},
      // Disconnected component.
      {10, 11},
  });

  auto expected = makeIdTableFromVector({{0, 2},
                                         {0, 4},
                                         {0, 7},
                                         {0, 0},
                                         {2, 4},
                                         {2, 7},
                                         {4, 7},
                                         {4, 0},
                                         {3, 3},
                                         {7, 0},
                                         {7, 2},
                                         {7, 7},
                                         {10, 11}});

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, 2);

  EXPECT_FALSE(T->isBoundOrId());
  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, maxLength2FromId) {
  auto sub = makeIdTableFromVector({
      {0, 2},
      {2, 4},
      {4, 7},
      {0, 7},
      {3, 3},
      {7, 0},
      // Disconnected component.
      {10, 11},
  });

  auto expected = makeIdTableFromVector({
      {7, 0},
      {7, 2},
      {7, 7},
  });

  TransitivePathSide left(std::nullopt, 0, V(7), 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, 2);

  EXPECT_TRUE(T->isBoundOrId());
  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, maxLength2ToId) {
  auto sub = makeIdTableFromVector({
      {0, 2},
      {2, 4},
      {4, 7},
      {0, 7},
      {3, 3},
      {7, 0},
      // Disconnected component.
      {10, 11},
  });

  auto expected = makeIdTableFromVector({
      {0, 2},
      {7, 2},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, V(2), 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 1, 2);

  EXPECT_TRUE(T->isBoundOrId());
  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
// Exactly `n` occurrences (`{n}` with `n > 1`); on a chain graph the result
// must contain only the pairs at distance `n`.
TEST_P(TransitivePathTest, exactLengthGreaterThanOne) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});

  auto expected = makeIdTableFromVector({{0, 2}, {1, 3}, {2, 4}});

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 2, 2);

  EXPECT_FALSE(T->isBoundOrId());
  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
// `{n,m}` with `n > m` (e.g. `{5,3}`). The natural reading of the W3C
// equivalence (empty union over `[n, m]`) is "empty result", and QLever's
// DFS produces exactly that.
TEST_P(TransitivePathTest, minGreaterThanMaxIsEmpty) {
  auto sub = makeIdTableFromVector({{0, 1}, {1, 2}, {2, 3}, {3, 4}});

  IdTable expected{2, sub.getAllocator()};

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T =
      makePathUnbound(std::move(sub), {Variable{"?start"}, Variable{"?target"}},
                      left, right, 5, 3);

  EXPECT_FALSE(T->isBoundOrId());
  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, zeroLength) {
  std::string index = "<a> a 0 , 1 , 2 , 4 , 7 , 10 , 11 .";

  auto sub = makeIdTableFromVector(
      {
          {0, 2},
          {2, 4},
          {4, 7},
          {0, 7},
          {10, 11},
      },
      Id::makeFromInt);

  auto expected = makeIdTableFromVector({{0, 0},
                                         {0, 2},
                                         {0, 4},
                                         {0, 7},
                                         {1, 1},
                                         {2, 2},
                                         {2, 4},
                                         {2, 7},
                                         {4, 4},
                                         {4, 7},
                                         {10, 10},
                                         {10, 11},
                                         {7, 7},
                                         {11, 11}},
                                        Id::makeFromInt);
  // Add missing subject <a> before comparing
  expected.emplace_back();
  expected.at(expected.size() - 1, 0) =
      Id::makeFromVocabIndex(VocabIndex::make(0));
  expected.at(expected.size() - 1, 1) =
      Id::makeFromVocabIndex(VocabIndex::make(0));

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathUnbound(
      std::move(sub), {Variable{"?start"}, Variable{"?target"}}, left, right, 0,
      std::numeric_limits<size_t>::max(), std::move(index));

  EXPECT_FALSE(T->isBoundOrId());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, zeroLengthBothSidesBound) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {2, 3},
      {1, 4},
  });
  TransitivePathSide left(std::nullopt, 0, Variable{"?s"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?o"}, 1);

  auto bindPathAndCompareResult = [&](auto& opTable, const auto& expected) {
    runTestWithForcedSideTableScenarios(
        [&](auto tableVariant, bool forceFullyMaterialized) {
          auto T = makePathBoundOnBothSides(
              sub.clone(), {Variable{"?i1"}, Variable{"?i2"}},
              std::move(tableVariant), 0, 1, {Variable{"?s"}, Variable{"?o"}},
              left, right, 0, std::numeric_limits<size_t>::max(),
              forceFullyMaterialized);

          auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
          assertResultMatchesIdTable(resultTable, expected);
        },
        std::move(opTable));
  };

  {
    auto opTable = makeIdTableFromVector({
        {1, 1},
        {2, 1},
    });
    auto expected = makeIdTableFromVector({{1, 1}});
    bindPathAndCompareResult(opTable, expected);
  }
  {
    auto opTable = makeIdTableFromVector({
        {10, 10},
    });
    auto expected = makeIdTableFromVector({});
    bindPathAndCompareResult(opTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, zeroLengthWithLiteralsNotInIndex) {
  std::string index = "<a> a 0 , 1 , 2 , 4 .";

  auto sub = makeIdTableFromVector(
      {
          {0, 2},
          {2, 4},
      },
      Id::makeFromInt);

  // The empty path matches a hardcoded value even if it doesn't occur in the
  // knowledge graph at all.
  auto expected = makeIdTableFromVector({{1337, 1337}}, Id::makeFromInt);

  {
    TransitivePathSide left(std::nullopt, 0, 1337, 0);
    TransitivePathSide right(std::nullopt, 1, 1337, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}}, left, right, 0,
        std::numeric_limits<size_t>::max(), index);

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }

  {
    TransitivePathSide left(std::nullopt, 0, 1337, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}}, left, right, 0,
        std::numeric_limits<size_t>::max(), index);

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }

  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, 1337, 1);
    auto T = makePathUnbound(
        std::move(sub), {Variable{"?start"}, Variable{"?target"}}, left, right,
        0, std::numeric_limits<size_t>::max(), std::move(index));

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, literalsNotInIndex) {
  std::string index = "<a> a 0 , 1 , 2 , 4 .";

  auto sub = makeIdTableFromVector(
      {
          {0, 2},
          {2, 4},
      },
      Id::makeFromInt);

  auto expected = IdTable{2, ad_utility::testing::makeAllocator()};

  {
    TransitivePathSide left(std::nullopt, 0, 1337, 0);
    TransitivePathSide right(std::nullopt, 1, 1337, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}}, left, right, 1,
        std::numeric_limits<size_t>::max(), index);

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }

  {
    TransitivePathSide left(std::nullopt, 0, 1337, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?start"}, Variable{"?target"}}, left, right, 1,
        std::numeric_limits<size_t>::max(), index);

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }

  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, 1337, 1);
    auto T = makePathUnbound(
        std::move(sub), {Variable{"?start"}, Variable{"?target"}}, left, right,
        1, std::numeric_limits<size_t>::max(), std::move(index));

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, literalsNotInIndexButInDeltaTriples) {
  using ad_utility::triple_component::Literal;
  ad_utility::testing::TestIndexConfig config;
  config.turtleInput = "<a> a 0 , 1 , 2 , 4 .";
  auto* qec = getQec(std::move(config));
  std::string literal = "my-literal";

  auto makeCustomPath = [qec](IdTable input, const Vars& vars,
                              TransitivePathSide left, TransitivePathSide right,
                              size_t minDist, size_t maxDist) {
    bool useBinSearch = std::get<0>(GetParam());
    // Clear the cache to avoid crosstalk between tests.
    qec->clearCacheUnpinnedOnly();
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(input), vars);
    return TransitivePathBase::makeTransitivePath(
        qec, std::move(subtree), std::move(left), std::move(right), minDist,
        maxDist, useBinSearch,
        qlever::index::GraphFilter<TripleComponent>::All(), std::nullopt);
  };

  // Simulate entries in the delta triples by using entries that are not in the
  // index
  // Note: the entries in this local vocab are destroyed when this test is done.
  // It is therefore crucial that the `makePath...` functions clear the cache,
  // s.t. subsequent tests do not read results with a dangling local vocab from
  // the cache (Currently the indexes used for testing are `static` which should
  // be changed in the future).
  LocalVocab localVocab = makeLocalVocab();
  auto id = Id::makeFromLocalVocabIndex(localVocab.getIndexAndAddIfNotContained(
      LocalVocabEntry::literalWithoutQuotes(literal,
                                            qec->getLocalVocabContext())));
  auto sub = makeIdTableFromVector({
      {id, id},
  });

  IdTable expected = sub.clone();

  TripleComponent reference = Literal::literalWithoutQuotes(literal);

  {
    TransitivePathSide left(std::nullopt, 0, reference, 0);
    TransitivePathSide right(std::nullopt, 1, reference, 1);
    auto T =
        makeCustomPath(sub.clone(), {Variable{"?start"}, Variable{"?target"}},
                       left, right, 1, std::numeric_limits<size_t>::max());

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }

  {
    TransitivePathSide left(std::nullopt, 0, reference, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T =
        makeCustomPath(sub.clone(), {Variable{"?start"}, Variable{"?target"}},
                       left, right, 1, std::numeric_limits<size_t>::max());

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }

  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, reference, 1);
    auto T = makeCustomPath(std::move(sub),
                            {Variable{"?start"}, Variable{"?target"}}, left,
                            right, 1, std::numeric_limits<size_t>::max());

    EXPECT_TRUE(T->isBoundOrId());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, clone) {
  auto sub = makeIdTableFromVector({{0, 2}});

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  {
    auto transitivePath =
        makePathUnbound(sub.clone(), {Variable{"?start"}, Variable{"?target"}},
                        left, right, 0, std::numeric_limits<size_t>::max());

    EXPECT_FALSE(transitivePath->isBoundOrId());

    auto clone = transitivePath->clone();
    ASSERT_TRUE(clone);
    EXPECT_THAT(*transitivePath, IsDeepCopy(*clone));
    EXPECT_EQ(clone->getDescriptor(), transitivePath->getDescriptor());
  }
  {
    auto transitivePath = makePathBound(
        false, std::move(sub), {Variable{"?start"}, Variable{"?target"}},
        sub.clone(), 0, {Variable{"?start"}, Variable{"?other"}}, left, right,
        0, std::numeric_limits<size_t>::max());

    auto clone = transitivePath->clone();
    ASSERT_TRUE(clone);
    EXPECT_THAT(*transitivePath, IsDeepCopy(*clone));
    EXPECT_EQ(clone->getDescriptor(), transitivePath->getDescriptor());
  }
  {
    auto transitivePath = makePathBound(
        true, std::move(sub), {Variable{"?start"}, Variable{"?target"}},
        sub.clone(), 0, {Variable{"?target"}, Variable{"?other"}}, left, right,
        0, std::numeric_limits<size_t>::max());

    auto clone = transitivePath->clone();
    ASSERT_TRUE(clone);
    EXPECT_THAT(*transitivePath, IsDeepCopy(*clone));
    EXPECT_EQ(clone->getDescriptor(), transitivePath->getDescriptor());
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, sameVariableOnBothSidesBound) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {2, 1},
      {3, 4},
      {4, 3},
  });

  auto sideTable = makeIdTableFromVector({
      {1},
      {2},
  });

  auto expected = makeIdTableFromVector({
      {1, 1},
      {2, 2},
  });

  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?var"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?var"}, 1);
    auto T = makePathBound(false, sub.clone(),
                           {Variable{"?internal1"}, Variable{"?internal2"}},
                           split(sideTable), 0, {Variable{"?var"}}, left, right,
                           1, std::numeric_limits<size_t>::max());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?var"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?var"}, 1);
    auto T = makePathBound(true, sub.clone(),
                           {Variable{"?internal1"}, Variable{"?internal2"}},
                           split(sideTable), 0, {Variable{"?var"}}, left, right,
                           1, std::numeric_limits<size_t>::max());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?var"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?var"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?internal1"}, Variable{"?internal2"}},
        split(sideTable), 0, 0, {Variable{"?var"}}, left, right, 0,
        std::numeric_limits<size_t>::max());

    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
}

// _____________________________________________________________________________
// Extends `sameVariableOnBothSidesBound` by cases where two of the three
// columns (start, target and graph) are the same variable.
TEST_P(TransitivePathTest, sameVariableOnBothSidesOrGraphBound) {
  auto sub = makeIdTableFromVector({
      {1, 2, 1},
      {2, 1, 1},
  });

  {
    auto sideTable = makeIdTableFromVector({{1, 1}});
    auto expected = makeIdTableFromVector({{1, 1, 1}});

    TransitivePathSide left(std::nullopt, 0, Variable{"?s"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?t"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?s"}, Variable{"?t"}, Variable{"?t"}},
        split(sideTable), 0, 1, {Variable{"?s"}, Variable{"?t"}}, left, right,
        1, std::numeric_limits<size_t>::max(), false, Variable{"?t"});
    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
  {
    auto sideTable = makeIdTableFromVector({{1, 2}});
    auto expected = makeIdTableFromVector({{1, 2, 1}});

    TransitivePathSide left(std::nullopt, 0, Variable{"?s"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?t"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?s"}, Variable{"?t"}, Variable{"?s"}},
        split(sideTable), 0, 1, {Variable{"?s"}, Variable{"?t"}}, left, right,
        1, std::numeric_limits<size_t>::max(), false, Variable{"?s"});
    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
  {
    auto sideTable = makeIdTableFromVector({{2, 1}});
    auto expected = makeIdTableFromVector({{2, 2, 1}});

    TransitivePathSide left(std::nullopt, 0, Variable{"?s"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?t"}, 1);
    auto T = makePathBoundOnBothSides(
        sub.clone(), {Variable{"?s"}, Variable{"?s"}, Variable{"?g"}},
        split(sideTable), 0, 0, {Variable{"?s"}, Variable{"?g"}}, left, right,
        1, std::numeric_limits<size_t>::max(), false, Variable{"?g"});
    auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
    assertResultMatchesIdTable(resultTable, expected);
  }
  {
    auto sideTable = makeIdTableFromVector({
        {1, 1, 7},
        {2, 2, 7},
    });
    auto expected = makeIdTableFromVector({{1, 1, 7, 1}});

    TransitivePathSide left(std::nullopt, 0, Variable{"?x"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
    runTestWithForcedSideTableScenarios(
        [&](auto tableVariant, bool forceFullyMaterialized) {
          auto T = makePathBoundOnBothSides(
              sub.clone(), {Variable{"?x"}, Variable{"?g"}, Variable{"?g"}},
              std::move(tableVariant), 0, 1,
              {Variable{"?x"}, Variable{"?g"}, Variable{"?z"}}, left, right, 1,
              std::numeric_limits<size_t>::max(), forceFullyMaterialized,
              Variable{"?g"});
          auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
          assertResultMatchesIdTable(resultTable, expected);
        },
        std::move(sideTable));
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, sameVariableOnBothSidesUnbound) {
  auto sub = makeIdTableFromVector({
      {1, 2},
      {2, 1},
      {3, 4},
      {4, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 1},
      {2, 2},
      {3, 3},
      {4, 4},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?var"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?var"}, 1);
  auto T = makePathUnbound(std::move(sub),
                           {Variable{"?internal1"}, Variable{"?internal2"}},
                           left, right, 1, std::numeric_limits<size_t>::max());

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, sameVariableResultsInDifferentCacheKey) {
  auto sub = makeIdTableFromVector({
      {1, 2},
  });

  TransitivePathSide left{std::nullopt, 0, Variable{"?var"}, 0};
  TransitivePathSide right1{std::nullopt, 1, Variable{"?var"}, 1};
  TransitivePathSide right2{std::nullopt, 1, Variable{"?other"}, 1};
  auto T1 = makePathUnbound(
      std::move(sub), {Variable{"?internal1"}, Variable{"?internal2"}}, left,
      right1, 1, std::numeric_limits<size_t>::max());
  auto T2 = makePathUnbound(
      std::move(sub), {Variable{"?internal1"}, Variable{"?internal2"}}, left,
      right2, 1, std::numeric_limits<size_t>::max());

  EXPECT_NE(T1->getCacheKey(), T2->getCacheKey());
}

// Test that the cache keys of two `TransitivePathSide`s are different if their
// fixed values are different numbers.
TEST(TransitivePathSide, cacheKeyOfNumbers) {
  auto cacheKey = [](TripleComponent value) {
    TransitivePathSide side{std::nullopt, 0, std::move(value), 0};
    return std::string{side.getCacheKey(ad_utility::testing::makeAllocator())};
  };

  // Equal values have the same cache key.
  EXPECT_EQ(cacheKey(1.0), cacheKey(1.0));

  // The integer `1` and the double `1.0` have different cache keys.
  EXPECT_NE(cacheKey(1), cacheKey(1.0));

  // Two doubles that only differ after the sixth significant digit have
  // different cache keys.
  EXPECT_NE(cacheKey(3.14159), cacheKey(3.14159265358979));
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, columnContainsOnlyKnowledgeGraphNodes) {
  auto sub = makeIdTableFromVector({{0, 2}});

  {
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathBound(
        false, sub.clone(), {Variable{"?internal1"}, Variable{"?internal2"}},
        sub.clone(), 0, {Variable{"?start"}, Variable{"?other"}}, left, right,
        0, std::numeric_limits<size_t>::max());

    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?start"}));
    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?target"}));
    EXPECT_FALSE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?other"}));
    EXPECT_THROW(
        T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?internal1"}),
        ad_utility::Exception);
    EXPECT_THROW(
        T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?internal2"}),
        ad_utility::Exception);
    EXPECT_THROW(
        T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?notExisting"}),
        ad_utility::Exception);
  }

  {
    // The empty path copies the hardcoded value over to `?target` without
    // checking it against the knowledge graph.
    TransitivePathSide left(std::nullopt, 0, 1, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?internal1"}, Variable{"?internal2"}}, left,
        right, 0, std::numeric_limits<size_t>::max());

    EXPECT_FALSE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?target"}));
    EXPECT_THROW(
        T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?internal1"}),
        ad_utility::Exception);
    EXPECT_THROW(
        T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?internal2"}),
        ad_utility::Exception);
    EXPECT_THROW(
        T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?notExisting"}),
        ad_utility::Exception);
  }

  {
    // The same holds if the hardcoded value is on the right hand side.
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, 1, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?internal1"}, Variable{"?internal2"}}, left,
        right, 0, std::numeric_limits<size_t>::max());

    EXPECT_FALSE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?start"}));
  }

  {
    // Without the empty path every value stems from the knowledge graph again.
    TransitivePathSide left(std::nullopt, 0, 1, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathUnbound(
        sub.clone(), {Variable{"?internal1"}, Variable{"?internal2"}}, left,
        right, 1, std::numeric_limits<size_t>::max());

    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?target"}));
  }

  {
    // Payload columns are copied over from the bound side verbatim, so they
    // inherit its guarantee. Here they stem from an index scan.
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto [T, qec] = makePath(std::move(sub),
                             {Variable{"?internal1"}, Variable{"?internal2"}},
                             left, right, 1, std::numeric_limits<size_t>::max(),
                             "<a> <b> <c> . <a> <b> <d> .");
    auto indexScan = ad_utility::makeExecutionTree<IndexScan>(
        qec, Permutation::Enum::PSO,
        SparqlTripleSimple{Variable{"?start"}, iri("<b>"), Variable{"?other"}});
    auto boundPath =
        T->bindSides(indexScan, std::nullopt,
                     indexScan->getVariableColumn(Variable{"?start"}));

    EXPECT_TRUE(
        boundPath->columnContainsOnlyKnowledgeGraphNodes(Variable{"?start"}));
    EXPECT_TRUE(
        boundPath->columnContainsOnlyKnowledgeGraphNodes(Variable{"?target"}));
    EXPECT_TRUE(
        boundPath->columnContainsOnlyKnowledgeGraphNodes(Variable{"?other"}));
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       columnContainsOnlyKnowledgeGraphNodesWithGraphVariable) {
  auto sub = makeIdTableFromVector({{0, 2, 0}});
  Vars vars{Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}};

  {
    // The graph column is not a node of the knowledge graph: a graph name that
    // occurs neither as a subject nor as an object still has to be matched.
    TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
    auto T = makePathUnbound(sub.clone(), vars, left, right, 1,
                             std::numeric_limits<size_t>::max(), std::nullopt,
                             {Variable{"?g"}});

    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?start"}));
    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?target"}));
    EXPECT_FALSE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?g"}));
  }

  {
    // `SELECT * { GRAPH ?g { ?g a+ ?x } }`: here `?g` is the left side of the
    // path, so it is not the graph column but the start node, which has an
    // outgoing edge in the knowledge graph.
    TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?x"}, 1);
    auto T = makePathUnbound(sub.clone(), vars, left, right, 1,
                             std::numeric_limits<size_t>::max(), std::nullopt,
                             {Variable{"?g"}});

    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?g"}));
    EXPECT_TRUE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?x"}));
  }

  {
    // `SELECT * { GRAPH ?g { <x> a* ?g } }`: the empty path copies the
    // hardcoded value over to `?g` without checking it, so the guarantee is
    // lost even though `?g` is one of the two sides.
    TransitivePathSide left(std::nullopt, 0, 1337, 0);
    TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
    auto T = makePathUnbound(std::move(sub), vars, left, right, 0,
                             std::numeric_limits<size_t>::max(), std::nullopt,
                             {Variable{"?g"}});

    EXPECT_FALSE(T->columnContainsOnlyKnowledgeGraphNodes(Variable{"?g"}));
  }
}

// Test that an UNDEF value on the bound side of a `*` path matches every node
// of the knowledge graph via the empty path, as in
// `SELECT * { OPTIONAL { ?start <r> ?other } ?start <b>* ?target }`, also the
// nodes `<c>`, `<x>` and `<y>` without an outgoing `<b>` edge.
TEST_P(TransitivePathTest, undefFromKnowledgeGraphColumnMatchesEveryNode) {
  // A knowledge graph with the nodes `<a>`, `<c>`, `<x>` and `<y>`, of which
  // only `<a>` has an outgoing `<b>` edge.
  std::string turtle = "<a> <b> <c> . <x> <q> <y> .";
  ad_utility::testing::TestIndexConfig config;
  config.turtleInput = turtle;
  auto getId = ad_utility::testing::makeGetId(
      ad_utility::testing::getQec(std::move(config))->getIndex());
  Id a = getId("<a>");
  Id c = getId("<c>");
  Id x = getId("<x>");
  Id y = getId("<y>");

  // The path `?start <b>* ?target`, bound on the left to `?start` of
  // `OPTIONAL { ?start <r> ?other }`, which is a single UNDEF row because `<r>`
  // does not occur in the knowledge graph.
  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto [T, qec] =
      makePath(makeIdTableFromVector({{a, c}}),
               {Variable{"?internal1"}, Variable{"?internal2"}}, left, right, 0,
               std::numeric_limits<size_t>::max(), std::move(turtle));
  auto optional = ad_utility::makeExecutionTree<NeutralOptional>(
      qec, ad_utility::makeExecutionTree<IndexScan>(
               qec, Permutation::Enum::PSO,
               SparqlTripleSimple{Variable{"?start"}, iri("<r>"),
                                  Variable{"?other"}}));
  auto boundPath = T->bindSides(
      optional, optional->getVariableColumn(Variable{"?start"}), std::nullopt);

  // Every node matches itself via the empty path, and `<a>` also reaches `<c>`.
  auto expected = makeIdTableFromVector(
      {{a, a, U}, {a, c, U}, {c, c, U}, {x, x, U}, {y, y, U}});
  auto resultTable = boundPath->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, unboundGraphVariable) {
  auto sub = makeIdTableFromVector({
      {1, 2, 1},
      {3, 4, 1},
      {1, 2, 2},
      {2, 1, 2},
      {3, 4, 2},
      {4, 3, 2},
      {2, 1, 3},
      {4, 3, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 1},
      {3, 4, 1},
      {1, 1, 2},
      {1, 2, 2},
      {2, 1, 2},
      {2, 2, 2},
      {3, 3, 2},
      {3, 4, 2},
      {4, 3, 2},
      {4, 4, 2},
      {2, 1, 3},
      {4, 3, 3},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 1, std::numeric_limits<size_t>::max(), std::nullopt,
      {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, unboundGraphVariableEmptyPath) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto expected = makeIdTableFromVector({
      {0, 1, 0},
      {0, 0, 0},
      {0, 0, 2},
      {2, 3, 0},
      {2, 2, 0},
      {2, 2, 2},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 0, std::numeric_limits<size_t>::max(),
      "<a> <b> <c> <a> . <a> <b> <c> <c> .", {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableBoundToNonGraphOperation) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
      {0, 10},
      {2, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 1, 10, 0},
      {0, 0, 10, 1},
      {0, 1, 10, 1},
      {0, 1, 10, 0},
      {0, 0, 10, 1},
      {0, 1, 10, 1},
      {2, 2, 20, 1},
      {2, 3, 20, 0},
      {2, 3, 20, 1},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?start"}, Variable{"?other"}}, left, right,
      1, std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableBoundToNonGraphOperationEmptyPath) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
      {0, 10},
      {2, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 0, 10, 0},
      {0, 1, 10, 0},
      {0, 0, 10, 1},
      {0, 1, 10, 1},
      {0, 0, 10, 0},
      {0, 1, 10, 0},
      {0, 0, 10, 1},
      {0, 1, 10, 1},
      {2, 2, 20, 0},
      {2, 3, 20, 0},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?start"}, Variable{"?other"}}, left, right,
      0, std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       graphVariableBoundToOperationThatAlreadyProvidesTheGraph) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {1, 0, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  // The bound side already provides the graph, so the pairs of value and graph
  // are matched against the knowledge graph. `<c>` (id 2) only occurs in the
  // graph `<a>` (id 0), so the last row is filtered out.
  auto side = makeIdTableFromVector({
      {0, 0},
      {0, 1},
      {2, 1},
  });

  auto expected = makeIdTableFromVector({
      {0, 0, 0},
      {0, 1, 0},
      {0, 0, 1},
      {0, 1, 1},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?start"}, Variable{"?g"}}, left, right, 0,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableBoundToGraphOperation) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  // Graph with index 3 does not exist
  auto side = makeIdTableFromVector({
      {0, 1},
      {0, 1},
      {0, 3},
      {1, 3},
      {2, 2},
      {2, 3},
      {3, 3},
  });

  auto expected = makeIdTableFromVector({
      {0, 1, 1},
      {0, 0, 1},
      {0, 1, 1},
      {0, 0, 1},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?start"}, Variable{"?g"}}, left, right, 1,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       graphVariableBoundToGraphOperationGraphVariableBothSides) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {1, 0, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
      {0, 10},
      {2, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 0, 10, 0},
      {0, 0, 10, 0},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?g"}, Variable{"?other"}}, left, right, 1,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       graphVariableBoundToGraphOperationGraphVariableBothSidesEmptyPath) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
      {0, 10},
      {2, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 0, 10, 0},
      {0, 0, 10, 0},
      {2, 2, 20, 2},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?g"}, Variable{"?other"}}, left, right, 0,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <c> <c> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       unboundGraphVariableToGraphOperationGraphVariableBothSides) {
  auto sub = makeIdTableFromVector({
      {1, 2, 1},
      {3, 4, 1},
      {1, 2, 2},
      {2, 1, 2},
      {3, 4, 2},
      {4, 3, 2},
      {2, 1, 3},
      {4, 3, 3},
  });

  auto expected = makeIdTableFromVector({
      {2, 2, 2},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 1, std::numeric_limits<size_t>::max(), std::nullopt,
      {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       unboundGraphVariableToGraphOperationGraphVariableSingleSide) {
  auto sub = makeIdTableFromVector({
      {1, 2, 1},
      {3, 4, 1},
      {1, 2, 2},
      {2, 1, 2},
      {3, 4, 2},
      {4, 3, 2},
      {2, 1, 3},
      {4, 3, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 1},
      {2, 1, 2},
      {2, 2, 2},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?free"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 1, std::numeric_limits<size_t>::max(), std::nullopt,
      {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       unboundGraphVariableToGraphOperationGraphVariableSingleOtherSide) {
  auto sub = makeIdTableFromVector({
      {1, 2, 1},
      {3, 4, 1},
      {1, 2, 2},
      {2, 1, 2},
      {3, 4, 2},
      {4, 3, 2},
      {2, 1, 3},
      {4, 3, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 2, 2},
      {2, 2, 2},
      {4, 3, 3},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?free"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 1, std::numeric_limits<size_t>::max(), std::nullopt,
      {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       graphVariableBoundToGraphOperationGraphVariableSingleSide) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
      {0, 10},
      {2, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 1, 10, 0},
      {0, 1, 10, 0},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?g"}, Variable{"?other"}}, left, right, 1,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       graphVariableBoundToGraphOperationGraphVariableSingleOtherSide) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 1, 10},
      {2, 0, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 1, 10, 1},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?g"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0,
      {Variable{"?start"}, Variable{"?g"}, Variable{"?other"}}, left, right, 1,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest,
       graphVariableBoundToGraphOperationGraphVariableSingleSideEmptyPath) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {2, 3, 0},
      {0, 1, 1},
      {1, 0, 1},
      {2, 3, 1},
      {3, 2, 1},
      {1, 0, 2},
      {3, 2, 2},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
      {0, 10},
      {2, 20},
  });

  auto expected = makeIdTableFromVector({
      {0, 0, 10, 0},
      {0, 1, 10, 0},
      {0, 0, 10, 0},
      {0, 1, 10, 0},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?g"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathBound(
      true, std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}},
      std::move(side), 0, {Variable{"?g"}, Variable{"?other"}}, left, right, 0,
      std::numeric_limits<size_t>::max(), false, {Variable{"?g"}},
      "<a> <b> <c> <a> . <a> <b> <d> <b> .");

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableConstrainedByTwoIris) {
  auto sub = makeIdTableFromVector({
      {1, 2, 1},
      {2, 1, 1},
      {1, 2, 2},
      {2, 1, 2},
      {1, 2, 3},
      {2, 1, 3},
  });

  auto expected = makeIdTableFromVector({
      {1, 1, 1},
      {1, 1, 2},
      {1, 1, 3},
  });

  TransitivePathSide left(std::nullopt, 0, V(1), 0);
  TransitivePathSide right(std::nullopt, 1, V(1), 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 1, std::numeric_limits<size_t>::max(), std::nullopt,
      {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableConstrainedByTwoIrisEmptyPath) {
  auto sub = makeIdTableFromVector({
      {0, 1, 0},
      {1, 0, 0},
      {0, 1, 1},
      {1, 0, 1},
      {0, 1, 2},
      {1, 0, 2},
  });

  auto expected = makeIdTableFromVector({
      {0, 0, 0},
      {0, 0, 2},
  });

  TransitivePathSide left(std::nullopt, 0, V(0), 0);
  TransitivePathSide right(std::nullopt, 1, V(0), 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 0, std::numeric_limits<size_t>::max(),
      "<a> <b> <c> <a> . <a> <b> <c> <c> .", {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableEmptyPathWithValueNotInIndex) {
  // The edge only exists in the graph <a>, the value 1337 doesn't occur in the
  // knowledge graph at all.
  auto sub = makeIdTableFromVector({
      {I(1337), V(1), V(0)},
  });

  // The empty path matches the hardcoded value in every graph, even in <c>
  // where it doesn't occur.
  auto expected = makeIdTableFromVector({
      {I(1337), I(1337), V(0)},
      {I(1337), V(1), V(0)},
      {I(1337), I(1337), V(2)},
  });

  TransitivePathSide left(std::nullopt, 0, 1337, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 0, std::numeric_limits<size_t>::max(),
      "<a> <b> <c> <a> . <a> <b> <c> <c> .", {Variable{"?g"}});

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, graphVariableEmptyPathWithRestrictedGraphs) {
  auto sub = makeIdTableFromVector({
      {I(1337), V(1), V(0)},
  });

  // Only the graphs allowed by the filter are matched, but <b> is matched even
  // though it doesn't contain a single triple.
  auto expected = makeIdTableFromVector({
      {I(1337), I(1337), V(0)},
      {I(1337), V(1), V(0)},
      {I(1337), I(1337), V(1)},
  });

  TransitivePathSide left(std::nullopt, 0, 1337, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);
  auto T = makePathUnbound(
      std::move(sub),
      {Variable{"?internal1"}, Variable{"?internal2"}, Variable{"?g"}}, left,
      right, 0, std::numeric_limits<size_t>::max(),
      "<a> <b> <c> <a> . <a> <b> <c> <c> .", {Variable{"?g"}},
      Graphs::Whitelist(
          {TripleComponent{iri("<a>")}, TripleComponent{iri("<b>")}}));

  auto resultTable = T->computeResultOnlyForTesting(requestLaziness());
  assertResultMatchesIdTable(resultTable, expected);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, sortOrderGuaranteesWithBoundOperation) {
  auto sub = makeIdTableFromVector({
      {0, 1},
      {1, 1},
  });

  auto side = makeIdTableFromVector({
      {0, 10},
  });

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);

  auto [path, qec] =
      makePath(std::move(sub), {Variable{"?internal1"}, Variable{"?internal2"}},
               left, right, 1, std::numeric_limits<size_t>::max());
  EXPECT_THAT(path->resultSortedOn(), ::testing::ElementsAre());

  {
    auto operation = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, side.clone(),
        std::vector<std::optional<Variable>>{Variable{"?start"},
                                             Variable{"?other"}});
    auto boundPath = path->bindSides(operation, 0);

    EXPECT_THAT(boundPath->resultSortedOn(), ::testing::ElementsAre());
  }

  {
    auto operation = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, side.clone(),
        std::vector<std::optional<Variable>>{Variable{"?start"},
                                             Variable{"?other"}},
        false, std::vector<ColumnIndex>{1});
    auto boundPath = path->bindSides(operation, 0);

    EXPECT_THAT(boundPath->resultSortedOn(), ::testing::ElementsAre());
  }

  {
    auto operation = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, side.clone(),
        std::vector<std::optional<Variable>>{Variable{"?start"},
                                             Variable{"?other"}},
        false, std::vector<ColumnIndex>{0});
    auto boundPath = path->bindSides(operation, 0);

    EXPECT_THAT(boundPath->resultSortedOn(), ::testing::ElementsAre(0));
  }

  {
    auto operation = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec,
        makeIdTableFromVector({
            {Id::makeUndefined(), 10},
        }),
        std::vector<std::optional<Variable>>{Variable{"?start"},
                                             Variable{"?other"}},
        false, std::vector<ColumnIndex>{0});
    auto boundPath = path->bindSides(operation, 0);

    EXPECT_THAT(boundPath->resultSortedOn(), ::testing::ElementsAre());
  }
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, cloneKeepsSameTreeWhenBothSidesBound) {
  auto sub = makeIdTableFromVector({{1, 2}, {2, 1}});
  auto opTable = makeIdTableFromVector({{2, 2}});

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);

  // We need to manually bind the path in order to obtain the `qec` here.
  auto [T, qec] = makePath(sub.clone(), {Variable{"?i1"}, Variable{"?i2"}},
                           left, right, 1, std::numeric_limits<size_t>::max());
  auto tree = ad_utility::makeExecutionTree<ValuesForTestingCountClones>(
      qec, opTable.clone(), Vars{Variable{"?target"}, Variable{"?start"}});
  // Reset number of clones just to be sure.
  ValuesForTestingCountClones::numClones = 0;
  auto bound = T->bindSides(tree, 1, 0);

  // Only the number of clones of the side tree matters here.
  (void)bound->clone();

  // Only once should the tree have been cloned.
  EXPECT_EQ(ValuesForTestingCountClones::numClones, 1);
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, cloneActuallyClonesChildrenBothSidesBound) {
  auto sub = makeIdTableFromVector({{1, 2}, {2, 1}});
  auto opTable = makeIdTableFromVector({{2, 2}});

  TransitivePathSide left(std::nullopt, 0, Variable{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, Variable{"?target"}, 1);

  auto T = makePathBoundOnBothSides(
      sub.clone(), {Variable{"?i1"}, Variable{"?i2"}}, opTable.clone(), 1, 0,
      {Variable{"?target"}, Variable{"?start"}}, left, right, 1,
      std::numeric_limits<size_t>::max());

  auto cloned = T->clone();

  // Ensure the same amount of children are cloned.
  auto children = T->getChildren();
  auto clonedChildren = cloned->getChildren();
  EXPECT_EQ(children.size(), 2);
  EXPECT_EQ(clonedChildren.size(), 2);

  // Ensure all children of the clone are actual new clones.
  for (auto& clonedChild : clonedChildren) {
    EXPECT_FALSE(ranges::contains(children, clonedChild));
  }
  EXPECT_EQ(T->getCacheKey(), cloned->getCacheKey());
}

// _____________________________________________________________________________
TEST_P(TransitivePathTest, makeTreeWithStrippedColumns) {
  using ::column_stripping_test_helpers::countOperations;
  using ::column_stripping_test_helpers::hasRootOperation;
  using ::column_stripping_test_helpers::hasVariables;
  using ::column_stripping_test_helpers::isStrippedColumns;
  using V = Variable;
  auto strip = [](const TransitivePathBase& path,
                  std::set<V> requestedVariables) {
    auto tree = path.makeTreeWithStrippedColumns(requestedVariables);
    AD_CONTRACT_CHECK(tree.has_value() && tree.value() != nullptr);
    return std::move(tree).value();
  };
  // The rows of the result are compared in any order, because the order
  // differs between `TransitivePathBinSearch` and `TransitivePathHashMap`. The
  // columns of the expected tables are in the order of the columns of the
  // tree: For a `TransitivePathBase` the two side columns come first, followed
  // by the payload columns of the side tree; a `StripColumns` sorts its columns
  // by variable.
  auto rows = [](std::vector<std::vector<IntOrId>> table) {
    return UnorderedElementsAreArray(makeIdTableFromVector(std::move(table)));
  };

  // Return the children of the root operation of `tree`.
  auto children = [](const auto& tree) {
    return tree->getRootOperation()->getChildren();
  };

  // The edges `1->2`, `2->3`, `2->4` and `3->4`, the start of an edge is in
  // the column `?i1`, the target in the column `?i2`. The first column `?i3` is
  // not needed by the transitive path and is therefore always stripped. This
  // shifts the columns of the edges, so the `subCol_` of both sides has to be
  // updated.
  auto sub =
      makeIdTableFromVector({{7, 2, 1}, {7, 3, 2}, {7, 4, 2}, {7, 4, 3}});
  Vars subVars{V{"?i3"}, V{"?i2"}, V{"?i1"}};
  TransitivePathSide left(std::nullopt, 2, V{"?start"}, 0);
  TransitivePathSide right(std::nullopt, 1, V{"?target"}, 1);
  auto inf = std::numeric_limits<size_t>::max();

  auto leftOpTable = makeIdTableFromVector({{10, 1, 20}, {11, 3, 21}});
  Vars leftOpVars{V{"?x"}, V{"?start"}, V{"?y"}};
  auto makeLeftBound = [&](size_t minDist) {
    return makePathBound(true, sub.clone(), subVars, leftOpTable.clone(), 1,
                         leftOpVars, left, right, minDist, inf);
  };

  // Left side bound, `?start`, `?target` and `?x` requested: the payload column
  // `?y` is stripped from the side tree, no `StripColumns` is needed on top.
  {
    auto T = makeLeftBound(1);
    auto tree = strip(*T, {V{"?start"}, V{"?target"}, V{"?x"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<TransitivePathBase>(
                    {V{"?start"}, V{"?target"}, V{"?x"}},
                    rows({{1, 2, 10}, {1, 3, 10}, {1, 4, 10}, {3, 4, 11}})));

    // The side tree comes first, the `subtree_` last.
    ASSERT_EQ(children(tree).size(), 2u);
    EXPECT_THAT(children(tree).at(0), hasVariables({V{"?x"}, V{"?start"}}));
    EXPECT_THAT(children(tree).at(1), hasVariables({V{"?i1"}, V{"?i2"}}));
  }

  // Both sides unbound, only `?start` requested: the `subtree_` is stripped to
  // the edge columns, a `StripColumns` on top removes `?target`.
  {
    auto T = makePathUnbound(sub.clone(), subVars, left, right, 1, inf);
    auto tree = strip(*T, {V{"?start"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?start"}}, rows({{1}, {1}, {1}, {2}, {2}, {3}})));

    const auto* path = children(tree).at(0);
    EXPECT_THAT(path, AllOf(hasRootOperation<TransitivePathBase>(),
                            hasVariables({V{"?start"}, V{"?target"}})));
    EXPECT_THAT(path->getRootOperation()->getChildren().back(),
                hasVariables({V{"?i1"}, V{"?i2"}}));
  }

  // Left side bound, Only `?target` and `?x` requested: the join variable
  // `?start` is still needed by the transitive path and removed by a
  // `StripColumns` on top.
  {
    auto T = makeLeftBound(1);
    auto tree = strip(*T, {V{"?target"}, V{"?x"}});
    EXPECT_THAT(tree.get(), isStrippedColumns<StripColumns>(
                                {V{"?target"}, V{"?x"}},
                                rows({{2, 10}, {3, 10}, {4, 10}, {4, 11}})));
    EXPECT_THAT(children(tree).at(0),
                isStrippedColumns<TransitivePathBase>(
                    {V{"?start"}, V{"?target"}, V{"?x"}},
                    rows({{1, 2, 10}, {1, 3, 10}, {1, 4, 10}, {3, 4, 11}})));
  }

  // For `minDist == 0`, `bindSides` wraps the side tree into an `EmptyPath`.
  // Check that stripping `path` to `variables` leads to the `expectedRows`,
  // that the original side tree below this `EmptyPath` is stripped to
  // `sideVariables`, and that binding it again adds exactly one new
  // `EmptyPath`.
  auto checkMinDistZero =
      [&strip, &rows, &children](
          const TransitivePathBase& path, const std::vector<V>& variables,
          std::vector<std::vector<IntOrId>> expectedRows,
          const std::vector<V>& sideVariables,
          ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(loc);
        auto tree = strip(path, {variables.begin(), variables.end()});
        EXPECT_EQ(countOperations<EmptyPath>(path), 1u);
        EXPECT_EQ(countOperations<EmptyPath>(*tree), 1u);
        EXPECT_THAT(tree.get(), isStrippedColumns<StripColumns>(
                                    variables, rows(std::move(expectedRows))));

        const auto* strippedPath = children(tree).at(0);
        const auto* emptyPath = children(strippedPath).at(0);
        EXPECT_THAT(emptyPath, hasRootOperation<EmptyPath>());
        EXPECT_THAT(children(emptyPath).at(0), hasVariables(sideVariables));
      };

  // Left side bound, `minDist == 0`.
  checkMinDistZero(*makeLeftBound(0), {V{"?target"}, V{"?x"}},
                   {{1, 10}, {2, 10}, {3, 10}, {4, 10}, {3, 11}, {4, 11}},
                   {V{"?x"}, V{"?start"}});

  // Left side bound, `minDist == 0` without a graph variable, but only the
  // default graph is active (as with a `FROM` clause): in this case `bindSides`
  // always wraps the side tree into an `EmptyPath`, also when the side tree
  // already is one.
  {
    auto [unboundPath, qec] = makePath(
        sub.clone(), subVars, left, right, 0, inf, std::nullopt, std::nullopt,
        Graphs::Whitelist({TripleComponent{iri(DEFAULT_GRAPH_IRI)}}));
    std::variant<IdTable, std::vector<IdTable>> sideTable = leftOpTable.clone();
    checkMinDistZero(
        *unboundPath->bindSides(
            getOperation(qec, sideTable, leftOpVars, 1, std::nullopt, false),
            1),
        {V{"?target"}, V{"?x"}},
        {{1, 10}, {2, 10}, {3, 10}, {4, 10}, {3, 11}, {4, 11}},
        {V{"?x"}, V{"?start"}});
  }

  // Right side bound, `minDist == 0`.
  checkMinDistZero(
      *makePathBound(false, sub.clone(), subVars,
                     makeIdTableFromVector({{3, 30, 50}, {4, 40, 60}}), 0,
                     {V{"?target"}, V{"?z"}, V{"?y"}}, left, right, 0, inf),
      {V{"?start"}, V{"?z"}},
      {{1, 30}, {2, 30}, {3, 30}, {1, 40}, {2, 40}, {3, 40}, {4, 40}},
      {V{"?target"}, V{"?z"}});

  // Both sides bound, `minDist == 0`: the row with `?side1 == 12` only matches
  // because of the empty path, the row with `?side1 == 13` doesn't match.
  checkMinDistZero(
      *makePathBoundOnBothSides(
          sub.clone(), subVars,
          makeIdTableFromVector(
              {{11, 1, 3, 21}, {12, 2, 2, 22}, {13, 4, 1, 23}}),
          1, 2, {V{"?side1"}, V{"?start"}, V{"?target"}, V{"?side2"}}, left,
          right, 0, inf),
      {V{"?side1"}, V{"?start"}}, {{11, 1}, {12, 2}},
      {V{"?side1"}, V{"?start"}, V{"?target"}});

  // Both sides unbound, `minDist == 0`: the `EmptyPath` is the placeholder that
  // the constructor creates, and not a side tree that has to be bound again.
  // The nodes of the knowledge graph are `<a>`, `<c>`, `<d>` and `<f>` with the
  // IDs `0`, `2`, `3` and `5`, so there is no path that starts at `1`.
  {
    auto T = makePathUnbound(sub.clone(), subVars, left, right, 0, inf,
                             "<a> <b> <c> . <d> <e> <f> .");
    auto tree = strip(*T, {V{"?start"}});
    EXPECT_EQ(countOperations<EmptyPath>(*tree), 1u);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?start"}}, rows({{0}, {2}, {2}, {2}, {3}, {3}, {5}})));
    // The path is still unbound, so it can be bound to a side tree later.
    auto path = std::dynamic_pointer_cast<TransitivePathBase>(
        children(tree).at(0)->getRootOperation());
    ASSERT_NE(path, nullptr);
    EXPECT_FALSE(path->isBoundOrId());
    EXPECT_THAT(children(tree).at(0),
                hasVariables({V{"?start"}, V{"?target"}}));
  }

  // The left side is a fixed value, `minDist == 0`: the starting point is
  // created again. All variables are requested, so there is no `StripColumns`.
  // The first column of the result is the fixed value.
  {
    TransitivePathSide fixedLeft(std::nullopt, 2, ::V(1), 0);
    auto T = makePathUnbound(sub.clone(), subVars, fixedLeft, right, 0, inf);
    auto tree = strip(*T, {V{"?target"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<TransitivePathBase>(
                    {V{"?target"}}, rows({{1, 1}, {1, 2}, {1, 3}, {1, 4}})));
    ASSERT_EQ(children(tree).size(), 2u);
    EXPECT_THAT(children(tree).at(1), hasVariables({V{"?i1"}, V{"?i2"}}));
  }

  // Right side bound to a table with the payload column `?z`, only `?start`
  // and `?z` requested.
  {
    auto rightOpTable = makeIdTableFromVector({{3, 30}, {4, 40}});
    auto T = makePathBound(false, sub.clone(), subVars, rightOpTable.clone(), 0,
                           {V{"?target"}, V{"?z"}}, left, right, 1, inf);
    auto tree = strip(*T, {V{"?start"}, V{"?z"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?start"}, V{"?z"}},
                    rows({{1, 30}, {2, 30}, {1, 40}, {2, 40}, {3, 40}})));
  }

  // Both sides bound to the same table, only `?start` and `?side1` requested:
  // `?side2` is stripped and both sides are bound to the same stripped tree.
  {
    auto opTable = makeIdTableFromVector(
        {{10, 0, 2, 20}, {11, 1, 3, 21}, {12, 2, 3, 23}, {13, 4, 4, 24}});
    auto T = makePathBoundOnBothSides(
        makeIdTableFromVector(
            {{7, 5, 0}, {7, 2, 1}, {7, 4, 1}, {7, 3, 4}, {7, 4, 4}}),
        subVars, opTable.clone(), 1, 2,
        {V{"?side1"}, V{"?start"}, V{"?target"}, V{"?side2"}}, left, right, 1,
        inf);
    auto tree = strip(*T, {V{"?start"}, V{"?side1"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>({V{"?start"}, V{"?side1"}},
                                                rows({{11, 1}, {13, 4}})));

    // One (shared) side tree and the `subtree_`.
    auto twoChildren = children(tree).at(0)->getRootOperation()->getChildren();
    ASSERT_EQ(twoChildren.size(), 2u);
    EXPECT_THAT(twoChildren.at(0),
                hasVariables({V{"?side1"}, V{"?start"}, V{"?target"}}));
  }

  // Both sides unbound, graph variable `?g` available, only `?start` requested:
  // the `subtree_` keeps the graph column `?g` in addition to the edge columns,
  // a `StripColumns` on top removes `?target` and `?g`.
  {
    auto T = makePathUnbound(
        makeIdTableFromVector(
            {{7, 2, 1, 100}, {7, 3, 2, 100}, {7, 4, 2, 101}, {7, 4, 3, 101}}),
        {V{"?i3"}, V{"?i2"}, V{"?i1"}, V{"?g"}}, left, right, 1, inf,
        std::nullopt, V{"?g"});
    auto tree = strip(*T, {V{"?start"}});
    // The edges `1->2` and `2->3` are in the graph `100`, the edges `2->4` and
    // `3->4` in the graph `101`, so there is no path `1->4`.
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?start"}}, rows({{1}, {1}, {2}, {2}, {3}})));
    // The same, but `?g` is also requested.
    EXPECT_THAT(strip(*T, {V{"?start"}, V{"?g"}}).get(),
                isStrippedColumns<StripColumns>(
                    {V{"?g"}, V{"?start"}},
                    rows({{100, 1}, {100, 1}, {100, 2}, {101, 2}, {101, 3}})));

    const auto* path = children(tree).at(0);
    EXPECT_THAT(path,
                AllOf(hasRootOperation<TransitivePathBase>(),
                      hasVariables({V{"?start"}, V{"?target"}, V{"?g"}})));
    EXPECT_THAT(path->getRootOperation()->getChildren().back(),
                hasVariables({V{"?i1"}, V{"?i2"}, V{"?g"}}));
  }

  // Graph variable `?g` available, left side bound to a table that provides the
  // graph, only `?target` and `?x` requested: the side tree keeps the join
  // variable `?start` and the graph variable `?g`, only `?y` is stripped.
  {
    auto T = makePathBound(
        true,
        makeIdTableFromVector(
            {{7, 2, 1, 100}, {7, 3, 2, 100}, {7, 4, 2, 101}, {7, 4, 3, 101}}),
        {V{"?i3"}, V{"?i2"}, V{"?i1"}, V{"?g"}},
        makeIdTableFromVector({{10, 1, 20, 100}, {11, 2, 21, 101}}), 1,
        {V{"?x"}, V{"?start"}, V{"?y"}, V{"?g"}}, left, right, 1, inf, false,
        V{"?g"});
    auto tree = strip(*T, {V{"?target"}, V{"?x"}});
    // From `1` only the edges of the graph `100` are followed, from `2` only
    // the edges of the graph `101`.
    EXPECT_THAT(tree.get(), isStrippedColumns<StripColumns>(
                                {V{"?target"}, V{"?x"}},
                                rows({{2, 10}, {3, 10}, {4, 11}})));
    // The same, but `?g` is also requested.
    EXPECT_THAT(strip(*T, {V{"?target"}, V{"?x"}, V{"?g"}}).get(),
                isStrippedColumns<StripColumns>(
                    {V{"?g"}, V{"?target"}, V{"?x"}},
                    rows({{100, 2, 10}, {100, 3, 10}, {101, 4, 11}})));

    const auto* path = children(tree).at(0);
    EXPECT_THAT(
        path,
        AllOf(hasRootOperation<TransitivePathBase>(),
              hasVariables({V{"?start"}, V{"?target"}, V{"?x"}, V{"?g"}})));
    auto twoChildren = children(path);
    ASSERT_EQ(twoChildren.size(), 2u);
    EXPECT_THAT(twoChildren.at(0),
                hasVariables({V{"?x"}, V{"?start"}, V{"?g"}}));
    EXPECT_THAT(twoChildren.at(1), hasVariables({V{"?i1"}, V{"?i2"}, V{"?g"}}));
  }

  // Left side bound, graph variable `?g` that is also the join variable of the
  // left side and `minDist == 0`: the `EmptyPath` that `bindSides` adds writes
  // the graph to an internal helper variable. The original side tree below this
  // `EmptyPath` is stripped to the join variable `?g` (`?other` is removed),
  // and binding it again adds exactly one new `EmptyPath`, which creates the
  // helper variable again.
  {
    TransitivePathSide graphLeft(std::nullopt, 0, V{"?g"}, 0);
    auto T =
        makePathBound(true,
                      makeIdTableFromVector({{0, 1, 0},
                                             {2, 3, 0},
                                             {0, 1, 1},
                                             {1, 0, 1},
                                             {2, 3, 1},
                                             {3, 2, 1},
                                             {1, 0, 2},
                                             {3, 2, 2}}),
                      {V{"?i1"}, V{"?i2"}, V{"?g"}},
                      makeIdTableFromVector({{0, 10}, {0, 10}, {2, 20}}), 0,
                      {V{"?g"}, V{"?other"}}, graphLeft, right, 0, inf, false,
                      V{"?g"}, "<a> <b> <c> <a> . <a> <b> <d> <b> .");
    auto tree = strip(*T, {V{"?target"}});
    EXPECT_EQ(countOperations<EmptyPath>(*tree), 1u);
    EXPECT_THAT(tree.get(), isStrippedColumns<StripColumns>(
                                {V{"?target"}}, rows({{0}, {0}, {1}, {1}})));

    const auto* path = tree->getRootOperation()->getChildren().at(0);
    auto twoChildren = children(path);
    ASSERT_EQ(twoChildren.size(), 2u);
    const auto* emptyPath = twoChildren.at(0);
    EXPECT_THAT(emptyPath, hasRootOperation<EmptyPath>());
    EXPECT_THAT(children(emptyPath).at(0), hasVariables({V{"?g"}}));
    // The `EmptyPath` provides `?g` and the internal helper variable.
    const auto& sideVars = emptyPath->getVariableColumns();
    EXPECT_EQ(sideVars.size(), 2u);
    // The `EmptyPath` provides `?g` and the internal helper variable.
    EXPECT_THAT(
        emptyPath,
        hasVariables({V{"?g"}, V{"?_Qlever_internal_transitive_path_graph"}}));
  }

  // Left side bound, all variables requested: nothing is stripped from the side
  // tree and the result is the same as for the original path.
  {
    auto T = makeLeftBound(1);
    auto tree = strip(*T, {V{"?start"}, V{"?target"}, V{"?x"}, V{"?y"}});
    EXPECT_THAT(tree.get(), isStrippedColumns<TransitivePathBase>(
                                {V{"?start"}, V{"?target"}, V{"?x"}, V{"?y"}},
                                rows({{1, 2, 10, 20},
                                      {1, 3, 10, 20},
                                      {1, 4, 10, 20},
                                      {3, 4, 11, 21}})));
  }
}

// _____________________________________________________________________________
INSTANTIATE_TEST_SUITE_P(
    TransitivePathTestSuite, TransitivePathTest,
    ::testing::Combine(::testing::Bool(), ::testing::Bool()),
    [](const testing::TestParamInfo<std::tuple<bool, bool>>& info) {
      std::string result = std::get<0>(info.param) ? "TransitivePathBinSearch"
                                                   : "TransitivePathHashMap";
      result += std::get<1>(info.param) ? "Lazy" : "FullyMaterialized";
      return result;
    });

// _____________________________________________________________________________
TEST(TransitivePathBinSearch, successors) {
  auto input =
      makeIdTableFromVector({{0, 10}, {1, 10}, {2, 11}, {2, 12}, {3, 13}});
  BinSearchMap binSearchMap{input.getColumn(0), input.getColumn(1)};
  EXPECT_THAT(binSearchMap.successors(V(0)), ElementsAre(V(10)));
  EXPECT_THAT(binSearchMap.successors(V(1)), ElementsAre(V(10)));
  EXPECT_THAT(binSearchMap.successors(V(2)), ElementsAre(V(11), V(12)));
  EXPECT_THAT(binSearchMap.successors(V(3)), ElementsAre(V(13)));
}

// _____________________________________________________________________________
TEST(TransitivePathBinSearch, successorsWithGraph) {
  auto input = makeIdTableFromVector(
      {{0, 10, 100}, {1, 10, 100}, {2, 11, 100}, {2, 12, 101}, {3, 13, 101}});
  BinSearchMap binSearchMap{input.getColumn(0), input.getColumn(1),
                            input.getColumn(2)};
  binSearchMap.setGraphId(V(100));
  EXPECT_THAT(binSearchMap.successors(V(0)), ElementsAre(V(10)));
  EXPECT_THAT(binSearchMap.successors(V(1)), ElementsAre(V(10)));
  EXPECT_THAT(binSearchMap.successors(V(2)), ElementsAre(V(11)));
  EXPECT_THAT(binSearchMap.successors(V(3)), ElementsAre());

  binSearchMap.setGraphId(V(101));
  EXPECT_THAT(binSearchMap.successors(V(0)), ElementsAre());
  EXPECT_THAT(binSearchMap.successors(V(1)), ElementsAre());
  EXPECT_THAT(binSearchMap.successors(V(2)), ElementsAre(V(12)));
  EXPECT_THAT(binSearchMap.successors(V(3)), ElementsAre(V(13)));

  binSearchMap.setGraphId(V(102));
  EXPECT_THAT(binSearchMap.successors(V(0)), ElementsAre());
  EXPECT_THAT(binSearchMap.successors(V(1)), ElementsAre());
  EXPECT_THAT(binSearchMap.successors(V(2)), ElementsAre());
  EXPECT_THAT(binSearchMap.successors(V(3)), ElementsAre());
}

namespace {
// _____________________________________________________________________________
HashMapWrapper::MapOfMaps columnsToMap(
    const ad_utility::AllocatorWithLimit<Id>& allocator,
    ConstIdColumnRef startCol, ConstIdColumnRef targetCol,
    ConstIdColumnRef graphCol) {
  HashMapWrapper::MapOfMaps edgesWithGraph{allocator};
  for (size_t i = 0; i < startCol.size(); i++) {
    auto it1 = edgesWithGraph.try_emplace(graphCol[i], allocator).first;
    auto it2 = it1->second.try_emplace(startCol[i], allocator).first;
    it2->second.insert(targetCol[i]);
  }
  return edgesWithGraph;
}

// _____________________________________________________________________________
HashMapWrapper::Map columnsToMap(
    const ad_utility::AllocatorWithLimit<Id>& allocator,
    ConstIdColumnRef startCol, ConstIdColumnRef targetCol) {
  HashMapWrapper::Map edges{allocator};

  for (size_t i = 0; i < startCol.size(); i++) {
    auto [it, _] = edges.try_emplace(startCol[i], allocator);
    it->second.insert(targetCol[i]);
  }
  return edges;
}
}  // namespace

// _____________________________________________________________________________
TEST(TransitivePathHashMap, successors) {
  auto input =
      makeIdTableFromVector({{0, 10}, {1, 10}, {2, 11}, {2, 12}, {3, 13}});
  HashMapWrapper hashMapWrapper{
      columnsToMap(input.getAllocator(), input.getColumn(0),
                   input.getColumn(1)),
      input.getAllocator()};
  EXPECT_THAT(hashMapWrapper.successors(V(0)), UnorderedElementsAre(V(10)));
  EXPECT_THAT(hashMapWrapper.successors(V(1)), UnorderedElementsAre(V(10)));
  EXPECT_THAT(hashMapWrapper.successors(V(2)),
              UnorderedElementsAre(V(11), V(12)));
  EXPECT_THAT(hashMapWrapper.successors(V(3)), UnorderedElementsAre(V(13)));
}
TEST(TransitivePathHashMap, successorsWithGraph) {
  auto input = makeIdTableFromVector(
      {{0, 10, 100}, {1, 10, 100}, {2, 11, 100}, {2, 12, 101}, {3, 13, 101}});
  HashMapWrapper hashMapWrapper{
      columnsToMap(input.getAllocator(), input.getColumn(0), input.getColumn(1),
                   input.getColumn(2)),
      input.getAllocator()};
  hashMapWrapper.setGraphId(V(100));
  EXPECT_THAT(hashMapWrapper.successors(V(0)), UnorderedElementsAre(V(10)));
  EXPECT_THAT(hashMapWrapper.successors(V(1)), UnorderedElementsAre(V(10)));
  EXPECT_THAT(hashMapWrapper.successors(V(2)), UnorderedElementsAre(V(11)));
  EXPECT_THAT(hashMapWrapper.successors(V(3)), UnorderedElementsAre());

  hashMapWrapper.setGraphId(V(101));
  EXPECT_THAT(hashMapWrapper.successors(V(0)), UnorderedElementsAre());
  EXPECT_THAT(hashMapWrapper.successors(V(1)), UnorderedElementsAre());
  EXPECT_THAT(hashMapWrapper.successors(V(2)), UnorderedElementsAre(V(12)));
  EXPECT_THAT(hashMapWrapper.successors(V(3)), UnorderedElementsAre(V(13)));

  hashMapWrapper.setGraphId(V(102));
  EXPECT_THAT(hashMapWrapper.successors(V(0)), UnorderedElementsAre());
  EXPECT_THAT(hashMapWrapper.successors(V(1)), UnorderedElementsAre());
  EXPECT_THAT(hashMapWrapper.successors(V(2)), UnorderedElementsAre());
  EXPECT_THAT(hashMapWrapper.successors(V(3)), UnorderedElementsAre());
}

// _____________________________________________________________________________
TEST(TransitivePathBinSearch, getEquivalentIdAndMatchingGraphs) {
  auto input =
      makeIdTableFromVector({{0, 10}, {1, 10}, {2, 11}, {2, 12}, {3, 13}});
  BinSearchMap binSearchMap{input.getColumn(0), input.getColumn(1)};
  EXPECT_THAT(
      binSearchMap.getEquivalentIdAndMatchingGraphs(U),
      ElementsAre(Pair(V(0), U), Pair(V(1), U), Pair(V(2), U), Pair(V(3), U)));
  EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(0)),
              ElementsAre(Pair(V(0), U)));
  EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(1)),
              ElementsAre(Pair(V(1), U)));
  EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(2)),
              ElementsAre(Pair(V(2), U)));
  EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(3)),
              ElementsAre(Pair(V(3), U)));
  EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(4)),
              ElementsAre());
}

// _____________________________________________________________________________
TEST(TransitivePathBinSearch, getEquivalentIdAndMatchingGraphsWithGraphs) {
  auto input = makeIdTableFromVector({{0, 10, 100},
                                      {1, 10, 100},
                                      {2, 11, 100},
                                      {0, 10, 101},
                                      {2, 12, 101},
                                      {3, 13, 101},
                                      {3, 14, 101}});
  BinSearchMap binSearchMap{input.getColumn(0), input.getColumn(1),
                            input.getColumn(2)};
  // The active graph should be ignored
  for (Id graphId : {U, V(100), V(101)}) {
    // Don't explicitly set undefined, this works fine because by default no
    // active graph is set.
    if (!graphId.isUndefined()) {
      binSearchMap.setGraphId(graphId);
    }
    EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(U),
                ElementsAre(Pair(V(0), V(100)), Pair(V(1), V(100)),
                            Pair(V(2), V(100)), Pair(V(0), V(101)),
                            Pair(V(2), V(101)), Pair(V(3), V(101))));
    EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(0)),
                ElementsAre(Pair(V(0), V(100)), Pair(V(0), V(101))));
    EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(1)),
                ElementsAre(Pair(V(1), V(100))));
    EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(2)),
                ElementsAre(Pair(V(2), V(100)), Pair(V(2), V(101))));
    EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(3)),
                ElementsAre(Pair(V(3), V(101))));
    EXPECT_THAT(binSearchMap.getEquivalentIdAndMatchingGraphs(V(4)),
                ElementsAre());
  }
}

// _____________________________________________________________________________
TEST(TransitivePathHashMap, getEquivalentIdAndMatchingGraphs) {
  auto input =
      makeIdTableFromVector({{0, 10}, {1, 10}, {2, 11}, {2, 12}, {3, 13}});
  HashMapWrapper hashMapWrapper{
      columnsToMap(input.getAllocator(), input.getColumn(0),
                   input.getColumn(1)),
      input.getAllocator()};
  EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(U),
              UnorderedElementsAre(Pair(V(0), U), Pair(V(1), U), Pair(V(2), U),
                                   Pair(V(3), U)));
  EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(0)),
              UnorderedElementsAre(Pair(V(0), U)));
  EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(1)),
              UnorderedElementsAre(Pair(V(1), U)));
  EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(2)),
              UnorderedElementsAre(Pair(V(2), U)));
  EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(3)),
              UnorderedElementsAre(Pair(V(3), U)));
  EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(4)),
              UnorderedElementsAre());
}

// _____________________________________________________________________________
TEST(TransitivePathHashMap, getEquivalentIdAndMatchingGraphsWithGraphs) {
  auto input = makeIdTableFromVector({{0, 10, 100},
                                      {1, 10, 100},
                                      {2, 11, 100},
                                      {0, 10, 101},
                                      {2, 12, 101},
                                      {3, 13, 101},
                                      {3, 14, 101}});
  HashMapWrapper hashMapWrapper{
      columnsToMap(input.getAllocator(), input.getColumn(0), input.getColumn(1),
                   input.getColumn(2)),
      input.getAllocator()};
  // The active graph should be ignored
  for (Id graphId : {U, V(100), V(101)}) {
    // Don't explicitly set undefined, this works fine because by default no
    // active graph is set.
    if (!graphId.isUndefined()) {
      hashMapWrapper.setGraphId(graphId);
    }
    EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(U),
                UnorderedElementsAre(Pair(V(0), V(100)), Pair(V(1), V(100)),
                                     Pair(V(2), V(100)), Pair(V(0), V(101)),
                                     Pair(V(2), V(101)), Pair(V(3), V(101))));
    EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(0)),
                UnorderedElementsAre(Pair(V(0), V(100)), Pair(V(0), V(101))));
    EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(1)),
                UnorderedElementsAre(Pair(V(1), V(100))));
    EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(2)),
                UnorderedElementsAre(Pair(V(2), V(100)), Pair(V(2), V(101))));
    EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(3)),
                UnorderedElementsAre(Pair(V(3), V(101))));
    EXPECT_THAT(hashMapWrapper.getEquivalentIdAndMatchingGraphs(V(4)),
                UnorderedElementsAre());
  }
}

namespace {
// The number of rows and the multiplicities of the columns that the subtree
// of the transitive paths in the estimate tests below claims to have. The
// multiplicities are the defaults of `ValuesForTesting`.
constexpr double numEdges = 1'000'000;
constexpr double leftMultiplicity = 42;
constexpr double rightMultiplicity = 84;
constexpr auto maxDistInfinity = std::numeric_limits<size_t>::max();

// Return a `ValuesForTesting` with the given variables that claims to have
// `numRows` rows.
std::shared_ptr<QueryExecutionTree> makeTreeWithSizeEstimate(
    QueryExecutionContext* qec, size_t numRows, Vars vars) {
  VectorTable row{std::vector<IntOrId>(vars.size(), int64_t{0})};
  auto values = std::make_shared<ValuesForTesting>(
      qec, makeIdTableFromVector(row), std::move(vars));
  values->sizeEstimate() = numRows;
  return std::make_shared<QueryExecutionTree>(qec, std::move(values));
}

// Return the transitive path `left <p>+ right` with the given distances over
// a graph with `numEdges` edges.
std::shared_ptr<TransitivePathBase> makePathForEstimates(
    TransitivePathSide left, TransitivePathSide right, size_t minDist,
    size_t maxDist) {
  auto* qec = getQec();
  return TransitivePathBase::makeTransitivePath(
      qec,
      makeTreeWithSizeEstimate(
          qec, static_cast<size_t>(numEdges),
          {Variable{"?internal1"}, Variable{"?internal2"}}),
      std::move(left), std::move(right), minDist, maxDist, false, Graphs::All(),
      std::nullopt);
}

// The sides of `?start <p>+ ?target`. These are functions, because the
// construction of a `Variable` must not happen during static initialization.
TransitivePathSide leftVar() {
  return {std::nullopt, 0, Variable{"?start"}, 0};
}
TransitivePathSide rightVar() {
  return {std::nullopt, 1, Variable{"?target"}, 1};
}

// Bind the given side of `path` to a table with 1000 rows, the values of which
// are in the first column. The second column `?other` is a payload column. A
// bound path is estimated like a join of the bound table with the complete
// hull, so its size estimate contains `JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR`.
std::shared_ptr<TransitivePathBase> bindToThousandRows(
    const TransitivePathBase& path, bool isLeft) {
  auto variable = (isLeft ? path.getLeft() : path.getRight()).value_;
  auto tree =
      makeTreeWithSizeEstimate(path.getExecutionContext(), 1000,
                               {variable.getVariable(), Variable{"?other"}});
  return isLeft ? path.bindSides(tree, 0)
                : path.bindSides(tree, std::nullopt, 0);
}
}  // namespace

// Test the size and multiplicity estimates of a path with two unbound sides,
// for one step, two steps, the complete hull and the empty path.
TEST(TransitivePathEstimates, unbound) {
  auto oneStep = makePathForEstimates(leftVar(), rightVar(), 1, 1);
  EXPECT_NEAR(oneStep->getSizeEstimate(), numEdges, 1);
  EXPECT_NEAR(oneStep->getMultiplicity(0), leftMultiplicity, 0.01);
  EXPECT_NEAR(oneStep->getMultiplicity(1), rightMultiplicity, 0.01);

  // Each node has `leftMultiplicity` successors in the first step and
  // `leftMultiplicity^2` in the second.
  auto twoSteps = makePathForEstimates(leftVar(), rightVar(), 1, 2);
  EXPECT_NEAR(twoSteps->getSizeEstimate(), numEdges * (1 + leftMultiplicity),
              1);

  // The complete hull is much larger than the graph, but each start node can
  // reach at most all the target nodes.
  auto hull = makePathForEstimates(leftVar(), rightVar(), 1, maxDistInfinity);
  EXPECT_GT(hull->getSizeEstimate(), 10 * numEdges);
  EXPECT_LE(hull->getSizeEstimate(),
            (numEdges / leftMultiplicity) * (numEdges / rightMultiplicity));
  EXPECT_GT(hull->getCostEstimate(), hull->getSizeEstimate());

  // With the empty path, every entity of the knowledge graph is also matched
  // with itself.
  auto emptyPath = makePathForEstimates(leftVar(), rightVar(), 0, 1);
  auto numEntities =
      emptyPath->getLeft().treeAndCol_.value().first->getSizeEstimate();
  EXPECT_NEAR(
      emptyPath->getSizeEstimate(),
      std::min(static_cast<double>(numEntities), numEdges / leftMultiplicity) *
              leftMultiplicity +
          numEntities,
      1);
}

// Test the estimates when one or both sides are fixed values.
TEST(TransitivePathEstimates, fixedSides) {
  TransitivePathSide leftFixed{std::nullopt, 0, V(0), 0};
  TransitivePathSide rightFixed{std::nullopt, 1, V(3), 1};
  EXPECT_EQ(makePathForEstimates(leftFixed, rightFixed, 1, maxDistInfinity)
                ->getSizeEstimate(),
            1);

  auto fromLeft = makePathForEstimates(leftFixed, rightVar(), 1, 2);
  double expectedSize = leftMultiplicity + leftMultiplicity * leftMultiplicity;
  EXPECT_NEAR(fromLeft->getSizeEstimate(), expectedSize, 1);
  // The fixed column is constant, and the reached nodes are distinct.
  EXPECT_NEAR(fromLeft->getMultiplicity(0), expectedSize, 1);
  EXPECT_NEAR(fromLeft->getMultiplicity(1), 1, 0.2);

  // The traversal starts at the fixed right side, so it follows the edges
  // backwards.
  auto fromRight = makePathForEstimates(leftVar(), rightFixed, 1, 1);
  EXPECT_NEAR(fromRight->getSizeEstimate(), rightMultiplicity, 1);
}

// Test that the estimates of a bound path depend on the traversal direction
// and match the size estimate of a join for a single step.
TEST(TransitivePathEstimates, boundSideIsDirectionAware) {
  // A node has fewer successors than predecessors, so binding the left side
  // must be cheaper than binding the right side, see #3258.
  auto hull = makePathForEstimates(leftVar(), rightVar(), 1, maxDistInfinity);
  auto boundLeft = bindToThousandRows(*hull, true);
  auto boundRight = bindToThousandRows(*hull, false);
  EXPECT_LT(boundLeft->getSizeEstimate(), boundRight->getSizeEstimate());
  EXPECT_LT(boundLeft->getCostEstimate(), boundRight->getCostEstimate());

  auto oneStep = makePathForEstimates(leftVar(), rightVar(), 1, 1);
  EXPECT_NEAR(bindToThousandRows(*oneStep, true)->getSizeEstimate(),
              JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR * 1000 * leftMultiplicity,
              1);
  EXPECT_NEAR(bindToThousandRows(*oneStep, false)->getSizeEstimate(),
              JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR * 1000 * rightMultiplicity,
              1);
}

// Test the multiplicities of the start, target and payload columns of a bound
// path, with and without the empty path.
TEST(TransitivePathEstimates, multiplicitiesOfBoundPath) {
  auto oneStep = makePathForEstimates(leftVar(), rightVar(), 1, 1);
  auto bound = bindToThousandRows(*oneStep, true);
  // Each of the 1000 rows is repeated for each of its `leftMultiplicity`
  // successors.
  double size = JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR * 1000 * leftMultiplicity;
  ASSERT_NEAR(bound->getSizeEstimate(), size, 1);
  // The start values are the values of the first column of the bound table,
  // the multiplicity of which is `leftMultiplicity`.
  double rowsPerStartRow =
      JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR * leftMultiplicity;
  EXPECT_NEAR(bound->getMultiplicity(0), leftMultiplicity * rowsPerStartRow,
              0.1);
  // The 1000 reached nodes overlap a little ("balls into bins").
  double numTargetNodes = numEdges / rightMultiplicity;
  double numDistinctTargets =
      numTargetNodes * (1 - std::exp(-1000 / numTargetNodes));
  EXPECT_NEAR(bound->getMultiplicity(1), size / numDistinctTargets, 0.1);
  // The payload column `?other` has the multiplicity `rightMultiplicity` in the
  // bound table.
  auto otherCol =
      bound->getExternallyVisibleVariableColumns().at(Variable{"?other"});
  EXPECT_NEAR(bound->getMultiplicity(otherCol.columnIndex_),
              rightMultiplicity * rowsPerStartRow, 0.1);

  // With the empty path, each row is additionally matched with itself.
  auto withEmptyPath = bindToThousandRows(
      *makePathForEstimates(leftVar(), rightVar(), 0, 1), true);
  EXPECT_NEAR(withEmptyPath->getSizeEstimate(),
              size + JOIN_SIZE_ESTIMATE_CORRECTION_FACTOR * 1000, 1);
}
