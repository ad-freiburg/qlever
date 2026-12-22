// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
// Co-Author: Andre Schlegel (November of 2022,
// schlegea@informatik.uni-freiburg.de)

#include <absl/strings/str_split.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <sstream>
#include <tuple>

#include "./util/AllocatorTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/JoinHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "./util/VariableToColumnMapTestHelpers.h"
#include "engine/CallFixedSize.h"
#include "engine/JoinHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/ValuesForTesting.h"
#include "engine/idTable/IdTable.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/JoinImpl.h"
#include "engine/operation/NeutralOptional.h"
#include "engine/operation/StripColumns.h"
#include "engine/operation/Values.h"
#include "global/Constants.h"
#include "index/IdTableUtils.h"
#include "util/ColumnStrippingTestHelpers.h"
#include "util/Forward.h"
#include "util/IdTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/Math.h"
#include "util/OperationTestHelpers.h"
#include "util/Random.h"
#include "util/RuntimeParametersTestHelpers.h"
#include "util/SourceLocation.h"

using ad_utility::testing::makeLocalVocab;

using ad_utility::testing::makeAllocator;
namespace {

using qlever::joinHelpers::CHUNK_SIZE;

using Vars = std::vector<std::optional<Variable>>;
auto iri = [](std::string_view s) {
  return TripleComponent::Iri::fromIriref(s);
};

/*
 * A structure containing all information needed for a normal join test. A
 * normal join test is defined as two IdTables being joined, the resulting
 * IdTable tested, if it is sorted after the join column, or not, and this
 * IdTable is than compared with the expectedResult.
 */
struct JoinTestCase {
  IdTableAndJoinColumn leftInput;
  IdTableAndJoinColumn rightInput;
  IdTable expectedResult;
  bool resultMustBeSortedByJoinColumn;
};

void removeJoinColFromVarColMap(const Variable& var, VariableToColumnMap& map) {
  auto colIdx = map.at(var).columnIndex_;
  map.erase(var);
  for (auto& [_, info] : map) {
    auto& [idx, status] = info;
    if (idx > colIdx) {
      --idx;
    }
  }
}

/*
 * @brief Goes through the sets of tests, joins them together with the given
 * join function and compares the results with the given expected content.
 *
 * @tparam JOIN_FUNCTION is used to allow the transfer of any type of
 *  lambda function, that could contain a join function. You never have to
 *  actually specify this parameter, just let inference do its job.
 *
 * @param testSet is an array of JoinTestCases, that describe what tests to
 *  do. For an explanation, how to read JoinTestCase, see the definition.
 * @param func the function, that will be used for joining the two tables
 *  together. Look into src/engine/operation/Join.h, or this file, for how it
 * should look like.
 */
template <typename JOIN_FUNCTION>
void goThroughSetOfTestsWithJoinFunction(
    const std::vector<JoinTestCase>& testSet, JOIN_FUNCTION func,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  // For generating better messages, when failing a test.
  auto trace{generateLocationTrace(l, "goThroughSetOfTestsWithJoinFunction")};

  for (JoinTestCase const& test : testSet) {
    IdTable resultTable{
        useJoinFunctionOnIdTables(test.leftInput, test.rightInput, func)};

    compareIdTableWithExpectedContent(resultTable, test.expectedResult,
                                      test.resultMustBeSortedByJoinColumn,
                                      test.leftInput.joinColumn);
  }
}

void runTestCasesForAllJoinAlgorithms(
    std::vector<JoinTestCase> testSet,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  // For generating better messages, when failing a test.
  auto trace{generateLocationTrace(l, "runTestCasesForAllJoinAlgorithms")};

  // All normal join algorithm defined as lambda functions for easier handing
  // over to helper functions.
  auto hashJoinLambda = makeHashJoinLambda();
  auto joinLambda = makeJoinLambda();

  // For sorting IdTableAndJoinColumn by their join column.
  auto sortByJoinColumn = [](IdTableAndJoinColumn& idTableAndJC) {
    ql::ranges::sort(idTableAndJC.idTable, {},
                     [&idTableAndJC](const auto& row) {
                       return row[idTableAndJC.joinColumn];
                     });
  };

  // Random shuffle both tables, run hashJoin, check result.
  ql::ranges::for_each(testSet, [](JoinTestCase& testCase) {
    randomShuffle(testCase.leftInput.idTable.begin(),
                  testCase.leftInput.idTable.end());
    randomShuffle(testCase.rightInput.idTable.begin(),
                  testCase.rightInput.idTable.end());
    testCase.resultMustBeSortedByJoinColumn = false;
  });
  goThroughSetOfTestsWithJoinFunction(testSet, hashJoinLambda);

  // Sort the larger table by join column, run hashJoin, check result (this time
  // it's sorted).
  ql::ranges::for_each(testSet, [&sortByJoinColumn](JoinTestCase& testCase) {
    IdTableAndJoinColumn& largerInputTable =
        (testCase.leftInput.idTable.size() >=
         testCase.rightInput.idTable.size())
            ? testCase.leftInput
            : testCase.rightInput;
    sortByJoinColumn(largerInputTable);
    testCase.resultMustBeSortedByJoinColumn = true;
  });
  goThroughSetOfTestsWithJoinFunction(testSet, hashJoinLambda);

  // Sort both tables, run merge join and hash join, check result. (Which has to
  // be sorted.)
  ql::ranges::for_each(testSet, [&sortByJoinColumn](JoinTestCase& testCase) {
    sortByJoinColumn(testCase.leftInput);
    sortByJoinColumn(testCase.rightInput);
    testCase.resultMustBeSortedByJoinColumn = true;
  });
  goThroughSetOfTestsWithJoinFunction(testSet, joinLambda);
  goThroughSetOfTestsWithJoinFunction(testSet, hashJoinLambda);
}

/*
 * @brief Return a vector of JoinTestCase for testing with the join functions.
 */
std::vector<JoinTestCase> createJoinTestSet() {
  std::vector<JoinTestCase> myTestSet{};

  // For easier creation of IdTables and readability.
  VectorTable leftIdTable{{{1, 1}, {1, 3}, {2, 1}, {2, 2}, {4, 1}}};
  VectorTable rightIdTable{{{1, 3}, {1, 8}, {3, 1}, {4, 2}}};
  VectorTable expectedResult{
      {{1, 1, 3}, {1, 1, 8}, {1, 3, 3}, {1, 3, 8}, {4, 1, 2}}};
  myTestSet.push_back(
      JoinTestCase{IdTableAndJoinColumn{makeIdTableFromVector(leftIdTable), 0},
                   IdTableAndJoinColumn{makeIdTableFromVector(rightIdTable), 0},
                   makeIdTableFromVector(expectedResult), true});

  leftIdTable = {{1, 1}, {1, 3}, {2, 1}, {2, 2}, {4, 1}};
  rightIdTable = {{1, 3}, {1, 8}, {3, 1}, {4, 2}};
  expectedResult = {{1, 1, 3}, {1, 1, 8}, {1, 3, 3},
                    {1, 3, 8}, {4, 1, 2}, {400000, 200000, 200000}};
  for (int64_t i = 1; i <= 10000; ++i) {
    rightIdTable.push_back({4 + i, 2 + i});
  }
  leftIdTable.push_back({400000, 200000});
  rightIdTable.push_back({400000, 200000});
  myTestSet.push_back(
      JoinTestCase{IdTableAndJoinColumn{makeIdTableFromVector(leftIdTable), 0},
                   IdTableAndJoinColumn{makeIdTableFromVector(rightIdTable), 0},
                   makeIdTableFromVector(expectedResult), true});

  leftIdTable = {};
  rightIdTable = {};
  expectedResult = {{40000, 200000, 200000}, {4000001, 200000, 200000}};
  for (int64_t i = 1; i <= 10000; ++i) {
    leftIdTable.push_back({4 + i, 2 + i});
  }
  leftIdTable.push_back({40000, 200000});
  rightIdTable.push_back({40000, 200000});
  for (int64_t i = 1; i <= 10000; ++i) {
    leftIdTable.push_back({40000 + i, 2 + i});
  }
  leftIdTable.push_back({4000001, 200000});
  rightIdTable.push_back({4000001, 200000});
  myTestSet.push_back(
      JoinTestCase{IdTableAndJoinColumn{makeIdTableFromVector(leftIdTable), 0},
                   IdTableAndJoinColumn{makeIdTableFromVector(rightIdTable), 0},
                   makeIdTableFromVector(expectedResult), true});

  leftIdTable = {{0, 1}, {0, 2}, {1, 3}, {1, 4}};
  rightIdTable = {{0}};
  expectedResult = {{0, 1}, {0, 2}};
  myTestSet.push_back(
      JoinTestCase{IdTableAndJoinColumn{makeIdTableFromVector(leftIdTable), 0},
                   IdTableAndJoinColumn{makeIdTableFromVector(rightIdTable), 0},
                   makeIdTableFromVector(expectedResult), true});

  leftIdTable = {
      {34, 73, 92, 61, 18}, {11, 80, 20, 43, 75}, {96, 51, 40, 67, 23}};
  rightIdTable = {{34, 73, 92, 61, 18},
                  {96, 2, 76, 87, 38},
                  {96, 16, 27, 22, 38},
                  {7, 51, 40, 67, 23}};
  expectedResult = {{34, 73, 92, 61, 18, 73, 92, 61, 18},
                    {96, 51, 40, 67, 23, 2, 76, 87, 38},
                    {96, 51, 40, 67, 23, 16, 27, 22, 38}};
  myTestSet.push_back(
      JoinTestCase{IdTableAndJoinColumn{makeIdTableFromVector(leftIdTable), 0},
                   IdTableAndJoinColumn{makeIdTableFromVector(rightIdTable), 0},
                   makeIdTableFromVector(expectedResult), true});

  return myTestSet;
}
}  // namespace

TEST(JoinTest, joinTest) {
  runTestCasesForAllJoinAlgorithms(createJoinTestSet());
};

// Test that the hash join respects the memory limit of the allocator of the
// result.
TEST(JoinTest, hashJoinRespectsTheMemoryLimitOfTheResultAllocator) {
  // The inputs have no join entry in common, so the result stays empty and only
  // the hash map needs memory.
  auto makeTable = [](int64_t firstJoinEntry) {
    IdTable table{2, makeAllocator()};
    table.resize(1000);
    for (size_t i = 0; i < table.size(); ++i) {
      table(i, 0) = Id::makeFromInt(firstJoinEntry + static_cast<int64_t>(i));
      table(i, 1) = Id::makeFromInt(static_cast<int64_t>(i));
    }
    return table;
  };
  IdTable left = makeTable(0);
  IdTable right = makeTable(1000);
  auto hashJoin = [&](ad_utility::MemorySize limit) {
    IdTable result{3, makeAllocator(limit)};
    JoinImpl::hashJoin(left, 0, right, 0, &result);
    return result.size();
  };
  EXPECT_EQ(hashJoin(ad_utility::MemorySize::megabytes(10)), 0u);
  EXPECT_THROW(hashJoin(ad_utility::MemorySize::kilobytes(1)),
               ad_utility::detail::AllocationExceedsLimitException);
}

// Several helpers for the test cases below.
namespace {

// The exact order of the columns of a join result might change over time, for
// example we reorder inputs for simplicity or to more easily find them in the
// cache. That's why we only assert that the column associated with a given
// variable contains the expected contents, independent of the concrete column
// index that variable is assigned to.

// A hash map that connects variables to the expected contents of the
// corresponding result column and the `UndefStatus`.
using ExpectedColumns = ad_utility::HashMap<
    Variable, std::pair<ConstIdColumnRef, ColumnIndexAndTypeInfo::UndefStatus>>;

// Test that the result of the `join` matches the `expected` outcome.
// If `requestLaziness` is true, the join is requested to be lazy. If
// `expectLazinessParityWhenNonEmpty` is true, the laziness of the result is
// expected to be the same as `requestLaziness` if the result is not empty.
void testJoinOperation(
    Join& join, const ExpectedColumns& expected, bool requestLaziness = false,
    bool expectLazinessParityWhenNonEmpty = false,
    ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) {
  auto lt = generateLocationTrace(location);
  auto res = join.getResult(false, requestLaziness
                                       ? ComputationMode::LAZY_IF_SUPPORTED
                                       : ComputationMode::FULLY_MATERIALIZED);
  const auto& varToCols = join.getExternallyVisibleVariableColumns();
  EXPECT_EQ(varToCols.size(), expected.size());
  if (expectLazinessParityWhenNonEmpty &&
      (!res->isFullyMaterialized() || !res->idTableView().empty())) {
    EXPECT_EQ(res->isFullyMaterialized(), !requestLaziness);
  }
  IdTable table =
      res->isFullyMaterialized()
          ? res->cloneIdTable()
          : aggregateTables(res->idTables(), join.getResultWidth()).first;
  ASSERT_EQ(table.numColumns(), expected.size());
  for (const auto& [var, columnAndStatus] : expected) {
    const auto& [colIndex, undefStatus] = varToCols.at(var);
    decltype(auto) columnSpan = table.getColumn(colIndex);
    std::vector column(columnSpan.begin(), columnSpan.end());
    EXPECT_EQ(undefStatus, columnAndStatus.second);
    EXPECT_THAT(column, ::testing::ElementsAreArray(columnAndStatus.first))
        << "Columns for variable " << var.name() << " did not match";
  }
}

// Convert a `VariableToColumnMap` (which assumes a fixed ordering of the
// columns), and an `idTable` to the `ExpectedColumns` format that is
// independent of the concrete assignment from variables to columns indices
ExpectedColumns makeExpectedColumns(const VariableToColumnMap& varToColMap,
                                    const IdTable& idTable) {
  ExpectedColumns result;
  for (const auto& [var, colIndexAndStatus] : varToColMap) {
    result[var] = {idTable.getColumn(colIndexAndStatus.columnIndex_),
                   colIndexAndStatus.mightContainUndef_};
  }
  return result;
}

// Create a `Values` clause with a single `variable` that stores the given
// `values`. The values must all be vocabulary entries (IRIs or literals) that
// are contained in the index of the `qec`, otherwise `std::bad_optional_access`
// will be thrown.
std::shared_ptr<QueryExecutionTree> makeValuesForSingleVariable(
    QueryExecutionContext* qec, std::string variable,
    std::vector<TripleComponent> values) {
  parsedQuery::SparqlValues sparqlValues;
  sparqlValues._variables.emplace_back(std::move(variable));
  for (auto& value : values) {
    sparqlValues._values.push_back({std::move(value)});
  }
  return ad_utility::makeExecutionTree<Values>(qec, sparqlValues);
}

using enum Permutation::Enum;
auto I = ad_utility::testing::IntId;
using Var = Variable;
}  // namespace

struct JoinTestParametrized : public ::testing::TestWithParam<bool> {};

TEST_P(JoinTestParametrized, joinWithFullScanPSO) {
  bool keepJoinCol = GetParam();
  auto qec = ad_utility::testing::getQec("<x> <p> 1. <x> <o> <x>. <x> <a> 3.");
  // Expressions in HAVING clauses are converted to special internal aliases.
  // Test the combination of parsing and evaluating such queries.
  auto fullScanPSO = ad_utility::makeExecutionTree<IndexScan>(
      qec, PSO, SparqlTripleSimple{Var{"?s"}, Var{"?p"}, Var{"?o"}});
  auto valuesTree =
      makeValuesForSingleVariable(qec, "?p", {iri("<o>"), iri("<a>")});

  auto join = Join{qec, fullScanPSO, valuesTree, 0, 0, keepJoinCol};

  auto id = ad_utility::testing::makeGetId(qec->getIndex());

  auto x = id("<x>");
  auto p = id("<p>");
  auto a = id("<a>");
  auto o = id("<o>");
  auto expected = makeIdTableFromVector({{a, x, I(3)}, {o, x, x}});
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?p"}, makeAlwaysDefinedColumn(0)},
                               {Variable{"?s"}, makeAlwaysDefinedColumn(1)},
                               {Variable{"?o"}, makeAlwaysDefinedColumn(2)}});

  if (!keepJoinCol) {
    removeJoinColFromVarColMap(Variable{"?p"}, expectedVariables);
    using C = ColumnIndex;
    expected.setColumnSubset(std::array{C{1}, C{2}});
  }

  testJoinOperation(join, makeExpectedColumns(expectedVariables, expected));

  auto joinSwitched = Join{qec, valuesTree, fullScanPSO, 0, 0, keepJoinCol};
  testJoinOperation(joinSwitched,
                    makeExpectedColumns(expectedVariables, expected));

  // A `Join` of two full scans.
  {
    auto fullScanSPO = ad_utility::makeExecutionTree<IndexScan>(
        qec, SPO, SparqlTripleSimple{Var{"?s"}, Var{"?p"}, Var{"?o"}});
    auto fullScanOPS = ad_utility::makeExecutionTree<IndexScan>(
        qec, OPS, SparqlTripleSimple{Var{"?s2"}, Var{"?p2"}, Var{"?s"}});
    // The knowledge graph is "<x> <p> 1 . <x> <o> <x> . <x> <a> 3 ."
    auto expected = makeIdTableFromVector(
        {{x, a, I(3), o, x}, {x, o, x, o, x}, {x, p, I(1), o, x}});
    auto expectedVariables = makeVariableToColumnMap(
        {{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
         {Variable{"?p"}, makeAlwaysDefinedColumn(1)},
         {Variable{"?o"}, makeAlwaysDefinedColumn(2)},
         {Variable{"?p2"}, makeAlwaysDefinedColumn(3)},
         {Variable{"?s2"}, makeAlwaysDefinedColumn(4)}});
    auto join = Join{qec, fullScanSPO, fullScanOPS, 0, 0, keepJoinCol};

    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      using C = ColumnIndex;
      expected.setColumnSubset(std::array{C{1}, C{2}, C{3}, C{4}});
    }
    testJoinOperation(join, makeExpectedColumns(expectedVariables, expected));
  }
}

// The following two tests run different code depending on the setting of the
// maximal size for materialized index scans. That's why they are run twice with
// different settings.
TEST_P(JoinTestParametrized, joinWithColumnAndScan) {
  bool keepJoinCol = GetParam();
  auto test = [keepJoinCol](size_t materializationThreshold) {
    auto qec = ad_utility::testing::getQec("<x> <p> 1. <x2> <p> 2. <x> <a> 3.");
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(
        materializationThreshold);
    qec->getQueryTreeCache().clearAll();
    auto fullScanPSO = ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p>"), Var{"?o"}});
    auto valuesTree = makeValuesForSingleVariable(qec, "?s", {iri("<x>")});

    auto join = Join{qec, fullScanPSO, valuesTree, 0, 0, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    auto getId = ad_utility::testing::makeGetId(qec->getIndex());
    auto idX = getId("<x>");
    auto expected = makeIdTableFromVector({{idX, I(1)}});
    auto expectedVariables =
        makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
                                 {Variable{"?o"}, makeAlwaysDefinedColumn(1)}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array{ColumnIndex{1}});
    }
    testJoinOperation(join, makeExpectedColumns(expectedVariables, expected));

    auto joinSwitched = Join{qec, valuesTree, fullScanPSO, 0, 0, keepJoinCol};
    testJoinOperation(joinSwitched,
                      makeExpectedColumns(expectedVariables, expected));
  };
  test(0);
  test(1);
  test(2);
  test(3);
  test(1'000'000);
}

TEST_P(JoinTestParametrized, joinWithColumnAndScanEmptyInput) {
  auto keepJoinCol = GetParam();
  auto test = [keepJoinCol](size_t materializationThreshold,
                            bool lazyJoinValues) {
    auto qec = ad_utility::testing::getQec("<x> <p> 1. <x2> <p> 2. <x> <a> 3.");
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(
        materializationThreshold);
    qec->getQueryTreeCache().clearAll();
    auto fullScanPSO = ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p>"), Var{"?o"}});
    auto valuesTree =
        ad_utility::makeExecutionTree<ValuesForTestingNoKnownEmptyResult>(
            qec, IdTable{1, qec->getAllocator()}, Vars{Variable{"?s"}}, false,
            std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt,
            !lazyJoinValues);
    auto join = Join{qec, fullScanPSO, valuesTree, 0, 0, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    auto expected = IdTable{2, qec->getAllocator()};
    auto expectedVariables =
        makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
                                 {Variable{"?o"}, makeAlwaysDefinedColumn(1)}});

    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array{ColumnIndex{1}});
    }
    testJoinOperation(join, makeExpectedColumns(expectedVariables, expected));

    auto joinSwitched = Join{qec, valuesTree, fullScanPSO, 0, 0, keepJoinCol};
    testJoinOperation(joinSwitched,
                      makeExpectedColumns(expectedVariables, expected));
  };
  for (bool lazyJoinValues : {true, false}) {
    test(0, lazyJoinValues);
    test(1, lazyJoinValues);
    test(2, lazyJoinValues);
    test(3, lazyJoinValues);
    test(1'000'000, lazyJoinValues);
  }
}

TEST_P(JoinTestParametrized, joinWithColumnAndScanUndefValues) {
  auto keepJoinCol = GetParam();
  auto test = [keepJoinCol](size_t materializationThreshold,
                            bool lazyJoinValues) {
    auto qec = ad_utility::testing::getQec("<x> <p> 1. <x2> <p> 2. <x> <a> 3.");
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(
        materializationThreshold);
    qec->getQueryTreeCache().clearAll();
    auto fullScanPSO = ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p>"), Var{"?o"}});
    auto U = Id::makeUndefined();
    auto valuesTree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{U}}), Vars{Variable{"?s"}}, false,
        std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt,
        !lazyJoinValues);
    auto join = Join{qec, fullScanPSO, valuesTree, 0, 0, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    auto getId = ad_utility::testing::makeGetId(qec->getIndex());
    auto idX = getId("<x>");
    auto idX2 = getId("<x2>");
    auto expected = makeIdTableFromVector({{idX, I(1)}, {idX2, I(2)}});
    auto expectedVariables =
        makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
                                 {Variable{"?o"}, makeAlwaysDefinedColumn(1)}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array{ColumnIndex{1}});
    }
    auto expectedColumns = makeExpectedColumns(expectedVariables, expected);

    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, true,
                      materializationThreshold < 3);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, false);

    auto joinSwitched = Join{qec, valuesTree, fullScanPSO, 0, 0, keepJoinCol};
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(joinSwitched, expectedColumns, true,
                      materializationThreshold < 3);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(joinSwitched, expectedColumns, false);
  };
  for (bool lazyJoinValues : {true, false}) {
    test(0, lazyJoinValues);
    test(1, lazyJoinValues);
    test(2, lazyJoinValues);
    test(3, lazyJoinValues);
    test(1'000'000, lazyJoinValues);
  }
}

TEST_P(JoinTestParametrized, joinTwoScans) {
  auto keepJoinCol = GetParam();
  auto test = [keepJoinCol](size_t materializationThreshold) {
    auto qec = ad_utility::testing::getQec(
        "<x> <p> 1. <x2> <p> 2. <x> <p2> 3 . <x2> <p2> 4. <x3> <p2> 7. ");
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(
        materializationThreshold);
    auto scanP = ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p>"), Var{"?o"}});
    auto scanP2 = ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p2>"), Var{"?q"}});
    auto join = Join{qec, scanP2, scanP, 0, 0, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    auto id = ad_utility::testing::makeGetId(qec->getIndex());
    auto expected = makeIdTableFromVector(
        {{id("<x>"), I(3), I(1)}, {id("<x2>"), I(4), I(2)}});
    auto expectedVariables =
        makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
                                 {Variable{"?q"}, makeAlwaysDefinedColumn(1)},
                                 {Variable{"?o"}, makeAlwaysDefinedColumn(2)}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array{ColumnIndex{1}, ColumnIndex{2}});
    }
    auto expectedColumns = makeExpectedColumns(expectedVariables, expected);

    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, true,
                      materializationThreshold <= 3);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, false);

    auto joinSwitched = Join{qec, scanP2, scanP, 0, 0, keepJoinCol};
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(joinSwitched, expectedColumns, true,
                      materializationThreshold <= 3);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(joinSwitched, expectedColumns, false);
  };
  test(0);
  test(1);
  test(2);
  test(3);
  test(1'000'000);
}

// This is a regression test for an issue that was reported in
// https://github.com/ad-freiburg/qlever/issues/1893 and heavily simplified so
// it can be reproduced in a unit test.
TEST_P(JoinTestParametrized, joinTwoScansWithDifferentGraphs) {
  auto keepJoinCol = GetParam();
  ad_utility::testing::TestIndexConfig config{
      "<x> <p1> <1> <g1> . <x> <p1> <2> <g1> . <x> <p2> <1> <g2> ."
      " <x> <p2> <2> <g2> ."};
  config.indexType = qlever::Filetype::NQuad;
  auto qec = ad_utility::testing::getQec(config);
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);
  using ad_utility::triple_component::Iri;
  auto scanP = ad_utility::makeExecutionTree<IndexScan>(
      qec, POS,
      SparqlTripleSimple{Var{"?s"}, iri("<p1>"), Iri::fromIriref("<1>")},
      IndexScan::Graphs::Whitelist({Iri::fromIriref("<g1>")}));
  auto scanP2 = ad_utility::makeExecutionTree<IndexScan>(
      qec, POS,
      SparqlTripleSimple{Var{"?s"}, iri("<p1>"), Iri::fromIriref("<2>")},
      IndexScan::Graphs::Whitelist({Iri::fromIriref("<g2>")}));
  auto join = Join{qec, scanP2, scanP, 0, 0, keepJoinCol};

  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)}});
  if (!keepJoinCol) {
    removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
  }
  auto expected = keepJoinCol ? IdTable{1, qec->getAllocator()}
                              : IdTable{0, qec->getAllocator()};
  auto expectedColumns = makeExpectedColumns(expectedVariables, expected);

  qec->getQueryTreeCache().clearAll();
  testJoinOperation(join, expectedColumns, true, true);

  auto joinSwitched = Join{qec, scanP2, scanP, 0, 0, keepJoinCol};
  qec->getQueryTreeCache().clearAll();
  testJoinOperation(joinSwitched, expectedColumns, true, true);
}

// Test joins with an `IndexScan` without variables, which must not use the
// prefiltered join (regression test for
// https://github.com/ad-freiburg/qlever/issues/3574).
TEST_P(JoinTestParametrized, joinWithScanWithoutVariables) {
  auto keepJoinCol = GetParam();
  ad_utility::testing::TestIndexConfig config{
      "<a> <b> <c> <g1> . <a> <b> <c> <g2> . <x> <y> <g1> . <x> <y> <g2> ."
      " <x> <y> <g3> ."};
  config.indexType = qlever::Filetype::NQuad;
  auto qec = ad_utility::testing::getQec(config);
  auto getId = ad_utility::testing::makeGetId(qec->getIndex());
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);

  // `GRAPH ?g { <a> <b> <c> }`
  auto makeFixedScan = [qec]() {
    return ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO,
        SparqlTripleSimple{iri("<a>"),
                           iri("<b>"),
                           iri("<c>"),
                           {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, Var{"?g"}}}});
  };
  // `<x> <y> ?g`
  auto scanWithVariable = ad_utility::makeExecutionTree<IndexScan>(
      qec, PSO, SparqlTripleSimple{iri("<x>"), iri("<y>"), Var{"?g"}});
  auto values =
      makeValuesForSingleVariable(qec, "?g", {iri("<g2>"), iri("<g3>")});

  auto expectResult = [&](std::shared_ptr<QueryExecutionTree> left,
                          std::shared_ptr<QueryExecutionTree> right,
                          const std::vector<std::string>& expectedGraphs,
                          ad_utility::source_location location =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);
    IdTable expected{1, qec->getAllocator()};
    for (const auto& graph : expectedGraphs) {
      expected.push_back({getId(graph)});
    }
    auto expectedVariables =
        makeVariableToColumnMap({{Var{"?g"}, makeAlwaysDefinedColumn(0)}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Var{"?g"}, expectedVariables);
    }
    auto expectedColumns = makeExpectedColumns(expectedVariables, expected);
    for (bool swap : {false, true}) {
      auto join = swap ? Join{qec, right, left, 0, 0, keepJoinCol, false}
                       : Join{qec, left, right, 0, 0, keepJoinCol, false};
      for (bool requestLaziness : {false, true}) {
        qec->getQueryTreeCache().clearAll();
        testJoinOperation(join, expectedColumns, requestLaziness);
      }
    }
  };

  // Two scans without variables.
  expectResult(makeFixedScan(), makeFixedScan(), {"<g1>", "<g2>"});

  // A scan without variables and a scan with a variable.
  expectResult(makeFixedScan(), scanWithVariable, {"<g1>", "<g2>"});

  // A scan without variables and an operation that is not a scan.
  expectResult(makeFixedScan(), values, {"<g2>"});
}

// This is a regression test for a related issue found during the analysis of
// https://github.com/ad-freiburg/qlever/issues/1893 where the join of two index
// scans would fail if one element could potentially be found in multiple blocks
// of the respective other side.
TEST_P(JoinTestParametrized, joinTwoScansWithSubjectInMultipleBlocks) {
  // Default block size is 2 rows for testing, so the triples are spread
  // across 3 blocks in total.
  auto keepJoinCol = GetParam();
  auto qec = ad_utility::testing::getQec(
      "<x> <p1> <1> . <x> <p1> <2> . <x> <p1> <3> . <x> <p1> <4> ."
      " <x> <p2> <5>");
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);
  using ad_utility::triple_component::Iri;
  auto scanP = ad_utility::makeExecutionTree<IndexScan>(
      qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p1>"), Var{"?o1"}});
  auto scanP2 = ad_utility::makeExecutionTree<IndexScan>(
      qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p2>"), Var{"?o2"}});
  auto join = Join{qec, scanP2, scanP, 0, 0, keepJoinCol};

  auto id = ad_utility::testing::makeGetId(qec->getIndex());
  auto expected = makeIdTableFromVector({{id("<x>"), id("<1>"), id("<5>")},
                                         {id("<x>"), id("<2>"), id("<5>")},
                                         {id("<x>"), id("<3>"), id("<5>")},
                                         {id("<x>"), id("<4>"), id("<5>")}});
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
                               {Variable{"?o1"}, makeAlwaysDefinedColumn(1)},
                               {Variable{"?o2"}, makeAlwaysDefinedColumn(2)}});
  if (!keepJoinCol) {
    removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
    expected.setColumnSubset(std::array{ColumnIndex{1}, ColumnIndex{2}});
  }
  auto expectedColumns = makeExpectedColumns(expectedVariables, expected);

  qec->getQueryTreeCache().clearAll();
  testJoinOperation(join, expectedColumns, true, true);

  auto joinSwitched = Join{qec, scanP2, scanP, 0, 0, keepJoinCol};
  qec->getQueryTreeCache().clearAll();
  testJoinOperation(joinSwitched, expectedColumns, true, true);
}

// _____________________________________________________________________________
TEST(JoinTest, invalidJoinVariable) {
  auto qec = ad_utility::testing::getQec(
      "<x> <p> 1. <x2> <p> 2. <x> <p2> 3 . <x2> <p2> 4. <x3> <p2> 7. ");
  auto valuesTree = makeValuesForSingleVariable(qec, "?s", {iri("<x>")});
  auto valuesTree2 = makeValuesForSingleVariable(qec, "?p", {iri("<x>")});

  ASSERT_ANY_THROW(Join(qec, valuesTree2, valuesTree, 0, 0));
}

// _____________________________________________________________________________
TEST_P(JoinTestParametrized, joinTwoLazyOperationsWithAndWithoutUndefValues) {
  auto keepJoinCol = GetParam();
  auto performJoin =
      [keepJoinCol](std::vector<IdTable> leftTables,
                    std::vector<IdTable> rightTables, const IdTable& expectedIn,
                    bool expectPossiblyUndefinedResult,
                    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
        IdTable expected = expectedIn.clone();
        auto l = generateLocationTrace(loc);
        auto qec = ad_utility::testing::getQec();
        auto cleanup = setRuntimeParameterForTest<
            &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);
        auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec, std::move(leftTables), Vars{Variable{"?s"}}, false,
            std::vector<ColumnIndex>{0});
        auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec, std::move(rightTables), Vars{Variable{"?s"}}, false,
            std::vector<ColumnIndex>{0});
        auto expectedVariables = makeVariableToColumnMap(
            {{Variable{"?s"}, expectPossiblyUndefinedResult
                                  ? makePossiblyUndefinedColumn(0)
                                  : makeAlwaysDefinedColumn(0)}});
        if (!keepJoinCol) {
          removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
          expected.setColumnSubset(std::array<ColumnIndex, 0>{});
        }
        auto expectedColumns = makeExpectedColumns(expectedVariables, expected);
        auto join = Join{qec, leftTree, rightTree, 0, 0, keepJoinCol};
        EXPECT_EQ(join.getDescriptor(), "Join on ?s");

        qec->getQueryTreeCache().clearAll();
        testJoinOperation(join, expectedColumns, true, true);
        qec->getQueryTreeCache().clearAll();
        testJoinOperation(join, expectedColumns, false);

        auto joinSwitched = Join{qec, rightTree, leftTree, 0, 0, keepJoinCol};
        qec->getQueryTreeCache().clearAll();
        testJoinOperation(joinSwitched, expectedColumns, true, true);
        qec->getQueryTreeCache().clearAll();
        testJoinOperation(joinSwitched, expectedColumns, false);
      };
  auto U = Id::makeUndefined();
  std::vector<IdTable> leftTables;
  std::vector<IdTable> rightTables;
  IdTable expected1{1, ad_utility::makeUnlimitedAllocator<Id>()};
  performJoin(std::move(leftTables), std::move(rightTables), expected1, false);

  leftTables.push_back(makeIdTableFromVector({{U}}));
  rightTables.push_back(makeIdTableFromVector({{U}}));
  auto expected2 = makeIdTableFromVector({{U}});
  performJoin(std::move(leftTables), std::move(rightTables), expected2, true);

  leftTables.push_back(makeIdTableFromVector({{U}, {I(0)}}));
  rightTables.push_back(makeIdTableFromVector({{U}}));
  auto expected3 = makeIdTableFromVector({{U}, {I(0)}});
  performJoin(std::move(leftTables), std::move(rightTables), expected3, true);

  leftTables.push_back(makeIdTableFromVector({{U}, {I(0)}}));
  leftTables.push_back(makeIdTableFromVector({{I(1)}}));
  rightTables.push_back(makeIdTableFromVector({{I(0)}}));
  auto expected4 = makeIdTableFromVector({{I(0)}, {I(0)}});
  performJoin(std::move(leftTables), std::move(rightTables), expected4, false);

  leftTables.push_back(makeIdTableFromVector({{U}, {I(0)}}));
  leftTables.push_back(makeIdTableFromVector({{I(1)}}));
  rightTables.push_back(IdTable{1, ad_utility::makeUnlimitedAllocator<Id>()});
  IdTable expected5{1, ad_utility::makeUnlimitedAllocator<Id>()};
  performJoin(std::move(leftTables), std::move(rightTables), expected5, false);

  leftTables.push_back(makeIdTableFromVector({{I(0)}}));
  leftTables.push_back(makeIdTableFromVector({{I(1)}}));
  rightTables.push_back(makeIdTableFromVector({{I(1)}}));
  rightTables.push_back(makeIdTableFromVector({{I(2)}}));
  auto expected6 = makeIdTableFromVector({{I(1)}});
  performJoin(std::move(leftTables), std::move(rightTables), expected6, false);

  leftTables.push_back(makeIdTableFromVector({{U}}));
  leftTables.push_back(makeIdTableFromVector({{I(2)}}));
  rightTables.push_back(createIdTableOfSizeWithValue(CHUNK_SIZE, I(1)));
  auto expected7 = createIdTableOfSizeWithValue(CHUNK_SIZE, I(1));
  performJoin(std::move(leftTables), std::move(rightTables), expected7, false);

  leftTables.push_back(makeIdTableFromVector({{U}}));
  leftTables.push_back(makeIdTableFromVector({{I(1)}}));
  rightTables.push_back(makeIdTableFromVector({{I(2)}}));
  rightTables.push_back(makeIdTableFromVector({{I(2)}}));
  auto expected8 = createIdTableOfSizeWithValue(2, I(2));
  performJoin(std::move(leftTables), std::move(rightTables), expected8, false);
}

// _____________________________________________________________________________
TEST_P(JoinTestParametrized,
       joinLazyAndNonLazyOperationWithAndWithoutUndefValues) {
  auto keepJoinCol = GetParam();
  auto performJoin = [keepJoinCol](IdTable leftTable,
                                   std::vector<IdTable> rightTables,
                                   const IdTable& expectedIn,
                                   bool expectPossiblyUndefinedResult,
                                   ad_utility::source_location loc =
                                       AD_CURRENT_SOURCE_LOC()) {
    auto l = generateLocationTrace(loc);
    IdTable expected = expectedIn.clone();
    auto qec = ad_utility::testing::getQec();
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);
    auto leftTree =
        ad_utility::makeExecutionTree<ValuesForTestingNoKnownEmptyResult>(
            qec, std::move(leftTable), Vars{Variable{"?s"}}, false,
            std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt, true);
    auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(rightTables), Vars{Variable{"?s"}}, false,
        std::vector<ColumnIndex>{0});
    auto expectedVariables = makeVariableToColumnMap(
        {{Variable{"?s"}, expectPossiblyUndefinedResult
                              ? makePossiblyUndefinedColumn(0)
                              : makeAlwaysDefinedColumn(0)}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array<ColumnIndex, 0>{});
    }
    auto expectedColumns = makeExpectedColumns(expectedVariables, expected);
    auto join = Join{qec, leftTree, rightTree, 0, 0, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, true);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, false);

    auto joinSwitched = Join{qec, rightTree, leftTree, 0, 0, keepJoinCol};
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(joinSwitched, expectedColumns, true);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(joinSwitched, expectedColumns, false);
  };
  auto U = Id::makeUndefined();
  std::vector<IdTable> rightTables;
  rightTables.push_back(makeIdTableFromVector({{U}}));
  auto expected1 = makeIdTableFromVector({{U}});
  performJoin(makeIdTableFromVector({{U}}), std::move(rightTables), expected1,
              true);

  rightTables.push_back(makeIdTableFromVector({{U}}));
  auto expected2 = makeIdTableFromVector({{U}, {I(0)}});
  performJoin(makeIdTableFromVector({{U}, {I(0)}}), std::move(rightTables),
              expected2, true);

  rightTables.push_back(makeIdTableFromVector({{I(0)}}));
  auto expected3 = makeIdTableFromVector({{I(0)}, {I(0)}});
  performJoin(makeIdTableFromVector({{U}, {I(0)}, {I(1)}}),
              std::move(rightTables), expected3, false);

  rightTables.push_back(makeIdTableFromVector({{U}, {I(0)}}));
  auto expected4 = makeIdTableFromVector({{I(0)}, {I(0)}, {I(1)}});
  performJoin(makeIdTableFromVector({{I(0)}, {I(1)}}), std::move(rightTables),
              expected4, false);

  rightTables.push_back(IdTable{1, ad_utility::makeUnlimitedAllocator<Id>()});
  IdTable expected5{1, ad_utility::makeUnlimitedAllocator<Id>()};
  performJoin(makeIdTableFromVector({{U}, {I(0)}, {I(1)}}),
              std::move(rightTables), expected5, false);

  rightTables.push_back(makeIdTableFromVector({{I(1)}}));
  rightTables.push_back(makeIdTableFromVector({{I(2)}}));
  auto expected6 = makeIdTableFromVector({{I(1)}});
  performJoin(makeIdTableFromVector({{I(0)}, {I(1)}}), std::move(rightTables),
              expected6, false);

  rightTables.push_back(makeIdTableFromVector({{U}}));
  rightTables.push_back(makeIdTableFromVector({{I(2)}}));
  auto expected7 = createIdTableOfSizeWithValue(CHUNK_SIZE, I(1));
  performJoin(createIdTableOfSizeWithValue(CHUNK_SIZE, I(1)),
              std::move(rightTables), expected7, false);
}

// _____________________________________________________________________________
TEST_P(JoinTestParametrized, errorInSeparateThreadIsPropagatedCorrectly) {
  auto keepJoinCol = GetParam();
  auto qec = ad_utility::testing::getQec();
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);
  auto leftTree =
      ad_utility::makeExecutionTree<AlwaysFailOperation>(qec, Variable{"?s"});
  auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{I(1)}}), Vars{Variable{"?s"}}, false,
      std::vector<ColumnIndex>{0});
  Join join{qec, leftTree, rightTree, 0, 0, keepJoinCol};

  auto result = join.getResult(false, ComputationMode::LAZY_IF_SUPPORTED);
  ASSERT_FALSE(result->isFullyMaterialized());

  auto idTables = result->idTables();
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(idTables.begin(),
                                        testing::StrEq("AlwaysFailOperation"),
                                        std::runtime_error);
}

// _____________________________________________________________________________
TEST_P(JoinTestParametrized, verifyColumnPermutationsAreAppliedCorrectly) {
  auto keepJoinCol = GetParam();
  auto qec =
      ad_utility::testing::getQec("<x> <p> <g>. <x2> <p> <h>. <x> <a> <i>.");
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);
  auto U = Id::makeUndefined();
  {
    auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{U, I(1), U}, {U, I(3), U}}),
        Vars{Variable{"?t"}, Variable{"?s"}, Variable{"?u"}}, false,
        std::vector<ColumnIndex>{1});
    auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{U, I(10), I(1)}, {U, U, I(2)}}),
        Vars{Variable{"?v"}, Variable{"?w"}, Variable{"?s"}}, false,
        std::vector<ColumnIndex>{2});
    auto expectedVariables = makeVariableToColumnMap(
        {{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
         {Variable{"?t"}, makePossiblyUndefinedColumn(1)},
         {Variable{"?u"}, makePossiblyUndefinedColumn(2)},
         {Variable{"?v"}, makePossiblyUndefinedColumn(3)},
         {Variable{"?w"}, makePossiblyUndefinedColumn(4)}});
    auto expected = makeIdTableFromVector({{I(1), U, U, U, I(10)}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array<ColumnIndex, 4>{1, 2, 3, 4});
    }
    auto expectedColumns = makeExpectedColumns(expectedVariables, expected);
    auto join = Join{qec, leftTree, rightTree, 1, 2, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, true, true);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, false);
  }
  {
    auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{I(1), I(2), U}}),
        Vars{Variable{"?p"}, Variable{"?q"}, Variable{"?s"}}, false,
        std::vector<ColumnIndex>{2}, makeLocalVocab(), std::nullopt, true);
    auto fullScanPSO = ad_utility::makeExecutionTree<IndexScan>(
        qec, PSO, SparqlTripleSimple{Var{"?s"}, iri("<p>"), Var{"?o"}});
    auto expectedVariables =
        makeVariableToColumnMap({{Variable{"?s"}, makeAlwaysDefinedColumn(0)},
                                 {Variable{"?p"}, makeAlwaysDefinedColumn(1)},
                                 {Variable{"?q"}, makeAlwaysDefinedColumn(2)},
                                 {Variable{"?o"}, makeAlwaysDefinedColumn(3)}});
    auto id = ad_utility::testing::makeGetId(qec->getIndex());
    auto expected =
        makeIdTableFromVector({{id("<x>"), I(1), I(2), id("<g>")},
                               {id("<x2>"), I(1), I(2), id("<h>")}});
    if (!keepJoinCol) {
      removeJoinColFromVarColMap(Variable{"?s"}, expectedVariables);
      expected.setColumnSubset(std::array<ColumnIndex, 3>{
          1,
          2,
          3,
      });
    }
    auto expectedColumns = makeExpectedColumns(expectedVariables, expected);
    auto join = Join{qec, leftTree, fullScanPSO, 2, 0, keepJoinCol};
    EXPECT_EQ(join.getDescriptor(), "Join on ?s");

    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, true, true);
    qec->getQueryTreeCache().clearAll();
    testJoinOperation(join, expectedColumns, false);
  }
}

// _____________________________________________________________________________
TEST(JoinTest, clone) {
  auto qec = ad_utility::testing::getQec();
  auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{I(1), I(1), I(1)}}),
      Vars{Variable{"?t"}, Variable{"?s"}, Variable{"?u"}}, false,
      std::vector<ColumnIndex>{1});
  auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{I(1), I(1), I(1)}}),
      Vars{Variable{"?v"}, Variable{"?w"}, Variable{"?s"}}, false,
      std::vector<ColumnIndex>{2});
  Join join{qec, leftTree, rightTree, 1, 2};

  auto clone = join.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(join, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), join.getDescriptor());
}

// _____________________________________________________________________________
// A `BIND` must not be pushed down into a child that already has a column for
// the target variable, even if that child has all the variables the `BIND`
// expression needs.
TEST(JoinTest, makeTreeWithBindColumnSkipsChildThatAlreadyHasTheTarget) {
  auto qec = ad_utility::testing::getQec();
  auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{I(1), I(1), I(1)}}),
      Vars{Variable{"?s"}, Variable{"?o"}, Variable{"?bind"}}, false,
      std::vector<ColumnIndex>{0});
  // The right tree doesn't contain `?o`, so the `BIND` can't be pushed down
  // into it either.
  auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{I(1)}}), Vars{Variable{"?s"}}, false,
      std::vector<ColumnIndex>{0});
  auto join = ad_utility::makeExecutionTree<Join>(qec, std::move(leftTree),
                                                  std::move(rightTree), 0, 0);

  parsedQuery::Bind bind{
      sparqlExpression::SparqlExpressionPimpl::makeVariableExpression(
          Variable{"?o"}),
      Variable{"?bind"}};
  EXPECT_FALSE(
      join->getRootOperation()->makeTreeWithBindColumn(bind).has_value());
}

// _____________________________________________________________________________
TEST_P(JoinTestParametrized, columnContainsOnlyKnowledgeGraphNodes) {
  auto keepJoinCol = GetParam();
  using ad_utility::triple_component::Iri;
  auto* qec = ad_utility::testing::getQec();
  // Not in graph no undef
  auto values1 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?c"}});
  auto values2 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?b"}});
  // Not in graph, potentially undef
  auto values3 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{Id::makeUndefined(), Id::makeUndefined()}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?c"}});
  auto values4 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{Id::makeUndefined(), Id::makeUndefined()}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?b"}});
  // In graph, no undef
  auto index1 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                         Variable{"?c"}});
  auto index2 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                         Variable{"?b"}});
  // In graph, potential undef
  auto index3 = ad_utility::makeExecutionTree<NeutralOptional>(
      qec, ad_utility::makeExecutionTree<IndexScan>(
               qec, Permutation::PSO,
               SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                                  Variable{"?c"}}));
  auto index4 = ad_utility::makeExecutionTree<NeutralOptional>(
      qec, ad_utility::makeExecutionTree<IndexScan>(
               qec, Permutation::PSO,
               SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                                  Variable{"?b"}}));

  auto testWithTrees = [qec, keepJoinCol](
                           std::shared_ptr<QueryExecutionTree> left,
                           std::shared_ptr<QueryExecutionTree> right, bool a,
                           bool b, bool c,
                           ad_utility::source_location location =
                               AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);

    Join join{qec, std::move(left), std::move(right), 0, 0, keepJoinCol, false};
    if (keepJoinCol) {
      EXPECT_EQ(join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?a"}), a);
    } else {
      EXPECT_THROW(join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?a"}),
                   ad_utility::Exception);
    }
    EXPECT_EQ(join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?b"}), b);
    EXPECT_EQ(join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?c"}), c);
    EXPECT_THROW(
        join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?notExisting"}),
        ad_utility::Exception);
  };

  testWithTrees(index3, index4, false, false, false);
  testWithTrees(index3, index2, true, true, false);
  testWithTrees(index3, values4, false, false, false);
  testWithTrees(index3, values2, false, false, false);
  testWithTrees(index1, index4, true, false, true);
  testWithTrees(index1, index2, true, true, true);
  testWithTrees(index1, values4, true, false, true);
  testWithTrees(index1, values2, true, false, true);
  testWithTrees(values4, index3, false, false, false);
  testWithTrees(values4, index1, true, false, true);
  testWithTrees(values4, values3, false, false, false);
  testWithTrees(values4, values1, false, false, false);
  testWithTrees(values2, index3, false, false, false);
  testWithTrees(values2, index1, true, false, true);
  testWithTrees(values2, values3, false, false, false);
  testWithTrees(values2, values1, false, false, false);
}

// _____________________________________________________________________________
TEST_P(JoinTestParametrized, columnContainsOnlyActiveGraphs) {
  auto keepJoinCol = GetParam();
  using ad_utility::triple_component::Iri;
  auto* qec = ad_utility::testing::getQec();

  auto values1 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?b"}});
  auto values2 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?g"}, Variable{"?b"}});
  auto scan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{
          Variable{"?a"},
          Iri::fromIriref("<b>"),
          Variable{"?c"},
          {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, Variable{"?g"}}}});

  auto testWithTrees = [qec, keepJoinCol](
                           std::shared_ptr<QueryExecutionTree> left,
                           std::shared_ptr<QueryExecutionTree> right,
                           const Variable& joinVar, bool a = false,
                           bool b = false, bool c = false, bool g = true,
                           ad_utility::source_location location =
                               AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);
    auto leftJoinCol = left->getVariableColumn(joinVar);
    auto rightJoinCol = right->getVariableColumn(joinVar);

    Join join{qec,         std::move(left), std::move(right),
              leftJoinCol, rightJoinCol,    keepJoinCol,
              false};
    auto check = [&](const Variable& var, bool expected) {
      SCOPED_TRACE(var.name());
      if (!keepJoinCol && var == joinVar) {
        EXPECT_THROW(join.columnContainsOnlyActiveGraphs(var),
                     ad_utility::Exception);
      } else {
        EXPECT_EQ(join.columnContainsOnlyActiveGraphs(var), expected);
      }
    };
    // Only the graph column of the scan is guaranteed to contain active graphs.
    check(Variable{"?a"}, a);
    check(Variable{"?b"}, b);
    check(Variable{"?c"}, c);
    check(Variable{"?g"}, g);
    EXPECT_THROW(join.columnContainsOnlyActiveGraphs(Variable{"?notExisting"}),
                 ad_utility::Exception);
  };

  // Join on `?a`, which neither side guarantees (subject of the scan, plain
  // values). `?g` only occurs in the scan and stays defined in an inner join,
  // so the default rule applies and inherits the guarantee of the scan.
  testWithTrees(scan, values1, Variable{"?a"});

  // The same with the scan on the right side: for a non-join column, it
  // doesn't matter from which child it comes.
  testWithTrees(values1, scan, Variable{"?a"});

  // Join on `?g`, where only the scan on the right side guarantees it. That is
  // enough, because the join only keeps values that occur on both sides
  // (unlike for `OptionalJoin`, where the left rows without a match remain).
  testWithTrees(values2, scan, Variable{"?g"});

  // The same with the scan on the left side, so both operands of `L || R` are
  // covered.
  testWithTrees(scan, values2, Variable{"?g"});
}

// _____________________________________________________________________________
TEST(JoinTest, lazyJoinIndexScanDetails) {
  // Create a dataset with two predicates with ten triples each.
  std::string kg;
  for (size_t i = 0; i < 10; ++i) {
    kg += absl::StrCat("<s", i, "> <p1> <o", i, "> .\n");
    kg += absl::StrCat("<s", i, "> <p2> <o", i, "> .\n");
  }

  // Set a low materialization threshold, so that our index scans will be lazy.
  auto qec = ad_utility::testing::getQec(kg);
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(1);
  qec->getQueryTreeCache().clearAll();

  // Create a join of two index scans on the two predicates.
  using V = Variable;
  auto scan1 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{V{"?s"}, iri("<p1>"), V{"?o1"}});
  auto scan2 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{V{"?s"}, iri("<p2>"), V{"?o2"}});
  auto join =
      ad_utility::makeExecutionTree<Join>(qec, scan1, scan2, 0, 0, true);

  // Execute the join, which will consume the two index scans lazily.
  auto result = join->getResult();

  // Check that the join result has 10 rows as expected.
  ASSERT_TRUE(result->isFullyMaterialized());
  EXPECT_EQ(result->idTableView().size(), 10);

  // Get the detalis of the runtime info of both index scans.
  const auto& scan1Rti = scan1->getRootOperation()->getRuntimeInfoPointer();
  const auto& scan2Rti = scan2->getRootOperation()->getRuntimeInfoPointer();
  ASSERT_NE(scan1Rti, nullptr);
  ASSERT_NE(scan2Rti, nullptr);
  const auto& details1 = scan1Rti->details_;
  const auto& details2 = scan2Rti->details_;

  // Check the details of the first index scan.
  ASSERT_TRUE(details1.contains("num-blocks-all"));
  ASSERT_TRUE(details1.contains("num-blocks-read"));
  ASSERT_TRUE(details1.contains("num-elements-read"));
  EXPECT_EQ(details1["num-blocks-all"].get<size_t>(), 5);
  EXPECT_EQ(details1["num-blocks-read"].get<size_t>(), 5);
  EXPECT_EQ(details1["num-elements-read"].get<size_t>(), 10);

  // Check the details of the second index scan.
  ASSERT_TRUE(details2.contains("num-blocks-all"));
  ASSERT_TRUE(details2.contains("num-blocks-read"));
  ASSERT_TRUE(details2.contains("num-elements-read"));
  EXPECT_EQ(details2["num-blocks-all"].get<size_t>(), 5);
  EXPECT_EQ(details2["num-blocks-read"].get<size_t>(), 5);
  EXPECT_EQ(details2["num-elements-read"].get<size_t>(), 10);
}

// Test that the cost estimate of a join charges an index scan child that is
// read lazily at most one block per row of a small sibling (the join reads only
// the blocks that contain a value of the sibling), and its full cost otherwise.
TEST(JoinTest, costEstimateOfJoinWithIndexScan) {
  // Ten triples with the predicate `<p>`, two rows per block in the test index.
  std::string kg;
  for (size_t i = 0; i < 10; ++i) {
    kg += absl::StrCat("<s", i, "> <p> <o", i, "> .\n");
  }
  auto qec = ad_utility::testing::getQec(kg);
  // A sibling with one row is small, the scan with ten rows is not.
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(2);
  const size_t rowsPerBlock = qec->getIndex().rowsPerBlock();
  using V = Variable;
  auto makeScan = [qec]() {
    return ad_utility::makeExecutionTree<IndexScan>(
        qec, Permutation::PSO,
        SparqlTripleSimple{V{"?s"}, iri("<p>"), V{"?o"}});
  };
  auto scan = makeScan();
  ASSERT_EQ(scan->getSizeEstimate(), 10u);

  // Check the cost of a join of the given `sibling` and `scanTree` against the
  // formula of `JoinImpl::getCostEstimate`, where the join reads `scanRead`
  // rows of the scan and charges `scanCost` for it as a subtree.
  // NOTE: The join sorts the `sibling` (a `Values`), so the sibling that the
  // formula sees is the join's first child.
  auto expectCost = [&](std::shared_ptr<QueryExecutionTree> sibling,
                        std::shared_ptr<QueryExecutionTree> scanTree,
                        size_t scanRead, size_t scanCost,
                        ad_utility::source_location l =
                            AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    Join join{qec, sibling, scanTree, 0, 0};
    auto children = join.getChildren();
    ASSERT_EQ(children.size(), 2u);
    ASSERT_NE(std::dynamic_pointer_cast<IndexScan>(
                  children.at(1)->getRootOperation()),
              nullptr);
    auto& sorted = *children.at(0);
    EXPECT_EQ(join.getCostEstimate(), join.getSizeEstimate() +
                                          sorted.getSizeEstimate() + scanRead +
                                          sorted.getCostEstimate() + scanCost);
    bool isOverwritten = scanCost < scanTree->getCostEstimate();
    EXPECT_THAT(join.getCostEstimatesChargedForChildren(),
                ::testing::ElementsAre(sorted.getCostEstimate(), scanCost));

    // The runtime information shows the cost that the join charges for the
    // scan, so the operation cost of the join is what it adds itself.
    join.createRuntimeInfoFromEstimates(join.getRuntimeInfoPointer());
    const auto& info = join.runtimeInfo();
    ASSERT_EQ(info.children_.size(), 2u);
    const auto& scanInfo = *info.children_.at(1);
    EXPECT_EQ(scanInfo.costEstimate_, scanCost);
    EXPECT_EQ(info.getOperationCostEstimate(),
              join.getSizeEstimate() + sorted.getSizeEstimate() + scanRead);
    // The standalone cost is shown only if it differs (the `scanTree` is
    // reused, so a stale detail of a previous call must be gone).
    if (isOverwritten) {
      EXPECT_EQ(scanInfo.details_.at("standalone-cost-estimate"),
                scanTree->getCostEstimate());
    } else {
      EXPECT_FALSE(scanInfo.details_.contains("standalone-cost-estimate"));
    }
  };

  // One row on the other side: the scan is charged one block (two rows), not
  // its ten rows.
  ASSERT_LT(rowsPerBlock, 10u);
  auto one = makeValuesForSingleVariable(qec, "?s", {iri("<s3>")});
  expectCost(one, scan, rowsPerBlock, rowsPerBlock);

  // Ten rows on the other side: the sibling is not small, so it is not
  // materialized, and the scan is charged its size.
  std::vector<TripleComponent> ten;
  for (size_t i = 0; i < 10; ++i) {
    ten.push_back(iri(absl::StrCat("<s", i, ">")));
  }
  auto many = makeValuesForSingleVariable(qec, "?s", ten);
  expectCost(many, scan, 10, 10);

  // A small sibling with more rows than the scan has blocks: the bound would
  // exceed the scan, so the scan is charged its size.
  {
    auto cleanupLarger = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(10);
    size_t numSiblingRows = ad_utility::ceilDiv(10, rowsPerBlock) + 1;
    ASSERT_LT(numSiblingRows, 10u);
    auto moreThanBlocks = makeValuesForSingleVariable(
        qec, "?s", std::vector(ten.begin(), ten.begin() + numSiblingRows));
    expectCost(moreThanBlocks, scan, 10, 10);
  }

  // A sibling with UNDEF in the join column: the scan reads all blocks.
  auto undef =
      makeValuesForSingleVariable(qec, "?s", {TripleComponent::UNDEF{}});
  expectCost(undef, scan, 10, 10);

  // A scan with a LIMIT and OFFSET reads all blocks. Its size is the limit,
  // its own cost includes the offset.
  auto scanWithLimit = makeScan();
  scanWithLimit->applyLimitOffset({3, 2}, false);
  ASSERT_EQ(scanWithLimit->getSizeEstimate(), 3u);
  ASSERT_EQ(scanWithLimit->getCostEstimate(), 5u);
  expectCost(one, scanWithLimit, 3, 5);

  // A scan that is small itself is materialized and charged its size.
  {
    auto cleanupLarge = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(1'000'000);
    expectCost(one, scan, 10, 10);
  }

  // A small scan as the sibling (one row, because the object is fixed): the
  // join materializes it, so the other scan is charged one block, like for the
  // `Values` above. The small scan is charged its one row.
  auto smallScan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::POS,
      SparqlTripleSimple{V{"?s"}, iri("<p>"), iri("<o3>")});
  ASSERT_EQ(smallScan->getSizeEstimate(), 1u);
  Join scanAndSmallScan{qec, smallScan, scan, 0, 0};
  EXPECT_EQ(scanAndSmallScan.getCostEstimate(),
            scanAndSmallScan.getSizeEstimate() + 2 * (1 + rowsPerBlock));
  auto children = scanAndSmallScan.getChildren();
  auto chargedCosts = scanAndSmallScan.getCostEstimatesChargedForChildren();
  ASSERT_EQ(chargedCosts.size(), 2u);
  for (size_t i = 0; i < 2; ++i) {
    bool isSmall = children.at(i)->getSizeEstimate() == 1;
    EXPECT_EQ(chargedCosts.at(i), isSmall ? 1 : rowsPerBlock);
  }

  // Two scans that are both not small: no bound, both scans are charged their
  // size.
  auto scan2 = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO, SparqlTripleSimple{V{"?s"}, iri("<p>"), V{"?o2"}});
  Join twoScans{qec, scan2, scan, 0, 0};
  EXPECT_EQ(twoScans.getCostEstimate(), twoScans.getSizeEstimate() + 40);
  EXPECT_THAT(twoScans.getCostEstimatesChargedForChildren(),
              ::testing::ElementsAre(10, 10));

  // A cached scan with `zero-cost-estimate-for-cached-subtree` keeps its zero
  // cost, the bound does not raise it.
  [[maybe_unused]] auto scanResult = makeScan()->getResult();
  auto cleanupZero = setRuntimeParameterForTest<
      &RuntimeParameters::zeroCostEstimateForCachedSubtree_>(true);
  auto cachedScan = makeScan();
  ASSERT_EQ(cachedScan->getCostEstimate(), 0u);
  Join withCachedScan{qec, one, cachedScan, 0, 0};
  EXPECT_EQ(withCachedScan.getCostEstimatesChargedForChildren().at(1), 0u);
}

// _____________________________________________________________________________
INSTANTIATE_TEST_SUITE_P(JoinTestWithAndWithoutKeptJoinColumn,
                         JoinTestParametrized, ::testing::Values(true, false));

// Tests for joins on more than one join column.
namespace {
auto V = ad_utility::testing::VocabId;

using Tree = std::shared_ptr<QueryExecutionTree>;

// Create a `Join` of `left` and `right` on all their common variables.
Join joinOnCommonVariables(QueryExecutionContext* qec, Tree left, Tree right,
                           bool allowSwappingChildren = true) {
  auto joinColumns = QueryExecutionTree::getJoinColumns(*left, *right);
  return Join{qec,  std::move(left),      std::move(right), joinColumns,
              true, allowSwappingChildren};
}

// Join `left` and `right` on the `joinColumns` via `JoinImpl::join` and return
// the result.
IdTable computeJoin(
    const IdTable& left, const IdTable& right,
    const std::vector<std::array<ColumnIndex, 2>>& joinColumns) {
  auto* qec = ad_utility::testing::getQec();
  IdTable result(left.numColumns() + right.numColumns() - joinColumns.size(),
                 makeAllocator());
  // The `JoinImpl` is only needed for calling `join`, its children are
  // irrelevant.
  auto tree = idTableToExecutionTree(qec, left);
  JoinImpl{qec, tree, tree, QueryExecutionTree::getJoinColumns(*tree, *tree)}
      .join(left.asStaticView<0>(), right.asStaticView<0>(), joinColumns,
            &result);
  return result;
}
}  // namespace

// Test the join on two columns, for inputs with a static and with a dynamic
// number of columns.
TEST(JoinTest, multiColumnJoin) {
  using std::array;
  using std::vector;

  IdTable a = makeIdTableFromVector(
      {{4, 1, 2}, {2, 1, 3}, {1, 1, 4}, {2, 2, 1}, {1, 3, 1}});
  IdTable b =
      makeIdTableFromVector({{3, 3, 1}, {1, 8, 1}, {4, 2, 2}, {1, 1, 3}});
  vector<array<ColumnIndex, 2>> jcls;
  jcls.push_back(array<ColumnIndex, 2>{{1, 2}});
  jcls.push_back(array<ColumnIndex, 2>{{2, 1}});

  // Join a and b on the column pairs 1,2 and 2,1 (entries from columns 1 of
  // a have to equal those of column 2 of b and vice versa).
  IdTable res = computeJoin(a, b, jcls);

  auto expected = makeIdTableFromVector({{2, 1, 3, 3}, {1, 3, 1, 1}});
  ASSERT_EQ(expected, res);

  // Test the multi column join with variable sized data.
  IdTable va(6, makeAllocator());
  va.push_back({V(1), V(2), V(3), V(4), V(5), V(6)});
  va.push_back({V(1), V(2), V(3), V(7), V(5), V(6)});
  va.push_back({V(7), V(6), V(5), V(4), V(3), V(2)});

  IdTable vb(3, makeAllocator());
  vb.push_back({V(2), V(3), V(4)});
  vb.push_back({V(2), V(3), V(5)});
  vb.push_back({V(6), V(7), V(4)});

  jcls.clear();
  jcls.push_back({1, 0});
  jcls.push_back({2, 1});

  IdTable vres = computeJoin(va, vb, jcls);

  ASSERT_EQ(4u, vres.size());
  ASSERT_EQ(7u, vres.numColumns());

  IdTable wantedRes(7, makeAllocator());
  wantedRes.push_back({V(1), V(2), V(3), V(4), V(5), V(6), V(4)});
  wantedRes.push_back({V(1), V(2), V(3), V(4), V(5), V(6), V(5)});
  wantedRes.push_back({V(1), V(2), V(3), V(7), V(5), V(6), V(4)});
  wantedRes.push_back({V(1), V(2), V(3), V(7), V(5), V(6), V(5)});

  ASSERT_EQ(wantedRes[0], vres[0]);
  ASSERT_EQ(wantedRes[1], vres[1]);
  ASSERT_EQ(wantedRes[2], vres[2]);
  ASSERT_EQ(wantedRes[3], vres[3]);
}

// Test the join with UNDEF values in the join columns. An UNDEF value matches
// every value, and the join value of a result row is the one of the side that
// is not UNDEF. Such inputs take the generic path of `JoinImpl::join` (see
// `hasUndef` there), because the galloping join cannot handle UNDEF values.
TEST(JoinTest, multiColumnJoinUndefInJoinColumns) {
  constexpr auto U = Id::makeUndefined();
  std::vector<std::array<ColumnIndex, 2>> jcls;
  jcls.push_back(std::array<ColumnIndex, 2>{{0, 0}});
  jcls.push_back(std::array<ColumnIndex, 2>{{1, 1}});
  auto join = [&jcls](const IdTable& left, const IdTable& right) {
    return computeJoin(left, right, jcls);
  };

  // UNDEF only in a join column of the right input.
  {
    auto left = makeIdTableFromVector({{1, 10}, {2, 20}});
    auto right = makeIdTableFromVector({{U, 10, 100}, {2, 20, 200}});
    auto expected = makeIdTableFromVector({{1, 10, 100}, {2, 20, 200}});
    EXPECT_EQ(expected, join(left, right));
  }
  // UNDEF only in a join column of the left input.
  {
    auto left = makeIdTableFromVector({{U, 10}, {2, 20}});
    auto right = makeIdTableFromVector({{1, 10, 100}, {2, 20, 200}});
    auto expected = makeIdTableFromVector({{1, 10, 100}, {2, 20, 200}});
    EXPECT_EQ(expected, join(left, right));
  }
  // UNDEF in a join column of both inputs.
  {
    auto left = makeIdTableFromVector({{U, 10}, {2, 20}});
    auto right = makeIdTableFromVector({{1, 10, 100}, {2, U, 200}});
    auto expected =
        makeIdTableFromVector({{1, 10, 100}, {2, 10, 200}, {2, 20, 200}});
    EXPECT_EQ(expected, join(left, right));
  }
}

// Test the join on several columns when one of the inputs is empty.
TEST(JoinTest, multiColumnJoinEmptyInput) {
  std::vector<std::array<ColumnIndex, 2>> jcls{{0, 0}, {1, 1}};
  IdTable empty(2, makeAllocator());
  auto nonEmpty = makeIdTableFromVector({{1, 10, 100}, {2, 20, 200}});
  EXPECT_EQ(computeJoin(empty, nonEmpty, jcls), IdTable(3, makeAllocator()));
  EXPECT_EQ(computeJoin(nonEmpty, empty, jcls), IdTable(3, makeAllocator()));
}

// Test that a `Join` without join columns is rejected.
TEST(JoinTest, joinWithoutJoinColumnsThrows) {
  auto* qec = ad_utility::testing::getQec();
  auto tree = idTableToExecutionTree(qec, makeIdTableFromVector({{1}}));
  std::vector<std::array<ColumnIndex, 2>> noJoinColumns;
  EXPECT_ANY_THROW(Join(qec, tree, tree, noJoinColumns));
}

// Test the join when one input is much smaller than the other, s.t. the
// galloping join is used (see `GALLOP_THRESHOLD`), once with the smaller input
// on the left and once with the smaller input on the right. Also test that an
// UNDEF value in the smaller input still matches every value of the larger
// input, and the join on three columns.
TEST(JoinTest, multiColumnJoinGalloping) {
  constexpr auto U = Id::makeUndefined();
  std::vector<std::array<ColumnIndex, 2>> jcls{{0, 0}, {1, 1}};

  // Each pair `(k, k + 1)` with `k` in `[0, 2500)` occurs twice in `large`.
  VectorTable largeInput;
  for (int64_t i = 0; i < 5000; ++i) {
    largeInput.push_back({i / 2, i / 2 + 1, i});
  }
  auto large = makeIdTableFromVector(largeInput);
  // The second row matches `large` only in the first join column, and the last
  // row is larger than all rows of `large`.
  auto small = makeIdTableFromVector(
      {{3, 4, 10}, {500, 0, 12}, {500, 501, 11}, {2500, 2501, 13}});
  ASSERT_GT(large.size() / small.size(), GALLOP_THRESHOLD);

  // The smaller input on the left.
  EXPECT_EQ(computeJoin(small, large, jcls),
            makeIdTableFromVector({{3, 4, 10, 6},
                                   {3, 4, 10, 7},
                                   {500, 501, 11, 1000},
                                   {500, 501, 11, 1001}}));
  // The smaller input on the right.
  EXPECT_EQ(computeJoin(large, small, jcls),
            makeIdTableFromVector({{3, 4, 6, 10},
                                   {3, 4, 7, 10},
                                   {500, 501, 1000, 11},
                                   {500, 501, 1001, 11}}));

  // An UNDEF value in a join column of the smaller input must match every
  // value of `large` (the galloping join cannot handle UNDEF values, so the
  // generic join must be used despite the size ratio).
  auto smallUndef = makeIdTableFromVector({{U, 2500, 14}, {3, 4, 10}});
  EXPECT_EQ(computeJoin(smallUndef, large, jcls),
            makeIdTableFromVector({{3, 4, 10, 6},
                                   {3, 4, 10, 7},
                                   {2499, 2500, 14, 4998},
                                   {2499, 2500, 14, 4999}}));
  EXPECT_EQ(computeJoin(large, smallUndef, jcls),
            makeIdTableFromVector({{3, 4, 6, 10},
                                   {3, 4, 7, 10},
                                   {2499, 2500, 4998, 14},
                                   {2499, 2500, 4999, 14}}));

  // Three join columns, where the second row of the smaller input matches
  // `large` in the first two join columns but not in the third.
  std::vector<std::array<ColumnIndex, 2>> jcls3{{0, 0}, {1, 1}, {2, 2}};
  auto small3 = makeIdTableFromVector(
      {{3, 4, 6, 50}, {3, 4, 8, 51}, {500, 501, 1001, 52}});
  EXPECT_EQ(computeJoin(small3, large, jcls3),
            makeIdTableFromVector({{3, 4, 6, 50}, {500, 501, 1001, 52}}));
  EXPECT_EQ(computeJoin(large, small3, jcls3),
            makeIdTableFromVector({{3, 4, 6, 50}, {500, 501, 1001, 52}}));
}

// Test that the clone of a join on several columns is a deep copy with the
// same descriptor (up to the order of the join variables).
TEST(JoinTest, multiColumnJoinClone) {
  auto* qec = ad_utility::testing::getQec();
  IdTable a = makeIdTableFromVector({{4, 1, 2}});
  Join join = joinOnCommonVariables(qec, idTableToExecutionTree(qec, a),
                                    idTableToExecutionTree(qec, a));

  auto clone = join.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(join, IsDeepCopy(*clone));

  std::string_view prefix = "Join on ";
  EXPECT_THAT(join.getDescriptor(), ::testing::StartsWith(prefix));
  EXPECT_THAT(clone->getDescriptor(), ::testing::StartsWith(prefix));
  // Order of join columns is not deterministic.
  auto getVars = [prefix](std::string_view string) {
    string.remove_prefix(prefix.length());
    std::vector<std::string> vars;
    for (const auto& split : absl::StrSplit(string, ' ', absl::SkipEmpty())) {
      vars.emplace_back(split);
    }
    ql::ranges::sort(vars);
    return vars;
  };
  EXPECT_EQ(getVars(clone->getDescriptor()), getVars(join.getDescriptor()));
}

// Test `columnContainsOnlyKnowledgeGraphNodes` for a join on the two columns
// `?a` and `?c`. A join column contains only nodes of the knowledge graph if
// that holds for the respective column of at least one of the children.
TEST(JoinTest, multiColumnJoinColumnContainsOnlyKnowledgeGraphNodes) {
  using ad_utility::triple_component::Iri;
  auto* qec = ad_utility::testing::getQec();
  std::vector<std::optional<Variable>> variables{Variable{"?a"},
                                                 Variable{"?c"}};

  // Two inputs that are not from the knowledge graph, one without and one
  // with UNDEF values.
  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}), variables);
  auto valuesWithUndef = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{Id::makeUndefined(), Id::makeUndefined()}}),
      variables);

  // An index scan, and the same index scan with possible UNDEF values.
  auto scan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{Variable{"?a"}, Iri::fromIriref("<b>"),
                         Variable{"?c"}});
  auto optionalScan =
      ad_utility::makeExecutionTree<NeutralOptional>(qec, scan->clone());

  // Both join columns contain only nodes of the knowledge graph if and only
  // if one of the children is the index scan without UNDEF values.
  std::vector<Tree> trees{values, valuesWithUndef, scan, optionalScan};
  for (const Tree& left : trees) {
    for (const Tree& right : trees) {
      Join join = joinOnCommonVariables(qec, left, right, false);
      ASSERT_EQ(join.getJoinColumns().size(), 2);
      bool expected = left == scan || right == scan;
      EXPECT_EQ(join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?a"}),
                expected);
      EXPECT_EQ(join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?c"}),
                expected);
      EXPECT_THROW(
          join.columnContainsOnlyKnowledgeGraphNodes(Variable{"?notExisting"}),
          ad_utility::Exception);
    }
  }
}

// _____________________________________________________________________________
TEST(JoinTest, multiColumnJoinColumnContainsOnlyActiveGraphs) {
  using ad_utility::triple_component::Iri;
  auto* qec = ad_utility::testing::getQec();
  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?g"}});
  auto scan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{
          Variable{"?a"},
          Iri::fromIriref("<b>"),
          Variable{"?c"},
          {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, Variable{"?g"}}}});

  // `?g` is a join column and the scan guarantees it, so only real graphs
  // survive the join. `?a` is a join column too, but neither side guarantees
  // it, and `?c` (only in the scan) is an object column.
  Join join1 = joinOnCommonVariables(qec, scan, values, false);
  ASSERT_EQ(join1.getJoinColumns().size(), 2);
  EXPECT_FALSE(join1.columnContainsOnlyActiveGraphs(Variable{"?a"}));
  EXPECT_FALSE(join1.columnContainsOnlyActiveGraphs(Variable{"?c"}));
  EXPECT_TRUE(join1.columnContainsOnlyActiveGraphs(Variable{"?g"}));
  EXPECT_THROW(join1.columnContainsOnlyActiveGraphs(Variable{"?notExisting"}),
               ad_utility::Exception);

  // The join is symmetric: a guaranteed graph column on the right side is
  // enough as well (unlike for `OptionalJoin`).
  Join join2 = joinOnCommonVariables(qec, values, scan, false);
  ASSERT_EQ(join2.getJoinColumns().size(), 2);
  EXPECT_TRUE(join2.columnContainsOnlyActiveGraphs(Variable{"?g"}));
  EXPECT_FALSE(join2.columnContainsOnlyActiveGraphs(Variable{"?a"}));

  // `?g` only occurs in the scan; the inner join keeps it defined, so the
  // default rule applies.
  auto valuesAC = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{0, 1}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}, Variable{"?c"}});
  Join join3 = joinOnCommonVariables(qec, valuesAC, scan, false);
  ASSERT_EQ(join3.getJoinColumns().size(), 2);
  EXPECT_TRUE(join3.columnContainsOnlyActiveGraphs(Variable{"?g"}));
}

// Test that `makeTreeWithStrippedColumns` strips the subtrees to the requested
// variables plus the variables that the left and right subtree have in common
// and adds a `StripColumns` for the join variables that the parent did not
// request.
TEST(JoinTest, multiColumnJoinMakeTreeWithStrippedColumns) {
  using ::column_stripping_test_helpers::isStrippedColumns;
  using ::testing::Key;
  using ::testing::UnorderedElementsAre;
  using V = Variable;
  auto qec = ad_utility::testing::getQec();
  auto makeValuesForTesting = [qec](const VectorTable& content,
                                    std::vector<std::optional<V>> variables) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector(content, &Id::makeFromInt), variables);
  };
  // The left subtree with the variables `?a`, `?b` and `?c`.
  auto leftSubtree =
      makeValuesForTesting({{1, 2, 3}, {1, 2, 5}, {10, 20, 3}, {1, 6, 3}},
                           {V{"?a"}, V{"?b"}, V{"?c"}});
  // The right subtree with the variables `?d`, `?a` and `?b`.
  auto rightSubtree =
      makeValuesForTesting({{4, 1, 2}, {5, 10, 20}, {4, 4, 5}, {4, 6, 5}},
                           {V{"?d"}, V{"?a"}, V{"?b"}});
  // A right subtree whose join values match no row of `leftSubtree`.
  auto alternativeSubtree =
      makeValuesForTesting({{4, 8, 2}, {5, 11, 20}, {4, 4, 5}, {4, 6, 5}},
                           {V{"?d"}, V{"?a"}, V{"?b"}});
  auto strip = [&](std::set<V> requestedVariables,
                   std::shared_ptr<QueryExecutionTree> rSubtree) {
    Join join = joinOnCommonVariables(qec, leftSubtree, rSubtree);
    // `makeTreeWithStrippedColumns` is only public in the base class.
    const Operation& operation = join;
    auto tree = operation.makeTreeWithStrippedColumns(requestedVariables);
    AD_CONTRACT_CHECK(tree.has_value() && tree.value() != nullptr);
    return std::move(tree).value();
  };

  // `?a`, `?b` and `?c` requested: `?d` is stripped.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?c"}}, rightSubtree);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<Join>({V{"?a"}, V{"?b"}, V{"?c"}},
                                        matchesIdTableFromVector(
                                            {{1, 2, 3}, {1, 2, 5}, {10, 20, 3}},
                                            &Id::makeFromInt)));
  }

  // `?a`, `?b`, `?c` and `?d` requested: nothing is stripped.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}}, rightSubtree);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<Join>(
                    {V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}},
                    matchesIdTableFromVector(
                        {{1, 2, 3, 4}, {1, 2, 5, 4}, {10, 20, 3, 5}},
                        &Id::makeFromInt)));
  }

  // A requested variable that neither subtree has is ignored.
  {
    auto tree =
        strip({V{"?a"}, V{"?b"}, V{"?d"}, V{"?notIncluded"}}, rightSubtree);
    EXPECT_THAT(tree->getVariableColumns(),
                UnorderedElementsAre(Key(V{"?a"}), Key(V{"?b"}), Key(V{"?d"})));
  }

  // `?a` and `?c` requested: the `Join` keeps `?a`, `?b` and `?c`,
  // a `StripColumns` on top removes `?b`.
  {
    auto tree = strip({V{"?a"}, V{"?c"}}, rightSubtree);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?a"}, V{"?c"}},
                    matchesIdTableFromVector({{1, 3}, {1, 5}, {10, 3}},
                                             &Id::makeFromInt)));

    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                isStrippedColumns<Join>({V{"?a"}, V{"?b"}, V{"?c"}},
                                        matchesIdTableFromVector(
                                            {{1, 2, 3}, {1, 2, 5}, {10, 20, 3}},
                                            &Id::makeFromInt)));
  }

  // `?a`, `?b` and `?c` requested, but no rows match: empty result is
  // returned.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?c"}}, alternativeSubtree);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<Join>({V{"?a"}, V{"?b"}, V{"?c"}},
                                        matchesIdTableFromVector({})));
  }
}
