//  Copyright 2024 - 2025, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: @Jonathan24680
//  Author: Christoph Ullinger <ullingec@cs.uni-freiburg.de>

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <s2/s2earth.h>
#include <s2/s2point.h>

#include <cmath>
#include <cstdlib>
#include <fstream>
#include <limits>
#include <memory>
#include <regex>
#include <sstream>

#include "../printers/PayloadVariablePrinters.h"
#include "../printers/VariablePrinters.h"
#include "../printers/VariableToColumnMapPrinters.h"
#include "../util/ColumnStrippingTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/VariableToColumnMapTestHelpers.h"
#include "./SpatialJoinTestHelpers.h"
#include "./ValuesForTesting.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/QueryExecutionContext.h"
#include "engine/QueryExecutionTree.h"
#include "engine/QueryPlanner.h"
#include "engine/SpatialJoinConfig.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/SpatialJoin.h"
#include "engine/operation/StripColumns.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/ExportIds.h"
#include "index/LocalVocabEntry.h"
#include "parser/PayloadVariables.h"
#include "parser/SparqlParser.h"
#include "rdfTypes/GeoSparqlHelpers.h"
#include "rdfTypes/Variable.h"

using ad_utility::testing::makeLocalVocab;

namespace {  // anonymous namespace to avoid linker problems

using namespace ad_utility::testing;
using namespace SpatialJoinTestHelpers;

namespace childrenTesting {

void testAddChild(bool addLeftChildFirst) {
  auto checkVariable = [](SpatialJoin* spatialJoin, bool checkLeftVariable) {
    if (checkLeftVariable) {
      std::shared_ptr<Operation> op =
          spatialJoin->onlyForTestingGetLeftChild()->getRootOperation();
      IndexScan* scan = static_cast<IndexScan*>(op.get());
      ASSERT_EQ(scan->subject().getVariable().name(), "?obj1");
      ASSERT_EQ(scan->object().getVariable().name(), "?point1");
    } else {
      std::shared_ptr<Operation> op =
          spatialJoin->onlyForTestingGetRightChild()->getRootOperation();
      IndexScan* scan = static_cast<IndexScan*>(op.get());
      ASSERT_EQ(scan->subject().getVariable().name(), "?obj2");
      ASSERT_EQ(scan->object().getVariable().name(), "?point2");
    }
  };

  auto qec = buildTestQEC();
  auto numTriples = qec->getIndex().numTriples().normal;
  ASSERT_EQ(numTriples, 15);
  // ====================== build inputs ===================================
  TripleComponent point1{Variable{"?point1"}};
  TripleComponent point2{Variable{"?point2"}};
  auto leftChild =
      buildIndexScan(qec, {"?obj1", std::string{"<asWKT>"}, "?point1"});
  auto rightChild =
      buildIndexScan(qec, {"?obj2", std::string{"<asWKT>"}, "?point2"});

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec,
          SpatialJoinConfiguration{MaxDistanceConfig{1000},
                                   point1.getVariable(), point2.getVariable()},
          std::nullopt, std::nullopt);

  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());

  auto firstChild = addLeftChildFirst ? leftChild : rightChild;
  auto secondChild = addLeftChildFirst ? rightChild : leftChild;
  Variable firstVariable =
      addLeftChildFirst ? point1.getVariable() : point2.getVariable();
  Variable secondVariable =
      addLeftChildFirst ? point2.getVariable() : point1.getVariable();
  std::string firstSubject = addLeftChildFirst ? "?obj1" : "?obj2";
  std::string secondSubject = addLeftChildFirst ? "?obj2" : "?obj1";
  std::string firstObject = addLeftChildFirst ? "?point1" : "?point2";
  std::string secondObject = addLeftChildFirst ? "?point2" : "?point1";

  ASSERT_EQ(spatialJoin->onlyForTestingGetLeftChild(), nullptr);
  ASSERT_EQ(spatialJoin->onlyForTestingGetRightChild(), nullptr);

  ASSERT_ANY_THROW(spatialJoin->addChild(firstChild, Variable{"?wrongVar"}));
  ASSERT_ANY_THROW(spatialJoin->addChild(secondChild, Variable{"?wrongVar"}));

  ASSERT_EQ(spatialJoin->onlyForTestingGetLeftChild(), nullptr);
  ASSERT_EQ(spatialJoin->onlyForTestingGetRightChild(), nullptr);

  auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
  spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());

  checkVariable(spatialJoin, addLeftChildFirst);

  auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
  spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

  checkVariable(spatialJoin, (!addLeftChildFirst));
}

TEST(SpatialJoin, addChild) {
  testAddChild(true);
  testAddChild(false);
}

TEST(SpatialJoin, isConstructed) {
  auto qec = buildTestQEC();
  auto numTriples = qec->getIndex().numTriples().normal;
  ASSERT_EQ(numTriples, 15);
  // ====================== build inputs ===================================
  TripleComponent point1{Variable{"?point1"}};
  TripleComponent point2{Variable{"?point2"}};
  auto leftChild =
      buildIndexScan(qec, {"?obj1", std::string{"<asWKT>"}, "?point1"});
  auto rightChild =
      buildIndexScan(qec, {"?obj2", std::string{"<asWKT>"}, "?point2"});

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec,
          SpatialJoinConfiguration{MaxDistanceConfig{1000},
                                   point1.getVariable(), point2.getVariable()},
          std::nullopt, std::nullopt);

  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());

  ASSERT_FALSE(spatialJoin->isConstructed());

  auto spJoin1 = spatialJoin->addChild(leftChild, point1.getVariable());
  spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());

  ASSERT_FALSE(spatialJoin->isConstructed());

  auto spJoin2 = spatialJoin->addChild(rightChild, point2.getVariable());
  spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

  ASSERT_TRUE(spatialJoin->isConstructed());
}

TEST(SpatialJoin, getChildren) {
  auto qec = buildTestQEC();
  auto numTriples = qec->getIndex().numTriples().normal;
  ASSERT_EQ(numTriples, 15);
  // ====================== build inputs ===================================
  TripleComponent point1{Variable{"?point1"}};
  TripleComponent point2{Variable{"?point2"}};
  auto leftChild =
      buildIndexScan(qec, {"?obj1", std::string{"<asWKT>"}, "?point1"});
  auto rightChild =
      buildIndexScan(qec, {"?obj2", std::string{"<asWKT>"}, "?point2"});

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec,
          SpatialJoinConfiguration{MaxDistanceConfig{1000},
                                   point1.getVariable(), point2.getVariable()},
          std::nullopt, std::nullopt);

  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());

  ASSERT_EQ(spatialJoin->getChildren().size(), 0);

  auto spJoin1 = spatialJoin->addChild(leftChild, point1.getVariable());
  spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());

  ASSERT_EQ(spatialJoin->getChildren().size(), 1);

  auto spJoin2 = spatialJoin->addChild(rightChild, point2.getVariable());
  spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

  ASSERT_EQ(spatialJoin->getChildren().size(), 2);

  auto assertScanVariables = [](IndexScan* scan1, IndexScan* scan2,
                                bool isSubjectNotObject, std::string varName1,
                                std::string varName2) {
    std::string value1 = scan1->subject().getVariable().name();
    std::string value2 = scan2->subject().getVariable().name();
    if (!isSubjectNotObject) {
      value1 = scan1->object().getVariable().name();
      value2 = scan2->object().getVariable().name();
    }
    ASSERT_TRUE(value1 == varName1 || value1 == varName2);
    ASSERT_TRUE(value2 == varName1 || value2 == varName2);
    ASSERT_TRUE(value1 != value2);
  };

  std::shared_ptr<Operation> op1 =
      spatialJoin->getChildren().at(0)->getRootOperation();
  IndexScan* scan1 = static_cast<IndexScan*>(op1.get());

  std::shared_ptr<Operation> op2 =
      spatialJoin->getChildren().at(1)->getRootOperation();
  IndexScan* scan2 = static_cast<IndexScan*>(op2.get());

  assertScanVariables(scan1, scan2, true, "?obj1", "?obj2");
  assertScanVariables(scan1, scan2, false, "?point1", "?point2");
}

}  // namespace childrenTesting

namespace variableColumnMapAndResultWidth {

// Represents from left to right: leftSideBigChild, rightSideBigChild,
// addLeftChildFirst, testVarToColMap
using VarColTestSuiteParam = std::tuple<bool, bool, bool, bool>;

// Internal testing shorthands
using V = Variable;
using VarToColVec = std::vector<std::pair<V, ColumnIndexAndTypeInfo>>;

// Helper function to create a spatial join from VALUEs
std::shared_ptr<SpatialJoin> makeSpatialJoinFromValues(
    QueryExecutionContext* qec, PayloadVariables pv = PayloadVariables::all(),
    SpatialJoinAlgorithm alg = SPATIAL_JOIN_DEFAULT_ALGORITHM) {
  EncodedIriManager encodedIriManager;
  const auto sharedHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  // also include some garbage input geometries
  auto pqLeft = SparqlParser::parseQuery(
      &encodedIriManager, makeAllocator(),
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#>\nSELECT ?a {VALUES "
      "(?a) {(\"POLYGON((8.529 47.375, 8.549 47.375, 8.549 47.395, 8.529 "
      "47.395, 8.529 47.375))\"^^geo:wktLiteral) (\"garbage\") (5) (<>)}}");
  auto pqRight = SparqlParser::parseQuery(
      &encodedIriManager, makeAllocator(),
      "PREFIX geo: <http://www.opengis.net/ont/geosparql#>\nSELECT ?b {VALUES "
      "(?b) {(\"POINT(8.542 47.385)\"^^geo:wktLiteral)}}");
  QueryPlanner qp{qec, sharedHandle};

  auto leftChild = qp.createExecutionTree(pqLeft);
  auto rightChild = qp.createExecutionTree(pqRight);

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec,
          SpatialJoinConfiguration{
              LibSpatialJoinConfig{SpatialJoinType::INTERSECTS}, Variable{"?a"},
              Variable{"?b"}, std::nullopt, pv, alg},
          std::nullopt, std::nullopt);
  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
  auto spJoin1 = spatialJoin->addChild(leftChild, Variable{"?a"});
  spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
  auto spJoin2 = spatialJoin->addChild(rightChild, Variable{"?b"});
  return spJoin2;
}

class SpatialJoinVarColParamTest
    : public ::testing::TestWithParam<VarColTestSuiteParam> {
 public:
  // Helper function to construct a child for testing
  std::shared_ptr<QueryExecutionTree> getChild(QueryExecutionContext* qec,
                                               bool getBigChild,
                                               std::string numberOfChild) {
    std::string obj = absl::StrCat("?obj", numberOfChild);
    std::string name = absl::StrCat("?name", numberOfChild);
    std::string geo = absl::StrCat("?geo", numberOfChild);
    std::string point = absl::StrCat("?point", numberOfChild);
    if (getBigChild) {
      return buildMediumChild(qec, {obj, std::string{"<name>"}, name},
                              {obj, std::string{"<hasGeometry>"}, geo},
                              {geo, std::string{"<asWKT>"}, point}, obj, geo);
    } else {
      return buildSmallChild(qec, {obj, std::string{"<hasGeometry>"}, geo},
                             {geo, std::string{"<asWKT>"}, point}, geo);
    }
  }

  // Helper function to construct a vector of the expected columns in the
  // example child generated by getChild
  std::vector<std::pair<std::string, std::string>> addExpectedColumns(
      std::vector<std::pair<std::string, std::string>> expectedColumns,
      bool bigChild, std::string numberOfChild) {
    std::string obj = absl::StrCat("?obj", numberOfChild);
    std::string name = absl::StrCat("?name", numberOfChild);
    std::string geo = absl::StrCat("?geo", numberOfChild);
    std::string point = absl::StrCat("?point", numberOfChild);
    expectedColumns.push_back({obj, "<node_"});
    expectedColumns.push_back({geo, "<geometry"});
    expectedColumns.push_back({point, "\"POINT("});
    if (bigChild) {
      expectedColumns.push_back({name, "\""});
    }
    return expectedColumns;
  };

  std::shared_ptr<SpatialJoin> makeSpatialJoin(
      QueryExecutionContext* qec, VarColTestSuiteParam parameters,
      bool addDist = true, PayloadVariables pv = PayloadVariables::all(),
      SpatialJoinAlgorithm alg = SPATIAL_JOIN_DEFAULT_ALGORITHM,
      SpatialJoinType joinType = SpatialJoinType::WITHIN_DIST) {
    auto [leftSideBigChild, rightSideBigChild, addLeftChildFirst,
          testVarToColMap] = parameters;
    auto leftChild = getChild(qec, leftSideBigChild, "1");
    auto rightChild = getChild(qec, rightSideBigChild, "2");

    std::optional<Variable> dist = std::nullopt;
    if (addDist) {
      dist = Variable{"?distOfTheTwoObjectsAddedInternally"};
    }
    // Generate a mock `SpatialJoinTask` for testing.
    SpatialJoinTask task = MaxDistanceConfig{0};
    if (alg == SpatialJoinAlgorithm::LIBSPATIALJOIN) {
      task = LibSpatialJoinConfig{joinType,
                                  joinType == SpatialJoinType::WITHIN_DIST
                                      ? std::optional<double>{0}
                                      : std::nullopt,
                                  std::nullopt};
    }
    SpatialJoinConfiguration config{
        task, Variable{"?point1"}, Variable{"?point2"}, dist, pv, alg};
    if (addDist) {
      config.distanceUnit_ = UnitOfMeasurement::KILOMETERS;
    }
    std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
        ad_utility::makeExecutionTree<SpatialJoin>(qec, std::move(config),
                                                   std::nullopt, std::nullopt);
    std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
    SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
    auto firstChild = addLeftChildFirst ? leftChild : rightChild;
    auto secondChild = addLeftChildFirst ? rightChild : leftChild;
    Variable firstVariable =
        addLeftChildFirst ? Variable{"?point1"} : Variable{"?point2"};
    Variable secondVariable =
        addLeftChildFirst ? Variable{"?point2"} : Variable{"?point1"};
    auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
    spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
    auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
    return spJoin2;
  }

  // only test one at a time. Then the gtest will fail on the test, which
  // failed, instead of failing for both getResultWidth() and
  // computeVariableToColumnMap() if only one of them is wrong
  void testGetResultWidthOrVariableToColumnMap(
      VarColTestSuiteParam parameters,
      SpatialJoinAlgorithm alg = SPATIAL_JOIN_DEFAULT_ALGORITHM) {
    auto [leftSideBigChild, rightSideBigChild, addLeftChildFirst,
          testVarToColMap] = parameters;
    auto qec = buildTestQEC();
    auto spJoin2 =
        makeSpatialJoin(qec, parameters, true, PayloadVariables::all(), alg);
    auto spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

    size_t expectedResultWidth =
        (leftSideBigChild ? 4 : 3) + (rightSideBigChild ? 4 : 3) + 1;

    auto numTriples = qec->getIndex().numTriples().normal;
    ASSERT_EQ(numTriples, 15);

    if (!testVarToColMap) {
      ASSERT_EQ(spatialJoin->getResultWidth(), expectedResultWidth);
    } else {
      std::vector<std::pair<std::string, std::string>> expectedColumns{};

      expectedColumns =
          addExpectedColumns(expectedColumns, leftSideBigChild, "1");
      expectedColumns =
          addExpectedColumns(expectedColumns, rightSideBigChild, "2");

      expectedColumns.push_back({"?distOfTheTwoObjectsAddedInternally", "0"});

      auto varColMap = spatialJoin->computeVariableToColumnMap();
      auto resultTable = spatialJoin->computeResult(false);

      // if the size of varColMap and expectedColumns is the same and each
      // element of expectedColumns is contained in varColMap, then they are the
      // same (assuming that each element is unique)
      ASSERT_EQ(varColMap.size(), expectedColumns.size());

      for (size_t i = 0; i < expectedColumns.size(); i++) {
        ASSERT_TRUE(varColMap.contains(Variable{expectedColumns.at(i).first}));

        // test, that the column contains the correct values
        ColumnIndex ind =
            varColMap[Variable{expectedColumns.at(i).first}].columnIndex_;
        const IdTableView<0>* r = &resultTable.idTableView();
        ASSERT_LT(0, r->numRows());
        ASSERT_LT(ind, r->numColumns());
        ValueId tableEntry = r->at(0, ind);

        if (tableEntry.getDatatype() == Datatype::VocabIndex) {
          std::string value =
              ql::exportIds::idToStringAndType(qec->getIndex(), tableEntry,
                                               LocalVocab{qec->getAllocator()})
                  .value()
                  .first;
          ASSERT_TRUE(value.find(expectedColumns.at(i).second, 0) !=
                      std::string::npos);
        } else if (tableEntry.getDatatype() == Datatype::Int) {
          std::string value =
              ql::exportIds::idToStringAndType(qec->getIndex(), tableEntry,
                                               LocalVocab{qec->getAllocator()})
                  .value()
                  .first;
          ASSERT_EQ(value, expectedColumns.at(i).second);
        } else if (tableEntry.getDatatype() == Datatype::GeoPoint) {
          auto [value, type] =
              ql::exportIds::idToStringAndType(qec->getIndex(), tableEntry,
                                               LocalVocab{qec->getAllocator()})
                  .value();
          value = absl::StrCat("\"", value, "\"^^<", type, ">");
          ASSERT_TRUE(value.find(expectedColumns.at(i).second, 0) !=
                      std::string::npos);
        }
      }
    }
  }

  // Test spatial join on contains
  void testGetResultWidthOrVariableToColumnMapSpatialJoinContains(
      VarColTestSuiteParam parameters) {
    auto [leftSideBigChild, rightSideBigChild, addLeftChildFirst,
          testVarToColMap] = parameters;
    auto qec = buildNonSelfJoinDataset();

    auto spJoin2 = makeSpatialJoin(
        qec, parameters, false, PayloadVariables::all(),
        SpatialJoinAlgorithm::LIBSPATIALJOIN, SpatialJoinType::CONTAINS);
    auto spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

    size_t expectedResultWidth =
        (leftSideBigChild ? 4 : 3) + (rightSideBigChild ? 4 : 3);

    auto numTriples = qec->getIndex().numTriples().normal;
    ASSERT_EQ(numTriples, 22);

    if (!testVarToColMap) {
      ASSERT_EQ(spatialJoin->getResultWidth(), expectedResultWidth);
    } else {
      std::vector<std::pair<std::string, std::string>> expectedColumns{};

      expectedColumns =
          addExpectedColumns(expectedColumns, leftSideBigChild, "1");
      expectedColumns =
          addExpectedColumns(expectedColumns, rightSideBigChild, "2");

      auto varColMap = spatialJoin->computeVariableToColumnMap();
      auto resultTable = spatialJoin->computeResult(false);

      // if the size of varColMap and expectedColumns is the same and each
      // element of expectedColumns is contained in varColMap, then they are the
      // same (assuming that each element is unique)
      ASSERT_EQ(varColMap.size(), expectedColumns.size());

      for (size_t i = 0; i < expectedColumns.size(); i++) {
        ASSERT_TRUE(varColMap.contains(Variable{expectedColumns.at(i).first}));

        // test, that the column contains the correct values
        ColumnIndex ind =
            varColMap[Variable{expectedColumns.at(i).first}].columnIndex_;
        const IdTableView<0>* r = &resultTable.idTableView();
        ASSERT_LT(0, r->numRows());
        ASSERT_LT(ind, r->numColumns());

        auto col = r->getColumn(ind);
        std::vector<std::string> columnEntries;
        columnEntries.reserve(r->numRows());
        for (const auto& valueId : col) {
          auto [value, type] =
              ql::exportIds::idToStringAndType(qec->getIndex(), valueId,
                                               LocalVocab{qec->getAllocator()})
                  .value();
          if (valueId.getDatatype() == Datatype::GeoPoint) {
            value = absl::StrCat("\"", value, "\"^^<", type, ">");
          }
          columnEntries.push_back(value);
        }

        auto expected = expectedColumns.at(i).second;
        EXPECT_THAT(columnEntries,
                    ::testing::Contains(::testing::StartsWith(expected)));
      }
    }
  }

  // Function to test the variable to column map that is generated by spatial
  // join with the left and right children as given by the parameters. It will
  // try all possible, valid payloadVariables settings and check the variable
  // to column maps using a comprehensible and easy to debug string
  // representation.
  void testPayloadVariablesVarToColMap(VarColTestSuiteParam parameters) {
    auto [leftSideBigChild, rightSideBigChild, addLeftChildFirst,
          testVarToColMap] = parameters;
    if (!testVarToColMap) {
      return;
    }

    auto computeAndCompareVarToColMaps =
        [&](bool addDist, PayloadVariables pv,
            VariableToColumnMap expectedVarToColMap,
            std::optional<std::string> matchWarning = std::nullopt) {
          auto qec = buildTestQEC();
          auto spJoin2 = makeSpatialJoin(qec, parameters, addDist, pv);
          auto spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
          auto vc = spatialJoin->computeVariableToColumnMap();
          ASSERT_THAT(
              vc, ::testing::UnorderedElementsAreArray(expectedVarToColMap));
          // The result width must be consistent with the variable to column
          // map, also if some payload variables are not bound by the right
          // child, and the multiplicities of all columns can be computed.
          EXPECT_EQ(spatialJoin->getResultWidth(), vc.size());
          for (size_t col = 0; col < vc.size(); ++col) {
            EXPECT_NO_THROW(spatialJoin->getMultiplicity(col));
          }
          if (matchWarning) {
            // The payload variables are also checked when computing the cache
            // key, which must not add the warning a second time (hence
            // `Times(1)` below).
            spatialJoin->getCacheKey();
            EXPECT_THAT(
                spatialJoin->collectWarnings(),
                ::testing::Contains(::testing::HasSubstr(matchWarning.value()))
                    .Times(1));
            // With `throw-on-unbound-variables`, the warning becomes an error.
            auto cleanup = setRuntimeParameterForTest<
                &RuntimeParameters::throwOnUnboundVariables_>(true);
            AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
                spatialJoin->computeVariableToColumnMap(),
                ::testing::HasSubstr(matchWarning.value()),
                InvalidSparqlQueryException);
          }
        };

    // Expected variables
    V distVar{"?distOfTheTwoObjectsAddedInternally"};
    V obj{"?obj"};
    V geo{"?geo"};
    V name{"?name"};
    std::vector<V> smallChild{obj, geo};
    std::vector<V> bigChild{obj, geo, name};

    auto makeExpected = [&](bool leftSideBigChild, bool rightSideBigChild,
                            bool addDist, bool withObj, bool withName,
                            bool withGeo) -> VariableToColumnMap {
      size_t currentColumn = 0;
      auto expected = makeVariableToColumnMap();

      auto addV = [&](std::vector<V> vec, bool right = false) {
        for (auto v : vec) {
          if (right && ((v == obj && !withObj) || (v == name && !withName) ||
                        (v == geo && !withGeo))) {
            continue;
          }
          V expectedVar{absl::StrCat(v.name(), right ? "2" : "1")};
          expected[expectedVar] = ColumnIndexAndTypeInfo{
              currentColumn,
              ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined};
          currentColumn++;
        }
      };

      addV(leftSideBigChild ? bigChild : smallChild);
      addV({V{"?point"}});
      addV(rightSideBigChild ? bigChild : smallChild, true);
      addV({V{"?point"}}, true);
      if (addDist) {
        expected[distVar] = ColumnIndexAndTypeInfo{
            currentColumn,
            ColumnIndexAndTypeInfo::UndefStatus::PossiblyUndefined};
      }
      return expected;
    };

    std::vector<bool> bools{true, false};
    for (bool withObj : bools) {
      for (bool withGeo : bools) {
        for (bool withName : bools) {
          for (bool addDist : bools) {
            std::vector<Variable> payloadVars;
            if (withObj) {
              payloadVars.push_back(Variable{"?obj2"});
            }
            if (withGeo) {
              payloadVars.push_back(Variable{"?geo2"});
            }
            if (withName && rightSideBigChild) {
              payloadVars.push_back(Variable{"?name2"});
            }

            // Test the regular and valid payloadVars
            auto exp = makeExpected(leftSideBigChild, rightSideBigChild,
                                    addDist, withObj, withName, withGeo);
            computeAndCompareVarToColMaps(addDist, payloadVars, exp);

            // Also test the PayloadAllVariables version
            if (withGeo && withObj && (withName || !rightSideBigChild)) {
              computeAndCompareVarToColMaps(addDist, PayloadVariables::all(),
                                            exp);
            }

            // Test multiple occurrences of variables
            if (withObj) {
              payloadVars.push_back(Variable{"?obj2"});
              // Variable ?obj2 is now contained twice
              computeAndCompareVarToColMaps(addDist, payloadVars, exp);
              payloadVars.pop_back();
            }

            // Test contained right variable in payloadVars
            payloadVars.push_back(Variable{"?point2"});
            computeAndCompareVarToColMaps(addDist, payloadVars, exp);
            payloadVars.pop_back();

            // Test warnings for unbound variables
            payloadVars.push_back(Variable{"?point1"});
            computeAndCompareVarToColMaps(
                addDist, payloadVars, exp,
                "Variable '?point1' selected as payload to "
                "spatial join but not present in right child");
            payloadVars.pop_back();

            payloadVars.push_back(Variable{"?obj1"});
            computeAndCompareVarToColMaps(
                addDist, payloadVars, exp,
                "Variable '?obj1' selected as payload to "
                "spatial join but not present in right child");
            payloadVars.pop_back();

            payloadVars.push_back(Variable{"?isThereSomebodyHere"});
            computeAndCompareVarToColMaps(
                addDist, payloadVars, exp,
                "Variable '?isThereSomebodyHere' selected as payload to "
                "spatial join but not present in right child");
            payloadVars.pop_back();

            // Test if distance variable contained
            if (addDist) {
              payloadVars.push_back(distVar);
              computeAndCompareVarToColMaps(
                  addDist, payloadVars, exp,
                  "Variable '?distOfTheTwoObjectsAddedInternally' selected "
                  "as payload to spatial join but not present in right "
                  "child");
              payloadVars.pop_back();
            }
          }
        }
      }
    }
  }
};

TEST_P(SpatialJoinVarColParamTest, variableToColumnMap) {
  testGetResultWidthOrVariableToColumnMap(GetParam());
}

// Test `libspatialjoin` with `within-dist` spatial join type. This is
// essentially a self-join (but the payload may be different for the two
// sides).
TEST_P(SpatialJoinVarColParamTest, variableToColumnMapLibspatialjoin) {
  testGetResultWidthOrVariableToColumnMap(GetParam(),
                                          SpatialJoinAlgorithm::LIBSPATIALJOIN);
}

// Test `libspatialjoin` with `contains` spatial join type. Here the two sides
// have different sets of objects,
TEST_P(SpatialJoinVarColParamTest, variableToColumnMapLibspatialjoinContains) {
  testGetResultWidthOrVariableToColumnMapSpatialJoinContains(GetParam());
}

// Test a spatial join with VALUES as both children
TEST(SpatialJoinVarColParamTest, testLibspatialjoinFromvalues) {
  auto qec = buildNonSelfJoinDataset();

  auto spJoin2 = makeSpatialJoinFromValues(
      qec, PayloadVariables::all(), SpatialJoinAlgorithm::LIBSPATIALJOIN);
  auto spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

  auto resultTable = spatialJoin->computeResult(false);
  ASSERT_EQ(resultTable.idTableView().numRows(), 1);
}

TEST_P(SpatialJoinVarColParamTest, payloadVariables) {
  testPayloadVariablesVarToColMap(GetParam());
}

// Test that a payload variable that is not bound by the right child is
// ignored with a warning, also when computing the result width and the result
// (this used to throw `vector::_M_range_check`, because the result width also
// counted the missing payload variable).
TEST(SpatialJoinVarColTest, PayloadVariableNotInRightChild) {
  auto qec = buildTestQEC();
  auto spatialJoin = makeSpatialJoinFromValues(
      qec, PayloadVariables{std::vector<V>{V{"?typo"}}},
      SpatialJoinAlgorithm::LIBSPATIALJOIN);
  auto& op = *spatialJoin;
  std::string_view warning =
      "Variable '?typo' selected as payload to spatial join but not present "
      "in right child.";

  // The result only has the columns of `?a` and `?b`.
  EXPECT_EQ(op.getResultWidth(), 2);
  EXPECT_THAT(op.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAre(::testing::Key(V{"?a"}),
                                              ::testing::Key(V{"?b"})));
  for (size_t col = 0; col < op.getResultWidth(); ++col) {
    EXPECT_NO_THROW(op.getMultiplicity(col));
  }
  auto result = op.getResult();
  EXPECT_EQ(result->idTableView().numColumns(), 2);
  EXPECT_EQ(result->idTableView().size(), 1);
  EXPECT_THAT(op.collectWarnings(),
              ::testing::Contains(::testing::HasSubstr(warning)).Times(1));

  // With `throw-on-unbound-variables`, the warning becomes an error. Use a new
  // `SpatialJoin`, because the variable to column map of `op` is cached.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::throwOnUnboundVariables_>(
          true);
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      makeSpatialJoinFromValues(qec,
                                PayloadVariables{std::vector<V>{V{"?typo"}}},
                                SpatialJoinAlgorithm::LIBSPATIALJOIN)
          ->getResultWidth(),
      ::testing::HasSubstr(warning), InvalidSparqlQueryException);
}

// Test that a variable that is contained in both children of a `SpatialJoin`
// (in addition to the two join variables) is joined on, like in an ordinary
// join (the value from the right child used to replace the one from the left).
TEST(SpatialJoinVarColTest, VariableInBothChildren) {
  auto qec = buildTestQEC();
  EncodedIriManager encodedIriManager;
  auto makeChild = [&](std::string_view vars, std::string_view values) {
    auto pq = SparqlParser::parseQuery(
        &encodedIriManager, makeAllocator(),
        absl::StrCat("PREFIX geo: <http://www.opengis.net/ont/geosparql#> "
                     "SELECT * { VALUES (",
                     vars, ") {", values, "} }"));
    QueryPlanner qp{qec, std::make_shared<ad_utility::CancellationHandle<>>()};
    return qp.createExecutionTree(pq);
  };
  // All the geometries match, so only `?s` decides which rows match.
  std::string point = "\"POINT(8.5 47.5)\"^^geo:wktLiteral";
  auto left =
      makeChild("?s ?i ?a", absl::StrCat("(1 10 ", point, ") (2 20 ", point,
                                         ") (UNDEF 30 ", point, ")"));
  auto makeRight = [&](const std::string& geometry) {
    return makeChild("?b ?s ?j",
                     absl::StrCat("(", geometry, " 1 100) (", geometry,
                                  " 3 300) (", geometry, " UNDEF 400)"));
  };
  auto right = makeRight(point);
  auto leftDefined = makeChild("?s ?i ?a", absl::StrCat("(1 10 ", point, ")"));

  auto makeJoin = [&](SpatialJoinConfiguration config,
                      std::shared_ptr<QueryExecutionTree> leftChild) {
    return std::make_shared<SpatialJoin>(qec, std::move(config),
                                         std::move(leftChild), right);
  };
  auto makeConfig = [](auto task, PayloadVariables payload,
                       SpatialJoinAlgorithm algorithm) {
    return SpatialJoinConfiguration{task,         V{"?a"}, V{"?b"},
                                    std::nullopt, payload, algorithm};
  };

  // Return the rows of the result as tuples `(?s, ?i, ?j)`, where UNDEF is
  // represented by `-1`.
  using Row = std::array<int64_t, 3>;
  auto getRows = [](SpatialJoin& join) {
    auto result = join.computeResultOnlyForTesting();
    const auto& table = result.idTableView();
    const auto& columns = join.getExternallyVisibleVariableColumns();
    EXPECT_EQ(join.getResultWidth(), table.numColumns());
    for (size_t col = 0; col < join.getResultWidth(); ++col) {
      EXPECT_NO_THROW(join.getMultiplicity(col));
    }
    std::vector<Row> rows;
    for (size_t i = 0; i < table.numRows(); ++i) {
      Row row;
      for (auto [idx, var] : {std::pair{0, "?s"}, {1, "?i"}, {2, "?j"}}) {
        Id id = table(i, columns.at(V{var}).columnIndex_);
        row.at(idx) = id.isUndefined() ? -1 : id.getInt();
      }
      rows.push_back(row);
    }
    return rows;
  };
  auto expectedRows = ::testing::UnorderedElementsAre(
      Row{1, 10, 100}, Row{1, 10, 400}, Row{2, 20, 400}, Row{1, 30, 100},
      Row{3, 30, 300}, Row{-1, 30, 400});

  using enum SpatialJoinAlgorithm::Enum;
  for (auto algorithm : {BASELINE, S2_GEOMETRY, BOUNDING_BOX}) {
    auto join = makeJoin(
        makeConfig(MaxDistanceConfig{10}, PayloadVariables::all(), algorithm),
        left);
    // Both children have three columns, but there are only five variables.
    EXPECT_EQ(join->getResultWidth(), 6);
    EXPECT_EQ(join->getExternallyVisibleVariableColumns().size(), 5);
    EXPECT_THAT(getRows(*join), expectedRows);
  }

  // Also test `libspatialjoin` with a polygon that contains the point. The
  // tables are swapped internally for `WITHIN`.
  right =
      makeRight("\"POLYGON((8 47, 9 47, 9 48, 8 48, 8 47))\"^^geo:wktLiteral");
  for (auto joinType : {SpatialJoinType::INTERSECTS, SpatialJoinType::WITHIN}) {
    auto join = makeJoin(makeConfig(LibSpatialJoinConfig{joinType},
                                    PayloadVariables::all(), LIBSPATIALJOIN),
                         left);
    EXPECT_THAT(getRows(*join), expectedRows);
  }
  right = makeRight(point);

  // `?s` is always defined in the result if it is always defined in one of the
  // children.
  auto definedConfig =
      makeConfig(MaxDistanceConfig{10}, PayloadVariables::all(), S2_GEOMETRY);
  auto isDefined = [](const SpatialJoin& join) {
    return join.getExternallyVisibleVariableColumns()
               .at(V{"?s"})
               .mightContainUndef_ == ColumnIndexAndTypeInfo::AlwaysDefined;
  };
  auto defined = makeJoin(definedConfig, leftDefined);
  EXPECT_TRUE(isDefined(*defined));
  EXPECT_FALSE(isDefined(*makeJoin(definedConfig, left)));
  EXPECT_THAT(getRows(*defined), ::testing::UnorderedElementsAre(
                                     Row{1, 10, 100}, Row{1, 10, 400}));

  // If `?s` is not selected as payload, then the `?s` of the right child is a
  // different variable, and all nine pairs match.
  auto notSelected = makeJoin(
      makeConfig(MaxDistanceConfig{10},
                 PayloadVariables{std::vector<V>{V{"?j"}}}, S2_GEOMETRY),
      left);
  EXPECT_EQ(notSelected->getResultWidth(), 5);
  EXPECT_EQ(getRows(*notSelected).size(), 9);

  // The cache key has to distinguish the case that the same column of the left
  // child has a different name and therefore is not joined on.
  // Use index scans, because their cache keys don't contain variable names.
  auto makeScan = [&](std::string query) {
    auto pq = SparqlParser::parseQuery(&encodedIriManager, makeAllocator(),
                                       std::move(query));
    QueryPlanner qp{qec, std::make_shared<ad_utility::CancellationHandle<>>()};
    return qp.createExecutionTree(pq);
  };
  auto scanShared = makeScan("SELECT * { ?s <asWKT> ?a }");
  auto scanNotShared = makeScan("SELECT * { ?t <asWKT> ?a }");
  EXPECT_EQ(scanShared->getCacheKey(), scanNotShared->getCacheKey());
  EXPECT_NE(makeJoin(definedConfig, scanShared)->getCacheKey(),
            makeJoin(definedConfig, scanNotShared)->getCacheKey());
}

INSTANTIATE_TEST_SUITE_P(SpatialJoin, SpatialJoinVarColParamTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Bool()));

// Regression test for #2992: When a child of `SpatialJoin` contained invisible
// columns, `SpatialJoin` used `QueryExecutionTree::getResultWidth` which
// returned the number of columns *including* the invisible ones, but later
// accessed columns by `QueryExecutionTree::getVariableColumns` which *only
// includes externally visible columns*. This led to an out-of-bounds error.
TEST(SpatialJoinVarColTest, ChildResultWidth) {
  auto* qec = ad_utility::testing::getQec();

  // Both these children have some hidden columns.
  auto qet1 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{1, 2, 3}, {4, 5, 6}}),
      std::vector<std::optional<Variable>>{V{"?a"}, std::nullopt, V{"?b"}},
      false);
  auto qet2 = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{1, 2, 3}}),
      std::vector<std::optional<Variable>>{std::nullopt, V{"?c"}, V{"?d"}},
      true);

  auto spatialJoin = ad_utility::makeExecutionTree<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{
          LibSpatialJoinConfig{SpatialJoinType::INTERSECTS}, Variable{"?a"},
          Variable{"?c"}, std::nullopt, PayloadVariables{{V{"?c"}}},
          SpatialJoinAlgorithm::LIBSPATIALJOIN},
      qet1, qet2);

  // Of all the 6 columns in the children (3 in `childLeft_` and 3 in
  // `childRight_`) only 4 are present in the respective `VariableToColumnMap`s.
  // The `PayloadVariables` requests only one of the columns from the right
  // child, so we expect a total of 3 columns to be exported by the
  // `SpatialJoin`.
  EXPECT_EQ(qet1->getResultWidth(), 3);
  EXPECT_EQ(qet1->getVariableColumns().size(), 2);
  EXPECT_EQ(qet2->getResultWidth(), 3);
  EXPECT_EQ(qet2->getVariableColumns().size(), 2);
  EXPECT_EQ(spatialJoin->getResultWidth(), 3);

  // `getMultiplicity` does not return meaningful results here, but its
  // assertion should throw as expected.
  for (size_t i = 0; i < spatialJoin->getResultWidth(); ++i) {
    EXPECT_NO_THROW(spatialJoin->getMultiplicity(i));
  }
  for (size_t i = spatialJoin->getResultWidth();
       i < qet1->getResultWidth() + qet2->getResultWidth(); ++i) {
    EXPECT_ANY_THROW(spatialJoin->getMultiplicity(i));
  }

  // The `SpatialJoin`'s `VariableToColumnMap` is expected to include all named
  // columns from the left child and from the right child only the requested
  // ones.
  auto expectedVarToCol = makeVariableToColumnMap({
      {V{"?a"}, makeAlwaysDefinedColumn(0)},
      {V{"?b"}, makeAlwaysDefinedColumn(1)},
      {V{"?c"}, makeAlwaysDefinedColumn(2)},
  });
  EXPECT_THAT(spatialJoin->getVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVarToCol));
}

// Regression test for #3105.
TEST(SpatialJoinVarColTest, InvisibleColumnsAndWithinSwap) {
  // Test index with a rectangle polygon as the right side for `geof:sfWithin`.
  std::string bb =
      "\"POLYGON((0 0,5 0,5 5,0 5,0 0))\""
      "^^<http://www.opengis.net/ont/geosparql#wktLiteral>";
  auto* qec = ad_utility::testing::getQec("<a1> <a> " + bb + " .\n");
  VocabIndex v;
  ASSERT_TRUE(qec->getIndex().getVocab().getId(bb, &v));
  auto bbId = ValueId::makeFromVocabIndex(v);
  auto qetRight = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{bbId}}),
      std::vector<std::optional<Variable>>{V{"?c"}}, true);

  // The left side has two points (contained in the polygon), one invisible
  // column and one visible payload column.
  auto p1Id = ValueId::makeFromGeoPoint({1, 1});
  auto p2Id = ValueId::makeFromGeoPoint({2, 2});
  auto invisible1Id = ValueId::makeFromInt(10);
  auto invisible2Id = ValueId::makeFromInt(11);
  auto payload1Id = ValueId::makeFromInt(1);
  auto payload2Id = ValueId::makeFromInt(2);
  auto qetLeft = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector(
          {{p1Id, invisible1Id, payload1Id}, {p2Id, invisible2Id, payload2Id}}),
      std::vector<std::optional<Variable>>{V{"?a"}, std::nullopt, V{"?b"}},
      false);

  // Run a `SpatialJoin` with `SpatialJoinType::WITHIN`.
  auto spatialJoin = ad_utility::makeExecutionTree<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{LibSpatialJoinConfig{SpatialJoinType::WITHIN,
                                                    std::nullopt, std::nullopt},
                               Variable{"?a"}, Variable{"?c"}, std::nullopt,
                               PayloadVariables::all(),
                               SpatialJoinAlgorithm::LIBSPATIALJOIN},
      qetLeft, qetRight);
  auto result = spatialJoin->getResult();
  ASSERT_TRUE(result->isFullyMaterialized());

  // We expect the three visible columns (two join cols and the payload column)
  // to be in the result, but not the invisible column.
  auto expectedVarToCol = makeVariableToColumnMap({
      {Variable{"?a"}, makeAlwaysDefinedColumn(0)},
      {Variable{"?b"}, makeAlwaysDefinedColumn(1)},
      {Variable{"?c"}, makeAlwaysDefinedColumn(2)},
  });
  EXPECT_THAT(spatialJoin->getVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVarToCol));

  // Check that the columns are correctly copied to the result.
  EXPECT_THAT(result->idTableView(), matchesIdTableFromVector({
                                         {p1Id, payload1Id, bbId},
                                         {p2Id, payload2Id, bbId},
                                     }));
}

}  // namespace variableColumnMapAndResultWidth

namespace knownEmptyResult {

// Represents from left to right: leftSideEmptyChild, rightSideEmptyChild,
// addLeftChildFirst
using KnownEmptyParam = std::tuple<bool, bool, bool>;

class SpatialJoinKnownEmptyTest
    : public ::testing::TestWithParam<KnownEmptyParam> {
 public:
  void testKnownEmptyResult(bool leftSideEmptyChild, bool rightSideEmptyChild,
                            bool addLeftChildFirst) {
    auto checkEmptyResult = [](SpatialJoin* spatialJoin_, bool shouldBeEmpty) {
      ASSERT_EQ(spatialJoin_->knownEmptyResult(), shouldBeEmpty);
    };

    auto getChild = [](QueryExecutionContext* qec, bool emptyChild) {
      std::string predicate =
          emptyChild ? "<notExistingPred>" : "<hasGeometry>";
      return buildSmallChild(qec, {"?obj1", predicate, "?geo1"},
                             {"?geo1", std::string{"<asWKT>"}, "?point1"},
                             "?geo1");
    };

    auto qec = buildTestQEC();
    auto numTriples = qec->getIndex().numTriples().normal;
    ASSERT_EQ(numTriples, 15);

    auto leftChild = getChild(qec, leftSideEmptyChild);
    auto rightChild = getChild(qec, rightSideEmptyChild);

    std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
        ad_utility::makeExecutionTree<SpatialJoin>(
            qec,
            SpatialJoinConfiguration{MaxDistanceConfig{0}, Variable{"?point1"},
                                     Variable{"?point2"}},
            std::nullopt, std::nullopt);
    std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
    SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
    auto firstChild = addLeftChildFirst ? leftChild : rightChild;
    auto secondChild = addLeftChildFirst ? rightChild : leftChild;
    Variable firstVariable =
        addLeftChildFirst ? Variable{"?point1"} : Variable{"?point2"};
    Variable secondVariable =
        addLeftChildFirst ? Variable{"?point2"} : Variable{"?point1"};
    bool firstChildEmpty =
        addLeftChildFirst ? leftSideEmptyChild : rightSideEmptyChild;
    bool secondChildEmpty =
        addLeftChildFirst ? rightSideEmptyChild : leftSideEmptyChild;

    checkEmptyResult(spatialJoin, false);

    auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
    spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
    checkEmptyResult(spatialJoin, firstChildEmpty);

    auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
    spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
    checkEmptyResult(spatialJoin, (firstChildEmpty || secondChildEmpty));
  }
};

TEST_P(SpatialJoinKnownEmptyTest, knownEmpyResult) {
  auto [leftSideEmptyChild, rightSideEmptyChild, addLeftChildFirst] =
      GetParam();
  testKnownEmptyResult(leftSideEmptyChild, rightSideEmptyChild,
                       addLeftChildFirst);
}

INSTANTIATE_TEST_SUITE_P(SpatialJoin, SpatialJoinKnownEmptyTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Bool()));

}  // namespace knownEmptyResult

namespace resultSortedOn {

TEST(SpatialJoin, resultSortedOn) {
  std::string kg = createSmallDataset();

  auto qec = buildQec(kg);
  auto numTriples = qec->getIndex().numTriples().normal;
  ASSERT_EQ(numTriples, 15);

  TripleComponent obj1{Variable{"?point1"}};
  TripleComponent obj2{Variable{"?point2"}};
  auto leftChild = buildIndexScan(qec, {"?geometry1", "<asWKT>", "?point1"});
  auto rightChild = buildIndexScan(qec, {"?geometry2", "<asWKT>", "?point2"});

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec,
          SpatialJoinConfiguration{MaxDistanceConfig{10000000},
                                   Variable{"?point1"}, Variable{"?point2"}},
          std::nullopt, std::nullopt);

  // add children and test, that multiplicity is a dummy return before all
  // children are added
  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
  ASSERT_EQ(spatialJoin->getResultSortedOn().size(), 0);
  auto spJoin1 = spatialJoin->addChild(leftChild, obj1.getVariable());
  spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
  ASSERT_EQ(spatialJoin->getResultSortedOn().size(), 0);
  auto spJoin2 = spatialJoin->addChild(rightChild, obj2.getVariable());
  spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
  ASSERT_EQ(spatialJoin->getResultSortedOn().size(), 0);
}

}  // namespace resultSortedOn

namespace stringRepresentation {

TEST(SpatialJoin, getDescriptor) {
  auto qec = getQec();
  TripleComponent subject{Variable{"?subject"}};
  TripleComponent object{Variable{"?object"}};

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec,
          SpatialJoinConfiguration{MaxDistanceConfig{1000},
                                   subject.getVariable(), object.getVariable()},
          std::nullopt, std::nullopt);
  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());

  auto description = spatialJoin->getDescriptor();
  ASSERT_THAT(description, ::testing::HasSubstr(absl::StrCat(
                               spatialJoin->getMaxDist().value_or(-1))));
  ASSERT_TRUE(description.find("?subject") != std::string::npos);
  ASSERT_TRUE(description.find("?object") != std::string::npos);
}

// _____________________________________________________________________________
TEST(SpatialJoin, getDescriptorLibSJWithJoinType) {
  // The `SpatialJoin`'s descriptor should contain a readable representation of
  // the join type
  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          getQec(),
          SpatialJoinConfiguration{
              LibSpatialJoinConfig{SpatialJoinType::INTERSECTS},
              Variable{"?subject"}, Variable{"?object"}},
          std::nullopt, std::nullopt);
  auto description = spatialJoinOperation->getRootOperation()->getDescriptor();
  ASSERT_THAT(description, ::testing::HasSubstr("?subject"));
  ASSERT_THAT(description, ::testing::HasSubstr("?object"));
  ASSERT_THAT(description, ::testing::HasSubstr("intersects"));
}

// _____________________________________________________________________________
TEST(SpatialJoin, getCacheKeyImpl) {
  auto qec = buildTestQEC();
  auto numTriples = qec->getIndex().numTriples().normal;
  ASSERT_EQ(numTriples, 15);
  // ====================== build inputs ===================================
  Variable subj{"?point1"};
  Variable obj{"?point2"};
  auto leftChild =
      buildIndexScan(qec, {"?obj1", std::string{"<asWKT>"}, "?point1"});
  auto rightChild =
      buildIndexScan(qec, {"?obj2", std::string{"<asWKT>"}, "?point2"});

  std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
      ad_utility::makeExecutionTree<SpatialJoin>(
          qec, SpatialJoinConfiguration{MaxDistanceConfig{1000}, subj, obj},
          std::nullopt, std::nullopt);
  std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
  SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());

  ASSERT_EQ(spatialJoin->getCacheKeyImpl(), "incomplete SpatialJoin class");

  auto spJoin1 = spatialJoin->addChild(leftChild, subj);
  spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());

  ASSERT_EQ(spatialJoin->getCacheKeyImpl(), "incomplete SpatialJoin class");

  auto spJoin2 = spatialJoin->addChild(rightChild, obj);
  spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());

  auto cacheKeyString = spatialJoin->getCacheKeyImpl();
  auto leftCacheKeyString =
      spatialJoin->onlyForTestingGetLeftChild()->getCacheKey();
  auto rightCacheKeyString =
      spatialJoin->onlyForTestingGetRightChild()->getCacheKey();

  ASSERT_TRUE(cacheKeyString.find(
                  absl::StrCat(spatialJoin->getMaxDist().value_or(-1))) !=
              std::string::npos);
  ASSERT_TRUE(cacheKeyString.find(leftCacheKeyString) != std::string::npos);
  ASSERT_TRUE(cacheKeyString.find(rightCacheKeyString) != std::string::npos);

  // A maximum distance that differs only in the last bit (a `FILTER` with `<`
  // uses the largest `double` below the constant) gives a different cache key.
  auto maxDistBelow =
      std::nextafter(1000.0, -std::numeric_limits<double>::infinity());
  auto spatialJoinBelow = ad_utility::makeExecutionTree<SpatialJoin>(
      qec, SpatialJoinConfiguration{MaxDistanceConfig{maxDistBelow}, subj, obj},
      leftChild, rightChild);
  ASSERT_NE(spatialJoinBelow->getRootOperation()->getCacheKey(),
            spJoin2->getCacheKey());
}

// _____________________________________________________________________________
TEST(SpatialJoin, clone) {
  auto qec = buildTestQEC();
  auto numTriples = qec->getIndex().numTriples().normal;
  ASSERT_EQ(numTriples, 15);
  auto leftChild =
      buildIndexScan(qec, {"?obj1", std::string{"<asWKT>"}, "?point1"});
  auto rightChild =
      buildIndexScan(qec, {"?obj2", std::string{"<asWKT>"}, "?point2"});

  {
    SpatialJoin spatialJoin{
        qec,
        SpatialJoinConfiguration{MaxDistanceConfig{1000}, Variable{"?point1"},
                                 Variable{"?point2"}},
        std::nullopt, std::nullopt};

    auto clone = spatialJoin.clone();
    ASSERT_TRUE(clone);
    const auto& cloneReference = *clone;
    EXPECT_EQ(typeid(spatialJoin), typeid(cloneReference));
    EXPECT_EQ(cloneReference.getDescriptor(), spatialJoin.getDescriptor());

    EXPECT_EQ(spatialJoin.getChildren().empty(),
              cloneReference.getChildren().empty());
  }

  {
    SpatialJoin spatialJoin{
        qec,
        SpatialJoinConfiguration{MaxDistanceConfig{1000}, Variable{"?point1"},
                                 Variable{"?point2"}},
        leftChild, std::nullopt};

    auto clone = spatialJoin.clone();
    ASSERT_TRUE(clone);
    const auto& cloneReference = *clone;
    EXPECT_EQ(typeid(spatialJoin), typeid(cloneReference));
    EXPECT_EQ(cloneReference.getDescriptor(), spatialJoin.getDescriptor());

    EXPECT_NE(spatialJoin.getChildren().at(0),
              cloneReference.getChildren().at(0));
  }

  {
    SpatialJoin spatialJoin{
        qec,
        SpatialJoinConfiguration{MaxDistanceConfig{1000}, Variable{"?point1"},
                                 Variable{"?point2"}},
        std::nullopt, rightChild};

    auto clone = spatialJoin.clone();
    ASSERT_TRUE(clone);
    const auto& cloneReference = *clone;
    EXPECT_EQ(typeid(spatialJoin), typeid(cloneReference));
    EXPECT_EQ(cloneReference.getDescriptor(), spatialJoin.getDescriptor());

    EXPECT_NE(spatialJoin.getChildren().at(0),
              cloneReference.getChildren().at(0));
  }

  {
    SpatialJoin spatialJoin{
        qec,
        SpatialJoinConfiguration{MaxDistanceConfig{1000}, Variable{"?point1"},
                                 Variable{"?point2"}},
        leftChild, rightChild};

    auto clone = spatialJoin.clone();
    ASSERT_TRUE(clone);
    const auto& cloneReference = *clone;
    EXPECT_EQ(typeid(spatialJoin), typeid(cloneReference));
    EXPECT_EQ(cloneReference.getDescriptor(), spatialJoin.getDescriptor());

    EXPECT_NE(spatialJoin.getChildren().at(0),
              cloneReference.getChildren().at(0));
    EXPECT_NE(spatialJoin.getChildren().at(1),
              cloneReference.getChildren().at(1));
  }
}

}  // namespace stringRepresentation

namespace getMultiplicityAndSizeEstimate {

// Represents addLeftChildFirst, MultiplicityOrSizeEst
enum class MultiplicityOrSizeEst { Multiplicity, SizeEstimate };
using MultiplicityAndSizeEstimateParam =
    std::tuple<bool, MultiplicityOrSizeEst>;

class SpatialJoinMultiplicityAndSizeEstimateTest
    : public ::testing::TestWithParam<MultiplicityAndSizeEstimateParam> {
 public:
  void testMultiplicitiesOrSizeEstimate(
      bool addLeftChildFirst, MultiplicityOrSizeEst testMultiplicities) {
    auto multiplicitiesBeforeAllChildrenAdded = [&](SpatialJoin* spatialJoin) {
      for (size_t i = 0; i < spatialJoin->getResultWidth(); i++) {
        ASSERT_EQ(spatialJoin->getMultiplicity(i), 1);
      }
    };

    const double doubleBound = 0.00001;
    std::string kg = createSmallDataset();

    // add multiplicities to test knowledge graph
    kg += "<node_1> <name> \"testing multiplicity\" .";
    kg += "<node_1> <name> \"testing multiplicity 2\" .";

    auto qec = buildQec(kg);
    auto numTriples = qec->getIndex().numTriples().normal;
    const unsigned int nrTriplesInput = 17;
    ASSERT_EQ(numTriples, nrTriplesInput);

    Variable subj{"?point1"};
    Variable obj{"?point2"};

    // ===================== build the first child
    // ===============================
    auto leftChild = buildMediumChild(
        qec, {"?obj1", std::string{"<name>"}, "?name1"},
        {"?obj1", std::string{"<hasGeometry>"}, "?geo1"},
        {"?geo1", std::string{"<asWKT>"}, "?point1"}, "?obj1", "?geo1");
    // result table of leftChild:
    // ?obj1    ?name1                    ?geo1       ?point1
    // node_1   Uni Freiburg TF           geometry1   Point(7.83505 48.01267)
    // node_1   testing multiplicity      geometry1   Point(7.83505 48.01267)
    // node_1   testing multiplicity 2    geometry1   Point(7.83505 48.01267)
    // node_2   Minster Freiburg          geometry2   POINT(7.85298 47.99557)
    // node_3   London Eye                geometry3   POINT(-0.11957 51.50333)
    // node_4   Statue of Liberty         geometry4   POINT(-74.04454 40.68925)
    // node_5   eiffel tower              geometry5   POINT(2.29451 48.85825)

    // ======================= build the second child
    // ============================
    auto rightChild = buildMediumChild(
        qec, {"?obj2", std::string{"<name>"}, "?name2"},
        {"?obj2", std::string{"<hasGeometry>"}, "?geo2"},
        {"?geo2", std::string{"<asWKT>"}, "?point2"}, "?obj2", "?geo2");
    // result table of rightChild is identical to leftChild, see above

    std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
        ad_utility::makeExecutionTree<SpatialJoin>(
            qec,
            SpatialJoinConfiguration{MaxDistanceConfig{10000000}, subj, obj},
            std::nullopt, std::nullopt);

    // add children and test, that multiplicity is a dummy return before all
    // children are added
    std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
    SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
    auto firstChild = addLeftChildFirst ? leftChild : rightChild;
    auto secondChild = addLeftChildFirst ? rightChild : leftChild;
    Variable firstVariable = addLeftChildFirst ? subj : obj;
    Variable secondVariable = addLeftChildFirst ? obj : subj;

    if (testMultiplicities == MultiplicityOrSizeEst::Multiplicity) {
      // expected behavior:
      // assert (result table at column i has the same distinctness as the
      // corresponding input table (via varToColMap))
      // assert, that distinctness * multiplicity = sizeEstimate

      multiplicitiesBeforeAllChildrenAdded(spatialJoin);
      auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
      spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
      multiplicitiesBeforeAllChildrenAdded(spatialJoin);
      auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
      spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
      auto varColsMap = spatialJoin->getExternallyVisibleVariableColumns();
      auto varColsVec = copySortedByColumnIndex(varColsMap);
      auto leftVarColMap = leftChild->getVariableColumns();
      auto rightVarColMap = rightChild->getVariableColumns();
      for (size_t i = 0; i < spatialJoin->getResultWidth(); i++) {
        // get variable at column 0 of the result table
        Variable var = varColsVec.at(i).first;
        auto varChildLeft = leftVarColMap.find(var);
        auto varChildRight = rightVarColMap.find(var);
        auto inputChild = leftChild;
        if (varChildLeft == leftVarColMap.end()) {
          inputChild = rightChild;
        }
        auto distanceVariable =
            spatialJoin->onlyForTestingGetDistanceVariable();
        if (  // varChildRight == rightVarColMap.end() &&
            distanceVariable.has_value() && var == distanceVariable.value()) {
          // as each distance is very likely to be unique (even if only after
          // a few decimal places), no multiplicities are assumed
          ASSERT_EQ(spatialJoin->getMultiplicity(i), 1);
        } else {
          ColumnIndex colIndex;
          if (inputChild == leftChild) {
            colIndex = varChildLeft->second.columnIndex_;
          } else {
            colIndex = varChildRight->second.columnIndex_;
          }
          auto multiplicityChild = inputChild->getMultiplicity(colIndex);
          auto sizeEstimateChild = inputChild->getSizeEstimate();
          double distinctnessChild = sizeEstimateChild / multiplicityChild;
          // The number of distinct values does not change, so the
          // multiplicity is the size estimate divided by it (at least one).
          double size = spatialJoin->getSizeEstimate();
          ASSERT_NEAR(spatialJoin->getMultiplicity(i),
                      std::max(1.0, size / distinctnessChild), doubleBound);
        }
      }
    } else {
      // test getSizeEstimate
      ASSERT_EQ(spatialJoin->getSizeEstimate(), 1);
      auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
      spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
      ASSERT_EQ(spatialJoin->getSizeEstimate(), 1);
      auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
      spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
      ASSERT_NE(spatialJoin->onlyForTestingGetLeftChild(), nullptr);
      ASSERT_NE(spatialJoin->onlyForTestingGetRightChild(), nullptr);
      // the size should be at most 49, because both input tables have 7 rows
      // and it is assumed, that in the worst case the whole cross product is
      // build
      auto estimate =
          spatialJoin->onlyForTestingGetLeftChild()->getSizeEstimate() *
          spatialJoin->onlyForTestingGetRightChild()->getSizeEstimate();
      ASSERT_LE(spatialJoin->getSizeEstimate(), estimate);
    }

    {  // new block for hard coded testing
      // ======================== hard coded test
      // ================================ here the children are only index
      // scans, as they are perfectly predictable in relation to size and
      // multiplicity estimates
      std::string kg = createSmallDataset();

      // add multiplicities to test knowledge graph
      kg += "<geometry1> <asWKT> \"POINT(7.12345 48.12345)\".";
      kg += "<geometry1> <asWKT> \"POINT(7.54321 48.54321)\".";

      auto qec = buildQec(kg);
      auto numTriples = qec->getIndex().numTriples().normal;
      const unsigned int nrTriplesInput = 17;
      ASSERT_EQ(numTriples, nrTriplesInput);

      Variable subj{"?point1"};
      Variable obj{"?point2"};

      TripleComponent subj1{Variable{"?geometry1"}};
      TripleComponent obj1{Variable{"?point1"}};
      TripleComponent subj2{Variable{"?geometry2"}};
      TripleComponent obj2{Variable{"?point2"}};
      auto leftChild =
          buildIndexScan(qec, {"?geometry1", "<asWKT>", "?point1"});
      auto rightChild =
          buildIndexScan(qec, {"?geometry2", "<asWKT>", "?point2"});

      SpatialJoinConfiguration config{MaxDistanceConfig{10000000}, subj, obj,
                                      Variable{"?distanceForTesting"}};
      config.distanceUnit_ = UnitOfMeasurement::KILOMETERS;
      std::shared_ptr<QueryExecutionTree> spatialJoinOperation =
          ad_utility::makeExecutionTree<SpatialJoin>(
              qec, std::move(config), std::nullopt, std::nullopt);

      // add children and test, that multiplicity is a dummy return before all
      // children are added
      std::shared_ptr<Operation> op = spatialJoinOperation->getRootOperation();
      SpatialJoin* spatialJoin = static_cast<SpatialJoin*>(op.get());
      auto firstChild = addLeftChildFirst ? leftChild : rightChild;
      auto secondChild = addLeftChildFirst ? rightChild : leftChild;
      Variable firstVariable = addLeftChildFirst ? subj : obj;
      Variable secondVariable = addLeftChildFirst ? obj : subj;

      // each of the input child result tables should look like this:
      // ?geometry           ?point
      // <geometry1>         POINT(7.83505 48.01267)
      // <geometry1>         POINT(7.12345 48.12345)
      // <geometry1>         POINT(7.54321 48.54321)
      // <geometry2>         POINT(7.85298 47.99557)
      // <geometry3>         POINT(-0.11957 51.50333)
      // <geometry4>         POINT(-74.04454 40.68925)
      // <geometry5>         POINT(2.29451 48.85825)
      // multiplicity of ?geometry: 1,4   multiplicity of ?point: 1   size: 7

      if (testMultiplicities == MultiplicityOrSizeEst::Multiplicity) {
        auto assertMultiplicity = [&](Variable var, double multiplicity,
                                      SpatialJoin* spatialJoin,
                                      VariableToColumnMap& varColsMap) {
          ASSERT_NEAR(
              spatialJoin->getMultiplicity(varColsMap[var].columnIndex_),
              multiplicity, doubleBound);
        };
        multiplicitiesBeforeAllChildrenAdded(spatialJoin);
        auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
        spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
        multiplicitiesBeforeAllChildrenAdded(spatialJoin);
        auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
        spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
        auto varColsMap = spatialJoin->getExternallyVisibleVariableColumns();

        // The size estimate of the `SpatialJoin` is below the numbers of
        // distinct values, so each multiplicity is one.
        assertMultiplicity(subj1.getVariable(), 1, spatialJoin, varColsMap);
        assertMultiplicity(obj1.getVariable(), 1, spatialJoin, varColsMap);
        assertMultiplicity(subj2.getVariable(), 1, spatialJoin, varColsMap);
        assertMultiplicity(obj2.getVariable(), 1, spatialJoin, varColsMap);
        ASSERT_TRUE(
            spatialJoin->onlyForTestingGetDistanceVariable().has_value());
        assertMultiplicity(Variable{"?distanceForTesting"}, 1, spatialJoin,
                           varColsMap);
      } else {
        auto leftEstimate = leftChild->getSizeEstimate();
        auto rightEstimate = rightChild->getSizeEstimate();
        auto spJoin1 = spatialJoin->addChild(firstChild, firstVariable);
        spatialJoin = static_cast<SpatialJoin*>(spJoin1.get());
        auto spJoin2 = spatialJoin->addChild(secondChild, secondVariable);
        spatialJoin = static_cast<SpatialJoin*>(spJoin2.get());
        ASSERT_LE(spatialJoin->getSizeEstimate(), leftEstimate * rightEstimate);
      }
    }
  }
};

TEST_P(SpatialJoinMultiplicityAndSizeEstimateTest,
       MultiplicityAndSizeEstimate) {
  auto [addLeftChildFirst, testMultiplicity] = GetParam();
  testMultiplicitiesOrSizeEstimate(addLeftChildFirst, testMultiplicity);
}

INSTANTIATE_TEST_SUITE_P(
    SpatialJoin, SpatialJoinMultiplicityAndSizeEstimateTest,
    ::testing::Combine(::testing::Bool(),
                       ::testing::Values(MultiplicityOrSizeEst::Multiplicity,
                                         MultiplicityOrSizeEst::SizeEstimate)));

// Test that a column of a `SpatialJoin` has as many distinct values as in its
// child, also when the child has more than 2^32 rows.
TEST(SpatialJoin, MultiplicityKeepsNumberOfDistinctValues) {
  auto* qec = ad_utility::testing::getQec();
  auto child = [qec](Variable variable, size_t size, float multiplicity) {
    auto values = std::make_shared<ValuesForTesting>(
        qec, makeIdTableFromVector({{1}}),
        std::vector<std::optional<Variable>>{std::move(variable)}, false,
        std::vector<ColumnIndex>{}, makeLocalVocab(), multiplicity);
    values->sizeEstimate() = size;
    return std::make_shared<QueryExecutionTree>(qec, std::move(values));
  };

  // A left child with 10^10 rows and 10^5 distinct values, and a right child
  // with 10^3 rows and as many distinct values.
  auto spatialJoin = ad_utility::makeExecutionTree<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{
          LibSpatialJoinConfig{SpatialJoinType::INTERSECTS}, Variable{"?a"},
          Variable{"?b"}, std::nullopt, PayloadVariables::all(),
          SpatialJoinAlgorithm::LIBSPATIALJOIN},
      child(Variable{"?a"}, 10'000'000'000, 100'000),
      child(Variable{"?b"}, 1'000, 1));
  auto& op = *spatialJoin->getRootOperation();

  // The size estimate is 10^10 * 10^3 / 1000 = 10^10, so the columns have the
  // multiplicities 10^10 / 10^5 and 10^10 / 10^3.
  EXPECT_EQ(op.getSizeEstimate(), 10'000'000'000);
  EXPECT_FLOAT_EQ(
      op.getMultiplicity(spatialJoin->getVariableColumn(Variable{"?a"})),
      100'000);
  EXPECT_FLOAT_EQ(
      op.getMultiplicity(spatialJoin->getVariableColumn(Variable{"?b"})),
      10'000'000);
}

}  // namespace getMultiplicityAndSizeEstimate

namespace invalidGeometries {

using namespace ::testing;

// Return the `Id` of the WKT literal `wkt` (which need not be valid WKT),
// added to `localVocab`.
Id wktLiteralId(QueryExecutionContext* qec, LocalVocab& localVocab,
                std::string_view wkt) {
  static const auto wktLiteralIri =
      ad_utility::triple_component::Iri::fromIrirefWithoutBrackets(
          GEO_WKT_LITERAL);
  auto literal = ad_utility::triple_component::Literal::literalWithoutQuotes(
      wkt, wktLiteralIri);
  return Id::makeFromLocalVocabIndex(localVocab.getIndexAndAddIfNotContained(
      LocalVocabEntry{std::move(literal), qec->getLocalVocabContext()}));
}

// Test that a side with only invalid geometries after prefiltering counts as
// empty (instead of causing an assertion error), for example in:
//
// PREFIX geo: <http://www.opengis.net/ont/geosparql#>
// PREFIX geof: <http://www.opengis.net/def/function/geosparql/>
// SELECT * {
//   VALUES ?a { "POINT(0 0)"^^geo:wktLiteral }
//   VALUES ?b { "<a>"^^geo:wktLiteral "<b>"^^geo:wktLiteral
//               "POINT(1 1)"^^geo:wktLiteral }
//   FILTER geof:sfContains(?a, ?b)
// }
TEST(SpatialJoin, InvalidGeometriesAreExcludedFromNonEmptyCheck) {
  auto* qec = ad_utility::testing::getQec();

  // Build the valid and invalid literals.
  LocalVocab localVocab = makeLocalVocab();
  auto wktId = [&](std::string_view wkt) {
    return wktLiteralId(qec, localVocab, wkt);
  };
  Id pointLeft = ValueId::makeFromGeoPoint({0, 0});
  Id invalidLiteralA = wktId("POINT(1 2, 3 4)");
  Id invalidLiteralB = wktId("not wkt");
  Id validLiteral = ValueId::makeFromGeoPoint({1, 1});

  // `?a`: a single, valid point.
  auto leftChild = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{pointLeft}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}}, false,
      std::vector<ColumnIndex>{}, localVocab.clone());

  // `?b`: two literals that are not valid WKT geometries, plus one valid
  // point (which does not lie within `?a`, so no row of `?b` matches).
  auto rightChild = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector(
          {{invalidLiteralA}, {invalidLiteralB}, {validLiteral}}),
      std::vector<std::optional<Variable>>{Variable{"?b"}}, false,
      std::vector<ColumnIndex>{}, localVocab.clone());

  auto spatialJoinOperation = ad_utility::makeExecutionTree<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{LibSpatialJoinConfig{SpatialJoinType::CONTAINS},
                               Variable{"?a"}, Variable{"?b"}, std::nullopt,
                               PayloadVariables::all(),
                               SpatialJoinAlgorithm::LIBSPATIALJOIN},
      leftChild, rightChild);
  auto spatialJoin = std::dynamic_pointer_cast<SpatialJoin>(
      spatialJoinOperation->getRootOperation());

  // This must neither crash nor throw, despite the two invalid WKT literals
  // in `?b`, and the result must be empty because no value of `?b` is
  // actually contained in `?a`.
  auto result = spatialJoin->computeResult(false);
  EXPECT_EQ(result.idTableView().numRows(), 0);

  // Only `POINT(0 0)` from `?a` is a valid geometry that was added to the
  // event lists; none of the values of `?b` (two invalid literals and one point
  // that is not contained in `?a`) contribute a valid geometry.
  auto details = spatialJoin->runtimeInfo().details_;
  EXPECT_THAT(details, AllOf(HasKeyMatching("num-valid-geoms-parsed", Eq(1)),
                             HasKeyMatching("num-geoms-parsed", Eq(3)),
                             HasKeyMatching("num-geoms-invalid", Eq(2))));
  EXPECT_THAT(spatialJoin->collectWarnings(),
              Contains(HasSubstr(
                  "Spatial Join of ?a and ?b using contains: skipped rows with "
                  "invalid or unsupported geometry literals (?b: 2)")));
}

// Test that the size estimate of a `SpatialJoin` saturates at a quarter of the
// largest `uint64_t` if the product of the size estimates of its children is
// larger than that.
TEST(SpatialJoin, SizeEstimateSaturates) {
  auto* qec = ad_utility::testing::getQec();
  constexpr auto max = std::numeric_limits<uint64_t>::max();
  constexpr auto saturated = max / 4;

  // Two children with one point each. Return a `SpatialJoin` of them (with at
  // most `maxResults` results per row of the left child if specified) after
  // setting their size estimates to `sizeLeft` and `sizeRight`.
  auto makeSpatialJoin = [&](uint64_t sizeLeft, uint64_t sizeRight,
                             std::optional<size_t> maxResults = std::nullopt) {
    auto makeChild = [&](std::string variable, uint64_t sizeEstimate) {
      auto child = ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, makeIdTableFromVector({{ValueId::makeFromGeoPoint({0, 0})}}),
          std::vector<std::optional<Variable>>{Variable{std::move(variable)}});
      std::dynamic_pointer_cast<ValuesForTesting>(child->getRootOperation())
          ->sizeEstimate() = sizeEstimate;
      return child;
    };
    auto task =
        maxResults.has_value()
            ? SpatialJoinTask{NearestNeighborsConfig{maxResults.value(),
                                                     std::nullopt}}
            : SpatialJoinTask{LibSpatialJoinConfig{SpatialJoinType::CONTAINS}};
    return ad_utility::makeExecutionTree<SpatialJoin>(
        qec,
        SpatialJoinConfiguration{
            std::move(task), Variable{"?a"}, Variable{"?b"}, std::nullopt,
            PayloadVariables::all(),
            maxResults.has_value() ? SpatialJoinAlgorithm::S2_GEOMETRY
                                   : SpatialJoinAlgorithm::LIBSPATIALJOIN},
        makeChild("?a", sizeLeft), makeChild("?b", sizeRight));
  };

  // A product that fits is divided by the constant of the estimate.
  EXPECT_EQ(makeSpatialJoin(1'000'000, 1'000'000)->getSizeEstimate(),
            1'000'000'000'000 / SPATIAL_JOIN_MAX_DIST_SIZE_ESTIMATE);

  // The product of the numbers of geometries of OSM saturates (it is
  // `1.5 * 10^20`, which wrapped around to a much smaller number before).
  constexpr uint64_t numGeometries = 12'263'925'132;
  EXPECT_EQ(makeSpatialJoin(numGeometries, numGeometries)->getSizeEstimate(),
            saturated / SPATIAL_JOIN_MAX_DIST_SIZE_ESTIMATE);

  // The same for the estimate with a maximum number of results per row.
  EXPECT_EQ(makeSpatialJoin(1'000, 1'000, 5)->getSizeEstimate(), 5'000);
  EXPECT_EQ(makeSpatialJoin(max / 2, 1'000, 5)->getSizeEstimate(), saturated);
}

// Test that no geometry of the larger side is added if the smaller side has no
// valid geometry, also for a join type that otherwise adds geometries outside
// of the bounding box of the smaller side.
TEST(SpatialJoin, NoValidGeometryOnSmallerSideSkipsLargerSide) {
  auto* qec = ad_utility::testing::getQec();
  LocalVocab localVocab = makeLocalVocab();
  auto wktId = [&](std::string_view wkt) {
    return wktLiteralId(qec, localVocab, wkt);
  };
  auto makeChild = [&](const Variable& var, const VectorTable& rows) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector(rows),
        std::vector<std::optional<Variable>>{var}, false,
        std::vector<ColumnIndex>{}, localVocab.clone());
  };

  // `?a`: one invalid literal. `?b`: two valid polygons (as literals, which
  // are never skipped before parsing).
  VectorTable a{{wktId("not wkt")}};
  VectorTable b{{wktId("POLYGON((0 0,1 0,1 1,0 0))")},
                {wktId("POLYGON((5 5,6 5,6 6,5 5))")}};
  auto spatialJoinOperation = ad_utility::makeExecutionTree<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{LibSpatialJoinConfig{SpatialJoinType::CONTAINS},
                               Variable{"?a"}, Variable{"?b"}, std::nullopt,
                               PayloadVariables::all(),
                               SpatialJoinAlgorithm::LIBSPATIALJOIN},
      makeChild(Variable{"?a"}, a), makeChild(Variable{"?b"}, b));
  auto spatialJoin = std::dynamic_pointer_cast<SpatialJoin>(
      spatialJoinOperation->getRootOperation());

  // The result is empty, and all three literals are parsed, but none of them
  // is added to the event lists.
  auto result = spatialJoin->computeResult(false);
  EXPECT_EQ(result.idTableView().numRows(), 0);
  EXPECT_THAT(spatialJoin->runtimeInfo().details_,
              AllOf(HasKeyMatching("num-valid-geoms-parsed", Eq(0)),
                    HasKeyMatching("num-geoms-parsed", Eq(3))));
}

// Test that the warning for skipped rows lists the left side before the
// right side, no matter which of the two is the smaller side (which the
// algorithm parses first).
TEST(SpatialJoin, InvalidGeometriesWarningListsLeftSideFirst) {
  auto* qec = ad_utility::testing::getQec();
  LocalVocab localVocab = makeLocalVocab();
  auto wktId = [&](std::string_view wkt) {
    return wktLiteralId(qec, localVocab, wkt);
  };

  // Compute the spatial join of the single-column inputs `left` and `right`
  // and return its warnings.
  auto warningsOf = [&](const Variable& leftVar, const VectorTable& left,
                        const Variable& rightVar, const VectorTable& right) {
    auto makeChild = [&](const Variable& var, const VectorTable& rows) {
      return ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, makeIdTableFromVector(rows),
          std::vector<std::optional<Variable>>{var}, false,
          std::vector<ColumnIndex>{}, localVocab.clone());
    };
    auto tree = ad_utility::makeExecutionTree<SpatialJoin>(
        qec,
        SpatialJoinConfiguration{
            LibSpatialJoinConfig{SpatialJoinType::INTERSECTS}, leftVar,
            rightVar, std::nullopt, PayloadVariables::all(),
            SpatialJoinAlgorithm::LIBSPATIALJOIN},
        makeChild(leftVar, left), makeChild(rightVar, right));
    auto spatialJoin =
        std::dynamic_pointer_cast<SpatialJoin>(tree->getRootOperation());
    auto result = spatialJoin->computeResult(false);
    return spatialJoin->collectWarnings();
  };

  // `?a`: a valid point and one invalid literal. `?b`: a valid point and two
  // invalid literals.
  VectorTable a{{ValueId::makeFromGeoPoint({0, 0})},
                {wktId("POINT(1 2, 3 4)")}};
  VectorTable b{{ValueId::makeFromGeoPoint({1, 1})},
                {wktId("not wkt")},
                {wktId("POLYGON((0 0")}};

  // With `?a` on the left, the left side is the smaller one.
  EXPECT_THAT(warningsOf(Variable{"?a"}, a, Variable{"?b"}, b),
              Contains(HasSubstr(
                  "Spatial Join of ?a and ?b using intersects: skipped rows "
                  "with invalid or unsupported geometry literals (?a: 1, ?b: "
                  "2)")));

  // With the sides swapped, the right side is the smaller one, and the
  // warning still lists the left side first.
  EXPECT_THAT(warningsOf(Variable{"?b"}, b, Variable{"?a"}, a),
              Contains(HasSubstr(
                  "Spatial Join of ?b and ?a using intersects: skipped rows "
                  "with invalid or unsupported geometry literals (?b: 2, ?a: "
                  "1)")));
}

// Test that the `s2` algorithm warns about skipped rows whose value is not a
// `GeoPoint` and the `baseline` algorithm about skipped rows whose value is
// not a valid geometry, each with the number of skipped rows per side.
TEST(SpatialJoin, SkippedRowsWarning) {
  auto* qec = ad_utility::testing::getQec();
  LocalVocab localVocab = makeLocalVocab();
  auto wktId = [&](std::string_view wkt) {
    return wktLiteralId(qec, localVocab, wkt);
  };

  // `?a`: a point and an invalid literal. `?b`: a point, a linestring (a valid
  // geometry, but not a point) and an invalid literal.
  Id point = ValueId::makeFromGeoPoint({0, 0});
  Id invalid = wktId("not wkt");
  Id linestring = wktId("LINESTRING(1 1, 2 2)");
  auto makeChild = [&](IdTable rows, std::string var) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(rows),
        std::vector<std::optional<Variable>>{Variable{var}}, false,
        std::vector<ColumnIndex>{}, localVocab.clone());
  };

  // Compute the spatial join of `?a` and `?b` with the given algorithm and
  // expect a warning about skipped rows that ends with `expected`.
  auto expectWarning = [&](SpatialJoinAlgorithm algo,
                           std::string_view expected) {
    auto spatialJoinOperation = ad_utility::makeExecutionTree<SpatialJoin>(
        qec,
        SpatialJoinConfiguration{MaxDistanceConfig{10'000'000}, Variable{"?a"},
                                 Variable{"?b"}, std::nullopt,
                                 PayloadVariables::all(), algo},
        makeChild(makeIdTableFromVector({{point}, {invalid}}), "?a"),
        makeChild(makeIdTableFromVector({{point}, {linestring}, {invalid}}),
                  "?b"));
    auto spatialJoin = std::dynamic_pointer_cast<SpatialJoin>(
        spatialJoinOperation->getRootOperation());
    spatialJoin->computeResult(false);
    EXPECT_THAT(spatialJoin->collectWarnings(),
                Contains(HasSubstr(absl::StrCat(
                    "MaxDistJoin ?a to ?b of 1e+07 meter(s): skipped rows "
                    "with ",
                    expected))));
  };

  // The `s2` algorithm also skips the linestring, the `baseline` algorithm
  // only the invalid literals.
  expectWarning(SpatialJoinAlgorithm::S2_GEOMETRY,
                "values that are not points (?a: 1, ?b: 2)");
  expectWarning(SpatialJoinAlgorithm::BASELINE,
                "invalid or unsupported geometry literals (?a: 1, ?b: 1)");
}

}  // namespace invalidGeometries

// Test that a `libspatialjoin` join whose result pairs exceed the memory limit
// fails with the memory limit exception on the calling thread (the pairs are
// collected on the worker threads of `libspatialjoin`, which do not forward
// exceptions, so an exception there would terminate the process).
TEST(SpatialJoin, libspatialjoinResultExceedsMemoryLimit) {
  auto* qec = ad_utility::testing::getQec();

  // A grid of 2500 points that all lie within 1000 km of each other.
  VectorTable points;
  for (size_t i = 0; i < 2500; ++i) {
    points.push_back({ValueId::makeFromGeoPoint(
        {static_cast<double>(i % 50) / 10, static_cast<double>(i / 50) / 10})});
  }
  auto makeChild = [&](const Variable& var) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector(points),
        std::vector<std::optional<Variable>>{var});
  };

  // The `WITHIN_DIST` self join of the points has 6.25 million result pairs,
  // whose two columns of `Id`s exceed the 100 MB memory limit of `getQec`.
  auto tree = ad_utility::makeExecutionTree<SpatialJoin>(
      qec,
      SpatialJoinConfiguration{
          LibSpatialJoinConfig{SpatialJoinType::WITHIN_DIST,
                               std::optional<double>{1'000'000}, std::nullopt},
          Variable{"?a"}, Variable{"?b"}, std::nullopt, PayloadVariables::all(),
          SpatialJoinAlgorithm::LIBSPATIALJOIN},
      makeChild(Variable{"?a"}), makeChild(Variable{"?b"}));
  auto spatialJoin =
      std::dynamic_pointer_cast<SpatialJoin>(tree->getRootOperation());
  EXPECT_THROW(spatialJoin->computeResult(false),
               ad_utility::detail::AllocationExceedsLimitException);
}

// Test that `makeTreeWithStrippedColumns` strips the subtrees to the requested
// variables plus the join variables and the bounding box columns, restricts the
// payload variables and the distance column to the requested variables, and
// adds a `StripColumns` for the variables that the parent did not request.
TEST(SpatialJoin, makeTreeWithStrippedColumns) {
  using ::column_stripping_test_helpers::hasVariables;
  using ::column_stripping_test_helpers::isStrippedColumns;
  using V = Variable;
  auto* qec = ad_utility::testing::getQec();
  auto I = ad_utility::testing::IntId;
  auto p1 = ValueId::makeFromGeoPoint({1, 1});
  auto p2 = ValueId::makeFromGeoPoint({50, 50});
  auto q1 = ValueId::makeFromGeoPoint({1, 1});
  auto q2 = ValueId::makeFromGeoPoint({50, 50.005});
  auto [lowerLeft, upperRight] =
      SpatialJoin::getBoundingBoxColumnNames(V{"?geo_a"});

  // The left subtree with the geometry `?geo_a` and the variables `?b` and
  // `?x`.
  auto leftSubtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{p2, I(2), I(8)}, {p1, I(1), I(7)}}),
      std::vector<std::optional<V>>{V{"?geo_a"}, V{"?b"}, V{"?x"}});
  // The right subtree with the geometry `?geo_c` and the variables `?d` and
  // `?e`. The matching rows are in a different order than in the left subtree,
  // so that wrongly combined rows are detected.
  auto rightSubtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{q1, I(3), I(4)}, {q2, I(5), I(6)}}),
      std::vector<std::optional<V>>{V{"?geo_c"}, V{"?d"}, V{"?e"}});
  // A left subtree that additionally provides bounding box columns for
  // `?geo_a`.
  auto leftSubtreeWithBoundingBoxes =
      ad_utility::makeExecutionTree<ValuesForTesting>(
          qec,
          makeIdTableFromVector(
              {{p2, I(2), I(8), p2, p2}, {p1, I(1), I(7), p1, p1}}),
          std::vector<std::optional<V>>{V{"?geo_a"}, V{"?b"}, V{"?x"},
                                        lowerLeft, upperRight});

  // Return the rows of the result of `tree`, restricted to `variables`.
  auto getRows = [](const QueryExecutionTree& tree,
                    const std::vector<V>& variables) {
    auto result = tree.getResult();
    const auto& table = result->idTableView();
    std::vector<std::vector<Id>> rows(table.numRows());
    for (const auto& variable : variables) {
      auto column = tree.getVariableColumn(variable);
      for (size_t i = 0; i < table.numRows(); ++i) {
        rows[i].push_back(table(i, column));
      }
    }
    return rows;
  };

  // Strip the columns of a `SpatialJoin` with a maximum distance of 1000
  // meters, so the result consists of the pairs (`p1`, `q1`) and (`p2`, `q2`).
  // Also check that the result is the same as that of the original
  // `SpatialJoin`, projected to the remaining variables.
  auto strip = [&](std::set<V> requestedVariables,
                   PayloadVariables payloadVariables = PayloadVariables::all(),
                   std::optional<V> distanceVariable = std::nullopt,
                   std::shared_ptr<QueryExecutionTree> left = nullptr,
                   std::shared_ptr<QueryExecutionTree> right = nullptr,
                   bool useLibspatialjoin = false) {
    SpatialJoinConfiguration config{MaxDistanceConfig{1000}, V{"?geo_a"},
                                    V{"?geo_c"}, distanceVariable,
                                    std::move(payloadVariables)};
    if (distanceVariable.has_value()) {
      config.distanceUnit_ = UnitOfMeasurement::KILOMETERS;
    }
    if (useLibspatialjoin) {
      config.task_ = LibSpatialJoinConfig{SpatialJoinType::WITHIN_DIST, 1000,
                                          std::nullopt};
      config.algo_ = SpatialJoinAlgorithm::LIBSPATIALJOIN;
    }
    auto original = ad_utility::makeExecutionTree<SpatialJoin>(
        qec, std::move(config), left != nullptr ? left : leftSubtree,
        right != nullptr ? right : rightSubtree);
    original->getRootOperation()->addWarning("test warning");
    auto tree = original->getRootOperation()->makeTreeWithStrippedColumns(
        requestedVariables);
    AD_CONTRACT_CHECK(tree.has_value() && tree.value() != nullptr);

    std::vector<V> variables;
    for (const auto& [variable, column] : tree.value()->getVariableColumns()) {
      variables.push_back(variable);
    }
    auto expectedRows = getRows(*original, variables);
    EXPECT_EQ(expectedRows.size(), 2);
    EXPECT_THAT(getRows(*tree.value(), variables),
                ::testing::UnorderedElementsAreArray(expectedRows));
    return std::move(tree).value();
  };

  // Return the payload variables of the `SpatialJoin` at the root of `tree`.
  auto getPayloadVariables = [](const QueryExecutionTree& tree) {
    auto spatialJoin =
        std::dynamic_pointer_cast<SpatialJoin>(tree.getRootOperation());
    AD_CONTRACT_CHECK(spatialJoin != nullptr);
    return spatialJoin->onlyForTestingGetPayloadVariables();
  };

  // `?geo_a`, `?b`, `?geo_c` and `?d` requested: `?x` and `?e` are stripped,
  // the warnings are kept.
  //
  // NOTE: `ValuesForTesting` doesn't implement `makeTreeWithStrippedColumns`,
  // so a stripped subtree is a `StripColumns`, which orders its columns by the
  // variable names (`?b` before `?geo_a` and `?d` before `?geo_c`).
  {
    std::set<V> requestedVariables = {V{"?geo_a"}, V{"?b"}, V{"?geo_c"},
                                      V{"?d"}};
    auto tree = strip(requestedVariables);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<SpatialJoin>(
                    {V{"?geo_a"}, V{"?b"}, V{"?geo_c"}, V{"?d"}},
                    matchesIdTableFromVector(
                        {{I(1), p1, I(3), q1}, {I(2), p2, I(5), q2}})));
    // `PayloadVariables::all()` is replaced by the requested variable `?d` of
    // the right subtree (without the right join variable).
    EXPECT_EQ(getPayloadVariables(*tree), PayloadVariables{{V{"?d"}}});
    EXPECT_THAT(tree->getRootOperation()->collectWarnings(),
                ::testing::Contains("test warning"));
  }

  // `?b` and `?d` requested: the `SpatialJoin` keeps the join variables
  // `?geo_a` and `?geo_c`, a `StripColumns` on top removes them. The warnings
  // are kept on the new `SpatialJoin`, so they are also found from the root.
  {
    auto tree = strip({V{"?b"}, V{"?d"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?b"}, V{"?d"}},
                    matchesIdTableFromVector({{I(1), I(3)}, {I(2), I(5)}})));
    EXPECT_THAT(tree->getRootOperation()->collectWarnings(),
                ::testing::Contains("test warning"));
    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                isStrippedColumns<SpatialJoin>(
                    {V{"?geo_a"}, V{"?b"}, V{"?geo_c"}, V{"?d"}},
                    matchesIdTableFromVector(
                        {{I(1), p1, I(3), q1}, {I(2), p2, I(5), q2}})));
    EXPECT_THAT(
        tree->getRootOperation()->getChildren().at(0)->collectWarnings(),
        ::testing::Contains("test warning"));
    EXPECT_EQ(
        getPayloadVariables(*(tree->getRootOperation()->getChildren().at(0))),
        PayloadVariables{{V{"?d"}}});
  }

  // Only `?e` is a payload variable: the requested variable `?d` of the right
  // subtree is not part of the result, because it is not part of the payload.
  {
    auto tree = strip({V{"?geo_a"}, V{"?geo_c"}, V{"?d"}, V{"?e"}},
                      PayloadVariables{{V{"?e"}}});
    EXPECT_THAT(
        tree.get(),
        isStrippedColumns<SpatialJoin>(
            {V{"?geo_a"}, V{"?geo_c"}, V{"?e"}},
            matchesIdTableFromVector({{p1, q1, I(4)}, {p2, q2, I(6)}})));
    EXPECT_EQ(getPayloadVariables(*tree), PayloadVariables{{V{"?e"}}});
  }

  // `?d` and `?e` are payload variables, but only `?d` is requested: `?e` is
  // stripped from the right subtree and removed from the payload variables.
  {
    auto cleanup = setRuntimeParameterForTest<
        &RuntimeParameters::throwOnUnboundVariables_>(true);
    auto tree = strip({V{"?geo_a"}, V{"?geo_c"}, V{"?d"}},
                      PayloadVariables{{V{"?d"}, V{"?e"}}});
    EXPECT_THAT(
        tree.get(),
        isStrippedColumns<SpatialJoin>(
            {V{"?geo_a"}, V{"?geo_c"}, V{"?d"}},
            matchesIdTableFromVector({{p1, I(3), q1}, {p2, I(5), q2}})));
    EXPECT_EQ(getPayloadVariables(*tree), PayloadVariables{{V{"?d"}}});
  }

  // The distance variable is not requested: the distance is not computed.
  {
    auto tree =
        strip({V{"?geo_a"}, V{"?geo_c"}}, PayloadVariables::all(), V{"?dist"});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<SpatialJoin>(
                    {V{"?geo_a"}, V{"?geo_c"}},
                    matchesIdTableFromVector({{p1, q1}, {p2, q2}})));
    EXPECT_FALSE(getPayloadVariables(*tree).isAll());
    EXPECT_TRUE(getPayloadVariables(*tree).empty());
  }

  // The distance variable is requested: the distance is computed. The values
  // are compared to the original `SpatialJoin` in `strip`.
  {
    auto tree = strip({V{"?geo_a"}, V{"?geo_c"}, V{"?dist"}},
                      PayloadVariables::all(), V{"?dist"});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<SpatialJoin>(
                    {V{"?geo_a"}, V{"?geo_c"}, V{"?dist"}}, ::testing::_));
  }

  // The bounding box columns are not requested, but kept for the
  // `SpatialJoin`; a `StripColumns` on top removes them.
  {
    auto tree = strip({V{"?b"}}, PayloadVariables::all(), std::nullopt,
                      leftSubtreeWithBoundingBoxes);
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?b"}}, matchesIdTableFromVector({{I(1)}, {I(2)}})));
    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                hasVariables({V{"?geo_a"}, V{"?b"}, lowerLeft, upperRight,
                              V{"?geo_c"}}));
  }

  // With `LIBSPATIALJOIN` and bounding box columns on both sides, the new
  // `SpatialJoin` still finds the bounding box columns in its stripped
  // children. They are now the first two columns (see the note on the order
  // above) instead of the columns 3 and 4.
  //
  // NOTE: The indices have to be checked explicitly, because the bounding boxes
  // don't affect the result for points. The result itself is only checked in
  // `strip`, because the order of the rows is not deterministic here.
  {
    auto [lowerLeftRight, upperRightRight] =
        SpatialJoin::getBoundingBoxColumnNames(V{"?geo_c"});
    auto rightSubtreeWithBoundingBoxes =
        ad_utility::makeExecutionTree<ValuesForTesting>(
            qec,
            makeIdTableFromVector(
                {{q1, I(3), I(4), q1, q1}, {q2, I(5), I(6), q2, q2}}),
            std::vector<std::optional<V>>{V{"?geo_c"}, V{"?d"}, V{"?e"},
                                          lowerLeftRight, upperRightRight});
    auto tree = strip({V{"?b"}, V{"?d"}}, PayloadVariables::all(), std::nullopt,
                      leftSubtreeWithBoundingBoxes,
                      rightSubtreeWithBoundingBoxes, true);
    EXPECT_THAT(tree.get(), isStrippedColumns<StripColumns>({V{"?b"}, V{"?d"}},
                                                            ::testing::_));
    const auto* child = tree->getRootOperation()->getChildren().at(0);
    auto newJoin =
        std::dynamic_pointer_cast<SpatialJoin>(child->getRootOperation());
    ASSERT_NE(newJoin, nullptr);
    EXPECT_EQ(newJoin->getAlgorithm(), SpatialJoinAlgorithm::LIBSPATIALJOIN);
    SpatialJoinBoundingBoxColumns firstTwoColumns{{0, 1}};
    EXPECT_EQ(newJoin->onlyForTestingGetLibspatialjoinBoundingBoxCols(),
              std::pair(firstTwoColumns, firstTwoColumns));
  }

  // A `SpatialJoin` that lacks a child cannot be stripped.
  {
    SpatialJoin incomplete{qec,
                           SpatialJoinConfiguration{MaxDistanceConfig{1000},
                                                    V{"?geo_a"}, V{"?geo_c"}},
                           leftSubtree, std::nullopt};
    EXPECT_ANY_THROW(incomplete.makeTreeWithStrippedColumns({V{"?b"}}));
  }
}

}  // anonymous namespace
