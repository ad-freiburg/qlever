//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Hannah Bast <bast@cs.uni-freiburg.de>

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <vector>

#include "./util/IdTableHelpers.h"
#include "./util/IdTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "engine/Result.h"
#include "engine/idTable/IdTable.h"
#include "engine/operation/Values.h"
#include "index/TripleComponentConversions.h"
#include "rdfTypes/GeoPoint.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"
#include "util/OperationTestHelpers.h"
#include "util/VariableToColumnMapTestHelpers.h"

using TC = TripleComponent;
using ValuesComponents = std::vector<std::vector<TripleComponent>>;

namespace {
auto iri = ad_utility::testing::iri;
}

// Check the basic methods of the `Values` clause.
TEST(Values, basicMethods) {
  QueryExecutionContext* testQec = ad_utility::testing::getQec();
  ValuesComponents values{{TC{1}, TC{2}, TC{3}},
                          {TC{5}, TC{2}, TC{3}},
                          {TC{7}, TC{42}, TC{3}},
                          {TC{7}, TC{42}, TC::UNDEF{}}};
  Values valuesOp(testQec,
                  {{Variable{"?x"}, Variable{"?y"}, Variable{"?z"}}, values});
  EXPECT_FALSE(valuesOp.knownEmptyResult());
  EXPECT_EQ(valuesOp.getSizeEstimate(), 4u);
  EXPECT_EQ(valuesOp.getCostEstimate(), 4u);
  EXPECT_EQ(valuesOp.getDescriptor(), "Values with variables ?x\t?y\t?z");
  EXPECT_TRUE(valuesOp.resultSortedOn().empty());
  EXPECT_EQ(valuesOp.getResultWidth(), 3u);
  // Col 0: 1, 5, 42, 42
  EXPECT_FLOAT_EQ(valuesOp.getMultiplicity(0), 4.0 / 3.0);
  // Col 2: 2, 2, 3, 3
  EXPECT_FLOAT_EQ(valuesOp.getMultiplicity(1), 2.0f);
  // Col 3: always `3`.
  EXPECT_FLOAT_EQ(valuesOp.getMultiplicity(2), 2.0f);
  // Out-of-bounds columns always return 1.
  EXPECT_FLOAT_EQ(valuesOp.getMultiplicity(4), 1.0f);

  using V = Variable;
  auto expectedVariables =
      makeVariableToColumnMap({{V{"?x"}, makeAlwaysDefinedColumn(0)},
                               {V{"?y"}, makeAlwaysDefinedColumn(1)},
                               {V{"?z"}, makePossiblyUndefinedColumn(2)}});
  EXPECT_THAT(valuesOp.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
}

// Test that the cache keys of two `Values` operations are different if their
// values are different numbers or points.
TEST(Values, cacheKeyOfNumbers) {
  QueryExecutionContext* testQec = ad_utility::testing::getQec();
  auto cacheKey = [&testQec](TC value) {
    Values valuesOp{testQec, {{Variable{"?x"}}, {{std::move(value)}}}};
    return std::string{valuesOp.getCacheKey()};
  };

  // Equal values have the same cache key.
  EXPECT_EQ(cacheKey(TC{1.0}), cacheKey(TC{1.0}));

  // The integer `1` and the double `1.0` have different cache keys.
  EXPECT_NE(cacheKey(TC{1}), cacheKey(TC{1.0}));

  // Two doubles that only differ after the sixth significant digit have
  // different cache keys.
  EXPECT_NE(cacheKey(TC{3.14159}), cacheKey(TC{3.14159265358979}));

  // Two points that only differ after the sixth decimal place have different
  // cache keys.
  EXPECT_NE(cacheKey(TC{GeoPoint{1.0000001, 1.0000001}}),
            cacheKey(TC{GeoPoint{1.0000004, 1.0000004}}));
}

// Test the cache key of a `Values` operation with several rows and columns.
TEST(Values, cacheKeyOfSeveralRows) {
  // A `VALUES` clause with two variables and three rows.
  QueryExecutionContext* testQec = ad_utility::testing::getQec();
  ValuesComponents values{{TC{1}, TC{2}}, {TC{3}, TC{4}}, {TC{5}, TC{6}}};
  Values valuesOp{testQec, {{Variable{"?x"}, Variable{"?y"}}, values}};

  // The cache key lists the rows in their order, each with its values in
  // parentheses.
  auto row = [](const TC& first, const TC& second) {
    return absl::StrCat("(", toCacheKey(first), " ", toCacheKey(second), ")");
  };
  EXPECT_EQ(std::string{valuesOp.getCacheKey()},
            absl::StrCat("VALUES (?x\t?y) { ", row(TC{1}, TC{2}), " ",
                         row(TC{3}, TC{4}), " ", row(TC{5}, TC{6}), " }"));
}

// Check some corner cases for an empty VALUES clause.
TEST(Values, emptyValuesClause) {
  auto testQec = ad_utility::testing::getQec();
  Values emptyValuesOp(testQec, {});
  EXPECT_TRUE(emptyValuesOp.knownEmptyResult());
  // The current implementation always returns `1.0` for nonexisting columns.
  EXPECT_FLOAT_EQ(emptyValuesOp.getMultiplicity(32), 1.0);
}

// Test that a `VALUES` clause with variables but no rows has multiplicity 1 for
// every column (the general formula would divide 0 rows by 0 distinct values).
TEST(Values, emptyValuesClauseWithVariables) {
  auto testQec = ad_utility::testing::getQec();
  Values valuesOp(testQec, {{Variable{"?x"}, Variable{"?y"}}, {}});
  EXPECT_TRUE(valuesOp.knownEmptyResult());
  EXPECT_EQ(valuesOp.getSizeEstimate(), 0u);
  EXPECT_FLOAT_EQ(valuesOp.getMultiplicity(0), 1.0f);
  EXPECT_FLOAT_EQ(valuesOp.getMultiplicity(1), 1.0f);
}

// A VALUES clause without variables, but with rows (e.g. `VALUES () { () }`)
// is not empty, its result consists of one empty solution per row.
TEST(Values, emptyRowsWithoutVariables) {
  auto testQec = ad_utility::testing::getQec();
  for (size_t numRows : {1u, 2u}) {
    Values valuesOp(testQec,
                    {{}, std::vector<std::vector<TripleComponent>>(numRows)});
    EXPECT_FALSE(valuesOp.knownEmptyResult());
    auto result = valuesOp.getResult();
    EXPECT_EQ(result->idTableView().numRows(), numRows);
    EXPECT_EQ(result->idTableView().numColumns(), 0u);
  }
}

// Check that `computeResult`, given a parsed VALUES clause, computes the
// correct result table.
TEST(Values, computeResult) {
  auto testQec = ad_utility::testing::getQec("<x> <x> <x> .");
  ValuesComponents values{{TC{12}, TC{iri("<x>")}},
                          {TC::UNDEF{}, TC{iri("<y>")}}};
  Values valuesOperation(testQec, {{Variable{"?x"}, Variable{"?y"}}, values});
  auto result = valuesOperation.getResult();
  const auto& table = result->idTableView();
  Id x = ad_utility::testing::makeGetId(testQec->getIndex())("<x>");
  auto I = ad_utility::testing::IntId;
  auto l = result->localVocab().getIndexOrNullopt(
      ad_utility::testing::localVocabEntryFromStringRepresentation(
          "<y>", testQec->getLocalVocabContext()));
  ASSERT_TRUE(l.has_value());
  auto U = Id::makeUndefined();
  ASSERT_EQ(table,
            makeIdTableFromVector(
                {{I(12), x}, {U, Id::makeFromLocalVocabIndex(l.value())}}));
}

// Check that if the number of variables and the number of values in each row
// are not all equal, an exception is thrown.
TEST(Values, illegalInput) {
  auto qec = ad_utility::testing::getQec();
  ValuesComponents values{{TC{12}, TC{iri("<x>")}}, {TC::UNDEF{}}};
  ASSERT_ANY_THROW(Values(qec, {{Variable{"?x"}, Variable{"?y"}}, values}));
}

// _____________________________________________________________________________
TEST(Values, clone) {
  auto testQec = ad_utility::testing::getQec("<x> <x> <x> .");
  ValuesComponents values{{TC{12}, TC{iri("<x>")}},
                          {TC::UNDEF{}, TC{iri("<y>")}}};
  Values valuesOperation(testQec, {{Variable{"?x"}, Variable{"?y"}}, values});

  auto clone = valuesOperation.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(valuesOperation, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), valuesOperation.getDescriptor());
}
