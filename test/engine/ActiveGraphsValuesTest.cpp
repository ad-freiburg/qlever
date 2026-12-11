// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Mete Tolga Gonultas <mg885@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "../util/IndexTestHelpers.h"
#include "../util/OperationTestHelpers.h"
#include "engine/operation/ActiveGraphsValues.h"

namespace {

using ad_utility::testing::TestIndexConfig;
using SparqlValues = parsedQuery::SparqlValues;
using TC = TripleComponent;
using ad_utility::triple_component::Iri;

ActiveGraphsValues makeActiveGraphsValues(
    TestIndexConfig config = TestIndexConfig{},
    SparqlValues values = SparqlValues{
        {Variable{"?g"}},
        {{TC{Iri::fromIriref("<g1>")}}, {TC{Iri::fromIriref("<g2>")}}}}) {
  return ActiveGraphsValues(ad_utility::testing::getQec(std::move(config)),
                            std::move(values));
}

}  // namespace

// _____________________________________________________________________________
TEST(ActiveGraphsValues, Constructor) {
  auto g1 = TC{Iri::fromIriref("<g1>")};
  auto g2 = TC{Iri::fromIriref("<g2>")};
  auto undef = TC{TC::UNDEF{}};
  auto var1 = Variable("?var1");
  auto var2 = Variable("?var2");

  // A valid input with one column and without UNDEF.
  EXPECT_NO_THROW(
      makeActiveGraphsValues({}, SparqlValues{{var1}, {{g1}, {g2}}}));
  // More than one column. The rows have the correct size, so that the check of
  // `ActiveGraphsValues` throws, and not the one of `Values`.
  EXPECT_THROW(makeActiveGraphsValues(
                   {}, SparqlValues{{var1, var2}, {{g1, g2}, {g2, g1}}}),
               ad_utility::Exception);
  // The column contains UNDEF.
  EXPECT_THROW(
      makeActiveGraphsValues({}, SparqlValues{{var1}, {{g1}, {undef}}}),
      ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(ActiveGraphsValues, clone) {
  auto graphValues = makeActiveGraphsValues();

  auto clone = graphValues.clone();
  ASSERT_TRUE(clone);
  EXPECT_TRUE(clone->columnContainsOnlyActiveGraphs(Variable{"?g"}));
  EXPECT_THAT(graphValues, IsDeepCopy(*clone));
}

// _____________________________________________________________________________
TEST(ActiveGraphsValues, columnContainsOnlyActiveGraphs) {
  auto graphValues = makeActiveGraphsValues();

  // The values are the active graphs (e.g. the named graphs of a query with
  // `FROM NAMED`), so the guarantee always holds. Asking for a variable that
  // is not part of the result is a contract violation.
  EXPECT_TRUE(graphValues.columnContainsOnlyActiveGraphs(Variable{"?g"}));
  EXPECT_THROW(
      graphValues.columnContainsOnlyActiveGraphs(Variable{"?notValid"}),
      ad_utility::Exception);
}
