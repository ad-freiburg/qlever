//   Copyright 2024, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#include <gmock/gmock.h>

#include "./PrefilterExpressionTestHelpers.h"
#include "engine/ValuesForTesting.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/operation/Filter.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/StripColumns.h"
#include "engine/sparqlExpressions/BlankNodeExpression.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/RandomExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "util/ColumnStrippingTestHelpers.h"
#include "util/IdTableHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/OperationTestHelpers.h"
#include "util/RuntimeParametersTestHelpers.h"

using ad_utility::testing::colIndices;
using ::testing::ElementsAre;
using ::testing::Eq;
using V = Variable;

namespace {
// Shorthand for makeFromBool
ValueId asBool(bool value) { return Id::makeFromBool(value); }

// Convert a generator to a vector for easier comparison in assertions
std::vector<IdTable> toVector(Result::LazyResult generator) {
  std::vector<IdTable> result;
  for (auto& pair : generator) {
    // IMPORTANT: The `LocalVocab` contained in the pair will be destroyed at
    // the end of the iteration. The underlying assumption is that the
    // `LocalVocab` will be empty and the `IdTable` won't contain any dangling
    // references.
    result.push_back(std::move(pair.idTable_));
  }
  return result;
}

// Shorthand helper function
ad_utility::triple_component::Iri iri(std::string_view string) {
  return TripleComponent::Iri::fromIriref(string);
}

// An expression that always returns an empty `SetOfIntervals` of the given
// `size`, independent of the size of the input.
class SetOfIntervalsOfFixedSize : public sparqlExpression::SparqlExpression {
  size_t size_;

 public:
  explicit SetOfIntervalsOfFixedSize(size_t size) : size_{size} {}

  sparqlExpression::ExpressionResult evaluate(
      sparqlExpression::EvaluationContext*) const override {
    return ad_utility::SetOfIntervals{{}, size_};
  }

  std::string getCacheKey(const VariableToColumnMap&) const override {
    return absl::StrCat("SetOfIntervalsOfFixedSize ", size_);
  }

  bool isDeterministic() const override { return true; }

 private:
  ql::span<Ptr> childrenImpl() override { return {}; }
};

// _____________________________________________________________________________
void checkSetPrefilterExpressionVariablePair(
    QueryExecutionContext* qec, const Permutation::Enum& permutation,
    SparqlTripleSimple triple,
    std::unique_ptr<sparqlExpression::SparqlExpression> sparqlExpr,
    bool prefilterIsApplicable, bool enablePrefilterForFilter = true,
    bool prefilterSubtree = true) {
  [[maybe_unused]] const auto& rtp = setRuntimeParameterForTest<
      &RuntimeParameters::enablePrefilterOnIndexScans_>(
      enablePrefilterForFilter);
  auto subtree =
      ad_utility::makeExecutionTree<IndexScan>(qec, permutation, triple);
  Filter filter{
      qec, subtree, {std::move(sparqlExpr), "Expression ?x"}, prefilterSubtree};
  const auto& optUpdatedSubtree = filter.getSubtree();
  if (prefilterIsApplicable && enablePrefilterForFilter && prefilterSubtree) {
    EXPECT_NE(subtree, optUpdatedSubtree);
  } else {
    EXPECT_EQ(subtree, optUpdatedSubtree);
  }
  // A prefiltered scan has a cache key of its own, so it can be cached.
  EXPECT_TRUE(optUpdatedSubtree->getRootOperation()->canResultBeCached());
}

}  // namespace

// _____________________________________________________________________________
TEST(Filter, verifyPredicateIsAppliedCorrectlyOnLazyEvaluation) {
  QueryExecutionContext* qec = ad_utility::testing::getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTables;
  idTables.push_back(makeIdTableFromVector(
      {{true}, {true}, {false}, {false}, {true}}, asBool));
  idTables.push_back(makeIdTableFromVector({{true}, {false}}, asBool));
  idTables.push_back(IdTable{1, ad_utility::makeUnlimitedAllocator<Id>()});
  idTables.push_back(
      makeIdTableFromVector({{false}, {false}, {false}}, asBool));
  idTables.push_back(makeIdTableFromVector({{true}}, asBool));

  ValuesForTesting values{qec, std::move(idTables), {Variable{"?x"}}};
  QueryExecutionTree subTree{
      qec, std::make_shared<ValuesForTesting>(std::move(values))};
  Filter filter{
      qec,
      std::make_shared<QueryExecutionTree>(std::move(subTree)),
      {std::make_unique<sparqlExpression::VariableExpression>(Variable{"?x"}),
       "Expression ?x"}};

  auto result = filter.getResult(false, ComputationMode::LAZY_IF_SUPPORTED);
  ASSERT_FALSE(result->isFullyMaterialized());
  auto generator = result->idTables();

  auto referenceTable1 =
      makeIdTableFromVector({{true}, {true}, {true}}, asBool);
  auto referenceTable2 = makeIdTableFromVector({{true}}, asBool);

  auto m = matchesIdTable;
  EXPECT_THAT(
      toVector(std::move(generator)),
      ElementsAre(m(referenceTable1), m(referenceTable2), m(referenceTable2)));
}

// _____________________________________________________________________________
TEST(Filter, verifyPredicateIsAppliedCorrectlyOnNonLazyEvaluation) {
  QueryExecutionContext* qec = ad_utility::testing::getQec();
  qec->getQueryTreeCache().clearAll();
  IdTable idTable = makeIdTableFromVector({{true},
                                           {true},
                                           {false},
                                           {false},
                                           {true},
                                           {true},
                                           {false},
                                           {false},
                                           {false},
                                           {false},
                                           {true}},
                                          asBool);

  ValuesForTesting values{qec,
                          std::move(idTable),
                          {Variable{"?x"}},
                          false,
                          colIndices({}),
                          ad_utility::testing::makeLocalVocab(),
                          std::nullopt,
                          true};
  QueryExecutionTree subTree{
      qec, std::make_shared<ValuesForTesting>(std::move(values))};
  Filter filter{
      qec,
      std::make_shared<QueryExecutionTree>(std::move(subTree)),
      {std::make_unique<sparqlExpression::VariableExpression>(Variable{"?x"}),
       "Expression ?x"}};

  auto result = filter.getResult(false, ComputationMode::FULLY_MATERIALIZED);
  ASSERT_TRUE(result->isFullyMaterialized());

  EXPECT_EQ(
      result->idTableView(),
      makeIdTableFromVector({{true}, {true}, {true}, {true}, {true}}, asBool));
}

// _____________________________________________________________________________
TEST(Filter,
     verifyPredicateIsAppliedCorrectlyOnNonLazyEvaluationWithLazyChild) {
  QueryExecutionContext* qec = ad_utility::testing::getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTables;
  idTables.push_back(makeIdTableFromVector(
      {{true}, {true}, {false}, {false}, {true}}, asBool));
  idTables.push_back(makeIdTableFromVector({{true}, {false}}, asBool));
  idTables.push_back(IdTable{1, ad_utility::makeUnlimitedAllocator<Id>()});
  idTables.push_back(
      makeIdTableFromVector({{false}, {false}, {false}}, asBool));
  idTables.push_back(makeIdTableFromVector({{true}}, asBool));

  ValuesForTesting values{qec, std::move(idTables), {Variable{"?x"}}};
  QueryExecutionTree subTree{
      qec, std::make_shared<ValuesForTesting>(std::move(values))};
  Filter filter{
      qec,
      std::make_shared<QueryExecutionTree>(std::move(subTree)),
      {std::make_unique<sparqlExpression::VariableExpression>(Variable{"?x"}),
       "Expression ?x"}};

  auto result = filter.getResult(false, ComputationMode::FULLY_MATERIALIZED);
  ASSERT_TRUE(result->isFullyMaterialized());

  EXPECT_EQ(
      result->idTableView(),
      makeIdTableFromVector({{true}, {true}, {true}, {true}, {true}}, asBool));
}

// _____________________________________________________________________________
TEST(Filter, verifySetPrefilterExpressionVariablePairForIndexScanChild) {
  using namespace makeFilterExpression;
  using namespace makeSparqlExpression;
  using namespace ad_utility::testing;
  std::string kg = "<a> <p> 22.5 .";
  QueryExecutionContext* qec = ad_utility::testing::getQec(kg);
  // For the following tests a <PrefilterExpression, Variable> pair should be
  // assigned to the IndexScan child (prefiltering is possible) with Filter
  // construction.
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::POS, {Variable{"?x"}, iri("<p>"), Variable{"?z"}},
      ltSprql(Variable{"?z"}, IntId(10)), true);
  // If the runtime parameter `enable-prefilter-on-index-scans` is set to
  // false, we expect that no prefilter is set although it would be possible
  // (last argument is set to false).
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::POS, {Variable{"?x"}, iri("<p>"), Variable{"?z"}},
      ltSprql(Variable{"?z"}, IntId(10)), true, false);
  // Neither if the caller already applied the prefilters (see
  // `QueryPlanner::applyPrefiltersToIndexScans`).
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::POS, {Variable{"?x"}, iri("<p>"), Variable{"?z"}},
      ltSprql(Variable{"?z"}, IntId(10)), true, true, false);
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::POS, {Variable{"?x"}, iri("<p>"), Variable{"?z"}},
      andSprqlExpr(neqSprql(Variable{"?z"}, IntId(10)),
                   gtSprql(Variable{"?y"}, DoubleId(0))),
      true);
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::PSO,
      {makeSparqlExpression::Iri::fromIriref("<a>"), iri("<p>"),
       Variable{"?z"}},
      eqSprql(Variable{"?z"}, DoubleId(22.5)), true);
  // If the runtime parameter `enable-prefilter-on-index-scans` is set to
  // false, we expect that no prefilter is set although it would be possible
  // (last argument is set to false).
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::PSO,
      {makeSparqlExpression::Iri::fromIriref("<a>"), iri("<p>"),
       Variable{"?z"}},
      eqSprql(Variable{"?z"}, DoubleId(22.5)), true, false);

  // We expect that no <PrefilterExpression, Variable> pair is assigned
  // (no prefilter procedure applicable) with Filter construction.
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::PSO, {Variable{"?x"}, iri("<p>"), Variable{"?z"}},
      eqSprql(Variable{"?z"}, DoubleId(22.5)), false);
  checkSetPrefilterExpressionVariablePair(
      qec, Permutation::POS, {Variable{"?x"}, iri("<p>"), Variable{"?z"}},
      gtSprql(Variable{"?x"}, VocabId(10)), false);
}

// _____________________________________________________________________________
TEST(Filter, lazyChildMaterializedResultBinaryFilter) {
  using namespace makeSparqlExpression;
  QueryExecutionContext* qec = ad_utility::testing::getQec();
  qec->getQueryTreeCache().clearAll();
  std::vector<IdTable> idTables;
  auto I = ad_utility::testing::IntId;
  idTables.push_back(makeIdTableFromVector({{1}, {2}, {3}, {3}, {4}}, I));
  idTables.push_back(makeIdTableFromVector({{4}, {5}}, I));
  idTables.push_back(makeIdTableFromVector({{6}, {7}}, I));
  idTables.push_back(makeIdTableFromVector({{8}, {8}}, I));

  auto varX = Variable{"?x"};
  auto expr = notSprqlExpr(ltSprql(varX, I(5)));

  ValuesForTesting values{
      qec, std::move(idTables), {Variable{"?x"}}, false, {0}};
  QueryExecutionTree subTree{
      qec, std::make_shared<ValuesForTesting>(std::move(values))};
  Filter filter{qec,
                std::make_shared<QueryExecutionTree>(std::move(subTree)),
                {std::move(expr), "!?x < 5"}};

  auto result = filter.getResult(false, ComputationMode::FULLY_MATERIALIZED);
  ASSERT_TRUE(result->isFullyMaterialized());

  EXPECT_EQ(result->idTableView(),
            makeIdTableFromVector({{5}, {6}, {7}, {8}, {8}}, I));

  // The size of a `SetOfIntervals` must match the size of the input.
  ValuesForTesting twoRows{
      qec, makeIdTableFromVector({{1}, {2}}, I), {Variable{"?x"}}};
  Filter filterWithWrongSize{
      qec,
      std::make_shared<QueryExecutionTree>(
          qec, std::make_shared<ValuesForTesting>(std::move(twoRows))),
      {std::make_unique<SetOfIntervalsOfFixedSize>(3), "wrong size"}};
  AD_EXPECT_THROW_WITH_MESSAGE(
      filterWithWrongSize.getResult(false, ComputationMode::FULLY_MATERIALIZED),
      ::testing::HasSubstr("does not match the size of the evaluation"));
}

// _____________________________________________________________________________
TEST(Filter, clone) {
  using namespace makeSparqlExpression;
  QueryExecutionContext* qec = ad_utility::testing::getQec();
  std::vector<IdTable> idTables;
  auto I = ad_utility::testing::IntId;
  idTables.push_back(makeIdTableFromVector({{1}}, I));

  ValuesForTesting values{
      qec, std::move(idTables), {Variable{"?x"}}, false, {0}};
  QueryExecutionTree subTree{
      qec, std::make_shared<ValuesForTesting>(std::move(values))};
  Filter filter{qec,
                std::make_shared<QueryExecutionTree>(std::move(subTree)),
                {ltSprql(Variable{"?x"}, I(5)), "!?x < 5"}};

  auto clone = filter.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(filter, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), filter.getDescriptor());
}

// _____________________________________________________________________________
TEST(Filter, isDeterministic) {
  using namespace sparqlExpression;
  QueryExecutionContext* qec = ad_utility::testing::getQec();

  auto makeTree = [qec]() {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, IdTable{1, qec->getAllocator()},
        std::vector<std::optional<Variable>>{Variable{"?x"}});
  };

  // Deterministic expression.
  Filter detFilter{
      qec,
      makeTree(),
      {std::make_unique<VariableExpression>(Variable{"?x"}), "?x"}};
  EXPECT_TRUE(detFilter.isDeterministic());

  // Non-deterministic expression.
  Filter nonDetFilter{
      qec, makeTree(), {std::make_unique<RandomExpression>(), "RAND()"}};
  EXPECT_FALSE(nonDetFilter.isDeterministic());
}

// Test that `makeTreeWithStrippedColumns` strips the subtree to the requested
// variables plus the variables the `Filter` filters on and adds a
// `StripColumns` for the filtered variables that the parent did not request.
TEST(Filter, makeTreeWithStrippedColumns) {
  using namespace makeSparqlExpression;
  using namespace ad_utility::testing;
  using ::column_stripping_test_helpers::isStrippedColumns;
  using ::testing::Key;
  using ::testing::UnorderedElementsAre;

  auto I = ad_utility::testing::IntId;

  // A subtree with the variables `?a`, `?b`, `?c` and `?d`.
  auto qec = ad_utility::testing::getQec();
  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector({{I(6), I(1), I(3), I(6)},
                             {I(2), I(2), I(3), I(5)},
                             {I(3), I(6), I(5), I(4)},
                             {I(1), I(6), I(5), I(1)}}),
      std::vector<std::optional<V>>{V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}});

  Filter filterWithoutStripping{
      qec, values, {ltSprql(Variable{"?b"}, I(3)), "?b < 3"}};

  EXPECT_EQ(filterWithoutStripping.getResult(false)->idTableView(),
            makeIdTableFromVector(
                {{I(6), I(1), I(3), I(6)}, {I(2), I(2), I(3), I(5)}}));

  auto strip = [&](std::set<V> requestedVariables) {
    Filter filter(qec, values, {ltSprql(Variable{"?b"}, I(3)), "?b < 3"});
    auto tree = filter.makeTreeWithStrippedColumns(requestedVariables);
    AD_CONTRACT_CHECK(tree.has_value() && tree.value() != nullptr);
    return std::move(tree).value();
  };

  // `Filter` on `?b < 3`, only `?b` requested: the result has only `?b`.
  {
    auto tree = strip({V{"?b"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<Filter>(
                    {V{"?b"}}, matchesIdTableFromVector({{I(1)}, {I(2)}})));
  }

  // `Filter` on `?b < 3`, `?a`, `?b` and `?d` requested: `?c` is stripped
  // and the columns are renumbered.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?d"}});
    auto filter = std::dynamic_pointer_cast<Filter>(tree->getRootOperation());
    ASSERT_TRUE(filter);
    EXPECT_EQ(tree->getVariableColumn(V{"?a"}), 0u);
    EXPECT_EQ(tree->getVariableColumn(V{"?b"}), 1u);
    EXPECT_EQ(tree->getVariableColumn(V{"?d"}), 2u);
    EXPECT_EQ(tree->getResult(false)->idTableView(),
              makeIdTableFromVector({{I(6), I(1), I(6)}, {I(2), I(2), I(5)}}));
  }

  // A requested variable that the subtree does not have is ignored.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?d"}, V{"?notIncluded"}});
    EXPECT_THAT(tree->getVariableColumns(),
                UnorderedElementsAre(Key(V{"?a"}), Key(V{"?b"}), Key(V{"?d"})));
  }

  // `Filter` on `?b < 3`, only `?c` requested: the `Filter` keeps `?b` and
  // `?c`, a `StripColumns` on top removes `?b`.
  {
    auto tree = strip({V{"?c"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?c"}}, matchesIdTableFromVector({{I(3)}, {I(3)}})));
    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                isStrippedColumns<Filter>(
                    {V{"?b"}, V{"?c"}},
                    matchesIdTableFromVector({{I(1), I(3)}, {I(2), I(3)}})));
  }

  // `Filter` on `?b < 3`, all variables requested: nothing is stripped.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<Filter>(
                    {V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}},
                    matchesIdTableFromVector(
                        {{I(6), I(1), I(3), I(6)}, {I(2), I(2), I(3), I(5)}})));
  }
}

// Test that `makeTreeWithStrippedColumns` keeps the column of the `ExistsJoin`
// that the constructor added for an `EXISTS` in the filter expression, so that
// the stripped `Filter` does not add a second `ExistsJoin`.
TEST(Filter, makeTreeWithStrippedColumnsKeepsExistsJoin) {
  using ::column_stripping_test_helpers::countOperations;
  using ::column_stripping_test_helpers::isStrippedColumns;
  using ::column_stripping_test_helpers::makeExistsExpression;
  auto I = ad_utility::testing::IntId;

  // A subtree with `?a` and `?b` and a `Filter` with the expression
  // `EXISTS { ?a <is-a> ?x }`, which holds for `<x>` but not for `<z>`.
  auto qec = ad_utility::testing::getQec();
  auto getId = ad_utility::testing::makeGetId(qec->getIndex());
  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{getId("<x>"), 2}, {getId("<z>"), 4}}, I),
      std::vector<std::optional<V>>{V{"?a"}, V{"?b"}});
  Filter filter{qec, values, makeExistsExpression("<is-a>").first};
  EXPECT_EQ(countOperations<ExistsJoin>(*filter.getSubtree()), 1u);

  // Only `?b` requested: the tree still has one `ExistsJoin`, and the `Filter`
  // keeps the row of `<x>`.
  auto tree = filter.makeTreeWithStrippedColumns({V{"?b"}}).value();
  EXPECT_EQ(countOperations<ExistsJoin>(*tree), 1u);
  EXPECT_EQ(countOperations<Filter>(*tree), 1u);
  EXPECT_THAT(tree.get(), isStrippedColumns<StripColumns>(
                              {V{"?b"}}, matchesIdTableFromVector({{I(2)}})));
}

// _____________________________________________________________________________
TEST(Filter, columnContainsOnlyActiveGraphs) {
  using namespace makeSparqlExpression;
  auto* qec = ad_utility::testing::getQec();
  auto scan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::PSO,
      SparqlTripleSimple{V{"?a"},
                         iri("<b>"),
                         V{"?c"},
                         {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, V{"?g"}}}});

  auto makeFilter = [&](SparqlExpression::Ptr expression) {
    return Filter{qec, scan, {std::move(expression), "filter for testing"}};
  };

  auto testWithExpression = [&makeFilter](SparqlExpression::Ptr expression,
                                          bool a, bool c, bool g,
                                          ad_utility::source_location location =
                                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(location);
    auto filter = makeFilter(std::move(expression));

    EXPECT_EQ(filter.columnContainsOnlyActiveGraphs(Variable{"?a"}), a);
    EXPECT_EQ(filter.columnContainsOnlyActiveGraphs(Variable{"?c"}), c);
    EXPECT_EQ(filter.columnContainsOnlyActiveGraphs(Variable{"?g"}), g);
    EXPECT_THROW(
        filter.columnContainsOnlyActiveGraphs(Variable{"?notExisting"}),
        ad_utility::Exception);
  };

  // A filter only removes rows, so the graph column of the scan keeps its
  // guarantee and the other columns don't get one.
  testWithExpression(ltSprql(V{"?c"}, V{"?g"}), false, false, true);

  // `sameTerm(?c, ?g)` only keeps the rows in which `?c` is the same term as
  // `?g`, so `?c` only contains active graphs as well. The order of the
  // operands doesn't matter.
  auto makeVar = [](const char* name) -> SparqlExpression::Ptr {
    return std::make_unique<VariableExpression>(V{name});
  };
  testWithExpression(makeSameTermExpression(makeVar("?c"), makeVar("?g")),
                     false, true, true);

  testWithExpression(makeSameTermExpression(makeVar("?g"), makeVar("?c")),
                     false, true, true);

  // `sameTerm` of two columns without the guarantee doesn't create one.
  testWithExpression(makeSameTermExpression(makeVar("?a"), makeVar("?c")),
                     false, false, true);

  // `sameTerm` with a constant doesn't guarantee anything either, the constant
  // could be any term.
  testWithExpression(
      makeSameTermExpression(makeVar("?c"),
                             std::make_unique<IriExpression>(iri("<x>"))),
      false, false, true);

  testWithExpression(
      makeSameTermExpression(std::make_unique<IriExpression>(iri("<x>")),
                             makeVar("?c")),
      false, false, true);

  // `sameTerm` with a variable that the child doesn't bind keeps no rows, but
  // that variable isn't a graph either, so it doesn't guarantee anything.
  testWithExpression(makeSameTermExpression(makeVar("?c"), makeVar("?unbound")),
                     false, false, true);

  // `=` compares values and not terms (for example, `1 = 1.0` is true), so
  // `?c = ?g` doesn't guarantee that `?c` is a graph.
  testWithExpression(eqSprql(V{"?c"}, V{"?g"}), false, false, true);

  // `!=` keeps the rows in which `?c` differs from `?g`.
  testWithExpression(neqSprql(V{"?c"}, V{"?g"}), false, false, true);
}
