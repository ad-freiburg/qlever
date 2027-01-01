// Copyright 2018, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Florian Kramer (florian.kramer@mail.uni-freiburg.de)
//          Johannes Kalmbach (kalmbach@cs.uni-freiburg.de)

#include <absl/strings/str_join.h>
#include <gmock/gmock.h>

#include "./util/ColumnStrippingTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryPlanner.h"
#include "engine/ValuesForTesting.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/operation/GroupBy.h"
#include "engine/operation/GroupByImpl.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/Sort.h"
#include "engine/operation/StripColumns.h"
#include "engine/operation/Values.h"
#include "engine/sparqlExpressions/AggregateExpression.h"
#include "engine/sparqlExpressions/BlankNodeExpression.h"
#include "engine/sparqlExpressions/CountStarExpression.h"
#include "engine/sparqlExpressions/ExistsExpression.h"
#include "engine/sparqlExpressions/GroupConcatExpression.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/RegexExpression.h"
#include "engine/sparqlExpressions/SampleExpression.h"
#include "engine/sparqlExpressions/StdevExpression.h"
#include "engine/spatialJoinAlgorithms/SpatialJoinAlgorithmBase.h"
#include "global/RuntimeParameters.h"
#include "index/DeltaTriples.h"
#include "index/IndexImpl.h"
#include "parser/SparqlParser.h"
#include "util/DateYearDuration.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"
#include "util/OperationTestHelpers.h"
#include "util/VariableToColumnMapTestHelpers.h"

using ad_utility::testing::makeLocalVocab;

static constexpr auto executor = &ad_utility::testing::singleThreadExecutor;

using namespace ad_utility::testing;
using ::testing::Eq;
using ::testing::Optional;
using V = Variable;

namespace {
auto I = IntId;
auto D = DoubleId;

// Return a matcher that checks, whether a given `std::optional<IdTable` has a
// value and that value is equal to `makeIdTableFromVector(table)`.
auto optionalHasTable = [](const VectorTable& table) {
  return Optional(matchesIdTableFromVector(table));
};

// _____________________________________________________________________________
auto lit(std::string_view s) {
  return ad_utility::triple_component::Literal::literalWithoutQuotes(s);
}

// Helper function to get the local vocab ID for a given word.
Id getLocalVocabIdFromVocab(const LocalVocab& localVocab,
                            const std::string& word,
                            const LocalVocabContext& context) {
  auto value = localVocab.getIndexOrNullopt(
      LocalVocabEntry::literalWithoutQuotes(word, context));
  if (value.has_value()) {
    return ValueId::makeFromLocalVocabIndex(value.value());
  }
  auto values = localVocab.getAllWordsForTesting();
  AD_THROW(absl::StrCat(
      "Local vocab does not contain: ", word, "\n existing words: ",
      absl::StrJoin(
          values | ql::views::transform([](const LocalVocabEntry& entry) {
            return entry.toStringRepresentation();
          }),
          ", ")));
}
}  // namespace

// _____________________________________________________________________________
TEST(GroupBy, getDescriptor) {
  auto expr =
      std::make_unique<sparqlExpression::VariableExpression>(Variable{"?a"});
  auto alias =
      Alias{sparqlExpression::SparqlExpressionPimpl{std::move(expr), "?a"},
            Variable{"?a"}};

  parsedQuery::SparqlValues input;
  input._variables = {Variable{"?a"}};
  auto* qec = getQec();
  auto values = ad_utility::makeExecutionTree<Values>(qec, input);

  GroupBy groupBy{qec, {Variable{"?a"}}, {alias}, values};
  ASSERT_EQ(groupBy.getDescriptor(), "GroupBy on ?a");
}

// Test that the cache key contains the columns of the group-by variables in the
// input (and not in the result, where they are always the first columns).
TEST(GroupBy, cacheKeyContainsInputColumnsOfGroupByVariables) {
  auto* qec = getQec();
  qec->getQueryTreeCache().clearAll();
  // The same table (so the same cache key) with the variables in a different
  // order, both sorted by `?a`.
  auto makeInput = [qec](Variable first, Variable second,
                         ColumnIndex sortedOn) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{1, 7}, {2, 7}}),
        std::vector<std::optional<Variable>>{first, second}, false,
        std::vector<ColumnIndex>{sortedOn});
  };
  auto inputA = makeInput(Variable{"?a"}, Variable{"?b"}, 0);
  auto inputB = makeInput(Variable{"?b"}, Variable{"?a"}, 1);
  EXPECT_EQ(inputA->getCacheKey(), inputB->getCacheKey());
  GroupBy groupByA{qec, {Variable{"?a"}}, {}, inputA};
  GroupBy groupByB{qec, {Variable{"?a"}}, {}, inputB};
  EXPECT_NE(groupByA.getCacheKey(), groupByB.getCacheKey());
  EXPECT_EQ(groupByA.getResult()->idTableView(),
            makeIdTableFromVector({{1}, {2}}));
  EXPECT_EQ(groupByB.getResult()->idTableView(), makeIdTableFromVector({{7}}));
}

// _____________________________________________________________________________
TEST(GroupBy, clone) {
  auto expr =
      std::make_unique<sparqlExpression::VariableExpression>(Variable{"?a"});
  auto alias =
      Alias{sparqlExpression::SparqlExpressionPimpl{std::move(expr), "?a"},
            Variable{"?a"}};

  parsedQuery::SparqlValues input;
  input._variables = {Variable{"?a"}};
  auto* qec = getQec();
  auto values = ad_utility::makeExecutionTree<Values>(qec, input);

  GroupBy groupBy{qec, {Variable{"?a"}}, {alias}, values};

  auto clone = groupBy.clone();
  ASSERT_TRUE(clone);
  EXPECT_THAT(groupBy, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getDescriptor(), groupBy.getDescriptor());
}

namespace {
// All the operations take a `QueryExecutionContext` as a first argument.
// Todo: Continue the comment.
template <typename Operation, typename... Args>
std::shared_ptr<QueryExecutionTree> makeExecutionTree(
    QueryExecutionContext* qec, Args&&... args) {
  return std::make_shared<QueryExecutionTree>(
      qec, std::make_shared<Operation>(qec, AD_FWD(args)...));
}

using namespace sparqlExpression;
struct GroupByOptimizations : ::testing::Test {
  using Tree = std::shared_ptr<QueryExecutionTree>;
  Variable varX{"?x"};
  Variable varY{"?y"};
  Variable varZ{"?z"};
  Variable varA{"?a"};

  std::string turtleInput =
      "<x> <label> \"alpha\" . "
      "<x> <label> \"älpha\" . "
      "<x> <label> \"A\" . "
      "<a> <is-a> <f> . "
      "<a> <is> 20 . "
      "<b> <is-a> <f> . "
      "<b> <is> 40.0 . "
      "<c> <is-a> <g> . "
      "<c> <is> 100 . "
      "<x> <is-a> <f> . "
      "<x> <is> \"A\" . "
      "<x> <label> \"Beta\" . "
      "<x> <is-a> <y> . "
      "<y> <is-a> <x> . "
      "<z> <label> \"zz\"@en .";

  QueryExecutionContext* qec = getQec(turtleInput);
  SparqlTripleSimple xyzTriple{Variable{"?x"}, Variable{"?y"}, Variable{"?z"}};
  Tree xyzScanSortedByX =
      makeExecutionTree<IndexScan>(qec, Permutation::Enum::SOP, xyzTriple);
  Tree xyzScanSortedByY =
      makeExecutionTree<IndexScan>(qec, Permutation::Enum::POS, xyzTriple);
  Tree xScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{iri("<x>"), iri("<label>"), Variable{"?x"}});
  Tree xyScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?x"}, iri("<label>"), Variable{"?y"}});
  Tree yxScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::POS,
      SparqlTripleSimple{Variable{"?x"}, iri("<label>"), Variable{"?y"}});
  Tree xScanIriNotInVocab = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{{iri("<x>")}, iri("<notInVocab>"), Variable{"?x"}});
  Tree xyScanIriNotInVocab = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?x"}, iri("<notInVocab>"), Variable{"?y"}});

  Tree invalidJoin = makeExecutionTree<Join>(qec, xScan, xScan, 0, 0);
  Tree validJoinWhenGroupingByX =
      makeExecutionTree<Join>(qec, xScan, xyzScanSortedByX, 0, 0);

  std::vector<Variable> emptyVariables{};
  std::vector<Variable> variablesOnlyX{varX};
  std::vector<Variable> variablesOnlyY{varY};

  std::vector<Alias> emptyAliases{};

  static SparqlExpression::Ptr makeLiteralDoubleExpr(double constant) {
    return std::make_unique<IdExpression>(DoubleId(constant));
  }

  static SparqlExpressionPimpl makeLiteralDoublePimpl(double constant) {
    return SparqlExpressionPimpl{makeLiteralDoubleExpr(constant), "constant"};
  }

  static SparqlExpression::Ptr makeVariableExpression(const Variable& var) {
    return std::make_unique<VariableExpression>(var);
  }
  static SparqlExpressionPimpl makeVariablePimpl(const Variable& var) {
    return SparqlExpressionPimpl{makeVariableExpression(var), var.name()};
  }

  static SparqlExpressionPimpl makeCountPimpl(const Variable& var,
                                              bool distinct = false) {
    return SparqlExpressionPimpl{std::make_unique<CountExpression>(
                                     distinct, makeVariableExpression(var)),
                                 "COUNT(?someVariable)"};
  }

  static SparqlExpressionPimpl makeAvgPimpl(const Variable& var,
                                            bool distinct = false) {
    return SparqlExpressionPimpl{
        std::make_unique<AvgExpression>(distinct, makeVariableExpression(var)),
        "AVG(?someVariable)"};
  }

  static SparqlExpressionPimpl makeMinPimpl(const Variable& var) {
    return SparqlExpressionPimpl{
        std::make_unique<MinExpression>(false, makeVariableExpression(var)),
        "MIN(?someVariable)"};
  }

  static SparqlExpressionPimpl makeMaxPimpl(const Variable& var) {
    return SparqlExpressionPimpl{
        std::make_unique<MaxExpression>(false, makeVariableExpression(var)),
        "MAX(?someVariable)"};
  }

  static SparqlExpressionPimpl makeSumPimpl(const Variable& var) {
    return SparqlExpressionPimpl{
        std::make_unique<SumExpression>(false, makeVariableExpression(var)),
        "SUM(?someVariable)"};
  }

  static SparqlExpressionPimpl makeGroupConcatPimpl(
      const Variable& var, const std::string& separator = " ") {
    return SparqlExpressionPimpl{
        std::make_unique<GroupConcatExpression>(
            false, makeVariableExpression(var), separator),
        "GROUP_CONCAT(?someVariable)"};
  }

  static SparqlExpressionPimpl makeSamplePimpl(const Variable& var) {
    return SparqlExpressionPimpl{
        std::make_unique<SampleExpression>(false, makeVariableExpression(var)),
        "SAMPLE(?someVariable)"};
  }

  static SparqlExpressionPimpl makeAvgCountPimpl(const Variable& var) {
    auto countExpression =
        std::make_unique<CountExpression>(false, makeVariableExpression(var));
    return SparqlExpressionPimpl{
        std::make_unique<AvgExpression>(false, std::move(countExpression)),
        "AVG(COUNT(?someVariable))"};
  }

  SparqlExpressionPimpl varxExpressionPimpl = makeVariablePimpl(varX);
  SparqlExpression::Ptr varXExpression2 =
      std::make_unique<VariableExpression>(varX);
  SparqlExpressionPimpl countXPimpl = makeCountPimpl(varX, false);
  SparqlExpressionPimpl countYPimpl = makeCountPimpl(varY, false);
  SparqlExpressionPimpl countNotExistingPimpl =
      makeCountPimpl(Variable{"?notExistingVar"}, false);
  SparqlExpressionPimpl countDistinctXPimpl = makeCountPimpl(varX, true);
  std::vector<Alias> aliasesXAsV{Alias{varxExpressionPimpl, Variable{"?v"}}};
  std::vector<Alias> aliasesCountDistinctX{
      Alias{countDistinctXPimpl, Variable{"?count"}}};
  std::vector<Alias> aliasesCountX{Alias{countXPimpl, Variable{"?count"}}};
  std::vector<Alias> aliasesCountY{Alias{countYPimpl, Variable{"?count"}}};
  std::vector<Alias> aliasesCountNotExisting{
      Alias{countNotExistingPimpl, Variable{"?count"}}};

  std::vector<Alias> aliasesCountXTwice{
      Alias{makeCountPimpl(varX, false), Variable{"?count"}},
      Alias{makeCountPimpl(varX, false), Variable{"?count2"}}};

  const Join& getOperation(const Tree& tree) {
    auto join = std::dynamic_pointer_cast<const Join>(tree->getRootOperation());
    AD_CONTRACT_CHECK(join);
    return *join;
  }
};

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, getPermutationForThreeVariableTriple) {
  using enum Permutation::Enum;
  const QueryExecutionTree& xyzScan = *xyzScanSortedByX;
  GroupByImpl groupBy{
      ad_utility::testing::getQec(), {Variable{"?x"}}, {}, xyzScanSortedByX};

  // Valid inputs.
  auto normalPermutation = [](Permutation::Enum permutationEnum) {
    return ::testing::AllOf(
        AD_PROPERTY(Permutation, permutation, ::testing::Eq(permutationEnum)),
        AD_PROPERTY(Permutation, permutationType,
                    ::testing::Eq(Permutation::Type::NORMAL)));
  };
  EXPECT_THAT(
      groupBy.getPermutationForThreeVariableTriple(xyzScan, varX, varX).value(),
      normalPermutation(SPO));
  EXPECT_THAT(
      groupBy.getPermutationForThreeVariableTriple(xyzScan, varY, varZ).value(),
      normalPermutation(POS));
  EXPECT_THAT(
      groupBy.getPermutationForThreeVariableTriple(xyzScan, varZ, varY).value(),
      normalPermutation(OSP));

  // First variable not contained in triple.
  AD_EXPECT_NULLOPT(
      groupBy.getPermutationForThreeVariableTriple(xyzScan, varA, varX));

  // Second variable not contained in triple.
  AD_EXPECT_NULLOPT(
      groupBy.getPermutationForThreeVariableTriple(xyzScan, varX, varA));

  // Not a three variable triple.
  AD_EXPECT_NULLOPT(
      groupBy.getPermutationForThreeVariableTriple(*xScan, varX, varX));

  // Three variable triple but with a graph filter (not all graphs allowed).
  Tree xyzScanWithGraphFilter = makeExecutionTree<IndexScan>(
      qec, SOP, xyzTriple,
      IndexScan::Graphs::Whitelist({TripleComponent{iri("<someGraph>")}}));
  AD_EXPECT_NULLOPT(groupBy.getPermutationForThreeVariableTriple(
      *xyzScanWithGraphFilter, varX, varX));

  // Three variable triple with INTERNAL permutation type.
  auto psoPtr = qec->getIndex().getImpl().getPermutationPtr(PSO);
  Tree internalScan =
      makeExecutionTree<IndexScan>(qec,
                                   std::shared_ptr<const Permutation>(
                                       psoPtr, &psoPtr->internalPermutation()),
                                   qec->locatedTriplesSharedState(), xyzTriple);
  AD_EXPECT_NULLOPT(
      groupBy.getPermutationForThreeVariableTriple(*internalScan, varX, varX));
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, findAggregates) {
  // ((2 * AVG(?y)) * AVG(4 * ?y))
  auto fourTimesYExpr = makeMultiplyExpression(makeLiteralDoubleExpr(4.0),
                                               makeVariableExpression(varY));
  auto avgFourTimesYExpr =
      std::make_unique<AvgExpression>(false, std::move(fourTimesYExpr));
  auto avgYExpr =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varY));
  auto twoTimesAvgYExpr =
      makeMultiplyExpression(makeLiteralDoubleExpr(2.0), std::move(avgYExpr));
  auto twoTimesAvgY_times_avgFourTimesYExpr = makeMultiplyExpression(
      std::move(twoTimesAvgYExpr), std::move(avgFourTimesYExpr));

  auto foundAggregates =
      GroupByImpl::findAggregates(twoTimesAvgY_times_avgFourTimesYExpr.get());
  ASSERT_TRUE(foundAggregates.has_value());
  auto value = foundAggregates.value();
  ASSERT_EQ(value.size(), 2);
  ASSERT_EQ(value.at(0).parentAndIndex_.value().nThChild_, 1);
  ASSERT_EQ(value.at(1).parentAndIndex_.value().nThChild_, 1);
  ASSERT_EQ(value.at(0).parentAndIndex_.value().parent_,
            twoTimesAvgY_times_avgFourTimesYExpr->children()[0].get());
  ASSERT_EQ(value.at(1).parentAndIndex_.value().parent_,
            twoTimesAvgY_times_avgFourTimesYExpr.get());
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, findGroupedVariable) {
  Variable varA = Variable{"?a"};
  Variable varX = Variable{"?x"};
  Variable varB = Variable{"?b"};

  using namespace sparqlExpression;
  using TC = TripleComponent;

  // `(?a as ?x)`.
  auto expr1 = makeVariableExpression(varA);

  // `(?a + COUNT(?b) AS ?y)`.
  auto expr2 = makeAddExpression(
      makeVariableExpression(varA),
      std::make_unique<CountExpression>(false, makeVariableExpression(varB)));

  // `(?x + AVG(?b) as ?z)`.
  auto expr3 = makeAddExpression(
      makeVariableExpression(varX),
      std::make_unique<AvgExpression>(false, makeVariableExpression(varB)));

  // Set up the Group By object.
  parsedQuery::SparqlValues input;
  input._variables = std::vector{varA, varB};
  input._values.push_back(std::vector{TC(1.0), TC(3.0)});
  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);
  GroupByImpl groupBy{
      ad_utility::testing::getQec(), {Variable{"?a"}}, {}, values};

  auto variableAtTop = groupBy.findGroupedVariable(expr1.get(), Variable{"?a"});
  ASSERT_TRUE(std::get_if<GroupByImpl::OccurAsRoot>(&variableAtTop));

  auto variableInExpression =
      groupBy.findGroupedVariable(expr2.get(), Variable{"?a"});
  auto variableInExpressionOccurrences =
      std::get_if<std::vector<GroupByImpl::ParentAndChildIndex>>(
          &variableInExpression);
  ASSERT_TRUE(variableInExpressionOccurrences);
  ASSERT_EQ(variableInExpressionOccurrences->size(), 1);
  auto parentAndChildIndex = variableInExpressionOccurrences->at(0);
  ASSERT_EQ(parentAndChildIndex.nThChild_, 0);
  ASSERT_EQ(parentAndChildIndex.parent_, expr2.get());

  auto variableNotFound =
      groupBy.findGroupedVariable(expr3.get(), Variable{"?a"});
  auto variableNotFoundOccurrences =
      std::get_if<std::vector<GroupByImpl::ParentAndChildIndex>>(
          &variableNotFound);
  ASSERT_EQ(variableNotFoundOccurrences->size(), 0);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, countStarOptimizationWorksAsExpected) {
  using namespace sparqlExpression;
  auto* qec = getQec();

  std::shared_ptr expr1{makeCountStarExpression(false)};
  std::shared_ptr expr2{makeCountStarExpression(true)};

  auto makeIdTables = []() {
    std::vector<IdTable> idTables;
    idTables.push_back(makeIdTableFromVector({{Id::makeUndefined()}, {1}}));
    idTables.push_back(makeIdTableFromVector({{2}, {2}, {4}, {8}}));
    return idTables;
  };

  // Regular case that should get optimized, with and without lazy input
  {
    auto subtree = makeExecutionTree<ValuesForTesting>(
        qec, makeIdTables(),
        std::vector<std::optional<Variable>>{Variable{"?a"}}, true,
        std::vector<ColumnIndex>{});
    GroupByImpl groupBy{
        qec,
        {},
        {Alias{SparqlExpressionPimpl{std::shared_ptr{expr1}, "COUNT(*) AS ?x"},
               Variable{"?x"}}},
        std::move(subtree)};
    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(6)}}));
  }
  {
    auto subtree = makeExecutionTree<ValuesForTesting>(
        qec,
        makeIdTableFromVector({{Id::makeUndefined()}, {1}, {2}, {2}, {4}, {8}}),
        std::vector<std::optional<Variable>>{Variable{"?a"}}, false,
        std::vector<ColumnIndex>{}, makeLocalVocab(), std::nullopt, true);
    GroupByImpl groupBy{
        qec,
        {},
        {Alias{SparqlExpressionPimpl{std::shared_ptr{expr1}, "COUNT(*) AS ?x"},
               Variable{"?x"}}},
        std::move(subtree)};
    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(6)}}));
  }
  // Distinct should not be optimized
  {
    auto subtree = makeExecutionTree<ValuesForTesting>(
        qec, makeIdTables(),
        std::vector<std::optional<Variable>>{Variable{"?a"}}, true,
        std::vector<ColumnIndex>{0});
    GroupByImpl groupBy{qec,
                        {},
                        {Alias{SparqlExpressionPimpl{std::shared_ptr{expr2},
                                                     "COUNT(DISTINCT *) AS ?x"},
                               Variable{"?x"}}},
                        std::move(subtree)};
    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(5)}}));
  }
  // With variable name should also not be optimized
  {
    auto subtree = makeExecutionTree<ValuesForTesting>(
        qec, makeIdTables(),
        std::vector<std::optional<Variable>>{Variable{"?a"}}, true,
        std::vector<ColumnIndex>{0});
    GroupByImpl groupBy{
        qec,
        {},
        {Alias{makeCountPimpl(Variable{"?a"}, false), Variable{"?x"}}},
        std::move(subtree)};
    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(5)}}));
  }
  {
    auto subtree = makeExecutionTree<ValuesForTesting>(
        qec, makeIdTables(),
        std::vector<std::optional<Variable>>{Variable{"?a"}}, true,
        std::vector<ColumnIndex>{0});
    GroupByImpl groupBy{
        qec,
        {},
        {Alias{makeCountPimpl(Variable{"?a"}, true), Variable{"?x"}}},
        std::move(subtree)};
    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(4)}}));
  }
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, checkIfHashMapOptimizationPossible) {
  auto testFailure = [this](const auto& groupByVariables, const auto& aliases,
                            const auto& join, auto& aggregates) {
    auto groupBy = GroupByImpl{qec, groupByVariables, aliases, join};
    ASSERT_EQ(std::nullopt,
              groupBy.checkIfHashMapOptimizationPossible(aggregates));
  };

  auto testSuccess = [this](const auto& groupByVariables, const auto& aliases,
                            const auto& join, auto& aggregates) {
    auto groupBy = GroupByImpl{qec, groupByVariables, aliases, join};
    auto optimizedAggregateData =
        groupBy.checkIfHashMapOptimizationPossible(aggregates);
    ASSERT_TRUE(optimizedAggregateData.has_value());
  };

  std::vector<Variable> variablesXAndY{varX, varY};

  auto sortedColumns = colIndices({0});
  Tree subtreeWithSort =
      ::makeExecutionTree<Sort>(qec, validJoinWhenGroupingByX, sortedColumns);

  SparqlExpressionPimpl avgXPimpl = makeAvgPimpl(varX);
  SparqlExpressionPimpl avgDistinctXPimpl = makeAvgPimpl(varX, true);
  SparqlExpressionPimpl avgCountXPimpl = makeAvgCountPimpl(varX);
  SparqlExpressionPimpl minXPimpl = makeMinPimpl(varX);
  SparqlExpressionPimpl maxXPimpl = makeMaxPimpl(varX);
  SparqlExpressionPimpl sumXPimpl = makeSumPimpl(varX);
  SparqlExpressionPimpl sampleXPimpl = makeSamplePimpl(varX);

  std::vector<Alias> aliasesAvgX{Alias{avgXPimpl, Variable{"?avg"}}};
  std::vector<Alias> aliasesAvgDistinctX{
      Alias{avgDistinctXPimpl, Variable{"?avgDistinct"}}};
  std::vector<Alias> aliasesAvgCountX{
      Alias{avgCountXPimpl, Variable("?avgcount")}};
  std::vector<Alias> aliasesMinX{Alias{minXPimpl, Variable{"?minX"}}};
  std::vector<Alias> aliasesMaxX{Alias{maxXPimpl, Variable{"?maxX"}}};
  std::vector<Alias> aliasesSumX{Alias{sumXPimpl, Variable{"?sumX"}}};
  std::vector<Alias> aliasesSampleX{Alias{sampleXPimpl, Variable{"?sampleX"}}};

  std::vector<GroupByImpl::Aggregate> countAggregate = {{countXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> avgAggregate = {{avgXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> avgDistinctAggregate = {
      {avgDistinctXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> avgCountAggregate = {{avgCountXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> minAggregate = {{minXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> maxAggregate = {{maxXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> sumAggregate = {{sumXPimpl, 1}};
  std::vector<GroupByImpl::Aggregate> sampleAggregate = {{sampleXPimpl, 1}};

  // Enable optimization
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  // Top operation must be SORT
  testFailure(variablesOnlyX, aliasesAvgX, validJoinWhenGroupingByX,
              avgAggregate);
  // Can not be a nested aggregate
  testFailure(variablesOnlyX, aliasesAvgCountX, subtreeWithSort,
              avgCountAggregate);
  // Do not support distinct aggregates
  testFailure(variablesOnlyX, aliasesAvgDistinctX, subtreeWithSort,
              avgDistinctAggregate);
  // Optimization has to be enabled
  setRuntimeParameter<&RuntimeParameters::groupByHashMapEnabled_>(false);
  testFailure(variablesOnlyX, aliasesAvgX, subtreeWithSort, avgAggregate);

  // Support for MIN & MAX & SUM
  setRuntimeParameter<&RuntimeParameters::groupByHashMapEnabled_>(true);
  testSuccess(variablesOnlyX, aliasesMaxX, subtreeWithSort, maxAggregate);
  testSuccess(variablesOnlyX, aliasesMinX, subtreeWithSort, minAggregate);
  testSuccess(variablesOnlyX, aliasesSumX, subtreeWithSort, sumAggregate);
  testSuccess(variablesOnlyX, aliasesSampleX, subtreeWithSort, sampleAggregate);

  // Check details of data structure are correct.
  GroupByImpl groupBy{qec, variablesOnlyX, aliasesAvgX, subtreeWithSort};
  auto optimizedAggregateData =
      groupBy.checkIfHashMapOptimizationPossible(avgAggregate);
  ASSERT_TRUE(optimizedAggregateData.has_value());
  // Check aggregate alias is correct
  auto aggregateAlias = optimizedAggregateData->aggregateAliases_[0];
  ASSERT_EQ(aggregateAlias.expr_.getPimpl(), avgXPimpl.getPimpl());
  // Check aggregate info is correct
  auto aggregateInfo = aggregateAlias.aggregateInfo_[0];
  ASSERT_EQ(aggregateInfo.aggregateDataIndex_, 0);
  ASSERT_FALSE(aggregateInfo.parentAndIndex_.has_value());
  ASSERT_EQ(aggregateInfo.expr_, avgXPimpl.getPimpl());
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, correctResultForHashMapOptimization) {
  /* Setup query:
  SELECT ?x (AVG(?y) as ?avg) WHERE {
    ?z <is-a> ?x .
    ?z <is> ?y
  } GROUP BY ?x
 */
  Tree zxScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?z"}, iri("<is-a>"), Variable{"?x"}});
  Tree zyScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?z"}, iri("<is>"), Variable{"?y"}});
  Tree join = makeExecutionTree<Join>(qec, zxScan, zyScan, 0, 0);
  std::vector<ColumnIndex> sortedColumns = {1};

  SparqlExpressionPimpl avgYPimpl = makeAvgPimpl(varY);
  std::vector<Alias> aliasesAvgY{Alias{avgYPimpl, Variable{"?avg"}}};

  // Calculate result with optimization
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);
  GroupBy groupByWithOptimization{qec, variablesOnlyX, aliasesAvgY, join};
  auto resultWithOptimization = groupByWithOptimization.getResult();

  // Clear cache, calculate result without optimization
  qec->clearCacheUnpinnedOnly();
  setRuntimeParameter<&RuntimeParameters::groupByHashMapEnabled_>(false);
  GroupBy groupByWithoutOptimization{qec, variablesOnlyX, aliasesAvgY, join};
  auto resultWithoutOptimization = groupByWithoutOptimization.getResult();

  // Compare results, using debugString as the result only contains 2 rows
  ASSERT_EQ(resultWithOptimization->asDebugString(),
            resultWithoutOptimization->asDebugString());
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationLazyAndMaterializedInputs) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);
  /* Setup query:
  SELECT ?x (AVG(?y) as ?avg) WHERE {
    # explicitly defined subresult.
  } GROUP BY ?x
 */
  // Setup three unsorted input blocks. The first column will be the grouped
  // `?x`, and the second column the variable `?y` of which we compute the
  // average.
  auto runTest = [this](bool inputIsLazy) {
    std::vector<IdTable> tables;
    tables.push_back(makeIdTableFromVector({{3, 6}, {8, 27}, {5, 7}}, I));
    tables.push_back(makeIdTableFromVector({{8, 27}, {5, 9}}, I));
    tables.push_back(makeIdTableFromVector({{5, 2}, {3, 4}}, I));
    // The expected averages are as follows: (3 -> 5.0), (5 -> 6.0), (8
    // -> 27.0).
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(tables),
        std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"}});
    auto& values =
        dynamic_cast<ValuesForTesting&>(*subtree->getRootOperation());
    values.forceFullyMaterialized() = !inputIsLazy;

    SparqlExpressionPimpl avgYPimpl = makeAvgPimpl(varY);
    std::vector<Alias> aliasesAvgY{Alias{avgYPimpl, Variable{"?avg"}}};

    // Calculate result with optimization
    qec->getQueryTreeCache().clearAll();
    GroupBy groupBy{qec, variablesOnlyX, aliasesAvgY, std::move(subtree)};
    auto result = groupBy.computeResultOnlyForTesting();
    ASSERT_TRUE(result.isFullyMaterialized());
    EXPECT_THAT(
        result.idTableView(),
        matchesIdTableFromVector({{I(3), D(5)}, {I(5), D(6)}, {I(8), D(27)}}));
  };
  runTest(true);
  runTest(false);
}

// _____________________________________________________________________________
// An `EXISTS` inside a `GROUP BY` alias reads from a column that is constant
// within each group, so it has to be substituted like a grouped variable during
// the evaluation of the alias. This test checks that this works for all three
// variants of the group by (hash map optimization, lazy, and fully
// materialized), both for a top-level `EXISTS` and for an `EXISTS` nested
// inside another expression. We use a real `ExistsJoin` (built from a `VALUES`
// clause), so that column stripping (enabled by default) is exercised as well.
TEST_F(GroupByOptimizations, existsInGroupByAlias) {
  using namespace sparqlExpression;
  const auto T = Id::makeFromBool(true);
  const auto F = Id::makeFromBool(false);

  auto makeExistsArgument = [](const std::vector<Variable>& variables,
                               const std::vector<std::vector<int64_t>>& rows) {
    ParsedQuery pq{makeAllocator()};
    parsedQuery::Values valuesClause;
    valuesClause._inlineValues._variables = variables;
    for (const auto& row : rows) {
      valuesClause._inlineValues._values.push_back(
          ::ranges::to<std::vector<TripleComponent>>(row));
    }
    pq._rootGraphPattern._graphPatterns.emplace_back(std::move(valuesClause));
    for (const auto& variable : variables) {
      pq.registerVariableVisibleInQueryBody(variable);
    }
    pq.selectClause().setAsterisk();
    return pq;
  };

  // Creates the group by `SELECT ?x
  // (makeAliasExpression(EXISTS{existsArgument}) AS ?e) GROUP BY ?x` over the
  // given input. `inputSorted` and `inputLazy` (together with `hashMapEnabled`
  // in `runTest`) select the group-by variant.
  auto makeGroupBy = [&](const auto& makeAliasExpression,
                         ParsedQuery existsArgument,
                         std::vector<std::optional<Variable>> inputVariables,
                         const VectorTable& inputTable, bool inputSorted,
                         bool inputLazy) {
    auto exists = std::make_unique<ExistsExpression>(std::move(existsArgument));
    Alias alias{
        SparqlExpressionPimpl{makeAliasExpression(std::move(exists)), "alias"},
        Variable{"?e"}};

    std::vector<ColumnIndex> sortedColumns;
    if (inputSorted) {
      sortedColumns.push_back(0);
    }
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector(inputTable, I), std::move(inputVariables),
        false, sortedColumns);
    dynamic_cast<ValuesForTesting&>(*subtree->getRootOperation())
        .forceFullyMaterialized() = !inputLazy;

    return std::make_unique<GroupByImpl>(qec, variablesOnlyX,
                                         std::vector<Alias>{std::move(alias)},
                                         std::move(subtree));
  };

  // Runs the group by created by `makeGroupBy` (see above) and checks that the
  // result equals `expected`.
  auto runTest = [&](const auto& makeAliasExpression,
                     ParsedQuery existsArgument,
                     std::vector<std::optional<Variable>> inputVariables,
                     const VectorTable& inputTable, bool hashMapEnabled,
                     bool inputSorted, bool inputLazy,
                     const VectorTable& expected) {
    auto hashMapCleanup =
        setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
            hashMapEnabled);
    qec->getQueryTreeCache().clearAll();

    auto groupBy = makeGroupBy(makeAliasExpression, std::move(existsArgument),
                               std::move(inputVariables), inputTable,
                               inputSorted, inputLazy);
    auto result = groupBy->computeResultOnlyForTesting(false);
    ASSERT_TRUE(result.isFullyMaterialized());
    EXPECT_THAT(result.idTableView(), matchesIdTableFromVector(expected));
  };

  auto identity = [](auto exists) {
    return SparqlExpression::Ptr{std::move(exists)};
  };
  auto negate = [](auto exists) {
    return makeUnaryNegateExpression(std::move(exists));
  };

  // The default input: a single grouped column `?x = {1, 1, 1, 2, 2, 3}`.
  std::vector<std::optional<Variable>> inputX{varX};
  VectorTable tableX{{1}, {1}, {1}, {2}, {2}, {3}};

  // Correlated `EXISTS` on the grouped variable: the value varies per group
  // (`?x == 1` and `?x == 3` exist). The sorted input keeps the `ExistsJoin`
  // output sorted on `?x` (so no `Sort` is inserted and the hash map
  // optimization does not apply); we thus reach the lazy and the fully
  // materialized (sequential) variants.
  // Lazy group by:
  runTest(identity, makeExistsArgument({varX}, {{1}, {3}}), inputX, tableX,
          false, true, true, {{I(1), T}, {I(2), F}, {I(3), T}});
  // Fully materialized (sequential) group by:
  runTest(identity, makeExistsArgument({varX}, {{1}, {3}}), inputX, tableX,
          false, true, false, {{I(1), T}, {I(2), F}, {I(3), T}});
  // Nested `!EXISTS`, which exercises the substitution of the `EXISTS` inside a
  // larger expression:
  runTest(negate, makeExistsArgument({varX}, {{1}, {3}}), inputX, tableX, false,
          true, true, {{I(1), F}, {I(2), T}, {I(3), F}});

  // Uncorrelated `EXISTS` (its body shares no variable with the outer query):
  // the value is constant for all groups. The unsorted input forces a `Sort`,
  // which enables the hash map optimization.
  runTest(identity, makeExistsArgument({Variable{"?w"}}, {{1}}), inputX, tableX,
          true, false, false, {{I(1), T}, {I(2), T}, {I(3), T}});

  // Edge case: the body of the `EXISTS` has multiple variables, but only `?x`
  // is correlated with the outer query, while the value of the novel variable
  // `?c` is irrelevant. The outer query has an additional non-grouped variable
  // `?y` that is not used by the `EXISTS`. So the `EXISTS` is `true` exactly
  // for the groups whose `?x` appears in the body (here `?x == 1`).
  const std::vector<std::optional<Variable>> inputXY{varX, varY};
  const VectorTable tableXY{{1, 10}, {1, 11}, {2, 12}};
  auto multiVarBody = [&] {
    return makeExistsArgument({varX, Variable{"?c"}}, {{1, 999}});
  };
  // Lazy group by:
  runTest(identity, multiVarBody(), inputXY, tableXY, false, true, true,
          {{I(1), T}, {I(2), F}});
  // Fully materialized (sequential) group by:
  runTest(identity, multiVarBody(), inputXY, tableXY, false, true, false,
          {{I(1), T}, {I(2), F}});

  // An `EXISTS` that is correlated with a non-grouped variable (here `?y`) is
  // rejected, because the SPARQL standard doesn't clearly define the semantics
  // of this case.
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeGroupBy(
          identity,
          makeExistsArgument({varX, varY, Variable{"?c"}}, {{1, 999, 999}}),
          inputXY, tableXY, true, true),
      ::testing::HasSubstr(
          "The EXISTS in the expression (alias as ?e) uses the variable ?y "
          "from the query body, but this variable is not part of the GROUP "
          "BY."));
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, correctResultForHashMapOptimizationForCountStar) {
  /* Setup query:
  SELECT ?x (COUNT(*) as ?c) WHERE {
    ?z <is-a> ?x .
    ?z <is> ?y
  } GROUP BY ?x
 */
  Tree zxScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?z"}, iri("<is-a>"), Variable{"?x"}});
  Tree zyScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?z"}, iri("<is>"), Variable{"?y"}});
  Tree join = makeExecutionTree<Join>(qec, zxScan, zyScan, 0, 0);
  std::vector<ColumnIndex> sortedColumns = {1};

  SparqlExpressionPimpl countStarPimpl{makeCountStarExpression(false),
                                       "COUNT(*) as ?c"};
  std::vector<Alias> aliasesCountStar{Alias{countStarPimpl, Variable{"?c"}}};

  // Calculate result with optimization
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);
  GroupBy groupByWithOptimization{qec, variablesOnlyX, aliasesCountStar, join};
  auto resultWithOptimization = groupByWithOptimization.getResult();

  // Clear cache, calculate result without optimization
  qec->clearCacheUnpinnedOnly();
  setRuntimeParameter<&RuntimeParameters::groupByHashMapEnabled_>(false);
  GroupBy groupByWithoutOptimization{qec, variablesOnlyX, aliasesCountStar,
                                     join};
  auto resultWithoutOptimization = groupByWithoutOptimization.getResult();

  // Compare results, using debugString as the result only contains 2 rows
  ASSERT_EQ(resultWithOptimization->asDebugString(),
            resultWithoutOptimization->asDebugString());
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations,
       correctResultForHashMapOptimizationMultipleVariablesInExpression) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  // SELECT (?b + AVG(?c) as ?x) (?a AS ?y) WHERE {
  //   VALUES (?a ?b ?c) { (1.0 2.0 3.0) (1.0 2.0 4.0) (2.0 2.0 5.0)}
  // } GROUP BY ?a ?b
  Variable varA = Variable{"?a"};
  Variable varB = Variable{"?b"};
  Variable varC = Variable{"?c"};
  Variable varY = Variable{"?y"};

  input._variables = std::vector{varA, varB, varC};
  input._values.push_back(std::vector{TC(1.0), TC(2.0), TC(3.0)});
  input._values.push_back(std::vector{TC(1.0), TC(2.0), TC(4.0)});
  input._values.push_back(std::vector{TC(2.0), TC(2.0), TC(5.0)});
  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(?b + AVG(?c) as ?x)`.
  auto expr = makeAddExpression(
      makeVariableExpression(varB),
      std::make_unique<AvgExpression>(false, makeVariableExpression(varC)));
  auto alias =
      Alias{SparqlExpressionPimpl{std::move(expr), "AVG(?c)"}, Variable{"?x"}};

  // Create `Alias` object for (?a as ?y)
  auto alias2 = Alias{makeVariablePimpl(varA), Variable{"?y"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}, Variable{"?b"}},
                  {std::move(alias), std::move(alias2)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?b"}, {1, AlwaysDefined}},
                               {Variable{"?x"}, {2, PossiblyUndefined}},
                               {Variable{"?y"}, {3, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected = makeIdTableFromVector(
      {{d(1), d(2), d(5.5), d(1)}, {d(2), d(2), d(7.0), d(2.0)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations,
       correctResultForHashMapOptimizationMultipleVariables) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  // SELECT (AVG(?c) as ?x) WHERE {
  //   VALUES (?a ?b ?c) { (1.0 2.0 3.0) (1.0 2.0 4.0) (2.0 2.0 5.0)}
  // } GROUP BY ?a ?b
  Variable varA = Variable{"?a"};
  Variable varB = Variable{"?b"};
  Variable varC = Variable{"?c"};

  input._variables = std::vector{varA, varB, varC};
  input._values.push_back(std::vector{TC(2.0), TC(2.0), TC(5.0)});
  input._values.push_back(std::vector{TC(1.0), TC(2.0), TC(3.0)});
  input._values.push_back(std::vector{TC(1.0), TC(2.0), TC(4.0)});
  input._values.push_back(std::vector{TC(4.0), TC(1.0), TC(42.0)});

  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(AVG(?c) as ?x)`.
  auto expr =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varC));
  auto alias =
      Alias{SparqlExpressionPimpl{std::move(expr), "AVG(?c)"}, Variable{"?x"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}, Variable{"?b"}},
                  {std::move(alias)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?b"}, {1, AlwaysDefined}},
                               {Variable{"?x"}, {2, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected = makeIdTableFromVector(
      {{d(1), d(2), d(3.5)}, {d(2), d(2), d(5.0)}, {d(4), d(1), d(42.0)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations,
       correctResultForHashMapOptimizationMultipleVariablesOutOfOrder) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  // SELECT (AVG(?b) as ?x) WHERE {
  //   VALUES (?a ?b ?c) { ... }
  // } GROUP BY ?a ?c
  Variable varA = Variable{"?a"};
  Variable varB = Variable{"?b"};
  Variable varC = Variable{"?c"};

  input._variables = std::vector{varA, varB, varC};
  input._values.push_back(std::vector{TC(2.0), TC(5.0), TC(2.0)});
  input._values.push_back(std::vector{TC(1.0), TC(3.0), TC(2.0)});
  input._values.push_back(std::vector{TC(1.0), TC(4.0), TC(2.0)});
  input._values.push_back(std::vector{TC(4.0), TC(42.0), TC(1.0)});

  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(AVG(?b) as ?x)`.
  auto expr =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varB));
  auto alias =
      Alias{SparqlExpressionPimpl{std::move(expr), "AVG(?b)"}, Variable{"?x"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}, Variable{"?c"}},
                  {std::move(alias)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?c"}, {1, AlwaysDefined}},
                               {Variable{"?x"}, {2, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected = makeIdTableFromVector(
      {{d(1), d(2), d(3.5)}, {d(2), d(2), d(5.0)}, {d(4), d(1), d(42.0)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, correctResultForHashMapOptimizationManyVariables) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  // SELECT (AVG(?g) as ?x) WHERE {
  //   VALUES (?a ?b ?c ?d ?e ?f ?g) { ... }
  // } GROUP BY ?a ?b ?c ?d ?e ?f
  Variable varA = Variable{"?a"};
  Variable varB = Variable{"?b"};
  Variable varC = Variable{"?c"};
  Variable varD = Variable{"?d"};
  Variable varE = Variable{"?e"};
  Variable varF = Variable{"?f"};
  Variable varG = Variable{"?g"};

  input._variables = std::vector{varA, varB, varC, varD, varE, varF, varG};
  input._values.push_back(std::vector{TC(2.0), TC(2.0), TC(2.0), TC(2.0),
                                      TC(2.0), TC(5.0), TC(5.0)});
  input._values.push_back(std::vector{TC(1.0), TC(2.0), TC(2.0), TC(2.0),
                                      TC(2.0), TC(5.0), TC(5.0)});
  input._values.push_back(std::vector{TC(1.0), TC(2.0), TC(2.0), TC(2.0),
                                      TC(2.0), TC(5.0), TC(3.0)});
  input._values.push_back(std::vector{TC(4.0), TC(1.0), TC(2.0), TC(2.0),
                                      TC(2.0), TC(5.0), TC(2.0)});

  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(AVG(?c) as ?x)`.
  auto expr =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varG));
  auto alias =
      Alias{SparqlExpressionPimpl{std::move(expr), "AVG(?g)"}, Variable{"?x"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}, Variable{"?b"}, Variable{"?c"},
                   Variable{"?d"}, Variable{"?e"}, Variable{"?f"}},
                  {std::move(alias)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?b"}, {1, AlwaysDefined}},
                               {Variable{"?c"}, {2, AlwaysDefined}},
                               {Variable{"?d"}, {3, AlwaysDefined}},
                               {Variable{"?e"}, {4, AlwaysDefined}},
                               {Variable{"?f"}, {5, AlwaysDefined}},
                               {Variable{"?x"}, {6, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected =
      makeIdTableFromVector({{d(1), d(2), d(2), d(2), d(2), d(5), d(4)},
                             {d(2), d(2), d(2), d(2), d(2), d(5), d(5)},
                             {d(4), d(1), d(2), d(2), d(2), d(5), d(2)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationGroupedVariable) {
  // Make sure we are calculating the correct result when a grouped variable
  // occurs in an expression.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  // SELECT (?a AS ?x) (?a + COUNT(?b) AS ?y) (?x + AVG(?b) as ?z) WHERE {
  //   VALUES (?a ?b) { (1.0 3.0) (1.0 7.0) (5.0 4.0)}
  // } GROUP BY ?a
  Variable varA = Variable{"?a"};
  Variable varX = Variable{"?x"};
  Variable varB = Variable{"?b"};

  input._variables = std::vector{varA, varB};
  input._values.push_back(std::vector{TC(1.0), TC(3.0)});
  input._values.push_back(std::vector{TC(1.0), TC(7.0)});
  input._values.push_back(std::vector{TC(5.0), TC(4.0)});
  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(?a as ?x)`.
  auto expr1 = makeVariableExpression(varA);
  auto alias1 =
      Alias{SparqlExpressionPimpl{std::move(expr1), "?a"}, Variable{"?x"}};

  // Create `Alias` object for `(?a + COUNT(?b) AS ?y)`.
  auto expr2 = makeAddExpression(
      makeVariableExpression(varA),
      std::make_unique<CountExpression>(false, makeVariableExpression(varB)));
  auto alias2 = Alias{SparqlExpressionPimpl{std::move(expr2), "?a + COUNT(?b)"},
                      Variable{"?y"}};

  // Create `Alias` object for `(?x + AVG(?b) as ?z)`.
  auto expr3 = makeAddExpression(
      makeVariableExpression(varX),
      std::make_unique<AvgExpression>(false, makeVariableExpression(varB)));
  auto alias3 = Alias{SparqlExpressionPimpl{std::move(expr3), "?x + AVG(?b)"},
                      Variable{"?z"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}},
                  {std::move(alias1), std::move(alias2), std::move(alias3)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?x"}, {1, PossiblyUndefined}},
                               {Variable{"?y"}, {2, PossiblyUndefined}},
                               {Variable{"?z"}, {3, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected = makeIdTableFromVector(
      {{d(1), d(1), d(3), d(6)}, {d(5), d(5), d(6), d(9)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationMinMaxSum) {
  // Test for support of min, max and sum when using the HashMap optimization.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  // SELECT (MIN(?b) as ?x) (MAX(?b) as ?z) (SUM(?b) as ?w) WHERE {
  //   VALUES (?a ?b) { (1.0 3.0) (1.0 7.0) (5.0 4.0)}
  // } GROUP BY ?a
  Variable varA = Variable{"?a"};
  Variable varX = Variable{"?x"};
  Variable varB = Variable{"?b"};
  Variable varZ = Variable{"?z"};
  Variable varW = Variable{"?w"};

  input._variables = std::vector{varA, varB};
  input._values.push_back(std::vector{TC(1.0), TC(42)});
  input._values.push_back(std::vector{TC(1.0), TC(9.0)});
  input._values.push_back(std::vector{TC(1.0), TC(3)});
  input._values.push_back(std::vector{TC(3.0), TC(13.37)});
  input._values.push_back(std::vector{TC(3.0), TC(1.0)});
  input._values.push_back(std::vector{TC(3.0), TC(4.0)});
  input._values.push_back(std::vector<TripleComponent>{TC(4.0), TC::UNDEF{}});
  auto qec = ad_utility::testing::getQec();
  auto values = ad_utility::makeExecutionTree<Values>(qec, input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(MIN(?b) as ?x)`.
  auto expr1 =
      std::make_unique<MinExpression>(false, makeVariableExpression(varB));
  auto alias1 =
      Alias{SparqlExpressionPimpl{std::move(expr1), "MIN(?b)"}, Variable{"?x"}};

  // Create `Alias` object for `(MAX(?b) as ?z)`.
  auto expr2 =
      std::make_unique<MaxExpression>(false, makeVariableExpression(varB));
  auto alias2 =
      Alias{SparqlExpressionPimpl{std::move(expr2), "MAX(?b)"}, Variable{"?z"}};

  // Create `Alias` object for `(SUM(?b) as ?w)`.
  auto expr3 =
      std::make_unique<SumExpression>(false, makeVariableExpression(varB));
  auto alias3 =
      Alias{SparqlExpressionPimpl{std::move(expr3), "SUM(?b)"}, Variable{"?w"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}},
                  {std::move(alias1), std::move(alias2), std::move(alias3)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  auto i = IntId;
  auto undef = ValueId::makeUndefined();
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?x"}, {1, PossiblyUndefined}},
                               {Variable{"?z"}, {2, PossiblyUndefined}},
                               {Variable{"?w"}, {3, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  // The sum `13.37 + 1.0 + 4.0` differs from the double `18.37` in the lowest
  // bit of the mantissa. The legacy `Id` drops that bit, the split `Id` keeps
  // it, so the expected value is spelled as the sum (the same in every
  // summation order).
  auto expected =
      makeIdTableFromVector({{d(1), i(3), i(42), d(54)},
                             {d(3), d(1), d(13.37), d(13.37 + 1.0 + 4.0)},
                             {d(4), undef, undef, undef}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationMinMaxSumIntegers) {
  // Test for support of min, max and sum when using the HashMap optimization.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  // SELECT (MIN(?b) as ?x) (MAX(?b) as ?z) (SUM(?b) as ?w) WHERE {
  //   VALUES (?a ?b) { (1.0 3.0) (1.0 7.0) (5.0 4.0)}
  // } GROUP BY ?a
  Variable varA = Variable{"?a"};
  Variable varX = Variable{"?x"};
  Variable varB = Variable{"?b"};
  Variable varZ = Variable{"?z"};
  Variable varW = Variable{"?w"};

  auto qec = ad_utility::testing::getQec();
  IdTable testTable{qec->getAllocator()};
  testTable.setNumColumns(2);
  testTable.resize(6);
  std::vector<uint64_t> firstColumn{1, 1, 1, 3, 3, 3};
  std::vector<uint64_t> secondColumn{42, 9, 3, 13, 1, 4};
  std::vector<std::optional<Variable>> variables = {Variable{"?a"},
                                                    Variable{"?b"}};

  auto firstTableColumn = testTable.getColumn(0);
  auto secondTableColumn = testTable.getColumn(1);

  auto unsignedLongToValueId = [](uint64_t value) {
    return ValueId::makeFromInt(static_cast<int64_t>(value));
  };
  ql::ranges::transform(firstColumn.begin(), firstColumn.end(),
                        firstTableColumn.begin(), unsignedLongToValueId);
  ql::ranges::transform(secondColumn.begin(), secondColumn.end(),
                        secondTableColumn.begin(), unsignedLongToValueId);

  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, std::move(testTable), variables, false);

  using namespace sparqlExpression;

  // Create `Alias` object for `(MIN(?b) as ?x)`.
  auto expr1 =
      std::make_unique<MinExpression>(false, makeVariableExpression(varB));
  auto alias1 =
      Alias{SparqlExpressionPimpl{std::move(expr1), "MIN(?b)"}, Variable{"?x"}};

  // Create `Alias` object for `(MAX(?b) as ?z)`.
  auto expr2 =
      std::make_unique<MaxExpression>(false, makeVariableExpression(varB));
  auto alias2 =
      Alias{SparqlExpressionPimpl{std::move(expr2), "MAX(?b)"}, Variable{"?z"}};

  // Create `Alias` object for `(SUM(?b) as ?w)`.
  auto expr3 =
      std::make_unique<SumExpression>(false, makeVariableExpression(varB));
  auto alias3 =
      Alias{SparqlExpressionPimpl{std::move(expr3), "SUM(?b)"}, Variable{"?w"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}},
                  {std::move(alias1), std::move(alias2), std::move(alias3)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto i = IntId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?x"}, {1, PossiblyUndefined}},
                               {Variable{"?z"}, {2, PossiblyUndefined}},
                               {Variable{"?w"}, {3, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected = makeIdTableFromVector(
      {{i(1), i(3), i(42), i(54)}, {i(3), i(1), i(13), i(18)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationGroupConcatIndex) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  std::string turtleInput =
      "<x> <label> \"C\" . <x> <label> \"B\" . <x> <label> \"A\" . "
      "<y> <label> \"g\" . <y> <label> \"f\" . <y> <label> \"h\"";

  QueryExecutionContext* qec = getQec(turtleInput);

  Tree xyScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{varX, iri("<label>"), varY});

  // Optimization will not be used if subtree is not sort
  auto sortedColumns = colIndices({0});
  Tree subtreeWithSort = ::makeExecutionTree<Sort>(qec, xyScan, sortedColumns);

  auto groupConcatExpression1 = makeGroupConcatPimpl(varY);
  auto aliasGC1 = Alias{groupConcatExpression1, varZ};

  auto varW = Variable{"?w"};
  auto groupConcatExpression2 = makeGroupConcatPimpl(varY, ",");
  auto aliasGC2 = Alias{groupConcatExpression2, varW};

  // SELECT (GROUP_CONCAT(?y) as ?z) (GROUP_CONCAT(?y;separator=",") as ?w)
  // WHERE {...} GROUP BY ?x
  GroupBy groupBy{qec, variablesOnlyX, {aliasGC1, aliasGC2}, subtreeWithSort};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  auto getId = makeGetId(qec->getIndex());
  const auto& localVocabContext = qec->getLocalVocabContext();
  auto getLocalVocabId = [&result,
                          &localVocabContext](const std::string& word) {
    return getLocalVocabIdFromVocab(result->localVocab(), word,
                                    localVocabContext);
  };

  auto expected = makeIdTableFromVector(
      {{getId("<x>"), getLocalVocabId("A B C"), getLocalVocabId("A,B,C")},
       {getId("<y>"), getLocalVocabId("f g h"), getLocalVocabId("f,g,h")}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationGroupConcatLocalVocab) {
  // Test for support of min, max and sum when using the HashMap optimization.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  parsedQuery::SparqlValues input;
  using TC = TripleComponent;

  input._variables = std::vector{varX, varY};
  input._values.push_back(std::vector{TC(1.0), TC{lit("B")}});
  input._values.push_back(std::vector{TC(1.0), TC{lit("A")}});
  input._values.push_back(std::vector{TC(1.0), TC{lit("C")}});
  input._values.push_back(std::vector{TC(3.0), TC{lit("g")}});
  input._values.push_back(std::vector{TC(3.0), TC{lit("h")}});
  input._values.push_back(std::vector{TC(3.0), TC{lit("f")}});
  auto qec = ad_utility::testing::getQec();
  auto values = ad_utility::makeExecutionTree<Values>(qec, input);

  auto groupConcatExpression1 = makeGroupConcatPimpl(varY);
  auto aliasGC1 = Alias{groupConcatExpression1, varZ};

  auto varW = Variable{"?w"};
  auto groupConcatExpression2 = makeGroupConcatPimpl(varY, ",");
  auto aliasGC2 = Alias{groupConcatExpression2, varW};

  GroupBy groupBy{qec, variablesOnlyX, {aliasGC1, aliasGC2}, std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  auto getId = makeGetId(qec->getIndex());
  auto d = DoubleId;
  auto getLocalVocabId = [&result, qec](const std::string& word) {
    return getLocalVocabIdFromVocab(result->localVocab(), word,
                                    qec->getLocalVocabContext());
  };

  auto expected = makeIdTableFromVector(
      {{d(1), getLocalVocabId("B A C"), getLocalVocabId("B,A,C")},
       {d(3), getLocalVocabId("g h f"), getLocalVocabId("g,h,f")}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationMinMaxIndex) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  std::string turtleInput =
      "<x> <label> \"C\" . <x> <label> \"B\" . <x> <label> \"A\" . "
      "<y> <label> \"g\" . <y> <label> \"f\" . <y> <label> \"h\"";

  QueryExecutionContext* qec = getQec(turtleInput);

  Tree xyScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{varX, iri("<label>"), varY});

  // Optimization will not be used if subtree is not sort
  auto sortedColumns = colIndices({0});
  Tree subtreeWithSort = ::makeExecutionTree<Sort>(qec, xyScan, sortedColumns);

  auto minExpression = makeMinPimpl(varY);
  auto aliasMin = Alias{minExpression, varZ};

  auto varW = Variable{"?w"};
  auto maxExpression = makeMaxPimpl(varY);
  auto aliasMax = Alias{maxExpression, varW};

  // SELECT (MIN(?y) as ?z) (MAX(?y) as ?w) WHERE {...} GROUP BY ?x
  GroupBy groupBy{qec, variablesOnlyX, {aliasMin, aliasMax}, subtreeWithSort};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  auto getId = makeGetId(qec->getIndex());

  auto expected =
      makeIdTableFromVector({{getId("<x>"), getId("\"A\""), getId("\"C\"")},
                             {getId("<y>"), getId("\"f\""), getId("\"h\"")}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, hashMapOptimizationNonTrivial) {
  // Test to make sure that non-trivial nested expressions are supported.
  /* Setup query:
  SELECT ?x (AVG(?y) as ?avg)
            (?avg + ((2 * COUNT(?y)) * AVG(4 * ?y)) as ?complexAvg)
            (5.0 as ?const) (42.0 as ?const2) (13.37 as ?const3)
            (?const + ?const2 + ?const3 + AVG(?y) + AVG(?y) + AVG(?y) as ?sth)
            WHERE {
    ?z <is-a> ?x .
    ?z <is> ?y
  } GROUP BY ?x
  */

  Tree zxScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?z"}, iri("<is-a>"), Variable{"?x"}});
  Tree zyScan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?z"}, iri("<is>"), Variable{"?y"}});
  Tree join = makeExecutionTree<Join>(qec, zxScan, zyScan, 0, 0);
  auto sortedColumns = colIndices({1});
  Tree sortedJoin = ::makeExecutionTree<Sort>(qec, join, sortedColumns);

  // (AVG(?y) as ?avg)
  Variable varAvg{"?avg"};
  SparqlExpressionPimpl avgYPimpl = makeAvgPimpl(varY);

  // (?avg + ((2 * COUNT(?y)) * AVG(4 * ?y)) as ?complexAvg)
  auto fourTimesYExpr = makeMultiplyExpression(makeLiteralDoubleExpr(4.0),
                                               makeVariableExpression(varY));
  auto avgFourTimesYExpr =
      std::make_unique<AvgExpression>(false, std::move(fourTimesYExpr));
  auto countYExpr =
      std::make_unique<CountExpression>(false, makeVariableExpression(varY));
  auto twoTimesCountYExpr =
      makeMultiplyExpression(makeLiteralDoubleExpr(2.0), std::move(countYExpr));
  auto twoTimesCountY_times_avgFourTimesYExpr = makeMultiplyExpression(
      std::move(twoTimesCountYExpr), std::move(avgFourTimesYExpr));
  auto avgY_plus_twoTimesCountY_times_avgFourTimesYExpr =
      makeAddExpression(makeVariableExpression(varAvg),
                        std::move(twoTimesCountY_times_avgFourTimesYExpr));
  SparqlExpressionPimpl avgY_plus_twoTimesCountY_times_avgFourTimesYPimpl(
      std::move(avgY_plus_twoTimesCountY_times_avgFourTimesYExpr),
      "(?avg + ((2 * AVG(?y)) * AVG(4 * ?y)) as ?complexAvg)");

  // (5.0 as ?const) (42.0 as ?const2) (13.37 as ?const3)
  Variable varConst = Variable{"?const"};
  SparqlExpressionPimpl constantFive = makeLiteralDoublePimpl(5.0);
  Variable varConst2 = Variable{"?const2"};
  SparqlExpressionPimpl constantFortyTwo = makeLiteralDoublePimpl(42.0);
  Variable varConst3 = Variable{"?const3"};
  SparqlExpressionPimpl constantLeet = makeLiteralDoublePimpl(13.37);

  // (?const + ?const2 + ?const3 + AVG(?y) + AVG(?y) + AVG(?y) as ?sth)
  auto constPlusConst2 = makeAddExpression(makeVariableExpression(varConst),
                                           makeVariableExpression(varConst2));
  auto constPlusConst2PlusConst3 = makeAddExpression(
      std::move(constPlusConst2), makeVariableExpression(varConst3));
  auto avgY1 =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varY));
  auto constPusConst2PlusConst3PlusAvgY =
      makeAddExpression(std::move(constPlusConst2PlusConst3), std::move(avgY1));
  auto avgY2 =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varY));
  auto constPlusConst2PlusConst3PlusAvgYPlusAvgY = makeAddExpression(
      std::move(constPusConst2PlusConst3PlusAvgY), std::move(avgY2));
  auto avgY3 =
      std::make_unique<AvgExpression>(false, makeVariableExpression(varY));
  auto constPlusEtc = makeAddExpression(
      std::move(constPlusConst2PlusConst3PlusAvgYPlusAvgY), std::move(avgY3));
  SparqlExpressionPimpl constPlusEtcPimpl(
      std::move(constPlusEtc),
      "?const + ?const2 + ?const3 + AVG(?y) + AVG(?y) + AVG(?y)");

  std::vector<Alias> aliasesAvgY{
      Alias{avgYPimpl, varAvg},
      Alias{avgY_plus_twoTimesCountY_times_avgFourTimesYPimpl,
            Variable{"?complexAvg"}},
      Alias{constantFive, varConst},
      Alias{constantFortyTwo, varConst2},
      Alias{constantLeet, varConst3},
      Alias{constPlusEtcPimpl, Variable{"?sth"}}};

  // Clear cache, calculate result without optimization
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);
  GroupBy groupByWithoutOptimization{qec, variablesOnlyX, aliasesAvgY,
                                     sortedJoin};
  auto resultWithoutOptimization = groupByWithoutOptimization.getResult();

  // Calculate result with optimization, after calculating it without,
  // since optimization changes tree
  qec->clearCacheUnpinnedOnly();
  setRuntimeParameter<&RuntimeParameters::groupByHashMapEnabled_>(true);
  GroupBy groupByWithOptimization{qec, variablesOnlyX, aliasesAvgY, sortedJoin};
  auto resultWithOptimization = groupByWithOptimization.getResult();

  // Compare results, using debugString as the result only contains 2 rows
  ASSERT_EQ(resultWithOptimization->asDebugString(),
            resultWithoutOptimization->asDebugString());
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, checkIfJoinWithFullScan) {
  // Assert that a Group by, that is constructed from the given arguments,
  // can not perform the `OptimizedAggregateOnJoinChild` optimization.
  auto testFailure = [this](const auto& groupByVariables, const auto& aliases,
                            const auto& join) {
    auto groupBy = GroupByImpl{qec, groupByVariables, aliases, join};
    ASSERT_EQ(std::nullopt,
              groupBy.checkIfJoinWithFullScan(getOperation(join)));
  };

  // Must have exactly one variable to group by.
  testFailure(emptyVariables, aliasesCountX, validJoinWhenGroupingByX);
  // Must have exactly one alias.
  testFailure(variablesOnlyX, emptyAliases, validJoinWhenGroupingByX);
  // The single alias must be a `COUNT`.
  testFailure(variablesOnlyX, aliasesXAsV, validJoinWhenGroupingByX);
  // The count must not be distinct.
  testFailure(variablesOnlyX, aliasesCountDistinctX, validJoinWhenGroupingByX);

  // Neither of the join children is a three variable triple
  testFailure(variablesOnlyX, aliasesCountX, invalidJoin);

  // The join is not on the GROUPED Variable.
  testFailure(variablesOnlyY, aliasesCountX, validJoinWhenGroupingByX);

  // The join must have a single join column.
  auto multiColumnJoin = makeExecutionTree<Join>(
      qec, xyScan, xyzScanSortedByX,
      QueryExecutionTree::getJoinColumns(*xyScan, *xyzScanSortedByX));
  ASSERT_EQ(getOperation(multiColumnJoin).getJoinColumns().size(), 2);
  testFailure(variablesOnlyX, aliasesCountX, multiColumnJoin);

  // Everything is valid for the following example.
  GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountX,
                      validJoinWhenGroupingByX};
  auto optimizedAggregateData =
      groupBy.checkIfJoinWithFullScan(getOperation(validJoinWhenGroupingByX));
  ASSERT_TRUE(optimizedAggregateData.has_value());
  ASSERT_EQ(&optimizedAggregateData->otherSubtree_, xScan.get());
  ASSERT_EQ(optimizedAggregateData->permutation_.permutation(),
            Permutation::SPO);
  ASSERT_EQ(optimizedAggregateData->permutation_.permutationType(),
            Permutation::Type::NORMAL);
  ASSERT_EQ(optimizedAggregateData->subtreeColumnIndex_, 0);
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, computeGroupByForJoinWithFullScan) {
  {
    // One of the invalid cases from the previous test.
    GroupBy invalidForOptimizationPimpl{qec, emptyVariables, aliasesCountX,
                                        validJoinWhenGroupingByX};
    auto& invalidForOptimization = invalidForOptimizationPimpl.getImpl();
    EXPECT_EQ(std::nullopt,
              invalidForOptimization.computeGroupByForJoinWithFullScan());

    // The join cannot have a `LIMIT` or `OFFSET` for this optimization.
    auto join =
        makeExecutionTree<Join>(qec, xyzScanSortedByX, xyzScanSortedByX, 0, 0);
    join->applyLimitOffset({1}, false);
    GroupByImpl joinHasLimitAndOffset{qec, variablesOnlyX, aliasesCountX,
                                      std::move(join)};
    EXPECT_EQ(std::nullopt,
              joinHasLimitAndOffset.computeGroupByForJoinWithFullScan());

    // The child of the GROUP BY is not a join, so this is also
    // invalid.
    GroupBy invalidGroupBy2Pimpl{qec, variablesOnlyX, emptyAliases, xScan};
    auto& invalidGroupBy2 = invalidGroupBy2Pimpl.getImpl();
    EXPECT_EQ(std::nullopt,
              invalidGroupBy2.computeGroupByForJoinWithFullScan());
  }

  // `chooseInterface == true` means "use the dedicated
  // `computeGroupByForJoinWithFullScan` method", `chooseInterface == false`
  // means use the general `computeOptimizedGroupByIfPossible` function.
  using ad_utility::source_location;
  auto testWithBothInterfaces = [&](bool chooseInterface,
                                    source_location l =
                                        AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto getId = makeGetId(qec->getIndex());
    Id idOfX = getId("<x>");
    Id idOfY = getId("<y>");
    // Set up a `VALUES` clause with three values for `?x`, two of which
    // (`<x>` and `<y>`) actually appear in the test knowledge graph.
    parsedQuery::SparqlValues sparqlValues;
    sparqlValues._variables.push_back(varX);
    sparqlValues._values.emplace_back(std::vector{TripleComponent{iri("<x>")}});
    sparqlValues._values.emplace_back(
        std::vector{TripleComponent{iri("<xa>")}});
    sparqlValues._values.emplace_back(std::vector{TripleComponent{iri("<y>")}});
    auto values = makeExecutionTree<Values>(qec, sparqlValues);
    // Set up a GROUP BY operation for which the optimization can be applied.
    // The last two arguments of the `Join` constructor are the indices of the
    // join columns.
    auto join = makeExecutionTree<Join>(qec, values, xyzScanSortedByX, 0, 0);
    GroupByImpl validForOptimization{qec, variablesOnlyX, aliasesCountX, join};
    auto optional =
        chooseInterface
            ? validForOptimization.computeGroupByForJoinWithFullScan()
            : validForOptimization.computeOptimizedGroupByIfPossible();
    EXPECT_THAT(optional, optionalHasTable({{idOfX, I(7)}, {idOfY, I(1)}}));
  };
  testWithBothInterfaces(true);
  testWithBothInterfaces(false);

  // Test the case that the input is empty.
  {
    auto join = makeExecutionTree<Join>(qec, xScanIriNotInVocab,
                                        xyzScanSortedByX, 0, 0);
    GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountX, join};
    auto result = groupBy.computeGroupByForJoinWithFullScan();
    EXPECT_THAT(result, Optional(matchesIdTable(2u, qec->getAllocator())));
  }
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, computeGroupByForSingleIndexScan) {
  // Assert that a GROUP BY, that is constructed from the given arguments,
  // can not perform the `OptimizedAggregateOnIndexScanChild` optimization.
  auto testFailure = [this](const auto& groupByVariables, const auto& aliases,
                            const auto& indexScan) {
    auto groupBy = GroupByImpl{qec, groupByVariables, aliases, indexScan};
    ASSERT_EQ(std::nullopt, groupBy.computeGroupByForSingleIndexScan());
  };
  // The IndexScan has only one variable, this is currently not supported.
  testFailure(emptyVariables, aliasesCountX, xScan);

  // Must have zero groupByVariables.
  testFailure(variablesOnlyX, aliasesCountX, xyzScanSortedByX);

  // Must (currently) have exactly one alias that is a count.
  // A distinct count is only supported if the triple has three variables.
  testFailure(emptyVariables, emptyAliases, xyzScanSortedByX);
  testFailure(emptyVariables, aliasesCountDistinctX, xyScan);
  testFailure(emptyVariables, aliasesXAsV, xyzScanSortedByX);

  // `chooseInterface == true` means "use the dedicated
  // `computeGroupByForJoinWithFullScan` method", `chooseInterface == false`
  // means use the general `computeOptimizedGroupByIfPossible` function.
  // `countVarIsUndef == true` means that the COUNT alias is on a variable
  // that doesn't exist, and therefore always has a count of zero.
  auto testWithBothInterfaces = [&](bool chooseInterface,
                                    bool countVarIsUndef) {
    auto groupBy =
        GroupByImpl{qec, emptyVariables,
                    countVarIsUndef ? aliasesCountNotExisting : aliasesCountX,
                    xyzScanSortedByX};
    auto optional = chooseInterface
                        ? groupBy.computeGroupByForSingleIndexScan()
                        : groupBy.computeOptimizedGroupByIfPossible();

    // The test index currently consists of 15 triples.
    if (countVarIsUndef) {
      EXPECT_THAT(optional, optionalHasTable({{I(0)}}));
    } else {
      EXPECT_THAT(optional, optionalHasTable({{I(15)}}));
    }
  };
  testWithBothInterfaces(true, true);
  testWithBothInterfaces(true, false);
  testWithBothInterfaces(false, true);
  testWithBothInterfaces(false, false);

  {
    auto groupBy = GroupByImpl{qec, emptyVariables, aliasesCountX, xyScan};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The test index currently consists of 5 triples that have the predicate
    // `<label>`
    ASSERT_THAT(optional, optionalHasTable({{I(5)}}));
  }
  {
    auto groupBy = GroupByImpl{qec, emptyVariables, aliasesCountDistinctX,
                               xyzScanSortedByX};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The test index currently consists of six distinct subjects:
    // <x>, <y>, <z>, <a>, <b> and <c>.
    ASSERT_THAT(optional, optionalHasTable({{I(6)}}));
  }
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations,
       computeGroupByForSingleIndexScanWithLimitAndOffset) {
  // LIMIT OR OFFSET should prevent this optimization.
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({3}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountDistinctX,
                        std::move(clone)};
    EXPECT_EQ(groupBy.computeGroupByForSingleIndexScan(), std::nullopt);
  }
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({std::nullopt, 1}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountDistinctX,
                        std::move(clone)};
    EXPECT_EQ(groupBy.computeGroupByForSingleIndexScan(), std::nullopt);
  }
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({3, 1}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountDistinctX,
                        std::move(clone)};
    EXPECT_EQ(groupBy.computeGroupByForSingleIndexScan(), std::nullopt);
  }
  // `LIMIT` and `OFFSET` should be regarded in the result.
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({1, 2}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountX, std::move(clone)};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The test index currently consists of 5 triples that have the predicate
    // `<label>`, but `OFFSET` and `LIMIT` should reduce this count.
    EXPECT_THAT(optional, optionalHasTable({{I(1)}}));
  }
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({100, 2}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountX, std::move(clone)};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The 15 elements should be reduced by 2.
    EXPECT_THAT(optional, optionalHasTable({{I(13)}}));
  }
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({std::nullopt, 1000}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountX, std::move(clone)};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The value should never be reduced below 0.
    EXPECT_THAT(optional, optionalHasTable({{I(0)}}));
  }

  // `LIMIT` and `OFFSET` should be regarded in the result.
  {
    auto clone = xyScan->clone();
    clone->applyLimitOffset({1, 2}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountX, std::move(clone)};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The test index currently consists of 5 triples that have the predicate
    // `<label>`, but `OFFSET` and `LIMIT` should reduce this count.
    EXPECT_THAT(optional, optionalHasTable({{I(1)}}));
  }
  {
    auto clone = xyScan->clone();
    clone->applyLimitOffset({100, 2}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountX, std::move(clone)};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The test index currently consists of 5 triples that have the predicate
    // `<label>`, but `OFFSET` and `LIMIT` should reduce this count.
    EXPECT_THAT(optional, optionalHasTable({{I(3)}}));
  }
  {
    auto clone = xyScan->clone();
    clone->applyLimitOffset({std::nullopt, 1000}, false);
    GroupByImpl groupBy{qec, emptyVariables, aliasesCountX, std::move(clone)};
    auto optional = groupBy.computeGroupByForSingleIndexScan();
    // The value should never be reduced below 0.
    EXPECT_THAT(optional, optionalHasTable({{I(0)}}));
  }
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations,
       computeGroupByForSingleIndexScanWithNamedGraphDuplicates) {
  TestIndexConfig config;
  config.indexType = qlever::Filetype::NQuad;
  config.turtleInput =
      "<s> <p> <o> <g1> . <s> <p> <o> <g2> . <s> <p> <o> <g3> .";
  auto* qecNquad = getQec(config);

  {
    SparqlTripleSimple xyzTriple{Variable{"?x"}, Variable{"?y"},
                                 Variable{"?z"}};

    // The full GROUP BY (via the general computation path) must return the
    // correct count of 1.
    auto xyzScanNquad = makeExecutionTree<IndexScan>(
        qecNquad, Permutation::Enum::SPO, xyzTriple);
    GroupByImpl groupBy{qecNquad, emptyVariables, aliasesCountX, xyzScanNquad};
    auto result = groupBy.getResult();
    ASSERT_TRUE(result->isFullyMaterialized());
    EXPECT_THAT(result->idTableView(), matchesIdTableFromVector({{I(1)}}));
  }

  {
    SparqlTripleSimple xyzgTriple{
        Variable{"?x"},
        Variable{"?y"},
        Variable{"?z"},
        {std::pair<ColumnIndex, Variable>{3, Variable{"?g"}}}};

    // With graph column this should return 3.
    auto xyzScanNquad = makeExecutionTree<IndexScan>(
        qecNquad, Permutation::Enum::SPO, xyzgTriple);
    GroupByImpl groupBy{qecNquad, emptyVariables, aliasesCountX, xyzScanNquad};
    auto result = groupBy.getResult();
    ASSERT_TRUE(result->isFullyMaterialized());
    EXPECT_THAT(result->idTableView(), matchesIdTableFromVector({{I(3)}}));
  }
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, computeGroupByObjectWithCount) {
  // Construct a GROUP BY operation from the given GROUP BY variables, aliases,
  // and index scan. Return `true` if and only if the optimization from
  // `computeGroupByForSingleIndexScan` is suited or this operation.
  //
  // TODO: This appears similarly in each TEST_F(GroupByOptimizations, ...)
  // separately. Define it once and use it in all tests. Also note the
  // `callSpecializedMethod`, which serves the same purpose as the
  // `testWithBothInterfaces` in the other tests, but with much less code.
  auto isSuited = [this](const auto& groupByVariables, const auto& aliases,
                         const auto& indexScan,
                         bool callSpecializedMethod = true) {
    auto groupBy = GroupByImpl{qec, groupByVariables, aliases, indexScan};
    return callSpecializedMethod
               ? groupBy.computeGroupByObjectWithCount().has_value()
               : groupBy.computeOptimizedGroupByIfPossible().has_value();
  };

  // The index scan must have exactly two variables, the IRI must be in the
  // vocabulary, there must be exactly one GROUP BY variable, and there must be
  // exactly one alias that is a non-DISTINCT count.
  ASSERT_TRUE(isSuited(variablesOnlyX, aliasesCountX, xyScan, true));
  ASSERT_TRUE(isSuited(variablesOnlyX, aliasesCountX, xyScan, false));
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesCountX, xScan));
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesCountX, xyzScanSortedByX));
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesCountX, xyScanIriNotInVocab));
  ASSERT_FALSE(isSuited(emptyVariables, aliasesCountX, xyScan));
  ASSERT_FALSE(isSuited(variablesOnlyX, emptyAliases, xyScan));
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesXAsV, xyScan));
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesCountDistinctX, xyScan));
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesCountXTwice, xyScan));

  // Unbound count variable.
  ASSERT_FALSE(isSuited(variablesOnlyX, aliasesCountNotExisting, xyScan, true));
  ASSERT_FALSE(
      isSuited(variablesOnlyX, aliasesCountNotExisting, xyScan, false));

  // The following two checks use a scan of the `<label>` predicate from the
  // test index; see `turtleInput` above. There are five triples, four with
  // subject `<x>` and one with subject `<z>`. The objects are all different.
  //
  // NOTE: The method we are testing here always produces its result sorted by
  // the first column (although the SPARQL standard does not require this).

  // TODO: When constructing the `GroupBy` operations below with a scan that
  // does not macht the group by variables (e.g., `variablesOnlyY` with
  // `xyScan`), the child of the `GroupBy` operation is not even an `IndexScan`.
  // Why is that?.

  // Group by subject.
  auto getId = makeGetId(qec->getIndex());
  {
    auto groupBy = GroupByImpl{qec, variablesOnlyX, aliasesCountX, xyScan};
    ASSERT_THAT(groupBy.computeGroupByObjectWithCount(),
                optionalHasTable({{getId("<x>"), I(4)}, {getId("<z>"), I(1)}}));
  }

  // Group by object.
  {
    auto groupBy = GroupByImpl{qec, variablesOnlyY, aliasesCountY, yxScan};
    ASSERT_THAT(groupBy.computeGroupByObjectWithCount(),
                optionalHasTable({{getId("\"A\""), I(1)},
                                  {getId("\"alpha\""), I(1)},
                                  {getId("\"älpha\""), I(1)},
                                  {getId("\"Beta\""), I(1)},
                                  {getId("\"zz\"@en"), I(1)}}));
  }
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, computeGroupByObjectWithCountWithLimitAndOffset) {
  // Group by subject.
  auto getId = makeGetId(qec->getIndex());
  {
    auto clone = xyScan->clone();
    clone->applyLimitOffset({1, 3}, false);
    GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountX, std::move(clone)};
    EXPECT_THAT(groupBy.computeGroupByObjectWithCount(),
                optionalHasTable({{getId("<x>"), I(1)}}));
  }

  // Group by object.
  {
    auto clone = yxScan->clone();
    clone->applyLimitOffset({2, 2}, false);
    GroupByImpl groupBy{qec, variablesOnlyY, aliasesCountY, std::move(clone)};
    EXPECT_THAT(groupBy.computeGroupByObjectWithCount(),
                optionalHasTable(
                    {{getId("\"älpha\""), I(1)}, {getId("\"Beta\""), I(1)}}));
  }

  // LIMIT 0 edge case
  {
    auto clone = xyScan->clone();
    clone->applyLimitOffset({0, 1}, false);
    GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountX, std::move(clone)};
    EXPECT_THAT(groupBy.computeGroupByObjectWithCount(), optionalHasTable({}));
  }
}

// _____________________________________________________________________________
// Regression test for a bug where `getDistinctColIdsAndCounts` would
// shortcut a block using only the metadata when `firstTriple_.col1Id_ ==
// lastTriple_.col1Id_`.
// This would sometimes occur for queries of the form:
//   `SELECT ?p (COUNT(?p) AS ?count) WHERE { ?s ?p <o2> } GROUP BY ?p`
TEST(GroupByOptimizationsRegression,
     computeGroupByObjectWithCountWithNonUniformCol0) {
  // All triples share the same predicate `<p>` but have different objects.
  // Use a non-default `rowsPerBlock` so that multiple triples land in
  // the same block.
  TestIndexConfig config{
      "<s1> <p> <o1> . "
      "<s2> <p> <o2> . "
      "<s3> <p> <o3> . "
      "<s4> <p> <o4> . "
      "<s5> <p> <o5> ."};
  config.rowsPerBlock = 125;
  auto* qec = getQec(std::move(config));

  auto scan = makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::OPS,
      SparqlTripleSimple{Variable{"?s"}, Variable{"?p"}, iri("<o2>")});

  Variable varP{"?p"};
  auto countPPimpl = SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          false, std::make_unique<VariableExpression>(varP)),
      "COUNT(?p)"};
  std::vector<Alias> aliases{Alias{std::move(countPPimpl), Variable{"?count"}}};

  GroupByImpl groupBy{qec, {varP}, aliases, scan};
  auto getId = makeGetId(qec->getIndex());
  // Exactly one triple (`<s2> <p> <o2>`) matches `?s ?p <o2>`, so the count for
  // predicate `<p>` must be `1`, not the size of the whole block.
  EXPECT_THAT(groupBy.computeGroupByObjectWithCount(),
              optionalHasTable({{getId("<p>"), I(1)}}));
}

// Helper struct to create a modifiable `Index` + `QueryExecutionContext`.
struct QecWrapper {
  std::shared_ptr<Index> index_;
  QueryResultCache cache_{};
  NamedResultCache namedCache_{};
  std::shared_ptr<MaterializedViewsManager> materializedViewsManager_ =
      std::make_shared<MaterializedViewsManager>();

  QueryExecutionContext makeQec() {
    return QueryExecutionContext{
        index_,
        &cache_,
        makeAllocator(ad_utility::MemorySize::megabytes(100)),
        &namedCache_,
        materializedViewsManager_,
        executor()};
  }
};

// _____________________________________________________________________________
TEST(GroupByOptimizationsDeltaTriples, singleIndexScanTotalCountAfterInsert) {
  QecWrapper ctx{
      std::make_shared<Index>(makeTestIndex("<a> <p1> <b> . <b> <p1> <a> ."))};
  auto getId = makeGetId(*ctx.index_);
  auto g = getId(std::string(DEFAULT_GRAPH_IRI));
  auto b = getId("<b>");
  auto p1 = getId("<p1>");
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ctx.index_->deltaTriplesManager().modify<void>([&](DeltaTriples& dt) {
    dt.insertTriples(cancellationHandle, {IdTriple<0>{{b, p1, b, g}}});
  });
  auto qec = ctx.makeQec();

  // SELECT (COUNT(?x) AS ?count) WHERE { ?x ?y ?z }
  SparqlTripleSimple xyzTriple{Variable{"?x"}, Variable{"?y"}, Variable{"?z"}};
  auto scan =
      makeExecutionTree<IndexScan>(&qec, Permutation::Enum::SPO, xyzTriple);
  Variable varX{"?x"};
  auto countXPimpl = SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          false, std::make_unique<VariableExpression>(varX)),
      "COUNT(?x)"};
  std::vector<Alias> aliases{Alias{std::move(countXPimpl), Variable{"?count"}}};
  GroupByImpl groupBy{&qec, {}, aliases, scan};

  // The full computation must reflect the insertion (count = 3, not 2).
  // We use computeResultOnlyForTesting because the optimization shortcut now
  // falls back to the general algorithm when delta triples are present, so
  // testing the end-to-end result is the right regression check.
  auto result = groupBy.computeResultOnlyForTesting(false);
  EXPECT_EQ(result.idTableView(), makeIdTableFromVector({{I(3)}}));
}

// _____________________________________________________________________________
TEST(GroupByOptimizationsDeltaTriples,
     singleIndexScanDistinctCountAfterDelete) {
  QecWrapper ctx{
      std::make_shared<Index>(makeTestIndex("<a> <p2> <b> . <b> <p2> <a> ."))};
  auto getId = makeGetId(*ctx.index_);
  auto g = getId(std::string(DEFAULT_GRAPH_IRI));
  auto a = getId("<a>");
  auto p2 = getId("<p2>");
  auto b = getId("<b>");
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ctx.index_->deltaTriplesManager().modify<void>([&](DeltaTriples& dt) {
    dt.deleteTriples(cancellationHandle, {IdTriple<0>{{a, p2, b, g}}});
  });
  auto qec = ctx.makeQec();

  // SELECT (COUNT(DISTINCT ?x) AS ?count) WHERE { ?x ?y ?z }
  SparqlTripleSimple xyzTriple{Variable{"?x"}, Variable{"?y"}, Variable{"?z"}};
  auto scan =
      makeExecutionTree<IndexScan>(&qec, Permutation::Enum::SPO, xyzTriple);
  Variable varX{"?x"};
  auto countDistinctXPimpl = SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          true, std::make_unique<VariableExpression>(varX)),
      "COUNT(DISTINCT ?x)"};
  std::vector<Alias> aliases{
      Alias{std::move(countDistinctXPimpl), Variable{"?count"}}};
  GroupByImpl groupBy{&qec, {}, aliases, scan};

  // After deleting <a> <p2> <b>, only <b> remains as a subject -> count = 1.
  auto result = groupBy.computeResultOnlyForTesting(false);
  EXPECT_EQ(result.idTableView(), makeIdTableFromVector({{I(1)}}));
}

// _____________________________________________________________________________
TEST(GroupByOptimizationsDeltaTriples, objectWithCountInsertInUniformBlock) {
  QecWrapper ctx{std::make_shared<Index>(
      makeTestIndex("<x> <label3> <a> . <x> <label3> <b> ."))};
  auto getId = makeGetId(*ctx.index_);
  auto g = getId(std::string(DEFAULT_GRAPH_IRI));
  auto x = getId("<x>");
  auto label3 = getId("<label3>");
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ctx.index_->deltaTriplesManager().modify<void>([&](DeltaTriples& dt) {
    dt.insertTriples(cancellationHandle, {IdTriple<0>{{x, label3, x, g}}});
  });
  auto qec = ctx.makeQec();

  // SELECT ?x (COUNT(?x) AS ?count) WHERE { ?x <label3> ?y } GROUP BY ?x
  auto scan = makeExecutionTree<IndexScan>(
      &qec, Permutation::Enum::PSO,
      SparqlTripleSimple{Variable{"?x"}, iri("<label3>"), Variable{"?y"}});
  Variable varX{"?x"};
  auto countXPimpl = SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          false, std::make_unique<VariableExpression>(varX)),
      "COUNT(?x)"};
  std::vector<Alias> aliases{Alias{std::move(countXPimpl), Variable{"?count"}}};
  GroupByImpl groupBy{&qec, {varX}, aliases, scan};

  // After the insert, <x> has 3 triples with predicate <label3>, not 2.
  EXPECT_THAT(groupBy.computeGroupByObjectWithCount(),
              optionalHasTable({{getId("<x>"), I(3)}}));
}

// _____________________________________________________________________________
TEST(GroupByOptimizationsDeltaTriples,
     fullIndexScanCountAfterInsertInUniformBlock) {
  QecWrapper ctx{
      std::make_shared<Index>(makeTestIndex("<x> <p4> <a> . <x> <p4> <b> ."))};
  auto getId = makeGetId(*ctx.index_);
  auto g = getId(std::string(DEFAULT_GRAPH_IRI));
  auto x = getId("<x>");
  auto p4 = getId("<p4>");
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ctx.index_->deltaTriplesManager().modify<void>([&](DeltaTriples& dt) {
    dt.insertTriples(cancellationHandle, {IdTriple<0>{{x, p4, x, g}}});
  });
  auto qec = ctx.makeQec();

  // SELECT ?x (COUNT(?x) AS ?count) WHERE { ?x ?y ?z } GROUP BY ?x
  SparqlTripleSimple xyzTriple{Variable{"?x"}, Variable{"?y"}, Variable{"?z"}};
  auto scan =
      makeExecutionTree<IndexScan>(&qec, Permutation::Enum::SPO, xyzTriple);
  Variable varX{"?x"};
  auto countXPimpl = SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          false, std::make_unique<VariableExpression>(varX)),
      "COUNT(?x)"};
  std::vector<Alias> aliases{Alias{std::move(countXPimpl), Variable{"?count"}}};
  GroupByImpl groupBy{&qec, {varX}, aliases, scan};

  // After the insert, <x> has 3 triples, not 2.
  EXPECT_THAT(groupBy.computeGroupByForFullIndexScan(),
              optionalHasTable({{getId("<x>"), I(3)}}));
}

// Test that `computeGroupByForFullIndexScan` yields the same result as the
// GROUP BY without this optimization, for blocks with many distinct subjects,
// with delta triples, and with LIMIT and OFFSET.
TEST(GroupByOptimizationsDeltaTriples, fullIndexScanManyDistinctPerBlock) {
  // The subject `<s0>` has 12 triples, which fill blocks of their own. The
  // subjects `<s1>` to `<s20>` have one to three triples each, so most of their
  // blocks contain several subjects.
  std::string turtle;
  for (int i = 0; i < 12; ++i) {
    turtle += "<s0> <p> <o" + std::to_string(i) + "> . ";
  }
  for (int s = 1; s <= 20; ++s) {
    for (int i = 0; i <= s % 3; ++i) {
      turtle +=
          "<s" + std::to_string(s) + "> <p> <o" + std::to_string(i) + "> . ";
    }
  }
  TestIndexConfig config{std::move(turtle)};
  config.rowsPerBlock = 4;
  QecWrapper ctx{std::make_shared<Index>(makeTestIndex(std::move(config)))};

  // Insert triples into a block of `<s0>` and into blocks with several
  // subjects (one of them with a new subject `<o5>`), and delete a triple of
  // `<s0>` and of `<s7>`.
  auto getId = makeGetId(*ctx.index_);
  auto g = getId(std::string(DEFAULT_GRAPH_IRI));
  auto p = getId("<p>");
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ctx.index_->deltaTriplesManager().modify<void>([&](DeltaTriples& dt) {
    dt.insertTriples(cancellationHandle,
                     {IdTriple<0>{{getId("<o5>"), p, getId("<s3>"), g}},
                      IdTriple<0>{{getId("<s0>"), p, getId("<s1>"), g}},
                      IdTriple<0>{{getId("<s1>"), p, getId("<o11>"), g}}});
    dt.deleteTriples(cancellationHandle,
                     {IdTriple<0>{{getId("<s0>"), p, getId("<o3>"), g}},
                      IdTriple<0>{{getId("<s7>"), p, getId("<o0>"), g}}});
  });
  auto qec = ctx.makeQec();

  // `SELECT ?x (COUNT(?x) AS ?count) WHERE { ?x ?y ?z } GROUP BY ?x`, with
  // the `limitOffset` applied to the index scan.
  Variable varX{"?x"};
  auto makeGroupBy = [&](LimitOffsetClause limitOffset) {
    auto scan = makeExecutionTree<IndexScan>(
        &qec, Permutation::Enum::SPO,
        SparqlTripleSimple{varX, Variable{"?y"}, Variable{"?z"}});
    scan->applyLimitOffset(limitOffset, true);
    auto countXPimpl = SparqlExpressionPimpl{
        std::make_unique<CountExpression>(
            false, std::make_unique<VariableExpression>(varX)),
        "COUNT(?x)"};
    std::vector<Alias> aliases{
        Alias{std::move(countXPimpl), Variable{"?count"}}};
    return GroupByImpl{&qec, {varX}, aliases, std::move(scan)};
  };

  // The optimization yields the result of the GROUP BY without it, also when
  // the LIMIT and OFFSET start or end in the middle of a block or of a group.
  for (LimitOffsetClause limitOffset :
       {LimitOffsetClause{}, LimitOffsetClause{5, 3},
        LimitOffsetClause{9, 13}}) {
    auto expected = [&]() {
      auto cleanup = setRuntimeParameterForTest<
          &RuntimeParameters::groupByDisableIndexScanOptimizations_>(true);
      return makeGroupBy(limitOffset)
          .computeResultOnlyForTesting(false)
          .idTableView()
          .clone();
    }();
    auto result = makeGroupBy(limitOffset).computeGroupByForFullIndexScan();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result.value(), expected);
  }
}

// _____________________________________________________________________________
TEST(GroupByOptimizationsDeltaTriples, joinWithFullScanCardinalityAfterInsert) {
  // Index with 3 triples, all with subject <a>. SPO cardinality of <a> = 3.
  QecWrapper ctx{std::make_shared<Index>(
      makeTestIndex("<a> <p5> <b> . <a> <p5> <c> . <a> <p6> <d> ."))};
  auto getId = makeGetId(*ctx.index_);
  auto g = getId(std::string{DEFAULT_GRAPH_IRI});
  auto a = getId("<a>");
  auto p6 = getId("<p6>");
  auto b = getId("<b>");
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  // Insert a 4th triple with subject <a>; SPO cardinality goes from 3 to 4.
  ctx.index_->deltaTriplesManager().modify<void>([&](DeltaTriples& dt) {
    dt.insertTriples(cancellationHandle, {IdTriple<0>{{a, p6, b, g}}});
  });
  auto qec = ctx.makeQec();

  // Build VALUES (?x) { (<a>) } as the non-full-scan child of the join.
  Variable varX{"?x"};
  parsedQuery::SparqlValues sparqlValues;
  sparqlValues._variables.push_back(varX);
  sparqlValues._values.emplace_back(std::vector{TripleComponent{iri("<a>")}});
  auto values = makeExecutionTree<Values>(&qec, sparqlValues);

  // Full scan ?x ?y ?z in SPO order (sorted by subject = ?x).
  auto xyzScan = makeExecutionTree<IndexScan>(
      &qec, Permutation::Enum::SPO,
      SparqlTripleSimple{varX, Variable{"?y"}, Variable{"?z"}});

  // Join on ?x (column 0 of both).
  auto join = makeExecutionTree<Join>(&qec, values, xyzScan, 0, 0);

  // SELECT ?x (COUNT(?x) AS ?count) WHERE { VALUES ... . ?x ?y ?z } GROUP BY ?x
  auto countXPimpl = SparqlExpressionPimpl{
      std::make_unique<CountExpression>(
          false, std::make_unique<VariableExpression>(varX)),
      "COUNT(?x)"};
  std::vector<Alias> aliases{Alias{std::move(countXPimpl), Variable{"?count"}}};
  GroupByImpl groupBy{&qec, {varX}, aliases, join};

  // 1 VALUES row for <a>, SPO cardinality of <a> = 4 (not 3) -> count = 4.
  EXPECT_THAT(groupBy.computeGroupByForJoinWithFullScan(),
              optionalHasTable({{getId("<a>"), I(4)}}));
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, computeGroupByForFullIndexScan) {
  // Assert that a GROUP BY which is constructed from the given arguments
  // can not perform the `GroupByForSingleIndexScan2` optimization.
  auto testFailure = [this](const auto& groupByVariables, const auto& aliases,
                            const auto& indexScan) {
    auto groupBy = GroupByImpl{qec, groupByVariables, aliases, indexScan};
    ASSERT_EQ(std::nullopt, groupBy.computeGroupByForFullIndexScan());
  };
  // The IndexScan doesn't have three variables.
  testFailure(variablesOnlyX, aliasesCountX, xScan);

  // Must have one groupByVariables.
  testFailure(emptyVariables, aliasesCountX, xyzScanSortedByX);

  // Must (currently) have zero aliases or one alias that is a non-distinct
  // count.
  testFailure(variablesOnlyX, aliasesCountDistinctX, xyzScanSortedByX);
  testFailure(variablesOnlyX, aliasesXAsV, xyzScanSortedByX);

  // This is the case that throws, because it can almost be optimized.
  ASSERT_THROW(
      testFailure(variablesOnlyX, aliasesCountXTwice, xyzScanSortedByX),
      std::runtime_error);

  // `chooseInterface == true` means "use the dedicated
  // `computeGroupByForJoinWithFullScan` method", `chooseInterface == false`
  // means use the general `computeOptimizedGroupByIfPossible` function.
  auto testWithBothInterfaces = [&](bool chooseInterface, bool includeCount) {
    // `countVarIsUnbound == true` means that the variable inside the count is
    // not part of the query and therefore the count always returns zero.
    auto testWithBoundAndUnboundCount = [&](bool countVarIsUnbound) {
      IdTable result{qec->getAllocator()};
      const auto& aliases = [&]() -> const std::vector<Alias>& {
        if (!includeCount) {
          return emptyAliases;
        }
        return countVarIsUnbound ? aliasesCountNotExisting : aliasesCountX;
      }();
      auto groupBy =
          GroupByImpl{qec, variablesOnlyX, aliases, xyzScanSortedByX};
      auto optional = chooseInterface
                          ? groupBy.computeGroupByForFullIndexScan()
                          : groupBy.computeOptimizedGroupByIfPossible();
      ASSERT_TRUE(optional.has_value());
      result = std::move(optional).value();

      // Six distinct subjects.
      ASSERT_EQ(result.size(), 6);
      if (includeCount) {
        ASSERT_EQ(result.numColumns(), 2);
      } else {
        ASSERT_EQ(result.numColumns(), 1);
      }

      auto getId = makeGetId(qec->getIndex());
      EXPECT_THAT(
          result.getColumn(0),
          ::testing::ElementsAre(getId("<a>"), getId("<b>"), getId("<c>"),
                                 getId("<x>"), getId("<y>"), getId("<z>")));
      if (includeCount) {
        if (countVarIsUnbound) {
          EXPECT_THAT(
              result.getColumn(1),
              ::testing::ElementsAre(I(0), I(0), I(0), I(0), I(0), I(0)));
        } else {
          EXPECT_THAT(
              result.getColumn(1),
              ::testing::ElementsAre(I(2), I(2), I(2), I(7), I(1), I(1)));
        }
      }
    };
    testWithBoundAndUnboundCount(true);
    testWithBoundAndUnboundCount(false);
  };
  testWithBothInterfaces(true, true);
  testWithBothInterfaces(true, false);
  testWithBothInterfaces(false, true);

  // TODO<joka921> Add a test with only one column
}

// _____________________________________________________________________________
TEST_F(GroupByOptimizations, computeGroupByForFullIndexScanWithLimitAndOffset) {
  // Rows 3 to 10 of the scan sorted by `?x` are one `<b>`, two `<c>`, and five
  // `<x>` (see the previous test for the counts of all the subjects).
  auto getId = makeGetId(qec->getIndex());
  Id b = getId("<b>");
  Id c = getId("<c>");
  Id x = getId("<x>");
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({8, 3}, false);
    GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountX, std::move(clone)};

    auto optional = groupBy.computeGroupByForFullIndexScan();
    EXPECT_THAT(optional, optionalHasTable({{b, I(1)}, {c, I(2)}, {x, I(5)}}));
  }
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({0, 1}, false);
    GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountX, std::move(clone)};

    auto optional = groupBy.computeGroupByForFullIndexScan();
    EXPECT_THAT(optional, optionalHasTable({}));
  }
  {
    auto clone = xyzScanSortedByX->clone();
    clone->applyLimitOffset({8, 3}, false);
    GroupByImpl groupBy{qec, variablesOnlyX, aliasesCountNotExisting,
                        std::move(clone)};

    auto optional = groupBy.computeGroupByForFullIndexScan();
    EXPECT_THAT(optional, optionalHasTable({{b, I(0)}, {c, I(0)}, {x, I(0)}}));
  }
}

// Test that with only PSO and POS, the shortcut for a `COUNT(DISTINCT ...)`
// over a full index scan is only applied if a permutation that starts with the
// counted variable is loaded.
TEST_F(GroupByOptimizations,
       computeGroupByForSingleIndexScanWithOnlyPsoAndPos) {
  TestIndexConfig config{turtleInput};
  config.loadAllPermutations = false;
  config.usePatterns = false;
  auto* qecPsoPos = getQec(config);
  auto xyzScan = makeExecutionTree<IndexScan>(qecPsoPos, Permutation::Enum::PSO,
                                              xyzTriple);
  auto countDistinct = [](const Variable& variable) {
    return std::vector<Alias>{
        Alias{makeCountPimpl(variable, true), Variable{"?count"}}};
  };
  auto shortcut = [&](const Variable& variable) {
    return GroupByImpl(qecPsoPos, emptyVariables, countDistinct(variable),
                       xyzScan)
        .computeGroupByForSingleIndexScan();
  };

  // Neither SPO nor SOP (resp. neither OSP nor OPS) is loaded, so the shortcut
  // is disabled for the subject and the object.
  EXPECT_EQ(shortcut(varX), std::nullopt);
  EXPECT_EQ(shortcut(varZ), std::nullopt);

  // POS and PSO start with the predicate, so the shortcut is applied. The
  // test index has the three predicates `<label>`, `<is-a>`, and `<is>`.
  EXPECT_THAT(shortcut(varY), optionalHasTable({{I(3)}}));
}

// Test that with only PSO and POS, the `GROUP BY` shortcut for a full index
// scan is only applied if a permutation that starts with the grouped variable
// is loaded, and that the result is the same as with all permutations.
TEST_F(GroupByOptimizations, computeGroupByForFullIndexScanWithOnlyPsoAndPos) {
  TestIndexConfig config{turtleInput};
  config.loadAllPermutations = false;
  config.usePatterns = false;
  auto* qecPsoPos = getQec(config);
  auto xyzScan = makeExecutionTree<IndexScan>(qecPsoPos, Permutation::Enum::PSO,
                                              xyzTriple);
  auto countX = [] {
    return std::vector<Alias>{
        Alias{makeCountPimpl(Variable{"?x"}), Variable{"?count"}}};
  };
  // Neither SPO nor SOP is loaded, so the shortcut is disabled.
  EXPECT_EQ(GroupByImpl(qecPsoPos, variablesOnlyX, countX(), xyzScan)
                .computeGroupByForFullIndexScan(),
            std::nullopt);
  // POS and PSO start with the predicate, so the shortcut is applied.
  EXPECT_NE(GroupByImpl(qecPsoPos, variablesOnlyY, countX(), xyzScan)
                .computeGroupByForFullIndexScan(),
            std::nullopt);

  // Like the query planner, use a scan that is sorted by the grouped variable
  // if such a permutation is loaded (then the shortcut applies), and an
  // explicitly sorted scan of PSO otherwise.
  using P = Permutation;
  std::array cases{std::pair{varX, P::SPO}, std::pair{varY, P::POS},
                   std::pair{varZ, P::OSP}};
  for (const auto& [groupByVariable, sortedPermutation] : cases) {
    auto rows = expectSameResultWithOnlyPsoAndPos(
        config,
        [&groupByVariable, sortedPermutation, &countX,
         this](QueryExecutionContext* qec) -> std::shared_ptr<Operation> {
          std::shared_ptr<QueryExecutionTree> child;
          if (qec->getIndex().getImpl().firstLoadedPermutation(
                  {sortedPermutation}) != nullptr) {
            child =
                makeExecutionTree<IndexScan>(qec, sortedPermutation, xyzTriple);
          } else {
            auto scan = makeExecutionTree<IndexScan>(qec, P::PSO, xyzTriple);
            auto column = scan->getVariableColumn(groupByVariable);
            child = makeExecutionTree<Sort>(qec, std::move(scan),
                                            colIndices({column}));
          }
          return std::make_shared<GroupByImpl>(
              qec, std::vector<Variable>{groupByVariable}, countX(),
              std::move(child));
        });
    EXPECT_THAT(rows, ::testing::Not(::testing::IsEmpty()));
  }
}

namespace {
// A helper function to set up expression trees in the following test.
template <typename ExprT>
auto make = [](auto&&... args) -> SparqlExpression::Ptr {
  return std::make_unique<ExprT>(AD_FWD(args)...);
};
}  // namespace
// _____________________________________________________________________________
TEST(GroupBy, GroupedVariableInExpressions) {
  parsedQuery::SparqlValues input;
  using TC = TripleComponent;
  // Test the following SPARQL query:
  //
  // SELECT (AVG(?a + ?b) as ?x) (?a + COUNT(?b) AS ?y) WHERE {
  //   VALUES (?a ?b) { (1.0 3.0) (1.0 7.0) (5.0 4.0)}
  // } GROUP BY ?a
  //
  // Note: The values are chosen such that the results are all integers.
  // Otherwise we would get into trouble with floating point comparisons. A
  // check with a similar query but with non-integral inputs and results can
  // be found in the E2E tests.

  Variable varA = Variable{"?a"};
  Variable varB = Variable{"?b"};

  input._variables = std::vector{varA, varB};
  input._values.push_back(std::vector{TC(1.0), TC(3.0)});
  input._values.push_back(std::vector{TC(1.0), TC(7.0)});
  input._values.push_back(std::vector{TC(5.0), TC(4.0)});
  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(AVG(?a + ?b) AS ?x)`.
  auto sum = makeAddExpression(make<VariableExpression>(varA),
                               make<VariableExpression>(varB));
  auto avg = make<AvgExpression>(false, std::move(sum));
  auto alias1 = Alias{SparqlExpressionPimpl{std::move(avg), "avg(?a + ?b"},
                      Variable{"?x"}};

  // Create `Alias` object for `(?a + COUNT(?b) AS ?y)`.
  auto expr2 = makeAddExpression(
      make<VariableExpression>(varA),
      make<CountExpression>(false, make<VariableExpression>(varB)));
  auto alias2 = Alias{SparqlExpressionPimpl{std::move(expr2), "?a + COUNT(?b)"},
                      Variable{"?y"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}},
                  {std::move(alias1), std::move(alias2)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?x"}, {1, PossiblyUndefined}},
                               {Variable{"?y"}, {2, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected =
      makeIdTableFromVector({{d(1), d(6), d(3)}, {d(5), d(9), d(6)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST(GroupBy, AliasResultReused) {
  parsedQuery::SparqlValues input;
  using TC = TripleComponent;
  // Test the following SPARQL query:
  //
  // SELECT (AVG(?a + ?b) as ?x) (?x + COUNT(?b) AS ?y) WHERE {
  //   VALUES (?a ?b) { (1.0 3.0) (1.0 7.0) (5.0 4.0)}
  // } GROUP BY ?a
  //
  // Note: The values are chosen such that the results are all integers.
  // Otherwise we would get into trouble with floating point comparisons. A
  // check with a similar query but with non-integral inputs and results can
  // be found in the E2E tests.

  Variable varA = Variable{"?a"};
  Variable varB = Variable{"?b"};

  input._variables = std::vector{varA, varB};
  input._values.push_back(std::vector{TC(1.0), TC(3.0)});
  input._values.push_back(std::vector{TC(1.0), TC(7.0)});
  input._values.push_back(std::vector{TC(5.0), TC(4.0)});
  auto values = ad_utility::makeExecutionTree<Values>(
      ad_utility::testing::getQec(), input);

  using namespace sparqlExpression;

  // Create `Alias` object for `(AVG(?a + ?b) AS ?x)`.
  auto sum = makeAddExpression(make<VariableExpression>(varA),
                               make<VariableExpression>(varB));
  auto avg = make<AvgExpression>(false, std::move(sum));
  auto alias1 = Alias{SparqlExpressionPimpl{std::move(avg), "avg(?a + ?b"},
                      Variable{"?x"}};

  // Create `Alias` object for `(?a + COUNT(?b) AS ?y)`.
  auto expr2 = makeAddExpression(
      make<VariableExpression>(Variable{"?x"}),
      make<CountExpression>(false, make<VariableExpression>(varB)));
  auto alias2 = Alias{SparqlExpressionPimpl{std::move(expr2), "?x + COUNT(?b)"},
                      Variable{"?y"}};

  // Set up and evaluate the GROUP BY clause.
  GroupBy groupBy{ad_utility::testing::getQec(),
                  {Variable{"?a"}},
                  {std::move(alias1), std::move(alias2)},
                  std::move(values)};
  auto result = groupBy.getResult();
  const auto& table = result->idTableView();

  // Check the result.
  auto d = DoubleId;
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables =
      makeVariableToColumnMap({{Variable{"?a"}, {0, AlwaysDefined}},
                               {Variable{"?x"}, {1, PossiblyUndefined}},
                               {Variable{"?y"}, {2, PossiblyUndefined}}});
  EXPECT_THAT(groupBy.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  auto expected =
      makeIdTableFromVector({{d(1), d(6), d(8)}, {d(5), d(9), d(10)}});
  EXPECT_EQ(table, expected);
}

}  // namespace

// _____________________________________________________________________________
TEST(GroupBy, AddedHavingRows) {
  // Expressions in HAVING clauses are converted to special internal aliases.
  // Test the combination of parsing and evaluating such queries.
  auto query =
      "SELECT ?x (COUNT(?y) as ?count) WHERE {"
      " VALUES (?x ?y) {(0 1) (0 3) (0 5) (1 4) (1 3) } }"
      "GROUP BY ?x HAVING (?count > 2)";
  auto qec = ad_utility::testing::getQec();
  auto pq = SparqlParser::parseQuery(&qec->getIndex().encodedIriManager(),
                                     makeAllocator(), query);
  QueryPlanner qp{qec, std::make_shared<ad_utility::CancellationHandle<>>()};
  auto tree = qp.createExecutionTree(pq);

  auto res = tree->getResult();

  // The HAVING is implemented as an alias that creates an internal variable
  // which becomes part of the result, but is not selected by the query.
  EXPECT_THAT(pq.selectClause().getSelectedVariables(),
              ::testing::ElementsAre(Variable{"?x"}, Variable{"?count"}));
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto expectedVariables = makeVariableToColumnMap(
      {{Variable{"?x"}, {0, AlwaysDefined}},
       {Variable{"?count"}, {1, PossiblyUndefined}},
       {Variable{"?_QLever_internal_variable_0"}, {2, PossiblyUndefined}}});
  EXPECT_THAT(tree->getVariableColumns(),
              ::testing::UnorderedElementsAreArray(expectedVariables));
  const auto& table = res->idTableView();
  auto i = IntId;
  auto expected = makeIdTableFromVector({{i(0), i(3), Id::makeFromBool(true)}});
  EXPECT_EQ(table, expected);
}

// _____________________________________________________________________________
TEST(GroupBy, CountDistinctStarIsNotAffectedByStrippedColumns) {
  // `COUNT(DISTINCT *)` reads all the columns that are visible in the query
  // body, although it doesn't explicitly mention any of the corresponding
  // variables. The columns of the subtree therefore must not be stripped away
  // (regression test for #3158). A plain `COUNT(*)` in contrast only looks at
  // the number of rows, which stripping columns doesn't change.
  auto* qec = ad_utility::testing::getQec();
  auto i = IntId;
  auto V = ad_utility::testing::VocabId;
  Variable varR{"?r"};
  Variable varA{"?a"};

  // The input has 8 rows, of which 7 are distinct (the pair `(1, 200)` occurs
  // twice), and 4 distinct values for `?r`.
  auto makeInput = []() {
    return makeIdTableFromVector({{0, 1000},
                                  {1, 200},
                                  {2, 300},
                                  {3, 400},
                                  {1, 500},
                                  {1, 700},
                                  {3, 200},
                                  {1, 200}});
  };

  // Run the `GROUP BY` given by `groupByVariables` and `aliases` on the input
  // above, once with and once without the optimization that strips the columns
  // which none of the variables in the query refers to. Both runs must yield
  // the `expected` result.
  auto expectResult = [&](const std::vector<Variable>& groupByVariables,
                          const std::vector<Alias>& aliases,
                          const IdTable& expected,
                          ad_utility::source_location l =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    for (bool stripColumns : {false, true}) {
      // The stripping happens in the constructor of `GroupByImpl`, so the
      // parameter has to be set before creating it.
      auto cleanup =
          setRuntimeParameterForTest<&RuntimeParameters::stripColumns_>(
              stripColumns);
      auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, makeInput(), std::vector<std::optional<Variable>>{varR, varA});
      GroupByImpl groupBy{qec, groupByVariables, aliases, std::move(subtree)};
      EXPECT_EQ(groupBy.computeResultOnlyForTesting().idTableView(), expected)
          << "stripColumns = " << stripColumns;
    }
  };

  // The case from the issue: `(COUNT(*) AS ?total) (COUNT(DISTINCT *) AS ?d)`
  // without a `GROUP BY`. Neither alias mentions a variable, so without the fix
  // both columns were stripped and the distinct count collapsed to 1.
  expectResult({},
               {Alias{SparqlExpressionPimpl{makeCountStarExpression(false),
                                            "COUNT(*) AS ?total"},
                      Variable{"?total"}},
                Alias{SparqlExpressionPimpl{makeCountStarExpression(true),
                                            "COUNT(DISTINCT *) AS ?d"},
                      Variable{"?d"}}},
               makeIdTableFromVector({{i(8), i(7)}}));

  // The same, but with the `COUNT(DISTINCT *)` nested inside a larger
  // expression: `(COUNT(DISTINCT *) + 1 AS ?d)`.
  expectResult(
      {},
      {Alias{SparqlExpressionPimpl{
                 makeAddExpression(makeCountStarExpression(true),
                                   std::make_unique<IdExpression>(i(1))),
                 "COUNT(DISTINCT *) + 1 AS ?d"},
             Variable{"?d"}}},
      makeIdTableFromVector({{i(8)}}));

  // Grouping doesn't help either: the group columns alone are not sufficient to
  // compute the distinct count within a group, so `?a` must be kept as well.
  expectResult({varR},
               {Alias{SparqlExpressionPimpl{makeCountStarExpression(true),
                                            "COUNT(DISTINCT *) AS ?d"},
                      Variable{"?d"}}},
               makeIdTableFromVector(
                   {{V(0), i(1)}, {V(1), i(3)}, {V(2), i(1)}, {V(3), i(2)}}));
}

// _____________________________________________________________________________
TEST(GroupBy, ColumnsThatAreUsedByNoAliasAreStripped) {
  // The counterpart to the test above: as long as none of the aliases reads all
  // the visible columns, the columns that are neither grouped nor used by any
  // of the aliases are stripped from the subtree.
  auto* qec = ad_utility::testing::getQec();
  auto i = IntId;
  auto V = ad_utility::testing::VocabId;
  Variable varR{"?r"};
  Variable varA{"?a"};
  Variable varB{"?b"};

  // `?r` is grouped and `?a` is used by the alias, but `?b` is used by neither,
  // so only `?b` may be stripped.
  std::vector<Alias> aliases{
      Alias{SparqlExpressionPimpl{
                std::make_unique<CountExpression>(
                    false, std::make_unique<VariableExpression>(varA)),
                "COUNT(?a) AS ?c"},
            Variable{"?c"}}};
  auto expected = makeIdTableFromVector({{V(0), i(2)}, {V(1), i(1)}});

  using ::testing::Pair;
  for (bool stripColumns : {false, true}) {
    // The stripping happens in the constructor of `GroupByImpl`, so the
    // parameter has to be set before creating it.
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::stripColumns_>(
            stripColumns);
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{0, 10, 100}, {1, 20, 200}, {0, 30, 300}}),
        std::vector<std::optional<Variable>>{varR, varA, varB});
    GroupByImpl groupBy{qec, {varR}, aliases, std::move(subtree)};

    // `?b` is only visible in the subtree if it wasn't stripped away.
    auto expectedVariables =
        stripColumns
            ? std::vector{Pair(varR, ::testing::_), Pair(varA, ::testing::_)}
            : std::vector{Pair(varR, ::testing::_), Pair(varA, ::testing::_),
                          Pair(varB, ::testing::_)};
    EXPECT_THAT(groupBy.getChildren().at(0)->getVariableColumns(),
                ::testing::UnorderedElementsAreArray(expectedVariables))
        << "stripColumns = " << stripColumns;

    // Stripping the unused column doesn't change the result.
    EXPECT_EQ(groupBy.computeResultOnlyForTesting().idTableView(), expected)
        << "stripColumns = " << stripColumns;
  }
}

TEST(GroupBy, Descriptor) {
  // Group by with variables
  auto* qec = ad_utility::testing::getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{3}}),
      std::vector<std::optional<Variable>>{Variable{"?a"}});
  GroupBy groupBy{qec, {Variable{"?a"}}, {}, subtree};
  EXPECT_EQ(groupBy.getDescriptor(), "GroupBy on ?a");
  GroupBy groupBy2{qec, {}, {}, subtree};
  EXPECT_EQ(groupBy2.getDescriptor(), "GroupBy (implicit)");
}

// _____________________________________________________________________________
TEST(GroupBy, knownEmptyResult) {
  auto* qec = ad_utility::testing::getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, IdTable{1, qec->getAllocator()},
      std::vector<std::optional<Variable>>{Variable{"?a"}});

  // Explicit group by should propagate knownEmptyResult() from child operation.
  {
    GroupBy groupBy{qec, {Variable{"?a"}}, {}, subtree};
    EXPECT_TRUE(groupBy.knownEmptyResult());
  }
  // Implicit group by always returns a result
  {
    GroupBy groupBy{qec, {}, {}, subtree};
    EXPECT_FALSE(groupBy.knownEmptyResult());
  }
}

// Helper expressions to test specific behaviour of the `GroupBy` class.
namespace {
class SetOfIntervalsExpression : public SparqlExpression {
 public:
  ExpressionResult evaluate(EvaluationContext* context) const override {
    using SOI = ad_utility::SetOfIntervals;
    return SOI{SOI::Vec{}, context->size()};
  }

  std::string getCacheKey(const VariableToColumnMap&) const override {
    return "SetOfIntervalsExpression";
  }

  bool isDeterministic() const override { return true; }

 private:
  ql::span<Ptr> childrenImpl() override { return {}; }
};

// _____________________________________________________________________________
class AggregationFunctionWithVector : public SparqlExpression {
  VectorWithMemoryLimit<ValueId> vector_;

 public:
  explicit AggregationFunctionWithVector(VectorWithMemoryLimit<ValueId> vector)
      : vector_{std::move(vector)} {}
  ExpressionResult evaluate(EvaluationContext*) const override {
    return vector_.clone();
  }

  std::string getCacheKey(const VariableToColumnMap&) const override {
    return "AggregationFunctionWithVector";
  }

  bool isDeterministic() const override { return true; }

 private:
  ql::span<Ptr> childrenImpl() override { return {}; }
};
}  // namespace

// _____________________________________________________________________________
TEST(GroupBy, nonConstantAggregationFunctions) {
  auto* qec = ad_utility::testing::getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, IdTable{1, qec->getAllocator()},
      std::vector<std::optional<Variable>>{Variable{"?a"}});

  {
    // A bare, non-grouped variable outside of an aggregate can only occur if a
    // malformed query bypassed the parser (which normally rejects such
    // queries). It is caught by a correctness check when the variable is
    // (incorrectly) treated as a grouped constant.
    auto expr0 = std::make_unique<VariableExpression>(Variable{"?a"});
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr0), "expr0"},
                      Variable{"?result"}}},
                    subtree};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        groupBy.computeResultOnlyForTesting(false),
        ::testing::HasSubstr(
            "A non-grouped variable outside of an aggregate should have been "
            "rejected by the parser"),
        ad_utility::Exception);
  }
  {
    auto expr1 = std::make_unique<SetOfIntervalsExpression>();
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr1), "expr1"},
                      Variable{"?result"}}},
                    subtree};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        groupBy.computeResultOnlyForTesting(false),
        ::testing::HasSubstr("An expression returned an invalid type"),
        ad_utility::Exception);
  }
  {
    // Return empty vector.
    auto expr2 = std::make_unique<AggregationFunctionWithVector>(
        VectorWithMemoryLimit<ValueId>{qec->getAllocator()});
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr2), "expr2"},
                      Variable{"?result"}}},
                    subtree};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        groupBy.computeResultOnlyForTesting(false),
        ::testing::HasSubstr("An expression returned an invalid type"),
        ad_utility::Exception);
  }
  {
    // Return vector with 2 elements.
    auto expr3 = std::make_unique<AggregationFunctionWithVector>(
        VectorWithMemoryLimit{{Id::makeFromBool(true), Id::makeFromBool(false)},
                              qec->getAllocator()});
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr3), "expr3"},
                      Variable{"?result"}}},
                    subtree};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        groupBy.computeResultOnlyForTesting(false),
        ::testing::HasSubstr("An expression returned an invalid type"),
        ad_utility::Exception);
  }
  {
    // A vector with a single element should also be rejected.
    auto expr4 = std::make_unique<AggregationFunctionWithVector>(
        VectorWithMemoryLimit{{Id::makeFromBool(true)}, qec->getAllocator()});
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr4), "expr4"},
                      Variable{"?result"}}},
                    subtree};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        groupBy.computeResultOnlyForTesting(false),
        ::testing::HasSubstr("An expression returned an invalid type"),
        ad_utility::Exception);
  }
}

// _____________________________________________________________________________
TEST(GroupBy, countDistinctGraph) {
  using V = Variable;
  auto* qec = ad_utility::testing::getQec();
  {
    // Regression test for https://github.com/ad-freiburg/qlever/issues/2284
    auto subtree = ad_utility::makeExecutionTree<IndexScan>(
        qec, Permutation::Enum::PSO,
        SparqlTripleSimple{V{"?s"}, V{"?p"}, V{"?o"}, {{3, V{"?g"}}}});

    auto expr0 = std::make_unique<VariableExpression>(Variable{"?g"});
    auto expr1 = std::make_unique<CountExpression>(true, std::move(expr0));
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr1),
                                            "COUNT(DISTINCT ?g) AS ?gCount"},
                      Variable{"?gCount"}}},
                    std::move(subtree)};

    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(1)}}));
  }
  {
    auto subtree = ad_utility::makeExecutionTree<IndexScan>(
        qec, Permutation::Enum::PSO,
        SparqlTripleSimple{V{"?s"}, V{"?p"}, V{"?o"}, {{3, V{"?g"}}}},
        IndexScan::Graphs::Blacklist(TripleComponent{
            ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI)}));

    auto expr0 = std::make_unique<VariableExpression>(Variable{"?g"});
    auto expr1 = std::make_unique<CountExpression>(true, std::move(expr0));
    GroupBy groupBy{qec,
                    {},
                    {{SparqlExpressionPimpl{std::move(expr1),
                                            "COUNT(DISTINCT ?g) AS ?gCount"},
                      Variable{"?gCount"}}},
                    std::move(subtree)};

    auto result = groupBy.computeResultOnlyForTesting(false);
    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{Id::makeFromInt(0)}}));
  }
}

// _____________________________________________________________________________
TEST(GroupBy, strOnGroupedVariableWorks) {
  // This is a regression test for
  // https://github.com/ad-freiburg/qlever/issues/2349
  auto* qec = getQec();
  std::vector<IdTable> idTables;
  idTables.push_back(makeIdTableFromVector({{1}}, &Id::makeFromInt));
  idTables.push_back(makeIdTableFromVector({{2}, {2}, {3}}, &Id::makeFromInt));
  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec, std::move(idTables),
      std::vector<std::optional<Variable>>{Variable{"?x"}}, true,
      std::vector<ColumnIndex>{0});

  Alias alias{SparqlExpressionPimpl{
                  makeStrExpression(
                      std::make_unique<VariableExpression>(Variable{"?x"})),
                  "STR(?x) as ?y"},
              Variable{"?y"}};
  GroupBy groupBy{
      qec, {Variable{"?x"}}, {std::move(alias)}, std::move(subtree)};

  auto result = groupBy.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());

  std::vector<Result::IdTableVocabPair> resultPairs;
  for (auto& pair : result.idTables()) {
    resultPairs.push_back(std::move(pair));
  }

  ASSERT_EQ(resultPairs.size(), 2);
  const auto& [idTable0, localVocab0] = resultPairs.at(0);
  EXPECT_EQ(localVocab0.size(), 2);
  auto localVocabIndex0 =
      localVocab0.getIndexOrNullopt(localVocabEntryFromStringRepresentation(
          "\"1\"", qec->getLocalVocabContext()));
  ASSERT_TRUE(localVocabIndex0.has_value());
  auto localVocabIndex1 =
      localVocab0.getIndexOrNullopt(localVocabEntryFromStringRepresentation(
          "\"2\"", qec->getLocalVocabContext()));
  ASSERT_TRUE(localVocabIndex1.has_value());
  EXPECT_EQ(idTable0,
            makeIdTableFromVector(
                {{Id::makeFromInt(1),
                  Id::makeFromLocalVocabIndex(localVocabIndex0.value())},
                 {Id::makeFromInt(2),
                  Id::makeFromLocalVocabIndex(localVocabIndex1.value())}}));

  const auto& [idTable1, localVocab1] = resultPairs.at(1);
  EXPECT_EQ(localVocab1.size(), 1);
  auto localVocabIndex2 =
      localVocab1.getIndexOrNullopt(localVocabEntryFromStringRepresentation(
          "\"3\"", qec->getLocalVocabContext()));
  ASSERT_TRUE(localVocabIndex2.has_value());
  EXPECT_EQ(idTable1,
            makeIdTableFromVector(
                {{Id::makeFromInt(3),
                  Id::makeFromLocalVocabIndex(localVocabIndex2.value())}}));
}

namespace {
// An expression that throws an exception when it is evaluated while
// `*shouldThrow` is true, and else returns the integer 0.
class ThrowOnDemandExpression : public SparqlExpression {
  const bool* shouldThrow_;

 public:
  explicit ThrowOnDemandExpression(const bool* shouldThrow)
      : shouldThrow_{shouldThrow} {}

  // ___________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext*) const override {
    if (*shouldThrow_) {
      throw std::runtime_error{"Thrown on demand"};
    }
    return Id::makeFromInt(0);
  }

  // ___________________________________________________________________________
  std::string getCacheKey(const VariableToColumnMap&) const override {
    return "ThrowOnDemand";
  }

  // ___________________________________________________________________________
  bool isDeterministic() const override { return true; }

 private:
  // ___________________________________________________________________________
  ql::span<SparqlExpression::Ptr> childrenImpl() override { return {}; }
};
}  // namespace

// Test that an exception during the evaluation of the aliases doesn't affect
// later executions that use the same expressions. This is a regression test:
// the precomputed results that temporarily replace the aggregates and the
// grouped variables used to remain in the expressions after an exception.
TEST(GroupBy, exceptionDuringEvaluationDoesNotAffectLaterExecutions) {
  auto* qec = getQec();
  Variable x{"?x"};
  Variable y{"?y"};
  for (bool useHashMap : {true, false}) {
    SCOPED_TRACE(absl::StrCat("useHashMap: ", useHashMap));
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
            useHashMap);
    bool shouldThrow = false;

    // The alias `((COUNT(?y) + ?x) + <ThrowOnDemand>) AS ?z`.
    auto expression = makeAddExpression(
        makeAddExpression(std::make_unique<CountExpression>(
                              false, std::make_unique<VariableExpression>(y)),
                          std::make_unique<VariableExpression>(x)),
        std::make_unique<ThrowOnDemandExpression>(&shouldThrow));
    Alias alias{SparqlExpressionPimpl{std::move(expression), "alias"},
                Variable{"?z"}};

    // Create a `GROUP BY ?x` for the given `input`. All of them share the
    // expression of the `alias`. The hash map optimization requires a `Sort` as
    // the child, the `LazyGroupBy` a lazy input that is already sorted.
    auto makeGroupBy = [&](const VectorTable& input) {
      std::vector<IdTable> tables;
      tables.push_back(makeIdTableFromVector(input, I));
      auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, std::move(tables), std::vector<std::optional<Variable>>{x, y},
          true,
          useHashMap ? std::vector<ColumnIndex>{}
                     : std::vector<ColumnIndex>{0});
      if (useHashMap) {
        subtree = ad_utility::makeExecutionTree<Sort>(qec, std::move(subtree),
                                                      colIndices({0}));
      }
      return GroupByImpl{qec, {x}, {alias}, std::move(subtree)};
    };
    // The `LazyGroupBy` only evaluates groups that might continue in the next
    // block of the input, so use inputs with a single group.
    auto first = makeGroupBy({{1, 5}});
    auto second = makeGroupBy({{4, 5}, {4, 6}});

    shouldThrow = true;
    AD_EXPECT_THROW_WITH_MESSAGE(first.computeResultOnlyForTesting(false),
                                 ::testing::HasSubstr("Thrown on demand"));
    shouldThrow = false;

    EXPECT_EQ(second.computeResultOnlyForTesting(false).idTableView(),
              makeIdTableFromVector({{4, 6}}, I));
    EXPECT_EQ(first.computeResultOnlyForTesting(false).idTableView(),
              makeIdTableFromVector({{1, 2}}, I));
  }
}

// _____________________________________________________________________________
TEST(GroupBy, localVocabIsProperlyCloned) {
  // Regression test for https://github.com/ad-freiburg/qlever/issues/2445
  auto* qec = getQec();
  std::vector<IdTable> idTables;
  idTables.push_back(makeIdTableFromVector({{1}, {2}}, &Id::makeFromInt));
  idTables.push_back(makeIdTableFromVector({{2}}, &Id::makeFromInt));
  // This issue occurs only when the vocab contains any actual values.
  LocalVocab dummy = makeLocalVocab();
  dummy.getIndexAndAddIfNotContained(localVocabEntryFromStringRepresentation(
      "\"dummy\"", qec->getLocalVocabContext()));
  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec, std::move(idTables),
      std::vector<std::optional<Variable>>{Variable{"?x"}}, true,
      std::vector<ColumnIndex>{0}, std::move(dummy));

  Alias alias{SparqlExpressionPimpl{
                  makeStrExpression(
                      std::make_unique<VariableExpression>(Variable{"?x"})),
                  "STR(?x) as ?y"},
              Variable{"?y"}};
  GroupBy groupBy{
      qec, {Variable{"?x"}}, {std::move(alias)}, std::move(subtree)};

  auto result = groupBy.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());

  size_t expectedIndex = 0;
  std::array<std::string_view, 2> expected{"\"1\"", "\"2\""};

  for (const auto& [idTable, localVocab] : result.idTables()) {
    ASSERT_EQ(idTable.size(), 1);
    ASSERT_EQ(idTable.numColumns(), 2);
    Id id = idTable.at(0, 1);
    ASSERT_EQ(id.getDatatype(), Datatype::LocalVocabIndex);
    EXPECT_EQ(id.getLocalVocabIndex()->toStringRepresentation(),
              expected.at(expectedIndex));
    // New value + dummy value
    EXPECT_EQ(localVocab.size(), 2);
    EXPECT_TRUE(localVocab
                    .getIndexOrNullopt(localVocabEntryFromStringRepresentation(
                        std::string{expected.at(expectedIndex)},
                        qec->getLocalVocabContext()))
                    .has_value());
    expectedIndex++;
  }
  EXPECT_EQ(expectedIndex, expected.size());
}

namespace {
class GroupByLazyFixture : public ::testing::TestWithParam<bool> {
 protected:
  using V = Variable;
  QueryExecutionContext* qec_ = getQec();

  void SetUp() override { qec_->getQueryTreeCache().clearAll(); }

  // ___________________________________________________________________________
  static std::vector<std::optional<Variable>> vars(
      std::convertible_to<std::string> auto&&... strings) {
    std::vector<std::optional<Variable>> result;
    result.reserve(sizeof...(strings));
    (result.emplace_back(V{AD_FWD(strings)}), ...);
    return result;
  }

  // ___________________________________________________________________________
  static std::unique_ptr<SumExpression> makeSum(std::string name) {
    return std::make_unique<SumExpression>(
        false, std::make_unique<VariableExpression>(V{std::move(name)}));
  }

  // ___________________________________________________________________________
  template <size_t N>
  static void expectReturningIdTables(
      GroupBy& groupBy, const std::array<IdTable, N>& idTables,
      ad_utility::source_location sourceLocation = AD_CURRENT_SOURCE_LOC()) {
    auto l = generateLocationTrace(sourceLocation);
    bool lazyResult = GetParam();
    auto result = groupBy.computeResultOnlyForTesting(lazyResult);
    ASSERT_NE(result.isFullyMaterialized(), lazyResult);
    if (lazyResult) {
      size_t counter = 0;
      for (const Result::IdTableVocabPair& pair : result.idTables()) {
        ASSERT_LT(counter, idTables.size())
            << "Too many idTables yielded. Expected: " << idTables.size();
        EXPECT_EQ(idTables.at(counter), pair.idTable_);
        ++counter;
      }
      EXPECT_EQ(counter, idTables.size())
          << "Not enough idTables yielded. Expected: " << idTables.size();
    } else {
      IdTable aggregatedTable{groupBy.getResultWidth(), groupBy.allocator()};
      for (const IdTable& idTable : idTables) {
        aggregatedTable.insertAtEnd(idTable);
      }
      EXPECT_EQ(result.idTableView(), aggregatedTable);
    }
  }

  static IdTable makeIntTable(const std::vector<std::vector<IntOrId>>& data) {
    return makeIdTableFromVector(data, IntId);
  }

  GroupBy makeSumXGroupByY(std::vector<IdTable> idTables) {
    auto subtree = makeExecutionTree<ValuesForTesting>(
        qec_, std::move(idTables), vars("?x", "?y"), true,
        std::vector<ColumnIndex>{1});
    Alias alias{SparqlExpressionPimpl{makeSum("?x"), "SUM(?x)"}, V{"?sum"}};
    return {qec_, {V{"?y"}}, {std::move(alias)}, std::move(subtree)};
  }
};
}  // namespace

INSTANTIATE_TEST_SUITE_P(FalseTrue, GroupByLazyFixture, testing::Bool());

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, emptyGeneratorYieldsEmptyResult) {
  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::vector<IdTable>{}, vars("?x"), true,
      std::vector<ColumnIndex>{0});
  GroupBy groupBy{qec_, {V{"?x"}}, {}, std::move(subtree)};

  expectReturningIdTables<0>(groupBy, {});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, generatorWithEmptyTablesYieldsEmptyResult) {
  std::vector<IdTable> idTables;
  // Arbitrary count, could be anything greater than 0
  for (size_t i = 0; i < 7; ++i) {
    idTables.emplace_back(1, qec_->getAllocator());
  }

  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::move(idTables), vars("?x"), true, std::vector<ColumnIndex>{0});
  GroupBy groupBy{qec_, {V{"?x"}}, {}, std::move(subtree)};

  expectReturningIdTables<0>(groupBy, {});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, emptyIdTableIsSkipped) {
  // SELECT (SUM(?x) as ?sum) WHERE { ... } GROUP BY ?y
  // The first column is ?x, the second is ?y
  std::vector<IdTable> idTables;
  idTables.emplace_back(2, qec_->getAllocator());
  idTables.push_back(makeIntTable({{1, 0}}));
  idTables.emplace_back(2, qec_->getAllocator());
  idTables.emplace_back(2, qec_->getAllocator());
  idTables.push_back(makeIntTable({{2, 0}}));
  idTables.emplace_back(2, qec_->getAllocator());
  idTables.push_back(makeIntTable({{4, 1}}));
  idTables.emplace_back(2, qec_->getAllocator());

  GroupBy groupBy = makeSumXGroupByY(std::move(idTables));

  expectReturningIdTables<2>(groupBy,
                             {makeIntTable({{0, 3}}), makeIntTable({{1, 4}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, implicitGroupByWithNonEmptyInput) {
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1}}));
  idTables.push_back(makeIntTable({{2}}));
  idTables.push_back(makeIntTable({{4}}));

  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::move(idTables), vars("?x"), true, std::vector<ColumnIndex>{0});
  Alias alias{SparqlExpressionPimpl{makeSum("?x"), "SUM(?x)"}, V{"?sum"}};
  GroupBy groupBy{qec_, {}, {std::move(alias)}, std::move(subtree)};

  expectReturningIdTables<1>(groupBy, {makeIntTable({{7}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, groupsSpanningOverMultipleIdTables) {
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1, 0}, {2, 1}}));
  idTables.push_back(makeIntTable({{4, 1}, {8, 1}}));
  idTables.push_back(makeIntTable({{16, 1}, {32, 2}}));
  idTables.push_back(makeIntTable({{64, 2}, {128, 2}}));
  idTables.push_back(makeIntTable({{256, 3}}));
  idTables.push_back(makeIntTable({{512, 3}}));

  GroupBy groupBy = makeSumXGroupByY(std::move(idTables));

  expectReturningIdTables<4>(
      groupBy, {makeIntTable({{0, 1}}), makeIntTable({{1, 30}}),
                makeIntTable({{2, 224}}), makeIntTable({{3, 768}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, groupsAtTableBoundariesAreAggregatedCorrectly) {
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1, 0}}));
  idTables.push_back(makeIntTable({{2, 1}, {4, 1}}));
  idTables.push_back(makeIntTable({{8, 2}, {16, 2}}));

  GroupBy groupBy = makeSumXGroupByY(std::move(idTables));

  expectReturningIdTables<3>(groupBy,
                             {makeIntTable({{0, 1}}), makeIntTable({{1, 6}}),
                              makeIntTable({{2, 24}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, implicitGroupByWithEmptyInput) {
  std::vector<IdTable> idTables;
  idTables.emplace_back(1, qec_->getAllocator());

  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::move(idTables), vars("?x"), true, std::vector<ColumnIndex>{0});
  Alias alias{SparqlExpressionPimpl{makeSum("?x"), "SUM(?x)"}, V{"?sum"}};
  GroupBy groupBy{qec_, {}, {std::move(alias)}, std::move(subtree)};

  expectReturningIdTables<1>(groupBy, {makeIntTable({{0}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, groupsOfSize1AreAggregatedCorrectly) {
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1, 0}}));
  idTables.push_back(makeIntTable({{2, 1}, {4, 2}, {8, 3}}));
  idTables.push_back(makeIntTable({{16, 4}}));
  idTables.push_back(makeIntTable({{32, 5}, {64, 6}}));

  GroupBy groupBy = makeSumXGroupByY(std::move(idTables));

  expectReturningIdTables<4>(
      groupBy, {makeIntTable({{0, 1}, {1, 2}, {2, 4}}), makeIntTable({{3, 8}}),
                makeIntTable({{4, 16}, {5, 32}}), makeIntTable({{6, 64}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, nestedAggregateFunctionsWork) {
  // Test queries of the class `SELECT (CONCAT(STR(SUM(?x)), "---") as ?result)
  // ...` where the aggregate function is not on top of the expression tree.
  using L = TripleComponent::Literal;
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1, 0}}));
  idTables.push_back(makeIntTable({{2, 1}, {4, 1}, {8, 2}}));
  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::move(idTables), vars("?x", "?y"), true,
      std::vector<ColumnIndex>{1});

  std::vector<std::unique_ptr<SparqlExpression>> children;
  children.push_back(makeStrExpression(makeSum("?x")));
  children.push_back(std::make_unique<StringLiteralExpression>(
      L::fromStringRepresentation("\"---\"")));
  Alias alias{SparqlExpressionPimpl{makeConcatExpression(std::move(children)),
                                    "CONCAT(SUM(?x), \"---\")"},
              V{"?result"}};
  GroupBy groupBy{qec_, {V{"?y"}}, {std::move(alias)}, std::move(subtree)};
  // From here the code is similar to `expectReturningIdTables`, but checks the
  // local vocab state during consumption of the generator and uses it to
  // extract the required local vocab ids to match the result table against.
  auto result = groupBy.computeResultOnlyForTesting(GetParam());

  // Acquire the local vocab index for a given string representation if present.
  auto makeEntry = [this](std::string string, const LocalVocab& localVocab) {
    return localVocab.getIndexOrNullopt(localVocabEntryFromStringRepresentation(
        std::move(string), qec_->getLocalVocabContext()));
  };

  auto entryToId = [](std::optional<LocalVocabIndex> entry) {
    return Id::makeFromLocalVocabIndex(entry.value());
  };

  ASSERT_NE(result.isFullyMaterialized(), GetParam());
  auto i = IntId;

  if (GetParam()) {
    auto generator = result.idTables();

    auto iterator = generator.begin();
    ASSERT_NE(iterator, generator.end());
    EXPECT_EQ(iterator->localVocab_.size(), 2);
    auto entry1 = makeEntry("\"1---\"", iterator->localVocab_);
    auto entry2 = makeEntry("\"6---\"", iterator->localVocab_);
    EXPECT_EQ(iterator->idTable_,
              makeIdTableFromVector(
                  {{i(0), entryToId(entry1)}, {i(1), entryToId(entry2)}}));
    ++iterator;
    ASSERT_NE(iterator, generator.end());
    EXPECT_EQ(iterator->localVocab_.size(), 1);
    auto entry3 = makeEntry("\"8---\"", iterator->localVocab_);
    EXPECT_EQ(iterator->idTable_,
              makeIdTableFromVector({{i(2), entryToId(entry3)}}));

    EXPECT_EQ(++iterator, generator.end());

  } else {
    EXPECT_EQ(result.localVocab().size(), 3);
    auto entry1 = makeEntry("\"1---\"", result.localVocab());
    auto entry2 = makeEntry("\"6---\"", result.localVocab());
    auto entry3 = makeEntry("\"8---\"", result.localVocab());

    ASSERT_TRUE(entry1.has_value());
    ASSERT_TRUE(entry2.has_value());
    ASSERT_TRUE(entry3.has_value());

    EXPECT_EQ(result.idTableView(),
              makeIdTableFromVector({{i(0), entryToId(entry1)},
                                     {i(1), entryToId(entry2)},
                                     {i(2), entryToId(entry3)}}));
  }
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, aliasRenameWorks) {
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1}}));
  idTables.push_back(makeIntTable({{2}, {4}, {8}}));
  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::move(idTables), vars("?x"), true, std::vector<ColumnIndex>{0});
  Alias alias{SparqlExpressionPimpl{
                  std::make_unique<VariableExpression>(V{"?x"}), "?x as ?y"},
              V{"?y"}};
  GroupBy groupBy{qec_, {V{"?x"}}, {std::move(alias)}, std::move(subtree)};

  expectReturningIdTables<2>(groupBy, {makeIntTable({{1, 1}, {2, 2}, {4, 4}}),
                                       makeIntTable({{8, 8}})});
}

// _____________________________________________________________________________
TEST_P(GroupByLazyFixture, countStarWorks) {
  std::vector<IdTable> idTables;
  idTables.push_back(makeIntTable({{1}}));
  idTables.push_back(makeIntTable({{2}, {4}, {8}}));
  auto subtree = makeExecutionTree<ValuesForTesting>(
      qec_, std::move(idTables), vars("?x"), true, std::vector<ColumnIndex>{0});

  Alias alias{
      SparqlExpressionPimpl{makeCountStarExpression(false), "COUNT(*) as ?y"},
      V{"?y"}};
  // Second entry to avoid the COUNT(*) optimization
  Alias aliasDummy{
      SparqlExpressionPimpl{makeCountStarExpression(false), "COUNT(*) as ?z"},
      V{"?z"}};
  GroupBy groupBy{
      qec_, {}, {std::move(alias), std::move(aliasDummy)}, std::move(subtree)};

  expectReturningIdTables<1>(groupBy, {makeIntTable({{4, 4}})});
}

// _____________________________________________________________________________
TEST(GroupBy, isDeterministic) {
  using namespace sparqlExpression;
  auto* qec = ad_utility::testing::getQec();
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, IdTable{1, qec->getAllocator()},
      std::vector<std::optional<Variable>>{Variable{"?x"}});

  // Deterministic expression.
  {
    Alias detAlias{
        SparqlExpressionPimpl{
            std::make_unique<SumExpression>(
                false, std::make_unique<VariableExpression>(Variable{"?x"})),
            "SUM(?x)"},
        Variable{"?sum"}};
    GroupBy gb{qec, {Variable{"?x"}}, {detAlias}, subtree};
    EXPECT_TRUE(gb.isDeterministic());
  }

  // Non-deterministic expression.
  {
    Alias nonDetAlias{
        SparqlExpressionPimpl{makeUniqueBlankNodeExpression(), "BNODE()"},
        Variable{"?bn"}};
    GroupBy gb{qec, {}, {nonDetAlias}, subtree};
    EXPECT_FALSE(gb.isDeterministic());
  }
}

// _____________________________________________________________________________
TEST(GroupBy, isDeterministicOfNestedGroupBys) {
  auto* qec = ad_utility::testing::getQec();
  Variable x{"?x"};
  std::shared_ptr<QueryExecutionTree> tree =
      ad_utility::makeExecutionTree<ValuesForTestingCountingDeterminismChecks>(
          qec, makeIdTableFromVector({{1}}),
          std::vector<std::optional<Variable>>{x}, false,
          std::vector<ColumnIndex>{0});
  auto leaf = std::dynamic_pointer_cast<
      const ValuesForTestingCountingDeterminismChecks>(
      tree->getRootOperation());
  ASSERT_NE(leaf, nullptr);

  // The leaf of a chain of nested `GROUP BY`s must be visited exactly once.
  // Previously, `GroupBy::isDeterministicImpl()` recursed into the subtree in
  // addition to `Operation::isDeterministic()`, which made this exponential in
  // the nesting depth, see https://github.com/ad-freiburg/qlever/issues/3557.
  for (size_t i = 0; i < 40; ++i) {
    tree = ad_utility::makeExecutionTree<GroupBy>(
        qec, std::vector<Variable>{x}, std::vector<Alias>{}, std::move(tree));
  }
  EXPECT_TRUE(tree->getRootOperation()->isDeterministic());
  EXPECT_EQ(leaf->numDeterminismChecks(), 1);
}

// Regression tests for https://github.com/ad-freiburg/qlever/issues/2960

// _____________________________________________________________________________
TEST(GroupBy, RegexOnGroupedVariable) {
  auto* qec = getQec("<a> <p> \"abc\" . <b> <p> \"abc\" . <c> <p> \"xyz\" .");
  auto getId = makeGetId(qec->getIndex());
  Id abc = getId("\"abc\"");
  Id xyz = getId("\"xyz\"");
  Variable o{"?o"};
  Id T = Id::makeFromBool(true);
  Id F = Id::makeFromBool(false);

  auto makeSubtree = [qec, &abc, &xyz, &o]() {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, makeIdTableFromVector({{abc}, {abc}, {xyz}}),
        std::vector<std::optional<Variable>>{o}, false,
        std::vector<ColumnIndex>{0});
  };

  auto runRegex = [qec, &o, &makeSubtree](SparqlExpression::Ptr regex) {
    GroupByImpl groupBy{qec,
                        {o},
                        {Alias{SparqlExpressionPimpl{std::move(regex), "regex"},
                               Variable{"?m"}}},
                        makeSubtree()};
    return groupBy.computeResultOnlyForTesting(false);
  };

  // Test Prefix-regex expression.
  EXPECT_EQ(runRegex(makeRegexExpression(
                         std::make_unique<VariableExpression>(o),
                         std::make_unique<StringLiteralExpression>(lit("^abc")),
                         nullptr))
                .idTableView(),
            makeIdTableFromVector({{abc, T}, {xyz, F}}));

  // Test regular regex expression.
  EXPECT_EQ(runRegex(makeRegexExpression(
                         std::make_unique<VariableExpression>(o),
                         std::make_unique<StringLiteralExpression>(lit("b")),
                         nullptr))
                .idTableView(),
            makeIdTableFromVector({{abc, T}, {xyz, F}}));
}

// _____________________________________________________________________________
TEST(GroupBy, RegexOnGroupedVariableHashMapOptimization) {
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);
  auto* qec = getQec("<a> <p> \"abc\" . <b> <p> \"abc\" . <c> <p> \"xyz\" .");
  auto getId = makeGetId(qec->getIndex());
  Id abc = getId("\"abc\"");
  Id xyz = getId("\"xyz\"");
  Variable o{"?o"};
  Variable y{"?y"};
  Id T = Id::makeFromBool(true);
  Id F = Id::makeFromBool(false);

  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{abc, I(1)}, {abc, I(2)}, {xyz, I(3)}}),
      std::vector<std::optional<Variable>>{o, y});
  auto sorted =
      ad_utility::makeExecutionTree<Sort>(qec, values, colIndices({0}));

  auto count = std::make_unique<CountExpression>(
      false, std::make_unique<VariableExpression>(y));
  auto regex = makeRegexExpression(
      std::make_unique<VariableExpression>(o),
      std::make_unique<StringLiteralExpression>(lit("^abc")), nullptr);

  GroupByImpl groupBy{
      qec,
      {std::move(o)},
      {Alias{SparqlExpressionPimpl{std::move(count), "count"}, Variable{"?c"}},
       Alias{SparqlExpressionPimpl{std::move(regex), "regex"}, Variable{"?m"}}},
      std::move(sorted)};

  EXPECT_EQ(groupBy.computeResultOnlyForTesting(false).idTableView(),
            makeIdTableFromVector({{abc, I(2), T}, {xyz, I(1), F}}));
}

// _____________________________________________________________________________
TEST(GroupBy, CoalesceOnGroupedVariable) {
  auto* qec = getQec("<a> <p> \"abc\" . <b> <p> \"abc\" . <c> <p> \"xyz\" .");
  auto getId = makeGetId(qec->getIndex());
  Id abc = getId("\"abc\"");
  Id xyz = getId("\"xyz\"");
  Variable o{"?o"};

  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{abc}, {abc}, {xyz}}),
      std::vector<std::optional<Variable>>{o}, false,
      std::vector<ColumnIndex>{0});

  std::vector<SparqlExpression::Ptr> children;
  children.push_back(std::make_unique<VariableExpression>(o));
  auto coalesce = makeCoalesceExpression(std::move(children));

  GroupByImpl groupBy{
      qec,
      {std::move(o)},
      {Alias{SparqlExpressionPimpl{std::move(coalesce), "coalesce"},
             Variable{"?c"}}},
      std::move(subtree)};

  EXPECT_EQ(groupBy.computeResultOnlyForTesting(false).idTableView(),
            makeIdTableFromVector({{abc, abc}, {xyz, xyz}}));
}

// _____________________________________________________________________________
TEST(GroupBy, CoalesceWithGroupedVariableAndSample) {
  auto* qec = getQec();
  Variable missing{"?missing"};
  Variable v{"?v"};
  Id U = Id::makeUndefined();

  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{U, I(7)}, {U, I(7)}}),
      std::vector<std::optional<Variable>>{missing, v}, false,
      std::vector<ColumnIndex>{0});

  std::vector<SparqlExpression::Ptr> children;
  children.push_back(std::make_unique<VariableExpression>(missing));
  children.push_back(std::make_unique<SampleExpression>(
      false, std::make_unique<VariableExpression>(v)));
  auto coalesce = makeCoalesceExpression(std::move(children));

  GroupByImpl groupBy{
      qec,
      {std::move(missing)},
      {Alias{SparqlExpressionPimpl{std::move(coalesce), "coalesce"},
             Variable{"?c"}}},
      std::move(subtree)};

  EXPECT_EQ(groupBy.computeResultOnlyForTesting(false).idTableView(),
            makeIdTableFromVector({{U, I(7)}}));
}

// _____________________________________________________________________________
TEST(GroupBy, CoalesceWithAggregatesOfOptionalValues) {
  auto* qec = getQec();
  Variable work{"?work"};
  Variable date{"?date"};
  Variable start{"?start"};
  Id U = Id::makeUndefined();
  Id date2000 = Id::makeFromDate(DateYearOrDuration{Date{2000, 1, 1}});
  Id date1990 = Id::makeFromDate(DateYearOrDuration{Date{1990, 1, 1}});

  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector(
          {{I(1), date2000, U}, {I(1), date2000, U}, {I(2), U, date1990}}),
      std::vector<std::optional<Variable>>{work, date, start}, false,
      std::vector<ColumnIndex>{0});

  std::vector<SparqlExpression::Ptr> children;
  children.push_back(std::make_unique<MinExpression>(
      false, makeYearExpression(std::make_unique<VariableExpression>(date))));
  children.push_back(std::make_unique<MinExpression>(
      false, makeYearExpression(std::make_unique<VariableExpression>(start))));
  auto coalesce = makeCoalesceExpression(std::move(children));

  GroupByImpl groupBy{
      qec,
      {std::move(work)},
      {Alias{SparqlExpressionPimpl{std::move(coalesce), "coalesce"},
             Variable{"?year"}}},
      std::move(subtree)};

  EXPECT_EQ(groupBy.computeResultOnlyForTesting(false).idTableView(),
            makeIdTableFromVector({{I(1), I(2000)}, {I(2), I(1990)}}));
}

// _____________________________________________________________________________
// An aggregate that is wrapped inside a `COALESCE` used to make an implicit
// `GROUP BY` (no `GROUP BY` variables) over an empty input fail, because the
// `COALESCE` returned an empty vector (the evaluation context has size zero)
// where `GroupBy` requires a constant.
TEST(GroupBy, CoalesceWithAggregateOnEmptyImplicitGroup) {
  auto* qec = getQec();
  Variable o{"?o"};
  Id U = Id::makeUndefined();

  // Build `SELECT (COALESCE(makeChildren()...) AS ?c) WHERE { ... }` without a
  // `GROUP BY` over an input with zero rows.
  auto makeGroupBy = [qec, &o](const auto& makeChildren, bool inputIsLazy) {
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, IdTable{1, qec->getAllocator()},
        std::vector<std::optional<Variable>>{o});
    // The `GroupBy` always requests a lazy input (all the aggregates below
    // support that), so the input has to be forced to be materialized for the
    // materialized code path to be taken.
    dynamic_cast<ValuesForTesting&>(*subtree->getRootOperation())
        .forceFullyMaterialized() = !inputIsLazy;
    return GroupByImpl{
        qec,
        {},
        {Alias{SparqlExpressionPimpl{makeCoalesceExpression(makeChildren()),
                                     "coalesce"},
               Variable{"?c"}}},
        std::move(subtree)};
  };

  // Check the value of that `COALESCE` for both the fully materialized code
  // path (`doGroupBy`) and the lazy code path (`processEmptyImplicitGroup`).
  auto expectCoalesce = [qec, &makeGroupBy](const auto& makeChildren,
                                            Id expected,
                                            ad_utility::source_location l =
                                                AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto expectedTable = makeIdTableFromVector({{expected}});

    // The two runs below compute the same subtree, so the cache has to be
    // cleared in between, else the second run reuses the (materialized)
    // result of the first one.
    qec->getQueryTreeCache().clearAll();
    EXPECT_EQ(makeGroupBy(makeChildren, false)
                  .computeResultOnlyForTesting(false)
                  .idTableView(),
              expectedTable);

    qec->getQueryTreeCache().clearAll();
    auto groupBy = makeGroupBy(makeChildren, true);
    auto result = groupBy.computeResultOnlyForTesting(true);
    ASSERT_FALSE(result.isFullyMaterialized());
    std::vector<IdTable> tables;
    for (auto& [idTable, localVocab] : result.idTables()) {
      tables.push_back(std::move(idTable));
    }
    ASSERT_EQ(tables.size(), 1);
    EXPECT_EQ(tables.at(0), expectedTable);
  };

  auto sum = [&o]() {
    return std::make_unique<SumExpression>(
        false, std::make_unique<VariableExpression>(o));
  };
  auto min = [&o]() {
    return std::make_unique<MinExpression>(
        false, std::make_unique<VariableExpression>(o));
  };
  auto max = [&o]() {
    return std::make_unique<MaxExpression>(
        false, std::make_unique<VariableExpression>(o));
  };
  auto constant = [](Id id) {
    return [id]() { return std::make_unique<IdExpression>(id); };
  };
  // Turn a set of factories for the individual children into a factory for the
  // whole vector of children (which has to be created anew for each `GroupBy`).
  auto children = [](auto... makeChild) {
    return [makeChild...]() {
      std::vector<SparqlExpression::Ptr> result;
      (result.push_back(makeChild()), ...);
      return result;
    };
  };

  // `SUM` of the empty group is `0`, so the first child already binds the
  // result.
  expectCoalesce(children(sum, constant(I(1))), I(0));
  // `MIN` and `MAX` of the empty group are UNDEF, so the fallback is used.
  expectCoalesce(children(min, constant(I(1))), I(1));
  expectCoalesce(children(max, constant(I(1))), I(1));
  // If all the children are unbound, the result is UNDEF.
  expectCoalesce(children(min, max), U);
  // A `COALESCE` without any children is always UNDEF.
  expectCoalesce(children(), U);
}

// _____________________________________________________________________________
TEST(GroupBy, BlankNodeInGroupBy) {
  auto* qec = getQec();
  Variable o{"?o"};
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, makeIdTableFromVector({{I(1)}, {I(1)}, {I(2)}}),
      std::vector<std::optional<Variable>>{o}, false,
      std::vector<ColumnIndex>{0});

  GroupByImpl groupBy{
      qec,
      {std::move(o)},
      {Alias{SparqlExpressionPimpl{makeUniqueBlankNodeExpression(), "bnode"},
             Variable{"?b"}}},
      std::move(subtree)};

  const auto result = groupBy.computeResultOnlyForTesting(false);
  const auto& table = result.idTableView();
  ASSERT_EQ(table.numRows(), 2);
  EXPECT_EQ(table(0, 0), I(1));
  EXPECT_EQ(table(1, 0), I(2));
  // Each group produces exactly one well-formed, distinct blank node.
  EXPECT_EQ(table(0, 1).getDatatype(), Datatype::BlankNodeIndex);
  EXPECT_EQ(table(1, 1).getDatatype(), Datatype::BlankNodeIndex);
  EXPECT_NE(table(0, 1), table(1, 1));
}

// Test that `makeTreeWithStrippedColumns` strips the subtree to the requested
// variables plus the variables that the `GroupBy` groups by or that its
// aliases read, drops the aliases whose target is not requested, and adds a
// `StripColumns` operation for the variables that the parent did not request.
TEST(GroupBy, makeTreeWithStrippedColumns) {
  using ::column_stripping_test_helpers::hasRootOperation;
  using ::column_stripping_test_helpers::isStrippedColumns;
  using ::testing::ElementsAre;
  using ::testing::Key;
  using ::testing::UnorderedElementsAre;
  // A subtree with the variables `?a`, `?b`, `?c` and `?d`.
  auto qec = ad_utility::testing::getQec();
  auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec,
      makeIdTableFromVector({{I(6), I(6), I(3), I(6)},
                             {I(6), I(6), I(3), I(5)},
                             {I(3), I(5), I(5), I(4)},
                             {I(1), I(2), I(5), I(1)}}),
      std::vector<std::optional<V>>{V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}});
  auto strip = [&](std::vector<Variable> groupByVariables,
                   std::vector<Alias> aliases, std::set<V> requestedVariables) {
    GroupBy groupBy(qec, groupByVariables, aliases, values);
    auto tree = groupBy.makeTreeWithStrippedColumns(requestedVariables);
    AD_CONTRACT_CHECK(tree.has_value() && tree.value() != nullptr);
    return std::move(tree).value();
  };
  Alias alias(
      SparqlExpressionPimpl{
          std::make_unique<SumExpression>(
              false, std::make_unique<VariableExpression>(Variable{"?b"})),
          "SUM(?b)"},
      Variable{"?sumB"});

  // `GroupBy` `?a` and compute alias `?sumB` from `?b`. `?a` and `?sumB`
  // requested: the result has `?a` and `?sumB`.
  {
    auto tree = strip({V{"?a"}}, {alias}, {V{"?a"}, V{"?sumB"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<GroupBy>(
                    {V{"?a"}, V{"?sumB"}},
                    matchesIdTableFromVector(
                        {{I(1), I(2)}, {I(3), I(5)}, {I(6), I(12)}})));
  }

  // `GroupBy` `?b` and `?c` and compute alias `?sumB` from `?b`. `?b`, `?c` and
  // `?sumB` requested: `?a` and `?d` are stripped and the columns are
  // renumbered.
  {
    auto tree =
        strip({V{"?b"}, V{"?c"}}, {alias}, {V{"?b"}, V{"?c"}, V{"?sumB"}});
    auto groupBy = std::dynamic_pointer_cast<GroupBy>(tree->getRootOperation());
    ASSERT_TRUE(groupBy);
    EXPECT_THAT(groupBy->resultSortedOn(), ElementsAre(0, 1));
    EXPECT_EQ(tree->getVariableColumn(V{"?b"}), 0u);
    EXPECT_EQ(tree->getVariableColumn(V{"?c"}), 1u);
    EXPECT_EQ(tree->getVariableColumn(V{"?sumB"}), 2u);
  }

  // A requested variable that the subtree does not have is ignored.
  {
    auto tree =
        strip({V{"?a"}}, {alias}, {V{"?a"}, V{"?sumB"}, V{"?notValid"}});
    EXPECT_THAT(tree->getVariableColumns(),
                UnorderedElementsAre(Key(V{"?a"}), Key(V{"?sumB"})));
  }

  // `GroupBy` `?a` and `?c` and compute alias `?sumB` from `?b`. `?sumB` and
  // `?c` requested: the result has `?sumB` and `?c`, a `StripColumns` on top
  // removes `?a`.
  {
    auto tree = strip({V{"?a"}, V{"?c"}}, {alias}, {V{"?c"}, V{"?sumB"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?c"}, V{"?sumB"}},
                    matchesIdTableFromVector(
                        {{I(5), I(2)}, {I(5), I(5)}, {I(3), I(12)}})));

    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                isStrippedColumns<GroupBy>(
                    {V{"?a"}, V{"?c"}, V{"?sumB"}},
                    matchesIdTableFromVector({{I(1), I(5), I(2)},
                                              {I(3), I(5), I(5)},
                                              {I(6), I(3), I(12)}})));
  }

  // All variables requested: nothing is stripped and the result has the
  // additional column `?sumB`.
  {
    auto tree = strip({V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}}, {alias},
                      {V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}, V{"?sumB"}});
    EXPECT_THAT(
        tree.get(),
        isStrippedColumns<GroupBy>(
            {V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}, V{"?sumB"}},
            matchesIdTableFromVector({{I(1), I(2), I(5), I(1), I(2)},
                                      {I(3), I(5), I(5), I(4), I(5)},
                                      {I(6), I(6), I(3), I(5), I(6)},
                                      {I(6), I(6), I(3), I(6), I(6)}})));
  }

  // `GroupBy` `?a` and `?c` and compute alias `?sumB` from `?b`. `?a` and `?c`
  // requested: the result has `?a` and `?c`, the alias is erased from the
  // `GroupBy` operation, as its target is not requested.
  {
    auto tree = strip({V{"?a"}, V{"?c"}}, {alias}, {V{"?a"}, V{"?c"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<GroupBy>(
                    {V{"?a"}, V{"?c"}},
                    matchesIdTableFromVector(
                        {{I(1), I(5)}, {I(3), I(5)}, {I(6), I(3)}})));
    auto groupBy = std::dynamic_pointer_cast<GroupBy>(tree->getRootOperation());
    ASSERT_TRUE(groupBy);
    EXPECT_EQ(groupBy->aliases(), std::vector<Alias>{});
  }

  // The alias `?twiceSumB` reads the target of the alias `?sumB`. Only
  // `?twiceSumB` requested: both aliases are kept, a `StripColumns` on top
  // removes `?a` and `?sumB`.
  {
    Alias twiceSumB(
        SparqlExpressionPimpl{
            makeMultiplyExpression(
                std::make_unique<VariableExpression>(Variable{"?sumB"}),
                std::make_unique<IdExpression>(I(2))),
            "?sumB * 2"},
        Variable{"?twiceSumB"});
    auto tree = strip({V{"?a"}}, {alias, twiceSumB}, {V{"?twiceSumB"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<StripColumns>(
                    {V{"?twiceSumB"}},
                    matchesIdTableFromVector({{I(4)}, {I(10)}, {I(24)}})));
    EXPECT_THAT(tree->getRootOperation()->getChildren().at(0),
                isStrippedColumns<GroupBy>(
                    {V{"?a"}, V{"?sumB"}, V{"?twiceSumB"}},
                    matchesIdTableFromVector({{I(1), I(2), I(4)},
                                              {I(3), I(5), I(10)},
                                              {I(6), I(12), I(24)}})));
  }

  // A `COUNT(DISTINCT *)` alias reads all columns of the subtree. If it is
  // requested, nothing can be stripped (`std::nullopt`), if it is not
  // requested, it is dropped like any other alias.
  {
    Alias countDistinctStar(SparqlExpressionPimpl{makeCountStarExpression(true),
                                                  "COUNT(DISTINCT *)"},
                            Variable{"?count"});
    GroupBy groupBy(qec, {V{"?a"}}, {countDistinctStar}, values);
    EXPECT_EQ(groupBy.makeTreeWithStrippedColumns({V{"?count"}}), std::nullopt);
    auto tree =
        strip({V{"?a"}}, {countDistinctStar, alias}, {V{"?a"}, V{"?sumB"}});
    EXPECT_THAT(tree.get(),
                isStrippedColumns<GroupBy>(
                    {V{"?a"}, V{"?sumB"}},
                    matchesIdTableFromVector(
                        {{I(1), I(2)}, {I(3), I(5)}, {I(6), I(12)}})));
  }

  // A `GroupBy` on a variable that the subtree does not have groups by nothing,
  // but unlike an implicit `GroupBy` has no group for an empty input. This is
  // preserved by the stripping.
  {
    auto emptyValues = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, IdTable{4, qec->getAllocator()},
        std::vector<std::optional<V>>{V{"?a"}, V{"?b"}, V{"?c"}, V{"?d"}});
    Alias sumC(
        SparqlExpressionPimpl{
            std::make_unique<SumExpression>(
                false, std::make_unique<VariableExpression>(V{"?c"})),
            "SUM(?c)"},
        Variable{"?sumC"});
    GroupBy groupBy(qec, {V{"?notInSubtree"}}, {alias, sumC}, emptyValues);
    auto tree = groupBy.makeTreeWithStrippedColumns({V{"?sumB"}}).value();
    EXPECT_THAT(tree.get(), hasRootOperation<GroupBy>());
    EXPECT_EQ(tree->getRootOperation()->getDescriptor(),
              "GroupBy on unbound variables");
    EXPECT_EQ(tree->getResult(false)->idTableView().numRows(), 0u);
  }

  // An alias with an `EXISTS`: the constructor of `GroupBy` adds an
  // `ExistsJoin` for it. When the constructor is called with a subtree that
  // already contains this `ExistsJoin` (in `clone` and in
  // `makeTreeWithStrippedColumns`), the column of the `EXISTS` must survive the
  // stripping in the constructor, otherwise a second `ExistsJoin` is added.
  {
    // The constructor of `GroupBy` only strips columns if this is enabled (the
    // default is `false`).
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::stripColumns_>(true);

    // `EXISTS { ?a <predicate> ?x }`, correlated only with the grouped `?a`.
    using ::column_stripping_test_helpers::countOperations;
    using ::column_stripping_test_helpers::makeExistsExpression;
    auto [existsPimpl, existsVar] = makeExistsExpression("<predicate>");
    Alias existsAlias(std::move(existsPimpl), Variable{"?target"});

    // `GroupBy` `?a` with an `EXISTS` expression should result in one added
    // `ExistsJoin` operation as a child of `GroupBy`. The columns delivered by
    // `ExistsJoin` are `?a` and `existsVar`, `?b`, `?c` and `?d` are stripped.
    GroupBy groupBy(qec, {V{"?a"}}, {existsAlias}, values);
    ASSERT_EQ(groupBy.computeVariableToColumnMap().size(), 2u);
    ASSERT_EQ(groupBy.getChildren().size(), 1u);
    ASSERT_FALSE(groupBy.getChildren().at(0)->containsVariable(V{"?b"}));
    ASSERT_TRUE(groupBy.getChildren().at(0)->containsVariable(existsVar));
    ASSERT_TRUE(groupBy.getChildren().at(0)->containsVariable(V{"?a"}));
    ASSERT_EQ(countOperations<ExistsJoin>(groupBy), 1u);

    // There should only be one `ExistsJoin` in the tree after cloning.
    auto clone = groupBy.clone();
    EXPECT_EQ(countOperations<ExistsJoin>(*clone), 1u);

    // There should only be one `ExistsJoin` in the tree after stripping (with
    // and without the `StripColumns` on top).
    for (const auto& requested :
         {std::set<V>{V{"?a"}, V{"?target"}}, std::set<V>{V{"?target"}}}) {
      auto tree = groupBy.makeTreeWithStrippedColumns(requested);
      ASSERT_TRUE(tree.has_value() && tree.value() != nullptr);
      EXPECT_EQ(countOperations<ExistsJoin>(*tree.value()), 1u);
    }
  }
}

// Test that a `GROUP BY` on unbound variables has one group for a non-empty
// input, but, unlike an implicit `GROUP BY`, none for an empty input.
TEST(GroupBy, GroupByUnboundVariable) {
  auto* qec = getQec();
  Variable x{"?x"};
  Variable unbound{"?unbound"};

  auto makeSubtree = [qec, &x](IdTable input, bool inputIsLazy) {
    auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(input), std::vector<std::optional<Variable>>{x});
    dynamic_cast<ValuesForTesting&>(*subtree->getRootOperation())
        .forceFullyMaterialized() = !inputIsLazy;
    return subtree;
  };
  auto sum = [&x]() {
    return Alias{SparqlExpressionPimpl{
                     std::make_unique<SumExpression>(
                         false, std::make_unique<VariableExpression>(x)),
                     "SUM(?x)"},
                 Variable{"?sum"}};
  };
  // `COUNT(*)` is computed by `computeCountStar` for an implicit `GROUP BY`.
  auto countStar = []() {
    return Alias{
        SparqlExpressionPimpl{makeCountStarExpression(false), "COUNT(*)"},
        Variable{"?count"}};
  };

  // Compute `GROUP BY ?unbound` (implicit `GROUP BY` if `implicit`) with the
  // alias `makeAlias()` (none for `nullptr`) on the materialized and the lazy
  // path, check that both agree, and return the result.
  auto compute = [&](IdTable input, auto makeAlias, bool implicit,
                     ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    std::optional<IdTable> firstResult;
    for (bool inputIsLazy : {false, true}) {
      // Clear the cache, else the second run reuses the first one's result.
      qec->getQueryTreeCache().clearAll();
      std::vector<Alias> aliases;
      if constexpr (!std::is_same_v<decltype(makeAlias), std::nullptr_t>) {
        aliases.push_back(makeAlias());
      }
      GroupByImpl groupBy{
          qec,
          implicit ? std::vector<Variable>{} : std::vector<Variable>{unbound},
          std::move(aliases), makeSubtree(input.clone(), inputIsLazy)};
      EXPECT_TRUE(groupBy.groupByVariables().empty());
      auto result = groupBy.computeResultOnlyForTesting(inputIsLazy);
      IdTable table{groupBy.getResultWidth(), qec->getAllocator()};
      if (result.isFullyMaterialized()) {
        table = result.idTableView().clone();
      } else {
        for (auto& [idTable, localVocab] : result.idTables()) {
          table.insertAtEnd(idTable);
        }
      }
      if (firstResult.has_value()) {
        EXPECT_EQ(table, firstResult.value());
      } else {
        firstResult = std::move(table);
      }
    }
    return std::move(firstResult).value();
  };

  auto emptyInput = [qec]() { return IdTable{1, qec->getAllocator()}; };
  auto nonEmptyInput = []() {
    return makeIdTableFromVector({{I(1)}, {I(2)}, {I(4)}});
  };

  // Empty input: no group, but one for the implicit `GROUP BY`.
  EXPECT_EQ(compute(emptyInput(), sum, false).numRows(), 0);
  EXPECT_EQ(compute(emptyInput(), countStar, false).numRows(), 0);
  EXPECT_EQ(compute(emptyInput(), nullptr, false).numRows(), 0);
  EXPECT_EQ(compute(emptyInput(), sum, true), makeIdTableFromVector({{I(0)}}));
  EXPECT_EQ(compute(emptyInput(), countStar, true),
            makeIdTableFromVector({{I(0)}}));

  // Non-empty input: one group in both cases.
  for (bool implicit : {false, true}) {
    EXPECT_EQ(compute(nonEmptyInput(), sum, implicit),
              makeIdTableFromVector({{I(7)}}));
    EXPECT_EQ(compute(nonEmptyInput(), countStar, implicit),
              makeIdTableFromVector({{I(3)}}));
    EXPECT_EQ(compute(nonEmptyInput(), nullptr, implicit).numRows(), 1);
  }

  // Both cases differ in the cache key, descriptor and `knownEmptyResult()`.
  auto subtree = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec, emptyInput(), std::vector<std::optional<Variable>>{x});
  GroupBy groupByUnbound{qec, {unbound}, {sum()}, subtree};
  GroupBy groupByImplicit{qec, {}, {sum()}, subtree};
  EXPECT_NE(groupByUnbound.getCacheKey(), groupByImplicit.getCacheKey());
  EXPECT_EQ(groupByUnbound.getDescriptor(), "GroupBy on unbound variables");
  EXPECT_EQ(groupByImplicit.getDescriptor(), "GroupBy (implicit)");
  EXPECT_TRUE(groupByUnbound.knownEmptyResult());
  EXPECT_FALSE(groupByImplicit.knownEmptyResult());

  auto clone = groupByUnbound.clone();
  EXPECT_THAT(groupByUnbound, IsDeepCopy(*clone));
  EXPECT_EQ(clone->getCacheKey(), groupByUnbound.getCacheKey());
  EXPECT_TRUE(clone->knownEmptyResult());
}

// Test that the hash map optimization is not applied to a `GROUP BY` without
// `GROUP BY` columns. It used to be applied anyway (if the input is a `Sort`),
// which crashed for a non-empty input and returned no row for an empty input
// with an implicit `GROUP BY`.
TEST(GroupBy, HashMapOptimizationWithoutGroupByColumns) {
  auto* qec = getQec();
  Variable x{"?x"};
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
          true);

  auto compute = [&](IdTable input, std::vector<Variable> groupByVariables) {
    qec->getQueryTreeCache().clearAll();
    auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
        qec, std::move(input), std::vector<std::optional<Variable>>{x});
    auto sorted = ad_utility::makeExecutionTree<Sort>(qec, std::move(values),
                                                      colIndices({0}));
    GroupByImpl groupBy{
        qec,
        std::move(groupByVariables),
        {Alias{SparqlExpressionPimpl{
                   std::make_unique<SumExpression>(
                       false, std::make_unique<VariableExpression>(x)),
                   "SUM(?x)"},
               Variable{"?sum"}}},
        std::move(sorted)};
    return groupBy.computeResultOnlyForTesting(false).idTableView().clone();
  };

  auto emptyInput = [qec]() { return IdTable{1, qec->getAllocator()}; };
  auto nonEmptyInput = []() { return makeIdTableFromVector({{I(1)}, {I(2)}}); };
  Variable unbound{"?unbound"};

  EXPECT_EQ(compute(emptyInput(), {}), makeIdTableFromVector({{I(0)}}));
  EXPECT_EQ(compute(nonEmptyInput(), {}), makeIdTableFromVector({{I(3)}}));
  EXPECT_EQ(compute(emptyInput(), {unbound}).numRows(), 0);
  EXPECT_EQ(compute(nonEmptyInput(), {unbound}),
            makeIdTableFromVector({{I(3)}}));
}

// Test that an IRI that is computed inside of an aggregate and that can be
// encoded directly in an `Id` (see `EncodedIriManager`) gets that `Id`, both
// with and without the hash map optimization.
TEST(GroupBy, aggregateOfComputedEncodableIri) {
  TestIndexConfig config{"<http://example.org/1> <p> <o> ."};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://example.org/"};
  auto* qec = getQec(std::move(config));
  const auto& encodedIriManager = qec->getIndex().encodedIriManager();
  auto encoded = [&](std::string_view iri) {
    return encodedIriManager.encode(iri).value();
  };

  std::string query =
      "SELECT ?g (MIN(IRI(CONCAT(\"http://example.org/\", ?n))) AS ?min) "
      "(MAX(IRI(CONCAT(\"http://example.org/\", ?n))) AS ?max) "
      "WHERE { VALUES (?g ?n) { (1 \"5\") (2 \"6\") (2 \"7\") } } GROUP BY ?g";
  for (bool hashMapEnabled : {true, false}) {
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::groupByHashMapEnabled_>(
            hashMapEnabled);
    qec->clearCacheUnpinnedOnly();
    auto parsedQuery = SparqlParser::parseQuery(&encodedIriManager,
                                                makeAllocator(), query, {});
    QueryPlanner qp{qec, std::make_shared<ad_utility::CancellationHandle<>>()};
    auto qet = qp.createExecutionTree(parsedQuery);
    auto result = qet->getResult();
    // `timeMapLookup` is only reported by the hash map optimization.
    auto groupBy =
        std::dynamic_pointer_cast<const GroupBy>(qet->getRootOperation());
    ASSERT_NE(groupBy, nullptr);
    EXPECT_EQ(
        groupBy->getImpl().runtimeInfo().details_.contains("timeMapLookup"),
        hashMapEnabled);
    auto e5 = encoded("<http://example.org/5>");
    auto e6 = encoded("<http://example.org/6>");
    auto e7 = encoded("<http://example.org/7>");
    const auto& table = result->idTableView();
    EXPECT_THAT(table,
                matchesIdTableFromVector({{I(1), e5, e5}, {I(2), e6, e7}}));
    // The comparison above also succeeds for a `LocalVocabIndex` of the same
    // IRIs, so check the datatype explicitly.
    for (size_t col : {1, 2}) {
      for (Id id : table.getColumn(col)) {
        EXPECT_EQ(id.getDatatype(), Datatype::EncodedVal);
      }
    }
  }
}
