// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for the `OptionalJoinWithoutJoinColumns`, the left join for an
// `OPTIONAL` with a condition that shares no variable with the patterns before
// it. Complete queries with such an `OPTIONAL` are tested in
// `OptionalJoinConditionTest.cpp`.

#include <gmock/gmock.h>

#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "./ValuesForTesting.h"
#include "engine/operation/OptionalJoinWithoutJoinColumns.h"
#include "util/CancellationHandle.h"
#include "util/Math.h"

using namespace ad_utility::testing;
using ::testing::ElementsAreArray;

namespace {

constexpr auto U = Id::makeUndefined();
auto I = IntId;
using Row = std::vector<Id>;

// A relation with named columns, e.g. `{"?x", "?y"}`, and its rows, e.g.
// `rows({{1, 2}})`.
struct Relation {
  std::vector<std::string> variables_;
  std::vector<Row> rows_;
};

// The rows of `table`.
std::vector<Row> toRows(const IdTableView<0>& table) {
  return ::ranges::to_vector(table | ql::views::transform([](const auto& row) {
                               return Row(row.begin(), row.end());
                             }));
}

// The rows of `table`, with `IntId`s for the integers, e.g. `{{1, U}}`.
std::vector<Row> rows(const VectorTable& table) {
  return toRows(makeIdTableFromVector(table, IntId).asStaticView<0>());
}

IdTable toIdTable(const std::vector<std::string>& variables,
                  ql::span<const Row> rows) {
  IdTable table{variables.size(), makeAllocator()};
  for (const auto& row : rows) {
    table.push_back(row);
  }
  return table;
}

std::vector<std::optional<Variable>> toVariables(const Relation& relation) {
  return ::ranges::to<std::vector<std::optional<Variable>>>(
      relation.variables_ | ql::views::transform([](const std::string& name) {
        return std::optional<Variable>{Variable{name}};
      }));
}

// A `ValuesForTesting` for `relation`, which is sorted by its first column if
// it has one. With a `blockSize`, it yields its rows lazily in blocks of this
// size, otherwise it is fully materialized, even if a lazy result is requested.
std::shared_ptr<QueryExecutionTree> makeTree(
    const Relation& relation, std::optional<size_t> blockSize = std::nullopt) {
  auto sortedColumns = relation.variables_.empty()
                           ? std::vector<ColumnIndex>{}
                           : std::vector<ColumnIndex>{0};
  if (!blockSize.has_value()) {
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        getQec(), toIdTable(relation.variables_, relation.rows_),
        toVariables(relation), false, std::move(sortedColumns),
        makeLocalVocab(), std::nullopt, true);
  }
  std::vector<IdTable> blocks;
  for (const auto& block :
       relation.rows_ | ::ranges::views::chunk(blockSize.value())) {
    blocks.push_back(
        toIdTable(relation.variables_, ::ranges::to_vector(block)));
  }
  // `ValuesForTesting` reads the width from the first block when its result is
  // materialized, so an empty `relation` is a single empty block.
  if (blocks.empty()) {
    blocks.push_back(toIdTable(relation.variables_, {}));
  }
  return ad_utility::makeExecutionTree<ValuesForTesting>(
      getQec(), std::move(blocks), toVariables(relation), false,
      std::move(sortedColumns));
}

// Parse a SPARQL expression, e.g. `?x < ?y`.
sparqlExpression::SparqlExpressionPimpl parseExpression(
    const std::string& expression) {
  auto query = parseQuery(
      absl::StrCat("SELECT * { ?s ?p ?o FILTER(", expression, ") }"));
  return query._rootGraphPattern._filters.at(0).expression_;
}

// An `OptionalJoinWithoutJoinColumns` of `left` and `right` with the SPARQL
// expression `condition`.
OptionalJoinWithoutJoinColumns makeJoin(
    std::shared_ptr<QueryExecutionTree> left,
    std::shared_ptr<QueryExecutionTree> right, const std::string& condition) {
  auto* qec = getQec();
  qec->getQueryTreeCache().clearAll();
  return OptionalJoinWithoutJoinColumns{qec, std::move(left), std::move(right),
                                        parseExpression(condition)};
}

OptionalJoinWithoutJoinColumns makeJoin(const Relation& left,
                                        const Relation& right,
                                        const std::string& condition) {
  return makeJoin(makeTree(left), makeTree(right), condition);
}

// The rows of the result of `join`, which is requested lazily if
// `requestLaziness` is true.
std::vector<Row> computeRows(OptionalJoinWithoutJoinColumns& join,
                             bool requestLaziness) {
  auto result = join.computeResultOnlyForTesting(requestLaziness);
  if (result.isFullyMaterialized()) {
    return toRows(result.idTableView());
  }
  std::vector<Row> rowsOfAllBlocks;
  for (auto& [table, localVocab] : result.idTables()) {
    (void)localVocab;
    ql::ranges::move(toRows(table.asStaticView<0>()),
                     std::back_inserter(rowsOfAllBlocks));
  }
  return rowsOfAllBlocks;
}

// Check that the `OptionalJoinWithoutJoinColumns` of `left` and `right` with
// `condition` gives exactly the `expected` rows in this order. This is checked
// with the left input fully materialized and in blocks of one row, with the
// result requested lazily or not, and with a buffer size of 1 (each row is
// written by its own call to `flush`) and the default one.
void expectOptionalJoin(
    const Relation& left, const Relation& right, const std::string& condition,
    const std::vector<Row>& expected,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  for (auto leftBlockSize : {std::optional<size_t>{}, std::optional{1ul}}) {
    for (size_t bufferSize :
         {size_t{1},
          ad_utility::AddCombinedRowToIdTable::DEFAULT_BUFFER_SIZE}) {
      auto join =
          makeJoin(makeTree(left, leftBlockSize), makeTree(right), condition);
      join.setRowAdderBufferSizeForTesting(bufferSize);
      for (bool requestLaziness : {false, true}) {
        SCOPED_TRACE(absl::StrCat(
            "left input lazy ", leftBlockSize.has_value() ? "true" : "false",
            ", buffer size ", bufferSize, ", requestLaziness ",
            requestLaziness ? "true" : "false"));
        getQec()->getQueryTreeCache().clearAll();
        EXPECT_THAT(computeRows(join, requestLaziness),
                    ElementsAreArray(expected));
      }
    }
  }
}

}  // namespace

// Test that each left row is paired with every right row for which the
// condition holds, and that a left row without such a right row is part of the
// result once, with UNDEF on the right.
TEST(OptionalJoinWithoutJoinColumns, basicExample) {
  Relation left{{"?x"}, rows({{0}, {1}, {2}})};
  Relation right{{"?y"}, rows({{1}, {2}})};
  // `?x = 0` is less than both values of `?y`, `?x = 1` only than 2, and
  // `?x = 2` than none of them. The left rows stay in order.
  expectOptionalJoin(left, right, "?x < ?y",
                     rows({{0, 1}, {0, 2}, {1, 2}, {2, U}}));
}

// Test that each copy of a left row that occurs several times gets its own
// pairs or its own row with UNDEF.
TEST(OptionalJoinWithoutJoinColumns, duplicatesInLeftInput) {
  Relation left{{"?x"}, rows({{1}, {1}, {2}, {2}})};
  Relation right{{"?y"}, rows({{2}})};
  expectOptionalJoin(left, right, "?x < ?y",
                     rows({{1, 2}, {1, 2}, {2, U}, {2, U}}));
}

// Test that the result is empty if the left input is empty.
TEST(OptionalJoinWithoutJoinColumns, emptyLeftInput) {
  Relation left{{"?x"}, {}};
  Relation right{{"?y"}, rows({{1}, {2}})};
  expectOptionalJoin(left, right, "?x < ?y", {});
}

// Test that the right input is not computed if the left input is empty, both
// if this is known before computing the left input and if not.
TEST(OptionalJoinWithoutJoinColumns, rightInputIsNotComputedForEmptyLeft) {
  // The empty `ValuesForTestingNoKnownEmptyResult` is fully materialized, but
  // `knownEmptyResult` is false for it.
  auto unknownEmptyLeft =
      ad_utility::makeExecutionTree<ValuesForTestingNoKnownEmptyResult>(
          getQec(), toIdTable({"?x"}, {}),
          std::vector<std::optional<Variable>>{Variable{"?x"}}, false,
          std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt, true);
  for (const auto& left :
       {makeTree(Relation{{"?x"}, {}}), std::move(unknownEmptyLeft)}) {
    auto join =
        makeJoin(left, makeTree(Relation{{"?y"}, rows({{1}})}), "?x < ?y");
    EXPECT_TRUE(computeRows(join, false).empty());
    EXPECT_EQ(
        join.getChildren().at(1)->getRootOperation()->runtimeInfo().status_,
        RuntimeInformation::Status::optimizedOut);
  }
}

// Test that the result is empty for a lazy left input that only turns out to
// be empty when its blocks are read.
//
// NOTE: The right input is computed then, because it is only skipped if the
// left input is known to be empty or is fully materialized and empty.
TEST(OptionalJoinWithoutJoinColumns, lazyLeftInputThatTurnsOutEmpty) {
  // A `QueryExecutionTree` reads its result from the cache when it is created,
  // and an empty `ValuesForTesting` of an earlier test has the same cache key.
  // Then `knownEmptyResult` would be true for the left input.
  getQec()->getQueryTreeCache().clearAll();
  std::vector<IdTable> leftBlocks;
  leftBlocks.push_back(toIdTable({"?x"}, {}));
  leftBlocks.push_back(toIdTable({"?x"}, {}));
  auto left = ad_utility::makeExecutionTree<ValuesForTestingNoKnownEmptyResult>(
      getQec(), std::move(leftBlocks),
      std::vector<std::optional<Variable>>{Variable{"?x"}}, false,
      std::vector<ColumnIndex>{0});
  auto join =
      makeJoin(left, makeTree(Relation{{"?y"}, rows({{1}})}), "?x < ?y");
  EXPECT_TRUE(computeRows(join, false).empty());
  EXPECT_NE(join.getChildren().at(1)->getRootOperation()->runtimeInfo().status_,
            RuntimeInformation::Status::optimizedOut);
}

// Test that each left row gets a row with UNDEF if the right input is empty.
TEST(OptionalJoinWithoutJoinColumns, emptyRightInput) {
  Relation left{{"?x"}, rows({{1}, {2}})};
  Relation right{{"?y"}, {}};
  expectOptionalJoin(left, right, "?x < ?y", rows({{1, U}, {2, U}}));
}

// Test that each left row is repeated once per right row if the right input
// has no columns and the condition holds.
TEST(OptionalJoinWithoutJoinColumns, rightInputWithoutColumns) {
  Relation left{{"?x"}, rows({{1}, {2}})};
  Relation right{{}, {Row{}, Row{}}};
  // The condition only holds for `?x = 1`, which therefore occurs twice.
  expectOptionalJoin(left, right, "?x < 2", rows({{1}, {1}, {2}}));
}

// Test that a left row with UNDEF in a variable of the condition gets a row
// with UNDEF, because the condition is an error and thus not true.
TEST(OptionalJoinWithoutJoinColumns, undefInLeftInput) {
  Relation left{{"?x"}, rows({{U}, {1}})};
  Relation right{{"?y"}, rows({{2}})};
  expectOptionalJoin(left, right, "?x < ?y", rows({{U, U}, {1, 2}}));
}

// Test that the result has the columns of the left input followed by those of
// the right input, and that the right columns might be UNDEF.
TEST(OptionalJoinWithoutJoinColumns, columns) {
  Relation left{{"?x", "?y"}, rows({{1, 2}})};
  Relation right{{"?z"}, rows({{3}})};
  auto join = makeJoin(left, right, "?x < ?z");
  EXPECT_EQ(join.getResultWidth(), 3u);
  const auto& columns = join.getExternallyVisibleVariableColumns();
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  EXPECT_EQ(columns.at(Variable{"?x"}),
            (ColumnIndexAndTypeInfo{0, AlwaysDefined}));
  EXPECT_EQ(columns.at(Variable{"?y"}),
            (ColumnIndexAndTypeInfo{1, AlwaysDefined}));
  EXPECT_EQ(columns.at(Variable{"?z"}),
            (ColumnIndexAndTypeInfo{2, PossiblyUndefined}));
}

// Test that the result is sorted like the left input.
//
// NOTE: `expectOptionalJoin` checks for each test that the rows are in this
// order.
TEST(OptionalJoinWithoutJoinColumns, resultIsSortedLikeLeftInput) {
  Relation left{{"?x", "?y"}, rows({{1, 2}})};
  Relation right{{"?z"}, rows({{3}})};
  EXPECT_THAT(makeJoin(left, right, "?x < ?z").resultSortedOn(),
              ::testing::ElementsAre(0));
}

// Test that the inputs must not share a variable.
TEST(OptionalJoinWithoutJoinColumns, sharedVariableIsRejected) {
  Relation left{{"?x"}, rows({{1}})};
  Relation right{{"?x"}, rows({{1}})};
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeJoin(left, right, "?x < 2"),
      ::testing::HasSubstr("must not share a variable"));
}

// Test that a left input without columns is rejected.
TEST(OptionalJoinWithoutJoinColumns, leftInputWithoutColumnsIsRejected) {
  Relation left{{}, {Row{}}};
  Relation right{{"?y"}, rows({{1}})};
  AD_EXPECT_THROW_WITH_MESSAGE(makeJoin(left, right, "?y < 2"),
                               ::testing::HasSubstr("at least one column"));
}

// Test that a condition with an `EXISTS` is rejected.
TEST(OptionalJoinWithoutJoinColumns, existsInConditionIsRejected) {
  Relation left{{"?x"}, rows({{1}})};
  Relation right{{"?y"}, rows({{2}})};
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeJoin(left, right, "?x < ?y && EXISTS { ?x ?p ?y }"),
      ::testing::HasSubstr("must not contain an `EXISTS`"));
}

// Test that the descriptor contains the condition.
TEST(OptionalJoinWithoutJoinColumns, descriptor) {
  Relation left{{"?x"}, rows({{1}})};
  Relation right{{"?y"}, rows({{2}})};
  EXPECT_EQ(makeJoin(left, right, "?x < ?y").getDescriptor(),
            "Cartesian Optional Join with condition (?x < ?y)");
}

// Test that the cache key contains the condition, so that two joins of the
// same inputs with different conditions don't share a cached result.
TEST(OptionalJoinWithoutJoinColumns, cacheKey) {
  Relation left{{"?x"}, rows({{1}})};
  Relation right{{"?y"}, rows({{2}})};
  auto lessThan = makeJoin(left, right, "?x < ?y").getCacheKey();
  auto greaterThan = makeJoin(left, right, "?x > ?y").getCacheKey();
  EXPECT_THAT(lessThan, ::testing::HasSubstr("condition: ["));
  EXPECT_NE(lessThan, greaterThan);
}

// Test that a condition with `RAND()` makes the join non-deterministic, so
// that its result is not cached.
TEST(OptionalJoinWithoutJoinColumns, nonDeterministicCondition) {
  Relation left{{"?x"}, rows({{1}})};
  Relation right{{"?y"}, rows({{2}})};
  EXPECT_TRUE(makeJoin(left, right, "?x < ?y").isDeterministic());
  auto withRand = makeJoin(left, right, "?x < ?y && RAND() < 2");
  EXPECT_FALSE(withRand.isDeterministic());
  EXPECT_FALSE(withRand.canResultBeCached());
}

// Test that a clone has the same cache key and gives the same result.
TEST(OptionalJoinWithoutJoinColumns, clone) {
  Relation left{{"?x"}, rows({{0}, {2}})};
  Relation right{{"?y"}, rows({{1}})};
  auto join = makeJoin(left, right, "?x < ?y");
  auto clone = join.clone();
  auto& cloneJoin = dynamic_cast<OptionalJoinWithoutJoinColumns&>(*clone);
  EXPECT_EQ(cloneJoin.getCacheKey(), join.getCacheKey());
  EXPECT_EQ(computeRows(cloneJoin, false), rows({{0, 1}, {2, U}}));
}

// Test that the rows with UNDEF on the right keep the words of their left rows
// in the local vocab of the result, also when each left block has its own
// local vocab.
TEST(OptionalJoinWithoutJoinColumns, resultWithLocalVocab) {
  auto* qec = getQec();
  auto word = [qec](int64_t i) {
    return localVocabEntryFromStringRepresentation(absl::StrCat("\"s", i, "\""),
                                                   qec->getLocalVocabContext());
  };
  // Three left blocks of one row each, `?x = i` and `?s = "s<i>"`, each with
  // its own local vocab. Only `?x = 0` has a partner.
  std::vector<Result::IdTableVocabPair> leftBlocks;
  for (int64_t i = 0; i < 3; ++i) {
    LocalVocab localVocab = makeLocalVocab();
    Id s = Id::makeFromLocalVocabIndex(
        localVocab.getIndexAndAddIfNotContained(word(i)));
    leftBlocks.emplace_back(
        toIdTable({"?x", "?s"}, std::vector<Row>{Row{I(i), s}}),
        std::move(localVocab));
  }
  auto join = makeJoin(
      ad_utility::makeExecutionTree<ValuesForTesting>(
          qec, std::move(leftBlocks),
          std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?s"}},
          false, std::vector<ColumnIndex>{0}),
      makeTree(Relation{{"?y"}, rows({{1}})}), "?x < ?y");
  join.setRowAdderBufferSizeForTesting(1);
  auto result = join.computeResultOnlyForTesting(false);
  ASSERT_EQ(result.idTableView().numRows(), 3u);
  // Look up the expected words instead of dereferencing the `Id`s, which would
  // be undefined behavior if the words were not kept alive.
  ad_utility::HashSet<std::string> words;
  for (const auto& entry : result.localVocab().getAllWordsForTesting()) {
    words.insert(std::string{entry.toStringRepresentation()});
  }
  for (int64_t i = 0; i < 3; ++i) {
    EXPECT_TRUE(words.contains(word(i).toStringRepresentation()));
  }
}

// Test that the size estimate of the Cartesian product is part of the cost
// estimate, because the condition is evaluated on every pair.
TEST(OptionalJoinWithoutJoinColumns, costEstimate) {
  Relation left{{"?x"}, rows({{1}, {2}})};
  Relation right{{"?y"}, rows({{1}, {2}, {3}})};
  auto join = makeJoin(left, right, "?x < ?y");
  // The cost of a `ValuesForTesting` is its number of rows, the size estimate
  // is 2 * 3 + 1.
  EXPECT_EQ(join.getCostEstimate(), 2u + 3u + 7u);
}

// Test that the size estimate saturates instead of wrapping around for huge
// inputs, and that the cost estimate is never smaller than the sum of the costs
// of the children.
//
// NOTE 1: Without saturation, the product of the two size estimates 2^32 wraps
// around to 0, so the size estimate would be 1.
//
// NOTE 2: `RuntimeInformation::getOperationCostEstimate` subtracts the costs of
// the children from the cost estimate, which must therefore not saturate.
TEST(OptionalJoinWithoutJoinColumns, estimatesSaturate) {
  auto makeHugeTree = [](const std::string& variable, size_t costEstimate) {
    auto tree = makeTree(Relation{{variable}, rows({{1}})});
    auto& values = dynamic_cast<ValuesForTesting&>(*tree->getRootOperation());
    values.sizeEstimate() = size_t{1} << 32;
    values.costEstimate() = costEstimate;
    return tree;
  };
  constexpr auto saturated = ad_utility::SATURATED_ESTIMATE;
  auto join =
      makeJoin(makeHugeTree("?x", saturated), makeHugeTree("?y", 5), "?x < ?y");
  EXPECT_EQ(join.getSizeEstimate(), saturated);
  EXPECT_EQ(join.getCostEstimate(), saturated + saturated + 5);
}

// Test that the children keep the variables of the condition when the parent
// doesn't request them, and that a `StripColumns` above the join removes them.
TEST(OptionalJoinWithoutJoinColumns, makeTreeWithStrippedColumns) {
  Relation left{{"?x", "?a"}, rows({{0, 5}, {2, 6}})};
  Relation right{{"?y", "?b"}, rows({{1, 7}})};
  auto* qec = getQec();
  auto tree = QueryExecutionTree::makeTreeWithStrippedColumns(
      ad_utility::makeExecutionTree<OptionalJoinWithoutJoinColumns>(
          qec, makeTree(left), makeTree(right), parseExpression("?x < ?y")),
      {Variable{"?y"}}, HideStrippedColumns::True);
  auto variables = [](const QueryExecutionTree& tree) {
    return ::ranges::to<std::vector<Variable>>(tree.getVariableColumns() |
                                               ql::views::keys);
  };
  EXPECT_THAT(variables(*tree), ::testing::ElementsAre(Variable{"?y"}));
  // `?a` and `?b` are stripped from the children, `?x` is kept for the
  // condition and only stripped above the join.
  auto children = tree->getRootOperation()->getChildren();
  ASSERT_EQ(children.size(), 1u);
  auto* join = dynamic_cast<OptionalJoinWithoutJoinColumns*>(
      children.at(0)->getRootOperation().get());
  ASSERT_NE(join, nullptr);
  auto joinChildren = join->getChildren();
  EXPECT_THAT(variables(*joinChildren.at(0)),
              ::testing::ElementsAre(Variable{"?x"}));
  EXPECT_THAT(variables(*joinChildren.at(1)),
              ::testing::ElementsAre(Variable{"?y"}));
  qec->getQueryTreeCache().clearAll();
  auto result = tree->getRootOperation()->computeResultOnlyForTesting(false);
  EXPECT_EQ(toRows(result.idTableView()), rows({{1}, {U}}));
}

// Test that the computation throws if the result exceeds the memory limit.
//
// NOTE: The condition holds for all 9 million pairs, whose two columns exceed
// the 100 MB memory limit of `getQec`.
TEST(OptionalJoinWithoutJoinColumns, memoryLimit) {
  Relation left{{"?x"}, {}};
  Relation right{{"?y"}, {}};
  for (int64_t i = 0; i < 3'000; ++i) {
    left.rows_.push_back({I(i)});
    right.rows_.push_back({I(i)});
  }
  auto join = makeJoin(left, right, "?x < 10000");
  EXPECT_THROW(join.computeResultOnlyForTesting(false),
               ad_utility::detail::AllocationExceedsLimitException);
}

namespace {

// Call `addAllPairs` for `left` and `right` and return the rows that the
// `AddCombinedRowToIdTable` writes (it has no filter, so it writes all pairs).
IdTable computeAllPairs(const IdTable& left, const IdTable& right) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ad_utility::AddCombinedRowToIdTable rowAdder{
      0, left.asStaticView<0>(), right.asStaticView<0>(),
      IdTable{left.numColumns() + right.numColumns(), makeAllocator()},
      cancellationHandle};
  qlever::optionalJoinWithoutJoinColumns::addAllPairs(rowAdder, left.numRows(),
                                                      right.numRows());
  return std::move(rowAdder).resultTable();
}

}  // namespace

// Test that `addAllPairs` writes every pair of a left and a right row, the
// pairs of a left row consecutively and the left rows in order.
TEST(OptionalJoinWithoutJoinColumns, addAllPairs) {
  auto left = makeIdTableFromVector({{1}, {2}}, IntId);
  auto right = makeIdTableFromVector({{10}, {20}, {30}}, IntId);
  EXPECT_EQ(computeAllPairs(left, right),
            makeIdTableFromVector(
                {{1, 10}, {1, 20}, {1, 30}, {2, 10}, {2, 20}, {2, 30}}, IntId));
}

// Test that `addAllPairs` writes each left row once, with UNDEF on the right,
// if there is no right row.
TEST(OptionalJoinWithoutJoinColumns, addAllPairsWithoutRightRows) {
  auto left = makeIdTableFromVector({{1}, {2}}, IntId);
  IdTable right{1, makeAllocator()};
  EXPECT_EQ(computeAllPairs(left, right),
            makeIdTableFromVector({{1, U}, {2, U}}, IntId));
}

// Test that `addAllPairs` throws if the query has been cancelled.
//
// NOTE: The `AddCombinedRowToIdTable` checks for cancellation when it writes
// its buffer, which happens after each row with a buffer size of 1.
TEST(OptionalJoinWithoutJoinColumns, addAllPairsChecksCancellation) {
  auto left = makeIdTableFromVector({{1}, {2}}, IntId);
  auto right = makeIdTableFromVector({{10}}, IntId);
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  cancellationHandle->cancel(ad_utility::CancellationState::MANUAL);
  ad_utility::AddCombinedRowToIdTable rowAdder{0,
                                               left.asStaticView<0>(),
                                               right.asStaticView<0>(),
                                               IdTable{2, makeAllocator()},
                                               cancellationHandle,
                                               true,
                                               1};
  EXPECT_THROW(qlever::optionalJoinWithoutJoinColumns::addAllPairs(
                   rowAdder, left.numRows(), right.numRows()),
               ad_utility::CancellationException);
}

namespace {

// A `ValuesForTesting` with `numRows` rows and the two columns
// `firstVariable` and `secondVariable`, the multiplicity of both columns is 1.
std::shared_ptr<QueryExecutionTree> makeTreeWithMultiplicityOne(
    int64_t numRows, const std::string& firstVariable,
    const std::string& secondVariable) {
  IdTable table{2, makeAllocator()};
  for (int64_t rowIdx = 0; rowIdx < numRows; ++rowIdx) {
    table.push_back({I(rowIdx), I(rowIdx)});
  }
  return ad_utility::makeExecutionTree<ValuesForTesting>(
      getQec(), std::move(table),
      std::vector<std::optional<Variable>>{Variable{firstVariable},
                                           Variable{secondVariable}},
      false, std::vector<ColumnIndex>{}, makeLocalVocab(), 1.0f);
}

}  // namespace

// Test that the size estimate is the size of the Cartesian product plus one,
// and that the multiplicity of each column is multiplied by the size of the
// other side.
TEST(OptionalJoinWithoutJoinColumns, computeEstimates) {
  auto estimates = qlever::optionalJoinWithoutJoinColumns::computeEstimates(
      *makeTreeWithMultiplicityOne(3, "?a", "?b"),
      *makeTreeWithMultiplicityOne(4, "?c", "?d"));
  EXPECT_EQ(estimates.sizeEstimate_, 13u);
  // The two left columns come first.
  EXPECT_THAT(estimates.multiplicities_,
              ::testing::ElementsAre(4.0f, 4.0f, 3.0f, 3.0f));
}

// Test that the multiplicities of the operation are those of
// `computeEstimates`, first for the left columns, then for the right columns.
TEST(OptionalJoinWithoutJoinColumns, getMultiplicity) {
  auto join = makeJoin(makeTreeWithMultiplicityOne(3, "?a", "?b"),
                       makeTreeWithMultiplicityOne(4, "?c", "?d"), "?a < ?c");
  EXPECT_EQ(join.getMultiplicity(0), 4.0f);
  EXPECT_EQ(join.getMultiplicity(1), 4.0f);
  EXPECT_EQ(join.getMultiplicity(2), 3.0f);
  EXPECT_EQ(join.getMultiplicity(3), 3.0f);
}

// Test that an empty right input counts as one row for the size estimate and
// the multiplicities of the left columns, because each left row is still part
// of the result once.
TEST(OptionalJoinWithoutJoinColumns, computeEstimatesWithEmptyRightInput) {
  auto estimates = qlever::optionalJoinWithoutJoinColumns::computeEstimates(
      *makeTreeWithMultiplicityOne(3, "?a", "?b"),
      *makeTreeWithMultiplicityOne(0, "?c", "?d"));
  EXPECT_EQ(estimates.sizeEstimate_, 4u);
  EXPECT_THAT(estimates.multiplicities_,
              ::testing::ElementsAre(1.0f, 1.0f, 3.0f, 3.0f));
}

// Test that the size estimate for an empty left input is 1, and that an empty
// left input counts as one row for the multiplicities of the right columns, so
// that they don't become 0.
TEST(OptionalJoinWithoutJoinColumns, computeEstimatesWithEmptyLeftInput) {
  auto estimates = qlever::optionalJoinWithoutJoinColumns::computeEstimates(
      *makeTreeWithMultiplicityOne(0, "?a", "?b"),
      *makeTreeWithMultiplicityOne(3, "?c", "?d"));
  EXPECT_EQ(estimates.sizeEstimate_, 1u);
  EXPECT_THAT(estimates.multiplicities_,
              ::testing::ElementsAre(3.0f, 3.0f, 1.0f, 1.0f));
}
