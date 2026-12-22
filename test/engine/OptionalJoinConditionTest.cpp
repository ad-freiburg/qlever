// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for an `OPTIONAL` with a `FILTER` that uses variables from outside of
// the `OPTIONAL`. By the SPARQL 1.1 standard (section 18.2.2.6 and the
// definition of `LeftJoin` in section 18.5), such a `FILTER` is the condition
// of the left join:
//
//   LeftJoin(Ω1, Ω2, expr) = Filter(expr, Join(Ω1, Ω2)) ∪ Diff(Ω1, Ω2, expr)
//
// The tests start with complete queries, followed by the `OptionalJoin` with a
// condition on small handwritten inputs. At the end, the `OptionalJoin` is
// compared to a direct implementation of the definition above on random
// inputs. The `OptionalJoinConditionFilter` alone is tested in
// `OptionalJoinConditionFilterTest.cpp`.

#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <gmock/gmock.h>

#include <map>
#include <random>

#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "./ValuesForTesting.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/JoinHelpers.h"
#include "engine/QueryPlanner.h"
#include "engine/operation/OptionalJoin.h"
#include "engine/operation/StripColumns.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

using namespace ad_utility::testing;
using ::testing::ElementsAre;

namespace {

// Athletes with a height, weights, and for some an age.
// <a1>: height 180, weights 70 and 90.
// <a2>: height 150, weight 60.
// <a3>: height 170, no weight.
// <a4>: height 160, weights 50 and 55.
// <a5>: no height, weight 75.
const std::string athletes =
    "<a1> <height> 180 . <a1> <weight> 70 . <a1> <weight> 90 . "
    "<a2> <height> 150 . <a2> <weight> 60 . "
    "<a3> <height> 170 . "
    "<a4> <height> 160 . <a4> <weight> 50 . <a4> <weight> 55 . "
    "<a5> <weight> 75 . "
    "<a1> <age> 30 . <a2> <age> 25 . <a4> <age> 10 .";

// Run `query` on `kg` with the runtime parameter
// `optional-join-condition-enabled` and return the TSV result without the
// header, one string per row.
std::vector<std::string> runQuery(const std::string& query,
                                  const std::string& kg = athletes) {
  auto enabled = setRuntimeParameterForTest<
      &RuntimeParameters::optionalJoinConditionEnabled_>(true);
  auto qec = getQec(kg);
  qec->clearCacheUnpinnedOnly();
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  QueryPlanner qp{qec, cancellationHandle};
  auto pq = parseQuery(query);
  auto qet = qp.createExecutionTree(pq);
  ad_utility::Timer timer{ad_utility::Timer::Started};
  std::string tsv;
  for (const auto& block : ExportQueryExecutionTrees::computeResult(
           pq, *qet, ad_utility::MediaType::tsv, timer,
           std::move(cancellationHandle))) {
    tsv += block;
  }
  // A row with a single empty column is an empty line, so empty lines are not
  // skipped. The last line is empty because of the final newline.
  std::vector<std::string> lines = absl::StrSplit(tsv, '\n');
  AD_CORRECTNESS_CHECK(lines.size() >= 2 && lines.back().empty());
  lines.pop_back();
  lines.erase(lines.begin());
  return lines;
}

}  // namespace

// Test that a FILTER inside of an OPTIONAL that uses a variable from outside of
// the OPTIONAL is evaluated on the joined rows, and that a left row without a
// partner for which the FILTER holds is in the result exactly once, with the
// variables of the OPTIONAL unbound.
TEST(OptionalJoinWithConditionQuery, basicExample) {
  std::string kg =
      "<a1> <height> 180 . <a1> <weight> 70 . <a1> <weight> 90 . "
      "<a4> <height> 160 . <a4> <weight> 50 . <a4> <weight> 55 .";
  // The FILTER uses `?h`. For <a1>, the weight 90 is more than its height
  // minus 100. <a4> has two weights, but none of them is, so `?w` is unbound
  // for <a4>.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h OPTIONAL { ?a <weight> "
                       "?w FILTER(?w > ?h - 100) } } ORDER BY ?a",
                       kg),
              ElementsAre("<a1>\t90", "<a4>\t"));
}

// Test that two FILTERs of the condition are evaluated as their conjunction.
TEST(OptionalJoinWithConditionQuery, twoFiltersAreConjunction) {
  // For <a1>, the weight 90 fulfills the first FILTER, but not the second one,
  // and the weight 70 fulfills neither, so `?w` is unbound for <a1>.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h OPTIONAL { ?a <weight> "
                       "?w FILTER(?w > ?h - 100) FILTER(?w < 80) } } "
                       "ORDER BY ?a ?w"),
              ElementsAre("<a1>\t", "<a2>\t60", "<a3>\t", "<a4>\t"));
}

// Test that a FILTER that only uses variables of the OPTIONAL is applied to
// the group of the OPTIONAL, next to the condition.
TEST(OptionalJoinWithConditionQuery,
     filterOnlyOnOptionalVariablesStaysInGroup) {
  // `FILTER(?w > 65)` removes the weight 60 of <a2> from the group, so `?w` is
  // unbound for <a2>, although 60 fulfills the condition.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h OPTIONAL { ?a <weight> "
                       "?w FILTER(?w > 65) FILTER(?w > ?h - 100) } } "
                       "ORDER BY ?a ?w"),
              ElementsAre("<a1>\t90", "<a2>\t", "<a3>\t", "<a4>\t"));
}

// Test that the condition is evaluated on the joined rows if the group of the
// OPTIONAL is a join of two triples instead of a single index scan.
TEST(OptionalJoinWithConditionQuery, rightSideIsJoin) {
  EXPECT_THAT(
      runQuery("SELECT ?a ?w ?g { ?a <height> ?h OPTIONAL { ?a "
               "<weight> ?w . ?a <age> ?g FILTER(?w > ?h - 100) } } "
               "ORDER BY ?a ?w"),
      ElementsAre("<a1>\t90\t30", "<a2>\t60\t25", "<a3>\t\t", "<a4>\t\t"));
}

// Test that a LIMIT without ORDER BY gives the first rows of the result of an
// OPTIONAL with a condition.
//
// NOTE: The LIMIT is pushed to the left side of the `OptionalJoin`
// (`LimitOffsetHandling::PARTIAL`). This is correct with a condition, too,
// because each left row gives at least one row of the result.
TEST(OptionalJoinWithConditionQuery, limit) {
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h OPTIONAL { ?a <weight> "
                       "?w FILTER(?w > ?h - 100) } } LIMIT 2"),
              ElementsAre("<a1>\t90", "<a2>\t60"));
}

// Test that the condition is evaluated correctly if neither the join variable
// `?a` nor the variable `?h` of the condition is selected, so that their
// columns are stripped above the `OptionalJoin`.
TEST(OptionalJoinWithConditionQuery, variablesOfConditionAreNotSelected) {
  EXPECT_THAT(runQuery("SELECT ?w { ?a <height> ?h OPTIONAL { ?a <weight> ?w "
                       "FILTER(?w > ?h - 100) } } ORDER BY ?w"),
              ElementsAre("", "", "60", "90"));
}

// Test that the condition is evaluated correctly if the OPTIONAL shares two
// variables, `?a` and `?g`, with the left side.
TEST(OptionalJoinWithConditionQuery, twoSharedVariables) {
  // <a3> has no age, so it is not on the left side.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h . ?a <age> ?g OPTIONAL { "
                       "?a <weight> ?w . ?a <age> ?g FILTER(?w > ?h - 100) } } "
                       "ORDER BY ?a"),
              ElementsAre("<a1>\t90", "<a2>\t60", "<a4>\t"));
}

// Test that the condition is evaluated correctly if a shared variable is
// UNDEF on the left side.
TEST(OptionalJoinWithConditionQuery, sharedVariableUndefOnLeft) {
  // The shared variable `?g` is UNDEF on the left for <a3>, which has no age.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h OPTIONAL { ?a <age> ?g } "
                       "OPTIONAL { ?a <weight> ?w . ?a <age> ?g "
                       "FILTER(?w > ?h - 100) } } ORDER BY ?a"),
              ElementsAre("<a1>\t90", "<a2>\t60", "<a3>\t", "<a4>\t"));
}

// Test that the condition is evaluated correctly if a shared variable might be
// UNDEF on the right side.
TEST(OptionalJoinWithConditionQuery, sharedVariableMaybeUndefOnRight) {
  // The shared variable `?g` is bound by an OPTIONAL inside of the OPTIONAL.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h . ?a <age> ?g OPTIONAL { "
                       "?a <weight> ?w OPTIONAL { ?a <age> ?g } "
                       "FILTER(?w > ?h - 100) } } ORDER BY ?a"),
              ElementsAre("<a1>\t90", "<a2>\t60", "<a4>\t"));
}

// Test that the FILTER of an OPTIONAL that shares no variable with the left
// side is still applied to the group of the OPTIONAL alone, like before the
// condition was determined.
//
// NOTE: This is not the result of the SPARQL standard, and the planner warns
// about it, see `OptionalJoinConditionPlanningTest`. By the standard, each
// athlete would be paired with each weight that fulfills the FILTER.
TEST(OptionalJoinWithConditionQuery, conditionWithoutSharedVariable) {
  // `?h` is unbound in the group, so the FILTER removes all rows of the group.
  EXPECT_THAT(runQuery("SELECT ?a ?w { ?a <height> ?h OPTIONAL { ?b <weight> "
                       "?w FILTER(?w > ?h - 100) } } ORDER BY ?a"),
              ElementsAre("<a1>\t", "<a2>\t", "<a3>\t", "<a4>\t"));
}

namespace {

constexpr auto U = Id::makeUndefined();
auto I = IntId;
using Row = std::vector<Id>;
constexpr size_t defaultBufferSize =
    ad_utility::AddCombinedRowToIdTable::DEFAULT_BUFFER_SIZE;

// A relation with named columns, e.g. `{"?x", "?y"}`, and its rows.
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

IdTable toIdTable(const Relation& relation) {
  IdTable table{relation.variables_.size(), makeAllocator()};
  for (const auto& row : relation.rows_) {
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

// A `ValuesForTesting` for `relation`. If its result is requested lazily, it
// yields all rows as a single block, unless `forceFullyMaterialized` is true.
std::shared_ptr<QueryExecutionTree> makeTree(
    const Relation& relation, bool forceFullyMaterialized = false) {
  return ad_utility::makeExecutionTree<ValuesForTesting>(
      getQec(), toIdTable(relation), toVariables(relation), false,
      std::vector<ColumnIndex>{}, makeLocalVocab(), std::nullopt,
      forceFullyMaterialized);
}

// Parse a SPARQL expression, e.g. `?y < ?z`.
sparqlExpression::SparqlExpressionPimpl parseExpression(
    const std::string& expression) {
  auto query = parseQuery(
      absl::StrCat("SELECT * { ?s ?p ?o FILTER(", expression, ") }"));
  return query._rootGraphPattern._filters.at(0).expression_;
}

// An `OptionalJoin` of `left` and `right` with the conjunction of the SPARQL
// expressions `conditions` as its condition (none if `conditions` is empty).
OptionalJoin makeJoin(std::shared_ptr<QueryExecutionTree> left,
                      std::shared_ptr<QueryExecutionTree> right,
                      const std::vector<std::string>& conditions,
                      bool keepJoinColumns = true) {
  auto* qec = getQec();
  qec->getQueryTreeCache().clearAll();
  auto expressions =
      ::ranges::to_vector(conditions | ql::views::transform(&parseExpression));
  OptionalJoin::JoinCondition condition;
  if (!expressions.empty()) {
    condition =
        sparqlExpression::SparqlExpressionPimpl::makeConjunction(expressions);
  }
  return OptionalJoin{qec, std::move(left), std::move(right), keepJoinColumns,
                      std::move(condition)};
}

OptionalJoin makeJoin(const Relation& left, const Relation& right,
                      const std::vector<std::string>& conditions,
                      bool keepJoinColumns = true) {
  return makeJoin(makeTree(left), makeTree(right), conditions, keepJoinColumns);
}

// The rows of the result of `join`, which is requested lazily if
// `requestLaziness` is true.
std::vector<Row> computeRows(OptionalJoin& join, bool requestLaziness = false) {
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

}  // namespace

// Test that a pair of a left and a right row is only part of the result if the
// condition is true for the joined row, and that a left row without such a
// partner is part of the result once, with UNDEF on the right.
TEST(OptionalJoinWithCondition, basicFiltering) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}, {3, 30}, {4, 40}})};
  Relation right{{"?x", "?z"},
                 rows({{1, 5}, {1, 15}, {2, 1}, {2, 2}, {4, 41}, {4, 42}})};
  auto join = makeJoin(left, right, {"?y < ?z"});
  // `?x = 1`: two partners, one fulfills `?y < ?z`.
  // `?x = 2`: two partners, none fulfills it, so exactly one row with UNDEF.
  // `?x = 3`: no partner, one row with UNDEF.
  // `?x = 4`: two partners that both fulfill it.
  EXPECT_THAT(
      computeRows(join),
      ::testing::UnorderedElementsAreArray(rows(
          {{1, 10, 15}, {2, 20, U}, {3, 30, U}, {4, 40, 41}, {4, 40, 42}})));
}

namespace {

// A `ValuesForTesting` for `relation` that yields its rows lazily, in blocks of
// `blockSize` rows. If `isSorted` is true, the `relation` has to be sorted by
// its first column. Otherwise, the `OptionalJoin` sorts it with a `Sort`.
std::shared_ptr<QueryExecutionTree> makeTreeInBlocks(const Relation& relation,
                                                     size_t blockSize,
                                                     bool isSorted = true) {
  std::vector<IdTable> blocks;
  for (const auto& block : relation.rows_ | ::ranges::views::chunk(blockSize)) {
    blocks.push_back(
        toIdTable(Relation{relation.variables_, ::ranges::to_vector(block)}));
  }
  // `ValuesForTesting` reads the width from the first block when its result is
  // materialized, so an empty `relation` is a single empty block.
  if (blocks.empty()) {
    blocks.push_back(toIdTable(relation));
  }
  return ad_utility::makeExecutionTree<ValuesForTesting>(
      getQec(), std::move(blocks), toVariables(relation), false,
      isSorted ? std::vector<ColumnIndex>{0} : std::vector<ColumnIndex>{});
}

// A fully materialized `ValuesForTesting` for `relation`, which has to be
// sorted by its first column. The `OptionalJoin` then doesn't add a `Sort`.
std::shared_ptr<QueryExecutionTree> makeSortedTree(const Relation& relation) {
  return ad_utility::makeExecutionTree<ValuesForTesting>(
      getQec(), toIdTable(relation), toVariables(relation), false,
      std::vector<ColumnIndex>{0}, makeLocalVocab(), std::nullopt, true);
}

// How the inputs are passed to the `OptionalJoin`.
enum struct InputMode {
  // Both inputs are fully materialized, and the `OptionalJoin` sorts them with
  // a `Sort`. If the left input is not larger, it uses the
  // `IndexNestedLoopJoin` instead, which doesn't need the right input sorted.
  Materialized,
  // Both inputs are fully materialized and already sorted by their first
  // column, so the `OptionalJoin` uses the zipper join or the galloping join.
  MaterializedSorted,
  // The inputs are sorted by their first column, and one or both of them are
  // split into blocks of one row that are yielded lazily.
  LazyLeft,
  LazyRight,
  LazyBoth,
};
constexpr std::array allInputModes{
    InputMode::Materialized, InputMode::MaterializedSorted, InputMode::LazyLeft,
    InputMode::LazyRight, InputMode::LazyBoth};

// An `OptionalJoin` of `left` and `right` with `condition`, where the inputs
// are passed as described by `mode`.
OptionalJoin makeJoinForMode(const Relation& left, const Relation& right,
                             const std::string& condition, InputMode mode) {
  if (mode == InputMode::MaterializedSorted) {
    return makeJoin(makeSortedTree(left), makeSortedTree(right), {condition});
  }
  bool leftInBlocks =
      mode == InputMode::LazyLeft || mode == InputMode::LazyBoth;
  bool rightInBlocks =
      mode == InputMode::LazyRight || mode == InputMode::LazyBoth;
  return makeJoin(leftInBlocks ? makeTreeInBlocks(left, 1) : makeTree(left),
                  rightInBlocks ? makeTreeInBlocks(right, 1) : makeTree(right),
                  {condition});
}

// Whether `rows` are sorted as promised by `join.resultSortedOn()`.
bool isSortedAsPromised(OptionalJoin& join, const std::vector<Row>& result) {
  auto sortedOn = join.resultSortedOn();
  return ql::ranges::is_sorted(result, [&sortedOn](const Row& a, const Row& b) {
    for (auto col : sortedOn) {
      if (a[col] != b[col]) {
        return a[col] < b[col];
      }
    }
    return false;
  });
}

// Check that the `OptionalJoin` of `left` and `right` (sorted by their first
// column) with `condition` gives the `expected` rows in any order. This is
// checked for all `InputMode`s, with the result requested lazily or not, and
// with a buffer size of 1 (each row is written by its own call to `flush`) and
// the default one.
void expectOptionalJoin(
    const Relation& left, const Relation& right, const std::string& condition,
    const std::vector<Row>& expected,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  for (auto mode : allInputModes) {
    for (size_t bufferSize : {size_t{1}, defaultBufferSize}) {
      auto join = makeJoinForMode(left, right, condition, mode);
      join.setRowAdderBufferSizeForTesting(bufferSize);
      for (bool requestLaziness : {false, true}) {
        SCOPED_TRACE(absl::StrCat(
            "input mode ", static_cast<int>(mode), ", buffer size ", bufferSize,
            ", requestLaziness ", requestLaziness ? "true" : "false"));
        getQec()->getQueryTreeCache().clearAll();
        auto actual = computeRows(join, requestLaziness);
        EXPECT_TRUE(isSortedAsPromised(join, actual));
        EXPECT_THAT(actual, ::testing::UnorderedElementsAreArray(expected));
      }
    }
  }
}

}  // namespace

// Test that each copy of a left row that occurs several times gets its own
// matches or its own row with UNDEF.
TEST(OptionalJoinWithCondition, duplicatesInLeftInput) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {1, 10}, {2, 20}, {2, 20}})};
  Relation right{{"?x", "?z"}, rows({{1, 5}, {1, 15}, {2, 1}})};
  // Each copy of `?x = 1` gets its match, each copy of `?x = 2` its row with
  // UNDEF.
  expectOptionalJoin(left, right, "?y < ?z",
                     rows({{1, 10, 15}, {1, 10, 15}, {2, 20, U}, {2, 20, U}}));
}

// Test that the result is empty if the left input is empty.
TEST(OptionalJoinWithCondition, emptyLeftInput) {
  Relation left{{"?x", "?y"}, {}};
  Relation right{{"?x", "?z"}, rows({{1, 5}, {1, 15}})};
  expectOptionalJoin(left, right, "?y < ?z", {});
}

// Test that each left row gets a row with UNDEF if the right input is empty.
TEST(OptionalJoinWithCondition, emptyRightInput) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}})};
  Relation right{{"?x", "?z"}, {}};
  expectOptionalJoin(left, right, "?y < ?z", rows({{1, 10, U}, {2, 20, U}}));
}

// Test that a left row with UNDEF in the join column is paired with every
// right row, and that its row with UNDEF on the right (if it has no match)
// keeps the join column unbound.
TEST(OptionalJoinWithCondition, undefInJoinColumnOfLeft) {
  Relation left{{"?x", "?y"}, rows({{U, 100}, {U, 3}, {2, 20}})};
  Relation right{{"?x", "?z"}, rows({{1, 5}, {2, 1}, {4, 41}})};
  // The first left row has no match, so its row with UNDEF keeps `?x`
  // unbound, although its pairs bind it. The second one has a match with
  // `?x = 1` and `?x = 4`.
  expectOptionalJoin(left, right, "?y < ?z",
                     rows({{U, 100, U}, {1, 3, 5}, {4, 3, 41}, {2, 20, U}}));
}

// Test that the join with a condition is lazy (it yields its result in blocks
// and reads its inputs lazily) if the join column contains no UNDEF on either
// side.
TEST(OptionalJoinWithCondition, resultIsLazyWithoutUndefInJoinColumn) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}})};
  Relation right{{"?x", "?z"}, rows({{1, 15}, {2, 5}})};
  auto join = makeJoinForMode(left, right, "?y < ?z", InputMode::LazyBoth);
  EXPECT_FALSE(join.computeResultOnlyForTesting(true).isFullyMaterialized());
}

// Test that the join with a condition materializes its inputs and its result
// if the join column of the left input contains UNDEF.
//
// NOTE: UNDEF is compatible with every value, so the joins do not write the
// pairs sorted by the join value, see `canEvaluateConditionSortedByJoinValue`.
TEST(OptionalJoinWithCondition, resultIsMaterializedWithUndefInJoinColumn) {
  Relation left{{"?x", "?y"}, rows({{U, 3}, {2, 20}})};
  Relation right{{"?x", "?z"}, rows({{1, 5}, {2, 1}})};
  auto join = makeJoinForMode(left, right, "?y < ?z", InputMode::LazyBoth);
  EXPECT_TRUE(join.computeResultOnlyForTesting(true).isFullyMaterialized());
}

// Test that each left row keeps its pairs that fulfill the condition and gets a
// row with UNDEF iff it has none, when the left rows of its join value are in
// more than `FETCH_BLOCKS` + 1 blocks.
TEST(OptionalJoinWithCondition, leftRowsOfJoinValueInMoreBlocksThanReadAtOnce) {
  // With `InputMode::LazyLeft` and `InputMode::LazyBoth`, each left row is a
  // block of its own. The join reads the first block and at most three further
  // blocks at once, so it discards the first four left blocks with `?x = 1`
  // before it reads the fifth one.
  static_assert(ad_utility::detail::FETCH_BLOCKS == 3);
  Relation left{{"?x", "?y"},
                rows({{1, 10}, {1, 20}, {1, 30}, {1, 40}, {1, 50}, {2, 5}})};
  Relation right{{"?x", "?z"}, rows({{1, 25}, {1, 45}})};

  // The left rows with `?y = 30` and `?y = 40` have only one match each, the
  // one with `?y = 50` in the fifth block has partners, but no match.
  expectOptionalJoin(left, right, "?y < ?z",
                     rows({{1, 10, 25},
                           {1, 10, 45},
                           {1, 20, 25},
                           {1, 20, 45},
                           {1, 30, 45},
                           {1, 40, 45},
                           {1, 50, U},
                           {2, 5, U}}));
}

// Test that a left row whose only matches come after more than `FETCH_BLOCKS`
// right blocks of its join value without a match gets no row with UNDEF.
TEST(OptionalJoinWithCondition,
     rightRowsOfJoinValueInMoreBlocksThanReadAtOnce) {
  // With `InputMode::LazyRight` and `InputMode::LazyBoth`, each right row is a
  // block of its own, so the join writes the pairs of a left row in several
  // parts. The pairs of the left row with `?y = 7` with the first three right
  // blocks fail the condition, those with the fourth and the fifth fulfill it.
  static_assert(ad_utility::detail::FETCH_BLOCKS == 3);
  Relation left{{"?x", "?y"}, rows({{1, 7}, {1, 100}})};
  Relation right{{"?x", "?z"}, rows({{1, 5}, {1, 6}, {1, 7}, {1, 8}, {1, 9}})};

  // The left row with `?y = 7` has only its two matches, the left row with
  // `?y = 100` has partners, but no match.
  expectOptionalJoin(left, right, "?y < ?z",
                     rows({{1, 7, 8}, {1, 7, 9}, {1, 100, U}}));
}

// Test that the condition is also evaluated by the galloping join, which the
// `OptionalJoin` uses if the right input is more than 1000 times larger than
// the left one.
TEST(OptionalJoinWithCondition, gallopingJoin) {
  // The inputs of `basicFiltering`, with 4000 rows without a partner at the
  // beginning of the right input.
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}, {3, 30}, {4, 40}})};
  Relation right{{"?x", "?z"}, std::vector<Row>(4'000, Row{I(0), I(0)})};
  ql::ranges::copy(rows({{1, 5}, {1, 15}, {2, 1}, {2, 2}, {4, 41}, {4, 42}}),
                   std::back_inserter(right.rows_));
  expectOptionalJoin(
      left, right, "?y < ?z",
      rows({{1, 10, 15}, {2, 20, U}, {3, 30, U}, {4, 40, 41}, {4, 40, 42}}));
}

// Test that the condition is also evaluated by the `IndexNestedLoopJoin`, which
// the `OptionalJoin` uses if the right input is sorted by a `Sort` and the left
// input is not larger.
//
// NOTE: The `IndexNestedLoopJoin` is the only implementation whose result is
// not sorted.
TEST(OptionalJoinWithCondition, indexNestedLoopJoin) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}, {3, 30}, {4, 40}})};
  Relation right{{"?x", "?z"},
                 rows({{4, 41}, {1, 5}, {2, 1}, {4, 42}, {1, 15}, {2, 2}})};
  for (bool requestLaziness : {false, true}) {
    auto join = makeJoin(left, right, {"?y < ?z"});
    ASSERT_TRUE(join.resultSortedOn().empty());
    EXPECT_THAT(
        computeRows(join, requestLaziness),
        ::testing::UnorderedElementsAreArray(rows(
            {{1, 10, 15}, {2, 20, U}, {3, 30, U}, {4, 40, 41}, {4, 40, 42}})));
  }
}

// Test that the `IndexNestedLoopJoin` with a lazy right input and a lazy result
// yields one block for each block of the right input with the pairs for which
// the condition holds, and then one block with the rows without a match.
TEST(OptionalJoinWithCondition, indexNestedLoopJoinWithLazyRightInput) {
  // The right input is not sorted, so the `OptionalJoin` adds a `Sort`, which
  // the `IndexNestedLoopJoin` skips. Each right row is a block of its own.
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}, {3, 30}})};
  Relation right{{"?x", "?z"}, rows({{2, 25}, {1, 5}, {2, 5}, {1, 15}})};
  auto join =
      makeJoin(makeTree(left), makeTreeInBlocks(right, 1, false), {"?y < ?z"});
  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());
  std::vector<std::vector<Row>> blocks;
  for (auto& pair : result.idTables()) {
    blocks.push_back(toRows(pair.idTable_.asStaticView<0>()));
  }

  // The condition doesn't hold for the second and the third right row, so
  // their blocks are empty. The left row with `?x = 3` has no partner.
  EXPECT_THAT(blocks,
              ElementsAre(ElementsAre(Row{I(2), I(20), I(25)}), ElementsAre(),
                          ElementsAre(), ElementsAre(Row{I(1), I(10), I(15)}),
                          ElementsAre(Row{I(3), I(30), U})));
}

// Test that the `IndexNestedLoopJoin` marks a left row as matched if its only
// match is in a later chunk, when the right input has more than `CHUNK_SIZE`
// pairs, so that the matching stops and the pairs found so far are written and
// filtered several times. This is checked for a right input that is a single
// block and for one that is fully materialized.
TEST(OptionalJoinWithCondition, indexNestedLoopJoinSeveralChunks) {
  // Left: `?x = ?y = k` for `k < 1'000`. Right: `?x = i % 1'000` and
  // `?z = i / 1'000` for `i < 250'000`, in this order. So each left row has
  // the partners `?z = 0, ..., 249`, and each right row has one partner, so
  // the matching stops after every `CHUNK_SIZE` right rows, which gives three
  // chunks.
  static_assert(qlever::joinHelpers::CHUNK_SIZE == 100'000);
  Relation left{{"?x", "?y"}, {}};
  for (int64_t k = 0; k < 1'000; ++k) {
    left.rows_.push_back({I(k), I(k)});
  }
  Relation right{{"?x", "?z"}, {}};
  for (int64_t i = 0; i < 250'000; ++i) {
    right.rows_.push_back({I(i % 1'000), I(i / 1'000)});
  }

  // With `?z >= ?y`, the left row with `?y = k` has the `250 - k` matches
  // `?z = k, ..., 249` if `k < 250`. For `k = 249`, the only match is in the
  // third chunk. The left rows with `k >= 250` have no match and get a row
  // with UNDEF.
  for (auto [forceFullyMaterialized, requestLaziness] :
       ::ranges::views::cartesian_product(std::array{false, true},
                                          std::array{false, true})) {
    auto join = makeJoin(makeTree(left),
                         makeTree(right, forceFullyMaterialized), {"?z >= ?y"});
    ASSERT_TRUE(join.resultSortedOn().empty());
    std::vector<size_t> numMatches(1'000, 0);
    std::vector<size_t> numUndef(1'000, 0);
    for (const Row& row : computeRows(join, requestLaziness)) {
      auto k = row.at(1).getInt();
      if (row.at(2).isUndefined()) {
        ++numUndef.at(k);
      } else {
        EXPECT_GE(row.at(2).getInt(), k);
        ++numMatches.at(k);
      }
    }
    for (int64_t k = 0; k < 1'000; ++k) {
      EXPECT_EQ(numMatches.at(k),
                static_cast<size_t>(std::max<int64_t>(250 - k, 0)))
          << k;
      EXPECT_EQ(numUndef.at(k), k < 250 ? 0u : 1u) << k;
    }
  }
}

// Test that each left row gets exactly its match or one row with UNDEF if the
// `IndexNestedLoopJoin` stops the matching after a right row whose pairs go
// beyond `CHUNK_SIZE`.
TEST(OptionalJoinWithCondition, indexNestedLoopJoinRightRowWithManyPartners) {
  // Left: `?x = 0` and `?y = k` for `k < 999`. Right: `?x = 0` and `?z = 2 * i`
  // for `i < 1'000`. So each right row has all 999 left rows as partners, and
  // the matching stops after every 101 right rows, which have 100'899 pairs.
  static_assert(qlever::joinHelpers::CHUNK_SIZE == 100'000);
  Relation left{{"?x", "?y"}, {}};
  for (int64_t k = 0; k < 999; ++k) {
    left.rows_.push_back({I(0), I(k)});
  }
  Relation right{{"?x", "?z"}, {}};
  for (int64_t i = 0; i < 1'000; ++i) {
    right.rows_.push_back({I(0), I(2 * i)});
  }

  // With `?y = ?z`, the left rows with an even `k` have exactly one match, the
  // others get a row with UNDEF.
  std::vector<Row> expected;
  for (int64_t k = 0; k < 999; ++k) {
    expected.push_back({I(0), I(k), k % 2 == 0 ? I(k) : U});
  }
  for (auto [forceFullyMaterialized, requestLaziness] :
       ::ranges::views::cartesian_product(std::array{false, true},
                                          std::array{false, true})) {
    auto join = makeJoin(makeTree(left),
                         makeTree(right, forceFullyMaterialized), {"?y = ?z"});
    ASSERT_TRUE(join.resultSortedOn().empty());
    EXPECT_THAT(computeRows(join, requestLaziness),
                ::testing::UnorderedElementsAreArray(expected));
  }
}

// Test that the result has no join column if `keepJoinColumns` is false and
// the condition doesn't use the join variable.
TEST(OptionalJoinWithCondition, joinColumnIsNotKept) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}})};
  Relation right{{"?x", "?z"}, rows({{1, 15}, {2, 5}})};
  auto join = makeJoin(left, right, {"?y < ?z"}, false);
  // The columns are `?y` and `?z`.
  EXPECT_EQ(join.getResultWidth(), 2u);
  EXPECT_THAT(computeRows(join),
              ::testing::UnorderedElementsAreArray(rows({{10, 15}, {20, U}})));
}

// Test that the join column is kept, even if `keepJoinColumns` is false, if the
// condition uses the join variable.
//
// NOTE: The condition is evaluated on the joined rows, so it needs the column.
TEST(OptionalJoinWithCondition, joinColumnIsKeptIfConditionUsesIt) {
  Relation left{{"?x", "?y"}, rows({{1, 10}, {2, 20}})};
  Relation right{{"?x", "?z"}, rows({{1, 15}, {2, 5}})};
  auto join = makeJoin(left, right, {"?x + ?y > ?z"}, false);
  // The columns are `?x`, `?y`, and `?z`.
  EXPECT_EQ(join.getResultWidth(), 3u);
  EXPECT_THAT(computeRows(join), ::testing::UnorderedElementsAreArray(
                                     rows({{1, 10, U}, {2, 20, 5}})));
}

// Test that `makeTreeWithStrippedColumns` keeps the variables of the condition
// in the children, even if the parent doesn't request them, and removes them
// from the result with a `StripColumns` on top of the new `OptionalJoin`.
TEST(OptionalJoinWithCondition, makeTreeWithStrippedColumns) {
  using ::testing::Key;
  using ::testing::UnorderedElementsAre;
  // `?y` and `?z` are only used by the condition.
  Relation left{{"?x", "?y", "?a"}, rows({{1, 10, 100}})};
  Relation right{{"?x", "?z", "?b"}, rows({{1, 15, 1000}})};
  auto join = makeJoin(left, right, {"?y < ?z"});
  // The override in `OptionalJoin` is private, so call it via `Operation`.
  const Operation& operation = join;
  auto tree =
      operation.makeTreeWithStrippedColumns({Variable{"?a"}, Variable{"?b"}})
          .value();

  // The root only exports the requested variables.
  ASSERT_TRUE(
      std::dynamic_pointer_cast<StripColumns>(tree->getRootOperation()));
  EXPECT_THAT(tree->getVariableColumns(),
              UnorderedElementsAre(Key(Variable{"?a"}), Key(Variable{"?b"})));
  // Below it, the new `OptionalJoin` has the same condition, and its children
  // keep the join variable and the variables of the condition.
  auto newJoin = std::dynamic_pointer_cast<OptionalJoin>(
      tree->getRootOperation()->getChildren().at(0)->getRootOperation());
  ASSERT_TRUE(newJoin);
  ASSERT_TRUE(newJoin->condition().has_value());
  EXPECT_EQ(newJoin->condition()->getDescriptor(), "(?y < ?z)");
  auto newChildren = newJoin->getChildren();
  EXPECT_THAT(newChildren.at(0)->getVariableColumns(),
              UnorderedElementsAre(Key(Variable{"?x"}), Key(Variable{"?y"}),
                                   Key(Variable{"?a"})));
  EXPECT_THAT(newChildren.at(1)->getVariableColumns(),
              UnorderedElementsAre(Key(Variable{"?x"}), Key(Variable{"?z"}),
                                   Key(Variable{"?b"})));
}

// Test that the descriptor contains the condition.
TEST(OptionalJoinWithCondition, descriptor) {
  Relation left{{"?x", "?y"}, rows({{1, 1}})};
  Relation right{{"?x", "?z"}, rows({{1, 2}})};
  EXPECT_THAT(makeJoin(left, right, {"?y < ?z"}).getDescriptor(),
              ::testing::HasSubstr("with condition (?y < ?z)"));
}

// Test that the cache key contains the condition, so that an `OptionalJoin`
// with a condition doesn't reuse the cached result of one without a condition
// or with another one.
TEST(OptionalJoinWithCondition, cacheKey) {
  Relation left{{"?x", "?y"}, rows({{1, 1}})};
  Relation right{{"?x", "?z"}, rows({{1, 2}})};
  auto noCondition = makeJoin(left, right, {}).getCacheKey();
  auto lessThan = makeJoin(left, right, {"?y < ?z"}).getCacheKey();
  auto greaterThan = makeJoin(left, right, {"?y > ?z"}).getCacheKey();
  EXPECT_THAT(lessThan, ::testing::HasSubstr("condition: ["));
  EXPECT_NE(noCondition, lessThan);
  EXPECT_NE(lessThan, greaterThan);
}

// Test that the buffer size of the row adder has to be positive.
TEST(OptionalJoinWithCondition, rowAdderBufferSizeMustBePositive) {
  Relation left{{"?x", "?y"}, rows({{1, 10}})};
  Relation right{{"?x", "?z"}, rows({{1, 15}})};
  auto join = makeJoin(left, right, {"?y < ?z"});
  AD_EXPECT_THROW_WITH_MESSAGE(join.setRowAdderBufferSizeForTesting(0),
                               ::testing::HasSubstr("bufferSize > 0"));
}

// Test that the constructor throws if the condition contains an `EXISTS`.
//
// NOTE: Such an `EXISTS` would have to be evaluated on the joined rows, which
// is not supported yet. The planner never creates such an `OptionalJoin`, see
// `throwIfConditionContainsExists`.
TEST(OptionalJoinWithCondition, existsInConditionThrows) {
  Relation left{{"?x", "?y"}, rows({{1, 10}})};
  Relation right{{"?x", "?z"}, rows({{1, 15}})};
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeJoin(left, right, {"?y < ?z || EXISTS { ?x <r> ?o }"}),
      ::testing::HasSubstr("getExistsExpressions"));
}

// Test that a condition with `RAND()` makes the `OptionalJoin`
// non-deterministic, so that its result is not cached.
TEST(OptionalJoinWithCondition, nonDeterministicCondition) {
  Relation left{{"?x", "?y"}, rows({{1, 1}})};
  Relation right{{"?x", "?z"}, rows({{1, 2}})};
  auto deterministic = makeJoin(left, right, {"?y < ?z"});
  EXPECT_TRUE(deterministic.isDeterministic());
  auto withRand = makeJoin(left, right, {"?y < ?z", "RAND() < 2"});
  EXPECT_FALSE(withRand.isDeterministic());
  EXPECT_FALSE(withRand.canResultBeCached());
}

namespace {

// The word `"s<i>"` of the left row `i` in the tests below.
LocalVocabEntry wordOfRow(int64_t i) {
  return localVocabEntryFromStringRepresentation(
      absl::StrCat("\"s", i, "\""), getQec()->getLocalVocabContext());
}

// A `ValuesForTesting` with the columns `?x ?y ?s` and `numRows` rows: row `i`
// is `?x = i / 3`, `?y = i % 3`, `?s = wordOfRow(i)`. The rows are in blocks of
// `blockSize` rows, each with its own local vocab that contains the words of
// its rows. If `fullyMaterialized`, the blocks are merged into one table.
std::shared_ptr<QueryExecutionTree> makeLeftWithWords(int64_t numRows,
                                                      int64_t blockSize,
                                                      bool fullyMaterialized) {
  std::vector<Result::IdTableVocabPair> blocks;
  for (int64_t begin = 0; begin < numRows; begin += blockSize) {
    IdTable table{3, makeAllocator()};
    LocalVocab localVocab = makeLocalVocab();
    for (int64_t i = begin; i < std::min(begin + blockSize, numRows); ++i) {
      Id s = Id::makeFromLocalVocabIndex(
          localVocab.getIndexAndAddIfNotContained(wordOfRow(i)));
      table.push_back({I(i / 3), I(i % 3), s});
    }
    blocks.emplace_back(std::move(table), std::move(localVocab));
  }
  auto tree = ad_utility::makeExecutionTree<ValuesForTesting>(
      getQec(), std::move(blocks),
      std::vector<std::optional<Variable>>{Variable{"?x"}, Variable{"?y"},
                                           Variable{"?s"}},
      false, std::vector<ColumnIndex>{0});
  std::dynamic_pointer_cast<ValuesForTesting>(tree->getRootOperation())
      ->forceFullyMaterialized() = fullyMaterialized;
  return tree;
}

// The columns `?x ?z` with the rows `?x = i / 2`, `?z = i % 2` for
// `i < numRows`, so `?z` is 0 and 1 for each `?x < numRows / 2`.
Relation makeRightWithTwoPartners(int64_t numRows) {
  Relation right{{"?x", "?z"}, {}};
  for (int64_t i = 0; i < numRows; ++i) {
    right.rows_.push_back({I(i / 2), I(i % 2)});
  }
  return right;
}

// The number of rows of a result, and how many of them have UNDEF in `?z`.
struct RowCounts {
  size_t numRows_ = 0;
  size_t numUndef_ = 0;
};

// Check that `localVocab` contains the word `?s` of each row of `table`, which
// is a block of the result of `join` of `makeLeftWithWords` and
// `makeRightWithTwoPartners`, and add the rows to `counts`.
void checkWordsAndCountRows(const OptionalJoin& join,
                            const IdTableView<0>& table,
                            const LocalVocab& localVocab, RowCounts& counts) {
  const auto& columns = join.getExternallyVisibleVariableColumns();
  auto col = [&columns](const std::string& var) {
    return columns.at(Variable{var}).columnIndex_;
  };
  // Look up the expected words instead of dereferencing the `Id`s, which would
  // be undefined behavior if the words were not kept alive.
  ad_utility::HashSet<std::string> words;
  for (const auto& entry : localVocab.getAllWordsForTesting()) {
    words.insert(std::string{entry.toStringRepresentation()});
  }
  for (const auto& row : table) {
    int64_t i = row[col("?x")].getInt() * 3 + row[col("?y")].getInt();
    ASSERT_EQ(row[col("?s")].getDatatype(), Datatype::LocalVocabIndex);
    EXPECT_TRUE(words.contains(wordOfRow(i).toStringRepresentation()));
    counts.numUndef_ += row[col("?z")].isUndefined();
  }
  counts.numRows_ += table.size();
}

}  // namespace

// Test that the rows with UNDEF on the right for left rows without a match keep
// the words of their left rows in the local vocab of the result when the inputs
// are fully materialized.
TEST(OptionalJoinWithCondition, resultWithLocalVocab) {
  auto right = makeTree(makeRightWithTwoPartners(1'000));
  auto join = makeJoin(makeLeftWithWords(3'000, 700, true), std::move(right),
                       {"?y < ?z"});
  join.setRowAdderBufferSizeForTesting(7);
  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_TRUE(result.isFullyMaterialized());

  RowCounts counts;
  checkWordsAndCountRows(join, result.idTableView(), result.localVocab(),
                         counts);
  // For each `?x`, `(?y, ?z) = (0, 1)` is the only match, the left rows with
  // `?y = 1` and `?y = 2` have partners, but get a row with UNDEF.
  EXPECT_EQ(counts.numRows_, 3'000u);
  EXPECT_EQ(counts.numUndef_, 2'500u);
}

// Test that each block of a lazy result with more than `CHUNK_SIZE` rows
// contains the words of its rows in its own local vocab, also of the rows with
// UNDEF on the right for left rows without a match.
TEST(OptionalJoinWithCondition, lazyResultWithLocalVocab) {
  // The result has 150'000 rows, more than the 100'000 rows of a block, so it
  // is yielded in several blocks.
  static_assert(qlever::joinHelpers::CHUNK_SIZE == 100'000);
  auto join = makeJoin(
      makeLeftWithWords(150'000, 7'000, false),
      makeTreeInBlocks(makeRightWithTwoPartners(100'000), 10'000), {"?y < ?z"});
  join.setRowAdderBufferSizeForTesting(7);
  auto result = join.computeResultOnlyForTesting(true);
  ASSERT_FALSE(result.isFullyMaterialized());

  RowCounts counts;
  size_t numBlocks = 0;
  for (auto& [table, localVocab] : result.idTables()) {
    ++numBlocks;
    checkWordsAndCountRows(join, table.asStaticView<0>(), localVocab, counts);
  }
  EXPECT_GT(numBlocks, 1u);
  // As in `resultWithLocalVocab`, only the left rows with `?y = 0` and
  // `?x < 50'000` have a match.
  EXPECT_EQ(counts.numRows_, 150'000u);
  EXPECT_EQ(counts.numUndef_, 100'000u);
}

// Random inputs, compared to a direct implementation of `LeftJoin`.
namespace {

using Binding = std::map<std::string, Id>;
using Condition = std::function<bool(const Binding&)>;

// The value of `var` in `binding` as an integer, or `std::nullopt` if it is
// unbound. All test data consists of integers.
std::optional<int64_t> getInt(const Binding& binding, const std::string& var) {
  auto it = binding.find(var);
  if (it == binding.end()) {
    return std::nullopt;
  }
  return it->second.getInt();
}

// Direct implementation of `LeftJoin(left, right, condition)` from section
// 18.5 of the SPARQL 1.1 standard. UNDEF means that the variable is not bound.
// The result has one column per variable in `resultVars`.
std::vector<Row> referenceLeftJoin(const Relation& left, const Relation& right,
                                   const Condition& condition,
                                   const std::vector<std::string>& resultVars) {
  auto toBinding = [](const Relation& relation, const Row& row) {
    Binding binding;
    for (size_t i = 0; i < row.size(); ++i) {
      if (!row[i].isUndefined()) {
        binding[relation.variables_[i]] = row[i];
      }
    }
    return binding;
  };
  std::vector<Row> result;
  auto addToResult = [&](const Binding& binding) {
    Row row;
    for (const auto& var : resultVars) {
      auto it = binding.find(var);
      row.push_back(it == binding.end() ? U : it->second);
    }
    result.push_back(std::move(row));
  };
  for (const auto& leftRow : left.rows_) {
    Binding mu1 = toBinding(left, leftRow);
    bool hasMatch = false;
    for (const auto& rightRow : right.rows_) {
      Binding mu2 = toBinding(right, rightRow);
      bool compatible = ql::ranges::all_of(mu2, [&mu1](const auto& el) {
        auto it = mu1.find(el.first);
        return it == mu1.end() || it->second == el.second;
      });
      if (!compatible) {
        continue;
      }
      Binding merged = mu1;
      merged.insert(mu2.begin(), mu2.end());
      // First part: `Filter(expr, Join(Ω1, Ω2))`.
      if (condition(merged)) {
        addToResult(merged);
        hasMatch = true;
      }
    }
    // Second part: `Diff(Ω1, Ω2, expr)`, the left rows without any compatible
    // partner for which the condition holds.
    if (!hasMatch) {
      addToResult(mu1);
    }
  }
  return result;
}

// The conditions that are used in the tests, as SPARQL and as a C++ function
// with the same semantics (an unbound variable leads to an error, which is not
// `true`).
struct TestCondition {
  std::string sparql_;
  Condition function_;
};

const std::vector<TestCondition>& testConditions() {
  static const std::vector<TestCondition> conditions{
      // Uses a non-join variable from each side.
      {"?y < ?z",
       [](const Binding& b) {
         auto y = getInt(b, "?y");
         auto z = getInt(b, "?z");
         return y && z && *y < *z;
       }},
      // Also uses the join variable `?x`.
      {"?x + ?y > ?z",
       [](const Binding& b) {
         auto x = getInt(b, "?x");
         auto y = getInt(b, "?y");
         auto z = getInt(b, "?z");
         return x && y && z && *x + *y > *z;
       }},
      // Uses only a variable from the left side.
      {"?y >= 5",
       [](const Binding& b) {
         auto y = getInt(b, "?y");
         return y && *y >= 5;
       }},
      // Never true.
      {"?y < ?y", [](const Binding&) { return false; }},
  };
  return conditions;
}

// Random relation with `numRows` rows over `variables`. Each value is an
// integer in `[0, maxValue]` or UNDEF with probability `undefProbability[i]`
// for column `i`.
Relation randomRelation(std::mt19937& gen, std::vector<std::string> variables,
                        size_t numRows, int64_t maxValue,
                        std::vector<double> undefProbability) {
  Relation relation{std::move(variables), {}};
  std::uniform_int_distribution<int64_t> valueDist{0, maxValue};
  std::uniform_real_distribution<double> undefDist{0.0, 1.0};
  for (size_t i = 0; i < numRows; ++i) {
    Row row;
    for (size_t col = 0; col < relation.variables_.size(); ++col) {
      if (undefDist(gen) < undefProbability.at(col)) {
        row.push_back(U);
      } else {
        row.push_back(I(valueDist(gen)));
      }
    }
    relation.rows_.push_back(std::move(row));
  }
  return relation;
}

// `relation` as text for the message of a failed test, e.g.
// `?x ?y: (1 U) (2 3)`.
std::string relationToString(const Relation& relation) {
  auto formatId = [](std::string* out, Id id) {
    absl::StrAppend(out, id.isUndefined() ? "U" : std::to_string(id.getInt()));
  };
  std::string result = absl::StrJoin(relation.variables_, " ") + ":";
  for (const auto& row : relation.rows_) {
    absl::StrAppend(&result, " (", absl::StrJoin(row, " ", formatId), ")");
  }
  return result;
}

// Compute the result of `join` (an `OptionalJoin` of `left` and `right` with
// `condition`), requested lazily if `requestLaziness` is true, and compare it
// to `referenceLeftJoin`. A failure shows the inputs and the `settings` of the
// `join` (e.g. its buffer size), which are not part of the inputs.
void expectResultMatchesReference(
    OptionalJoin& join, const Relation& left, const Relation& right,
    const TestCondition& condition, std::string_view settings,
    bool requestLaziness = false,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  auto actual = computeRows(join, requestLaziness);
  // The variables of the result in the order of the columns.
  std::vector<std::string> resultVars(join.getResultWidth());
  for (const auto& [var, info] : join.getExternallyVisibleVariableColumns()) {
    resultVars.at(info.columnIndex_) = var.name();
  }
  auto expected =
      referenceLeftJoin(left, right, condition.function_, resultVars);
  std::string inputs =
      absl::StrCat("Condition: ", condition.sparql_, "\nSettings: ", settings,
                   "\nLeft:  ", relationToString(left),
                   "\nRight: ", relationToString(right));
  EXPECT_TRUE(isSortedAsPromised(join, actual)) << inputs;
  EXPECT_THAT(actual, ::testing::UnorderedElementsAreArray(expected)) << inputs;
}

}  // namespace

// Test that the `OptionalJoin` gives the same result as `referenceLeftJoin` on
// random inputs with one, two, and three join columns, with and without UNDEF
// in the join columns on either side.
//
// NOTE: This covers the implementations of `optionalJoin` except for the
// galloping join (see `gallopingJoin`): the zipper join without UNDEF, the
// `specialOptionalJoin` (UNDEF only in the last join column on the left), and
// the general zipper join with UNDEF, which can write rows out of order.
// Without UNDEF and if the left input is not larger, it covers the
// `IndexNestedLoopJoin`, also with several join columns.
TEST(OptionalJoinWithCondition, joinColumnsWithUndefRandomInputs) {
  std::mt19937 gen{7};
  struct Config {
    size_t sizeLeft_;
    size_t sizeRight_;
    int64_t maxValue_;
  };
  std::vector<Config> configs{
      {20, 20, 2},
      {50, 10, 3},
      {10, 50, 3},
      {1, 1, 2},
      // Few join values with many rows each.
      {30, 30, 1},
  };
  // The probability of UNDEF in the join columns of the left and the right
  // input, and whether only the last join column of the left input can be
  // UNDEF.
  struct Undef {
    double left_;
    double right_;
    bool onlyLastLeftColumn_;
  };
  std::vector<Undef> undefs{{0, 0, false},
                            {0.2, 0, true},
                            {0.2, 0, false},
                            {0, 0.2, false},
                            {0.2, 0.2, false}};
  for (std::vector<std::string> joinVariables :
       {std::vector<std::string>{"?x"}, {"?x", "?w"}, {"?x", "?w", "?v"}}) {
    const size_t numJoinColumns = joinVariables.size();
    auto withVariable = [&joinVariables](std::string variable) {
      auto variables = joinVariables;
      variables.push_back(std::move(variable));
      return variables;
    };
    for (const auto& undef : undefs) {
      std::vector<double> undefLeft(numJoinColumns, undef.left_);
      if (undef.onlyLastLeftColumn_) {
        ql::ranges::fill(undefLeft.begin(), undefLeft.end() - 1, 0.0);
      }
      std::vector<double> undefRight(numJoinColumns, undef.right_);
      // UNDEF also in the columns that are not join columns.
      undefLeft.push_back(0.1);
      undefRight.push_back(0.1);
      for (const auto& condition : testConditions()) {
        for (const auto& c : configs) {
          for (size_t iteration = 0; iteration < 2; ++iteration) {
            auto left = randomRelation(gen, withVariable("?y"), c.sizeLeft_,
                                       c.maxValue_, undefLeft);
            auto right = randomRelation(gen, withVariable("?z"), c.sizeRight_,
                                        c.maxValue_, undefRight);
            for (bool keepJoinColumns : {true, false}) {
              for (size_t bufferSize : {size_t{1}, defaultBufferSize}) {
                auto join =
                    makeJoin(left, right, {condition.sparql_}, keepJoinColumns);
                join.setRowAdderBufferSizeForTesting(bufferSize);
                expectResultMatchesReference(
                    join, left, right, condition,
                    absl::StrCat("keepJoinColumns ",
                                 keepJoinColumns ? "true" : "false",
                                 ", buffer size ", bufferSize));
              }
            }
          }
        }
      }
    }
  }
}

// Test that the `IndexNestedLoopJoin` gives the same result as
// `referenceLeftJoin` on random inputs with one join column without UNDEF,
// both with a materialized right input and with one that is yielded in blocks.
//
// NOTE: The right input is not sorted, so the `OptionalJoin` adds a `Sort`,
// which the `IndexNestedLoopJoin` skips. With the right input in blocks, the
// condition is evaluated on the pairs of each block on their own.
TEST(OptionalJoinWithCondition, indexNestedLoopJoinRandomInputs) {
  std::mt19937 gen{23};
  struct Config {
    size_t sizeLeft_;
    size_t sizeRight_;
    int64_t maxValue_;
  };
  std::vector<Config> configs{{5, 20, 6}, {20, 20, 6}, {10, 40, 2},
                              {1, 30, 1}, {0, 10, 6},  {30, 300, 20}};
  for (const auto& condition : testConditions()) {
    for (const auto& c : configs) {
      auto left =
          randomRelation(gen, {"?x", "?y"}, c.sizeLeft_, c.maxValue_, {0, 0.1});
      auto right = randomRelation(gen, {"?x", "?z"}, c.sizeRight_, c.maxValue_,
                                  {0, 0.1});
      for (bool rightInBlocks : {false, true}) {
        for (bool keepJoinColumns : {true, false}) {
          auto join = makeJoin(makeTree(left),
                               rightInBlocks ? makeTreeInBlocks(right, 4, false)
                                             : makeTree(right),
                               {condition.sparql_}, keepJoinColumns);
          ASSERT_TRUE(join.resultSortedOn().empty());
          expectResultMatchesReference(
              join, left, right, condition,
              absl::StrCat(
                  "right input in blocks ", rightInBlocks ? "true" : "false",
                  ", keepJoinColumns ", keepJoinColumns ? "true" : "false"));
        }
      }
    }
  }
}

// Test that the lazy `OptionalJoin` gives the same result as
// `referenceLeftJoin` on random inputs with one join column without UNDEF.
//
// NOTE: The inputs are in small blocks and the buffer of the row adder is
// small, so the left and right rows of one join value are in several blocks
// (also more than the join reads at once), and their pairs are written by
// several calls to `flush`.
TEST(OptionalJoinWithCondition, lazyJoinRandomInputs) {
  std::mt19937 gen{7};
  struct Config {
    size_t sizeLeft_;
    size_t sizeRight_;
    int64_t maxValue_;
  };
  std::vector<Config> configs{
      {20, 20, 2}, {50, 10, 3}, {10, 50, 3}, {1, 1, 2}, {30, 30, 1}};
  auto sortedRandomRelation = [&gen](std::vector<std::string> variables,
                                     size_t numRows, int64_t maxValue) {
    // UNDEF only in the column that is not the join column.
    auto relation =
        randomRelation(gen, std::move(variables), numRows, maxValue, {0, 0.1});
    ql::ranges::sort(relation.rows_, std::less{},
                     [](const Row& row) { return row.at(0); });
    return relation;
  };
  for (const auto& condition : testConditions()) {
    for (const auto& config : configs) {
      auto left = sortedRandomRelation({"?x", "?y"}, config.sizeLeft_,
                                       config.maxValue_);
      auto right = sortedRandomRelation({"?x", "?z"}, config.sizeRight_,
                                        config.maxValue_);
      for (size_t blockSizeLeft : {1, 3}) {
        for (size_t blockSizeRight : {1, 4}) {
          for (size_t bufferSize : {size_t{1}, size_t{5}, defaultBufferSize}) {
            for (bool requestLaziness : {false, true}) {
              auto join = makeJoin(makeTreeInBlocks(left, blockSizeLeft),
                                   makeTreeInBlocks(right, blockSizeRight),
                                   {condition.sparql_});
              join.setRowAdderBufferSizeForTesting(bufferSize);
              expectResultMatchesReference(
                  join, left, right, condition,
                  absl::StrCat("block sizes ", blockSizeLeft, " and ",
                               blockSizeRight, ", buffer size ", bufferSize,
                               ", requestLaziness ",
                               requestLaziness ? "true" : "false"),
                  requestLaziness);
            }
          }
        }
      }
    }
  }
}
