// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_join.h>
#include <gmock/gmock.h>

#include "../QueryPlannerTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "engine/OptionalJoinConditionPlanning.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/OptionalJoin.h"
#include "util/ParseException.h"

namespace {
namespace h = queryPlannerTestHelpers;
using qlever::queryPlanner::isPartOfOptionalJoinCondition;
using ::testing::HasSubstr;
using Variables = ad_utility::HashSet<Variable>;

// Return the result of `isPartOfOptionalJoinCondition` for the single FILTER
// of the `group`, which is given without the enclosing braces.
bool isCondition(const std::string& group, const Variables& variablesOfLeftSide,
                 const Variables& alwaysDefinedInGroup) {
  auto query = ad_utility::testing::parseQuery("SELECT * {" + group + "}");
  const auto& filters = query._rootGraphPattern._filters;
  AD_CORRECTNESS_CHECK(filters.size() == 1);
  return isPartOfOptionalJoinCondition(
      filters.at(0).expression_, variablesOfLeftSide,
      [&alwaysDefinedInGroup](const Variable& variable) {
        return alwaysDefinedInGroup.contains(variable);
      });
}

// Expect that planning the `query` throws a `NotSupportedException` with the
// given `message`.
void expectNotSupported(
    std::string query, std::string_view message,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      h::parseAndPlan(std::move(query), ad_utility::testing::getQec()),
      HasSubstr(message), NotSupportedException);
}

// Return the warnings of the plan for the `query`.
std::vector<std::string> getWarnings(std::string query) {
  return h::parseAndPlan(std::move(query), ad_utility::testing::getQec())
      ->getRootOperation()
      ->collectWarnings();
}

// Expect that the plan for the `query` has a warning with the given `message`.
void expectWarning(std::string query, std::string_view message,
                   ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  EXPECT_THAT(getWarnings(std::move(query)),
              ::testing::Contains(HasSubstr(message)));
}

// Set the runtime parameter `optional-join-condition-enabled`, so that the
// condition of an OPTIONAL is evaluated by the `OptionalJoin`, until the
// returned cleanup is destroyed.
[[nodiscard]] auto enableOptionalJoinCondition() {
  return setRuntimeParameterForTest<
      &RuntimeParameters::optionalJoinConditionEnabled_>(true);
}

// The parts of the warnings that name the reason why the condition is
// evaluated on the content of the OPTIONAL alone, see
// `ConditionInGroupReason`.
constexpr std::string_view parameterNotSetMessage =
    "which QLever only does if the runtime parameter";
constexpr std::string_view noSharedVariableMessage =
    "which QLever doesn't do yet for an OPTIONAL that shares no variable";
constexpr std::string_view spatialJoinMessage =
    "which QLever doesn't do if it computes the FILTER with a spatial join";
constexpr std::string_view existsMessage =
    "inside of an OPTIONAL contains an EXISTS that uses";
// The part of the message of `throwIfConditionContainsExists`.
constexpr std::string_view existsInConditionMessage =
    "which is not supported yet for a FILTER with an EXISTS";

}  // namespace

// Test that `isPartOfOptionalJoinCondition` is true exactly for a FILTER that
// uses a variable of the left side that is not always defined in the group.
TEST(OptionalJoinConditionPlanning, isPartOfOptionalJoinCondition) {
  Variable x{"?x"};
  Variable y{"?y"};
  Variable z{"?z"};
  // A variable that is only bound on the left side.
  EXPECT_TRUE(isCondition("?x <q> ?z FILTER(?y < ?z)", {x, y}, {x, z}));
  // A variable of the left side that might be UNDEF in the group.
  EXPECT_TRUE(isCondition("?x <q> ?z FILTER(?z < 5)", {x, z}, {x}));
  // All variables of the left side are always defined in the group.
  EXPECT_FALSE(isCondition("?x <q> ?z FILTER(?x != ?z)", {x, y}, {x, z}));
  // No variable of the left side, no matter whether the variables are defined
  // in the group.
  EXPECT_FALSE(isCondition("?x <q> ?z FILTER(?y < ?z)", {x}, {x, z}));
  EXPECT_FALSE(isCondition("?x <q> ?z FILTER(?y < ?z)", {}, {}));
  EXPECT_FALSE(isCondition("FILTER(RAND() < 0.5)", {x, y}, {}));
}

// Test that `isPartOfOptionalJoinCondition` throws if the argument of an
// `EXISTS` uses a variable of the left side that is not always defined in the
// group.
TEST(OptionalJoinConditionPlanning, isPartOfOptionalJoinConditionWithExists) {
  Variable x{"?x"};
  Variable y{"?y"};
  Variable z{"?z"};
  auto expectThrow = [](const std::string& group, const Variables& left,
                        const Variables& alwaysDefined) {
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        isCondition(group, left, alwaysDefined), HasSubstr(existsMessage),
        NotSupportedException);
  };
  std::string exists = "?x <q> ?z FILTER EXISTS { ?z <r> ?y }";
  // The argument of the `EXISTS` only uses variables that have the same value
  // in the group and in the joined row.
  EXPECT_FALSE(isCondition(exists, {x}, {x, z}));
  EXPECT_FALSE(isCondition(exists, {x, z}, {x, z}));
  EXPECT_FALSE(isCondition(exists, {}, {}));
  // `?y` is only bound on the left side. It is not among the contained
  // variables of the FILTER, because it is not visible in the group.
  expectThrow(exists, {x, y}, {x, z});
  // `?z` might be UNDEF in the group.
  expectThrow(exists, {x, z}, {x});
  // The `EXISTS` is only a part of the FILTER.
  expectThrow("?x <q> ?z FILTER(?z < 5 && !EXISTS { ?z <r> ?y })", {y}, {x, z});
}

// Test that a FILTER that is not part of the condition is applied to the group
// of the OPTIONAL without a warning.
TEST(OptionalJoinConditionPlanning, filterStaysInGroup) {
  auto scan = h::IndexScanFromStrings;
  // `?x` is bound on the left side, but also always bound in the group, and
  // `?z` is not bound on the left side.
  h::expect("SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?x != ?z) } }",
            h::OptionalJoin(scan("?x", "<p>", "?y"),
                            h::Filter("?x != ?z", scan("?x", "<q>", "?z"))));
  auto expectNoWarning = [](std::string query, ad_utility::source_location l =
                                                   AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    EXPECT_THAT(getWarnings(std::move(query)),
                ::testing::Not(
                    ::testing::Contains(HasSubstr("inside of an OPTIONAL"))));
  };
  // `?y` is always bound by the `VALUES` or the `BIND` of the group.
  expectNoWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { VALUES ?y { 1 2 } ?x <q> ?z "
      "FILTER(?y < ?z) } }");
  expectNoWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z BIND(?z AS ?y) "
      "FILTER(?y < 5) } }");
  // There is no left side.
  expectNoWarning("SELECT * { OPTIONAL { ?x <q> ?z FILTER(?y < ?z) } }");
  expectNoWarning(
      "SELECT * { OPTIONAL { ?x <q> ?z FILTER(?y < ?z) } ?x <p> ?y }");
  // `?w` is not bound at all.
  expectNoWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?w < ?z) } }");
  // The FILTER belongs to a nested group and not directly to the OPTIONAL.
  expectNoWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { { ?x <q> ?z FILTER(?y < ?z) } } }");
  // Inside `GRAPH ?g`, the triple of the group always binds `?g`.
  expectNoWarning(
      "SELECT * { GRAPH ?g { ?x <p> ?y OPTIONAL { ?x <q> ?z "
      "FILTER(?g != <a>) } } }");
  // An `EXISTS` whose variables are all always bound in the group.
  expectNoWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER NOT EXISTS "
      "{ ?x <r> ?z } } }");
}

// Test that a FILTER of the condition is passed to the `OptionalJoin`, which
// evaluates it on the joined rows, without a warning.
TEST(OptionalJoinConditionPlanning, conditionIsPassedToOptionalJoin) {
  auto enabled = enableOptionalJoinCondition();
  // Expect that the root of the plan for the `query` is an `OptionalJoin` with
  // the conjunction of the `condition` (the expressions as written in the
  // FILTERs) as its condition, and that there is no warning.
  auto expectCondition = [](std::string query,
                            std::vector<std::string> condition,
                            ad_utility::source_location l =
                                AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    SCOPED_TRACE(query);
    auto qet = h::parseAndPlan(std::move(query), ad_utility::testing::getQec());
    auto join =
        std::dynamic_pointer_cast<OptionalJoin>(qet->getRootOperation());
    ASSERT_NE(join, nullptr);
    ASSERT_TRUE(join->condition().has_value());
    // The descriptor of the expression of a FILTER is in parentheses.
    EXPECT_EQ(join->condition()->getDescriptor(),
              absl::StrJoin(condition, " && ",
                            [](std::string* out, const auto& expression) {
                              absl::StrAppend(out, "(", expression, ")");
                            }));
    EXPECT_THAT(qet->collectWarnings(), ::testing::IsEmpty());
  };
  auto scan = h::IndexScanFromStrings;
  // `?y` is only bound on the left side.
  auto query = "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?y < ?z) } }";
  expectCondition(query, {"?y < ?z"});
  h::expect(query,
            h::OptionalJoin(scan("?x", "<p>", "?y"), scan("?x", "<q>", "?z")));
  // A FILTER that is not part of the condition is applied to the group.
  query =
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?y < ?z) "
      "FILTER(?z > 3) } }";
  expectCondition(query, {"?y < ?z"});
  h::expect(query,
            h::OptionalJoin(scan("?x", "<p>", "?y"),
                            h::Filter("?z > 3", scan("?x", "<q>", "?z"))));
  // Two FILTERs of the condition.
  expectCondition(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?y < ?z) "
      "FILTER(?y > 3) } }",
      {"?y < ?z", "?y > 3"});
  // `?y` might be UNDEF in the group, so it is a second join column, which
  // might be UNDEF on the right side.
  expectCondition(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z OPTIONAL { ?z <r> ?y } "
      "FILTER(?y < 5) } }",
      {"?y < 5"});
  expectCondition(
      "SELECT * { ?x <p> ?y OPTIONAL { VALUES ?y { 1 UNDEF } ?x <q> ?z "
      "FILTER(?y < ?z) } }",
      {"?y < ?z"});
  // The left side is a previous OPTIONAL, so `?z` might be UNDEF there.
  expectCondition(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z } OPTIONAL { ?x <r> ?w "
      "FILTER(?z < ?w) } }",
      {"?z < ?w"});
  // The join variable `?z` might be UNDEF on the left side.
  expectCondition(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z } OPTIONAL { ?z <r> ?w "
      "FILTER(?y < ?w) } }",
      {"?y < ?w"});
  // Two join columns, `?x` and `?p`.
  expectCondition("SELECT * { ?x ?p ?y OPTIONAL { ?x ?p ?z FILTER(?y < ?z) } }",
                  {"?y < ?z"});
  // A FILTER that can be replaced by a `SpatialJoin`, see the NOTE in
  // `QueryPlanner::applyRemainingFilters`. If `?y` doesn't occur in the group,
  // the `SpatialJoin` can't be completed there, so the FILTER is part of the
  // condition.
  std::string geof =
      "PREFIX geof: <http://www.opengis.net/def/function/geosparql/> ";
  expectCondition(geof +
                      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?b "
                      "FILTER(geof:distance(?y, ?b) <= 0.5) } }",
                  {"geof:distance(?y, ?b) <= 0.5"});
  expectCondition(geof +
                      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?b . ?b <r> ?c "
                      "FILTER(geof:distance(?y, ?b) <= 0.5) } }",
                  {"geof:distance(?y, ?b) <= 0.5"});
  // If `?y` occurs in the group, but might be UNDEF there, the `SpatialJoin`
  // can be completed in the group. Then the FILTER is evaluated on the content
  // of the group like before, with a warning.
  auto qet = h::parseAndPlan(
      geof +
          "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?b VALUES ?y { <a> UNDEF } "
          "FILTER(geof:distance(?y, ?b) <= 0.5) } }",
      ad_utility::testing::getQec());
  EXPECT_THAT(qet->getCacheKey(), HasSubstr("SpatialJoin"));
  EXPECT_THAT(qet->getRootOperation()->collectWarnings(),
              ::testing::ElementsAre(HasSubstr(spatialJoinMessage)));
}

// Test that the condition of an OPTIONAL that shares no variable with the
// preceding patterns is applied to the group of the OPTIONAL with a warning,
// also if the runtime parameter `optional-join-condition-enabled` is set,
// because there is no `OptionalJoin` that could evaluate it.
TEST(OptionalJoinConditionPlanning, conditionWithoutSharedVariable) {
  auto enabled = enableOptionalJoinCondition();
  // The FILTER of the condition is applied to the group after all other
  // FILTERs, like before the condition was determined.
  auto scan = h::IndexScanFromStrings;
  h::expect(
      "SELECT * { ?x <p> ?y OPTIONAL { ?a <q> ?z FILTER(?y < ?z) "
      "FILTER(?z > 3) } }",
      h::QetWithWarnings(
          {std::string{noSharedVariableMessage}},
          h::CartesianProductJoin(
              scan("?x", "<p>", "?y"),
              h::NeutralOptional(h::Filter(
                  "?y < ?z", h::Filter("?z > 3", scan("?a", "<q>", "?z")))))));
  // The same for an OPTIONAL with an empty group, and with a group that only
  // consists of a MINUS, which is planned like an empty group.
  expectWarning("SELECT * { ?x <p> ?y OPTIONAL { FILTER(?y < 5) } }",
                noSharedVariableMessage);
  expectWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { MINUS { ?x <q> ?z } FILTER(?y != <a>) "
      "} }",
      noSharedVariableMessage);
  // Inside `GRAPH ?g`, the left side binds `?g`, but the group doesn't.
  expectWarning(
      "SELECT * { GRAPH ?g { ?x <p> ?y OPTIONAL { VALUES ?z { 1 } "
      "FILTER(?g != <a>) } } }",
      noSharedVariableMessage);
}

// Test that the condition of an OPTIONAL is applied to its group as a FILTER,
// with a warning, if the runtime parameter `optional-join-condition-enabled`
// is not set.
TEST(OptionalJoinConditionPlanning, conditionIsAppliedToGroupIfDisabled) {
  // The default value of the parameter.
  ASSERT_FALSE(
      getRuntimeParameter<&RuntimeParameters::optionalJoinConditionEnabled_>());
  // The FILTER of the condition is applied to the group after the other
  // FILTERs, and the `OptionalJoin` gets no condition.
  auto scan = h::IndexScanFromStrings;
  auto query =
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?y < ?z) "
      "FILTER(?z > 3) } }";
  h::expect(query,
            h::QetWithWarnings(
                {std::string{parameterNotSetMessage}},
                h::OptionalJoin(
                    scan("?x", "<p>", "?y"),
                    h::Filter("?y < ?z",
                              h::Filter("?z > 3", scan("?x", "<q>", "?z"))))));
  // The condition is not lost if another FILTER is only applied at the end of
  // the group, here because `?w` might be UNDEF.
  h::expect(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z OPTIONAL { ?x <r> ?w } "
      "FILTER(?y < ?z) FILTER(?w > 3) } }",
      h::QetWithWarnings(
          {std::string{parameterNotSetMessage}},
          h::OptionalJoin(
              scan("?x", "<p>", "?y"),
              h::Filter("?y < ?z",
                        h::Filter("?w > 3",
                                  h::OptionalJoin(scan("?x", "<q>", "?z"),
                                                  scan("?x", "<r>", "?w")))))));
  auto join = std::dynamic_pointer_cast<OptionalJoin>(
      h::parseAndPlan(query, ad_utility::testing::getQec())
          ->getRootOperation());
  ASSERT_NE(join, nullptr);
  EXPECT_FALSE(join->condition().has_value());
  // An OPTIONAL without a shared variable gets the warning that names this
  // reason, because the parameter would not change anything for it.
  EXPECT_THAT(
      getWarnings(
          "SELECT * { ?x <p> ?y OPTIONAL { ?a <q> ?z FILTER(?y < ?z) } }"),
      ::testing::ElementsAre(HasSubstr(noSharedVariableMessage)));
}

namespace {
// Return a `QueryExecutionContext` with an index that contains `<s5>`, so that
// a FILTER with `?x != <s5>` yields a prefilter for an index scan that is
// sorted by `?x`.
QueryExecutionContext* getQecWithS5() {
  return ad_utility::testing::getQec(
      "<s1> <p> 1 . <s1> <q> 2 . <s5> <p> 3 . <s5> <q> 1 .");
}

// Return true iff the `qet` contains an `IndexScan` that has been prefiltered
// by a `Filter` above it.
bool containsPrefilteredIndexScan(const QueryExecutionTree& qet) {
  const auto& operation = *qet.getRootOperation();
  const auto* scan = dynamic_cast<const IndexScan*>(&operation);
  if (scan != nullptr && scan->isPrefilteredForTesting()) {
    return true;
  }
  return ql::ranges::any_of(operation.getChildren(),
                            [](const QueryExecutionTree* child) {
                              return containsPrefilteredIndexScan(*child);
                            });
}
}  // namespace

// Test that the condition of an OPTIONAL is applied to its group if the
// runtime parameter `optional-join-condition-enabled` is not set, also when the
// FILTER of the condition replaces the index scan of the group by a prefiltered
// one.
//
// NOTE: Then nothing holds the plan of the group without the FILTER anymore.
// So far, the planner read the variables of the group from this plan after it
// had been destroyed.
TEST(OptionalJoinConditionPlanning, conditionWithPrefilterIsAppliedToGroup) {
  // `?x != <s5>` yields a prefilter for the scan of `?x <q> ?z`, which is
  // sorted by `?x`.
  auto query =
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z "
      "FILTER(?x != <s5> && ?y < ?z) } }";
  auto scan = h::IndexScanFromStrings;
  h::expect(
      query,
      h::QetWithWarnings({std::string{parameterNotSetMessage}},
                         h::OptionalJoin(scan("?x", "<p>", "?y"),
                                         h::Filter("?x != <s5> && ?y < ?z",
                                                   scan("?x", "<q>", "?z")))),
      getQecWithS5());
  EXPECT_TRUE(
      containsPrefilteredIndexScan(*h::parseAndPlan(query, getQecWithS5())));
}

// Test that the condition of an OPTIONAL that shares no variable with the
// preceding patterns is applied to its group, also when the FILTER of the
// condition replaces the index scan of the group by a prefiltered one.
//
// NOTE: This is the same case as in `conditionWithPrefilterIsAppliedToGroup`.
// The runtime parameter `optional-join-condition-enabled` is set to show that
// it doesn't change anything for an OPTIONAL without a shared variable.
TEST(OptionalJoinConditionPlanning,
     conditionWithPrefilterWithoutSharedVariable) {
  auto enabled = enableOptionalJoinCondition();
  // `?a != <s5>` yields a prefilter for the scan of `?a <q> ?z`, which is
  // sorted by `?a`.
  auto query =
      "SELECT * { ?x <p> ?y OPTIONAL { ?a <q> ?z "
      "FILTER(?a != <s5> && ?y < ?z) } }";
  auto scan = h::IndexScanFromStrings;
  h::expect(query,
            h::QetWithWarnings(
                {std::string{noSharedVariableMessage}},
                h::CartesianProductJoin(
                    scan("?x", "<p>", "?y"),
                    h::NeutralOptional(h::Filter("?a != <s5> && ?y < ?z",
                                                 scan("?a", "<q>", "?z"))))),
            getQecWithS5());
  EXPECT_TRUE(
      containsPrefilteredIndexScan(*h::parseAndPlan(query, getQecWithS5())));
}

// Test that a query is rejected if the argument of an `EXISTS` in a FILTER of
// an OPTIONAL depends on the left side.
TEST(OptionalJoinConditionPlanning, existsThatDependsOnLeftSide) {
  // `?y` is only bound on the left side.
  expectNotSupported(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER EXISTS { ?z <r> ?y } "
      "} }",
      existsMessage);
  expectNotSupported(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?z < 5 && NOT EXISTS "
      "{ ?z <r> ?y }) } }",
      existsMessage);
  // `?y` might be UNDEF in the group.
  expectNotSupported(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z OPTIONAL { ?z <r> ?y } "
      "FILTER EXISTS { ?y <s> ?w } } }",
      existsMessage);
}

// Test that a query is rejected if the condition of an OPTIONAL, which the
// `OptionalJoin` evaluates, contains an `EXISTS`, although the argument of the
// `EXISTS` only uses variables of the OPTIONAL.
TEST(OptionalJoinConditionPlanning, existsInConditionIsNotSupported) {
  // `?y` makes the FILTER part of the condition, the `EXISTS` doesn't depend
  // on the left side.
  std::string query =
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z "
      "FILTER(?y < ?z || EXISTS { ?z <r> ?w }) } }";
  // Without the runtime parameter, the condition is applied to the group, so
  // the `EXISTS` is computed there as usual.
  expectWarning(query, parameterNotSetMessage);
  auto enabled = enableOptionalJoinCondition();
  expectNotSupported(query, existsInConditionMessage);
  // The same if the `EXISTS` is in the second of two FILTERs of the condition.
  expectNotSupported(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?y < ?z) "
      "FILTER(?y != ?z || EXISTS { ?z <r> ?w }) } }",
      existsInConditionMessage);
  // An OPTIONAL without a shared variable applies its condition to the group,
  // so the `EXISTS` is computed there, too.
  expectWarning(
      "SELECT * { ?x <p> ?y OPTIONAL { ?a <q> ?z "
      "FILTER(?y < ?z || EXISTS { ?z <r> ?w }) } }",
      noSharedVariableMessage);
  // In a FILTER of its own, the `EXISTS` is not part of the condition and is
  // applied to the group.
  auto qet = h::parseAndPlan(
      "SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER(?y < ?z) "
      "FILTER EXISTS { ?z <r> ?w } } }",
      ad_utility::testing::getQec());
  auto join = std::dynamic_pointer_cast<OptionalJoin>(qet->getRootOperation());
  ASSERT_NE(join, nullptr);
  ASSERT_TRUE(join->condition().has_value());
  EXPECT_EQ(join->condition()->getDescriptor(), "(?y < ?z)");
}

// Test the exact messages of the warnings and of the exception.
TEST(OptionalJoinConditionPlanning, messages) {
  // The warnings name the condition and the variables that make it part of
  // the condition, but not the other variables, each only once, and the
  // reason why the condition is evaluated on the content of the OPTIONAL.
  //
  // Without the runtime parameter.
  EXPECT_THAT(
      getWarnings("SELECT * { ?x <p> ?y . ?x <r> ?w OPTIONAL { ?x <q> ?z "
                  "FILTER(?y < ?w || ?y = ?z) } }"),
      ::testing::ElementsAre(
          "The FILTER (?y < ?w || ?y = ?z) inside of an OPTIONAL uses ?y, ?w, "
          "which are bound outside of the OPTIONAL but not always inside of "
          "it. The SPARQL standard evaluates such a FILTER on the joined rows, "
          "which QLever only does if the runtime parameter "
          "`optional-join-condition-enabled` is set, so QLever evaluates it on "
          "the content of the OPTIONAL alone."));
  auto enabled = enableOptionalJoinCondition();
  // An OPTIONAL without a shared variable.
  EXPECT_THAT(
      getWarnings(
          "SELECT * { ?x <p> ?y OPTIONAL { ?a <q> ?z FILTER(?y < ?z) } }"),
      ::testing::ElementsAre(
          "The FILTER (?y < ?z) inside of an OPTIONAL uses ?y, which is bound "
          "outside of the OPTIONAL but not always inside of it. The SPARQL "
          "standard evaluates such a FILTER on the joined rows, which QLever "
          "doesn't do yet for an OPTIONAL that shares no variable with the "
          "patterns before it, so QLever evaluates it on the content of the "
          "OPTIONAL alone."));
  // A FILTER that is computed by a `SpatialJoin` in the group, see
  // `conditionIsPassedToOptionalJoin`.
  EXPECT_THAT(
      getWarnings("PREFIX geof: <http://www.opengis.net/def/function/"
                  "geosparql/> SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?b "
                  "VALUES ?y { <a> UNDEF } FILTER(geof:distance(?y, ?b) <= "
                  "0.5) } }"),
      ::testing::ElementsAre(
          "The FILTER (geof:distance(?y, ?b) <= 0.5) inside of an OPTIONAL "
          "uses ?y, which is bound outside of the OPTIONAL but not always "
          "inside of it. The SPARQL standard evaluates such a FILTER on the "
          "joined rows, which QLever doesn't do if it computes the FILTER with "
          "a spatial join, so QLever evaluates it on the content of the "
          "OPTIONAL alone."));
  // The message for an EXISTS names the FILTER and the variables that are
  // bound outside of the OPTIONAL.
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      h::parseAndPlan("SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z FILTER EXISTS "
                      "{ ?z <r> ?y } } }",
                      ad_utility::testing::getQec()),
      ::testing::EndsWith(
          "The FILTER EXISTS { ?z <r> ?y } inside of an OPTIONAL contains an "
          "EXISTS that uses ?y, which is bound outside of the OPTIONAL but not "
          "always inside of it. The SPARQL standard evaluates such an EXISTS "
          "on the joined rows, which is not supported yet."),
      NotSupportedException);
  // With two such variables, the message for an EXISTS names both.
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      h::parseAndPlan("SELECT * { ?x <p> ?y . ?x <s> ?w OPTIONAL { ?x <q> ?z "
                      "FILTER EXISTS { ?y <r> ?w } } }",
                      ad_utility::testing::getQec()),
      ::testing::HasSubstr("contains an EXISTS that uses ?y, ?w, which are "
                           "bound outside of the OPTIONAL"),
      NotSupportedException);
  // The message for an `EXISTS` in the condition names the FILTER.
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
      h::parseAndPlan("SELECT * { ?x <p> ?y OPTIONAL { ?x <q> ?z "
                      "FILTER(?y < ?z || EXISTS { ?z <r> ?w }) } }",
                      ad_utility::testing::getQec()),
      ::testing::EndsWith(
          "The FILTER (?y < ?z || EXISTS { ?z <r> ?w }) inside of an OPTIONAL "
          "uses a variable that is bound outside of the OPTIONAL but not "
          "always inside of it, and it contains an EXISTS. The SPARQL "
          "standard evaluates such a FILTER, including the EXISTS, on the "
          "joined rows, which is not supported yet for a FILTER with an "
          "EXISTS."),
      NotSupportedException);
}
