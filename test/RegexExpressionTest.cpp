// Copyright 2022 - 2026 The QLever Authors, in particular:
//
// 2022 - 2024 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include <optional>
#include <string>

#include "./SparqlExpressionTestHelpers.h"
#include "./util/FilterTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "engine/sparqlExpressions/GuaranteedPrefix.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/PrefixMatchExpression.h"
#include "engine/sparqlExpressions/RegexExpression.h"
#include "engine/sparqlExpressions/SampleExpression.h"
#include "util/IndexTestHelpers.h"
#include "util/UnicodeSupport.h"
#include "util/VariableToColumnMapTestHelpers.h"

using namespace sparqlExpression;
using ad_utility::source_location;

namespace {
auto lit = ad_utility::testing::tripleComponentLiteral;

constexpr auto T = Id::makeFromBool(true);
constexpr auto F = Id::makeFromBool(false);
constexpr Id U = Id::makeUndefined();

// _____________________________________________________________________________
auto literal(const std::string& literal,
             std::string_view langtagOrDatatype = "") {
  return std::make_unique<StringLiteralExpression>(
      lit(literal, langtagOrDatatype));
}

// _____________________________________________________________________________
auto variable(std::string literal) {
  return std::make_unique<VariableExpression>(Variable{std::move(literal)});
}

// _____________________________________________________________________________
// The `REGEX` function never produces a `PrefixMatchExpression` (that is only
// used by `ql:prefix-match`); this helper is used to assert exactly that.
bool isPrefixExpression(const SparqlExpression::Ptr& expression) {
  return dynamic_cast<PrefixMatchExpression*>(expression.get());
}

// Make `RegexExpression` from given the `child` (the expression on which to
// apply the regex), `regex`, and optional `flags`. The argument `childAsStr` is
// true iff the expression is enclosed in a `STR()` function.
SparqlExpression::Ptr makeTestRegexExpression(
    SparqlExpression::Ptr child, SparqlExpression::Ptr regex,
    SparqlExpression::Ptr flags = nullptr, bool childAsStr = false) {
  if (childAsStr) {
    child = makeStrExpression(std::move(child));
  }

  return makeRegexExpression(std::move(child), std::move(regex),
                             std::move(flags));
}

// Special case of the `makeRegexExpression` above, where the `child`
// expression is a variable.
SparqlExpression::Ptr makeRegexExpression(
    std::string variable, std::string regex,
    std::optional<std::string> flags = std::nullopt, bool childAsStr = false) {
  SparqlExpression::Ptr variableExpression =
      std::make_unique<VariableExpression>(Variable{std::move(variable)});
  // The regex and the flags both have to be enquoted. This is normally ensured
  // by the SPARQL parser. For easier readability of the tests we add those
  // quotes here.
  regex = absl::StrCat("\"", regex, "\"");
  SparqlExpression::Ptr regexExpression =
      std::make_unique<StringLiteralExpression>(lit(std::move(regex)));
  SparqlExpression::Ptr flagsExpression = nullptr;
  if (flags.has_value()) {
    flagsExpression =
        SparqlExpression::Ptr{std::make_unique<StringLiteralExpression>(
            lit(absl::StrCat("\"", flags.value(), "\"")))};
  }
  return makeTestRegexExpression(std::move(variableExpression),
                                 std::move(regexExpression),
                                 std::move(flagsExpression), childAsStr);
}
}  // namespace

// Test that the expression `leftValue Comparator rightValue`, when evaluated on
// the `TestContext` (see above), yields the `expected` result.
void testWithExplicitResult(
    const SparqlExpression& expression, const std::vector<Id>& expected,
    const std::optional<size_t>& numInputs = std::nullopt,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  // NOTE: With the legacy order, a regex that is just `^prefix` is not
  // evaluated as a regex (see `RegexExpression::legacyPrefixMatch_`).
  TestContext ctx{false};
  auto trace = generateLocationTrace(std::move(l), "testWithExplicitResult");
  if (numInputs.has_value()) {
    ctx.context._endIndex = numInputs.value();
  }
  auto resultAsVariant = expression.evaluate(&ctx.context);
  ASSERT_TRUE(
      std::holds_alternative<VectorWithMemoryLimit<Id>>(resultAsVariant));
  const auto& result = std::get<VectorWithMemoryLimit<Id>>(resultAsVariant);

  EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
}

// Test that the expression works with variables which cannot be evaluated
// during creation of the expression.
void testValuesInVariables(
    const std::vector<std::array<std::string, 3>>& inputValues,
    const std::vector<Id>& expected, bool flagsUsed,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  // NOTE: With the legacy order, a regex that is just `^prefix` is not
  // evaluated as a regex (see `RegexExpression::legacyPrefixMatch_`).
  TestContext ctx{false};
  auto trace = generateLocationTrace(std::move(l), "testWithExplicitResult");
  ctx.varToColMap.clear();
  ctx.varToColMap[Variable{"?string"}] = makeAlwaysDefinedColumn(0);
  ctx.varToColMap[Variable{"?regex"}] = makeAlwaysDefinedColumn(1);
  ctx.varToColMap[Variable{"?flags"}] = makeAlwaysDefinedColumn(2);
  ctx.table.clear();
  ctx.table.setNumColumns(3);
  auto toLiteralId = [&ctx](const std::string& value) {
    return Id::makeFromLocalVocabIndex(
        ctx.localVocab.getIndexAndAddIfNotContained(
            LocalVocabEntry::literalWithoutQuotes(
                value, ctx.qec->getLocalVocabContext())));
  };
  for (const auto& value : inputValues) {
    ctx.table.push_back({toLiteralId(value.at(0)), toLiteralId(value.at(1)),
                         toLiteralId(value.at(2))});
  }
  ctx.context._inputTable = ctx.table.asStaticView<0>();
  ctx.context._endIndex = inputValues.size();
  auto resultAsVariant =
      makeRegexExpression(variable("?string"), variable("?regex"),
                          flagsUsed ? variable("?flags") : nullptr)
          ->evaluate(&ctx.context);
  const auto& result = std::get<VectorWithMemoryLimit<Id>>(resultAsVariant);

  EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
}

// _____________________________________________________________________________
auto testNonPrefixRegex = [](std::string variable, std::string regex,
                             const std::vector<Id>& expectedResult,
                             bool childAsStr = false,
                             source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(std::move(l), "testNonPrefixRegex");
  auto expr = makeRegexExpression(std::move(variable), std::move(regex),
                                  std::nullopt, childAsStr);
  EXPECT_FALSE(isPrefixExpression(expr));
  testWithExplicitResult(*expr, expectedResult);
};

// Tests where the expression is a variable and the regex is not a simple prefix
// regex (that translates to a simple range search).
TEST(RegexExpression, nonPrefixRegex) {
  // ?vocab column is `"Beta", "alpha", "älpha"
  // ?mixed column is `1, -0.1, <x>`
  auto test = testNonPrefixRegex;
  test("?vocab", "ph", {F, T, T});
  test("?vocab", "l.h", {F, T, T});
  test("?vocab", "l[^a]{2}a", {F, T, T});
  test("?vocab", "[el][^a]*a", {T, T, T});
  test("?vocab", "B", {T, F, F});

  // The match is case-sensitive by default.
  test("?vocab", "b", {F, F, F});

  // A prefix regex, but not a fixed string.
  test("?vocab", "^a.*", {F, T, F});

  // Regression test for issue #2920: a regex starting with `^` that uses `\d`
  // (or any other RE2-supported character class escape) must not throw but
  // simply be routed to the code for processing general regexes.
  test("?vocab", R"(^\\d+)", {F, F, F});

  test("?mixed", "x", {U, U, U});
  test("?mixed", "x", {F, F, T}, true);
  test("?mixed", "1$", {U, U, U});
  test("?mixed", "1$", {T, T, F}, true);

  // ?localVocab column is "notInVocabA", "notInVocabB", <"notInVocabD">
  test("?localVocab", "InV", {T, T, U});

  // The IRI is only considered when testing with a STR expression
  test("?localVocab", "Vocab[AD]", {T, F, T}, true);

  {
    auto expr = makeTestRegexExpression(variable("?vocab"), variable("?vocab"));
    EXPECT_FALSE(isPrefixExpression(expr));
    testWithExplicitResult(*expr, {T, T, T});
  }

  // Values that are not simple literals should result in undefined
  {
    auto expr =
        makeTestRegexExpression(variable("?vocab"), variable("?doubles"));
    EXPECT_FALSE(isPrefixExpression(expr));
    testWithExplicitResult(*expr, {U, U, U});
  }

  testValuesInVariables({{"Abc", "[A-Z]", ""},
                         {"abc", "[A-Z]", ""},
                         {"aBc", "[A-Z]", ""},
                         {"abC", "[A-Z]", ""},
                         {"", "", ""},
                         {"", "(invalid", ""}},
                        {T, F, T, T, T, U}, false);
}

// Test that with the codepoint order, a `REGEX` with a prefix regex (`^...`)
// evaluates the actual regex. In particular it is case-sensitive and does not
// use the primary-level collation (where `a` and `ä` are equal), unlike the
// `ql:prefix-match` function (see below).
TEST(RegexExpression, prefixRegexRunsRealRegex) {
  // ?vocab column is `"Beta", "alpha", "älpha"`.
  auto test = testNonPrefixRegex;
  test("?vocab", "^Be", {T, F, F});
  // Case-sensitive: `^be` does not match `"Beta"`.
  test("?vocab", "^be", {F, F, F});
  // No primary-level collation: `^al` does not match `"älpha"` and vice versa.
  test("?vocab", "^al", {F, T, F});
  test("?vocab", "^äl", {F, F, T});
  // A prefix regex with trailing special syntax (which still allows
  // prefiltering, see `getLiteralPrefixOfRegex`) is evaluated as a real regex.
  test("?vocab", "^al[abcp]", {F, T, F});
  test("?vocab", "^[aä]lpha", {F, T, T});
  // The same holds if the anchor is inside of a group, also of one that does
  // not capture (that regex has a literal prefix, but does not start with `^`).
  test("?vocab", "(^al)", {F, T, F});
  test("?vocab", "(?:^al)", {F, T, F});
  // An escaped letter is a character class, an escaped backslash is a
  // backslash.
  test("?vocab", "^alph\\\\w", {F, T, F});
  test("?vocab", "^al\\\\\\\\pha", {F, F, F});
}

// Test that the result of a prefix regex is that of the actual regex, although
// it rejects vocabulary entries outside the range of the prefix via their `Id`.
TEST(RegexExpression, prefixRegexRejectsVocabEntriesById) {
  auto test = testNonPrefixRegex;
  // ?vocab column is `"Beta", "alpha", "älpha"`.
  test("?vocab", "^Be", {T, F, F}, true);
  test("?vocab", "^al", {F, T, F}, true);
  test("?vocab", "^Alpha", {F, F, F});
  test("?vocab", "^Alpha", {F, F, F}, true);
  // Prefixes which are smaller or larger than all entries of the vocabulary.
  test("?vocab", "^0", {F, F, F});
  test("?vocab", "^zzz", {F, F, F}, true);

  // Case variants lie in the same range of the prefix.
  auto testWithFlags = [](std::string variable, std::string regex,
                          std::string flags, const std::vector<Id>& expected,
                          bool childAsStr = false,
                          source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(std::move(l), "testWithFlags");
    auto expr = makeRegexExpression(std::move(variable), std::move(regex),
                                    std::move(flags), childAsStr);
    testWithExplicitResult(*expr, expected);
  };
  testWithFlags("?vocab", "^bE", "i", {T, F, F});
  testWithFlags("?vocab", "^ALP", "i", {F, T, F}, true);
  testWithFlags("?vocab", "^ÄLP", "i", {F, F, T});

  // ?mixed column is `1, -0.1, <x>`. Without `STR()`, the IRI yields UNDEF.
  test("?mixed", "^x", {U, U, U});
  test("?mixed", "^x", {F, F, T}, true);
  test("?mixed", "^y", {F, F, F}, true);
  test("?mixed", "^1", {T, F, F}, true);
  test("?mixed", "^-0\\\\.1", {F, T, F}, true);

  // ?localVocab column is `"notInVocabA", "notInVocabB", <notInVocabD>`.
  test("?localVocab", "^notInVocabB", {F, T, U});
  test("?localVocab", "^notInVocab[BD]", {F, T, T}, true);

  // ?everything column is `<notInVocabC>, "alpha", UNDEF`.
  test("?everything", "^al", {U, T, U});
  test("?everything", "^notInVocabC", {T, F, U}, true);
}

// Test that the result of `STRSTARTS` with a constant prefix is that of the
// actual `STRSTARTS` (which only matches IRIs and numbers inside of `STR()`),
// although it rejects vocabulary entries outside the range of the prefix via
// their `Id` like a prefix `REGEX` (see `GuaranteedPrefix`).
TEST(RegexExpression, strStartsRejectsVocabEntriesById) {
  auto test = [](std::string var, std::string_view prefix,
                 const std::vector<Id>& expected, bool childAsStr = false,
                 source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(std::move(l), "test");
    SparqlExpression::Ptr child = variable(std::move(var));
    if (childAsStr) {
      child = makeStrExpression(std::move(child));
    }
    auto expr = makeStrStartsExpression(
        std::move(child), literal(absl::StrCat("\"", prefix, "\"")));
    testWithExplicitResult(*expr, expected);
  };
  // ?vocab column is `"Beta", "alpha", "älpha"`.
  test("?vocab", "Be", {T, F, F});
  // Case variants lie in the same range, but do not match.
  test("?vocab", "be", {F, F, F});
  test("?vocab", "al", {F, T, F}, true);
  test("?vocab", "äl", {F, F, T});
  test("?vocab", "0", {F, F, F});
  test("?vocab", "zzz", {F, F, F}, true);

  // ?mixed column is `1, -0.1, <x>`.
  test("?mixed", "x", {U, U, U});
  test("?mixed", "x", {F, F, T}, true);
  test("?mixed", "y", {F, F, F}, true);
  test("?mixed", "1", {T, F, F}, true);
  test("?mixed", "-0.1", {F, T, F}, true);

  // ?localVocab column is `"notInVocabA", "notInVocabB", <notInVocabD>`.
  test("?localVocab", "notInVocabB", {F, T, U});
  test("?localVocab", "notInVocabD", {F, F, U});
  test("?localVocab", "notInVocabD", {F, F, T}, true);

  // ?everything column is `<notInVocabC>, "alpha", UNDEF`.
  test("?everything", "al", {U, T, U});
  test("?everything", "notInVocabC", {T, F, U}, true);

  // A prefix with a datatype is evaluated by the actual `STRSTARTS`.
  auto expr = makeStrStartsExpression(
      variable("?vocab"),
      literal("\"al\"", "^^<http://www.w3.org/2001/XMLSchema#string>"));
  testWithExplicitResult(*expr, {F, T, F});
}

// Test that local vocab entries are never rejected via their `Id`, also not
// when they share the prefix with entries of the vocabulary.
TEST(RegexExpression, prefixRegexOnLocalVocabEntries) {
  // NOTE: With the legacy order, a regex that is just `^prefix` is not
  // evaluated as a regex (see `RegexExpression::legacyPrefixMatch_`).
  TestContext ctx{false};
  const auto& localVocabContext = ctx.qec->getLocalVocabContext();
  auto local = [&ctx](const LocalVocabEntry& entry) {
    return Id::makeFromLocalVocabIndex(
        ctx.localVocab.getIndexAndAddIfNotContained(entry));
  };
  auto localLiteral = [&](std::string_view s) {
    return local(LocalVocabEntry::literalWithoutQuotes(s, localVocabContext));
  };
  auto localIri = [&](std::string_view s) {
    return local(ad_utility::testing::iriLocalVocabEntry(s, localVocabContext));
  };
  // Mix local vocab entries with "alpha" and "Beta" from the vocabulary.
  ctx.table.clear();
  ctx.table.setNumColumns(1);
  for (Id id : {ctx.alpha, localLiteral("alphabet"), localLiteral("Alphabet"),
                localIri("<alphabet>"), localLiteral("Bet"), ctx.Beta}) {
    ctx.table.push_back({id});
  }
  ctx.context._inputTable = ctx.table.asStaticView<0>();
  ctx.context._endIndex = ctx.table.size();
  ctx.varToColMap.clear();
  ctx.varToColMap[Variable{"?x"}] = makeAlwaysDefinedColumn(0);

  auto test = [&ctx](std::string regex, std::optional<std::string> flags,
                     bool childAsStr, const std::vector<Id>& expected,
                     source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(std::move(l), "test");
    auto expr = makeRegexExpression("?x", std::move(regex), std::move(flags),
                                    childAsStr);
    auto result = expr->evaluate(&ctx.context);
    ASSERT_TRUE(std::holds_alternative<VectorWithMemoryLimit<Id>>(result));
    EXPECT_THAT(std::get<VectorWithMemoryLimit<Id>>(result),
                ::testing::ElementsAreArray(expected));
  };
  test("^alpha", std::nullopt, false, {T, T, F, U, F, F});
  test("^alpha", std::nullopt, true, {T, T, F, T, F, F});
  test("^ALPHA", "i", false, {T, T, T, U, F, F});
  test("^Bet", std::nullopt, true, {F, F, F, F, T, T});
  test("^Beta", std::nullopt, true, {F, F, F, F, F, T});
}

// Test where the expression is not simply a variable.
TEST(RegexExpression, inputNotVariable) {
  auto* qec = ad_utility::testing::getQec();
  const auto& localVocabContext = qec->getLocalVocabContext();
  // Our expression is a fixed string literal: "hallo".
  VectorWithMemoryLimit<IdOrLocalVocabEntry> input{qec->getAllocator()};
  input.push_back(LocalVocabEntry{lit("\"hallo\""), localVocabContext});

  {
    auto child =
        std::make_unique<sparqlExpression::detail::SingleUseExpression>(
            input.clone());

    // "hallo" matches the regex "ha".
    auto expr = makeRegexExpression(std::move(child), literal("\"ha\""),
                                    literal("\"\""));
    std::vector<Id> expected;
    expected.push_back(Id::makeFromBool(true));
    testWithExplicitResult(*expr, expected, input.size());
  }

  // Without variable it cannot be a prefix regex expression.
  {
    auto child =
        std::make_unique<sparqlExpression::detail::SingleUseExpression>(
            input.clone());

    auto expr =
        makeTestRegexExpression(std::move(child), literal("\"^ha\""), nullptr);
    EXPECT_FALSE(isPrefixExpression(expr));
  }
}

// _____________________________________________________________________________
auto testNonPrefixRegexWithFlags =
    [](std::string variable, std::string regex, std::string flags,
       const std::vector<Id>& expectedResult,
       source_location l = AD_CURRENT_SOURCE_LOC()) {
      auto trace = generateLocationTrace(l, "testNonPrefixRegexWithFlags");
      auto expr = makeRegexExpression(std::move(variable), std::move(regex),
                                      std::move(flags));
      EXPECT_FALSE(isPrefixExpression(expr));
      testWithExplicitResult(*expr, expectedResult);
    };

// Fun with flags.
TEST(RegexExpression, nonPrefixRegexWithFlags) {
  // ?vocab column is `"Beta", "alpha", "älpha"
  // ?mixed column is `1, -0.1, A`
  auto test = testNonPrefixRegexWithFlags;
  // case-insensitive.
  test("?vocab", "L.H", "", {F, F, F});
  test("?vocab", "L.H", "i", {F, T, T});
  test("?vocab", "l[^a]{2}A", "", {F, F, F});
  test("?vocab", "l[^a]{2}A", "i", {F, T, T});
  test("?vocab", "[El][^a]*A", "", {F, F, F});
  test("?vocab", "[El][^a]*A", "i", {T, T, T});
  test("?vocab", "b", "", {F, F, F});
  test("?vocab", "b", "i", {T, F, F});

  // A prefix regex with flags is evaluated as a real regex as well, so `^alp`
  // with the `i` flag does *not* match `"älpha"`, although the prefix range
  // that the prefilter uses would contain it (that range is computed on the
  // primary level of the collation, where `a` and `ä` are equal). The dedicated
  // `ql:prefix-match` function is the one that follows the primary level.
  test("?vocab", "^alp", "i", {F, T, F});
  test("?vocab", "^ALP", "i", {F, T, F});
  test("?vocab", "^älp", "i", {F, F, T});

  // TODO<joka921>  Add tests for other flags (maybe the non-greedy one?)

  // Undefined variable should result in undefined results
  {
    auto expr = makeRegexExpression(variable("?vocab"), literal("\"b\""),
                                    variable("?b"));
    EXPECT_FALSE(isPrefixExpression(expr));
    testWithExplicitResult(*expr, {U, U, U});
  }
  // Values that are not simple literals should result in undefined
  {
    auto expr = makeRegexExpression(variable("?vocab"), literal("\"b\""),
                                    variable("?ints"));
    EXPECT_FALSE(isPrefixExpression(expr));
    testWithExplicitResult(*expr, {U, U, U});
  }
  {
    auto expr = makeRegexExpression(variable("?vocab"), variable("?ints"),
                                    literal("i"));
    EXPECT_FALSE(isPrefixExpression(expr));
    testWithExplicitResult(*expr, {U, U, U});
  }

  testValuesInVariables({{"Abc", "[A-Z]", ""},
                         {"abc", "[A-Z]", ""},
                         {"abc", "[A-Z]", "i"},
                         {"abc", "[A-Z]", "imsU"},
                         {"", "", ""},
                         {"", "(invalid", ""},
                         {"", "", "invalid"}},
                        {T, F, T, T, T, U, U}, true);
}

// NOTE: The extraction of the literal prefix of a regex (which drives the
// prefiltering below) is tested separately in `RegexHelpersTest.cpp`.

// _____________________________________________________________________________
TEST(RegexExpression, getCacheKey) {
  using namespace ::testing;
  auto exp0 = makeRegexExpression("?first", "^alp");
  auto exp1 = makeRegexExpression("?first", "alp");
  auto exp2 = makeRegexExpression("?first", "alp");

  auto map = makeVariableToColumnMap(
      {{Variable{"?first"}, makeAlwaysDefinedColumn(0)},
       {Variable{"?second"}, makeAlwaysDefinedColumn(1)}});
  // `^alp` is now a regular regex expression (which additionally supports
  // prefiltering), not a special prefix expression.
  EXPECT_FALSE(isPrefixExpression(exp0));
  EXPECT_THAT(exp0->getCacheKey(map),
              HasSubstr(exp0->children()[0]->getCacheKey(map)));
  EXPECT_NE(exp0->getCacheKey(map), exp1->getCacheKey(map));
  ASSERT_EQ(exp1->getCacheKey(map), exp2->getCacheKey(map));

  // Different regex, different cache key.
  auto exp3 = makeRegexExpression("?first", "alk");
  ASSERT_NE(exp1->getCacheKey(map), exp3->getCacheKey(map));

  // Different variable, different cache key.
  auto exp4 = makeRegexExpression("?second", "alp");
  ASSERT_NE(exp1->getCacheKey(map), exp4->getCacheKey(map));

  // Different flags, different cache key.
  auto exp5 = makeRegexExpression("?first", "alp", "im");
  ASSERT_NE(exp1->getCacheKey(map), exp5->getCacheKey(map));

  // Different variable name, but the variable is stored in the same column ->
  // same cache key.
  auto map2 = map;
  map2[Variable{"?otherFirst"}] = makeAlwaysDefinedColumn(0);
  auto exp6 = makeRegexExpression("?otherFirst", "alp");
  ASSERT_EQ(exp1->getCacheKey(map), exp6->getCacheKey(map2));

  auto exp7 = makeRegexExpression(variable("?first"), literal("alp"),
                                  variable("?second"));
  EXPECT_NE(exp6->getCacheKey(map), exp7->getCacheKey(map));

  auto exp8 = makeRegexExpression(variable("?first"), variable("?second"),
                                  literal("i"));
  EXPECT_NE(exp7->getCacheKey(map), exp8->getCacheKey(map));

  map[Variable{"?third"}] = makeAlwaysDefinedColumn(1);
  auto exp9 = makeRegexExpression(variable("?first"), variable("?second"),
                                  variable("?third"));
  EXPECT_NE(exp8->getCacheKey(map), exp9->getCacheKey(map));

  // The `STR()` variant has a different cache key than the non-`STR()` variant.
  auto exp10 = makeRegexExpression("?first", "^alp", std::nullopt, true);
  EXPECT_THAT(exp10->getCacheKey(map),
              HasSubstr(exp10->children()[0]->getCacheKey(map)));
  EXPECT_NE(exp0->getCacheKey(map), exp10->getCacheKey(map));
}

// _____________________________________________________________________________
TEST(RegexExpression, getChildren) {
  using namespace ::testing;
  EXPECT_THAT(makeRegexExpression("?a", "someRegex")->containedVariables(),
              ElementsAre(Pointee(Variable{"?a"})));
  EXPECT_THAT(makeRegexExpression("?a", "^someRegex")->containedVariables(),
              ElementsAre(Pointee(Variable{"?a"})));
  EXPECT_THAT(
      makeRegexExpression("?a", "someRegex", "imsU")->containedVariables(),
      ElementsAre(Pointee(Variable{"?a"})));
  EXPECT_THAT(makeTestRegexExpression(variable("?a"), literal("someRegex"),
                                      variable("?c"))
                  ->containedVariables(),
              ElementsAre(Pointee(Variable{"?a"}), Pointee(Variable{"?c"})));
  EXPECT_THAT(makeTestRegexExpression(variable("?a"), variable("?b"))
                  ->containedVariables(),
              ElementsAre(Pointee(Variable{"?a"}), Pointee(Variable{"?b"})));
  EXPECT_THAT(
      makeTestRegexExpression(variable("?a"), variable("?b"), variable("?c"))
          ->containedVariables(),
      ElementsAre(Pointee(Variable{"?a"}), Pointee(Variable{"?b"}),
                  Pointee(Variable{"?c"})));
}

// _____________________________________________________________________________
TEST(RegexExpression, invalidConstruction) {
  // The second argument must not have a datatype or langtag
  EXPECT_THROW(makeTestRegexExpression(variable("?a"), literal("\"b\"", "@en")),
               std::runtime_error);
  EXPECT_THROW(
      makeTestRegexExpression(variable("?a"), literal("\"b\"", "^^<someType>")),
      std::runtime_error);
  // The third argument must not have a language tag or datatype
  EXPECT_THROW(makeTestRegexExpression(variable("?a"), literal("\"b\""),
                                       literal("\"i\"", "@en")),
               std::runtime_error);
  EXPECT_THROW(makeTestRegexExpression(variable("?a"), literal("\"b\""),
                                       literal("\"i\"", "^^<someType>")),
               std::runtime_error);

  // Invalid regex (parentheses that are never closed).
  EXPECT_THROW(makeTestRegexExpression(variable("?a"), literal("\"(open\"")),
               std::runtime_error);

  // Invalid option flag.
  EXPECT_THROW(makeTestRegexExpression(variable("?a"), literal("\"a\""),
                                       literal("\"x\"")),
               std::runtime_error);

  // The pattern has to be a simple literal independently of the other
  // arguments, so the same holds if the first argument is not a variable and if
  // flags are present.
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeTestRegexExpression(literal("\"notAVariable\""),
                              literal("\"b\"", "@en")),
      ::testing::HasSubstr("The REGEX function only accepts simple literals"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeTestRegexExpression(variable("?a"), literal("\"b\"", "@en"),
                              literal("\"i\"")),
      ::testing::HasSubstr("The REGEX function only accepts simple literals"));
}

// Test that a regex that is just `^prefix` can be evaluated inside an
// aggregate. With the legacy order, it is evaluated by a range search that is
// not among the children of the expression.
TEST(RegexExpression, prefixRegexInsideAggregate) {
  auto aggregate = std::make_unique<SampleExpression>(
      false, makeRegexExpression("?vocab", "^al"));
  const auto* child = aggregate->children()[0].get();
  ASSERT_TRUE(child->isInsideAggregate());

  TestContext ctx{true};
  ctx.context._groupedVariables = {Variable{"?vocab"}};
  ctx.context._isPartOfGroupBy = true;
  auto T = Id::makeFromBool(true);
  auto F = Id::makeFromBool(false);
  EXPECT_THAT(child->evaluate(&ctx.context),
              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                  ::testing::ElementsAre(F, T, T)));
}

// Test the same for the codepoint order, where the values of a grouped
// variable cannot be rejected via their `Id`, also not for `STRSTARTS` and for
// a regex with flags.
TEST(RegexExpression, guaranteedPrefixInsideAggregate) {
  auto test = [](SparqlExpression::Ptr expression,
                 const std::vector<Id>& expected,
                 source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(std::move(l), "test");
    auto aggregate =
        std::make_unique<SampleExpression>(false, std::move(expression));
    const auto* child = aggregate->children()[0].get();
    ASSERT_TRUE(child->isInsideAggregate());
    TestContext ctx{false};
    ctx.context._groupedVariables = {Variable{"?vocab"}};
    ctx.context._isPartOfGroupBy = true;
    EXPECT_THAT(child->evaluate(&ctx.context),
                ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                    ::testing::ElementsAreArray(expected)));
  };
  // ?vocab column is `"Beta", "alpha", "älpha"`.
  test(makeRegexExpression("?vocab", "^al"), {F, T, F});
  test(makeRegexExpression("?vocab", "^AL", "i"), {F, T, F});
  test(makeStrStartsExpression(variable("?vocab"), literal("\"al\"")),
       {F, T, F});
}

// Test that with the legacy order, a regex that is just `^prefix` is evaluated
// on the collation level of the vocabulary, with and without `STR()`.
//
// NOTE:
// Expect an exact match from a binary without ICU, because it builds every
// index with the codepoint order.
TEST(RegexExpression, prefixRegexWithLegacyOrder) {
  Id matchOnCollationLevel = ad_utility::useICUDefault ? T : F;
  for (bool childAsStr : {false, true}) {
    TestContext ctx{true};
    auto expression =
        makeRegexExpression("?vocab", "^al", std::nullopt, childAsStr);
    // ?vocab column is `"Beta", "alpha", "älpha"`.
    EXPECT_THAT(expression->evaluate(&ctx.context),
                ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                    ::testing::ElementsAre(F, T, matchOnCollationLevel)));
  }
}

// _____________________________________________________________________________
TEST(RegexExpression, getEstimatesForFilterExpression) {
  const auto& context = ad_utility::testing::getQec()->getLocalVocabContext();
  using Estimates = SparqlExpressionPimpl::Estimates;
  auto hasEstimate = [](size_t sizeEstimate, size_t costEstimate) {
    using namespace ::testing;
    return AllOf(AD_FIELD(Estimates, sizeEstimate, Eq(sizeEstimate)),
                 AD_FIELD(Estimates, costEstimate, Eq(costEstimate)));
  };
  // For a prefix regex we assume that only 10^-k entries remain, where k is the
  // length of the prefix. For a regex that is just `^prefix`, the result is
  // computed by binary search if the input is sorted by the variable.
  // Otherwise, the cost contains the full input size.
  auto expression = makeRegexExpression("?a", "^abc");
  EXPECT_THAT(
      expression->getEstimatesForFilterExpression(context, 10000, std::nullopt),
      hasEstimate(10, 10010));
  EXPECT_THAT(expression->getEstimatesForFilterExpression(context, 100000,
                                                          Variable{"?b"}),
              hasEstimate(100, 100100));
  EXPECT_THAT(expression->getEstimatesForFilterExpression(context, 10000,
                                                          Variable{"?a"}),
              hasEstimate(10, 10));

  // The reduction factor is capped to prevent numerical stability problems.
  auto longPrefixExpression = makeRegexExpression("?a", "^thisisverylong");
  EXPECT_THAT(longPrefixExpression->getEstimatesForFilterExpression(
                  context, 1000000000, Variable{"?a"}),
              hasEstimate(10, 10));

  // A regex for which no prefix can be derived (and hence no prefiltering is
  // possible) falls back to the default estimates, where nothing is filtered
  // out.
  auto nonPrefixExpression = makeRegexExpression("?a", "abc");
  EXPECT_THAT(nonPrefixExpression->getEstimatesForFilterExpression(
                  context, 10000, std::nullopt),
              hasEstimate(10000, 10000));

  // A prefix regex on `STR(?a)` is estimated the same way.
  auto strExpression = makeRegexExpression("?a", "^abc", std::nullopt, true);
  EXPECT_THAT(strExpression->getEstimatesForFilterExpression(context, 10000,
                                                             Variable{"?a"}),
              hasEstimate(10, 10));
  EXPECT_THAT(strExpression->getEstimatesForFilterExpression(context, 10000,
                                                             Variable{"?b"}),
              hasEstimate(10, 10010));

  // A prefix regex that is more than `^prefix` is evaluated on each row.
  auto generalExpression = makeRegexExpression("?a", "^abc.*d");
  EXPECT_THAT(generalExpression->getEstimatesForFilterExpression(
                  context, 10000, Variable{"?a"}),
              hasEstimate(10, 10010));

  // The same holds for such a regex on `STR(?a)`.
  auto generalStrExpression =
      makeRegexExpression("?a", "^abc.*d", std::nullopt, true);
  EXPECT_THAT(generalStrExpression->getEstimatesForFilterExpression(
                  context, 10000, Variable{"?a"}),
              hasEstimate(10, 10010));

  // Constant flags are merged into the regex before the prefix is derived, so a
  // prefix regex with flags is prefiltered (and estimated) as well.
  for (const char* flags : {"", "s", "U", "sU"}) {
    auto withFlags = makeRegexExpression("?a", "^abc", flags);
    EXPECT_THAT(withFlags->getEstimatesForFilterExpression(context, 10000,
                                                           std::nullopt),
                hasEstimate(10, 10010))
        << "flags: \"" << flags << "\"";
  }
  // The same holds for a case-insensitive prefix regex, except with the legacy
  // order of the vocabulary. There, it gets the default estimates, so that the
  // query planner does not evaluate it early on many rows.
  //
  // NOTE: A binary without ICU builds every index with the codepoint order.
  using ad_utility::VocabularyOrder;
  for (auto order : {VocabularyOrder::Legacy, VocabularyOrder::Codepoint}) {
    ad_utility::testing::TestIndexConfig config;
    config.vocabularyOrder = order;
    const auto& contextForOrder =
        ad_utility::testing::getQec(std::move(config))->getLocalVocabContext();
    auto expected = contextForOrder.hasLegacyVocabularyOrder()
                        ? hasEstimate(10000, 10000)
                        : hasEstimate(10, 10010);
    for (const char* flags : {"i", "isU"}) {
      auto withFlags = makeRegexExpression("?a", "^abc", flags);
      EXPECT_THAT(withFlags->getEstimatesForFilterExpression(
                      contextForOrder, 10000, std::nullopt),
                  expected)
          << "flags: \"" << flags << "\", order: " << order.toString();
    }
  }
  // With the `m` flag, `^` also matches after a newline, so no prefix can be
  // derived and nothing is assumed to be filtered out. The same holds for flags
  // that are not known in advance.
  for (const char* flags : {"m", "im"}) {
    auto withFlags = makeRegexExpression("?a", "^abc", flags);
    EXPECT_THAT(withFlags->getEstimatesForFilterExpression(context, 10000,
                                                           std::nullopt),
                hasEstimate(10000, 10000))
        << "flags: \"" << flags << "\"";
  }
  auto variableFlagsExpression =
      makeRegexExpression(variable("?a"), literal("\"^abc\""), variable("?b"));
  EXPECT_THAT(variableFlagsExpression->getEstimatesForFilterExpression(
                  context, 10000, std::nullopt),
              hasEstimate(10000, 10000));
}

using ad_utility::testing::filterObjects;

// Test prefixes for which the prefix range of the vocabulary needs special
// care, both for the rejection via the `Id` and for the prefiltering:
//
// 1. The Thai vowel "เ" sorts after the consonant that follows it, so the range
// of a prefix that ends with it does not contain the values that start with it
// (see `getPrefixesCoveringExtensions`).
//
// 2. The sort key of the Ethiopic syllable "ቻ" ends with the byte `0xFF` (see
// `upperBoundOfExtensionsOrNullopt`).
TEST(RegexExpression, prefixRangeOfContractionsAndMaxByte) {
  std::string kg =
      "<s1> <p> \"เชียงใหม่\" . <s2> <p> \"กรุงเทพมหานคร\" . "
      "<s3> <p> \"ቻይና\" . <s4> <p> \"ቼ\" . <s5> <p> \"abc\" .";
  using V = std::vector<std::string>;
  auto expect = [&kg](std::string_view filter, const V& expected,
                      source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l, filter);
    EXPECT_THAT(filterObjects(kg, filter, true),
                ::testing::ElementsAreArray(expected));
  };
  // NOTE: With the legacy order of the vocabulary (as here), a regex that is
  // just `^prefix` is answered by the range search of `ql:prefix-match` (see
  // `RegexExpression::legacyPrefixMatch_`), so only other regexes are tested.
  //
  // The prefix that is guaranteed for all matches of this regex is "เ".
  expect("REGEX(?o, \"^เชียง|^เมือง\")", V{"\"เชียงใหม่\""});
  expect("STRSTARTS(?o, \"เ\")", V{"\"เชียงใหม่\""});
  expect("REGEX(?o, \"^ቻ[^x]\")", V{"\"ቻይና\""});
  expect("REGEX(STR(?o), \"^ቻ[^x]\")", V{"\"ቻይና\""});
  expect("STRSTARTS(?o, \"ቻ\")", V{"\"ቻይና\""});
  expect("ql:prefix-match(?o, \"ቻ\")", V{"\"ቻይና\""});
}

// Test that a negated `REGEX` with a prefix does not drop the blocks within
// the range of the prefix, as that range also contains values that do not
// start with the prefix (here the upper-case variants).
//
// NOTE: Do not add the negated `STRSTARTS` here. With the legacy order of the
// vocabulary (as here), its blocks are skipped by the inexact range as it has
// always been done, which misses such values.
TEST(RegexExpression, negatedPrefixKeepsBlocksWithinRange) {
  // Enough triples (one per line) that the index has blocks which only contain
  // values from the range of "abc".
  std::string kg;
  for (size_t i = 0; i < 8; ++i) {
    absl::StrAppend(&kg, "<s", i, "> <p> \"abc", i, "\" .\n");
    absl::StrAppend(&kg, "<t", i, "> <p> \"ABC", i, "\" .\n");
  }
  absl::StrAppend(&kg, "<u> <p> \"xyz\" .\n");
  std::vector<std::string> expected{"\"xyz\""};
  for (size_t i = 0; i < 8; ++i) {
    expected.push_back(absl::StrCat("\"ABC", i, "\""));
  }
  ql::ranges::sort(expected);
  EXPECT_THAT(filterObjects(kg, "!REGEX(?o, \"^abc.\")", true),
              ::testing::ElementsAreArray(expected));
  // The non-negated `STRSTARTS` is prefiltered and still finds all matches.
  EXPECT_THAT(
      filterObjects(kg, "STRSTARTS(?o, \"ABC\")", true),
      ::testing::ElementsAreArray(expected.begin(), expected.begin() + 8));
}

// Test that with the `i` flag, a value also matches if it starts with a case
// variant of the prefix that does not lie in the range of the prefix (U+0345, a
// case variant of the iota "\xce\xb9", see
// `getLongestPrefixWithCaseInvariantSortKey`).
TEST(RegexExpression, caseInsensitivePrefixWithVariantOutsideOfRange) {
  // Enough triples (one per line) that the prefilter can drop blocks.
  std::string kg;
  std::vector<std::string> expected;
  for (size_t i = 0; i < 4; ++i) {
    for (std::string_view value :
         {"x\xce\xb9", "X\xce\x99", "x\xcd\x85", "y"}) {
      std::string literal = absl::StrCat("\"", value, i, "\"");
      absl::StrAppend(&kg, "<s", kg.size(), "> <p> ", literal, " .\n");
      if (value != "y") {
        expected.push_back(std::move(literal));
      }
    }
  }
  ql::ranges::sort(expected);
  EXPECT_THAT(filterObjects(kg, "REGEX(?o, \"^x\xce\xb9\", \"i\")", true),
              ::testing::ElementsAreArray(expected));
  EXPECT_THAT(filterObjects(kg, "REGEX(STR(?o), \"^x\xce\xb9\", \"i\")", true),
              ::testing::ElementsAreArray(expected));
}

// Test that the prefilter of `STRSTARTS`, which only keeps the blocks with
// literals in the range of the prefix, drops no matches (`STRSTARTS` only
// matches an IRI inside of `STR()`).
TEST(RegexExpression, strStartsOnIris) {
  // Enough triples (one per line) that the prefilter can drop blocks.
  std::string kg;
  std::vector<std::string> iris;
  for (size_t i = 0; i < 8; ++i) {
    iris.push_back(absl::StrCat("<http://example.org/", i, ">"));
    absl::StrAppend(&kg, "<s", i, "> <p> ", iris.back(), " .\n");
    absl::StrAppend(&kg, "<t", i, "> <p> \"literal", i, "\" .\n");
  }
  EXPECT_THAT(filterObjects(kg, "STRSTARTS(?o, \"http\")"),
              ::testing::IsEmpty());
  EXPECT_THAT(filterObjects(kg, "STRSTARTS(STR(?o), \"http\")"),
              ::testing::ElementsAreArray(iris));
}

// Test that the values of a datatype and the IRIs that are encoded in the `Id`
// are only excluded from a prefix check on `STR()` if none of them can have a
// string that starts with the prefix.
TEST(RegexExpression, canStringOfDatatypeStartWith) {
  using sparqlExpression::detail::canEncodedIriStartWith;
  using sparqlExpression::detail::canStringOfDatatypeStartWith;
  EXPECT_TRUE(canStringOfDatatypeStartWith(Datatype::Date, "2026-12"));
  EXPECT_TRUE(canStringOfDatatypeStartWith(Datatype::Date, "-0044"));
  EXPECT_TRUE(canStringOfDatatypeStartWith(Datatype::Date, "P1D"));
  EXPECT_FALSE(canStringOfDatatypeStartWith(Datatype::Date, "Albert"));
  EXPECT_FALSE(canStringOfDatatypeStartWith(Datatype::Int, "http://x/"));
  EXPECT_TRUE(canStringOfDatatypeStartWith(Datatype::Int, "12"));
  EXPECT_TRUE(canStringOfDatatypeStartWith(Datatype::EncodedVal, "a"));
  EXPECT_ANY_THROW(canStringOfDatatypeStartWith(Datatype::Int, ""));

  EncodedIriManager manager{{"http://x/entity/Q", "http://y/node/"}};
  // A prefix of the prefix of a pattern, and an extension of it.
  EXPECT_TRUE(canEncodedIriStartWith(manager, "http://x/"));
  EXPECT_TRUE(canEncodedIriStartWith(manager, "http://x/entity/Q"));
  EXPECT_TRUE(canEncodedIriStartWith(manager, "http://x/entity/Q42"));
  EXPECT_TRUE(canEncodedIriStartWith(manager, "http://y/node/1"));
  EXPECT_FALSE(canEncodedIriStartWith(manager, "http://x/entity/P"));
  EXPECT_FALSE(canEncodedIriStartWith(manager, "http://x/entity/statement/"));
  EXPECT_FALSE(canEncodedIriStartWith(manager, "Albert"));
  EXPECT_FALSE(canEncodedIriStartWith(EncodedIriManager{}, "http://x/"));
}

// Test that the ranges of `getEncodedIriPrefixRanges` contain exactly the IRIs
// of a plain prefix pattern that start with the prefix, and all IRIs of
// another pattern if they can start with it.
TEST(RegexExpression, getEncodedIriPrefixRanges) {
  using encodedIri::Part;
  using encodedIri::Pattern;
  using sparqlExpression::detail::getEncodedIriPrefixRanges;
  EncodedIriManager manager{
      {"http://x/entity/Q", "http://y/node/"},
      {Pattern{"http://z/r_", {Part{8, {}, "_"}, Part{8, {}, ""}}}}};
  // Whether an IRI is in one of the ranges for the `prefix`, and whether it is
  // in an exact range.
  auto contains = [&manager](std::string_view prefix, std::string_view iri,
                             bool caseInsensitive = false) {
    Id id = manager.encode(iri).value();
    return ql::ranges::any_of(
        getEncodedIriPrefixRanges(manager, prefix, caseInsensitive),
        [id](const auto& range) { return range.contains(id); });
  };
  auto allExact = [&manager](std::string_view prefix) {
    return ql::ranges::all_of(getEncodedIriPrefixRanges(manager, prefix, false),
                              [](const auto& range) { return range.exact_; });
  };

  // An extension of the prefix of a plain prefix pattern by digits.
  for (std::string_view iri :
       {"<http://x/entity/Q42>", "<http://x/entity/Q420>",
        "<http://x/entity/Q4299999999999>"}) {
    EXPECT_TRUE(contains("http://x/entity/Q42", iri)) << iri;
  }
  for (std::string_view iri :
       {"<http://x/entity/Q4>", "<http://x/entity/Q41>",
        "<http://x/entity/Q43>", "<http://x/entity/Q5>",
        "<http://x/entity/Q142>", "<http://y/node/42>", "<http://z/r_42_1>"}) {
    EXPECT_FALSE(contains("http://x/entity/Q42", iri)) << iri;
  }
  EXPECT_THAT(getEncodedIriPrefixRanges(manager, "http://x/entity/Q42", false),
              ::testing::SizeIs(1));
  EXPECT_TRUE(allExact("http://x/entity/Q42"));
  EXPECT_TRUE(contains("http://x/entity/Q0", "<http://x/entity/Q007>"));
  EXPECT_FALSE(contains("http://x/entity/Q0", "<http://x/entity/Q1>"));

  // A prefix of the prefix of a pattern (or of several patterns).
  EXPECT_TRUE(contains("http://x/entity/Q", "<http://x/entity/Q1>"));
  EXPECT_FALSE(contains("http://x/entity/Q", "<http://y/node/1>"));
  EXPECT_TRUE(contains("http://", "<http://x/entity/Q1>"));
  EXPECT_TRUE(contains("http://", "<http://y/node/1>"));
  EXPECT_TRUE(contains("http://", "<http://z/r_1_2>"));
  EXPECT_TRUE(allExact("http://"));

  // A prefix that no IRI of a plain prefix pattern starts with: no digit
  // after the prefix of the pattern, something after the digits, and more
  // digits than fit into an `Id` (of any layout).
  using ::testing::IsEmpty;
  EXPECT_THAT(getEncodedIriPrefixRanges(manager, "http://x/entity/P", false),
              IsEmpty());
  EXPECT_THAT(getEncodedIriPrefixRanges(manager, "http://x/entity/Qa", false),
              IsEmpty());
  EXPECT_THAT(getEncodedIriPrefixRanges(manager, "http://x/entity/Q4a", false),
              IsEmpty());
  EXPECT_THAT(
      getEncodedIriPrefixRanges(
          manager, "http://x/entity/Q1234567890123456789012345678901234567890",
          false),
      IsEmpty());
  EXPECT_THAT(getEncodedIriPrefixRanges(manager, "Albert", false), IsEmpty());

  // For a pattern that is not a plain prefix, an extension of its prefix by
  // a digit yields all its IRIs, which then have to be checked.
  EXPECT_TRUE(contains("http://z/r_1", "<http://z/r_12_3>"));
  EXPECT_TRUE(contains("http://z/r_1", "<http://z/r_2_3>"));
  EXPECT_FALSE(allExact("http://z/r_1"));
  EXPECT_THAT(getEncodedIriPrefixRanges(manager, "http://z/r_x", false),
              IsEmpty());

  // Without regard to the case, the case variants of the prefix count.
  EXPECT_FALSE(contains("HTTP://X/ENTITY/q42", "<http://x/entity/Q42>"));
  EXPECT_TRUE(contains("HTTP://X/ENTITY/q42", "<http://x/entity/Q42>", true));
  EXPECT_TRUE(contains("HTTP://X/ENTITY/q42", "<http://x/entity/Q421>", true));
  EXPECT_FALSE(contains("HTTP://X/ENTITY/q42", "<http://x/entity/Q43>", true));
  EXPECT_TRUE(contains("HTTP://", "<http://y/node/1>", true));
}
