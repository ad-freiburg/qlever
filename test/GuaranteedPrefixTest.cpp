// Copyright 2027 The QLever Authors, in particular:
//
// 2027 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <memory>
#include <string>
#include <vector>

#include "./util/IndexTestHelpers.h"
#include "engine/sparqlExpressions/GuaranteedPrefix.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "util/VariableToColumnMapTestHelpers.h"

using namespace sparqlExpression;
using ad_utility::source_location;
using sparqlExpression::detail::GuaranteedPrefix;

namespace {
constexpr Id T = Id::makeFromBool(true);
constexpr Id F = Id::makeFromBool(false);
constexpr Id U = Id::makeUndefined();
// The result of the function for a value that is not decided by its `Id`.
constexpr Id E = Id::makeFromInt(42);

// An index with the codepoint order, with literals with and without a
// datatype and IRIs, and a context with a single column `?x`.
struct Context {
  // The config of the index, optionally with `additionalTriples`.
  static ad_utility::testing::TestIndexConfig makeConfig(
      std::string_view additionalTriples = "") {
    ad_utility::testing::TestIndexConfig config{
        absl::StrCat("<s> <p> \"abc\" . <s> <p> \"abx\" . <s> <p> \"xyz\" . "
                     "<s> <p> \"abc\"^^<dt> . <s> <p> \"xyz\"^^<dt> . "
                     "<s> <p> <abc> . <s> <p> <xyz> . ",
                     additionalTriples)};
    config.vocabularyOrder = ad_utility::VocabularyOrder::Codepoint;
    return config;
  }
  explicit Context(ad_utility::testing::TestIndexConfig config = makeConfig())
      : qec_{ad_utility::testing::getQec(std::move(config))} {}
  QueryExecutionContext* qec_;
  std::function<Id(const std::string&)> getId_ =
      ad_utility::testing::makeGetId(qec_->getIndex());
  Id abc_ = getId_("\"abc\"");
  Id abx_ = getId_("\"abx\"");
  Id xyz_ = getId_("\"xyz\"");
  Id abcWithDatatype_ = getId_("\"abc\"^^<dt>");
  Id xyzWithDatatype_ = getId_("\"xyz\"^^<dt>");
  Id abcIri_ = getId_("<abc>");
  Id xyzIri_ = getId_("<xyz>");
  VariableToColumnMap varToColMap_ = [this]() {
    VariableToColumnMap map{qec_->getAllocator()};
    map[Variable{"?x"}] = makeAlwaysDefinedColumn(0);
    return map;
  }();
  LocalVocab localVocab_{ad_utility::testing::makeAllocator()};
  IdTable table_{1, qec_->getAllocator()};

  // Evaluate the `prefix` on the `ids` as values of `?x`, where every value
  // that is not decided by its `Id` yields `E`.
  std::optional<ExpressionResult> evaluateOrNullopt(
      const GuaranteedPrefix& prefix, const std::vector<Id>& ids, bool isSorted,
      bool functionIsExactlyThePrefixCheck) {
    table_.clear();
    for (Id id : ids) {
      table_.push_back({id});
    }
    EvaluationContext context{
        *qec_,
        varToColMap_,
        table_.asStaticView<0>(),
        qec_->getAllocator(),
        localVocab_,
        std::make_shared<ad_utility::CancellationHandle<>>()};
    if (isSorted) {
      context._columnsByWhichResultIsSorted = {0};
    }
    VariableExpression expression{Variable{"?x"}};
    return prefix.evaluateOrNullopt(
        expression, &context, [](Id) { return E; },
        functionIsExactlyThePrefixCheck);
  }

  // The same, for a `prefix` that has a result.
  ExpressionResult evaluate(const GuaranteedPrefix& prefix,
                            const std::vector<Id>& ids, bool isSorted,
                            bool functionIsExactlyThePrefixCheck) {
    auto result = evaluateOrNullopt(prefix, ids, isSorted,
                                    functionIsExactlyThePrefixCheck);
    AD_CORRECTNESS_CHECK(result.has_value());
    return std::move(result.value());
  }
};

// Return the `GuaranteedPrefix` for `?x` or `STR(?x)`, by default for the
// prefix "ab" with regard to the case.
GuaranteedPrefix makePrefix(bool childIsStr, bool irisCanMatchWithoutStr,
                            bool literalsWithDatatypeCanMatchWithoutStr,
                            bool caseInsensitive = false,
                            std::string prefixString = "ab") {
  SparqlExpression::Ptr child =
      std::make_unique<VariableExpression>(Variable{"?x"});
  if (childIsStr) {
    child = makeStrExpression(std::move(child));
  }
  auto prefix = GuaranteedPrefix::fromChildOrNullopt(
      *child, std::move(prefixString), irisCanMatchWithoutStr,
      literalsWithDatatypeCanMatchWithoutStr, caseInsensitive);
  AD_CORRECTNESS_CHECK(prefix.has_value());
  return std::move(prefix.value());
}

auto isVector = [](const std::vector<Id>& expected) {
  return ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
      ::testing::ElementsAreArray(expected));
};
}  // namespace

// Test the accessors, and that there is no `GuaranteedPrefix` for an empty
// prefix or for a child that is not a variable.
TEST(GuaranteedPrefix, fromChildOrNullopt) {
  auto prefix = makePrefix(true, false, false);
  EXPECT_EQ(prefix.variable(), Variable{"?x"});
  EXPECT_EQ(prefix.prefix(), "ab");
  EXPECT_TRUE(prefix.childIsStrExpression());
  EXPECT_FALSE(makePrefix(false, true, true).childIsStrExpression());

  VariableExpression variable{Variable{"?x"}};
  EXPECT_FALSE(
      GuaranteedPrefix::fromChildOrNullopt(variable, "", true, true, false)
          .has_value());
  IdExpression constant{T};
  EXPECT_FALSE(
      GuaranteedPrefix::fromChildOrNullopt(constant, "ab", true, true, false)
          .has_value());
}

// Test that a vocabulary entry outside of the ranges of the prefix is only
// rejected via its `Id` if the function can be true for an entry of its kind
// (otherwise the function is UNDEF for it, which is left to the function).
TEST(GuaranteedPrefix, rejectsOnlyKindsThatCanMatch) {
  Context c;
  std::vector<Id> ids{
      c.abc_,    c.xyz_,    c.abcWithDatatype_, c.xyzWithDatatype_,
      c.abcIri_, c.xyzIri_, Id::makeFromInt(1)};
  EXPECT_THAT(c.evaluate(makePrefix(false, false, false), ids, false, false),
              isVector({E, F, E, E, E, E, E}));
  EXPECT_THAT(c.evaluate(makePrefix(false, false, true), ids, false, false),
              isVector({E, F, E, F, E, E, E}));
  EXPECT_THAT(c.evaluate(makePrefix(false, true, false), ids, false, false),
              isVector({E, F, E, E, E, F, E}));
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false), ids, false, false),
              isVector({E, F, E, F, E, F, E}));
}

// Test that a function that is exactly the prefix check is decided for each
// vocabulary entry by its `Id` alone, row by row if the input is not sorted,
// empty, or does not only consist of vocabulary entries.
TEST(GuaranteedPrefix, exactRanges) {
  Context c;
  std::vector<Id> ids{
      c.abc_,    c.xyz_,    c.abcWithDatatype_, c.xyzWithDatatype_,
      c.abcIri_, c.xyzIri_, Id::makeFromInt(1)};
  EXPECT_THAT(c.evaluate(makePrefix(false, false, false), ids, false, true),
              isVector({T, F, U, U, U, U, E}));
  // Inside of `STR()`, an integer is known not to start with "ab".
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false), ids, false, true),
              isVector({T, F, T, F, T, F, F}));

  // The integer is the first value of the sorted input.
  ql::ranges::sort(ids);
  ASSERT_EQ(ids.front(), Id::makeFromInt(1));
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false), ids, true, true),
              isVector({F, T, F, T, F, T, F}));
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false), {}, true, true),
              isVector({}));

  // Only vocabulary entries, sorted.
  ids = {c.abc_,    c.abx_,   c.xyz_, c.abcWithDatatype_, c.xyzWithDatatype_,
         c.abcIri_, c.xyzIri_};
  ASSERT_TRUE(ql::ranges::is_sorted(ids));
  using ad_utility::SetOfIntervals;
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false), ids, true, true),
              ::testing::VariantWith<SetOfIntervals>(
                  SetOfIntervals{{{0, 2}, {3, 4}, {5, 6}}, 7}));
  // Without `STR()`, the function is UNDEF for the literals with a datatype,
  // so only an input of literals without a datatype yields intervals.
  EXPECT_THAT(c.evaluate(makePrefix(false, false, false), ids, true, true),
              isVector({T, T, F, U, U, U, U}));
  ids = {c.abc_, c.abx_, c.xyz_};
  EXPECT_THAT(
      c.evaluate(makePrefix(false, false, false), ids, true, true),
      ::testing::VariantWith<SetOfIntervals>(SetOfIntervals{{{0, 2}}, 3}));
}

// Test that there is no result for a variable that is not bound in the input.
TEST(GuaranteedPrefix, unboundVariable) {
  Context c;
  VariableExpression child{Variable{"?y"}};
  auto prefix =
      GuaranteedPrefix::fromChildOrNullopt(child, "ab", true, true, false);
  ASSERT_TRUE(prefix.has_value());
  for (bool isExactlyThePrefixCheck : {false, true}) {
    EXPECT_FALSE(c.evaluateOrNullopt(prefix.value(), {c.abc_}, false,
                                     isExactlyThePrefixCheck)
                     .has_value());
  }
}

// Test that a vocabulary entry that is neither a literal nor an IRI (like the
// special predicate for a language tag) is left to the function.
TEST(GuaranteedPrefix, entriesThatAreNeitherLiteralNorIri) {
  Context c{Context::makeConfig("<s> <p> \"abc\"@en .")};
  VocabIndex index;
  ASSERT_TRUE(c.qec_->getIndex().getVocab().getId("@en@<p>", &index));
  Id languageTaggedPredicate = Id::makeFromVocabIndex(index);
  std::vector<Id> ids{c.abc_, c.xyz_, languageTaggedPredicate};
  ASSERT_TRUE(ql::ranges::is_sorted(ids));
  EXPECT_THAT(c.evaluate(makePrefix(false, true, false), ids, false, false),
              isVector({E, F, E}));
  for (bool isSorted : {false, true}) {
    EXPECT_THAT(c.evaluate(makePrefix(true, false, false), ids, isSorted, true),
                isVector({T, F, E}));
  }
}

// Test that without regard to the case, a vocabulary entry is only rejected
// via its `Id` if it starts with no case variant of the prefix, also for a
// function that is exactly the prefix check.
TEST(GuaranteedPrefix, caseInsensitive) {
  Context c{Context::makeConfig("<s> <p> \"Abd\"^^<dt> . <s> <p> <ABe> .")};
  std::vector<Id> ids{c.abc_,
                      c.xyz_,
                      c.getId_("\"Abd\"^^<dt>"),
                      c.xyzWithDatatype_,
                      c.getId_("<ABe>"),
                      c.xyzIri_};
  for (bool isExactlyThePrefixCheck : {false, true}) {
    EXPECT_THAT(c.evaluate(makePrefix(true, false, false, true), ids, false,
                           isExactlyThePrefixCheck),
                isVector({E, F, E, F, E, F}));
  }
}

// Test that with the legacy order, the ranges of a prefix only contain
// candidates, also for a function that is exactly the prefix check, and that
// there is no result if the ranges do not restrict the literals.
TEST(GuaranteedPrefix, legacyOrder) {
  auto config = Context::makeConfig();
  config.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
  Context c{std::move(config)};
  std::vector<Id> ids{c.abc_, c.xyz_};
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false), ids, false, true),
              isVector({E, F}));
  // U+0345 is a case variant of the iota "\xce\xb9" outside of its range (see
  // `getLongestPrefixWithCaseInvariantSortKey`).
  EXPECT_FALSE(
      c.evaluateOrNullopt(makePrefix(true, false, false, true, "\xce\xb9"), ids,
                          false, false)
          .has_value());
}

// Test that an IRI that is encoded in the `Id` and lies in a range of the
// prefix that is not exact is left to the function.
TEST(GuaranteedPrefix, encodedIrisInRangeThatIsNotExact) {
  using encodedIri::Part;
  using encodedIri::Pattern;
  auto config = Context::makeConfig();
  config.encodedIriPatterns = {
      Pattern{"http://z/r_", {Part{8, {}, "_"}, Part{8, {}, ""}}}};
  Context c{std::move(config)};
  const auto& manager = c.qec_->getIndex().encodedIriManager();
  std::vector<Id> ids{manager.encode("<http://z/r_12_3>").value(),
                      manager.encode("<http://z/r_2_3>").value(), c.abcIri_};
  EXPECT_THAT(c.evaluate(makePrefix(true, false, false, false, "http://z/r_1"),
                         ids, false, true),
              isVector({E, E, F}));
}
