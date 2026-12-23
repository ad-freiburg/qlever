//  Copyright 2021, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include <limits>
#include <string>

#include "./SparqlExpressionTestHelpers.h"
#include "./util/AllocatorTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "./util/VariableToColumnMapTestHelpers.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/RelationalExpressions.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "index/Index.h"
#include "util/LocalVocabEntryTestHelpers.h"

using namespace sparqlExpression;
using namespace ad_utility::testing;
using ad_utility::source_location;
using namespace std::literals;
using enum valueIdComparators::Comparison;
using valueIdComparators::Comparison;

// First some internal helper functions and constants.
namespace {

// Convenient access to constants for "infinity" and "not a number". The
// spelling `NaN` was chosen because `nan` conflicts with the standard library.
const auto inf = std::numeric_limits<double>::infinity();
const auto NaN = std::numeric_limits<double>::quiet_NaN();

// Create and return a `RelationalExpression` with the given Comparison and the
// given operands `leftValue` and `rightValue`.
CPP_template(Comparison comp, typename L, typename R)(
    requires SingleExpressionResult<L> && SingleExpressionResult<R>)
auto makeExpression(L leftValue, R rightValue) {
  auto leftChild = std::make_unique<SingleUseExpression>(std::move(leftValue));
  auto rightChild =
      std::make_unique<SingleUseExpression>(std::move(rightValue));

  return relational::RelationalExpression<comp>(
      {std::move(leftChild), std::move(rightChild)});
}

CPP_template(typename L, typename... R)(
    requires SingleExpressionResult<L> && (SingleExpressionResult<R> && ...))
auto makeInExpression(L leftValue, R... rightValues) {
  auto leftChild = std::make_unique<SingleUseExpression>(std::move(leftValue));
  std::vector<SparqlExpression::Ptr> rightChildren;
  (..., (rightChildren.push_back(
            std::make_unique<SingleUseExpression>(std::move(rightValues)))));
  return relational::InExpression{std::move(leftChild),
                                  std::move(rightChildren)};
}

// Evaluate the given `expression` on a `TestContext` (see above).
auto evaluateOnTestContext = [](const SparqlExpression& expression) {
  TestContext context{};
  return expression.evaluate(&context.context);
};

// If `input` has a `.clone` member function, return the result of that
// function. Otherwise, return a copy of `input` (via the copy constructor).
// Used to generically create copies for `VectorWithMemoryLimit` (clone()
// method, but no copy constructor) and the other `SingleExpressionResult`s
// (which have a copy constructor, but no `.clone()` method. The name `makeCopy`
// was chosen because `clone` conflicts with the standard library.
auto makeCopy = [](const auto& input) {
  if constexpr (requires { input.clone(); }) {
    return input.clone();
  } else {
    return input;
  }
};

template <typename T>
VectorWithMemoryLimit<ValueId> makeValueIdVector(
    const VectorWithMemoryLimit<T>& vec);

// Convert `t` into a `ValueId`. `T` must be `double`, `int64_t`, or a
// `VectorWithMemoryLimit` of any of those types.
auto liftToValueId = [](const auto& t) {
  using T = std::decay_t<decltype(t)>;
  if constexpr (SingleExpressionResult<T>) {
    if constexpr (ad_utility::isInstantiation<T, VectorWithMemoryLimit>) {
      return t.clone();
    } else {
      return t;
    }
  } else if constexpr (std::is_same_v<T, double>) {
    return DoubleId(t);
  } else if constexpr (std::is_integral_v<T>) {
    return IntId(t);
  } else if constexpr (std::is_same_v<T, Id>) {
    return t;
  } else if constexpr (std::is_same_v<T, VectorWithMemoryLimit<Id>>) {
    return t.clone();
  } else if constexpr (ad_utility::isInstantiation<T, VectorWithMemoryLimit>) {
    return makeValueIdVector(t);
  } else {
    static_assert(ad_utility::alwaysFalse<T>);
  }
};

// Convert a vector of doubles into a vector of `ValueId`s that stores the
// values of the original vector.
template <typename T>
VectorWithMemoryLimit<ValueId> makeValueIdVector(
    const VectorWithMemoryLimit<T>& vec) {
  return vec | ql::views::transform(liftToValueId) |
         ::ranges::to<VectorWithMemoryLimit>(makeAllocator());
}

auto expectTrue = [](const ExpressionResult& result,
                     source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  auto id = std::get<Id>(result);
  EXPECT_EQ(id.getDatatype(), Datatype::Bool);
  EXPECT_TRUE(id.getBool());
};

auto expectFalse = [](const ExpressionResult& result,
                      source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  auto id = std::get<Id>(result);
  EXPECT_EQ(id.getDatatype(), Datatype::Bool);
  EXPECT_FALSE(id.getBool());
};

// Assert that the given `expression`, when evaluated on the `TestContext` (see
// above), has a single boolean result that is true.
auto expectTrueBoolean = [](const SparqlExpression& expression,
                            source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l, "expectTrueBoolean was called here");
  auto result = evaluateOnTestContext(expression);
  auto id = std::get<Id>(result);
  EXPECT_EQ(id.getDatatype(), Datatype::Bool);
  EXPECT_TRUE(id.getBool());
};

// Similar to `expectTrueBoolean`, but assert that the boolean is `false`.
auto expectFalseBoolean = [](const SparqlExpression& expression,
                             source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l, "expectFalseBoolean was called here");
  auto result = evaluateOnTestContext(expression);
  auto id = std::get<Id>(result);
  EXPECT_EQ(id.getDatatype(), Datatype::Bool);
  EXPECT_FALSE(id.getBool());
};

auto expectUndefined = [](const SparqlExpression& expression,
                          source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l, "expectUndefined was called here");
  auto result = evaluateOnTestContext(expression);
  if (std::holds_alternative<Id>(result)) {
    auto id = std::get<Id>(result);
    EXPECT_EQ(id, Id::makeUndefined());
  } else {
    AD_CORRECTNESS_CHECK(
        (std::holds_alternative<VectorWithMemoryLimit<Id>>(result)));
    const auto& vec = std::get<VectorWithMemoryLimit<Id>>(result);
    EXPECT_TRUE(ql::ranges::all_of(
        vec, [](Id id) { return id == Id::makeUndefined(); }));
  }
};

// Run tests for all the different comparisons on constants of type `T` and `U`
// (e.g. numeric or string constants). In the first pair `lessThanPair` the
// first entry must be less than the second. In `greaterThanPair` the first
// entry has to be greater than the second. In `equalPair`, the two entries have
// to be equalPair.
template <typename T, typename U>
auto testLessThanGreaterThanEqualHelper(
    std::pair<T, U> lessThanPair, std::pair<T, U> greaterThanPair,
    std::pair<T, U> equalPair, source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(
      l, "testLessThanGreaterThanEqualHelper was called here");
  auto True = expectTrueBoolean;
  auto False = expectFalseBoolean;

  True(makeExpression<LT>(lessThanPair.first, lessThanPair.second));
  True(makeExpression<LE>(lessThanPair.first, lessThanPair.second));
  False(makeExpression<EQ>(lessThanPair.first, lessThanPair.second));
  True(makeExpression<NE>(lessThanPair.first, lessThanPair.second));
  False(makeExpression<GE>(lessThanPair.first, lessThanPair.second));
  False(makeExpression<GT>(lessThanPair.first, lessThanPair.second));

  False(makeExpression<LT>(greaterThanPair.first, greaterThanPair.second));
  False(makeExpression<LE>(greaterThanPair.first, greaterThanPair.second));
  False(makeExpression<EQ>(greaterThanPair.first, greaterThanPair.second));
  True(makeExpression<NE>(greaterThanPair.first, greaterThanPair.second));
  True(makeExpression<GE>(greaterThanPair.first, greaterThanPair.second));
  True(makeExpression<GT>(greaterThanPair.first, greaterThanPair.second));

  False(makeExpression<LT>(equalPair.first, equalPair.second));
  True(makeExpression<LE>(equalPair.first, equalPair.second));
  True(makeExpression<EQ>(equalPair.first, equalPair.second));
  False(makeExpression<NE>(equalPair.first, equalPair.second));
  True(makeExpression<GE>(equalPair.first, equalPair.second));
  False(makeExpression<GT>(equalPair.first, equalPair.second));
}

// Call `testLessThanGreaterThanEqualThan` for the given values and also for the
// following variants: The first element from each pair is converted to a
// `ValueId` before the call; the second element  is ...; both elements are ...
// Requires that both `leftValue` and `rightValue` are numeric constants.
template <typename L, typename R>
void testLessThanGreaterThanEqual(std::pair<L, R> lessThanPair,
                                  std::pair<L, R> greaterThanPair,
                                  std::pair<L, R> equalPair,
                                  source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace =
      generateLocationTrace(l, "testLessThanGreaterThanEqual was called here");

  // Helper functions to lift both of the
  // elements of a pair to a valueId.
  auto liftBoth = [](const auto& p) {
    return std::pair{liftToValueId(p.first), liftToValueId(p.second)};
  };

  testLessThanGreaterThanEqualHelper(
      liftBoth(lessThanPair), liftBoth(greaterThanPair), liftBoth(equalPair));
}

// Test that all comparisons between `leftValue` and `rightValue` result in a
// single boolean that is false. The only exception is the `not equal`
// comparison, for which true is expected.
template <typename LeftValueIn, typename RightValueIn>
void testNotEqualHelper(LeftValueIn leftValueIn, RightValueIn rightValueIn,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto leftValue = liftToValueId(leftValueIn);
  auto rightValue = liftToValueId(rightValueIn);
  auto trace = generateLocationTrace(l, "testNotEqualHelper was called here");
  auto True = expectTrueBoolean;
  auto False = expectFalseBoolean;

  False(makeExpression<LT>(makeCopy(leftValue), makeCopy(rightValue)));
  False(makeExpression<LE>(makeCopy(leftValue), makeCopy(rightValue)));
  False(makeExpression<EQ>(makeCopy(leftValue), makeCopy(rightValue)));
  True(makeExpression<NE>(makeCopy(leftValue), makeCopy(rightValue)));
  False(makeExpression<GT>(makeCopy(leftValue), makeCopy(rightValue)));
  False(makeExpression<GE>(makeCopy(leftValue), makeCopy(rightValue)));

  False(makeExpression<LT>(makeCopy(rightValue), makeCopy(leftValue)));
  False(makeExpression<LE>(makeCopy(rightValue), makeCopy(leftValue)));
  False(makeExpression<EQ>(makeCopy(rightValue), makeCopy(leftValue)));
  True(makeExpression<NE>(makeCopy(rightValue), makeCopy(leftValue)));
  False(makeExpression<GT>(makeCopy(rightValue), makeCopy(leftValue)));
  False(makeExpression<GE>(makeCopy(rightValue), makeCopy(leftValue)));
}

template <typename LeftValueIn, typename RightValueIn>
void testUndefHelper(LeftValueIn leftValueIn, RightValueIn rightValueIn,
                     source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto leftValue = liftToValueId(leftValueIn);
  auto rightValue = liftToValueId(rightValueIn);
  auto trace = generateLocationTrace(l, "testUndefHelper was called here");
  auto undef = expectUndefined;

  undef(makeExpression<LT>(makeCopy(leftValue), makeCopy(rightValue)));
  undef(makeExpression<LE>(makeCopy(leftValue), makeCopy(rightValue)));
  undef(makeExpression<EQ>(makeCopy(leftValue), makeCopy(rightValue)));
  undef(makeExpression<NE>(makeCopy(leftValue), makeCopy(rightValue)));
  undef(makeExpression<GT>(makeCopy(leftValue), makeCopy(rightValue)));
  undef(makeExpression<GE>(makeCopy(leftValue), makeCopy(rightValue)));

  undef(makeExpression<LT>(makeCopy(rightValue), makeCopy(leftValue)));
  undef(makeExpression<LE>(makeCopy(rightValue), makeCopy(leftValue)));
  undef(makeExpression<EQ>(makeCopy(rightValue), makeCopy(leftValue)));
  undef(makeExpression<NE>(makeCopy(rightValue), makeCopy(leftValue)));
  undef(makeExpression<GT>(makeCopy(rightValue), makeCopy(leftValue)));
  undef(makeExpression<GE>(makeCopy(rightValue), makeCopy(leftValue)));
}

// Call `testNotEqualHelper` for `leftValue` and `rightValue` and for the
// following combinations: `leftValue` is converted to a ValueID before the
// call. `rightValue` "" both values "" Requires that both `leftValue` and
// `rightValue` are numeric constants.
template <typename LeftValue, typename RightValue>
void testNotEqual(LeftValue leftValue, RightValue rightValue,
                  source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l, "testNotEqual was called here");
  testNotEqualHelper(liftToValueId(leftValue), liftToValueId(rightValue));
}

}  // namespace

TEST(RelationalExpression, IntAndDouble) {
  testLessThanGreaterThanEqual<int64_t, double>({3, 3.3}, {4, -inf},
                                                {-12, -12.0});
  testNotEqual(int64_t{3}, NaN);
}

TEST(RelationalExpression, DoubleAndInt) {
  testLessThanGreaterThanEqual<double, int64_t>({3.1, 4}, {4.2, -3},
                                                {-12.0, -12});
  testNotEqual(NaN, int64_t{42});
}

TEST(RelationalExpression, IntAndInt) {
  testLessThanGreaterThanEqual<int64_t, int64_t>({-3, 3}, {4, 3}, {-12, -12});
}

TEST(RelationalExpression, DoubleAndDouble) {
  testLessThanGreaterThanEqual<double, double>({-3.1, -3.0}, {4.2, 4.1},
                                               {-12.83, -12.83});
  testNotEqual(NaN, NaN);
  testNotEqual(12.0, NaN);
  testNotEqual(NaN, -1.23e12);
}

TEST(RelationalExpression, StringAndString) {
  auto* qec = getQec();
  auto lve = [qec](std::string_view literal) {
    return LocalVocabEntry{tripleComponentLiteral(literal),
                           qec->getLocalVocabContext()};
  };
  testLessThanGreaterThanEqualHelper<IdOrLocalVocabEntry, IdOrLocalVocabEntry>(
      {lve("alpha"), lve("beta")}, {lve("sigma"), lve("delta")},
      {lve("epsilon"), lve("epsilon")});
  // TODO<joka921> These tests only work, when we actually use unicode
  // comparisons for the string based expressions.
  // TODO<joka921> Add an example for strings that are bytewise different but
  // equal on the unicode level (e.g.`ä` vs `a + dots`.
  // testLessThanGreaterThanEqualHelper<IdOrLocalVocabEntry,
  // IdOrLocalVocabEntry>({"Alpha", "beta"},
  // {"beta", "äpfel"}, {"xxx", "xxx"});
}

// Test that an `IdOrLocalVocabEntry` that holds an `Id` is compared like that
// `Id`, also with an `Id` on the other side (which goes through `idGenerator`).
TEST(RelationalExpression, IdOrLocalVocabEntryHoldingId) {
  auto i = [](int64_t x) { return IdOrLocalVocabEntry{Id::makeFromInt(x)}; };
  auto id = [](int64_t x) { return Id::makeFromInt(x); };
  testLessThanGreaterThanEqualHelper<IdOrLocalVocabEntry, IdOrLocalVocabEntry>(
      {i(1), i(2)}, {i(3), i(-1)}, {i(4), i(4)});
  testLessThanGreaterThanEqualHelper<Id, IdOrLocalVocabEntry>(
      {id(1), i(2)}, {id(3), i(-1)}, {id(4), i(4)});
  testLessThanGreaterThanEqualHelper<IdOrLocalVocabEntry, Id>(
      {i(1), id(2)}, {i(3), id(-1)}, {i(4), id(4)});
}

TEST(RelationalExpression, NumericAndStringAreNeverEqual) {
  auto* qec = getQec();
  auto lve = [qec](std::string_view literal) {
    return LocalVocabEntry{tripleComponentLiteral(literal),
                           qec->getLocalVocabContext()};
  };
  auto stringVec = VectorWithMemoryLimit<IdOrLocalVocabEntry>(
      {lve("hallo"), lve("by"), lve("")}, makeAllocator());
  auto intVec =
      VectorWithMemoryLimit<int64_t>({-12365, 0, 12}, makeAllocator());
  auto doubleVec =
      VectorWithMemoryLimit<double>({-12.365, 0, 12.1e5}, makeAllocator());
  testUndefHelper(int64_t{3}, IdOrLocalVocabEntry{lve("hallo")});
  testUndefHelper(int64_t{3}, IdOrLocalVocabEntry{lve("3")});
  testUndefHelper(-12.0, IdOrLocalVocabEntry{lve("hallo")});
  testUndefHelper(-12.0, IdOrLocalVocabEntry{lve("-12.0")});
  testUndefHelper(intVec.clone(), IdOrLocalVocabEntry{lve("someString")});
  testUndefHelper(doubleVec.clone(), IdOrLocalVocabEntry{lve("someString")});
  testUndefHelper(int64_t{3}, stringVec.clone());
  testUndefHelper(intVec.clone(), stringVec.clone());
  testUndefHelper(doubleVec.clone(), stringVec.clone());
}

namespace {
template <typename T, typename U>
struct ExpressionEvaluator {
  T& leftValue;
  U& rightValue;
  sparqlExpression::EvaluationContext* context;

  template <auto comp>
  auto operator()() const {
    auto expression =
        makeExpression<comp>(makeCopy(leftValue), makeCopy(rightValue));
    auto resultAsVariant = expression.evaluate(context);
    auto expressionInverted =
        makeExpression<comp>(makeCopy(rightValue), makeCopy(leftValue));
    auto resultAsVariantInverted = expressionInverted.evaluate(context);
    auto& result = std::get<VectorWithMemoryLimit<Id>>(resultAsVariant);
    auto& resultInverted =
        std::get<VectorWithMemoryLimit<Id>>(resultAsVariantInverted);
    return std::pair{std::move(result), std::move(resultInverted)};
  }
};
}  // namespace

// At least one of `leftValue`, `rightValue` must be a vector, the other one may
// be a constant or also a vector. The vectors must have 9 elements each. When
// comparing the `leftValue` and `rightValue` elementwise, the following has to
// hold: For i in [0, 2] : rightValue[i] < leftValue[i]; For i in [3, 5] :
// rightValue[i] > leftValue[i]; For i in [6, 8] : rightValue[i] = leftValue[i];
template <typename T, typename U>
void testLessThanGreaterThanEqualMultipleValuesHelper(
    T leftValue, U rightValue, source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(
      l, "testLessThanGreaterThanEqualMultipleValuesHelper was called here");

  TestContext testContext;
  sparqlExpression::EvaluationContext* context = &testContext.context;
  AD_CONTRACT_CHECK(rightValue.size() == 9);
  context->_beginIndex = 0;
  context->_endIndex = 9;

  ExpressionEvaluator<T, U> m{leftValue, rightValue, context};
  auto [resultLT, invertedLT] = m.template operator()<LT>();
  auto [resultLE, invertedLE] = m.template operator()<LE>();
  auto [resultEQ, invertedEQ] = m.template operator()<EQ>();
  auto [resultNE, invertedNE] = m.template operator()<NE>();
  auto [resultGE, invertedGE] = m.template operator()<GE>();
  auto [resultGT, invertedGT] = m.template operator()<GT>();

  EXPECT_EQ(resultLT.size(), 9);
  EXPECT_EQ(resultLE.size(), 9);
  EXPECT_EQ(resultEQ.size(), 9);
  EXPECT_EQ(resultNE.size(), 9);
  EXPECT_EQ(resultGE.size(), 9);
  EXPECT_EQ(resultGT.size(), 9);
  for (size_t i = 0; i < 3; ++i) {
    expectFalse(resultLT[i]);
    expectFalse(resultLE[i]);
    expectFalse(resultEQ[i]);
    expectTrue(resultNE[i]);
    expectTrue(resultGE[i]);
    expectTrue(resultGT[i]);

    expectTrue(invertedLT[i]);
    expectTrue(invertedLE[i]);
    expectFalse(invertedEQ[i]);
    expectTrue(invertedNE[i]);
    expectFalse(invertedGE[i]);
    expectFalse(invertedGT[i]);
  }
  for (size_t i = 3; i < 6; ++i) {
    expectTrue(resultLT[i]);
    expectTrue(resultLE[i]);
    expectFalse(resultEQ[i]);
    expectTrue(resultNE[i]);
    expectFalse(resultGE[i]);
    expectFalse(resultGT[i]);

    expectFalse(invertedLT[i]);
    expectFalse(invertedLE[i]);
    expectFalse(invertedEQ[i]);
    expectTrue(invertedNE[i]);
    expectTrue(invertedGE[i]);
    expectTrue(invertedGT[i]);
  }
  for (size_t i = 6; i < 9; ++i) {
    expectFalse(resultLT[i]);
    expectTrue(resultLE[i]);
    expectTrue(resultEQ[i]);
    expectFalse(resultNE[i]);
    expectTrue(resultGE[i]);
    expectFalse(resultGT[i]);

    expectFalse(invertedLT[i]);
    expectTrue(invertedLE[i]);
    expectTrue(invertedEQ[i]);
    expectFalse(invertedNE[i]);
    expectTrue(invertedGE[i]);
    expectFalse(invertedGT[i]);
  }
}

// Call `testLessThanGreaterThanEqualMultipleValuesHelper` with the given
// arguments as well as for the for all of the following cases: `leftValue` is
// converted to a ValueID before the call. `rightValue` "" both values ""
// Requires that both `leftValue` and `rightValue` are either numeric constants
// or numeric vectors, and that at least one of them is a vector.
template <typename T1, typename T2>
void testLessThanGreaterThanEqualMultipleValues(
    T1 leftValue, T2 rightValue, source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(
      l, "testLessThanGreaterThanEqualMultipleValues was called here");

  /*
  testLessThanGreaterThanEqualMultipleValuesHelper(makeCopy(leftValue),
                                                   makeCopy(rightValue));
  testLessThanGreaterThanEqualMultipleValuesHelper(liftToValueId(leftValue),
                                                   makeCopy(rightValue));
  testLessThanGreaterThanEqualMultipleValuesHelper(makeCopy(leftValue),
                                                   liftToValueId(rightValue));
                                                   */
  testLessThanGreaterThanEqualMultipleValuesHelper(liftToValueId(leftValue),
                                                   liftToValueId(rightValue));
}

// At least one of `T` `U` must be a vector type. The vectors must all have 5
// elements. The corresponding pairs of values must all fulfill the "not equal"
// relation, but none of the other relations (less, less equal, equal  , greater
// equal, greater) must be true.
template <typename T, typename U>
auto testNotComparableHelper(T leftValue, U rightValue,
                             source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(
      l, "testLessThanGreaterThanEqualMultipleValuesHelper was called here");
  ad_utility::AllocatorWithLimit<Id> alloc{makeAllocator()};
  auto map = makeVariableToColumnMap();
  LocalVocab localVocab{ad_utility::testing::makeAllocator()};
  IdTable table{alloc};
  sparqlExpression::EvaluationContext context{
      *TestContext{}.qec,
      map,
      table.asStaticView<0>(),
      alloc,
      localVocab,
      std::make_shared<ad_utility::CancellationHandle<>>()};
  AD_CONTRACT_CHECK(rightValue.size() == 5);
  context._beginIndex = 0;
  context._endIndex = 5;

  ExpressionEvaluator<T, U> m{leftValue, rightValue, &context};
  auto [resultLT, invertedLT] = m.template operator()<LT>();
  auto [resultLE, invertedLE] = m.template operator()<LE>();
  auto [resultEQ, invertedEQ] = m.template operator()<EQ>();
  auto [resultNE, invertedNE] = m.template operator()<NE>();
  auto [resultGE, invertedGE] = m.template operator()<GE>();
  auto [resultGT, invertedGT] = m.template operator()<GT>();

  EXPECT_EQ(resultLT.size(), 5);
  EXPECT_EQ(resultLE.size(), 5);
  EXPECT_EQ(resultEQ.size(), 5);
  EXPECT_EQ(resultNE.size(), 5);
  EXPECT_EQ(resultGE.size(), 5);
  EXPECT_EQ(resultGT.size(), 5);
  for (size_t i = 0; i < 5; ++i) {
    expectFalse(resultLT[i]);
    expectFalse(resultLE[i]);
    expectFalse(resultEQ[i]);
    expectTrue(resultNE[i]);
    expectFalse(resultGE[i]);
    expectFalse(resultGT[i]);
    expectFalse(invertedLT[i]);
    expectFalse(invertedLE[i]);
    expectFalse(invertedEQ[i]);
    expectTrue(invertedNE[i]);
    expectFalse(invertedGE[i]);
    expectFalse(invertedGT[i]);
  }
}

// Similar to the other `...WithAndWithoutValueIds` functions (see above), but
// for the `testNotComparableHelper` function.
template <typename T, typename U>
auto testNotComparable(T leftValue, U rightValue,
                       source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l, "testNotComparable was called here");
  /*
  testNotComparableHelper(makeCopy(leftValue), makeCopy(rightValue));
  testNotComparableHelper(liftToValueId(leftValue), makeCopy(rightValue));
   */
  testNotComparableHelper(liftToValueId(leftValue), liftToValueId(rightValue));
}

TEST(RelationalExpression, NumericConstantAndNumericVector) {
  VectorWithMemoryLimit<double> doubles{
      {-24.3, 0.0, 3.0, 12.8, 1235e12, 523.13, 3.8, 3.8, 3.8}, makeAllocator()};
  testLessThanGreaterThanEqualMultipleValues(3.8, doubles.clone());

  VectorWithMemoryLimit<int64_t> ints{{-523, -15, -3, -1, 0, 12305, -2, -2, -2},
                                      makeAllocator()};
  testLessThanGreaterThanEqualMultipleValues(-2.0, ints.clone());
  testLessThanGreaterThanEqualMultipleValues(int64_t{-2}, ints.clone());

  // Test cases for comparison with NaN
  VectorWithMemoryLimit<double> nonNans{{1.0, 2.0, -inf, inf, 12e6},
                                        makeAllocator()};
  VectorWithMemoryLimit<double> Nans{{NaN, NaN, NaN, NaN, NaN},
                                     makeAllocator()};
  VectorWithMemoryLimit<int64_t> fiveInts{{-1, 0, 1, 2, 3}, makeAllocator()};

  testNotComparable(NaN, nonNans.clone());
  testNotComparable(NaN, fiveInts.clone());
  testNotComparable(3.2, Nans.clone());
  testNotComparable(NaN, Nans.clone());
}

TEST(RelationalExpression, StringConstantsAndStringVector) {
  auto* qec = getQec();
  auto lve = [qec](std::string_view literal) {
    return LocalVocabEntry{tripleComponentLiteral(literal),
                           qec->getLocalVocabContext()};
  };
  VectorWithMemoryLimit<IdOrLocalVocabEntry> vec(
      {lve("alpha"), lve("alpaka"), lve("bertram"), lve("sigma"), lve("zeta"),
       lve("kaulquappe"), lve("caesar"), lve("caesar"), lve("caesar")},
      makeAllocator());
  testLessThanGreaterThanEqualMultipleValuesHelper(
      IdOrLocalVocabEntry{lve("caesar")}, vec.clone());

  // TODO<joka921> These tests only work, when we actually use unicode
  // comparisons for the string based expressions. TODDO<joka921> Add an example
  // for strings that are bytewise different but equal on the unicode level
  // (e.g.`ä` vs `a + dots`.
  // VectorWithMemoryLimit<IdOrLocalVocabEntry> vec2({"AlpHa", "älpaka", "Æ",
  // "sigma", "Eta", "kaulQuappe", "Caesar", "Caesar", "Caesare"}, alloc);
  // testLessThanGreaterThanEqualHelper<IdOrLocalVocabEntry,
  // IdOrLocalVocabEntry>({"Alpha", "beta"},
  // {"beta", "äpfel"}, {"xxx", "xxx"});
}

TEST(RelationalExpression, IntVectorAndIntVector) {
  VectorWithMemoryLimit<int64_t> vecA{
      {1065918, 17, 3, 1, 0, -102934, 2, -3120, 0}, makeAllocator()};
  VectorWithMemoryLimit<int64_t> vecB{
      {1065000, 16, -12340, 42, 1, -102930, 2, -3120, 0}, makeAllocator()};
  testLessThanGreaterThanEqualMultipleValues(vecA.clone(), vecB.clone());
}

TEST(RelationalExpression, DoubleVectorAndDoubleVector) {
  VectorWithMemoryLimit<double> vecA{
      {1.1e12, 0.0, 3.120, -1230, -1.3e12, 1.2e-13, -0.0, 13, -1.2e6},
      makeAllocator()};
  VectorWithMemoryLimit<double> vecB{
      {1.0e12, -0.1, -3.120e5, 1230, -1.3e10, 1.1e-12, 0.0, 13, -1.2e6},
      makeAllocator()};
  testLessThanGreaterThanEqualMultipleValues(vecA.clone(), vecB.clone());

  VectorWithMemoryLimit<double> nanA{{NaN, 1.0, NaN, 3.2, NaN},
                                     makeAllocator()};
  VectorWithMemoryLimit<double> nanB{{-12.3, NaN, 0.0, NaN, inf},
                                     makeAllocator()};
  testNotComparable(nanA.clone(), nanB.clone());
}

TEST(RelationalExpression, DoubleVectorAndIntVector) {
  VectorWithMemoryLimit<int64_t> vecA{
      {1065918, 17, 3, 1, 0, -102934, 2, -3120, 0}, makeAllocator()};
  VectorWithMemoryLimit<double> vecB{{1065917.9, 1.5e1, -3.120e5, 1.0e1, 1e-12,
                                      -102934e-1, 20.0e-1, -3.120e3, -0.0},
                                     makeAllocator()};
  testLessThanGreaterThanEqualMultipleValues(vecA.clone(), vecB.clone());

  VectorWithMemoryLimit<int64_t> fiveInts{{0, 1, 2, 3, -4}, makeAllocator()};
  VectorWithMemoryLimit<double> fiveNans{{NaN, NaN, NaN, NaN, NaN},
                                         makeAllocator()};
  testNotComparable(fiveInts.clone(), fiveNans.clone());
}

TEST(RelationalExpression, StringVectorAndStringVector) {
  auto* qec = getQec();
  auto lve = [qec](std::string_view literal) {
    return LocalVocabEntry{tripleComponentLiteral(literal),
                           qec->getLocalVocabContext()};
  };
  VectorWithMemoryLimit<IdOrLocalVocabEntry> vecA{
      {lve("alpha"), lve("beta"), lve("g"), lve("epsilon"), lve("fraud"),
       lve("capitalism"), lve(""), lve("bo'sä30"), lve("Me")},
      makeAllocator()};
  VectorWithMemoryLimit<IdOrLocalVocabEntry> vecB{
      {lve("alph"), lve("alpha"), lve("f"), lve("epsiloo"), lve("freud"),
       lve("communism"), lve(""), lve("bo'sä30"), lve("Me")},
      makeAllocator()};
  testLessThanGreaterThanEqualMultipleValuesHelper(vecA.clone(), vecB.clone());
  // TODO<joka921> Add a test case for correct unicode collation as soon as that
  // is actually supported.
}

// Check that the expression `leftValue IN (rightValue)` (also with several
// copies of the `rightValue`) yields a result that matches the `matcher`.
template <typename T1, typename T2, typename Ctx>
void testInExpressionWithMatcher(
    T1 leftValue, T2 rightValue, Ctx& ctx,
    const ::testing::Matcher<const sparqlExpression::ExpressionResult&>&
        matcher) {
  auto expression =
      makeInExpression(liftToValueId(leftValue), liftToValueId(rightValue));
  auto check = [&]() {
    auto resultAsVariant = expression.evaluate(&ctx.context);
    EXPECT_THAT(resultAsVariant, matcher);
  };

  check();
  expression =
      makeInExpression(liftToValueId(leftValue), liftToValueId(rightValue),
                       liftToValueId(rightValue));
  check();
  expression =
      makeInExpression(liftToValueId(leftValue), liftToValueId(rightValue),
                       liftToValueId(rightValue), liftToValueId(rightValue));
  check();
}

// Same as `testInExpressionWithMatcher`, but the result has to be a vector
// with the `expected` elements.
template <typename T1, typename T2, typename Ctx, typename E>
void testInExpressionVector(T1 leftValue, T2 rightValue, Ctx& ctx,
                            const E& expected) {
  testInExpressionWithMatcher(std::move(leftValue), std::move(rightValue), ctx,
                              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                                  ::testing::ElementsAreArray(expected)));
}

// Helper function to expose a static `TestContext` instance.
TestContext& testContext() {
  static TestContext ctx;
  return ctx;
}

// Assert that the expression `leftValue Comparator rightValue`, when evaluated
// on the `TestContext` (see above), yields the `expected` result.

template <Comparison Comp, typename T1, typename T2>
void testWithExplicitIdResult(T1 leftValue, T2 rightValue,
                              std::vector<Id> expected,
                              source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto& ctx = testContext();
  auto expression =
      makeExpression<Comp>(liftToValueId(leftValue), liftToValueId(rightValue));
  auto trace = generateLocationTrace(l, "test lambda was called here");
  auto resultAsVariant = expression.evaluate(&ctx.context);
  // The comparison of two variables yields a `SetOfIntervals` instead of a
  // vector if none of the results is UNDEF, and the constant UNDEF if all of
  // the results are UNDEF.
  if constexpr (std::is_same_v<T1, Variable> && std::is_same_v<T2, Variable>) {
    if (ql::ranges::all_of(expected, &Id::isUndefined)) {
      EXPECT_THAT(resultAsVariant,
                  ::testing::VariantWith<Id>(Id::makeUndefined()));
      return;
    }
    if (!ad_utility::contains(expected, Id::makeUndefined())) {
      auto toIds = [](const ad_utility::SetOfIntervals& set) {
        std::vector<Id> ids(set.size(), Id::makeFromBool(false));
        for (auto [begin, end] : set._intervals) {
          std::fill(ids.begin() + begin, ids.begin() + end,
                    Id::makeFromBool(true));
        }
        return ids;
      };
      ::testing::Matcher<const sparqlExpression::ExpressionResult&> matcher =
          ::testing::VariantWith<ad_utility::SetOfIntervals>(
              ::testing::ResultOf(toIds,
                                  ::testing::ElementsAreArray(expected)));
      EXPECT_THAT(resultAsVariant, matcher);
      if constexpr (Comp == EQ) {
        // The `IN` expression with several children combines their results
        // to a vector.
        testInExpressionWithMatcher(
            leftValue, rightValue, ctx,
            ::testing::AnyOf(matcher,
                             ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                                 ::testing::ElementsAreArray(expected))));
      }
      return;
    }
  }
  EXPECT_THAT(resultAsVariant,
              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                  ::testing::ElementsAreArray(expected)));
  if constexpr (Comp == EQ) {
    testInExpressionVector(leftValue, rightValue, ctx, expected);
  }
}

template <Comparison Comp, typename T1, typename T2>
void testWithExplicitResult(T1 leftValue, T2 rightValue,
                            std::vector<bool> expectedAsBool,
                            source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  std::vector<Id> expected;
  ql::ranges::transform(expectedAsBool, std::back_inserter(expected),
                        Id::makeFromBool);

  testWithExplicitIdResult<Comp>(std::move(leftValue), std::move(rightValue),
                                 expected);
}

TEST(RelationalExpression, VariableAndConstant) {
  auto* qec = testContext().qec;
  auto lve = [qec](std::string_view literal) {
    return LocalVocabEntry{tripleComponentLiteral(literal),
                           qec->getLocalVocabContext()};
  };
  // ?ints column is `1, 0, -1`
  testWithExplicitResult<LT>(int64_t{0}, Variable{"?ints"},
                             {true, false, false});
  testWithExplicitResult<GE>(-0.0, Variable{"?ints"}, {false, true, true});
  testWithExplicitResult<GE>(Variable{"?ints"}, IntId(0), {true, true, false});

  // ?doubles column is `0.1, -0.1, 2.8`
  testWithExplicitResult<LT>(-3.5, Variable{"?doubles"}, {true, true, true});
  testWithExplicitResult<EQ>(DoubleId(-0.1), Variable{"?doubles"},
                             {false, true, false});
  testWithExplicitResult<GT>(Variable{"?doubles"}, int64_t{0},
                             {true, false, true});

  // ?numeric column is 1, -0.1, 3.4
  testWithExplicitResult<NE>(-0.1, Variable{"?numeric"}, {true, false, true});
  testWithExplicitResult<GE>(Variable{"?numeric"}, int64_t{1},
                             {true, false, true});
  testWithExplicitResult<GT>(Variable{"?numeric"}, DoubleId(1.2),
                             {false, false, true});

  // ?vocab column is `"Beta", "alpha", "älpha"
  testWithExplicitResult<LE>(Variable{"?vocab"},
                             IdOrLocalVocabEntry{lve("\"älpha\"")},
                             {false, true, true});
  testWithExplicitResult<GT>(Variable{"?vocab"},
                             IdOrLocalVocabEntry{lve("\"alpha\"")},
                             {true, false, true});
  testWithExplicitResult<LT>(IdOrLocalVocabEntry{lve("\"atm\"")},
                             Variable{"?vocab"}, {true, false, false});

  // ?mixed column is `1, -0.1, <x>`
  auto U = Id::makeUndefined();
  auto B = ad_utility::testing::BoolId;
  testWithExplicitIdResult<GT>(IdOrLocalVocabEntry{iriLocalVocabEntry(
                                   "<xa>", qec->getLocalVocabContext())},
                               Variable{"?mixed"}, {U, U, B(true)});
  testWithExplicitIdResult<LT>(IdOrLocalVocabEntry{iriLocalVocabEntry(
                                   "<u>", qec->getLocalVocabContext())},
                               Variable{"?mixed"}, {U, U, B(true)});

  // Note: `1` and `<x>` are "not compatible", so even the "not equal"
  // comparison returns false.
  testWithExplicitIdResult<NE>(int64_t{1}, Variable{"?mixed"},
                               {B(false), B(true), U});
  testWithExplicitIdResult<GE>(Variable{"?mixed"}, DoubleId(-0.1),
                               {B(true), B(true), U});
}

TEST(RelationalExpression, VariableAndVariable) {
  auto ints = Variable{"?ints"};
  auto doubles = Variable{"?doubles"};
  auto numeric = Variable{"?numeric"};
  auto vocab = Variable{"?vocab"};
  auto mixed = Variable{"?mixed"};

  // Variables have to be equal to themselves.
  testWithExplicitResult<LT>(ints, ints, {false, false, false});
  testWithExplicitResult<EQ>(ints, ints, {true, true, true});

  testWithExplicitResult<LT>(mixed, mixed, {false, false, false});
  testWithExplicitResult<EQ>(mixed, mixed, {true, true, true});

  auto U = Id::makeUndefined();
  auto B = ad_utility::testing::BoolId;

  // ?ints column is `1, 0, -1`
  // ?doubles column is `0.1, -0.1, 2.8`
  // ?numeric column is 1, -0.1, 3.4
  // ?vocab column is `"Beta", "alpha", "älpha"
  // ?mixed column is `1, -0.1, <x>`

  testWithExplicitResult<GT>(doubles, ints, {false, false, true});
  testWithExplicitResult<LE>(numeric, doubles, {false, true, false});
  // Note: `1` and `<x>` are "not compatible" so even the "not equal" comparison
  // returns false (this is the third entry in the expected result).
  testWithExplicitIdResult<NE>(ints, mixed, {B(false), B(true), U});

  // The same note applies here, double values and vocab entries are always
  // incompatible.
  testWithExplicitIdResult<NE>(doubles, vocab, {U, U, U});
  testWithExplicitIdResult<LE>(vocab, doubles, {U, U, U});
  testWithExplicitIdResult<GE>(vocab, doubles, {U, U, U});

  testWithExplicitIdResult<LT>(vocab, mixed, {U, U, B(true)});
}

// `rightValue` must be a constant. Sort the `IdTable` of the `TestContext`
// `ctx` by the variable `leftValue` and then check that the expression
// `leftValue Comparator rightValue`, when evaluated on this sorted `IdTable`
// yields the `expected` result. If the type of `expected` is `SetOfIntervals`,
// this indicates that the expression was evaluated using binary search on the
// sorted table. If it is `std::vector<Id>`, the result contains UNDEF values,
// which a `SetOfIntervals` cannot represent, so the expression must have been
// evaluated row by row.
template <Comparison Comp, typename T,
          typename Expected = ad_utility::SetOfIntervals>
void testSortedVariableAndConstant(
    Variable leftValue, T rightValue, Expected expected,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(
      l, "test between sorted variable and constant was called here");
  auto matcher = [&]() {
    if constexpr (std::is_same_v<Expected, ad_utility::SetOfIntervals>) {
      return ::testing::VariantWith<ad_utility::SetOfIntervals>(
          ::testing::Eq(expected));
    } else {
      static_assert(std::is_same_v<Expected, std::vector<Id>>);
      return ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
          ::testing::ElementsAreArray(expected));
    }
  }();
  TestContext ctx = TestContext::sortedBy(leftValue);
  auto expression = makeExpression<Comp>(leftValue, liftToValueId(rightValue));
  EXPECT_THAT(expression.evaluate(&ctx.context), matcher);

  if constexpr (Comp == EQ) {
    auto expression =
        makeInExpression(leftValue, liftToValueId(std::move(rightValue)));
    EXPECT_THAT(expression.evaluate(&ctx.context), matcher);
  }
}

TEST(RelationalExpression, VariableAndConstantBinarySearch) {
  auto* qec = testContext().qec;
  auto lve = [qec](std::string_view literal) {
    return LocalVocabEntry{tripleComponentLiteral(literal),
                           qec->getLocalVocabContext()};
  };
  // Sorted order (by bits of the valueIds):
  // ?ints column is `0, 1,  -1`
  // ?doubles column is `0.1 , 2.8`,-0.1
  // ?numeric column is 1, 3.4, -0.1
  // ?vocab column is  "alpha", "älpha", "Beta"
  // ?mixed column is `1, -0.1, A`

  auto ints = Variable{"?ints"};
  auto doubles = Variable{"?doubles"};
  auto numeric = Variable{"?numeric"};
  auto vocab = Variable{"?vocab"};
  auto mixed = Variable{"?mixed"};
  testSortedVariableAndConstant<LT>(ints, int64_t{-1}, {{}, 3});
  testSortedVariableAndConstant<GE>(ints, int64_t{-1}, {{{0, 3}}, 3});
  testSortedVariableAndConstant<LE>(ints, 0.3, {{{0, 1}, {2, 3}}, 3});
  // ints and strings are always incompatible, so the result is UNDEF, which
  // can't be represented by a `SetOfIntervals`.
  auto U = Id::makeUndefined();
  auto B = ad_utility::testing::BoolId;
  testSortedVariableAndConstant<NE>(ints, IdOrLocalVocabEntry{lve("a string")},
                                    std::vector{U, U, U});

  testSortedVariableAndConstant<GT>(doubles, int64_t{0}, {{{0, 2}}, 3});
  testSortedVariableAndConstant<EQ>(doubles, 2.8, {{{1, 2}}, 3});
  testSortedVariableAndConstant<LE>(doubles, 0.1, {{{0, 1}, {2, 3}}, 3});

  testSortedVariableAndConstant<GT>(numeric, -0.1, {{{0, 2}}, 3});
  testSortedVariableAndConstant<EQ>(numeric, 1.0, {{{0, 1}}, 3});
  testSortedVariableAndConstant<NE>(numeric, 3.4, {{{0, 1}, {2, 3}}, 3});

  testSortedVariableAndConstant<GT>(
      vocab, IdOrLocalVocabEntry{lve("\"alpha\"")}, {{{1, 3}}, 3});
  testSortedVariableAndConstant<GE>(
      vocab, IdOrLocalVocabEntry{lve("\"alpha\"")}, {{{0, 3}}, 3});
  testSortedVariableAndConstant<LE>(vocab, IdOrLocalVocabEntry{lve("\"ball\"")},
                                    {{{0, 2}}, 3});
  testSortedVariableAndConstant<NE>(
      vocab, IdOrLocalVocabEntry{lve("\"älpha\"")}, {{{0, 1}, {2, 3}}, 3});

  // Vocab entries and numeric values are not compatible, so every comparison
  // returns UNDEF.
  testSortedVariableAndConstant<LE>(vocab, inf, std::vector{U, U, U});
  testSortedVariableAndConstant<NE>(vocab, 3.2, std::vector{U, U, U});

  // The comparison of the IRI in `?mixed` with a numeric value and of the
  // numeric values with an IRI is UNDEF.
  testSortedVariableAndConstant<NE>(mixed, 1.0,
                                    std::vector{B(false), B(true), U});
  testSortedVariableAndConstant<GT>(mixed, -inf,
                                    std::vector{B(true), B(true), U});
  testSortedVariableAndConstant<LE>(mixed,
                                    IdOrLocalVocabEntry{iriLocalVocabEntry(
                                        "<z>", qec->getLocalVocabContext())},
                                    std::vector{U, U, B(true)});
}

// Test that rows for which a comparison with a sorted variable is UNDEF stay
// UNDEF when the result is negated and do not become `true` (regression test
// for issue #3716).
TEST(RelationalExpression, NegatedComparisonWithSortedVariableAndUndef) {
  auto U = Id::makeUndefined();
  auto B = ad_utility::testing::BoolId;
  auto evaluateNegated = [](const Variable& var, Id constant) {
    TestContext ctx = TestContext::sortedBy(var);
    auto expression =
        makeUnaryNegateExpression(std::make_unique<GreaterThanExpression>(
            std::array<SparqlExpression::Ptr, 2>{
                std::make_unique<VariableExpression>(var),
                std::make_unique<IdExpression>(constant)}));
    return expression->evaluate(&ctx.context);
  };
  // The sorted `?mixed` column is `1, -0.1, <x>`.
  EXPECT_THAT(evaluateNegated(Variable{"?mixed"}, IntId(0)),
              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                  ::testing::ElementsAre(B(false), B(true), U)));
  // The sorted `?everything` column starts with UNDEF, the other entries are
  // strings, which are incompatible with numeric values.
  EXPECT_THAT(evaluateNegated(Variable{"?everything"}, IntId(0)),
              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                  ::testing::ElementsAre(U, U, U)));
}

// Test that for encoded IRIs only `EQ` and `NE` are evaluated using binary
// search (they are ordered by their encoding, which differs from their semantic
// order, see issue #2448).
TEST(RelationalExpression, EncodedValsWithSortedVariable) {
  auto E = [](uint64_t i) { return Id::makeFromEncodedVal(i); };
  TestContext ctx;
  ctx.table.clear();
  ctx.table.setNumColumns(1);
  for (auto i : {1, 2, 3}) {
    ctx.table.push_back({E(i)});
  }
  ctx.context._inputTable = ctx.table.asStaticView<0>();
  ctx.context._beginIndex = 0;
  ctx.context._endIndex = ctx.table.size();
  Variable var{"?encoded"};
  ctx.varToColMap.clear();
  ctx.varToColMap[var] = makeAlwaysDefinedColumn(0);
  ctx.context._columnsByWhichResultIsSorted = {0};

  using ad_utility::SetOfIntervals;
  EXPECT_THAT(makeExpression<EQ>(var, E(2)).evaluate(&ctx.context),
              ::testing::VariantWith<SetOfIntervals>(
                  ::testing::Eq(SetOfIntervals{{{1, 2}}, 3})));
  EXPECT_THAT(makeExpression<NE>(var, E(2)).evaluate(&ctx.context),
              ::testing::VariantWith<SetOfIntervals>(
                  ::testing::Eq(SetOfIntervals{{{0, 1}, {2, 3}}, 3})));
  auto B = ad_utility::testing::BoolId;
  EXPECT_THAT(makeExpression<LT>(var, E(2)).evaluate(&ctx.context),
              ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                  ::testing::ElementsAre(B(true), B(false), B(false))));
}

// Evaluate `?a Comp ?b` on a table with the two given columns.
template <Comparison Comp>
sparqlExpression::ExpressionResult compareColumns(
    const std::vector<Id>& columnA, const std::vector<Id>& columnB) {
  auto* qec = ad_utility::testing::getQec();
  IdTable table{2, qec->getAllocator()};
  table.resize(columnA.size());
  ql::ranges::copy(columnA, table.getColumn(0).begin());
  ql::ranges::copy(columnB, table.getColumn(1).begin());
  VariableToColumnMap varToColMap{qec->getAllocator()};
  varToColMap[Variable{"?a"}] = makeAlwaysDefinedColumn(0);
  varToColMap[Variable{"?b"}] = makeAlwaysDefinedColumn(1);
  LocalVocab localVocab{ad_utility::testing::makeAllocator()};
  sparqlExpression::EvaluationContext context{
      *qec,
      varToColMap,
      table.asStaticView<0>(),
      qec->getAllocator(),
      localVocab,
      std::make_shared<ad_utility::CancellationHandle<>>()};
  return makeExpression<Comp>(Variable{"?a"}, Variable{"?b"})
      .evaluate(&context);
}

// Test that the comparison of two variables yields a `SetOfIntervals` if no
// result is UNDEF and if there are not too many intervals, the constant UNDEF
// if all results are UNDEF, and a vector otherwise.
TEST(RelationalExpression, VariableAndVariableCompactResult) {
  using ad_utility::SetOfIntervals;
  auto I = ad_utility::testing::IntId;
  auto B = ad_utility::testing::BoolId;
  auto U = Id::makeUndefined();
  auto isSet = [](SetOfIntervals expected) {
    return ::testing::VariantWith<SetOfIntervals>(::testing::Eq(expected));
  };
  auto isVector = [](std::vector<Id> expected) {
    return ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
        ::testing::ElementsAreArray(expected));
  };

  // Return a column where each of the `values` appears 100 times in a row,
  // such that the results consist of few intervals compared to their size.
  auto column = [&I](const std::vector<int64_t>& values) {
    std::vector<Id> result;
    for (int64_t value : values) {
      result.insert(result.end(), 100, I(value));
    }
    return result;
  };
  // Intervals at the beginning, in the middle, and at the end, and the empty
  // input.
  auto a = column({1, 1, 3, 4, 4, 6});
  auto b = column({0, 1, 3, 5, 7, 6});
  EXPECT_THAT(compareColumns<NE>(a, b), isSet({{{0, 100}, {300, 500}}, 600}));
  EXPECT_THAT(compareColumns<LT>(a, b), isSet({{{300, 500}}, 600}));
  EXPECT_THAT(compareColumns<NE>(b, b), isSet({{}, 600}));
  EXPECT_THAT(compareColumns<NE>(a, column({0, 0, 0, 0, 0, 0})),
              isSet({{{0, 600}}, 600}));
  EXPECT_THAT(compareColumns<NE>({}, {}), isSet({{}, 0}));

  // A single UNDEF result can only be represented by the vector.
  EXPECT_THAT(compareColumns<NE>({I(1), I(1), I(3)}, {I(0), U, I(3)}),
              isVector({B(true), U, B(false)}));
  EXPECT_THAT(compareColumns<NE>({I(1), I(1), I(3)}, {U, I(1), I(4)}),
              isVector({U, B(false), B(true)}));
  // If all results are UNDEF, the result is the constant UNDEF.
  EXPECT_THAT(compareColumns<NE>({I(1), I(1), I(3)}, {U, U, U}),
              ::testing::VariantWith<Id>(U));
  EXPECT_THAT(compareColumns<LT>({U}, {I(3)}), ::testing::VariantWith<Id>(U));

  // Columns with entries of the vocabulary and with blank nodes, which are
  // handled chunk by chunk in the split layout. The inputs consist of several
  // chunks.
  auto V = ad_utility::testing::VocabId;
  auto Bn = ad_utility::testing::BlankNodeId;
  size_t n = 3 * ad_utility::CANCELLATION_CHECK_CHUNK_SIZE + 17;
  std::vector<Id> vocabA(n, V(5));
  std::vector<Id> vocabB(n, V(5));
  vocabB.at(3) = V(4);
  vocabB.at(n - 2) = V(7);
  std::vector<Id> blankNodes(n, Bn(3));
  EXPECT_THAT(compareColumns<NE>(vocabA, vocabB),
              isSet({{{3, 4}, {n - 2, n - 1}}, n}));
  EXPECT_THAT(compareColumns<LT>(vocabA, vocabB), isSet({{{n - 2, n - 1}}, n}));
  EXPECT_THAT(compareColumns<GE>(vocabA, vocabB),
              isSet({{{0, n - 2}, {n - 1, n}}, n}));
  // Entries of the vocabulary and blank nodes are not compatible.
  EXPECT_THAT(compareColumns<NE>(vocabA, blankNodes),
              ::testing::VariantWith<Id>(U));
  EXPECT_THAT(compareColumns<EQ>(blankNodes, vocabA),
              ::testing::VariantWith<Id>(U));
  // Blank nodes are compared by the general code.
  EXPECT_THAT(compareColumns<EQ>(blankNodes, blankNodes), isSet({{{0, n}}, n}));
  // If only the last or only the first chunk is UNDEF, there is no compact
  // result.
  auto expectedForMixed = [&](size_t undefBegin, size_t undefEnd) {
    std::vector<Id> result(n, B(true));
    std::fill(result.begin() + undefBegin, result.begin() + undefEnd, U);
    return result;
  };
  auto mixed = vocabA;
  std::fill(mixed.end() - 17, mixed.end(), Bn(3));
  EXPECT_THAT(compareColumns<EQ>(vocabA, mixed),
              isVector(expectedForMixed(n - 17, n)));
  mixed = vocabA;
  std::fill(mixed.begin(), mixed.begin() + 10, Bn(3));
  EXPECT_THAT(compareColumns<EQ>(vocabA, mixed),
              isVector(expectedForMixed(0, 10)));
  mixed = vocabA;
  std::fill(mixed.begin(),
            mixed.begin() + ad_utility::CANCELLATION_CHECK_CHUNK_SIZE, Bn(3));
  EXPECT_THAT(
      compareColumns<EQ>(mixed, vocabA),
      isVector(expectedForMixed(0, ad_utility::CANCELLATION_CHECK_CHUNK_SIZE)));
  mixed = vocabA;
  std::fill(mixed.end() - ad_utility::CANCELLATION_CHECK_CHUNK_SIZE - 17,
            mixed.end(), Bn(3));
  EXPECT_THAT(compareColumns<EQ>(mixed, vocabA),
              isVector(expectedForMixed(
                  n - ad_utility::CANCELLATION_CHECK_CHUNK_SIZE - 17, n)));

  // A result that alternates between true and false consists of too many
  // intervals.
  std::vector<Id> alternating;
  std::vector<Id> zeros;
  std::vector<Id> expected;
  for (int64_t i = 0; i < 200; ++i) {
    alternating.push_back(I(i % 2));
    zeros.push_back(I(0));
    expected.push_back(B(i % 2 == 1));
  }
  EXPECT_THAT(compareColumns<NE>(alternating, zeros), isVector(expected));
}

// Test comparisons with a `SetOfIntervals` (the result of, for example, a
// comparison that was evaluated using binary search on a sorted input).
TEST(RelationalExpression, SetOfIntervals) {
  auto T = Id::makeFromBool(true);
  auto F = Id::makeFromBool(false);
  using S = ad_utility::SetOfIntervals;
  // The `TestContext` has three rows. `set` is `true, true, false`, `other` is
  // `false, true, true`.
  S set{{{0, 2}}, 3};
  S other{{{1, 3}}, 3};

  // Comparisons with a boolean constant or another `SetOfIntervals` are
  // computed on the intervals and again yield a `SetOfIntervals`.
  auto expectSet = [](auto expression, S expected,
                      source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(l);
    EXPECT_THAT(expression.evaluate(&testContext().context),
                ::testing::VariantWith<S>(::testing::Eq(expected)));
  };
  expectSet(makeExpression<EQ>(set, T), set);
  expectSet(makeExpression<EQ>(T, set), set);
  expectSet(makeExpression<EQ>(set, F), S{{{2, 3}}, 3});
  expectSet(makeExpression<NE>(set, F), set);
  expectSet(makeExpression<LT>(set, T), S{{{2, 3}}, 3});
  expectSet(makeExpression<GT>(T, set), S{{{2, 3}}, 3});
  expectSet(makeExpression<GE>(set, F), S{{{0, 3}}, 3});
  expectSet(makeExpression<LT>(set, F), S{{}, 3});
  expectSet(makeExpression<EQ>(set, other), S{{{1, 2}}, 3});
  expectSet(makeExpression<NE>(set, other), S{{{0, 1}, {2, 3}}, 3});
  expectSet(makeExpression<LT>(set, other), S{{{2, 3}}, 3});
  expectSet(makeExpression<GE>(set, other), S{{{0, 2}}, 3});
  expectSet(makeInExpression(set, T), set);
  // An `IN` with several elements combines the results with an `OR`, which
  // for type-erased expressions (`CHEAPER_COMPILATION`) always returns a
  // materialized vector instead of a `SetOfIntervals`.
#ifdef _QLEVER_TYPE_ERASED_EXPRESSIONS
  auto expectIds = [](auto expression, std::vector<Id> expected) {
    EXPECT_THAT(expression.evaluate(&testContext().context),
                ::testing::VariantWith<VectorWithMemoryLimit<Id>>(
                    ::testing::ElementsAreArray(expected)));
  };
  expectIds(makeInExpression(set, F, T), {T, T, T});
#else
  expectSet(makeInExpression(set, F, T), S{{{0, 3}}, 3});
#endif

  // Other comparisons are evaluated row by row.
  testWithExplicitIdResult<GT>(
      set, VectorWithMemoryLimit<Id>({T, F, F}, makeAllocator()), {F, T, F});
  testWithExplicitIdResult<NE>(
      VectorWithMemoryLimit<Id>({T, F, F}, makeAllocator()), set, {F, T, F});
  testWithExplicitIdResult<LE>(
      set, VectorWithMemoryLimit<Id>({F, F, T}, makeAllocator()), {F, F, T});
  // A constant that is not a boolean is incompatible with the booleans.
  auto U = Id::makeUndefined();
  testWithExplicitIdResult<NE>(IntId(1), set, {U, U, U});
  testWithExplicitIdResult<LT>(IntId(0), set, {U, U, U});

  // The `SetOfIntervals` is computed by a nested comparison on a sorted input.
  // Sorted by `?ints`, the column is `0, 1, -1`.
  TestContext ctx = TestContext::sortedBy(Variable{"?ints"});
  auto inner = std::make_unique<relational::RelationalExpression<GE>>(
      std::array<SparqlExpression::Ptr, 2>{
          std::make_unique<VariableExpression>(Variable{"?ints"}),
          std::make_unique<IdExpression>(IntId(0))});
  EXPECT_THAT(inner->evaluate(&ctx.context),
              ::testing::VariantWith<S>(::testing::Eq(set)));
  auto outer = relational::RelationalExpression<EQ>(
      {std::move(inner), std::make_unique<IdExpression>(T)});
  EXPECT_THAT(outer.evaluate(&ctx.context),
              ::testing::VariantWith<S>(::testing::Eq(set)));
}

TEST(RelationalExpression, InExpressionSimpleMemberVariables) {
  const auto emptyMap = makeVariableToColumnMap();
  auto makeInt = [](int i) {
    return std::make_unique<sparqlExpression::IdExpression>(
        ValueId::makeFromInt(i));
  };
  std::vector<std::unique_ptr<SparqlExpression>> children;
  children.push_back(makeInt(30));
  children.push_back(makeInt(27));
  auto first = makeInt(42);
  using namespace ::testing;
  std::vector matchers{HasSubstr(children[0]->getCacheKey(emptyMap)),
                       HasSubstr(children[1]->getCacheKey(emptyMap)),
                       HasSubstr(first->getCacheKey(emptyMap))};
  auto expression = InExpression(std::move(first), std::move(children));

  EXPECT_THAT(expression.getCacheKey(emptyMap), AllOfArray(matchers));
}

// Regression test for https://github.com/ad-freiburg/qlever/issues/3559
TEST(RelationalExpression, NotInEmptyList) {
  auto notIn = makeUnaryNegateExpression(
      std::make_unique<InExpression>(makeInExpression(IntId(1))));
  EXPECT_EQ(std::get<Id>(evaluateOnTestContext(*notIn)), BoolId(true));
}

TEST(RelationalExpression, InExpressionFilterEstimates) {
  auto makeInt = [](int i) {
    return std::make_unique<sparqlExpression::IdExpression>(
        ValueId::makeFromInt(i));
  };

  auto makeVar = [](std::string v) {
    return std::make_unique<sparqlExpression::VariableExpression>(
        Variable{std::move(v)});
  };
  std::vector<std::unique_ptr<SparqlExpression>> children;
  children.push_back(makeInt(30));
  children.push_back(makeInt(27));
  auto first = makeVar("?x");
  using namespace ::testing;
  auto expression = InExpression(std::move(first), std::move(children));
  auto x = expression.getEstimatesForFilterExpression(200'000, Variable{"?x"});
  EXPECT_EQ(x.costEstimate, 400);
  EXPECT_EQ(x.sizeEstimate, 400);
  x = expression.getEstimatesForFilterExpression(200'000, Variable{"?y"});
  EXPECT_EQ(x.costEstimate, 200'400);
  EXPECT_EQ(x.sizeEstimate, 400);
}

namespace {
template <typename T>
constexpr ql::type_identity<T> TI{};
}
TEST(RelationalExpression, FilterEstimates) {
  auto makeInt = [](int i) {
    return std::make_unique<sparqlExpression::IdExpression>(
        ValueId::makeFromInt(i));
  };

  auto makeVar = [](std::string v) {
    return std::make_unique<sparqlExpression::VariableExpression>(
        Variable{std::move(v)});
  };
  // Implementation for testing the size estimates of different relational
  // expressions.
  auto testImpl = [&](auto ti, size_t expectedSize,
                      ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    using T = typename decltype(ti)::type;

    auto tr = generateLocationTrace(l);

    auto first = makeVar("?x");
    using namespace ::testing;
    auto expression =
        T{std::array<SparqlExpression::Ptr, 2>{std::move(first), makeInt(30)}};
    // This case can be solved via binary search.
    auto x =
        expression.getEstimatesForFilterExpression(200'000, Variable{"?x"});
    EXPECT_EQ(x.costEstimate, expectedSize);
    EXPECT_EQ(x.sizeEstimate, expectedSize);
    // This case cannot be solved via binary search.
    x = expression.getEstimatesForFilterExpression(200'000, Variable{"?y"});
    EXPECT_EQ(x.costEstimate, 200'000 + expectedSize);
    EXPECT_EQ(x.sizeEstimate, expectedSize);
  };

  using ql::type_identity;
  // Less is estimated to leave 1/50 of the initial 200'000 values.
  testImpl(TI<LessThanExpression>, 4000);
  // Equal is estimated to leave 1/1000 of the initial 200'000 values.
  testImpl(TI<EqualExpression>, 200);
  // NotEqual is estimated to leave all of the initial 200'000 values.
  testImpl(TI<NotEqualExpression>, 200'000);
}

// _____________________________________________________________________________
TEST(RelationalExpression, getLanguageFilterExpression) {
  using LFD = SparqlExpression::LangFilterData;
  using namespace ::testing;
  // Regular case
  {
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    EqualExpression ee{{std::move(sle), std::move(le)}};
    EXPECT_THAT(ee.getLanguageFilterExpression(),
                Optional(AllOf(AD_FIELD(LFD, variable_, Eq(Variable{"?x"})),
                               AD_FIELD(LFD, languages_,
                                        UnorderedElementsAre(Eq("en"))))));
  }
  // Commutative case
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    EqualExpression ee{{std::move(le), std::move(sle)}};
    EXPECT_THAT(ee.getLanguageFilterExpression(),
                Optional(AllOf(AD_FIELD(LFD, variable_, Eq(Variable{"?x"})),
                               AD_FIELD(LFD, languages_,
                                        UnorderedElementsAre(Eq("en"))))));
  }
  // Not equality
  {
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    NotEqualExpression nee{{std::move(sle), std::move(le)}};
    EXPECT_EQ(nee.getLanguageFilterExpression(), std::nullopt);
  }
  // A literal with a language tag or a datatype (which `LANG(?x)` never equals)
  for (std::string_view langtagOrDatatype : {"@de", "^^<x>"}) {
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\"", langtagOrDatatype));
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    EqualExpression ee{{std::move(le), std::move(sle)}};
    EXPECT_EQ(ee.getLanguageFilterExpression(), std::nullopt)
        << langtagOrDatatype;
  }
  // A literal with the datatype `xsd:string` is the same term as a plain
  // literal and gives a language filter.
  {
    auto sle = std::make_unique<StringLiteralExpression>(tripleComponentLiteral(
        "\"en\"", "^^<http://www.w3.org/2001/XMLSchema#string>"));
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    EqualExpression ee{{std::move(le), std::move(sle)}};
    EXPECT_THAT(ee.getLanguageFilterExpression(),
                Optional(AllOf(AD_FIELD(LFD, variable_, Eq(Variable{"?x"})),
                               AD_FIELD(LFD, languages_,
                                        UnorderedElementsAre(Eq("en"))))));
  }
  // No String Literal
  {
    auto ve = std::make_unique<VariableExpression>(Variable{"?y"});
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    EqualExpression ee{{std::move(ve), std::move(le)}};
    EXPECT_EQ(ee.getLanguageFilterExpression(), std::nullopt);
  }
  // No LANG function
  {
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    auto ve = std::make_unique<VariableExpression>(Variable{"?x"});
    EqualExpression ee{{std::move(sle), std::move(ve)}};
    EXPECT_EQ(ee.getLanguageFilterExpression(), std::nullopt);
  }
}

// _____________________________________________________________________________
TEST(InExpression, getLanguageFilterExpression) {
  using LFD = SparqlExpression::LangFilterData;
  using namespace ::testing;
  std::vector<SparqlExpression::Ptr> children;
  // Regular case
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    children.push_back(std::move(sle));
    InExpression ie{std::move(le), std::move(children)};
    EXPECT_THAT(ie.getLanguageFilterExpression(),
                Optional(AllOf(AD_FIELD(LFD, variable_, Eq(Variable{"?x"})),
                               AD_FIELD(LFD, languages_,
                                        UnorderedElementsAre(Eq("en"))))));
  }
  // Empty case
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    InExpression ie{std::move(le), {}};
    EXPECT_EQ(ie.getLanguageFilterExpression(), std::nullopt);
  }
  // Multiple values
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    auto sle1 = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"\""));
    auto sle2 = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"mul\""));
    auto sle3 = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    children.push_back(std::move(sle1));
    children.push_back(std::move(sle2));
    children.push_back(std::move(sle3));
    InExpression ie{std::move(le), std::move(children)};
    EXPECT_THAT(ie.getLanguageFilterExpression(),
                Optional(AllOf(AD_FIELD(LFD, variable_, Eq(Variable{"?x"})),
                               AD_FIELD(LFD, languages_,
                                        UnorderedElementsAre(Eq(""), Eq("mul"),
                                                             Eq("en"))))));
  }
  // Duplicate values are deduplicated
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    auto sle1 = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    auto sle2 = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"mul\""));
    auto sle3 = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    children.push_back(std::move(sle1));
    children.push_back(std::move(sle2));
    children.push_back(std::move(sle3));
    InExpression ie{std::move(le), std::move(children)};
    EXPECT_THAT(
        ie.getLanguageFilterExpression(),
        Optional(AllOf(AD_FIELD(LFD, variable_, Eq(Variable{"?x"})),
                       AD_FIELD(LFD, languages_,
                                UnorderedElementsAre(Eq("en"), Eq("mul"))))));
  }
  // Some values have a language tag
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    children.push_back(std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\"")));
    children.push_back(std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"de\"", "@en")));
    InExpression ie{std::move(le), std::move(children)};
    EXPECT_EQ(ie.getLanguageFilterExpression(), std::nullopt);
  }
  // Some values are not literals
  {
    auto le = makeLangExpression(
        std::make_unique<VariableExpression>(Variable{"?x"}));
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"\""));
    auto ve = std::make_unique<VariableExpression>(Variable{"?y"});
    children.push_back(std::move(sle));
    children.push_back(std::move(ve));
    InExpression ie{std::move(le), std::move(children)};
    EXPECT_EQ(ie.getLanguageFilterExpression(), std::nullopt);
  }
  // No LANG function
  {
    auto ve = std::make_unique<VariableExpression>(Variable{"?x"});
    auto sle = std::make_unique<StringLiteralExpression>(
        tripleComponentLiteral("\"en\""));
    children.push_back(std::move(sle));
    InExpression ie{std::move(ve), std::move(children)};
    EXPECT_EQ(ie.getLanguageFilterExpression(), std::nullopt);
  }
}

// TODO<joka921> We currently do not have tests for the `LocalVocab` case,
// because the relational expressions do not work properly with the current
// limited implementation of the local vocabularies. Add those tests, as soon as
// the local vocabularies are implemented properly.

// _____________________________________________________________________________
TEST(InExpression, getEstimatesForFilterExpression) {
  using namespace ::testing;
  {
    // Regression test for https://github.com/ad-freiburg/qlever/issues/2701
    // it checks if no division by zero is done.
    InExpression ie{std::make_unique<VariableExpression>(Variable{"?x"}), {}};
    auto [sizeEstimate, costEstimate] =
        ie.getEstimatesForFilterExpression(1337, std::nullopt);

    EXPECT_EQ(sizeEstimate, 0);
    EXPECT_EQ(costEstimate, 0);
  }
  {
    // Regression test for https://github.com/ad-freiburg/qlever/issues/2539
    // it checks if no division by zero is done.
    std::vector<SparqlExpression::Ptr> children;
    // 1001 is `reductionFactorEquals` + 1, used in `RelationalExpressions.cpp`.
    for (size_t i = 0; i < 1001; i++) {
      children.push_back(std::make_unique<IdExpression>(Id::makeFromInt(i)));
    }
    InExpression ie{std::make_unique<VariableExpression>(Variable{"?x"}),
                    std::move(children)};
    auto [sizeEstimate, costEstimate] =
        ie.getEstimatesForFilterExpression(1337, std::nullopt);

    EXPECT_EQ(sizeEstimate, 1337);
    EXPECT_EQ(costEstimate, 2674);
  }
}
