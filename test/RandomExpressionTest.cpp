//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include <unordered_set>

#include "./SparqlExpressionTestHelpers.h"
#include "engine/sparqlExpressions/RandomExpression.h"
#include "engine/sparqlExpressions/SampleExpression.h"
#include "engine/sparqlExpressions/UuidExpressions.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "util/VariableToColumnMapTestHelpers.h"

using namespace sparqlExpression;
TEST(RandomExpression, evaluate) {
  TestContext testContext{};
  auto& evaluationContext = testContext.context;
  evaluationContext._beginIndex = 43;
  evaluationContext._endIndex = 1044;
  auto resultAsVariant = RandomExpression{}.evaluate(&evaluationContext);

  using V = VectorWithMemoryLimit<Id>;
  ASSERT_TRUE(std::holds_alternative<V>(resultAsVariant));
  const auto& resultVector = std::get<V>(resultAsVariant);
  ASSERT_EQ(resultVector.size(), 1001);

  std::vector<int64_t> histogram(10);
  for (auto rand : resultVector) {
    ASSERT_EQ(rand.getDatatype(), Datatype::Double);
    ASSERT_GE(rand.getDouble(), 0.0);
    ASSERT_LT(rand.getDouble(), 1.0);
    histogram[std::abs(rand.getInt()) % 10]++;
  }

  // A simple check whether the numbers are sufficiently random. It has a
  // negligible probability of failure.
  for (const auto& count : histogram) {
    ASSERT_GE(count, 10);
    ASSERT_LE(count, 200);
  }

  size_t numSwaps = 0;
  for (size_t i = 1; i < resultVector.size(); ++i) {
    numSwaps += resultVector[i] < resultVector[i - 1];
  }
  ASSERT_GE(numSwaps, 100);
  ASSERT_LE(numSwaps, 900);

  // When we are part of a GROUP BY, we don't expect a vector but a single ID.
  {
    evaluationContext._isPartOfGroupBy = true;
    auto resultAsVariant2 = RandomExpression{}.evaluate(&evaluationContext);
    ASSERT_TRUE(std::holds_alternative<Id>(resultAsVariant2));
  }
}

// _____________________________________________________________________________
TEST(RandomExpression, insideAggregateReturnsVector) {
  TestContext testContext{};
  auto& evaluationContext = testContext.context;
  evaluationContext._isPartOfGroupBy = true;
  // Wrap expression in an aggregate.
  auto aggregate = std::make_unique<SampleExpression>(
      false, std::make_unique<RandomExpression>());
  const auto* random = aggregate->children()[0].get();
  ASSERT_TRUE(random->isInsideAggregate());
  auto result = random->evaluate(&evaluationContext);
  ASSERT_TRUE(std::holds_alternative<VectorWithMemoryLimit<Id>>(result));
  EXPECT_EQ(std::get<VectorWithMemoryLimit<Id>>(result).size(),
            evaluationContext.size());
}

TEST(RandomExpression, simpleMemberFunctions) {
  const auto emptyMap = makeVariableToColumnMap();
  RandomExpression expr;
  ASSERT_TRUE(expr.getUnaggregatedVariables().empty());
  auto cacheKey = expr.getCacheKey(emptyMap);
  ASSERT_THAT(cacheKey, ::testing::StartsWith("RAND "));
  ASSERT_EQ(cacheKey, expr.getCacheKey(emptyMap));
  // Note: Since the cache key is sampled randomly, the following test has a
  // probability of `1 / 2^64` of a spurious failure.
  ASSERT_NE(cacheKey, RandomExpression{}.getCacheKey(emptyMap));
}

// _____________________________________________________________________________
TEST(RandomExpression, isResultAlwaysDefined) {
  EXPECT_TRUE(
      RandomExpression{}.isResultAlwaysDefined(makeVariableToColumnMap()));
}

using LiteralOrIri = ad_utility::triple_component::LiteralOrIri;
// The tests for UUID expressions follow almost exactly the pattern
// of the above defined test for RandomExpression.
TEST(UuidExpression, simpleMemberFunctionStrUuid) {
  const auto emptyMap = makeVariableToColumnMap();
  StrUuidExpression strUuid;
  ASSERT_TRUE(strUuid.getUnaggregatedVariables().empty());
  auto cacheKeyStrUuid = strUuid.getCacheKey(emptyMap);
  ASSERT_THAT(cacheKeyStrUuid, ::testing::StartsWith("STRUUID "));
  ASSERT_EQ(cacheKeyStrUuid, strUuid.getCacheKey(emptyMap));
  StrUuidExpression strUuid2;
  ASSERT_NE(cacheKeyStrUuid, strUuid2.getCacheKey(emptyMap));
}

TEST(UuidExpression, simpleMemberFunctionLitUuid) {
  const auto emptyMap = makeVariableToColumnMap();
  UuidExpression iriUuid;
  ASSERT_TRUE(iriUuid.getUnaggregatedVariables().empty());
  auto cacheKeyIriUuid = iriUuid.getCacheKey(emptyMap);
  ASSERT_THAT(cacheKeyIriUuid, ::testing::StartsWith("UUID "));
  ASSERT_EQ(cacheKeyIriUuid, iriUuid.getCacheKey(emptyMap));
  UuidExpression iriUuid2;
  ASSERT_NE(cacheKeyIriUuid, iriUuid2.getCacheKey(emptyMap));
}

TEST(UuidExpression, evaluateStrUuidExpression) {
  TestContext testContext{};
  auto& evaluationContext = testContext.context;
  evaluationContext._beginIndex = 43;
  evaluationContext._endIndex = 1044;
  auto resultAsVariant = StrUuidExpression{}.evaluate(&evaluationContext);

  using V = VectorWithMemoryLimit<IdOrLocalVocabEntry>;
  ASSERT_TRUE(std::holds_alternative<V>(resultAsVariant));
  const auto& resultVector = std::get<V>(resultAsVariant);
  ASSERT_EQ(resultVector.size(), 1001);

  // check that none of the results equals all previous results
  std::unordered_set<std::string> strUuids;
  for (auto uuid : resultVector) {
    ASSERT_TRUE(std::holds_alternative<LocalVocabEntry>(uuid));
    LiteralOrIri litUuid = std::get<LocalVocabEntry>(uuid);
    ASSERT_TRUE(litUuid.isLiteral());
    std::string_view strUuid = litUuid.getLiteral().getContent();
    ASSERT_EQ(strUuids.find(std::string(strUuid)), strUuids.end());
    strUuids.insert(std::string(strUuid));
  }

  evaluationContext._isPartOfGroupBy = true;
  auto resultAsVariant2 = StrUuidExpression{}.evaluate(&evaluationContext);
  ASSERT_TRUE(std::holds_alternative<IdOrLocalVocabEntry>(resultAsVariant2));
  IdOrLocalVocabEntry litOrIriUuid =
      std::get<IdOrLocalVocabEntry>(resultAsVariant2);
  ASSERT_TRUE(std::holds_alternative<LocalVocabEntry>(litOrIriUuid));
  ASSERT_TRUE(std::get<LocalVocabEntry>(litOrIriUuid).isLiteral());
}

TEST(UuidExpression, evaluateUuidExpression) {
  TestContext testContext{};
  auto& evaluationContext = testContext.context;
  evaluationContext._beginIndex = 43;
  evaluationContext._endIndex = 1044;
  auto resultAsVariant = UuidExpression{}.evaluate(&evaluationContext);

  using V = VectorWithMemoryLimit<IdOrLocalVocabEntry>;
  ASSERT_TRUE(std::holds_alternative<V>(resultAsVariant));
  const auto& resultVector = std::get<V>(resultAsVariant);
  ASSERT_EQ(resultVector.size(), 1001);

  // check that none of the results equals all of the other results
  std::unordered_set<std::string> strUuids;
  for (auto uuid : resultVector) {
    ASSERT_TRUE(std::holds_alternative<LocalVocabEntry>(uuid));
    LiteralOrIri litUuid = std::get<LocalVocabEntry>(uuid);
    ASSERT_TRUE(litUuid.isIri());
    std::string_view iriUuid = litUuid.getIri().getContent();
    ASSERT_EQ(strUuids.find(std::string(iriUuid)), strUuids.end());
    strUuids.insert(std::string(iriUuid));
  }

  evaluationContext._isPartOfGroupBy = true;
  auto resultAsVariant2 = UuidExpression{}.evaluate(&evaluationContext);
  ASSERT_TRUE(std::holds_alternative<IdOrLocalVocabEntry>(resultAsVariant2));
  IdOrLocalVocabEntry litOrIriUuid =
      std::get<IdOrLocalVocabEntry>(resultAsVariant2);
  ASSERT_TRUE(std::holds_alternative<LocalVocabEntry>(litOrIriUuid));
  ASSERT_TRUE(std::get<LocalVocabEntry>(litOrIriUuid).isIri());
}

// _____________________________________________________________________________
template <typename Expression>
void testInsideAggregateReturnsVector() {
  TestContext testContext{};
  auto& evaluationContext = testContext.context;
  evaluationContext._isPartOfGroupBy = true;
  // Wrap expression in an aggregate.
  auto aggregate =
      std::make_unique<SampleExpression>(false, std::make_unique<Expression>());
  const auto* uuid = aggregate->children()[0].get();
  ASSERT_TRUE(uuid->isInsideAggregate());
  auto result = uuid->evaluate(&evaluationContext);
  ASSERT_TRUE(
      std::holds_alternative<VectorWithMemoryLimit<IdOrLocalVocabEntry>>(
          result));
  EXPECT_EQ(std::get<VectorWithMemoryLimit<IdOrLocalVocabEntry>>(result).size(),
            evaluationContext.size());
}

// _____________________________________________________________________________
TEST(UuidExpression, insideAggregateReturnsVector) {
  testInsideAggregateReturnsVector<UuidExpression>();
}

// _____________________________________________________________________________
TEST(UuidExpression, insideAggregateReturnsVectorStrUuid) {
  testInsideAggregateReturnsVector<StrUuidExpression>();
}

// _____________________________________________________________________________
TEST(UuidExpression, isResultAlwaysDefined) {
  const auto emptyMap = makeVariableToColumnMap();
  EXPECT_TRUE(UuidExpression{}.isResultAlwaysDefined(emptyMap));
  EXPECT_TRUE(StrUuidExpression{}.isResultAlwaysDefined(emptyMap));
}

// When each row is a separate group (the hash map GROUP BY evaluates the
// aliases for a block of groups), there is one distinct value per row.
template <typename Expression>
void testRowsAreGroupsReturnsVector() {
  TestContext testContext{};
  auto& evaluationContext = testContext.context;
  evaluationContext._isPartOfGroupBy = true;
  evaluationContext._rowsAreGroups = true;
  auto result = Expression{}.evaluate(&evaluationContext);
  std::visit(
      [&evaluationContext](const auto& values) {
        using T = std::decay_t<decltype(values)>;
        if constexpr (isVectorResult<T>) {
          ASSERT_EQ(values.size(), evaluationContext.size());
          ASSERT_GT(values.size(), 1);
          for (size_t i = 0; i < values.size(); ++i) {
            for (size_t j = i + 1; j < values.size(); ++j) {
              EXPECT_NE(values[i], values[j]);
            }
          }
        } else {
          FAIL() << "Expected a vector, got " << typeid(T).name();
        }
      },
      result);
}

// Test that `RAND`, `UUID` and `STRUUID` return one distinct value per row
// when each row is a separate group.
TEST(RandomExpression, rowsAreGroupsReturnsVector) {
  testRowsAreGroupsReturnsVector<RandomExpression>();
  testRowsAreGroupsReturnsVector<UuidExpression>();
  testRowsAreGroupsReturnsVector<StrUuidExpression>();
}
