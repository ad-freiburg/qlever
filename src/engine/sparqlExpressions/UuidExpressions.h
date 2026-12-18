//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures
//  Author: Hannes Baumann <baumannh@informatik.uni-freiburg.de>

// Test for UuidExpressionImpl can be found in RandomExpressionTest.cpp

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_UUIDEXPRESSIONS_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_UUIDEXPRESSIONS_H

#include "engine/sparqlExpressions/SparqlExpression.h"
#include "util/ChunkedForLoop.h"
#include "util/Random.h"
#include "util/UuidGenerator.h"

namespace sparqlExpression {
namespace detail::uuidExpression {

using LiteralOrIri = ad_utility::triple_component::LiteralOrIri;

inline constexpr auto fromLiteral = [](std::string_view str) {
  return LiteralOrIri{
      ad_utility::triple_component::Literal::literalWithNormalizedContent(str)};
};

inline constexpr auto fromIri = [](std::string_view str) {
  return LiteralOrIri{
      ad_utility::triple_component::Iri::fromStringRepresentation(
          absl::StrCat("<urn:uuid:"sv, str, ">"sv))};
};

inline constexpr auto litUuidKey = [](int64_t randId) {
  return absl::StrCat("STRUUID "sv, randId);
};

inline constexpr auto iriUuidKey = [](int64_t randId) {
  return absl::StrCat("UUID "sv, randId);
};

// With UuidExpressionImpl<fromIri, iriUuidKey>, the UUIDs are returned as an
// Iri object: <urn:uuid:b9302fb5-642e-4d3b-af19-29a8f6d894c9> (example). With
// UuidExpressionImpl<fromLiteral,, litUuidKey>, the UUIDs are returned as an
// Literal object: "73cd4307-8a99-4691-a608-b5bda64fb6c1" (example).
template <const auto& FuncConv, const auto& FuncKey>
class UuidExpressionImpl : public SparqlExpression {
 private:
  int64_t randId_ = ad_utility::FastRandomIntGenerator<int64_t>{}();

 public:
  ExpressionResult evaluate(EvaluationContext* context) const override {
    VectorWithMemoryLimit<IdOrLocalVocabEntry> result{context->_allocator};
    const size_t numElements = context->_endIndex - context->_beginIndex;
    result.reserve(numElements);
    ad_utility::UuidGenerator uuidGen;

    // As part of a GROUP BY (and outside of an aggregate) we only return one
    // value per group. Inside an aggregate we must still produce one value per
    // row, so that e.g. `COUNT(STRUUID())` counts the rows in the group.
    if (worksOnAggregatedData(context)) {
      return toIdOrLocalVocabEntry(FuncConv(uuidGen()),
                                   context->getLocalVocabContext());
    }

    ad_utility::chunkedForLoop<1000>(
        0, numElements,
        [&result, &uuidGen, context](size_t) {
          result.push_back(toIdOrLocalVocabEntry(
              FuncConv(uuidGen()), context->getLocalVocabContext()));
        },
        [context]() { context->cancellationHandle_->throwIfCancelled(); });
    return result;
  }

  std::string getCacheKey(
      [[maybe_unused]] const VariableToColumnMap& varColMap) const override {
    return FuncKey(randId_);
  }

  // UUID() / STRUUID() generate a fresh UUID on every invocation.
  bool isDeterministic() const override { return false; }

  // The result of `UUID`/`STRUUID` is always a defined value.
  bool isResultAlwaysDefined(const VariableToColumnMap&) const override {
    return true;
  }

 private:
  ql::span<SparqlExpression::Ptr> childrenImpl() override { return {}; }

  // The clone gets a new `randId_`, so that its values (and its cache key) are
  // independent of this expression, like for a newly parsed `UUID()`.
  Ptr cloneImpl(
      [[maybe_unused]] ExpressionCloneContext& context) const override {
    return std::make_unique<UuidExpressionImpl>();
  }
};

using UuidExpression = UuidExpressionImpl<fromIri, iriUuidKey>;
using StrUuidExpression = UuidExpressionImpl<fromLiteral, litUuidKey>;
}  //  namespace detail::uuidExpression

using UuidExpression = detail::uuidExpression::UuidExpression;
using StrUuidExpression = detail::uuidExpression::StrUuidExpression;

}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_UUIDEXPRESSIONS_H
