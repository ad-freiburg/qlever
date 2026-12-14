//  Copyright 2023, University of Freiburg
//  Chair of Algorithms and Data Structures
//  Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//           Hannah Bast <bast@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_RANDOMEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_RANDOMEXPRESSION_H

#include "engine/sparqlExpressions/SparqlExpression.h"
#include "util/ChunkedForLoop.h"
#include "util/Random.h"

namespace sparqlExpression {

class RandomExpression : public SparqlExpression {
 private:
  // Unique random ID for this expression.
  int64_t randId = ad_utility::FastRandomIntGenerator<int64_t>{}();

 public:
  // Evaluate a Sparql expression.
  ExpressionResult evaluate(EvaluationContext* context) const override {
    VectorWithMemoryLimit<Id> result{context->_allocator};
    const size_t numElements = context->_endIndex - context->_beginIndex;
    result.reserve(numElements);
    ad_utility::RandomDoubleGenerator randDouble(0.0, 1.0);

    // As part of a GROUP BY (and outside of an aggregate) we only return one
    // value per group.
    if (worksOnAggregatedData(context)) {
      return Id::makeFromDouble(randDouble());
    }

    // 1000 is an arbitrarily chosen interval at which to check for
    // cancellation.
    ad_utility::chunkedForLoop<1000>(
        0, numElements,
        [&result, &randDouble](size_t) {
          result.push_back(Id::makeFromDouble(randDouble()));
        },
        [context]() { context->cancellationHandle_->throwIfCancelled(); });
    return result;
  }

  // Get a unique identifier for this expression, used as cache key.
  std::string getCacheKey(
      [[maybe_unused]] const VariableToColumnMap& varColMap) const override {
    return "RAND " + std::to_string(randId);
  }

  // RAND() produces a fresh random value on every invocation.
  bool isDeterministic() const override { return false; }

  // `RAND()` is always defined.
  bool isResultAlwaysDefined(const VariableToColumnMap&) const override {
    return true;
  }

 private:
  // Get the direct child expressions.
  ql::span<SparqlExpression::Ptr> childrenImpl() override { return {}; }

  // The clone gets a new `randId`, so that its values (and its cache key) are
  // independent of this expression, like for a newly parsed `RAND()`.
  Ptr cloneImpl(
      [[maybe_unused]] ExpressionCloneContext& context) const override {
    return std::make_unique<RandomExpression>();
  }
};

}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_RANDOMEXPRESSION_H
