// Copyright 2024, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Christoph Ullinger <ullingec@informatik.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_STDEVEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_STDEVEXPRESSION_H

#include <cmath>
#include <memory>
#include <variant>

#include "backports/functional.h"
#include "engine/sparqlExpressions/AggregateExpression.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionTypes.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "global/Id.h"

namespace sparqlExpression {

namespace detail {

/// The STDEV Expression

// Helper expression: The individual deviation squares. A DeviationExpression
// over X corresponds to the value (X - AVG(X))^2.
class DeviationExpression : public SparqlExpression {
 private:
  Ptr child_;

 public:
  explicit DeviationExpression(Ptr&& child) : child_{std::move(child)} {}

  // __________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext* context) const override;

  // __________________________________________________________________________
  AggregateStatus isAggregate() const override {
    return SparqlExpression::AggregateStatus::NoAggregate;
  }

  // __________________________________________________________________________
  [[nodiscard]] std::string getCacheKey(
      const VariableToColumnMap& varColMap) const override {
    return absl::StrCat("[ SQ.DEVIATION ]", child_->getCacheKey(varColMap));
  }

  [[nodiscard]] bool isDeterministic() const override {
    return child_->isDeterministic();
  }

 private:
  // _________________________________________________________________________
  ql::span<SparqlExpression::Ptr> childrenImpl() override {
    return {&child_, 1};
  }

  // ___________________________________________________________________________
  Ptr cloneImpl(ExpressionCloneContext& context) const override {
    return std::make_unique<DeviationExpression>(cloneChild(child_, context));
  }
};

// Separate subclass of AggregateOperation, that replaces its child with a
// DeviationExpression of this child. Everything else is left untouched.
template <typename AggregateOperation, typename FinalOperation = Identity>
class DeviationAggExpression
    : public AggregateExpression<AggregateOperation, FinalOperation> {
 public:
  // __________________________________________________________________________
  DeviationAggExpression(bool distinct, SparqlExpression::Ptr&& child,
                         AggregateOperation aggregateOp = AggregateOperation{})
      : AggregateExpression<AggregateOperation, FinalOperation>(
            distinct, std::make_unique<DeviationExpression>(std::move(child)),
            aggregateOp) {}
};

// The final operation for dividing by degrees of freedom and calculation square
// root after summing up the squared deviation
struct DivAndRoot {
  double operator()(double value, double degreesOfFreedom) const {
    if (degreesOfFreedom <= 0) {
      return 0.0;
    } else {
      return std::sqrt(value / degreesOfFreedom);
    }
  }
};

struct StdevFinalOperation {
  NumericValue operator()(const NumericValue& aggregation,
                          size_t numElements) const {
    return makeNumericExpressionForAggregate<DivAndRoot>()(
        aggregation, NumericValue{static_cast<double>(numElements) - 1});
  }
};

// The actual Standard Deviation Expression
// Mind the explicit instantiation of StdevExpressionBase in
// AggregateExpression.cpp
using StdevExpressionBase =
    DeviationAggExpression<AvgOperation, StdevFinalOperation>;
class StdevExpression : public StdevExpressionBase {
  using StdevExpressionBase::StdevExpressionBase;
  ValueId resultForEmptyGroup() const override { return Id::makeFromDouble(0); }

  // The constructor wraps the child in a `DeviationExpression`, so we pass the
  // clone of the child of the `DeviationExpression`.
  SparqlExpression::Ptr cloneImpl(
      ExpressionCloneContext& context) const override {
    const auto& deviationChildren = _child->children();
    AD_CORRECTNESS_CHECK(deviationChildren.size() == 1);
    return std::make_unique<StdevExpression>(
        _distinct, cloneChild(deviationChildren[0], context), _aggregateOp);
  }
};

}  // namespace detail

using detail::StdevExpression;

}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_STDEVEXPRESSION_H
