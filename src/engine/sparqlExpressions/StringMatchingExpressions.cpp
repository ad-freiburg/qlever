// Copyright 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

// The `STRSTARTS`, `STRENDS`, and `CONTAINS` expressions, which check whether a
// string contains another string at a certain position. They are split from
// `StringExpressions.cpp` to reduce the memory needed for compiling and
// statically analyzing a single translation unit.

#include "backports/StartsWithAndEndsWith.h"
#include "engine/sparqlExpressions/GuaranteedPrefix.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/NaryExpressionImpl.h"
#include "engine/sparqlExpressions/StringExpressionsHelper.h"

namespace sparqlExpression {
namespace detail::string_expressions {

// STRSTARTS
struct StrStartsImpl {
  Id operator()(std::string_view text, std::string_view pattern) const {
    return Id::makeFromBool(ql::starts_with(text, pattern));
  }
};

namespace {

// `STRSTARTS` with a constant prefix exploits it for prefiltering and for
// rejecting vocabulary entries via their `Id` (see `GuaranteedPrefix`).
CPP_template(typename NaryOperation)(requires isOperation<NaryOperation>)
class StrStartsExpressionImpl : public NaryExpression<NaryOperation> {
 private:
  using Base = NaryExpression<NaryOperation>;
  // `std::nullopt` unless the arguments are `?var` or `STR(?var)` and a
  // constant non-empty literal.
  std::optional<GuaranteedPrefix> prefix_;

 public:
  StrStartsExpressionImpl(SparqlExpression::Ptr child,
                          SparqlExpression::Ptr prefix)
      : Base{std::move(child), std::move(prefix)} {
    const auto& children = this->children();
    if (auto literal = getLiteralFromLiteralExpression(children[1].get())) {
      // The `StringValueGetter` also yields the content of an IRI, so IRIs can
      // match even without `STR()`.
      prefix_ = GuaranteedPrefix::fromChildOrNullopt(
          *children[0], std::string{literal->getContent()}, true, false);
    }
  }

  // Evaluate `STRSTARTS` on all values that are not rejected by
  // `GuaranteedPrefix::evaluateOrNullopt`.
  ExpressionResult evaluate(EvaluationContext* context) const override {
    if (!prefix_.has_value()) {
      return Base::evaluate(context);
    }
    // `STR()` does not change the result of the `StringValueGetter`, so it can
    // be applied to the `Id` directly.
    auto evaluateOnId = [context, &prefix = prefix_->prefix()](Id id) {
      auto string = StringValueGetter{}(id, context);
      return string.has_value() ? StrStartsImpl{}(string.value(), prefix)
                                : Id::makeUndefined();
    };
    auto result = prefix_->evaluateOrNullopt(*this, context, evaluateOnId);
    return result.has_value() ? std::move(result.value())
                              : Base::evaluate(context);
  }

  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      [[maybe_unused]] const LocalVocabContext& context,
      bool isNegated) const override {
    if (!prefix_.has_value()) {
      return {};
    }
    return prefix_->getPrefilterExpressionForMetadata(isNegated);
  }
};

}  // namespace

using StrStartsExpression = StrStartsExpressionImpl<
    Operation<2, FV<LiftStringFunction<StrStartsImpl>, StringValueGetter>>>;

// STRENDS
struct StrEndsImpl {
  Id operator()(std::string_view text, std::string_view pattern) const {
    return Id::makeFromBool(ql::ends_with(text, pattern));
  }
};

using StrEndsExpression =
    StringExpressionImpl<2, LiftStringFunction<StrEndsImpl>, StringValueGetter>;

// STRCONTAINS
struct ContainsImpl {
  Id operator()(std::string_view text, std::string_view pattern) const {
    return Id::makeFromBool(text.find(pattern) != std::string::npos);
  }
};

using ContainsExpression =
    StringExpressionImpl<2, LiftStringFunction<ContainsImpl>,
                         StringValueGetter>;

}  // namespace detail::string_expressions
using namespace detail::string_expressions;
using Expr = SparqlExpression::Ptr;

Expr makeStrStartsExpression(Expr child1, Expr child2) {
  return make<StrStartsExpression>(child1, child2);
}

Expr makeStrEndsExpression(Expr child1, Expr child2) {
  return make<StrEndsExpression>(child1, child2);
}

Expr makeContainsExpression(Expr child1, Expr child2) {
  return make<ContainsExpression>(child1, child2);
}

}  // namespace sparqlExpression
