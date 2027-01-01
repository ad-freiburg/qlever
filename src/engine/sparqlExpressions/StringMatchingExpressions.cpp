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

// STRSTARTS, as defined in section 17.4.3.6 of the SPARQL 1.1 standard: both
// arguments have to be argument-compatible string literals (see
// `areArgumentCompatible`), otherwise the result is UNDEF. In particular, an
// IRI only matches inside of `STR()`.
struct StrStartsImpl {
  using Literal = ad_utility::triple_component::Literal;
  Id operator()(const std::optional<Literal>& text,
                const std::optional<Literal>& pattern) const {
    if (!text.has_value() || !pattern.has_value() ||
        !areArgumentCompatible(text.value(), pattern.value())) {
      return Id::makeUndefined();
    }
    return Id::makeFromBool(ql::starts_with(text.value().getContent(),
                                            pattern.value().getContent()));
  }
};

// The second argument is never affected by a `STR()` around the first one.
using StrStartsExpressionBase =
    LiteralExpressionImpl<2, StrStartsImpl,
                          LiteralValueGetterWithoutStrFunction>;

namespace {

// `STRSTARTS` with a constant prefix exploits it for prefiltering and for
// rejecting vocabulary entries via their `Id` (see `GuaranteedPrefix`).
class StrStartsExpression : public StrStartsExpressionBase {
 private:
  // `std::nullopt` unless the arguments are `?var` or `STR(?var)` and a
  // constant non-empty simple literal (see `makeStrStartsExpression`).
  std::optional<GuaranteedPrefix> prefix_;
  // The same for the prefilter, but also for a pattern with a language tag.
  // For such a pattern, a value outside of the range of the prefix yields
  // `false` or UNDEF, which is all the same for the blocks to skip.
  std::optional<GuaranteedPrefix> prefixForPrefilter_;

 public:
  StrStartsExpression(Ptr child, Ptr pattern,
                      std::optional<GuaranteedPrefix> prefix,
                      std::optional<GuaranteedPrefix> prefixForPrefilter)
      : StrStartsExpressionBase{std::move(child), std::move(pattern)},
        prefix_{std::move(prefix)},
        prefixForPrefilter_{std::move(prefixForPrefilter)} {}

  // Evaluate `STRSTARTS` on all values that are not rejected by
  // `GuaranteedPrefix::evaluateOrNullopt`.
  ExpressionResult evaluate(EvaluationContext* context) const override {
    if (!prefix_.has_value()) {
      return StrStartsExpressionBase::evaluate(context);
    }
    // The same value getters as in `LiteralExpressionImpl`. The pattern is a
    // simple literal, so it is compatible with every string literal.
    auto evaluateOnId = [context, this](Id id) {
      auto text = prefix_->childIsStrExpression()
                      ? LiteralValueGetterWithStrFunction{}(id, context)
                      : LiteralValueGetterWithoutStrFunction{}(id, context);
      return text.has_value()
                 ? Id::makeFromBool(ql::starts_with(text.value().getContent(),
                                                    prefix_->prefix()))
                 : Id::makeUndefined();
    };
    auto result =
        prefix_->evaluateOrNullopt(*this, context, evaluateOnId, true);
    return result.has_value() ? std::move(result.value())
                              : StrStartsExpressionBase::evaluate(context);
  }

  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      const LocalVocabContext& context, bool isNegated) const override {
    if (!prefixForPrefilter_.has_value()) {
      return {};
    }
    // NOTE: With the legacy order, the ranges of the prefix are not exact, so
    // skipping blocks for the negation can miss results (for example, "abc"
    // for the prefix "A"). It is kept for `?var` for now, because it has
    // always been done and it is what makes the negation fast there.
    return prefixForPrefilter_->getPrefilterExpressionForMetadata(
        isNegated, !context.hasLegacyVocabularyOrder() ||
                       !prefixForPrefilter_->childIsStrExpression());
  }
};

}  // namespace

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
  // Computed before the arguments are moved into the expression, which removes
  // a `STR()` around `child1`. Only a simple literal as the pattern is
  // compatible with every string literal, so that a value outside of the range
  // of the prefix yields `false` (see `StrStartsImpl`).
  std::optional<detail::GuaranteedPrefix> prefix;
  std::optional<detail::GuaranteedPrefix> prefixForPrefilter;
  auto pattern = detail::getLiteralFromLiteralExpression(child2.get());
  if (pattern.has_value() && !pattern->hasDatatype()) {
    // Without `STR()`, an IRI and a literal with a datatype yield UNDEF (not
    // `false`).
    auto makePrefix = [&child1, &pattern]() {
      return detail::GuaranteedPrefix::fromChildOrNullopt(
          *child1, std::string{pattern->getContent()}, false, false, false);
    };
    prefixForPrefilter = makePrefix();
    if (!pattern->hasLanguageTag()) {
      prefix = makePrefix();
    }
  }
  return std::make_unique<StrStartsExpression>(
      std::move(child1), std::move(child2), std::move(prefix),
      std::move(prefixForPrefilter));
}

Expr makeStrEndsExpression(Expr child1, Expr child2) {
  return make<StrEndsExpression>(child1, child2);
}

Expr makeContainsExpression(Expr child1, Expr child2) {
  return make<ContainsExpression>(child1, child2);
}

}  // namespace sparqlExpression
