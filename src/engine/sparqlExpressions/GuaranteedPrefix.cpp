// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/GuaranteedPrefix.h"

#include <absl/strings/str_cat.h>

#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"

namespace sparqlExpression::detail {

// _____________________________________________________________________________
std::optional<GuaranteedPrefix> GuaranteedPrefix::fromChildOrNullopt(
    const SparqlExpression& child, std::string prefix,
    bool irisCanMatchWithoutStr, bool caseInsensitive) {
  bool childIsStrExpression = child.isStrExpression();
  const auto* variableExpression = dynamic_cast<const VariableExpression*>(
      childIsStrExpression ? child.children()[0].get() : &child);
  if (!variableExpression || prefix.empty()) {
    return std::nullopt;
  }
  return GuaranteedPrefix{
      variableExpression->value(), std::move(prefix), childIsStrExpression,
      childIsStrExpression || irisCanMatchWithoutStr, caseInsensitive};
}

// _____________________________________________________________________________
std::optional<ExpressionResult> GuaranteedPrefix::evaluateOrNullopt(
    const SparqlExpression& expression, EvaluationContext* context,
    absl::FunctionRef<Id(Id)> evaluateOnId) const {
  if (expression.worksOnAggregatedData(context) ||
      !context->getColumnIndexForVariable(variable_).has_value()) {
    return std::nullopt;
  }
  const auto& vocab = context->_qec.getIndex().getVocab();
  const auto& localeManager = vocab.getLocaleManager();
  std::string_view prefix =
      caseInsensitive_
          ? localeManager.getLongestPrefixWithCaseInvariantSortKey(prefix_)
          : std::string_view{prefix_};
  if (prefix.empty()) {
    return std::nullopt;
  }
  // Because of contractions, the range of a single prefix may miss entries
  // that start with it, so use the union of the ranges of all the covering
  // prefixes (see `getPrefixesCoveringExtensions`).
  using PrefixRanges = std::decay_t<decltype(vocab)>::PrefixRanges;
  std::vector<PrefixRanges> literalRanges;
  std::vector<PrefixRanges> iriRanges;
  for (const auto& coveringPrefix :
       localeManager.getPrefixesCoveringExtensions(prefix)) {
    literalRanges.push_back(
        vocab.prefixRanges(absl::StrCat("\"", coveringPrefix)));
    if (irisCanMatch_) {
      iriRanges.push_back(
          vocab.prefixRanges(absl::StrCat("<", coveringPrefix)));
    }
  }
  auto isInNone = [](const std::vector<PrefixRanges>& ranges,
                     VocabIndex index) {
    return ql::ranges::none_of(ranges, [index](const PrefixRanges& range) {
      return range.contain(index);
    });
  };
  // All values that are not in the vocabulary (local vocab entries, encoded
  // IRIs, numbers, ...) are left to `evaluateOnId`.
  auto isRejected = [this, &vocab, &literalRanges, &iriRanges,
                     &isInNone](Id id) {
    // TODO<RobinTF> Handle encoded IRIs more efficiently
    if (id.getDatatype() != Datatype::VocabIndex) {
      return false;
    }
    auto index = id.getVocabIndex();
    if (vocab.isLiteral(index)) {
      return isInNone(literalRanges, index);
    }
    return irisCanMatch_ && vocab.isIri(index) && isInNone(iriRanges, index);
  };

  // TODO<#4114> With the codepoint order, the ranges contain exactly the
  // entries that start with the prefix, so `STRSTARTS` (and a `REGEX` that is
  // just `^prefix` without the `i` flag) is `true` for all entries in them
  // without evaluation.
  VectorWithMemoryLimit<Id> result{context->_allocator};
  result.reserve(context->size());
  for (Id id : makeGenerator(variable_, context->size(), context)) {
    result.push_back(isRejected(id) ? Id::makeFromBool(false)
                                    : evaluateOnId(id));
    context->cancellationHandle_->throwIfCancelled();
  }
  return ExpressionResult{std::move(result)};
}

// _____________________________________________________________________________
std::vector<PrefilterExprVariablePair>
GuaranteedPrefix::getPrefilterExpressionForMetadata(bool isNegated) const {
  if (isNegated || childIsStrExpression_) {
    return {};
  }
  std::vector<PrefilterExprVariablePair> prefilterVec;
  prefilterVec.emplace_back(
      std::make_unique<prefilterExpressions::PrefixRegexExpression>(
          TripleComponent::Literal::literalWithNormalizedContent(prefix_),
          false, caseInsensitive_),
      variable_);
  return prefilterVec;
}

}  // namespace sparqlExpression::detail
