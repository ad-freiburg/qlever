// Copyright 2022 - 2026 The QLever Authors, in particular:
//
// 2022 - 2024 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2022 - 2024 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/RegexExpression.h"

#include <re2/re2.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "engine/sparqlExpressions/GuaranteedPrefix.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/PrefixMatchExpression.h"
#include "engine/sparqlExpressions/RegexHelpers.h"
#include "engine/sparqlExpressions/SimpleLiteralHelpers.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "engine/sparqlExpressions/StringExpressionsHelper.h"

using namespace std::literals;

namespace sparqlExpression::detail {

// Return the content of `expression` if it is a constant string literal, and
// `std::nullopt` otherwise. Note that the returned view points into the literal
// that is owned by `expression`, which therefore has to outlive it. In
// particular this must not be implemented via
// `getLiteralFromLiteralExpression`, which returns a copy of the literal.
std::optional<std::string_view> getConstantLiteralContent(
    const SparqlExpression& expression) {
  const auto* literalExpression =
      dynamic_cast<const StringLiteralExpression*>(&expression);
  if (!literalExpression) {
    return std::nullopt;
  }
  return literalExpression->value().getContent();
}

// _____________________________________________________________________________
void ensureIsValidRegexIfConstant(const SparqlExpression& expression) {
  if (auto regex = getConstantLiteralContent(expression)) {
    ensureIsValidRegex(regex.value());
  }
}

// _____________________________________________________________________________
void ensureIsValidFlagIfConstant(const SparqlExpression& expression) {
  if (auto flags = getConstantLiteralContent(expression)) {
    ensureIsValidRegexFlags(flags.value());
  }
}

// If the `regex` is `^` followed by characters without a special meaning
// (where special characters can be escaped by a backslash), return these
// characters. Return `std::nullopt` otherwise.
//
// NOTE: This decides for which regexes the range search of
// `PrefixMatchExpression` is used with the legacy order of the vocabulary (see
// `RegexExpression::legacyPrefixMatch_`). It must therefore not be changed.
static std::optional<std::string> getPrefixOfLegacyPrefixRegex(
    std::string regex) {
  if (!ql::starts_with(regex, '^')) {
    return std::nullopt;
  }
  bool escaped = false;
  // The positions of the backslashes that escape a special character.
  std::vector<size_t> escapePositions;
  for (size_t i = 1; i < regex.size(); i++) {
    if (regex[i] == '\\') {
      if (!escaped) {
        escapePositions.push_back(i);
      }
      // Correctly deal with consecutive backslashes.
      escaped = !escaped;
      continue;
    }
    char c = regex[i];
    constexpr std::string_view regexSpecialChars = "[]^$.|?*+()";
    bool isControlChar = regexSpecialChars.find(c) != std::string_view::npos;
    // An unescaped special character or an escaped other character (like
    // `\d`) is not part of a literal prefix.
    if (escaped != isControlChar) {
      return std::nullopt;
    }
    escaped = false;
  }
  for (auto it = escapePositions.rbegin(); it != escapePositions.rend(); ++it) {
    regex.erase(regex.begin() + *it);
  }
  // Also remove the leading `^`.
  regex.erase(regex.begin());
  return regex;
}

// Return true iff the `regex` is `^` followed by exactly the characters of
// the `literal`, where each character is either written as is or escaped by a
// backslash, and no character has a special meaning. For example,
// `^http://a\.b` for the literal `http://a.b`.
static bool isAnchoredLiteral(std::string_view regex,
                              std::string_view literal) {
  if (regex.empty() || regex[0] != '^') {
    return false;
  }
  regex.remove_prefix(1);
  static constexpr std::string_view specialChars = ".[]{}()*+?|^$";
  std::string unescaped;
  for (size_t i = 0; i < regex.size(); ++i) {
    char c = regex[i];
    if (c == '\\') {
      // An escaped letter or digit is a character class or an assertion.
      if (++i == regex.size() ||
          !std::ispunct(static_cast<unsigned char>(regex[i]))) {
        return false;
      }
      c = regex[i];
    } else if (specialChars.find(c) != std::string_view::npos) {
      return false;
    }
    unescaped.push_back(c);
  }
  return unescaped == literal;
}

// _____________________________________________________________________________
struct RegexImpl {
  Id operator()(const std::optional<std::string>& input,
                const std::shared_ptr<RE2>& pattern) const {
    if (!input.has_value() || !pattern) {
      return Id::makeUndefined();
    }
    // Check for invalid regexes.
    if (!pattern->ok()) {
      return Id::makeUndefined();
    }
    return Id::makeFromBool(RE2::PartialMatch(input.value(), *pattern));
  }
};

// The standard `REGEX` expression. It always evaluates the actual regex (via
// Google's RE2 library) by delegating to the string-expression machinery.
using RegexExpressionBase =
    string_expressions::StringExpressionImpl<2, RegexImpl, RegexValueGetter>;

// A constant regex with a guaranteed literal prefix (see
// `getLiteralPrefixOfRegex`), applied to a plain variable, optionally wrapped
// in `STR()` (see `getRegexPrefixInfo`).
struct RegexPrefixInfo {
  GuaranteedPrefix prefix_;
  // The regex as evaluated at runtime, with all flags (including `i`).
  std::shared_ptr<RE2> regex_;
  // True iff the regex is just `^prefix` without flags. Then it matches a
  // string iff the string starts with the prefix.
  bool isExactlyThePrefixCheck_;
};

// A `RegexExpressionBase` that additionally exploits a guaranteed literal
// prefix of the regex (e.g. `^prefix`) on a plain variable for prefiltering and
// for rejecting vocabulary entries via their `Id` (see `GuaranteedPrefix`).
class RegexExpression : public RegexExpressionBase {
 private:
  // See `RegexPrefixInfo`, `std::nullopt` if the regex has no guaranteed prefix
  // or is not applied to a plain variable.
  std::optional<RegexPrefixInfo> prefixInfo_;
  // If the regex is just `^prefix` without flags (see
  // `getPrefixOfLegacyPrefixRegex`), the range search for that prefix. With
  // the legacy order of the vocabulary, it is used instead of the actual
  // regex. It is fast, but it also matches strings that only start with the
  // prefix on the primary level of the collation (for example, "Ábc" for
  // `^abc`).
  //
  // TODO: Evaluate the actual regex also with the legacy order. This makes the
  // result correct, but regexes with many matches become slower.
  std::unique_ptr<PrefixMatchExpression> legacyPrefixMatch_;

 public:
  RegexExpression(Ptr child, Ptr regex,
                  std::optional<RegexPrefixInfo> prefixInfo,
                  std::unique_ptr<PrefixMatchExpression> legacyPrefixMatch)
      : RegexExpressionBase(std::move(child), std::move(regex)),
        prefixInfo_{std::move(prefixInfo)},
        legacyPrefixMatch_{std::move(legacyPrefixMatch)} {}

  // Evaluate the actual regex on all values that are not rejected by
  // `GuaranteedPrefix::evaluateOrNullopt`.
  ExpressionResult evaluate(EvaluationContext* context) const override {
    if (legacyPrefixMatch_ && context->_qec.getIndex()
                                  .getVocab()
                                  .getCaseComparator()
                                  .usesLegacyVocabularyOrder()) {
      // NOTE: A `GROUP BY` can replace the expression of the variable among
      // the children of this expression, so use that one.
      const SparqlExpression& child = *children()[0];
      return legacyPrefixMatch_->evaluateForChild(
          child.isStrExpression() ? *child.children()[0] : child, context);
    }
    if (!prefixInfo_.has_value()) {
      return RegexExpressionBase::evaluate(context);
    }
    const RegexPrefixInfo& info = prefixInfo_.value();
    // The same value getters as in `StringExpressionImpl`.
    auto evaluateOnId = [context, &info](Id id) {
      return RegexImpl{}(info.prefix_.childIsStrExpression()
                             ? StringValueGetter{}(id, context)
                             : LiteralFromIdGetter{}(id, context),
                         info.regex_);
    };
    auto result = info.prefix_.evaluateOrNullopt(*this, context, evaluateOnId,
                                                 info.isExactlyThePrefixCheck_);
    return result.has_value() ? std::move(result.value())
                              : RegexExpressionBase::evaluate(context);
  }

  // NOTE: `legacyPrefixMatch_` is not among the children of this expression,
  // but it must also know whether it is inside an aggregate.
  void setIsInsideAggregate() override {
    RegexExpressionBase::setIsInsideAggregate();
    if (legacyPrefixMatch_) {
      legacyPrefixMatch_->setIsInsideAggregate();
    }
  }

  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      const LocalVocabContext& context, bool isNegated) const override {
    // NOTE: On `STR(?var)`, the range search has no prefilter. The one from
    // below is used instead, which keeps all blocks with values from the
    // ranges of the range search, provided that both use the same prefix
    // (they differ for a regex like `^a{2}`).
    if (legacyPrefixMatch_ && context.hasLegacyVocabularyOrder()) {
      // NOTE: There is no `prefixInfo_` for the empty prefix (the regex `^`).
      if (!prefixInfo_.has_value() ||
          !prefixInfo_->prefix_.childIsStrExpression()) {
        return legacyPrefixMatch_->getPrefilterExpressionForMetadata(context,
                                                                     isNegated);
      }
      const GuaranteedPrefix& prefix = prefixInfo_->prefix_;
      if (prefix.prefix() != legacyPrefixMatch_->prefix()) {
        return {};
      }
    }
    if (!prefixInfo_.has_value()) {
      return {};
    }
    return prefixInfo_->prefix_.getPrefilterExpressionForMetadata(
        isNegated, prefixInfo_->isExactlyThePrefixCheck_ &&
                       !context.hasLegacyVocabularyOrder());
  }

  // If we know a guaranteed prefix, assume that only 10^-k entries remain,
  // where k is the length of that prefix, and cap to reasonable maximal values
  // to prevent numerical stability problems.
  //
  // NOTE: In general, each input row has to be looked at, so the cost includes
  // the full input size. Only for a regex that is just `^prefix`, the result
  // for an input that is sorted by the variable is computed by binary search
  // (with the legacy order by `legacyPrefixMatch_`, otherwise by
  // `GuaranteedPrefix::evaluateWithExactRanges`).
  Estimates getEstimatesForFilterExpression(
      const LocalVocabContext& context, uint64_t inputSize,
      const std::optional<Variable>& firstSortedVariable) const override {
    if (legacyPrefixMatch_) {
      return legacyPrefixMatch_->getEstimatesForFilterExpression(
          context, inputSize, firstSortedVariable);
    }
    // NOTE: A small size estimate makes the query planner evaluate the filter
    // early, on many rows. Do not use it for a case-insensitive regex with the
    // legacy order, where the regex is evaluated on each of these rows (with
    // the other orders, most rows are rejected by their `Id`).
    if (!prefixInfo_.has_value() || (prefixInfo_->prefix_.isCaseInsensitive() &&
                                     context.hasLegacyVocabularyOrder())) {
      return RegexExpressionBase::getEstimatesForFilterExpression(
          context, inputSize, firstSortedVariable);
    }
    double reductionFactor =
        std::pow(10, std::min<size_t>(8, prefixInfo_->prefix_.prefix().size()));
    size_t sizeEstimate = inputSize / static_cast<size_t>(reductionFactor);
    return {sizeEstimate, sizeEstimate + inputSize};
  }
};

// Return the regex that the `regex` expression will evaluate to, with the
// `flags` (which may be `nullptr` if the `REGEX` call has no third argument)
// merged into it as at runtime, but without the flags in `flagsToDrop`. Return
// `std::nullopt` if either of them is not a constant literal or if the flags
// are invalid.
std::optional<std::string> getConstantRegexWithFlags(
    const SparqlExpression& regex, const SparqlExpression* flags,
    std::string_view flagsToDrop = "") {
  auto regexString = getConstantLiteralContent(regex);
  if (!regexString.has_value()) {
    return std::nullopt;
  }
  if (flags == nullptr) {
    return std::string{regexString.value()};
  }
  auto flagsString = getConstantLiteralContent(*flags);
  if (!flagsString.has_value()) {
    return std::nullopt;
  }
  std::string keptFlags;
  for (char flag : flagsString.value()) {
    if (flagsToDrop.find(flag) == std::string_view::npos) {
      keptFlags.push_back(flag);
    }
  }
  return mergeFlagsIntoRegex(std::string{regexString.value()}, keptFlags);
}

// Return the regex from which the prefix for the prefiltering is derived (see
// `getConstantRegexWithFlags`). The result must only be used for that purpose,
// as the case-insensitivity flag is deliberately dropped from it (see below),
// so it is *not* equivalent to the regex that is evaluated at runtime.
//
// Merging the flags exactly as `MergeFlagsIntoRegex` does at runtime means that
// RE2, and not this code, decides what they mean. In particular the `m` flag,
// which lets `^` match after every newline and hence makes prefiltering
// unsound, is handled correctly for free.
//
// The only flag that is treated specially is `i`, which is dropped: every value
// that the case-insensitive regex matches is a case variant of a value that the
// case-sensitive regex matches. Keeping the flag would yield no prefix at all,
// as the bounds that RE2 reports for `(?i:^abc)` are "ABC" and "abc", which
// have no common prefix. The prefix is then only guaranteed up to case, which
// `GuaranteedPrefix` accounts for (see `hasCaseInsensitiveFlag`).
std::optional<std::string> getConstantRegexForPrefiltering(
    const SparqlExpression& regex, const SparqlExpression* flags) {
  return getConstantRegexWithFlags(regex, flags, "i");
}

// Return true iff `flags` (which may be `nullptr`) is a constant that contains
// the `i` flag, which `getConstantRegexForPrefiltering` drops.
bool hasCaseInsensitiveFlag(const SparqlExpression* flags) {
  if (flags == nullptr) {
    return false;
  }
  auto flagsString = getConstantLiteralContent(*flags);
  return flagsString.has_value() &&
         flagsString.value().find('i') != std::string_view::npos;
}

// If `string` is a plain variable (optionally wrapped in `STR()`) and `regex`
// is a constant regex (see `getConstantRegexForPrefiltering`) with a guaranteed
// literal prefix (see `getLiteralPrefixOfRegex`), return the corresponding
// `RegexPrefixInfo`. Return `std::nullopt` otherwise.
std::optional<RegexPrefixInfo> getRegexPrefixInfo(
    const SparqlExpression& string, const SparqlExpression& regex,
    const SparqlExpression* flags) {
  auto constantRegex = getConstantRegexForPrefiltering(regex, flags);
  auto runtimeRegex = getConstantRegexWithFlags(regex, flags);
  if (!constantRegex.has_value() || !runtimeRegex.has_value()) {
    return std::nullopt;
  }
  // Without `STR()`, the regex yields UNDEF (not `false`) for an IRI, but it
  // is evaluated on the content of a literal with a datatype (see
  // `LiteralFromIdGetter`).
  auto prefix = GuaranteedPrefix::fromChildOrNullopt(
      string, getLiteralPrefixOfRegex(constantRegex.value()), false, true,
      hasCaseInsensitiveFlag(flags));
  if (!prefix.has_value()) {
    return std::nullopt;
  }
  bool isExactlyThePrefixCheck =
      flags == nullptr &&
      isAnchoredLiteral(constantRegex.value(), prefix.value().prefix());
  // Compile the regex the same way as `RegexValueGetter`.
  return RegexPrefixInfo{
      std::move(prefix.value()),
      std::make_shared<RE2>(runtimeRegex.value(), RE2::Quiet),
      isExactlyThePrefixCheck};
}

}  // namespace sparqlExpression::detail

namespace sparqlExpression {

// _____________________________________________________________________________
SparqlExpression::Ptr makeRegexExpression(SparqlExpression::Ptr string,
                                          SparqlExpression::Ptr regex,
                                          SparqlExpression::Ptr flags) {
  // The pattern has to be a simple literal, no matter what the other arguments
  // look like.
  if (auto literal = detail::getLiteralFromLiteralExpression(regex.get())) {
    detail::ensureIsSimpleLiteral(literal.value(), "REGEX");
  }
  detail::ensureIsValidRegexIfConstant(*regex);
  // Compute the prefix information (if the regex is a prefix regex) before the
  // arguments are moved into the expression below. The actual regex is always
  // evaluated by `RegexExpression`; the prefix only restricts which blocks and
  // values it is evaluated on.
  auto prefixInfo = detail::getRegexPrefixInfo(*string, *regex, flags.get());
  // The range search that replaces the regex with the legacy order of the
  // vocabulary (see `RegexExpression::legacyPrefixMatch_`). It gets a copy of
  // the variable (in `STR()` if the first argument is).
  std::unique_ptr<PrefixMatchExpression> legacyPrefixMatch;
  // NOTE: Do not require `prefixInfo` here. It does not exist for the empty
  // prefix (the regex `^`), for which the range search consists of all
  // literals (and, with `STR()`, all IRIs).
  bool stringIsStrExpression = string->isStrExpression();
  const auto* variableExpression = dynamic_cast<const VariableExpression*>(
      stringIsStrExpression ? string->children()[0].get() : string.get());
  if (!flags && variableExpression) {
    auto regexString = detail::getConstantLiteralContent(*regex);
    auto prefix = regexString.has_value()
                      ? detail::getPrefixOfLegacyPrefixRegex(
                            std::string{regexString.value()})
                      : std::nullopt;
    if (prefix.has_value()) {
      const Variable& variable = variableExpression->value();
      SparqlExpression::Ptr child =
          std::make_unique<VariableExpression>(variable);
      if (stringIsStrExpression) {
        child = makeStrExpression(std::move(child));
      }
      legacyPrefixMatch = std::make_unique<PrefixMatchExpression>(
          std::move(child), std::move(prefix.value()), variable);
    }
  }
  if (flags) {
    if (auto literal = detail::getLiteralFromLiteralExpression(flags.get())) {
      detail::ensureIsSimpleLiteral(literal.value(), "REGEX");
    }
    detail::ensureIsValidFlagIfConstant(*flags);
    // Merge the flags into the regex, which turns it into an expression that is
    // no longer a plain string literal (hence the prefiltering above).
    regex = makeMergeRegexPatternAndFlagsExpression(std::move(regex),
                                                    std::move(flags));
  }
  return std::make_unique<detail::RegexExpression>(
      std::move(string), std::move(regex), std::move(prefixInfo),
      std::move(legacyPrefixMatch));
}

}  // namespace sparqlExpression
