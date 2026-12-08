// Copyright 2022 - 2024
// University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>

#include "engine/sparqlExpressions/RegexExpression.h"

#include <re2/re2.h>

#include "backports/StartsWithAndEndsWith.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/PrefixMatchExpression.h"
#include "engine/sparqlExpressions/RegexHelpers.h"
#include "engine/sparqlExpressions/SimpleLiteralHelpers.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "engine/sparqlExpressions/StringExpressionsHelper.h"

using namespace std::literals;

namespace sparqlExpression::detail {

// _____________________________________________________________________________
void ensureIsValidRegexIfConstant(const SparqlExpression& expression) {
  if (const auto* stringLiteralExpression =
          dynamic_cast<const StringLiteralExpression*>(&expression)) {
    ensureIsValidRegex(stringLiteralExpression->value().getContent());
  }
}

// _____________________________________________________________________________
void ensureIsValidFlagIfConstant(const SparqlExpression& expression) {
  if (const auto* stringLiteralExpression =
          dynamic_cast<const StringLiteralExpression*>(&expression)) {
    ensureIsValidRegexFlags(stringLiteralExpression->value().getContent());
  }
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

using RegexExpression =
    string_expressions::StringExpressionImpl<2, RegexImpl, RegexValueGetter>;

// _____________________________________________________________________________
std::optional<std::string> getPrefixRegex(std::string regex) {
  if (!ql::starts_with(regex, '^')) {
    return std::nullopt;
  }
  // Check if we can use the more efficient prefix filter instead
  // of an expensive regex filter.
  bool escaped = false;

  // Positions of backslashes that are used for escaping within the regex. These
  // have to be removed if the regex is simply a prefix filter.
  std::vector<size_t> escapePositions;

  // Check if the regex is only a prefix regex or also contains other special
  // regex characters that are not properly escaped.
  for (size_t i = 1; i < regex.size(); i++) {
    if (regex[i] == '\\') {
      if (!escaped) {
        escapePositions.push_back(i);
      }
      escaped = !escaped;  // correctly deal with consecutive backslashes
      continue;
    }
    char c = regex[i];
    constexpr std::string_view regexSpecialChars = "[]^$.|?*+()";
    bool isControlChar = regexSpecialChars.find(c) != std::string_view::npos;
    if (!escaped && isControlChar) {
      return std::nullopt;
    } else if (escaped && !isControlChar) {
      // The regex contains an escape of a non-special char (e.g. `\d`).
      // This is a valid regex feature (handled by RE2 in the general path),
      // but it is not expressible as a simple prefix filter, so bail out.
      return std::nullopt;
    }
    escaped = false;
  }
  // There are no regex special chars apart from the leading '^'
  // so we can use a prefix filter.

  // we have to remove the escaping backslashes
  for (auto it = escapePositions.rbegin(); it != escapePositions.rend(); ++it) {
    regex.erase(regex.begin() + *it);
  }
  // also remove the leading "^".
  regex.erase(regex.begin());
  return regex;
}

// Check if `string` and `regex` allow for the prefix regex optimization. If
// this is the case, return a `PrefixMatchExpression` (and move `string` into
// it), otherwise return `nullptr`.
SparqlExpression::Ptr makePrefixMatchExpressionIfPossible(
    SparqlExpression::Ptr& string, const SparqlExpression& regex) {
  ensureIsValidRegexIfConstant(regex);
  const auto* variableExpression = dynamic_cast<const VariableExpression*>(
      string->isStrExpression() ? string->children()[0].get() : string.get());
  if (!variableExpression) {
    return nullptr;
  }
  const auto* stringLiteralExpression =
      dynamic_cast<const StringLiteralExpression*>(&regex);
  if (!stringLiteralExpression) {
    return nullptr;
  }
  const auto& stringLiteral = stringLiteralExpression->value();
  ensureIsSimpleLiteral(stringLiteral, "REGEX");
  auto prefix = getPrefixRegex(std::string{stringLiteral.getContent()});
  if (!prefix.has_value()) {
    return nullptr;
  }
  return std::make_unique<PrefixMatchExpression>(std::move(string),
                                                 std::move(prefix.value()),
                                                 variableExpression->value());
}

}  // namespace sparqlExpression::detail

namespace sparqlExpression {

// _____________________________________________________________________________
SparqlExpression::Ptr makeRegexExpression(SparqlExpression::Ptr string,
                                          SparqlExpression::Ptr regex,
                                          SparqlExpression::Ptr flags) {
  if (flags) {
    if (auto* stringLiteralExpression =
            dynamic_cast<const StringLiteralExpression*>(flags.get())) {
      detail::ensureIsSimpleLiteral(stringLiteralExpression->value(), "REGEX");
    }
    detail::ensureIsValidRegexIfConstant(*regex);
    detail::ensureIsValidFlagIfConstant(*flags);
    regex = makeMergeRegexPatternAndFlagsExpression(std::move(regex),
                                                    std::move(flags));
  } else if (auto prefixExpression =
                 detail::makePrefixMatchExpressionIfPossible(string, *regex)) {
    return prefixExpression;
  } else {
    detail::ensureIsValidRegexIfConstant(*regex);
  }
  return std::make_unique<detail::RegexExpression>(std::move(string),
                                                   std::move(regex));
}

}  // namespace sparqlExpression
