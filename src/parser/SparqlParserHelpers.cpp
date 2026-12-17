//  Copyright 2022-2025, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include "parser/SparqlParserHelpers.h"

#include <charconv>
#include <ctre-unicode.hpp>

#include "util/StringUtils.h"

namespace sparqlParserHelpers {
using std::string;

namespace detail {
// CTRE regex pattern for C++17 compatibility
constexpr ctll::fixed_string unicodeEscapeRegex =
    R"(\\U[0-9A-Fa-f]{8}|\\u[0-9A-Fa-f]{4})";
}  // namespace detail

// _____________________________________________________________________________
ParserAndVisitor::ParserAndVisitor(
    UnescapedInput input, ad_utility::BlankNodeManager* blankNodeManager,
    const EncodedIriManager* encodedIriManager, qlever::Allocator<Id> allocator,
    SparqlParserSettings settings,
    std::optional<ParsedQuery::DatasetClauses> datasetClauses,
    SparqlQleverVisitor::DisableSomeChecksOnlyForTesting disableSomeChecks)
    : Base{std::move(input.input_),
           SparqlQleverVisitor{blankNodeManager,
                               encodedIriManager,
                               std::move(allocator),
                               settings,
                               {},
                               std::move(datasetClauses),
                               disableSomeChecks}} {
  if (input.warning_.has_value()) {
    visitor_.addWarningForEveryOperation(std::move(input.warning_.value()));
  }
}

// _____________________________________________________________________________
ParserAndVisitor::ParserAndVisitor(
    ad_utility::BlankNodeManager* blankNodeManager,
    const EncodedIriManager* encodedIriManager, qlever::Allocator<Id> allocator,
    SparqlParserSettings settings, std::string input,
    std::optional<ParsedQuery::DatasetClauses> datasetClauses,
    SparqlQleverVisitor::DisableSomeChecksOnlyForTesting disableSomeChecks)
    : ParserAndVisitor{unescapeUnicodeSequences(std::move(input)),
                       blankNodeManager,
                       encodedIriManager,
                       std::move(allocator),
                       settings,
                       std::move(datasetClauses),
                       disableSomeChecks} {}

// _____________________________________________________________________________
ParserAndVisitor::ParserAndVisitor(
    ad_utility::BlankNodeManager* blankNodeManager,
    const EncodedIriManager* encodedIriManager, qlever::Allocator<Id> allocator,
    SparqlParserSettings settings, std::string input,
    SparqlQleverVisitor::PrefixMap prefixes,
    std::optional<ParsedQuery::DatasetClauses> datasetClauses,
    SparqlQleverVisitor::DisableSomeChecksOnlyForTesting disableSomeChecks)
    : ParserAndVisitor{blankNodeManager,     encodedIriManager,
                       std::move(allocator), settings,
                       std::move(input),     std::move(datasetClauses),
                       disableSomeChecks} {
  visitor_.setPrefixMapManually(std::move(prefixes));
}

// _____________________________________________________________________________
ParserAndVisitor::UnescapedInput ParserAndVisitor::unescapeUnicodeSequences(
    std::string input) {
  std::string_view view{input};
  std::string output;
  bool noEscapeSequenceFound = true;
  size_t lastPos = 0;
  uint32_t highSurrogate = 0;
  bool containsSurrogatePair = false;

  // The UTF-16 surrogate ranges and the combination of a surrogate pair into a
  // supplementary codepoint. This is plain arithmetic, so this function works
  // identically with and without ICU.
  auto isHighSurrogate = [](uint32_t c) { return c >= 0xD800 && c <= 0xDBFF; };
  auto isLowSurrogate = [](uint32_t c) { return c >= 0xDC00 && c <= 0xDFFF; };
  auto combineSurrogates = [](uint32_t high, uint32_t low) {
    return ((high - 0xD800) << 10) + (low - 0xDC00) + 0x10000;
  };

  auto throwError = [](bool condition, std::string_view message) {
    if (!condition) {
      throw InvalidSparqlQueryException{
          absl::StrCat("Error in unicode escape sequence. ", message)};
    }
  };

  for (const auto& match : ctre::search_all<detail::unicodeEscapeRegex>(view)) {
    if (noEscapeSequenceFound) {
      output.reserve(input.size());
      noEscapeSequenceFound = false;
    }
    auto inBetweenPart =
        view.substr(lastPos, match.data() - (view.data() + lastPos));

    throwError(
        inBetweenPart.empty() || highSurrogate == 0,
        "A high surrogate must be directly followed by a low surrogate.");

    output += inBetweenPart;
    lastPos = match.data() + match.size() - view.data();

    auto hexValue = match.to_view();
    hexValue.remove_prefix(std::string_view{"\\U"}.size());

    uint32_t codePoint = 0;
    auto result = std::from_chars(
        hexValue.data(), hexValue.data() + hexValue.size(), codePoint, 16);
    AD_CORRECTNESS_CHECK(result.ec == std::errc{});
    AD_CORRECTNESS_CHECK(
        hexValue.size() == 8 || hexValue.size() == 4,
        "Unicode escape sequences must be either 8 or 4 characters long.");

    bool isFullCodePoint = hexValue.size() == 8;

    // See https://symbl.cc/en/unicode/blocks/high-surrogates/ for more
    // information.
    if (isHighSurrogate(codePoint)) {
      throwError(!isFullCodePoint,
                 "Surrogates should not be encoded as full code points.");
      throwError(
          highSurrogate == 0,
          "A high surrogate cannot be followed by another high surrogate.");
      highSurrogate = codePoint;
      continue;
    } else if (isLowSurrogate(codePoint)) {
      throwError(!isFullCodePoint,
                 "Surrogates should not be encoded as full code points.");
      throwError(highSurrogate != 0,
                 "A low surrogate cannot be the first surrogate.");
      codePoint = combineSurrogates(highSurrogate, codePoint);
      highSurrogate = 0;
      containsSurrogatePair = true;
    } else {
      throwError(
          highSurrogate == 0,
          "A high surrogate cannot be followed by a regular code point.");
    }

    ad_utility::utf8EncodeCodepoint(codePoint, output);
  }

  // Avoid redundant copy if no escape sequences were found.
  if (noEscapeSequenceFound) {
    return {std::move(input), std::nullopt};
  }

  throwError(highSurrogate == 0,
             "A high surrogate must be followed by a low surrogate.");

  output += view.substr(lastPos);
  std::optional<std::string> warning;
  if (containsSurrogatePair) {
    warning =
        "The query contains a UTF-16 surrogate pair encoded as two \\u escape "
        "sequences, which the SPARQL 1.2 standard forbids. Use a single "
        "\\UXXXXXXXX escape sequence or plain UTF-8 instead.";
  }
  return {std::move(output), std::move(warning)};
}
}  // namespace sparqlParserHelpers
