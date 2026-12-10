// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>
//          Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#include "util/http/UrlParser.h"

#include <absl/strings/ascii.h>

#include "util/StringUtils.h"

using namespace ad_utility::url_parser;

// _____________________________________________________________________________
std::optional<std::string> ad_utility::url_parser::getParameterCheckAtMostOnce(
    const ParamValueMap& map, std::string_view key) {
  if (!map.contains(key)) {
    return std::nullopt;
  }
  auto& value = map.at(key);
  if (value.size() != 1) {
    throw std::runtime_error(
        absl::StrCat("Parameter \"", key,
                     "\" must be given exactly once. Is: ", value.size()));
  }
  return value.front();
}

// _____________________________________________________________________________
std::optional<std::string> ad_utility::url_parser::checkParameter(
    const ParamValueMap& parameters, std::string_view key,
    std::optional<std::string> value) {
  const auto param = getParameterCheckAtMostOnce(parameters, key);
  if (!param.has_value()) {
    return std::nullopt;
  }
  std::string parameterValue = param.value();

  // If no value is given, return the parameter's value. If value is given, but
  // not equal to the parameter's value, return `std::nullopt`.
  if (value == std::nullopt) {
    value = parameterValue;
  } else if (value != parameterValue) {
    return std::nullopt;
  }
  return value;
}

// _____________________________________________________________________________
ParsedUrl ad_utility::url_parser::parseRequestTarget(std::string_view target) {
  auto urlResult = boost::urls::parse_origin_form(target);
  if (urlResult.has_error()) {
    throw std::runtime_error(
        absl::StrCat("Failed to parse URL: \"", target, "\"."));
  }
  boost::url url = urlResult.value();

  return {url.path(), std::string{url.encoded_path()},
          paramsToMap(url.params())};
}

namespace {
// Return true iff `codepoint` is allowed in an IRI outside of the query (the
// `ucschar` rule of RFC 3987, section 2.2), and is not one of the
// bidirectional formatting characters, which must not appear in an IRI (RFC
// 3987, section 4.1).
bool isAllowedNonAsciiIriCodepoint(uint32_t codepoint) {
  bool isUcschar = (codepoint >= 0xA0 && codepoint <= 0xD7FF) ||
                   (codepoint >= 0xF900 && codepoint <= 0xFDCF) ||
                   (codepoint >= 0xFDF0 && codepoint <= 0xFFEF) ||
                   // From U+10000 to U+EFFFD, all codepoints except the last
                   // two of each plane (U+xFFFE and U+xFFFF).
                   (codepoint >= 0x10000 && codepoint <= 0xEFFFD &&
                    (codepoint & 0xFFFF) <= 0xFFFD);
  bool isBidiFormattingCharacter = codepoint == 0x200E || codepoint == 0x200F ||
                                   (codepoint >= 0x202A && codepoint <= 0x202E);
  return isUcschar && !isBidiFormattingCharacter;
}

// If `s` starts with a percent-encoding (`%` followed by two hex digits),
// return the encoded octet, else `std::nullopt`.
std::optional<unsigned char> decodePercentEncoding(std::string_view s) {
  if (s.size() < 3 || s[0] != '%' || !absl::ascii_isxdigit(s[1]) ||
      !absl::ascii_isxdigit(s[2])) {
    return std::nullopt;
  }
  auto hexValue = [](char c) {
    return absl::ascii_isdigit(c) ? c - '0' : absl::ascii_tolower(c) - 'a' + 10;
  };
  return static_cast<unsigned char>(hexValue(s[1]) * 16 + hexValue(s[2]));
}
}  // namespace

// _____________________________________________________________________________
std::string ad_utility::url_parser::uriToIri(std::string_view uri) {
  static constexpr size_t encodingLength = std::string_view{"%XX"}.size();
  std::string result;
  result.reserve(uri.size());
  // The octets of the current run of consecutive percent-encodings of non-ASCII
  // octets, which starts at `runStart` in `uri`. A UTF-8 sequence can span
  // several percent-encodings, so these are only decoded once the run is
  // complete.
  std::string nonAsciiOctets;
  size_t runStart = 0;
  auto appendNonAsciiOctets = [&result, &nonAsciiOctets, &runStart, uri]() {
    std::string_view remaining = nonAsciiOctets;
    // The percent-encodings of the `remaining` octets in `uri`.
    std::string_view remainingEncoded =
        uri.substr(runStart, nonAsciiOctets.size() * encodingLength);
    while (!remaining.empty()) {
      auto decoded = ad_utility::decodeUtf8Codepoint(remaining);
      // A valid UTF-8 sequence of an allowed character is decoded, otherwise
      // the first octet stays percent-encoded (as it was in `uri`), and the
      // decoding is retried from the next octet.
      bool decode = decoded.has_value() &&
                    isAllowedNonAsciiIriCodepoint(decoded.value().first);
      size_t numOctets = decode ? decoded.value().second : 1;
      result.append(decode ? remaining.substr(0, numOctets)
                           : remainingEncoded.substr(0, encodingLength));
      remaining.remove_prefix(numOctets);
      remainingEncoded.remove_prefix(numOctets * encodingLength);
    }
    nonAsciiOctets.clear();
  };
  for (size_t i = 0; i < uri.size();) {
    auto octet = decodePercentEncoding(uri.substr(i));
    if (octet.has_value() && octet.value() >= 0x80) {
      if (nonAsciiOctets.empty()) {
        runStart = i;
      }
      nonAsciiOctets.push_back(static_cast<char>(octet.value()));
      i += encodingLength;
      continue;
    }
    appendNonAsciiOctets();
    // The unreserved characters (RFC 3986, section 2.3) are decoded, all the
    // other ASCII characters stay as they are.
    auto c = static_cast<char>(octet.value_or(0));
    if (octet.has_value() && (absl::ascii_isalnum(c) || c == '-' || c == '.' ||
                              c == '_' || c == '~')) {
      result.push_back(c);
      i += encodingLength;
    } else {
      result.push_back(uri[i]);
      ++i;
    }
  }
  appendNonAsciiOctets();
  return result;
}

// _____________________________________________________________________________
ParamValueMap ad_utility::url_parser::paramsToMap(
    boost::urls::params_view params) {
  ParamValueMap result;
  for (const auto& [key, value, _] : params) {
    result[key].push_back(value);
  }
  return result;
}

// _____________________________________________________________________________
std::vector<DatasetClause> ad_utility::url_parser::parseDatasetClausesFrom(
    const ParamValueMap& params, const std::string& key, bool isNamed) {
  std::vector<DatasetClause> datasetClauses;
  if (params.contains(key)) {
    for (const auto& uri : params.at(key)) {
      datasetClauses.emplace_back(
          triple_component::Iri::fromIrirefWithoutBrackets(uri), isNamed);
    }
  }
  return datasetClauses;
}
