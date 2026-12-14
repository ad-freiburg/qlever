// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>
//          Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#include "util/http/UrlParser.h"

#include <absl/strings/ascii.h>

#include <charconv>
#include <ctre.hpp>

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
// A run of consecutive percent-encodings, for example `%C3%A9%2F`.
constexpr ctll::fixed_string percentEncodingRunRegex = "(?:%[0-9A-Fa-f]{2})+";
constexpr size_t percentEncodingLength = std::string_view{"%XX"}.size();

// Return true iff `c` is an unreserved character (RFC 3986, section 2.3).
bool isUnreservedCharacter(char c) {
  return absl::ascii_isalnum(c) || c == '-' || c == '.' || c == '_' || c == '~';
}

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

// Return the octets encoded by a `run` that matches `percentEncodingRunRegex`,
// for example `%C3%A9%2F` -> `\xC3\xA9/`.
std::string decodePercentEncodingRun(std::string_view run) {
  std::string octets;
  octets.reserve(run.size() / percentEncodingLength);
  for (size_t i = 0; i < run.size(); i += percentEncodingLength) {
    unsigned int octet = 0;
    // Skip the `%`, the regex guarantees two hex digits after it.
    std::from_chars(run.data() + i + 1, run.data() + i + percentEncodingLength,
                    octet, 16);
    octets.push_back(static_cast<char>(octet));
  }
  return octets;
}

// Return the number of octets at the beginning of `octets` that encode a
// single character which is decoded in an IRI: an unreserved ASCII character
// (one octet), or the UTF-8 sequence of an allowed non-ASCII character (up to
// four octets). Return 0 if the first octet has to stay percent-encoded.
size_t numOctetsOfDecodableCharacter(std::string_view octets) {
  if (static_cast<unsigned char>(octets.front()) < 0x80) {
    return isUnreservedCharacter(octets.front()) ? 1 : 0;
  }
  auto decoded = ad_utility::decodeUtf8Codepoint(octets);
  return decoded.has_value() &&
                 isAllowedNonAsciiIriCodepoint(decoded.value().first)
             ? decoded.value().second
             : 0;
}

// Append the IRI form of a `run` of percent-encodings to `result`: every
// decodable character (see `numOctetsOfDecodableCharacter`) is appended
// decoded, every other octet is appended with its original percent-encoding.
// The run is handled as a whole, because the UTF-8 sequence of a single
// character spans several percent-encodings.
void appendIriOfPercentEncodingRun(std::string& result, std::string_view run) {
  std::string octets = decodePercentEncodingRun(run);
  // `octets[i]` is encoded by `run.substr(i * percentEncodingLength, 3)`.
  size_t i = 0;
  while (i < octets.size()) {
    std::string_view remaining = std::string_view{octets}.substr(i);
    size_t numOctets = numOctetsOfDecodableCharacter(remaining);
    if (numOctets > 0) {
      result.append(remaining.substr(0, numOctets));
      i += numOctets;
    } else {
      result.append(
          run.substr(i * percentEncodingLength, percentEncodingLength));
      ++i;
    }
  }
}
}  // namespace

// _____________________________________________________________________________
std::string ad_utility::url_parser::uriToIri(std::string_view uri) {
  // Everything outside of the percent-encodings stays as it is, so we only
  // have to look at the runs of consecutive percent-encodings.
  std::string result;
  result.reserve(uri.size());
  size_t endOfPreviousRun = 0;
  for (const auto& match : ctre::search_all<percentEncodingRunRegex>(uri)) {
    std::string_view run = match.to_view();
    size_t startOfRun = static_cast<size_t>(run.data() - uri.data());
    result.append(uri.substr(endOfPreviousRun, startOfRun - endOfPreviousRun));
    appendIriOfPercentEncodingRun(result, run);
    endOfPreviousRun = startOfRun + run.size();
  }
  result.append(uri.substr(endOfPreviousRun));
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
