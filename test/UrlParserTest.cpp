// Copyright 2024, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Julian Mundhahs (mundhahj@tf.uni-freiburg.de)

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "util/GTestHelpers.h"
#include "util/TripleComponentTestHelpers.h"
#include "util/http/HttpUtils.h"
#include "util/http/UrlParser.h"

using namespace ad_utility;
using namespace ad_utility::testing;

TEST(UrlParserTest, getParameterCheckAtMostOnce) {
  const url_parser::ParamValueMap map = {{"once", {"a"}},
                                         {"multiple_times", {"b", "c"}}};

  EXPECT_THAT(url_parser::getParameterCheckAtMostOnce(map, "absent"),
              ::testing::Eq(std::nullopt));
  EXPECT_THAT(url_parser::getParameterCheckAtMostOnce(map, "once"),
              ::testing::Optional(::testing::StrEq("a")));
  AD_EXPECT_THROW_WITH_MESSAGE(
      url_parser::getParameterCheckAtMostOnce(map, "multiple_times"),
      ::testing::StrEq("Parameter \"multiple_times\" must be given "
                       "exactly once. Is: 2"));
}

TEST(UrlParserTest, paramsToMap) {
  auto parseParams =
      [](const std::string& queryString) -> url_parser::ParamValueMap {
    const boost::urls::url_view url(queryString);
    return url_parser::paramsToMap(url.params());
  };
  auto HashMapEq = [](const url_parser::ParamValueMap& hashMap)
      -> ::testing::Matcher<const url_parser::ParamValueMap> {
    return ::testing::ContainerEq(hashMap);
  };

  EXPECT_THAT(parseParams("?foo=a&foo=b"), HashMapEq({{"foo", {"a", "b"}}}));
  EXPECT_THAT(parseParams("?&"), HashMapEq({{"", {"", ""}}}));
  EXPECT_THAT(parseParams("?query=SELECT%20%2A%20WHERE%20%7B%7D"),
              HashMapEq({{"query", {"SELECT * WHERE {}"}}}));
  EXPECT_THAT(
      parseParams("?query=SELECT%20%2A%20WHERE%20%7B%7D&default-graph-uri="
                  "https%3A%2F%2Fw3.org%2Fdefault&named-graph-uri=https%3A%2F%"
                  "2Fw3.org%2F1&named-graph-uri=https%3A%2F%2Fw3.org%2F2"),
      HashMapEq(
          {{"query", {"SELECT * WHERE {}"}},
           {"default-graph-uri", {"https://w3.org/default"}},
           {"named-graph-uri", {"https://w3.org/1", "https://w3.org/2"}}}));
  EXPECT_THAT(parseParams("?cmd=stats"), HashMapEq({{"cmd", {"stats"}}}));
  EXPECT_THAT(parseParams("/ping"), HashMapEq({}));
  EXPECT_THAT(parseParams(""), HashMapEq({}));
  // Producing a sequence with one empty param here is a design decision by
  // Boost.URL to make it distinguishable from the case where there is no query
  // string.
  EXPECT_THAT(parseParams("?"), HashMapEq({{"", {""}}}));
  EXPECT_THAT(parseParams("/ping?a=b&c=d"),
              HashMapEq({{"a", {"b"}}, {"c", {"d"}}}));
  EXPECT_THAT(parseParams("?foo=a"), HashMapEq({{"foo", {"a"}}}));
  EXPECT_THAT(parseParams("?a=b&c=d&e=f"),
              HashMapEq({{"a", {"b"}}, {"c", {"d"}}, {"e", {"f"}}}));
  EXPECT_THAT(parseParams("?=foo"), HashMapEq({{"", {"foo"}}}));
  EXPECT_THAT(parseParams("?=foo&a=b"),
              HashMapEq({{"", {"foo"}}, {"a", {"b"}}}));
  EXPECT_THAT(parseParams("?foo="), HashMapEq({{"foo", {""}}}));
  EXPECT_THAT(parseParams("?foo=&bar=baz"),
              HashMapEq({{"foo", {""}}, {"bar", {"baz"}}}));
}

TEST(UrlParserTest, parseRequestTarget) {
  using namespace ad_utility::url_parser;

  // The `percentEncodedPath` defaults to the `path`.
  auto IsParsedUrl =
      [](const std::string& path, const url_parser::ParamValueMap& parameters,
         std::optional<std::string> percentEncodedPath =
             std::nullopt) -> ::testing::Matcher<const ParsedUrl&> {
    return ::testing::AllOf(
        AD_FIELD(ParsedUrl, decodedPath_, ::testing::Eq(path)),
        AD_FIELD(ParsedUrl, percentEncodedPath_,
                 ::testing::Eq(percentEncodedPath.value_or(path))),
        AD_FIELD(ParsedUrl, parameters_, ::testing::ContainerEq(parameters)));
  };

  EXPECT_THAT(parseRequestTarget("/"), IsParsedUrl("/", {}));
  EXPECT_THAT(parseRequestTarget("/?cmd=stats"),
              IsParsedUrl("/", {{"cmd", {"stats"}}}));
  EXPECT_THAT(parseRequestTarget("/?cmd=clear-cache"),
              IsParsedUrl("/", {{"cmd", {"clear-cache"}}}));
  EXPECT_THAT(parseRequestTarget(
                  "/?query=SELECT%20%2A%20WHERE%20%7B%7D&action=csv_export"),
              IsParsedUrl("/", {{"query", {"SELECT * WHERE {}"}},
                                {"action", {"csv_export"}}}));
  EXPECT_THAT(parseRequestTarget("/ping?foo=bar"),
              IsParsedUrl("/ping", {{"foo", {"bar"}}}));
  EXPECT_THAT(parseRequestTarget("/foo??update=bar"),
              IsParsedUrl("/foo", {{"?update", {"bar"}}}));
  EXPECT_THAT(parseRequestTarget("/a%20b/%C3%A9?c=%20"),
              IsParsedUrl("/a b/é", {{"c", {" "}}}, "/a%20b/%C3%A9"));
  // This a complete URL and not only the request target
  AD_EXPECT_THROW_WITH_MESSAGE(
      parseRequestTarget("file://more-than-target"),
      ::testing::StrEq("Failed to parse URL: \"file://more-than-target\"."));
}

TEST(UrlParserTest, parseDatasetClausesFrom) {
  using namespace ad_utility::url_parser;

  // Construct the vector from an initializer list without specifying the type.
  auto IsDatasets = [](const std::vector<DatasetClause>& datasetClauses)
      -> ::testing::Matcher<const std::vector<DatasetClause>&> {
    return ::testing::ContainerEq(datasetClauses);
  };

  EXPECT_THAT(parseDatasetClausesFrom({}, "default-grpah-uri", false),
              IsDatasets({}));
  EXPECT_THAT(
      parseDatasetClausesFrom({{"default-graph-uri", {"https://w3.org/1"}}},
                              "default-graph-uri", false),
      IsDatasets({{iri("<https://w3.org/1>"), false}}));
  EXPECT_THAT(
      parseDatasetClausesFrom({{"named-graph-uri", {"https://w3.org/1"}}},
                              "named-graph-uri", true),
      IsDatasets({{iri("<https://w3.org/1>"), true}}));
  EXPECT_THAT(
      parseDatasetClausesFrom({{"default-graph-uri", {"https://w3.org/1"}},
                               {"named-graph-uri", {"https://w3.org/2"}}},
                              "default-graph-uri", false),
      IsDatasets({
          {iri("<https://w3.org/1>"), false},
      }));
  EXPECT_THAT(
      parseDatasetClausesFrom(
          {{"default-graph-uri", {"https://w3.org/1", "https://w3.org/2"}},
           {"named-graph-uri", {"https://w3.org/3", "https://w3.org/4"}}},
          "named-graph-uri", true),
      IsDatasets({{iri("<https://w3.org/3>"), true},
                  {iri("<https://w3.org/4>"), true}}));
}

TEST(UrlParserTest, checkParameter) {
  const url_parser::ParamValueMap exampleParams = {{"foo", {"bar"}},
                                                   {"baz", {"qux", "quux"}}};

  EXPECT_THAT(url_parser::checkParameter(exampleParams, "doesNotExist", ""),
              ::testing::Eq(std::nullopt));
  EXPECT_THAT(url_parser::checkParameter(exampleParams, "foo", "baz"),
              ::testing::Eq(std::nullopt));
  EXPECT_THAT(url_parser::checkParameter(exampleParams, "foo", "bar"),
              ::testing::Optional(::testing::StrEq("bar")));
  AD_EXPECT_THROW_WITH_MESSAGE(
      url_parser::checkParameter(exampleParams, "baz", "qux"),
      ::testing::StrEq("Parameter \"baz\" must be given exactly once. Is: 2"));
  EXPECT_THAT(url_parser::checkParameter(exampleParams, "foo", std::nullopt),
              ::testing::Optional(::testing::StrEq("bar")));
  AD_EXPECT_THROW_WITH_MESSAGE(
      url_parser::checkParameter(exampleParams, "baz", std::nullopt),
      ::testing::StrEq("Parameter \"baz\" must be given exactly once. Is: 2"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      url_parser::checkParameter(exampleParams, "baz", std::nullopt),
      ::testing::StrEq("Parameter \"baz\" must be given exactly once. Is: 2"));
}

// Test that `uriToIri` decodes exactly the percent-encodings of unreserved
// characters and of allowed non-ASCII characters (RFC 3987, section 3.2).
TEST(UrlParserTest, uriToIri) {
  using ad_utility::url_parser::uriToIri;

  // Nothing to decode.
  EXPECT_EQ(uriToIri(""), "");
  EXPECT_EQ(uriToIri("http://example.org/a/b?c#d"),
            "http://example.org/a/b?c#d");

  // Unreserved characters are decoded, also with lowercase hex digits.
  EXPECT_EQ(uriToIri("/%41%7a%30%2D%2e%5F%7E"), "/Az0-._~");

  // `%`, reserved characters, and ASCII characters that are not allowed in
  // URIs stay encoded, exactly as they were.
  EXPECT_EQ(uriToIri("/%25%2F%3f%23%5B%40%21%2C%3D"),
            "/%25%2F%3f%23%5B%40%21%2C%3D");
  EXPECT_EQ(uriToIri("/a%20b%3C%3E%22%7B%7d%7C%5C%5E%60%00%7F"),
            "/a%20b%3C%3E%22%7B%7d%7C%5C%5E%60%00%7F");

  // The examples of RFC 3987, section 3.2.1: valid UTF-8 is decoded, an
  // invalid sequence (here Latin-1) and a bidirectional formatting character
  // (U+202E) stay encoded.
  EXPECT_EQ(uriToIri("http://www.example.org/D%C3%BCrst"),
            "http://www.example.org/Dürst");
  EXPECT_EQ(uriToIri("http://www.example.org/D%FCrst"),
            "http://www.example.org/D%FCrst");
  EXPECT_EQ(uriToIri("http://xn--99zt52a.example.org/%e2%80%ae"),
            "http://xn--99zt52a.example.org/%e2%80%ae");

  // Characters of two, three and four bytes, also in a single run.
  EXPECT_EQ(uriToIri("/%C3%A9%E2%82%AC%F0%9F%98%80"), "/é€\xF0\x9F\x98\x80");

  // Within a run, only the octets that do not form an allowed character stay
  // encoded: a truncated sequence before a valid one, a valid one before a
  // stray continuation octet, and non-characters (U+FFFE, U+1FFFF) and the
  // private use characters (U+E000), which are only allowed in the query.
  EXPECT_EQ(uriToIri("/%C3%C3%A9"), "/%C3é");
  EXPECT_EQ(uriToIri("/%C3%A9%A9"), "/é%A9");
  EXPECT_EQ(uriToIri("/%EF%BF%BE%F0%9F%BF%BF%EE%80%80"),
            "/%EF%BF%BE%F0%9F%BF%BF%EE%80%80");

  // Malformed UTF-8 is not an error, it silently stays encoded: an overlong
  // encoding, a surrogate, a codepoint beyond U+10FFFF, and a sequence that is
  // truncated at the end of the run.
  EXPECT_EQ(uriToIri("/%C0%AF%ED%A0%80%F4%90%80%80%E2%82"),
            "/%C0%AF%ED%A0%80%F4%90%80%80%E2%82");
  EXPECT_EQ(uriToIri("/%E2%82/%E2%82%AC"), "/%E2%82/€");

  // The boundaries of the allowed ranges: a C1 control character (U+0085), a
  // non-character between two ranges (U+FDD0), and a private use character
  // after the last range (U+F0000) stay encoded, characters of the two middle
  // ranges (U+FA00, U+FF01) are decoded.
  EXPECT_EQ(uriToIri("/%C2%85%EF%B7%90%F3%B0%80%80"),
            "/%C2%85%EF%B7%90%F3%B0%80%80");
  EXPECT_EQ(uriToIri("/%EF%A8%80%EF%BC%81"), "/\xEF\xA8\x80\xEF\xBC\x81");

  // The tags and variation selectors (U+E0000 to U+E0FFF) are not allowed and
  // stay encoded, the characters right before (U+DFFFD) and after that range
  // (U+E1000) are decoded.
  EXPECT_EQ(uriToIri("/%F3%A0%80%80%F3%A0%81%A7%F3%A0%BF%BF"),
            "/%F3%A0%80%80%F3%A0%81%A7%F3%A0%BF%BF");
  EXPECT_EQ(uriToIri("/%F3%9F%BF%BD%F3%A1%80%80"),
            "/\xF3\x9F\xBF\xBD\xF3\xA1\x80\x80");

  // The other bidirectional formatting characters (U+200E, U+200F) also stay
  // encoded.
  EXPECT_EQ(uriToIri("/%E2%80%8E%E2%80%8F"), "/%E2%80%8E%E2%80%8F");

  // A `%` that does not start a percent-encoding is kept.
  EXPECT_EQ(uriToIri("/%4"), "/%4");
  EXPECT_EQ(uriToIri("/%zz%C3%A9"), "/%zzé");
  EXPECT_EQ(uriToIri("/%Az%C3%A9"), "/%Azé");
}
