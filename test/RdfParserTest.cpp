// Copyright 2018 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include <absl/cleanup/cleanup.h>
#include <gmock/gmock.h>

#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <condition_variable>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <type_traits>
#include <vector>

#include "./util/AsyncParserDriver.h"
#include "./util/GTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/ParsedQueryTestHelpers.h"
#include "./util/TestException.h"
#include "./util/TripleComponentTestHelpers.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/InputFileSpecification.h"
#include "index/TripleComponentConversions.h"
#include "parser/AsyncBlockSource.h"
#include "parser/AsyncSerialParserAdapter.h"
#include "parser/RdfAsyncMultifileParser.h"
#include "parser/RdfAsyncParallelParser.h"
#include "parser/RdfParser.h"
#include "parser/Tokenizer.h"
#include "parser/TokenizerCtre.h"
#include "parser/TripleComponent.h"
#include "util/Log.h"
#include "util/SourceLocation.h"
#include "util/memorySize/MemorySize.h"

using std::string;
using namespace std::literals;
using ad_utility::testing::encodedIriManager;
using ad_utility::use_type_identity::ti;
using Re2Parser = RdfStringParser<TurtleParser<Tokenizer>>;
using CtreParser = RdfStringParser<TurtleParser<TokenizerCtre>>;
using NQuadRe2Parser = RdfStringParser<NQuadParser<Tokenizer>>;
using NQuadCtreParser = RdfStringParser<NQuadParser<TokenizerCtre>>;
using TriGRe2Parser = RdfStringParser<TriGParser<Tokenizer>>;
using TriGCtreParser = RdfStringParser<TriGParser<TokenizerCtre>>;

namespace {
auto lit = ad_utility::testing::tripleComponentLiteral;
auto bn = ad_utility::testing::blankNode;
auto iri = [](std::string_view s) {
  return TripleComponent::Iri::fromIriref(s);
};

// Match the components of a `TripleComponent` holding a triple term, checking
// the alternative before accessing its contents. `subjectM`, `predicateM`, and
// `objectM` specify component matchers; plain values are matched for equality.
// `IsTripleTerm()` can be nested.
template <typename SubjectM, typename PredicateM, typename ObjectM>
auto IsTripleTerm(SubjectM subjectM, PredicateM predicateM, ObjectM objectM) {
  return ::testing::AllOf(
      AD_PROPERTY(TripleComponent, isTripleTerm, ::testing::IsTrue()),
      AD_PROPERTY(
          TripleComponent, getTripleTerm,
          ::testing::AllOf(AD_PROPERTY(ParsedTripleTerm, subject, subjectM),
                           AD_PROPERTY(ParsedTripleTerm, predicate, predicateM),
                           AD_PROPERTY(ParsedTripleTerm, object, objectM))));
}

// Match a `TurtleTriple` using `subjectM`, `predicateM`, `objectM`, and
// `graphM` as field matchers. Plain values are matched for equality; `graphM`
// defaults to the default graph's ID.
template <typename SubjectM, typename PredicateM, typename ObjectM,
          typename GraphM = TripleComponent>
auto IsRdfTriple(SubjectM subjectM, PredicateM predicateM, ObjectM objectM,
                 GraphM graphM = qlever::specialIds().at(DEFAULT_GRAPH_IRI)) {
  return ::testing::AllOf(AD_FIELD(TurtleTriple, subject_, subjectM),
                          AD_FIELD(TurtleTriple, predicate_, predicateM),
                          AD_FIELD(TurtleTriple, object_, objectM),
                          AD_FIELD(TurtleTriple, graphIri_, graphM));
}

// Parse all triples from `input` using the existing settings of `parser`.
template <typename Parser>
auto parseAllTriples(Parser& parser, std::string_view input) {
  parser.setInputStream(input);
  return parser.parseAndReturnAllTriples();
}

// Expect parsing `input` to throw `ParseException` containing `message`.
template <typename Parser>
void expectParseFailure(
    Parser& parser, std::string_view input, std::string_view message,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE((void)parseAllTriples(parser, input),
                                        ::testing::HasSubstr(message),
                                        ParseException);
}

auto re2Parser = []() { return Re2Parser{encodedIriManager()}; };
auto ctreParser = []() { return CtreParser{encodedIriManager()}; };

bool isPositiveInfinity(const TripleComponent& value) {
  if (!value.isDouble()) {
    return false;
  }
  double d = value.getDouble();
  return std::isinf(d) && d > 0;
}

bool isNegativeInfinity(const TripleComponent& value) {
  if (!value.isDouble()) {
    return false;
  }
  double d = value.getDouble();
  return std::isinf(d) && d < 0;
}
}  // namespace

// TODO<joka921>: Use the following abstractions and the alias `Parser` in all
// of this file. Set up a `Parser` with the given `input` and call the given
// `rule` (a member function of `Parser` that returns a bool). Return the
// parser, if the call to `rule` returns true, else return `std::nullopt`.
template <typename Parser, auto rule, size_t blankNodePrefix = 0>
std::optional<Parser> parseRule(const std::string& input) {
  Parser parser{encodedIriManager()};
  parser.setBlankNodePrefixOnlyForTesting(blankNodePrefix);
  parser.setInputStream(input);
  if (!std::invoke(rule, parser)) {
    return std::nullopt;
  }
  return parser;
}

// Asserts that parsing the `rule` works and that the last parse result and the
// emitted triples are as expected. Returns the `Parser` instance that is used
// to parse the rule for further inspection. The anonymous blank nodes that are
// generated will start with "_:g_<blankNodePrefix>_".
template <typename Parser, auto rule, size_t blankNodePrefix = 0>
auto checkParseResult =
    [](const std::string& input,
       std::optional<TripleComponent> expectedLastParseResult = {},
       std::optional<size_t> expectedPosition = {},
       std::optional<std::vector<TurtleTriple>> expectedTriples = {})
    -> Parser {
  auto optionalParser = parseRule<Parser, rule, blankNodePrefix>(input);
  // We have to wrap this code into a void lambda because the `ASSERT_...`
  // macros only work inside void functions and we want to return the parser.
  [&]() {
    ASSERT_TRUE(optionalParser.has_value());
    auto& parser = optionalParser.value();
    EXPECT_EQ(parser.getPosition(), expectedPosition.value_or(input.size()));
    if (expectedLastParseResult.has_value()) {
      EXPECT_EQ(expectedLastParseResult, parser.getLastParseResult());
    }
    if (expectedTriples.has_value()) {
      EXPECT_EQ(expectedTriples, parser.getTriples());
    }
  }();
  return std::move(optionalParser.value());
};

// Formatted output of TurtleTriples in case of test failures.
std::ostream& operator<<(std::ostream& os, const TurtleTriple& tr) {
  os << "( " << tr.subject_ << " " << tr.predicate_ << " " << tr.object_ << " "
     << tr.graphIri_ << ")";
  return os;
}
TEST(RdfParserTest, prefixedName) {
  auto runCommonTests = [](auto& parser) {
    parser.prefixMap()["wd"] = iri("<www.wikidata.org/>");
    parser.setInputStream("wd:Q430 someotherContent");
    ASSERT_TRUE(parser.prefixedName());
    ASSERT_EQ(parser.lastParseResult_, iri("<www.wikidata.org/Q430>"));
    ASSERT_EQ(parser.getPosition(), size_t(7));

    parser.setInputStream(" wd:Q430 someotherContent");
    ASSERT_TRUE(parser.prefixedName());
    ASSERT_EQ(parser.lastParseResult_, iri("<www.wikidata.org/Q430>"));
    ASSERT_EQ(parser.getPosition(), 8u);

    // empty name
    parser.setInputStream("wd: someotherContent");
    ASSERT_TRUE(parser.prefixedName());
    ASSERT_EQ(parser.lastParseResult_, iri("<www.wikidata.org/>"));
    ASSERT_EQ(parser.getPosition(), size_t(3));

    parser.setInputStream("<wd.de> rest");
    parser.lastParseResult_ = iri("<comp1>");
    ASSERT_FALSE(parser.prefixedName());
    ASSERT_EQ(parser.lastParseResult_, iri("<comp1>"));
    ASSERT_EQ(parser.getPosition(), 0u);

    parser.setInputStream("unregistered:bla");
    ASSERT_THROW(parser.prefixedName(),
                 typename std::decay_t<decltype(parser)>::ParseException);
  };
  {
    Re2Parser p{encodedIriManager()};
    runCommonTests(p);
    p.setInputStream(R"(wd:esc\,aped)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/esc,aped>"));
    ASSERT_EQ(p.getPosition(), 12u);

    // escapes at the beginning are illegal, so this is parsed as an empty wd:
    p.setInputStream(R"(wd:\\esc\,aped)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/>"));
    ASSERT_EQ(p.getPosition(), 3u);

    p.setInputStream(R"(wd:esc\,aped\.)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/esc,aped.>"));
    ASSERT_EQ(p.getPosition(), 14u);
  }

  {
    CtreParser p{encodedIriManager()};
    runCommonTests(p);
    // Input that contains none of the delimiters that `pnameLnRelaxed` looks
    // for, so neither `pnameLnRelaxed` nor `pnameNS` finds a `:`.
    p.setInputStream("noDelimiterAtAll");
    ASSERT_FALSE(p.prefixedName());
    ASSERT_EQ(p.getPosition(), 0u);
    // An escaped delimiter does not end the local name, and the escape
    // sequences are resolved.
    p.setInputStream(R"(wd:esc\,aped)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/esc,aped>"));
    ASSERT_EQ(p.getPosition(), 12u);
    p.setInputStream(R"(wd:key:a\;b\(c\) <y>)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/key:a;b(c)>"));
    ASSERT_EQ(p.getPosition(), 16u);

    // An unescaped delimiter ends the local name.
    p.setInputStream(R"(wd:esc\,aped;more)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/esc,aped>"));
    ASSERT_EQ(p.getPosition(), 12u);

    // An escaped backslash is not allowed in a prefixed name, and neither is a
    // backslash at the very end.
    p.setInputStream(R"(wd:esc\\aped.)");
    ASSERT_THROW(p.prefixedName(), ad_utility::Exception);
    p.setInputStream(R"(wd:esc\)");
    ASSERT_THROW(p.prefixedName(), CtreParser::ParseException);

    // A local name must not end with an unescaped `.`, a trailing `.` ends the
    // statement instead. A `.` inside the local name is kept.
    p.setInputStream("wd:Q42. <y>");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/Q42>"));
    ASSERT_EQ(p.getPosition(), 6u);
    p.setInputStream("wd:a.b.c..");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/a.b.c>"));
    ASSERT_EQ(p.getPosition(), 8u);
    p.setInputStream(R"(wd:a\.)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/a.>"));
    ASSERT_EQ(p.getPosition(), 6u);
    p.setInputStream(R"(wd:a\..)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/a.>"));
    ASSERT_EQ(p.getPosition(), 6u);

    // Unescaped dots alone never form a local name, but an escaped one does.
    for (std::string_view input : {"wd:.", "wd:...", "wd:. <y>", "wd:.;"}) {
      p.setInputStream(input);
      ASSERT_TRUE(p.prefixedName());
      ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/>"));
      ASSERT_EQ(p.getPosition(), 3u);
    }
    p.setInputStream(R"(wd:\..)");
    ASSERT_TRUE(p.prefixedName());
    ASSERT_EQ(p.lastParseResult_, iri("<www.wikidata.org/.>"));
    ASSERT_EQ(p.getPosition(), 5u);
  }
}

// Test that a `.` directly after a prefixed name in object position ends the
// statement, for both the standard-compliant and the relaxed parser.
TEST(RdfParserTest, dotDirectlyAfterPrefixedName) {
  // Two statements without whitespace before the final `.`, the second with a
  // `.` inside the local name of the object.
  std::string input =
      "@prefix ex: <http://x/> .\n"
      "ex:a ex:b ex:c.\n"
      "ex:d ex:e ex:f.g.";
  auto defaultGraph = qlever::specialIds().at(DEFAULT_GRAPH_IRI);
  auto expected = ::testing::ElementsAre(
      TurtleTriple{iri("<http://x/a>"), iri("<http://x/b>"),
                   iri("<http://x/c>"), defaultGraph},
      TurtleTriple{iri("<http://x/d>"), iri("<http://x/e>"),
                   iri("<http://x/f.g>"), defaultGraph});

  // Both parsers yield the same two triples.
  Re2Parser re2Parser{encodedIriManager()};
  EXPECT_THAT(parseAllTriples(re2Parser, input), expected);
  CtreParser ctreParser{encodedIriManager()};
  EXPECT_THAT(parseAllTriples(ctreParser, input), expected);
}

TEST(RdfParserTest, prefixID) {
  auto runCommonTests = [](const auto& checker) {
    auto p = checker("@prefix bla:<www.bla.org/> .");
    ASSERT_EQ(p.prefixMap()["bla"], iri("<www.bla.org/>"));

    // different spaces that don't change meaning
    std::string s;
    p = checker("@prefix bla: <www.bla.org/>.");
    ASSERT_EQ(p.prefixMap()["bla"], iri("<www.bla.org/>"));

    // invalid LL1
    ASSERT_THROW(checker("@prefix bla<www.bla.org/>."),
                 Re2Parser::ParseException);

    s = "@prefxxix bla<www.bla.org/>.";
    p.setInputStream(s);
    p.lastParseResult_ = iri("<comp1>");
    ASSERT_FALSE(p.prefixID());
    ASSERT_EQ(p.lastParseResult_, iri("<comp1>"));
    ASSERT_EQ(p.getPosition(), 0u);
  };

  auto checkRe2 = checkParseResult<Re2Parser, &Re2Parser::prefixID>;
  auto checkCTRE = checkParseResult<CtreParser, &CtreParser::prefixID>;
  runCommonTests(checkRe2);
  runCommonTests(checkCTRE);
}

TEST(RdfParserTest, stringParse) {
  auto runCommonTests = [](const auto& checker) {
    std::string s1("\"double quote\"");
    std::string s1Normalized("\"double quote\"");
    std::string s2("\'single quote\'");
    std::string s2Normalized("\"single quote\"");
    std::string s3("\"\"\"multiline \n double quote\"\"\"");
    std::string s3Normalized("\"multiline \n double quote\"");
    std::string s4("\'\'\'multiline \n single quote\'\'\'");
    std::string s4Normalized("\"multiline \n single quote\"");

    checker(s1, lit(s1Normalized));
    checker(s2, lit(s2Normalized));
    // the main thing to test here is that s3 does not prefix-match the simple
    // string "" but the complex string """..."""
    checker(s3, lit(s3Normalized));
    checker(s4, lit(s4Normalized));
  };
  auto checkRe2 = checkParseResult<Re2Parser, &Re2Parser::stringParse>;
  auto checkCtre = checkParseResult<CtreParser, &CtreParser::stringParse>;
  runCommonTests(checkRe2);
  runCommonTests(checkCtre);
}

TEST(RdfParserTest, rdfLiteral) {
  std::vector<string> literals;
  std::vector<TripleComponent> expected;
  literals.emplace_back(R"("simpleString")");
  expected.emplace_back(lit(R"("simpleString")"));
  literals.emplace_back(R"("string\"with \\ escapes\n"^^<www.x.de>)");
  expected.emplace_back(TripleComponent::Literal::fromEscapedRdfLiteral(
      R"("string\"with \\ escapes\n")",
      TripleComponent::Iri::fromIriref("<www.x.de>")));
  literals.emplace_back(R"("langtag"@en-gb)");
  expected.emplace_back(lit(R"("langtag")", "@en-gb"));
  literals.emplace_back("\"valueLong\"^^<www.someunknownType/integer>");
  expected.emplace_back(
      lit("\"valueLong\"", "^^<www.someunknownType/integer>"));

  literals.emplace_back(R"("42.1234"^^)"s + "<" + XSD_DOUBLE_TYPE + ">");
  expected.emplace_back(42.1234);
  literals.emplace_back(R"("+42.2345"^^)"s + "<" + XSD_DOUBLE_TYPE + ">");
  expected.emplace_back(42.2345);
  literals.push_back(R"("-142.321"^^)"s + "<" + XSD_DECIMAL_TYPE + ">");
  expected.emplace_back(-142.321);
  literals.push_back(R"("-142321"^^)"s + "<" + XSD_INT_TYPE + ">");
  expected.emplace_back(-142321);
  literals.push_back(R"("+144321"^^)"s + "<" + XSD_INTEGER_TYPE + ">");
  expected.emplace_back(144321);

  for (size_t i = 0; i < literals.size(); ++i) {
    checkParseResult<Re2Parser, &Re2Parser::rdfLiteral>(literals[i],
                                                        expected[i]);
    checkParseResult<CtreParser, &CtreParser::rdfLiteral>(literals[i],
                                                          expected[i]);
  }

  auto testLiteral = [](const std::string& literal, const auto& predicate,
                        ad_utility::source_location loc =
                            AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);

    EXPECT_THAT((checkParseResult<Re2Parser, &Re2Parser::rdfLiteral>(literal))
                    .getLastParseResult(),
                ::testing::Truly(predicate));
    EXPECT_THAT((checkParseResult<CtreParser, &CtreParser::rdfLiteral>(literal))
                    .getLastParseResult(),
                ::testing::Truly(predicate));
  };

  testLiteral(R"("NaN"^^)"s + "<" + XSD_DOUBLE_TYPE + ">",
              [](const TripleComponent& tripleComponent) {
                return tripleComponent.isDouble() &&
                       std::isnan(tripleComponent.getDouble());
              });
  testLiteral(R"("INF"^^)"s + "<" + XSD_DOUBLE_TYPE + ">", isPositiveInfinity);
  testLiteral(R"("-INF"^^)"s + "<" + XSD_DOUBLE_TYPE + ">", isNegativeInfinity);

  auto runCommonTests = [](auto p) {
    p.prefixMap()["doof"] = iri("<www.doof.org/>");

    string s("\"valuePrefixed\"^^doof:sometype");
    p.setInputStream(s);
    ASSERT_TRUE(p.rdfLiteral());
    ASSERT_EQ(p.lastParseResult_,
              lit("\"valuePrefixed\"", "^^<www.doof.org/sometype>"));
    ASSERT_EQ(p.getPosition(), s.size());
  };
  runCommonTests(re2Parser());
  runCommonTests(ctreParser());
}

TEST(RdfParserTest, literalAndDatatypeToTripleComponent) {
  auto ladttc = [](auto&&... inp) {
    return TurtleParser<TokenizerCtre>::literalAndDatatypeToTripleComponent(
        AD_FWD(inp)..., *encodedIriManager());
  };
  auto fromIri = TripleComponent::Iri::fromIrirefWithoutBrackets;

  ASSERT_EQ(ladttc("42.1234", fromIri(XSD_DOUBLE_TYPE)), 42.1234);
  ASSERT_EQ(ladttc("+42.2345", fromIri(XSD_DOUBLE_TYPE)), +42.2345);
  ASSERT_TRUE(std::isnan(ladttc("NaN", fromIri(XSD_DOUBLE_TYPE)).getDouble()));
  ASSERT_TRUE(isPositiveInfinity(ladttc("INF", fromIri(XSD_DOUBLE_TYPE))));
  ASSERT_TRUE(isNegativeInfinity(ladttc("-INF", fromIri(XSD_DOUBLE_TYPE))));
  ASSERT_EQ(ladttc("-142.321", fromIri(XSD_DECIMAL_TYPE)), -142.321);
  ASSERT_EQ(ladttc("-142321", fromIri(XSD_INT_TYPE)), -142321);
  ASSERT_EQ(ladttc("+144321", fromIri(XSD_INTEGER_TYPE)), +144321);
  ASSERT_EQ(ladttc("true", fromIri(XSD_BOOLEAN_TYPE)), true);
  ASSERT_EQ(ladttc("false", fromIri(XSD_BOOLEAN_TYPE)), false);
  auto result = ladttc("POINT(7.8 47.9)", fromIri(GEO_WKT_LITERAL));
  auto vid = toValueIdIfNotString(result, encodedIriManager());
  ASSERT_TRUE(vid.has_value() &&
              vid.value().getDatatype() == Datatype::GeoPoint);
  auto result2 = ladttc("POLYGON(7.8 47.9, 40.0 40.5, 10.9 20.5)",
                        fromIri(GEO_WKT_LITERAL));
  ASSERT_TRUE(result2.isLiteral());
  EXPECT_EQ(result2.getLiteral().getContent(),
            "POLYGON(7.8 47.9, 40.0 40.5, 10.9 20.5)");
  EXPECT_EQ(result2.getLiteral().getDatatype(), GEO_WKT_LITERAL);
  // Invalid points should be converted to plain string literals
  auto result3 = ladttc("POINT(0.0 99.9999)", fromIri(GEO_WKT_LITERAL));
  ASSERT_FALSE(result3.getLiteral().hasDatatype());
  ASSERT_EQ(result3.getLiteral().getContent(), "POINT(0.0 99.9999)");
}

TEST(RdfParserTest, blankNode) {
  auto runCommonTests = [](const auto& checker) {
    // Labeled blank nodes include the blankNodePrefix (4) to ensure uniqueness
    // across different input files.
    checker(" _:blank1", bn("_:u_4_blank1"), 9);
    checker(" _:blank1 someRemainder", bn("_:u_4_blank1"), 9);
    auto p = checker("  _:blank2 someOtherStuff", bn("_:u_4_blank2"), 10);
    ASSERT_EQ(p.numBlankNodes_, 0u);
    // anonymous blank node
    p = checker(" [    \n\t  ]", bn("_:g_4_0"), 11u);
    ASSERT_EQ(p.numBlankNodes_, 1u);
  };
  auto checkRe2 = checkParseResult<Re2Parser, &Re2Parser::blankNode, 4>;
  auto checkCtre = checkParseResult<CtreParser, &CtreParser::blankNode, 4>;
  auto checkRe2Subject = checkParseResult<Re2Parser, &Re2Parser::subject, 4>;
  auto checkCtreSubject = checkParseResult<CtreParser, &CtreParser::subject, 4>;
  runCommonTests(checkRe2);
  runCommonTests(checkCtre);
  runCommonTests(checkRe2Subject);
  runCommonTests(checkCtreSubject);
}

// Test that blank nodes with the same label from different parser instances
// (simulating different input files) are mapped to different blank nodes.
TEST(RdfParserTest, blankNodesUniqueAcrossFiles) {
  auto checkRe2Prefix3 = checkParseResult<Re2Parser, &Re2Parser::blankNode, 3>;
  auto checkRe2Prefix7 = checkParseResult<Re2Parser, &Re2Parser::blankNode, 7>;

  // Same label "_:x" but different parser prefixes should yield different
  // blank node identifiers.
  checkRe2Prefix3(" _:x", bn("_:u_3_x"), 4);
  checkRe2Prefix7(" _:x", bn("_:u_7_x"), 4);

  // Anonymous blank nodes should also be unique across parsers.
  checkRe2Prefix3(" []", bn("_:g_3_0"), 3);
  checkRe2Prefix7(" []", bn("_:g_7_0"), 3);
}

TEST(RdfParserTest, blankNodePropertyList) {
  auto testPropertyListAsObject = [](auto p) {
    p.activeSubject_ = iri("<s>");
    p.activePredicate_ = iri("<p1>");

    string blankNodeL = "[<p2> <ob2>; <p3> <ob3>]";
    std::vector<TurtleTriple> exp = {{bn("_:g_5_0"), iri("<p2>"), iri("<ob2>")},
                                     {bn("_:g_5_0"), iri("<p3>"), iri("<ob3>")},
                                     {iri("<s>"), iri("<p1>"), bn("_:g_5_0")}};
    p.setInputStream(blankNodeL);
    p.setBlankNodePrefixOnlyForTesting(5);
    ASSERT_TRUE(p.object());
    ASSERT_EQ(p.triples_, exp);
    ASSERT_EQ(p.getPosition(), blankNodeL.size());

    blankNodeL = "[\n\tp:p2 p:ob2 ;\n\tp:p3 p:ob3\n]";
    exp = {{bn("_:g_5_1"), iri("<http://example.org/p2>"),
            iri("<http://example.org/ob2>")},
           {bn("_:g_5_1"), iri("<http://example.org/p3>"),
            iri("<http://example.org/ob3>")},
           {iri("<s>"), iri("<p1>"), bn("_:g_5_1")}};
    p.prefixMap()["p"] = iri("<http://example.org/>");
    p.triples_.clear();
    p.setInputStream(blankNodeL);
    ASSERT_TRUE(p.object());
    ASSERT_EQ(p.triples_, exp);
    ASSERT_EQ(p.getPosition(), blankNodeL.size());

    blankNodeL = "[<2> <ob2>; \"invalidPred\" <ob3>]";
    p.setInputStream(blankNodeL);
    ASSERT_THROW(p.blankNodePropertyList(),
                 TurtleParser<Tokenizer>::ParseException);
  };
  testPropertyListAsObject(re2Parser());
  testPropertyListAsObject(ctreParser());

  auto testPropertyListAsSubject = [](auto p) {
    string blankNodeL = "[<p2> <ob2>; <p3> <ob3>] <p1> <ob1>";
    std::vector<TurtleTriple> exp = {
        {bn("_:g_5_0"), iri("<p2>"), iri("<ob2>")},
        {bn("_:g_5_0"), iri("<p3>"), iri("<ob3>")},
        {bn("_:g_5_0"), iri("<p1>"), iri("<ob1>")}};
    p.setInputStream(blankNodeL);
    p.setBlankNodePrefixOnlyForTesting(5);
    ASSERT_TRUE(p.triples());
    ASSERT_EQ(p.triples_, exp);
    ASSERT_EQ(p.getPosition(), blankNodeL.size());

    blankNodeL = "[<2> <ob2>; \"invalidPred\" <ob3>]";
    p.setInputStream(blankNodeL);
    ASSERT_THROW(p.blankNodePropertyList(),
                 TurtleParser<Tokenizer>::ParseException);
  };
  testPropertyListAsSubject(re2Parser());
  testPropertyListAsSubject(ctreParser());
}

TEST(RdfParserTest, base) {
  auto testForGivenParser = [](auto parser) {
    parser.setInputStream("@base <http://www.example.org/path/> .");
    ASSERT_TRUE(parser.base());
    ASSERT_EQ(TripleComponent::Iri::fromUri(parser.baseIri().value())
                  .toStringRepresentation(),
              "<http://www.example.org/path/>");
    parser.setInputStream("@base \"no iriref\" .");
    ASSERT_THROW(parser.base(), TurtleParser<Tokenizer>::ParseException);
  };
  testForGivenParser(re2Parser());
  testForGivenParser(ctreParser());
}

TEST(RdfParserTest, sparqlBase) {
  auto testForGivenParser = [](auto parser) {
    parser.setInputStream("BASE <http://www.example.org/path/> .");
    ASSERT_TRUE(parser.sparqlBase());
    ASSERT_EQ(TripleComponent::Iri::fromUri(parser.baseIri().value())
                  .toStringRepresentation(),
              "<http://www.example.org/path/>");
    parser.setInputStream("BASE \"no iriref\" .");
    ASSERT_THROW(parser.sparqlBase(), TurtleParser<Tokenizer>::ParseException);
  };
  testForGivenParser(re2Parser());
  testForGivenParser(ctreParser());
}

TEST(RdfParserTest, object) {
  auto runCommonTests = [](auto p) {
    p.setBlankNodePrefixOnlyForTesting(99);
    auto sub = iri("<sub>");
    auto pred = iri("<pred>");
    p.activeSubject_ = sub;
    p.activePredicate_ = pred;
    p.prefixMap()["b"] = iri("<bla/>");
    string input = " b:input";
    p.setInputStream(input);
    ASSERT_TRUE(p.object());
    ASSERT_EQ(p.lastParseResult_, iri("<bla/input>"));
    auto exp = TurtleTriple{sub, pred, iri("<bla/input>")};
    ASSERT_EQ(p.triples_.back(), exp);

    string literal = "\"literal\"";
    p.setInputStream(literal);
    ASSERT_TRUE(p.object());
    ASSERT_EQ(p.lastParseResult_, lit(literal));
    exp = TurtleTriple{sub, pred, lit(literal)};
    ASSERT_EQ(p.triples_.back(), exp);

    // Blank node labels include the parser prefix (99) for cross-file
    // uniqueness.
    string blank = "_:someblank";
    p.setInputStream(blank);
    ASSERT_TRUE(p.object());
    ASSERT_EQ(p.lastParseResult_, bn("_:u_99_someblank"));

    exp = TurtleTriple{sub, pred, bn("_:u_99_someblank")};
    ASSERT_EQ(p.triples_.back(), exp);
  };
  runCommonTests(re2Parser());
  runCommonTests(ctreParser());
}

TEST(RdfParserTest, objectList) {
  auto runCommonTests = [](auto parser) {
    parser.activeSubject_ = iri("<s>");
    parser.activePredicate_ = iri("<p>");
    string objectL = " <ob1>, <ob2>, <ob3>";
    std::vector<TurtleTriple> exp;
    exp.push_back({iri("<s>"), iri("<p>"), iri("<ob1>")});
    exp.push_back({iri("<s>"), iri("<p>"), iri("<ob2>")});
    exp.push_back({iri("<s>"), iri("<p>"), iri("<ob3>")});
    parser.setInputStream(objectL);
    ASSERT_TRUE(parser.objectList());
    ASSERT_EQ(parser.triples_, exp);
    ASSERT_EQ(parser.getPosition(), objectL.size());

    parser.setInputStream("@noObject");
    ASSERT_FALSE(parser.objectList());

    parser.setInputStream("<obj1>, @illFormed");
    ASSERT_THROW(parser.objectList(), TurtleParser<Tokenizer>::ParseException);
  };
  runCommonTests(re2Parser());
  runCommonTests(ctreParser());
}

TEST(RdfParserTest, predicateObjectList) {
  auto runCommonTests = [](auto parser) {
    parser.activeSubject_ = iri("<s>");
    string predL = "\n <p1> <ob1>;<p2> \"ob2\",\n <ob3>";
    std::vector<TurtleTriple> exp;
    exp.push_back({iri("<s>"), iri("<p1>"), iri("<ob1>")});
    exp.push_back({iri("<s>"), iri("<p2>"), lit("\"ob2\"")});
    exp.push_back({iri("<s>"), iri("<p2>"), iri("<ob3>")});
    parser.setInputStream(predL);
    ASSERT_TRUE(parser.predicateObjectList());
    ASSERT_EQ(parser.triples_, exp);
    ASSERT_EQ(parser.getPosition(), predL.size());
  };
  runCommonTests(re2Parser());
  runCommonTests(ctreParser());
}

TEST(RdfParserTest, numericLiteral) {
  std::vector<std::string> literals{"2",   "-2",     "42.209",   "-42.239",
                                    ".74", "2.3e12", "2.34E-14", "-0.3e2",
                                    "3E2", "-14E-1", ".1E1",     "-.2E0"};
  std::vector<TripleComponent> expected{2,   -2,     42.209,   -42.239,
                                        .74, 2.3e12, 2.34e-14, -0.3e2,
                                        3e2, -14e-1, .1e1,     -.2e0};

  auto checkRe2 = checkParseResult<Re2Parser, &Re2Parser::numericLiteral>;
  auto checkCtre = checkParseResult<CtreParser, &CtreParser::numericLiteral>;
  for (size_t i = 0; i < literals.size(); ++i) {
    checkRe2(literals[i], expected[i]);
    checkCtre(literals[i], expected[i]);
  }
}

TEST(RdfParserTest, numericLiteralErrorBehavior) {
  auto assertParsingFails = [](auto& parser, std::string input,
                               ad_utility::source_location loc =
                                   AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    ASSERT_THROW(parseAllTriples(parser, input), Re2Parser::ParseException);
  };

  auto testTripleObjects =
      [](auto& parser, std::vector<std::string> triples, auto expectedObjects,
         ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(loc);
        for (size_t i = 0; i < triples.size(); ++i) {
          const auto& triple = triples[i];
          std::vector<TurtleTriple> result;
          ASSERT_NO_THROW(result = parseAllTriples(parser, triple));
          ASSERT_EQ(result.size(), 1ul);
          ASSERT_EQ(result[0].object_, expectedObjects[i]);
        }
      };
  auto runCommonTests = [&assertParsingFails, &testTripleObjects](
                            const auto& p, ad_utility::source_location loc =
                                               AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    using Parser = std::decay_t<decltype(p)>;
    {
      // Test the default mode (overflowing integers throw an exception).
      std::vector<std::string> inputs{
          "<a> <b> 99999999999999999999999",
          "<a> <b> \"99999999999999999999\"^^xsd:integer",
          "<a> <b> \"9999.0\"^^xsd:integer",
          "<a> <b> \"-9999.0\"^^xsd:int",
          "<a> <b> \"9999E4\"^^xsd:integer",
          "<a> <b> \"9999E4\"^^xsd:int",
          "<a> <b> \"kartoffelsalat\"^^xsd:integer",
          "<a> <b> \"123kartoffel\"^^xsd:integer",
          "<a> <b> \"kartoffelsalat\"^^xsd:double",
          "<a> <b> \"123kartoffel\"^^xsd:decimal"};
      Parser parser{encodedIriManager()};
      parser.prefixMap()["xsd"] = iri("<http://www.w3.org/2001/XMLSchema#>");
      for (const auto& input : inputs) {
        assertParsingFails(parser, input);
      }
    }
    {
      // These all work when the datatype is double.
      std::vector<std::string> inputs{
          "<a> <b> 99999999999999999999999.0",
          "<a> <b> \"-9999999999999999999999\"^^xsd:double",
          "<a> <b> \"9999999999999999999999\"^^xsd:decimal",
          "<a> <b> \"99999999999999999999E4\"^^xsd:double",
          "<a> <b> \"99999999999999999999.0E4\"^^xsd:decimal"};
      std::vector<double> expectedObjects{
          99999999999999999999999.0, -9999999999999999999999.0,
          9999999999999999999999.0, 99999999999999999999E4,
          99999999999999999999E4};
      Parser parser{encodedIriManager()};
      parser.prefixMap()["xsd"] = iri("<http://www.w3.org/2001/XMLSchema#>");
      testTripleObjects(parser, inputs, expectedObjects);
    }
    {
      // Test the overflow to double mode.
      std::vector<std::string> nonWorkingInputs{
          "<a> <b> \"9999.0\"^^xsd:integer",
          "<a> <b> \"-9999.0\"^^xsd:int",
          "<a> <b> \"9999E4\"^^xsd:integer",
          "<a> <b> \"9999E4\"^^xsd:int",
          "<a> <b> \"kartoffelsalat\"^^xsd:integer",
          "<a> <b> \"123kartoffel\"^^xsd:integer"};
      Parser parser{encodedIriManager()};
      parser.prefixMap()["xsd"] = iri("<http://www.w3.org/2001/XMLSchema#>");
      parser.settings().integerOverflowBehavior_ =
          TurtleParserIntegerOverflowBehavior::OverflowingToDouble;
      for (const auto& input : nonWorkingInputs) {
        assertParsingFails(parser, input);
      }
      std::vector<std::string> workingInputs{
          "<a> <b> 99999999999999999999999",
          "<a> <b> \"-99999999999999999999\"^^xsd:integer",
      };
      std::vector<double> expectedDoubles{99999999999999999999999.0,
                                          -99999999999999999999.0};
      testTripleObjects(parser, workingInputs, expectedDoubles);
    }
    {
      // Test the "all integers become doubles" mode.
      std::vector<std::string> nonWorkingInputs{
          "<a> <b> \"kartoffelsalat\"^^xsd:integer",
          "<a> <b> \"123kartoffel\"^^xsd:integer"};
      Parser parser{encodedIriManager()};
      parser.prefixMap()["xsd"] = iri("<http://www.w3.org/2001/XMLSchema#>");
      parser.settings().integerOverflowBehavior_ =
          TurtleParserIntegerOverflowBehavior::AllToDouble;
      for (const auto& input : nonWorkingInputs) {
        assertParsingFails(parser, input);
      }
      std::vector<std::string> workingInputs{
          "<a> <b> \"123\"^^xsd:integer",
          "<a> <b> 456",
          "<a> <b> \"-9999.0\"^^xsd:integer",
          "<a> <b> \"9999.0\"^^xsd:short",
          "<a> <b> \"9999E4\"^^xsd:nonNegativeInteger",
          "<a> <b> \"9999E4\"^^xsd:int",
          "<a> <b> 99999999999999999999999",
          "<a> <b> \"99999999999999999999\"^^xsd:integer",
      };
      std::vector<double> expectedDoubles{123.0,
                                          456.0,
                                          -9999.0,
                                          9999.0,
                                          9999e4,
                                          9999e4,
                                          99999999999999999999999.0,
                                          99999999999999999999.0};
      testTripleObjects(parser, workingInputs, expectedDoubles);
    }
    {
      // Test the skipping of unsupported triples with the "overflow is error"
      // behavior.
      std::string input{
          "<a> <b> 123. <c> <d> 99999999999999999999999. <e> <f> 234"};
      std::vector<TurtleTriple> expected{{iri("<a>"), iri("<b>"), 123},
                                         {iri("<e>"), iri("<f>"), 234}};
      Parser parser{encodedIriManager()};
      parser.settings().invalidLiteralsAreSkipped_ = true;
      auto result = parseAllTriples(parser, input);
      ASSERT_EQ(result, expected);
    }
    {
      // Test the skipping of unsupported triples with the "overflow to double"
      // behavior.
      std::string input{
          "<a> <b> 99999999999999999999999. <c> <d> \"invalid\"^^xsd:integer . "
          "<e> <f> 234"};
      std::vector<TurtleTriple> expected{
          {iri("<a>"), iri("<b>"), 99999999999999999999999.0},
          {iri("<e>"), iri("<f>"), 234}};
      Parser parser{encodedIriManager()};
      parser.prefixMap()["xsd"] = iri("<http://www.w3.org/2001/XMLSchema#>");
      parser.settings().invalidLiteralsAreSkipped_ = true;
      parser.settings().integerOverflowBehavior_ =
          TurtleParserIntegerOverflowBehavior::OverflowingToDouble;
      auto result = parseAllTriples(parser, input);
      ASSERT_EQ(result, expected);
    }
  };
  runCommonTests(re2Parser());
  runCommonTests(ctreParser());
}

// Test that numeric escapes of UTF-16 surrogates and of values above U+10FFFF
// are an error in literals and in IRIs.
TEST(RdfParserTest, invalidNumericEscapes) {
  auto runTests = [](auto parser, ad_utility::source_location loc =
                                      AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    // A surrogate pair, a lone surrogate, a surrogate with eight digits, a
    // value above U+10FFFF and a surrogate pair in an IRI.
    for (std::string_view input :
         {R"(<a> <b> "\uD808\uDEC0"@akk .)", R"(<a> <b> "\uDEC0" .)",
          R"(<a> <b> "\U0000D808" .)", R"(<a> <b> "\U00110000" .)",
          R"(<a\uD808\uDEC0> <b> <c> .)"}) {
      expectParseFailure(parser, input, "numeric escape sequence for U+");
    }

    // With `invalidLiteralsAreSkipped_`, a triple with such a literal is
    // skipped, but such an IRI is still an error.
    parser.settings().invalidLiteralsAreSkipped_ = true;
    EXPECT_THAT(
        parseAllTriples(
            parser,
            R"(<a> <b> "\uD808\uDEC0"@akk . <c> <d> "\U000122C0"@akk .)"),
        ::testing::ElementsAre(TurtleTriple{iri("<c>"), iri("<d>"),
                                            lit("\"\U000122C0\"", "@akk")}));
    expectParseFailure(parser, R"(<a\uD808> <b> <c> .)",
                       "numeric escape sequence for U+");
  };
  runTests(re2Parser());
  runTests(ctreParser());
}

TEST(RdfParserTest, DateLiterals) {
  std::vector<std::string> dateLiterals{
      R"("2000-10-15"^^<)"s + XSD_DATE_TYPE + ">",
      R"("-2014-03-16T12:13:52"^^<)"s + XSD_DATETIME_TYPE + ">",
      R"("2084"^^<)"s + XSD_GYEAR_TYPE + ">",
      R"("2083-12"^^<)"s + XSD_GYEARMONTH_TYPE + ">"};
  using L = DateYearOrDuration;
  std::vector<DateYearOrDuration> expected{
      L{Date{2000, 10, 15}}, L{Date{-2014, 3, 16, 12, 13, 52}},
      L{Date{2084, 0, 0}}, L{Date{2083, 12, 0}}};

  for (size_t i = 0; i < dateLiterals.size(); ++i) {
    checkParseResult<Re2Parser, &Re2Parser::object>(dateLiterals[i],
                                                    expected[i]);
    checkParseResult<CtreParser, &CtreParser::object>(dateLiterals[i],
                                                      expected[i]);
  }

  std::vector<std::string> invalidDateLiterals{
      R"("2000-10"^^<)"s + XSD_DATE_TYPE + ">",
      R"("2000-50"^^<)"s + XSD_GYEARMONTH_TYPE + ">",
      R"("-2014-03-16T12:13"^^<)"s + XSD_DATETIME_TYPE + ">",
      R"("2084-12"^^<)"s + XSD_GYEAR_TYPE + ">",
      R"("20##"^^<)"s + XSD_GYEAR_TYPE + ">",
      R"("2083-12-13"^^<)"s + XSD_GYEARMONTH_TYPE + ">"};
  std::vector<TripleComponent::Literal> expectedInvalidDateLiterals{
      lit("\"2000-10\""),   lit("\"2000-50\""), lit(R"("-2014-03-16T12:13")"s),
      lit(R"("2084-12")"s), lit(R"("20##")"s),  lit(R"("2083-12-13")"s)};
  using L = DateYearOrDuration;
  for (size_t i = 0; i < invalidDateLiterals.size(); ++i) {
    checkParseResult<Re2Parser, &Re2Parser::object>(
        invalidDateLiterals[i], expectedInvalidDateLiterals[i]);
    checkParseResult<CtreParser, &CtreParser::object>(
        invalidDateLiterals[i], expectedInvalidDateLiterals[i]);
  }
}

TEST(RdfParserTest, DayTimeDurationLiterals) {
  std::vector<std::string> dayTimeDurationLiterals{
      R"("P0DT0H0M0.00S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("PT0S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("-P365DT23H23M59.99S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("-PT126.76S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("-P9999D"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("P23DT23.22S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("PT72H134M129.98S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">"};

  using L = DateYearOrDuration;
  auto positive = DayTimeDuration::Type::Positive;
  auto negative = DayTimeDuration::Type::Negative;

  std::vector<DateYearOrDuration> expected{
      L{DayTimeDuration{}},
      L{DayTimeDuration{}},
      L{DayTimeDuration{negative, 365, 23, 23, 59.9900}},
      L{DayTimeDuration{negative, 0, 0, 0, 126.7600}},
      L{DayTimeDuration{negative, 9999, 0, 0, 0.0000}},
      L{DayTimeDuration{positive, 23, 0, 0, 23.2200}},
      L{DayTimeDuration{positive, 0, 72, 134, 129.9800}}};

  for (size_t i = 0; i < dayTimeDurationLiterals.size(); ++i) {
    checkParseResult<Re2Parser, &Re2Parser::object>(dayTimeDurationLiterals[i],
                                                    expected[i]);
    checkParseResult<CtreParser, &CtreParser::object>(
        dayTimeDurationLiterals[i], expected[i]);
  }

  std::vector<std::string> invalidDayTimeDurationLiterals{
      R"("PinvalidDH2.53S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("P234D23H23M23.55S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("PH-33.33S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("P2001693"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("-98D59M59.99S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("-PDTS"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("P200000032DT4H3M4S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">",
      R"("-P1048576DT4H3M4.23S"^^<)"s + XSD_DAYTIME_DURATION_TYPE + ">"};

  std::vector<TripleComponent::Literal> expectedInvalidDayTimeDurationLiterals{
      lit("\"PinvalidDH2.53S\""),    lit("\"P234D23H23M23.55S\""),
      lit("\"PH-33.33S\""),          lit("\"P2001693\""),
      lit("\"-98D59M59.99S\""),      lit("\"-PDTS\""),
      lit("\"P200000032DT4H3M4S\""), lit("\"-P1048576DT4H3M4.23S\"")};

  for (size_t i = 0; i < invalidDayTimeDurationLiterals.size(); ++i) {
    checkParseResult<Re2Parser, &Re2Parser::object>(
        invalidDayTimeDurationLiterals[i],
        expectedInvalidDayTimeDurationLiterals[i]);
    checkParseResult<CtreParser, &CtreParser::object>(
        invalidDayTimeDurationLiterals[i],
        expectedInvalidDayTimeDurationLiterals[i]);
  }
}

TEST(RdfParserTest, booleanLiteral) {
  auto runCommonTests = [](const auto& ruleChecker, const auto& ruleParser) {
    ruleChecker("true", true);
    ruleChecker("false", false);
    ASSERT_FALSE(ruleParser("maybe"));
  };
  runCommonTests(checkParseResult<Re2Parser, &Re2Parser::booleanLiteral>,
                 parseRule<Re2Parser, &Re2Parser::booleanLiteral>);
  runCommonTests(checkParseResult<CtreParser, &CtreParser::booleanLiteral>,
                 parseRule<CtreParser, &CtreParser::booleanLiteral>);
}

TEST(RdfParserTest, booleanLiteralLongForm) {
  auto runCommonTests = [](const auto& ruleChecker) {
    ruleChecker("\"true\"^^<http://www.w3.org/2001/XMLSchema#boolean>", true);
    ruleChecker("\"false\"^^<http://www.w3.org/2001/XMLSchema#boolean>", false);
    ruleChecker("\"1\"^^<http://www.w3.org/2001/XMLSchema#boolean>",
                Id::makeBoolFromZeroOrOne(true));
    ruleChecker("\"0\"^^<http://www.w3.org/2001/XMLSchema#boolean>",
                Id::makeBoolFromZeroOrOne(false));
    EXPECT_THROW(
        ruleChecker("\"maybe\"^^<http://www.w3.org/2001/XMLSchema#boolean>",
                    Id::makeUndefined()),
        ParseException);
  };
  runCommonTests(checkParseResult<Re2Parser, &Re2Parser::rdfLiteral>);
  runCommonTests(checkParseResult<CtreParser, &CtreParser::rdfLiteral>);
}

TEST(RdfParserTest, collection) {
  auto runCommonTests = [](const auto& checker) {
    using TC = TripleComponent;
    using TT = TurtleTriple;
    auto nil = iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>");
    auto first = iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>");
    auto rest = iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>");

    checker("()", nil);

    checker("(42 <alpha> \"me\")", TC{bn("_:g_22_0")}, {},
            std::vector<TT>{{bn("_:g_22_0"), first, 42},
                            {bn("_:g_22_0"), rest, bn("_:g_22_1")},
                            {bn("_:g_22_1"), first, iri("<alpha>")},
                            {bn("_:g_22_1"), rest, bn("_:g_22_2")},
                            {bn("_:g_22_2"), first, lit("\"me\"")},
                            {bn("_:g_22_2"), rest, nil}});
  };
  runCommonTests(checkParseResult<Re2Parser, &Re2Parser::collection, 22>);
  runCommonTests(checkParseResult<CtreParser, &CtreParser::collection, 22>);

  auto testPrefixedNames = [](auto p) {
    auto first = iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>");
    auto rest = iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>");
    auto nil = iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>");
    p.prefixMap()["p"] = iri("<http://example.org/>");

    string collection = "(p:a p:b)";
    std::vector<TurtleTriple> exp = {
        {bn("_:g_22_0"), first, iri("<http://example.org/a>")},
        {bn("_:g_22_0"), rest, bn("_:g_22_1")},
        {bn("_:g_22_1"), first, iri("<http://example.org/b>")},
        {bn("_:g_22_1"), rest, nil}};
    p.setInputStream(collection);
    p.setBlankNodePrefixOnlyForTesting(22);
    ASSERT_TRUE(p.collection());
    ASSERT_EQ(p.triples_, exp);
    ASSERT_EQ(p.getPosition(), collection.size());
  };
  testPrefixedNames(re2Parser());
  testPrefixedNames(ctreParser());
}

// Test the parsing of an IRI reference.
TEST(RdfParserTest, iriref) {
  ENFORCE_LOG_LEVEL_OR_SKIP(WARN);
  // Run test for given parser.
  auto runTestsForParser = [](auto parser) {
    std::string iriref_1 = "<fine>";
    std::string iriref_2 = "<okay ish>";
    std::string iriref_3 = "<not\x19okay_for_RE2>";
    std::string iriref_4 = "<throws\"exception>";
    std::string iriref_5 = "no iriref at all";
    // The first IRI ref is fine for both parsers.
    parser.setInputStream(iriref_1);
    ASSERT_TRUE(parser.iriref());
    ASSERT_EQ(parser.lastParseResult_, iri(iriref_1));
    // The second IRI ref is accepted by both parsers, but produces a
    // warning for the Re2Parser.
    testing::internal::CaptureStdout();
    parser.setInputStream(iriref_2);
    ASSERT_TRUE(parser.iriref());
    ASSERT_EQ(parser.lastParseResult_, iri(iriref_2));
    std::string warning = testing::internal::GetCapturedStdout();
    if constexpr (std::is_same_v<decltype(parser), CtreParser>) {
      EXPECT_EQ(warning, "");
    } else {
      EXPECT_THAT(warning, ::testing::HasSubstr("not standard-compliant"));
      EXPECT_THAT(warning, ::testing::HasSubstr(iriref_2));
    }
    // The third IRI ref is accepted by the CtreParser, but not by the
    // Re2Parser.
    parser.setInputStream(iriref_3);
    if constexpr (std::is_same_v<decltype(parser), CtreParser>) {
      ASSERT_TRUE(parser.iriref());
      ASSERT_EQ(parser.lastParseResult_, iri(iriref_3));
    } else {
      ASSERT_FALSE(parser.iriref());
    }
    // The fourth IRI ref throws an exception when parsed (because " is
    // encountered before the closing >).
    parser.setInputStream(iriref_4);
    ASSERT_THROW(parser.iriref(), TurtleParser<Tokenizer>::ParseException);
    // The fifth IRI ref is not recognized as an IRI ref.
    parser.setInputStream(iriref_5);
    ASSERT_FALSE(parser.iriref());
  };
  // Run tests for both parsers and reset std::cout.
  runTestsForParser(re2Parser());
  runTestsForParser(ctreParser());
}

// Test the parsing of IRI references in the presence of a base IRI.
TEST(RdfParserTest, irirefWithBase) {
  auto runTestsForParser = [](auto parser) {
    auto parse = [&parser](std::string input) {
      parser.setInputStream(absl::StrCat("@base <http://ex/> . ", input));
      EXPECT_TRUE(parser.base());
      EXPECT_TRUE(parser.iriref());
      return parser.lastParseResult_.getIri().toStringRepresentation();
    };
    EXPECT_EQ(parse("<a>"), "<http://ex/a>");
    EXPECT_EQ(parse("<../a/./b>"), "<http://ex/a/b>");
    EXPECT_EQ(parse("<http://other/a>"), "<http://other/a>");
    // Non-ASCII characters are allowed in IRIs (regression test for #3885).
    EXPECT_EQ(parse("<escé>"), "<http://ex/escé>");
    EXPECT_EQ(parse("<http://ex/escé>"), "<http://ex/escé>");
    EXPECT_EQ(parse(R"(<esc\u00E9>)"), "<http://ex/escé>");
    // IRI references that are not valid according to RFC 3987 are resolved
    // leniently, the invalid parts are kept as they are.
    EXPECT_EQ(parse(R"(<a\u0020b>)"), "<http://ex/a b>");
    EXPECT_EQ(parse("<a%zz>"), "<http://ex/a%zz>");
    EXPECT_EQ(parse("<//[x/../y>"), "<http://[x/y>");
    // Absolute IRIs are kept as they are.
    EXPECT_EQ(parse("<http://ex/a/../b>"), "<http://ex/a/../b>");

    // A base IRI must be absolute, but it doesn't have to be valid.
    for (std::string input : {"@base <relative> .", "@base <//ex/a> ."}) {
      parser.baseIri().reset();
      parser.setInputStream(input);
      AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
          parser.base(), ::testing::HasSubstr("not an absolute IRI"),
          TurtleParser<Tokenizer>::ParseException);
    }
    parser.baseIri().reset();
    parser.setInputStream(R"(@base <http://ex/\u0020/> . <a>)");
    EXPECT_TRUE(parser.base());
    EXPECT_TRUE(parser.iriref());
    EXPECT_EQ(parser.lastParseResult_.getIri().toStringRepresentation(),
              "<http://ex/ /a>");

    // A relative base IRI is resolved against the previous one.
    parser.baseIri().reset();
    parser.setInputStream("@base <http://ex/a/> . @base <b/> . <c>");
    EXPECT_TRUE(parser.base());
    EXPECT_TRUE(parser.base());
    EXPECT_TRUE(parser.iriref());
    EXPECT_EQ(parser.lastParseResult_.getIri().toStringRepresentation(),
              "<http://ex/a/b/c>");
  };
  runTestsForParser(re2Parser());
  runTestsForParser(ctreParser());
}

// True iff `Parser` is one of the parsers that read several input files at
// once, which `forAllMultifileParsers` below iterates over. These are
// constructed from an `InputRangeTypeErased` of file specifications, unlike all
// the other parsers, which read a single file.
template <typename Parser>
CPP_concept isMultifileParser =
    ad_utility::SimilarToAny<Parser, RdfMultifileParser,
                             RdfMultifileParserViaAsync>;

// Parse the file at `filename` using a parser of type `Parser` and return the
// sorted result. The default size for the parse buffer in the following tests
// is 1 kB (which is much less than the default value
// `DEFAULT_PARSER_BUFFER_SIZE` defined in `src/global/Constants.h`).
// `Filetype::Turtle` is hardcoded because all `Parser` instantiations used
// below are Turtle-based. The `baseIri` is the initial base IRI of the file
// (see `InputFileSpecification::baseIri_`).
template <typename Parser>
std::vector<TurtleTriple> parseFromFile(
    const std::string& filename, ad_utility::MemorySize bufferSize = 1_kB,
    std::optional<std::string> baseIri = std::nullopt) {
  qlever::InputFileSpecification spec{filename, qlever::Filetype::Turtle,
                                      std::nullopt};
  if (baseIri.has_value()) {
    spec.baseIri_ = qlever::util::ParsedIri{baseIri.value()};
  }
  auto parser = [&]() {
    if constexpr (isMultifileParser<Parser>) {
      return Parser{ad_utility::InputRangeTypeErased{
                        std::vector<qlever::InputFileSpecification>{spec}},
                    encodedIriManager(), bufferSize};
    } else {
      return Parser{spec, bufferSize, encodedIriManager()};
    }
  }();

  std::vector<TurtleTriple> result;
  while (auto batch = parser.getBatch()) {
    result.insert(result.end(), batch.value().begin(), batch.value().end());
  }
  return result;
}

// Run a function that takes a type identity of the parser as the first argument
// and possible additional args, and run this function for all the different
// parsers that can read from a file (stream and parallel parser, with all the
// combinations of the different tokenizers). The parallel parsers are the
// `RdfAsyncParallelParser` instantiations behind the synchronous
// `RdfParallelParserViaAsync` interface.
template <typename Function, typename... Args>
auto forAllParallelParsers(const Function& function, const Args&... args) {
  function(ti<RdfParallelParserViaAsync<TurtleParser<Tokenizer>>>, args...);
  function(ti<RdfParallelParserViaAsync<TurtleParser<TokenizerCtre>>>, args...);
}
template <typename Function, typename... Args>
auto forAllMultifileParsers(const Function& function, const Args&... args) {
  function(ti<RdfMultifileParser>, args...);
  function(ti<RdfMultifileParserViaAsync>, args...);
}

template <typename Function, typename... Args>
auto forAllParsers(const Function& function, const Args&... args) {
  function(ti<RdfStreamParser<TurtleParser<Tokenizer>>>, args...);
  function(ti<RdfStreamParser<TurtleParser<TokenizerCtre>>>, args...);
  forAllParallelParsers(function, args...);
  forAllMultifileParsers(function, args...);
}

TEST(RdfParserTest, TurtleStreamAndParallelParser) {
  std::string filename{"turtleStreamAndParallelParserTest.dat"};
  std::vector<TurtleTriple> expectedTriples;
  {
    auto of = ad_utility::makeOfstream(filename);
    for (size_t i = 0; i < 1'000; ++i) {
      auto subject = absl::StrCat("<", i / 100, ">");
      auto predicate = absl::StrCat("<", i / 10, ">");
      auto object = absl::StrCat("<", i, ">");
      of << subject << ' ' << predicate << ' ' << object << ".\n";
      expectedTriples.emplace_back(iri(subject), iri(predicate), iri(object));
    }
  }

  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    auto result = parseFromFile<Parser>(filename);
    EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expectedTriples));
  };

  forAllParsers(testWithParser);
  forAllMultifileParsers(testWithParser);
  ad_utility::deleteFile(filename);
}

// Test that all the parsers resolve relative IRIs against the initial base IRI
// of the input (see `InputFileSpecification::baseIri_`) until the input
// declares its own base IRI, and that the initial base IRI must be absolute.
TEST(RdfParserTest, initialBaseIri) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&filename](auto t) {
    using Parser = typename decltype(t)::type;
    auto parse = [&filename](std::string_view input,
                             std::optional<std::string> baseIri) {
      ad_utility::makeOfstream(filename) << input;
      return parseFromFile<Parser>(filename, 1_kB, std::move(baseIri));
    };
    using ::testing::ElementsAre;

    // Relative IRIs, also in a prefix declaration, are resolved against the
    // initial base IRI.
    EXPECT_THAT(parse("@prefix p: <p/> .\n<a> p:b <../c> .\n", "http://ex/d/"),
                ElementsAre(IsRdfTriple(iri("<http://ex/d/a>"),
                                        iri("<http://ex/d/p/b>"),
                                        iri("<http://ex/c>"))));

    // A base IRI that is declared in the input replaces the initial one (a
    // relative one is resolved against it).
    EXPECT_THAT(parse("@base <http://other/> .\n<a> <b> <c> .\n", "http://ex/"),
                ElementsAre(IsRdfTriple(iri("<http://other/a>"),
                                        iri("<http://other/b>"),
                                        iri("<http://other/c>"))));
    EXPECT_THAT(parse("@base <sub/> .\n<a> <b> <c> .\n", "http://ex/"),
                ElementsAre(IsRdfTriple(iri("<http://ex/sub/a>"),
                                        iri("<http://ex/sub/b>"),
                                        iri("<http://ex/sub/c>"))));

    // Without an initial base IRI, relative IRIs are kept as they are.
    EXPECT_THAT(parse("<a> <b> <c> .\n", std::nullopt),
                ElementsAre(IsRdfTriple(iri("<a>"), iri("<b>"), iri("<c>"))));

    // The initial base IRI must be absolute.
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse("<a> <b> <c> .\n", "relative/"),
        ::testing::HasSubstr("is not an absolute IRI"));

    // The initial base IRI must not have angle brackets.
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse("<a> <b> <c> .\n", "<http://ex/>"),
        ::testing::HasSubstr("without angle brackets"));
    AD_EXPECT_THROW_WITH_MESSAGE(parse("<a> <b> <c> .\n", "http://ex/>"),
                                 ::testing::HasSubstr("contains `<` or `>`"));
  };
  forAllParsers(testWithParser);
}

// Test that `parseTriplesFromString` resolves relative IRIs against the given
// initial base IRI, also for N-Quads.
TEST(RdfParserTest, parseTriplesFromStringWithInitialBaseIri) {
  using ::testing::ElementsAre;
  qlever::util::ParsedIri base{"http://ex/a/"};

  // Turtle.
  EXPECT_THAT(
      Re2Parser::parseTriplesFromString("<b> <../c> <d> .", encodedIriManager(),
                                        {}, std::nullopt, base),
      ElementsAre(IsRdfTriple(iri("<http://ex/a/b>"), iri("<http://ex/c>"),
                              iri("<http://ex/a/d>"))));

  // N-Quads, where the graph IRI is resolved too.
  EXPECT_THAT(
      NQuadRe2Parser::parseTriplesFromString(
          "<b> <c> <d> <g> .", encodedIriManager(), {}, std::nullopt, base),
      ElementsAre(IsRdfTriple(iri("<http://ex/a/b>"), iri("<http://ex/a/c>"),
                              iri("<http://ex/a/d>"), iri("<http://ex/a/g>"))));
}

// _______________________________________________________________________
TEST(RdfParserTest, emptyInput) {
  std::string filename{"turtleParserEmptyInput.dat"};
  auto testWithParser = [&](auto t, std::string_view input = "") {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    auto result = parseFromFile<Parser>(filename);
    EXPECT_THAT(result, ::testing::ElementsAre());
    ad_utility::deleteFile(filename);
  };

  forAllParsers(testWithParser, "");
  std::string onlyPrefixes = "PREFIX bim: <http://www.bimm.bam.de/blubb/>";
  forAllParsers(testWithParser, onlyPrefixes);
  forAllMultifileParsers(testWithParser);
}

// ________________________________________________________________________
TEST(RdfParserTest, multilineComments) {
  std::string filename{"turtleParserMultilineComments.dat"};
  auto testWithParser = [&](auto t, std::string_view input,
                            const auto& expectedTriples) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    auto result = parseFromFile<Parser>(filename);
    EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expectedTriples));
    ad_utility::deleteFile(filename);
  };

  // Test an input with many lines that contain only comments and whitespace.
  // There was a bug for this case in a previous version of the parser.
  std::string input = R"(#Comments
  #at
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning
##the beginning

#and so on
<s> <p> <o> .
#comment

#comment
#commentnext
<s> <p> <o2> .

)";
  std::vector<TurtleTriple> expected{{iri("<s>"), iri("<p>"), iri("<o>")},
                                     {iri("<s>"), iri("<p>"), iri("<o2>")}};
  forAllParsers(testWithParser, input, expected);
}

// A comment that ends with a dot looks exactly like the end of a statement, but
// must not be used as the end of a block, because the statement it interrupts
// then remains unfinished.
TEST(RdfParserTest, commentThatEndsWithADot) {
  std::string filename{gtestCurrentTestName()};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::string statement = "<subject> <predicate> <object> .\n";
  std::string interruptedStatement =
      "<subject> # A comment that ends with a dot.\n<predicate> <object> .\n";
  ad_utility::makeOfstream(filename)
      << statement << interruptedStatement << statement;
  // A buffer that ends two bytes after the comment, such that the last dot
  // followed by a newline in the first block is the one inside the comment.
  auto bufferSize = ad_utility::MemorySize::bytes(
      statement.size() + interruptedStatement.find('\n') + 3);

  std::vector<TurtleTriple> expected(
      3, {iri("<subject>"), iri("<predicate>"), iri("<object>")});
  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    EXPECT_THAT(parseFromFile<Parser>(filename, bufferSize),
                ::testing::UnorderedElementsAreArray(expected));
  };
  forAllParsers(testWithParser);
}

// Test that an escape sequence in a prefixed name that is split by the end of
// a block does not fail, but makes the stream parser read more input.
TEST(RdfParserTest, escapeSequenceSplitByBlockBoundary) {
  // A file with one statement, whose subject has an escaped `;`.
  std::string filename{gtestCurrentTestName()};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::string prefix = "@prefix wd: <www.wikidata.org/> .\n";
  std::string statement = R"(wd:a\;b <y> <z> .)";
  ad_utility::makeOfstream(filename) << prefix << statement << '\n';

  // With a buffer that ends directly after the `\`, all parsers still yield
  // the triple.
  auto bufferSize =
      ad_utility::MemorySize::bytes(prefix.size() + statement.find('\\') + 1);
  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    EXPECT_THAT(parseFromFile<Parser>(filename, bufferSize),
                ::testing::ElementsAre(TurtleTriple{
                    iri("<www.wikidata.org/a;b>"), iri("<y>"), iri("<z>")}));
  };
  forAllParsers(testWithParser);
}

// Test that a comment at the end of the input needs no trailing newline (the
// end of the input also ends the comment), and that a `\r` ends a comment.
TEST(RdfParserTest, commentAtEndOfInputWithoutNewline) {
  std::string filename{gtestCurrentTestName()};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](auto t, std::string_view input,
                            const std::vector<TurtleTriple>& expected) {
    using Parser = typename decltype(t)::type;
    ad_utility::makeOfstream(filename) << input;
    EXPECT_THAT(parseFromFile<Parser>(filename),
                ::testing::UnorderedElementsAreArray(expected));
  };
  std::vector<TurtleTriple> expected{{iri("<s>"), iri("<p>"), iri("<o>")}};
  forAllParsers(testWithParser, "<s> <p> <o> .\n# comment", expected);
  forAllParsers(testWithParser, "<s> <p> <o> . # comment", expected);
  forAllParsers(testWithParser, "# comment", std::vector<TurtleTriple>{});
  // A plain `\r` also ends a comment.
  forAllParsers(testWithParser, "# comment\r<s> <p> <o> .", expected);
}

// The same, but with a comment that is larger than the buffer, such that the
// `#` that starts it and the dot that ends it are in different blocks of the
// block source. The `#` is only visible to the search because the block source
// searches from the end of the previous statement on.
TEST(RdfParserTest, commentThatEndsWithADotAndIsLargerThanTheBuffer) {
  std::string filename{gtestCurrentTestName()};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::string statement = "<subject> <predicate> <object> .\n";
  // The comment is 100 bytes long, the statement it interrupts 134.
  std::string interruptedStatement = absl::StrCat(
      "<subject> # ", std::string(97, 'x'), ".\n<predicate> <object> .\n");
  ad_utility::makeOfstream(filename)
      << statement << interruptedStatement << statement;
  auto bufferSize = 80_B;

  // The interrupted statement doesn't fit into the buffer, so the parallel
  // parsers report that they cannot split the input, instead of cutting inside
  // the comment and then failing with a confusing parse error.
  auto testWithParallelParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    AD_EXPECT_THROW_WITH_MESSAGE(
        (parseFromFile<Parser>(filename, bufferSize)),
        ::testing::AllOf(
            ::testing::HasSubstr(
                absl::StrCat("Could not split the input \"", filename, "\"")),
            ::testing::HasSubstr("a dot that is followed by a newline")));
  };
  forAllParallelParsers(testWithParallelParser);

  // The serial parser can resume a statement that crosses a block boundary,
  // which is exactly the fix that the error message above suggests.
  std::vector<TurtleTriple> expected(
      3, {iri("<subject>"), iri("<predicate>"), iri("<object>")});
  auto testWithSerialParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    EXPECT_THAT(parseFromFile<Parser>(filename, bufferSize),
                ::testing::ElementsAreArray(expected));
  };
  testWithSerialParser(ti<RdfStreamParser<TurtleParser<Tokenizer>>>);
  testWithSerialParser(ti<RdfStreamParser<TurtleParser<TokenizerCtre>>>);
}

// Test that exceptions during the turtle parsing are properly propagated to the
// calling code. This is especially important for the parallel parsers where the
// actual parsing happens on background threads.
TEST(RdfParserTest, exceptionPropagation) {
  std::string filename{"turtleParserExceptionPropagation.dat"};
  auto testWithParser = [&](auto t, std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    AD_EXPECT_THROW_WITH_MESSAGE((parseFromFile<Parser>(filename)),
                                 ::testing::ContainsRegex("Parse error"));
    ad_utility::deleteFile(filename);
  };
  forAllParsers(testWithParser, "<missing> <object> .");
}

// Test that exceptions in the batched reading of the input file are properly
// propagated.
TEST(RdfParserTest, exceptionPropagationFileBufferReading) {
  std::string filename{"turtleParserExceptionPropagationFileBufferReading.dat"};
  auto testWithParser = [&](auto t, ad_utility::MemorySize bufferSize,
                            std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    AD_EXPECT_THROW_WITH_MESSAGE(
        (parseFromFile<Parser>(filename, bufferSize)),
        ::testing::AllOf(
            // The input has to be named, see issue #3288.
            ::testing::HasSubstr(
                absl::StrCat("Could not split the input \"", filename, "\"")),
            // What a block may end at, and which part of that rule goes
            // beyond what the Turtle grammar itself demands.
            ::testing::HasSubstr("a dot that is followed by a newline"),
            ::testing::HasSubstr("Turtle itself does not require that newline"),
            ::testing::HasSubstr("use `--parser-buffer-size`"),
            // These parsers do parse in parallel, so disabling that is a fix.
            ::testing::HasSubstr("use `--parallel-parsing false`")));
    ad_utility::deleteFile(filename);
  };
  // Input, where the first triple fits into a 40_B buffer, but the second
  // one does not.
  std::string inputWithLongTriple =
      "<subject> <predicate> <object> . \n "
      "<veryLongSubject> <veryLongPredicate> "
      "<veryLongObject> .";
  forAllParallelParsers(testWithParser, 40_B, inputWithLongTriple);
}

// Test that in parallel parsing scattered prefixes or base declarations lead to
// an exception
TEST(RdfParserTest, exceptionOnScatteredPrefixOrBaseInParallelParser) {
  std::string filename{"exceptionOnScatteredPrefixOrBaseInParallelParser.dat"};
  auto testWithParser = [&](auto t, ad_utility::MemorySize bufferSize,
                            std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    AD_EXPECT_THROW_WITH_MESSAGE(
        (parseFromFile<Parser>(filename, bufferSize)),
        ::testing::HasSubstr("'--parallel-parsing false'"));
    ad_utility::deleteFile(filename);
  };
  // Redefinition
  {
    std::string_view inputWithScatteredPrefix =
        "@prefix ex: <http://example.org/> . \n"
        "<subject> <predicate> <object> . \n "
        "@prefix ex: <http://other.example.org/> . \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredPrefix);
    std::string_view inputWithScatteredSparqlPrefix =
        "PREFIX ex: <http://example.org/> \n"
        "<subject> <predicate> <object> . \n "
        "PREFIX ex: <http://other.example.org/> \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredSparqlPrefix);
    std::string_view inputWithScatteredBase =
        "@base <http://example.org/> . \n"
        "<subject> <predicate> <object> . \n "
        "@base <http://other.example.org/> . \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredBase);
    std::string_view inputWithScatteredSparqlBase =
        "BASE <http://example.org/> \n"
        "<subject> <predicate> <object> . \n "
        "BASE <http://other.example.org/> \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredSparqlBase);
  }
  // New definition
  {
    std::string_view inputWithScatteredPrefix =
        "@prefix ex: <http://example.org/> . \n"
        "<subject> <predicate> <object> . \n "
        "@prefix ex1: <http://example.org/> . \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredPrefix);
    std::string_view inputWithScatteredSparqlPrefix =
        "PREFIX ex: <http://example.org/> \n"
        "<subject> <predicate> <object> . \n "
        "PREFIX ex1: <http://example.org/> \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredSparqlPrefix);
    std::string_view inputWithFirstBase =
        "<subject> <predicate> <object> . \n "
        "@base <http://example.org/> . \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithFirstBase);
    std::string_view inputWithFirstSparqlBase =
        "<subject> <predicate> <object> . \n "
        "BASE <http://example.org/> \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithFirstSparqlBase);
  }
  // Same root, different relative base
  {
    std::string_view inputWithScatteredBase =
        "@base <http://example.org/abc> . \n"
        "<subject> <predicate> <object> . \n "
        "@base <http://example.org/def> . \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredBase);
    std::string_view inputWithScatteredSparqlBase =
        "BASE <http://example.org/abc> \n"
        "<subject> <predicate> <object> . \n "
        "BASE <http://example.org/def> \n";
    forAllParallelParsers(testWithParser, 70_B, inputWithScatteredSparqlBase);
  }
}

// Test that in parallel parsing scattered prefixes or base declarations lead to
// an exception
TEST(RdfParserTest,
     noExceptionOnScatteredPrefixOrBaseRedeclarationInParallelParser) {
  std::string filename{
      "noExceptionOnScatteredPrefixOrBaseRedeclarationInParallelParser.dat"};
  auto testWithParser = [&](auto t, ad_utility::MemorySize bufferSize,
                            std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    EXPECT_NO_THROW(parseFromFile<Parser>(filename, bufferSize));
    ad_utility::deleteFile(filename);
  };
  std::string_view inputWithScatteredPrefix =
      "@prefix ex: <http://example.org/> . \n"
      "<subject> <predicate> <object> . \n "
      "@prefix ex: <http://example.org/> . \n";
  forAllParallelParsers(testWithParser, 70_B, inputWithScatteredPrefix);
  std::string_view inputWithScatteredSparqlPrefix =
      "PREFIX ex: <http://example.org/> \n"
      "<subject> <predicate> <object> . \n "
      "PREFIX ex: <http://example.org/> \n";
  forAllParallelParsers(testWithParser, 70_B, inputWithScatteredSparqlPrefix);
  std::string_view inputWithScatteredBase =
      "@base <http://example.org/> . \n"
      "<subject> <predicate> <object> . \n "
      "@base <http://example.org/> . \n";
  forAllParallelParsers(testWithParser, 70_B, inputWithScatteredBase);
  std::string_view inputWithScatteredSparqlBase =
      "BASE <http://example.org/> \n"
      "<subject> <predicate> <object> . \n "
      "BASE <http://example.org/> \n";
  forAllParallelParsers(testWithParser, 70_B, inputWithScatteredSparqlBase);
}

// Test for better error message in parallel parser when encountering a string
// literal parsing error.
TEST(RdfParserTest, betterErrorMessageOnMultilineLiteralError) {
  std::string filename{"betterErrorMessageOnMultilineLiteralError.dat"};
  auto testWithParser = [&filename](auto t, ad_utility::MemorySize bufferSize,
                                    std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    AD_EXPECT_THROW_WITH_MESSAGE(
        (parseFromFile<Parser>(filename, bufferSize)),
        ::testing::AllOf(::testing::HasSubstr("`--parallel-parsing false`"),
                         ::testing::HasSubstr("multiline string literal")));
    ad_utility::deleteFile(filename);
  };
  // Redefinition
  std::string_view inputWithMultilineString =
      "<subject1> <predicate1> <object1> . \n"
      "<subject2> <predicate2> \"\"\".\n\"\"\" . \n"
      "<subject3> <predicate3> <object3> . \n";
  forAllParallelParsers(testWithParser, 40_B, inputWithMultilineString);
}

// Test that the parallel parser's destructor can be run quickly and without
// blocking, even when there are still lots of blocks in the pipeline that are
// currently being parsed. Draining the pipeline would take on the order of
// seconds, so the bound below still proves the point but is generous enough
// for a loaded CI runner (20ms were not, see the frequent spurious failures in
// August 2026).
TEST(RdfParserTest, stopParsingOnOutsideFailure) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](auto t, std::string_view input) {
    using Parser = typename decltype(t)::type;
    ad_utility::makeOfstream(filename) << input;
    ad_utility::Timer timer{ad_utility::Timer::Stopped};
    {
      [[maybe_unused]] Parser parserChild = [&]() {
        if constexpr (isMultifileParser<Parser>) {
          return Parser{
              ad_utility::InputRangeTypeErased{
                  std::vector<qlever::InputFileSpecification>{
                      {filename, qlever::Filetype::Turtle, std::nullopt}}},
              encodedIriManager(), 40_B};
        } else {
          return Parser{qlever::InputFileSpecification{
                            filename, qlever::Filetype::Turtle, std::nullopt},
                        ad_utility::MemorySize::bytes(40), encodedIriManager()};
        }
      }();
      timer.cont();
    }
    EXPECT_LE(timer.msecs(), 200ms);
  };
  const std::string input = []() {
    std::string singleBlock = "<subject> <predicate> <object> . \n ";
    std::string longBlock;
    longBlock.reserve(200 * singleBlock.size());
    for ([[maybe_unused]] auto i : ad_utility::integerRange(200u)) {
      longBlock.append(singleBlock);
    }
    return longBlock;
  }();
  forAllParallelParsers(testWithParser, input);
  forAllMultifileParsers(testWithParser, input);
}

// The number of concurrent `asyncGetBatch()` calls (and the size of the thread
// pool that runs them) used by the tests for the asynchronous parsers below.
constexpr size_t defaultConcurrency = 4;

// Drain an already-constructed `AsyncRdfParserBase` (e.g. an
// `RdfAsyncParallelParser`, an `AsyncSerialParserAdapter`, or an
// `RdfAsyncMultifileParser`), keeping up to `concurrency` calls to
// `asyncGetBatch()` in flight at once, and return all the triples that were
// parsed. Because several calls may be in flight concurrently, batches (and
// hence triples) can complete out of order. The caller is responsible for the
// lifetime of `parser` and for running/joining whatever executor it uses.
std::vector<TurtleTriple> drainAsyncParser(AsyncRdfParserBase& parser,
                                           size_t concurrency) {
  using FutureBatch = std::future<std::optional<std::vector<TurtleTriple>>>;
  std::vector<FutureBatch> inFlight;
  for (size_t i = 0; i < concurrency; ++i) {
    inFlight.push_back(parser.asyncGetBatch(boost::asio::use_future));
  }

  std::vector<TurtleTriple> result;
  while (!inFlight.empty()) {
    auto future = std::move(inFlight.front());
    inFlight.erase(inFlight.begin());
    auto batch = future.get();
    if (batch.has_value()) {
      result.insert(result.end(), batch.value().begin(), batch.value().end());
      inFlight.push_back(parser.asyncGetBatch(boost::asio::use_future));
    }
  }
  return result;
}

// Construct an `AsyncParser` (e.g. `RdfAsyncParallelParser<TurtleParser<
// Tokenizer>>`) for `filename` and drain it via `drainAsyncParser`, keeping up
// to `concurrency` calls to `asyncGetBatch()` in flight at once.
template <typename AsyncParser>
std::vector<TurtleTriple> parseFromFileAsync(
    const std::string& filename, ad_utility::MemorySize bufferSize = 1_kB,
    size_t concurrency = defaultConcurrency) {
  boost::asio::thread_pool pool{concurrency};
  AsyncParser parser{pool.get_executor(),
                     qlever::InputFileSpecification{
                         filename, qlever::Filetype::Turtle, std::nullopt},
                     bufferSize, encodedIriManager()};
  // The parser has to outlive all of its in-flight `asyncGetBatch()` calls, so
  // the pool has to be joined while the parser is still alive. This matters on
  // the error path below, where `future.get()` throws and the calls that are
  // still in flight are abandoned.
  absl::Cleanup joinPool = [&pool] { pool.join(); };
  return drainAsyncParser(parser, concurrency);
}

// Run a function that takes a type identity of the parser as the first
// argument and possible additional args, and run this function for all the
// `RdfAsyncParallelParser` instantiations that correspond to the parsers
// exercised by `forAllParallelParsers`.
template <typename Function, typename... Args>
auto forAllAsyncParallelParsers(const Function& function, const Args&... args) {
  function(ti<RdfAsyncParallelParser<TurtleParser<Tokenizer>>>, args...);
  function(ti<RdfAsyncParallelParser<TurtleParser<TokenizerCtre>>>, args...);
}

// _____________________________________________________________________________
TEST(RdfParserTest, asyncParallelParserBasic) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::vector<TurtleTriple> expectedTriples;
  {
    auto of = ad_utility::makeOfstream(filename);
    for (size_t i = 0; i < 1'000; ++i) {
      auto subject = absl::StrCat("<", i / 100, ">");
      auto predicate = absl::StrCat("<", i / 10, ">");
      auto object = absl::StrCat("<", i, ">");
      of << subject << ' ' << predicate << ' ' << object << ".\n";
      expectedTriples.emplace_back(iri(subject), iri(predicate), iri(object));
    }
  }

  auto testWithParser = [&](auto t, size_t concurrency) {
    using Parser = typename decltype(t)::type;
    auto result = parseFromFileAsync<Parser>(filename, 1_kB, concurrency);
    EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expectedTriples));
  };
  // Test with a single call in flight at a time as well as with several
  // concurrent calls, to exercise both the sequential and the concurrent
  // code paths of `asyncGetBatch()`.
  forAllAsyncParallelParsers(testWithParser, 1);
  forAllAsyncParallelParsers(testWithParser, 8);
}

// _____________________________________________________________________________
TEST(RdfParserTest, asyncParallelParserEmptyInput) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](auto t, std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    auto result = parseFromFileAsync<Parser>(filename);
    EXPECT_THAT(result, ::testing::ElementsAre());
  };

  forAllAsyncParallelParsers(testWithParser, "");
  std::string onlyPrefixes = "PREFIX bim: <http://www.bimm.bam.de/blubb/>";
  forAllAsyncParallelParsers(testWithParser, onlyPrefixes);
}

// Test that exceptions during the turtle parsing are properly propagated
// through the completion handler of `asyncGetBatch()`.
TEST(RdfParserTest, asyncParallelParserExceptionPropagation) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](auto t, std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    AD_EXPECT_THROW_WITH_MESSAGE((parseFromFileAsync<Parser>(filename)),
                                 ::testing::ContainsRegex("Parse error"));
  };
  forAllAsyncParallelParsers(testWithParser, "<missing> <object> .");
}

// Test that once a batch fails to parse, the error is reported exactly once and
// subsequent calls return `nullopt` to stop the caller's pipeline cleanly,
// instead of silently reporting EOF or re-throwing on every call.
TEST(RdfParserTest, asyncParallelParserHaltsOnFirstError) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    {
      // The whole (small) input consists of a single unparsable batch, so
      // without the "halt on first error" behavior, any call after the first
      // one would simply see a real end of input and report `nullopt`.
      auto of = ad_utility::makeOfstream(filename);
      of << "<missing> <object> .\n";
    }

    boost::asio::thread_pool pool{defaultConcurrency};
    Parser parser{pool.get_executor(),
                  qlever::InputFileSpecification{
                      filename, qlever::Filetype::Turtle, std::nullopt},
                  1_kB, encodedIriManager()};
    // See the comment in `parseFromFileAsync` above.
    absl::Cleanup joinPool = [&pool] { pool.join(); };

    // The first call encounters the parse error and propagates it.
    EXPECT_ANY_THROW(parser.asyncGetBatch(boost::asio::use_future).get());
    // Subsequent calls return nullopt to stop the pipeline cleanly.
    EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(),
              std::nullopt);
    EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(),
              std::nullopt);
  };
  forAllAsyncParallelParsers(testWithParser);
}

// Test that an error during the parsing of the header is treated exactly like
// an error during the parsing of a batch: the call that runs into it reports
// the error, and all subsequent calls return `nullopt`.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncParallelParserHaltsOnHeaderError) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    // The prefix declaration is broken, so the input fails to parse before a
    // single batch has been looked at.
    ad_utility::makeOfstream(filename)
        << "@prefix ex: notAnIri .\n<a> <b> <c> .\n";

    // The error of the first call is only inspected after the pool has been
    // joined, see the NOTE below.
    std::exception_ptr error;
    {
      boost::asio::thread_pool pool{defaultConcurrency};
      Parser parser{pool.get_executor(),
                    qlever::InputFileSpecification{
                        filename, qlever::Filetype::Turtle, std::nullopt},
                    1_kB, encodedIriManager()};
      // See the comment in `parseFromFileAsync` above.
      absl::Cleanup joinPool = [&pool] { pool.join(); };

      // The first call parses the header and runs into the error.
      try {
        parser.asyncGetBatch(boost::asio::use_future).get();
        ADD_FAILURE() << "No exception was thrown";
      } catch (...) {
        error = std::current_exception();
      }
      // Subsequent calls return nullopt to stop the pipeline cleanly.
      EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(),
                std::nullopt);
      EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(),
                std::nullopt);
    }

    // NOTE: The exception is captured above and only rethrown here, once the
    // pool is joined, because the exception object is owned by the shared
    // state of the `std::future` and the teardown of the coroutine releases
    // that state on a thread of the pool. Reading the message while that
    // teardown may still be running is reported as a data race by the thread
    // sanitizer, which cannot see the reference counting that makes it safe,
    // because that lives in an uninstrumented `libstdc++`.
    //
    // Byte position 12 lies inside the prefix declaration, so the error indeed
    // comes from the parsing of the header and not from the triple.
    ASSERT_NE(error, nullptr);
    AD_EXPECT_THROW_WITH_MESSAGE(
        std::rethrow_exception(error),
        ::testing::ContainsRegex("at byte position 12"));
  };
  forAllAsyncParallelParsers(testWithParser);
}

// Wrap a `TurtleParser<Tokenizer>`-based `RdfStreamParser` for `filename` (with
// the reduced buffer size of 1 kB used throughout this test) into an
// `AsyncSerialParserAdapter` that runs its `getBatch()` calls on `pool`.
AsyncSerialParserAdapter makeSerialAdapterForFile(
    boost::asio::thread_pool& pool, const std::string& filename) {
  return AsyncSerialParserAdapter{
      pool.get_executor(), [filename]() -> std::unique_ptr<RdfParserBase> {
        return std::make_unique<RdfStreamParser<TurtleParser<Tokenizer>>>(
            qlever::InputFileSpecification{filename, qlever::Filetype::Turtle,
                                           std::nullopt},
            1_kB, encodedIriManager());
      }};
}

// _____________________________________________________________________________
TEST(RdfParserTest, asyncSerialParserAdapterBasic) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::vector<TurtleTriple> expectedTriples;
  {
    auto of = ad_utility::makeOfstream(filename);
    for (size_t i = 0; i < 300; ++i) {
      auto subject = absl::StrCat("<", i / 100, ">");
      auto predicate = absl::StrCat("<", i / 10, ">");
      auto object = absl::StrCat("<", i, ">");
      of << subject << ' ' << predicate << ' ' << object << ".\n";
      expectedTriples.emplace_back(iri(subject), iri(predicate), iri(object));
    }
  }
  // Several concurrent `asyncGetBatch()` calls, even though the wrapped
  // `RdfStreamParser` only ever runs one `getBatch()` at a time (queued on the
  // adapter's strand).
  size_t concurrency = defaultConcurrency;
  boost::asio::thread_pool pool{concurrency};
  auto parser = makeSerialAdapterForFile(pool, filename);
  absl::Cleanup joinPool = [&pool] { pool.join(); };
  auto result = drainAsyncParser(parser, concurrency);
  EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expectedTriples));
}

// Test that the `AsyncSerialParserAdapter` rejects a factory that could never
// create a parser.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncSerialParserAdapterRequiresFactory) {
  boost::asio::thread_pool pool{1};
  absl::Cleanup joinPool = [&pool] { pool.join(); };
  AD_EXPECT_THROW_WITH_MESSAGE(
      (AsyncSerialParserAdapter{pool.get_executor(), nullptr}),
      ::testing::HasSubstr("parserFactory_ != nullptr"));
}

// Test that exceptions during the parsing are propagated through exactly one
// `asyncGetBatch()` call, and that every later call returns `nullopt` to stop
// the caller's pipeline cleanly.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncSerialParserAdapterExceptionPropagation) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  ad_utility::makeOfstream(filename) << "<missing> <object> .\n";

  boost::asio::thread_pool pool{defaultConcurrency};
  auto parser = makeSerialAdapterForFile(pool, filename);
  absl::Cleanup joinPool = [&pool] { pool.join(); };

  // The first call encounters the parse error and propagates it.
  EXPECT_ANY_THROW(parser.asyncGetBatch(boost::asio::use_future).get());
  // Subsequent calls return nullopt to stop the pipeline cleanly.
  EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(), std::nullopt);
  EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(), std::nullopt);
}

// Test that once the wrapped parser has reported the end of the input, every
// later `asyncGetBatch()` call keeps returning `nullopt`.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncSerialParserAdapterEofAfterExhaustion) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  ad_utility::makeOfstream(filename) << "<x> <y> <z> .\n";

  boost::asio::thread_pool pool{2};
  auto parser = makeSerialAdapterForFile(pool, filename);
  absl::Cleanup joinPool = [&pool] { pool.join(); };

  std::vector<TurtleTriple> result;
  while (auto batch = parser.asyncGetBatch(boost::asio::use_future).get()) {
    result.insert(result.end(), batch.value().begin(), batch.value().end());
  }
  EXPECT_THAT(result, ::testing::ElementsAre(
                          TurtleTriple{iri("<x>"), iri("<y>"), iri("<z>")}));
  // Further calls after EOF keep returning `nullopt`.
  EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(), std::nullopt);
  EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(), std::nullopt);
}

// _____________________________________________________________________________
// Test that the parse errors of all the parsers that read from a file name that
// file. An index build parses many files at the same time, so without the name
// an error cannot be attributed to any of them (see issue #3288).
TEST(RdfParserTest, parseErrorNamesTheInputFile) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename) << "<subject> <predicate> .\n";
  absl::Cleanup cleanup{[&filename]() { ad_utility::deleteFile(filename); }};

  auto testWithParser = [&filename](auto t) {
    using Parser = typename decltype(t)::type;
    AD_EXPECT_THROW_WITH_MESSAGE((parseFromFile<Parser>(filename)),
                                 ::testing::HasSubstr(absl::StrCat(
                                     "Parse error in \"", filename, "\"")));
  };
  forAllParsers(testWithParser);
}

// _____________________________________________________________________________
// Test that a parser that reads from an unnamed input (for example a term of a
// SPARQL query) keeps the shorter error message without a file name.
TEST(RdfParserTest, parseErrorOfStringParserHasNoInputName) {
  Re2Parser parser{encodedIriManager()};
  AD_EXPECT_THROW_WITH_MESSAGE(
      parseAllTriples(parser, "<subject> <predicate> ."),
      ::testing::AllOf(::testing::HasSubstr("Parse error at byte position"),
                       ::testing::Not(::testing::HasSubstr("Parse error in"))));
}

// Test the static `parseTriplesFromString`, with and without an input name for
// the error messages.
TEST(RdfParserTest, parseTriplesFromString) {
  // All triples of the input are returned, in the order of the input.
  auto triples = Re2Parser::parseTriplesFromString(
      "<s> <p> <o> . <s> <p> \"lit\" .", encodedIriManager());
  ASSERT_EQ(triples.size(), 2u);
  EXPECT_EQ(triples[0].subject_, ad_utility::testing::iri("<s>"));
  EXPECT_EQ(triples[0].object_, ad_utility::testing::iri("<o>"));
  EXPECT_EQ(triples[1].object_,
            ad_utility::testing::tripleComponentLiteral("\"lit\""));

  // An empty input has no triples.
  EXPECT_TRUE(
      Re2Parser::parseTriplesFromString("", encodedIriManager()).empty());

  // The message of a parse error names the input if and only if an input name
  // is given.
  AD_EXPECT_THROW_WITH_MESSAGE(
      Re2Parser::parseTriplesFromString("<s> <p> .", encodedIriManager(), {},
                                        "someInput"),
      ::testing::HasSubstr("Parse error in \"someInput\""));
  AD_EXPECT_THROW_WITH_MESSAGE(
      Re2Parser::parseTriplesFromString("<s> <p> .", encodedIriManager()),
      ::testing::AllOf(::testing::HasSubstr("Parse error at byte position"),
                       ::testing::Not(::testing::HasSubstr("Parse error in"))));

  // The `settings` are passed to the parser.
  RdfParserSettings allToDouble;
  allToDouble.integerOverflowBehavior_ =
      TurtleParserIntegerOverflowBehavior::AllToDouble;
  auto withSettings = Re2Parser::parseTriplesFromString(
      "<s> <p> 42 .", encodedIriManager(), allToDouble);
  ASSERT_EQ(withSettings.size(), 1u);
  EXPECT_EQ(withSettings[0].object_, TripleComponent{42.0});
}

// Test that a parse error of a parallel parser reports a byte position that is
// relative to the beginning of the input file, and not to the beginning of the
// block in which the error occurred. The offset of a block is tracked by
// `RdfAsyncParallelParser` and applied by
// `RdfParallelParsingState::parseBatch`.
// _____________________________________________________________________________
TEST(RdfParserTest, parallelParserReportsFileAbsoluteErrorPosition) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  // A header, then enough valid triples for the input to be split into many
  // blocks, and finally something that is not a triple at all.
  std::string input = "@prefix ex: <http://example.org/> .\n";
  for ([[maybe_unused]] auto i : ad_utility::integerRange(200u)) {
    absl::StrAppend(&input, "ex:s <p> ex:o .\n");
  }
  // The blocks are cut directly after a `.` that is followed by a newline, so
  // the block with the invalid input starts exactly here.
  size_t expectedPosition = input.size();
  absl::StrAppend(&input, "!!! not a triple\n");
  ad_utility::makeOfstream(filename) << input;
  absl::Cleanup cleanup{[&filename]() { ad_utility::deleteFile(filename); }};
  // Without the offset the reported position would be 0 (the error is at the
  // very beginning of its block), so the test cannot pass by accident.
  ASSERT_GT(expectedPosition, 3000u);

  auto testWithParser = [&filename, expectedPosition](auto t) {
    using Parser = typename decltype(t)::type;
    Parser parser{qlever::InputFileSpecification{
                      filename, qlever::Filetype::Turtle, std::nullopt},
                  100_B, encodedIriManager()};
    auto drain = [&parser]() {
      while (parser.getBatch()) {
      }
    };
    AD_EXPECT_THROW_WITH_MESSAGE(
        drain(), ::testing::HasSubstr(
                     absl::StrCat("at byte position ", expectedPosition, ":")));
  };
  forAllParallelParsers(testWithParser);
}

// Test that the parallel parsers report a parse position of 0, because they
// parse several blocks at once and hence have no single meaningful position
// (see `AsyncParserDriver::getParsePosition`).
// _____________________________________________________________________________
TEST(RdfParserTest, parallelParserGetParsePosition) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  ad_utility::makeOfstream(filename) << "<subject> <predicate> <object> .\n";
  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    Parser parser{qlever::InputFileSpecification{
                      filename, qlever::Filetype::Turtle, std::nullopt},
                  1_kB, encodedIriManager()};
    EXPECT_EQ(parser.getParsePosition(), 0u);
    // The position also stays 0 once the input has actually been parsed.
    EXPECT_THAT(parser.getBatch(), ::testing::Optional(::testing::SizeIs(1)));
    EXPECT_EQ(parser.getParsePosition(), 0u);
  };
  forAllParallelParsers(testWithParser);
}

// _____________________________________________________________________________
TEST(RdfParserTest, nQuadParser) {
  auto runTestsForParser = [](auto parser, ad_utility::source_location loc =
                                               AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    parser.setBlankNodePrefixOnlyForTesting(42);
    auto triples = parseAllTriples(
        parser,
        "<x> <y> <z> <g>. <x2> <y2> _:blank . <x2> <y2> \"literal\" _:blank2 "
        ".");
    auto iri = ad_utility::testing::iri;
    auto lit = ad_utility::testing::tripleComponentLiteral;
    std::vector<TurtleTriple> expected;
    expected.emplace_back(iri("<x>"), iri("<y>"), iri("<z>"), iri("<g>"));
    auto internalGraphId =
        qlever::specialIds().at(std::string{DEFAULT_GRAPH_IRI});
    // Blank node labels include the parser prefix (42) for cross-file
    // uniqueness.
    expected.emplace_back(iri("<x2>"), iri("<y2>"), bn("_:u_42_blank"),
                          internalGraphId);
    expected.emplace_back(iri("<x2>"), iri("<y2>"), lit("literal"),
                          bn("_:u_42_blank2"));
    EXPECT_THAT(triples, ::testing::ElementsAreArray(expected));

    auto expectParsingFails = [](const std::string& input,
                                 ad_utility::source_location loc =
                                     AD_CURRENT_SOURCE_LOC()) {
      auto trace = generateLocationTrace(loc);
      auto parser =
          RdfStringParser<NQuadParser<Tokenizer>>(encodedIriManager());
      EXPECT_ANY_THROW(parseAllTriples(parser, input));
    };

    expectParsingFails("<x> <y> <z> <g>");  // missing dot after last triple
    expectParsingFails("<x> 3 <z> <g> .");  // predicate must be an iriref
    expectParsingFails("3 <x> <z> <g> .");  // predicate must be an iriref
    expectParsingFails(
        "<x> <y> '''literalIllegal''' <g> .");  // No multiline literals in
                                                // NQuad
    // format.
  };
  runTestsForParser(NQuadRe2Parser{encodedIriManager()});
  runTestsForParser(NQuadCtreParser{encodedIriManager()});
}

// _____________________________________________________________________________
TEST(RdfParserTest, trigParser) {
  auto runTestsForParser = [](auto parser) {
    parser.setBlankNodePrefixOnlyForTesting(42);
    parser.setInputStream(
        "<s1> <p1> <o1> . "
        "GRAPH <g1> { <s2> <p2> <o2> . } "
        "<s3> <p3> <o3> . "
        "<g2> { <s4> <p4> <o4> . <s5> <p5> <o5> } "
        "{ <s6> <p6> <o6> . } "
        "_:b1 <p7> <o7> .");
    auto triples = parser.parseAndReturnAllTriples();
    auto internalGraphId =
        qlever::specialIds().at(std::string{DEFAULT_GRAPH_IRI});
    std::vector<TurtleTriple> expected;
    // A plain triple without any graph keyword lives in the default graph.
    expected.emplace_back(iri("<s1>"), iri("<p1>"), iri("<o1>"),
                          internalGraphId);
    // `GRAPH <label> { ... }` switches to the named graph for its block.
    expected.emplace_back(iri("<s2>"), iri("<p2>"), iri("<o2>"), iri("<g1>"));
    // The default graph is restored once the `GRAPH` block ends.
    expected.emplace_back(iri("<s3>"), iri("<p3>"), iri("<o3>"),
                          internalGraphId);
    // The `GRAPH` keyword is optional; a label directly followed by `{...}`
    // also switches to that named graph.
    expected.emplace_back(iri("<s4>"), iri("<p4>"), iri("<o4>"), iri("<g2>"));
    // The trailing dot before the closing `}` is optional.
    expected.emplace_back(iri("<s5>"), iri("<p5>"), iri("<o5>"), iri("<g2>"));
    // An anonymous (label-less) `{...}` block uses the default graph.
    expected.emplace_back(iri("<s6>"), iri("<p6>"), iri("<o6>"),
                          internalGraphId);
    // Blank node labels include the parser prefix (42) for cross-file
    // uniqueness, same as for plain Turtle and N-Quads.
    expected.emplace_back("_:u_42_b1", iri("<p7>"), iri("<o7>"),
                          internalGraphId);
    EXPECT_THAT(triples, ::testing::ElementsAreArray(expected));

    auto expectParsingFails = [](const std::string& input) {
      auto failingParser = decltype(parser)(encodedIriManager());
      failingParser.setInputStream(input);
      EXPECT_ANY_THROW(failingParser.parseAndReturnAllTriples());
    };

    // `GRAPH` must be followed by a label.
    expectParsingFails("GRAPH { <x> <y> <z> . }");
    // The label after `GRAPH` must be followed by a `{...}` block.
    expectParsingFails("GRAPH <g> <x> <y> <z> .");
    // Missing closing brace.
    expectParsingFails("<g> { <x> <y> <z> .");
  };
  runTestsForParser(TriGRe2Parser{encodedIriManager()});
  runTestsForParser(TriGCtreParser{encodedIriManager()});
}

// Test that a `GRAPH` block that doesn't fit into a single parser buffer is
// still parsed correctly: the stream parser backs up to the start of the
// block and retries with a larger buffer (see
// `RdfStreamParser::resetStateAndRead`), the same mechanism that already
// handles any other oversized Turtle statement.
// _____________________________________________________________________________
TEST(RdfParserTest, trigGraphBlockLargerThanTheBuffer) {
  std::string filename{gtestCurrentTestName()};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::string statement = "<s0> <p0> <o0> .\n";
  std::string graphBlock =
      "GRAPH <g> {\n<s1> <p1> <o1> .\n<s2> <p2> <o2> .\n}\n";
  ad_utility::makeOfstream(filename) << statement << graphBlock << statement;

  auto internalGraphId =
      qlever::specialIds().at(std::string{DEFAULT_GRAPH_IRI});
  std::vector<TurtleTriple> expected{
      {iri("<s0>"), iri("<p0>"), iri("<o0>"), internalGraphId},
      {iri("<s1>"), iri("<p1>"), iri("<o1>"), iri("<g>")},
      {iri("<s2>"), iri("<p2>"), iri("<o2>"), iri("<g>")},
      {iri("<s0>"), iri("<p0>"), iri("<o0>"), internalGraphId}};

  // `graphBlock` alone is larger than this, so parsing it needs several
  // buffer refills while still inside the block.
  auto bufferSize = 20_B;
  auto testWithParser = [&](auto t) {
    using Parser = typename decltype(t)::type;
    Parser parser{qlever::InputFileSpecification{
                      filename, qlever::Filetype::TriG, std::nullopt},
                  bufferSize, encodedIriManager()};
    std::vector<TurtleTriple> result;
    while (auto batch = parser.getBatch()) {
      result.insert(result.end(), batch.value().begin(), batch.value().end());
    }
    EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
  };
  testWithParser(ti<RdfStreamParser<TriGParser<Tokenizer>>>);
  testWithParser(ti<RdfStreamParser<TriGParser<TokenizerCtre>>>);
}

// _____________________________________________________________________________
TEST(RdfParserTest, noGetBatchInStringParser) {
  auto runTestsForParser = [](auto parser) {
    parser.setInputStream("<x> <p> <o> .");
    EXPECT_ANY_THROW(parser.getBatch());
  };
  runTestsForParser(NQuadRe2Parser{encodedIriManager()});
  runTestsForParser(NQuadCtreParser{encodedIriManager()});
  runTestsForParser(TriGRe2Parser{encodedIriManager()});
  runTestsForParser(TriGCtreParser{encodedIriManager()});
  runTestsForParser(re2Parser());
  runTestsForParser(ctreParser());
}

// _____________________________________________________________________________
TEST(RdfParserTest, dummyParsePositionOfMultifileParsers) {
  auto runTestsForParser = [](auto t) {
    using Parser = typename decltype(t)::type;
    Parser parser{
        ad_utility::InputRangeTypeErased<qlever::InputFileSpecification>{},
        encodedIriManager()};
    EXPECT_EQ(parser.getParsePosition(), 0u);
  };
  forAllMultifileParsers(runTestsForParser);
}

// _____________________________________________________________________________
TEST(RdfParserTest, multifileParser) {
  auto impl = [](auto t, bool useParallelParser) {
    using Parser = typename decltype(t)::type;
    std::vector<TurtleTriple> expected;
    std::string ttl = "<x> <y> <z>. <x> <y> <z2>.";
    expected.push_back(TurtleTriple{iri("<x>"), iri("<y>"), iri("<z>"),
                                    iri("<defaultGraphTTL>")});
    expected.push_back(TurtleTriple{iri("<x>"), iri("<y>"), iri("<z2>"),
                                    iri("<defaultGraphTTL>")});
    std::string nq = "<x2> <y2> <z2> <g1>. <x3> <y3> <z3>.";
    expected.push_back(
        TurtleTriple{iri("<x2>"), iri("<y2>"), iri("<z2>"), iri("<g1>")});
    expected.push_back(TurtleTriple{iri("<x3>"), iri("<y3>"), iri("<z3>"),
                                    iri("<defaultGraphNQ>")});
    std::string file1 = absl::StrCat(gtestCurrentTestName(), "1.ttl");
    std::string file2 = absl::StrCat(gtestCurrentTestName(), "2.nq");
    ad_utility::makeOfstream(file1) << ttl;
    ad_utility::makeOfstream(file2) << nq;
    absl::Cleanup cleanup = [&file1, &file2] {
      ad_utility::deleteFile(file1);
      ad_utility::deleteFile(file2);
    };
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(file1, qlever::Filetype::Turtle, "defaultGraphTTL",
                       useParallelParser);
    specs.emplace_back(file2, qlever::Filetype::NQuad, "defaultGraphNQ",
                       useParallelParser);
    Parser p{ad_utility::InputRangeTypeErased{std::move(specs)},
             encodedIriManager()};
    std::vector<TurtleTriple> result;
    while (auto batch = p.getBatch()) {
      ql::ranges::copy(batch.value(), std::back_inserter(result));
    }
    EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expected));
  };
  forAllMultifileParsers(impl, true);
}

// Test that `RdfMultifileParser` parses a file that requests parallel parsing
// serially anyway (it has no parallel parser for a single file, see the comment
// on that class), and that it warns about that for each such file, naming it.
// _____________________________________________________________________________
TEST(RdfParserTest, multifileParserIgnoresRequestForParallelParsing) {
  ENFORCE_LOG_LEVEL_OR_SKIP(WARN);
  std::string file1 = absl::StrCat(gtestCurrentTestName(), "1.ttl");
  std::string file2 = absl::StrCat(gtestCurrentTestName(), "2.ttl");
  ad_utility::makeOfstream(file1) << "<x> <y> <z> .\n";
  ad_utility::makeOfstream(file2) << "<a> <b> <c> .\n";
  absl::Cleanup cleanup{[&file1, &file2]() {
    ad_utility::deleteFile(file1);
    ad_utility::deleteFile(file2);
  }};
  auto defaultGraph = qlever::specialIds().at(DEFAULT_GRAPH_IRI);
  std::vector<TurtleTriple> expected{
      {iri("<x>"), iri("<y>"), iri("<z>"), defaultGraph},
      {iri("<a>"), iri("<b>"), iri("<c>"), defaultGraph}};

  // Both input files request parallel parsing, so both are named in a warning.
  auto parse = [&file1, &file2]() {
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(file1, qlever::Filetype::Turtle, std::nullopt, true);
    specs.emplace_back(file2, qlever::Filetype::Turtle, std::nullopt, true);
    RdfMultifileParser parser{
        ad_utility::InputRangeTypeErased{std::move(specs)},
        encodedIriManager()};
    std::vector<TurtleTriple> result;
    while (auto batch = parser.getBatch()) {
      ql::ranges::copy(batch.value(), std::back_inserter(result));
    }
    return result;
  };

  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();
  EXPECT_THAT(parse(), ::testing::UnorderedElementsAreArray(expected));
  EXPECT_THAT(logStream.str(),
              ::testing::AllOf(
                  ::testing::HasSubstr(absl::StrCat(
                      "Parallel parsing was requested for the input file \"",
                      file1, "\"")),
                  ::testing::HasSubstr(absl::StrCat(
                      "Parallel parsing was requested for the input file \"",
                      file2, "\""))));
}

// _____________________________________________________________________________
// The `ascii-prefixes-only` setting selects the relaxed `TokenizerCtre` for all
// input files of the `RdfMultifileParser`. We detect which tokenizer was
// actually used via a prefixed name with a `{` in its local name, which is
// illegal in Turtle. The standard-compliant `Tokenizer` rejects it, whereas the
// relaxed parsing mode does not check the characters of a local name. NOTE:
// This is a property of `pnameLnRelaxed` (which bypasses the token regexes),
// not of the CTRE regexes themselves.
TEST(RdfParserTest, multifileParserSelectsTokenizer) {
  std::string filename = gtestCurrentTestName() + ".ttl";
  ad_utility::makeOfstream(filename)
      << R"(@prefix wd: <www.wikidata.org/> . wd:a{b <y> <z> .)";
  absl::Cleanup cleanup{[&filename]() { ad_utility::deleteFile(filename); }};

  auto parse = [&filename](bool useRelaxedParsing) {
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(filename, qlever::Filetype::Turtle, std::nullopt, false);
    RdfParserSettings settings;
    settings.useRelaxedParsing_ = useRelaxedParsing;
    RdfMultifileParser parser{
        ad_utility::InputRangeTypeErased{std::move(specs)}, encodedIriManager(),
        DEFAULT_PARSER_BUFFER_SIZE, settings};
    std::vector<TurtleTriple> result;
    while (auto batch = parser.getBatch()) {
      ql::ranges::copy(batch.value(), std::back_inserter(result));
    }
    return result;
  };

  // The standard-compliant tokenizer rejects the `{`.
  EXPECT_ANY_THROW(parse(false));

  // The relaxed tokenizer accepts it.
  EXPECT_THAT(parse(true),
              ::testing::ElementsAre(TurtleTriple{
                  iri("<www.wikidata.org/a{b>"), iri("<y>"), iri("<z>"),
                  qlever::specialIds().at(DEFAULT_GRAPH_IRI)}));
}

// Mirror `multifileParser` above, but for the asynchronous
// `RdfAsyncMultifileParser`, drained via several concurrent
// `asyncGetBatch(use_future)` calls from a `boost::asio::thread_pool`. Run
// for every combination of `parseInParallel_` for the two input files, so
// that a mix of a parallel and a serial file is exercised as well.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncMultifileParserBasic) {
  auto impl = [](bool parallel1, bool parallel2) {
    std::vector<TurtleTriple> expected;
    std::string ttl = "<x> <y> <z>. <x> <y> <z2>.";
    expected.push_back(TurtleTriple{iri("<x>"), iri("<y>"), iri("<z>"),
                                    iri("<defaultGraphTTL>")});
    expected.push_back(TurtleTriple{iri("<x>"), iri("<y>"), iri("<z2>"),
                                    iri("<defaultGraphTTL>")});
    std::string nq = "<x2> <y2> <z2> <g1>. <x3> <y3> <z3>.";
    expected.push_back(
        TurtleTriple{iri("<x2>"), iri("<y2>"), iri("<z2>"), iri("<g1>")});
    expected.push_back(TurtleTriple{iri("<x3>"), iri("<y3>"), iri("<z3>"),
                                    iri("<defaultGraphNQ>")});
    std::string file1 = absl::StrCat(gtestCurrentTestName(), "1.ttl");
    std::string file2 = absl::StrCat(gtestCurrentTestName(), "2.nq");
    ad_utility::makeOfstream(file1) << ttl;
    ad_utility::makeOfstream(file2) << nq;
    absl::Cleanup cleanup = [&file1, &file2] {
      ad_utility::deleteFile(file1);
      ad_utility::deleteFile(file2);
    };
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(file1, qlever::Filetype::Turtle, "defaultGraphTTL",
                       parallel1);
    specs.emplace_back(file2, qlever::Filetype::NQuad, "defaultGraphNQ",
                       parallel2);

    size_t concurrency = defaultConcurrency;
    boost::asio::thread_pool pool{concurrency};
    RdfAsyncMultifileParser parser{
        pool.get_executor(), ad_utility::InputRangeTypeErased{std::move(specs)},
        encodedIriManager()};
    absl::Cleanup joinPool = [&pool] { pool.join(); };
    auto result = drainAsyncParser(parser, concurrency);
    EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expected));
  };
  impl(true, true);
  impl(false, false);
  impl(true, false);
  impl(false, true);
}

// Test that the `RdfParserSettings` that are passed to the multifile parsers
// (`RdfMultifileParser` and `RdfAsyncMultifileParser`) reach the parsers of
// the individual files, for a file that is parsed in parallel as well as for
// one that is parsed serially. With the default settings, the overflowing
// integer and the invalid literal in the input are errors.
// _____________________________________________________________________________
TEST(RdfParserTest, multifileParsersHonorParserSettings) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename)
      << "<a> <b> 99999999999999999999999 .\n<c> <d> "
         "\"invalid\"^^<http://www.w3.org/2001/XMLSchema#integer> .\n"
         "<e> <f> 234 .\n";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::vector<TurtleTriple> expected{
      {iri("<a>"), iri("<b>"), 99999999999999999999999.0},
      {iri("<e>"), iri("<f>"), 234}};
  RdfParserSettings settings{
      TurtleParserIntegerOverflowBehavior::OverflowingToDouble, true};

  auto makeFiles = [&filename](bool parseInParallel) {
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(filename, qlever::Filetype::Turtle, std::nullopt,
                       parseInParallel);
    return ad_utility::InputRangeTypeErased{std::move(specs)};
  };
  auto drainSyncParser = [](RdfParserBase& parser) {
    std::vector<TurtleTriple> result;
    while (auto batch = parser.getBatch()) {
      ql::ranges::copy(batch.value(), std::back_inserter(result));
    }
    return result;
  };

  for (bool parseInParallel : {true, false}) {
    {
      RdfMultifileParser parser{makeFiles(parseInParallel), encodedIriManager(),
                                DEFAULT_PARSER_BUFFER_SIZE, settings};
      EXPECT_THAT(drainSyncParser(parser),
                  ::testing::UnorderedElementsAreArray(expected));
    }
    {
      boost::asio::thread_pool pool{defaultConcurrency};
      RdfAsyncMultifileParser parser{
          pool.get_executor(), makeFiles(parseInParallel), encodedIriManager(),
          DEFAULT_PARSER_BUFFER_SIZE, settings};
      absl::Cleanup joinPool = [&pool] { pool.join(); };
      EXPECT_THAT(drainAsyncParser(parser, defaultConcurrency),
                  ::testing::UnorderedElementsAreArray(expected));
    }
    // With the default settings, the input is rejected.
    {
      RdfMultifileParser parser{makeFiles(parseInParallel),
                                encodedIriManager()};
      EXPECT_ANY_THROW(drainSyncParser(parser));
    }
    {
      boost::asio::thread_pool pool{defaultConcurrency};
      RdfAsyncMultifileParser parser{
          pool.get_executor(), makeFiles(parseInParallel), encodedIriManager()};
      absl::Cleanup joinPool = [&pool] { pool.join(); };
      EXPECT_ANY_THROW(drainAsyncParser(parser, defaultConcurrency));
    }
  }
}

// _____________________________________________________________________________
TEST(RdfParserTest, asyncMultifileParserEmptyInput) {
  boost::asio::thread_pool pool{2};
  RdfAsyncMultifileParser parser{
      pool.get_executor(),
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification>{},
      encodedIriManager()};
  absl::Cleanup joinPool = [&pool] { pool.join(); };
  // An empty file list is exhausted immediately.
  EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(), std::nullopt);
}

// Test that a parse error in one of the files is propagated to exactly one
// `asyncGetBatch()` call, and that every later call (regardless of which file
// it would otherwise pick) returns `nullopt`, for both a parallel and a
// serial input file.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncMultifileParserHaltsOnFirstError) {
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto testWithParser = [&](bool useParallelParser) {
    ad_utility::makeOfstream(filename) << "<missing> <object> .\n";
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(filename, qlever::Filetype::Turtle, std::nullopt,
                       useParallelParser);

    boost::asio::thread_pool pool{defaultConcurrency};
    RdfAsyncMultifileParser parser{
        pool.get_executor(), ad_utility::InputRangeTypeErased{std::move(specs)},
        encodedIriManager()};
    absl::Cleanup joinPool = [&pool] { pool.join(); };

    // The first call encounters the parse error and propagates it.
    EXPECT_ANY_THROW(parser.asyncGetBatch(boost::asio::use_future).get());
    // Subsequent calls return nullopt to stop the pipeline cleanly.
    EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(),
              std::nullopt);
    EXPECT_EQ(parser.asyncGetBatch(boost::asio::use_future).get(),
              std::nullopt);
  };
  testWithParser(true);
  testWithParser(false);
}

// A block source that parks every request for a block instead of answering it,
// and later fails all the parked requests at once. It makes the scenario
// "several `asyncGetBatch()` calls of an `RdfAsyncMultifileParser` fail at the
// same time" deterministic (see the test below): while a request is parked,
// the coroutine that issued it is suspended, so the test can wait for all the
// requests to arrive without blocking a single thread of the executor.
class ParkingBlockSource : public qlever::parser::AsyncBlockSource {
 public:
  // The state that is shared by all the block sources of a single test, and
  // with the thread of the test itself.
  struct SharedState {
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<Handler> parkedHandlers_;
  };

 private:
  std::shared_ptr<SharedState> state_;

 public:
  ParkingBlockSource(const ql::any_io_executor& exec,
                     ad_utility::MemorySize blocksize,
                     std::shared_ptr<SharedState> state)
      : AsyncBlockSource{exec, blocksize}, state_{std::move(state)} {}

  // Return a factory for an `InputFileSpecification` that creates block
  // sources sharing the given `state`.
  static qlever::InputFileSpecification::AsyncBlockSourceFactory makeFactory(
      std::shared_ptr<SharedState> state) {
    return
        [state = std::move(state)](
            const ql::any_io_executor& exec, ad_utility::MemorySize blocksize,
            std::string_view) -> std::unique_ptr<AsyncBlockSource> {
          return std::make_unique<ParkingBlockSource>(exec, blocksize, state);
        };
  }

  // Wait until `numHandlers` requests have been parked, then fail all of them
  // with an exception.
  static void failAllOnceParked(SharedState& state, size_t numHandlers) {
    std::vector<Handler> handlers;
    {
      std::unique_lock lock{state.mutex_};
      state.cv_.wait(lock, [&state, numHandlers] {
        return state.parkedHandlers_.size() == numHandlers;
      });
      handlers = std::move(state.parkedHandlers_);
    }
    for (auto& handler : handlers) {
      std::move(handler)(
          std::make_exception_ptr(TestException{"parked block source"}),
          std::nullopt);
    }
  }

 protected:
  void asyncGetNextBlockImpl(Handler handler) override {
    std::unique_lock lock{state_->mutex_};
    state_->parkedHandlers_.push_back(std::move(handler));
    state_->cv_.notify_all();
  }
};

// Test the error semantics of `RdfAsyncMultifileParser` for the case that
// several `asyncGetBatch()` calls fail at the same time (the test above only
// covers calls that are made after the first error has already been reported):
// exactly one of them propagates the error, all the others report a clean end
// of the input.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncMultifileParserConcurrentErrors) {
  auto state = std::make_shared<ParkingBlockSource::SharedState>();
  // One file per concurrent call, so that each of the calls picks a file of
  // its own (see the scheduling policy of `RdfAsyncMultifileParser`) and hence
  // is parked by that file's block source.
  std::vector<qlever::InputFileSpecification> specs;
  for (size_t i = 0; i < defaultConcurrency; ++i) {
    specs.push_back(qlever::InputFileSpecification{
        qlever::InputFileSpecification::BufferFactoryAndDescription{
            ParkingBlockSource::makeFactory(state),
            absl::StrCat("parkedStream", i)},
        qlever::Filetype::Turtle, std::nullopt, true});
  }

  boost::asio::thread_pool pool{defaultConcurrency};
  RdfAsyncMultifileParser parser{
      pool.get_executor(), ad_utility::InputRangeTypeErased{std::move(specs)},
      encodedIriManager()};
  absl::Cleanup joinPool = [&pool] { pool.join(); };

  std::vector<std::future<std::optional<std::vector<TurtleTriple>>>> inFlight;
  for (size_t i = 0; i < defaultConcurrency; ++i) {
    inFlight.push_back(parser.asyncGetBatch(boost::asio::use_future));
  }
  // Once all the calls are parked, they are all failed simultaneously.
  ParkingBlockSource::failAllOnceParked(*state, defaultConcurrency);

  size_t numErrors = 0;
  for (auto& future : inFlight) {
    try {
      EXPECT_EQ(future.get(), std::nullopt);
    } catch (...) {
      ++numErrors;
    }
  }
  EXPECT_EQ(numErrors, 1u);
}

// The `RdfAsyncMultifileParser` counterpart of
// `multifileParserSelectsTokenizer` above: the `useRelaxedParsing_` setting
// selects the tokenizer for all files, exactly like the `ascii-prefixes-only`
// setting of `RdfMultifileParser`.
// _____________________________________________________________________________
TEST(RdfParserTest, asyncMultifileParserSelectsTokenizer) {
  std::string filename = gtestCurrentTestName() + ".ttl";
  ad_utility::makeOfstream(filename)
      << R"(@prefix wd: <www.wikidata.org/> . wd:a{b <y> <z> .)";
  absl::Cleanup cleanup{[&filename]() { ad_utility::deleteFile(filename); }};

  auto parse = [&filename](bool useRelaxedParsing) {
    std::vector<qlever::InputFileSpecification> specs;
    specs.emplace_back(filename, qlever::Filetype::Turtle, std::nullopt, false);
    boost::asio::thread_pool pool{2};
    RdfParserSettings settings;
    settings.useRelaxedParsing_ = useRelaxedParsing;
    RdfAsyncMultifileParser parser{
        pool.get_executor(), ad_utility::InputRangeTypeErased{std::move(specs)},
        encodedIriManager(), DEFAULT_PARSER_BUFFER_SIZE, settings};
    absl::Cleanup joinPool = [&pool] { pool.join(); };
    return drainAsyncParser(parser, 1);
  };

  // The standard-compliant tokenizer rejects the `{`.
  EXPECT_ANY_THROW(parse(false));

  // The relaxed tokenizer accepts it.
  EXPECT_THAT(parse(true),
              ::testing::ElementsAre(TurtleTriple{
                  iri("<www.wikidata.org/a{b>"), iri("<y>"), iri("<z>"),
                  qlever::specialIds().at(DEFAULT_GRAPH_IRI)}));
}

// Test the scheduling policy of `RdfAsyncMultifileParser` when there are more
// input files than concurrent callers: with only 2 concurrent calls and 5
// serial files, at least one call has to pick an already-open, busy file
// instead of opening a new one (see the class comment on
// `RdfAsyncMultifileParser` for the exact scheduling policy).
// _____________________________________________________________________________
TEST(RdfParserTest, asyncMultifileParserMoreFilesThanConcurrency) {
  std::vector<std::string> filenames;
  std::vector<TurtleTriple> expected;
  std::vector<qlever::InputFileSpecification> specs;
  for (size_t i = 0; i < 5; ++i) {
    std::string filename = absl::StrCat(gtestCurrentTestName(), i, ".ttl");
    filenames.push_back(filename);
    auto subject = absl::StrCat("<s", i, ">");
    auto predicate = absl::StrCat("<p", i, ">");
    auto object = absl::StrCat("<o", i, ">");
    ad_utility::makeOfstream(filename)
        << subject << ' ' << predicate << ' ' << object << " .\n";
    expected.push_back(TurtleTriple{iri(subject), iri(predicate), iri(object)});
    specs.emplace_back(filename, qlever::Filetype::Turtle, std::nullopt, false);
  }
  absl::Cleanup cleanup = [&filenames] {
    for (auto& filename : filenames) {
      ad_utility::deleteFile(filename);
    }
  };

  size_t concurrency = 2;
  boost::asio::thread_pool pool{concurrency};
  RdfAsyncMultifileParser parser{
      pool.get_executor(), ad_utility::InputRangeTypeErased{std::move(specs)},
      encodedIriManager()};
  absl::Cleanup joinPool = [&pool] { pool.join(); };
  auto result = drainAsyncParser(parser, concurrency);
  EXPECT_THAT(result, ::testing::UnorderedElementsAreArray(expected));
}

// _____________________________________________________________________________

TEST(RdfParserTest, specialPredicateA) {
  auto runCommonTests = [](const auto& checker) {
    checker(
        "@prefix a: <http://example.org/ontology/> . a:subject a:predicate "
        "\"object\" .",
        {}, {},
        std::vector<TurtleTriple>{
            {iri("<http://example.org/ontology/subject>"),
             iri("<http://example.org/ontology/predicate>"),
             lit("\"object\"")}});
    checker(
        "@prefix a: <http://example.org/ontology/> . a:subject a \"object\" .",
        {}, {},
        std::vector<TurtleTriple>{
            {iri("<http://example.org/ontology/subject>"),
             iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"),
             lit("\"object\"")}});
  };

  auto parseTwoStatements = [](auto& parser) {
    return parser.statement() && parser.statement();
  };

  auto checkRe2 = checkParseResult<Re2Parser, parseTwoStatements>;
  auto checkCTRE = checkParseResult<CtreParser, parseTwoStatements>;
  runCommonTests(checkRe2);
  runCommonTests(checkCTRE);
}

// _____________________________________________________________________________
TEST(RdfParserTest, payloadSmallerThanInitialChunkSize) {
  // Regression test for small payloads with long prefixes, where the initial
  // chunk size of 1000 of the former
  // `AsyncStatementBoundaryBlockSource::findRegexNearEnd` function is greater
  // than the total size of the payload.
  std::string filename{"payloadSmallerThanInitialChunkSize.dat"};
  auto testWithParser = [&](auto t, std::string_view input) {
    using Parser = typename decltype(t)::type;
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    auto result = parseFromFile<Parser>(filename);
    EXPECT_THAT(result, ::testing::ElementsAre(TurtleTriple{
                            iri("<http://vocab.getty.edu/aat/300312355>"),
                            iri("<http://www.w3.org/2000/01/rdf-schema#label>"),
                            lit("\"test\"")}));
    ad_utility::deleteFile(filename);
  };

  forAllParallelParsers(
      testWithParser,
      "@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>. \n"
      "@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#>.\n"
      "\n"
      "<http://vocab.getty.edu/aat/300312355> rdfs:label \"test\".");
}
// Test that blank node labels are consistent across batches when parsing in
// parallel (issue #2656). The same user-specified blank node label should get
// the same internal ID even when it appears in different batches.
TEST(RdfParserTest, blankNodeLabelsConsistentInParallelParsing) {
  std::string filename{"blankNodeLabelsConsistentInParallelParsing.dat"};
  auto testWithParser = [&](auto t, ad_utility::MemorySize bufferSize) {
    using Parser = typename decltype(t)::type;
    // Create input where the same blank node label appears multiple times,
    // with enough content to ensure batching happens with small buffer size.
    std::string input = R"(PREFIX ex: <http://example.org/>
ex:a ex:b _:blank .
ex:filler1 ex:filler2 ex:filler3 .
ex:filler4 ex:filler5 ex:filler6 .
_:blank ex:b ex:c .
)";
    {
      auto of = ad_utility::makeOfstream(filename);
      of << input;
    }
    auto result = parseFromFile<Parser>(filename, bufferSize);

    // Find the blank node ID used for _:blank by looking at the first triple
    // where it appears as the object.
    std::optional<TripleComponent> blankNodeId;
    for (const auto& triple : result) {
      if (triple.subject_ == iri("<http://example.org/a>") &&
          triple.predicate_ == iri("<http://example.org/b>")) {
        blankNodeId = triple.object_;
        break;
      }
    }
    ASSERT_TRUE(blankNodeId.has_value());

    // Verify that the same blank node ID is used as the subject in the second
    // occurrence of _:blank.
    bool foundAsSubject = false;
    for (const auto& triple : result) {
      if (triple.predicate_ == iri("<http://example.org/b>") &&
          triple.object_ == iri("<http://example.org/c>")) {
        EXPECT_EQ(triple.subject_, blankNodeId.value())
            << "Blank node label _:blank should have consistent ID across "
               "batches, but got different IDs: "
            << toRdfLiteral(blankNodeId.value()) << " vs "
            << toRdfLiteral(triple.subject_);
        foundAsSubject = true;
        break;
      }
    }
    EXPECT_TRUE(foundAsSubject)
        << "Second occurrence of _:blank should be found as subject";

    ad_utility::deleteFile(filename);
  };

  // Test with small buffer size to force batching
  forAllParallelParsers(testWithParser, 70_B);
}

// _____________________________________________________________________________
TEST(RdfParserTest, EncodedIriManagerUsage) {
  // Create an EncodedIriManager with test prefixes
  EncodedIriManager encodedIriManager{
      {"http://example.org/", "http://test.com/id/"}};

  // Create parsers with the EncodedIriManager
  auto re2ParserWithEncoding = [&]() { return Re2Parser{&encodedIriManager}; };
  auto ctreParserWithEncoding = [&]() {
    return CtreParser{&encodedIriManager};
  };

  // Test lambda that reduces boilerplate
  auto testIriAtPosition = [&](auto parserFactory, const std::string& tripleStr,
                               TripleComponent TurtleTriple::*position,
                               bool shouldEncode,
                               const std::string& expectedValue) {
    auto parser = parserFactory();
    parser.setInputStream(tripleStr);
    parser.turtleDoc();
    ASSERT_EQ(parser.getTriples().size(), 1);
    const auto& triple = parser.getTriples()[0];
    const auto& component = triple.*position;

    if (shouldEncode) {
      EXPECT_TRUE(component.isId());
      EXPECT_EQ(component.getId().getDatatype(), Datatype::EncodedVal);
      auto decoded = encodedIriManager.toString(component.getId());
      EXPECT_EQ(decoded, expectedValue);
    } else {
      EXPECT_TRUE(component.isIri());
      EXPECT_EQ(component.getIri().toStringRepresentation(), expectedValue);
    }
  };

  // Test IRI encoding in RDF parsing
  auto testIriEncoding = [&](auto parserFactory) {
    // Test encoding in subject position
    testIriAtPosition(parserFactory, "<http://example.org/123> <p> <o> .",
                      &TurtleTriple::subject_, true,
                      "<http://example.org/123>");
    testIriAtPosition(parserFactory, "<http://test.com/id/456> <p> <o> .",
                      &TurtleTriple::subject_, true,
                      "<http://test.com/id/456>");

    // Test encoding in predicate position
    testIriAtPosition(parserFactory, "<s> <http://example.org/789> <o> .",
                      &TurtleTriple::predicate_, true,
                      "<http://example.org/789>");

    // Test encoding in object position
    testIriAtPosition(parserFactory, "<s> <p> <http://test.com/id/999> .",
                      &TurtleTriple::object_, true, "<http://test.com/id/999>");
    testIriAtPosition(parserFactory, "<s> <p> <http://example.org/555> .",
                      &TurtleTriple::object_, true, "<http://example.org/555>");

    // Test non-encoding cases
    testIriAtPosition(parserFactory, "<http://other.org/123> <p> <o> .",
                      &TurtleTriple::subject_, false, "<http://other.org/123>");
    testIriAtPosition(parserFactory, "<http://example.org/abc> <p> <o> .",
                      &TurtleTriple::subject_, false,
                      "<http://example.org/abc>");
    testIriAtPosition(
        parserFactory, "<http://example.org/123456789012345> <p> <o> .",
        &TurtleTriple::subject_, false, "<http://example.org/123456789012345>");
  };

  testIriEncoding(re2ParserWithEncoding);
  testIriEncoding(ctreParserWithEncoding);
}

// _____________________________________________________________________________
TEST(RdfParserTest, EncodedIriManagerPrefixedNames) {
  // Test that prefixed names also get encoded when they resolve to encodable
  // IRIs
  EncodedIriManager encodedIriManager{
      {"http://example.org/", "http://test.com/id/"}};

  // Meta-matcher that creates matchers for encoded IRIs at any position in a
  // triple
  auto makeTripleMatcher = [&](TripleComponent TurtleTriple::*memberPtr) {
    return [&, memberPtr](const std::string& expectedDecodedIri) {
      return ::testing::Field(
          memberPtr,
          ::testing::AllOf(
              ::testing::ResultOf(std::mem_fn(&TripleComponent::isId), true),
              ::testing::ResultOf(
                  [](const TripleComponent& tc) {
                    return tc.getId().getDatatype();
                  },
                  Datatype::EncodedVal),
              ::testing::ResultOf(
                  [&](const TripleComponent& tc) {
                    return encodedIriManager.toString(tc.getId());
                  },
                  expectedDecodedIri)));
    };
  };

  // Create specific matchers using the meta-matcher
  auto TripleWithEncodedSubject = makeTripleMatcher(&TurtleTriple::subject_);
  auto TripleWithEncodedPredicate =
      makeTripleMatcher(&TurtleTriple::predicate_);
  auto TripleWithEncodedObject = makeTripleMatcher(&TurtleTriple::object_);

  auto testPrefixedNameEncoding = [&](auto parserFactory) {
    auto parser = parserFactory();
    parser.setInputStream(
        "@prefix ex: <http://example.org/> . "
        "@prefix test: <http://test.com/id/> . "
        "ex:123 <p> test:456 .");
    parser.turtleDoc();

    // Using GMock matchers for cleaner, more readable assertions
    EXPECT_THAT(parser.getTriples(),
                ::testing::ElementsAre(::testing::AllOf(
                    TripleWithEncodedSubject("<http://example.org/123>"),
                    TripleWithEncodedObject("<http://test.com/id/456>"))));
    parser = parserFactory();

    // Test more prefixed name cases
    parser.setInputStream(
        "@prefix ex: <http://example.org/> . "
        "ex:999 ex:777 \"literal\" .");
    parser.turtleDoc();

    EXPECT_THAT(parser.getTriples(),
                ::testing::ElementsAre(::testing::AllOf(
                    TripleWithEncodedSubject("<http://example.org/999>"),
                    TripleWithEncodedPredicate("<http://example.org/777>"))));
  };

  auto re2ParserWithEncoding = [&]() { return Re2Parser{&encodedIriManager}; };
  auto ctreParserWithEncoding = [&]() {
    return CtreParser{&encodedIriManager};
  };

  testPrefixedNameEncoding(re2ParserWithEncoding);
  testPrefixedNameEncoding(ctreParserWithEncoding);
}

TEST(RdfParserTest, parseTriplesObject) {
  using Parser = RdfStringParser<TurtleParser<TokenizerCtre>>;
  using namespace testing;
  auto Iri = ad_utility::testing::iri;
  auto Literal =
      ad_utility::triple_component::Literal::fromStringRepresentation;
  auto isTC = [](auto e) -> Matcher<const TripleComponent> {
    return Eq(TripleComponent(e));
  };
  auto expectParse =
      [](std::string_view input, const Matcher<const TripleComponent>& expected,
         ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
        auto t = generateLocationTrace(loc);
        EXPECT_THAT(Parser::parseTripleObject(input), expected);
      };
  expectParse("1337", isTC(1337));
  expectParse("42.1", isTC(42.1));
  expectParse("1e3", isTC(1000.0));
  expectParse("true", isTC(true));
  expectParse("<http://example.com/abc>",
              isTC(Iri("<http://example.com/abc>")));
  // Unregistered prefix
  EXPECT_ANY_THROW(Parser::parseTripleObject("a:b"));
  expectParse(R"("foo")", isTC(Literal(R"("foo")")));
  expectParse(R"('bar')", isTC(Literal(R"("bar")")));
  expectParse(R"("""bar"""@en)", isTC(Literal(R"("bar"@en)")));
  expectParse(R"('''bar'''^^<foo>)", isTC(Literal(R"("bar"^^<foo>)")));
  expectParse("()",
              isTC(Iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>")));
  // Not a single object
  EXPECT_ANY_THROW(Parser::parseTripleObject("( <a> )"));
  expectParse("[ ]", AD_PROPERTY(TripleComponent, isBlankNode, IsTrue()));
  expectParse("_:bar", AD_PROPERTY(TripleComponent, isBlankNode, IsTrue()));
  // Not a single object
  EXPECT_ANY_THROW(Parser::parseTripleObject("[ a <bar> ]"));
}

// _____________________________________________________________________________
// Exercise the error path in `RdfStreamParser<T>::getBatch` that triggers
// when the internal `byteVec_` grows past `RDF_PARSER_MAX_TOTAL_BUFFER_SIZE`
// while the last `statement()` attempt threw a `ParseException`. The pending
// exception is expected to be rethrown and the error log has to mention the
// offending input.
TEST(RdfParserTest, getBatchRethrowsOnTooLargeBufferWithPendingException) {
  using Parser = RdfStreamParser<TurtleParser<Tokenizer>>;
  auto& limit = RDF_PARSER_MAX_TOTAL_BUFFER_SIZE();
  auto oldLimit = limit;
  limit = ad_utility::MemorySize::bytes(128);
  absl::Cleanup cleanup{[&limit, oldLimit] { limit = oldLimit; }};
  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();

  // `@prefix` without a terminating dot raises a `ParseException` on every
  // attempt, so a pending exception is always present when the buffer limit
  // is reached.
  std::string filename{"rdfParserTooLargeBufferPendingException.dat"};
  {
    auto of = ad_utility::makeOfstream(filename);
    for (int i = 0; i < 20; ++i) {
      of << "@prefix : <http://x/>\n";
    }
  }
  absl::Cleanup fileCleanup{[&filename] { ad_utility::deleteFile(filename); }};
  Parser parser{qlever::InputFileSpecification{
                    filename, qlever::Filetype::Turtle, std::nullopt},
                ad_utility::MemorySize::bytes(50), encodedIriManager()};

  EXPECT_THROW(parser.getBatch(), TurtleParser<Tokenizer>::ParseException);

  const std::string log = logStream.str();
  EXPECT_THAT(log,
              ifLogLevelIsCompiledIn<LogLevel::Enum::ERROR>(
                  ::testing::AllOf(::testing::HasSubstr("Could not parse"),
                                   ::testing::HasSubstr("of Turtle input"))));
  EXPECT_THAT(
      log, ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(::testing::AllOf(
               ::testing::HasSubstr("Logging first 1000 unparsed characters"),
               ::testing::HasSubstr("@prefix : <http://x/>"))));
}

// _____________________________________________________________________________
// Same buffer-size limit as the test above, but for the branch in which the
// last `statement()` attempt returned `false` without throwing (a triple with
// no terminating dot satisfies this). The parser must then synthesize its own
// `ParseException` via `raise(...)`.
TEST(RdfParserTest, getBatchRaisesOnTooLargeBufferWithoutPendingException) {
  using Parser = RdfStreamParser<TurtleParser<Tokenizer>>;
  auto& limit = RDF_PARSER_MAX_TOTAL_BUFFER_SIZE();
  auto oldLimit = limit;
  limit = ad_utility::MemorySize::bytes(128);
  absl::Cleanup cleanup{[&limit, oldLimit] { limit = oldLimit; }};
  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();

  // `<a> <b> <c>\n` parses successfully up to the (missing) dot, so
  // `statement()` returns false without raising. The parser is forced to
  // synthesize its own exception.
  std::string filename{"rdfParserTooLargeBufferNoPendingException.dat"};
  {
    auto of = ad_utility::makeOfstream(filename);
    for (int i = 0; i < 20; ++i) {
      of << "<a> <b> <c>\n";
    }
  }
  absl::Cleanup fileCleanup{[&filename] { ad_utility::deleteFile(filename); }};
  Parser parser{qlever::InputFileSpecification{
                    filename, qlever::Filetype::Turtle, std::nullopt},
                ad_utility::MemorySize::bytes(50), encodedIriManager()};

  AD_EXPECT_THROW_WITH_MESSAGE(
      parser.getBatch(),
      ::testing::HasSubstr(
          "Too many bytes parsed without finishing a turtle statement"));

  const std::string log = logStream.str();
  EXPECT_THAT(log,
              ifLogLevelIsCompiledIn<LogLevel::Enum::ERROR>(
                  ::testing::AllOf(::testing::HasSubstr("Could not parse"),
                                   ::testing::HasSubstr("of Turtle input"))));
  EXPECT_THAT(
      log, ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(::testing::AllOf(
               ::testing::HasSubstr("Logging first 1000 unparsed characters"),
               ::testing::HasSubstr("<a> <b> <c>"))));
}

// _____________________________________________________________________________
// Exercise the `AD_LOG_INFO` path that runs once the underlying buffer is
// exhausted but `tok_` still has unparsed bytes (and the last `statement()`
// attempt did not throw). The parser must surface the previously emitted
// triples and then mark itself exhausted while logging the remainder.
TEST(RdfParserTest, getBatchLogsRemainingUnparsedBytesWhenInputExhausted) {
  using Parser = RdfStreamParser<TurtleParser<Tokenizer>>;
  std::string filename{absl::StrCat(gtestCurrentTestName(), ".dat")};
  std::string trailingGarbage =
      "@@@invalid trailing bytes that cannot be parsed@@@";
  {
    auto of = ad_utility::makeOfstream(filename);
    of << "<a> <b> <c> .\n" << trailingGarbage;
  }
  absl::Cleanup cleanup{[&] { ad_utility::deleteFile(filename); }};
  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();

  Parser parser{qlever::InputFileSpecification{
                    filename, qlever::Filetype::Turtle, std::nullopt},
                2_kB, encodedIriManager()};
  auto batch = parser.getBatch();
  ASSERT_TRUE(batch.has_value());
  ASSERT_EQ(batch.value().size(), 1u);
  const auto& triple = batch.value().at(0);
  EXPECT_EQ(triple.subject_, iri("<a>"));
  EXPECT_EQ(triple.predicate_, iri("<b>"));
  EXPECT_EQ(triple.object_, iri("<c>"));
  // The parser logs the unparsed trailing bytes, marks itself exhausted, and
  // returns `nullopt` from subsequent `getBatch` calls instead of throwing.
  EXPECT_FALSE(parser.getBatch().has_value());

  std::string log = logStream.str();
  EXPECT_THAT(
      log, ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(::testing::AllOf(
               ::testing::HasSubstr(
                   "Parsing of line has Failed, but parseInput is not "
                   "yet exhausted"),
               ::testing::HasSubstr("Remaining bytes: " +
                                    std::to_string(trailingGarbage.size())),
               ::testing::HasSubstr("Logging first 1000 unparsed characters"),
               ::testing::HasSubstr(trailingGarbage))));
}

// _____________________________________________________________________________
TEST(RdfParserTest, findEndOfLastNewline) {
  using detail::findEndOfLastNewline;
  using ::testing::Eq;
  using ::testing::Optional;

  // No newline at all.
  EXPECT_EQ(findEndOfLastNewline(""), std::nullopt);
  EXPECT_EQ(findEndOfLastNewline("abc"), std::nullopt);
  EXPECT_EQ(findEndOfLastNewline("a.b"), std::nullopt);

  // A single newline.
  EXPECT_THAT(findEndOfLastNewline("\n"), Optional(Eq(1u)));
  EXPECT_THAT(findEndOfLastNewline("abc\n"), Optional(Eq(4u)));
  EXPECT_THAT(findEndOfLastNewline("a\nb"), Optional(Eq(2u)));

  // A multiple newlines count as a single match that ends after the last one.
  EXPECT_THAT(findEndOfLastNewline("a\n\n"), Optional(Eq(3u)));
  EXPECT_THAT(findEndOfLastNewline("a\r\nb"), Optional(Eq(3u)));
  EXPECT_THAT(findEndOfLastNewline("x\r\n\r\ny"), Optional(Eq(5u)));

  // The last newline should be found.
  EXPECT_THAT(findEndOfLastNewline("a\nb\nc"), Optional(Eq(4u)));
  EXPECT_THAT(findEndOfLastNewline("a\n# comment\n"), Optional(Eq(12u)));
}

// _____________________________________________________________________________
TEST(RdfParserTest, findEndOfLastStatement) {
  using detail::findEndOfLastStatement;
  using ::testing::Eq;
  using ::testing::Optional;

  // No statement end.
  EXPECT_EQ(findEndOfLastStatement(""), std::nullopt);
  EXPECT_EQ(findEndOfLastStatement("abc"), std::nullopt);
  // A dot that is not followed by a newline.
  EXPECT_EQ(findEndOfLastStatement("a. b"), std::nullopt);
  EXPECT_EQ(findEndOfLastStatement("a.b\nc"), std::nullopt);
  // A newline that is not preceded by a dot.
  EXPECT_EQ(findEndOfLastStatement("abc\n"), std::nullopt);

  // The result is the offset of the last newline.
  EXPECT_THAT(findEndOfLastStatement(".\n"), Optional(Eq(2u)));
  EXPECT_THAT(findEndOfLastStatement("a.\n\nb"), Optional(Eq(4u)));
  EXPECT_THAT(findEndOfLastStatement("foo .\r\n"), Optional(Eq(7u)));

  // Optional spaces and tabs are allowed between the dot and the newline.
  EXPECT_THAT(findEndOfLastStatement("a . \nb"), Optional(Eq(5u)));
  EXPECT_THAT(findEndOfLastStatement(".\t\n"), Optional(Eq(3u)));
  EXPECT_THAT(findEndOfLastStatement(". \t \n"), Optional(Eq(5u)));

  // The last statement end is found.
  EXPECT_THAT(findEndOfLastStatement("a.\nbc.\ndef"), Optional(Eq(7u)));
  EXPECT_THAT(findEndOfLastStatement("a.\n# comment\n"), Optional(Eq(3u)));
}

// _____________________________________________________________________________
TEST(RdfParserTest, findEndOfLastStatementIgnoresComments) {
  using detail::findEndOfLastStatement;
  using ::testing::Eq;
  using ::testing::Optional;

  // A dot inside a comment doesn't end a statement, so the search continues
  // before the line of that comment.
  EXPECT_THAT(findEndOfLastStatement("a.\n# A comment.\n"), Optional(Eq(3u)));
  EXPECT_THAT(findEndOfLastStatement("a.\n# One.\n# Two.\n"), Optional(Eq(3u)));
  EXPECT_EQ(findEndOfLastStatement("# Only a comment.\n"), std::nullopt);
  // A dot that is followed by a comment instead of a newline is no match
  // either.
  EXPECT_EQ(findEndOfLastStatement("<s> <p> <o> . # A comment\n"),
            std::nullopt);

  // A `#` that is part of an IRI, of a literal, or of an escape sequence in a
  // prefixed name doesn't start a comment, so these are all statement ends.
  auto expectIsCompleteStatement = [](std::string_view input) {
    EXPECT_THAT(findEndOfLastStatement(input), Optional(Eq(input.size())))
        << input;
  };
  expectIsCompleteStatement("<s> <p> <http://example.org#object> .\n");
  expectIsCompleteStatement("<s> <p> \"a literal # with a hash\" .\n");
  expectIsCompleteStatement("<s> <p> 'a literal # with a hash' .\n");
  expectIsCompleteStatement("<s> <p> \"an escaped quote \\\" # \" .\n");
  expectIsCompleteStatement("<s> <p> \"a backslash \\\\\" .\n");
  expectIsCompleteStatement("ex:subject\\#1 <p> <o> .\n");
  // A `"""` or `'''` literal that is confined to a single line also works,
  // see the comment on `dotIsCommentedOut`.
  expectIsCompleteStatement("<s> <p> \"\"\"a # in a long literal\"\"\" .\n");
  expectIsCompleteStatement("<s> <p> '''a # in a long literal''' .\n");
  // The same, followed by a comment, which is skipped.
  EXPECT_THAT(findEndOfLastStatement("<s> <p> \"\"\"#\"\"\" .\n# A comment.\n"),
              Optional(Eq(18u)));
  // An IRI or a literal that isn't closed before the dot means that the input
  // is broken or has a multiline literal. Both are left to the parser, which
  // reports them much better, so the dot counts as a statement end.
  expectIsCompleteStatement("<s> <p> <unclosed .\n");
  expectIsCompleteStatement("<s> <p> \"unclosed .\n");
  expectIsCompleteStatement("<s> <p> 'unclosed .\n");
}

// Test that all four parsers turn a nested triple term with blank nodes and
// literals into nested `ParsedTripleTerm`s and do not assert the embedded
// triples.
TEST(RdfParserTest, recursiveTripleTermContents) {
  auto run = [](auto parser,
                ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    parser.setBlankNodePrefixOnlyForTesting(42);
    EXPECT_THAT(
        parseAllTriples(
            parser,
            "<outer> <relation> <<( _:b <p> <<( <s> <q> \"hello\"@en )>> )>> . "
            "<next> <r> <o> . "
            "<blank> <relation> <<( _:b <p> _:b )>> ."),
        ::testing::ElementsAre(
            IsRdfTriple(iri("<outer>"), iri("<relation>"),
                        IsTripleTerm(bn("_:u_42_b"), iri("<p>"),
                                     IsTripleTerm(iri("<s>"), iri("<q>"),
                                                  lit("hello", "@en")))),
            IsRdfTriple(iri("<next>"), iri("<r>"), iri("<o>")),
            IsRdfTriple(
                iri("<blank>"), iri("<relation>"),
                IsTripleTerm(bn("_:u_42_b"), iri("<p>"), bn("_:u_42_b")))));
  };
  run(Re2Parser{encodedIriManager()});
  run(CtreParser{encodedIriManager()});
  run(NQuadRe2Parser{encodedIriManager()});
  run(NQuadCtreParser{encodedIriManager()});
}

// Test the Turtle-only syntax inside a triple term (`[]`, `a`, prefixed and
// relative IRIs, numeric and boolean literals, object lists).
TEST(RdfParserTest, turtleTripleTermContents) {
  auto run = [](auto parser,
                ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    parser.setBlankNodePrefixOnlyForTesting(42);
    const auto outer = iri("<http://example.org/outer>");
    const auto p = iri("<http://example.org/p>");
    const auto next = iri("<http://example.org/next>");
    EXPECT_THAT(
        parseAllTriples(
            parser,
            "@base <http://example.org/> . @prefix ex: <http://example.org/> . "
            "ex:outer ex:p <<( [] a 42 )>>, <<( <relative> ex:q true )>>, "
            "<<( _:b ex:q _:b )>>; ex:next <<( ex:s ex:p ex:o )>> ."),
        ::testing::ElementsAre(
            IsRdfTriple(
                outer, p,
                IsTripleTerm(
                    bn("_:g_42_0"),
                    iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"),
                    int64_t{42})),
            IsRdfTriple(outer, p,
                        IsTripleTerm(iri("<http://example.org/relative>"),
                                     iri("<http://example.org/q>"), true)),
            IsRdfTriple(
                outer, p,
                IsTripleTerm(bn("_:u_42_b"), iri("<http://example.org/q>"),
                             bn("_:u_42_b"))),
            IsRdfTriple(outer, next,
                        IsTripleTerm(iri("<http://example.org/s>"), p,
                                     iri("<http://example.org/o>")))));
  };
  run(Re2Parser{encodedIriManager()});
  run(CtreParser{encodedIriManager()});
}

// Test that the `predicate` rule sets the active predicate, fails on a
// non-IRI, and rejects a triple term.
TEST(RdfParserTest, predicate) {
  auto run = [](auto parser) {
    // An IRI is a predicate and becomes the active predicate.
    parser.setInputStream("<p>");
    ASSERT_TRUE(parser.predicate());
    EXPECT_EQ(parser.activePredicate_, iri("<p>"));
    EXPECT_EQ(parser.getLastParseResult(), iri("<p>"));

    // A number is not a predicate, the active predicate stays unchanged.
    parser.setInputStream("42");
    EXPECT_FALSE(parser.predicate());
    EXPECT_EQ(parser.activePredicate_, iri("<p>"));

    // A triple term is not allowed as a predicate.
    parser.setInputStream("<<( <s> <p> <o> )>>");
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parser.predicate(),
        ::testing::HasSubstr(
            "Triple terms are only allowed as the object of a triple or quad"),
        ParseException);
  };
  run(Re2Parser{encodedIriManager()});
  run(CtreParser{encodedIriManager()});
}

// Test the error messages for malformed triple terms and for triple terms
// outside the object position.
TEST(RdfParserTest, tripleTermErrors) {
  auto run = [](auto parser,
                ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    for (const auto& subject :
         {"\"literal\"", "42", "?s", "(<s>)", "[<p> <o>]"}) {
      expectParseFailure(
          parser, absl::StrCat("<s> <p> <<( ", subject, " <p> <o> )>> ."),
          "Expected an IRI or blank node as triple-term subject");
    }
    const auto blankNodePredicateError =
        std::is_same_v<decltype(parser), CtreParser>
            ? "Prefix _ was not previously defined"
            : "Expected an IRI as triple-term predicate";
    expectParseFailure(parser, "<s> <p> <<( <s> _:b <o> )>> .",
                       blankNodePredicateError);
    expectParseFailure(parser, "<s> <p> <<( <s> <p> )>> .",
                       "Expected an IRI, blank node, literal, or triple term");
    expectParseFailure(parser, "<s> <p> <<( <s> <p> <o> .", "Expected )>>");
    expectParseFailure(parser, "<s> <p> <<( <s> <p> <o> <extra> )>> .",
                       "Expected )>>");
    expectParseFailure(parser, "<s> <p> <<( <s> <p> (<o>) )>> .",
                       "Expected an IRI, blank node, literal, or triple term");
    expectParseFailure(parser, "<s> <p> <<( <s> <p> [<p> <o>] )>> .",
                       "Expected an IRI, blank node, literal, or triple term");
    expectParseFailure(
        parser, "<s> <p> << <s> <p> <o> >> .",
        "reification shorthand such as << <s> <p> <o> >> is not supported");
    for (const auto& input :
         {"<<( <s> <p> <o> )>> <p> <o> .", "<s> <<( <s> <p> <o> )>> <o> .",
          "<s> <p> <<( <<( <s> <p> <o> )>> <p> <o> )>> .",
          "<s> <p> <<( <s> <<( <s> <p> <o> )>> <o> )>> ."}) {
      expectParseFailure(
          parser, input,
          "Triple terms are only allowed as the object of a triple or quad");
    }
  };
  run(Re2Parser{encodedIriManager()});
  run(CtreParser{encodedIriManager()});
  run(NQuadRe2Parser{encodedIriManager()});
  run(NQuadCtreParser{encodedIriManager()});
}

// Test that `MAX_TRIPLE_TERM_NESTING_DEPTH` nested triple terms are parsed,
// one more is rejected, and the parser works again afterwards.
TEST(RdfParserTest, tripleTermNestingLimit) {
  auto makeInput = [](size_t depth) {
    std::string input = "<s> <p> ";
    for (size_t i = 0; i < depth; ++i) {
      input += "<<( <s> <p> ";
    }
    input += "<o>";
    for (size_t i = 0; i < depth; ++i) {
      input += " )>>";
    }
    return input + " .";
  };
  auto run = [&makeInput](auto parser, ad_utility::source_location loc =
                                           AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    auto checkAtLimit = [&parser, &makeInput](ad_utility::source_location loc =
                                                  AD_CURRENT_SOURCE_LOC()) {
      auto trace = generateLocationTrace(loc);
      auto triples =
          parseAllTriples(parser, makeInput(MAX_TRIPLE_TERM_NESTING_DEPTH));
      ASSERT_THAT(triples, ::testing::ElementsAre(IsRdfTriple(
                               iri("<s>"), iri("<p>"), ::testing::_)));
      const TripleComponent* component = &triples[0].object_;
      for (size_t i = 0; i < MAX_TRIPLE_TERM_NESTING_DEPTH; ++i) {
        ASSERT_THAT(*component,
                    IsTripleTerm(iri("<s>"), iri("<p>"), ::testing::_));
        component = &component->getTripleTerm().object();
      }
      EXPECT_EQ(*component, iri("<o>"));
    };
    checkAtLimit();
    expectParseFailure(
        parser, makeInput(MAX_TRIPLE_TERM_NESTING_DEPTH + 1),
        absl::StrCat("Triple-term nesting exceeds the supported limit of ",
                     MAX_TRIPLE_TERM_NESTING_DEPTH));
    checkAtLimit();
  };
  run(Re2Parser{encodedIriManager()});
  run(CtreParser{encodedIriManager()});
  run(NQuadRe2Parser{encodedIriManager()});
  run(NQuadCtreParser{encodedIriManager()});
}

// Test that the N-Quads parser rejects the Turtle-only syntax inside a triple
// term and parses a graph label after a triple term.
TEST(RdfParserTest, nQuadTripleTermRestrictions) {
  auto run = [](auto parser,
                ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    for (const auto& object : {"42", "true", "[]", "ex:o"}) {
      expectParseFailure(
          parser, absl::StrCat("<s> <p> <<( <s> <p> ", object, " )>> ."),
          "Expected an IRI, blank node, literal, or triple term");
    }
    expectParseFailure(parser, "<s> <p> <<( <s> a <o> )>> .",
                       "Expected an IRI as triple-term predicate");
    EXPECT_THAT(
        parseAllTriples(parser, "<s> <p> <<( <s> <p> <o> )>> <graph> ."),
        ::testing::ElementsAre(IsRdfTriple(
            iri("<s>"), iri("<p>"),
            IsTripleTerm(iri("<s>"), iri("<p>"), iri("<o>")), iri("<graph>"))));
    expectParseFailure(parser, "42 <p> <<( <s> <p> <o> )>> .",
                       "Parsing failed before end of input");
    parser.setBlankNodePrefixOnlyForTesting(42);
    EXPECT_THAT(parseAllTriples(parser, "_:subject <p> <<( <s> <p> <o> )>> ."),
                ::testing::ElementsAre(IsRdfTriple(
                    bn("_:u_42_subject"), iri("<p>"),
                    IsTripleTerm(iri("<s>"), iri("<p>"), iri("<o>")))));
    expectParseFailure(
        parser, "<s> <p> <o> <<( <s> <p> <o> )>> .",
        "Triple terms are only allowed as the object of a triple or quad");
  };
  run(NQuadRe2Parser{encodedIriManager()});
  run(NQuadCtreParser{encodedIriManager()});
}

// Test that encoded IRIs and typed literals inside a triple term are converted
// like those outside one (the N-Quads parser does not encode IRIs).
TEST(RdfParserTest, tripleTermEncodedIrisAndTypedLiterals) {
  EncodedIriManager manager{std::vector<std::string>{"http://example.org/"}};
  ASSERT_TRUE(manager.encode("<http://example.org/1>").has_value());
  auto run = [](auto parser, const auto& expectedIri,
                ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    EXPECT_THAT(
        parseAllTriples(
            parser,
            "<http://example.org/1> <p> <<( <http://example.org/2> "
            "<http://example.org/3> <http://example.org/4> )>> . "
            "<s> <p> <<( <s> <p> "
            "\"42\"^^<http://www.w3.org/2001/XMLSchema#integer> )>> . "
            "<s> <p> <<( <s> <p> \"value\"^^<http://example.org/type> )>> ."),
        ::testing::ElementsAre(
            IsRdfTriple(expectedIri("<http://example.org/1>"), iri("<p>"),
                        IsTripleTerm(expectedIri("<http://example.org/2>"),
                                     expectedIri("<http://example.org/3>"),
                                     expectedIri("<http://example.org/4>"))),
            IsRdfTriple(iri("<s>"), iri("<p>"),
                        IsTripleTerm(iri("<s>"), iri("<p>"), int64_t{42})),
            IsRdfTriple(
                iri("<s>"), iri("<p>"),
                IsTripleTerm(iri("<s>"), iri("<p>"),
                             lit("value", "^^<http://example.org/type>")))));
  };
  auto encodedIri = [&manager](std::string_view value) {
    return manager.encode(value).value();
  };
  run(Re2Parser{&manager}, encodedIri);
  run(CtreParser{&manager}, encodedIri);
  run(NQuadRe2Parser{&manager}, iri);
  run(NQuadCtreParser{&manager}, iri);
}

// Test that all parsers, including the parallel ones with small batches, parse
// triple terms from a file.
TEST(RdfParserTest, tripleTermsFromFile) {
  std::string filename = "recursiveTripleTerms.ttl";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  std::vector<::testing::Matcher<TurtleTriple>> expected;
  {
    auto file = ad_utility::makeOfstream(filename);
    for (size_t i = 0; i < 30; ++i) {
      file << "<s> <p> <<( <inner> <q> <<( <nested> <r> " << i
           << " )>> )>> .\n";
      expected.push_back(
          IsRdfTriple(iri("<s>"), iri("<p>"),
                      IsTripleTerm(iri("<inner>"), iri("<q>"),
                                   IsTripleTerm(iri("<nested>"), iri("<r>"),
                                                static_cast<int64_t>(i)))));
    }
  }
  auto run = [&](auto type,
                 ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    using Parser = typename decltype(type)::type;
    EXPECT_THAT(parseFromFile<Parser>(filename, 256_B),
                ::testing::UnorderedElementsAreArray(expected));
  };
  forAllParsers(run);
}
