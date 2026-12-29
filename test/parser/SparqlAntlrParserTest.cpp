// Copyright 2021 - 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Julian Mundhahs <mundhahj@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>

#include <gtest/gtest.h>

#include <iostream>
#include <limits>
#include <typeindex>
#include <utility>

#include "../QueryPlannerTestHelpers.h"
#include "../SparqlExpressionTestHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/TripleComponentTestHelpers.h"
#include "../util/VariableToColumnMapTestHelpers.h"
#include "SparqlAntlrParserTestHelpers.h"
#include "backports/type_traits.h"
#include "global/RuntimeParameters.h"
#include "parser/ConstructClause.h"
#include "parser/SparqlParserHelpers.h"
#include "parser/sparqlParser/SparqlQleverVisitor.h"
#include "util/SourceLocation.h"

namespace {
using namespace sparqlParserTestHelpers;
using ad_utility::testing::encodedIriManager;
using std::string;

auto iri = ad_utility::testing::iri;
auto lit = ad_utility::testing::tripleComponentLiteral;

PropertyPath PathIri(std::string_view iriref) {
  return PropertyPath::fromIri(ad_utility::testing::iri(iriref));
}
using GVB = parsedQuery::GroupGraphPattern::GraphVariableBehaviour;
}  // namespace

TEST(SparqlParser, NumericLiterals) {
  auto expectNumericLiteral = ExpectCompleteParse<&Parser::numericLiteral>{};
  auto expectNumericLiteralFails = ExpectParseFails<&Parser::numericLiteral>{};
  expectNumericLiteral("3.0", m::NumericLiteralDouble(3.0));
  expectNumericLiteral("3.0e2", m::NumericLiteralDouble(300.0));
  expectNumericLiteral("3.0e-2", m::NumericLiteralDouble(0.030));
  expectNumericLiteral("3", m::NumericLiteralInt(3ll));
  expectNumericLiteral("-3.0", m::NumericLiteralDouble(-3.0));
  expectNumericLiteral("-3", m::NumericLiteralInt(-3ll));
  expectNumericLiteral("+3", m::NumericLiteralInt(3ll));
  expectNumericLiteral("+3.02", m::NumericLiteralDouble(3.02));
  expectNumericLiteral("+3.1234e12", m::NumericLiteralDouble(3123400000000.0));
  expectNumericLiteral(".234", m::NumericLiteralDouble(0.234));
  expectNumericLiteral("+.0123", m::NumericLiteralDouble(0.0123));
  expectNumericLiteral("-.5123", m::NumericLiteralDouble(-0.5123));
  expectNumericLiteral(".234e4", m::NumericLiteralDouble(2340.0));
  expectNumericLiteral("+.0123E-3", m::NumericLiteralDouble(0.0000123));
  expectNumericLiteral("-.5123E12", m::NumericLiteralDouble(-512300000000.0));
  // The text of the literal is kept as it was written.
  using NumericLiteral = SparqlQleverVisitor::NumericLiteral;
  expectNumericLiteral(
      "4.2E1", ::testing::AllOf(m::NumericLiteralDouble(42.0),
                                AD_FIELD(NumericLiteral, text_, "4.2E1")));
  expectNumericLiteral(
      "-1.0", ::testing::AllOf(m::NumericLiteralDouble(-1.0),
                               AD_FIELD(NumericLiteral, text_, "-1.0")));
  expectNumericLiteralFails("1000000000000000000000000000000000000");
  expectNumericLiteralFails("-99999999999999999999");
  expectNumericLiteralFails("-4.2E550");
  // The error message names the literal and the reason from the Turtle parser.
  expectNumericLiteralFails(
      "12E400", ::testing::HasSubstr(
                    "Could not parse numeric literal \"12E400\": Parse error "
                    "at byte position 6: Value 12E400 could not be parsed as a "
                    "floating point value"));
}

// _____________________________________________________________________________
TEST(SparqlParser, BooleanLiterals) {
  auto expectBooleanLiteral = ExpectCompleteParse<&Parser::booleanLiteral>{};
  expectBooleanLiteral("true", true);
  expectBooleanLiteral("TRUE", true);
  expectBooleanLiteral("True", true);
  expectBooleanLiteral("tRuE", true);
  expectBooleanLiteral("false", false);
  expectBooleanLiteral("FALSE", false);
  expectBooleanLiteral("False", false);
  expectBooleanLiteral("fAlSe", false);
}

TEST(SparqlParser, Prefix) {
  SparqlQleverVisitor::PrefixMap prefixMap{{"wd", "<www.wikidata.org/>"}};

  {
    static ad_utility::BlankNodeManager blankNodeManager;
    ParserAndVisitor p{&blankNodeManager, encodedIriManager(),
                       ad_utility::testing::makeAllocator(),
                       "PREFIX wd: <www.wikidata.org/>"};
    auto defaultPrefixes = p.visitor_.prefixMap();
    ASSERT_EQ(defaultPrefixes.size(), 0);
    p.visitor_.visit(p.parser_.prefixDecl());
    auto prefixes = p.visitor_.prefixMap();
    ASSERT_EQ(prefixes.size(), 1);
    ASSERT_EQ(prefixes.at("wd"), "<www.wikidata.org/>");
  }
  expectCompleteParse(parse<&Parser::pnameLn>("wd:bimbam", prefixMap),
                      StrEq("<www.wikidata.org/bimbam>"));
  expectCompleteParse(parse<&Parser::pnameNs>("wd:", prefixMap),
                      StrEq("<www.wikidata.org/>"));
  expectCompleteParse(parse<&Parser::prefixedName>("wd:bimbam", prefixMap),
                      StrEq("<www.wikidata.org/bimbam>"));
  expectIncompleteParse(
      parse<&Parser::iriref>("<somethingsomething> <rest>", prefixMap),
      "<rest>", testing::StrEq("<somethingsomething>"));
}

TEST(SparqlExpressionParser, First) {
  string s = "(5 * 5 ) bimbam";
  // This is an example on how to access a certain parsed substring.
  /*
  AD_LOG_INFO << context->getText() << std::endl;
  AD_LOG_INFO << p.parser_.getTokenStream()
                   ->getTokenSource()
                   ->getInputStream()
                   ->toString()
            << std::endl;
  AD_LOG_INFO << p.parser_.getCurrentToken()->getStartIndex() << std::endl;
   */
  auto resultofParse = parse<&Parser::expression>(s);
  EXPECT_EQ(resultofParse.remainingText_.length(), 6);
  auto resultAsExpression = std::move(resultofParse.resultOfParse_);

  auto map = makeVariableToColumnMap();
  ad_utility::AllocatorWithLimit<Id> alloc{
      ad_utility::testing::makeAllocator()};
  IdTable table{alloc};
  LocalVocab localVocab{ad_utility::testing::makeAllocator()};
  sparqlExpression::EvaluationContext input{
      *ad_utility::testing::getQec(),
      map,
      table.asStaticView<0>(),
      alloc,
      localVocab,
      std::make_shared<ad_utility::CancellationHandle<>>()};
  auto result = resultAsExpression->evaluate(&input);
  AD_CONTRACT_CHECK(std::holds_alternative<Id>(result));
  ASSERT_EQ(std::get<Id>(result).getDatatype(), Datatype::Int);
  ASSERT_EQ(25, std::get<Id>(result).getInt());
}

TEST(SparqlParser, ComplexConstructTemplate) {
  string input =
      "{ [?a ( ?b (?c) )] ?d [?e [?f ?g]] . "
      "<http://wallscope.co.uk/resource/olympics/medal/#something> a "
      "<http://wallscope.co.uk/resource/olympics/medal/#somethingelse> }";

  auto Blank = [](const std::string& label) { return BlankNode(true, label); };
  expectCompleteParse(
      parse<&Parser::constructTemplate>(input),
      m::ConstructClause(
          {{Blank("0"), Var("?a"), Blank("3")},
           {Blank("2"), iri(first), Blank("1")},
           {Blank("2"), iri(rest), iri(nil)},
           {Blank("1"), iri(first), Var("?c")},
           {Blank("1"), iri(rest), iri(nil)},
           {Blank("3"), iri(first), Var("?b")},
           {Blank("3"), iri(rest), Blank("2")},
           {Blank("0"), Var("?d"), Blank("4")},
           {Blank("4"), Var("?e"), Blank("5")},
           {Blank("5"), Var("?f"), Var("?g")},
           {iri("<http://wallscope.co.uk/resource/olympics/medal/"
                "#something>"),
            iri(type),
            iri("<http://wallscope.co.uk/resource/olympics/medal/"
                "#somethingelse>")}}));
}

TEST(SparqlParser, GraphTerm) {
  auto expectGraphTerm = ExpectCompleteParse<&Parser::graphTerm>{};
  expectGraphTerm("1337", m::Literal("1337"));
  // Numeric literals are kept as they were written, because they are later
  // parsed by the Turtle parser (`1.0` is a `double`, not the integer `1`).
  expectGraphTerm("1.0", m::Literal("1.0"));
  expectGraphTerm("4.2E1", m::Literal("4.2E1"));
  expectGraphTerm("-.5", m::Literal("-.5"));
  expectGraphTerm("3.14159265358979", m::Literal("3.14159265358979"));
  expectGraphTerm("true", m::Literal("true"));
  expectGraphTerm("[]", m::InternalVariable("0"));
  auto expectGraphTermConstruct =
      ExpectCompleteParse<&Parser::graphTerm, true>{};
  expectGraphTermConstruct("[]", m::BlankNode(true, "0"));
  {
    const std::string iri = "<http://dummy-iri.com#fragment>";
    expectCompleteParse(parse<&Parser::graphTerm>(iri), m::Iri(iri));
  }
  expectGraphTerm("\"abc\"", m::Literal("\"abc\""));
  expectGraphTerm("()", m::Iri(nil));
}

// Test that the grammar accepts the triple-term syntax `<<( s p o )>>` of
// SPARQL 1.2, including nested triple terms in the subject and the object.
// The parser is invoked without the `SparqlQleverVisitor`, which does not
// translate triple terms yet.
TEST(SparqlParser, RecursiveTripleTermGrammar) {
  auto check = [](const std::string& input) {
    SCOPED_TRACE(input);
    sparqlParserHelpers::ParserAndVisitorBase<int> p{input};
    auto* term = p.parser_.tripleTerm();
    EXPECT_EQ(p.parser_.getNumberOfSyntaxErrors(), 0);
    // The whole input must be consumed. (`antlr4::Token::EOF` cannot be
    // named here, `EOF` is a macro.)
    EXPECT_EQ(p.parser_.getCurrentToken()->getType(),
              std::numeric_limits<size_t>::max());
    return term != nullptr;
  };
  for (const std::string input :
       {"<<(?subject <predicate> <object>)>>", "<<( <s> a ?o )>>",
        "<<( _:s ?predicate [] )>>", "<<( \"subject\" <p> \"object\"@en )>>",
        "<<( 1 <p> true )>>", "<<( :s :p :o )>>",
        "<<( <<(?s <p> ?o)>> <p> ?o )>>", "<<( ?s <p> <<(?s <p> ?o)>> )>>",
        "<<( <<(?s <p> ?o)>> ?p <<(?s <p> <<(?s a 42)>>)>> )>>"}) {
    EXPECT_TRUE(check(input));
  }

  // Verify the recursive parse-tree structure, not just token acceptance.
  sparqlParserHelpers::ParserAndVisitorBase<int> p{
      "<<( <<(?s <p> ?o)>> <p> <<(?s a 42)>> )>>"};
  auto* term = p.parser_.tripleTerm();
  ASSERT_NE(term->tripleTermSubject()->tripleTerm(), nullptr);
  auto* object = term->tripleTermObject()->tripleTerm();
  ASSERT_NE(object, nullptr);
  ASSERT_NE(object->tripleTermObject()->numericLiteral(), nullptr);
  EXPECT_THAT(object->tripleTermObject()->numericLiteral()->getText(),
              StrEq("42"));

  // Exercise both `graphNodePath` (WHERE) and `graphNode` (CONSTRUCT) routes.
  for (const std::string query :
       {"SELECT * WHERE { ?s <p> <<(?s <p> <<(?s a 42)>>)>> }",
        "SELECT * WHERE { <<(?s <p> ?o)>> <p> ?o }",
        "CONSTRUCT { ?s <p> <<(?s <p> ?o)>> } WHERE { ?s <p> ?o }"}) {
    SCOPED_TRACE(query);
    sparqlParserHelpers::ParserAndVisitorBase<int> parser{query};
    EXPECT_NO_THROW(parser.parser_.query());
    EXPECT_EQ(parser.parser_.getCurrentToken()->getType(),
              std::numeric_limits<size_t>::max());
  }
}

// Test that malformed triple terms are syntax errors.
TEST(SparqlParser, InvalidTripleTermGrammar) {
  for (const std::string input :
       {"<<(?s <p>)>>", "<<(?s <p> ?o ?extra)>>", "<<(?s <p> ?o)>> extra",
        "<<(?s <p> ?o)", "<<(?s \"predicate\" ?o)>>", "<<(?s <p>/<q> ?o)>>",
        "<<( () <p> ?o )>>", "<<(?s <p> ())>>", "<<(?s <p> [<p> ?o])>>",
        "<<(?s <p> <<(?s <p>)>>)>>"}) {
    SCOPED_TRACE(input);
    sparqlParserHelpers::ParserAndVisitorBase<int> parser{
        "SELECT * WHERE { ?s <p> " + input + " }"};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parser.parser_.query(), testing::HasSubstr("Invalid SPARQL query:"),
        InvalidSparqlQueryException);
  }
}

// Test that a syntactically valid triple term in a `WHERE` pattern or in a
// `CONSTRUCT` template is rejected with a `NotSupportedException`.
TEST(SparqlParser, TripleTermTranslationNotSupported) {
  for (const std::string input :
       {"<<(?subject <predicate> <object>)>>", "<<( <s> a ?o )>>",
        "<<( _:s ?p \"object\" )>>", "<<( <<(?s <p> ?o)>> <p> ?o )>>",
        "<<( ?s <p> <<(?s <p> ?o)>> )>>"}) {
    SCOPED_TRACE(input);
    auto fails = testing::HasSubstr(
        "The triple-term syntax <<( ... )>> is currently not supported by "
        "QLever.");
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(parse<&Parser::varOrTerm>(input),
                                          fails, NotSupportedException);
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parse<&Parser::query>("SELECT * WHERE { ?s <p> " + input + " }"), fails,
        NotSupportedException);
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parse<&Parser::query>("SELECT * WHERE { " + input + " <p> ?o }"), fails,
        NotSupportedException);
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parse<&Parser::query>("CONSTRUCT { ?s <p> " + input +
                              " } WHERE { ?s <p> ?o }"),
        fails, NotSupportedException);
  }
}

// Test that the SPARQL 1.2 forms for reified triples, annotations and triple
// terms are parsed without a syntax error and then rejected by the visitor
// with a `NotSupportedException`. The form `< < ... > >` is not valid SPARQL
// 1.2, but accepted by our grammar (see the comment for `reifiedTriple` in
// `SparqlAutomatic.g4`).
TEST(SparqlParser, ReificationGrammar) {
  for (const std::string input :
       {"SELECT * WHERE { <<?s ?p ?o>> . }",
        "SELECT * WHERE { << <s> a true ~ ?r >> <q>/<r> ?v }",
        "SELECT * WHERE { ?s <q> << _:b <p> \"literal\" ~ <r> >> }",
        "SELECT * WHERE { ?s <p> ( << ?a <b> ?c >> ) }",
        "SELECT * WHERE { << <<?s <p> 42>> <q> <<(?a <b> ?c)>> ~ >> }",
        "SELECT * WHERE { <<(?s <p> ?o)>> <q> << ?a <b> <<?c <d> ?e>> >> }",
        "SELECT * WHERE { < < ?s <p> ?o > > }",
        "SELECT * WHERE { ?s <p> ?o ~ _:r {| <q>/<r> ?v |} ~ }",
        "SELECT * WHERE { ?s <p> ?o ; <q> ?v {| <r>/<t> ?a |} }",
        "CONSTRUCT { <<?s <p> ?o>> } WHERE { ?s <p> ?o }",
        "CONSTRUCT { ?s <p> <<?s <q> ?o>> } WHERE { ?s <p> ?o }",
        "CONSTRUCT { ?s <p> ( << ?a <b> ?c >> ) } WHERE { ?s <p> ?o }",
        "CONSTRUCT { ?s <p> ?o {| <q> ?v |} } WHERE { ?s <p> ?o }",
        "SELECT * WHERE {} VALUES ?t { <<(<s> a <<(<a> <b> true)>>)>> }",
        "SELECT * WHERE { BIND(<<(?s <p> <<(<a> <b> 1)>>)>> AS ?t) }"}) {
    SCOPED_TRACE(input);
    sparqlParserHelpers::ParserAndVisitorBase<int> parser{input};
    ASSERT_NO_THROW(parser.parser_.query());
    EXPECT_EQ(parser.parser_.getNumberOfSyntaxErrors(), 0);
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parse<&Parser::query>(input),
        testing::HasSubstr("currently not supported by QLever"),
        NotSupportedException);
  }
}

// Test that malformed reification syntax is still a syntax error.
TEST(SparqlParser, InvalidReificationGrammar) {
  for (const std::string body :
       {"<< ?s <p> >>", "<< ?s >>", "<< >>", "<< ?s <p> ?o ?x >>",
        "<< ?s <p>/<q> ?o >>", "<< ?s <p> ?o >", "<< ?s <p> ?o ~ 42 >>",
        "?s <p> ?o {| |}", "?s <p> ?o {| <q> ?v }"}) {
    SCOPED_TRACE(body);
    sparqlParserHelpers::ParserAndVisitorBase<int> parser{"SELECT * WHERE { " +
                                                          body + " }"};
    AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
        parser.parser_.query(), testing::HasSubstr("Invalid SPARQL query:"),
        InvalidSparqlQueryException);
  }
}

TEST(SparqlParser, RdfCollectionSingleVar) {
  expectCompleteParse(
      parseCollectionConstruct("( ?a )"),
      Pair(m::BlankNode(true, "0"),
           ElementsAre(ElementsAre(m::BlankNode(true, "0"), m::Iri(first),
                                   m::VariableVariant("?a")),
                       ElementsAre(m::BlankNode(true, "0"), m::Iri(rest),
                                   m::Iri(nil)))));
  expectCompleteParse(
      parseCollection("( ?a )"),
      Pair(m::VariableVariant("?_QLever_internal_variable_0"),
           ElementsAre(
               ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                           m::Iri(first), m::VariableVariant("?a")),
               ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                           m::Iri(rest), m::Iri(nil)))));
}

TEST(SparqlParser, RdfCollectionTripleVar) {
  auto Var = m::VariableVariant;
  auto Blank = [](const std::string& label) {
    return m::BlankNode(true, label);
  };
  auto BlankVar = [](int number) {
    return m::VariableVariant(
        absl::StrCat("?_QLever_internal_variable_", number));
  };
  expectCompleteParse(
      parseCollectionConstruct("( ?a ?b ?c )"),
      Pair(m::BlankNode(true, "2"),
           ElementsAre(ElementsAre(Blank("0"), m::Iri(first), Var("?c")),
                       ElementsAre(Blank("0"), m::Iri(rest), m::Iri(nil)),
                       ElementsAre(Blank("1"), m::Iri(first), Var("?b")),
                       ElementsAre(Blank("1"), m::Iri(rest), Blank("0")),
                       ElementsAre(Blank("2"), m::Iri(first), Var("?a")),
                       ElementsAre(Blank("2"), m::Iri(rest), Blank("1")))));
  expectCompleteParse(
      parseCollection("( ?a ?b ?c )"),
      Pair(BlankVar(2),
           ElementsAre(ElementsAre(BlankVar(0), m::Iri(first), Var("?c")),
                       ElementsAre(BlankVar(0), m::Iri(rest), m::Iri(nil)),
                       ElementsAre(BlankVar(1), m::Iri(first), Var("?b")),
                       ElementsAre(BlankVar(1), m::Iri(rest), BlankVar(0)),
                       ElementsAre(BlankVar(2), m::Iri(first), Var("?a")),
                       ElementsAre(BlankVar(2), m::Iri(rest), BlankVar(1)))));
}

TEST(SparqlParser, BlankNodeAnonymous) {
  expectCompleteParse(parseBlankNodeConstruct("[ \t\r\n]"),
                      m::BlankNode(true, "0"));
  expectCompleteParse(parseBlankNode("[ \t\r\n]"), m::InternalVariable("0"));
}

TEST(SparqlParser, BlankNodeLabelled) {
  expectCompleteParse(parseBlankNodeConstruct("_:label123"),
                      m::BlankNode(false, "label123"));
  expectCompleteParse(parseBlankNode("_:label123"),
                      m::InternalVariable("label123"));
}

TEST(SparqlParser, ConstructTemplateEmpty) {
  expectCompleteParse(parse<&Parser::constructTemplate>("{}"),
                      testing::Eq(std::nullopt));
}

TEST(SparqlParser, ConstructTriplesSingletonWithTerminator) {
  expectCompleteParse(parseConstructTriples("?a ?b ?c ."),
                      ElementsAre(ElementsAre(m::VariableVariant("?a"),
                                              m::VariableVariant("?b"),
                                              m::VariableVariant("?c"))));
}

TEST(SparqlParser, ConstructTriplesWithTerminator) {
  auto IsVar = m::VariableVariant;
  expectCompleteParse(
      parseConstructTriples("?a ?b ?c . ?d ?e ?f . ?g ?h ?i ."),
      ElementsAre(
          ElementsAre(IsVar("?a"), IsVar("?b"), IsVar("?c")),
          ElementsAre(IsVar("?d"), IsVar("?e"), IsVar("?f")),
          ElementsAre(IsVar("?g"), IsVar("?h"), m::VariableVariant("?i"))));
}

TEST(SparqlParser, TriplesSameSubjectVarOrTerm) {
  expectCompleteParse(parseConstructTriples("?a ?b ?c"),
                      ElementsAre(ElementsAre(m::VariableVariant("?a"),
                                              m::VariableVariant("?b"),
                                              m::VariableVariant("?c"))));
}

TEST(SparqlParser, TriplesSameSubjectTriplesNodeWithPropertyList) {
  expectCompleteParse(
      parseTriplesSameSubjectConstruct("(?a) ?b ?c"),
      ElementsAre(
          ElementsAre(m::BlankNode(true, "0"), m::Iri(first),
                      m::VariableVariant("?a")),
          ElementsAre(m::BlankNode(true, "0"), m::Iri(rest), m::Iri(nil)),
          ElementsAre(m::BlankNode(true, "0"), m::VariableVariant("?b"),
                      m::VariableVariant("?c"))));
  expectCompleteParse(
      parseTriplesSameSubject("(?a) ?b ?c"),
      ElementsAre(
          ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                      m::Iri(first), m::VariableVariant("?a")),
          ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                      m::Iri(rest), m::Iri(nil)),
          ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                      m::VariableVariant("?b"), m::VariableVariant("?c"))));
}

TEST(SparqlParser, TriplesSameSubjectTriplesNodeEmptyPropertyList) {
  expectCompleteParse(
      parseTriplesSameSubjectConstruct("(?a)"),
      ElementsAre(
          ElementsAre(m::BlankNode(true, "0"), m::Iri(first),
                      m::VariableVariant("?a")),
          ElementsAre(m::BlankNode(true, "0"), m::Iri(rest), m::Iri(nil))));
  expectCompleteParse(
      parseTriplesSameSubject("(?a)"),
      ElementsAre(
          ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                      m::Iri(first), m::VariableVariant("?a")),
          ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                      m::Iri(rest), m::Iri(nil))));
}

TEST(SparqlParser, TriplesSameSubjectBlankNodePropertyList) {
  auto doTest = ad_utility::ApplyAsValueIdentity{[](auto allowPath) {
    auto input = "[ ?x ?y ] ?a ?b";
    auto [output, internal] = [&input, allowPath]() {
      if constexpr (allowPath) {
        return std::pair(parse<&Parser::triplesSameSubjectPath>(input),
                         m::InternalVariable("0"));
      } else {
        return std::pair(parse<&Parser::triplesSameSubject, true>(input),
                         m::BlankNode(true, "0"));
      }
    }();

    auto var = m::VariableVariant;
    expectCompleteParse(
        output, UnorderedElementsAre(
                    ::testing::FieldsAre(internal, var("?x"), var("?y")),
                    ::testing::FieldsAre(internal, var("?a"), var("?b"))));
  }};
  doTest.template operator()<true>();
  doTest.template operator()<false>();
}

TEST(SparqlParser, PropertyList) {
  expectCompleteParse(
      parsePropertyList("a ?a"),
      Pair(ElementsAre(ElementsAre(m::Iri(type), m::VariableVariant("?a"))),
           IsEmpty()));
}

TEST(SparqlParser, EmptyPropertyList) {
  expectCompleteParse(parsePropertyList(""), Pair(IsEmpty(), IsEmpty()));
}

TEST(SparqlParser, PropertyListNotEmptySingletonWithTerminator) {
  expectCompleteParse(
      parsePropertyListNotEmpty("a ?a ;"),
      Pair(ElementsAre(ElementsAre(m::Iri(type), m::VariableVariant("?a"))),
           IsEmpty()));
}

TEST(SparqlParser, PropertyListNotEmptyWithTerminator) {
  expectCompleteParse(
      parsePropertyListNotEmpty("a ?a ; a ?b ; a ?c ;"),
      Pair(ElementsAre(ElementsAre(m::Iri(type), m::VariableVariant("?a")),
                       ElementsAre(m::Iri(type), m::VariableVariant("?b")),
                       ElementsAre(m::Iri(type), m::VariableVariant("?c"))),
           IsEmpty()));
}

TEST(SparqlParser, VerbA) { expectCompleteParse(parseVerb("a"), m::Iri(type)); }

TEST(SparqlParser, VerbVariable) {
  expectCompleteParse(parseVerb("?a"), m::VariableVariant("?a"));
}

TEST(SparqlParser, ObjectListSingleton) {
  expectCompleteParse(parseObjectList("?a"),
                      Pair(ElementsAre(m::VariableVariant("?a")), IsEmpty()));
}

TEST(SparqlParser, ObjectList) {
  expectCompleteParse(
      parseObjectList("?a , ?b , ?c"),
      Pair(ElementsAre(m::VariableVariant("?a"), m::VariableVariant("?b"),
                       m::VariableVariant("?c")),
           IsEmpty()));
}

TEST(SparqlParser, BlankNodePropertyList) {
  auto doMatch = ad_utility::ApplyAsValueIdentity{[](auto InsideConstruct) {
    const auto blank = [InsideConstruct] {
      if constexpr (InsideConstruct) {
        return m::BlankNode(true, "0");
      } else {
        return m::InternalVariable("0");
      }
    }();
    expectCompleteParse(
        parse<&Parser::blankNodePropertyList, InsideConstruct>(
            "[ a ?a ; a ?b ; a ?c ]"),
        Pair(blank,
             ElementsAre(
                 ElementsAre(blank, m::Iri(type), m::VariableVariant("?a")),
                 ElementsAre(blank, m::Iri(type), m::VariableVariant("?b")),
                 ElementsAre(blank, m::Iri(type), m::VariableVariant("?c")))));
  }};
  doMatch.template operator()<true>();
  doMatch.template operator()<false>();
}

TEST(SparqlParser, GraphNodeVarOrTerm) {
  expectCompleteParse(parseGraphNode("?a"),
                      Pair(m::VariableVariant("?a"), IsEmpty()));
}

TEST(SparqlParser, GraphNodeTriplesNode) {
  expectCompleteParse(
      parseGraphNodeConstruct("(?a)"),
      Pair(m::BlankNode(true, "0"),
           ElementsAre(ElementsAre(m::BlankNode(true, "0"), m::Iri(first),
                                   m::VariableVariant("?a")),
                       ElementsAre(m::BlankNode(true, "0"), m::Iri(rest),
                                   m::Iri(nil)))));
  expectCompleteParse(
      parseGraphNode("(?a)"),
      Pair(m::VariableVariant("?_QLever_internal_variable_0"),
           ElementsAre(
               ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                           m::Iri(first), m::VariableVariant("?a")),
               ElementsAre(m::VariableVariant("?_QLever_internal_variable_0"),
                           m::Iri(rest), m::Iri(nil)))));
}

TEST(SparqlParser, VarOrTermVariable) {
  expectCompleteParse(parseVarOrTerm("?a"), m::VariableVariant("?a"));
}

TEST(SparqlParser, VarOrTermGraphTerm) {
  expectCompleteParse(parseVarOrTerm("()"), m::Iri(nil));
  expectCompleteParse(parseVarOrTerm("<iri>"), m::Iri("<iri>"));
  expectCompleteParse(parseVarOrTerm("42"), m::Literal("42"));
  expectCompleteParse(parseVarOrTerm("true"), m::Literal("true"));
  expectCompleteParse(parseVarOrTerm("\"text\""), m::Literal("\"text\""));
  expectCompleteParse(parseVarOrTerm("[]"), m::InternalVariable("0"));
}

TEST(SparqlParser, Iri) {
  auto expectIri = ExpectCompleteParse<&Parser::iri>{};
  expectIri("rdfs:label", iri("<http://www.w3.org/2000/01/rdf-schema#label>"),
            {{"rdfs", "<http://www.w3.org/2000/01/rdf-schema#>"}});
  expectIri(
      "rdfs:label", iri("<http://www.w3.org/2000/01/rdf-schema#label>"),
      {{"rdfs", "<http://www.w3.org/2000/01/rdf-schema#>"}, {"foo", "<bar#>"}});
  expectIri("<http://www.w3.org/2000/01/rdf-schema>"s,
            iri("<http://www.w3.org/2000/01/rdf-schema>"),
            SparqlQleverVisitor::PrefixMap{});
  expectIri("@en@rdfs:label"s,
            iri("@en@<http://www.w3.org/2000/01/rdf-schema#label>"),
            {{"rdfs", "<http://www.w3.org/2000/01/rdf-schema#>"}});
  expectIri("@en@<http://www.w3.org/2000/01/rdf-schema>"s,
            iri("@en@<http://www.w3.org/2000/01/rdf-schema>"),
            SparqlQleverVisitor::PrefixMap{});
}

TEST(SparqlParser, VarOrIriIri) {
  expectCompleteParse(parseVarOrTerm("<http://testiri>"),
                      m::Iri("<http://testiri>"));
}

TEST(SparqlParser, VariableWithQuestionMark) {
  expectCompleteParse(parseVariable("?variableName"),
                      m::Variable("?variableName"));
}

TEST(SparqlParser, VariableWithDollarSign) {
  expectCompleteParse(parseVariable("$variableName"),
                      m::Variable("?variableName"));
}

TEST(SparqlParser, Bind) {
  auto noChecks = SparqlQleverVisitor::DisableSomeChecksOnlyForTesting::True;
  auto expectBind = ExpectCompleteParse<&Parser::bind>{{}, noChecks};
  expectBind("BIND (10 - 5 as ?a)", m::Bind(Var{"?a"}, "10 - 5"));
  expectBind("bInD (?age - 10 As ?s)", m::Bind(Var{"?s"}, "?age - 10"));
}

// Aggregate functions may only be used in SELECT, HAVING, and ORDER BY clauses
// (see section 11.1 of the SPARQL 1.1 standard), in particular not in a BIND.
// The same test for FILTER is `FilterWithAggregateIsRejected` below.
TEST(SparqlParser, BindWithAggregateIsRejected) {
  auto noChecks = SparqlQleverVisitor::DisableSomeChecksOnlyForTesting::True;
  auto expectBindFails = ExpectParseFails<&Parser::bind>{{}, noChecks};
  auto messageMatcher = ::testing::HasSubstr(
      "Aggregate functions are not allowed in a BIND clause");
  expectBindFails("BIND(SAMPLE(?human) AS ?a)", messageMatcher);
  expectBindFails("BIND(COUNT(?x) AS ?a)", messageMatcher);
  // The aggregate is nested inside another expression.
  expectBindFails("BIND(1 + SUM(?x) AS ?a)", messageMatcher);
  // An aggregate inside the body of an `EXISTS` has its own scope and is
  // therefore fine.
  auto expectBind = ExpectCompleteParse<&Parser::bind>{{}, noChecks};
  expectBind(
      "BIND(EXISTS { SELECT (COUNT(?x) AS ?c) WHERE { ?x ?y ?z } } AS ?a)",
      m::Bind(Var{"?a"},
              "EXISTS { SELECT (COUNT(?x) AS ?c) WHERE { ?x ?y ?z } }"));
}

// Same as `BindWithAggregateIsRejected` above, but for FILTER. Note that the
// correct way to filter on the value of an aggregate is a HAVING clause.
TEST(SparqlParser, FilterWithAggregateIsRejected) {
  auto noChecks = SparqlQleverVisitor::DisableSomeChecksOnlyForTesting::True;
  auto expectFilterFails = ExpectParseFails<&Parser::filterR>{{}, noChecks};
  auto messageMatcher = ::testing::HasSubstr(
      "Aggregate functions are not allowed in a FILTER clause");
  expectFilterFails("FILTER(COUNT(?x) > 1)", messageMatcher);
  expectFilterFails("FILTER(SAMPLE(?human) = ?x)", messageMatcher);
  // The aggregate is nested inside another expression.
  expectFilterFails("FILTER(1 + SUM(?x) > 0)", messageMatcher);
  // An aggregate inside the body of an `EXISTS` has its own scope and is
  // therefore fine.
  auto expectFilter = ExpectCompleteParse<&Parser::filterR>{{}, noChecks};
  expectFilter("FILTER(EXISTS { SELECT (COUNT(?x) AS ?c) WHERE { ?x ?y ?z } })",
               m::stringMatchesFilter(
                   "(EXISTS { SELECT (COUNT(?x) AS ?c) WHERE { ?x ?y ?z } })"));
}

// Same as `BindWithAggregateIsRejected` above, but for the expressions of a
// GROUP BY clause.
TEST(SparqlParser, GroupByWithAggregateIsRejected) {
  auto expectGroupConditionFails = ExpectParseFails<&Parser::groupCondition>{};
  auto messageMatcher = ::testing::HasSubstr(
      "Aggregate functions are not allowed in a GROUP BY clause");
  expectGroupConditionFails("COUNT(?x)", messageMatcher);
  expectGroupConditionFails("(SAMPLE(?x))", messageMatcher);
  expectGroupConditionFails("(1 + SUM(?x) AS ?y)", messageMatcher);
  auto expectGroupCondition = ExpectCompleteParse<&Parser::groupCondition>{};
  expectGroupCondition(
      "(EXISTS { SELECT (COUNT(?x) AS ?c) WHERE { ?x ?y ?z } })",
      m::ExpressionGroupKey(
          "EXISTS { SELECT (COUNT(?x) AS ?c) WHERE { ?x ?y ?z } }"));
}

TEST(SparqlParser, Integer) {
  auto expectInteger = ExpectCompleteParse<&Parser::integer>{};
  auto expectIntegerFails = ExpectParseFails<&Parser::integer>();
  expectInteger("1931", 1931ull);
  expectInteger("0", 0ull);
  expectInteger("18446744073709551615", 18446744073709551615ull);
  expectIntegerFails("18446744073709551616");
  expectIntegerFails("10000000000000000000000000000000000000000");
  expectIntegerFails("-1");
}

TEST(SparqlParser, LimitOffsetClause) {
  auto expectLimitOffset = ExpectCompleteParse<&Parser::limitOffsetClauses>{};
  auto expectLimitOffsetFails = ExpectParseFails<&Parser::limitOffsetClauses>();
  expectLimitOffset("LIMIT 10", m::LimitOffset(10, std::nullopt, 0));
  expectLimitOffset("OFFSET 31 LIMIT 12 TEXTLIMIT 14",
                    m::LimitOffset(12, 14, 31));
  expectLimitOffset("textlimit 999", m::LimitOffset(std::nullopt, 999, 0));
  expectLimitOffset("LIMIT      999", m::LimitOffset(999, std::nullopt, 0));
  expectLimitOffset("OFFSET 43",
                    m::LimitOffset(std::nullopt, std::nullopt, 43));
  expectLimitOffset("TEXTLIMIT 43 LIMIT 19", m::LimitOffset(19, 43, 0));
  expectLimitOffsetFails("LIMIT20");
  expectIncompleteParse(parse<&Parser::limitOffsetClauses>(
                            "Limit 10 TEXTLIMIT 20 offset 0 Limit 20"),
                        "Limit 20", m::LimitOffset(10ull, 20ull, 0ull));
}

TEST(SparqlParser, OrderCondition) {
  auto expectOrderCondition = ExpectCompleteParse<&Parser::orderCondition>{};
  auto expectOrderConditionFails = ExpectParseFails<&Parser::orderCondition>();
  // var
  expectOrderCondition("?test",
                       m::VariableOrderKeyVariant(Var{"?test"}, false));
  // brackettedExpression
  expectOrderCondition("DESC (?foo)",
                       m::VariableOrderKeyVariant(Var{"?foo"}, true));
  expectOrderCondition("ASC (?bar)",
                       m::VariableOrderKeyVariant(Var{"?bar"}, false));
  expectOrderCondition("ASC(?test - 5)",
                       m::ExpressionOrderKey("(?test - 5)", false));
  expectOrderCondition("DESC (10 || (5 && ?foo))",
                       m::ExpressionOrderKey("(10 || (5 && ?foo))", true));
  // constraint
  expectOrderCondition("(5 - ?mehr)",
                       m::ExpressionOrderKey("(5 - ?mehr)", false));
  expectOrderCondition("SUM(?i)", m::ExpressionOrderKey("SUM(?i)", false));
  expectOrderConditionFails("ASC SCORE(?i)");
}

TEST(SparqlParser, OrderClause) {
  auto expectOrderClause = ExpectCompleteParse<&Parser::orderClause>{};
  auto expectOrderClauseFails = ExpectParseFails<&Parser::orderClause>{};
  expectOrderClause(
      "ORDER BY ?test DESC(?foo - 5)",
      m::OrderKeys({VariableOrderKey{Var{"?test"}, false},
                    m::ExpressionOrderKeyTest{"(?foo - 5)", true}}));

  expectOrderClause("INTERNAL SORT BY ?test",
                    m::OrderKeys({VariableOrderKey{Var{"?test"}, false}},
                                 IsInternalSort::True));

  expectOrderClauseFails("INTERNAL SORT BY ?test DESC(?blubb)");
}

TEST(SparqlParser, GroupCondition) {
  auto expectGroupCondition = ExpectCompleteParse<&Parser::groupCondition>{};
  // variable
  expectGroupCondition("?test", m::VariableGroupKey("?test"));
  // expression without binding
  expectGroupCondition("(?test)", m::ExpressionGroupKey("?test"));
  // expression with binding
  expectGroupCondition("(?test AS ?mehr)",
                       m::AliasGroupKey("?test", Var{"?mehr"}));
  // builtInCall
  expectGroupCondition("STR(?test)", m::ExpressionGroupKey("STR(?test)"));
  // functionCall
  expectGroupCondition(
      "<http://www.opengis.net/def/function/geosparql/latitude>(?test)",
      m::ExpressionGroupKey(
          "<http://www.opengis.net/def/function/geosparql/latitude>(?test)"));
}

TEST(SparqlParser, GroupClause) {
  expectCompleteParse(
      parse<&Parser::groupClause>(
          "GROUP BY ?test (?foo - 10 as ?bar) STR(?baz)"),
      m::GroupKeys(
          {Var{"?test"}, std::pair{"?foo - 10", Var{"?bar"}}, "STR(?baz)"}));
}

TEST(SparqlParser, SolutionModifier) {
  auto expectSolutionModifier =
      ExpectCompleteParse<&Parser::solutionModifier>{};
  auto expectIncompleteParse = [](const string& input) {
    EXPECT_FALSE(
        parse<&Parser::solutionModifier>(input).remainingText_.empty());
  };
  using VOK = VariableOrderKey;

  expectSolutionModifier("", m::SolutionModifier({}, {}, {}, {}));
  // The following are no valid solution modifiers, because ORDER BY
  // has to appear before LIMIT.
  expectIncompleteParse("GROUP BY ?var LIMIT 10 ORDER BY ?var");
  expectSolutionModifier("TEXTLIMIT 1 LIMIT 10",
                         m::SolutionModifier({}, {}, {}, {10, 0, 1}));
  expectSolutionModifier(
      "GROUP BY ?var (?b - 10) HAVING (?var != 10) ORDER BY ?var TEXTLIMIT 1 "
      "LIMIT 10 OFFSET 2",
      m::SolutionModifier({Var{"?var"}, "?b - 10"}, {{"(?var != 10)"}},
                          {VOK{Var{"?var"}, false}}, {10, 2, 1}));
  expectSolutionModifier(
      "GROUP BY ?var HAVING (?foo < ?bar) ORDER BY (5 - ?var) TEXTLIMIT 21 "
      "LIMIT 2",
      m::SolutionModifier({Var{"?var"}}, {{"(?foo < ?bar)"}},
                          {std::pair{"(5 - ?var)", false}}, {2, 0, 21}));
  expectSolutionModifier(
      "GROUP BY (?var - ?bar) ORDER BY (5 - ?var)",
      m::SolutionModifier({"?var - ?bar"}, {}, {std::pair{"(5 - ?var)", false}},
                          {}));
}

TEST(SparqlParser, DataBlock) {
  auto expectDataBlock = ExpectCompleteParse<&Parser::dataBlock>{};
  auto expectDataBlockFails = ExpectParseFails<&Parser::dataBlock>();
  expectDataBlock("?test { \"foo\" }",
                  m::Values({Var{"?test"}}, {{lit("\"foo\"")}}));
  expectDataBlock("?test { 10.0 }", m::Values({Var{"?test"}}, {{10.0}}));
  expectDataBlock("?test { UNDEF }",
                  m::Values({Var{"?test"}}, {{TripleComponent::UNDEF{}}}));
  expectDataBlock("?test { false true }",
                  m::Values({Var{"?test"}}, {{false}, {true}}));
  expectDataBlock(
      R"(?foo { "baz" "bar" })",
      m::Values({Var{"?foo"}}, {{lit("\"baz\"")}, {lit("\"bar\"")}}));
  // TODO: Is this semantics correct?
  expectDataBlock(R"(( ) { ( ) })", m::Values({}, {{}}));
  expectDataBlock(R"(( ) { })", m::Values({}, {}));
  expectDataBlockFails("?test { ( ) }");
  expectDataBlock(R"(?foo { })", m::Values({Var{"?foo"}}, {}));
  expectDataBlock(R"(( ?foo ) { })", m::Values({Var{"?foo"}}, {}));
  expectDataBlockFails(R"(( ?foo ?bar ) { (<foo>) (<bar>) })");
  expectDataBlock(
      R"(( ?foo ?bar ) { (<foo> <bar>) })",
      m::Values({Var{"?foo"}, Var{"?bar"}}, {{iri("<foo>"), iri("<bar>")}}));
  expectDataBlock(
      R"(( ?foo ?bar ) { (<foo> "m") ("1" <bar>) })",
      m::Values({Var{"?foo"}, Var{"?bar"}},
                {{iri("<foo>"), lit("\"m\"")}, {lit("\"1\""), iri("<bar>")}}));
  expectDataBlock(
      R"(( ?foo ?bar ) { (<foo> "m") (<bar> <e>) (1 "f") })",
      m::Values({Var{"?foo"}, Var{"?bar"}}, {{iri("<foo>"), lit("\"m\"")},
                                             {iri("<bar>"), iri("<e>")},
                                             {1, lit("\"f\"")}}));
  // TODO<joka921/qup42> implement
  expectDataBlockFails(R"(( ) { (<foo>) })");

  // String literals in every syntactic form (both quote styles, long strings,
  // language tag, datatype, escape sequences, multiple lines) are parsed to
  // the expected `TripleComponent`.
  auto expectLiteral = [&](std::string_view literal, TripleComponent expected,
                           ad_utility::source_location l =
                               AD_CURRENT_SOURCE_LOC()) {
    expectDataBlock(absl::StrCat("?a { ", literal, " }"),
                    m::Values({Var{"?a"}}, {{std::move(expected)}}), l);
  };
  expectLiteral(R"("foo")", lit("\"foo\""));
  expectLiteral(R"('foo')", lit("\"foo\""));
  expectLiteral(R"("")", lit("\"\""));
  expectLiteral(R"('''a'b''c''')", lit("\"a'b''c\""));
  expectLiteral(R"("foo"@en-US)", lit("\"foo\"", "@en-US"));
  expectLiteral(R"("foo"^^<http://www.w3.org/2001/XMLSchema#string>)",
                lit("\"foo\"", "^^<http://www.w3.org/2001/XMLSchema#string>"));
  expectLiteral(R"("42"^^<http://www.w3.org/2001/XMLSchema#integer>)", 42);
  expectLiteral(R"("foo"^^<http://example.org/dt>)",
                lit("\"foo\"", "^^<http://example.org/dt>"));
  expectLiteral(R"("a\"b\\c\nz")", lit(R"("a\"b\\c\nz")"));
  expectLiteral(R"("ä\U0001F600")", lit("\"ä😀\""));
  expectLiteral(R"("""multi
"line" ""string""")",
                lit(R"("multi\n\"line\" \"\"string")"));
}

TEST(SparqlParser, InlineData) {
  auto expectInlineData = ExpectCompleteParse<&Parser::inlineData>{};
  auto expectInlineDataFails = ExpectParseFails<&Parser::inlineData>();
  expectInlineData("VALUES ?test { \"foo\" }",
                   m::InlineData({Var{"?test"}}, {{lit("\"foo\"")}}));
  // There must always be a block present for InlineData
  expectInlineDataFails("");
}

TEST(SparqlParser, propertyPaths) {
  auto expectPathOrVar = ExpectCompleteParse<&Parser::verbPathOrSimple>{};
  auto Iri = &PathIri;
  auto Sequence = &PropertyPath::makeSequence;
  auto Alternative = &PropertyPath::makeAlternative;
  auto Inverse = &PropertyPath::makeInverse;
  auto Negated = &PropertyPath::makeNegated;
  auto WithLength = &PropertyPath::makeWithLength;
  size_t max = std::numeric_limits<size_t>::max();
  using PrefixMap = SparqlQleverVisitor::PrefixMap;
  // Test all the base cases.
  // "a" is a special case. It is a valid PropertyPath.
  // It is short for "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>".
  expectPathOrVar("a",
                  Iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"));
  expectPathOrVar(
      "@en@rdfs:label", Iri("@en@<http://www.w3.org/2000/01/rdf-schema#label>"),
      PrefixMap{{"rdfs", "<http://www.w3.org/2000/01/rdf-schema#>"}});
  EXPECT_THROW(parse<&Parser::verbPathOrSimple>("b"), ParseException);
  expectPathOrVar("test:foo", Iri("<http://www.example.com/foo>"),
                  {{"test", "<http://www.example.com/>"}});
  expectPathOrVar("?bar", Var{"?bar"});
  expectPathOrVar(":", Iri("<http://www.example.com/>"),
                  {{"", "<http://www.example.com/>"}});
  expectPathOrVar("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>",
                  Iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"));
  // Test the basic combinators / | (...) + * ?.
  expectPathOrVar("a:a / a:b",
                  Sequence({Iri("<http://www.example.com/a>"),
                            Iri("<http://www.example.com/b>")}),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a | a:b",
                  Alternative({Iri("<http://www.example.com/a>"),
                               Iri("<http://www.example.com/b>")}),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("^a:a", Inverse(Iri("<http://www.example.com/a>")),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("!a:a", Negated({Iri("<http://www.example.com/a>")}),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("!(a:a)", Negated({Iri("<http://www.example.com/a>")}),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("!(a:a|^a:a)",
                  Negated({Iri("<http://www.example.com/a>"),
                           Inverse(Iri("<http://www.example.com/a>"))}),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("!(a:a|^a:b|a:c|a:d|^a:e)",
                  Negated({Iri("<http://www.example.com/a>"),
                           Inverse(Iri("<http://www.example.com/b>")),
                           Iri("<http://www.example.com/c>"),
                           Iri("<http://www.example.com/d>"),
                           Inverse(Iri("<http://www.example.com/e>"))}),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("(a:a)", Iri("<http://www.example.com/a>"),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a+", WithLength(Iri("<http://www.example.com/a>"), 1, max),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a?", WithLength(Iri("<http://www.example.com/a>"), 0, 1),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a*", WithLength(Iri("<http://www.example.com/a>"), 0, max),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a{1,3}",
                  WithLength(Iri("<http://www.example.com/a>"), 1, 3),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a{3}", WithLength(Iri("<http://www.example.com/a>"), 3, 3),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a{1,}",
                  WithLength(Iri("<http://www.example.com/a>"), 1, max),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a{,3}",
                  WithLength(Iri("<http://www.example.com/a>"), 0, 3),
                  {{"a", "<http://www.example.com/>"}});
  // Zero bounds round-trip correctly through `WithLength`.
  expectPathOrVar("a:a{0}", WithLength(Iri("<http://www.example.com/a>"), 0, 0),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a{0,0}",
                  WithLength(Iri("<http://www.example.com/a>"), 0, 0),
                  {{"a", "<http://www.example.com/>"}});
  expectPathOrVar("a:a{0,5}",
                  WithLength(Iri("<http://www.example.com/a>"), 0, 5),
                  {{"a", "<http://www.example.com/>"}});
  // Test a bigger example that contains everything.
  {
    PropertyPath expected = Alternative(
        {Sequence({
             Iri("<http://www.example.com/a/a>"),
             WithLength(Iri("<http://www.example.com/b/b>"), 0, max),
         }),
         Iri("<http://www.example.com/c/c>"),
         WithLength(
             Sequence({Iri("<http://www.example.com/a/a>"),
                       Iri("<http://www.example.com/b/b>"), Iri("<a/b/c>")}),
             1, max),
         Sequence({WithLength(Sequence({Iri("<http://www.example.com/a/a>"),
                                        Iri("<http://www.example.com/b/b>"),
                                        Iri("<a/b/c>")}),
                              1, 4),
                   WithLength(Sequence({Iri("<http://www.example.com/a/a>"),
                                        Iri("<http://www.example.com/b/b>"),
                                        Iri("<a/b/c>")}),
                              3, 3)}),
         Negated({Iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>")}),
         Negated(
             {Inverse(Iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>")),
              Iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"),
              Inverse(Iri("<http://www.example.com/a/a>"))})});
    expectPathOrVar(
        "a:a/b:b*|c:c|(a:a/b:b/<a/b/c>)+|(a:a/b:b/<a/b/c>){1,4}/(a:a/b:b/<a/b/"
        "c>){3}|!a|!(^a|a|^a:a)",
        expected,
        {{"a", "<http://www.example.com/a/>"},
         {"b", "<http://www.example.com/b/>"},
         {"c", "<http://www.example.com/c/>"}});
  }
}

// _____________________________________________________________________________
TEST(SparqlParser, propertyListPathNotEmpty) {
  auto expectPropertyListPath =
      ExpectCompleteParse<&Parser::propertyListPathNotEmpty>{};
  auto Iri = &PathIri;
  expectPropertyListPath("<bar> ?foo", {{{Iri("<bar>"), Var{"?foo"}}}, {}});
  expectPropertyListPath(
      "<bar> ?foo ; <mehr> ?f",
      {{{Iri("<bar>"), Var{"?foo"}}, {Iri("<mehr>"), Var{"?f"}}}, {}});
  expectPropertyListPath(
      "<bar> ?foo , ?baz",
      {{{Iri("<bar>"), Var{"?foo"}}, {Iri("<bar>"), Var{"?baz"}}}, {}});

  // A more complex example.
  auto V = m::VariableVariant;
  auto internal0 = m::InternalVariable("0");
  auto internal1 = m::InternalVariable("1");
  auto internal2 = m::InternalVariable("2");
  auto bar = m::Predicate(iri("<bar>"));
  expectPropertyListPath(
      "?x [?y ?z; <bar> ?b, ?p, [?d ?e], [<bar> ?e]]; ?u ?v",
      Pair(ElementsAre(Pair(V("?x"), internal0), Pair(V("?u"), V("?v"))),
           UnorderedElementsAre(
               ::testing::FieldsAre(internal0, V("?y"), V("?z")),
               ::testing::FieldsAre(internal0, bar, V("?b")),
               ::testing::FieldsAre(internal0, bar, V("?p")),
               ::testing::FieldsAre(internal0, bar, internal1),
               ::testing::FieldsAre(internal1, V("?d"), V("?e")),
               ::testing::FieldsAre(internal0, bar, internal2),
               ::testing::FieldsAre(internal2, bar, V("?e")))));

  // A blank node after a `;` can contain a property path (as in SPARQL 1.2,
  // in SPARQL 1.1 only the blank nodes before the first `;` can).
  expectPropertyListPath(
      "<bar> ?foo ; <mehr> [ <bar>/<mehr> ?f ]",
      Pair(ElementsAre(Pair(bar, V("?foo")),
                       Pair(m::Predicate(iri("<mehr>")), internal0)),
           ElementsAre(::testing::FieldsAre(
               internal0,
               m::PropertyPath(
                   PropertyPath::makeSequence({Iri("<bar>"), Iri("<mehr>")})),
               V("?f")))));
}

TEST(SparqlParser, triplesSameSubjectPath) {
  auto expectTriples = ExpectCompleteParse<&Parser::triplesSameSubjectPath>{};
  expectTriples("?foo <bar> ?baz",
                {{Var{"?foo"}, PathIri("<bar>"), Var{"?baz"}}});
  expectTriples("?foo <bar> ?baz ; <mehr> ?t",
                {{Var{"?foo"}, PathIri("<bar>"), Var{"?baz"}},
                 {Var{"?foo"}, PathIri("<mehr>"), Var{"?t"}}});
  expectTriples("?foo <bar> ?baz , ?t",
                {{Var{"?foo"}, PathIri("<bar>"), Var{"?baz"}},
                 {Var{"?foo"}, PathIri("<bar>"), Var{"?t"}}});
  expectTriples("?foo <bar> ?baz , ?t ; <mehr> ?d",
                {{Var{"?foo"}, PathIri("<bar>"), Var{"?baz"}},
                 {Var{"?foo"}, PathIri("<bar>"), Var{"?t"}},
                 {Var{"?foo"}, PathIri("<mehr>"), Var{"?d"}}});
  expectTriples("?foo <bar> ?baz ; <mehr> ?t , ?d",
                {{Var{"?foo"}, PathIri("<bar>"), Var{"?baz"}},
                 {Var{"?foo"}, PathIri("<mehr>"), Var{"?t"}},
                 {Var{"?foo"}, PathIri("<mehr>"), Var{"?d"}}});
  expectTriples("<foo> <bar> ?baz ; ?mehr \"a\"",
                {{iri("<foo>"), PathIri("<bar>"), Var{"?baz"}},
                 {iri("<foo>"), Var("?mehr"), Literal("\"a\"")}});
  auto expectTriplesConstruct =
      ExpectCompleteParse<&Parser::triplesSameSubjectPath, true>{};
  expectTriplesConstruct("_:1 <bar> ?baz", {{BlankNode(false, "1"),
                                             PathIri("<bar>"), Var{"?baz"}}});
  expectTriples(
      "_:one <bar> ?baz",
      {{Var{absl::StrCat(QLEVER_INTERNAL_BLANKNODE_VARIABLE_PREFIX, "one")},
        PathIri("<bar>"), Var{"?baz"}}});
  // Numeric literals are kept as they were written (`10.0` and not `10`).
  expectTriples("10.0 <bar> true",
                {{Literal("10.0"), PathIri("<bar>"), Literal(true)}});
  expectTriples(
      "<foo> "
      "<http://qlever.cs.uni-freiburg.de/builtin-functions/contains-word> "
      "\"Berlin Freiburg\"",
      {{iri("<foo>"),
        PathIri("<http://qlever.cs.uni-freiburg.de/builtin-functions/"
                "contains-word>"),
        Literal("\"Berlin Freiburg\"")}});
}

TEST(SparqlParser, SelectClause) {
  auto expectSelectClause = ExpectCompleteParse<&Parser::selectClause>{};
  auto expectSelectFails = ExpectParseFails<&Parser::selectClause>();

  using Alias = std::pair<string, ::Variable>;
  expectCompleteParse(parseSelectClause("SELECT *"),
                      m::AsteriskSelect(false, false));
  expectCompleteParse(parseSelectClause("SELECT DISTINCT *"),
                      m::AsteriskSelect(true, false));
  expectCompleteParse(parseSelectClause("SELECT REDUCED *"),
                      m::AsteriskSelect(false, true));
  expectSelectFails("SELECT DISTINCT REDUCED *");
  expectSelectFails("SELECT");
  expectSelectClause("SELECT ?foo", m::VariablesSelect({"?foo"}));
  expectSelectClause("SELECT ?foo ?baz ?bar",
                     m::VariablesSelect({"?foo", "?baz", "?bar"}));
  expectSelectClause("SELECT DISTINCT ?foo ?bar",
                     m::VariablesSelect({"?foo", "?bar"}, true, false));
  expectSelectClause("SELECT REDUCED ?foo ?bar ?baz",
                     m::VariablesSelect({"?foo", "?bar", "?baz"}, false, true));
  expectSelectClause("SELECT (10 as ?foo) ?bar",
                     m::Select({Alias{"10", Var{"?foo"}}, Var{"?bar"}}));
  expectSelectClause("SELECT DISTINCT (5 - 10 as ?m)",
                     m::Select({Alias{"5 - 10", Var{"?m"}}}, true, false));
  expectSelectClause(
      "SELECT (5 - 10 as ?m) ?foo (10 as ?bar)",
      m::Select({Alias{"5 - 10", "?m"}, Var{"?foo"}, Alias{"10", "?bar"}}));
}

TEST(SparqlParser, HavingCondition) {
  auto expectHavingCondition = ExpectCompleteParse<&Parser::havingCondition>{};
  auto expectHavingConditionFails =
      ExpectParseFails<&Parser::havingCondition>();

  expectHavingCondition("(?x <= 42.3)", m::stringMatchesFilter("(?x <= 42.3)"));
  expectHavingCondition("(?height > 1.7)",
                        m::stringMatchesFilter("(?height > 1.7)"));
  expectHavingCondition("(?predicate < \"<Z\")",
                        m::stringMatchesFilter("(?predicate < \"<Z\")"));
  expectHavingCondition("(LANG(?x) = \"en\")",
                        m::stringMatchesFilter("(LANG(?x) = \"en\")"));
  // In contrast to BIND and FILTER, aggregates are allowed here.
  expectHavingCondition("(COUNT(?x) > 1)",
                        m::stringMatchesFilter("(COUNT(?x) > 1)"));
}

TEST(SparqlParser, GroupGraphPattern) {
  auto expectGraphPattern =
      ExpectCompleteParse<&Parser::groupGraphPattern>{defaultPrefixMap};
  auto expectGroupGraphPatternFails =
      ExpectParseFails<&Parser::groupGraphPattern>{{}};
  auto DummyTriplesMatcher = m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}});

  // Empty GraphPatterns.
  expectGraphPattern("{ }", m::GraphPattern());
  expectGraphPattern(
      "{ SELECT *  WHERE { } }",
      m::GraphPattern(m::SubSelect(::testing::_, m::GraphPattern())));

  SparqlTriple abc{Var{"?a"}, Var{"?b"}, Var{"?c"}};
  SparqlTriple def{Var{"?d"}, Var{"?e"}, Var{"?f"}};
  // Test the Components alone.
  expectGraphPattern("{ { ?a ?b ?c } }",
                     m::GraphPattern(m::GroupGraphPattern(m::Triples({abc}))));
  expectGraphPattern(
      "{ { ?a ?b ?c } UNION { ?d ?e ?f } }",
      m::GraphPattern(m::Union(m::GraphPattern(m::Triples({abc})),
                               m::GraphPattern(m::Triples({def})))));
  expectGraphPattern(
      "{ { ?a ?b ?c } UNION { ?d ?e ?f } UNION { ?g ?h ?i } }",
      m::GraphPattern(m::Union(
          m::GraphPattern(m::Union(m::GraphPattern(m::Triples({abc})),
                                   m::GraphPattern(m::Triples({def})))),
          m::GraphPattern(m::Triples({{Var{"?g"}, Var{"?h"}, Var{"?i"}}})))));
  expectGraphPattern("{ OPTIONAL { ?a <foo> <bar> } }",
                     m::GraphPattern(m::OptionalGraphPattern(m::Triples(
                         {{Var{"?a"}, iri("<foo>"), iri("<bar>")}}))));
  expectGraphPattern("{ MINUS { ?a <foo> <bar> } }",
                     m::GraphPattern(m::MinusGraphPattern(m::Triples(
                         {{Var{"?a"}, iri("<foo>"), iri("<bar>")}}))));
  // A MINUS clause stores the variables that are in scope in it and in the
  // patterns before it in the same group. The variables of a nested MINUS, and
  // the non-target variables of a BIND, are not in scope, but the variable of a
  // GRAPH clause is.
  expectGraphPattern(
      "{ ?a <p> ?b . { ?c <p> ?d } MINUS { ?a <q> ?e MINUS { ?f <r> ?g } } "
      "BIND(?i AS ?j) MINUS { GRAPH ?k { ?l <s> ?m } } }",
      m::GraphPattern(
          ::testing::_, ::testing::_,
          m::MinusWithVisibleVariables(
              {Var{"?a"}, Var{"?e"}},
              {Var{"?a"}, Var{"?b"}, Var{"?c"}, Var{"?d"}}),
          ::testing::_,
          m::MinusWithVisibleVariables(
              {Var{"?k"}, Var{"?l"}, Var{"?m"}},
              {Var{"?a"}, Var{"?b"}, Var{"?c"}, Var{"?d"}, Var{"?j"}})));
  // The variables before a MINUS clause in an enclosing group are not in scope.
  expectGraphPattern(
      "{ ?a <p> ?b { MINUS { ?a <q> ?c } } }",
      m::GraphPattern(::testing::_,
                      m::GroupGraphPattern(m::MinusWithVisibleVariables(
                          {Var{"?a"}, Var{"?c"}}, {}))));
  expectGraphPattern(
      "{ FILTER (?a = 10) . ?x ?y ?z }",
      m::GraphPattern(false, {"(?a = 10)"}, DummyTriplesMatcher));
  expectGraphPattern("{ BIND (3 as ?c) }",
                     m::GraphPattern(m::Bind(Var{"?c"}, "3")));
  // The variables `?f` and `?b` have not been used before the BIND clause, but
  // this is valid according to the SPARQL standard.
  expectGraphPattern("{ BIND (?f - ?b as ?c) }",
                     m::GraphPattern(m::Bind(Var{"?c"}, "?f - ?b")));
  expectGraphPattern("{ VALUES (?a ?b) { (<foo> <bar>) (<a> <b>) } }",
                     m::GraphPattern(m::InlineData(
                         {Var{"?a"}, Var{"?b"}}, {{iri("<foo>"), iri("<bar>")},
                                                  {iri("<a>"), iri("<b>")}})));
  expectGraphPattern("{ ?x ?y ?z }", m::GraphPattern(DummyTriplesMatcher));
  expectGraphPattern(
      "{ SELECT *  WHERE { ?x ?y ?z } }",
      m::GraphPattern(m::SubSelect(m::AsteriskSelect(false, false),
                                   m::GraphPattern(DummyTriplesMatcher))));
  // Test mixes of the components to make sure that they interact correctly.
  expectGraphPattern(
      "{ ?x ?y ?z ; ?f <bar> }",
      m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}},
                                  {Var{"?x"}, Var{"?f"}, iri("<bar>")}})));
  expectGraphPattern(
      "{ ?x ?y ?z . <foo> ?f <bar> }",
      m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}},
                                  {iri("<foo>"), Var{"?f"}, iri("<bar>")}})));
  expectGraphPattern(
      "{ ?x <is-a> <Actor> . FILTER(?x != ?y) . ?y <is-a> <Actor> . "
      "FILTER(?y < ?x) }",
      m::GraphPattern(
          false, {"(?x != ?y)", "(?y < ?x)"},
          m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")},
                      {Var{"?y"}, iri("<is-a>"), iri("<Actor>")}})));
  expectGraphPattern(
      "{?x <is-a> \"Actor\" . FILTER(?x != ?y) . ?y <is-a> <Actor> . ?c "
      "ql:contains-entity ?x . ?c ql:contains-word \"coca* abuse\"}",
      m::GraphPattern(
          false, {"(?x != ?y)"},
          m::Triples({{Var{"?x"}, iri("<is-a>"), lit("\"Actor\"")},
                      {Var{"?y"}, iri("<is-a>"), iri("<Actor>")},
                      {Var{"?c"}, iri(CONTAINS_ENTITY_PREDICATE), Var{"?x"}},
                      {Var{"?c"}, iri(CONTAINS_WORD_PREDICATE),
                       lit("\"coca* abuse\"")}})));

  // Scoping of variables in combination with a BIND clause.
  expectGraphPattern(
      "{?x <is-a> <Actor> . BIND(10 - ?x as ?y) }",
      m::GraphPattern(m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}),
                      m::Bind(Var{"?y"}, "10 - ?x")));
  expectGraphPattern(
      "{?x <is-a> <Actor> . BIND(10 - ?x as ?y) . ?a ?b ?c }",
      m::GraphPattern(m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}),
                      m::Bind(Var{"?y"}, "10 - ?x"),
                      m::Triples({{Var{"?a"}, Var{"?b"}, Var{"?c"}}})));
  expectGroupGraphPatternFails("{?x <is-a> <Actor> . BIND(3 as ?x)}");
  expectGraphPattern(
      "{?x <is-a> <Actor> . {BIND(3 as ?x)} }",
      m::GraphPattern(m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}),
                      m::GroupGraphPattern(m::Bind(Var{"?x"}, "3"))));
  expectGraphPattern(
      "{?x <is-a> <Actor> . OPTIONAL {BIND(3 as ?x)} }",
      m::GraphPattern(m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}),
                      m::OptionalGraphPattern(m::Bind(Var{"?x"}, "3"))));
  expectGraphPattern("{ {?x <is-a> <Actor>} UNION { BIND (3 as ?x)}}",
                     m::GraphPattern(m::Union(
                         m::GraphPattern(m::Triples(
                             {{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}})),
                         m::GraphPattern(m::Bind(Var{"?x"}, "3")))));

  expectGraphPattern(
      "{?x <is-a> <Actor> . OPTIONAL { ?x <foo> <bar> } }",
      m::GraphPattern(m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}),
                      m::OptionalGraphPattern(m::Triples(
                          {{Var{"?x"}, iri("<foo>"), iri("<bar>")}}))));
  // The trailing `VALUES` clause of a subquery belongs to the subquery, and its
  // variables are selected by `SELECT *`. Without `GROUP BY`, it is joined with
  // the (separately grouped) `WHERE` clause.
  expectGraphPattern(
      "{ SELECT *  WHERE { ?x ?y ?z } VALUES ?a { <a> <b> } }",
      m::GraphPattern(::testing::AllOf(
          m::SubSelect(
              m::AsteriskSelect(false, false),
              m::GraphPattern(
                  m::GroupGraphPattern(DummyTriplesMatcher),
                  m::InlineData({Var{"?a"}}, {{iri("<a>")}, {iri("<b>")}}))),
          ::testing::VariantWith<parsedQuery::Subquery>(AD_PROPERTY(
              parsedQuery::Subquery, get,
              ::testing::AllOf(AD_FIELD(ParsedQuery, postQueryValuesClause_,
                                        ::testing::Eq(std::nullopt)),
                               AD_PROPERTY(ParsedQuery, getVisibleVariables,
                                           ::testing::ElementsAre(
                                               Var{"?x"}, Var{"?y"}, Var{"?z"},
                                               Var{"?a"}))))))));
  // With `GROUP BY`, it is joined after the grouping by the `QueryPlanner`.
  expectGraphPattern(
      "{ SELECT ?x WHERE { ?x ?y ?z } GROUP BY ?x VALUES ?a { <a> } }",
      m::GraphPattern(::testing::VariantWith<parsedQuery::Subquery>(AD_PROPERTY(
          parsedQuery::Subquery, get,
          AD_FIELD(
              ParsedQuery, postQueryValuesClause_,
              ::testing::Optional(m::Values({Var{"?a"}}, {{iri("<a>")}})))))));
  expectGraphPattern("{ SERVICE <endpoint> { ?s ?p ?o } }",
                     m::GraphPattern(m::Service(
                         iri("<endpoint>"), {Var{"?s"}, Var{"?p"}, Var{"?o"}},
                         "{ ?s ?p ?o }")));
  expectGraphPattern(
      "{ SERVICE <ep> { { SELECT ?s ?o WHERE { ?s ?p ?o } } } }",
      m::GraphPattern(m::Service(iri("<ep>"), {Var{"?s"}, Var{"?o"}},
                                 "{ { SELECT ?s ?o WHERE { ?s ?p ?o } } }")));

  expectGraphPattern(
      "{ SERVICE SILENT <ep> { { SELECT ?s ?o WHERE { ?s ?p ?o } } } }",
      m::GraphPattern(m::Service(iri("<ep>"), {Var{"?s"}, Var{"?o"}},
                                 "{ { SELECT ?s ?o WHERE { ?s ?p ?o } } }", "",
                                 true)));

  // SERVICE with a variable endpoint is not yet supported.
  expectGroupGraphPatternFails("{ SERVICE ?endpoint { ?s ?p ?o } }");

  expectGraphPattern(
      "{ GRAPH ?g { ?x <is-a> <Actor> }}",
      m::GraphPattern(m::GroupGraphPatternWithGraph(
          std::pair{Variable("?g"), GVB::NAMED},
          m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}))));
  expectGraphPattern(
      "{ GRAPH <foo> { ?x <is-a> <Actor> }}",
      m::GraphPattern(m::GroupGraphPatternWithGraph(
          iri("<foo>"),
          m::Triples({{Var{"?x"}, iri("<is-a>"), iri("<Actor>")}}))));
}

TEST(SparqlParser, RDFLiteral) {
  auto expectRDFLiteral = ExpectCompleteParse<&Parser::rdfLiteral>{
      {{"xsd", "<http://www.w3.org/2001/XMLSchema#>"}}};
  auto expectRDFLiteralFails = ExpectParseFails<&Parser::rdfLiteral>();

  expectRDFLiteral("   \"Astronaut\"^^xsd:string  \t",
                   "\"Astronaut\"^^<http://www.w3.org/2001/XMLSchema#string>"s);
  // The conversion to the internal date format
  // (":v:date:0000000000000001950-01-01T00:00:00") is done by
  // RdfStringParser<TokenizerCtre>::parseTripleObject(resultAsString) which
  // is only called at triplesBlock.
  expectRDFLiteral(
      "\"1950-01-01T00:00:00\"^^xsd:dateTime",
      "\"1950-01-01T00:00:00\"^^<http://www.w3.org/2001/XMLSchema#dateTime>"s);
  expectRDFLiteralFails(R"(?a ?b "The \"Moon\""@en .)");
}

TEST(SparqlParser, SelectQuery) {
  auto contains = [](const std::string& s) { return ::testing::HasSubstr(s); };
  auto expectSelectQuery =
      ExpectCompleteParse<&Parser::selectQuery>{defaultPrefixMap};
  auto expectSelectQueryFails = ExpectParseFails<&Parser::selectQuery>{};
  auto DummyGraphPatternMatcher =
      m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}));

  // A matcher that matches the query `SELECT * { ?a <bar> ?foo}`, where the
  // FROM and FROM NAMED clauses can still be specified via arguments.
  auto selectABarFooMatcher = [](std::optional<m::Graphs> defaultGraphs =
                                     std::nullopt,
                                 std::optional<m::Graphs> namedGraphs =
                                     std::nullopt) {
    return m::SelectQuery(
        m::AsteriskSelect(),
        m::GraphPattern(m::Triples({{Var{"?a"}, iri("<bar>"), Var{"?foo"}}})),
        defaultGraphs, namedGraphs);
  };
  expectSelectQuery("SELECT * WHERE { ?a <bar> ?foo }", selectABarFooMatcher());

  expectSelectQuery(
      "SELECT * FROM <x> FROM NAMED <y> WHERE { ?a <bar> ?foo }",
      selectABarFooMatcher(m::Graphs{iri("<x>")}, m::Graphs{iri("<y>")}));

  expectSelectQuery(
      "SELECT * WHERE { ?x ?y ?z }",
      m::SelectQuery(m::AsteriskSelect(), DummyGraphPatternMatcher));
  expectSelectQuery(
      "SELECT ?x WHERE { ?x ?y ?z . FILTER(?x != <foo>) } LIMIT 10 TEXTLIMIT 5",
      testing::AllOf(
          m::SelectQuery(
              m::Select({Var{"?x"}}),
              m::GraphPattern(false, {"(?x != <foo>)"},
                              m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))),
          m::pq::LimitOffset({10, 0, 5})));

  // ORDER BY
  expectSelectQuery("SELECT ?x WHERE { ?x ?y ?z } ORDER BY ?y ",
                    testing::AllOf(m::SelectQuery(m::Select({Var{"?x"}}),
                                                  DummyGraphPatternMatcher),
                                   m::pq::OrderKeys({{Var{"?y"}, false}})));

  // Explicit GROUP BY
  expectSelectQuery("SELECT ?x WHERE { ?x ?y ?z } GROUP BY ?x",
                    testing::AllOf(m::SelectQuery(m::VariablesSelect({"?x"}),
                                                  DummyGraphPatternMatcher),
                                   m::pq::GroupKeys({Var{"?x"}})));
  expectSelectQuery(
      "SELECT (COUNT(?y) as ?a) WHERE { ?x ?y ?z } GROUP BY ?x",
      testing::AllOf(
          m::SelectQuery(m::Select({std::pair{"COUNT(?y)", Var{"?a"}}}),
                         DummyGraphPatternMatcher),
          m::pq::GroupKeys({Var{"?x"}})));

  expectSelectQuery(
      "SELECT (SUM(?x) as ?a) (COUNT(?y) + ?z AS ?b)  WHERE { ?x ?y ?z } GROUP "
      "BY ?z",
      testing::AllOf(
          m::SelectQuery(m::Select({std::pair{"SUM(?x)", Var{"?a"}},
                                    std::pair{"COUNT(?y) + ?z", Var{"?b"}}}),
                         DummyGraphPatternMatcher)));

  expectSelectQuery(
      "SELECT (SUM(?x) as ?a)  WHERE { ?x ?y ?z } GROUP "
      "BY ?z ORDER BY (COUNT(?y) + ?z)",
      testing::AllOf(
          m::SelectQuery(
              m::Select({std::pair{"SUM(?x)", Var{"?a"}}}, false, false,
                        {std::pair{"(COUNT(?y) + ?z)",
                                   Var{"?_QLever_internal_variable_0"}}}),
              DummyGraphPatternMatcher),
          m::pq::OrderKeys({{Var{"?_QLever_internal_variable_0"}, false}})));

  // It is also illegal to reuse a variable from the body of a query with a
  // GROUP BY as the target of an alias, even if it is the aggregated variable
  // itself.
  expectSelectQueryFails(
      "SELECT (SUM(?y) AS ?y) WHERE { ?x <is-a> ?y } GROUP BY ?x");

  // `SELECT *` is not allowed while grouping.
  expectSelectQueryFails("SELECT * WHERE { ?x ?y ?z } GROUP BY ?x");
  // When grouping selected variables must either be grouped by or aggregated.
  // `?y` is neither.
  expectSelectQueryFails("SELECT (?y as ?a) WHERE { ?x ?y ?z } GROUP BY ?x");

  // Explicit GROUP BY but the target of an alias is used twice.
  expectSelectQueryFails(
      "SELECT (?x AS ?z) (?x AS ?z) WHERE { ?x <p> ?y} GROUP BY ?x");

  // Explicit GROUP BY but the second alias uses the target of the first alias
  // as input.
  expectSelectQuery(
      "SELECT (?x AS ?a) (?a AS ?aa) WHERE { ?x ?y ?z} GROUP BY ?x",
      testing::AllOf(m::SelectQuery(m::Select({std::pair{"?x", Var{"?a"}},
                                               std::pair{"?a", Var{"?aa"}}}),
                                    DummyGraphPatternMatcher),
                     m::pq::GroupKeys({Var{"?x"}})));

  // Implicit GROUP BY.
  expectSelectQuery(
      "SELECT (SUM(?x) as ?a) (COUNT(?y) + AVG(?z) AS ?b)  WHERE { ?x ?y ?z }",
      testing::AllOf(m::SelectQuery(m::Select({std::pair{"SUM(?x)", Var{"?a"}},
                                               std::pair{"COUNT(?y) + AVG(?z)",
                                                         Var{"?b"}}}),
                                    DummyGraphPatternMatcher),
                     m::pq::GroupKeys({})));
  // Implicit GROUP BY but the variable `?x` is not aggregated.
  expectSelectQueryFails("SELECT ?x (SUM(?y) AS ?z) WHERE { ?x <p> ?y}");
  // Implicit GROUP BY but the variable `?x` is not aggregated inside the
  // expression that also contains the aggregate.
  expectSelectQueryFails("SELECT (?x + SUM(?y) AS ?z) WHERE { ?x <p> ?y}");

  // When there is no GROUP BY (implicit or explicit), the aliases are
  // equivalently transformed into BINDs and then deleted from the SELECT
  // clause.
  expectSelectQuery("SELECT (?x AS ?y) (?y AS ?z) WHERE { BIND(1 AS ?x)}",
                    m::SelectQuery(m::Select({Var("?y"), Var("?z")}),
                                   m::GraphPattern(m::Bind(Var("?x"), "1"),
                                                   m::Bind(Var("?y"), "?x"),
                                                   m::Bind(Var{"?z"}, "?y"))));

  // No GROUP BY but the target of an alias is used twice.
  expectSelectQueryFails("SELECT (?x AS ?z) (?x AS ?z) WHERE { ?x <p> ?y}",
                         contains("The target ?z of an AS clause was already "
                                  "used before in the SELECT clause."));

  // `?x` is selected twice. Once as variable and once as the result of an
  // alias. This is not allowed.
  expectSelectQueryFails(
      "SELECT ?x (?y as ?x) WHERE { ?x ?y ?z }",
      contains(
          "The target ?x of an AS clause was already used in the query body."));

  // Without GROUP BY and without aggregates, HAVING is equivalent to a FILTER
  // on the WHERE clause, which then gets its own group. This is valid, but
  // yields a warning.
  expectSelectQuery(
      "SELECT ?x WHERE { ?x ?y ?z } HAVING (?x < 3)",
      testing::AllOf(
          m::SelectQuery(
              m::Select({Var{"?x"}}),
              m::GraphPattern(m::Group(m::GraphPattern(
                  false, {"(?x < 3)"},
                  m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))))),
          m::WarningsOfParsedQuery({"HAVING clause without GROUP BY"})));

  // The aliases of the SELECT clause are computed after the HAVING clause, so
  // they are not visible inside of it.
  expectSelectQuery(
      "SELECT (?x AS ?a) WHERE { ?x ?y ?z } HAVING (?a < 3)",
      testing::AllOf(
          m::SelectQuery(
              m::Select({Var{"?a"}}),
              m::GraphPattern(
                  m::Group(m::GraphPattern(
                      false, {"(?a < 3)"},
                      m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))),
                  m::Bind(Var{"?a"}, "?x"))),
          m::WarningsOfParsedQuery(
              {"HAVING clause without GROUP BY",
               "?a was used by HAVING in expression \"(?a < 3)\", but is not "
               "defined in the query body. It is bound in the SELECT clause, "
               "which is evaluated after the HAVING clause."})));

  // An aggregate in the HAVING or ORDER BY clause implies a GROUP BY (with a
  // single group), also if the SELECT clause has no aggregate.
  auto isAggregating =
      AD_PROPERTY(ParsedQuery, isAggregatingQuery, testing::IsTrue());
  expectSelectQuery(
      "SELECT (42 AS ?v) WHERE { ?x ?y ?z } HAVING (COUNT(?x) > 3)",
      testing::AllOf(
          m::SelectQuery(
              m::Select({std::pair{"42", Var{"?v"}}}, false, false,
                        {std::pair{"(COUNT(?x) > 3)",
                                   Var{"?_QLever_internal_variable_0"}}}),
              DummyGraphPatternMatcher),
          m::pq::GroupKeys({}), m::pq::Having({"?_QLever_internal_variable_0"}),
          isAggregating, m::WarningsOfParsedQuery({})));
  expectSelectQuery(
      "SELECT (42 AS ?v) WHERE { ?x ?y ?z } ORDER BY COUNT(?x)",
      testing::AllOf(
          m::SelectQuery(
              m::Select({std::pair{"42", Var{"?v"}}}, false, false,
                        {std::pair{"COUNT(?x)",
                                   Var{"?_QLever_internal_variable_0"}}}),
              DummyGraphPatternMatcher),
          m::pq::GroupKeys({}),
          m::pq::OrderKeys({{Var{"?_QLever_internal_variable_0"}, false}}),
          isAggregating,
          m::WarningsOfParsedQuery(
              {"The ORDER BY clause has no effect, because the query has an "
               "implicit GROUP BY with a single group and therefore returns at "
               "most one row. Note: The GROUP BY is implicit only because of "
               "the aggregate in the ORDER BY clause. Is a GROUP BY clause "
               "missing?"})));
  // With the implicit GROUP BY, the variables of the WHERE clause can only be
  // used inside of aggregates.
  expectSelectQueryFails(
      "SELECT ?x WHERE { ?x ?y ?z } HAVING (COUNT(?x) > 3)",
      contains("Variable ?x is selected but not aggregated. All "
               "non-aggregated variables must be part of the GROUP BY clause. "
               "Note: The GROUP BY in this query is implicit because an "
               "aggregate expression was used in the SELECT, HAVING, or ORDER "
               "BY clause"));
  expectSelectQueryFails(
      "SELECT ?x WHERE { ?x ?y ?z } ORDER BY COUNT(?x)",
      contains("Variable ?x is selected but not aggregated"));
  expectSelectQueryFails(
      "SELECT * WHERE { ?x ?y ?z } GROUP BY ?x HAVING (COUNT(?y) > 3)",
      contains("GROUP BY is not allowed when all variables are selected via "
               "SELECT *"));
  expectSelectQueryFails("SELECT * WHERE { ?x ?y ?z } HAVING (COUNT(?x) > 3)",
                         contains("GROUP BY is not allowed when all variables "
                                  "are selected via SELECT *. Note: The GROUP "
                                  "BY in this query is implicit"));

  // The target of the alias (`?y`) is already bound in the WHERE clause. This
  // is forbidden by the SPARQL standard.
  expectSelectQueryFails(
      "SELECT (?x AS ?y) WHERE { ?x <is-a> ?y }",
      contains(
          "The target ?y of an AS clause was already used in the query body."));
}

TEST(SparqlParser, ConstructQuery) {
  auto expectConstructQuery =
      ExpectCompleteParse<&Parser::constructQuery>{defaultPrefixMap};
  auto expectConstructQueryFails = ExpectParseFails<&Parser::constructQuery>{};
  expectConstructQuery(
      "CONSTRUCT { } WHERE { ?a ?b ?c }",
      m::ConstructQuery({}, m::GraphPattern(m::Triples(
                                {{Var{"?a"}, Var{"?b"}, Var{"?c"}}}))));
  expectConstructQuery(
      "CONSTRUCT { ?a <foo> ?c . } WHERE { ?a ?b ?c }",
      testing::AllOf(m::ConstructQuery(
          {{Var{"?a"}, iri("<foo>"), Var{"?c"}}},
          m::GraphPattern(m::Triples({{Var{"?a"}, Var{"?b"}, Var{"?c"}}})))));
  expectConstructQuery(
      "CONSTRUCT { ?a <foo> ?c . <bar> ?b <baz> } WHERE { ?a ?b ?c . FILTER(?a "
      "> 0) .}",
      m::ConstructQuery(
          {{Var{"?a"}, iri("<foo>"), Var{"?c"}},
           {iri("<bar>"), Var{"?b"}, iri("<baz>")}},
          m::GraphPattern(false, {"(?a > 0)"},
                          m::Triples({{Var{"?a"}, Var{"?b"}, Var{"?c"}}}))));
  expectConstructQuery(
      "CONSTRUCT { ?a <foo> ?c . } WHERE { ?a ?b ?c } ORDER BY ?a LIMIT 10",
      testing::AllOf(
          m::ConstructQuery(
              {{Var{"?a"}, iri("<foo>"), Var{"?c"}}},
              m::GraphPattern(m::Triples({{Var{"?a"}, Var{"?b"}, Var{"?c"}}}))),
          m::pq::LimitOffset({10}), m::pq::OrderKeys({{Var{"?a"}, false}})));
  // This case of the grammar is not useful without Datasets, but we still
  // support it.
  expectConstructQuery(
      "CONSTRUCT WHERE { ?a <foo> ?b }",
      m::ConstructQuery(
          {{Var{"?a"}, iri("<foo>"), Var{"?b"}}},
          m::GraphPattern(m::Triples({{Var{"?a"}, iri("<foo>"), Var{"?b"}}}))));

  // Blank nodes turn into variables inside WHERE.
  expectConstructQuery(
      "CONSTRUCT WHERE { [] <foo> ?b }",
      m::ConstructQuery(
          {{BlankNode{true, "0"}, iri("<foo>"), Var{"?b"}}},
          m::GraphPattern(m::Triples(
              {{Var{absl::StrCat(QLEVER_INTERNAL_BLANKNODE_VARIABLE_PREFIX,
                                 "g_0")},
                iri("<foo>"), Var{"?b"}}}))));

  // Test another variant to cover all cases.
  expectConstructQuery(
      "CONSTRUCT WHERE { <bar> ?foo \"Abc\"@en }",
      m::ConstructQuery(
          {{iri("<bar>"), Var{"?foo"}, Literal{"\"Abc\"@en"}}},
          m::GraphPattern(m::Triples(
              {{iri("<bar>"), Var{"?foo"}, lit("\"Abc\"", "@en")}}))));
  // CONSTRUCT with datasets.
  expectConstructQuery(
      "CONSTRUCT { } FROM <foo> FROM NAMED <foo2> FROM NAMED <foo3> WHERE { }",
      m::ConstructQuery({}, m::GraphPattern(), m::Graphs{iri("<foo>")},
                        m::Graphs{iri("<foo2>"), iri("<foo3>")}));

  // An aggregate in HAVING or ORDER BY implies a GROUP BY (with a single
  // group), so the variables of the WHERE clause can't be used in the template.
  expectConstructQuery(
      "CONSTRUCT { <a> <b> <c> } WHERE { ?a ?b ?c } HAVING (COUNT(?a) > 3)",
      testing::AllOf(
          m::ConstructQuery(
              {{iri("<a>"), iri("<b>"), iri("<c>")}},
              m::GraphPattern(m::Triples({{Var{"?a"}, Var{"?b"}, Var{"?c"}}}))),
          m::pq::Having({"?_QLever_internal_variable_0"}),
          AD_PROPERTY(ParsedQuery, isAggregatingQuery, testing::IsTrue())));
  expectConstructQueryFails(
      "CONSTRUCT { ?a <b> <c> } WHERE { ?a ?b ?c } HAVING (COUNT(?a) > 3)",
      testing::HasSubstr("Variable ?a is used but not aggregated"));
  expectConstructQueryFails(
      "CONSTRUCT { ?a <b> <c> } WHERE { ?a ?b ?c } ORDER BY COUNT(?a)",
      testing::HasSubstr("Variable ?a is used but not aggregated"));
}

// _____________________________________________________________________________
TEST(SparqlParser, ensureExceptionOnInvalidGraphTerm) {
  static ad_utility::BlankNodeManager blankNodeManager;
  SparqlQleverVisitor visitor{&blankNodeManager,
                              encodedIriManager(),
                              ad_utility::testing::makeAllocator(),
                              {},
                              std::nullopt};

  EXPECT_THROW(
      visitor.toGraphPattern({{Var{"?a"}, BlankNode{true, "0"}, Var{"?b"}}}),
      ad_utility::Exception);
  EXPECT_THROW(
      visitor.toGraphPattern({{Var{"?a"}, Literal{"\"Abc\""}, Var{"?b"}}}),
      ad_utility::Exception);
}

// Test that the triples, the filters, and the nested graph patterns of a
// `WHERE` clause count towards the memory limit of the allocator that is
// passed to the parser. The memory of the `ParsedQuery` has to grow with the
// number of these elements by at least the size of the elements.
TEST(SparqlParser, graphPatternAllocationsCountTowardsMemoryLimit) {
  // Parse a query that consists of `n` patterns, where the `i`-th pattern is
  // created by `makePattern(i)`, and return the memory (in bytes) that the
  // resulting `ParsedQuery` has allocated from the allocator.
  auto memoryUsedByParsedQuery = [](size_t n, const auto& makePattern) {
    std::string query = "SELECT ?s { ?s <p> ?o ";
    for (size_t i = 0; i < n; ++i) {
      query += makePattern(i);
    }
    query += "}";
    auto allocator = ad_utility::testing::makeAllocator(
        ad_utility::MemorySize::megabytes(100));
    const size_t memoryLeftBefore = allocator.amountMemoryLeft().getBytes();
    auto pq = SparqlParser::parseQuery(encodedIriManager(), allocator, query);
    return memoryLeftBefore - allocator.amountMemoryLeft().getBytes();
  };
  auto expectGrowth = [&memoryUsedByParsedQuery](const auto& makePattern,
                                                 size_t sizeOfElement) {
    constexpr size_t numSmall = 10;
    constexpr size_t numLarge = 1000;
    EXPECT_GE(memoryUsedByParsedQuery(numLarge, makePattern),
              memoryUsedByParsedQuery(numSmall, makePattern) +
                  (numLarge - numSmall) * sizeOfElement);
  };
  expectGrowth(
      [](size_t i) { return absl::StrCat(". ?s <p", i, "> ?o", i, " "); },
      sizeof(SparqlTriple));
  expectGrowth(
      [](size_t i) { return absl::StrCat("FILTER(?s != <x", i, ">) "); },
      sizeof(SparqlFilter));
  expectGrowth(
      [](size_t i) { return absl::StrCat("OPTIONAL { ?s <q", i, "> ?x } "); },
      sizeof(parsedQuery::GraphPatternOperation));
}

// Test that the parser respects the memory limit of the passed allocator.
TEST(SparqlParser, parsingRespectsTheMemoryLimitOfTheAllocator) {
  EncodedIriManager encodedIriManager;
  auto parseWithLimit = [&encodedIriManager](ad_utility::MemorySize limit) {
    return SparqlParser::parseQuery(&encodedIriManager,
                                    ad_utility::testing::makeAllocator(limit),
                                    "SELECT * { ?s ?p ?o FILTER(?s = ?o) }");
  };
  EXPECT_NO_THROW(parseWithLimit(ad_utility::MemorySize::megabytes(1)));
  EXPECT_THROW(parseWithLimit(ad_utility::MemorySize::bytes(1)),
               ad_utility::detail::AllocationExceedsLimitException);
}

// Test that the containers of the `ParsedQuery` and of its clauses use the
// allocator that is passed to the parser, i.e. they count towards its memory
// limit and release the memory when the query is destroyed.
TEST(SparqlParser, parsedQueryAllocationsCountTowardsMemoryLimit) {
  auto expectLimited = [](const std::string& query) {
    auto allocator = ad_utility::testing::makeAllocator(
        ad_utility::MemorySize::megabytes(1));
    const auto memoryLeftBefore = allocator.amountMemoryLeft();
    {
      auto pq = SparqlParser::parseQuery(encodedIriManager(), allocator, query);
      EXPECT_LT(allocator.amountMemoryLeft(), memoryLeftBefore);
    }
    EXPECT_EQ(allocator.amountMemoryLeft(), memoryLeftBefore);
  };
  expectLimited("SELECT ?x ?y { ?x <p> ?y }");
  expectLimited("SELECT * { ?x <p> ?y }");
  expectLimited(
      "SELECT ?x (COUNT(?y) AS ?c) { ?x <p> ?y } GROUP BY ?x HAVING (?c > 1) "
      "ORDER BY ?x");
  expectLimited("CONSTRUCT { ?x <q> ?y } WHERE { ?x <p> ?y }");
  expectLimited("ASK { ?x <p> ?y }");
}

// Test that ASK queries are parsed as they should.
TEST(SparqlParser, AskQuery) {
  // Some helper functions and abbreviations.
  auto expectAskQuery =
      ExpectCompleteParse<&Parser::askQuery>{defaultPrefixMap};
  auto expectAskQueryFails = ExpectParseFails<&Parser::askQuery>{};
  auto DummyGraphPatternMatcher =
      m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}));
  using Graphs = m::Graphs;

  // A matcher that matches the query `ASK { ?a <bar> ?foo}`, where the
  // FROM parts of the query can be specified via `defaultGraphs` and
  // the FROM NAMED parts can be specified via `namedGraphs`.
  auto selectABarFooMatcher = [](std::optional<Graphs> defaultGraphs =
                                     std::nullopt,
                                 std::optional<Graphs> namedGraphs =
                                     std::nullopt) {
    return m::AskQuery(
        m::GraphPattern(m::Triples({{Var{"?a"}, iri("<bar>"), Var{"?foo"}}})),
        std::move(defaultGraphs), std::move(namedGraphs));
  };
  expectAskQuery("ASK { ?a <bar> ?foo }", selectABarFooMatcher());

  // ASK query with both a FROM and a FROM NAMED clause.
  Graphs defaultGraphs;
  defaultGraphs.insert(iri("<x>"));
  Graphs namedGraphs;
  namedGraphs.insert(iri("<y>"));
  expectAskQuery(
      "ASK FROM <x> FROM NAMED <y> WHERE { ?a <bar> ?foo }",
      selectABarFooMatcher(std::move(defaultGraphs), std::move(namedGraphs)));

  // ASK whether there are any triples at all.
  expectAskQuery("ASK { ?x ?y ?z }", m::AskQuery(DummyGraphPatternMatcher));

  // ASK queries may contain neither of LIMIT, OFFSET, or TEXTLIMIT.
  expectAskQueryFails("ASK WHERE { ?x ?y ?z . FILTER(?x != <foo>) } LIMIT 10");
  expectAskQueryFails("ASK WHERE { ?x ?y ?z . FILTER(?x != <foo>) } OFFSET 20");
  expectAskQueryFails(
      "ASK WHERE { ?x ?y ?z . FILTER(?x != <foo>) } TEXTLIMIT 30");

  // ASK with ORDER BY is allowed (even though the ORDER BY does not change the
  // result).
  expectAskQuery("ASK { ?x ?y ?z } ORDER BY ?y ",
                 testing::AllOf(m::AskQuery(DummyGraphPatternMatcher),
                                m::pq::OrderKeys({{Var{"?y"}, false}})));

  // ASK with GROUP BY is allowed.
  expectAskQuery("ASK { ?x ?y ?z } GROUP BY ?x",
                 testing::AllOf(m::AskQuery(DummyGraphPatternMatcher),
                                m::pq::GroupKeys({Var{"?x"}})));
  expectAskQuery("ASK { ?x ?y ?z } GROUP BY ?x",
                 testing::AllOf(m::AskQuery(DummyGraphPatternMatcher),
                                m::pq::GroupKeys({Var{"?x"}})));

  // HAVING without GROUP BY is equivalent to a FILTER (with a warning).
  expectAskQuery(
      "ASK { ?x ?y ?z } HAVING (?x < 3)",
      testing::AllOf(
          m::AskQuery(m::GraphPattern(m::Group(m::GraphPattern(
              false, {"(?x < 3)"},
              m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))))),
          m::WarningsOfParsedQuery({"HAVING clause without GROUP BY"})));
  // An aggregate in HAVING or ORDER BY implies a GROUP BY (with a single
  // group). The aliases are internal, as there is no SELECT clause.
  auto aggregatingWithAliases = [](std::vector<std::string> descriptors) {
    return testing::AllOf(
        AD_PROPERTY(ParsedQuery, isAggregatingQuery, testing::IsTrue()),
        AD_PROPERTY(ParsedQuery, getAliases,
                    testing::ElementsAreArray(ad_utility::transform(
                        descriptors, [](const std::string& descriptor) {
                          return AD_FIELD(
                              Alias, _expression,
                              AD_PROPERTY(
                                  sparqlExpression::SparqlExpressionPimpl,
                                  getDescriptor, testing::Eq(descriptor)));
                        }))));
  };
  expectAskQuery("ASK { ?x ?y ?z } HAVING (COUNT(?x) > 3)",
                 testing::AllOf(m::AskQuery(DummyGraphPatternMatcher),
                                m::pq::GroupKeys({}),
                                m::pq::Having({"?_QLever_internal_variable_0"}),
                                aggregatingWithAliases({"(COUNT(?x) > 3)"}),
                                m::WarningsOfParsedQuery({})));
  expectAskQuery(
      "ASK { ?x ?y ?z } GROUP BY ?x HAVING (COUNT(?y) > 3) ORDER BY SUM(?z)",
      testing::AllOf(
          m::AskQuery(DummyGraphPatternMatcher), m::pq::GroupKeys({Var{"?x"}}),
          m::pq::Having({"?_QLever_internal_variable_0"}),
          m::pq::OrderKeys({{Var{"?_QLever_internal_variable_1"}, false}}),
          aggregatingWithAliases({"(COUNT(?y) > 3)", "SUM(?z)"})));
}

// Tests for additional features of the SPARQL parser.
TEST(SparqlParser, Query) {
  auto expectQuery = ExpectCompleteParse<&Parser::query>{defaultPrefixMap};
  auto expectQueryFails = ExpectParseFails<&Parser::query>{};
  auto contains = [](const std::string& s) { return ::testing::HasSubstr(s); };

  // Test that `_originalString` is correctly set.
  expectQuery(
      "SELECT * WHERE { ?a <bar> ?foo }",
      testing::AllOf(
          m::SelectQuery(m::AsteriskSelect(),
                         m::GraphPattern(m::Triples(
                             {{Var{"?a"}, iri("<bar>"), Var{"?foo"}}}))),
          m::pq::OriginalString("SELECT * WHERE { ?a <bar> ?foo }"),
          m::VisibleVariables({Var{"?a"}, Var{"?foo"}})));
  expectQuery("SELECT * WHERE { ?x ?y ?z }",
              m::pq::OriginalString("SELECT * WHERE { ?x ?y ?z }"));
  expectQuery(
      "SELECT ?x WHERE { ?x ?y ?z } GROUP BY ?x",
      m::pq::OriginalString("SELECT ?x WHERE { ?x ?y ?z } GROUP BY ?x"));
  expectQuery(
      "PREFIX a: <foo> SELECT (COUNT(?y) as ?a) WHERE { ?x ?y ?z } GROUP BY ?x",
      m::pq::OriginalString("PREFIX a: <foo> SELECT (COUNT(?y) as ?a) WHERE { "
                            "?x ?y ?z } GROUP BY ?x"));

  // Test that visible variables are correctly set.
  expectQuery(
      "CONSTRUCT { ?a <foo> ?c . } WHERE { ?a ?b ?c }",
      testing::AllOf(
          m::ConstructQuery(
              {{Var{"?a"}, iri("<foo>"), Var{"?c"}}},
              m::GraphPattern(m::Triples({{Var{"?a"}, Var{"?b"}, Var{"?c"}}}))),
          m::VisibleVariables({Var{"?a"}, Var{"?b"}, Var{"?c"}})));
  expectQuery(
      "CONSTRUCT { ?x <foo> <bar> } WHERE { ?x ?y ?z } LIMIT 10",
      testing::AllOf(
          m::ConstructQuery(
              {{Var{"?x"}, iri("<foo>"), iri("<bar>")}},
              m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))),
          m::pq::OriginalString(
              "CONSTRUCT { ?x <foo> <bar> } WHERE { ?x ?y ?z } LIMIT 10"),
          m::pq::LimitOffset({10}),
          m::VisibleVariables({Var{"?x"}, Var{"?y"}, Var{"?z"}})));

  // Construct query with GROUP BY
  expectQuery(
      "CONSTRUCT { ?x <foo> <bar> } WHERE { ?x ?y ?z } GROUP BY ?x",
      testing::AllOf(
          m::ConstructQuery(
              {{Var{"?x"}, iri("<foo>"), iri("<bar>")}},
              m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))),
          m::pq::OriginalString(
              "CONSTRUCT { ?x <foo> <bar> } WHERE { ?x ?y ?z } GROUP BY ?x"),
          m::VisibleVariables({Var{"?x"}, Var{"?y"}, Var{"?z"}})));

  // Construct query with GROUP BY, but a variable that is not grouped is used.
  expectQueryFails(
      "CONSTRUCT { ?x <foo> <bar> } WHERE { ?x ?y ?z } GROUP BY ?y");

  // The same two tests with `ASK` queries
  expectQuery(
      "ASK WHERE { ?x ?y ?z } GROUP BY ?x",
      testing::AllOf(
          m::AskQuery(

              m::GraphPattern(m::Triples({{Var{"?x"}, Var{"?y"}, Var{"?z"}}}))),
          m::pq::OriginalString("ASK WHERE { ?x ?y ?z } GROUP BY ?x"),
          m::VisibleVariables({Var{"?x"}, Var{"?y"}, Var{"?z"}})));

  // Test that the prologue is parsed properly. We use `m::Service` here
  // because the parsing of a SERVICE clause is the only place where the
  // prologue is explicitly passed on to a `parsedQuery::` object.
  expectQuery(
      "PREFIX doof: <http://doof.org/> "
      "SELECT * WHERE { SERVICE <endpoint> { ?s ?p ?o } }",
      m::SelectQuery(m::AsteriskSelect(),
                     m::GraphPattern(m::Service(
                         iri("<endpoint>"), {Var{"?s"}, Var{"?p"}, Var{"?o"}},
                         "{ ?s ?p ?o }", "PREFIX doof: <http://doof.org/>"))));

  // Tests around DESCRIBE.
  {
    // The tested DESCRIBE queries all describe `<x>`, `?y`, and `<z>`.
    using Resources = std::vector<parsedQuery::Describe::VarOrIri>;
    auto Iri = [](const auto& x) { return iri(x); };
    Resources xyz{Iri("<x>"), Var{"?y"}, Iri("<z>")};

    // A matcher for `?y <is-a> ?v`.
    auto graphPatternMatcher =
        m::GraphPattern(m::Triples({{Var{"?y"}, iri("<is-a>"), Var{"?v"}}}));

    // A matcher for the subquery `SELECT ?y { ?y <is-a> ?v }`, which we will
    // use to compute the values for `?y` that are to be described.
    auto selectQueryMatcher1 =
        m::SelectQuery(m::Select({Var{"?y"}}), graphPatternMatcher);

    // DESCRIBE with neither FROM nor FROM NAMED clauses.
    expectQuery("DESCRIBE <x> ?y <z> { ?y <is-a> ?v }",
                m::DescribeQuery(m::Describe(xyz, {}, selectQueryMatcher1)));

    // `DESCRIBE *` query that is equivalent to `DESCRIBE <x> ?y <z> { ... }`.
    auto selectQueryMatcher2 =
        m::SelectQuery(m::Select({Var{"?y"}, Var{"?v"}}), graphPatternMatcher);
    Resources yv{Var{"?y"}, Var{"?v"}};
    expectQuery("DESCRIBE * { ?y <is-a> ?v }",
                m::DescribeQuery(m::Describe(yv, {}, selectQueryMatcher2)));

    // A trailing `VALUES` clause belongs to the WHERE clause of the DESCRIBE,
    // and for `DESCRIBE *` its variables are also described.
    expectQuery(
        "DESCRIBE * { ?y <is-a> ?v } VALUES ?w { <a> }",
        m::DescribeQuery(m::Describe(
            Resources{Var{"?y"}, Var{"?v"}, Var{"?w"}}, {},
            m::SelectQuery(
                m::Select({Var{"?y"}, Var{"?v"}, Var{"?w"}}),
                m::GraphPattern(m::GroupGraphPattern(m::Triples(
                                    {{Var{"?y"}, iri("<is-a>"), Var{"?v"}}})),
                                m::InlineData({Var{"?w"}}, {{iri("<a>")}}))))));

    // The solution modifiers belong to the WHERE clause of the DESCRIBE, not to
    // the CONSTRUCT query that computes the description.
    expectQuery(
        "DESCRIBE <x> ?y <z> { ?y <is-a> ?v } ORDER BY ?v LIMIT 2 OFFSET 1",
        ::testing::AllOf(
            m::DescribeQuery(m::Describe(
                xyz, {},
                ::testing::AllOf(selectQueryMatcher1,
                                 m::pq::OrderKeys({{Var{"?v"}, false}}),
                                 m::pq::LimitOffset({2, 1})))),
            m::pq::OrderKeys({}), m::pq::LimitOffset({})));

    // With a `GROUP BY`, the described variables must be grouped, like the
    // selected variables of a `SELECT` query, and `DESCRIBE *` is an error.
    expectQuery("DESCRIBE ?y { ?y <is-a> ?v } GROUP BY ?y",
                m::DescribeQuery(m::Describe(
                    Resources{Var{"?y"}}, {},
                    ::testing::AllOf(selectQueryMatcher1,
                                     m::pq::GroupKeys({Var{"?y"}})))));
    expectQueryFails("DESCRIBE ?v { ?y <is-a> ?v } GROUP BY ?y",
                     contains("?v is selected but not aggregated"));
    expectQueryFails("DESCRIBE * { ?y <is-a> ?v } GROUP BY ?y",
                     contains("GROUP BY is not allowed"));

    // DESCRIBE with FROM and FROM NAMED clauses.
    //
    // NOTE: The clauses are relevant *both* for the retrieval of the resources
    // to describe (the `Id`s matching `?y`), as well as for computing the
    // triples for each of these resources.
    using Graphs = m::Graphs;
    Graphs expectedDefaultGraphs{Iri("<default-graph>")};
    Graphs expectedNamedGraphs{Iri("<named-graph>")};
    parsedQuery::DatasetClauses expectedClauses{expectedDefaultGraphs,
                                                expectedNamedGraphs};
    expectQuery(
        "DESCRIBE <x> ?y <z> FROM <default-graph> FROM NAMED <named-graph>",
        m::DescribeQuery(m::Describe(xyz, expectedClauses, ::testing::_),
                         std::move(expectedDefaultGraphs),
                         std::move(expectedNamedGraphs)));
  }

  // Test the various places where warnings are added in a query.
  expectQuery("SELECT ?x {} GROUP BY ?x ORDER BY ?y",
              m::WarningsOfParsedQuery({"?x was used by GROUP BY",
                                        "?y was used in an ORDER BY clause"}));
  expectQuery("SELECT * { BIND (?a as ?b) }",
              m::WarningsOfParsedQuery(
                  {"?a was used in the expression of a BIND clause"}));
  expectQuery("SELECT * { } ORDER BY ?s",
              m::WarningsOfParsedQuery({"?s was used by ORDER BY"}));
  expectQuery("SELECT (STDEV(?x) AS ?s) { ?x <p> ?y }",
              m::WarningsOfParsedQuery({"STDEV aggregate is deprecated"}));
  // The deprecation warning is given once per query.
  expectQuery("SELECT (STDEV(?x) AS ?s) (STDEV(?y) AS ?t) { ?x <p> ?y }",
              m::WarningsOfParsedQuery({"STDEV aggregate is deprecated"}));

  // The variables of a trailing `VALUES` clause are visible in `ORDER BY` and
  // the `SELECT` clause (also with `GROUP BY`), but not in `GROUP BY` itself.
  expectQuery(
      "SELECT ?x (STR(?x) AS ?y) {} ORDER BY ?x STR(?x) VALUES ?x { 1 }",
      m::WarningsOfParsedQuery({}));
  expectQuery("SELECT ?p { ?s ?p ?o } GROUP BY ?p ORDER BY ?v VALUES ?v { 1 }",
              m::WarningsOfParsedQuery({}));
  expectQuery("SELECT ?p { ?s ?p ?o } GROUP BY ?p ORDER BY ?s VALUES ?v { 1 }",
              m::WarningsOfParsedQuery({"?s was used in an ORDER BY clause"}));
  expectQuery(
      "SELECT ?p ?v (STR(?v) AS ?w) { ?s ?p ?o } GROUP BY ?p "
      "VALUES ?v { 1 }",
      m::WarningsOfParsedQuery({}));
  expectQuery("CONSTRUCT { ?p ?p ?v } { ?s ?p ?o } GROUP BY ?p VALUES ?v { 1 }",
              m::WarningsOfParsedQuery({}));
  expectQueryFails(
      "SELECT ?p (?o + ?v AS ?x) { ?s ?p ?o } GROUP BY ?p VALUES ?v { 1 }",
      contains("does not aggregate ?o"));
  expectQueryFails("SELECT ?o { ?s ?p ?o } GROUP BY ?p VALUES ?v { 1 }",
                   contains("?o is selected but not aggregated"));
  expectQuery("SELECT ?v { ?s ?p ?o } GROUP BY ?v VALUES ?v { 1 }",
              m::WarningsOfParsedQuery({"?v was used by GROUP BY"}));
  expectQueryFails("SELECT (1 AS ?x) {} VALUES ?x { 2 }",
                   contains("?x of an AS clause was already used"));
  expectQueryFails(
      "SELECT (COUNT(?s) AS ?x) { ?s ?p ?o } GROUP BY ?p VALUES ?x { 2 }",
      contains("?x of an AS clause was already used"));

  // Without GROUP BY, a trailing `VALUES` clause is joined after the HAVING
  // clause, so its variables are not visible inside of it.
  expectQuery(
      "SELECT ?o ?v { ?s ?p ?o } HAVING (?v = 1 && ?o = 2) VALUES ?v { 1 }",
      m::WarningsOfParsedQuery(
          {"HAVING clause without GROUP BY",
           "?v was used by HAVING in expression \"(?v = 1 && ?o = 2)\", but "
           "is not defined in the query body. It is bound by the VALUES "
           "clause at the end of the query, which is joined after the HAVING "
           "clause."}));
  // Other variables that are not visible get the usual warning.
  expectQuery("SELECT ?o { ?s ?p ?o } HAVING (?unbound = 1)",
              m::WarningsOfParsedQuery({"HAVING clause without GROUP BY",
                                        "?unbound was used by HAVING"}));

  // With an implicit GROUP BY, the result has at most one row, so an ORDER BY
  // has no effect, unless a trailing `VALUES` clause adds more rows.
  expectQuery(
      "SELECT (COUNT(?s) AS ?c) { ?s ?p ?o } ORDER BY ?c",
      m::WarningsOfParsedQuery(
          {"The ORDER BY clause has no effect, because the query has an "
           "implicit GROUP BY with a single group and therefore returns at "
           "most one row. Note: The GROUP BY in this query is implicit "
           "because an aggregate expression was used in the SELECT, HAVING, "
           "or ORDER BY clause"}));
  expectQuery("ASK { ?s ?p ?o } HAVING (COUNT(?s) > 1) ORDER BY COUNT(?o)",
              m::WarningsOfParsedQuery({"ORDER BY clause has no effect"}));
  expectQuery(
      "SELECT (COUNT(?s) AS ?c) ?v { ?s ?p ?o } ORDER BY ?v "
      "VALUES ?v { 1 2 }",
      m::WarningsOfParsedQuery({}));
  expectQuery("SELECT (COUNT(?s) AS ?c) { ?s ?p ?o } GROUP BY ?p ORDER BY ?c",
              m::WarningsOfParsedQuery({}));

  // An `EXISTS` introduces its own scope: variables that occur only inside its
  // body (here `?x`) must not trigger an "unbound variable" warning, neither in
  // a `SELECT` alias nor in a `BIND`.
  expectQuery("SELECT (EXISTS { ?a <p> ?x } AS ?e) { ?a <q> ?b }",
              m::WarningsOfParsedQuery({}));
  expectQuery("SELECT * { ?a <q> ?b BIND(EXISTS { ?a <p> ?x } AS ?e) }",
              m::WarningsOfParsedQuery({}));
  // Variables used directly (i.e. outside an `EXISTS`) are still checked: here
  // `?unbound` is reported, but the `EXISTS`-internal `?x` is not.
  expectQuery("SELECT (EXISTS { ?a <p> ?x } || ?unbound AS ?e) { ?a <q> ?b }",
              m::WarningsOfParsedQuery({"?unbound was used by SELECT"}));

  // Now test the same queries with exceptions instead of warnings.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::throwOnUnboundVariables_>(
          true);
  expectQueryFails("SELECT ?x {} GROUP BY ?x",
                   contains("?x was used by GROUP BY"));
  expectQueryFails("SELECT * { BIND (?a as ?b) }",
                   contains("?a was used in the expression of a BIND clause"));
  expectQueryFails("SELECT * { } ORDER BY ?s",
                   contains("?s was used by ORDER BY"));
  expectQueryFails("SELECT ?p { ?s ?p ?o } GROUP BY ?p ORDER BY ?o",
                   contains("?o was used in an ORDER BY clause, but is "
                            "neither grouped nor created as an alias"));
  // An `EXISTS`-internal variable must not throw either, but a variable used
  // directly outside the `EXISTS` still does.
  expectQuery("SELECT (EXISTS { ?a <p> ?x } AS ?e) { ?a <q> ?b }",
              m::WarningsOfParsedQuery({}));
  expectQueryFails(
      "SELECT (EXISTS { ?a <p> ?x } || ?unbound AS ?e) { ?a <q> ?b }",
      contains("?unbound was used by SELECT"));
}

// _____________________________________________________________________________
TEST(SparqlParser, Exists) {
  auto expectBuiltInCall = ExpectCompleteParse<&Parser::builtInCall>{};

  // A matcher that matches the query `SELECT * { ?x <bar> ?foo }`, where the
  // FROM and FROM NAMED clauses can be specified as arguments.
  auto selectABarFooMatcher =
      [](std::optional<m::Graphs> defaultGraphs = std::nullopt,
         std::optional<m::Graphs> namedGraphs = std::nullopt,
         const std::optional<std::vector<std::string>>& variables =
             std::nullopt) {
        auto selectMatcher = variables.has_value()
                                 ? m::VariablesSelect(variables.value())
                                 : AllOf(m::AsteriskSelect(),
                                         m::VariablesSelect({"?a", "?foo"}));
        return m::SelectQuery(selectMatcher,
                              m::GraphPattern(m::Triples(
                                  {{Var{"?a"}, iri("<bar>"), Var{"?foo"}}})),
                              std::move(defaultGraphs), std::move(namedGraphs));
      };

  expectBuiltInCall("EXISTS {?a <bar> ?foo}",
                    m::Exists(selectABarFooMatcher()));
  expectBuiltInCall("NOT EXISTS {?a <bar> ?foo}",
                    m::NotExists(selectABarFooMatcher()));

  m::Graphs defaultGraphs{iri("<blubb>")};
  m::Graphs namedGraphs{iri("<blabb>")};

  // Now run the same tests, but with non-empty dataset clauses, that have to be
  // propagated to the `ParsedQuery` stored inside the `ExistsExpression`.
  ParsedQuery::DatasetClauses datasetClauses{defaultGraphs, namedGraphs};
  expectBuiltInCall("EXISTS {?a <bar> ?foo}",
                    m::Exists(selectABarFooMatcher()));
  expectBuiltInCall("NOT EXISTS {?a <bar> ?foo}",
                    m::NotExists(selectABarFooMatcher()));

  expectBuiltInCall("EXISTS {?a <bar> ?foo}",
                    m::Exists(selectABarFooMatcher(defaultGraphs, namedGraphs)),
                    datasetClauses);
  expectBuiltInCall(
      "NOT EXISTS {?a <bar> ?foo}",
      m::NotExists(selectABarFooMatcher(defaultGraphs, namedGraphs)),
      datasetClauses);

  auto expectGroupGraphPattern =
      ExpectCompleteParse<&Parser::groupGraphPattern>{};
  expectGroupGraphPattern("{ ?a ?b ?c . FILTER EXISTS {?a <bar> ?foo} }",
                          m::ContainsExistsFilter(selectABarFooMatcher(
                              std::nullopt, std::nullopt, {{"?a"}})));
  expectGroupGraphPattern("{ ?a ?b ?c . FILTER NOT EXISTS {?a <bar> ?foo} }",
                          m::ContainsExistsFilter(selectABarFooMatcher(
                              std::nullopt, std::nullopt, {{"?a"}})));
  expectGroupGraphPattern("{ FILTER EXISTS {?a <bar> ?foo} . ?a ?b ?c }",
                          m::ContainsExistsFilter(selectABarFooMatcher(
                              std::nullopt, std::nullopt, {{"?a"}})));
  expectGroupGraphPattern("{ FILTER NOT EXISTS {?a <bar> ?foo} . ?a ?b ?c }",
                          m::ContainsExistsFilter(selectABarFooMatcher(
                              std::nullopt, std::nullopt, {{"?a"}})));

  auto doesNotBindExists = [&]() {
    auto innerMatcher = m::ContainsExistsFilter(selectABarFooMatcher(
        std::nullopt, std::nullopt, std::vector<std::string>{}));
    using parsedQuery::GroupGraphPattern;
    return AD_FIELD(parsedQuery::GraphPattern, _graphPatterns,
                    ::testing::ElementsAre(
                        ::testing::VariantWith<GroupGraphPattern>(
                            AD_FIELD(GroupGraphPattern, _child, innerMatcher)),
                        ::testing::_));
  };

  expectGroupGraphPattern(
      "{ { FILTER EXISTS {?a <bar> ?foo} . ?d ?e ?f } . ?a ?b ?c }",
      doesNotBindExists());
  expectGroupGraphPattern(
      "{ { FILTER NOT EXISTS {?a <bar> ?foo} . ?d ?e ?f  } ?a ?b ?c }",
      doesNotBindExists());
}

TEST(SparqlParser, Quads) {
  auto expectQuads = ExpectCompleteParse<&Parser::quads>{defaultPrefixMap};
  auto expectQuadsFails = ExpectParseFails<&Parser::quads>{};

  expectQuads("?a <b> <c>",
              m::Quads({{Var("?a"), iri("<b>"), iri("<c>")}}, {}));
  expectQuads(
      "GRAPH <foo> { ?a <b> <c> }",
      m::Quads({}, {{iri("<foo>"), {{Var("?a"), iri("<b>"), iri("<c>")}}}}));
  expectQuads(
      "GRAPH <foo> { ?a <b> <c> } GRAPH <bar> { <d> <e> ?f }",
      m::Quads({}, {{iri("<foo>"), {{Var("?a"), iri("<b>"), iri("<c>")}}},
                    {iri("<bar>"), {{iri("<d>"), iri("<e>"), Var("?f")}}}}));
  expectQuads(
      "GRAPH <foo> { ?a <b> <c> } . <d> <e> <f> . <g> <h> <i> ",
      m::Quads({{iri("<d>"), iri("<e>"), iri("<f>")},
                {iri("<g>"), iri("<h>"), iri("<i>")}},
               {{iri("<foo>"), {{Var("?a"), iri("<b>"), iri("<c>")}}}}));
  expectQuads(
      "GRAPH <foo> { ?a <b> <c> } . <d> <e> <f> . <g> <h> <i> GRAPH <bar> { "
      "<j> <k> <l> }",
      m::Quads({{iri("<d>"), iri("<e>"), iri("<f>")},
                {iri("<g>"), iri("<h>"), iri("<i>")}},
               {{iri("<foo>"), {{Var("?a"), iri("<b>"), iri("<c>")}}},
                {iri("<bar>"), {{iri("<j>"), iri("<k>"), iri("<l>")}}}}));
}

TEST(SparqlParser, QuadData) {
  auto expectQuadData =
      ExpectCompleteParse<&Parser::quadData>{defaultPrefixMap};
  auto expectQuadDataFails = ExpectParseFails<&Parser::quadData>{};

  expectQuadData("{ <a> <b> <c> }",
                 Quads{{{iri("<a>"), iri("<b>"), iri("<c>")}}, {}});
  expectQuadDataFails("{ <a> <b> ?c }");
  expectQuadDataFails("{ <a> <b> <c> . GRAPH <foo> { <d> ?e <f> } }");
  expectQuadDataFails("{ <a> <b> <c> . ?d <e> <f> } }");
  expectQuadDataFails("{ GRAPH ?foo { <a> <b> <c> } }");
}

// _____________________________________________________________________________
TEST(SparqlParser, GraphClauseIncludesDefaultGraph) {
  // This test tests if the runtime parameter allows to toggle this behaviour.
  auto expectGraphClause =
      ExpectCompleteParse<&Parser::graphGraphPattern>{defaultPrefixMap};
  expectGraphClause(
      "GRAPH ?g { ?s ?p ?o }",
      m::GroupGraphPatternWithGraph(
          Variable{"?g"},
          parsedQuery::GroupGraphPattern::GraphVariableBehaviour::NAMED,
          ::testing::_));

  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::treatDefaultGraphAsNamedGraph_>(true);
  expectGraphClause(
      "GRAPH ?g { ?s ?p ?o }",
      m::GroupGraphPatternWithGraph(
          Variable{"?g"},
          parsedQuery::GroupGraphPattern::GraphVariableBehaviour::ALL,
          ::testing::_));
}

// _____________________________________________________________________________
TEST(SparqlParser, GraphOrDefault) {
  // Explicitly test this part, because all features that use it are not yet
  // supported.
  auto expectGraphOrDefault =
      ExpectCompleteParse<&Parser::graphOrDefault>{defaultPrefixMap};
  expectGraphOrDefault("DEFAULT", testing::VariantWith<DEFAULT>(testing::_));
  expectGraphOrDefault(
      "GRAPH <foo>",
      testing::VariantWith<GraphRef>(AD_PROPERTY(
          TripleComponent::Iri, toStringRepresentation, testing::Eq("<foo>"))));
}

TEST(SparqlParser, GraphRef) {
  auto expectGraphRefAll =
      ExpectCompleteParse<&Parser::graphRefAll>{defaultPrefixMap};
  expectGraphRefAll("DEFAULT", m::Variant<DEFAULT>());
  expectGraphRefAll("NAMED", m::Variant<NAMED>());
  expectGraphRefAll("ALL", m::Variant<ALL>());
  expectGraphRefAll("GRAPH <foo>", m::GraphRefIri("<foo>"));
}

TEST(SparqlParser, QuadsNotTriples) {
  auto expectQuadsNotTriples =
      ExpectCompleteParse<&Parser::quadsNotTriples>{defaultPrefixMap};
  auto expectQuadsNotTriplesFails =
      ExpectParseFails<&Parser::quadsNotTriples>{};
  auto GraphBlock = [](const ad_utility::sparql_types::VarOrIri& graph,
                       const ad_utility::sparql_types::Triples& triples)
      -> testing::Matcher<const Quads::GraphBlock&> {
    return testing::FieldsAre(testing::Eq(graph),
                              testing::ElementsAreArray(triples));
  };

  expectQuadsNotTriples(
      "GRAPH <foo> { <a> <b> <c> }",
      GraphBlock(iri("<foo>"), {{iri("<a>"), iri("<b>"), iri("<c>")}}));
  expectQuadsNotTriples(
      "GRAPH ?f { <a> <b> <c> }",
      GraphBlock(Var("?f"), {{iri("<a>"), iri("<b>"), iri("<c>")}}));
  expectQuadsNotTriplesFails("GRAPH \"foo\" { <a> <b> <c> }");
  expectQuadsNotTriplesFails("GRAPH _:blankNode { <a> <b> <c> }");
}

TEST(SparqlParser, SourceSelector) {
  // This will be implemented soon, but for now we test the failure for the
  // coverage tool.
  auto expectSelector = ExpectCompleteParse<&Parser::sourceSelector>{};
  expectSelector("<x>", m::TripleComponentIri("<x>"));

  auto expectNamedGraph = ExpectCompleteParse<&Parser::namedGraphClause>{};
  expectNamedGraph("NAMED <x>", m::TripleComponentIri("<x>"));

  auto expectDefaultGraph = ExpectCompleteParse<&Parser::defaultGraphClause>{};
  expectDefaultGraph("<x>", m::TripleComponentIri("<x>"));
}

// _____________________________________________________________________________
TEST(ParserTest, propertyPathInCollection) {
  std::string query =
      "PREFIX : <http://example.org/>\n"
      "SELECT * { ?s ?p ([:p* 123] [^:r \"hello\"]) }";
  EncodedIriManager encodedIriManager;
  EXPECT_THAT(
      SparqlParser::parseQuery(&encodedIriManager,
                               ad_utility::testing::makeAllocator(),
                               std::move(query)),
      m::SelectQuery(
          m::AsteriskSelect(),
          m::GraphPattern(m::Triples(
              {{Var{"?_QLever_internal_variable_2"},
                iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>"),
                Var{"?_QLever_internal_variable_1"}},
               {Var{"?_QLever_internal_variable_2"},
                iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>"),
                iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#nil>")},
               {Var{"?_QLever_internal_variable_1"},
                PropertyPath::makeInverse(
                    PropertyPath::fromIri(iri("<http://example.org/r>"))),
                lit("\"hello\"")},
               {Var{"?_QLever_internal_variable_3"},
                iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#first>"),
                Var{"?_QLever_internal_variable_0"}},
               {Var{"?_QLever_internal_variable_3"},
                iri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#rest>"),
                Var{"?_QLever_internal_variable_2"}},
               {Var{"?_QLever_internal_variable_0"},
                PropertyPath::makeWithLength(
                    PropertyPath::fromIri(iri("<http://example.org/p>")), 0,
                    std::numeric_limits<size_t>::max()),
                123},
               {Var{"?s"}, Var{"?p"}, Var{"?_QLever_internal_variable_3"}}}))));
}

TEST(SparqlParser, Datasets) {
  auto expectUpdate = ExpectCompleteParse<&Parser::update>{defaultPrefixMap};
  auto expectQuery = ExpectCompleteParse<&Parser::query>{defaultPrefixMap};
  auto expectAsk = ExpectCompleteParse<&Parser::askQuery>{defaultPrefixMap};
  auto expectConstruct =
      ExpectCompleteParse<&Parser::constructQuery>{defaultPrefixMap};
  auto expectDescribe =
      ExpectCompleteParse<&Parser::describeQuery>{defaultPrefixMap};
  auto Iri = [](std::string_view stringWithBrackets) {
    return iri(stringWithBrackets);
  };
  auto noGraph = std::monostate{};
  auto noGraphs = m::Graphs{};
  m::Graphs datasets{Iri("<g>")};
  // Only checks `_filters` on the GraphPattern. We are not concerned with the
  // `_graphPatterns` here.
  auto filterGraphPattern = m::Filters(m::ExistsFilter(
      m::GraphPattern(m::Triples({{Var("?a"), Var{"?b"}, Var("?c")}})),
      datasets, noGraphs));
  // Check that datasets are propagated correctly into the different types of
  // operations.
  expectUpdate(
      "DELETE { ?x <b> <c> } USING <g> WHERE { ?x ?y ?z FILTER EXISTS {?a ?b "
      "?c} }",
      testing::ElementsAre(m::UpdateClause(
          m::GraphUpdate({{Var("?x"), Iri("<b>"), Iri("<c>"), noGraph}}, {}),
          filterGraphPattern, m::datasetClausesMatcher(datasets, noGraphs))));
  expectQuery("SELECT * FROM <g> WHERE { ?x ?y ?z FILTER EXISTS {?a ?b ?c} }",
              m::SelectQuery(m::AsteriskSelect(), filterGraphPattern, datasets,
                             noGraphs));
  expectAsk("ASK FROM <g> { ?x ?y ?z FILTER EXISTS {?a ?b ?c}}",
            m::AskQuery(filterGraphPattern, datasets, noGraphs));
  expectConstruct(
      "CONSTRUCT {<a> <b> <c>} FROM <g> { ?x ?y ?z FILTER EXISTS {?a ?b?c}}",
      m::ConstructQuery(
          {std::array<GraphTerm, 3>{iri("<a>"), iri("<b>"), iri("<c>")}},
          filterGraphPattern, datasets, noGraphs));
  // See comment in visit function for `DescribeQueryContext`.
  expectDescribe(
      "Describe ?x FROM <g> { ?x ?y ?z FILTER EXISTS {?a ?b ?c}}",
      m::DescribeQuery(
          m::Describe({Var("?x")}, {datasets, {}},
                      m::SelectQuery(m::VariablesSelect({"?x"}, false, false),
                                     filterGraphPattern)),
          datasets, noGraphs));
}

// _____________________________________________________________________________
TEST(SparqlParser, EncodedIriManagerUsage) {
  using namespace sparqlParserTestHelpers;

  // Create a parse function that uses an `EncodedIriManager`.
  auto encodedIriManager = std::make_shared<EncodedIriManager>(
      std::vector<std::string>{"http://example.org/", "http://test.com/id/"});

  auto parseWithEncoding = [&](const std::string& input) {
    static ad_utility::BlankNodeManager blankNodeManager;
    return ParserAndVisitor{&blankNodeManager, encodedIriManager.get(),
                            ad_utility::testing::makeAllocator(), input}
        .parseTypesafe(&SparqlAutomaticParser::query);
  };

  auto encoded123 = TripleComponent{
      encodedIriManager->encode("<http://example.org/123>").value()};
  auto unencoded456 = PropertyPath::fromIri(iri("<http://example.org/456>"));
  auto encoded789 = TripleComponent{
      encodedIriManager->encode("<http://test.com/id/789>").value()};

  // Test that IRIs in SPARQL queries get encoded when they match prefixes. Note
  // that we currently only encode the subjects and predicates of triples
  // directly in the parser, as encoding predicates would require massive
  // changes to the `PropertyPath` and therefore the `QueryPlanner` class.
  {
    auto result = parseWithEncoding(
        "SELECT ?x WHERE { <http://example.org/123> <http://example.org/456> "
        "<http://test.com/id/789> }");
    EXPECT_THAT(
        result.resultOfParse_,
        m::SelectQuery(m::VariablesSelect({"?x"}),
                       m::GraphPattern(m::OrderedTriples(
                           {{{encoded123, unencoded456, encoded789}}}))));
  }

  {
    // CONSTRUCT WHERE syntax uses the same pattern for both template and WHERE
    // clause. Test that the encoding also works properly in these cases.
    std::string constructWhereQuery =
        "CONSTRUCT WHERE { <http://example.org/123> <http://example.org/456> "
        "<http://test.com/id/789> }";

    auto result = parseWithEncoding(constructWhereQuery);
    EXPECT_TRUE(result.remainingText_.empty())
        << "CONSTRUCT WHERE query should parse completely";

    EXPECT_THAT(
        result.resultOfParse_,
        m::ConstructQuery(
            {{iri("<http://example.org/123>"), iri("<http://example.org/456>"),
              iri("<http://test.com/id/789>")}},
            m::GraphPattern(m::OrderedTriples(
                {{{encoded123, unencoded456, encoded789}}}))));
  }
}

// _____________________________________________________________________________
// According to the SPARQL 1.1 standard (section 5.1.1), a blank node label
// "can be used in only a single basic graph pattern in any query". The tests
// below are modeled after the `syn-blabel-cross-*` syntax conformance tests
// from the W3C SPARQL test suite.
TEST(SparqlParser, blankNodeLabelsAreScopedToASingleBasicGraphPattern) {
  auto expectQuery = ExpectCompleteParse<&Parser::query>{};
  auto expectQueryFails = ExpectParseFails<&Parser::query>{};
  auto expectUpdate = ExpectCompleteParse<&Parser::update>{};
  auto expectUpdateFails = ExpectParseFails<&Parser::update>{};
  auto reusedLabel = ::testing::HasSubstr(
      "The blank node label \"_:who\" may not be used in more than one basic "
      "graph pattern");
  auto bn = [](std::string_view label) {
    return Var{absl::StrCat(QLEVER_INTERNAL_BLANKNODE_VARIABLE_PREFIX, label)};
  };

  // A `FILTER` does not end a basic graph pattern (conformance test
  // `syn-blabel-cross-filter`).
  expectQuery(
      "ASK { _:who <homepage> ?homepage FILTER(?homepage > 3) "
      "_:who <schoolHomepage> ?schoolPage }",
      m::AskQuery(m::GraphPattern(
          false, {"(?homepage > 3)"},
          m::OrderedTriples(
              {{bn("who"), iri("<homepage>"), Var{"?homepage"}},
               {bn("who"), iri("<schoolHomepage>"), Var{"?schoolPage"}}}))));

  // Also not when the `FILTER` contains an `EXISTS`, whose argument is parsed
  // in a fresh context.
  expectQuery("ASK { _:who <p> ?x FILTER EXISTS { ?y <q> ?z } _:who <r> ?w }",
              m::AskQuery(m::GraphPattern(
                  false, {"EXISTS { ?y <q> ?z }"},
                  m::OrderedTriples({{bn("who"), iri("<p>"), Var{"?x"}},
                                     {bn("who"), iri("<r>"), Var{"?w"}}}))));

  expectQuery("ASK { _:who <p> _:who . _:who <q> ?x }",
              m::AskQuery(m::GraphPattern(
                  m::OrderedTriples({{bn("who"), iri("<p>"), bn("who")},
                                     {bn("who"), iri("<q>"), Var{"?x"}}}))));

  // The conformance tests `syn-blabel-cross-{graph,optional,union}-bad`.
  expectQueryFails(
      "ASK { _:who <homepage> ?homepage GRAPH ?g { ?someone <made> ?homepage } "
      "_:who <schoolHomepage> ?schoolPage }",
      reusedLabel);
  expectQueryFails(
      "ASK { _:who <homepage> ?homepage OPTIONAL { ?someone <made> ?homepage } "
      "_:who <schoolHomepage> ?schoolPage }",
      reusedLabel);
  expectQueryFails(
      "ASK { _:who <homepage> ?homepage { ?someone <made> ?homepage } UNION "
      "{ ?homepage <maker> ?someone } _:who <schoolHomepage> ?schoolPage }",
      reusedLabel);

  expectQueryFails("ASK { _:who <p> ?x MINUS { ?x <q> ?y } _:who <r> ?y }",
                   reusedLabel);
  expectQueryFails("ASK { _:who <p> ?x BIND(3 AS ?y) _:who <q> ?y }",
                   reusedLabel);
  expectQueryFails("ASK { _:who <p> ?x VALUES ?y { 3 } _:who <q> ?y }",
                   reusedLabel);
  expectQueryFails("ASK { _:who <p> ?x { ?x <q> ?y } _:who <r> ?y }",
                   reusedLabel);
  expectQueryFails("ASK { _:who <p> ?x OPTIONAL { _:who <q> ?y } }",
                   reusedLabel);
  expectQueryFails("ASK { { _:who <p> ?x } UNION { _:who <q> ?y } }",
                   reusedLabel);
  expectQueryFails("ASK { _:who <p> ?x FILTER EXISTS { _:who <q> ?y } }",
                   reusedLabel);
  expectQueryFails("SELECT * { _:who <p> ?x { SELECT * { _:who <q> ?y } } }",
                   reusedLabel);

  expectQuery("ASK { _:who <p> ?x OPTIONAL { _:someone <q> ?y } }",
              m::AskQuery(m::GraphPattern(
                  m::Triples({{bn("who"), iri("<p>"), Var{"?x"}}}),
                  m::OptionalGraphPattern(
                      m::Triples({{bn("someone"), iri("<q>"), Var{"?y"}}})))));

  // Blank nodes in a CONSTRUCT template are real blank nodes, so repeating a
  // label there is allowed and denotes the same blank node.
  expectQuery(
      "CONSTRUCT { _:who <p> ?x . _:who <q> ?x } WHERE { ?s <p> ?x }",
      m::ConstructQuery(
          {{BlankNode(false, "who"), iri("<p>"), Var{"?x"}},
           {BlankNode(false, "who"), iri("<q>"), Var{"?x"}}},
          m::GraphPattern(m::Triples({{Var{"?s"}, iri("<p>"), Var{"?x"}}}))));

  expectUpdateFails(
      "INSERT { <a> <b> <c> } WHERE { _:who <p> ?x OPTIONAL { _:who <q> ?y } }",
      reusedLabel);
  // The operations of a request with multiple updates are independent.
  expectUpdate(
      "INSERT { <a> <b> ?x } WHERE { _:who <p> ?x } ; "
      "INSERT { <a> <b> ?x } WHERE { _:who <p> ?x }",
      ::testing::SizeIs(2));
}

// Test that with the runtime parameter `throw-on-invalid-wkt`, an invalid WKT
// literal given inline to a geo function is a parse error.
TEST(SparqlParser, strictInlineWktForGeoFunctions) {
  auto parse = [](std::string_view body) {
    EncodedIriManager encodedIriManager;
    return SparqlParser::parseQuery(
        &encodedIriManager, ad_utility::testing::makeAllocator(),
        absl::StrCat("PREFIX geo: <http://www.opengis.net/ont/geosparql#> "
                     "PREFIX geof: <http://www.opengis.net/def/function/"
                     "geosparql/> PREFIX ql: <",
                     QLEVER_INTERNAL_PREFIX_URL,
                     "> SELECT * { ?s geo:asWKT ?g ", body, " }"));
  };
  auto valid = "\"LINESTRING(1 2, 3 4)\"^^geo:wktLiteral"s;
  auto empty = "\"LINESTRING EMPTY\"^^geo:wktLiteral"s;
  auto invalid = "\"LINESTRING(1 2, 3 a)\"^^geo:wktLiteral"s;
  auto invalidPoint = "\"POINT(1 a)\"^^geo:wktLiteral"s;
  auto fails = ::testing::HasSubstr("Invalid WKT literal");
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::throwOnInvalidWkt_>(true);

  // With `throw-on-invalid-wkt`, inline WKT literals passed to a geo function
  // directly or via `VALUES` in the same group are parsed strictly.
  for (const auto& wkt : {valid, empty}) {
    EXPECT_NO_THROW(
        parse(absl::StrCat("FILTER geof:sfIntersects(?g, ", wkt, ")")));
    EXPECT_NO_THROW(parse(absl::StrCat("VALUES ?p { ", wkt,
                                       " } FILTER geof:sfIntersects(?g, ?p)")));
  }
  for (const auto& wkt : {invalid, invalidPoint}) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse(absl::StrCat("FILTER geof:sfIntersects(?g, ", wkt, ")")), fails);
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse(absl::StrCat("BIND(geof:metricArea(", wkt, ") AS ?a)")), fails);
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse(absl::StrCat("BIND(ql:simplifyGeometry(", wkt, ", 1) AS ?a)")),
        fails);
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse(absl::StrCat("BIND(ql:envelopeLowerLeft(", wkt, ") AS ?a)")),
        fails);
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse(absl::StrCat("VALUES ?p { ", wkt,
                           " } FILTER geof:sfIntersects(?g, ?p)")),
        fails);
    AD_EXPECT_THROW_WITH_MESSAGE(
        parse(absl::StrCat("VALUES (?x ?p) { (1 ", wkt,
                           ") } BIND(geof:distance(?g, ?p) AS ?d)")),
        fails);

    // Invalid WKT literals that are not passed to a geo function are allowed.
    EXPECT_NO_THROW(parse(absl::StrCat("BIND(", wkt, " AS ?p)")));
    EXPECT_NO_THROW(parse(absl::StrCat("BIND(STR(", wkt, ") AS ?p)")));
    EXPECT_NO_THROW(parse(absl::StrCat("VALUES ?p { ", wkt, " }")));
    EXPECT_NO_THROW(parse(absl::StrCat("VALUES ?p { ", wkt,
                                       " } FILTER geof:sfIntersects(?g, ?q)")));
    // The `VALUES` must be in the same group as the geo function.
    EXPECT_NO_THROW(parse(absl::StrCat(
        "{ VALUES ?p { ", wkt, " } } FILTER geof:sfIntersects(?g, ?p)")));
  }

  // Arguments that are not WKT literals (a plain string, a literal of another
  // datatype, a nested expression, `UNDEF` or an IRI in a `VALUES` clause) are
  // not checked.
  EXPECT_NO_THROW(parse("FILTER geof:sfIntersects(?g, \"not wkt\")"));
  EXPECT_NO_THROW(parse(
      "FILTER geof:sfIntersects(?g, \"not wkt\"^^<http://example.org/dt>)"));
  EXPECT_NO_THROW(parse("BIND(geof:metricLength(geof:envelope(?g)) AS ?a)"));
  EXPECT_NO_THROW(
      parse("VALUES ?p { UNDEF <x> } FILTER geof:sfIntersects(?g, ?p)"));

  // Without `throw-on-invalid-wkt` (the default), invalid inline WKT literals
  // are no error during parsing (the geo functions evaluate to UNDEF instead).
  auto cleanupOff =
      setRuntimeParameterForTest<&RuntimeParameters::throwOnInvalidWkt_>(false);
  EXPECT_NO_THROW(
      parse(absl::StrCat("FILTER geof:sfIntersects(?g, ", invalid, ")")));
  EXPECT_NO_THROW(parse(absl::StrCat("VALUES ?p { ", invalid,
                                     " } FILTER geof:sfIntersects(?g, ?p)")));
}

// Helpers for the tests of the limits on the nesting depth and on the lengths
// of chains below.
namespace limitTests {
// Parse the given query or update (with the prefix `:` defined).
auto parseSparql = [](std::string_view query) {
  EncodedIriManager encodedIriManager;
  return SparqlParser::parseQuery(&encodedIriManager,
                                  ad_utility::testing::makeAllocator(),
                                  absl::StrCat("PREFIX : <http://x/> ", query));
};
auto parseSparqlUpdate = [](std::string_view update) {
  EncodedIriManager encodedIriManager;
  ad_utility::BlankNodeManager blankNodeManager;
  return SparqlParser::parseUpdate(
      &blankNodeManager, &encodedIriManager,
      ad_utility::testing::makeAllocator(),
      absl::StrCat("PREFIX : <http://x/> ", update));
};

// `s`, repeated `n` times.
std::string repeat(std::string_view s, size_t n) {
  std::string result;
  result.reserve(s.size() * n);
  for (size_t i = 0; i < n; ++i) {
    result.append(s);
  }
  return result;
}

// `open`, repeated `n` times, then `inner`, then `close`, repeated `n` times.
std::string nested(std::string_view open, std::string_view inner,
                   std::string_view close, size_t n) {
  return absl::StrCat(repeat(open, n), inner, repeat(close, n));
}

// `n` copies of `operand`, separated by `op`.
std::string chain(std::string_view operand, std::string_view op, size_t n) {
  return absl::StrCat(operand, repeat(absl::StrCat(op, operand), n - 1));
}

// A query with the given expression in a `BIND`.
std::string bindQuery(std::string_view expression) {
  return absl::StrCat("SELECT * { BIND(", expression, " AS ?x) }");
}

// Expect that the given expression throws an `InvalidSparqlQueryException`
// with a message that matches the given matcher.
#define EXPECT_PARSE_ERROR(expression, matcher)              \
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(expression, matcher, \
                                        InvalidSparqlQueryException)
}  // namespace limitTests

// Test that input which is nested more deeply than `sparql-max-nesting-depth`
// is rejected with a parse error (without the limit, such input overflows the
// stack in the parser or in the visitor).
TEST(SparqlParser, nestingDepthLimit) {
  using namespace limitTests;
  auto tooDeep = ::testing::HasSubstr("is deeper than the maximum of");

  // With the default limit, a moderate nesting of each kind is fine.
  size_t n = 20;
  EXPECT_NO_THROW(parseSparql("SELECT * " + nested("{", " ?s ?p ?o ", "}", n)));
  EXPECT_NO_THROW(parseSparql(bindQuery(nested("(", "1", ")", n))));
  EXPECT_NO_THROW(parseSparql(bindQuery(nested("STR(", "1", ")", n))));
  EXPECT_NO_THROW(
      parseSparql("SELECT * { ?s ?p ?o " +
                  nested("FILTER NOT EXISTS { ?s ?p ?o ", "", "}", n) + "}"));
  EXPECT_NO_THROW(
      parseSparql("SELECT * { ?s " + nested("(", ":p", ")", n) + " ?o }"));
  EXPECT_NO_THROW(
      parseSparql("SELECT * { ?s :p " + nested("[ :p ", "?o", " ]", n) + " }"));
  EXPECT_NO_THROW(
      parseSparql("SELECT * { ?s :p " + nested("(", "?o", ")", n) + " }"));

  // With the default limit, a deep nesting of each kind is rejected. The first
  // three have the depths for which the server crashed without the limit.
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * " + nested("{", " ?s ?p ?o ", "}", 1000)), tooDeep);
  EXPECT_PARSE_ERROR(parseSparql(bindQuery(nested("(", "1", ")", 5000))),
                     tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * { ?s ?p ?o " +
                  nested("FILTER NOT EXISTS { ?s ?p ?o ", "", "}", 600) + "}"),
      tooDeep);
  n = 1000;
  EXPECT_PARSE_ERROR(parseSparql(bindQuery(nested("STR(", "1", ")", n))),
                     tooDeep);
  EXPECT_PARSE_ERROR(parseSparql(bindQuery(nested("!(", "true", ")", n))),
                     tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * { ?s ?p ?o " +
                  nested("OPTIONAL { ?s ?p ?o ", "", "}", n) + "}"),
      tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * " + nested("{ SELECT * ", "{ ?s ?p ?o }", "}", n)),
      tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * { ?s " + nested("(", ":p", ")", n) + " ?o }"),
      tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * { ?s :p " + nested("[ :p ", "?o", " ]", n) + " }"),
      tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * { ?s :p " + nested("(", "?o", ")", n) + " }"),
      tooDeep);
  EXPECT_PARSE_ERROR(parseSparql("SELECT * { ?s :p " +
                                 nested("<<( :s :p ", ":o", " )>>", n) + " }"),
                     tooDeep);
  EXPECT_PARSE_ERROR(
      parseSparql("CONSTRUCT { ?s :p " + nested("[ :p ", "?o", " ]", n) +
                  " } WHERE { ?s ?p ?o }"),
      tooDeep);
  EXPECT_PARSE_ERROR(parseSparqlUpdate("INSERT DATA { :s :p " +
                                       nested("[ :p ", "1", " ]", n) + " }"),
                     tooDeep);

  // The limit is exact and follows the runtime parameter (the group graph
  // patterns are the only nested constructs in these queries).
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::sparqlMaxNestingDepth_>(7);
  EXPECT_NO_THROW(parseSparql("SELECT * " + nested("{", " ?s ?p ?o ", "}", 7)));
  EXPECT_PARSE_ERROR(
      parseSparql("SELECT * " + nested("{", " ?s ?p ?o ", "}", 8)),
      ::testing::HasSubstr("is deeper than the maximum of 7 levels"));

  // Groups next to each other do not add up, and the limit is also exact for
  // a group that comes after groups that have already been left.
  std::string siblings = repeat("{ ?s ?p ?o } ", 20);
  auto deep = [](size_t n) { return nested("{", " ?s ?p ?o ", "}", n); };
  EXPECT_NO_THROW(parseSparql(
      absl::StrCat("SELECT * { ", siblings, deep(6), siblings, deep(6), " }")));
  EXPECT_PARSE_ERROR(
      parseSparql(absl::StrCat("SELECT * { ", siblings, deep(6), siblings,
                               deep(7), " }")),
      ::testing::HasSubstr("is deeper than the maximum of 7 levels"));
}

// Test that the pattern of a named subquery counts for the nesting depth where
// it is included (each `INCLUDE` is replaced by that pattern, so a chain of
// named subqueries gives a deeply nested pattern, although the input is not).
TEST(SparqlParser, nestingDepthLimitWithInclude) {
  using namespace limitTests;
  // A chain of `n + 1` named subqueries, each of which includes the previous
  // one, and a query that includes the last one.
  auto includeChain = [](size_t n) {
    std::string query = "WITH %a0 AS { ?s ?p ?o } ";
    for (size_t i = 1; i <= n; ++i) {
      absl::StrAppend(&query, "WITH %a", i, " AS { { SELECT ?s { INCLUDE %a",
                      i - 1, " } } } ");
    }
    absl::StrAppend(&query, "SELECT * { { SELECT ?s { INCLUDE %a", n, " } } }");
    return query;
  };
  auto tooDeepWithInclude = ::testing::HasSubstr(
      "included, the nesting of group graph patterns is deeper than the "
      "maximum of 23 levels");

  // The first named subquery has one level, each further one adds two levels,
  // and so does the query around the last `INCLUDE`.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::sparqlMaxNestingDepth_>(
          23);
  EXPECT_NO_THROW(parseSparql(includeChain(10)));
  EXPECT_PARSE_ERROR(parseSparql(includeChain(11)), tooDeepWithInclude);
  EXPECT_PARSE_ERROR(parseSparql(includeChain(1000)), tooDeepWithInclude);
}

// Test that the chains of `UNION`s and of alternatives of a property path in
// the pattern of a named subquery count for the limit on these chains where
// the pattern is included (see the previous test).
TEST(SparqlParser, unionChainLimitWithInclude) {
  using namespace limitTests;
  // A chain of `n + 1` named subqueries, where the first one has a property
  // path with three alternatives, and each further one is a `UNION` of the
  // previous one and two other patterns. The query includes the last one.
  auto includeChain = [](size_t n) {
    std::string query = "WITH %a0 AS { ?s :p|:q|:r ?o } ";
    for (size_t i = 1; i <= n; ++i) {
      absl::StrAppend(&query, "WITH %a", i, " AS { { SELECT ?s { INCLUDE %a",
                      i - 1, " } } UNION { ?s ?p ?o } UNION { ?s ?p ?o } } ");
    }
    absl::StrAppend(&query, "SELECT * { { SELECT ?s { INCLUDE %a", n, " } } }");
    return query;
  };

  // Each named subquery adds three operands.
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::queryExecutionTreeMaxDepth_>(33);
  EXPECT_NO_THROW(parseSparql(includeChain(10)));
  EXPECT_PARSE_ERROR(
      parseSparql(includeChain(11)),
      ::testing::HasSubstr("included, the chains of `UNION`s and of "
                           "alternatives of a property path that are nested in "
                           "each other have more than the maximum of 33 "
                           "operands in total"));
}

// Test that the triples of a graph pattern and of a `CONSTRUCT` template with
// very many subjects are parsed in the order of the input (the grammar rules
// for both are loops, so the stack does not limit the number of subjects).
TEST(SparqlParser, manySubjectsInTriplesBlockAndConstructTemplate) {
  using namespace limitTests;
  // One triple for each of the subjects `:s0`, `:s1`, ..., each followed by a
  // dot.
  size_t numSubjects = 20'000;
  std::string triples;
  for (size_t i = 0; i < numSubjects; ++i) {
    absl::StrAppend(&triples, ":s", i, " :p ?o . ");
  }
  auto subject = [](size_t i) { return absl::StrCat("<http://x/s", i, ">"); };

  // The triples of a graph pattern become a single basic graph pattern.
  auto query = parseSparql("SELECT * { " + triples + "}");
  ASSERT_EQ(query.children().size(), 1u);
  const auto& block =
      std::get<parsedQuery::BasicGraphPattern>(query.children().at(0))._triples;
  ASSERT_EQ(block.size(), numSubjects);
  for (size_t i = 0; i < numSubjects; ++i) {
    ASSERT_EQ(block[i].s_.toString(), subject(i));
  }

  // The same for the triples of a `CONSTRUCT` template.
  query = parseSparql("CONSTRUCT { " + triples + "} WHERE { ?s ?p ?o }");
  const auto& templateTriples = query.constructClause().triples_;
  ASSERT_EQ(templateTriples.size(), numSubjects);
  for (size_t i = 0; i < numSubjects; ++i) {
    ASSERT_EQ(templateTriples[i][0].toSparql(), subject(i));
  }

  // In both, the dot after the last triple is optional, and two dots in a row
  // are a parse error (also at the end).
  auto anyParseError = ::testing::_;
  using Form = std::pair<std::string_view, std::string_view>;
  for (const Form& form :
       {Form{"SELECT * { ", " }"}, Form{"CONSTRUCT { ", " } WHERE {}"}}) {
    auto parse = [&form](std::string_view triples) {
      return parseSparql(absl::StrCat(form.first, triples, form.second));
    };
    EXPECT_NO_THROW(parse("?a ?b ?c"));
    EXPECT_NO_THROW(parse("?a ?b ?c ."));
    EXPECT_NO_THROW(parse("?a ?b ?c . ?d ?e ?f"));
    EXPECT_NO_THROW(parse("?a ?b ?c . ?d ?e ?f ."));
    EXPECT_PARSE_ERROR(parse("?a ?b ?c . ."), anyParseError);
    EXPECT_PARSE_ERROR(parse("?a ?b ?c . . ?d ?e ?f"), anyParseError);
    EXPECT_PARSE_ERROR(parse(". ?a ?b ?c"), anyParseError);
  }
}

// Test that an expression with more than `sparql-max-operands-per-expression`
// operands in its chains of binary operators is rejected with a parse error
// (such a chain becomes an expression tree with one level for each operand).
TEST(SparqlParser, operandsPerExpressionLimit) {
  using namespace limitTests;
  auto tooManyOperands = ::testing::HasSubstr(
      "with more than the maximum of 100 operands in total");

  // With the default limit, the number of operands for which the server
  // crashed without the limit is rejected.
  EXPECT_PARSE_ERROR(parseSparql(bindQuery(chain("1", "+", 200'000))),
                     ::testing::HasSubstr("with more than the maximum of"));

  // The limit is exact for each of the binary operators.
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::sparqlMaxOperandsPerExpression_>(100);
  for (std::string_view op : {"+", " + ", " - ", "*", "/"}) {
    EXPECT_NO_THROW(parseSparql(bindQuery(chain("1", op, 100))));
    EXPECT_PARSE_ERROR(parseSparql(bindQuery(chain("1", op, 101))),
                       tooManyOperands);
  }
  for (std::string_view op : {"||", "&&"}) {
    EXPECT_NO_THROW(parseSparql(bindQuery(chain("?a = 1", op, 100))));
    EXPECT_PARSE_ERROR(parseSparql(bindQuery(chain("?a = 1", op, 101))),
                       tooManyOperands);
  }

  // A chain inside of a chain counts with both lengths (the outer chain has
  // the inner chain and the `2`s as operands).
  auto nestedChains = [](size_t numInner, size_t numOuter) {
    return bindQuery(absl::StrCat("(", chain("1", "+", numInner), ")*",
                                  chain("2", "*", numOuter - 1)));
  };
  EXPECT_NO_THROW(parseSparql(nestedChains(50, 50)));
  EXPECT_PARSE_ERROR(parseSparql(nestedChains(51, 50)), tooManyOperands);
  EXPECT_PARSE_ERROR(parseSparql(nestedChains(50, 51)), tooManyOperands);

  // Two chains next to each other count separately.
  EXPECT_NO_THROW(parseSparql(
      absl::StrCat("SELECT * { BIND(", chain("1", "+", 100), " AS ?x) BIND(",
                   chain("1", "+", 100), " AS ?y) }")));

  // Long lists that are not chains of binary operators are not limited.
  EXPECT_NO_THROW(parseSparql("SELECT * { ?s ?p ?o FILTER (?o IN (" +
                              chain("1", ", ", 10'000) + ")) }"));
  EXPECT_NO_THROW(parseSparql("SELECT * { VALUES ?x { " +
                              chain("1", " ", 10'000) + " } }"));
}

// Test that a chain of `UNION`s or of alternatives of a property path with more
// than `query-execution-tree-max-depth` operands is rejected with a parse error
// (such a chain becomes a tree of `Union`s with one level for each operand).
TEST(SparqlParser, unionChainLimit) {
  using namespace limitTests;
  auto tooManyOperands = ::testing::HasSubstr(
      "have more than the maximum of 100 operands in total");
  auto unionChain = [](size_t n) {
    return "{ " + chain("{ ?s ?p ?o }", " UNION ", n) + " }";
  };
  auto pathQuery = [](std::string_view path) {
    return absl::StrCat("SELECT * { ?s ", path, " ?o }");
  };
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::queryExecutionTreeMaxDepth_>(100);

  // The limit is exact for both kinds of chains.
  EXPECT_NO_THROW(parseSparql("SELECT * " + unionChain(100)));
  EXPECT_PARSE_ERROR(parseSparql("SELECT * " + unionChain(101)),
                     tooManyOperands);
  EXPECT_NO_THROW(parseSparql(pathQuery(chain(":p", "|", 100))));
  EXPECT_PARSE_ERROR(parseSparql(pathQuery(chain(":p", "|", 101))),
                     tooManyOperands);

  // A chain inside of a chain counts with both lengths.
  EXPECT_NO_THROW(parseSparql(absl::StrCat(
      "SELECT * { ", unionChain(50), repeat(" UNION { ?s ?p ?o }", 49), " }")));
  EXPECT_PARSE_ERROR(
      parseSparql(absl::StrCat("SELECT * { ", unionChain(51),
                               repeat(" UNION { ?s ?p ?o }", 49), " }")),
      tooManyOperands);
  auto nestedAlternatives = [](size_t numInner, size_t numOuter) {
    return absl::StrCat("(", chain(":p", "|", numInner), ")/:q|",
                        chain(":p", "|", numOuter - 1));
  };
  EXPECT_NO_THROW(parseSparql(pathQuery(nestedAlternatives(50, 50))));
  EXPECT_PARSE_ERROR(parseSparql(pathQuery(nestedAlternatives(51, 50))),
                     tooManyOperands);

  // The alternatives of a property path inside of a chain of `UNION`s count
  // together with the operands of that chain.
  auto pathInUnion = [](size_t numAlternatives, size_t numUnionOperands) {
    return absl::StrCat(
        "SELECT * { { ?s ", chain(":p", "|", numAlternatives), " ?o }",
        repeat(" UNION { ?s ?p ?o }", numUnionOperands - 1), " }");
  };
  EXPECT_NO_THROW(parseSparql(pathInUnion(50, 50)));
  EXPECT_PARSE_ERROR(parseSparql(pathInUnion(51, 50)), tooManyOperands);

  // Two chains next to each other count separately.
  EXPECT_NO_THROW(parseSparql(pathQuery(absl::StrCat(
      "(", chain(":p", "|", 100), ")/(", chain(":p", "|", 100), ")"))));
}

// Test that a negated property set with more elements than
// `sparql-max-operands-per-expression` is rejected with a parse error (such a
// set becomes a filter with a chain of `&&` with one operand for each element).
TEST(SparqlParser, negatedPropertySetLimit) {
  using namespace limitTests;
  auto negatedSetQuery = [](size_t n) {
    return absl::StrCat("SELECT * { ?s !(", chain(":p", "|", n), ") ?o }");
  };
  auto cleanup = setRuntimeParameterForTest<
      &RuntimeParameters::sparqlMaxOperandsPerExpression_>(100);

  EXPECT_NO_THROW(parseSparql(negatedSetQuery(100)));
  EXPECT_PARSE_ERROR(
      parseSparql(negatedSetQuery(101)),
      ::testing::HasSubstr("A negated property set has more than the maximum "
                           "of 100 elements"));
}

// Test that a language filter with very many languages is kept as a filter
// (the optimized form is a `UNION` or a property path with one level for each
// language).
TEST(SparqlParser, languageFilterWithManyLanguages) {
  using namespace limitTests;
  std::string languages;
  for (size_t i = 0; i < 10'000; ++i) {
    absl::StrAppend(&languages, i == 0 ? "" : ", ", "\"x", i, "\"");
  }

  // The first triple would give a property path, the second one a `UNION`.
  for (std::string_view triple : {"?s :p ?l", "?l :p ?o"}) {
    auto query = parseSparql(absl::StrCat(
        "SELECT * { ", triple, " FILTER (LANG(?l) IN (", languages, ")) }"));
    const auto& pattern = query._rootGraphPattern;
    EXPECT_EQ(pattern._filters.size(), 1u);
    EXPECT_EQ(pattern._graphPatterns.size(), 1u);
  }
}
#undef EXPECT_PARSE_ERROR
