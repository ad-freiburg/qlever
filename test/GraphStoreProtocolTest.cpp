// Copyright 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#include <gmock/gmock.h>

#include "./ServerTestHelpers.h"
#include "./parser/SparqlAntlrParserTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/HttpRequestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "engine/GraphStoreProtocol.h"
#include "parser/SparqlParserHelpers.h"
#include "util/ParsedQueryTestHelpers.h"

namespace m = matchers;
using namespace ad_utility::testing;
using namespace ad_utility::url_parser::sparqlOperation;

using Var = Variable;
using TC = TripleComponent;

namespace {
// A matcher that matches a ParsedQuery that is an updated that deletes all
// triples from the given `graph`.
auto ClearGraph = [](ad_utility::triple_component::Iri graph)
    -> testing::Matcher<const ParsedQuery&> {
  return m::UpdateClause(
      m::GraphUpdate({{Var("?s"), Var("?p"), Var("?o"),
                       SparqlTripleSimpleWithGraph::Graph{graph}}},
                     {}),
      m::GraphPattern(m::GroupGraphPatternWithGraph(
          graph, m::Triples({SparqlTriple(TC(Var{"?s"}), Var{"?p"},
                                          TC(Var{"?o"}))}))));
};

auto HasMiddleware =
    AD_FIELD(ParsedQuery, responseMiddleware_, testing::NotNull());

auto GetGraph = [](ad_utility::triple_component::Iri graph) {
  return m::ConstructQuery(
      {{Var{"?s"}, Var{"?p"}, Var{"?o"}}},
      m::GraphPattern(m::GroupGraphPatternWithGraph(
          std::move(graph), m::Triples({SparqlTriple(TC(Var{"?s"}), Var{"?p"},
                                                     TC(Var{"?o"}))}))));
};

auto lit = ad_utility::testing::tripleComponentLiteral;
}  // namespace

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, transformPostAndTsop) {
  auto runTests = [](auto transform, bool isInsertion) {
    std::vector<SparqlTripleSimpleWithGraph> defaultGraph{
        {iri("<a>"), iri("<b>"), iri("<c>"), std::monostate{}}};
    std::vector<SparqlTripleSimpleWithGraph> graph{
        {iri("<a>"), iri("<b>"), iri("<c>"), iri("<bar>")}};
    std::vector<SparqlTripleSimpleWithGraph> empty{};
    EXPECT_THAT(
        transform(makePostRequest("/?default", "text/turtle", "<a> <b> <c> ."),
                  DEFAULT{}),
        testing::AllOf(
            testing::Not(HasMiddleware),
            m::UpdateClause(m::GraphUpdate(isInsertion ? empty : defaultGraph,
                                           isInsertion ? defaultGraph : empty),
                            m::GraphPattern())));
    EXPECT_THAT(
        transform(makePostRequest("/?default", "application/n-triples",
                                  "<a> <b> <c> ."),
                  DEFAULT{}),
        testing::AllOf(
            testing::Not(HasMiddleware),
            m::UpdateClause(m::GraphUpdate(isInsertion ? empty : defaultGraph,
                                           isInsertion ? defaultGraph : empty),
                            m::GraphPattern())));
    EXPECT_THAT(
        transform(makePostRequest("/?graph=bar", "application/n-triples",
                                  "<a> <b> <c> ."),
                  iri("<bar>")),
        testing::AllOf(
            testing::Not(HasMiddleware),
            m::UpdateClause(m::GraphUpdate(isInsertion ? empty : graph,
                                           isInsertion ? graph : empty),
                            m::GraphPattern())));
    AD_EXPECT_THROW_WITH_MESSAGE(
        transform(
            ad_utility::testing::makePostRequest(
                "/?default", "application/sparql-results+xml", "<foo></foo>"),
            DEFAULT{}),
        testing::HasSubstr(
            "Mediatype \"application/sparql-results+xml\" is not supported for "
            "SPARQL Graph Store HTTP Protocol in QLever."));
    // This results in an HTTP status 204 which must have an empty response
    // body.
    AD_EXPECT_THROW_WITH_MESSAGE(transform(ad_utility::testing::makePostRequest(
                                               "/?default", "text/turtle", ""),
                                           DEFAULT{}),
                                 testing::StrEq(""));
    // `application/n-quads` is a recognized `MediaType`, but not one that is
    // supported for the SPARQL Graph Store HTTP Protocol (which only accepts
    // graph-less RDF: turtle or N-Triples).
    AD_EXPECT_THROW_WITH_MESSAGE(
        transform(ad_utility::testing::makePostRequest(
                      "/?default", "application/n-quads", "<a> <b> <c> <d> ."),
                  DEFAULT{}),
        testing::HasSubstr(
            "Mediatype \"application/n-quads\" is not supported for "
            "SPARQL Graph Store HTTP Protocol in QLever."));
    AD_EXPECT_THROW_WITH_MESSAGE(
        transform(ad_utility::testing::makePostRequest(
                      "/?default", "application/this-media-type-does-not-exist",
                      "fantasy"),
                  DEFAULT{}),
        testing::HasSubstr(
            "Not a single media type known to this parser was "
            "detected in \"application/this-media-type-does-not-exist\"."));
    AD_EXPECT_THROW_WITH_MESSAGE(
        transform(ad_utility::testing::makePostRequest(
                      "/?default", "application/unknown", "fantasy"),
                  DEFAULT{}),
        testing::HasSubstr("Not a single media type known to this parser was "
                           "detected in \"application/unknown\"."));
  };

  auto index = ad_utility::testing::makeTestIndex(TestIndexConfig{});
  runTests(
      [&index](http::request<http::string_body> request, GraphOrDefault graph) {
        return GraphStoreProtocol::transformPost(request, graph, index,
                                                 makeAllocator());
      },
      true);
  runTests(
      [&index](http::request<http::string_body> request, GraphOrDefault graph) {
        return GraphStoreProtocol::transformTsop(request, graph, index,
                                                 makeAllocator());
      },
      false);
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, transformGet) {
  auto expectTransformGet =
      [](const GraphOrDefault& graph,
         const testing::Matcher<const ParsedQuery&>& matcher,
         ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(l);
        EXPECT_THAT(GraphStoreProtocol::transformGet(graph, encodedIriManager(),
                                                     makeAllocator()),
                    matcher);
      };
  expectTransformGet(
      DEFAULT{},
      m::ConstructQuery({{Var{"?s"}, Var{"?p"}, Var{"?o"}}},
                        m::GraphPattern(matchers::Triples({SparqlTriple(
                            TC(Var{"?s"}), Var{"?p"}, TC(Var{"?o"}))}))));
  expectTransformGet(iri("<foo>"), GetGraph(iri("<foo>")));
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, transformPut) {
  auto index = ad_utility::testing::makeTestIndex(TestIndexConfig{});
  auto expectTransformPut = CPP_template_lambda(&index)(typename RequestT)(
      const RequestT& request, const GraphOrDefault& graph,
      const testing::Matcher<const ParsedQuery&>& dropMatcher,
      const testing::Matcher<const ParsedQuery&>& insertMatcher,
      ad_utility::source_location l = AD_CURRENT_SOURCE_LOC())(
      requires ad_utility::httpUtils::HttpRequest<RequestT>) {
    auto trace = generateLocationTrace(l);
    EXPECT_THAT(GraphStoreProtocol::transformPut(request, graph, index,
                                                 makeAllocator()),
                testing::ElementsAre(testing::AllOf(dropMatcher, HasMiddleware),
                                     insertMatcher));
  };

  expectTransformPut(
      makePostRequest("/?default", "text/turtle", "<a> <b> <c> ."), DEFAULT{},
      ClearGraph(iri(DEFAULT_GRAPH_IRI)),
      m::UpdateClause(m::GraphUpdate({}, {{iri("<a>"), iri("<b>"), iri("<c>"),
                                           std::monostate{}}}),
                      m::GraphPattern()));
  expectTransformPut(
      makePostRequest("/?default", "application/n-triples", "<a> <b> <c> ."),
      DEFAULT{}, ClearGraph(iri(DEFAULT_GRAPH_IRI)),
      m::UpdateClause(m::GraphUpdate({}, {{iri("<a>"), iri("<b>"), iri("<c>"),
                                           std::monostate{}}}),
                      m::GraphPattern()));
  expectTransformPut(
      makePostRequest("/?graph=bar", "application/n-triples", "<a> <b> <c> ."),
      iri("<bar>"), ClearGraph(iri("<bar>")),
      m::UpdateClause(m::GraphUpdate({}, {{iri("<a>"), iri("<b>"), iri("<c>"),
                                           iri("<bar>")}}),
                      m::GraphPattern()));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformPut(
          ad_utility::testing::makeRequest(http::verb::put, "/?default"),
          DEFAULT{}, index, makeAllocator()),
      testing::HasSubstr("Mediatype empty or not set."));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformPut(
          ad_utility::testing::makePostRequest(
              "/?default", "application/sparql-results+xml", ""),
          DEFAULT{}, index, makeAllocator()),
      testing::HasSubstr(
          "Mediatype \"application/sparql-results+xml\" is not supported for "
          "SPARQL Graph Store HTTP Protocol in QLever."));
  // `application/n-quads` is a recognized `MediaType`, but not one that is
  // supported for the SPARQL Graph Store HTTP Protocol (which only accepts
  // graph-less RDF: turtle or N-Triples).
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformPut(
          ad_utility::testing::makePostRequest(
              "/?default", "application/n-quads", "<a> <b> <c> <d> ."),
          DEFAULT{}, index, makeAllocator()),
      testing::HasSubstr(
          "Mediatype \"application/n-quads\" is not supported for "
          "SPARQL Graph Store HTTP Protocol in QLever."));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformPut(
          ad_utility::testing::makePostRequest(
              "/?default", "application/this-media-type-does-not-exist",
              "fantasy"),
          DEFAULT{}, index, makeAllocator()),
      testing::HasSubstr(
          "Not a single media type known to this parser was "
          "detected in \"application/this-media-type-does-not-exist\"."));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformPut(
          ad_utility::testing::makePostRequest(
              "/?default", "application/unknown", "fantasy"),
          DEFAULT{}, index, makeAllocator()),
      testing::HasSubstr("Not a single media type known to this parser was "
                         "detected in \"application/unknown\"."));
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, transformDelete) {
  auto index = ad_utility::testing::makeTestIndex(TestIndexConfig{});
  auto expectTransformDelete =
      [&index](const GraphOrDefault& graph,
               const testing::Matcher<const ParsedQuery&>& matcher,
               ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(l);
        EXPECT_THAT(
            GraphStoreProtocol::transformDelete(graph, index, makeAllocator()),
            matcher);
      };
  expectTransformDelete(DEFAULT{}, ClearGraph(iri(DEFAULT_GRAPH_IRI)));
  expectTransformDelete(iri("<foo>"), ClearGraph(iri("<foo>")));
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, transformGraphStoreProtocol) {
  auto index = ad_utility::testing::makeTestIndex(TestIndexConfig{});
  EXPECT_THAT(GraphStoreProtocol::transformGraphStoreProtocol(
                  GraphStoreOperation{DEFAULT{}},
                  ad_utility::testing::makeGetRequest("/?default"), index,
                  makeAllocator()),
              testing::ElementsAre(m::ConstructQuery(
                  {{Var{"?s"}, Var{"?p"}, Var{"?o"}}},
                  m::GraphPattern(matchers::Triples({SparqlTriple(
                      TC(Var{"?s"}), Var{"?p"}, TC(Var{"?o"}))})))));
  EXPECT_THAT(
      GraphStoreProtocol::transformGraphStoreProtocol(
          GraphStoreOperation{DEFAULT{}},
          ad_utility::testing::makePostRequest(
              "/?default", "application/n-triples", "<foo> <bar> <baz> ."),
          index, makeAllocator()),
      testing::ElementsAre(m::UpdateClause(
          m::GraphUpdate({}, {{iri("<foo>"), iri("<bar>"), iri("<baz>"),
                               std::monostate{}}}),
          m::GraphPattern())));
  EXPECT_THAT(GraphStoreProtocol::transformGraphStoreProtocol(
                  GraphStoreOperation{DEFAULT{}},
                  ad_utility::testing::makeRequest(
                      "TSOP", "/?default",
                      {{http::field::content_type, "application/n-triples"}},
                      "<foo> <bar> <baz> ."),
                  index, makeAllocator()),
              testing::ElementsAre(m::UpdateClause(
                  m::GraphUpdate({{iri("<foo>"), iri("<bar>"), iri("<baz>"),
                                   std::monostate{}}},
                                 {}),
                  m::GraphPattern())));
  EXPECT_THAT(
      GraphStoreProtocol::transformGraphStoreProtocol(
          GraphStoreOperation{iri("<foo>")},
          ad_utility::testing::makeRequest(http::verb::delete_, "/?graph=foo"),
          index, makeAllocator()),
      testing::ElementsAre(ClearGraph(iri("<foo>"))));
  EXPECT_THAT(
      GraphStoreProtocol::transformGraphStoreProtocol(
          GraphStoreOperation{iri("<foo>")},
          ad_utility::testing::makeRequest(
              http::verb::put, "/?graph=foo",
              {{http::field::content_type, "text/turtle"}}, "<a> <b> <c>"),
          index, makeAllocator()),
      testing::ElementsAre(
          ClearGraph(iri("<foo>")),
          m::UpdateClause(m::GraphUpdate({}, {{iri("<a>"), iri("<b>"),
                                               iri("<c>"), iri("<foo>")}}),
                          m::GraphPattern())));
  EXPECT_THAT(GraphStoreProtocol::transformGraphStoreProtocol(
                  GraphStoreOperation{iri("<foo>")},
                  ad_utility::testing::makeRequest(http::verb::head,
                                                   "/?graph=foo", {}, ""),
                  index, makeAllocator()),
              testing::ElementsAre(
                  testing::AllOf(GetGraph(iri("<foo>")), HasMiddleware)));
  auto expectUnsupportedMethod = [&index](const http::verb method,
                                          ad_utility::source_location l =
                                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    AD_EXPECT_THROW_WITH_MESSAGE(
        GraphStoreProtocol::transformGraphStoreProtocol(
            GraphStoreOperation{DEFAULT{}},
            ad_utility::testing::makeRequest(method, "/?default"), index,
            makeAllocator()),
        testing::HasSubstr(
            absl::StrCat(std::string{boost::beast::http::to_string(method)},
                         " in the SPARQL Graph Store HTTP Protocol")));
  };
  expectUnsupportedMethod(http::verb::patch);
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformGraphStoreProtocol(
          GraphStoreOperation{DEFAULT{}},
          ad_utility::testing::makeRequest(boost::beast::http::verb::connect,
                                           "/?default"),
          index, makeAllocator()),
      testing::HasSubstr("Unsupported HTTP method \"CONNECT\""));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::transformGraphStoreProtocol(
          GraphStoreOperation{DEFAULT{}},
          ad_utility::testing::makeRequest("PUMPKIN", "/?default"), index,
          makeAllocator()),
      testing::HasSubstr("Unsupported HTTP method \"PUMPKIN\""));
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, extractMediatype) {
  using enum http::field;
  auto makeRequest =
      [](const ad_utility::HashMap<http::field, std::string>& headers) {
        return ad_utility::testing::makeRequest(http::verb::get, "/", headers);
      };
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::extractMediatype(makeRequest({})),
      testing::HasSubstr("Mediatype empty or not set."));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::extractMediatype(makeRequest({{content_type, ""}})),
      testing::HasSubstr("Mediatype empty or not set."));
  EXPECT_THAT(GraphStoreProtocol::extractMediatype(
                  makeRequest({{content_type, "text/csv"}})),
              testing::Eq(ad_utility::MediaType::csv));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::extractMediatype(
          makeRequest({{content_type, "text/plain"}})),
      testing::HasSubstr("Mediatype \"text/plain\" is not supported for SPARQL "
                         "Graph Store HTTP Protocol in QLever."));
  EXPECT_THAT(GraphStoreProtocol::extractMediatype(
                  makeRequest({{content_type, "application/n-triples"}})),
              testing::Eq(ad_utility::MediaType::ntriples));
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, parseTriples) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::parseTriples("<a> <b> <c>",
                                       ad_utility::MediaType::json),
      testing::HasSubstr(
          "Mediatype \"application/json\" is not supported for SPARQL "
          "Graph Store HTTP Protocol in QLever."));
  const auto expectedTriples =
      std::vector<TurtleTriple>{{{iri("<a>")}, {iri("<b>")}, {iri("<c>")}}};
  EXPECT_THAT(GraphStoreProtocol::parseTriples("<a> <b> <c> .",
                                               ad_utility::MediaType::ntriples),
              testing::Eq(expectedTriples));
  EXPECT_THAT(GraphStoreProtocol::parseTriples("<a> <b> <c> .",
                                               ad_utility::MediaType::turtle),
              testing::Eq(expectedTriples));
  EXPECT_THAT(
      GraphStoreProtocol::parseTriples("", ad_utility::MediaType::ntriples),
      testing::Eq(std::vector<TurtleTriple>{}));
  AD_EXPECT_THROW_WITH_MESSAGE(
      GraphStoreProtocol::parseTriples("<a> <b>",
                                       ad_utility::MediaType::ntriples),
      testing::HasSubstr(" Parse error at byte position 7"));

  // With the runtime parameter `strict-iri-validation`, relative IRIs are
  // rejected (there is no base IRI).
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::strictIriValidation_>(
          true);
  for (auto mediaType :
       {ad_utility::MediaType::ntriples, ad_utility::MediaType::turtle}) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        GraphStoreProtocol::parseTriples("<a> <b> <c> .", mediaType),
        testing::HasSubstr("is not a valid IRI reference"));
  }
}

// _____________________________________________________________________________________________
// If the `TripleComponent` is a `ValueId` which is a `BlankNodeIndex` then
// `sub` must match on it.
MATCHER_P(IfBlankNode, sub, "") {
  if (arg.isId()) {
    auto id = arg.getId();
    if (id.getDatatype() == Datatype::BlankNodeIndex) {
      return testing::ExplainMatchResult(sub, id.getBlankNodeIndex(),
                                         result_listener);
    }
  }
  return true;
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, convertTriples) {
  auto index = ad_utility::testing::makeTestIndex(TestIndexConfig{});
  BlankNodeAdder bn{index.getBlankNodeManager()};
  auto expectConvert =
      [&bn](const GraphOrDefault& graph, std::vector<TurtleTriple>&& triples,
            const std::vector<SparqlTripleSimpleWithGraph>& expectedTriples,
            ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
        auto trace = generateLocationTrace(l);
        auto convertedTriples = GraphStoreProtocol::convertTriples(
            graph, std::move(triples), bn, makeAllocator());
        EXPECT_THAT(convertedTriples,
                    AD_FIELD(updateClause::UpdateTriples, triples_,
                             testing::ElementsAreArray(expectedTriples)));
        auto AllComponents =
            [](const testing::Matcher<const TripleComponent&>& sub)
            -> testing::Matcher<const SparqlTripleSimpleWithGraph&> {
          return testing::AllOf(AD_FIELD(SparqlTripleSimpleWithGraph, s_, sub),
                                AD_FIELD(SparqlTripleSimpleWithGraph, p_, sub),
                                AD_FIELD(SparqlTripleSimpleWithGraph, o_, sub));
        };
        auto BlankNodeContained = [](const LocalVocab& lv)
            -> testing::Matcher<const BlankNodeIndex&> {
          return testing::ResultOf(
              [&lv](const BlankNodeIndex& i) {
                return lv.isBlankNodeIndexContained(i);
              },
              testing::IsTrue());
        };
        EXPECT_THAT(
            convertedTriples,
            AD_FIELD(updateClause::UpdateTriples, triples_,
                     testing::Each(AllComponents(IfBlankNode(
                         BlankNodeContained(convertedTriples.localVocab_))))));
      };
  expectConvert(DEFAULT{}, {}, {});
  expectConvert(iri("<a>"), {}, {});
  expectConvert(DEFAULT{}, {{{iri("<a>")}, {iri("<b>")}, {iri("<c>")}}},
                {SparqlTripleSimpleWithGraph{iri("<a>"), iri("<b>"), iri("<c>"),
                                             std::monostate{}}});
  expectConvert(iri("<a>"), {}, {});
  expectConvert(
      iri("<a>"), {{{iri("<a>")}, {iri("<b>")}, TC(blankNode("_:u_a"))}},
      {SparqlTripleSimpleWithGraph{iri("<a>"), iri("<b>"),
                                   bn.getBlankNodeIndex("_:u_a"), iri("<a>")}});

  expectConvert(
      iri("<a>"),
      {{TC(blankNode("_:u_b")), {iri("<b>")}, iri("<c>")},
       {TC(blankNode("_:u_b")), {iri("<d>")}, iri("<e>")},
       {TC(blankNode("_:u_c")), {iri("<f>")}, iri("<g>")}},
      {SparqlTripleSimpleWithGraph{bn.getBlankNodeIndex("_:u_b"), iri("<b>"),
                                   iri("<c>"), iri("<a>")},
       SparqlTripleSimpleWithGraph{bn.getBlankNodeIndex("_:u_b"), iri("<d>"),
                                   iri("<e>"), iri("<a>")},
       SparqlTripleSimpleWithGraph{bn.getBlankNodeIndex("_:u_c"), iri("<f>"),
                                   iri("<g>"), iri("<a>")}});
}

// Test that the triples of a POST request count towards the memory limit of
// the allocator that is passed to `transformGraphStoreProtocol`. The memory of
// the result has to grow with the number of triples by at least the size of
// the triples.
TEST(GraphStoreProtocolTest, postAllocationsCountTowardsMemoryLimit) {
  auto index = makeTestIndex(TestIndexConfig{});
  auto memoryUsedByPost = [&index](size_t numTriples) {
    std::string body;
    for (size_t i = 0; i < numTriples; ++i) {
      absl::StrAppend(&body, "<http://example.org/s", i,
                      "> <http://example.org/p> \"o", i, "\" .\n");
    }
    auto allocator = makeAllocator(ad_utility::MemorySize::megabytes(100));
    const size_t memoryLeftBefore = allocator.amountMemoryLeft().getBytes();
    auto parsedQueries = GraphStoreProtocol::transformGraphStoreProtocol(
        GraphStoreOperation{DEFAULT{}},
        makePostRequest("/?default", "text/turtle", body), index, allocator);
    return memoryLeftBefore - allocator.amountMemoryLeft().getBytes();
  };
  constexpr size_t numSmall = 10;
  constexpr size_t numLarge = 1000;
  EXPECT_GE(memoryUsedByPost(numLarge),
            memoryUsedByPost(numSmall) +
                (numLarge - numSmall) * sizeof(SparqlTripleSimpleWithGraph));
}

// _____________________________________________________________________________________________
TEST(GraphStoreProtocolTest, EncodedIriManagerUsage) {
  // Create a simple index with default config for now
  auto index = ad_utility::testing::makeTestIndex(TestIndexConfig{});

  // Test transformPost with IRIs that would be encoded if the feature were
  // enabled
  auto expectTransformPost = CPP_template_lambda(&index)(typename RequestT)(
      const RequestT& request, const GraphOrDefault& graph,
      const testing::Matcher<const ParsedQuery&>& matcher,
      ad_utility::source_location l = AD_CURRENT_SOURCE_LOC())(
      requires ad_utility::httpUtils::HttpRequest<RequestT>) {
    auto trace = generateLocationTrace(l);
    EXPECT_THAT(GraphStoreProtocol::transformPost(request, graph, index,
                                                  makeAllocator()),
                matcher);
  };

  // Test with encodable IRIs - they should remain as IRIs since the index
  // doesn't have EncodedIriManager configured
  expectTransformPost(
      makePostRequest(
          "/?default", "text/turtle",
          "<http://example.org/123> <http://test.com/id/456> \"value\" ."),
      DEFAULT{},
      m::UpdateClause(
          m::GraphUpdate({}, {{iri("<http://example.org/123>"),
                               iri("<http://test.com/id/456>"),
                               lit("\"value\""), std::monostate{}}}),
          m::GraphPattern()));

  // Test with non-encodable IRIs
  expectTransformPost(
      makePostRequest(
          "/?default", "text/turtle",
          "<http://other.org/123> <http://different.com/456> \"value\" ."),
      DEFAULT{},
      m::UpdateClause(
          m::GraphUpdate({}, {{iri("<http://other.org/123>"),
                               iri("<http://different.com/456>"),
                               lit("\"value\""), std::monostate{}}}),
          m::GraphPattern()));

  // Test with multiple triples
  expectTransformPost(
      makePostRequest(
          "/?default", "text/turtle",
          "<http://example.org/111> <http://test.com/id/222> \"value1\" .\n"
          "<http://example.org/333> <http://test.com/id/444> \"value2\" ."),
      DEFAULT{},
      m::UpdateClause(
          m::GraphUpdate({}, {{iri("<http://example.org/111>"),
                               iri("<http://test.com/id/222>"),
                               lit("\"value1\""), std::monostate{}},
                              {iri("<http://example.org/333>"),
                               iri("<http://test.com/id/444>"),
                               lit("\"value2\""), std::monostate{}}}),
          m::GraphPattern()));

  // Test transformGet functionality
  auto getQuery = GraphStoreProtocol::transformGet(
      DEFAULT{}, encodedIriManager(), makeAllocator());
  EXPECT_EQ(getQuery._originalString,
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }");
  EXPECT_TRUE(
      std::holds_alternative<parsedQuery::ConstructClause>(getQuery._clause));

  // Test transformGet with specific graph IRI
  auto graphIri =
      ad_utility::triple_component::Iri::fromIriref("<http://example.org/123>");
  auto graphQuery = GraphStoreProtocol::transformGet(
      graphIri, encodedIriManager(), makeAllocator());
  EXPECT_THAT(
      graphQuery._originalString,
      testing::HasSubstr("GRAPH <http://example.org/123> { ?s ?p ?o }"));
}
