// Copyright 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "engine/GraphStoreProtocol.h"

#include "global/RuntimeParameters.h"
#include "parser/Tokenizer.h"
#include "util/UuidGenerator.h"
#include "util/http/beast.h"

// ____________________________________________________________________________
void GraphStoreProtocol::throwUnsupportedMediatype(
    const std::string_view& mediatype) {
  throw HttpError(
      boost::beast::http::status::unsupported_media_type,
      absl::StrCat(
          "Mediatype \"", mediatype,
          "\" is not supported for SPARQL Graph Store HTTP Protocol in QLever. "
          "Supported: ",
          toString(ad_utility::MediaType::turtle), ", ",
          toString(ad_utility::MediaType::ntriples), "."));
}

// ____________________________________________________________________________
void GraphStoreProtocol::throwNotYetImplementedHTTPMethod(
    const std::string_view& method) {
  throw std::runtime_error(absl::StrCat(
      method,
      " in the SPARQL Graph Store HTTP Protocol is not yet implemented "
      "in QLever."));
}

// ____________________________________________________________________________
std::vector<TurtleTriple> GraphStoreProtocol::parseTriples(
    const std::string& body, ad_utility::MediaType contentType) {
  using Re2Parser = RdfStringParser<TurtleParser<Tokenizer>>;
  switch (contentType) {
    case ad_utility::MediaType::turtle:
    case ad_utility::MediaType::ntriples: {
      // TODO<joka921> We could pass in the actual manager here,
      // then the resulting triples could (possibly) be already much
      // smaller. This will be done in a future version where we pass the state
      // of the underlying index more consistently to all parsing and update
      // functions.
      EncodedIriManager encodedIriManager;
      RdfParserSettings parserSettings;
      parserSettings.strictIriValidation_ =
          getRuntimeParameter<&RuntimeParameters::strictIriValidation_>();
      return Re2Parser::parseTriplesFromString(body, &encodedIriManager,
                                               parserSettings);
    }
    default: {
      throwUnsupportedMediatype(toString(contentType));
    }
  }
}

// ____________________________________________________________________________
updateClause::GraphUpdate::Triples GraphStoreProtocol::convertTriples(
    const GraphOrDefault& graph, std::vector<TurtleTriple>&& triples,
    BlankNodeAdder& blankNodeAdder, const qlever::Allocator<Id>& allocator) {
  SparqlTripleSimpleWithGraph::Graph tripleGraph{std::monostate{}};
  if (std::holds_alternative<GraphRef>(graph)) {
    tripleGraph = std::get<GraphRef>(graph);
  }
  auto transformTc = [&blankNodeAdder](TripleComponent&& tc) {
    return blankNodeAdder.resolveParsedComponent(std::move(tc));
  };
  auto transformTurtleTriple = [&tripleGraph,
                                &transformTc](TurtleTriple&& triple) {
    AD_CORRECTNESS_CHECK(triple.graphIri_.isId() &&
                         triple.graphIri_.getId() ==
                             qlever::specialIds().at(DEFAULT_GRAPH_IRI));

    return SparqlTripleSimpleWithGraph(
        transformTc(std::move(triple.subject_)),
        transformTc(std::move(triple.predicate_)),
        transformTc(std::move(triple.object_)), tripleGraph);
  };
  return {ad_utility::transform(std::move(triples), transformTurtleTriple,
                                allocator),
          blankNodeAdder.localVocab_.clone()};
}

// ____________________________________________________________________________
ResponseMiddleware GraphStoreProtocol::makePostNewGraphMiddleware(
    const ad_utility::triple_component::Iri& graphIri) {
  namespace http = boost::beast::http;
  return ResponseMiddleware(
      [graphIri](ResponseMiddleware::ResponseT&& response, const auto&) {
        response.result(http::status::created);
        response.set(http::field::location, graphIri.getContent());
        return std::move(response);
      });
}

// ____________________________________________________________________________
ad_utility::triple_component::Iri GraphStoreProtocol::generateNewGraphIri() {
  ad_utility::UuidGenerator uuidGen;
  return ad_utility::triple_component::Iri::fromIriref(
      absl::StrCat("<", QLEVER_NEW_GRAPH_PREFIX, uuidGen(), ">"));
}

// ____________________________________________________________________________
ParsedQuery GraphStoreProtocol::transformGet(
    const GraphOrDefault& graph, const EncodedIriManager* encodedIriManager,
    qlever::Allocator<Id> allocator) {
  // Construct the parsed query from its short equivalent SPARQL Update
  // string. This is easier and also provides e.g. the `_originalString` field.
  auto getQuery = [&graph]() -> std::string {
    if (const auto* iri =
            std::get_if<ad_utility::triple_component::Iri>(&graph)) {
      return absl::StrCat("CONSTRUCT { ?s ?p ?o } WHERE { GRAPH ",
                          iri->toStringRepresentation(), " { ?s ?p ?o } }");
    } else {
      return "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }";
    }
  };
  return SparqlParser::parseQuery(encodedIriManager, std::move(allocator),
                                  getQuery());
}

// ____________________________________________________________________________
ParsedQuery GraphStoreProtocol::transformHead(
    const GraphOrDefault& graph, const EncodedIriManager* encodedIriManager,
    qlever::Allocator<Id> allocator) {
  auto pq = transformGet(graph, encodedIriManager, std::move(allocator));
  // HEAD does the same as GET except that the response has no body.
  // Overwrite the body to be empty.
  pq.responseMiddleware_ = std::make_shared<const ResponseMiddleware>(
      [](ResponseMiddleware::ResponseT&& response) {
        response.body() = []() -> cppcoro::generator<std::string> {
          co_return;
        }();
        return response;
      });
  return pq;
}

// ____________________________________________________________________________
ParsedQuery GraphStoreProtocol::transformDelete(
    const GraphOrDefault& graph, const Index& index,
    qlever::Allocator<Id> allocator) {
  // Construct the parsed update from its short equivalent SPARQL Update string.
  // This is easier and also provides e.g. the `_originalString` field.
  auto getUpdate = [&graph]() -> std::string {
    if (const auto* iri =
            std::get_if<ad_utility::triple_component::Iri>(&graph)) {
      return absl::StrCat("DROP GRAPH ", iri->toStringRepresentation());
    } else {
      return "DROP DEFAULT";
    }
  };
  auto update = ad_utility::getSingleElement(SparqlParser::parseUpdate(
      index.getBlankNodeManager(), &index.encodedIriManager(),
      std::move(allocator), getUpdate()));
  // DELETE must return 404 if the graph being deleted does not exist (GSP 5.4).
  // With implicit graph existence a graph existed iff triples were actually
  // deleted.
  update.responseMiddleware_ = std::make_shared<const ResponseMiddleware>(
      [](ResponseMiddleware::ResponseT response, const auto& result) {
        AD_CORRECTNESS_CHECK(result.size() == 1);
        const auto& updateMeta = result.at(0);
        AD_CORRECTNESS_CHECK(updateMeta.inUpdate_.has_value());
        if (updateMeta.inUpdate_->triplesDeleted_ == 0) {
          response.result(boost::beast::http::status::not_found);
        } else {
          response.result(boost::beast::http::status::ok);
        }
        return response;
      });
  return update;
}

#endif
