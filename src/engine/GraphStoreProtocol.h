// Copyright 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_GRAPHSTOREPROTOCOL_H
#define QLEVER_SRC_ENGINE_GRAPHSTOREPROTOCOL_H

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include <gtest/gtest_prod.h>

#include "engine/HttpError.h"
#include "global/Id.h"
#include "parser/ParsedQuery.h"
#include "parser/Quads.h"
#include "parser/RdfParser.h"
#include "parser/SparqlParser.h"
#include "util/Allocator.h"
#include "util/http/HttpUtils.h"
#include "util/http/ResponseMiddleware.h"
#include "util/http/UrlParser.h"

// Transform SPARQL Graph Store Protocol requests to their equivalent
// ParsedQuery (SPARQL Query or Update).
class GraphStoreProtocol {
 private:
  // Extract the mediatype from a request.
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static ad_utility::MediaType extractMediatype(const RequestT& rawRequest) {
    using namespace boost::beast::http;

    std::string_view contentTypeString;
    if (rawRequest.find(field::content_type) != rawRequest.end()) {
      contentTypeString = rawRequest.at(field::content_type);
    }
    if (contentTypeString.empty()) {
      // If the mediatype is not given, return an error.
      // Note: The specs also allow to try to determine the media type from the
      // content.
      throw HttpError(boost::beast::http::status::unsupported_media_type,
                      "Mediatype empty or not set.");
    }
    std::vector<ad_utility::MediaType> mediaTypes = [&contentTypeString]() {
      try {
        return ad_utility::getMediaTypesFromAcceptHeader(contentTypeString);
      } catch (const std::exception& e) {
        throw HttpError(boost::beast::http::status::unsupported_media_type,
                        e.what());
      }
    }();

    // A media type is set but not one of the supported ones as per the QLever
    // MediaType code. Content-Type is only allowed to return a single value, so
    // wildcards are also correctly discarded here.
    if (mediaTypes.size() != 1) {
      throwUnsupportedMediatype(rawRequest.at(field::content_type));
    }
    return mediaTypes.front();
  }
  FRIEND_TEST(GraphStoreProtocolTest, extractMediatype);

  // Throws the error if a mediatype is not supported.
  [[noreturn]] static void throwUnsupportedMediatype(
      const std::string_view& mediatype);

  // Throws the error if an HTTP method is not supported.
  [[noreturn]] static void throwNotYetImplementedHTTPMethod(
      const std::string_view& method);

  // Abort the request with an `HTTP 204 No Content` if the request body is
  // empty.
  static void throwIfRequestBodyEmpty(const auto& request) {
    if (request.body().empty()) {
      // HTTP requires the response body to be empty for this status code.
      throw HttpError(boost::beast::http::status::no_content, "");
    }
  }

  // Return a truncated string with the graph store operation type and the
  // (possibly truncated) request body.
  static std::string truncatedStringRepresentation(std::string type,
                                                   const auto& request) {
    // Graph store protocol requests might have a very large body. Limit
    // the length used for the string representation.
    return absl::StrCat("Graph Store ", type, " Operation\n",
                        ad_utility::truncateOperationString(request.body()));
  }

  // Parse the triples from the request body according to the content type.
  static std::vector<TurtleTriple> parseTriples(
      const std::string& body, ad_utility::MediaType contentType);
  FRIEND_TEST(GraphStoreProtocolTest, parseTriples);

  // Parse the triples from the body of `rawRequest` (see `parseTriples`) and
  // normalize their IRIs and literals like those of the `index` (see
  // `Index::normalizeToNfc`).
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static std::vector<TurtleTriple> parseAndNormalizeTriples(
      const RequestT& rawRequest, const Index& index) {
    auto triples =
        parseTriples(rawRequest.body(), extractMediatype(rawRequest));
    for (auto& triple : triples) {
      index.normalizeToNfc(triple.subject_);
      index.normalizeToNfc(triple.predicate_);
      index.normalizeToNfc(triple.object_);
    }
    return triples;
  }

  // Transforms the triples from `TurtleTriple` to `SparqlTripleSimpleWithGraph`
  // and sets the correct graph. The `allocator` is used for the result.
  static updateClause::GraphUpdate::Triples convertTriples(
      const GraphOrDefault& graph, std::vector<TurtleTriple>&& triples,
      BlankNodeAdder& blankNodeAdder, const qlever::Allocator<Id>& allocator);
  FRIEND_TEST(GraphStoreProtocolTest, convertTriples);

  // Creates a `ResponseMiddleware` that sets the `Location` of the response to
  // the IRI and the HTTP status to `201 Created`.
  static ResponseMiddleware makePostNewGraphMiddleware(
      const ad_utility::triple_component::Iri& graphIri);

  // Determine if the graph identifies the instance. Then the payload of this
  // GSP POST must be inserted into a new graph. If it cannot be determined
  // whether the graph identifies the instance, `false` is returned.
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static bool mustInsertIntoNewGraph(const RequestT& rawRequest,
                                     const GraphOrDefault& graph) {
    if (!std::holds_alternative<GraphRef>(graph) ||
        rawRequest.find(boost::beast::http::field::host) == rawRequest.end()) {
      return false;
    }
    // In a better world, we'd get the external URL of the instance as a
    // configuration value. Try our best to estimate it and fix the protocol to
    // `http`. It doesn't matter that the URL is not `https` since it is not
    // actually accessed.
    ad_utility::triple_component::Iri graphStoreLocation =
        ad_utility::triple_component::Iri::fromIriref(absl::StrCat(
            "<http://",
            std::string(rawRequest[boost::beast::http::field::host]), "/",
            GSP_DIRECT_GRAPH_IDENTIFICATION_PREFIX, ">"));
    return graphStoreLocation == std::get<GraphRef>(graph);
  }

  // Generates a new graph IRI from a UUID-V4. Used when triples have to be
  // inserted into a new graph.
  static ad_utility::triple_component::Iri generateNewGraphIri();

  // Transform a SPARQL Graph Store Protocol POST to an equivalent ParsedQuery
  // which is an SPARQL Update.
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static ParsedQuery
      transformPost(const RequestT& rawRequest, const GraphOrDefault& graph,
                    const Index& index,
                    const qlever::Allocator<Id>& allocator) {
    throwIfRequestBodyEmpty(rawRequest);
    auto triples = parseAndNormalizeTriples(rawRequest, index);
    BlankNodeAdder bn{index.getBlankNodeManager()};
    auto insertIntoNewGraph = mustInsertIntoNewGraph(rawRequest, graph);
    const GraphOrDefault effectiveGraph =
        insertIntoNewGraph ? generateNewGraphIri() : graph;
    auto convertedTriples =
        convertTriples(effectiveGraph, std::move(triples), bn, allocator);
    updateClause::GraphUpdate up{std::move(convertedTriples),
                                 updateClause::UpdateTriples{allocator}};
    ParsedQuery res{allocator};
    res._clause = parsedQuery::UpdateClause{allocator, std::move(up)};
    if (insertIntoNewGraph) {
      AD_CORRECTNESS_CHECK(
          std::holds_alternative<ad_utility::triple_component::Iri>(
              effectiveGraph));
      res.responseMiddleware_ =
          std::make_shared<const ResponseMiddleware>(makePostNewGraphMiddleware(
              std::get<ad_utility::triple_component::Iri>(effectiveGraph)));
    }
    // Graph store protocol POST requests might have a very large body. Limit
    // the length used for the string representation.
    res._originalString = truncatedStringRepresentation("POST", rawRequest);
    return res;
  }
  FRIEND_TEST(GraphStoreProtocolTest, transformPostAndTsop);
  FRIEND_TEST(GraphStoreProtocolTest, EncodedIriManagerUsage);

  // `TSOP` (`POST` backwards) does a `DELETE DATA` of the payload. It is an
  // extension to the Graph Store Protocol.
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static ParsedQuery
      transformTsop(const RequestT& rawRequest, const GraphOrDefault& graph,
                    const Index& index,
                    const qlever::Allocator<Id>& allocator) {
    throwIfRequestBodyEmpty(rawRequest);
    auto triples = parseAndNormalizeTriples(rawRequest, index);
    BlankNodeAdder bn{index.getBlankNodeManager()};
    auto convertedTriples =
        convertTriples(graph, std::move(triples), bn, allocator);
    updateClause::GraphUpdate up{updateClause::UpdateTriples{allocator},
                                 std::move(convertedTriples)};
    ParsedQuery res{allocator};
    res._clause = parsedQuery::UpdateClause{allocator, std::move(up)};
    res._originalString = truncatedStringRepresentation("TSOP", rawRequest);
    return res;
  }

  // Transform a SPARQL Graph Store Protocol GET to an equivalent ParsedQuery
  // which is a SPARQL Query. The `allocator` is used for parsing that query.
  static ParsedQuery transformGet(const GraphOrDefault& graph,
                                  const EncodedIriManager* encodedIriManager,
                                  qlever::Allocator<Id> allocator);
  FRIEND_TEST(GraphStoreProtocolTest, transformGet);

  // Transform a SPARQL Graph Store Protocol HEAD to an equivalent
  // `ParsedQuery`. The response is the same as for GET but without the body.
  static ParsedQuery transformHead(const GraphOrDefault& graph,
                                   const EncodedIriManager* encodedIriManager,
                                   qlever::Allocator<Id> allocator);

  // Transform a SPARQL Graph Store Protocol PUT to equivalent ParsedQueries
  // which are SPARQL Updates. The `allocator` is used for parsing them.
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static std::vector<ParsedQuery> transformPut(
      const RequestT& rawRequest, const GraphOrDefault& graph,
      const Index& index, const qlever::Allocator<Id>& allocator) {
    std::string stringRepresentation =
        truncatedStringRepresentation("PUT", rawRequest);

    // The request is transformed in the following equivalent SPARQL:
    // `DROP SILENT GRAPH <graph> ; INSERT DATA { GRAPH <graph> { ...body... }
    // }`
    auto getDrop = [&graph]() -> std::string {
      if (const auto* iri =
              std::get_if<ad_utility::triple_component::Iri>(&graph)) {
        return absl::StrCat("DROP SILENT GRAPH ",
                            iri->toStringRepresentation());
      } else {
        return "DROP SILENT DEFAULT";
      }
    };

    ParsedQuery drop = ad_utility::getSingleElement(SparqlParser::parseUpdate(
        index.getBlankNodeManager(), &index.encodedIriManager(), allocator,
        getDrop()));
    drop._originalString = stringRepresentation;

    auto triples = parseAndNormalizeTriples(rawRequest, index);
    BlankNodeAdder bn{index.getBlankNodeManager()};
    auto convertedTriples =
        convertTriples(graph, std::move(triples), bn, allocator);
    updateClause::GraphUpdate up{std::move(convertedTriples),
                                 updateClause::UpdateTriples{allocator}};
    ParsedQuery insertData{allocator};
    // Interpretation of the very vague GSP 5.3:
    // - 201 Created if a new graph is created
    // - 200 Ok or 204 No Content if an existing graph is modified
    // When the drop (first operation) deletes triples then the graph has
    // existed before in our model of implicit graph existence.
    drop.responseMiddleware_ = std::make_shared<const ResponseMiddleware>(
        [](ResponseMiddleware::ResponseT response,
           const std::vector<UpdateMetadata>& updateMetadata) {
          AD_CORRECTNESS_CHECK(updateMetadata.size() == 2);
          const auto& dropMeta = updateMetadata.at(0);
          AD_CORRECTNESS_CHECK(dropMeta.inUpdate_.has_value());
          if (dropMeta.inUpdate_.value().triplesDeleted_ > 0) {
            response.result(boost::beast::http::status::ok);
          } else {
            response.result(boost::beast::http::status::created);
          }
          return response;
        });
    insertData._clause = parsedQuery::UpdateClause{allocator, std::move(up)};
    insertData._originalString = stringRepresentation;
    return {std::move(drop), std::move(insertData)};
  }
  FRIEND_TEST(GraphStoreProtocolTest, transformPut);

  // Transform a SPARQL Graph Store Protocol DELETE to equivalent ParsedQueries
  // which are SPARQL Updates. The `allocator` is used for parsing them.
  static ParsedQuery transformDelete(const GraphOrDefault& graph,
                                     const Index& index,
                                     qlever::Allocator<Id> allocator);
  FRIEND_TEST(GraphStoreProtocolTest, transformDelete);

 public:
  // Every Graph Store Protocol request has equivalent SPARQL Query or Update.
  // Transform the Graph Store Protocol request into it's equivalent Query or
  // Update. The `allocator` is used for the triples of the payload and for
  // parsing the SPARQL that is created for some of the requests.
  CPP_template_2(typename RequestT)(
      requires ad_utility::httpUtils::HttpRequest<RequestT>)
  static std::vector<ParsedQuery> transformGraphStoreProtocol(
      ad_utility::url_parser::sparqlOperation::GraphStoreOperation operation,
      const RequestT& rawRequest, const Index& index,
      qlever::Allocator<Id> allocator) {
    ad_utility::url_parser::ParsedUrl parsedUrl =
        ad_utility::url_parser::parseRequestTarget(rawRequest.target());
    using enum boost::beast::http::verb;
    std::string_view method = rawRequest.method_string();
    // Normalize the graph IRI like the IRIs of the `index` (see
    // `Index::normalizeToNfc`).
    if (auto* graphIri = std::get_if<GraphRef>(&operation.graph_)) {
      TripleComponent component{std::move(*graphIri)};
      index.normalizeToNfc(component);
      *graphIri = std::move(component.getIri());
    }
    if (method == "GET") {
      return {transformGet(operation.graph_, &index.encodedIriManager(),
                           std::move(allocator))};
    } else if (method == "PUT") {
      return transformPut(rawRequest, operation.graph_, index, allocator);
    } else if (method == "DELETE") {
      return {transformDelete(operation.graph_, index, std::move(allocator))};
    } else if (method == "POST") {
      return {transformPost(rawRequest, operation.graph_, index, allocator)};
    } else if (method == "TSOP") {
      // TSOP (`POST` backwards) does the inverse of `POST`. It does a `DELETE
      // DATA` of the payload.
      return {transformTsop(rawRequest, operation.graph_, index, allocator)};
    } else if (method == "HEAD") {
      return {transformHead(operation.graph_, &index.encodedIriManager(),
                            std::move(allocator))};
    } else if (method == "PATCH") {
      throwNotYetImplementedHTTPMethod("PATCH");
    } else {
      throw std::runtime_error(
          absl::StrCat("Unsupported HTTP method \"", method,
                       "\" for the SPARQL Graph Store HTTP Protocol."));
    }
  }
};
#endif

#endif  // QLEVER_SRC_ENGINE_GRAPHSTOREPROTOCOL_H
