// Copyright 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "engine/SparqlProtocol.h"

#include "backports/StartsWithAndEndsWith.h"
#include "engine/HttpError.h"

using namespace ad_utility::url_parser::sparqlOperation;
namespace http = boost::beast::http;

// ____________________________________________________________________________
ad_utility::url_parser::ParsedRequest SparqlProtocol::parseGET(
    const RequestType& request) {
  auto parsedRequestBuilder = ParsedRequestBuilder(request);
  parsedRequestBuilder.extractAccessToken(request);
  const bool isQuery = parsedRequestBuilder.parametersContain("query");
  if (parsedRequestBuilder.parametersContain("update")) {
    throw std::runtime_error("SPARQL Update is not allowed as GET request.");
  }
  if (parsedRequestBuilder.isGraphStoreOperationIndirect()) {
    if (isQuery) {
      throw std::runtime_error(
          R"(Request contains parameters for both a SPARQL Query ("query") and a Graph Store Protocol operation ("graph" or "default").)");
    }
    // SPARQL Graph Store HTTP Protocol with indirect graph identification
    parsedRequestBuilder.extractGraphStoreOperationIndirect();
  } else if (isQuery) {
    // SPARQL Query
    parsedRequestBuilder.extractOperationIfSpecified<Query>("query");
    parsedRequestBuilder.extractDatasetClauses();
  }
  return std::move(parsedRequestBuilder).build();
}

// ____________________________________________________________________________
ad_utility::url_parser::ParsedRequest SparqlProtocol::parseUrlencodedPOST(
    const RequestType& request) {
  auto parsedRequestBuilder = ParsedRequestBuilder(request);
  // All parameters must be included in the request body for URL-encoded
  // POST. The HTTP query string parameters must be empty. See SPARQL 1.1
  // Protocol Sections 2.1.2
  if (!parsedRequestBuilder.parsedRequest_.parameters_.empty()) {
    throw std::runtime_error(
        "URL-encoded POST requests must not contain query parameters in "
        "the URL.");
  }

  // Set the url-encoded parameters from the request body.
  // Note: previously we used `boost::urls::parse_query`, but that
  // function doesn't unescape the `+` which encodes a space character.
  // The following workaround of making the url-encoded parameters a
  // complete relative url and parsing this URL seems to work. Note: We
  // have to bind the result of `StrCat` to an explicit variable, as the
  // `boost::urls` parsing routines only give back a view, which otherwise
  // would be dangling.
  auto bodyAsQuery = absl::StrCat("/?", request.body());
  auto query = boost::urls::parse_origin_form(bodyAsQuery);
  if (!query) {
    throw std::runtime_error("Invalid URL-encoded POST request, body was: " +
                             request.body());
  }
  parsedRequestBuilder.parsedRequest_.parameters_ =
      ad_utility::url_parser::paramsToMap(query->params());
  parsedRequestBuilder.reportUnsupportedContentTypeIfGraphStore(
      contentTypeUrlEncoded);
  if (parsedRequestBuilder.parametersContain("query") &&
      parsedRequestBuilder.parametersContain("update")) {
    throw std::runtime_error(
        R"(Request must only contain one of "query" and "update".)");
  }
  parsedRequestBuilder.extractOperationIfSpecified<Query>("query");
  parsedRequestBuilder.extractOperationIfSpecified<Update>("update");
  parsedRequestBuilder.extractDatasetClauses();
  // We parse the access token from the url-encoded parameters in the
  // body. The URL parameters must be empty for URL-encoded POST (see
  // above).
  parsedRequestBuilder.extractAccessToken(request);

  return std::move(parsedRequestBuilder).build();
}

// ____________________________________________________________________________
template <typename Operation>
ad_utility::url_parser::ParsedRequest SparqlProtocol::parseSPARQLPOST(
    const RequestType& request, std::string_view contentType) {
  using namespace ad_utility::url_parser::sparqlOperation;
  auto parsedRequestBuilder = ParsedRequestBuilder(request);
  parsedRequestBuilder.reportUnsupportedContentTypeIfGraphStore(contentType);
  parsedRequestBuilder.parsedRequest_.operation_ =
      Operation{request.body(), {}};
  parsedRequestBuilder.extractDatasetClauses();
  parsedRequestBuilder.extractAccessToken(request);
  return std::move(parsedRequestBuilder).build();
}

// Explicit instantiations for the tests, which don't see the definition.
template ad_utility::url_parser::ParsedRequest
SparqlProtocol::parseSPARQLPOST<ad_utility::url_parser::sparqlOperation::Query>(
    const RequestType& request, std::string_view contentType);
template ad_utility::url_parser::ParsedRequest SparqlProtocol::parseSPARQLPOST<
    ad_utility::url_parser::sparqlOperation::Update>(
    const RequestType& request, std::string_view contentType);

// ____________________________________________________________________________
ad_utility::url_parser::ParsedRequest SparqlProtocol::parsePOST(
    const RequestType& request) {
  // For a POST request, the content type must be either
  // "application/x-www-form-urlencoded" (1), "application/sparql-query"
  // (2) or "application/sparql-update" (3). If no content type applies, then
  // the request must be a graph store request (4).
  //
  // (1) Section 2.1.2: The body of the POST request contains *all*
  // parameters (including the query or update) in an encoded form (just
  // like in the part of a GET request after the "?").
  //
  // (2) Section 2.1.3: The body of the POST request contains *only* the
  // unencoded SPARQL query. There may be additional HTTP query parameters.
  //
  // (3) Section 2.2.2: The body of the POST request contains *only* the
  // unencoded SPARQL update. There may be additional HTTP query parameters.
  //
  // (4) Graph Store requests must contain the graph to be acted on as a query
  // parameter (indirect graph identification). For POST requests the body
  // contains an RDF payload that should be parsed according to the content type
  // and inserted into the graph.
  //
  // Reference: https://www.w3.org/TR/2013/REC-sparql11-protocol-20130321
  std::string_view contentType =
      request.base()[boost::beast::http::field::content_type];
  AD_LOG_DEBUG << "Content-type: \"" << contentType << "\"" << std::endl;

  // Note: For simplicity we only check via `starts_with`. This ignores
  // additional parameters like `application/sparql-query;charset=utf8`. We
  // currently always expect UTF-8.
  // TODO<joka921> Implement more complete parsing that allows the checking
  // of these parameters.
  if (ql::starts_with(contentType, contentTypeUrlEncoded)) {
    return parseUrlencodedPOST(request);
  }
  if (ql::starts_with(contentType, contentTypeSparqlQuery)) {
    return parseSPARQLPOST<Query>(request, contentTypeSparqlQuery);
  }
  if (ql::starts_with(contentType, contentTypeSparqlUpdate)) {
    return parseSPARQLPOST<Update>(request, contentTypeSparqlUpdate);
  }
  // No content type applies, we expect the request to be a graph store
  // request. Checking if the content type is supported by the Graph Store HTTP
  // Protocol implementation is done later.
  auto parsedRequestBuilder = ParsedRequestBuilder(request);
  if (parsedRequestBuilder.isGraphStoreOperationIndirect()) {
    parsedRequestBuilder.extractGraphStoreOperationIndirect();
    parsedRequestBuilder.extractAccessToken(request);
    return std::move(parsedRequestBuilder).build();
  }

  throw std::runtime_error(absl::StrCat(
      "POST request with content type \"", contentType,
      "\" not supported (must be Query/Update with content type \"",
      contentTypeUrlEncoded, "\", \"", contentTypeSparqlQuery, "\" or \"",
      contentTypeSparqlUpdate,
      "\" or a valid graph store protocol POST request)"));
}

// ____________________________________________________________________________
ad_utility::url_parser::ParsedRequest
SparqlProtocol::parseGraphStoreProtocolIndirect(const RequestType& request) {
  auto parsedRequestBuilder = ParsedRequestBuilder(request);
  parsedRequestBuilder.extractAccessToken(request);
  if (!parsedRequestBuilder.isGraphStoreOperationIndirect()) {
    throw std::runtime_error(
        R"(Expecting a Graph Store Protocol request, but missing query parameters "graph" or "default" in request)");
  }
  parsedRequestBuilder.extractGraphStoreOperationIndirect();
  return std::move(parsedRequestBuilder).build();
}

// ____________________________________________________________________________
ad_utility::url_parser::ParsedRequest
SparqlProtocol::parseGraphStoreProtocolDirect(const RequestType& request) {
  auto parsedRequestBuilder = ParsedRequestBuilder(request);
  parsedRequestBuilder.extractAccessToken(request);
  parsedRequestBuilder.extractGraphStoreOperationDirect();
  return std::move(parsedRequestBuilder).build();
}

// ____________________________________________________________________________
ad_utility::url_parser::ParsedRequest SparqlProtocol::parseHttpRequest(
    RequestType& request) {
  // TODO<qup42>: make request const again once the conformance tests are fixed.
  // Fixup for request target missing the leading slash.
  std::string target = request.target();
  if (!ql::starts_with(target, "/")) {
    target = absl::StrCat("/", target);
  }
  request.target(target);
  // Graph Store Protocol with direct graph identification
  auto urlResult = boost::urls::parse_origin_form(request.target());
  if (urlResult.has_error()) {
    throw std::runtime_error(absl::StrCat(
        "Failed to parse URL: \"", std::string{request.target()}, "\"."));
  }
  boost::url url = urlResult.value();
  // `GSP_DIRECT_GRAPH_IDENTIFICATION_PREFIX` is the (currently fixed) prefix
  // for the Graph Store Protocol with direct graph identification.
  if (!url.segments().empty() &&
      url.segments().front() == GSP_DIRECT_GRAPH_IDENTIFICATION_PREFIX) {
    return parseGraphStoreProtocolDirect(request);
  }

  // SPARQL Query or Graph Store Protocol with indirect graph identification
  if (request.method() == http::verb::get) {
    return parseGET(request);
  }
  // SPARQL Query, SPARQL Update or Graph Store Protocol with indirect graph
  // identification
  if (request.method() == http::verb::post) {
    return parsePOST(request);
  }
  // Graph Store Protocol with indirect graph identification
  std::string_view methodStr = request.method_string();
  if (request.method() == http::verb::put ||
      request.method() == http::verb::delete_ ||
      request.method() == http::verb::head || methodStr == "TSOP") {
    return parseGraphStoreProtocolIndirect(request);
  }
  throw HttpError(
      boost::beast::http::status::method_not_allowed,
      absl::StrCat(
          "Request method \"", methodStr,
          "\" not supported (GET, POST, TSOP, PUT and DELETE are supported; "
          "PATCH for graph store protocol is not yet supported)"));
}
#endif
