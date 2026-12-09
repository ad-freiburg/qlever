// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "engine/operation/Load.h"

#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include "global/RuntimeParameters.h"
#include "index/TripleComponentConversions.h"
#include "parser/BlankNodeAdder.h"
#include "parser/RdfParser.h"
#include "parser/Tokenizer.h"
#include "util/http/HttpUtils.h"

// _____________________________________________________________________________
Load::Load(QueryExecutionContext* qec, parsedQuery::Load loadClause,
           SendRequestType getResultFunction)
    : Operation(qec),
      loadClause_(std::move(loadClause)),
      getResultFunction_(std::move(getResultFunction)) {}

// _____________________________________________________________________________
qlm::string Load::getCacheKeyImpl() const {
  if (getRuntimeParameter<&RuntimeParameters::cacheLoadResults_>()) {
    return qlm::StrCat(allocator(), "LOAD ",
                       loadClause_.iri_.toStringRepresentation(),
                       loadClause_.silent_ ? " SILENT" : "");
  }
  return qlm::StrCat(allocator(), "LOAD ", cacheBreaker_);
}

// _____________________________________________________________________________
std::string Load::getDescriptor() const {
  return absl::StrCat("LOAD ", loadClause_.iri_.toStringRepresentation());
}

// _____________________________________________________________________________
size_t Load::getResultWidth() const { return 3; }

// _____________________________________________________________________________
size_t Load::getCostEstimate() {
  // This Operation will always be the only operation in a query tree, so we
  // don't really need estimates.
  return 10 * getSizeEstimateBeforeLimit();
}

// _____________________________________________________________________________
uint64_t Load::getSizeEstimateBeforeLimit() {
  // This Operation will always be the only operation in a query tree, so we
  // don't really need estimates.
  return 100'000;
}

// _____________________________________________________________________________
float Load::getMultiplicity(size_t) {
  // This Operation will always be the only operation in a query tree, so we
  // don't really need estimates.
  return 1;
}

// _____________________________________________________________________________
bool Load::knownEmptyResult() { return false; }

// _____________________________________________________________________________
std::unique_ptr<Operation> Load::cloneImpl() const {
  return std::make_unique<Load>(_executionContext, loadClause_);
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> Load::resultSortedOn() const {
  return qlm::vector<ColumnIndex>{allocator()};
}

// _____________________________________________________________________________
Result Load::computeResult(bool requestLaziness) {
  auto makeSilentResult = [this]() -> Result {
    return {IdTable{getResultWidth(), getExecutionContext()->getAllocator()},
            resultSortedOn(), LocalVocab{allocator()}};
  };

  // In the syntax test mode we don't even try to compute the result, as this
  // could run into timeouts which would be a waste of time and is hard to
  // properly recover from.
  if (getRuntimeParameter<&RuntimeParameters::syntaxTestMode_>()) {
    return makeSilentResult();
  }
  try {
    return computeResultImpl(requestLaziness);
  } catch (const ad_utility::CancellationException&) {
    throw;
  } catch (const ad_utility::detail::AllocationExceedsLimitException&) {
    throw;
  } catch (const std::exception&) {
    // If the `SILENT` keyword is set, catch the error and return the neutral
    // element for this operation (an empty `IdTable`). The `IdTable` is used
    // to fill in the variables in the template triple `?s ?p ?o`. The empty
    // `IdTable` results in no triples being updated.
    if (loadClause_.silent_) {
      return makeSilentResult();
    } else {
      throw;
    }
  }
}

// _____________________________________________________________________________
Result Load::computeResultImpl([[maybe_unused]] bool requestLaziness) {
  // TODO<qup42> implement lazy loading; requires modifications to the parser
  ad_utility::httpUtils::Url url{loadClause_.iri_.getContent()};
  AD_LOG_INFO << "Loading RDF dataset from " << url.asString() << std::endl;
  HttpOrHttpsResponse response = getResultFunction_(
      url, cancellationHandle(), boost::beast::http::verb::get, "", "", "", 0);

  auto throwErrorWithContext = [this, &response](std::string_view sv) {
    this->throwErrorWithContext(sv, std::move(response).readResponseHead(100));
  };

  if (response.status_ != boost::beast::http::status::ok) {
    throwErrorWithContext(absl::StrCat(
        "RDF dataset responded with HTTP status code: ",
        static_cast<int>(response.status_), ", ",
        toStd(boost::beast::http::obsolete_reason(response.status_))));
  }
  if (response.contentType_.empty()) {
    throwErrorWithContext(
        "QLever requires the `Content-Type` header to be set for the HTTP "
        "response.");
  }
  // Split the `Content-Type` into the media type and its parameters (for
  // example, `text/turtle; charset=UTF-8`). If the media type is not known to
  // QLever, then `std::nullopt` is returned by `toMediaType`.
  std::string contentType = ad_utility::utf8ToLower(response.contentType_);
  std::vector<std::string_view> typeAndParameters =
      absl::StrSplit(contentType, ';');
  std::optional<ad_utility::MediaType> mediaType = ad_utility::toMediaType(
      absl::StripAsciiWhitespace(typeAndParameters.at(0)));
  static const auto supportedMediatypes = ad_utility::lazyStrJoin(
      ql::views::transform(
          SUPPORTED_MEDIATYPES,
          [](const ad_utility::MediaType& mt) { return toString(mt); }),
      ", ");
  if (!mediaType ||
      !ad_utility::contains(SUPPORTED_MEDIATYPES, mediaType.value())) {
    throwErrorWithContext(absl::StrCat(
        "Unsupported `Content-Type` of response: \"", response.contentType_,
        "\". Supported `Content-Type`s are ", supportedMediatypes));
  }

  // Check that the `charset` parameter is `UTF-8` if it is present (the value
  // may be quoted). All other parameters are ignored.
  //
  // NOTE: Turtle and N-Triples are always encoded in UTF-8, and according to
  // the registrations of their media types, a `charset` parameter must have
  // that value.
  for (std::string_view parameter : typeAndParameters | ql::views::drop(1)) {
    std::pair<std::string_view, std::string_view> nameAndValue =
        absl::StrSplit(parameter, absl::MaxSplits('=', 1));
    std::string_view value = absl::StripAsciiWhitespace(nameAndValue.second);
    if (absl::ConsumePrefix(&value, "\"")) {
      absl::ConsumeSuffix(&value, "\"");
    }
    if (absl::StripAsciiWhitespace(nameAndValue.first) == "charset" &&
        value != "utf-8") {
      throwErrorWithContext(absl::StrCat(
          "Unsupported `charset` in the `Content-Type` of response: \"",
          response.contentType_, "\". The only supported `charset` is UTF-8"));
    }
  }
  using Re2Parser = RdfStringParser<TurtleParser<Tokenizer>>;
  std::string body;
  for (const auto& bytes : response.body_) {
    body.append(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  }
  auto triples =
      Re2Parser::parseTriplesFromString(body, &getIndex().encodedIriManager());
  // The RDF parsers represent blank nodes as plain strings, which the
  // conversions in `TripleComponentConversions.h` cannot handle. The
  // `BlankNodeAdder` maps them to blank node `Id`s, consistently within this
  // `LOAD` and distinct from the blank nodes of any other operation. Its
  // `LocalVocab` also holds the blank node blocks alive, so it is the
  // `LocalVocab` of the result.
  BlankNodeAdder blankNodeAdder{getIndex().getBlankNodeManager(),
                                getExecutionContext()->getAllocator()};
  IdTable result{getResultWidth(), getExecutionContext()->getAllocator()};
  auto toId = [this, &blankNodeAdder](TripleComponent&& tc) {
    auto component = blankNodeAdder.resolveParsedComponent(std::move(tc));
    return toValueId(std::move(component), getIndex(),
                     blankNodeAdder.localVocab_);
  };
  for (auto& triple : triples) {
    result.push_back(
        std::array{toId(std::move(triple.subject_)),
                   toId(TripleComponent(std::move(triple.predicate_))),
                   toId(std::move(triple.object_))});
    checkCancellation();
  }
  return Result{std::move(result), resultSortedOn(),
                std::move(blankNodeAdder.localVocab_)};
}

// _____________________________________________________________________________
VariableToColumnMap Load::computeVariableToColumnMap() const {
  VariableToColumnMap map{allocator()};
  map[Variable("?s")] = makeAlwaysDefinedColumn(0);
  map[Variable("?p")] = makeAlwaysDefinedColumn(1);
  map[Variable("?o")] = makeAlwaysDefinedColumn(2);
  return map;
}

// _____________________________________________________________________________
void Load::throwErrorWithContext(std::string_view msg,
                                 std::string_view first100,
                                 std::string_view last100) const {
  throw std::runtime_error(absl::StrCat(
      "Error while executing a Load request to <",
      loadClause_.iri_.toStringRepresentation(), ">: ", msg,
      ". First 100 bytes of the response: '", first100,
      (last100.empty() ? "'"
                       : absl::StrCat(", last 100 bytes: '", last100, "'"))));
}

// _____________________________________________________________________________
bool Load::isDeterministicImpl() const {
  return getRuntimeParameter<&RuntimeParameters::cacheLoadResults_>();
}

// _____________________________________________________________________________
void Load::resetGetResultFunctionForTesting(SendRequestType func) {
  getResultFunction_ = std::move(func);
}
#endif
