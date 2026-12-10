// Copyright 2022 - 2023, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Hannah Bast (bast@cs.uni-freiburg.de)
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include "engine/operation/Service.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cmath>

#include "backports/StartsWithAndEndsWith.h"
#include "engine/CallFixedSize.h"
#include "engine/VariableToColumnMap.h"
#include "engine/binaryExport/BinaryImport.h"
#include "engine/operation/Sort.h"
#include "engine/operation/StripColumns.h"
#include "global/RuntimeParameters.h"
#include "index/ExportIds.h"
#include "index/TripleComponentConversions.h"
#include "parser/BlankNodeAdder.h"
#include "parser/RdfParser.h"
#include "parser/TokenizerCtre.h"
#include "util/Exception.h"
#include "util/HashSet.h"
#include "util/StringUtils.h"
#include "util/http/HttpUtils.h"

namespace {
// CTRE regex patterns for C++17 compatibility
constexpr ctll::fixed_string selectPatternRegex = "[ \t\r\n]*SELECT";
}  // namespace

// ____________________________________________________________________________
Service::Service(QueryExecutionContext* qec,
                 parsedQuery::Service parsedServiceClause,
                 SendRequestType getResultFunction)
    : Operation{qec},
      parsedServiceClause_{std::move(parsedServiceClause)},
      getResultFunction_{std::move(getResultFunction)} {}

// ____________________________________________________________________________
bool Service::isDeterministicImpl() const {
  return getRuntimeParameter<&RuntimeParameters::cacheServiceResults_>();
}

// ____________________________________________________________________________
qlm::string Service::getCacheKeyImpl() const {
  if (getRuntimeParameter<&RuntimeParameters::cacheServiceResults_>()) {
    // The visible variables are part of the key, because
    // `makeTreeWithStrippedColumns` creates a `Service` with the same graph
    // pattern but fewer variables.
    return qlm::StrCat(
        allocator(), "SERVICE ", parsedServiceClause_.silent_ ? "SILENT " : "",
        parsedServiceClause_.serviceIri_.toStringRepresentation(), " {\n",
        parsedServiceClause_.prologue_, "\nSELECT ", getSelectClauseVariables(),
        " \n", parsedServiceClause_.graphPatternAsString_, "\n}");
  }
  return qlm::StrCat(allocator(), "SERVICE ", cacheBreaker_);
}

// ____________________________________________________________________________
std::string Service::getSelectClauseVariables() const {
  const auto& variables = parsedServiceClause_.visibleVariables_;
  return variables.empty()
             ? "*"
             : absl::StrJoin(variables, " ", Variable::AbslFormatter);
}

// ____________________________________________________________________________
std::string Service::getDescriptor() const {
  return absl::StrCat(
      "Service with IRI ",
      parsedServiceClause_.serviceIri_.toStringRepresentation());
}

// ____________________________________________________________________________
size_t Service::getResultWidth() const {
  return parsedServiceClause_.visibleVariables_.size();
}

// ____________________________________________________________________________
VariableToColumnMap Service::computeVariableToColumnMap() const {
  VariableToColumnMap map{allocator()};
  const auto& visibleVariables = parsedServiceClause_.visibleVariables_;
  for (size_t i = 0; i < visibleVariables.size(); i++) {
    // We do not know which of the columns in the subresult contain undefined
    // VALUES.
    // TODO<joka921> We could parse the contained graph pattern to extract this
    // information.
    map[visibleVariables[i]] = makePossiblyUndefinedColumn(i);
  }
  return map;
}

// ____________________________________________________________________________
float Service::getMultiplicity([[maybe_unused]] size_t col) {
  // TODO: For now, we don't have any information about the multiplicities at
  // query planning time, so we just return `1` for each column.
  return 1;
}

// ____________________________________________________________________________
uint64_t Service::getSizeEstimateBeforeLimit() {
  // TODO: For now, we don't have any information about the result size at
  // query planning time, so we just return `100'000`.
  return 100'000;
}

// ____________________________________________________________________________
size_t Service::getCostEstimate() {
  // TODO: For now, we don't have any information about the cost at query
  // planning time, so we just return ten times the estimated size.
  return 10 * getSizeEstimateBeforeLimit();
}

// _____________________________________________________________________________
std::string Service::pushDownValues(std::string_view pattern,
                                    std::string_view values) {
  size_t index = pattern.find('{');
  AD_CORRECTNESS_CHECK(index != std::string::npos);
  pattern.remove_prefix(index + 1);
  size_t lastBrace = pattern.rfind('}');
  AD_CORRECTNESS_CHECK(lastBrace != std::string_view::npos);
  std::string_view body = pattern.substr(0, lastBrace);
  // If we have a single subquery in the service clause, wrap it inside curly
  // braces so it remains valid syntax alongside a VALUES clause.
  if (ctre::starts_with<selectPatternRegex>(pattern)) {
    return absl::StrCat("{\n{", body, "}\n", values, "\n}");
  }
  return absl::StrCat("{\n", body, "\n", values, "\n}");
}

// _____________________________________________________________________________
std::string Service::getGraphPattern() const {
  // Try to simplify the Service Query using it's sibling Operation.
  const auto& graphPattern = parsedServiceClause_.graphPatternAsString_;
  if (auto valuesClause = getSiblingValuesClause(); valuesClause.has_value()) {
    return pushDownValues(graphPattern, valuesClause.value());
  }
  return graphPattern;
}

// _____________________________________________________________________________
Result Service::computeResult(bool requestLaziness) {
  // With `SILENT`, compute the result eagerly, so that every error of the
  // remote endpoint is thrown inside the `try` below.
  //
  // NOTE: A lazy result is consumed only after this function has returned,
  // when the rows that were already passed on can no longer be replaced by the
  // neutral element.
  try {
    return computeResultImpl(requestLaziness && !parsedServiceClause_.silent_);
  } catch (const ad_utility::CancellationException&) {
    throw;
  } catch (const ad_utility::detail::AllocationExceedsLimitException&) {
    throw;
  } catch (const std::exception&) {
    // With `SILENT`, return the neutral element instead of throwing.
    if (parsedServiceClause_.silent_) {
      return makeNeutralElementResultForSilentFail();
    }
    throw;
  }
}

// ____________________________________________________________________________
void Service::throwIfIriNotWhitelisted() {
  // Check that the service IRI is allowed by the whitelist. If the whitelist
  // is empty (the default), all IRIs are allowed.
  const auto& allowedPrefixes =
      getRuntimeParameter<&RuntimeParameters::serviceAllowedIriPrefixes_>();

  if (!allowedPrefixes.empty()) {
    auto iri = parsedServiceClause_.serviceIri_.getContent();

    bool allowed = ql::ranges::any_of(allowedPrefixes, [&](const auto& prefix) {
      return ql::starts_with(iri, prefix);
    });
    if (!allowed) {
      throw std::runtime_error(absl::StrCat(
          "SERVICE request to <", iri,
          "> is not allowed because IRI does not match any of the allowed IRI "
          "prefixes. To change the whitelist, set the "
          "\"service-allowed-iri-prefixes\" runtime parameter"));
    }
  }
}

// ____________________________________________________________________________
Result Service::computeResultImpl(bool requestLaziness) {
  // Get the URL of the SPARQL endpoint.
  if (getRuntimeParameter<&RuntimeParameters::syntaxTestMode_>()) {
    return makeNeutralElementResultForSilentFail();
  }

  throwIfIriNotWhitelisted();

  ad_utility::httpUtils::Url serviceUrl{
      parsedServiceClause_.serviceIri_.getContent()};

  // Construct the query to be sent to the SPARQL endpoint.
  std::string serviceQuery =
      absl::StrCat(parsedServiceClause_.prologue_, "\nSELECT ",
                   getSelectClauseVariables(), " ", getGraphPattern());
  AD_LOG_INFO << "Sending SERVICE query to remote endpoint "
              << "(protocol: " << serviceUrl.protocolAsString()
              << ", host: " << serviceUrl.host()
              << ", port: " << serviceUrl.port()
              << ", target: " << serviceUrl.target() << ")" << std::endl
              << serviceQuery << std::endl;

  // If enabled, prefer QLever's binary format (which only other QLever
  // instances that support the same version of the format understand, see
  // `ad_utility::binaryQleverExportVersion`) over JSON.
  const std::string& sparqlJson =
      ad_utility::toString(ad_utility::MediaType::sparqlJson);
  const std::string accept =
      getRuntimeParameter<&RuntimeParameters::binaryServiceEnabled_>()
          ? absl::StrCat(
                ad_utility::toString(ad_utility::MediaType::binaryQleverExport),
                ",", sparqlJson, ";q=0.9")
          : sparqlJson;

  // Send the query to the remote endpoint. Redirects are handled automatically
  // by the HTTP client up to the limit specified by the runtime parameter
  // `service-max-redirects`.
  const size_t maxRedirects =
      getRuntimeParameter<&RuntimeParameters::serviceMaxRedirects_>();
  HttpOrHttpsResponse response = getResultFunction_(
      serviceUrl, cancellationHandle(), boost::beast::http::verb::post,
      serviceQuery, "application/sparql-query", accept, maxRedirects);

  auto throwErrorWithContext = [this, &response](std::string_view sv) {
    this->throwErrorWithContext(sv, std::move(response).readResponseHead(100));
  };

  // Verify status and content-type of the response.
  if (response.status_ != boost::beast::http::status::ok) {
    throwErrorWithContext(absl::StrCat(
        "SERVICE responded with HTTP status code: ",
        static_cast<int>(response.status_), ", ",
        toStd(boost::beast::http::obsolete_reason(response.status_))));
  }

  if (ad_utility::toMediaType(response.contentType_) ==
      ad_utility::MediaType::binaryQleverExport) {
    AD_LOG_DEBUG << "The result of the SERVICE is transferred in QLever's "
                    "binary format"
                 << std::endl;
    return computeBinaryResult(requestLaziness, std::move(response));
  }
  auto contentType = ad_utility::utf8ToLower(response.contentType_);
  if (!ql::starts_with(contentType, sparqlJson)) {
    throwErrorWithContext(absl::StrCat(
        "QLever requires the endpoint of a SERVICE to send the result as '",
        sparqlJson, "' but the endpoint sent '", response.contentType_, "'"));
  }

  // Prepare the expected Variables as keys for the JSON-bindings. We can't wait
  // for the variables sent in the response as they're maybe not read before
  // the bindings.
  std::vector<std::string> expVariableKeys;
  ql::ranges::transform(parsedServiceClause_.visibleVariables_,
                        std::back_inserter(expVariableKeys),
                        [](const Variable& v) { return v.name().substr(1); });

  auto body = ad_utility::LazyJsonParser::parse(std::move(response.body_),
                                                {"results", "bindings"});

  // Note: The `body`-generator also keeps the complete response connection
  // alive, so we have no lifetime issue here(see `HttpRequest::send` for
  // details).
  auto generator =
      computeResultLazily(expVariableKeys, std::move(body), !requestLaziness);
  return requestLaziness
             ? Result{std::move(generator), resultSortedOn()}
             : Result{ad_utility::getSingleElement(std::move(generator)),
                      resultSortedOn()};
}

// _____________________________________________________________________________
Result Service::computeBinaryResult(bool requestLaziness,
                                    HttpOrHttpsResponse response) {
  return qlever::binary_export::importBinaryHttpResponse(
      requestLaziness, std::move(response), *getExecutionContext(),
      ad_utility::transform(parsedServiceClause_.visibleVariables_,
                            &Variable::name),
      getRuntimeParameter<&RuntimeParameters::serviceMaxBinaryBatchSize_>(),
      cancellationHandle());
}

// _____________________________________________________________________________
template <size_t I>
void Service::writeJsonResult(const std::vector<std::string>& vars,
                              const nlohmann::json& partJson,
                              IdTable* idTablePtr, LocalVocab* localVocab,
                              BlankNodeAdder& blankNodeAdder, size_t& rowIdx) {
  IdTableStatic<I> idTable = std::move(*idTablePtr).toStatic<I>();
  checkCancellation();

  auto writeBindings = [&](const nlohmann::json& bindings, size_t& rowIdx) {
    for (const auto& binding : bindings) {
      idTable.emplace_back();
      for (size_t colIdx = 0; colIdx < vars.size(); ++colIdx) {
        TripleComponent tc = binding.contains(vars[colIdx])
                                 ? bindingToTripleComponent(
                                       binding[vars[colIdx]], blankNodeAdder)
                                 : TripleComponent::UNDEF();

        idTable(rowIdx, colIdx) =
            toValueId(std::move(tc), getIndex(), *localVocab);
      }
      rowIdx++;
      checkCancellation();
    }
  };

  // The LazyJsonParser only yields partJsons containing the "bindings" array,
  // therefore we can assume its existence here.
  AD_CORRECTNESS_CHECK(partJson.contains("results") &&
                       partJson["results"].contains("bindings") &&
                       partJson["results"]["bindings"].is_array());
  writeBindings(partJson["results"]["bindings"], rowIdx);

  *idTablePtr = std::move(idTable).toDynamic();
  checkCancellation();
}

namespace {
// Convert a `Range` to a `CachingInputRange` by moving it into a
// `CachingTransformInputRange` with a trivial transformation. This enables the
// usage of the `Range` with the additional interface and caching properties of
// the `CachingInputRange`.
CPP_template(typename Range)(requires ad_utility::Rvalue<Range &&>)
auto moveToCachingInputRange(Range&& range) {
  return ad_utility::CachingTransformInputRange(
      AD_FWD(range), [](auto& input) { return std::move(input); });
}
}  // namespace

// ____________________________________________________________________________
Result::LazyResult Service::computeResultLazily(
    std::vector<std::string> vars, ad_utility::LazyJsonParser::Generator body,
    bool singleIdTable) {
  using LC = Result::IdTableLoopControl;
  // The `blankNodeAdder` is shared by all the blocks of the result, because
  // blank node labels are scoped to the complete result of the SERVICE, while
  // the `LazyJsonParser` splits that result into one part per response chunk.
  // An adder per part would give the same label different `Id`s.
  //
  // Its `LocalVocab` owns the blocks of blank node indices for the whole
  // result, and `yieldPair` merges it into the `LocalVocab` of each block that
  // is yielded, which keeps those `Id`s alive. NOTE: `LocalVocab::mergeWith`
  // marks its argument as "copied", after which no more words may be added to
  // it, but blank node indices are exempt from that limitation. So the adder's
  // `LocalVocab` can be merged once per block, as long as only blank nodes go
  // into it; the words of the bindings stay in the per-block `localVocab`.
  auto get = [service = this, vars = std::move(vars), singleIdTable,
              inputRange = moveToCachingInputRange(std::move(body)),
              localVocab = LocalVocab{allocator()},
              blankNodeAdder =
                  BlankNodeAdder{getIndex().getBlankNodeManager(),
                                 getExecutionContext()->getAllocator()},
              idTable = IdTable{getResultWidth(),
                                getExecutionContext()->getAllocator()},
              rowIdx = size_t{0}, varsChecked = false,
              resultExists = false]() mutable {
    auto yieldPair = [&idTable, &localVocab, &blankNodeAdder]() {
      localVocab.mergeWith(blankNodeAdder.localVocab_);
      return Result::IdTableVocabPair{std::move(idTable),
                                      std::move(localVocab)};
    };
    auto& details = inputRange.underlyingView().base().details();
    try {
      while (auto partJsonOpt = inputRange.get()) {
        const nlohmann::json& partJson = partJsonOpt.value();
        if (partJson.contains("head")) {
          AD_CORRECTNESS_CHECK(!varsChecked);
          service->verifyVariables(partJson["head"], details);
          varsChecked = true;
        }

        ad_utility::callFixedSizeVi(service->getResultWidth(), [&](auto width) {
          return service->writeJsonResult<width>(
              vars, partJson, &idTable, &localVocab, blankNodeAdder, rowIdx);
        });
        resultExists = true;
        if (!singleIdTable) {
          Result::IdTableVocabPair pair = yieldPair();
          idTable.clear();
          localVocab = LocalVocab{service->allocator()};
          rowIdx = 0;
          return LC::yieldValue(std::move(pair));
        }
      }
    } catch (const ad_utility::LazyJsonParser::Error& e) {
      service->throwErrorWithContext(
          absl::StrCat("Parser failed with error: '", e.what(), "'"),
          details.first100_, details.last100_);
    }

    // As the LazyJsonParser only passes parts of the result that match
    // the expected structure, no result implies an unexpected
    // structure.
    if (!resultExists) {
      service->throwErrorWithContext(
          "JSON result does not have the expected structure (results "
          "section "
          "missing)",
          details.first100_, details.last100_);
    }

    if (!varsChecked) {
      service->throwErrorWithContext(
          "JSON result does not have the expected structure (head "
          "section "
          "missing)",
          details.first100_, details.last100_);
    }

    if (singleIdTable) {
      return LC::breakWithValue(yieldPair());
    }
    return LC::makeBreak();
  };
  return Result::LazyResult{
      ad_utility::InputRangeFromLoopControlGet{std::move(get)}};
}

// ____________________________________________________________________________
std::optional<std::string> Service::getSiblingValuesClause() const {
  if (!siblingInfo_.has_value()) {
    return std::nullopt;
  }
  const auto& [siblingResult, siblingVars, _] = siblingInfo_.value();
  AD_CORRECTNESS_CHECK(siblingResult != nullptr);

  checkCancellation();

  const auto& idTable = siblingResult->idTableView();
  // Columns that contain `UNDEF` are not pushed down (see the loop below).
  //
  // NOTE: A row with `UNDEF` matches the same remote rows as a row with a value
  // in that column, so the remote endpoint would return these rows more than
  // once (see #4010). This is conservative, only rows that can match the same
  // remote row cause duplicates, and can be refined if there is a concrete
  // need for it.
  auto containsUndef = [&idTable](ColumnIndex columnIdx) {
    return ql::ranges::any_of(idTable.getColumn(columnIdx), Id::isUndefinedL);
  };

  std::vector<ColumnIndex> commonColumnIndices;
  std::string vars = "(";
  for (const auto& localVar : parsedServiceClause_.visibleVariables_) {
    auto it = siblingVars.find(localVar);
    if (it == siblingVars.end()) {
      continue;
    }
    const auto& [columnIdx, undefStatus] = it->second;
    if (undefStatus == ColumnIndexAndTypeInfo::PossiblyUndefined &&
        containsUndef(columnIdx)) {
      continue;
    }
    absl::StrAppend(&vars, it->first.name(), " ");
    commonColumnIndices.push_back(columnIdx);
    checkCancellation();
  }
  if (commonColumnIndices.empty()) {
    runtimeInfo().addDetail("optimized-with-sibling-result", "no");
    return std::nullopt;
  }
  vars.back() = ')';

  checkCancellation();

  // Creates a single row of the values clause or an empty string on error.
  auto createValueRow = [&](size_t rowIndex) -> std::string {
    std::string row = "(";
    for (const auto& columnIdx : commonColumnIndices) {
      const auto& optStr =
          idToValueForValuesClause(getIndex(), idTable(rowIndex, columnIdx),
                                   siblingResult->localVocab());

      if (!optStr.has_value()) {
        return "";
      }
      absl::StrAppend(&row, optStr.value(), " ");
    }
    row.back() = ')';
    return row;
  };

  ad_utility::HashSet<std::string> rowSet;
  std::string values = " { ";
  for (size_t rowIndex = 0; rowIndex < idTable.size(); ++rowIndex) {
    std::string row = createValueRow(rowIndex);
    if (row.empty() || rowSet.contains(row)) {
      continue;
    }
    rowSet.insert(row);

    absl::StrAppend(&values, row, " ");
    checkCancellation();
  }

  return "VALUES " + vars + values + "} ";
}

// ____________________________________________________________________________
TripleComponent Service::bindingToTripleComponent(
    const nlohmann::json& binding, BlankNodeAdder& blankNodeAdder) const {
  if (!binding.contains("type") || !binding.contains("value")) {
    throw std::runtime_error(absl::StrCat(
        "Missing type or value field in binding. The binding is: '",
        binding.dump(), "'"));
  }

  const auto type = binding["type"].get<std::string_view>();
  const auto value = binding["value"].get<std::string_view>();

  TripleComponent tc;
  // NOTE: The type `typed-literal` is not part of the official SPARQL 1.1
  // standard, but was mentioned in a pre SPARQL 1.1 WG note and used by
  // Virtuoso until the summer of 2025. It is therefore still produced by
  // some SPARQL endpoints, and we therefore support parsing it.
  if (type == "literal" || type == "typed-literal") {
    if (binding.contains("datatype")) {
      tc = TurtleParser<TokenizerCtre>::literalAndDatatypeToTripleComponent(
          value,
          TripleComponent::Iri::fromIrirefWithoutBrackets(
              binding["datatype"].get<std::string_view>()),
          getIndex().encodedIriManager());
    } else if (binding.contains("xml:lang")) {
      tc = TripleComponent::Literal::literalWithNormalizedContent(
          value, binding["xml:lang"].get<std::string>());
    } else {
      tc = TripleComponent::Literal::literalWithNormalizedContent(value);
    }
  } else if (type == "uri") {
    tc = TripleComponent::Iri::fromIrirefWithoutBrackets(value);
  } else if (type == "bnode") {
    // In the SPARQL JSON format, the label of a blank node is stored without
    // the leading `_:`.
    tc = blankNodeAdder.getBlankNodeIndexForLabelWithoutPrefix(value);
  } else {
    throw std::runtime_error(absl::StrCat("Type ", type,
                                          " is undefined. The binding is: '",
                                          binding.dump(), "'"));
  }
  return tc;
}

// ____________________________________________________________________________
Result Service::makeNeutralElementResultForSilentFail() const {
  IdTable idTable{getResultWidth(), getExecutionContext()->getAllocator()};
  idTable.emplace_back();
  for (size_t colIdx = 0; colIdx < getResultWidth(); ++colIdx) {
    idTable(0, colIdx) = Id::makeUndefined();
  }
  return {std::move(idTable), resultSortedOn(), LocalVocab{allocator()}};
}

// ____________________________________________________________________________
void Service::verifyVariables(
    const nlohmann::json& head,
    const ad_utility::LazyJsonParser::Details& details) const {
  std::vector<std::string> vars;
  try {
    vars = head.at("vars").get<std::vector<std::string>>();
  } catch (...) {
    throw std::runtime_error(
        absl::StrCat("JSON result does not have the expected structure, as its "
                     "\"head\" section is not according to the SPARQL "
                     "standard. The \"head\" section is: '",
                     head.dump(), "'."));
  }

  ad_utility::HashSet<Variable> responseVars;
  for (const auto& v : vars) {
    responseVars.emplace("?" + v);
  }
  ad_utility::HashSet<Variable> expectedVars(
      parsedServiceClause_.visibleVariables_.begin(),
      parsedServiceClause_.visibleVariables_.end());

  if (responseVars != expectedVars) {
    throwErrorWithContext(
        absl::StrCat("Header row of JSON result for SERVICE query is \"",
                     absl::StrCat("?", absl::StrJoin(vars, " ?")),
                     "\", but expected \"",
                     absl::StrJoin(parsedServiceClause_.visibleVariables_, " ",
                                   Variable::AbslFormatter),
                     "\". Probable cause: The remote endpoint sent a JSON "
                     "response that is not according to the SPARQL Standard"),
        details.first100_, details.last100_);
  }
}

// ____________________________________________________________________________
void Service::throwErrorWithContext(std::string_view msg,
                                    std::string_view first100,
                                    std::string_view last100) const {
  const ad_utility::httpUtils::Url serviceUrl{
      parsedServiceClause_.serviceIri_.getContent()};

  throw std::runtime_error(absl::StrCat(
      "Error while executing a SERVICE request to <", serviceUrl.asString(),
      ">: ", msg, ". First 100 bytes of the response: '", first100,
      (last100.empty() ? "'"
                       : absl::StrCat(", last 100 bytes: '", last100, "'"))));
}

// ____________________________________________________________________________
std::optional<std::string> Service::idToValueForValuesClause(
    const Index& index, Id id, const LocalVocab& localVocab) {
  using enum Datatype;
  const auto& optionalStringAndXsdType =
      ql::exportIds::idToStringAndType(index, id, localVocab);
  if (!optionalStringAndXsdType.has_value()) {
    AD_CORRECTNESS_CHECK(id.getDatatype() == Undefined);
    return "UNDEF";
  }
  const auto& [value, xsdType] = optionalStringAndXsdType.value();

  switch (id.getDatatype()) {
    case BlankNodeIndex:
      // Blank nodes are not allowed in a values clause. Additionally blank
      // nodes across a SERVICE endpoint are disjoint anyway, so rows that
      // contain blank nodes will never create matches and we can safely omit
      // them.
      return std::nullopt;
    case Int:
    case Bool:
      return value;
    case Double:
      // `NaN`, `INF` and `-INF` are only valid as typed literals.
      if (std::isfinite(id.getDouble())) {
        return value;
      }
      return absl::StrCat("\"", value, "\"^^<", xsdType, ">");
    default:
      if (xsdType) {
        return absl::StrCat("\"", value, "\"^^<", xsdType, ">");
      } else if (ql::starts_with(value, '<')) {
        return value;
      } else {
        return RdfEscaping::validRDFLiteralFromNormalized(value);
      }
  }
}

namespace {
// Replace `op` by its child as long as it is a `Sort` or `StripColumns`
// operation. These only reorder or project the result of their single child
// (a `StripColumns` is put on top of a `Service` whenever the query above does
// not need all of its variables, e.g. for a `GROUP BY`). Return `false` if one
// of them is constrained by a `LIMIT` or `OFFSET`, then the sibling
// optimization must not be applied.
//
// NOTE: Handling `StripColumns` here should not be necessary in the long run.
// That operation is expected to become redundant (each operation stripping its
// unused columns itself), and the `StripColumns` case can then be removed here
// again.
bool skipSortAndStripColumns(std::shared_ptr<Operation>& op) {
  while (std::dynamic_pointer_cast<Sort>(op) ||
         std::dynamic_pointer_cast<StripColumns>(op)) {
    if (!op->getLimitOffset().isUnconstrained()) {
      return false;
    }
    const auto& children = op->getChildren();
    AD_CORRECTNESS_CHECK(children.size() == 1);
    op = children[0]->getRootOperation();
  }
  return true;
}

// The variables of the `sibling` that may be used for the `VALUES` clause are
// those that are also visible at the top of both original subtrees (before
// `skipSortAndStripColumns` was applied). A variable hidden by a
// `StripColumns` (e.g. a variable that is not selected by a subquery) is a
// different variable from an equally named one on the other side, so it must
// not be constrained.
VariableToColumnMap getSiblingVariables(const Operation& sibling,
                                        const Operation& outerLeft,
                                        const Operation& outerRight) {
  auto variables = sibling.getExternallyVisibleVariableColumns();
  const auto& visibleLeft = outerLeft.getExternallyVisibleVariableColumns();
  const auto& visibleRight = outerRight.getExternallyVisibleVariableColumns();
  ql::erase_if(variables, [&visibleLeft, &visibleRight](const auto& varAndCol) {
    const auto& var = varAndCol.first;
    return !visibleLeft.contains(var) || !visibleRight.contains(var);
  });
  return variables;
}
}  // namespace

// ____________________________________________________________________________
bool Service::mayPrecomputeSibling(std::shared_ptr<Operation> op) {
  return skipSortAndStripColumns(op) &&
         std::dynamic_pointer_cast<Service>(op) != nullptr;
}

// ____________________________________________________________________________
void Service::precomputeSiblingResult(std::shared_ptr<Operation> left,
                                      std::shared_ptr<Operation> right,
                                      bool rightOnly, bool requestLaziness) {
  AD_CORRECTNESS_CHECK(left && right);

  // Remember the original operations, needed for `getSiblingVariables`.
  const auto outerLeft = left;
  const auto outerRight = right;
  if (!skipSortAndStripColumns(left) || !skipSortAndStripColumns(right)) {
    return;
  }

  auto a = std::dynamic_pointer_cast<Service>(left);
  auto b = std::dynamic_pointer_cast<Service>(right);

  // The sibling is only precomputed iff
  // - SERVICE caching is disabled
  // - `rightOnly` is true and the right operation is a Service
  // - or exactly one of the operations is a Service. If we could estimate
  // the result size of a Service, the Service with the smaller result could
  // be used as a sibling here.
  if (getRuntimeParameter<&RuntimeParameters::cacheServiceResults_>() ||
      (rightOnly && !static_cast<bool>(b)) ||
      (!rightOnly && static_cast<bool>(a) == static_cast<bool>(b))) {
    return;
  }

  const auto& [service, sibling] = [&]() {
    if (a) {
      return std::tie(a, right);
    } else {
      AD_CORRECTNESS_CHECK(b);
      return std::tie(b, left);
    }
  }();
  AD_CORRECTNESS_CHECK(service != nullptr);

  // If this operation is constrained by a `LIMIT` or `OFFSET` we can't apply
  // the optimization.
  if (!service->getLimitOffset().isUnconstrained()) {
    return;
  }

  auto siblingVariables =
      getSiblingVariables(*sibling, *outerLeft, *outerRight);

  auto addRuntimeInfo = [&](bool siblingUsed) {
    std::string_view v = siblingUsed ? "yes"sv : "no"sv;
    service->runtimeInfo().addDetail("optimized-with-sibling-result", v);
    sibling->runtimeInfo().addDetail("used-to-optimize-service-sibling", v);
  };

  auto siblingResult = sibling->getResult(
      false, requestLaziness ? ComputationMode::LAZY_IF_SUPPORTED
                             : ComputationMode::FULLY_MATERIALIZED);

  if (siblingResult->isFullyMaterialized()) {
    bool resultIsSmall =
        siblingResult->idTableView().size() <=
        getRuntimeParameter<&RuntimeParameters::serviceMaxValueRows_>();
    if (resultIsSmall) {
      service->siblingInfo_.emplace(siblingResult, std::move(siblingVariables),
                                    std::string{sibling->getCacheKey()});
    }
    sibling->precomputedResultBecauseSiblingOfService() =
        std::move(siblingResult);
    addRuntimeInfo(resultIsSmall);
    return;
  }

  // Start materializing the lazy `siblingResult`.
  size_t rows = 0;
  std::vector<Result::IdTableVocabPair> resultPairs;
  // We move the results into a `CachingTransformInputRange` because it will
  // track the last accessed result and continue at the first unaccessed
  // result with subsequent calls to get(). Therefore, we do not need to
  // keep and pass an iterator to the sibling result if the max row threshold
  // is exceeded
  auto generator = moveToCachingInputRange(siblingResult->idTables());
  const size_t maxValueRows =
      getRuntimeParameter<&RuntimeParameters::serviceMaxValueRows_>();
  while (auto pairOpt = generator.get()) {
    auto& pair = pairOpt.value();
    rows += pair.idTable_.size();
    resultPairs.push_back(std::move(pair));

    if (rows > maxValueRows) {
      // Stop precomputation as the size of `siblingResult` exceeds the
      // threshold it is not useful for the service operation. Pass the
      // partially materialized result to the sibling.
      std::vector<Result::LazyResult> viewCollection;
      viewCollection.emplace_back(
          moveToCachingInputRange(std::move(resultPairs)));
      viewCollection.emplace_back(std::move(generator));
      sibling->precomputedResultBecauseSiblingOfService() =
          sibling->makeShared<const Result>(
              Result::LazyResult{
                  ad_utility::OwningViewNoConst{std::move(viewCollection)} |
                  ql::views::join},
              siblingResult->sortedBy());
      addRuntimeInfo(false);
      return;
    }
  }

  // The `siblingResult` has been fully materialized, so it can now be
  // used in both sibling and service.
  Result::IdTableVocabPair siblingPair(
      IdTable{sibling->getResultWidth(), sibling->allocator()},
      LocalVocab{sibling->allocator()});
  siblingPair.idTable_.reserve(rows);

  for (auto& pair : resultPairs) {
    siblingPair.idTable_.insertAtEnd(pair.idTable_);
    siblingPair.localVocab_.mergeWith(pair.localVocab_);
  }

  service->siblingInfo_.emplace(
      service->makeShared<Result>(std::move(siblingPair),
                                  siblingResult->sortedBy()),
      std::move(siblingVariables), std::string{sibling->getCacheKey()});

  sibling->precomputedResultBecauseSiblingOfService() =
      service->siblingInfo_->precomputedResult_;
  addRuntimeInfo(true);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Service::cloneImpl() const {
  auto service = std::make_unique<Service>(
      _executionContext, parsedServiceClause_, getResultFunction_);
  service->cacheBreaker_ = cacheBreaker_;
  return service;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Service::makeTreeWithStrippedColumns(
    const std::set<Variable>& requestedVariables) const {
  // Keep only the visible variables that the parent requests.
  auto contained = [&](const auto& var) {
    return ad_utility::contains(requestedVariables, var);
  };
  auto visibleVariables = parsedServiceClause_.visibleVariables_ |
                          ql::views::filter(contained) | ::ranges::to_vector;
  if (parsedServiceClause_.visibleVariables_.size() ==
      visibleVariables.size()) {
    return std::nullopt;
  }

  // If the parent requests none of the variables, keep the `Service` as is and
  // let the caller add a `StripColumns` on top (a `Service` without visible
  // variables sends `SELECT *` and then rejects the response, because it
  // contains variables that the `Service` does not expect).
  if (visibleVariables.empty()) {
    return std::nullopt;
  }

  // The new `Service` requests only the remaining variables from the remote
  // endpoint.
  parsedQuery::Service parsedServiceClause = parsedServiceClause_;
  parsedServiceClause.visibleVariables_ = std::move(visibleVariables);

  return ad_utility::makeExecutionTree<Service>(getExecutionContext(),
                                                std::move(parsedServiceClause),
                                                getResultFunction_);
}

#endif
