// Copyright 2022, University of Freiburg,
//                 Chair of Algorithms and Data Structures.
// Author: Julian Mundhahs (mundhahj@informatik.uni-freiburg.de)

#include "parser/SparqlParser.h"

#include "parser/SparqlParserHelpers.h"

using AntlrParser = SparqlAutomaticParser;

using BnodeMgr = ad_utility::BlankNodeManager*;

namespace {
// _____________________________________________________________________________
// Parse the given string as the given clause. If the datasets are not empty,
// then they are fixed during the parsing and cannot be changed by the SPARQL.
template <typename ContextType>
auto parseOperation(BnodeMgr bnodeMgr, const SparqlParser::Context& context,
                    ContextType* (SparqlAutomaticParser::*f)(void),
                    std::string operation,
                    const std::vector<DatasetClause>& datasets) {
  AD_CONTRACT_CHECK(context.encodedIriManager_ != nullptr);
  using S = std::string;
  // The sixth argument is the `PrefixMap` for QLever's internal IRIs.
  // The seventh argument are the datasets from outside the query, which
  // override any datasets in the query.
  sparqlParserHelpers::ParserAndVisitor p{
      bnodeMgr,
      context.encodedIriManager_.get(),
      context.allocator_,
      context.settings_,
      std::move(operation),
      {{S{QLEVER_INTERNAL_PREFIX_NAME}, S{QLEVER_INTERNAL_PREFIX_IRI}}},
      datasets.empty()
          ? std::nullopt
          : std::optional(parsedQuery::DatasetClauses::fromClauses(datasets))};
  auto resultOfParseAndRemainingText = p.parseTypesafe(f);
  // The query rule ends with <EOF> so the parse always has to consume the whole
  // input. If this is not the case a ParseException should have been thrown at
  // an earlier point.
  AD_CONTRACT_CHECK(resultOfParseAndRemainingText.remainingText_.empty());
  return std::move(resultOfParseAndRemainingText.resultOfParse_);
}

// _____________________________________________________________________________
// Store the parts of the `context` that are needed after the parsing in the
// `parsedQuery`.
void storeContext(ParsedQuery& parsedQuery,
                  const SparqlParser::Context& context) {
  parsedQuery.encodedIriManager_ = context.encodedIriManager_;
  parsedQuery.parserSettings_ = context.settings_;
}
}  // namespace

// _____________________________________________________________________________
SparqlParser::Context::Context(
    std::shared_ptr<const EncodedIriManager> encodedIriManager,
    qlever::Allocator<Id> allocator, SparqlParserSettings settings)
    : encodedIriManager_{std::move(encodedIriManager)},
      allocator_{std::move(allocator)},
      settings_{settings} {
  AD_CONTRACT_CHECK(encodedIriManager_ != nullptr);
}

// _____________________________________________________________________________
ParsedQuery SparqlParser::parseQuery(
    const Context& context, std::string query,
    const std::vector<DatasetClause>& datasets) {
  ad_utility::BlankNodeManager bnodeMgr;
  auto res = parseOperation(&bnodeMgr, context, &AntlrParser::query,
                            std::move(query), datasets);
  // Queries never contain blank nodes in the body since they are always turned
  // into internal variables.
  AD_CORRECTNESS_CHECK(bnodeMgr.numBlocksUsed() == 0);
  storeContext(res, context);
  return res;
}

// _____________________________________________________________________________
std::vector<ParsedQuery> SparqlParser::parseUpdate(
    BnodeMgr bnodeMgr, const Context& context, std::string update,
    const std::vector<DatasetClause>& datasets) {
  auto res = parseOperation(bnodeMgr, context, &AntlrParser::update,
                            std::move(update), datasets);
  for (auto& parsedUpdate : res) {
    storeContext(parsedUpdate, context);
  }
  return res;
}
