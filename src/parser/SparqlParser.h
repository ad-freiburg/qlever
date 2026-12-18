// Copyright 2022, University of Freiburg,
//                 Chair of Algorithms and Data Structures.
// Author: Julian Mundhahs (mundhahj@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_PARSER_SPARQLPARSER_H
#define QLEVER_SRC_PARSER_SPARQLPARSER_H

#include <string>

#include "global/Id.h"
#include "parser/ParsedQuery.h"
#include "util/Allocator.h"
#include "util/BlankNodeManager.h"

// The SPARQL parser used by QLever. The actual parsing is delegated to a parser
// that is based on ANTLR4, which recognises the complete SPARQL 1.1 QL grammar.
// For valid SPARQL queries that are not supported by QLever a reasonable error
// message is given.
class SparqlParser {
 public:
  // How the IRIs of a query are validated: `FromRuntimeParameter` follows the
  // runtime parameter `strict-iri-validation`, `Lenient` never validates them
  // strictly. The latter is for queries that QLever has stored itself and
  // parses again (like the query of a materialized view), which must not fail
  // when the runtime parameter has been changed since they were stored.
  enum class IriValidation { FromRuntimeParameter, Lenient };

  // `datasets` are fixed datasets as per the SPARQL protocol. These cannot be
  // overwritten from inside the query (using `FROM`) or update (using `USING`).
  // Passing no datasets means that the datasets are set normally from the
  // query or update. The containers of the result and the ones that are only
  // needed during parsing use the `allocator`. Each result stores a copy of
  // the `encodedIriManager` (see `ParsedQuery::encodedIriManager_`).
  static ParsedQuery parseQuery(
      const EncodedIriManager* encodedIriManager,
      qlever::Allocator<Id> allocator, std::string query,
      const std::vector<DatasetClause>& datasets = {},
      IriValidation iriValidation = IriValidation::FromRuntimeParameter);
  static std::vector<ParsedQuery> parseUpdate(
      ad_utility::BlankNodeManager* bnodeManager,
      const EncodedIriManager* encodedIriManager,
      qlever::Allocator<Id> allocator, std::string update,
      const std::vector<DatasetClause>& datasets = {});

  // Same as the two functions above, but each result shares the ownership of
  // the `encodedIriManager` instead of storing a copy of it.
  static ParsedQuery parseQuery(
      std::shared_ptr<const EncodedIriManager> encodedIriManager,
      qlever::Allocator<Id> allocator, std::string query,
      const std::vector<DatasetClause>& datasets = {},
      IriValidation iriValidation = IriValidation::FromRuntimeParameter);
  static std::vector<ParsedQuery> parseUpdate(
      ad_utility::BlankNodeManager* bnodeManager,
      std::shared_ptr<const EncodedIriManager> encodedIriManager,
      qlever::Allocator<Id> allocator, std::string update,
      const std::vector<DatasetClause>& datasets = {});
};

#endif  // QLEVER_SRC_PARSER_SPARQLPARSER_H
