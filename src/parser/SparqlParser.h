// Copyright 2022, University of Freiburg,
//                 Chair of Algorithms and Data Structures.
// Author: Julian Mundhahs (mundhahj@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_PARSER_SPARQLPARSER_H
#define QLEVER_SRC_PARSER_SPARQLPARSER_H

#include <memory>
#include <string>
#include <vector>

#include "global/Id.h"
#include "parser/ParsedQuery.h"
#include "parser/SparqlParserSettings.h"
#include "util/Allocator.h"
#include "util/BlankNodeManager.h"

// The SPARQL parser used by QLever. The actual parsing is delegated to a parser
// that is based on ANTLR4, which recognises the complete SPARQL 1.1 QL grammar.
// For valid SPARQL queries that are not supported by QLever a reasonable error
// message is given.
class SparqlParser {
 public:
  // Everything that the result of parsing depends on, apart from the operation
  // itself and the fixed datasets. The parser gets no other state, in
  // particular it doesn't read the runtime parameters, the clock, or any state
  // of an index or a `Qlever` instance (see `misc/check-parser-inputs.sh`).
  // Blank nodes in updates are the only exception: they need the
  // `BlankNodeManager` of the index, see `parseUpdate`.
  struct Context {
    // The IRIs that this manager encodes are directly encoded into an `Id`.
    // Each result shares the ownership of the manager (see
    // `ParsedQuery::encodedIriManager_`). Must not be null.
    std::shared_ptr<const EncodedIriManager> encodedIriManager_;
    // The allocator for the containers of the result and the ones that are
    // only needed during parsing.
    qlever::Allocator<Id> allocator_;
    // See `SparqlParserSettings`, and `ParsedQuery::parserSettings_`.
    SparqlParserSettings settings_;

    // All three members have to be given explicitly, so that no caller
    // silently uses the default settings instead of the runtime parameters.
    Context(std::shared_ptr<const EncodedIriManager> encodedIriManager,
            qlever::Allocator<Id> allocator, SparqlParserSettings settings);
  };

  // `datasets` are fixed datasets as per the SPARQL protocol. These cannot be
  // overwritten from inside the query (using `FROM`) or update (using `USING`).
  // Passing no datasets means that the datasets are set normally from the
  // query or update.
  static ParsedQuery parseQuery(
      const Context& context, std::string query,
      const std::vector<DatasetClause>& datasets = {});

  // The blank nodes in the templates of the update get new `Id`s from the
  // `bnodeManager`, so the result can only be executed on the index that
  // `bnodeManager` belongs to.
  static std::vector<ParsedQuery> parseUpdate(
      ad_utility::BlankNodeManager* bnodeManager, const Context& context,
      std::string update, const std::vector<DatasetClause>& datasets = {});
};

#endif  // QLEVER_SRC_PARSER_SPARQLPARSER_H
