//  Copyright 2022-2025, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SPARQLPARSERHELPERS_H
#define QLEVER_SPARQLPARSERHELPERS_H

#include <memory>
#include <optional>
#include <string>

#include "global/Id.h"
#include "parser/ParsedQuery.h"
#include "parser/ParserAndVisitorBase.h"
#include "parser/SparqlNestingLimitParser.h"
#include "sparqlParser/SparqlQleverVisitor.h"
#include "util/Allocator.h"
#include "util/BlankNodeManager.h"

namespace sparqlParserHelpers {
// The actual `ParserAndVisitor` class that can be used to fully parse SPARQL
// using the automatically generated parser + the manually written
// `SparqlQLeverVisitor`.
//
// NOTE: The parser is a `NestingLimitParser`, which rejects input that is
// nested too deeply, see there for details.
struct ParserAndVisitor
    : public ParserAndVisitorBase<SparqlQleverVisitor, NestingLimitParser> {
 private:
  using Base = ParserAndVisitorBase<SparqlQleverVisitor, NestingLimitParser>;

  struct UnescapedInput {
    std::string input_;
    std::optional<std::string> warning_;
  };

  // Unescapes unicode sequences like \U01234567 and \u0123 in the input string
  // before beginning with actual parsing as the SPARQL standard mandates. This
  // works identically with and without ICU support. Surrogate pairs (two \u
  // escapes) are combined, but with a warning because SPARQL 1.2 forbids them.
  static UnescapedInput unescapeUnicodeSequences(std::string input);

  // Called by the public constructors with the already unescaped input. A
  // warning from the unescaping is added to every parsed operation.
  ParserAndVisitor(
      UnescapedInput input, ad_utility::BlankNodeManager* blankNodeManager,
      const EncodedIriManager* encodedIriManager,
      qlever::Allocator<Id> allocator,
      std::optional<ParsedQuery::DatasetClauses> datasetClauses,
      SparqlQleverVisitor::DisableSomeChecksOnlyForTesting disableSomeChecks);

 public:
  // The `input` is unescaped via `unescapeUnicodeSequences` before parsing.
  // The `allocator` is used for the containers of the parsed query and for
  // the ones that are only needed during parsing, see `SparqlQleverVisitor`.
  ParserAndVisitor(
      ad_utility::BlankNodeManager* blankNodeManager,
      const EncodedIriManager* encodedIriManager,
      qlever::Allocator<Id> allocator, std::string input,
      std::optional<ParsedQuery::DatasetClauses> datasetClauses = std::nullopt,
      SparqlQleverVisitor::DisableSomeChecksOnlyForTesting disableSomeChecks =
          SparqlQleverVisitor::DisableSomeChecksOnlyForTesting::False);
  ParserAndVisitor(
      ad_utility::BlankNodeManager* blankNodeManager,
      const EncodedIriManager* encodedIriManager,
      qlever::Allocator<Id> allocator, std::string input,
      SparqlQleverVisitor::PrefixMap prefixes,
      std::optional<ParsedQuery::DatasetClauses> datasetClauses = std::nullopt,
      SparqlQleverVisitor::DisableSomeChecksOnlyForTesting disableSomeChecks =
          SparqlQleverVisitor::DisableSomeChecksOnlyForTesting::False);
};
}  // namespace sparqlParserHelpers

#endif  // QLEVER_SPARQLPARSERHELPERS_H
