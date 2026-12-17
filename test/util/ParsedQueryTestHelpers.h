// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Tomas Damek <tomas.damek@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_TEST_UTIL_PARSEDQUERYTESTHELPERS_H
#define QLEVER_TEST_UTIL_PARSEDQUERYTESTHELPERS_H

#include <string>
#include <vector>

#include "AllocatorTestHelpers.h"
#include "IndexTestHelpers.h"
#include "engine/QueryExecutionContext.h"
#include "parser/SparqlParser.h"

namespace ad_utility::testing {
// Return a `SparqlParser::Context` with a copy of the `encodedIriManager`, the
// `allocator` and the `settings`. The default settings are taken from the
// runtime parameters, so that tests can set them via
// `setRuntimeParameterForTest`.
inline SparqlParser::Context parserContext(
    const EncodedIriManager* encodedIriManager =
        ad_utility::testing::encodedIriManager(),
    qlever::Allocator<Id> allocator = makeAllocator(),
    SparqlParserSettings settings =
        SparqlParserSettings::fromRuntimeParameters()) {
  return {std::make_shared<const EncodedIriManager>(*encodedIriManager),
          std::move(allocator), settings};
}

// Return a `SparqlParser::Context` with the default `EncodedIriManager` and
// allocator, and the given `settings`.
inline SparqlParser::Context parserContext(SparqlParserSettings settings) {
  return parserContext(ad_utility::testing::encodedIriManager(),
                       makeAllocator(), settings);
}

// Return a `SparqlParser::Context` for parsing a query that is planned with
// the `qec`: with the `EncodedIriManager` of its index and its allocator.
inline SparqlParser::Context parserContext(
    const QueryExecutionContext& qec,
    SparqlParserSettings settings =
        SparqlParserSettings::fromRuntimeParameters()) {
  return {qec.getIndex().sharedEncodedIriManager(), qec.getAllocator(),
          settings};
}

// Parse a SPARQL query string into a typed `ParsedQuery` object.
inline auto parseQuery(std::string query,
                       const std::vector<DatasetClause>& datasets = {}) {
  return SparqlParser::parseQuery(parserContext(), std::move(query), datasets);
}

}  // namespace ad_utility::testing

#endif  // QLEVER_TEST_UTIL_PARSEDQUERYTESTHELPERS_H
