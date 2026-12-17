#!/usr/bin/env bash
# Copyright 2026 The QLever Authors, in particular:
#
# 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
#
# UFR = University of Freiburg, Chair of Algorithms and Data Structures
#
# You may not use this file except in compliance with the Apache 2.0 License,
# which can be found in the `LICENSE` file at the root of the QLever project.

# Check that the SPARQL parser gets no inputs apart from the ones that are
# passed to it explicitly (see `SparqlParser::Context`). A `ParsedQuery` can
# then be reused for every `Qlever` instance with an equal `EncodedIriManager`.
# The check is a textual one, so it can't be complete, but it catches the
# typical ways in which hidden state gets into the parser.
#
# Usage: check-parser-inputs.sh <root directory of the QLever sources>

set -u
ROOT="${1:-.}"
ERROR=0

# Print `message` and the `matches` (the output of `grep -n`), and remember
# that the check failed.
report() {
  local message="$1"
  local matches="$2"
  printf "\x1b[31mError:\x1b[m %s\n%s\n\n" "$message" "$matches"
  ERROR=1
}

# The files that are executed while parsing. The planning-time functions of
# the magic services (for example `TextSearchQuery::toConfigs`) get the
# `QueryExecutionContext` or the index explicitly from the `QueryPlanner`.
PARSE_FILES=(
  src/parser/sparqlParser/SparqlQleverVisitor.h
  src/parser/sparqlParser/SparqlQleverVisitor.cpp
  src/parser/SparqlParser.h
  src/parser/SparqlParser.cpp
  src/parser/SparqlParserHelpers.h
  src/parser/SparqlParserHelpers.cpp
  src/parser/ParserAndVisitorBase.h
  src/parser/ParsedQuery.h
  src/parser/ParsedQuery.cpp
  src/parser/GraphPattern.h
  src/parser/GraphPattern.cpp
  src/parser/GraphPatternOperation.h
  src/parser/GraphPatternOperation.cpp
  src/parser/SelectClause.h
  src/parser/SelectClause.cpp
  src/parser/DatasetClauses.h
  src/parser/DatasetClauses.cpp
  src/parser/Quads.h
  src/parser/Quads.cpp
  src/parser/UpdateTriples.h
  src/parser/UpdateTriples.cpp
  src/parser/MagicServiceQuery.h
  src/parser/MagicServiceQuery.cpp
  src/parser/PathQuery.h
  src/parser/PathQuery.cpp
  src/parser/SpatialQuery.h
  src/parser/SpatialQuery.cpp
  src/parser/NamedCachedResult.h
  src/parser/NamedCachedResult.cpp
  src/parser/MaterializedViewQuery.h
  src/parser/MaterializedViewQuery.cpp
  src/parser/RowNumberQuery.h
  src/parser/RowNumberQuery.cpp
  src/parser/ExternalValuesQuery.h
  src/parser/ExternalValuesQuery.cpp
  src/parser/TextSearchQuery.h
  src/parser/TextSearchQuery.cpp
)

# The entry points of the parser, which hold the state of the parsing.
ENTRY_FILES=(
  src/parser/sparqlParser/SparqlQleverVisitor.h
  src/parser/sparqlParser/SparqlQleverVisitor.cpp
  src/parser/SparqlParser.h
  src/parser/SparqlParser.cpp
  src/parser/SparqlParserHelpers.h
  src/parser/SparqlParserHelpers.cpp
  src/parser/ParserAndVisitorBase.h
)

# Run `grep -E` with the `pattern` and the `files`, and fail on an error of
# `grep` (for example an unsupported regular expression), so that the check
# can't pass silently. Note: the patterns only use POSIX regular expressions,
# so that the check also works with the `grep` of macOS.
grepOrFail() {
  local pattern="$1"
  shift
  local output
  output=$(cd "$ROOT" && grep -nE "$pattern" "$@")
  if [ $? -gt 1 ]; then
    printf "\x1b[31mError:\x1b[m grep failed for the pattern %s\n" "$pattern" >&2
    exit 2
  fi
  printf "%s" "$output"
}

for file in "${PARSE_FILES[@]}"; do
  if [ ! -f "$ROOT/$file" ]; then
    report "The file $file doesn't exist, please update $0." ""
  fi
done

# No file that is executed while parsing reads global state: the runtime
# parameters (use `SparqlParserSettings` instead), the clock (the value of
# `NOW()` is set when the expression is cloned for a `QueryExecutionContext`),
# or the global executor. The exceptions are explicitly listed:
# `ParsedQuery::isDeterministic` reads `cache-service-results` when the query
# is planned, which doesn't change the `ParsedQuery`.
GLOBAL_STATE='getRuntimeParameter|globalRuntimeParameters|global/RuntimeParameters\.h|absl::Now|absl::LocalTimeZone|system_clock|steady_clock|high_resolution_clock|std::time\(|globalExecutor|GlobalExecutor'
ALLOWED='src/parser/ParsedQuery\.cpp:[0-9]+:(#include "global/RuntimeParameters\.h"|.*getRuntimeParameter<&RuntimeParameters::cacheServiceResults_>)'
MATCHES=$(grepOrFail "$GLOBAL_STATE" "${PARSE_FILES[@]}") || exit 2
MATCHES=$(printf "%s" "$MATCHES" | grep -vE ':[0-9]+:[[:space:]]*//' |
  grep -vE "$ALLOWED")
if [ -n "$MATCHES" ]; then
  report "The parser must not read global state, see \`SparqlParser::Context\`:" "$MATCHES"
fi

# The entry points of the parser get no index, no `QueryExecutionContext`, and
# no `Qlever` instance. Blank nodes in updates are the only exception, they get
# the `BlankNodeManager` of the index explicitly, see `SparqlParser::parseUpdate`.
INSTANCE_STATE='QueryExecutionContext|IndexImpl|index/Index\.h|(^|[^A-Za-z0-9_])(Index|Qlever)([^A-Za-z0-9_]|$)|libqlever/|getBlankNodeManager'
MATCHES=$(grepOrFail "$INSTANCE_STATE" "${ENTRY_FILES[@]}") || exit 2
MATCHES=$(printf "%s" "$MATCHES" | grep -vE ':[0-9]+:[[:space:]]*//')
if [ -n "$MATCHES" ]; then
  report "The parser must not get any state of an index or an instance, see \`SparqlParser::Context\`:" "$MATCHES"
fi

# Make sure that the patterns match what they are supposed to match, so that
# the check doesn't pass silently with a `grep` that interprets them
# differently.
selfTest() {
  local pattern="$1"
  local line="$2"
  local expected="$3"
  if printf "%s\n" "$line" | grep -qE "$pattern"; then
    local matched=1
  else
    local matched=0
  fi
  if [ "$matched" != "$expected" ]; then
    report "The self-test of the pattern failed for the line: $line" ""
  fi
}
selfTest "$GLOBAL_STATE" '  if (getRuntimeParameter<&RuntimeParameters::x_>()) {' 1
selfTest "$GLOBAL_STATE" '  auto now = absl::Now();' 1
selfTest "$INSTANCE_STATE" '  const Index& index;' 1
selfTest "$INSTANCE_STATE" 'Index& index' 1
selfTest "$INSTANCE_STATE" '  size_t posBeg = context->getStartIndex();' 0
selfTest "$INSTANCE_STATE" '  qlever::Qlever* engine;' 1

if [ $ERROR -eq 0 ]; then
  printf "The parser has no hidden inputs.\n"
fi
exit $ERROR
