// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_PARSER_SPARQLPARSERSETTINGS_H
#define QLEVER_SRC_PARSER_SPARQLPARSERSETTINGS_H

#include "backports/three_way_comparison.h"

// The settings that influence how a SPARQL query or update is parsed. Each of
// them corresponds to the runtime parameter of the same name (see
// `RuntimeParameters.h`). The parser never reads the runtime parameters itself,
// but gets these settings passed explicitly (see `SparqlParser::Context`), so
// that a `ParsedQuery` depends only on the inputs of the parser. The defaults
// are the defaults of the runtime parameters.
struct SparqlParserSettings {
  // Throw an exception (instead of adding a warning) when a variable is used,
  // but not bound, for example in the `SELECT` or `ORDER BY` clause.
  bool throwOnUnboundVariables_ = false;
  // Replace the functions that QLever doesn't support by an expression that is
  // always `UNDEF` (instead of throwing an exception). Only for the syntax
  // tests of the SPARQL conformance test suite.
  bool syntaxTestMode_ = false;
  // Throw an exception when an invalid WKT literal is given inline as the
  // argument of a GeoSPARQL function (instead of evaluating the function to
  // `UNDEF`).
  bool throwOnInvalidWkt_ = false;
  // Let `GRAPH ?g { ... }` also match the default graph.
  bool treatDefaultGraphAsNamedGraph_ = false;

  // Return the settings that correspond to the current values of the runtime
  // parameters. This is the only place where the parser library reads runtime
  // parameters, and it is meant to be called by the callers of the parser,
  // not by the parser itself.
  static SparqlParserSettings fromRuntimeParameters();

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(SparqlParserSettings,
                                        throwOnUnboundVariables_,
                                        syntaxTestMode_, throwOnInvalidWkt_,
                                        treatDefaultGraphAsNamedGraph_)
};

#endif  // QLEVER_SRC_PARSER_SPARQLPARSERSETTINGS_H
