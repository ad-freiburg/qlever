// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "parser/SparqlParserSettings.h"

#include "global/RuntimeParameters.h"

// _____________________________________________________________________________
SparqlParserSettings SparqlParserSettings::fromRuntimeParameters() {
  SparqlParserSettings settings;
  settings.throwOnUnboundVariables_ =
      getRuntimeParameter<&RuntimeParameters::throwOnUnboundVariables_>();
  settings.syntaxTestMode_ =
      getRuntimeParameter<&RuntimeParameters::syntaxTestMode_>();
  settings.throwOnInvalidWkt_ =
      getRuntimeParameter<&RuntimeParameters::throwOnInvalidWkt_>();
  settings.treatDefaultGraphAsNamedGraph_ =
      getRuntimeParameter<&RuntimeParameters::treatDefaultGraphAsNamedGraph_>();
  return settings;
}
