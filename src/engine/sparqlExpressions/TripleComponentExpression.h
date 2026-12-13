// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_TRIPLECOMPONENTEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_TRIPLECOMPONENTEXPRESSION_H

#include "engine/sparqlExpressions/SparqlExpression.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "parser/TripleComponent.h"

namespace sparqlExpression {

// Return a `SparqlExpression` that evaluates to the `component`: a
// `VariableExpression` for a variable, an `IriExpression` for an IRI, a
// `StringLiteralExpression` for a literal, and an `IdExpression` for all other
// values (numbers, dates, ...), which are directly encoded in an `Id` (for
// which the `encodedIriManager` is needed). Throw if the `component` is a
// plain string or a triple term.
SparqlExpression::Ptr makeExpressionFromTripleComponent(
    const TripleComponent& component,
    const EncodedIriManager* encodedIriManager);

}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_TRIPLECOMPONENTEXPRESSION_H
