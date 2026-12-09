// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/TripleComponentExpression.h"

#include "engine/sparqlExpressions/LiteralExpression.h"
#include "index/TripleComponentConversions.h"

namespace sparqlExpression {

// _____________________________________________________________________________
SparqlExpression::Ptr makeExpressionFromTripleComponent(
    const TripleComponent& component,
    const EncodedIriManager* encodedIriManager) {
  if (component.isVariable()) {
    return std::make_unique<VariableExpression>(component.getVariable());
  } else if (component.isIri()) {
    return std::make_unique<IriExpression>(component.getIri());
  } else if (component.isLiteral()) {
    return std::make_unique<StringLiteralExpression>(component.getLiteral());
  }
  AD_CONTRACT_CHECK(!component.isString(),
                    "A plain string cannot be converted to an expression");
  auto id = toValueIdIfNotString(component, encodedIriManager);
  AD_CORRECTNESS_CHECK(id.has_value());
  return std::make_unique<IdExpression>(id.value());
}

}  // namespace sparqlExpression
