// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/ExpressionCloneContext.h"

#include "engine/QueryExecutionContext.h"
#include "engine/sparqlExpressions/SparqlExpression.h"

namespace sparqlExpression {

// _____________________________________________________________________________
ExpressionCloneContext::ExpressionCloneContext(const QueryExecutionContext& qec)
    : qec_{&qec} {}

// _____________________________________________________________________________
auto ExpressionCloneContext::id() const -> Id {
  return {qec_, qec_->uniqueId()};
}

// _____________________________________________________________________________
std::shared_ptr<SparqlExpression> ExpressionCloneContext::cloneShared(
    const std::shared_ptr<const SparqlExpression>& expression) {
  AD_CONTRACT_CHECK(expression != nullptr);
  auto it = clones_.find(expression.get());
  if (it != clones_.end()) {
    return it->second.clone_;
  }
  std::shared_ptr<SparqlExpression> clone = expression->clone(*this);
  clones_.emplace(expression.get(), OriginalAndClone{expression, clone});
  return clone;
}

}  // namespace sparqlExpression
