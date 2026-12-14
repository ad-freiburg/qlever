// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_EXPRESSIONCLONECONTEXT_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_EXPRESSIONCLONECONTEXT_H

#include <cstdint>
#include <memory>

#include "util/HashMap.h"

class QueryExecutionContext;

namespace sparqlExpression {

class SparqlExpression;

// The context for which `SparqlExpression`s are cloned (see
// `SparqlExpression::clone`), together with the clones that were already made
// with it.
//
// The `QueryPlanner` clones all the expressions of a query before it plans it,
// so that the planned query doesn't share any (mutable) expression with another
// planned query, and so that the expressions can be resolved against the index
// of the `QueryExecutionContext` of the planned query (see e.g. the
// `LiteralExpression`).
class ExpressionCloneContext {
 public:
  // Identify the `QueryExecutionContext` of an `ExpressionCloneContext`. The
  // address of a `QueryExecutionContext` alone is not enough for this, because
  // a context might be destroyed and another one created at the same address.
  // Its `uniqueId()` is never reused.
  struct Id {
    const QueryExecutionContext* qec_;
    uint64_t uniqueId_;
    bool operator==(const Id& other) const {
      return qec_ == other.qec_ && uniqueId_ == other.uniqueId_;
    }
    bool operator!=(const Id& other) const { return !(*this == other); }
  };

 private:
  const QueryExecutionContext* qec_;
  // The clones of the expressions that were shared (via a `std::shared_ptr`)
  // and already cloned with this context, see `cloneShared`. The key is the
  // address of the original expression, the value is the original expression
  // (which keeps the address from being reused while this context is alive)
  // and its clone.
  struct OriginalAndClone {
    std::shared_ptr<const SparqlExpression> original_;
    std::shared_ptr<SparqlExpression> clone_;
  };
  ad_utility::HashMap<const SparqlExpression*, OriginalAndClone> clones_;

 public:
  // The `qec` must outlive this context.
  explicit ExpressionCloneContext(const QueryExecutionContext& qec);

  // Copying a context would copy the record of its clones, so that a shared
  // expression would be cloned twice for the same `Id`, so we forbid it.
  ExpressionCloneContext(const ExpressionCloneContext&) = delete;
  ExpressionCloneContext& operator=(const ExpressionCloneContext&) = delete;

  // The `QueryExecutionContext` for which the expressions are cloned.
  const QueryExecutionContext& qec() const { return *qec_; }

  // See `Id` above.
  Id id() const;

  // Return a clone of the shared `expression` for this context. All calls with
  // the same `expression` return the same clone, so that expressions that are
  // shared before the cloning are also shared after it.
  std::shared_ptr<SparqlExpression> cloneShared(
      const std::shared_ptr<const SparqlExpression>& expression);

  // Return the number of different shared expressions that were cloned with
  // this context by `cloneShared`.
  size_t numClonedSharedExpressions() const { return clones_.size(); }
};

}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_EXPRESSIONCLONECONTEXT_H
