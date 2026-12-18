// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Mete Tolga Gonultas <mg885@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_ACTIVEGRAPHSVALUES_H
#define QLEVER_SRC_ENGINE_OPERATION_ACTIVEGRAPHSVALUES_H

#include "engine/operation/Values.h"

// A `VALUES` clause with a single column that contains exactly the active
// graphs of a `GRAPH ?g {...}` clause. It is only created by
// `DistinctGraphs::makeAllGraphs` for a query with `FROM NAMED`, where the
// active graphs are the named graphs of the query.
//
// The only difference to `Values` is that `columnContainsOnlyActiveGraphs`
// returns `true`. Without this, the query planner would join `?g` with all
// graphs a second time at the end of the `GRAPH` clause whenever `?g` was
// already bound by this clause (see
// `QueryPlanner::GraphPatternPlanner::bindGraphVariableIfUnbound`).
class ActiveGraphsValues : public Values {
  using SparqlValues = parsedQuery::SparqlValues;

 public:
  // Throw if `parsedValues` doesn't have exactly one column or contains UNDEF,
  // because then the column can't contain only active graphs.
  ActiveGraphsValues(QueryExecutionContext* qec, SparqlValues parsedValues);

  // Always `true`, because the values are the active graphs.
  virtual bool columnContainsOnlyActiveGraphs(
      const Variable& variable) const override;

 private:
  // The clone must again be an `ActiveGraphsValues` (not a `Values`), so that
  // it keeps the guarantee.
  std::unique_ptr<Operation> cloneImpl() const override;
};

#endif
