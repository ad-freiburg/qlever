// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Mete Tolga Gonultas <mg885@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/ActiveGraphsValues.h"

#include "util/Exception.h"

// ____________________________________________________________________________
ActiveGraphsValues::ActiveGraphsValues(QueryExecutionContext* qec,
                                       SparqlValues parsedValues)
    : Operation(qec), Values(qec, std::move(parsedValues)) {
  // The single column is the graph variable, and `Values` has already
  // computed whether it contains UNDEF.
  const auto& visibleVariableColumns = getExternallyVisibleVariableColumns();
  AD_CONTRACT_CHECK(visibleVariableColumns.size() == 1);
  AD_CONTRACT_CHECK(visibleVariableColumns.begin()->second.mightContainUndef_ ==
                    ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined);
}

// ____________________________________________________________________________
bool ActiveGraphsValues::columnContainsOnlyActiveGraphs(
    const Variable& variable) const {
  AD_CONTRACT_CHECK(getExternallyVisibleVariableColumns().contains(variable));
  return true;
}

// ____________________________________________________________________________
std::unique_ptr<Operation> ActiveGraphsValues::cloneImpl() const {
  return std::make_unique<ActiveGraphsValues>(*this);
}
