// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/NowDatetimeExpression.h"

#include "engine/QueryExecutionContext.h"

namespace sparqlExpression {

// _____________________________________________________________________________
const DateYearOrDuration& NowDatetimeExpression::date() const {
  AD_CONTRACT_CHECK(date_.has_value(),
                    "`NOW()` has no value, because the expression was not "
                    "cloned for a `QueryExecutionContext`.");
  return date_.value();
}

// _____________________________________________________________________________
std::string NowDatetimeExpression::getCacheKey(
    [[maybe_unused]] const VariableToColumnMap& varColMap) const {
  if (!date_.has_value()) {
    return absl::StrCat("NOW without a value #", randomIdWithoutValue_);
  }
  return absl::StrCat("NOW ", date_.value().toBits());
}

// _____________________________________________________________________________
DateYearOrDuration NowDatetimeExpression::dateFromTime(absl::Time time) {
  // The format is, for example, `2011-01-10T14:45:13.815-05:00`.
  return DateYearOrDuration::parseXsdDatetime(
      absl::FormatTime("%Y-%m-%dT%H:%M:%E3S%Ez", time, absl::LocalTimeZone()));
}

// _____________________________________________________________________________
SparqlExpression::Ptr NowDatetimeExpression::cloneImpl(
    ExpressionCloneContext& context) const {
  return Ptr{
      new NowDatetimeExpression{dateFromTime(context.qec().startTime())}};
}

}  // namespace sparqlExpression
