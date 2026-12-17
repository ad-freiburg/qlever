//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures
//  Author: Hannes Baumann <baumannh@informatik.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_NOWDATETIMEEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_NOWDATETIMEEXPRESSION_H

#include <absl/time/time.h>

#include <optional>

#include "engine/sparqlExpressions/SparqlExpression.h"
#include "util/DateYearDuration.h"
#include "util/Random.h"

namespace sparqlExpression {

// The SPARQL function `NOW()`. Its value is the start time of the processing of
// the query, which is the same for all its calls in the query (see
// `QueryExecutionContext::startTime()`). The parser creates the expression
// without a value, and `clone` takes the value from the `QueryExecutionContext`
// for which the expression is cloned. A `ParsedQuery` that is planned several
// times thus gets a new value for each planning.
class NowDatetimeExpression : public SparqlExpression {
 private:
  // Not set before the expression was cloned (see `cloneImpl`), unless the
  // expression was constructed with an explicit value.
  std::optional<DateYearOrDuration> date_;
  // Make the cache key of an expression without a value unique, see
  // `getCacheKey`.
  int64_t randomIdWithoutValue_ =
      ad_utility::FastRandomIntGenerator<int64_t>{}();

 public:
  // Construct without a value, see above.
  NowDatetimeExpression() = default;

  // Construct with the given value, which has the format of an `xsd:dateTime`
  // (for example `2011-01-10T14:45:13.815-05:00`).
  explicit NowDatetimeExpression(const std::string& dateTimeFormat)
      : date_(DateYearOrDuration::parseXsdDatetime(dateTimeFormat)) {}

  // Return the `date_`. Throw if the expression has no value yet, because it
  // was not cloned for a `QueryExecutionContext`.
  const DateYearOrDuration& date() const;

  // The cache key contains the value. An expression without a value (which
  // can't be evaluated) gets a unique cache key, so that it is equal to no
  // other expression. This is needed for code that compares the expressions of
  // a `ParsedQuery` before planning, like the analysis of the query of a
  // materialized view (see `extractBindExpressions`).
  std::string getCacheKey(const VariableToColumnMap& varColMap) const override;

  ExpressionResult evaluate(
      [[maybe_unused]] EvaluationContext* context) const override {
    return Id::makeFromDate(date());
  }

  // Since the result of `NOW()` is determined when the expression is cloned,
  // it is deterministic as long as the cache key is the same which depends on
  // the time stored in `date_`.
  [[nodiscard]] bool isDeterministic() const override { return true; }

  // Return the value of `NOW()` for the given `time` in the local time zone.
  static DateYearOrDuration dateFromTime(absl::Time time);

 private:
  // Construct from the `date` directly, see `cloneImpl`.
  explicit NowDatetimeExpression(DateYearOrDuration date) : date_{date} {}

  ql::span<SparqlExpression::Ptr> childrenImpl() override { return {}; }

  // Use the start time of the `QueryExecutionContext` of the `context`.
  Ptr cloneImpl(ExpressionCloneContext& context) const override;
};

}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_NOWDATETIMEEXPRESSION_H
