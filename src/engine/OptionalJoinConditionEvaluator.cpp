// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/OptionalJoinConditionEvaluator.h"

#include "backports/algorithm.h"
#include "engine/QueryExecutionContext.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "util/Exception.h"
#include "util/Views.h"

// _____________________________________________________________________________
OptionalJoinConditionEvaluator::OptionalJoinConditionEvaluator(
    const QueryExecutionContext& qec,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    VariableToColumnMap columns,
    ad_utility::SharedCancellationHandle cancellationHandle,
    ad_utility::AllocatorWithLimit<Id> allocator)
    : qec_{qec},
      condition_{condition},
      columns_{std::move(columns)},
      cancellationHandle_{std::move(cancellationHandle)},
      allocator_{std::move(allocator)} {}

// _____________________________________________________________________________
std::vector<char> OptionalJoinConditionEvaluator::evaluate(
    const IdTable& table, size_t beginIdx) const {
  // Each variable needs a column in the `table`.
  //
  // NOTE: The `table` can have more columns than there are variables, for
  // example, if a variable is hidden because a subquery doesn't select it.
  AD_CONTRACT_CHECK(ql::ranges::all_of(
      columns_ | ql::views::values, [&table](const auto& info) {
        return info.columnIndex_ < table.numColumns();
      }));

  // The evaluation might create new strings. They are not part of the `table`,
  // so they are thrown away afterwards.
  LocalVocab localVocab{allocator_};
  sparqlExpression::EvaluationContext context{
      qec_,       columns_,   table.asStaticView<0>(),
      allocator_, localVocab, cancellationHandle_};
  context._beginIndex = beginIdx;
  context._endIndex = table.size();
  std::vector<char> conditionHolds(table.size() - beginIdx);
  using ValueGetter = sparqlExpression::detail::EffectiveBooleanValueGetter;
  auto storeWhetherConditionHolds = [&](auto&& expressionResult) {
    auto values = sparqlExpression::detail::makeGenerator(
        AD_FWD(expressionResult), context.size(), &context);
    size_t rowIdx = 0;
    for (auto&& value : values) {
      conditionHolds[rowIdx] =
          ValueGetter{}(value, &context) == ValueGetter::Result::True;
      ++rowIdx;
    }
  };
  std::visit(storeWhetherConditionHolds,
             condition_.getPimpl()->evaluate(&context));
  cancellationHandle_->throwIfCancelled();
  return conditionHolds;
}
