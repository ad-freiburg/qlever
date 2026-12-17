// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONEVALUATOR_H
#define QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONEVALUATOR_H

#include <vector>

#include "engine/VariableToColumnMap.h"
#include "engine/idTable/IdTable.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"

class QueryExecutionContext;

// Evaluates the condition of an `OptionalJoin` (the FILTERs of the OPTIONAL
// group that use variables from the left, see `isPartOfOptionalJoinCondition`)
// on the rows that the join writes for the pairs of a left and a right row.
//
// NOTE: This only says for which rows the condition holds. Which rows stay in
// the result, and when a left row gets its row with UNDEF, depends on the order
// in which the join writes the rows and is decided by the
// `OptionalJoinConditionFilter`. The `IndexNestedLoopJoin` uses an evaluator
// without a filter, because it adds the left rows without a match only at the
// end.
class OptionalJoinConditionEvaluator {
  const QueryExecutionContext& qec_;
  // Several FILTERs are combined with `&&`. The object this reference refers
  // to has to stay alive longer than this evaluator.
  const sparqlExpression::SparqlExpressionPimpl& condition_;
  // The variables of the rows that the join writes, in the order of their
  // columns.
  VariableToColumnMap columns_;
  ad_utility::SharedCancellationHandle cancellationHandle_;
  ad_utility::AllocatorWithLimit<Id> allocator_;

 public:
  OptionalJoinConditionEvaluator(
      const QueryExecutionContext& qec,
      const sparqlExpression::SparqlExpressionPimpl& condition,
      VariableToColumnMap columns,
      ad_utility::SharedCancellationHandle cancellationHandle,
      ad_utility::AllocatorWithLimit<Id> allocator);

  // Return for each row in `[beginIdx, table.size())` of `table` whether the
  // condition holds for it, that is, whether its effective boolean value is
  // `true` (not `false` or an error). The columns of `table` are the
  // `columns_`.
  std::vector<char> evaluate(const IdTable& table, size_t beginIdx) const;
};

#endif  // QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONEVALUATOR_H
