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

#include <cstddef>
#include <vector>

#include "engine/VariableToColumnMap.h"
#include "engine/idTable/IdTable.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "global/Id.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"

class QueryExecutionContext;

// Evaluates the condition of an `OptionalJoin` (from the FILTERs inside the
// OPTIONAL, see `isPartOfOptionalJoinCondition`) on the rows the join writes.
//
// NOTE: This class only says for which rows the condition holds. It doesn't
// remove any rows, and it doesn't add the left rows without a match.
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
  // `true` (not `false` or an error). The columns of `table` have to be those
  // of the `columns` that were passed to the constructor.
  std::vector<char> evaluate(const IdTable& table, size_t beginIdx) const;

  // The allocator that was passed to the constructor.
  const ad_utility::AllocatorWithLimit<Id>& allocator() const {
    return allocator_;
  }
};

#endif  // QLEVER_SRC_ENGINE_OPTIONALJOINCONDITIONEVALUATOR_H
