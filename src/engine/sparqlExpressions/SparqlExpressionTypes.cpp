//   Copyright 2024, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/sparqlExpressions/SparqlExpressionTypes.h"

namespace sparqlExpression {

// _____________________________________________________________________________
void PrintTo(const IdOrLocalVocabEntry& var, std::ostream* os) {
  ad_utility::visitIf(
      var, [os](const ValueId& s) { *os << s; },
      [os](const auto& s) { *os << s.toStringRepresentation(); });
}

// _____________________________________________________________________________
EvaluationContext::EvaluationContext(
    const QueryExecutionContext& qec,
    const VariableToColumnMap& variableToColumnMap, IdTableView<0> inputTable,
    const ad_utility::AllocatorWithLimit<Id>& allocator, LocalVocab& localVocab,
    ad_utility::SharedCancellationHandle cancellationHandle)
    : _qec{qec},
      _variableToColumnMap{variableToColumnMap},
      _inputTable{std::move(inputTable)},
      _columnsByWhichResultIsSorted{allocator},
      _allocator{allocator},
      _localVocab{localVocab},
      _variableToColumnMapPreviousResults{allocator},
      labeledBlankNodesPerRow_{allocator},
      labeledBlankNodesPerGroup_{allocator},
      cancellationHandle_{std::move(cancellationHandle)},
      orderByComparator_{qec.getLocalVocabContext()} {
  AD_CONTRACT_CHECK(cancellationHandle_);
}

// _____________________________________________________________________________
std::optional<ConstIdColumnRef> EvaluationContext::getSortedColumnOrNullopt(
    const Variable& variable) const {
  auto columnIndex = getColumnIndexForVariable(variable);
  if (!columnIndex.has_value() || _columnsByWhichResultIsSorted.empty() ||
      _columnsByWhichResultIsSorted[0] != columnIndex.value()) {
    return std::nullopt;
  }
  return _inputTable.getColumn(columnIndex.value())
      .subspan(_beginIndex, size());
}

// _____________________________________________________________________________
std::optional<ConstIdColumnRef>
EvaluationContext::getSortedAlwaysDefinedColumnOrNullopt(
    const Variable& variable) const {
  auto column = getSortedColumnOrNullopt(variable);
  // UNDEF sorts first.
  if (column.has_value() && !column->empty() && column->front().isUndefined()) {
    return std::nullopt;
  }
  return column;
}

// _____________________________________________________________________________
[[nodiscard]] size_t EvaluationContext::size() const {
  return _endIndex - _beginIndex;
}

// _____________________________________________________________________________
[[nodiscard]] std::optional<ColumnIndex>
EvaluationContext::getColumnIndexForVariable(const Variable& var) const {
  const auto& map = _variableToColumnMap;
  if (!map.contains(var)) {
    return std::nullopt;
  }
  return map.at(var).columnIndex_;
}

// _____________________________________________________________________________
std::optional<ExpressionResult>
EvaluationContext::getResultFromPreviousAggregate(const Variable& var) const {
  const auto& map = _variableToColumnMapPreviousResults;
  if (!map.contains(var)) {
    return std::nullopt;
  }
  ColumnIndex idx = map.at(var).columnIndex_;
  AD_CONTRACT_CHECK(idx < _previousResultsFromSameGroup.size());

  return copyExpressionResult(_previousResultsFromSameGroup.at(idx));
}

// _____________________________________________________________________________
std::optional<ExpressionResult> EvaluationContext::getPrecomputedResult(
    const SparqlExpression* expression) const {
  auto it = precomputedResults_.find(expression);
  if (it == precomputedResults_.end()) {
    return std::nullopt;
  }
  return copyExpressionResult(it->second);
}

// _____________________________________________________________________________
const LocalVocabContext& EvaluationContext::getLocalVocabContext() const {
  return _qec.getLocalVocabContext();
}

}  // namespace sparqlExpression

namespace sparqlExpression::detail {

// _____________________________________________________________________________
bool isConstantExpressionResult(const ExpressionResult& res) {
  return std::visit(
      [](const auto& el) {
        return isConstantResult<std::decay_t<decltype(el)>>;
      },
      res);
}

}  // namespace sparqlExpression::detail
