// Copyright 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_EXISTSEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_EXISTSEXPRESSION_H

#include <variant>

#include "engine/sparqlExpressions/SparqlExpression.h"
#include "parser/ParsedQuery.h"
#include "util/ContainersWithAllocator.h"

// The `SparqlExpression` for `EXISTS`. The implementation is straightforward
// because it only reads the value computed by the special `ExistsJoin`
// operation, where the actual work is done (see the comments there).
namespace sparqlExpression {
class ExistsExpression : public SparqlExpression {
 private:
  // The argument of the `EXISTS`, which is a group graph pattern. This is set
  // during parsing and is used by the `ExistsJoin` operation.
  ParsedQuery argument_;

  // Each `ExistsExpression` has a unique index and a unique variable name that
  // is used to communicate the result computed by the `ExistsJoin` to this
  // `ExistsExpression`.
  static inline std::atomic<size_t> indexCounter_ = 0;
  size_t index_ = ++indexCounter_;
  Variable variable_{absl::StrCat("?ql_internal_exists_", index_)};

 public:
  explicit ExistsExpression(ParsedQuery query) : argument_{std::move(query)} {}
  const auto& argument() const { return argument_; }
  const auto& variable() const { return variable_; }

  // To evaluate, just return the variable of the column computed by the
  // `ExistsJoin`.
  ExpressionResult evaluate(EvaluationContext* context) const override {
    auto column = context->getColumnIndexForVariable(variable_);
    AD_CONTRACT_CHECK(column.has_value(),
                      "The internal exists variable does not exist.");
    // Mimic the behaviour of `VariableExpression`.
    if (worksOnAggregatedData(context)) {
      const auto& table = context->_inputTable;
      auto columnData = table.getColumn(column.value());
      Id constantValue = columnData[context->_beginIndex];
      AD_EXPENSIVE_CHECK(ql::ranges::all_of(
          columnData.subspan(context->_beginIndex, context->size()),
          [&constantValue](const auto& value) {
            return value == constantValue;
          }));
      return constantValue;
    }
    return variable_;
  }

  // Return the cache key, which in the normal case depends on the column index
  // of the variable computed by the `ExistsJoin`.
  //
  // There is a special case, where the corresponding `ExistsJoin` has not
  // been set up yet (because the query planning is not yet complete). Since we
  // cannot cache incomplete operations, we return a random cache key in this
  // case.
  [[nodiscard]] std::string getCacheKey(
      const VariableToColumnMap& varColMap) const override {
    if (varColMap.contains(variable_)) {
      return absl::StrCat("ExistsExpression col# ",
                          varColMap.at(variable_).columnIndex_);
    } else {
      // This means that the necessary `ExistsJoin` hasn't been set up yet. For
      // example, this can happen if `getCacheKey` is called during query
      // planning (which is done to avoid redundant evaluation in the case of
      // identical subtrees in the query plan).
      return absl::StrCat("Uninitialized Exists: ",
                          ad_utility::FastRandomIntGenerator<size_t>{}());
    }
  }

  // This is the one expression, where this function should return `true`.
  // Used to extract `EXISTS` expressions from a general expression tree.
  bool isExistsExpression() const override { return true; }

  // Return all the variables that are used in this expression.
  ql::span<const Variable> getContainedVariablesNonRecursive() const override {
    return argument_.selectClause().getSelectedVariables();
  }

  // Set the `SELECT` of the argument of this exists expression to all the
  // variables that are visible in the argument AND contained in variables.
  void selectVariables(ql::span<const Variable> variables) {
    const auto& visibleVariables = argument_.getVisibleVariables();
    qlm::vector<parsedQuery::SelectClause::VarOrAlias> intersection{
        visibleVariables.get_allocator()};
    for (const auto& var : variables) {
      if (ad_utility::contains(visibleVariables, var)) {
        intersection.emplace_back(var);
      }
    }
    argument_.selectClause().setSelected(std::move(intersection));
  }

  // The result of `EXISTS` is always a valid bool.
  bool isResultAlwaysDefined(const VariableToColumnMap& map) const override {
    AD_CORRECTNESS_CHECK(
        map.contains(variable_),
        "This indicates that the corresponding `ExistsJoin` has "
        "not been set up correctly.");
    AD_CORRECTNESS_CHECK(
        map.at(variable_).mightContainUndef_ ==
            ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined,
        "The underlying `ExistsJoin` should guarantee that the column computed "
        "for this does not contain UNDEF values.");
    return true;
  }

  // Check the argument, as the query planner needs this before the
  // `ExistsJoin` exists.
  [[nodiscard]] bool isDeterministic() const override {
    return argument_.isDeterministic();
  }

 private:
  ql::span<Ptr> childrenImpl() override { return {}; }

  // Construct a clone of `other` with the given `argument`, see `cloneImpl`.
  ExistsExpression(const ExistsExpression& other, ParsedQuery argument)
      : argument_{std::move(argument)},
        index_{other.index_},
        variable_{other.variable_} {}

  // The clone keeps the `variable_`, which might already be referenced by the
  // query, and its `argument_` is a copy with the expressions cloned for the
  // `context`.
  Ptr cloneImpl(ExpressionCloneContext& context) const override {
    ParsedQuery argument = argument_;
    argument.cloneExpressionsFor(context);
    return Ptr{new ExistsExpression{*this, std::move(argument)}};
  }
};
}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_EXISTSEXPRESSION_H
