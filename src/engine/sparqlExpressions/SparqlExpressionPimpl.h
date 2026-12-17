//  Copyright 2021, University of Freiburg, Chair of Algorithms and Data
//  Structures. Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#ifndef QLEVER_SPARQLEXPRESSIONPIMPL_H
#define QLEVER_SPARQLEXPRESSIONPIMPL_H

#include <memory>
#include <optional>
#include <vector>

#include "backports/span.h"
#include "engine/VariableToColumnMap.h"
#include "engine/sparqlExpressions/ExpressionCloneContext.h"
#include "engine/sparqlExpressions/PrefilterExpressionIndex.h"
#include "rdfTypes/Variable.h"
#include "util/HashSet.h"

class TripleComponent;

namespace sparqlExpression {

class SparqlExpression;
struct EvaluationContext;

// Improve return type readability.
// Pair containing `PrefilterExpression` pointer and a `Variable`.
using PrefilterExprVariablePair =
    std::pair<std::unique_ptr<prefilterExpressions::PrefilterExpression>,
              Variable>;

// Hide the `SparqlExpression` implementation in a Pimpl class, so that code
// using this implementation only has to include the (small and therefore cheap
// to include) `SparqlExpressionPimpl.h`
class SparqlExpressionPimpl {
 public:
  [[nodiscard]] const std::string& getDescriptor() const;
  void setDescriptor(std::string descriptor);

  // Get the variables that are not aggregated by this expression. The variables
  // in the argument `groupedVariables` are deleted from the result (grouped
  // variables do not have to be aggregated).
  [[nodiscard]] std::vector<Variable> getUnaggregatedVariables(
      const ad_utility::HashSet<Variable>& groupedVariables = {}) const;

  // Does this expression aggregate over all variables that are not in
  // `groupedVariables`. For example, COUNT(<subex>) always returns true.
  // COUNT(?x) + ?m returns true if and only if ?m is in `groupedVariables`.
  [[nodiscard]] bool isAggregate(
      const ad_utility::HashSet<Variable>& groupedVariables) const {
    // TODO<joka921> This can be ql::ranges::all_of as soon as libc++ supports
    // it, or the combination of clang + libstdc++ + coroutines works.
    auto unaggregatedVariables = getUnaggregatedVariables();
    for (const auto& var : unaggregatedVariables) {
      if (!groupedVariables.contains(var)) {
        return false;
      }
    }
    return true;
  }

  // Returns true iff this expression contain one of the aggregate expressions
  // SUM, AVG, COUNT, etc. in any form.
  bool containsAggregate() const;

  // Returns true iff this expression or any of its subexpressions reads all
  // the columns that are visible in the query body without explicitly
  // mentioning the corresponding variables (currently only
  // `COUNT(DISTINCT *)`). See `SparqlExpression::readsAllVisibleColumns`.
  bool readsAllVisibleColumns() const;

  struct VariableAndDistinctness {
    ::Variable variable_;
    bool isDistinct_;
  };
  // TODO<joka921> Comment out of sync.
  // If this expression is a non-distinct count of a single variable,
  // return that variable, else return std::nullopt. This is needed by the
  // pattern trick.
  [[nodiscard]] std::optional<VariableAndDistinctness> getVariableForCount()
      const;

  // If this expression is a single variable, return that variable, else return
  // std::nullopt. Knowing this enables some optimizations because we can
  // directly handle these trivial "expressions" without using the
  // `SparqlExpression` module.
  [[nodiscard]] std::optional<::Variable> getVariableOrNullopt() const;

  // The implementation of these methods is small and straightforward, but
  // has to be in the .cpp file because `SparqlExpression` is only forward
  // declared.
  [[nodiscard]] std::string getCacheKey(
      const VariableToColumnMap& variableToColumnMap) const;

  // Return true iff this expression is guaranteed to produce the same result
  // on every invocation. Delegates to `SparqlExpression::isDeterministic()`.
  [[nodiscard]] bool isDeterministic() const;

  // Return the value of this expression if it is a simple constant (an IRI, a
  // literal, or an `Id`), else `std::nullopt`. Delegates to
  // `SparqlExpression::getConstantValue()`.
  [[nodiscard]] std::optional<TripleComponent> getConstantValue() const;

  // Return true if we statically (without evaluating the expression) can
  // determine that its result will never contain undefined values / expression
  // errors.
  [[nodiscard]] bool isResultAlwaysDefined(
      const VariableToColumnMap& variableToColumnMap) const;

  SparqlExpressionPimpl(std::shared_ptr<SparqlExpression>&& pimpl,
                        std::string descriptor);
  ~SparqlExpressionPimpl();
  SparqlExpressionPimpl(SparqlExpressionPimpl&&) noexcept;
  SparqlExpressionPimpl& operator=(SparqlExpressionPimpl&&) noexcept;
  SparqlExpressionPimpl(const SparqlExpressionPimpl&);
  SparqlExpressionPimpl& operator=(const SparqlExpressionPimpl&);

  // If `excludeExists` is true, `EXISTS` is treated as a scope boundary: the
  // variables that occur only inside the body of an `EXISTS` are not returned.
  std::vector<const Variable*> containedVariables(
      bool excludeExists = false) const;

  // Return true iff the `Variable` is used inside the expression.
  bool isVariableContained(const Variable&) const;

  // Struct to store a variable and a set of allowed language tags for it.
  struct LangFilterData {
    Variable variable_;
    ad_utility::HashSet<std::string> languages_;
  };
  // If `this` is an expression of the form `LANG(?variable) = "language"`,
  // return the variable and the language. Else return `std::nullopt`.
  std::optional<LangFilterData> getLanguageFilterExpression() const;

  // Return the size and cost estimate for this expression if it is used as the
  // expression of a `FILTER` clause given that the input has `inputSize` many
  // elements and the input is sorted by the variable `firstSortedVariable`.
  // `std::nullopt` for the second argument means, that the input is not sorted
  // at all.
  struct Estimates {
    size_t sizeEstimate;
    size_t costEstimate;
  };
  Estimates getEstimatesForFilterExpression(
      uint64_t inputSizeEstimate,
      const std::optional<Variable>& primarySortKeyVariable);

  // For a concise description of this method and its functionality, refer to
  // the corresponding declaration in SparqlExpression.h.
  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      const LocalVocabContext& context) const;

  SparqlExpression* getPimpl() { return _pimpl.get(); }
  [[nodiscard]] const SparqlExpression* getPimpl() const {
    return _pimpl.get();
  }

  // Create a `SparqlExpressionPimpl` from a single variable.
  static SparqlExpressionPimpl makeVariableExpression(const Variable& variable);

  // Split this expression at its top-level `&&` operators, and return one
  // expression per conjunct (from left to right). The conjuncts share the
  // subtrees of this expression, which is not changed.
  std::vector<SparqlExpressionPimpl> splitConjunction() const;

  // The inverse of `splitConjunction`: Return the logical and `&&` of all
  // `expressions`, which must not be empty. The result shares ownership of the
  // `expressions` instead of deep-copying them. Splitting the result gives back
  // the `expressions` themselves (each split at its own top-level `&&`).
  static SparqlExpressionPimpl makeConjunction(
      ql::span<const SparqlExpressionPimpl> expressions);

  // Convenience functions, that delegate to the respective `SparqlExpression`.
  std::vector<const SparqlExpression*> getExistsExpressions() const;
  std::vector<SparqlExpression*> getExistsExpressions();

  // Replace the expression by its clone for the `context` (see
  // `SparqlExpression::clone`), unless it already is a clone for (a context
  // with the same `id()` as) the `context`. Copies of this
  // `SparqlExpressionPimpl` that are cloned with the same `context` share the
  // same clone.
  void cloneFor(ExpressionCloneContext& context);

  // Return true iff this expression has been cloned for a context with the
  // given `id` by `cloneFor`.
  bool isClonedFor(const ExpressionCloneContext::Id& id) const {
    return clonedFor_ == id;
  }

 private:
  // TODO<joka921> Why can't this be a unique_ptr.
  std::shared_ptr<SparqlExpression> _pimpl;

  // The id of the context for which `_pimpl` was cloned by `cloneFor`, if any.
  // An expression that is created from a cloned expression (for example by
  // `splitConjunction`) inherits this id.
  std::optional<ExpressionCloneContext::Id> clonedFor_;
};
}  // namespace sparqlExpression

#endif  // QLEVER_SPARQLEXPRESSIONPIMPL_H
