//  Copyright 2021, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_SPARQLEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_SPARQLEXPRESSION_H

#include <array>
#include <memory>
#include <vector>

#include "backports/span.h"
#include "engine/sparqlExpressions/ExpressionCloneContext.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "engine/sparqlExpressions/SparqlExpressionTypes.h"
#include "rdfTypes/Variable.h"

namespace sparqlExpression {

// Virtual base class for an arbitrary Sparql Expression which holds the
// structure of the expression as well as the logic to evaluate this expression
// on a given intermediate result
class SparqlExpression {
 private:
  std::string _descriptor;
  bool isInsideAggregate_ = false;

 public:
  // ________________________________________________________________________
  using Ptr = std::unique_ptr<SparqlExpression>;

  // Evaluate a Sparql expression.
  virtual ExpressionResult evaluate(EvaluationContext*) const = 0;

  // Return all variables, needed for certain parser methods. If `excludeExists`
  // is true, `EXISTS` is treated as a scope boundary: variables that occur only
  // inside the body of an `EXISTS` are not returned, because they live in their
  // own scope and thus need not be bound by the surrounding query. This is used
  // by the parser to check that all variables used in a clause are actually
  // bound (see e.g. `ParsedQuery::checkUsedVariablesAreVisible`).
  virtual std::vector<const Variable*> containedVariables(
      bool excludeExists = false) const final;

  // Return the variables that occur in this expression directly, without the
  // ones of its children. Used by `containedVariables`.
  virtual ql::span<const Variable> getContainedVariablesNonRecursive() const;

  // Return all the variables that occur in the expression, but are not
  // aggregated. These variables must be grouped in a GROUP BY. The default
  // implementation works for aggregate expressions (which never have
  // unaggregated variables) and for expressions that only combine other
  // expressions and therefore propagate their unaggregated variables. Leaf
  // operations (in particular the `VariableExpression`) need to override this
  // method.
  virtual std::vector<Variable> getUnaggregatedVariables() const;

  // Return true iff this expression contains an aggregate like SUM, COUNT etc.
  // This information is needed to check if there is an implicit GROUP BY in a
  // query because any of the selected aliases contains an aggregate.
  virtual bool containsAggregate() const final;

  // Check if expression is an aggregate. If true, then the return type also
  // specifies, whether the aggregate is `DISTINCT` or not.
  enum struct AggregateStatus {
    NoAggregate,
    DistinctAggregate,
    NonDistinctAggregate
  };
  virtual AggregateStatus isAggregate() const;

  // Replace child at index `childIndex` with `newExpression`. Return the old
  // child.
  virtual std::unique_ptr<SparqlExpression> replaceChild(
      size_t childIndex, std::unique_ptr<SparqlExpression> newExpression);

  // Get a unique identifier for this expression, used as cache key.
  virtual std::string getCacheKey(
      const VariableToColumnMap& varColMap) const = 0;

  // Return true if we statically (without evaluating the expression) can
  // determine that its result will never contain undefined values / expression
  // errors.
  virtual bool isResultAlwaysDefined(
      [[maybe_unused]] const VariableToColumnMap& varColMap) const {
    return false;
  }

  // Return true iff this expression is guaranteed to produce the same result
  // on every invocation (i.e. does not contain `BNODE()`, `RAND()`, `UUID()`,
  // or `STRUUID()`). Every concrete subclass must implement this explicitly.
  [[nodiscard]] virtual bool isDeterministic() const = 0;

  // Get a short, human-readable identifier for this expression. The two
  // overloads must only be overridden jointly.
  virtual const std::string& descriptor() const;
  virtual std::string& descriptor();

  // For the pattern trick we need to know, whether this expression
  // is a non-distinct count of a single variable. In this case we return
  // the variable. Otherwise we return std::nullopt.
  virtual std::optional<SparqlExpressionPimpl::VariableAndDistinctness>
  getVariableForCount() const;

  // Helper function for getVariableForCount() : If this
  // expression is a single variable, return the name of this variable.
  // Otherwise, return std::nullopt.
  virtual std::optional<::Variable> getVariableOrNullopt() const;

  // Helper to identify if this is represents a `YEAR` expression.
  virtual bool isYearExpression() const;

  // ___________________________________________________________________________
  using LangFilterData = SparqlExpressionPimpl::LangFilterData;
  virtual std::optional<LangFilterData> getLanguageFilterExpression() const;

  // ___________________________________________________________________________
  using Estimates = SparqlExpressionPimpl::Estimates;
  virtual Estimates getEstimatesForFilterExpression(
      uint64_t inputSizeEstimate,
      [[maybe_unused]] const std::optional<Variable>& primarySortKeyVariable)
      const;

  // Returns a vector of pairs, each containing a `PrefilterExpression` and its
  // corresponding `Variable`. The `Variable` corresponds to the column (index
  // column) for which we want to perform the pre-filter procedure.
  // For the following SparqlExpressions, a pre-filter procedure can be
  // performed given a suitable PrefilterExpression can be constructed:
  // `logical-or`, `logical-and`, `logical-negate` (unary), `relational` and
  // `strstarts`.
  // `isNegated` is set to `false` by default. This boolean flag is toggled to
  // `true` if a `logical-negate` (!) expression (see
  // `UnaryNegateExpressionImpl` in NumericUnaryExpressions.cpp) is visited,
  // allowing this negation information to be passed to the children of the
  // respective expression tree. `isNegated` is used to select the suitable
  // merge procedure on the children's `PrefilterExpression`s for `logical-and`
  // and `logical-or` when constructing their corresponding vector of
  // <`PrefilterExpression`, `Variable`> pairs (see `getMergeFunction` in
  // NumericBinaryExpression.cpp).
  virtual std::vector<PrefilterExprVariablePair>
  getPrefilterExpressionForMetadata(const LocalVocabContext& context,
                                    bool isNegated = false) const;

  // Returns true iff this expression is a simple constant. Default
  // implementation returns `false`.
  virtual bool isConstantExpression() const;

  // Return the value of this expression if it is a simple constant, else
  // `std::nullopt`. Default implementation returns `std::nullopt`.
  virtual std::optional<TripleComponent> getConstantValue() const;

  // Returns true iff this expression is a STR(...) expression.  Default
  // implementation returns `false`.
  virtual bool isStrExpression() const;

  // Returns true iff this expression is an EXISTS(...) expression.  Default
  // implementation returns `false`.
  virtual bool isExistsExpression() const;

  // Returns true iff evaluating this expression (or any of its
  // subexpressions) reads all the columns that are visible in the query body,
  // without mentioning any of the corresponding variables explicitly
  // (currently only `COUNT(DISTINCT *)` does this). Such expressions inhibit
  // optimizations that strip columns which no variable in the query refers to.
  // The default implementation only recurses into the children, so an override
  // has to take care of the recursion itself if it has children. Note that
  // `COUNT(*)` does not belong here: it only looks at the number of rows, not
  // at their contents.
  virtual bool readsAllVisibleColumns() const;

  // Return non-null pointers to all `EXISTS` expressions in expression tree.
  // The result is passed in as a reference to simplify the recursive
  // implementation.
  virtual void getExistsExpressions(
      std::vector<const SparqlExpression*>& result) const;
  virtual void getExistsExpressions(std::vector<SparqlExpression*>& result);

  // Return a deep copy of this expression (including all its children) that is
  // evaluated in the `QueryExecutionContext` of the `context`. The copy shares
  // no state with this expression, in particular no caches, so that both can
  // be used independently (and concurrently). It may also use the index of the
  // `context` to precompute values, for example the `Id` of a constant (see
  // `LiteralExpression`). The descriptor and whether the expression is inside
  // an aggregate are copied.
  Ptr clone(ExpressionCloneContext& context) const;

  // __________________________________________________________________________
  virtual ~SparqlExpression() = default;

  // Returns all the children of this expression. Typically only used for
  // testing
  virtual ql::span<const SparqlExpression::Ptr> childrenForTesting()
      const final;

  virtual std::vector<SparqlExpression::Ptr> moveChildrenOut() && final;

  // Get the direct child expressions.
  virtual ql::span<SparqlExpression::Ptr> children() final;
  virtual ql::span<const SparqlExpression::Ptr> children() const final;

  // Return true if this expression or any of its ancestors in the expression
  // tree is an aggregate. For an example usage see the `LiteralExpression`
  // class. Must only be overridden jointly with `setIsInsideAggregate`.
  virtual bool isInsideAggregate() const;

  // After calling this function, `isInsideAggregate()` returns true for this
  // expression as well as for all its descendants. This function must be
  // called by all child classes that are aggregate expressions, and is
  // forwarded by expressions that wrap another one. Must only be overridden
  // jointly with `isInsideAggregate`.
  virtual void setIsInsideAggregate();

  // Return true iff this expression is evaluated on aggregated data, i.e. it is
  // part of a GROUP BY but not inside an aggregate. In this case the expression
  // only has to produce a single (constant) value per group.
  bool worksOnAggregatedData(const EvaluationContext* context) const;

 private:
  virtual ql::span<SparqlExpression::Ptr> childrenImpl() = 0;

  // The implementation of `clone`, which every concrete expression has to
  // implement (including expressions that inherit from another concrete
  // expression, as `clone` checks that the clone has the type of the
  // original). It only has to copy the state of the subclasses; `clone`
  // copies the state of `SparqlExpression` itself.
  virtual Ptr cloneImpl(ExpressionCloneContext& context) const = 0;

 protected:
  // Helper for `isDeterministic()` in subclasses: return true iff every direct
  // child of this expression is deterministic.
  bool areChildrenDeterministic() const;

  // Helpers for `cloneImpl()` in subclasses: return clones of all the
  // `children` (see `clone`), some of which may be `nullptr`.
  template <size_t N>
  static std::array<Ptr, N> cloneChildren(const std::array<Ptr, N>& children,
                                          ExpressionCloneContext& context) {
    std::array<Ptr, N> result;
    for (size_t i = 0; i < N; ++i) {
      result[i] = cloneChild(children[i], context);
    }
    return result;
  }
  static std::vector<Ptr> cloneChildren(const std::vector<Ptr>& children,
                                        ExpressionCloneContext& context);
  // Return a clone of `child` or `nullptr` if it is `nullptr`.
  static Ptr cloneChild(const Ptr& child, ExpressionCloneContext& context) {
    return child ? child->clone(context) : nullptr;
  }
};
}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_SPARQLEXPRESSION_H
