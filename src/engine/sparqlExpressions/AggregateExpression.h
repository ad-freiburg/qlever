// Copyright 2021, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_AGGREGATEEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_AGGREGATEEXPRESSION_H

#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/RelationalExpressionHelpers.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionTypes.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "global/ValueIdComparators.h"

namespace sparqlExpression {

// This can be used as the `FinalOperation` parameter to an
// `AggregateExpression` if there is nothing to be done on the final result.
struct Identity {
  template <typename T>
  auto operator()(T&& result, size_t) const {
    return AD_FWD(result);
  }
};

namespace detail {

// For a given `operandGenerator`, generate the sequence of distinct values.
// This is needed for aggregation together with the `DISTINCT` keyword. For
// example, `COUNT(DISTINCT ?x)` should count the number of distinct values for
// `?x`.
#ifdef QLEVER_USE_SPLIT_LAYOUT
// A set of `Id`s for `getUniqueElements` below. With the split layout, an `Id`
// has 16 bytes, of which only 9 are used, so a hash set of `Id`s needs twice
// the memory of a hash set of 64-bit words (and is slower to fill, because the
// memory of a large hash set is accessed randomly). Typically, almost all the
// `Id`s of an expression result have the same datatype, so this class stores
// only the payloads of the `Id`s with the datatype of the first `Id`, and the
// complete `Id`s only for all the other `Id`s.
//
// NOTE: `Id`s of type `LocalVocabIndex` are never compared by their payload
// (which is a pointer), so they are always stored as complete `Id`s.
class HashSetOfIds {
  ad_utility::HashSetWithMemoryLimit<Id::PayloadType> payloadsOfMainDatatype_;
  ad_utility::HashSetWithMemoryLimit<Id> otherIds_;
  std::optional<Id::DatatypeType> mainDatatype_;

 public:
  // Construct a set that is expected to store about `expectedSize` `Id`s.
  HashSetOfIds(size_t expectedSize,
               const ad_utility::AllocatorWithLimit<Id>& allocator)
      : payloadsOfMainDatatype_(expectedSize, allocator),
        otherIds_(0, allocator) {}

  // Insert the `id` and return true iff it was not yet contained.
  bool insert(Id id) {
    const auto datatype = id.getDatatypeBits();
    if (datatype != static_cast<Id::DatatypeType>(Datatype::LocalVocabIndex)) {
      if (!mainDatatype_.has_value()) {
        mainDatatype_ = datatype;
      }
      if (datatype == mainDatatype_.value()) {
        return payloadsOfMainDatatype_.insert(id.getPayloadBits()).second;
      }
    }
    return otherIds_.insert(id).second;
  }
};
#endif

// The set that `getUniqueElements` below uses for the elements of type `T`:
// `insert` returns true iff the element was not yet contained.
template <typename T>
class SetOfUniqueElements {
  ad_utility::HashSetWithMemoryLimit<T> set_;

 public:
  template <typename Allocator>
  SetOfUniqueElements(size_t expectedSize, const Allocator& allocator)
      : set_(expectedSize, allocator) {}
  bool insert(const T& element) { return set_.insert(element).second; }
};
#ifdef QLEVER_USE_SPLIT_LAYOUT
template <>
class SetOfUniqueElements<Id> : public HashSetOfIds {
 public:
  using HashSetOfIds::HashSetOfIds;
};
#endif

inline auto getUniqueElements = [](const EvaluationContext* context,
                                   size_t inputSize, auto operandGenerator) {
  using OperandGenerator = decltype(operandGenerator);
  using Value = ql::ranges::range_value_t<OperandGenerator>;
  SetOfUniqueElements<Value> uniqueHashSet(inputSize, context->_allocator);
  // Note: The `filter` below is technically undefined behavior for
  // `std::views::filter`, because in a second iteration the values would
  // all be filtered out, because they are already contained in the hash map.
  // We mitigate this issue by using the `filter` from range-v3 +
  // `ForceInputView`, which disallows multiple calls to `begin`.
  //
  // NOTE: The consumers of this range check for cancellation, but they never
  // see the duplicates that are skipped here, so we have to check here, too.
  return ad_utility::ForceInputView(
      std::move(operandGenerator) |
      ::ranges::views::filter([set = std::move(uniqueHashSet),
                               context](const auto& operand) mutable {
        context->cancellationHandle_->throwIfCancelled();
        return set.insert(operand);
      }));
};

// Class for a SPARQL expression that aggregates a given set of values to a
// single value using `AggregateOperation`, and then applies `FinalOperation`.
//
// NOTE: The `FinalOperation` is typically the `Identity` from above. One
// exception is the `AvgExpression`, where the `FinalOperation` divides the
// aggregated value (sum) by the number of elements.
template <typename AggregateOperation, typename FinalOperation = Identity>
class AggregateExpression : public SparqlExpression {
 public:
  // Create an aggregate expression from the given arguments. For example, for
  // `SUM(?x + 5)`, `child` is the expression for `?x + 5`, `distinct` is
  // `false`, and `aggregateOp` is the operation for computing the sum.
  //
  // NOTE: For almost all aggregates, the `AggregateOperation` is stateless,
  // hence the default-constructed default argument. The only exception is the
  // `GROUP_CONCAT` expression, which stores its separator in the
  // `AggregateOperation`.
  AggregateExpression(bool distinct, Ptr&& child,
                      AggregateOperation aggregateOp = AggregateOperation{});

  // Evaluate this aggregate expression.
  ExpressionResult evaluate(EvaluationContext* context) const override;

  // Each aggregate expression has to say what its result for an empty group is
  // (needed only for implicit GROUP BYs).
  virtual ValueId resultForEmptyGroup() const = 0;

  // Yes, this is an aggregate expression.
  AggregateStatus isAggregate() const override {
    return _distinct ? AggregateStatus::DistinctAggregate
                     : AggregateStatus::NonDistinctAggregate;
  }

  // Get the cache key for this expression.
  [[nodiscard]] std::string getCacheKey(
      const VariableToColumnMap& varColMap) const override;

  // Needed for the pattern trick, see `SparqlExpression.h`.
  [[nodiscard]] std::optional<SparqlExpressionPimpl::VariableAndDistinctness>
  getVariableForCount() const override;

  [[nodiscard]] bool isDeterministic() const override {
    return _child->isDeterministic();
  }

 private:
  // _________________________________________________________________________
  ql::span<SparqlExpression::Ptr> childrenImpl() override;

 protected:
  bool _distinct;
  Ptr _child;
  AggregateOperation _aggregateOp;
};

// Instantiations of `AggregateExpression` for COUNT, SUM, AVG, MIN, and MAX.

// Shortcut for a binary `AggregateExpression` (all of them are binary).
template <typename Function, typename ValueGetter>
using AGG_EXP = AggregateExpression<
    Operation<2, FunctionAndValueGetters<Function, ValueGetter>>>;

// Helper struct that for a given `NumericOperation` with numeric arguments
// and result (integer or floating points), returns the corresponding function
// with arguments and result of type `NumericValue` (which is a `std::variant`).
template <typename NumericOperation>
struct NumericExpressionForAggregate {
  template <typename... Args>
  auto operator()(const Args&... args) const
      -> CPP_ret(NumericValue)(
          requires(ad_utility::SimilarTo<Args, NumericValue>&&...)) {
    auto visitor = [](const auto&... t) -> NumericValue {
      if constexpr ((... ||
                     std::is_same_v<NotNumeric, std::decay_t<decltype(t)>>)) {
        return NotNumeric{};
      } else {
        return (NumericOperation{}(t...));
      }
    };
    return std::visit(visitor, args...);
  }
};

template <typename NumericOperation>
inline auto makeNumericExpressionForAggregate() {
  return NumericExpressionForAggregate<NumericOperation>{};
}

// Aggregate expression for COUNT.
//
// NOTE: For this expression, we have to override `getVariableForCount` for the
// pattern trick.
struct Count {
  template <typename T1, typename T2>
  int64_t operator()(const T1& a, const T2& b) const {
    return a + b;
  }
};
using CountExpressionBase = AGG_EXP<Count, IsValidValueGetter>;
class CountExpression : public CountExpressionBase {
  using CountExpressionBase::CountExpressionBase;
  [[nodiscard]] std::optional<SparqlExpressionPimpl::VariableAndDistinctness>
  getVariableForCount() const override {
    auto optionalVariable = _child->getVariableOrNullopt();
    if (optionalVariable.has_value()) {
      return SparqlExpressionPimpl::VariableAndDistinctness{
          std::move(optionalVariable.value()), _distinct};
    } else {
      return std::nullopt;
    }
  }
  ValueId resultForEmptyGroup() const override { return Id::makeFromInt(0); }
};

// Aggregate expression for SUM.
using AddForSum = NumericExpressionForAggregate<std::plus<>>;
using SumExpressionBase = AGG_EXP<AddForSum, NumericValueGetter>;
class SumExpression : public AGG_EXP<AddForSum, NumericValueGetter> {
  using SumExpressionBase::SumExpressionBase;
  ValueId resultForEmptyGroup() const override { return Id::makeFromInt(0); }
};

// Aggregate expression for AVG.
struct AvgFinalOperation {
  NumericValue operator()(const NumericValue& aggregation,
                          size_t numElements) const {
    return makeNumericExpressionForAggregate<std::divides<>>()(
        aggregation, NumericValue{static_cast<double>(numElements)});
  }
};
using AvgOperation =
    Operation<2, FunctionAndValueGetters<AddForSum, NumericValueGetter>>;
using AvgExpressionBase = AggregateExpression<AvgOperation, AvgFinalOperation>;
class AvgExpression : public AvgExpressionBase {
  using AvgExpressionBase::AvgExpressionBase;
  ValueId resultForEmptyGroup() const override { return Id::makeFromInt(0); }
};

// Aggregate expression for MIN and MAX, which the standard defines via the
// order of `ORDER BY` (`ASC` resp. `DESC`), see `OrderByComparator`.
template <valueIdComparators::Comparison comparison>
struct MinMaxForAllTypes {
  static_assert(comparison == valueIdComparators::Comparison::LT ||
                comparison == valueIdComparators::Comparison::GT);

  // Return true iff `a` comes first in the order of this aggregate, that is, it
  // is less (`MIN`) resp. greater (`MAX`) than `b`. The name is neutral,
  // because the same function serves both directions.
  template <typename T>
  static bool comesFirst(const T& a, const T& b, const EvaluationContext* ctx) {
    int result = withValueIds(
        ctx,
        [ctx](Id idA, Id idB) {
          return ctx->orderByComparator_.compare(idA, idB);
        },
        a, b);
    return comparison == valueIdComparators::Comparison::LT ? result < 0
                                                            : result > 0;
  }

  // Return `a` if it comes first, and else `b`. Taking them by value moves the
  // result (which may hold a string) instead of copying it.
  template <typename T>
  auto operator()(T a, T b, const EvaluationContext* ctx) const
      -> CPP_ret(T)(requires SingleExpressionResult<T>) {
    return comesFirst(a, b, ctx) ? std::move(a) : std::move(b);
  }
};
using MinForAllTypes = MinMaxForAllTypes<valueIdComparators::Comparison::LT>;
using MaxForAllTypes = MinMaxForAllTypes<valueIdComparators::Comparison::GT>;
using MinExpressionBase = AGG_EXP<MinForAllTypes, ActualValueGetter>;
using MaxExpressionBase = AGG_EXP<MaxForAllTypes, ActualValueGetter>;
class MinExpression : public MinExpressionBase {
  using MinExpressionBase::MinExpressionBase;
  ValueId resultForEmptyGroup() const override { return Id::makeUndefined(); }
};
class MaxExpression : public MaxExpressionBase {
  using MaxExpressionBase::MaxExpressionBase;
  ValueId resultForEmptyGroup() const override { return Id::makeUndefined(); }
};

}  // namespace detail

using detail::AvgExpression;
using detail::CountExpression;
using detail::MaxExpression;
using detail::MinExpression;
using detail::SumExpression;
}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_AGGREGATEEXPRESSION_H
