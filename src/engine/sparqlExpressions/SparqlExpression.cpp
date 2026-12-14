//   Copyright 2024, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#include "engine/sparqlExpressions/SparqlExpression.h"

#include <absl/strings/str_cat.h>

#include <typeinfo>

#include "backports/algorithm.h"
#include "backports/iterator.h"

namespace sparqlExpression {

// _____________________________________________________________________________
std::vector<const Variable*> SparqlExpression::containedVariables(
    bool excludeExists) const {
  // An `EXISTS` is a scope boundary: the variables of its body are only visible
  // inside the `EXISTS` (correlated variables are resolved later via the
  // `ExistsJoin`). Hence, when `excludeExists` is set, we do not descend into
  // it.
  if (excludeExists && isExistsExpression()) {
    return {};
  }
  std::vector<const Variable*> result;
  // Recursively aggregate the variables from all children.
  for (const auto& child : children()) {
    ad_utility::appendVector(result, child->containedVariables(excludeExists));
  }

  // Add the variables from this expression.
  ql::ranges::copy(getContainedVariablesNonRecursive() |
                       ql::views::transform(ad_utility::addressOf),
                   std::back_inserter(result));
  return result;
}

// _____________________________________________________________________________
std::vector<Variable> SparqlExpression::getUnaggregatedVariables() const {
  // Aggregates always aggregate over all variables, so no variables remain
  // unaggregated.
  if (isAggregate() != AggregateStatus::NoAggregate) {
    return {};
  }
  // Default implementation: This expression adds no variables, but all
  // unaggregated variables from the children remain unaggregated.
  std::vector<Variable> result;
  for (const auto& child : children()) {
    auto childResult = child->getUnaggregatedVariables();
    result.insert(result.end(), ql::make_move_iterator(childResult.begin()),
                  ql::make_move_iterator(childResult.end()));
  }
  return result;
}

// _____________________________________________________________________________
bool SparqlExpression::containsAggregate() const {
  if (isAggregate() != AggregateStatus::NoAggregate) {
    AD_CORRECTNESS_CHECK(isInsideAggregate());
    return true;
  }

  return ql::ranges::any_of(
      children(), [](const Ptr& child) { return child->containsAggregate(); });
}

// _____________________________________________________________________________
bool SparqlExpression::areChildrenDeterministic() const {
  return ql::ranges::all_of(
      children(), [](const Ptr& child) { return child->isDeterministic(); });
}

// _____________________________________________________________________________
auto SparqlExpression::clone(ExpressionCloneContext& context) const -> Ptr {
  Ptr result = cloneImpl(context);
  AD_CORRECTNESS_CHECK(result != nullptr);
  // A subclass that doesn't implement `cloneImpl` itself would silently be
  // cloned as the class it inherits it from.
  const SparqlExpression& resultRef = *result;
  AD_CORRECTNESS_CHECK(typeid(resultRef) == typeid(*this), [this]() {
    return absl::StrCat("The expression class ", typeid(*this).name(),
                        " doesn't implement `cloneImpl`");
  });
  result->_descriptor = _descriptor;
  result->isInsideAggregate_ = isInsideAggregate_;
  return result;
}

// _____________________________________________________________________________
auto SparqlExpression::cloneChildren(const std::vector<Ptr>& children,
                                     ExpressionCloneContext& context)
    -> std::vector<Ptr> {
  std::vector<Ptr> result;
  result.reserve(children.size());
  for (const auto& child : children) {
    result.push_back(cloneChild(child, context));
  }
  return result;
}

// _____________________________________________________________________________
auto SparqlExpression::isAggregate() const -> AggregateStatus {
  return AggregateStatus::NoAggregate;
}

// _____________________________________________________________________________
std::unique_ptr<SparqlExpression> SparqlExpression::replaceChild(
    size_t childIndex, std::unique_ptr<SparqlExpression> newExpression) {
  AD_CONTRACT_CHECK(childIndex < children().size());
  return std::exchange(children()[childIndex], std::move(newExpression));
}

// _____________________________________________________________________________
const std::string& SparqlExpression::descriptor() const { return _descriptor; }

// _____________________________________________________________________________
std::string& SparqlExpression::descriptor() { return _descriptor; }

// _____________________________________________________________________________
std::optional<SparqlExpressionPimpl::VariableAndDistinctness>
SparqlExpression::getVariableForCount() const {
  return std::nullopt;
}

// _____________________________________________________________________________
std::optional<::Variable> SparqlExpression::getVariableOrNullopt() const {
  return std::nullopt;
}

// _____________________________________________________________________________
bool SparqlExpression::isYearExpression() const { return false; }

// _____________________________________________________________________________
using LangFilterData = SparqlExpressionPimpl::LangFilterData;
std::optional<LangFilterData> SparqlExpression::getLanguageFilterExpression()
    const {
  return std::nullopt;
}

// _____________________________________________________________________________
using Estimates = SparqlExpressionPimpl::Estimates;
Estimates SparqlExpression::getEstimatesForFilterExpression(
    uint64_t inputSizeEstimate,
    [[maybe_unused]] const std::optional<Variable>& primarySortKeyVariable)
    const {
  // Default estimates: Each element can be computed in O(1) and nothing is
  // filtered out.
  return {inputSizeEstimate, inputSizeEstimate};
}

// _____________________________________________________________________________
// The default implementation returns an empty vector given that for most
// `SparqlExpressions` no pre-filter procedure is available. Only specific
// expressions that yield boolean values support the construction of
// <`PrefilterExpression`, `Variable`> pairs. For more information, refer to the
// declaration of this method in SparqlExpression.h. `SparqlExpression`s for
// which pre-filtering over the `IndexScan` is supported, override the virtual
// `getPrefilterExpressionForMetadata` method declared there.
std::vector<PrefilterExprVariablePair>
SparqlExpression::getPrefilterExpressionForMetadata(
    [[maybe_unused]] const LocalVocabContext& context,
    [[maybe_unused]] bool isNegated) const {
  return {};
}

// _____________________________________________________________________________
bool SparqlExpression::isConstantExpression() const { return false; }

// _____________________________________________________________________________
std::optional<TripleComponent> SparqlExpression::getConstantValue() const {
  return std::nullopt;
}

// _____________________________________________________________________________
bool SparqlExpression::isStrExpression() const { return false; }

// _____________________________________________________________________________
ql::span<const SparqlExpression::Ptr> SparqlExpression::childrenForTesting()
    const {
  return children();
}

// _____________________________________________________________________________
std::vector<SparqlExpression::Ptr> SparqlExpression::moveChildrenOut() && {
  auto span = children();
  return {ql::make_move_iterator(span.begin()),
          ql::make_move_iterator(span.end())};
}

// _____________________________________________________________________________
ql::span<SparqlExpression::Ptr> SparqlExpression::children() {
  return childrenImpl();
}

// _____________________________________________________________________________
ql::span<const SparqlExpression::Ptr> SparqlExpression::children() const {
  auto children = const_cast<SparqlExpression&>(*this).children();
  return {children.data(), children.size()};
}

// _____________________________________________________________________________
ql::span<const Variable> SparqlExpression::getContainedVariablesNonRecursive()
    const {
  // Default implementation: This expression adds no strings or variables.
  return {};
}

// _____________________________________________________________________________
void SparqlExpression::setIsInsideAggregate() {
  isInsideAggregate_ = true;
  // Note: `child` is a `unique_ptr` to a non-const object. So we could
  // technically use `const auto&` in the following loop, but this would be
  // misleading (the pointer is used in a `const` manner, but the pointee is
  // not).
  for (auto& child : children()) {
    child->setIsInsideAggregate();
  }
}

// _____________________________________________________________________________
bool SparqlExpression::isInsideAggregate() const {
  if (isAggregate() != AggregateStatus::NoAggregate) {
    AD_CORRECTNESS_CHECK(
        isInsideAggregate_,
        "This indicates a missing call to `setIsInsideAggregate()` inside the "
        "constructor of an aggregate expression");
  }
  return isInsideAggregate_;
}

// _____________________________________________________________________________
bool SparqlExpression::worksOnAggregatedData(
    const EvaluationContext* context) const {
  return context->_isPartOfGroupBy && !isInsideAggregate();
}

// ________________________________________________________________
bool SparqlExpression::isExistsExpression() const { return false; }

// _____________________________________________________________________________
bool SparqlExpression::readsAllVisibleColumns() const {
  return ql::ranges::any_of(children(),
                            &SparqlExpression::readsAllVisibleColumns);
}

//______________________________________________________________________________
template <typename SparqlExpressionT>
void getExistsExpressionsImpl(SparqlExpressionT& self,
                              std::vector<SparqlExpressionT*>& result) {
  static_assert(ad_utility::isSimilar<SparqlExpressionT, SparqlExpression>);
  if (self.isExistsExpression()) {
    result.push_back(&self);
  }
  for (auto& child : self.children()) {
    child->getExistsExpressions(result);
  }
}

//______________________________________________________________________________
void SparqlExpression::getExistsExpressions(
    std::vector<const SparqlExpression*>& result) const {
  getExistsExpressionsImpl(*this, result);
}
//______________________________________________________________________________
void SparqlExpression::getExistsExpressions(
    std::vector<SparqlExpression*>& result) {
  getExistsExpressionsImpl(*this, result);
}
}  // namespace sparqlExpression
