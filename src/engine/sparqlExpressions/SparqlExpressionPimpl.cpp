//  Copyright 2021, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "backports/algorithm.h"
#include "backports/reflection.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "util/Algorithm.h"

namespace sparqlExpression {

// __________________________________________________________________________
SparqlExpressionPimpl::SparqlExpressionPimpl(
    std::shared_ptr<SparqlExpression>&& pimpl, std::string descriptor)
    : _pimpl{std::move(pimpl)} {
  _pimpl->descriptor() = std::move(descriptor);
}

// ___________________________________________________________________________
SparqlExpressionPimpl::~SparqlExpressionPimpl() = default;

// ___________________________________________________________________________
std::vector<const Variable*> SparqlExpressionPimpl::containedVariables(
    bool excludeExists) const {
  return _pimpl->containedVariables(excludeExists);
}

// ____________________________________________________________________________
SparqlExpressionPimpl::SparqlExpressionPimpl(SparqlExpressionPimpl&&) noexcept =
    default;
SparqlExpressionPimpl& SparqlExpressionPimpl::operator=(
    SparqlExpressionPimpl&&) noexcept = default;
SparqlExpressionPimpl::SparqlExpressionPimpl(const SparqlExpressionPimpl&) =
    default;
SparqlExpressionPimpl& SparqlExpressionPimpl::operator=(
    const SparqlExpressionPimpl&) = default;

// ____________________________________________________________________________
std::vector<Variable> SparqlExpressionPimpl::getUnaggregatedVariables(
    const ad_utility::HashSet<Variable>& groupedVariables) const {
  auto vars = _pimpl->getUnaggregatedVariables();
  ql::erase_if(vars,
               [&](const auto& var) { return groupedVariables.contains(var); });
  return vars;
}

// ___________________________________________________________________________
std::optional<SparqlExpressionPimpl::VariableAndDistinctness>
SparqlExpressionPimpl::getVariableForCount() const {
  return _pimpl->getVariableForCount();
}

// ___________________________________________________________________________
std::optional<::Variable> SparqlExpressionPimpl::getVariableOrNullopt() const {
  return _pimpl->getVariableOrNullopt();
}

// ___________________________________________________________________________
std::string SparqlExpressionPimpl::getCacheKey(
    const VariableToColumnMap& variableToColumnMap) const {
  return _pimpl->getCacheKey(variableToColumnMap);
}

// ___________________________________________________________________________
bool SparqlExpressionPimpl::isResultAlwaysDefined(
    const VariableToColumnMap& variableToColumnMap) const {
  return _pimpl->isResultAlwaysDefined(variableToColumnMap);
}

namespace {
// A `SparqlExpression` that shares ownership of a `SparqlExpressionPimpl` and
// forwards all functions to it, including the children, so it behaves exactly
// like the wrapped expression.
// The data members of `SparqlExpression` are not used, as all functions that
// access them are forwarded.
//
// NOTE: Code that inspects the type of an expression with a `dynamic_cast`
// (like `isAndExpression` or `getComparison`) does not see the type of the
// wrapped expression. `splitConjunction` therefore returns the wrapped
// expressions and not the wrappers.
class SharedExpression : public SparqlExpression {
  SparqlExpressionPimpl wrapped_;

  SparqlExpression& wrapped() { return *wrapped_.getPimpl(); }
  const SparqlExpression& wrapped() const { return *wrapped_.getPimpl(); }

 public:
  explicit SharedExpression(SparqlExpressionPimpl expression)
      : wrapped_{std::move(expression)} {}

  // Return the wrapped expression.
  const SparqlExpressionPimpl& expression() const { return wrapped_; }

  // ___________________________________________________________________________
  const std::string& descriptor() const override {
    return wrapped().descriptor();
  }

  // ___________________________________________________________________________
  std::string& descriptor() override { return wrapped().descriptor(); }

  // ___________________________________________________________________________
  bool isInsideAggregate() const override {
    return wrapped().isInsideAggregate();
  }

  // ___________________________________________________________________________
  void setIsInsideAggregate() override { wrapped().setIsInsideAggregate(); }

  // ___________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext* context) const override {
    return wrapped().evaluate(context);
  }

  // ___________________________________________________________________________
  std::vector<Variable> getUnaggregatedVariables() const override {
    return wrapped().getUnaggregatedVariables();
  }

  // ___________________________________________________________________________
  AggregateStatus isAggregate() const override {
    return wrapped().isAggregate();
  }

  // ___________________________________________________________________________
  Ptr replaceChild(size_t childIndex, Ptr newExpression) override {
    return wrapped().replaceChild(childIndex, std::move(newExpression));
  }

  // ___________________________________________________________________________
  std::string getCacheKey(const VariableToColumnMap& varColMap) const override {
    return wrapped().getCacheKey(varColMap);
  }

  // ___________________________________________________________________________
  bool isResultAlwaysDefined(
      const VariableToColumnMap& varColMap) const override {
    return wrapped().isResultAlwaysDefined(varColMap);
  }

  // ___________________________________________________________________________
  bool isDeterministic() const override { return wrapped().isDeterministic(); }

  // ___________________________________________________________________________
  std::optional<SparqlExpressionPimpl::VariableAndDistinctness>
  getVariableForCount() const override {
    return wrapped().getVariableForCount();
  }

  // ___________________________________________________________________________
  std::optional<Variable> getVariableOrNullopt() const override {
    return wrapped().getVariableOrNullopt();
  }

  // ___________________________________________________________________________
  bool isYearExpression() const override {
    return wrapped().isYearExpression();
  }

  // ___________________________________________________________________________
  std::optional<LangFilterData> getLanguageFilterExpression() const override {
    return wrapped().getLanguageFilterExpression();
  }

  // ___________________________________________________________________________
  Estimates getEstimatesForFilterExpression(
      uint64_t inputSizeEstimate,
      const std::optional<Variable>& primarySortKeyVariable) const override {
    return wrapped().getEstimatesForFilterExpression(inputSizeEstimate,
                                                     primarySortKeyVariable);
  }

  // ___________________________________________________________________________
  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      const LocalVocabContext& context, bool isNegated) const override {
    return wrapped().getPrefilterExpressionForMetadata(context, isNegated);
  }

  // ___________________________________________________________________________
  bool isConstantExpression() const override {
    return wrapped().isConstantExpression();
  }

  // ___________________________________________________________________________
  std::optional<TripleComponent> getConstantValue() const override {
    return wrapped().getConstantValue();
  }

  // ___________________________________________________________________________
  bool isStrExpression() const override { return wrapped().isStrExpression(); }

  // ___________________________________________________________________________
  bool isExistsExpression() const override {
    return wrapped().isExistsExpression();
  }

  // ___________________________________________________________________________
  bool readsAllVisibleColumns() const override {
    return wrapped().readsAllVisibleColumns();
  }

  // ___________________________________________________________________________
  void getExistsExpressions(
      std::vector<const SparqlExpression*>& result) const override {
    wrapped().getExistsExpressions(result);
  }

  // ___________________________________________________________________________
  void getExistsExpressions(std::vector<SparqlExpression*>& result) override {
    wrapped().getExistsExpressions(result);
  }

  // ___________________________________________________________________________
  ql::span<const Variable> getContainedVariablesNonRecursive() const override {
    return wrapped().getContainedVariablesNonRecursive();
  }

 private:
  // ___________________________________________________________________________
  ql::span<Ptr> childrenImpl() override { return wrapped().children(); }

  // The clone shares the clone of the wrapped expression with all the other
  // clones of it for the same `context`, just like the original shares the
  // wrapped expression.
  Ptr cloneImpl(ExpressionCloneContext& context) const override {
    auto wrapped = wrapped_;
    wrapped.cloneFor(context);
    return std::make_unique<SharedExpression>(std::move(wrapped));
  }
};

#ifdef QLEVER_HAS_REFLECTION
// Return true iff `SharedExpression` overrides all the virtual functions of
// `SparqlExpression` that are not `final`, so that none of them falls back to
// the default implementation instead of forwarding to the wrapped expression.
// Each override overrides exactly one function, so it suffices to count them.
consteval bool overridesAllVirtualFunctions() {
  constexpr auto ctx = std::meta::access_context::unchecked();
  auto canBeOverridden = [](std::meta::info function) {
    return std::meta::is_virtual(function) && !std::meta::is_final(function) &&
           !std::meta::is_destructor(function);
  };
  auto isOverride = [](std::meta::info function) {
    return std::meta::is_override(function) &&
           !std::meta::is_destructor(function);
  };
  return ql::ranges::count_if(std::meta::members_of(^^SparqlExpression, ctx),
                              canBeOverridden) ==
         ql::ranges::count_if(std::meta::members_of(^^SharedExpression, ctx),
                              isOverride);
}
static_assert(overridesAllVirtualFunctions(),
              "`SharedExpression` has to forward (via overriding) all the "
              "virtual functions of `SparqlExpression` that are not `final` "
              "to the expression it wraps");

// The state of `SparqlExpression` (its descriptor and whether it is inside an
// aggregate) is only accessed by virtual functions, which `SharedExpression`
// forwards. A new data member would be state that `SharedExpression` doesn't
// forward, so it has to be checked here.
static_assert(
    std::meta::nonstatic_data_members_of(^^SparqlExpression,
                                         std::meta::access_context::unchecked())
            .size() == 2,
    "`SparqlExpression` has a new data member, check that `SharedExpression` "
    "forwards the functions that access it");
#endif
}  // namespace

// ___________________________________________________________________________
std::vector<SparqlExpressionPimpl> SparqlExpressionPimpl::splitConjunction()
    const {
  std::vector<SparqlExpressionPimpl> result;
  auto split = [this, &result](SparqlExpression& expression,
                               auto& self) -> void {
    if (isAndExpression(expression)) {
      for (auto& child : expression.children()) {
        self(*child, self);
      }
      return;
    }
    // A conjunct made by `makeConjunction` is split like the expression it
    // wraps (the wrapper itself has no type that the caller could inspect).
    if (const auto* shared =
            dynamic_cast<const SharedExpression*>(&expression)) {
      ad_utility::appendVector(result, shared->expression().splitConjunction());
      return;
    }
    // The aliasing constructor of `std::shared_ptr` keeps the complete tree
    // alive as long as the conjunct is used.
    result.push_back(SparqlExpressionPimpl{
        std::shared_ptr<SparqlExpression>{_pimpl, &expression},
        expression.descriptor()});
    // The conjunct is part of the (possibly cloned) tree of this expression.
    result.back().clonedFor_ = clonedFor_;
  };
  split(*_pimpl, split);
  return result;
}

// _____________________________________________________________________________
SparqlExpressionPimpl SparqlExpressionPimpl::makeConjunction(
    ql::span<const SparqlExpressionPimpl> expressions) {
  AD_CONTRACT_CHECK(!expressions.empty());
  if (expressions.size() == 1) {
    return expressions.front();
  }
  SparqlExpression::Ptr result =
      std::make_unique<SharedExpression>(expressions.front());
  for (const auto& expression : expressions.subspan(1)) {
    result = makeAndExpression(std::move(result),
                               std::make_unique<SharedExpression>(expression));
  }
  SparqlExpressionPimpl conjunction{
      std::move(result),
      absl::StrJoin(expressions, " && ",
                    [](std::string* out, const auto& expression) {
                      absl::StrAppend(out, expression.getDescriptor());
                    })};
  // The conjunction only consists of (wrappers of) the `expressions`, so it is
  // a clone for a context iff all of them are.
  const auto& clonedFor = expressions.front().clonedFor_;
  if (ql::ranges::all_of(expressions, [&clonedFor](const auto& expression) {
        return expression.clonedFor_ == clonedFor;
      })) {
    conjunction.clonedFor_ = clonedFor;
  }
  return conjunction;
}

// _____________________________________________________________________________
void SparqlExpressionPimpl::cloneFor(ExpressionCloneContext& context) {
  auto id = context.id();
  if (clonedFor_ == id) {
    return;
  }
  _pimpl = context.cloneShared(_pimpl);
  clonedFor_ = id;
}

// ___________________________________________________________________________
bool SparqlExpressionPimpl::isDeterministic() const {
  return _pimpl->isDeterministic();
}

// ___________________________________________________________________________
std::optional<TripleComponent> SparqlExpressionPimpl::getConstantValue() const {
  return _pimpl->getConstantValue();
}

// ____________________________________________________________________________
const std::string& SparqlExpressionPimpl::getDescriptor() const {
  return _pimpl->descriptor();
}

// ____________________________________________________________________________
void SparqlExpressionPimpl::setDescriptor(std::string descriptor) {
  _pimpl->descriptor() = std::move(descriptor);
}

// _____________________________________________________________________________
bool SparqlExpressionPimpl::isVariableContained(
    const Variable& variable) const {
  return ql::ranges::any_of(
      containedVariables(),
      [&variable](const auto* varPtr) { return *varPtr == variable; });
}

// _____________________________________________________________________________
std::optional<SparqlExpressionPimpl::LangFilterData>
SparqlExpressionPimpl::getLanguageFilterExpression() const {
  return _pimpl->getLanguageFilterExpression();
}

// _____________________________________________________________________________
auto SparqlExpressionPimpl::getEstimatesForFilterExpression(
    uint64_t inputSizeEstimate,
    const std::optional<Variable>& primarySortKeyVariable) -> Estimates {
  return _pimpl->getEstimatesForFilterExpression(inputSizeEstimate,
                                                 primarySortKeyVariable);
}

//_____________________________________________________________________________
std::vector<PrefilterExprVariablePair>
SparqlExpressionPimpl::getPrefilterExpressionForMetadata(
    const LocalVocabContext& context) const {
  return _pimpl->getPrefilterExpressionForMetadata(context);
}

// _____________________________________________________________________________
bool SparqlExpressionPimpl::containsAggregate() const {
  return _pimpl->containsAggregate();
}

// _____________________________________________________________________________
bool SparqlExpressionPimpl::readsAllVisibleColumns() const {
  return _pimpl->readsAllVisibleColumns();
}

// ______________________________________________________________________________
SparqlExpressionPimpl SparqlExpressionPimpl::makeVariableExpression(
    const Variable& variable) {
  return {std::make_unique<VariableExpression>(variable), variable.name()};
}

// _____________________________________________________________________________
std::vector<const SparqlExpression*>
SparqlExpressionPimpl::getExistsExpressions() const {
  std::vector<const SparqlExpression*> result;
  _pimpl->getExistsExpressions(result);
  return result;
}

// _____________________________________________________________________________
std::vector<SparqlExpression*> SparqlExpressionPimpl::getExistsExpressions() {
  std::vector<SparqlExpression*> result;
  _pimpl->getExistsExpressions(result);
  return result;
}
}  // namespace sparqlExpression
