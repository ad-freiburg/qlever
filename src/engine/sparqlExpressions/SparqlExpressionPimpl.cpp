//  Copyright 2021, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"

#include <absl/strings/str_cat.h>

#include "backports/algorithm.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/SparqlExpression.h"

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
    // The aliasing constructor of `std::shared_ptr` keeps the complete tree
    // alive as long as the conjunct is used.
    result.push_back(SparqlExpressionPimpl{
        std::shared_ptr<SparqlExpression>{_pimpl, &expression},
        expression.descriptor()});
  };
  split(*_pimpl, split);
  return result;
}

namespace {
// A conjunct of `makeConjunction`, which only forwards to the expression that
// it shares. It has no children, so the expression tree ends here (see the
// comment of `makeConjunction`), and it doesn't support aggregates.
class SharedConjunct : public SparqlExpression {
  SparqlExpressionPimpl wrapped_;
  // The variables of `wrapped_`, because `containedVariables` can only follow
  // the children of an expression. Therefore `EXISTS` is no scope boundary
  // here (see `containedVariables(excludeExists)`).
  std::vector<Variable> variables_;

 public:
  explicit SharedConjunct(const SparqlExpressionPimpl& wrapped)
      : wrapped_{wrapped},
        variables_{::ranges::to_vector(
            wrapped.containedVariables() |
            ql::views::transform([](const Variable* v) { return *v; }))} {}

  // ___________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext* context) const override {
    return wrapped_.getPimpl()->evaluate(context);
  }

  // ___________________________________________________________________________
  std::string getCacheKey(const VariableToColumnMap& varColMap) const override {
    return wrapped_.getCacheKey(varColMap);
  }

  // ___________________________________________________________________________
  bool isDeterministic() const override { return wrapped_.isDeterministic(); }

  // ___________________________________________________________________________
  bool isResultAlwaysDefined(
      const VariableToColumnMap& varColMap) const override {
    return wrapped_.isResultAlwaysDefined(varColMap);
  }

  // ___________________________________________________________________________
  std::vector<Variable> getUnaggregatedVariables() const override {
    return wrapped_.getUnaggregatedVariables();
  }

  // ___________________________________________________________________________
  bool readsAllVisibleColumns() const override {
    return wrapped_.readsAllVisibleColumns();
  }

 private:
  // ___________________________________________________________________________
  ql::span<Ptr> childrenImpl() override { return {}; }

  // ___________________________________________________________________________
  ql::span<const Variable> getContainedVariablesNonRecursive() const override {
    return variables_;
  }
};
}  // namespace

// _____________________________________________________________________________
SparqlExpressionPimpl SparqlExpressionPimpl::makeConjunction(
    ql::span<const SparqlExpressionPimpl> expressions) {
  AD_CONTRACT_CHECK(!expressions.empty());
  if (expressions.size() == 1) {
    return expressions.front();
  }
  SparqlExpression::Ptr result =
      std::make_unique<SharedConjunct>(expressions.front());
  std::string descriptor = expressions.front().getDescriptor();
  for (const auto& expression : expressions.subspan(1)) {
    result = makeAndExpression(std::move(result),
                               std::make_unique<SharedConjunct>(expression));
    absl::StrAppend(&descriptor, " && ", expression.getDescriptor());
  }
  return {std::move(result), std::move(descriptor)};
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
