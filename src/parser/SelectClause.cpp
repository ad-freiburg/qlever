// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author:
//   2022-     Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de)

#include "parser/SelectClause.h"

#include "util/Algorithm.h"
#include "util/OverloadCallOperator.h"

using namespace parsedQuery;

// ____________________________________________________________________
// TODO<joka921, qup42> use a better mechanism to remove duplicates in the
//  visible variables while still keeping the order.
void ClauseBase::addVisibleVariable(const Variable& variable) {
  if (!ad_utility::contains(visibleVariables_, variable)) {
    visibleVariables_.emplace_back(variable);
  }
}

const qlm::vector<Variable>& ClauseBase::getVisibleVariables() const {
  return visibleVariables_;
}

// ____________________________________________________________________
[[nodiscard]] bool SelectClause::isAsterisk() const {
  return std::holds_alternative<Asterisk>(varsAndAliasesOrAsterisk_);
}

// ____________________________________________________________________
void SelectClause::setAsterisk() { varsAndAliasesOrAsterisk_ = Asterisk{}; }

// ____________________________________________________________________
void SelectClause::setSelected(qlm::vector<VarOrAlias> varsOrAliases) {
  varsAndAliasesOrAsterisk_ = VarsAndAliases{visibleVariables_.get_allocator()};
  for (auto& el : varsOrAliases) {
    // The second argument means that the variables are not internal.
    addAlias(std::move(el), false);
  }
}

// ____________________________________________________________________________
void SelectClause::addAlias(parsedQuery::SelectClause::VarOrAlias varOrAlias,
                            bool isInternal) {
  AD_CORRECTNESS_CHECK(!isAsterisk());
  auto& v = std::get<VarsAndAliases>(varsAndAliasesOrAsterisk_);
  auto processVariable = [&v, isInternal](Variable var) {
    AD_CONTRACT_CHECK(!isInternal);
    v.vars_.push_back(std::move(var));
  };
  auto processAlias = [&v, isInternal](Alias alias) {
    if (!isInternal) {
      v.vars_.emplace_back(alias._target);
    }
    v.aliases_.push_back(std::move(alias));
  };
  std::visit(ad_utility::OverloadCallOperator{processVariable, processAlias},
             std::move(varOrAlias));
}

// ____________________________________________________________________
void SelectClause::setSelected(qlm::vector<Variable> variables) {
  qlm::vector<VarOrAlias> v(ql::make_move_iterator(variables.begin()),
                            ql::make_move_iterator(variables.end()),
                            variables.get_allocator());
  setSelected(std::move(v));
}

// ____________________________________________________________________________
[[nodiscard]] const qlm::vector<Variable>& SelectClause::getSelectedVariables()
    const {
  return isAsterisk()
             ? visibleVariables_
             : std::get<VarsAndAliases>(varsAndAliasesOrAsterisk_).vars_;
}

// ____________________________________________________________________________
[[nodiscard]] std::vector<std::string>
SelectClause::getSelectedVariablesAsStrings() const {
  return getSelectedVariables() |
         ql::views::transform([](const Variable& var) { return var.name(); }) |
         ::ranges::to_vector;
}

// ____________________________________________________________________
void SelectClause::cloneExpressionsFor(
    sparqlExpression::ExpressionCloneContext& context) {
  if (isAsterisk()) {
    return;
  }
  for (auto& alias :
       std::get<VarsAndAliases>(varsAndAliasesOrAsterisk_).aliases_) {
    alias._expression.cloneFor(context);
  }
}

// ____________________________________________________________________________
[[nodiscard]] ql::span<const Alias> SelectClause::getAliases() const {
  // Aliases are always manually specified
  if (isAsterisk()) {
    return {};
  } else {
    return std::get<VarsAndAliases>(varsAndAliasesOrAsterisk_).aliases_;
  }
}

qlm::vector<Alias> SelectClause::deleteAliasesButKeepVariables() {
  if (isAsterisk()) {
    return qlm::vector<Alias>{visibleVariables_.get_allocator()};
  }
  auto& varsAndAliases = std::get<VarsAndAliases>(varsAndAliasesOrAsterisk_);
  // The variables that the aliases are bound to have previously been stored
  // separately in `varsAndAliases.vars_`, so we can simply delete the aliases.
  return std::exchange(
      varsAndAliases.aliases_,
      qlm::vector<Alias>{varsAndAliases.aliases_.get_allocator()});
}
