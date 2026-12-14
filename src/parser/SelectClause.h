// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author:
//   2022-     Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_PARSER_SELECTCLAUSE_H
#define QLEVER_SRC_PARSER_SELECTCLAUSE_H

#include <variant>
#include <vector>

#include "backports/span.h"
#include "global/Id.h"
#include "parser/Alias.h"
#include "rdfTypes/Variable.h"
#include "util/ContainersWithAllocator.h"

namespace parsedQuery {

/// Base class for common functionality of `SelectClause` and `ConstructClause`.
struct ClauseBase {
  // The variables that are visible in the query body. Will be used in the case
  // of `SELECT *` and to check invariants of the `ParsedQuery`.
  qlm::vector<Variable> visibleVariables_;

  explicit ClauseBase(const qlever::Allocator<Id>& allocator)
      : visibleVariables_{allocator} {}

  // Add a variable that is visible in the query body.
  void addVisibleVariable(const Variable& variable);

  // Get all the variables that are visible in the query body.
  const qlm::vector<Variable>& getVisibleVariables() const;
};

/// The `SELECT` clause of a  SPARQL query. It contains the selected variables
/// and aliases. If all variables are selected via `SELECT *` then this class
/// also stores the variables to which the `*` will expand.
struct SelectClause : ClauseBase {
  bool reduced_ = false;
  bool distinct_ = false;

 private:
  struct VarsAndAliases {
    qlm::vector<Variable> vars_;
    qlm::vector<Alias> aliases_;

    explicit VarsAndAliases(const qlever::Allocator<Id>& allocator)
        : vars_{allocator}, aliases_{allocator} {}
  };

  // An empty struct to identify the `SELECT *` case
  struct Asterisk {};

  // The `char` means `SELECT *`.
  std::variant<VarsAndAliases, Asterisk> varsAndAliasesOrAsterisk_;

 public:
  // A `SELECT` clause that has no variables or aliases yet.
  explicit SelectClause(const qlever::Allocator<Id>& allocator)
      : ClauseBase{allocator},
        varsAndAliasesOrAsterisk_{VarsAndAliases{allocator}} {}

  /// If true, then this `SelectClause` represents `SELECT *`. If false,
  /// variables and aliases were manually selected.
  [[nodiscard]] bool isAsterisk() const;

  // Set the selector to '*', which means that all variables for which
  // `addVisibleVariable()` is called are implicitly selected.
  void setAsterisk();

  // Set the (manually) selected variables and aliases. All variables
  // and aliases have to be specified at once via a single call to
  // `setSelected`.
  using VarOrAlias = std::variant<Variable, Alias>;
  void setSelected(qlm::vector<VarOrAlias> varsOrAliases);
  void addAlias(VarOrAlias varOrAlias, bool isInternal);

  // Overload of `setSelected` (see above) for the simple case, where only
  // variables and no aliases are selected.
  void setSelected(qlm::vector<Variable> variables);

  /// Get all the selected variables. This includes the variables to which
  /// aliases are bound. For example for `SELECT ?x (?a + ?b AS ?c)`,
  /// `getSelectedVariables` will return `{?x, ?c}`. If `isAsterisk()` is true
  /// (`SELECT *`), then all the variables for which `addVisibleVariable()`
  /// was called, will be returned.
  [[nodiscard]] const qlm::vector<Variable>& getSelectedVariables() const;

  /// Same as `getSelectedVariables`, but the variables will be returned as
  /// `std::string`.
  [[nodiscard]] std::vector<std::string> getSelectedVariablesAsStrings() const;

  /// Get all the aliases (not the simple variables) that were selected. For
  /// example for `SELECT ?x (?a + ?b AS ?c)`,
  /// `{(?a + ?b AS ?c)}` will be returned.
  [[nodiscard]] ql::span<const Alias> getAliases() const;

  /// Delete all the aliases and return them, but keep the variables that they
  /// are bound to as selected. This is used for queries without `GROUP BY`,
  /// where all aliases become ordinary `BIND` clauses, and for queries with
  /// `GROUP BY` and a trailing `VALUES` clause, where some of them do (see
  /// `ParsedQuery::moveAliasesAfterPostQueryValues`).
  qlm::vector<Alias> deleteAliasesButKeepVariables();

  // Clone the expressions of the aliases for the `context`, see
  // `ParsedQuery::cloneExpressionsFor`.
  void cloneExpressionsFor(sparqlExpression::ExpressionCloneContext& context);
};
}  // namespace parsedQuery

#endif  // QLEVER_SRC_PARSER_SELECTCLAUSE_H
