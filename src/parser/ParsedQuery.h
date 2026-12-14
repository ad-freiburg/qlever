// Copyright 2014 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de> [2014 - 2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_PARSER_PARSEDQUERY_H
#define QLEVER_SRC_PARSER_PARSEDQUERY_H

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "global/Id.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "parser/Alias.h"
#include "parser/ConstructClause.h"
#include "parser/DatasetClauses.h"
#include "parser/GraphPattern.h"
#include "parser/GraphPatternOperation.h"
#include "parser/SelectClause.h"
#include "parser/SparqlParserSettings.h"
#include "parser/UpdateClause.h"
#include "parser/data/GroupKey.h"
#include "parser/data/LimitOffsetClause.h"
#include "parser/data/OrderKey.h"
#include "parser/data/SolutionModifiers.h"
#include "parser/data/SparqlFilter.h"
#include "util/ContainersWithAllocator.h"

// Defined in `util/http/ResponseMiddleware.h`. Only forward-declared here, so
// that the parser doesn't depend on the HTTP library (Boost.Beast etc.).
struct ResponseMiddleware;

// Data container for prefixes
class SparqlPrefix {
 public:
  SparqlPrefix(std::string prefix, std::string uri)
      : _prefix(std::move(prefix)), _uri(std::move(uri)) {}

  std::string _prefix;
  std::string _uri;

  [[nodiscard]] std::string asString() const;

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(SparqlPrefix, _prefix, _uri)
};

// Forward declaration
namespace parsedQuery {
struct GraphPatternOperation;
}

// A parsed SPARQL query. To be extended.
class ParsedQuery {
 public:
  using GraphPattern = parsedQuery::GraphPattern;

  using SelectClause = parsedQuery::SelectClause;

  using ConstructClause = parsedQuery::ConstructClause;

  using UpdateClause = parsedQuery::UpdateClause;

  using DatasetClauses = parsedQuery::DatasetClauses;

  using InternalVariableGenerator = absl::FunctionRef<Variable()>;

  // ASK queries have no further context in the header, so we use an empty
  // struct
  struct AskClause : public parsedQuery::ClauseBase {
    using ClauseBase::ClauseBase;
  };

  // The containers of the query use the `allocator`.
  explicit ParsedQuery(const qlever::Allocator<Id>& allocator)
      : _rootGraphPattern{allocator},
        _havingClauses{allocator},
        _orderBy{allocator},
        _groupByVariables{allocator},
        postQueryValuesBinds_{allocator},
        internalAliasesWithoutSelectClause_{allocator},
        _clause{SelectClause{allocator}} {}

  GraphPattern _rootGraphPattern;
  qlm::vector<SparqlFilter> _havingClauses;
  qlm::vector<VariableOrderKey> _orderBy;
  IsInternalSort _isInternalSort = IsInternalSort::False;
  // If true, the `QueryPlanner` throws for a variable of the `ORDER BY` clause
  // that is not bound, instead of ignoring it (required by `RowNumberQuery`).
  bool orderByVariablesMustBeBound_ = false;
  qlm::vector<Variable> _groupByVariables;
  LimitOffsetClause _limitOffset{};
  std::string _originalString;
  // The trailing `VALUES` clause of a query with `GROUP BY`, which is joined by
  // the `QueryPlanner` after `GROUP BY` and `HAVING`. Without `GROUP BY`, it is
  // part of `_rootGraphPattern`, see `addSolutionModifiers`.
  std::optional<parsedQuery::Values> postQueryValuesClause_ = std::nullopt;
  // The aliases of a query with `GROUP BY` that use a variable of the
  // `postQueryValuesClause_` and are thus computed by the `QueryPlanner` after
  // joining it, see `moveAliasesAfterPostQueryValues`.
  qlm::vector<parsedQuery::Bind> postQueryValuesBinds_;
  // The internal aliases (e.g. from `HAVING` and `ORDER BY` with `GROUP BY`,
  // or from `moveAliasesAfterPostQueryValues`) of a query without a `SELECT`
  // clause (`CONSTRUCT` or `ASK`). For a `SELECT` query, they are stored in the
  // `SelectClause`.
  qlm::vector<Alias> internalAliasesWithoutSelectClause_;

  // Contains warnings about queries that are valid according to the SPARQL
  // standard, but are probably semantically wrong.
  std::vector<std::string> warnings_;

  using HeaderClause =
      std::variant<SelectClause, ConstructClause, UpdateClause, AskClause>;
  HeaderClause _clause;

  // The IRIs from the FROM and FROM NAMED clauses.
  DatasetClauses datasetClauses_;

  // The `EncodedIriManager` with which this query was parsed (set by
  // `SparqlParser`). The query may contain IRIs that were encoded with it
  // directly into an `Id`, so it can only be planned against an index with an
  // equal `EncodedIriManager` (see `Qlever::bindParsedQuery`).
  std::shared_ptr<const EncodedIriManager> encodedIriManager_;

  // The settings with which this query was parsed (set by `SparqlParser` and
  // `addSolutionModifiers`). The parsing already depends on them, for example
  // an unsupported function in the `syntaxTestMode_` becomes `UNDEF`.
  SparqlParserSettings parserSettings_;

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // A function to modify the HTTP response for this operation before it is
  // sent. It can be used to set up responses (status code, body, ...) that
  // depend on the operation result. A `nullptr` means no middleware.
  //
  // NOTE: This is a pointer (and not an `std::optional`), so that the parser
  // doesn't depend on the HTTP library, see the forward declaration above.
  std::shared_ptr<const ResponseMiddleware> responseMiddleware_;
#endif

  [[nodiscard]] bool hasSelectClause() const {
    return std::holds_alternative<SelectClause>(_clause);
  }

  [[nodiscard]] bool hasConstructClause() const {
    return std::holds_alternative<ConstructClause>(_clause);
  }

  [[nodiscard]] bool hasUpdateClause() const {
    return std::holds_alternative<UpdateClause>(_clause);
  }

  bool hasAskClause() const {
    return std::holds_alternative<AskClause>(_clause);
  }

  [[nodiscard]] decltype(auto) selectClause() const {
    return std::get<SelectClause>(_clause);
  }

  [[nodiscard]] decltype(auto) constructClause() const {
    return std::get<ConstructClause>(_clause);
  }

  [[nodiscard]] decltype(auto) updateClause() const {
    return std::get<UpdateClause>(_clause);
  }

  [[nodiscard]] decltype(auto) selectClause() {
    return std::get<SelectClause>(_clause);
  }

  [[nodiscard]] decltype(auto) constructClause() {
    return std::get<ConstructClause>(_clause);
  }

  [[nodiscard]] decltype(auto) updateClause() {
    return std::get<UpdateClause>(_clause);
  }

  // Add a variable, that was found in the query body.
  void registerVariableVisibleInQueryBody(const Variable& variable);

  // Add variables, that were found in the query body.
  void registerVariablesVisibleInQueryBody(ql::span<const Variable> variables);

  // Return all the warnings that have been added via `addWarning()` or
  // `addUnboundVariableWarningOrThrow`.
  const std::vector<std::string>& warnings() const { return warnings_; }

  // Add a warning to the query. The warning becomes part of the return value of
  // the `warnings()` function above.
  void addWarning(std::string warning) {
    warnings_.push_back(std::move(warning));
  }

  // If unbound variables that are used in a query are supposed to throw because
  // `parserSettings_.throwOnUnboundVariables_` is set, then throw. Else add a
  // warning. Only use this for warnings about unbound variables.
  void addUnboundVariableWarningOrThrow(std::string warning);

  // Returns all variables that are visible in the Query Body.
  const qlm::vector<Variable>& getVisibleVariables() const;

  auto& children() { return _rootGraphPattern._graphPatterns; }
  [[nodiscard]] const auto& children() const {
    return _rootGraphPattern._graphPatterns;
  }

 private:
  // Add a BIND clause to the body of the query. The second argument determines
  // whether the `targetVariable` will be part of the visible variables that are
  // selected by `SELECT *`. For an example usage see `addInternalBind` and
  // `addSolutionModifiers`.
  void addBind(sparqlExpression::SparqlExpressionPimpl expression,
               Variable targetVariable, bool targetIsVisible);

  // Generates an internal BIND that binds the given expression. The BIND is
  // added to the query as a child. The variable that the expression is bound to
  // is returned. Return the `Variable` generated by calling
  // `internalVariableGenerator`.
  Variable addInternalBind(sparqlExpression::SparqlExpressionPimpl expression,
                           InternalVariableGenerator internalVariableGenerator);

  // Add an internal AS clause to the SELECT clause that computes the given
  // expression. This is needed by the `addSolutionModifiers` function to
  // implement aggregating expressions in the ORDER BY and HAVING clauses of
  // queries with a GROUP BY. Return the `Variable` generated by calling
  // `internalVariableGenerator`.
  Variable addInternalAlias(
      sparqlExpression::SparqlExpressionPimpl expression,
      InternalVariableGenerator internalVariableGenerator);

  // Add `alias` as an internal alias, either to the `SelectClause` or (for
  // queries without one) to `internalAliasesWithoutSelectClause_`.
  void addInternalAlias(Alias alias);

  // Remove all aliases and return them. With a `SELECT` clause, the
  // (non-internal) targets stay selected (see
  // `SelectClause::deleteAliasesButKeepVariables`), otherwise
  // `internalAliasesWithoutSelectClause_` is cleared.
  qlm::vector<Alias> takeAliases();

  // If the `variable` is neither visible in the query body nor contained in the
  // `additionalVisibleVariables`, add a warning or throw an exception (see
  // `addUnboundVariableWarningOrThrow`) that uses the `locationDescription`
  // inside the message.
  void checkVariableIsVisible(
      const Variable& variable, const std::string& locationDescription,
      const ad_utility::HashSet<Variable>& additionalVisibleVariables = {},
      std::string_view otherPossibleLocationDescription = "");

  // Similar to `checkVariableIsVisible` above, but performs the check for each
  // of the variables that are used inside the `expression`.
  void checkUsedVariablesAreVisible(
      const sparqlExpression::SparqlExpressionPimpl& expression,
      const std::string& locationDescription,
      const ad_utility::HashSet<Variable>& additionalVisibleVariables = {},
      std::string_view otherPossibleLocationDescription = "");

  // Add the `groupKeys` (either variables or expressions) to the query and
  // check whether all the variables are visible inside the query body. Uses
  // `internalVariableGenerator` to generate distinct internal variables as
  // required.
  void addGroupByClause(qlm::vector<GroupKey> groupKeys,
                        InternalVariableGenerator internalVariableGenerator);

  // Add the `havingClause` to the query. With an explicit or implicit
  // `GROUP BY` (`isGroupBy`), each expression becomes an internal alias (using
  // `internalVariableGenerator`). Without, see `addHavingClauseWithoutGroupBy`.
  // Variables that are not visible yield a warning (or an exception, see
  // `addUnboundVariableWarningOrThrow`). `postQueryValues` is only used for the
  // warnings.
  void addHavingClause(
      qlm::vector<SparqlFilter> havingClause, bool isGroupBy,
      InternalVariableGenerator internalVariableGenerator,
      const std::optional<parsedQuery::Values>& postQueryValues);

  // Helper for `addHavingClause` without (explicit or implicit) `GROUP BY`:
  // each `HAVING` becomes a `FILTER` on the `WHERE` clause, with a warning to
  // use `FILTER` instead. The `SELECT` aliases and the variables of the
  // `postQueryValues` are bound only after `HAVING`, so the warning for an
  // unbound variable explains this.
  void addHavingClauseWithoutGroupBy(
      qlm::vector<SparqlFilter> havingClauses,
      const std::optional<parsedQuery::Values>& postQueryValues);

  // Add the `orderClause` to the query. Throw an exception if the `orderClause`
  // is not valid. This might happen if it uses variables that are not visible
  // or (in case of a GROUP BY) not grouped or aggregated. Uses
  // `internalVariableGenerator` to generate distinct internal variables as
  // required.
  void addOrderByClause(OrderClause orderClause, bool isGroupBy,
                        std::string_view noteForImplicitGroupBy,
                        InternalVariableGenerator internalVariableGenerator);

  // For a query with `GROUP BY` and `postQueryValuesClause_`: Move the aliases
  // that use a variable of the `VALUES` clause (outside of an aggregate, also
  // indirectly via a previous alias) to `postQueryValuesBinds_`. Their
  // aggregates are replaced by new internal aliases, which are still computed
  // by the `GroupBy`. For example, `(COUNT(?x) + ?v AS ?y)` becomes the alias
  // `(COUNT(?x) AS ?internal)` and the bind `(?internal + ?v AS ?y)`.
  void moveAliasesAfterPostQueryValues(
      InternalVariableGenerator internalVariableGenerator);

 public:
  // Add the `modifiers` (like `GROUP BY`, `HAVING`, `ORDER BY`) to the query.
  // Throw an `InvalidQueryException` if the modifiers are invalid. This might
  // happen if one of the modifiers uses a variable that is either not visible
  // in the query before it is used, or if it uses a variable that is not
  // properly grouped or aggregated in the presence of a `GROUP BY` clause.
  // `internalVariableGenerator` has to generate distinct internal variables so
  // they can be used by operations that might be added as a consequence of this
  // function. `postQueryValues` is the trailing `VALUES` clause of the query
  // (if any), which is in scope for `ORDER BY` and the `SELECT` clause. The
  // `settings` are stored in `parserSettings_` and decide whether an unbound
  // variable is an error or a warning.
  void addSolutionModifiers(SolutionModifiers modifiers,
                            InternalVariableGenerator internalVariableGenerator,
                            std::optional<parsedQuery::Values> postQueryValues,
                            const SparqlParserSettings& settings);

  // Return all the aliases of the query, including the internal ones. For a
  // query without a `SELECT` clause, these are only internal aliases.
  [[nodiscard]] ql::span<const Alias> getAliases() const;

  // Update the export limit based on the `send` parameter (historical name).
  // The limit controls the maximum number of bindings exported by
  // `ExportQueryExecutionTrees`. Do nothing if `sendLimit` is `std::nullopt`.
  void updateExportLimit(std::optional<uint64_t> sendLimit);

  // Return true if this query performs a GROUP BY, either explicitly (a
  // `GROUP BY` clause is present) or implicitly (no `GROUP BY` clause, but an
  // aggregate in the `SELECT`, `HAVING`, or `ORDER BY` clause, all of which
  // become aliases).
  [[nodiscard]] bool isAggregatingQuery() const;

  // Return false if two evaluations of this query may differ (e.g. `RAND()`).
  // Like `Operation::isDeterministic()`, but available before planning.
  [[nodiscard]] bool isDeterministic() const;

  // Replace all the expressions of this query (including the ones of its
  // subqueries and of the arguments of its `EXISTS` expressions) by their
  // clones for the `context`, see `SparqlExpression::clone` and
  // `SparqlExpressionPimpl::cloneFor`. Expressions that are already cloned for
  // the `context` are not cloned again. This is done by the `QueryPlanner`
  // before planning a query, so that the planned query doesn't share mutable
  // state with other copies of this query, and so that its expressions belong
  // to the index of the `context`.
  void cloneExpressionsFor(sparqlExpression::ExpressionCloneContext& context);
};

#endif  // QLEVER_SRC_PARSER_PARSEDQUERY_H
