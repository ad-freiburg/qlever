//  Copyright 2020, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/operation/Bind.h"

#include <absl/strings/str_cat.h>

#include "engine/QueryExecutionTree.h"
#include "engine/operation/ColumnStrippingHelpers.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "util/ChunkedForLoop.h"
#include "util/Exception.h"
#include "util/views/ChunkedIotaView.h"

// _____________________________________________________________________________
Bind::Bind(QueryExecutionContext* qec,
           std::shared_ptr<QueryExecutionTree> subtree, parsedQuery::Bind b)
    : Operation(qec), _subtree(std::move(subtree)), _bind(std::move(b)) {
  _subtree = ExistsJoin::addExistsJoinsToSubtree(
      _bind._expression, std::move(_subtree), getExecutionContext(),
      cancellationHandle());
}

// BIND adds exactly one new column
size_t Bind::getResultWidth() const { return _subtree->getResultWidth() + 1; }

// BIND doesn't change the number of result rows
uint64_t Bind::getSizeEstimateBeforeLimit() {
  return _subtree->getSizeEstimate();
}

// BIND has cost linear in the size of the input. Note that BIND operations are
// currently always executed at their position in the SPARQL query, so that this
// cost estimate has no effect on query optimization (there is only one
// alternative).
size_t Bind::getCostEstimate() {
  return _subtree->getCostEstimate() + _subtree->getSizeEstimate();
}

// We delegate the limit to the child operation, so we always handle it.
LimitOffsetHandling Bind::handlesLimitOffset() const {
  return LimitOffsetHandling::FULL;
}

// _____________________________________________________________________________
void Bind::onLimitOffsetChanged(const LimitOffsetClause& limitOffset,
                                bool childrenAreExclusivelyOwned) {
  applyLimitOffsetToChild(_subtree, limitOffset, childrenAreExclusivelyOwned);
}

float Bind::getMultiplicity(size_t col) {
  // this is the newly added column
  if (col == getResultWidth() - 1) {
    // TODO<joka921> get a better multiplicity estimate for BINDs which are
    // variable renames or constants.
    return 1;
  }

  // one of the columns that was only copied from the input.
  return _subtree->getMultiplicity(col);
}

// _____________________________________________________________________________
std::string Bind::getDescriptor() const { return _bind.getDescriptor(); }

// _____________________________________________________________________________
[[nodiscard]] qlm::vector<ColumnIndex> Bind::resultSortedOn() const {
  // We always append the result column of the BIND at the end and this column
  // is not sorted, so the sequence of indices of the sorted columns do not
  // change.
  return _subtree->resultSortedOn();
}

// _____________________________________________________________________________
bool Bind::knownEmptyResult() { return _subtree->knownEmptyResult(); }

// _____________________________________________________________________________
qlm::string Bind::getCacheKeyImpl() const {
  return qlm::StrCat(
      allocator(), "BIND ",
      _bind._expression.getCacheKey(_subtree->getVariableColumns()), "\n",
      _subtree->getCacheKey());
}

// _____________________________________________________________________________
VariableToColumnMap Bind::computeVariableToColumnMap() const {
  auto res = _subtree->getVariableColumns();
  // The new variable is always appended at the end.
  auto columnIndex = getResultWidth() - 1;
  // Determine whether the added column might contain UNDEF values.
  using enum ColumnIndexAndTypeInfo::UndefStatus;
  auto statusOfNewColumn = _bind._expression.isResultAlwaysDefined(res)
                               ? AlwaysDefined
                               : PossiblyUndefined;

  auto [it, wasNew] =
      res.insert({_bind._target, {columnIndex, statusOfNewColumn}});
  AD_CORRECTNESS_CHECK(wasNew);
  return res;
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> Bind::getChildrenImpl() const {
  return {{_subtree.get()}, allocator()};
}

// _____________________________________________________________________________
IdTable Bind::cloneSubView(const IdTableView<0>& idTable,
                           const std::pair<size_t, size_t>& subrange) {
  IdTable result(idTable.numColumns(), idTable.getAllocator());
  result.resize(subrange.second - subrange.first);
  ql::ranges::copy(idTable.begin() + subrange.first,
                   idTable.begin() + subrange.second, result.begin());
  return result;
}

// _____________________________________________________________________________
Result Bind::computeResult(bool requestLaziness) {
  AD_LOG_DEBUG << "Get input to BIND operation..." << std::endl;
  std::shared_ptr<const Result> subRes = _subtree->getResult(requestLaziness);
  AD_LOG_DEBUG << "Got input to Bind operation." << std::endl;

  auto applyBind = [this](IdTable idTable, LocalVocab* localVocab) {
    return computeExpressionBind(localVocab, std::move(idTable),
                                 _bind._expression.getPimpl());
  };

  if (subRes->isFullyMaterialized()) {
    if (requestLaziness && subRes->idTableView().size() > CHUNK_SIZE) {
      auto chunks = ad_utility::chunkedIotaView(
          size_t{0}, subRes->idTableView().size(), CHUNK_SIZE);
      auto f = [applyBind = std::move(applyBind),
                subRes = std::move(subRes)](const auto& chunk) {
        // Make a deep copy of the local vocab from `subRes` and then add to it
        // (in case BIND adds a new word or words).
        LocalVocab outVocab = subRes->getCopyOfLocalVocab();
        auto [start, end] = chunk;
        IdTable idTable = applyBind(
            Bind::cloneSubView(subRes->idTableView(), {start, end}), &outVocab);

        return Result::IdTableVocabPair{std::move(idTable),
                                        std::move(outVocab)};
      };
      return {Result::LazyResult(ad_utility::CachingTransformInputRange(
                  std::move(chunks), std::move(f))),
              resultSortedOn()};
    }
    // Make a copy of the local vocab from`subRes`and then add to it (in case
    // BIND adds new words). Note: The copy of the local vocab is shallow
    // via`shared_ptr`s, so the following is also efficient if the BIND adds no
    // new words.
    LocalVocab localVocab = subRes->getCopyOfLocalVocab();
    IdTable result =
        applyBind(subRes->cloneIdTable(cancellationChecker()), &localVocab);
    AD_LOG_DEBUG << "BIND result computation done." << std::endl;
    return {std::move(result), resultSortedOn(), std::move(localVocab)};
  }

  return {
      Result::LazyResult(ad_utility::CachingTransformInputRange(
          subRes->idTables(),
          [applyBind = std::move(applyBind)](auto& idTableAndVocab) mutable {
            // The `LocalVocab` disallows inserts if it doesn't own its
            // `primaryWordSet` exclusively. We clone the local vocab to enforce
            // this invariant in all cases
            LocalVocab localVocab = idTableAndVocab.localVocab_.clone();
            IdTable resultTable =
                applyBind(std::move(idTableAndVocab.idTable_), &localVocab);
            return Result::IdTableVocabPair(std::move(resultTable),
                                            std::move(localVocab));
          })),
      resultSortedOn()};
}

// _____________________________________________________________________________
IdTable Bind::computeExpressionBind(
    LocalVocab* localVocab, IdTable idTable,
    const sparqlExpression::SparqlExpression* expression) const {
  sparqlExpression::EvaluationContext evaluationContext(
      *getExecutionContext(), _subtree->getVariableColumns(),
      idTable.asStaticView<0>(), getExecutionContext()->getAllocator(),
      *localVocab, cancellationHandle());

  sparqlExpression::ExpressionResult expressionResult =
      expression->evaluate(&evaluationContext);

  idTable.addEmptyColumn();
  auto outputColumn = idTable.getColumn(idTable.numColumns() - 1);

  auto visitor = CPP_template_lambda_mut(&)(typename T)(T && singleResult)(
      requires sparqlExpression::SingleExpressionResult<T>) {
    constexpr static bool isVariable = std::is_same_v<T, ::Variable>;
    constexpr static bool isStrongId = std::is_same_v<T, Id>;

    if constexpr (isVariable) {
      auto columnIndex =
          getInternallyVisibleVariableColumns().at(singleResult).columnIndex_;
      auto inputColumn = idTable.getColumn(columnIndex);
      AD_CORRECTNESS_CHECK(inputColumn.size() == outputColumn.size());
      ad_utility::chunkedCopy(inputColumn, outputColumn.begin(), CHUNK_SIZE,
                              cancellationChecker());
    } else if constexpr (isStrongId) {
      ad_utility::chunkedFill(outputColumn, singleResult, CHUNK_SIZE,
                              cancellationChecker());
    } else {
      constexpr bool isConstant = sparqlExpression::isConstantResult<T>;

      auto resultGenerator = sparqlExpression::detail::makeGenerator(
          AD_FWD(singleResult), outputColumn.size(), &evaluationContext);

      if constexpr (isConstant) {
        auto it = resultGenerator.begin();
        if (it != resultGenerator.end()) {
          Id constantId =
              sparqlExpression::detail::constantExpressionResultToId(
                  std::move(*it), *localVocab);
          checkCancellation();
          ad_utility::chunkedFill(outputColumn, constantId, CHUNK_SIZE,
                                  cancellationChecker());
        }
      } else {
        size_t i = 0;
        // We deliberately move the values from the generator.
        for (auto& resultValue : resultGenerator) {
          outputColumn[i] =
              sparqlExpression::detail::constantExpressionResultToId(
                  std::move(resultValue), *localVocab);
          i++;
          checkCancellation();
        }
      }
    }
  };

  std::visit(visitor, std::move(expressionResult));

  return idTable;
}

// _____________________________________________________________________________
bool Bind::isDeterministicImpl() const {
  return _bind._expression.isDeterministic();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Bind::cloneImpl() const {
  return cloneWithNewChildren({{_subtree->clone()}, allocator()});
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Bind::cloneWithNewChildren(
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const {
  return std::make_unique<Bind>(_executionContext, std::move(children.at(0)),
                                _bind);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>> Bind::makeTreeWithBindColumn(
    const parsedQuery::Bind& bind) const {
  // This `BIND`'s expression sees the target as unbound, but after the push
  // down it wouldn't.
  if (_bind._expression.isVariableContained(bind._target)) {
    return std::nullopt;
  }
  return pushDownBindToAnyChild(bind, {{_subtree}, allocator()});
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
Bind::makeTreeWithStrippedColumns(
    const std::set<Variable>& requestedVariables) const {
  using AddVarsResult =
      columnStrippingHelpers::VarsRequiredFromSubtree::AddVarsResult;
  // The subtree has to provide the requested variables and the variables that
  // are required by `Bind` to build its target.
  columnStrippingHelpers::VarsRequiredFromSubtree varsRequiredFromSubtree(
      &requestedVariables);
  bool bindTargetRequested =
      ad_utility::contains(requestedVariables, _bind._target);
  if (bindTargetRequested) {
    auto addVarsResult =
        varsRequiredFromSubtree.addVarsFromExpression(_bind._expression);
    AD_CORRECTNESS_CHECK(
        addVarsResult == AddVarsResult::Success,
        "Aggregate functions are not allowed in a `Bind` clause");
  }

  // Strip the subtree. The `Bind` itself is only kept if the parent requests
  // its target.
  auto subtree = varsRequiredFromSubtree.stripSubtree(_subtree);
  if (!bindTargetRequested) {
    return subtree;
  }

  // The new `Bind` also exports evaluated variables that the parent did
  // not request, the helper adds a `StripColumns` operation for them.
  return columnStrippingHelpers::makeTreeWithOptionalStripOperation<Bind>(
      getExecutionContext(), requestedVariables, std::move(subtree), _bind);
}

// _____________________________________________________________________________
bool Bind::columnContainsOnlyActiveGraphs(const Variable& variable) const {
  AD_CONTRACT_CHECK(getExternallyVisibleVariableColumns().contains(variable));
  if (variable != _bind._target) {
    return Operation::columnContainsOnlyActiveGraphs(variable);
  }
  auto renamedVariable = _bind._expression.getVariableOrNullopt();
  return renamedVariable.has_value() &&
         _subtree->getVariableColumnOrNullopt(renamedVariable.value())
             .has_value() &&
         _subtree->getRootOperation()->columnContainsOnlyActiveGraphs(
             renamedVariable.value());
}
