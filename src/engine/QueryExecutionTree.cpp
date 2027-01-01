// Copyright 2015 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de> [2015 - 2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de> [2017 - 2024]
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/QueryExecutionTree.h"

#include <absl/cleanup/cleanup.h>

#include <array>
#include <memory>
#include <string>
#include <vector>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "engine/MaterializedViews.h"
#include "engine/filterFacts/Canonicalizer.h"
#include "engine/operation/ColumnStrippingHelpers.h"
#include "engine/operation/Distinct.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Sort.h"
#include "engine/operation/StripColumns.h"
#include "global/RuntimeParameters.h"
#include "util/Algorithm.h"

using std::string;

using parsedQuery::SelectClause;

// _____________________________________________________________________________
QueryExecutionTree::QueryExecutionTree(QueryExecutionContext* const qec,
                                       std::shared_ptr<Operation> operation)
    : qec_{qec}, rootOperation_{std::move(operation)} {
  // A `QueryExecutionTree` always needs a `QueryExecutionContext`, if only to
  // obtain the memory limited allocator of the query.
  AD_CONTRACT_CHECK(qec_ != nullptr);
  AD_CONTRACT_CHECK(rootOperation_ != nullptr);
  resultWidth_ = rootOperation_->getResultWidth();
  updateCacheKeys();
  if (!readFromCache()) {
    readFromMaterializedView();
  }
}

// _____________________________________________________________________________
const qlm::string& QueryExecutionTree::getCacheKey() const {
  return isComputingCacheKeyWithoutKeptBlocks() ? getCacheKeyWithoutKeptBlocks()
                                                : cacheKey_.value();
}

// _____________________________________________________________________________
const qlm::string& QueryExecutionTree::getCacheKeyWithoutKeptBlocks() const {
  return cacheKeyWithoutKeptBlocks_.has_value()
             ? cacheKeyWithoutKeptBlocks_.value()
             : cacheKey_.value();
}

// See `isComputingCacheKeyWithoutKeptBlocks`.
static thread_local bool computingCacheKeyWithoutKeptBlocks = false;

// _____________________________________________________________________________
bool QueryExecutionTree::isComputingCacheKeyWithoutKeptBlocks() {
  return computingCacheKeyWithoutKeptBlocks;
}

// _____________________________________________________________________________
void QueryExecutionTree::updateCacheKeys() {
  AD_CORRECTNESS_CHECK(!computingCacheKeyWithoutKeptBlocks);
  cacheKey_ = rootOperation_->getCacheKey();
  cacheKeyWithoutKeptBlocks_.reset();

  // The two keys can only differ if the root is an index scan or if they
  // differ for a child. For all other trees, the key is computed only once.
  auto children = std::as_const(*rootOperation_).getChildren();
  bool keysCanDiffer =
      dynamic_cast<const IndexScan*>(rootOperation_.get()) != nullptr ||
      ql::ranges::any_of(children, [](const QueryExecutionTree* child) {
        return child->cacheKeyWithoutKeptBlocks_.has_value();
      });
  if (!keysCanDiffer) {
    return;
  }
  computingCacheKeyWithoutKeptBlocks = true;
  absl::Cleanup reset{[] { computingCacheKeyWithoutKeptBlocks = false; }};
  auto key = rootOperation_->getCacheKey();
  if (key != cacheKey_.value()) {
    cacheKeyWithoutKeptBlocks_ = std::move(key);
  }
}

// _____________________________________________________________________________
size_t QueryExecutionTree::getVariableColumn(const Variable& variable) const {
  auto optIdx = getVariableColumnOrNullopt(variable);
  if (!optIdx.has_value()) {
    AD_THROW("Variable could not be mapped to result column. Var: " +
             variable.name());
  }
  return optIdx.value();
}
// _____________________________________________________________________________
std::optional<size_t> QueryExecutionTree::getVariableColumnOrNullopt(
    const Variable& variable) const {
  const auto& varCols = getVariableColumns();
  if (!varCols.contains(variable)) {
    return std::nullopt;
  }
  return varCols.at(variable).columnIndex_;
}

// ___________________________________________________________________________
QueryExecutionTree::ColumnIndicesAndTypes
QueryExecutionTree::selectedVariablesToColumnIndices(
    const SelectClause& selectClause, bool includeQuestionMark) const {
  ColumnIndicesAndTypes exportColumns;

  auto variables = selectClause.getSelectedVariables();
  for (const auto& var : variables) {
    std::string varString = var.name();
    if (getVariableColumns().contains(var)) {
      auto columnIndex = getVariableColumns().at(var).columnIndex_;
      // Remove the question mark from the variable name if requested.
      if (!includeQuestionMark) {
        AD_CORRECTNESS_CHECK(ql::starts_with(varString, '?'));
        varString = varString.substr(1);
      }
      exportColumns.push_back(
          VariableAndColumnIndex{std::move(varString), columnIndex});
    } else {
      exportColumns.emplace_back(std::nullopt);
      AD_LOG_WARN << "The variable \"" << varString
                  << "\" was found in the original query, but not in the "
                     "execution tree. This is likely a bug"
                  << std::endl;
    }
  }
  return exportColumns;
}

// _____________________________________________________________________________
size_t QueryExecutionTree::getCostEstimate() {
  // If the result is cached and `zero-cost-estimate-for-cached-subtrees` is set
  // to `true`, we set the cost estimate to zero.
  if (cachedResult_ &&
      getRuntimeParameter<
          &RuntimeParameters::zeroCostEstimateForCachedSubtree_>()) {
    return 0;
  }

  // Otherwise, we return the cost estimate of the root operation. For index
  // scans, we assume one unit of work per result row.
  if (getRootOperation()->isIndexScanWithNumVariables(1)) {
    return getSizeEstimate();
  } else {
    return rootOperation_->getCostEstimate();
  }
}

// _____________________________________________________________________________
size_t QueryExecutionTree::getSizeEstimate() {
  if (!sizeEstimate_.has_value()) {
    // Note: Previously we used the exact size instead of the estimate for
    // results that were already in the cache. This however often lead to poor
    // planning, because the query planner compared exact sizes with estimates,
    // which lead to worse plans than just conistently choosing the estimate.
    sizeEstimate_ = rootOperation_->getSizeEstimate();
  }
  return sizeEstimate_.value();
}

//_____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
QueryExecutionTree::getUpdatedQueryExecutionTreeWithPrefilterApplied(
    std::vector<Operation::PrefilterVariablePair> prefilterPairs) const {
  VariableToColumnMap varToColMap = getVariableColumns();

  // Note: Variables that have been stripped are still semantically part of the
  // query, and thus can be prefiltered.
  ql::erase_if(prefilterPairs, [&varToColMap, this](const auto& pair) {
    return !varToColMap.contains(pair.second) &&
           !strippedVariables_.contains(pair.second);
  });

  if (prefilterPairs.empty()) {
    return std::nullopt;
  }
  auto result =
      rootOperation_->getUpdatedQueryExecutionTreeWithPrefilterApplied(
          prefilterPairs);
  if (result.has_value()) {
    AD_CORRECTNESS_CHECK(result.value() != nullptr);
    // The prefiltered tree has a new root operation, on which the variables
    // that are hidden in this tree would be visible again.
    rootOperation_->keepHiddenVariablesHidden(
        *result.value()->getRootOperation());
    AD_CORRECTNESS_CHECK(result.value()->getVariableColumns() ==
                         getVariableColumns());
  }
  return result;
}

//_____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
QueryExecutionTree::getUpdatedQueryExecutionTreeWithFilterFactsApplied(
    std::vector<filterFacts::Conjunct> conjuncts) const {
  // A LIMIT or OFFSET of a subquery is stored on its last operation. Leaving
  // out rows below it would change which rows it keeps, and a new root would
  // lose it. So the facts are not passed.
  if (!rootOperation_->getLimitOffset().isUnconstrained()) {
    return std::nullopt;
  }
  VariableToColumnMap varToColMap = getVariableColumns();
  // A conjunct with a variable that is hidden in this tree talks about a
  // different variable of the same name, so it is not passed. As for the
  // prefilters, stripped variables are still part of the query.
  ql::erase_if(conjuncts, [&varToColMap, this](const auto& conjunct) {
    return ql::ranges::any_of(conjunct.expression_.containedVariables(),
                              [&varToColMap, this](const Variable* variable) {
                                return !varToColMap.contains(*variable) &&
                                       !strippedVariables_.contains(*variable);
                              });
  });

  if (conjuncts.empty()) {
    return std::nullopt;
  }
  auto result =
      rootOperation_->getUpdatedQueryExecutionTreeWithFilterFactsApplied(
          conjuncts);
  if (result.has_value()) {
    AD_CORRECTNESS_CHECK(result.value() != nullptr);
    // The new root operation would show the variables that this tree hides,
    // so they are hidden again. The columns must stay the same.
    rootOperation_->keepHiddenVariablesHidden(
        *result.value()->getRootOperation());
    AD_CORRECTNESS_CHECK(result.value()->getVariableColumns() ==
                         getVariableColumns());
  }
  return result;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
QueryExecutionTree::makeTreeWithBindColumn(
    const parsedQuery::Bind& bind) const {
  // The root operation also sees the variables that are hidden in this tree,
  // so a `BIND` that uses a variable that is not visible must not be pushed
  // down, because it would read the values of the hidden variable instead of
  // an unbound one.
  if (!rootOperation_->areVariablesVisible(
          bind._expression.containedVariables())) {
    return std::nullopt;
  }
  // The target of a `BIND` can't be bound before the `BIND`, but it might be a
  // hidden variable of this tree, e.g. one that was not selected by a subquery.
  // Example: `{ SELECT ?x { ?x <p> ?y } } BIND(1 AS ?y)` is a valid query, and
  // the root operation of the subquery still has a (hidden) column for `?y`.
  //
  // TODO<ullingerc> This case could be supported in the future: Push down the
  // `BIND` with a fresh internal target variable, and rename it to the actual
  // target when hiding the variables (e.g. by a cheap `(?internal AS ?y)`,
  // which requires overriding the check that `?y` is not used before).
  if (rootOperation_->containsVariableInternally(bind._target)) {
    return std::nullopt;
  }
  auto result = rootOperation_->makeTreeWithBindColumn(bind);
  if (result.has_value()) {
    AD_CORRECTNESS_CHECK(result.value() != nullptr);
    const auto& newRoot = result.value()->getRootOperation();
    AD_CORRECTNESS_CHECK(
        newRoot->getLimitOffset().isUnconstrained(),
        "`LIMIT` and `OFFSET` are applied by "
        "`QueryExecutionTree::makeTreeWithBindColumn`, not by the individual "
        "implementations.");
    // We cannot use `applyLimitOffset` here, for the same reason as in
    // `makeTreeWithStrippedColumns` below.
    newRoot->setLimitOffsetDirectlyWithoutTriggeringHooks(
        rootOperation_->getLimitOffset());
    // The new root operation is built from scratch, so hide the variables that
    // are hidden in this tree again, but keep the new `BIND` target visible.
    //
    // NOTE: Consider `{ SELECT ?s ?o { ?s <p> ?o . ?s <q> ?x } }` followed by
    // `BIND(STR(?o) AS ?b)`. The `BIND` is pushed into the subquery, which
    // then hides `?x` again, but not `?b`. De facto, `?b` is added to the
    // `SELECT` clause of the subquery.
    rootOperation_->keepHiddenVariablesHidden(*newRoot, bind._target);
    AD_CORRECTNESS_CHECK(result.value()->containsVariable(bind._target),
                         "The `BIND` target was lost during the push down.");
    // The new tree still strips the same variables (plus it adds the target).
    result.value()->strippedVariables_ = strippedVariables_;
  }
  return result;
}

// _____________________________________________________________________________
bool QueryExecutionTree::knownEmptyResult() {
  if (cachedResult_) {
    AD_CORRECTNESS_CHECK(cachedResult_->isFullyMaterialized());
    return cachedResult_->idTableView().size() == 0;
  }
  return rootOperation_->knownEmptyResult();
}

// _____________________________________________________________________________
bool QueryExecutionTree::containsVariable(Variable variable) const {
  return getVariableColumns().contains(variable);
}

// _____________________________________________________________________________
bool QueryExecutionTree::readFromCache() {
  AD_CORRECTNESS_CHECK(qec_ != nullptr);
  if (qec_->disableCaching()) {
    return false;
  }
  auto& cache = qec_->getQueryTreeCache();
  // TODO<RobinTF> Avoid the copy of the cache key, see `QueryCacheKey`.
  auto res = cache.getIfContained(
      {std::string{getCacheKey()}, qec_->locatedTriplesState().index_});
  if (res.has_value()) {
    cachedResult_ = res->_resultPointer->resultTablePtr();
    return true;
  }
  return false;
}

// _____________________________________________________________________________
void QueryExecutionTree::readFromMaterializedView() {
  AD_CORRECTNESS_CHECK(qec_ != nullptr);
  if (qec_->disableMaterializedViewRewriting() || qec_->disableCaching()) {
    // If caching is disabled completely, we don't have cache keys and therefore
    // can't match based on cache keys.
    return;
  }
  auto scan = qec_->materializedViewsManager().makeIndexScan(
      qec_, getCacheKeyWithoutKeptBlocks(), getVariableColumns());
  if (scan != nullptr) {
    rootOperation_ = std::static_pointer_cast<Operation>(scan);
    resultWidth_ = rootOperation_->getResultWidth();
    // New cache key is important because of column permutation in materialized
    // view.
    updateCacheKeys();
  }
}

// _____________________________________________________________________________
std::shared_ptr<QueryExecutionTree>
QueryExecutionTree::createSortedTreeAnyPermutation(
    std::shared_ptr<QueryExecutionTree> qet,
    ql::span<const ColumnIndex> sortColumns) {
  const auto& sortedOn = qet->resultSortedOn();
  ql::span relevantSortedCols{sortedOn.begin(),
                              std::min(sortedOn.size(), sortColumns.size())};
  bool isSorted = ql::ranges::all_of(
      sortColumns, [relevantSortedCols](ColumnIndex distinctCol) {
        return ad_utility::contains(relevantSortedCols, distinctCol);
      });
  return isSorted ? qet : createSortedTree(std::move(qet), sortColumns);
}

// _____________________________________________________________________________
std::shared_ptr<QueryExecutionTree>
QueryExecutionTree::createSortedTreeAnyPermutation(
    std::shared_ptr<QueryExecutionTree> qet,
    std::initializer_list<ColumnIndex> sortColumns) {
  return createSortedTreeAnyPermutation(
      std::move(qet),
      ql::span<const ColumnIndex>(sortColumns.begin(), sortColumns.size()));
}

// ________________________________________________________________________________________________________________
std::shared_ptr<QueryExecutionTree> QueryExecutionTree::createSortedTree(
    std::shared_ptr<QueryExecutionTree> qet,
    ql::span<const ColumnIndex> sortColumns, bool explicitSort) {
  const auto& rootOperation = qet->getRootOperation();
  if (rootOperation->isSortedBy(sortColumns)) {
    return qet;
  }
  auto sortedQet = rootOperation->makeSortedTree(sortColumns);

  if (sortedQet.has_value()) {
    AD_CORRECTNESS_CHECK(sortedQet.value() != nullptr);
    // The new root operation is built from the children of `rootOperation`, so
    // the variables hidden in the latter would become visible again.
    rootOperation->keepHiddenVariablesHidden(
        *sortedQet.value()->getRootOperation());
    AD_CORRECTNESS_CHECK(qet->getVariableColumns() ==
                         sortedQet.value()->getVariableColumns());
    const auto& sortedRootOperation = sortedQet.value()->getRootOperation();
    AD_CORRECTNESS_CHECK(sortedRootOperation->isSortedBy(sortColumns));
    AD_CORRECTNESS_CHECK(
        sortedRootOperation->getLimitOffset().isUnconstrained(),
        "`LIMIT` and `OFFSET` are applied by "
        "`QueryExecutionTree::createSortedTree` not by the individual "
        "implementations.");
    // We cannot use `applyLimitOffset` here, because this might get propagated
    // to children of this operation, where the limit/offset has already been
    // set correctly. We just reapply a previously set limit to the newly
    // created re-sorted operation, which was removed by the re-sorting.
    sortedRootOperation->setLimitOffsetDirectlyWithoutTriggeringHooks(
        rootOperation->getLimitOffset());
    // Restoring the limit/offset must not have changed the sort order again.
    // This holds because it is not propagated to the children, so no size
    // estimate that an algorithm choice depends on changes (see the caution
    // note on `Operation::applyLimitOffset`).
    AD_CORRECTNESS_CHECK(sortedRootOperation->isSortedBy(sortColumns));
    return std::move(sortedQet).value();
  }

  return ad_utility::makeExecutionTree<Sort>(
      rootOperation->getExecutionContext(), std::move(qet),
      qlm::vector<ColumnIndex>{sortColumns.begin(), sortColumns.end(),
                               rootOperation->allocator()},
      explicitSort);
}

// _____________________________________________________________________________
std::shared_ptr<QueryExecutionTree> QueryExecutionTree::createSortedTree(
    std::shared_ptr<QueryExecutionTree> qet,
    std::initializer_list<ColumnIndex> sortColumns, bool explicitSort) {
  return createSortedTree(
      std::move(qet),
      ql::span<const ColumnIndex>(sortColumns.begin(), sortColumns.size()),
      explicitSort);
}

// ________________________________________________________________________________________________________________
std::shared_ptr<QueryExecutionTree> QueryExecutionTree::createDistinctTree(
    std::shared_ptr<QueryExecutionTree> qet,
    ql::span<const ColumnIndex> distinctIndices) {
  const auto& rootOperation = qet->getRootOperation();
  // If the result is already distinct wrt the `distinctIndices`, the `DISTINCT`
  // would be a no-op and we can simply return the tree unchanged.
  if (rootOperation->isDistinctBy(distinctIndices)) {
    return qet;
  }

  // A `DISTINCT` on zero columns keeps at most one row, which is exactly a
  // `LIMIT 1`. This is much cheaper than a `Distinct` (no sorting or
  // deduplication, and the limit can terminate the subtree early). We clone
  // before applying the limit, because `qet` (and its root operation) may be
  // shared with other query execution trees and `applyLimitOffset` mutates the
  // operation in place. The clone is deep, so its children are then exclusively
  // owned.
  if (distinctIndices.empty()) {
    auto limitedQet = qet->clone();
    limitedQet->applyLimitOffset(LimitOffsetClause{._limit = 1}, true);
    return limitedQet;
  }

  // Give the root operation the chance to push the `DISTINCT` down into its
  // subtree(s) more efficiently (e.g. `CartesianProductJoin`).
  auto distinctQet = rootOperation->makeDistinctTree(distinctIndices);
  if (distinctQet.has_value()) {
    AD_CORRECTNESS_CHECK(distinctQet.value() != nullptr);
    // See the comment in `createSortedTree` above.
    rootOperation->keepHiddenVariablesHidden(
        *distinctQet.value()->getRootOperation());
    // Pushing the `DISTINCT` down must preserve the set of visible variables,
    // but the exact column layout may change: e.g. pushing into a
    // `CartesianProductJoin` can collapse a child to a single row, which
    // changes its size estimate and thus the order in which the product sorts
    // its children. This is harmless because `DISTINCT` has set semantics and
    // variables are accessed by name.
    const auto& before = qet->getVariableColumns();
    const auto& after = distinctQet.value()->getVariableColumns();
    AD_CORRECTNESS_CHECK(before.size() == after.size() &&
                         ql::ranges::all_of(before | ql::views::keys,
                                            [&after](const Variable& v) {
                                              return after.contains(v);
                                            }));
    // The rewritten tree must actually be distinct wrt the same columns. Since
    // the column layout may have changed, translate `distinctIndices` into the
    // layout of the rewritten tree via the variable names before checking.
    std::vector<ColumnIndex> translatedIndices;
    for (const auto& [variable, info] : before) {
      if (ad_utility::contains(distinctIndices, info.columnIndex_)) {
        translatedIndices.push_back(after.at(variable).columnIndex_);
      }
    }
    // The sizes can only match because `distinctIndices` contains no
    // duplicates (a documented precondition of this function).
    AD_CORRECTNESS_CHECK(translatedIndices.size() == distinctIndices.size());
    AD_CORRECTNESS_CHECK(distinctQet.value()->getRootOperation()->isDistinctBy(
        translatedIndices));
    return std::move(distinctQet).value();
  }

  return ad_utility::makeExecutionTree<Distinct>(
      rootOperation->getExecutionContext(), std::move(qet), distinctIndices);
}

// _____________________________________________________________________________
std::shared_ptr<QueryExecutionTree>
QueryExecutionTree::makeTreeWithStrippedColumns(
    std::shared_ptr<QueryExecutionTree> qet,
    const std::set<Variable>& variablesToKeep,
    HideStrippedColumns hideStrippedColumns) {
  // If all variables of this tree are part of `variablesToKeep`, we can simply
  // return the original tree, without stripping any columns.
  if (columnStrippingHelpers::allVariablesAreRequired(*qet, variablesToKeep)) {
    return qet;
  }

  const auto& rootOperation = qet->getRootOperation();
  auto optTree = rootOperation->makeTreeWithStrippedColumns(variablesToKeep);
  if (!optTree.has_value()) {
    return ad_utility::makeExecutionTree<StripColumns>(
        rootOperation->getExecutionContext(), std::move(qet), variablesToKeep);
  }

  auto& resultTree = optTree.value();
  AD_CORRECTNESS_CHECK(resultTree != nullptr);
  AD_CORRECTNESS_CHECK(
      resultTree->getRootOperation()->getLimitOffset().isUnconstrained(),
      "`LIMIT` and `OFFSET` are applied by "
      "`QueryExecutionTree::makeTreeWithStrippedColumns` not by the individual "
      "implementations.");
  // We cannot use `applyLimitOffset` here, because this might get propagated to
  // children of this operation, where the limit/offset has already been set
  // correctly. We just reapply a previously set limit which was removed by the
  // column stripping.
  resultTree->setLimitOffsetDirectlyWithoutTriggeringHooks(
      rootOperation->getLimitOffset());
  // Only store stripped variables if `hideStrippedColumns` is `False`
  if (hideStrippedColumns == HideStrippedColumns::False) {
    // Calculate the variables that will be stripped (present in the input, but
    // not in the stripped result of this function).
    ad_utility::HashSet<Variable> strippedVariables;
    const auto& originalVariableColumns = qet->getVariableColumns();
    for (const auto& [var, colInfo] : originalVariableColumns) {
      if (!ad_utility::contains(variablesToKeep, var)) {
        strippedVariables.insert(var);
      }
    }

    // Store the stripped variables in the result tree
    resultTree->strippedVariables_ = std::move(strippedVariables);
  }

  return resultTree;
}

// _____________________________________________________________________________
qlm::vector<std::array<ColumnIndex, 2>> QueryExecutionTree::getJoinColumns(
    const QueryExecutionTree& qetA, const QueryExecutionTree& qetB) {
  qlm::vector<std::array<ColumnIndex, 2>> jcs{qetA.getQec()->getAllocator()};
  const auto& aVarCols = qetA.getVariableColumns();
  const auto& bVarCols = qetB.getVariableColumns();
  for (const auto& aVarCol : aVarCols) {
    auto it = bVarCols.find(aVarCol.first);
    if (it != bVarCols.end()) {
      jcs.push_back(std::array<ColumnIndex, 2>{
          {aVarCol.second.columnIndex_, it->second.columnIndex_}});
    }
  }

  ql::ranges::sort(jcs, ql::ranges::lexicographical_compare);
  return jcs;
}

// ____________________________________________________________________________
std::pair<std::shared_ptr<QueryExecutionTree>,
          std::shared_ptr<QueryExecutionTree>>
QueryExecutionTree::createSortedTrees(
    std::shared_ptr<QueryExecutionTree> qetA,
    std::shared_ptr<QueryExecutionTree> qetB,
    ql::span<const std::array<ColumnIndex, 2>> sortColumns) {
  std::vector<ColumnIndex> sortColumnsA, sortColumnsB;
  for (auto [sortColumnA, sortColumnB] : sortColumns) {
    sortColumnsA.push_back(sortColumnA);
    sortColumnsB.push_back(sortColumnB);
  }

  return {createSortedTree(std::move(qetA), sortColumnsA),
          createSortedTree(std::move(qetB), sortColumnsB)};
}

// ____________________________________________________________________________
auto QueryExecutionTree::getSortedSubtreesAndJoinColumns(
    std::shared_ptr<QueryExecutionTree> qetA,
    std::shared_ptr<QueryExecutionTree> qetB) -> SortedTreesAndJoinColumns {
  AD_CORRECTNESS_CHECK(qetA && qetB);
  auto joinCols = getJoinColumns(*qetA, *qetB);
  AD_CONTRACT_CHECK(!joinCols.empty());
  auto [leftSorted, rightSorted] =
      createSortedTrees(std::move(qetA), std::move(qetB), joinCols);
  return {std::move(leftSorted), std::move(rightSorted), std::move(joinCols)};
}

// _____________________________________________________________________________
const VariableToColumnMap::value_type&
QueryExecutionTree::getVariableAndInfoByColumnIndex(ColumnIndex colIdx) const {
  const auto& varColMap = getVariableColumns();
  auto it = ql::ranges::find_if(varColMap, [leftCol = colIdx](const auto& el) {
    return el.second.columnIndex_ == leftCol;
  });
  AD_CONTRACT_CHECK(it != varColMap.end());
  return *it;
}
