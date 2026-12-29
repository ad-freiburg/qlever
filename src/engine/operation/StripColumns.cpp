// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR/QL
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
// QL =  QLeverize AG

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/StripColumns.h"

#include "engine/QueryExecutionTree.h"
#include "parser/GraphPatternOperation.h"

// _____________________________________________________________________________
StripColumns::StripColumns(QueryExecutionContext* ctx,
                           std::shared_ptr<QueryExecutionTree> child,
                           const std::set<Variable>& keepVariables)
    : Operation{ctx}, child_{std::move(child)} {
  const auto& childVars = child_->getVariableColumns();
  // For each of the `keepVariables` find the corresponding column index in the
  // child. Silently skip nonexisting variables.
  for (const auto& var : keepVariables) {
    auto it = childVars.find(var);
    if (it == childVars.end()) {
      continue;
    }
    // Make a copy of the entry (preserve the definedness), and adapt the
    // column index.
    auto info = it->second;
    auto colIdxInChild = it->second.columnIndex_;
    info.columnIndex_ = subset_.size();
    varToCol_.emplace(var, std::move(info));
    subset_.push_back(colIdxInChild);
  }
}

// _____________________________________________________________________________
StripColumns::StripColumns(QueryExecutionContext* ctx,
                           std::shared_ptr<QueryExecutionTree> child,
                           std::vector<ColumnIndex> subset,
                           VariableToColumnMap varToCol)
    : Operation{ctx},
      child_{std::move(child)},
      subset_{std::move(subset)},
      varToCol_{std::move(varToCol)} {}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> StripColumns::getChildrenImpl() const {
  return {{child_.get()}, allocator()};
}

// _____________________________________________________________________________
qlm::string StripColumns::getCacheKeyImpl() const {
  return qlm::StrCat(allocator(), "StripColumns(",
                     qlm::StrJoin(allocator(), subset_, ","), " - ",
                     child_->getCacheKey(), ")");
}

// _____________________________________________________________________________
std::string StripColumns::getDescriptor() const { return "Strip Columns"; }

// _____________________________________________________________________________
size_t StripColumns::getResultWidth() const { return subset_.size(); }

// _____________________________________________________________________________
size_t StripColumns::getCostEstimate() { return child_->getCostEstimate(); }

// _____________________________________________________________________________
uint64_t StripColumns::getSizeEstimateBeforeLimit() {
  return child_->getSizeEstimate();
}

// _____________________________________________________________________________
float StripColumns::getMultiplicity(size_t col) {
  return col < subset_.size() ? child_->getMultiplicity(subset_.at(col)) : 1.0f;
}

// _____________________________________________________________________________
bool StripColumns::knownEmptyResult() { return child_->knownEmptyResult(); }

// _____________________________________________________________________________
std::unique_ptr<Operation> StripColumns::cloneImpl() const {
  return std::make_unique<StripColumns>(getExecutionContext(), child_->clone(),
                                        subset_, varToCol_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
StripColumns::makeTreeWithBindColumn(const parsedQuery::Bind& bind) const {
  // Push `bind` down to the child. If successful, create a new `StripColumns`
  // that also keeps the bound target variable.
  auto newChild = child_->makeTreeWithBindColumn(bind);
  if (!newChild) {
    return std::nullopt;
  }

  // Add the bind target to the variables to keep.
  auto view = varToCol_ | ql::ranges::views::keys;
  std::set<Variable> keepVars{view.begin(), view.end()};
  keepVars.insert(bind._target);

  return ad_utility::makeExecutionTree<StripColumns>(
      getExecutionContext(), std::move(*newChild), keepVars);
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> StripColumns::resultSortedOn() const {
  qlm::vector<ColumnIndex> sortedOn{allocator()};
  const auto& fromChild = child_->resultSortedOn();
  // Find the largest prefix of `fromChild` that is part of the `subset` and
  // return it with the columns mapped accordingly. In particular, if the child
  // is ordered by three variables
  // `?a ?b ?c`, but only `?a` and `?c` are preserved by this `StripColumns`
  // operation, then the result of `*this` is only sorted by `?a`.
  for (auto col : fromChild) {
    auto it = ql::ranges::find(subset_, col);
    if (it == subset_.end()) {
      break;
    }
    // the position in the subset is the column index wrt `*this`.
    sortedOn.push_back(it - subset_.begin());
  }
  return sortedOn;
}

// _____________________________________________________________________________
Result StripColumns::computeResult(bool requestLaziness) {
  auto res = child_->getResult(requestLaziness);
  if (res->isFullyMaterialized()) {
    // TODO<joka921> This case currently is inefficient, we should really
    // implement moving the tables from materialized results that are too big
    // for the cache or having a `shared_ptr<IdTable+SubsetView>` type in the
    // result.
    auto table = res->idTableView().asColumnSubsetView(subset_).clone();
    return {std::move(table), resultSortedOn(), res->getSharedLocalVocab()};
  } else {
    return {Result::LazyResult{ad_utility::CachingTransformInputRange(
                res->idTables(),
                [this](auto& tableAndVocab) {
                  tableAndVocab.idTable_.setColumnSubset(subset_);
                  return std::move(tableAndVocab);
                })},
            resultSortedOn()};
  }
}

// _____________________________________________________________________________
VariableToColumnMap StripColumns::computeVariableToColumnMap() const {
  return varToCol_;
}

// _____________________________________________________________________________
std::optional<Operation::TreeWithStreamedScan>
StripColumns::copyPathToStreamedScan(const Variable& variable) const {
  // The new child has the same columns as the old one (see
  // `tryCopyPathToStreamedScan`), so `subset_` and `varToCol_` still fit.
  auto newChild = tryCopyPathToStreamedScan(*child_, variable);
  if (!newChild.has_value()) {
    return std::nullopt;
  }
  auto tree = ad_utility::makeExecutionTree<StripColumns>(
      getExecutionContext(), std::move(newChild->tree_), subset_, varToCol_);
  return TreeWithStreamedScan{std::move(tree), std::move(newChild->scan_)};
}
