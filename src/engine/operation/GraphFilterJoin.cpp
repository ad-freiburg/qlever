// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/GraphFilterJoin.h"

#include <absl/strings/str_cat.h>

#include "engine/QueryExecutionTree.h"
#include "engine/operation/IndexScan.h"
#include "global/Constants.h"
#include "util/HashSet.h"
#include "util/InputRangeUtils.h"

// _____________________________________________________________________________
GraphFilterJoin::GraphFilterJoin(QueryExecutionContext* qec,
                                 std::shared_ptr<QueryExecutionTree> scan,
                                 ColumnIndex graphColumn,
                                 std::shared_ptr<QueryExecutionTree> graphs)
    : Operation{qec},
      scan_{std::move(scan)},
      graphs_{std::move(graphs)},
      graphColumn_{graphColumn} {
  AD_CONTRACT_CHECK(isApplicable(*scan_, graphColumn_, *graphs_));
}

// _____________________________________________________________________________
bool GraphFilterJoin::isApplicable(const QueryExecutionTree& scan,
                                   ColumnIndex graphColumn,
                                   const QueryExecutionTree& graphs) {
  // The graph variable of `scan` must be in column `graphColumn` (the fourth
  // column of a materialized view is not a graph).
  auto indexScan =
      std::dynamic_pointer_cast<IndexScan>(scan.getRootOperation());
  if (indexScan == nullptr ||
      indexScan->permutation().materializedView() != nullptr ||
      !indexScan->getLimitOffset().isUnconstrained()) {
    return false;
  }
  const auto& columns = indexScan->additionalColumns();
  auto it = ql::ranges::find(columns, ADDITIONAL_COLUMN_GRAPH_ID);
  if (it == columns.end()) {
    return false;
  }
  const Variable& graphVariable =
      indexScan->additionalVariables().at(it - columns.begin());
  if (scan.getVariableColumnOrNullopt(graphVariable) != graphColumn) {
    return false;
  }

  // The graphs must be distinct (the join would repeat rows otherwise) and
  // defined (an undefined value would match every graph).
  if (graphs.getResultWidth() != 1) {
    return false;
  }
  const auto& info = graphs.getVariableAndInfoByColumnIndex(0).second;
  return info.mightContainUndef_ == ColumnIndexAndTypeInfo::AlwaysDefined &&
         graphs.getRootOperation()->isDistinctBy(std::array{ColumnIndex{0}});
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> GraphFilterJoin::getChildrenImpl() const {
  return {{scan_.get(), graphs_.get()}, allocator()};
}

// _____________________________________________________________________________
qlm::string GraphFilterJoin::getCacheKeyImpl() const {
  return qlm::StrCat(allocator(), "GRAPH FILTER JOIN of {",
                     scan_->getCacheKey(), "} on column ", graphColumn_,
                     " with graphs {", graphs_->getCacheKey(), "}");
}

// _____________________________________________________________________________
std::string GraphFilterJoin::getDescriptor() const {
  return absl::StrCat(
      "GraphFilterJoin on ",
      scan_->getVariableAndInfoByColumnIndex(graphColumn_).first.name());
}

// _____________________________________________________________________________
size_t GraphFilterJoin::getResultWidth() const {
  return scan_->getResultWidth();
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> GraphFilterJoin::resultSortedOn() const {
  return scan_->resultSortedOn();
}

// _____________________________________________________________________________
VariableToColumnMap GraphFilterJoin::computeVariableToColumnMap() const {
  return scan_->getVariableColumns();
}

// _____________________________________________________________________________
uint64_t GraphFilterJoin::getSizeEstimateBeforeLimit() {
  // The size of the scan is an upper bound.
  //
  // NOTE: It is not known which fraction of the scan the graphs select. A too
  // small estimate would make the query planner prefer this operation, which
  // reads the whole scan, over a join that reads only a part of it.
  return scan_->getSizeEstimate();
}

// _____________________________________________________________________________
size_t GraphFilterJoin::getCostEstimate() {
  // The scan reads all its rows and checks the graph of each of them.
  return scan_->getCostEstimate() + scan_->getSizeEstimate() +
         graphs_->getCostEstimate() + graphs_->getSizeEstimate();
}

// _____________________________________________________________________________
float GraphFilterJoin::getMultiplicity(size_t col) {
  return scan_->getMultiplicity(col);
}

// _____________________________________________________________________________
bool GraphFilterJoin::knownEmptyResult() {
  return scan_->knownEmptyResult() || graphs_->knownEmptyResult();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> GraphFilterJoin::cloneImpl() const {
  return std::make_unique<GraphFilterJoin>(
      getExecutionContext(), scan_->clone(), graphColumn_, graphs_->clone());
}

// _____________________________________________________________________________
Result GraphFilterJoin::computeResult(bool requestLaziness) {
  // Compute the set of graphs.
  auto graphsResult = graphs_->getResult();
  auto graphColumn = graphsResult->idTableView().getColumn(0);
  ad_utility::HashSet<Id> graphs(graphColumn.begin(), graphColumn.end());
  checkCancellation();

  // Make the scan restricted to these graphs. In the runtime information,
  // show it below the unrestricted scan (which is not computed).
  auto scan = std::dynamic_pointer_cast<IndexScan>(scan_->getRootOperation());
  auto filteredScan = std::dynamic_pointer_cast<IndexScan>(
      scan->makeCopyWithGraphs(graphs)->getRootOperation());
  filteredScan->createRuntimeInfoFromEstimates(
      getRuntimeInfoPointerOfWholeQuery());
  scan->updateRuntimeInformationWhenOptimizedOut(
      {filteredScan->getRuntimeInfoPointer()});
  runtimeInfo().addDetail("num-graphs", graphs.size());

  // Read the restricted scan lazily (the tables need the scan and the graphs
  // to stay alive).
  //
  // NOTE: The scan is read directly and not via `getResult`, because the cache
  // key of a scan does not depend on the restriction. The cache would return
  // the result of the unrestricted scan if it contains it.
  auto tables = filteredScan->lazyResultNotFromCache();

  // Pass on the tables ...
  if (requestLaziness) {
    return {Result::LazyResult{ad_utility::CachingTransformInputRange(
                std::move(tables),
                [filteredScan, graphsResult](Result::IdTableVocabPair& pair) {
                  return std::move(pair);
                })},
            resultSortedOn()};
  }

  // ... or concatenate them to a single table.
  IdTable idTable{getResultWidth(), allocator()};
  LocalVocab localVocab{allocator()};
  for (Result::IdTableVocabPair& pair : tables) {
    idTable.insertAtEnd(pair.idTable_);
    localVocab.mergeWith(pair.localVocab_);
    checkCancellation();
  }
  return {std::move(idTable), resultSortedOn(), std::move(localVocab)};
}
