// Copyright 2024-2025, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author:
//   2024      Johannes Herrmann <johannes.r.herrmann(at)gmail.com>
//   2025-     Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

#include "engine/operation/TransitivePathBinSearch.h"

#include <memory>
#include <utility>

#include "engine/operation/TransitivePathBase.h"
#ifdef QLEVER_USE_SPLIT_LAYOUT
#include "engine/idTable/splitLayout/IdColumnAlgorithms.h"
#endif

// _____________________________________________________________________________
BinSearchMap::BinSearchMap(ConstIdColumnRef startIds,
                           ConstIdColumnRef targetIds,
                           const std::optional<ConstIdColumnRef>& graphIds)
    : startIds_{startIds},
      targetIds_{targetIds},
      graphIds_{graphIds.has_value() ? graphIds.value() : ConstIdColumnRef{}},
      // Set size to zero if graphs are active to avoid undefined behaviour in
      // case we forget to call `setActiveGraph`.
      sizeOfActiveGraph_{graphIds.has_value() ? 0 : startIds_.size()} {
  AD_CORRECTNESS_CHECK(startIds.size() == targetIds.size());
  AD_CORRECTNESS_CHECK(startIds.size() == graphIds_.size() ||
                       !graphIds.has_value());
  if (graphIds.has_value()) {
    AD_EXPENSIVE_CHECK(
        ql::ranges::is_sorted(::ranges::views::zip(graphIds_, startIds)));
  } else {
    AD_EXPENSIVE_CHECK(ql::ranges::is_sorted(startIds));
  }
#ifdef QLEVER_USE_SPLIT_LAYOUT
  startIdsAreBitwiseComparable_ =
      !columnBasedIdTable::splitLayout::containsLocalVocabDatatype(
          startIds_.rawDatatypes());
#endif
}

// _____________________________________________________________________________
ConstIdColumnRef BinSearchMap::successors(Id node) const {
#ifdef QLEVER_USE_SPLIT_LAYOUT
  // This function is called once per visited node of each graph search, so it
  // is worth it to search directly in the arrays of the payloads and datatypes
  // if no `LocalVocabIndex` is involved (which is almost always the case).
  if (startIdsAreBitwiseComparable_ &&
      node.getDatatype() != Datatype::LocalVocabIndex) {
    const auto* datatypes =
        startIds_.rawDatatypes().data() + offsetOfActiveGraph_;
    const auto* payloads =
        startIds_.rawPayloads().data() + offsetOfActiveGraph_;
    const auto bits = node.getBits();
    const auto datatype = bits.datatype();
    const auto payload = bits.payload_;
    // Find the first edge whose start node is not smaller than `node`.
    size_t begin = 0;
    size_t count = sizeOfActiveGraph_;
    while (count > 0) {
      size_t half = count / 2;
      size_t mid = begin + half;
      bool isLess = datatypes[mid] < datatype ||
                    (datatypes[mid] == datatype && payloads[mid] < payload);
      begin = isLess ? mid + 1 : begin;
      count = isLess ? count - half - 1 : half;
    }
    // The caller iterates over all successors anyway, so a linear search for
    // their end adds no complexity, and is fast for the typical small number
    // of successors.
    size_t end = begin;
    while (end < sizeOfActiveGraph_ && payloads[end] == payload &&
           datatypes[end] == datatype) {
      ++end;
    }
    begin += offsetOfActiveGraph_;
    end += offsetOfActiveGraph_;
    return {targetIds_.rawPayloads().data() + begin,
            targetIds_.rawDatatypes().data() + begin, end - begin};
  }
#endif
  auto range = ql::ranges::equal_range(
      startIds_.subspan(offsetOfActiveGraph_, sizeOfActiveGraph_), node);

  auto startIndex = std::distance(startIds_.begin(), range.begin());

  return targetIds_.subspan(startIndex, range.size());
}

// _____________________________________________________________________________
IdWithGraphs BinSearchMap::getEquivalentIdAndMatchingGraphs(Id node) const {
  IdWithGraphs result;
  if (graphIds_.empty()) {
    // CASE 1: No GRAPH clause.
    if (node.isUndefined()) {
      // CASE 1.1: The node is UNDEF, in which the case the `result` consists
      // of all distinct Ids in `startIds_`.
      for (Id id : startIds_) {
        if (result.empty() || result.back().first != id) {
          result.emplace_back(id, Id::makeUndefined());
        }
      }
    } else {
      // CASE 1.2: Otherwise, the `result` consists of all Ids in `startIds_`
      // that are equal to `node`.
      auto range = ql::ranges::equal_range(startIds_, node);
      if (!range.empty()) {
        result.emplace_back(range.front(), Id::makeUndefined());
      }
    }
  } else {
    // CASE 2: With GRAPH clause. Then iterate over the graphs and do a binary
    // search for each graph.
    //
    // NOTE: The graph boundaries are recomputed for each call to
    // `getEquivalentIdAndMatchingGraphs`. The could also be stored when they
    // are computed the first time, and then reused. However, we consider the
    // performance gain insiginificant for typical use cases.
    auto graphIdsIt = graphIds_.begin();
    while (graphIdsIt != graphIds_.end()) {
      Id graphId = *graphIdsIt;
      // Find the range of edges for the current `graphId`.
      auto graphIdsUpper =
          ql::ranges::upper_bound(graphIdsIt, graphIds_.end(), graphId);
      auto startIdsLower = startIds_.begin() +
                           ql::ranges::distance(graphIds_.begin(), graphIdsIt);
      auto startIdsUpper =
          startIds_.begin() +
          ql::ranges::distance(graphIds_.begin(), graphIdsUpper);

      if (node.isUndefined()) {
        // CASE 2.1: The node is UNDEF, in which the case the `result` consists
        // of all distinct Ids in the current graph.
        auto transformedRange =
            ql::ranges::subrange{startIdsLower, startIdsUpper} |
            ql::views::transform(
                [graphId](Id id) { return std::pair{id, graphId}; });
        ql::ranges::unique_copy(transformedRange, std::back_inserter(result),
                                {}, ad_utility::first);
      } else {
        // CASE 2.2: Otherwise, the `result` consists of all matching Ids in
        // the current graph.
        auto matchingElem =
            ql::ranges::lower_bound(startIdsLower, startIdsUpper, node);
        if (matchingElem != startIdsUpper && *matchingElem == node) {
          result.emplace_back(*matchingElem, graphId);
        }
      }

      // Move to the next graph.
      graphIdsIt = graphIdsUpper;
    }
  }
  return result;
}

// _____________________________________________________________________________
void BinSearchMap::setGraphId(Id graphId) {
  if (graphId.isUndefined()) {
    // If the graph id is undefined, this means that all graphs should match,
    // which only works if we sorted by the actual values, not by graphs.
    AD_CORRECTNESS_CHECK(graphIds_.empty());
  } else {
    auto range = ql::ranges::equal_range(graphIds_, graphId);
    auto startIndex = std::distance(graphIds_.begin(), range.begin());

    offsetOfActiveGraph_ = startIndex;
    sizeOfActiveGraph_ = range.size();
  }
}

// _____________________________________________________________________________
TransitivePathBinSearch::TransitivePathBinSearch(
    QueryExecutionContext* qec, std::shared_ptr<QueryExecutionTree> child,
    TransitivePathSide leftSide, TransitivePathSide rightSide, size_t minDist,
    size_t maxDist, Graphs activeGraphs,
    const std::optional<Variable>& graphVariable)
    : TransitivePathImpl<BinSearchMap>(
          qec, std::move(child), std::move(leftSide), std::move(rightSide),
          minDist, maxDist, std::move(activeGraphs), graphVariable) {
  auto [startSide, targetSide] = decideDirection();
  auto makeSortColumns = [this, &graphVariable](ColumnIndex first,
                                                ColumnIndex second) {
    std::vector<ColumnIndex> sortColumns;
    if (graphVariable.has_value()) {
      sortColumns.push_back(subtree_->getVariableColumn(graphVariable.value()));
    }
    sortColumns.push_back(first);
    sortColumns.push_back(second);
    return sortColumns;
  };
  alternativelySortedSubtree_ = QueryExecutionTree::createSortedTree(
      subtree_, makeSortColumns(targetSide.subCol_, startSide.subCol_));
  subtree_ = QueryExecutionTree::createSortedTree(
      subtree_, makeSortColumns(startSide.subCol_, targetSide.subCol_));
}

// _____________________________________________________________________________
BinSearchMap TransitivePathBinSearch::setupEdgesMap(
    const IdTableView<0>& dynSub, const TransitivePathSide& startSide,
    const TransitivePathSide& targetSide) const {
  return BinSearchMap{
      dynSub.getColumn(startSide.subCol_), dynSub.getColumn(targetSide.subCol_),
      graphVariable_.has_value()
          ? std::optional{dynSub.getColumn(
                subtree_->getVariableColumn(graphVariable_.value()))}
          : std::nullopt};
}

// _____________________________________________________________________________
std::unique_ptr<Operation> TransitivePathBinSearch::cloneImpl() const {
  auto copy = std::make_unique<TransitivePathBinSearch>(*this);
  setTreeAndChildrenToClone(*copy);
  return copy;
}

#endif
