// Copyright 2015 The QLever Authors, in particular:
//
// 2015 Björn Buchhold <buchhold@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/IndexScan.h"

#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <functional>
#include <iterator>
#include <memory>
#include <sstream>
#include <string>
#include <utility>

#include "backports/memory.h"
#include "engine/GeoRectangleRowFilter.h"
#include "engine/MaterializedViews.h"
#include "engine/QueryExecutionTree.h"
#include "engine/VariableToColumnMap.h"
#include "index/IndexImpl.h"
#include "index/TripleComponentConversions.h"
#include "util/Exception.h"
#include "util/InputRangeUtils.h"
#include "util/Iterators.h"
#include "util/StringUtils.h"

using std::string;
using LazyScanMetadata = CompressedRelationReader::LazyScanMetadata;

// Return the number of `Variables` given the `TripleComponent` values for
// `subject_`, `predicate` and `object`.
static size_t getNumberOfVariables(const TripleComponent& subject,
                                   const TripleComponent& predicate,
                                   const TripleComponent& object) {
  return static_cast<size_t>(subject.isVariable()) +
         static_cast<size_t>(predicate.isVariable()) +
         static_cast<size_t>(object.isVariable());
}

// Return true iff `id` can be the `Id` of a constant column (see
// `IndexScan::constantColumns_`).
static bool isValidConstantColumnId(Id id) {
  return !ad_utility::contains(
      std::array{Datatype::Undefined, Datatype::LocalVocabIndex,
                 Datatype::BlankNodeIndex},
      id.getDatatype());
}

// _____________________________________________________________________________
IndexScan::IndexScan(QueryExecutionContext* qec, PermutationPtr permutation,
                     LocatedTriplesSharedState locatedTriplesSharedState,
                     const SparqlTripleSimple& triple, Graphs graphsToFilter,
                     std::optional<ScanSpecAndBlocks> scanSpecAndBlocks,
                     VarsToKeep varsToKeep)
    : Operation(qec),
      permutation_(std::move(permutation)),
      locatedTriplesSharedState_(std::move(locatedTriplesSharedState)),
      subject_(triple.s_),
      predicate_(triple.p_),
      object_(triple.o_),
      graphsToFilter_{std::move(graphsToFilter)},
      scanSpecAndBlocks_{
          std::move(scanSpecAndBlocks).value_or(getScanSpecAndBlocks())},
      scanSpecAndBlocksIsPrefiltered_{scanSpecAndBlocks.has_value()},
      numVariables_(getNumberOfVariables(subject_, predicate_, object_)),
      varsToKeep_(std::move(varsToKeep)) {
  AD_CONTRACT_CHECK(permutation_ != nullptr);
  AD_CONTRACT_CHECK(locatedTriplesSharedState_ != nullptr);

  // We previously had `nullptr`s here in unit tests. This is no longer
  // necessary nor allowed.
  AD_CONTRACT_CHECK(qec != nullptr);
  for (auto& [idx, variable] : triple.additionalScanColumns_) {
    additionalColumns_.push_back(idx);
    additionalVariables_.push_back(variable);
  }
  std::tie(sizeEstimateIsExact_, sizeEstimate_) = computeSizeEstimate();

  // Check the following invariant: All the variables must be at the end of the
  // permuted triple. For example in the PSO permutation, either only the O, or
  // the S and O, or all three of P, S, O, or none of them can be variables, all
  // other combinations are not supported.
  auto permutedTriple = getPermutedTriple();
  for (size_t i = 0; i < 3 - numVariables_; ++i) {
    AD_CONTRACT_CHECK(!permutedTriple.at(i)->isVariable());
  }
  for (size_t i = 3 - numVariables_; i < permutedTriple.size(); ++i) {
    AD_CONTRACT_CHECK(permutedTriple.at(i)->isVariable());
  }
}

// _____________________________________________________________________________
IndexScan::IndexScan(QueryExecutionContext* qec,
                     Permutation::Enum permutationType,
                     const SparqlTripleSimple& triple, Graphs graphsToFilter,
                     std::optional<ScanSpecAndBlocks> scanSpecAndBlocks)
    : IndexScan(qec,
                qec->getIndex().getImpl().getPermutationPtr(permutationType),
                qec->locatedTriplesSharedState(), triple,
                std::move(graphsToFilter), std::move(scanSpecAndBlocks)) {}

// _____________________________________________________________________________
IndexScan::IndexScan(QueryExecutionContext* qec, PermutationPtr permutation,
                     LocatedTriplesSharedState locatedTriplesSharedState,
                     const TripleComponent& s, const TripleComponent& p,
                     const TripleComponent& o,
                     std::vector<ColumnIndex> additionalColumns,
                     std::vector<Variable> additionalVariables,
                     ConstantColumns constantColumns, Graphs graphsToFilter,
                     ScanSpecAndBlocks scanSpecAndBlocks,
                     bool scanSpecAndBlocksIsPrefiltered, VarsToKeep varsToKeep,
                     bool sizeEstimateIsExact, size_t sizeEstimate)
    : Operation(qec),
      permutation_(std::move(permutation)),
      locatedTriplesSharedState_(std::move(locatedTriplesSharedState)),
      subject_(s),
      predicate_(p),
      object_(o),
      graphsToFilter_(std::move(graphsToFilter)),
      scanSpecAndBlocks_(std::move(scanSpecAndBlocks)),
      scanSpecAndBlocksIsPrefiltered_(scanSpecAndBlocksIsPrefiltered),
      numVariables_(getNumberOfVariables(subject_, predicate_, object_)),
      sizeEstimate_{sizeEstimate},
      sizeEstimateIsExact_{sizeEstimateIsExact},
      additionalColumns_(std::move(additionalColumns)),
      additionalVariables_(std::move(additionalVariables)),
      constantColumns_(std::move(constantColumns)),
      varsToKeep_{std::move(varsToKeep)} {
  AD_CONTRACT_CHECK(qec != nullptr);
  AD_CONTRACT_CHECK(permutation_ != nullptr);
  AD_CONTRACT_CHECK(locatedTriplesSharedState_ != nullptr);
  AD_CONTRACT_CHECK(ql::ranges::all_of(constantColumns_ | ql::views::keys,
                                       &isValidConstantColumnId));
  // NOTE: The multiplicities are determined lazily (see `getMultiplicity`),
  // because they may depend on the size estimate, which some callers only set
  // after construction (see `makeCopyWithPrefilteredScanSpecAndBlocks`).
}

// _____________________________________________________________________________
qlm::string IndexScan::getCacheKeyImpl() const {
  qlm::ostringstream os{allocator()};
  // This string only represents the type of permutation, like "SPO".
  auto permutationString = Permutation::toString(permutation().permutation());

  if (numVariables_ == 3) {
    os << "SCAN FOR FULL INDEX " << permutationString;

  } else {
    os << "SCAN " << permutationString << " with ";
    auto addKey = [&os, &permutationString, this](size_t idx) {
      auto keyString = permutationString.at(idx);
      const auto& key = toRdfLiteral(*getPermutedTriple().at(idx));
      os << keyString << " = \"" << key << "\"";
    };
    for (size_t i = 0; i < 3 - numVariables_; ++i) {
      addKey(i);
      os << ", ";
    }
  }
  // This is important to distinguish special from regular permutations.
  os << " on index " << permutation().onDiskBase();
  if (!additionalColumns_.empty()) {
    os << " Additional Columns: ";
    ad_utility::lazyStrJoin(&os, additionalColumns(), " ");
  }
  if (!constantColumns_.empty()) {
    os << " Constant Columns: ";
    ad_utility::lazyStrJoin(
        &os,
        constantColumns_ | ql::views::keys | ql::views::transform(&Id::getBits),
        " ");
  }

  os << " ";
  graphsToFilter_.format(os, &toRdfLiteral);

  if (varsToKeep_.has_value()) {
    os << " column subset ";
    ad_utility::lazyStrJoin(&os, getSubsetForStrippedColumns(), ",");
  }
  return std::move(os).str();
}

// _____________________________________________________________________________
bool IndexScan::resultDoesMatchCacheKey() const {
  return !scanSpecAndBlocksIsPrefiltered_;
}

// _____________________________________________________________________________
string IndexScan::getDescriptor() const {
  auto isNotStripped = [this](const Variable& var) {
    return !varsToKeep_.has_value() || varsToKeep_.value().contains(var);
  };
  auto triple = ::ranges::views::concat(ql::ranges::views::single(subject_),
                                        ql::ranges::views::single(predicate_),
                                        ql::ranges::views::single(object_));
  auto components = ::ranges::views::concat(
      // All IRIs/literals and non-stripped variables from the scan triple.
      triple | ql::views::filter([&isNotStripped](const TripleComponent& tc) {
        return !tc.isVariable() || isNotStripped(tc.getVariable());
      }) | ql::views::transform(&TripleComponent::toString),
      // All non-stripped additional variables and the variables of the
      // constant columns.
      additionalAndConstantVariables() | ql::views::filter(isNotStripped) |
          ql::views::transform(
              [](const auto& var) -> decltype(auto) { return var.name(); }));
  return absl::StrCat("IndexScan ", permutation().readableName(), " ",
                      absl::StrJoin(components.begin(), components.end(), " "));
}

// _____________________________________________________________________________
size_t IndexScan::getResultWidth() const {
  if (varsToKeep_.has_value()) {
    return varsToKeep_.value().size();
  }
  return numVariables_ + additionalVariables_.size() + constantColumns_.size();
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> IndexScan::variableAndGraphColumns() const {
  auto result = ad_utility::integerRange(ColumnIndex{numVariables_}) |
                ::ranges::to<qlm::vector>(allocator());
  for (size_t i = 0; i < additionalColumns_.size(); ++i) {
    if (additionalColumns_.at(i) == ADDITIONAL_COLUMN_GRAPH_ID) {
      result.push_back(numVariables_ + i);
    }
  }
  return result;
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> IndexScan::resultSortedOn() const {
  auto result = variableAndGraphColumns();

  // The full result of a scan of a view that is sorted by all its columns is
  // also sorted by the additional columns that directly follow the fourth
  // column of the view (which `variableAndGraphColumns` treats as the graph
  // column). Append these columns to `result`, stop at the first gap.
  //
  // NOTE: The additional columns are strictly increasing, so the first `i + 1`
  // of them are the fourth column and the `i` columns directly following it
  // iff `additionalColumns_[i]` is `ADDITIONAL_COLUMN_GRAPH_ID + i`. The fourth
  // column itself (`i == 0`) is already in `result`.
  auto view = permutation().materializedView();
  if (view != nullptr && view->isSortedOnAllColumns()) {
    for (size_t i = 0; i < additionalColumns_.size(); ++i) {
      if (additionalColumns_[i] != ADDITIONAL_COLUMN_GRAPH_ID + i) {
        break;
      }
      if (i > 0) {
        result.push_back(numVariables_ + i);
      }
    }
  }

  if (varsToKeep_.has_value()) {
    auto permutation = getSubsetForStrippedColumns();
    for (auto it = result.begin(); it != result.end(); ++it) {
      if (!ad_utility::contains(permutation, *it)) {
        result.erase(it, result.end());
        return result;
      }
    }
  }
  return result;
}

// _____________________________________________________________________________
bool IndexScan::isDistinctByImpl(
    ql::span<const ColumnIndex> distinctIndices) const {
  // Duplicate triples are removed during scanning, so the result contains every
  // matching triple (or quad, if a graph column is present) exactly once. Its
  // rows are therefore uniquely identified by the triple's variable columns
  // plus the graph column; all other (payload) columns, e.g. the `pattern`
  // column, are functionally determined by those. The scan is thus distinct wrt
  // `distinctIndices` iff `distinctIndices` is a superset of the identifying
  // columns. Note that it does not have to be equal to them: additional columns
  // in `distinctIndices` can only make two rows differ in more places, so they
  // never destroy distinctness. Conversely, a `distinctIndices` that misses
  // even one identifying column (e.g. `DISTINCT ?s` for `?s ?p ?o`) makes this
  // function return `false`, because the remaining columns may well repeat.
  //
  // Exception: For materialized views the deduplication during scanning is
  // deliberately deactivated (see the `MaterializedView` constructor), so a
  // view scan may well contain duplicate rows.
  if (permutation().permutationType() == Permutation::Type::MATERIALIZED_VIEW) {
    return false;
  }

  auto identifyingColumns = variableAndGraphColumns();

  // The identifying columns above refer to the unstripped result, so translate
  // them into the columns of the actual (possibly stripped) result. An
  // identifying column that was stripped away is not part of the result at all,
  // which makes the scan non-distinct: the columns that remain don't identify a
  // row uniquely.
  if (varsToKeep_.has_value()) {
    auto subset = getSubsetForStrippedColumns();
    for (ColumnIndex& col : identifyingColumns) {
      auto it = ql::ranges::find(subset, col);
      if (it == subset.end()) {
        return false;
      }
      col = it - subset.begin();
    }
  }

  return ql::ranges::all_of(identifyingColumns,
                            [&distinctIndices](ColumnIndex col) {
                              return ad_utility::contains(distinctIndices, col);
                            });
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
IndexScan::getUpdatedQueryExecutionTreeWithPrefilterApplied(
    const std::vector<PrefilterVariablePair>& prefilterVariablePairs) const {
  // Get the variable by which this `IndexScan` is sorted, and its
  // corresponding column index, if prefiltering is possible at all.
  auto sortedVarAndColIndex =
      getSortedVariableAndMetadataColumnIndexIfBlocksCanBeRestricted();
  if (!sortedVarAndColIndex.has_value()) {
    return std::nullopt;
  }

  // Return a new `IndexScan` with updated `scanSpecAndBlocks_`, by
  // intersecting its block ranges with the block ranges from the applicable
  // prefilter.
  const auto& [sortedVar, colIndex] = sortedVarAndColIndex.value();
  auto it =
      ql::ranges::find(prefilterVariablePairs, sortedVar, ad_utility::second);
  if (it == prefilterVariablePairs.end()) {
    // No prefilter applies.
    return std::nullopt;
  }

  // The freshly computed (not yet prefiltered) block metadata of this scan
  // consists of one contiguous range per chunk of the augmented metadata
  // (see `LocatedTriplesPerBlock::getAugmentedMetadata`). The current block
  // metadata (possibly prefiltered before) consists of sub-ranges of these
  // fresh ranges, in the same order.
  const auto& currentRanges = scanSpecAndBlocks_.blockMetadata_;
  auto currentIt = currentRanges.begin();
  auto isSubrangeOf = [](const BlockMetadataRange& sub,
                         const BlockMetadataRange& range) {
    // `std::less` gives a total order also for iterators into different
    // chunks, where the built-in `<` is unspecified.
    return !std::less<>{}(sub.begin(), range.begin()) &&
           !std::less<>{}(range.end(), sub.end());
  };

  // Evaluate the prefilter on each fresh range and intersect the result with
  // the current ranges inside it. Evaluating per range is conservative (it
  // yields a superset of the relevant blocks). Intersecting only ranges from
  // the same chunk matters, because `getIntersectionOfBlockRanges` compares
  // iterators, which is only meaningful within one contiguous chunk.
  BlockMetadataRanges blockMetadataRanges;
  for (const BlockMetadataRange& freshRange :
       getScanSpecAndBlocks().blockMetadata_) {
    BlockMetadataRanges currentRangesInFreshRange;
    while (currentIt != currentRanges.end() &&
           isSubrangeOf(*currentIt, freshRange)) {
      currentRangesInFreshRange.push_back(*currentIt);
      ++currentIt;
    }
    if (currentRangesInFreshRange.empty()) {
      continue;
    }
    ql::ranges::move(
        prefilterExpressions::detail::logicalOps::getIntersectionOfBlockRanges(
            it->first->evaluate(
                getIndex(),
                BlockMetadataSpan{freshRange.begin(), freshRange.end()},
                colIndex),
            currentRangesInFreshRange),
        std::back_inserter(blockMetadataRanges));
  }
  AD_CORRECTNESS_CHECK(currentIt == currentRanges.end());

  auto copy = makeCopyWithPrefilteredScanSpecAndBlocks(
      {scanSpecAndBlocks_.scanSpec_, blockMetadataRanges});

  // A geo rectangle can only prune whole blocks here (and for `GeoPoint`s
  // only by latitude), so also drop the remaining rows outside the
  // rectangle one by one, before any operation above the scan sees them.
  if (const auto* geoRectangle =
          dynamic_cast<const prefilterExpressions::GeoRectangleExpression*>(
              it->first.get())) {
    auto geometryColumn = copy->getVariableColumn(sortedVar);
    return ad_utility::makeExecutionTree<GeoRectangleRowFilter>(
        getExecutionContext(), std::move(copy), geometryColumn,
        geoRectangle->rectangle());
  }
  return copy;
}

// _____________________________________________________________________________
VariableToColumnMap IndexScan::computeVariableToColumnMap() const {
  VariableToColumnMap variableToColumnMap{allocator()};
  auto isContained = [&](const Variable& var) {
    return !varsToKeep_.has_value() || varsToKeep_.value().contains(var);
  };
  // Add each variable at the next result column, with the undef status of the
  // permutation column it is read from.
  ColumnIndex nextColIdx = 0;
  forEachVariableAndPermutationColumn([&](const Variable& var,
                                          ColumnIndex permutationColIdx) {
    if (isContained(var)) {
      variableToColumnMap[var] = {
          nextColIdx, permutation().getColumnUndefStatus(permutationColIdx)};
      ++nextColIdx;
    }
  });

  // Add the constant columns (they come last and are always defined).
  for (const auto& var : constantColumns_ | ql::views::values) {
    if (isContained(var)) {
      variableToColumnMap[var] = makeAlwaysDefinedColumn(nextColIdx);
      ++nextColIdx;
    }
  }
  return variableToColumnMap;
}

// Turn the sorted, unique `indices` into `blocks` into ranges, merging
// adjacent blocks.
static BlockMetadataRanges getRangesOfSelectedBlocks(
    const std::vector<BlockMetadataIt>& blocks,
    const std::vector<size_t>& indices) {
  AD_CONTRACT_CHECK(ql::ranges::is_sorted(indices) &&
                    ql::ranges::adjacent_find(indices) == indices.end());
  BlockMetadataRanges ranges;
  for (size_t index : indices) {
    AD_CONTRACT_CHECK(index < blocks.size());
    auto it = blocks[index];
    if (!ranges.empty() && ranges.back().end() == it) {
      ranges.back() = BlockMetadataRange{ranges.back().begin(), it + 1};
    } else {
      ranges.emplace_back(it, it + 1);
    }
  }
  return ranges;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
IndexScan::makeCopyWithSelectedBlocks(BlockSelector selectBlocks) const {
  auto sortedVarAndColIndex =
      getSortedVariableAndMetadataColumnIndexIfBlocksCanBeRestricted();
  if (!sortedVarAndColIndex.has_value()) {
    return std::nullopt;
  }
  const size_t colIdx = sortedVarAndColIndex.value().second;
  // The bounds of the scan result, which also tell whether it is empty.
  auto metadataAndBlocks = getMetadataForScan();
  if (!metadataAndBlocks.has_value()) {
    return std::nullopt;
  }

  // Describe each block for the selector, and keep its iterator to turn the
  // selection back into ranges.
  const auto& scanSpec = scanSpecAndBlocks_.scanSpec_;
  const auto& locatedTriples =
      permutation().getLocatedTriplesForPermutation(locatedTriplesState());
  const auto& bounds = metadataAndBlocks.value().firstAndLastTriple_;
  BlocksOfSortedVariable blocksOfSortedVariable{
      bounds.firstTriple_.getId(colIdx), bounds.lastTriple_.getId(colIdx), {}};
  std::vector<BlockMetadataIt> iterators;
  for (const auto& range : scanSpecAndBlocks_.blockMetadata_) {
    for (auto it = range.begin(); it != range.end(); ++it) {
      blocksOfSortedVariable.blocks_.push_back(
          {it->firstTriple_.getId(colIdx), it->lastTriple_.getId(colIdx),
           CompressedRelationReader::getNumRowsLowerBound(scanSpec, *it,
                                                          locatedTriples),
           CompressedRelationReader::isBlockCompletelyInScan(scanSpec, *it)});
      iterators.push_back(it);
    }
  }

  auto selected = selectBlocks(blocksOfSortedVariable);
  if (!selected.has_value()) {
    return std::nullopt;
  }
  return makeCopyWithPrefilteredScanSpecAndBlocks(
      {scanSpec, getRangesOfSelectedBlocks(iterators, selected.value())});
}

//______________________________________________________________________________
std::shared_ptr<QueryExecutionTree>
IndexScan::makeCopyWithPrefilteredScanSpecAndBlocks(
    ScanSpecAndBlocks scanSpecAndBlocks) const {
  // Make a (cheap) copy of this `IndexScan`. The size estimates (last two
  // args) are computed next, so just set them to dummy values in this call.
  auto copy = ad_utility::makeExecutionTree<IndexScan>(
      getExecutionContext(), permutation_, locatedTriplesSharedState_, subject_,
      predicate_, object_, additionalColumns_, additionalVariables_,
      constantColumns_, graphsToFilter_, std::move(scanSpecAndBlocks), true,
      varsToKeep_, false, size_t{0});

  // Compute the size estimate for the prefiltered `scanSpecAndBlocks`.
  //
  // NOTE: This function is only called when prefiltering actually happened.
  // The code in this functions avoids that the size estimate is computed
  // twice, as it happened in a previous implementation.
  auto indexScan =
      std::dynamic_pointer_cast<IndexScan>(copy->getRootOperation());
  AD_CORRECTNESS_CHECK(indexScan != nullptr);
  std::tie(indexScan->sizeEstimateIsExact_, indexScan->sizeEstimate_) =
      indexScan->computeSizeEstimate();
  // Remember the row total of the unprefiltered blocks for runtime
  // statistics (e.g. the geo prefilter funnel of the spatial join). If this
  // scan is itself already a prefiltered copy (e.g. a plan-time prefiltered
  // scan that is prefiltered again at runtime), keep the row total of the
  // original, completely unprefiltered scan. The size estimate of the
  // unprefiltered scan is that total (up to the rows of neighboring relations
  // in its first and last block), and unlike a loop over all blocks it is
  // O(1) for a relation with its own metadata entry.
  indexScan->numBlockRowsBeforePrefilter_ =
      numBlockRowsBeforePrefilter_.value_or(sizeEstimate_);
  return copy;
}

// _____________________________________________________________________________
Result::LazyResult IndexScan::chunkedIndexScan() const {
  return Result::LazyResult{ad_utility::CachingTransformInputRange(
      getLazyScan(), [allocator = allocator()](auto& table) {
        return Result::IdTableVocabPair{std::move(table),
                                        LocalVocab{allocator}};
      })};
}

// _____________________________________________________________________________
IdTable IndexScan::materializedIndexScan() const {
  IdTable idTable = permutation().scan(
      scanSpecAndBlocks_, additionalColumns(), cancellationHandle(),
      locatedTriplesState(), executor(), getLimitOffset(),
      getSubsetOfPermutationColumns());
  AD_LOG_DEBUG << "IndexScan result computation done.\n";
  checkCancellation();
  makeAppendConstantColumns()(idTable);
  AD_CORRECTNESS_CHECK(idTable.numColumns() == getResultWidth());
  return idTable;
}

// _____________________________________________________________________________
Result IndexScan::computeResult(bool requestLaziness) {
  AD_LOG_DEBUG << "IndexScan result computation...\n";
  if (requestLaziness) {
    return {chunkedIndexScan(), resultSortedOn()};
  }
  return {materializedIndexScan(), getResultSortedOn(),
          LocalVocab{allocator()}};
}

// _____________________________________________________________________________
const Permutation& IndexScan::permutation() const {
  AD_CONTRACT_CHECK(permutation_ != nullptr);
  return *permutation_;
}

// _____________________________________________________________________________
const LocatedTriplesState& IndexScan::locatedTriplesState() const {
  AD_CONTRACT_CHECK(locatedTriplesSharedState_ != nullptr);
  return *locatedTriplesSharedState_;
}

// _____________________________________________________________________________
std::pair<bool, size_t> IndexScan::computeSizeEstimate() const {
  AD_CORRECTNESS_CHECK(_executionContext);

  // The general case: sum up the size estimates for each block.
  //
  // NOTE: Starting from C++20, we could use `std::midpoint` to compute the
  // mean of `lower` and `upper` in a safe way.
  auto sumOfBlockEstimates = [this]() -> std::pair<bool, size_t> {
    auto [lower, upper] = permutation().getSizeEstimateForScan(
        scanSpecAndBlocks_, locatedTriplesState());
    size_t sizeEstimate = lower + (upper - lower) / 2;

    // For a scan with two fixed columns (think `<s> <p> ?o` in the PSO
    // permutation), the estimate is at most the average number of rows per
    // value of the second column in the relation of the first column (in the
    // example: the average number of objects per subject of `<p>`).
    //
    // NOTE: This only applies if no block lies completely in the scan. Then
    // the blocks only say that the result is a part of them, and the estimate
    // from above is a fixed fraction of their size, whatever the relation (see
    // `small-index-scan-size-estimate-divisor`). The multiplicity is only used
    // if it is stored in the per-relation metadata, because computing it for a
    // small relation reads its block.
    if (auto multiplicity = col1MultiplicityIfNoBlockIsCompletelyInScan()) {
      auto rowsPerValue =
          static_cast<size_t>(std::ceil(std::max(1.0f, multiplicity.value())));
      if (rowsPerValue < sizeEstimate) {
        return {false, rowsPerValue};
      }
    }
    return {lower == upper, sizeEstimate};
  };

  // For a full index scan (think `?s ?p ?o`), simply use the total number
  // of triples in the selected permutation (from the permutation's metadata) as
  // estimate. Note that this is not always the same as the index' number of
  // triples, because the permutation could be a materialized view. See the
  // comment before the declaration of this function for details.
  if (numVariables() == 3 && !scanSpecAndBlocksIsPrefiltered_) {
    return {false, permutation().numTriples()};
  }

  // For a scan with a fixed first column and two variables (think `?s <p> ?o`
  // in the PSO permutation), the number of rows is stored in the per-relation
  // metadata, if the relation is large enough to have such an entry. Use it,
  // as summing up the block sizes is linear in the number of blocks of the
  // relation, which can be large. If a block of the relation has located
  // triples, the estimate is the same, but marked as inexact. This is also
  // what the general case computes, because it counts the located triples of a
  // block as inserted and as deleted at the same time (see
  // `LocatedTriplesPerBlock::numTriples`). A prefiltered scan subtracts the
  // rows of the dropped blocks, see `sizeEstimateFromDroppedBlocks`. Small
  // relations that share a block with other relations (and hence have no
  // metadata entry) use the general case.
  if (numVariables() != 2) {
    return sumOfBlockEstimates();
  }
  const auto& col0Id = scanSpecAndBlocks_.scanSpec_.col0Id();
  AD_CORRECTNESS_CHECK(col0Id.has_value());
  auto metadata = permutation().metaData().getMetaDataIfPresent(*col0Id);
  if (!metadata.has_value()) {
    return sumOfBlockEstimates();
  }
  if (scanSpecAndBlocksIsPrefiltered_) {
    auto estimate = sizeEstimateFromDroppedBlocks(*metadata);
    return estimate.has_value() ? estimate.value() : sumOfBlockEstimates();
  }
  const auto& blocks = scanSpecAndBlocks_.getBlockMetadataView();
  AD_CORRECTNESS_CHECK(ql::ranges::begin(blocks) != ql::ranges::end(blocks));
  size_t firstBlockIndex = ql::ranges::begin(blocks)->blockIndex_;
  size_t lastBlockIndex = std::prev(ql::ranges::end(blocks))->blockIndex_;
  bool hasLocatedTriples =
      permutation()
          .getLocatedTriplesForPermutation(locatedTriplesState())
          .containsLocatedTriplesInBlockRange(firstBlockIndex, lastBlockIndex);
  return {!hasLocatedTriples, metadata->numRows_};
}

// _____________________________________________________________________________
std::optional<std::pair<bool, size_t>> IndexScan::sizeEstimateFromDroppedBlocks(
    const CompressedRelationMetadata& metadata) const {
  // All blocks of the relation, and the ranges of them that were kept.
  //
  // NOTE: After an update, the block metadata consists of several contiguous
  // chunks (see `LocatedTriplesPerBlock::getAugmentedMetadata`). The pointer
  // arithmetic below needs the blocks of the relation in one chunk, otherwise
  // the caller sums the kept blocks.
  auto allBlockRanges = getScanSpecAndBlocks().blockMetadata_;
  if (allBlockRanges.size() != 1) {
    return std::nullopt;
  }
  BlockMetadataSpan allBlocks{allBlockRanges.front().begin(),
                              allBlockRanges.front().end()};
  const auto& keptRanges = scanSpecAndBlocks_.blockMetadata_;
  size_t numKept = scanSpecAndBlocks_.sizeBlockMetadata_;
  AD_CORRECTNESS_CHECK(!allBlocks.empty());
  if (numKept == 0 || allBlocks.size() - numKept >= numKept) {
    return std::nullopt;
  }
  bool hasLocatedTriples =
      permutation()
          .getLocatedTriplesForPermutation(locatedTriplesState())
          .containsLocatedTriplesInBlockRange(allBlocks.front().blockIndex_,
                                              allBlocks.back().blockIndex_);
  // Subtract the rows of the dropped blocks (the gaps before, between, and
  // after the kept ranges). A relation with a metadata entry is stored in
  // blocks of its own (see `CompressedRelationMetadata`), so without updates
  // the result is the exact size. Updates are ignored, like for the scan of a
  // relation that is not prefiltered.
  size_t rows = metadata.numRows_;
  auto dropBlocksBefore = [&rows, &metadata, hasLocatedTriples](
                              const CompressedBlockMetadata* it,
                              const CompressedBlockMetadata* until) {
    for (; it != until; ++it) {
      // Updates can extend the first and last triple of a block to triples of
      // neighboring relations, see `updateAugmentedMetadata`.
      AD_EXPENSIVE_CHECK(hasLocatedTriples ||
                         (it->firstTriple_.col0Id_ == metadata.col0Id_ &&
                          it->lastTriple_.col0Id_ == metadata.col0Id_));
      rows -= std::min(rows, it->numRows_);
    }
  };
  // Walk with pointers, because `allBlocks` and the kept ranges are different
  // spans, and comparing iterators of different spans is undefined (and fails
  // with checked iterators), while the pointers all point into the same array.
  const CompressedBlockMetadata* next = allBlocks.data();
  for (const auto& range : keptRanges) {
    // `ql::to_address` may dereference its argument, so it must not be applied
    // to an end iterator. `getRelevantBlocks` stores no empty ranges.
    AD_CORRECTNESS_CHECK(!range.empty());
    const CompressedBlockMetadata* rangeBegin = ql::to_address(range.begin());
    dropBlocksBefore(next, rangeBegin);
    next = rangeBegin + range.size();
  }
  dropBlocksBefore(next, allBlocks.data() + allBlocks.size());
  return std::pair{!hasLocatedTriples, rows};
}

// _____________________________________________________________________________
std::optional<float> IndexScan::col1MultiplicityIfNoBlockIsCompletelyInScan()
    const {
  if (numVariables() != 1) {
    return std::nullopt;
  }

  // With three or more blocks, all but the first and the last one lie
  // completely in the scan.
  const auto& scanSpec = scanSpecAndBlocks_.scanSpec_;
  if (scanSpecAndBlocks_.sizeBlockMetadata_ > 2 ||
      ql::ranges::any_of(
          scanSpecAndBlocks_.getBlockMetadataView(),
          [&scanSpec](const auto& block) {
            return CompressedRelationReader::isBlockCompletelyInScan(scanSpec,
                                                                     block);
          })) {
    return std::nullopt;
  }

  const auto& col0Id = scanSpec.col0Id();
  AD_CORRECTNESS_CHECK(col0Id.has_value());
  auto metadata = permutation().metaData().getMetaDataIfPresent(*col0Id);
  if (!metadata.has_value()) {
    return std::nullopt;
  }
  return metadata->getCol1Multiplicity();
}

// _____________________________________________________________________________
size_t IndexScan::getExactSize() const {
  AD_CORRECTNESS_CHECK(_executionContext);
  return permutation().getResultSizeOfScan(
      scanSpecAndBlocks_, locatedTriplesState(), cancellationHandle());
}

// _____________________________________________________________________________
size_t IndexScan::getCostEstimate() {
  // If we have a limit present, we only have to read the first
  // `limit + offset` elements.
  return getLimitOffset().upperBound(getSizeEstimateBeforeLimit());
}

// _____________________________________________________________________________
std::vector<float> IndexScan::computeMultiplicitiesForIndex() const {
  const auto& idx = getIndex();
  std::vector<float> result;
  if (numVariables_ == 1) {
    // There are no duplicate triples in RDF and two elements are fixed.
    result = {1.0f};
  } else if (numVariables_ == 2) {
    result = idx.getMultiplicities(*getPermutedTriple()[0], permutation(),
                                   locatedTriplesState());
  } else if (numVariables_ == 3) {
    result = idx.getMultiplicities(permutation());
  }
  result.resize(result.size() + additionalColumns_.size(), 1.0f);
  return result;
}

// _____________________________________________________________________________
std::vector<float> IndexScan::computeMultiplicitiesForView(
    const MaterializedView& view) const {
  // View statistics differ from the index statistics (duplicate rows, data in
  // additional columns), so estimate a column's multiplicity as the number of
  // rows of the scan divided by its number of distinct values in the view.
  auto numRows = static_cast<float>(sizeEstimate_);

  // With a fixed first column, the relation metadata has the exact number of
  // rows and the exact multiplicity of the second column. Use the exact number
  // of rows, unless the scan is prefiltered (then it has fewer rows than the
  // relation, so use its size estimate, which for a small relation can still
  // exceed the relation). Only for a small relation (computed on demand) is
  // the third column's multiplicity also exact, the stored one of a large
  // relation is a copy of the second's.
  //
  // NOTE: The size estimate of a small relation (one that shares its block
  // with other relations) is a fixed fraction of the block size (see
  // `small-index-scan-size-estimate-divisor`) and can be much smaller than the
  // relation.
  std::optional<CompressedRelationMetadata> relation;
  bool isSmallRelation = false;
  if (numVariables_ == 2) {
    Id col0Id = scanSpecAndBlocks_.scanSpec_.col0Id().value();
    isSmallRelation =
        !permutation().metaData().getMetaDataIfPresent(col0Id).has_value();
    relation = permutation().getMetadata(col0Id, locatedTriplesState());
    // No metadata means that the relation (and thus the scan) is empty.
    if (!relation.has_value()) {
      numRows = 0.0f;
    } else if (scanSpecAndBlocksIsPrefiltered_) {
      numRows =
          std::min(numRows, static_cast<float>(relation.value().numRows_));
    } else {
      numRows = static_cast<float>(relation.value().numRows_);
    }
  }

  auto multiplicity = [&](ColumnIndex col) {
    if (relation.has_value() && col == 1) {
      return relation.value().getCol1Multiplicity();
    }
    if (relation.has_value() && col == 2 && isSmallRelation) {
      return relation.value().getCol2Multiplicity();
    }
    auto numDistinct = view.numDistinct(col).value_or(0);
    return numDistinct == 0
               ? 1.0f
               : std::max(1.0f, numRows / static_cast<float>(numDistinct));
  };

  // The (unstripped) result consists of the last `numVariables_` of the first
  // three columns of the view, followed by the additional columns.
  std::vector<float> result;
  for (ColumnIndex col = 3 - numVariables_; col < 3; ++col) {
    result.push_back(multiplicity(col));
  }
  ql::ranges::transform(additionalColumns_, std::back_inserter(result),
                        multiplicity);
  return result;
}

// _____________________________________________________________________________
void IndexScan::determineMultiplicities() {
  auto view = permutation().materializedView();
  multiplicity_ = view != nullptr ? computeMultiplicitiesForView(*view)
                                  : computeMultiplicitiesForIndex();

  // Add the multiplicities of the constant columns (each contains the same
  // value in every row).
  multiplicity_.resize(multiplicity_.size() + constantColumns_.size(),
                       std::max(1.0f, static_cast<float>(sizeEstimate_)));

  if (varsToKeep_.has_value()) {
    std::vector<float> actualMultiplicites;
    for (size_t column : getSubsetForStrippedColumns()) {
      actualMultiplicites.push_back(multiplicity_.at(column));
    }
    multiplicity_ = std::move(actualMultiplicites);
  }
  AD_CONTRACT_CHECK(multiplicity_.size() == getResultWidth());
}

// _____________________________________________________________________________
std::array<const TripleComponent* const, 3> IndexScan::getPermutedTriple()
    const {
  std::array<const TripleComponent* const, 3> triple{&subject_, &predicate_,
                                                     &object_};
  // TODO<joka921> This place has to be changed once we have a permutation
  // that is primarily sorted by G (the graph id).
  return permutation().keyOrder().permuteTriple(triple);
}

// _____________________________________________________________________________
ScanSpecification IndexScan::getScanSpecification() const {
  const IndexImpl& index = getIndex().getImpl();
  return getScanSpecificationTc().toScanSpecification(index);
}

// _____________________________________________________________________________
ScanSpecificationAsTripleComponent IndexScan::getScanSpecificationTc() const {
  auto permutedTriple = getPermutedTriple();
  return {*permutedTriple[0], *permutedTriple[1], *permutedTriple[2],
          graphsToFilter_};
}

// _____________________________________________________________________________
std::optional<std::pair<Variable, ColumnIndex>>
IndexScan::getSortedVariableAndMetadataColumnIndexForPrefiltering() const {
  if (numVariables_ < 1) {
    return std::nullopt;
  }
  const auto& permutedTriple = getPermutedTriple();
  size_t colIdx = 3 - numVariables_;
  const auto& tripleComp = permutedTriple.at(colIdx);
  AD_CORRECTNESS_CHECK(tripleComp->isVariable());
  return std::make_pair(tripleComp->getVariable(), colIdx);
}

// _____________________________________________________________________________
std::optional<std::pair<Variable, ColumnIndex>>
IndexScan::getSortedVariableAndMetadataColumnIndexIfBlocksCanBeRestricted()
    const {
  if (!getLimitOffset().isUnconstrained() ||
      scanSpecAndBlocks_.sizeBlockMetadata_ == 0) {
    return std::nullopt;
  }
  return getSortedVariableAndMetadataColumnIndexForPrefiltering();
}

// ___________________________________________________________________________
Permutation::ScanSpecAndBlocks IndexScan::getScanSpecAndBlocks() const {
  return permutation().getScanSpecAndBlocks(getScanSpecification(),
                                            locatedTriplesState());
}

// _____________________________________________________________________________
CompressedRelationReader::IdTableGeneratorInputRange IndexScan::getLazyScan(
    std::optional<std::vector<CompressedBlockMetadata>> blocks) const {
  // If there is a LIMIT or OFFSET clause that constrains the scan
  // (which can happen with an explicit subquery), we cannot use the prefiltered
  // blocks, as we currently have no mechanism to include limits and offsets
  // into the prefiltering (`std::nullopt` means `scan all blocks`).
  auto filteredBlocks =
      getLimitOffset().isUnconstrained() ? std::move(blocks) : std::nullopt;
  auto lazyScanOfPermutation = permutation().lazyScan(
      scanSpecAndBlocks_, filteredBlocks, additionalColumns(),
      cancellationHandle(), locatedTriplesState(), executor(), getLimitOffset(),
      getSubsetOfPermutationColumns());

  return CompressedRelationReader::IdTableGeneratorInputRange{
      ad_utility::CachingTransformInputRange{
          std::move(lazyScanOfPermutation),
          [appendConstantColumns =
               makeAppendConstantColumns()](IdTable& block) {
            appendConstantColumns(block);
            return std::move(block);
          },
          ql::type_identity<LazyScanMetadata>{}}};
}

// _____________________________________________________________________________
std::optional<Permutation::MetadataAndBlocks> IndexScan::getMetadataForScan()
    const {
  return permutation().getMetadataAndBlocks(scanSpecAndBlocks_,
                                            locatedTriplesState());
}

// _____________________________________________________________________________
std::array<CompressedRelationReader::IdTableGeneratorInputRange, 2>
IndexScan::lazyScanForJoinOfTwoScans(const IndexScan& s1, const IndexScan& s2) {
  AD_CONTRACT_CHECK(s1.numVariables_ <= 3 && s2.numVariables_ <= 3);
  AD_CONTRACT_CHECK(s1.numVariables_ >= 1 && s2.numVariables_ >= 1);
  // This function only works for single column joins. This means that the first
  // variable of both scans must be equal, but all other variables of the scans
  // (if present) must be different.
  const auto& getFirstVariable = [](const IndexScan& scan) {
    auto numVars = scan.numVariables();
    AD_CORRECTNESS_CHECK(numVars <= 3);
    size_t indexOfFirstVar = 3 - numVars;
    ad_utility::HashSet<Variable> otherVars;
    auto addOtherVar = [&otherVars, &scan](const Variable& el) {
      // Variables that get stripped immediately by `scan` should not be
      // taken into account as they are not part of the result (and will not
      // be joined on).
      if (!scan.varsToKeep_.has_value() ||
          scan.varsToKeep_.value().contains(el)) {
        otherVars.insert(el);
      }
    };
    for (size_t i = indexOfFirstVar + 1; i < 3; ++i) {
      const auto& el = *scan.getPermutedTriple()[i];
      if (el.isVariable()) {
        addOtherVar(el.getVariable());
      }
    }
    for (const auto& var : scan.additionalAndConstantVariables()) {
      addOtherVar(var);
    }
    return std::pair{*scan.getPermutedTriple()[3 - numVars],
                     std::move(otherVars)};
  };

  auto [first1, other1] = getFirstVariable(s1);
  auto [first2, other2] = getFirstVariable(s2);
  AD_CONTRACT_CHECK(first1 == first2);

  size_t numTotal = other1.size() + other2.size();
  for (auto& var : other1) {
    other2.insert(var);
  }
  AD_CONTRACT_CHECK(other2.size() == numTotal,
                    "The two IndexScans for a lazy single-column join have "
                    "more than one column in common.");

  auto metaBlocks1 = s1.getMetadataForScan();
  auto metaBlocks2 = s2.getMetadataForScan();

  if (!metaBlocks1.has_value() || !metaBlocks2.has_value()) {
    return {{}};
  }
  auto [blocks1, blocks2] = CompressedRelationReader::getBlocksForJoin(
      metaBlocks1.value(), metaBlocks2.value());

  std::array result{s1.getLazyScan(blocks1), s2.getLazyScan(blocks2)};
  result[0].details().numBlocksAll_ = metaBlocks1.value().sizeBlockMetadata_;
  result[1].details().numBlocksAll_ = metaBlocks2.value().sizeBlockMetadata_;
  return result;
}

// _____________________________________________________________________________
CompressedRelationReader::IdTableGeneratorInputRange
IndexScan::lazyScanForJoinOfColumnWithScan(ConstIdColumnRef joinColumn) const {
  AD_EXPENSIVE_CHECK(ql::ranges::is_sorted(joinColumn));
  AD_CORRECTNESS_CHECK(numVariables_ <= 3 && numVariables_ > 0);

  auto metaBlocks = getMetadataForScan();
  if (!metaBlocks.has_value() || joinColumn.empty()) {
    return {};
  }
  auto matchingBlocks =
      [&]() -> std::optional<std::vector<CompressedBlockMetadata>> {
    bool hasUndef = joinColumn.front().isUndefined();
    if (hasUndef) {
      return std::nullopt;
    }
    auto blocks = CompressedRelationReader::getBlocksForJoin(
        joinColumn, metaBlocks.value());
    return std::move(blocks.matchingBlocks_);
  }();
  auto result = getLazyScan(std::move(matchingBlocks));
  result.details().numBlocksAll_ = metaBlocks.value().sizeBlockMetadata_;
  return result;
}

// _____________________________________________________________________________
void IndexScan::updateRuntimeInfoForLazyScan(
    const LazyScanMetadata& metadata,
    RuntimeInformation::SendPriority sendPriority) {
  auto& rti = runtimeInfo();
  rti.status_ = RuntimeInformation::Status::lazilyMaterializedInProgress;
  rti.numRows_ = metadata.numElementsYielded_;
  rti.totalTime_ = metadata.blockingTime_;
  rti.addDetail("num-blocks-read", metadata.numBlocksRead_);
  rti.addDetail("num-blocks-all", metadata.numBlocksAll_);
  rti.addDetail("num-elements-read", metadata.numElementsRead_);

  // Add more details, but only if the respective value is non-zero.
  auto updateIfPositive = [&rti](const auto& value, const std::string& key) {
    if (value > 0) {
      rti.addDetail(key, value);
    }
  };
  updateIfPositive(metadata.numBlocksSkippedBecauseOfGraph_,
                   "num-blocks-skipped-graph");
  updateIfPositive(metadata.numBlocksPostprocessed_,
                   "num-blocks-postprocessed");
  updateIfPositive(metadata.numBlocksWithUpdate_, "num-blocks-with-update");
  signalQueryUpdate(sendPriority);
}

// Store a Generator and its corresponding iterator as well as unconsumed values
// resulting from the generator.
struct IndexScan::SharedGeneratorState {
  // The generator that yields the tables to be joined with the index scan.
  Result::LazyResult generator_;
  // The column index of the join column in the tables yielded by the generator.
  ColumnIndex joinColumn_;
  // Metadata and blocks of this index scan.
  Permutation::MetadataAndBlocks metaBlocks_;
  // If true, filter the join side (skip non-matching inputs). If false, pass
  // through all inputs even if they don't match any blocks.
  bool filterJoinSide_ = true;
  // The iterator of the generator that is currently being consumed.
  std::optional<Result::LazyResult::iterator> iterator_ = std::nullopt;
  // Values returned by the generator that have not been re-yielded yet.
  // Typically we expect only 3 or less values to be prefetched (this is an
  // implementation detail of `BlockZipperJoinImpl`).
  using PrefetchStorage = absl::InlinedVector<Result::IdTableVocabPair, 3>;
  PrefetchStorage prefetchedValues_{};
  // Metadata of blocks that still need to be read.
  std::vector<CompressedBlockMetadata> pendingBlocks_{};
  // The join column entry in the last block that has already been fetched.
  std::optional<Id> lastEntryInBlocks_ = std::nullopt;
  // Indicates if the generator has yielded any undefined values.
  bool hasUndef_ = false;
  // Indicates if the generator has been fully consumed.

  // Note: If the scan side is completely exhausted, we still might see
  // matching blocks from the join side that match a previously yielded block
  // from the scan side, hence the necessity of the `ScanExhausted` status.
  enum struct Status { Running, ScanSideExhausted, BothSidesExhausted };
  Status status_ = Status::Running;

  // Advance the `iterator` to the next non-empty table. Set `hasUndef_` to true
  // if the first table is undefined. Also set `status_` to `Exhausted` if the
  // generator has been fully consumed.
  void advanceInputToNextNonEmptyTable() {
    bool firstStep = !iterator_.has_value();
    if (iterator_.has_value()) {
      ++iterator_.value();
    } else {
      iterator_ = generator_.begin();
    }
    auto& iterator = iterator_.value();
    iterator = ql::ranges::find_if(
        iterator, generator_.end(),
        [](const auto& pair) { return !pair.idTable_.empty(); });
    bool foundNonEmptyTable = iterator_ != generator_.end();
    if (!foundNonEmptyTable) {
      status_ = Status::BothSidesExhausted;
    }
    // Set the undef flag if the first table is undefined.
    if (firstStep) {
      hasUndef_ = foundNonEmptyTable &&
                  iterator->idTable_.at(0, joinColumn_).isUndefined();
    }
  }

  // If (in the case of the join side not being filtered), the buffer for tables
  // from the join side grows too large, find a dummy block (a block from the
  // index scan, that might match nothing on the join side) to the result. This
  // is used in `fetch()` to enforce the invariant, that it always returns with
  // nonempty next values for both the join and scan side.
  void pushDummyBlockIfBufferTooLarge() {
    constexpr int maxBufferSize = 5;
    if (prefetchedValues_.size() <= maxBufferSize) {
      return;
    }
    // Find the last value in the join column of the last prefetched table.
    const auto& lastPrefetched = prefetchedValues_.back();
    auto lastJoinColumn = lastPrefetched.idTable_.getColumn(joinColumn_);
    AD_CORRECTNESS_CHECK(!lastJoinColumn.empty());
    Id lastValue = lastJoinColumn.back();
    const auto& metaBlockView = metaBlocks_.getBlockMetadataView();

    // If there are no more blocks left in the index scan, we can't push a
    // dummy block. This should never happen, as `pushDummyBlock...` is never
    // called under these conditions.
    AD_CORRECTNESS_CHECK(!ql::ranges::empty(metaBlockView));

    const auto& block = *metaBlockView.begin();
    AD_CORRECTNESS_CHECK(CompressedRelationReader::getRelevantIdFromTriple(
                             block.firstTriple_, metaBlocks_) > lastValue);
    // Found a suitable block, add it to pendingBlocks.
    pendingBlocks_.push_back(block);
    lastEntryInBlocks_ = CompressedRelationReader::getRelevantIdFromTriple(
        block.lastTriple_, metaBlocks_);
    metaBlocks_.removePrefix(1);
  }

  // Consume the next non-empty table from the generator and calculate the next
  // matching blocks from the index scan. This function guarantees that after
  // it returns, both `prefetchedValues` and `pendingBlocks` contain at least
  // one element.
  void fetch() {
    while (prefetchedValues_.empty() ||
           (pendingBlocks_.empty() && status_ == Status::Running)) {
      advanceInputToNextNonEmptyTable();
      if (status_ == Status::BothSidesExhausted) {
        return;
      }
      auto& idTable = iterator_.value()->idTable_;
      auto joinColumn = idTable.getColumn(joinColumn_);
      AD_EXPENSIVE_CHECK(ql::ranges::is_sorted(joinColumn));
      AD_CORRECTNESS_CHECK(!joinColumn.empty());
      // Skip processing for undef case, it will be handled differently
      if (hasUndef_) {
        return;
      }
      AD_CORRECTNESS_CHECK(!joinColumn[0].isUndefined());
      auto [newBlocks, numBlocksCompletelyHandled] =
          CompressedRelationReader::getBlocksForJoin(joinColumn, metaBlocks_);
      // The first `numBlocksCompletelyHandled` are either contained in
      // `newBlocks` or can never match any entry that is larger than the
      // entries in `joinColumn` and thus can be ignored from now on.
      metaBlocks_.removePrefix(numBlocksCompletelyHandled);

      const bool newBlockWasFound = !newBlocks.empty();
      const bool joinColumnMatchesPreviouslyYieldedBlock =
          joinColumn[0] <= lastEntryInBlocks_.value_or(Id::makeUndefined());

      bool joinSideMatches =
          newBlockWasFound || joinColumnMatchesPreviouslyYieldedBlock;
      bool joinSideBlockWillBeYielded = !filterJoinSide_ || joinSideMatches;
      bool scanSideExhausted = metaBlocks_.blockMetadata_.empty();

      if (newBlockWasFound) {
        lastEntryInBlocks_ = CompressedRelationReader::getRelevantIdFromTriple(
            newBlocks.back().lastTriple_, metaBlocks_);
        ql::ranges::move(newBlocks, std::back_inserter(pendingBlocks_));
      }
      if (joinSideBlockWillBeYielded) {
        prefetchedValues_.push_back(std::move(*iterator_.value()));
      }

      if (scanSideExhausted) {
        // The `!joinSideMatches` condition is important, because following
        // `joinColumns` from the join side might still match the last block
        // that we previously have yielded. Note: If we don't filter the join
        // side, then its remaining elements still have to be yielded, but this
        // is done by the generator for the join side.
        if (!joinSideMatches) {
          status_ = Status::BothSidesExhausted;
          return;
        }
        status_ = Status::ScanSideExhausted;
      }

      if (!newBlockWasFound && joinSideBlockWillBeYielded &&
          !scanSideExhausted) {
        pushDummyBlockIfBufferTooLarge();
      }
    }
  }

  // Check if there are any undefined values yielded by the original generator.
  // If the generator hasn't been started to get consumed, this will start it.
  bool hasUndef() {
    if (!iterator_.has_value()) {
      fetch();
    }
    return hasUndef_;
  }
};

// _____________________________________________________________________________
Result::LazyResult IndexScan::createPrefilteredJoinSide(
    std::shared_ptr<SharedGeneratorState> innerState) {
  using LoopControl = ad_utility::LoopControl<Result::IdTableVocabPair>;

  auto range = ad_utility::InputRangeFromLoopControlGet{
      [state = std::move(innerState)]() mutable {
        // Handle UNDEF case: pass through remaining input
        if (state->hasUndef()) {
          if (!state->iterator_.has_value()) {
            state->iterator_ = state->generator_.begin();
          }
          return LoopControl::breakWithYieldAll(ql::ranges::subrange(
              state->iterator_.value(), state->generator_.end()));
        }

        auto& prefetched = state->prefetchedValues_;

        if (prefetched.empty() &&
            state->status_ !=
                SharedGeneratorState::Status::BothSidesExhausted) {
          state->fetch();
        }

        if (prefetched.empty()) {
          AD_CORRECTNESS_CHECK(
              state->status_ ==
              SharedGeneratorState::Status::BothSidesExhausted);
          // If not filtering join side, yield all remaining elements.
          AD_CORRECTNESS_CHECK(state->iterator_.has_value());
          auto it = state->iterator_.value();
          if (!state->filterJoinSide_ && it != state->generator_.end()) {
            // Advance the iterator past the last value we already yielded.
            ++it;
            return LoopControl::breakWithYieldAll(
                ql::ranges::subrange(it, state->generator_.end()) |
                ql::views::filter(
                    [](const auto& block) { return !block.idTable_.empty(); }));
          } else {
            return LoopControl::makeBreak();
          }
        }

        // Make a defensive copy of the values to avoid modification during
        // iteration when yielding.
        auto copy = std::move(prefetched);
        prefetched.clear();

        // Yield all the newly found values
        return LoopControl::yieldAll(std::move(copy));
      }};
  return Result::LazyResult{std::move(range)};
}

// _____________________________________________________________________________
Result::LazyResult IndexScan::chunkedIndexScanWithRuntimeInfo(
    size_t numBlocksAll) {
  using enum RuntimeInformation::SendPriority;
  auto scan = makeShared<CompressedRelationReader::IdTableGeneratorInputRange>(
      getLazyScan());
  scan->details().numBlocksAll_ = numBlocksAll;
  updateRuntimeInfoForLazyScan(scan->details(), Always);
  return Result::LazyResult{ad_utility::CachingTransformInputRange(
      *scan, [this, scan](auto& table) mutable {
        updateRuntimeInfoForLazyScan(scan->details(), IfDue);
        return Result::IdTableVocabPair{std::move(table),
                                        LocalVocab{allocator()}};
      })};
}

// _____________________________________________________________________________
Result::LazyResult IndexScan::createPrefilteredIndexScanSide(
    std::shared_ptr<SharedGeneratorState> innerState) {
  using LoopControl = ad_utility::LoopControl<Result::IdTableVocabPair>;
  using namespace std::chrono_literals;
  using enum RuntimeInformation::SendPriority;

  auto range = ad_utility::InputRangeFromLoopControlGet{
      [this, state = std::move(innerState),
       metadata = LazyScanMetadata{}]() mutable {
        // Handle UNDEF case using LoopControl pattern
        if (state->hasUndef()) {
          return LoopControl::breakWithYieldAll(chunkedIndexScanWithRuntimeInfo(
              state->metaBlocks_.sizeBlockMetadata_));
        }

        auto& pendingBlocks = state->pendingBlocks_;

        while (pendingBlocks.empty()) {
          // This generator also breaks when only the scan side is exhausted,
          // as it represents the scan side!
          if (state->status_ != SharedGeneratorState::Status::Running) {
            metadata.numBlocksAll_ = state->metaBlocks_.sizeBlockMetadata_;
            updateRuntimeInfoForLazyScan(metadata, Always);
            return LoopControl::makeBreak();
          }
          state->fetch();
        }
        metadata.numBlocksAll_ = state->metaBlocks_.sizeBlockMetadata_;
        updateRuntimeInfoForLazyScan(metadata, IfDue);

        // We now have non-empty pending blocks
        auto scan = getLazyScan(std::move(pendingBlocks));
        AD_CORRECTNESS_CHECK(pendingBlocks.empty());

        // Capture scan details by reference so we get the updated values
        const auto& scanDetails = scan.details();

        // Transform the scan to Result::IdTableVocabPair and yield all
        auto transformedScan = ad_utility::CachingTransformInputRange(
            std::move(scan),
            [&metadata, &scanDetails, originalMetadata = metadata,
             allocator = allocator()](auto& table) mutable {
              // Make sure we don't add everything more than once.
              metadata = originalMetadata;
              metadata.aggregate(scanDetails);
              return Result::IdTableVocabPair{std::move(table),
                                              LocalVocab{allocator}};
            });

        return LoopControl::yieldAll(std::move(transformedScan));
      }};
  return Result::LazyResult{std::move(range)};
}

// _____________________________________________________________________________
std::pair<Result::LazyResult, Result::LazyResult> IndexScan::prefilterTables(
    Result::LazyResult input, ColumnIndex joinColumn, bool filterJoinSide) {
  AD_CORRECTNESS_CHECK(numVariables_ <= 3 && numVariables_ > 0);
  auto metaBlocks = getMetadataForScan();

  if (!metaBlocks.has_value()) {
    // Return empty results
    return {filterJoinSide ? Result::LazyResult{} : std::move(input),
            Result::LazyResult{}};
  }

  // `getLazyScan` ignores prefiltered blocks for a scan with a LIMIT or OFFSET,
  // so read such a scan once and pass the input through unfiltered.
  if (!getLimitOffset().isUnconstrained()) {
    return {std::move(input), chunkedIndexScanWithRuntimeInfo(
                                  metaBlocks.value().sizeBlockMetadata_)};
  }

  auto state = makeShared<SharedGeneratorState>(
      SharedGeneratorState{std::move(input), joinColumn,
                           std::move(metaBlocks.value()), filterJoinSide});
  return {createPrefilteredJoinSide(state),
          createPrefilteredIndexScanSide(state)};
}

// _____________________________________________________________________________
std::shared_ptr<IndexScan> IndexScan::getIfSupportsPrefilteredJoin(
    const QueryExecutionTree& tree) {
  auto scan = std::dynamic_pointer_cast<IndexScan>(tree.getRootOperation());
  return scan && scan->numVariables() > 0 ? scan : nullptr;
}

// _____________________________________________________________________________
std::unique_ptr<Operation> IndexScan::cloneImpl() const {
  return std::make_unique<IndexScan>(
      _executionContext, permutation_, locatedTriplesSharedState_, subject_,
      predicate_, object_, additionalColumns_, additionalVariables_,
      constantColumns_, graphsToFilter_, scanSpecAndBlocks_,
      scanSpecAndBlocksIsPrefiltered_, varsToKeep_, sizeEstimateIsExact_,
      sizeEstimate_);
}

// _____________________________________________________________________________
bool IndexScan::columnContainsOnlyKnowledgeGraphNodes(
    const Variable& variable) const {
  AD_CONTRACT_CHECK(getExternallyVisibleVariableColumns().contains(variable));
  return permutation().permutationType() == Permutation::Type::NORMAL &&
         // In RDF only subjects and objects are considered nodes.
         (variable == subject_ || variable == object_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
IndexScan::makeTreeWithStrippedColumns(
    const std::set<Variable>& variables) const {
  ad_utility::HashSet<Variable> newVariables;
  for (const auto& [var, _] : getExternallyVisibleVariableColumns()) {
    if (ad_utility::contains(variables, var)) {
      newVariables.insert(var);
    }
  }

  // Drop the constant columns that are not needed (instead of filling them).
  ConstantColumns newConstantColumns;
  ql::ranges::copy_if(
      constantColumns_, std::back_inserter(newConstantColumns),
      [&newVariables](const auto& positionAndVariable) {
        return newVariables.contains(positionAndVariable.second);
      });

  return ad_utility::makeExecutionTree<IndexScan>(
      _executionContext, permutation_, locatedTriplesSharedState_, subject_,
      predicate_, object_, additionalColumns_, additionalVariables_,
      std::move(newConstantColumns), graphsToFilter_, scanSpecAndBlocks_,
      scanSpecAndBlocksIsPrefiltered_, VarsToKeep{std::move(newVariables)},
      sizeEstimateIsExact_, sizeEstimate_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
IndexScan::makeTreeWithBindColumn(const parsedQuery::Bind& bind) const {
  // Refuse a `BIND` whose target is already read by this `IndexScan`, even into
  // a column that is stripped away or hidden by a subquery.
  //
  // NOTE: `QueryExecutionTree::makeTreeWithBindColumn` only refuses targets
  // that are hidden. A stripped variable is not contained in this `IndexScan`
  // at all, but adding it to `varsToKeep_` would bring its column back (e.g.
  // `?o` in `{ SELECT ?s { ?s <p> ?o } } BIND(<p> AS ?o)` when the column of
  // `?o` is stripped).
  auto isTarget = [&bind](const auto& var) { return var == bind._target; };
  if (ql::ranges::any_of(getPermutedTriple(),
                         [&isTarget](const TripleComponent* component) {
                           return component->isVariable() &&
                                  isTarget(component->getVariable());
                         }) ||
      ql::ranges::any_of(additionalVariables_, isTarget)) {
    return std::nullopt;
  }

  // Provide a `BIND` of a fixed component of the scan triple as a constant
  // column.
  if (auto result = makeTreeWithConstantBindColumn(bind)) {
    return result;
  }

  // Otherwise, only materialized views can provide precomputed `BIND`s, and
  // only if query rewriting using materialized views is allowed.
  auto view = permutation().materializedView();
  if (!view || _executionContext->disableMaterializedViewRewriting()) {
    return std::nullopt;
  }

  // Check if all variables required for the `BIND` expression are covered by
  // this `IndexScan`.
  //
  // NOTE: `scanColumns` also contains columns that are hidden (e.g. by a
  // subquery). This is fine, because
  // `QueryExecutionTree::makeTreeWithBindColumn` already refuses a `BIND` whose
  // expression uses a hidden variable, and it also hides the hidden variables
  // again in the new tree that we construct from scratch below.
  const auto& scanColumns = computePermutationColumnIndices();
  bool allVarsCovered = ql::ranges::all_of(
      bind._expression.containedVariables(),
      [&scanColumns](const auto* v) { return scanColumns.contains(*v); });
  if (!allVarsCovered) {
    return std::nullopt;
  }

  // Check the `BIND` cache of the underlying `MaterializedView` for the `BIND`
  // expression's cache key.
  auto targetCol =
      view->lookupBindTargetColumn(bind._expression.getCacheKey(scanColumns));
  if (!targetCol.has_value()) {
    return std::nullopt;
  }

  auto newPredicate = predicate_;
  auto newObject = object_;

  // Extend the additional columns of the scan (and keep them sorted as
  // required).
  auto newAdditionalColumns = additionalColumns_;
  auto newAdditionalVariables = additionalVariables_;
  AD_CORRECTNESS_CHECK(additionalColumns_.size() ==
                       additionalVariables_.size());
  auto insertNewCol = [&](size_t colIdx, Variable v) -> bool {
    AD_CORRECTNESS_CHECK(colIdx >= 3);
    auto it = ql::ranges::lower_bound(newAdditionalColumns, colIdx);
    std::size_t index = std::distance(newAdditionalColumns.begin(), it);
    bool exists = (it != newAdditionalColumns.end() && *it == colIdx);
    if (exists) {
      // We cannot bind the same column to two different variables.
      return false;
    }
    newAdditionalColumns.insert(it, colIdx);
    newAdditionalVariables.insert(newAdditionalVariables.begin() + index, v);
    return true;
  };

  // The target column can never be the first column, because the first column
  // from a view is always read into a variable by the existing scan.
  AD_CORRECTNESS_CHECK(targetCol.value() != 0);

  // Insert the new column or replace the dummy.
  if (targetCol.value() == 1) {
    // Replace predicate.
    if (newPredicate != MaterializedView::dummyPredicate()) {
      return std::nullopt;
    }
    newPredicate = bind._target;
  } else if (targetCol.value() == 2) {
    // Replace object.
    if (newObject != MaterializedView::dummyObject()) {
      return std::nullopt;
    }
    newObject = bind._target;
  } else if (!insertNewCol(targetCol.value(), bind._target)) {
    return std::nullopt;
  }

  // Add the `BIND` target to the variables to keep during column stripping.
  auto newVariables = varsToKeep_;
  if (newVariables.has_value()) {
    AD_CORRECTNESS_CHECK(
        !newVariables.value().contains(MaterializedView::dummyPredicate()) &&
        !newVariables.value().contains(MaterializedView::dummyObject()));
    newVariables.value().insert(bind._target);
  }

  return ad_utility::makeExecutionTree<IndexScan>(
      _executionContext, permutation_, locatedTriplesSharedState_, subject_,
      newPredicate, newObject, std::move(newAdditionalColumns),
      std::move(newAdditionalVariables), constantColumns_, graphsToFilter_,
      scanSpecAndBlocks_, scanSpecAndBlocksIsPrefiltered_,
      VarsToKeep{std::move(newVariables)}, sizeEstimateIsExact_, sizeEstimate_);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
IndexScan::makeTreeWithConstantBindColumn(const parsedQuery::Bind& bind) const {
  // Return `std::nullopt` if the `BIND` expression is not a constant or the
  // scan triple has no fixed component.
  auto constant = bind._expression.getConstantValue();
  if (!constant.has_value() || numVariables_ == 3) {
    return std::nullopt;
  }

  // Return `std::nullopt` if no fixed component of the scan triple has the
  // `Id` of the constant (the components that are not fixed are
  // `std::nullopt`). A constant that is not in the vocabulary or a blank node
  // is not supported (its `Id` might have to be kept alive by a `LocalVocab`).
  auto constantId = toValueId(constant.value(), getIndex());
  const auto& scanSpec = scanSpecAndBlocks_.scanSpec_;
  if (!constantId.has_value() || !isValidConstantColumnId(constantId.value()) ||
      !ad_utility::contains(
          std::array{scanSpec.col0Id(), scanSpec.col1Id(), scanSpec.col2Id()},
          constantId)) {
    return std::nullopt;
  }

  // Add the constant column, and its variable to the variables to keep.
  auto newConstantColumns = constantColumns_;
  newConstantColumns.emplace_back(constantId.value(), bind._target);
  auto newVariables = varsToKeep_;
  if (newVariables.has_value()) {
    newVariables.value().insert(bind._target);
  }
  return ad_utility::makeExecutionTree<IndexScan>(
      _executionContext, permutation_, locatedTriplesSharedState_, subject_,
      predicate_, object_, additionalColumns_, additionalVariables_,
      std::move(newConstantColumns), graphsToFilter_, scanSpecAndBlocks_,
      scanSpecAndBlocksIsPrefiltered_, std::move(newVariables),
      sizeEstimateIsExact_, sizeEstimate_);
}

// _____________________________________________________________________________
std::vector<ColumnIndex> IndexScan::getSubsetForStrippedColumns() const {
  AD_CORRECTNESS_CHECK(varsToKeep_.has_value());
  const auto& v = varsToKeep_.value();
  std::vector<ColumnIndex> result;
  size_t idx = 0;
  for (const auto& el : getPermutedTriple()) {
    if (el->isVariable()) {
      if (v.contains(el->getVariable())) {
        result.push_back(idx);
      }
      ++idx;
    }
  }
  for (const auto& var : additionalAndConstantVariables()) {
    if (v.contains(var)) {
      result.push_back(idx);
    }
    ++idx;
  }
  return result;
}

// _____________________________________________________________________________
std::optional<std::vector<ColumnIndex>>
IndexScan::getSubsetOfPermutationColumns() const {
  if (!varsToKeep_.has_value()) {
    return std::nullopt;
  }
  // The subset for the full result is sorted and the constant columns come
  // last, so drop the columns from the first constant column on.
  auto subset = getSubsetForStrippedColumns();
  size_t numPermutationColumns = numVariables_ + additionalColumns_.size();
  subset.erase(ql::ranges::lower_bound(subset, numPermutationColumns),
               subset.end());
  return subset;
}

// _____________________________________________________________________________
VariableToColumnMap IndexScan::computePermutationColumnIndices() const {
  VariableToColumnMap map{allocator()};
  // NOTE: The internally visible variables also contain the variables that are
  // hidden if this scan is the root of a subquery.
  const auto& varToColInResult = getInternallyVisibleVariableColumns();

  forEachVariableAndPermutationColumn(
      [this, &varToColInResult, &map](const Variable& var, ColumnIndex col) {
        // Skip variables that are stripped away as they are not available in
        // the result.
        if (varsToKeep_.has_value() && !varsToKeep_.value().contains(var)) {
          return;
        }

        // Deal with potentially undef columns: inherit undef status from main
        // `VariableToColumnMap`.
        map[var] = {col, varToColInResult.at(var).mightContainUndef_};
      });
  return map;
}

// _____________________________________________________________________________
void IndexScan::forEachVariableAndPermutationColumn(
    absl::FunctionRef<void(const Variable&, ColumnIndex)> f) const {
  // The permutation column of a triple variable is its position in the
  // permuted triple (0, 1, 2), so a variable only in the last position gets
  // column 2, not 0.
  auto spo = getPermutedTriple();
  for (const auto [index, component] : ::ranges::views::enumerate(spo)) {
    if (component->isVariable()) {
      f(component->getVariable(), index);
    }
  }
  for (const auto& [index, var] :
       ::ranges::views::zip(additionalColumns_, additionalVariables_)) {
    f(var, index);
  }
}
