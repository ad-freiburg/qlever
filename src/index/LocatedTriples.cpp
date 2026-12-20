// Copyright 2023 - 2025 The QLever Authors, in particular:
//
// 2023 - 2025 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2024 - 2025 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/LocatedTriples.h"

#include <iterator>

#include "backports/algorithm.h"
#include "global/RuntimeParameters.h"
#include "index/CompressedRelationMetadata.h"
#include "index/GraphComputation.h"
#include "index/Permutation.h"
#include "util/ChunkedForLoop.h"
#include "util/Log.h"
#include "util/Tie.h"
#include "util/ValueIdentity.h"

using ad_utility::tieElementsByIndexSequence;

// ____________________________________________________________________________
std::vector<LocatedTriple> LocatedTriple::locateTriplesInPermutation(
    ql::span<const IdTriple<0>> triples,
    ql::span<const CompressedBlockMetadata> blockMetadata,
    const qlever::KeyOrder& keyOrder, bool insertOrDelete,
    ad_utility::SharedCancellationHandle cancellationHandle) {
  std::vector<LocatedTriple> out;
  out.reserve(triples.size());
  ad_utility::chunkedForLoop<10'000>(
      0, triples.size(),
      [&triples, &out, &blockMetadata, &keyOrder, &insertOrDelete](size_t i) {
        auto triple = triples[i].permute(keyOrder);
        // A triple belongs to the first block that contains at least one triple
        // that larger than or equal to the triple. See `LocatedTriples.h` for a
        // discussion of the corner cases.
        size_t blockIndex =
            ql::ranges::lower_bound(
                blockMetadata, triple.toPermutedTriple(),
                [](const auto& a, const auto& b) {
                  // All identical triples with different graphs are currently
                  // stored in the same block, so we don't need to check the
                  // graph. In particular, if this triple is equal (without
                  // graphs) to the first or last triple of a block, then this
                  // call to `lower_bound` will correctly identify this block.
                  return a.tieWithoutGraph() < b.tieWithoutGraph();
                },
                &CompressedBlockMetadata::lastTriple_) -
            blockMetadata.begin();
        out.push_back({blockIndex, triple, insertOrDelete});
      },
      [&cancellationHandle]() { cancellationHandle->throwIfCancelled(); });

  return out;
}

// ____________________________________________________________________________
boost::optional<const LocatedTriples&>
LocatedTriplesPerBlock::getUpdatesIfPresent(size_t blockIndex) const {
  auto it = map_.find(blockIndex);
  if (it == map_.end()) {
    return boost::optional<const LocatedTriples&>{};
  }
  return boost::optional<const LocatedTriples&>{*it->second};
}

// ____________________________________________________________________________
LocatedTriples& LocatedTriplesPerBlock::mutableBlock(size_t blockIndex,
                                                     size_t numNewTriples) {
  unconsolidatedBlocks_.insert(blockIndex);
  blocksWithUpdatedTriples_.insert(blockIndex);
  // If the block is shared with a snapshot, clone it with spare capacity for
  // the new triples (a clone without spare capacity would be copied a second
  // time when the first new triple is inserted).
  //
  // NOTE: That the capacity survives the copy assignment is not guaranteed by
  // the standard, but it is how `std::vector` behaves in libstdc++ and libc++.
  // If it does not, the clone is merely copied a second time.
  return map_[blockIndex].write([numNewTriples](const LocatedTriples& block) {
    LocatedTriples clone;
    clone.reserve(block.sizeUpperBound() + numNewTriples);
    clone = block;
    return clone;
  });
}

// ____________________________________________________________________________
void LocatedTriplesPerBlock::consolidateAllBlocks() {
  for (size_t blockIndex : unconsolidatedBlocks_) {
    // The block may have been removed by `erase` since it was modified.
    auto it = map_.find(blockIndex);
    if (it != map_.end()) {
      it->second.write().consolidate();
    }
  }
  unconsolidatedBlocks_.clear();
}

// ____________________________________________________________________________
NumAddedAndDeleted LocatedTriplesPerBlock::numTriples(size_t blockIndex) const {
  if (auto blockUpdateTriples = getUpdatesIfPresent(blockIndex)) {
    // Simply return the number of located triples twice. See the comment in the
    // header file for the reasons and potential improvements.
    return {blockUpdateTriples->sizeUpperBound(),
            blockUpdateTriples->sizeUpperBound()};
  }
  return {0, 0};
}

// Return an `ad_utility::tie` of the relevant entries of a row, according to
// `numIndexColumns` and `includeGraphColumn`. For example, if `numIndexColumns`
// is `2` and `includeGraphColumn` is `true`, the function returns
// `ad_utility::tie(row[0], row[1], row[2])`.
CPP_template(size_t numIndexColumns, bool includeGraphColumn, typename T)(
    requires(numIndexColumns >= 1 && numIndexColumns <= 3))
auto tieIdTableRow(T& row) {
  return tieElementsByIndexSequence(
      row, std::make_index_sequence<numIndexColumns +
                                    static_cast<size_t>(includeGraphColumn)>{});
}

// Return a `std::tie` of the relevant entries of a located triple,
// according to `numIndexColumns` and `includeGraphColumn`. For example, if
// `numIndexColumns` is `2` and `includeGraphColumn` is `true`, the function
// returns `std::tie(ids_[1], ids_[2], ids_[3])`, where `ids_` is from
// `lt->triple_`.
template <size_t numIndexColumns, bool includeGraphColumn>
static constexpr auto tieLocatedTriplesIndices = []() {
  std::array<size_t, numIndexColumns + static_cast<size_t>(includeGraphColumn)>
      a{};
  for (size_t i = 0; i < a.size(); ++i) {
    a[i] = i + (3 - numIndexColumns);
  }
  return a;
}();

// Like `tieLocatedTriple`, but takes a `const LocatedTriple&` value instead of
// an iterator. Needed for algorithms like `set_intersection` that pass values.
CPP_template(size_t numIndexColumns, bool includeGraphColumn, typename T)(
    requires(numIndexColumns >= 1 && numIndexColumns <= 3))
auto tieLocatedTripleValue(T& lt) {
  const auto& ids = lt.triple_.ids();
  return tieElementsByIndexSequence(
      ids,
      ad_utility::toIntegerSequenceRef<
          tieLocatedTriplesIndices<numIndexColumns, includeGraphColumn>>());
}
CPP_template(size_t numIndexColumns, bool includeGraphColumn, typename T)(
    requires(numIndexColumns >= 1 && numIndexColumns <= 3))
auto tieLocatedTriple(T& lt) {
  return tieLocatedTripleValue<numIndexColumns, includeGraphColumn>(*lt);
}

namespace {
// A located triple of a block by value, with the `Id`s in the order of the
// permutation.
struct MaterializedLocatedTriple {
  IdTriple<0> triple_;
  bool insertOrDelete_;
};

// Return the located triples of a block by value, in sorted order.
//
// NOTE: The stored triples that the located triples refer to are scattered
// in memory, so reading them one after the other would wait for each of them.
// Therefore ask for each triple a few steps before it is read. This function
// runs in the task that reads and decompresses the block, ahead of the
// consumer of a scan (see `CompressedRelationReader`).
std::vector<MaterializedLocatedTriple> materialize(
    const LocatedTriples& locatedTriples) {
  static constexpr size_t prefetchDistance = 16;
  std::vector<MaterializedLocatedTriple> result;
  result.reserve(locatedTriples.sizeUpperBound());
  auto view = locatedTriples.getSortedView();
  auto end = view.end();

  // Prefetch the first triples.
  auto ahead = view.begin();
  for (size_t i = 0; i < prefetchDistance && ahead != end; ++i, ++ahead) {
    (*ahead).prefetch();
  }

  // Copy each triple, and prefetch the one `prefetchDistance` steps ahead.
  for (auto it = view.begin(); it != end; ++it) {
    if (ahead != end) {
      (*ahead).prefetch();
      ++ahead;
    }
    const LocatedTripleRef& lt = *it;
    result.push_back({lt.triple(), lt.insertOrDelete()});
  }
  return result;
}
}  // namespace

// ____________________________________________________________________________
template <size_t numIndexColumns, bool includeGraphColumn>
IdTable LocatedTriplesPerBlock::mergeTriplesImpl(size_t blockIndex,
                                                 const IdTable& block) const {
  // This method should only be called if there are located triples in the
  // specified block.
  AD_CONTRACT_CHECK(map_.contains(blockIndex));

  AD_CONTRACT_CHECK(numIndexColumns + static_cast<size_t>(includeGraphColumn) <=
                    block.numColumns());

  auto numInsertsAndDeletes = numTriples(blockIndex);
  IdTable result{block.numColumns(), block.getAllocator()};
  result.resize(block.numRows() + numInsertsAndDeletes.numAdded_);

  auto rowIt = block.begin();
  auto sortedLocatedTriples = materialize(*map_.at(blockIndex));
  auto locatedTripleIt = sortedLocatedTriples.begin();
  auto locatedTripleEnd = sortedLocatedTriples.end();
  auto resultIt = result.begin();

  // Write the given `locatedTriple` to `result` at position `resultIt` and
  // advance `resultIt` by one. See the example in the comment of the
  // declaration of `mergeTriples` to understand the behavior of this function.
  auto writeLocatedTripleToResult = [&result, &resultIt](auto& locatedTriple) {
    // Write part from `locatedTriple` that also occurs in the input `block` to
    // the result.
    static constexpr auto plusOneIfGraph =
        static_cast<size_t>(includeGraphColumn);
    for (size_t i = 0; i < numIndexColumns + plusOneIfGraph; i++) {
      (*resultIt)[i] = locatedTriple.triple_.ids()[3 - numIndexColumns + i];
    }
    // If the input `block` has payload columns (which located triples don't
    // have), set their values to UNDEF.
    for (size_t i = numIndexColumns + plusOneIfGraph; i < result.numColumns();
         i++) {
      (*resultIt)[i] = ValueId::makeUndefined();
    }
    resultIt++;
  };

  while (rowIt != block.end() && locatedTripleIt != locatedTripleEnd) {
    // Compare the located triple and the row only once (three-way instead of
    // `<` and then `==`, always inlined, see `util/Tie.h`).
    const auto& row = *rowIt;
    auto order =
        tieLocatedTriple<numIndexColumns, includeGraphColumn>(locatedTripleIt)
            .compareThreeWay(
                tieIdTableRow<numIndexColumns, includeGraphColumn>(row));
    if (order < 0) {
      if (locatedTripleIt->insertOrDelete_) {
        // Insertion of a non-existent triple.
        writeLocatedTripleToResult(*locatedTripleIt);
      }
      locatedTripleIt++;
    } else if (order == 0) {
      if (!locatedTripleIt->insertOrDelete_) {
        // Deletion of an existing triple.
        rowIt++;
      }
      locatedTripleIt++;
    } else {
      // The rowIt is not deleted - copy it
      *resultIt++ = *rowIt++;
    }
  }

  if (locatedTripleIt != locatedTripleEnd) {
    AD_CORRECTNESS_CHECK(rowIt == block.end());
    ql::ranges::for_each(
        ql::ranges::subrange(locatedTripleIt, locatedTripleEnd) |
            ql::views::filter(&MaterializedLocatedTriple::insertOrDelete_),
        writeLocatedTripleToResult);
  }
  if (rowIt != block.end()) {
    AD_CORRECTNESS_CHECK(locatedTripleIt == locatedTripleEnd);
    while (rowIt != block.end()) {
      *resultIt++ = *rowIt++;
    }
  }

  result.resize(resultIt - result.begin());
  return result;
}

// ____________________________________________________________________________
IdTable LocatedTriplesPerBlock::mergeTriples(size_t blockIndex,
                                             const IdTable& block,
                                             size_t numIndexColumns,
                                             bool includeGraphColumn) const {
  // The following code does nothing more than turn `numIndexColumns` and
  // `includeGraphColumn` into template parameters of `mergeTriplesImpl`.
  auto mergeTriplesImplHelper = [numIndexColumns, blockIndex, &block,
                                 this](auto hasGraphColumn) {
    if (numIndexColumns == 3) {
      return mergeTriplesImpl<3, hasGraphColumn>(blockIndex, block);
    } else if (numIndexColumns == 2) {
      return mergeTriplesImpl<2, hasGraphColumn>(blockIndex, block);
    } else {
      AD_CORRECTNESS_CHECK(numIndexColumns == 1);
      return mergeTriplesImpl<1, hasGraphColumn>(blockIndex, block);
    }
  };
  using ad_utility::use_value_identity::vi;
  if (includeGraphColumn) {
    return mergeTriplesImplHelper(vi<true>);
  } else {
    return mergeTriplesImplHelper(vi<false>);
  }
}

namespace {
// Identify the triples to vacuum for a single block by comparing the
// `locatedTriples` with the `idTable` of the block (which has no updates
// applied).
VacuumStatistics processBlockForVacuum(
    const IdTable& idTable, const LocatedTriples& locatedTriples,
    const qlever::KeyOrder& toSpoKeyOrder,
    std::vector<IdTriple<0>>& allDeletionsToRemove,
    std::vector<IdTriple<0>>& allInsertionsToRemove) {
  auto toSpo = [&toSpoKeyOrder](const auto& ids) {
    std::array<Id, 4> permuted{std::get<0>(ids), std::get<1>(ids),
                               std::get<2>(ids), std::get<3>(ids)};
    return IdTriple<0>{toSpoKeyOrder.permuteTuple(permuted)};
  };

  auto materialized = materialize(locatedTriples);
  auto ltProj = [](const MaterializedLocatedTriple& lt)
      -> std::tuple<ConstIdRef, ConstIdRef, ConstIdRef, ConstIdRef> {
    return tieLocatedTripleValue<3, true>(lt);
  };
  auto rowProj = [](const auto& row) { return tieIdTableRow<3, true>(row); };

  auto rowsAsTuple = idTable | ql::views::transform(rowProj);
  auto filteredTriples = [&](bool isInsertion) {
    return materialized |
           ql::views::filter(
               [isInsertion](const MaterializedLocatedTriple& lt) {
                 return lt.insertOrDelete_ == isInsertion;
               }) |
           ql::views::transform(ltProj);
  };
  auto processTriples = [&](bool isInsertion, auto setAlgorithm,
                            std::vector<IdTriple<0>>& target) {
    size_t before = target.size();
    setAlgorithm(filteredTriples(isInsertion), rowsAsTuple,
                 ad_utility::IteratorForAssigmentOperator{
                     [&](auto&& ids) { target.push_back(toSpo(ids)); }});
    return target.size() - before;
  };

  auto insertionsRemovedInBlock =
      processTriples(true, ql::ranges::set_intersection, allInsertionsToRemove);
  auto deletionsRemovedInBlock =
      processTriples(false, ql::ranges::set_difference, allDeletionsToRemove);

  // TODO<qup42>: we could also get these without an extra iteration by
  // instrumenting the iteration in `processTriples`.
  size_t insertionsInBlock = 0, deletionsInBlock = 0;
  ql::ranges::for_each(materialized, [&](const MaterializedLocatedTriple& lt) {
    if (lt.insertOrDelete_) {
      insertionsInBlock++;
    } else {
      deletionsInBlock++;
    }
  });

  return {deletionsRemovedInBlock, insertionsRemovedInBlock,
          deletionsInBlock - deletionsRemovedInBlock,
          insertionsInBlock - insertionsRemovedInBlock};
}
}  // namespace

// ____________________________________________________________________________
TriplesToVacuum LocatedTriplesPerBlock::identifyTriplesToVacuum(
    const Permutation& perm,
    ad_utility::SharedCancellationHandle cancellationHandle) const {
  size_t minimumBlockSize =
      getRuntimeParameter<&RuntimeParameters::vacuumMinimumBlockSize_>();
  auto blocksToVacuum = map_ |
                        ql::views::filter([minimumBlockSize](const auto& e) {
                          return e.second->sizeUpperBound() >= minimumBlockSize;
                        }) |
                        ql::views::keys;

  VacuumStatistics totalStats{0, 0, 0, 0};
  std::vector<IdTriple<0>> allDeletionsToRemove;
  std::vector<IdTriple<0>> allInsertionsToRemove;

  // The identified triples are output in `SPO` so we need to invert the
  // permutation.
  auto toSpoKeyOrder = perm.keyOrder().inverse();

  const auto& reader = perm.reader();
  const auto& blockMetadata = perm.metaData().blockData();
  AD_CORRECTNESS_CHECK(!blockMetadata.empty());

  for (size_t blockIndex : blocksToVacuum) {
    AD_CORRECTNESS_CHECK(blockIndex <= blockMetadata.size());
    // This is one past the last block with index triples. This block always
    // only has updates but no index triples. Pass in an empty `IdTable`.
    if (blockIndex == blockMetadata.size()) {
      ad_utility::AllocatorWithLimit<Id> allocator =
          ad_utility::makeAllocatorWithLimit<Id>(0_B);
      IdTable idTable(4, allocator);
      totalStats +=
          processBlockForVacuum(idTable, *map_.at(blockIndex), toSpoKeyOrder,
                                allDeletionsToRemove, allInsertionsToRemove);
      continue;
    }

    auto idTable = reader.readBlockWithoutLocatedTriples(
        blockMetadata.at(blockIndex),
        std::vector<ColumnIndex>{ADDITIONAL_COLUMN_GRAPH_ID});

    totalStats +=
        processBlockForVacuum(idTable, *map_.at(blockIndex), toSpoKeyOrder,
                              allDeletionsToRemove, allInsertionsToRemove);
    cancellationHandle->throwIfCancelled();
  }

  return {std::move(allDeletionsToRemove), std::move(allInsertionsToRemove),
          totalStats};
}

// ____________________________________________________________________________
template <typename MakeRef>
void LocatedTriplesPerBlock::addImpl(
    ql::span<const LocatedTriple> locatedTriples, const MakeRef& makeRef,
    ad_utility::timer::TimeTracer& tracer) {
  tracer.beginTrace("adding");
  // Count the new triples per block, so that a block that has to be cloned
  // gets enough capacity for them (see `mutableBlock`).
  ad_utility::HashMap<size_t, size_t> numNewTriplesPerBlock;
  for (const auto& locatedTriple : locatedTriples) {
    ++numNewTriplesPerBlock[locatedTriple.blockIndex_];
  }

  // Insert the triples. Consecutive triples often belong to the same block,
  // so only look the block up when the block index changes.
  LocatedTriples* block = nullptr;
  std::optional<size_t> currentBlockIndex;
  for (size_t i = 0; i < locatedTriples.size(); ++i) {
    size_t blockIndex = locatedTriples[i].blockIndex_;
    if (currentBlockIndex != blockIndex) {
      currentBlockIndex = blockIndex;
      block = &mutableBlock(blockIndex, numNewTriplesPerBlock.at(blockIndex));
    }
    block->insert(makeRef(i));
  }
  tracer.endTrace("adding");
}

// ____________________________________________________________________________
void LocatedTriplesPerBlock::add(ql::span<const LocatedTriple> locatedTriples,
                                 ad_utility::timer::TimeTracer& tracer) {
  if (ownStore_ == nullptr) {
    ownStore_ = std::make_shared<DeltaTripleStore>();
  }
  // The triples are already in the order of the permutation.
  addImpl(
      locatedTriples,
      [this, &locatedTriples](size_t i) {
        const auto& lt = locatedTriples[i];
        return LocatedTripleRef{ownStore_->add(lt.triple_),
                                LocatedTripleRef::identityOrder,
                                lt.insertOrDelete_};
      },
      tracer);
}

// ____________________________________________________________________________
void LocatedTriplesPerBlock::add(
    ql::span<const LocatedTriple> locatedTriples,
    ql::span<const IdTriple<0>* const> storedTriples,
    const qlever::KeyOrder& keyOrder, ad_utility::timer::TimeTracer& tracer) {
  AD_CONTRACT_CHECK(locatedTriples.size() == storedTriples.size());
  uint8_t keyOrderCode = LocatedTripleRef::keyOrderCode(keyOrder);
  addImpl(
      locatedTriples,
      [&locatedTriples, &storedTriples, keyOrderCode](size_t i) {
        return LocatedTripleRef{storedTriples[i], keyOrderCode,
                                locatedTriples[i].insertOrDelete_};
      },
      tracer);
}

namespace {
// A triple on the stack or in a vector that is aligned like the triples of a
// `DeltaTripleStore`, so that a `LocatedTripleRef` can refer to it (used to
// look up located triples by value).
struct alignas(DeltaTripleStore::alignment) AlignedTriple {
  IdTriple<0> triple_;
};
}  // namespace

// ____________________________________________________________________________
void LocatedTriplesPerBlock::erase(size_t blockIndex, const LocatedTriple& lt) {
  AD_CONTRACT_CHECK(map_.contains(blockIndex), "Block ", blockIndex,
                    " is not contained");
  auto& block = mutableBlock(blockIndex);
  AlignedTriple key{lt.triple_};
  block.erase(LocatedTripleRef{&key.triple_, LocatedTripleRef::identityOrder,
                               lt.insertOrDelete_});
  if (block.empty()) {
    map_.erase(blockIndex);
  }
}

// ____________________________________________________________________________
void LocatedTriplesPerBlock::erase(ql::span<LocatedTriple> sortedTriples) {
  AD_CORRECTNESS_CHECK(
      ql::ranges::is_sorted(sortedTriples, {}, &LocatedTriple::triple_));

  // The keys of the triples to erase, as references to aligned copies.
  std::vector<AlignedTriple> keys;
  keys.reserve(sortedTriples.size());
  std::vector<LocatedTripleRef> refs;
  refs.reserve(sortedTriples.size());
  for (const auto& lt : sortedTriples) {
    keys.push_back({lt.triple_});
    refs.emplace_back(&keys.back().triple_, LocatedTripleRef::identityOrder,
                      lt.insertOrDelete_);
  }

  // Erase them block by block.
  size_t begin = 0;
  while (begin < sortedTriples.size()) {
    size_t blockIndex = sortedTriples[begin].blockIndex_;
    size_t end = begin + 1;
    while (end < sortedTriples.size() &&
           sortedTriples[end].blockIndex_ == blockIndex) {
      ++end;
    }
    AD_CONTRACT_CHECK(map_.contains(blockIndex), "Block ", blockIndex,
                      " is not contained");
    auto& block = mutableBlock(blockIndex);
    block.eraseSorted(ql::span{refs}.subspan(begin, end - begin));
    if (block.empty()) {
      map_.erase(blockIndex);
    }
    begin = end;
  }
}

// ____________________________________________________________________________
size_t LocatedTriplesPerBlock::numTriplesForTesting() const {
  return ::ranges::accumulate(
      map_ | ql::views::values | ql::views::transform([](const auto& block) {
        return block->sizeForTesting();
      }),
      size_t{0});
}

// ____________________________________________________________________________
bool LocatedTriplesPerBlock::containsLocatedTriplesInBlockRange(
    size_t firstBlockIndex, size_t lastBlockIndex) const {
  AD_CONTRACT_CHECK(firstBlockIndex <= lastBlockIndex);
  if (map_.size() <= lastBlockIndex - firstBlockIndex) {
    return ql::ranges::any_of(map_ | ql::views::keys, [&](size_t blockIndex) {
      return blockIndex >= firstBlockIndex && blockIndex <= lastBlockIndex;
    });
  }
  return ql::ranges::any_of(
      ql::views::iota(firstBlockIndex, lastBlockIndex + 1),
      [this](size_t blockIndex) { return map_.contains(blockIndex); });
}

// ____________________________________________________________________________
void LocatedTriplesPerBlock::setOriginalMetadata(
    std::shared_ptr<const std::vector<CompressedBlockMetadata>> metadata) {
  originalMetadata_ = std::move(metadata);
  // The augmented metadata was computed from the previous original metadata.
  // Discard it and recompute the entries of all blocks that currently have
  // located triples on the next update (normally there are none).
  augmentedMetadata_.reset();
  ql::ranges::copy(map_ | ql::views::keys,
                   std::inserter(blocksWithUpdatedTriples_,
                                 blocksWithUpdatedTriples_.end()));
}

// Update the `blockMetadata`, such that its graph info is consistent with the
// `locatedTriples` which are added to that block. In particular, all graphs to
// which at least one triple is inserted become part of the graph info, and if
// the number of total graphs becomes larger than the configured threshold, then
// the graph info is set to `nullopt`, which means that there is no info.
void updateGraphMetadata(CompressedBlockMetadata& blockMetadata,
                         const LocatedTriples& locatedTriples) {
  auto& graphs = blockMetadata.graphInfo_;
  // We only insert graphs, never delete them, so if `graphs` is already
  // `nullopt`, then it will stay `nullopt`.
  if (graphs.has_value()) {
    graphs = computeDistinctGraphs(
        locatedTriples.getSortedView() |
            ql::views::filter(&LocatedTripleRef::insertOrDelete) |
            ql::views::transform([](const LocatedTripleRef& lt) {
              // The graph is the last `Id` in every order.
              return lt.storedTriple().ids().at(ADDITIONAL_COLUMN_GRAPH_ID);
            }),
        graphs.value());
  }

  if (!hasOnlyOneGraph(graphs)) {
    // We do not know anything about the triples contained in the block, so we
    // also cannot know if the `locatedTriples` introduces duplicates. We thus
    // have to be conservative and assume that there are duplicates when data
    // was inserted.
    blockMetadata.containsDuplicatesWithDifferentGraphs_ |= ql::ranges::any_of(
        locatedTriples.getSortedView(), &LocatedTripleRef::insertOrDelete);
  }
}

// ____________________________________________________________________________
void LocatedTriplesPerBlock::updateAugmentedMetadata() {
  // Nothing to do if no block has changed since the last call.
  if (blocksWithUpdatedTriples_.empty()) {
    return;
  }

  // A permutation that is not loaded has neither original metadata nor
  // located triples.
  if (!originalMetadata_.has_value() && map_.empty()) {
    return;
  }
  if (!originalMetadata_.has_value()) {
    AD_LOG_WARN << "The original metadata has not been set, but updates are "
                   "being performed. This should only happen in unit tests\n";
    originalMetadata_ =
        std::make_shared<const std::vector<CompressedBlockMetadata>>();
  }
  const auto& original = *originalMetadata_.value();
  const size_t numOriginalBlocks = original.size();
  if (!augmentedMetadata_.has_value()) {
    // The augmented metadata refers to the original metadata (which is kept
    // alive by `originalMetadata_`) and only copies the chunks with changed
    // blocks.
    augmentedMetadata_.emplace(
        ad_utility::CopyOnWriteChunkedVector<CompressedBlockMetadata>::borrow(
            original));
  }
  auto& augmented = augmentedMetadata_.value();

  // Recompute the entry of each changed block from its original metadata and
  // its current located triples (if any). Blocks with an index larger than
  // `numOriginalBlocks` can only occur when the original metadata was not set
  // (see the warning above); they cannot be represented in the augmented
  // metadata and are ignored.
  for (size_t blockIndex : blocksWithUpdatedTriples_) {
    if (blockIndex > numOriginalBlocks) {
      continue;
    }
    auto blockUpdates = getUpdatesIfPresent(blockIndex);
    if (blockIndex < numOriginalBlocks) {
      auto& blockMetadata = augmented.mutableAt(blockIndex);
      blockMetadata = original[blockIndex];
      if (blockUpdates.has_value()) {
        blockMetadata.firstTriple_ =
            std::min(blockMetadata.firstTriple_,
                     blockUpdates->front().triple().toPermutedTriple());
        blockMetadata.lastTriple_ =
            std::max(blockMetadata.lastTriple_,
                     blockUpdates->back().triple().toPermutedTriple());
        updateGraphMetadata(blockMetadata, *blockUpdates);
      }
      continue;
    }

    // The block after the last original block. It contains the triples that
    // are larger than all triples of the original index and exists in the
    // augmented metadata iff there currently are such triples.
    bool hasBlockAfterLast = augmented.size() > numOriginalBlocks;
    if (!blockUpdates.has_value()) {
      if (hasBlockAfterLast) {
        augmented.pop_back();
      }
      continue;
    }
    auto firstTriple = blockUpdates->front().triple().toPermutedTriple();
    auto lastTriple = blockUpdates->back().triple().toPermutedTriple();

    // The first `std::nullopt` means that this block contains only
    // `LocatedTriple`s.
    CompressedBlockMetadataNoBlockIndex lastBlockN{
        std::nullopt, 0, firstTriple, lastTriple, std::nullopt, true};
    lastBlockN.graphInfo_.emplace();
    CompressedBlockMetadata lastBlock{lastBlockN, blockIndex};
    updateGraphMetadata(lastBlock, *blockUpdates);
    if (hasBlockAfterLast) {
      augmented.mutableAt(blockIndex) = std::move(lastBlock);
    } else {
      augmented.push_back(std::move(lastBlock));
    }
  }
  blocksWithUpdatedTriples_.clear();

  AD_EXPENSIVE_CHECK(CompressedBlockMetadata::checkInvariantsForSortedBlocks(
      getAugmentedMetadataForTesting()));
}

// ____________________________________________________________________________
std::vector<BlockMetadataSpan> LocatedTriplesPerBlock::getAugmentedMetadata()
    const {
  if (augmentedMetadata_.has_value()) {
    return augmentedMetadata_->chunkSpans();
  }
  AD_CONTRACT_CHECK(originalMetadata_.has_value());
  return {BlockMetadataSpan{*originalMetadata_.value()}};
}

// ____________________________________________________________________________
std::vector<CompressedBlockMetadata>
LocatedTriplesPerBlock::getAugmentedMetadataForTesting() const {
  std::vector<CompressedBlockMetadata> result;
  for (const auto& chunk : getAugmentedMetadata()) {
    result.insert(result.end(), chunk.begin(), chunk.end());
  }
  return result;
}

// ____________________________________________________________________________
void to_json(nlohmann::json& j, const VacuumStatistics& stats) {
  j = nlohmann::json{{"insertionsRemoved", stats.numInsertionsRemoved_},
                     {"deletionsRemoved", stats.numDeletionsRemoved_},
                     {"insertionsKept", stats.numInsertionsKept_},
                     {"deletionsKept", stats.numDeletionsKept_},
                     {"totalRemoved", stats.totalRemoved()},
                     {"totalKept", stats.totalKept()}};
}

// ____________________________________________________________________________
std::ostream& operator<<(std::ostream& os, const std::vector<IdTriple<0>>& v) {
  ql::ranges::copy(v, std::ostream_iterator<IdTriple<0>>(os, ", "));
  return os;
}

// ____________________________________________________________________________
bool LocatedTriplesPerBlock::isLocatedTriple(const IdTriple<0>& triple,
                                             bool insertOrDelete) const {
  auto blockContains = [&triple, insertOrDelete](const LocatedTriples& lt) {
    AlignedTriple key{triple};
    return ad_utility::contains(
        lt.getSortedView(),
        LocatedTripleRef{&key.triple_, LocatedTripleRef::identityOrder,
                         insertOrDelete});
  };

  return ql::ranges::any_of(map_, [&blockContains](auto& indexAndBlock) {
    return blockContains(*indexAndBlock.second);
  });
}

// _____________________________________________________________________________
std::array<std::vector<IdTriple<0>>, 2> LocatedTriplesPerBlock::computeDiff(
    const LocatedTriplesPerBlock& oldBlocks,
    const qlever::KeyOrder& keyOrder) const {
  std::array<std::vector<IdTriple<0>>, 2> result;
  // The located triples are stored in the order of the `keyOrder`, undo this
  // to obtain triples in SPO order.
  auto toSpo = keyOrder.inverse();
  auto addTriple = [&result, &toSpo](const LocatedTripleRef& lt) {
    result.at(lt.insertOrDelete() ? 0 : 1)
        .push_back(lt.triple().permute(toSpo));
  };

  // Compute all `LocatedTriples` that are in the new snapshot, but not in the
  // old snapshot requires comparing by the `IdTriple` but also
  // `insertOrDelete_`. Such triples have been newly inserted, newly deleted or
  // changed (from inserted to deleted or vice versa) since the old snapshot.
  for (const auto& [blockIndex, currentTriples] : map_) {
    auto it = oldBlocks.map_.find(blockIndex);
    const LocatedTriples empty;
    const auto& oldTriplesSortedView = it != oldBlocks.map_.end()
                                           ? it->second->getSortedView()
                                           : empty.getSortedView();
    // The default comparator of `LocatedTripleRef` compares the triple and
    // whether it is inserted or deleted.
    ql::ranges::set_difference(
        currentTriples->getSortedView(), oldTriplesSortedView,
        ad_utility::IteratorForAssigmentOperator(addTriple));
  }
  // Account for the non-deterministic order introduced by the hash map, and
  // for the permutation not being SPO.
  ql::ranges::for_each(result, ql::ranges::sort);

  return result;
}
