//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_INDEXREBUILDERIMPL_H
#define QLEVER_SRC_INDEX_INDEXREBUILDERIMPL_H

#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <boost/asio/awaitable.hpp>
#include <cstdint>
#include <functional>
#include <tuple>
#include <utility>
#include <vector>

#include "engine/idTable/IdTable.h"
#include "global/Id.h"
#include "index/IndexRebuilder.h"
#include "index/IndexRebuilderTypes.h"
#include "util/CancellationHandle.h"
#include "util/Executor.h"
#include "util/InputRangeUtils.h"
#include "util/TransparentFunctors.h"

namespace qlever::indexRebuilder {

// Write a new vocabulary that contains all words from `vocab` plus all
// entries in `entries`. Returns a pair consisting of a vector insertion
// positions (the `VocabIndex` of the `LocalVocabEntry`s position in the old
// `vocab`) and a mapping from old local vocab `Id`s bit representation (for
// cheaper hash functions) to new vocab `Id`s.
// `progress` is called with the number of newly written words (in batches),
// for progress reporting; it defaults to a no-op.
std::tuple<InsertionPositions, LocalVocabMapping> materializeLocalVocab(
    const std::vector<LocalVocabIndex>& entries, const Index::Vocab& vocab,
    const std::string& newIndexName,
    const std::function<void(size_t)>& progress = ad_utility::noop);

// Turn a vector of `OwnedBlocksEntry`s into a vector of `uint64_t`s
// representing the block ids of the generated blocks.
BlankNodeBlocks flattenBlankNodeBlocks(const OwnedBlocks& ownedBlocks);

// Everything that is needed to read the permutations of the old index (with
// the delta triples applied) and to remap their `Id`s to those of the new
// index.
//
// NOTE:
// The ranges returned by the member functions refer to the `RemappingContext`
// and to the objects it refers to. All of them have to outlive these ranges.
struct RemappingContext {
  // The delta triples of the old index.
  const LocatedTriplesSharedState& locatedTriplesSharedState_;
  // The mapping from the local vocab `Id`s to vocab `Id`s of the new index.
  const LocalVocabMapping& localVocabMapping_;
  // The positions at which the local vocab entries are inserted into the
  // vocabulary, for remapping the vocab `Id`s of the old index.
  const InsertionPositions& insertionPositions_;
  // The blocks of blank node indices that are in use, see
  // `flattenBlankNodeBlocks`.
  const BlankNodeBlocks& blankNodeBlocks_;
  // The smallest blank node index that was allocated at runtime. The blank
  // node indices below it are part of the old index itself (without the delta
  // triples) and stay as they are.
  uint64_t minBlankNodeIndex_;
  // The handle for cancelling the reading of the old index.
  const ad_utility::SharedCancellationHandle& cancellationHandle_;
  // The executor on which the blocks are read.
  qlever::Executor executor_;

  // Read the blocks of the given `permutation` according to
  // `blockMetadataRanges` and remap their `Id`s to those of the new index. The
  // local vocab `Id`s are remapped according to `localVocabMapping_` and the
  // vocab `Id`s according to `insertionPositions_` (both become vocab `Id`s of
  // the new vocabulary). The blank node `Id`s are remapped according to
  // `blankNodeBlocks_`. The blocks are read on the `executor_`.
  ad_utility::InputRangeTypeErased<IdTableStatic<0>> readIndexAndRemap(
      const Permutation& permutation,
      const BlockMetadataRanges& blockMetadataRanges,
      ql::span<const ColumnIndex> additionalColumns) const;

  // Read all the blocks of the `permutation` with `readIndexAndRemap`, and
  // report the number of processed triples to `progress` per block. Return
  // the number of columns and the blocks.
  //
  // NOTE: The returned range only refers to `progress`, so the callable behind
  // it must outlive the range.
  std::pair<size_t, ad_utility::InputRangeTypeErased<IdTableStatic<0>>>
  readPermutationWithProgress(const Permutation& permutation,
                              absl::FunctionRef<void(size_t)> progress) const;
};

// Get the number of columns in the given `blockMetadataRanges`. If this cannot
// be determined, return 4 as a "safe" default, representing subject + predicate
// + object + graph. Additional columns other than graph are only used for
// patterns, which are currently not updated for index rebuilds. So it doesn't
// matter if the columns are actually missing, or present but filled with
// `Id::makeUndefined()`.
size_t getNumColumns(const BlockMetadataRanges& blockMetadataRanges);

// Create a `boost::asio::awaitable<void>` that writes a pair of new
// permutations according to the settings of `newIndex`, based on the data of
// the current index. The old permutations are read and the new ones are
// written on the executor of the `context` (see
// `RemappingContext::readIndexAndRemap` and
// `IndexImpl::createPermutationWithoutMetadata`). `progress` is called
// (possibly from several threads) with the number of newly processed triples,
// for progress reporting; it defaults to a no-op.
boost::asio::awaitable<void> createPermutationWriterTask(
    IndexImpl& newIndex, const Permutation& permutationA,
    const Permutation& permutationB, bool isInternal,
    const RemappingContext& context,
    absl::AnyInvocable<void(size_t) const> progress = ad_utility::noop);

// Like `createPermutationWriterTask`, but for a single (non-internal)
// `permutation` whose twin (the permutation with the same first column and the
// other two columns swapped) is not loaded, see
// `IndexImpl::createPermutationWithoutTwin`.
boost::asio::awaitable<void> createSinglePermutationWriterTask(
    IndexImpl& newIndex, const Permutation& permutation,
    const RemappingContext& context,
    absl::AnyInvocable<void(size_t) const> progress = ad_utility::noop);

// Analyze how many columns the new permutation will have and which additional
// columns it will have based on the given `blockMetadataRanges`. The number of
// columns is determined by the number of offsets in the metadata of the first
// block. The additional columns are determined by the number of columns and
// just filled in increasing order starting from `ADDITIONAL_COLUMN_GRAPH_ID`.
std::pair<size_t, std::vector<ColumnIndex>>
getNumberOfColumnsAndAdditionalColumns(
    const BlockMetadataRanges& blockMetadataRanges);

}  // namespace qlever::indexRebuilder

#endif  // QLEVER_SRC_INDEX_INDEXREBUILDERIMPL_H
