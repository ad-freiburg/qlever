//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_INDEXREBUILDER_H
#define QLEVER_SRC_INDEX_INDEXREBUILDER_H

#include <optional>
#include <string>
#include <vector>

#include "global/IndexTypes.h"
#include "index/DeltaTriples.h"
#include "index/IndexImpl.h"
#include "index/IndexRebuilderTypes.h"
#include "index/vocabulary/PolymorphicVocabulary.h"
#include "util/CancellationHandle.h"
#include "util/Executor.h"

namespace qlever {

namespace indexRebuilder {

// For each underlying vocabulary of a split vocabulary (see `SplitVocabulary`),
// the number of `insertionPositions` that belong to the underlying
// vocabularies before it. For a vocabulary that is not split, and for the first
// underlying vocabulary, this is zero.
//
// NOTE: Each underlying vocabulary numbers its words on its own, so these
// insertions must not shift the index of a word. The numbers only depend on the
// `insertionPositions`, so they can be computed once for all `Id`s.
class NumInsertionsIntoPreviousVocabularies {
 public:
  explicit NumInsertionsIntoPreviousVocabularies(
      const InsertionPositions& insertionPositions);

  // Return the number for the underlying vocabulary of `value`.
  size_t operator()(VocabIndex value) const {
    return numInsertions_
        [(value.get() & PolymorphicVocabulary::splitVocabularyMarkerBitMask) >>
         PolymorphicVocabulary::splitVocabularyMarkerShift];
  }

 private:
  std::array<size_t, PolymorphicVocabulary::maxNumUnderlyingVocabularies>
      numInsertions_;
};

// Map old vocab `Id`s to new vocab `Id`s according to the given
// `insertionPositions`. This is the most performance critical code of the
// rebuild.
// If the extra `hint` argument is provided, first optimistically check whether
// `hint` (confirmed against `hint - 1`) or `hint + 1` is already the right
// position before doing binary search. This can significantly speed up
// remapping when there are long sequences of ids that are mostly monotonically
// increasing. Once the call returns, `hint` will be updated to the position of
// the remapped id, so that the next call can use it as a hint.
//
// NOTE: For a split vocabulary (see `SplitVocabulary`), an `Id` is only shifted
// by the insertions into its own underlying vocabulary.
//
// The last overload takes the numbers from a
// `NumInsertionsIntoPreviousVocabularies` (see below) instead of computing
// them for each `Id`.
Id remapVocabId(Id original, const InsertionPositions& insertionPositions);
Id remapVocabId(Id original, const InsertionPositions& insertionPositions,
                size_t& hint);
Id remapVocabId(
    Id original, const InsertionPositions& insertionPositions, size_t& hint,
    const NumInsertionsIntoPreviousVocabularies& numInsertionsBefore);

// Remaps a blank node `Id` to another blank node `Id` to reduce the gaps in the
// id space left by random allocation of blank node ids. Return an empty
// optional if the blank node cannot be remapped given the provided mapping.
std::optional<Id> tryRemapBlankNodeId(Id original,
                                      const BlankNodeBlocks& blankNodeBlocks,
                                      uint64_t minBlankNodeIndex);

// Remaps a blank node `Id` to another blank node `Id` to reduce the gaps in the
// id space left by random allocation of blank node ids.
Id remapBlankNodeId(Id original, const BlankNodeBlocks& blankNodeBlocks,
                    uint64_t minBlankNodeIndex);
}  // namespace indexRebuilder

// Build a new index based on the existing state of the engine.
// The new index will be written at the path specified by `newIndexName`.
// The progress of this operation will be logged to the file specified by
// `logFileName` (even though some progress will be visible in non-deterministic
// order in the main log due to concurrency).
// `locatedTriplesSharedState`, `entries`, and `ownedBlocks` are the state of
// the engine that is relevant for the rebuild and that is needed to build the
// new index.
// `cancellationHandle` can be used to cancel the rebuild. In this case, the new
// index will be left in an incomplete state and should be deleted by the
// caller.
// The old permutations are read and the new ones are written on the
// `executor`, by at most `rebuild-index-max-num-threads` tasks at the same time
// (for the whole rebuild together).
// Return the datastructures used for mapping to be used in further
// post-processing.
indexRebuilder::IndexRebuildMapping materializeToIndex(
    const IndexImpl& index, const std::string& newIndexName,
    const LocatedTriplesSharedState& locatedTriplesSharedState,
    const std::vector<LocalVocabIndex>& entries,
    const indexRebuilder::OwnedBlocks& ownedBlocks,
    const ad_utility::SharedCancellationHandle& cancellationHandle,
    qlever::Executor executor, const std::string& logFileName);

}  // namespace qlever

#endif  // QLEVER_SRC_INDEX_INDEXREBUILDER_H
