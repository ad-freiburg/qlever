//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

#ifndef QLEVER_SRC_INDEX_INDEXREBUILDERTYPES_H
#define QLEVER_SRC_INDEX_INDEXREBUILDERTYPES_H

#include <cstdint>
#include <utility>
#include <vector>

#include "global/Id.h"
#include "global/IndexTypes.h"
#include "util/BlankNodeManager.h"
#include "util/HashMap.h"

namespace qlever::indexRebuilder {
using OwnedBlocksEntry =
    ad_utility::BlankNodeManager::LocalBlankNodeManager::OwnedBlocksEntry;
using OwnedBlocks = std::vector<OwnedBlocksEntry>;
// The positions at which the new words of a rebuild (the entries of the local
// vocab) are inserted into the vocabulary of the old index, in sorted order.
// A position is the `VocabIndex` of the first old word that is larger than the
// new word (or the past-the-end index if there is none), so several new words
// can have the same position.
//
// The vocabulary can consist of several underlying vocabularies (see
// `SplitVocabulary`), each with positions of its own, and the topmost bits of
// a `VocabIndex` (the `subVocabularyBitMask`) say to which of them a word
// belongs. The index of an old word then only grows by the number of new
// words that were inserted before it INTO THE SAME underlying vocabulary.
//
// NOTE: With a geo cell grid, the `VocabIndex` of a WKT literal additionally
// holds the grid cell of the literal between the bits for the underlying
// vocabulary and the bits for the position (see `GeoVocabulary`). The
// positions are sorted by cell there, so that the order of the indices is
// still the order of the positions, and a word never changes its cell. This
// class therefore needs no special treatment for the grid.
class InsertionPositions {
 private:
  std::vector<VocabIndex> positions_;
  uint64_t subVocabularyBitMask_ = 0;
  // For each underlying vocabulary with at least one position, the bits that
  // identify it and the index of its first position in `positions_`, in
  // sorted order.
  struct SubVocabulary {
    uint64_t bits_;
    size_t firstPosition_;
  };
  std::vector<SubVocabulary> subVocabularies_;

 public:
  InsertionPositions() = default;

  // The `positions` must be sorted. The default for the mask is right when
  // there is only one underlying vocabulary.
  explicit InsertionPositions(std::vector<VocabIndex> positions,
                              uint64_t subVocabularyBitMask = 0)
      : positions_{std::move(positions)},
        subVocabularyBitMask_{subVocabularyBitMask} {
    for (size_t i = 0; i < positions_.size(); ++i) {
      uint64_t bits = positions_[i].get() & subVocabularyBitMask_;
      if (subVocabularies_.empty() || subVocabularies_.back().bits_ != bits) {
        subVocabularies_.push_back({bits, i});
      }
    }
  }

  const std::vector<VocabIndex>& positions() const { return positions_; }

  // The number of positions that belong to an underlying vocabulary before
  // the one of `index`.
  size_t numPositionsInPreviousSubVocabularies(VocabIndex index) const {
    uint64_t bits = index.get() & subVocabularyBitMask_;
    for (const auto& subVocabulary : subVocabularies_) {
      if (subVocabulary.bits_ >= bits) {
        return subVocabulary.firstPosition_;
      }
    }
    return positions_.size();
  }
};
using LocalVocabMapping = ad_utility::HashMap<Id::T, Id>;
using BlankNodeBlocks = std::vector<uint64_t>;

// Helper struct that groups together the data required to remap IDs from the
// old index to the new index after a rebuild.
struct IndexRebuildMapping {
  InsertionPositions insertionPositions_;
  LocalVocabMapping localVocabMapping_;
  BlankNodeBlocks blankNodeBlocks_;
  uint64_t minBlankNodeIndex_;
};
}  // namespace qlever::indexRebuilder

#endif  // QLEVER_SRC_INDEX_INDEXREBUILDERTYPES_H
