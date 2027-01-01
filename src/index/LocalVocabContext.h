// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_LOCALVOCABCONTEXT_H
#define QLEVER_SRC_INDEX_LOCALVOCABCONTEXT_H

#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>
#include <variant>

#include "global/Id.h"
#include "global/VocabIndex.h"

namespace ad_utility {
class BlankNodeManager;
}

// The interface that a `LocalVocabEntry` requires from the index it belongs to.
// A `LocalVocabEntry` stores a word that has to be comparable to the words in
// the index's vocabulary, no matter whether it is contained in that vocabulary
// or not. It therefore needs to look up where in the vocabulary the word is
// stored, or would be stored, which is what this interface provides.
//
// NOTE: This is deliberately restricted to the operations that
// `LocalVocabEntry` actually performs, and in particular does not expose the
// vocabulary itself. Comparing two `Id`s calls into `LocalVocabEntry` (see
// `ValueId::compareThreeWay`), so every library that compares `Id`s depends on
// `LocalVocabEntry`. Keeping this interface abstract and minimal is what allows
// those libraries to be independent of the (much larger) `index` library.
//
// The only implementation of this interface is `LocalVocabContextImpl`. There
// must be exactly one instance of it per index, because
// `LocalVocabEntry::compareThreeWay` checks that two entries belong to the same
// index by comparing the context POINTERS.
class LocalVocabContext {
 public:
  // The bounds of the range in the vocabulary in which a word is stored, or in
  // which it would be stored if it is not contained. As usual, the lower bound
  // is inclusive and the upper bound is not, so `first == second` means that
  // the word is not contained in the vocabulary.
  using VocabBounds = std::pair<VocabIndex, VocabIndex>;

  // The result of `lookupWordInVocabularies` below: either the `Id` of a word
  // that is contained in one of the vocabularies of the index, or the bounds of
  // the position of a word that is contained in none of them.
  using IdOrVocabBounds = std::variant<Id, VocabBounds>;

  virtual ~LocalVocabContext();

  // Compare the two given words using the collation of the vocabulary at the
  // `TOTAL` level. Return a value less than, equal to, or greater than zero if
  // `a` is smaller than, equal to, or greater than `b`.
  virtual int compareWords(std::string_view a, std::string_view b) const = 0;

  // Return the bounds of `word` in the vocabulary, see `VocabBounds`.
  virtual VocabBounds getPositionOfWord(std::string_view word) const = 0;

  // Compare the words `a` and `b` in the *semantic* order: first by the
  // underlying vocabularies to which they belong (see `getSubVocabularyOfWord`
  // below), and then by `compareWords`. This is exactly the order of the words
  // in the vocabulary of the main index, extended to words that are not stored
  // there. The return value is the same as for `compareWords`.
  int compareWordsSemantically(std::string_view a, std::string_view b) const;

  // Compare the words of the two given `Id`s in the semantic order (see
  // `compareWordsSemantically` above). Each `Id` has to be of type
  // `VocabIndex`, `LocalVocabIndex`, or `SecondaryVocabIndex`. The return value
  // is the same as for `compareWords`.
  //
  // This function, `getSemanticPositionInMainVocab` below, and
  // `ValueId::compareThreeWay` have different purposes. For example, let the
  // main vocabulary consist of `<a>` (index 0) and `<c>` (index 1), and the
  // secondary vocabulary of `<b>`. Then:
  //
  // 1. `ValueId::compareThreeWay` yields `<a>` < `<c>` < `<b>`, because it
  //    implements the *internal* order, in which all words of the secondary
  //    vocabulary come after all words of the main vocabulary. Use it for
  //    everything that has to agree with the order in which the index scans
  //    emit their `Id`s (joins, `DISTINCT`, `GROUP BY`, etc.).
  // 2. `compareIdsSemantically` yields `<a>` < `<b>` < `<c>`. Use it to compare
  //    two given `Id`s for `FILTER` or `ORDER BY`.
  // 3. `getSemanticPositionInMainVocab` returns the range `[1, 2)` for `<c>`,
  //    and the empty range `[1, 1)` for `<b>`, which would be stored directly
  //    before `<c>`. Use it to find the position of one word in a sorted range
  //    of `Id`s of type `VocabIndex` via binary search, for example for a range
  //    filter `?x < <b>`. The binary search then only has to compare indices.
  //
  // The last two always agree: a word with a smaller position is also
  // semantically smaller.
  //
  // NOTE: This function and `getSemanticPositionInMainVocab` below are meant
  // for `ValueIdComparators.h`, which does not use them yet, see the `TODO` at
  // `valueIdComparators::detail::compareIdsImpl`.
  //
  // NOTE: Two `Id`s of type `VocabIndex` are compared by their indices, which
  // is cheap. In all other cases, the words of both `Id`s are looked up.
  // TODO<joka921> Once the secondary vocabulary stores the position of each of
  // its words in the main vocabulary, most of the comparisons between the two
  // vocabularies can use those positions instead.
  virtual int compareIdsSemantically(Id a, Id b) const = 0;

  // Return the position at which the word of the given `Id` is, or would be,
  // stored in the vocabulary of the main index (see `VocabBounds`, and the
  // example at `compareIdsSemantically`, which supports the same types of
  // `Id`s). In contrast to `LocalVocabEntry::positionInVocab()`, this is a
  // position in the *main* vocabulary even if the word is stored in the
  // secondary vocabulary.
  virtual VocabBounds getSemanticPositionInMainVocab(Id id) const = 0;

  // Return true iff this index has a secondary vocabulary at all (see
  // `index/vocabulary/SecondaryVocabulary.h`). This is the cheap check that
  // lets `LocalVocabEntry::compareThreeWay` skip the (expensive) lookup of the
  // position in the vocabulary, which is only needed if there is a secondary
  // vocabulary.
  virtual bool hasSecondaryVocabulary() const = 0;

  // Return the number of the underlying vocabulary to which `word` belongs if
  // the vocabulary of this index is split into several vocabularies (see
  // `SplitVocabulary`, which stores the WKT literals separately), and zero
  // otherwise. All the words of an underlying vocabulary are positioned after
  // all the words of the underlying vocabularies with a smaller number.
  //
  // NOTE: This only looks at `word` itself, so it is cheap, unlike
  // `getPositionOfWord`.
  virtual uint8_t getSubVocabularyOfWord(std::string_view word) const = 0;

  // Look up `word` in the secondary vocabulary of this index (see
  // `index/vocabulary/SecondaryVocabulary.h`). Return `std::nullopt` if it is
  // not contained there, and in particular also if the index has no secondary
  // vocabulary at all. Note that the secondary vocabulary is disjoint from the
  // vocabulary of the main index, so this only has to be called if
  // `getPositionOfWord` above has already reported that `word` is not contained
  // in the latter.
  virtual std::optional<SecondaryVocabIndex> getSecondaryVocabIndex(
      std::string_view word) const = 0;

  // Try to encode `word` directly in an `Id` instead of looking it up in the
  // vocabulary (see the `EncodedIriManager`). Return `std::nullopt` if `word`
  // cannot be encoded that way.
  virtual std::optional<Id> encodeAsId(std::string_view word) const = 0;

  // Look up `word` in the vocabularies of this index. Return its `Id` if it is
  // contained in the vocabulary of the main index (an `Id` of type
  // `VocabIndex`) or in the secondary vocabulary (an `Id` of type
  // `SecondaryVocabIndex`), and else the bounds of the position at which it
  // would be sorted into the vocabulary of the main index (in which case the
  // two bounds are equal, see `VocabBounds`).
  //
  // NOTE: This function is deliberately not virtual, but implemented in terms
  // of the virtual functions above. It is the single place that knows how the
  // two vocabularies play together, so that all its callers agree on that, in
  // particular `LocalVocabEntry::positionInVocabExpensiveCase()` and
  // `toValueIdOrBounds()` (see `index/TripleComponentConversions.h`). Those two
  // have to agree, because the latter passes the position that it computes to
  // the corresponding constructor of `LocalVocabEntry`, which checks it against
  // the former.
  //
  // NOTE: This function does not try to encode `word` directly in an `Id` (see
  // `encodeAsId` above), which its callers have to do themselves if they want
  // it, and before calling this function.
  IdOrVocabBounds lookupWordInVocabularies(std::string_view word) const;

  // Return the manager for the blank nodes of this index.
  //
  // NOTE: `LocalVocabEntry` itself does not need this. It is required when a
  // complete `LocalVocab` is deserialized (see `deserializeLocalVocab` in
  // `util/serializer/TripleSerializer.h`), which has only this interface at
  // hand, so that the blank node manager would otherwise have to be threaded
  // through the same call chains a second time.
  virtual ad_utility::BlankNodeManager* getBlankNodeManager() const = 0;

  // Return the range `[begin, end)` of the IRIs in the vocabulary of the main
  // index, see `Vocabulary::getRangeOfIris`. `OrderByComparator` uses this to
  // tell the literals from the IRIs.
  //
  // NOTE: `LocalVocabEntry` doesn't need this, but `ORDER BY` and `MIN`/`MAX`
  // have this interface at hand.
  virtual std::pair<VocabIndex, VocabIndex> getRangeOfIrisInVocabulary()
      const = 0;
};

#endif  // QLEVER_SRC_INDEX_LOCALVOCABCONTEXT_H
