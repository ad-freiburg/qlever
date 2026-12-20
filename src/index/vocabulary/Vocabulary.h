// Copyright 2011 - 2025
// University of Freiburg
// Chair of Algorithms and Data Structures
//
// Authors: Björn Buchhold <buchhold@gmail.com>
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>
//          Christoph Ullinger <ullingec@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_INDEX_VOCABULARY_VOCABULARY_H
#define QLEVER_SRC_INDEX_VOCABULARY_VOCABULARY_H

#include <cassert>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "backports/three_way_comparison.h"
#include "index/vocabulary/StringSortComparator.h"
#include "index/vocabulary/UnicodeVocabulary.h"
#include "index/vocabulary/VocabularyInMemory.h"
#include "rdfTypes/GeometryInfo.h"
#include "util/Exception.h"
#include "util/HashSet.h"
#include "util/serializer/ByteBufferSerializer.h"

template <typename IndexT = WordVocabIndex>
class IdRange {
 public:
  IdRange() = default;
  IdRange(IndexT first, IndexT last) : first_(first), last_(last) {
    AD_CORRECTNESS_CHECK(first <= last);
  }
  IndexT first() const { return first_; }
  IndexT last() const { return last_; }

 private:
  IndexT first_{};
  IndexT last_{};
};

// Stream operator for convenience.
template <typename IndexType>
inline std::ostream& operator<<(std::ostream& stream,
                                const IdRange<IndexType>& idRange) {
  return stream << '[' << idRange.first_ << ", " << idRange.last_ << ']';
}

// A vocabulary. Wraps a vector of strings and provides additional methods for
// retrieval. It is templated on the type of the underlying vocabulary
// implementation, which can be any of the implementations in the
// `index/vocabulary` directory
template <typename UnderlyingVocabulary, typename ComparatorType,
          typename IndexT>
class Vocabulary {
 public:
  // The index ranges for a prefix + a function to check whether a given index
  // is contained in one of them.
  //
  // NOTE: There are currently two ranges, one for the internal and one for the
  // external vocabulary. It would be easy to add more ranges.
  struct PrefixRanges {
   public:
    using Ranges = std::array<std::pair<IndexT, IndexT>, 1>;

   private:
    Ranges ranges_{};

   public:
    PrefixRanges() = default;
    explicit PrefixRanges(const Ranges& ranges);
    const Ranges& ranges() const { return ranges_; }
    bool contain(IndexT index) const;

    QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(PrefixRanges, ranges_)
  };

 private:
  // The different type of data that is stored in the vocabulary
  enum class Datatypes { Literal, Iri, Float, Date };

  // If a literal uses one of these language tags or starts with one of these
  // prefixes, it will be externalized. By default, everything is externalized.
  // Both of these settings can be overridden using the `settings.json` file.
  //
  // NOTE: Qlever-internal prefixes are currently always internalized, no matter
  // how `internalizedLangs_` and `externalizedPrefixes_` are set.
  std::vector<std::string> internalizedLangs_;
  std::vector<std::string> externalizedPrefixes_{""};

  using VocabularyWithUnicodeComparator =
      UnicodeVocabulary<UnderlyingVocabulary, ComparatorType>;

  VocabularyWithUnicodeComparator vocabulary_;

  // ID ranges for IRIs and literals. Used for the efficient computation of the
  // `isIRI` and `isLiteral` functions.
  PrefixRanges prefixRangesIris_;
  PrefixRanges prefixRangesLiterals_;

 public:
  using SortLevel = typename ComparatorType::Level;
  using IndexType = IndexT;
  // The type that is returned by the `operator[]` of this vocabulary. Typically
  // either `std::string` or `std::string_view`.
  using AccessReturnType =
      decltype(std::declval<const UnderlyingVocabulary&>()[0]);

  Vocabulary() = default;
  Vocabulary& operator=(Vocabulary&&) noexcept = default;
  Vocabulary(Vocabulary&&) noexcept = default;

  virtual ~Vocabulary() = default;

  //! Read the vocabulary from file.
  void readFromFile(const std::string& filename);

  // Get the word with the given `idx`. Throw if the `idx` is not contained
  // in the vocabulary.
  AccessReturnType operator[](IndexType idx) const;

  //! Get the number of words in the vocabulary.
  [[nodiscard]] size_t size() const { return vocabulary_.size(); }

  // Delegate to `scanAll` of the underlying vocabulary.
  auto scanAll() const { return vocabulary_.scanAll(); }

  // Batch lookup: look up multiple indices at once and return their words.
  VocabBatchLookupResult lookupBatch(ql::span<const size_t> indices) const;

  // Streaming variant of batch lookup.
  VocabLookupOutput lookupBatchesStreamed(VocabLookupInput input) const;

  // Get an Id from the vocabulary for some full word (not prefix of a word).
  // Return a boolean value that signals if the word was found. If the word was
  // not found, the lower bound for the word is stored in idx, otherwise the
  // index of the word.
  bool getId(std::string_view word, IndexType* idx) const;

  // Retrieves a precomputed `GeometryInfo` object from the (possibly)
  // underlying `GeoVocabulary`. This function returns a `GeometryInfo` object
  // if and only if a `GeoVocabulary` is used and the given index points to a
  // valid geometry in this `GeoVocabulary`. In all other cases, `std::nullopt`
  // is returned.
  std::optional<ad_utility::GeometryInfo> getGeoInfo(IndexType idx) const;

  // This function determines if precomputed `GeometryInfo` is available for
  // this vocabulary. More specifically, `isGeoInfoAvailable` returns `true` if
  // there is an underlying `GeoVocabulary` such that `getGeoInfo` will return a
  // `GeometryInfo` object for all indices pointing to valid geometries in the
  // `GeoVocabulary`. If this function returns `false`, `getGeoInfo` will return
  // `std::nullopt` for any input, because no precomputed `GeometryInfo` is
  // available.
  bool isGeoInfoAvailable() const;

  // Get the index range for the given prefix or `std::nullopt` if no word with
  // the given prefix exists in the vocabulary.
  //
  // TODO<discovered by joka921>: This is only used for the text index, and
  // uses a range, where the last index is still within the range which is
  // against C++ conventions! Consider using the `prefix_range` function.
  //
  // NOTE: Unlike `prefixRanges`, this only looks in the internal vocabulary,
  // which is OK because for the text index, the external vocabulary is always
  // empty.
  std::optional<IdRange<IndexType>> getIdRangeForFullTextPrefix(
      const std::string& word) const;

  // only used during Index building, not needed for compressed vocabulary
  void createFromSet(const ad_utility::HashSet<std::string>& set,
                     const std::string& filename);

  static bool stringIsLiteral(std::string_view s);

  // Return true iff the word with the given `index` is an IRI or a literal,
  // respectively.
  //
  // NOTE: The words of all but the first underlying vocabulary of a split
  // vocabulary are literals (for example, the WKT literals of a geo-split
  // vocabulary, see `SplitVocabulary`). Their indices carry a marker bit and
  // hence lie outside of `prefixRangesLiterals_`.
  bool isIri(IndexT index) const { return prefixRangesIris_.contain(index); }
  bool isLiteral(IndexT index) const {
    return prefixRangesLiterals_.contain(index) ||
           (index.get() &
            PolymorphicVocabulary::splitVocabularyMarkerBitMask) != 0;
  }

  // Return the range `[begin, end)` of the indices of the IRIs. The literals
  // come before it. The WKT literals of a geo-split vocabulary come after it
  // (their indices carry a marker bit, see `SplitVocabulary`), as do the
  // internal language-tagged predicates like `@en@<...>`.
  std::pair<IndexT, IndexT> getRangeOfIris() const {
    return prefixRangesIris_.ranges()[0];
  }

  bool shouldBeExternalized(std::string_view word) const;

  bool shouldEntityBeExternalized(std::string_view word) const;

  bool shouldLiteralBeExternalized(std::string_view word) const;

  static std::string_view getLanguage(std::string_view literal);

  // set the list of prefixes for words which will become part of the
  // externalized vocabulary. Good for entity names that normally don't appear
  // in queries or results but take a lot of space (e.g. Wikidata statements)
  //
  // StringRange prefixes can be of any type where
  // for (const string& el : prefixes {}
  // works
  template <class StringRange>
  void initializeExternalizePrefixes(const StringRange& prefixes);

  // set the list of languages (in "en" language code format) that should be
  // kept internalized. By default this is just English
  //
  // StringRange prefixes can be of any type where
  // for (const string& el : prefixes {}
  // works
  template <class StringRange>
  void initializeInternalizedLangs(const StringRange& prefixes);

  void setLocale(const std::string& language, const std::string& country,
                 bool ignorePunctuation);

  // _____________________________________________________________________
  const ComparatorType& getCaseComparator() const {
    return vocabulary_.getComparator();
  }

  // Get prefix ranges for the given prefix.
  PrefixRanges prefixRanges(std::string_view prefix) const;

  [[nodiscard]] const LocaleManager& getLocaleManager() const {
    return getCaseComparator().getLocaleManager();
  }

  // Wraps std::lower_bound and returns an index instead of an iterator
  IndexType lower_bound(std::string_view word,
                        const SortLevel level = SortLevel::QUARTERNARY) const;

  // _______________________________________________________________
  IndexType upper_bound(const std::string& word,
                        SortLevel level = SortLevel::QUARTERNARY) const;

  // The position where a word is stored or would be stored if it does not
  // exist. Unlike `lower_bound` and `upper_bound`, this function works with
  // full words, not prefixes. Currently used for `LocalVocabEntry`.
  std::pair<IndexType, IndexType> getPositionOfWord(
      std::string_view word) const;

  // Get a writer for the vocab that has an `operator()` method to
  // which the single words + the information whether they shall be cached in
  // the internal vocabulary  have to be pushed one by one to add words to the
  // vocabulary.
  auto makeWordWriterPtr(const std::string& filename) const {
    return vocabulary_.getUnderlyingVocabulary().makeDiskWriterPtr(filename);
  }

  // The parallel counterpart of `makeWordWriterPtr`, see
  // `ParallelWordWriterBase` in `index/vocabulary/VocabularyTypes.h`.
  auto makeParallelWriterPtr(const std::string& filename) const {
    return vocabulary_.getUnderlyingVocabulary().makeParallelWriterPtr(
        filename);
  }

  // Return a reference to the vocabulary that actually holds the words, i.e.
  // the vocabulary below the wrapping `UnicodeVocabulary`. The latter is
  // bypassed because its only additional state is a comparator (see
  // `applyToUnderlyingZeroCopyVocab` below).
  const UnderlyingVocabulary& getUnderlyingVocabulary() const {
    return vocabulary_.getUnderlyingVocabulary();
  }

  // If the `UnderlyingVocabulary` is a `PolymorphicVocabulary`, close the
  // vocabulary and set the type of the vocabulary according to the `type`
  // argument (see the `PolymorphicVocabulary` class for details).
  void resetToType(ad_utility::VocabularyType type) {
    if constexpr (std::is_same_v<UnderlyingVocabulary, PolymorphicVocabulary>) {
      vocabulary_.getUnderlyingVocabulary().resetToType(type);
    }
  }

  // Set the geo cell grid on the word comparator (which then orders WKT
  // literals by their grid cell, see `TripleComponentComparator`) and on the
  // geo vocabulary (see `GeoVocabulary`). Must happen before the vocabulary
  // is opened or written, and after `setLocale`, which recreates the
  // comparator. No-op unless the underlying vocabulary might have a grid (see
  // `MaybeProvidesGeoCellGrid`).
  void setGeoCellGrid(std::optional<ad_utility::GeoCellGrid> grid) {
    if constexpr (MaybeProvidesGeoCellGrid<UnderlyingVocabulary>) {
      vocabulary_.getComparator().setGeoCellGrid(grid);
      vocabulary_.getUnderlyingVocabulary().setGeoCellGrid(std::move(grid));
    }
  }

  // Let the writers of the geo vocabulary (if there is one) build its
  // `sj::GeometryStore`, see `GeoVocabulary::setBuildGeometryStore`.
  void setBuildGeometryStore(bool buildGeometryStore) {
    if constexpr (MaybeProvidesGeometryInfo<UnderlyingVocabulary>) {
      vocabulary_.getUnderlyingVocabulary().setBuildGeometryStore(
          buildGeometryStore);
    }
  }

  // Update the path of the `sj::GeometryStore` of the geo vocabulary (if
  // there is one) after the files of the vocabulary were moved, see
  // `GeoVocabulary::relocateGeometryStore`.
  void relocateGeometryStore(std::string_view oldFilenamePrefix,
                             std::string_view newFilenamePrefix) {
    if constexpr (MaybeProvidesGeometryInfo<UnderlyingVocabulary>) {
      vocabulary_.getUnderlyingVocabulary().relocateGeometryStore(
          oldFilenamePrefix, newFilenamePrefix);
    }
  }

  // The geo cell grid of the geo vocabulary, or `std::nullopt` if there is
  // none.
  std::optional<ad_utility::GeoCellGrid> getGeoCellGrid() const {
    if constexpr (MaybeProvidesGeoCellGrid<UnderlyingVocabulary>) {
      return vocabulary_.getUnderlyingVocabulary().getGeoCellGrid();
    } else {
      return std::nullopt;
    }
  }

  // The prefix of the files of the `sj::GeometryStore` of the geo vocabulary,
  // or `std::nullopt` if there is none (see
  // `GeoVocabulary::getGeometryStorePrefix`).
  std::optional<std::string> getGeometryStorePrefix() const {
    if constexpr (MaybeProvidesGeometryInfo<UnderlyingVocabulary>) {
      return vocabulary_.getUnderlyingVocabulary().getGeometryStorePrefix();
    } else {
      return std::nullopt;
    }
  }

  // The position of the word with the given index in the geo vocabulary, or
  // `std::nullopt` if it is not in the geo vocabulary. This is the position
  // in its `GeoVocabulary::geometryStoreGid`.
  std::optional<uint64_t> getGeoVocabularyPosition(IndexType idx) const {
    if constexpr (MaybeProvidesGeometryInfo<UnderlyingVocabulary>) {
      return vocabulary_.getUnderlyingVocabulary().getGeoVocabularyPosition(
          idx.get());
    } else {
      return std::nullopt;
    }
  }

  // Replace the words of the currently held vocabulary with a non-owning,
  // zero-copy view directly into `serializer`'s buffer (see e.g.
  // `VocabularyInMemory::fromZeroCopyDeserializer`). This only works for
  // vocabulary implementations that support zero-copy deserialization (see
  // `VocabularySupportsZeroCopy`): a bare `VocabularyInMemory`, or a
  // `CompressedVocabulary` wrapping such a vocabulary. If
  // `UnderlyingVocabulary` is a `PolymorphicVocabulary`, the currently active
  // alternative is deserialized in place (the caller has to ensure via
  // `resetToType` that the active alternative matches the blob's format); if it
  // is a concrete type that does not support zero-copy, this fails to compile
  // (via a `static_assert`). Note that the wrapping `UnicodeVocabulary` is
  // bypassed by `applyToUnderlyingZeroCopyVocab` (via
  // `UnicodeVocabulary::getUnderlyingVocabulary()`), so its comparator is left
  // untouched and is not part of the blob. The vocabulary is only valid as long
  // as the memory backing `serializer`'s buffer is valid and unchanged.
  CPP_template(typename Serializer)(
      requires ad_utility::serialization::ZeroCopyReadSerializer<Serializer>)
  void loadFromZeroCopyDeserializer(Serializer& serializer) {
    applyToUnderlyingZeroCopyVocab(
        *this, "Loading a vocabulary from", [&serializer](auto& vocab) {
          using T = std::decay_t<decltype(vocab)>;
          vocab = T::fromZeroCopyDeserializer(serializer);
        });
    computePrefixRanges();
  }

  // Serialize the currently held vocabulary to `serializer`, in a format that
  // can later be read back via `loadFromZeroCopyDeserializer`. Only possible
  // if the vocabulary implementation currently in use supports zero-copy
  // deserialization (see `VocabularySupportsZeroCopy`). For a
  // `PolymorphicVocabulary`, this depends on the currently active alternative
  // (as set via `resetToType`/`open`) and throws otherwise; for a concrete
  // `UnderlyingVocabulary` that does not support zero-copy, this fails to
  // compile (via a `static_assert`). The written format is exactly the
  // vocabulary's regular (aligned) serialization; the zero-copy read path just
  // reads it back without copying the (large) word data.
  CPP_template(typename Serializer)(
      requires ad_utility::serialization::WriteSerializer<Serializer>)
  void writeAsZeroCopyBlob(Serializer& serializer) const {
    applyToUnderlyingZeroCopyVocab(
        *this, "Writing a vocabulary to",
        [&serializer](const auto& vocab) { serializer << vocab; });
  }

 private:
  // Compute `prefixRangesIris_` and `prefixRangesLiterals_` for the currently
  // held words. Must be called whenever the words are (re)loaded.
  void computePrefixRanges();

  // Apply `function` to the vocabulary that actually holds the words, i.e. to
  // the vocabulary below the wrapping `UnicodeVocabulary` (whose comparator
  // plays no role for a zero-copy blob and is therefore neither written nor
  // read). If `UnderlyingVocabulary` is a `PolymorphicVocabulary`, delegate to
  // its `applyToZeroCopyCapableVocabulary`, which dispatches to the currently
  // active alternative and throws if that alternative does not support
  // zero-copy; `operation` describes the attempted operation and is expected to
  // read like `"Loading a vocabulary from"`.
  // Otherwise `UnderlyingVocabulary` is a concrete type that has to support
  // zero-copy, which is checked via a `static_assert`. The vocabulary is passed
  // to `function` as a reference, so that `function` can either read from it
  // (for writing a blob) or overwrite it (for reading a blob). `self` is a
  // deduced (possibly `const`) reference to `*this`, so that a single
  // implementation serves both directions.
  template <typename Self, typename Function>
  static void applyToUnderlyingZeroCopyVocab(Self& self,
                                             std::string_view operation,
                                             Function function) {
    auto& underlyingVocabulary = self.vocabulary_.getUnderlyingVocabulary();
    if constexpr (std::is_same_v<UnderlyingVocabulary, PolymorphicVocabulary>) {
      // The dispatch to the currently active alternative (including the throw
      // for those alternatives that don't support zero-copy) is the
      // `PolymorphicVocabulary`'s own business.
      underlyingVocabulary.applyToZeroCopyCapableVocabulary(
          operation, std::move(function));
    } else {
      static_assert(VocabularySupportsZeroCopy<UnderlyingVocabulary>,
                    "The zero-copy (de)serialization of a vocabulary requires "
                    "a vocabulary implementation that supports zero-copy "
                    "deserialization (in-memory, or a compressed vocabulary "
                    "wrapping such a vocabulary) or a polymorphic vocabulary");
      function(underlyingVocabulary);
    }
  }
};

namespace detail {
// The compile-time definitions `QLEVER_VOCAB_UNCOMPRESSED_IN_MEMORY` can be
// used to disable the external vocab and the compression of the vocab at
// compile time. NOTE: These change the binary format of QLever's index, so
// changing them requires rebuilding of the indices.

#ifdef QLEVER_VOCAB_UNCOMPRESSED_IN_MEMORY
using UnderlyingVocabRdfsVocabulary = VocabularyInMemory;
#else
using UnderlyingVocabRdfsVocabulary = PolymorphicVocabulary;
#endif

using UnderlyingVocabTextVocabulary = VocabularyInMemory;
}  // namespace detail

using RdfsVocabulary = Vocabulary<detail::UnderlyingVocabRdfsVocabulary,
                                  TripleComponentComparator, VocabIndex>;
using TextVocabulary = Vocabulary<detail::UnderlyingVocabTextVocabulary,
                                  SimpleStringComparator, WordVocabIndex>;

#endif  // QLEVER_SRC_INDEX_VOCABULARY_VOCABULARY_H
