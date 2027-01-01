//  Copyright 2019, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_SRC_INDEX_VOCABULARY_STRINGSORTCOMPARATOR_H
#define QLEVER_SRC_INDEX_VOCABULARY_STRINGSORTCOMPARATOR_H

#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "backports/StartsWithAndEndsWith.h"
#include "index/vocabulary/LocaleManager.h"
#include "rdfTypes/GeoCellGrid.h"
#include "rdfTypes/GeometryInfo.h"
#include "util/Exception.h"
#include "util/StringUtils.h"
#include "util/TypeTraits.h"

/**
 * @brief This class compares strings, e.g. strings from the text index
 * vocabulary, according to the collation of the held `LocaleManagerT`. To
 * compare components of RDFS triples use the `TripleComponentComparatorImpl`
 * defined below.
 *
 * The actual comparison logic is handled via the `LocaleManagerT` (see
 * `index/vocabulary/LocaleManager.h`), which compares either according to the
 * ICU collation of the locale or by Unicode codepoints.
 */
template <typename LocaleManagerT>
class SimpleStringComparatorImpl {
 public:
  using Level = LocaleManagerBase::Level;

  // Compare according to the `config` (see `LocaleConfig`). The
  // `legacyVocabularyOrder_` is ignored: it only affects IRIs, and this class
  // compares plain strings. Throw `std::runtime_error` if the locale cannot be
  // constructed.
  explicit SimpleStringComparatorImpl(const LocaleConfig& config)
      : locManager_(config) {}

  /// Construct according to the default locale specified in
  /// ../global/Constants.h
  SimpleStringComparatorImpl() = default;

  /**
   * @brief Compare two UTF-8 encoded strings
   * @return True iff a comes before b
   */
  bool operator()(std::string_view a, std::string_view b,
                  const Level level = Level::QUARTERNARY) const {
    return compare(a, b, level) < 0;
  }

  /**
   * @brief compare the strings given the sortLevel
   * @return the same returning convention as std::strcmp
   */
  [[nodiscard]] int compare(std::string_view a, std::string_view b,
                            const Level level = Level::QUARTERNARY) const {
    auto cmpRes = locManager_.compare(a, b, level);
    if (cmpRes != 0 || level != Level::TOTAL) {
      return cmpRes;
    }
    return a.compare(b);
  }

  /**
   * @brief Compare a UTF-8 encoded string and a SortKey on the Primary Level
   * CAVEAT: The Level l argument IS IGNORED
   *
   * Since this class only exports WeightStrings on the PRIMARY level via the
   * transformToFirstPossibleBiggerValueOrNullopt method, we also always use the
   * PRIMARY level for this function to avoid mistakes. The Level argument is
   * therefore ignored but left in as a dummy to make the getLowerBoundLambda
   * api of the Vocabulary easier.
   * @TODO<joka921> Allow prefix ranges on different levels.
   * @param a A UTF-8 encoded string
   * @param b This Weight string has to be obtained by a previous call to
   * transformToFirstPossibleBiggerValueOrNullopt
   * @return true iff a comes before the string whose SortKey is b
   */
  bool operator()(std::string_view a, const LocaleManagerBase::SortKey& b,
                  [[maybe_unused]] const Level l) const {
    auto aTrans = locManager_.getSortKey(a, Level::PRIMARY);
    auto cmp = LocaleManagerT::compare(aTrans, b, Level::PRIMARY);
    return cmp < 0;
  }

  // This method is left undefined on purpose, as it is only used for
  // constraints checking in the <ranges> header for the UnicodeVocabulary
  // class.
  bool operator()(const LocaleManagerBase::SortKey& a, std::string_view s,
                  [[maybe_unused]] const Level l = Level::PRIMARY) const;

  // Same goes for this function (undefined on purpose).
  bool operator()(const LocaleManagerBase::SortKey& a,
                  const LocaleManagerBase::SortKey& b,
                  [[maybe_unused]] Level level = Level::PRIMARY) const;

  /**
   * @brief Return the smallest SortKey that is larger than the SortKey of
   * every string whose SortKey starts with the SortKey of `s` on the PRIMARY
   * level (other levels will cause an assertion fail), or `std::nullopt` if
   * there is no such SortKey (then every such string is larger than all other
   * strings).
   *
   * This is needed for calculating whether one string is a prefix of another
   * CAVEAT: This currently only supports the primary collation Level!!!
   * <TODO<joka921>: Implement this on every level, either by fixing ICU or by
   * hacking the collation strings
   *
   * @param s A UTF-8 encoded string
   */
  [[nodiscard]] std::optional<LocaleManagerBase::SortKey>
  transformToFirstPossibleBiggerValueOrNullopt(std::string_view s,
                                               const Level level) const {
    AD_CONTRACT_CHECK(level == Level::PRIMARY);
    return locManager_.getSortKey(s, Level::PRIMARY)
        .upperBoundOfExtensionsOrNullopt();
  }

  // Return the PRIMARY level `SortKey` of the prefix `s`, the lower bound of a
  // prefix search (`transformToFirstPossibleBiggerValueOrNullopt` is the upper
  // bound).
  [[nodiscard]] LocaleManagerBase::SortKey getSortKeyOfPrefix(
      std::string_view s, const Level level) const {
    AD_CONTRACT_CHECK(level == Level::PRIMARY);
    return locManager_.getSortKey(s, Level::PRIMARY);
  }

  // Return true iff the lower bound of a prefix search is the same for the
  // prefix as such and for its `getSortKeyOfPrefix`. Plain strings have no
  // closing character that a prefix lacks, so this is always the case here.
  [[nodiscard]] static constexpr bool comparesPrefixLikeWord() { return true; }

  /// Obtain access to the held `LocaleManagerT`
  [[nodiscard]] const LocaleManagerT& getLocaleManager() const {
    return locManager_;
  }

 private:
  LocaleManagerT locManager_;
};

/**
 * @brief Handles the comparisons between RDFS triple elements according to
 * their data types and the collation of the held `LocaleManagerT`.
 *
 *  General Approach: First Sort by the datatype, then by the actual value
 * and then by the language tag.
 *
 * The actual comparison logic is handled via the `LocaleManagerT` (see
 * `index/vocabulary/LocaleManager.h`), which compares either according to the
 * ICU collation of the locale or by Unicode codepoints.
 */
template <typename LocaleManagerT>
class TripleComponentComparatorImpl {
 public:
  using Level = LocaleManagerBase::Level;

  // Compare according to the `config` (see `LocaleConfig`). Throw
  // `std::runtime_error` if the locale cannot be constructed.
  explicit TripleComponentComparatorImpl(const LocaleConfig& config)
      : locManager_(config),
        legacyVocabularyOrder_(config.legacyVocabularyOrder_),
        collationForLanguageTags_(config.collationForLanguageTags_) {
    AD_CONTRACT_CHECK(!collationForLanguageTags_ ||
                      (!legacyVocabularyOrder_ && !config.codepointOrder_));
  }

  /// Construct according to the default locale in "../global/Constants.h"
  TripleComponentComparatorImpl() = default;

  /**
   * @brief An entry of the Vocabulary, split up into its components and
   * possibly converted to a format that is easier to compare
   *
   * @tparam InnerString either LocaleManagerBase::SortKey or std::string_view.
   * Both variants differ greatly in their usage. Details can be found after the
   * class definition, together with the explicit aliases `SplitVal` and
   * `SplitValNonOwning` for the template instantiations that are actually used.
   * @tparam LanguageTag and FullString, either `std::string` or
   * `std::string_view`. They are used as deterministic tie breaks on the
   * `TOTAL` sort level.
   */
  template <class InnerString, class LanguageTag, class FullString>
  struct SplitValBase {
    SplitValBase() = default;
    SplitValBase(char fst, InnerString trans, LanguageTag l,
                 FullString fullInputForTotalComparison)
        : firstOriginalChar_(fst),
          transformedVal_(std::move(trans)),
          langtag_(std::move(l)),
          fullInput_{std::move(fullInputForTotalComparison)} {}

    /// The first char of the original value, used to distinguish between
    /// different datatypes
    char firstOriginalChar_ = '\0';
    InnerString transformedVal_;  /// The original inner value, possibly
                                  /// transformed by a locale().
    LanguageTag langtag_;         /// The language tag, possibly empty.
    FullString fullInput_;
  };

  /**
   * This value owns all its contents.
   * The inner value is the SortKey of the original inner value according to the
   * held Locale. This is used to transform the inner value and to safely pass
   * it around, e.g. when performing prefix comparisons in the vocabulary
   */
  using SplitVal =
      SplitValBase<LocaleManagerBase::SortKey, std::string, std::string>;

  /**
   * This only holds string_views to substrings of a string.
   * Currently we only use this inside this class
   */
  using SplitValNonOwning =
      SplitValBase<std::string_view, std::string_view, std::string_view>;

  /**
   * \brief Compare two elements from the Vocabulary.
   * @return false iff a comes before b in the vocabulary
   */
  bool operator()(std::string_view a, std::string_view b,
                  const Level level = Level::QUARTERNARY) const {
    return compare(a, b, level) < 0;
  }

  /**
   * @brief Compare a string_view from the vocabulary to a SplitVal that was
   * previously transformed
   * @param a Element of the vocabulary
   * @param spB this splitVal must have been obtained by a call to
   * extractAndTransformComparable
   * @param level
   * @return a comes before the original value of spB in the vocabulary
   */
  bool operator()(std::string_view a, const SplitVal& spB,
                  const Level level) const {
    auto spA = extractAndTransformComparable(a, level);
    return compare(spA, spB, level) < 0;
  }

  // Same operator, but with switched argument types.
  bool operator()(const SplitVal& spA, std::string_view b,
                  const Level level) const {
    auto spB = extractAndTransformComparable(b, level);
    return compare(spA, spB, level) < 0;
  }

  template <typename A, typename B, typename C>
  bool operator()(const SplitValBase<A, B, C>& a,
                  const SplitValBase<A, B, C>& b, const Level level) const {
    return compare(a, b, level) < 0;
  }

  /// Compare two string_views from the Vocabulary. Return value according to
  /// std::strcmp
  [[nodiscard]] int compare(std::string_view a, std::string_view b,
                            const Level level = Level::QUARTERNARY) const {
    // With a geo cell grid, WKT literals come after all other words and are
    // ordered by their grid cell (see `geoSortKey`).
    int cmp = compareGeoSortKeys(a, b);
    if (cmp != 0) {
      return cmp;
    }
    return compareWithoutGeoCellGrid(a, b, level);
  }

  // Like `compare` above, but as if no geo cell grid were set. This is the
  // order among words with equal `geoSortKey`, and among all words without a
  // grid.
  [[nodiscard]] int compareWithoutGeoCellGrid(
      std::string_view a, std::string_view b,
      const Level level = Level::QUARTERNARY) const {
    auto splitA = extractComparable<SplitValNonOwning>(a, level);
    auto splitB = extractComparable<SplitValNonOwning>(b, level);
    return compare(splitA, splitB, level);
  }

  // Total comparison, using the "is external" flags as a tiebreaker. The
  // direction of the tiebreaker (external before non-external) is arbitrary:
  // downstream the merge ORs the flag across all duplicates of the same word
  // (see `VocabularyMergerImpl.h`), so the order of duplicates does not affect
  // the final result, only the deterministic shape of the sort.
  bool isLessInTotalWithExternalFlag(std::string_view a, bool aIsExternal,
                                     std::string_view b,
                                     bool bIsExternal) const {
    int cmp = compare(a, b, Level::TOTAL);
    if (cmp != 0) {
      return cmp < 0;
    }
    return aIsExternal && !bIsExternal;
  }

  // The geo cell grid of the vocabulary, if it has one (see `GeoVocabulary`).
  // With a grid, the vocabulary index of a WKT literal carries its grid cell,
  // which only works if the WKT literals come after all other words and are
  // ordered by their cell. This comparator produces that order. The grid must
  // be the same when building and when reading the index, so it comes from
  // the index configuration in both cases.
  void setGeoCellGrid(std::optional<ad_utility::GeoCellGrid> grid) {
    geoCellGrid_ = grid;
  }
  const std::optional<ad_utility::GeoCellGrid>& getGeoCellGrid() const {
    return geoCellGrid_;
  }

  // The primary sort key of a word with a geo cell grid: 0 for a word that is
  // not a WKT literal, otherwise one plus the grid cell of the literal (an
  // unparsable literal gets the sentinel cell, see `GeoCellGrid`). Without a
  // grid the key is always 0. Computing the key of a WKT literal means
  // parsing it, so a sort should compute it once per word and then use
  // `isLessInTotalWithExternalFlagAndGeoSortKeys`.
  [[nodiscard]] uint64_t geoSortKey(std::string_view word) const {
    if (!geoCellGrid_.has_value() || !ad_utility::isWktLiteral(word)) {
      return 0;
    }
    return 1 + geoCellGrid_->cellIndexFromWktLiteral(word);
  }

  // Compare two words by their geo sort key (see `geoSortKey`), return value
  // according to `std::strcmp`. The result is 0 whenever the geo cell grid
  // does not distinguish the two words (there is no grid, neither word is a
  // WKT literal, or both are and have the same key). The keys are only
  // computed if both words are WKT literals (if only one of them is, it comes
  // last whatever its key).
  [[nodiscard]] int compareGeoSortKeys(std::string_view a,
                                       std::string_view b) const {
    if (!geoCellGrid_.has_value()) {
      return 0;
    }
    bool aIsWkt = ad_utility::isWktLiteral(a);
    bool bIsWkt = ad_utility::isWktLiteral(b);
    if (aIsWkt != bIsWkt) {
      return aIsWkt ? 1 : -1;
    }
    if (!aIsWkt) {
      return 0;
    }
    auto keyA = geoSortKey(a);
    auto keyB = geoSortKey(b);
    return keyA == keyB ? 0 : (keyA < keyB ? -1 : 1);
  }

  // Like `isLessInTotalWithExternalFlag`, but with the geo sort keys of the
  // two words provided by the caller (see `geoSortKey`). With both keys 0,
  // this is the order as if no geo cell grid were set.
  bool isLessInTotalWithExternalFlagAndGeoSortKeys(
      std::string_view a, bool aIsExternal, uint64_t geoSortKeyA,
      std::string_view b, bool bIsExternal, uint64_t geoSortKeyB) const {
    if (geoSortKeyA != geoSortKeyB) {
      return geoSortKeyA < geoSortKeyB;
    }
    int cmp = compareWithoutGeoCellGrid(a, b, Level::TOTAL);
    if (cmp != 0) {
      return cmp < 0;
    }
    return aIsExternal && !bIsExternal;
  }

  /**
   * @brief Split a literal or iri into its components and convert the inner
   * value according to the held locale
   */
  [[nodiscard]] SplitVal extractAndTransformComparable(
      std::string_view a, const Level level) const {
    return extractComparable<SplitVal>(a, level);
  }

  /**
   * @brief the inner comparison logic
   *
   * First compares the datatypes by the firstOriginalChar_, then the inner
   * value and then the language tags
   * @return <0 iff a<b, 0 iff a==b, >0 iff a>b
   */
  template <class A, class B, typename C>
  [[nodiscard]] int compare(const SplitValBase<A, B, C>& a,
                            const SplitValBase<A, B, C>& b,
                            const Level level) const {
    if (auto res =
            std::strncmp(&a.firstOriginalChar_, &b.firstOriginalChar_, 1);
        res != 0) {
      return res;  // different data types, decide on the datatype
    }

    // Sort keys are already transformed and compared bytewise. Strings are
    // compared according to the locale or by codepoints (see
    // `comparesByCodepoints`).
    auto compareValues = [&]() {
      if constexpr (std::is_same_v<A, std::string_view>) {
        if (comparesByCodepoints(a.firstOriginalChar_)) {
          return LocaleManagerBase::compareByCodepoints(a.transformedVal_,
                                                        b.transformedVal_);
        }
      }
      return locManager_.compare(a.transformedVal_, b.transformedVal_, level);
    };
    if (int res = compareValues(); res != 0 || level != Level::TOTAL) {
      return res;  // actual value differs
    }

    // On the TOTAL level we then compare on the level of bytes.
    if (int res = a.fullInput_.compare(b.fullInput_); res != 0) {
      return res;
    }

    // Only if two literals are bytewise equal, we compare by the langtag or
    // datatype.
    return a.langtag_.compare(b.langtag_);
  }

  /**
   *
   * @brief Transform a string s from the vocabulary to the SplitVal of the
   * first possible vocabulary string that compares greater to s according to
   * the held locale on the PRIMARY level (other levels will cause an assertion
   * fail.)
   *
   * This is needed for calculating whether one string is a prefix of another
   * CAVEAT: This currently only supports the primary collation Level!!!
   * <TODO<joka921>: Implement this on every level, either by fixing ICU or by
   * hacking the collation strings
   *
   * @param s A UTF-8 encoded string that contains an element of an RDF triple
   * @param level must be Level::PRIMARY
   * @return the smallest SplitVal that is larger than every vocabulary string
   * of the same datatype whose SortKey starts with the SortKey of `s` on the
   * PRIMARY level. Never `std::nullopt`; the `optional` is only for the
   * interface shared with the `SimpleStringComparatorImpl`.
   */
  [[nodiscard]] std::optional<SplitVal>
  transformToFirstPossibleBiggerValueOrNullopt(std::string_view s,
                                               const Level level) const {
    // `s` is a prefix, so a trailing `>` must be kept (see
    // `getSortKeyOfPrefix`). `extractAndTransformComparable` would drop it,
    // and then e.g. the prefix `<a>` would also match `<a/b>`.
    auto transformed = getSortKeyOfPrefix(s, level);
    if (auto upperBound =
            transformed.transformedVal_.upperBoundOfExtensionsOrNullopt()) {
      transformed.transformedVal_ = std::move(upperBound.value());
      return transformed;
    }
    // Every string of the same datatype is an extension, so the bound is the
    // first string of the next datatype. The `firstOriginalChar_` is either ",
    // `literalWithDatatypeMarker`, `literalWithLanguageTagMarker`, < or @.
    AD_CONTRACT_CHECK(
        static_cast<unsigned char>(transformed.firstOriginalChar_) <
        std::numeric_limits<unsigned char>::max());
    transformed.firstOriginalChar_ += 1;
    transformed.transformedVal_ = {};
    return transformed;
  }

  // Return the `SplitVal` (which holds the sort key) of the prefix `s` on the
  // PRIMARY level, the lower bound of a prefix search
  // (`transformToFirstPossibleBiggerValueOrNullopt` is the upper bound). Unlike
  // for a full word, a trailing `>` of an IRI prefix is kept: it is part of the
  // prefix, not the closing bracket of an IRI.
  [[nodiscard]] SplitVal getSortKeyOfPrefix(std::string_view s,
                                            const Level level) const {
    AD_CONTRACT_CHECK(level == Level::PRIMARY);
    return extractComparable<SplitVal, true>(s, Level::PRIMARY);
  }

  // Literals with a datatype (like `"abc"^^<http://example.org/type>`) are
  // compared as if they started with this character instead of the quotation
  // mark. They hence come after all literals without a datatype (with or
  // without a language tag) and before all IRIs. The prefix of the content of
  // such literals is written with this character as well: the range of `#ab`
  // contains exactly the literals with a datatype whose content starts with
  // `ab`, and the range of `"ab` exactly the other literals whose content
  // starts with `ab`.
  //
  // NOTE: A function like `STRSTARTS` is an error for a literal with a
  // datatype (other than `xsd:string`, which is never stored), but not inside
  // of `STR()`. With a block of their own, both cases are a constant number of
  // ranges. With the legacy order, these literals are sorted among the others
  // by their content (and no word starts with this character).
  static constexpr char literalWithDatatypeMarker = '#';

  // With `collationForLanguageTags_`, literals with a language tag (like
  // `"abc"@en`) are compared as if they started with this character instead of
  // the quotation mark. They hence come after all other literals and before
  // all IRIs, and the range of `$ab` contains the literals with a language tag
  // whose content starts with `ab` according to the locale (and maybe more,
  // like for all literals with the legacy order).
  static constexpr char literalWithLanguageTagMarker = '$';

  // Return true iff the literals with a language tag form a block of their
  // own (see `literalWithLanguageTagMarker`).
  [[nodiscard]] bool usesCollationForLanguageTags() const {
    return collationForLanguageTags_;
  }

  // Return true iff the words of which the comparison starts with `firstChar`
  // are compared by their codepoints although the locale is not (this is the
  // case for all words but the literals with a language tag if
  // `usesCollationForLanguageTags()`).
  [[nodiscard]] bool comparesByCodepoints(char firstChar) const {
    return collationForLanguageTags_ &&
           firstChar != literalWithLanguageTagMarker;
  }

  // Return true iff the range of a prefix among the words of which the
  // comparison starts with `firstChar` (one of ", `literalWithDatatypeMarker`,
  // `literalWithLanguageTagMarker`, <) contains exactly the words that start
  // with it.
  [[nodiscard]] bool hasExactPrefixRanges(char firstChar) const {
    if (legacyVocabularyOrder_) {
      return false;
    }
    return collationForLanguageTags_ ? firstChar != literalWithLanguageTagMarker
                                     : locManager_.usesCodepointOrder();
  }

  // Return true iff IRIs are compared including their closing `>` (see
  // `legacyVocabularyOrder_`).
  [[nodiscard]] bool usesLegacyVocabularyOrder() const {
    return legacyVocabularyOrder_;
  }

  // Return true iff the lower bound of a prefix search is the same for the
  // prefix as such and for its `getSortKeyOfPrefix`. With the legacy order,
  // a prefix has always been compared like a full word.
  [[nodiscard]] bool comparesPrefixLikeWord() const {
    return legacyVocabularyOrder_;
  }

  /// obtain const access to the held `LocaleManagerT`
  [[nodiscard]] const LocaleManagerT& getLocaleManager() const {
    return locManager_;
  }

  /// handle to the default collation level
  Level& defaultLevel() { return defaultLevel_; }
  [[nodiscard]] const Level& defaultLevel() const { return defaultLevel_; }

 private:
  LocaleManagerT locManager_;
  Level defaultLevel_ = Level::IDENTICAL;

  // See `setGeoCellGrid`.
  //
  // NOTE: The overloads above that take a `SplitVal` ignore the geo cell grid.
  // They serve prefix searches, which never concern WKT literals.
  std::optional<ad_utility::GeoCellGrid> geoCellGrid_ = std::nullopt;

  // If false, the range of a prefix contains exactly the words that start with
  // it (given a locale manager that compares by codepoints): IRIs are compared
  // without their closing `>`, so that an IRI comes before all IRIs that it is
  // a prefix of (SPARQL orders IRIs by their string, see section 15.1 of the
  // SPARQL 1.1 standard), the content of a literal ends at its last quotation
  // mark, and literals with a datatype form a block of their own (see
  // `literalWithDatatypeMarker`).
  //
  // If true, the words are compared like in all indexes with the legacy value
  // of `qlever::vocabularyOrderSetting`: the full IRI is compared (so that e.g.
  // `<a-b>` comes before `<a>`), and all literals are sorted by their content,
  // which ends at the first quotation mark that is not preceded by a backslash.
  bool legacyVocabularyOrder_ = true;

  // If true, the words are compared like with `legacyVocabularyOrder_ == false`
  // and a locale manager that compares by codepoints, except for the literals
  // with a language tag. Those form a block of their own (see
  // `literalWithLanguageTagMarker`), in which they are compared according to
  // the locale. This is where SPARQL leaves the order to the implementation,
  // and where a collation makes sense, because the language is known.
  bool collationForLanguageTags_ = false;

  /* Split a string into its components to prepare collation.
   * SplitValType = SplitVal will transform the inner string according to the
   * locale SplitValTye = SplitValNonOwning will leave the inner string as is.
   * If `isPrefix` is true, `a` is the prefix of a word (see
   * `getSortKeyOfPrefix`).
   */
  template <class SplitValType, bool isPrefix = false>
  [[nodiscard]] SplitValType extractComparable(
      std::string_view a, [[maybe_unused]] const Level level) const {
    std::string_view res = a;
    char first = a.empty() ? char{0} : a[0];
    std::string_view langtagOrDatatype;
    if (first == '"') {
      // only remove the first character in case of literals that always start
      // with a quotation mark. For all other types we need this. <TODO> rework
      // the vocabulary's data type to remove ALL of those hacks
      res.remove_prefix(1);
      // Find the closing quotation mark. The content of a literal is stored
      // unescaped, so it is the last quotation mark of the word, and the
      // prefix of a literal (see `isPrefix`) has none.
      //
      // NOTE: The legacy order searches for the first quotation mark that is
      // not preceded by a backslash, also in a prefix. This cuts a prefix that
      // contains a quotation mark, and it sorts a literal like `"a\"` (the
      // content is `a\`) as if its content were `a\"`.
      auto endPos = legacyVocabularyOrder_
                        ? ad_utility::findLiteralEnd(res, "\"")
                        : res.rfind('"');
      if constexpr (isPrefix) {
        if (!legacyVocabularyOrder_) {
          endPos = std::string::npos;
        }
      }
      if (endPos != std::string::npos) {
        // this should also be fine if there is neither (endPos == size()
        // according to cppreference.com
        langtagOrDatatype = res.substr(endPos + 1);
        res.remove_suffix(res.size() - endPos);
      } else {
        langtagOrDatatype = "";
      }
      // Literals with a datatype form a block of their own after all other
      // literals (see `literalWithDatatypeMarker`).
      if (!legacyVocabularyOrder_ && ql::starts_with(langtagOrDatatype, "^^")) {
        first = literalWithDatatypeMarker;
      } else if (collationForLanguageTags_ &&
                 ql::starts_with(langtagOrDatatype, "@")) {
        first = literalWithLanguageTagMarker;
      }
    } else if (isPrefix && ((!legacyVocabularyOrder_ &&
                             first == literalWithDatatypeMarker) ||
                            (collationForLanguageTags_ &&
                             first == literalWithLanguageTagMarker))) {
      // The prefix of the content of a literal with a datatype or with a
      // language tag (see `literalWithDatatypeMarker` and
      // `literalWithLanguageTagMarker`).
      res.remove_prefix(1);
    } else if constexpr (!isPrefix) {
      if (first == '<' && !legacyVocabularyOrder_ && ql::ends_with(res, '>')) {
        // Compare IRIs without their closing `>`, such that IRIs are sorted by
        // their string (as SPARQL requires), e.g. `<a>` before `<a-b>`. With
        // the `>`, the order would depend on how `>` compares to the next
        // character (`-` here, see `legacyVocabularyOrder_`).
        res.remove_suffix(1);
      }
    }
    if constexpr (std::is_same_v<SplitValType, SplitVal>) {
      return {first,
              comparesByCodepoints(first)
                  ? LocaleManagerBase::getCodepointSortKey(res)
                  : locManager_.getSortKey(res, level),
              std::string{langtagOrDatatype}, std::string{a}};
    } else if constexpr (std::is_same_v<SplitValType, SplitValNonOwning>) {
      return {first, res, langtagOrDatatype, a};
    } else {
      static_assert(ad_utility::alwaysFalse<SplitValType>);
    }
  }
};

// The ICU-free comparators are the generic comparator templates above
// instantiated with the `LocaleManagerNoICU`. They are used by the tests (and,
// in an ICU-free build, also via `LocaleManager` below).
using SimpleStringComparatorNoICU =
    SimpleStringComparatorImpl<LocaleManagerNoICU>;
using TripleComponentComparatorNoICU =
    TripleComponentComparatorImpl<LocaleManagerNoICU>;

// The comparators used throughout QLever. `LocaleManager` already resolves to
// the right locale manager for the build configuration (see
// `index/vocabulary/LocaleManager.h`).
using SimpleStringComparator = SimpleStringComparatorImpl<LocaleManager>;
using TripleComponentComparator = TripleComponentComparatorImpl<LocaleManager>;

#endif  // QLEVER_SRC_INDEX_VOCABULARY_STRINGSORTCOMPARATOR_H
