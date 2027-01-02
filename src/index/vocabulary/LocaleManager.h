// Copyright 2026 The QLever Authors, in particular:
//
// 2019 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025 Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_VOCABULARY_LOCALEMANAGER_H
#define QLEVER_SRC_INDEX_VOCABULARY_LOCALEMANAGER_H

#include <absl/functional/function_ref.h>

#ifndef QLEVER_NO_UNICODE
#include <unicode/coll.h>
#include <unicode/locid.h>
#include <unicode/uchar.h>
#include <unicode/ucol.h>
#include <unicode/uniset.h>
#include <unicode/unistr.h>
#include <unicode/usetiter.h>
#include <unicode/utf8.h>
#include <unicode/utypes.h>
#endif  // QLEVER_NO_UNICODE

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "backports/three_way_comparison.h"
#include "global/Constants.h"
#include "util/EnumSize.h"
#include "util/Exception.h"
#include "util/GenericCharTraits.h"
#include "util/StringUtils.h"
#include "util/TransparentFunctors.h"

// Base class holding the types shared by both the ICU and the NoICU variants of
// the `LocaleManager` (see below). None of these types depend on ICU.
class LocaleManagerBase {
 public:
  // The five collation levels supported by icu, forwarded in a typesafe manner.
  enum class Level : uint8_t {
    PRIMARY = 0,
    SECONDARY = 1,
    TERTIARY = 2,
    QUARTERNARY = 3,
    IDENTICAL = 4,
    // If the `IDENTICAL` level returns equal, we take the language tag into
    // account and then the result of `strcmp`; that way two strings that have a
    // different byte representation never compare equal.
    TOTAL = 5
  };
  QLEVER_NESTED_ENUM_SIZE(Level, 6);

  // A strong typedef for a string that contains unicode collation weights for
  // another string. The actual storage can be a `std::string` or a
  // `std::string_view`.
  // TODO<GCC12> As soon as we have constexpr std::string, this class can
  //  become constexpr.
  // A `uint8_t` behaves like a `char`, so we use `GenericCharTraits` (see there
  // for why we cannot rely on `std::char_traits` directly).
  using U8CharTraits = ad_utility::GenericCharTraits<uint8_t>;
  using U8String = std::basic_string<uint8_t, U8CharTraits>;

  class SortKey {
   private:
    U8String sortKey_;

   public:
    SortKey() = default;
    explicit SortKey(U8String sortKey) : sortKey_(std::move(sortKey)) {}
    [[nodiscard]] constexpr const U8String& get() const noexcept {
      return sortKey_;
    }
    constexpr U8String& get() noexcept { return sortKey_; }

    // Comparison of sort key is done lexicographically on the byte values
    // of member `sortKey_`
    [[nodiscard]] int compare(const SortKey& rhs) const noexcept {
      return sortKey_.compare(rhs.sortKey_);
    }

    QL_DEFINE_DEFAULTED_THREEWAY_OPERATOR_LOCAL(SortKey, sortKey_)

    // Is this sort key a prefix of another sort key. Note: This does not imply
    // any guarantees on the relation of the underlying strings.
    bool starts_with(const SortKey& rhs) const noexcept {
      return ql::starts_with(get(), rhs.get());
    }

    // Return the number of bytes in the `SortKey`.
    std::string::size_type size() const noexcept { return get().size(); }

    // Return the smallest `SortKey` that is larger than every `SortKey` that
    // starts with this one, or `std::nullopt` if there is no such key, because
    // this one is empty or consists of `0xFF` bytes only.
    //
    // Appending bytes cannot yield such a key: the result would itself start
    // with this key, and appending further bytes makes it larger again (e.g.
    // `[0x41, 0x01] < [0x41, 0x02]`). The result must thus be larger than this
    // key within the first `size()` bytes. The smallest such key is obtained by
    // incrementing the last byte and dropping everything after it. A trailing
    // `0xFF` cannot be incremented, so it is dropped and the byte before it is
    // incremented instead. For example, the extensions of `[0x41, 0xFF]` are
    // `[0x41, 0xFF, ...]`, so the result is `[0x42]`.
    [[nodiscard]] std::optional<SortKey> upperBoundOfExtensionsOrNullopt()
        const {
      U8String result = sortKey_;
      while (!result.empty() &&
             result.back() == std::numeric_limits<uint8_t>::max()) {
        result.pop_back();
      }
      if (result.empty()) {
        return std::nullopt;
      }
      ++result.back();
      return SortKey{std::move(result)};
    }
  };

  // Compare `a` and `b` by their Unicode codepoints. This is the order of the
  // `LocaleManagerNoICU` and of a `LocaleManagerICU` that was constructed with
  // `codepointOrder == true`. It has no collation levels (all levels compare
  // all codepoints).
  //
  // NOTE: For valid UTF-8, the order of the bytes (compared as unsigned
  // values, which `std::string_view::compare` does) is the order of the
  // Unicode codepoints.
  static int compareByCodepoints(std::string_view a, std::string_view b) {
    return std::clamp(a.compare(b), -1, 1);
  }

  // The `SortKey` for the codepoint order: every byte is its own weight.
  static SortKey getCodepointSortKey(std::string_view s) {
    return SortKey{
        U8String{reinterpret_cast<const uint8_t*>(s.data()), s.size()}};
  }

  // The `getPrefixSortKey` (see `LocaleManagerICU`) for the codepoint order:
  // every byte is its own weight, so the prefix consists of the first
  // `prefixLength` bytes of `s` (or of all of `s` if it is shorter).
  //
  // NOTE: Keep this in bytes (and not in codepoints). It is what a QLever
  // binary without ICU always did, and the blocks of a text index depend on
  // it.
  static std::pair<size_t, SortKey> getCodepointPrefixSortKey(
      std::string_view s, size_t prefixLength) {
    size_t numBytes = std::min(prefixLength, s.size());
    return {numBytes, getCodepointSortKey(s.substr(0, numBytes))};
  }

 protected:
  // The implementation of `getCaseVariantsOfPrefix` of the subclasses, which
  // differ in how they compute the case variants of the first code point of a
  // string (`variantsOfNextCodepoint`, the code point itself included, empty
  // if the case variants are not known).
  static std::vector<std::string> getCaseVariantsOfPrefixImpl(
      std::string_view s,
      absl::FunctionRef<std::vector<std::string>(std::string_view)>
          variantsOfNextCodepoint,
      absl::FunctionRef<bool(std::string_view)> canBeExtended,
      size_t maxNumExtended) {
    // The case variants of `s.substr(0, pos)` that are still extended, and
    // the case variants of shorter prefixes that are not.
    std::vector<std::string> extended{""};
    std::vector<std::string> result;
    size_t pos = 0;
    while (pos < s.size() && !extended.empty()) {
      auto variants = variantsOfNextCodepoint(s.substr(pos));
      if (variants.empty() ||
          extended.size() * variants.size() > maxNumExtended) {
        break;
      }
      // Advance by the code point of `s` (its case variants can have other
      // lengths in UTF-8).
      size_t length = 1;
      while (pos + length < s.size() &&
             (static_cast<unsigned char>(s[pos + length]) & 0xC0) == 0x80) {
        ++length;
      }
      pos += length;
      std::vector<std::string> next;
      for (const auto& prefix : extended) {
        for (const auto& variant : variants) {
          auto candidate = absl::StrCat(prefix, variant);
          if (pos < s.size() && !canBeExtended(candidate)) {
            result.push_back(std::move(candidate));
          } else {
            next.push_back(std::move(candidate));
          }
        }
      }
      extended = std::move(next);
    }
    result.insert(result.end(), std::make_move_iterator(extended.begin()),
                  std::make_move_iterator(extended.end()));
    return result;
  }
};

// The settings that determine how the words of a vocabulary are compared and
// sorted.
struct LocaleConfig {
  // The language of the locale, e.g. "en" or "de".
  std::string language_{LOCALE_DEFAULT_LANG};
  // The country of the locale, e.g. "US" or "CA".
  std::string country_{LOCALE_DEFAULT_COUNTRY};
  // If true, spaces, punctuation etc. are only considered if the strings are
  // otherwise equal.
  bool ignorePunctuation_ = LOCALE_DEFAULT_IGNORE_PUNCTUATION;
  // If true, the strings are compared by their Unicode codepoints instead of
  // according to the locale (see `LocaleManagerICU`).
  bool codepointOrder_ = false;
  // If true, IRIs and literals are compared in the legacy way (see
  // `TripleComponentComparatorImpl::legacyVocabularyOrder_`). This is the order
  // of all indexes built before there was a choice, with the ICU collation as
  // well as with the codepoint order. Only the `TripleComponentComparatorImpl`
  // uses this.
  bool legacyVocabularyOrder_ = true;
  // If true, only the literals with a language tag are compared according to
  // the locale, and they form a block of their own. All other words are
  // compared by their Unicode codepoints (see
  // `TripleComponentComparatorImpl::collationForLanguageTags_`). This needs
  // ICU and excludes `codepointOrder_` and `legacyVocabularyOrder_`. Only the
  // `TripleComponentComparatorImpl` uses this.
  bool collationForLanguageTags_ = false;
};

#ifndef QLEVER_NO_UNICODE

// This class wraps all calls to the ICU library that are required by QLever
// when comparing strings according to a Locale.
//
// If constructed with `codepointOrder == true`, the strings are not compared
// according to the locale, but by their Unicode codepoints, exactly like in the
// `LocaleManagerNoICU` (see there). The conversion to lowercase still uses
// ICU.
class LocaleManagerICU : public LocaleManagerBase {
 private:
  icu::Locale icuLocale_;  // the held locale
  // If true, compare by codepoints instead of using the `collators_`.
  bool codepointOrder_ = false;
  /* One collator for each collation Level to make this class threadsafe.
   * Needed because setting the collation level and comparing strings are 2
   * different steps in icu. */
  std::array<std::unique_ptr<icu::Collator>, qlever::enumSize<Level>>
      collators_;
  UColAttributeValue ignorePunctuationStatus_ =
      UCOL_NON_IGNORABLE;  // how to sort punctuation etc.

  // The contractions of the collation together with each of their proper
  // prefixes whose `PRIMARY` sort key is not a prefix of the `PRIMARY` sort key
  // of the contraction (e.g. the Thai vowel "เ" of the contraction "เก", which
  // sorts like "กเ"). See `getPrefixesCoveringExtensions`.
  struct PartialContraction {
    std::string prefix_;
    std::string contraction_;
    auto tie() const { return std::tie(prefix_, contraction_); }
  };
  struct PartialContractions {
    std::once_flag computed_;
    // Sorted and without duplicates.
    std::vector<PartialContraction> entries_;
    // The maximal number of code points of the `prefix_` of the `entries_` (2
    // for "en_US" with ICU 74 and 78, 0 if the collation has no partial
    // contractions).
    size_t maxPrefixNumCodepoints_ = 0;
  };
  // Computed on first use, as this takes several milliseconds, and many
  // `LocaleManagerICU`s are created but never need it (e.g. one per
  // `Vocabulary` and per `setLocale` call, also in tests). Copies share it,
  // because they use the same collation.
  std::shared_ptr<PartialContractions> partialContractions_ =
      std::make_shared<PartialContractions>();

 public:
  // Default constructor. Use the settings from "../global/Constants.h"
  LocaleManagerICU() : LocaleManagerICU(LocaleConfig{}) {}

  // Throw `std::runtime_error` if the locale cannot be constructed from the
  // language and country of the `config` (`legacyVocabularyOrder_` is ignored).
  // \todo(joka921): make the exact punctuation level configurable.
  explicit LocaleManagerICU(const LocaleConfig& config)
      : icuLocale_(config.language_.c_str(), config.country_.c_str()),
        codepointOrder_(config.codepointOrder_),
        ignorePunctuationStatus_(
            config.ignorePunctuation_ ? UCOL_SHIFTED : UCOL_NON_IGNORABLE) {
    if (icuLocale_.isBogus()) {
      throw std::runtime_error("Could not create locale with language " +
                               config.language_ + " and Country " +
                               config.country_);
    }
    setupCollators();
    setIgnorePunctuationOnFirstLevels(ignorePunctuationStatus_);
  }

  // Copy constructor.
  LocaleManagerICU(const LocaleManagerICU& rhs)
      : LocaleManagerBase(),
        icuLocale_(rhs.icuLocale_),
        codepointOrder_(rhs.codepointOrder_),
        ignorePunctuationStatus_(rhs.ignorePunctuationStatus_),
        partialContractions_(rhs.partialContractions_) {
    setupCollators();
    setIgnorePunctuationOnFirstLevels(ignorePunctuationStatus_);
  }

  // Assign from another LocaleManagerICU.
  LocaleManagerICU& operator=(const LocaleManagerICU& other) {
    if (this == &other) return *this;
    icuLocale_ = other.icuLocale_;
    codepointOrder_ = other.codepointOrder_;
    ignorePunctuationStatus_ = other.ignorePunctuationStatus_;
    partialContractions_ = other.partialContractions_;
    setupCollators();
    setIgnorePunctuationOnFirstLevels(ignorePunctuationStatus_);
    return *this;
  }

  // Move operations and destructor. Moving simply transfers the owned
  // collators (unique pointers) and the movable `icu::Locale`. All of these
  // move without throwing, so a defaulted move is genuinely `noexcept`. The
  // moved-from object is left with null collators, which is a valid but
  // unspecified state that must not be used afterwards.
  LocaleManagerICU(LocaleManagerICU&&) noexcept = default;
  LocaleManagerICU& operator=(LocaleManagerICU&&) noexcept = default;
  ~LocaleManagerICU() = default;

  // Return true iff strings are compared by their codepoints (see the class
  // comment).
  [[nodiscard]] bool usesCodepointOrder() const { return codepointOrder_; }

  // Compare two UTF-8 encoded string_views according to the held Locale.
  // Compare according to the collation Level `level`. Return <0 iff a<b, >0 iff
  // a>b, 0 iff a==b.
  [[nodiscard]] int compare(std::string_view a, std::string_view b,
                            const Level level) const {
    if (codepointOrder_) {
      return compareByCodepoints(a, b);
    }
    UErrorCode err = U_ZERO_ERROR;
    auto idx = static_cast<uint8_t>(level);
    auto res = compToInd(
        collators_[idx]->compareUTF8(toStringPiece(a), toStringPiece(b), err));
    raise(err);
    return res;
  }

  // Compare two WeightStrings. These have to be extracted by a call to
  // getSortKey using the same level specification and on the same LocaleManager
  // otherwise the behavior is undefined. The `level` parameter is ignored but
  // required to have a symmetric interface. Return <0 iff a<b, >0 iff a>b, 0
  // iff a==b.
  static int compare(const SortKey& a, const SortKey& b,
                     [[maybe_unused]] const Level = Level::PRIMARY) {
    return a.compare(b);
  }

  // Transform a UTF-8 string into a `SortKey`.
  //
  // We need this wrapper because ICU internally only works on utf16 and does
  // not create c++ strings in large parts of the API. `s` is a UTF-8 encoded
  // string, `level` the Collation Level for which we want to create the
  // SortKey. Return a `SortKey` s.t. compare(s, t, level) ==
  // compare(getSortKey(s, level), getSortKey(t, level)).
  SortKey getSortKey(std::string_view s, const Level level) const {
    if (codepointOrder_) {
      return getCodepointSortKey(s);
    }
    auto utf16 = icu::UnicodeString::fromUTF8(toStringPiece(s));
    const auto& col = *collators_[static_cast<uint8_t>(level)];
    std::vector<uint8_t> sortKeyBuffer;
    // The actual computation of the sort key is very expensive, so we first
    // allocate a buffer that is typically large enough to store the sort key.
    static constexpr size_t maxBufferSize = std::numeric_limits<int32_t>::max();
    sortKeyBuffer.resize(std::min(50 * s.size(), maxBufferSize));
    static_assert(sizeof(uint8_t) == sizeof(std::string::value_type));
    static constexpr auto intMax = std::numeric_limits<int32_t>::max();
    auto sz = col.getSortKey(utf16, sortKeyBuffer.data(),
                             static_cast<int32_t>(sortKeyBuffer.size()));
    AD_CONTRACT_CHECK(sz >= 0);
    // If the buffer was large enough, we only have to copy the sort key to the
    // destination. Otherwise, we now know the exact size of the sort key and
    // can retrigger the computation.
    if (static_cast<size_t>(sz) > sortKeyBuffer.size()) {
      sortKeyBuffer.clear();
      sortKeyBuffer.resize(sz);
      AD_CORRECTNESS_CHECK(sortKeyBuffer.size() <= static_cast<size_t>(intMax));
      auto actualSz =
          col.getSortKey(utf16, (sortKeyBuffer.data()),
                         static_cast<int32_t>(sortKeyBuffer.size()));
      AD_CONTRACT_CHECK(actualSz ==
                        static_cast<decltype(sz)>(sortKeyBuffer.size()));
    }
    // since this is a c-api we still have a trailing '\0'. Trimming this is
    // necessary for the prefix range to work correct.
    AD_CORRECTNESS_CHECK(sz > 0);
    --sz;
    SortKey result;
    U8String& resultView = result.get();
    resultView.insert(resultView.end(), sortKeyBuffer.data(),
                      sortKeyBuffer.data() + sz);
    return result;
  }

  // Compute a `SortKey` for `Level::PRIMARY` that corresponds to a prefix of
  // `s`.
  //
  // `prefixLength` is the number of relevant characters (see below). Return a
  // `SortKey` that is a prefix of the `SortKey` for `s` w.r.t `Level::PRIMARY`
  // and that also is a `SortKey` for a prefix "p" of `s`. "p" is the minimal
  // prefix of `s` which consists of at least `prefixLength` codepoints and
  // whose SortKey fulfills the first condition. Codepoints, which do not
  // contribute to the `SortKey` because they are irrelevant for the `PRIMARY`
  // level do not count towards `prefixLength`. The first element of the return
  // value is the actual number of (contributing) codepoints in "p". If `s`
  // contains less than `prefixLength` contributing codepoints, then
  // {totalNumberOfContributingCodepoints, completeSortKey} is returned.
  [[nodiscard]] std::pair<size_t, SortKey> getPrefixSortKey(
      std::string_view s, size_t prefixLength) const {
    if (codepointOrder_) {
      return getCodepointPrefixSortKey(s, prefixLength);
    }
    size_t numContributingCodepoints = 0;
    SortKey sortKey;
    size_t prefixLengthSoFar = 1;
    SortKey completeSortKey = getSortKey(s, Level::PRIMARY);
    while (numContributingCodepoints < prefixLength ||
           !completeSortKey.starts_with(sortKey)) {
      auto [numCodepoints, prefix] =
          ad_utility::getUTF8Prefix(s, prefixLengthSoFar);
      auto nextLongerSortKey = getSortKey(prefix, Level::PRIMARY);
      if (nextLongerSortKey != sortKey) {
        // The `SortKey` changed by adding a codepoint, so that codepoint was
        // contributing.
        numContributingCodepoints++;
        sortKey = std::move(nextLongerSortKey);
      }
      if (numCodepoints < prefixLengthSoFar) {
        // We have checked the complete string without finding a sufficiently
        // long contributing prefix.
        break;
      }
      prefixLengthSoFar++;
    }
    return {numContributingCodepoints, std::move(sortKey)};
  }

  // Convert a UTF-8 String to lowercase according to the held locale. `s` is a
  // UTF-8 encoded string; return the lowercase version of s, also encoded as
  // UTF-8.
  [[nodiscard]] std::string getLowercaseUtf8(std::string_view s) const {
    return ad_utility::utf8ToLower(s, icuLocale_.getName());
  }

  // Return strings whose prefix ranges in a vocabulary (see
  // `UnicodeVocabulary::prefix_range`) together contain every word that starts
  // with the UTF-8 string `s`. The first one is `s` without trailing combining
  // marks. The others are only needed because of contractions, which only
  // exist in a few scripts. For all other strings, the result is `{s}`.
  //
  // NOTE 1: The prefix range of `s` alone does not suffice, because the
  // collation has contractions, which sort a sequence of code points as a unit.
  // For example, the Thai vowel "เ" is written before, but sorted after the
  // consonant that follows it, so the prefix range of "เ" does not contain
  // "เก".
  //
  // NOTE 2: The returned strings suffice for the following reason. Consider a
  // word `w` that starts with `s`. If no contraction of `w` starts in `s` and
  // ends after it, the sort key of `w` starts with the one of `s`. Otherwise,
  // let `s = p + t` and `w = p + c + ...` where `c` is that contraction. Then
  // the sort key of `w` starts with the one of `p + c`, and `p + c` is one of
  // the returned strings, unless the sort key of `c` starts with the one of
  // `t` (then the sort key of `w` starts with the one of `s`, too).
  //
  // NOTE 3: Trailing combining marks are removed, because a contraction may
  // skip them (e.g. "и" + U+0323 + U+0306 contains the contraction "и" +
  // U+0306). Most of them have no `PRIMARY` weight anyway. This includes code
  // points whose canonical decomposition starts with a combining mark (e.g.
  // the Tibetan vowel sign U+0F75, which decomposes to U+0F71 U+0F74), as the
  // collation skips them in the same way.
  //
  // NOTE 4: The guarantee is only verified for the default locale "en_US".
  // There are two known exceptions in other locales.
  // 1. In some locales, a contraction skips combining marks only if it extends
  //    a shorter contraction. Then `p + c` (see NOTE 2) may form a longer
  //    contraction, which `w` does not contain, so the range of `p + c` misses
  //    `w` (e.g. "ဥဒ" and "ဥဒ့်" in "my").
  // 2. Some collations normalize their input (e.g. "th_TH" and "hi_IN", but
  //    not "en_US"). Then a combining mark that follows `s` in `w` can be
  //    reordered before the marks of a precomposed last code point of `s`
  //    (e.g. U+0655 after U+0623), and `w` may lie in none of the ranges.
  //
  // NOTE 5: The cost is as follows.
  // 1. Removing the trailing combining marks takes one step per trailing
  //    combining mark plus one step for the code point that ends the loop. A
  //    string that ends with a non-combining code point (which is the common
  //    case) takes a single step.
  // 2. Then for each of the last `maxPrefixNumCodepoints_` code points of the
  //    stripped `s`, one binary search over the partial contractions looks up
  //    the suffix of `s` that starts at that code point (for "en_US" with ICU
  //    74 and 78: at most 2 code points, about 1100 partial contractions).
  //    This is independent of whether these code points are combining or not.
  // 3. The one-time computation of the partial contractions (see
  //    `getPartialContractions`) takes several milliseconds and dominates.
  [[nodiscard]] std::vector<std::string> getPrefixesCoveringExtensions(
      std::string_view s) const {
    if (codepointOrder_) {
      // Every byte is its own sort weight, as for the `LocaleManagerNoICU`.
      return {std::string{s}};
    }
    const auto* bytes = reinterpret_cast<const uint8_t*>(s.data());
    // Remove the trailing combining marks (see above).
    auto end = static_cast<int32_t>(s.size());
    while (end > 0) {
      int32_t begin = end;
      UChar32 codepoint;
      U8_PREV(bytes, 0, begin, codepoint);
      // The lead combining class is nonzero for combining marks and for code
      // points whose decomposition starts with one (see NOTE 3).
      if (u_getIntPropertyValue(codepoint,
                                UCHAR_LEAD_CANONICAL_COMBINING_CLASS) == 0) {
        break;
      }
      end = begin;
    }
    s = s.substr(0, end);
    std::vector<std::string> result{std::string{s}};
    // Split `s = p + t` for each suffix `t` of up to `maxPrefixNumCodepoints_`
    // code points (longer suffixes cannot be the `prefix_` of a partial
    // contraction), and add `p + c` for each partial contraction `c` that
    // starts with `t`.
    int32_t begin = end;
    for (size_t numCodepoints = 0;
         begin > 0 &&
         numCodepoints < getPartialContractions().maxPrefixNumCodepoints_;
         ++numCodepoints) {
      U8_BACK_1(bytes, 0, begin);
      for (const auto& entry :
           getPartialContractionsWithPrefix(s.substr(begin))) {
        result.push_back(absl::StrCat(s.substr(0, begin), entry.contraction_));
      }
    }
    return result;
  }

  // Return the longest prefix `p` of the UTF-8 string `s` such that each case
  // variant of each code point of `p` has the same `PRIMARY` weight as the code
  // point itself (in the context of the code points before it). Every word
  // that starts with a case variant of `p` (as matched by the `i` flag of a
  // regex) then lies in the prefix ranges of `p` (see
  // `getPrefixesCoveringExtensions`).
  //
  // NOTE 1: This does not hold for all code points of all locales (e.g. in
  // "tr", "I" is the upper case of "ı", not of "i", and U+0345 is a case
  // variant of "ι", but has a different weight). The case variants are computed
  // via `USET_CASE_INSENSITIVE`, which contains all simple case variants (the
  // ones that RE2 matches), and possibly more.
  //
  // NOTE 2: With the codepoint order, `compare` is byte-wise, so the result
  // ends before the first code point that has a case variant. Use
  // `getCaseVariantsOfPrefix` there instead.
  [[nodiscard]] std::string_view getLongestPrefixWithCaseInvariantSortKey(
      std::string_view s) const {
    const auto* bytes = reinterpret_cast<const uint8_t*>(s.data());
    auto length = static_cast<int32_t>(s.size());
    int32_t end = 0;
    while (end < length) {
      int32_t begin = end;
      UChar32 codepoint;
      U8_NEXT(bytes, end, length, codepoint);
      if (codepoint < 0) {
        return s.substr(0, begin);
      }
      icu::UnicodeSet variants{codepoint, codepoint};
      variants.closeOver(USET_CASE_INSENSITIVE);
      for (icu::UnicodeSetIterator it{variants}; it.next();) {
        // RE2 only matches single code points as case variants.
        if (it.isString()) {
          continue;
        }
        std::string withVariant{s.substr(0, begin)};
        icu::UnicodeString(it.getCodepoint()).toUTF8String(withVariant);
        if (compare(withVariant, s.substr(0, end), Level::PRIMARY) != 0) {
          return s.substr(0, begin);
        }
      }
    }
    return s;
  }

  // Return case variants of prefixes of the UTF-8 string `s` (strings that a
  // prefix of `s` matches when the case is ignored, as by the `i` flag of a
  // regex), such that every word that starts with a case variant of `s` starts
  // with exactly one of them. For example, for "ab" return "ab", "aB", "Ab",
  // "AB". This also holds when words are compared by codepoints, where the
  // case variants of a prefix are spread over the whole vocabulary.
  //
  // The number of case variants doubles with each letter, but few of them
  // occur in a vocabulary. A case variant is therefore only extended by the
  // next code point of `s` if `canBeExtended` returns true for it (if no word
  // starts with it, also none starts with one of its extensions).
  //
  // NOTE 1: If more than `maxNumExtended` case variants would have to be
  // extended at once, the result consists of case variants of a proper prefix
  // of `s`. If already the first code point of `s` has more case variants (or
  // is invalid), the result is the empty string alone, which restricts
  // nothing.
  //
  // NOTE 2: The case variants of a code point are computed via
  // `USET_CASE_INSENSITIVE`, which contains all simple case variants (the ones
  // that RE2 matches, e.g. also U+212A for "k"), and possibly more. This
  // requires that the Unicode version of ICU is not older than that of RE2.
  [[nodiscard]] static std::vector<std::string> getCaseVariantsOfPrefix(
      std::string_view s,
      absl::FunctionRef<bool(std::string_view)> canBeExtended,
      size_t maxNumExtended = 64) {
    auto variantsOfNextCodepoint =
        [](std::string_view suffix) -> std::vector<std::string> {
      const auto* bytes = reinterpret_cast<const uint8_t*>(suffix.data());
      int32_t end = 0;
      UChar32 codepoint;
      U8_NEXT(bytes, end, static_cast<int32_t>(suffix.size()), codepoint);
      if (codepoint < 0) {
        return {};
      }
      icu::UnicodeSet set{codepoint, codepoint};
      set.closeOver(USET_CASE_INSENSITIVE);
      std::vector<std::string> variants;
      for (icu::UnicodeSetIterator it{set}; it.next();) {
        // RE2 only matches single code points as case variants.
        if (!it.isString()) {
          icu::UnicodeString(it.getCodepoint())
              .toUTF8String(variants.emplace_back());
        }
      }
      return variants;
    };
    return LocaleManagerBase::getCaseVariantsOfPrefixImpl(
        s, variantsOfNextCodepoint, canBeExtended, maxNumExtended);
  }

 private:
  // raise an exception if the error code holds an error.
  static void raise(const UErrorCode& err) {
    if (U_FAILURE(err)) {
      throw std::runtime_error(u_errorName(err));
    }
  }

  // Return the (contiguous) subrange of the partial contractions whose
  // `prefix_` is exactly `prefix`. For example, for the Thai vowel "เ" these
  // are all the contractions "เ" + consonant. The `entries_` are sorted by
  // `prefix_`, so this is a single binary search. The result is empty for most
  // strings, in particular for all strings that do not end with a code point
  // of one of the few scripts that have such contractions.
  ql::ranges::subrange<std::vector<PartialContraction>::const_iterator>
  getPartialContractionsWithPrefix(std::string_view prefix) const {
    return ql::ranges::equal_range(
        getPartialContractions().entries_, prefix, std::less<>{},
        [](const PartialContraction& entry) -> std::string_view {
          return entry.prefix_;
        });
  }

  // Return the `partialContractions_`, computing them on the first call.
  const PartialContractions& getPartialContractions() const {
    auto& partialContractions = *partialContractions_;
    std::call_once(partialContractions.computed_, [this,
                                                   &partialContractions]() {
      UErrorCode err = U_ZERO_ERROR;
      icu::LocalUCollatorPointer collator{
          ucol_open(icuLocale_.getName(), &err)};
      raise(err);
      icu::UnicodeSet contractions;
      ucol_getContractionsAndExpansions(
          collator.getAlias(), contractions.toUSet(), nullptr, true, &err);
      raise(err);
      auto& entries = partialContractions.entries_;
      for (icu::UnicodeSetIterator it{contractions}; it.next();) {
        const icu::UnicodeString& contraction = it.getString();
        std::string contractionUtf8;
        contraction.toUTF8String(contractionUtf8);
        auto contractionKey = getSortKey(contractionUtf8, Level::PRIMARY);
        for (int32_t end = contraction.moveIndex32(0, 1);
             end < contraction.length();
             end = contraction.moveIndex32(end, 1)) {
          std::string prefix;
          contraction.tempSubString(0, end).toUTF8String(prefix);
          if (!contractionKey.starts_with(getSortKey(prefix, Level::PRIMARY))) {
            entries.push_back({std::move(prefix), contractionUtf8});
          }
        }
      }
      ql::ranges::sort(entries, std::less<>{}, &PartialContraction::tie);
      // Use `::ranges::unique`, because `ql::ranges::unique` does not work here
      // (the interfaces of `std::ranges` and `range-v3` differ).
      entries.erase(::ranges::unique(entries, {}, &PartialContraction::tie),
                    entries.end());
      auto numCodepoints = [](const PartialContraction& entry) {
        return ad_utility::getUTF8Prefix(entry.prefix_,
                                         std::numeric_limits<size_t>::max())
            .first;
      };
      partialContractions.maxPrefixNumCodepoints_ =
          ::ranges::fold_left(entries | ql::views::transform(numCodepoints),
                              size_t{0}, ql::ranges::max);
    });
    return partialContractions;
  }

  /* create one collator for each of the possible collation levels.
   * has to be called each time the locale is changed. */
  void setupCollators() {
    for (auto& col : collators_) {
      UErrorCode err = U_ZERO_ERROR;
      col.reset(icu::Collator::createInstance(icuLocale_, err));
      raise(err);
    }
    collators_[static_cast<uint8_t>(Level::PRIMARY)]->setStrength(
        icu::Collator::PRIMARY);
    collators_[static_cast<uint8_t>(Level::SECONDARY)]->setStrength(
        icu::Collator::SECONDARY);
    collators_[static_cast<uint8_t>(Level::TERTIARY)]->setStrength(
        icu::Collator::TERTIARY);
    collators_[static_cast<uint8_t>(Level::QUARTERNARY)]->setStrength(
        icu::Collator::QUATERNARY);
    collators_[static_cast<uint8_t>(Level::IDENTICAL)]->setStrength(
        icu::Collator::IDENTICAL);
    // as far as the locale is concerned, the total and the identical level are
    // equivalent.
    collators_[static_cast<uint8_t>(Level::TOTAL)]->setStrength(
        icu::Collator::IDENTICAL);
  }

  // ______________________________________________________________________________
  void setIgnorePunctuationOnFirstLevels(UColAttributeValue val) {
    ignorePunctuationStatus_ = val;
    UErrorCode err = U_ZERO_ERROR;
    for (auto& col :
         collators_ | ql::views::transform(ad_utility::dereference)) {
      col.setAttribute(UCOL_ALTERNATE_HANDLING, val, err);
      raise(err);
      // todo<joka921> : make this customizable for future versions
      col.setMaxVariable(UCOL_REORDER_CODE_SYMBOL, err);
      raise(err);
    }
  }

  // convert LESS EQUAL GREATER from icu to -1, 0, +1 to make results compatible
  // to std::strcmp
  static int compToInd(const UCollationResult res) {
    switch (res) {
      case UCOL_LESS:
        return -1;
      case UCOL_EQUAL:
        return 0;
      case UCOL_GREATER:
        return 1;
    }
    throw std::runtime_error(
        "Illegal value for UCollationResult. This should never happen!");
  }

  /* This conversion is needed for "older" versions of ICU, e.g. ICU60 which is
   * contained in Ubuntu's LTS repositories */
  static icu::StringPiece toStringPiece(std::string_view s) {
    return icu::StringPiece(s.data(), static_cast<int32_t>(s.size()));
  }
};

#endif  // QLEVER_NO_UNICODE

// A `LocaleManager` that completely ignores the locale, and compares strings
// by their Unicode codepoints (which for UTF-8 is the same as comparing them
// byte-wise). This is the only order that is available without ICU. The
// `LocaleManagerICU` has the same order if it is constructed with
// `codepointOrder == true`.
class LocaleManagerNoICU : public LocaleManagerBase {
 public:
  LocaleManagerNoICU() = default;

  // The `config` is ignored, in particular this class always uses the
  // codepoint order. This constructor only exists for a uniform interface with
  // the `LocaleManagerICU`.
  explicit LocaleManagerNoICU(const LocaleConfig& /*config*/) {}

  // This class always compares by codepoints.
  [[nodiscard]] static constexpr bool usesCodepointOrder() { return true; }

  [[nodiscard]] int compare(std::string_view a, std::string_view b,
                            const Level /*level*/) const {
    return compareByCodepoints(a, b);
  }

  static int compare(const SortKey& a, const SortKey& b,
                     [[maybe_unused]] const Level = Level::PRIMARY) {
    return a.compare(b);
  }

  [[nodiscard]] SortKey getSortKey(std::string_view s,
                                   const Level /*level*/) const {
    return getCodepointSortKey(s);
  }

  [[nodiscard]] std::pair<size_t, SortKey> getPrefixSortKey(
      std::string_view s, size_t prefixLength) const {
    return getCodepointPrefixSortKey(s, prefixLength);
  }

  // Lowercase `s`. As a preparatory step this still reuses the ICU-based
  // `ad_utility::utf8ToLower`; a truly ICU-free implementation will be added
  // when ICU is actually made optional.
  [[nodiscard]] std::string getLowercaseUtf8(std::string_view s) const {
    return ad_utility::utf8ToLower(s);
  }

  // Every byte is its own sort weight (see `getSortKey`), so a byte that has a
  // case variant must not be part of the result (see
  // `LocaleManagerICU::getLongestPrefixWithCaseInvariantSortKey`). Without ICU,
  // only the ASCII bytes other than letters are known to have none.
  [[nodiscard]] std::string_view getLongestPrefixWithCaseInvariantSortKey(
      std::string_view s) const {
    auto end = ql::ranges::find_if(s, [](char c) {
      return static_cast<unsigned char>(c) >= 0x80 || absl::ascii_isalpha(c);
    });
    return s.substr(0, static_cast<size_t>(end - s.begin()));
  }

  // See `LocaleManagerICU::getCaseVariantsOfPrefix`. Without ICU, only the
  // case variants of the ASCII characters are known (those of "k" and "s"
  // include U+212A and U+017F), so the prefix ends before the first other one.
  [[nodiscard]] static std::vector<std::string> getCaseVariantsOfPrefix(
      std::string_view s,
      absl::FunctionRef<bool(std::string_view)> canBeExtended,
      size_t maxNumExtended = 64) {
    auto variantsOfNextCodepoint =
        [](std::string_view suffix) -> std::vector<std::string> {
      char c = suffix[0];
      if (static_cast<unsigned char>(c) >= 0x80) {
        return {};
      }
      if (!absl::ascii_isalpha(c)) {
        return {std::string(1, c)};
      }
      char lower = absl::ascii_tolower(c);
      std::vector<std::string> variants{std::string(1, lower),
                                        std::string(1, absl::ascii_toupper(c))};
      if (lower == 'k') {
        variants.emplace_back("\xE2\x84\xAA");
      } else if (lower == 's') {
        variants.emplace_back("\xC5\xBF");
      }
      return variants;
    };
    return LocaleManagerBase::getCaseVariantsOfPrefixImpl(
        s, variantsOfNextCodepoint, canBeExtended, maxNumExtended);
  }

  // Every byte is its own sort weight (see `getSortKey`), so the prefix range
  // of `s` contains every word that starts with `s` (see
  // `LocaleManagerICU::getPrefixesCoveringExtensions`).
  [[nodiscard]] std::vector<std::string> getPrefixesCoveringExtensions(
      std::string_view s) const {
    return {std::string{s}};
  }
};

// Select the ICU or the NoICU locale manager depending on whether the
// `QLEVER_NO_UNICODE` macro is defined. The macro is defined by the CMake
// option of the same name.
//
// NOTE: An index records whether its vocabulary is sorted by ICU collation or
// by codepoints (`has-icu-support` in the index metadata, which is `false` for
// the codepoint order). A binary with ICU can load both kinds of index (it
// then uses the `LocaleManagerICU` with the matching `codepointOrder`), a
// binary without ICU only the latter (see `IndexImpl::applyConfiguration`).
#ifdef QLEVER_NO_UNICODE
using LocaleManager = LocaleManagerNoICU;
#else
using LocaleManager = LocaleManagerICU;
#endif

#endif  // QLEVER_SRC_INDEX_VOCABULARY_LOCALEMANAGER_H
