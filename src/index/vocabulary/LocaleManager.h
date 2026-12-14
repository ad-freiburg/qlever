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

#ifndef QLEVER_NO_UNICODE
#include <unicode/coll.h>
#include <unicode/locid.h>
#include <unicode/normalizer2.h>
#include <unicode/uchar.h>
#include <unicode/ucol.h>
#include <unicode/uniset.h>
#include <unicode/unistr.h>
#include <unicode/unorm2.h>
#include <unicode/usetiter.h>
#include <unicode/utf8.h>
#include <unicode/utypes.h>
#endif  // QLEVER_NO_UNICODE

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
#include "util/HashMap.h"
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
};

#ifndef QLEVER_NO_UNICODE

// This class wraps all calls to the ICU library that are required by QLever
// when comparing strings according to a Locale.
class LocaleManagerICU : public LocaleManagerBase {
 private:
  icu::Locale icuLocale_;  // the held locale
  /* One collator for each collation Level to make this class threadsafe.
   * Needed because setting the collation level and comparing strings are 2
   * different steps in icu. */
  std::array<std::unique_ptr<icu::Collator>, qlever::enumSize<Level>>
      collators_;
  UColAttributeValue ignorePunctuationStatus_ =
      UCOL_NON_IGNORABLE;  // how to sort punctuation etc.

  // Actually locale-independent, but useful to place here since it wraps ICU.
  // Initialized by the `setupCollators()` method.
  const icu::Normalizer2* normalizer_ = nullptr;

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
    // for "en_US" with ICU 78, 0 if the collation has no partial
    // contractions).
    size_t maxPrefixNumCodepoints_ = 0;
    // For each last code point of the `prefix_` of the `entries_`, the minimal
    // combining class of the code point that follows the `prefix_` in the
    // `contraction_`. See `removeTrailingCombiningMarks`.
    ad_utility::HashMap<UChar32, uint8_t> minCombiningClassAfterPrefix_;
  };
  // Computed on first use, as this takes several milliseconds, and many
  // `LocaleManagerICU`s are created but never need it (e.g. one per
  // `Vocabulary` and per `setLocale` call, also in tests). Copies share it,
  // because they use the same collation.
  std::shared_ptr<PartialContractions> partialContractions_ =
      std::make_shared<PartialContractions>();

 public:
  // Default constructor. Use the settings from "../global/Constants.h"
  LocaleManagerICU()
      : LocaleManagerICU(std::string{LOCALE_DEFAULT_LANG},
                         std::string{LOCALE_DEFAULT_COUNTRY},
                         LOCALE_DEFAULT_IGNORE_PUNCTUATION) {}

  // `lang` is the language of the locale, e.g. "en" or "de". `country` is the
  // country of the locale, e.g. "US" or "CA". If
  // `ignorePunctuationAtFirstLevel` is true then spaces/punctuation etc. will
  // only be considered for comparisons if strings match otherwise. Throws
  // `std::runtime_error` if the locale cannot be constructed from `lang` and
  // `country`. \todo(joka921): make the exact punctuation level configurable.
  LocaleManagerICU(const std::string& lang, const std::string& country,
                   bool ignorePunctuationAtFirstLevel)
      : icuLocale_(lang.c_str(), country.c_str()),
        ignorePunctuationStatus_(
            ignorePunctuationAtFirstLevel ? UCOL_SHIFTED : UCOL_NON_IGNORABLE) {
    if (icuLocale_.isBogus()) {
      throw std::runtime_error("Could not create locale with language " + lang +
                               " and Country " + country);
    }
    setupCollators();
    setIgnorePunctuationOnFirstLevels(ignorePunctuationStatus_);
  }

  // Copy constructor.
  LocaleManagerICU(const LocaleManagerICU& rhs)
      : LocaleManagerBase(),
        icuLocale_(rhs.icuLocale_),
        ignorePunctuationStatus_(rhs.ignorePunctuationStatus_),
        partialContractions_(rhs.partialContractions_) {
    setupCollators();
    setIgnorePunctuationOnFirstLevels(ignorePunctuationStatus_);
  }

  // Assign from another LocaleManagerICU.
  LocaleManagerICU& operator=(const LocaleManagerICU& other) {
    if (this == &other) return *this;
    icuLocale_ = other.icuLocale_;
    ignorePunctuationStatus_ = other.ignorePunctuationStatus_;
    partialContractions_ = other.partialContractions_;
    setupCollators();
    setIgnorePunctuationOnFirstLevels(ignorePunctuationStatus_);
    return *this;
  }

  // Move operations and destructor. Moving simply transfers the owned
  // collators (unique pointers), the movable `icu::Locale`, and the non-owning
  // `normalizer_`. All of these move without throwing, so a defaulted move is
  // genuinely `noexcept`. The moved-from object is left with null collators,
  // which is a valid but unspecified state that must not be used afterwards.
  LocaleManagerICU(LocaleManagerICU&&) noexcept = default;
  LocaleManagerICU& operator=(LocaleManagerICU&&) noexcept = default;
  ~LocaleManagerICU() = default;

  // Compare two UTF-8 encoded string_views according to the held Locale.
  // Compare according to the collation Level `level`. Return <0 iff a<b, >0 iff
  // a>b, 0 iff a==b.
  [[nodiscard]] int compare(std::string_view a, std::string_view b,
                            const Level level) const {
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
  // with the UTF-8 string `s`. The first one is `s` without its trailing
  // combining marks (see below), the others are only needed because of
  // contractions.
  //
  // The prefix range of `s` alone does not suffice, because the collation has
  // contractions, which sort a sequence of code points as a unit. For example,
  // the Thai vowel "เ" is written before, but sorted after the consonant that
  // follows it, so the prefix range of "เ" does not contain "เก". Consider a
  // word `w` that starts with `s`. If no contraction of `w` starts in `s` and
  // ends after it, the sort key of `w` starts with the one of `s`. Otherwise,
  // let `s = p + t` and `w = p + c + ...` where `c` is that contraction. Then
  // the sort key of `w` starts with the one of `p` followed by the one of `c`,
  // and `p + CGJ + c` (just `c` if `p` is empty) is one of the returned
  // strings, unless the sort key of `c` starts with the one of `t` (then the
  // sort key of `w` starts with the one of `s`, too). Such contractions only
  // exist in a few scripts, for all other strings the result is `{s}`.
  //
  // The CGJ (U+034F COMBINING GRAPHEME JOINER) is ignored by the collation, but
  // prevents that `p + c` forms a contraction that `w` does not contain. For
  // example, in the locale "my" the word "ဥဒ့်" (U+1025 U+1012 U+1037 U+103A)
  // contains the contraction "ဒ်" (U+1012 U+103A), as the collation skips the
  // U+1037. But "ဥ" + "ဒ်" is itself a longer contraction, which sorts
  // differently.
  //
  // Trailing combining marks are removed, because a contraction may skip them
  // (e.g. "и" + U+0323 + U+0306 contains the contraction "и" + U+0306). Most
  // of them have no `PRIMARY` weight anyway. This includes code points whose
  // canonical decomposition starts with a combining mark (e.g. the Tibetan
  // vowel sign U+0F75, which decomposes to U+0F71 U+0F74). A trailing code
  // point whose canonical decomposition ends with a combining mark may have to
  // be decomposed first, because a combining mark of `w` that follows it may be
  // reordered into it. For example, in the locale "yo" the word "ḝ" + U+0323
  // (where "ḝ" is "e" + U+0327 + U+0306) contains the contraction "ẹ" ("e" +
  // U+0323), so its range is covered by the one of "ẹ", but not by the one of
  // "ḝ". See `removeTrailingCombiningMarks` for the details.
  //
  // The guarantee was checked with random words for all locales of ICU 78.
  //
  // The cost:
  // 1. Removing the trailing combining marks takes one step per trailing
  //    combining mark plus one step for the code point that ends the loop. A
  //    string that ends with an ASCII character takes a single comparison, and
  //    one that ends with another code point without combining marks a single
  //    lookup of its combining classes.
  // 2. Then for each of the last `maxPrefixNumCodepoints_` code points of the
  //    stripped `s` (at most 2 for "en_US" with ICU 78), one binary
  //    search over the partial contractions (about 1100 entries for "en_US"
  //    with ICU 78) looks up the suffix of `s` that starts at that code point.
  //    This is independent of whether these code points are combining or not.
  // 3. The one-time computation of the partial contractions (see
  //    `getPartialContractions`) takes several milliseconds and dominates.
  [[nodiscard]] std::vector<std::string> getPrefixesCoveringExtensions(
      std::string_view s) const {
    std::string decomposed;
    std::string_view prefix = removeTrailingCombiningMarks(s, decomposed);
    std::vector<std::string> result{std::string{prefix}};
    // Split `prefix = p + t` for each suffix `t` of up to
    // `maxPrefixNumCodepoints_` code points (longer suffixes cannot be the
    // `prefix_` of a partial contraction), and add `p + CGJ + c` for each
    // partial contraction `c` that starts with `t`.
    static constexpr std::string_view combiningGraphemeJoiner = "\xcd\x8f";
    const auto* bytes = reinterpret_cast<const uint8_t*>(prefix.data());
    auto begin = static_cast<int32_t>(prefix.size());
    for (size_t numCodepoints = 0;
         begin > 0 &&
         numCodepoints < getPartialContractions().maxPrefixNumCodepoints_;
         ++numCodepoints) {
      U8_BACK_1(bytes, 0, begin);
      for (const auto& entry :
           getPartialContractionsWithPrefix(prefix.substr(begin))) {
        // The CGJ is not needed if `p` is empty.
        result.push_back(absl::StrCat(
            prefix.substr(0, begin),
            begin == 0 ? std::string_view{} : combiningGraphemeJoiner,
            entry.contraction_));
      }
    }
    return result;
  }

  // Normalize a Utf8 string to a canonical representation.
  // Maps e.g. single codepoint é and e + accent aigu to single codepoint é by
  // applying the UNICODE NFC (Normalization form C) This is independent from
  // the locale. `input` must be UTF-8 encoded; return the NFC canonical form in
  // UTF-8 encoding.
  [[nodiscard]] std::string normalizeUtf8(std::string_view input) const {
    std::string res;
    icu::StringByteSink<std::string> sink(&res);
    UErrorCode err = U_ZERO_ERROR;
    normalizer_->normalizeUTF8(0, toStringPiece(input), sink, nullptr, err);
    raise(err);
    return res;
  }

 private:
  // raise an exception if the error code holds an error.
  static void raise(const UErrorCode& err) {
    if (U_FAILURE(err)) {
      throw std::runtime_error(u_errorName(err));
    }
  }

  // Return `s` without its trailing combining marks, for
  // `getPrefixesCoveringExtensions`. If a code point has to be decomposed, the
  // result is stored in `decomposed`, else the result is a prefix of `s`.
  //
  // A trailing code point `x` whose canonical decomposition ends with a
  // combining mark (`x` = `b` + marks, e.g. "ḝ" = "e" + U+0327 + U+0306) is
  // decomposed (and then its marks removed) if a combining mark `m` of a word
  // that follows `x` may be reordered into `x` and form a contraction with
  // `b` that the range of `x` does not cover. This requires that `b` is the
  // last code point of the `prefix_` of a partial contraction, which continues
  // with a code point whose combining class is less than the one of the last
  // mark of `x` (else `m` cannot be reordered before that mark). For "en_US",
  // this holds only for a few Arabic, Indic and Tibetan code points (e.g. "أ",
  // which is U+0627 U+0654, and U+0627 U+0655 is a contraction), so for most
  // strings nothing is decomposed.
  std::string_view removeTrailingCombiningMarks(std::string_view s,
                                                std::string& decomposed) const {
    const auto& minCombiningClassAfterPrefix =
        getPartialContractions().minCombiningClassAfterPrefix_;
    while (!s.empty()) {
      // ASCII characters are no combining marks and have no decomposition.
      if (static_cast<unsigned char>(s.back()) < 0x80) {
        break;
      }
      const auto* bytes = reinterpret_cast<const uint8_t*>(s.data());
      auto begin = static_cast<int32_t>(s.size());
      UChar32 codepoint;
      U8_PREV(bytes, 0, begin, codepoint);
      if (u_getIntPropertyValue(codepoint,
                                UCHAR_LEAD_CANONICAL_COMBINING_CLASS) != 0) {
        s = s.substr(0, begin);
        continue;
      }
      auto trailingCombiningClass = u_getIntPropertyValue(
          codepoint, UCHAR_TRAIL_CANONICAL_COMBINING_CLASS);
      if (trailingCombiningClass == 0) {
        break;
      }
      icu::UnicodeString decomposition;
      AD_CORRECTNESS_CHECK(
          normalizer_->getDecomposition(codepoint, decomposition));
      auto it = minCombiningClassAfterPrefix.find(decomposition.char32At(0));
      if (it == minCombiningClassAfterPrefix.end() ||
          it->second >= trailingCombiningClass) {
        break;
      }
      // The decomposition is complete, so its first code point has no
      // decomposition, and the loop terminates.
      std::string result{s.substr(0, begin)};
      decomposition.toUTF8String(result);
      decomposed = std::move(result);
      s = decomposed;
    }
    return s;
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
            UChar32 last =
                contraction.char32At(contraction.moveIndex32(end, -1));
            auto next = static_cast<uint8_t>(
                u_getCombiningClass(contraction.char32At(end)));
            auto [it, isNew] =
                partialContractions.minCombiningClassAfterPrefix_.try_emplace(
                    last, next);
            it->second = std::min(it->second, next);
          }
        }
      }
      ql::ranges::sort(entries, std::less<>{}, &PartialContraction::tie);
      // NOTE: `ql::ranges::unique` does not work because of a discrepancy in
      // the interfaces of `std::ranges` and `range-v3`.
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

    // also setup the normalizer
    UErrorCode err = U_ZERO_ERROR;
    normalizer_ =
        icu::Normalizer2::getInstance(nullptr, "nfc", UNORM2_COMPOSE, err);
    raise(err);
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

// A `LocaleManager` that completely ignores the locale, and only compares
// strings byte-wise (no UTF handling). Can be used if ICU is not available and
// correct unicode handling is not important.
class LocaleManagerNoICU : public LocaleManagerBase {
 public:
  LocaleManagerNoICU() = default;

  LocaleManagerNoICU(const std::string& /*lang*/,
                     const std::string& /*country*/,
                     bool /*ignorePunctuationAtFirstLevel*/) {}

  [[nodiscard]] int compare(std::string_view a, std::string_view b,
                            const Level /*level*/) const {
    return std::clamp(a.compare(b), -1, 1);
  }

  static int compare(const SortKey& a, const SortKey& b,
                     [[maybe_unused]] const Level = Level::PRIMARY) {
    return a.compare(b);
  }

  [[nodiscard]] SortKey getSortKey(std::string_view s,
                                   const Level /*level*/) const {
    return SortKey{::ranges::to<U8String>(s | ql::views::transform([](char c) {
                                            return static_cast<uint8_t>(c);
                                          }))};
  }

  [[nodiscard]] std::pair<size_t, SortKey> getPrefixSortKey(
      std::string_view s, size_t prefixLength) const {
    // Every byte is its own sort weight (see `getSortKey`), so the prefix sort
    // key is just the first `min(prefixLength, s.size())` bytes.
    size_t numBytes = std::min(prefixLength, s.size());
    return {numBytes, getSortKey(s.substr(0, numBytes), Level::PRIMARY)};
  }

  // Lowercase `s`. As a preparatory step this still reuses the ICU-based
  // `ad_utility::utf8ToLower`; a truly ICU-free implementation will be added
  // when ICU is actually made optional.
  [[nodiscard]] std::string getLowercaseUtf8(std::string_view s) const {
    return ad_utility::utf8ToLower(s);
  }

  // As this class does no unicode handling, normalization is a no-op.
  [[nodiscard]] std::string normalizeUtf8(std::string_view input) const {
    return std::string(input);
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
// option of the same name. Because the two variants produce different sort
// orders, an index records which variant it was built with
// (`has-icu-support` in the index metadata), and loading an index with a
// mismatching binary fails (see `IndexImpl::applyConfiguration`).
#ifdef QLEVER_NO_UNICODE
using LocaleManager = LocaleManagerNoICU;
#else
using LocaleManager = LocaleManagerICU;
#endif

#endif  // QLEVER_SRC_INDEX_VOCABULARY_LOCALEMANAGER_H
