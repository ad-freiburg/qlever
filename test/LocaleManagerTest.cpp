// Copyright 2026 The QLever Authors, in particular:
//
// 2019 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025 Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>
#ifndef QLEVER_NO_UNICODE
#include <unicode/uvernum.h>
#endif

#include "./util/GTestHelpers.h"
#include "backports/StartsWithAndEndsWith.h"
#include "index/vocabulary/StringSortComparator.h"
using namespace std::literals;
using ad_utility::source_location;

// _____________________________________________________________________________
TEST(LocaleManagerTest, Levels) {
  using L = LocaleManager::Level;
  LocaleManager loc;

  ASSERT_EQ(loc.compare("alpha", "ALPHA", L::SECONDARY), 0);
  ASSERT_LT(loc.compare("alpha", "ALPHA", L::TERTIARY), 0);
  ASSERT_EQ(loc.compare("älpha", "ALPHA", L::PRIMARY), 0);
  ASSERT_GT(loc.compare("älpha", "ALPHA", L::SECONDARY), 0);
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, getLowercaseUtf8) {
  LocaleManager loc;
  ASSERT_EQ("schindler's list", loc.getLowercaseUtf8("Schindler's List"));
  ASSERT_EQ("#+-_foo__bar++", loc.getLowercaseUtf8("#+-_foo__Bar++"));
  ASSERT_EQ("fôéßaéé", loc.getLowercaseUtf8("FÔÉßaéÉ"));
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, Punctuation) {
  using L = LocaleManager::Level;
  {
    LocaleManager loc("en", "US", false);
    ASSERT_LT(loc.compare("a.c", "ab", L::IDENTICAL), 0);
    ASSERT_LT(loc.compare(".a", "a", L::IDENTICAL), 0);
    ASSERT_LT(loc.compare(".a", "a", L::PRIMARY), 0);
  }
  {
    LocaleManager loc("en", "US", true);
    ASSERT_GT(loc.compare("a.c", "ab", L::IDENTICAL), 0);
    ASSERT_LT(loc.compare(".a", "a", L::IDENTICAL), 0);
    ASSERT_EQ(loc.compare(".a", "a", L::PRIMARY), 0);
    ASSERT_EQ(loc.compare(".a", "#?a", L::PRIMARY), 0);
    ASSERT_EQ(loc.compare(".a", "#?a", L::TERTIARY), 0);
    ASSERT_LT(loc.compare(".a", "#?a", L::QUARTERNARY), 0);
  }
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, Normalization) {
  // é as single codepoints
  std::string as = "\xc3\xa9"s;
  // é as e + accent aigu
  std::string bs = "e\xcc\x81"s;
  ASSERT_EQ(2u, as.size());
  ASSERT_EQ(3u, bs.size());
  LocaleManager loc;
  auto resA = loc.normalizeUtf8(as);
  auto resB = loc.normalizeUtf8(bs);
  ASSERT_EQ(resA, resB);
  ASSERT_EQ(resA, as);
}

// _____________________________________________________________________________
TEST(LocaleManager, PrefixSortKey) {
  SimpleStringComparator comp("en", "US", true);
  LocaleManager locIgnorePunct = comp.getLocaleManager();
  LocaleManager locRespectPunct("en", "US", false);

  // Assert that all possible prefix sort keys of `s` are indeed prefixes
  // of the `SortKey` of `s`.
  auto testSortKeysForLocale = [](std::string_view s,
                                  const LocaleManager& loc) {
    auto complete = loc.getSortKey(s, LocaleManager::Level::PRIMARY).get();
    for (size_t i = 0; i < s.size(); ++i) {
      auto [numCodepoints, partial] = loc.getPrefixSortKey(s, i);
      (void)numCodepoints;
      ASSERT_TRUE(ql::starts_with(complete, partial.get()));
    }
  };

  auto testSortKeys = [&testSortKeysForLocale, &locIgnorePunct,
                       &locRespectPunct](std::string_view s) {
    testSortKeysForLocale(s, locIgnorePunct);
    testSortKeysForLocale(s, locRespectPunct);
  };

  testSortKeys("original");
  testSortKeys("Häll!!ö.ö");

  testSortKeys("vivæ");
  testSortKeys("vivae");
  testSortKeys("vivaret");

  testSortKeys("viɡorous");
  testSortKeys("vigorous");

  // Show the current limitations:
  // The words vivæ and vivae compare equal on the primary level, but they
  // get different prefixSortKeys for prefix length 4, because "ae" are two
  // codepoints, whereas "æ" is one.
  auto a = locIgnorePunct.getPrefixSortKey("vivæ", 4).second;
  auto b = locIgnorePunct.getPrefixSortKey("vivae", 4).second;

  ASSERT_GT(a.size(), b.size());
  ASSERT_TRUE(a.starts_with(b));
  // Also test the defaulted consistent comparison.
  ASSERT_GT(a, b);
  ASSERT_EQ(a, a);
  ASSERT_NE(a, b);
  ASSERT_FALSE(comp("vivæ", "vivae", LocaleManager::Level::PRIMARY));
  ASSERT_FALSE(comp("vivæ", "vivae", LocaleManager::Level::PRIMARY));
}

#ifndef QLEVER_NO_UNICODE
// The following tests are specific to the ICU-based `LocaleManagerICU`.

// _____________________________________________________________________________
TEST(LocaleManagerTest, BogusLocaleThrows) {
  // A language string that is too long for ICU yields a "bogus" locale, which
  // the constructor must reject.
  AD_EXPECT_THROW_WITH_MESSAGE(
      LocaleManagerICU(std::string(1000, 'a'), "US", false),
      ::testing::HasSubstr("Could not create locale"));
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, CopyAssignment) {
  using L = LocaleManager::Level;
  LocaleManagerICU ignorePunct("en", "US", true);
  LocaleManagerICU respectPunct("en", "US", false);
  // Precondition: the two managers disagree on punctuation handling.
  ASSERT_EQ(ignorePunct.compare(".a", "a", L::PRIMARY), 0);
  ASSERT_LT(respectPunct.compare(".a", "a", L::PRIMARY), 0);
  // Copy-assignment transfers the locale settings.
  respectPunct = ignorePunct;
  EXPECT_EQ(respectPunct.compare(".a", "a", L::PRIMARY), 0);
  // Self-assignment is a no-op (via a reference to avoid `-Wself-assign`).
  LocaleManagerICU& ref = respectPunct;
  respectPunct = ref;
  EXPECT_EQ(respectPunct.compare(".a", "a", L::PRIMARY), 0);
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, RaiseThrowsOnIcuError) {
  // Force an ICU error through the public `compare`: a `string_view` with null
  // data but nonzero size makes `compareUTF8` fail with
  // `U_ILLEGAL_ARGUMENT_ERROR`, which `raise` turns into an exception. The null
  // pointer is never dereferenced, as ICU reports the error first.
  LocaleManagerICU loc;
  std::string_view nullView{static_cast<const char*>(nullptr), 5};
  AD_EXPECT_THROW_WITH_MESSAGE(
      (void)loc.compare(nullView, "a", LocaleManager::Level::PRIMARY),
      ::testing::HasSubstr("U_ILLEGAL_ARGUMENT_ERROR"));
}
// _____________________________________________________________________________
TEST(LocaleManagerTest, getPrefixesCoveringExtensions) {
  using L = LocaleManager::Level;
  using ::testing::Contains;
  using ::testing::ElementsAre;
  for (bool ignorePunctuation : {false, true}) {
    LocaleManagerICU loc("en", "US", ignorePunctuation);
    auto prefixes = [&loc](std::string_view s) {
      return loc.getPrefixesCoveringExtensions(s);
    };
    // The Thai vowel "เ" sorts after the consonant that follows it, so the sort
    // key of "เ" is not a prefix of the sort key of "เก".
    EXPECT_FALSE(loc.getSortKey("เก", L::PRIMARY)
                     .starts_with(loc.getSortKey("เ", L::PRIMARY)));
    auto thai = prefixes("เ");
    EXPECT_EQ(thai.front(), "เ");
    EXPECT_THAT(thai, Contains("เก"));
    // A nonempty `p` is separated from the contraction by a CGJ (U+034F), so
    // that the two do not form another contraction.
    EXPECT_THAT(prefixes("กรุงเ"), Contains("กรุง\xcd\x8fเท"));
    // The same holds for the Lao vowel "ເ".
    EXPECT_THAT(prefixes("ເ"), Contains("ເກ"));
    // "и" + U+0306 is a contraction, the decomposed "й".
    auto bi = ElementsAre("Би", "Б\xcd\x8fи\xcc\x86");
    EXPECT_THAT(prefixes("Би"), bi);
    // Trailing combining marks are removed, because a contraction may skip
    // them: "и" + U+0323 (combining dot below) + U+0306 contains the
    // contraction "и" + U+0306.
    EXPECT_THAT(prefixes("Би\xcc\xa3"), bi);
    // The same for U+0F75, which has combining class 0, but decomposes to the
    // combining marks U+0F71 U+0F74.
    EXPECT_THAT(prefixes("Би\xe0\xbd\xb5"), bi);
    // A trailing precomposed code point is decomposed if a combining mark that
    // follows it may be reordered into it and form a contraction: "أ" is
    // U+0627 U+0654, and U+0627 U+0655 is a contraction.
    auto alef = prefixes("\xd8\xb3\xd8\xa3");
    EXPECT_EQ(alef.front(), "\xd8\xb3\xd8\xa7");
    EXPECT_THAT(alef, Contains("\xd8\xb3\xcd\x8f\xd8\xa7\xd9\x95"));
    // But not "й", as U+0306 cannot be reordered before its U+0306, and not
    // "é", as "e" starts no partial contraction.
    EXPECT_THAT(prefixes("Б\xd0\xb9"), ElementsAre("Б\xd0\xb9"));
    std::string_view cafe = "Caf\xc3\xa9";  // codespell-ignore
    EXPECT_THAT(prefixes(cafe), ElementsAre(cafe));
    EXPECT_THAT(prefixes("ab\xcc\x81"), ElementsAre("ab"));
    // A partial contraction with a `prefix_` of two code points: Kannada
    // U+0CC6 U+0CC2 of the contraction U+0CC6 U+0CC2 U+0CD5.
    EXPECT_THAT(prefixes("x\xe0\xb3\x86\xe0\xb3\x82"),
                ElementsAre("x\xe0\xb3\x86\xe0\xb3\x82",
                            "x\xcd\x8f\xe0\xb3\x86\xe0\xb3\x82\xe0\xb3\x95"));
#if U_ICU_VERSION_MAJOR_NUM >= 76
    // The same with two 4-byte code points: Gurung Khema (added in Unicode 16,
    // which ICU supports since version 76) U+1611E U+1611E of the contractions
    // with U+1611F and U+16120.
    EXPECT_THAT(
        prefixes("x\xf0\x96\x84\x9e\xf0\x96\x84\x9e"),
        ::testing::IsSupersetOf(
            {"x\xcd\x8f\xf0\x96\x84\x9e\xf0\x96\x84\x9e\xf0\x96\x84\x9f",
             "x\xcd\x8f\xf0\x96\x84\x9e\xf0\x96\x84\x9e\xf0\x96\x84\xa0"}));
#endif
    // All other strings are unchanged. In particular "l·" is a contraction,
    // but its sort key starts with the sort key of "l".
    EXPECT_THAT(prefixes("เชียง"), ElementsAre("เชียง"));
    EXPECT_THAT(prefixes("abc"), ElementsAre("abc"));
    EXPECT_THAT(prefixes("al"), ElementsAre("al"));
    EXPECT_THAT(prefixes("ቻ"), ElementsAre("ቻ"));
    EXPECT_THAT(prefixes(""), ElementsAre(""));
  }
}

// Test the guarantee of `getPrefixesCoveringExtensions` for the locale
// `language`_`country`: for each prefix of each of the `strings`, the sort key
// of one of the returned strings is a prefix of the sort key of the string.
// That string need not be a prefix of the string itself, as a contraction may
// skip combining marks (see the "и" below).
static void expectPrefixesCoverExtensions(
    const std::string& language, const std::string& country,
    const std::vector<std::string>& strings,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  using L = LocaleManager::Level;
  for (bool ignorePunctuation : {false, true}) {
    LocaleManagerICU loc(language, country, ignorePunctuation);
    // Copies share the (lazily computed) partial contractions.
    LocaleManagerICU copy = loc;
    for (const auto& s : strings) {
      auto key = loc.getSortKey(s, L::PRIMARY);
      for (size_t numCodepoints = 1;; ++numCodepoints) {
        auto [actualNumCodepoints, prefix] =
            ad_utility::getUTF8Prefix(s, numCodepoints);
        if (actualNumCodepoints < numCodepoints) {
          break;
        }
        auto covering = loc.getPrefixesCoveringExtensions(prefix);
        EXPECT_EQ(covering, copy.getPrefixesCoveringExtensions(prefix));
        EXPECT_TRUE(ql::ranges::any_of(covering,
                                       [&](const std::string& p) {
                                         return key.starts_with(
                                             loc.getSortKey(p, L::PRIMARY));
                                       }))
            << language << "_" << country << " " << s << " " << prefix;
      }
    }
  }
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, getPrefixesCoveringExtensionsYieldsSortKeyPrefix) {
  std::vector<std::string> strings{"เชียงใหม่",
                                   "กรุงเทพมหานคร",
                                   "ເມືອງ",
                                   "ᦵᦀ",
                                   "ꪵꪀ",
                                   "ཀཱི",
                                   "ቻይና",
                                   "Häll!!ö.ö",
                                   "l·l",
                                   "И"
                                   "\xcc\x86"
                                   "ошкар-Ола",
                                   "и"
                                   "\xcc\xa3\xcc\x86"
                                   "x",
                                   "и"
                                   "\xe0\xbd\xb5\xcc\x86"
                                   "x",
                                   "ا"
                                   "\xd9\x93"
                                   "ب"};
  expectPrefixesCoverExtensions("en", "US", strings);
}

// Words that need the CGJ and the decomposition of a trailing precomposed code
// point in `getPrefixesCoveringExtensions` in some other locales. Some of them
// are not in NFC, which the vocabulary does not require.
TEST(LocaleManagerTest, getPrefixesCoveringExtensionsOtherLocales) {
  // "ဥ" + "ဒ်" is a contraction, which the word does not contain, as it skips
  // the U+1037 only for the contraction "ဒ်" (U+1012 U+103A). Needs the CGJ.
  expectPrefixesCoverExtensions(
      "my", "MM", {"\xe1\x80\xa5\xe1\x80\x92\xe1\x80\xb7\xe1\x80\xba"});
  // "D" + U+0EB9 + U+030C contains the contraction "DŽ" (not in NFC). Needs the
  // CGJ.
  expectPrefixesCoverExtensions("hr", "HR", {"DZ\xe0\xba\xb9\xcc\x8c"});
  // "ḝ" + U+0323 contains the contraction "ẹ" ("e" + U+0323), as U+0323 is
  // reordered before the U+0306 of "ḝ". Needs the decomposition.
  expectPrefixesCoverExtensions("yo", "NG",
                                {"\xe1\xb8\x9d\xcc\xa3"
                                 "x"});
  // "ọ" + U+031B contains the contraction "ơ" (not in NFC). Needs the
  // decomposition.
  expectPrefixesCoverExtensions("vi", "VN",
                                {"\xe1\xbb\x8d\xcc\x9b"
                                 "x"});
  // U+0F76 decomposes to U+0FB2 U+0F80 (not in NFC). Needs the decomposition.
  expectPrefixesCoverExtensions(
      "bo", "CN",
      {"\xe0\xbd\x96\xe0\xbd\x82\xe0\xbd\xb6\xe0\xba\xb9\xe0\xbd\xbc"
       "x"});
}
#endif  // QLEVER_NO_UNICODE

// The following tests exercise the ICU-free (bytewise) `LocaleManagerNoICU`.
// They are always compiled and run, regardless of whether QLever is built with
// ICU, so that the ICU-free code path is covered.

// _____________________________________________________________________________
TEST(LocaleManager, NoICUPrefixSortKey) {
  using L = LocaleManagerNoICU::Level;
  LocaleManagerNoICU loc;
  // The bytewise prefix sort key is the first `min(prefixLength, size)` bytes.
  auto expectPrefix = [&loc](std::string_view s, size_t prefixLength,
                             size_t expectedNum,
                             std::string_view expectedBytes) {
    auto [num, key] = loc.getPrefixSortKey(s, prefixLength);
    EXPECT_EQ(num, expectedNum);
    EXPECT_EQ(key.get(), loc.getSortKey(expectedBytes, L::PRIMARY).get());
  };
  // Prefix shorter than the string.
  expectPrefix("abcdef", 3, 3, "abc");
  // Prefix length exceeding the string: the whole string is returned.
  expectPrefix("abc", 10, 3, "abc");
  // Empty string.
  expectPrefix("", 5, 0, "");
}

// _____________________________________________________________________________
TEST(LocaleManager, NoICU) {
  using L = LocaleManagerNoICU::Level;
  LocaleManagerNoICU loc;

  // Comparison is bytewise, so (unlike ICU) case and punctuation matter and the
  // collation level is irrelevant.
  for (L level : {L::PRIMARY, L::SECONDARY, L::TERTIARY, L::QUARTERNARY,
                  L::IDENTICAL, L::TOTAL}) {
    // 'A' (65) < 'a' (97).
    EXPECT_LT(loc.compare("ALPHA", "alpha", level), 0);
    EXPECT_GT(loc.compare("alpha", "ALPHA", level), 0);
    EXPECT_EQ(loc.compare("alpha", "alpha", level), 0);
    EXPECT_LT(loc.compare("alpha", "beta", level), 0);
  }

  // As a preparatory step the lowercasing still reuses the ICU-based
  // `ad_utility::utf8ToLower`.
  EXPECT_EQ("schindler's list", loc.getLowercaseUtf8("Schindler's List"));
  EXPECT_EQ("café", loc.getLowercaseUtf8("CAFé"));

  // Normalization is a no-op.
  std::string composed = "\xc3\xa9";     // é as a single codepoint
  std::string decomposed = "e\xcc\x81";  // é as e + combining accent
  EXPECT_EQ(loc.normalizeUtf8(composed), composed);
  EXPECT_EQ(loc.normalizeUtf8(decomposed), decomposed);

  // Sort keys are bytes, so the prefix range of a string contains all its
  // extensions.
  EXPECT_EQ(loc.getPrefixesCoveringExtensions("เ"),
            std::vector<std::string>{"เ"});

  // The sort key is just the bytes of the input.
  auto sortKey = loc.getSortKey("abc", L::PRIMARY);
  EXPECT_EQ(sortKey.get().size(), 3u);
  EXPECT_EQ(loc.compare(loc.getSortKey("abc", L::PRIMARY),
                        loc.getSortKey("abd", L::PRIMARY)),  // codespell-ignore
            -1);
}

// _____________________________________________________________________________
TEST(LocaleManager, upperBoundOfExtensionsOrNullopt) {
  using SortKey = LocaleManagerBase::SortKey;
  auto key = [](std::vector<uint8_t> bytes) {
    return SortKey{LocaleManagerBase::U8String(bytes.begin(), bytes.end())};
  };
  auto upperBound = [](const SortKey& sortKey) {
    return sortKey.upperBoundOfExtensionsOrNullopt();
  };
  EXPECT_EQ(upperBound(key({1, 2})), key({1, 3}));
  // Trailing `0xFF` bytes cannot be incremented, so they are removed.
  EXPECT_EQ(upperBound(key({1, 0xFF})), key({2}));
  EXPECT_EQ(upperBound(key({1, 0xFF, 0xFF})), key({2}));
  EXPECT_LT(key({1, 0xFF, 0xFF, 7}), upperBound(key({1, 0xFF})).value());
  // Every key is an extension of these.
  EXPECT_FALSE(upperBound(key({0xFF, 0xFF})).has_value());
  EXPECT_FALSE(upperBound(key({})).has_value());
}
