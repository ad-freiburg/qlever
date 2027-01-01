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
    LocaleManager loc(LocaleConfig{"en", "US", false});
    ASSERT_LT(loc.compare("a.c", "ab", L::IDENTICAL), 0);
    ASSERT_LT(loc.compare(".a", "a", L::IDENTICAL), 0);
    ASSERT_LT(loc.compare(".a", "a", L::PRIMARY), 0);
  }
  {
    LocaleManager loc(LocaleConfig{"en", "US", true});
    ASSERT_GT(loc.compare("a.c", "ab", L::IDENTICAL), 0);
    ASSERT_LT(loc.compare(".a", "a", L::IDENTICAL), 0);
    ASSERT_EQ(loc.compare(".a", "a", L::PRIMARY), 0);
    ASSERT_EQ(loc.compare(".a", "#?a", L::PRIMARY), 0);
    ASSERT_EQ(loc.compare(".a", "#?a", L::TERTIARY), 0);
    ASSERT_LT(loc.compare(".a", "#?a", L::QUARTERNARY), 0);
  }
}

// _____________________________________________________________________________
TEST(LocaleManager, PrefixSortKey) {
  SimpleStringComparator comp(LocaleConfig{"en", "US", true});
  LocaleManager locIgnorePunct = comp.getLocaleManager();
  LocaleManager locRespectPunct(LocaleConfig{"en", "US", false});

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
      LocaleManagerICU(LocaleConfig{std::string(1000, 'a'), "US", false}),
      ::testing::HasSubstr("Could not create locale"));
}

// _____________________________________________________________________________
TEST(LocaleManagerTest, CopyAssignment) {
  using L = LocaleManager::Level;
  LocaleManagerICU ignorePunct(LocaleConfig{"en", "US", true});
  LocaleManagerICU respectPunct(LocaleConfig{"en", "US", false});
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

// Test that a `LocaleManagerICU` with the codepoint order compares exactly
// like the `LocaleManagerNoICU`.
TEST(LocaleManagerTest, CodepointOrder) {
  using L = LocaleManager::Level;
  LocaleManagerICU loc{LocaleConfig{"en", "US", false, true}};
  LocaleManagerNoICU noIcu;
  EXPECT_TRUE(loc.usesCodepointOrder());
  EXPECT_FALSE(LocaleManagerICU{}.usesCodepointOrder());

  // The comparison and the sort keys are exactly those of the
  // `LocaleManagerNoICU`, on all levels.
  std::vector<std::string> words{"",
                                 "a",
                                 "A",
                                 "b",
                                 "B",
                                 "ab",
                                 "\xc3\xa9",
                                 "e\xcc\x81",
                                 "Z",
                                 ".a",
                                 "\xc3\xbc"
                                 "ber"};
  for (L level : {L::PRIMARY, L::SECONDARY, L::TERTIARY, L::QUARTERNARY,
                  L::IDENTICAL, L::TOTAL}) {
    for (const auto& a : words) {
      for (const auto& b : words) {
        EXPECT_EQ(loc.compare(a, b, level), noIcu.compare(a, b, level))
            << a << ' ' << b;
      }
      EXPECT_EQ(loc.getSortKey(a, level).get(),
                noIcu.getSortKey(a, level).get());
    }
  }
  for (const auto& word : words) {
    for (size_t prefixLength : {0, 1, 2, 4}) {
      EXPECT_EQ(loc.getPrefixSortKey(word, prefixLength),
                noIcu.getPrefixSortKey(word, prefixLength));
    }
  }
  // In particular, the case and the punctuation matter.
  EXPECT_LT(loc.compare("Z", "a", L::PRIMARY), 0);
  EXPECT_LT(loc.compare(".a", "a", L::PRIMARY), 0);

  // The conversion to lowercase still uses ICU.
  EXPECT_EQ(loc.getLowercaseUtf8("JOS\xc3\x89"), "jos\xc3\xa9");

  // Copying keeps the codepoint order.
  LocaleManagerICU copy{loc};
  EXPECT_TRUE(copy.usesCodepointOrder());
  LocaleManagerICU assigned;
  assigned = loc;
  EXPECT_TRUE(assigned.usesCodepointOrder());
  EXPECT_LT(assigned.compare("Z", "a", L::PRIMARY), 0);

  // Sort keys are bytes, so the prefix range of a string contains all its
  // extensions.
  EXPECT_EQ(loc.getPrefixesCoveringExtensions("เ"),
            std::vector<std::string>{"เ"});
}

// Test `getPrefixesCoveringExtensions` for prefixes that end with the start of
// a contraction (the prefix itself comes first, then one string per such
// contraction) and for prefixes that do not (only the prefix itself).
TEST(LocaleManagerTest, getPrefixesCoveringExtensions) {
  using L = LocaleManager::Level;
  using ::testing::Contains;
  using ::testing::ElementsAre;
  for (bool ignorePunctuation : {false, true}) {
    LocaleManagerICU loc{LocaleConfig{"en", "US", ignorePunctuation}};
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
    EXPECT_THAT(prefixes("กรุงเ"), Contains("กรุงเท"));
    // The same holds for the Lao vowel "ເ".
    EXPECT_THAT(prefixes("ເ"), Contains("ເກ"));
    // "и" + U+0306 is a contraction, the decomposed "й".
    EXPECT_THAT(prefixes("Би"), ElementsAre("Би", "Би\xcc\x86"));
    // Trailing combining marks are removed, because a contraction may skip
    // them: "и" + U+0323 (combining dot below) + U+0306 contains the
    // contraction "и" + U+0306.
    EXPECT_THAT(prefixes("Би\xcc\xa3"), ElementsAre("Би", "Би\xcc\x86"));
    // The same for U+0F75, which has combining class 0, but decomposes to the
    // combining marks U+0F71 U+0F74.
    EXPECT_THAT(prefixes("Би\xe0\xbd\xb5"), ElementsAre("Би", "Би\xcc\x86"));
    EXPECT_THAT(prefixes("ab\xcc\x81"), ElementsAre("ab"));
    // A partial contraction with a `prefix_` of two code points: Kannada
    // U+0CC6 U+0CC2 of the contraction U+0CC6 U+0CC2 U+0CD5.
    EXPECT_THAT(prefixes("x\xe0\xb3\x86\xe0\xb3\x82"),
                ElementsAre("x\xe0\xb3\x86\xe0\xb3\x82",
                            "x\xe0\xb3\x86\xe0\xb3\x82\xe0\xb3\x95"));
#if U_ICU_VERSION_MAJOR_NUM >= 76
    // The same with two 4-byte code points: Gurung Khema (added in Unicode 16,
    // which ICU supports since version 76) U+1611E U+1611E of the contractions
    // with U+1611F and U+16120.
    EXPECT_THAT(
        prefixes("x\xf0\x96\x84\x9e\xf0\x96\x84\x9e"),
        ::testing::IsSupersetOf({"x\xf0\x96\x84\x9e\xf0\x96\x84\x9e\xf0\x96"
                                 "\x84\x9f",
                                 "x\xf0\x96\x84\x9e\xf0\x96\x84\x9e\xf0\x96"
                                 "\x84\xa0"}));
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

// Test the guarantee of `getPrefixesCoveringExtensions`: for each prefix of a
// string, the sort key of one of the returned strings is a prefix of the sort
// key of the string. That string need not be a prefix of the string itself, as
// a contraction may skip combining marks (see the "и" below).
TEST(LocaleManagerTest, getPrefixesCoveringExtensionsYieldsSortKeyPrefix) {
  using L = LocaleManager::Level;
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
  for (bool ignorePunctuation : {false, true}) {
    LocaleManagerICU loc{LocaleConfig{"en", "US", ignorePunctuation}};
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
            << s << " " << prefix;
      }
    }
  }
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
  // The prefix length counts codepoints, not bytes ("ü" has two bytes).
  expectPrefix(
      "\xc3\xbc"
      "ber",
      2, 2,
      "\xc3\xbc"
      "b");
}

// _____________________________________________________________________________
// Test that `getCaseVariantsOfPrefix` returns all case variants of a string,
// extends only those for which the callback returns true, and falls back to a
// shorter prefix if too many would have to be extended.
TEST(LocaleManagerTest, getCaseVariantsOfPrefix) {
  using ::testing::UnorderedElementsAre;
  auto always = [](std::string_view) { return true; };
  auto testForAllLocaleManagers = [&always](const auto& variants) {
    EXPECT_THAT(variants("ab", always),
                UnorderedElementsAre("ab", "aB", "Ab", "AB"));
    EXPECT_THAT(variants("a-1", always), UnorderedElementsAre("a-1", "A-1"));
    EXPECT_THAT(variants("", always), UnorderedElementsAre(""));
    // The Kelvin sign U+212A is a case variant of "k", and the long s U+017F
    // one of "s".
    EXPECT_THAT(variants("K", always),
                UnorderedElementsAre("k", "K", "\xe2\x84\xaa"));
    EXPECT_THAT(variants("s", always),
                UnorderedElementsAre("s", "S", "\xc5\xbf"));
    // A case variant that cannot be extended is part of the result as it is.
    auto onlyLowerCaseA = [](std::string_view s) { return s == "a"; };
    EXPECT_THAT(variants("abc", onlyLowerCaseA),
                UnorderedElementsAre("A", "ab", "aB"));
    // The last code point is added without asking the callback.
    auto never = [](std::string_view) { return false; };
    EXPECT_THAT(variants("a", never), UnorderedElementsAre("a", "A"));
    EXPECT_THAT(variants("ab", never), UnorderedElementsAre("a", "A"));
  };
  testForAllLocaleManagers([](std::string_view s, const auto& canBeExtended) {
    return LocaleManagerICU::getCaseVariantsOfPrefix(s, canBeExtended);
  });
  testForAllLocaleManagers([](std::string_view s, const auto& canBeExtended) {
    return LocaleManagerNoICU::getCaseVariantsOfPrefix(s, canBeExtended);
  });

  // With at most four case variants to extend, the third letter is not added.
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("abc", always, 4),
              UnorderedElementsAre("ab", "aB", "Ab", "AB"));
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("abc", always, 1),
              UnorderedElementsAre(""));
  // With ICU, also the case variants of other code points are known.
  EXPECT_THAT(
      LocaleManagerICU::getCaseVariantsOfPrefix("\xc3\xa4x", always),
      UnorderedElementsAre("\xc3\xa4x", "\xc3\xa4X", "\xc3\x84x", "\xc3\x84X"));
  EXPECT_THAT(LocaleManagerNoICU::getCaseVariantsOfPrefix("x\xc3\xa4x", always),
              UnorderedElementsAre("x", "X"));
  // Only single code points are case variants: "\xc3\x9f" (sharp s) has the
  // capital sharp s U+1E9E, but not "ss", the Greek sigma has two more forms,
  // and U+0130 (capital I with dot) has no other form.
  //
  // NOTE: Newer versions of Unicode know further case variants of the sharp s,
  // so only expect these two to be among the result.
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("\xc3\x9f", always),
              ::testing::IsSupersetOf({"\xc3\x9f", "\xe1\xba\x9e"}));
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("\xcf\x83", always),
              UnorderedElementsAre("\xcf\x83", "\xce\xa3", "\xcf\x82"));
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("\xc4\xb0", always),
              UnorderedElementsAre("\xc4\xb0"));
  // A case variant with another number of bytes can be extended like the
  // others.
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("kx", always),
              UnorderedElementsAre("kx", "kX", "Kx", "KX", "\xe2\x84\xaax",
                                   "\xe2\x84\xaaX"));
  // An invalid code point ends the prefix.
  EXPECT_THAT(LocaleManagerICU::getCaseVariantsOfPrefix("a\xffz", always),
              UnorderedElementsAre("a", "A"));
}

// _____________________________________________________________________________
// Test that `getLongestPrefixWithCaseInvariantSortKey` ends before the first
// code point that has a case variant with a different `PRIMARY` weight.
TEST(LocaleManagerTest, getLongestPrefixWithCaseInvariantSortKey) {
  auto prefix = [](const auto& loc, std::string_view s) {
    return std::string{loc.getLongestPrefixWithCaseInvariantSortKey(s)};
  };
  LocaleManagerICU en(LocaleConfig{"en", "US", false});
  EXPECT_EQ(prefix(en, "abc"), "abc");
  EXPECT_EQ(prefix(en, "Hamburg-1 \xc3\x84rger"), "Hamburg-1 \xc3\x84rger");
  // "k" and "K" have the Kelvin sign U+212A as another case variant.
  EXPECT_EQ(prefix(en, "kK"), "kK");
  // U+0345 (combining Greek ypogegrammeni) is a case variant of "\xce\xb9"
  // (iota), but has a different weight.
  EXPECT_EQ(prefix(en, "x\xce\xb9y"), "x");
  EXPECT_EQ(prefix(en, ""), "");
  // "\xc3\x9f" (sharp s) has the string "ss" as a case variant, which a regex
  // does not match and which is hence ignored.
  EXPECT_EQ(prefix(en,
                   "a\xc3\x9f"
                   "b"),
            "a\xc3\x9f"
            "b");
  // The prefix ends before a byte that is not valid UTF-8.
  EXPECT_EQ(prefix(en,
                   "ab\xff"
                   "c"),
            "ab");

  // In Turkish, "I" is the upper case of the dotless "\xc4\xb1", not of "i".
  LocaleManagerICU tr(LocaleConfig{"tr", "TR", false});
  EXPECT_EQ(prefix(tr, "abc"), "abc");
  EXPECT_EQ(prefix(tr, "xiy"), "x");
  EXPECT_EQ(prefix(tr, "xIy"), "x");

  // Without ICU, the sort keys are bytes, so only ASCII bytes other than
  // letters are kept.
  LocaleManagerNoICU noIcu;
  EXPECT_EQ(prefix(noIcu, "12-ab"), "12-");
  EXPECT_EQ(prefix(noIcu, "1\xc3\xa4"), "1");
  EXPECT_EQ(prefix(noIcu, "Ab"), "");
}

TEST(LocaleManager, NoICU) {
  using L = LocaleManagerNoICU::Level;
  LocaleManagerNoICU loc;

  // This class always uses the codepoint order.
  EXPECT_TRUE(loc.usesCodepointOrder());
  static_assert(LocaleManagerNoICU::usesCodepointOrder());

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

// Test that `upperBoundOfExtensionsOrNullopt` increments the last byte that is
// not `0xFF`, and returns `std::nullopt` if there is no such byte.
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
