// Copyright 2019, University of Freiburg, Chair of Algorithms and Data
// Structures.
// Author: Johannes Kalmbach (johannes.kalmbach@gmail.com)

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <tuple>

#include "./util/GTestHelpers.h"
#include "backports/StartsWithAndEndsWith.h"
#include "global/Constants.h"
#include "index/vocabulary/StringSortComparator.h"
#include "rdfTypes/GeoCellGrid.h"
#include "util/Exception.h"
using namespace std::literals;
using ad_utility::source_location;

// ______________________________________________________________________________________________
TEST(StringSortComparatorTest, TripleComponentComparatorQuarternary) {
  TripleComponentComparator comp(LocaleConfig{"en", "US", false});

  // strange casings must not affect order
  ASSERT_TRUE(comp("\"ALPHA\"", "\"beta\""));
  ASSERT_TRUE(comp("\"alpha\"", "\"BETA\""));
  ASSERT_TRUE(comp("\"AlPha\"", "\"bEtA\""));
  ASSERT_TRUE(comp("\"AlP\"", "\"alPha\""));
  ASSERT_TRUE(comp("\"alP\"", "\"ALPha\""));

  // inverse tests for completeness
  ASSERT_FALSE(comp("\"beta\"", "\"ALPHA\""));
  ASSERT_FALSE(comp("\"BETA\"", "\"alpha\""));
  ASSERT_FALSE(comp("\"bEtA\"", "\"AlPha\""));
  ASSERT_FALSE(comp("\"alPha\"", "\"AlP\""));
  ASSERT_FALSE(comp("\"ALPha\"", "\"alP\""));

  // only if lowercased version is exactly the same we want to sort by the
  // casing (lowercase comes first in the default en_US.utf8-locale
  ASSERT_TRUE(comp("\"alpha\"", "\"ALPHA\""));
  ASSERT_FALSE(comp("\"ALPHA\"", "\"alpha\""));

  ASSERT_TRUE(comp("\"Hannibal\"@en", "\"Hannibal Hamlin\"@en"));

  // language tags are ignored on the default quarternary level
  ASSERT_FALSE(comp("\"Hannibal\"@af", "\"Hannibal\"@en"));
  ASSERT_FALSE(comp("\"Hannibal\"@en", "\"Hannibal\"@af"));

  ASSERT_TRUE(comp("\"Hannibal\"@en", "\"HanNibal\"@en"));

  // something is not smaller than itself
  ASSERT_FALSE(comp("\"beta\"", "\"beta\""));

  // Testing that latin and Hindi numbers mean exactly the same up to the
  // Quarternary level
  using L = TripleComponentComparator::Level;
  ASSERT_FALSE(
      comp("\"151\"", "\"१५१\"", L::QUARTERNARY));  // that is 151 in Hindi
  ASSERT_FALSE(comp("\"१५१\"", "\"151\"", L::QUARTERNARY));
  ASSERT_TRUE(comp("\"151\"", "\"१५१\"", L::IDENTICAL));
  ASSERT_FALSE(comp("\"१५१\"", "\"151\"", L::IDENTICAL));

  ASSERT_TRUE(comp("\"151\"@en", "\"१५१\"", L::IDENTICAL));
  ASSERT_FALSE(comp("\"१५१\"", "\"151\"@en", L::QUARTERNARY));
  ASSERT_FALSE(comp("\"151\"@en", "\"१५१\"", L::QUARTERNARY));
}

TEST(StringSortComparatorTest, TripleComponentComparatorTotal) {
  TripleComponentComparator comparator(LocaleConfig{"en", "US", false});
  auto comp = [&comparator](const auto& a, const auto& b) {
    return comparator(a, b, TripleComponentComparator::Level::TOTAL);
  };
  // Test that the comparison between `a` and  `b` always yields the same
  // result, no matter if it is done on the level of strings or on `SortKey`s.
  auto assertConsistent = [&comparator, &comp](
                              const auto& a, const auto& b,
                              source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto tr = generateLocationTrace(l);
    bool ab = comp(a, b);
    bool ba = comp(b, a);
    auto aSplit = comparator.extractAndTransformComparable(
        a, TripleComponentComparator::Level::TOTAL);
    auto bSplit = comparator.extractAndTransformComparable(
        b, TripleComponentComparator::Level::TOTAL);
    EXPECT_EQ(ab, comp(aSplit, bSplit));
    EXPECT_EQ(ab, comp(a, bSplit));
    EXPECT_EQ(ab, comp(aSplit, b));

    EXPECT_EQ(ba, comp(bSplit, aSplit));
    EXPECT_EQ(ba, comp(b, aSplit));
    EXPECT_EQ(ba, comp(bSplit, a));
  };

  auto assertTrue = [&comp, &assertConsistent](
                        const auto& a, const auto& b,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto tr = generateLocationTrace(l);
    ASSERT_TRUE(comp(a, b));
    assertConsistent(a, b);
  };
  auto assertFalse = [&comp, &assertConsistent](
                         const auto& a, const auto& b,
                         source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto tr = generateLocationTrace(l);
    ASSERT_FALSE(comp(a, b));
    assertConsistent(a, b);
  };

  // strange casings must not affect order
  assertTrue("\"ALPHA\"", "\"beta\"");
  assertTrue("\"alpha\"", "\"BETA\"");
  assertTrue("\"AlPha\"", "\"bEtA\"");
  assertTrue("\"AlP\"", "\"alPha\"");
  assertTrue("\"alP\"", "\"ALPha\"");

  // inverse tests for completeness
  assertFalse("\"beta\"", "\"ALPHA\"");
  assertFalse("\"BETA\"", "\"alpha\"");
  assertFalse("\"bEtA\"", "\"AlPha\"");
  assertFalse("\"alPha\"", "\"AlP\"");
  assertFalse("\"ALPha\"", "\"alP\"");

  // only if lowercased version is exactly the same we want to sort by the
  // casing (lowercase comes first in the default en_US.utf8-locale
  assertTrue("\"alpha\"", "\"ALPHA\"");
  assertFalse("\"ALPHA\"", "\"alpha\"");

  assertTrue("\"Hannibal\"@en", "\"Hannibal Hamlin\"@en");

  // language tags matter on the TOTAL level
  assertTrue("\"Hannibal\"@af", "\"Hannibal\"@en");
  assertFalse("\"Hannibal\"@en", "\"Hannibal\"@af");

  assertTrue("\"Hannibal\"@en", "\"HanNibal\"@en");

  // something is not smaller than itself
  assertFalse("\"beta\"", "\"beta\"");

  // Testing that latin and Hindi numbers mean exactly the same up to the
  // Quarternary level
  assertTrue("\"151\"", "\"१५१\"");
  assertFalse("\"१५१\"", "\"151\"");

  assertTrue("\"151\"@en", "\"१५१\"");
  assertFalse("\"१५१\"", "\"151\"@en");
}

// Test that with a geo cell grid, WKT literals sort after all other words
// and by their grid cell, and that the variants with precomputed geo sort
// keys and the purely lexicographic variants behave as documented.
TEST(StringSortComparatorTest, GeoCellGridOrder) {
  TripleComponentComparator comp(LocaleConfig{"en", "US", false});
  auto wkt = [](std::string_view content) {
    return absl::StrCat("\"", content, GEO_LITERAL_SUFFIX);
  };
  // With a grid of level 2 (4 x 4 cells), the first literal is in cell 3, the
  // next two in cell 12, and the last one, which cannot be parsed, gets the
  // sentinel cell.
  std::string w3 = wkt("LINESTRING(170 -80, 171 -81)");
  std::string w12 = wkt("LINESTRING(-170 80, -171 81)");
  std::string w12b = wkt("LINESTRING(-170 80, -172 82)");
  std::string bad = wkt("NOTAGEOMETRY");
  std::string lit = "\"zzz\"";
  std::string iri = "<zzz>";

  // Without a grid, all keys are 0 and the order is lexicographic, where
  // `w12` comes before `w3`.
  EXPECT_EQ(comp.geoSortKey(w3), 0u);
  EXPECT_TRUE(comp(w12, w3));
  EXPECT_TRUE(comp(w3, lit));
  EXPECT_TRUE(comp(w3, iri));

  ad_utility::GeoCellGrid grid{2};
  comp.setGeoCellGrid(grid);
  ASSERT_TRUE(comp.getGeoCellGrid().has_value());
  EXPECT_EQ(comp.getGeoCellGrid().value(), grid);
  EXPECT_EQ(comp.geoSortKey(lit), 0u);
  EXPECT_EQ(comp.geoSortKey(iri), 0u);
  EXPECT_EQ(comp.geoSortKey(w3), 4u);
  EXPECT_EQ(comp.geoSortKey(w12), 13u);
  EXPECT_EQ(comp.geoSortKey(bad), 1 + grid.sentinelCell());

  // WKT literals come after all other words, by cell first, and within a
  // cell lexicographically. Words that are not WKT literals keep their order.
  EXPECT_TRUE(comp(lit, w3));
  EXPECT_TRUE(comp(iri, w3));
  EXPECT_FALSE(comp(w3, lit));
  EXPECT_EQ(comp(lit, iri), comp.compareWithoutGeoCellGrid(lit, iri) < 0);
  EXPECT_TRUE(comp(w3, w12));
  EXPECT_FALSE(comp(w12, w3));
  EXPECT_TRUE(comp(w12, w12b));
  EXPECT_TRUE(comp(w12b, bad));
  EXPECT_TRUE(comp.isLessInTotalWithExternalFlag(w3, false, w12, false));
  EXPECT_FALSE(comp.isLessInTotalWithExternalFlag(w12, false, w3, false));

  // The comparison as if no grid were set ignores the grid.
  EXPECT_LT(comp.compareWithoutGeoCellGrid(w12, w3), 0);
  EXPECT_TRUE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(w12, false, 0,
                                                               w3, false, 0));

  // The variant with precomputed keys orders by the given keys first, and
  // among equal keys lexicographically with the external flag as tiebreaker.
  EXPECT_TRUE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(w3, false, 4,
                                                               w12, false, 13));
  EXPECT_FALSE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(w12, false, 13,
                                                                w3, false, 4));
  EXPECT_TRUE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(
      w12, false, 13, w12b, false, 13));
  EXPECT_TRUE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(w12, true, 13,
                                                               w12, false, 13));
  EXPECT_FALSE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(w12, false, 13,
                                                                w12, true, 13));
  EXPECT_FALSE(comp.isLessInTotalWithExternalFlagAndGeoSortKeys(
      w12, false, 13, w12, false, 13));

  // Removing the grid restores the lexicographic order.
  comp.setGeoCellGrid(std::nullopt);
  EXPECT_TRUE(comp(w12, w3));
}

TEST(StringSortComparatorTest, IsLessInTotalWithExternalFlag) {
  TripleComponentComparator comp(LocaleConfig{"en", "US", false});

  // When the strings differ on the TOTAL level, the external flags must not
  // influence the result.
  for (bool aExt : {false, true}) {
    for (bool bExt : {false, true}) {
      EXPECT_TRUE(comp.isLessInTotalWithExternalFlag("\"alpha\"", aExt,
                                                     "\"beta\"", bExt));
      EXPECT_FALSE(comp.isLessInTotalWithExternalFlag("\"beta\"", aExt,
                                                      "\"alpha\"", bExt));
      // Language tags are a tiebreaker on the TOTAL level.
      EXPECT_TRUE(comp.isLessInTotalWithExternalFlag("\"Hannibal\"@af", aExt,
                                                     "\"Hannibal\"@en", bExt));
      EXPECT_FALSE(comp.isLessInTotalWithExternalFlag("\"Hannibal\"@en", aExt,
                                                      "\"Hannibal\"@af", bExt));
    }
  }

  // When the strings are equal on the TOTAL level, the external flag breaks
  // the tie: `external == true` comes before `external == false`.
  EXPECT_TRUE(
      comp.isLessInTotalWithExternalFlag("\"beta\"", true, "\"beta\"", false));
  EXPECT_FALSE(
      comp.isLessInTotalWithExternalFlag("\"beta\"", false, "\"beta\"", true));
  // Equal strings with equal flags are never less than each other
  // (irreflexive).
  EXPECT_FALSE(
      comp.isLessInTotalWithExternalFlag("\"beta\"", true, "\"beta\"", true));
  EXPECT_FALSE(
      comp.isLessInTotalWithExternalFlag("\"beta\"", false, "\"beta\"", false));

  // Use the function to sort a sequence of (string, isExternal) entries and
  // verify that equal entries with `isExternal == true` come first.
  using Entry = std::pair<std::string, bool>;
  std::vector<Entry> entries{
      {"\"beta\"", false}, {"\"alpha\"", false}, {"\"beta\"", true},
      {"\"alpha\"", true}, {"\"beta\"", false},
  };
  ql::ranges::sort(entries, [&comp](const Entry& a, const Entry& b) {
    return comp.isLessInTotalWithExternalFlag(a.first, a.second, b.first,
                                              b.second);
  });
  EXPECT_THAT(entries, ::testing::ElementsAre(
                           Entry{"\"alpha\"", true}, Entry{"\"alpha\"", false},
                           Entry{"\"beta\"", true}, Entry{"\"beta\"", false},
                           Entry{"\"beta\"", false}));
}

// ______________________________________________________________________________________________
TEST(StringSortComparatorTest, SimpleStringComparator) {
  SimpleStringComparator comp(LocaleConfig{"en", "US", true});

  // strange casings must not affect order
  ASSERT_TRUE(comp("ALPHA", "beta"));
  ASSERT_TRUE(comp("alpha", "BETA"));
  ASSERT_TRUE(comp("AlPha", "bEtA"));
  ASSERT_TRUE(comp("AlP", "alPha"));
  ASSERT_TRUE(comp("alP", "ALPha"));

  // inverse tests for completeness
  ASSERT_FALSE(comp("beta", "ALPHA"));
  ASSERT_FALSE(comp("BETA", "alpha"));
  ASSERT_FALSE(comp("bEtA", "AlPha"));
  ASSERT_FALSE(comp("alPha", "AlP"));
  ASSERT_FALSE(comp("ALPha", "alP"));

  // only if lowercased version is exactly the same we want to sort by the
  // casing (lowercase comes first in the default en_US.utf8-locale
  ASSERT_TRUE(comp("alpha", "ALPHA"));
  ASSERT_FALSE(comp("ALPHA", "alpha"));

  // something is not smaller than itself
  ASSERT_FALSE(comp("beta", "beta"));

  ASSERT_TRUE(comp("\"@u2", "@u2"));
  ASSERT_FALSE(comp("@u2", "\"@u2"));
}

// Test that the upper bound of a prefix range is larger than every string that
// starts with the prefix, also if the sort key of the prefix ends with the byte
// `0xFF`, as for the Ethiopic syllable "ቻ".
TEST(StringSortComparatorTest, transformToFirstPossibleBiggerValueOrNullopt) {
  using L = TripleComponentComparator::Level;
  for (bool ignorePunctuation : {false, true}) {
    TripleComponentComparator comp(LocaleConfig{"en", "US", ignorePunctuation});
    ASSERT_EQ(comp.getLocaleManager().getSortKey("ቻ", L::PRIMARY).get().back(),
              0xFF);
    auto upperBound =
        comp.transformToFirstPossibleBiggerValueOrNullopt("\"ቻ", L::PRIMARY);
    ASSERT_TRUE(upperBound.has_value());
    EXPECT_TRUE(comp("\"ቻ\"", upperBound.value(), L::PRIMARY));
    EXPECT_TRUE(comp("\"ቻይና\"", upperBound.value(), L::PRIMARY));
    EXPECT_TRUE(comp("\"ቻድ\"@am", upperBound.value(), L::PRIMARY));
    EXPECT_FALSE(comp("\"ቼ\"", upperBound.value(), L::PRIMARY));

    SimpleStringComparator simpleComp(
        LocaleConfig{"en", "US", ignorePunctuation});
    auto simpleUpperBound =
        simpleComp.transformToFirstPossibleBiggerValueOrNullopt("ቻ",
                                                                L::PRIMARY);
    ASSERT_TRUE(simpleUpperBound.has_value());
    EXPECT_TRUE(simpleComp("ቻይና", simpleUpperBound.value(), L::PRIMARY));
    EXPECT_FALSE(simpleComp("ቼ", simpleUpperBound.value(), L::PRIMARY));
  }

  // If punctuation is ignored, the sort key of "-" is empty. Then the upper
  // bound is the first string of the next datatype, or there is none.
  TripleComponentComparator comp(LocaleConfig{"en", "US", true});
  auto upperBound =
      comp.transformToFirstPossibleBiggerValueOrNullopt("\"-", L::PRIMARY);
  ASSERT_TRUE(upperBound.has_value());
  EXPECT_TRUE(comp("\"zzz\"", upperBound.value(), L::PRIMARY));
  EXPECT_FALSE(comp("<a>", upperBound.value(), L::PRIMARY));
  SimpleStringComparator simpleComp(LocaleConfig{"en", "US", true});
  EXPECT_FALSE(
      simpleComp.transformToFirstPossibleBiggerValueOrNullopt("-", L::PRIMARY)
          .has_value());
}

// The following tests exercise the ICU-free (bytewise) comparators. They are
// always compiled and run, regardless of whether QLever is built with ICU, so
// that the ICU-free code paths are covered.

// ______________________________________________________________________________
TEST(StringSortComparatorNoICU, SimpleStringComparator) {
  SimpleStringComparatorNoICU comp(LocaleConfig{"en", "US", true});

  // Bytewise ordering: uppercase letters come before lowercase ones.
  EXPECT_TRUE(comp("ALPHA", "alpha"));
  EXPECT_FALSE(comp("alpha", "ALPHA"));
  EXPECT_TRUE(comp("alpha", "beta"));
  EXPECT_FALSE(comp("beta", "alpha"));

  // Something is not smaller than itself.
  EXPECT_FALSE(comp("beta", "beta"));

  // Consistency with the `SortKey`-based overload on the PRIMARY level.
  using L = SimpleStringComparatorNoICU::Level;
  auto sortKeyBeta = comp.getLocaleManager().getSortKey("beta", L::PRIMARY);
  EXPECT_TRUE(comp("alpha", sortKeyBeta, L::PRIMARY));
  EXPECT_FALSE(comp("gamma", sortKeyBeta, L::PRIMARY));
}

// ______________________________________________________________________________
TEST(StringSortComparatorNoICU, TripleComponentComparator) {
  TripleComponentComparatorNoICU comp(LocaleConfig{"en", "US", false});
  using L = TripleComponentComparatorNoICU::Level;

  // The inner value is compared bytewise, so casing DOES affect the order
  // (in contrast to the ICU-based comparator).
  EXPECT_TRUE(comp("\"ALPHA\"", "\"beta\""));   // 'A' (65) < 'b' (98)
  EXPECT_TRUE(comp("\"ALPHA\"", "\"alpha\""));  // 'A' (65) < 'a' (97)
  EXPECT_FALSE(comp("\"alpha\"", "\"ALPHA\""));
  EXPECT_TRUE(comp("\"alpha\"", "\"beta\""));

  // Something is not smaller than itself.
  EXPECT_FALSE(comp("\"beta\"", "\"beta\""));

  // The datatype (first character) is compared first.
  EXPECT_TRUE(comp("\"zzz\"", "<aaa>"));  // '"' (34) < '<' (60)

  // On the TOTAL level the language tag is a tiebreaker.
  EXPECT_TRUE(comp("\"Hannibal\"@af", "\"Hannibal\"@en", L::TOTAL));
  EXPECT_FALSE(comp("\"Hannibal\"@en", "\"Hannibal\"@af", L::TOTAL));

  // `isLessInTotalWithExternalFlag` breaks ties on equal values by the flag.
  EXPECT_TRUE(
      comp.isLessInTotalWithExternalFlag("\"beta\"", true, "\"beta\"", false));
  EXPECT_FALSE(
      comp.isLessInTotalWithExternalFlag("\"beta\"", false, "\"beta\"", true));
}

// Test that IRIs are compared without their closing `>` by default, so that an
// IRI comes before the IRIs that it is a prefix of (as SPARQL requires), and
// that the full IRIs are compared with `legacyVocabularyOrder_` (the order of
// indexes built before).
TEST(StringSortComparatorTest, IriOrderWithoutClosingBracket) {
  // Expect that `comp` sorts the words strictly in the order of `expected`.
  auto expectOrder = [](const auto& comp, std::vector<std::string> expected,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    using L = LocaleManagerBase::Level;
    for (auto level : {L::PRIMARY, L::IDENTICAL, L::TOTAL}) {
      for (size_t i = 0; i + 1 < expected.size(); ++i) {
        EXPECT_TRUE(comp(expected[i], expected[i + 1], level))
            << expected[i] << " " << expected[i + 1];
        EXPECT_FALSE(comp(expected[i + 1], expected[i], level))
            << expected[i + 1] << " " << expected[i];
      }
    }
  };
  std::vector<std::string> numbers{"<x/1>", "<x/10>", "<x/100>"};
  // NOTE: `-` comes before `/` in both the codepoint order and the ICU
  // collation.
  std::vector<std::string> punctuation{"<x/a>", "<x/a-b>", "<x/a/b>", "<x/ab>"};

  auto test = [&](const auto& comp, const auto& legacyComp,
                  std::vector<std::string> legacyNumbers,
                  std::vector<std::string> legacyPunctuation) {
    EXPECT_FALSE(comp.usesLegacyVocabularyOrder());
    EXPECT_TRUE(legacyComp.usesLegacyVocabularyOrder());
    expectOrder(comp, numbers);
    expectOrder(comp, punctuation);
    expectOrder(legacyComp, legacyNumbers);
    expectOrder(legacyComp, legacyPunctuation);
    // Only the closing `>` of IRIs is ignored, IRIs still come after literals.
    expectOrder(comp, {"\"x/1\"", "<x/1>"});
  };

  // Codepoint order: `>` (0x3E) comes after the digits, `-`, and `/`.
  using NoIcu = TripleComponentComparatorNoICU;
  test(NoIcu(LocaleConfig{"en", "US", false, false, false}),
       NoIcu(LocaleConfig{"en", "US", false, true, true}),
       {"<x/100>", "<x/10>", "<x/1>"},
       {"<x/a-b>", "<x/a/b>", "<x/a>", "<x/ab>"});

#ifndef QLEVER_NO_UNICODE
  // ICU collation (the default): `>` is a symbol, which comes after
  // punctuation, but before digits and letters.
  using Icu = TripleComponentComparatorImpl<LocaleManagerICU>;
  test(Icu(LocaleConfig{"en", "US", false, false, false}),
       Icu(LocaleConfig{"en", "US", false, false, true}), numbers,
       {"<x/a-b>", "<x/a/b>", "<x/a>", "<x/ab>"});
  // The codepoint order of a binary with ICU is the same as without ICU.
  test(Icu(LocaleConfig{"en", "US", false, true, false}),
       Icu(LocaleConfig{"en", "US", false, true, true}),
       {"<x/100>", "<x/10>", "<x/1>"},
       {"<x/a-b>", "<x/a/b>", "<x/a>", "<x/ab>"});
#endif  // QLEVER_NO_UNICODE
}

// Test that the range of an IRI prefix contains exactly the IRIs whose string
// (as returned by `STR`) starts with the prefix. In particular, a prefix that
// ends with `>` matches no IRI (with the legacy order, it matches the IRI that
// it equals).
TEST(StringSortComparatorTest, IriPrefixKeepsTrailingBracket) {
  using L = LocaleManagerBase::Level;
  auto test = [](const auto& comp, const auto& legacyComp) {
    // Return true iff `word` is in the range of `prefix` according to `c`.
    auto inRange = [](const auto& c, std::string_view word,
                      std::string_view prefix) {
      auto lower = c.getSortKeyOfPrefix(prefix, L::PRIMARY);
      auto upper =
          c.transformToFirstPossibleBiggerValueOrNullopt(prefix, L::PRIMARY)
              .value();
      return !c(word, lower, L::PRIMARY) && c(word, upper, L::PRIMARY);
    };
    for (std::string_view word : {"<x/a>", "<x/a/b>", "<x/ab>"}) {
      EXPECT_FALSE(inRange(comp, word, "<x/a>")) << word;
      EXPECT_TRUE(inRange(comp, word, "<x/a")) << word;
    }
    EXPECT_FALSE(inRange(comp, "<x/b>", "<x/a"));

    EXPECT_TRUE(inRange(legacyComp, "<x/a>", "<x/a>"));
    EXPECT_FALSE(inRange(legacyComp, "<x/a/b>", "<x/a>"));
    EXPECT_FALSE(inRange(legacyComp, "<x/ab>", "<x/a>"));
  };
  using NoIcu = TripleComponentComparatorNoICU;
  test(NoIcu(LocaleConfig{"en", "US", false, false, false}),
       NoIcu(LocaleConfig{"en", "US", false, true, true}));
#ifndef QLEVER_NO_UNICODE
  using Icu = TripleComponentComparatorImpl<LocaleManagerICU>;
  test(Icu(LocaleConfig{"en", "US", false, false, false}),
       Icu(LocaleConfig{"en", "US", false, false, true}));
#endif  // QLEVER_NO_UNICODE
}

// Test that a word that starts with `<` but has no closing `>` is compared as
// is, and that it comes before the IRI with the closing `>` on the TOTAL level.
TEST(StringSortComparatorTest, IriWithoutClosingBracket) {
  using L = LocaleManagerBase::Level;
  auto test = [](const auto& comp) {
    EXPECT_FALSE(comp("<x/a", "<x/a>", L::PRIMARY));
    EXPECT_FALSE(comp("<x/a>", "<x/a", L::PRIMARY));
    EXPECT_TRUE(comp("<x/a", "<x/a>", L::TOTAL));
    EXPECT_FALSE(comp("<x/a>", "<x/a", L::TOTAL));
    EXPECT_TRUE(comp("<x/a", "<x/ab>", L::PRIMARY));

    // The same holds when the word without the closing `>` is transformed
    // first (as for the words that are searched in the vocabulary).
    auto transformed = comp.extractAndTransformComparable("<x/a", L::TOTAL);
    EXPECT_TRUE(comp(transformed, "<x/a>", L::TOTAL));
    EXPECT_FALSE(comp("<x/a>", transformed, L::TOTAL));
  };
  test(TripleComponentComparatorNoICU(
      LocaleConfig{"en", "US", false, false, false}));
#ifndef QLEVER_NO_UNICODE
  test(TripleComponentComparatorImpl<LocaleManagerICU>(
      LocaleConfig{"en", "US", false, false, false}));
#endif  // QLEVER_NO_UNICODE
}

// Test that the range of a literal prefix contains exactly the literals whose
// content starts with the prefix, also when the prefix or the literals contain
// quotation marks and backslashes (the content of a literal is stored
// unescaped). With the legacy order, such prefixes and literals are cut at the
// first quotation mark that is not preceded by a backslash.
TEST(StringSortComparatorTest, LiteralPrefixWithQuotesAndBackslashes) {
  using L = LocaleManagerBase::Level;
  // Return true iff `word` is in the range of `prefix` according to `c`.
  auto inRange = [](const auto& c, std::string_view word,
                    std::string_view prefix) {
    auto lower = c.getSortKeyOfPrefix(prefix, L::PRIMARY);
    auto upper =
        c.transformToFirstPossibleBiggerValueOrNullopt(prefix, L::PRIMARY)
            .value();
    return !c(word, lower, L::PRIMARY) && c(word, upper, L::PRIMARY);
  };
  // Literals with the contents `x"y`, `x"z`, `x\`, and `x\"y\`.
  std::string quoteY = R"("x"y"@en)";
  std::string quoteZ = R"("x"z")";
  std::string backslash = R"("x\")";
  std::string backslashQuote = R"("x\"y\"@en)";

  auto test = [&](const auto& comp, const auto& legacyComp) {
    // A prefix with a quotation mark is not cut at the quotation mark.
    EXPECT_TRUE(inRange(comp, quoteY, R"("x"y)"));
    EXPECT_FALSE(inRange(comp, quoteZ, R"("x"y)"));
    EXPECT_TRUE(inRange(legacyComp, quoteZ, R"("x"y)"));

    // The content of a literal ends at its last quotation mark, also after a
    // backslash.
    EXPECT_TRUE(inRange(comp, backslash, R"("x\)"));
    EXPECT_FALSE(inRange(comp, backslash, R"("x\")"));
    EXPECT_TRUE(inRange(comp, backslashQuote, R"("x\"y)"));
    EXPECT_TRUE(comp(backslash, backslashQuote, L::PRIMARY));
    EXPECT_TRUE(inRange(legacyComp, backslash, R"("x\")"));
  };
  using NoIcu = TripleComponentComparatorNoICU;
  test(NoIcu(LocaleConfig{"en", "US", false, false, false}),
       NoIcu(LocaleConfig{"en", "US", false, true, true}));
#ifndef QLEVER_NO_UNICODE
  using Icu = TripleComponentComparatorImpl<LocaleManagerICU>;
  test(Icu(LocaleConfig{"en", "US", false, true, false}),
       Icu(LocaleConfig{"en", "US", false, true, true}));
#endif  // QLEVER_NO_UNICODE
}

// Test that literals with a datatype come after all other literals and before
// all IRIs, and that the ranges of the prefixes `"ab` and `#ab` contain exactly
// the literals without and with a datatype whose content starts with `ab`.
// With the legacy order, all literals are sorted by their content.
TEST(StringSortComparatorTest, LiteralsWithDatatypeFormTheirOwnBlock) {
  using L = LocaleManagerBase::Level;
  // Return true iff `word` is in the range of `prefix` according to `c`.
  auto inRange = [](const auto& c, std::string_view word,
                    std::string_view prefix) {
    auto lower = c.getSortKeyOfPrefix(prefix, L::PRIMARY);
    auto upper =
        c.transformToFirstPossibleBiggerValueOrNullopt(prefix, L::PRIMARY)
            .value();
    return !c(word, lower, L::PRIMARY) && c(word, upper, L::PRIMARY);
  };
  std::string plain = R"("abc")";
  std::string withLanguage = R"("abc"@en)";
  std::string withDatatype = R"("abc"^^<http://example.org/type>)";

  auto test = [&](const auto& comp, const auto& legacyComp) {
    // The block of the literals with a datatype is between the other literals
    // and the IRIs.
    for (auto level : {L::PRIMARY, L::TOTAL}) {
      EXPECT_TRUE(comp(R"("b")", R"("a"^^<t>)", level));
      EXPECT_TRUE(comp(R"("b"@en)", R"("a"^^<t>)", level));
      EXPECT_TRUE(comp(R"("b"^^<t>)", "<a>", level));
      EXPECT_TRUE(comp(R"("a"^^<t>)", R"("b"^^<t>)", level));
      EXPECT_TRUE(legacyComp(R"("a"^^<t>)", R"("b")", level));
    }

    // Each of the two prefixes addresses exactly one of the two blocks.
    EXPECT_TRUE(inRange(comp, plain, R"("ab)"));
    EXPECT_TRUE(inRange(comp, withLanguage, R"("ab)"));
    EXPECT_FALSE(inRange(comp, withDatatype, R"("ab)"));
    EXPECT_TRUE(inRange(comp, withDatatype, "#ab"));
    EXPECT_FALSE(inRange(comp, plain, "#ab"));
    EXPECT_FALSE(inRange(comp, withDatatype, "#b"));

    // All literals are in the range of the two empty prefixes together, no IRI
    // is.
    EXPECT_TRUE(inRange(comp, plain, "\""));
    EXPECT_FALSE(inRange(comp, withDatatype, "\""));
    EXPECT_TRUE(inRange(comp, withDatatype, "#"));
    EXPECT_FALSE(inRange(comp, "<abc>", "#"));

    // With the legacy order, the range of `"ab` contains all three literals,
    // and the range of `#ab` is empty.
    EXPECT_TRUE(inRange(legacyComp, withDatatype, R"("ab)"));
    EXPECT_TRUE(inRange(legacyComp, withDatatype, "\""));
    EXPECT_FALSE(inRange(legacyComp, withDatatype, "#ab"));
    EXPECT_FALSE(inRange(legacyComp, withDatatype, "#"));
    EXPECT_FALSE(inRange(legacyComp, "<abc>", "#"));
  };
  using NoIcu = TripleComponentComparatorNoICU;
  test(NoIcu(LocaleConfig{"en", "US", false, false, false}),
       NoIcu(LocaleConfig{"en", "US", false, true, true}));
#ifndef QLEVER_NO_UNICODE
  using Icu = TripleComponentComparatorImpl<LocaleManagerICU>;
  test(Icu(LocaleConfig{"en", "US", false, false, false}),
       Icu(LocaleConfig{"en", "US", false, false, true}));
  test(Icu(LocaleConfig{"en", "US", false, true, false}),
       Icu(LocaleConfig{"en", "US", false, true, true}));
#endif  // QLEVER_NO_UNICODE
}

// Test that `getSortKeyOfPrefix` only supports the PRIMARY level.
TEST(StringSortComparatorTest, GetSortKeyOfPrefixRequiresPrimaryLevel) {
  using L = LocaleManagerBase::Level;
  auto test = [](const auto& comp) {
    EXPECT_NO_THROW(std::ignore = comp.getSortKeyOfPrefix("<x/a", L::PRIMARY));
    for (auto level : {L::IDENTICAL, L::TOTAL}) {
      AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(
          std::ignore = comp.getSortKeyOfPrefix("<x/a", level),
          ::testing::HasSubstr("level == Level::PRIMARY"),
          ad_utility::Exception);
    }
  };
  test(SimpleStringComparatorNoICU(
      LocaleConfig{"en", "US", false, false, false}));
  test(TripleComponentComparatorNoICU(
      LocaleConfig{"en", "US", false, false, false}));
}

#ifndef QLEVER_NO_UNICODE
// Test that with `collationForLanguageTags_`, the literals with a language tag
// form a block of their own, in which they are compared according to the
// locale, and that all other words are compared by their codepoints.
TEST(StringSortComparatorTest, CollationForLanguageTags) {
  using L = LocaleManagerBase::Level;
  TripleComponentComparatorImpl<LocaleManagerICU> comp{
      LocaleConfig{"en", "US", false, false, false, true}};
  EXPECT_TRUE(comp.usesCollationForLanguageTags());
  EXPECT_FALSE(comp.usesLegacyVocabularyOrder());

  // The four blocks in their order: literals without a datatype or language
  // tag, literals with a datatype, literals with a language tag, IRIs. Only
  // in the third block, `a` comes before `B`.
  std::vector<std::string> expected{"\"B\"",      "\"a\"",      "\"ab\"",
                                    "\"\u00e4\"", "\"B\"^^<t>", "\"a\"^^<t>",
                                    "\"a\"@en",   "\"B\"@en",   "\"c\"@en",
                                    "<B>",        "<a>",        "<a-b>"};
  for (auto level : {L::PRIMARY, L::IDENTICAL, L::TOTAL}) {
    for (size_t i = 0; i < expected.size(); ++i) {
      for (size_t j = i + 1; j < expected.size(); ++j) {
        EXPECT_TRUE(comp(expected[i], expected[j], level))
            << expected[i] << " " << expected[j];
        EXPECT_FALSE(comp(expected[j], expected[i], level))
            << expected[j] << " " << expected[i];
      }
    }
  }

  // The range of a prefix is exact in all blocks but the third one.
  EXPECT_TRUE(comp.hasExactPrefixRanges('"'));
  EXPECT_TRUE(comp.hasExactPrefixRanges(comp.literalWithDatatypeMarker));
  EXPECT_FALSE(comp.hasExactPrefixRanges(comp.literalWithLanguageTagMarker));
  EXPECT_TRUE(comp.hasExactPrefixRanges('<'));

  // The other two orders have no such block.
  using Icu = TripleComponentComparatorImpl<LocaleManagerICU>;
  EXPECT_FALSE(Icu(LocaleConfig{"en", "US", false, true, false})
                   .usesCollationForLanguageTags());
  EXPECT_TRUE(Icu(LocaleConfig{"en", "US", false, true, false})
                  .hasExactPrefixRanges('"'));
  EXPECT_FALSE(Icu(LocaleConfig{"en", "US", false, false, true})
                   .hasExactPrefixRanges('"'));

  // The order cannot be combined with one of the other two.
  EXPECT_ANY_THROW(Icu(LocaleConfig{"en", "US", false, true, false, true}));
  EXPECT_ANY_THROW(Icu(LocaleConfig{"en", "US", false, false, true, true}));
}
#endif  // QLEVER_NO_UNICODE
