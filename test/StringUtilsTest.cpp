// Copyright 2011, University of Freiburg, Chair of Algorithms and Data
// Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>
#include <unicode/unistr.h>

#include <ranges>
#include <sstream>
#include <string>
#include <utility>

#include "../test/util/GTestHelpers.h"
#include "backports/functional.h"
#include "global/Constants.h"
#include "util/ConstexprUtils.h"
#include "util/Forward.h"
#include "util/Generator.h"
#include "util/StringUtils.h"
#include "util/StringUtilsImpl.h"

using ad_utility::constantTimeEquals;
using ad_utility::constexprStrCat;
using ad_utility::getUTF8Substring;
using ad_utility::strIsLangTag;
using ad_utility::utf8ToLower;
using ad_utility::utf8ToUpper;

// _____________________________________________________________________________
TEST(StringUtils, utf8ToLower) {
  EXPECT_EQ("schindler's list", utf8ToLower("Schindler's List"));
  EXPECT_EQ("#+-_foo__bar++", utf8ToLower("#+-_foo__Bar++"));
  EXPECT_EQ("fôéßaéé", utf8ToLower("FÔÉßaéÉ"));
}

// _____________________________________________________________________________
TEST(StringUtils, utf8ToLowerWithLocale) {
  // With the default (root) locale, ASCII `I` lowercases to `i`.
  EXPECT_EQ("i", utf8ToLower("I"));
  EXPECT_EQ("i", utf8ToLower("I", ""));
  // The Turkish locale instead lowercases `I` to the dotless `ı` (U+0131).
  EXPECT_EQ("ı", utf8ToLower("I", "tr"));
}

// _____________________________________________________________________________
TEST(StringUtils, utf8ToUpper) {
  EXPECT_EQ("SCHINDLER'S LIST", utf8ToUpper("Schindler's List"));
  EXPECT_EQ("#+-_BIMM__BAMM++", utf8ToUpper("#+-_bImM__baMm++"));
  EXPECT_EQ("FÔÉSSAÉÉ", utf8ToUpper("FôéßaÉé"));
}

// _____________________________________________________________________________
TEST(StringUtils, utf8ToUpperWithLocale) {
  // With the default (root) locale, ASCII `i` uppercases to `I`.
  EXPECT_EQ("I", utf8ToUpper("i"));
  EXPECT_EQ("I", utf8ToUpper("i", ""));
  // The Turkish locale instead uppercases `i` to the dotted `İ` (U+0130).
  EXPECT_EQ("İ", utf8ToUpper("i", "tr"));
}

// _____________________________________________________________________________
// Test the ICU-free (`useICU == false`) implementations of `utf8ToLower` and
// `utf8ToUpper`. These only fold ASCII characters; all other bytes (including
// the bytes of multibyte UTF-8 characters) are passed through unchanged.
TEST(StringUtils, utf8ToLowerUpperNoICU) {
  // For pure ASCII the result is identical to the ICU-based version.
  EXPECT_EQ("schindler's list", utf8ToLower<false>("Schindler's List"));
  EXPECT_EQ("#+-_foo__bar++", utf8ToLower<false>("#+-_foo__Bar++"));
  EXPECT_EQ("SCHINDLER'S LIST", utf8ToUpper<false>("Schindler's List"));
  EXPECT_EQ("#+-_BIMM__BAMM++", utf8ToUpper<false>("#+-_bImM__baMm++"));

  // Non-ASCII characters are left untouched (no Unicode-aware case folding);
  // only the ASCII letters are folded.
  EXPECT_EQ("cafÉ", utf8ToLower<false>("CAFÉ"));
  EXPECT_EQ("CAFé", utf8ToUpper<false>("café"));
  EXPECT_EQ("aÔb", utf8ToLower<false>("AÔB"));
  EXPECT_EQ("AÔB", utf8ToUpper<false>("aÔb"));

  // The `localeName` is ignored, as locale-specific case folding requires ICU.
  // Compare the `utf8ToLowerWithLocale` and `utf8ToUpperWithLocale` tests
  // above, where the Turkish locale yields `ı` and `İ` respectively.
  EXPECT_EQ("i", utf8ToLower<false>("I", "tr"));
  EXPECT_EQ("I", utf8ToUpper<false>("i", "tr"));

  // The `useICU == true` instantiation exists and behaves like the default.
  EXPECT_EQ(utf8ToLower<true>("Schindler's List"),
            utf8ToLower("Schindler's List"));
  EXPECT_EQ(utf8ToUpper<true>("Schindler's List"),
            utf8ToUpper("Schindler's List"));
}

// Test that `removeAccentsUtf8` removes exactly the accents.
TEST(StringUtils, removeAccentsUtf8) {
  using ad_utility::removeAccentsUtf8;

  // Pure ASCII is returned unchanged.
  EXPECT_EQ(removeAccentsUtf8("plain ascii"), "plain ascii");

  // Accents are removed from composed and decomposed characters.
  EXPECT_EQ(removeAccentsUtf8("Café"), "Cafe");
  EXPECT_EQ(removeAccentsUtf8("Cafe\xcc\x81"), "Cafe");
  EXPECT_EQ(removeAccentsUtf8("äöüñçÅ"), "aouncA");

  // "ß" and "ø" have no decomposition and are kept.
  EXPECT_EQ(removeAccentsUtf8("ßø"), "ßø");

  // Hangul syllables decompose into jamo (not marks) and are recomposed.
  EXPECT_EQ(removeAccentsUtf8("한"), "한");

  // Without ICU, the input is returned unchanged.
  EXPECT_EQ(removeAccentsUtf8<false>("Café"), "Café");
}

// _____________________________________________________________________________
// `getUTF8Prefix` counts Unicode codepoints, never splits a multi-byte
// character, and is ICU-free.
TEST(StringUtils, getUTF8Prefix) {
  using ad_utility::getUTF8Prefix;
  // Pure ASCII.
  {
    auto [num, prefix] = getUTF8Prefix("Apfelsaft", 3);
    EXPECT_EQ(num, 3u);
    EXPECT_EQ(prefix, "Apf");
  }
  // "Flöhe" where 'ö' occupies two bytes (0xC3 0xB6): codepoints are counted,
  // so the prefix of length 3 is "Flö" (four bytes) and the multi-byte
  // character is never split.
  {
    auto [num, prefix] = getUTF8Prefix("Flöhe", 3);
    EXPECT_EQ(num, 3u);
    EXPECT_EQ(prefix, "Flö");
  }
  // Requesting more codepoints than available returns the whole string.
  {
    auto [num, prefix] = getUTF8Prefix("ab", 100);
    EXPECT_EQ(num, 2u);
    EXPECT_EQ(prefix, "ab");
  }
  // Malformed UTF-8 is rejected: a stray continuation byte, a truncated
  // sequence, an overlong encoding, and a surrogate.
  for (std::string_view malformed :
       {"\x80", "\xC3", "\xC0\xAF", "\xED\xA0\x80"}) {
    EXPECT_THROW(getUTF8Prefix(malformed, 1), std::runtime_error);
  }
}

// Test that `decodeUtf8Codepoint` decodes the first codepoint of one, two,
// three and four bytes, and rejects malformed UTF-8 and empty input.
TEST(StringUtils, decodeUtf8Codepoint) {
  using ad_utility::decodeUtf8Codepoint;
  using P = std::pair<uint32_t, size_t>;
  EXPECT_THAT(decodeUtf8Codepoint("ab"), ::testing::Optional(P{'a', 1}));
  EXPECT_THAT(decodeUtf8Codepoint("öx"), ::testing::Optional(P{0xF6, 2}));
  EXPECT_THAT(decodeUtf8Codepoint("€"), ::testing::Optional(P{0x20AC, 3}));
  EXPECT_THAT(decodeUtf8Codepoint("\xF0\x9F\x98\x80"),
              ::testing::Optional(P{0x1F600, 4}));

  // The empty string, a stray continuation byte, a truncated sequence, an
  // overlong encoding, a surrogate, a codepoint beyond U+10FFFF, and an invalid
  // lead byte.
  for (std::string_view malformed :
       {"", "\x80", "\xC3", "\xC0\xAF", "\xED\xA0\x80", "\xF4\x90\x80\x80",
        "\xFF"}) {
    EXPECT_EQ(decodeUtf8Codepoint(malformed), std::nullopt) << malformed;
  }
}

// Test that `removeTrailingIncompleteUtf8Character` cuts off a trailing
// character that is not completely present, and leaves everything else
// unchanged.
TEST(StringUtils, removeTrailingIncompleteUtf8Character) {
  using ad_utility::removeTrailingIncompleteUtf8Character;
  // Strings that already end at a character boundary are unchanged, no matter
  // how many bytes their last character has.
  for (std::string_view complete :
       {"", "abc", "Flöhe", "日本", "\U0001F600", "ab\U0001F600"}) {
    EXPECT_EQ(removeTrailingIncompleteUtf8Character(complete), complete)
        << complete;
  }
  // 'ö' is `0xC3 0xB6`, '日' is `0xE6 0x97 0xA5`, and U+1F600 is
  // `0xF0 0x9F 0x98 0x80`, so all the proper prefixes of those characters are
  // removed.
  EXPECT_EQ(removeTrailingIncompleteUtf8Character("Fl\xC3"), "Fl");
  EXPECT_EQ(removeTrailingIncompleteUtf8Character("\xE6"), "");
  EXPECT_EQ(removeTrailingIncompleteUtf8Character("ab\xE6\x97"), "ab");
  EXPECT_EQ(removeTrailingIncompleteUtf8Character("ab\xF0\x9F\x98"), "ab");
  // A byte that is not a valid lead byte is removed together with the
  // continuation bytes that follow it.
  EXPECT_EQ(removeTrailingIncompleteUtf8Character("ab\xF8\x80"), "ab");
  // A string that consists of continuation bytes only has no lead byte at all,
  // so there is nothing that could be removed.
  EXPECT_EQ(removeTrailingIncompleteUtf8Character("\x80\x80"), "\x80\x80");
}

// _____________________________________________________________________________
// Test the ICU-free `utf8EncodeCodepoint` for one-, two-, three- and four-byte
// codepoints as well as the replacement of out-of-range codepoints.
TEST(StringUtils, utf8EncodeCodepoint) {
  auto encode = [](uint32_t cp) {
    std::string out;
    ad_utility::utf8EncodeCodepoint(cp, out);
    return out;
  };
  EXPECT_EQ(encode(0x41), "A");              // one byte
  EXPECT_EQ(encode(0x00E9), "é");            // two bytes (U+00E9)
  EXPECT_EQ(encode(0x2702), "✂");            // three bytes
  EXPECT_EQ(encode(0x1F605), "\U0001F605");  // four bytes
  // The boundaries between the one-, two-, three- and four-byte encodings.
  EXPECT_EQ(encode(0x7F), "\x7F");
  EXPECT_EQ(encode(0x80), "\xC2\x80");
  EXPECT_EQ(encode(0x7FF), "\xDF\xBF");
  EXPECT_EQ(encode(0x800), "\xE0\xA0\x80");
  EXPECT_EQ(encode(0xFFFF), "\xEF\xBF\xBF");
  EXPECT_EQ(encode(0x10000), "\xF0\x90\x80\x80");
  // Out-of-range codepoints are replaced by U+FFFD.
  EXPECT_EQ(encode(0x110000), "�");
  // Surrogates (reserved for UTF-16, not valid Unicode scalar values) are also
  // replaced by U+FFFD; their direct neighbors are encoded normally.
  EXPECT_EQ(encode(0xD800), "�");
  EXPECT_EQ(encode(0xDFFF), "�");
  EXPECT_EQ(encode(0xD7FF), "\xED\x9F\xBF");
  EXPECT_EQ(encode(0xE000), "\xEE\x80\x80");
}

// _____________________________________________________________________________
TEST(StringUtils, getUTF8Substring) {
  // Works normally for strings with only single byte characters.
  ASSERT_EQ("fel", getUTF8Substring("Apfelsaft", 2, 3));
  ASSERT_EQ("saft", getUTF8Substring("Apfelsaft", 5, 4));
  // start+size > number of codepoints
  ASSERT_EQ("saft", getUTF8Substring("Apfelsaft", 5, 5));
  ASSERT_EQ("Apfelsaft", getUTF8Substring("Apfelsaft", 0, 9));
  // start+size > number of codepoints
  ASSERT_EQ("Apfelsaft", getUTF8Substring("Apfelsaft", 0, 100));
  // start > number of codepoints
  ASSERT_EQ("", getUTF8Substring("Apfelsaft", 12, 13));
  ASSERT_EQ("saft", getUTF8Substring("Apfelsaft", 5));
  ASSERT_EQ("t", getUTF8Substring("Apfelsaft", 8));
  // String with multibyte UTF-16 characters.
  ASSERT_EQ("Fl", getUTF8Substring("Flöhe", 0, 2));
  ASSERT_EQ("he", getUTF8Substring("Flöhe", 3, 2));
  // start+size > number of codepoints
  ASSERT_EQ("Apfelsaft", getUTF8Substring("Apfelsaft", 0, 100));
  ASSERT_EQ("he", getUTF8Substring("Flöhe", 3, 4));
  ASSERT_EQ("löh", getUTF8Substring("Flöhe", 1, 3));
  // UTF-32 and UTF-16 Characters.
  ASSERT_EQ("\u2702", getUTF8Substring("\u2702\U0001F605\u231A\u00A9", 0, 1));
  ASSERT_EQ("\U0001F605\u231A",
            getUTF8Substring("\u2702\U0001F605\u231A\u00A9", 1, 2));
  ASSERT_EQ("\u231A\u00A9",
            getUTF8Substring("\u2702\U0001F605\u231A\u00A9", 2, 2));
  ASSERT_EQ("\u00A9", getUTF8Substring("\u2702\U0001F605\u231A\u00A9", 3, 1));
  // start+size > number of codepoints
  ASSERT_EQ("Apfelsaft", getUTF8Substring("Apfelsaft", 0, 100));
  ASSERT_EQ("\u00A9", getUTF8Substring("\u2702\u231A\u00A9", 2, 2));
}

// It should just work like the == operator for strings, just without
// the typical short circuit optimization
TEST(StringUtils, constantTimeEquals) {
  EXPECT_TRUE(constantTimeEquals("", ""));
  EXPECT_TRUE(constantTimeEquals("Abcdefg", "Abcdefg"));
  EXPECT_FALSE(constantTimeEquals("Abcdefg", "abcdefg"));
  EXPECT_FALSE(constantTimeEquals("", "Abcdefg"));
  EXPECT_FALSE(constantTimeEquals("Abcdefg", ""));
  EXPECT_FALSE(constantTimeEquals("Abc", "defg"));
}

// _____________________________________________________________________________
TEST(StringUtils, listToString) {
  /*
  Do the test for all overloads of `lazyStrJoin`.
  Every overload needs it's own `range`, because ranges like, for example,
  generators, change, when read and also don't allow copying.
  */
  auto doTestForAllOverloads = [](std::string_view expectedResult,
                                  auto&& rangeForStreamOverload,
                                  auto&& rangeForStringReturnOverload,
                                  std::string_view separator) {
    ASSERT_EQ(expectedResult,
              ad_utility::lazyStrJoin(AD_FWD(rangeForStringReturnOverload),
                                      separator));

    std::ostringstream stream;
    ad_utility::lazyStrJoin(&stream, AD_FWD(rangeForStreamOverload), separator);
    ASSERT_EQ(expectedResult, stream.str());
  };

  // Vectors.
  const std::vector<int> emptyVector;
  const std::vector<int> singleValueVector{42};
  const std::vector<int> multiValueVector{40, 41, 42, 43};
  doTestForAllOverloads("", emptyVector, emptyVector, "\n");
  doTestForAllOverloads("42", singleValueVector, singleValueVector, "\n");
  doTestForAllOverloads("40,41,42,43", multiValueVector, multiValueVector, ",");
  doTestForAllOverloads("40 -> 41 -> 42 -> 43", multiValueVector,
                        multiValueVector, " -> ");

  /*
  `ql::ranges::views` can cause dangling pointers, if a `ql::identity` is
  called with one, that returns r-values.
  */
  /*
  TODO Do a test, where the `ql::views::transform` uses an r-value vector,
  once we no longer support `gcc-11`. The compiler has a bug, where it
  doesn't allow that code, even though it's correct.
  */
  auto plus10View = ql::views::transform(
      multiValueVector, [](const int& num) -> int { return num + 10; });
  doTestForAllOverloads("50,51,52,53", plus10View, plus10View, ",");

  auto identityView = ql::views::transform(multiValueVector, ql::identity{});
  doTestForAllOverloads("40,41,42,43", identityView, identityView, ",");

  // Test, that uses an actual `ql::ranges::input_range`. That is, a range who
  // doesn't know it's own size and can only be iterated once.

  // Returns the content of a given vector, element by element.
  auto goThroughVectorGenerator = [](const auto& vec)
      -> cppcoro::generator<typename std::decay_t<decltype(vec)>::value_type> {
    for (auto entry : vec) {
      co_yield entry;
    }
  };

  doTestForAllOverloads("", goThroughVectorGenerator(emptyVector),
                        goThroughVectorGenerator(emptyVector), "\n");
  doTestForAllOverloads("42", goThroughVectorGenerator(singleValueVector),
                        goThroughVectorGenerator(singleValueVector), "\n");
  doTestForAllOverloads("40,41,42,43",
                        goThroughVectorGenerator(multiValueVector),
                        goThroughVectorGenerator(multiValueVector), ",");
}

// _____________________________________________________________________________
TEST(StringUtils, addIndentation) {
  // The input strings for testing.
  static constexpr std::string_view withoutLineBreaks = "Hello\tworld!";
  static constexpr std::string_view withLineBreaks = "\nHello\nworld\n!";

  // No indentation wanted, should cause an error.
  ASSERT_ANY_THROW(ad_utility::addIndentation(withoutLineBreaks, ""));

  // Testing a few different indentation symbols.
  ASSERT_EQ("    Hello\tworld!",
            ad_utility::addIndentation(withoutLineBreaks, "    "));
  ASSERT_EQ("\tHello\tworld!",
            ad_utility::addIndentation(withoutLineBreaks, "\t"));
  ASSERT_EQ("Not Hello\tworld!",
            ad_utility::addIndentation(withoutLineBreaks, "Not "));

  ASSERT_EQ("    \n    Hello\n    world\n    !",
            ad_utility::addIndentation(withLineBreaks, "    "));
  ASSERT_EQ("\t\n\tHello\n\tworld\n\t!",
            ad_utility::addIndentation(withLineBreaks, "\t"));
  ASSERT_EQ("Not \nNot Hello\nNot world\nNot !",
            ad_utility::addIndentation(withLineBreaks, "Not "));
}

// _____________________________________________________________________________
TEST(StringUtils, insertThousandSeparator) {
  /*
  Do the tests, that are not exception tests, with the given arguments for
  `insertThousandSeparator`.
  */
  auto doNotExceptionTest = [](auto valueIdentity, const char separatorSymbol,
                               ad_utility::source_location l =
                                   AD_CURRENT_SOURCE_LOC()) {
    static constexpr char floatingPointSignifier = valueIdentity.value;
    // For generating better messages, when failing a test.
    auto trace{generateLocationTrace(l, "doNotExceptionTest")};

    // For easier usage with `absl::StrCat()`.
    const std::string floatingPointSignifierString{floatingPointSignifier};

    /*
    @brief Make a comparison check, that the given string, given in pieces,
    generates the wanted string, when called with `insertThousandSeparator`
    with the arguments from `doNotExceptionTest`.

    @param stringPieces The input for `insertThousandSeparator` are those
    pieces concatenated and the expected output are those pieces
    concatenated with `separatorSymbol` between them. For example: `{"This
    number 4", "198."}`.
    */
    auto simpleComparisonTest =
        [&separatorSymbol](
            const std::vector<std::string>& stringPieces,
            ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
          // For generating better messages, when failing a test.
          auto trace{generateLocationTrace(l, "simpleComparisonTest")};
          ASSERT_STREQ(
              ad_utility::lazyStrJoin(stringPieces,
                                      std::string{separatorSymbol})
                  .c_str(),
              ad_utility::insertThousandSeparator<floatingPointSignifier>(
                  ad_utility::lazyStrJoin(stringPieces, ""), separatorSymbol)
                  .c_str());
        };

    // Empty string.
    simpleComparisonTest({});

    // No numbers.
    simpleComparisonTest(
        {"Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do "
         "eiusmod tempor incididunt ut labore et dolore magna aliqua. Ut "
         "enim "
         "ad minim veniam, quis nostrud exercitation ullamco laboris nisi "
         "ut "
         "aliquip ex ea commodo consequat. Duis aute irure dolor in "
         "reprehenderit in voluptate velit esse cillum dolore eu fugiat "
         "nulla "
         "pariatur. Excepteur sint occaecat cupidatat non proident, sunt "
         "in "
         "culpa qui officia deserunt mollit anim id est laborum."});

    // Only whole numbers.
    simpleComparisonTest({"1"});
    simpleComparisonTest({"21"});
    simpleComparisonTest({"321"});
    simpleComparisonTest({"4", "321"});
    simpleComparisonTest({"54", "321"});
    simpleComparisonTest({"654", "321"});
    simpleComparisonTest({"7", "654", "321"});
    simpleComparisonTest({"87", "654", "321"});
    simpleComparisonTest({"987", "654", "321"});

    // Floating points.
    simpleComparisonTest(
        {absl::StrCat("1", floatingPointSignifierString, "000")});
    simpleComparisonTest(
        {absl::StrCat("2", floatingPointSignifierString, "1")});
    simpleComparisonTest(
        {absl::StrCat("362", floatingPointSignifierString, "1")});
    simpleComparisonTest(
        {absl::StrCat("3", floatingPointSignifierString, "21")});
    simpleComparisonTest(
        {"876", absl::StrCat("703", floatingPointSignifierString, "21")});
    simpleComparisonTest(
        {absl::StrCat("3", floatingPointSignifierString,
                      "217710466665135481349068158967136466")});
    simpleComparisonTest(
        {"140", "801",
         absl::StrCat("813", floatingPointSignifierString,
                      "217710466665135481349068158967136466")});

    // Mixing numbers and normal symbols.
    simpleComparisonTest(
        {"140", "801",
         absl::StrCat("813", floatingPointSignifierString,
                      "217710466665135481349068158967136466", " 3",
                      floatingPointSignifierString,
                      "217710466665135481349068158967136466", " 876"),
         absl::StrCat("703", floatingPointSignifierString, "21 3",
                      floatingPointSignifierString, "21 362",
                      floatingPointSignifierString, "1 2",
                      floatingPointSignifierString, "1 987"),
         "654", "321 87", "654", "321 7", "654", "321 654", "321 54", "321 4",
         "321 321 21 1"});
    simpleComparisonTest(
        {absl::StrCat("Lorem ipsum dolor sit "
                      "813",
                      floatingPointSignifierString,
                      "217710466665135481349068158967136466 amet, "
                      "consectetur adipiscing elit. Quippe:  876"),
         absl::StrCat("703", floatingPointSignifierString,
                      "21 habes enim a rhetoribus; Bork Falli igitur "
                      "possumus. Bonum "
                      "integritas corporis: misera debilitas 987"),
         "654",
         "321.  Nos commodius agimus.Duo "
         "Reges : constructio interrete 42.  Quod cum dixissent, ille "
         "contra.Tuo "
         "vero id quidem, inquam, arbitratu.Omnia contraria, quos etiam "
         "insanos esse vultis.Sed haec in pueris; "});
  };
  using ad_utility::use_value_identity::vi;
  doNotExceptionTest(vi<','>, ' ');
  doNotExceptionTest(vi<'+'>, 't');
  doNotExceptionTest(vi<'t'>, '+');
  doNotExceptionTest(vi<'?'>, '\"');
  doNotExceptionTest(vi<'-'>, '~');

  // Set the `floatingPointSignifier` to characters, that are reserved regex
  // characters.
  auto reservedRegexCharTest = [&doNotExceptionTest](auto... valueIdentities) {
    (doNotExceptionTest(vi<valueIdentities.value>, ' '), ...);
  };
  reservedRegexCharTest(vi<'.'>, vi<'('>, vi<')'>, vi<'['>, vi<']'>, vi<'|'>,
                        vi<'{'>, vi<'}'>, vi<'*'>, vi<'+'>, vi<'?'>, vi<'^'>,
                        vi<'$'>, vi<'\\'>, vi<'-'>, vi<'/'>);

  // Numbers as `separatorSymbol`, or `floatingPointSignifier`, are not allowed.
  auto forbiddenSymbolTest =
      [&doNotExceptionTest](auto... floatingPointSignifiers) {
        for (size_t separatorSymbolNum = 0; separatorSymbolNum < 10;
             separatorSymbolNum++) {
          const char separatorSymbol{absl::StrCat(separatorSymbolNum).front()};
          (ad_utility::ApplyAsValueIdentity{[&doNotExceptionTest,
                                             &separatorSymbol](auto c) {
             ASSERT_ANY_THROW(doNotExceptionTest(vi<c>, ' '));
             ASSERT_ANY_THROW(doNotExceptionTest(vi<'.'>, separatorSymbol));
             ASSERT_ANY_THROW(doNotExceptionTest(vi<c>, separatorSymbol));
           }}.template operator()<floatingPointSignifiers.value>(),
           ...);
        }
      };
  forbiddenSymbolTest(vi<'0'>, vi<'1'>, vi<'2'>, vi<'3'>, vi<'4'>, vi<'5'>,
                      vi<'6'>, vi<'7'>, vi<'8'>, vi<'9'>);
}

// _____________________________________________________________________________
TEST(StringUtils, findLiteralEnd) {
  using namespace ad_utility;
  EXPECT_EQ(findLiteralEnd("nothing", "\""), std::string_view::npos);
  EXPECT_EQ(findLiteralEnd("no\"thing", "\""), 2u);
  EXPECT_EQ(findLiteralEnd("no\\\"thi\"ng", "\""), 7u);  // codespell-ignore
  EXPECT_EQ(findLiteralEnd("no\\\\\"thing", "\""), 4u);
}

// _____________________________________________________________________________
TEST(StringUtils, strLangTag) {
  // INVALID TAGS
  ASSERT_FALSE(strIsLangTag(""));
  ASSERT_FALSE(strIsLangTag("de-@"));
  ASSERT_FALSE(strIsLangTag("x46"));
  ASSERT_FALSE(strIsLangTag("*-DE"));
  ASSERT_FALSE(strIsLangTag("en@US"));
  ASSERT_FALSE(strIsLangTag("de_US"));
  ASSERT_FALSE(strIsLangTag("9046"));
  ASSERT_FALSE(strIsLangTag("-fr-BE-"));
  ASSERT_FALSE(strIsLangTag("de-366-?"));

  // VALID TAGS
  ASSERT_TRUE(strIsLangTag("en"));
  ASSERT_TRUE(strIsLangTag("en-US"));
  ASSERT_TRUE(strIsLangTag("es-419"));
  ASSERT_TRUE(strIsLangTag("zh-Hant-HK"));
  ASSERT_TRUE(strIsLangTag("fr-BE-1606nict"));
  ASSERT_TRUE(strIsLangTag("de-CH-x-zh"));
  ASSERT_TRUE(strIsLangTag("en"));
}

// Constants for the tests of `constexprStrCat` below. They have to be at
// namespace scope, because of the compilation on G++-8.
namespace {
constexpr std::string_view empty = "";
constexpr std::string_view single = "single";
constexpr std::string_view hello = "hello";
constexpr std::string_view space = " ";
constexpr std::string_view world = "World!";
constexpr std::string_view h = "h";
constexpr std::string_view i = "i";
}  // namespace
// _____________________________________________________________________________
TEST(StringUtils, constexprStrCat) {
  using namespace std::string_view_literals;
  ASSERT_EQ((constexprStrCat<>()), ""sv);
  ASSERT_EQ((constexprStrCat<empty>()), ""sv);
  ASSERT_EQ((constexprStrCat<single>()), "single"sv);
  ASSERT_EQ((constexprStrCat<empty, single, empty>()), "single"sv);

  ASSERT_EQ((constexprStrCat<hello, space, world>()), "hello World!"sv);
  static_assert(constexprStrCat<hello, space, world>() == "hello World!"sv);
}

// _____________________________________________________________________________
TEST(StringUtils, constexprStrCatImpl) {
  // The coverage tools don't track the compile time usages of these internal
  // helper functions, so we test them manually.
  using namespace ad_utility::detail::constexpr_str_cat_impl;
  ASSERT_EQ((constexprStrCatBufferImpl<h, i>()), (std::array{'h', 'i', '\0'}));

  ASSERT_EQ((catImpl<2>(std::array{&h, &i})), (std::array{'h', 'i', '\0'}));
}

// _____________________________________________________________________________
TEST(StringUtils, truncateOperationString) {
  auto expectTruncate = [](std::string_view test, bool willTruncate,
                           ad_utility::source_location l =
                               AD_CURRENT_SOURCE_LOC()) {
    auto tr = generateLocationTrace(l);
    const std::string truncated = ad_utility::truncateOperationString(test);
    if (willTruncate) {
      EXPECT_THAT(truncated, testing::SizeIs(MAX_LENGTH_OPERATION_ECHO + 3));
    } else {
      EXPECT_THAT(truncated, testing::SizeIs(test.size()));
    }
    std::string_view truncated_view = truncated;
    if (willTruncate) {
      EXPECT_THAT(truncated_view.substr(0, MAX_LENGTH_OPERATION_ECHO),
                  testing::Eq(test.substr(0, MAX_LENGTH_OPERATION_ECHO)));
    } else {
      EXPECT_THAT(truncated, testing::Eq(test));
    }
  };
  expectTruncate(std::string(MAX_LENGTH_OPERATION_ECHO + 1000, 'f'), true);
  expectTruncate(std::string(MAX_LENGTH_OPERATION_ECHO + 1, 'f'), true);
  expectTruncate(std::string(MAX_LENGTH_OPERATION_ECHO, 'f'), false);
  expectTruncate(std::string(MAX_LENGTH_OPERATION_ECHO - 1, 'f'), false);
  expectTruncate("SELECT * WHERE { ?s ?p ?o }", false);

  // Regression tests for https://github.com/ad-freiburg/qlever/issues/2511

  // We can't use the `std::string` constructor to fill the string with n many
  // codepoints if their UTF-8 encoding needs more than one byte, so we use the
  // `icu::UnicodeString` constructor instead, which operates on codepoints.
  std::string shortInput;
  // Fill U+2E17 1671 times, the regression demonstrated in #2511.
  icu::UnicodeString(1671, 0x2E17, 1671).toUTF8String(shortInput);
  EXPECT_EQ(ad_utility::truncateOperationString(shortInput), shortInput);

  std::string input;
  std::string expected;
  // Fill the input with `MAX_LENGTH_OPERATION_ECHO + 2` multibyte characters.
  icu::UnicodeString(MAX_LENGTH_OPERATION_ECHO + 2, 0x2E17,
                     MAX_LENGTH_OPERATION_ECHO + 2)
      .toUTF8String(input);
  icu::UnicodeString(MAX_LENGTH_OPERATION_ECHO + 3, 0x2E17,
                     MAX_LENGTH_OPERATION_ECHO)
      .toUTF8String(expected);
  expected += "...";
  EXPECT_EQ(ad_utility::truncateOperationString(input), expected);
  // Sanity check that our expected string actually has the same amount of
  // codepoints.
  EXPECT_EQ(
      ad_utility::getUTF8Prefix(expected, MAX_LENGTH_OPERATION_ECHO + 4).first,
      MAX_LENGTH_OPERATION_ECHO + 3);
}

// _____________________________________________________________________________
TEST(StringUtils, commonPrefix) {
  EXPECT_EQ(ad_utility::commonPrefix("", ""), "");
  EXPECT_EQ(ad_utility::commonPrefix("a", ""), "");
  EXPECT_EQ(ad_utility::commonPrefix("", "a"), "");
  EXPECT_EQ(ad_utility::commonPrefix("ab", "a"), "a");
  EXPECT_EQ(ad_utility::commonPrefix("a", "ab"), "a");
  EXPECT_EQ(ad_utility::commonPrefix("ab", "b"), "");
  EXPECT_EQ(ad_utility::commonPrefix("b", "ab"), "");
}

// _____________________________________________________________________________
TEST(StringUtils, makeCharLookupTableAndFindFirstOfWithLookupTable) {
  using ad_utility::findFirstOfWithLookupTable;
  using ad_utility::makeCharLookupTable;
  constexpr std::string_view delimiters = " \t\r\n,;[]():";
  constexpr ad_utility::CharLookupTable table = makeCharLookupTable(delimiters);
  constexpr size_t npos = std::string_view::npos;

  // `makeCharLookupTable` sets exactly the entries of the given characters.
  // Note that this also covers the bytes >= 128, which must not be interpreted
  // as negative indices.
  for (size_t i = 0; i < table.size(); ++i) {
    bool isDelimiter = delimiters.find(static_cast<char>(i)) != npos;
    EXPECT_EQ(table[i], isDelimiter) << "for the byte " << i;
  }
  static_assert(table[static_cast<unsigned char>(':')]);
  static_assert(!table[static_cast<unsigned char>('x')]);
  // The empty set of characters matches nothing.
  EXPECT_EQ(findFirstOfWithLookupTable(delimiters, makeCharLookupTable("")),
            npos);
  // All the calls to `makeCharLookupTable` above are evaluated at compile time
  // (or have an empty argument); check that the result is also correct when it
  // is called at runtime with a nonempty argument.
  std::string delimitersAtRuntime{delimiters};
  EXPECT_EQ(makeCharLookupTable(delimitersAtRuntime), table);

  // Each single delimiter is found at the correct position.
  for (char c : delimiters) {
    std::string input = std::string{"ab"} + c + "cd";
    EXPECT_EQ(findFirstOfWithLookupTable(input, table), 2u)
        << "for the delimiter " << static_cast<int>(c);
  }

  // Input without any delimiter, including non-ASCII input (the UTF-8 encoding
  // of "ä" consists of the bytes 0xC3 and 0xA4).
  EXPECT_EQ(findFirstOfWithLookupTable("", table), npos);
  EXPECT_EQ(findFirstOfWithLookupTable("abc", table), npos);
  EXPECT_EQ(findFirstOfWithLookupTable("äöü", table), npos);

  // The `pos` argument skips a prefix of the input; `pos == view.size()` is
  // allowed and yields `npos`.
  EXPECT_EQ(findFirstOfWithLookupTable("a:b:c", table), 1u);
  EXPECT_EQ(findFirstOfWithLookupTable("a:b:c", table, 1), 1u);
  EXPECT_EQ(findFirstOfWithLookupTable("a:b:c", table, 2), 3u);
  EXPECT_EQ(findFirstOfWithLookupTable("a:b:c", table, 4), npos);
  EXPECT_EQ(findFirstOfWithLookupTable("a:b:c", table, 5), npos);
  EXPECT_EQ(findFirstOfWithLookupTable("", table, 0), npos);

  // For all positions, the result is the same as that of the
  // `std::string_view::find_first_of` that `findFirstOfWithLookupTable`
  // replaces.
  auto expectSameAsFindFirstOf = [&table, &delimiters](std::string_view view) {
    for (size_t pos = 0; pos <= view.size(); ++pos) {
      EXPECT_EQ(findFirstOfWithLookupTable(view, table, pos),
                view.find_first_of(delimiters, pos))
          << "for the input \"" << view << "\" and the position " << pos;
    }
  };
  expectSameAsFindFirstOf("");
  expectSameAsFindFirstOf(":");
  expectSameAsFindFirstOf("wd:Q430 someotherContent");
  expectSameAsFindFirstOf("noDelimiterAtAll");
  expectSameAsFindFirstOf("[](),;:\t\r\n ");
  expectSameAsFindFirstOf("<http://example.org/äöü> ;");
}
