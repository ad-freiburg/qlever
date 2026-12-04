// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>

#include <clocale>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <string>

#include "./WordsAndDocsFileLineCreator.h"
#include "./util/GTestHelpers.h"
#include "parser/WordsAndDocsFileParser.h"
#include "util/UnicodeSupport.h"

// All lambdas and type aliases used in this file contained here
namespace {

/// Type aliases

// Word, isEntity, contextId, score
using WordLine = std::tuple<std::string, bool, size_t, size_t>;
using WordLineVec = std::vector<WordLine>;

// docId, docContent
using DocLine = std::tuple<size_t, std::string>;
using DocLineVec = std::vector<DocLine>;

using StringVec = std::vector<std::string>;

/// Lambdas

auto getLocaleManager = []() -> LocaleManager {
  return LocaleManager("en", "US", false);
};

auto wordsFileLineToWordLine =
    [](const WordsFileLine& wordsFileLine) -> WordLine {
  return std::make_tuple(wordsFileLine.word_, wordsFileLine.isEntity_,
                         static_cast<size_t>(wordsFileLine.contextId_.get()),
                         static_cast<size_t>(wordsFileLine.score_));
};

// Lambda that takes in a path to wordsFile to initialize the Parser and an
// expectedResult that is compared against the parsers outputs.
auto testWordsFileParser = [](const std::string& wordsFilePath,
                              const WordLineVec& expectedResult) {
  size_t i = 0;
  LocaleManager localeManager = getLocaleManager();
  for (auto wordsFileLine : WordsFileParser{wordsFilePath, localeManager}) {
    ASSERT_TRUE(i < expectedResult.size());
    WordLine testLine = wordsFileLineToWordLine(wordsFileLine);

    // Not testing the whole tuples against each other to have a cleaner
    // indication what exactly caused the assertion to fail
    ASSERT_EQ(std::get<0>(testLine), std::get<0>(expectedResult.at(i)));
    ASSERT_EQ(std::get<1>(testLine), std::get<1>(expectedResult.at(i)));
    ASSERT_EQ(std::get<2>(testLine), std::get<2>(expectedResult.at(i)));
    ASSERT_EQ(std::get<3>(testLine), std::get<3>(expectedResult.at(i)));

    ++i;
  }
  ASSERT_EQ(i, expectedResult.size());
};

auto docsFileLineToDocLine = [](const DocsFileLine& docsFileLine) -> DocLine {
  return std::make_tuple(static_cast<size_t>(docsFileLine.docId_.get()),
                         docsFileLine.docContent_);
};

// Same as testWordsFileParser but for docsFile
auto testDocsFileParser = [](const std::string& docsFilePath,
                             const DocLineVec& expectedResult) {
  size_t i = 0;
  LocaleManager localeManager = getLocaleManager();
  for (auto docsFileLine : DocsFileParser{docsFilePath, localeManager}) {
    ASSERT_TRUE(i < expectedResult.size());
    DocLine testLine = docsFileLineToDocLine(docsFileLine);

    // Not testing the whole tuples against each other to have a cleaner
    // indication what exactly caused the assertion to fail
    ASSERT_EQ(std::get<0>(testLine), std::get<0>(expectedResult.at(i)));
    ASSERT_EQ(std::get<1>(testLine), std::get<1>(expectedResult.at(i)));

    ++i;
  }
};

// Passing the testText as copy to make sure it stays alive during the usage of
// tokenizer
auto testTokenizeAndNormalizeText =
    [](std::string testText, const StringVec& normalizedTextAsVec,
       ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
      auto t = generateLocationTrace(loc);
      size_t i = 0;
      LocaleManager localeManager = getLocaleManager();
      for (auto normalizedWord :
           tokenizeAndNormalizeText(testText, localeManager)) {
        ASSERT_TRUE(i < normalizedTextAsVec.size());
        ASSERT_EQ(normalizedWord, normalizedTextAsVec.at(i));

        ++i;
      }
      ASSERT_EQ(i, normalizedTextAsVec.size());
    };

// Set the `LC_CTYPE` locale to the locale from the environment and restore the
// previous locale when the returned cleanup is destroyed.
[[nodiscard]] auto setLocaleFromEnvironment() {
  std::string previousLocale = setlocale(LC_CTYPE, nullptr);
  std::cout << "Set locale LC_CTYPE to: " << setlocale(LC_CTYPE, "")
            << std::endl;
  return absl::Cleanup{[previousLocale = std::move(previousLocale)] {
    setlocale(LC_CTYPE, previousLocale.c_str());
  }};
}

}  // namespace

TEST(WordsAndDocsFileParserTest, wordsFileParserTest) {
  auto localeCleanup = setLocaleFromEnvironment();

  std::fstream f("_testtmp.contexts.tsv", std::ios_base::out);
  f << createWordsFileLineAsString("Foo", false, 0, 2)
    << createWordsFileLineAsString("foo", false, 0, 2)
    << createWordsFileLineAsString("Bär", true, 0, 1)
    << createWordsFileLineAsString("Äü", false, 0, 1)
    << createWordsFileLineAsString("X", false, 1, 1);
  f.close();

  WordLineVec expected = {{"foo", false, 0, 2},
                          {"foo", false, 0, 2},
                          {"Bär", true, 0, 1},
                          {"äü", false, 0, 1},
                          {"x", false, 1, 1}};

  testWordsFileParser("_testtmp.contexts.tsv", expected);
  remove("_testtmp.contexts.tsv");
};

TEST(WordsAndDocsFileParser, docsFileParserTest) {
  auto localeCleanup = setLocaleFromEnvironment();

  std::fstream f("_testtmp.documents.tsv", std::ios_base::out);
  f << createDocsFileLineAsString(4, "This TeSt is OnlyCharcters")
    << createDocsFileLineAsString(7, "Wh4t h4pp3ns t0 num83rs")
    << createDocsFileLineAsString(8, "An( sp@ci*l ch.ar,:act=_er+s")
    << createDocsFileLineAsString(190293, "Large docId");
  f.close();

  DocLineVec expected = {{4, "This TeSt is OnlyCharcters"},
                         {7, "Wh4t h4pp3ns t0 num83rs"},
                         {8, "An( sp@ci*l ch.ar,:act=_er+s"},
                         {190293, "Large docId"}};

  testDocsFileParser("_testtmp.documents.tsv", expected);
  remove("_testtmp.documents.tsv");
}

// _____________________________________________________________________________
TEST(WordsAndDocsFileParser, normalizeToNfc) {
  auto localeCleanup = setLocaleFromEnvironment();
  // "é" once as "e" + combining acute accent and once as a single codepoint.
  const std::string decomposed = "e\xcc\x81";
  const std::string composed = "\xc3\xa9";
  const std::string wordsFile =
      absl::StrCat(gtestCurrentTestName(), ".contexts.tsv");
  const std::string docsFile =
      absl::StrCat(gtestCurrentTestName(), ".documents.tsv");
  {
    std::fstream f(wordsFile, std::ios_base::out);
    f << createWordsFileLineAsString("CAF" + decomposed, false, 0, 1)
      << createWordsFileLineAsString("<x" + decomposed + ">", true, 0, 1);
  }
  {
    std::fstream f(docsFile, std::ios_base::out);
    f << createDocsFileLineAsString(3, "caf" + decomposed);
  }
  // Without ICU, there is no normalization.
  const auto& expected = ad_utility::useICUDefault ? composed : decomposed;
  LocaleManager localeManager = getLocaleManager();
  for (bool normalize : {false, true}) {
    const auto& e = normalize ? expected : decomposed;
    std::vector<std::string> words;
    for (auto line : WordsFileParser{wordsFile, localeManager, normalize}) {
      words.push_back(line.word_);
    }
    EXPECT_THAT(words, ::testing::ElementsAre("caf" + e, "<x" + e + ">"));
    std::vector<std::string> docs;
    for (auto line : DocsFileParser{docsFile, localeManager, normalize}) {
      docs.push_back(line.docContent_);
    }
    EXPECT_THAT(docs, ::testing::ElementsAre("caf" + e));
  }
  remove(wordsFile.c_str());
  remove(docsFile.c_str());
}

TEST(TokenizeAndNormalizeText, tokenizeAndNormalizeTextTest) {
  auto localeCleanup = setLocaleFromEnvironment();

  // Test 1
  testTokenizeAndNormalizeText("already normalized text",
                               {"already", "normalized", "text"});

  // Test 2
  testTokenizeAndNormalizeText("TeXt WITH UpperCASe",
                               {"text", "with", "uppercase"});

  // Test 3
  testTokenizeAndNormalizeText("41ph4num3r1c t3xt", {"41ph4num3r1c", "t3xt"});

  // Test 4
  testTokenizeAndNormalizeText(
      "test\twith\ndifferent,separators.here ,.\t",
      {"test", "with", "different", "separators", "here"});

  // Regression test for https://github.com/ad-freiburg/qlever/issues/2244
  testTokenizeAndNormalizeText("�", {});
}

// _____________________________________________________________________________
TEST(TokenizeAndNormalizeText, Unicode) {
  testTokenizeAndNormalizeText(
      "Äpfel über,affen\U0001F600háusen, ääädä\U0001F600blubä",
      {"äpfel", "über", "affen", "háusen", "ääädä", "blubä"});

  AD_EXPECT_THROW_WITH_MESSAGE(testTokenizeAndNormalizeText("\255", {}),
                               ::testing::HasSubstr("Invalid UTF-8"));
}

// _____________________________________________________________________________
// Test both instantiations of `LiteralsTokenizationDelimiter::Find`. The
// `useICU == true` path is Unicode-aware (`u_isalnum`), the ICU-free `useICU ==
// false` path uses the ASCII `std::isalnum`, so non-ASCII bytes are treated as
// delimiters.
TEST(WordsAndDocsFileParser, LiteralsTokenizationDelimiterNoICU) {
  LiteralsTokenizationDelimiter delimiter;

  // For ASCII input both variants find the space as the delimiter.
  EXPECT_EQ(delimiter.Find<true>("ab cd", 0), " ");
  EXPECT_EQ(delimiter.Find<false>("ab cd", 0), " ");

  // In "abäcd" the character 'ä' occupies the bytes 0xC3 0xA4. With ICU it is
  // alphanumeric, so the whole string is a single token (no delimiter, the
  // empty tail is returned). Without ICU its bytes are treated as a delimiter.
  EXPECT_TRUE(delimiter.Find<true>("abäcd", 0).empty());
  EXPECT_EQ(delimiter.Find<false>("abäcd", 0), "ä");

  // Input without any separator: both variants return the empty substring at
  // the end.
  EXPECT_TRUE(delimiter.Find<true>("abcd", 0).empty());
  EXPECT_TRUE(delimiter.Find<false>("abcd", 0).empty());
}
