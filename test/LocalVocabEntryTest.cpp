// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "./util/GTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "index/IndexImpl.h"
#include "index/LocalVocabContext.h"
#include "index/LocalVocabEntry.h"
#include "util/LocalVocabEntryTestHelpers.h"

using ad_utility::testing::iriLocalVocabEntry;

// Build two `LocalVocabEntry`s for the same word, but belonging to two
// different indices, and expect that `comparison(entry1, entry2)` throws,
// because comparing entries of different contexts is not allowed. The test is
// skipped if expensive checks are disabled, because the check that produces
// the error is one of them.
template <typename Comparison>
void testComparisonRequiresMatchingContexts(
    Comparison comparison,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  if constexpr (!ad_utility::areExpensiveChecksEnabled) {
    GTEST_SKIP() << "This test only makes sense with expensive checks enabled.";
  }
  using ad_utility::testing::makeTestIndex;
  Index index1 = makeTestIndex(gtestCurrentTestName() + "-1", "<a> <b> <c> .");
  Index index2 = makeTestIndex(gtestCurrentTestName() + "-2", "<a> <b> <c> .");

  LocalVocabEntry entry1 =
      iriLocalVocabEntry("<x>", index1.getImpl().getLocalVocabContext());
  LocalVocabEntry entry2 =
      iriLocalVocabEntry("<x>", index2.getImpl().getLocalVocabContext());

  AD_EXPECT_THROW_WITH_MESSAGE(
      comparison(entry1, entry2),
      ::testing::HasSubstr(
          "Contexts of LocalVocabEntries have to be identical"));
}

// _____________________________________________________________________________
TEST(LocalVocabEntry, compareThreeWayRequiresMatchingContexts) {
  testComparisonRequiresMatchingContexts(
      [](const LocalVocabEntry& a, const LocalVocabEntry& b) {
        (void)(a < b);
      });
}

// _____________________________________________________________________________
TEST(LocalVocabContext, lookupWordInVocabulariesForContainedWord) {
  const IndexImpl& index =
      ad_utility::testing::getQec("<a> <b> <c> .")->getIndex().getImpl();
  const LocalVocabContext& context = index.getLocalVocabContext();

  // A word that is contained in the vocabulary is reported via its `Id`, which
  // is the (unique) position of that word in the vocabulary.
  for (std::string_view word : {"<a>", "<b>", "<c>"}) {
    auto [lower, upper] = index.getVocab().getPositionOfWord(word);
    ASSERT_EQ(upper.get(), lower.get() + 1)
        << "The word " << word << " should be in the vocabulary.";
    EXPECT_THAT(context.lookupWordInVocabularies(word),
                ::testing::VariantWith<Id>(Id::makeFromVocabIndex(lower)));
  }
}

// _____________________________________________________________________________
TEST(LocalVocabContext, lookupWordInVocabulariesForWordNotContained) {
  const IndexImpl& index =
      ad_utility::testing::getQec("<a> <b> <c> .")->getIndex().getImpl();
  const LocalVocabContext& context = index.getLocalVocabContext();

  // A word that is not contained in the vocabulary is reported via the bounds
  // of the position at which it would be sorted into the vocabulary. Those
  // bounds are equal, precisely because the word is not contained.
  std::string_view word = "<not-contained>";
  auto bounds = index.getVocab().getPositionOfWord(word);
  ASSERT_EQ(bounds.first, bounds.second)
      << "The word " << word << " should not be in the vocabulary.";
  EXPECT_THAT(context.lookupWordInVocabularies(word),
              ::testing::VariantWith<LocalVocabContext::VocabBounds>(bounds));
}

// _____________________________________________________________________________
TEST(LocalVocabEntry, comparisonWithPlainLiteralOrIri) {
  using LiteralOrIri = ad_utility::triple_component::LiteralOrIri;
  Index index = ad_utility::testing::makeTestIndex(gtestCurrentTestName(),
                                                   "<a> <b> <c> .");
  const auto& ctx = index.getLocalVocabContext();

  LocalVocabEntry entry = iriLocalVocabEntry("<x>", ctx);
  LocalVocabEntry sameEntry = iriLocalVocabEntry("<x>", ctx);
  LocalVocabEntry otherEntry = iriLocalVocabEntry("<y>", ctx);
  LiteralOrIri same = LiteralOrIri::iriref("<x>");
  LiteralOrIri other = LiteralOrIri::iriref("<y>");

  // Comparison against a plain `LiteralOrIri` (the base class).
  EXPECT_TRUE(entry == same);
  EXPECT_FALSE(entry != same);
  EXPECT_FALSE(entry == other);
  EXPECT_TRUE(entry != other);

  // Comparison against another `LocalVocabEntry`.
  EXPECT_TRUE(entry == sameEntry);
  EXPECT_FALSE(entry != sameEntry);
  EXPECT_FALSE(entry == otherEntry);
  EXPECT_TRUE(entry != otherEntry);
}

// __________________________________________________________________________
TEST(LocalVocabEntry, compareThreeWayOnlyOneEntryIsContainedInVocabulary) {
  using namespace ad_utility::testing;
  // The comparison only looks at the position in the vocabulary if the index
  // has a secondary vocabulary, so create one. Note that this must not leak
  // into other tests, so build a fresh index instead of using a shared one.
  TestIndexConfig config{"<a> <b> <c> ."};
  config.secondaryVocabWords = std::vector<std::string>{"<zzz>"};
  Index index = makeTestIndex(gtestCurrentTestName(), std::move(config));
  const auto& ctx = index.getImpl().getLocalVocabContext();

  // `<b>` is contained in the vocabulary of the main index, so its position is
  // the single `Id` at which it is stored. `<aa>` is contained in none of the
  // vocabularies, so its position is the empty range at which it would be
  // sorted into the vocabulary of the main index, which is exactly the position
  // of `<b>`. The two entries hence have the same lower bound, and differ only
  // in whether they are contained.
  LocalVocabEntry contained = iriLocalVocabEntry("<b>", ctx);
  LocalVocabEntry notContained = iriLocalVocabEntry("<aa>", ctx);
  auto containedPosition = contained.positionInVocab();
  auto notContainedPosition = notContained.positionInVocab();
  ASSERT_EQ(containedPosition.lowerBound_, notContainedPosition.lowerBound_);
  ASSERT_NE(containedPosition.lowerBound_, containedPosition.upperBound_);
  ASSERT_EQ(notContainedPosition.lowerBound_, notContainedPosition.upperBound_);

  // The contained word is the greater one, because the word that is contained
  // in none of the vocabularies is strictly smaller than the word at its
  // position. This covers `isContained == true, rhsIsContained == false`.
  EXPECT_EQ(contained.compareThreeWay(notContained),
            ql::strong_ordering::greater);
  EXPECT_GT(contained, notContained);
  // The mirrored case, which covers
  // `isContained == false, rhsIsContained == true`.
  EXPECT_EQ(notContained.compareThreeWay(contained), ql::strong_ordering::less);
  EXPECT_LT(notContained, contained);
}

// Test that with a split vocabulary, a WKT literal is larger than every other
// word, also when its string is smaller.
TEST(LocalVocabEntry, compareThreeWayWithSplitVocabulary) {
  using namespace ad_utility::testing;
  // An index with one WKT literal in the vocabulary for the geometries.
  auto wkt = [](std::string_view coordinates) {
    return absl::StrCat(
        "\"LINESTRING(", coordinates,
        ")\"^^<http://www.opengis.net/ont/geosparql#wktLiteral>");
  };
  TestIndexConfig config{absl::StrCat("<s> <p> ", wkt("5 5,5 0"), " .")};
  config.vocabularyType = ad_utility::VocabularyType::OnDiskCompressedGeoSplit;
  Index index = makeTestIndex(gtestCurrentTestName(), std::move(config));
  const auto& ctx = index.getImpl().getLocalVocabContext();

  // A new WKT literal and a new other literal, which is larger as a string.
  LocalVocabEntry newWkt =
      localVocabEntryFromStringRepresentation(wkt("9 9,9 0"), ctx);
  LocalVocabEntry newOther =
      localVocabEntryFromStringRepresentation("\"zzz\"", ctx);
  ASSERT_LT(ctx.compareWords(newWkt.toStringRepresentation(),
                             newOther.toStringRepresentation()),
            0);

  // The new WKT literal is the larger entry, consistent with the order of the
  // `Id`s, where the WKT literal of the index lies between the two.
  EXPECT_LT(newOther, newWkt);
  EXPECT_GT(newWkt, newOther);
  auto getLocalVocabId = makeGetLocalVocabId();
  Id oldWktId = makeGetId(index)(wkt("5 5,5 0"));
  EXPECT_LT(getLocalVocabId(newOther), oldWktId);
  EXPECT_LT(oldWktId, getLocalVocabId(newWkt));
}

// Test that `reanchoredTo` returns an equal entry with the position in the
// vocabulary of the new index, and that it rejects an IRI that the new index
// encodes directly in an `Id`.
TEST(LocalVocabEntry, reanchoredTo) {
  using namespace ad_utility::testing;
  Index oldIndex =
      makeTestIndex(gtestCurrentTestName() + "-old", "<a> <b> <c> .");
  TestIndexConfig config{"<a> <b> <c> . <w> <w> <w> ."};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://example.org/"};
  Index newIndex =
      makeTestIndex(gtestCurrentTestName() + "-new", std::move(config));
  const auto& oldContext = oldIndex.getImpl().getLocalVocabContext();
  const auto& newContext = newIndex.getImpl().getLocalVocabContext();

  // `<x>` is sorted after `<w>` in the new index, so its position changes.
  LocalVocabEntry entry = iriLocalVocabEntry("<x>", oldContext);
  auto oldPosition = entry.positionInVocab();
  LocalVocabEntry reanchored = entry.reanchoredTo(newContext);
  EXPECT_EQ(reanchored, entry);
  EXPECT_EQ(&reanchored.getContextForTesting(), &newContext);
  auto newPosition = reanchored.positionInVocab();
  EXPECT_FALSE(newPosition == oldPosition);
  EXPECT_TRUE(newPosition ==
              iriLocalVocabEntry("<x>", newContext).positionInVocab());

  // Reanchoring a view yields a view of the same characters.
  LocalVocabEntryView view{entry};
  LocalVocabEntryView reanchoredView = view.reanchoredTo(newContext);
  EXPECT_EQ(reanchoredView, entry);
  EXPECT_EQ(reanchoredView.toStringRepresentation().data(),
            entry.toStringRepresentation().data());
  EXPECT_EQ(&reanchoredView.getContextForTesting(), &newContext);
  EXPECT_TRUE(reanchoredView.positionInVocab() == newPosition);

  // Literals are never encoded and can always be reanchored.
  LocalVocabEntry literal = LocalVocabEntry::literalWithoutQuotes(
      "http://example.org/42", oldContext);
  EXPECT_EQ(literal.reanchoredTo(newContext), literal);

  // An IRI that the new index encodes directly in an `Id` cannot be
  // reanchored.
  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    LocalVocabEntry encodable =
        iriLocalVocabEntry("<http://example.org/42>", oldContext);
    AD_EXPECT_THROW_WITH_MESSAGE(
        encodable.reanchoredTo(newContext),
        ::testing::HasSubstr("must not be stored in a `LocalVocabEntry`"));
  }
}

// Test that the copy assignment of `LocalVocabEntry` and `LocalVocabEntryView`
// also copies the context (the target is anchored to another index) and yields
// the same position in the vocabulary.
TEST(LocalVocabEntry, copyAssignment) {
  using namespace ad_utility::testing;
  Index index = makeTestIndex(gtestCurrentTestName(), "<a> <b> <c> .");
  Index otherIndex =
      makeTestIndex(gtestCurrentTestName() + "-other", "<a> <b> <c> .");
  const auto& context = index.getImpl().getLocalVocabContext();
  const auto& otherContext = otherIndex.getImpl().getLocalVocabContext();
  LocalVocabEntry entry = iriLocalVocabEntry("<x>", context);
  auto position = entry.positionInVocab();

  // An owning entry anchored to the other index becomes a copy of `entry`.
  LocalVocabEntry copy =
      LocalVocabEntry::literalWithoutQuotes("y", otherContext);
  copy = entry;
  EXPECT_EQ(copy, entry);
  EXPECT_EQ(&copy.getContextForTesting(), &context);
  EXPECT_TRUE(copy.positionInVocab() == position);

  // A view anchored to the other index becomes a view of the characters of
  // `entry`.
  LocalVocabEntry other =
      LocalVocabEntry::literalWithoutQuotes("y", otherContext);
  LocalVocabEntryView view{entry};
  LocalVocabEntryView viewCopy{other};
  viewCopy = view;
  EXPECT_EQ(viewCopy, entry);
  EXPECT_EQ(viewCopy.toStringRepresentation().data(),
            entry.toStringRepresentation().data());
  EXPECT_EQ(&viewCopy.getContextForTesting(), &context);
  EXPECT_TRUE(viewCopy.positionInVocab() == position);
}

// `compareThreeWaySemantically` compares the string values, whereas
// `compareThreeWay` implements the internal order, in which a word of the
// secondary vocabulary is positioned after all words of the main vocabulary,
// see the class comment of `LocalVocabEntry`.
TEST(LocalVocabEntry, compareThreeWaySemantically) {
  using namespace ad_utility::testing;
  // The two orders only differ if the index has a secondary vocabulary, so
  // create one. Note that this must not leak into other tests, so build a fresh
  // index instead of using a shared one.
  TestIndexConfig config{"<s> <p> <a> . <s> <p> <c> ."};
  config.secondaryVocabWords = std::vector<std::string>{"<b>"};
  Index index = makeTestIndex(gtestCurrentTestName(), std::move(config));
  const auto& ctx = index.getImpl().getLocalVocabContext();
  ASSERT_TRUE(ctx.hasSecondaryVocabulary());
  auto entry = [&ctx](std::string_view iriref) {
    return iriLocalVocabEntry(iriref, ctx);
  };

  // `<a>` is a word of the main vocabulary, `<b>` is stored in the secondary
  // vocabulary, and `<e>` is in neither.
  LocalVocabEntry entryA = entry("<a>");
  LocalVocabEntry entryB = entry("<b>");
  LocalVocabEntry entryE = entry("<e>");

  // Semantically, the entries are ordered by their string values.
  EXPECT_EQ(entryA.compareThreeWaySemantically(entryB),
            ql::strong_ordering::less);
  EXPECT_EQ(entryB.compareThreeWaySemantically(entryE),
            ql::strong_ordering::less);
  EXPECT_EQ(entryE.compareThreeWaySemantically(entryB),
            ql::strong_ordering::greater);
  EXPECT_EQ(entryB.compareThreeWaySemantically(entryB),
            ql::strong_ordering::equal);
  EXPECT_EQ(entryB.compareThreeWaySemantically(entry("<b>")),
            ql::strong_ordering::equal);

  // Owning entries and views can be compared with each other.
  LocalVocabEntryView viewB{entryB};
  LocalVocabEntryView viewE{entryE};
  EXPECT_EQ(viewB.compareThreeWaySemantically(viewE),
            ql::strong_ordering::less);
  EXPECT_EQ(viewB.compareThreeWaySemantically(entryE),
            ql::strong_ordering::less);
  EXPECT_EQ(entryE.compareThreeWaySemantically(viewB),
            ql::strong_ordering::greater);

  // Internally, `<b>` is greater than both of the others, because it is
  // positioned in the secondary vocabulary, and that is also what the
  // comparison operators (and hence sorting) use.
  EXPECT_EQ(entryB.compareThreeWay(entryA), ql::strong_ordering::greater);
  EXPECT_EQ(entryB.compareThreeWay(entryE), ql::strong_ordering::greater);
  EXPECT_EQ(entryE.compareThreeWay(entryB), ql::strong_ordering::less);
  EXPECT_LT(entryE, entryB);
  EXPECT_GT(entryB, entryE);

  // The two orders agree on entries that are not stored in the secondary
  // vocabulary.
  EXPECT_EQ(entryA.compareThreeWay(entryE),
            entryA.compareThreeWaySemantically(entryE));
  EXPECT_EQ(entryE.compareThreeWay(entryA),
            entryE.compareThreeWaySemantically(entryA));
  EXPECT_EQ(entryA.compareThreeWay(entryA), ql::strong_ordering::equal);
}

// Just like `compareThreeWay`, the semantic comparison requires that both
// entries belong to the same index.
TEST(LocalVocabEntry, compareThreeWaySemanticallyRequiresMatchingContexts) {
  testComparisonRequiresMatchingContexts(
      [](const LocalVocabEntry& a, const LocalVocabEntry& b) {
        (void)a.compareThreeWaySemantically(b);
      });
}
