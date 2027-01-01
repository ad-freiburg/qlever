// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 Hannes Baumann <baumannh@informatik.uni-freiburg.de>, UFR
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <vector>

#include "./PrefilterExpressionTestHelpers.h"
#include "./SparqlExpressionTestHelpers.h"
// The prefiltering takes the `IndexImpl` itself (it needs the vocabulary), and
// converting it to a `LocalVocabContext` for `LVE` below requires the complete
// type.
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/QueryPlanner.h"
#include "index/IndexImpl.h"
#include "rdfTypes/GeoPoint.h"
#include "util/GTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"
#include "util/ParsedQueryTestHelpers.h"

using ad_utility::testing::BlankNodeId;
using ad_utility::testing::BoolId;
using ad_utility::testing::DoubleId;
using ad_utility::testing::GeoPointId;
using ad_utility::testing::IntId;
using ad_utility::testing::UndefId;
using ad_utility::testing::VocabId;

namespace {

using namespace prefilterExpressions;
using namespace makeFilterExpression;
using namespace filterHelper;
using namespace valueIdComparators;

constexpr auto getId = PrefilterExpression::getValueIdFromIdOrLocalVocabEntry;

//______________________________________________________________________________
// make `Literal`
const auto L = [](std::string_view content) {
  return TripleComponent::Literal::literalWithNormalizedContent(content);
};

//______________________________________________________________________________
// Helper to create Date-ValueIds for a date specified by its components.
const auto makeIdForDate = [](int year, int month = 0, int day = 0,
                              int hour = -1, int minute = 0,
                              double seconds = 0.00) {
  return Id::makeFromDate(
      DateYearOrDuration(Date(year, month, day, hour, minute, seconds)));
};

using DateT = DateYearOrDuration::Type;
// For (large) year values `> 9999` or `< 9999`.
const auto makeIdForLYearDate = [](int year, DateT type = DateT::Date) {
  return Id::makeFromDate(DateYearOrDuration(year, type));
};

//______________________________________________________________________________
using IdxPair = std::pair<size_t, size_t>;
using IdxPairRanges = std::vector<IdxPair>;
// Convert `IdxPairRanges` to `BlockMetadataRanges` with respect to
// `BlockMetadataIt beginBlockSpan` (first possible `ql::span<const
// CompressedBlockMetadata>::iterator`).
static BlockMetadataRanges convertFromSpanIdxToSpanBlockItRanges(
    const BlockMetadataIt& beginBlockSpan, const IdxPairRanges idxRanges) {
  BlockMetadataRanges blockItRanges;
  blockItRanges.reserve(idxRanges.size());
  ql::ranges::for_each(idxRanges, [&](const IdxPair& idxPair) {
    const auto& [beginIdx, endIdx] = idxPair;
    blockItRanges.emplace_back(BlockMetadataIt{beginBlockSpan + beginIdx},
                               BlockMetadataIt{beginBlockSpan + endIdx});
  });
  return blockItRanges;
}

//______________________________________________________________________________
// Materialize the given `BlockMetadataRanges` as a `std::vector`.
auto toVec = [](const BlockMetadataRanges& blocks) {
  return CompressedRelationReader::convertBlockMetadataRangesToVector(blocks);
};

//______________________________________________________________________________
/*
Our pre-filtering procedure expects blocks that are in correct (ascending)
order w.r.t. their contained ValueIds given the first and last triple.

The correct order of the ValueIds is dependent on their type and underlying
representation.

Short overview on the ascending order logic for the underlying values:
Order ValueIds for (signed) integer values - [0... max, -max... -1]
Order ValueIds for (signed) doubles values - [0.0... max, -0.0... -max]
Order ValueIds for Vocab and LocalVocab values given the vocabulary with
indices (up to N) - [VocabId(0), .... VocabId(N)]

COLUMN 0 and COLUMN 1 contain fixed values, this is a necessary condition
that is also checked during the pre-filtering procedure. The actual evaluation
column (we filter w.r.t. values of COLUMN 2) contains mixed types.
*/

// Fixed column ValueIds for our test-metadata.
const Id VocabId10 = VocabId(10);
const Id DoubleId33 = DoubleId(33);
const Id GraphId = VocabId(0);

// Turtle input for testing.
static const inline std::string turtleInput =
    "<x0> <name> \"Be\" . "
    "<x2> <name> \"Berlin\" . "
    "<x1> <name> \"Bern\" . "
    "<x3> <name> \"Düsseldorf\" . "
    "<x4> <name> \"H\" . "
    "<x5> <name> \"Ham\" . "
    "<x6> <name> \"Hamb\" . "
    "<x7> <name> \"Hamburg\" . "
    "<x8> <name> \"Hamburg Altona\" . "
    "<x9> <name> \"München\" . "
    "<x10> <name> \"Stuttgart\" . "
    "<x11> <name> \"Stuttgart-West\" . ";

//______________________________________________________________________________
class PrefilterExpressionOnMetadataTest : public ::testing::Test {
 public:
  // Given that we depend on LocalVocab and Vocab values during evaluation an
  // active Index + global vocabulary is required.
  //
  // NOTE: The blocks of these tests are written for the legacy order of the
  // vocabulary (ICU collation), and several tests are about the collation.
  QueryExecutionContext* qet = ad_utility::testing::getQec([] {
    ad_utility::testing::TestIndexConfig config{turtleInput};
    config.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
    return config;
  }());
  const LocalVocabContext& lvc = qet->getLocalVocabContext();
  // The prefiltering itself needs the vocabulary and therefore the `IndexImpl`.
  const IndexImpl& indexImpl = qet->getIndex().getImpl();
  std::function<Id(const std::string&)> getVocabId =
      ad_utility::testing::makeGetId(qet->getIndex());
  LocalVocab vocab{ad_utility::testing::makeAllocator()};
  const Id referenceDate1 = DateId(DateParser, "1999-11-11");
  const Id referenceDate2 = DateId(DateParser, "2005-02-27");
  const Id undef = Id::makeUndefined();
  const Id falseId = BoolId(false);
  const Id trueId = BoolId(true);
  const Id referenceDateEqual = DateId(DateParser, "2000-01-01");
  const LocalVocabEntry augsburg = LVE("\"Augsburg\"", lvc);
  const LocalVocabEntry berlin = LVE("\"Berlin\"", lvc);
  const LocalVocabEntry düsseldorf = LVE("\"Düsseldorf\"", lvc);
  const LocalVocabEntry frankfurt = LVE("\"Frankfurt\"", lvc);
  const LocalVocabEntry hamburg = LVE("\"Hamburg\"", lvc);
  const LocalVocabEntry köln = LVE("\"Köln\"", lvc);
  const LocalVocabEntry münchen = LVE("\"München\"", lvc);
  const LocalVocabEntry stuttgart = LVE("\"Stuttgart\"", lvc);
  const LocalVocabEntry wolfsburg = LVE("\"Wolfsburg\"", lvc);
  const LocalVocabEntry iri0 = LVE("<a>", lvc);
  const LocalVocabEntry iri1 = LVE("<iri>", lvc);
  const LocalVocabEntry iri2 = LVE("<iri>", lvc);
  const LocalVocabEntry iri3 = LVE("<randomiriref>", lvc);
  const LocalVocabEntry iri4 = LVE("<someiri>", lvc);
  const LocalVocabEntry iri5 = LVE("<www-iri.de>", lvc);
  const LocalVocabEntry iriBegin = LVE("<", lvc);
  const Id idAugsburg = getId(augsburg, vocab);
  const Id vocabIdBe = getVocabId("\"Be\"");
  const Id vocabIdBern = getVocabId("\"Bern\"");
  const Id vocabIdBerlin = getVocabId("\"Berlin\"");
  const Id vocabIdDüsseldorf = getVocabId("\"Düsseldorf\"");
  const Id vocabIdH = getVocabId("\"H\"");
  const Id vocabIdHam = getVocabId("\"Ham\"");
  const Id vocabIdHamb = getVocabId("\"Hamb\"");
  const Id vocabIdHamburg = getVocabId("\"Hamburg\"");
  const Id vocabIdHamburgAltona = getVocabId("\"Hamburg Altona\"");
  const Id vocabIdMünchen = getVocabId("\"München\"");
  const Id vocabIdStuttgart = getVocabId("\"Stuttgart\"");
  const Id idWolfsburg = getId(wolfsburg, vocab);
  const Id idB = getId(LVE("\"B\"", lvc), vocab);
  const Id idBe = getId(LVE("\"Be\"", lvc), vocab);
  const Id idBerl = getId(LVE("\"Berl\"", lvc), vocab);
  const Id idHamburgAlt = getId(LVE("\"Hamburg Alt\"", lvc), vocab);
  const Id idStuttgartZuffenhausen =
      getId(LVE("\"Stuttgart-Zuffenhausen\"", lvc), vocab);
  const Id idBerlin = getId(berlin, vocab);
  const Id idDüsseldorf = getId(düsseldorf, vocab);
  const Id idFrankfurt = getId(frankfurt, vocab);
  const Id idHamburg = getId(hamburg, vocab);
  const Id idKöln = getId(köln, vocab);
  const Id idMünchen = getId(münchen, vocab);
  const Id idStuttgart = getId(stuttgart, vocab);
  const Id idIri0 = getId(iri0, vocab);
  const Id idIri1 = getId(iri1, vocab);
  const Id idIri2 = getId(iri2, vocab);
  const Id idIri3 = getId(iri3, vocab);
  const Id idIri4 = getId(iri4, vocab);
  const Id idIri5 = getId(iri5, vocab);
  const Id iriStart = getId(iriBegin, vocab);

  // Define CompressedBlockMetadata
  const CompressedBlockMetadata b1 = makeBlock(undef, undef);  // 0
  const CompressedBlockMetadata bFirstIncomplete =
      makeBlock(undef, undef, IntId(10), IntId(10), IntId(10), IntId(11));
  const CompressedBlockMetadata b2 = makeBlock(undef, falseId);    // 1
  const CompressedBlockMetadata b4 = makeBlock(trueId, IntId(0));  // 2
  const CompressedBlockMetadata b4GapNumeric = makeBlock(trueId, idBerlin);
  const CompressedBlockMetadata b4Incomplete = makeBlock(
      trueId, IntId(0), VocabId(10), DoubleId(33), VocabId(11), DoubleId(33));
  const CompressedBlockMetadata b5 = makeBlock(
      IntId(0), IntId(1), VocabId(11), DoubleId(33), VocabId(11), DoubleId(33));
  const CompressedBlockMetadata b5Incomplete = makeBlock(
      IntId(0), IntId(0), VocabId(10), DoubleId(34), VocabId(10), DoubleId(34));
  const CompressedBlockMetadata b6 = makeBlock(IntId(0), IntId(5));         // 3
  const CompressedBlockMetadata b7 = makeBlock(IntId(5), IntId(6));         // 4
  const CompressedBlockMetadata b8 = makeBlock(IntId(8), IntId(9));         // 5
  const CompressedBlockMetadata b9 = makeBlock(IntId(-10), IntId(-8));      // 6
  const CompressedBlockMetadata b10 = makeBlock(IntId(-4), IntId(-4));      // 7
  const CompressedBlockMetadata b11 = makeBlock(IntId(-4), DoubleId(2));    // 8
  const CompressedBlockMetadata b13 = makeBlock(DoubleId(4), DoubleId(4));  // 9
  const CompressedBlockMetadata b14 =
      makeBlock(DoubleId(4), DoubleId(10));  // 10
  const CompressedBlockMetadata b15 =
      makeBlock(DoubleId(-1.23), DoubleId(-6.25));  // 11
  const CompressedBlockMetadata b16 =
      makeBlock(DoubleId(-6.25), DoubleId(-6.26));  // 12
  const CompressedBlockMetadata b17 =
      makeBlock(DoubleId(-10.42), DoubleId(-12.00));  // 13
  const CompressedBlockMetadata b18 =
      makeBlock(DoubleId(-14.01), idAugsburg);  // 14
  const CompressedBlockMetadata b18GapIriAndLiteral =
      makeBlock(DoubleId(-14.01), DateId(DateParser, "1999-01-01"));
  const CompressedBlockMetadata b19 = makeBlock(idDüsseldorf, idHamburg);  // 15
  const CompressedBlockMetadata b21 = makeBlock(idHamburg, idMünchen);     // 16
  const CompressedBlockMetadata b22 = makeBlock(idStuttgart, idIri0);      // 17
  const CompressedBlockMetadata b23 = makeBlock(idIri1, idIri2);           // 18
  const CompressedBlockMetadata b24 = makeBlock(idIri3, idIri4);           // 19
  const CompressedBlockMetadata b25 =
      makeBlock(idIri5, DateId(DateParser, "1999-01-01"));  // 20
  const CompressedBlockMetadata b26 =
      makeBlock(idStuttgart, DateId(DateParser, "1999-12-12"));
  const CompressedBlockMetadata b27 =
      makeBlock(DateId(DateParser, "2000-01-01"),
                DateId(DateParser, "2000-01-01"));  // 21
  const CompressedBlockMetadata b28 =
      makeBlock(DateId(DateParser, "2024-10-08"), BlankNodeId(10));  // 22
  const CompressedBlockMetadata bLastIncomplete = makeBlock(
      DateId(DateParser, "2024-10-08"), DateId(DateParser, "2025-10-08"),
      VocabId(0), VocabId(0), VocabId(1), VocabId(0));

  // Geo point related blocks. The `Id`s of datatype `GeoPoint` sort between
  // the dates and the blank nodes (see `Datatype`). The order of the `Id`s of
  // the four points depends on the encoding, so they are sorted here.
  static std::array<Id, 4> sortedGeoPointIds() {
    std::array ids{
        GeoPointId(GeoPoint{-33.5, 151.2}), GeoPointId(GeoPoint{48.0, 7.8}),
        GeoPointId(GeoPoint{52.5, 13.4}), GeoPointId(GeoPoint{40.7, -74.0})};
    ql::ranges::sort(ids);
    return ids;
  }
  const std::array<Id, 4> geoPointIds = sortedGeoPointIds();
  // Mixed block: dates and geo points.
  const CompressedBlockMetadata bDateGeoPointGap =
      makeBlock(DateId(DateParser, "2024-10-08"), geoPointIds[0]);
  // Blocks with geo points only.
  const CompressedBlockMetadata bGeoPoint1 =
      makeBlock(geoPointIds[0], geoPointIds[1]);
  const CompressedBlockMetadata bGeoPoint2 =
      makeBlock(geoPointIds[1], geoPointIds[2]);
  // Third block of points, for an input of point blocks only (fewer than three
  // blocks are never prefiltered, see `PrefilterExpression::evaluate`).
  const CompressedBlockMetadata bGeoPoint3 =
      makeBlock(geoPointIds[2], geoPointIds[3]);
  // Mixed block: geo points and blank nodes.
  const CompressedBlockMetadata bGeoPointBlankGap =
      makeBlock(geoPointIds[3], BlankNodeId(10));
  // Block with blank nodes only.
  const CompressedBlockMetadata bBlank =
      makeBlock(BlankNodeId(11), BlankNodeId(12));
  // The mixed input of the geo point tests (points among dates and blank
  // nodes), in sorted order. The third point-only block `bGeoPoint3` is not
  // part of it, it is only used for the input of point blocks only.
  const std::vector<CompressedBlockMetadata> allTestBlocksIsGeoPoint = {
      b1,         b2,         b6,
      b19,        b27,        bDateGeoPointGap,
      bGeoPoint1, bGeoPoint2, bGeoPointBlankGap,
      bBlank};

  // Date related blocks.
  const CompressedBlockMetadata b1Date =
      makeBlock(makeIdForLYearDate(-17546), makeIdForLYearDate(-17545));
  const CompressedBlockMetadata b2Date =
      makeBlock(makeIdForLYearDate(-16300), makeIdForLYearDate(-16099));
  const CompressedBlockMetadata b3Date =
      makeBlock(makeIdForLYearDate(-15345), makeIdForLYearDate(-10001));
  const CompressedBlockMetadata b4Date =
      makeBlock(makeIdForLYearDate(-10001), makeIdForDate(2000, 1, 2));
  const CompressedBlockMetadata b5Date = makeBlock(
      makeIdForDate(2000, 8, 9), makeIdForDate(2010, 2, 2, 3, 5, 59.99));
  const CompressedBlockMetadata b6Date = makeBlock(
      makeIdForDate(2015, 5, 10), makeIdForDate(2020, 7, 25, 12, 30, 45));
  const CompressedBlockMetadata b7Date =
      makeBlock(makeIdForDate(2025, 3, 15, 8, 0, 0),
                makeIdForDate(2030, 6, 5, 14, 15, 30));
  const CompressedBlockMetadata b8Date =
      makeBlock(makeIdForDate(2040, 1, 1, 3, 33, 22.35),
                makeIdForDate(2040, 4, 18, 22, 45, 10.5));
  const CompressedBlockMetadata b9Date =
      makeBlock(makeIdForDate(2041, 9, 30, 6, 20, 0.001),
                makeIdForDate(2050, 12, 31, 23, 59, 59.99));
  const CompressedBlockMetadata b10Date =
      makeBlock(makeIdForLYearDate(10001), makeIdForLYearDate(10033));
  const CompressedBlockMetadata b11Date =
      makeBlock(makeIdForLYearDate(10033), makeIdForLYearDate(12000));
  const CompressedBlockMetadata b12Date =
      makeBlock(makeIdForLYearDate(14579), makeIdForLYearDate(38263));

  // VocabId and LocalVocabId blocks.
  // "B" to "Be"
  const CompressedBlockMetadata bRegexTest = makeBlock(idB, vocabIdBe);
  // "Be" to "Berl"
  const CompressedBlockMetadata b0RegexTest = makeBlock(idBe, idBerl);
  // "Berlin" to "Berlin"
  const CompressedBlockMetadata b1RegexTest =
      makeBlock(vocabIdBerlin, vocabIdBerlin);
  // "Berlin" to "Bern"
  const CompressedBlockMetadata b2RegexTest =
      makeBlock(vocabIdBerlin, vocabIdBern);
  // "Bern" to "Düsseldorf"
  const CompressedBlockMetadata b3RegexTest =
      makeBlock(vocabIdBern, vocabIdDüsseldorf);
  // "H" to "Ham"
  const CompressedBlockMetadata b4RegexTest = makeBlock(vocabIdH, vocabIdHam);
  // "Hamb" to "Hamburg"
  const CompressedBlockMetadata b5RegexTest =
      makeBlock(vocabIdHamb, vocabIdHamburg);
  // "Hamburg" to "Hamburg Alt"
  const CompressedBlockMetadata b6RegexTest =
      makeBlock(idHamburg, idHamburgAlt);
  // "Hamburg Altona" to "München"
  const CompressedBlockMetadata b7RegexTest =
      makeBlock(vocabIdHamburgAltona, vocabIdMünchen);
  // "Stuttgart" to "Stuttgart"
  const CompressedBlockMetadata b8RegexTest =
      makeBlock(vocabIdStuttgart, vocabIdStuttgart);
  // "Stuttgart" to "Stuttgart-Zuffenhausen"
  const CompressedBlockMetadata b9RegexTest =
      makeBlock(vocabIdStuttgart, idStuttgartZuffenhausen);
  // "Stuttgart-Zuffenhausen" to "Wolfsburg"
  const CompressedBlockMetadata b10RegexTest =
      makeBlock(idStuttgartZuffenhausen, idWolfsburg);
  // Iri block
  const CompressedBlockMetadata b11RegexTest = makeBlock(idIri1, idIri3);

  // All blocks that contain mixed (ValueId) types over column 2,
  // or possibly incomplete ones.
  const std::vector<CompressedBlockMetadata> mixedBlocks = {b2,  b4,  b11,
                                                            b18, b26, b28};

  // All blocks that contain mixed types over column 2 + the first and last
  // incomplete block.
  const std::vector<CompressedBlockMetadata> mixedAndIncompleteBlocks = {
      bFirstIncomplete, b2, b4, b11, b18, b26, bLastIncomplete};

  // Vector containing unique and ordered CompressedBlockMetadata values.
  const std::vector<CompressedBlockMetadata> blocks = {
      b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13,
      b14, b15, b16, b17, b18, b19, b21, b26, b27, b28};

  // Vector containing unique and ordered CompressedBlockMetadata values.
  const std::vector<CompressedBlockMetadata> allTestBlocksIsDatatype = {
      b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13, b14, b15,
      b16, b17, b18, b19, b21, b22, b23, b24, b25, b27, b28};

  const std::vector<CompressedBlockMetadata> mixedBlocksTestIsDatatype = {
      b2, b4, b11, b18, b25, b28};

  const std::vector<CompressedBlockMetadata> blocksRegexTest = {
      bRegexTest,  b0RegexTest,  b1RegexTest, b2RegexTest, b3RegexTest,
      b4RegexTest, b5RegexTest,  b6RegexTest, b7RegexTest, b8RegexTest,
      b9RegexTest, b10RegexTest, b11RegexTest};

  // Selection of date related blocks.
  const std::vector<CompressedBlockMetadata> dateBlocks = {
      b1Date, b2Date, b3Date, b4Date,  b5Date,  b6Date,
      b7Date, b8Date, b9Date, b10Date, b11Date, b12Date};

  // Blocks over numeric values where a single block spans the boundary
  // between non-negative and negative values. Negative `Int`s are sorted
  // after all non-negative `Int`s (2s-complement bit order, so ascending from
  // the most negative value to -1), negative `Double`s after all non-negative
  // `Double`s (and NaN), in the order of their bits, i.e. from -0.0 down to
  // the most negative value. Thus `bNegInt3` contains all `Int`s > 62950 and
  // all `Int`s <= -10, and `bNegDouble3` all `Double`s > 61.0 and all
  // negative `Double`s >= -1.0.
  const CompressedBlockMetadata bNegInt1 = makeBlock(IntId(0), IntId(50));
  const CompressedBlockMetadata bNegInt2 = makeBlock(IntId(51), IntId(62900));
  const CompressedBlockMetadata bNegInt3 = makeBlock(IntId(62950), IntId(-10));
  const CompressedBlockMetadata bNegInt4 = makeBlock(IntId(-10), IntId(-1));
  const std::vector<CompressedBlockMetadata> negIntBlocks = {
      bNegInt1, bNegInt2, bNegInt3, bNegInt4};
  // Blocks over booleans. The booleans written as "0" and "1" are sorted
  // after `false` and `true` (see `ValueId::makeBoolFromZeroOrOne`), so the
  // order is [false, true, "0", "1"], and `bBool3` contains values that are
  // equal to `true` and values that are equal to `false` (see issue #4052).
  const Id zeroId = Id::makeBoolFromZeroOrOne(false);
  const Id oneId = Id::makeBoolFromZeroOrOne(true);
  const CompressedBlockMetadata bBool1 = makeBlock(falseId, falseId);
  const CompressedBlockMetadata bBool2 = makeBlock(trueId, trueId);
  const CompressedBlockMetadata bBool3 = makeBlock(trueId, zeroId);
  const CompressedBlockMetadata bBool4 = makeBlock(oneId, oneId);
  const std::vector<CompressedBlockMetadata> boolBlocks = {bBool1, bBool2,
                                                           bBool3, bBool4};
  // Blocks whose first and last ID are equal booleans of different spellings,
  // with a value of the other boolean in between.
  const CompressedBlockMetadata bBoolFalseToZero = makeBlock(falseId, zeroId);
  const CompressedBlockMetadata bBoolTrueToOne = makeBlock(trueId, oneId);
  const CompressedBlockMetadata bBoolOnes = makeBlock(oneId, oneId);
  const CompressedBlockMetadata bNegDouble1 =
      makeBlock(DoubleId(0.5), DoubleId(2.5));
  const CompressedBlockMetadata bNegDouble2 =
      makeBlock(DoubleId(2.5), DoubleId(60.0));
  const CompressedBlockMetadata bNegDouble3 =
      makeBlock(DoubleId(61.0), DoubleId(-1.0));
  const CompressedBlockMetadata bNegDouble4 =
      makeBlock(DoubleId(-1.0), DoubleId(-3.0));
  const std::vector<CompressedBlockMetadata> negDoubleBlocks = {
      bNegDouble1, bNegDouble2, bNegDouble3, bNegDouble4};

  const std::vector<CompressedBlockMetadata> blocksIncomplete = {
      bFirstIncomplete,
      b2,
      b4,
      b6,
      b7,
      b8,
      b9,
      b10,
      b11,
      b13,
      b14,
      b15,
      b16,
      b17,
      b18,
      b19,
      b21,
      b26,
      b27,
      bLastIncomplete};

  const std::vector<CompressedBlockMetadata> blocksInvalidOrder1 = {
      b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13,
      b14, b15, b16, b17, b18, b19, b21, b26, b28, b27};

  const std::vector<CompressedBlockMetadata> blocksInvalidOrder2 = {
      b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b14,
      b10, b15, b16, b17, b18, b19, b21, b26, b27, b28};

  const std::vector<CompressedBlockMetadata> blocksWithDuplicate1 = {b1, b1, b2,
                                                                     b4};

  const std::vector<CompressedBlockMetadata> blocksWithDuplicate2 = {
      b1, b2, b27, b28, b28};

  const std::vector<CompressedBlockMetadata> blocksInconsistent1 = {
      b1, b2, b4Incomplete, b5};

  const std::vector<CompressedBlockMetadata> blocksInconsistent2 = {
      b1, b2, b5Incomplete};

  // Function to create CompressedBlockMetadata
  const CompressedBlockMetadata makeBlock(const ValueId& first2Id,
                                          const ValueId& last2Id,
                                          const ValueId& first0Id = VocabId10,
                                          const ValueId& first1Id = DoubleId33,
                                          const ValueId& last0Id = VocabId10,
                                          const ValueId& last1Id = DoubleId33) {
    assert(first2Id <= last2Id);
    static size_t blockIdx = 0;
    ++blockIdx;
    return {{{},
             0,
             // COLUMN 0  |  COLUMN 1  |  COLUMN 2
             {first0Id, first1Id, first2Id, GraphId},  // firstTriple
             {last0Id, last1Id, last2Id, GraphId},     // lastTriple
             {},
             false},
            blockIdx};
  }

  // Helper function for adding blocks containing mixed datatypes.
  auto addBlocksMixedDatatype(
      const std::vector<CompressedBlockMetadata> expected,
      const std::vector<CompressedBlockMetadata> mixedBlocks) {
    std::vector<CompressedBlockMetadata> expectedAdjusted;
    ql::ranges::set_union(expected, mixedBlocks,
                          std::back_inserter(expectedAdjusted),
                          [](const CompressedBlockMetadata& b1,
                             const CompressedBlockMetadata& b2) {
                            return b1.blockIndex_ < b2.blockIndex_;
                          });
    return expectedAdjusted;
  }

  // Check if expected error is thrown.
  auto makeTestErrorCheck(std::unique_ptr<PrefilterExpression> expr,
                          const std::vector<CompressedBlockMetadata>& input,
                          const std::string& expected,
                          size_t evaluationColumn = 2) {
    std::vector<CompressedBlockMetadata> testBlocks = input;
    AD_EXPECT_THROW_WITH_MESSAGE(
        expr->evaluate(indexImpl, testBlocks, evaluationColumn),
        ::testing::HasSubstr(expected));
  }

  // Assert that the PrefilterExpression tree is properly copied when calling
  // method clone.
  auto makeTestClone(std::unique_ptr<PrefilterExpression> expr) {
    ASSERT_EQ(*expr, *expr->clone());
  }

  // Check that the provided expression prefilters the correct blocks.
  auto makeTest(std::unique_ptr<PrefilterExpression> expr,
                std::vector<CompressedBlockMetadata>&& expected,
                bool useBlocksIncomplete = false, bool addMixedBlocks = true) {
    std::vector<CompressedBlockMetadata> expectedAdjusted;
    // This is for convenience, we automatically insert all mixed and possibly
    // incomplete blocks which must be always returned.
    if (addMixedBlocks) {
      expectedAdjusted = addBlocksMixedDatatype(
          expected,
          useBlocksIncomplete ? mixedAndIncompleteBlocks : mixedBlocks);
    }
    std::vector<CompressedBlockMetadata> testBlocks =
        useBlocksIncomplete ? blocksIncomplete : blocks;
    ASSERT_EQ(toVec(expr->evaluate(indexImpl, testBlocks, 2)),
              addMixedBlocks ? expectedAdjusted : expected);
  }

  // Helper for testing `isLiteral`, `isIri`, `isNum` and `isBlank`.
  // We define this additional test-helper-function for convenience given that
  // we had to extend `blocks` by `CompressedBlockMetadata` values containing
  // `LITERAL` and `IRI` datatypes. `allTestBlocksIsDatatype` contains exactly
  // this necessary wider range of `CompressedBlockMetadata` values (compared to
  // `blocks`) which are relevant for testing the expressions `isIri` and
  // `isLiteral`.
  auto makeTestIsDatatype(
      std::unique_ptr<PrefilterExpression> expr,
      std::vector<CompressedBlockMetadata>&& expected,
      bool testIsIriOrIsLit = false,
      std::vector<CompressedBlockMetadata>&& input = {},
      ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(loc);
    // The evaluation implementation of `isLiteral()` and `isIri()` uses two
    // conjuncted relational `PrefilterExpression`s. Thus we have to add all
    // CompressedBlockMetadata values containing mixed datatypes.
    std::vector<CompressedBlockMetadata> adjustedExpected =
        testIsIriOrIsLit
            ? addBlocksMixedDatatype(expected, mixedBlocksTestIsDatatype)
            : expected;
    ASSERT_EQ(
        toVec(expr->evaluate(
            indexImpl, input.empty() ? allTestBlocksIsDatatype : input, 2)),
        adjustedExpected);
  }

  // Check if `BlockMetadataRanges r1` and `BlockMetadataRanges r2` contain
  // equivalent sub-ranges.
  bool assertEqRelevantBlockItRanges(const BlockMetadataRanges& r1,
                                     const BlockMetadataRanges& r2) {
    return ql::ranges::equal(r1, r2, ql::ranges::equal);
  }

  // Test the `mapValueIdItRangesToBlockItRangesComplemented` (if
  // `testComplement = true`) or `mapValueIdItRangesToBlockItRanges` helper
  // function of `PrefilterExpression`s. We assert that the retrieved
  // relevant iterators with respect to the containerized `ql::span<const
  // CompressedBlockMetadata> evalBlocks` are correctly mapped back to
  // `RelevantBlockRange`s (index values regarding `evalBlocks`).
  auto makeTestDetailIndexMapping(CompOp compOp, ValueId referenceId,
                                  IdxPairRanges&& relevantIdxRanges,
                                  bool testComplement) {
    ql::span<const CompressedBlockMetadata> evalBlocks(allTestBlocksIsDatatype);
    // Make `ValueId`s of `evalBlocks` accessible by iterators.
    // For the defined `CompressedBlockMetadata` values above, evaluation column
    // at index 2 is relevant.
    AccessValueIdFromBlockMetadata accessValueIdOp(2);
    ValueIdSubrange inputRange{
        ValueIdIt{&evalBlocks, 0, accessValueIdOp},
        ValueIdIt{&evalBlocks, evalBlocks.size() * 2, accessValueIdOp}};
    std::vector<ValueIdItPair> iteratorRanges = getRangesForId(
        inputRange.begin(), inputRange.end(), referenceId, compOp);
    using namespace prefilterExpressions::detail::mapping;
    ASSERT_TRUE(assertEqRelevantBlockItRanges(
        convertFromSpanIdxToSpanBlockItRanges(evalBlocks.begin(),
                                              relevantIdxRanges),
        testComplement ? mapValueIdItRangesToBlockItRangesComplemented(
                             iteratorRanges, inputRange, evalBlocks)
                       : mapValueIdItRangesToBlockItRanges(
                             iteratorRanges, inputRange, evalBlocks)));
  }

  // Simple `ASSERT_EQ` on date blocks
  auto makeTestDate(std::unique_ptr<PrefilterExpression> expr,
                    std::vector<CompressedBlockMetadata>&& expected) {
    ASSERT_EQ(toVec(expr->evaluate(indexImpl, dateBlocks, 2)), expected);
  }

  // Simple `ASSERT_EQ` on the given `testBlocks` (for example `negIntBlocks`,
  // `negDoubleBlocks`, or `boolBlocks`).
  auto makeTestNegativeBoundary(
      std::unique_ptr<PrefilterExpression> expr,
      const std::vector<CompressedBlockMetadata>& testBlocks,
      std::vector<CompressedBlockMetadata>&& expected) {
    ASSERT_EQ(toVec(expr->evaluate(indexImpl, testBlocks, 2)), expected);
  }

  // Simple `ASSERT_EQ` VocabIdBlocks
  auto makeTestPrefixRegex(std::unique_ptr<PrefilterExpression> expr,
                           std::vector<CompressedBlockMetadata>&& expected) {
    ASSERT_EQ(toVec(expr->evaluate(indexImpl, blocksRegexTest, 2)), expected);
  }

  // Test `PrefilterExpression` helper `mergeRelevantBlockItRanges<bool>`.
  // The `IdxPairRanges` will be mapped to their corresponding
  // `BlockMetadataRanges`.
  // (1) Set `TestUnion = true`: test logical union (`OR(||)`) on
  // `BlockMetadataRange`s.
  // (2) Set `TestUnion = false`: test logical intersection (`AND(&&)`) on
  // `BlockItRanges`s.
  template <bool TestUnion>
  auto makeTestAndOrOrMergeBlocks(IdxPairRanges&& r1, IdxPairRanges&& r2,
                                  IdxPairRanges&& rExpected) {
    ql::span<const CompressedBlockMetadata> blockSpan(allTestBlocksIsDatatype);
    auto spanBegin = blockSpan.begin();
    BlockMetadataRanges mergedBlockItRanges;
    const auto& br1 = convertFromSpanIdxToSpanBlockItRanges(spanBegin, r1);
    const auto& br2 = convertFromSpanIdxToSpanBlockItRanges(spanBegin, r2);
    if constexpr (TestUnion) {
      mergedBlockItRanges =
          prefilterExpressions::detail::logicalOps::getUnionOfBlockRanges(br1,
                                                                          br2);
    } else {
      mergedBlockItRanges = prefilterExpressions::detail::logicalOps::
          getIntersectionOfBlockRanges(br1, br2);
    }
    auto expectedBlockItRanges =
        convertFromSpanIdxToSpanBlockItRanges(spanBegin, rExpected);
    ASSERT_EQ(mergedBlockItRanges.size(), expectedBlockItRanges.size());
    ASSERT_TRUE(assertEqRelevantBlockItRanges(mergedBlockItRanges,
                                              expectedBlockItRanges));
  }
};

}  // namespace

//______________________________________________________________________________
TEST_F(PrefilterExpressionOnMetadataTest, testBlockFormatForDebugging) {
  auto toString = [](const CompressedBlockMetadata& b) {
    return (std::stringstream{} << b).str();
  };

  auto matcher = [&toString](const std::string& substring) {
    return ::testing::ResultOf(toString, ::testing::HasSubstr(substring));
  };
  EXPECT_THAT(
      b11,
      matcher("#CompressedBlockMetadata\n(first) Triple: V:10 D:33.000000 I:-4 "
              "V:0\n(last) Triple: V:10 D:33.000000 D:2.000000 V:0\nnum. rows: "
              "0.\n"));
  EXPECT_THAT(
      b21, matcher("#CompressedBlockMetadata\n(first) Triple: V:10 D:33.000000 "
                   "L:\"Hamburg\" "
                   "V:0\n(last) Triple: V:10 D:33.000000 L:\"M\xC3\xBCnchen\" "
                   "V:0\nnum. rows: 0.\n"));

  auto blockWithGraphInfo = b21;
  blockWithGraphInfo.graphInfo_.emplace({IntId(12), IntId(13)});
  EXPECT_THAT(blockWithGraphInfo, matcher("Graphs: I:12, I:13\n"));
}

//______________________________________________________________________________
// Test PrefilterExpression helper functions
// mapValueIdItRangesToBlockItRangesComplemented and
// mapValueIdItRangesToBlockItRanges.
TEST_F(PrefilterExpressionOnMetadataTest, testValueIdItToBlockItRangeMapping) {
  // Remark: If testComplement is set to true, the complement over all datatypes
  // is computed.
  makeTestDetailIndexMapping(CompOp::LT, IntId(10), {{2, 15}}, false);
  makeTestDetailIndexMapping(CompOp::LT, IntId(10),
                             {{0, 3}, {10, 11}, {14, 23}}, true);
  makeTestDetailIndexMapping(CompOp::LE, IntId(5), {{2, 5}, {6, 15}}, false);
  makeTestDetailIndexMapping(CompOp::LE, IntId(5),
                             {{0, 3}, {4, 6}, {10, 11}, {14, 23}}, true);
  // This will yield an empty range (which is kept in the actual evaluation,
  // see `RelationalExpression::evaluateImpl`).
  makeTestDetailIndexMapping(CompOp::GT, DoubleId(10.00), {}, false);
  makeTestDetailIndexMapping(CompOp::GT, DoubleId(10.00), {{0, 23}}, true);
  // b11 is also relevant. But given that this block contains mixed
  // datatypes, the possibly contained DoubleId(0.00) is hidden for
  // getRangesForId. This is solved in the overall computation by adding all
  // blocks holding mixed datatype values at the end.
  makeTestDetailIndexMapping(CompOp::EQ, DoubleId(0.00), {{2, 4}}, false);
  makeTestDetailIndexMapping(CompOp::EQ, DoubleId(0.00), {{0, 23}}, true);
  makeTestDetailIndexMapping(CompOp::LE, DoubleId(-6.25), {{6, 7}, {11, 15}},
                             false);
  makeTestDetailIndexMapping(CompOp::GE, DoubleId(-8.00), {{2, 13}}, false);
  makeTestDetailIndexMapping(CompOp::GE, DoubleId(-8.00),
                             {{0, 3}, {6, 7}, {13, 23}}, true);
  makeTestDetailIndexMapping(CompOp::EQ, DoubleId(-9.42), {}, false);
  makeTestDetailIndexMapping(CompOp::NE, DoubleId(-9.42), {{2, 15}}, false);

  makeTestDetailIndexMapping(CompOp::GT, idAugsburg, {{15, 21}}, false);
  makeTestDetailIndexMapping(CompOp::LT, idHamburg, {{14, 16}}, false);
  makeTestDetailIndexMapping(CompOp::GT, idHamburg, {{0, 17}, {20, 23}}, true);
  makeTestDetailIndexMapping(CompOp::GT, idAugsburg, {{0, 15}, {20, 23}}, true);
  makeTestDetailIndexMapping(CompOp::GE, idAugsburg, {{14, 21}}, false);

  makeTestDetailIndexMapping(CompOp::LT, referenceDate1, {{20, 21}}, false);
  makeTestDetailIndexMapping(CompOp::LT, referenceDate1, {{0, 23}}, true);
  makeTestDetailIndexMapping(CompOp::LT, undef, {}, false);
  makeTestDetailIndexMapping(CompOp::LT, undef, {{0, 23}}, true);
  makeTestDetailIndexMapping(CompOp::EQ, falseId, {{1, 2}}, false);
  makeTestDetailIndexMapping(CompOp::NE, falseId, {{2, 3}}, false);
  makeTestDetailIndexMapping(CompOp::EQ, falseId, {{0, 23}}, true);
  // Test corner case regarding last ValueId of last CompressedBlockMetadata
  // value.
  makeTestDetailIndexMapping(CompOp::LT, BlankNodeId(10), {{0, 23}}, true);
  makeTestDetailIndexMapping(CompOp::NE, BlankNodeId(10), {{0, 23}}, true);
  makeTestDetailIndexMapping(CompOp::GT, BlankNodeId(0), {{22, 23}}, false);
  makeTestDetailIndexMapping(CompOp::GT, BlankNodeId(0), {{0, 23}}, true);
  makeTestDetailIndexMapping(CompOp::EQ, BlankNodeId(10), {{22, 23}}, false);
  makeTestDetailIndexMapping(CompOp::LT, BlankNodeId(11), {{22, 23}}, false);
  makeTestDetailIndexMapping(CompOp::GT, BlankNodeId(10), {}, false);
}

// Test Relational Expressions
//______________________________________________________________________________
// Test LessThanExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testLessThanExpressions) {
  makeTest(lt(IntId(5)), {b6, b9, b10, b11, b13, b14, b15, b16, b17, b18},
           true);
  makeTest(lt(IntId(-12)), {b18});
  makeTest(lt(IntId(0)), {b9, b10, b15, b16, b17, b18}, true);
  makeTest(lt(DoubleId(-14.01)), {b18});
  makeTest(lt(DoubleId(-11.22)), {b17, b18}, true);
  makeTest(lt(DoubleId(-4.121)), {b9, b15, b16, b17, b18});
  makeTest(lt(augsburg), {b18});
  makeTest(lt(frankfurt), {b18, b19});
  makeTest(lt(hamburg), {b18, b19}, true);
  makeTest(lt(münchen), {b18, b19, b21});
  makeTest(lt(IntId(100)), {b6, b7, b8, b9, b10, b13, b14, b15, b16, b17, b18});
  makeTest(lt(undef), {});
  makeTest(lt(falseId), {}, true);
  makeTest(lt(trueId), {b2});
  makeTest(lt(referenceDate1), {});
  makeTest(lt(referenceDateEqual), {b26}, true);
  makeTest(lt(referenceDate2), {b26, b27, b28});
  makeTest(lt(BlankNodeId(11)), {b28});
}

//______________________________________________________________________________
// Test LessEqualExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testLessEqualExpressions) {
  makeTest(le(IntId(0)), {b6, b9, b10, b11, b15, b16, b17, b18});
  makeTest(le(IntId(-6)), {b9, b11, b15, b16, b17, b18});
  makeTest(le(IntId(7)), {b6, b7, b9, b10, b11, b13, b14, b15, b16, b17, b18},
           true);
  makeTest(le(IntId(-9)), {b9, b11, b17, b18});
  makeTest(le(DoubleId(-9.131)), {b9, b11, b17, b18});
  makeTest(le(DoubleId(1.1415)), {b6, b9, b10, b11, b15, b16, b17, b18});
  makeTest(le(DoubleId(3.1415)), {b6, b9, b10, b11, b15, b16, b17, b18});
  makeTest(le(DoubleId(-11.99999999999999)), {b17, b18}, true);
  makeTest(le(DoubleId(-14.03)), {b18});
  makeTest(le(LVE("\"Aachen\"", lvc)), {b18});
  makeTest(le(frankfurt), {b18, b19});
  makeTest(le(hamburg), {b18, b19, b21}, true);
  makeTest(le(undef), {});
  makeTest(le(falseId), {b2});
  makeTest(le(trueId), {b2, b4}, true);
  makeTest(le(referenceDateEqual), {b26, b27});
  makeTest(le(BlankNodeId(11)), {b28});
}

//______________________________________________________________________________
// Test GreaterThanExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testGreaterThanExpression) {
  makeTest(gt(DoubleId(5.5375)), {b7, b8, b11, b14, b18});
  makeTest(gt(DoubleId(9.9994)), {b14}, true);
  makeTest(gt(IntId(-5)), {b6, b7, b8, b10, b11, b13, b14, b15});
  makeTest(gt(DoubleId(-5.5375)), {b6, b7, b8, b10, b11, b13, b14, b15}, true);
  makeTest(gt(DoubleId(-6.2499999)), {b6, b7, b8, b10, b11, b13, b14, b15},
           true);
  makeTest(gt(IntId(1)), {b6, b7, b8, b11, b13, b14});
  makeTest(gt(IntId(3)), {b6, b7, b8, b11, b13, b14}, true);
  makeTest(gt(IntId(4)), {b6, b7, b8, b11, b14});
  makeTest(gt(IntId(-4)), {b6, b7, b8, b11, b13, b14, b15});
  makeTest(gt(IntId(33)), {});
  makeTest(gt(stuttgart), {b26});
  makeTest(gt(hamburg), {b21, b26}, true);
  makeTest(gt(berlin), {b19, b21, b26});
  makeTest(gt(undef), {}, true);
  makeTest(gt(falseId), {b4}, true);
  makeTest(gt(trueId), {});
  makeTest(gt(referenceDateEqual), {b28});
  makeTest(gt(referenceDate1), {b26, b27, bLastIncomplete}, true);
  makeTest(gt(referenceDate2), {bLastIncomplete}, true);
}

// Test the relational expressions on blocks that span the boundary between
// non-negative and negative numbers (`negIntBlocks` and `negDoubleBlocks`).
TEST_F(PrefilterExpressionOnMetadataTest, testNegativeNumberBoundaryBlocks) {
  // Bounds above the largest value of `bNegInt2`. The relevant `ValueId`
  // range is empty (it starts and ends at the last ID of `bNegInt3`), but
  // `bNegInt3` may contain matching values and has to be returned.
  makeTestNegativeBoundary(gt(IntId(63000)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(ge(IntId(63000)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(gt(DoubleId(63000.5)), negIntBlocks, {bNegInt3});

  // Bounds inside `bNegInt2` select that block as well.
  makeTestNegativeBoundary(gt(IntId(62800)), negIntBlocks,
                           {bNegInt2, bNegInt3});
  makeTestNegativeBoundary(gt(IntId(50)), negIntBlocks, {bNegInt2, bNegInt3});

  // Negative bounds: `bNegInt3` holds the `Int`s <= -10, `bNegInt4` the
  // `Int`s from -10 to -1.
  makeTestNegativeBoundary(lt(IntId(-20)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(le(IntId(-20)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(lt(IntId(-10)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(lt(IntId(0)), negIntBlocks, {bNegInt3, bNegInt4});
  makeTestNegativeBoundary(lt(IntId(-5)), negIntBlocks, {bNegInt3, bNegInt4});

  // Equality and inequality on the boundary block.
  makeTestNegativeBoundary(eq(IntId(70000)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(eq(IntId(-20)), negIntBlocks, {bNegInt3});
  makeTestNegativeBoundary(neq(IntId(70000)), negIntBlocks,
                           {bNegInt1, bNegInt2, bNegInt3, bNegInt4});

  // The same for `Double`s, where the negative values are ordered from -0.0
  // downwards: `bNegDouble3` holds the `Double`s > 61.0 and those in
  // [-1.0, -0.0], `bNegDouble4` those from -1.0 down to -3.0.
  makeTestNegativeBoundary(gt(DoubleId(70.0)), negDoubleBlocks, {bNegDouble3});
  makeTestNegativeBoundary(ge(IntId(70)), negDoubleBlocks, {bNegDouble3});
  makeTestNegativeBoundary(gt(DoubleId(60.5)), negDoubleBlocks, {bNegDouble3});
  makeTestNegativeBoundary(gt(DoubleId(59.0)), negDoubleBlocks,
                           {bNegDouble2, bNegDouble3});
  makeTestNegativeBoundary(lt(DoubleId(-0.5)), negDoubleBlocks,
                           {bNegDouble3, bNegDouble4});
  makeTestNegativeBoundary(lt(DoubleId(-2.0)), negDoubleBlocks, {bNegDouble4});
  makeTestNegativeBoundary(lt(DoubleId(-4.0)), negDoubleBlocks, {});
  makeTestNegativeBoundary(eq(DoubleId(70.0)), negDoubleBlocks, {bNegDouble3});
}

// Test the prefiltering of blocks of booleans, some of which are written as "0"
// and "1" and are therefore sorted after `false` and `true` (see issue #4052).
TEST_F(PrefilterExpressionOnMetadataTest, testZeroOrOneBooleans) {
  // The blocks must be valid input for the prefilter, which is only checked
  // with expensive checks enabled.
  EXPECT_NO_THROW(
      CompressedRelationReader::ScanSpecAndBlocks::checkBlockMetadataInvariant(
          boolBlocks, 2));
  // The blocks that may contain values equal to `false` and `true`.
  auto falseBlocks = [this] {
    return std::vector<CompressedBlockMetadata>{bBool1, bBool3};
  };
  auto trueBlocks = [this] {
    return std::vector<CompressedBlockMetadata>{bBool2, bBool3, bBool4};
  };
  makeTestNegativeBoundary(eq(falseId), boolBlocks, falseBlocks());
  makeTestNegativeBoundary(eq(zeroId), boolBlocks, falseBlocks());
  makeTestNegativeBoundary(lt(trueId), boolBlocks, falseBlocks());
  makeTestNegativeBoundary(neq(trueId), boolBlocks, falseBlocks());
  makeTestNegativeBoundary(eq(trueId), boolBlocks, trueBlocks());
  makeTestNegativeBoundary(eq(oneId), boolBlocks, trueBlocks());
  makeTestNegativeBoundary(gt(falseId), boolBlocks, trueBlocks());
  makeTestNegativeBoundary(neq(falseId), boolBlocks, trueBlocks());

  // `NOT IN` prefilters the complement of `=`. The adjacent ranges for `=` in
  // the two parts of a block must not be merged, the block may contain the
  // other boolean. With fewer than three blocks, all blocks are returned.
  makeTestNegativeBoundary(inExpr({trueId}, true),
                           {bBool1, bBool2, bBoolTrueToOne},
                           {bBool1, bBoolTrueToOne});
  makeTestNegativeBoundary(inExpr({falseId}, true),
                           {bBool1, bBoolFalseToZero, bBoolOnes},
                           {bBoolFalseToZero, bBoolOnes});

  // `!(?b NOT IN (true))` is `?b IN (true)`.
  makeTestNegativeBoundary(notExpr(inExpr({trueId}, true)), boolBlocks,
                           trueBlocks());
  makeTestNegativeBoundary(notExpr(inExpr({falseId}, true)), boolBlocks,
                           falseBlocks());
}

// Test the prefiltering of blocks of doubles where `NaN` is the first or the
// last value of a block. `NaN` is sorted between the positive and the negative
// numbers.
TEST_F(PrefilterExpressionOnMetadataTest, testNaNAtBlockBoundary) {
  // Four blocks of doubles: only non-negative numbers, from a positive number
  // to `NaN`, from `NaN` to a negative number (may contain `-0.0`), and only
  // negative numbers.
  const Id nan = DoubleId(std::numeric_limits<double>::quiet_NaN());
  const CompressedBlockMetadata bPositive =
      makeBlock(DoubleId(0.0), DoubleId(1.0));
  const CompressedBlockMetadata bPositiveToNaN = makeBlock(DoubleId(2.0), nan);
  const CompressedBlockMetadata bNaNToNegative = makeBlock(nan, DoubleId(-0.5));
  const CompressedBlockMetadata bNegative =
      makeBlock(DoubleId(-1.0), DoubleId(-2.0));

  // `NaN` is the last value of a block.
  const std::vector<CompressedBlockMetadata> nanLast = {
      bPositive, bPositiveToNaN, bNegative};
  makeTestNegativeBoundary(gt(DoubleId(0.0)), nanLast,
                           {bPositive, bPositiveToNaN});
  makeTestNegativeBoundary(ge(DoubleId(0.0)), nanLast,
                           {bPositive, bPositiveToNaN});
  makeTestNegativeBoundary(neq(DoubleId(0.0)), nanLast,
                           {bPositive, bPositiveToNaN, bNegative});
  makeTestNegativeBoundary(lt(DoubleId(0.0)), nanLast, {bNegative});

  // `NaN` is the first value of a block. That block may contain `-0.0`, which
  // is equal to zero.
  const std::vector<CompressedBlockMetadata> nanFirst = {
      bPositive, bNaNToNegative, bNegative};
  makeTestNegativeBoundary(gt(DoubleId(0.0)), nanFirst, {bPositive});
  makeTestNegativeBoundary(ge(DoubleId(0.0)), nanFirst,
                           {bPositive, bNaNToNegative});
  makeTestNegativeBoundary(neq(DoubleId(0.0)), nanFirst,
                           {bPositive, bNaNToNegative, bNegative});
  makeTestNegativeBoundary(lt(DoubleId(0.0)), nanFirst,
                           {bNaNToNegative, bNegative});
}

// Test that `NOT IN (0)` keeps a block from `0.0` to `-0.0`. Its first and its
// last ID are both equal to zero, but the positive numbers are sorted between
// them.
TEST_F(PrefilterExpressionOnMetadataTest,
       testNotInForBlockFromZeroToMinusZero) {
  // Three blocks of doubles, in this order: only `0.0`, from `0.0` to `-0.0`
  // (may contain positive numbers), and only negative numbers.
  const CompressedBlockMetadata bZeros =
      makeBlock(DoubleId(0.0), DoubleId(0.0));
  const CompressedBlockMetadata bZeroToMinusZero =
      makeBlock(DoubleId(0.0), DoubleId(-0.0));
  const CompressedBlockMetadata bNegative =
      makeBlock(DoubleId(-1.5), DoubleId(-2.5));
  const std::vector<CompressedBlockMetadata> zeroBlocks = {
      bZeros, bZeroToMinusZero, bNegative};

  // The two ranges for `= 0` (one for `0.0`, one for `-0.0`) are adjacent in
  // the middle block and must not be merged.
  makeTestNegativeBoundary(inExpr({DoubleId(0.0)}, true), zeroBlocks,
                           {bZeroToMinusZero, bNegative});
  makeTestNegativeBoundary(inExpr({IntId(0)}, true), zeroBlocks,
                           {bZeroToMinusZero, bNegative});
}

//______________________________________________________________________________
// Test GreaterEqualExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testGreaterEqualExpression) {
  makeTest(ge(IntId(0)), {b6, b7, b8, b11, b13, b14});
  makeTest(ge(IntId(8)), {b8, b11, b14});
  makeTest(ge(DoubleId(9.98)), {b11, b14}, true);
  makeTest(ge(IntId(-3)), {b6, b7, b8, b11, b13, b14, b15}, true);
  makeTest(ge(IntId(-10)), {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16});
  makeTest(ge(DoubleId(-3.1415)), {b6, b7, b8, b11, b13, b14, b15});
  makeTest(ge(DoubleId(-4.000001)), {b6, b7, b8, b10, b11, b13, b14, b15});
  makeTest(ge(DoubleId(10.000)), {b11, b14});
  makeTest(ge(DoubleId(-15.22)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(ge(DoubleId(7.999999)), {b8, b11, b14});
  makeTest(ge(DoubleId(10.0001)), {});
  makeTest(ge(hamburg), {b18, b19, b21, b26}, true);
  makeTest(ge(düsseldorf), {b18, b19, b21, b26});
  makeTest(ge(münchen), {b18, b21, b26});
  makeTest(ge(undef), {}, true);
  makeTest(ge(falseId), {b2, b4}, true);
  makeTest(ge(trueId), {b4});
  makeTest(ge(referenceDateEqual), {b27, b28});
}

//______________________________________________________________________________
// Test EqualExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testEqualExpression) {
  makeTest(eq(IntId(0)), {b4, b6, b11});
  makeTest(eq(IntId(5)), {b6, b7, b11, b14}, true);
  makeTest(eq(IntId(22)), {});
  makeTest(eq(IntId(-10)), {b9, b11, b18});
  makeTest(eq(DoubleId(-6.25)), {b15, b16});
  makeTest(eq(IntId(-11)), {b17}, true);
  makeTest(eq(DoubleId(-14.02)), {b18});
  makeTest(eq(DoubleId(-0.001)), {b11});
  makeTest(eq(DoubleId(0)), {b4, b6, b11}, true);
  makeTest(eq(IntId(2)), {b6, b11}, true);
  makeTest(eq(DoubleId(5.5)), {b7, b11, b14});
  makeTest(eq(DoubleId(1.5)), {b6, b11});
  makeTest(eq(berlin), {b18});
  makeTest(eq(hamburg), {b18, b19, b21}, true);
  makeTest(eq(frankfurt), {b18, b19});
  makeTest(eq(köln), {b18, b21});
  makeTest(eq(IntId(-4)), {b10, b11, b15}, true);
  makeTest(eq(trueId), {b4});
  makeTest(eq(referenceDate1), {b26});
  makeTest(eq(referenceDateEqual), {b27}, true);
  makeTest(eq(referenceDate2), {});
}

//______________________________________________________________________________
// Test NotEqualExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testNotEqualExpression) {
  makeTest(neq(DoubleId(0.00)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18}, true);
  makeTest(neq(IntId(-4)), {b6, b7, b8, b9, b11, b13, b14, b15, b16, b17, b18});
  makeTest(neq(DoubleId(0.001)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18}, true);
  makeTest(neq(IntId(2)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(neq(DoubleId(-6.2500)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(neq(IntId(5)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18}, true);
  makeTest(neq(DoubleId(-101.23)),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18}, true);
  makeTest(neq(augsburg), {b19, b21, b26});
  makeTest(neq(berlin), {b18, b19, b21, b26}, true);
  makeTest(neq(hamburg), {b18, b19, b21, b26});
  makeTest(neq(münchen), {b18, b19, b21, b26});
  makeTest(neq(undef), {});
  makeTest(neq(falseId), {b4}, true);
  makeTest(neq(referenceDateEqual), {b26, b28});
  makeTest(neq(referenceDate1), {b26, b27, b28});
}

// Test PrefixRegex Expression
//______________________________________________________________________________
TEST_F(PrefilterExpressionOnMetadataTest, testPrefixRegexExpression) {
  // `isNegated_ = false`
  makeTestPrefixRegex(
      prefixRegex(L("B"), false),
      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest});
  makeTestPrefixRegex(
      prefixRegex(L("Be"), false),
      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Ber"), false),
                      {b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Düssel"), false), {b3RegexTest});
  makeTestPrefixRegex(prefixRegex(L("H"), false),
                      {b4RegexTest, b5RegexTest, b6RegexTest, b7RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Ham"), false),
                      {b4RegexTest, b5RegexTest, b6RegexTest, b7RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Hambu"), false),
                      {b5RegexTest, b6RegexTest, b7RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Hamburg Alt"), false),
                      {b6RegexTest, b7RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Hamburg Altona"), false),
                      {b6RegexTest, b7RegexTest});
  makeTestPrefixRegex(prefixRegex(L("No Prefix"), false), {});
  makeTestPrefixRegex(prefixRegex(L(""), false),
                      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest,
                       b3RegexTest, b4RegexTest, b5RegexTest, b6RegexTest,
                       b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Stutt"), false),
                      {b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Stuttgart"), false),
                      {b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Stuttgart-Zuffen"), false),
                      {b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Wolfs"), false),
                      {b9RegexTest, b10RegexTest});

  // Case-insensitive: the prefix is shortened to the part whose case variants
  // lie in the same ranges (see `getLongestPrefixWithCaseInvariantSortKey`).
  // For "en_US", this is all of "Ham", but nothing of a prefix that starts
  // with "ι" (U+0345 is a case variant of it), which then keeps all blocks
  // (unlike the empty prefix above, also the ones without literals).
  makeTestPrefixRegex(prefixRegex(L("Ham"), false, true),
                      {b4RegexTest, b5RegexTest, b6RegexTest, b7RegexTest});
  makeTestPrefixRegex(
      prefixRegex(L("\xce\xb9Ham"), false, true),
      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest,
       b4RegexTest, b5RegexTest, b6RegexTest, b7RegexTest, b8RegexTest,
       b9RegexTest, b10RegexTest, b11RegexTest});

  // test `mirrored_ = false` and `isNegated_ = true`
  makeTestPrefixRegex(
      prefixRegex(L("H"), true),
      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest,
       b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(
      prefixRegex(L("Be"), true),
      {bRegexTest, b3RegexTest, b4RegexTest, b5RegexTest, b6RegexTest,
       b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(
      prefixRegex(L("Ham"), true),
      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest,
       b4RegexTest, b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Stuttgart"), true),
                      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest,
                       b3RegexTest, b4RegexTest, b5RegexTest, b6RegexTest,
                       b7RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(
      prefixRegex(L("Hamb"), true),
      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest, b3RegexTest,
       b4RegexTest, b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Hamburg Al"), true),
                      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest,
                       b3RegexTest, b4RegexTest, b5RegexTest, b6RegexTest,
                       b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Hamburg Altona"), true),
                      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest,
                       b3RegexTest, b4RegexTest, b5RegexTest, b6RegexTest,
                       b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
  makeTestPrefixRegex(prefixRegex(L("Stuttgart-Zu"), true),
                      {bRegexTest, b0RegexTest, b1RegexTest, b2RegexTest,
                       b3RegexTest, b4RegexTest, b5RegexTest, b6RegexTest,
                       b7RegexTest, b8RegexTest, b9RegexTest, b10RegexTest});
}

// Test that a prefix in a different case selects the same blocks: the range of
// the prefix is computed on the PRIMARY level of the collation, where strings
// that differ only in case are equal. `REGEX` relies on this when it drops the
// `i` flag before deriving the prefix (see `getConstantRegexForPrefiltering`).
TEST_F(PrefilterExpressionOnMetadataTest, prefixRegexPrefixRangesIgnoreCase) {
  // The vocabulary of the test index contains "Berlin", "Düsseldorf",
  // "Hamburg (Altona)", "Stuttgart" and similar values.
  for (const auto& [prefix, sameIgnoringCase] :
       std::vector<std::pair<std::string, std::string>>{
           {"Ber", "ber"},
           {"Ber", "BER"},
           {"Hamburg Alt", "hamburg alt"},
           {"Düssel", "düssel"}}) {
    ASSERT_EQ(toVec(prefixRegex(L(prefix), false)
                        ->evaluate(indexImpl, blocksRegexTest, 2)),
              toVec(prefixRegex(L(sameIgnoringCase), false)
                        ->evaluate(indexImpl, blocksRegexTest, 2)));
  }
}

// Test IsDatatype Expressions
//______________________________________________________________________________
TEST_F(PrefilterExpressionOnMetadataTest, testIsDatatypeExpression) {
  // Test isLiteral
  // Blocks b18 - b22 contain arbitrary LITERAL values. The other blocks contain
  // inlined literals like int, float, bool, date and point.
  makeTestIsDatatype(isLit(),
                     {b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13, b14,
                      b15, b16, b17, b18, b19, b21, b22, b25, b27, b28},
                     true);
  // Block b18GapiriAndLiteral contains possibly hidden literal values.
  // Remark: b28 is a block holding mixed datatypes, this block should also be
  // returned with the current implementation of getSetDifference (see
  // PrefilterExpressionIndex.cpp).
  makeTestIsDatatype(isLit(), {b16, b17, b18GapIriAndLiteral, b27, b28}, false,
                     {b16, b17, b18GapIriAndLiteral, b27, b28});
  makeTestIsDatatype(isLit(), {b18GapIriAndLiteral}, false,
                     {b18GapIriAndLiteral});
  makeTestIsDatatype(isLit(), {b18GapIriAndLiteral, b28}, false,
                     {b18GapIriAndLiteral, b28});
  makeTestIsDatatype(isLit(), {b14, b15, b16, b18GapIriAndLiteral}, false,
                     {b14, b15, b16, b18GapIriAndLiteral});
  // Test inlined literals
  makeTestIsDatatype(isLit(), {b6, b7}, false, {b1, b6, b7});
  makeTestIsDatatype(isLit(), {b16, b13}, false, {b16, b13});
  makeTestIsDatatype(isLit(), {b27}, false, {b27});

  // Test isIri
  // Blocks b22 - b25 contain IRI values.
  makeTestIsDatatype(isIri(), {b22, b23, b24, b25}, true);
  makeTestIsDatatype(isIri(), {b18GapIriAndLiteral}, false,
                     {b18GapIriAndLiteral});
  makeTestIsDatatype(isIri(), {b18GapIriAndLiteral}, false,
                     {b17, b18GapIriAndLiteral, b27});

  // Test isNum
  // Blocks b4 - b18 contain numeric values.
  makeTestIsDatatype(
      isNum(), {b4, b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18},
      true);
  // Test case with b4GapNumeric. b4GapNumeric contains potentially hidden
  // numeric values (Its bounding ValueIds are not of type INT or DOUBLE).
  makeTestIsDatatype(isNum(), {b4GapNumeric}, false, {b4GapNumeric});
  makeTestIsDatatype(isNum(), {b2, b4GapNumeric, b28}, false,
                     {b1, b2, b4GapNumeric, b27, b28});
  makeTestIsDatatype(isNum(), {b4GapNumeric, b25, b28}, false,
                     {b4GapNumeric, b25, b27, b28});
  makeTestIsDatatype(isNum(), {b2, b4GapNumeric}, false, {b2, b4GapNumeric});
  makeTestIsDatatype(isNum(), {b2}, false, {b1, b2, b19, b21, b22, b23, b24});
  makeTestIsDatatype(isNum(), {b2, b18}, false,
                     {b1, b2, b18, b19, b21, b22, b23, b24});

  // Test isBlank
  makeTestIsDatatype(isBlank(), {b28}, true);

  // Test implicitly the complementing procedure defined in
  // PrefilterExpressionIndex.cpp.

  // Test !isBlank.
  // All blocks are relevant given that even b28 is partially relevant here.
  makeTestIsDatatype(
      notExpr(isBlank()),
      std::vector<CompressedBlockMetadata>(allTestBlocksIsDatatype), false);

  // Test !isNum
  makeTestIsDatatype(notExpr(isNum()), {b1, b2, b4GapNumeric, b25, b27, b28},
                     false, {b1, b2, b4GapNumeric, b25, b27, b28});
  makeTestIsDatatype(notExpr(isNum()), {b4GapNumeric, b25, b27, b28}, false,
                     {b4GapNumeric, b25, b27, b28});
  makeTestIsDatatype(notExpr(isNum()), {b1, b2, b4GapNumeric}, false,
                     {b1, b2, b4GapNumeric});

  // Test !isLiteral
  // Blocks b19 - b21 contain only IRI related Ids (not contained in expected)
  makeTestIsDatatype(notExpr(isLit()), {b1, b2, b22, b23, b24, b25, b28}, true);
  // b18GapIriAndLiteral should be considered relevant when evaluating
  // expression !isLit.
  makeTestIsDatatype(notExpr(isLit()), {b18GapIriAndLiteral}, false,
                     {b18GapIriAndLiteral});
  makeTestIsDatatype(notExpr(isLit()), {b1, b2, b18GapIriAndLiteral}, false,
                     {b1, b2, b17, b18GapIriAndLiteral});
  makeTestIsDatatype(notExpr(isLit()), {b1, b2, b18GapIriAndLiteral, b28},
                     false, {b1, b2, b17, b18GapIriAndLiteral, b27, b28});

  // Test !isIri
  // Blocks b23 - b24 contain only IRI related Ids (not contained in expected)
  makeTestIsDatatype(notExpr(isIri()),
                     {b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13, b14,
                      b15, b16, b17, b18, b19, b21, b22, b25, b27, b28},
                     true);
  makeTestIsDatatype(notExpr(isIri()), {b18GapIriAndLiteral}, false,
                     {b18GapIriAndLiteral});
  makeTestIsDatatype(notExpr(isIri()), {b1, b2, b17, b18GapIriAndLiteral},
                     false, {b1, b2, b17, b18GapIriAndLiteral});
  makeTestIsDatatype(notExpr(isIri()), {b18GapIriAndLiteral, b27, b28}, false,
                     {b18GapIriAndLiteral, b27, b28});
}

// Test that `isLiteral` and `isIri` treat the words that a split vocabulary
// keeps apart from its first underlying vocabulary (for example, the WKT
// literals of a geo-split vocabulary) as literals.
TEST_F(PrefilterExpressionOnMetadataTest, isLiteralAndIsIriWithSplitOffWords) {
  // Two blocks of plain literals, two blocks of IRIs, and two blocks of
  // split-off words, whose `Id`s have a marker bit and are larger than those
  // of the IRIs.
  auto splitOffId = [](uint64_t i) {
    return VocabId(
        (uint64_t{1} << PolymorphicVocabulary::splitVocabularyMarkerShift) | i);
  };
  const CompressedBlockMetadata bSplitOff1 =
      makeBlock(splitOffId(0), splitOffId(1));
  const CompressedBlockMetadata bSplitOff2 =
      makeBlock(splitOffId(2), splitOffId(3));
  const std::vector<CompressedBlockMetadata> input = {
      b19, b21, b23, b24, bSplitOff1, bSplitOff2};
  const std::vector<CompressedBlockMetadata> literals = {b19, b21, bSplitOff1,
                                                         bSplitOff2};
  const std::vector<CompressedBlockMetadata> iris = {b23, b24};

  // `isLiteral` and `!isIri` keep exactly the blocks of the literals.
  EXPECT_EQ(toVec(isLit()->evaluate(indexImpl, input, 2)), literals);
  EXPECT_EQ(toVec(notExpr(isIri())->evaluate(indexImpl, input, 2)), literals);

  // `isIri` and `!isLiteral` keep exactly the blocks of the IRIs.
  EXPECT_EQ(toVec(isIri()->evaluate(indexImpl, input, 2)), iris);
  EXPECT_EQ(toVec(notExpr(isLit())->evaluate(indexImpl, input, 2)), iris);

  // A block that starts with a plain literal and ends with an IRI and a block
  // that starts with an IRI and ends with a split-off word are kept by all
  // four filters. The blocks after `b19` are created in the order of the
  // input and end with different `Id`s because the block indices and the last
  // triples have to increase strictly.
  const CompressedBlockMetadata bLiteralToIri = makeBlock(idHamburg, idIri1);
  const CompressedBlockMetadata bIris = makeBlock(idIri1, idIri3);
  const CompressedBlockMetadata bIriToSplitOff =
      makeBlock(idIri3, splitOffId(1));
  const CompressedBlockMetadata bSplitOff3 =
      makeBlock(splitOffId(2), splitOffId(3));
  const std::vector<CompressedBlockMetadata> mixedInput = {
      b19, bLiteralToIri, bIris, bIriToSplitOff, bSplitOff3};
  const std::vector<CompressedBlockMetadata> mixedLiterals = {
      b19, bLiteralToIri, bIriToSplitOff, bSplitOff3};
  const std::vector<CompressedBlockMetadata> mixedIris = {bLiteralToIri, bIris,
                                                          bIriToSplitOff};
  EXPECT_EQ(toVec(isLit()->evaluate(indexImpl, mixedInput, 2)), mixedLiterals);
  EXPECT_EQ(toVec(notExpr(isIri())->evaluate(indexImpl, mixedInput, 2)),
            mixedLiterals);
  EXPECT_EQ(toVec(isIri()->evaluate(indexImpl, mixedInput, 2)), mixedIris);
  EXPECT_EQ(toVec(notExpr(isLit())->evaluate(indexImpl, mixedInput, 2)),
            mixedIris);
}

// Regression test for the bug reported by @hannahbast in the review of PR #3069
// (https://github.com/ad-freiburg/qlever/pull/3069): When a
// `FILTER(ql:isIRI(?x))` or `FILTER(ql:isEncodedIri(?x))` is applied to an
// index scan that is sorted by `?x`, blocks that consist entirely of encoded
// IRIs (that is, `ValueId`s of datatype `EncodedVal`) must not be pruned.
// Encoded IRIs are IRIs, so `isIri` has to keep them, and `isEncodedIri`
// selects exactly these blocks. The bug was that both used a prefilter of the
// form `?x >
// <>`, which only covers the `VocabIndex` range and hence incorrectly discarded
// blocks that contain only `EncodedVal` ids (these sort *after* all vocabulary
// IRIs).
//______________________________________________________________________________
TEST_F(PrefilterExpressionOnMetadataTest, isIriAndIsEncodedIriKeepEncodedIris) {
  // Two `EncodedVal` ids that represent encoded IRIs. Their concrete payload is
  // irrelevant for the prefilter; only their datatype and order matter.
  const Id encodedIri1 = Id::makeFromEncodedVal(1);
  const Id encodedIri2 = Id::makeFromEncodedVal(100);
  const Id vocabIri0 = getVocabId("<x0>");
  const Id vocabIri1 = getVocabId("<x1>");
  // Blocks in ascending `ValueId` order over the evaluation column (column 2):
  // numeric < vocabulary IRIs < encoded IRIs. In addition to the "pure" blocks
  // (whose two bounding `ValueId`s have the same datatype), we also add
  // "mixed" blocks whose bounding `ValueId`s have different datatypes. A mixed
  // block might "hide" a matching value of any datatype in between its bounds,
  // so it is conservatively kept by *every* prefilter; in particular it is part
  // of the result of a prefilter as well as of its negation.
  const CompressedBlockMetadata blockInt = makeBlock(IntId(0), IntId(5));
  // A mixed block spanning a numeric literal and a regular vocabulary IRI.
  const CompressedBlockMetadata blockIntAndVocabIri =
      makeBlock(IntId(5), vocabIri0);
  // A block that consists entirely of regular vocabulary IRIs.
  const CompressedBlockMetadata blockVocabIri = makeBlock(vocabIri0, vocabIri1);
  // A mixed block spanning a regular vocabulary IRI and an encoded IRI.
  const CompressedBlockMetadata blockVocabAndEncodedIri =
      makeBlock(vocabIri1, encodedIri1);
  // A block that consists entirely of encoded IRIs.
  const CompressedBlockMetadata blockEncodedIri =
      makeBlock(encodedIri1, encodedIri2);
  const std::vector<CompressedBlockMetadata> blocks = {
      blockInt, blockIntAndVocabIri, blockVocabIri, blockVocabAndEncodedIri,
      blockEncodedIri};

  // `isIri` must keep the regular vocabulary IRI block and the encoded IRI
  // block (before the fix, `blockEncodedIri` was incorrectly pruned), as well
  // as both mixed blocks.
  EXPECT_EQ(toVec(isIri()->evaluate(indexImpl, blocks, 2)),
            (std::vector<CompressedBlockMetadata>{
                blockIntAndVocabIri, blockVocabIri, blockVocabAndEncodedIri,
                blockEncodedIri}));

  // `isEncodedIri` must keep the encoded IRI block and the two mixed blocks,
  // but prune the pure numeric and pure vocabulary IRI blocks. We build the
  // prefilter via the same path as the query engine (from the SPARQL
  // expression), which is where the datatype of the prefilter is chosen. Before
  // the fix, this produced a `> <>` prefilter that kept `blockVocabIri` and
  // pruned `blockEncodedIri`.
  auto isEncodedIriSparqlExpr = sparqlExpression::makeIsEncodedIriExpression(
      std::make_unique<sparqlExpression::VariableExpression>(Variable{"?x"}));
  auto prefilterVec =
      isEncodedIriSparqlExpr->getPrefilterExpressionForMetadata(lvc);
  ASSERT_EQ(prefilterVec.size(), 1u);
  const auto& isEncodedIriPrefilter = prefilterVec.at(0).first;
  EXPECT_EQ(
      toVec(isEncodedIriPrefilter->evaluate(indexImpl, blocks, 2)),
      (std::vector<CompressedBlockMetadata>{
          blockIntAndVocabIri, blockVocabAndEncodedIri, blockEncodedIri}));

  // Negated cases. Negated prefilters are easy to get wrong (they combine the
  // sub-ranges via De Morgan, so a union becomes an intersection), hence we
  // check them explicitly.

  // `!isIri` must prune *both* pure IRI blocks: the regular vocabulary IRI
  // block and the encoded IRI block (encoded IRIs are IRIs, so `!isIri`
  // excludes them too). It keeps the numeric block and, as always, the mixed
  // blocks. Note that `blockIntAndVocabIri` and `blockVocabAndEncodedIri` are
  // part of the result of both `isIri` and `!isIri`.
  EXPECT_EQ(toVec(isIri(true)->evaluate(indexImpl, blocks, 2)),
            (std::vector<CompressedBlockMetadata>{blockInt, blockIntAndVocabIri,
                                                  blockVocabAndEncodedIri}));

  // `!isEncodedIri` must prune only the pure encoded IRI block and keep
  // everything else, in particular the pure vocabulary IRI block and the mixed
  // blocks. Note that `blockIntAndVocabIri` and `blockVocabAndEncodedIri` are
  // part of the result of both `isEncodedIri` and `!isEncodedIri`.
  EXPECT_EQ(toVec(isEncodedIri(true)->evaluate(indexImpl, blocks, 2)),
            (std::vector<CompressedBlockMetadata>{blockInt, blockIntAndVocabIri,
                                                  blockVocabIri,
                                                  blockVocabAndEncodedIri}));
}

// Test InExpression
//______________________________________________________________________________
TEST_F(PrefilterExpressionOnMetadataTest, testIsInExpression) {
  auto date2001 = DateId(DateParser, "2000-01-01");
  // IN
  makeTest(inExpr({}), {});
  makeTest(inExpr({idDüsseldorf}), {b19});
  makeTest(inExpr({idAugsburg, idHamburg}), {b18, b19, b21});
  makeTest(inExpr({falseId, IntId(0), DoubleId(2.5), idStuttgart, date2001}),
           {b2, b4, b6, b11, b27});
  makeTest(inExpr({falseId, IntId(-10), DoubleId(-2.5), idHamburg, date2001}),
           {b2, b9, b11, b15, b19, b21, b27});
  makeTest(
      inExpr({IntId(-100), IntId(-40), IntId(-5), IntId(0), DoubleId(7.5)}),
      {b4, b6, b11, b14, b15});

  // NOT IN (isNegated = true)
  makeTest(inExpr({}, true),
           {b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13,
            b14, b15, b16, b17, b18, b19, b21, b26, b27, b28});
  makeTest(inExpr({idHamburg}, true),
           {b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13,
            b14, b15, b16, b17, b18, b19, b21, b26, b27, b28});
  makeTest(inExpr({idMünchen, idHamburg, idDüsseldorf}, true),
           {b1,  b2,  b4,  b6,  b7,  b8,  b9,  b10, b11, b13,
            b14, b15, b16, b17, b18, b19, b21, b26, b27, b28});
  makeTest(inExpr({DoubleId(0.00), DoubleId(-6.25), IntId(-4)}, true),
           {b1, b2, b4, b6, b7, b8, b9, b11, b13, b14, b15, b16, b17, b18, b19,
            b21, b26, b27, b28});
  makeTest(inExpr({DoubleId(0.00), DoubleId(-6.25), IntId(-4), idHamburg,
                   idDüsseldorf, date2001},
                  true),
           {b1, b2, b4, b6, b7, b8, b9, b11, b13, b14, b15, b16, b17, b18, b19,
            b21, b26, b28});
}

// Test Logical Expressions
//______________________________________________________________________________
// Test AndExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testAndExpression) {
  makeTest(andExpr(ge(düsseldorf), gt(düsseldorf)), {b19, b21, b26});
  makeTest(andExpr(ge(düsseldorf), ge(düsseldorf)), {b19, b21, b26}, true);
  makeTest(andExpr(ge(frankfurt), gt(münchen)), {b26});
  makeTest(andExpr(ge(frankfurt), gt(münchen)), {b26}, true);
  makeTest(andExpr(ge(düsseldorf), lt(hamburg)), {b19}, true);
  makeTest(andExpr(le(augsburg), lt(düsseldorf)), {b18});
  makeTest(andExpr(le(münchen), lt(münchen)), {b18, b19, b21});
  makeTest(andExpr(ge(DoubleId(-6.25)), lt(IntId(-7))), {});
  makeTest(andExpr(gt(DoubleId(-6.25)), lt(DoubleId(-6.25))), {});
  makeTest(andExpr(gt(IntId(0)), lt(IntId(0))), {});
  makeTest(andExpr(gt(IntId(-10)), lt(DoubleId(0))), {b9, b10, b11, b15, b16},
           true);
  makeTest(andExpr(gt(IntId(0)), eq(DoubleId(0))), {b6, b11});
  makeTest(andExpr(ge(IntId(0)), eq(IntId(0))), {b6, b11}, true);
  makeTest(andExpr(gt(DoubleId(-34.23)), ge(DoubleId(15.1))), {}, true);
  makeTest(andExpr(lt(IntId(0)), le(DoubleId(-4))),
           {b9, b10, b11, b15, b16, b17, b18});
  makeTest(andExpr(neq(IntId(0)), neq(IntId(-4))),
           {b6, b7, b8, b9, b11, b13, b14, b15, b16, b17, b18});
  makeTest(andExpr(neq(DoubleId(-3.141)), eq(DoubleId(4.5))),
           {b6, b11, b14, b18}, true);
  makeTest(andExpr(neq(DoubleId(-6.25)), lt(IntId(0))),
           {b9, b10, b11, b15, b16, b17, b18});
  makeTest(andExpr(le(DoubleId(-4)), ge(DoubleId(1))), {});
  makeTest(andExpr(le(DoubleId(-2)), eq(IntId(-3))), {b11, b15});
  makeTest(andExpr(andExpr(le(IntId(10)), gt(DoubleId(0))), eq(undef)), {});
  makeTest(andExpr(gt(referenceDate1), le(IntId(10))), {});
  makeTest(andExpr(gt(IntId(4)), andExpr(gt(DoubleId(8)), lt(IntId(10)))),
           {b8, b14}, true);
  makeTest(andExpr(eq(IntId(0)), andExpr(lt(IntId(-20)), gt(IntId(30)))), {});
  makeTest(andExpr(eq(IntId(0)), andExpr(le(IntId(0)), ge(IntId(0)))),
           {b4, b6, b11});
}

//______________________________________________________________________________
// Test OrExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testOrExpression) {
  makeTest(orExpr(lt(stuttgart), le(augsburg)), {b18, b19, b21});
  makeTest(orExpr(le(augsburg), ge(köln)), {b18, b21, b26});
  makeTest(orExpr(gt(münchen), ge(münchen)), {b21, b26});
  makeTest(orExpr(lt(DoubleId(-5.95)), eq(hamburg)),
           {b9, b15, b16, b17, b18, b19, b21});
  makeTest(orExpr(eq(DoubleId(0)), neq(hamburg)), {b6, b11, b18, b19, b21},
           true);
  makeTest(orExpr(eq(DoubleId(0)), eq(DoubleId(-6.25))),
           {b6, b11, b15, b16, b18}, true);
  makeTest(orExpr(gt(undef), le(IntId(-6))), {b9, b15, b16, b17, b18});
  makeTest(orExpr(le(trueId), gt(referenceDate1)), {b2, b4, b26, b27, b28});
  makeTest(orExpr(eq(IntId(0)), orExpr(lt(IntId(-10)), gt(IntId(8)))),
           {b6, b8, b11, b14, b17, b18}, true);
  makeTest(orExpr(gt(referenceDate2), eq(trueId)), {b4});
  makeTest(orExpr(eq(münchen), orExpr(lt(augsburg), gt(stuttgart))), {b21, b26},
           true);
  makeTest(orExpr(eq(undef), gt(referenceDateEqual)), {b28});
  makeTest(orExpr(gt(IntId(8)), gt(DoubleId(22.1))), {b8, b14});
  makeTest(orExpr(lt(DoubleId(-8.25)), le(IntId(-10))), {b9, b17, b18}, true);
  makeTest(orExpr(eq(IntId(0)), neq(DoubleId(0.25))),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(orExpr(gt(referenceDate1), orExpr(gt(trueId), eq(IntId(0)))),
           {b4, b6, b11, b26, b27, b28});
  makeTest(orExpr(gt(DoubleId(-6.25)), lt(DoubleId(-6.25))),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(orExpr(orExpr(eq(IntId(0)), eq(IntId(5))),
                  orExpr(eq(DoubleId(-6.25)), lt(DoubleId(-12)))),
           {b4, b6, b7, b11, b14, b15, b16, b18});
  makeTest(orExpr(le(trueId), gt(falseId)), {b2, b4}, true);
  makeTest(orExpr(eq(augsburg), eq(DoubleId(0.25))), {b6, b11, b18}, true);
}

//______________________________________________________________________________
// Test NotExpression
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest, testNotExpression) {
  makeTest(notExpr(eq(berlin)), {b18, b19, b21, b26}, true);
  makeTest(notExpr(eq(hamburg)), {b18, b19, b21, b26});
  makeTest(notExpr(neq(hamburg)), {b19, b21}, true);
  makeTest(notExpr(gt(berlin)), {b18});
  makeTest(notExpr(lt(DoubleId(-14.01))),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(notExpr(ge(DoubleId(-14.01))), {b18});
  makeTest(notExpr(gt(DoubleId(-4.00))), {b9, b10, b11, b15, b16, b17, b18},
           true);
  makeTest(notExpr(ge(DoubleId(-24.4))), {b18});
  makeTest(notExpr(gt(referenceDate2)), {b26, b27});
  makeTest(notExpr(le(trueId)), {});
  makeTest(notExpr(le(IntId(0))), {b6, b7, b8, b11, b13, b14}, true);
  makeTest(notExpr(gt(undef)), {});
  makeTest(notExpr(eq(DoubleId(-6.25))),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(notExpr(neq(DoubleId(4))), {b6, b11, b13, b14, b18});
  makeTest(notExpr(gt(DoubleId(0))), {b4, b6, b9, b10, b11, b15, b16, b17, b18},
           true);
  makeTest(notExpr(notExpr(eq(IntId(0)))), {b4, b6, b11}, true);
  makeTest(notExpr(notExpr(neq(DoubleId(-6.25)))),
           {b4, b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(notExpr(notExpr(lt(düsseldorf))), {b18});
  makeTest(notExpr(notExpr(ge(DoubleId(3.99)))), {b6, b7, b8, b11, b13, b14},
           true);
  makeTest(notExpr(andExpr(le(IntId(0)), ge(IntId(0)))),
           {b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(notExpr(andExpr(neq(IntId(-10)), neq(DoubleId(-14.02)))), {b9, b18});
  makeTest(notExpr(andExpr(gt(IntId(10)), ge(DoubleId(-6.25)))),
           {b4, b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(notExpr(andExpr(lt(DoubleId(-7)), ge(IntId(6)))),
           {b4, b6, b7, b8, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(notExpr(orExpr(le(IntId(0)), ge(DoubleId(6)))),
           {b6, b7, b11, b13, b14}, true);
  makeTest(notExpr(orExpr(ge(DoubleId(0)), gt(IntId(-10)))),
           {b9, b11, b17, b18}, true);
  makeTest(notExpr(orExpr(lt(düsseldorf), gt(düsseldorf))), {b19});
  makeTest(notExpr(orExpr(lt(DoubleId(-4)), gt(IntId(-4)))), {b10, b11, b15},
           true);
  makeTest(notExpr(orExpr(gt(IntId(-42)), ge(augsburg))), {b11}, true);
  makeTest(notExpr(orExpr(ge(hamburg), gt(köln))), {b18, b19});
}

//______________________________________________________________________________
// Test PrefilterExpressions mixed
// Note: the `makeTest` function automatically adds the blocks with mixed
// datatypes to the expected result.
TEST_F(PrefilterExpressionOnMetadataTest,
       testGeneralPrefilterExprCombinations) {
  makeTest(andExpr(notExpr(gt(DoubleId(-14.01))), lt(IntId(0))), {b18});
  makeTest(
      orExpr(andExpr(gt(DoubleId(8.25)), le(IntId(10))), eq(DoubleId(-6.25))),
      {b8, b14, b15, b16}, true);
  makeTest(
      orExpr(andExpr(gt(DoubleId(8.25)), le(IntId(10))), lt(DoubleId(-6.25))),
      {b8, b9, b14, b16, b17, b18});
  makeTest(andExpr(orExpr(ge(trueId), le(falseId)), eq(referenceDate1)), {});
  makeTest(andExpr(eq(IntId(0)), orExpr(lt(IntId(-11)), le(IntId(-12)))), {},
           true);
  makeTest(
      andExpr(eq(DoubleId(-4)), orExpr(gt(IntId(-4)), lt(DoubleId(-1.25)))),
      {b10, b11, b15});
  makeTest(orExpr(notExpr(andExpr(lt(IntId(10)), gt(IntId(5)))), eq(IntId(0))),
           {b4, b6, b7, b9, b10, b11, b13, b14, b15, b16, b17, b18});
  makeTest(andExpr(orExpr(gt(köln), le(berlin)), gt(DoubleId(7.25))), {}, true);
  makeTest(andExpr(lt(falseId), orExpr(lt(IntId(10)), gt(DoubleId(17.25)))),
           {});
  makeTest(orExpr(andExpr(gt(köln), ge(münchen)), gt(DoubleId(7.25))),
           {b8, b14, b18, b21, b26});
  makeTest(orExpr(eq(trueId), andExpr(gt(referenceDate1), lt(referenceDate2))),
           {b4, b26, b27}, true);
}

//______________________________________________________________________________
// Test PrefilterExpression explicitly on date related values (Date-ValueId)
TEST_F(PrefilterExpressionOnMetadataTest, testRelationalPrefilteringDates) {
  makeTestDate(
      gt(makeIdForDate(2000, 1, 2)),
      {b5Date, b6Date, b7Date, b8Date, b9Date, b10Date, b11Date, b12Date});
  makeTestDate(
      andExpr(gt(makeIdForDate(2000, 1, 2)), lt(makeIdForDate(2040, 0, 0))),
      {b5Date, b6Date, b7Date});
  makeTestDate(ge(makeIdForDate(2000, 1, 2)),
               {b4Date, b5Date, b6Date, b7Date, b8Date, b9Date, b10Date,
                b11Date, b12Date});
  makeTestDate(neq(makeIdForLYearDate(12000)),
               {b1Date, b2Date, b3Date, b4Date, b5Date, b6Date, b7Date, b8Date,
                b9Date, b10Date, b11Date, b12Date});
  makeTestDate(gt(makeIdForLYearDate(12000)), {b12Date});
  makeTestDate(lt(makeIdForLYearDate(12000)),
               {b1Date, b2Date, b3Date, b4Date, b5Date, b6Date, b7Date, b8Date,
                b9Date, b10Date, b11Date});
  makeTestDate(le(makeIdForDate(2027, 0, 1)),
               {b1Date, b2Date, b3Date, b4Date, b5Date, b6Date, b7Date});
  makeTestDate(orExpr(gt(makeIdForDate(2030, 6, 5, 14, 15, 30)),
                      le(makeIdForLYearDate(-16100))),
               {b1Date, b2Date, b8Date, b9Date, b10Date, b11Date, b12Date});
}

//______________________________________________________________________________
// Test that correct errors are thrown for invalid input (condition). The check
// is only run when the expensive checks are enabled.
TEST_F(PrefilterExpressionOnMetadataTest, testInputConditionCheck) {
  if constexpr (!ad_utility::areExpensiveChecksEnabled) {
    GTEST_SKIP() << "The input condition check is an expensive check";
  }
  makeTestErrorCheck(le(IntId(5)), blocksWithDuplicate1,
                     "Found block metadata duplicates");
  makeTestErrorCheck(andExpr(gt(VocabId(10)), le(VocabId(20))),
                     blocksWithDuplicate2, "Found block metadata duplicates");
  makeTestErrorCheck(gt(DoubleId(2)), blocksInvalidOrder1,
                     "Found block metadata order violation");
  makeTestErrorCheck(andExpr(gt(VocabId(10)), le(VocabId(20))),
                     blocksInvalidOrder2,
                     "Found block metadata order violation");
  makeTestErrorCheck(
      gt(DoubleId(2)), blocksInconsistent1,
      "The following First Block contains non-constant column values", 1);
  makeTestErrorCheck(gt(DoubleId(2)), blocksInconsistent2,
                     " Found column inconsistency between two blocks", 2);
}

//______________________________________________________________________________
// Test the (full) invariant check of `ScanSpecAndBlocks` constructor.
TEST_F(PrefilterExpressionOnMetadataTest,
       testScanSpecAndBlocksConstructionFromPrefilteredBlocks) {
  auto blockRanges = gt(IntId(0))->evaluate(indexImpl, blocks, 2);
  ASSERT_NO_THROW(CompressedRelationReader::ScanSpecAndBlocks(
      ScanSpecification{VocabId10, DoubleId33, std::nullopt}, blockRanges));
  ASSERT_NO_THROW(CompressedRelationReader::ScanSpecAndBlocks(
      ScanSpecification{VocabId10, std::nullopt, std::nullopt}, blockRanges));
  ASSERT_NO_THROW(CompressedRelationReader::ScanSpecAndBlocks(
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      blockRanges));
  ASSERT_TRUE(blockRanges.size() > 1);
  blockRanges.push_back(blockRanges.at(0));
  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    EXPECT_ANY_THROW(CompressedRelationReader::ScanSpecAndBlocks(
        ScanSpecification{VocabId10, DoubleId33, DoubleId33}, blockRanges));
  }
}

// Test the prefilter of `STRSTARTS` for prefixes that end with the start of a
// contraction of the collation (see `getPrefixesCoveringExtensions`). Each
// block holds a single word, so the result shows exactly which words the
// prefilter keeps: all words that start with the prefix, and a few others that
// lie in the same ranges of the `PRIMARY` level.
TEST_F(PrefilterExpressionOnMetadataTest, testPrefixRegexWithContractions) {
  // Words in Latin, Thai, Cyrillic, and Arabic script, some of which start
  // with a contraction.
  std::vector<std::string> words{"a",   "z",  "ก",  "กข", "เก", "เข", "ข",
                                 "ขเก", "ขเ", "и",  "иб", "й",  "йа", "к",
                                 "ا",   "اب", "آب", "ب",  "بِ"};

  // An index with one triple per word. The IRIs are encoded in their `Id`s, so
  // the vocabulary ends with the last word.
  std::string turtle;
  for (size_t i = 0; i < words.size(); ++i) {
    absl::StrAppend(&turtle, "<http://ex/", i + 1, "> <http://ex/0> \"",
                    words[i], "\" .\n");
  }
  ad_utility::testing::TestIndexConfig config{turtle};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://ex/"};
  config.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
  auto* qec = ad_utility::testing::getQec(std::move(config));

  // One block per word, in the order of the `Id`s of the words.
  auto getId = ad_utility::testing::makeGetId(qec->getIndex());
  std::vector<std::pair<Id, std::string>> idsAndWords;
  for (const auto& word : words) {
    idsAndWords.emplace_back(getId(absl::StrCat("\"", word, "\"")), word);
  }
  ql::ranges::sort(idsAndWords);
  std::vector<CompressedBlockMetadata> blocks;
  for (const auto& [id, word] : idsAndWords) {
    blocks.push_back(makeBlock(id, id));
  }

  // Return the words of the blocks that the prefilter for the `prefix` keeps.
  auto keptWords = [&](std::string_view prefix, bool isNegated = false) {
    std::vector<std::string> result;
    for (const auto& block :
         toVec(prefixRegex(L(prefix), isNegated)
                   ->evaluate(qec->getIndex().getImpl(), blocks, 2))) {
      auto it = ql::ranges::find(blocks, block);
      result.push_back(idsAndWords.at(it - blocks.begin()).second);
    }
    ql::ranges::sort(result);
    return result;
  };
  using ::testing::UnorderedElementsAre;

  // The Thai vowel "เ" sorts after the consonant that follows it, so the words
  // that start with "เ" are not in the range of "เ", but in the ranges of the
  // contractions "เก" and "เข". The latter also contains "ขเ", which is equal
  // to "เข" on the `PRIMARY` level.
  EXPECT_THAT(keptWords("เ"), UnorderedElementsAre("ขเ", "เก", "เข"));
  EXPECT_THAT(keptWords("ขเ"), UnorderedElementsAre("ขเ", "ขเก", "เข"));

  // "เก" sorts like "กเ", so it is in the range of "ก".
  EXPECT_THAT(keptWords("ก"), UnorderedElementsAre("ก", "กข", "เก"));

  // "и" + U+0306 is a contraction, the decomposed "й".
  EXPECT_THAT(keptWords("и"), UnorderedElementsAre("и", "иб", "й", "йа"));

  // "ا" + U+0653 (madda) is a contraction, the decomposed "آ".
  EXPECT_THAT(keptWords("ا"), UnorderedElementsAre("ا", "اب", "آب"));

  // Trailing combining marks are removed: "ب" + U+0650 (kasra) keeps "ب".
  EXPECT_THAT(keptWords("بِ"), UnorderedElementsAre("ب", "بِ"));

  // The ranges at the begin and at the end of the vocabulary.
  EXPECT_THAT(keptWords("ข"), UnorderedElementsAre("ข", "ขเ", "ขเก", "เข"));
  EXPECT_THAT(keptWords("0"), UnorderedElementsAre());

  // The negated prefilter keeps all blocks if no word is in the range of the
  // prefix, and drops the block of "a" for the prefix "a".
  EXPECT_THAT(keptWords("0", true), ::testing::SizeIs(words.size()));
  EXPECT_THAT(keptWords("a", true), ::testing::SizeIs(words.size() - 1));
}

//______________________________________________________________________________
// Test that the prefilter of a prefix check on `STR(?var)` keeps exactly the
// blocks with IRIs encoded in the `Id` that start with the prefix (see
// `getEncodedIriPrefixRanges`).
TEST_F(PrefilterExpressionOnMetadataTest, testPrefixRegexOnStrWithEncodedIris) {
  ad_utility::testing::TestIndexConfig config{
      "<http://ex/1> <http://ex/0> \"a\" ."};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://ex/"};
  auto* qec = ad_utility::testing::getQec(std::move(config));
  const auto& manager = qec->getIndex().encodedIriManager();
  // The numbers of the IRIs, in the order of their `Id`s.
  std::vector<std::string> numbers{"1",   "10", "12", "120",
                                   "129", "13", "2",  "21"};
  std::vector<Id> ids;
  for (const auto& number : numbers) {
    ids.push_back(
        manager.encode(absl::StrCat("<http://ex/", number, ">")).value());
  }
  ASSERT_TRUE(ql::ranges::is_sorted(ids));

  // Return the numbers of the first IRIs of the `blocks` that the prefilter
  // for the `prefix` keeps.
  auto kept = [&](const std::vector<CompressedBlockMetadata>& blocks,
                  std::string_view prefix, bool caseInsensitive = false) {
    std::vector<std::string> result;
    for (const auto& block :
         toVec(prefixRegex(L(prefix), false, caseInsensitive, false, true)
                   ->evaluate(qec->getIndex().getImpl(), blocks, 2))) {
      auto it = ql::ranges::find(blocks, block);
      result.push_back(numbers.at(
          ql::ranges::find(ids, it->firstTriple_.col2Id_) - ids.begin()));
    }
    return result;
  };
  using ::testing::ElementsAre;
  using ::testing::ElementsAreArray;

  // One block per IRI.
  std::vector<CompressedBlockMetadata> single;
  for (Id id : ids) {
    single.push_back(makeBlock(id, id));
  }
  EXPECT_THAT(kept(single, "http://ex/12"), ElementsAre("12", "120", "129"));
  EXPECT_THAT(kept(single, "http://ex/1"),
              ElementsAre("1", "10", "12", "120", "129", "13"));
  EXPECT_THAT(kept(single, "http://ex/2"), ElementsAre("2", "21"));
  EXPECT_THAT(kept(single, "http://ex/"), ElementsAreArray(numbers));
  EXPECT_THAT(kept(single, "http://e"), ElementsAreArray(numbers));
  EXPECT_THAT(kept(single, "http://ex/3"), ElementsAre());
  EXPECT_THAT(kept(single, "http://ex/1a"), ElementsAre());
  EXPECT_THAT(kept(single, "http://other/1"), ElementsAre());
  EXPECT_THAT(kept(single, "HTTP://EX/12", true),
              ElementsAre("12", "120", "129"));

  // Blocks with several IRIs: "1" to "10", "12" to "129", "13" to "2", and
  // "21". The IRIs that start with `http://ex/120` lie strictly between the
  // first and the last IRI of the second block.
  std::vector<CompressedBlockMetadata> multi{
      makeBlock(ids[0], ids[1]), makeBlock(ids[2], ids[4]),
      makeBlock(ids[5], ids[6]), makeBlock(ids[7], ids[7])};
  EXPECT_THAT(kept(multi, "http://ex/120"), ElementsAre("12"));
  EXPECT_THAT(kept(multi, "http://ex/12"), ElementsAre("12"));
  EXPECT_THAT(kept(multi, "http://ex/1"), ElementsAre("1", "12", "13"));
  EXPECT_THAT(kept(multi, "http://ex/2"), ElementsAre("13", "21"));
  EXPECT_THAT(kept(multi, "http://ex/11"), ElementsAre());
}

//______________________________________________________________________________
// Test that the prefilter of a prefix check keeps all blocks if the check does
// not restrict the values by their `Id`s.
TEST_F(PrefilterExpressionOnMetadataTest, testPrefixRegexThatKeepsAllBlocks) {
  using ad_utility::VocabularyOrder;
  for (auto order : {VocabularyOrder::Legacy, VocabularyOrder::Codepoint}) {
    ad_utility::testing::TestIndexConfig config{
        "<s> <p> \"abc\" . <s> <p> \"mno\" . <s> <p> \"xyz\" ."};
    config.vocabularyOrder = order;
    auto* qec = ad_utility::testing::getQec(std::move(config));
    auto getId = ad_utility::testing::makeGetId(qec->getIndex());
    Id abc = getId("\"abc\"");
    Id mno = getId("\"mno\"");
    Id xyz = getId("\"xyz\"");
    std::vector<CompressedBlockMetadata> blocks{
        makeBlock(abc, abc), makeBlock(mno, mno), makeBlock(xyz, xyz)};
    auto numKept = [&](bool isNegated, bool caseInsensitive, bool appliedToStr,
                       std::string_view prefix = "ab") {
      return toVec(prefixRegex(L(prefix), isNegated, caseInsensitive, false,
                               appliedToStr)
                       ->evaluate(qec->getIndex().getImpl(), blocks, 2))
          .size();
    };
    bool isLegacy = order == VocabularyOrder::Legacy;
    // The check itself only keeps the block of "abc", and its negation only
    // drops it.
    EXPECT_EQ(numKept(false, false, false), 1);
    EXPECT_EQ(numKept(false, false, true), 1);
    EXPECT_EQ(numKept(true, false, false), 2);
    // An empty prefix on `STR(?var)`.
    EXPECT_EQ(numKept(false, false, true, ""), 3);
    // The negation on `STR(?var)`, which can only drop blocks if the range of
    // the prefix is exact.
    EXPECT_EQ(numKept(true, false, true), isLegacy ? 3 : 2);
    // The negation without regard to the case, for which the ranges of the
    // case variants are spread over the whole vocabulary unless it is sorted
    // by collation.
    EXPECT_EQ(numKept(true, true, false), isLegacy ? 2 : 3);
    EXPECT_EQ(numKept(true, true, true), 3);
  }
}

//______________________________________________________________________________
// Check for correctness given only one CompressedBlockMetadata value is
// provided.
TEST_F(PrefilterExpressionOnMetadataTest, testWithFewBlockMetadataValues) {
  auto expr = orExpr(eq(DoubleId(-6.25)), eq(IntId(0)));
  std::vector<CompressedBlockMetadata> input = {b16};
  EXPECT_EQ(toVec(expr->evaluate(indexImpl, input, 0)), input);
  EXPECT_EQ(toVec(expr->evaluate(indexImpl, input, 1)), input);
  EXPECT_EQ(toVec(expr->evaluate(indexImpl, input, 2)), input);
  expr = eq(DoubleId(-6.25));
  input = {b15, b16, b17};
  EXPECT_EQ(toVec(expr->evaluate(indexImpl, input, 2)),
            (std::vector<CompressedBlockMetadata>{b15, b16}));
  EXPECT_EQ(toVec(expr->evaluate(indexImpl, input, 1)),
            std::vector<CompressedBlockMetadata>{});
  EXPECT_EQ(toVec(expr->evaluate(indexImpl, input, 0)),
            std::vector<CompressedBlockMetadata>{});
}

//______________________________________________________________________________
// Test the prefilter for `ql:isGeoPoint` and `!ql:isGeoPoint`. The geo points
// that are encoded in the `Id` sort in one contiguous range between the dates
// and the blank nodes.
TEST_F(PrefilterExpressionOnMetadataTest, testIsGeoPointPrefilter) {
  // Keep the blocks of points and the mixed blocks at both ends of their range
  // (`b2` has mixed datatypes too, which `evaluate` always keeps).
  makeTestIsDatatype(
      isGeoPoint(),
      {b2, bDateGeoPointGap, bGeoPoint1, bGeoPoint2, bGeoPointBlankGap}, false,
      std::vector<CompressedBlockMetadata>(allTestBlocksIsGeoPoint));
  // The negation keeps everything but the blocks of points only.
  makeTestIsDatatype(
      notExpr(isGeoPoint()),
      {b1, b2, b6, b19, b27, bDateGeoPointGap, bGeoPointBlankGap, bBlank},
      false, std::vector<CompressedBlockMetadata>(allTestBlocksIsGeoPoint));

  // For blocks of points only, keep all of them, and none for the negation.
  makeTestIsDatatype(isGeoPoint(), {bGeoPoint1, bGeoPoint2, bGeoPoint3}, false,
                     {bGeoPoint1, bGeoPoint2, bGeoPoint3});
  makeTestIsDatatype(notExpr(isGeoPoint()), {}, false,
                     {bGeoPoint1, bGeoPoint2, bGeoPoint3});

  // A block that spans the whole range of the points (from the dates to the
  // blank nodes) is kept in both cases.
  makeTestIsDatatype(isGeoPoint(), {b28}, false, {b19, b27, b28});
  makeTestIsDatatype(notExpr(isGeoPoint()), {b19, b27, b28}, false,
                     {b19, b27, b28});
}

// Test method clone. clone() creates a copy of the complete PrefilterExpression
// tree.
//______________________________________________________________________________
TEST_F(PrefilterExpressionOnMetadataTest, testMethodClonePrefilterExpression) {
  makeTestClone(lt(VocabId(10)));
  makeTestClone(gt(referenceDate2));
  makeTestClone(isLit(false));
  makeTestClone(isLit(true));
  makeTestClone(isIri(false));
  makeTestClone(isNum(false));
  makeTestClone(isBlank(true));
  makeTestClone(isGeoPoint(true));
  makeTestClone(andExpr(lt(VocabId(20)), gt(VocabId(10))));
  makeTestClone(neq(IntId(10)));
  makeTestClone(le(LVE("\"Hello World\"", lvc)));
  makeTestClone(orExpr(eq(IntId(10)), neq(DoubleId(10))));
  makeTestClone(notExpr(ge(referenceDate1)));
  makeTestClone(notExpr(notExpr(neq(VocabId(0)))));
  makeTestClone(notExpr(andExpr(eq(IntId(10)), neq(DoubleId(10)))));
  makeTestClone(orExpr(orExpr(eq(VocabId(101)), lt(IntId(100))),
                       andExpr(gt(referenceDate1), lt(referenceDate2))));
  makeTestClone(andExpr(andExpr(neq(IntId(10)), neq(DoubleId(100.23))),
                        orExpr(gt(DoubleId(0.001)), lt(IntId(250)))));
  makeTestClone(orExpr(orExpr(eq(VocabId(101)), lt(IntId(100))),
                       notExpr(andExpr(lt(VocabId(0)), neq(IntId(100))))));
  makeTestClone(
      orExpr(orExpr(le(LVE("<iri/id5>", lvc)), gt(LVE("<iri/id22>", lvc))),
             neq(LVE("<iri/id10>", lvc))));
  makeTestClone(inExpr({referenceDate2, idDüsseldorf, idHamburg, IntId(0)}));
  makeTestClone(inExpr({falseId, IntId(10), DoubleId(42.5)}, true));
  makeTestClone(prefixRegex(L("prefixPreeefix")));
  makeTestClone(prefixRegex(L("prefixPreeefix"), true));
  makeTestClone(prefixRegex(L("prefixPreeefix"), false));
  makeTestClone(prefixRegex(L("prefixPreeefix"), false, true));
}

//______________________________________________________________________________
// Test PrefilterExpression equality operator.
TEST_F(PrefilterExpressionOnMetadataTest, testEqualityOperator) {
  // Relational PrefilterExpressions
  ASSERT_FALSE(*ge(referenceDate1) == *ge(referenceDate2));
  ASSERT_FALSE(*neq(BoolId(true)) == *eq(BoolId(true)));
  ASSERT_TRUE(*eq(IntId(1)) == *eq(IntId(1)));
  ASSERT_TRUE(*ge(referenceDate1) == *ge(referenceDate1));
  ASSERT_TRUE(*eq(LVE("<iri>", lvc)) == *eq(LVE("<iri>", lvc)));
  ASSERT_FALSE(*gt(LVE("<iri>", lvc)) == *gt(LVE("\"iri\"", lvc)));
  // IsDatatypeExpression
  ASSERT_TRUE(*isBlank() == *isBlank());
  ASSERT_FALSE(*isLit() == *isNum());
  ASSERT_TRUE(*isIri(true) == *isIri(true));
  ASSERT_FALSE(*isNum(true) == *isNum(false));
  ASSERT_TRUE(*isGeoPoint() == *isGeoPoint());
  ASSERT_FALSE(*isGeoPoint() == *isBlank());
  ASSERT_FALSE(*isGeoPoint(true) == *isGeoPoint(false));
  // NotExpression
  ASSERT_TRUE(*notExpr(eq(IntId(0))) == *notExpr(eq(IntId(0))));
  ASSERT_TRUE(*notExpr(notExpr(ge(VocabId(0)))) ==
              *notExpr(notExpr(ge(VocabId(0)))));
  ASSERT_TRUE(*notExpr(le(LVE("<iri>", lvc))) ==
              *notExpr(le(LVE("<iri>", lvc))));
  ASSERT_FALSE(*notExpr(gt(IntId(0))) == *eq(IntId(0)));
  ASSERT_FALSE(*notExpr(andExpr(eq(IntId(1)), eq(IntId(0)))) ==
               *notExpr(ge(VocabId(0))));
  // Binary PrefilterExpressions (AND and OR)
  ASSERT_TRUE(*orExpr(eq(IntId(0)), le(IntId(0))) ==
              *orExpr(eq(IntId(0)), le(IntId(0))));
  ASSERT_TRUE(*orExpr(isIri(), isLit()) == *orExpr(isIri(), isLit()));
  ASSERT_TRUE(*orExpr(lt(LVE("\"L\"", lvc)), gt(LVE("\"O\"", lvc))) ==
              *orExpr(lt(LVE("\"L\"", lvc)), gt(LVE("\"O\"", lvc))));
  ASSERT_TRUE(*andExpr(le(VocabId(1)), le(IntId(0))) ==
              *andExpr(le(VocabId(1)), le(IntId(0))));
  ASSERT_FALSE(*orExpr(eq(IntId(0)), le(IntId(0))) ==
               *andExpr(le(VocabId(1)), le(IntId(0))));
  ASSERT_FALSE(*notExpr(orExpr(eq(IntId(0)), le(IntId(0)))) ==
               *orExpr(eq(IntId(0)), le(IntId(0))));
  // IsInExpression
  ASSERT_NE(*inExpr({IntId(0), IntId(10)}), *isLit());
  ASSERT_NE(*inExpr({IntId(10)}), *inExpr({IntId(0)}));
  ASSERT_NE(*inExpr({idStuttgart}, false), *inExpr({idStuttgart}, true));
  ASSERT_EQ(*inExpr({idStuttgart}), *inExpr({idStuttgart}));
  // PrefixRegex PrefilterExpression
  ASSERT_NE(*prefixRegex(L("prefix"), true), *prefixRegex(L("pref"), true));
  ASSERT_NE(*prefixRegex(L("prefix"), false), *prefixRegex(L("prefix"), true));
  ASSERT_NE(*prefixRegex(L("prefix")), *prefixRegex(L("prefix"), false, true));
  ASSERT_NE(*prefixRegex(L("prefix")),
            *prefixRegex(L("prefix"), false, false, true));
  ASSERT_EQ(*prefixRegex(L("prefix"), false, false, true),
            *prefixRegex(L("prefix"), false, false, true));
  ASSERT_NE(*prefixRegex(L("prefix")),
            *prefixRegex(L("prefix"), false, false, false, true));
  ASSERT_EQ(*prefixRegex(L("prefix"), false, false, false, true),
            *prefixRegex(L("prefix"), false, false, false, true));
  ASSERT_EQ(*prefixRegex(L("prefix"), false, true)->logicalComplement(),
            *prefixRegex(L("prefix"), true, true));
  ASSERT_EQ(*prefixRegex(L(""), false), *prefixRegex(L(""), false));
  ASSERT_EQ(*prefixRegex(L(""), true), *prefixRegex(L(""), true));
  ASSERT_EQ(*notExpr(prefixRegex(L(""))), *notExpr(prefixRegex(L(""))));
  ASSERT_NE(*prefixRegex(L("pre"), false), *gt(IntId(2)));
}

//______________________________________________________________________________
// Test `mergeRelevantBlockItRanges<true>` over `BlockMetadataRange` values.
TEST_F(PrefilterExpressionOnMetadataTest, testOrMergeBlockItRanges) {
  // r1 UNION r2 should yield rExpected.
  makeTestAndOrOrMergeBlocks<true>({}, {}, {});
  makeTestAndOrOrMergeBlocks<true>({{0, 5}}, {}, {{0, 5}});
  makeTestAndOrOrMergeBlocks<true>({{0, 5}}, {{4, 7}}, {{0, 7}});
  makeTestAndOrOrMergeBlocks<true>({}, {{0, 1}, {3, 10}}, {{0, 1}, {3, 10}});
  makeTestAndOrOrMergeBlocks<true>({{0, 1}, {3, 10}}, {}, {{0, 1}, {3, 10}});
  makeTestAndOrOrMergeBlocks<true>({{0, 10}}, {{2, 3}, {4, 8}, {9, 12}},
                                   {{0, 12}});
  makeTestAndOrOrMergeBlocks<true>({{0, 1}, {1, 8}, {8, 9}}, {}, {{0, 9}});
  makeTestAndOrOrMergeBlocks<true>({{2, 10}, {15, 16}, {20, 23}},
                                   {{4, 6}, {8, 9}, {15, 22}},
                                   {{2, 10}, {15, 23}});
  makeTestAndOrOrMergeBlocks<true>({{0, 5}}, {{0, 5}}, {{0, 5}});
  makeTestAndOrOrMergeBlocks<true>({{1, 4}}, {{10, 17}, {17, 20}},
                                   {{1, 4}, {10, 20}});
}

//______________________________________________________________________________
// Test `mergeRelevantBlockItRanges<false>` over `BlockMetadataRange` values.
TEST_F(PrefilterExpressionOnMetadataTest, testAndMergeBlockItRanges) {
  // r1 INTERSECTION r2 should yield rExpected.
  makeTestAndOrOrMergeBlocks<false>({}, {}, {});
  makeTestAndOrOrMergeBlocks<false>({{0, 3}, {3, 5}}, {}, {});
  makeTestAndOrOrMergeBlocks<false>({{3, 9}}, {{3, 9}}, {{3, 9}});
  makeTestAndOrOrMergeBlocks<false>({{3, 9}, {9, 12}}, {{3, 9}, {9, 12}},
                                    {{3, 12}});
  makeTestAndOrOrMergeBlocks<false>({{0, 10}}, {{2, 4}}, {{2, 4}});
  makeTestAndOrOrMergeBlocks<false>({{3, 9}, {9, 12}}, {{0, 10}, {10, 14}},
                                    {{3, 12}});
  makeTestAndOrOrMergeBlocks<false>({{0, 26}}, {{0, 9}, {9, 11}, {13, 17}},
                                    {{0, 11}, {13, 17}});
  makeTestAndOrOrMergeBlocks<false>({{0, 9}, {9, 11}, {13, 17}}, {{0, 17}},
                                    {{0, 11}, {13, 17}});
  makeTestAndOrOrMergeBlocks<false>({{0, 8}, {10, 14}}, {{6, 12}},
                                    {{6, 8}, {10, 12}});
}

//______________________________________________________________________________
// Test PrefilterExpression content formatting for debugging.
TEST_F(PrefilterExpressionOnMetadataTest,
       checkPrintFormattedPrefilterExpression) {
  auto exprToString = [](const auto& expr) {
    return (std::stringstream{} << expr).str();
  };
  auto matcher = [&exprToString](const std::string& substring) {
    return ::testing::ResultOf(exprToString, ::testing::Eq(substring));
  };

  EXPECT_THAT(*lt(IntId(10)),
              matcher("Prefilter RelationalExpression<LT(<)>\nreferenceValue_ "
                      ": I:10 .\n.\n"));
  EXPECT_THAT(
      *orExpr(eq(VocabId(0)), eq(VocabId(10))),
      matcher("Prefilter LogicalExpression<OR(||)>\nchild1 {Prefilter "
              "RelationalExpression<EQ(=)>\nreferenceValue_ : V:0 .\n}child2 "
              "{Prefilter RelationalExpression<EQ(=)>\nreferenceValue_ : V:10 "
              ".\n}\n.\n"));
  EXPECT_THAT(
      *neq(DoubleId(8.21)),
      matcher("Prefilter RelationalExpression<NE(!=)>\nreferenceValue_ : "
              "D:8.210000 .\n.\n"));
  EXPECT_THAT(
      *notExpr(eq(VocabId(0))),
      matcher("Prefilter NotExpression:\nchild {Prefilter "
              "RelationalExpression<NE(!=)>\nreferenceValue_ : V:0 .\n}\n.\n"));
  EXPECT_THAT(
      *orExpr(le(IntId(0)), ge(IntId(5))),
      matcher("Prefilter LogicalExpression<OR(||)>\nchild1 {Prefilter "
              "RelationalExpression<LE(<=)>\nreferenceValue_ : I:0 .\n}child2 "
              "{Prefilter RelationalExpression<GE(>=)>\nreferenceValue_ : I:5 "
              ".\n}\n.\n"));
  EXPECT_THAT(
      *andExpr(lt(IntId(20)), gt(IntId(10))),
      matcher("Prefilter LogicalExpression<AND(&&)>\nchild1 {Prefilter "
              "RelationalExpression<LT(<)>\nreferenceValue_ : I:20 .\n}child2 "
              "{Prefilter RelationalExpression<GT(>)>\nreferenceValue_ : I:10 "
              ".\n}\n.\n"));
  EXPECT_THAT(*eq(LVE("\"Sophia\"", lvc)),
              matcher("Prefilter RelationalExpression<EQ(=)>\nreferenceValue_ "
                      ": \"Sophia\" .\n.\n"));
  EXPECT_THAT(*neq(LVE("<Iri/custom/value>", lvc)),
              matcher("Prefilter RelationalExpression<NE(!=)>\nreferenceValue_ "
                      ": <Iri/custom/value> .\n.\n"));
  EXPECT_THAT(
      *andExpr(orExpr(lt(LVE("\"Bob\"", lvc)), ge(LVE("\"Max\"", lvc))),
               neq(LVE("\"Lars\"", lvc))),
      matcher(
          "Prefilter LogicalExpression<AND(&&)>\nchild1 {Prefilter "
          "LogicalExpression<OR(||)>\nchild1 {Prefilter "
          "RelationalExpression<LT(<)>\nreferenceValue_ : \"Bob\" .\n}child2 "
          "{Prefilter RelationalExpression<GE(>=)>\nreferenceValue_ : \"Max\" "
          ".\n}\n}child2 {Prefilter "
          "RelationalExpression<NE(!=)>\nreferenceValue_ : \"Lars\" "
          ".\n}\n.\n"));
  EXPECT_THAT(
      *orExpr(neq(LVE("<iri/custom/v10>", lvc)),
              neq(LVE("<iri/custom/v66>", lvc))),
      matcher(
          "Prefilter LogicalExpression<OR(||)>\nchild1 {Prefilter "
          "RelationalExpression<NE(!=)>\nreferenceValue_ : <iri/custom/v10> "
          ".\n}child2 {Prefilter RelationalExpression<NE(!=)>\nreferenceValue_ "
          ": <iri/custom/v66> .\n}\n.\n"));
  EXPECT_THAT(*isIri(), matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                                "for datatype: Iri\nis negated: false.\n.\n"));
  EXPECT_THAT(*isBlank(),
              matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                      "for datatype: Blank\nis negated: false.\n.\n"));
  EXPECT_THAT(*isLit(),
              matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                      "for datatype: Literal\nis negated: false.\n.\n"));
  EXPECT_THAT(*isNum(),
              matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                      "for datatype: Numeric\nis negated: false.\n.\n"));
  EXPECT_THAT(*isEncodedIri(),
              matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                      "for datatype: EncodedIri\nis negated: false.\n.\n"));
  EXPECT_THAT(*isBlank(true),
              matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                      "for datatype: Blank\nis negated: true.\n.\n"));
  EXPECT_THAT(*isGeoPoint(),
              matcher("Prefilter IsDatatypeExpression:\nPrefilter "
                      "for datatype: GeoPoint\nis negated: false.\n.\n"));
  EXPECT_THAT(*notExpr(isNum()),
              matcher("Prefilter NotExpression:\nchild {Prefilter "
                      "IsDatatypeExpression:\nPrefilter for datatype: "
                      "Numeric\nis negated: true.\n}\n.\n"));
  EXPECT_THAT(*inExpr({idStuttgart, idDüsseldorf}),
              matcher("Prefilter IsInExpression\nisNegated: false\nWith the "
                      "following number of reference values: 2.\n"));
  EXPECT_THAT(*inExpr({DoubleId33}, true),
              matcher("Prefilter IsInExpression\nisNegated: true\nWith the "
                      "following number of reference values: 1.\n"));
  EXPECT_THAT(
      *prefixRegex(L("str")),
      matcher(
          "Prefilter PrefixRegexExpression with prefix \"str\".\nExpression is "
          "negated: false.\n.\n"));
  EXPECT_THAT(
      *prefixRegex(L(""), true),
      matcher(
          "Prefilter PrefixRegexExpression with prefix \"\".\nExpression is "
          "negated: true.\n.\n"));
  EXPECT_THAT(
      *prefixRegex(L("str"), false, true),
      matcher(
          "Prefilter PrefixRegexExpression with prefix \"str\".\nExpression is "
          "negated: false.\nCase-insensitive.\n.\n"));
  EXPECT_THAT(
      *prefixRegex(L("str"), false, false, true),
      matcher(
          "Prefilter PrefixRegexExpression with prefix \"str\".\nExpression is "
          "negated: false.\nKeeps split-off literals.\n.\n"));
  EXPECT_THAT(
      *prefixRegex(L("str"), false, false, false, true),
      matcher(
          "Prefilter PrefixRegexExpression with prefix \"str\".\nExpression is "
          "negated: false.\nApplied to STR().\n.\n"));
}

// Test PrefilterExpression unknown `CompOp comparison` value detection.
TEST(PrefilterExpressionExpressionOnMetadataTest,
     checkMakePrefilterVecDetectsAndThrowsForInvalidComparisonOp) {
  using namespace prefilterExpressions::detail;
  AD_EXPECT_THROW_WITH_MESSAGE(
      makePrefilterExpressionYearImpl(static_cast<CompOp>(10),
                                      static_cast<int64_t>(0)),
      ::testing::HasSubstr(
          "Set unknown (relational) comparison operator for the creation of "
          "PrefilterExpression on date-values: Undefined CompOp value: 10."));
}

// Test numeric `FILTER`s on an index. With three rows per block, the values
// of `<p>` form the blocks [1, 2, 3], [4, 5, 6], [7, 8, -5], [-4, -3, -2]; the
// third block spans the boundary between non-negative and negative numbers and
// is neither the first nor the last block of the relation, so that only the
// prefilter decides whether it is read (the same for `<q>` with `Double`s).
TEST(PrefilterExpressionIndex, negativeNumberBoundaryEndToEnd) {
  std::string turtle;
  for (int i : {1, 2, 3, 4, 5, 6, 7, 8, -5, -4, -3, -2}) {
    absl::StrAppend(&turtle, "<s", i, "> <p> ", i, " . <t", i, "> <q> ", i,
                    ".5 . ");
  }
  ad_utility::testing::TestIndexConfig config{turtle};
  config.rowsPerBlock = 3;
  auto* qec = ad_utility::testing::getQec(std::move(config));
  // The `ORDER BY ?x` makes the planner choose the scan that is sorted by
  // `?x`, which is the one the prefilter applies to.
  auto query = [qec](std::string_view predicate, std::string_view filter) {
    auto cancellationHandle =
        std::make_shared<ad_utility::CancellationHandle<>>();
    QueryPlanner planner{qec, cancellationHandle};
    auto parsedQuery = ad_utility::testing::parseQuery(
        absl::StrCat("SELECT ?s WHERE { ?s <", predicate, "> ?x . FILTER(?x ",
                     filter, ") } ORDER BY ?x"));
    auto tree = planner.createExecutionTree(parsedQuery);
    ad_utility::Timer timer{ad_utility::Timer::Started};
    std::string result;
    for (const auto& block : ExportQueryExecutionTrees::computeResult(
             parsedQuery, *tree, ad_utility::MediaType::tsv, timer,
             std::move(cancellationHandle))) {
      result += block;
    }
    return result;
  };

  // Bounds between the two non-negative values of the boundary block: the
  // relevant ID range is empty, but the block has to be read.
  EXPECT_EQ(query("p", "> 7"), "?s\n<s8>\n");
  EXPECT_EQ(query("p", ">= 8"), "?s\n<s8>\n");
  EXPECT_EQ(query("q", "> 7.5"), "?s\n<t8>\n");
  EXPECT_EQ(query("q", ">= 8.5"), "?s\n<t8>\n");

  // Bounds inside an earlier block, and negative bounds.
  EXPECT_EQ(query("p", "> 5"), "?s\n<s6>\n<s7>\n<s8>\n");
  EXPECT_EQ(query("p", "<= -4"), "?s\n<s-5>\n<s-4>\n");
  EXPECT_EQ(query("p", "< -4"), "?s\n<s-5>\n");
  EXPECT_EQ(query("q", "<= -4.5"), "?s\n<t-5>\n<t-4>\n");
}

// Test that every prefilter keeps the blocks that contain words of a secondary
// vocabulary. Their `Id`s are sorted after all words of the main vocabulary,
// but not by their string value (see `index/vocabulary/SecondaryVocabulary.h`),
// so no prefilter can judge them. This holds for the `Id`s of the secondary
// vocabulary itself and for local vocab entries that are stored in it.
TEST(PrefilterExpressionIndex, blocksWithSecondaryVocabularyAreKept) {
  // The main vocabulary holds `<a>`, `<c>`, `<p>`, and `<s>`, the secondary one
  // `"a"`, `<b>`, and `<d>` (at the indices 0, 1, and 2).
  ad_utility::testing::TestIndexConfig config{"<s> <p> <a> . <s> <p> <c> ."};
  config.secondaryVocabWords = std::vector<std::string>{"\"a\"", "<b>", "<d>"};
  auto index = ad_utility::testing::makeTestIndex(std::move(config));
  const auto& indexImpl = index.getImpl();
  auto getVocabId = ad_utility::testing::makeGetId(index);
  auto secondaryVocabId = [](uint64_t i) {
    return Id::makeFromSecondaryVocabIndex(SecondaryVocabIndex::make(i));
  };

  // A local vocab entry for `<b>`, which is stored in the secondary vocabulary.
  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  Id localVocabIdB = getLocalVocabId(ad_utility::testing::iriLocalVocabEntry(
      "<b>", indexImpl.getLocalVocabContext()));
  ASSERT_EQ(localVocabIdB, secondaryVocabId(1));

  // Three blocks without a word of the secondary vocabulary (the first, the
  // second, and the last one), and three blocks with such a word.
  auto makeBlock = [blockIndex = size_t{0}](
                       Id first, Id last) mutable -> CompressedBlockMetadata {
    return {{{},
             0,
             {VocabId10, DoubleId33, first, GraphId},
             {VocabId10, DoubleId33, last, GraphId},
             {},
             false},
            blockIndex++};
  };
  auto blockInt = makeBlock(IntId(1), IntId(2));
  auto blockVocab = makeBlock(getVocabId("<a>"), getVocabId("<c>"));
  auto blockVocabAndSecondary =
      makeBlock(getVocabId("<p>"), secondaryVocabId(0));
  auto blockLocalVocabInSecondary = makeBlock(localVocabIdB, localVocabIdB);
  auto blockSecondary = makeBlock(secondaryVocabId(2), secondaryVocabId(2));
  auto blockBlankNodes = makeBlock(BlankNodeId(1), BlankNodeId(2));
  const std::vector<CompressedBlockMetadata> blocks{blockInt,
                                                    blockVocab,
                                                    blockVocabAndSecondary,
                                                    blockLocalVocabInSecondary,
                                                    blockSecondary,
                                                    blockBlankNodes};

  // A prefilter that has nothing to do with the vocabularies keeps the three
  // blocks with a word of the secondary vocabulary.
  EXPECT_EQ(toVec(eq(IntId(1))->evaluate(indexImpl, blocks, 2)),
            (std::vector<CompressedBlockMetadata>{
                blockInt, blockVocabAndSecondary, blockLocalVocabInSecondary,
                blockSecondary}));

  // `isIri` keeps the IRIs of the main vocabulary, and those of the secondary
  // vocabulary, which its own ranges do not cover.
  EXPECT_EQ(toVec(isIri()->evaluate(indexImpl, blocks, 2)),
            (std::vector<CompressedBlockMetadata>{
                blockVocab, blockVocabAndSecondary, blockLocalVocabInSecondary,
                blockSecondary}));
}
