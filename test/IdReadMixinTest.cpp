// Copyright 2026 The QLever Authors, in particular:
//
// 2022 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for the read access that `IdReadMixin` implements, for both layouts of
// an `Id` and for the `IdRef`, which has to read every value exactly like the
// `Id` it refers to. The getters for the single datatypes are tested together
// with the factory functions in `IdBaseTest.cpp`.

#include <absl/base/casts.h>
#include <gtest/gtest.h>

#include <limits>
#include <sstream>
#include <string>
#include <type_traits>
#include <vector>

#include "./ValueIdTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "engine/idTable/splitLayout/IdRef.h"
#include "engine/idTable/splitLayout/SplitLayoutId.h"
#include "global/FoldedValueId.h"
#include "global/Id.h"
#include "index/LocalVocabEntry.h"
#include "rdfTypes/GeoPoint.h"
#include "util/BitUtils.h"
#include "util/LocalVocabEntryTestHelpers.h"

namespace {
template <typename IdType>
struct IdReadMixinTest : public ::testing::Test {
  QueryExecutionContext* qec_ = ad_utility::testing::getQec();
};
// Both layouts of an `Id`, independent of the layout of the current build.
using IdTypes =
    ::testing::Types<foldedValueId::ValueId,
                     columnBasedIdTable::splitLayout::SplitLayoutId>;
TYPED_TEST_SUITE(IdReadMixinTest, IdTypes);

// One `Id` of each datatype, in the order of `Datatype`.
//
// NOTE: The bits of the `GeoPoint` are cut off to the payload, because in a
// build with the split layout, they do not fit into the legacy `ValueId`.
template <typename Id>
std::vector<Id> idsOfAllDatatypes() {
  auto geoPointBits = GeoPoint{50.0, 7.8}.toBitRepresentation() &
                      ad_utility::bitMaskForLowerBits(Id::numDataBits);
  return {Id::makeUndefined(),
          Id::makeFromBool(true),
          Id::makeFromInt(-42),
          Id::makeFromDouble(13.37),
          Id::makeFromVocabIndex(VocabIndex::make(5)),
          makeLocalVocabId<Id>(5),
          Id::makeFromSecondaryVocabIndex(SecondaryVocabIndex::make(5)),
          Id::makeFromTextRecordIndex(TextRecordIndex::make(5)),
          Id::makeFromDate(DateYearOrDuration{Date{2026, 12, 8}}),
          Id::fromBits(Datatype::GeoPoint, geoPointBits),
          Id::makeFromWordVocabIndex(WordVocabIndex::make(5)),
          Id::makeFromBlankNodeIndex(BlankNodeIndex::make(5)),
          Id::makeFromEncodedVal(5),
          Id::makeFromTripleTermIndex(TripleTermIndex::make(5))};
}
}  // namespace

// Test that `idsOfAllDatatypes` really has one `Id` of each datatype, so that
// the tests below cover all of them.
TYPED_TEST(IdReadMixinTest, idsOfAllDatatypes) {
  using Id = TypeParam;
  auto ids = idsOfAllDatatypes<Id>();
  ASSERT_EQ(ids.size(), qlever::enumSize<Datatype>);
  for (size_t i = 0; i < ids.size(); ++i) {
    EXPECT_EQ(static_cast<size_t>(ids[i].getDatatype()), i);
  }
}

// Test `getUndefined`, which returns the single value of `UndefinedType` and is
// mainly used by the generic code in `visit`, and `isUndefined`, which is only
// true for the single undefined value. `isUndefined` compares the bits, so the
// `Id`s whose datatype bits or whose payload bits are 0 are tested as well.
TYPED_TEST(IdReadMixinTest, undefined) {
  using Id = TypeParam;
  auto id = Id::makeUndefined();
  static_assert(
      std::is_same_v<decltype(id.getUndefined()), typename Id::UndefinedType>);
  auto isUndefinedType = [](const auto& value) {
    return std::is_same_v<std::decay_t<decltype(value)>,
                          typename Id::UndefinedType>;
  };
  EXPECT_TRUE(isUndefinedType(id.getUndefined()));
  EXPECT_TRUE(id.visit(isUndefinedType));
  EXPECT_FALSE(Id::makeFromInt(42).visit(isUndefinedType));

  EXPECT_TRUE(id.isUndefined());
  // The datatype `Undefined` with another payload, which the join algorithms
  // use as the end of the range of the undefined values.
  EXPECT_FALSE(Id::fromBits(Datatype::Undefined, 1).isUndefined());
  // Other datatypes with the payload 0.
  EXPECT_FALSE(Id::makeFromBool(false).isUndefined());
  EXPECT_FALSE(Id::makeFromInt(0).isUndefined());
  EXPECT_FALSE(Id::makeFromDouble(0.0).isUndefined());
  EXPECT_FALSE(Id::makeFromVocabIndex(VocabIndex::make(0)).isUndefined());
  for (auto other : idsOfAllDatatypes<Id>()) {
    EXPECT_EQ(other.isUndefined(), other.getDatatype() == Datatype::Undefined);
  }
}

// Test the human-readable representation of an `Id` (see `operator<<`), for
// all datatypes.
TYPED_TEST(IdReadMixinTest, toDebugString) {
  using Id = TypeParam;
  auto test = [](Id id, std::string_view expected) {
    std::stringstream stream;
    stream << id;
    ASSERT_EQ(stream.str(), expected);
  };
  test(Id::makeUndefined(), "U:0");
  // Values with type undefined can usually only have one value (all data bits
  // zero). Sometimes `Id`s with type undefined but non-zero data bits are used.
  // The following test tests one of these internal `Id`s.
  test(Id::fromBits(Datatype::Undefined, 100), "U:100");
  test(Id::makeFromDouble(42.0), "D:42.000000");
  test(Id::makeFromInt(-42), "I:-42");
  test(Id::makeFromBool(false), "B:false");
  test(Id::makeFromBool(true), "B:true");
  test(Id::makeBoolFromZeroOrOne(false), "B:false");
  test(Id::makeBoolFromZeroOrOne(true), "B:true");
  test(makeVocabId<Id>(15), "V:15");
  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId<Id>();
  auto str = LocalVocabEntry::literalWithoutQuotes(
      "SomeValue", this->qec_->getLocalVocabContext());
  test(getLocalVocabId(str), "L:\"SomeValue\"");
  test(makeTextRecordId<Id>(37), "T:37");
  test(makeWordVocabId<Id>(42), "W:42");
  test(makeBlankNodeId<Id>(27), "B:27");
  test(Id::makeFromEncodedVal(12), "E:12");
  test(makeSecondaryVocabId<Id>(13), "S:13");
  test(Id::makeFromDate(
           DateYearOrDuration{123456, DateYearOrDuration::Type::Year}),
       "D:123456");
  // In a build with the split layout, a point does not fit into the legacy
  // `ValueId`.
  if constexpr (Id::numDataBits >= GeoPoint::numDataBits) {
    test(Id::makeFromGeoPoint(GeoPoint{50.0, 50.0}),
         "G:POINT(50.000000 50.000000)");
  }
  // The payload is printed as an unsigned number, also if it uses all bits.
  test(makeVocabId<Id>(Id::maxIndex), "V:" + std::to_string(Id::maxIndex));
  // The largest `Id` has a datatype that does not exist, which neither the
  // representation nor `visit` accept.
  ASSERT_ANY_THROW(test(Id::max(), "blim"));
  ASSERT_ANY_THROW(Id::max().visit([](const auto&) {}));
}

// Test that exactly the datatypes from `isDatatypeTrivial` are trivial.
TYPED_TEST(IdReadMixinTest, isTrivial) {
  using Id = TypeParam;
  for (auto id : idsOfAllDatatypes<Id>()) {
    auto type = id.getDatatype();
    bool expected = type == Datatype::Undefined || type == Datatype::Bool ||
                    type == Datatype::Int || type == Datatype::Double ||
                    type == Datatype::Date || type == Datatype::GeoPoint;
    EXPECT_EQ(id.isTrivial(), expected) << id;
  }
}

// Test that the `Id`s of all datatypes except `LocalVocabIndex` can be compared
// bitwise.
TYPED_TEST(IdReadMixinTest, canBeComparedBitwise) {
  using Id = TypeParam;
  for (auto id : idsOfAllDatatypes<Id>()) {
    EXPECT_EQ(id.canBeComparedBitwise(),
              id.getDatatype() != Datatype::LocalVocabIndex)
        << id;
  }
}

// Test that an `IdRef` reads every value exactly like the `Id` it refers to:
// the const and the mutable reference, and the restricted reference that
// `column[i]` returns, for `Id`s of all datatypes and random `Id`s.
TEST(IdReadMixin, idRefReadsLikeTheId) {
  // Qualified, because the legacy build has a global `IdRef` (`Id&`).
  using RestrictedIdRef = columnBasedIdTable::splitLayout::IdRef;
  using RestrictedConstIdRef = columnBasedIdTable::splitLayout::ConstIdRef;
  // `IdRef` and `Id` return the same type for the undefined value, so that
  // generic code (like a visitor) handles both.
  static_assert(
      std::is_same_v<RestrictedIdRef::UndefinedType, Id::UndefinedType>);

  auto check = [](const auto& ref, const Id id) {
    EXPECT_EQ(ref.getDatatype(), id.getDatatype());
    EXPECT_EQ(ref.getBits(), id.getBits());
    EXPECT_EQ(ref.getDatatypeBits(), id.getDatatypeBits());
    EXPECT_EQ(ref.getPayloadBits(), id.getPayloadBits());
    EXPECT_EQ(ref.isUndefined(), id.isUndefined());
    EXPECT_EQ(ref.isNaN(), id.isNaN());
    EXPECT_EQ(ref.isTrivial(), id.isTrivial());
    EXPECT_EQ(ref.canBeComparedBitwise(), id.canBeComparedBitwise());
    // The getters of all datatypes, also for an `Id` of another datatype (then
    // the result is unspecified, but the same). The `double` is compared by its
    // bits, because a NaN is not equal to itself.
    EXPECT_EQ(absl::bit_cast<uint64_t>(ref.getDouble()),
              absl::bit_cast<uint64_t>(id.getDouble()));
    EXPECT_EQ(ref.getInt(), id.getInt());
    EXPECT_EQ(ref.getBool(), id.getBool());
    EXPECT_EQ(ref.getBoolLiteral(), id.getBoolLiteral());
    EXPECT_EQ(ref.getVocabIndex(), id.getVocabIndex());
    EXPECT_EQ(ref.getEncodedVal(), id.getEncodedVal());
    EXPECT_EQ(ref.getTextRecordIndex(), id.getTextRecordIndex());
    EXPECT_EQ(ref.getLocalVocabIndex(), id.getLocalVocabIndex());
    EXPECT_EQ(ref.getWordVocabIndex(), id.getWordVocabIndex());
    EXPECT_EQ(ref.getBlankNodeIndex(), id.getBlankNodeIndex());
    EXPECT_EQ(ref.getSecondaryVocabIndex(), id.getSecondaryVocabIndex());
    EXPECT_EQ(ref.getTripleTermIndex(), id.getTripleTermIndex());
    EXPECT_EQ(ref.getDate().toBits(), id.getDate().toBits());
    EXPECT_EQ(ref.getGeoPoint().toBitRepresentation(),
              id.getGeoPoint().toBitRepresentation());
    // `visit` calls the getter of the datatype. The representation calls
    // `visit`, so it is the same if `visit` is.
    std::stringstream refStream;
    std::stringstream idStream;
    refStream << ref;
    idStream << id;
    EXPECT_EQ(refStream.str(), idStream.str());
  };

  auto ids = makeRandomIds<Id>();
  ql::ranges::copy(idsOfAllDatatypes<Id>(), std::back_inserter(ids));
  ids.push_back(Id::makeFromDouble(std::numeric_limits<double>::quiet_NaN()));
  for (const Id id : ids) {
    auto payload = id.getPayloadBits();
    auto datatype = id.getDatatypeBits();
    check(RestrictedConstIdRef{&payload, &datatype}, id);
    check(RestrictedIdRef{&payload, &datatype}, id);
    check(RestrictedIdRef::Base{&payload, &datatype}, id);
  }
}
