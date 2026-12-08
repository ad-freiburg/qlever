// Copyright 2022 - 2026 The QLever Authors, in particular:
//
// 2022 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for the read access that `IdReadMixin` implements, for both layouts of
// an `Id`. The getters for the single datatypes are tested together
// with the factory functions in `IdBaseTest.cpp`.

#include <gtest/gtest.h>

#include <sstream>
#include <string>
#include <type_traits>
#include <vector>

#include "./ValueIdTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "engine/idTable/splitLayout/SplitLayoutId.h"
#include "global/FoldedValueId.h"
#include "global/Id.h"
#include "index/LocalVocabEntry.h"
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
template <typename Id>
std::vector<Id> idsOfAllDatatypes() {
  return {Id::makeUndefined(),
          Id::makeFromBool(true),
          Id::makeFromInt(-42),
          Id::makeFromDouble(13.37),
          Id::makeFromVocabIndex(VocabIndex::make(5)),
          makeLocalVocabId<Id>(5),
          Id::makeFromSecondaryVocabIndex(SecondaryVocabIndex::make(5)),
          Id::makeFromTextRecordIndex(TextRecordIndex::make(5)),
          Id::makeFromDate(DateYearOrDuration{Date{2026, 12, 8}}),
          Id::makeFromGeoPoint(GeoPoint{50.0, 7.8}),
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
  test(Id::makeFromGeoPoint(GeoPoint{50.0, 50.0}),
       "G:POINT(50.000000 50.000000)");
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
