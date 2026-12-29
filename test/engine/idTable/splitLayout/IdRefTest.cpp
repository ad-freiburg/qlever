// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <sstream>
#include <type_traits>
#include <utility>
#include <vector>

#include "../../../util/IndexTestHelpers.h"
#include "../../../util/LocalVocabEntryTestHelpers.h"
#include "IdColumnTestHelpers.h"
#include "backports/algorithm.h"
#include "backports/concepts.h"
#include "backports/type_traits.h"
#include "engine/idTable/splitLayout/IdColumn.h"
#include "engine/idTable/splitLayout/IdRef.h"

namespace {
using namespace columnBasedIdTable::splitLayout;
// `IndexTestHelpers.h` includes `IdTable.h`, which declares other `IdRef`,
// `IdColumnRef` and their const versions in the global namespace. These
// declarations hide them.
using columnBasedIdTable::splitLayout::ConstIdColumnRef;
using columnBasedIdTable::splitLayout::ConstIdRef;
using columnBasedIdTable::splitLayout::IdColumnRef;
using columnBasedIdTable::splitLayout::IdRef;
using testHelpers::getBitsCompat;
using testHelpers::sampleIds;

// Test that putting the datatype and the payload of an `Id` together again
// yields the same `Id`.
TEST(IdRefTest, datatypeAndPayloadRoundtrip) {
  for (const Id id : sampleIds()) {
    auto [datatype, payload] = getBitsCompat(id);
    EXPECT_EQ(Id::fromBits(datatype, payload), id);
  }
}

// Test that a `ConstIdRef` converts to the referenced `Id` and mirrors its
// read API, and that an `IdRef` additionally writes through.
TEST(IdRefTest, conversionAndReadApi) {
  for (const Id id : sampleIds()) {
    auto [datatype, payload] = getBitsCompat(id);

    // The const proxy reads the referenced id.
    const ConstIdRef constRef{&payload, &datatype};
    EXPECT_EQ(static_cast<Id>(constRef), id);
    EXPECT_EQ(constRef.getDatatype(), id.getDatatype());
    EXPECT_EQ(constRef.getBits(), id.getBits());
    EXPECT_EQ(constRef.getPayloadBits(), payload);
    EXPECT_EQ(constRef.isUndefined(), id.isUndefined());
    EXPECT_TRUE(constRef == id);
    EXPECT_TRUE(id == constRef);

    // Assigning to the mutable proxy changes the referenced slot.
    IdRef mutableRef{&payload, &datatype};
    EXPECT_EQ(static_cast<Id>(mutableRef), id);
    const auto other = Id::makeFromInt(999);
    mutableRef = other;
    EXPECT_EQ(static_cast<Id>(mutableRef), other);
    EXPECT_EQ(payload, other.getPayloadBits());
    EXPECT_EQ(datatype, other.getDatatypeBits());
  }
}

// Test that assigning an `Id` or another `IdRef` writes through to the
// referenced slot.
TEST(IdRefTest, assignmentWritesThroughToTheReferencedSlot) {
  auto [datatype, payload] = getBitsCompat(Id::makeFromInt(1));
  IdRef ref{&payload, &datatype};

  // Assign an `Id`.
  ref = Id::makeFromInt(2);
  EXPECT_EQ(payload, Id::makeFromInt(2).getPayloadBits());
  EXPECT_EQ(datatype, Id::makeFromInt(2).getDatatypeBits());

  // Assign another `IdRef`, which copies the referenced value.
  auto [datatype2, payload2] = getBitsCompat(Id::makeFromInt(3));
  const IdRef other{&payload2, &datatype2};
  ref = other;
  EXPECT_EQ(static_cast<Id>(ref), Id::makeFromInt(3));
  EXPECT_EQ(payload, Id::makeFromInt(3).getPayloadBits());
}

// Test that `swap` exchanges the referenced values, not the pointers.
TEST(IdRefTest, swapExchangesTheReferencedValues) {
  auto [datatypeA, payloadA] = getBitsCompat(Id::makeFromInt(10));
  auto [datatypeB, payloadB] = getBitsCompat(Id::makeFromInt(20));
  const IdRef a{&payloadA, &datatypeA};
  const IdRef b{&payloadB, &datatypeB};
  swap(a, b);
  EXPECT_EQ(static_cast<Id>(a), Id::makeFromInt(20));
  EXPECT_EQ(static_cast<Id>(b), Id::makeFromInt(10));
  EXPECT_EQ(payloadA, Id::makeFromInt(20).getPayloadBits());
  EXPECT_EQ(payloadB, Id::makeFromInt(10).getPayloadBits());
}

// Test the comparison operators between proxies and `Id`s, between two
// proxies, and that the ordering is datatype-major like for `Id`.
TEST(IdRefTest, comparisonOperators) {
  const auto idSmall = Id::makeFromInt(1);
  auto [datatypeSmall, payloadSmall] = getBitsCompat(idSmall);
  auto [datatypeLarge, payloadLarge] = getBitsCompat(Id::makeFromInt(2));
  const ConstIdRef small{&payloadSmall, &datatypeSmall};
  const ConstIdRef large{&payloadLarge, &datatypeLarge};

  // Proxy versus `Id`, in both orders.
  EXPECT_TRUE(small < Id::makeFromInt(2));
  EXPECT_TRUE(Id::makeFromInt(1) < large);
  EXPECT_TRUE(small <= Id::makeFromInt(1));
  EXPECT_TRUE(large > Id::makeFromInt(1));
  EXPECT_TRUE(large >= Id::makeFromInt(2));
  EXPECT_TRUE(small != Id::makeFromInt(2));
  EXPECT_FALSE(Id::makeFromInt(2) == small);

  // Proxy versus proxy, also a const versus a mutable one.
  EXPECT_TRUE(small < large);
  EXPECT_TRUE(small <= large);
  EXPECT_TRUE(large > small);
  EXPECT_TRUE(large >= small);
  EXPECT_TRUE(small != large);
  EXPECT_FALSE(small == large);
  auto [datatypeSmallCopy, payloadSmallCopy] = getBitsCompat(idSmall);
  const IdRef mutableSmall{&payloadSmallCopy, &datatypeSmallCopy};
  EXPECT_TRUE(small == mutableSmall);
  EXPECT_TRUE(mutableSmall == small);

  // A `Bool` is smaller than any `Int`, like for `Id`.
  auto [datatypeBool, payloadBool] = getBitsCompat(Id::makeFromBool(true));
  auto [datatypeInt, payloadInt] = getBitsCompat(Id::makeFromInt(-1000));
  const ConstIdRef boolRef{&payloadBool, &datatypeBool};
  const ConstIdRef intRef{&payloadInt, &datatypeInt};
  EXPECT_TRUE(Id::makeFromBool(true) < Id::makeFromInt(-1000));
  EXPECT_TRUE(boolRef < intRef);
}

// Test that `<`, `<=`, `>` and `>=` of the proxies, which do not call
// `compareThreeWay` (see `isLess`), give the same results as those of `Id`, for
// a proxy and an `Id` in both orders and for two proxies.
TEST(IdRefTest, orderingOperatorsAgreeWithId) {
  const auto ids = sampleIds();
  for (const Id a : ids) {
    for (const Id b : ids) {
      auto [datatypeA, payloadA] = getBitsCompat(a);
      auto [datatypeB, payloadB] = getBitsCompat(b);
      const ConstIdRef refA{&payloadA, &datatypeA};
      const IdRef refB{&payloadB, &datatypeB};
      auto expectSameAsId = [&a, &b](const auto& left, const auto& right) {
        EXPECT_EQ(left < right, a < b) << a << ' ' << b;
        EXPECT_EQ(left <= right, a <= b) << a << ' ' << b;
        EXPECT_EQ(left > right, a > b) << a << ' ' << b;
        EXPECT_EQ(left >= right, a >= b) << a << ' ' << b;
      };
      expectSameAsId(refA, b);
      expectSameAsId(a, refB);
      expectSameAsId(refA, refB);
    }
  }
}

// Test that the comparisons of proxies of an `Id` of type `LocalVocabIndex`
// compare the words and not the bits, for a proxy and an `Id` and for two
// proxies. They take the rare path of `Id` (`compareThreeWayWithLocalVocab`).
TEST(IdRefTest, comparisonWithLocalVocabIndex) {
  using namespace ad_utility::testing;
  const auto* qec = getQec();
  const auto& ctx = qec->getLocalVocabContext();
  auto mkId = makeGetId(qec->getIndex());
  // The same word `<x>` in two different local vocabularies, so the two `Id`s
  // have different bits, but are equal. `<x>` and `<y>` are also in the
  // vocabulary of the index.
  auto getLocalVocabId = makeGetLocalVocabId();
  auto getOtherLocalVocabId = makeGetLocalVocabId();
  const Id localVocabId = getLocalVocabId(iriLocalVocabEntry("<x>", ctx));
  const Id otherLocalVocabId =
      getOtherLocalVocabId(iriLocalVocabEntry("<x>", ctx));
  ASSERT_NE(getBitsCompat(localVocabId), getBitsCompat(otherLocalVocabId));

  auto [datatypeX, payloadX] = getBitsCompat(localVocabId);
  auto [datatypeOtherX, payloadOtherX] = getBitsCompat(otherLocalVocabId);
  auto [datatypeY, payloadY] = getBitsCompat(mkId("<y>"));
  const ConstIdRef x{&payloadX, &datatypeX};
  const IdRef otherX{&payloadOtherX, &datatypeOtherX};
  const ConstIdRef vocabY{&payloadY, &datatypeY};

  // Proxy versus `Id`.
  EXPECT_TRUE(x == otherLocalVocabId);
  EXPECT_TRUE(x == mkId("<x>"));
  EXPECT_TRUE(x < mkId("<y>"));
  EXPECT_TRUE(x > Id::makeFromInt(42));
  EXPECT_FALSE(x == Id::makeFromInt(42));

  // Proxy versus proxy, both of type `LocalVocabIndex` or only one of them.
  EXPECT_TRUE(x == otherX);
  EXPECT_FALSE(x != otherX);
  EXPECT_TRUE(x <= otherX);
  EXPECT_TRUE(x < vocabY);
  EXPECT_TRUE(vocabY > otherX);
  EXPECT_FALSE(vocabY == x);
}

// Test that streaming a proxy prints the same as streaming the `Id`.
TEST(IdRefTest, streamingMatchesId) {
  for (const Id id : sampleIds()) {
    auto [datatype, payload] = getBitsCompat(id);
    const ConstIdRef ref{&payload, &datatype};
    std::ostringstream refStream;
    refStream << ref;
    std::ostringstream idStream;
    idStream << id;
    EXPECT_EQ(refStream.str(), idStream.str());
  }
}

// Test the restricted reference (what `auto x = column[i];` deduces): It has
// the read API, can be assigned to only if it is an rvalue, and converts to the
// full `IdRef`, which writes through for lvalues, too.
TEST(IdRefTest, restrictedReference) {
  using Restricted = IdRef::Base;
  using ConstRestricted = ConstIdRef::Base;

  // Writing is only possible for rvalues.
  static_assert(std::is_assignable_v<Restricted, Id>);
  static_assert(!std::is_assignable_v<Restricted&, Id>);
  static_assert(!std::is_assignable_v<const Restricted&, Id>);
  static_assert(std::is_assignable_v<Restricted, Restricted>);
  static_assert(!std::is_assignable_v<Restricted&, Restricted>);
  static_assert(!std::is_assignable_v<Restricted&, Restricted&>);
  static_assert(!std::is_assignable_v<ConstRestricted, Id>);

  // `IdRef` is the restricted reference plus lvalue assignment.
  static_assert(std::is_base_of_v<Restricted, IdRef>);
  static_assert(std::is_base_of_v<ConstRestricted, ConstIdRef>);
  static_assert(std::is_assignable_v<IdRef&, Id>);
  static_assert(!std::is_assignable_v<ConstIdRef&, Id>);
  static_assert(sizeof(IdRef) == sizeof(Restricted));

  for (const Id id : sampleIds()) {
    auto [datatype, payload] = getBitsCompat(id);
    const Restricted restricted{&payload, &datatype};

    // The read API is the same as for the full reference, and the restricted
    // and the full reference can be compared with each other.
    EXPECT_EQ(static_cast<Id>(restricted), id);
    EXPECT_EQ(restricted.getDatatype(), id.getDatatype());
    EXPECT_EQ(restricted.getBits(), id.getBits());
    EXPECT_EQ(restricted.getPayloadBits(), payload);
    EXPECT_EQ(restricted.isUndefined(), id.isUndefined());
    EXPECT_TRUE(restricted == id);
    EXPECT_TRUE(id == restricted);
    const IdRef full{&payload, &datatype};
    const ConstIdRef constFull{&payload, &datatype};
    EXPECT_TRUE(restricted == full);
    EXPECT_TRUE(restricted == constFull);
    EXPECT_FALSE(restricted < full);
    EXPECT_TRUE(restricted <= constFull);

    // Assigning to an rvalue writes through to the referenced slot.
    const Id second = Id::makeFromInt(7);
    Restricted{&payload, &datatype} = second;
    EXPECT_EQ(static_cast<Id>(restricted), second);
    auto [otherDatatype, otherPayload] = getBitsCompat(Id::makeFromInt(8));
    Restricted{&payload, &datatype} = Restricted{&otherPayload, &otherDatatype};
    EXPECT_EQ(static_cast<Id>(restricted), Id::makeFromInt(8));
    // Copying the referenced value does not rebind the pointers.
    otherPayload = Id::makeFromInt(9).getPayloadBits();
    EXPECT_EQ(static_cast<Id>(restricted), Id::makeFromInt(8));

    // The full reference can be created from the restricted one and writes
    // through to the same slot, also when assigned to as an lvalue.
    IdRef fromRestricted = restricted;
    const Id third = Id::makeFromInt(10);
    fromRestricted = third;
    EXPECT_EQ(static_cast<Id>(restricted), third);
    EXPECT_EQ(payload, third.getPayloadBits());
    EXPECT_EQ(datatype, third.getDatatypeBits());
  }
}

// Test that the mutable restricted reference converts to the const one, like
// `Id&` to `const Id&`, but not the other way round. Then the two have a common
// reference and are totally ordered with each other, which for example a sort
// with a const pivot row needs.
TEST(IdRefTest, mutableRestrictedReferenceConvertsToConst) {
  using Restricted = IdRef::Base;
  using ConstRestricted = ConstIdRef::Base;
  static_assert(std::is_convertible_v<Restricted, ConstRestricted>);
  static_assert(!std::is_convertible_v<ConstRestricted, Restricted>);
  static_assert(std::is_same_v<ql::remove_cvref_t<ql::common_reference_t<
                                   const Restricted&, const ConstRestricted&>>,
                               ConstRestricted>);
  static_assert(
      ql::concepts::totally_ordered_with<Restricted, ConstRestricted>);
#ifdef QLEVER_CPP_17
  // Also for the full references and `SplitLayoutId`, which for example
  // `ql::ranges::lower_bound` of an `Id` in a column needs (see the
  // `basic_common_reference` in `IdRef.h`). Not `Id`, which is the `ValueId`
  // in the legacy layout.
  static_assert(
      std::is_same_v<ql::common_reference_t<const SplitLayoutId&, ConstIdRef>,
                     ConstIdRef>);
  static_assert(
      std::is_same_v<ql::common_reference_t<SplitLayoutId&, IdRef>, IdRef>);
  static_assert(
      std::is_same_v<ql::common_reference_t<SplitLayoutId&, ConstIdRef>,
                     ConstIdRef>);
#endif

  for (const Id id : sampleIds()) {
    auto [datatype, payload] = getBitsCompat(id);
    const Restricted restricted{&payload, &datatype};
    const ConstRestricted converted = restricted;
    EXPECT_EQ(static_cast<Id>(converted), id);

    // The converted reference refers to the same slot, it sees a later write.
    const Id other = Id::makeFromInt(7);
    Restricted{&payload, &datatype} = other;
    EXPECT_EQ(static_cast<Id>(converted), other);

    // The mutable and the const reference can be compared with each other.
    EXPECT_TRUE(restricted == converted);
    EXPECT_FALSE(ql::ranges::less{}(restricted, converted));
    EXPECT_FALSE(ql::ranges::less{}(converted, restricted));
  }
}

constexpr bool idIsSplitLayoutId = std::is_same_v<Id, SplitLayoutId>;

// Test that with `USE_SPLIT_LAYOUT` an `IdRef` can be built from a
// `SplitLayoutId&` and a `ConstIdRef` also from a `const SplitLayoutId&`, but
// neither from a temporary, which would dangle. Without it, an `IdRef` refers
// to a legacy `ValueId` and cannot be built from a `SplitLayoutId` at all.
TEST(IdRefTest, conversionFromSplitLayoutId) {
  static_assert(std::is_convertible_v<SplitLayoutId&, IdRef> ==
                idIsSplitLayoutId);
  static_assert(std::is_convertible_v<SplitLayoutId&, ConstIdRef> ==
                idIsSplitLayoutId);
  static_assert(std::is_convertible_v<const SplitLayoutId&, ConstIdRef> ==
                idIsSplitLayoutId);
  static_assert(!std::is_constructible_v<IdRef, const SplitLayoutId&>);
  static_assert(!std::is_constructible_v<IdRef, SplitLayoutId&&>);
  static_assert(!std::is_constructible_v<ConstIdRef, SplitLayoutId&&>);
  static_assert(!std::is_constructible_v<ConstIdRef, const SplitLayoutId&&>);

  // A range algorithm like `ql::ranges::for_each` accepts a function with an
  // `IdRef` parameter only if it can also be called with an lvalue of the value
  // type of the range (`std::indirectly_unary_invocable`), which is the
  // `SplitLayoutId` with `USE_SPLIT_LAYOUT`.
  auto setToTrue = [](IdRef id) { id = Id::makeFromBool(true); };
  static_assert(ql::concepts::invocable<decltype(setToTrue)&, SplitLayoutId&> ==
                idIsSplitLayoutId);

  // A split column has to stay a range. With GCC it would not be one if the
  // restricted reference that `*it` returns could also be built from an `Id&`,
  // because then its common reference with `Id` is ambiguous.
  static_assert(ql::ranges::random_access_range<IdColumnRef>);
  static_assert(ql::ranges::random_access_range<ConstIdColumnRef>);
}

#ifdef QLEVER_CPP_17
// Test that in C++17 mode the common reference of the restricted reference
// that `*it` returns and an lvalue `SplitLayoutId` is the `IdRef`, or the
// `ConstIdRef` if one of the two is const (see `basic_common_reference` in
// `IdRef.h`).
TEST(IdRefTest, commonReferenceWithSplitLayoutId) {
  using Restricted = IdRef::Base;
  using ConstRestricted = ConstIdRef::Base;

  // Both mutable, in both orders.
  static_assert(
      std::is_same_v<ql::common_reference_t<Restricted&&, SplitLayoutId&>,
                     IdRef>);
  static_assert(
      std::is_same_v<ql::common_reference_t<SplitLayoutId&, Restricted&&>,
                     IdRef>);

  // One of the two const.
  static_assert(
      std::is_same_v<ql::common_reference_t<Restricted&&, const SplitLayoutId&>,
                     ConstIdRef>);
  static_assert(
      std::is_same_v<ql::common_reference_t<ConstRestricted&&, SplitLayoutId&>,
                     ConstIdRef>);
}
#endif

// The reference to an `Id` itself: the `IdRef` with `USE_SPLIT_LAYOUT`, where
// the `Id` is the `SplitLayoutId`, and a plain `Id&` without it, because the
// folded `Id` keeps its payload and its datatype in one word, to which no
// `IdRef` can refer.
using RefToId = std::conditional_t<idIsSplitLayoutId, IdRef, Id&>;
using ConstRefToId =
    std::conditional_t<idIsSplitLayoutId, ConstIdRef, const Id&>;

// Test that a reference to an `Id` reads the current value of the `Id`, and
// that assigning to it changes exactly this `Id`, with all its bits.
TEST(IdRefTest, referenceToAnId) {
  const auto ids = sampleIds();
  for (const Id original : ids) {
    for (const Id other : ids) {
      Id id = original;
      Id neighbour = Id::makeFromInt(-1);
      RefToId ref = id;
      ConstRefToId constRef = std::as_const(id);
      EXPECT_EQ(getBitsCompat(ref), getBitsCompat(original));
      EXPECT_EQ(getBitsCompat(constRef), getBitsCompat(original));

      // Assigning to the reference changes the `Id`, and only this `Id`.
      ref = other;
      EXPECT_EQ(getBitsCompat(id), getBitsCompat(other));
      EXPECT_EQ(neighbour, Id::makeFromInt(-1));

      // The references see a later change of the `Id` (they are no copies).
      id = original;
      EXPECT_EQ(getBitsCompat(ref), getBitsCompat(original));
      EXPECT_EQ(getBitsCompat(constRef), getBitsCompat(original));
    }
  }
}

// Test that a range algorithm accepts a function that takes a reference to an
// `Id` for a `std::vector<Id>` and changes its `Id`s in place.
TEST(IdRefTest, rangeAlgorithmOnAVectorWithIdRef) {
  std::vector<Id> vector = sampleIds();
  ql::ranges::for_each(vector, [](RefToId id) { id = Id::makeFromBool(true); });
  EXPECT_EQ(vector, std::vector<Id>(vector.size(), Id::makeFromBool(true)));
}

}  // namespace
