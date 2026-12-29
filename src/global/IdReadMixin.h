// Copyright 2026 The QLever Authors, in particular:
//
// 2022 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_GLOBAL_IDREADMIXIN_H
#define QLEVER_SRC_GLOBAL_IDREADMIXIN_H

#include <absl/base/casts.h>
#include <absl/strings/str_format.h>

#include <cmath>
#include <cstdint>
#include <functional>
#include <ostream>
#include <string>
#include <string_view>
#include <type_traits>

#include "backports/keywords.h"
#include "backports/three_way_comparison.h"
#include "global/Datatype.h"
#include "global/IndexTypes.h"
#include "rdfTypes/GeoPoint.h"
#include "util/CompilerExtensions.h"
#include "util/DateYearDuration.h"
#include "util/Exception.h"
#include "util/TypeTraits.h"

namespace qlever {

// The type of the single undefined value, see `getUndefined` below. Not a
// member of `IdReadMixin`, so that an `Id` and a reference to it return the
// same type.
struct IdUndefinedType {};

// A CRTP mixin with the read access to the value of an `Id`: the datatype, the
// getters for each datatype and the comparisons. It is used by `IdBase` for the
// `Id` itself, and by the proxy references to an `Id` that is not stored as one
// object (see `engine/idTable/splitLayout/IdRef.h`), so that both decode and
// compare the bits in the same way.
//
// The template parameters are the `Derived` class itself, the `Id` type whose
// layout the bits have (`numDataBits`, `IntegerType`, `makeUndefined()`,
// `fromBits(DatatypeType, PayloadType)`, `compareThreeWayWithLocalVocab` and
// the comparisons of the bits, see `compareThreeWay` below; for `IdBase` this
// is `Derived` itself) and the unsigned type of the payload. The `Derived`
// class only has to define `getDatatypeBits()`, `getPayloadBits()` and
// `getBits()`. `Derived` and `IdType` may still be incomplete where they derive
// from this class, because they are only used inside the function bodies.
template <typename Derived, typename IdTypeT, typename PayloadTypeT>
class IdReadMixin {
  using IdType = IdTypeT;

 public:
  using PayloadType = PayloadTypeT;

  // A struct that represents the single undefined value. This is required for
  // generic code like in the `visit` method.
  using UndefinedType = IdUndefinedType;

  // The datatype, as the `Datatype` enum.
  [[nodiscard]] constexpr Datatype getDatatype() const noexcept {
    return static_cast<Datatype>(derived().getDatatypeBits());
  }

  // An ID is considered trivial, if its datatype is trivial (see
  // `isDatatypeTrivial` in `Datatype.h`).
  constexpr bool isTrivial() const { return isDatatypeTrivial(getDatatype()); }

  // An `Id` can be compared bitwise if its datatype can (see
  // `isDatatypeBitwiseComparable` in `Datatype.h`).
  constexpr bool canBeComparedBitwise() const {
    return isDatatypeBitwiseComparable(getDatatype());
  }

  // Returns an object of `UndefinedType`. In many scenarios this function is
  // unnecessary because `getDatatype() == Undefined` already identifies the
  // single undefined value correctly, but it is very useful for generic code
  // like the `visit` member function.
  [[nodiscard]] constexpr UndefinedType getUndefined() const noexcept {
    return {};
  }

  // Same result as `derived() == IdType::makeUndefined()`, but compares only
  // the bits, without the `LocalVocabIndex` path of the comparison, for which
  // GCC keeps a 16-byte `Id` on the stack in every call.
  [[nodiscard]] QL_CONSTEXPR bool isUndefined() const noexcept {
    return derived().getBits() == IdType::makeUndefined().getBits();
  }

  // Obtain the `double` that this `Id` encodes. If `getDatatype() != Double`
  // then the result is unspecified.
  //
  // NOTE: This function is only `constexpr` in C++20 mode, where
  // `absl::bit_cast` is `std::bit_cast`. In C++17 mode it falls back to a
  // `memcpy`.
  [[nodiscard]] QL_CONSTEXPR double getDouble() const noexcept {
    return absl::bit_cast<double>(
        static_cast<uint64_t>(derived().getPayloadBits()) << numStrippedBits());
  }

  // Return true iff this `Id` is a `Double` that is NaN. Note that there are
  // many different NaN `Id`s (with a different sign or payload), which are all
  // NaN, but not equal according to `operator==`.
  //
  // NOTE: The non-short-circuiting `&` avoids a branch on the datatype, which
  // is hard to predict if `Double`s and other datatypes alternate (in a
  // microbenchmark of `sameTerm`, this was up to 2.5x faster than `&&`). The
  // operands are named variables, because Clang warns about a `&` of two
  // `bool`s with function calls (`-Wbitwise-instead-of-logical`).
  [[nodiscard]] bool isNaN() const noexcept {
    const bool isDouble = getDatatype() == Datatype::Double;
    const bool isNaNIfDouble = std::isnan(getDouble());
    return isDouble & isNaNIfDouble;
  }

  // Obtain the signed integer that this `Id` encodes. If `getDatatype() != Int`
  // then the result is unspecified.
  [[nodiscard]] constexpr int64_t getInt() const noexcept {
    return IdType::IntegerType::fromNBit(derived().getPayloadBits());
  }

  // Obtain the boolean value.
  [[nodiscard]] constexpr bool getBool() const noexcept {
    return static_cast<bool>(derived().getPayloadBits() & 1);
  }

  // Obtain the boolean value as a string view. In particular, return either
  // `true`, `false`, `0` , or `1`, depending on whether the value was created
  // via `makeFromBool` or `makeBoolFromZeroOrOne` (see `IdBase`).
  [[nodiscard]] constexpr std::string_view getBoolLiteral() const noexcept {
    if (derived().getPayloadBits() & 0b10) {
      return getBool() ? "1" : "0";
    }
    return getBool() ? "true" : "false";
  }

  // Obtain the unsigned index that this `Id` encodes. If `getDatatype()` is not
  // the index type that the respective getter below is named after, then the
  // result is unspecified.
  [[nodiscard]] constexpr VocabIndex getVocabIndex() const noexcept {
    return VocabIndex::make(derived().getPayloadBits());
  }

  [[nodiscard]] constexpr PayloadType getEncodedVal() const noexcept {
    return derived().getPayloadBits();
  }

  [[nodiscard]] constexpr TextRecordIndex getTextRecordIndex() const noexcept {
    return TextRecordIndex::make(derived().getPayloadBits());
  }

  [[nodiscard]] LocalVocabIndex getLocalVocabIndex() const noexcept {
    return reinterpret_cast<LocalVocabIndex>(
        static_cast<uintptr_t>(derived().getPayloadBits())
        << numStrippedBits());
  }

  [[nodiscard]] constexpr WordVocabIndex getWordVocabIndex() const noexcept {
    return WordVocabIndex::make(derived().getPayloadBits());
  }

  [[nodiscard]] constexpr BlankNodeIndex getBlankNodeIndex() const noexcept {
    return BlankNodeIndex::make(derived().getPayloadBits());
  }

  [[nodiscard]] constexpr SecondaryVocabIndex getSecondaryVocabIndex()
      const noexcept {
    return SecondaryVocabIndex::make(derived().getPayloadBits());
  }

  [[nodiscard]] constexpr TripleTermIndex getTripleTermIndex() const noexcept {
    return TripleTermIndex::make(derived().getPayloadBits());
  }

  // Load a `Date` object.
  //
  // NOTE: This function cannot be `constexpr`, because `DateYearOrDuration` is
  // not a literal type.
  DateYearOrDuration getDate() const noexcept {
    return absl::bit_cast<DateYearOrDuration>(
        static_cast<uint64_t>(derived().getPayloadBits()));
  }

  // Obtain a new `GeoPoint` object representing the pair of coordinates that
  // this `Id` encodes. If `getDatatype() != GeoPoint` then the result is
  // unspecified.
  GeoPoint getGeoPoint() const {
    return GeoPoint::fromBitRepresentation(derived().getPayloadBits());
  }

  // Similar to `std::visit` for `std::variant`. First gets the datatype and
  // then calls `visitor(getTYPE)` where `getTYPE` is the correct getter method
  // for the datatype (e.g. `getDouble` for `Datatype::Double`). Visitor must
  // be callable with all of the possible return types of the `getTYPE`
  // functions.
  // TODO<joka921> This currently still has limited functionality because
  // VocabIndex, LocalVocabIndex, TextRecordIndex,  and EncodedVal are all of
  // the same type `uint64_t` and the visitor cannot distinguish between them.
  // Create strong types for these indices and make the `Id` class use them.
  template <typename Visitor>
  decltype(auto) visit(Visitor&& visitor) const {
    switch (getDatatype()) {
      case Datatype::Undefined:
        return std::invoke(visitor, getUndefined());
      case Datatype::Bool:
        return std::invoke(visitor, getBool());
      case Datatype::Double:
        return std::invoke(visitor, getDouble());
      case Datatype::Int:
        return std::invoke(visitor, getInt());
      case Datatype::EncodedVal:
        return std::invoke(visitor, getEncodedVal());
      case Datatype::VocabIndex:
        return std::invoke(visitor, getVocabIndex());
      case Datatype::LocalVocabIndex:
        return std::invoke(visitor, getLocalVocabIndex());
      case Datatype::TextRecordIndex:
        return std::invoke(visitor, getTextRecordIndex());
      case Datatype::WordVocabIndex:
        return std::invoke(visitor, getWordVocabIndex());
      case Datatype::Date:
        return std::invoke(visitor, getDate());
      case Datatype::GeoPoint:
        return std::invoke(visitor, getGeoPoint());
      case Datatype::BlankNodeIndex:
        return std::invoke(visitor, getBlankNodeIndex());
      case Datatype::SecondaryVocabIndex:
        return std::invoke(visitor, getSecondaryVocabIndex());
      case Datatype::TripleTermIndex:
        return std::invoke(visitor, getTripleTermIndex());
    }
    AD_FAIL();
  }

  // ___________________________________________________________________________
  // Comparisons. The static functions take two `Id`s or references to `Id`s in
  // any combination (everything with the read access of this mixin and the
  // layout of `IdType`), so that an `Id` and a reference are compared by the
  // same code.
  //
  // The order is the order of the bits of `IdType`, first by the datatype and
  // then by the payload as an unsigned integer. All values of the same
  // `Datatype` are therefore adjacent to each other. Unsigned index types are
  // also ordered correctly. Signed integers are ordered as follows: first the
  // positive integers in order and then the negative integers in order. For
  // doubles it is first the positive doubles in order, then the negative
  // doubles in reversed order. This is a direct consequence of comparing the
  // bits of these values as unsigned integers.
  //
  // The exception is the `LocalVocabIndex`, whose bits are a pointer (see
  // `compareThreeWayWithLocalVocab` of `IdBase`). Only the common case without
  // a `LocalVocabIndex` is always inlined, it compares the bits via the static
  // `compareBitwiseImpl`, `lessBitwiseImpl` and `equalBitwiseImpl` of
  // `IdType`. The rest is in `compareWithLocalVocab` below, so that the inlined
  // comparison stays small.
  //
  // NOTE 1: Unlike in `isLess` below, the check for `LocalVocabIndex` is
  // short-circuiting here. With the non-short-circuiting `|`, GCC compiles
  // `ql::compareThreeWay(a, b) < 0` into code with a branch on the equality of
  // the bits, which is several times slower if that branch is hard to predict.
  //
  // NOTE 2: This is only `constexpr` in C++20 mode. GCC 8, which the C++17 CI
  // job uses, rejects the branches below in a relaxed-constexpr function
  // ("expression `<statement>` is not a constant expression"), and nothing
  // compares `Id`s at compile time anyway.
  template <typename A, typename B>
  [[nodiscard]] AD_ALWAYS_INLINE static QL_CONSTEXPR ql::strong_ordering
  compareThreeWay(const A& a, const B& b) {
    if (a.getDatatype() != Datatype::LocalVocabIndex &&
        b.getDatatype() != Datatype::LocalVocabIndex) [[likely]] {
      return IdType::compareBitwiseImpl(a, b);
    }
    return compareWithLocalVocab(a, b);
  }

  // The same as a member function.
  template <typename Other>
  [[nodiscard]] AD_ALWAYS_INLINE QL_CONSTEXPR ql::strong_ordering
  compareThreeWay(const Other& other) const {
    return compareThreeWay(derived(), other);
  }

  // Return `compareThreeWay(a, b) < 0`, but for the common case without a
  // `LocalVocabIndex` via `lessBitwiseImpl` of `IdType`, which needs no branch.
  //
  // NOTE: The non-short-circuiting `|` makes GCC check both for
  // `LocalVocabIndex` with a single branch instead of one branch each, which
  // makes for example `std::sort` on `Id`s measurably faster. The operands are
  // named variables, because Clang warns about `|` on calls of functions.
  template <typename A, typename B>
  [[nodiscard]] AD_ALWAYS_INLINE static QL_CONSTEXPR bool isLess(const A& a,
                                                                 const B& b) {
    const bool aIsLocal = a.getDatatype() == Datatype::LocalVocabIndex;
    const bool bIsLocal = b.getDatatype() == Datatype::LocalVocabIndex;
    if (!(aIsLocal | bIsLocal)) [[likely]] {
      return IdType::lessBitwiseImpl(a, b);
    }
    return compareWithLocalVocab(a, b) < 0;
  }

  // Return true iff `a` and `b` are equal. If neither is a `LocalVocabIndex`,
  // this is the equality of the bits.
  //
  // NOTE: The branch is only on the datatypes, which is easy to predict, and
  // not on the equality of the bits, which is hard to predict when equal and
  // different `Id`s alternate (for example, small groups in a `GROUP BY`). GCC
  // compiles this to fewer instructions than a check of the equal bits first,
  // and in loops without a branch on the result.
  template <typename A, typename B>
  [[nodiscard]] AD_ALWAYS_INLINE static QL_CONSTEXPR bool isEqual(const A& a,
                                                                  const B& b) {
    if (a.getDatatype() != Datatype::LocalVocabIndex &&
        b.getDatatype() != Datatype::LocalVocabIndex) [[likely]] {
      return IdType::equalBitwiseImpl(a, b);
    }
    return compareWithLocalVocab(a, b) == 0;
  }

  // When there are no local vocab entries, then comparison can only be done
  // on the underlying bits, which allows much better code generation (e.g.
  // vectorization). In particular, this method should for example be used
  // during index building.
  //
  // NOTE: This is only `constexpr` in C++20 mode, for the same reason as
  // `compareThreeWay` above.
  template <typename Other>
  QL_CONSTEXPR ql::strong_ordering compareWithoutLocalVocab(
      const Other& other) const {
    // NOTE: If this static assertion is violated at some point, make sure to
    // check all callers of this function if they are still correct.
    static_assert(isOnlyLocalVocabNotBitwiseComparable);
    AD_EXPENSIVE_CHECK(canBeComparedBitwise());
    AD_EXPENSIVE_CHECK(other.canBeComparedBitwise());
    return IdType::compareBitwiseImpl(derived(), other);
  }

  // This operator is only for debugging and testing. It returns a
  // human-readable representation.
  friend std::ostream& operator<<(std::ostream& ostr, const Derived& id) {
    ostr << toString(id.getDatatype())[0] << ':';
    if (id.getDatatype() == Datatype::Undefined) {
      return ostr << id.getPayloadBits();
    }

    auto visitor = [&ostr](auto&& value) {
      using ValueType = decltype(value);
      if constexpr (ad_utility::isSimilar<ValueType, UndefinedType>) {
        // already handled above
        AD_FAIL();
      } else if constexpr (ad_utility::isSimilar<ValueType, double>) {
        // NOTE: `%f` is what `std::to_string` did for floating-point values
        // before C++26. Since C++26, it produces the shortest round-trip
        // representation instead (`42` instead of `42.000000`).
        ostr << absl::StrFormat("%f", value);
      } else if constexpr (ad_utility::SimilarToAny<ValueType, int64_t,
                                                    uint64_t>) {
        ostr << std::to_string(value);
      } else if constexpr (ad_utility::isSimilar<ValueType, bool>) {
        ostr << (value ? "true" : "false");
      } else if constexpr (ad_utility::isSimilar<ValueType,
                                                 DateYearOrDuration>) {
        ostr << value.toStringAndType().first;
      } else if constexpr (ad_utility::isSimilar<ValueType, GeoPoint>) {
        ostr << value.toStringRepresentation();
      } else if constexpr (ad_utility::isSimilar<ValueType, LocalVocabIndex>) {
        AD_CORRECTNESS_CHECK(value != nullptr);
        ostr << value->toStringRepresentation();
      } else {
        // `ValueType` is one of the remaining index types, all of which wrap a
        // `uint64_t` (see `global/IndexTypes.h`).
        ostr << std::to_string(value.get());
      }
    };
    id.visit(visitor);
    return ostr;
  }

 protected:
  // The number of lowest bits of a 64-bit value (a `double` or a pointer) that
  // are stripped to store it in the payload: 4 for the legacy `ValueId` with
  // its 60 payload bits, 0 for the `SplitLayoutId`.
  static constexpr int numStrippedBits() {
    // A payload with more than 64 bits would need a different storage of these
    // 64-bit values, so it is not supported.
    static_assert(IdType::numDataBits <= 64);
    return 64 - static_cast<int>(IdType::numDataBits);
  }

 private:
  // The comparison where at least one of `a` and `b` is a `LocalVocabIndex`.
  // Two `IdType`s go directly to `compareThreeWayWithLocalVocab` of `IdBase`.
  // For a reference, only the bits are passed, and the `IdType`s are built in
  // `compareBitsWithLocalVocab` below.
  //
  // NOTE: This way, the inlined callers need no stack. With an `Id` on the
  // stack, GCC adds a stack protector to every comparison.
  template <typename A, typename B>
  AD_ALWAYS_INLINE static QL_CONSTEXPR ql::strong_ordering
  compareWithLocalVocab(const A& a, const B& b) {
    if constexpr (std::is_same_v<A, IdType> && std::is_same_v<B, IdType>) {
      return a.compareThreeWayWithLocalVocab(b);
    } else {
      return compareBitsWithLocalVocab(a.getDatatypeBits(), a.getPayloadBits(),
                                       b.getDatatypeBits(), b.getPayloadBits());
    }
  }

  // Build the two `IdType`s from their bits and compare them via
  // `compareThreeWayWithLocalVocab` of `IdBase`.
  //
  // NOTE: This is a template only because `IdType` (and with it its
  // `DatatypeType`) is still incomplete where this class is instantiated.
  template <typename DatatypeType>
  AD_NO_INLINE static QL_CONSTEXPR ql::strong_ordering
  compareBitsWithLocalVocab(DatatypeType typeA, PayloadType payloadA,
                            DatatypeType typeB, PayloadType payloadB) {
    return IdType::fromBits(typeA, payloadA)
        .compareThreeWayWithLocalVocab(IdType::fromBits(typeB, payloadB));
  }

  // Access the `Derived` class (CRTP). The `static_assert` can't be at the
  // class scope, because the `Derived` class is incomplete there.
  constexpr const Derived& derived() const {
    static_assert(std::is_base_of_v<IdReadMixin, Derived>);
    return static_cast<const Derived&>(*this);
  }
};

}  // namespace qlever

#endif  // QLEVER_SRC_GLOBAL_IDREADMIXIN_H
