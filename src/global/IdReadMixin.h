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

#include <array>
#include <cmath>
#include <cstdint>
#include <functional>
#include <ostream>
#include <string>
#include <string_view>

#include "backports/keywords.h"
#include "global/Datatype.h"
#include "global/IndexTypes.h"
#include "rdfTypes/GeoPoint.h"
#include "util/DateYearDuration.h"
#include "util/Exception.h"
#include "util/TypeTraits.h"

namespace qlever {

// The type of the single undefined value, see `getUndefined` below. Not a
// member of `IdReadMixin`, so that an `Id` and a reference to it return the
// same type.
struct IdUndefinedType {};

// A CRTP mixin with the read access to the value of an `Id`: the datatype and
// the getters for each datatype. It is used by `IdBase` for the `Id` itself,
// and by the proxy references to an `Id` that is not stored as one object (see
// `engine/idTable/splitLayout/IdRef.h`), so that both decode the bits in the
// same way.
//
// The template parameters are the `Derived` class itself, the `Id` type whose
// layout the bits have (`numDataBits`, `IntegerType` and `makeUndefined()`; for
// `IdBase` this is `Derived` itself) and the unsigned type of the payload. The
// `Derived` class only has to define `getDatatypeBits()`, `getPayloadBits()`
// and `getBits()`. `Derived` and `IdType` may still be incomplete where they
// derive from this class, because they are only used inside the function
// bodies.
template <typename Derived, typename IdTypeT, typename PayloadTypeT>
class IdReadMixin {
  using IdType = IdTypeT;

 public:
  using PayloadType = PayloadTypeT;

  // A struct that represents the single undefined value. This is required for
  // generic code like in the `visit` method.
  using UndefinedType = IdUndefinedType;

  // A mapping that decides if a Datatype is bitwise comparable or not. See
  // `canBeComparedBitwise()` below.
  static constexpr std::array<bool, qlever::enumSize<Datatype>>
      isTypeBitwiseComparable_{true, true, true, true, true, false, true,
                               true, true, true, true, true, true,  true};

  // Constant to be used in `static_assert` statements to indicate that
  // behavior is relying on the local vocab entry to be the only datatype that
  // is not bitwise comparable.
  static constexpr bool isOnlyLocalVocabNotBitwiseComparable =
      !isTypeBitwiseComparable_.at(
          static_cast<size_t>(Datatype::LocalVocabIndex));

  // The datatype, as the `Datatype` enum.
  [[nodiscard]] constexpr Datatype getDatatype() const noexcept {
    return static_cast<Datatype>(derived().getDatatypeBits());
  }

  // An ID is considered trivial, if its datatype is trivial (see
  // `isDatatypeTrivial` in `Datatype.h`).
  constexpr bool isTrivial() const { return isDatatypeTrivial(getDatatype()); }

  // An `Id` is considered bitwise comparable if the mapping at
  // `isTypeBitwiseComparable_` says so. This is currently the case for all
  // datatypes except for the local vocab index.
  constexpr bool canBeComparedBitwise() const {
    static_assert(isOnlyLocalVocabNotBitwiseComparable);
    return isTypeBitwiseComparable_.at(static_cast<size_t>(getDatatype()));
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
  // Access the `Derived` class (CRTP).
  constexpr const Derived& derived() const {
    return static_cast<const Derived&>(*this);
  }
};

}  // namespace qlever

#endif  // QLEVER_SRC_GLOBAL_IDREADMIXIN_H
