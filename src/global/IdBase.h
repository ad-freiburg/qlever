// Copyright 2026 The QLever Authors, in particular:
//
// 2022 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_GLOBAL_IDBASE_H
#define QLEVER_SRC_GLOBAL_IDBASE_H

#include <absl/base/casts.h>

#include <array>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

#include "backports/algorithm.h"
#include "backports/keywords.h"
#include "backports/three_way_comparison.h"
#include "global/Datatype.h"
#include "global/IdReadMixin.h"
#include "global/IndexTypes.h"
#include "index/IdBitRepresentation.h"
#include "rdfTypes/GeoPoint.h"
#include "util/Algorithm.h"
#include "util/CompilerExtensions.h"
#include "util/DateYearDuration.h"
#include "util/Exception.h"

namespace qlever {

// The common part of the two implementations of `Id` (the legacy
// `foldedValueId::ValueId` and
// `columnBasedIdTable::splitLayout::SplitLayoutId`). Both encode a value of one
// of the types from the `Datatype` enum as a datatype and a payload. Everything
// that only depends on these two is implemented here, once for both (CRTP).
// The read access to the value (`getDatatype`, `isUndefined`, the getters for
// each datatype, `visit` and `operator<<`) is in the base class `IdReadMixin`,
// which the proxy references to an `Id` also use.
//
// The template parameters are the `Derived` class itself, its bit
// representation `T` and the unsigned types of the payload and the datatype.
// The types are template parameters and not members of `Derived`, because
// `Derived` is still incomplete at the point where it derives from this class.
//
// The `Derived` class defines only how the datatype and the payload are stored
// (see also `checkDerived`):
// - The layout: `numDatatypeBits`, `numDataBits`, `numVocabIndexBits`,
//   `IntegerType`, `maxIndex` and `minPositiveDouble`. A payload with fewer
//   than 64 bits stores a 64-bit value (a `double` or a pointer) with its
//   lowest `64 - numDataBits` bits stripped (see
//   `IdReadMixin::numStrippedBits`).
// - The access to the bits: `getBits()`, `getDatatypeBits()`,
//   `getPayloadBits()` and the static `fromBits(T)` and
//   `fromBits(DatatypeType, PayloadType)`. This class adds
//   `fromBits(Datatype, PayloadType)`, so the `Derived` class needs
//   `using IdBase::fromBits;`, otherwise its own `fromBits` overloads hide it.
// - The order of the bits: `compareBitwiseImpl`, `lessBitwiseImpl`, `min()`,
//   `max()` and `incremented()`.
template <typename Derived, typename BitRepresentationT, typename PayloadTypeT,
          typename DatatypeTypeT>
class IdBase : public IdReadMixin<Derived, Derived, PayloadTypeT> {
  using ReadMixin = IdReadMixin<Derived, Derived, PayloadTypeT>;

 public:
  // ___________________________________________________________________________
  // Types and constants.

  // The members of the read mixin that are used below. They have to be named
  // here, because the mixin is a dependent base class.
  using ReadMixin::canBeComparedBitwise;
  using ReadMixin::getDatatype;
  using ReadMixin::getLocalVocabIndex;

  using T = BitRepresentationT;
  using PayloadType = PayloadTypeT;
  using DatatypeType = DatatypeTypeT;
  static_assert(std::is_unsigned_v<PayloadType>);
  static_assert(std::is_unsigned_v<DatatypeType>);

  // The largest representable integer value, see the `IntegerType` of the
  // `Derived` class. NOTE: This member may use `Derived`, because its
  // initializer is only instantiated where it is used.
  static constexpr int64_t maxInt = Derived::IntegerType::max();

  // ___________________________________________________________________________
  // The datatypes.

  // All types that store strings. Together, the IDs of all the items of these
  // types form a consecutive range of IDs when sorted. Within this range, the
  // IDs are ordered by their string values, not by their IDs (and hence also
  // not by their types).
  // TODO<joka921> `SecondaryVocabIndex` also stores strings, but it is
  // deliberately not listed here (yet): the IDs of that type are directly
  // adjacent to the ones listed here, but they are *not* ordered by their
  // string value, so listing them here would break the semantic (that is, by
  // string value) comparison of IDs in `ValueIdComparators.h`. Teaching that
  // comparison about the secondary vocabulary is a separate step.
  static constexpr std::array<Datatype, 2> stringTypes_{
      Datatype::VocabIndex, Datatype::LocalVocabIndex};

  // Assert that the types in `stringTypes_` are directly adjacent. This is
  // required to make the comparison of IDs in `ValueIdComparators.h` work.
  static constexpr Datatype maxStringType_ = ql::ranges::max(stringTypes_);
  static constexpr Datatype minStringType_ = ql::ranges::min(stringTypes_);
  static_assert(static_cast<size_t>(maxStringType_) -
                    static_cast<size_t>(minStringType_) + 1 ==
                stringTypes_.size());

  // The datatypes that the position of a word in the vocabularies of an index
  // can have, see `LocalVocabEntry::positionInVocab()`. The comparison of an
  // `Id` of type `LocalVocabIndex` with an `Id` of one of these types requires
  // that position (which may be expensive to compute); for all other datatypes
  // the comparison of the bits already yields the correct result, see
  // `compareThreeWay` below.
  //
  // NOTE: `EncodedVal` is not among them, because an IRI that is encoded
  // directly in an `Id` is never stored in a `LocalVocabEntry` (see
  // `toIdOrLocalVocabEntry`).
  static constexpr std::array<Datatype, 2> datatypesOfPositionInVocab_{
      Datatype::VocabIndex, Datatype::SecondaryVocabIndex};

  // Assert that `VocabIndex`, `LocalVocabIndex`, and `SecondaryVocabIndex` are
  // directly adjacent, in this order. The comparison of an `Id` of type
  // `LocalVocabIndex` with an `Id` of an unrelated datatype relies on this, see
  // `compareThreeWay` below.
  static_assert(static_cast<size_t>(Datatype::LocalVocabIndex) ==
                static_cast<size_t>(Datatype::VocabIndex) + 1);
  static_assert(static_cast<size_t>(Datatype::SecondaryVocabIndex) ==
                static_cast<size_t>(Datatype::LocalVocabIndex) + 1);

  // Return true iff `datatype` is one of the datatypes that the position of a
  // word in the vocabularies can have, see `datatypesOfPositionInVocab_`.
  static constexpr bool isDatatypeOfPositionInVocab(Datatype datatype) {
    return ad_utility::contains(datatypesOfPositionInVocab_, datatype);
  }

  // ___________________________________________________________________________
  // The values: the factory functions for each datatype (the getters are in
  // `IdReadMixin`).

  // Combine the datatype and the payload bits, see
  // `Derived::fromBits(DatatypeType, PayloadType)`.
  static constexpr Derived fromBits(Datatype datatype,
                                    PayloadType payload) noexcept {
    return Derived::fromBits(static_cast<DatatypeType>(datatype), payload);
  }

  // Create an `Id` of the `Undefined` type. There is only one such ID and it is
  // guaranteed to be smaller than all IDs of other types. This helps
  // implementing the correct join behavior in presence of undefined values.
  static constexpr Derived makeUndefined() noexcept {
    return Derived::fromBits(Datatype::Undefined, 0);
  }

  // Create an `Id` for a double value. If the payload has fewer than 64 bits,
  // the lowest bits of the mantissa are stripped (see `numStrippedBits`), so
  // that the precision is reduced from 53 to `53 - numStrippedBits()`
  // significant bits.
  // NOTE: This function is only `constexpr` in C++20 mode, where
  // `absl::bit_cast` is `std::bit_cast`. In C++17 mode it falls back to a
  // `memcpy`.
  static QL_CONSTEXPR Derived makeFromDouble(double d) {
    return Derived::fromBits(
        Datatype::Double,
        static_cast<PayloadType>(absl::bit_cast<uint64_t>(d) >>
                                 numStrippedBits()));
  }

  // Create an `Id` for a signed integer value. The integers that the
  // `IntegerType` of the `Derived` class can represent are stored exactly
  // (60 bits for the legacy `ValueId`, the full `int64_t` for the
  // `SplitLayoutId`). Other integers overflow according to the semantics of
  // `NBitInteger`.
  static constexpr Derived makeFromInt(int64_t i) {
    return Derived::fromBits(Datatype::Int, Derived::IntegerType::toNBit(i));
  }

  // Create an `Id` for a boolean value.
  static constexpr Derived makeFromBool(bool b) noexcept {
    return Derived::fromBits(Datatype::Bool, static_cast<PayloadType>(b));
  }

  // Create an `Id` for a boolean value, represented as "0" or "1" instead of
  // "false" or "true".
  static constexpr Derived makeBoolFromZeroOrOne(bool b) noexcept {
    auto bits = static_cast<PayloadType>(b);
    bits |= static_cast<PayloadType>(true) << 1;
    return Derived::fromBits(Datatype::Bool, bits);
  }

  // Create an `Id` for an unsigned index of one of the index types (see
  // `global/IndexTypes.h`). These types can represent values in the range
  // [0, `maxIndex`]. When `index` is outside of this range, an
  // `IndexTooLargeException` is thrown.
  static constexpr Derived makeFromVocabIndex(VocabIndex index) {
    return makeFromIndex(index.get(), Datatype::VocabIndex);
  }

  static constexpr Derived makeFromEncodedVal(PayloadType idx) {
    return makeFromIndex(idx, Datatype::EncodedVal);
  }

  static constexpr Derived makeFromTextRecordIndex(TextRecordIndex index) {
    return makeFromIndex(index.get(), Datatype::TextRecordIndex);
  }

  static Derived makeFromLocalVocabIndex(LocalVocabIndex index) {
    // The lowest `numStrippedBits()` bits of a `LocalVocabIndex` are always
    // zero, because of its alignment, so they can be stripped.
    // TODO<pas-kes> With the split layout nothing is stripped, so the
    // `alignas(16)` of `LocalVocabEntry` is only needed for the legacy layout.
    static_assert(alignof(decltype(*index)) >=
                  (size_t{1} << numStrippedBits()));
    return Derived::fromBits(
        Datatype::LocalVocabIndex,
        static_cast<PayloadType>(reinterpret_cast<uintptr_t>(index) >>
                                 numStrippedBits()));
  }

  static constexpr Derived makeFromWordVocabIndex(WordVocabIndex index) {
    return makeFromIndex(index.get(), Datatype::WordVocabIndex);
  }

  static constexpr Derived makeFromBlankNodeIndex(BlankNodeIndex index) {
    return makeFromIndex(index.get(), Datatype::BlankNodeIndex);
  }

  static constexpr Derived makeFromSecondaryVocabIndex(
      SecondaryVocabIndex index) {
    return makeFromIndex(index.get(), Datatype::SecondaryVocabIndex);
  }

  static constexpr Derived makeFromTripleTermIndex(TripleTermIndex index) {
    return makeFromIndex(index.get(), Datatype::TripleTermIndex);
  }

  // Store a `Date` object.
  // NOTE: This function cannot be `constexpr`, because
  // `DateYearOrDuration` is not a literal type.
  // TODO<pas-kes> The split layout has 4 more payload bits, which could give a
  // `Date` a higher precision (a finer time or a larger range of years).
  static Derived makeFromDate(DateYearOrDuration d) noexcept {
    return Derived::fromBits(Datatype::Date, absl::bit_cast<uint64_t>(d));
  }

  // Create an `Id` for a GeoPoint object (representing a POINT from WKT).
  static Derived makeFromGeoPoint(GeoPoint p) {
    return Derived::fromBits(Datatype::GeoPoint, p.toBitRepresentation());
  }

  // ___________________________________________________________________________
  // Comparison.

  // Comparison is performed on the datatype first and then on the payload bits
  // (as unsigned integers), see `compareBitwiseImpl` of the `Derived` class.
  // All values of the same `Datatype` are therefore adjacent to each other.
  // Unsigned index types are also ordered correctly. Signed integers are
  // ordered as follows: first the positive integers in order and then the
  // negative integers in order. For doubles it is first the positive doubles in
  // order, then the negative doubles in reversed order. This is a direct
  // consequence of comparing the bit representation of these values as
  // unsigned integers.
  //
  // Only the common case without a `LocalVocabIndex` is always inlined, the
  // rest is in `compareThreeWayWithLocalVocab` below, which is never inlined,
  // so that the inlined comparison stays small.
  //
  // NOTE: This is only `constexpr` in C++20 mode. GCC 8, which the C++17 CI job
  // uses, rejects the branches below in a relaxed-constexpr function
  // ("expression `<statement>` is not a constant expression"), and nothing
  // compares `Id`s at compile time anyway.
  //
  // NOTE: Unlike in `isLess` below, the check for `LocalVocabIndex` is
  // short-circuiting here. With the non-short-circuiting `|`, GCC compiles
  // `ql::compareThreeWay(a, b) < 0` into code with a branch on the equality of
  // the bits, which is several times slower if that branch is hard to predict.
  [[nodiscard]] AD_ALWAYS_INLINE QL_CONSTEXPR ql::strong_ordering
  compareThreeWay(const Derived& other) const {
    using enum Datatype;
    if (getDatatype() != LocalVocabIndex &&
        other.getDatatype() != LocalVocabIndex) [[likely]] {
      return derived().compareBitwiseImpl(other);
    }
    return compareThreeWayWithLocalVocab(other);
  }

  // The part of `compareThreeWay` above where at least one of the two `Id`s is
  // of type `LocalVocabIndex`.
  //
  // NOTE: An `Id` of type `LocalVocabIndex` does not carry its value in its
  // bits (they are a pointer), so it is ordered by the position that its word
  // has in the vocabularies of the index (see
  // `LocalVocabEntry::positionInVocab`). That position only has to be looked up
  // if the other `Id` is of one of the datatypes that such a position can have
  // (`datatypesOfPositionInVocab_`, see there). For all other datatypes the
  // comparison of the bits already yields the same result, because
  // `LocalVocabIndex` is directly adjacent to `VocabIndex` and
  // `SecondaryVocabIndex` (see the `static_assert`s above), so an `Id` of any
  // other datatype compares to the datatype bits of a `LocalVocabIndex` exactly
  // like it compares to the datatype bits of the position.
  [[nodiscard]] AD_NO_INLINE QL_CONSTEXPR ql::strong_ordering
  compareThreeWayWithLocalVocab(const Derived& other) const {
    using enum Datatype;
    const auto type = getDatatype();
    const auto otherType = other.getDatatype();
    if (type == LocalVocabIndex && otherType == LocalVocabIndex) [[unlikely]] {
      return ql::compareThreeWay(*getLocalVocabIndex(),
                                 *other.getLocalVocabIndex());
    }

    // Exactly one of the types is `LocalVocabIndex`. If the other one is a type
    // that a position in the vocabularies can have, then compare that position,
    // else fall through to the comparison of the bits, see the note above.
    // NOTE: The position is stored as an `Id` of the current build (see
    // `LocalVocabEntry::IdProxy`). The `else` branch only exists because the
    // tests also compile the other `Id` type, without these comparisons.
    // TODO<pas-kes> Template `LocalVocabEntry` on the `Id` (too intrusive for
    // this PR) and remove the `if constexpr`.
    if constexpr (std::is_same_v<T, IdBitRepresentation>) {
      // NOTE: GCC 11 issues a false positive warning here, so we try to avoid
      // it by being over-explicit about the branches here.
      if (isDatatypeOfPositionInVocab(type) && otherType == LocalVocabIndex) {
        return comparePositionInVocabToLocalVocab(
            LocalVocabEntry::IdProxy::make(derived().getBits()),
            other.getLocalVocabIndex());
      }
      if (type == LocalVocabIndex && isDatatypeOfPositionInVocab(otherType)) {
        auto inverseOrder = comparePositionInVocabToLocalVocab(
            LocalVocabEntry::IdProxy::make(other.getBits()),
            getLocalVocabIndex());
        return ql::compareThreeWay(0, inverseOrder);
      }
    } else {
      AD_THROW(
          "Only the `Id` of the current build can compare a `LocalVocabIndex` "
          "with an `Id` of another datatype");
    }

    // One of the types is `LocalVocabIndex`, and the other one is a non-string
    // type like `Int` or `Undefined`. Then the comparison of the bits
    // automatically compares by the datatype.
    return derived().compareBitwiseImpl(other);
  }

  // Return `compareThreeWay(left, right) < 0`, but for the common case without
  // a `LocalVocabIndex` via `lessBitwiseImpl` of the `Derived` class, which
  // needs no branch (see the comparison operators below).
  //
  // NOTE: The non-short-circuiting `|` makes GCC check both `Id`s for
  // `LocalVocabIndex` with a single branch instead of one branch per `Id`,
  // which makes for example `std::sort` on `Id`s measurably faster.
  AD_ALWAYS_INLINE static QL_CONSTEXPR bool isLess(const Derived& left,
                                                   const Derived& right) {
    using enum Datatype;
    // Two variables, because Clang warns about `|` on calls of functions.
    const bool leftIsLocal = left.getDatatype() == LocalVocabIndex;
    const bool rightIsLocal = right.getDatatype() == LocalVocabIndex;
    if (!(leftIsLocal | rightIsLocal)) [[likely]] {
      return left.lessBitwiseImpl(right);
    }
    return left.compareThreeWayWithLocalVocab(right) < 0;
  }

  // The same as a static function with two arguments, for the `operator<=>`
  // below.
  static QL_CONSTEXPR auto compareThreeWay(const Derived& left,
                                           const Derived& right) {
    return left.compareThreeWay(right);
  }

  // The comparison operators. They are hidden friends with two `Derived`
  // arguments and not members of this class: in C++20 a member `operator<=>`
  // with a `Derived` argument is ambiguous with its reversed candidate (both
  // need the conversion of one `Derived` to this base class), which breaks
  // `std::three_way_comparable` and thus the comparison of tuples of `Id`s.
  //
  // NOTE: `<`, `<=`, `>` and `>=` are not derived from `compareThreeWay` (as
  // the C++20 rewrite `(a <=> b) < 0` or `QL_DEFINE_CUSTOM_THREEWAY_OPERATOR`
  // would do), but call `isLess` above. GCC compiles `(a <=> b) < 0` into a
  // branch on `a == b` (to compute the `ql::strong_ordering`) and a second
  // comparison, and that branch is mispredicted often when equal and
  // different `Id`s alternate, for example in a sorted column with few
  // distinct values. `isLess` compares the bits only once and without a
  // branch.
#ifndef QLEVER_CPP_17
  friend auto operator<=>(const Derived& left, const Derived& right) {
    return compareThreeWay(left, right);
  }
#endif
  AD_ALWAYS_INLINE friend QL_CONSTEXPR bool operator<(const Derived& left,
                                                      const Derived& right) {
    return isLess(left, right);
  }
  AD_ALWAYS_INLINE friend QL_CONSTEXPR bool operator>(const Derived& left,
                                                      const Derived& right) {
    return isLess(right, left);
  }
  AD_ALWAYS_INLINE friend QL_CONSTEXPR bool operator<=(const Derived& left,
                                                       const Derived& right) {
    return !isLess(right, left);
  }
  AD_ALWAYS_INLINE friend QL_CONSTEXPR bool operator>=(const Derived& left,
                                                       const Derived& right) {
    return !isLess(left, right);
  }

  // Return true iff the two `Id`s are equal. Compare the bits first, and only
  // call `compareThreeWay` if the bits differ and one of the `Id`s is a
  // `LocalVocabIndex`.
  //
  // NOTE 1: Equal bits imply equal `Id`s (also for a `LocalVocabIndex`, where
  // the bits are a pointer to the entry). If neither `Id` is a
  // `LocalVocabIndex`, different bits imply different `Id`s.
  //
  // NOTE 2: The non-short-circuiting `|` allows the compiler to not branch on
  // `sameBits` (GCC does so), which is hard to predict when equal and
  // different `Id`s alternate (for example, small groups in a `GROUP BY`).
  friend QL_CONSTEXPR bool operator==(const Derived& left,
                                      const Derived& right) {
    using enum Datatype;
    const bool sameBits = left.getBits() == right.getBits();
    if (sameBits | (left.getDatatype() != LocalVocabIndex &&
                    right.getDatatype() != LocalVocabIndex)) [[likely]] {
      return sameBits;
    }
    return compareThreeWay(left, right) == 0;
  }

  friend QL_CONSTEXPR bool operator!=(const Derived& left,
                                      const Derived& right) {
    return !(left == right);
  }

  // When there are no local vocab entries, then comparison can only be done
  // on the underlying bits, which allows much better code generation (e.g.
  // vectorization). In particular, this method should for example be used
  // during index building.
  // NOTE: This is only `constexpr` in C++20 mode, for the same reason as
  // `compareThreeWay` above.
  QL_CONSTEXPR auto compareWithoutLocalVocab(const Derived& other) const {
    // NOTE: If this static assertion is violated at some point, make sure to
    // check all callers of this function if they are still correct.
    static_assert(isOnlyLocalVocabNotBitwiseComparable);
    AD_EXPENSIVE_CHECK(canBeComparedBitwise());
    AD_EXPENSIVE_CHECK(other.canBeComparedBitwise());
    return derived().compareBitwiseImpl(other);
  }

  // ___________________________________________________________________________
  // Hashing.

  // Enable hashing in abseil for `Id` (required by `ad_utility::HashSet` and
  // `ad_utility::HashMap`).
  template <typename H>
  friend H AbslHashValue(H h, const Derived& id) {
    // Adding 0/1 to the hash is required to ensure that for two unequal
    // elements the hash expansions of neither is a suffix of the other. This is
    // a property that absl requires for hashes. The hash expansion is the list
    // of simpler values actually being hashed (here: bits or hash expansion of
    // the LocalVocabEntry).
    if (id.getDatatype() != Datatype::LocalVocabIndex) {
      static_assert(isOnlyLocalVocabNotBitwiseComparable);
      return H::combine(std::move(h), id.getBits(), 0);
    }
    auto [lower, upper] = id.getLocalVocabIndex()->positionInVocab();
    if (upper != lower) {
      return H::combine(std::move(h), lower.get(), 0);
    }
    return H::combine(std::move(h), *id.getLocalVocabIndex(), 1);
  }

  // ___________________________________________________________________________
  // Functions for algorithms.

  // Lambdas that forward to the member function of the same name (without the
  // suffix `L`). Unlike a pointer-to-member like `&Id::isUndefined`, they also
  // work for proxy types that provide the same member functions, like the
  // elements of a column view that does not store `Id`s.
  static constexpr auto isUndefinedL = [](const auto& id) {
    return id.isUndefined();
  };

  static constexpr auto isDefinedL = [](const auto& id) {
    return !id.isUndefined();
  };

  static constexpr auto getBitsL = [](const auto& id) { return id.getBits(); };

  static constexpr auto getDatatypeL = [](const auto& id) {
    return id.getDatatype();
  };

  // `fromBits(T)` as a single function and not an overload set, so that it can
  // be passed to an algorithm directly, like the lambdas above. It only takes
  // the bit representation `T`.
  static constexpr Derived fromBitsL(T bits) { return Derived::fromBits(bits); }

  // ___________________________________________________________________________
  // Check what the `Derived` class has to define, see the comment at the
  // beginning of the class. This is a function, because `Derived` is incomplete
  // at the point where it derives from this class, so the `Derived` classes
  // call it in a `static_assert` after their definition.
  static constexpr bool checkDerived() {
    static_assert(std::is_base_of_v<IdBase, Derived>);
    static_assert(Derived::numDataBits <= 8 * sizeof(PayloadType));
    static_assert(Derived::numDatatypeBits <= 8 * sizeof(DatatypeType));
    static_assert(Derived::numVocabIndexBits <= Derived::numDataBits);
    static_assert(Derived::numDataBits >= GeoPoint::numDataBits);
    return true;
  }

 private:
  // Access the `Derived` class (CRTP).
  constexpr const Derived& derived() const {
    return static_cast<const Derived&>(*this);
  }

  using ReadMixin::numStrippedBits;

  // Helper function for the implementation of the unsigned index types. The
  // check is only needed if an index can be larger than `maxIndex`, and only
  // then the `Derived` class has to define the `IndexTooLargeException`.
  template <typename Index>
  static constexpr Derived makeFromIndex(Index id, Datatype type) {
    if constexpr (Derived::maxIndex < std::numeric_limits<Index>::max()) {
      if (id > Derived::maxIndex) {
        throw typename Derived::IndexTooLargeException(id);
      }
    }
    return Derived::fromBits(type, static_cast<PayloadType>(id));
  }

  // Compare the bits of an `Id` whose datatype is one of
  // `datatypesOfPositionInVocab_` with a `LocalVocabIndex`. For details see
  // `LocalVocabEntry::positionInVocab()`.
  static ql::strong_ordering comparePositionInVocabToLocalVocab(
      LocalVocabEntry::IdProxy otherId, ::LocalVocabIndex localVocabIndex) {
    auto [lowerBound, upperBound] = localVocabIndex->positionInVocab();
    if (otherId < lowerBound) {
      return ql::strong_ordering::less;
    }
    if (otherId >= upperBound) {
      return ql::strong_ordering::greater;
    }
    return ql::strong_ordering::equal;
  }
};

}  // namespace qlever

#endif  // QLEVER_SRC_GLOBAL_IDBASE_H
