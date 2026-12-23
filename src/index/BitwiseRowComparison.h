// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_BITWISEROWCOMPARISON_H
#define QLEVER_SRC_INDEX_BITWISEROWCOMPARISON_H

#include <array>
#include <cstddef>

#include "global/Id.h"
#include "util/CompilerExtensions.h"
#include "util/Exception.h"

// Lexicographic comparisons of two rows of `Id`s by the bits of a fixed set of
// columns. They are only correct if none of the compared `Id`s belongs to a
// local vocabulary, which is always the case during the index build. Comparing
// the bits is much cheaper than the general comparison of `Id`s.
//
// A row is anything with an `operator[]` that yields an `Id` or a reference to
// an `Id` (a `Row`, a row reference of an `IdTable`, a `std::array<Id, N>`).
// The two rows of a comparison may have different types.
namespace qlever::bitwiseRowComparison {

// Return the binary representation of the given `id` and make sure (using
// `AD_EXPENSIVE_CHECK`) that it can be compared bitwise.
constexpr Id::T bitsOfIdWithoutLocalVocab(Id id) {
  AD_EXPENSIVE_CHECK(id.canBeComparedBitwise());
  return id.getBits();
}

// Return the binary representation (see `bitsOfIdWithoutLocalVocab` above) of
// the cells of the `row` with the given column indices `Cols`. With the legacy
// layout of an `Id`, the resulting `std::array`s compare lexicographically,
// which makes the comparison of rows by these columns really cheap. Note: In a
// micro benchmark (sorting 5M rows with various distributions of duplicates)
// materializing the arrays was as fast as a handwritten comparison of the bits
// with an early exit, and both were 20-35% faster than comparing the `Id`s
// themselves.
template <size_t... Cols>
inline constexpr auto pickBitsOfColumns =
    [](const auto& row) -> std::array<Id::T, sizeof...(Cols)> {
  return {bitsOfIdWithoutLocalVocab(row[Cols])...};
};

namespace detail {
#ifdef QLEVER_USE_SPLIT_LAYOUT
// Compare the cells of the column `col` of the rows `a` and `b` by their bits:
// first by the datatype, then by the payload. Return `true` if the cells
// differ, and then set `isLess` to whether the cell of `a` is the smaller one.
//
// NOTE: With the split layout, materializing the bits of all the columns (see
// `pickBitsOfColumns`) is expensive: each `Id::T` has 16 bytes including the
// padding, and the cells of a row reference are scattered over two arrays per
// column. Reading the datatype and the payload directly, and only for the
// columns that are needed to decide the comparison, is much cheaper.
template <typename A, typename B>
AD_ALWAYS_INLINE constexpr bool cellsDiffer(const A& a, const B& b, size_t col,
                                            bool& isLess) {
  const auto& cellA = a[col];
  const auto& cellB = b[col];
  const auto datatypeA = cellA.getDatatypeBits();
  const auto datatypeB = cellB.getDatatypeBits();
  [[maybe_unused]] constexpr auto localVocab =
      static_cast<Id::DatatypeType>(Datatype::LocalVocabIndex);
  AD_EXPENSIVE_CHECK(datatypeA != localVocab && datatypeB != localVocab);
  if (datatypeA != datatypeB) {
    isLess = datatypeA < datatypeB;
    return true;
  }
  const auto payloadA = cellA.getPayloadBits();
  const auto payloadB = cellB.getPayloadBits();
  if (payloadA != payloadB) {
    isLess = payloadA < payloadB;
    return true;
  }
  return false;
}
#endif
}  // namespace detail

// Return `true` iff the row `a` is lexicographically smaller than the row `b`
// with respect to the bits of the columns `Cols` (in that order).
template <size_t... Cols>
struct LessByBitsOfColumns {
  template <typename A, typename B>
  AD_ALWAYS_INLINE constexpr bool operator()(const A& a, const B& b) const {
#ifdef QLEVER_USE_SPLIT_LAYOUT
    bool isLess = false;
    (void)(detail::cellsDiffer(a, b, Cols, isLess) || ...);
    return isLess;
#else
    return pickBitsOfColumns<Cols...>(a) < pickBitsOfColumns<Cols...>(b);
#endif
  }
};

// Return `true` iff the rows `a` and `b` have the same bits in all of the
// columns `Cols`.
template <size_t... Cols>
struct EqualByBitsOfColumns {
  template <typename A, typename B>
  AD_ALWAYS_INLINE constexpr bool operator()(const A& a, const B& b) const {
#ifdef QLEVER_USE_SPLIT_LAYOUT
    bool isLess = false;
    return !(detail::cellsDiffer(a, b, Cols, isLess) || ...);
#else
    return pickBitsOfColumns<Cols...>(a) == pickBitsOfColumns<Cols...>(b);
#endif
  }
};
}  // namespace qlever::bitwiseRowComparison

#endif  // QLEVER_SRC_INDEX_BITWISEROWCOMPARISON_H
