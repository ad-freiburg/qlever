// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_GLOBAL_DATATYPE_H
#define QLEVER_SRC_GLOBAL_DATATYPE_H

#include <array>
#include <string_view>

#include "backports/keywords.h"
#include "util/Algorithm.h"
#include "util/EnumSize.h"
#include "util/Exception.h"

// The different datatypes that an `Id` (see `Id.h`) can encode.
//
// NOTE: If you add a datatype, update the `QLEVER_ENUM_SIZE` below and check
// whether the new datatype belongs into `isDatatypeTrivial` and
// `isDatatypeBitwiseComparable` below.
enum struct Datatype {
  Undefined = 0,
  Bool,
  Int,
  Double,
  VocabIndex,
  LocalVocabIndex,
  // See `index/vocabulary/SecondaryVocabulary.h`.
  //
  // NOTE: The position of this datatype is not arbitrary. It has to be greater
  // than `VocabIndex` (the words of a secondary vocabulary are all sorted after
  // the words of the main vocabulary), and it has to be directly adjacent to
  // `VocabIndex` and `LocalVocabIndex`, which makes the comparison of an `Id`
  // of type `LocalVocabIndex` with an `Id` of an unrelated datatype cheap, see
  // `Id::compareThreeWay`.
  SecondaryVocabIndex,
  TextRecordIndex,
  Date,
  GeoPoint,
  WordVocabIndex,
  BlankNodeIndex,
  EncodedVal,
  // The index of an RDF 1.2 triple term.
  //
  // TODO<Prashanth0703> Before triple terms are stored, decide how a
  // query-local triple term is represented (a marker bit in the payload rather
  // than another datatype), for both `Id` layouts, including its ownership
  // and its equality with a stored triple term.
  TripleTermIndex
};
QLEVER_ENUM_SIZE(Datatype, 14);

// Return true iff `datatype` is trivial, that is, IDs with this datatype
// directly encode the value they represent and do not point to an external
// resource. Such IDs can be shared across different QLever indices without
// being rewritten.
//
// NOTE: `BlankNodeIndex` is deliberately NOT trivial, as blank nodes depend on
// the context (they have to be remapped when results from different RDF
// sources are merged). The same holds for `EncodedVal`, which depends on the
// configurable prefixes of the encoding.
constexpr bool isDatatypeTrivial(Datatype datatype) {
  using enum Datatype;
  constexpr std::array trivialDatatypes{Undefined, Bool, Int,
                                        Double,    Date, GeoPoint};
  return ad_utility::contains(trivialDatatypes, datatype);
}

// For each datatype (at the position of its numeric value), whether IDs with
// this datatype can be compared via their bits (see `Id::compareThreeWay`).
// This holds for all datatypes except `LocalVocabIndex`, whose bits are a
// pointer to its word.
//
// NOTE: The entries are deliberately written out by hand. If a datatype is
// added, the `static_assert` below fails, and if the order of the datatypes
// changes, `isOnlyLocalVocabNotBitwiseComparable` becomes false and the
// `static_assert`s that use it fail. Then we have to think about what is right
// here.
inline constexpr std::array<bool, 14> isBitwiseComparableByDatatype{
    true, true, true, true, true, false, true,
    true, true, true, true, true, true,  true};
static_assert(isBitwiseComparableByDatatype.size() ==
              qlever::enumSize<Datatype>);

// Return true iff IDs with this datatype can be compared via their bits, see
// `isBitwiseComparableByDatatype` above.
constexpr bool isDatatypeBitwiseComparable(Datatype datatype) {
  return isBitwiseComparableByDatatype.at(static_cast<size_t>(datatype));
}

// True iff `LocalVocabIndex` is the only datatype that is not bitwise
// comparable. Code that relies on this checks it with a `static_assert`.
inline constexpr bool isOnlyLocalVocabNotBitwiseComparable =
    ql::ranges::all_of(qlever::allEnumValues<Datatype>, [](Datatype datatype) {
      return isDatatypeBitwiseComparable(datatype) !=
             (datatype == Datatype::LocalVocabIndex);
    });

// Return true iff `datatypes` contains all datatypes, each exactly once, in the
// order of their numeric values. This can be used to detect changes of the
// numeric values, for example in `static_assert`s for serialization formats.
template <size_t N>
constexpr bool isListOfAllDatatypesInOrder(
    const std::array<Datatype, N>& datatypes) {
  if (N != qlever::enumSize<Datatype>) {
    return false;
  }
  for (size_t i = 0; i < N; ++i) {
    if (static_cast<size_t>(datatypes[i]) != i) {
      return false;
    }
  }
  return true;
}

// Convert the `Datatype` enum to the corresponding string.
inline QL_CONSTEXPR std::string_view toString(Datatype type) {
  switch (type) {
    case Datatype::Undefined:
      return "Undefined";
    case Datatype::Bool:
      return "Bool";
    case Datatype::Double:
      return "Double";
    case Datatype::Int:
      return "Int";
    case Datatype::EncodedVal:
      return "EncodedIri";
    case Datatype::VocabIndex:
      return "VocabIndex";
    case Datatype::LocalVocabIndex:
      return "LocalVocabIndex";
    case Datatype::TextRecordIndex:
      return "TextRecordIndex";
    case Datatype::WordVocabIndex:
      return "WordVocabIndex";
    case Datatype::Date:
      return "Date";
    case Datatype::GeoPoint:
      return "GeoPoint";
    case Datatype::BlankNodeIndex:
      return "BlankNodeIndex";
    case Datatype::SecondaryVocabIndex:
      return "SecondaryVocabIndex";
    case Datatype::TripleTermIndex:
      return "TripleTermIndex";
  }
  // This line is reachable if we cast an arbitrary invalid int to this enum
  AD_FAIL();
}

#endif  // QLEVER_SRC_GLOBAL_DATATYPE_H
