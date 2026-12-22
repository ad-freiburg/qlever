//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_VALUEIDCOMPARATORS_H
#define QLEVER_VALUEIDCOMPARATORS_H

#include <utility>

#include "backports/algorithm.h"
#include "global/Id.h"
#include "global/ValueIdComparison.h"
#include "util/Algorithm.h"
#include "util/Log.h"
#include "util/OverloadCallOperator.h"

namespace valueIdComparators {
// `Comparison` and `ComparisonResult` are defined in
// `global/ValueIdComparison.h`.

// Convert the comparison result to a boolean value, assuming that it is not
// `Undef`.
inline bool toBoolNotUndef(ComparisonResult comparisonResult) {
  using enum ComparisonResult;
  AD_EXPENSIVE_CHECK(comparisonResult != Undef);
  return comparisonResult == True;
}

// Convert a bool to a ternary `ComparisonResult`.
inline ComparisonResult fromBool(bool b) {
  using enum ComparisonResult;
  return b ? True : False;
}

// Convert a `ComparisonResult` to a `ValueId`.
inline ValueId toValueId(ComparisonResult comparisonResult) {
  using enum ComparisonResult;
  switch (comparisonResult) {  // LCOV_EXCL_BR_LINE
    case False:
      return ValueId::makeFromBool(false);
    case True:
      return ValueId::makeFromBool(true);
    case Undef:
      return ValueId::makeUndefined();
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

// Compares two `ValueId`s directly on the underlying representation. Note
// that because the type bits are the most significant bits, all values of
// the same `Datatype` will be adjacent to each other. Unsigned index types
// are also ordered correctly. Signed integers are ordered as follows: first
// the positive integers (>= 0) in order and then the negative integers (< 0)
// in order. For doubles it is first the positive doubles in order, then the
// negative doubles in reversed order. In detail it is [0.0 ... infinity, NaN,
// -0.0, ... -infinity, -NaN] (a `NaN` with the sign bit set is sorted after
// all negative numbers). This is a direct consequence of comparing the bit
// representation of these values as unsigned integers.
inline bool compareByBits(ValueId a, ValueId b) { return a < b; }

namespace detail {

// Returns a comparator predicate `pred` that can be called with two arguments:
// a `ValueId` and a templated `Value`. The predicate first calls the
// `valueIdProjection` on the `ValueId` and then calls the `comparator` with
// the `value` and the result of the projection. The predicate is symmetric, so
// both `pred(ValueId, Value)` and `pred(Value, ValueId)` work as expected.
// This function is useful for `std::equal_range` which expects both orders to
// work. Example: `makeSymmetricComparator(&ValueId::getDatatype,
// std::equal_to<>{})` returns a predicate that can be called with
// `pred(Datatype, ValueId)` and pred(ValueId, Datatype)` and returns true iff
// `Datatype` and the datatype of the Id are the same.
template <typename Projection, typename Comparator = std::less<>>
auto makeSymmetricComparator(Projection valueIdProjection,
                             Comparator comparator = Comparator{}) {
  auto pred1 = [=](ValueId id, auto value) {
    return comparator(std::invoke(valueIdProjection, id), value);
  };
  auto pred2 = [=](auto value, ValueId id) {
    return comparator(value, std::invoke(valueIdProjection, id));
  };
  return ad_utility::OverloadCallOperator{pred1, pred2};
}
}  // namespace detail

// For a range of `ValueId`s that is represented by `[begin, end)` and has to
// be sorted according to `compareByBits`, return the contiguous range of
// `ValueIds` (as a pair of iterators) where the Ids have the `datatype`.
template <typename RandomIt>
inline std::pair<RandomIt, RandomIt> getRangeForDatatype(RandomIt begin,
                                                         RandomIt end,
                                                         Datatype datatype) {
  // In a sorted input, `VocabIndex` and `LocalVocabIndex` IDs might be
  // interleaved because they logically both store strings. We therefore
  // need the range where any of those Datatypes match.
  auto comparatorForVocabTypes = [](Datatype d1, Datatype d2) {
    auto containsStringType = [](Datatype d) {
      return ad_utility::contains(ValueId::stringTypes_, d);
    };
    if (containsStringType(d1) && containsStringType(d2)) {
      return false;
    }
    return d1 < d2;
  };
  auto comparator = detail::makeSymmetricComparator(&ValueId::getDatatype,
                                                    comparatorForVocabTypes);

  return std::equal_range(begin, end, datatype, comparator);
}

namespace detail {

// A helper type that stores a vector of iterator pairs (ranges) and an
// `Comparison` and factors out common logic.
template <typename RandomIt>
class RangeFilter {
 private:
  using Vec = std::vector<std::pair<RandomIt, RandomIt>>;
  Comparison _comparison;
  Vec _result;

 public:
  explicit RangeFilter(Comparison comparison) : _comparison{comparison} {}
  Vec getResult() && { return std::move(_result); }

  // Let X be the set of numbers x for which x _comparison _value is true. The
  // given range for `addEqualRange` are numbers that are equal to `_value` (not
  // necessarily all of them). The function adds them if they are a subset of X.
  template <typename T>
  void addEqual(T begin, T end) {
    addImpl<Comparison::LE, Comparison::EQ, Comparison::GE>(begin, end);
  }

  // Analogous to `addEqual`.
  template <typename T>
  void addSmaller(T begin, T end) {
    addImpl<Comparison::LT, Comparison::LE, Comparison::NE>(begin, end);
  }

  // Analogous to `addEqual`.
  template <typename T>
  void addGreater(T begin, T end) {
    addImpl<Comparison::GE, Comparison::GT, Comparison::NE>(begin, end);
  }

  // Analogous to `addEqual`. Used for IDs or numbers that are not equal, but
  // also not smaller or greater. This applies for example for `not a number`
  // and IDs that represent different incompatible datatypes.
  void addNotEqual(RandomIt begin, RandomIt end) {
    addImpl<Comparison::NE>(begin, end);
  }

 private:
  // Only add the pair `[begin, end)` to `_result` of `_comparison` is any of
  // the `acceptedComparisons`
  template <Comparison... acceptedComparisons>
  void addImpl(RandomIt begin, RandomIt end) {
    // We use `equal_to` instead of `==` to silence a warning in clang13.
    if ((... || std::equal_to<>{}(_comparison, acceptedComparisons))) {
      _result.emplace_back(begin, end);
    }
  }
};

// This function is part of the implementation of `getRangesForId`. See the
// documentation there.
template <typename RandomIt, typename Value>
inline std::vector<std::pair<RandomIt, RandomIt>> getRangesForDouble(
    RandomIt begin, RandomIt end, Value value, Comparison comparison) {
  std::tie(begin, end) = getRangeForDatatype(begin, end, Datatype::Double);
  if (std::is_floating_point_v<Value> && std::isnan(value)) {
    // NaN compares "not equal" to all values, even to NaN itself.
    if (comparison == Comparison::NE) {
      return {{begin, end}};
    } else {
      return {};
    }
  }
  // In `ids` the negative number stand AFTER the positive numbers because of
  // the bitOrdering. First rotate the negative numbers to the beginning.
  auto doubleIdIsNegative = [](ValueId id) -> bool {
    auto bits = absl::bit_cast<uint64_t>(id.getDouble());
    return bits & ad_utility::bitMaskForHigherBits(1);
  };

  // The order is [non-negatives, positive NaNs, negatives, negative NaNs].
  auto beginOfNans = std::lower_bound(
      begin, end, true, [&doubleIdIsNegative](ValueId id, bool) {
        return !doubleIdIsNegative(id) && !id.isNaN();
      });
  auto beginOfNegatives = std::lower_bound(
      begin, end, true, [&doubleIdIsNegative](ValueId id, bool) {
        return !doubleIdIsNegative(id);
      });
  auto beginOfNegativeNans =
      std::lower_bound(beginOfNegatives, end, true,
                       [](ValueId id, bool) { return !id.isNaN(); });

  AD_CONTRACT_CHECK(beginOfNegatives >= beginOfNans);

  auto comparatorLess = makeSymmetricComparator(&ValueId::getDouble);
  auto comparatorGreater =
      makeSymmetricComparator(&ValueId::getDouble, std::greater<>{});

  RangeFilter<RandomIt> rangeFilter{comparison};

  // The NaNs are unordered w.r.t. all values, so they only fulfill `!=`, and
  // they are excluded from all the searches below.
  rangeFilter.addNotEqual(beginOfNans, beginOfNegatives);
  rangeFilter.addNotEqual(beginOfNegativeNans, end);
  if (value > 0) {
    // The order is [smaller positives, equal, greater positives, nan, all
    // negatives, nan].
    auto [eqBegin, eqEnd] =
        std::equal_range(begin, beginOfNans, value, comparatorLess);
    rangeFilter.addSmaller(begin, eqBegin);
    rangeFilter.addEqual(eqBegin, eqEnd);
    rangeFilter.addGreater(eqEnd, beginOfNans);
    rangeFilter.addSmaller(beginOfNegatives, beginOfNegativeNans);
  } else if (value < 0) {
    // The order is [all positives, nan, greater negatives, equal, smaller
    // negatives, nan].
    auto [eqBegin, eqEnd] = std::equal_range(
        beginOfNegatives, beginOfNegativeNans, value, comparatorGreater);
    rangeFilter.addGreater(begin, beginOfNans);
    rangeFilter.addGreater(beginOfNegatives, eqBegin);
    rangeFilter.addEqual(eqBegin, eqEnd);
    rangeFilter.addSmaller(eqEnd, beginOfNegativeNans);
  } else if (value == 0) {
    auto positiveEnd =
        std::upper_bound(begin, beginOfNans, 0.0, comparatorLess);
    auto negativeEnd = std::upper_bound(beginOfNegatives, beginOfNegativeNans,
                                        0.0, comparatorGreater);
    // The order is [0.0, > 0, nan, -0.0, < 0.0, nan].
    rangeFilter.addEqual(begin, positiveEnd);
    rangeFilter.addGreater(positiveEnd, beginOfNans);
    rangeFilter.addEqual(beginOfNegatives, negativeEnd);
    rangeFilter.addSmaller(negativeEnd, beginOfNegativeNans);
  } else {
    AD_FAIL();
  }
  return std::move(rangeFilter).getResult();
}

// This function is part of the implementation of `getRangesForId`. See the
// documentation there.
template <typename RandomIt, typename Value>
inline std::vector<std::pair<RandomIt, RandomIt>> getRangesForInt(
    RandomIt begin, RandomIt end, Value value,
    Comparison comparison = Comparison::EQ) {
  std::tie(begin, end) = getRangeForDatatype(begin, end, Datatype::Int);

  if (std::is_floating_point_v<Value> && std::isnan(value)) {
    // NaN compares "not equal" to all values, even to NaN itself.
    if (comparison == Comparison::NE) {
      return {{begin, end}};
    } else {
      return {};
    }
  }

  // Find the first int < 0. It stands after all ints >= 0 because of the bit
  // representation of the 2s-complement. The constant `true` and the unnamed
  // `bool` argument are required because of the interface of `std::lower_bound`
  auto firstNegative = std::lower_bound(
      begin, end, true, [](ValueId id, bool) { return id.getInt() >= 0; });

  RangeFilter<RandomIt> rangeFilter{comparison};
  auto predicate = makeSymmetricComparator(&ValueId::getInt);
  if (value >= 0) {
    auto [eqBegin, eqEnd] =
        std::equal_range(begin, firstNegative, value, predicate);
    // The order is [smaller positives, equal, greater positives, all
    // negatives].
    rangeFilter.addSmaller(begin, eqBegin);
    rangeFilter.addEqual(eqBegin, eqEnd);
    rangeFilter.addGreater(eqEnd, firstNegative);
    rangeFilter.addSmaller(firstNegative, end);
  } else if (value < 0) {
    auto [eqBegin, eqEnd] =
        std::equal_range(firstNegative, end, value, predicate);
    // The order is [all positives, smaller negatives, equal, greater
    // negatives].
    rangeFilter.addGreater(begin, firstNegative);
    rangeFilter.addSmaller(firstNegative, eqBegin);
    rangeFilter.addEqual(eqBegin, eqEnd);
    rangeFilter.addGreater(eqEnd, end);
  } else {
    AD_FAIL();
  }
  return std::move(rangeFilter).getResult();
}

// This function is part of the implementation of `getRangesForId`. See the
// documentation there.
template <typename RandomIt, typename Value>
inline std::vector<std::pair<RandomIt, RandomIt>> getRangesForIntsAndDoubles(
    RandomIt begin, RandomIt end, Value value, Comparison comparison) {
  auto result = getRangesForDouble(begin, end, value, comparison);
  auto resultInt = getRangesForInt(begin, end, value, comparison);
  result.insert(result.end(), resultInt.begin(), resultInt.end());
  return result;
}

// This function is part of the implementation of `getRangesForId`. See the
// documentation there.
template <typename RandomIt>
inline std::vector<std::pair<RandomIt, RandomIt>> getRangesForIndexTypes(
    RandomIt begin, RandomIt end, ValueId valueId, Comparison comparison) {
  auto [beginType, endType] =
      getRangeForDatatype(begin, end, valueId.getDatatype());

  RangeFilter<RandomIt> rangeFilter{comparison};
  auto [eqBegin, eqEnd] =
      std::equal_range(beginType, endType, valueId, &compareByBits);

  rangeFilter.addSmaller(beginType, eqBegin);
  rangeFilter.addEqual(eqBegin, eqEnd);
  rangeFilter.addGreater(eqEnd, endType);
  return std::move(rangeFilter).getResult();
}

// This function is part of the implementation of `getRangesForId`. See the
// documentation there.
template <typename RandomIt>
inline std::vector<std::pair<RandomIt, RandomIt>> getRangesForBool(
    RandomIt begin, RandomIt end, bool value, Comparison comparison) {
  std::tie(begin, end) = getRangeForDatatype(begin, end, Datatype::Bool);

  // The booleans that are written as "0" or "1" have an additional bit (see
  // `ValueId::makeBoolFromZeroOrOne`), so the order is [false, true, "0",
  // "1"], where "0" equals false and "1" equals true. Each of the two parts is
  // sorted by the boolean value.
  auto beginOfZeroOrOne = std::lower_bound(
      begin, end, ValueId::makeBoolFromZeroOrOne(false), &compareByBits);

  RangeFilter<RandomIt> rangeFilter{comparison};
  auto predicate = makeSymmetricComparator(&ValueId::getBool);
  for (auto [partBegin, partEnd] :
       {std::pair{begin, beginOfZeroOrOne}, std::pair{beginOfZeroOrOne, end}}) {
    auto [eqBegin, eqEnd] =
        std::equal_range(partBegin, partEnd, value, predicate);
    rangeFilter.addSmaller(partBegin, eqBegin);
    rangeFilter.addEqual(eqBegin, eqEnd);
    rangeFilter.addGreater(eqEnd, partEnd);
  }
  return std::move(rangeFilter).getResult();
}

// Helper function: Sort the non-overlapping ranges in `input` by the first
// element. If `removeEmptyRanges` is true, also remove the empty ranges and
// merge directly adjacent ranges.
//
// NOTE: With `removeEmptyRanges == false`, adjacent ranges are kept apart,
// because the prefilter on the block boundaries needs the position where one
// range ends and the next one begins. For example, for a block from `true` to
// "1", the two ranges for `= true` are adjacent, but the block may contain "0".
template <typename RandomIt>
auto simplifyRanges(std::vector<std::pair<RandomIt, RandomIt>> input,
                    bool removeEmptyRanges = true) {
  ql::ranges::sort(input);
  if (!removeEmptyRanges) {
    return input;
  }
  ql::erase_if(input, [](const auto& p) { return p.first == p.second; });
  if (input.empty()) {
    return input;
  }
  // Merge directly adjacent ranges.
  // TODO<joka921, C++20> use `ql::ranges`
  decltype(input) result;
  result.push_back(input.front());
  for (auto it = input.begin() + 1; it != input.end(); ++it) {
    if (it->first == result.back().second) {
      result.back().second = it->second;
    } else {
      result.push_back(*it);
    }
  }
  return result;
}

}  // namespace detail

// The function returns the sequence of all IDs x (as a sequence of
// non-overlapping ranges in ascending order) with the following properties:
// 1. x is contained in the given range `begin, end`.
// 2. The condition x `comparison` value is fulfilled, where value is the value
// of `valueId`.
// 3. The datatype of x and `valueId` are compatible.
//
// When setting the flag argument `removeEmptyRanges` to false, empty ranges
// [`begin`, `end`] where `begin` is equal to `end` will not be discarded, and
// directly adjacent ranges will not be merged (see `detail::simplifyRanges`).
template <typename RandomIt>
inline std::vector<std::pair<RandomIt, RandomIt>> getRangesForId(
    RandomIt begin, RandomIt end, ValueId valueId, Comparison comparison,
    bool removeEmptyRanges = true) {
  switch (valueId.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case Datatype::Double:
      return detail::simplifyRanges(
          detail::getRangesForIntsAndDoubles(begin, end, valueId.getDouble(),
                                             comparison),
          removeEmptyRanges);
    case Datatype::Int:
      return detail::simplifyRanges(
          detail::getRangesForIntsAndDoubles(begin, end, valueId.getInt(),
                                             comparison),
          removeEmptyRanges);
    case Datatype::Undefined:
      // For the evaluation of FILTERs, comparisons that involve undefined
      // values are always false.
      return {};
    case Datatype::Bool:
      return detail::simplifyRanges(
          detail::getRangesForBool(begin, end, valueId.getBool(), comparison),
          removeEmptyRanges);
    case Datatype::VocabIndex:
    case Datatype::LocalVocabIndex:
    case Datatype::WordVocabIndex:
    case Datatype::TextRecordIndex:
      // TODO<joka921> for the `EncodedVal` type, the behavior is only correct
      // for equality, because there also might be regular IRIs (of type
      // `[Local]VocabIndex` that are greater than or less than the encoded IRI.
      // (This also goes for the other way round).
    case Datatype::EncodedVal:
    case Datatype::Date:
    case Datatype::GeoPoint:
    case Datatype::BlankNodeIndex:
    // A `TripleTermIndex` is compared by its bits, which is correct for the
    // equality as long as there are no query-local triple terms. The order
    // comparisons also use the bit order for now.
    // TODO<Prashanth0703> Determine the correct semantic ordering of triple
    // terms.
    case Datatype::TripleTermIndex:
      // TODO<joka921> The same caveat as for `EncodedVal` above applies to the
      // `SecondaryVocabIndex` type: the comparison via bits is only correct for
      // equality, because the words of a secondary vocabulary are all sorted
      // after the words of the main vocabulary, no matter what they are. This
      // is not yet finally correct and will be corrected in a follow-up PR,
      // which adds the semantically correct comparison of those words (see the
      // detailed note in `compareIdsImpl` below).
    case Datatype::SecondaryVocabIndex:
      // For `Date` the trivial comparison via bits is also correct.
      return detail::simplifyRanges(
          detail::getRangesForIndexTypes(begin, end, valueId, comparison),
          removeEmptyRanges);
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

namespace detail {

// Determine whether the two datatypes can be compared. If they cannot be
// compared, a comparison is always an `expression error` (term from the SPARQL
// standard) which we currently handle by all the comparisons returning `false`.
inline bool areTypesCompatible(Datatype typeA, Datatype typeB) {
  auto isNumeric = [](Datatype type) {
    return type == Datatype::Double || type == Datatype::Int;
  };
  // TODO<joka921> Make this work for the WordIndex also.
  auto isString = [](Datatype type) {
    return ad_utility::contains(ValueId::stringTypes_, type);
  };
  auto isUndefined = [](Datatype type) { return type == Datatype::Undefined; };
  // Note: Undefined values cannot be compared to other undefined values.
  return (!isUndefined(typeA)) &&
         ((typeA == typeB) || (isNumeric(typeA) && isNumeric(typeB)) ||
          (isString(typeA) && isString(typeB)));
}

// This function is part of the implementation of `compareIds` (see below).
//
// WARNING: This function is only semantically correct as long as the index has
// no secondary vocabulary (see `index/vocabulary/SecondaryVocabulary.h`). As
// soon as it has one, the deviation from the semantics that SPARQL requires is
// *silent*, in two different ways:
// 1. An `Id` of type `SecondaryVocabIndex` is not a string type, because that
//    type is deliberately absent from `ValueId::stringTypes_` (see the note
//    there).
//    Comparing it to a `VocabIndex` or a `LocalVocabIndex` therefore is an
//    "incompatible types" comparison: it yields `Undef` (and `ORDER BY`
//    compares the two *datatypes*, see `OrderByComparator`). Two `Id`s of
//    that type are compared to each other by their index, which is correct for
//    equality (the two vocabularies are disjoint), but not for `<` and `>`.
// 2. An `Id` of type `LocalVocabIndex` whose word happens to be stored in the
//    secondary vocabulary is compared via `ValueId::compareThreeWay` (see the
//    corresponding shortcut below). That comparison implements the order in
//    which the index scans emit their `Id`s (call it the *internal* order), in
//    which the words of a secondary vocabulary are all greater than all words
//    of the main vocabulary, no matter what they are. Such an entry therefore
//    compares greater than every word of the main vocabulary, and greater than
//    every local vocab entry that is in neither vocabulary, see the detailed
//    note in `index/LocalVocabEntry.h`.
// So with a secondary vocabulary present, all kinds of semantic comparisons
// (`FILTER`, `ORDER BY`, and the range filters above) silently yield wrong
// results. The prefilters in `PrefilterExpressionIndex.cpp` keep all blocks
// that contain words of a secondary vocabulary, so they never wrongly prune
// such a block. They are still affected when the value that they compare with
// is itself a word of a secondary vocabulary, because they then judge the
// blocks of the main vocabulary by the internal order (for example, `> <b>`
// with `<b>` from a secondary vocabulary prunes all those blocks).
//
// This is a known limitation for now: apart from unit tests, a secondary
// vocabulary is only created when a blob of `NamedCachedQueryBlobManager` that
// contains new words is loaded (see `IndexImpl::setSecondaryVocab`), so only
// queries on such a blob are affected. It has to be fixed before a secondary
// vocabulary is used more widely.
// The fix requires the semantically correct position of each word of the
// secondary vocabulary within the main vocabulary, which the secondary
// vocabulary will store, and it will most likely mean that this function must
// not use
// `ValueId::compareThreeWay` (the internal order) for the string types, but a
// separate, explicitly semantic comparison.
// TODO<joka921> Implement that comparison in a follow-up PR.
//
// NOTE: The secondary vocabulary is not the only source of semantic
// incorrectness here, it is only the one that this comment is about. Two
// pre-existing ones, which are tracked separately and which the fix above
// should keep in mind:
// 1. Comparing an `Id` of type `EncodedVal` to a word of one of the
//    vocabularies is not correct either, not even for equality, because an
//    encoded IRI is ordered by its encoding and not by its string value, see
//    issue #2448.
// 2. Comparing literals with different datatypes blurs the distinction between
//    `sameTerm` and `=`, which is also why `!(A = B)` and `A != B` currently
//    behave differently, see issue #2405.
template <typename Comparator>
ComparisonResult compareIdsImpl(ValueId a, ValueId b, Comparator comparator) {
  Datatype typeA = a.getDatatype();
  Datatype typeB = b.getDatatype();
  using enum ComparisonResult;
  if (!areTypesCompatible(typeA, typeB)) {
    return ComparisonResult::Undef;
  }

  // If any of the entries is a `LocalVocabIndex`, then the ordinary comparison
  // on `ValueId`s already does the right thing. NOTE: This no longer holds if
  // the index has a secondary vocabulary, see case 2 of the warning above.
  if (a.getDatatype() == Datatype::LocalVocabIndex ||
      b.getDatatype() == Datatype::LocalVocabIndex) {
    return fromBool(std::invoke(comparator, a, b));
  }

  // TODO<joka921> We currently don't perform correct comparisons (other than
  // equality) for the `EncodedVal` datatype. This will be added in a future
  // PR. This is okay for now, as 1. the maintainer of an inex has to explicitly
  // activate the encoding and 2. there are only few queries where the semantic
  // ordering of IRIs is actually important.

  // If both are geo points, compare the raw IDs.
  if (a.getDatatype() == Datatype::GeoPoint &&
      b.getDatatype() == Datatype::GeoPoint) {
    return fromBool(std::invoke(comparator, a.getBits(), b.getBits()));
  }

  auto visitor = [comparator, &a, &b](const auto& aValue,
                                      const auto& bValue) -> ComparisonResult {
    using A = std::decay_t<decltype(aValue)>;
    using B = std::decay_t<decltype(bValue)>;
    if constexpr (ranges::invocable<Comparator, A, B>) {
      return fromBool(std::invoke(comparator, aValue, bValue));
    } else {
      static_assert((!std::is_same_v<A, B>) ||
                    ad_utility::SameAsAny<A, LocalVocabIndex, GeoPoint,
                                          Id::UndefinedType>);
      AD_LOG_ERROR << "Comparison not implemented for types "
                   << toString(a.getDatatype()) << " and "
                   << toString(b.getDatatype()) << std::endl;
      AD_FAIL();
    }
  };
  return a.visit([&visitor, &b](const auto& aValue) {
    return b.visit([&visitor, aValue](const auto& bValue) -> ComparisonResult {
      return visitor(aValue, bValue);
    });
  });
}
}  // namespace detail

// Compare two `ValueId`s by their actual value.
// Returns true iff the following conditions are met:
// 1. The condition aValue `comparison` bValue is fulfilled, where aValue and
// bValue are the values contained in `a` and `b`.
// 2. The datatype of `a` and `b` are compatible, s.t. the comparison in
// condition one is well-defined.
// If the datatypes are not compatible (e.g. `VocabIndex` and a numeric type, or
// `Undefined` and any other type), the result is `Undef`, so for example `"x"`
// is neither smaller than nor greater than nor equal to `42`. This behavior is
// similar to the behavior of floating point `NaN` values. It is used for
// example for filter expressions like `FILTER (?x < 42)`, which filter out all
// string values.
//
// NOTE: This is not the order of `ORDER BY`, `MIN`, and `MAX`, which need an
// order on all `Id`s, see `OrderByComparator`.
inline ComparisonResult compareIds(ValueId a, ValueId b,
                                   Comparison comparison) {
  auto compare = [&](auto comparator) {
    // Handle the two most common cases directly here, such that they are
    // inlined into the loops over many `Id`s: `Id`s that can't be compared
    // because of their datatypes, and two entries of the vocabulary. The
    // result is the same as that of `compareIdsImpl`, which is not inlined.
    if (!detail::areTypesCompatible(a.getDatatype(), b.getDatatype())) {
      return ComparisonResult::Undef;
    }
    if (a.getDatatype() == Datatype::VocabIndex &&
        b.getDatatype() == Datatype::VocabIndex) {
      return fromBool(
          std::invoke(comparator, a.getVocabIndex(), b.getVocabIndex()));
    }
    return detail::compareIdsImpl(a, b, comparator);
  };

  using enum Comparison;
  switch (comparison) {
    case LT:
      return compare(std::less{});
    case LE:
      return compare(std::less_equal{});
    case EQ:
      return compare(std::equal_to{});
    case NE:
      return compare(std::not_equal_to{});
    case GE:
      return compare(std::greater_equal{});
    case GT:
      return compare(std::greater{});
    default:
      AD_FAIL();
  }
}

}  // namespace valueIdComparators

#endif  // QLEVER_VALUEIDCOMPARATORS_H
