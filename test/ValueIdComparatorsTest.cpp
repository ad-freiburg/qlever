//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "./ValueIdTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IdTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "global/ValueIdComparators.h"
#include "util/Random.h"

using namespace valueIdComparators;
namespace valueIdComparators {
inline std::ostream& operator<<(std::ostream& str, Comparison c) {
  switch (c) {
    using enum Comparison;
    case LT:
      str << "LT";
      break;
    case LE:
      str << "LE";
      break;
    case EQ:
      str << "EQ";
      break;
    case NE:
      str << "NE";
      break;
    case GE:
      str << "GE";
      break;
    case GT:
      str << "GT";
      break;
  }
  return str;
}
}  // namespace valueIdComparators
using ad_utility::source_location;

struct ValueIdComparators : public ::testing::Test {
  ValueIdComparators() {
    // We need to initialize a (static). index, otherwise we can't compare
    // VocabIndex to LocalVocabIndex entries
    ad_utility::testing::getQec();
  }
};

TEST_F(ValueIdComparators, GetRangeForDatatype) {
  std::vector<Datatype> datatypes{Datatype::Int,
                                  Datatype::Double,
                                  Datatype::VocabIndex,
                                  Datatype::Undefined,
                                  Datatype::LocalVocabIndex,
                                  Datatype::TextRecordIndex,
                                  Datatype::WordVocabIndex,
                                  Datatype::SecondaryVocabIndex,
                                  Datatype::TripleTermIndex};
  auto ids = makeRandomIds();
  std::sort(ids.begin(), ids.end(), compareByBits);
  for (auto datatype : datatypes) {
    auto [begin, end] = getRangeForDatatype(ids.begin(), ids.end(), datatype);
    auto hasMatchingDatatype = [&datatype](ValueId id) {
      std::array vocabTypes{Datatype::VocabIndex, Datatype::LocalVocabIndex};
      if (ad_utility::contains(vocabTypes, datatype)) {
        return ad_utility::contains(vocabTypes, id.getDatatype());
      } else {
        return id.getDatatype() == datatype;
      }
    };
    for (auto it = ids.begin(); it < begin; ++it) {
      ASSERT_FALSE(hasMatchingDatatype(*it));
    }
    for (auto it = begin; it < end; ++it) {
      ASSERT_TRUE(hasMatchingDatatype(*it));
    }
    for (auto it = end; it < ids.end(); ++it) {
      ASSERT_FALSE(hasMatchingDatatype(*it));
    }
  }
}

template <Comparison comparison>
auto getComparisonFunctor() {
#define RETURN(comp, func)            \
  if constexpr (comparison == comp) { \
    return func<>();                  \
  }

  RETURN(Comparison::LT, std::less)
  RETURN(Comparison::LE, std::less_equal)
  RETURN(Comparison::EQ, std::equal_to)
  RETURN(Comparison::NE, std::not_equal_to)
  RETURN(Comparison::GE, std::greater_equal)
  RETURN(Comparison::GT, std::greater)
}

// Test whether `getRangesForID` behaves as expected for all of the
// `Comparison`s.
// `isMatchingDatatype(ValueId cmp)` must return true iff the
// `Datatype` of `id` and of `cmp` are compatible.
// `applyComparator(comparator, ValueId a, ValueId b) must apply the comparator
// (like `std::less` on the values contained in `a` and `b`
// (`isMatchingDatatype(a) and `isMatchingDatatype(b)` both are true when
// `applyComparator` is called.
template <typename It, typename IsMatchingDatatype, typename ApplyComparator>
auto testGetRangesForId(It begin, It end, ValueId id,
                        IsMatchingDatatype isMatchingDatatype,
                        ApplyComparator applyComparator,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trage = generateLocationTrace(l);
  // Perform the testing for a single `Comparison`
  auto testImpl = [&](auto comparison) {
    auto ranges = getRangesForId(begin, end, id, comparison);
    auto comparator = getComparisonFunctor<comparison>();
    auto it = begin;

    auto isMatching = [&](ValueId a, ValueId b) {
      bool m = isMatchingDatatype(a);
      if (!m) {
        return m;
      }
      auto y = applyComparator(comparator, a, b);
      return y;
    };
    using enum ComparisonResult;
    for (auto [rangeBegin, rangeEnd] : ranges) {
      while (it != rangeBegin) {
        ASSERT_FALSE(isMatching(*it, id))
            << *it << ' ' << id << comparison.value;
        auto expected = isMatchingDatatype(*it) ? False : Undef;
        ASSERT_EQ(compareIds(*it, id, comparison), expected)
            << *it << ' ' << id;
        ++it;
      }
      while (it != rangeEnd) {
        ASSERT_TRUE(isMatching(*it, id))
            << *it << ' ' << id << comparison.value;
        ASSERT_EQ(compareIds(*it, id, comparison), True) << *it << ' ' << id;
        ++it;
      }
    }
    while (it != end) {
      ASSERT_FALSE(isMatching(*it, id))
          << *it << ", " << id << comparison.value;
      auto expected = isMatchingDatatype(*it) ? False : Undef;
      ASSERT_EQ(compareIds(*it, id, comparison), expected) << *it << ' ' << id;
      ++it;
    }
  };

  using ad_utility::use_value_identity::vi;
  testImpl(vi<Comparison::LT>);
  testImpl(vi<Comparison::LE>);
  testImpl(vi<Comparison::EQ>);
  testImpl(vi<Comparison::NE>);
  testImpl(vi<Comparison::GE>);
  testImpl(vi<Comparison::GT>);
}

// Test that `getRangesFromId` works correctly for `ValueId`s of the numeric
// types (`Int` and `Double`)
TEST_F(ValueIdComparators, NumericTypes) {
  auto impl = [](Datatype datatype, auto isTypeMatching, auto applyComparator) {
    auto ids = makeRandomIds();
    std::sort(ids.begin(), ids.end(), compareByBits);
    auto [beginOfDatatype, endOfDatatype] =
        getRangeForDatatype(ids.begin(), ids.end(), datatype);
    auto numEntries = endOfDatatype - beginOfDatatype;
    AD_CONTRACT_CHECK(numEntries > 0);
    auto getRandomIndex =
        ad_utility::SlowRandomIntGenerator<uint64_t>(0, numEntries - 1);

    for (size_t i = 0; i < 200; ++i) {
      auto randomId = *(beginOfDatatype + getRandomIndex());
      testGetRangesForId(ids.begin(), ids.end(), randomId, isTypeMatching,
                         applyComparator);
    }
  };
  auto isTypeMatching = [&](ValueId id) {
    auto type = id.getDatatype();
    return type == Datatype::Double || type == Datatype::Int;
  };

  auto applyComparator = [&](auto comparator, ValueId aId, ValueId bId) {
    std::variant<int64_t, double> aValue, bValue;
    if (aId.getDatatype() == Datatype::Double) {
      aValue = aId.getDouble();
    } else {
      aValue = aId.getInt();
    }
    if (bId.getDatatype() == Datatype::Double) {
      bValue = bId.getDouble();
    } else {
      bValue = bId.getInt();
    }

    return std::visit([&](auto a, auto b) { return comparator(a, b); }, aValue,
                      bValue);
  };

  impl(Datatype::Double, isTypeMatching, applyComparator);
  impl(Datatype::Int, isTypeMatching, applyComparator);
}

// Test that `getRangesFromId` works correctly for the undefined ID.
TEST_F(ValueIdComparators, Undefined) {
  auto ids = makeRandomIds();
  std::sort(ids.begin(), ids.end(), compareByBits);
  auto undefined = ValueId::makeUndefined();

  for (auto comparison : {Comparison::EQ, Comparison::LE, Comparison::GE,
                          Comparison::GT, Comparison::LT, Comparison::NE}) {
    auto equalRange =
        getRangesForId(ids.begin(), ids.end(), undefined, comparison);
    ASSERT_EQ(equalRange.size(), 0);
  }
}

// Test that `getRangesFromId` works correctly for `ValueId`s of the unsigned
// index types (`VocabIndex`, `TextRecordIndex`, `LocalVocabIndex`,
// `WordVocabIndex`).
TEST_F(ValueIdComparators, IndexTypes) {
  auto ids = makeRandomIds();
  std::sort(ids.begin(), ids.end(), compareByBits);

  // Perform the test for a single `Datatype`.
  auto testImpl = [&](auto datatype, auto getFromId) {
    auto [beginOfDatatype, endOfDatatype] =
        getRangeForDatatype(ids.begin(), ids.end(), datatype);
    auto numEntries = endOfDatatype - beginOfDatatype;
    AD_CONTRACT_CHECK(numEntries > 0);
    auto getRandomIndex =
        ad_utility::SlowRandomIntGenerator<uint64_t>(0, numEntries - 1);

    auto isTypeMatching = [&](ValueId id) {
      auto vocabTypes =
          std::array{Datatype::LocalVocabIndex, Datatype::VocabIndex};
      if (ad_utility::contains(vocabTypes, datatype)) {
        return ad_utility::contains(vocabTypes, id.getDatatype());
      }
      return id.getDatatype() == datatype;
    };

    auto applyComparator = [&](auto comparator, ValueId a, ValueId b) {
      if (a.getDatatype() == Datatype::LocalVocabIndex ||
          a.getDatatype() == Datatype::VocabIndex) {
        return comparator(a, b);
      }
      return comparator(std::invoke(getFromId, a), std::invoke(getFromId, b));
    };

    for (size_t i = 0; i < 200; ++i) {
      auto id = *(beginOfDatatype + getRandomIndex());
      testGetRangesForId(ids.begin(), ids.end(), id, isTypeMatching,
                         applyComparator);
    }
  };

  // TODO<joka921> The tests for local vocab and VocabIndex now have to be more
  // complex....
  using ad_utility::use_value_identity::vi;
  testImpl(vi<Datatype::VocabIndex>, &getVocabIndex<>);
  testImpl(vi<Datatype::TextRecordIndex>, &getTextRecordIndex<>);
  testImpl(vi<Datatype::LocalVocabIndex>, &getLocalVocabIndex<>);
  testImpl(vi<Datatype::WordVocabIndex>, &getWordVocabIndex<>);
  testImpl(vi<Datatype::TripleTermIndex>, &getTripleTermIndex<>);
}

// Test that `getRangesForId` works correctly for booleans, in particular for
// those that are written as "0" and "1" and are sorted after `false` and
// `true` (see issue #4052).
TEST_F(ValueIdComparators, Bool) {
  // Random IDs of all datatypes, plus three copies of each of the four
  // booleans `false`, `true`, "0", and "1".
  auto f = ValueId::makeFromBool(false);
  auto t = ValueId::makeFromBool(true);
  auto zero = ValueId::makeBoolFromZeroOrOne(false);
  auto one = ValueId::makeBoolFromZeroOrOne(true);
  std::array bools{f, t, zero, one};
  auto ids = makeRandomIds();
  for (size_t i = 0; i < 3; ++i) {
    ql::ranges::copy(bools, std::back_inserter(ids));
  }
  ql::ranges::sort(ids, compareByBits);

  // For each of the four booleans and each comparison, the ranges contain
  // exactly the booleans for which the comparison of the values is true.
  auto isTypeMatching = [](ValueId id) {
    return id.getDatatype() == Datatype::Bool;
  };
  auto applyComparator = [](auto comparator, ValueId a, ValueId b) {
    return comparator(a.getBool(), b.getBool());
  };
  for (auto id : bools) {
    testGetRangesForId(ids.begin(), ids.end(), id, isTypeMatching,
                       applyComparator);
  }

  // The examples from issue #4052: `= true` and `> false` both yield `true`
  // and "1", but not "0".
  std::vector sorted{f, t, zero, one};
  using Ranges = std::vector<std::pair<std::vector<ValueId>::iterator,
                                       std::vector<ValueId>::iterator>>;
  auto it = sorted.begin();
  EXPECT_EQ(getRangesForId(sorted.begin(), sorted.end(), t, Comparison::EQ),
            (Ranges{{it + 1, it + 2}, {it + 3, it + 4}}));
  EXPECT_EQ(getRangesForId(sorted.begin(), sorted.end(), f, Comparison::GT),
            (Ranges{{it + 1, it + 2}, {it + 3, it + 4}}));
}

// Test `getRangesForId` on doubles that contain `NaN`s. A positive `NaN` is
// sorted between the positive and the negative numbers, a negative `NaN` after
// all negative numbers.
TEST_F(ValueIdComparators, DoublesWithNaN) {
  auto d = &ValueId::makeFromDouble;
  auto nan = d(std::numeric_limits<double>::quiet_NaN());
  auto negNan = d(-std::numeric_limits<double>::quiet_NaN());
  ASSERT_TRUE(nan.isNaN());
  ASSERT_TRUE(negNan.isNaN());

  // Sorted sequences of doubles with a positive `NaN`, a negative `NaN`, or
  // both. Each one is searched for several values with all six comparisons,
  // with and without empty ranges.
  using Ids = std::vector<ValueId>;
  Ids all{d(0.0), d(1.0), d(2.0), nan, d(-0.0), d(-1.0), d(-2.0), negNan};
  for (const Ids& ids :
       {Ids{nan}, Ids{negNan}, Ids{d(0.0), d(1.0), nan},
        Ids{nan, d(-0.0), d(-1.0)}, Ids{d(-1.0), negNan, negNan}, all}) {
    ASSERT_TRUE(ql::ranges::is_sorted(ids, compareByBits));
    for (auto value : {d(0.0), d(-0.0), ValueId::makeFromInt(0), d(1.0),
                       d(-1.0), d(1.5), d(-1.5), ValueId::makeFromInt(-1)}) {
      for (auto comparison : {Comparison::LT, Comparison::LE, Comparison::EQ,
                              Comparison::NE, Comparison::GE, Comparison::GT}) {
        for (bool removeEmptyRanges : {true, false}) {
          auto ranges = getRangesForId(ids.begin(), ids.end(), value,
                                       comparison, removeEmptyRanges);
          // The ranges are valid, sorted, and contain exactly the numbers that
          // fulfill the comparison.
          Ids contained;
          auto previousEnd = ids.begin();
          for (auto [begin, end] : ranges) {
            ASSERT_LE(previousEnd, begin);
            ASSERT_LE(begin, end);
            previousEnd = end;
            contained.insert(contained.end(), begin, end);
          }
          Ids expected;
          ql::ranges::copy_if(ids, std::back_inserter(expected),
                              [&](ValueId id) {
                                return compareIds(id, value, comparison) ==
                                       ComparisonResult::True;
                              });
          EXPECT_EQ(contained, expected)
              << value << " " << static_cast<int>(comparison) << " "
              << ids.size();
        }
      }
    }
  }
}

// _______________________________________________________________________
TEST_F(ValueIdComparators, undefinedWithItself) {
  auto u = ValueId::makeUndefined();
  using enum ComparisonResult;
  ASSERT_EQ(compareIds(u, u, Comparison::LT), Undef);
  ASSERT_EQ(compareIds(u, u, Comparison::LE), Undef);
  ASSERT_EQ(compareIds(u, u, Comparison::EQ), Undef);
  ASSERT_EQ(compareIds(u, u, Comparison::NE), Undef);
  ASSERT_EQ(compareIds(u, u, Comparison::GT), Undef);
  ASSERT_EQ(compareIds(u, u, Comparison::GE), Undef);
}

// _______________________________________________________________________
TEST_F(ValueIdComparators, contractViolations) {
  auto u = ValueId::makeUndefined();
  // Invalid value for the `Comparison` enum.
  ASSERT_ANY_THROW((
      compareIds(u, u, static_cast<Comparison>(qlever::enumSize<Comparison>))));
}
