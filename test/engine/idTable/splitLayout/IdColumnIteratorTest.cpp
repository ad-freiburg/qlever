// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <vector>

#include "IdColumnTestHelpers.h"
#include "backports/algorithm.h"
#include "backports/shift.h"
#include "engine/idTable/splitLayout/IdColumn.h"
#include "engine/idTable/splitLayout/IdColumnIterator.h"
#include "engine/idTable/splitLayout/IdColumnVector.h"
#include "engine/idTable/splitLayout/IdRef.h"

using namespace columnBasedIdTable::splitLayout;
using testHelpers::sampleIds;
using testHelpers::testAllocator;

// Test the iterator traits, dereferencing, and the subscript operator.
TEST(IdColumnIteratorTest, traitsAndDereference) {
  // Dereferencing yields the restricted reference (what `auto` deduces).
  static_assert(std::is_same_v<decltype(*IdColumnIterator{}), IdRef::Base>);
  static_assert(!std::is_same_v<decltype(*IdColumnIterator{}), IdRef>);
  static_assert(std::is_same_v<decltype(IdColumnIterator{}[0]), IdRef::Base>);

  // Unlike the full `IdRef`, it can only be assigned to as an rvalue: `*it =
  // id` writes, but `auto ref = *it; ref = id;` does not compile.
  static_assert(std::is_assignable_v<decltype(*IdColumnIterator{}), Id>);
  static_assert(!std::is_assignable_v<decltype(*IdColumnIterator{})&, Id>);
  static_assert(std::is_assignable_v<IdRef&, Id>);
  static_assert(std::is_same_v<IdColumnIterator::value_type, Id>);
  static_assert(std::is_same_v<IdColumnIterator::iterator_category,
                               std::random_access_iterator_tag>);

  // `*it` and `it[n]` yield the referenced elements.
  auto ids = sampleIds();
  const IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
  const auto it = vec.asConstView().begin();
  EXPECT_EQ(*it, ids.front());
  EXPECT_EQ(it[2], ids.at(2));
}

// Test the increment and decrement operators, both prefix and postfix.
TEST(IdColumnIteratorTest, incrementAndDecrement) {
  auto ids = sampleIds();
  const IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
  auto it = vec.asConstView().begin();

  // Prefix increment moves to the next element, postfix increment returns
  // the old position.
  EXPECT_EQ(*it, ids.at(0));
  ++it;
  EXPECT_EQ(*it, ids.at(1));
  auto old = it++;
  EXPECT_EQ(*old, ids.at(1));
  EXPECT_EQ(*it, ids.at(2));

  // The same for the decrements.
  --it;
  EXPECT_EQ(*it, ids.at(1));
  auto beforeDecrement = it--;
  EXPECT_EQ(*beforeDecrement, ids.at(1));
  EXPECT_EQ(*it, ids.at(0));
}

// Test the random-access arithmetic and the iterator difference.
TEST(IdColumnIteratorTest, randomAccessArithmetic) {
  auto ids = sampleIds();
  const IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
  const auto view = vec.asConstView();
  const auto begin = view.begin();

  // `+=` and `-=`.
  auto it = begin;
  it += 3;
  EXPECT_EQ(*it, ids.at(3));
  it -= 1;
  EXPECT_EQ(*it, ids.at(2));

  // The free `+` (both operand orders) and `-`.
  EXPECT_EQ(*(begin + 4), ids.at(4));
  EXPECT_EQ(*(4 + begin), ids.at(4));
  EXPECT_EQ(*((begin + 6) - 2), ids.at(4));

  // The difference of two iterators.
  EXPECT_EQ((begin + 5) - begin, 5);
  EXPECT_EQ(view.end() - view.begin(), static_cast<ptrdiff_t>(ids.size()));
}

// Test the comparison operators. They only compare the payload pointers and
// check in expensive-check builds that the datatype pointers agree, so the
// same position reached in two ways must compare equal and different
// positions must not.
TEST(IdColumnIteratorTest, comparisonOperators) {
  auto ids = sampleIds();
  const IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
  const auto view = vec.asConstView();
  const auto begin = view.begin();
  const auto second = begin + 1;

  // All six operators between the first and the second position.
  EXPECT_TRUE(begin == begin);
  EXPECT_TRUE(begin != second);
  EXPECT_TRUE(begin < second);
  EXPECT_TRUE(begin <= second);
  EXPECT_TRUE(begin <= begin);
  EXPECT_TRUE(second > begin);
  EXPECT_TRUE(second >= begin);
  EXPECT_TRUE(begin >= begin);
  EXPECT_FALSE(second < begin);
  EXPECT_TRUE(ConstIdColumnIterator::compareThreeWay(begin, second) < 0);

  // The third position reached via `+ 2` and via two increments.
  const auto viaArithmetic = begin + 2;
  auto viaIncrement = begin;
  ++viaIncrement;
  ++viaIncrement;
  EXPECT_TRUE(viaArithmetic == viaIncrement);
  EXPECT_FALSE(viaArithmetic != viaIncrement);
  EXPECT_TRUE(
      ConstIdColumnIterator::compareThreeWay(viaArithmetic, viaIncrement) == 0);
}

// Test that the mutable iterator converts to the const iterator, but not
// the other way round, and that the two can be compared with each other.
TEST(IdColumnIteratorTest, mutableIteratorConvertsToConstIterator) {
  static_assert(std::is_convertible_v<IdColumnIterator, ConstIdColumnIterator>);
  static_assert(
      !std::is_convertible_v<ConstIdColumnIterator, IdColumnIterator>);
  static_assert(std::is_same_v<IdColumnRef::iterator, IdColumnIterator>);
  static_assert(
      std::is_same_v<IdColumnRef::const_iterator, ConstIdColumnIterator>);

  // The converted iterator refers to the same position.
  auto ids = sampleIds();
  IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
  const ConstIdColumnIterator it = vec.asView().begin() + 2;
  EXPECT_EQ(*it, ids.at(2));
  EXPECT_TRUE(it == vec.asConstView().begin() + 2);

  // A mutable and a const iterator can be compared in both orders, like in
  // the bounds check of `BlockAndSubrange::setSubrange`.
  const IdColumnIterator mutableBegin = vec.asView().begin();
  EXPECT_TRUE(mutableBegin < it);
  EXPECT_TRUE(mutableBegin <= it);
  EXPECT_TRUE(it > mutableBegin);
  EXPECT_TRUE(it >= mutableBegin);
  EXPECT_TRUE(mutableBegin + 2 == it);
  EXPECT_TRUE(it != mutableBegin);
}

// Test that `iter_swap` swaps the referenced values.
TEST(IdColumnIteratorTest, iterSwapSwapsTheReferencedValues) {
  auto ids = sampleIds();
  IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
  const auto view = vec.asView();
  ql::ranges::iter_swap(view.begin() + 1, view.begin() + 2);
  EXPECT_EQ(vec[1], ids.at(2));
  EXPECT_EQ(vec[2], ids.at(1));
}

// Test the iterator in a range-based `for` loop and in `ranges::sort`.
TEST(IdColumnIteratorTest, rangeBasedForAndSort) {
  auto ids = sampleIds();
  IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};

  // The loop over the const view yields the ids in order.
  std::vector<Id> viaIteration;
  for (Id id : vec.asConstView()) {
    viaIteration.push_back(id);
  }
  EXPECT_THAT(viaIteration, ::testing::ElementsAreArray(ids));

  // Sorting the mutable view sorts the referenced values like sorting the
  // ids themselves.
  const auto mutableView = vec.asView();
  ql::ranges::sort(mutableView, {}, Id::getBitsL);
  std::vector<Id> sortedIds = ids;
  ql::ranges::sort(sortedIds, {}, Id::getBitsL);
  std::vector afterSort(mutableView.begin(), mutableView.end());
  EXPECT_THAT(afterSort, ::testing::ElementsAreArray(sortedIds));
}

// Test that `ql::shift_left` on a split column (which uses its member
// `shiftLeft`) shifts it like the ids themselves, for all shifts from none to
// beyond the end.
TEST(IdColumnIteratorTest, shiftLeft) {
  const auto ids = sampleIds();
  const auto size = static_cast<int64_t>(ids.size());
  for (int64_t n = 0; n <= size + 1; ++n) {
    IdColumnVector vec{ids.begin(), ids.end(), testAllocator()};
    const auto view = vec.asView();
    std::vector<Id> expected = ids;

    auto end = ql::shift_left(view.begin(), view.end() - 1, n);
    auto expectedEnd = ql::shift_left(expected.begin(), expected.end() - 1, n);

    EXPECT_EQ(end - view.begin(), expectedEnd - expected.begin());
    std::vector afterShift(view.begin(), view.end());
    EXPECT_THAT(afterShift, ::testing::ElementsAreArray(expected));
  }
}
