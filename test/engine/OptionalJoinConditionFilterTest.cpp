// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for the `OptionalJoinConditionFilter`, which applies the condition of
// an OPTIONAL join to the rows that an `AddCombinedRowToIdTable` writes. The
// filter is tested together with an `AddCombinedRowToIdTable`, without an
// `OptionalJoin`.

#include <absl/strings/str_join.h>
#include <gmock/gmock.h>

#include <array>

#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "engine/AddCombinedRowToTable.h"
#include "engine/OptionalJoinConditionFilter.h"
#include "util/Random.h"

using namespace ad_utility::testing;

namespace {

constexpr auto U = Id::makeUndefined();
auto I = IntId;

// Parse a SPARQL expression, e.g. `?y < ?z`.
sparqlExpression::SparqlExpressionPimpl parseExpression(
    const std::string& expression) {
  auto query = parseQuery(
      absl::StrCat("SELECT * { ?s ?p ?o FILTER(", expression, ") }"));
  return query._rootGraphPattern._filters.at(0).expression_;
}

// An `IdTable` with the `content` as `IntId`s.
IdTable intTable(const VectorTable& content) {
  return makeIdTableFromVector(content, IntId);
}

// The columns `?x ?y ?z` of the rows that the `rowAdder_` of
// `FilterOnRowAdder` writes.
VariableToColumnMap xyzColumns() {
  return VariableToColumnMap{{{Variable{"?x"}, makePossiblyUndefinedColumn(0)},
                              {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                              {Variable{"?z"}, makePossiblyUndefinedColumn(2)}},
                             makeAllocator()};
}

// The order of the rows that a filter assumes, each of the three selects one of
// the implementations of `OptionalJoinConditionFilter`.
enum class Order { Any, LeftRowsInOrder, SortedByJoinValue };

// Print the `order`, for the messages of failed tests.
std::ostream& operator<<(std::ostream& os, Order order) {
  static constexpr std::array names{"Any", "LeftRowsInOrder",
                                    "SortedByJoinValue"};
  return os << "order " << names.at(static_cast<size_t>(order));
}

// The filter for the columns `xyzColumns()` with the `condition`, which
// assumes the `order`.
std::unique_ptr<OptionalJoinConditionFilter> makeFilter(
    Order order, const sparqlExpression::SparqlExpressionPimpl& condition,
    ad_utility::SharedCancellationHandle handle) {
  switch (order) {
    case Order::LeftRowsInOrder:
      return std::make_unique<OptionalJoinConditionFilterInOrder>(
          *getQec(), condition, xyzColumns(), std::move(handle),
          makeAllocator());
    case Order::SortedByJoinValue:
      return std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
          *getQec(), condition, xyzColumns(), 1, std::move(handle),
          makeAllocator());
    default:
      return std::make_unique<OptionalJoinConditionFilterOutOfOrder>(
          *getQec(), condition, xyzColumns(), std::move(handle),
          makeAllocator());
  }
}

// An `AddCombinedRowToIdTable` for the inputs `left_` and `right_` (columns
// `?x ?y` and `?x ?z`) that uses an `OptionalJoinConditionFilter` with the
// condition `?y < ?z`, see `makeFilter` for the `order`.
struct FilterOnRowAdder {
  IdTable left_;
  IdTable right_;
  sparqlExpression::SparqlExpressionPimpl condition_ =
      parseExpression("?y < ?z");
  // Owned by the `rowAdder_`.
  OptionalJoinConditionFilter* filter_;
  // The rows that the blockwise callback of the `rowAdder_` has seen last.
  IdTable seenByCallback_{3, makeAllocator()};
  // If true, the blockwise callback takes the rows out of the result, like a
  // lazy join, and appends them to `taken_`.
  bool takeRows_ = false;
  IdTable taken_{3, makeAllocator()};
  ad_utility::AddCombinedRowToIdTable rowAdder_;

  explicit FilterOnRowAdder(
      size_t bufferSize, Order order = Order::Any,
      IdTable left = intTable({{1, 10}, {1, 20}, {2, 30}, {3, 40}}),
      IdTable right = intTable({{1, 15}, {1, 25}, {2, 5}, {3, 50}}),
      ad_utility::SharedCancellationHandle handleOfFilter =
          std::make_shared<ad_utility::CancellationHandle<>>())
      : left_{std::move(left)},
        right_{std::move(right)},
        rowAdder_{1,
                  left_.asStaticView<0>(),
                  right_.asStaticView<0>(),
                  IdTable{3, makeAllocator()},
                  std::make_shared<ad_utility::CancellationHandle<>>(),
                  true,
                  bufferSize,
                  [this](IdTable& table, LocalVocab&) {
                    seenByCallback_ = table.clone();
                    if (takeRows_) {
                      taken_.insertAtEnd(table);
                      table.clear();
                    }
                  }} {
    auto filter = makeFilter(order, condition_, std::move(handleOfFilter));
    filter_ = filter.get();
    rowAdder_.setRowFilter(std::move(filter));
  }

  // The filter if the `order` was `Any`.
  const OptionalJoinConditionFilterOutOfOrder& outOfOrderFilter() const {
    return dynamic_cast<const OptionalJoinConditionFilterOutOfOrder&>(*filter_);
  }
};

}  // namespace

// Test that the pairs for which the condition doesn't hold are removed. The
// left row 1 (`?y = 20`) only has a match in its second pair, the left row 2
// has no match, so it gets a row with UNDEF on the right at the end.
TEST(OptionalJoinConditionFilter, filterAndAddRowsWithoutMatch) {
  for (size_t bufferSize : {1, 2, 3, 100}) {
    FilterOnRowAdder f{bufferSize};
    auto& r = f.rowAdder_;
    // Join value 1: (10, 15) true, (10, 25) true, (20, 15) false, (20, 25)
    // true.
    r.addRow(0, 0);
    r.addRow(0, 1);
    r.addRow(1, 0);
    r.addRow(1, 1);
    // Join value 2: (30, 5) false.
    r.addRow(2, 2);
    // Join value 3: (40, 50) true.
    r.addRow(3, 3);
    auto result = std::move(r).resultTable();
    EXPECT_EQ(
        result,
        intTable(
            {{1, 10, 15}, {1, 10, 25}, {1, 20, 25}, {3, 40, 50}, {2, 30, U}}))
        << "buffer size " << bufferSize;
    EXPECT_EQ(f.outOfOrderFilter().numRowsWithoutMatch(), 1u);
  }
}

// Test that a condition with `&&` (several FILTERs are combined like that) only
// holds if both parts hold. The pair (40, 50) holds `?y < ?z`, but not
// `?z < 30`, so the left row 3 has no match anymore.
TEST(OptionalJoinConditionFilter, conditionWithAndNeedsBothParts) {
  for (auto order :
       {Order::Any, Order::LeftRowsInOrder, Order::SortedByJoinValue}) {
    FilterOnRowAdder f{100, order};
    // The filter uses `condition_` by reference.
    f.condition_ = parseExpression("?y < ?z && ?z < 30");
    auto& r = f.rowAdder_;
    r.addRow(0, 0);
    r.addRow(0, 1);
    r.addRow(1, 0);
    r.addRow(1, 1);
    r.addRow(2, 2);
    r.addRow(3, 3);
    auto result = std::move(r).resultTable();
    EXPECT_EQ(
        result,
        intTable(
            {{1, 10, 15}, {1, 10, 25}, {1, 20, 25}, {2, 30, U}, {3, 40, U}}))
        << order;
  }
}

// Test that a left row with several pairs without a match gets only one row
// with UNDEF: Neither (30, 15) nor (30, 25) holds `?y < ?z`.
TEST(OptionalJoinConditionFilter, severalPairsWithoutMatchGiveOneRowWithUndef) {
  for (auto order :
       {Order::Any, Order::LeftRowsInOrder, Order::SortedByJoinValue}) {
    FilterOnRowAdder f{100, order, intTable({{1, 30}}),
                       intTable({{1, 15}, {1, 25}})};
    f.rowAdder_.addRow(0, 0);
    f.rowAdder_.addRow(0, 1);
    EXPECT_EQ(std::move(f.rowAdder_).resultTable(), intTable({{1, 30, U}}))
        << order;
  }
}

// Test that a pair without a match after a match doesn't give a row with UNDEF:
// (10, 15) holds `?y < ?z`, (10, 5) doesn't.
TEST(OptionalJoinConditionFilter, pairWithoutMatchAfterMatchIsRemoved) {
  for (auto order :
       {Order::Any, Order::LeftRowsInOrder, Order::SortedByJoinValue}) {
    FilterOnRowAdder f{100, order, intTable({{1, 10}}),
                       intTable({{1, 15}, {1, 5}})};
    f.rowAdder_.addRow(0, 0);
    f.rowAdder_.addRow(0, 1);
    EXPECT_EQ(std::move(f.rowAdder_).resultTable(), intTable({{1, 10, 15}}))
        << order;
  }
}

// Test that with the left rows in order, the result stays sorted: The row with
// UNDEF for the left row 2 takes the place of its pair. The input is that of
// `filterAndAddRowsWithoutMatch`.
TEST(OptionalJoinConditionFilter, leftRowsInOrderKeepTheOrder) {
  for (size_t bufferSize : {1, 2, 3, 100}) {
    FilterOnRowAdder f{bufferSize, Order::LeftRowsInOrder};
    auto& r = f.rowAdder_;
    r.addRow(0, 0);
    r.addRow(0, 1);
    r.addRow(1, 0);
    r.addRow(1, 1);
    r.addRow(2, 2);
    r.addRow(3, 3);
    auto result = std::move(r).resultTable();
    EXPECT_EQ(
        result,
        intTable(
            {{1, 10, 15}, {1, 10, 25}, {1, 20, 25}, {2, 30, U}, {3, 40, 50}}))
        << "buffer size " << bufferSize;
  }
}

// Test that with the left rows in order, the pairs of a left row can be split
// between two calls. The first pair of the left row 1 (`?y = 20`) fails, but
// the left row might still find a match, so its row with UNDEF is held back.
// The second pair matches. The callback takes the rows like a lazy join, so it
// never sees a row with UNDEF that is not part of the result.
TEST(OptionalJoinConditionFilter, leftRowsInOrderHoldBackLastLeftRow) {
  FilterOnRowAdder f{1, Order::LeftRowsInOrder};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  EXPECT_EQ(f.taken_.size(), 0);
  r.addRow(1, 1);
  EXPECT_EQ(f.taken_, intTable({{1, 20, 25}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// Test that a left row whose pairs are split between three calls gets no row
// with UNDEF if only the pair in the third call matches (left row 1 with
// `?y = 20`).
TEST(OptionalJoinConditionFilter, leftRowsInOrderMatchAfterTwoCalls) {
  FilterOnRowAdder f{1, Order::LeftRowsInOrder, intTable({{1, 10}, {1, 20}}),
                     intTable({{1, 15}, {1, 18}, {1, 25}})};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  r.addRow(1, 1);
  r.addRow(1, 2);
  EXPECT_EQ(f.taken_, intTable({{1, 20, 25}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// Test that a left row gets no row with UNDEF if its pair in an earlier call
// matches and its pair in the next call doesn't (left row 1 with `?y = 20`).
TEST(OptionalJoinConditionFilter, leftRowsInOrderMatchInEarlierCall) {
  FilterOnRowAdder f{1, Order::LeftRowsInOrder, intTable({{1, 20}}),
                     intTable({{1, 25}, {1, 15}})};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 20, 25}}));
}

// Test that a held back row with UNDEF is appended when the next call starts
// with another left row, before the rows of that call are written, so the
// order is kept. The left rows 1 and 2 have no match, each is the last left row
// of its call.
TEST(OptionalJoinConditionFilter,
     leftRowsInOrderAppendHeldBackRowBeforeNextCall) {
  FilterOnRowAdder f{1, Order::LeftRowsInOrder};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  r.addRow(2, 2);
  r.addRow(3, 3);
  EXPECT_EQ(f.taken_, intTable({{1, 20, U}, {2, 30, U}, {3, 40, 50}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// Test that a left row without a match that ends in a later call than it
// started gets its row with UNDEF in place of its first pair in that later
// call. The pairs of the left row 1 (`?y = 20`) are split between two calls.
TEST(OptionalJoinConditionFilter, leftRowsInOrderHeldBackRowEndsInNextCall) {
  FilterOnRowAdder f{2, Order::LeftRowsInOrder, intTable({{1, 20}, {2, 30}}),
                     intTable({{1, 15}, {1, 18}, {1, 19}, {2, 40}})};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  EXPECT_EQ(f.taken_.size(), 0);
  r.addRow(0, 2);
  r.addRow(1, 3);
  EXPECT_EQ(f.taken_, intTable({{1, 20, U}, {2, 30, 40}}));
}

// Test that the held back row with UNDEF of the last left row is appended at
// the end.
TEST(OptionalJoinConditionFilter, leftRowsInOrderAppendHeldBackRow) {
  FilterOnRowAdder f{1, Order::LeftRowsInOrder};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(1, 0);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 10, 15}, {1, 20, U}}));
}

// Test that a row without a partner ends the left row before it: The left row
// 2 has no match and the left row 3 has no partner, so the row with UNDEF of
// the left row 2 comes first. With buffer size 1, the row without a partner is
// the first row of the second call, so `beforeWritingRows` appends the held
// back row before it. With buffer size 100, both are written in the same call.
TEST(OptionalJoinConditionFilter, leftRowsInOrderRowWithoutPartnerEndsLeftRow) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, Order::LeftRowsInOrder};
    auto& r = f.rowAdder_;
    r.addRow(2, 2);
    r.addOptionalRow(3);
    EXPECT_EQ(std::move(r).resultTable(), intTable({{2, 30, U}, {3, 40, U}}))
        << "buffer size " << bufferSize;
  }
}

// Test that a row without a partner also ends a left row whose pairs are split
// between two calls: In the second call, the row without a partner of the left
// row 2 ends the left row 1 (`?y = 20`), which has no match.
TEST(OptionalJoinConditionFilter,
     leftRowsInOrderRowWithoutPartnerEndsHeldBackRow) {
  FilterOnRowAdder f{2, Order::LeftRowsInOrder, intTable({{1, 20}, {2, 30}}),
                     intTable({{1, 15}, {1, 18}, {1, 19}})};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  r.addRow(0, 2);
  r.addOptionalRow(1);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 20, U}, {2, 30, U}}));
}

// Test that with the left rows in order, a left row that comes after a later
// one is an error, as its row with UNDEF might already be written.
TEST(OptionalJoinConditionFilter, leftRowsInOrderThrowIfNotInOrder) {
  FilterOnRowAdder f{100, Order::LeftRowsInOrder};
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  r.addRow(0, 0);
  EXPECT_THROW(r.flush(), ad_utility::Exception);
}

// Test that with the left rows in order, pairs of a left row that are not
// consecutive are an error. Here the row without a partner of the left row 2
// comes between two pairs of the left row 1, in the same call (buffer size 100)
// or between two calls (buffer size 1).
TEST(OptionalJoinConditionFilter, leftRowsInOrderThrowIfPairsNotConsecutive) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, Order::LeftRowsInOrder};
    auto& r = f.rowAdder_;
    EXPECT_THROW(
        {
          r.addRow(1, 0);
          r.addOptionalRow(2);
          r.addRow(1, 1);
          r.flush();
        },
        ad_utility::Exception)
        << "buffer size " << bufferSize;
  }
}

// Test that with the left rows in order, the left input may only change after
// `finishPreviousLeftRows`, otherwise a held back row might lose its local
// vocab.
TEST(OptionalJoinConditionFilter, leftRowsInOrderThrowIfLeftInputChanges) {
  FilterOnRowAdder f{100, Order::LeftRowsInOrder};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  IdTable otherLeft = f.left_.clone();
  EXPECT_THROW(
      {
        r.setInput(otherLeft, f.right_);
        r.addRow(1, 0);
        r.flush();
      },
      ad_utility::Exception);
}

// Test that a change of the left input without `finishPreviousLeftRows` also
// throws if the left row of the first input has no match yet, so that its row
// with UNDEF is held back.
TEST(OptionalJoinConditionFilter,
     leftRowsInOrderThrowIfLeftInputChangesWithHeldBackRow) {
  FilterOnRowAdder f{100, Order::LeftRowsInOrder};
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  IdTable otherLeft = f.left_.clone();
  EXPECT_THROW(
      {
        r.setInput(otherLeft, f.right_);
        r.addRow(1, 0);
        r.flush();
      },
      ad_utility::Exception);
}

// Test that with the rows sorted by the join value, the result stays sorted:
// The row with UNDEF for the left row 2 comes right after its pair, before the
// pair of the join value 3. The input is that of
// `filterAndAddRowsWithoutMatch`.
TEST(OptionalJoinConditionFilter, sortedByJoinValueKeepTheOrder) {
  for (size_t bufferSize : {1, 2, 3, 100}) {
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue};
    auto& r = f.rowAdder_;
    r.addRow(0, 0);
    r.addRow(0, 1);
    r.addRow(1, 0);
    r.addRow(1, 1);
    r.addRow(2, 2);
    r.addRow(3, 3);
    auto result = std::move(r).resultTable();
    EXPECT_EQ(
        result,
        intTable(
            {{1, 10, 15}, {1, 10, 25}, {1, 20, 25}, {2, 30, U}, {3, 40, 50}}))
        << "buffer size " << bufferSize;
  }
}

// Test that with the rows sorted by the join value, the pairs of a left row
// need not be consecutive, as in a block-wise join where the right rows of a
// join value span two blocks: The left rows 0 and 1 are first joined with the
// right row 0, then with the right row 1. The left row 1 (`?y = 20`) has no
// match, its row with UNDEF comes after the last pair of the join value 1.
TEST(OptionalJoinConditionFilter, sortedByJoinValuePairsOfLeftRowSplit) {
  for (size_t bufferSize : {1, 2, 100}) {
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue,
                       intTable({{1, 10}, {1, 20}, {2, 30}}),
                       intTable({{1, 15}, {1, 18}, {2, 40}})};
    auto& r = f.rowAdder_;
    r.addRow(0, 0);
    r.addRow(1, 0);
    r.addRow(0, 1);
    r.addRow(1, 1);
    r.addRow(2, 2);
    // The left row 0 matches twice, the left row 1 never.
    EXPECT_EQ(std::move(r).resultTable(),
              intTable({{1, 10, 15}, {1, 10, 18}, {1, 20, U}, {2, 30, 40}}))
        << "buffer size " << bufferSize;
  }
}

// Test that with the rows sorted by the join value, a left row whose pairs are
// not consecutive gets no row with UNDEF if only its last pair matches: The
// pair (20, 15) of the left row 1 fails, (20, 25) matches.
TEST(OptionalJoinConditionFilter, sortedByJoinValueMatchInLaterPair) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue,
                       intTable({{1, 10}, {1, 20}}),
                       intTable({{1, 15}, {1, 25}})};
    auto& r = f.rowAdder_;
    r.addRow(0, 0);
    r.addRow(1, 0);
    r.addRow(0, 1);
    r.addRow(1, 1);
    EXPECT_EQ(std::move(r).resultTable(),
              intTable({{1, 10, 15}, {1, 10, 25}, {1, 20, 25}}))
        << "buffer size " << bufferSize;
  }
}

// Test that the rows with UNDEF of several join values that end in the same
// call are each inserted right after their join value. The pairs of the two
// left rows of the join values 1 and 2 are interleaved, as in a block-wise join
// whose right rows span two blocks, so these left rows get a state. In both
// join values, the first left row has no match and the second one has two.
// The left row of the join value 3 has a match.
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueSeveralJoinValuesWithoutMatchInOneCall) {
  FilterOnRowAdder f{100, Order::SortedByJoinValue,
                     intTable({{1, 20}, {1, 10}, {2, 30}, {2, 10}, {3, 10}}),
                     intTable({{1, 15}, {1, 18}, {2, 15}, {2, 18}, {3, 15}})};
  auto& r = f.rowAdder_;
  for (size_t leftRowIdx : {0, 2}) {
    r.addRow(leftRowIdx, leftRowIdx);
    r.addRow(leftRowIdx + 1, leftRowIdx);
    r.addRow(leftRowIdx, leftRowIdx + 1);
    r.addRow(leftRowIdx + 1, leftRowIdx + 1);
  }
  r.addRow(4, 4);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 10, 15},
                                                  {1, 10, 18},
                                                  {1, 20, U},
                                                  {2, 10, 15},
                                                  {2, 10, 18},
                                                  {2, 30, U},
                                                  {3, 10, 15}}));
}

// Test that with the rows sorted by the join value, the left rows of a join
// value that is complete in one call are finished right away if the pairs of
// each left row are consecutive: A left row without a match gets its row with
// UNDEF in place of its pairs, before the pairs of the later left rows of the
// join value. The left row 0 has two pairs that both fail, the left row 1 a
// matching and a failing one. The join value 2 ends with the last row of the
// call, so it still gets a state.
//
// NOTE: This is the shortcut `finishLeftRowsInPlaceIfPossible`, which needs no
// state. With a state, the row with UNDEF would come after the pairs of the
// join value, as in `sortedByJoinValueSeveralJoinValuesWithoutMatchInOneCall`.
TEST(OptionalJoinConditionFilter, sortedByJoinValueLeftRowsInPlace) {
  FilterOnRowAdder f{100, Order::SortedByJoinValue,
                     intTable({{1, 20}, {1, 10}, {2, 10}}),
                     intTable({{1, 15}, {1, 5}, {2, 15}})};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  r.addRow(1, 0);
  r.addRow(1, 1);
  r.addRow(2, 2);
  EXPECT_EQ(std::move(r).resultTable(),
            intTable({{1, 20, U}, {1, 10, 15}, {2, 10, 15}}));
}

// Test that with the rows sorted by the join value, a left row whose pairs
// continue from the previous call gets no row with UNDEF if only its pair in
// the second call matches. The buffer holds two rows, so the two failing pairs
// of the left row 0 fill the first call, and its matching pair starts the
// second call, which also ends the join value 1.
//
// NOTE: The join value 1 is complete in the second call, but it continues from
// the first one, so its left row keeps its state and is not finished by
// `finishLeftRowsInPlaceIfPossible`.
TEST(OptionalJoinConditionFilter, sortedByJoinValueMatchAfterCallBoundary) {
  FilterOnRowAdder f{2, Order::SortedByJoinValue, intTable({{1, 20}, {2, 10}}),
                     intTable({{1, 15}, {1, 18}, {1, 25}, {2, 15}})};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  r.addRow(0, 2);
  r.addRow(1, 3);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 20, 25}, {2, 10, 15}}));
}

// Test that the rows with UNDEF of a join value whose last pair is the last
// row of a call are inserted at the start of the next call, if that call
// starts with another join value. The callback takes the rows like a lazy
// join, so it never sees a row with UNDEF that is not part of the result. The
// left rows 1 and 2 have no match.
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueInsertRowsWithoutMatchInNextCall) {
  FilterOnRowAdder f{1, Order::SortedByJoinValue};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  EXPECT_EQ(f.taken_.size(), 0);
  r.addRow(2, 2);
  EXPECT_EQ(f.taken_, intTable({{1, 20, U}}));
  r.addRow(3, 3);
  EXPECT_EQ(f.taken_, intTable({{1, 20, U}, {2, 30, U}, {3, 40, 50}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// Test that with the rows sorted by the join value, a row without a partner
// ends the join value before it: The left row 2 has no match and the left row
// 3 has no partner, so the row with UNDEF of the left row 2 comes first, in the
// same call (buffer size 100) or at the start of the next call (buffer size 1).
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueRowWithoutPartnerEndsJoinValue) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue};
    auto& r = f.rowAdder_;
    r.addRow(2, 2);
    r.addOptionalRow(3);
    EXPECT_EQ(std::move(r).resultTable(), intTable({{2, 30, U}, {3, 40, U}}))
        << "buffer size " << bufferSize;
  }
}

// Test that the rows with UNDEF of the last join value are appended when the
// left rows are finished, here when the result is moved out.
TEST(OptionalJoinConditionFilter, sortedByJoinValueAppendRowsOfLastJoinValue) {
  FilterOnRowAdder f{100, Order::SortedByJoinValue};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(1, 0);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 10, 15}, {1, 20, U}}));
}

// Test that `finishPreviousLeftRows` may come between the pairs of a join
// value: It finishes the left rows so far, and more left rows of the same join
// value may follow, as in a block-wise join where the left rows of a join value
// span several blocks. The left row 1 (`?y = 20`) has no match, its row with
// UNDEF is appended before the pair of the left row 0.
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueFinishPreviousLeftRowsWithinJoinValue) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue};
    auto& r = f.rowAdder_;
    r.addRow(1, 0);
    r.finishPreviousLeftRows();
    r.addRow(0, 0);
    EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 20, U}, {1, 10, 15}}))
        << "buffer size " << bufferSize;
  }
}

// Test that with the rows sorted by the join value, a pair with a smaller join
// value than the pair before it is an error, as the rows with UNDEF of its join
// value might already be written.
TEST(OptionalJoinConditionFilter, sortedByJoinValueThrowIfNotSorted) {
  for (size_t bufferSize : {1, 100}) {
    SCOPED_TRACE(absl::StrCat("buffer size ", bufferSize));
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue};
    auto& r = f.rowAdder_;
    AD_EXPECT_THROW_WITH_MESSAGE(
        {
          r.addRow(3, 3);
          r.addRow(0, 0);
          r.flush();
        },
        ::testing::HasSubstr("not written sorted by the join value"));
  }
}

// Test that with the rows sorted by the join value, pairs of a join value that
// are not consecutive are an error. Here the row without a partner of the left
// row 2 comes between two pairs of the join value 1, in the same call (buffer
// size 100) or between two calls (buffer size 1).
TEST(OptionalJoinConditionFilter, sortedByJoinValueThrowIfPairsNotConsecutive) {
  for (size_t bufferSize : {1, 100}) {
    SCOPED_TRACE(absl::StrCat("buffer size ", bufferSize));
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue};
    auto& r = f.rowAdder_;
    AD_EXPECT_THROW_WITH_MESSAGE(
        {
          r.addRow(1, 0);
          r.addOptionalRow(2);
          r.addRow(1, 1);
          r.flush();
        },
        ::testing::HasSubstr("not consecutive"));
  }
}

// Test that with the rows sorted by the join value, a pair with UNDEF in the
// join column of its left row is an error.
TEST(OptionalJoinConditionFilter, sortedByJoinValueThrowIfJoinValueIsUndef) {
  FilterOnRowAdder f{100, Order::SortedByJoinValue, intTable({{U, 10}}),
                     intTable({{1, 15}})};
  f.rowAdder_.addRow(0, 0);
  AD_EXPECT_THROW_WITH_MESSAGE(f.rowAdder_.flush(),
                               ::testing::HasSubstr("is UNDEF"));
}

namespace {

// Like `FilterOnRowAdder` with `Order::SortedByJoinValue`, but with the two
// join columns `?x ?w`: The left input has the columns `?x ?w ?y`, the right
// input `?x ?w ?z`, and the condition is `?y < ?z`.
struct FilterOnRowAdderWithTwoJoinColumns {
  IdTable left_;
  IdTable right_;
  sparqlExpression::SparqlExpressionPimpl condition_ =
      parseExpression("?y < ?z");
  ad_utility::AddCombinedRowToIdTable rowAdder_;

  FilterOnRowAdderWithTwoJoinColumns(size_t bufferSize, IdTable left,
                                     IdTable right)
      : left_{std::move(left)},
        right_{std::move(right)},
        rowAdder_{2,
                  left_.asStaticView<0>(),
                  right_.asStaticView<0>(),
                  IdTable{4, makeAllocator()},
                  std::make_shared<ad_utility::CancellationHandle<>>(),
                  true,
                  bufferSize} {
    VariableToColumnMap columns{
        {{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
         {Variable{"?w"}, makeAlwaysDefinedColumn(1)},
         {Variable{"?y"}, makeAlwaysDefinedColumn(2)},
         {Variable{"?z"}, makePossiblyUndefinedColumn(3)}},
        makeAllocator()};
    rowAdder_.setRowFilter(
        std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
            *getQec(), condition_, std::move(columns), 2,
            std::make_shared<ad_utility::CancellationHandle<>>(),
            makeAllocator()));
  }
};

}  // namespace

// Test that with two join columns, the join value consists of both: The left
// rows 0 and 1 have the join values (1, 1) and (1, 2), which differ only in
// the second column. The left row 0 has no match, so its row with UNDEF comes
// before the pair of (1, 2), in the same call (buffer size 100) or at the
// start of the next call (buffer size 1).
TEST(OptionalJoinConditionFilter, sortedByJoinValueTwoJoinColumns) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdderWithTwoJoinColumns f{bufferSize,
                                         intTable({{1, 1, 20}, {1, 2, 10}}),
                                         intTable({{1, 1, 15}, {1, 2, 15}})};
    auto& r = f.rowAdder_;
    r.addRow(0, 0);
    r.addRow(1, 1);
    EXPECT_EQ(std::move(r).resultTable(),
              intTable({{1, 1, 20, U}, {1, 2, 10, 15}}))
        << "buffer size " << bufferSize;
  }
}

// Test that with two join columns, the join values have to increase also in
// the second column: (1, 2) before (1, 1) is an error.
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueTwoJoinColumnsThrowIfNotSorted) {
  for (size_t bufferSize : {1, 100}) {
    SCOPED_TRACE(absl::StrCat("buffer size ", bufferSize));
    FilterOnRowAdderWithTwoJoinColumns f{bufferSize,
                                         intTable({{1, 1, 20}, {1, 2, 10}}),
                                         intTable({{1, 1, 15}, {1, 2, 15}})};
    auto& r = f.rowAdder_;
    AD_EXPECT_THROW_WITH_MESSAGE(
        {
          r.addRow(1, 1);
          r.addRow(0, 0);
          r.flush();
        },
        ::testing::HasSubstr("not written sorted by the join value"));
  }
}

// Test that with two join columns, UNDEF in the second join column of a left
// row is an error, like in the first one.
TEST(OptionalJoinConditionFilter, sortedByJoinValueTwoJoinColumnsThrowIfUndef) {
  FilterOnRowAdderWithTwoJoinColumns f{100, intTable({{1, U, 10}}),
                                       intTable({{1, 1, 15}})};
  f.rowAdder_.addRow(0, 0);
  AD_EXPECT_THROW_WITH_MESSAGE(f.rowAdder_.flush(),
                               ::testing::HasSubstr("is UNDEF"));
}

// Test that the filter for rows sorted by the join value needs at least one
// join column.
TEST(OptionalJoinConditionFilter, sortedByJoinValueThrowIfNoJoinColumn) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      OptionalJoinConditionFilterSortedByJoinValue(
          *getQec(), parseExpression("?y < ?z"), xyzColumns(), 0,
          std::make_shared<ad_utility::CancellationHandle<>>(),
          makeAllocator()),
      ::testing::HasSubstr("numJoinColumns_ > 0"));
}

// Test that the row with UNDEF for a left row without a match is only written
// when the left rows are finished, because the left row might get another
// partner.
TEST(OptionalJoinConditionFilter, finishPreviousLeftRows) {
  FilterOnRowAdder f{1};
  auto& r = f.rowAdder_;
  r.addRow(2, 2);
  r.flush();
  EXPECT_EQ(f.seenByCallback_.size(), 0);
  r.finishPreviousLeftRows();
  // Rows without a partner are not affected by the condition. The row with
  // UNDEF is passed on with them in the next `flush`.
  r.addOptionalRow(3);
  EXPECT_EQ(f.seenByCallback_, intTable({{2, 30, U}, {3, 40, U}}));
  EXPECT_EQ(f.outOfOrderFilter().numRowsWithoutMatch(), 1u);
}

// Test that the row with UNDEF for a left row without a match takes the values
// of the left row, also in the join column, which is UNDEF there, but bound in
// the joined row.
TEST(OptionalJoinConditionFilter, rowWithoutMatchHasValuesOfLeftRow) {
  FilterOnRowAdder f{100, Order::Any, intTable({{U, 10}}), intTable({{1, 5}})};
  f.rowAdder_.addRow(0, 0);
  EXPECT_EQ(std::move(f.rowAdder_).resultTable(), intTable({{U, 10, U}}));
}

namespace {
// A block of an input with its own local vocab, like the blocks of a lazy
// result, as an input of `AddCombinedRowToIdTable::setInput`.
struct BlockWithLocalVocab {
  IdTable table_;
  LocalVocab localVocab_;
  template <size_t NumColumns>
  IdTableView<NumColumns> asStaticView() const {
    return table_.asStaticView<NumColumns>();
  }
  const LocalVocab& getLocalVocab() const { return localVocab_; }
};
}  // namespace

// Test that a candidate keeps the local vocab of its left row, even if the row
// adder has dropped that vocab in the meantime. This happens if the input
// changes to another left block while the result is empty.
TEST(OptionalJoinConditionFilter, candidatesKeepTheirLocalVocab) {
  auto* qec = getQec();
  auto word = localVocabEntryFromStringRepresentation(
      "\"a\"", qec->getLocalVocabContext());
  // Columns `?x ?y ?s`, the word is only in the local vocab of block `a`.
  BlockWithLocalVocab a{intTable({{1, 10, 0}}), makeLocalVocab()};
  a.table_(0, 2) = Id::makeFromLocalVocabIndex(
      a.localVocab_.getIndexAndAddIfNotContained(word));
  BlockWithLocalVocab b{intTable({{1, 20, 0}}), makeLocalVocab()};
  IdTable right = intTable({{1, 5}});

  auto condition = parseExpression("?y < ?z");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto filter = std::make_unique<OptionalJoinConditionFilterOutOfOrder>(
      *qec, condition,
      VariableToColumnMap{{{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
                           {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                           {Variable{"?s"}, makeAlwaysDefinedColumn(2)},
                           {Variable{"?z"}, makePossiblyUndefinedColumn(3)}},
                          makeAllocator()},
      handle, makeAllocator());
  ad_utility::AddCombinedRowToIdTable rowAdder{1, IdTable{4, makeAllocator()},
                                               handle, true, 1};
  rowAdder.setRowFilter(std::move(filter));
  // The only pair of the left row in `a` fails, it becomes a candidate.
  rowAdder.setInput(a, right);
  rowAdder.addRow(0, 0);
  // The result is still empty, so the row adder drops the local vocab of `a`.
  rowAdder.setInput(b, right);
  rowAdder.addRow(0, 0);
  const auto [table, localVocab] = std::move(rowAdder).toIdTableVocabPair();
  EXPECT_EQ(table, makeIdTableFromVector({{I(1), I(10), a.table_(0, 2), U},
                                          {I(1), I(20), I(0), U}}));
  EXPECT_THAT(localVocab.getAllWordsForTesting(), ::testing::Contains(word));
}

// Test that with the rows sorted by the join value, a row with UNDEF that is
// inserted between the rows of a later call keeps the local vocab of its left
// row. The left rows of the join value 1 are in the blocks `a` and `b`, the row
// adder drops the local vocab of `a` when the input changes to `b`. The row
// with UNDEF of the left row in `a` is inserted in the call with block `c`,
// before the pair of the join value 2.
TEST(OptionalJoinConditionFilter, sortedByJoinValueInsertedRowsKeepLocalVocab) {
  auto* qec = getQec();
  auto word = localVocabEntryFromStringRepresentation(
      "\"a\"", qec->getLocalVocabContext());
  // Columns `?x ?y ?s`, the word is only in the local vocab of block `a`.
  BlockWithLocalVocab a{intTable({{1, 10, 0}}), makeLocalVocab()};
  a.table_(0, 2) = Id::makeFromLocalVocabIndex(
      a.localVocab_.getIndexAndAddIfNotContained(word));
  BlockWithLocalVocab b{intTable({{1, 30, 0}}), makeLocalVocab()};
  BlockWithLocalVocab c{intTable({{2, 10, 0}}), makeLocalVocab()};
  IdTable right = intTable({{1, 5}, {2, 20}});

  auto condition = parseExpression("?y < ?z");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto filter = std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
      *qec, condition,
      VariableToColumnMap{{{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
                           {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                           {Variable{"?s"}, makeAlwaysDefinedColumn(2)},
                           {Variable{"?z"}, makePossiblyUndefinedColumn(3)}},
                          makeAllocator()},
      1, handle, makeAllocator());
  ad_utility::AddCombinedRowToIdTable rowAdder{1, IdTable{4, makeAllocator()},
                                               handle, true, 1};
  rowAdder.setRowFilter(std::move(filter));
  // The pairs of the join value 1 fail, the pair of the join value 2 matches.
  rowAdder.setInput(a, right);
  rowAdder.addRow(0, 0);
  rowAdder.setInput(b, right);
  rowAdder.addRow(0, 0);
  rowAdder.setInput(c, right);
  rowAdder.addRow(0, 1);
  const auto [table, localVocab] = std::move(rowAdder).toIdTableVocabPair();
  EXPECT_EQ(table, makeIdTableFromVector({{I(1), I(10), a.table_(0, 2), U},
                                          {I(1), I(30), I(0), U},
                                          {I(2), I(10), I(0), I(20)}}));
  EXPECT_THAT(localVocab.getAllWordsForTesting(), ::testing::Contains(word));
}

// Test that with the rows sorted by the join value, the local vocab of the
// result doesn't get a further set for each join value whose left row gets a
// row with UNDEF.
//
// NOTE: The filter keeps the local vocab of the left rows of each join value in
// a new `LocalVocab` and merges it into the local vocab of the result, see
// `LocalVocab::mergeWith`.
TEST(OptionalJoinConditionFilter, sortedByJoinValueLocalVocabDoesNotGrow) {
  auto* qec = getQec();
  auto word = localVocabEntryFromStringRepresentation(
      "\"a\"", qec->getLocalVocabContext());
  // Columns `?x ?y ?s`, five join values, each left row has the word in `?s`.
  BlockWithLocalVocab left{
      intTable({{1, 10, 0}, {2, 10, 0}, {3, 10, 0}, {4, 10, 0}, {5, 10, 0}}),
      makeLocalVocab()};
  const Id wordId = Id::makeFromLocalVocabIndex(
      left.localVocab_.getIndexAndAddIfNotContained(word));
  ql::ranges::fill(left.table_.getColumn(2), wordId);
  IdTable right = intTable({{1, 5}, {2, 5}, {3, 5}, {4, 5}, {5, 5}});

  auto condition = parseExpression("?y < ?z");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto filter = std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
      *qec, condition,
      VariableToColumnMap{{{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
                           {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                           {Variable{"?s"}, makeAlwaysDefinedColumn(2)},
                           {Variable{"?z"}, makePossiblyUndefinedColumn(3)}},
                          makeAllocator()},
      1, handle, makeAllocator());
  ad_utility::AddCombinedRowToIdTable rowAdder{1, IdTable{4, makeAllocator()},
                                               handle, true, 1};
  rowAdder.setRowFilter(std::move(filter));
  // Each pair fails, so each left row gets a row with UNDEF.
  rowAdder.setInput(left, right);
  for (size_t rowIdx = 0; rowIdx < 5; ++rowIdx) {
    rowAdder.addRow(rowIdx, rowIdx);
  }
  const auto [table, localVocab] = std::move(rowAdder).toIdTableVocabPair();
  EXPECT_EQ(table.size(), 5u);
  // The own (empty) set of the result and the set of `left`.
  EXPECT_EQ(localVocab.numSets(), 2u);
  EXPECT_THAT(localVocab.getAllWordsForTesting(), ::testing::Contains(word));
}

// Test that a candidate keeps only the local vocab of its left input, not the
// other local vocabs that the row adder has collected so far (here the one of
// the right input).
//
// NOTE: The blockwise callback takes the rows out of the result, like a lazy
// join, so the row adder drops the local vocabs of `left1` and `right1` when
// the input changes. The row with UNDEF of the left row in `left1` is then
// inserted in the call with `left2`, before the pair of the join value 2.
TEST(OptionalJoinConditionFilter, candidatesKeepOnlyTheLocalVocabOfTheirLeft) {
  auto* qec = getQec();
  const auto& context = qec->getLocalVocabContext();
  auto wordA = localVocabEntryFromStringRepresentation("\"a\"", context);
  auto wordR = localVocabEntryFromStringRepresentation("\"r\"", context);
  // Columns `?x ?y ?s` on the left and `?x ?z` on the right. The word "a" is
  // only in the local vocab of `left1`, the word "r" only in the one of
  // `right1`.
  BlockWithLocalVocab left1{intTable({{1, 10, 0}}), makeLocalVocab()};
  left1.table_(0, 2) = Id::makeFromLocalVocabIndex(
      left1.localVocab_.getIndexAndAddIfNotContained(wordA));
  BlockWithLocalVocab right1{intTable({{1, 5}}), makeLocalVocab()};
  right1.localVocab_.getIndexAndAddIfNotContained(wordR);
  BlockWithLocalVocab left2{intTable({{2, 10, 0}}), makeLocalVocab()};
  BlockWithLocalVocab right2{intTable({{2, 20}}), makeLocalVocab()};

  auto condition = parseExpression("?y < ?z");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto filter = std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
      *qec, condition,
      VariableToColumnMap{{{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
                           {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                           {Variable{"?s"}, makeAlwaysDefinedColumn(2)},
                           {Variable{"?z"}, makePossiblyUndefinedColumn(3)}},
                          makeAllocator()},
      1, handle, makeAllocator());
  // The nonempty blocks that the callback has taken, with their local vocabs.
  std::vector<IdTable> blocks;
  std::vector<LocalVocab> vocabsOfBlocks;
  ad_utility::AddCombinedRowToIdTable rowAdder{
      1,
      IdTable{4, makeAllocator()},
      handle,
      true,
      1,
      [&blocks, &vocabsOfBlocks](IdTable& table, LocalVocab& localVocab) {
        if (!table.empty()) {
          blocks.push_back(std::move(table));
          vocabsOfBlocks.push_back(std::move(localVocab));
          table.clear();
        }
      }};
  rowAdder.setRowFilter(std::move(filter));
  // The pair of the join value 1 fails, the pair of the join value 2 matches.
  rowAdder.setInput(left1, right1);
  rowAdder.addRow(0, 0);
  rowAdder.setInput(left2, right2);
  rowAdder.addRow(0, 0);
  EXPECT_TRUE(std::move(rowAdder).resultTable().empty());

  ASSERT_EQ(blocks.size(), 1u);
  EXPECT_EQ(blocks.at(0),
            makeIdTableFromVector({{I(1), I(10), left1.table_(0, 2), U},
                                   {I(2), I(10), I(0), I(20)}}));
  auto words =
      ::ranges::to_vector(vocabsOfBlocks.at(0).getAllWordsForTesting() |
                          ql::views::transform([](const auto& word) {
                            return std::string{word.toStringRepresentation()};
                          }));
  EXPECT_THAT(words, ::testing::Contains("\"a\""));
  EXPECT_THAT(words, ::testing::Not(::testing::Contains("\"r\"")));
}

// Test that with the rows sorted by the join value, the local vocabs of the
// result don't grow with the number of join values whose left rows get a row
// with UNDEF, also if the local vocabs of the left inputs have blank nodes, but
// no words.
//
// NOTE: `LocalVocab::mergeWith` also merges the blank nodes of a local vocab
// without words, see `finishLeftRowsWithState`.
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueLocalVocabWithOnlyBlankNodesDoesNotGrow) {
  // Has to outlive all local vocabs with its blank nodes.
  ad_utility::BlankNodeManager blankNodeManager;
  auto condition = parseExpression("?y < ?z");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto filter = std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
      *getQec(), condition,
      VariableToColumnMap{{{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
                           {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                           {Variable{"?b"}, makeAlwaysDefinedColumn(2)},
                           {Variable{"?z"}, makePossiblyUndefinedColumn(3)}},
                          makeAllocator()},
      1, handle, makeAllocator());
  // The number of blank node blocks in the local vocab of each nonempty block
  // that the callback has taken.
  std::vector<size_t> numBlankNodeBlocks;
  ad_utility::AddCombinedRowToIdTable rowAdder{
      1,
      IdTable{4, makeAllocator()},
      handle,
      true,
      1,
      [&numBlankNodeBlocks](IdTable& table, LocalVocab& localVocab) {
        if (!table.empty()) {
          numBlankNodeBlocks.push_back(
              localVocab.getOwnedLocalBlankNodeBlocks().size());
          table.clear();
        }
      }};
  rowAdder.setRowFilter(std::move(filter));

  // Ten left blocks with one row and the join values 0 to 9. In each row, `?b`
  // is a blank node from the local vocab of the block, which has no words. Each
  // pair fails, so each left row gets a row with UNDEF. Each pair is the last
  // row of its call, so its join value might continue, and the left row becomes
  // a candidate instead of being finished by `finishLeftRowsInPlaceIfPossible`.
  std::vector<BlockWithLocalVocab> leftBlocks;
  std::vector<BlockWithLocalVocab> rightBlocks;
  for (int64_t joinValue = 0; joinValue < 10; ++joinValue) {
    BlockWithLocalVocab left{intTable({{joinValue, 10, 0}}), makeLocalVocab()};
    left.table_(0, 2) = Id::makeFromBlankNodeIndex(
        left.localVocab_.getBlankNodeIndex(&blankNodeManager));
    leftBlocks.push_back(std::move(left));
    rightBlocks.push_back({intTable({{joinValue, 5}}), makeLocalVocab()});
  }
  for (size_t blockIdx : ad_utility::integerRange(leftBlocks.size())) {
    rowAdder.setInput(leftBlocks[blockIdx], rightBlocks[blockIdx]);
    rowAdder.addRow(0, 0);
    rowAdder.finishPreviousLeftRows();
  }
  // The callback has taken the rows with UNDEF of the first nine left rows, one
  // per block, the last one is still in the result. So the local vocabs of all
  // blocks have the same number of blank node blocks.
  EXPECT_EQ(std::move(rowAdder).resultTable().size(), 1u);
  ASSERT_EQ(numBlankNodeBlocks.size(), 9u);
  EXPECT_THAT(numBlankNodeBlocks, ::testing::Each(numBlankNodeBlocks.front()));
}

// Test that with the rows sorted by the join value, a join value that is a
// local vocab entry can still be compared to the next join value after its left
// input and the local vocab of that input are destroyed.
//
// NOTE: Without the copy in `lastJoinValueVocab_`, the comparison reads freed
// memory. The test then still passes in a normal build, only a build with
// AddressSanitizer (or valgrind) reports the error.
TEST(OptionalJoinConditionFilter,
     sortedByJoinValueLastJoinValueOutlivesItsLeftInput) {
  const auto& context = getQec()->getLocalVocabContext();
  // A block with the columns `?x ?y` and one row, whose join value is the
  // `word`, which is only in the local vocab of the block.
  auto blockWithJoinValue = [&context](const std::string& word) {
    BlockWithLocalVocab block{intTable({{0, 10}}), makeLocalVocab()};
    block.table_(0, 0) = Id::makeFromLocalVocabIndex(
        block.localVocab_.getIndexAndAddIfNotContained(
            localVocabEntryFromStringRepresentation(word, context)));
    return block;
  };
  auto a = std::make_optional(blockWithJoinValue("\"a\""));
  auto b = blockWithJoinValue("\"b\"");
  const Id joinValueOfA = a->table_(0, 0);
  const Id joinValueOfB = b.table_(0, 0);
  IdTable right = intTable({{0, 20}});

  // The blockwise callback takes the rows out of the result, like a lazy join,
  // so the row adder drops the local vocab of `a` when the input changes to
  // `b`. The pair of `a` matches, so there is no candidate that keeps it
  // either.
  FilterOnRowAdder f{1, Order::SortedByJoinValue};
  f.takeRows_ = true;
  f.rowAdder_.setInput(*a, right);
  f.rowAdder_.addRow(0, 0);
  f.rowAdder_.finishPreviousLeftRows();
  f.rowAdder_.setInput(b, right);
  a.reset();
  f.rowAdder_.addRow(0, 0);
  EXPECT_TRUE(std::move(f.rowAdder_).resultTable().empty());

  // Both pairs match.
  EXPECT_EQ(f.taken_, makeIdTableFromVector({{joinValueOfA, I(10), I(20)},
                                             {joinValueOfB, I(10), I(20)}}));
}

// Test that the evaluation of the condition can be cancelled.
TEST(OptionalJoinConditionFilter, cancellation) {
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  FilterOnRowAdder f{100, Order::Any, intTable({{1, 10}}), intTable({{1, 15}}),
                     handle};
  f.rowAdder_.addRow(0, 0);
  EXPECT_THROW(f.rowAdder_.flush(), ad_utility::CancellationException);
}

namespace {
// The rows of the `table` (with integer values) as integers, with -1 for
// UNDEF, so that they can be compared as a set and printed.
std::vector<std::array<int64_t, 3>> integerRows(const IdTable& table) {
  auto value = [](Id id) { return id.isUndefined() ? -1 : id.getInt(); };
  std::vector<std::array<int64_t, 3>> rows;
  for (const auto& row : table) {
    rows.push_back({value(row[0]), value(row[1]), value(row[2])});
  }
  return rows;
}

// The `rows` as a string like `(1,10) (1,20)`, for the messages of failed
// tests.
std::string rowsToString(const auto& rows) {
  return absl::StrJoin(rows, " ", [](std::string* out, const auto& row) {
    absl::StrAppend(out, "(", absl::StrJoin(row, ","), ")");
  });
}
}  // namespace

// Test that with the rows sorted by the join value, the filter gives the rows
// of the definition on random inputs: each pair that fulfills the condition,
// and one row with UNDEF for each left row without such a pair. The result is
// sorted by the join column.
//
// NOTE 1: Each join value has one to three left rows and up to three right rows
// (none means that its left rows have no partner). Its pairs are written per
// left row (as in a materialized join) or interleaved (as in a block-wise join
// whose right rows span several blocks). Its left rows may be split into
// groups with `finishPreviousLeftRows` in between (as in a block-wise join
// whose left rows span several blocks). With the different buffer sizes and
// with the callback taking the rows or not, this hits the shortcut
// `finishLeftRowsInPlaceIfPossible`, the state across calls, and the insertion
// of the rows with UNDEF.
//
// NOTE 2: After 30 runs, the test already covers all lines and branches of the
// filter that these inputs can reach, and it finds each of four errors that
// were built into `finishLeftRowsInPlaceIfPossible` for a check. The 100 runs
// are a margin for further combinations and take a few milliseconds.
TEST(OptionalJoinConditionFilter, sortedByJoinValueRandomInputs) {
  using ad_utility::RandomSeed;
  using ad_utility::SlowRandomIntGenerator;
  SlowRandomIntGenerator<size_t> numJoinValues{1, 5, RandomSeed::make(1)};
  SlowRandomIntGenerator<size_t> numLeftRows{1, 3, RandomSeed::make(2)};
  SlowRandomIntGenerator<size_t> numRightRows{0, 3, RandomSeed::make(3)};
  SlowRandomIntGenerator<int64_t> randomValue{0, 9, RandomSeed::make(4)};
  SlowRandomIntGenerator<size_t> oneOfFour{0, 3, RandomSeed::make(5)};
  SlowRandomIntGenerator<int> coin{0, 1, RandomSeed::make(6)};
  constexpr std::array<size_t, 4> bufferSizes{1, 2, 3, 100};
  // The rows of an input, with the join column `?x` and one more column.
  using Rows = std::vector<std::array<int64_t, 2>>;
  auto toIdTable = [](const Rows& rows) {
    IdTable table{2, makeAllocator()};
    for (const auto& [x, value] : rows) {
      table.push_back({I(x), I(value)});
    }
    return table;
  };
  // The rows of a join value in the left and the right input.
  struct JoinValue {
    size_t beginLeft_, endLeft_, beginRight_, endRight_;
    auto leftRowIndices() const {
      return ql::views::iota(beginLeft_, endLeft_);
    }
    auto rightRowIndices() const {
      return ql::views::iota(beginRight_, endRight_);
    }
  };

  for ([[maybe_unused]] size_t iteration : ad_utility::integerRange(100u)) {
    // The inputs, with the columns `?x ?y` and `?x ?z`.
    Rows leftRows;
    Rows rightRows;
    std::vector<JoinValue> joinValues;
    for (int64_t x :
         ql::views::iota(int64_t{0}, static_cast<int64_t>(numJoinValues()))) {
      auto row = [x, &randomValue]() {
        return std::array<int64_t, 2>{x, randomValue()};
      };
      JoinValue joinValue{leftRows.size(), 0, rightRows.size(), 0};
      ql::ranges::generate_n(std::back_inserter(leftRows), numLeftRows(), row);
      ql::ranges::generate_n(std::back_inserter(rightRows), numRightRows(),
                             row);
      joinValue.endLeft_ = leftRows.size();
      joinValue.endRight_ = rightRows.size();
      joinValues.push_back(joinValue);
    }

    // The rows of the definition.
    std::vector<std::array<int64_t, 3>> expected;
    for (const auto& joinValue : joinValues) {
      for (size_t leftRowIdx : joinValue.leftRowIndices()) {
        const auto [x, y] = leftRows[leftRowIdx];
        auto matchingZ = joinValue.rightRowIndices() |
                         ql::views::transform([&rightRows](size_t rightRowIdx) {
                           return rightRows[rightRowIdx][1];
                         }) |
                         ql::views::filter([y](int64_t z) { return y < z; });
        for (int64_t z : matchingZ) {
          expected.push_back({x, y, z});
        }
        if (ql::ranges::empty(matchingZ)) {
          expected.push_back({x, y, -1});
        }
      }
    }

    // Write the pairs, and record the calls for the message.
    const size_t bufferSize = bufferSizes.at(oneOfFour());
    FilterOnRowAdder f{bufferSize, Order::SortedByJoinValue,
                       toIdTable(leftRows), toIdTable(rightRows)};
    f.takeRows_ = coin() == 1;
    auto& r = f.rowAdder_;
    std::string calls;
    auto finishPreviousLeftRows = [&r, &calls]() {
      r.finishPreviousLeftRows();
      absl::StrAppend(&calls, "finish ");
    };
    // Write the `pairs` (left and right row) per left row or (sorted by the
    // right row) interleaved, and clear them.
    std::vector<std::array<size_t, 2>> pairs;
    auto writePairs = [&]() {
      if (coin() == 1) {
        ql::ranges::stable_sort(pairs, ql::ranges::less{},
                                [](const auto& pair) { return pair[1]; });
      }
      for (const auto& [leftRowIdx, rightRowIdx] : pairs) {
        r.addRow(leftRowIdx, rightRowIdx);
        absl::StrAppend(&calls, "(", leftRowIdx, ",", rightRowIdx, ") ");
      }
      pairs.clear();
    };
    for (const auto& joinValue : joinValues) {
      if (ql::ranges::empty(joinValue.rightRowIndices())) {
        for (size_t leftRowIdx : joinValue.leftRowIndices()) {
          r.addOptionalRow(leftRowIdx);
          absl::StrAppend(&calls, "optional(", leftRowIdx, ") ");
        }
        continue;
      }
      // The left rows are split into groups at random, with
      // `finishPreviousLeftRows` between them.
      for (size_t leftRowIdx : joinValue.leftRowIndices()) {
        for (size_t rightRowIdx : joinValue.rightRowIndices()) {
          pairs.push_back({leftRowIdx, rightRowIdx});
        }
        if (leftRowIdx + 1 < joinValue.endLeft_ && coin() == 1) {
          writePairs();
          finishPreviousLeftRows();
        }
      }
      writePairs();
      if (oneOfFour() == 0) {
        finishPreviousLeftRows();
      }
    }
    IdTable rest = std::move(r).resultTable();
    auto actual = integerRows(f.taken_);
    ql::ranges::copy(integerRows(rest), std::back_inserter(actual));

    auto message = absl::StrCat(
        "left ", rowsToString(leftRows), ", right ", rowsToString(rightRows),
        ", buffer size ", bufferSize, ", rows taken ", f.takeRows_, ", calls ",
        calls, ", result ", rowsToString(actual));
    ASSERT_TRUE(ql::ranges::is_sorted(actual, ql::ranges::less{},
                                      [](const auto& row) { return row[0]; }))
        << message;
    ql::ranges::sort(actual);
    ql::ranges::sort(expected);
    ASSERT_EQ(actual, expected) << message;
  }
}
