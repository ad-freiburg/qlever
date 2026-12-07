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

#include <gmock/gmock.h>

#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/ParsedQueryTestHelpers.h"
#include "engine/AddCombinedRowToTable.h"
#include "engine/OptionalJoinConditionFilter.h"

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

// _____________________________________________________________________________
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

// The filter for the columns `xyzColumns()` with the `condition`, which
// assumes that the left rows are written in order iff `leftRowsInOrder`.
std::unique_ptr<OptionalJoinConditionFilter> makeFilter(
    bool leftRowsInOrder,
    const sparqlExpression::SparqlExpressionPimpl& condition,
    ad_utility::SharedCancellationHandle handle) {
  if (leftRowsInOrder) {
    return std::make_unique<OptionalJoinConditionFilterInOrder>(
        *getQec(), condition, xyzColumns(), 2, std::move(handle),
        makeAllocator());
  }
  return std::make_unique<OptionalJoinConditionFilterOutOfOrder>(
      *getQec(), condition, xyzColumns(), 2, std::move(handle),
      makeAllocator());
}

// An `AddCombinedRowToIdTable` for the inputs `left_` and `right_` (columns
// `?x ?y` and `?x ?z`) that uses an `OptionalJoinConditionFilter` with the
// condition `?y < ?z`, see `makeFilter` for `leftRowsInOrder`.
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
      size_t bufferSize, bool leftRowsInOrder = false,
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
    auto filter =
        makeFilter(leftRowsInOrder, condition_, std::move(handleOfFilter));
    filter_ = filter.get();
    rowAdder_.setRowFilter(std::move(filter));
  }

  // The filter if `leftRowsInOrder` was false.
  const OptionalJoinConditionFilterOutOfOrder& outOfOrderFilter() const {
    return dynamic_cast<const OptionalJoinConditionFilterOutOfOrder&>(*filter_);
  }
};

}  // namespace

// _____________________________________________________________________________
// The pairs for which the condition doesn't hold are removed. The left row 1
// (`?y = 20`) only has a match in its second pair, the left row 2 has no
// match, so it gets a row with UNDEF on the right at the end.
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

// _____________________________________________________________________________
// A condition with `&&` (several FILTERs are combined like that) only holds if
// both parts hold. The pair (40, 50) holds `?y < ?z`, but not `?z < 30`, so the
// left row 3 has no match anymore.
TEST(OptionalJoinConditionFilter, conditionWithAndNeedsBothParts) {
  for (bool leftRowsInOrder : {false, true}) {
    FilterOnRowAdder f{100, leftRowsInOrder};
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
        << "leftRowsInOrder " << leftRowsInOrder;
  }
}

// _____________________________________________________________________________
// A left row with several pairs without a match gets only one row with UNDEF:
// Neither (30, 15) nor (30, 25) holds `?y < ?z`.
TEST(OptionalJoinConditionFilter, severalPairsWithoutMatchGiveOneRowWithUndef) {
  for (bool leftRowsInOrder : {false, true}) {
    FilterOnRowAdder f{100, leftRowsInOrder, intTable({{1, 30}}),
                       intTable({{1, 15}, {1, 25}})};
    f.rowAdder_.addRow(0, 0);
    f.rowAdder_.addRow(0, 1);
    EXPECT_EQ(std::move(f.rowAdder_).resultTable(), intTable({{1, 30, U}}))
        << "leftRowsInOrder " << leftRowsInOrder;
  }
}

// _____________________________________________________________________________
// A pair without a match after a match doesn't give a row with UNDEF: (10, 15)
// holds `?y < ?z`, (10, 5) doesn't.
TEST(OptionalJoinConditionFilter, pairWithoutMatchAfterMatchIsRemoved) {
  for (bool leftRowsInOrder : {false, true}) {
    FilterOnRowAdder f{100, leftRowsInOrder, intTable({{1, 10}}),
                       intTable({{1, 15}, {1, 5}})};
    f.rowAdder_.addRow(0, 0);
    f.rowAdder_.addRow(0, 1);
    EXPECT_EQ(std::move(f.rowAdder_).resultTable(), intTable({{1, 10, 15}}))
        << "leftRowsInOrder " << leftRowsInOrder;
  }
}

// _____________________________________________________________________________
// Like `filterAndAddRowsWithoutMatch`, but with the left rows in order. Then
// the row with UNDEF for the left row 2 takes the place of its pair, so the
// result stays sorted.
TEST(OptionalJoinConditionFilter, leftRowsInOrderKeepTheOrder) {
  for (size_t bufferSize : {1, 2, 3, 100}) {
    FilterOnRowAdder f{bufferSize, true};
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

// _____________________________________________________________________________
// With the left rows in order, the pairs of a left row can be split between
// two calls. The first pair of the left row 1 (`?y = 20`) fails, but the left
// row might still find a match, so its row with UNDEF is held back. The second
// pair matches. The callback takes the rows like a lazy join, so it never sees
// a row with UNDEF that is not part of the result.
TEST(OptionalJoinConditionFilter, leftRowsInOrderHoldBackLastLeftRow) {
  FilterOnRowAdder f{1, true};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  EXPECT_EQ(f.taken_.size(), 0);
  r.addRow(1, 1);
  EXPECT_EQ(f.taken_, intTable({{1, 20, 25}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// _____________________________________________________________________________
// The pairs of the left row 1 (`?y = 20`) are split between three calls. The
// first two fail, the third matches.
TEST(OptionalJoinConditionFilter, leftRowsInOrderMatchAfterTwoCalls) {
  FilterOnRowAdder f{1, true, intTable({{1, 10}, {1, 20}}),
                     intTable({{1, 15}, {1, 18}, {1, 25}})};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  r.addRow(1, 1);
  r.addRow(1, 2);
  EXPECT_EQ(f.taken_, intTable({{1, 20, 25}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// _____________________________________________________________________________
// The pairs of the left row 1 (`?y = 20`) are split between two calls. The
// first matches, the second doesn't, so the left row gets no row with UNDEF.
TEST(OptionalJoinConditionFilter, leftRowsInOrderMatchInEarlierCall) {
  FilterOnRowAdder f{1, true, intTable({{1, 20}}),
                     intTable({{1, 25}, {1, 15}})};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 20, 25}}));
}

// _____________________________________________________________________________
// The left rows 1 and 2 have no match, each is the last left row of its call.
// Their held back rows with UNDEF are appended when the next call starts with
// another left row, before its rows are written, so the order is kept.
TEST(OptionalJoinConditionFilter,
     leftRowsInOrderAppendHeldBackRowBeforeNextCall) {
  FilterOnRowAdder f{1, true};
  f.takeRows_ = true;
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  r.addRow(2, 2);
  r.addRow(3, 3);
  EXPECT_EQ(f.taken_, intTable({{1, 20, U}, {2, 30, U}, {3, 40, 50}}));
  EXPECT_EQ(std::move(r).resultTable().size(), 0);
}

// _____________________________________________________________________________
// The pairs of the left row 1 (`?y = 20`) are split between two calls, and
// none of them matches. In the second call the left row ends, so its first pair
// in that call becomes its row with UNDEF.
TEST(OptionalJoinConditionFilter, leftRowsInOrderHeldBackRowEndsInNextCall) {
  FilterOnRowAdder f{2, true, intTable({{1, 20}, {2, 30}}),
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

// _____________________________________________________________________________
// The held back row with UNDEF of the last left row is appended at the end.
TEST(OptionalJoinConditionFilter, leftRowsInOrderAppendHeldBackRow) {
  FilterOnRowAdder f{1, true};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(1, 0);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 10, 15}, {1, 20, U}}));
}

// _____________________________________________________________________________
// The left row 2 has no match, and the left row 3 has no partner. The row
// without a partner shows that the left row 2 has ended, so its row with UNDEF
// comes first. With buffer size 1, the row without a partner is the first row
// of the second call, so `beforeWritingRows` appends the held back row before
// it. With buffer size 100, both are written in the same call.
TEST(OptionalJoinConditionFilter, leftRowsInOrderRowWithoutPartnerEndsLeftRow) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, true};
    auto& r = f.rowAdder_;
    r.addRow(2, 2);
    r.addOptionalRow(3);
    EXPECT_EQ(std::move(r).resultTable(), intTable({{2, 30, U}, {3, 40, U}}))
        << "buffer size " << bufferSize;
  }
}

// _____________________________________________________________________________
// Like `leftRowsInOrderRowWithoutPartnerEndsLeftRow`, but the pairs of the left
// row 1 (`?y = 20`) are split between two calls. In the second call, the row
// without a partner of the left row 2 shows that the left row 1 has ended.
TEST(OptionalJoinConditionFilter,
     leftRowsInOrderRowWithoutPartnerEndsHeldBackRow) {
  FilterOnRowAdder f{2, true, intTable({{1, 20}, {2, 30}}),
                     intTable({{1, 15}, {1, 18}, {1, 19}})};
  auto& r = f.rowAdder_;
  r.addRow(0, 0);
  r.addRow(0, 1);
  r.addRow(0, 2);
  r.addOptionalRow(1);
  EXPECT_EQ(std::move(r).resultTable(), intTable({{1, 20, U}, {2, 30, U}}));
}

// _____________________________________________________________________________
// With the left rows in order, a left row that comes after a later one is an
// error, as its row with UNDEF might already be written.
TEST(OptionalJoinConditionFilter, leftRowsInOrderThrowIfNotInOrder) {
  FilterOnRowAdder f{100, true};
  auto& r = f.rowAdder_;
  r.addRow(1, 0);
  r.addRow(0, 0);
  EXPECT_THROW(r.flush(), ad_utility::Exception);
}

// _____________________________________________________________________________
// With the left rows in order, the pairs of a left row are consecutive. Here
// the row without a partner of the left row 2 comes between two pairs of the
// left row 1, in the same call (buffer size 100) or between two calls (buffer
// size 1).
TEST(OptionalJoinConditionFilter, leftRowsInOrderThrowIfPairsNotConsecutive) {
  for (size_t bufferSize : {1, 100}) {
    FilterOnRowAdder f{bufferSize, true};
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

// _____________________________________________________________________________
// With the left rows in order, the left input may only change after
// `finishPreviousLeftRows`, otherwise a held back row might lose its local
// vocab.
TEST(OptionalJoinConditionFilter, leftRowsInOrderThrowIfLeftInputChanges) {
  FilterOnRowAdder f{100, true};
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

// _____________________________________________________________________________
// Like `leftRowsInOrderThrowIfLeftInputChanges`, but the left row of the first
// input has no match yet, so its row with UNDEF is held back.
TEST(OptionalJoinConditionFilter,
     leftRowsInOrderThrowIfLeftInputChangesWithHeldBackRow) {
  FilterOnRowAdder f{100, true};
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

// _____________________________________________________________________________
// The row with UNDEF for a left row without a match is only written when the
// left rows are finished, because the left row might get another partner.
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

// _____________________________________________________________________________
// The row with UNDEF for a left row without a match takes the values of the
// left row, also in the join column, which is UNDEF there, but bound in the
// joined row.
TEST(OptionalJoinConditionFilter, rowWithoutMatchHasValuesOfLeftRow) {
  FilterOnRowAdder f{100, false, intTable({{U, 10}}), intTable({{1, 5}})};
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

// _____________________________________________________________________________
// A candidate keeps the local vocab of its left row, even if the row adder has
// dropped that vocab in the meantime. This happens if the input changes to
// another left block while the result is empty.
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
      3, handle, makeAllocator());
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

// _____________________________________________________________________________
// The evaluation of the condition can be cancelled.
TEST(OptionalJoinConditionFilter, cancellation) {
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  FilterOnRowAdder f{100, false, intTable({{1, 10}}), intTable({{1, 15}}),
                     handle};
  f.rowAdder_.addRow(0, 0);
  EXPECT_THROW(f.rowAdder_.flush(), ad_utility::CancellationException);
}
