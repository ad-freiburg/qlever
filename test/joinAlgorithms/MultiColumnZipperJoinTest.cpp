// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <algorithm>
#include <array>
#include <random>
#include <vector>

#include "util/joinAlgorithms/MultiColumnZipperJoin.h"

namespace {
using Column = std::vector<size_t>;
// A pair of row indices of the two inputs.
using Match = std::array<size_t, 2>;

// Join the two inputs with `multiColumnZipperJoinWithoutUndef` and return the
// pairs of matching rows in the order in which they are reported. Count the
// cancellation checks in `numCancellationChecks`, if given.
std::vector<Match> join(const std::vector<Column>& columnsA,
                        const std::vector<Column>& columnsB,
                        size_t* numCancellationChecks = nullptr) {
  std::vector<Match> result;
  ad_utility::multiColumnZipperJoinWithoutUndef(
      ql::span<const Column>{columnsA}, ql::span<const Column>{columnsB},
      [&result](size_t beginA, size_t endA, size_t beginB, size_t endB) {
        EXPECT_LT(beginA, endA);
        EXPECT_LT(beginB, endB);
        for (size_t a = beginA; a < endA; ++a) {
          for (size_t b = beginB; b < endB; ++b) {
            result.push_back({a, b});
          }
        }
      },
      [numCancellationChecks]() {
        if (numCancellationChecks != nullptr) {
          ++*numCancellationChecks;
        }
      });
  return result;
}

// Return the pairs of matching rows of the two inputs, computed by comparing
// each row of the first input with each row of the second input.
std::vector<Match> nestedLoopJoin(const std::vector<Column>& columnsA,
                                  const std::vector<Column>& columnsB) {
  std::vector<Match> result;
  for (size_t a = 0; a < columnsA.at(0).size(); ++a) {
    for (size_t b = 0; b < columnsB.at(0).size(); ++b) {
      bool isMatch = true;
      for (size_t col = 0; col < columnsA.size(); ++col) {
        isMatch = isMatch && columnsA.at(col).at(a) == columnsB.at(col).at(b);
      }
      if (isMatch) {
        result.push_back({a, b});
      }
    }
  }
  return result;
}

// Return `numColumns` columns with `numRows` random values below `numValues`
// each, with the rows sorted lexicographically.
template <typename Generator>
std::vector<Column> randomSortedColumns(size_t numColumns, size_t numRows,
                                        size_t numValues,
                                        Generator& generator) {
  std::uniform_int_distribution<size_t> distribution{0, numValues - 1};
  std::vector<std::vector<size_t>> rows(numRows);
  for (auto& row : rows) {
    for (size_t col = 0; col < numColumns; ++col) {
      row.push_back(distribution(generator));
    }
  }
  std::sort(rows.begin(), rows.end());
  std::vector<Column> columns(numColumns);
  for (const auto& row : rows) {
    for (size_t col = 0; col < numColumns; ++col) {
      columns.at(col).push_back(row.at(col));
    }
  }
  return columns;
}
}  // namespace

// _____________________________________________________________________________
TEST(MultiColumnZipperJoin, smallInputs) {
  using M = std::vector<Match>;
  // A single join column.
  EXPECT_EQ(join({{1, 3, 3, 5}}, {{0, 3, 5, 5, 7}}),
            (M{{1, 1}, {2, 1}, {3, 2}, {3, 3}}));
  // Two join columns: The rows are `(1, 2), (1, 4), (1, 4), (2, 0), (3, 3)`
  // and `(1, 1), (1, 4), (2, 0), (2, 0), (3, 2), (4, 3)`.
  EXPECT_EQ(join({{1, 1, 1, 2, 3}, {2, 4, 4, 0, 3}},
                 {{1, 1, 2, 2, 3, 4}, {1, 4, 0, 0, 2, 3}}),
            (M{{1, 1}, {2, 1}, {3, 2}, {3, 3}}));
  // Three join columns, where only the last column differs.
  EXPECT_EQ(join({{1, 1, 1}, {2, 2, 2}, {3, 4, 5}},
                 {{1, 1, 1}, {2, 2, 2}, {0, 4, 6}}),
            (M{{1, 1}}));
  // Empty inputs.
  EXPECT_TRUE(join({{}, {}}, {{1, 2}, {3, 4}}).empty());
  EXPECT_TRUE(join({{1, 2}, {3, 4}}, {{}, {}}).empty());
  EXPECT_TRUE(join({{}, {}}, {{}, {}}).empty());
  // No matches.
  EXPECT_TRUE(join({{1, 3}, {1, 1}}, {{1, 2, 3}, {0, 1, 2}}).empty());
}

// _____________________________________________________________________________
TEST(MultiColumnZipperJoin, randomInputs) {
  std::mt19937_64 generator{42};
  for (size_t numColumns : {1, 2, 3, 4}) {
    for (size_t numValues : {1, 2, 3, 10}) {
      for (size_t numRowsA : {0, 1, 7, 60}) {
        for (size_t numRowsB : {1, 13, 40}) {
          auto columnsA =
              randomSortedColumns(numColumns, numRowsA, numValues, generator);
          auto columnsB =
              randomSortedColumns(numColumns, numRowsB, numValues, generator);
          EXPECT_EQ(join(columnsA, columnsB),
                    nestedLoopJoin(columnsA, columnsB));
        }
      }
    }
  }
}

// Test the regular calls of `checkCancellation`, and the checks of the
// arguments.
TEST(MultiColumnZipperJoin, cancellationAndContract) {
  size_t numRows =
      3 *
      ad_utility::multiColumnZipperJoin::detail::STEPS_PER_CANCELLATION_CHECK;
  Column column(numRows, 3);
  size_t numCancellationChecks = 0;
  auto result = join({column, column}, {{3}, {3}}, &numCancellationChecks);
  EXPECT_EQ(result.size(), numRows);
  // The first column needs one step per row of the first input, the second
  // column too.
  EXPECT_GE(numCancellationChecks, 5);
  EXPECT_LE(numCancellationChecks, 7);

  EXPECT_ANY_THROW(join({{1}, {2}}, {{1}}));
  EXPECT_ANY_THROW(join({}, {}));
}
