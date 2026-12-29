//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//  Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_SRC_UTIL_JOINALGORITHMS_FINDUNDEFRANGES_H
#define QLEVER_SRC_UTIL_JOINALGORITHMS_FINDUNDEFRANGES_H

#include <algorithm>

#include "backports/algorithm.h"
#include "global/Id.h"
#include "util/Generator.h"
#include "util/LexicographicLess.h"
#include "util/Views.h"

namespace ad_utility {
// The following functions `findSmallerUndefRanges...` have the following in
// common: For a single `row` of IDs find all the iterators in the sorted range
// `[begin, end)` that are lexicographically smaller than `row`, are compatible
// with `row` (meaning that on each position they have either the same value, or
// one of them is UNDEF), and contain at least one UNDEF entry. They all have to
// following preconditions (checked via `assert()` macros):
//   - The `row` must have the same number of entries than the elements in the
//     range `[begin, end)`
//   - The range `[begin, end)` must be lexicographically sorted.
// The resulting rows are returned via a generator of iterators. The boolean
// argument `outOfOrderElementFound` is set to true if the `row` contains at
// least one UNDEF entry, and one of the compatible rows from `[begin, end)`
// contains at least one UNDEF entry in a column in which `row` is defined.
// It is in general not possible for a zipper-style join algorithm to determine
// the correct position in the sorted output for such an element, so we have to
// keep track of this information. For example (5, UNDEF) and (UNDEF, 3) are
// compatible, but the result is (5, 3) which is not adjacent to any of the two
// inputs.
// -- End of comment for all functions --

// This function has the additional precondition that none of the entries of
// `row` may be UNDEF. This function runs in `O(2^C * log(N) + R)` where C
// is the number of columns, N is the size of the range `[begin, end)` and `R`
// is the number of matching elements.
// TODO<joka921> This can be optimized when we also know which columns of
// `[begin, end)` can possibly contain UNDEF values.
CPP_template(typename R, typename It)(
    requires ql::concepts::random_access_iterator<It>)
auto findSmallerUndefRangesForRowsWithoutUndef(
    const R& row, It begin, It end,
    [[maybe_unused]] bool& resultMightBeUnsorted) {
  using Row = typename std::iterator_traits<It>::value_type;
  assert(row.size() == (*begin).size());
  assert(ql::ranges::is_sorted(begin, end, ad_utility::lexicographicLess));
  assert((ql::ranges::all_of(row,
                             [](Id id) { return id != Id::makeUndefined(); })));

  const size_t numJoinColumns = row.size();
  // TODO<joka921> This can be done without copying.
  // Row rowLower = row;
  const size_t upperBound = size_t{1} << row.size();

  auto getIthMask = [row = Row{row}, numJoinColumns](size_t i) {
    auto rowLower = row;
    for (size_t j = 0; j < numJoinColumns; ++j) {
      rowLower[j] = (i >> (numJoinColumns - j - 1)) & 1
                        ? row[j]
                        : ValueId::makeUndefined();
    }
    return rowLower;
  };
  auto permutations = ql::views::iota(size_t{0}, upperBound - 1) |
                      ql::views::transform(getIthMask);
  return std::move(permutations) |
         ql::views::transform([begin, end](const Row& row) {
           auto rng = ql::ranges::equal_range(begin, end, row,
                                              ad_utility::lexicographicLess);
           return ad_utility::IteratorRange{rng.begin(), rng.end()};
         }) |
         ql::views::join;
}

// This function has the additional precondition, that the `row` contains
// UNDEF values in all the last `numLastUndefined` columns and no UNDEF values
// in the remaining columns. This function runs in `O(2^C * log(N) + R)` where C
// is the number of  defined columns (`numColumns - numLastUndefined`), N is the
// size of the range `[begin, end)` and `R` is the number of matching elements.

// TODO<joka921> We could also implement a version that is optimized on the
// [begin, end] range not having UNDEF values in some of the columns
CPP_template(typename It, typename RowT)(
    requires ql::concepts::random_access_iterator<It>)
auto findSmallerUndefRangesForRowsWithUndefInLastColumns(
    const RowT& row, const size_t numLastUndefined, It begin, It end,
    bool& resultMightBeUnsorted) {
  using Row = typename std::iterator_traits<It>::value_type;
  const size_t numJoinColumns = row.size();
  assert(row.size() == (*begin).size());
  assert(numJoinColumns >= numLastUndefined);
  assert(ql::ranges::is_sorted(begin, end, ad_utility::lexicographicLess));
  const size_t numDefinedColumns = numJoinColumns - numLastUndefined;
  for (size_t i = 0; i < numDefinedColumns; ++i) {
    assert(row[i] != Id::makeUndefined());
  }
  for (size_t i = numDefinedColumns; i < numJoinColumns; ++i) {
    assert(row[i] == Id::makeUndefined());
  }

  // If every entry in the row is UNDEF, then it is the smallest possible
  // row, and there can be no smaller row.
  auto getIthMask = [&row, numDefinedColumns](size_t permutationCounter) {
    Row rowLower{row};
    for (size_t colIdx = 0; colIdx < numDefinedColumns; ++colIdx) {
      rowLower[colIdx] =
          (permutationCounter >> (numDefinedColumns - colIdx - 1)) & 1
              ? row[colIdx]
              : ValueId::makeUndefined();
    }
    return rowLower;
  };
  const size_t upperBound = 1u << numDefinedColumns;
  auto permutations =
      ql::views::iota(size_t(0),
                      numLastUndefined == 0 ? size_t{0} : upperBound - 1) |
      ql::views::transform(getIthMask);

  // Compare only the defined columns. The matching rows are those that are
  // equal to the `row` in these columns, and they are adjacent in the sorted
  // range.
  //
  // NOTE: The end of these rows can't be found via the `lower_bound` of a row
  // whose last defined column is `incremented()`: an `Id` of type
  // `LocalVocabIndex` is not ordered by its bits (they are a pointer), so the
  // incremented `Id` is no valid `Id`, and `Id`s with different bits can be
  // equal.
  auto lessInDefinedColumns = [numDefinedColumns](const auto& a,
                                                  const auto& b) {
    return ad_utility::lexicographicLess(
        a | ql::views::take(numDefinedColumns),
        b | ql::views::take(numDefinedColumns));
  };
  return std::move(permutations) |
         ql::views::transform([begin, end, &resultMightBeUnsorted,
                               lessInDefinedColumns](const Row& row) {
           auto [begOfUndef, endOfUndef] =
               std::equal_range(begin, end, row, lessInDefinedColumns);
           resultMightBeUnsorted = true;
           return ad_utility::IteratorRange{begOfUndef, endOfUndef};
         }) |
         ql::views::join;
}

// This function has no additional preconditions, but runs in `O((end - begin) *
// numColumns)`.
CPP_template(typename It, typename RowT)(
    requires ql::concepts::random_access_iterator<It>)
auto findSmallerUndefRangesArbitrary(const RowT& row, It begin, It end,
                                     bool& resultMightBeUnsorted) {
  assert(row.size() == (*begin).size());
  assert(ql::ranges::is_sorted(begin, end, ad_utility::lexicographicLess));

  // To only get smaller entries, we first find a suitable upper bound in the
  // input range. We use `std::lower_bound` because the input row itself is not
  // a valid match.
  end = std::lower_bound(begin, end, row, ad_utility::lexicographicLess);

  const size_t numJoinColumns = row.size();
  auto isCompatible = [numJoinColumns, &row](const auto& otherIt) {
    const auto& otherRow = *otherIt;
    for (size_t k = 0u; k < numJoinColumns; ++k) {
      Id a = row[k];
      Id b = otherRow[k];
      bool aUndef = a == Id::makeUndefined();
      bool bUndef = b == Id::makeUndefined();
      bool eq = a == b;
      auto match = aUndef || bUndef || eq;
      if (!match) {
        return false;
      }
    }
    return true;
  };

  return ad_utility::IteratorRange(begin, end) |
         ql::views::filter(
             [isCompatible, &resultMightBeUnsorted](const auto& otherRow) {
               if (isCompatible(otherRow)) {
                 resultMightBeUnsorted = true;
                 return true;
               }
               return false;
             });
}

// This function first checks in which positions the `row` has UNDEF values, and
// then calls the cheapest possible of the functions defined above.
// Note: Using this function is always correct, but rather costly. We typically
// have additional information about the input (most notably which of the join
// columns contain no UNDEF at all) and therefore a more specialized routine
// should be chosen.
struct FindSmallerUndefRanges {
  CPP_template(typename Row, typename It)(
      requires ql::concepts::random_access_iterator<It>)
  auto operator()(const Row& row, It begin, It end,
                  bool& resultMightBeUnsorted) const {
    size_t numLastUndefined = 0;
    assert(row.size() > 0);
    auto it = ql::ranges::rbegin(row);
    auto rend = ql::ranges::rend(row);
    for (; it < rend; ++it) {
      if (*it != Id::makeUndefined()) {
        break;
      }
      ++numLastUndefined;
    }

    for (; it < rend; ++it) {
      if (*it == Id::makeUndefined()) {
        return ad_utility::InputRangeTypeErased{findSmallerUndefRangesArbitrary(
            row, begin, end, resultMightBeUnsorted)};
      }
    }
    if (numLastUndefined == 0) {
      return ad_utility::InputRangeTypeErased{
          findSmallerUndefRangesForRowsWithoutUndef(row, begin, end,
                                                    resultMightBeUnsorted)};
    } else {
      return ad_utility::InputRangeTypeErased{
          findSmallerUndefRangesForRowsWithUndefInLastColumns(
              row, numLastUndefined, begin, end, resultMightBeUnsorted)};
    }
  }
};
constexpr FindSmallerUndefRanges findSmallerUndefRanges;
}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_JOINALGORITHMS_FINDUNDEFRANGES_H
