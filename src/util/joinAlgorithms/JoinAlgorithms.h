//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_SRC_UTIL_JOINALGORITHMS_JOINALGORITHMS_H
#define QLEVER_SRC_UTIL_JOINALGORITHMS_JOINALGORITHMS_H

#include <cmath>
#include <cstdint>
#include <optional>
#include <type_traits>

#include "backports/algorithm.h"
#include "backports/concepts.h"
#include "backports/span.h"
#include "engine/idTable/IdTable.h"
#ifdef QLEVER_USE_SPLIT_LAYOUT
#include "engine/idTable/splitLayout/IdColumnAlgorithms.h"
#endif
#include "global/Id.h"
#include "util/ComparisonHelpers.h"
#include "util/InputRangeUtils.h"
#include "util/LexicographicLess.h"
#include "util/TransparentFunctors.h"
#include "util/TypeTraits.h"
#include "util/joinAlgorithms/FindUndefRanges.h"
#include "util/joinAlgorithms/JoinColumnMapping.h"

namespace ad_utility {

// Some helper concepts.

namespace joinAlgorithms::detail {
template <typename T, typename U>
CPP_requires(HasMinus, requires(T&& a, U&& b)(a - b));

// A `CompatibleRowAction` of the block-wise joins below may have a member
// function `finishPreviousLeftRows()`, see
// `BlockZipperJoinImpl::finishPreviousLeftRowsImpl`.
template <typename T>
CPP_requires(HasFinishPreviousLeftRows,
             requires(T& t)(t.finishPreviousLeftRows()));
}  // namespace joinAlgorithms::detail

// A  function `F` fulfills `UnaryIteratorFunction` if it can be called with a
// single argument of the `Range`'s iterator type (NOT value type).
template <typename F, typename Range>
CPP_concept UnaryIteratorFunction =
    ql::concepts::invocable<F, ql::ranges::iterator_t<Range>>;

// A  function `F` fulfills `BinaryIteratorFunction` if it can be called with
// two arguments of the `Range1/2`'s iterator types (NOT value type).
template <typename F, typename Range1, typename Range2>
CPP_concept BinaryIteratorFunction =
    ql::concepts::invocable<F, ql::ranges::iterator_t<Range1>,
                            ql::ranges::iterator_t<Range2>>;

// Helper type to indicate the different join modes.
enum class JoinType { JOIN, OPTIONAL, MINUS };

// Types for callers of `zipperJoinForBlocksWithoutUndef` and
// `zipperJoinForBlocksWithPotentialUndef` to use as function parameters for
// implicit template type deduction.
using OptionalJoinTag = std::integral_constant<JoinType, JoinType::OPTIONAL>;
using MinusJoinTag = std::integral_constant<JoinType, JoinType::MINUS>;

// Note: In the following functions, two rows of IDs are called `compatible` if
// for each position they are equal, or at least one of them is UNDEF. This is
// exactly the semantics of the SPARQL standard for rows that match in a JOIN
// operation.
namespace joinAlgorithms::detail {

template <typename F, typename It1, typename It2>
CPP_requires(HasAddRowsRequires,
             requires(F& p, It1 it1, It2 it2)(p.addRows(it1, it1, it2, it2)));

template <typename F, typename It1, typename It2>
CPP_concept HasAddRows = CPP_requires_ref(HasAddRowsRequires, F, It1, It2);

}  // namespace joinAlgorithms::detail

/**
 * @brief This function performs a merge/zipper join that also handles UNDEF
 * values correctly. It is highly configurable to also support OPTIONAL joins
 * and MINUS and to allow for optimizations when some of the columns don't
 * contain UNDEF values.
 * @param left The left input to the join algorithm. Typically a range of rows
 * of IDs (e.g.`IdTable` or `IdTableView`).
 * @param right The right input to the join algorithm.
 * @param lessThan This function is called with one element from `left` and
 * `right` each and must return `true` if the first argument comes before the
 * second one. The ranges `left` and `right` must be sorted according to this
 *          function.
 * @param compatibleRowAction When an element from `left` and an element from
 * `right` match (either because they compare equal wrt the `lessThan` relation
 * or because they are found by the `findSmallerUndef...` functions (see below),
 * this function is called with the two *iterators* to the  elements, i.e .
 * `compatibleRowAction(itToLeft, itToRight)`
 * @param findSmallerUndefRangesLeft A function that takes an element `el` from
 * `right` and returns all the iterators to elements from `left` that are
 * smaller than `el` but are still compatible to `el` because of UNDEF
 * values. This should be one of the functions in `FindUndefRanges.h` or
 * `ad_utility::noop` if it is known in advance that the left input contains no
 * UNDEF values.
 * @param findSmallerUndefRangesRight Similar to `findSmallerUndefRangesLeft`
 * but reversed: gets an element from `left` and returns the compatible but
 * smaller elements from `right`.
 * @param elFromFirstNotFoundAction This function is called for each iterator in
 * `left` for which no corresponding match in `right` was found. This is `noop`
 * for "normal` joins, but can be set to implement `OPTIONAL` or `MINUS`.
 * @param checkCancellation Is called many times during processing to allow
 * cancelling this join operation at arbitrary times. It is supposed to throw
 * a proper exception. Typically implementations will just
 * CancellationHandle::throwIfCancelled().
 * @return 0 if the result is sorted, > 0 if the result is not sorted. `Sorted`
 * means that all the calls to `compatibleRowAction` were ordered wrt
 * `lessThan`. A result being out of order can happen if two rows with UNDEF
 * values in different places are merged, or when performing OPTIONAL or MINUS
 * with UNDEF values in the left input. TODO<joka921> The second of the
 * described cases leads to two sorted ranges in the output, this can possibly
 * be exploited to fix the result in a cheaper way than a full sort.
 * The `CoverUndefRanges` parameter is used to disable coverage checks for
 * undefined ranges. This is useful when the iterator pointing to undefined
 * ranges is not within `Range1` and has already been processed by something
 * else.
 */
CPP_template(typename Range1, typename Range2, typename LessThan,
             typename CompatibleRowAction, typename FindSmallerUndefRangesLeft,
             typename FindSmallerUndefRangesRight,
             typename ElFromFirstNotFoundAction = decltype(noop),
             typename CheckCancellation = decltype(noop),
             typename CoverUndefRanges = std::true_type)(
    requires ql::ranges::random_access_range<Range1> &&
    ql::ranges::random_access_range<Range2>)
[[nodiscard]] auto zipperJoinWithUndef(
    const Range1& left, const Range2& right, const LessThan& lessThan,
    const CompatibleRowAction& compatibleRowAction,
    const FindSmallerUndefRangesLeft& findSmallerUndefRangesLeft,
    const FindSmallerUndefRangesRight& findSmallerUndefRangesRight,
    ElFromFirstNotFoundAction elFromFirstNotFoundAction = {},
    CheckCancellation checkCancellation = {}, CoverUndefRanges = {}) {
  // If this is not an OPTIONAL join or a MINUS we can apply several
  // optimizations, so we store this information.
  static constexpr bool hasNotFoundAction =
      !ad_utility::isSimilar<ElFromFirstNotFoundAction, decltype(noop)>;

  // Iterators for both ranges that will be used to advance during the zipper
  // algorithm.
  auto it1 = std::begin(left);
  auto end1 = std::end(left);
  auto it2 = std::begin(right);
  auto end2 = std::end(right);

  // If this is an OPTIONAL join or a MINUS then we have to keep track of the
  // information for which elements from the left input we have already found a
  // match in the right input. We call these elements "covered". For all
  // uncovered elements the `elFromFirstNotFoundAction` has to be called at the
  // end.
  std::vector<bool> coveredFromLeft;
  if constexpr (hasNotFoundAction) {
    coveredFromLeft.resize(left.size());
  }
  auto cover = [&coveredFromLeft, begLeft = std::begin(left)](auto it) {
    if constexpr (hasNotFoundAction) {
      AD_EXPENSIVE_CHECK(it >= begLeft);
      coveredFromLeft.at(it - begLeft) = true;
    }
    (void)coveredFromLeft, (void)begLeft;
  };

  // Store the information whether the output contains rows that are completely
  // out of order because matching rows with UNDEF values in different columns
  // were encountered.
  bool outOfOrderFound = false;

  // The following function has to be called for every element in `right`. It
  // finds all elements in `left` that are smaller than the element, but are
  // compatible with it (because of UNDEF values this might happen) and adds
  // these matches to the result. The range `[leftBegin, leftEnd)` must cover
  // all elements in `left` that are smaller than `*itFromRight` to work
  // correctly. It would thus be always correct to pass in `left.begin()` and
  // `left.end()`, but passing in smaller ranges is more efficient.
  auto mergeWithUndefLeft = [&](auto itFromRight, auto leftBegin,
                                auto leftEnd) {
    checkCancellation();
    if constexpr (!isSimilar<FindSmallerUndefRangesLeft, Noop>) {
      // We need to bind the const& to a variable, else it will be
      // dangling inside the `findSmallerUndefRangesLeft` generator.
      const auto& row = *itFromRight;
      for (const auto& it : findSmallerUndefRangesLeft(row, leftBegin, leftEnd,
                                                       outOfOrderFound)) {
        if (lessThan(*it, *itFromRight)) {
          compatibleRowAction(it, itFromRight);
          if constexpr (CoverUndefRanges::value) {
            cover(it);
          }
        }
      }
    }
  };

  // This function returns true if and only if the given `row` (which is an
  // element of `left` or `right`) contains no UNDEF values. It is used inside
  // the following `mergeWithUndefRight` function.
  auto containsNoUndefined = [](const auto& row) {
    using T = std::decay_t<decltype(row)>;
    if constexpr (isSimilar<FindSmallerUndefRangesLeft, Noop> &&
                  isSimilar<FindSmallerUndefRangesRight, Noop>) {
      return true;
    } else if constexpr (std::is_convertible_v<T, Id>) {
      return row != Id::makeUndefined();
    } else {
      return (ql::ranges::none_of(
          row, [](Id id) { return id == Id::makeUndefined(); }));
    }
  };

  // This function is the inverse of `mergeWithUndefLeft` above. The bool
  // argument `hasNoMatch` has to be set to `true` iff no exact match for
  // `*itFromLeft` was found in `right`. If `hasNoMatch` is `true` and no
  // matching smaller rows are found in `right` and `*itFromLeft` contains no
  // UNDEF values, then the `elFromFirstNotFoundAction` is directly called
  // from inside this lambda. That way, the "optional" row will be in the
  // correct place in the result. The condition about containing no UNDEF values
  // is important, because otherwise `*itFromLeft` may be compatible to a larger
  // element in `right` that is only discovered later.
  auto mergeWithUndefRight = [&](auto itFromLeft, auto beginRight,
                                 auto endRight, bool hasNoMatch) {
    checkCancellation();
    if constexpr (!isSimilar<FindSmallerUndefRangesRight, Noop>) {
      bool compatibleWasFound = false;
      // We need to bind the const& to a variable, else it will be
      // dangling inside the `findSmallerUndefRangesRight` generator.
      const auto& row = *itFromLeft;
      for (const auto& it : findSmallerUndefRangesRight(
               row, beginRight, endRight, outOfOrderFound)) {
        if (lessThan(*it, *itFromLeft)) {
          compatibleWasFound = true;
          compatibleRowAction(itFromLeft, it);
        }
      }
      if (compatibleWasFound) {
        cover(itFromLeft);
      } else if (hasNoMatch && containsNoUndefined(row)) {
        elFromFirstNotFoundAction(itFromLeft);
        cover(itFromLeft);
      }
    } else {
      if (hasNoMatch && containsNoUndefined(*itFromLeft)) {
        elFromFirstNotFoundAction(itFromLeft);
        cover(itFromLeft);
      }
    }
  };

  // The main loop of the zipper algorithm. It is wrapped in a lambda, so we can
  // easily `break` from an inner loop via a `return` statement.
  [&]() {
    // Iterate over all elements in `left` and `right` that have no exact
    // matches in the counterpart. We have to still call the correct
    // `mergeWithUndef...` function for each element.
    while (it1 < end1 && it2 < end2) {
      while (lessThan(*it1, *it2)) {
        // The last argument means "no exact match was found for this element".
        mergeWithUndefRight(it1, std::begin(right), it2, true);
        ++it1;
        if (it1 >= end1) {
          return;
        }
      }
      while (lessThan(*it2, *it1)) {
        mergeWithUndefLeft(it2, std::begin(left), it1);
        ++it2;
        if (it2 >= end2) {
          return;
        }
      }
      checkCancellation();

      // Find the following ranges in `left` and `right` where the elements are
      // equal.
      auto eq = ad_utility::makeEqualityFromLessThan(lessThan);
      auto endSame1 = ql::ranges::find_if_not(
          it1, end1, [&](const auto& row) { return eq(row, *it2); });
      auto endSame2 = ql::ranges::find_if_not(
          it2, end2, [&](const auto& row) { return eq(*it1, row); });
      checkCancellation();

      for (auto it = it1; it != endSame1; ++it) {
        mergeWithUndefRight(it, std::begin(right), it2, false);
      }
      for (auto it = it2; it != endSame2; ++it) {
        mergeWithUndefLeft(it, std::begin(left), it1);
      }

      // Add all the matching rows to the result.
      // TODO<joka921> We should at some point enforce that all the
      // `CompatibleRowAction`s support adding multiple rows at once.
      if constexpr (joinAlgorithms::detail::HasAddRows<
                        CompatibleRowAction, decltype(it1), decltype(it2)>) {
        compatibleRowAction.addRows(it1, endSame1, it2, endSame2);
        if constexpr (hasNotFoundAction) {
          for (; it1 != endSame1; ++it1) {
            cover(it1);
          }
        }
      } else {
        for (; it1 != endSame1; ++it1) {
          checkCancellation();
          cover(it1);
          for (auto innerIt2 = it2; innerIt2 != endSame2; ++innerIt2) {
            compatibleRowAction(it1, innerIt2);
          }
        }
      }
      it1 = endSame1;
      it2 = endSame2;
    }
  }();
  checkCancellation();

  // Deal with the remaining elements that have no exact match in the other
  // input.
  for (auto it = it2; it != end2; ++it) {
    mergeWithUndefLeft(it, std::begin(left), std::end(left));
  }
  for (; it1 != end1; ++it1) {
    mergeWithUndefRight(it1, std::begin(right), std::end(right), true);
  }

  // If this is an OPTIONAL or MINUS join it might be that we have elements from
  // `left` that have no match in `right` and for which the
  // `elFromFirstNotFoundAction` hast not yet been called. Those are now added
  // to the result. These elements form a sorted range at the end of the output.
  size_t numOutOfOrderAtEnd = 0;
  if constexpr (hasNotFoundAction) {
    for (size_t i = 0; i < coveredFromLeft.size(); ++i) {
      if (!coveredFromLeft[i]) {
        checkCancellation();
        elFromFirstNotFoundAction(std::begin(left) + i);
        ++numOutOfOrderAtEnd;
      }
    }
  }

  // If The return value is 0, then the result is sorted. If the return value is
  // `max()` then we can provide no guarantees about the sorting of the result.
  // Otherwise, the result consists of two consecutive sorted ranges, the second
  // of which has length `returnValue`.
  size_t numOutOfOrder =
      outOfOrderFound ? std::numeric_limits<size_t>::max() : numOutOfOrderAtEnd;
  return numOutOfOrder;
}

/**
 *
 * @brief Perform the galloping join algorithm on a `smaller` and a `larger`
 * input. For each pair of matching iterators, the given `action` is called.
 * @param smaller The left input to the join. Must not contain UNDEF values,
 * otherwise the result is wrong. Should be much smaller than `larger`,
 * otherwise the zipper/merge join algorithm should be used for efficiency
 * reasons.
 * @param larger The right input to the join. Must not contain UNDEF values,
 * otherwise the result is wrong.
 * @param lessThan The predicate that is used to identify equal entry pairs in
 * `smaller` and `larger`. Both inputs must be sorted by this predicate.
 * @param action For each pair of equal entries (entryFromSmaller,
 * entryFromLarger), this function is called with the iterators to the matching
 * entries as arguments. These calls will be in ascending order wrt `lessThan`,
 * meaning that the result will be sorted.
 * @param elementFromSmallerNotFoundAction Is called for each element in
 * `smaller` that has no matching counterpart in `larger`. Can be used to
 * implement very efficient OPTIONAL or MINUS if neither of the inputs contains
 * UNDEF values, and if the left operand is much smaller.
 * @param checkCancellation Is called many times during processing to allow
 * cancelling this join operation at arbitrary times. It is supposed to throw
 * a proper exception. Typically implementations will just
 * CancellationHandle::throwIfCancelled().
 */
CPP_template(typename RangeSmaller, typename RangeLarger, typename LessThan,
             typename Action, typename ElementFromSmallerNotFoundAction = Noop,
             typename CheckCancellation = Noop)(
    requires ql::ranges::random_access_range<RangeSmaller> &&
    ql::ranges::random_access_range<RangeLarger>)
void gallopingJoin(
    const RangeSmaller& smaller, const RangeLarger& larger,
    LessThan const& lessThan, Action const& action,
    ElementFromSmallerNotFoundAction elementFromSmallerNotFoundAction = {},
    CheckCancellation checkCancellation = {}) {
  auto itSmall = std::begin(smaller);
  auto endSmall = std::end(smaller);
  auto itLarge = std::begin(larger);
  auto endLarge = std::end(larger);
  auto eq = ad_utility::makeEqualityFromLessThan(lessThan);

  // Perform an exponential search for the element `*itS` in the range `[itL,
  // endLarge]`. Return a pair `(lower, upper)` of iterators, where the first
  // element that is `>=*itS` is in `[lower, upper)`. The only exception to this
  // is when the whole range (itL, endLarge) is smaller than `*itS`. In this
  // case the second iterator will be `endLarge`. This is defined in a way, s.t.
  // a subsequent `std::lower_bound(lower, upper)` will either find the element
  // or will return `upper` and `upper == endLarge`.
  auto exponentialSearch = [&checkCancellation, &lessThan, &endLarge](
                               auto itL, auto itS) {
    checkCancellation();
    size_t step = 1;
    auto lower = itL;
    while (lessThan(*itL, *itS)) {
      lower = itL;
      itL += step;
      step *= 2;
      if (itL >= endLarge) {
        return std::pair{lower, endLarge};
      }
    }
    // It might be, that `itL` points to the first element that is >= *itS. We
    // thus have to add one to the second element, s.t. the second element is a
    // guaranteed upper bound.
    return std::pair{lower, itL + 1};
  };
  while (itSmall < endSmall && itLarge < endLarge) {
    checkCancellation();
    const auto& elLarge = *itLarge;
    // Linear search in the smaller input.
    while (lessThan(*itSmall, elLarge)) {
      if constexpr (!ad_utility::isSimilar<ElementFromSmallerNotFoundAction,
                                           Noop>) {
        elementFromSmallerNotFoundAction(itSmall);
      }
      ++itSmall;
      if (itSmall >= endSmall) {
        return;
      }
    }
    // Exponential search followed by binary search on the larger input.
    auto [lower, upper] = exponentialSearch(itLarge, itSmall);
    const auto& needle = *itSmall;
    itLarge =
        std::lower_bound(lower, upper, needle,
                         [&lessThan](const auto& a, const auto& b) -> bool {
                           return lessThan(a, b);
                         });
    if (itLarge == endLarge) {
      break;
    }
    checkCancellation();

    // Find the ranges where both inputs are equal and add them to the result.
    auto endSameSmall = std::find_if_not(
        itSmall, endSmall, [&](const auto& row) { return eq(row, *itLarge); });
    auto endSameLarge = std::find_if_not(
        itLarge, endLarge, [&](const auto& row) { return eq(row, *itSmall); });

    for (; itSmall != endSameSmall; ++itSmall) {
      checkCancellation();
      for (auto innerItLarge = itLarge; innerItLarge != endSameLarge;
           ++innerItLarge) {
        action(itSmall, innerItLarge);
      }
    }
    itSmall = endSameSmall;
    itLarge = endSameLarge;
  }
  if constexpr (!ad_utility::isSimilar<ElementFromSmallerNotFoundAction,
                                       Noop>) {
    while (itSmall != endSmall) {
      elementFromSmallerNotFoundAction(itSmall);
      ++itSmall;
    }
  }
}

// Struct that compares two row-like types lexicographically, but only the first
// `numColumns - 1` entries of the column. This is used by the
// `specialOptionalJoin`, where the last join column has special semantics, as
// it might contain undef values.
template <typename ComparisonImpl>
struct CompareAllButLastImpl {
  size_t numColumns_;
  [[no_unique_address]] ComparisonImpl comparisonImpl_{};
  explicit CompareAllButLastImpl(size_t numColumns) : numColumns_(numColumns) {}

  template <typename A, typename B>
  bool operator()(const A& a, const B& b) const {
    auto dropLast = [&](const auto& row) {
      return row | ql::views::take(numColumns_ - 1);
    };
    return comparisonImpl_(dropLast(a), dropLast(b));
  }
};

using CompareAllButLast = CompareAllButLastImpl<ad_utility::LexicographicLess>;
using CompareEqButLast = CompareAllButLastImpl<decltype(ql::ranges::equal)>;

/**
 * @brief Perform an OPTIONAL join for the following special case: The `right`
 * input contains no UNDEF values in any of its join columns, the `left`
 * range contains UNDEF values only in its least significant join column. The
 * meaning of the other parameters and the preconditions on the input are the
 * same as for the more general `zipperJoinWithUndef` algorithm above. Note:
 * This algorithms can also be used to implement a MINUS operation for inputs
 * with the same preconditions by specifying an appropriate
 * `elFromFirstNotFoundAction`.
 * @param numJoinColumnsArg the number of join columns in the input.
 * Deliberately `auto`, so it is possible to pass in `std::integral_constant`,
 * to make this number known at compile time.
 * @param left The left input of the optional join. Must not contain UNDEF
 * values in the join columns.
 * @param right The right input of the optional join. Must only contain UNDEF
 * values in the least significant join column
 * @param compatibleRowAction Same as in `zipperJoinWithUndef`
 * @param elFromFirstNotFoundAction Same as in `zipperJoinWithUndef`
 */
CPP_template(typename LeftTableLike, typename RightTableLike,
             typename CompatibleActionT, typename NotFoundActionT,
             typename CancellationFuncT, typename NumColsT)(
    requires BinaryIteratorFunction<CompatibleActionT, LeftTableLike,
                                    RightTableLike> &&
    UnaryIteratorFunction<NotFoundActionT, LeftTableLike> &&
    ql::concepts::invocable<CancellationFuncT>)
void specialOptionalJoin(NumColsT numJoinColumnsArg, const LeftTableLike& left,
                         const RightTableLike& right,
                         const CompatibleActionT& compatibleRowAction,
                         const NotFoundActionT& elFromFirstNotFoundAction,
                         const CancellationFuncT& checkCancellation) {
  auto it1 = std::begin(left);
  auto end1 = std::end(left);
  auto it2 = std::begin(right);
  auto end2 = std::end(right);

  if (std::empty(left)) {
    return;
  }

  auto numJoinCols = static_cast<size_t>(numJoinColumnsArg);
  // A predicate that compares two rows lexicographically but ignores the last
  // column.
  auto compareAllButLast = CompareAllButLast{numJoinCols};

  // Similar to the previous lambda, but checks for equality.
  auto compareEqButLast = CompareEqButLast{numJoinCols};

  // The last columns from the left and right input. Those will be dealt with
  // separately.
  // TODO<joka921> This is a little inefficient, should be a getColumn on a
  // column based interface, but that requires refactoring of all the
  // types passed in here (in particular, we are using
  // `ql::ranges::subrange<IdTable>` etc.
  auto getLastJoinColum = [numJoinCols](const auto& row) {
    AD_EXPENSIVE_CHECK(numJoinCols > 0 && numJoinCols <= row.size());
    return row[numJoinCols - 1];
  };
  auto lastColumnLeft = left | ql::views::transform(getLastJoinColum);
  auto lastColumnRight = right | ql::views::transform(getLastJoinColum);

  while (it1 < end1 && it2 < end2) {
    checkCancellation();
    // Skip over rows in `right` where the first columns don't match.
    it2 = std::find_if_not(it2, end2, [&](const auto& row) {
      return compareAllButLast(row, *it1);
    });
    if (it2 == end2) {
      break;
    }

    // Skip over rows in `left` where the first columns don't match, but call
    // the `notFoundAction` on them.
    auto next1 = std::find_if_not(it1, end1, [&](const auto& row) {
      return compareAllButLast(row, *it2);
    });

    for (auto it = it1; it != next1; ++it) {
      elFromFirstNotFoundAction(it);
    }
    it1 = next1;
    if (it1 == end1) {
      break;
    }

    checkCancellation();

    // Find the rows where the left and the right input match on the first
    // columns.
    auto endSame1 = std::find_if_not(it1, end1, [&](const auto& row) {
      return compareEqButLast(row, *it2);
    });
    auto endSame2 = std::find_if_not(it2, end2, [&](const auto& row) {
      return compareEqButLast(*it1, row);
    });
    if (endSame1 == it1) {
      continue;
    }

    checkCancellation();

    // For the rows where the first columns match we will perform a one-column
    // join on the last column. This can be done efficiently, because the UNDEF
    // values are at the beginning of these sub-ranges.

    // Set up the corresponding sub-ranges of the last columns.
    auto beg = it1 - left.begin();
    auto end = endSame1 - left.begin();
    ql::ranges::subrange leftSub{lastColumnLeft.begin() + beg,
                                 lastColumnLeft.begin() + end};
    beg = it2 - right.begin();
    end = endSame2 - right.begin();
    ql::ranges::subrange rightSub{lastColumnRight.begin() + beg,
                                  lastColumnRight.begin() + end};

    // Set up the generator for the UNDEF values.
    // TODO<joka921> We could probably also apply this optimization if both
    // inputs contain UNDEF values only in the last column, and possibly
    // also not only for `OPTIONAL` joins.
    auto endOfUndef = ql::ranges::find_if_not(leftSub, Id::isUndefinedL);

    auto findSmallerUndefRangeLeft = [leftSub, endOfUndef](auto&&...) {
      return ad_utility::IteratorRange{leftSub.begin(), endOfUndef};
    };

    // Also set up the actions for compatible rows that now work on single
    // columns.
    auto compAction = [&compatibleRowAction, it1, it2, &leftSub, &rightSub](
                          const auto& itL, const auto& itR) {
      compatibleRowAction((it1 + (itL - leftSub.begin())),
                          (it2 + (itR - rightSub.begin())));
    };
    auto notFoundAction = [&elFromFirstNotFoundAction, &it1,
                           begin = leftSub.begin()](const auto& it) {
      elFromFirstNotFoundAction(it1 + (it - begin));
    };

    // Perform the join on the last column.
    size_t numOutOfOrder = ad_utility::zipperJoinWithUndef(
        leftSub, rightSub, std::less<>{}, compAction, findSmallerUndefRangeLeft,
        noop, notFoundAction, checkCancellation);
    AD_CORRECTNESS_CHECK(numOutOfOrder == 0);
    it1 = endSame1;
    it2 = endSame2;
  }
  for (auto it = it1; it != end1; ++it) {
    elFromFirstNotFoundAction(it);
  }

  checkCancellation();
}

namespace detail {
using Range = std::pair<size_t, size_t>;

// Store a contiguous random-access range (e.g. `std::vector`or `ql::span`,
// together with a pair of indices `[beginIndex, endIndex)` that denote a
// contiguous subrange of the range. Note that this approach is more robust
// than storing iterators or subranges directly instead of indices, because many
// containers have their iterators invalidated when they are being moved (e.g.
// `std::string` or `IdTable`).
template <typename Block>
class BlockAndSubrange {
 private:
  std::shared_ptr<Block> block_;
  Range subrange_;

 public:
  // The reference type of the underlying container.
  using reference =
      typename std::iterator_traits<typename Block::iterator>::reference;
  using const_reference =
      typename std::iterator_traits<typename Block::const_iterator>::reference;

  // Construct from a container object, where the initial subrange will
  // represent the whole container.
  explicit BlockAndSubrange(Block block)
      : block_{std::make_shared<Block>(std::move(block))},
        subrange_{0, block_->size()} {}

  // Return a reference to the last element of the currently specified subrange.
  const_reference back() const {
    AD_CORRECTNESS_CHECK(!empty() && subrange_.second <= block_->size());
    return std::as_const(*block_)[subrange_.second - 1];
  }

  bool empty() const { return subrange_.second == subrange_.first; }

  // Return the currently specified subrange as a `ql::ranges::subrange`
  // object.
  auto subrange() {
    return ql::ranges::subrange{fullBlock().begin() + subrange_.first,
                                fullBlock().begin() + subrange_.second};
  }

  // The const overload of the `subrange` method (see above).
  auto subrange() const {
    return ql::ranges::subrange{fullBlock().begin() + subrange_.first,
                                fullBlock().begin() + subrange_.second};
  }

  // Get a view that iterates over all the indices that belong to the subrange.
  auto getIndexRange() const {
    return ql::views::iota(subrange_.first, subrange_.second);
  }

  Range getIndices() const { return subrange_; }

  const auto& fullBlock() const { return *block_; }
  auto& fullBlock() { return *block_; }

  // Specify the subrange by using two iterators `begin` and `end`. The
  // iterators must be valid iterators that point into the container, this is
  // checked by an assertion. The only legal way to obtain such iterators is to
  // call `subrange()` and then to extract valid iterators from the returned
  // subrange.
  template <typename It>
  void setSubrange(It begin, It end) {
    // We need this function to work with `iterator` as well as
    // `const_iterator`, so we template the actual implementation.
    auto impl = [&begin, &end, this](auto blockBegin, auto blockEnd) {
      auto checkIt = [&blockBegin, &blockEnd](const auto& it) {
        AD_CONTRACT_CHECK(blockBegin <= it && it <= blockEnd);
      };
      checkIt(begin);
      checkIt(end);
      AD_CONTRACT_CHECK(begin <= end);
      subrange_.first = begin - blockBegin;
      subrange_.second = end - blockBegin;
    };
    auto& block = fullBlock();
    if constexpr (CPP_requires_ref(joinAlgorithms::detail::HasMinus,
                                   decltype(begin), decltype(block.begin()))) {
      impl(block.begin(), block.end());
    } else {
      impl(std::as_const(block).begin(), std::as_const(block).end());
    }
  }

  // Overload of `setSubrange` for an actual subrange object.
  template <typename Subrange>
  void setSubrange(const Subrange& subrange) {
    setSubrange(ql::ranges::begin(subrange), ql::ranges::end(subrange));
  }
};

// A helper struct for the zipper join on blocks algorithm (see below). It
// combines the current iterator, the end iterator, the relevant projection to
// obtain the input to the comparison, and a buffer for blocks that are
// currently required by the join algorithm for one side of the join.
// It also stores a typedef `ProjectedEl` which is used to store a projection
// result. This must have value semantics, as it is stored permanently.
// The default is `decay_t<decltype(projection(*it_))>`;
template <typename Iterator, typename End, typename Projection,
          typename ProjectedElT = std::monostate>
struct JoinSide {
  using CurrentBlocks =
      std::vector<detail::BlockAndSubrange<ql::iter_value_t<Iterator>>>;
  Iterator it_;
  [[no_unique_address]] const End end_;
  const Projection& projection_;
  // Dummy, only required for a better interface of `makeJoinSide` below.
  [[no_unique_address]] ql::type_identity<ProjectedElT> projectedElT_{};
  CurrentBlocks currentBlocks_{};
  CurrentBlocks undefBlocks_{};

  // Type aliases for a single element from a block from the left/right input.
  using value_type = ql::ranges::range_value_t<ql::iter_value_t<Iterator>>;
  // Type alias for the result of the projection.
  using ProjectedEl = std::conditional_t<
      std::is_same_v<ProjectedElT, std::monostate>,
      std::decay_t<std::invoke_result_t<const Projection&, value_type>>,
      ProjectedElT>;
};

// Deduction guides required by the `makeJoinSide` function, with and without
// explicitly specified `ProjectedEl`.
template <typename It, typename End, typename Projection>
JoinSide(It, End, const Projection&) -> JoinSide<It, End, Projection>;

template <typename It, typename End, typename Projection, typename ProjectedElT>
JoinSide(It, End, const Projection&, ql::type_identity<ProjectedElT>)
    -> JoinSide<It, End, Projection, ProjectedElT>;

// Create a `JoinSide` object from a range of `blocks` and a `projection`. Note
// that the `blocks` are stored as a reference, so the caller is responsible for
// keeping them valid until the join is completed.
template <typename Blocks, typename Projection>
auto makeJoinSide(Blocks& blocks, const Projection& projection) {
  return JoinSide{ql::ranges::begin(blocks), ql::ranges::end(blocks),
                  projection};
}

// Overload for `makeJoinSide` that also specified the `ProjectedEl` type
// explicitly.
template <typename Blocks, typename Projection, typename ProjectedEl>
auto makeJoinSide(Blocks& blocks, const Projection& projection,
                  ql::type_identity<ProjectedEl> tg) {
  return JoinSide{ql::ranges::begin(blocks), ql::ranges::end(blocks),
                  projection, tg};
}

// A concept to identify instantiations of the `JoinSide` template.
template <typename T>
CPP_concept IsJoinSide = ad_utility::isInstantiation<T, JoinSide>;

struct AlwaysFalse {
  template <typename T>
  bool operator()(const T&) const {
    return false;
  }
};

// A helper struct that is used to move the `addRow` and `addRows` function of
// the `AddCombinedRowToTable` (which requires integers as arguments) to a
// class with a similar interface that takes `iterators` as expected by the
// `zipperJoinWithUndef` function that is called for each block.
// It simply takes two callables, the first one will be the `operator()` and
// the second one the `addRow` function.
template <typename F1, typename F2>
struct RowIndexAdder {
  F1 f1;
  F2 f2;
  template <typename... Args>
  void operator()(Args&&... args) const {
    return f1(AD_FWD(args)...);
  }
  template <typename... Args>
  void addRows(Args&&... args) const {
    return f2(AD_FWD(args)...);
  }
};
template <typename F1, typename F2>
RowIndexAdder(F1, F2) -> RowIndexAdder<std::decay_t<F1>, std::decay_t<F2>>;

// How many blocks we want to read at once when fetching new ones.
static constexpr size_t FETCH_BLOCKS = 3;

// The class that actually performs the zipper join for blocks without UNDEF.
// See the public `zipperJoinForBlocksWithoutUndef` function below for details.
// The general approach of the algorithm is described in the following. Several
// details of the actual implementation are slightly different, but the
// description still helps to understand the algorithm as well as the used
// terminology.
//
// First one block from each of the inputs is read into a buffer. We then know,
// that we can completely join all elements in these buffers that are less than
// the minimum of the last element in the left buffered block and the right
// buffered block. Consider for example the following two blocks:
// left: [0-3]  right : [1-3]
// We can then safely join all elements that are less than `3` because all
// elements in both inputs which we haven't seen so far are guaranteed to be `>=
// 3`. We call this last element (3 in the example) the `currentEl` in the
// following as well as in the code.
//
// We then remove all processed elements from the buffered blocks, s.t. only the
// entries `>= currentEl` remain in the buffer. (Greater than might happen if
// the last element from the left and right block are not the same). So we are
// left with the following in the buffers: left: [3-3] right: [3-3]

// We then fill our buffer with blocks from left and right until we have either
// reached the end of the input or found an element `> currentEl`. We then know
// that we have all the elements `== currentEl` in the buffers, e.g.
// left: [3-3] [3-3] [3-7]
// right: [3-3] [3-3] [3-3] [3-5]
// We can then add the Cartesian product of all the elements `== currentEl` to
// the result and safely remove these elements from our buffer, leaving us with
// left: [4-7]  right: [4-5]
// Note that the lower bound for the blocks in the example is not necessarily 4
// but anything greater than 3. We also apply the following optimization: It is
// only required to have all the blocks with the `currentEl` in one of the
// buffers (either left or right) at the same time. We can then process the
// blocks from the other side in a streaming fashion. For example, if there are
// 5 blocks that contain the `currentEl` on the left side, but 5 million such
// blocks on the right side, it suffices to have the 5 blocks from the left side
// plus 1 block from the right side in the buffers at the same time.
//
// TODO<joka921> When an element appears in very many blocks on both sides we
// currently have a very high memory consumption. To fix this, one would need to
// have the possibility to revisit blocks that were seen earlier.
//
// After adding the Cartesian product we start a new round with a new
// `currentEl` (5 in this example). New blocks are added to one of the buffers
// if they become empty at one point in the algorithm.
//
// Note: This class is implemented as a generic, CRTP-style framework with two
// customization points: The actual join algorithm on materialized (sub-)blocks.
// (called `joinSubranges`), and the algorithm used to perform the Cartesian
// product of matching elements across block boundaries (called
// `cartesianProductImpl`). This framework allows us to also implement certain
// cases of `OptionalJoin` that contain UNDEF values (see below).
CPP_template(typename Derived, typename LeftSide, typename RightSide,
             typename LessThan, typename CompatibleRowAction,
             typename IsUndef = AlwaysFalse)(
    requires IsJoinSide<LeftSide> && IsJoinSide<RightSide> &&
    InvocableWithExactReturnType<IsUndef, bool, typename LeftSide::ProjectedEl>)
struct BlockZipperJoinImplCRTP {
  // The left and right inputs of the join
  LeftSide leftSide_;
  RightSide rightSide_;
  // The used comparison.
  LessThan lessThan_;
  // The callback that is called for each pair of matching rows.
  CompatibleRowAction& compatibleRowAction_;
  [[no_unique_address]] IsUndef isUndefined_{};

  // Constructor.
  BlockZipperJoinImplCRTP(LeftSide leftSide, RightSide rightSide,
                          const LessThan& lessThan,
                          CompatibleRowAction& compatibleRowAction,
                          IsUndef isUndefined = {})
      : leftSide_{std::move(leftSide)},
        rightSide_{std::move(rightSide)},
        lessThan_{lessThan},
        compatibleRowAction_{compatibleRowAction},
        isUndefined_{std::move(isUndefined)} {}

  using LeftBlocks = typename LeftSide::CurrentBlocks;
  using RightBlocks = typename RightSide::CurrentBlocks;

// We can't define aliases for these concepts, so we use macros instead. The
// `Side` and `Blocks` macros expand to a type constraint on a template
// parameter in C++20 and to a plain `typename` under the C++17 backports, so
// they can be used as `template <Side S> ... f(S& side)`. The `SideC` and
// `BlocksC` macros are the constrained-`auto` counterparts for use as (lambda)
// parameter types, e.g. `[](const SideC& side) {...}`.
#if defined(Side) || defined(Blocks) || defined(SideC) || defined(BlocksC)
#error Side, Blocks, SideC or BlocksC are already defined
#endif
#define Side QL_CONCEPT_OR_TYPENAME(SameAsAny<LeftSide, RightSide>)
#define Blocks QL_CONCEPT_OR_TYPENAME(SameAsAny<LeftBlocks, RightBlocks>)
#define SideC QL_CONCEPT_OR_NOTHING(SameAsAny<LeftSide, RightSide>) auto
#define BlocksC QL_CONCEPT_OR_NOTHING(SameAsAny<LeftBlocks, RightBlocks>) auto

  // Type alias for the result of the projection. Elements from the left and
  // right input must be projected to the same type.
  using ProjectedEl = typename LeftSide::ProjectedEl;
  static_assert(
      ql::concepts::same_as<ProjectedEl, typename RightSide::ProjectedEl>);
  static constexpr bool potentiallyHasUndef =
      !std::is_same_v<IsUndef, AlwaysFalse>;

  // Create an equality comparison from the `lessThan` predicate.
  template <typename T1, typename T2>
  bool eq(const T1& el1, const T2& el2) {
    return ad_utility::makeEqualityFromLessThan(lessThan_)(el1, el2);
  }

  // Recompute the `currentEl`. It is the minimum of the last element in the
  // first block of either of the join sides.
  ProjectedEl getCurrentEl() {
    auto getFirst = [](const SideC& side) -> ProjectedEl {
      return side.projection_(side.currentBlocks_.front().back());
    };
    return std::min(getFirst(leftSide_), getFirst(rightSide_), lessThan_);
  }

  // Fill `side.currentBlocks_` with blocks from the range `[side.it_,
  // side.end_)` and advance `side.it_` for each read buffer until all elements
  // <= `currentEl` are added or until three blocks have been added to the
  // targetBuffer. Calling this function requires that all blocks that contain
  // elements `< currentEl` have already been consumed. Returns `true` if all
  // blocks that contain elements <= `currentEl` have been added, and `false` if
  // the function returned because `FETCH_BLOCKS` blocks were added without
  // fulfilling the condition.
  template <Side S>
  bool fillEqualToCurrentEl(S& side, const ProjectedEl& currentEl) {
    auto& it = side.it_;
    auto& end = side.end_;
    for (size_t numBlocksRead = 0; it != end && numBlocksRead < FETCH_BLOCKS;
         ++it, ++numBlocksRead) {
      if (ql::ranges::empty(*it)) {
        // We haven't read a block, so we have to adapt the counter.
        // NOTE: If `numBlocksRead == 0`, the underflow is no problem because
        // the next operation is `++`.
        --numBlocksRead;
        continue;
      }
      if (!eq((*it)[0], currentEl)) {
        AD_CORRECTNESS_CHECK(lessThan_(currentEl, (*it)[0]));
        return true;
      }
      AD_EXPENSIVE_CHECK(ql::ranges::is_sorted(*it, lessThan_));
      side.currentBlocks_.emplace_back(std::move(*it));
    }
    return it == end;
  }

  // Fill the buffers in `leftSide_` and rightSide_` until they both contain at
  // least one block and at least one of them contains all the blocks with
  // elements `<= currentEl`. The returned `BlockStatus` reports which of the
  // sides contain all the relevant blocks. Only filling one side is used for
  // the optimization for the Cartesian product described in the documentation.
  enum struct BlockStatus { leftMissing, rightMissing, allFilled };
  BlockStatus fillEqualToCurrentElBothSides(const ProjectedEl& currentEl) {
    bool allBlocksFromLeft = false;
    bool allBlocksFromRight = false;
    while (!(allBlocksFromLeft || allBlocksFromRight)) {
      allBlocksFromLeft = fillEqualToCurrentEl(leftSide_, currentEl);
      allBlocksFromRight = fillEqualToCurrentEl(rightSide_, currentEl);
    }
    if (!allBlocksFromRight) {
      return BlockStatus::rightMissing;
    } else if (!allBlocksFromLeft) {
      return BlockStatus::leftMissing;
    } else {
      return BlockStatus::allFilled;
    }
  }

  // Remove all elements from `blocks` (either `leftSide_.currentBlocks_` or
  // `rightSide_.currentBlocks`) s.t. only elements `> lastProcessedElement`
  // remain. This effectively removes all blocks completely, except maybe the
  // last one.
  template <Blocks B>
  void removeEqualToCurrentEl(B& blocks,
                              const ProjectedEl& lastProcessedElement) {
    // Erase all but the last block.
    AD_CORRECTNESS_CHECK(!blocks.empty());
    if (blocks.size() > 1 && !blocks.front().empty()) {
      AD_CORRECTNESS_CHECK(
          !lessThan_(lastProcessedElement, blocks.front().back()));
    }
    blocks.erase(blocks.begin(), blocks.end() - 1);

    // Delete the part from the last block that is `<= lastProcessedElement`.
    decltype(auto) remainingBlock = blocks.at(0).subrange();
    auto beginningOfUnjoined = ql::ranges::upper_bound(
        remainingBlock, lastProcessedElement, lessThan_);
    blocks.at(0).setSubrange(beginningOfUnjoined, remainingBlock.end());
    if (blocks.at(0).empty()) {
      blocks.clear();
    }
  }

  // For one of the inputs (`leftSide_.currentBlocks_` or
  // `rightSide_.currentBlocks_`) obtain a tuple of the following elements:
  // * A reference to the first full block
  // * The currently active subrange of that block
  // * An iterator pointing to the first element ` >= currentEl` in the block.
  template <Blocks B>
  auto getFirstBlock(const B& currentBlocks, const ProjectedEl& currentEl) {
    AD_CORRECTNESS_CHECK(!currentBlocks.empty());
    const auto& first = currentBlocks.at(0);
    // TODO<joka921> ql::ranges::lower_bound doesn't work here.
    auto it = std::lower_bound(first.subrange().begin(), first.subrange().end(),
                               currentEl, lessThan_);
    // Note: `std::make_tuple` will convert the `reference_wrapper` returned by
    // `std::ref` into a plain reference as the tuple element.
    return std::make_tuple(std::ref(first.fullBlock()), first.subrange(), it);
  }

  // Check if a side contains undefined values.
  template <Side S>
  static bool hasUndef(const S& side) {
    if constexpr (potentiallyHasUndef) {
      return !side.undefBlocks_.empty();
    }
    return false;
  }

  // Combine all elements from all blocks on the left with all elements from all
  // blocks on the right and add them to the result.
  void addCartesianProduct(const LeftBlocks& blocksLeft,
                           const RightBlocks& blocksRight) {
    static_cast<Derived*>(this)->addCartesianProductImpl(blocksLeft,
                                                         blocksRight);
  }

  // Report that the left rows from all previous calls to `addCartesianProduct`
  // get no more partners, because all their partners have been passed already.
  // The derived class may then finalize these rows, see
  // `BlockZipperJoinImplForSpecialOptionalJoin::finishPreviousLeftRowsImpl`.
  void finishPreviousLeftRows() {
    static_cast<Derived*>(this)->finishPreviousLeftRowsImpl();
  }

  // Handle non-matching rows from the left side for an optional join or a minus
  // join.
  template <bool DoOptionalJoinOrMinus>
  void addNonMatchingRowsFromLeftForOptionalJoin(
      const LeftBlocks& blocksLeft, const RightBlocks& blocksRight) {
    if constexpr (DoOptionalJoinOrMinus) {
      if (!hasUndef(rightSide_) &&
          ql::ranges::all_of(
              blocksRight | ql::views::transform(
                                [](const auto& inp) { return inp.subrange(); }),
              ql::ranges::empty)) {
        for (const auto& lBlock : blocksLeft) {
          compatibleRowAction_.setOnlyLeftInputForOptionalJoin(
              lBlock.fullBlock());
          compatibleRowAction_.addOptionalRows(lBlock.getIndexRange());
        }
      }
    }
  }

  // Call `compatibleRowAction` for all pairs of elements in the Cartesian
  // product of the blocks in `blocksLeft` and `blocksRight`.
  template <bool DoOptionalJoinOrMinus>
  void addAll(const LeftBlocks& blocksLeft, const RightBlocks& blocksRight) {
    addNonMatchingRowsFromLeftForOptionalJoin<DoOptionalJoinOrMinus>(
        blocksLeft, blocksRight);
    addCartesianProduct(blocksLeft, blocksRight);
    compatibleRowAction_.flush();
  }

  // Return a vector of subranges of all elements in `blocks` that are equal to
  // `currentEl`. Effectively, these subranges cover all the blocks completely
  // except maybe the last one, which might contain elements `> currentEl` at
  // the end.
  template <Blocks B>
  auto getEqualToCurrentEl(const B& blocks, const ProjectedEl& currentEl) {
    auto result = blocks;
    if (result.empty()) {
      return result;
    }
    auto& last = result.back();
    // TODO<joka921> `ql::ranges::equal_range` doesn't work here for some
    // reason.
    auto [begin, end] = std::equal_range(
        last.subrange().begin(), last.subrange().end(), currentEl, lessThan_);
    last.setSubrange(begin, end);
    return result;
  }

  // Main implementation for `findUndefValues`.
  template <bool left, typename T, typename B1, typename B2,
            typename UndefBlocks>
  auto findUndefValuesHelper(const B1& fullBlockLeft, const B2& fullBlockRight,
                             T& begL, T& begR, const UndefBlocks& undefBlocks) {
    auto perBlockCallback =
        ad_utility::makeAssignableLambda([&, this](const auto& undefBlock) {
          // Select proper input table from the stored undef blocks
          if constexpr (left) {
            begL = undefBlock.fullBlock().begin();
            compatibleRowAction_.setInput(undefBlock.fullBlock(),
                                          fullBlockRight);
          } else {
            begR = undefBlock.fullBlock().begin();
            compatibleRowAction_.setInput(fullBlockLeft,
                                          undefBlock.fullBlock());
          }
          const auto& subr = undefBlock.subrange();
          // Yield all iterators to the elements within the stored undef blocks.
          return ad_utility::IteratorRange(subr.begin(), subr.end());
        });

    auto endCallback = [&, this]() {
      // Reset back to original input.
      begL = fullBlockLeft.begin();
      begR = fullBlockRight.begin();
      compatibleRowAction_.setInput(fullBlockLeft, fullBlockRight);
    };

    return ad_utility::CallbackOnEndView{
        ql::views::join(ad_utility::CachingTransformInputRange(
            undefBlocks, std::move(perBlockCallback))),
        std::move(endCallback)};
  }

  // Create a generator that yields iterators to all undefined values that
  // have been found so far. Note that because of limitations of the
  // `zipperJoinWithUndef` interface we need to set `begL` and `begR` to the
  // beginning of the full blocks of the left and right side respectively so
  // that they can be used within `zipperJoinWithUndef` to compute the
  // distance from the yielded iterator to the beginning of the block.
  template <bool left, typename T, typename B1, typename B2>
  auto findUndefValues(const B1& fullBlockLeft, const B2& fullBlockRight,
                       T& begL, T& begR) {
    return [this, &fullBlockLeft, &fullBlockRight, &begL, &begR](
               const auto&, auto, auto, bool) {
      auto currentSide = [this]() {
        if constexpr (left) {
          return std::cref(leftSide_);
        } else {
          return std::cref(rightSide_);
        }
      }();
      return findUndefValuesHelper<left, T>(fullBlockLeft, fullBlockRight, begL,
                                            begR,
                                            currentSide.get().undefBlocks_);
    };
  }

  // Join the first block in `currentBlocksLeft` with the first block in
  // `currentBlocksRight`, but ignore all elements that are `>= currentEl`
  // The fully joined parts of the block are then removed from
  // `currentBlocksLeft/Right`, as they are not needed anymore.
  template <bool DoOptionalJoinOrMinus>
  void joinAndRemoveLessThanCurrentEl(LeftBlocks& currentBlocksLeft,
                                      RightBlocks& currentBlocksRight,
                                      const ProjectedEl& currentEl) {
    // Get the first blocks.
    auto&& [fullBlockLeft, subrangeLeft, currentElItL] =
        getFirstBlock(currentBlocksLeft, currentEl);
    auto&& [fullBlockRight, subrangeRight, currentElItR] =
        getFirstBlock(currentBlocksRight, currentEl);

    compatibleRowAction_.setInput(fullBlockLeft, fullBlockRight);
    auto begL = fullBlockLeft.begin();
    auto begR = fullBlockRight.begin();

    auto addRowIndex = [&begL, &begR, this](auto itFromL, auto itFromR) {
      AD_EXPENSIVE_CHECK(itFromL >= begL);
      AD_EXPENSIVE_CHECK(itFromR >= begR);
      compatibleRowAction_.addRow(itFromL - begL, itFromR - begR);
    };
    auto addRowIndices = [&begL, &begR, this](auto itFromL, auto endFromL,
                                              auto itFromR, auto endFromR) {
      AD_EXPENSIVE_CHECK(itFromL >= begL && endFromL >= itFromL);
      AD_EXPENSIVE_CHECK(itFromR >= begR && endFromR >= itFromR);
      auto io = [&](const auto& beg, const auto& it, const auto& end) {
        return ql::views::iota(static_cast<size_t>(it - beg),
                               static_cast<size_t>(end - beg));
      };
      compatibleRowAction_.addRows(io(begL, itFromL, endFromL),
                                   io(begR, itFromR, endFromR));
    };

    auto addNotFoundRowIndex = [&]() {
      if constexpr (DoOptionalJoinOrMinus) {
        return [this, begL = fullBlockLeft.begin()](auto itFromL) {
          AD_CORRECTNESS_CHECK(!hasUndef(rightSide_));
          compatibleRowAction_.addOptionalRow(itFromL - begL);
        };

      } else {
        return ad_utility::noop;
      }
    }();
    // All undefined values should already be processed at this point.
    AD_CORRECTNESS_CHECK(!isUndefined_(subrangeLeft.front()));
    AD_CORRECTNESS_CHECK(!isUndefined_(subrangeRight.front()));

    // Lambda that binds the common arguments for the various calls below
    // (the inputs and the `rowAdder` are always the same, it is just the
    // UNDEF configuration that is different.
    auto doJoin = [&](auto&&... args) {
      return static_cast<Derived*>(this)->joinSubranges(
          ql::ranges::subrange{subrangeLeft.begin(), currentElItL},
          ql::ranges::subrange{subrangeRight.begin(), currentElItR},
          RowIndexAdder{addRowIndex, addRowIndices}, AD_FWD(args)...);
    };
    // If we have undefined values stored, we need to provide a generator that
    // yields iterators to the individual undefined values.
    if constexpr (potentiallyHasUndef) {
      // Check at runtime if we actually have UNDEF blocks. If not, we should
      // use the simpler code path (with std::true_type for coverage).
      if (!hasUndef(leftSide_) && !hasUndef(rightSide_)) {
        // No UNDEFs found at runtime, use the simpler code path.
        doJoin(noop, noop, addNotFoundRowIndex, noop, std::true_type{});
      } else {
        // We pass `std::false_type`, to disable coverage checks for the
        // undefined values that are stored in `side.undefBlocks_`, which we
        // already have processed ourselves and don't lie within the passed
        // subrange, which this function assumes otherwise.
        doJoin(
            findUndefValues<true>(fullBlockLeft, fullBlockRight, begL, begR),
            findUndefValues<false>(fullBlockLeft, fullBlockRight, begL, begR),
            addNotFoundRowIndex, noop, std::false_type{});
      }
    } else {
      doJoin(noop, noop, addNotFoundRowIndex, noop, std::true_type{});
    }
    compatibleRowAction_.flush();

    // Remove the joined elements.
    currentBlocksLeft.at(0).setSubrange(currentElItL, subrangeLeft.end());
    currentBlocksRight.at(0).setSubrange(currentElItR, subrangeRight.end());
  }

  // If the `targetBuffer` is empty, read the next nonempty block from `[it,
  // end)` if there is one.
  template <Side S>
  void fillWithAtLeastOne(S& side) {
    auto& targetBuffer = side.currentBlocks_;
    auto& it = side.it_;
    const auto& end = side.end_;
    while (targetBuffer.empty() && it != end) {
      auto& el = *it;
      if (!el.empty()) {
        AD_EXPENSIVE_CHECK(ql::ranges::is_sorted(el, lessThan_));
        targetBuffer.emplace_back(std::move(el));
      }
      ++it;
    }
  }

  // Fill both buffers (left and right) until they contain at least one block.
  // Then recompute the `currentEl()` and keep on filling the buffers until at
  // least one of them contains all elements `<= currentEl`. The returned
  // `BlockStatus` tells us, which of the blocks contain all elements `<=
  // currentEl`.
  BlockStatus fillBuffer() {
    AD_CORRECTNESS_CHECK(leftSide_.currentBlocks_.size() <= 1);
    AD_CORRECTNESS_CHECK(rightSide_.currentBlocks_.size() <= 1);

    fillWithAtLeastOne(leftSide_);
    fillWithAtLeastOne(rightSide_);

    if (leftSide_.currentBlocks_.empty() || rightSide_.currentBlocks_.empty()) {
      // One of the inputs was exhausted, we are done.
      // If the left side is not empty and this is an optional join, then we
      // will add the remaining elements from the `leftSide_` later in the
      // `fillWithAllFromLeft` function.
      return BlockStatus::allFilled;
    }

    // Add the remaining blocks such that condition 3 from above is fulfilled.
    return fillEqualToCurrentElBothSides(getCurrentEl());
  }

  // Based on `blockStatus` add the Cartesian product of the blocks in
  // `leftBlocks` and/or `rightBlocks` with their respective counterpart in
  // `undefBlocks_`.
  void joinWithUndefBlocks(BlockStatus blockStatus,
                           const LeftBlocks& leftBlocks,
                           const RightBlocks& rightBlocks) {
    if (blockStatus == BlockStatus::allFilled ||
        blockStatus == BlockStatus::leftMissing) {
      addCartesianProduct(leftBlocks, rightSide_.undefBlocks_);
    }
    if (blockStatus == BlockStatus::allFilled ||
        blockStatus == BlockStatus::rightMissing) {
      addCartesianProduct(leftSide_.undefBlocks_, rightBlocks);
    }
  }

  // Combine the above functionality and perform one round of joining.
  // Has to be called alternately with `fillBuffer`.
  template <bool DoOptionalJoinOrMinus, typename ProjectedEl>
  void joinBuffers(BlockStatus& blockStatus) {
    auto& currentBlocksLeft = leftSide_.currentBlocks_;
    auto& currentBlocksRight = rightSide_.currentBlocks_;
    ProjectedEl currentEl = getCurrentEl();
    joinAndRemoveLessThanCurrentEl<DoOptionalJoinOrMinus>(
        currentBlocksLeft, currentBlocksRight, currentEl);

    // At this point the `currentBlocksLeft/Right` only consist of elements `>=
    // currentEl`. We now obtain a view on the elements `== currentEl` which are
    // needed for the next step (the Cartesian product). In the last block,
    // there might be elements `> currentEl` which will be processed later.
    auto equalToCurrentElLeft =
        getEqualToCurrentEl(currentBlocksLeft, currentEl);
    auto equalToCurrentElRight =
        getEqualToCurrentEl(currentBlocksRight, currentEl);

    // Fetch the next blocks of `side` with elements equal to `currentEl` into
    // `target`. Return `false` if there are no more such elements.
    auto getNextBlocks = [this, &currentEl, &blockStatus](BlocksC& target,
                                                          SideC& side) {
      // Explicit this to avoid false positive warning in clang.
      this->removeEqualToCurrentEl(side.currentBlocks_, currentEl);
      bool allBlocksWereFilled = fillEqualToCurrentEl(side, currentEl);
      if (side.currentBlocks_.empty()) {
        AD_CORRECTNESS_CHECK(allBlocksWereFilled);
      }
      target = getEqualToCurrentEl(side.currentBlocks_, currentEl);
      if (allBlocksWereFilled) {
        blockStatus = BlockStatus::allFilled;
      }
      return !ql::ranges::all_of(
          target, [](const auto& block) { return block.empty(); });
    };

    // We are only guaranteed to have all relevant blocks from one side, so we
    // also need to pass through the remaining blocks from the other side.
    //
    // NOTE: The first iteration must always run: if one side has no elements
    // equal to `currentEl`, `addAll` adds the left rows as rows without a
    // match. Later iterations stop as soon as the refetched side has no more
    // such elements, otherwise matched left rows would be added again.
    AD_CORRECTNESS_CHECK(!equalToCurrentElLeft.empty() &&
                         !equalToCurrentElRight.empty());
    bool sideHasMoreElementsEqualToCurrentEl = true;
    while (sideHasMoreElementsEqualToCurrentEl) {
      joinWithUndefBlocks(blockStatus, equalToCurrentElLeft,
                          equalToCurrentElRight);
      addAll<DoOptionalJoinOrMinus>(equalToCurrentElLeft,
                                    equalToCurrentElRight);
      // Unless more blocks from the right are missing, the left rows were just
      // joined with all their partners.
      if (blockStatus != BlockStatus::rightMissing) {
        finishPreviousLeftRows();
      }
      switch (blockStatus) {
        case BlockStatus::allFilled:
          removeEqualToCurrentEl(currentBlocksLeft, currentEl);
          removeEqualToCurrentEl(currentBlocksRight, currentEl);
          return;
        case BlockStatus::rightMissing:
          sideHasMoreElementsEqualToCurrentEl =
              getNextBlocks(equalToCurrentElRight, rightSide_);
          break;
        case BlockStatus::leftMissing:
          sideHasMoreElementsEqualToCurrentEl =
              getNextBlocks(equalToCurrentElLeft, leftSide_);
          break;
        default:      // LCOV_EXCL_LINE
          AD_FAIL();  // LCOV_EXCL_LINE
      }
    }
    // Handle the case where status `leftMissing`/`rightMissing` turned into
    // `allFilled` because the current element does not exist in the next block
    // and therefore the loop ends without clearing equivalent elements on the
    // respective other side.
    AD_CORRECTNESS_CHECK(blockStatus == BlockStatus::allFilled);
    joinWithUndefBlocks(blockStatus, equalToCurrentElLeft,
                        equalToCurrentElRight);
    // Flush the rows that were just added (they refer to the current blocks,
    // which are deleted before the next automatic `flush`).
    compatibleRowAction_.flush();
    finishPreviousLeftRows();
    if (!currentBlocksLeft.empty()) {
      removeEqualToCurrentEl(currentBlocksLeft, currentEl);
    }
    if (!currentBlocksRight.empty()) {
      removeEqualToCurrentEl(currentBlocksRight, currentEl);
    }
  }

  // Needed for the optional join: Call `addOptionalRows` for all remaining
  // elements from the left input after the right input has been completely
  // processed.
  auto fillWithAllFromLeft() {
    auto& currentBlocksLeft = leftSide_.currentBlocks_;
    for (auto& block : currentBlocksLeft) {
      compatibleRowAction_.setOnlyLeftInputForOptionalJoin(block.fullBlock());
      compatibleRowAction_.addOptionalRows(block.getIndexRange());
    }

    auto& it1 = leftSide_.it_;
    const auto& end1 = leftSide_.end_;
    while (it1 != end1) {
      auto& block = *it1;
      compatibleRowAction_.setOnlyLeftInputForOptionalJoin(block);
      compatibleRowAction_.addOptionalRows(
          ad_utility::integerRange(block.size()));
      // We need to manually flush, because the `block` is captured by reference
      // and might not be valid anymore after increasing the iterator.
      compatibleRowAction_.flush();
      ++it1;
    }
    compatibleRowAction_.flush();
  }

  // Add all pairs of the rows `[beginRowIdx, endRowIdx)` of the `block` with
  // all rows of the `undefBlocks` from the other side, such that the result
  // stays sorted. If `blockIsLeft` is true, the `block` is from the left input,
  // otherwise from the right input.
  //
  // NOTE: Each row is paired with all undef blocks before the next row. With a
  // single undef block (the common case), the input is set only once, so all
  // pairs of the `block` are flushed together. With more than one undef block,
  // this needs one `setInput` (and therefore one `flush`) per row and undef
  // block, which the main loop needs for every row anyway (see
  // `findUndefValues`).
  template <bool blockIsLeft, typename Block, Blocks B>
  void addPairsWithUndefBlocks(const Block& block, size_t beginRowIdx,
                               size_t endRowIdx, const B& undefBlocks) {
    // Set the `block` and the `undefBlock` as the inputs of the row adder, each
    // on its side.
    auto setInput = [&](const auto& undefBlock) {
      if constexpr (blockIsLeft) {
        compatibleRowAction_.setInput(block, undefBlock.fullBlock());
      } else {
        compatibleRowAction_.setInput(undefBlock.fullBlock(), block);
      }
    };
    const bool hasSingleUndefBlock = undefBlocks.size() == 1;
    if (hasSingleUndefBlock) {
      setInput(undefBlocks.front());
    }
    for (size_t rowIdx : ql::views::iota(beginRowIdx, endRowIdx)) {
      auto row = ql::views::iota(rowIdx, rowIdx + 1);
      for (const auto& undefBlock : undefBlocks) {
        if (!hasSingleUndefBlock) {
          setInput(undefBlock);
        }
        if constexpr (blockIsLeft) {
          compatibleRowAction_.addRows(row, undefBlock.getIndexRange());
        } else {
          compatibleRowAction_.addRows(undefBlock.getIndexRange(), row);
        }
      }
    }
    // The added rows refer to the `block`, which might be deleted before the
    // next call to `flush`.
    compatibleRowAction_.flush();
  }

  // Add all pairs of the remaining rows from the `side` (its current blocks
  // and all blocks that have not been read yet) with all rows of the
  // `undefBlocks` from the other side, and consume the `side`. If `sideIsLeft`
  // is true, the `side` is the left input, otherwise the right input.
  // Without `undefBlocks`, the `side` is not consumed: for an optional join,
  // the remaining rows from the left are then added by `fillWithAllFromLeft`.
  template <bool sideIsLeft, Side S, Blocks B>
  void consumeRemainingBlocks(S& side, const B& undefBlocks) {
    if (undefBlocks.empty()) {
      return;
    }
    for (const auto& block : side.currentBlocks_) {
      auto [beginRowIdx, endRowIdx] = block.getIndices();
      addPairsWithUndefBlocks<sideIsLeft>(block.fullBlock(), beginRowIdx,
                                          endRowIdx, undefBlocks);
    }
    for (; side.it_ != side.end_; ++side.it_) {
      const auto& block = *side.it_;
      addPairsWithUndefBlocks<sideIsLeft>(block, 0, block.size(), undefBlocks);
    }
  }

  // Add all pairs of the remaining rows from the side that is not yet exhausted
  // with all rows of the undef blocks from the other side.
  void addRemainingUndefPairs() {
    if constexpr (potentiallyHasUndef) {
      // One of the sides is exhausted, so at most one of the following two
      // calls has remaining rows to pair.
      consumeRemainingBlocks<true>(leftSide_, rightSide_.undefBlocks_);
      consumeRemainingBlocks<false>(rightSide_, leftSide_.undefBlocks_);
    }
  }

  // Consume the blocks until the first block is found that does contain a
  // defined value. All blocks up until that point are stored in
  // `side.undefBlocks_` and skipped for subsequent processing. The first block
  // containing defined values is split and the defined part is stored in
  // `side.currentBlocks_`.
  template <Side S>
  void findFirstBlockWithoutUndef(S& side) {
    // The reference of `it` is there on purpose.
    for (auto& it = side.it_; it != side.end_; ++it) {
      auto& el = *it;
      if (ql::ranges::empty(el)) {
        continue;
      }
      if (!isUndefined_(el.front())) {
        return;
      }
      bool endIsUndefined = isUndefined_(el.back());
      side.undefBlocks_.emplace_back(std::move(el));
      if (!endIsUndefined) {
        auto& lastUndefinedBlock = side.undefBlocks_.back();
        side.currentBlocks_.push_back(lastUndefinedBlock);
        // TODO<joka921> ql::ranges::equal_range doesn't work for some reason.
        decltype(auto) subrange = lastUndefinedBlock.subrange();
        auto [begin, end] = std::equal_range(subrange.begin(), subrange.end(),
                                             subrange.front(), lessThan_);
        size_t undefCount = std::distance(begin, end);
        lastUndefinedBlock.setSubrange(begin, end);
        auto& firstDefinedBlock = side.currentBlocks_.back();
        firstDefinedBlock.setSubrange(
            firstDefinedBlock.fullBlock().begin() + undefCount,
            firstDefinedBlock.fullBlock().end());
        // Make sure this block is not accessed with moved-out value.
        ++it;
        return;
      }
    }
  }

  // Call `addOptionalRows` for all undef values on the left side.
  void matchLeftUndefValuesWithNothing() {
    for (const auto& lBlock : leftSide_.undefBlocks_) {
      compatibleRowAction_.setOnlyLeftInputForOptionalJoin(lBlock.fullBlock());
      compatibleRowAction_.addOptionalRows(lBlock.getIndexRange());
      compatibleRowAction_.flush();
    }
  }

  // Find and process all leading undefined values from the blocks.
  void fetchAndProcessUndefinedBlocks([[maybe_unused]] bool doOptionalJoin) {
    if constexpr (potentiallyHasUndef) {
      findFirstBlockWithoutUndef(leftSide_);
      findFirstBlockWithoutUndef(rightSide_);
      addCartesianProduct(leftSide_.undefBlocks_, rightSide_.undefBlocks_);
      // The added rows refer to the undef blocks. If both sides only contain
      // UNDEF values, nothing else is added, and the undef blocks are deleted
      // before the caller calls `flush`.
      compatibleRowAction_.flush();
      // Handle case where the left has undef values in optional join, but the
      // right doesn't contain any values.
      if (doOptionalJoin && rightSide_.undefBlocks_.empty() &&
          rightSide_.currentBlocks_.empty() &&
          rightSide_.it_ == rightSide_.end_) {
        matchLeftUndefValuesWithNothing();
      }
    }
  }

  // Skip undef blocks on the right, and always report undef blocks on the left
  // as non-matching for MINUS. Then clear everything and continue without undef
  // normally.
  void handleUndefForMinus() {
    if constexpr (potentiallyHasUndef) {
      findFirstBlockWithoutUndef(leftSide_);
      findFirstBlockWithoutUndef(rightSide_);
      matchLeftUndefValuesWithNothing();
      leftSide_.undefBlocks_.clear();
      leftSide_.undefBlocks_.shrink_to_fit();
      rightSide_.undefBlocks_.clear();
      rightSide_.undefBlocks_.shrink_to_fit();
    }
  }

  // The actual join routine that combines all the previous functions.
  template <JoinType joinType>
  void runJoin() {
    if constexpr (joinType == JoinType::MINUS) {
      handleUndefForMinus();
    } else {
      fetchAndProcessUndefinedBlocks(joinType == JoinType::OPTIONAL);
    }

    if (potentiallyHasUndef && !hasUndef(leftSide_) && !hasUndef(rightSide_)) {
      // Run the join without UNDEF values if there are none. No need to move
      // since LeftSide and RightSide are references.
      // We need to also rebind the `Derived` class to the changed last template
      // parameter, otherwise we will get errors because the new `CRTP` class we
      // create below doesn't directly inherit from `Derived` anymore.
      BlockZipperJoinImplCRTP<typename Derived::template Rebind<AlwaysFalse>,
                              LeftSide, RightSide, LessThan,
                              CompatibleRowAction, AlwaysFalse>{
          leftSide_, rightSide_, lessThan_, compatibleRowAction_, AlwaysFalse{}}
          .template runJoin<joinType>();
      return;
    }
    static_assert(joinType == JoinType::JOIN ||
                  joinType == JoinType::OPTIONAL ||
                  joinType == JoinType::MINUS);
    constexpr bool isOptionalOrMinus = joinType != JoinType::JOIN;
    while (true) {
      BlockStatus blockStatus = fillBuffer();
      if (leftSide_.currentBlocks_.empty() ||
          rightSide_.currentBlocks_.empty()) {
        addRemainingUndefPairs();
        if constexpr (isOptionalOrMinus) {
          if (!hasUndef(rightSide_)) {
            fillWithAllFromLeft();
          }
        }
        return;
      }
      joinBuffers<isOptionalOrMinus, ProjectedEl>(blockStatus);
    }
  }
  // Don't clutter other compilation units with these aliases.
#undef Side
#undef Blocks
#undef SideC
#undef BlocksC
};

// Concrete implementation of BlockZipperJoinImpl that provides the default
// behavior for `addCartesianProduct` and `joinSubranges`.
CPP_template(typename LeftSide, typename RightSide, typename LessThan,
             typename CompatibleRowAction, typename IsUndef = AlwaysFalse)(
    requires IsJoinSide<LeftSide> && IsJoinSide<RightSide> &&
    InvocableWithExactReturnType<IsUndef, bool, typename LeftSide::ProjectedEl>)
struct BlockZipperJoinImpl
    : BlockZipperJoinImplCRTP<BlockZipperJoinImpl<LeftSide, RightSide, LessThan,
                                                  CompatibleRowAction, IsUndef>,
                              LeftSide, RightSide, LessThan,
                              CompatibleRowAction, IsUndef> {
  using Base = BlockZipperJoinImplCRTP<BlockZipperJoinImpl, LeftSide, RightSide,
                                       LessThan, CompatibleRowAction, IsUndef>;
  using typename Base::LeftBlocks;
  using typename Base::RightBlocks;

  // Helper for rebinding this class to a new value for the `IsUndef` template
  // parameter.
  template <typename NewIsUndef>
  using Rebind = BlockZipperJoinImpl<LeftSide, RightSide, LessThan,
                                     CompatibleRowAction, NewIsUndef>;

  // Inherit constructors from the base class.
  using Base::Base;

  // Implement the `finishPreviousLeftRows` customization point. All rows are
  // already added in `addCartesianProductImpl`, so the only thing to do is to
  // pass the call on to the `compatibleRowAction_` if it has a member function
  // `finishPreviousLeftRows`. Every `AddCombinedRowToIdTable` has one, so this
  // applies to every join that uses it, for example the inner `Join`. Without
  // a row filter, the call only calls `flush`, which has nothing to write,
  // because `joinBuffers` has just flushed, so neither the result nor the cost
  // changes. Other row actions, like the `MinusRowHandler`, are not affected.
  //
  // NOTE: `joinBuffers` calls this before it discards the left blocks of the
  // current element to read the next left block, so a row action may keep a
  // state that refers to the left blocks until this call.
  void finishPreviousLeftRowsImpl() {
    if constexpr (CPP_requires_ref(
                      joinAlgorithms::detail::HasFinishPreviousLeftRows,
                      CompatibleRowAction)) {
      this->compatibleRowAction_.finishPreviousLeftRows();
    }
  }

  // Implement the `addCartesianProduct` customization point with the default
  // behavior.
  void addCartesianProductImpl(const LeftBlocks& blocksLeft,
                               const RightBlocks& blocksRight) {
    for (const auto& [lBlock, rBlock] :
         ::ranges::views::cartesian_product(blocksLeft, blocksRight)) {
      this->compatibleRowAction_.setInput(lBlock.fullBlock(),
                                          rBlock.fullBlock());
      this->compatibleRowAction_.addRows(lBlock.getIndexRange(),
                                         rBlock.getIndexRange());
    }
  }

  // Implement the `joinSubranges` customization point by forwarding to
  // `zipperJoinWithUndef`.
  template <typename SubrangeLeft, typename SubrangeRight,
            typename RowIndexAdder, typename FindSmallerUndefRangesLeft,
            typename FindSmallerUndefRangesRight,
            typename ElFromFirstNotFoundAction, typename CheckCancellation,
            typename CoverUndefRanges>
  void joinSubranges(
      const SubrangeLeft& subrangeLeft, const SubrangeRight& subrangeRight,
      const RowIndexAdder& rowIndexAdder,
      const FindSmallerUndefRangesLeft& findSmallerUndefRangesLeft,
      const FindSmallerUndefRangesRight& findSmallerUndefRangesRight,
      ElFromFirstNotFoundAction elFromFirstNotFoundAction,
      CheckCancellation checkCancellation, CoverUndefRanges coverUndefRanges) {
#ifdef QLEVER_USE_SPLIT_LAYOUT
    // Fast path for the split layout: If the join is on single `Id` columns
    // (i.e. the iterators are `IdColumnIterator`s), the comparison is the
    // default `Id` order, and there is no UNDEF machinery (which is also the
    // case at runtime for the "potentially UNDEF" variant if no UNDEF values
    // were found), then perform the join directly on the datatype bytes and
    // payload words of the split columns. This is used by the joins of
    // prefiltered index scans and by the lazy joins.
    namespace sl = columnBasedIdTable::splitLayout;
    using LeftIterator = ql::ranges::iterator_t<const SubrangeLeft>;
    using RightIterator = ql::ranges::iterator_t<const SubrangeRight>;
    constexpr bool areIdColumns =
        ad_utility::SimilarToAny<LeftIterator, sl::IdColumnIterator,
                                 sl::ConstIdColumnIterator> &&
        ad_utility::SimilarToAny<RightIterator, sl::IdColumnIterator,
                                 sl::ConstIdColumnIterator>;
    constexpr bool isDefaultLess =
        ad_utility::SimilarToAny<LessThan, std::less<>, std::less<Id>,
                                 ql::ranges::less>;
    constexpr bool hasNoUndefMachinery =
        ad_utility::isSimilar<FindSmallerUndefRangesLeft,
                              decltype(ad_utility::noop)> &&
        ad_utility::isSimilar<FindSmallerUndefRangesRight,
                              decltype(ad_utility::noop)> &&
        ad_utility::isSimilar<CoverUndefRanges, std::true_type>;
    if constexpr (areIdColumns && isDefaultLess && hasNoUndefMachinery) {
      auto beginLeft = subrangeLeft.begin();
      auto beginRight = subrangeRight.begin();
      sl::ConstIdColumnRef left{beginLeft.payloadPointer(),
                                beginLeft.datatypePointer(),
                                static_cast<size_t>(subrangeLeft.size())};
      sl::ConstIdColumnRef right{beginRight.payloadPointer(),
                                 beginRight.datatypePointer(),
                                 static_cast<size_t>(subrangeRight.size())};
      sl::zipperJoinIdColumns(
          left, right,
          [&rowIndexAdder, &beginLeft, &beginRight](size_t l, size_t r) {
            rowIndexAdder(beginLeft + l, beginRight + r);
          },
          [&rowIndexAdder, &beginLeft, &beginRight](
              size_t beginL, size_t endL, size_t beginR, size_t endR) {
            rowIndexAdder.addRows(beginLeft + beginL, beginLeft + endL,
                                  beginRight + beginR, beginRight + endR);
          },
          [&elFromFirstNotFoundAction, &beginLeft](size_t l) {
            elFromFirstNotFoundAction(beginLeft + l);
          },
          checkCancellation);
      return;
    }
#endif
    [[maybe_unused]] auto res = zipperJoinWithUndef(
        subrangeLeft, subrangeRight, this->lessThan_, rowIndexAdder,
        findSmallerUndefRangesLeft, findSmallerUndefRangesRight,
        elFromFirstNotFoundAction, checkCancellation, coverUndefRanges);
  }
};

// Deduction guide for the above struct.
template <typename LHS, typename RHS, typename LessThan,
          typename CompatibleRowAction>
BlockZipperJoinImpl(LHS&, RHS&, const LessThan&, CompatibleRowAction&)
    -> BlockZipperJoinImpl<LHS, RHS, LessThan, CompatibleRowAction>;
template <typename LHS, typename RHS, typename LessThan,
          typename CompatibleRowAction, typename IsUndef>
BlockZipperJoinImpl(LHS&, RHS&, const LessThan&, CompatibleRowAction&, IsUndef)
    -> BlockZipperJoinImpl<LHS, RHS, LessThan, CompatibleRowAction, IsUndef>;

// CRTP-based implementation for the special optional join on blocks, where the
// only column that may contain UNDEF is the last join column of the left input.
// This implementation compares all-but-last (always defined!) columns in the
// outer join logic, and then performs a one-column join on the last column for
// matching groups. Preconditions:
// - Right input contains no UNDEF values
// - Left input only contains UNDEF in the last column
// - Both inputs are sorted lexicographically
CPP_template(typename NumJoinColumnsT, typename LeftSide, typename RightSide,
             typename CompatibleRowAction)(
    requires IsJoinSide<LeftSide> && IsJoinSide<RightSide>)
struct BlockZipperJoinImplForSpecialOptionalJoin
    : BlockZipperJoinImplCRTP<
          BlockZipperJoinImplForSpecialOptionalJoin<
              NumJoinColumnsT, LeftSide, RightSide, CompatibleRowAction>,
          LeftSide, RightSide, CompareAllButLast, CompatibleRowAction,
          AlwaysFalse> {
  using Base =
      BlockZipperJoinImplCRTP<BlockZipperJoinImplForSpecialOptionalJoin,
                              LeftSide, RightSide, CompareAllButLast,
                              CompatibleRowAction, AlwaysFalse>;
  using typename Base::LeftBlocks;
  using typename Base::RightBlocks;

  template <typename NewIsUndef>
  using Rebind = BlockZipperJoinImplForSpecialOptionalJoin;

  // Store the number of join columns.
  NumJoinColumnsT numJoinColumns_;

  // The right blocks with the current values in all but the last join column
  // may be passed to `addCartesianProductImpl` in several parts, each time with
  // the same left blocks. Until `finishPreviousLeftRowsImpl` is called, store
  // the copy of these left blocks and which of their rows have already been
  // added to the result (with a partner or without one).
  std::optional<IdTableAndFirstCols<1, IdTable>> leftTable_;
  std::vector<bool> leftRowIsAdded_;

  // Constructor that accepts numJoinColumns as a templated parameter.
  // This allows passing either std::integral_constant<size_t, N> for
  // compile-time optimization or plain size_t for runtime flexibility.
  BlockZipperJoinImplForSpecialOptionalJoin(
      NumJoinColumnsT numJoinColumns, LeftSide leftSide, RightSide rightSide,
      const CompareAllButLast& lessThan,
      CompatibleRowAction& compatibleRowAction)
      : Base(std::move(leftSide), std::move(rightSide), lessThan,
             compatibleRowAction),
        numJoinColumns_(numJoinColumns) {}

  // Implement addCartesianProduct customization point for special optional
  // join. As the base class ensures, that those are equal up to the last join
  // column, it suffices to perform a single column join on the last column.
  // Note: We currently copy all the contents of `blocksLeft` and `blocksRight`,
  // because the interfaces we are using currently requires the interface of a
  // single IdTable-like thing.
  // TODO<joka921> mitigate this requirement, or at least assess how expensive
  // it is.
  void addCartesianProductImpl(const LeftBlocks& blocksLeft,
                               const RightBlocks& blocksRight) {
    auto isEmpty = [](const auto& side) {
      return side.empty() || side.front().fullBlock().empty();
    };
    // Nothing to do if one of the left or right sides is empty.
    // Note: In this case the base class (in the `addCartesianProductImpl`
    // function) has already added the rows from left to the result as per the
    // OPTIONAL semanntics.
    if (isEmpty(blocksLeft) || isEmpty(blocksRight)) {
      return;
    }

    AD_CORRECTNESS_CHECK(!blocksLeft.empty() && !blocksRight.empty());

    // Concatenate all rows of the given blocks into a single `IdTable` and
    // merge their local vocabs. The allocator and the number of columns are
    // taken from the first block.
    //
    // NOTE: It is crucial to go through the `asStaticView` interface of
    // `IdTableAndFirstCols`, because ALL columns have to be copied, not only
    // the join columns (the result adder needs them).
    //
    // TODO<joka921> This can be much more efficient, in particular it could use
    // zero copying.
    auto materializeBlocksAsTable = [](const auto& blocks) {
      const auto& firstView =
          blocks.front().fullBlock().template asStaticView<0>();
      IdTable table(firstView.numColumns(), firstView.getAllocator());
      LocalVocab vocab{firstView.getAllocator()};
      // TODO<joka921> preallocate the sum of the index-range sizes.
      for (const auto& block : blocks) {
        const auto& staticView = block.fullBlock().template asStaticView<0>();
        for (size_t idx : block.getIndexRange()) {
          table.push_back(staticView[idx]);
        }
        vocab.mergeWith(block.fullBlock().getLocalVocab());
      }
      // Note: We use `IdTableAndFirstCols` here because it allows us to combine
      // an `IdTable`  with a `LocalVocab` in a way that the
      // `AddCombinedRowAdder` understands. The `1` template argument is
      // actually a dummy, as we will never access the data via the
      // `getFirstCols` interface.
      return makeIdTableAndFirstCols<1>(std::move(table), std::move(vocab));
    };
    auto rightTable = materializeBlocksAsTable(blocksRight);
    // If the right table is empty, the base class has already added the left
    // rows without a partner, so they must not be stored below.
    if (rightTable.empty()) {
      return;
    }
    if (!leftTable_.has_value()) {
      leftTable_.emplace(materializeBlocksAsTable(blocksLeft));
      leftRowIsAdded_.assign(leftTable_->size(), false);
    }
    const auto& leftTable = leftTable_.value();

    // If the left table is empty, we don't have to do anything (same as above).
    // TODO<joka921> Check if this case can happen at all, or whether we can
    // simply put an assertion here.
    if (leftTable.empty()) {
      return;
    }

    // Extract the last join columns, on which we have to perform the join.
    auto lastColLeft =
        leftTable.template asStaticView<0>().getColumn(numJoinColumns_ - 1);
    auto lastColRight =
        rightTable.template asStaticView<0>().getColumn(numJoinColumns_ - 1);

    this->compatibleRowAction_.setInput(leftTable, rightTable);
    // Set up actions for the single-column join on the last column.
    auto compAction = [this, begL = lastColLeft.begin(),
                       begR = lastColRight.begin()](const auto& itL,
                                                    const auto& itR) {
      size_t leftIdx = itL - begL;
      size_t rightIdx = itR - begR;
      leftRowIsAdded_[leftIdx] = true;
      // Call the row adder with the full rows.
      this->compatibleRowAction_.addRow(leftIdx, rightIdx);
    };

    // Set up the generator for UNDEF values in the left last column.
    // TODO<joka921> Could optimize the case that there is no UNDEF at all.
    auto endOfUndef = ql::ranges::find_if_not(lastColLeft, Id::isUndefinedL);
    auto findSmallerUndefRangeLeft = [&lastColLeft, endOfUndef](auto&&...) {
      return ad_utility::IteratorRange{lastColLeft.begin(), endOfUndef};
    };

    // A left row without a partner in this part of the right blocks may still
    // get one in a later part, unless its value is less than the largest value
    // in this part. Otherwise it is added in `finishPreviousLeftRowsImpl`, so
    // the result stays sorted.
    auto notFoundAction = [this, begL = lastColLeft.begin(),
                           largestRight = lastColRight.back()](const auto& it) {
      size_t leftIdx = it - begL;
      if (leftRowIsAdded_[leftIdx] || !(*it < largestRight)) {
        return;
      }
      leftRowIsAdded_[leftIdx] = true;
      this->compatibleRowAction_.addOptionalRow(leftIdx);
    };

    // Perform the join on the last column only.
    [[maybe_unused]] auto res = zipperJoinWithUndef(
        lastColLeft, lastColRight, std::less<>{}, compAction,
        findSmallerUndefRangeLeft, noop, notFoundAction, noop);
    AD_EXPENSIVE_CHECK(res == 0);

    this->compatibleRowAction_.flush();
  }

  // Implement the `finishPreviousLeftRows` customization point: Add the stored
  // left rows that got no partner in any part of the right blocks. Their value
  // in the last join column is larger than all the right values, so adding
  // them after all other rows for the current value keeps the result sorted.
  void finishPreviousLeftRowsImpl() {
    if (!leftTable_.has_value()) {
      return;
    }
    if (ql::ranges::find(leftRowIsAdded_, false) != leftRowIsAdded_.end()) {
      auto& rowAction = this->compatibleRowAction_;
      rowAction.setOnlyLeftInputForOptionalJoin(leftTable_.value());
      for (size_t i : ad_utility::integerRange(leftTable_->size())) {
        if (!leftRowIsAdded_[i]) {
          rowAction.addOptionalRow(i);
        }
      }
      // The rows refer to `leftTable_`, which is deleted below.
      rowAction.flush();
    }
    leftTable_.reset();
  }

  // Implement joinSubranges customization point by forwarding to
  // specialOptionalJoin (the non-block version).
  // Note The two arguments `FindSmallerUndefRanges...` are not used, but are
  // needed for the CRTP interface. We know already (by the
  // preconditions), where the possibly undefined values are located.
  template <typename SubrangeLeft, typename SubrangeRight,
            typename RowIndexAdder, typename FindSmallerUndefRangesLeft,
            typename FindSmallerUndefRangesRight,
            typename ElFromFirstNotFoundAction, typename CheckCancellation,
            typename CoverUndefRanges>
  void joinSubranges(const SubrangeLeft& subrangeLeft,
                     const SubrangeRight& subrangeRight,
                     const RowIndexAdder& rowIndexAdder,
                     [[maybe_unused]] const FindSmallerUndefRangesLeft&
                         findSmallerUndefRangesLeft,
                     [[maybe_unused]] const FindSmallerUndefRangesRight&
                         findSmallerUndefRangesRight,
                     ElFromFirstNotFoundAction elFromFirstNotFoundAction,
                     CheckCancellation checkCancellation,
                     [[maybe_unused]] CoverUndefRanges coverUndefRanges) {
    // Forward the arguments to the `specialOptionalJoin`.
    // Note: The `FindSmallerUndefRanges...` arguments are ignored dummys which
    // are required by the interface, but the undef handling is hardcoded in the
    // `specialOptionalJoin`.
    specialOptionalJoin(numJoinColumns_, subrangeLeft, subrangeRight,
                        rowIndexAdder, elFromFirstNotFoundAction,
                        checkCancellation);
  }
};

}  // namespace detail

// Perform a special optional join for input ranges of blocks.
// This is a simplified implementation that works on blocks of row-like data.
// Preconditions:
// - Right input contains no UNDEF values in the join columns.
// - Left input only contains UNDEF in the last join column
// - Both inputs are sorted lexicographically.
// - numJoinColumns must be equal to the number of columns in `leftBlocks` and
// `rightBlocks`. The join matches on all-but-last columns, then performs a join
// on the last column within matching groups.
template <typename LeftBlocks, typename RightBlocks,
          typename CompatibleRowAction, typename NumJoinCols>
void specialOptionalJoinForBlocks(LeftBlocks&& leftBlocks,
                                  RightBlocks&& rightBlocks,
                                  NumJoinCols numJoinColumns,
                                  CompatibleRowAction& compatibleRowAction) {
  using ProjectedLeft = ql::ranges::range_value_t<
      ql::ranges::range_value_t<std::decay_t<LeftBlocks>>>;
  using ProjectedRight = ql::ranges::range_value_t<
      ql::ranges::range_value_t<std::decay_t<RightBlocks>>>;
  static_assert(std::is_same_v<ProjectedLeft, ProjectedRight>);
  auto leftSide = detail::makeJoinSide(leftBlocks, ql::identity{},
                                       ql::type_identity<ProjectedLeft>{});
  auto rightSide = detail::makeJoinSide(rightBlocks, ql::identity{},
                                        ql::type_identity<ProjectedLeft>{});
  using LeftSide = decltype(leftSide);
  using RightSide = decltype(rightSide);
  detail::BlockZipperJoinImplForSpecialOptionalJoin<
      decltype(numJoinColumns), LeftSide, RightSide, CompatibleRowAction>
      impl{numJoinColumns, leftSide, rightSide,
           CompareAllButLast{static_cast<size_t>(numJoinColumns)},
           compatibleRowAction};
  impl.template runJoin<JoinType::OPTIONAL>();
  // All stored left rows have been added by `finishPreviousLeftRows`.
  AD_CORRECTNESS_CHECK(!impl.leftTable_.has_value());
}

/**
 * @brief Perform a zipper/merge join between two sorted inputs that are given
 * as blocks of inputs, e.g. `std::vector<std::vector<int>>` or
 * `ad_utility::generator<std::vector<int>>`. The blocks can be specified via an
 * input range (e.g. a generator), but each single block must be a random access
 * range (e.g. vector). The blocks will be moved from. The space complexity is
 * `O(size of result)`. The result is only correct if none of the inputs
 * contains UNDEF values.
 * @param leftBlocks The left input range to the join algorithm. We use this for
 * blocks of rows of IDs (e.g.`std::vector<IdTable>` or
 * `ad_utility::generator<IdTable>`). Each block will be moved from.
 * @param rightBlocks The right input range to the join algorithm. Each block
 * will be moved from.
 * @param lessThan This function is called with one element from one of the
 * blocks of `leftBlocks` and `rightBlocks` each and must return `true` if the
 * first argument comes before the second one. The concatenation of all blocks
 * in `leftBlocks` must be sorted according to this function. The same
 * requirement holds for `rightBlocks`.
 * @param compatibleRowAction Needs to have three member functions:
 * `setInput(leftBlock, rightBlock)`, `addRow(size_t, size_t)`, and `flush()`.
 * When the `i`-th element of a `leftBlock` and the `j`-th element `rightBlock`
 * match (because they compare equal wrt the `lessThan` relation), then first
 * `setInput(leftBlock, rightBlock)` then `addRow(i, j)`, and finally `flush()`
 * is called. Of course `setInput` and `flush()` are only called once if there
 * are several matching pairs of elements from the same pair of blocks. The
 * calls to `addRow` will then all be between the calls to `setInput` and
 * `flush`.
 */
template <typename LeftBlocks, typename RightBlocks, typename LessThan,
          typename CompatibleRowAction, typename LeftProjection = ql::identity,
          typename RightProjection = ql::identity,
          JoinType joinType = JoinType::JOIN>
void zipperJoinForBlocksWithoutUndef(
    LeftBlocks&& leftBlocks, RightBlocks&& rightBlocks,
    const LessThan& lessThan, CompatibleRowAction& compatibleRowAction,
    LeftProjection leftProjection = {}, RightProjection rightProjection = {},
    std::integral_constant<JoinType, joinType> = {}) {
  auto leftSide = detail::makeJoinSide(leftBlocks, leftProjection);
  auto rightSide = detail::makeJoinSide(rightBlocks, rightProjection);

  detail::BlockZipperJoinImpl impl{leftSide, rightSide, lessThan,
                                   compatibleRowAction};
  impl.template runJoin<joinType>();
}

// Similar to `zipperJoinForBlocksWithoutUndef`, but allows for UNDEF values in
// a single column join scenario.
template <typename LeftBlocks, typename RightBlocks, typename LessThan,
          typename CompatibleRowAction, typename LeftProjection = ql::identity,
          typename RightProjection = ql::identity,
          JoinType joinType = JoinType::JOIN>
void zipperJoinForBlocksWithPotentialUndef(
    LeftBlocks&& leftBlocks, RightBlocks&& rightBlocks,
    const LessThan& lessThan, CompatibleRowAction& compatibleRowAction,
    LeftProjection leftProjection = {}, RightProjection rightProjection = {},
    std::integral_constant<JoinType, joinType> = {}) {
  auto leftSide = detail::makeJoinSide(leftBlocks, leftProjection);
  auto rightSide = detail::makeJoinSide(rightBlocks, rightProjection);

  detail::BlockZipperJoinImpl impl{leftSide, rightSide, lessThan,
                                   compatibleRowAction, Id::isUndefinedL};
  impl.template runJoin<joinType>();
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_JOINALGORITHMS_JOINALGORITHMS_H
