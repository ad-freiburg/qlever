//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include "index/IdTableUtils.h"

#include "backports/three_way_comparison.h"
#include "engine/CallFixedSize.h"
#ifdef QLEVER_USE_SPLIT_LAYOUT
#include "engine/idTable/splitLayout/IdColumnAlgorithms.h"
#endif
#include "util/ChunkedForLoop.h"
#include "util/Exception.h"
#include "util/VectorWithMemoryLimit.h"

// The actual implementation of sorting an `IdTable` according to the
// `sortCols`.
void IdTableUtils::sort(IdTable& idTable, ql::span<const ColumnIndex> sortCols,
                        const SortConfig& sortConfig) {
  AD_CORRECTNESS_CHECK(!sortCols.empty());

  size_t width = idTable.numColumns();

  // Instantiate specialized comparison lambdas for one and two sort columns
  // and use a generic comparison for a higher number of sort columns.
  // TODO<joka921> As soon as we have merged the benchmark, measure whether
  // this is in fact beneficial and whether it should also be applied for a
  // higher number of columns, maybe even using `CALL_FIXED_SIZE` for the
  // number of sort columns.
  // TODO<joka921> Also experiment with sorting algorithms that take the
  // column-based structure of the `IdTable` into account.
  if (sortCols.size() == 1) {
#ifdef QLEVER_USE_SPLIT_LAYOUT
    // Fast path for the split layout: If the key column contains no
    // `LocalVocabIndex` IDs (which don't compare bitwise), sort a (payload,
    // rowIndex) permutation (partitioned by datatype) and apply it to the
    // columns. This is much faster than the comparison sort on the row proxies,
    // which has to touch all payload and datatype arrays for every swap.
    auto sortPartition = [&sortConfig](auto partition, auto comparator) {
      sortConfig.sort(partition, comparator);
    };
    auto checkCancellation = [&sortConfig]() {
      sortConfig.cancellationHandle_->throwIfCancelled();
    };
    if (columnBasedIdTable::splitLayout::trySortBySingleKeyColumn(
            idTable, sortCols[0], sortPartition, checkCancellation)) {
      return;
    }
#endif
    ad_utility::callFixedSizeVi(
        width, [&idTable, col = sortCols[0], &sortConfig](auto numColumns) {
          IdTableUtils::sort<numColumns>(&idTable, col, sortConfig);
        });
  } else if (sortCols.size() == 2) {
    // Compare the first column via `compareThreeWay`, which is a single
    // comparison, while `!=` followed by `<` is two of them.
    auto comparison = [c0 = sortCols[0], c1 = sortCols[1]](const auto& row1,
                                                           const auto& row2) {
      auto order = ql::compareThreeWay(row1[c0], row2[c0]);
      if (order != 0) {
        return order < 0;
      }
      return row1[c1] < row2[c1];
    };
    ad_utility::callFixedSizeVi(
        idTable.numColumns(),
        [&idTable, comparison, &sortConfig](auto numColumns) {
          IdTableUtils::sort<numColumns>(&idTable, comparison, sortConfig);
        });
  } else {
    // Compare all but the last column via `compareThreeWay`, which is a single
    // comparison per column, while `!=` followed by `<` is two of them.
    auto comparison = [&sortCols](const auto& row1, const auto& row2) {
      for (auto col : sortCols.first(sortCols.size() - 1)) {
        auto order = ql::compareThreeWay(row1[col], row2[col]);
        if (order != 0) {
          return order < 0;
        }
      }
      const auto lastCol = sortCols.back();
      return row1[lastCol] < row2[lastCol];
    };
    ad_utility::callFixedSizeVi(
        idTable.numColumns(),
        [&idTable, comparison, &sortConfig](auto numColumns) {
          IdTableUtils::sort<numColumns>(&idTable, comparison, sortConfig);
        });
  }
}

// ___________________________________________________________________________
size_t IdTableUtils::countDistinct(
    const IdTable& input, const std::function<void()>& checkCancellation) {
  AD_EXPENSIVE_CHECK(
      ql::ranges::is_sorted(input, ql::ranges::lexicographical_compare),
      "Input to IdTableUtils::countDistinct must be sorted");
  if (input.empty()) {
    return 0;
  }
  // Store whether the `i`-th entry in the `input` is equal to the `i+1`-th
  // entry in the columns that have already been checked.
  ad_utility::VectorWithMemoryLimit<char> counter(
      input.numRows() - 1, static_cast<char>(true), input.getAllocator());

  // For each column, set the entries in `counter` to 0 where there's a
  // mismatch.
  for (const auto& col : input.getColumns()) {
    ad_utility::chunkedForLoop<100'000>(
        0ULL, input.numRows() - 1,
        [&counter, &col](size_t i) {
          counter[i] &= static_cast<char>(col[i] == col[i + 1]);
        },
        [&checkCancellation]() { checkCancellation(); });
  }

  auto numDuplicates = std::accumulate(counter.begin(), counter.end(), 0ULL);
  return input.numRows() - numDuplicates;
}
