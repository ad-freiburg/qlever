// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold <buchhold@cs.uni-freiburg.de>, UFR
// 2023 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_EXTERNALSORTFUNCTORS_H
#define QLEVER_SRC_INDEX_EXTERNALSORTFUNCTORS_H

#include <array>
#include <tuple>
#include <vector>

#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "engine/idTable/rowMajorSort/CompareIds.h"
#include "global/Id.h"
#include "index/ConstantsIndexBuilding.h"

template <int i0, int i1, int i2, bool hasGraphColumn = true>
struct SortTriple {
  using T = std::array<Id, 3>;
  // The comparison below is a lexicographic comparison of the bits of these
  // columns, see `ad_utility::rowMajorSort::hasRowMajorKeyColumns`.
  //
  // NOTE: Because of these two members, a `CompressedExternalIdTableSorter`
  // with this comparator sorts its blocks with the much faster
  // `rowMajorSort::sortIdTable` instead of calling the comparison below (see
  // `BlockSorterFor`). They must therefore describe exactly the order of that
  // comparison, which the test `ExternalSortFunctors.rowMajorKeyColumns`
  // checks.
  using RowMajorCompareId = ad_utility::rowMajorSort::CompareIdsByBits;
  static constexpr auto rowMajorKeyColumns = []() {
    if constexpr (hasGraphColumn) {
      return std::array<size_t, 4>{i0, i1, i2, ADDITIONAL_COLUMN_GRAPH_ID};
    } else {
      return std::array<size_t, 3>{i0, i1, i2};
    }
  }();

  // comparison function
  template <typename T1, typename T2>
  bool operator()(const T1& a, const T2& b) const {
    if constexpr (!hasGraphColumn) {
      AD_EXPENSIVE_CHECK(a.size() >= 3 && b.size() >= 3);
    } else {
      AD_EXPENSIVE_CHECK(a.size() >= ADDITIONAL_COLUMN_GRAPH_ID &&
                         b.size() >= ADDITIONAL_COLUMN_GRAPH_ID);
    }
    // Compare the bits of the columns `i0`, `i1`, `i2` (and of the graph
    // column, if any) lexicographically via small arrays. The graph column is
    // the last tie breaker, which is necessary to handle UPDATEs correctly.
    //
    // NOTE: During the index build there are no `Id`s of a local vocabulary,
    // so the bits order the `Id`s correctly, exactly like a chain of
    // `compareWithoutLocalVocab` calls. Comparing the arrays is about as fast
    // as such a chain with an early exit, see the note at `pickBitsOfColumns`
    // in `CompressedRelationHelpersImpl.h`.
    auto bits = [](const Id& id) {
      AD_EXPENSIVE_CHECK(id.canBeComparedBitwise());
      return id.getBits();
    };
    auto keys = [&bits](const auto& row) {
      if constexpr (hasGraphColumn) {
        return std::array<Id::T, 4>{bits(row[i0]), bits(row[i1]), bits(row[i2]),
                                    bits(row[ADDITIONAL_COLUMN_GRAPH_ID])};
      } else {
        return std::array<Id::T, 3>{bits(row[i0]), bits(row[i1]),
                                    bits(row[i2])};
      }
    };
    return keys(a) < keys(b);
  }
};

using SortByPSO = SortTriple<1, 0, 2>;
using SortByPSONoGraphColumn = SortTriple<1, 0, 2, false>;
using SortBySPO = SortTriple<0, 1, 2>;
using SortByOSP = SortTriple<2, 0, 1>;

struct SortText {
  // < comparator
  template <typename A, typename B>
  bool operator()(const A& a, const B& b) const {
    return ql::ranges::lexicographical_compare(
        a, b, [](const Id& x, const Id& y) {
          return x.compareWithoutLocalVocab(y) < 0;
        });
  }
};

// A comparator that sorts rows by a runtime-specified list of column indices.
// Uses simple `<` comparison on Ids (internal order).
//
// TODO: This is not as efficient as it could be, because of the runtime state
// (the vector of column indices); see `SortContext::sortExternally` in
// `SortHelpers.cpp`.
struct SortByColumns {
  std::vector<ColumnIndex> sortColumns_;

  explicit SortByColumns(ql::span<const ColumnIndex> sortColumns)
      : sortColumns_{sortColumns.begin(), sortColumns.end()} {}

  // Default constructor for template requirements.
  SortByColumns() = default;

  // Compare all but the last column via `compareThreeWay`, which is a single
  // comparison per column, while `!=` followed by `<` is two of them.
  template <typename T1, typename T2>
  bool operator()(const T1& a, const T2& b) const {
    if (sortColumns_.empty()) {
      return false;
    }
    for (size_t i = 0; i + 1 < sortColumns_.size(); ++i) {
      const auto col = sortColumns_[i];
      auto order = ql::compareThreeWay(a[col], b[col]);
      if (order != 0) {
        return order < 0;
      }
    }
    const auto lastCol = sortColumns_.back();
    return a[lastCol] < b[lastCol];
  }
};

// Extern-template declarations for the `CompressedExternalIdTableSorter`
// specialisations used during index building. Without these declarations every
// `TU` that includes `IndexImpl.h` or `PatternCreator.h` would instantiate all
// member functions of each specialisation (~100 s cumulative per ftime-trace).
// The corresponding explicit instantiation definitions live in
// `CompressedExternalIdTableSorterInstantiations.cpp`.
//
// NOTE: If you add a new `CompressedExternalIdTableSorter` specialisation used
// by index building, you must add a matching explicit instantiation in
// `CompressedExternalIdTableSorterInstantiations.cpp`, otherwise the build will
// fail at link time.
namespace ad_utility {

extern template class CompressedExternalIdTableSorter<SortByPSONoGraphColumn,
                                                      3>;
extern template class CompressedExternalIdTableSorter<
    SortByOSP, NumColumnsIndexBuilding + 1>;
extern template class CompressedExternalIdTableSorter<SortBySPO,
                                                      NumColumnsIndexBuilding>;
extern template class CompressedExternalIdTableSorter<
    SortBySPO, NumColumnsIndexBuilding + 2>;
extern template class CompressedExternalIdTableSorter<SortByOSP,
                                                      NumColumnsIndexBuilding>;
extern template class CompressedExternalIdTableSorter<SortByPSO,
                                                      NumColumnsIndexBuilding>;
extern template class CompressedExternalIdTableSorter<
    SortByPSO, NumColumnsIndexBuilding + 2>;
extern template class CompressedExternalIdTableSorter<SortText, 5>;

}  // namespace ad_utility

#endif  // QLEVER_SRC_INDEX_EXTERNALSORTFUNCTORS_H
