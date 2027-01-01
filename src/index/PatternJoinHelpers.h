// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_PATTERNJOINHELPERS_H
#define QLEVER_SRC_INDEX_PATTERNJOINHELPERS_H

#include <array>
#include <memory>
#include <numeric>
#include <type_traits>
#include <utility>

#include "backports/algorithm.h"
#include "backports/keywords.h"
#include "engine/AddCombinedRowToTable.h"
#include "engine/idTable/IdTable.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "global/Pattern.h"
#include "index/ConstantsIndexBuilding.h"
#include "util/CancellationHandle.h"
#include "util/InputRangeUtils.h"
#include "util/TypeTraits.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

// Several helper functions for joining the OSP permutation with the patterns
// during the index build (see `PermutationsBuilder::buildOspWithPatterns`).
namespace qlever::patternJoin {

// Return an input range of the blocks that are returned by the external sorter
// to which `sorterPtr` points. Only the subset/permutation specified by the
// `columnIndices` will be returned for each block.
template <typename T1, typename T2>
auto lazyScanWithPermutedColumns(T1& sorterPtr, T2 columnIndices) {
  auto setSubset = [columnIndices](auto& idTable) {
    idTable.setColumnSubset(columnIndices);
    return std::move(idTable);
  };

  return ad_utility::CachingTransformInputRange{
      sorterPtr->template getSortedBlocks<0>(), setSubset};
}

// Perform a lazy optional block join on the first column of `leftInput` and
// `rightInput`. The `resultCallback` will be called for each block of resulting
// rows. The `leftInput` and `rightInput` must have 7 columns in total (5 from
// the OSP sorter with the patterns of the subjects and 2 from the `has-pattern`
// relation), so the result has 6 columns (one join column).
template <typename T1, typename T2, typename F>
void lazyOptionalJoinOnFirstColumn(T1& leftInput, T2& rightInput,
                                   F resultCallback) {
  auto projection = [](const auto& row) -> Id { return row[0]; };
  auto projectionForComparator = [](const auto& rowOrId) -> ConstIdRef {
    using T = std::decay_t<decltype(rowOrId)>;
    if constexpr (ad_utility::SimilarTo<T, Id>) {
      return rowOrId;
    } else {
      return rowOrId[0];
    }
  };
  auto comparator = [&projectionForComparator](const auto& l, const auto& r) {
    return projectionForComparator(l).compareWithoutLocalVocab(
               projectionForComparator(r)) < 0;
  };

  // There are 6 columns in the result (4 from the triple + graph ID, as well as
  // subject patterns of the subject and object).
  IdTable outputTable{NumColumnsIndexBuilding + 2,
                      ad_utility::makeUnlimitedAllocator<Id>()};
  // The first argument is the number of join columns.
  auto rowAdder = ad_utility::AddCombinedRowToIdTable{
      1,
      std::move(outputTable),
      std::make_shared<ad_utility::CancellationHandle<>>(),
      true,
      BUFFER_SIZE_JOIN_PATTERNS_WITH_OSP(),
      resultCallback};

  ad_utility::zipperJoinForBlocksWithoutUndef(leftInput, rightInput, comparator,
                                              rowAdder, projection, projection,
                                              ad_utility::OptionalJoinTag{});
  rowAdder.flush();
}

// Return the array `{2, 1, 0, 3, 4, 5, ..., numColumns - 1}`.
template <size_t numColumns>
inline constexpr auto makePermutationFirstThirdSwitched = []() {
  static_assert(numColumns >= 3);
  std::array<ColumnIndex, numColumns> permutation{};
  std::iota(permutation.begin(), permutation.end(), ColumnIndex{0});
  std::swap(permutation[0], permutation[2]);
  return permutation;
};

// In the pattern column replace UNDEF (which is created by the optional join)
// by the special `NoPattern` ID and undo the permutation of the columns that
// was only needed for the join algorithm.
template <typename T>
auto fixBlockAfterPatternJoin(T block) {
  // The permutation must be the inverse of the original permutation, which just
  // switches the third column (the object) into the first column (where the
  // join column is expected by the algorithms).
  static QL_CONSTEXPR auto permutation =
      makePermutationFirstThirdSwitched<NumColumnsIndexBuilding + 2>();
  block.value().setColumnSubset(permutation);
  ql::ranges::for_each(
      block.value().getColumn(ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN),
      [](IdRef id) {
        if (id.isUndefined()) {
          id = Id::makeFromInt(Pattern::NoPattern);
        }
      });
  return std::move(block.value()).template toStatic<0>();
}

}  // namespace qlever::patternJoin

#endif  // QLEVER_SRC_INDEX_PATTERNJOINHELPERS_H
