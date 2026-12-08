// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_SORTHELPERS_H
#define QLEVER_SRC_ENGINE_OPERATION_SORTHELPERS_H

#include <memory>
#include <string_view>

#include "backports/span.h"
#include "engine/Result.h"
#include "engine/operation/Operation.h"
#include "util/StringWithAllocator.h"

namespace qlever::sortHelpers {

// Return `true` iff `sortColumns` is a prefix of `sortedBy`, i.e. iff a result
// that is sorted by `sortedBy` is also sorted by `sortColumns`.
bool isSortedBy(ql::span<const ColumnIndex> sortedBy,
                ql::span<const ColumnIndex> sortColumns);

// Return the maximal number of rows with `numColumns` columns that fit into
// the runtime parameter `sort-in-memory-threshold`.
size_t maxNumRowsToSortInMemory(size_t numColumns);

// Return the cache key of a `Sort` with the given `sortColumns` and a subtree
// with the given `subtreeCacheKey` (the full cache key, including a `LIMIT`).
// `Sort` uses this for its own cache key. Operations that can produce a sorted
// result directly can use this, s.t. their sorted results share the cache
// entries with an explicit `Sort` of their unsorted result.
qlm::string makeSortCacheKey(ql::span<const ColumnIndex> sortColumns,
                             std::string_view subtreeCacheKey,
                             const ad_utility::AllocatorWithLimit<Id>& alloc);

// Sort the rows of `input` by the `sortColumns`, using the internal order of
// the `Id`s (see `Sort`). If the `input` has at most as many bytes as the
// runtime parameter `sort-in-memory-threshold`, sort it in memory, otherwise
// use an external sorter with that threshold as memory limit. The latter can
// produce a lazy result if `requestLaziness` is `true`. The `operation` on
// behalf of which the input is sorted provides the allocator, the cancellation
// handle, the width of the `input` (its `getResultWidth()`), and the runtime
// information (which gets the detail `is-external`).
Result sortResult(const Operation& operation,
                  std::shared_ptr<const Result> input,
                  ql::span<const ColumnIndex> sortColumns,
                  bool requestLaziness);

}  // namespace qlever::sortHelpers

#endif  // QLEVER_SRC_ENGINE_OPERATION_SORTHELPERS_H
