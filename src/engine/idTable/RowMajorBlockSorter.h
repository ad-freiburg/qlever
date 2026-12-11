// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORBLOCKSORTER_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORBLOCKSORTER_H

#include <cstddef>
#include <utility>

#include "backports/asio.h"
#include "engine/idTable/rowMajorSort/RowMajorSort.h"
#include "util/CancellationHandle.h"

namespace ad_utility {

// The block transformation of a `CompressedExternalIdTableSorter` whose
// `Comparator` compares some columns lexicographically (see
// `rowMajorSort::hasRowMajorKeyColumns`): it sorts each block via the much
// faster `rowMajorSort::sortIdTable` instead of via the `Comparator` itself
// (see `BlockSorterFor` in `CompressedExternalIdTable.h`).
//
// The sort runs in parallel on the merge executor of the sorter, with its
// merge parallelism (see `setParallelism`, which the sorter calls in its
// constructor and in `setMergeExecutor`). So the caller of `setMergeExecutor`
// controls all the threads that the sorter uses, also for the sorts of the
// blocks. (The generic `BlockSorter`, in contrast, always sorts on the global
// executor, see `sortBlockRange`.)
//
// The `buffers_` of `sortIdTable` are reused for all the blocks of one sorter
// and released by `releaseBuffers` at the end of its input phase (see
// `CompressedExternalIdTableBase::transformAndPushLastBlock`), so that a sorter
// that is done with sorting does not keep their memory (which is about as large
// as the memory of its blocks) until it is destroyed. The sorter's memory limit
// accounts for this memory, see `sortBytesPerRow`.
//
// NOTE: The `operator()` is never called concurrently: it runs either on the
// dedicated background thread of the sorter, or in the thread that ends the
// input phase, after the background thread is done (see
// `CompressedExternalIdTableBase`).
template <typename Comparator>
class RowMajorBlockSorter {
  static_assert(rowMajorSort::hasRowMajorKeyColumns<Comparator>);

 public:
  // The blocks need not be sorted stably (neither does `sortBlockRange`), which
  // saves the row index if the keys are all the columns (see
  // `rowMajorSort::Stability`).
  static constexpr auto SORT_STABILITY = rowMajorSort::Stability::Unstable;

  ad_utility::SharedCancellationHandle cancellationHandle_;
  // If `true`, the sort runs serially in the calling thread, see the
  // `inCallingThread` argument of `sortBlockRange`.
  bool inCallingThread_ = false;

 private:
  rowMajorSort::Parallelism parallelism_{};
  rowMajorSort::Buffers buffers_{};

 public:
  // Construct from the arguments of the generic `BlockSorter`. The
  // `Comparator` itself is not needed, because the sort uses its
  // `rowMajorKeyColumns` and its `RowMajorCompareId`.
  RowMajorBlockSorter([[maybe_unused]] const Comparator& comparator,
                      ad_utility::SharedCancellationHandle cancellationHandle)
      : cancellationHandle_{std::move(cancellationHandle)} {}

  // Sort the `block`. Throw a `CancellationException` if the
  // `cancellationHandle_` is cancelled during the sort.
  template <typename T>
  void operator()(T& block) {
    rowMajorSort::sortIdTable(
        block, Comparator::rowMajorKeyColumns,
        typename Comparator::RowMajorCompareId{}, SORT_STABILITY,
        inCallingThread_ ? rowMajorSort::Parallelism{} : parallelism_,
        &buffers_, *cancellationHandle_);
  }

  // Let the following sorts run on the `executor` with `numThreads` threads.
  void setParallelism(ql::any_io_executor executor, size_t numThreads) {
    parallelism_ = rowMajorSort::Parallelism{std::move(executor), numThreads};
  }

  // Free the memory of the `buffers_`, see above.
  void releaseBuffers() { buffers_.release(); }

  // Return the memory in bytes per row that a sort of a block with
  // `numColumns` columns needs in addition to the block (which the sorter's
  // memory limit has to account for, see
  // `compressedExternalIdTable::blockMemoryPerRow`).
  static size_t sortBytesPerRow(size_t numColumns) {
    return rowMajorSort::bytesPerRow(numColumns, Comparator::rowMajorKeyColumns,
                                     SORT_STABILITY);
  }

  // Return the memory that the `buffers_` currently hold, in bytes.
  size_t bufferBytes() const { return buffers_.numBytes(); }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORBLOCKSORTER_H
