// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_BLOCKSORTER_H
#define QLEVER_SRC_ENGINE_IDTABLE_BLOCKSORTER_H

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <type_traits>
#include <utility>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "backports/concepts.h"
#include "engine/idTable/RowMajorBlock.h"
#include "engine/idTable/rowMajorSort/RowMajorSort.h"
#include "util/CancellationHandle.h"
#include "util/GlobalExecutor.h"
#include "util/blockSort/BlockIndirectSort.h"

// The sorts of the blocks of a `CompressedExternalIdTableSorter` (see
// `CompressedExternalIdTable.h`), which are the block transformation of its
// `CompressedExternalIdTableBase`:
//
// - `BlockSorter` is the generic sort by the `Comparator` itself.
// - `RowMajorBlockSorter` is the much faster sort for a `Comparator` that
//   compares some columns lexicographically, via `rowMajorSort::sortIdTable`.
// - `BlockSorterFor<Comparator>` is the one of the two that the sorter uses.
//
// The concepts in the namespace `compressedExternalIdTable` below are the
// optional hooks via which a block transformation tells the
// `CompressedExternalIdTableBase` about its memory and its threads. The
// `RowMajorBlockSorter` has all of them, the `BlockSorter` none.
namespace ad_utility {

// The optional hooks of a block transformation of a
// `CompressedExternalIdTableBase` (see `RowMajorBlockSorter` below for a
// transformation that has all of them).
namespace compressedExternalIdTable {
// The transformation keeps memory for its next block that it can free via
// `releaseBuffers()`, and whose size in bytes is `bufferBytes()`.
template <typename T>
CPP_requires(HasReleaseBuffersRequires,
             requires(T& t)(t.releaseBuffers(), t.bufferBytes()));
template <typename T>
CPP_concept HasReleaseBuffers = CPP_requires_ref(HasReleaseBuffersRequires, T);

// The transformation needs `T::sortBytesPerRow(numColumns)` bytes per row in
// addition to the block, see `transformationBytesPerRow` in
// `CompressedExternalIdTable.h`.
template <typename T>
CPP_requires(HasSortBytesPerRowRequires,
             requires()(T::sortBytesPerRow(size_t{})));
template <typename T>
CPP_concept HasSortBytesPerRow =
    CPP_requires_ref(HasSortBytesPerRowRequires, T);

// The transformation runs on the executor and with the number of threads that
// are set via `setParallelism(executor, numThreads)`, see
// `CompressedExternalIdTableSorter::setMergeExecutor`.
template <typename T>
CPP_requires(HasSetParallelismRequires,
             requires(T& t, ql::any_io_executor executor)(
                 t.setParallelism(executor, size_t{})));
template <typename T>
CPP_concept HasSetParallelism = CPP_requires_ref(HasSetParallelismRequires, T);
}  // namespace compressedExternalIdTable

// Sort the rows of a single block, given as the `range` of those rows.
//
// The sort runs on the global thread pool, such that it shares its threads with
// the other phases of the index build, see `util/GlobalExecutor.h`. It is split
// into as many tasks as that pool has threads. This is a choice made here, not
// a property of the executor: a smaller number would also work, for example to
// run several sorts concurrently without oversubscribing the pool.
//
// NOTE 1: The sort blocks the calling thread until it is complete, so it must
// not be called from a thread of the global thread pool itself, or it could
// deadlock against the pool. It isn't: the only caller that matters is
// `BlockSorter::operator()` below, which runs either on the dedicated
// background thread of
// `CompressedExternalIdTableBase::transformAndWriteBlock`, or in the thread
// that ends the input phase in
// `CompressedExternalIdTableBase::transformAndPushLastBlock`. The latter is
// the thread that consumes the sorted output, and a consumer is never a thread
// of the pool: the ranges that the output is passed through (see
// `ad_utility::uniqueBlockView` and `util/views/AsyncTransformView.h`) block
// their consumer and therefore must not be consumed from such a thread
// themselves.
//
// NOTE 2: The same holds for a thread that merely WAITS for the sort. The sink
// of `asyncPushBlock` (see `setAsyncPushExecutor`) runs on a strand of the
// executor of `setMergeExecutor` and blocks in `waitForFuture` until the
// previous block is sorted and written. If that executor is the global pool,
// each such sorter occupies one thread of the pool while it waits. With as many
// sorters as the pool has threads (a single sorter with `-j 1`), no thread is
// left to run the sort and the process deadlocks. So before `asyncPushBlock` is
// used with the global executor, either the sink must not block on the pool,
// or the sort has to become non-blocking (see `blockIndirectSortAsync`). This
// does not hold for the `RowMajorBlockSorter`, which cannot deadlock this way,
// see NOTE 1 there.
//
// The sort can be cancelled via the `cancellationHandle`.
//
// If `inCallingThread` is `true`, then the sort runs completely in the calling
// thread instead, without using the global thread pool. Then none of the above
// restrictions applies, see
// `CompressedExternalIdTableSorter::setDoAllWorkInCallingThread`.
template <typename Range, typename Comparator>
void sortBlockRange(
    Range& block, const Comparator& comparator,
    const ad_utility::SharedCancellationHandle& cancellationHandle,
    bool inCallingThread = false) {
  ad_utility::blockSort::blockIndirectSort(
      ql::ranges::subrange{std::begin(block), std::end(block)}, comparator,
      inCallingThread
          ? 1u
          : static_cast<uint32_t>(ad_utility::globalExecutorNumThreads()),
      ad_utility::globalExecutor(), cancellationHandle);
}

// The implementation of sorting a single block, see `sortBlockRange` above.
template <typename Comparator>
struct BlockSorter {
  [[no_unique_address]] Comparator comparator_{};
  ad_utility::SharedCancellationHandle cancellationHandle_;
  // See the `inCallingThread` argument of `sortBlockRange`.
  bool inCallingThread_ = false;
  template <typename T>
  void operator()(T& block) {
    sortBlockRange(block, comparator_, cancellationHandle_, inCallingThread_);
  }
};
// Deduction guide for the implicit aggregate initialization (its "constructor")
// in the aggregate above. Is actually not needed in C++20, but GCC 11 requires
// it.
template <typename Comparator>
BlockSorter(Comparator,
            ad_utility::SharedCancellationHandle) -> BlockSorter<Comparator>;

// The block transformation of a `CompressedExternalIdTableSorter` whose
// `Comparator` compares some columns lexicographically (see
// `rowMajorSort::hasRowMajorKeyColumns`): it sorts each block via the much
// faster `rowMajorSort::sortIdTable` instead of via the `Comparator` itself
// (see `BlockSorterFor` below).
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
// NOTE 1: Unlike `sortBlockRange`, the sort cannot deadlock against the
// executor, even if all of its threads are blocked (for example, by the sinks
// of `asyncPushBlock`, which wait for this sort): all the parallel parts of
// `sortIdTable` run their tasks also in the calling thread and wait only for
// the threads of the executor that have actually started (see
// `runIndexedTasksOnExecutor`). Then the sort is merely serial.
//
// NOTE 2: The `operator()` is never called concurrently: it runs either on the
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
  RowMajorBlockSorter(const Comparator&,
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

// EXPERIMENTAL: The block transformation of a `CompressedExternalIdTableSorter`
// whose `Comparator` compares some columns lexicographically by their bits
// (see `rowMajorSort::hasRowMajorKeyColumns`), and whose blocks are stored as
// rows (see `RowMajorBlock`): it sorts the rows of a block in place.
//
// Compared to the `RowMajorBlockSorter` above, which gathers the keys of a
// column-major block into rows, sorts them, and scatters them back, this
// needs no additional memory (so the blocks of the sorter are about twice as
// large for the same memory limit) and no additional passes over the block.
//
// The sort runs in parallel (via IPS⁴o) on the merge executor of the sorter
// with its merge parallelism, see `setParallelism`. Like the
// `RowMajorBlockSorter`, it cannot deadlock against that executor, because the
// calling thread sorts together with those threads of the executor that
// actually join it (see `ips4oOnExecutor::ExecutorThreadPool`).
template <typename Comparator>
class RowMajorInPlaceBlockSorter {
  static_assert(rowMajorSort::hasRowMajorKeyColumns<Comparator>);
  static constexpr size_t numKeys = Comparator::rowMajorKeyColumns.size();

 public:
  // The type of the blocks of a sorter with this transformation.
  using Block = RowMajorBlock;

  ad_utility::SharedCancellationHandle cancellationHandle_;
  // If `true`, the sort runs serially in the calling thread, see the
  // `inCallingThread` argument of `sortBlockRange`.
  bool inCallingThread_ = false;

 private:
  rowMajorSort::Parallelism parallelism_{};

 public:
  // Construct from the arguments of the generic `BlockSorter`.
  RowMajorInPlaceBlockSorter(
      const Comparator&,
      ad_utility::SharedCancellationHandle cancellationHandle)
      : cancellationHandle_{std::move(cancellationHandle)} {}

  // Return an empty block for a sorter with `numColumns` columns.
  static Block makeBlock(size_t numColumns, Block::Allocator allocator) {
    return Block{numColumns, Comparator::rowMajorKeyColumns,
                 std::move(allocator)};
  }

  // Sort the `block`. Throw a `CancellationException` if the
  // `cancellationHandle_` is cancelled during the sort.
  void operator()(Block& block) {
    block.template sort<numKeys>(
        inCallingThread_ ? rowMajorSort::Parallelism{} : parallelism_,
        cancellationHandle_);
  }

  // EXPERIMENTAL: Sort the parts of the `block` that the `boundaries` define
  // separately, see `RowMajorBlock::sortParts`.
  void sortParts(Block& block, const std::vector<size_t>& boundaries) {
    block.template sortParts<numKeys>(parallelism_, cancellationHandle_,
                                      boundaries);
  }

  // Let the following sorts run on the `executor` with `numThreads` threads.
  void setParallelism(ql::any_io_executor executor, size_t numThreads) {
    parallelism_ = rowMajorSort::Parallelism{std::move(executor), numThreads};
  }

  // The parallelism of the sort, which is also used for the conversion of a
  // single block to an `IdTable`.
  const rowMajorSort::Parallelism& parallelism() const {
    static const rowMajorSort::Parallelism serial{};
    return inCallingThread_ ? serial : parallelism_;
  }
};

// The block transformation of a `CompressedExternalIdTableSorter` with the
// `Comparator`: the `RowMajorInPlaceBlockSorter` if the `Comparator` supports
// it (see `rowMajorSort::hasRowMajorKeyColumns`), else the generic
// `BlockSorter`.
//
// NOTE: For experiments, the macro `QLEVER_SORTER_KEY_ROWS` selects the
// `RowMajorBlockSorter` (which gathers the keys of a column-major block)
// instead, and `QLEVER_SORTER_COLUMN_MAJOR` the generic `BlockSorter` for all
// comparators.
#if defined(QLEVER_SORTER_COLUMN_MAJOR)
template <typename Comparator>
using BlockSorterFor = BlockSorter<Comparator>;
#elif defined(QLEVER_SORTER_KEY_ROWS)
template <typename Comparator>
using BlockSorterFor =
    std::conditional_t<rowMajorSort::hasRowMajorKeyColumns<Comparator>,
                       RowMajorBlockSorter<Comparator>,
                       BlockSorter<Comparator> >;
#else
template <typename Comparator>
using BlockSorterFor =
    std::conditional_t<rowMajorSort::hasRowMajorKeyColumns<Comparator>,
                       RowMajorInPlaceBlockSorter<Comparator>,
                       BlockSorter<Comparator> >;
#endif

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_IDTABLE_BLOCKSORTER_H
