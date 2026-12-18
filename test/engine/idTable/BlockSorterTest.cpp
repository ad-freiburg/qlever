// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <atomic>
#include <boost/asio/thread_pool.hpp>
#include <functional>
#include <memory>
#include <thread>
#include <type_traits>

#include "../../util/GTestHelpers.h"
#include "../../util/IdTableHelpers.h"
#include "backports/algorithm.h"
#include "engine/idTable/BlockSorter.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/rowMajorSort/CompareIds.h"
#include "engine/idTable/rowMajorSort/KeyRows.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/ExternalSortFunctors.h"
#include "util/CancellationHandle.h"
#include "util/SourceLocation.h"
#include "util/sampleSort/SampleSort.h"

using ad_utility::BlockSorter;
using ad_utility::BlockSorterFor;
using ad_utility::CancellationException;
using ad_utility::CancellationHandle;
using ad_utility::RowMajorBlockSorter;
using ad_utility::SharedCancellationHandle;
namespace hooks = ad_utility::compressedExternalIdTable;

namespace {

static constexpr size_t NUM_COLS = NumColumnsIndexBuilding;

// Record whether a function was called from a thread other than the one that
// called `start()`. This tells a serial sort from a parallel one.
struct ThreadRecorder {
  static inline std::thread::id callingThread_;
  static inline std::atomic<bool> otherThreadWasSeen_ = false;
  static void start() {
    callingThread_ = std::this_thread::get_id();
    otherThreadWasSeen_ = false;
  }
  static void record() {
    if (std::this_thread::get_id() != callingThread_) {
      otherThreadWasSeen_ = true;
    }
  }
};

// Like `SortByOSP`, but record the threads in which it is called. This is the
// comparator of the generic `BlockSorter`.
struct SortByOSPRecordingThreads {
  template <typename A, typename B>
  bool operator()(const A& a, const B& b) const {
    ThreadRecorder::record();
    return SortByOSP{}(a, b);
  }
};

// Like `CompareIdsByBits`, but record the threads in which it is called.
struct CompareIdsByBitsRecordingThreads {
  auto operator()(const Id& a, const Id& b) const {
    ThreadRecorder::record();
    return ad_utility::rowMajorSort::CompareIdsByBits{}(a, b);
  }
};

// Like `SortByOSP` (with the same `rowMajorKeyColumns`), but the
// `RowMajorBlockSorter` records the threads in which it compares.
struct SortByOSPRowMajorRecordingThreads : SortByOSP {
  using RowMajorCompareId = CompareIdsByBitsRecordingThreads;
};

SharedCancellationHandle makeHandle() {
  return std::make_shared<CancellationHandle<>>();
}

SharedCancellationHandle makeCancelledHandle() {
  auto handle = makeHandle();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  return handle;
}

// Expect that the `result` is the `input`, sorted by the `comparator`. The
// sorts need not be stable, so rows that are equal for the `comparator` may be
// in any order: compare the sorted `result` and a permutation of the `input`.
template <typename Table, typename Comparator>
void expectSortedPermutation(
    const Table& result, const IdTable& input, const Comparator& comparator,
    ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  EXPECT_TRUE(ql::ranges::is_sorted(result, comparator));
  auto sortedResult = result.clone().toDynamic();
  auto sortedInput = input.clone();
  ql::ranges::sort(sortedResult, SortText{});
  ql::ranges::sort(sortedInput, SortText{});
  EXPECT_EQ(sortedResult, sortedInput);
}

}  // namespace

// Test that `BlockSorterFor` picks the `RowMajorBlockSorter` exactly for the
// comparators with row-major key columns, and which of the optional hooks of
// `CompressedExternalIdTableBase` the two block sorters have.
TEST(BlockSorter, blockSorterForAndHooks) {
#if defined(QLEVER_SORTER_KEY_ROWS)
  static_assert(std::is_same_v<BlockSorterFor<SortByOSP>,
                               RowMajorBlockSorter<SortByOSP>>);
  static_assert(std::is_same_v<BlockSorterFor<SortByPSONoGraphColumn>,
                               RowMajorBlockSorter<SortByPSONoGraphColumn>>);
#elif !defined(QLEVER_SORTER_COLUMN_MAJOR)
  static_assert(
      std::is_same_v<BlockSorterFor<SortByOSP>,
                     ad_utility::RowMajorInPlaceBlockSorter<SortByOSP>>);
  static_assert(
      std::is_same_v<
          BlockSorterFor<SortByPSONoGraphColumn>,
          ad_utility::RowMajorInPlaceBlockSorter<SortByPSONoGraphColumn>>);
#endif
  static_assert(
      std::is_same_v<BlockSorterFor<SortText>, BlockSorter<SortText>>);
  static_assert(
      std::is_same_v<BlockSorterFor<std::less<>>, BlockSorter<std::less<>>>);

  using RowMajor = RowMajorBlockSorter<SortByOSP>;
  static_assert(hooks::HasReleaseBuffers<RowMajor>);
  static_assert(hooks::HasSortBytesPerRow<RowMajor>);
  static_assert(hooks::HasSetParallelism<RowMajor>);
  using Generic = BlockSorter<SortText>;
  static_assert(!hooks::HasReleaseBuffers<Generic>);
  static_assert(!hooks::HasSortBytesPerRow<Generic>);
  static_assert(!hooks::HasSetParallelism<Generic>);
}

// Test that the generic `BlockSorter` sorts blocks of different sizes, both of
// a static and of a dynamic `IdTable`, on the global executor, and serially in
// the calling thread with `inCallingThread_`.
TEST(BlockSorter, genericBlockSorterSorts) {
  using Comp = SortByOSPRecordingThreads;
  for (size_t numRows : {0u, 1u, 1000u, 20'000u}) {
    for (bool inCallingThread : {false, true}) {
      IdTable input = createRandomlyFilledIdTable(numRows, NUM_COLS);
      BlockSorter<Comp> sorter{Comp{}, makeHandle()};
      sorter.inCallingThread_ = inCallingThread;

      ThreadRecorder::start();
      IdTable dynamicBlock = input.clone();
      sorter(dynamicBlock);
      expectSortedPermutation(dynamicBlock, input, SortByOSP{});
      if (inCallingThread) {
        EXPECT_FALSE(ThreadRecorder::otherThreadWasSeen_);
      }

      ThreadRecorder::start();
      auto staticBlock = input.clone().toStatic<NUM_COLS>();
      sorter(staticBlock);
      expectSortedPermutation(staticBlock, input, SortByOSP{});
      if (inCallingThread) {
        EXPECT_FALSE(ThreadRecorder::otherThreadWasSeen_);
      }
    }
  }
}

// Test that the `RowMajorBlockSorter` sorts blocks of different sizes, with
// and without a payload column (that is not a key), serially by default, in
// parallel on the executor of `setParallelism`, and serially again with
// `inCallingThread_`, whatever its `setParallelism`.
TEST(BlockSorter, rowMajorBlockSorterSorts) {
  using Comp = SortByOSPRowMajorRecordingThreads;
  boost::asio::thread_pool pool{4};
  for (size_t numCols : {NUM_COLS, NUM_COLS + 1}) {
    for (size_t numRows : {0u, 1u, 1000u, 50'000u}) {
      IdTable input = createRandomlyFilledIdTable(numRows, numCols);
      RowMajorBlockSorter<Comp> sorter{Comp{}, makeHandle()};
      // Sort a copy of the `input`, check the result, and return whether a
      // thread other than the calling thread took part in the sort.
      auto sortAndCheck = [&]() {
        ThreadRecorder::start();
        IdTable block = input.clone();
        sorter(block);
        expectSortedPermutation(block, input, SortByOSP{});
        return ThreadRecorder::otherThreadWasSeen_.load();
      };

      // Without `setParallelism`, the sort is serial.
      EXPECT_FALSE(sortAndCheck());

      // With `setParallelism`, the sort of a large block is parallel (small
      // blocks are still sorted serially, see
      // `sampleSort::numThreadsForNumRows`).
      //
      // NOTE: On a busy machine, the calling thread may have done all the work
      // before another thread starts, so try again in that case.
      sorter.setParallelism(pool.get_executor(), 4);
      bool otherThreadWasSeen = sortAndCheck();
      if (numRows >= 50'000) {
        for (size_t i = 0; i < 1000 && !otherThreadWasSeen; ++i) {
          otherThreadWasSeen = sortAndCheck();
        }
        EXPECT_TRUE(otherThreadWasSeen);
      }

      // With `inCallingThread_`, the sort is serial again.
      sorter.inCallingThread_ = true;
      EXPECT_FALSE(sortAndCheck());

      // A static `IdTable` is also supported.
      if (numCols == NUM_COLS) {
        auto staticBlock = input.clone().toStatic<NUM_COLS>();
        sorter(staticBlock);
        expectSortedPermutation(staticBlock, input, SortByOSP{});
      }
    }
  }
  pool.join();
}

// Test that both block sorters throw a `CancellationException` if their
// cancellation handle is cancelled, and that the `RowMajorBlockSorter` then
// leaves the block unchanged.
TEST(BlockSorter, cancellation) {
  IdTable input = createRandomlyFilledIdTable(20'000, NUM_COLS);

  boost::asio::thread_pool pool{4};
  for (bool parallel : {false, true}) {
    RowMajorBlockSorter<SortByOSP> sorter{SortByOSP{}, makeCancelledHandle()};
    if (parallel) {
      sorter.setParallelism(pool.get_executor(), 4);
    }
    IdTable block = input.clone();
    EXPECT_THROW(sorter(block), CancellationException);
    EXPECT_EQ(block, input);
  }
  pool.join();

  // The generic sort can only be cancelled if it is not built in the reduced
  // C++17 mode, see `blockIndirectSort`.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  BlockSorter<SortByOSP> sorter{SortByOSP{}, makeCancelledHandle()};
  IdTable block = input.clone();
  EXPECT_THROW(sorter(block), CancellationException);
#endif
}

// Test that the `RowMajorBlockSorter` keeps the buffers of its sort for the
// next block (at least the key rows) and frees them in `releaseBuffers`, after
// which it still sorts correctly.
TEST(BlockSorter, rowMajorBlockSorterBuffers) {
  constexpr size_t numRows = 1000;
  IdTable input = createRandomlyFilledIdTable(numRows, NUM_COLS);
  RowMajorBlockSorter<SortByOSP> sorter{SortByOSP{}, makeHandle()};
  EXPECT_EQ(sorter.bufferBytes(), 0u);

  for ([[maybe_unused]] size_t i : {0, 1}) {
    IdTable block = input.clone();
    sorter(block);
    expectSortedPermutation(block, input, SortByOSP{});
    EXPECT_GE(sorter.bufferBytes(),
              numRows * SortByOSP::rowMajorKeyColumns.size() * sizeof(Id));
    sorter.releaseBuffers();
    EXPECT_EQ(sorter.bufferBytes(), 0u);
  }
}

// Test the memory per row that the sorts of the blocks need in addition to the
// blocks: for the row-major sort of the triples with their graph two key rows
// (of the four keys) and the bucket index per row, and nothing for the generic
// sort. The sizes are computed from the types, because they depend on
// `sizeof(Id)` (see `USE_SPLIT_LAYOUT`) and on whether `[[no_unique_address]]`
// is honored (see `KeyRow`).
TEST(BlockSorter, sortBytesPerRow) {
  using ad_utility::rowMajorSort::KeyRow;
  using ad_utility::sampleSort::BucketIndex;
  static_assert(NUM_COLS == 4);
  static_assert(sizeof(KeyRow<4, false>) >= 4 * sizeof(Id));
  using RowMajor = RowMajorBlockSorter<SortByOSP>;
  const size_t expected = 2 * sizeof(KeyRow<4, false>) + sizeof(BucketIndex);
  EXPECT_EQ(RowMajor::sortBytesPerRow(NUM_COLS), expected);
  EXPECT_EQ(hooks::transformationBytesPerRow<RowMajor>(NUM_COLS), expected);

  // With a payload column, the key rows also carry the index of the row, and
  // the payload is permuted through the second one.
  static_assert(sizeof(KeyRow<4, true>) > sizeof(KeyRow<4, false>));
  EXPECT_EQ(RowMajor::sortBytesPerRow(NUM_COLS + 1),
            2 * sizeof(KeyRow<4, true>) + sizeof(BucketIndex));

  EXPECT_EQ(
      hooks::transformationBytesPerRow<BlockSorter<std::less<>>>(NUM_COLS), 0u);
}
