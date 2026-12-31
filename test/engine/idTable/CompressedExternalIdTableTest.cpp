// Copyright 2023 - 2025 The QLever Authors, in particular:
//
// 2023 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <future>
#include <tuple>

#include "../../util/AllocatorTestHelpers.h"
#include "../../util/GTestHelpers.h"
#include "../../util/IdTableHelpers.h"
#include "../../util/IndexTestHelpers.h"
#include "../../util/ParallelBlockMergeTestHelpers.h"
#include "../../util/TestException.h"
#include "./AsyncPushTestHelpers.h"
#include "backports/filesystem.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/ExternalSortFunctors.h"
#include "util/ConstexprUtils.h"
#include "util/Views.h"
#include "util/jthread.h"

namespace net = boost::asio;

using ad_utility::source_location;
using ad_utility::compressedExternalIdTable::blocksizeForMemory;
using ad_utility::compressedExternalIdTable::memoryForBlocksize;
using namespace ad_utility::memory_literals;

using ad_utility::testing::setIgnoreMemoryLimit;

namespace {

static constexpr size_t NUM_COLS = NumColumnsIndexBuilding;

// From a `generator` that yields  `IdTable`s, create a single `IdTable` that is
// the concatenation of all the yielded tables.
auto idTableFromBlockGenerator = [](auto& generator) -> CopyableIdTable<0> {
  CopyableIdTable<0> result(ad_utility::testing::makeAllocator());
  for (const auto& blockStatic : generator) {
    auto block = blockStatic.clone().toDynamic();
    if (result.empty()) {
      result.setNumColumns(block.numColumns());
    } else {
      AD_CORRECTNESS_CHECK(result.numColumns() == block.numColumns());
    }
    size_t numColumns = result.numColumns();
    size_t size = result.size();
    result.resize(result.size() + block.size());
    for (auto i : ql::views::iota(0U, numColumns)) {
      decltype(auto) blockCol = block.getColumn(i);
      decltype(auto) resultCol = result.getColumn(i);
      ql::ranges::copy(blockCol, resultCol.begin() + size);
    }
  }
  return result;
};

// From a generator that generates rows of an `IdTable`, create an `IdTable`.
// The number of static and dynamic columns has to be specified (see `IdTable.h`
// for details).
template <size_t NumStaticColumns>
auto idTableFromRowGenerator = [](auto&& generator, size_t numColumns) {
  return ::ranges::to<CopyableIdTable<NumStaticColumns>>(
      AD_FWD(generator), numColumns, ad_utility::testing::makeAllocator());
};
}  // namespace

TEST(CompressedExternalIdTable, compressedExternalIdTableWriter) {
  using namespace ad_utility::memory_literals;

  auto runTestForBlockSize = [](ad_utility::MemorySize memoryToUse,
                                ad_utility::source_location l =
                                    AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    std::string filename = "idTableCompressedWriter.compressedWriterTest.dat";
    ad_utility::CompressedExternalIdTableWriter writer{
        filename, 3, ad_utility::testing::makeAllocator(), memoryToUse};
    std::vector<CopyableIdTable<0>> tables;
    tables.push_back(makeIdTableFromVector({{2, 4, 7}, {3, 6, 8}, {4, 3, 2}}));
    tables.push_back(
        makeIdTableFromVector({{2, 3, 7}, {3, 6, 8}, {4, 2, 123}}));
    tables.push_back(makeIdTableFromVector({{0, 4, 7}}));

    for (const auto& table : tables) {
      writer.writeIdTable(table);
    }

    auto generators = writer.getAllGenerators();
    ASSERT_EQ(generators.size(), tables.size());

    using namespace ::testing;
    std::vector<CopyableIdTable<0>> result;
    auto tr = ql::ranges::transform_view(generators, idTableFromBlockGenerator);
    ql::ranges::copy(tr, std::back_inserter(result));
    EXPECT_THAT(result, ElementsAreArray(tables));
  };
  // With one `Id` per block, the first and second IdTable are split up into
  // multiple blocks.
  runTestForBlockSize(ad_utility::MemorySize::bytes(BYTES_PER_ID_COLUMN_ENTRY));
  // With six `Id`s per block, each IdTable (at most three rows) is stored in
  // a single block.
  runTestForBlockSize(
      ad_utility::MemorySize::bytes(6 * BYTES_PER_ID_COLUMN_ENTRY));
}

template <size_t NumStaticColumns>
void testExternalSorterImpl(
    size_t numDynamicColumns, size_t numRows,
    ad_utility::MemorySize memoryToUse, bool mergeMultipleTimes,
    std::optional<size_t> mergeParallelism = std::nullopt,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto tr = generateLocationTrace(l);
  // NOTE: The filename has to be derived from the name of the currently running
  // test, because `ctest` runs the individual tests as concurrent processes in
  // the same directory. A hardcoded name would make the tests that use this
  // helper overwrite each other's sorter file.
  std::string filename = gtestCurrentTestName() + ".testExternalSorter.dat";
  // NOTE: The sorter deletes its file in its destructor, so this only matters
  // if the sorter is never destroyed, and is silent otherwise.
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  using namespace ad_utility::memory_literals;

  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  // NOTE: The pool is only created if it is really needed, because a
  // `parallelism` of one never touches the executor at all. It is declared
  // before the `writer`, which holds a strand on the executor of the pool (see
  // `setMergeExecutor`) and hence has to be destroyed first.
  std::optional<net::thread_pool> pool;
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NumStaticColumns>
      writer{filename, numDynamicColumns, memoryToUse,
             ad_utility::testing::makeAllocator(), 5_kB};
  if (mergeParallelism.has_value()) {
    pool.emplace(mergeParallelism.value());
    writer.setMergeExecutor(pool->get_executor(), mergeParallelism.value());
  }

  for (size_t i = 0; i < 2; ++i) {
    CopyableIdTable<NumStaticColumns> randomTable =
        createRandomlyFilledIdTable(numRows, numDynamicColumns)
            .toStatic<NumStaticColumns>();

    for (const auto& row : randomTable) {
      writer.push(row);
    }

    ql::ranges::sort(randomTable, SortByOSP{});

    if (mergeMultipleTimes) {
      writer.moveResultOnMerge() = false;
    }

    auto testMultipleTimesImpl = [&](auto k) {
      // Also test the case that the blocksize does not exactly divides the
      // number of inputs.
      auto blocksize = k == 1 ? 1 : 17;
      using namespace ::testing;
      auto generator = [&]() {
        if constexpr (k == 0) {
          // Also check that we don't accidentally get empty blocks yielded,
          // which would be unexpected.
          auto checkNonEmpty = [](auto&& idTable) -> decltype(auto) {
            EXPECT_FALSE(idTable.empty());
            return AD_FWD(idTable);
          };
          return ql::views::join(writer.getSortedBlocks(blocksize) |
                                 ql::views::transform(checkNonEmpty));
        } else {
          return writer.sortedView();
        }
      };
      if (mergeMultipleTimes || k == 0) {
        auto result = idTableFromRowGenerator<NumStaticColumns>(
            generator(), numDynamicColumns);
        ASSERT_THAT(result, ::testing::ElementsAreArray(randomTable))
            << "k = " << k;
      } else {
        EXPECT_ANY_THROW((idTableFromRowGenerator<NumStaticColumns>(
            generator(), numDynamicColumns)));
      }
      // We cannot access or change this value after the first merge.
      EXPECT_ANY_THROW(writer.moveResultOnMerge());
    };
    ad_utility::ConstexprForLoopVi(std::make_index_sequence<5>(),
                                   testMultipleTimesImpl);
    writer.clear();
  }
};

template <size_t NumStaticColumns>
void testExternalSorter(size_t numDynamicColumns, size_t numRows,
                        ad_utility::MemorySize memoryToUse,
                        std::optional<size_t> mergeParallelism = std::nullopt,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
  testExternalSorterImpl<NumStaticColumns>(
      numDynamicColumns, numRows, memoryToUse, true, mergeParallelism, l);
  testExternalSorterImpl<NumStaticColumns>(
      numDynamicColumns, numRows, memoryToUse, false, mergeParallelism, l);
}

// Test for static (`<NUM_COLS>) and dynamic (`<0>`) tables. The second
// argument to `testExternalSorter` is the number of rows, the third argument
// is the memory limit for the sorter.
TEST(CompressedExternalIdTable, sorterRandomInputs) {
  using namespace ad_utility::memory_literals;
  testExternalSorter<NUM_COLS>(NUM_COLS, 10'000, 10_kB);
  testExternalSorter<NUM_COLS>(NUM_COLS, 1000, 1_MB);
  testExternalSorter<NUM_COLS>(NUM_COLS, 0, 1_MB);

  testExternalSorter<0>(NUM_COLS, 10'000, 10_kB);
  testExternalSorter<0>(NUM_COLS, 1000, 1_MB);
  testExternalSorter<0>(NUM_COLS, 0, 1_MB);
}

// Test that destroying the sorter while an async block-sorting task is still
// running does not cause a use-after-free (caught by ASAN). This used to be a
// bug, which was fixed by calling `waitForFuture()` in the destructor of
// `CompressedExternalIdTableSorter`.
TEST(CompressedExternalIdTable, stillSortingOnDestruction) {
  struct SlowDummySorter : SortByOSP {
    std::vector<size_t> data_ = {1, 2, 3};
    std::shared_ptr<std::atomic<bool>> sleptOnce_ =
        std::make_shared<std::atomic<bool>>(false);
    SlowDummySorter() = default;
    SlowDummySorter(const SlowDummySorter& other)
        : SortByOSP(other), data_(other.data_), sleptOnce_(other.sleptOnce_) {
      if (!sleptOnce_->exchange(true)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      [[maybe_unused]] volatile auto x = other.data_[0];
    }
  };
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  ad_utility::CompressedExternalIdTableSorter<SlowDummySorter, 0> sorter{
      "stillSortingOnDestruction.dat", NUM_COLS, 10_kB,
      ad_utility::testing::makeAllocator()};
  // With 10 kB memory and NUM_COLS (4) columns, blocksize = 10000 / (4*8*2)
  // = 156 rows. Push enough to trigger exactly one `pushBlock`.
  auto table = createRandomlyFilledIdTable(200, NUM_COLS);
  for (const auto& row : table) {
    sorter.push(row);
  }
}

TEST(CompressedExternalIdTable, sorterMemoryLimit) {
  std::string filename = "idTableCompressedSorter.memoryLimit.dat";

  // only 100 bytes of memory, not sufficient for merging
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(false);
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> writer{
      filename, NUM_COLS, 100_B, ad_utility::testing::makeAllocator()};

  CopyableIdTable<0> randomTable = createRandomlyFilledIdTable(100, NUM_COLS);

  // Pushing always works
  for (const auto& row : randomTable) {
    writer.push(row);
  }

  auto generator = [&writer]() { return writer.sortedView(); };
  AD_EXPECT_THROW_WITH_MESSAGE(
      (idTableFromRowGenerator<0>(generator(), NUM_COLS)),
      ::testing::ContainsRegex("Insufficient memory"));
}

// Test that the sorter can be cancelled via its cancellation handle, both
// while the rows are pushed (the sorts of the blocks) and in the merge phase.
TEST(CompressedExternalIdTable, sorterIsCancellable) {
  auto test = [](bool cancelBeforePushing) {
    // A sorter whose memory limit makes the 1000 rows blocks of 15 rows.
    std::string filename = gtestCurrentTestName();
    auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
        filename,
        NUM_COLS,
        memoryForBlocksize(
            15, NUM_COLS,
            ad_utility::RowMajorBlockSorter<SortByOSP>::sortBytesPerRow(
                NUM_COLS)),
        ad_utility::testing::makeAllocator(),
        ad_utility::DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
        {},
        handle};
    CopyableIdTable<0> randomTable =
        createRandomlyFilledIdTable(1000, NUM_COLS);

    // Push all rows and consume the sorted result, cancelling before the merge
    // phase unless the handle was already cancelled before pushing.
    auto pushAndSort = [&]() {
      for (const auto& row : randomTable) {
        sorter.push(row);
      }
      if (!cancelBeforePushing) {
        handle->cancel(ad_utility::CancellationState::MANUAL);
      }
      std::ignore = idTableFromRowGenerator<0>(sorter.sortedView(), NUM_COLS);
    };

    // Either way, the cancellation surfaces as a `CancellationException`.
    if (cancelBeforePushing) {
      handle->cancel(ad_utility::CancellationState::MANUAL);
    }
    EXPECT_THROW(pushAndSort(), ad_utility::CancellationException);
  };
  test(true);
  test(false);
}

// Test that the cancellation handle of the sorter must not be `nullptr`.
TEST(CompressedExternalIdTable, sorterRequiresCancellationHandle) {
  auto makeSorter = []() {
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
        gtestCurrentTestName(),
        NUM_COLS,
        1_kB,
        ad_utility::testing::makeAllocator(),
        ad_utility::DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
        {},
        nullptr};
  };
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeSorter(), ::testing::HasSubstr("cancellationHandle_ != nullptr"));
}

// Test corner case: pushing exactly blockSize rows leaves currentBlock_ empty.
TEST(CompressedExternalIdTable, cornerCasesEmptyBlocks) {
  // Create `CompressedExternalIdTable` with a block size of exactly 10 rows.
  size_t blockSize = 10;
  std::string filename = "idTableCompressedSorter.cornerCases.dat";
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  ad_utility::CompressedExternalIdTable<0> writer{
      filename, NUM_COLS, memoryForBlocksize(blockSize, NUM_COLS),
      ad_utility::testing::makeAllocator()};

  // Push exactly 10 rows. After the 10th row, one full block is written and
  // `currentBlock_` becomes empty. When `getRows()` is later called, it will
  // call `pushBlock()` with this empty block, which must be handled correctly
  // (the empty block is detected and skipped, and a dummy future is created to
  // maintain invariants). This corner case failed in an earlier version.
  CopyableIdTable<0> randomTable =
      createRandomlyFilledIdTable(blockSize, NUM_COLS);
  for (const auto& row : randomTable) {
    writer.push(row);
  }

  // Check that no failure occurs and the result is as expected.
  auto generator = writer.getRows();
  auto result = idTableFromRowGenerator<0>(generator, NUM_COLS);
  EXPECT_EQ(result.size(), randomTable.size());
}

template <size_t NumStaticColumns>
void testExternalCompressor(size_t numDynamicColumns, size_t numRows,
                            ad_utility::MemorySize memoryToUse) {
  std::string filename = "idTableCompressedSorter.testExternalCompressor.dat";
  using namespace ad_utility::memory_literals;

  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  ad_utility::CompressedExternalIdTable<NumStaticColumns> writer{
      filename, numDynamicColumns, memoryToUse,
      ad_utility::testing::makeAllocator(), 5_kB};

  for (size_t i = 0; i < 2; ++i) {
    CopyableIdTable<NumStaticColumns> randomTable =
        createRandomlyFilledIdTable(numRows, numDynamicColumns)
            .toStatic<NumStaticColumns>();

    for (const auto& row : randomTable) {
      writer.push(row);
    }

    auto generator = writer.getRows();

    using namespace ::testing;
    auto result =
        idTableFromRowGenerator<NumStaticColumns>(generator, numDynamicColumns);
    ASSERT_THAT(result, Eq(randomTable));
    writer.clear();
  }
}

TEST(CompressedExternalIdTable, compressorRandomInput) {
  using namespace ad_utility::memory_literals;
  // Test for dynamic (<0>) and static(<3>) tables.
  // Test the case that there are multiple blocks to merge (many rows but a low
  // memory limit), but also the case that there is only a single block (few
  // rows with a sufficiently large memory limit).
  testExternalCompressor<0>(3, 10'000, 10_kB);
  testExternalCompressor<0>(3, 1000, 1_MB);
  testExternalCompressor<3>(3, 10'000, 10_kB);
  testExternalCompressor<3>(3, 1000, 1_MB);
}

TEST(CompressedExternalIdTable, exceptionsWhenWritingWhileIterating) {
  std::string filename = "idTableCompressor.exceptionsWhenWritingTest.dat";
  using namespace ad_utility::memory_literals;

  ad_utility::CompressedExternalIdTable<3> writer{
      filename, 3, 10_B, ad_utility::testing::makeAllocator()};

  CopyableIdTable<3> randomTable =
      createRandomlyFilledIdTable(1000, 3).toStatic<3>();

  auto pushAll = [&randomTable, &writer] {
    for (const auto& row : randomTable) {
      writer.push(row);
    }
  };
  ASSERT_NO_THROW(pushAll());

  auto generator = writer.getRows();
  // We have obtained a generator, but have not yet started it, but pushing is
  // already disabled to make the two-phase interface more consistent.

  AD_EXPECT_THROW_WITH_MESSAGE(
      pushAll(), ::testing::ContainsRegex("currently being iterated"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      writer.clear(), ::testing::ContainsRegex("currently being iterated"));

  auto it = generator.begin();
  AD_EXPECT_THROW_WITH_MESSAGE(
      pushAll(), ::testing::ContainsRegex("currently being iterated"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      writer.clear(), ::testing::ContainsRegex("currently being iterated"));

  for (; it != generator.end(); ++it) {
  }

  // All generators have ended, we should be able to push and clear.
  ASSERT_NO_THROW(pushAll());
  ASSERT_NO_THROW(writer.clear());
}

TEST(CompressedExternalIdTable, WrongNumberOfColsWhenPushing) {
  std::string filename = "idTableCompressor.wrongNumCols.dat";
  using namespace ad_utility::memory_literals;
  auto alloc = ad_utility::testing::makeAllocator();

  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> writer{
      filename, NUM_COLS, 10_B, alloc};
  ad_utility::CompressedExternalIdTableSorterTypeErased& erased = writer;
  IdTableStatic<0> t1{NUM_COLS, alloc};
  EXPECT_NO_THROW(erased.pushBlock(t1));
  EXPECT_NO_THROW(t1.setNumColumns(NUM_COLS + 1));
  EXPECT_ANY_THROW(erased.pushBlock(t1));

  // Also test `pushBlock` with an `IdTableView<0>`.
  IdTableStatic<0> t2{NUM_COLS, alloc};
  IdTableView<0> v2 = t2.asStaticView<0>();
  EXPECT_NO_THROW(erased.pushBlock(v2));
  IdTableStatic<0> t3{NUM_COLS + 1, alloc};
  IdTableView<0> v3 = t3.asStaticView<0>();
  EXPECT_ANY_THROW(erased.pushBlock(v3));
}

// Test that data pushed via both `pushBlock` overloads appears correctly in the
// sorted output.
TEST(CompressedExternalIdTable, pushBlockProducesCorrectSortedOutput) {
  std::string filename = gtestCurrentTestName();
  using namespace ad_utility::memory_literals;
  auto alloc = ad_utility::testing::makeAllocator();

  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> writer{
      filename, NUM_COLS, 1_MB, alloc};
  ad_utility::CompressedExternalIdTableSorterTypeErased& erased = writer;

  // Create two blocks of random data.
  IdTable block1 = createRandomlyFilledIdTable(30, NUM_COLS);
  IdTable block2 = createRandomlyFilledIdTable(30, NUM_COLS);

  // Build the expected result: all rows from both blocks sorted by OSP.
  CopyableIdTable<0> expected(NUM_COLS, alloc);
  for (const auto& row : block1) {
    expected.push_back(row);
  }
  for (const auto& row : block2) {
    expected.push_back(row);
  }
  ql::ranges::sort(expected, SortByOSP{});

  // Push via `IdTableStatic<0>` (first overload) and `IdTableView<0>` (second).
  erased.pushBlock(block1);
  IdTableView<0> view2 = block2.asStaticView<0>();
  erased.pushBlock(view2);

  // Collect the sorted output and verify it matches the expectation.
  auto generator = erased.getSortedOutput();
  auto result = idTableFromBlockGenerator(generator);

  using namespace ::testing;
  EXPECT_THAT(result, ElementsAreArray(expected));
}

namespace {
// A block transformation that records the address of the first column of each
// block that it is applied to, see the tests below.
struct RecordBuffer {
  std::shared_ptr<std::vector<const char*>> buffers_;
  void operator()(IdTableStatic<NUM_COLS>& block) const {
    buffers_->push_back(memoryOf(block.getColumn(0)));
  }
};

// A `CompressedExternalIdTableBase` that exposes the `asyncPushBlock` mode,
// which is otherwise only available via `CompressedExternalIdTableSorter`.
struct AsyncPushingTable
    : public ad_utility::CompressedExternalIdTableBase<NUM_COLS, RecordBuffer> {
  using Base =
      ad_utility::CompressedExternalIdTableBase<NUM_COLS, RecordBuffer>;
  using Base::Base;
  using Base::setAsyncPushExecutor;
  // Push the `table` via the `asyncPusher_` and wait for the push.
  void asyncPushAndWait(const IdTable& table) {
    this->asyncPusher_
        ->asyncPushBlock(asyncPushTestHelpers::viewOf(table), net::use_future)
        .get();
  }
};
}  // namespace

// Test that the input phase of a `CompressedExternalIdTableBase` only ever
// allocates two block buffers: the one that the `push` calls fill, and the one
// that the background thread transforms and writes. Each buffer that the
// background thread is done with becomes the next block that `push` fills, see
// `writeCurrentBlockAndRecycleBuffer`. The test records the buffer of each
// block that reaches the block transformation.
TEST(CompressedExternalIdTable, blockBuffersAreRecycled) {
  std::string filename = gtestCurrentTestName();
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);

  // The address of the first column of each block, in the order of the blocks.
  // The transformation runs on the single background thread, and each run
  // completes before the next block is handed over, so no lock is needed.
  auto buffers = std::make_shared<std::vector<const char*>>();

  // Push 20 blocks of exactly one block size each.
  constexpr size_t blockSize = 1000;
  constexpr size_t numBlocks = 20;
  {
    ad_utility::CompressedExternalIdTableBase<NUM_COLS, RecordBuffer> table{
        filename,
        NUM_COLS,
        memoryForBlocksize(blockSize, NUM_COLS),
        alloc,
        ad_utility::DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
        RecordBuffer{buffers}};
    // Keep further allocations of the size of a block column alive in between
    // the blocks, such that an implementation that allocates a fresh buffer
    // per block cannot get the address of an earlier buffer back by chance.
    std::vector<std::vector<Id>> blockers;
    auto block = createRandomlyFilledIdTable(blockSize, NUM_COLS);
    for ([[maybe_unused]] size_t i : ql::views::iota(size_t{0}, numBlocks)) {
      table.pushBlock(block);
      blockers.emplace_back(blockSize);
    }
  }

  // The destructor has waited for the last block, so all of them have been
  // recorded, and from the third block on each block reuses the buffer of the
  // block before its predecessor.
  ASSERT_EQ(buffers->size(), numBlocks);
  for (size_t i = 2; i < numBlocks; ++i) {
    EXPECT_EQ(buffers->at(i), buffers->at(i - 2)) << i;
  }
  EXPECT_NE(buffers->at(0), buffers->at(1));
}

// Test that the blocks of `asyncPushBlock` are recycled in the same way as the
// blocks of `pushBlock` (see the previous test): the sink of the
// `AsyncIdTablePusher` hands each complete block to the background thread and
// gets back the block of the previous background task, which becomes the next
// block that the pusher fills.
TEST(CompressedExternalIdTable, asyncPushBlockBuffersAreRecycled) {
  std::string filename = gtestCurrentTestName();
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  auto buffers = std::make_shared<std::vector<const char*>>();

  constexpr size_t blockSize = 1000;
  constexpr size_t numBlocks = 20;
  // The pool has to outlive the table, see `setAsyncPushExecutor`.
  net::thread_pool pool{2};
  {
    AsyncPushingTable table{filename,
                            NUM_COLS,
                            memoryForBlocksize(blockSize, NUM_COLS),
                            alloc,
                            ad_utility::DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
                            RecordBuffer{buffers}};
    table.setAsyncPushExecutor(pool.get_executor());
    // See the previous test for the purpose of the `blockers`.
    std::vector<std::vector<Id>> blockers;
    auto block = createRandomlyFilledIdTable(blockSize, NUM_COLS);
    for ([[maybe_unused]] size_t i : ad_utility::integerRange(numBlocks)) {
      table.asyncPushAndWait(block);
      blockers.emplace_back(blockSize);
    }
  }

  ASSERT_EQ(buffers->size(), numBlocks);
  for (size_t i = 2; i < numBlocks; ++i) {
    EXPECT_EQ(buffers->at(i), buffers->at(i - 2)) << i;
  }
  EXPECT_NE(buffers->at(0), buffers->at(1));
}

// Test that a sorter releases the buffers of the sorts of its blocks (see
// `RowMajorBlockSorter`) when its input phase ends (with several blocks, and
// with a single block that is sorted in the calling thread, also if
// `finishAndGetRunsInput` writes that block to disk) and when it is cleared.
// The buffers of the `RowMajorBlockSorter` itself are tested in
// `BlockSorterTest.cpp`.
TEST(CompressedExternalIdTable, sortBuffersAreReleasedAfterTheInputPhase) {
  std::string filename = gtestCurrentTestName();
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  constexpr size_t blockSize = 1000;
  using Sorter =
      ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS>;
  // The memory for a sorter with blocks of `n` rows, see
  // `RowMajorBlockSorter`.
  auto memoryForRows = [](size_t n) {
    return memoryForBlocksize(
        n, NUM_COLS,
        ad_utility::RowMajorBlockSorter<SortByOSP>::sortBytesPerRow(NUM_COLS));
  };
  auto block = createRandomlyFilledIdTable(blockSize, NUM_COLS);
  auto sortedSize = [](Sorter& sorter) {
    size_t numRows = 0;
    for (const auto& b : sorter.template getSortedBlocks<NUM_COLS>()) {
      numRows += b.numRows();
    }
    return numRows;
  };

  // Several blocks, sorted on the background thread.
  {
    Sorter sorter{filename, memoryForRows(blockSize), alloc};
    for ([[maybe_unused]] size_t i : ad_utility::integerRange(5u)) {
      sorter.pushBlock(block);
    }
    EXPECT_EQ(sortedSize(sorter), 5 * blockSize);
    EXPECT_EQ(sorter.sortBufferBytes(), 0u);
  }

  // A single block that is smaller than the block size, sorted in the calling
  // thread when the input phase ends.
  {
    Sorter sorter{filename, memoryForRows(2 * blockSize), alloc};
    sorter.pushBlock(block);
    EXPECT_EQ(sortedSize(sorter), blockSize);
    EXPECT_EQ(sorter.sortBufferBytes(), 0u);
  }

  // The same, but `finishAndGetRunsInput` writes the single block to disk, for
  // which it is sorted once more.
  {
    Sorter sorter{filename, memoryForRows(2 * blockSize), alloc};
    sorter.pushBlock(block);
    auto input = sorter.finishAndGetRunsInput();
    EXPECT_EQ(input.numRuns(), 1u);
    EXPECT_EQ(sorter.sortBufferBytes(), 0u);
  }

  // A sorter that is cleared during its input phase.
  {
    Sorter sorter{filename, memoryForRows(blockSize), alloc};
    for ([[maybe_unused]] size_t i : ad_utility::integerRange(3u)) {
      sorter.pushBlock(block);
    }
    sorter.clear();
    EXPECT_EQ(sorter.sortBufferBytes(), 0u);
  }
}

// `memoryForBlocksize` and `blocksizeForMemory` are inverses of each other, so
// the tests below can specify the number of rows per block instead of a memory
// limit.
// _____________________________________________________________________________
TEST(CompressedExternalIdTable, blocksizeAndMemoryAreInverses) {
  for (size_t numColumns : {1u, 2u, 3u, 7u}) {
    for (size_t blocksize : {1u, 2u, 6u, 1000u}) {
      for (size_t sortBytesPerRow : {0u, 65u}) {
        auto memory =
            memoryForBlocksize(blocksize, numColumns, sortBytesPerRow);
        EXPECT_EQ(blocksizeForMemory(memory, numColumns, sortBytesPerRow),
                  blocksize);
      }
    }
  }
}

namespace {
// The number of rows per block that results from the given uncompressed block
// size. The blocks are formed per column, hence the size of a single `Id`.
size_t rowsPerBlockFor(ad_utility::MemorySize blockSize) {
  return blockSize.getBytes() / BYTES_PER_ID_COLUMN_ENTRY;
}

// Write all the `tables` to the `writer` and then flush it, such that the
// written blocks can be read again.
void writeAndFlush(ad_utility::CompressedExternalIdTableWriter& writer,
                   const std::vector<CopyableIdTable<0>>& tables) {
  for (const auto& table : tables) {
    writer.writeIdTable(table);
  }
  writer.flush();
}

// Check that the block boundary metadata of the `writer` exactly matches the
// `tables` from which it was built.
void checkBlockMetadata(
    const ad_utility::CompressedExternalIdTableWriter& writer,
    const std::vector<CopyableIdTable<0>>& tables, size_t rowsPerBlock,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  ASSERT_EQ(writer.numIdTables(), tables.size());
  for (size_t i = 0; i < tables.size(); ++i) {
    const auto& table = tables.at(i);
    size_t expectedNumBlocks =
        (table.numRows() + rowsPerBlock - 1) / rowsPerBlock;
    ASSERT_EQ(writer.numBlocksOfIdTable(i), expectedNumBlocks);
    for (size_t b = 0; b < expectedNumBlocks; ++b) {
      size_t lower = b * rowsPerBlock;
      size_t upper = std::min(lower + rowsPerBlock, table.numRows());
      EXPECT_EQ(writer.numRowsInBlock(i, b), upper - lower);
      EXPECT_EQ(writer.firstRowOfBlock(i, b), table.at(lower));
      EXPECT_EQ(writer.lastRowOfBlock(i, b), table.at(upper - 1));
    }
  }
}

// Check that `readBlockOfIdTable` returns exactly the rows of the `tables` from
// which the `writer` was built.
void checkBlockContents(
    const ad_utility::CompressedExternalIdTableWriter& writer,
    const std::vector<CopyableIdTable<0>>& tables, size_t rowsPerBlock,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  ASSERT_EQ(writer.numIdTables(), tables.size());
  for (size_t i = 0; i < tables.size(); ++i) {
    const auto& table = tables.at(i);
    for (size_t b = 0; b < writer.numBlocksOfIdTable(i); ++b) {
      auto block = writer.readBlockOfIdTable(i, b);
      size_t lower = b * rowsPerBlock;
      size_t upper = std::min(lower + rowsPerBlock, table.numRows());
      ASSERT_EQ(block.numRows(), upper - lower);
      for (size_t row = 0; row < block.numRows(); ++row) {
        EXPECT_EQ(block.at(row), table.at(lower + row));
      }
    }
  }
}

// Three `IdTable`s with 3 columns each. The number of rows (6, 5, 1) is chosen
// such that it is both divisible and not divisible by the block sizes used in
// the tests below.
std::vector<CopyableIdTable<0>> testTables() {
  std::vector<CopyableIdTable<0>> tables;
  tables.push_back(makeIdTableFromVector(
      {{2, 4, 7}, {3, 6, 8}, {4, 3, 2}, {5, 1, 9}, {7, 0, 3}, {8, 8, 8}}));
  tables.push_back(makeIdTableFromVector(
      {{2, 3, 7}, {3, 6, 8}, {4, 2, 123}, {9, 9, 9}, {11, 0, 1}}));
  tables.push_back(makeIdTableFromVector({{0, 4, 7}}));
  return tables;
}
}  // namespace

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, blockBoundaryMetadata) {
  auto tables = testTables();
  // With 16 bytes per block we get 2 rows per block (divides the 6 rows of the
  // first table, but not the 5 rows of the second one). With 24 bytes we get 3
  // rows per block (divides the 6 rows, not the 5 rows). With 800 bytes each
  // table fits into a single block.
  for (auto blockSize : {16_B, 24_B, 800_B}) {
    std::string filename =
        gtestCurrentTestName() + std::to_string(blockSize.getBytes()) + ".dat";
    absl::Cleanup cleanup = [&filename] {
      ad_utility::deleteFile(filename, false);
    };
    ad_utility::CompressedExternalIdTableWriter writer{
        filename, 3, ad_utility::testing::makeAllocator(), blockSize};
    writeAndFlush(writer, tables);
    checkBlockMetadata(writer, tables, rowsPerBlockFor(blockSize));
  }
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, readBlockOfIdTableMatchesSource) {
  auto tables = testTables();
  for (auto blockSize : {16_B, 24_B, 800_B}) {
    std::string filename =
        gtestCurrentTestName() + std::to_string(blockSize.getBytes()) + ".dat";
    absl::Cleanup cleanup = [&filename] {
      ad_utility::deleteFile(filename, false);
    };
    ad_utility::CompressedExternalIdTableWriter writer{
        filename, 3, ad_utility::testing::makeAllocator(), blockSize};
    writeAndFlush(writer, tables);
    checkBlockContents(writer, tables, rowsPerBlockFor(blockSize));
  }
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, concurrentBlockReads) {
  auto tables = testTables();
  auto blockSize = 16_B;
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableWriter writer{
      filename, 3, ad_utility::testing::makeAllocator(), blockSize};
  writeAndFlush(writer, tables);

  // Read all blocks concurrently from 8 threads. This only works if
  // `readBlockOfIdTable` takes a shared lock on the underlying file.
  writer.registerActiveReader();
  std::vector<ad_utility::JThread> threads;
  for ([[maybe_unused]] size_t i : ql::views::iota(0, 8)) {
    threads.emplace_back([&writer, &tables, blockSize]() {
      checkBlockContents(writer, tables, rowsPerBlockFor(blockSize));
    });
  }
  threads.clear();
  writer.unregisterActiveReader();

  // After all readers are gone, the writer can be written to again.
  EXPECT_NO_THROW(writer.writeIdTable(tables.at(0)));
}

// Test that `writeIdTable` with a tiny block size and several columns (so that
// it compresses and writes thousands of (block, column) pairs in parallel)
// stores exactly the blocks of a sequential write, also after a `clear()`,
// which starts writing at the beginning of the file again.
TEST(CompressedExternalIdTable, writerWithManyBlocksAndColumns) {
  constexpr size_t numColumns = 5;
  std::vector<CopyableIdTable<0>> tables;
  for (size_t numRows : {1001, 2, 1, 777}) {
    tables.emplace_back(createRandomlyFilledIdTable(numRows, numColumns));
  }
  auto blockSize = 16_B;
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableWriter writer{
      filename, numColumns, ad_utility::testing::makeAllocator(), blockSize};
  for (size_t i = 0; i < 2; ++i) {
    writeAndFlush(writer, tables);
    checkBlockMetadata(writer, tables, rowsPerBlockFor(blockSize));
    checkBlockContents(writer, tables, rowsPerBlockFor(blockSize));
    writer.clear();
  }
}

// Test that a column of a block all of whose entries are equal is read back
// correctly, although nothing is written to the file for it.
TEST(CompressedExternalIdTable, writerWithConstantColumns) {
  // 800 bytes per block, that is 100 rows.
  auto blockSize = 800_B;
  const size_t rowsPerBlock = rowsPerBlockFor(blockSize);
  ASSERT_EQ(rowsPerBlock, 100u);

  // Write the `tables` (which have three columns), check that they can be
  // read back, and return the size of the resulting file.
  auto writeAndGetFileSize = [blockSize, rowsPerBlock](
                                 const std::vector<CopyableIdTable<0>>& tables,
                                 source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    std::string filename = gtestCurrentTestName() + ".dat";
    absl::Cleanup cleanup = [&filename] {
      ad_utility::deleteFile(filename, false);
    };
    ad_utility::CompressedExternalIdTableWriter writer{
        filename, 3, ad_utility::testing::makeAllocator(), blockSize};
    writeAndFlush(writer, tables);
    checkBlockMetadata(writer, tables, rowsPerBlock);
    checkBlockContents(writer, tables, rowsPerBlock);
    // The generators read the blocks via a different code path.
    auto generators = writer.getAllGenerators();
    std::vector<CopyableIdTable<0>> result;
    ql::ranges::copy(
        ql::ranges::transform_view(generators, idTableFromBlockGenerator),
        std::back_inserter(result));
    EXPECT_THAT(result, ::testing::ElementsAreArray(tables));
    return ql::filesystem::file_size(filename);
  };

  // Return a table with `numRows` rows, the entries of which are computed by
  // `makeRow(rowIdx)`.
  auto makeTable = [](size_t numRows, const auto& makeRow) {
    VectorTable rows;
    for (size_t i = 0; i < numRows; ++i) {
      std::array<size_t, 3> row = makeRow(i);
      rows.push_back({static_cast<int64_t>(row[0]),
                      static_cast<int64_t>(row[1]),
                      static_cast<int64_t>(row[2])});
    }
    return CopyableIdTable<0>{makeIdTableFromVector(rows)};
  };

  // Tables all of whose columns are constant inside of each block (but not
  // across the blocks, and with a last block that is smaller than the others,
  // or even a single row): nothing at all is written to the file.
  std::vector<CopyableIdTable<0>> constantTables;
  constantTables.push_back(makeTable(350, [](size_t i) {
    return std::array<size_t, 3>{5, i / 100, 7 * (i / 100)};
  }));
  constantTables.push_back(
      makeTable(1, [](size_t) { return std::array<size_t, 3>{1, 2, 3}; }));
  constantTables.push_back(
      makeTable(100, [](size_t) { return std::array<size_t, 3>{0, 0, 9}; }));
  EXPECT_EQ(writeAndGetFileSize(constantTables), 0u);

  // Tables with a mixture of constant columns (column 0 everywhere, column 1
  // in all blocks but the second one, where only the last entry differs, and
  // the third one, where only the first entry differs) and of columns that are
  // not constant (column 2).
  std::vector<CopyableIdTable<0>> mixedTables;
  mixedTables.push_back(makeTable(350, [](size_t i) {
    size_t middle = (i == 199 || i == 200) ? 1000 : i / 100;
    return std::array<size_t, 3>{5, middle, i};
  }));
  mixedTables.push_back(makeTable(
      250, [](size_t i) { return std::array<size_t, 3>{6, 3, 2 * i}; }));
  auto mixedSize = writeAndGetFileSize(mixedTables);
  EXPECT_GT(mixedSize, 0u);

  // The same tables, but with a column 0 that is not constant in any block,
  // need more space in the file.
  std::vector<CopyableIdTable<0>> tablesWithoutConstantColumn;
  tablesWithoutConstantColumn.push_back(makeTable(350, [](size_t i) {
    size_t middle = (i == 199 || i == 200) ? 1000 : i / 100;
    return std::array<size_t, 3>{i, middle, i};
  }));
  tablesWithoutConstantColumn.push_back(makeTable(
      250, [](size_t i) { return std::array<size_t, 3>{i, 3, 2 * i}; }));
  EXPECT_GT(writeAndGetFileSize(tablesWithoutConstantColumn), mixedSize);
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, clearResetsBoundaryMetadata) {
  auto tables = testTables();
  auto blockSize = 16_B;
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableWriter writer{
      filename, 3, ad_utility::testing::makeAllocator(), blockSize};
  writeAndFlush(writer, tables);
  writer.clear();

  // After clearing, only the second batch is visible.
  std::vector<CopyableIdTable<0>> secondBatch;
  secondBatch.push_back(
      makeIdTableFromVector({{1, 1, 1}, {2, 2, 2}, {3, 3, 3}}));
  writeAndFlush(writer, secondBatch);
  checkBlockMetadata(writer, secondBatch, rowsPerBlockFor(blockSize));
  checkBlockContents(writer, secondBatch, rowsPerBlockFor(blockSize));
}

// Test that the compression level of the writer does not change the stored
// blocks, and that it is applied (a fast negative level gives a larger file).
TEST(CompressedExternalIdTable, writerCompressionLevel) {
  // The columns hold few distinct values, such that the blocks are highly
  // compressible and the file sizes below differ clearly.
  std::vector<JoinColumnAndBounds> bounds;
  for (size_t columnIdx = 0; columnIdx < 3; ++columnIdx) {
    bounds.push_back(JoinColumnAndBounds{columnIdx, 0, 20});
  }
  std::vector<CopyableIdTable<0>> tables;
  tables.emplace_back(createRandomlyFilledIdTable(20'000, 3, bounds));
  tables.emplace_back(createRandomlyFilledIdTable(5'000, 3, bounds));
  auto blockSize = 8_kB;

  // Write the `tables` with the given compression `level`, check that they
  // can be read back, and return the size of the resulting file.
  auto writeWithLevel = [&tables, blockSize](int level) {
    std::string filename =
        absl::StrCat(gtestCurrentTestName(), ".", level, ".dat");
    absl::Cleanup cleanup = [&filename] {
      ad_utility::deleteFile(filename, false);
    };
    ad_utility::CompressedExternalIdTableWriter writer{
        filename, 3, ad_utility::testing::makeAllocator(), blockSize};
    writer.setCompressionLevel(level);
    writeAndFlush(writer, tables);
    checkBlockMetadata(writer, tables, rowsPerBlockFor(blockSize));
    checkBlockContents(writer, tables, rowsPerBlockFor(blockSize));
    return ql::filesystem::file_size(filename);
  };

  auto sizeFast = writeWithLevel(-5);
  auto sizeDefault = writeWithLevel(
      ad_utility::compressedExternalIdTable::DEFAULT_RUN_COMPRESSION);
  auto sizeStrong = writeWithLevel(19);

  // The fast negative level gives the largest file.
  //
  // NOTE: For these random (and small) blocks, a higher positive level does
  // not necessarily yield a smaller file, so only the fast negative level is
  // compared to the others.
  EXPECT_GT(sizeFast, sizeDefault);
  EXPECT_GT(sizeFast, sizeStrong);
}

namespace {
// Merge all the runs of the `writer` serially via a
// `CompressedIdTableRunsInput` and return the merged rows.
template <size_t NumStaticCols>
std::vector<IdTable::row_type> mergeRunsSerially(
    ad_utility::CompressedExternalIdTableWriter& writer) {
  using namespace ad_utility::parallelBlockMerge;
  MergeOptions options;
  options.outputBlockSize = OutputBlockSize::numElements(2);
  std::vector<IdTable::row_type> result;
  for (auto& block : serialBlockMergeToRange<false>(
           ad_utility::CompressedIdTableRunsInput<NumStaticCols>{writer},
           SortTriple<0, 1, 2, false>{}, options)) {
    EXPECT_LE(block.numRows(), 2u);
    auto dynamicBlock = std::move(block).toDynamic();
    for (const auto& row : dynamicBlock) {
      result.emplace_back(row);
    }
  }
  return result;
}
}  // namespace

// _____________________________________________________________________________
// Merging the runs of a writer via a `CompressedIdTableRunsInput` yields all
// the rows of all the runs in sorted order, for different block sizes and for
// a dynamic and a static number of columns.
TEST(CompressedExternalIdTable, runsInputMergedSerially) {
  auto tables = testTables();
  std::vector<IdTable::row_type> expected;
  for (const auto& table : tables) {
    for (const auto& row : table) {
      expected.emplace_back(row);
    }
  }
  ql::ranges::sort(expected, SortTriple<0, 1, 2, false>{});
  for (auto blockSize : {16_B, 24_B, 800_B}) {
    std::string filename =
        gtestCurrentTestName() + std::to_string(blockSize.getBytes()) + ".dat";
    absl::Cleanup cleanup = [&filename] {
      ad_utility::deleteFile(filename, false);
    };
    ad_utility::CompressedExternalIdTableWriter writer{
        filename, 3, ad_utility::testing::makeAllocator(), blockSize};
    for (const auto& table : tables) {
      writer.writeIdTable(table);
    }
    EXPECT_THAT(mergeRunsSerially<0>(writer),
                ::testing::ElementsAreArray(expected));
    EXPECT_THAT(mergeRunsSerially<3>(writer),
                ::testing::ElementsAreArray(expected));
  }
}

// _____________________________________________________________________________
// A `CompressedIdTableRunsInput` forwards the block metadata of its writer.
TEST(CompressedExternalIdTable, runsInputForwardsTheBlockMetadata) {
  auto tables = testTables();
  auto blockSize = 16_B;
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableWriter writer{
      filename, 3, ad_utility::testing::makeAllocator(), blockSize};
  for (const auto& table : tables) {
    writer.writeIdTable(table);
  }
  ad_utility::CompressedIdTableRunsInput<0> input{writer};
  ASSERT_EQ(input.numRuns(), tables.size());
  for (size_t run = 0; run < input.numRuns(); ++run) {
    ASSERT_EQ(input.numBlocks(run), writer.numBlocksOfIdTable(run));
    for (size_t b = 0; b < input.numBlocks(run); ++b) {
      EXPECT_EQ(input.numElementsInBlock(run, b),
                writer.numRowsInBlock(run, b));
      EXPECT_EQ(input.firstElement(run, b), writer.firstRowOfBlock(run, b));
      EXPECT_EQ(input.lastElement(run, b), writer.lastRowOfBlock(run, b));
      EXPECT_EQ(input.getBlock(run, b), writer.readBlockOfIdTable(run, b));
    }
  }
  auto block = input.makeEmptyBlock();
  EXPECT_EQ(block.numColumns(), 3u);
  EXPECT_EQ(block.numRows(), 0u);
  input.appendToBlock(block, writer.firstRowOfBlock(0, 0));
  ASSERT_EQ(block.numRows(), 1u);
  EXPECT_EQ(block.at(0), writer.firstRowOfBlock(0, 0));
  EXPECT_EQ(input.memorySizeOfElement(block.at(0)),
            ad_utility::MemorySize::bytes(3 * BYTES_PER_ID_COLUMN_ENTRY));
}

// _____________________________________________________________________________
// A `CompressedIdTableRunsInput` registers itself as an active reader of its
// writer for its whole lifetime (a move transfers the registration), so writing
// to or clearing the writer throws while it is alive.
TEST(CompressedExternalIdTable, runsInputIsAnActiveReader) {
  auto tables = testTables();
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableWriter writer{
      filename, 3, ad_utility::testing::makeAllocator(), 16_B};
  writer.writeIdTable(tables.at(0));
  auto expectWriterIsLocked = [&writer, &tables](bool isLocked) {
    if (isLocked) {
      AD_EXPECT_THROW_WITH_MESSAGE(writer.writeIdTable(tables.at(1)),
                                   ::testing::HasSubstr("iterated over"));
      AD_EXPECT_THROW_WITH_MESSAGE(writer.clear(),
                                   ::testing::HasSubstr("iterated over"));
    } else {
      EXPECT_NO_THROW(writer.writeIdTable(tables.at(1)));
    }
  };
  {
    std::optional<ad_utility::CompressedIdTableRunsInput<0>> input{
        std::in_place, writer};
    expectWriterIsLocked(true);
    // Moving transfers the registration, the moved-from object no longer holds
    // it.
    ad_utility::CompressedIdTableRunsInput<0> movedTo{std::move(input.value())};
    input.reset();
    expectWriterIsLocked(true);
    // Move assignment unregisters the overwritten object and takes over the
    // registration of the moved-from object, so exactly one remains.
    ad_utility::CompressedIdTableRunsInput<0> other{writer};
    other = std::move(movedTo);
    expectWriterIsLocked(true);
  }
  expectWriterIsLocked(false);
  EXPECT_NO_THROW(writer.clear());
}

namespace {
// The number of rows and the memory limit that are used by the tests of the
// parallel merge below. With 4 columns and a memory limit of 1 MB, a single
// presorted run holds `1'000'000 / (4 * 8 * 2) = 15'625` rows, so that 200'000
// rows yield 13 runs. The number of rows is also well above
// `DEFAULT_PARALLEL_MERGE_SERIAL_ELEMENT_THRESHOLD`, such that the genuinely
// parallel code path of the merge is taken.
constexpr size_t NUM_ROWS_PARALLEL_MERGE = 200'000;
constexpr size_t EXPECTED_NUM_RUNS_PARALLEL_MERGE = 13;
constexpr size_t BLOCKSIZE_OUTPUT_PARALLEL_MERGE = 10'000;

// The result of `sortWithParallelism` below: the sorted table together with the
// number of Boost.Asio handlers that the threads of the merge executor have
// executed, and the number of those threads that ran at least one handler. The
// latter two are the observable trace of the merge on that executor, and hence
// the way to assert that the genuinely parallel code path (which is the only
// one that touches the executor at all) was really taken.
struct SortResultWithExecutorStatistics {
  CopyableIdTable<0> table_;
  size_t numHandlers_;
  size_t numBusyThreads_;
};

// Sort the `input` with a `CompressedExternalIdTableSorter` whose merge phase
// runs on an `io_context` with `numThreads` threads, and return the sorted
// result together with the statistics of that `io_context`.
SortResultWithExecutorStatistics sortWithParallelism(
    const IdTable& input, size_t numThreads, const std::string& filename) {
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  net::io_context ioContext;
  // NOTE: The `work_guard` keeps the threads alive while the sorter is still
  // being filled, i.e. while the `io_context` has no work at all yet.
  auto workGuard = net::make_work_guard(ioContext);
  std::atomic<size_t> numHandlers{0};
  std::atomic<size_t> numBusyThreads{0};
  std::vector<ad_utility::JThread> workers;
  for (size_t i = 0; i < numThreads; ++i) {
    workers.emplace_back([&ioContext, &numHandlers, &numBusyThreads] {
      // NOTE: `io_context::run` returns the number of handlers that this thread
      // has executed.
      size_t numHandlersOfThisThread = ioContext.run();
      numHandlers += numHandlersOfThisThread;
      if (numHandlersOfThisThread > 0) {
        ++numBusyThreads;
      }
    });
  }

  CopyableIdTable<0> table{NUM_COLS, ad_utility::testing::makeAllocator()};
  {
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
        filename, NUM_COLS, 1_MB, ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(ioContext.get_executor(), numThreads);
    for (const auto& row : input) {
      sorter.push(row);
    }
    auto blocks = sorter.getSortedBlocks<0>(BLOCKSIZE_OUTPUT_PARALLEL_MERGE);
    table = idTableFromBlockGenerator(blocks);
  }
  workGuard.reset();
  workers.clear();
  return {std::move(table), numHandlers.load(), numBusyThreads.load()};
}
}  // namespace

// _____________________________________________________________________________
// The same assertions as in `sorterRandomInputs`, but with a merge parallelism
// of one, which gives a deterministic single-threaded reference implementation
// of the merge.
TEST(CompressedExternalIdTable, sorterWithSerialMerge) {
  testExternalSorter<NUM_COLS>(NUM_COLS, 10'000, 10_kB, 1);
  testExternalSorter<NUM_COLS>(NUM_COLS, 1000, 1_MB, 1);
  testExternalSorter<NUM_COLS>(NUM_COLS, 0, 1_MB, 1);

  testExternalSorter<0>(NUM_COLS, 10'000, 10_kB, 1);
  testExternalSorter<0>(NUM_COLS, 1000, 1_MB, 1);
  testExternalSorter<0>(NUM_COLS, 0, 1_MB, 1);
}

namespace {
// A `SortByOSP` that records whether it was ever called from a thread other
// than the `callingThread_`.
struct SortByOSPInCallingThread {
  static inline std::thread::id callingThread_;
  static inline std::atomic<bool> otherThreadWasSeen_ = false;
  template <typename A, typename B>
  bool operator()(const A& a, const B& b) const {
    if (std::this_thread::get_id() != callingThread_) {
      otherThreadWasSeen_ = true;
    }
    return SortByOSP{}(a, b);
  }
};
}  // namespace

// With `setDoAllWorkInCallingThread`, the sorter sorts its blocks and merges
// them in the calling thread, and yields the same result as without it.
TEST(CompressedExternalIdTable, sorterDoAllWorkInCallingThread) {
  using Comp = SortByOSPInCallingThread;
  Comp::callingThread_ = std::this_thread::get_id();
  Comp::otherThreadWasSeen_ = false;
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  std::string filename = gtestCurrentTestName();
  IdTable input = createRandomlyFilledIdTable(10'000, NUM_COLS);
  ad_utility::CompressedExternalIdTableSorter<Comp, 0> sorter{
      filename, NUM_COLS, 10_kB, ad_utility::testing::makeAllocator(), 5_kB};
  sorter.setDoAllWorkInCallingThread();
  sorter.pushBlock(input);
  auto blocks = sorter.getSortedBlocks<0>();
  auto result = idTableFromBlockGenerator(blocks);
  ql::ranges::sort(input, SortByOSP{});
  EXPECT_THAT(result, ::testing::ElementsAreArray(input));
  EXPECT_FALSE(Comp::otherThreadWasSeen_);
  // The mode can only be set before the first row is pushed.
  EXPECT_ANY_THROW(sorter.setDoAllWorkInCallingThread());
}

// _____________________________________________________________________________
// Regression test: a sorter may be `clear()`ed as soon as the range with its
// sorted output has been destroyed, which is exactly what the writers of the
// permutation pairs do for every large relation (see
// `CompressedRelationPermutationWriterImpl.h`) and what `IndexImpl` does with
// its `firstSorter`. This only holds because the destruction of that range
// waits for the parallel merge to have released the sorter's file, see
// `parallelBlockMerge::detail::ParallelMergeRange`. Without that wait, the
// merge still held the file open on one of the executor's threads and the
// `clear()` below threw "... is currently being iterated over".
TEST(CompressedExternalIdTable, clearDirectlyAfterParallelMerge) {
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  static constexpr size_t numThreads = 8;
  net::thread_pool pool{numThreads};
  IdTable input =
      createRandomlyFilledIdTable(NUM_ROWS_PARALLEL_MERGE, NUM_COLS);

  ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
      filename, NUM_COLS, 1_MB, ad_utility::testing::makeAllocator(), 5_kB};
  sorter.setMergeExecutor(pool.get_executor(), numThreads);

  // Several rounds, because the race that this used to expose is
  // timing-dependent. NOTE: This is deliberately a cheap smoke test of the
  // whole composition (sorter, output stream, merge, `clear`); the contract
  // that it relies on is pinned down deterministically by
  // `ParallelBlockMerge.rangeDestructorWaitsForTheMergeToReleaseItsInput`.
  for (size_t i = 0; i < 3; ++i) {
    sorter.pushBlock(input);
    size_t numRows = 0;
    {
      auto blocks = sorter.getSortedBlocks<0>(BLOCKSIZE_OUTPUT_PARALLEL_MERGE);
      for (const auto& block : blocks) {
        numRows += block.numRows();
      }
    }
    EXPECT_EQ(numRows, input.numRows());
    // The sorted output is gone, so clearing the sorter (which deletes and
    // recreates its file) must not throw.
    sorter.clear();
  }
}

// _____________________________________________________________________________
// Regression test: a sorter may also be `clear()`ed while the range with its
// sorted output is *still alive*, as long as that range was consumed to its
// end. `IndexImpl::buildOspWithPatterns` does exactly that: it exhausts the
// range in a background thread, joins that thread, and then clears the sorter,
// while the range itself is still a local of the enclosing function. This holds
// because reaching the end of the range releases the merge (and hence the
// reader that it registered with the `CompressedExternalIdTableWriter`), see
// `parallelBlockMerge::detail::ParallelMergeRange::releaseEverything`.
TEST(CompressedExternalIdTable, clearWhileTheExhaustedOutputRangeIsStillAlive) {
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  static constexpr size_t numThreads = 8;
  net::thread_pool pool{numThreads};
  IdTable input =
      createRandomlyFilledIdTable(NUM_ROWS_PARALLEL_MERGE, NUM_COLS);

  ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
      filename, NUM_COLS, 1_MB, ad_utility::testing::makeAllocator(), 5_kB};

  // A parallelism of one takes the serial merge, which has to release its
  // input on exhaustion just like the parallel one.
  for (size_t mergeParallelism : {numThreads, size_t{1}}) {
    SCOPED_TRACE(absl::StrCat("merge parallelism: ", mergeParallelism));
    sorter.setMergeExecutor(pool.get_executor(), mergeParallelism);
    sorter.pushBlock(input);
    auto blocks = sorter.getSortedBlocks<0>(BLOCKSIZE_OUTPUT_PARALLEL_MERGE);
    size_t numRows = 0;
    for (const auto& block : blocks) {
      numRows += block.numRows();
    }
    EXPECT_EQ(numRows, input.numRows());
    // NOTE: `blocks` is deliberately still alive here, which is the whole point
    // of this test.
    EXPECT_NO_THROW(sorter.clear());
  }
}

// _____________________________________________________________________________
// The parallel merge has to produce exactly the same output as the serial one.
// This holds exactly (and not only up to the order of equal elements), because
// `SortByOSP` compares all four columns and is therefore a total order.
TEST(CompressedExternalIdTable, sorterParallelMatchesSerial) {
  std::string serialFilename = gtestCurrentTestName() + ".serial.dat";
  std::string parallelFilename = gtestCurrentTestName() + ".parallel.dat";
  absl::Cleanup cleanup = [&serialFilename, &parallelFilename] {
    ad_utility::deleteFile(serialFilename, false);
    ad_utility::deleteFile(parallelFilename, false);
  };
  IdTable input =
      createRandomlyFilledIdTable(NUM_ROWS_PARALLEL_MERGE, NUM_COLS);

  auto serial = sortWithParallelism(input, 1, serialFilename);
  auto parallel = sortWithParallelism(input, 8, parallelFilename);

  // A merge parallelism of one never touches the executor at all, while the
  // parallel merge schedules a lot of work on it.
  EXPECT_EQ(serial.numHandlers_, 0u);
  EXPECT_GT(parallel.numHandlers_, 0u);
  ASSERT_EQ(serial.table_.numRows(), input.numRows());
  EXPECT_THAT(parallel.table_, ::testing::ElementsAreArray(serial.table_));
}

// _____________________________________________________________________________
// Merge an input with many presorted runs via the genuinely parallel code path
// and check that the result is exactly the sorted input.
TEST(CompressedExternalIdTable, sorterManyRunsParallel) {
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  IdTable input =
      createRandomlyFilledIdTable(NUM_ROWS_PARALLEL_MERGE, NUM_COLS);
  auto expected = ::ranges::to<CopyableIdTable<0>>(
      input, NUM_COLS, ad_utility::testing::makeAllocator());
  ql::ranges::sort(expected, SortByOSP{});

  auto result = sortWithParallelism(input, 8, filename);

  // The input is large enough to be split into many presorted runs, so the
  // merge really has to merge more than a handful of runs.
  ASSERT_GE(EXPECTED_NUM_RUNS_PARALLEL_MERGE, 8u);
  // Only the parallel code path of the merge schedules anything on the
  // executor, and it really does so on more than one of its threads.
  EXPECT_GT(result.numHandlers_, 1u);
  EXPECT_GT(result.numBusyThreads_, 1u);
  ASSERT_EQ(result.table_.numRows(), input.numRows());
  EXPECT_TRUE(ql::ranges::is_sorted(result.table_, SortByOSP{}));
  EXPECT_THAT(result.table_, ::testing::ElementsAreArray(expected));
}

// Test that the output of a sorter with a `RowMajorBlockSorter` is correct for
// blocks that are large enough to be sorted in parallel on the merge executor,
// also when the merge executor is changed while a block is being sorted in the
// background.
TEST(CompressedExternalIdTable, sorterWithParallelBlockSorts) {
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  static_assert(ad_utility::rowMajorSort::hasRowMajorKeyColumns<SortByPSO>);
  constexpr size_t blocksize = 50'000;
  IdTable input = createRandomlyFilledIdTable(6 * blocksize + 123, NUM_COLS);
  CopyableIdTable<0> expected{NUM_COLS, ad_utility::testing::makeAllocator()};
  for (const auto& row : input) {
    expected.push_back(row);
  }
  ql::ranges::sort(expected, SortByPSO{});

  net::thread_pool pool{8};
  net::thread_pool otherPool{4};
  {
    ad_utility::CompressedExternalIdTableSorter<SortByPSO, 0> sorter{
        filename, NUM_COLS,
        memoryForBlocksize(
            blocksize, NUM_COLS,
            ad_utility::RowMajorBlockSorter<SortByPSO>::sortBytesPerRow(
                NUM_COLS)),
        ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(pool.get_executor(), 8);
    size_t numPushed = 0;
    for (const auto& row : input) {
      sorter.push(row);
      // Directly after the first block has been handed to the background
      // thread, switch to another executor.
      if (++numPushed == blocksize + 1) {
        sorter.setMergeExecutor(otherPool.get_executor(), 4);
      }
    }
    auto blocks = sorter.getSortedBlocks<0>(BLOCKSIZE_OUTPUT_PARALLEL_MERGE);
    auto result = idTableFromBlockGenerator(blocks);
    ASSERT_EQ(result.numRows(), input.numRows());
    EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
  }
  pool.join();
  otherPool.join();
}

// The spill files of a merge phase that are currently on disk: their number and
// their total size. Every chunk spills to a file of its own whose name starts
// with the given `prefix`, and that file is deleted as soon as the chunk has
// been fully consumed, see `CompressedIdTableBlockStorage::spillFilename`.
//
// NOTE: This tolerates a file that vanishes between being listed and being
// measured, because the merge deletes those files while this runs.
struct SpillFiles {
  size_t numFiles_ = 0;
  size_t totalSize_ = 0;
};
SpillFiles currentSpillFiles(const std::string& prefix) {
  SpillFiles result;
  ql::filesystem::path prefixAsPath{prefix};
  auto directory = prefixAsPath.parent_path();
  std::string base = prefixAsPath.filename().string();
  ql::error_code errorCode;
  for (const auto& entry : ql::filesystem::directory_iterator{
           directory.empty() ? ql::filesystem::path{"."} : directory,
           errorCode}) {
    if (entry.path().filename().string().rfind(base, 0) != 0) {
      continue;
    }
    auto size = ql::filesystem::file_size(entry.path(), errorCode);
    if (!errorCode) {
      ++result.numFiles_;
      result.totalSize_ += static_cast<size_t>(size);
    }
  }
  return result;
}

// Delete every spill file that starts with the given `prefix`, for the case
// that a test failed before the merge could clean up after itself.
void deleteSpillFiles(const std::string& prefix) {
  ql::filesystem::path prefixAsPath{prefix};
  auto directory = prefixAsPath.parent_path();
  std::string base = prefixAsPath.filename().string();
  ql::error_code errorCode;
  std::vector<ql::filesystem::path> paths;
  for (const auto& entry : ql::filesystem::directory_iterator{
           directory.empty() ? ql::filesystem::path{"."} : directory,
           errorCode}) {
    if (entry.path().filename().string().rfind(base, 0) == 0) {
      paths.push_back(entry.path());
    }
  }
  for (const auto& path : paths) {
    ql::filesystem::remove(path, errorCode);
  }
}

// _____________________________________________________________________________
// The merge phase spills its output blocks to a temporary file of its own, so
// that a chunk that has run ahead of the consumer can be merged to completion
// instead of suspending its producer, see
// `compressedExternalIdTable::makeMergePhaseBlockStorageFactory`. Check that
// this file is really written to and that it is deleted again afterwards.
TEST(CompressedExternalIdTable, sorterSpillsOutputBlocksToDisk) {
  std::string filename = gtestCurrentTestName() + ".dat";
  // The common prefix of the spill files of the first merge phase, see
  // `compressedExternalIdTable::makeSpillFilename`.
  std::string spillPrefix = filename + ".merge-spill.0";
  absl::Cleanup cleanup = [&filename, &spillPrefix] {
    ad_utility::deleteFile(filename, false);
    deleteSpillFiles(spillPrefix);
  };
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  IdTable input =
      createRandomlyFilledIdTable(NUM_ROWS_PARALLEL_MERGE, NUM_COLS);

  net::io_context ioContext;
  // NOTE: The `work_guard` keeps the threads alive while the sorter is still
  // being filled, i.e. while the `io_context` has no work at all yet.
  auto workGuard = net::make_work_guard(ioContext);
  std::vector<ad_utility::JThread> workers;
  for (size_t i = 0; i < 8; ++i) {
    workers.emplace_back([&ioContext] { ioContext.run(); });
  }

  CopyableIdTable<0> table{NUM_COLS, ad_utility::testing::makeAllocator()};
  {
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
        filename, NUM_COLS, 1_MB, ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(ioContext.get_executor(), 8);
    for (const auto& row : input) {
      sorter.push(row);
    }
    // Deliberately small output blocks, such that a single chunk produces
    // several of them and therefore has to spill, because only
    // `MIN_MERGE_PHASE_BUFFERED_OUTPUT_BLOCKS_PER_CHUNK` of them stay in
    // memory.
    auto blocks = sorter.getSortedBlocks<0>(1000);
    // A spill file is created with the first block that its chunk spills, so
    // there is none before the merge has produced anything. The chunks that
    // this thread does not consume yet run ahead and spill, so files appear
    // although nothing is consumed here. Wait for that, because it happens on
    // the threads of the merge executor.
    SpillFiles spilled;
    ASSERT_TRUE(waitUntil([&spilled, &spillPrefix] {
      spilled = currentSpillFiles(spillPrefix);
      return spilled.totalSize_ > 0;
    }));
    EXPECT_GT(spilled.numFiles_, 0u);
    table = idTableFromBlockGenerator(blocks);
    // Every chunk that was fully consumed has its file deleted, so nothing is
    // left over even though neither the merge nor the sorter is destroyed yet.
    // That deletion is only posted to the merge executor when the chunk is
    // finished, see `ChunkQueue::finish`, so the last file may still exist
    // for a moment after its last block was consumed. Wait for that as well.
    waitUntil([&spillPrefix] {
      return currentSpillFiles(spillPrefix).numFiles_ == 0;
    });
    EXPECT_EQ(currentSpillFiles(spillPrefix).numFiles_, 0u);
  }
  workGuard.reset();
  workers.clear();
  EXPECT_EQ(currentSpillFiles(spillPrefix).numFiles_, 0u);
  ASSERT_EQ(table.numRows(), input.numRows());
  EXPECT_TRUE(ql::ranges::is_sorted(table, SortByOSP{}));
}

namespace {
// The sorted result of a single merge, together with the largest size that the
// spill file of the merge phase was observed to have while the merge ran. That
// file is append-only, so that size is its peak, see
// `CompressedIdTableBlockStorage`.
struct SortResultWithSpillFileSize {
  CopyableIdTable<0> table_;
  size_t spillFileSize_;
};

// Sort the `input` with a merge phase that runs on eight threads and that
// stores the output blocks it spills with the given `compression`, see
// `CompressedExternalIdTableSorter::setMergeSpillCompression`.
SortResultWithSpillFileSize sortWithSpillCompression(
    const IdTable& input,
    ad_utility::CompressedBlockFile::CompressionLevel compression,
    const std::string& filename, const std::string& spillPrefix) {
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  net::io_context ioContext;
  // NOTE: The `work_guard` keeps the threads alive while the sorter is still
  // being filled, i.e. while the `io_context` has no work at all yet.
  auto workGuard = net::make_work_guard(ioContext);
  std::vector<ad_utility::JThread> workers;
  for (size_t i = 0; i < 8; ++i) {
    workers.emplace_back([&ioContext] { ioContext.run(); });
  }

  CopyableIdTable<0> table{NUM_COLS, ad_utility::testing::makeAllocator()};
  size_t spillFileSize = 0;
  {
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
        filename, NUM_COLS, 1_MB, ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(ioContext.get_executor(), 8);
    sorter.setMergeSpillCompression(compression);
    for (const auto& row : input) {
      sorter.push(row);
    }
    // Deliberately small output blocks, such that a single chunk produces
    // several of them and therefore has to spill, see
    // `sorterSpillsOutputBlocksToDisk`.
    for (const auto& block : sorter.getSortedBlocks<0>(1000)) {
      for (const auto& row : block) {
        table.push_back(row);
      }
      // The spill files exist only while their chunk is in flight, so their
      // total size has to be sampled while the merge runs.
      spillFileSize =
          std::max(spillFileSize, currentSpillFiles(spillPrefix).totalSize_);
    }
  }
  workGuard.reset();
  workers.clear();
  return {std::move(table), spillFileSize};
}
}  // namespace

namespace {

// Collect the complete sorted output of the `sorter` into a single `IdTable`.
CopyableIdTable<0> sortedOutput(
    ad_utility::CompressedExternalIdTableSorterTypeErased& sorter) {
  auto blocks = sorter.getSortedOutput();
  return idTableFromBlockGenerator(blocks);
}

// Return a copy of the `table` that is sorted by `SortByOSP`.
CopyableIdTable<0> sortedCopy(const IdTable& table) {
  CopyableIdTable<0> result{table.clone()};
  ql::ranges::sort(result, SortByOSP{});
  return result;
}

// Push the rows of the `table` row by row via `push` into one sorter, and in a
// single call to `pushBlock` into a second, identically configured sorter.
// Then check that both sorters report the same `size()` and yield exactly the
// same sorted output.
template <size_t NumStaticCols>
void testPushBlockEqualsRowWisePush(
    const IdTable& table, ad_utility::MemorySize memoryToUse,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  auto alloc = ad_utility::testing::makeAllocator();
  using Sorter =
      ad_utility::CompressedExternalIdTableSorter<SortByOSP, NumStaticCols>;

  std::string rowWiseFile =
      absl::StrCat(gtestCurrentTestName(), ".rowWise.dat");
  std::string blockWiseFile =
      absl::StrCat(gtestCurrentTestName(), ".blockWise.dat");
  // Note: The files are already deleted by the destructor of the underlying
  // `CompressedExternalIdTableWriter`, so we don't warn if the deletion fails.
  absl::Cleanup cleanup = [&rowWiseFile, &blockWiseFile] {
    ad_utility::deleteFile(rowWiseFile, false);
    ad_utility::deleteFile(blockWiseFile, false);
  };

  Sorter rowWise{rowWiseFile, table.numColumns(), memoryToUse, alloc};
  Sorter blockWise{blockWiseFile, table.numColumns(), memoryToUse, alloc};

  for (const auto& row : table) {
    rowWise.push(row);
  }
  blockWise.pushBlock(table);

  EXPECT_EQ(rowWise.size(), table.numRows());
  EXPECT_EQ(blockWise.size(), rowWise.size());

  auto rowWiseResult = sortedOutput(rowWise);
  auto blockWiseResult = sortedOutput(blockWise);
  EXPECT_EQ(blockWiseResult.numRows(), rowWiseResult.numRows());
  EXPECT_THAT(blockWiseResult, ::testing::ElementsAreArray(rowWiseResult));
  EXPECT_THAT(blockWiseResult, ::testing::ElementsAreArray(sortedCopy(table)));
}

// Push several blocks into a (non-sorting) `CompressedExternalIdTable` via
// `pushBlock` and check that `getRows` yields the rows in exactly the order in
// which they were pushed.
template <size_t NumStaticCols>
void testCompressedExternalIdTablePushBlock(
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  // Choose the memory limit such that exactly 6 rows fit into a single block.
  constexpr size_t blocksize = 6;
  auto memory = memoryForBlocksize(blocksize, NUM_COLS);

  std::string filename =
      absl::StrCat(gtestCurrentTestName(), ".", NumStaticCols, ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTable<NumStaticCols> writer{
      filename, NUM_COLS, memory, alloc};

  // The concatenation of all pushed blocks, in the order in which they were
  // pushed. The block sizes cover the corner cases of an empty block, blocks
  // that are smaller and larger than the `blocksize`, and a block that exactly
  // fills a single block.
  CopyableIdTable<NumStaticCols> expected{NUM_COLS, alloc};
  for (size_t numRows : {4UL, blocksize, 13UL, 1UL, 0UL, 20UL}) {
    IdTable block = createRandomlyFilledIdTable(numRows, NUM_COLS);
    writer.pushBlock(block);
    expected.insertAtEnd(block);
  }
  EXPECT_EQ(writer.size(), expected.numRows());

  auto generator = writer.getRows();
  auto result = idTableFromRowGenerator<NumStaticCols>(generator, NUM_COLS);
  EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
}
}  // namespace

// _____________________________________________________________________________
// The compression with which the merge phase stores the output blocks that it
// spills is a pure trade-off between CPU and bytes on disk, so it must not
// change the result in any way. Check that, and that it really is applied.
TEST(CompressedExternalIdTable, sorterMergeSpillCompression) {
  std::string filename = gtestCurrentTestName() + ".dat";
  // Each of the three sorters below is a fresh one, so each of them spills its
  // first (and only) merge phase to files with this prefix, see
  // `compressedExternalIdTable::makeSpillFilename`.
  std::string spillPrefix = filename + ".merge-spill.0";
  absl::Cleanup cleanup = [&filename, &spillPrefix] {
    ad_utility::deleteFile(filename, false);
    deleteSpillFiles(spillPrefix);
  };
  // The columns hold few distinct values, such that the spilled blocks are
  // highly compressible and the file sizes below differ clearly.
  std::vector<JoinColumnAndBounds> bounds;
  for (size_t columnIdx = 0; columnIdx < NUM_COLS; ++columnIdx) {
    bounds.push_back(JoinColumnAndBounds{columnIdx, 0, 20});
  }
  IdTable input =
      createRandomlyFilledIdTable(NUM_ROWS_PARALLEL_MERGE, NUM_COLS, bounds);

  auto uncompressed = sortWithSpillCompression(
      input, ad_utility::NO_BLOCK_COMPRESSION, filename, spillPrefix);
  auto compressed = sortWithSpillCompression(
      input, ad_utility::ZSTD_DEFAULT_LEVEL, filename, spillPrefix);
  auto fast = sortWithSpillCompression(input, 1, filename, spillPrefix);

  // Whatever the compression, the merge really did spill, and the result is
  // exactly the sorted input.
  ASSERT_EQ(uncompressed.table_.numRows(), input.numRows());
  EXPECT_TRUE(ql::ranges::is_sorted(uncompressed.table_, SortByOSP{}));
  EXPECT_THAT(compressed.table_,
              ::testing::ElementsAreArray(uncompressed.table_));
  EXPECT_THAT(fast.table_, ::testing::ElementsAreArray(uncompressed.table_));
  EXPECT_GT(compressed.spillFileSize_, 0u);
  EXPECT_GT(fast.spillFileSize_, 0u);

  // The uncompressed spill file is what pays for the CPU that is saved.
  EXPECT_GT(uncompressed.spillFileSize_, compressed.spillFileSize_);
  EXPECT_GT(uncompressed.spillFileSize_, fast.spillFileSize_);
}

// Test that the compression level of the presorted runs (see
// `setRunCompressionLevel`) does not change the sorted output, and that it is
// applied to the file of the runs.
TEST(CompressedExternalIdTable, sorterRunCompressionLevel) {
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);

  // An input with few distinct values per column, so that the runs are highly
  // compressible.
  std::vector<JoinColumnAndBounds> bounds;
  for (size_t columnIdx = 0; columnIdx < NUM_COLS; ++columnIdx) {
    bounds.push_back(JoinColumnAndBounds{columnIdx, 0, 20});
  }
  IdTable input = createRandomlyFilledIdTable(20'000, NUM_COLS, bounds);
  auto expected = sortedCopy(input);

  // Sort the `input` with the given run compression `level` and return the
  // size of the file of the runs.
  auto sortWithLevel = [&input, &expected](int level) {
    std::string filename =
        absl::StrCat(gtestCurrentTestName(), ".", level, ".dat");
    absl::Cleanup cleanup = [&filename] {
      ad_utility::deleteFile(filename, false);
    };
    // The memory limit is small enough to yield several runs.
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> sorter{
        filename, NUM_COLS, 100_kB, ad_utility::testing::makeAllocator()};
    sorter.setRunCompressionLevel(level);
    sorter.pushBlock(input);
    auto result = sortedOutput(sorter);
    EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
    return ql::filesystem::file_size(filename);
  };

  // The fast negative level gives a larger file than a strong level.
  auto sizeFast = sortWithLevel(-5);
  auto sizeStrong = sortWithLevel(19);
  EXPECT_GT(sizeFast, sizeStrong);
}

// _____________________________________________________________________________
// If the memory limit only permits a single in-flight chunk, then the merge
// still works, but a warning is logged.
TEST(CompressedExternalIdTable, sorterReducedParallelismWarning) {
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  // The following values are chosen such that (with 4 columns) exactly two
  // presorted runs are created, and such that
  // `compressedExternalIdTable::computeMergePhaseParameters` ends up with a
  // single chunk in flight without throwing: the input blocks of a single
  // chunk cost `2 * 4 * 250'000 = 2 MB`, so two concurrent chunks leave
  // `(16 - 4) MB / (12 + 3 * 2) = 666 kB` (that is `20'833` rows) per output
  // block, which is below `MIN_MERGE_PHASE_OUTPUT_BLOCK_SIZE`, whereas a
  // single chunk still leaves `(16 - 2) MB / (12 + 3) = 933 kB` (that is
  // `29'166` rows), which is well above the hard floor of
  // `MIN_USABLE_MERGE_PHASE_OUTPUT_BLOCK_SIZE` rows. The `12` are the default
  // of `CompressedExternalIdTableSorter::numBufferedOutputBlocks_`, and the
  // `3` is `mergePhaseOutputBlocksPerChunk` of the minimal buffering.
  //
  // NOTE: The memory is deliberately larger than the minimum that reaches this
  // code path, because the margin is what keeps the test meaningful. With
  // these values the single-chunk path holds for every
  // `numBufferedOutputBlocks_` from 1 to 40, so a future change to that
  // default cannot silently turn this into a test that no longer reaches its
  // warning. (With the 8 MB that this test used before the default was raised
  // to 12, the usable range was only 1 to 15.) Re-derive both numbers with
  // `computeMergePhaseParameters` when the memory or the default changes.
  const auto memory = 16_MB;
  const auto blocksizeCompression = 250_kB;
  // One run holds `16'000'000 / (4 * 8 * 2) = 250'000` rows, so the following
  // number of rows yields two runs.
  constexpr size_t numRows = 300'000;

  auto ignoreMemoryLimit = setIgnoreMemoryLimit(false);
  // The pool has to outlive the sorter, see `setMergeExecutor`.
  net::thread_pool pool{8};
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
      filename, NUM_COLS, memory, ad_utility::testing::makeAllocator(),
      blocksizeCompression};
  sorter.setMergeExecutor(pool.get_executor(), 8);
  // Merge twice (which requires that the result is not moved out), such that
  // we can check that the warning is logged only once per sorter.
  sorter.moveResultOnMerge() = false;
  IdTable input = createRandomlyFilledIdTable(numRows, NUM_COLS);
  for (const auto& row : input) {
    sorter.push(row);
  }

  std::vector<CopyableIdTable<0>> results;
  std::string logOutput;
  {
    auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();
    for (size_t i = 0; i < 2; ++i) {
      auto blocks = sorter.getSortedBlocks<0>();
      results.push_back(idTableFromBlockGenerator(blocks));
    }
    logOutput = logStream.str();
  }
  const std::string warning =
      "merge phase of the external sorter can only merge 1 chunks "
      "concurrently instead of the 8 chunks";
  EXPECT_THAT(logOutput, ifLogLevelIsCompiledIn<LogLevel::Enum::WARN>(
                             ::testing::HasSubstr(warning)));
  EXPECT_EQ(logOutput.find(warning), logOutput.rfind(warning));
  for (const auto& result : results) {
    EXPECT_EQ(result.numRows(), numRows);
    EXPECT_TRUE(ql::ranges::is_sorted(result, SortByOSP{}));
  }
  pool.join();
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, setMergeExecutorRejectsZeroParallelism) {
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
      filename, NUM_COLS, 1_MB, ad_utility::testing::makeAllocator(), 5_kB};
  net::thread_pool pool{1};
  AD_EXPECT_THROW_WITH_MESSAGE(sorter.setMergeExecutor(pool.get_executor(), 0),
                               ::testing::HasSubstr("parallelism > 0"));
  pool.join();
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, pushBlockEqualsRowWisePush) {
  // Test several memory limits that lead to small blocksizes, including the
  // corner case of a single row per block.
  for (const auto& [blocksize, numRows] :
       std::vector<std::pair<size_t, size_t>>{
           {1, 17}, {2, 17}, {3, 100}, {10, 100}, {64, 500}}) {
    SCOPED_TRACE(
        absl::StrCat("blocksize = ", blocksize, ", numRows = ", numRows));
    auto memory = memoryForBlocksize(blocksize, NUM_COLS);
    IdTable table = createRandomlyFilledIdTable(numRows, NUM_COLS);
    // Test the static as well as the dynamic instantiation of the sorter.
    testPushBlockEqualsRowWisePush<NUM_COLS>(table, memory);
    testPushBlockEqualsRowWisePush<0>(table, memory);
  }
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, pushBlockBlockBoundaries) {
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  // Choose the memory limit such that exactly 8 rows fit into a single block.
  constexpr size_t blocksize = 8;
  auto memory = memoryForBlocksize(blocksize, NUM_COLS);

  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };

  auto runTestForNumRows = [&](size_t numRows,
                               source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    SCOPED_TRACE(absl::StrCat("numRows = ", numRows));
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> sorter{
        filename, NUM_COLS, memory, alloc};
    IdTable table = createRandomlyFilledIdTable(numRows, NUM_COLS);
    sorter.pushBlock(table);
    EXPECT_EQ(sorter.size(), numRows);
    auto result = sortedOutput(sorter);
    EXPECT_EQ(result.numRows(), numRows);
    EXPECT_THAT(result, ::testing::ElementsAreArray(sortedCopy(table)));
  };

  runTestForNumRows(0);
  runTestForNumRows(1);
  runTestForNumRows(blocksize - 1);
  runTestForNumRows(blocksize);
  runTestForNumRows(blocksize + 1);
  runTestForNumRows(2 * blocksize);
  runTestForNumRows(2 * blocksize + 1);
  runTestForNumRows(5 * blocksize);
  runTestForNumRows(7 * blocksize + 3);
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, pushBlockMixedWithSingleRowPushes) {
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  // Choose the memory limit such that exactly 5 rows fit into a single block.
  constexpr size_t blocksize = 5;
  auto memory = memoryForBlocksize(blocksize, NUM_COLS);

  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> sorter{
      filename, NUM_COLS, memory, alloc};

  // All rows that have been pushed so far, in the order in which they were
  // pushed.
  CopyableIdTable<0> allRows{NUM_COLS, alloc};

  // Push `numRows` random rows one by one via `push`.
  auto pushRows = [&](size_t numRows) {
    IdTable table = createRandomlyFilledIdTable(numRows, NUM_COLS);
    for (const auto& row : table) {
      sorter.push(row);
    }
    allRows.insertAtEnd(table);
  };
  // Push a random table with `numRows` rows in a single call to `pushBlock`.
  auto pushTable = [&](size_t numRows) {
    IdTable table = createRandomlyFilledIdTable(numRows, NUM_COLS);
    sorter.pushBlock(table);
    allRows.insertAtEnd(table);
  };

  pushRows(3);
  pushTable(7);
  pushRows(1);
  pushTable(0);
  pushTable(13);
  pushRows(2);
  pushTable(blocksize);
  pushRows(blocksize);
  pushTable(1);

  EXPECT_EQ(sorter.size(), allRows.numRows());
  ql::ranges::sort(allRows, SortByOSP{});
  auto result = sortedOutput(sorter);
  EXPECT_THAT(result, ::testing::ElementsAreArray(allRows));
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, pushBlockPreservesOrderInCompressor) {
  // Test the static as well as the dynamic instantiation.
  testCompressedExternalIdTablePushBlock<NUM_COLS>();
  testCompressedExternalIdTablePushBlock<0>();
}

// _____________________________________________________________________________
TEST(CompressedExternalIdTable, pushEmptyBlockIsNoOp) {
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  // Choose the memory limit such that exactly 4 rows fit into a single block.
  constexpr size_t blocksize = 4;
  auto memory = memoryForBlocksize(blocksize, NUM_COLS);

  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> sorter{
      filename, NUM_COLS, memory, alloc};

  // Pushing an empty table doesn't change the state of the sorter at all.
  IdTable emptyTable{NUM_COLS, alloc};
  sorter.pushBlock(emptyTable);
  sorter.pushBlock(emptyTable);
  EXPECT_EQ(sorter.size(), 0U);

  // Pushing after the empty pushes still works. Note that in total fewer than
  // `blocksize` rows are pushed, so no complete block is ever written to disk
  // and the sorter takes its "everything fits into a single block" shortcut. If
  // the empty pushes had created a spurious block, then an internal correctness
  // check in `transformAndPushLastBlock` would fail here.
  IdTable table = createRandomlyFilledIdTable(blocksize - 1, NUM_COLS);
  sorter.pushBlock(table);
  sorter.pushBlock(emptyTable);
  EXPECT_EQ(sorter.size(), blocksize - 1);

  auto result = sortedOutput(sorter);
  EXPECT_EQ(result.numRows(), blocksize - 1);
  EXPECT_THAT(result, ::testing::ElementsAreArray(sortedCopy(table)));
}

// _____________________________________________________________________________
// The block boundaries that are used internally are not directly observable,
// but the error message of the memory check in the merging phase contains the
// number of blocks that have to be merged. Use this to verify that `pushBlock`
// splits its input into exactly the same blocks as repeated calls to `push`.
TEST(CompressedExternalIdTable, pushBlockCreatesSameBlocksAsRowWisePush) {
  auto alloc = ad_utility::testing::makeAllocator();
  // The memory limits below are deliberately too small for the merging phase,
  // s.t. an exception that contains the number of blocks is thrown.
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(false);

  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };

  using Sorter =
      ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS>;
  auto consume = [](Sorter& sorter) {
    auto blocks = sorter.getSortedOutput(std::nullopt);
    return idTableFromBlockGenerator(blocks);
  };

  // Note: `numRows` has to be at least `blocksize`, because otherwise no block
  // at all is written to disk and the merging phase (and with it the memory
  // check) is skipped completely.
  auto runTestForBlocksize = [&](size_t blocksize, size_t numRows,
                                 source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    SCOPED_TRACE(
        absl::StrCat("blocksize = ", blocksize, ", numRows = ", numRows));
    // The memory of the sorter includes the memory of the sort of a block,
    // see `RowMajorBlockSorter::sortBytesPerRow`.
    auto memory = memoryForBlocksize(
        blocksize, NUM_COLS,
        ad_utility::RowMajorBlockSorter<SortByOSP>::sortBytesPerRow(NUM_COLS));
    // Each time `blocksize` rows have accumulated, a block is written to disk.
    // A possible remainder becomes one additional block.
    size_t expectedNumBlocks = (numRows + blocksize - 1) / blocksize;
    auto matcher = ::testing::ContainsRegex(
        absl::StrCat("merging ", expectedNumBlocks, " blocks"));

    IdTable table = createRandomlyFilledIdTable(numRows, NUM_COLS);
    {
      Sorter rowWise{filename, NUM_COLS, memory, alloc};
      for (const auto& row : table) {
        rowWise.push(row);
      }
      AD_EXPECT_THROW_WITH_MESSAGE(consume(rowWise), matcher);
    }
    {
      Sorter blockWise{filename, NUM_COLS, memory, alloc};
      blockWise.pushBlock(table);
      AD_EXPECT_THROW_WITH_MESSAGE(consume(blockWise), matcher);
    }
  };

  runTestForBlocksize(4, 4);
  runTestForBlocksize(4, 8);
  runTestForBlocksize(4, 9);
  runTestForBlocksize(4, 40);
  runTestForBlocksize(4, 43);
  runTestForBlocksize(1, 20);
  runTestForBlocksize(10, 100);
  runTestForBlocksize(10, 101);
}

// _____________________________________________________________________________
// Push the `tables` into a sorter with the given `blocksize`, using one thread
// per table that starts an `asyncPushBlock`, and check that the sorted output
// consists of exactly the rows of all the tables. The `numAdditionalRowWise`
// last rows of the last table are afterwards pushed one by one via `push`, to
// check that the concurrent pushing can be mixed with the sequential one.
void testAsyncPushBlock(const std::vector<IdTable>& tables, size_t blocksize,
                        size_t numAdditionalRowWise = 0,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  SCOPED_TRACE(absl::StrCat("blocksize = ", blocksize));
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);

  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  // The pool has to outlive the sorter, see `setMergeExecutor`.
  net::thread_pool pool{4};
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> sorter{
      filename, NUM_COLS, memoryForBlocksize(blocksize, NUM_COLS), alloc};
  sorter.setMergeExecutor(pool.get_executor(), 4);

  // All the rows that are pushed, which is what the sorted output has to
  // consist of.
  IdTable expected{NUM_COLS, alloc};
  for (const auto& table : tables) {
    expected.insertAtEnd(table);
  }

  for (auto& future : asyncPushTestHelpers::pushConcurrently(sorter, tables)) {
    future.get();
  }
  EXPECT_EQ(sorter.size(), expected.numRows());

  const auto& lastTable = tables.back();
  AD_CONTRACT_CHECK(numAdditionalRowWise <= lastTable.numRows());
  for (size_t i = lastTable.numRows() - numAdditionalRowWise;
       i < lastTable.numRows(); ++i) {
    sorter.push(lastTable[i]);
    expected.push_back(lastTable[i]);
  }
  EXPECT_EQ(sorter.size(), expected.numRows());

  ql::ranges::sort(expected, SortByOSP{});
  auto result = sortedOutput(sorter);
  EXPECT_THAT(result, ::testing::ElementsAreArray(expected));
}

// _____________________________________________________________________________
// `asyncPushBlock` may be called from several threads at the same time, and
// the result is the same as if the rows had been pushed sequentially (the order
// of the rows within a block is arbitrary, but the sorter sorts them anyway).
TEST(CompressedExternalIdTable, asyncPushBlock) {
  std::vector<IdTable> tables;
  for (size_t i = 0; i < 8; ++i) {
    tables.push_back(createRandomlyFilledIdTable(500 + 37 * i, NUM_COLS));
  }
  // A blocksize that is much larger than a single table, one that is much
  // smaller, and the degenerate case of a single row per block.
  testAsyncPushBlock(tables, 10'000);
  testAsyncPushBlock(tables, 64);
  testAsyncPushBlock(tables, 1);
  // The pushes are so few that they never fill a single block, so the sorter
  // takes its "everything fits into a single block" shortcut.
  testAsyncPushBlock(tables, 100'000);
  // Mixing the concurrent pushes with sequential ones.
  testAsyncPushBlock(tables, 64, 20);
  testAsyncPushBlock(tables, 100'000, 20);
}

// Test that the merge executor can be changed when the pending rows of an
// `asyncPushBlock` complete a block, which `setMergeExecutor` then hands to the
// background thread. The sort of that block must not run concurrently to the
// change of its executor (which the thread sanitizer checks).
TEST(CompressedExternalIdTable, setMergeExecutorWithPendingAsyncPush) {
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };

  // The pools have to outlive the sorter, see `setMergeExecutor`.
  constexpr size_t blocksize = 1000;
  net::thread_pool pool{4};
  net::thread_pool otherPool{2};
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, NUM_COLS> sorter{
      filename, NUM_COLS,
      memoryForBlocksize(
          blocksize, NUM_COLS,
          ad_utility::RowMajorBlockSorter<SortByOSP>::sortBytesPerRow(
              NUM_COLS)),
      alloc};
  sorter.setMergeExecutor(pool.get_executor(), 4);

  // Neither the rows of the `pushBlock` nor those of the `asyncPushBlock` fill
  // a block, but together they do.
  std::vector<IdTable> tables;
  tables.push_back(createRandomlyFilledIdTable(600, NUM_COLS));
  tables.push_back(createRandomlyFilledIdTable(700, NUM_COLS));
  sorter.pushBlock(tables[0]);
  sorter
      .asyncPushBlock(asyncPushTestHelpers::viewOf(tables[1]), net::use_future)
      .get();
  sorter.setMergeExecutor(otherPool.get_executor(), 2);

  // The sorted output consists of exactly the rows of both tables.
  IdTable expected{NUM_COLS, alloc};
  expected.insertAtEnd(tables[0]);
  expected.insertAtEnd(tables[1]);
  ql::ranges::sort(expected, SortByOSP{});
  EXPECT_THAT(sortedOutput(sorter), ::testing::ElementsAreArray(expected));
}

// Test that the callback of `makeAsyncPushBlockCallback` pushes its blocks via
// `asyncPushBlock` (also from several threads at the same time), keeps them
// alive until the push has completed, and reports the completion to its `done`
// callback.
TEST(CompressedExternalIdTable, makeAsyncPushBlockCallback) {
  // A sorter with a merge executor (the pool has to outlive the sorter, see
  // `setMergeExecutor`).
  auto alloc = ad_utility::testing::makeAllocator();
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".dat");
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  net::thread_pool pool{4};
  ad_utility::CompressedExternalIdTableSorter<SortByOSP, 0> sorter{
      filename, NUM_COLS, memoryForBlocksize(64, NUM_COLS), alloc};
  sorter.setMergeExecutor(pool.get_executor(), 4);
  auto callback = sorter.makeAsyncPushBlockCallback();

  // Push eight random blocks through the callback from eight threads at the
  // same time.
  IdTable expected{NUM_COLS, alloc};
  std::vector<std::future<void>> results;
  {
    std::vector<ad_utility::JThread> threads;
    for (size_t i = 0; i < 8; ++i) {
      auto table = createRandomlyFilledIdTable(200 + 37 * i, NUM_COLS);
      expected.insertAtEnd(table);
      // Only the callback holds on to the block, so it has to keep it alive.
      auto block = std::make_shared<const IdTableStatic<0>>(std::move(table));
      // The `done` callback rethrows the exception of the push (if any) into
      // the future of the task.
      std::packaged_task<void(std::exception_ptr)> done{
          [](std::exception_ptr e) {
            if (e) {
              std::rethrow_exception(e);
            }
          }};
      results.push_back(done.get_future());
      threads.emplace_back([&callback, block = std::move(block),
                            done = std::move(done)]() mutable {
        callback(
            std::move(block),
            absl::AnyInvocable<void(std::exception_ptr) &&>{std::move(done)});
      });
    }
  }

  // Every push completes without an exception, and the sorter holds exactly
  // the pushed rows.
  for (auto& result : results) {
    EXPECT_NO_THROW(result.get());
  }
  EXPECT_EQ(sorter.size(), expected.numRows());
  ql::ranges::sort(expected, SortByOSP{});
  EXPECT_THAT(sortedOutput(sorter), ::testing::ElementsAreArray(expected));
}

// The tests below cover the output of the sorter as the input of an external
// merge (`finishAndGetRunsInput`) and as the input of a merge into a sink
// (`mergeToSink`).
namespace {
template <size_t NumStaticCols = NUM_COLS>
using OspSorter =
    ad_utility::CompressedExternalIdTableSorter<SortByOSP, NumStaticCols>;
using SorterBlock = IdTableStatic<NUM_COLS>;

// Push `numRows` random rows with `NUM_COLS` columns to the `sorter` and
// return them sorted, which is the expected output of the `sorter`.
template <typename Sorter>
CopyableIdTable<NUM_COLS> pushRandomRows(Sorter& sorter, size_t numRows) {
  CopyableIdTable<NUM_COLS> table =
      createRandomlyFilledIdTable(numRows, NUM_COLS).toStatic<NUM_COLS>();
  for (const auto& row : table) {
    sorter.push(row);
  }
  ql::ranges::sort(table, SortByOSP{});
  return table;
}

// Return the concatenation of the `blocks`.
template <typename Blocks>
CopyableIdTable<NUM_COLS> concatenateBlocks(Blocks&& blocks) {
  CopyableIdTable<NUM_COLS> result{NUM_COLS,
                                   ad_utility::testing::makeAllocator()};
  for (const auto& block : blocks) {
    for (const auto& row : block) {
      result.push_back(row);
    }
  }
  return result;
}
}  // namespace

// Test the getters that a caller needs to configure a merge of the runs.
TEST(CompressedExternalIdTable, numColumnsAndInputBlockSizePerColumn) {
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  OspSorter<0> sorter{filename, 5, 10_kB, ad_utility::testing::makeAllocator(),
                      3_kB};
  EXPECT_EQ(sorter.numColumns(), 5u);
  EXPECT_EQ(sorter.inputBlockSizePerColumn(), 3_kB);
}

// Test `finishAndGetRunsInput` for many runs, a single run (which it has to
// write to disk first, because the sorter keeps it in memory), and no run at
// all.
TEST(CompressedExternalIdTable, finishAndGetRunsInput) {
  using namespace ad_utility::parallelBlockMerge;
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  // A sorter whose blocks hold 100 rows for the input of 5'000 rows, and all
  // the rows otherwise.
  auto makeSorter = [&filename](size_t numRows) {
    return OspSorter<>{
        filename, NUM_COLS,
        memoryForBlocksize(
            numRows == 5'000 ? 100 : 10'000, NUM_COLS,
            ad_utility::RowMajorBlockSorter<SortByOSP>::sortBytesPerRow(
                NUM_COLS)),
        ad_utility::testing::makeAllocator(), 5_kB};
  };
  for (size_t numRows : {5'000u, 100u, 0u}) {
    auto sorter = makeSorter(numRows);
    auto expected = pushRandomRows(sorter, numRows);
    {
      auto input = sorter.finishAndGetRunsInput();
      EXPECT_EQ(input.numRuns(), numRows == 5'000 ? 50u
                                 : numRows == 100 ? 1u
                                                  : 0u);
      auto merged = serialBlockMergeToRange<true>(std::move(input), SortByOSP{},
                                                  MergeOptions{});
      EXPECT_THAT(concatenateBlocks(merged),
                  ::testing::ElementsAreArray(expected))
          << numRows;
    }
    // Afterwards the sorter can neither be merged nor be finished again, but
    // it can be cleared and reused.
    EXPECT_ANY_THROW(sorter.finishAndGetRunsInput());
    EXPECT_ANY_THROW(sorter.getSortedBlocks());
    sorter.clear();
    auto expected2 = pushRandomRows(sorter, 300);
    EXPECT_THAT(concatenateBlocks(sorter.getSortedBlocks()),
                ::testing::ElementsAreArray(expected2));
  }

  // Without `moveResultOnMerge()` the sorter can still merge its runs itself
  // afterwards, also the single run that `finishAndGetRunsInput` wrote to disk.
  for (size_t numRows : {5'000u, 100u}) {
    auto sorter = makeSorter(numRows);
    sorter.moveResultOnMerge() = false;
    auto expected = pushRandomRows(sorter, numRows);
    { auto input = sorter.finishAndGetRunsInput(); }
    EXPECT_THAT(concatenateBlocks(sorter.getSortedBlocks()),
                ::testing::ElementsAreArray(expected))
        << numRows;
  }
}

// `mergeToSink` uses the parallel merge, which is not available in the C++17
// backports mode.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
namespace {
using parallelBlockMergeTestHelpers::CollectingBlockSink;
using parallelBlockMergeTestHelpers::sharedTestExecutor;
using CollectingSink = CollectingBlockSink<SorterBlock>;

// Return a factory for `mergeToSink` that creates a `CollectingSink` on the
// `executor` and stores it in `out`.
auto collectingSinkFactory(ql::any_io_executor executor,
                           std::shared_ptr<CollectingSink>& out) {
  return [executor = std::move(executor), &out](size_t numChunks) {
    out = std::make_shared<CollectingSink>(executor, numChunks);
    return out;
  };
}

// A `CollectingSink` that completes `asyncFinishChunk` only once the `gate` is
// open, to check that `mergeToSink` waits for the sink.
class GatedSink : public ad_utility::NoCopyNoMove {
 public:
  CollectingSink inner_;

 private:
  // The executor on which `asyncFinishChunk` waits for the `gate_`. It must
  // not be the executor of `inner_`, which completes the waiting operation.
  ql::any_io_executor gateExecutor_;
  std::shared_future<void> gate_;

 public:
  GatedSink(ql::any_io_executor executor, ql::any_io_executor gateExecutor,
            size_t numChunks, std::shared_future<void> gate)
      : inner_{std::move(executor), numChunks},
        gateExecutor_{std::move(gateExecutor)},
        gate_{std::move(gate)} {}

  // ________________________________________________________________________
  bool stopRequested() const noexcept { return inner_.stopRequested(); }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncPush(size_t chunkIndex, SorterBlock block,
                 CompletionToken&& completionToken) {
    return inner_.asyncPush(chunkIndex, std::move(block),
                            AD_FWD(completionToken));
  }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncFinishChunk(size_t chunkIndex, CompletionToken&& completionToken) {
    return ad_utility::runFunctionOnExecutor(
        gateExecutor_,
        [this, chunkIndex] {
          gate_.wait();
          return inner_.asyncFinishChunk(chunkIndex, net::use_future).get();
        },
        AD_FWD(completionToken));
  }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncPushException(std::exception_ptr exception,
                          CompletionToken&& completionToken) {
    return inner_.asyncPushException(std::move(exception),
                                     AD_FWD(completionToken));
  }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncStop(CompletionToken&& completionToken) {
    return inner_.asyncStop(AD_FWD(completionToken));
  }
};
static_assert(
    ad_utility::parallelBlockMerge::SinkConcept<GatedSink, SorterBlock>);

// A `CollectingSink` whose `asyncFinishChunk` fails with a
// `TestException`, to check that `mergeToSink` reports a sink that fails
// to finish its chunk.
class FailingSink : public ad_utility::NoCopyNoMove {
 public:
  CollectingSink inner_;

 private:
  ql::any_io_executor executor_;

 public:
  FailingSink(ql::any_io_executor executor, size_t numChunks)
      : inner_{executor, numChunks}, executor_{std::move(executor)} {}

  // ________________________________________________________________________
  bool stopRequested() const noexcept { return inner_.stopRequested(); }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncPush(size_t chunkIndex, SorterBlock block,
                 CompletionToken&& completionToken) {
    return inner_.asyncPush(chunkIndex, std::move(block),
                            AD_FWD(completionToken));
  }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncFinishChunk([[maybe_unused]] size_t chunkIndex,
                        CompletionToken&& completionToken) {
    return ad_utility::runFunctionOnExecutor(
        executor_, []() -> bool { throw TestException{"finishChunk failed"}; },
        AD_FWD(completionToken));
  }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncPushException(std::exception_ptr exception,
                          CompletionToken&& completionToken) {
    return inner_.asyncPushException(std::move(exception),
                                     AD_FWD(completionToken));
  }

  // ________________________________________________________________________
  template <typename CompletionToken>
  auto asyncStop(CompletionToken&& completionToken) {
    return inner_.asyncStop(AD_FWD(completionToken));
  }
};
static_assert(
    ad_utility::parallelBlockMerge::SinkConcept<FailingSink, SorterBlock>);

// Check that the `sink` received every chunk exactly once and that the
// concatenation of its chunks is the `expected` table.
void expectSinkResult(const CollectingSink& sink,
                      const CopyableIdTable<NUM_COLS>& expected,
                      source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto tr = generateLocationTrace(l);
  sink.rethrowIfException();
  for (const auto& chunk : sink.chunks()) {
    EXPECT_EQ(chunk.numSentinels_, 1u);
    for (const auto& block : chunk.blocks_) {
      EXPECT_FALSE(block.empty());
    }
  }
  auto getBlocks = [](const CollectingSink::Chunk& chunk) -> const auto& {
    return chunk.blocks_;
  };
  EXPECT_THAT(
      concatenateBlocks(sink.chunks() | ql::views::transform(getBlocks) |
                        ql::views::join),
      ::testing::ElementsAreArray(expected));
}

// The configuration of a sorter in the tests of `mergeToSink`: the number of
// rows that are pushed, and the number of rows per block of the sorter.
struct MergeToSinkCase {
  size_t numRows_;
  size_t blockSize_;
};
// Many runs, a single block that is merged without a merge, and no rows.
constexpr std::array mergeToSinkCases{MergeToSinkCase{20'000, 100},
                                      MergeToSinkCase{100, 10'000},
                                      MergeToSinkCase{0, 10'000}};
}  // namespace

// Test `mergeToSink` for many runs (merged in several chunks), a single block
// (pushed as the only chunk without a merge) and no rows at all.
TEST(CompressedExternalIdTable, mergeToSink) {
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  constexpr size_t numThreads = 4;
  // NOTE: The pool has to outlive the sorter, see `setMergeExecutor`.
  net::thread_pool pool{numThreads};
  for (auto [numRows, blockSize] : mergeToSinkCases) {
    OspSorter<> sorter{filename, NUM_COLS,
                       memoryForBlocksize(blockSize, NUM_COLS),
                       ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(pool.get_executor(), numThreads);
    auto expected = pushRandomRows(sorter, numRows);
    std::shared_ptr<CollectingSink> sink;
    sorter.mergeToSink(collectingSinkFactory(sharedTestExecutor(), sink)).get();
    ASSERT_NE(sink, nullptr);
    if (numRows > blockSize) {
      // The runs are really merged, in several chunks.
      EXPECT_GT(sink->chunks().size(), 1u);
    } else {
      // The single block is pushed as a single chunk (without a block if
      // there are no rows at all).
      ASSERT_EQ(sink->chunks().size(), 1u);
      EXPECT_EQ(sink->chunks().at(0).blocks_.size(), numRows == 0 ? 0u : 1u);
    }
    expectSinkResult(*sink, expected);
    // With `moveResultOnMerge()` (the default) the result can only be merged
    // once.
    EXPECT_ANY_THROW(
        sorter.mergeToSink(collectingSinkFactory(sharedTestExecutor(), sink)));
  }
}

// Test that the future of `mergeToSink` becomes ready only once the sink has
// finished its chunks, and that the result can be merged several times without
// `moveResultOnMerge()`.
TEST(CompressedExternalIdTable, mergeToSinkWaitsForTheSink) {
  using namespace std::chrono_literals;
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  constexpr size_t numThreads = 4;
  net::thread_pool pool{numThreads};
  net::thread_pool gatePool{2};
  for (auto [numRows, blockSize] : mergeToSinkCases) {
    OspSorter<> sorter{filename, NUM_COLS,
                       memoryForBlocksize(blockSize, NUM_COLS),
                       ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(pool.get_executor(), numThreads);
    sorter.moveResultOnMerge() = false;
    auto expected = pushRandomRows(sorter, numRows);
    // Without `moveResultOnMerge()` the result can be merged several times.
    for (size_t i = 0; i < 2; ++i) {
      std::promise<void> gate;
      std::shared_ptr<GatedSink> sink;
      auto merged = sorter.mergeToSink([&](size_t numChunks) {
        sink = std::make_shared<GatedSink>(sharedTestExecutor(),
                                           gatePool.get_executor(), numChunks,
                                           gate.get_future().share());
        return sink;
      });
      // The future is not ready while the gate is closed.
      EXPECT_EQ(merged.wait_for(50ms), std::future_status::timeout);
      gate.set_value();
      merged.get();
      ASSERT_NE(sink, nullptr);
      expectSinkResult(sink->inner_, expected);
    }
    // Once the future is ready, the sorter can be cleared and reused.
    sorter.clear();
    auto expected2 = pushRandomRows(sorter, 300);
    EXPECT_THAT(concatenateBlocks(sorter.getSortedBlocks()),
                ::testing::ElementsAreArray(expected2));
  }
}

// Test that the future of `mergeToSink` rethrows the exception of a sink that
// fails to finish the single chunk of a result that needs no merge, and that
// the merge is ended on this path, so that the result can be merged again.
TEST(CompressedExternalIdTable, mergeToSinkRethrowsSinkFailure) {
  std::string filename = gtestCurrentTestName() + ".dat";
  absl::Cleanup cleanup = [&filename] {
    ad_utility::deleteFile(filename, false);
  };
  auto ignoreMemoryLimit = setIgnoreMemoryLimit(true);
  constexpr size_t numThreads = 4;
  net::thread_pool pool{numThreads};
  // The cases with a single block (one chunk without a merge) and no rows.
  for (auto [numRows, blockSize] : mergeToSinkCases) {
    if (numRows > blockSize) {
      continue;
    }
    OspSorter<> sorter{filename, NUM_COLS,
                       memoryForBlocksize(blockSize, NUM_COLS),
                       ad_utility::testing::makeAllocator(), 5_kB};
    sorter.setMergeExecutor(pool.get_executor(), numThreads);
    sorter.moveResultOnMerge() = false;
    auto expected = pushRandomRows(sorter, numRows);
    auto merged = sorter.mergeToSink([](size_t numChunks) {
      return std::make_shared<FailingSink>(sharedTestExecutor(), numChunks);
    });
    EXPECT_THROW(merged.get(), TestException);
    // The failed merge has been ended, so the result can be merged again.
    std::shared_ptr<CollectingSink> sink;
    sorter.mergeToSink(collectingSinkFactory(sharedTestExecutor(), sink)).get();
    ASSERT_NE(sink, nullptr);
    expectSinkResult(*sink, expected);
  }
}
#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
