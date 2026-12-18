// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#ifndef QLEVER_COMPRESSEDEXTERNALIDTABLE_H
#define QLEVER_COMPRESSEDEXTERNALIDTABLE_H

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <atomic>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <optional>
#include <utility>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "engine/CallFixedSize.h"
#include "engine/idTable/AsyncIdTablePusher.h"
#include "engine/idTable/BlockSorter.h"
#include "engine/idTable/ExternalIdTableSorterMergeConfig.h"
#include "engine/idTable/IdColumnByteIO.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/RowMajorBlock.h"
#include "util/AsyncStream.h"
#include "util/CancellationHandle.h"
#include "util/CompilerWarnings.h"
#include "util/ExceptionHandling.h"
#include "util/File.h"
#include "util/GlobalExecutor.h"
#include "util/InputRangeUtils.h"
#include "util/Iterators.h"
#include "util/Log.h"
#include "util/NoCopyNoMove.h"
#include "util/ParallelExecutor.h"
#include "util/Synchronized.h"
#include "util/Timer.h"
#include "util/TransparentFunctors.h"
#include "util/UniqueCleanup.h"
#include "util/Views.h"
#include "util/compressionUsingZstd/ZstdContext.h"
#include "util/memorySize/MemorySize.h"
#include "util/parallelBlockMerge/ParallelBlockMerge.h"
#include "util/views/ChunkedIotaView.h"

namespace ad_utility {

namespace compressedExternalIdTable::detail {
template <typename B, typename R>
CPP_requires(HasPushBackRequires, requires(B& b, const R& r)(b.push_back(r)));

template <typename B, typename R>
CPP_concept HasPushBack = CPP_requires_ref(HasPushBackRequires, B, R);
}  // namespace compressedExternalIdTable::detail

using namespace ad_utility::memory_literals;

// The default size for compressed blocks in the following classes.
static constexpr ad_utility::MemorySize DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE =
    500_kB;

// A class that stores a sequence of `IdTable`s in a file. Each `IdTable` is
// compressed blockwise. Typically, the blocksize is much smaller than the size
// of a single `IdTable`, such that there are multiple blocks per `IdTable`.
// This is an important building block for an external merge sort implementation
// where we want very large pre-sorted `IdTables` over which we need to
// incrementally iterate (hence the smaller blocks for compression). These
// tables all have the same number of columns, so they can be thought of as
// large blocks of a very large `IdTable` which is formed by the concatenation
// of the single tables.
class CompressedExternalIdTableWriter {
 private:
  // Metadata for a compressed block of bytes. A block is a contiguous part of a
  // column of an `IdTable`.
  struct CompressedBlockMetadata {
    // The sizes are in Bytes.
    size_t compressedSize_;
    size_t uncompressedSize_;
    size_t offsetInFile_;
    // If set, all the entries of the block have this value, and nothing was
    // written to the file for the block. Such blocks are frequent (for
    // example the graph column, or the first column of a permutation with few
    // distinct values) and are thus neither compressed nor decompressed.
    std::optional<Id> constantValue_ = std::nullopt;
  };

  // The filename and actual file to which the `IdTable` is written .
  std::string filename_;
  // The ZSTD compression level of the blocks, see `setCompressionLevel`.
  int compressionLevel_ = compressedExternalIdTable::DEFAULT_RUN_COMPRESSION;
  // The offset at which the next block is written. The blocks are written
  // with the positioned `File::write`, so a thread only has to reserve its
  // range here, see `compressAndWriteBlockOfColumn`.
  std::atomic<off_t> nextOffset_{0};
  ad_utility::Synchronized<ad_utility::File, std::shared_mutex> file_{filename_,
                                                                      "w+"};
  // The ZSTD context and compression buffer of each thread that compresses or
  // decompresses blocks.
  ad_utility::ThreadLocalZstdContext zstdContext_;
  // For a single column, the concatenation of the blocks for that column of all
  // `IdTables`.
  using ColumnMetadata = std::vector<CompressedBlockMetadata>;

  // The `ColumnMetadata` of each column.
  std::vector<ColumnMetadata> blocksPerColumn_;
  // For each contained `IdTable` contains the index in the `ColumnMetadata`
  // where the blocks of this table begin.
  std::vector<size_t> startOfSingleIdTables_;

  // For each block (indexed exactly like the `ColumnMetadata` of a single
  // column), the first and the last row of that block. This metadata is
  // required for the parallel merger.
  std::vector<std::pair<IdTable::row_type, IdTable::row_type>>
      firstAndLastRowPerBlock_;

  ad_utility::AllocatorWithLimit<Id> allocator_;
  // Each column of each `IdTable` will be split up into blocks of this size and
  // then separately compressed and stored. Has to be chosen s.t. it is much
  // smaller than the size of the single `IdTables` and  large enough to make
  // the used compression algorithm work well.
  ad_utility::MemorySize blockSizeUncompressed_ =
      DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE;

  // Keep track of the number of active output generators to detect whether we
  // are currently reading from the file and it is thus unsafe to add to the
  // contents.
  // NOTE: This is an atomic, because it is accessed concurrently in the
  // parallel merge.
  std::atomic<size_t> numActiveGenerators_{0};

 public:
  // Constructor. The file at `filename` will be overwritten. Each of the
  // `IdTables` that will be passed in has to have exactly `numCols` columns.
  explicit CompressedExternalIdTableWriter(
      std::string filename, size_t numCols,
      ad_utility::AllocatorWithLimit<Id> allocator,
      ad_utility::MemorySize blockSizeUncompressed =
          DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE)
      : filename_{std::move(filename)},
        blocksPerColumn_(numCols),
        allocator_{std::move(allocator)},
        blockSizeUncompressed_(blockSizeUncompressed) {}

  // Destructor. Deletes the stored file.
  ~CompressedExternalIdTableWriter() {
    file_.wlock()->close();
    ad_utility::deleteFile(filename_);
  }

  // Simple getters for the stored allocator and the number of columns;
  const auto& allocator() const { return allocator_; }
  size_t numColumns() const { return blocksPerColumn_.size(); }
  // The name of the file that the `IdTable`s are written to. Other temporary
  // files of the same sorter derive their names from it.
  const std::string& filename() const { return filename_; }
  const MemorySize& blockSizeUncompressed() const {
    return blockSizeUncompressed_;
  }

  // Set the ZSTD compression level of the blocks that are written from now
  // on. The default is `DEFAULT_RUN_COMPRESSION`. Must not be called while a
  // block is being written.
  //
  // NOTE: The blocks are typically read back exactly once, so a fast level is
  // appropriate. A negative level (see `MERGE_PHASE_SPILL_COMPRESSION`) is
  // even faster at the price of larger files. The decompression does not
  // depend on the level.
  void setCompressionLevel(int level) { compressionLevel_ = level; }

  // Store a block that is stored as rows (see `RowMajorBlock`), exactly like
  // `writeIdTable` stores an `IdTable` with the same rows.
  //
  // NOTE: The unit of parallelism is a block of rows with all its columns
  // (and not a single column of a block as in `writeIdTable`), because each
  // column first has to be gathered from the rows of the block, which is
  // cheap only as long as those rows are in the cache of the thread.
  void writeRowMajorBlock(const RowMajorBlock& table) {
    writeRowMajorBlock(table, 0, table.numRows());
  }

  // Store the rows `[beginRow, endRow)` of the `table` as a table of their own.
  void writeRowMajorBlock(const RowMajorBlock& table, size_t beginRow,
                          size_t endRow) {
    if (beginRow == endRow) {
      return;
    }
    const BlockLayout layout = prepareWrite(table, beginRow, endRow);
    ad_utility::runIndexedTasksOnExecutor(
        ad_utility::globalExecutor(), ad_utility::globalExecutorNumThreads(),
        layout.numBlocks_,
        [this, &table, &layout, beginRow, endRow](size_t blockIdx) {
          // The columns of the block, one after the other.
          static thread_local std::vector<Id> columns;
          const size_t lower = beginRow + blockIdx * layout.blockSize_;
          const size_t upper = std::min(lower + layout.blockSize_, endRow);
          AD_CORRECTNESS_CHECK(lower < upper);
          const size_t numRows = upper - lower;
          columns.resize(numRows * numColumns());
          std::array<Id*, RowMajorBlock::MAX_NUM_COLUMNS> targets{};
          for (size_t columnIdx = 0; columnIdx < numColumns(); ++columnIdx) {
            targets[columnIdx] = columns.data() + columnIdx * numRows;
          }
          table.extractColumns(
              lower, numRows,
              ql::span<Id* const>{targets.data(), numColumns()});
          for (size_t columnIdx = 0; columnIdx < numColumns(); ++columnIdx) {
            compressAndWriteColumnOfBlock(
                ql::span<const Id>{targets[columnIdx], numRows}, blockIdx,
                columnIdx, layout);
          }
        });
  }

  // Store an `idTable`. The blocks of all its columns are compressed and
  // written in parallel, see `compressAndWriteBlockOfColumn`.
  void writeIdTable(const IdTable& table) {
    const BlockLayout layout = prepareWrite(table);
    // Compress and write the (block, column) pairs of the `table` as tasks on
    // the global thread pool, in the order of the blocks (and within a block,
    // in the order of the columns).
    //
    // NOTE: The unit of parallelism is a single column of a single block. The
    // columns of a table are typically few, while its blocks are many, so the
    // tasks are small enough to keep all the threads of the pool busy until the
    // very end of the table. Starting the tasks in the order of the blocks
    // makes the parts that are later read together (see `readBlockSequential`)
    // tend to end up close to each other in the file.
    ad_utility::runIndexedTasksOnExecutor(
        ad_utility::globalExecutor(), ad_utility::globalExecutorNumThreads(),
        layout.numBlocks_ * numColumns(),
        [this, &table, &layout](size_t taskIdx) {
          compressAndWriteBlockOfColumn(table, taskIdx / numColumns(),
                                        taskIdx % numColumns(), layout);
        });
  }

 private:
  // Where the blocks of the table that is currently being written live in the
  // `blocksPerColumn_`, how many of them there are, and how many rows each of
  // them has (the last one may have fewer).
  struct BlockLayout {
    size_t firstBlockIdx_;
    size_t numBlocks_;
    size_t blockSize_;
  };

  // Check that the `table` can be written, make room for the metadata of its
  // blocks, and store the first and the last row of each of its blocks.
  //
  // NOTE: The first and the last row of a block have to be stored here and not
  // inside the per-column tasks of `writeIdTable`, because each of those tasks
  // only sees a single column.
  template <typename Table>
  BlockLayout prepareWrite(const Table& table) {
    return prepareWrite(table, 0, table.numRows());
  }
  template <typename Table>
  BlockLayout prepareWrite(const Table& table, size_t beginRow, size_t endRow) {
    if (numActiveGenerators_ != 0) {
      AD_THROW(
          "Trying to call `writeIdTable` on an "
          "`CompressedExternalIdTableWriter` that is currently being iterated "
          "over");
    }
    AD_CONTRACT_CHECK(table.numColumns() == numColumns());
    size_t blockSize =
        blockSizeUncompressed_.getBytes() / BYTES_PER_ID_COLUMN_ENTRY;
    AD_CONTRACT_CHECK(blockSize > 0);
    size_t firstBlockIdx = blocksPerColumn_.at(0).size();
    startOfSingleIdTables_.push_back(firstBlockIdx);
    // Store the first and the last row of each block, which a merge of the runs
    // needs to split them into disjoint ranges, see
    // `firstAndLastRowPerBlock_`.
    size_t numBlocks = 0;
    for (auto [lower, upper] : chunkedIotaView(beginRow, endRow, blockSize)) {
      firstAndLastRowPerBlock_.emplace_back(table[lower], table[upper - 1]);
      ++numBlocks;
    }
    // Make room for the metadata of the new blocks. The tasks of
    // `writeIdTable` then only *assign* to those elements (each task to an
    // element of its own), so that no synchronization is needed for the
    // metadata.
    for (auto& blockMetadata : blocksPerColumn_) {
      blockMetadata.resize(firstBlockIdx + numBlocks);
    }
    return {firstBlockIdx, numBlocks, blockSize};
  }

  // Compress the part of the `columnIdx`-th column of the `table` that belongs
  // to the block with index `blockIdx` (counted relative to the `table`), write
  // it to the file, and store the resulting metadata. This function may be
  // called concurrently for arbitrary combinations of `blockIdx` and
  // `columnIdx`.
  //
  // NOTE: The concurrent calls need no synchronization among each other: each
  // call first reserves a range of the file of its own (via the `nextOffset_`)
  // and then writes to it with the positioned `File::write`, which only needs
  // a shared lock, and the metadata of each block is stored in an element of
  // its own, which `prepareWrite` has allocated beforehand.
  void compressAndWriteBlockOfColumn(const IdTable& table, size_t blockIdx,
                                     size_t columnIdx,
                                     const BlockLayout& layout) {
    decltype(auto) column = table.getColumn(columnIdx);
    size_t lower = blockIdx * layout.blockSize_;
    size_t upper = std::min(lower + layout.blockSize_, column.size());
    AD_CORRECTNESS_CHECK(lower < upper);
    compressAndWriteColumnOfBlock(column.subspan(lower, upper - lower),
                                  blockIdx, columnIdx, layout);
  }

  // Return true iff the `column` is not empty and all its entries are equal.
  template <typename Column>
  static bool isConstantColumn(const Column& column) {
    const size_t size = column.size();
    if (size == 0) {
      return false;
    }
    const auto first = column[0].getBits();
    // NOTE: The inner loop has no early exit, so that it can be vectorized.
    // Most columns that are not constant already differ in the first chunk.
    static constexpr size_t chunkSize = 256;
    for (size_t begin = 0; begin < size; begin += chunkSize) {
      const size_t end = std::min(begin + chunkSize, size);
      std::remove_const_t<decltype(first)> difference = 0;
      for (size_t i = begin; i < end; ++i) {
        difference |= column[i].getBits() ^ first;
      }
      if (difference != 0) {
        return false;
      }
    }
    return true;
  }

  // Compress the `column` of the block with index `blockIdx` (which is already
  // restricted to the rows of that block), write it to the file, and store the
  // resulting metadata.
  template <typename Column>
  void compressAndWriteColumnOfBlock(const Column& column, size_t blockIdx,
                                     size_t columnIdx,
                                     const BlockLayout& layout) {
    auto uncompressedSize = column.size() * BYTES_PER_ID_COLUMN_ENTRY;
    if (isConstantColumn(column)) {
      blocksPerColumn_.at(columnIdx).at(layout.firstBlockIdx_ + blockIdx) =
          CompressedBlockMetadata{0, uncompressedSize, 0, *column.begin()};
      return;
    }
    auto compressed =
        idColumnByteIO::encode(column, [this](const auto& chunks) {
          return zstdContext_.compressChunks(chunks, compressionLevel_);
        });
    auto offset = nextOffset_.fetch_add(static_cast<off_t>(compressed.size()));
    // NOTE: This throws if not all the bytes could be written.
    file_.rlock()->write(compressed.data(), compressed.size(), offset);
    blocksPerColumn_.at(columnIdx).at(layout.firstBlockIdx_ + blockIdx) =
        CompressedBlockMetadata{compressed.size(), uncompressedSize,
                                static_cast<size_t>(offset)};
  }

 public:
  // Return a vector of generators where the `i-th` generator generates the
  // `i-th` IdTable that was stored. The IdTables are yielded in (smaller)
  // blocks which are `IdTables` themselves.
  template <size_t N = 0>
  std::vector<InputRangeTypeErased<IdTableStatic<N>>> getAllGenerators() {
    file_.wlock()->flush();
    return ad_utility::integerRange(startOfSingleIdTables_.size()) |
           ql::views::transform(
               [this](size_t i) { return makeGeneratorForIdTable<N>(i); }) |
           ::ranges::to_vector;
  }

  // The number of `IdTable`s (= presorted runs) that have been written.
  size_t numIdTables() const { return startOfSingleIdTables_.size(); }

  // The number of blocks of the `IdTable` with the given index.
  size_t numBlocksOfIdTable(size_t idTableIdx) const {
    return endBlockOfIdTable(idTableIdx) -
           startOfSingleIdTables_.at(idTableIdx);
  }

  // The number of rows in the given block of the given `IdTable`.
  size_t numRowsInBlock(size_t idTableIdx, size_t blockIdx) const {
    return numRowsInBlock(globalBlockIdx(idTableIdx, blockIdx));
  }

  // The first row of the given block of the given `IdTable`.
  const IdTable::row_type& firstRowOfBlock(size_t idTableIdx,
                                           size_t blockIdx) const {
    return firstAndLastRowPerBlock_.at(globalBlockIdx(idTableIdx, blockIdx))
        .first;
  }

  // The last row of the given block of the given `IdTable`.
  const IdTable::row_type& lastRowOfBlock(size_t idTableIdx,
                                          size_t blockIdx) const {
    return firstAndLastRowPerBlock_.at(globalBlockIdx(idTableIdx, blockIdx))
        .second;
  }

  // Read and decompress the given block of the given `IdTable`. Thread-safe:
  // the columns are decompressed sequentially, so that this can be called
  // concurrently from many threads without spawning threads of its own.
  template <size_t N = 0>
  IdTableStatic<N> readBlockOfIdTable(size_t idTableIdx,
                                      size_t blockIdx) const {
    return readBlockSequential<N>(globalBlockIdx(idTableIdx, blockIdx));
  }

  // Register a reader that accesses the blocks directly (via
  // `readBlockOfIdTable`), such that the writer knows that it is currently
  // being read from, see `numActiveGenerators_`.
  void registerActiveReader() noexcept { ++numActiveGenerators_; }

  // Unregister a reader that was previously registered via
  // `registerActiveReader`.
  void unregisterActiveReader() noexcept { --numActiveGenerators_; }

  // Flush the underlying file, such that all written blocks become readable.
  void flush() { file_.wlock()->flush(); }

  // Clear the underlying file and completely reset the data structure s.t. it
  // can be reused.
  void clear() {
    if (numActiveGenerators_ > 0) {
      AD_THROW(
          "Trying to call `writeIdTable` on an "
          "`CompressedExternalIdTableWriter` that is currently being iterated "
          "over");
    }
    file_.wlock()->close();
    ad_utility::deleteFile(filename_);
    file_.wlock()->open(filename_, "w+");
    nextOffset_.store(0);
    ql::ranges::for_each(blocksPerColumn_, [](auto& block) { block.clear(); });
    startOfSingleIdTables_.clear();
    firstAndLastRowPerBlock_.clear();
  }

 private:
  // The total number of blocks that were written so far. All the columns are
  // split into blocks at exactly the same row boundaries, so the number of
  // blocks of the first column is the number of blocks of the whole writer.
  size_t numBlocks() const {
    return blocksPerColumn_.empty() ? 0 : blocksPerColumn_.at(0).size();
  }

  // The number of rows in the block with the given global index.
  size_t numRowsInBlock(size_t blockIdx) const {
    return blocksPerColumn_.at(0).at(blockIdx).uncompressedSize_ /
           BYTES_PER_ID_COLUMN_ENTRY;
  }

  // The index (in the `ColumnMetadata` of a single column) of the first block
  // that does NOT belong to the `IdTable` with the given index anymore. This
  // mirrors the logic in `makeGeneratorForIdTable`.
  size_t endBlockOfIdTable(size_t idTableIdx) const {
    AD_CONTRACT_CHECK(idTableIdx < startOfSingleIdTables_.size());
    return idTableIdx + 1 < startOfSingleIdTables_.size()
               ? startOfSingleIdTables_.at(idTableIdx + 1)
               : numBlocks();
  }

  // Translate the index of a block that is local to the `IdTable` with the
  // given index into the corresponding global block index (which is the index
  // into the `ColumnMetadata` of a single column and into
  // `firstAndLastRowPerBlock_`).
  size_t globalBlockIdx(size_t idTableIdx, size_t blockIdx) const {
    size_t global = startOfSingleIdTables_.at(idTableIdx) + blockIdx;
    AD_CONTRACT_CHECK(global < endBlockOfIdTable(idTableIdx));
    return global;
  }

  // Get the block generator for a single IdTable, specified by the `index`.
  template <size_t NumCols = 0>
  InputRangeTypeErased<IdTableStatic<NumCols>> makeGeneratorForIdTable(
      size_t index) {
    size_t firstBlock = startOfSingleIdTables_.at(index);
    size_t lastBlock{index + 1 < startOfSingleIdTables_.size()
                         ? startOfSingleIdTables_.at(index + 1)
                         : blocksPerColumn_.at(0).size()};
    auto readBlocks = ql::views::iota(firstBlock, lastBlock) |
                      ql::views::transform([this](auto blockIdx) {
                        return this->template readBlock<NumCols>(blockIdx);
                      });
    ++numActiveGenerators_;
    auto callback = [this]() noexcept { --numActiveGenerators_; };
    using namespace ad_utility;
    return InputRangeTypeErased{CallbackOnEndView(
        bufferedAsyncView(std::move(readBlocks), 1), callback)};
  }

  // Read and decompress column `columnIdx` of the block at `blockIdx` into
  // `block`. This is the shared per-column kernel used by both `readBlock` and
  // `readBlockSequential`. May be called concurrently, as it only takes a
  // shared lock on the file.
  template <size_t NumCols = 0>
  void decompressColumnIntoBlock(size_t blockIdx, size_t columnIdx,
                                 IdTableStatic<NumCols>& block) const {
    decltype(auto) col = block.getColumn(columnIdx);
    const auto& metaData = blocksPerColumn_.at(columnIdx).at(blockIdx);
    if (metaData.constantValue_.has_value()) {
      ql::ranges::fill(col, metaData.constantValue_.value());
      return;
    }
    // NOTE: The buffer is reused by all the reads of a thread, which avoids an
    // allocation (and the zeroing of the memory) per column of each block.
    static thread_local std::vector<char> compressedBuffer;
    if (compressedBuffer.size() < metaData.compressedSize_) {
      compressedBuffer.resize(metaData.compressedSize_);
    }
    ql::span<const char> compressed{compressedBuffer.data(),
                                    metaData.compressedSize_};
    auto numBytesRead =
        file_.rlock()->read(compressedBuffer.data(), metaData.compressedSize_,
                            metaData.offsetInFile_);
    AD_CORRECTNESS_CHECK(numBytesRead >= 0 &&
                         static_cast<size_t>(numBytesRead) ==
                             metaData.compressedSize_);
    idColumnByteIO::decode(col, [this, &compressed](const auto& buffers) {
      zstdContext_.decompressChunks(compressed, buffers);
    });
  }

  // Allocate and size an IdTableStatic for the block at `blockIdx`.
  template <size_t NumCols = 0>
  IdTableStatic<NumCols> makeBlock(size_t blockIdx) const {
    IdTableStatic<NumCols> block{numColumns(), allocator_};
    block.resize(numRowsInBlock(blockIdx));
    return block;
  }

  // Decompresses the block at the given `blockIdx`. The individual columns are
  // decompressed concurrently.
  template <size_t NumCols = 0>
  IdTableStatic<NumCols> readBlock(size_t blockIdx) const {
    auto block = makeBlock<NumCols>(blockIdx);
    std::vector<std::future<void>> readColumnFutures;
    for (auto i : ql::views::iota(0u, numColumns())) {
      readColumnFutures.push_back(
          std::async(std::launch::async, [this, i, blockIdx, &block]() {
            this->template decompressColumnIntoBlock<NumCols>(blockIdx, i,
                                                              block);
          }));
    }
    for (auto& fut : readColumnFutures) {
      fut.get();
    }
    return block;
  }

  // Like `readBlock`, but decompresses columns sequentially rather than in
  // parallel. This avoids per-block thread creation, making it suitable both
  // for use inside a single persistent background thread (e.g.
  // `runStreamAsync`) and for many threads that read concurrently (see
  // `readBlockOfIdTable`).
  template <size_t NumCols = 0>
  IdTableStatic<NumCols> readBlockSequential(size_t blockIdx) const {
    auto block = makeBlock<NumCols>(blockIdx);
    for (auto i : ql::views::iota(0u, numColumns())) {
      decompressColumnIntoBlock<NumCols>(blockIdx, i, block);
    }
    return block;
  }

 public:
  // Read all blocks as a single `InputRangeTypeErased<IdTableStatic<N>>` via
  // one background thread. This creates a constant number of threads regardless
  // of the number of stored blocks. Columns are decompressed sequentially
  // within a block; the single background thread already provides concurrency
  // with the consumer.
  //
  // TODO<joka921> This function is only used by the unused
  // `CompressedExternalIdTable`. Remove it together with that class.
  template <size_t N = 0>
  InputRangeTypeErased<IdTableStatic<N>> getBlockStream() {
    file_.wlock()->flush();
    size_t totalBlocks =
        blocksPerColumn_.empty() ? 0 : blocksPerColumn_.at(0).size();
    CachingTransformInputRange readBlocks{
        ql::views::iota(size_t{0}, totalBlocks), [this](size_t blockIdx) {
          return this->template readBlockSequential<N>(blockIdx);
        }};
    ++numActiveGenerators_;
    auto callback = [this]() noexcept { --numActiveGenerators_; };
    // Queue size 2 keeps the producer one block ahead of the consumer.
    return ad_utility::streams::runStreamAsync(
        CallbackOnEndView{std::move(readBlocks), std::move(callback)}, 2);
  }
};

// An input policy for `ad_utility::parallelBlockMerge` that reads the blocks of
// the `IdTable`s (= presorted runs) stored in a
// `CompressedExternalIdTableWriter`. The `Element` is a dynamic, owning `Row`
// (and not the static `value_type`), because the `writer` is not templated on
// the number of columns and can thus only store dynamic rows for the first and
// last row of each block. The `Element` is only used for the computation of the
// block boundaries, not in the tight merging loops, so the dynamic rows have
// no relevant runtime cost. It can be compared against the (proxy) row
// references of an `IdTableStatic<NumStaticCols>` because all comparators used
// in QLever are templated on both of their argument types.
//
// The class registers itself as an active reader of the `writer` for its whole
// lifetime (see `CompressedExternalIdTableWriter::registerActiveReader`), such
// that writing to the `writer` while a merge is running correctly throws.
template <size_t NumStaticCols>
class CompressedIdTableRunsInput : public ad_utility::NoCopy {
 public:
  using Block = IdTableStatic<NumStaticCols>;
  using Element = IdTable::row_type;
  using value_type = typename Block::value_type;
  // The chunks of a merge share the blocks that several of them need, see
  // `parallelBlockMerge::detail::SharedBlockCache`. Rows are cheap to copy.
  static constexpr bool shareInputBlocksBetweenChunks = true;

 private:
  // Unregister this object as an active reader of its `writer`. Runs on
  // destruction and when this object is overwritten by a move assignment.
  struct Unregister {
    void operator()(CompressedExternalIdTableWriter* writer) const noexcept {
      writer->unregisterActiveReader();
    }
  };
  // The `writer` that stores the runs, together with the registration of this
  // object as an active reader of it. The class owns that registration, so it
  // must not be copied (hence the `NoCopy` base class). It has to be movable,
  // because `parallelBlockMergeToRange` takes its input by value.
  //
  // NOTE: Because of the `UniqueCleanup`, the implicit move operations are
  // correct: A moved-from object doesn't unregister anything on destruction,
  // and a move assignment first unregisters the overwritten object.
  ad_utility::unique_cleanup::UniqueCleanup<CompressedExternalIdTableWriter*,
                                            Unregister>
      writer_;

 public:
  // Construct from the `writer`, which has to outlive this object. Flush the
  // `writer`, such that all blocks that were written so far can be read again.
  explicit CompressedIdTableRunsInput(CompressedExternalIdTableWriter& writer)
      : writer_{flushAndRegister(writer), Unregister{}} {}

  // ________________________________________________________________________
  size_t numRuns() const { return writer().numIdTables(); }

  // ________________________________________________________________________
  size_t numBlocks(size_t run) const {
    return writer().numBlocksOfIdTable(run);
  }

  // ________________________________________________________________________
  size_t numElementsInBlock(size_t run, size_t block) const {
    return writer().numRowsInBlock(run, block);
  }

  // ________________________________________________________________________
  const Element& firstElement(size_t run, size_t block) const {
    return writer().firstRowOfBlock(run, block);
  }

  // ________________________________________________________________________
  const Element& lastElement(size_t run, size_t block) const {
    return writer().lastRowOfBlock(run, block);
  }

  // Read and decompress a single block. This is the only function that performs
  // I/O; it is thread-safe, because it only takes a shared lock on the
  // underlying file.
  //
  // NOTE: With `USE_SPLIT_LAYOUT`, GCC 13 reports false `-Warray-bounds` and
  // `-Wstringop-overflow` positives in the construction of the error message
  // of an `AD_CORRECTNESS_CHECK` in `ZstdContext::decompressChunks`, when it
  // is inlined into this function. These are middle-end warnings, so they are
  // suppressed by a region around this function.
  DISABLE_ARRAY_BOUNDS_WARNINGS
  DISABLE_STRINGOP_OVERFLOW_WARNINGS
  Block getBlock(size_t run, size_t block) const {
    return writer().template readBlockOfIdTable<NumStaticCols>(run, block);
  }
  GCC_REENABLE_WARNINGS
  GCC_REENABLE_WARNINGS

  // ________________________________________________________________________
  Block makeEmptyBlock() const {
    return Block{writer().numColumns(), writer().allocator()};
  }

  // ________________________________________________________________________
  void reserveBlock(Block& block, size_t numElements) const {
    block.reserve(numElements);
  }

  // ________________________________________________________________________
  template <typename R>
  void appendToBlock(Block& block, const R& row) const {
    block.push_back(row);
  }

  // The memory of a single row, which is one `Id` per column. It is the same
  // for all rows, so the `row` is not needed, but the argument is required by
  // the input concept of `parallelBlockMerge`.
  template <typename R>
  MemorySize memorySizeOfElement([[maybe_unused]] const R& row) const {
    return MemorySize::bytes(writer().numColumns() * BYTES_PER_ID_COLUMN_ENTRY);
  }

 private:
  // Flush the `writer` and register the caller as an active reader. This runs
  // before the `writer_` is constructed, such that a throwing `flush` doesn't
  // leave an active `Unregister` behind without a matching registration.
  static CompressedExternalIdTableWriter* flushAndRegister(
      CompressedExternalIdTableWriter& writer) {
    writer.flush();
    writer.registerActiveReader();
    return &writer;
  }

  // Access the `writer_` (the first `*` yields the stored pointer). Must not
  // be called on a moved-from object.
  CompressedExternalIdTableWriter& writer() const { return **writer_; }
};

// Make a mismatch with the `InputConcept` a clear compile error.
static_assert(parallelBlockMerge::InputConcept<CompressedIdTableRunsInput<0>>);
static_assert(parallelBlockMerge::InputConcept<CompressedIdTableRunsInput<3>>);

// A callback that pushes complete blocks (instead of single rows) into a
// `CompressedExternalIdTableBase` (see `makePushBlockCallback` below). This is
// a named type and not a lambda, such that callers that accept both per-row
// and per-block callbacks can tell the two apart.
template <typename Table>
struct PushBlockCallback {
  Table* table_;

  template <typename Block>
  void operator()(const Block& block) const {
    table_->pushBlock(block);
  }
};

// The conversion between the memory limit and the number of rows per block of
// a `CompressedExternalIdTableBase` (see below). These functions have rather
// general names, but are tied to that class, hence the dedicated namespace.
namespace compressedExternalIdTable {

// The amount of memory that a `CompressedExternalIdTableBase` with
// `numColumns` columns requires per row of its block size. The factor of two is
// there because we store two blocks at the same time: One that is currently
// being sorted and written to disk in the background, and one that is used to
// collect rows in the calls to `push`. The `transformationBytesPerRow` are the
// bytes per row that the transformation of a block needs in addition (see
// `RowMajorBlockSorter::sortBytesPerRow`).
inline size_t blockMemoryPerRow(size_t numColumns,
                                size_t transformationBytesPerRow = 0) {
  return numColumns * BYTES_PER_ID_COLUMN_ENTRY * 2 + transformationBytesPerRow;
}

// The number of rows per block that a `CompressedExternalIdTableBase` with
// `numColumns` columns uses for the given `memory` limit.
inline size_t blocksizeForMemory(MemorySize memory, size_t numColumns,
                                 size_t transformationBytesPerRow = 0) {
  return memory.getBytes() /
         blockMemoryPerRow(numColumns, transformationBytesPerRow);
}

// The inverse of `blocksizeForMemory`: the memory limit for which a
// `CompressedExternalIdTableBase` with `numColumns` columns uses exactly
// `blocksize` rows per block.
inline MemorySize memoryForBlocksize(size_t blocksize, size_t numColumns,
                                     size_t transformationBytesPerRow = 0) {
  return MemorySize::bytes(
      blocksize * blockMemoryPerRow(numColumns, transformationBytesPerRow));
}

// The bytes per row that a block transformation `T` of a
// `CompressedExternalIdTableBase` needs in addition to the block, see
// `HasSortBytesPerRow` in `BlockSorter.h`. Zero for a transformation that
// doesn't say.
template <typename T>
size_t transformationBytesPerRow(size_t numColumns) {
  if constexpr (HasSortBytesPerRow<T>) {
    return T::sortBytesPerRow(numColumns);
  } else {
    return 0;
  }
}

}  // namespace compressedExternalIdTable

namespace compressedExternalIdTable {
// EXPERIMENTAL: The wall time that all the external sorters of the process
// spend in the stages of a block, separately for the sorters that do all
// their work in the calling thread (index 1, the twin sorters) and the others
// (index 0). Printed when the process exits if the environment variable
// `QLEVER_SORTER_STATISTICS` is set.
struct TimingStatistics {
  using Counter = std::array<std::atomic<size_t>, 2>;
  // The time that the thread that pushes waits for the previous block to be
  // transformed and written.
  Counter waitForPrevious_{};
  // The time for the transformation (the sorting) of the blocks.
  Counter transform_{};
  // The time for compressing and writing the blocks.
  Counter write_{};
  Counter numBlocks_{};

  static TimingStatistics& instance() {
    static TimingStatistics statistics;
    return statistics;
  }
  void add(bool inCallingThread, Counter& counter,
           const ad_utility::Timer& timer) {
    counter[inCallingThread] += static_cast<size_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(timer.value())
            .count());
    if (&counter == &transform_) {
      ++numBlocks_[inCallingThread];
    }
  }
  ~TimingStatistics() {
    if (std::getenv("QLEVER_SORTER_STATISTICS") == nullptr) {
      return;
    }
    for (size_t i : {0, 1}) {
      std::cerr << "Sorter statistics ("
                << (i == 0 ? "background" : "calling thread") << "): blocks "
                << numBlocks_[i] << ", wait for previous "
                << waitForPrevious_[i] / 1000 << " ms, transform "
                << transform_[i] / 1000 << " ms, write " << write_[i] / 1000
                << " ms" << std::endl;
    }
  }
};

// The type of the blocks of a `CompressedExternalIdTableBase` with the block
// transformation `T`: the type `T::Block` if it exists (see
// `RowMajorInPlaceBlockSorter`), else an `IdTableStatic<NumStaticCols>`.
template <typename T, size_t NumStaticCols, typename = void>
struct BlockOfTransformation {
  using type = IdTableStatic<NumStaticCols>;
  static constexpr bool isIdTable = true;
};
template <typename T, size_t NumStaticCols>
struct BlockOfTransformation<T, NumStaticCols, std::void_t<typename T::Block>> {
  using type = typename T::Block;
  static constexpr bool isIdTable = false;
};
}  // namespace compressedExternalIdTable

// The common base implementation of `CompressedExternalIdTable` and
// `CompressedExternalIdTableSorter` (see below). It is implemented as a mixin
// class.
CPP_class_template(size_t NumStaticCols,
                   typename BlockTransformation = ad_utility::Noop)(
    requires(ql::concepts::invocable<
             BlockTransformation,
             typename compressedExternalIdTable::BlockOfTransformation<
                 BlockTransformation, NumStaticCols>::type&>))
class CompressedExternalIdTableBase {
 public:
  // The type of the blocks, and whether it is an `IdTableStatic`, see
  // `BlockOfTransformation`.
  using BlockTraits =
      compressedExternalIdTable::BlockOfTransformation<BlockTransformation,
                                                       NumStaticCols>;
  using Block = typename BlockTraits::type;
  static constexpr bool blockIsIdTable = BlockTraits::isIdTable;

  using value_type = typename IdTableStatic<NumStaticCols>::row_type;
  using reference = typename IdTableStatic<NumStaticCols>::row_reference;
  using const_reference =
      typename IdTableStatic<NumStaticCols>::const_row_reference;
  using MemorySize = ad_utility::MemorySize;

 protected:
  // Used to aggregate rows for the next block.
  Block currentBlock_;
  // If the blocks are not `IdTable`s, and all the rows fit into a single
  // block, then this is that block after it has been sorted, see
  // `transformAndPushLastBlock` and `singleBlock`.
  std::optional<IdTableStatic<NumStaticCols>> sortedSingleBlock_;
  // For statistical reasons
  size_t numElementsPushed_ = 0;
  size_t numBlocksPushed_ = 0;
  // The number of columns of the `IdTable`. Might be different
  // from `NumStaticCols` when dynamic tables (NumStaticCols == 0) are used;
  size_t numColumns_;

  // The maximum amount of memory that this class can use.
  MemorySize memory_;

  // The number of rows per block in the first phase.
  size_t blocksize_{compressedExternalIdTable::blocksizeForMemory(
      memory_, numColumns_,
      compressedExternalIdTable::transformationBytesPerRow<BlockTransformation>(
          numColumns_))};
  CompressedExternalIdTableWriter writer_;

  // The dedicated thread on which the blocks are transformed (for the
  // `CompressedExternalIdTableSorter` this means: sorted), compressed, and
  // written to the `writer_` in the background, see `transformAndWriteBlock`.
  // A single thread suffices, because there is always at most one such task in
  // flight: `transformAndWriteBlock` waits for the previous one before it posts
  // the next one.
  //
  // NOTE: The pool is declared after the `writer_`, such that it is destroyed
  // (and its thread joined) before the `writer_` that its task writes to. The
  // destructor additionally waits for the task explicitly, see there.
  boost::asio::thread_pool blockWritePool_{1};

  // The future of the block task that is currently in flight on the
  // `blockWritePool_`, see `transformAndWriteBlock`.
  //
  // NOTE: The background task hands the block that it is done with back via
  // this future (empty, but with its memory still allocated), so that the next
  // block can reuse that memory instead of allocating (and faulting in) a
  // buffer of its own.
  std::future<Block> compressAndWriteFuture_;

  // If the `compressAndWriteFuture_` is currently active, wait for its
  // computation to be completed and return the block that the background task
  // has given back. Else do nothing and return `std::nullopt`.
  std::optional<Block> waitForFuture() {
    if (compressAndWriteFuture_.valid()) {
      return compressAndWriteFuture_.get();
    }
    return std::nullopt;
  }

  // Store the `future` inside the `compressAndWriteFuture_`. This trivial
  // wrapper can be used to inject more detailed logging when analyzing the
  // control flow of this class or when fixing bugs.
  void setFuture(std::future<Block> future) {
    AD_CORRECTNESS_CHECK(!compressAndWriteFuture_.valid());
    compressAndWriteFuture_ = std::move(future);
  }

  // The pusher that collects the rows of `asyncPushBlock` (see
  // `CompressedExternalIdTableSorter`) and hands each complete block to
  // `transformAndWriteBlock`. It only exists if the derived class has created
  // it via `setAsyncPushExecutor`.
  std::optional<AsyncIdTablePusher<NumStaticCols, Block>> asyncPusher_;

  // Flag that is `true` if this is the first iteration over the table, and
  // `false` if there has already been a previous iteration.
  std::atomic<bool> isFirstIteration_ = true;

  // Flag used for correctness checking that `transformAndPushLastBlock` is only
  // called once.
  std::atomic<bool> transformAndPushWasCalled_ = false;

  // If `true`, then the blocks are transformed, compressed, and written in the
  // calling thread instead of on the `blockWritePool_`, see
  // `transformAndWriteBlock`.
  bool transformInCallingThread_ = false;

  [[no_unique_address]] BlockTransformation blockTransformation_{};

 public:
  // Wait for a pending background task before any member is destroyed.
  //
  // NOTE 1: Without this, `blockTransformation_` (declared after
  // `compressAndWriteFuture_`) is destroyed first, and the still-running task
  // accesses freed memory via `this->blockTransformation_`.
  //
  // NOTE 2: An exception of the task is ignored (and only logged) here,
  // because a throwing destructor would terminate the program. Such an
  // exception can only reach the destructor if the task was never waited for,
  // e.g. when the table is destroyed during the stack unwinding of another
  // error.
  ~CompressedExternalIdTableBase() {
    ad_utility::ignoreExceptionIfThrows([this]() { waitForFuture(); });
  }

  explicit CompressedExternalIdTableBase(
      std::string filename, size_t numCols, ad_utility::MemorySize memory,
      ad_utility::AllocatorWithLimit<Id> allocator,
      MemorySize blocksizeCompression = DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
      BlockTransformation blockTransformation = {})
      : currentBlock_{makeEmptyBlock(numCols, allocator)},
        numColumns_{numCols},
        memory_{memory},
        writer_{std::move(filename), numCols, allocator, blocksizeCompression},
        blockTransformation_{std::move(blockTransformation)} {
    this->currentBlock_.reserve(blocksize_);
    AD_CONTRACT_CHECK(NumStaticCols == 0 || NumStaticCols == numCols);
  }
  // Add a single row to the input. The type of `row` needs to be something that
  // can be `push_back`ed to a `IdTable`.
  CPP_template(typename R)(
      requires compressedExternalIdTable::detail::HasPushBack<
          decltype(currentBlock_), R>)
  void push(const R& row) {
    finishConcurrentPushes();
    ++numElementsPushed_;
    currentBlock_.push_back(row);
    if (currentBlock_.size() >= blocksize_) {
      writeCurrentBlockAndRecycleBuffer();
    }
  }

  // Add all rows of the `table` (which has to be some kind of `IdTable`) to
  // the input. This is much more efficient than calling `push` for each of the
  // rows, because the `IdTable`s are stored column-based: Each column of the
  // `table` is copied contiguously into the corresponding column of the
  // internal buffer, instead of scattering each single row over all the
  // columns. The `table` may be arbitrarily large, it is automatically split
  // into blocks. The resulting blocks are exactly the same as if `push` had
  // been called for each row individually.
  //
  // NOTE: With `USE_SPLIT_LAYOUT`, GCC 13 reports false `-Wstringop-overflow`
  // and `-Warray-bounds` positives in the construction of the error message
  // of an `AD_CONTRACT_CHECK` in `BasicIdColumnView::subspan`, when it is
  // inlined into this function via `insertAtEnd`. They are suppressed by a
  // region around this function, like for `getBlock` above.
  // clang-format off
  DISABLE_ARRAY_BOUNDS_WARNINGS
  DISABLE_STRINGOP_OVERFLOW_WARNINGS
  // clang-format on
  CPP_template(typename Table)(requires IdTableLike<Table>)
  void pushBlock(const Table& table) {
    pushBlockImpl(table);
  }

  // The implementation of `pushBlock`, which also works for a `table` that is
  // a `Block` of this class.
  template <typename Table>
  void pushBlockImpl(const Table& table) {
    finishConcurrentPushes();
    AD_CONTRACT_CHECK(table.numColumns() == numColumns_);
    const size_t numRows = table.numRows();
    numElementsPushed_ += numRows;
    size_t numPushed = 0;
    while (numPushed < numRows) {
      // Note: `blocksize_` may be zero for very small memory limits (which
      // only happens in unit tests), so we always insert at least one row to
      // guarantee progress.
      size_t remainingSpace = blocksize_ > currentBlock_.numRows()
                                  ? blocksize_ - currentBlock_.numRows()
                                  : 1;
      size_t numToPush = std::min(remainingSpace, numRows - numPushed);
      currentBlock_.insertAtEnd(table, numPushed, numPushed + numToPush);
      numPushed += numToPush;
      if (currentBlock_.numRows() >= blocksize_) {
        writeCurrentBlockAndRecycleBuffer();
      }
    }
  }
  GCC_REENABLE_WARNINGS
  GCC_REENABLE_WARNINGS

  // Leave the mode of `asyncPushBlock` (see `CompressedExternalIdTableSorter`),
  // if it is currently active: Push the rows that the `asyncPusher_` has not
  // yet handed over, because they don't form a complete block, via the
  // ordinary `pushBlock`. This is called by all the other functions of this
  // class, so that `asyncPushBlock` may be freely mixed with them.
  void finishConcurrentPushes() {
    // NOTE: This runs for every row of a row-wise `push`, so the common case
    // (no `asyncPushBlock` since the last reset) is a single relaxed load.
    if (!asyncPusher_.has_value() || !asyncPusher_->mayHavePendingRows()) {
      return;
    }
    // Reset the `asyncPusher_` (which checks that no push is in flight) and
    // push its pending rows, if any.
    //
    // NOTE: `pushBlock` calls this function again, which then returns
    // immediately, because the `asyncPusher_` has been reset.
    auto pendingRows = asyncPusher_->finish();
    if (!pendingRows.empty()) {
      pushBlockImpl(pendingRows);
    }
  }

  // The number of rows that have been pushed so far.
  //
  // NOTE: Must not be called while an `asyncPushBlock` is in flight (which is
  // checked by the `asyncPusher_`). The rows of such pushes are only added to
  // `numElementsPushed_` once they are handed over in complete blocks (or by
  // `finishConcurrentPushes`), which is why the pending rows of the
  // `asyncPusher_` are added here.
  size_t size() const {
    return numElementsPushed_ +
           (asyncPusher_.has_value() ? asyncPusher_->numPendingRows() : 0);
  }

  // Return a lambda that takes a `ValueType` and calls `push` for that value.
  auto makePushCallback() {
    return [self = this](auto&& value) { self->push(AD_FWD(value)); };
  }

  // Return a callback that takes a complete block and calls `pushBlock` for
  // it. Prefer this over `makePushCallback` above whenever complete blocks are
  // available, because pushing a complete block is much more efficient than
  // pushing its rows one by one (see `pushBlock` above).
  PushBlockCallback<CompressedExternalIdTableBase> makePushBlockCallback() {
    return {this};
  }

  // Set the compression level of the blocks that are written to disk, see
  // `CompressedExternalIdTableWriter::setCompressionLevel`.
  void setRunCompressionLevel(int level) { writer_.setCompressionLevel(level); }

  // Delete the underlying file and reset the sorter. May only be called if no
  // active `getBlocks()` generator that has not been fully iterated over is
  // currently active, else an exception is thrown by the underlying
  // `CompressedExternalIdTableWriter`.
  void clear() {
    // Discard the rows that the `asyncPusher_` has not yet handed over (this
    // also checks that no `asyncPushBlock` is in flight). Pushing them via
    // `finishConcurrentPushes` would possibly write a block to disk that is
    // cleared right away.
    if (asyncPusher_.has_value()) {
      asyncPusher_->finish();
    }
    resetCurrentBlock(false);
    sortedSingleBlock_.reset();
    numElementsPushed_ = 0;
    waitForFuture();
    releaseTransformationBuffers();
    writer_.clear();
    numBlocksPushed_ = 0;
    isFirstIteration_ = true;
    transformAndPushWasCalled_ = false;
  }

 protected:
  // Create the `asyncPusher_`, which runs its work on the `executor`.
  //
  // PRECONDITION: No `asyncPushBlock` is in flight.
  void setAsyncPushExecutor(ql::any_io_executor executor) {
    finishConcurrentPushes();
    // NOTE: A `blocksize_` of zero (which only happens for the very small
    // memory limits of some unit tests) is rounded up to one, so that every
    // push makes progress.
    //
    // NOTE: The sink runs on the strand of the `asyncPusher_`. The
    // `transformAndWriteBlock` blocks while the previous block is still being
    // written, which delays the pushes that wait for the next block, but that
    // is also what the synchronous `pushBlock` does.
    asyncPusher_.emplace(std::move(executor), std::max<size_t>(blocksize_, 1),
                         makeEmptyBlock(numColumns_, writer_.allocator()),
                         [this](Block block) {
                           numElementsPushed_ += block.numRows();
                           // The block of the previous task is handed back
                           // to the pusher, which reuses its memory.
                           return transformAndWriteBlock(std::move(block));
                         });
  }

  // Clear the current block. If `reserve` is `true`, reserve the `blocksize_`
  // for it. Otherwise release its memory (this is the end of the input phase,
  // and a sorter whose runs are all on disk should not keep the memory of a
  // block).
  void resetCurrentBlock(bool reserve) {
    currentBlock_.clear();
    if (reserve) {
      currentBlock_.reserve(blocksize_);
    } else {
      currentBlock_.shrinkToFit();
    }
  }

  // Asynchronously compress the `block` and write it to the underlying
  // `writer_`. Before compressing, apply the `blockTransformation_` (e.g. the
  // `BlockSorter` of the `CompressedExternalIdTableSorter`).
  //
  // Return the block of the *previous* such task (empty, but with its memory
  // still allocated), or `std::nullopt` if there was no previous task. Reusing
  // that block for the next one is what keeps the number of block buffers that
  // are ever allocated at two, see `writeCurrentBlockAndRecycleBuffer`.
  std::optional<Block> transformAndWriteBlock(Block block) {
    ad_utility::Timer waitTimer{ad_utility::Timer::Started};
    auto recycledBlock = waitForFuture();
    auto& statistics = compressedExternalIdTable::TimingStatistics::instance();
    statistics.add(transformInCallingThread_, statistics.waitForPrevious_,
                   waitTimer);
    if (block.empty()) {
      if (numBlocksPushed_ > 0) {
        // NOTE: In `transformAndPushLastBlock` we assert that if at least one
        // block has been pushed, then `compressAndWriteFuture_` is valid.
        // Therefore, we have to set a valid future here, even if it does
        // nothing.
        std::promise<Block> promise;
        promise.set_value(std::move(block));
        setFuture(promise.get_future());
      }
      return recycledBlock;
    }
    ++numBlocksPushed_;
    auto transformAndWrite = [block = std::move(block),
                              this]() mutable -> Block {
      dumpBlockForExperiments(block);
      auto& statistics =
          compressedExternalIdTable::TimingStatistics::instance();
      ad_utility::Timer timer{ad_utility::Timer::Started};
      // EXPERIMENTAL: If the environment variable `QLEVER_SORT_PARTS` is set
      // to a value greater than one, sort that many parts of the block
      // separately (each of them serially, as a task of its own) and write
      // each of them as a run of its own, instead of sorting the whole block
      // with a single parallel sort.
      std::vector<size_t> partBoundaries{0, block.numRows()};
      static const size_t numSortParts = []() -> size_t {
        const char* value = std::getenv("QLEVER_SORT_PARTS");
        return value == nullptr ? 1 : std::max(1, std::atoi(value));
      }();
      bool sortedInParts = false;
      if constexpr (!blockIsIdTable) {
        if (numSortParts > 1 && !transformInCallingThread_ &&
            block.numRows() >= 1000 * numSortParts) {
          partBoundaries.clear();
          for (size_t i = 0; i <= numSortParts; ++i) {
            partBoundaries.push_back(block.numRows() * i / numSortParts);
          }
          blockTransformation_.sortParts(block, partBoundaries);
          sortedInParts = true;
        }
      }
      if (!sortedInParts) {
        blockTransformation_(block);
      }
      statistics.add(transformInCallingThread_, statistics.transform_, timer);
      timer.start();
      absl::Cleanup addWriteTime{[this, &statistics, &timer]() {
        statistics.add(transformInCallingThread_, statistics.write_, timer);
      }};
      if constexpr (blockIsIdTable) {
        // NOTE: The round trip via the dynamic table moves the columns, and
        // so does the `clear()`, so the block that we give back keeps its
        // memory and already has the capacity that the next block needs.
        IdTable dynamicBlock = std::move(block).toDynamic();
        this->writer_.writeIdTable(dynamicBlock);
        dynamicBlock.clear();
        return std::move(dynamicBlock).template toStatic<NumStaticCols>();
      } else {
        for (size_t i = 0; i + 1 < partBoundaries.size(); ++i) {
          this->writer_.writeRowMajorBlock(block, partBoundaries[i],
                                           partBoundaries[i + 1]);
        }
        block.clear();
        return std::move(block);
      }
    };
    if (transformInCallingThread_) {
      // The future is already ready, so the next `waitForFuture` doesn't wait.
      std::promise<Block> promise;
      promise.set_value(transformAndWrite());
      setFuture(promise.get_future());
    } else {
      setFuture(boost::asio::post(
          blockWritePool_.get_executor(),
          boost::asio::use_future(std::move(transformAndWrite))));
    }
    return recycledBlock;
  }

  // Hand the `currentBlock_` to the background thread (see
  // `transformAndWriteBlock`) and make the block that the *previous* background
  // task has given back the new `currentBlock_`. Only the very first block has
  // no such block to reuse and therefore has to allocate one, so that in total
  // exactly two block buffers are allocated: the one that the background thread
  // is working on, and the one that `push` fills.
  void writeCurrentBlockAndRecycleBuffer() {
    auto recycledBlock = transformAndWriteBlock(std::move(currentBlock_));
    if (recycledBlock.has_value()) {
      currentBlock_ = std::move(recycledBlock).value();
    }
    resetCurrentBlock(true);
  }

  // If there is less than one complete block (meaning that the number of calls
  // to `push` was `< blocksize_`), apply the transformation to `currentBlock_`
  // and return `false`. Else, write the `currentBlock_` via
  // `transformAndWriteBlock`, block until the writing is actually finished,
  // and return `true`. Using this function allows for an efficient usage of
  // this class for very small inputs.
  //
  // If `keepSingleBlockInMemory` is `false`, then also a single block is
  // written (unless there are no rows at all, then `false` is returned).
  bool transformAndPushLastBlock(bool keepSingleBlockInMemory = true) {
    finishConcurrentPushes();
    if (!isFirstIteration_) {
      return numBlocksPushed_ != 0;
    }
    AD_CORRECTNESS_CHECK(!transformAndPushWasCalled_.exchange(true));

    // If we have pushed at least one (complete) block, then the last future
    // from pushing a block is still in flight. If we have never pushed a block,
    // then also the future cannot be valid.
    AD_CORRECTNESS_CHECK(
        (numBlocksPushed_ == 0) != compressAndWriteFuture_.valid(), [this]() {
          return absl::StrCat(
              "numBlocksPushed: ", numBlocksPushed_,
              ", futureIsValid: ", compressAndWriteFuture_.valid());
        });
    // Optimization for inputs that are smaller than the blocksize, do not use
    // the external file, but simply sort and return the single block.
    if (numBlocksPushed_ == 0 &&
        (keepSingleBlockInMemory || this->currentBlock_.empty())) {
      AD_CORRECTNESS_CHECK(this->numElementsPushed_ ==
                           this->currentBlock_.size());
      dumpBlockForExperiments(this->currentBlock_);
      blockTransformation_(this->currentBlock_);
      if constexpr (!blockIsIdTable) {
        // The users of the single block need an `IdTable`.
        sortedSingleBlock_.emplace(
            this->currentBlock_.template toIdTable<NumStaticCols>(
                blockTransformation_.parallelism()));
        resetCurrentBlock(false);
      }
      releaseTransformationBuffers();
      return false;
    }
    transformAndWriteBlock(std::move(this->currentBlock_));
    resetCurrentBlock(false);
    waitForFuture();
    releaseTransformationBuffers();
    return true;
  }

  // EXPERIMENTAL: If the environment variable `QLEVER_DUMP_SORT_BLOCKS` is
  // set to a directory, dump the first unsorted blocks of each sorter to that
  // directory (as the number of rows, the number of columns, and then the
  // columns one after the other). The dumps are the input of the sort
  // benchmarks.
  template <typename BlockToDump>
  void dumpBlockForExperiments(const BlockToDump& block) {
    static const char* dir = std::getenv("QLEVER_DUMP_SORT_BLOCKS");
    if (dir == nullptr || block.numRows() < 100'000 || numBlocksPushed_ > 2 ||
        !blockIsIdTable) {
      return;
    }
    static std::atomic<size_t> counter = 0;
    std::string name = writer_.filename();
    name = name.substr(name.find_last_of('/') + 1);
    ad_utility::File file{absl::StrCat(dir, "/", name, ".", counter++, ".bin"),
                          "w"};
    std::array<size_t, 2> header{block.numRows(), block.numColumns()};
    file.write(header.data(), sizeof(header));
    if constexpr (blockIsIdTable) {
      for (size_t c = 0; c < block.numColumns(); ++c) {
        decltype(auto) column = block.getColumn(c);
        file.write(column.data(), column.size() * sizeof(Id));
      }
    }
  }

  // Return an empty block with `numColumns` columns.
  static Block makeEmptyBlock(size_t numColumns,
                              ad_utility::AllocatorWithLimit<Id> allocator) {
    if constexpr (blockIsIdTable) {
      return Block{numColumns, std::move(allocator)};
    } else {
      return BlockTransformation::makeBlock(numColumns, std::move(allocator));
    }
  }

  // The single sorted block of all the rows as an `IdTable`, after
  // `transformAndPushLastBlock` has returned `false`.
  IdTableStatic<NumStaticCols>& singleBlock() {
    if constexpr (blockIsIdTable) {
      return currentBlock_;
    } else {
      AD_CORRECTNESS_CHECK(sortedSingleBlock_.has_value());
      return sortedSingleBlock_.value();
    }
  }

  // Free the memory that the `blockTransformation_` keeps for its next block
  // (see `compressedExternalIdTable::HasReleaseBuffers`), at the end of the
  // input phase.
  //
  // PRECONDITION: No task of the background thread is in flight.
  void releaseTransformationBuffers() {
    if constexpr (compressedExternalIdTable::HasReleaseBuffers<
                      BlockTransformation>) {
      blockTransformation_.releaseBuffers();
    }
  }
};

// This class allows the external and compressed storing of an `IdTable` that is
// too large to be stored in RAM. `NumStaticCols == 0` means that the `IdTable`
// is stored dynamically (see `IdTable.h` and `CallFixedSize.h` for details).
// The interface is as follows: First there is one call to `push` for each row
// of the `IdTable`, and then there is one single call to `getRows` which yields
// a generator that yields the rows that have previously been pushed.
//
// TODO<joka921> This class is unused (outside of its own unit tests).
// Remove it.
template <size_t NumStaticCols>
class CompressedExternalIdTable
    : public CompressedExternalIdTableBase<NumStaticCols> {
 private:
  using Base = CompressedExternalIdTableBase<NumStaticCols>;

  using MemorySize = ad_utility::MemorySize;

 public:
  // Constructor.
  explicit CompressedExternalIdTable(
      std::string filename, size_t numCols, ad_utility::MemorySize memory,
      ad_utility::AllocatorWithLimit<Id> allocator,
      MemorySize blocksizeCompression = DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE)
      : Base{std::move(filename), numCols, memory, std::move(allocator),
             blocksizeCompression} {}

  // When we have a static number of columns, then the `numCols` argument to the
  // constructor is redundant.
  CPP_member explicit CPP_ctor(CompressedExternalIdTable)(
      std::string filename, ad_utility::MemorySize memory,
      ad_utility::AllocatorWithLimit<Id> allocator,
      MemorySize blocksizeCompression = DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE)(
      requires(NumStaticCols > 0))
      : CompressedExternalIdTable(std::move(filename), NumStaticCols, memory,
                                  std::move(allocator), blocksizeCompression) {}

  // Transition from the input phase, where `push()` may be called, to the
  // output phase and return a generator that yields the elements of the
  // `IdTable` in the order that they were `push`ed. This function may be
  // called exactly once.
  auto getRows() {
    using namespace ad_utility;
    using Block = IdTableStatic<NumStaticCols>;
    // Both branches return the same type via this helper.
    auto joinBlocks = [](InputRangeTypeErased<Block> stream) {
      return ql::views::join(OwningViewNoConst{std::move(stream)});
    };
    if (!this->transformAndPushLastBlock()) {
      // Single block: wrap currentBlock_ as a one-element block stream.
      return joinBlocks(InputRangeTypeErased<Block>{lazySingleValueRange(
          [this]() { return std::move(this->currentBlock_); })});
    }
    this->transformAndWriteBlock(std::move(this->currentBlock_));
    this->resetCurrentBlock(false);
    this->waitForFuture();
    // Stream all blocks through a single background thread (O(1) threads total
    // regardless of block count) with sequential column decompression.
    return joinBlocks(this->writer_.template getBlockStream<NumStaticCols>());
  }
};

// A virtual base class for the `CompressedExternalIdTableSorter` (see below)
// that type-erases the used comparator as well as the statically known number
// of columns. The interface only deals in blocks, so that the costs of the
// virtual calls and the checking of the correct number of columns disappear.
class CompressedExternalIdTableSorterTypeErased {
 public:
  // Push a complete block at once.
  virtual void pushBlock(const IdTableStatic<0>& block) = 0;
  // Push a complete block given as a non-owning view at once.
  virtual void pushBlock(const IdTableView<0>& block) = 0;
  // Get the sorted output after all blocks have been pushed. If `blocksize ==
  // nullopt`, the size of the returned blocks will be chosen automatically.
  virtual ad_utility::InputRangeTypeErased<IdTableStatic<0>> getSortedOutput(
      std::optional<size_t> blocksize = std::nullopt) = 0;

  // Clear the complete sorter s.t. it can be reused. This deletes the contents
  // of the underlying file. Note:  We need a name that is distinct from `clear`
  // because of name collisions in the multiple inheritance of the
  // implementation.
  virtual void clearUnderlying() = 0;
  virtual ~CompressedExternalIdTableSorterTypeErased() = default;
};

// This class allows the external (on-disk) sorting of an `IdTable` that is too
// large to be stored in RAM. `NumStaticCols == 0` means that the IdTable is
// stored dynamically (see `IdTable.h` and `CallFixedSize.h` for details). The
// interface is as follows: First there is one call to `push` for each row of
// the IdTable, and then there is one single call to `sortedView` which yields a
// generator that yields the sorted rows one by one.

// When using very small block sizes in unit tests, then sometimes there are
// false positives in the memory limit mechanism, so setting the following
// variable to `true` allows to disable the memory limit.
inline std::atomic<bool>
    EXTERNAL_ID_TABLE_SORTER_IGNORE_MEMORY_LIMIT_FOR_TESTING = false;

template <typename Comparator, size_t NumStaticCols>
class CompressedExternalIdTableSorter
    : public CompressedExternalIdTableBase<NumStaticCols,
                                           BlockSorterFor<Comparator>>,
      public CompressedExternalIdTableSorterTypeErased {
 private:
  using BlockTransformation = BlockSorterFor<Comparator>;
  using Base =
      CompressedExternalIdTableBase<NumStaticCols, BlockTransformation>;
  // The parameters and the options of a merge phase, see `prepareMergePhase`.
  struct MergePhaseSetup {
    compressedExternalIdTable::MergePhaseParameters parameters_;
    parallelBlockMerge::MergeOptions options_;
  };

  [[no_unique_address]] Comparator comparator_{};
  // Checked by the sorts of the blocks and by the merge phase, see the
  // constructor.
  ad_utility::SharedCancellationHandle cancellationHandle_;
  // Track if we are currently in the merging phase.
  std::atomic<bool> mergeIsActive_ = false;

  // The maximal blocksize in the output phase.
  MemorySize maxOutputBlocksize_ = 1_GB;
  // The number of merged blocks that are buffered during the output phase. It
  // is the number of output blocks that the memory accounting of the merge
  // phase reserves memory for on the consumer side (see
  // `compressedExternalIdTable::computeMergePhaseParameters`), and how it is
  // split between the read-ahead of the consumer (which also reads the spill
  // files back concurrently) and the two blocks that are always in the
  // consumer's hands is decided by
  // `compressedExternalIdTable::makeMergeOptions`, see there.
  int numBufferedOutputBlocks_ = 12;

  // See the `moveResultOnMerge()` getter function for documentation.
  bool moveResultOnMerge_ = true;

  // The executor on which the merge phase runs, and the number of chunks that
  // are merged concurrently on it. The parallelism is only a performance hint
  // and doesn't have to equal the number of threads of the executor: A smaller
  // value leaves part of a (possibly much larger) executor to other work, a
  // larger one merely oversubscribes it.
  ql::any_io_executor mergeExecutor_ =
      compressedExternalIdTable::defaultSorterMergeExecutor();
  size_t mergeParallelism_ = ad_utility::globalExecutorNumThreads();

  // Set as soon as the warning about a reduced parallelism (see
  // `warnIfParallelismIsReduced`) was logged, such that it is logged at most
  // once per sorter.
  std::atomic<bool> reducedParallelismWasLogged_ = false;

  // The number of merge phases that were started so far, which is what makes
  // the names of the spill files of a merge phase unique, see
  // `compressedExternalIdTable::makeSpillFilename`.
  std::atomic<size_t> numMergePhases_ = 0;

  // See `setMergeSpillCompression`.
  CompressedBlockFile::CompressionLevel mergeSpillCompression_ =
      compressedExternalIdTable::MERGE_PHASE_SPILL_COMPRESSION;

 public:
  // The memory that the sorts of the blocks currently keep for the next block,
  // in bytes (see `RowMajorBlockSorter`). For testing.
  size_t sortBufferBytes() const {
    if constexpr (compressedExternalIdTable::HasReleaseBuffers<
                      BlockTransformation>) {
      return this->blockTransformation_.bufferBytes();
    } else {
      return 0;
    }
  }

  // Constructor. The sorter can be cancelled via the `cancellationHandle`,
  // which must not be `nullptr` (the default is a handle that is never
  // cancelled): the sorts of the blocks and the merge phase check it regularly
  // and throw a `CancellationException`.
  //
  // NOTE: The sort of a block runs in the background, so its exception is
  // rethrown by a later `push` or `pushBlock` (when the next block is written)
  // or by `getSortedBlocks`.
  CompressedExternalIdTableSorter(
      std::string filename, size_t numCols, ad_utility::MemorySize memory,
      ad_utility::AllocatorWithLimit<Id> allocator,
      MemorySize blocksizeCompression = DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
      Comparator comparator = {},
      ad_utility::SharedCancellationHandle cancellationHandle =
          std::make_shared<ad_utility::CancellationHandle<>>())
      : Base{std::move(filename),
             numCols,
             memory,
             std::move(allocator),
             blocksizeCompression,
             BlockTransformation{comparator, cancellationHandle}},
        comparator_{comparator},
        cancellationHandle_{std::move(cancellationHandle)} {
    AD_CONTRACT_CHECK(cancellationHandle_ != nullptr);
    this->setAsyncPushExecutor(mergeExecutor_);
    setBlockSortParallelism();
  }

  // When we have a static number of columns, then the `numCols` argument to the
  // constructor is redundant.
  CPP_member CPP_ctor(CompressedExternalIdTableSorter)(
      std::string filename, ad_utility::MemorySize memory,
      ad_utility::AllocatorWithLimit<Id> allocator,
      MemorySize blocksizeCompression = DEFAULT_BLOCKSIZE_EXTERNAL_ID_TABLE,
      Comparator comp = {},
      ad_utility::SharedCancellationHandle cancellationHandle =
          std::make_shared<ad_utility::CancellationHandle<>>())(
      requires(NumStaticCols > 0))
      : CompressedExternalIdTableSorter(
            std::move(filename), NumStaticCols, memory, std::move(allocator),
            blocksizeCompression, comp, std::move(cancellationHandle)) {}

  // Explicitly inherit the `push` function, such that we can use it unqualified
  // within this class.
  using Base::push;

  // Set the executor on which the merge phase runs, together with the number of
  // threads that run that executor. Use this to share a thread pool with other
  // tasks, or to pin the parallelism in tests and benchmarks. A `parallelism`
  // of one means "merge serially in the consuming thread", in which case the
  // merge never uses the `executor`.
  //
  // The `executor` is also the one on which `asyncPushBlock` runs its work.
  //
  // IMPORTANT: The `executor` must not be run by the thread that consumes the
  // sorted output, see `parallelBlockMerge::parallelBlockMergeToRange`. It
  // must also not be the global pool if the blocks are sorted by the generic
  // `BlockSorter` (on that pool), see NOTE 2 at `sortBlockRange` in
  // `BlockSorter.h`. The `RowMajorBlockSorter` sorts on the `executor`, but
  // cannot deadlock against it, because its parallel sort also runs in the
  // calling thread (see NOTE 1 at `RowMajorBlockSorter`). The
  // execution context behind the `executor` (e.g. a `boost::asio::thread_pool`)
  // has to outlive this sorter, because the sorter holds a strand on the
  // `executor` (for `asyncPushBlock`), whose destructor accesses the context.
  //
  // PRECONDITION: No `asyncPushBlock` is in flight.
  void setMergeExecutor(ql::any_io_executor executor, size_t parallelism) {
    AD_CONTRACT_CHECK(parallelism > 0);
    // A block that is being sorted in the background uses the parallelism that
    // is changed below. So first push the pending rows of `asyncPushBlock`
    // (which might complete such a block), and then wait for the block (without
    // consuming the future, which `transformAndPushLastBlock` still needs).
    this->finishConcurrentPushes();
    if (this->compressAndWriteFuture_.valid()) {
      this->compressAndWriteFuture_.wait();
    }
    mergeExecutor_ = std::move(executor);
    mergeParallelism_ = parallelism;
    this->setAsyncPushExecutor(mergeExecutor_);
    setBlockSortParallelism();
  }

  // Make this sorter do all its work in the thread that calls its member
  // functions (`push`, `pushBlock`, `getSortedBlocks`,
  // `finishAndGetRunsInput`, ...): the sorting, compressing, and writing of the
  // blocks (instead of on the dedicated background thread and on the global
  // thread pool), and the merge (as with a parallelism of one, see
  // `setMergeExecutor`). Then the calling thread never waits for a task of
  // another thread, so the sorter can be used from a thread of a thread pool
  // (in particular the global one), even if all the threads of that pool use
  // such a sorter at the same time.
  //
  // NOTE: The compression of a block may still be helped by other threads of
  // the global thread pool, but the calling thread then runs the tasks itself
  // as well and only waits for tasks that are already running, see
  // `ad_utility::runIndexedTasksOnExecutor`.
  //
  // PRECONDITION: No `asyncPushBlock` is in flight, and no block has been
  // pushed yet.
  void setDoAllWorkInCallingThread() {
    AD_CONTRACT_CHECK(this->numElementsPushed_ == 0);
    this->blockTransformation_.inCallingThread_ = true;
    this->transformInCallingThread_ = true;
    mergeParallelism_ = 1;
  }

  // Asynchronously push all the rows of the `table`, in a way that several
  // threads may do at the same time. The work runs on the executor of
  // `setMergeExecutor`, and the completion signature is
  // `void(std::exception_ptr)`, see `AsyncIdTablePusher::asyncPushBlock` for
  // the details (in particular, the rows that the `table` view refers to have
  // to stay alive until the operation has completed, which can be guaranteed
  // via an aliasing `shared_ptr`).
  //
  // NOTE: This function is the *only* one of this class that may be called
  // concurrently. While such pushes are in flight, no other member (not even
  // the `const` `size()`) may be called (which is checked, they throw); all
  // the pushes have to be completed first. Afterwards every other member may be
  // used again without further ado, because they all begin with
  // `finishConcurrentPushes`.
  template <typename CompletionToken>
  auto asyncPushBlock(std::shared_ptr<const IdTableView<0>> table,
                      CompletionToken&& completionToken) {
    return this->asyncPusher_->asyncPushBlock(std::move(table),
                                              AD_FWD(completionToken));
  }

  // Return a callback that takes a `std::shared_ptr` to a complete block (an
  // `IdTable`) and a `done` callback, pushes the rows of the block via
  // `asyncPushBlock`, and then invokes `done` (as an rvalue) with the
  // `std::exception_ptr` of the push (or `nullptr`). The block is kept alive
  // until the push has completed. As for `asyncPushBlock`, the callback may be
  // invoked concurrently for several blocks (it is for example used as a
  // `chunkwisePermutationWriter::ConcurrentBlockCallback`).
  auto makeAsyncPushBlockCallback() {
    // NOTE: `self = this` instead of `this` circumvents a false-positive
    // `-Wunused-lambda-capture` warning of Clang for generic lambdas.
    return [self = this](auto block, auto done) {
      // The view (and the rows that it refers to) has to stay alive until the
      // push has completed, which the aliasing `shared_ptr` guarantees.
      using Holder = std::pair<decltype(block), IdTableView<0>>;
      auto holder =
          std::make_shared<Holder>(block, block->template asStaticView<0>());
      auto* viewPtr = &holder->second;
      std::shared_ptr<const IdTableView<0>> view{std::move(holder), viewPtr};
      self->asyncPushBlock(std::move(view), [done = std::move(done)](
                                                std::exception_ptr e) mutable {
        std::move(done)(std::move(e));
      });
    };
  }

  // Set how the merge phase stores the output blocks that it spills (see
  // `makeBlockStorageFactory`): a ZSTD compression level, or
  // `NO_BLOCK_COMPRESSION` to store them uncompressed. Use this to trade the
  // CPU that the compression costs against the bytes that the spill file
  // occupies, see `compressedExternalIdTable::MERGE_PHASE_SPILL_COMPRESSION`
  // for the reasoning behind the default.
  void setMergeSpillCompression(
      CompressedBlockFile::CompressionLevel compression) {
    mergeSpillCompression_ = compression;
  }

  // If set to `false` then the sorted result can be extracted multiple times.
  // If set to `true` then the result is moved out and unusable after the first
  // merge. In that case an exception will be thrown at the start of the second
  // merge.
  // Note: This mechanism gives a performance advantage for very small inputs
  // that can be completely sorted in RAM. In that case we can avoid a copy of
  // the sorted result.
  bool& moveResultOnMerge() {
    AD_CONTRACT_CHECK(this->isFirstIteration_);
    return moveResultOnMerge_;
  }

  // Transition from the input phase, where `push()` can be called, to the
  // output phase and return a generator that yields the sorted elements one by
  // one. Either this function or the following function must be called exactly
  // once.
  auto sortedView() { return ql::views::join(getSortedBlocks()); }

  // Similar to `sortedView` (see above), but the elements are yielded in
  // blocks. The size of the blocks is `blocksize` if specified, otherwise it
  // will be automatically determined from the given memory limit.
  CPP_template(size_t N = NumStaticCols)(requires(N == NumStaticCols ||
                                                        N == 0))
  ad_utility::InputRangeTypeErased<IdTableStatic<N>> getSortedBlocks(
      std::optional<size_t> blocksize = std::nullopt) {
    beginMerge();
    using namespace ad_utility;
    return InputRangeTypeErased{CallbackOnEndView{
        sortedBlocks<N>(blocksize), [this]() noexcept { endMerge(); }}};
  }

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // Transition from the input phase to the output phase like `getSortedBlocks`,
  // but instead of yielding the sorted blocks as a sequential range, push them
  // to the sink that `makeSink` creates, see
  // `parallelBlockMerge::parallelBlockMergeToSink` for the requirements on
  // the factory and on the sink. The blocks are pushed from the threads of the
  // merge executor (see `setMergeExecutor`): the blocks of a single chunk one
  // after the other and in order, but the chunks concurrently and in an
  // arbitrary order. This is for consumers that can handle the chunks
  // independently, which saves the spilling and reordering of the blocks that
  // a sequential consumer needs.
  //
  // Return a future that becomes ready once the merge has completed and has
  // released this sorter again. Clear or destroy the sorter only once the
  // future is ready. Exceptions of the merge itself are reported to the sink
  // and not via the future (an exception of the sink while the single block
  // below is pushed or finished does reach the caller, see there).
  //
  // NOTE: Like `getSortedBlocks`, this may only be called once if
  // `moveResultOnMerge()` is set (which is the default).
  template <size_t N = NumStaticCols, typename SinkFactory>
  std::future<void> mergeToSink(SinkFactory makeSink) {
    static_assert(N == NumStaticCols || N == 0);
    beginMerge();
    if (!this->transformAndPushLastBlock()) {
      // There is only a single (already sorted) block, so there is nothing to
      // merge: push that block to a sink that expects a single chunk, and
      // synchronously wait for the sink to accept it.
      //
      // NOTE: The end of the chunk is deliberately *not* awaited here, but
      // only via the returned future, because a sink may complete it only
      // once its consumer (which typically runs after this function has
      // returned) has processed the chunk.
      auto sink = makeSink(1);
      if (!this->singleBlock().empty()) {
        sink->asyncPush(0, takeSingleBlock<N>(), boost::asio::use_future).get();
      }
      // NOTE: The merge is ended also if the sink fails to finish the chunk,
      // whose exception is then rethrown by the returned future.
      return sink->asyncFinishChunk(
          0, boost::asio::use_future(
                 [this](std::exception_ptr exception, [[maybe_unused]] bool) {
                   endMerge();
                   if (exception) {
                     std::rethrow_exception(exception);
                   }
                 }));
    }
    auto setup = prepareMergePhase(std::nullopt);
    auto state = parallelBlockMerge::parallelBlockMergeToSink<true>(
        mergeExecutor_, CompressedIdTableRunsInput<N>{this->writer_},
        this->comparator_, std::move(makeSink), std::move(setup.options_),
        cancellationHandle_);
    // NOTE: The completion handler runs once the state of the merge (which
    // owns the input) has been destroyed, see
    // `ParallelMergeState::asyncWaitForCompletion`.
    return state->asyncWaitForCompletion(
        boost::asio::use_future([this]() { endMerge(); }));
  }
#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

  // Finish the input phase: sort the rows that are still buffered and write
  // all the rows to the underlying file as sorted runs (also if there is only
  // a single run, which `getSortedBlocks` would keep in memory). Return the
  // input for an external merge of these runs (see `CompressedIdTableRunsInput`
  // and `parallelBlockMerge::parallelBlockMergeToRange`), which the caller can
  // combine with the runs of other sorters that have the same comparator and
  // the same number of columns into a single merge. Afterwards this sorter can
  // be cleared (once the returned input has been destroyed) or destroyed, and
  // a sorter without `moveResultOnMerge()` can still merge its runs itself via
  // `getSortedBlocks`.
  template <size_t N = NumStaticCols>
  CompressedIdTableRunsInput<N> finishAndGetRunsInput() {
    static_assert(N == NumStaticCols || N == 0);
    AD_CONTRACT_CHECK(this->isFirstIteration_);
    // NOTE: The `mergeIsActive_` flag is deliberately not set, because nothing
    // would reset it. A `clear()` while the returned input is still alive is
    // prevented by the input's registration as an active reader of the
    // `writer_`.
    AD_CONTRACT_CHECK(!mergeIsActive_.load());
    // NOTE: Also a single block is written, so that a later merge of this
    // sorter reads it from the file like all the other runs.
    this->transformAndPushLastBlock(/*keepSingleBlockInMemory=*/false);
    this->isFirstIteration_ = false;
    return CompressedIdTableRunsInput<N>{this->writer_};
  }

  // The uncompressed size of a single block of a single column in the
  // underlying file, which is needed to configure a merge of the runs that
  // `finishAndGetRunsInput` returns.
  const MemorySize& inputBlockSizePerColumn() const {
    return this->writer_.blockSizeUncompressed();
  }

  // The number of columns of the sorted rows.
  size_t numColumns() const { return this->numColumns_; }

  // The implementation of the type-erased interface. Push a complete block at
  // once.
  void pushBlock(const IdTableStatic<0>& block) override {
    Base::pushBlock(block);
  }

  // The implementation of the type-erased interface. Push a complete block
  // given as a non-owning view at once.
  void pushBlock(const IdTableView<0>& block) override {
    Base::pushBlock(block);
  }

  // The implementation of the type-erased interface. Get the sorted blocks as
  // dynamic IdTables.
  ad_utility::InputRangeTypeErased<IdTableStatic<0>> getSortedOutput(
      std::optional<size_t> blocksize) override {
    return sortedBlocks<0>(blocksize);
  }

 private:
  // Return a lazy range that yields the blocks of the `merged` range and, on
  // natural exhaustion, checks that the total number of yielded rows is exactly
  // the number of rows that were pushed. The check deliberately happens while
  // pulling the blocks and not in a destructor or a `CallbackOnEndView`,
  // because several callers (for example `Sort` with `requestLaziness`) abandon
  // the range early, and the check must not fire in that case.
  template <size_t N>
  auto checkedMergeResult(
      ad_utility::InputRangeTypeErased<IdTableStatic<N>> merged) const {
    using LoopControl = ad_utility::LoopControl<IdTableStatic<N>>;
    return ad_utility::InputRangeFromLoopControlGet{
        [blocks = std::move(merged), sorter = this,
         numPopped = size_t{0}]() mutable {
          auto block = blocks.get();
          if (!block.has_value()) {
            AD_CORRECTNESS_CHECK(
                numPopped == sorter->numElementsPushed_,
                "numPopped: ", numPopped,
                ", num elements pushed: ", sorter->numElementsPushed_);
            return LoopControl::makeBreak();
          }
          numPopped += block.value().numRows();
          return LoopControl::yieldValue(std::move(block.value()));
        }};
  }

  void clearUnderlying() override { this->clear(); }
  // Transition from the input phase, where `push()` may be called, to the
  // output phase and return an input range that yields the sorted elements.
  // This function may be called exactly once.
  CPP_template(size_t N = NumStaticCols)(requires(N == NumStaticCols ||
                                                        N == 0))
  ad_utility::InputRangeTypeErased<IdTableStatic<N>> sortedBlocks(
      std::optional<size_t> blocksize = std::nullopt) {
    if (!this->transformAndPushLastBlock()) {
      // There was only one block, return it. If a blocksize was explicitly
      // requested for the output, and the single block is larger than this
      // blocksize, we manually have to split it into chunks.
      auto& block = this->singleBlock();
      const auto blocksizeOutput = blocksize.value_or(block.numRows());
      if (block.numRows() <= blocksizeOutput) {
        using namespace ad_utility;
        return block.empty()
                   ? InputRangeTypeErased{ql::views::empty<IdTableStatic<N>>}
                   : InputRangeTypeErased{lazySingleValueRange(
                         [this]() { return takeSingleBlock<N>(); })};
      }
      auto chunked =
          chunkedIotaView(size_t{0}, block.numRows(), blocksizeOutput) |
          ql::views::transform([&](const auto& chunk) {
            auto [chunkStart, chunkEnd] = chunk;
            auto curBlock = IdTableStatic<NumStaticCols>(
                this->numColumns_, this->writer_.allocator());
            curBlock.insertAtEnd(block, chunkStart, chunkEnd);
            return IdTableStatic<N>(std::move(curBlock).template toStatic<N>());
          });
      return ad_utility::InputRangeTypeErased(std::move(chunked));
    }

    // Merge the presorted runs (which live compressed in the `writer_`) in
    // parallel, see `util/parallelBlockMerge/ParallelBlockMerge.h`.
    return mergeRuns<N>(prepareMergePhase(blocksize));
  }

  // Merge the presorted runs and yield the result as blocks with `N` statically
  // known columns.
  template <size_t N>
  ad_utility::InputRangeTypeErased<IdTableStatic<N>> mergeRuns(
      MergePhaseSetup setup) {
    auto merged =
        parallelBlockMerge::parallelBlockMergeToRange</*moveElements=*/true>(
            mergeExecutor_, CompressedIdTableRunsInput<N>{this->writer_},
            this->comparator_, makeBlockStorageFactory<N>(setup.parameters_),
            std::move(setup.options_), cancellationHandle_);
    return ad_utility::InputRangeTypeErased{
        checkedMergeResult<N>(std::move(merged))};
  }

  // Check that a merge phase may start now and mark it as active. This is the
  // common start of `getSortedBlocks` and `mergeToSink`, and the merge phase
  // must be ended via `endMerge`.
  void beginMerge() {
    // If we move the result out, there must only be a single merge phase.
    AD_CONTRACT_CHECK(this->isFirstIteration_ || !this->moveResultOnMerge_);
    AD_CONTRACT_CHECK(!mergeIsActive_.exchange(true));
  }

  // End the merge phase that was started by `beginMerge`.
  void endMerge() noexcept {
    this->isFirstIteration_ = false;
    mergeIsActive_.store(false);
  }

  // Return the single (already sorted) block that was not written to the
  // `writer_` because there was nothing to merge. Move it out if
  // `moveResultOnMerge_` is set, otherwise return a copy.
  template <size_t N>
  IdTableStatic<N> takeSingleBlock() {
    if (this->moveResultOnMerge_) {
      return std::move(this->singleBlock()).template toStatic<N>();
    }
    return this->singleBlock().clone().template toStatic<N>();
  }

  // Compute the parameters and the options of a merge phase that yields blocks
  // of size `blocksize` (determined automatically if `nullopt`), and warn if
  // the memory limit reduces its parallelism.
  MergePhaseSetup prepareMergePhase(std::optional<size_t> blocksize) {
    const auto config = makeMergePhaseConfig(blocksize);
    auto parameters =
        compressedExternalIdTable::computeMergePhaseParameters(config);
    warnIfParallelismIsReduced(parameters);
    auto options =
        compressedExternalIdTable::makeMergeOptions(config, parameters);
    return {std::move(parameters), std::move(options)};
  }

  // The factory for the intermediate storage of the output blocks of the merge
  // phase, see `compressedExternalIdTable::makeMergePhaseBlockStorageFactory`.
  // How many of those blocks a chunk may buffer before it starts spilling is
  // part of the `parameters` that the memory limit was split into, see
  // `compressedExternalIdTable::numBufferedOutputBlocksPerChunk`.
  template <size_t N>
  auto makeBlockStorageFactory(
      const compressedExternalIdTable::MergePhaseParameters& parameters) {
    return compressedExternalIdTable::makeMergePhaseBlockStorageFactory<N>(
        mergeExecutor_,
        compressedExternalIdTable::makeSpillFilename(
            this->writer_.filename(), numMergePhases_.fetch_add(1)),
        this->writer_.allocator(), parameters.numBufferedBlocksPerChunk_,
        mergeSpillCompression_);
  }

  // The configuration from which the parameters of the merge phase are derived,
  // see `compressedExternalIdTable::computeMergePhaseParameters`.
  compressedExternalIdTable::MergePhaseConfig makeMergePhaseConfig(
      std::optional<size_t> blocksize) const {
    compressedExternalIdTable::MergePhaseConfig config;
    config.numRuns_ = this->writer_.numIdTables();
    config.numColumns_ = this->numColumns_;
    config.memoryLimit_ = this->memory_;
    config.inputBlockSizePerColumn_ = this->writer_.blockSizeUncompressed();
    config.numBufferedOutputBlocks_ =
        static_cast<size_t>(numBufferedOutputBlocks_);
    config.maxOutputBlockSize_ = maxOutputBlocksize_;
    config.parallelism_ = mergeParallelism_;
    config.outputBlockSizeOverride_ = blocksize;
    config.ignoreMemoryLimit_ =
        EXTERNAL_ID_TABLE_SORTER_IGNORE_MEMORY_LIMIT_FOR_TESTING;
    return config;
  }

  // Warn (once per sorter) if the memory limit forces the merge phase to use
  // less parallelism than the merge executor offers.
  void warnIfParallelismIsReduced(
      const compressedExternalIdTable::MergePhaseParameters& parameters) {
    if (parameters.numChunksInFlight_ >= mergeParallelism_ ||
        reducedParallelismWasLogged_.exchange(true)) {
      return;
    }
    AD_LOG_WARN << "The merge phase of the external sorter can only merge "
                << parameters.numChunksInFlight_
                << " chunks concurrently instead of the " << mergeParallelism_
                << " chunks that the available parallelism offers, because "
                   "of the memory limit of "
                << this->memory_.asString()
                << ". Increasing the memory limit will speed up the merge."
                << std::endl;
  }

  // Let the sorts of the blocks run on the merge executor with the merge
  // parallelism, see `setMergeExecutor`, if the block transformation supports
  // it (see `compressedExternalIdTable::HasSetParallelism`).
  void setBlockSortParallelism() {
    if constexpr (compressedExternalIdTable::HasSetParallelism<
                      BlockTransformation>) {
      this->blockTransformation_.setParallelism(mergeExecutor_,
                                                mergeParallelism_);
    }
  }
};
}  // namespace ad_utility

#endif  // QLEVER_COMPRESSEDEXTERNALIDTABLE_H
