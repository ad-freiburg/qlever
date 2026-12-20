// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_COMPRESSEDIDTABLECHUNKQUEUE_H
#define QLEVER_SRC_ENGINE_IDTABLE_COMPRESSEDIDTABLECHUNKQUEUE_H

// The queue of a single chunk of a `CompressedIdTableBlockStorage`, which is
// where all the actual work of that storage happens (see
// `CompressedIdTableBlockStorage.h`). Both are coroutine-based, so this whole
// header is empty when `QLEVER_REDUCED_FEATURE_SET_FOR_CPP17` is set, see
// `util/parallelBlockMerge/BlockStorage.h`.
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/experimental/channel.hpp>
#include <boost/asio/experimental/channel_error.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp>
#include <cstddef>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <variant>

#include "engine/idTable/CompressedIdTableBlocks.h"
#include "engine/idTable/IdTable.h"
#include "util/AsioHelpers.h"
#include "util/CompressedBlockFile.h"
#include "util/Exception.h"
#include "util/ExceptionHandling.h"
#include "util/Forward.h"
#include "util/NoCopyNoMove.h"
#include "util/parallelBlockMerge/BlockStorage.h"

namespace ad_utility::compressedIdTable {

// The FIFO queue of the blocks of a single chunk of a
// `CompressedIdTableBlockStorage`, which keeps only a bounded number of them in
// memory and spills the rest to a file of its own, compressed.
//
// The blocks keep their order no matter whether they were spilled, because a
// single FIFO holds the blocks that are still in memory *and* the metadata of
// the spilled ones, see `Entry`. That FIFO is a `net::experimental::channel`,
// which also provides the rendezvous between the producer and the consumer. It
// is deliberately *unbounded*, because a spilled entry is only a handful of
// bytes of metadata; the blocks in memory are counted separately in
// `numBlocksInMemory_`.
//
// THREAD SAFETY: All the state of this queue is confined to a strand of its
// own, onto which its operations schedule themselves, so they may be initiated
// from anywhere. Nothing ever blocks that strand, as the compression and the
// writes run on the `ioExecutor`, and the reads and the decompression are left
// to the consumer, see `deferSpilledBlock`.
//
// LIFETIME: This queue and its spill file have to outlive every operation of
// them that is in flight. The operations of this class itself use a raw `this`
// and rely on the `CompressedIdTableBlockStorage`, whose operations hold a
// `shared_ptr` to the queue for their whole duration. The spill file is shared
// with the writes that run on the `ioExecutor` and with the readers of the
// deferred blocks, and may outlive the queue.
template <size_t NumCols = 0>
class ChunkQueue : public NoCopyNoMove,
                   public std::enable_shared_from_this<ChunkQueue<NumCols>> {
 public:
  using Block = IdTableStatic<NumCols>;
  using OptionalBlock = parallelBlockMerge::OptionalBlock<Block>;
  using GetResult = parallelBlockMerge::GetResult<Block>;
  using DeferredBlock = parallelBlockMerge::DeferredBlock<Block>;
  using Strand = parallelBlockMerge::Strand;

 private:
  // A single value in the FIFO: either a block that is still in memory (where
  // an empty `OptionalBlock` is the end-of-chunk sentinel), or the metadata of
  // a block that was spilled to the file of this queue.
  using Entry = std::variant<OptionalBlock, BlockMetadata>;

  // The FIFO itself, see the class comment above. It is a plain (and not a
  // `concurrent_channel`), because all of its uses are confined to `strand_`.
  using EntryChannel =
      net::experimental::channel<void(boost::system::error_code, Entry)>;

  // The file that this queue spills to. It is shared, because an operation that
  // runs on the `ioExecutor_` holds on to it while this queue may already be
  // done with it, see the LIFETIME note above.
  using SharedSpillFile = std::shared_ptr<CompressedBlockFile>;

  net::any_io_executor ioExecutor_;
  Strand strand_;
  AllocatorWithLimit<Id> allocator_;
  std::string filename_;
  CompressedBlockFile::CompressionLevel compressionLevel_;
  size_t maxBufferedBlocks_;
  // The ZSTD contexts and compression buffers of the spill file, which are
  // shared by all chunks of a merge, see `CompressedIdTableBlockStorage`.
  std::shared_ptr<const ThreadLocalZstdContext> zstdContext_;
  EntryChannel entries_;
  // The number of entries in `entries_` that are blocks which are still in
  // memory. The end-of-chunk sentinel does not count, because it occupies no
  // memory and therefore is never spilled.
  size_t numBlocksInMemory_ = 0;
  // The file of this queue, created with its first spilled block and null for a
  // queue that has not spilled anything (yet).
  SharedSpillFile spillFile_;
  // True while a consumer is suspended on `entries_`. This is only used to
  // check the PRECONDITION that at most one consumer of a chunk waits at any
  // time (the channel itself would happily queue up several of them, and the
  // FIFO order would then be lost), see `BlockStorageConcept::getBlock`.
  bool hasWaitingConsumer_ = false;
  // Set by `finish`, so that a spill which completes afterwards knows that
  // nobody is left who could care about its block.
  bool wasFinished_ = false;

 public:
  // Construct from the `ioExecutor` on which the compression and the writes
  // are run and from which the strand of this queue is derived, the `allocator`
  // for the blocks that are read back, the name of the file to spill to (which
  // is overwritten if it already exists and deleted again as soon as this queue
  // is done with it), the `compressionLevel` that the spilled blocks are stored
  // with, the number of blocks that are kept in memory before this queue
  // starts spilling (if it is zero, every block is spilled), and the
  // `zstdContext` that the spill file uses.
  ChunkQueue(net::any_io_executor ioExecutor, AllocatorWithLimit<Id> allocator,
             std::string filename,
             CompressedBlockFile::CompressionLevel compressionLevel,
             size_t maxBufferedBlocks,
             std::shared_ptr<const ThreadLocalZstdContext> zstdContext)
      : ioExecutor_{std::move(ioExecutor)},
        strand_{net::make_strand(ioExecutor_)},
        allocator_{std::move(allocator)},
        filename_{std::move(filename)},
        compressionLevel_{compressionLevel},
        maxBufferedBlocks_{maxBufferedBlocks},
        zstdContext_{std::move(zstdContext)},
        entries_{strand_, std::numeric_limits<size_t>::max()} {}

  // Append the `block` (or the end-of-chunk sentinel) to this queue, spilling
  // it if this queue already buffers `maxBufferedBlocks` blocks. Complete with
  // whether the block was stored at all, see
  // `BlockStorageConcept::storeBlock`.
  //
  // If `mayKeepInMemory` is `false`, then the `block` is spilled even if this
  // queue has room for it.
  template <typename CompletionToken>
  auto storeBlock(OptionalBlock block, bool mayKeepInMemory,
                  CompletionToken&& completionToken) {
    return net::co_spawn(
        strand_,
        [](ChunkQueue* self, OptionalBlock block,
           bool mayKeepInMemory) -> net::awaitable<bool> {
          AD_CORRECTNESS_CHECK(self->strand_.running_in_this_thread());
          // The end-of-chunk sentinel is never spilled, because it occupies no
          // memory and the consumer needs it to make progress.
          if (!block.has_value() ||
              (mayKeepInMemory &&
               self->numBlocksInMemory_ < self->maxBufferedBlocks_)) {
            self->enqueueBlockWithoutSpilling(std::move(block));
            co_return true;
          }
          // NOTE: The result is stored in a variable instead of being
          // `co_return`ed directly, because GCC 11 miscompiles a `co_return
          // co_await`.
          bool wasStored = co_await self->spillBlock(std::move(block).value());
          co_return wasStored;
        }(this, std::move(block), mayKeepInMemory),
        AD_FWD(completionToken));
  }

  // Remove the front of this queue, and suspend if this queue is currently
  // empty, see `BlockStorageConcept::getBlock`. A block that was spilled is
  // handed out as a `DeferredBlock` that reads it back from the file, see
  // `deferSpilledBlock`.
  template <typename CompletionToken>
  auto getBlock(CompletionToken&& completionToken) {
    return net::co_spawn(strand_, getBlockImpl(), AD_FWD(completionToken));
  }

  // Wake up the consumer that currently waits for the next entry of this queue,
  // if there is one, and complete it as cancelled, see
  // `BlockStorageConcept::cancelAll`. Callable from anywhere, because the
  // actual cancellation is scheduled onto `strand_`.
  //
  // NOTE: There is nothing to do for the producer: it never waits for the
  // consumer, only for its own I/O, and such a write is not cancelled but runs
  // to completion and is then still reported as stored. That is harmless,
  // because `InOrderBlockSink` combines that result with its own stop flag and
  // therefore tells the producer to stop anyway.
  //
  // NOTE: This only cancels the operations that are currently suspended and
  // does not close the channel, so a spill that completes afterwards can still
  // append its metadata.
  void cancelWaitingConsumer() noexcept {
    ad_utility::terminateIfThrows(
        [this] {
          net::post(strand_, [self = this->shared_from_this()] {
            self->entries_.cancel();
          });
        },
        "Cancelling the consumer of a chunk failed.");
  }

 private:
  // The body of `getBlock`.
  //
  // PRECONDITION: This runs on `strand_`.
  net::awaitable<GetResult> getBlockImpl() {
    AD_CORRECTNESS_CHECK(strand_.running_in_this_thread());
    AD_CORRECTNESS_CHECK(!hasWaitingConsumer_);
    hasWaitingConsumer_ = true;
    // NOTE: The result is bound to a single variable which is only then
    // destructured, because GCC 15 and 16 miscompile a structured binding by
    // value in a coroutine.
    auto received =
        co_await entries_.async_receive(net::as_tuple(net::use_awaitable));
    auto& [errorCode, entry] = received;
    hasWaitingConsumer_ = false;
    if (errorCode) {
      // The channel is never closed, so the only way a receive can fail is that
      // it was cancelled, see `cancelWaitingConsumer`.
      AD_CORRECTNESS_CHECK(errorCode ==
                           net::experimental::error::channel_cancelled);
      co_return GetResult::cancelled();
    }
    if (std::holds_alternative<BlockMetadata>(entry)) {
      co_return GetResult::fromDeferredBlock(
          deferSpilledBlock(std::get<BlockMetadata>(std::move(entry))));
    }
    OptionalBlock block = std::get<OptionalBlock>(std::move(entry));
    if (!block.has_value()) {
      finish();
      co_return GetResult::endOfChunk();
    }
    AD_CORRECTNESS_CHECK(numBlocksInMemory_ > 0);
    --numBlocksInMemory_;
    co_return GetResult::fromBlock(std::move(block).value());
  }

  // The body of `storeBlock` for a value that is kept in memory: append it to
  // the FIFO, and account for it unless it is the end-of-chunk sentinel.
  void enqueueBlockWithoutSpilling(OptionalBlock block) {
    bool isBlock = block.has_value();
    bool wasSent =
        entries_.try_send(boost::system::error_code{}, Entry{std::move(block)});
    // The channel is unbounded and is never closed, so the only way a send can
    // fail is a failed allocation, which throws instead.
    AD_CORRECTNESS_CHECK(wasSent);
    if (isBlock) {
      ++numBlocksInMemory_;
    }
  }

  // The body of `storeBlock` for a block that has to be spilled: compress
  // the block and write it to the file of this queue on the `ioExecutor_`, then
  // append its metadata to the FIFO back on the `strand_`. Create the file
  // first if this is the first block that this queue spills.
  net::awaitable<bool> spillBlock(Block block) {
    SharedSpillFile file = getOrCreateSpillFile();
    // NOTE: The function that runs on the `ioExecutor_` is a named variable and
    // not a temporary inside the `co_await` expression, because GCC 11 destroys
    // such a temporary twice (a double free of the columns of the `block`).
    auto writeToFile = [file = std::move(file), block = std::move(block)] {
      // NOTE: This runs on the plain `ioExecutor_` and may therefore
      // overlap with a read of the same file (never with another write, as
      // a chunk has a single producer). That is safe, because a
      // `CompressedBlockFile` synchronizes its operations internally. The
      // block becomes readable as soon as `writeBlock` has returned,
      // because neither the appends nor the reads of that file go through
      // the buffer of the `FILE*`, and its chunk may indeed be consumed
      // while further blocks are still being written.
      return writeBlock(*file, block, 0, block.numRows());
    };
    BlockMetadata metadata = co_await runFunctionOnExecutor(
        ioExecutor_, std::move(writeToFile), net::use_awaitable);
    AD_CORRECTNESS_CHECK(strand_.running_in_this_thread());
    if (wasFinished_) {
      // This chunk was finished while the block was being written, so there is
      // no consumer left that could care about that block.
      co_return false;
    }
    bool wasSent = entries_.try_send(boost::system::error_code{},
                                     Entry{std::move(metadata)});
    // See the corresponding note in `enqueueBlockWithoutSpilling`.
    AD_CORRECTNESS_CHECK(wasSent);
    co_return true;
  }

  // The body of `getBlockImpl` for an entry that was spilled: return a
  // `DeferredBlock` that reads that block back from the file of this queue
  // when it is materialized. The read is deliberately *not* done here, but left
  // to the consumer, which thereby can read several consecutive blocks
  // concurrently, see `parallelBlockMerge::DeferredBlock`.
  //
  // NOTE: The reader shares the file of this queue, which is therefore only
  // deleted once the last reader is gone, even if this queue is finished
  // before. The consumer (see `detail::BlockPrefetcher`) materializes and
  // destroys the reader on its executor, so that expensive deletion never runs
  // on `strand_`, see the IMPORTANT note at `finish`.
  //
  // PRECONDITION: This runs on `strand_`.
  DeferredBlock deferSpilledBlock(BlockMetadata metadata) const {
    // NOTE: A spilled entry can only exist if this queue has a file.
    AD_CORRECTNESS_CHECK(spillFile_ != nullptr);
    return DeferredBlock::fromReader([file = spillFile_,
                                      metadata = std::move(metadata),
                                      allocator = allocator_]() -> Block {
      // NOTE: This may run concurrently with other reads and with a write
      // of the same file, which is safe, because a `CompressedBlockFile`
      // synchronizes its operations internally.
      return readBlock<NumCols>(*file, metadata, allocator);
    });
  }

  // Return the file that this queue spills to, creating it if this is its first
  // spilled block.
  //
  // PRECONDITION: This runs on `strand_`.
  SharedSpillFile getOrCreateSpillFile() {
    AD_CORRECTNESS_CHECK(strand_.running_in_this_thread());
    if (spillFile_ == nullptr) {
      spillFile_ = std::make_shared<CompressedBlockFile>(
          filename_, compressionLevel_, zstdContext_);
    }
    return spillFile_;
  }

  // Remember that this queue is done and destroy its file. This is called
  // exactly when the end-of-chunk sentinel is handed out, from which point
  // nothing will ever be read from this queue again, so no consumer can be
  // waiting on it either.
  //
  // IMPORTANT: The last reference to the file must not die on `strand_`, which
  // nothing may block: closing and unlinking it is expensive, and doing so on
  // the strand instead of on the `ioExecutor_` cost 14 % of a whole merge in a
  // benchmark.
  //
  // PRECONDITION: This runs on `strand_`.
  void finish() noexcept {
    // NOTE: The whole body is guarded, not only the deletion of the file:
    // failing to schedule that deletion would leak the file, and there is
    // nobody left who could handle that, as this is called from the middle of
    // a coroutine that is about to hand out the end-of-chunk sentinel.
    ad_utility::terminateIfThrows(
        [this] {
          wasFinished_ = true;
          if (spillFile_ == nullptr) {
            return;
          }
          net::post(ioExecutor_, [file = std::move(spillFile_)]() mutable {
            // NOTE: The handler runs long after this function has returned and
            // is therefore guarded separately. A handler must not throw, and
            // the destructor of a `CompressedBlockFile` may (it deletes the
            // file).
            ad_utility::terminateIfThrows([&file] { file.reset(); },
                                          "Deleting the spill file of a chunk "
                                          "failed.");
          });
        },
        "Finishing a chunk of a `CompressedIdTableBlockStorage` failed.");
  }
};

}  // namespace ad_utility::compressedIdTable

#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

#endif  // QLEVER_SRC_ENGINE_IDTABLE_COMPRESSEDIDTABLECHUNKQUEUE_H
