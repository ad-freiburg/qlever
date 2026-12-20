// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_CONCURRENTFILEWRITER_H
#define QLEVER_SRC_UTIL_CONCURRENTFILEWRITER_H

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <unordered_map>

#include "util/Synchronized.h"

namespace ad_utility {

// Write disjoint ranges of one file from many threads at the same time. The
// file must exist, and each of its bytes from `initialSize` on must be written
// exactly once.
//
// With the `pwrite` of `ad_utility::File`, the writes of the threads do not
// run in parallel: a file system takes the lock of the file exclusively for
// each write that goes through the page cache, so with many threads most of
// them wait for that lock. A write with direct I/O (`O_DIRECT`) only takes
// the lock shared, as long as it does not extend the file. This class
// therefore writes with direct I/O where the operating system and the file
// system support it, and with `pwrite` through the page cache otherwise.
//
// NOTE: Direct I/O only writes whole pages from page-aligned memory. So the
// range of a `write` is split into the whole pages that it covers, which are
// copied to an aligned buffer and written right away, and the up to two
// pieces at its borders. A page at a border is assembled from the pieces of
// the adjacent ranges and written when it is complete. The file is allocated
// ahead of the writes (see `reserve`) and cut to its final size by `close`.
class ConcurrentFileWriter {
 public:
  static constexpr uint64_t pageSize_ = 4096;

 private:
  // The largest number of bytes that are copied and written at once.
  static constexpr uint64_t maxBytesPerWrite_ = uint64_t{4} << 20;
  // The file is allocated in steps that double from the first to the second
  // value.
  static constexpr uint64_t minAllocationStep_ = uint64_t{64} << 20;
  static constexpr uint64_t maxAllocationStep_ = uint64_t{16} << 30;

  struct Free {
    void operator()(char* bytes) const { std::free(bytes); }
  };
  using AlignedBytes = std::unique_ptr<char[], Free>;
  static AlignedBytes allocateAligned(size_t numBytes);

  // A page at the border of a range, of which not all bytes have arrived yet.
  struct IncompletePage {
    AlignedBytes bytes_;
    uint64_t numBytes_ = 0;
  };

  std::string filename_;
  // The file descriptor for direct I/O (-1 if direct I/O is not used), and
  // the one for writes through the page cache (-1 after `close`).
  int directFd_ = -1;
  int bufferedFd_ = -1;
  // The incomplete pages by the number of the page. Only used with direct
  // I/O.
  Synchronized<std::unordered_map<uint64_t, IncompletePage>> incompletePages_;
  // The number of bytes that are allocated for the file. Only used with
  // direct I/O.
  Synchronized<uint64_t> allocatedSize_{uint64_t{0}};
  // Set when a direct write has failed (for example because the pages of the
  // file system are larger than `pageSize_`). All further writes then go
  // through the page cache.
  std::atomic<bool> directWriteFailed_ = false;

 public:
  // Open the existing file `filename`, of which the first `initialSize` bytes
  // are already written (and are kept). With `tryDirectIo == false`, all
  // writes go through the page cache.
  explicit ConcurrentFileWriter(std::string filename, uint64_t initialSize = 0,
                                bool tryDirectIo = true);
  // Close the file without setting its size if `close` was not called.
  ~ConcurrentFileWriter();
  ConcurrentFileWriter(const ConcurrentFileWriter&) = delete;
  ConcurrentFileWriter& operator=(const ConcurrentFileWriter&) = delete;

  // True iff the writes use direct I/O.
  bool usesDirectIo() const { return directFd_ >= 0 && !directWriteFailed_; }

  // Make sure that the file is allocated up to the offset `end`. This must
  // be called before a range that ends at `end` or before it is written. It is
  // thread-safe and cheap, except when it has to allocate.
  void reserve(uint64_t end);

  // Write `numBytes` bytes at the given `offset`. Thread-safe, see the class
  // comment. Throw an exception if not all the bytes could be written.
  void write(const void* bytes, uint64_t numBytes, uint64_t offset);

  // Write the pages that are still incomplete, set the size of the file to
  // `finalSize`, and close it. No other thread may use the writer anymore.
  void close(uint64_t finalSize);

 private:
  // Write whole pages from aligned memory with direct I/O, or, if that fails,
  // through the page cache.
  void writeAligned(const char* bytes, uint64_t numBytes, uint64_t offset);
  // Write through the page cache.
  void writeBuffered(const char* bytes, uint64_t numBytes,
                     uint64_t offset) const;
  // Add a range that lies inside one page to that page, and write the page if
  // it is complete.
  void addToIncompletePage(const char* bytes, uint64_t numBytes,
                           uint64_t offset);
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_CONCURRENTFILEWRITER_H
