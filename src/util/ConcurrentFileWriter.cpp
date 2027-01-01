// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "util/ConcurrentFileWriter.h"

#include <absl/strings/str_cat.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>

#include "util/Exception.h"
#include "util/Log.h"

namespace ad_utility {

// _____________________________________________________________________________
auto ConcurrentFileWriter::allocateAligned(size_t numBytes) -> AlignedBytes {
  void* bytes = nullptr;
  if (posix_memalign(&bytes, pageSize_, numBytes) != 0) {
    throw std::bad_alloc{};
  }
  return AlignedBytes{static_cast<char*>(bytes)};
}

// _____________________________________________________________________________
ConcurrentFileWriter::ConcurrentFileWriter(std::string filename,
                                           uint64_t initialSize,
                                           bool tryDirectIo)
    : filename_{std::move(filename)} {
  bufferedFd_ = ::open(filename_.c_str(), O_WRONLY);
  if (bufferedFd_ < 0) {
    throw std::runtime_error{absl::StrCat("Opening file \"", filename_,
                                          "\" for writing failed (",
                                          std::strerror(errno), ")")};
  }
#ifdef O_DIRECT
  if (tryDirectIo) {
    directFd_ = ::open(filename_.c_str(), O_WRONLY | O_DIRECT);
  }
#else
  (void)tryDirectIo;
#endif
  if (directFd_ < 0) {
    return;
  }
  *allocatedSize_.wlock() = initialSize;

  // If the bytes that are already written end inside a page, that page starts
  // as an incomplete page with these bytes.
  const uint64_t numBytesInLastPage = initialSize % pageSize_;
  if (numBytesInLastPage > 0) {
    IncompletePage page{allocateAligned(pageSize_), numBytesInLastPage};
    std::memset(page.bytes_.get(), 0, pageSize_);
    const uint64_t pageOffset = initialSize - numBytesInLastPage;
    int readFd = ::open(filename_.c_str(), O_RDONLY);
    ssize_t numBytesRead =
        readFd < 0 ? -1
                   : ::pread(readFd, page.bytes_.get(), numBytesInLastPage,
                             static_cast<off_t>(pageOffset));
    if (readFd >= 0) {
      ::close(readFd);
    }
    if (numBytesRead != static_cast<ssize_t>(numBytesInLastPage)) {
      throw std::runtime_error{absl::StrCat(
          "Reading the last ", numBytesInLastPage, " of the first ",
          initialSize, " bytes of file \"", filename_, "\" failed")};
    }
    incompletePages_.wlock()->emplace(pageOffset / pageSize_, std::move(page));
  }
}

// _____________________________________________________________________________
ConcurrentFileWriter::~ConcurrentFileWriter() {
  if (directFd_ >= 0) {
    ::close(directFd_);
  }
  if (bufferedFd_ >= 0) {
    ::close(bufferedFd_);
  }
}

// _____________________________________________________________________________
void ConcurrentFileWriter::reserve(uint64_t end) {
  if (directFd_ < 0) {
    return;
  }
  auto allocatedSize = allocatedSize_.wlock();
  if (end <= *allocatedSize) {
    return;
  }
  // Allocate in steps that grow with the file, so that a small file does not
  // temporarily take much more space than it needs, and a large file is
  // rarely extended (which waits for the direct writes in flight).
  const uint64_t step =
      std::clamp(*allocatedSize, minAllocationStep_, maxAllocationStep_);
  const uint64_t newSize = (end / step + 1) * step;
  // Without `fallocate` (not every operating system and file system supports
  // it), the file gets a hole instead, which is correct, but slower to write
  // to.
  bool isAllocated = false;
#ifdef __linux__
  isAllocated = ::fallocate(directFd_, 0, static_cast<off_t>(*allocatedSize),
                            static_cast<off_t>(newSize - *allocatedSize)) == 0;
#endif
  if (!isAllocated &&
      ::ftruncate(directFd_, static_cast<off_t>(newSize)) != 0) {
    throw std::runtime_error{absl::StrCat("Extending file \"", filename_,
                                          "\" to ", newSize, " bytes failed (",
                                          std::strerror(errno), ")")};
  }
  *allocatedSize = newSize;
}

// _____________________________________________________________________________
void ConcurrentFileWriter::writeBuffered(const char* bytes, uint64_t numBytes,
                                         uint64_t offset) const {
  uint64_t numBytesWritten = 0;
  while (numBytesWritten < numBytes) {
    const ssize_t result = ::pwrite(
        bufferedFd_, bytes + numBytesWritten, numBytes - numBytesWritten,
        static_cast<off_t>(offset + numBytesWritten));
    if (result < 0 && errno == EINTR) {
      continue;
    }
    // For a nonzero count, `pwrite` returns 0 only in exotic cases, which are
    // treated as an error to never loop forever.
    if (result <= 0) {
      throw std::runtime_error{absl::StrCat(
          "Writing ", numBytes, " bytes at offset ", offset, " to file \"",
          filename_, "\" failed after ", numBytesWritten, " bytes (",
          result < 0 ? std::strerror(errno) : "no bytes were written", ")")};
    }
    numBytesWritten += static_cast<uint64_t>(result);
  }
}

// _____________________________________________________________________________
void ConcurrentFileWriter::writeAligned(const char* bytes, uint64_t numBytes,
                                        uint64_t offset) {
  while (numBytes > 0 && !directWriteFailed_) {
    const ssize_t result =
        ::pwrite(directFd_, bytes, numBytes, static_cast<off_t>(offset));
    if (result < 0 && errno == EINTR) {
      continue;
    }
    // A direct write that fails is repeated through the page cache, which
    // either works or throws with the reason.
    if (result <= 0) {
      if (!directWriteFailed_.exchange(true)) {
        AD_LOG_WARN << "A direct write of " << numBytes << " bytes at offset "
                    << offset << " to file \"" << filename_ << "\" failed ("
                    << (result < 0 ? std::strerror(errno)
                                   : "no bytes were written")
                    << "), the remaining writes to this file go through the "
                       "page cache"
                    << std::endl;
      }
      break;
    }
    bytes += result;
    numBytes -= static_cast<uint64_t>(result);
    offset += static_cast<uint64_t>(result);
  }
  writeBuffered(bytes, numBytes, offset);
}

// _____________________________________________________________________________
void ConcurrentFileWriter::addToIncompletePage(const char* bytes,
                                               uint64_t numBytes,
                                               uint64_t offset) {
  if (numBytes == 0) {
    return;
  }
  const uint64_t pageNumber = offset / pageSize_;
  const uint64_t offsetInPage = offset % pageSize_;
  AD_CORRECTNESS_CHECK(offsetInPage + numBytes <= pageSize_);
  AlignedBytes completePage;
  {
    auto incompletePages = incompletePages_.wlock();
    auto& page = (*incompletePages)[pageNumber];
    if (page.bytes_ == nullptr) {
      page.bytes_ = allocateAligned(pageSize_);
      std::memset(page.bytes_.get(), 0, pageSize_);
    }
    std::memcpy(page.bytes_.get() + offsetInPage, bytes, numBytes);
    page.numBytes_ += numBytes;
    AD_CORRECTNESS_CHECK(page.numBytes_ <= pageSize_);
    if (page.numBytes_ == pageSize_) {
      completePage = std::move(page.bytes_);
      incompletePages->erase(pageNumber);
    }
  }
  if (completePage != nullptr) {
    writeAligned(completePage.get(), pageSize_, pageNumber * pageSize_);
  }
}

// _____________________________________________________________________________
void ConcurrentFileWriter::write(const void* bytes, uint64_t numBytes,
                                 uint64_t offset) {
  AD_CONTRACT_CHECK(bufferedFd_ >= 0);
  const char* from = static_cast<const char*>(bytes);
  if (directFd_ < 0) {
    writeBuffered(from, numBytes, offset);
    return;
  }

  // The whole pages of the range are [`alignedBegin`, `alignedEnd`). A range
  // inside a single page has none.
  const uint64_t end = offset + numBytes;
  const uint64_t alignedBegin =
      (offset + pageSize_ - 1) / pageSize_ * pageSize_;
  const uint64_t alignedEnd = end / pageSize_ * pageSize_;
  if (alignedBegin >= alignedEnd) {
    // The range may still touch two pages.
    const uint64_t numBytesInFirstPage =
        std::min(numBytes, pageSize_ - offset % pageSize_);
    addToIncompletePage(from, numBytesInFirstPage, offset);
    addToIncompletePage(from + numBytesInFirstPage,
                        numBytes - numBytesInFirstPage,
                        offset + numBytesInFirstPage);
    return;
  }

  // The pieces before and after the whole pages.
  addToIncompletePage(from, alignedBegin - offset, offset);
  addToIncompletePage(from + (alignedEnd - offset), end - alignedEnd,
                      alignedEnd);

  // The whole pages, via an aligned buffer of this thread.
  thread_local AlignedBytes buffer = allocateAligned(maxBytesPerWrite_);
  for (uint64_t position = alignedBegin; position < alignedEnd;) {
    const uint64_t n = std::min(maxBytesPerWrite_, alignedEnd - position);
    std::memcpy(buffer.get(), from + (position - offset), n);
    writeAligned(buffer.get(), n, position);
    position += n;
  }
}

// _____________________________________________________________________________
void ConcurrentFileWriter::close(uint64_t finalSize) {
  AD_CONTRACT_CHECK(bufferedFd_ >= 0);
  if (directFd_ >= 0) {
    // Only the bytes that were written count for an incomplete page, the rest
    // of it is either cut off below or was never written (which must not
    // happen, see the class comment).
    for (auto& [pageNumber, page] : *incompletePages_.wlock()) {
      reserve((pageNumber + 1) * pageSize_);
      writeAligned(page.bytes_.get(), pageSize_, pageNumber * pageSize_);
    }
    incompletePages_.wlock()->clear();
    if (::ftruncate(directFd_, static_cast<off_t>(finalSize)) != 0) {
      throw std::runtime_error{absl::StrCat(
          "Setting the size of file \"", filename_, "\" to ", finalSize,
          " bytes failed (", std::strerror(errno), ")")};
    }
    ::close(directFd_);
    directFd_ = -1;
  }
  ::close(bufferedFd_);
  bufferedFd_ = -1;
}

}  // namespace ad_utility
