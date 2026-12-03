// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_BUFFERS_H
#define QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_BUFFERS_H

#include <cstddef>
#include <memory>
#include <type_traits>

#include "backports/span.h"

namespace ad_utility {
namespace bitwiseKeySort {

// A block of uninitialized memory that can be reused for arrays of different
// trivial types (see `getAs`). It only grows, until it is `release`d.
class ReusableBuffer {
 private:
  // NOTE: An array of `std::byte` is suitably aligned for every type that fits
  // into it, and it may provide the storage for objects of other types.
  std::unique_ptr<std::byte[]> data_;
  size_t numBytes_ = 0;

 public:
  // Return an array of `numElements` (uninitialized) objects of type `T` in
  // the memory of this buffer. If the buffer is too small, its old memory is
  // freed before the new memory is allocated, and the old content is lost.
  template <typename T>
  ql::span<T> getAs(size_t numElements) {
    static_assert(std::is_trivially_copyable_v<T> &&
                  std::is_trivially_destructible_v<T>);
    const size_t numBytes = numElements * sizeof(T);
    if (numBytes_ < numBytes) {
      release();
      // NOTE: The array is default-initialized, so the memory is not touched
      // here (which matters, because the sorts that use these buffers write
      // all of it anyway).
      data_.reset(new std::byte[numBytes]);
      numBytes_ = numBytes;
    }
    return {reinterpret_cast<T*>(data_.get()), numElements};
  }

  // Free the memory of the buffer.
  void release() {
    data_.reset();
    numBytes_ = 0;
  }

  // Return the size of the memory that the buffer currently holds, in bytes.
  size_t numBytes() const { return numBytes_; }
};

}  // namespace bitwiseKeySort

// The memory that `sortByBitwiseKeys` (see `BitwiseKeySort.h`) works in: the
// key rows, the second buffer that the parallel sample sort scatters the key
// rows into, and the bucket indices of the sample sort. See
// `bitwiseKeySortBytesPerRow` for the memory per row of a table.
//
// The owner of such buffers reuses them for several sorts, because a freshly
// allocated buffer of the size of a large table has to be faulted in page by
// page, which can cost more than the sort itself. When there will be no more
// sorts, the owner calls `release`, so that the memory is not held for the
// rest of its lifetime.
struct BitwiseKeySortBuffers {
  bitwiseKeySort::ReusableBuffer keys_;
  bitwiseKeySort::ReusableBuffer scratch_;
  bitwiseKeySort::ReusableBuffer buckets_;

  // Free the memory of all the buffers.
  void release() {
    keys_.release();
    scratch_.release();
    buckets_.release();
  }

  // Return the size of the memory that the buffers currently hold, in bytes.
  size_t numBytes() const {
    return keys_.numBytes() + scratch_.numBytes() + buckets_.numBytes();
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_IDTABLE_BITWISEKEYSORT_BUFFERS_H
