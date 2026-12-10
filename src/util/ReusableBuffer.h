// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_REUSABLEBUFFER_H
#define QLEVER_SRC_UTIL_REUSABLEBUFFER_H

#include <cstddef>
#include <memory>
#include <type_traits>

#include "backports/memory.h"
#include "backports/span.h"
#include "util/ResetWhenMoved.h"

namespace ad_utility {

// A block of uninitialized memory that can be reused for arrays of different
// trivial types (see `getAs`). It only grows, until it is `release`d.
class ReusableBuffer {
 private:
  // NOTE: An array of `std::byte` from `new` is suitably aligned for every
  // type that fits into it and is not over-aligned (see the `static_assert` in
  // `getAs`), and it may provide the storage for objects of other types.
  std::unique_ptr<std::byte[]> data_;
  // The size of `data_` in bytes. It is a `ResetWhenMoved`, so that a
  // moved-from buffer is empty with the defaulted move operations.
  ResetWhenMoved<size_t, 0> numBytes_ = 0;

 public:
  // Return an array of `numElements` (uninitialized) objects of type `T` in
  // the memory of this buffer. If the buffer is too small, its old memory is
  // freed before the new memory is allocated, and the old content is lost.
  //
  // NOTE: All the returned arrays share the same memory, so each call
  // invalidates the arrays that were returned by the previous calls.
  template <typename T>
  ql::span<T> getAs(size_t numElements) {
    static_assert(std::is_trivially_copyable_v<T> &&
                  std::is_trivially_destructible_v<T>);
    static_assert(alignof(T) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);
    const size_t numBytes = numElements * sizeof(T);
    if (numBytes_ < numBytes) {
      // Free the old memory first, so that the old and the new memory are
      // never held at the same time.
      release();
      // NOTE: The array is default-initialized, so the memory is not touched
      // here (which matters, because the sorts that use these buffers write
      // all of it anyway).
      data_ = ql::make_unique_for_overwrite<std::byte[]>(numBytes);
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

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_REUSABLEBUFFER_H
