// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_BUFFERS_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_BUFFERS_H

#include <cstddef>

#include "util/ReusableBuffer.h"

namespace ad_utility::rowMajorSort {

// The memory that `sortIdTable` (see `RowMajorSort.h`) works in: the key rows,
// the second buffer that the parallel sample sort scatters the key rows into
// (and that is afterwards used for permuting the columns that are not keys,
// one column at a time), and the bucket indices of the sample sort. See
// `bytesPerRow` for the memory per row of a table.
//
// The owner of such buffers reuses them for several sorts, because a freshly
// allocated buffer of the size of a large table has to be faulted in page by
// page, which can cost more than the sort itself. When there will be no more
// sorts, the owner calls `release`, so that the memory is not held for the
// rest of its lifetime.
struct Buffers {
  ReusableBuffer keys_;
  ReusableBuffer scratch_;
  ReusableBuffer buckets_;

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

}  // namespace ad_utility::rowMajorSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_BUFFERS_H
