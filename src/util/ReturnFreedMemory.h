// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_RETURNFREEDMEMORY_H
#define QLEVER_SRC_UTIL_RETURNFREEDMEMORY_H

#include <string_view>

#include "util/KernelBugWorkaround.h"

namespace ad_utility {

// Return the memory that was freed but that `jemalloc` still holds to the
// operating system. Return true if `jemalloc` was asked to do so. Do nothing
// and return false if QLever doesn't use `jemalloc` or if the workaround from
// `KernelBugWorkaround.h` is active (which exists to keep `jemalloc` from
// returning memory).
//
// Call this after an event that frees a large amount of memory at once, for
// example, when the old index is destroyed after an index rebuild.
//
// NOTE: By default, `jemalloc` returns the freed memory of an arena only when
// a thread allocates from that arena again. In a server with many threads,
// most of the memory of such an event otherwise stays with the process for a
// long time. The call takes time proportional to the amount of freed memory,
// so don't call it after small events like a single query.
bool returnFreedMemoryToOs();

// The same, but with the `machine` and `release` of the kernel, the presence
// of the environment variable `kernelBugWorkaround::disableEnvVar`, and the
// `mallctl` function of `jemalloc` given explicitly (for testing).
bool returnFreedMemoryToOs(
    std::string_view machine, std::string_view release, bool disabledByUser,
    kernelBugWorkaround::MallctlFunction mallctlFunction);

// A base class that calls `returnFreedMemoryToOs` when an object is destroyed.
// The destructor of a base class runs after the members of the derived class
// have been destroyed, so the memory of the members is included.
struct ReturnFreedMemoryOnDestruction {
  ~ReturnFreedMemoryOnDestruction() { returnFreedMemoryToOs(); }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_RETURNFREEDMEMORY_H
