// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "util/ReturnFreedMemory.h"

using ad_utility::returnFreedMemoryToOs;
using ad_utility::kernelBugWorkaround::MallctlFunction;

namespace {
// Return a mock of `mallctl` that appends the name of each call to `calls` and
// returns `returnValue`.
MallctlFunction makeMallctlMock(std::vector<std::string>& calls,
                                int returnValue = 0) {
  return [&calls, returnValue](const char* name, void*, size_t*, void*,
                               size_t) -> int {
    calls.emplace_back(name);
    return returnValue;
  };
}
}  // namespace

// Test that `jemalloc` is asked to purge all arenas, and that the result says
// whether that worked.
TEST(ReturnFreedMemory, purgesAllArenas) {
  // A successful call purges all arenas with a single call of `mallctl`.
  std::vector<std::string> calls;
  EXPECT_TRUE(returnFreedMemoryToOs("x86_64", "7.0.0-38-generic", false,
                                    makeMallctlMock(calls)));
  EXPECT_THAT(calls, ::testing::ElementsAre("arena.4096.purge"));

  // A failing call is reported.
  EXPECT_FALSE(returnFreedMemoryToOs("x86_64", "7.0.0-38-generic", false,
                                     makeMallctlMock(calls, 1)));
  EXPECT_EQ(calls.size(), 2u);
}

// Test that nothing happens without `jemalloc`, and on a kernel for which the
// workaround of `KernelBugWorkaround.h` is active.
TEST(ReturnFreedMemory, noJemallocOrKernelBug) {
  // An empty `MallctlFunction` stands for a binary without `jemalloc`.
  EXPECT_FALSE(returnFreedMemoryToOs("x86_64", "7.0.0-38-generic", false, {}));

  // The workaround keeps `jemalloc` from returning memory, so don't purge.
  std::vector<std::string> calls;
  EXPECT_FALSE(returnFreedMemoryToOs("aarch64", "7.0.0-1017-azure", false,
                                     makeMallctlMock(calls)));
  EXPECT_TRUE(calls.empty());

  // With the workaround disabled by the user, purge.
  EXPECT_TRUE(returnFreedMemoryToOs("aarch64", "7.0.0-1017-azure", true,
                                    makeMallctlMock(calls)));
  EXPECT_THAT(calls, ::testing::ElementsAre("arena.4096.purge"));
}

// Test that the overload without arguments works on any machine, and that the
// base class calls it on destruction.
TEST(ReturnFreedMemory, realCall) {
  // The result depends on the machine, except that there is no purge outside
  // of Linux.
  [[maybe_unused]] bool purged = returnFreedMemoryToOs();
#ifndef __linux__
  EXPECT_FALSE(purged);
#endif

  // An object with the base class and a member with 4 MB can be destroyed.
  struct S : ad_utility::ReturnFreedMemoryOnDestruction {
    std::vector<int> v_ = std::vector<int>(1'000'000);
  };
  { S s; }
}
