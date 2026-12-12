// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "util/ReturnFreedMemory.h"

#include <cstdlib>

#ifdef __linux__
#include <sys/utsname.h>

// The control interface of `jemalloc`, see `KernelBugWorkaround.cpp` for why
// it is declared weak and only on Linux.
extern "C" int mallctl(const char* name, void* oldp, size_t* oldlenp,
                       void* newp, size_t newlen) __attribute__((weak));
#endif

namespace ad_utility {

// _____________________________________________________________________________
bool returnFreedMemoryToOs(
    std::string_view machine, std::string_view release, bool disabledByUser,
    kernelBugWorkaround::MallctlFunction mallctlFunction) {
  if (!mallctlFunction) {
    return false;
  }
  if (kernelBugWorkaround::mayHaveBug(machine, release) && !disabledByUser) {
    return false;
  }
  // The arena index 4096 is `MALLCTL_ARENAS_ALL` of `jemalloc` 5 and stands
  // for all arenas.
  return mallctlFunction("arena.4096.purge", nullptr, nullptr, nullptr, 0) == 0;
}

// _____________________________________________________________________________
bool returnFreedMemoryToOs() {
#ifndef __linux__
  return false;
#else
  struct utsname name;
  if (uname(&name) != 0) {
    return false;
  }
  bool disabledByUser = std::getenv(kernelBugWorkaround::disableEnvVar);
  // A null function pointer yields an empty `MallctlFunction`.
  return returnFreedMemoryToOs(name.machine, name.release, disabledByUser,
                               &mallctl);
#endif
}

}  // namespace ad_utility
