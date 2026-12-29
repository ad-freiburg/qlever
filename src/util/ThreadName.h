// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_THREADNAME_H
#define QLEVER_SRC_UTIL_THREADNAME_H

#if defined(__linux__) || defined(__APPLE__)
#include <pthread.h>
#define QLEVER_THREAD_NAMES_ARE_SUPPORTED
#endif

#include <absl/strings/str_cat.h>

#include <array>
#include <cstddef>
#include <string>
#include <string_view>

// Helpers to name threads. The names are shown by profilers and debuggers (e.g.
// `perf`, `gdb`, or `htop`), and make it easy to tell the threads apart.

namespace ad_utility {

// This is `false` on platforms where the functions below do nothing.
#ifdef QLEVER_THREAD_NAMES_ARE_SUPPORTED
inline constexpr bool threadNamesAreSupported = true;
#else
inline constexpr bool threadNamesAreSupported = false;
#endif

// The maximal length of the name of a thread. This is the limit of Linux, we
// also use it on the other platforms for consistency.
inline constexpr size_t maxThreadNameLength = 15;

// Return `name + suffix`. If this is longer than `maxThreadNameLength`, then
// shorten the `name`, but keep the `suffix`, which typically distinguishes
// several threads with the same `name`.
inline std::string makeThreadName(std::string_view name,
                                  std::string_view suffix) {
  suffix = suffix.substr(0, maxThreadNameLength);
  return absl::StrCat(name.substr(0, maxThreadNameLength - suffix.size()),
                      suffix);
}

// Set the name of the calling thread. Names that are longer than
// `maxThreadNameLength` are truncated.
inline void setNameOfCurrentThread([[maybe_unused]] std::string_view name) {
#ifdef QLEVER_THREAD_NAMES_ARE_SUPPORTED
  // The string has to be null-terminated. The name is only a debugging aid, so
  // ignore errors.
  std::string truncated{name.substr(0, maxThreadNameLength)};
#ifdef __APPLE__
  pthread_setname_np(truncated.c_str());
#else
  pthread_setname_np(pthread_self(), truncated.c_str());
#endif
#endif
}

// Return the name of the calling thread, or an empty string if thread names are
// not supported.
inline std::string getNameOfCurrentThread() {
  // Some platforms require a larger buffer than `maxThreadNameLength + 1`.
  std::array<char, 64> buffer{};
#ifdef QLEVER_THREAD_NAMES_ARE_SUPPORTED
  pthread_getname_np(pthread_self(), buffer.data(), buffer.size());
#endif
  return std::string{buffer.data()};
}

}  // namespace ad_utility

#undef QLEVER_THREAD_NAMES_ARE_SUPPORTED

#endif  // QLEVER_SRC_UTIL_THREADNAME_H
