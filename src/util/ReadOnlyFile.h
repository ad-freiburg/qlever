// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_READONLYFILE_H
#define QLEVER_SRC_UTIL_READONLYFILE_H

#include <absl/strings/str_cat.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>

#include "util/Exception.h"

namespace ad_utility {

// A file that is only read at explicit positions (via `pread`), possibly by
// several threads at the same time.
//
// NOTE: In contrast to `File`, this class directly holds a file descriptor and
// not a `FILE*`. Use it when thousands of files are open at the same time:
// `glibc` keeps all the open `FILE*`s in a singly linked list, and `fclose`
// searches that list from its start, so closing `n` of them can take quadratic
// time.
class ReadOnlyFile {
 private:
  std::string name_;
  int fd_ = -1;

 public:
  // Open the file, throw an exception if that fails.
  explicit ReadOnlyFile(std::string filename)
      : name_{std::move(filename)},
        fd_{::open(name_.c_str(), O_RDONLY | O_CLOEXEC)} {
    if (fd_ == -1) {
      throwError("Could not open");
    }
  }

  // Files are move-only types. A file that has been moved from is closed.
  ReadOnlyFile(ReadOnlyFile&& other) noexcept
      : name_{std::move(other.name_)}, fd_{std::exchange(other.fd_, -1)} {}
  ReadOnlyFile& operator=(ReadOnlyFile&& other) noexcept {
    std::swap(name_, other.name_);
    std::swap(fd_, other.fd_);
    return *this;
  }
  ReadOnlyFile(const ReadOnlyFile&) = delete;
  ReadOnlyFile& operator=(const ReadOnlyFile&) = delete;

  ~ReadOnlyFile() {
    if (fd_ != -1) {
      ::close(fd_);
    }
  }

  // Return the size of the file in bytes.
  uint64_t size() const {
    struct stat status {};
    if (::fstat(fd_, &status) != 0) {
      throwError("Could not determine the size of");
    }
    return static_cast<uint64_t>(status.st_size);
  }

  // Read exactly `numBytes` bytes starting at the `offset`. Throw an exception
  // if that fails, in particular if the file ends before that.
  void read(void* target, uint64_t numBytes, uint64_t offset) const {
    auto* to = static_cast<char*>(target);
    while (numBytes > 0) {
      const ssize_t numRead =
          ::pread(fd_, to, numBytes, static_cast<off_t>(offset));
      if (numRead < 0) {
        if (errno == EINTR) {
          continue;
        }
        throwError("Could not read from");
      }
      AD_CORRECTNESS_CHECK(numRead > 0, "Unexpected end of the file ", name_);
      to += numRead;
      offset += static_cast<uint64_t>(numRead);
      numBytes -= static_cast<uint64_t>(numRead);
    }
  }

 private:
  // Throw an exception for the last failed system call.
  [[noreturn]] void throwError(const char* what) const {
    const char* reason = std::strerror(errno);
    throw std::runtime_error{
        absl::StrCat(what, " the file \"", name_, "\" (", reason, ")")};
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_READONLYFILE_H
