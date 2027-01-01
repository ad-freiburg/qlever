// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <atomic>
#include <fstream>
#include <random>
#include <string>
#include <vector>

#include "util/ConcurrentFileWriter.h"
#include "util/File.h"
#include "util/GTestHelpers.h"
#include "util/jthread.h"

namespace {
using ad_utility::ConcurrentFileWriter;

// Return `numBytes` pseudo-random bytes.
std::string randomBytes(size_t numBytes) {
  std::mt19937_64 generator{42};
  std::string bytes(numBytes, '\0');
  for (char& byte : bytes) {
    byte = static_cast<char>(generator());
  }
  return bytes;
}

// Return the contents of the file.
std::string contentsOf(const std::string& filename) {
  std::ifstream file{filename, std::ios::binary};
  return {std::istreambuf_iterator<char>{file},
          std::istreambuf_iterator<char>{}};
}

// Create the file `filename` with the first `initialSize` bytes of `contents`,
// then write the rest with a `ConcurrentFileWriter`, in ranges of random
// lengths up to `maxRangeSize` that are distributed over eight threads in
// random order. Check that the file then has exactly the `contents`.
void testWriter(const std::string& filename, const std::string& contents,
                size_t initialSize, size_t maxRangeSize, bool tryDirectIo) {
  {
    ad_utility::File file{filename, "w"};
    file.write(contents.data(), initialSize);
  }

  // The ranges as pairs of offset and size, in random order.
  std::mt19937_64 generator{17};
  std::vector<std::pair<size_t, size_t>> ranges;
  for (size_t offset = initialSize; offset < contents.size();) {
    size_t size = std::min(contents.size() - offset,
                           size_t{1} + generator() % maxRangeSize);
    ranges.emplace_back(offset, size);
    offset += size;
  }
  std::shuffle(ranges.begin(), ranges.end(), generator);

  // Write them.
  {
    ConcurrentFileWriter writer{filename, initialSize, tryDirectIo};
    EXPECT_TRUE(tryDirectIo || !writer.usesDirectIo());
    writer.reserve(contents.size());
    std::atomic<size_t> next = 0;
    std::vector<ad_utility::JThread> threads;
    for (size_t t = 0; t < 8; ++t) {
      threads.emplace_back([&]() {
        for (size_t i = next++; i < ranges.size(); i = next++) {
          writer.write(contents.data() + ranges[i].first, ranges[i].second,
                       ranges[i].first);
        }
      });
    }
    threads.clear();
    writer.close(contents.size());
  }
  EXPECT_TRUE(contentsOf(filename) == contents);
  ad_utility::deleteFile(filename);
}
}  // namespace

// Test that ranges of very different sizes, which are written by several
// threads in random order, give the right file, with and without direct I/O
// (where the file system of the test directory supports it).
TEST(ConcurrentFileWriter, ConcurrentWrites) {
  const std::string filename = "ConcurrentFileWriter.ConcurrentWrites.tmp";
  // A size that is not a multiple of the page size, with ranges that are
  // mostly smaller than a page, and with ranges that are mostly larger, some
  // of them larger than what is written at once.
  const std::string contents = randomBytes(20'000'003);
  for (bool tryDirectIo : {true, false}) {
    testWriter(filename, contents, 0, 1000, tryDirectIo);
    testWriter(filename, contents, 0, 6'000'000, tryDirectIo);
  }
}

// Test that the bytes that are already in the file are kept, when they end at
// a page boundary, inside a page, and when there are none but the file is
// smaller than a page.
TEST(ConcurrentFileWriter, InitialSize) {
  const std::string filename = "ConcurrentFileWriter.InitialSize.tmp";
  const std::string contents = randomBytes(300'001);
  for (bool tryDirectIo : {true, false}) {
    testWriter(filename, contents, 2 * ConcurrentFileWriter::pageSize_, 50'000,
               tryDirectIo);
    testWriter(filename, contents, 5000, 50'000, tryDirectIo);
    testWriter(filename, contents, 8, 100, tryDirectIo);
    testWriter(filename, contents.substr(0, 100), 0, 10, tryDirectIo);
  }
}

// Test that a file that does not exist is an error.
TEST(ConcurrentFileWriter, MissingFile) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      ConcurrentFileWriter{"ConcurrentFileWriter.MissingFile.tmp"},
      ::testing::HasSubstr("ConcurrentFileWriter.MissingFile.tmp"));
}
