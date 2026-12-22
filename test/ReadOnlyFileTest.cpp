// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <gmock/gmock.h>

#include <string>
#include <utility>

#include "util/File.h"
#include "util/GTestHelpers.h"
#include "util/ReadOnlyFile.h"

using ad_utility::ReadOnlyFile;

namespace {
// Read `numBytes` bytes at the `offset` as a string.
std::string readString(const ReadOnlyFile& file, size_t numBytes,
                       size_t offset) {
  std::string result(numBytes, '\0');
  file.read(result.data(), numBytes, offset);
  return result;
}
}  // namespace

// _____________________________________________________________________________
TEST(ReadOnlyFile, readAndMove) {
  std::string filename = gtestCurrentTestName();
  ad_utility::makeOfstream(filename) << "0123456789";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };

  ReadOnlyFile file{filename};
  EXPECT_EQ(file.size(), 10u);
  EXPECT_EQ(readString(file, 10, 0), "0123456789");
  EXPECT_EQ(readString(file, 3, 5), "567");
  EXPECT_EQ(readString(file, 0, 10), "");
  // The file ends before all the bytes are read.
  AD_EXPECT_THROW_WITH_MESSAGE(readString(file, 3, 8),
                               ::testing::HasSubstr("Unexpected end"));

  ReadOnlyFile moved{std::move(file)};
  EXPECT_EQ(readString(moved, 2, 1), "12");
  ReadOnlyFile assigned{filename};
  assigned = std::move(moved);
  EXPECT_EQ(readString(assigned, 2, 2), "23");
}

// _____________________________________________________________________________
TEST(ReadOnlyFile, errors) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      ReadOnlyFile{gtestCurrentTestName()},
      ::testing::AllOf(::testing::HasSubstr("Could not open"),
                       ::testing::HasSubstr("No such file")));
  // A directory can be opened, but not read.
  ReadOnlyFile directory{"."};
  AD_EXPECT_THROW_WITH_MESSAGE(readString(directory, 1, 0),
                               ::testing::HasSubstr("Could not read"));
}
