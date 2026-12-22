// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <cstring>
#include <string>
#include <vector>

#include "../../util/GTestHelpers.h"
#include "backports/algorithm.h"
#include "libqlever/blobDiff/BlobChecksum.h"

using namespace qlever::blobDiff;
using namespace testing;

// Test the conversion of the checksum types from and to their names.
TEST(BlobChecksum, typeNames) {
  for (BlobChecksumType type : BlobChecksumType::all()) {
    EXPECT_EQ(BlobChecksumType::fromString(type.toString()), type);
  }
  EXPECT_EQ(BlobChecksumType::none.toString(), "none");
  EXPECT_EQ(BlobChecksumType::crc32c.toString(), "crc32c");
  EXPECT_EQ(BlobChecksumType::sha256.toString(), "sha256");
  AD_EXPECT_THROW_WITH_MESSAGE(
      BlobChecksumType::fromString("md5"),
      HasSubstr("\"md5\" is not a valid blob diff checksum type"));
}

// Test the checksums of an empty and a small input against known values.
TEST(BlobChecksum, knownValues) {
  // The checksums of an empty input: only the first 4 bytes of a CRC32C are
  // used, and nothing of `none`.
  std::vector<char> empty;
  BlobChecksum zeros{};
  EXPECT_EQ(blobChecksum(empty, BlobChecksumType::none), zeros);
  EXPECT_EQ(blobChecksum(empty, BlobChecksumType::crc32c), zeros);

  std::string abc = "abc";
  ql::span<const char> abcSpan{abc.data(), abc.size()};
  EXPECT_EQ(blobChecksum(abcSpan, BlobChecksumType::none), zeros);
  // The CRC32C of `abc` is `0x364B3FB7`.
  auto crc = blobChecksum(abcSpan, BlobChecksumType::crc32c);
  uint32_t value;
  std::memcpy(&value, crc.data(), sizeof(value));
  EXPECT_EQ(value, 0x364B3FB7u);
  EXPECT_TRUE(ql::ranges::all_of(crc.begin() + 4, crc.end(),
                                 [](char c) { return c == 0; }));
  // The SHA-256 of `abc` starts with `ba7816bf`.
  auto sha = blobChecksum(abcSpan, BlobChecksumType::sha256);
  EXPECT_EQ(static_cast<uint8_t>(sha[0]), 0xBAu);
  EXPECT_EQ(static_cast<uint8_t>(sha[1]), 0x78u);
  EXPECT_EQ(static_cast<uint8_t>(sha[2]), 0x16u);
  EXPECT_EQ(static_cast<uint8_t>(sha[3]), 0xBFu);
}
