// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_LIBQLEVER_BLOBDIFF_BLOBCHECKSUM_H
#define QLEVER_SRC_LIBQLEVER_BLOBDIFF_BLOBCHECKSUM_H

#include <array>
#include <cstdint>
#include <string_view>
#include <utility>

#include "backports/span.h"
#include "util/EnumWithStrings.h"

namespace qlever::blobDiff {

namespace detail {
// The values of the `BlobChecksumType`s.
//
// NOTE: Never change the value of an existing type and keep the values
// consecutive from 0. The values are stored in the diff files (see the file
// format in `BlobDiff.h`), and `readBlobDiffHeader` validates the stored value
// against the number of types.
enum class BlobChecksumTypeEnum : uint8_t {
  // No checksums. A wrong base is then only detected by its size, or by the
  // checksum of the payload (with a `corruptedPayload` error).
  none = 0,
  // The CRC32C checksum (hardware accelerated on most platforms).
  crc32c = 1,
  // The SHA-256 checksum.
  sha256 = 2
};
QLEVER_ENUM_SIZE(BlobChecksumTypeEnum, 3);
}  // namespace detail

// The kind of the checksums of the base and the target of a blob diff (see
// `BlobDiff.h`). Computing a SHA-256 checksum takes a significant part of the
// time to apply a diff, so it is optional. The `EnumWithStrings` base class
// provides the conversion from and to the names `none`, `crc32c`, and
// `sha256`.
class BlobChecksumType
    : public ad_utility::EnumWithStrings<BlobChecksumType,
                                         detail::BlobChecksumTypeEnum> {
 public:
  using Enum = detail::BlobChecksumTypeEnum;

  static constexpr std::array<std::pair<Enum, std::string_view>,
                              qlever::enumSize<Enum>>
      descriptions_{{{Enum::none, "none"},
                     {Enum::crc32c, "crc32c"},
                     {Enum::sha256, "sha256"}}};
  static const BlobChecksumType none;
  static const BlobChecksumType crc32c;
  static const BlobChecksumType sha256;

  static constexpr std::string_view typeName() {
    return "blob diff checksum type";
  }

  using EnumWithStrings::EnumWithStrings;
};

const inline BlobChecksumType BlobChecksumType::none{Enum::none};
const inline BlobChecksumType BlobChecksumType::crc32c{Enum::crc32c};
const inline BlobChecksumType BlobChecksumType::sha256{Enum::sha256};

// The checksum of a blob, large enough for each `BlobChecksumType`.
using BlobChecksum = std::array<char, 32>;

// Compute the checksum of the given `type` of `bytes`. The checksum fills
// only the first bytes of the `BlobChecksum` (4 bytes in the native byte order
// for `crc32c`, none for `none`), the remaining bytes are zero.
BlobChecksum blobChecksum(ql::span<const char> bytes, BlobChecksumType type);

}  // namespace qlever::blobDiff

#endif  // QLEVER_SRC_LIBQLEVER_BLOBDIFF_BLOBCHECKSUM_H
