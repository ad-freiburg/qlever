// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_LIBQLEVER_BLOBDIFF_BLOBDIFF_H
#define QLEVER_SRC_LIBQLEVER_BLOBDIFF_BLOBDIFF_H

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "backports/span.h"
#include "libqlever/BlobCompression.h"
#include "libqlever/NamedCachedQueryBlobManager.h"
#include "libqlever/blobDiff/BlobChecksum.h"
#include "util/UninitializedAllocator.h"
#include "util/memorySize/MemorySize.h"

namespace qlever::blobDiff {

// A blob diff file turns a (compressed) blob `base` into a (compressed) blob
// `target`. It is a generic binary delta: the decompressed `target` is
// compressed with ZSTD using the decompressed `base` as a reference (the
// "prefix dictionary" of ZSTD, the same mechanism as `zstd --patch-from`), so
// every piece of the `target` that also occurs somewhere in the `base` costs
// only a few bytes.
//
// The diff is small if the `target` was written incrementally against the
// `base` (see `BlobSerializationConfig::IncrementalBase`), because then the
// `Id`s of all words and the segments of the secondary vocabulary and of the
// geo indices are stable, and the tables of the named results only differ by
// the inserted and deleted rows.
//
// The diff knows nothing about the layout of a blob, which makes it robust
// against changes of the blob format.
//
// FILE FORMAT (all integers in the native byte order, which is little endian
// on all platforms that QLever currently supports):
//   8 bytes   the magic bytes `QLVRBDIF`
//   uint16_t  the format version (currently 4; version 3 had no size of the
//             stable prefix, version 2 always stored SHA-256 checksums and had
//             no checksum type, version 1 was a layout-based diff of a
//             prototype; none of them is supported)
//   uint8_t   the `BlobChecksumType` of the two checksums below
//   uint64_t  the size of the decompressed base
//   32 bytes  the checksum of the decompressed base (see `blobChecksum` for
//             the bytes that each `BlobChecksumType` uses)
//   uint64_t  the size of the decompressed target
//   32 bytes  the checksum of the decompressed target
//   uint64_t  the size of the stable prefix of the compressed target (see
//             `blobCompression::BlobEncoding`)
//   uint64_t  the size of the payload
//   payload   a ZSTD frame of the decompressed target, compressed with the
//             decompressed base as reference
// The checksums identify the base (a diff applies to exactly one base) and
// verify the result of applying the diff. They are optional (see
// `BlobChecksumType`).
//
// NOTE: The payload itself stores a 32-bit checksum of the target (see
// `ZstdWrapper::compressWithReference`). It detects a corrupted payload or a
// wrong base with high probability, also if the diff has no checksums
// (`BlobChecksumType::none`).
//
// The size of the stable prefix of the compressed target is stored, so that
// applying the diff to the compressed base can copy the compressed stable
// prefix of the base (see `BlobCompression.h`), and yields the same compressed
// target as on the side that computed the diff (provided that both use the
// same compression level and the same version of ZSTD).

// The fields of the header of a diff file (see the file format above).
struct BlobDiffHeader {
  using Checksum = BlobChecksum;
  BlobChecksumType checksumType_ = BlobChecksumType::none;
  uint64_t baseSize_ = 0;
  Checksum baseChecksum_{};
  uint64_t targetSize_ = 0;
  Checksum targetChecksum_{};
  uint64_t targetStablePrefixSize_ = 0;
  uint64_t payloadSize_ = 0;
};

// The ZSTD compression level that is used for the payload of a diff if none
// is given. The high levels give noticeably smaller diffs (about 25 percent
// smaller than the default level 3 on the data that was measured), and the
// diff of a blob of a few hundred megabytes still takes only seconds.
constexpr int defaultBlobDiffCompressionLevel = 19;

// The options of `computeBlobDiff`.
struct BlobDiffOptions {
  // The ZSTD compression level of the payload.
  int compressionLevel_ = defaultBlobDiffCompressionLevel;
  // The kind of the checksums of the base and the target.
  BlobChecksumType checksumType_ = BlobChecksumType::none;
  // The size of the stable prefix of the compressed target. It is used when
  // the diff is applied to a compressed base (see
  // `applyBlobDiffToCompressedBase`), and should be the one of the compressed
  // target on the side that computes the diff (see
  // `blobCompression::readBlobIndex`).
  uint64_t targetStablePrefixSize_ = 0;
};

// Compute the diff file that turns the decompressed blob `base` into the
// decompressed blob `target`.
std::vector<char> computeBlobDiff(ql::span<const char> base,
                                  ql::span<const char> target,
                                  const BlobDiffOptions& options = {});

// The reasons why reading or applying a diff file fails (see
// `BlobDiffError`).
enum class BlobDiffErrorType {
  // The diff file does not start with the expected magic bytes. This also
  // covers the case that it is too short to hold a complete header.
  invalidMagicBytes,
  // The magic bytes are correct, but the format version is not the supported
  // one.
  invalidVersion,
  // The checksum type in the header is none of the `BlobChecksumType`s.
  invalidChecksumType,
  // The size of the payload that is stored in the header does not match the
  // number of bytes that follow the header (the diff file is truncated or has
  // trailing bytes).
  invalidPayloadSize,
  // The size of the target that is stored in the header is not plausible: it
  // differs from the size that is stored in the ZSTD frame of the payload, or
  // it exceeds the `maxTargetSize` that was given by the caller. This is
  // detected before the target is allocated, so a corrupted size cannot lead to
  // a huge allocation.
  invalidTargetSize,
  // The compressed base blob cannot be decompressed (see
  // `applyBlobDiffToCompressedBase`).
  baseNotDecompressible,
  // The diff does not belong to the given base (the size or the checksum of
  // the base differs from the one that is stored in the header). If the diff
  // has no checksums, then a base with the correct size is not detected as
  // wrong here, but by the checksum of the payload (`corruptedPayload`).
  wrongBase,
  // The payload cannot be decompressed, or the result does not have the
  // checksum of the target that is stored in the header.
  corruptedPayload
};

// The error that is reported by the functions below: the reason for the
// failure, and a descriptive message (which includes the details, for example
// the underlying ZSTD error).
struct BlobDiffError {
  BlobDiffErrorType type_;
  std::string message_;
};

// The result of `readBlobDiffHeader`.
using BlobDiffHeaderOrError = std::variant<BlobDiffHeader, BlobDiffError>;

// A decompressed blob. Its bytes are not zero-initialized on allocation,
// because they are overwritten anyway.
using DecompressedBlob =
    std::vector<char, ad_utility::default_init_allocator<char>>;

// The result of `applyBlobDiffToDecompressedBase`: the resulting decompressed
// blob on success, and the error otherwise.
using DecompressedBlobOrError = std::variant<DecompressedBlob, BlobDiffError>;

// The result of `applyBlobDiffToCompressedBase`: the resulting compressed blob
// on success, and the error otherwise.
using BlobOrError = std::variant<std::vector<char>, BlobDiffError>;

// Parse and validate the header of `diffFile` (see `BlobDiffErrorType` for the
// checks). A diff whose decompressed target is larger than `maxTargetSize` is
// rejected. On success, the `targetSize_` of the header can be allocated
// without exceeding that bound. Do not throw for any input.
BlobDiffHeaderOrError readBlobDiffHeader(ql::span<const char> diffFile,
                                         ad_utility::MemorySize maxTargetSize);

// Apply `diffFile` to the decompressed blob `base` and return the decompressed
// target blob. Report an error if the header of `diffFile` is invalid (see
// `readBlobDiffHeader`), if the diff does not belong to the `base` (size or
// checksum differ, see `BlobChecksumType`), or if the payload is corrupted (it
// cannot be decompressed, or the result does not have the checksum that is
// stored in the diff or in the payload). For the meaning of `maxTargetSize`
// see `readBlobDiffHeader`. Do not throw for any input, except if the target
// cannot be allocated.
DecompressedBlobOrError applyBlobDiffToDecompressedBase(
    ql::span<const char> base, ql::span<const char> diffFile,
    ad_utility::MemorySize maxTargetSize);

// Apply `diffFile` to the compressed blob `compressedBase` and return the
// target blob, compressed with the ZSTD `compressionLevel` (a standard blob
// that can be loaded by
// `Qlever::deserializeVocabAndNamedCacheFromCompressedBlob`). The
// `maxTargetSize` limits the size of the decompressed target (see
// `readBlobDiffHeader`). The compressed stable prefix of the `compressedBase`
// is copied if it is also the stable prefix of the target (see
// `BlobDiffOptions::targetStablePrefixSize_` and
// `blobCompression::compressBlob`).
//
// Report an error if the base cannot be decompressed, or in the cases of
// `applyBlobDiffToDecompressedBase`. Do not throw for any input, except if the
// decompressed base or the target cannot be allocated.
//
// NOTE: The compression level is not stored in a blob or in a diff. The result
// is thus identical byte for byte to the compressed target on the side that
// computed the diff only if both sides use the same `compressionLevel` (and
// the same version of ZSTD). A different level is not a correctness issue (the
// decompressed target is validated before it is compressed, see
// `applyBlobDiffToDecompressedBase`, and a blob can be decompressed regardless
// of its level). It only rules out sanity checks that compare the compressed
// blobs directly.
BlobOrError applyBlobDiffToCompressedBase(
    ql::span<const char> compressedBase, ql::span<const char> diffFile,
    ad_utility::MemorySize maxTargetSize,
    int compressionLevel = defaultBlobCompressionLevel);

// Return a human-readable description of `diffFile` (the sizes of base, target
// and payload). Throw if the header cannot be parsed.
std::string describeBlobDiff(ql::span<const char> diffFile);

}  // namespace qlever::blobDiff

#endif  // QLEVER_SRC_LIBQLEVER_BLOBDIFF_BLOBDIFF_H
