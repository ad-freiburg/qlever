// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_LIBQLEVER_BLOBCOMPRESSION_H
#define QLEVER_SRC_LIBQLEVER_BLOBCOMPRESSION_H

#include <cstdint>
#include <string>
#include <vector>

#include "backports/span.h"

// The compression of the blobs of `NamedCachedQueryBlobManager` as SECTIONED
// ZSTD FRAMES (see the `sectioned-zstd` library,
// https://github.com/joka921/sectioned-zstd).
//
// A sectioned blob is still a single ordinary ZSTD frame that holds the
// complete (decompressed) blob, followed by a skippable frame with an index,
// which every ZSTD decompressor ignores. Every sectioned blob can therefore be
// read by `NamedCachedQueryBlobManager::tryToDecompressBlob`, also by the
// versions of QLever that precede this file, and with every version of ZSTD.
//
// The content of the blob is divided into SECTIONS, whose compressed form can
// be copied verbatim to another blob. The index stores the size and the
// SHA-256 hash of each section. A blob diff between two sectioned blobs (see
// `blobDiff/BlobDiff.h`) therefore only consists of copies of the unchanged
// sections and patches of the changed ones, and applying it neither
// decompresses nor compresses the unchanged sections.
//
// The sections follow the natural PARTS of a blob (see
// `NamedCachedQueryBlobManager::serialize`): the header, the vocabulary
// (which never changes between the blobs of the same index), the secondary
// vocabulary, and the named results. A part is either kept as a single section
// (for the header and the vocabulary, which only change as a whole, if at all),
// or split into automatic (content-defined) sections of a given average size
// (for the secondary vocabulary and the named results, of which typically only
// small pieces change), see `BlobPart`.
//
// The compressed blocks of each section (or of a few neighboring sections that
// were compressed together, see `maxMergedUnitSize`) are ENTRY INDEPENDENT:
// they decode to the same content no matter what precedes them in the frame
// (see `EntryIndependence.h` of `sectioned-zstd`). This is what allows small
// sections, so that a change only costs the decompression and compression of
// a few KiB.
namespace qlever::blobCompression {

// The default average size of the automatic sections (see
// `SectionedBlobOptions`). Measured on a real blob over several weeks, 8 KiB
// sections (with the merging below) were the fastest to apply, for a blob that
// is about 1.4 percent larger than with 16 KiB sections. Smaller sections are
// not faster to apply, and cost much more compression (see the measurements
// in the `README.md` of `sectioned-zstd`).
constexpr uint64_t defaultAverageSectionSize = 8 * 1024;

// When a blob is compressed with a reusable base (see `SectionedBlobOptions`),
// neighboring NEW sections (whose content the base does not have) are
// compressed together, in units of at most this size, which saves the
// overhead of compressing many small units one by one. Larger units do not pay
// off: every later change in such a unit compresses the whole unit again.
constexpr uint64_t maxMergedUnitSize = 16 * 1024;

// The smallest valid average size of the automatic sections (the minimum of
// `sectioned-zstd`, which is checked by a `static_assert` in
// `BlobCompression.cpp`).
constexpr uint64_t minAverageSectionSize = 4096;

// A natural part of a decompressed blob (see above).
struct BlobPart {
  // The size of the part in bytes.
  uint64_t size_ = 0;
  // If true, the part is split into automatic sections. If false, it is a
  // single section.
  bool splitAutomatically_ = true;
};

// The options for writing a sectioned blob.
struct SectionedBlobOptions {
  // The average size of the automatic sections. It must be at least
  // `minAverageSectionSize`.
  uint64_t averageSectionSize_ = defaultAverageSectionSize;
  // The compressed blob that the new blob is (most likely) an update of. If it
  // is a sectioned blob, then the compressed form of each of its sections that
  // also occurs in the new blob is copied instead of compressing the section
  // again (which gives the same result, only faster). Otherwise (also if it is
  // empty), it is ignored. It only has to stay valid during the compression.
  ql::span<const char> reusableBase_;
};

// Compress `uncompressedBlob` as a sectioned ZSTD frame with the ZSTD
// `compressionLevel` (see above). The sizes of the `parts` must add up to the
// size of `uncompressedBlob`. Throw if the `parts` or the `options` are
// invalid, or if ZSTD fails. The result is deterministic for the same version
// of ZSTD and the same `reusableBase_`. The base only changes how the sections
// are grouped into units (see `maxMergedUnitSize`), never the content.
std::vector<char> compressSectionedBlob(ql::span<const char> uncompressedBlob,
                                        int compressionLevel,
                                        ql::span<const BlobPart> parts,
                                        const SectionedBlobOptions& options);

// Return true iff `compressedBlob` is a valid sectioned ZSTD frame. This only
// parses the index and the block headers, nothing is decompressed.
bool isSectionedBlob(ql::span<const char> compressedBlob);

// A short description of a sectioned blob: the number of sections and units,
// and the compression level. Throw if `compressedBlob` is not a valid
// sectioned blob.
std::string describeSectionedBlob(ql::span<const char> compressedBlob);

}  // namespace qlever::blobCompression

#endif  // QLEVER_SRC_LIBQLEVER_BLOBCOMPRESSION_H
