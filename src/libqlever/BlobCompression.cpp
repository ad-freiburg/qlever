// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "libqlever/BlobCompression.h"

#include <absl/strings/str_cat.h>
#include <sectioned_zstd/SectionedFrame.h>

#include <optional>

#include "backports/algorithm.h"
#include "util/Exception.h"

namespace qlever::blobCompression {

static_assert(minAverageSectionSize == sectioned_zstd::minAverageSectionSize);

// _____________________________________________________________________________
std::vector<char> compressSectionedBlob(ql::span<const char> uncompressedBlob,
                                        int compressionLevel,
                                        ql::span<const BlobPart> parts,
                                        const SectionedBlobOptions& options) {
  namespace sz = sectioned_zstd;
  std::vector<sz::FixedSection> fixedSections;
  fixedSections.reserve(parts.size());
  ql::ranges::transform(
      parts, std::back_inserter(fixedSections), [](const BlobPart& part) {
        return sz::FixedSection{part.size_, part.splitAutomatically_};
      });
  // A base that is not a sectioned blob (for example an ordinary blob that
  // was written before sectioned blobs were enabled) is simply not reused.
  std::optional<sz::SectionedFrame> base;
  if (!options.reusableBase_.empty()) {
    auto read = sz::SectionedFrame::read(sz::ConstBytes{
        options.reusableBase_.data(), options.reusableBase_.size()});
    if (read.hasValue()) {
      base = std::move(read).value();
    }
  }
  sz::ChunkingOptions chunkingOptions;
  chunkingOptions.averageSectionSize_ = options.averageSectionSize_;
  chunkingOptions.entryIndependentUnits_ = true;
  chunkingOptions.maxMergedUnitSize_ = maxMergedUnitSize;
  auto result = sz::compressWithAutomaticSections(
      sz::ConstBytes{uncompressedBlob.data(), uncompressedBlob.size()},
      chunkingOptions, compressionLevel,
      base.has_value() ? &base.value() : nullptr,
      sz::Span<const sz::FixedSection>{fixedSections});
  if (!result.hasValue()) {
    AD_THROW(absl::StrCat("Could not compress a sectioned blob: ",
                          result.error().message_));
  }
  return std::move(result).value();
}

// _____________________________________________________________________________
bool isSectionedBlob(ql::span<const char> compressedBlob) {
  return sectioned_zstd::SectionedFrame::read(
             sectioned_zstd::ConstBytes{compressedBlob.data(),
                                        compressedBlob.size()})
      .hasValue();
}

// _____________________________________________________________________________
std::string describeSectionedBlob(ql::span<const char> compressedBlob) {
  auto frame = sectioned_zstd::SectionedFrame::read(
      sectioned_zstd::ConstBytes{compressedBlob.data(), compressedBlob.size()});
  if (!frame.hasValue()) {
    AD_THROW(
        absl::StrCat("Not a valid sectioned blob: ", frame.error().message_));
  }
  return absl::StrCat("sectioned blob with ", frame->numSections(),
                      " sections in ", frame->numUnits(),
                      " units, compression level ",
                      frame->index().compressionLevel_);
}

}  // namespace qlever::blobCompression
