// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <sectioned_zstd/SectionedFrame.h>

#include <array>
#include <string>
#include <vector>

#include "../util/GTestHelpers.h"
#include "./QleverTestHelpers.h"
#include "libqlever/BlobCompression.h"
#include "libqlever/NamedCachedQueryBlobManager.h"
#include "util/compressionUsingZstd/ZstdWrapper.h"

using namespace qlever;
using namespace qlever::blobCompression;
using ad_utility::testing::decompressOrFail;
using Manager = NamedCachedQueryBlobManager;

namespace {

// Data that resembles a blob: a short header, a "vocabulary" of text, and a
// "payload" of binary rows with runs of zero bytes (which give many positions
// where an automatic section can end). The vocabulary ends with some zero
// bytes, like the serialized vocabulary of QLever, which ends with binary
// metadata. Without them, it could not end in the start state (the text has
// no repetitions with the periods 8, 4, and 1, see `IndependentUnit.h` in
// `sectioned-zstd`), and would be merged with the payload into one unit.
struct BlobLikeData {
  std::string header_ = "QLVRBLOB\x02";
  std::string vocabulary_;
  std::string payload_;

  explicit BlobLikeData(size_t numRows, size_t firstRow = 0) {
    for (size_t i = 0; i < 20'000; ++i) {
      absl::StrAppend(&vocabulary_, "<http://example.org/entity", i, ">");
    }
    vocabulary_.append(24, '\0');
    for (size_t i = firstRow; i < firstRow + numRows; ++i) {
      uint64_t row[2] = {i * 7919 % 100'003, i};
      payload_.append(reinterpret_cast<const char*>(row), sizeof(row));
    }
  }

  std::string all() const { return header_ + vocabulary_ + payload_; }

  std::array<BlobPart, 3> parts() const {
    return {{{header_.size(), false},
             {vocabulary_.size(), false},
             {payload_.size(), true}}};
  }
};

// Read the sectioned frame `compressed` (fail the test if it is not one).
sectioned_zstd::SectionedFrame readFrame(const std::vector<char>& compressed) {
  auto frame = sectioned_zstd::SectionedFrame::read(
      sectioned_zstd::ConstBytes{compressed.data(), compressed.size()});
  EXPECT_TRUE(frame.hasValue());
  return std::move(frame).value();
}

}  // namespace

// A sectioned blob is an ordinary ZSTD frame that decompresses to the original
// data, and its unsplit parts are single sections, while the others are split.
TEST(BlobCompression, compressSectionedBlob) {
  BlobLikeData data{200'000};
  auto content = data.all();
  auto parts = data.parts();
  auto compressed = compressSectionedBlob(content, 1, parts, {});
  EXPECT_THAT(decompressOrFail(compressed),
              ::testing::ElementsAreArray(content));
  EXPECT_EQ(
      ZstdWrapper::getUncompressedSize(compressed.data(), compressed.size()),
      content.size());
  EXPECT_TRUE(isSectionedBlob(compressed));

  auto frame = readFrame(compressed);
  ASSERT_GT(frame.numSections(), 10u);
  EXPECT_EQ(frame.section(0).size_, data.header_.size());
  EXPECT_EQ(frame.section(1).size_, data.vocabulary_.size());
  EXPECT_EQ(frame.index().compressionLevel_, 1);
  // The vocabulary is a unit of its own, so it can be copied by a diff.
  auto vocabularyUnit = frame.unitOfSection(1).value();
  EXPECT_EQ(frame.firstSectionOfUnit(vocabularyUnit), 1u);
  EXPECT_EQ(frame.firstSectionOfUnit(vocabularyUnit + 1), 2u);
  EXPECT_THAT(describeSectionedBlob(compressed),
              ::testing::StartsWith(absl::StrCat(
                  "sectioned blob with ", frame.numSections(), " sections")));

  // The sizes of the automatic sections follow the given average size.
  auto coarse = compressSectionedBlob(content, 1, parts, {1 << 20, {}});
  EXPECT_LT(readFrame(coarse).numSections(), frame.numSections());

  // An ordinary blob is not a sectioned blob.
  auto ordinary = Manager::compressBlob(content);
  EXPECT_FALSE(isSectionedBlob(ordinary));
  EXPECT_FALSE(isSectionedBlob(std::vector<char>{}));
  AD_EXPECT_THROW_WITH_MESSAGE(describeSectionedBlob(ordinary),
                               ::testing::HasSubstr("Not a valid sectioned"));
}

// Reusing the sections of a base gives a blob with the same content as
// compressing everything again (only the changed sections are grouped into
// fewer units), and an ordinary or garbage base is ignored.
TEST(BlobCompression, reusableBase) {
  BlobLikeData data{200'000};
  BlobLikeData updated{200'000, 1000};
  auto base = compressSectionedBlob(data.all(), 1, data.parts(), {});
  auto fresh = compressSectionedBlob(updated.all(), 1, updated.parts(), {});
  auto reused = compressSectionedBlob(updated.all(), 1, updated.parts(),
                                      {defaultAverageSectionSize, base});
  EXPECT_TRUE(isSectionedBlob(reused));
  EXPECT_THAT(decompressOrFail(reused),
              ::testing::ElementsAreArray(updated.all()));

  auto ordinary = Manager::compressBlob(data.all());
  EXPECT_EQ(compressSectionedBlob(updated.all(), 1, updated.parts(),
                                  {defaultAverageSectionSize, ordinary}),
            fresh);
  std::string garbage = "not a blob";
  EXPECT_EQ(compressSectionedBlob(updated.all(), 1, updated.parts(),
                                  {defaultAverageSectionSize, garbage}),
            fresh);
}

// Invalid parts or options are reported as an exception.
TEST(BlobCompression, invalidArguments) {
  BlobLikeData data{1000};
  auto content = data.all();
  std::array<BlobPart, 1> tooShort{{{content.size() - 1, true}}};
  AD_EXPECT_THROW_WITH_MESSAGE(
      compressSectionedBlob(content, 1, tooShort, {}),
      ::testing::HasSubstr("Could not compress a sectioned blob"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      compressSectionedBlob(content, 1, data.parts(),
                            {minAverageSectionSize - 1, {}}),
      ::testing::HasSubstr("average section size"));
  // The minimum itself is fine.
  EXPECT_TRUE(isSectionedBlob(compressSectionedBlob(
      content, 1, data.parts(), {minAverageSectionSize, {}})));
}
