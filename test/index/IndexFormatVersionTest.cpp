// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <type_traits>

#include "engine/idTable/splitLayout/SplitLayoutId.h"
#include "global/Id.h"
#include "index/IndexFormatVersion.h"

namespace {
constexpr uint64_t unknownFlag = uint64_t{1} << 33;
}  // namespace

// Test that the flags of this binary match the `Id` that it writes into the
// index, and that every loadable version has them.
TEST(IndexFormatVersion, indexFormatFlags) {
  constexpr bool hasSplitLayout =
      std::is_same_v<Id, columnBasedIdTable::splitLayout::SplitLayoutId>;
  EXPECT_EQ(qlever::indexFormatFlags,
            hasSplitLayout ? qlever::splitLayoutIndexFormatFlag : 0);
  EXPECT_EQ(qlever::indexFormatVersion.prNumber_ >> 32,
            qlever::indexFormatFlags >> 32);
  EXPECT_EQ(qlever::indexFormatVersionWithLatMajorGeoPoints.prNumber_ >> 32,
            qlever::indexFormatFlags >> 32);
}

// Test that `indexFormatFlagsToString` names every known flag with its value
// and gives the unknown flags as one hexadecimal number.
TEST(IndexFormatVersion, indexFormatFlagsToString) {
  using qlever::indexFormatFlagsToString;
  using qlever::splitLayoutIndexFormatFlag;

  // The pull request number in the lower 32 bits is not part of the string.
  EXPECT_EQ(indexFormatFlagsToString(3470), "USE_SPLIT_LAYOUT = 0");
  EXPECT_EQ(indexFormatFlagsToString(3470 | splitLayoutIndexFormatFlag),
            "USE_SPLIT_LAYOUT = 1");

  // Flags that this binary doesn't know (from a newer binary).
  EXPECT_EQ(indexFormatFlagsToString(3470 | unknownFlag),
            "USE_SPLIT_LAYOUT = 0, unknown flags = 0x2");
  EXPECT_EQ(indexFormatFlagsToString(splitLayoutIndexFormatFlag | unknownFlag |
                                     uint64_t{1} << 63),
            "USE_SPLIT_LAYOUT = 1, unknown flags = 0x80000002");
}

// Test that `checkIndexFormatFlags` returns an error message exactly for the
// versions with other flags than the ones of this binary.
TEST(IndexFormatVersion, checkIndexFormatFlags) {
  using qlever::checkIndexFormatFlags;

  // The version of this binary.
  auto version = qlever::indexFormatVersion;
  EXPECT_EQ(checkIndexFormatFlags(version), std::nullopt);

  // Only the flags are checked, not the pull request number or the date.
  version.prNumber_ = 42 | qlever::indexFormatFlags;
  version.date_ = DateYearOrDuration{Date{1900, 1, 1}};
  EXPECT_EQ(checkIndexFormatFlags(version), std::nullopt);

  // The other layout of `Id`.
  bool binaryHasSplitLayout =
      qlever::indexFormatFlags == qlever::splitLayoutIndexFormatFlag;
  version.prNumber_ ^= qlever::splitLayoutIndexFormatFlag;
  EXPECT_EQ(
      checkIndexFormatFlags(version),
      absl::StrCat("The index was built with USE_SPLIT_LAYOUT = ",
                   binaryHasSplitLayout ? 0 : 1,
                   ", but this version of QLever with USE_SPLIT_LAYOUT = ",
                   binaryHasSplitLayout ? 1 : 0,
                   ". Rebuild the index or use a matching version of "
                   "QLever."));

  // A flag that this binary doesn't know (from a newer binary).
  version.prNumber_ = qlever::indexFormatVersion.prNumber_ | unknownFlag;
  EXPECT_EQ(checkIndexFormatFlags(version),
            absl::StrCat("The index was built with USE_SPLIT_LAYOUT = ",
                         binaryHasSplitLayout ? 1 : 0,
                         ", unknown flags = 0x2, but this version of QLever "
                         "with USE_SPLIT_LAYOUT = ",
                         binaryHasSplitLayout ? 1 : 0,
                         ". Rebuild the index or use a matching version of "
                         "QLever."));
}

// Test that `prNumberWithoutFlags` returns the lower 32 bits of `prNumber_`.
TEST(IndexFormatVersion, prNumberWithoutFlags) {
  qlever::IndexFormatVersion version{3470 | qlever::splitLayoutIndexFormatFlag |
                                     unknownFlag};
  EXPECT_EQ(version.prNumberWithoutFlags(), 3470);
  EXPECT_EQ(qlever::indexFormatVersion.prNumberWithoutFlags(),
            qlever::indexFormatVersion.prNumber_ ^ qlever::indexFormatFlags);
}
