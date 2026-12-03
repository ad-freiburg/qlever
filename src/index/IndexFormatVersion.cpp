// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/IndexFormatVersion.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

namespace qlever {

// _____________________________________________________________________________
std::string indexFormatFlagsToString(uint64_t prNumber) {
  uint64_t unknownFlags = prNumber >> 32;
  std::vector<std::string> flags;
  for (const auto& [flag, name] : allIndexFormatFlags) {
    flags.push_back(absl::StrCat(name, " = ", (prNumber & flag) != 0 ? 1 : 0));
    unknownFlags &= ~(flag >> 32);
  }
  if (unknownFlags != 0) {
    flags.push_back(
        absl::StrCat("unknown flags = 0x", absl::Hex(unknownFlags)));
  }
  return absl::StrJoin(flags, ", ");
}

// _____________________________________________________________________________
std::optional<std::string> checkIndexFormatFlags(
    const IndexFormatVersion& version) {
  uint64_t indexFlags = version.prNumber_ >> 32;
  uint64_t binaryFlags = indexFormatFlags >> 32;
  if (indexFlags == binaryFlags) {
    return std::nullopt;
  }
  return absl::StrCat(
      "The index was built with ", indexFormatFlagsToString(version.prNumber_),
      ", but this version of QLever with ",
      indexFormatFlagsToString(indexFormatFlags),
      ". Rebuild the index or use a matching version of QLever.");
}

}  // namespace qlever
