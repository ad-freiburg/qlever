// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "libqlever/blobDiff/BlobChecksum.h"

#include <absl/crc/crc32c.h>

#include <cstring>

#include "backports/algorithm.h"
#include "util/CryptographicHashUtils.h"
#include "util/Exception.h"
#include "util/TransparentFunctors.h"

namespace qlever::blobDiff {

// _____________________________________________________________________________
BlobChecksum blobChecksum(ql::span<const char> bytes, BlobChecksumType type) {
  BlobChecksum result{};
  std::string_view view{bytes.data(), bytes.size()};
  using Enum = BlobChecksumType::Enum;
  switch (type.value()) {
    case Enum::none:
      break;
    case Enum::crc32c: {
      auto crc = static_cast<uint32_t>(absl::ComputeCrc32c(view));
      std::memcpy(result.data(), &crc, sizeof(crc));
      break;
    }
    case Enum::sha256: {
      auto digest = ad_utility::HashSha256{}(view);
      AD_CORRECTNESS_CHECK(digest.size() == result.size());
      ql::ranges::transform(digest, result.begin(),
                            ad_utility::staticCast<char>);
      break;
    }
  }
  return result;
}

}  // namespace qlever::blobDiff
