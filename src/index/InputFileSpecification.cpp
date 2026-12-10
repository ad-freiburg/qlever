// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/InputFileSpecification.h"

#include <absl/strings/ascii.h>

#include "backports/filesystem.h"

namespace qlever {

// _____________________________________________________________________________
std::optional<Filetype> filetypeFromMediaType(ad_utility::MediaType mediaType) {
  using enum ad_utility::MediaType;
  switch (mediaType) {
    case turtle:
    case ntriples:
      return Filetype::Turtle;
    case nquads:
      return Filetype::NQuad;
    default:
      return std::nullopt;
  }
}

// _____________________________________________________________________________
std::string fileIriFromPath(std::string_view path) {
  // The characters that may appear unencoded in a path segment (`pchar` of
  // RFC 3986, without `pct-encoded`), plus the `/` that separates segments.
  // NOTE: `boost::urls::encode` would do the same, but `Boost::url` is not
  // available in the reduced feature set for C++17.
  auto isAllowed = [](char c) {
    return absl::ascii_isalnum(static_cast<unsigned char>(c)) ||
           std::string_view{"-._~!$&'()*+,;=:@/"}.find(c) !=
               std::string_view::npos;
  };
  static constexpr std::string_view hexDigits = "0123456789ABCDEF";
  // NOTE: The absolute path is stored in a named variable on purpose. With
  // Boost.Filesystem (used for C++17), `path::string()` returns a reference
  // into the `path` object, which would be destroyed before the loop body is
  // executed if the call were part of the range expression.
  const std::string absolutePath =
      ql::filesystem::absolute(std::string{path}).string();
  std::string result = "file://";
  for (char c : absolutePath) {
    if (isAllowed(c)) {
      result.push_back(c);
    } else {
      auto byte = static_cast<unsigned char>(c);
      result.push_back('%');
      result.push_back(hexDigits[byte >> 4]);
      result.push_back(hexDigits[byte & 0xF]);
    }
  }
  return result;
}

}  // namespace qlever
