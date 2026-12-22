// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/InputFileSpecification.h"

#include <absl/strings/str_cat.h>

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include <boost/url/encode.hpp>
#include <boost/url/rfc/pchars.hpp>
#endif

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
    case trig:
      return Filetype::TriG;
    default:
      return std::nullopt;
  }
}

// _____________________________________________________________________________
std::string fileIriFromPath(std::string_view path) {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  (void)path;
  throw std::runtime_error{
      "Using the location of an input file as its base IRI is not supported "
      "in the reduced feature set for C++17"};
#else
  // Remove `.` and `..` segments, so that `-f ./x.ttl` gets the same base IRI
  // as `-f x.ttl`, and `<>` and `<x.ttl>` resolve to the same IRI.
  auto normalizedPath =
      ql::filesystem::absolute(std::string{path}).lexically_normal();
  // The characters that may appear unencoded in a path segment, plus the `/`
  // that separates segments.
  return absl::StrCat(
      "file://",
      boost::urls::encode(normalizedPath.string(), boost::urls::pchars + '/'));
#endif
}

}  // namespace qlever
