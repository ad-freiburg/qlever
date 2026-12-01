//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "util/ParsedIri.h"

#include <absl/strings/str_cat.h>

#include <ctre-unicode.hpp>

#include "backports/StartsWithAndEndsWith.h"
#include "util/Exception.h"

namespace qlever::util {

namespace {
// The regular expression from RFC 3986, Appendix B, without the leading `^`
// (`ctre::match` always matches the whole input). Every string matches it, also
// one that contains newlines.
//
// NOTE: All repeats are possessive (`*+`, `++`) instead of greedy. CTRE stores
// the backtracking state of a greedy repeat on the system stack, one frame per
// repetition, which overflows the stack for long IRIs. This doesn't change the
// result, because the regex never has to backtrack into a repeat: Each
// character class stops exactly at the delimiters of the subsequent components.
constexpr ctll::fixed_string iriReferenceRegex =
    R"((([^:/?#]++):)?(//([^/?#]*+))?([^?#]*+)(\?([^#]*+))?(#(.*+))?)";
}  // namespace

namespace detail {
// _____________________________________________________________________________
IriReferenceComponents splitIriReference(std::string_view iriReference) {
  auto match = ctre::match<iriReferenceRegex>(iriReference);
  AD_CORRECTNESS_CHECK(match);
  // Return the content of the capture `group`, or `std::nullopt` if the group
  // did not participate in the match (an undefined component).
  auto get = [](const auto& group) -> std::optional<std::string_view> {
    if (!group) {
      return std::nullopt;
    }
    return group.to_view();
  };
  // The numbering of the groups is the one from RFC 3986, Appendix B.
  return {get(match.get<2>()), get(match.get<4>()), match.get<5>().to_view(),
          get(match.get<7>()), get(match.get<9>())};
}

// _____________________________________________________________________________
std::string removeDotSegments(std::string_view path) {
  // Remove the last segment and its preceding "/" (if any) from `output`.
  auto removeLastSegment = [](std::string& output) {
    auto lastSlash = output.rfind('/');
    output.resize(lastSlash == std::string::npos ? 0 : lastSlash);
  };
  // 1. The input buffer is initialized with the now-appended path components
  //    and the output buffer is initialized to the empty string.
  std::string_view input = path;
  std::string output;
  output.reserve(path.size());
  // 2. While the input buffer is not empty, loop as follows:
  while (!input.empty()) {
    if (ql::starts_with(input, "../")) {
      // A. If the input buffer begins with a prefix of "../" or "./", then
      //    remove that prefix from the input buffer; otherwise,
      input.remove_prefix(3);
    } else if (ql::starts_with(input, "./")) {
      input.remove_prefix(2);
    } else if (ql::starts_with(input, "/./")) {
      // B. if the input buffer begins with a prefix of "/./" or "/.", where
      //    "." is a complete path segment, then replace that prefix with "/" in
      //    the input buffer; otherwise,
      input.remove_prefix(2);
    } else if (input == "/.") {
      input = input.substr(0, 1);
    } else if (ql::starts_with(input, "/../")) {
      // C. if the input buffer begins with a prefix of "/../" or "/..", where
      //    ".." is a complete path segment, then replace that prefix with "/"
      //    in the input buffer and remove the last segment and its preceding
      //    "/" (if any) from the output buffer; otherwise,
      input.remove_prefix(3);
      removeLastSegment(output);
    } else if (input == "/..") {
      input = input.substr(0, 1);
      removeLastSegment(output);
    } else if (input == "." || input == "..") {
      // D. if the input buffer consists only of "." or "..", then remove that
      //    from the input buffer; otherwise,
      input = {};
    } else {
      // E. move the first path segment in the input buffer to the end of the
      //    output buffer, including the initial "/" character (if any) and any
      //    subsequent characters up to, but not including, the next "/"
      //    character or the end of the input buffer.
      auto segmentEnd = std::min(input.find('/', 1), input.size());
      output.append(input.substr(0, segmentEnd));
      input.remove_prefix(segmentEnd);
    }
  }
  // 3. Finally, the output buffer is returned as the result of
  //    remove_dot_segments.
  return output;
}

// _____________________________________________________________________________
std::string mergePaths(const IriReferenceComponents& base,
                       std::string_view referencePath) {
  // If the base URI has a defined authority component and an empty path, then
  // return a string consisting of "/" concatenated with the reference's path;
  // otherwise,
  if (base.authority_.has_value() && base.path_.empty()) {
    return absl::StrCat("/", referencePath);
  }
  // return a string consisting of the reference's path component appended to
  // all but the last segment of the base URI's path (i.e., excluding any
  // characters after the right-most "/" in the base URI path, or excluding the
  // entire base URI path if it does not contain any "/" characters).
  auto lastSlash = base.path_.rfind('/');
  if (lastSlash == std::string_view::npos) {
    return std::string{referencePath};
  }
  return absl::StrCat(base.path_.substr(0, lastSlash + 1), referencePath);
}

// _____________________________________________________________________________
std::string recompose(const IriReferenceComponents& components) {
  std::string result;
  if (components.scheme_.has_value()) {
    absl::StrAppend(&result, components.scheme_.value(), ":");
  }
  if (components.authority_.has_value()) {
    absl::StrAppend(&result, "//", components.authority_.value());
  }
  absl::StrAppend(&result, components.path_);
  if (components.query_.has_value()) {
    absl::StrAppend(&result, "?", components.query_.value());
  }
  if (components.fragment_.has_value()) {
    absl::StrAppend(&result, "#", components.fragment_.value());
  }
  return result;
}
}  // namespace detail

// _____________________________________________________________________________
ParsedIri::ParsedIri(std::string_view iriReference)
    : iri_{std::string{iriReference}} {}

// _____________________________________________________________________________
bool ParsedIri::hasScheme() const {
  return detail::splitIriReference(iri_).scheme_.has_value();
}

// _____________________________________________________________________________
ParsedIri ParsedIri::resolveIri(std::string_view iriReference) const {
  auto base = detail::splitIriReference(iri_);
  AD_CONTRACT_CHECK(base.scheme_.has_value(), "The base IRI \"", iri_,
                    "\" has no scheme, so it cannot be used to resolve "
                    "relative IRI references. Is the base IRI absolute?");
  auto reference = detail::splitIriReference(iriReference);

  // The transformation from RFC 3986, section 5.2.2, with `strict` set to true.
  // `targetPath` owns the path of the `target`.
  using detail::mergePaths;
  using detail::removeDotSegments;
  detail::IriReferenceComponents target;
  std::string targetPath;
  if (reference.scheme_.has_value()) {
    target.scheme_ = reference.scheme_;
    target.authority_ = reference.authority_;
    targetPath = removeDotSegments(reference.path_);
    target.query_ = reference.query_;
  } else {
    if (reference.authority_.has_value()) {
      target.authority_ = reference.authority_;
      targetPath = removeDotSegments(reference.path_);
      target.query_ = reference.query_;
    } else {
      if (reference.path_.empty()) {
        targetPath = std::string{base.path_};
        if (reference.query_.has_value()) {
          target.query_ = reference.query_;
        } else {
          target.query_ = base.query_;
        }
      } else {
        if (ql::starts_with(reference.path_, '/')) {
          targetPath = removeDotSegments(reference.path_);
        } else {
          targetPath = removeDotSegments(mergePaths(base, reference.path_));
        }
        target.query_ = reference.query_;
      }
      target.authority_ = base.authority_;
    }
    target.scheme_ = base.scheme_;
  }
  target.fragment_ = reference.fragment_;
  target.path_ = targetPath;
  return ParsedIri{detail::recompose(target)};
}

// _____________________________________________________________________________
std::string ParsedIri::toIriString() const {
  return absl::StrCat("<", iri_, ">");
}
}  // namespace qlever::util
