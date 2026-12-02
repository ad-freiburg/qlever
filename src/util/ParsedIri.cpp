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
// The regular expression from RFC 3986, Appendix B (see `splitIriReference`),
// adapted as follows. Every string matches it, also one that contains newlines.
//
// 1. The leading `^` is dropped, because `ctre::match` always matches the whole
//    input.
// 2. The five components are captured by named groups, all other groups are
//    non-capturing.
// 3. All repeats (`*+`, `++`) and optional groups (`?+`) are possessive: Once
//    they have matched, they never give back characters to try a shorter
//    match. CTRE matches by recursive function calls and, for a greedy repeat,
//    keeps one stack frame per repetition to be able to backtrack into it. For
//    a long IRI (e.g. one with 1'000'000 characters, see the tests), this
//    overflows the stack, and the process crashes with a segmentation fault.
//    Greedy optional groups additionally make the matching about 100 times
//    slower (several microseconds instead of 25 nanoseconds for a typical base
//    IRI). Being possessive doesn't change the result, because backtracking
//    could never lead to a different match: Each character class stops exactly
//    at the delimiter that starts a later component, and the remaining part of
//    the regex matches any rest of the input.
constexpr ctll::fixed_string iriReferenceRegex =
    R"((?:(?<scheme>[^:/?#]++):)?+(?://(?<authority>[^/?#]*+))?+)"
    R"((?<path>[^?#]*+)(?:\?(?<query>[^#]*+))?+(?:#(?<fragment>.*+))?+)";
constexpr ctll::fixed_string schemeGroup = "scheme";
constexpr ctll::fixed_string authorityGroup = "authority";
constexpr ctll::fixed_string pathGroup = "path";
constexpr ctll::fixed_string queryGroup = "query";
constexpr ctll::fixed_string fragmentGroup = "fragment";
}  // namespace

namespace detail {
// _____________________________________________________________________________
IriReferenceComponents splitIriReference(std::string_view iriReference) {
  auto match = ctre::match<iriReferenceRegex>(iriReference);
  AD_CORRECTNESS_CHECK(match);
  // Return the content of the capture `group`, or `std::nullopt` if the group
  // did not participate in the match (an undefined component).
  auto get = [](const auto& group) {
    return group ? std::optional{group.to_view()} : std::nullopt;
  };
  return {get(match.template get<schemeGroup>()),
          get(match.template get<authorityGroup>()),
          match.template get<pathGroup>().to_view(),
          get(match.template get<queryGroup>()),
          get(match.template get<fragmentGroup>())};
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
      //
      // NOTE: "." is a complete path segment if it is followed by "/" or by
      // the end of the input. The prefix "/." of "/.hidden" is therefore not
      // replaced, which is why the second case checks for equality with "/."
      // instead of for a prefix. Rule E then moves "/.hidden" to the output.
      input.remove_prefix(2);
    } else if (input == "/.") {
      // Replace the whole input "/." by "/".
      input = input.substr(0, 1);
    } else if (ql::starts_with(input, "/../")) {
      // C. if the input buffer begins with a prefix of "/../" or "/..", where
      //    ".." is a complete path segment, then replace that prefix with "/"
      //    in the input buffer and remove the last segment and its preceding
      //    "/" (if any) from the output buffer; otherwise,
      //
      // NOTE: As for rule B, the second case only applies if "/.." is the
      // complete rest of the input (not for "/..hidden").
      input.remove_prefix(3);
      removeLastSegment(output);
    } else if (input == "/..") {
      // Replace the whole input "/.." by "/".
      input = input.substr(0, 1);
      removeLastSegment(output);
    } else if (input == "." || input == "..") {
      // D. if the input buffer consists only of "." or "..", then remove that
      //    from the input buffer; otherwise,
      //
      // NOTE: Rules A and D can only apply at the beginning of a relative path,
      // because all later segments start with "/".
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
  // Append `prefix`, `component`, and `suffix` to `result` if `component` is
  // defined.
  auto appendIfPresent = [](std::string& result, std::string_view prefix,
                            const std::optional<std::string_view>& component,
                            std::string_view suffix) {
    if (component.has_value()) {
      absl::StrAppend(&result, prefix, component.value(), suffix);
    }
  };
  // The pseudocode from RFC 3986, section 5.3:
  //   result = ""
  //   if defined(scheme) then
  //      append scheme to result;
  //      append ":" to result;
  //   endif;
  //   if defined(authority) then
  //      append "//" to result;
  //      append authority to result;
  //   endif;
  //   append path to result;
  //   if defined(query) then
  //      append "?" to result;
  //      append query to result;
  //   endif;
  //   if defined(fragment) then
  //      append "#" to result;
  //      append fragment to result;
  //   endif;
  //   return result;
  std::string result;
  appendIfPresent(result, "", components.scheme_, ":");
  appendIfPresent(result, "//", components.authority_, "");
  absl::StrAppend(&result, components.path_);
  appendIfPresent(result, "?", components.query_, "");
  appendIfPresent(result, "#", components.fragment_, "");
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
  // Each of the cases below determines the scheme, authority, path, and query
  // of the target, and the fragment is always the one of the reference. The
  // examples are for the base IRI `http://ex.org/a/b?q`.
  using detail::mergePaths;
  using detail::removeDotSegments;
  auto makeTarget = [&reference](std::optional<std::string_view> scheme,
                                 std::optional<std::string_view> authority,
                                 std::string_view path,
                                 std::optional<std::string_view> query) {
    return ParsedIri{detail::recompose(
        {scheme, authority, path, query, reference.fragment_})};
  };
  // The reference is an absolute IRI, which is only normalized, e.g. `urn:x`
  // or `http://other.org/c/../d` (which becomes `http://other.org/d`).
  if (reference.scheme_.has_value()) {
    return makeTarget(reference.scheme_, reference.authority_,
                      removeDotSegments(reference.path_), reference.query_);
  }
  // The reference only lacks the scheme, e.g. `//other.org/c` (which becomes
  // `http://other.org/c`).
  if (reference.authority_.has_value()) {
    return makeTarget(base.scheme_, reference.authority_,
                      removeDotSegments(reference.path_), reference.query_);
  }
  // From here on, the reference is a path relative to the base IRI, so the
  // scheme and authority are the ones of the base IRI.
  //
  // The reference has an empty path, e.g. the empty reference (which becomes
  // the base IRI), `?r` (`http://ex.org/a/b?r`), or `#f`
  // (`http://ex.org/a/b?q#f`). The query of the base IRI is only kept if the
  // reference has none.
  if (reference.path_.empty()) {
    return makeTarget(
        base.scheme_, base.authority_, base.path_,
        reference.query_.has_value() ? reference.query_ : base.query_);
  }
  // The reference is an absolute path, e.g. `/c` (`http://ex.org/c`).
  if (ql::starts_with(reference.path_, '/')) {
    return makeTarget(base.scheme_, base.authority_,
                      removeDotSegments(reference.path_), reference.query_);
  }
  // The reference is a relative path, which is relative to the "directory" of
  // the base path, e.g. `c` (`http://ex.org/a/c`) or `../c`
  // (`http://ex.org/c`).
  return makeTarget(base.scheme_, base.authority_,
                    removeDotSegments(mergePaths(base, reference.path_)),
                    reference.query_);
}

// _____________________________________________________________________________
std::string ParsedIri::toIriString() const {
  return absl::StrCat("<", iri_, ">");
}
}  // namespace qlever::util
