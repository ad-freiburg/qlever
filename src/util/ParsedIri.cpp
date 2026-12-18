//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "util/ParsedIri.h"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#ifndef QLEVER_NO_UNICODE
#include <unicode/uniset.h>
#endif

#include <ctre-unicode.hpp>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "util/CtreHelpers.h"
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

bool isDigit(char c) { return absl::ascii_isdigit(c); }
bool isHexdig(char c) { return absl::ascii_isxdigit(c); }

// The ASCII characters `unreserved` and `sub-delims` from RFC 3986, section 2.
constexpr std::string_view unreservedAndSubDelims =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
    "-._~!$&'()*+,;=";

// The set of characters that a rule of the grammar of RFC 3987 consists of. A
// `%` in the set stands for `pct-encoded`; whether it is followed by two
// `HEXDIG`s is checked separately by `hasValidPercentEncodings`.
//
// NOTE: Without ICU (`QLEVER_NO_UNICODE`), only ASCII is supported, so every
// non-ASCII character is rejected.
#ifndef QLEVER_NO_UNICODE
using CharSet = icu::UnicodeSet;

// Return the set of `unreserved`, `sub-delims`, `%`, the given ASCII
// `additionalChars`, `ucschar`, and, if `allowIprivate` is true, `iprivate`.
CharSet makeCharSet(std::string_view additionalChars,
                    bool allowIprivate = false) {
  CharSet set;
  set.addAll(icu::UnicodeString::fromUTF8(
      absl::StrCat(unreservedAndSubDelims, "%", additionalChars)));
  // ucschar = %xA0-D7FF / %xF900-FDCF / %xFDF0-FFEF
  //         / %x10000-1FFFD / %x20000-2FFFD / %x30000-3FFFD
  //         / %x40000-4FFFD / %x50000-5FFFD / %x60000-6FFFD
  //         / %x70000-7FFFD / %x80000-8FFFD / %x90000-9FFFD
  //         / %xA0000-AFFFD / %xB0000-BFFFD / %xC0000-CFFFD
  //         / %xD0000-DFFFD / %xE1000-EFFFD
  set.add(0xA0, 0xD7FF).add(0xF900, 0xFDCF).add(0xFDF0, 0xFFEF);
  for (UChar32 plane = 1; plane <= 0xD; ++plane) {
    set.add(plane << 16, (plane << 16) + 0xFFFD);
  }
  set.add(0xE1000, 0xEFFFD);
  if (allowIprivate) {
    // iprivate = %xE000-F8FF / %xF0000-FFFFD / %x100000-10FFFD
    set.add(0xE000, 0xF8FF).add(0xF0000, 0xFFFFD).add(0x100000, 0x10FFFD);
  }
  // A frozen set is faster, and safe to use from multiple threads.
  set.freeze();
  return set;
}

// Return true iff the UTF-8 string `s` consists only of characters from `set`.
// ICU treats ill-formed UTF-8 as U+FFFD, which is never in the set.
bool consistsOf(std::string_view s, const CharSet& set) {
  return static_cast<size_t>(set.spanUTF8(
             s.data(), static_cast<int32_t>(s.size()), USET_SPAN_CONTAINED)) ==
         s.size();
}
#else
using CharSet = std::string;

CharSet makeCharSet(std::string_view additionalChars,
                    [[maybe_unused]] bool allowIprivate = false) {
  return absl::StrCat(unreservedAndSubDelims, "%", additionalChars);
}

bool consistsOf(std::string_view s, const CharSet& set) {
  return s.find_first_not_of(set) == std::string_view::npos;
}
#endif

// pct-encoded = "%" HEXDIG HEXDIG
// Return true iff every `%` in `s` is followed by two `HEXDIG`s. Checking
// this once for the whole IRI reference is enough: The components that don't
// allow `pct-encoded` (`scheme`, `IP-literal`, and `port`) reject any `%`.
bool hasValidPercentEncodings(std::string_view s) {
  for (auto pos = s.find('%'); pos != std::string_view::npos;
       pos = s.find('%', pos + 1)) {
    if (s.size() - pos < 3 || !isHexdig(s[pos + 1]) || !isHexdig(s[pos + 2])) {
      return false;
    }
  }
  return true;
}

// The character sets of RFC 3987, section 2.2, where `iunreserved` is
// `unreserved` plus `ucschar`.
// iuserinfo = *( iunreserved / pct-encoded / sub-delims / ":" )
const CharSet userinfoChars = makeCharSet(":");
// ireg-name = *( iunreserved / pct-encoded / sub-delims )
const CharSet regNameChars = makeCharSet("");
// isegment-nz-nc = 1*( iunreserved / pct-encoded / sub-delims / "@" )
const CharSet segmentNzNcChars = makeCharSet("@");
// All the path rules consist of `ipchar` and "/", where
// ipchar = iunreserved / pct-encoded / sub-delims / ":" / "@"
const CharSet pathChars = makeCharSet(":@/");
// iquery = *( ipchar / iprivate / "/" / "?" )
const CharSet queryChars = makeCharSet(":@/?", true);
// ifragment = *( ipchar / "/" / "?" )
const CharSet fragmentChars = makeCharSet(":@/?");

// _____________________________________________________________________________
// scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )
// The `scheme` from `splitIriReference` is never empty.
bool isValidScheme(std::string_view scheme) {
  return absl::ascii_isalpha(scheme.front()) &&
         ql::ranges::all_of(scheme, [](char c) {
           return absl::ascii_isalnum(c) || c == '+' || c == '-' || c == '.';
         });
}

// IPv4address = dec-octet "." dec-octet "." dec-octet "." dec-octet
// dec-octet   = DIGIT / %x31-39 DIGIT / "1" 2DIGIT / "2" %x30-34 DIGIT
//             / "25" %x30-35
//
// NOTE: The rules for `IPv6address` below are not expressed as a single regex,
// because the resulting pattern is too long for CTRE to compile.
constexpr ctll::fixed_string decOctet =
    "(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])";
static constexpr auto ipv4Address =
    decOctet + "\\." + decOctet + "\\." + decOctet + "\\." + decOctet;

// IPvFuture = "v" 1*HEXDIG "." 1*( unreserved / sub-delims / ":" )
// Note that the "v" is case-insensitive, like all quoted strings in ABNF
// (RFC 2234, section 2.3).
static constexpr ctll::fixed_string ipvFuture =
    "[vV][0-9A-Fa-f]+\\.[A-Za-z0-9\\-._~!$&'()*+,;=:]+";

// h16 = 1*4HEXDIG
bool isValidH16(std::string_view s) {
  return !s.empty() && s.size() <= 4 && ql::ranges::all_of(s, isHexdig);
}

// Return the number of 16-bit pieces in `part`, which must be a (possibly
// empty) ":"-separated list of `h16`. If `ipv4AllowedAtEnd` is true, the last
// element may also be an `IPv4address`, which counts as two pieces. Return
// `std::nullopt` if `part` is not of this form.
std::optional<size_t> countIpv6Pieces(std::string_view part,
                                      bool ipv4AllowedAtEnd) {
  if (part.empty()) {
    return 0;
  }
  size_t count = 0;
  for (auto colon = part.find(':'); colon != std::string_view::npos;
       colon = part.find(':')) {
    if (!isValidH16(part.substr(0, colon))) {
      return std::nullopt;
    }
    ++count;
    part.remove_prefix(colon + 1);
  }
  // `part` is now the last piece.
  if (ipv4AllowedAtEnd && ctre::match<ipv4Address>(part)) {
    return count + 2;
  }
  return isValidH16(part) ? std::optional{count + 1} : std::nullopt;
}

// IPv6address =                            6( h16 ":" ) ls32
//             /                       "::" 5( h16 ":" ) ls32
//             / [               h16 ] "::" 4( h16 ":" ) ls32
//             / [ *1( h16 ":" ) h16 ] "::" 3( h16 ":" ) ls32
//             / [ *2( h16 ":" ) h16 ] "::" 2( h16 ":" ) ls32
//             / [ *3( h16 ":" ) h16 ] "::"    h16 ":"   ls32
//             / [ *4( h16 ":" ) h16 ] "::"              ls32
//             / [ *5( h16 ":" ) h16 ] "::"              h16
//             / [ *6( h16 ":" ) h16 ] "::"
// ls32        = ( h16 ":" h16 ) / IPv4address
//
// Equivalently: Without "::", exactly eight 16-bit pieces (where a trailing
// IPv4address counts as two). With exactly one "::", at most seven pieces in
// total, and an IPv4address may only occur at the very end (after the "::").
bool isValidIpv6Address(std::string_view s) {
  auto doubleColon = s.find("::");
  if (doubleColon == std::string_view::npos) {
    return countIpv6Pieces(s, true) == std::optional<size_t>{8};
  }
  if (s.find("::", doubleColon + 1) != std::string_view::npos) {
    return false;
  }
  auto before = countIpv6Pieces(s.substr(0, doubleColon), false);
  auto after = countIpv6Pieces(s.substr(doubleColon + 2), true);
  return before.has_value() && after.has_value() &&
         before.value() + after.value() <= 7;
}

// IP-literal = "[" ( IPv6address / IPvFuture  ) "]"
// The argument is the content between the brackets.
bool isValidIpLiteralContent(std::string_view s) {
  return isValidIpv6Address(s) || ctre::match<ipvFuture>(s);
}

// iauthority = [ iuserinfo "@" ] ihost [ ":" port ]
// iuserinfo  = *( iunreserved / pct-encoded / sub-delims / ":" )
// ihost      = IP-literal / IPv4address / ireg-name
// ireg-name  = *( iunreserved / pct-encoded / sub-delims )
// port       = *DIGIT
// Note: Every `IPv4address` also matches `ireg-name`, so it does not have to be
// checked separately.
bool isValidAuthority(std::string_view authority) {
  // `iuserinfo` cannot contain an "@", so the first "@" ends it.
  auto at = authority.find('@');
  if (at != std::string_view::npos) {
    if (!consistsOf(authority.substr(0, at), userinfoChars)) {
      return false;
    }
    authority.remove_prefix(at + 1);
  }
  std::string_view port;
  if (ql::starts_with(authority, '[')) {
    auto closingBracket = authority.find(']');
    if (closingBracket == std::string_view::npos ||
        !isValidIpLiteralContent(authority.substr(1, closingBracket - 1))) {
      return false;
    }
    port = authority.substr(closingBracket + 1);
  } else {
    // `ireg-name` cannot contain a ":", so the first ":" ends it.
    auto colon = authority.find(':');
    if (!consistsOf(authority.substr(0, colon), regNameChars)) {
      return false;
    }
    port = authority.substr(std::min(colon, authority.size()));
  }
  if (port.empty()) {
    return true;
  }
  return port.front() == ':' && ql::ranges::all_of(port.substr(1), isDigit);
}
}  // namespace

namespace detail {
// _____________________________________________________________________________
IriReferenceComponents splitIriReference(std::string_view iriReference) {
  auto match = ctre::match<iriReferenceRegex>(iriReference);
  AD_CORRECTNESS_CHECK(match);
  // Return the content of the capture `group`, or `std::nullopt` if the group
  // did not participate in the match.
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
  std::string result;
  // Append `prefix`, `component`, and `suffix` to `result` if `component` is
  // not `std::nullopt`.
  auto appendIfPresent = [&result](
                             std::string_view prefix,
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
  appendIfPresent("", components.scheme_, ":");
  appendIfPresent("//", components.authority_, "");
  absl::StrAppend(&result, components.path_);
  appendIfPresent("?", components.query_, "");
  appendIfPresent("#", components.fragment_, "");
  return result;
}
}  // namespace detail

// _____________________________________________________________________________
bool isValidIriReference(std::string_view iriReference) {
  // IRI-reference  = IRI / irelative-ref
  // IRI            = scheme ":" ihier-part [ "?" iquery ] [ "#" ifragment ]
  // irelative-ref  = irelative-part [ "?" iquery ] [ "#" ifragment ]
  // ihier-part     = "//" iauthority ipath-abempty / ipath-absolute
  //                / ipath-rootless / ipath-empty
  // irelative-part = "//" iauthority ipath-abempty / ipath-absolute
  //                / ipath-noscheme / ipath-empty
  //
  if (!hasValidPercentEncodings(iriReference)) {
    return false;
  }
  // The split from appendix B already ensures that the components are
  // correctly delimited, in particular that the path is empty or starts with
  // "/" if there is an authority, and that the path does not start with "//"
  // if there is none. The remaining constraints are checked below.
  auto components = detail::splitIriReference(iriReference);
  if (components.scheme_.has_value() &&
      !isValidScheme(components.scheme_.value())) {
    return false;
  }
  if (components.authority_.has_value() &&
      !isValidAuthority(components.authority_.value())) {
    return false;
  }
  // ipath-noscheme = isegment-nz-nc *( "/" isegment )
  // The first segment of a relative path in a relative reference must not
  // contain a ":", because it would otherwise be mistaken for a scheme.
  const auto& path = components.path_;
  if (!components.scheme_.has_value() && !components.authority_.has_value() &&
      !consistsOf(path.substr(0, path.find('/')), segmentNzNcChars)) {
    return false;
  }
  // All the path rules consist of `ipchar` and "/".
  if (!consistsOf(path, pathChars)) {
    return false;
  }
  // iquery = *( ipchar / iprivate / "/" / "?" )
  if (components.query_.has_value() &&
      !consistsOf(components.query_.value(), queryChars)) {
    return false;
  }
  // ifragment = *( ipchar / "/" / "?" )
  return !components.fragment_.has_value() ||
         consistsOf(components.fragment_.value(), fragmentChars);
}

// _____________________________________________________________________________
bool isValidIri(std::string_view iri) {
  return isValidIriReference(iri) &&
         detail::splitIriReference(iri).scheme_.has_value();
}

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
