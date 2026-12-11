//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_UTIL_PARSEDIRI_H
#define QLEVER_UTIL_PARSEDIRI_H

#include <optional>
#include <string>
#include <string_view>

#include "backports/three_way_comparison.h"

namespace qlever::util {

namespace detail {
// The five components of an IRI reference (RFC 3986, section 3). A component
// is `std::nullopt` (called "undefined" in RFC 3986) if its delimiter does not
// occur in the IRI reference. The path is never `std::nullopt`, but it may be
// empty (RFC 3986, section 5.2.1). The comments give the components of
// `http://user@example.com:8080/a/b?q=1&x=2#top` and of other examples.
struct IriReferenceComponents {
  // `http`, `std::nullopt` for `//example.com/a` and `a/b`.
  std::optional<std::string_view> scheme_;
  // `user@example.com:8080` (the part after `//`), `std::nullopt` for
  // `urn:isbn:123` and `/a/b`, empty for `file:///a/b`.
  std::optional<std::string_view> authority_;
  // `/a/b`, `isbn:123` for `urn:isbn:123`, empty for `http://example.com`.
  std::string_view path_;
  // `q=1&x=2` (the part after `?`), `std::nullopt` for `http://example.com/a`,
  // empty for `http://example.com/a?`.
  std::optional<std::string_view> query_;
  // `top` (the part after `#`), `std::nullopt` for `http://example.com/a`,
  // empty for `http://example.com/a#`.
  std::optional<std::string_view> fragment_;
};

// Split `iriReference` into its five components, using the regular expression
// from RFC 3986, Appendix B:
//   ^(([^:/?#]+):)?(//([^/?#]*))?([^?#]*)(\?([^#]*))?(#(.*))?
// This always succeeds, also for strings that are not valid IRI references
// according to RFC 3987. For a valid IRI reference, the result are exactly the
// components of the RFC 3987 grammar (the regex only looks at ASCII
// delimiters, so it applies to IRIs unchanged). The returned views point into
// `iriReference`.
IriReferenceComponents splitIriReference(std::string_view iriReference);

// Interpret the segments `.` (current directory) and `..` (parent directory)
// of `path`, like a file system does, and return the path without them. For
// example, `/a/b/./c/../d` becomes `/a/b/d`. A `..` at the root is dropped, so
// `/../a` becomes `/a`. This is the `remove_dot_segments` algorithm from
// RFC 3986, section 5.2.4.
std::string removeDotSegments(std::string_view path);

// Return the path of the relative path reference `referencePath` (which does
// not start with `/`) as seen from `base`, that is, `referencePath` appended to
// the "directory" of the base path. For example, the base path `/a/b` and the
// reference path `c/d` yield `/a/c/d`. The "directory" of an empty base path
// is `/` if the base has an authority (as in `http://example.com`), and empty
// otherwise. Dot segments are kept, they are removed by `removeDotSegments`
// afterwards. This is the `merge` routine from RFC 3986, section 5.2.3.
std::string mergePaths(const IriReferenceComponents& base,
                       std::string_view referencePath);

// The inverse of `splitIriReference`: Join the components to a single string,
// with the delimiters `:`, `//`, `?`, and `#` for the defined components. This
// is the component recomposition from RFC 3986, section 5.3.
std::string recompose(const IriReferenceComponents& components);
}  // namespace detail

// Return true iff the UTF-8 string `iriReference` matches the rule
// `IRI-reference` of RFC 3987, section 2.2. This is the grammar of RFC 3986,
// with the non-ASCII characters `ucschar` (and `iprivate` in the query)
// additionally allowed wherever unreserved characters are allowed.
//
// NOTE: Without ICU (`QLEVER_NO_UNICODE`), all non-ASCII characters are
// rejected.
bool isValidIriReference(std::string_view iriReference);

// Return true iff the UTF-8 string `iri` matches the rule `IRI` of RFC 3987,
// section 2.2, that is, iff it is a valid IRI reference (see
// `isValidIriReference`) that is absolute (has a scheme).
bool isValidIri(std::string_view iri);

// An IRI reference (RFC 3987) that can serve as the base IRI to resolve other
// IRI references against.
//
// The resolution follows the SPARQL 1.1 standard (section 4.1.1.2), which
// is also what Turtle specifies: "Relative IRIs are combined with base IRIs as
// per [RFC3986] using only the basic algorithm in section 5.2. Neither
// Syntax-Based Normalization nor Scheme-Based Normalization (described in
// sections 6.2.2 and 6.2.3 of RFC3986) are performed. Characters additionally
// allowed in IRI references are treated in the same way that unreserved
// characters are treated in URI references, per section 6.5 of [RFC3987]."
//
// NOTE: The IRI references are deliberately not validated against the grammar
// of RFC 3987. The components are determined by the regular expression from
// RFC 3986, Appendix B, which accepts every string, so that resolving never
// fails. Characters that are not allowed in an IRI (like spaces or invalid
// percent-encodings) are simply kept as they are. This is the same lenient
// behavior that QLever has for IRIs when no base IRI is given.
// The optional strict mode (the `strict-iri-validation` setting and runtime
// parameter) validates the IRI references separately, before they are
// resolved (see `isValidIriReference` and `Iri::resolveStrictly`).
class ParsedIri {
 public:
  // Construct from the given IRI reference (without the angle brackets).
  explicit ParsedIri(std::string_view iriReference);

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(ParsedIri, iri_)

  // Return true iff this IRI reference has a scheme, which is required for it
  // to be used as a base IRI (RFC 3986, section 5.2.1).
  bool hasScheme() const;

  // Resolve the IRI reference `iriReference` (without angle brackets) against
  // this as the base IRI and return the result, using the algorithm from
  // RFC 3986, section 5.2.2 in its strict form. The result always has a
  // scheme. Throw an `ad_utility::Exception` if this IRI reference has no
  // scheme, so check `hasScheme()` first.
  ParsedIri resolveIri(std::string_view iriReference) const;

  // Serialize a string representation of this IRI with `<>`.
  std::string toIriString() const;

 private:
  std::string iri_;
};
}  // namespace qlever::util

#endif  // QLEVER_UTIL_PARSEDIRI_H
