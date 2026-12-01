//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_UTIL_PARSEDIRI_H
#define QLEVER_UTIL_PARSEDIRI_H

#include <optional>
#include <string>
#include <string_view>

namespace qlever::util {

namespace detail {
// The five components of an IRI reference (RFC 3986, section 3). A component
// is `std::nullopt` ("undefined") if its delimiter does not occur in the IRI
// reference. The path is never undefined, but it may be empty (RFC 3986,
// section 5.2.1).
struct IriReferenceComponents {
  std::optional<std::string_view> scheme_;
  std::optional<std::string_view> authority_;
  std::string_view path_;
  std::optional<std::string_view> query_;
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

// The `remove_dot_segments` algorithm from RFC 3986, section 5.2.4.
std::string removeDotSegments(std::string_view path);

// The `merge` routine from RFC 3986, section 5.2.3.
std::string mergePaths(const IriReferenceComponents& base,
                       std::string_view referencePath);

// The component recomposition from RFC 3986, section 5.3.
std::string recompose(const IriReferenceComponents& components);
}  // namespace detail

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
class ParsedIri {
 public:
  // Construct from the given IRI reference (without the angle brackets).
  explicit ParsedIri(std::string_view iriReference);

  bool operator==(const ParsedIri& other) const { return iri_ == other.iri_; }

  // In C++17 mode we need to explicitly define this.
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  bool operator!=(const ParsedIri& other) const { return !(*this == other); }
#endif

  // Return true iff this IRI reference has a scheme, which is required for it
  // to be used as a base IRI (RFC 3986, section 5.2.1).
  bool hasScheme() const;

  // Resolve the IRI reference `iriReference` (without angle brackets) against
  // this as the base IRI and return the result, using the algorithm from
  // RFC 3986, section 5.2.2 in its strict form. The result always has a
  // scheme. This must only be called if `hasScheme()` is true.
  ParsedIri resolveIri(std::string_view iriReference) const;

  // Serialize a string representation of this IRI with `<>`.
  std::string toIriString() const;

 private:
  std::string iri_;
};
}  // namespace qlever::util

#endif  // QLEVER_UTIL_PARSEDIRI_H
