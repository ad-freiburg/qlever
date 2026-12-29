// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 Benedikt Maria Beckermann <benedikt.beckermann@dagstuhl.de>
// 2024 Hannah Bast <bast@cs.uni-freiburg.de>
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "rdfTypes/Iri.h"

#include <absl/strings/str_cat.h>

#include <ctre-unicode.hpp>
#include <utility>

#include "backports/StartsWithAndEndsWith.h"
#include "global/Constants.h"
#include "rdfTypes/LanguageTag.h"
#include "rdfTypes/RdfEscaping.h"

using namespace std::string_view_literals;

namespace {
// CTRE pattern for the SPARQL/Turtle `IRIREF` production used by
// `Iri::fromIrirefValidated` (see its documentation in `Iri.h` for a full
// explanation). `\0- ` matches every byte in the range `#x00`-`#x20` (control
// chars and space).
constexpr ctll::fixed_string irirefRegex = R"(<[^<>"{}|^\\`\0- ]*>)";
}  // namespace

namespace ad_utility::triple_component {

// ____________________________________________________________________________
template <bool isOwning>
BasicIri<isOwning>::BasicIri(StorageType iri) : iri_{std::move(iri)} {}

// ____________________________________________________________________________
template <bool isOwning>
std::string_view BasicIri<isOwning>::getContent() const {
  return std::string_view{iri_}.substr(1, iri_.size() - 2);
}

// ____________________________________________________________________________
template <bool isOwning>
BasicIri<isOwning> BasicIri<isOwning>::fromStringRepresentation(StorageType s) {
  AD_CORRECTNESS_CHECK(ql::starts_with(s, "<") || ql::starts_with(s, "@"));
  return BasicIri{std::move(s)};
}

template class BasicIri<true>;
template class BasicIri<false>;

// ____________________________________________________________________________
// Iri (owning) method implementations.
// ____________________________________________________________________________

Iri Iri::fromStringRepresentation(std::string s) {
  return Iri{BasicIri<true>::fromStringRepresentation(std::move(s))};
}

// ____________________________________________________________________________
Iri Iri::fromIriref(std::string_view stringWithBrackets) {
  return Iri{RdfEscaping::unescapeIriref(stringWithBrackets)};
}

// ____________________________________________________________________________
Iri Iri::fromOwnedIriref(std::string stringWithBrackets) {
  std::string unescaped;
  RdfEscaping::unescapeIriref(stringWithBrackets, unescaped);
  // If there was nothing to unescape, `unescaped` is still empty and the input
  // string can simply be reused instead of being copied.
  return Iri{unescaped.empty() ? std::move(stringWithBrackets)
                               : std::move(unescaped)};
}

// ____________________________________________________________________________
Iri Iri::fromLangtagAndIriref(std::string_view langtag,
                              std::string_view stringWithBrackets) {
  AD_CORRECTNESS_CHECK(!langtag.empty());
  AD_CORRECTNESS_CHECK(!ql::starts_with(langtag, '@'));
  // The unescaped IRI is only an intermediate result that is copied into the
  // final string anyway, so it doesn't have to be materialized separately if
  // there is nothing to unescape.
  std::string buffer;
  auto result =
      absl::StrCat("@", langtag, "@",
                   RdfEscaping::unescapeIriref(stringWithBrackets, buffer));
  lowercaseLanguageTagInPlace(result, 1, 1 + langtag.size());
  return Iri{std::move(result)};
}

// ____________________________________________________________________________
Iri Iri::fromLangtag(std::string_view langtag) {
  auto iriref = makeQleverInternalIri("@", langtag);
  // The language tag directly precedes the closing `>`.
  lowercaseLanguageTagInPlace(iriref, iriref.size() - 1 - langtag.size(),
                              iriref.size() - 1);
  return fromIriref(std::move(iriref));
}

// ____________________________________________________________________________
Iri Iri::fromIrirefValidated(std::string_view stringWithBrackets) {
  if (!ctre::match<irirefRegex>(stringWithBrackets)) {
    AD_THROW(absl::StrCat("The string \"", stringWithBrackets,
                          "\" is not a valid IRI reference (IRIREF)."
                          "See https://www.ietf.org/rfc/rfc3987.txt"));
  }
  return fromIriref(stringWithBrackets);
}

// ____________________________________________________________________________
Iri Iri::fromIrirefWithoutBrackets(std::string_view stringWithoutBrackets) {
  AD_CORRECTNESS_CHECK(!ql::starts_with(stringWithoutBrackets, '<') &&
                       !ql::ends_with(stringWithoutBrackets, '>'));
  return Iri{absl::StrCat("<", stringWithoutBrackets, ">")};
}

// ____________________________________________________________________________
Iri Iri::fromPrefixAndSuffix(const Iri& prefix, std::string_view suffix) {
  auto prefixContent = prefix.getContent();
  // Fast path: if the suffix contains no escape sequences (by far the most
  // common case), it can be concatenated directly, without materializing the
  // unescaped suffix in a separate string first.
  if (suffix.find('\\') == std::string_view::npos) {
    return Iri{absl::StrCat("<", prefixContent, suffix, ">")};
  }
  auto suffixNormalized = RdfEscaping::unescapePrefixedIri(suffix);
  return Iri{absl::StrCat("<", prefixContent, suffixNormalized, ">")};
}

// ____________________________________________________________________________
// Resolve `iriSv`, an IRI reference in QLever's internal representation
// (including the angle brackets), against `baseUri`.
static Iri resolveNormalizedIri(std::string_view iriSv,
                                const qlever::util::ParsedIri& baseUri) {
  AD_CORRECTNESS_CHECK(iriSv.size() >= 2);
  AD_CORRECTNESS_CHECK(iriSv[0] == '<' && iriSv[iriSv.size() - 1] == '>');
  auto reference = iriSv.substr(1, iriSv.size() - 2);
  // SPARQL 1.1 (section 4.1.1.2) and Turtle (section 6.3) only resolve
  // relative IRIs, so an absolute IRI is kept as it is. Strict RFC 3986 (see
  // `ParsedIri::resolveIri`) would remove its dot segments, but RDF compares
  // IRIs character by character (RDF 1.1 Concepts, section 3.2).
  if (qlever::util::detail::splitIriReference(reference).scheme_.has_value()) {
    return Iri::fromStringRepresentation(std::string{iriSv});
  }
  return Iri::fromUri(baseUri.resolveIri(reference));
}

// ____________________________________________________________________________
Iri Iri::fromIrirefConsiderBase(std::string_view iriStringWithBrackets,
                                const qlever::util::ParsedIri& baseUri) {
  // The numeric escapes of an IRI reference are part of its lexical form, so
  // they have to be resolved before the IRI is resolved against the base IRI
  // (this is the same normalization that `fromIriref` applies).
  std::string buffer;
  return resolveNormalizedIri(
      RdfEscaping::unescapeIriref(iriStringWithBrackets, buffer), baseUri);
}

// ____________________________________________________________________________
Iri Iri::resolveAgainstBase(const qlever::util::ParsedIri& baseUri) const {
  return resolveNormalizedIri(toStringRepresentation(), baseUri);
}

// ____________________________________________________________________________
Iri Iri::withLanguageTag(std::string_view langtag) const {
  AD_CORRECTNESS_CHECK(!langtag.empty());
  AD_CORRECTNESS_CHECK(!ql::starts_with(langtag, '@'));
  auto result = absl::StrCat("@", langtag, "@", toStringRepresentation());
  lowercaseLanguageTagInPlace(result, 1, 1 + langtag.size());
  return Iri{std::move(result)};
}

// ____________________________________________________________________________
Iri Iri::fromUri(const qlever::util::ParsedIri& uri) {
  return fromStringRepresentation(uri.toIriString());
}

}  // namespace ad_utility::triple_component
