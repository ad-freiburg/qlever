// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 Benedikt Maria Beckermann <benedikt.beckermann@dagstuhl.de>
// 2024 Hannah Bast <bast@cs.uni-freiburg.de>
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_PARSER_IRI_H
#define QLEVER_SRC_PARSER_IRI_H

#include <string>
#include <string_view>
#include <type_traits>

#include "backports/concepts.h"
#include "backports/three_way_comparison.h"
#include "util/DefaultedHash.h"
#include "util/Exception.h"
#include "util/ParsedIri.h"

namespace ad_utility::triple_component {

class Iri;
class IriView;

// A class template to hold IRIs. When `isOwning = true` (the default), storage
// is `std::string`. When `isOwning = false`, storage is `std::string_view` and
// all mutating/allocating functions are disabled. Use the `Iri` and `IriView`
// wrapper classes for the concrete owning and non-owning variants.
//
// The IRI is stored in QLever's internal normalized format: the full IRI
// including the surrounding angle brackets, with all `\u`/`\U` escape
// sequences resolved to their literal UTF-8 characters (see `fromIriref`).
// For example, the IRI written as `<http://x/\u00E9>` in SPARQL is stored
// as `<http://x/é>`.
template <bool isOwning = true>
class BasicIri {
 public:
  using StorageType =
      std::conditional_t<isOwning, std::string, std::string_view>;

  // Pattern used to identify the scheme in an IRI. Note that we do not
  // check the validity of the part before the `://` according to RFC 3987.
  static constexpr std::string_view schemePattern = "://";

 private:
  // Required for `toOwned` below.
  template <bool>
  friend class BasicIri;

  // Store the string value of the IRI including the angle brackets.
  StorageType iri_;

 protected:
  // Create a new `BasicIri` object.
  explicit BasicIri(StorageType iri);
  const StorageType& iri() const { return iri_; }

 public:
  // A default constructed IRI is empty.
  BasicIri() = default;

  QL_DEFINE_DEFAULTED_HASH(BasicIri, iri_)

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(BasicIri, iri_)

  // Return an owning copy of this IRI.
  Iri toOwned() const;

  // Build an `Iri` from a string that is already in QLever's internal
  // normalized format (see the class comment). The string is stored verbatim
  // (no validation, no transformation); this is the exact inverse of
  // `toStringRepresentation`. To build an `Iri` from a raw (possibly escaped)
  // SPARQL/Turtle IRI instead, use `fromIriref`.
  static BasicIri fromStringRepresentation(StorageType s);

  // Return the IRI in QLever's internal normalized format (see the class
  // comment). This is the exact inverse of `fromStringRepresentation`. Code
  // that uses the IRI semantically (e.g. for RDF/SPARQL output) should use
  // `toSparql()` instead.
  std::conditional_t<isOwning, const std::string&, std::string_view>
  toStringRepresentation() const& {
    return iri_;
  }

  std::conditional_t<isOwning, std::string, std::string_view>
  toStringRepresentation() && {
    return std::move(iri_);
  }

  // Return a valid RDF/SPARQL representation of the IRI.
  //
  // NOTE: currently this is equal to the internal string representation. Should
  // this ever change, all call sites that rely on this equality have to be
  // inspected.
  std::conditional_t<isOwning, std::string, std::string_view> toSparql()
      const& {
    return toStringRepresentation();
  }

  std::conditional_t<isOwning, std::string, std::string_view> toSparql() && {
    return std::move(*this).toStringRepresentation();
  }

  // Return true iff the IRI is empty.
  bool empty() const { return iri_.empty(); }

  // Return the string value of the iri object without any leading or trailing
  // angled brackets.
  std::string_view getContent() const;
};

// Owning IRI type (stores its own `std::string`).
class Iri : public BasicIri<true> {
 public:
  using BasicIri<true>::BasicIri;

 private:
  // The qualified name is needed, because inside a class derived from
  // `BasicIri<...>` GCC 8 resolves a plain `BasicIri` to the specialization
  // of the base class.
  template <bool>
  friend class ::ad_utility::triple_component::BasicIri;
  explicit Iri(BasicIri<true>&& base) : BasicIri<true>(std::move(base)) {}

  // The implementation of the `fromIriref` overload for owned strings (see
  // below).
  static Iri fromOwnedIriref(std::string stringWithBrackets);

 public:
  using BasicIri<true>::toStringRepresentation;

  template <typename H>
  friend H AbslHashValue(H h, const Iri& iri) {
    return H::combine(std::move(h), static_cast<const BasicIri<true>&>(iri));
  }

  static Iri fromStringRepresentation(std::string s);

  // Create a new `Iri` given an IRI string with brackets, resolving all
  // `\u`/`\U` escape sequences (see the class comment). The input must start
  // with `<` and end with `>`.
  static Iri fromIriref(std::string_view stringWithBrackets);

  // Overload of `fromIriref` for callers that already own the input string. If
  // it contains no escape sequence (by far the most common case), the string
  // is moved into the `Iri` instead of being copied. Note that this only binds
  // to rvalues of exactly `std::string`; for everything else (in particular
  // lvalues) the `std::string_view` overload above is chosen.
  CPP_template(typename S)(requires ql::concepts::same_as<S, std::string>)
  static Iri fromIriref(S&& stringWithBrackets) {
    return fromOwnedIriref(std::move(stringWithBrackets));
  }

  // Create a new `Iri` for QLever's internal representation of a
  // language-tagged predicate, which prefixes the IRI with the language tag,
  // e.g. `@en@<http://www.w3.org/2000/01/rdf-schema#label>`. The `langtag` must
  // be non-empty and must not include the leading `@`; `stringWithBrackets` is
  // handled exactly as in `fromIriref`.
  static Iri fromLangtagAndIriref(std::string_view langtag,
                                  std::string_view stringWithBrackets);

  // Create QLever's internal entity IRI for the language tag `langtag` (e.g.
  // `en` -> `<http://qlever.cs.uni-freiburg.de/builtin-functions/@en>`). Those
  // IRIs are the objects of the internal `ql:langtag` triples that implement
  // the efficient language filter.
  static Iri fromLangtag(std::string_view langtag);

  // Like `fromIriref`, but first validate that `stringWithBrackets` is a
  // syntactically valid `IRIREF` and `throw` an `ad_utility::Exception`
  // otherwise. The accepted format is the SPARQL/Turtle `IRIREF` production
  // according to https://www.ietf.org/rfc/rfc3987.txt:
  //
  //   IRIREF ::= '<' ([^<>"{}|^`\] - [#x00-#x20])* '>'
  //
  // which the regex below encodes: a `<`, then zero or more characters that are
  // none of `<>"{}|^`\` and not a control character or space (the `\0- ` range
  // covers all bytes from `#x00` to `#x20` inclusive), then a closing `>`. The
  // body may be empty (`<>` is valid).
  static Iri fromIrirefValidated(std::string_view stringWithBrackets);

  // Create a new `Iri` given an IRI string without brackets.
  static Iri fromIrirefWithoutBrackets(std::string_view stringWithoutBrackets);

  // Create a new `Iri` given a prefix IRI and its suffix.
  static Iri fromPrefixAndSuffix(const Iri& prefix, std::string_view suffix);

  // Create a new `Iri` object, considering the base IRI, following the
  // specification of RFC 3986 and RFC 3987 (see `ParsedIri::resolveIri`). For
  // absolute IRIs with a scheme (like `<http://...>`), this is the same as
  // `fromIriref`, except that dot segments (like `/../`) are removed.
  static Iri fromIrirefConsiderBase(std::string_view iriStringWithBrackets,
                                    const qlever::util::ParsedIri& baseUri);

  // Like `fromIrirefConsiderBase`, but for an `Iri` that is already in QLever's
  // internal representation (see the class comment). Its escape sequences have
  // already been resolved, so they must not be resolved a second time; a
  // backslash in this `Iri` is therefore an ordinary character and not the
  // start of an escape sequence.
  Iri resolveAgainstBase(const qlever::util::ParsedIri& baseUri) const;

  // The strict version of `resolveAgainstBase` (with a `baseIri`) and of
  // using this `Iri` as it is (without a `baseIri`): Return `std::nullopt` if
  // this `Iri` is not a valid IRI reference according to RFC 3987, or if the
  // result is not absolute, which happens for a relative IRI reference without
  // a `baseIri`. The `baseIri` must have a scheme.
  std::optional<Iri> resolveStrictly(
      const std::optional<qlever::util::ParsedIri>& baseIri) const;

  // Like `fromLangtagAndIriref`, but for an `Iri` that is already in QLever's
  // internal representation (see the class comment), so that its escape
  // sequences are not resolved a second time. The `langtag` must be non-empty
  // and must not include the leading `@`.
  Iri withLanguageTag(std::string_view langtag) const;

  // Create an `Iri` object from the given `ParsedIri` object.
  static Iri fromUri(const qlever::util::ParsedIri& uri);
};

// Non-owning IRI view type (stores a `std::string_view`).
class IriView : public BasicIri<false> {
 public:
  using BasicIri<false>::BasicIri;

 private:
  // The qualified name is needed, because inside a class derived from
  // `BasicIri<...>` GCC 8 resolves a plain `BasicIri` to the specialization
  // of the base class.
  template <bool>
  friend class ::ad_utility::triple_component::BasicIri;
  explicit IriView(BasicIri<false>&& base) : BasicIri<false>(std::move(base)) {}

  // Only for the corresponding constructor of `LiteralOrIriView` (see there).
  friend class LiteralOrIriView;
  template <bool isOwning>
  IriView(const BasicIri<isOwning>& equal [[maybe_unused]],
          std::string_view storage)
      : BasicIri<false>{storage} {
    AD_EXPENSIVE_CHECK(storage ==
                       std::string_view{equal.toStringRepresentation()});
  }

 public:
  template <typename H>
  friend H AbslHashValue(H h, const IriView& iri) {
    return H::combine(std::move(h), static_cast<const BasicIri<false>&>(iri));
  }

  static IriView fromStringRepresentation(std::string_view sv) {
    return IriView{BasicIri<false>::fromStringRepresentation(sv)};
  }
};

// _____________________________________________________________________________
template <bool isOwning>
Iri BasicIri<isOwning>::toOwned() const {
  return Iri{BasicIri<true>{std::string{iri_}}};
}

}  // namespace ad_utility::triple_component

#endif  // QLEVER_SRC_PARSER_IRI_H
