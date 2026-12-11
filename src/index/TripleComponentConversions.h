// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_TRIPLECOMPONENTCONVERSIONS_H
#define QLEVER_SRC_INDEX_TRIPLECOMPONENTCONVERSIONS_H

#include <optional>
#include <string>
#include <string_view>
#include <variant>

#include "global/Id.h"
#include "global/VocabIndex.h"
#include "index/LocalVocab.h"
#include "index/LocalVocabContext.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "parser/TripleComponent.h"

class IndexImpl;

// The conversions of a `TripleComponent` that require an index. They are free
// functions in this library and not member functions of `TripleComponent`,
// because `TripleComponent` is a purely syntactic type from the parser that
// must not depend on the `index` library. They are in the global namespace,
// just like `TripleComponent` itself, so that they can be called unqualified.

// Convert `tripleComponent` to an `Id` if it can be converted without a
// vocabulary. For a literal, a blank node, or an IRI that cannot be encoded
// directly in an `Id`, return `std::nullopt`. This is used by `toValueId` below
// and during the index building, when the vocabulary hasn't been built yet.
[[nodiscard]] std::optional<Id> toValueIdIfNotString(
    const TripleComponent& tripleComponent,
    const EncodedIriManager* encodedIriManager);

// Convert `tripleComponent` to an `Id`. If it is a literal or IRI, resolve it
// using the vocabularies of `index`, that is, its main vocabulary (which yields
// an `Id` of type `VocabIndex`) and its secondary vocabulary (which yields an
// `Id` of type `SecondaryVocabIndex`), see
// `LocalVocabContext::lookupWordInVocabularies`. If it is found in neither of
// them, return the positions of the two neighboring entries of the main
// vocabulary (which then are equal).
[[nodiscard]] LocalVocabContext::IdOrVocabBounds toValueIdOrBounds(
    const TripleComponent& tripleComponent, const IndexImpl& index);

// Like `toValueIdOrBounds`, but return `std::nullopt` if not found.
[[nodiscard]] std::optional<Id> toValueId(
    const TripleComponent& tripleComponent, const IndexImpl& index);

// Like `toValueIdOrBounds`, but also take the given `localVocab` into account.
// If `tripleComponent` is found neither in the vocabulary of `index` nor in
// `localVocab`, it is added to `localVocab`. That way, we always get a valid
// `Id`.
//
// NOTE: `tripleComponent` is taken by rvalue reference because at the call
// sites it is created solely for this call, and we want to avoid copying the
// literal or IRI when passing it to the local vocabulary.
[[nodiscard]] Id toValueId(TripleComponent&& tripleComponent,
                           const IndexImpl& index, LocalVocab& localVocab);

// An `Id` or a `LocalVocabEntry` that has not (yet) been added to a
// `LocalVocab`.
using IdOrLocalVocabEntry = std::variant<Id, LocalVocabEntry>;

// Convert `word` to an `Id` if it is an IRI that can be encoded directly in an
// `Id` (see `LocalVocabContext::encodeAsId`), and else wrap it in a
// `LocalVocabEntry`. This is the only way to create a `LocalVocabEntry` that
// stores an IRI (apart from `toValueId` above), which guarantees that no
// `LocalVocabEntry` stores an encodable IRI. The index only contains the
// encoded `Id` of such an IRI, so a `LocalVocabEntry` of it would not match it,
// e.g. in joins.
//
// NOTE: This does not look up `word` in the vocabularies of the index, use
// `toValueId` for that.
[[nodiscard]] IdOrLocalVocabEntry toIdOrLocalVocabEntry(
    ad_utility::triple_component::LiteralOrIri word,
    const LocalVocabContext& context);

// Convert `tripleComponent` to an RDF literal, where a `std::string` is emitted
// directly, an `int64_t` becomes an `xsd:integer` literal, and a `double`
// becomes an `xsd:double` literal.
// TODO<joka921> This function is used in only few places and ignores the strong
// typing of `Literal`s etc. It should be removed and its calls be replaced by
// calls that work on the strongly typed `TripleComponent` directly.
[[nodiscard]] std::string toRdfLiteral(const TripleComponent& tripleComponent);

// Return a string for `tripleComponent` that is suitable as part of a cache
// key, that is, two triple components get the same string if and only if they
// are converted to the same `Id` or to the same word. A variable, string,
// literal or IRI is returned as it is, an integer as its decimal digits, and
// an undefined value as `UNDEF`. Every other value is returned as the bits of
// its `Id`.
//
// NOTE: Do not use `toRdfLiteral` or `TripleComponent::toString` for a cache
// key. They write a `double` with 13 and six significant digits, respectively,
// and the latter writes the decimal `1.0` like the integer `1` and a
// `GeoPoint` with six decimal places.
[[nodiscard]] std::string toCacheKey(const TripleComponent& tripleComponent);

// Like `toRdfLiteral`, but return a view of the string that `tripleComponent`
// already stores, instead of a copy of it. This works for variables, strings,
// literals, IRIs, and blank nodes; for the values that are directly encoded in
// a `TripleComponent` (numbers, dates, geo points, ...) there is no such string
// to point to, and `std::nullopt` is returned. In particular, this also
// applies to IRIs that are stored as an encoded `Id` because they are covered
// by the `EncodedIriManager` (see `TurtleParser::iri()`), so they don't have a
// string representation to point to either. The returned view is only valid
// as long as `tripleComponent`. Use this instead of `toRdfLiteral` on hot paths
// where the result is only read (for example to look it up in a hash map), to
// avoid an allocation per call.
//
// NOTE: This function is deliberately defined in the header. A
// `std::optional<std::string_view>` is too large to be returned in registers,
// so a call that cannot be inlined has to pass it via memory, which costs more
// than the dispatch itself (measured: 0.8 ns vs 6.2 ns per call).
[[nodiscard]] inline std::optional<std::string_view> toRdfLiteralView(
    const TripleComponent& tripleComponent) {
  if (tripleComponent.isTripleTerm()) {
    // TODO<Prashanth0703> Implement structural RDF export for triple terms.
    AD_THROW(
        "Converting parsed triple terms to RDF output is not yet supported");
  }
  if (tripleComponent.isVariable()) {
    return tripleComponent.getVariable().name();
  } else if (tripleComponent.isString()) {
    return tripleComponent.getString();
  } else if (tripleComponent.isBlankNode()) {
    return tripleComponent.getBlankNode().toSparql();
  } else if (tripleComponent.isLiteral()) {
    return tripleComponent.getLiteral().toStringRepresentation();
  } else if (tripleComponent.isIri()) {
    return tripleComponent.getIri().toStringRepresentation();
  } else {
    return std::nullopt;
  }
}

#endif  // QLEVER_SRC_INDEX_TRIPLECOMPONENTCONVERSIONS_H
