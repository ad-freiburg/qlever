// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Prashanth Premakumar <prashanthp0703@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_RDFTYPES_TRIPLETERMSHORTHAND_H
#define QLEVER_SRC_RDFTYPES_TRIPLETERMSHORTHAND_H

#include <string_view>

#include "global/Constants.h"
#include "rdfTypes/Iri.h"

// The SPARQL visitor lowers the reified-triple shorthand `<< s p o >> :q ?v`
// to the patterns
//
//   s <subject> ?term . ?term <predicate> p . ?term <object> o .
//   ?reifier <reifies> ?term . ?reifier :q ?v .
//
// where `?term` and `?reifier` are internal variables and `<subject>`,
// `<predicate>`, `<object>` and `<reifies>` are the marker IRIs below. The
// query planner replaces the first four patterns by a `CompactTripleTermScan`
// and a scan of the stored `rdf:reifies` links, so the markers never reach an
// index scan.
namespace ad_utility::triple_component {

// The IRI of `rdf:reifies`, which links a report to the triple term it reifies.
inline constexpr std::string_view rdfReifies =
    "<http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies>";

// Return the marker predicate for the given `role` ("subject", "predicate" or
// "object") of a component of a reified triple.
inline Iri tripleTermComponentPredicate(std::string_view role) {
  return Iri::fromIriref(makeQleverInternalIri("triple-term-", role));
}

// Return the marker predicate that links a reifier to its triple term.
inline Iri tripleTermReifierPredicate() {
  return Iri::fromIriref(makeQleverInternalIri("triple-term-reifies"));
}

}  // namespace ad_utility::triple_component

#endif  // QLEVER_SRC_RDFTYPES_TRIPLETERMSHORTHAND_H
