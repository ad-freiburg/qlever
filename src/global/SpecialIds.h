//  Copyright 2023, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_GLOBAL_SPECIALIDS_H
#define QLEVER_SRC_GLOBAL_SPECIALIDS_H

#include "global/Constants.h"
#include "global/Id.h"
#include "util/HashMap.h"
#include "util/HashSet.h"

namespace qlever {

// A mapping from special builtin IRIs to special IDs. These IDs all have the
// `Undefined` datatype such that they do not accidentally interfere with other
// IDs.
// IMPORTANT: These IDs can only be used in the very first phase of index
// building when handing triples from the parser to the index builder. The
// `VocabularyMerger` assigns "normal" `VocabIndex` IDs for all the entries.
// These VocabIDs have to be retrieved from the vocabulary and used in all
// subsequent phases of the index building and when running the server on a
// built index.
inline const ad_utility::HashMap<std::string, Id>& specialIds() {
  static const auto ids = []() {
    using S = std::string;
    ad_utility::HashMap<std::string, Id> result{
        {S{HAS_PREDICATE_PREDICATE}, Id::fromBits(Datatype::Undefined, 1)},
        {S{HAS_PATTERN_PREDICATE}, Id::fromBits(Datatype::Undefined, 2)},
        {S{DEFAULT_GRAPH_IRI}, Id::fromBits(Datatype::Undefined, 3)},
        {S{QLEVER_INTERNAL_GRAPH_IRI}, Id::fromBits(Datatype::Undefined, 4)},
        {S{TRIPLE_TERM_SUBJECT_PREDICATE},
         Id::fromBits(Datatype::Undefined, 5)},
        {S{TRIPLE_TERM_PREDICATE_PREDICATE},
         Id::fromBits(Datatype::Undefined, 6)},
        {S{TRIPLE_TERM_OBJECT_PREDICATE},
         Id::fromBits(Datatype::Undefined, 7)}};

    // Perform the following checks: All the special IDs are unique, all of them
    // have the `Undefined` datatype, but none of them is equal to the "actual"
    // UNDEF value.
    auto values = ql::views::values(result);
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
    auto undefTypeButNotUndefValue = [](Id id) {
      return id != Id::makeUndefined() &&
             id.getDatatype() == Datatype::Undefined;
    };
    AD_CORRECTNESS_CHECK(ql::ranges::all_of(values, undefTypeButNotUndefValue));
#endif
    ad_utility::HashSet<Id> uniqueIds(values.begin(), values.end());
    AD_CORRECTNESS_CHECK(uniqueIds.size() == result.size());
    return result;
  }();
  return ids;
}
}  // namespace qlever

#endif  // QLEVER_SRC_GLOBAL_SPECIALIDS_H
