// Copyright 2020 - 2025 The QLever Authors, in particular:
//
// 2020 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2024 - 2025 Hannah Bast <bast@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// This file contains common classes and type definitions that are used during
// index creation.

#ifndef QLEVER_SRC_INDEX_INDEXBUILDERTYPES_H
#define QLEVER_SRC_INDEX_INDEXBUILDERTYPES_H

#include <algorithm>
#include <atomic>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/memory_resource.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/TripleComponentConversions.h"
#include "index/vocabulary/StringSortComparator.h"
#include "parser/TripleComponent.h"
#include "util/HashMap.h"
#include "util/NoCopyNoMove.h"
#include "util/RegexSet.h"
#include "util/TypeTraits.h"
#include "util/serializer/Serializer.h"

// Return true if `word` is a blank node. A word is a blank node if it starts
// with `_:`, or, when `blankNodeIriRegexes` is given, if it is an IRI that is
// fully matched by one of those regexes.
//
// The regexes are matched (as a full match, see `ad_utility::RegexSet`)
// against the full text of the word, *including* the surrounding angle
// brackets of an IRI. The match has to cover the entire word, so a regex must
// describe the whole IRI; to allow an arbitrary suffix, end it with `.*`. For
// example the regex `<https://example\.org/statement/.*>` matches the IRI
// `<https://example.org/statement/42>`. Only IRIs (words starting with `<`)
// are ever treated this way; literals are never converted. The regexes are
// required to describe IRIs (i.e. to start with `<`), which is enforced by
// `IndexImpl::setBlankNodeIriRegexes`. See also the
// `--iri-as-blank-node-regexes` option of the index builder.
inline bool isBlankNode(std::string_view word,
                        const ad_utility::RegexSet& blankNodeIriRegexes) {
  if (ql::starts_with(word, "_:")) {
    return true;
  }
  // Only IRIs (which start with `<`) can be treated as blank nodes; this also
  // avoids running the regexes for the common case of a literal.
  if (!ql::starts_with(word, "<")) {
    return false;
  }
  return blankNodeIriRegexes.matchesAny(word);
}

// An IRI or literal together with its index in the global vocabulary. This is
// used during vocabulary merging.
//
// TODO: Calling this struct `TripleComponentWithIndex` is a misnomer, as it
// holds the IRI or literal as a `std::string` and not as a `TripleComponent`.
struct TripleComponentWithIndex {
  std::string iriOrLiteral_;
  bool isExternal_ = false;
  uint64_t index_ = 0;

  [[nodiscard]] const auto& isExternal() const { return isExternal_; }
  [[nodiscard]] auto& isExternal() { return isExternal_; }
  [[nodiscard]] const auto& iriOrLiteral() const { return iriOrLiteral_; }
  [[nodiscard]] auto& iriOrLiteral() { return iriOrLiteral_; }
  // Return true if this word is a blank node, see the free `isBlankNode`
  // function above.
  bool isBlankNode(const ad_utility::RegexSet& blankNodeIriRegexes) const {
    return ::isBlankNode(iriOrLiteral_, blankNodeIriRegexes);
  }

  AD_SERIALIZE_FRIEND_FUNCTION(TripleComponentWithIndex) {
    serializer | arg.iriOrLiteral_;
    serializer | arg.isExternal_;
    serializer | arg.index_;
  }
};

// A `TripleComponent` together with the information, whether it should be part
// of the external vocabulary.
struct PossiblyExternalizedTripleComponent {
  PossiblyExternalizedTripleComponent(TripleComponent tripleComponent,
                                      bool isExternal = false)
      : tripleComponent_{std::move(tripleComponent)}, isExternal_{isExternal} {}
  PossiblyExternalizedTripleComponent() = default;
  TripleComponent tripleComponent_;
  bool isExternal_ = false;

  AD_SERIALIZE_FRIEND_FUNCTION(PossiblyExternalizedTripleComponent) {
    serializer | arg.tripleComponent_;
    serializer | arg.isExternal_;
  }
};
using Triple =
    std::array<PossiblyExternalizedTripleComponent, NumColumnsIndexBuilding>;

// The index of a word within a partial vocabulary and the corresponding bool
// that indicates if it belongs to the external vocabulary.
// The `isExternal` bool is encoded in the most significant bit, so that both
// fit into a single 64-bit integer. For the `FoldedValueId`, this bit is one of
// the datatype bits, for the `SplitLayoutId` it is the highest bit of the
// payload.
class PartialVocabIndexWithExternalFlag {
  uint64_t encodedIndex_;

 public:
  PartialVocabIndexWithExternalFlag(uint64_t index, bool isExternal)
      : encodedIndex_{(uint64_t(isExternal) << 63) | index} {
    // The `index` must not collide with the `isExternal` bit. For the
    // `FoldedValueId`, it must not reach the datatype bits
    // (`ValueId::maxIndex`), for the `SplitLayoutId` it must not use the
    // highest bit of the payload.
    AD_EXPENSIVE_CHECK(index <= std::min<uint64_t>(ValueId::maxIndex,
                                                   (uint64_t{1} << 63) - 1));
  }

  PartialVocabIndexWithExternalFlag() = default;

  // Access the original values.
  uint64_t index() const { return encodedIndex_ & (uint64_t(-1) >> 1); }
  bool isExternal() const { return (encodedIndex_ >> 63) != 0; }
};

// During the first phase of the index building, we use hash maps from entries
// in the partial vocabulary to their `PartialVocabIndexWithExternalFlag` (see
// above). The hash map only stores `string_view`s as keys, so that we can
// deallocate all strings from a single batch of triples at once as soon as we
// have finished processing them.

// The type of the hash map. The maps are cleared and reused between partial
// vocabularies (see `ItemMapAndBuffer::clear`), so no caching allocator is
// needed.
using ItemMap =
    ad_utility::HashMap<std::string_view, PartialVocabIndexWithExternalFlag>;

// An entry of an `ItemVec` (see below): a word of a partial vocabulary with
// its index and external flag.
struct ItemVecEntry {
  ItemVecEntry() = default;
  ItemVecEntry(std::string_view word,
               PartialVocabIndexWithExternalFlag indexAndFlag)
      : word_{word}, indexAndFlag_{indexAndFlag} {}
  // The word (a view into the buffer of the partial vocabulary).
  std::string_view word_;
  // The index of the word in the partial vocabulary and its external flag,
  // see `PartialVocabIndexWithExternalFlag`.
  PartialVocabIndexWithExternalFlag indexAndFlag_;
};

// A vector that stores the same values as the hash map.
using ItemVec = std::vector<ItemVecEntry>;

// A buffer that very efficiently handles a set of strings that is deallocated
// at once when the buffer goes out of scope or `clear` is called.
class MonotonicBuffer {
  std::unique_ptr<ql::pmr::monotonic_buffer_resource> buffer_ =
      std::make_unique<ql::pmr::monotonic_buffer_resource>();
  std::unique_ptr<ql::pmr::polymorphic_allocator<char>> charAllocator_ =
      std::make_unique<ql::pmr::polymorphic_allocator<char>>(buffer_.get());

 public:
  // Access to the underlying allocator.
  ql::pmr::polymorphic_allocator<char>& charAllocator() {
    return *charAllocator_;
  }
  // Append a string to the buffer and return a `string_view` that points into
  // the buffer.
  std::string_view addString(std::string_view input) {
    auto ptr = charAllocator_->allocate(input.size());
    std::copy(input.begin(), input.end(), ptr);
    return {ptr, input.size()};
  }

  // Deallocate all the strings at once and make the buffer reusable. All the
  // `string_view`s that `addString` has returned dangle afterwards.
  void clear() { buffer_->release(); }
};

// The hash map (which only stores pointers) together with the `MonotonicBuffer`
// that manages the actual strings. Neither copyable nor movable: the
// `string_view` keys of `map_` point into `buffer_`, and each task chain of the
// first pass reuses a single instance via `clear` (see
// `PartialVocabularyBuilder.h`).
struct ItemMapAndBuffer : public ad_utility::NoCopyNoMove {
  ItemMap map_;
  MonotonicBuffer buffer_;

  // Remove all the entries and deallocate all the strings, but keep the hash
  // map's memory for the next partial vocabulary.
  //
  // NOTE: `clear()` keeps the table of the hash map for all the
  // implementations that `ItemMap` can have (the Boost containers, and the
  // `std` containers of libstdc++ and libc++), see the test
  // `HashContainersWithAllocator.clearKeepsTable`. This is not the case for
  // the Abseil containers.
  void clear() {
    map_.clear();
    buffer_.clear();
  }
};

// A hash map that assigns a unique ID for each of a set of strings. The IDs
// are assigned in an adjacent range starting from a configurable minimum ID.
// That way multiple maps can be used with non overlapping ranges.
//
// The `alignas` ensures that different instances of `ItemMapManager` used in
// different threads do not share a cache line (avoid "false sharing").
struct alignas(256) ItemMapManager {
  // Member variables.
  ItemMapAndBuffer map_;
  ad_utility::HashMap<Id, Id> specialIdMapping_;
  uint64_t minId_;
  const TripleComponentComparator* comparator_;

  // Construct with given minimum ID.
  explicit ItemMapManager(uint64_t minId, const TripleComponentComparator* cmp)
      : minId_(minId), comparator_(cmp) {
    addSpecialIds();
  }

  // Reset to the state right after construction, but keep the hash map's memory
  // (see `ItemMapAndBuffer::clear`). All the `string_view`s into this manager
  // (in particular those of a previously created `ItemVec`) dangle afterwards.
  void clear() {
    map_.clear();
    specialIdMapping_.clear();
    addSpecialIds();
  }

  // For a given `PossiblyExternalizedTripleComponent`, if we have seen it
  // before, return its assigned ID. Else assign it the next free ID, store it,
  // and return it.
  Id getId(const PossiblyExternalizedTripleComponent& key) {
    if (key.tripleComponent_.isId()) {
      auto id = key.tripleComponent_.getId();
      if (id.getDatatype() != Datatype::Undefined) {
        return id;
      } else {
        // The only IDs with `Undefined` types ca be the `specialIds`.
        return specialIdMapping_.at(id);
      }
    }
    auto& map = map_.map_;
    auto& buffer = map_.buffer_;
    // The view always exists here: all values that are directly encoded into
    // an `Id` were handled above, so `key` is a literal, an IRI, or a blank
    // node string.
    auto repr = toRdfLiteralView(key.tripleComponent_).value();
    auto it = map.find(repr);
    if (it == map.end()) {
      uint64_t res = map.size() + minId_;
      // We have to first add the string to the buffer, otherwise we don't have
      // a persistent `string_view` to add to the `map`.
      auto keyView = buffer.addString(repr);
      map.try_emplace(keyView,
                      PartialVocabIndexWithExternalFlag{res, key.isExternal_});
      return Id::makeFromVocabIndex(VocabIndex::make(res));
    } else {
      return Id::makeFromVocabIndex(VocabIndex::make(it->second.index()));
    }
  }

  // Like `getId` but for all components of a triple at once.
  std::array<Id, NumColumnsIndexBuilding> getId(const Triple& t) {
    return std::apply(
        [this](const auto&... els) { return std::array{getId(els)...}; }, t);
  }

 private:
  // Precompute the mapping from the `specialIds` to their normal IDs in the
  // vocabulary. This makes resolving such IRIs much cheaper. Every partial
  // vocabulary has to contain them.
  void addSpecialIds() {
    for (const auto& [specialIri, specialId] : qlever::specialIds()) {
      auto iriref = TripleComponent::Iri::fromIriref(specialIri);
      auto key = PossiblyExternalizedTripleComponent{std::move(iriref), false};
      specialIdMapping_[specialId] = getId(key);
    }
  }
};

// A triple together with the language tag of its object (if any). If the object
// is a text literal, and the option to add `ql:has-word` triples is enabled,
// also store each word in the literal together with its term frequency.
struct ProcessedTriple {
  Triple triple_;
  std::string langtag_;
  ad_utility::HashMap<std::string, size_t> wordFrequencies_;
  // The subject, predicate, and object of the triple term if the input triple
  // was `<reifier> rdf:reifies <<( s p o )>>`. In that case, the object of
  // `triple_` is the `TRIPLE_TERM_SCRATCH_MARKER` (see `appendReificationRows`
  // below).
  std::optional<std::array<PossiblyExternalizedTripleComponent, 3>>
      tripleTermComponents_;
};

// The Ids of a triple, once its string components have been mapped via an
// `ItemMapManager`. NOTE: Deliberately not named `IdTriple`, which is a class
// with a similar purpose defined in `global/IdTriple.h`.
using IdRow = std::array<Id, NumColumnsIndexBuilding>;

// RDF 1.2 reification, experimental storage (queries have to spell out the
// extra hop via the `ql:tt-*` predicates).
//
// An input triple `<r> rdf:reifies <<( <s> <p> <o> )>>` in graph `g` is
// stored as four ordinary triples, all in graph `g`:
//
//   <r> rdf:reifies   T     (normal triple, in all permutations)
//   T   ql:tt-subject   <s> (internal triple, only in internal PSO and POS)
//   T   ql:tt-predicate <p> (internal triple)
//   T   ql:tt-object    <o> (internal triple)
//
// The triple-term node `T` is a blank node (`BlankNodeIndex`) that identifies
// the triple term `<s> <p> <o>`: all reifiers of the same triple term share
// `T`, also across batches and graphs, and a reifier of several triple terms
// has one `rdf:reifies` triple per term, so both directions of the
// many-to-many relation survive. The contained triple `<s> <p> <o>` is not
// asserted. `T` is assigned in three steps, because a numeric ID for the
// triple term requires the global IDs of its components, which only exist
// after the merge of the partial vocabularies:
//
// 1. Parsing (`IndexImpl::processTriple` and `appendReificationRows` below):
//    each occurrence becomes three adjacent rows with local IDs, marked by
//    `TRIPLE_TERM_SCRATCH_MARKER`:
//      {<s>, <p>, <o>, M}                                  (the components)
//      {ql:tt-subject, ql:tt-predicate, ql:tt-object, M}   (their predicates)
//      {<r>, rdf:reifies, M, g}                            (the link)
//    The rows of a batch are written and read back in order, so the three
//    rows stay adjacent until step 2. The second row is needed because the
//    global IDs of the `ql:tt-*` predicates are otherwise unknown after the
//    merge (they are not special IDs, which every vocabulary contains). These
//    scratch rows are not counted as created triples (see
//    `BuildPartialVocabulariesResult::numReificationTriples_`).
// 2. Conversion to global IDs (`IndexImpl::convertPartialToGlobalIds`): the
//    three rows are replaced by one occurrence record {<s>, <p>, <o>, g, <r>}
//    that goes to an external sorter. They never reach a permutation.
// 3. Numbering (`ConversionOutput::numberTripleTerms` in `IndexImpl.cpp`):
//    the sorted records are grouped by `(<s>, <p>, <o>)`, each group gets the
//    next blank-node index of the `VocabularyMetaData` (after those of the
//    input's blank nodes, and before the allocation start for updates), and
//    the four triples above are produced with that ID: one `rdf:reifies`
//    triple per record, and three component triples per distinct triple term
//    and graph. Identical rows (duplicate input statements) are removed when
//    the permutations are written.
//
// Marks the scratch rows of step 1 in the graph column (and the object column
// of the link). A graph is an IRI or a blank node and hence never a `Bool`.
inline constexpr Id TRIPLE_TERM_SCRATCH_MARKER = Id::makeFromBool(true);
inline constexpr size_t NUM_SCRATCH_ROWS_PER_REIFICATION = 3;

// Append the three scratch rows of step 1 above for the triple `processed`,
// which must have `tripleTermComponents_`, to `result`.
inline void appendReificationRows(const ProcessedTriple& processed,
                                  ItemMapManager& map,
                                  std::vector<IdRow>& result) {
  AD_CORRECTNESS_CHECK(processed.tripleTermComponents_.has_value());
  const auto& components = processed.tripleTermComponents_.value();
  auto predicateId = [&map](std::string_view iri) {
    return map.getId(
        TripleComponent{ad_utility::triple_component::Iri::fromIriref(iri)});
  };
  IdRow link = map.getId(processed.triple_);
  AD_CORRECTNESS_CHECK(link[2] == TRIPLE_TERM_SCRATCH_MARKER);
  AD_CORRECTNESS_CHECK(link[ADDITIONAL_COLUMN_GRAPH_ID].getDatatype() !=
                       Datatype::Bool);
  result.push_back(IdRow{map.getId(components[0]), map.getId(components[1]),
                         map.getId(components[2]), TRIPLE_TERM_SCRATCH_MARKER});
  result.push_back(IdRow{predicateId(TRIPLE_TERM_SUBJECT_PREDICATE),
                         predicateId(TRIPLE_TERM_PREDICATE_PREDICATE),
                         predicateId(TRIPLE_TERM_OBJECT_PREDICATE),
                         TRIPLE_TERM_SCRATCH_MARKER});
  result.push_back(link);
}

// Perform the String -> Id step of the Index building pipeline for a single
// triple.
//
// Append the `IdRow`s for `triple` to `result`, that is the Ids for the triple
// itself plus the Ids of the extra internal triples (for the language filter
// implementation and for the text index) that it gives rise to. All Ids are
// assigned according to `map`. Increase `numHasWordTriples` by the number of
// `ql:has-word` triples that were added.
template <typename IndexPtr, typename Triple>
QL_CONCEPT_OR_NOTHING(requires ad_utility::Rvalue<Triple>)
void mapTripleToIds(Triple&& triple, ItemMapManager& map, IndexPtr* index,
                    std::vector<IdRow>& result, size_t& numHasWordTriples) {
  // Process the given triple.
  ProcessedTriple lt = index->processTriple(AD_FWD(triple));

  // An RDF 1.2 reification has neither a language tag nor words (its object
  // is a triple term), so its scratch rows are all there is to add.
  if (lt.tripleTermComponents_.has_value()) {
    appendReificationRows(lt, map, result);
    return;
  }

  // First, process the original triple.
  IdRow spoIds = map.getId(lt.triple_);
  result.push_back(spoIds);
  static_assert(NumColumnsIndexBuilding == 4,
                " The following lines probably have to be changed when "
                "the number of payload columns changes");
  auto tripleGraphId = spoIds[ADDITIONAL_COLUMN_GRAPH_ID];

  // Second, if there is a language tag, add the corresponding two internal
  // triples. Give them the same graph ID as the original triple; that way,
  // our language filter optimizations also work with named graphs.
  //
  // NOTE: There is similar code in `DeltaTriples::makeInternalTriples`
  // for adding these internal triples for update triples. If you change
  // this code, you probably also have to change that one. This should
  // eventually be refactored, so that this code duplication is avoided.
  if (!lt.langtag_.empty()) {
    // Get the `Id` for the language tag, e.g., `@en`.
    auto langTagId = map.getId(
        TripleComponent{TripleComponent::Iri::fromLangtag(lt.langtag_)});
    // Get the `Id` for the special predicate, e.g., `@en@rdfs:label`.
    const auto& iri = lt.triple_[1].tripleComponent_.getIri();
    auto langTaggedPredId =
        map.getId(TripleComponent{iri.withLanguageTag(lt.langtag_)});
    // Add the internal triple `<subject> @language@<predicate> <object>`.
    result.push_back(
        IdRow{spoIds[0], langTaggedPredId, spoIds[2], tripleGraphId});
    // Add the internal triple `<object> ql:langtag <@language>`.
    result.push_back(IdRow{
        spoIds[2],
        map.getId(TripleComponent{
            ad_utility::triple_component::Iri::fromIriref(LANGUAGE_PREDICATE)}),
        langTagId, tripleGraphId});
  }

  // Third, if applicable, add a `ql:has-word` triple for each distinct word
  // in the literal. We abuse the graph ID field to store the term
  // frequency of the word in the literal.
  //
  // NOTE: There is similar code in `DeltaTriples::makeInternalTriples`
  // for adding these internal triples for update triples. If you change
  // this code, you probably also have to change that one. This should
  // eventually be refactored, so that this code duplication is avoided.
  if (!lt.wordFrequencies_.empty()) {
    auto hasWordPredId = map.getId(TripleComponent{
        ad_utility::triple_component::Iri::fromIriref(HAS_WORD_PREDICATE)});
    for (const auto& [word, termFrequency] : lt.wordFrequencies_) {
      // Add the internal triple `<literal> ql:has-word "word"`.
      auto wordId = map.getId(TripleComponent{
          ad_utility::triple_component::Literal::literalWithoutQuotes(word)});
      result.push_back(
          IdRow{spoIds[2], hasWordPredId, wordId,
                Id::makeFromInt(static_cast<int64_t>(termFrequency))});
    }
    // Update the counter for the number of `ql:has-word` triples.
    numHasWordTriples += lt.wordFrequencies_.size();
  }
}

// Return type of `IndexImpl::buildPartialVocabularies`.
struct BuildPartialVocabulariesResult {
  // The number of partial vocabularies that were written. Each partial
  // vocabulary has exactly one file with the ID triples that were mapped using
  // it (see `unsortedTriplesFilename`), so the partial vocabulary with index
  // `i` and the triples in the file with index `i` always belong together. The
  // workers that write those pairs work completely independently of each
  // other; they only share the counter for the indices.
  size_t numPartialVocabularies_ = 0;
  // The total number of triples that were written, without the scratch rows
  // of the RDF 1.2 reifications. Only used for logging.
  size_t numTriples_ = 0;
  // The number of input triples `<r> rdf:reifies <<( <s> <p> <o> )>>`, each of
  // which was written as `NUM_SCRATCH_ROWS_PER_REIFICATION` scratch rows (see
  // `appendReificationRows`). Their triples are only created after the
  // vocabulary merge, and they need an additional external sorter then.
  size_t numReificationTriples_ = 0;
};

#endif  // QLEVER_SRC_INDEX_INDEXBUILDERTYPES_H
