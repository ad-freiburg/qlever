// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2024 - 2025 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>, UFR
// 2024 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "index/DeltaTriples.h"

#include <absl/cleanup/cleanup.h>

#include "Permutation.h"
#include "backports/algorithm.h"
#include "backports/filesystem.h"
#include "index/ExportIds.h"
#include "index/Index.h"
#include "index/IndexImpl.h"
#include "index/IndexRebuilder.h"
#include "index/LocatedTriples.h"
#include "index/TripleComponentConversions.h"
#include "util/ChunkedForLoop.h"
#include "util/FilesystemHelpers.h"
#include "util/serializer/TripleSerializer.h"

// ____________________________________________________________________________
template <bool isInternal>
const LocatedTriplesPerBlock&
LocatedTriplesState::getLocatedTriplesForPermutation(
    Permutation::Enum permutation) const {
  if constexpr (isInternal) {
    AD_CONTRACT_CHECK(permutation == Permutation::PSO ||
                      permutation == Permutation::POS);
  }
  return getLocatedTriples<isInternal>().at(static_cast<int>(permutation));
}

template const LocatedTriplesPerBlock&
LocatedTriplesState::getLocatedTriplesForPermutation<true>(
    Permutation::Enum permutation) const;
template const LocatedTriplesPerBlock&
LocatedTriplesState::getLocatedTriplesForPermutation<false>(
    Permutation::Enum permutation) const;

// ____________________________________________________________________________
template <bool isInternal>
LocatedTriplesPerBlock& LocatedTriplesState::getLocatedTriplesForPermutation(
    Permutation::Enum permutation) {
  return const_cast<LocatedTriplesPerBlock&>(
      std::as_const(*this).getLocatedTriplesForPermutation<isInternal>(
          permutation));
}

template LocatedTriplesPerBlock&
LocatedTriplesState::getLocatedTriplesForPermutation<true>(
    Permutation::Enum permutation);
template LocatedTriplesPerBlock&
LocatedTriplesState::getLocatedTriplesForPermutation<false>(
    Permutation::Enum permutation);

// ____________________________________________________________________________
template <bool isInternal>
LocatedTriplesPerBlockAllPermutations<isInternal>&
LocatedTriplesState::getLocatedTriples() {
  return const_cast<LocatedTriplesPerBlockAllPermutations<isInternal>&>(
      std::as_const(*this).getLocatedTriples<isInternal>());
}

// ____________________________________________________________________________
template <bool isInternal>
const LocatedTriplesPerBlockAllPermutations<isInternal>&
LocatedTriplesState::getLocatedTriples() const {
  if constexpr (isInternal) {
    return internalLocatedTriplesPerBlock_;
  } else {
    return locatedTriplesPerBlock_;
  }
}

// ____________________________________________________________________________
void DeltaTriples::clear() {
  auto clearImpl = [this](auto& state, auto& locatedTriples, bool isInternal) {
    for (bool insertedOrDeleted : {true, false}) {
      auto& set =
          insertedOrDeleted ? state.triplesInserted_ : state.triplesDeleted_;
      if (undoLog_.has_value()) {
        recordInUndoLog(isInternal, insertedOrDeleted, false,
                        Triples(set.begin(), set.end()));
      }
      set.clear();
    }
    ql::ranges::for_each(locatedTriples, &LocatedTriplesPerBlock::clear);
  };
  clearImpl(triplesSetsNormal_, locatedTriples_->getLocatedTriples<false>(),
            false);
  clearImpl(triplesSetsInternal_, locatedTriples_->getLocatedTriples<true>(),
            true);
  // Update the index of the located triples to mark that they have changed.
  locatedTriples_->index_++;
}

// ____________________________________________________________________________
template <typename IsInternal>
void DeltaTriples::eraseTriplesInPermutation(
    Permutation::Enum permutation, ql::span<const IdTriple<0>> triples,
    IsInternal isInternal,
    ad_utility::SharedCancellationHandle cancellationHandle) {
  // The requested `Permutation` and `LocatedTriplesPerBlock` for that
  // permutation from which the triples are erased.
  const auto& perm = index_.getPermutation(permutation);
  LocatedTriplesPerBlock& lts =
      locatedTriples_->getLocatedTriplesForPermutation<isInternal>(permutation);
  // Determine the `blockIndex` for each of the `triples` which is required for
  // deletion.
  // Note: The value for `insertOrDelete` is never used, because the `erase`
  // interface erases all matching triples, independent of that flag. We still
  // need to pass a value for it though as the erase API reuses the
  // `LocatedTriple` type which always needs this flag.
  static constexpr bool insertOrDeleteDummyValue = false;
  auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
      triples, perm.metaData().blockData(), perm.keyOrder(),
      insertOrDeleteDummyValue, cancellationHandle);
  // `LocatedTriplesPerBlock::erase` requires a sorted input.
  ql::ranges::sort(locatedTriples, {}, &LocatedTriple::triple_);
  lts.erase(locatedTriples);
}

// ____________________________________________________________________________
nlohmann::json DeltaTriples::vacuum(
    ad_utility::SharedCancellationHandle cancellationHandle) {
  // When the cancellation handle stops the execution this results in the state
  // that only a part of the triples have been vacuumed, which is valid.
  using namespace ad_utility::use_value_identity;

  // Remove the `triples` from all the permutations and from the given set of
  // triples (`insertedOrDeleted` says which of the two sets it is).
  auto removeFromAllPermutations =
      [this](const std::vector<IdTriple<0>>& triples, auto& triplesToHandlesMap,
             auto isInternal, bool insertedOrDeleted) {
        if (undoLog_.has_value()) {
          recordInUndoLog(isInternal.value, insertedOrDeleted, false, triples);
        }
        // This operation must not be interrupted so we ignore the
        // CancellationHandle.
        auto cancellationHandle =
            std::make_shared<ad_utility::CancellationHandle<>>();
        // Erase located triples
        for (auto permutation : index_.loadedPermutations<isInternal>()) {
          eraseTriplesInPermutation(permutation, triples, isInternal,
                                    cancellationHandle);
        }

        // Remove from handles map.
        for (const auto& triple : triples) {
          AD_CORRECTNESS_CHECK(triplesToHandlesMap.erase(triple) == 1);
        }
      };
  auto identifyTriplesToVacuum = [this, &cancellationHandle,
                                  &removeFromAllPermutations](auto isInternal) {
    auto perm = Permutation::PSO;
    auto& basePerm = index_.getPermutation(perm);
    const auto& actualPerm =
        isInternal ? basePerm.internalPermutation() : basePerm;
    const auto& ltpb =
        locatedTriples_->getLocatedTriplesForPermutation<isInternal>(perm);
    auto [deletions, insertions, stats] =
        ltpb.identifyTriplesToVacuum(actualPerm, cancellationHandle);
    return std::make_pair(
        [isInternal, this, &removeFromAllPermutations,
         deletions = std::move(deletions),
         insertions = std::move(insertions)]() {
          auto& state = getState<isInternal.value>();
          removeFromAllPermutations(deletions, state.triplesDeleted_,
                                    isInternal, false);
          removeFromAllPermutations(insertions, state.triplesInserted_,
                                    isInternal, true);
        },
        stats);
  };

  nlohmann::json result = nlohmann::json::object();
  auto [removeExternal, externalStats] = identifyTriplesToVacuum(vi<false>);
  auto [removeInternal, internalStats] = identifyTriplesToVacuum(vi<true>);

  // For a consistent state this block must be executed fully.
  // CancellationHandle's must be ignored inside this block.
  {
    removeExternal();
    result["external"] = externalStats;

    removeInternal();
    result["internal"] = internalStats;
  }

  return result;
}

// ____________________________________________________________________________
template <bool isInternal>
DeltaTriples::TriplesSets<isInternal>& DeltaTriples::getState() {
  if constexpr (isInternal) {
    return triplesSetsInternal_;
  } else {
    return triplesSetsNormal_;
  }
}

// ____________________________________________________________________________
template <bool isInternal>
void DeltaTriples::locateAndAddTriples(CancellationHandle cancellationHandle,
                                       ql::span<const IdTriple<0>> triples,
                                       bool insertOrDelete,
                                       ad_utility::timer::TimeTracer& tracer) {
  auto& lt = locatedTriples_->getLocatedTriples<isInternal>();
  // The triples are only located in the permutations that are loaded.
  for (auto permutation : index_.loadedPermutations<isInternal>()) {
    tracer.beginTrace(std::string{Permutation::toString(permutation)});
    tracer.beginTrace("locateTriples");
    auto& basePerm = index_.getPermutation(permutation);
    auto& perm = isInternal ? basePerm.internalPermutation() : basePerm;
    auto locatedTriples = LocatedTriple::locateTriplesInPermutation(
        triples, perm.metaData().blockData(), perm.keyOrder(), insertOrDelete,
        cancellationHandle);
    cancellationHandle->throwIfCancelled();
    tracer.endTrace("locateTriples");
    tracer.beginTrace("addToLocatedTriples");
    lt[static_cast<size_t>(permutation)].add(locatedTriples, tracer);
    cancellationHandle->throwIfCancelled();
    tracer.endTrace("addToLocatedTriples");
    tracer.endTrace(Permutation::toString(permutation));
  }
}

// ____________________________________________________________________________
DeltaTriplesCount DeltaTriples::getCounts() const {
  return {numInserted(), numDeleted()};
}

// _____________________________________________________________________________
DeltaTriples::Triples DeltaTriples::makeInternalTriples(const Triples& triples,
                                                        bool insertion) {
  // NOTE: If this logic is ever changed, you need to also change the code
  // in `IndexBuilderTypes.h`, the function `mapTripleToIds` specifically,
  // which adds the same extra triples for language tags and `ql:has-word` to
  // the internal triples on the initial index build.
  Triples internalTriples;

  // Initialize the predicate ids on first use (`ql:has-word` only if the index
  // has `ql:has-word` triples).
  if (languagePredicate_.isUndefined()) {
    languagePredicate_ = toValueId(
        TripleComponent{
            ad_utility::triple_component::Iri::fromIriref(LANGUAGE_PREDICATE)},
        index_, localVocab_);
  }
  if (index_.addHasWordTriples() && hasWordPredicate_.isUndefined()) {
    hasWordPredicate_ = toValueId(
        TripleComponent{
            ad_utility::triple_component::Iri::fromIriref(HAS_WORD_PREDICATE)},
        index_, localVocab_);
  }

  // The objects for which the `ql:langtag` and the `ql:has-word` triples have
  // already been added (separately, because the latter depend on the
  // predicate, see below).
  ad_utility::HashSet<Id> addedObjects;
  ad_utility::HashSet<Id> addedHasWordObjects;
  for (const auto& triple : triples) {
    const auto& ids = triple.ids();
    Id objectId = ids.at(2);
    auto optionalLiteralOrIri =
        ql::exportIds::idToLiteralOrIri(index_, objectId, localVocab_, true);
    if (!optionalLiteralOrIri.has_value() ||
        !optionalLiteralOrIri.value().isLiteral()) {
      continue;
    }
    const auto& literal = optionalLiteralOrIri.value().getLiteral();

    // Return the predicate of the triple as an IRI, or `std::nullopt` if it is
    // not an IRI (an update can bind a variable in the predicate position to
    // any value). Cached, because there are typically few distinct predicates.
    auto getPredicate =
        [this,
         &ids]() -> const std::optional<ad_utility::triple_component::Iri>& {
      return predicateCache_.getOrCompute(
          ids.at(1).getBits(),
          [this](
              Id::T bits) -> std::optional<ad_utility::triple_component::Iri> {
            auto optionalPredicate = ql::exportIds::idToLiteralOrIri(
                index_, Id::fromBits(bits), localVocab_, true);
            if (!optionalPredicate.has_value() ||
                !optionalPredicate.value().isIri()) {
              return std::nullopt;
            }
            return std::move(optionalPredicate.value().getIri());
          });
    };

    // The `ql:has-word` triples and the `ql:langtag` triple of a literal do not
    // depend on the subject of the triple in which the literal occurs. Because
    // we don't track the exact counts of existing objects, we just
    // conservatively add these internal triples once per object on insertion,
    // and never remove them.
    //
    // NOTE 1: This is inefficient, but harmless for queries that join these
    // internal triples with a regular index scan. A query that uses only the
    // `ql:has-word` triples (like `?l ql:has-word "word"`) also returns a
    // literal that no longer occurs in any triple.
    //
    // NOTE 2: As in the index builder, the `ql:has-word` triples are only added
    // if the predicate is one of the `--has-word-restrict-predicates` (or none
    // are set). A predicate that is not an IRI is never one of them.
    if (insertion && index_.addHasWordTriples() &&
        index_.hasWordTriplesForPredicate([&getPredicate]() {
          const auto& predicate = getPredicate();
          return predicate.has_value() ? predicate->toStringRepresentation()
                                       : std::string{};
        }) &&
        addedHasWordObjects.insert(objectId).second) {
      addHasWordTriples(objectId, literal, internalTriples);
    }

    // The language filter triples are only added for a literal with a language
    // tag and a predicate that is an IRI.
    if (!literal.hasLanguageTag()) {
      continue;
    }
    const auto& predicate = getPredicate();
    if (!predicate.has_value()) {
      continue;
    }

    // Extra triple `<subject> @language@<predicate> "object"@language`.
    auto langtag = literal.getLanguageTag();
    auto specialPredicate = predicate->withLanguageTag(langtag);
    Id specialId = toValueId(TripleComponent{std::move(specialPredicate)},
                             index_, localVocab_);
    internalTriples.push_back(
        IdTriple<0>{std::array{ids.at(0), specialId, objectId, ids.at(3)}});

    // Extra triple `"object"@language ql:langtag <@language>` (once per object
    // and only on insertion, see above).
    if (!insertion || !addedObjects.insert(objectId).second) {
      continue;
    }
    Id langtagId =
        languageTagCache_.getOrCompute(langtag, [this](const std::string& tag) {
          return toValueId(
              TripleComponent{
                  ad_utility::triple_component::Iri::fromLangtag(tag)},
              index_, localVocab_);
        });
    internalTriples.push_back(IdTriple<0>{
        std::array{objectId, languagePredicate_, langtagId, ids.at(3)}});
  }
  return internalTriples;
}

// _____________________________________________________________________________
void DeltaTriples::addHasWordTriples(
    Id literalId, const ad_utility::triple_component::Literal& literal,
    Triples& internalTriples) {
  // Add the triple `<literal> ql:has-word "word"` for each distinct word (with
  // the same normalization as in the index builder).
  for (const auto& [word, termFrequency] :
       index_.computeHasWordFrequencies(literal.getContent())) {
    Id wordId = wordCache_.getOrCompute(word, [this](const std::string& key) {
      return toValueId(
          TripleComponent{
              ad_utility::triple_component::Literal::literalWithoutQuotes(key)},
          index_, localVocab_);
    });
    internalTriples.push_back(IdTriple<0>{
        std::array{literalId, hasWordPredicate_, wordId,
                   Id::makeFromInt(static_cast<int64_t>(termFrequency))}});
  }
}

// ____________________________________________________________________________
template <bool insertOrDelete>
void DeltaTriples::modifyExternalAndInternalTriples(
    CancellationHandle cancellationHandle, Triples triples,
    ad_utility::timer::TimeTracer& tracer) {
  BlankNodeMap blankNodeMap;
  rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap, tracer);
  // The internal triples are made from the rewritten triples, so that they
  // contain the same `Id`s, in particular the same new blank nodes. Their
  // other `Id`s are already managed by the `localVocab_`.
  tracer.beginTrace("makeInternalTriples");
  auto internalTriples = makeInternalTriples(triples, insertOrDelete);
  tracer.endTrace("makeInternalTriples");
  tracer.beginTrace("externalPermutation");
  modifyTriplesImpl<false, insertOrDelete>(cancellationHandle,
                                           std::move(triples), tracer);
  tracer.endTrace("externalPermutation");
  tracer.beginTrace("internalPermutation");
  modifyTriplesImpl<true, insertOrDelete>(std::move(cancellationHandle),
                                          std::move(internalTriples), tracer);
  tracer.endTrace("internalPermutation");
}

// ____________________________________________________________________________
template <DeltaTriples::Consolidate consolidate>
void DeltaTriples::insertTriples(CancellationHandle cancellationHandle,
                                 Triples triples,
                                 ad_utility::timer::TimeTracer& tracer) {
  modifyExternalAndInternalTriples<true>(std::move(cancellationHandle),
                                         std::move(triples), tracer);
  // Update the index of the located triples to mark that they have changed.
  locatedTriples_->index_++;
  consolidateIfRequested<consolidate>(tracer);
}
template void DeltaTriples::insertTriples<DeltaTriples::Consolidate::Yes>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);
template void DeltaTriples::insertTriples<DeltaTriples::Consolidate::No>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);

// ____________________________________________________________________________
template <DeltaTriples::Consolidate consolidate>
void DeltaTriples::deleteTriples(CancellationHandle cancellationHandle,
                                 Triples triples,
                                 ad_utility::timer::TimeTracer& tracer) {
  modifyExternalAndInternalTriples<false>(std::move(cancellationHandle),
                                          std::move(triples), tracer);
  // Update the index of the located triples to mark that they have changed.
  locatedTriples_->index_++;
  consolidateIfRequested<consolidate>(tracer);
}
template void DeltaTriples::deleteTriples<DeltaTriples::Consolidate::Yes>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);
template void DeltaTriples::deleteTriples<DeltaTriples::Consolidate::No>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);

// ____________________________________________________________________________
template <DeltaTriples::Consolidate consolidate>
void DeltaTriples::insertInternalTriplesForTesting(
    CancellationHandle cancellationHandle, Triples triples,
    ad_utility::timer::TimeTracer& tracer) {
  BlankNodeMap blankNodeMap;
  rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap, tracer);
  modifyTriplesImpl<true, true>(std::move(cancellationHandle),
                                std::move(triples), tracer);
  consolidateIfRequested<consolidate>(tracer);
}
template void
DeltaTriples::insertInternalTriplesForTesting<DeltaTriples::Consolidate::Yes>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);
template void
DeltaTriples::insertInternalTriplesForTesting<DeltaTriples::Consolidate::No>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);

// ____________________________________________________________________________
template <DeltaTriples::Consolidate consolidate>
void DeltaTriples::deleteInternalTriplesForTesting(
    CancellationHandle cancellationHandle, Triples triples,
    ad_utility::timer::TimeTracer& tracer) {
  BlankNodeMap blankNodeMap;
  rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap, tracer);
  modifyTriplesImpl<true, false>(std::move(cancellationHandle),
                                 std::move(triples), tracer);
  consolidateIfRequested<consolidate>(tracer);
}
template void
DeltaTriples::deleteInternalTriplesForTesting<DeltaTriples::Consolidate::Yes>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);
template void
DeltaTriples::deleteInternalTriplesForTesting<DeltaTriples::Consolidate::No>(
    CancellationHandle, Triples, ad_utility::timer::TimeTracer&);

// ____________________________________________________________________________
void DeltaTriples::rewriteLocalVocabEntriesAndBlankNodes(
    Triples& triples, BlankNodeMap& blankNodeMap,
    ad_utility::timer::TimeTracer& tracer) {
  tracer.beginTrace("rewriteLocalVocabEntries");
  // For the given original blank node `id`, check if it has already been
  // mapped. If not, map it to a new blank node managed by the `localVocab_`
  // of this class. Either way, return the (already existing or newly created)
  // value.
  auto getLocalBlankNode = [this, &blankNodeMap](Id id) {
    AD_CORRECTNESS_CHECK(id.getDatatype() == Datatype::BlankNodeIndex);
    // The following code handles both cases (already mapped or not) with a
    // single lookup in the map. Note that the value of the `try_emplace` call
    // is irrelevant.
    auto [it, newElement] = blankNodeMap.try_emplace(id, Id::makeUndefined());
    if (newElement) {
      it->second = Id::makeFromBlankNodeIndex(
          localVocab_.getBlankNodeIndex(index_.getBlankNodeManager()));
    }
    return it->second;
  };

  // Return true iff `blankNodeIndex` is a blank node index from the original
  // index.
  auto isGlobalBlankNode = [minLocalBlankNode =
                                index_.getBlankNodeManager()->minIndex_](
                               BlankNodeIndex blankNodeIndex) {
    return blankNodeIndex.get() < minLocalBlankNode;
  };

  // Helper lambda that converts a single local vocab or blank node `id` as
  // described in the comment for this function. All other types are left
  // unchanged.
  auto convertId = [this, isGlobalBlankNode, &getLocalBlankNode](Id& id) {
    if (id.getDatatype() == Datatype::LocalVocabIndex) {
      // NOTE: `getIdAndAddIfNotContained` (not `getIndexAndAddIfNotContained`)
      // is essential here: storing a word that is already in the vocabulary of
      // the index would give the delta triples two different `Id`s for it, and
      // a later index rebuild would try to add it to the vocabulary again.
      id = localVocab_.getIdAndAddIfNotContained(*id.getLocalVocabIndex());
    } else if (id.getDatatype() == Datatype::BlankNodeIndex) {
      auto idx = id.getBlankNodeIndex();
      if (isGlobalBlankNode(idx) ||
          localVocab_.isBlankNodeIndexContained(idx)) {
        return;
      }
      id = getLocalBlankNode(id);
    }
  };

  // Convert all local vocab and blank node `Id`s in all `triples`.
  ql::ranges::for_each(triples, [&convertId](IdTriple<0>& triple) {
    ql::ranges::for_each(triple.ids(), convertId);
    ql::ranges::for_each(triple.payload(), convertId);
  });
  tracer.endTrace("rewriteLocalVocabEntries");
}

// ____________________________________________________________________________
template <bool isInternal, bool insertOrDelete>
void DeltaTriples::modifyTriplesImpl(CancellationHandle cancellationHandle,
                                     Triples triples,
                                     ad_utility::timer::TimeTracer& tracer) {
  AD_LOG_DEBUG << (insertOrDelete ? "Inserting" : "Deleting") << " "
               << triples.size() << (isInternal ? " internal" : "")
               << " triples (including idempotent triples)." << std::endl;
  auto [targetMap, inverseMap] = [this]() {
    auto& state = getState<isInternal>();
    if constexpr (insertOrDelete) {
      return std::tie(state.triplesInserted_, state.triplesDeleted_);
    } else {
      return std::tie(state.triplesDeleted_, state.triplesInserted_);
    }
  }();
  tracer.beginTrace("removeExistingTriples");
  ql::erase_if(triples, [&targetMap](const IdTriple<0>& triple) {
    return targetMap.contains(triple);
  });
  tracer.endTrace("removeExistingTriples");
  tracer.beginTrace("removeInverseTriples");
  // Remember the erased triples for the undo log (if one is active).
  Triples erasedTriples;
  ql::ranges::for_each(
      triples, [this, &inverseMap, &erasedTriples](const IdTriple<0>& triple) {
        // Note: if a triple does not exist, `erase` does nothing.
        if (inverseMap.erase(triple) == 1 && undoLog_.has_value()) {
          erasedTriples.push_back(triple);
        }
      });
  recordInUndoLog(isInternal, !insertOrDelete, false, std::move(erasedTriples));
  tracer.endTrace("removeInverseTriples");
  tracer.beginTrace("locatedAndAdd");

  locateAndAddTriples<isInternal>(std::move(cancellationHandle), triples,
                                  insertOrDelete, tracer);
  tracer.endTrace("locatedAndAdd");
  tracer.beginTrace("markTriples");

  targetMap.insert(triples.begin(), triples.end());
  recordInUndoLog(isInternal, insertOrDelete, true, std::move(triples));
  tracer.endTrace("markTriples");
}

// ____________________________________________________________________________
void DeltaTriples::startUndoLog() {
  AD_CONTRACT_CHECK(!undoLog_.has_value());
  undoLog_.emplace();
}

// ____________________________________________________________________________
void DeltaTriples::discardUndoLog() { undoLog_.reset(); }

// ____________________________________________________________________________
void DeltaTriples::recordInUndoLog(bool isInternal, bool insertedOrDeleted,
                                   bool addedOrErased, Triples triples) {
  if (undoLog_.has_value() && !triples.empty()) {
    undoLog_->push_back(TriplesSetChange{isInternal, insertedOrDeleted,
                                         addedOrErased, std::move(triples)});
  }
}

// ____________________________________________________________________________
void DeltaTriples::rollback(const LocatedTriplesState& stateBefore) {
  AD_CONTRACT_CHECK(undoLog_.has_value());

  // Undo the recorded changes to the sets of triples, the last change first.
  for (const TriplesSetChange& change : undoLog_.value() | ql::views::reverse) {
    auto undo = [&change](auto& state) {
      auto& set = change.insertedOrDeleted_ ? state.triplesInserted_
                                            : state.triplesDeleted_;
      if (change.addedOrErased_) {
        ql::ranges::for_each(
            change.triples_,
            [&set](const IdTriple<0>& triple) { set.erase(triple); });
      } else {
        set.insert(change.triples_.begin(), change.triples_.end());
      }
    };
    if (change.isInternal_) {
      undo(triplesSetsInternal_);
    } else {
      undo(triplesSetsNormal_);
    }
  }
  discardUndoLog();

  // Restore the located triples (a copy only copies pointers to the blocks).
  // This also undoes what an operation did before it failed halfway, for
  // example, because it was cancelled after adding its triples to some of the
  // permutations.
  //
  // NOTE: Copy first and then move, do not copy-assign. With Boost 1.83, the
  // copy assignment of an empty `unordered_flat_set` or `unordered_flat_map`
  // to one that has been used leaves the target in a state, where elements
  // that are inserted afterwards can be missing from an iteration.
  auto normal = stateBefore.locatedTriplesPerBlock_;
  auto internal = stateBefore.internalLocatedTriplesPerBlock_;
  locatedTriples_->locatedTriplesPerBlock_ = std::move(normal);
  locatedTriples_->internalLocatedTriplesPerBlock_ = std::move(internal);
  // Update the index of the located triples to mark that they have changed.
  locatedTriples_->index_++;
}

// ____________________________________________________________________________
LocatedTriplesSharedState DeltaTriples::getLocatedTriplesSharedStateCopy()
    const {
  // Create a copy of the `LocatedTriplesState` for use as a constant
  // snapshot. NOTE: `LocatedTriplesState` is an aggregate, and `make_shared`
  // initializes with parentheses, which only works for aggregates since C++20.
  // The explicit `LocatedTriplesState{...}` is therefore required for C++17.
  return LocatedTriplesSharedState{std::make_shared<LocatedTriplesState>(
      LocatedTriplesState{locatedTriples_->locatedTriplesPerBlock_,
                          locatedTriples_->internalLocatedTriplesPerBlock_,
                          localVocab_.getLifetimeExtender(),
                          locatedTriples_->index_, getCounts()})};
}

// ____________________________________________________________________________
LocatedTriplesSharedState DeltaTriples::getLocatedTriplesSharedStateReference()
    const {
  // Creating a `shared_ptr<const LocatedTriplesState>` from a
  // `shared_ptr<LocatedTriplesState>` is cheap.
  return LocatedTriplesSharedState{locatedTriples_};
}

// ____________________________________________________________________________
DeltaTriples::DeltaTriples(const Index& index)
    : DeltaTriples(index.getImpl()) {}

// ____________________________________________________________________________
DeltaTriples::DeltaTriples(const IndexImpl& index)
    : index_{index},
      // The delta triples are part of the state of the index, not of a query,
      // so they must not count toward the memory limit of the queries (which
      // the allocator of the index typically is).
      localVocab_{ad_utility::makeUnlimitedAllocator<Id>()} {}

// ____________________________________________________________________________
DeltaTriplesManager::DeltaTriplesManager(const IndexImpl& index)
    : deltaTriples_{index},
      currentLocatedTriplesSharedState_{
          deltaTriples_.wlock()->getLocatedTriplesSharedStateCopy()} {}

// _____________________________________________________________________________
template <typename ReturnType>
ReturnType DeltaTriplesManager::modify(
    const std::function<ReturnType(DeltaTriples&)>& function,
    bool writeToDiskAfterRequest, bool updateMetadataAfterRequest,
    ad_utility::timer::TimeTracer& tracer) {
  // While holding the lock for the underlying `DeltaTriples`, perform the
  // actual `function` (typically some combination of insert and delete
  // operations) and (while still holding the lock) update the
  // `currentLocatedTriplesSnapshot_`.
  tracer.beginTrace("acquiringDeltaTriplesWriteLock");
  return deltaTriples_.withWriteLock([this, &function, writeToDiskAfterRequest,
                                      updateMetadataAfterRequest,
                                      &tracer](DeltaTriples& deltaTriples) {
    auto updateSnapshot = [this, &deltaTriples] {
      auto newSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();
      currentLocatedTriplesSharedState_.withWriteLock(
          [&newSnapshot](auto& currentSnapshot) {
            currentSnapshot = std::move(newSnapshot);
          });
    };
    auto writeToDisk = [&deltaTriples, &tracer, writeToDiskAfterRequest]() {
      if (writeToDiskAfterRequest) {
        tracer.beginTrace("diskWriteback");
        deltaTriples.writeToDisk();
        tracer.endTrace("diskWriteback");
      }
    };
    auto updateMetadata = [&tracer, &deltaTriples,
                           updateMetadataAfterRequest]() {
      if (updateMetadataAfterRequest) {
        tracer.beginTrace("metadataUpdateForSnapshot");
        deltaTriples.updateAugmentedMetadata();
        tracer.endTrace("metadataUpdateForSnapshot");
      }
    };

    tracer.endTrace("acquiringDeltaTriplesWriteLock");

    // Apply `function`, update the metadata, and write to disk. If one of these
    // throws, roll back to the state before this call and rethrow. That state
    // is the one of the current snapshot (a call that does not throw ends with
    // updating the snapshot).
    auto applyOrRollback = [this, &function, &deltaTriples, &tracer,
                            &updateMetadata, &writeToDisk]() -> ReturnType {
      deltaTriples.startUndoLog();
      absl::Cleanup discardUndoLog{
          [&deltaTriples]() { deltaTriples.discardUndoLog(); }};
      auto afterFunction = [&tracer, &updateMetadata, &writeToDisk]() {
        tracer.endTrace("operations");
        updateMetadata();
        writeToDisk();
      };
      try {
        tracer.beginTrace("operations");
        if constexpr (std::is_void_v<ReturnType>) {
          function(deltaTriples);
          afterFunction();
        } else {
          ReturnType returnValue = function(deltaTriples);
          afterFunction();
          return returnValue;
        }
      } catch (...) {
        deltaTriples.rollback(**currentLocatedTriplesSharedState_.rlock());
        throw;
      }
    };

    // Update the snapshot only after everything that might be rolled back.
    auto updateSnapshotWithTrace = [&tracer, &updateSnapshot]() {
      tracer.beginTrace("snapshotCreation");
      updateSnapshot();
      tracer.endTrace("snapshotCreation");
    };
    if constexpr (std::is_void_v<ReturnType>) {
      applyOrRollback();
      updateSnapshotWithTrace();
    } else {
      ReturnType returnValue = applyOrRollback();
      updateSnapshotWithTrace();
      return returnValue;
    }
  });
}
// Explicit instantiations
#define INSTANTIATE_MODIFY(T)                             \
  template T DeltaTriplesManager::modify<T>(              \
      const std::function<T(DeltaTriples&)>&, bool, bool, \
      ad_utility::timer::TimeTracer&)
INSTANTIATE_MODIFY(void);
INSTANTIATE_MODIFY(UpdateMetadata);
INSTANTIATE_MODIFY(DeltaTriplesCount);
INSTANTIATE_MODIFY(nlohmann::json);
#undef INSTANTIATE_MODIFY

// _____________________________________________________________________________
void DeltaTriplesManager::clear() { modify<void>(&DeltaTriples::clear); }

// _____________________________________________________________________________
LocatedTriplesSharedState
DeltaTriplesManager::getCurrentLocatedTriplesSharedState() const {
  return *currentLocatedTriplesSharedState_.rlock();
}

// _____________________________________________________________________________
std::tuple<
    LocatedTriplesSharedState, std::vector<LocalVocabIndex>,
    std::vector<
        ad_utility::BlankNodeManager::LocalBlankNodeManager::OwnedBlocksEntry>>
DeltaTriplesManager::getCurrentLocatedTriplesSharedStateWithVocab() const {
  return deltaTriples_.withReadLock([this](const DeltaTriples& deltaTriples) {
    auto [indices, ownedBlocks] = deltaTriples.copyLocalVocab();
    return std::make_tuple(*currentLocatedTriplesSharedState_.rlock(),
                           std::move(indices), std::move(ownedBlocks));
  });
}

// _____________________________________________________________________________
void DeltaTriples::setOriginalMetadata(
    Permutation::Enum permutation,
    std::shared_ptr<const std::vector<CompressedBlockMetadata>> metadata,
    bool setInternalMetadata) {
  auto& locatedTriplesPerBlock =
      setInternalMetadata
          ? locatedTriples_->getLocatedTriplesForPermutation<true>(permutation)
          : locatedTriples_->getLocatedTriplesForPermutation<false>(
                permutation);
  locatedTriplesPerBlock.setOriginalMetadata(std::move(metadata));
}

// _____________________________________________________________________________
void DeltaTriples::consolidateAll() {
  auto consolidate = [](auto& lt) {
    ql::ranges::for_each(lt, &LocatedTriplesPerBlock::consolidateAllBlocks);
  };
  consolidate(locatedTriples_->getLocatedTriples<false>());
  consolidate(locatedTriples_->getLocatedTriples<true>());
}

// _____________________________________________________________________________
template <DeltaTriples::Consolidate consolidate>
void DeltaTriples::consolidateIfRequested(
    ad_utility::timer::TimeTracer& tracer) {
  if constexpr (consolidate == Consolidate::Yes) {
    tracer.beginTrace("consolidate");
    consolidateAll();
    tracer.endTrace("consolidate");
  }
}

// _____________________________________________________________________________
void DeltaTriples::updateAugmentedMetadata() {
  auto update = [](auto& lt) {
    ql::ranges::for_each(lt, &LocatedTriplesPerBlock::updateAugmentedMetadata);
  };
  update(locatedTriples_->getLocatedTriples<false>());
  update(locatedTriples_->getLocatedTriples<true>());
}

// _____________________________________________________________________________
void DeltaTriples::writeToDisk() const {
  if (!filenameForPersisting_.has_value()) {
    return;
  }
  // TODO<RobinTF> Currently this only writes non-internal delta triples to
  // disk. The internal triples will be regenerated when importing the rest
  // again. In the future we might to also want to explicitly store the
  // internal triples.
  auto toRange = [](const TriplesSets<false>::TriplesSet& map) {
    return map |
           ql::views::transform(
               [](const IdTriple<0>& triple) -> const std::array<Id, 4>& {
                 return triple.ids();
               }) |
           ql::views::join;
  };
  qlever::util::writeFileAtomically(
      filenameForPersisting_.value(),
      [this, &toRange](const ql::filesystem::path& temporaryPath) {
        ad_utility::serializeIds(
            temporaryPath, localVocab_,
            std::array{toRange(triplesSetsNormal_.triplesDeleted_),
                       toRange(triplesSetsNormal_.triplesInserted_)});
      });
}

// _____________________________________________________________________________
void DeltaTriples::readFromDisk() {
  if (!filenameForPersisting_.has_value()) {
    return;
  }
  AD_CONTRACT_CHECK(localVocab_.empty());
  auto [vocab, idRanges] = ad_utility::deserializeIds(
      filenameForPersisting_.value(), index_.getLocalVocabContext(),
      localVocab_.allocator());
  if (idRanges.empty()) {
    return;
  }
  AD_CORRECTNESS_CHECK(idRanges.size() == 2);
  auto toTriples = [](const std::vector<Id>& ids) {
    Triples triples;
    static_assert(Triples::value_type::PayloadSize == 0);
    constexpr size_t cols = Triples::value_type::NumCols;
    AD_CORRECTNESS_CHECK(ids.size() % cols == 0);
    triples.reserve(ids.size() / cols);
    for (size_t i = 0; i < ids.size(); i += cols) {
      triples.emplace_back(
          std::array{ids[i], ids[i + 1], ids[i + 2], ids[i + 3]});
    }
    // Sort the triples (`writeToDisk` writes them in the order of a hash set).
    // This is not needed for correctness, but locating and adding sorted
    // triples is significantly faster.
    ql::ranges::sort(triples);
    return triples;
  };
  auto cancellationHandle =
      std::make_shared<CancellationHandle::element_type>();
  insertTriples<Consolidate::No>(cancellationHandle, toTriples(idRanges.at(1)));
  deleteTriples<Consolidate::No>(cancellationHandle, toTriples(idRanges.at(0)));
  consolidateAll();
  AD_LOG_INFO << "Done, #inserted triples = " << idRanges.at(1).size()
              << ", #deleted triples = " << idRanges.at(0).size() << std::endl;
}

// _____________________________________________________________________________
void DeltaTriples::setPersists(std::optional<std::string> filename) {
  filenameForPersisting_ = std::move(filename);
}

// _____________________________________________________________________________
bool DeltaTriples::persists() const {
  return filenameForPersisting_.has_value();
}

// _____________________________________________________________________________
void DeltaTriplesManager::setFilenameForPersistentUpdates(std::string filename,
                                                          bool readFromDisk) {
  modify<void>(
      [&filename, readFromDisk](DeltaTriples& deltaTriples) {
        deltaTriples.setPersists(std::move(filename));
        if (readFromDisk) {
          deltaTriples.readFromDisk();
        }
      },
      false);
}

// _____________________________________________________________________________
bool DeltaTriplesManager::persists() const {
  return deltaTriples_.rlock()->persists();
}

// _____________________________________________________________________________
std::pair<
    std::vector<LocalVocabIndex>,
    std::vector<
        ad_utility::BlankNodeManager::LocalBlankNodeManager::OwnedBlocksEntry>>
DeltaTriples::copyLocalVocab() const {
  AD_CORRECTNESS_CHECK(localVocab_.otherSets().empty(),
                       "This function only copies from the primary word set.");
  std::vector<LocalVocabIndex> entries = ::ranges::to_vector(
      localVocab_.primaryWordSet() |
      ql::views::transform(
          [](const LocalVocabEntryView& entry) { return &entry; }));
  return std::make_pair(std::move(entries),
                        localVocab_.getOwnedLocalBlankNodeBlocks());
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// _____________________________________________________________________________
void DeltaTriples::addFromSnapshotDiff(
    const IndexImpl& oldIndex, const LocatedTriplesState& oldState,
    const LocatedTriplesState& newState,
    const qlever::indexRebuilder::IndexRebuildMapping& idMapping,
    CancellationHandle cancellationHandle,
    ad_utility::timer::TimeTracer& tracer) {
  tracer.beginTrace("computeLocatedTriplesDiff");
  auto difference = computeLocatedTriplesDiff(oldIndex, oldState, newState);
  difference.remapIds([this, &idMapping](Id& id) {
    remapId(idMapping, id, localVocab_, index_);
  });
  tracer.endTrace("computeLocatedTriplesDiff");
  tracer.beginTrace("insertDiffedTriples");
  // Unlike in `insertTriples`, the internal triples are not made from the
  // external triples here, but come from the old index, where they already
  // contain the same blank nodes as the external triples. To keep it that way,
  // all four sets of triples are rewritten with the same map.
  BlankNodeMap blankNodeMap;
  auto addTriples = [this, &cancellationHandle, &difference, &blankNodeMap,
                     &tracer](auto isInternal, auto insertOrDelete) {
    auto& triples = difference.triples<isInternal, insertOrDelete>();
    rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap, tracer);
    modifyTriplesImpl<isInternal, insertOrDelete>(cancellationHandle,
                                                  std::move(triples), tracer);
  };
  using namespace ad_utility::use_value_identity;
  addTriples(vi<false>, vi<true>);
  addTriples(vi<false>, vi<false>);
  addTriples(vi<true>, vi<true>);
  addTriples(vi<true>, vi<false>);
  tracer.endTrace("insertDiffedTriples");
  // The four calls above bypass `insertTriples`/`deleteTriples` and thus do
  // not consolidate. Consolidation is required before any read access, in
  // particular before the `updateAugmentedMetadata` that follows in
  // `DeltaTriplesManager::modify`.
  tracer.beginTrace("consolidate");
  consolidateAll();
  tracer.endTrace("consolidate");
  // Continue the index of `newState` (the snapshot of the old index), so that
  // the query cache never confuses results that were computed for the old
  // index with results for this one. This instance belongs to a freshly
  // rebuilt index, so its own index has never been increased beyond that.
  AD_CORRECTNESS_CHECK(newState.index_ >= locatedTriples_->index_);
  locatedTriples_->index_ = newState.index_ + 1;
}

// _____________________________________________________________________________
void DeltaTriples::remapId(
    const qlever::indexRebuilder::IndexRebuildMapping& idMapping, Id& id,
    LocalVocab& localVocab, const IndexImpl& index) {
  const auto& [insertionPositions, localVocabMapping, blankNodeBlocks,
               minBlankNodeIndex] = idMapping;
  auto type = id.getDatatype();
  if (type == Datatype::VocabIndex) {
    id = qlever::indexRebuilder::remapVocabId(id, insertionPositions);
  } else if (type == Datatype::LocalVocabIndex) {
    auto it = localVocabMapping.find(id.getBits());
    // If we have a mapping, this means that the new index used this to make a
    // vocab index out of it and we have to do the same.
    if (it != localVocabMapping.end()) {
      id = it->second;
    } else {
      // Without a mapping the id remains of type `LocalVocabIndex` (a word
      // first seen by updates after the rebuild snapshot was taken). It still
      // points to an entry that is anchored to the OLD index; in particular,
      // its lazily cached position refers to the old vocabulary. Insert a
      // *re-anchored* view of it (anchored to the new index, with an empty
      // position cache) into the local vocab, which copies its characters, and
      // rewrite the id, so that no entry of the new index references the old
      // index, which is destroyed after the swap.
      id = Id::makeFromLocalVocabIndex(localVocab.getIndexAndAddIfNotContained(
          id.getLocalVocabIndex()->reanchoredTo(index.getLocalVocabContext())));
    }
  } else if (type == Datatype::BlankNodeIndex) {
    auto value = qlever::indexRebuilder::tryRemapBlankNodeId(
        id, blankNodeBlocks, minBlankNodeIndex);
    // If we have a mapping for the given blank node index, this means that the
    // block was remapped by the index rebuild. We might potentially map blank
    // node indices that were added after the mapping was created, but still
    // fall into the same allocation blocks. This is not a problem, since any
    // blank node ids that get allocated outside the interval [0,
    // minBlankNodeIndex) will get remapped on insertion. If we don't have a
    // mapping this means we don't have a mapping and keep the value as-is so it
    // gets remapped when inserted into the delta triples.
    if (value.has_value()) {
      id = value.value();
    }
  }
}
#endif

// _____________________________________________________________________________
DeltaTriples::LocatedTriplesDiff::LocatedTriplesDiff(Triples inserted,
                                                     Triples deleted,
                                                     Triples internalInserted,
                                                     Triples internalDeleted)
    : data_{std::move(inserted), std::move(deleted),
            std::move(internalInserted), std::move(internalDeleted)} {}

// ____________________________________________________________________________
template <typename Func>
void DeltaTriples::LocatedTriplesDiff::remapIds(Func func) {
  ql::ranges::for_each(data_, [&func](auto& triples) {
    ql::ranges::for_each(triples, [&func](auto& triple) {
      ql::ranges::for_each(triple.ids(), func);
    });
  });
}

// ____________________________________________________________________________
template <bool isInternal, bool insertOrDelete>
DeltaTriples::Triples& DeltaTriples::LocatedTriplesDiff::triples() {
  size_t index =
      (isInternal ? 2 : 0) + (1 - static_cast<size_t>(insertOrDelete));
  return data_.at(index);
}

// _____________________________________________________________________________
DeltaTriples::LocatedTriplesDiff DeltaTriples::computeLocatedTriplesDiff(
    const IndexImpl& oldIndex, const LocatedTriplesState& oldState,
    const LocatedTriplesState& newState) {
  // The located triples are only maintained for the loaded permutations (see
  // `locateAndAddTriples`).
  static constexpr auto permutation = Permutation::PSO;
  AD_CORRECTNESS_CHECK(oldIndex.hasPermutation(permutation),
                       "The located triples of an index rebuild are read from "
                       "the PSO permutation, which is not loaded");
  auto computeDifference = [&oldState, &newState](auto isInternal) {
    return newState.getLocatedTriplesForPermutation<isInternal>(permutation)
        .computeDiff(
            oldState.getLocatedTriplesForPermutation<isInternal>(permutation),
            Permutation::toKeyOrder(permutation));
  };
  auto [insertions, deletions] = computeDifference(std::bool_constant<false>{});
  auto [internalInsertions, internalDeletions] =
      computeDifference(std::bool_constant<true>{});
  return LocatedTriplesDiff{std::move(insertions), std::move(deletions),
                            std::move(internalInsertions),
                            std::move(internalDeletions)};
}
