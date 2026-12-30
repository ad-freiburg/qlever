// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2024 - 2025 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>, UFR
// 2024 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_DELTATRIPLES_H
#define QLEVER_SRC_INDEX_DELTATRIPLES_H

#include "backports/three_way_comparison.h"
#include "engine/UpdateMetadata.h"
#include "global/IdTriple.h"
#include "index/Index.h"
#include "index/IndexRebuilderTypes.h"
#include "index/LocalVocab.h"
#include "index/LocatedTriples.h"
#include "index/Permutation.h"
#include "util/HashMap.h"
#include "util/LruCache.h"
#include "util/Synchronized.h"
#include "util/TimeTracer.h"

// Typedef for one `LocatedTriplesPerBlock` object for each of the six
// permutations.
template <bool isInternal>
using LocatedTriplesPerBlockAllPermutations =
    std::array<LocatedTriplesPerBlock, Permutation::all<isInternal>().size()>;

// The state of a set of delta triples (triples that were inserted or
// deleted since the index was built):
// - locations of the located triples in each of the six permutations
// - an index (orders versions by the last modification time)
// - a copy of the local vocab when used as fixed snapshot of a version
// This is all the information that is required to perform a query that
// correctly respects these delta triples.
struct LocatedTriplesState {
  LocatedTriplesPerBlockAllPermutations<false> locatedTriplesPerBlock_;
  LocatedTriplesPerBlockAllPermutations<true> internalLocatedTriplesPerBlock_;
  // Make sure to keep the local vocab alive as long as the version is alive.
  // The `DeltaTriples` class may concurrently add new entries under the hood,
  // but this is safe because the `LifetimeExtender` prevents access entirely.
  std::optional<LocalVocab::LifetimeExtender> localVocabLifetimeExtender_;
  // A unique index for this snapshot. If one version has been modified later
  // than another, then the version that has been modified last has a higher
  // index. The index is used in the query cache and continues across index
  // rebuilds (see `DeltaTriples::addFromSnapshotDiff`).
  size_t index_;
  // Counts of the external triples. Only set when this is a deep copy, not for
  // references.
  std::optional<DeltaTriplesCount> counts_ = std::nullopt;
  // Get `LocatedTriplesPerBlock` objects for the given permutation.
  template <bool isInternal>
  const LocatedTriplesPerBlock& getLocatedTriplesForPermutation(
      Permutation::Enum permutation) const;
  template <bool isInternal>
  LocatedTriplesPerBlock& getLocatedTriplesForPermutation(
      Permutation::Enum permutation);

  // Helper functions to get the correct located triple (either internal or
  // external), depending on the `internal` template parameter.
  template <bool isInternal>
  const LocatedTriplesPerBlockAllPermutations<isInternal>& getLocatedTriples()
      const;
  template <bool isInternal>
  LocatedTriplesPerBlockAllPermutations<isInternal>& getLocatedTriples();
};

// A shared pointer to a `LocatedTriplesState`, but as an explicit class, such
// that it can be forward-declared. The actual content of the
// `LocatedTriplesState` can change in some cases.
using LocatedTriplesSharedState = std::shared_ptr<const LocatedTriplesState>;

// A class for maintaining triples that are inserted or deleted after index
// building, we call these delta triples. How it works in principle:
//
// 1. For each delta triple, find the block index in each permutation (see
// `LocatedTriple` in `index/LocatedTriples.h`).
//
// 2. For each permutation and each block, store a sorted list of the positions
// of the delta triples within that block (see `LocatedTriplesPerBlock` in
// `index/LocatedTriples.h`).
//
// 3. In the call of `PermutationImpl::scan`, use the respective lists to merge
// the relevant delta triples into the index scan result.
//
// NOTE: The delta triples currently do not go well together with CACHING. See
// the discussion at the end of this file.
class DeltaTriples {
  FRIEND_TEST(DeltaTriplesTest, insertTriplesAndDeleteTriples);
  FRIEND_TEST(DeltaTriplesTest, insertTriplesAddsHasWordTriples);
  FRIEND_TEST(DeltaTriplesTest, clear);
  FRIEND_TEST(DeltaTriplesTest, addTriplesToLocalVocab);
  FRIEND_TEST(DeltaTriplesTest, storeAndRestoreData);

 public:
  using Triples = std::vector<IdTriple<0>>;
  using CancellationHandle = ad_utility::SharedCancellationHandle;

  // Whether `insertTriples`/`deleteTriples` consolidate the located triples
  // immediately. Consolidation is required before any read access, but it is
  // expensive, so batch callers that issue several insert/delete calls in a row
  // should pass `Consolidate::No` and call `consolidateAll()` exactly once at
  // the end.
  enum class Consolidate { Yes, No };

 private:
  // The index to which these triples are added.
  const IndexImpl& index_;

  // The located triples for all permutations. We store it as a
  // `shared_ptr` so that we can easily convert them to a
  // `LocatedTriplesSnapshot`.
  std::shared_ptr<LocatedTriplesState> locatedTriples_ =
      std::make_shared<LocatedTriplesState>(LocatedTriplesState{
          LocatedTriplesPerBlockAllPermutations<false>{},
          LocatedTriplesPerBlockAllPermutations<true>{}, std::nullopt, 0});

  // The local vocabulary of the delta triples (they may have components,
  // which are not contained in the vocabulary of the original index).
  LocalVocab localVocab_;

  // See the documentation of `setPersist()` below.
  std::optional<std::string> filenameForPersisting_;

  // Store the id of the `ql:langtag` predicate to avoid repeated disk lookups.
  // This is initialized on first use.
  Id languagePredicate_ = Id::makeUndefined();

  // Store commonly used language tags of the form `<@lang>` to avoid repeated
  // disk lookups.
  static constexpr size_t languageTagCacheSize_ = 1000;
  ad_utility::util::LRUCache<std::string, Id> languageTagCache_{
      languageTagCacheSize_};

  // Cache commonly used predicates and their IRI representation between calls
  // of `makeInternalTriples`. For example in wikidata `wdt:P31`, or `wdt:P279`
  // are frequently used, so we try to avoid an expensive lookup from disk. A
  // predicate that is not an IRI is cached as `std::nullopt`.
  //
  // NOTE: The key is the bits of the predicate `Id`, so `makeInternalTriples`
  // must only be called for triples that are already rewritten (see
  // `rewriteLocalVocabEntriesAndBlankNodes`). The `Id` of an entry of the
  // `LocalVocab` of an update is an address, which a later update can reuse
  // for a different predicate.
  static constexpr size_t predicateCacheSize_ = 1000;
  ad_utility::util::LRUCache<Id::T,
                             std::optional<ad_utility::triple_component::Iri>>
      predicateCache_{predicateCacheSize_};

  // Store the id of the `ql:has-word` predicate to avoid repeated disk lookups.
  // It is initialized on first use, and only if the index has `ql:has-word`
  // triples (see the option `--add-has-word-triples`).
  Id hasWordPredicate_ = Id::makeUndefined();

  // Store commonly used words of the `ql:has-word` triples to avoid repeated
  // disk lookups.
  static constexpr size_t wordCacheSize_ = 10000;
  ad_utility::util::LRUCache<std::string, Id> wordCache_{wordCacheSize_};

  // Assert that `Permutation::ALL` contains all the values of the
  // `Permutation::Enum` in the order of their int values. This is used to store
  // and lookup items that exist for permutation in an array.
  static_assert(ql::ranges::equal(Permutation::ALL,
                                  qlever::allEnumValues<Permutation::Enum>));

  // Generic state wrapper to avoid code duplication for internal and regular
  // triples.
  template <bool isInternal>
  struct TriplesSets {
    using TriplesSet = ad_utility::HashSet<IdTriple<0>>;
    // The sets of triples added to and subtracted from the original index. Any
    // triple can be at most in one of the sets. The information whether a
    // triple is in the index is missing. This means that a triple that is in
    // the index may still be in the inserted set and vice versa.
    TriplesSet triplesInserted_;
    TriplesSet triplesDeleted_;
  };

  // TODO<qup42>: investigate whether we still need the state at all and whether
  // it can be replaced by a `HashMap<Triple, insertedOrDeleted>`.
  TriplesSets<false> triplesSetsNormal_;
  TriplesSets<true> triplesSetsInternal_;

  // The type of the four sets of triples above.
  using TriplesSet = TriplesSets<false>::TriplesSet;

  // A change to one of the four sets of triples: either the `triples_` were
  // added to the set or erased from it, or the set was cleared, and
  // `clearedSet_` is the set from before.
  struct TriplesSetChange {
    enum struct Kind { Added, Erased, Cleared };
    TriplesSet* set_;
    Kind kind_;
    Triples triples_;
    TriplesSet clearedSet_;
  };

  // The changes to the sets of triples since the last call of `startUndoLog`,
  // in the order in which they were made. If the sets were all empty at that
  // call, no changes are recorded (a rollback then simply clears the sets,
  // which saves a copy of all triples when the persisted updates are read at
  // startup).
  struct UndoLog {
    bool setsWereEmpty_;
    std::vector<TriplesSetChange> changes_;
  };

  // The undo log, if one is active (which is not the case by default).
  std::optional<UndoLog> undoLog_;

 public:
  // Construct for given index.
  explicit DeltaTriples(const Index& index);
  explicit DeltaTriples(const IndexImpl& index);

  // Disable accidental copying.
  DeltaTriples(const DeltaTriples&) = delete;
  DeltaTriples& operator=(const DeltaTriples&) = delete;

  // Get the common `LocalVocab` of the delta triples.
 private:
  LocalVocab& localVocab() { return localVocab_; }

 public:
  const LocalVocab& localVocab() const { return localVocab_; }

  const LocatedTriplesPerBlock& getLocatedTriplesForPermutation(
      Permutation::Enum permutation) const {
    return locatedTriples_->getLocatedTriplesForPermutation<false>(permutation);
  }

  // Clear `triplesAdded_` and `triplesSubtracted_` and all associated data
  // structures.
  void clear();

  // Remove redundant insertions (triples already in the index) and redundant
  // deletions (triples not in the index). The triples to be removed are taken
  // from the blocks in PSO that have at least `vacuum-minimum-block-size`
  // triples. Returns aggregated statistics.
  nlohmann::json vacuum(
      ad_utility::SharedCancellationHandle cancellationHandle);

  // The number of delta triples added and subtracted.
  int64_t numInserted() const {
    return static_cast<int64_t>(triplesSetsNormal_.triplesInserted_.size());
  }
  int64_t numDeleted() const {
    return static_cast<int64_t>(triplesSetsNormal_.triplesDeleted_.size());
  }
  DeltaTriplesCount getCounts() const;

  // The number of internal delta triples added and subtracted.
  int64_t numInternalInserted() const {
    return static_cast<int64_t>(triplesSetsInternal_.triplesInserted_.size());
  }
  int64_t numInternalDeleted() const {
    return static_cast<int64_t>(triplesSetsInternal_.triplesDeleted_.size());
  }

  // Return the internal triples that the given `triples` give rise to (for the
  // language filters and for `ql:has-word`; the index builder adds the same
  // triples in `mapTripleToIds`, see `IndexBuilderTypes.h`).
  //
  // NOTE 1: If `insertion` is false, the triples are meant for deletion, and
  // only the internal triples that are safe to delete are returned. The
  // triples `<object> ql:langtag <@language>` and `<object> ql:has-word "word"`
  // are never deleted, because the object might still occur in other triples.
  //
  // NOTE 2: This currently looks up each object on disk to check whether it is
  // a literal, but in the future this may be implemented more efficiently.
  Triples makeInternalTriples(const Triples& triples, bool insertion);

  // Append to `internalTriples` one triple `<literal> ql:has-word "word"` for
  // each distinct word of the `literal` with the id `literalId`. As in the
  // index builder, the graph column of these triples holds the number of
  // occurrences of the word in the literal.
  void addHasWordTriples(Id literalId,
                         const ad_utility::triple_component::Literal& literal,
                         Triples& internalTriples);

  // Insert triples. The `triples` are a set: their order is irrelevant, and
  // duplicates are allowed. By default the located triples are consolidated
  // immediately; pass `Consolidate::No` when batching several inserts/deletes
  // and calling `consolidateAll()` once at the end.
  template <Consolidate consolidate = Consolidate::Yes>
  void insertTriples(CancellationHandle cancellationHandle, Triples triples,
                     ad_utility::timer::TimeTracer& tracer =
                         ad_utility::timer::DEFAULT_TIME_TRACER);

  // Delete triples. See `insertTriples` for the requirements on `triples` and
  // the meaning of `consolidate`.
  template <Consolidate consolidate = Consolidate::Yes>
  void deleteTriples(CancellationHandle cancellationHandle, Triples triples,
                     ad_utility::timer::TimeTracer& tracer =
                         ad_utility::timer::DEFAULT_TIME_TRACER);

  // Insert internal delta triples for test code. In practice these are inferred
  // from regular triples, so `insertTriples` and `deleteTriples` will insert
  // them on their own. See `insertTriples` for the meaning of `consolidate`.
  template <Consolidate consolidate = Consolidate::Yes>
  void insertInternalTriplesForTesting(
      CancellationHandle cancellationHandle, Triples triples,
      ad_utility::timer::TimeTracer& tracer =
          ad_utility::timer::DEFAULT_TIME_TRACER);

  // Delete internal delta triples for test code. In practice these are inferred
  // from regular triples, so `insertTriples` and `deleteTriples` will insert
  // them on their own. See `insertTriples` for the meaning of `consolidate`.
  template <Consolidate consolidate = Consolidate::Yes>
  void deleteInternalTriplesForTesting(
      CancellationHandle cancellationHandle, Triples triples,
      ad_utility::timer::TimeTracer& tracer =
          ad_utility::timer::DEFAULT_TIME_TRACER);

  // If the `filename` is set, then `writeToDisk()` will write these
  // `DeltaTriples` to `filename.value()`. If `filename` is `nullopt`, then
  // `writeToDisk` will be a nullop.
  void setPersists(std::optional<std::string> filename);

  // Return true if `setPersists()` has been called with a non-nullopt filename,
  // false otherwise.
  bool persists() const;

  // Write the delta triples to disk to persist them between restarts.
  void writeToDisk() const;

  // Read the delta triples from disk to restore them after a restart.
  void readFromDisk();

  // Return a deep copy of the `LocatedTriples` and the corresponding
  // `LocalVocab` which form an unchanging snapshot of the current state of
  // this `DeltaTriples` object.
  LocatedTriplesSharedState getLocatedTriplesSharedStateCopy() const;

  // Return a cheap shallow copy of the `LocatedTriples` which directly mirrors
  // the state of this `DeltaTriples` object. NOTE: only use this when the
  // DeltaTriples are not changed while the version is being used for
  // evaluation.
  LocatedTriplesSharedState getLocatedTriplesSharedStateReference() const;

  // Register the original `metadata` for the given `permutation`. This has to
  // be called before any updates are processed. If `setInternalMetadata` is
  // true, this will set the metadata to the internal permutations instead.
  void setOriginalMetadata(
      Permutation::Enum permutation,
      std::shared_ptr<const std::vector<CompressedBlockMetadata>> metadata,
      bool setInternalMetadata);

  // Consolidate the located triples in all permutations. Must be called after a
  // batch of insertTriples/deleteTriples, before any query access or metadata
  // update.
  // Note: This function allows doing updates more efficiently, but it is
  // expensive and should only be called once at the end.
  void consolidateAll();

  // Update the block metadata.
  void updateAugmentedMetadata();

  // Create a shallow copy of the local vocab such that it can be processed
  // without holding the lock. You have to make sure separately that the
  // pointers that the returned `LocalVocabIndex`es represent are still valid.
  std::pair<std::vector<LocalVocabIndex>,
            std::vector<ad_utility::BlankNodeManager::LocalBlankNodeManager::
                            OwnedBlocksEntry>>
  copyLocalVocab() const;

  // Get the index that these delta triples belong to. Used to check that an
  // update is applied to the delta triples of the same index that it was
  // planned against (see `Qlever::applyUpdate`).
  const IndexImpl& getIndex() const { return index_; }

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // Compute the diff between `oldState` (the snapshot used to start the index
  // rebuild) and `newState` (the current snapshot), remap the IDs using
  // `idMapping`, and add the resulting triples to this `DeltaTriples` instance.
  // Both snapshots belong to the `oldIndex`, which has to have the PSO
  // permutation loaded. Afterwards, the index of the located triples is larger
  // than that of `newState`.
  void addFromSnapshotDiff(
      const IndexImpl& oldIndex, const LocatedTriplesState& oldState,
      const LocatedTriplesState& newState,
      const qlever::indexRebuilder::IndexRebuildMapping& idMapping,
      CancellationHandle cancellationHandle,
      ad_utility::timer::TimeTracer& tracer);

 private:
  // Remap the `Id` from the old index to the new index using the given
  // `idMapping`. If the `Id` can't be remapped, this means that it was added
  // after the mapping was created and is left unchanged, except for local vocab
  // ids, which are re-anchored to the new `index` by inserting a copy of their
  // entry into `localVocab`.
  static void remapId(
      const qlever::indexRebuilder::IndexRebuildMapping& idMapping, Id& id,
      LocalVocab& localVocab, const IndexImpl& index);
#endif

  // Start an undo log. Until the next call of `discardUndoLog` or `rollback`,
  // all changes to the sets of inserted and deleted triples are recorded.
  void startUndoLog();

  // Stop recording changes and forget the recorded ones.
  void discardUndoLog();

  // Restore the delta triples to their state at the last call of
  // `startUndoLog`, and discard the undo log. The located triples of that state
  // have to be provided as `stateBefore`.
  //
  // NOTE: Entries that were added to the `localVocab_` in the meantime and new
  // blank nodes are kept, because a `LocalVocab` cannot remove entries. No
  // triple refers to them anymore, but they take up memory and space in the
  // file with the persisted updates until the server is restarted.
  void rollback(const LocatedTriplesState& stateBefore);

  // Return true iff changes to the sets of triples have to be recorded.
  bool recordsChanges() const {
    return undoLog_.has_value() && !undoLog_->setsWereEmpty_;
  }

  // Record in the undo log that the `triples` were added to the `set` (if
  // `addedOrErased` is true) or erased from it. Do nothing if no changes have
  // to be recorded.
  void recordInUndoLog(TriplesSet& set, bool addedOrErased,
                       ql::span<const IdTriple<0>> triples);

  // Call `consolidateAll()` iff `consolidate` is `Consolidate::Yes`. Used by
  // the insert/delete functions to implement their `consolidate` template
  // parameter.
  template <Consolidate consolidate>
  void consolidateIfRequested(ad_utility::timer::TimeTracer& tracer);

  // The proper state according to the template parameter. This will either
  // return a reference to `triplesSetsInternal_` or
  // `triplesSetsNormal_`.
  template <bool isInternal>
  TriplesSets<isInternal>& getState();

  // Find the position of the given triple in the given permutation and add it
  // to each of the six `LocatedTriplesPerBlock` maps (one per permutation).
  // When `insertOrDelete` is `true`, the triples are inserted, otherwise
  // deleted.
  template <bool isInternal>
  void locateAndAddTriples(CancellationHandle cancellationHandle,
                           ql::span<const IdTriple<0>> triples,
                           bool insertOrDelete,
                           ad_utility::timer::TimeTracer& tracer =
                               ad_utility::timer::DEFAULT_TIME_TRACER);

  // Common implementation for `insertTriples` and `deleteTriples`: rewrite the
  // `triples` (see `rewriteLocalVocabEntriesAndBlankNodes`), make the internal
  // triples from the rewritten triples, and add both via `modifyTriplesImpl`.
  template <bool insertOrDelete>
  void modifyExternalAndInternalTriples(CancellationHandle cancellationHandle,
                                        Triples triples,
                                        ad_utility::timer::TimeTracer& tracer);

  // Add the `triples`, which must already be rewritten (see
  // `rewriteLocalVocabEntriesAndBlankNodes`). As in `insertTriples`, their
  // order is irrelevant, and duplicates are allowed. When `insertOrDelete` is
  // `true`, the triples are inserted, `targetMap` contains the already inserted
  // triples, and `inverseMap` contains the already deleted triples. When
  // `insertOrDelete` is `false`, the triples are deleted, and it is the other
  // way around. This is used to resolve insertions or deletions that are
  // idempotent or cancel each other out.
  template <bool isInternal, bool insertOrDelete>
  void modifyTriplesImpl(CancellationHandle cancellationHandle, Triples triples,
                         ad_utility::timer::TimeTracer& tracer =
                             ad_utility::timer::DEFAULT_TIME_TRACER);

  // The blank nodes that `rewriteLocalVocabEntriesAndBlankNodes` has mapped,
  // see there.
  using BlankNodeMap = ad_utility::HashMap<Id, Id>;

  // Rewrite each triple in `triples` such that all local vocab entries and all
  // local blank nodes are managed by the `localVocab_` of this class.
  //
  // `blankNodeMap` maps each original blank node to the blank node that it was
  // rewritten to. Triples that have to get the same blank nodes have to be
  // rewritten with the same map (see `addFromSnapshotDiff`).
  //
  // NOTE 1: This is important for two reasons: (1) It avoids duplicates for
  // successive insertions referring to the same local vocab entries; (2) It
  // avoids storing local vocab entries or blank nodes that were created only
  // temporarily when evaluating the WHERE clause of an update query.
  //
  // NOTE 2: Words that already have a non-local `Id` are not stored in the
  // `localVocab_` at all, see `LocalVocab::getIdAndAddIfNotContained`.
  //
  // NOTE 3: The rewrite does not keep the order of the `triples` (the new blank
  // nodes come from randomly placed blocks).
  void rewriteLocalVocabEntriesAndBlankNodes(
      Triples& triples, BlankNodeMap& blankNodeMap,
      ad_utility::timer::TimeTracer& tracer =
          ad_utility::timer::DEFAULT_TIME_TRACER);
  FRIEND_TEST(DeltaTriplesTest, rewriteLocalVocabEntriesAndBlankNodes);
  FRIEND_TEST(DeltaTriplesTest, rewriteRemovesLocalVocabEntriesInVocab);
  FRIEND_TEST(DeltaTriplesTest, insertManyNewBlankNodes);
  FRIEND_TEST(DeltaTriplesTest, internalTriplesGetSameBlankNodes);
  FRIEND_TEST(DeltaTriplesTest, languageTagTriplesForNewPredicates);
  FRIEND_TEST(DeltaTriplesTest,
              addFromSnapshotDiffKeepsBlankNodesOfInternalTriples);

  // The difference between two `LocatedTriplesState` snapshots, split into
  // inserted/deleted and internal/external triples.
  class LocatedTriplesDiff {
    std::array<Triples, 4> data_;

   public:
    LocatedTriplesDiff(Triples inserted, Triples deleted,
                       Triples internalInserted, Triples internalDeleted);

    // Run `func` on all `Id` references contained in `data_`.
    template <typename Func>
    void remapIds(Func func);

    // Provides access to the corresponding entry in `data_`.
    template <bool isInternal, bool insertOrDelete>
    Triples& triples();
  };

  // Compute which located triples are present in `newState` but not in
  // `oldState`. Both snapshots belong to the `oldIndex`, which has to have the
  // PSO permutation loaded.
  static LocatedTriplesDiff computeLocatedTriplesDiff(
      const IndexImpl& oldIndex, const LocatedTriplesState& oldState,
      const LocatedTriplesState& newState);

  // Drop multiple update triples in a permutation.
  // Note: This is currently used for `vacuum`.
  template <typename IsInternal>
  void eraseTriplesInPermutation(
      Permutation::Enum permutation, ql::span<const IdTriple<0>> triples,
      IsInternal isInternal,
      ad_utility::SharedCancellationHandle cancellationHandle);

  friend class DeltaTriplesManager;
  FRIEND_TEST(DeltaTriplesTest, remapId);
};

// This class synchronizes the access to a `DeltaTriples` object, thus avoiding
// race conditions between concurrent updates and queries.
class DeltaTriplesManager {
  ad_utility::Synchronized<DeltaTriples> deltaTriples_;
  ad_utility::Synchronized<LocatedTriplesSharedState, std::shared_mutex>
      currentLocatedTriplesSharedState_;

 public:
  using CancellationHandle = DeltaTriples::CancellationHandle;
  using Triples = DeltaTriples::Triples;

  explicit DeltaTriplesManager(const IndexImpl& index);
  FRIEND_TEST(DeltaTriplesTest, DeltaTriplesManager);

  // Modify the underlying `DeltaTriples` by applying `function` and then update
  // the current snapshot. Concurrent calls to `modify` and `clear` will be
  // serialized, and each call to `getCurrentSnapshot` will either return the
  // snapshot before or after a modification, but never one of an ongoing
  // modification.
  //
  // NOTE: A call either takes effect as a whole or not at all. If `function` or
  // one of the steps after it (updating the metadata, writing to disk) throws,
  // the `DeltaTriples` are rolled back to their state before the call, and the
  // exception is rethrown.
  template <typename ReturnType>
  ReturnType modify(const std::function<ReturnType(DeltaTriples&)>& function,
                    bool writeToDiskAfterRequest = true,
                    bool updateMetadataAfterRequest = true,
                    ad_utility::timer::TimeTracer& tracer =
                        ad_utility::timer::DEFAULT_TIME_TRACER);

  // Set the file where the updates are persisted to. If `readFromDisk` is
  // `true`, the already persisted updates are additionally read back from disk;
  // if `false`, only the filename is set (used when the persistence file of an
  // already loaded index is moved, see `Qlever::moveRebuiltIndexIntoPlace`).
  void setFilenameForPersistentUpdates(std::string filename, bool readFromDisk);

  // Call `DeltaTriples::persists()`.
  bool persists() const;

  // Reset the updates represented by the underlying `DeltaTriples` and then
  // update the current snapshot.
  void clear();

  // Return a shared pointer to a deep copy of the current version snapshot.
  // This can be safely used to execute a query without interfering with future
  // updates.
  LocatedTriplesSharedState getCurrentLocatedTriplesSharedState() const;

  // In addition to the located triples shared state, also acquire a copy of the
  // local vocab indices and the local blank node blocks owned by the local
  // vocab. As long as the returned `LocatedTriplesSharedState` is alive, the
  // local vocab entries and blank nodes will remain valid. So the return value
  // basically acts as a complete shallow copy of the current state of the
  // `DeltaTriples`.
  std::tuple<LocatedTriplesSharedState, std::vector<LocalVocabIndex>,
             std::vector<ad_utility::BlankNodeManager::LocalBlankNodeManager::
                             OwnedBlocksEntry>>
  getCurrentLocatedTriplesSharedStateWithVocab() const;
};

#endif  // QLEVER_SRC_INDEX_DELTATRIPLES_H
