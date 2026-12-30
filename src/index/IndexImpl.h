// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author:
//   2014-2017 Björn Buchhold (buchhold@informatik.uni-freiburg.de)
//   2018-     Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_INDEX_INDEXIMPL_H
#define QLEVER_SRC_INDEX_INDEXIMPL_H

#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>
#include <absl/time/time.h>
#include <gtest/gtest_prod.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "backports/algorithm.h"
#include "backports/asio.h"
#include "backports/filesystem.h"
#include "backports/span.h"
#include "engine/Result.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "global/SpecialIds.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/DeltaTriples.h"
#include "index/DocsDB.h"
#include "index/ExternalSortFunctors.h"
#include "index/GeoPointEncoding.h"
#include "index/GraphNameManager.h"
#include "index/HasWordNormalization.h"
#include "index/Index.h"
#include "index/IndexBuilderTypes.h"
#include "index/IndexMetaData.h"
#include "index/LocalVocabContextImpl.h"
#include "index/PartialVocabularyFilenames.h"
#include "index/PatternCreator.h"
#include "index/Permutation.h"
#include "index/TextMetaData.h"
#include "index/TextScoring.h"
#include "index/VocabularyMerger.h"
#include "index/compressedRelationWriter/CompressedRelationWriter.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "index/vocabulary/EncodedIriPattern.h"
#include "index/vocabulary/SecondaryVocabulary.h"
#include "index/vocabulary/Vocabulary.h"
#include "parser/AsyncRdfParserBase.h"
#include "parser/RdfParser.h"
#include "parser/TripleComponent.h"
#include "util/Executor.h"
#include "util/File.h"
#include "util/Forward.h"
#include "util/Iterators.h"
#include "util/ProgressBar.h"
#include "util/RegexSet.h"
#include "util/TransparentFunctors.h"
#include "util/UnicodeSupport.h"
#include "util/json.h"
#include "util/memorySize/MemorySize.h"

// Forward declaration, see `PartialVocabularyBuilder.h`.
namespace qlever::partialVocabularyBuilder {
template <typename Index>
class PartialVocabularyTaskChain;
}

template <typename Comparator, size_t I = NumColumnsIndexBuilding>
using ExternalSorter =
    ad_utility::CompressedExternalIdTableSorter<Comparator, I>;

// The Order in which the permutations are created during the index building.
using FirstPermutation = SortBySPO;
using FirstPermutationSorter = ExternalSorter<FirstPermutation>;
using SecondPermutation = SortByOSP;
using ThirdPermutation = SortByPSO;

// Data produced after parsing: vocabulary metadata and the number of partial
// vocabularies. The ID triples and partial vocabularies themselves are written
// to disk (one file per partial vocabulary, see `unsortedTriplesFilename`) and
// read back by `IndexImpl::convertPartialToGlobalIds`.
struct IndexBuilderDataAsExternalVector {
  ad_utility::vocabulary_merger::VocabularyMetaData vocabularyMetaData_;
  BuildPartialVocabulariesResult parsedTriples_;
};

// Store the "normal" triples sorted by the first permutation, together with
// the additional "internal" triples, sorted by PSO.
struct FirstPermutationSorterAndInternalTriplesAsPso {
  using SorterPtr =
      std::unique_ptr<ad_utility::CompressedExternalIdTableSorterTypeErased>;
  SorterPtr firstPermutationSorter_;
  std::unique_ptr<ExternalSorter<SortByPSO, NumColumnsIndexBuilding>>
      internalTriplesPso_;
};
// Vocabulary metadata and ID triples sorted by the first permutation.
struct IndexBuilderDataAsFirstPermutationSorter {
  using SorterPtr = FirstPermutationSorterAndInternalTriplesAsPso;
  ad_utility::vocabulary_merger::VocabularyMetaData vocabularyMetaData_;
  SorterPtr sorter_;
};

class IndexImpl {
 public:
  using TextScoringMetric = qlever::TextScoringMetric;
  // Block Id, isEntity, Context Id, Word Id, Score
  using TextVec = ad_utility::CompressedExternalIdTableSorter<SortText, 5>;

  using NumNormalAndInternal = Index::NumNormalAndInternal;

  // A short list of permutations. Up to six of them (that is, all distinct
  // permutations) are stored without a heap allocation.
  using PermutationList = absl::InlinedVector<Permutation::Enum, 6>;

  // Private data members.
 protected:
  std::string onDiskBase_;
  // The additional settings of the index build, see `setSettingsJson`.
  nlohmann::json settingsJson_ = nlohmann::json::object();
  bool onlyAsciiTurtlePrefixes_ = false;
  // Note: `std::nullopt` means `not specified by the user`.
  std::optional<bool> useParallelParser_ = std::nullopt;
  TurtleParserIntegerOverflowBehavior turtleParserIntegerOverflowBehavior_ =
      TurtleParserIntegerOverflowBehavior::Error;
  bool turtleParserSkipIllegalLiterals_ = false;
  bool keepTempFiles_ = false;
  ad_utility::MemorySize memoryLimitIndexBuilding_ =
      DEFAULT_MEMORY_LIMIT_INDEX_BUILDING;
  ad_utility::MemorySize parserBufferSize_ = DEFAULT_PARSER_BUFFER_SIZE;
  size_t rowsPerBlock_ = DEFAULT_INDEX_ROWS_PER_BLOCK;
  nlohmann::json configurationJson_;
  Index::Vocab vocab_;
  Index::TextVocab textVocab_;
  // Shared, so that a `ParsedQuery` can keep the manager with which it was
  // parsed (see `Qlever::bindParsedQuery`).
  std::shared_ptr<const EncodedIriManager> encodedIriManager_ =
      std::make_shared<const EncodedIriManager>();
  ScoreData scoreData_;

  TextMetaData textMeta_;
  DocsDB docsDB_;
  std::vector<WordIndex> blockBoundaries_;
  mutable ad_utility::File textIndexFile_;

  // The permutations that are built (at index build time) or loaded (when an
  // index is loaded from disk). If set, it must explicitly contain the PSO and
  // POS permutations (see `Permutation::checkContainsPsoAndPos`).
  //
  // Build: `nullopt` means all six permutations. The only other choice that is
  // currently supported is `Permutation::PSO_AND_POS` (see
  // `buildsAllNonGraphPermutations`).
  //
  // Load: `nullopt` means all the permutations that are available on disk.
  // Otherwise exactly the given permutations are loaded, all of which have to
  // be available on disk (see `permutationsToLoad`).
  //
  // TODO<joka921> This member has a different meaning at build time and at load
  // time. Separate the two (e.g. by splitting the index builder out of
  // `IndexImpl`) once building arbitrary subsets of the permutations is
  // supported.
  //
  // NOTE: The user-facing entry points (`qlever::Qlever` and thus
  // `qlever-server`, and `qlever-index`) already reject a list without PSO and
  // POS with a readable error message, so the checks for this in `IndexImpl`
  // only guard against programming errors.
  std::optional<std::vector<Permutation::Enum>> permutationsToBuildOrLoad_;
  // The permutations that are available on disk for the loaded index (read
  // from the `permutations` key of its configuration, or from the
  // `has-all-permutations` key of older indexes).
  //
  // NOTE: Loading only some of the permutations never makes the others stale.
  // Persisted updates are stored as triples (see `DeltaTriples::writeToDisk`)
  // and are located again in each loaded permutation. A rebuild (see
  // `materializeToIndex`) writes only the loaded permutations and sets the
  // `permutations` key accordingly, and the swap of the rebuilt index retires
  // all files of the old one (see `IndexSwap.h`).
  std::vector<Permutation::Enum> permutationsAvailableOnDisk_;

  // The normal resp. internal permutations that are loaded, in the order of
  // `Permutation::ALL`. Both are set in `createFromOnDiskIndex`, see
  // `loadedPermutations()`.
  std::vector<Permutation::Enum> loadedPermutations_;
  std::vector<Permutation::Enum> loadedInternalPermutations_;

  // Pattern trick data
  bool usePatterns_ = false;
  // Always set by building, loading, or rebuilding the index before they are
  // read; the zeros only guard against a path that forgets to set them.
  double avgNumDistinctPredicatesPerSubject_ = 0;
  double avgNumDistinctSubjectsPerPredicate_ = 0;
  uint64_t numDistinctSubjectPredicatePairs_ = 0;

  // If true, add `ql:has-word` triples for each word in each literal.
  bool addHasWordTriples_ = false;

  // The normalization that is applied to the words of the `ql:has-word`
  // triples.
  ad_utility::HasWordNormalization hasWordNormalization_{
      ad_utility::HasWordNormalization::Lowercase};

  // If not empty, the `ql:has-word` triples are only added for literals that
  // are the object of a triple with one of these predicates (IRIs in the format
  // of `Iri::toStringRepresentation`, sorted and without duplicates).
  std::vector<std::string> hasWordRestrictPredicates_;

  size_t numTriplesPerBatch_ = NUM_TRIPLES_PER_PARTIAL_VOCAB;

  NumNormalAndInternal numSubjects_;
  NumNormalAndInternal numPredicates_;
  NumNormalAndInternal numObjects_;
  NumNormalAndInternal numTriples_;
  std::string indexId_;
  std::string gitShortHash_ = "git short hash not set";

  // Keeps track of the number of nonLiteral contexts in the index this is used
  // in the test retrieval of the texts. This only works reliably if the
  // wordsFile.tsv starts with contextId 1 and is continuous.
  size_t nofNonLiteralsInTextIndex_;

  TextScoringMetric textScoringMetric_;
  std::pair<float, float> bAndKParamForTextScoring_;

  /**
   * @brief Maps pattern ids to sets of predicate ids.
   */
  CompactVectorOfStrings<Id> patterns_;
  ad_utility::AllocatorWithLimit<Id> allocator_;

  // TODO: make those private and allow only const access
  // instantiations for the six permutations used in QLever.
  // They simplify the creation of permutations in the index class.
  using PermutationPtr = std::shared_ptr<Permutation>;
  PermutationPtr pos_{
      std::make_shared<Permutation>(Permutation::Enum::POS, allocator_)};
  PermutationPtr pso_{
      std::make_shared<Permutation>(Permutation::Enum::PSO, allocator_)};
  PermutationPtr sop_{
      std::make_shared<Permutation>(Permutation::Enum::SOP, allocator_)};
  PermutationPtr spo_{
      std::make_shared<Permutation>(Permutation::Enum::SPO, allocator_)};
  PermutationPtr ops_{
      std::make_shared<Permutation>(Permutation::Enum::OPS, allocator_)};
  PermutationPtr osp_{
      std::make_shared<Permutation>(Permutation::Enum::OSP, allocator_)};

  // During the index building, store the IDs of the `ql:has-pattern` predicate
  // and of `ql:default-graph` as they are required to add additional triples
  // after the creation of the vocabulary is finished.
  std::optional<Id> idOfHasPatternDuringIndexBuilding_;
  std::optional<Id> idOfInternalGraphDuringIndexBuilding_;

  // If true, the permutations will not be loaded from disk when calling
  // createFromOnDiskIndex. This is useful when only queries that don't require
  // the permutations need to be executed.
  bool doNotLoadPermutations_ = false;

  // The vocabulary type that is used (only relevant during index building).
  ad_utility::VocabularyType vocabularyTypeForIndexBuilding_{
      ad_utility::VocabularyType::Enum::OnDiskCompressed};

  // The encoding of the geo points of the index (only relevant during index
  // building, see `ad_utility::GeoPointEncoding`). When an index is loaded, the
  // encoding is taken from its configuration.
  ad_utility::GeoPointEncoding geoPointEncodingForIndexBuilding_{
      ad_utility::GeoPointEncoding::ZOrder};

  // Whether the index build parses the WKT literals into the persistent
  // geometry store of the geo vocabulary (see
  // `GeoVocabulary::setBuildGeometryStore`).
  bool buildGeometryStoreForIndexBuilding_ = false;

  // The encoding of the geo points of the loaded index (see
  // `applyGeoPointEncoding`).
  ad_utility::GeoPointEncoding geoPointEncodingOfLoadedIndex_{
      ad_utility::GeoPointEncoding::ZOrder};

  // If true, the vocabulary (and the text vocabulary) is sorted by the Unicode
  // codepoints of the words instead of by the ICU collation of the locale (see
  // `LocaleManagerICU`).
  //
  // NOTE: During the index build, this is set from
  // `codepointOrderForIndexBuilding_`. When an index is loaded, it is taken
  // from its configuration (see `codepointOrderForBuilding` and
  // `codepointOrderForLoading`). A binary without ICU always uses the
  // codepoint order.
  bool codepointOrder_ = !ad_utility::useICUDefault;

  // The setting for `codepointOrder_` that was requested for the index build
  // (only relevant during index building, see
  // `setCodepointOrderForIndexBuilding`).
  bool codepointOrderForIndexBuilding_ = false;

  // If true, IRIs in the vocabulary are compared including their closing `>`
  // (see `TripleComponentComparatorImpl`). A new index uses this order iff
  // `legacyVocabularyOrderForIndexBuilding_` is set. An index is loaded with it
  // iff its critical setting `qlever::iriSortOrderSetting` has the legacy value
  // (which includes an index without the setting).
  //
  // TODO<RobinTF> Drop this flag as soon as we make the next breaking change
  // to the index format.
  bool legacyVocabularyOrder_ = false;

  // The setting for `legacyVocabularyOrder_` that was requested for the index
  // build (only relevant during index building, see
  // `setLegacyVocabularyOrderForIndexBuilding`). The default is the legacy
  // order only without ICU, as older versions of QLever without ICU then still
  // load the index correctly.
  //
  // TODO<RobinTF> Make the new order the default without ICU as well as soon
  // as we make the next breaking change to the index format (then older
  // versions of QLever cannot load a new index anyway).
  bool legacyVocabularyOrderForIndexBuilding_ = !ad_utility::useICUDefault;

  // Compiled regexes for IRIs that should be treated as blank nodes during
  // index building (only relevant during index building). Set (and compiled
  // from their string representation) via `setBlankNodeIriRegexes`.
  ad_utility::RegexSet blankNodeIriRegexes_;

  // BlankNodeManager, initialized during `readConfiguration`
  std::unique_ptr<ad_utility::BlankNodeManager> blankNodeManager_{nullptr};

  std::optional<DeltaTriplesManager> deltaTriples_;

  GraphNameManager graphNameManager_ = GraphNameManager();

  // See `wasLoadedFromDisk()`.
  bool wasLoadedFromDisk_ = false;

  // The secondary vocabulary, see `secondaryVocab()`.
  std::shared_ptr<const SecondaryVocabulary> secondaryVocab_;

  // The implementation of the `LocalVocabContext` interface for this index.
  // NOTE: `IndexImpl` deliberately does not implement that interface itself, so
  // that it doesn't become a polymorphic type. There must be exactly one of
  // these per index, see `LocalVocabContext.h`.
  LocalVocabContextImpl localVocabContext_{
      &vocab_, &encodedIriManager_, &blankNodeManager_, &secondaryVocab_};

 public:
  explicit IndexImpl(ad_utility::AllocatorWithLimit<Id> allocator);

  // Forbid copying.
  IndexImpl& operator=(const IndexImpl&) = delete;
  IndexImpl(const IndexImpl&) = delete;
  // Moving is currently not supported, because several of the members use
  // mutexes internally. It is also not needed.
  IndexImpl& operator=(IndexImpl&&) = delete;
  IndexImpl(IndexImpl&&) = delete;

  const auto& POS() const { return getPermutationImpl(pos_, "POS"); }
  const auto& PSO() const { return getPermutationImpl(pso_, "PSO"); }
  const auto& SPO() const { return getPermutationImpl(spo_, "SPO"); }
  const auto& SOP() const { return getPermutationImpl(sop_, "SOP"); }
  const auto& OPS() const { return getPermutationImpl(ops_, "OPS"); }
  const auto& OSP() const { return getPermutationImpl(osp_, "OSP"); }

  // Function only exposed for testing.
  auto& SPOForTesting() { return const_cast<Permutation&>(SPO()); }

  // For a given `Permutation::Enum` (e.g. `PSO`) return the corresponding
  // `Permutation` object by reference or shared pointer (`pso_`). Throw if the
  // permutation does not exist (for example, because the index was loaded with
  // `doNotLoadPermutations`).
  Permutation& getPermutation(Permutation::Enum p);
  const Permutation& getPermutation(Permutation::Enum p) const;
  std::shared_ptr<const Permutation> getPermutationPtr(
      Permutation::Enum p) const;

  // Creates an index from a given set of input files. Will write vocabulary and
  // on-disk index data. `numThreads` is the number of threads used during the
  // index build (see `Index::createFromFiles`).
  // !! The index can not directly be used after this call, but has to be setup
  // by createFromOnDiskIndex after this call.
  void createFromFiles(std::vector<Index::InputFileSpecification> files,
                       size_t numThreads);

  void createFromFiles(
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
      size_t numThreads);

 private:
  // Check the configuration and read the settings JSON, before the input files
  // of `createFromFiles` are processed.
  void prepareIndexBuild();

  // The part of `createFromFiles` after `prepareIndexBuild`.
  void createFromFilesAfterPreparation(
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
      size_t numThreads);

 public:
  // Creates an index object from an on disk index that has previously been
  // constructed. Read necessary meta data into memory and opens file handles.
  void createFromOnDiskIndex(const std::string& onDiskBase,
                             bool persistUpdatesOnDisk);

  // Configure the delta triples and the graph name manager to persist their
  // state to the files derived from the current `onDiskBase_`. If
  // `readFromDisk` is `true`, the already persisted state is additionally read
  // back from disk (used when loading an existing index); if `false`, only the
  // filenames are set (used when re-anchoring an index that was moved on disk).
  void setFilenamesForPersistentUpdates(bool readFromDisk);

  // Adds text index from on disk index that has previously been constructed.
  // Read necessary meta data into memory and opens file handles.
  void addTextFromOnDiskIndex();

  const auto& getVocab() const { return vocab_; }

  // Whether this index was loaded from disk (see `createFromOnDiskIndex`), as
  // opposed to merely being built. Used for the "was unloaded" message, see
  // `Index::~Index()`.
  bool wasLoadedFromDisk() const { return wasLoadedFromDisk_; }
  auto& getNonConstVocabForTesting() { return vocab_; }

  // Return the secondary vocabulary of this index (see
  // `index/vocabulary/SecondaryVocabulary.h`), or `nullptr` if it has none.
  // Note that this member is immutable once the index has been loaded, because
  // the `Id`s of a secondary vocabulary are only valid for the very vocabulary
  // that they were created for.
  //
  // This is set when a blob that contains a secondary vocabulary is loaded
  // (see `NamedCachedQueryBlobManager::deserialize`), and by tests (via
  // `TestIndexConfig::secondaryVocabWords`, see
  // `test/util/IndexTestHelpers.h`). It has to be set before the first query is
  // answered (in particular, before any `LocalVocabEntry` computes its position
  // in the vocabulary, see `positionInVocab()`), and is immutable afterwards.
  const SecondaryVocabulary* secondaryVocab() const {
    return secondaryVocab_.get();
  }

  // Set the secondary vocabulary, see above. PRECONDITION: Must only be called
  // before the first query is answered (e.g. right after construction).
  void setSecondaryVocab(
      std::shared_ptr<const SecondaryVocabulary> secondaryVocab) {
    secondaryVocab_ = std::move(secondaryVocab);
  }

  // Replace the currently loaded vocabulary with a zero-copy view directly
  // into `serializer`'s buffer. See `Vocabulary::loadFromZeroCopyDeserializer`
  // for details and restrictions.
  // PRECONDITION: Must only be called while no other thread can concurrently
  // access this `IndexImpl`, e.g. right after construction and before the
  // first query is answered.
  CPP_template(typename Serializer)(
      requires ad_utility::serialization::ZeroCopyReadSerializer<Serializer>)
  void loadVocabularyFromZeroCopyBlob(Serializer& serializer) {
    vocab_.loadFromZeroCopyDeserializer(serializer);
  }

  // Serialize the currently loaded vocabulary to `serializer`. See
  // `Vocabulary::writeAsZeroCopyBlob` for details and restrictions.
  CPP_template(typename Serializer)(
      requires ad_utility::serialization::WriteSerializer<Serializer>)
  void writeVocabularyToZeroCopyBlob(Serializer& serializer) const {
    vocab_.writeAsZeroCopyBlob(serializer);
  }

  // Get the configuration JSON (index metadata) of this `IndexImpl`.
  const nlohmann::json& configurationJson() const { return configurationJson_; }

  // Apply the given configuration JSON (index metadata) to this `IndexImpl`,
  // setting up the vocabulary type, case comparator, locale, encoded-IRI
  // prefixes, triple counts, etc. This is the part of `readConfiguration` that
  // does not itself read from disk, factored out so that a configuration
  // obtained from elsewhere (e.g. a serialized blob) can be applied directly.
  void applyConfiguration(const nlohmann::json& configuration);

  // Check whether the index format version and the critical settings (see
  // `qlever::CRITICAL_SETTINGS_KEY`) that are stored in the `configuration`
  // JSON (index metadata) are compatible with this version of QLever. Return
  // `std::nullopt` if they are, and a message that describes the
  // incompatibility otherwise. Throw no exception for any `configuration`
  // (except for allocation failures), so that this check can also be used by
  // code that must not throw. `applyConfiguration` throws an exception with the
  // returned message.
  std::optional<std::string> checkIndexFormatVersion(
      const nlohmann::json& configuration) const;

  // Set the encoding of the geo points of the process (see
  // `GeoPoint::encoding`) to the encoding of the index that is being loaded,
  // as recorded in its configuration. Part of `applyConfiguration`.
  void applyGeoPointEncoding();

  // Return false if the loaded index certainly contains no geo point (as an
  // `Id` of type `GeoPoint` in its permutations), and true otherwise. Reads
  // the metadata of the blocks and at most one block, see the implementation
  // for details. Takes the updates into account.
  bool mayContainGeoPoints() const;

  const ad_utility::AllocatorWithLimit<Id>& allocator() const {
    return allocator_;
  }

  ad_utility::BlankNodeManager* getBlankNodeManager() const;

  DeltaTriplesManager& deltaTriplesManager() { return deltaTriples_.value(); }
  const DeltaTriplesManager& deltaTriplesManager() const {
    return deltaTriples_.value();
  }

  GraphNameManager& graphNameManager() { return graphNameManager_; }
  const GraphNameManager& graphNameManager() const { return graphNameManager_; }

  const EncodedIriManager& encodedIriManager() const {
    return *encodedIriManager_;
  }

  // Return the `EncodedIriManager` of this index as a shared pointer, so that
  // it can outlive this index (e.g. in a `ParsedQuery`, see
  // `ParsedQuery::encodedIriManager_`).
  const std::shared_ptr<const EncodedIriManager>& sharedEncodedIriManager()
      const {
    return encodedIriManager_;
  }

  // Return the context of the `LocalVocabEntry`s that belong to this index.
  // Mirror `Index::getLocalVocabContext()`, such that callers can spell this
  // the same way no matter whether they hold an `Index` or an `IndexImpl`.
  const LocalVocabContext& getLocalVocabContext() const {
    return localVocabContext_;
  }

  // Set the prefixes and the general patterns of the IRIs that will be encoded
  // directly into the `Id`; see `EncodedIriManager` for details.
  void setPrefixesForEncodedValues(
      std::vector<std::string> prefixesWithoutAngleBrackets,
      std::vector<encodedIri::Pattern> patterns = {});

  // Set the regexes for IRIs that should be treated as blank nodes during index
  // building. Each entry is an `RE2` regex; an IRI that is fully matched by any
  // of them (via `RE2::FullMatch`) is stored as a blank node instead of in the
  // vocabulary. This is useful for IRIs that only act as internal connector
  // nodes (e.g. statement nodes), to save vocabulary memory. The regexes are
  // compiled here and stored in their compiled form. Each regex has to match a
  // full IRI and must therefore start with `<`; a regex that violates this or
  // is not a valid regular expression is reported with a user-readable
  // exception. See `TripleComponentWithIndex::isBlankNode`.
  void setBlankNodeIriRegexes(std::vector<std::string> blankNodeIriRegexes);
  const ad_utility::RegexSet& getBlankNodeIriRegexes() const {
    return blankNodeIriRegexes_;
  }

  // Set the vocabulary type; see `ad_utility::VocabularyType` for details.
  void setVocabularyTypeForIndexBuilding(ad_utility::VocabularyType type) {
    vocabularyTypeForIndexBuilding_ = type;
    configurationJson_["vocabulary-type"] = type;
  }

  // Set the encoding of the geo points for the index build; see
  // `ad_utility::GeoPointEncoding` for details.
  void setGeoPointEncodingForIndexBuilding(
      ad_utility::GeoPointEncoding encoding) {
    geoPointEncodingForIndexBuilding_ = encoding;
  }

  // Sort the vocabulary by the Unicode codepoints of the words instead of by
  // the ICU collation of the locale (see `codepointOrder_`). Without ICU, the
  // codepoint order is always used, so `false` has no effect then.
  void setCodepointOrderForIndexBuilding(bool codepointOrder) {
    codepointOrderForIndexBuilding_ = codepointOrder;
  }

  // Return whether an index that is built with the requested `codepointOrder`
  // by a binary with ICU (`binaryHasIcu`) or without uses the codepoint order.
  // Without ICU, the codepoint order is always used.
  static bool codepointOrderForBuilding(bool codepointOrder, bool binaryHasIcu);

  // Set the critical setting `qlever::iriSortOrderSetting` in the
  // `configuration` of an index according to `legacyVocabularyOrder` (see
  // `legacyVocabularyOrder_`).
  static void setIriSortOrder(nlohmann::json& configuration,
                              bool legacyVocabularyOrder);

  // Return whether a binary with ICU (`binaryHasIcu`) or without uses the
  // codepoint order for an index with the given `configuration`. Throw if the
  // index is sorted by the ICU collation, but the binary has no ICU.
  static bool codepointOrderForLoading(const nlohmann::json& configuration,
                                       bool binaryHasIcu);

  // Return true iff the vocabulary is sorted by Unicode codepoints (see
  // `codepointOrder_`).
  bool usesCodepointOrder() const { return codepointOrder_; }

  // Return true iff IRIs in the vocabulary are compared including their
  // closing `>` (see `legacyVocabularyOrder_`).
  bool usesLegacyVocabularyOrder() const { return legacyVocabularyOrder_; }

  // Sort the IRIs of the vocabulary including their closing `>` (see
  // `legacyVocabularyOrder_`). This order is wrong for SPARQL, but older
  // versions of QLever can load such an index. Deprecated, only use it for
  // compatibility.
  void setLegacyVocabularyOrderForIndexBuilding(bool legacyVocabularyOrder) {
    legacyVocabularyOrderForIndexBuilding_ = legacyVocabularyOrder;
  }

  // Set whether the index build parses the WKT literals into the geometry
  // store of the geo vocabulary (see `GeoVocabulary::setBuildGeometryStore`).
  void setBuildGeometryStoreForIndexBuilding(bool buildGeometryStore) {
    buildGeometryStoreForIndexBuilding_ = buildGeometryStore;
  }

  // Set the normalization of the words of the `ql:has-word` triples; see
  // `ad_utility::HasWordNormalization` for details.
  void setHasWordNormalization(ad_utility::HasWordNormalization normalization) {
    hasWordNormalization_ = normalization;
  }

  // Set the `hasWordRestrictPredicates_`. Throw if one of them is not a valid
  // IRI in angle brackets.
  void setHasWordRestrictPredicates(const std::vector<std::string>& predicates);

  // The number of distinct subjects (objects) is only known if a permutation
  // that starts with the subject (object) is loaded, otherwise return
  // `std::nullopt`.
  std::optional<NumNormalAndInternal> numDistinctSubjects() const;
  std::optional<NumNormalAndInternal> numDistinctObjects() const;

  // __________________________________________________________________________
  NumNormalAndInternal numDistinctPredicates() const;

  // __________________________________________________________________________
  NumNormalAndInternal numDistinctCol0(Permutation::Enum permutation) const;

  // ___________________________________________________________________________
  RdfsVocabulary::AccessReturnType indexToString(VocabIndex id) const;

  // ___________________________________________________________________________
  TextVocabulary::AccessReturnType indexToString(WordVocabIndex id) const;

 public:
  // ___________________________________________________________________________
  Index::Vocab::PrefixRanges prefixRanges(std::string_view prefix) const;

  const CompactVectorOfStrings<Id>& getPatterns() const;

  CompactVectorOfStrings<Id>& getPatterns();

  /**
   * @return The multiplicity of the Entities column (0) of the full
   * has-relation relation after unrolling the patterns.
   */
  double getAvgNumDistinctPredicatesPerSubject() const;

  /**
   * @return The multiplicity of the Predicates column (0) of the full
   * has-relation relation after unrolling the patterns.
   */
  double getAvgNumDistinctSubjectsPerPredicate() const;

  /**
   * @return The size of the full has-relation relation after unrolling the
   *         patterns.
   */
  size_t getNumDistinctSubjectPredicatePairs() const;

  // This struct is used to retrieve text blocks.
  struct TextBlockMetadataAndWordInfo {
    TextBlockMetadataAndWordInfo(
        const TextBlockMetaData& tbmd,
        const IdRange<WordVocabIndex>& includingIdRange)
        : tbmd_{tbmd},
          optIdRange_{
              computeHasToBeFiltered(includingIdRange)
                  ? std::optional<IdRange<WordVocabIndex>>{includingIdRange}
                  : std::nullopt} {}
    // The TextBlockMetaData has the information on where the blocks boundaries
    // and internal boundaries are. It is necessary to retrieve either the
    // context list or entity list of a text block.
    const TextBlockMetaData tbmd_;

    // Returns true if the text block contains entries outside of the requested
    // range
    bool hasToBeFiltered() const { return optIdRange_.has_value(); }

    // The id range of the prefix or word used to retrieve the text block(s). It
    // is only set if computeHasToBeFiltered was determined to be true during
    // construction.
    // Note: This range is inclusive so it is [lowerId, upperId],
    // NOT [lowerId, upperId)
    const std::optional<IdRange<WordVocabIndex>> optIdRange_;

    // Returns true if the text block contains entries outside of the requested
    // range
    bool computeHasToBeFiltered(
        const IdRange<WordVocabIndex>& includingIdRange) const {
      return !(tbmd_._firstWordId >= includingIdRange.first().get() &&
               tbmd_._lastWordId <= includingIdRange.last().get());
    }
  };

  std::string_view wordIdToString(WordIndex wordIndex) const;

  /**
   *
   * @param word: The word used to do the entity- or wordscan
   * @param textScanMode: If set to WordScan the contextLists are looked at, if
   *                      set to EntityScan the entityLists are looked at.
   * @return Sum of context list sizes or entity list sizes of all touched
   *         blocks. If 'forWord' is true and the word is not a prefix only a
   *         small number of words actually match. So the final result is much
   *         smaller. If 'forWord' is false and the word is a prefix then the
   *         final result can be a little smaller since duplicate entities are
   *         filtered out. For details see documentation of
   *         mergeTextBlockResults.
   * @note As a cost estimate the estimation is correct. Because we always have
   *       to read the complete blocks and then (if needed) filter by the
   *       actual wordId range.
   *       TODO: improve size estimate by adding a correction factor.
   */
  size_t getSizeOfTextBlocksSum(const std::string& word,
                                TextScanMode textScanMode) const;

  // Returns a set of [textRecord, term] pairs where the term is contained in
  // the textRecord. The term can be either the wordOrPrefix itself or a word
  // that has wordOrPrefix as a prefix. Returned IdTable has columns:
  // textRecord, word, score (also if there are no postings). Sorted by
  // textRecord. If several blocks have to be merged, they are sorted using the
  // `sortConfig`, the cancellation handle of which is also checked once per
  // block.
  IdTable getWordPostingsForTerm(
      const std::string& wordOrPrefix,
      const ad_utility::AllocatorWithLimit<Id>& allocator,
      const SortConfig& sortConfig) const;

  // Returns a set of textRecords and their corresponding entities and
  // scores. Each textRecord contains its corresponding entity and the term.
  // Returned IdTable has columns: textRecord, entity, score. Sorted by
  // textRecord.
  // NOTE: This returns a superset because it contains the whole block and
  // unfitting words are filtered out later by the join with the
  // TextIndexScanForWords operation. The `sortConfig` is used as in
  // `getWordPostingsForTerm`.
  IdTable getEntityMentionsForWord(
      const std::string& term,
      const ad_utility::AllocatorWithLimit<Id>& allocator,
      const SortConfig& sortConfig) const;

  size_t getIndexOfBestSuitedElTerm(
      const std::vector<std::string>& terms) const;

  std::string getTextExcerpt(TextRecordIndex cid) const {
    if (cid.get() >= docsDB_._size) {
      return "";
    }
    return docsDB_.getTextExcerpt(cid);
  }

  float getAverageNofEntityContexts() const {
    return textMeta_.getAverageNofEntityContexts();
  }

  void setKbName(const std::string& name);

  void setTextName(const std::string& name);

  bool& usePatterns();

  bool usePatterns() const;

  // See `permutationsToBuildOrLoad_`.
  std::optional<std::vector<Permutation::Enum>>& permutationsToBuildOrLoad() {
    return permutationsToBuildOrLoad_;
  }

  // Return the permutations that are built when an index is built with the
  // current settings (see `permutationsToBuildOrLoad_`).
  std::vector<Permutation::Enum> permutationsToBuild() const;

  // Return true iff all six permutations of subject, predicate, and object
  // (`Permutation::PERMUTATIONS_WITHOUT_GRAPH`, which does not include any
  // permutations with the graph as a key column) are built, and false iff only
  // the PSO and POS permutations are built (see `permutationsToBuild`). Throw
  // for any other subset of the permutations, which can not yet be built.
  bool buildsAllNonGraphPermutations() const;

  // Store the `permutations` that were built in the configuration and write
  // it.
  void setPermutationsInConfiguration(
      const std::vector<Permutation::Enum>& permutations);

  // Store the `permutations` that an index has in its configuration `json`,
  // also in the format of older versions of QLever.
  static void writePermutationsToJson(
      nlohmann::json& json, const std::vector<Permutation::Enum>& permutations);

  bool& addHasWordTriples();

  bool addHasWordTriples() const;

  bool& doNotLoadPermutations();

  void setKeepTempFiles(bool keepTempFiles);

  ad_utility::MemorySize& memoryLimitIndexBuilding() {
    return memoryLimitIndexBuilding_;
  }
  const ad_utility::MemorySize& memoryLimitIndexBuilding() const {
    return memoryLimitIndexBuilding_;
  }

  ad_utility::MemorySize& parserBufferSize() { return parserBufferSize_; }
  const ad_utility::MemorySize& parserBufferSize() const {
    return parserBufferSize_;
  }

  size_t& rowsPerBlock() { return rowsPerBlock_; }

  const size_t& rowsPerBlock() const { return rowsPerBlock_; }

  void setOnDiskBase(const std::string& onDiskBase);

  // Return the names of all files that belong to the index with the given base
  // name and currently exist on disk: the permutations and their metadata, the
  // vocabulary, the patterns, the configuration, the settings, the text index,
  // and the persisted updates. Optional components that do not exist for the
  // given index (e.g. the text index or the persisted updates) are omitted.
  //
  // The following files are deliberately NOT included, even though they may
  // share the base name: the files of the materialized views (enumerated
  // separately by `MaterializedViewsManager::viewFilesOnDisk`, which lives on
  // the level of the `Qlever` class), and the runtime and build logs (which are
  // handled separately because they are either appended across restarts or
  // travel with the index explicitly). A unit test (`allIndexFilesAreListed`)
  // guards that this list stays exhaustive with respect to the actual index
  // files. This is used to move an index to a different directory after a
  // rebuild.
  static std::vector<ql::filesystem::path> allIndexFiles(
      std::string_view onDiskBase);

  void setSettingsJson(nlohmann::json settingsJson);

  void setNumTriplesPerBatch(uint64_t numTriplesPerBatch) {
    numTriplesPerBatch_ = numTriplesPerBatch;
  }

  const std::string& getTextName() const { return textMeta_.getName(); }
  const std::string& getKbName() const { return PSO().getKbName(); }
  const std::string& getOnDiskBase() const { return onDiskBase_; }
  const std::string& getIndexId() const { return indexId_; }
  const std::string& getGitShortHash() const { return gitShortHash_; }

  // Return the datetime when the build of this index started, in the format
  // `2026-07-12T14:03:52Z` (UTC). For indexes that were built before this
  // date was recorded in the configuration, the modification time of the
  // configuration file is used instead (which approximates the END of the
  // build).
  std::string dateOfIndexBuild() const;

  // The same as `dateOfIndexBuild` above, but for an index that is not
  // loaded: `configurationJson` and `onDiskBase` are the configuration
  // (`<onDiskBase>.meta-data.json`) and the base name of that index. This is
  // useful for tooling that inspects an index on disk without loading it.
  static std::string dateOfIndexBuild(const nlohmann::json& configurationJson,
                                      const std::string& onDiskBase);

  // Return the number of rows per block of the index with the given
  // `configurationJson` (`INDEX_ROWS_PER_BLOCK_KEY`), and the default if the
  // index was built before that key existed. Throw if the value is not between
  // 1 and `MAX_INDEX_ROWS_PER_BLOCK`.
  static size_t rowsPerBlock(const nlohmann::json& configurationJson);

  // Format the given time as a UTC timestamp string in the
  // `DATE_OF_INDEX_BUILD_FORMAT` (e.g. `2026-07-12T14:03:52Z`).
  static std::string formatIndexBuildTime(absl::Time time);

  size_t getNofTextRecords() const { return textMeta_.getNofTextRecords(); }
  size_t getNofWordPostings() const { return textMeta_.getNofWordPostings(); }
  size_t getNofEntityPostings() const {
    return textMeta_.getNofEntityPostings();
  }
  size_t getNofNonLiteralsInTextIndex() const {
    return nofNonLiteralsInTextIndex_;
  }

  // Return true iff all six permutations are loaded.
  bool hasAllPermutations() const;

  // Return true iff the `permutation` is loaded.
  bool hasPermutation(Permutation::Enum permutation) const;

  // Return those of the `Permutation::all<isInternal>()` that are loaded, in
  // the order of `Permutation::ALL`. The internal permutations are loaded
  // together with their normal counterparts.
  template <bool isInternal = false>
  ql::span<const Permutation::Enum> loadedPermutations() const {
    if constexpr (isInternal) {
      return loadedInternalPermutations_;
    } else {
      return loadedPermutations_;
    }
  }

  // Return the first of the `permutations` that is loaded, or `nullptr` if
  // none of them is loaded.
  const Permutation* firstLoadedPermutation(
      const PermutationList& permutations) const;

  // Return the first of the `permutations` that is loaded. Throw if none of
  // them is loaded.
  const Permutation& getFirstLoadedPermutation(
      const PermutationList& permutations) const;

  // Return the number of distinct first columns (subject, predicate, object)
  // of the loaded (non-internal) permutations, i.e. the number of distinct
  // permutations that have to be scanned to count the distinct values of each
  // column that can be counted. The result is between 1 (only PSO and POS) and
  // 3, because PSO and POS are always loaded.
  size_t numDistinctFirstColumnsOfLoadedPermutations() const;

  // ___________________________________________________________________________
  std::vector<float> getMultiplicities(
      const TripleComponent& key, const Permutation& permutation,
      const LocatedTriplesState& locatedTriplesState) const;

  // ___________________________________________________________________________
  std::vector<float> getMultiplicities(const Permutation& permutation) const;

 protected:
  // Private member functions

  // Return the permutations that `createFromOnDiskIndex` loads, in the order
  // of `Permutation::ALL`: all of `permutationsAvailableOnDisk_` if
  // `permutationsToBuildOrLoad_` is not set, and otherwise exactly the latter.
  // Throw a user-facing error if one of these is not available on disk.
  std::vector<Permutation::Enum> permutationsToLoad() const;

  // Create the vocabulary and directly write it to disk. Write all the triples
  // converted to id space to disk, sorted into the first permutation, so that
  // they can be used for creating the permutations. Member vocab_ will be empty
  // after this because it is not needed for index creation once the triples are
  // set up and it would be a waste of RAM. `numThreads` is the number of
  // threads used during the index build (see `Index::createFromFiles`).
  IndexBuilderDataAsFirstPermutationSorter createIdTriplesAndVocab(
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
      size_t numThreads);

  // Parse all triples from `files` and build the partial vocabularies, one per
  // batch of (approximately) `linesPerPartial` triples, together with the
  // corresponding ID triples (see `writePartialVocabulary`). This is the first
  // pass of the index building. It runs as a fully asynchronous pipeline on a
  // thread pool with `numThreads` threads for efficient CPU utilization (see
  // `PartialVocabularyBuilder.h` for the details). If parsing or writing
  // fails, the first error is rethrown after the pipeline has stopped.
  BuildPartialVocabulariesResult buildPartialVocabularies(
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
      size_t linesPerPartial, size_t numThreads);

  // ___________________________________________________________________
  IndexBuilderDataAsExternalVector passFileForVocabulary(
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files,
      size_t linesPerPartial, size_t numThreads);

  // Write the partial vocabulary with index `partialVocabIdx` given by `items`
  // to its `partialVocabularyWordsFilename` and the corresponding triples in
  // `localIds` to its `unsortedTriplesFilename`. `localIds` is only passed by
  // reference so that the caller can reuse its memory; its contents are
  // unspecified afterwards. `items` is only read, but has to stay alive until
  // this function returns, because the written words are `string_view`s into
  // its buffer. All data associated with the `partialVocabIdx` is exclusively
  // owned by the calling task chain (see `buildPartialVocabularies`), so no
  // locking is required.
  void writePartialVocabulary(
      size_t partialVocabIdx, const ItemMapAndBuffer& items,
      std::vector<std::array<Id, NumColumnsIndexBuilding>>& localIds) const;

  // Return an asynchronous RDF parser (see `AsyncRdfParserBase`) that parses
  // the given `files` and schedules its work on `executor`. The parser will be
  // configured to either parse in parallel or not (per input file), and to
  // either use the CTRE-based relaxed parser or not (via the
  // `ascii-prefixes-only` setting, see `onlyAsciiTurtlePrefixes_`). In the
  // `REDUCED_FEATURE_SET_FOR_CPP17` build, which has no coroutines, this
  // always returns a synchronous `RdfMultifileParser` wrapped in an
  // `AsyncSerialParserAdapter`, and parallel parsing is not available.
  std::unique_ptr<AsyncRdfParserBase> makeRdfParser(
      const ql::any_io_executor& executor,
      ad_utility::InputRangeTypeErased<qlever::InputFileSpecification> files)
      const;

  // Read the unsorted ID triples (written by `buildPartialVocabularies`, one
  // file per partial vocabulary) back from disk, convert their partial to
  // global IDs using the corresponding partial-vocabulary mappings, and feed
  // them into the sorter for the first permutation. Use at most `numThreads`
  // workers for the conversion. Assign triple-term indices after conversion
  // (see `appendTripleTermOccurrenceRows` in `IndexBuilderTypes.h`).
  template <typename Func>
  FirstPermutationSorterAndInternalTriplesAsPso convertPartialToGlobalIds(
      const BuildPartialVocabulariesResult& data,
      const ad_utility::vocabulary_merger::VocabularyMetaData&
          vocabularyMetaData,
      Func isQLeverInternalTriple, size_t numThreads);

  // Helper function to get the filename for a given permutation.
  std::string getFilenameForPermutation(const Permutation& permutation,
                                        bool internal) const;

  // Create a `CompressedRelationWriter` and a callback that adds the metadata
  // of large relations to the `metaData` object. The writer compresses and
  // writes its blocks on the `executor` (see the `CompressedRelationWriter`
  // constructor).
  CompressedRelationWriter::WriterAndCallback getWriterAndCallback(
      IndexMetaData& metaData, size_t numColumns, const std::string& fileName,
      qlever::Executor executor) const;

  // TODO<joka921> Get rid of the `numColumns` by including them into the
  // `sortedTriples` argument.
  //
  // The `sortedTriples` are either a sequential range of sorted blocks
  // (`BlocksOfTriples`), or a `ChunkwiseInput` (see below). Each of the
  // `callbacks` is invoked for every block of the input. It is either a
  // `PushToNextSorter` (see `IndexImpl.cpp`), or a callable that takes a
  // `const IdTableStatic<0>&`. For a `ChunkwiseInput`, the latter is invoked
  // concurrently for several blocks and in an arbitrary order of the blocks, so
  // it has to be thread-safe. The blocks are compressed and written on the
  // `executor` (see `getWriterAndCallback`).
  template <typename T, typename... Callbacks>
  std::tuple<size_t, IndexMetaData, IndexMetaData> createPermutationPairImpl(
      size_t numColumns, const std::string& fileName1,
      const std::string& fileName2, T&& sortedTriples,
      Permutation::KeyOrder permutation, qlever::Executor executor,
      Callbacks&&... callbacks);

  // Write a single permutation to disk. `numColumns` specifies the number of
  // columns in the relation (usually 4, sometimes 6 with patterns).
  // `fileName` is the base name of the files to write to (without suffixes).
  // `sortedTriples` is an input range that provides the triples in the correct
  // order. The blocks are compressed and written on the `executor` (see
  // `getWriterAndCallback`).
  // Return the number of triples written and the metadata for the written
  // permutation.
  std::tuple<size_t, IndexMetaData> createPermutationImpl(
      size_t numColumns, const std::string& fileName,
      ad_utility::InputRangeTypeErased<IdTableStatic<0>> sortedTriples,
      qlever::Executor executor);

 protected:
  // _______________________________________________________________________
  // Create a pair of permutations. Only works for valid pairs (PSO-POS,
  // OSP-OPS, SPO-SOP).  First creates the permutation and then exchanges the
  // multiplicities and also writes the MetaData to disk. So we end up with
  // fully functional permutations.
  //
  // TODO: The rest of this comment looks outdated.
  //
  // performUnique must be set for the first pair created using vec to enforce
  // RDF standard (no duplicate triples).
  // createPatternsAfterFirst is only valid when  the pair is SPO-SOP because
  // the SPO permutation is also needed for patterns (see usage in
  // IndexImpl::createFromFile function)

  // Write `metaData` to the provided file.
  void writeMetaData(IndexMetaData& metaData,
                     const std::string& filename) const;

  template <typename SortedTriplesType, typename... CallbackTypes>
  [[nodiscard]] size_t createPermutationPair(size_t numColumns,
                                             SortedTriplesType&& sortedTriples,
                                             const Permutation& p1,
                                             const Permutation& p2,
                                             CallbackTypes&&... callbacks);

  // wrapper for createPermutation that saves a lot of code duplications
  // Writes the permutation that is specified by argument permutation
  // performs std::unique on arg vec iff arg performUnique is true (normally
  // done for first permutation that is created using vec).
  // Will sort vec.
  // returns the MetaData (MmapBased or HmapBased) for this relation.
  // Careful: only multiplicities for first column is valid after call, need to
  // call exchangeMultiplicities as done by createPermutationPair
  // the optional is std::nullopt if vec and thus the index is empty
  template <typename T, typename... Callbacks>
  std::tuple<size_t, IndexMetaData, IndexMetaData> createPermutations(
      size_t numColumns, T&& sortedTriples, const Permutation& p1,
      const Permutation& p2, Callbacks&&... callbacks);

 public:
  // Write a single permutation to disk. `numColumns` specifies the number of
  // columns in the relation (usually 4, sometimes 6 with patterns).
  // This does not write the final metadata. This has to be done by calling
  // `finalizePermutation` after the multiplicities of the sibling permutations
  // have been exchanged.
  // `sortedTriples` is an input range that provides the triples in the correct
  // order.
  // `permutation` specifies which permutation to write.
  // `internal` specifies whether this is an internal permutation and adjusts
  // the filename of the generated file on disk accordingly.
  // The blocks are compressed and written on the `executor`.
  // Return the number of distinct values on the first column of the written
  // permutation. (Predicates for PSO/POS, Subjects for SPO/SOP, Objects for
  // OSP/OPS) and the metadata for the written permutation.
  std::pair<size_t, IndexMetaData> createPermutationWithoutMetadata(
      size_t numColumns,
      ad_utility::InputRangeTypeErased<IdTableStatic<0>> sortedTriples,
      const Permutation& permutation, bool internal, qlever::Executor executor);

  // Write the (non-internal) `permutation` completely (including its
  // metadata) from the `sortedTriples`, which have to be sorted by it and
  // already be in its column order (like the result of a full scan). The
  // blocks are compressed and written on the `executor`.
  //
  // The multiplicities of the last column can only be computed from the twin
  // (the permutation with the same first column and the other two columns
  // swapped), so the twin is written to a temporary file as well, which is
  // deleted afterwards.
  //
  // TODO<joka921> Implement a more efficient variant that builds only the
  // single `permutation`, at the cost of slightly less accurate multiplicity
  // estimates for its last column.
  void createPermutationWithoutTwin(
      size_t numColumns,
      ad_utility::InputRangeTypeErased<IdTableStatic<0>> sortedTriples,
      const Permutation& permutation, qlever::Executor executor);

  // Finalize the writing of a permutation by appending the metadata to
  // the corresponding file on disk.
  void finalizePermutation(IndexMetaData& meta, const Permutation& permutation,
                           bool internal) const;

 protected:
  void openTextFileHandle();

  // Get the metadata for the block from the text index that contains the
  // `word`. Also works for prefixes that are terminated with `PREFIX_CHAR` like
  // "astro*". Returns `nullopt` if no suitable block was found because no
  // matching word is contained in the text index. Some additional information
  // is also returned that is often required by the calling functions:
  // `hasToBeFiltered()` is true iff TextBlockMetadataAndWordInfo contains
  // entries outside of the idRange. `optIdRange_` is the range
  // `[first, last]` of the `WordVocabIndex`es that correspond to the word. It
  // is only set iff hasToBeFiltered() is true since no IdRange is needed else.
  // (`word` might also be a prefix, thus it is a range).
  std::vector<TextBlockMetadataAndWordInfo> getTextBlockMetadataForWordOrPrefix(
      const std::string& word) const;

  // Same as public getSizeOfTextBlocksSum method but works on metadata objects
  // instead of word or prefix. The public method uses this method internally.
  static size_t getSizeOfTextBlocksSum(
      const std::vector<IndexImpl::TextBlockMetadataAndWordInfo>& tbmds,
      TextScanMode textScanMode);

  /**
   * @brief This method is used to combine the IdTables of multiple blocks
   * returned from a word or entity scan into one IdTable.
   * @param reader: The reader is the function used to read the blocks from disk
   * @param tbmds: The tbmds are all TextBlockMetadataAndWordInfo returned by
   *               the getTextBlockMetadaForWordOrPrefix function
   * @param allocator: The allocator is used to create the result IdTable.
   * @param textScanMode:
   *        if WordScan: The contextLists of the blocks are read and filtered
   *              given the respective wordId range. The wordId range was
   *              previously calculated and saved in the
   *              TextBlockMetadataAndWordInfo.Those filtered IdTables are then
   *              merged into one. Sorted by TextRecordIndex (contextId).
   *         if EntityScan: The entityLists of the blocks are read and NOT
   *              filtered. During the merging exact duplicate entries are
   *              removed. Duplicates can occur since the same entity in the
   *              same text record is saved to all words occurring in this text
   *              record. It is checked that no duplicates occur in one block
   *              but when combining multiple blocks they have to be accounted
   *              for.
   * @param sortConfig: Used to sort the merged blocks. Its cancellation
   *                    handle is also checked once per block.
   */
  IdTable mergeTextBlockResults(
      absl::FunctionRef<IdTable(const TextBlockMetaData&,
                                const ad_utility::AllocatorWithLimit<ValueId>&,
                                const ad_utility::File&, TextScoringMetric)>
          reader,
      const std::vector<TextBlockMetadataAndWordInfo>& tbmds,
      const ad_utility::AllocatorWithLimit<Id>& allocator,
      TextScanMode textScanMode, const SortConfig& sortConfig) const;

  TextBlockIndex getWordBlockId(WordIndex wordIndex) const;

  // The task chains of the first pass of the index building call the private
  // `writePartialVocabulary`, see `PartialVocabularyBuilder.h`.
  template <typename Index>
  friend class qlever::partialVocabularyBuilder::PartialVocabularyTaskChain;

  // FRIEND TESTS
  friend class IndexTest_createFromTsvTest_Test;
  friend class IndexTest_createFromOnDiskIndexTest_Test;
  friend class CreatePatternsFixture_createPatterns_Test;
  FRIEND_TEST(IndexImpl, recomputeStatistics);
  FRIEND_TEST(IndexImpl, writePatternsToFile);
  FRIEND_TEST(IndexImpl, loadConfigFromOldIndex);
  FRIEND_TEST(IndexImpl, applyConfigurationPermutations);
  FRIEND_TEST(IndexImpl, dateOfIndexBuild);
  FRIEND_TEST(IndexImpl, criticalSettings);
  FRIEND_TEST(IndexImpl, hasWordNormalizationOfBuiltAndLoadedIndex);
  FRIEND_TEST(IndexImpl, hasWordRestrictPredicatesOfBuiltAndLoadedIndex);

  bool isLiteral(std::string_view object) const;

 public:
  // Process the given parsed triple in a number of ways:
  //
  // 1. If the object has a language tag, extract and store it
  // 2. If the object is a literal, store the distinct words contained in it
  //    together with their term frequencies
  // 3. If the IRI or literal can be encoded directly into an `Id`, do so
  // 4. If the object is an RDF 1.2 triple term, store its components and
  //    replace it by the `TRIPLE_TERM_OCCURRENCE_MARKER` (see
  //    `extractTripleTermComponents`). If the object of the triple term has a
  //    language tag, extract and store it (but not the words).
  ProcessedTriple processTriple(TurtleTriple&& triple) const;

  // Fold a component to an ID when possible, or decide where to store it
  // in the vocabulary. Language and text-index rows are handled separately.
  // The `position` of the `component` in its triple (or triple term) is 0 for
  // the subject, 1 for the predicate, 2 for the object, and 3 for the graph. A
  // subject must be an IRI or a blank node, and a predicate must be an IRI,
  // which the parser already guarantees (checked).
  PossiblyExternalizedTripleComponent prepareTripleComponent(
      TripleComponent component, size_t position) const;

  // For a `triple` of the form `<r> <link> <<( <s> <p> <o> )>>`, replace
  // the object by the `TRIPLE_TERM_OCCURRENCE_MARKER` and return the three
  // components, prepared like the components of an ordinary triple. Throw if
  // a component is unsupported. See `appendTripleTermOccurrenceRows` in
  // `IndexBuilderTypes.h` for the overall approach.
  std::array<PossiblyExternalizedTripleComponent, 3>
  extractTripleTermComponents(TurtleTriple& triple) const;

  // Return the distinct words of the `content` of a literal together with their
  // term frequencies. These are the words of the `ql:has-word` triples of the
  // literal, normalized according to `hasWordNormalization_`.
  ad_utility::HashMap<std::string, size_t> computeHasWordFrequencies(
      std::string_view content) const;

  // Return true if the `ql:has-word` triples are added for the literals that
  // are the object of a triple with the predicate returned by `getPredicate`
  // (in the format of `Iri::toStringRepresentation`), see
  // `hasWordRestrictPredicates_`.
  //
  // NOTE: `getPredicate` is only called if the `ql:has-word` triples are
  // restricted to certain predicates, so that the predicate is decoded only
  // when needed.
  template <typename GetPredicate>
  bool hasWordTriplesForPredicate(const GetPredicate& getPredicate) const {
    return hasWordRestrictPredicates_.empty() ||
           ql::ranges::binary_search(hasWordRestrictPredicates_,
                                     getPredicate());
  }

 protected:
  /**
   * @brief Throws an exception if no patterns are loaded. Should be called from
   *        within any index method that returns data requiring the patterns
   *        file.
   */
  void throwExceptionIfNoPatterns() const;

  // Dereference the `permutationPtr` and throw an exception if it is `nullptr`.
  // The `permutationName` is used to enrich the error message.
  static const Permutation& getPermutationImpl(
      const PermutationPtr& permutationPtr, std::string_view permutationName);

  // Return the member (e.g. `pso_`) that stores the permutation `p`. The result
  // is `nullptr` if the permutation does not exist.
  const PermutationPtr& permutationMember(Permutation::Enum p) const;

  void writeConfiguration() const;
  void readConfiguration();

  // initialize the index-build-time settings for the vocabulary
  void readIndexBuilderSettings();

  /**
   * Delete a temporary file unless the keepTempFiles_ flag is set
   * @param path
   */
  void deleteTemporaryFile(const std::string& path);

  // Return the filename where the patterns are stored.
  std::string getPatternFilename() const;

 public:
  // Count the number of "QLever-internal" triples (predicate ql:langtag or
  // predicate starts with @) and all other triples (that were actually part of
  // the input).
  NumNormalAndInternal numTriples() const;

  using BlocksOfTriples = ad_utility::InputRangeTypeErased<IdTableStatic<0>>;

  // The sorted input of a pair of permutations that is written directly from
  // the chunks of the parallel merge of the `sorter_` (instead of from a
  // sequential range of sorted blocks), see
  // `index/chunkwisePermutationWriter/ChunkwisePermutationWriter.h`. The
  // callbacks for such an input are invoked concurrently and in an arbitrary
  // order of the blocks (see `createPermutationPairImpl`). With
  // `removeDuplicates_` set to `RemoveDuplicates::True`, consecutive duplicate
  // rows are removed first (like `ad_utility::uniqueBlockView` does for a
  // sequential input).
  enum struct RemoveDuplicates { False, True };
  template <typename Sorter>
  struct ChunkwiseInput {
    Sorter& sorter_;
    RemoveDuplicates removeDuplicates_;

    // NOTE: This constructor enables the class template argument deduction,
    // which C++17 doesn't support for aggregates.
    ChunkwiseInput(Sorter& sorter, RemoveDuplicates removeDuplicates)
        : sorter_{sorter}, removeDuplicates_{removeDuplicates} {}
  };

  // Functions to create the pairs of permutations during the index build. Each
  // of them takes the following arguments:
  // * `sortedInput`  The input, must be sorted by the first permutation in the
  //    function name. It is either a `BlocksOfTriples` or a `ChunkwiseInput`
  //    (see above and `createPermutationPairImpl`).
  // * `nextSorter` An external sorter to which all the blocks of the input are
  //    pushed. Typically used to set up the sorting for the subsequent pair of
  //    permutations.

  // Create the SPO and SOP permutations. Additionally, count the number of
  // distinct actual (not internal) subjects in the input and write it to the
  // metadata. Also builds the patterns if specified, which is not possible
  // for a `ChunkwiseInput`, because the pattern creation needs the triples in
  // order.
  CPP_template(typename Input, typename... NextSorter)(
      requires(sizeof...(NextSorter) <= 1))
  std::optional<PatternCreator::TripleSorter> createSPOAndSOP(
      size_t numColumns, Input sortedTriples, NextSorter&... nextSorter);

  // Create the OSP and OPS permutations. Additionally, count the number of
  // distinct objects and write it to the metadata.
  CPP_template(typename Input, typename... NextSorter)(
      requires(sizeof...(NextSorter) <= 1))
  void createOSPAndOPS(size_t numColumns, Input sortedTriples,
                       NextSorter&... nextSorter);

  // Create the PSO and POS permutations. Additionally, count the number of
  // distinct predicates and the number of actual triples and write them to the
  // metadata. The meta-data JSON file for the index statistics will only be
  // written iff `doWriteConfiguration` is true. That parameter is set to
  // `false` when building the additional permutations for the internal triples.
  CPP_template(typename Input, typename... NextSorter)(
      requires(sizeof...(NextSorter) <= 1))
  void createPSOAndPOSImpl(size_t numColumns, Input sortedTriples,
                           bool doWriteConfiguration,
                           NextSorter&... nextSorter);

  // Call `createPSOAndPOSImpl` with the given arguments and with
  // `doWriteConfiguration` set to `true` (see above).
  CPP_template(typename Input, typename... NextSorter)(
      requires(sizeof...(NextSorter) <= 1))
  void createPSOAndPOS(size_t numColumns, Input sortedTriples,
                       NextSorter&... nextSorter);

  // Create the internal PSO and POS permutations from the sorted internal
  // triples. Return `(numInternalTriples, numInternalPredicates)`.
  template <typename InternalTriplePsoSorter>
  std::pair<size_t, size_t> createInternalPSOandPOS(
      InternalTriplePsoSorter&& internalTriplesPsoSorter);

  // Set up one of the permutation sorters with the appropriate memory limit.
  // The `permutationName` is used to determine the filename and must be unique
  // for each call during one index build.
  template <typename Comparator, size_t N = NumColumnsIndexBuilding>
  ExternalSorter<Comparator, N> makeSorter(
      std::string_view permutationName) const;
  // Same as the same function, but return a `unique_ptr`. If `memory` is
  // given, it replaces the default share of the memory limit.
  template <typename Comparator, size_t N = NumColumnsIndexBuilding>
  std::unique_ptr<ExternalSorter<Comparator, N>> makeSorterPtr(
      std::string_view permutationName,
      std::optional<ad_utility::MemorySize> memory = std::nullopt) const;
  // The common implementation of the above two functions.
  template <typename Comparator, size_t N, bool returnPtr>
  auto makeSorterImpl(
      std::string_view permutationName,
      std::optional<ad_utility::MemorySize> memory = std::nullopt) const;

  // Aliases for the three functions above that should be consistently used.
  // They assert that the order of the permutations as communicated by the
  // function names are consistent with the aliases for the sorters, i.e. that
  // `createFirstPermutationPair` corresponds to the `FirstPermutation`.

  // The `createFirstPermutationPair` must only be called if all the six
  // permutations are built, in which case the Sxx permutations are built first
  // because we need the patterns. If only the PSO and POS permutations are
  // built, `createPSOAndPOS` is called directly instead (see
  // `createFromFilesAfterPreparation`).
  template <typename... Args>
  std::optional<PatternCreator::TripleSorter> createFirstPermutationPair(
      Args&&... args) {
    static_assert(std::is_same_v<FirstPermutation, SortBySPO>);
    static_assert(std::is_same_v<SecondPermutation, SortByOSP>);
    AD_CORRECTNESS_CHECK(buildsAllNonGraphPermutations());
    return createSPOAndSOP(AD_FWD(args)...);
  }

  template <typename... Args>
  void createSecondPermutationPair(Args&&... args) {
    static_assert(std::is_same_v<SecondPermutation, SortByOSP>);
    return createOSPAndOPS(AD_FWD(args)...);
  }

  template <typename... Args>
  void createThirdPermutationPair(Args&&... args) {
    static_assert(std::is_same_v<ThirdPermutation, SortByPSO>);
    return createPSOAndPOS(AD_FWD(args)...);
  }

  // Build the OSP and OPS permutations from the output of the `PatternCreator`.
  // The permutations will have two additional columns: The subject pattern of
  // the subject (which is already created by the `PatternCreator`) and the
  // subject pattern of the object (which is created by this function). Return
  // these five columns sorted by PSO, to be used as an input for building the
  // PSO and POS permutations.
  template <typename InternalTripleSorter>
  std::unique_ptr<ExternalSorter<SortByPSO, NumColumnsIndexBuilding + 2>>
  buildOspWithPatterns(PatternCreator::TripleSorter sortersFromPatternCreator,
                       InternalTripleSorter& internalTripleSorter);

  // During the index, building add the number of internal triples and internal
  // predicates to the configuration. Note: the number of internal objects and
  // subjects will always remain zero, because we have no cheap way of computing
  // them.
  void addInternalStatisticsToConfiguration(size_t numTriplesInternal,
                                            size_t numPredicatesInternal);

  // Update `InputFileSpecification` based on `parallelParsingSpecifiedViaJson`
  // and write a summary to the log.
  static void updateInputFileSpecificationsAndLog(
      std::vector<Index::InputFileSpecification>& spec,
      std::optional<bool> parallelParsingSpecifiedViaJson);

  void storeTextScoringParamsInConfiguration(TextScoringMetric scoringMetric,
                                             float b, float k);

  // Overwrite the config of this instance of `IndexImpl` with the config of
  // `other`, adjusting the name to `newName` and the statistics to
  // `newStats`. The pattern statistics are copied from `other`, matching the
  // patterns, which the rebuild also copies from `other`.
  void loadConfigFromOldIndex(const std::string& newName,
                              const IndexImpl& other,
                              const nlohmann::json& newStats);

  // Write the stored in-memory patterns to a pattern file.
  void writePatternsToFile() const;

  // Helper function to count the number of distinct Ids in a sorted IdTable.
  // `lastId` is used to keep track of the last seen Id between multiple calls
  // for subsequent tables and `counter` is the counter that is incremented.
  // This function is only exposed for testing.
  static void countDistinct(std::optional<Id>& lastId, size_t& counter,
                            const IdTable& table);

  // Recompute the statistics about the index based on the passed located
  // triples shared state. The permutations are scanned on the `executor`.
  // `progress` is called (possibly from several threads) with the
  // number of newly scanned rows; this is used by the index rebuild for
  // progress reporting and defaults to a no-op.
  nlohmann::json recomputeStatistics(
      const LocatedTriplesSharedState& locatedTriplesSharedState,
      qlever::Executor executor,
      const std::function<void(size_t)>& progress = ad_utility::noop) const;
};

#endif  // QLEVER_SRC_INDEX_INDEXIMPL_H
