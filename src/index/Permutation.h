// Copyright 2018 - 2026 The QLever Authors, in particular:
//
// 2018 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2025 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_PERMUTATION_H
#define QLEVER_SRC_INDEX_PERMUTATION_H

#include <array>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "backports/span.h"
#include "engine/VariableToColumnMap.h"
#include "global/Constants.h"
#include "index/CompressedRelationReader.h"
#include "index/IndexMetaData.h"
#include "index/KeyOrder.h"
#include "parser/data/LimitOffsetClause.h"
#include "util/CancellationHandle.h"
#include "util/EnumSize.h"
#include "util/Executor.h"
#include "util/File.h"
#include "util/HashSet.h"
#include "util/Log.h"

// Forward declaration of `IdTable`
class IdTable;
// Forward declaration of `LocatedTriplesPerBlock`
class LocatedTriplesPerBlock;
struct LocatedTriplesState;
class DeltaTriples;
// Forward declaration for reference to owning `MaterializedView`.
class MaterializedView;

// Helper class to store static properties of the different permutations to
// avoid code duplication.
class Permutation {
 public:
  using KeyOrder = qlever::KeyOrder;
  // Identifiers for the 24 possible orders of the four columns subject (S),
  // predicate (P), object (O), and graph (G). The six permutations with the
  // graph as the last column are named by their first three columns only (for
  // example, `PSO` is the order P, S, O, G); they come first and keep the
  // values they had when they were the only permutations. The other 18 are
  // named by all four columns.
  enum struct Enum : uint8_t {
    PSO,
    POS,
    SPO,
    SOP,
    OPS,
    OSP,
    GSPO,
    GSOP,
    GPSO,
    GPOS,
    GOSP,
    GOPS,
    SGPO,
    SGOP,
    PGSO,
    PGOS,
    OGSP,
    OGPS,
    SPGO,
    SOGP,
    PSGO,
    POGS,
    OSGP,
    OPGS
  };
  QLEVER_NESTED_ENUM_SIZE(Enum, 24);
  // Unfortunately there is a bug in GCC that doesn't allow use to simply use
  // `using enum`.
  static constexpr auto PSO = Enum::PSO;
  static constexpr auto POS = Enum::POS;
  static constexpr auto SPO = Enum::SPO;
  static constexpr auto SOP = Enum::SOP;
  static constexpr auto OPS = Enum::OPS;
  static constexpr auto OSP = Enum::OSP;
  // All 24 permutations, in the order of their values.
  static constexpr std::array<Enum, 24> ALL = [] {
    std::array<Enum, 24> result{};
    for (size_t i = 0; i < result.size(); ++i) {
      result[i] = static_cast<Enum>(i);
    }
    return result;
  }();
  // The permutations that have an attached internal permutation.
  static constexpr std::array<Enum, 2> INTERNAL{Enum::PSO, Enum::POS};
  // The permutations that do not contain the graph as an explicit column (the
  // graph is always their last column, see `hasGraphLast`).
  static constexpr std::array<Enum, 6> PERMUTATIONS_WITHOUT_GRAPH{
      Enum::PSO, Enum::POS, Enum::SPO, Enum::SOP, Enum::OPS, Enum::OSP};
  // The PSO and POS permutations. Every index has them, and they are always
  // loaded (see `checkContainsPsoAndPos`). An index that has only these is
  // the "legacy" index without the other permutations.
  static constexpr std::array<Enum, 2> PSO_AND_POS{Enum::PSO, Enum::POS};
  // The pairs of twin permutations among the `PERMUTATIONS_WITHOUT_GRAPH`,
  // which have the same first column and the other two columns swapped. Twins
  // are written together, because the multiplicities of the last column of one
  // can only be computed from the other. For the twin of an arbitrary
  // permutation see `twin`.
  static constexpr std::array<std::pair<Enum, Enum>, 3> TWIN_PAIRS{
      {{Enum::PSO, Enum::POS}, {Enum::SPO, Enum::SOP}, {Enum::OPS, Enum::OSP}}};

  template <bool isInternal>
  static constexpr const auto& all() {
    if constexpr (isInternal) {
      return INTERNAL;
    } else {
      return ALL;
    }
  }

  using MetaData = IndexMetaData;
  using Allocator = ad_utility::AllocatorWithLimit<Id>;
  using ColumnIndicesRef = CompressedRelationReader::ColumnIndicesRef;
  using ColumnIndices = CompressedRelationReader::ColumnIndices;
  using CancellationHandle = ad_utility::SharedCancellationHandle;
  using ScanSpecAndBlocks = CompressedRelationReader::ScanSpecAndBlocks;

  // The permutation type. It is required by `IndexScan` for determining the
  // correct semantics.
  enum struct Type { NORMAL, INTERNAL, MATERIALIZED_VIEW };

  // Convert a permutation to the corresponding string, etc. `PSO` is converted
  // to "PSO" and `GSPO` to "GSPO".
  static std::string_view toString(Enum permutation);

  // Inverse of `toString`. Additionally accept the explicit four-letter names
  // of the permutations that have the graph as the last column (e.g. "PSOG"
  // for `PSO`). The parsing is case-insensitive. Throw if the `name` does not
  // denote a permutation.
  static Enum fromString(std::string_view name);

  // Return the permutation that has the given `keyOrder`.
  static Enum fromKeyOrder(const KeyOrder& keyOrder);

  // Return true iff the graph is the last column of the `permutation`.
  static bool hasGraphLast(Enum permutation);

  // Return the twin of the `permutation`, which has the same first and last
  // column, and the second and third column swapped (e.g. `SOP` for `SPO` and
  // `GPSO` for `GSPO`). The two are always written together, because the
  // multiplicities of the third column of a permutation are those of the
  // second column of its twin.
  static Enum twin(Enum permutation);

  // Convert each of the `permutations` via `toString`.
  static std::vector<std::string> toStrings(ql::span<const Enum> permutations);

  // Return true iff the `permutations` contain all of `PSO_AND_POS`.
  static bool containsPsoAndPos(ql::span<const Enum> permutations);

  // Throw an exception with a readable message if the `permutations` do not
  // contain all of `PSO_AND_POS`.
  static void checkContainsPsoAndPos(ql::span<const Enum> permutations);

  // Return true iff the `permutations` contain exactly the elements of
  // `expected` (in any order, duplicates are ignored).
  static bool isSameSet(ql::span<const Enum> permutations,
                        ql::span<const Enum> expected);

  // Return the paths of the files that store `permutation` for the index with
  // the given `onDiskBase` (the permutation file and its `.meta` file). For the
  // files of an internal permutation, pass the base name with the
  // `QLEVER_INTERNAL_INDEX_INFIX` already appended.
  static std::vector<ql::filesystem::path> fileNames(
      Enum permutation, std::string_view onDiskBase);

  // Convert a permutation to the corresponding permutation of [0, 1, 2, 3]
  // (S=0, P=1, O=2, G=3), etc. `PSO` is converted to [1, 0, 2, 3].
  static KeyOrder toKeyOrder(Enum permutation);

  // Construct a `Permutation`. If the `readableName` is not set,
  // `toString(permutation)` is used.
  explicit Permutation(Enum permutation, Allocator allocator,
                       std::optional<std::string> readableName = std::nullopt);

  // Everything that has to be done when reading an index from disk.
  //
  // With `logRegistration` set to `false`, the "Registered ... permutation"
  // message is not logged. That is for callers that load several permutations
  // and write a progress bar of their own, which such a message would
  // interrupt.
  void loadFromDisk(
      const std::string& onDiskBase, bool loadInternalPermutation = false,
      Type permutationType = Type::NORMAL,
      ad_utility::HashSet<ColumnIndex> possiblyUndefinedColumns = {},
      bool logRegistration = true);

  // Set the original metadata for the delta triples. This also sets the
  // metadata for internal permutation if present.
  void setOriginalMetadataForDeltaTriples(DeltaTriples& deltaTriples) const;

  // For a given ID for the col0, retrieve all IDs of the col1 and col2.
  // If `col1Id` is specified, only the col2 is returned for triples that
  // additionally have the specified col1. This is just a thin wrapper around
  // `CompressedRelationReader::scan`, which reads the blocks on the
  // `executor` (see there, also for the `columnSubset`).
  IdTable scan(const ScanSpecAndBlocks& scanSpecAndBlocks,
               ColumnIndicesRef additionalColumns,
               const CancellationHandle& cancellationHandle,
               const LocatedTriplesState& locatedTriplesState,
               qlever::Executor executor,
               const LimitOffsetClause& limitOffset = {},
               std::optional<ColumnIndices> columnSubset = std::nullopt) const;

  // For a given relation, determine the `col1Id`s and their counts. This is
  // used for `computeGroupByObjectWithCount`. The `col0Id` must have metadata
  // in `meta_`. The blocks are read on the `executor`, see
  // `CompressedRelationReader::getDistinctColIdsAndCounts`.
  IdTable getDistinctCol1IdsAndCounts(
      Id col0Id, const CancellationHandle& cancellationHandle,
      const LocatedTriplesState& locatedTriplesState, qlever::Executor executor,
      const LimitOffsetClause& limitOffset) const;

  IdTable getDistinctCol0IdsAndCounts(
      const CancellationHandle& cancellationHandle,
      const LocatedTriplesState& locatedTriplesState, qlever::Executor executor,
      const LimitOffsetClause& limitOffset) const;

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  // Lazily compute the distinct `col0Id`s of a full scan of this permutation.
  // The `scanSpec` must not fix any of the columns, it is only used for its
  // graph filter. See `CompressedRelationReader::getDistinctCol0Ids` for the
  // exact semantics of `addGraphColumn` and `idFilter`.
  //
  // NOTE: `locatedTriplesState` and the `executor` (on which the blocks are
  // read) have to be kept alive until the returned generator has been fully
  // consumed.
  cppcoro::generator<IdTable, CompressedRelationReader::LazyScanMetadata>
  getDistinctCol0Ids(const ScanSpecification& scanSpec, bool addGraphColumn,
                     std::optional<std::vector<Id>> idFilter,
                     const CancellationHandle& cancellationHandle,
                     const LocatedTriplesState& locatedTriplesState,
                     qlever::Executor executor) const;
#endif

  // Typedef to propagate the `MetadataAndblocks` and `IdTableGenerator` type.
  using MetadataAndBlocks =
      CompressedRelationReader::ScanSpecAndBlocksAndBounds;

  // The function `lazyScan` is similar to `scan` (see above) with
  // the following differences:
  // - The result is returned as a lazy generator of blocks.
  // - The join-specific prefiltered block metadata must be given manually. It
  //   can be obtained via the `getMetadataAndBlocks` function below
  //   and then be prefiltered. The blocks must be given in ascending order
  //   and must only contain blocks that contain the given `col0Id` (combined
  //   with the `col1Id` if specified), else the behavior is
  //   undefined.
  // - In all other cases, the block metadata (optionally generally prefiltered
  //   via `PrefilterExpression`) is already contained as `BlockMetadataRanges`
  //   in `ScanSpecAndBlocks`. The `BlockMetadatRanges` of the
  //   `ScanSpecAndBlocks` are ignored for scanning if `optBlocks` contains the
  //   join-specific prefiltered block metadata.
  // - The blocks are read and decompressed on the `executor`, see
  //   `CompressedRelationReader::lazyScan` for the requirements.
  //
  // TODO<joka921> We should only communicate this interface via the
  // `ScanSpecAndBlocksAndBounds` class and make this a strong class that always
  // maintains its invariants.
  CompressedRelationReader::IdTableGeneratorInputRange lazyScan(
      const ScanSpecAndBlocks& scanSpecAndBlocks,
      std::optional<std::vector<CompressedBlockMetadata>> optBlocks,
      ColumnIndicesRef additionalColumns,
      const CancellationHandle& cancellationHandle,
      const LocatedTriplesState& locatedTriplesState, qlever::Executor executor,
      const LimitOffsetClause& limitOffset = {},
      std::optional<ColumnIndices> columnSubset = std::nullopt) const;

  // A lazy scan together with the independent `CompressedRelationReader` it
  // reads from. The `reader_` owns the file handle and allocator that `blocks_`
  // borrows from, so it must be kept alive for as long as `blocks_` is used.
  struct LazyScanWithReader {
    std::unique_ptr<CompressedRelationReader> reader_;
    CompressedRelationReader::IdTableGeneratorInputRange blocks_;
  };

  // Like `lazyScan` above, but the scan is performed through a freshly created
  // `CompressedRelationReader` with an unlimited-memory allocator instead of
  // this permutation's shared reader. This allows the scan to run independently
  // of memory constraints imposed on most queries. The blocks are read on the
  // `executor`; the runtime index rebuild uses this to throttle its read
  // parallelism (and hence peak CPU) without affecting queries.
  LazyScanWithReader lazyScanWithUnlimitedReader(
      const ScanSpecAndBlocks& scanSpecAndBlocks,
      ColumnIndicesRef additionalColumns,
      const CancellationHandle& cancellationHandle,
      const LocatedTriplesState& locatedTriplesState,
      qlever::Executor executor) const;

  // Returns the corresponding `CompressedRelationReader::ScanSpecAndBlocks`
  // with relevant `BlockMetadataRanges`.
  ScanSpecAndBlocks getScanSpecAndBlocks(
      const ScanSpecification& scanSpec,
      const LocatedTriplesState& locatedTriplesState) const;

  std::optional<CompressedRelationMetadata> getMetadata(
      Id col0Id, const LocatedTriplesState& locatedTriplesState) const;

  // Return the metadata for the scan specified by the `scanSpecification`
  // along with the metadata for all the blocks that are relevant for this
  // scan. If there are no matching blocks (meaning that the scan result will
  // be empty) return `nullopt`.
  std::optional<MetadataAndBlocks> getMetadataAndBlocks(
      const ScanSpecAndBlocks& scanSpecAndBlocks,
      const LocatedTriplesState& locatedTriplesState) const;

  // Get the exact size of the result of a scan, taking into account the
  // given located triples. This requires an exact location of the delta
  // triples within the respective blocks (see
  // `CompressedRelationReader::getResultSizeOfScan`).
  size_t getResultSizeOfScan(
      const ScanSpecAndBlocks& scanSpecAndBlocks,
      const LocatedTriplesState& locatedTriplesState,
      const CancellationHandle& cancellationHandle) const;

  // Get a lower and upper bound for the size of the result of a scan, taking
  // into account the given `deltaTriples`. For this call, it is enough that
  // each delta triple know to which block it belongs.
  std::pair<size_t, size_t> getSizeEstimateForScan(
      const ScanSpecAndBlocks& scanSpecAndBlocks,
      const LocatedTriplesState& locatedTriplesState) const;

  // _______________________________________________________
  void setKbName(const std::string& name) { meta_.setName(name); }

  // _______________________________________________________
  const std::string& getKbName() const { return meta_.getName(); }

  // _______________________________________________________
  const std::string& readableName() const { return readableName_; }

  // _______________________________________________________
  const std::string& onDiskBase() const { return onDiskBase_; }

  // _______________________________________________________
  const std::string& fileSuffix() const { return fileSuffix_; }

  // _______________________________________________________
  const KeyOrder& keyOrder() const { return keyOrder_; }

  // _______________________________________________________
  const bool& isLoaded() const { return isLoaded_; }

  // _______________________________________________________
  const MetaData& metaData() const { return meta_; }

  // _______________________________________________________
  Type permutationType() const { return permutationType_; }

  // Returns the number of triples in the permutation excluding updates (located
  // triples).
  size_t numTriples() const { return metaData().totalElements(); }

  // From the given snapshot, get the located triples for this permutation. Note
  // that for materialized views, this must not be the global
  // `LocatedTriplesState`, instead they must use their own
  // `LocatedTriplesState` provided by the `MaterializedView` object.
  const LocatedTriplesPerBlock& getLocatedTriplesForPermutation(
      const LocatedTriplesState& locatedTriplesState) const;

  // From the given snapshot, get the augmented block metadata for this
  // permutation.
  BlockMetadataRanges getAugmentedMetadataForPermutation(
      const LocatedTriplesState& locatedTriplesState) const;

  const CompressedRelationReader& reader() const { return reader_.value(); }

  Enum permutation() const { return permutation_; }

  // Provide const access to a linked internal permutation. If no internal
  // permutation is available, this function throws an exception.
  const Permutation& internalPermutation() const;

  // If this permutation is owned by a `MaterializedView`, set a back-reference
  // to the `MaterializedView`.
  void setMaterializedView(std::weak_ptr<const MaterializedView> view);

  // If this permutation is owned by a `MaterializedView`, return a shared
  // pointer to it. Returns `nullptr` if no view is connected or if the view
  // has already been destroyed.
  std::shared_ptr<const MaterializedView> materializedView() const;

  // Check whether a column was marked to possibly contain undef values.
  ColumnIndexAndTypeInfo::UndefStatus getColumnUndefStatus(
      ColumnIndex col) const;

 private:
  // Throw a `std::runtime_error` that names this permutation if it was not
  // loaded (see `loadFromDisk`), for example for a `Qlever` instance that was
  // loaded from a blob of the named result cache. Called by the entry points
  // of the scans, so that such queries fail with a readable message instead of
  // an assertion deep inside the scan.
  void throwIfNotLoaded() const;

  // Common implementation of the two `lazyScan` overloads above. Performs the
  // scan through the given `reader`, which may either be this permutation's
  // shared reader or an independently created one.
  CompressedRelationReader::IdTableGeneratorInputRange lazyScanImpl(
      const CompressedRelationReader& reader,
      const ScanSpecAndBlocks& scanSpecAndBlocks,
      std::optional<std::vector<CompressedBlockMetadata>> optBlocks,
      ColumnIndicesRef additionalColumns,
      const CancellationHandle& cancellationHandle,
      const LocatedTriplesState& locatedTriplesState, qlever::Executor executor,
      const LimitOffsetClause& limitOffset,
      std::optional<ColumnIndices> columnSubset) const;

  // The base filename of the permutation without the suffix below
  std::string onDiskBase_;
  // Readable name for this permutation, e.g., `POS`.
  std::string readableName_;
  // File name suffix for this permutation, e.g., `.pos`.
  std::string fileSuffix_;
  // The order of the four components (S=0, P=1, O=2, G=3) in this
  // permutation, e.g., `{1, 0, 2, 3}` for `PSO`.
  KeyOrder keyOrder_;
  // The metadata for this permutation.
  MetaData meta_;

  // This member is `optional` because we initialize it in a deferred way in
  // the `loadFromDisk` method.
  std::optional<CompressedRelationReader> reader_;
  Allocator allocator_;

  bool isLoaded_ = false;

  Enum permutation_;
  std::unique_ptr<Permutation> internalPermutation_ = nullptr;

  Type permutationType_ = Type::NORMAL;

  // If this permutation is owned by a `MaterializedView`, store a reference
  // back to the view.
  std::weak_ptr<const MaterializedView> materializedView_;

  // For materialized views unlike the regular index permutations, some columns
  // may be undefined.
  ad_utility::HashSet<ColumnIndex> possiblyUndefinedColumns_;
};

#endif  // QLEVER_SRC_INDEX_PERMUTATION_H
