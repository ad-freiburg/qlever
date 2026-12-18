// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_PERMUTATIONSBUILDER_H
#define QLEVER_SRC_INDEX_PERMUTATIONSBUILDER_H

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "engine/idTable/CompressedExternalIdTable.h"
#include "global/Id.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/ExternalSortFunctors.h"
#include "index/IndexPermutationWriter.h"
#include "index/PatternCreator.h"
#include "index/Permutation.h"
#include "index/PermutationPairSorter.h"
#include "util/AllocatorWithLimit.h"

// The sorter for the QLever-internal triples of the index build, sorted by
// PSO.
using InternalTriplesSorter =
    ad_utility::CompressedExternalIdTableSorter<SortByPSO,
                                                NumColumnsIndexBuilding>;

// Store the "normal" triples sorted by the first permutation, together with
// the additional "internal" triples, sorted by PSO.
struct FirstPermutationSorterAndInternalTriplesAsPso {
  using SorterPtr = std::unique_ptr<PermutationPairSorter>;
  SorterPtr firstPermutationSorter_;
  std::unique_ptr<InternalTriplesSorter> internalTriplesPso_;
};

// The final pass of the index build, which writes all the permutations (and
// the patterns, if requested) from the sorted ID triples. Usage: push all the
// triples to the sorters from `makeInputSorters` and then call `build`.
class PermutationsBuilder {
 public:
  using SortedTriples = IndexPermutationWriter::SortedTriples;
  using BlocksOfTriples = IndexPermutationWriter::BlocksOfTriples;
  using ChunkwiseInput = IndexPermutationWriter::ChunkwiseInput;
  using RemoveDuplicates = IndexPermutationWriter::RemoveDuplicates;

  // The settings for building the patterns.
  struct PatternSettings {
    // The file to which the patterns are written.
    std::string filename_;
    // The ID of the internal `ql:has-pattern` predicate.
    Id hasPatternPredicate_;
    // The ID of the graph of the QLever-internal triples.
    Id internalGraph_;
  };

  // The settings of the builder.
  struct Config {
    IndexPermutationWriter::Config writer_;
    ad_utility::AllocatorWithLimit<Id> allocator_;
    // The permutations to build, which must contain PSO and POS.
    std::vector<Permutation::Enum> permutationsToBuild_;
    // The patterns are built iff this is set, which requires all six
    // permutations.
    std::optional<PatternSettings> patterns_;
    // The index of the prefix of the IRIs of new graphs (see
    // `QLEVER_NEW_GRAPH_PREFIX`) in the `EncodedIriManager` of the index.
    Id::PayloadType newGraphPrefixIndex_;
  };

  // The statistics of the triples, which are computed while the permutations
  // are written.
  struct Statistics {
    // The number of distinct subjects and objects, which are only known iff
    // the SPO and SOP, or the OSP and OPS permutations are built,
    // respectively.
    std::optional<size_t> numSubjects_;
    std::optional<size_t> numObjects_;
    size_t numPredicates_ = 0;
    size_t numTriples_ = 0;
    size_t numPredicatesInternal_ = 0;
    size_t numTriplesInternal_ = 0;
    // The smallest index of a new graph (see `GraphNameManager`) that is not
    // used by any of the triples.
    uint64_t nextAvailableGraphIndex_ = 1;
  };

  // The pairs of permutations that are written, each identified by the
  // permutation with the sort order of its sorter (see
  // `makePermutationPairSorter`), in the order in which they are written.
  static constexpr std::array<Permutation::Enum, 3> PERMUTATION_PAIRS{
      Permutation::SPO, Permutation::OSP, Permutation::PSO};

 private:
  Config config_;
  IndexPermutationWriter writer_;
  Statistics statistics_;

 public:
  explicit PermutationsBuilder(Config config);

  // Create the sorters to which the triples have to be pushed before `build`
  // is called.
  FirstPermutationSorterAndInternalTriplesAsPso makeInputSorters() const;

  // Write all the permutations (and the patterns, see `Config::patterns_`)
  // from the `sorters`, which have to be created by `makeInputSorters`.
  // Return the statistics of the triples. May only be called once.
  Statistics build(FirstPermutationSorterAndInternalTriplesAsPso sorters);

 private:
  // Return those of the `PERMUTATION_PAIRS` for which at least one of the two
  // permutations is built, in the same order. The last one is always PSO.
  std::vector<Permutation::Enum> permutationPairsToBuild() const;

  // Return the name of the file of a sorter. The `name` must be unique for
  // each sorter of one index build.
  std::string sorterFilename(std::string_view name) const;

  // Set up the sorter for the pair of permutations that starts with `pair`
  // with `numColumns` columns (see `makePermutationPairSorter`), named after
  // the `pair`.
  std::unique_ptr<PermutationPairSorter> makeSorterForPair(
      Permutation::Enum pair,
      size_t numColumns = NumColumnsIndexBuilding) const;

  // Functions to create the pairs of permutations. Each of them takes the
  // following arguments:
  // * `sortedTriples`  The input, must be sorted by the first permutation in
  //    the function name (see `IndexPermutationWriter::writePermutationPair`).
  // * `nextSorter` An external sorter to which all the blocks of the input are
  //    pushed (if it is not `nullptr`). Typically used to set up the sorting
  //    for the subsequent pair of permutations.
  // They store the statistics that they compute in `statistics_`.

  // Create the SPO and SOP permutations and count the number of distinct
  // subjects. Also build the patterns if specified and return the sorters
  // from the pattern creation (see `buildOspWithPatterns`). This is not
  // possible for a `ChunkwiseInput`, because the pattern creation needs the
  // triples in order.
  std::optional<PatternCreator::TripleSorter> createSPOAndSOP(
      size_t numColumns, SortedTriples sortedTriples,
      PermutationPairSorter* nextSorter = nullptr);

  // Create the OSP and OPS permutations and count the number of distinct
  // objects.
  void createOSPAndOPS(size_t numColumns, SortedTriples sortedTriples,
                       PermutationPairSorter* nextSorter = nullptr);

  // Create the PSO and POS permutations and count the number of distinct
  // predicates and the number of triples. With `internal` set, these are the
  // permutations of the QLever-internal triples.
  void createPSOAndPOS(size_t numColumns, SortedTriples sortedTriples,
                       bool internal,
                       PermutationPairSorter* nextSorter = nullptr);

  // Create the pair of permutations that starts with `pair` (one of the
  // `PERMUTATION_PAIRS`) via `createSPOAndSOP`, `createOSPAndOPS`, or
  // `createPSOAndPOS`, respectively.
  void createPermutationPairStartingWith(Permutation::Enum pair,
                                         size_t numColumns,
                                         SortedTriples sortedTriples,
                                         PermutationPairSorter* nextSorter);

  // Write the `permutationPairsToBuild` for an index build without patterns,
  // starting with the `firstSorter`, which has to be the sorter of the first
  // of these pairs. Each pair pushes its triples to a new sorter for the next
  // pair, and its own sorter is cleared as soon as the pair is written. All
  // pairs are written directly from the chunks of the merge of their sorter.
  // Only the first sorter can yield duplicate triples, which are removed by
  // the writer of the first pair.
  void createPermutationPairs(
      std::unique_ptr<PermutationPairSorter> firstSorter);

  // Create the internal PSO and POS permutations from the sorted internal
  // triples.
  void createInternalPSOandPOS(InternalTriplesSorter& internalTriplesSorter);

  // Build the OSP and OPS permutations from the output of the `PatternCreator`.
  // The permutations will have two additional columns: The subject pattern of
  // the subject (which is already created by the `PatternCreator`) and the
  // subject pattern of the object (which is created by this function). Return
  // these five columns sorted by PSO, to be used as an input for building the
  // PSO and POS permutations.
  std::unique_ptr<PermutationPairSorter> buildOspWithPatterns(
      PatternCreator::TripleSorter sortersFromPatternCreator,
      InternalTriplesSorter& internalTripleSorter);

  // A pair of permutations is always built completely, so delete the files of
  // those permutations that were built only because their twin was requested
  // (see `Config::permutationsToBuild_`).
  //
  // TODO<joka921> Don't write them in the first place.
  void deletePermutationsThatAreNotBuilt() const;
};

#endif  // QLEVER_SRC_INDEX_PERMUTATIONSBUILDER_H
