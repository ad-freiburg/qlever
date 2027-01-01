//  Copyright 2022, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_TEST_UTIL_INDEXTESTHELPERS_H
#define QLEVER_TEST_UTIL_INDEXTESTHELPERS_H

#include <absl/cleanup/cleanup.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "AllocatorTestHelpers.h"
#include "GTestHelpers.h"
#include "backports/asio.h"
#include "backports/three_way_comparison.h"
#include "engine/QueryExecutionContext.h"
#include "engine/idTable/CompressedExternalIdTable.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/GeoPointEncoding.h"
#include "index/HasWordNormalization.h"
#include "index/Index.h"
#include "index/IndexFormatVersion.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "index/vocabulary/EncodedIriPattern.h"
#include "util/DefaultedHash.h"
#include "util/Executor.h"
#include "util/memorySize/MemorySize.h"

// Several useful functions to quickly set up an `Index` and a
// `QueryExecutionContext` that store a small example knowledge graph. Those can
// be used for unit tests.

namespace ad_utility::testing {
// Set the global `EXTERNAL_ID_TABLE_SORTER_IGNORE_MEMORY_LIMIT_FOR_TESTING`
// flag to `value` and restore its previous value when the returned cleanup is
// destroyed.
//
// NOTE: The flag is global, so setting it without such a cleanup would make
// every test that runs afterwards silently depend on the value that was set
// here.
[[nodiscard]] inline auto setIgnoreMemoryLimit(bool value) {
  bool previousValue =
      ad_utility::EXTERNAL_ID_TABLE_SORTER_IGNORE_MEMORY_LIMIT_FOR_TESTING
          .exchange(value);
  return absl::Cleanup{[previousValue] {
    ad_utility::EXTERNAL_ID_TABLE_SORTER_IGNORE_MEMORY_LIMIT_FOR_TESTING =
        previousValue;
  }};
}

// Return the executor of a single, lazily-initialized thread pool with a single
// thread, which is shared across all tests. It is meant for the tests that only
// need an executor to perform their work on, in particular for the
// `QueryExecutionContext`s of `getQec` (see below).
qlever::Executor singleThreadExecutor();

// Return the executor of a single, lazily-initialized thread pool with several
// threads, which is shared across all tests. It is meant for the tests of
// components whose work runs concurrently on the executor (for example the
// reading ahead of the `CompressedRelationReader` and the parallel writing of
// the `CompressedRelationWriter`), such that this concurrency is actually
// exercised, in particular under the thread sanitizer.
qlever::Executor multiThreadExecutor();

// Return a pointer to a single, lazily-initialized `EncodedIriManager`
// instance shared across all tests.
inline const EncodedIriManager* encodedIriManager() {
  static EncodedIriManager instance;
  return &instance;
}

// Create an empty `Index` object that has certain default settings overwritten
// such that very small indices, as they are typically used for unit tests,
// can be built without a lot of time and memory overhead. Using the parameter
// parserBufferSize the buffer size can be increased, when needed for larger
// tests (like polygon testing in Spatial Joins).
Index makeIndexWithTestSettings(ad_utility::MemorySize parserBufferSize = 1_kB);

// Delete all files of the test index with the given `indexBasename` in the
// current directory, by their common prefix `<indexBasename>.` (the input file
// of the index included). Failures are not logged, because this also runs at
// process exit, when the logging may already be destroyed.
void deleteTestIndexFiles(const std::string& indexBasename);

// A struct, that defines the configuration of an index, and after that,
// a function that takes this struct and creates an index from it.

struct TestIndexConfig {
  using TextScoringMetric = qlever::TextScoringMetric;
  // A turtle string, from which the index is built. If `nullopt`, a default
  // input will be used and the resulting index will have the following
  // properties: Its vocabulary contains the literals `"alpha", "älpha", "A",
  // "Beta"`. These vocabulary entries are expected by the tests for the
  // subclasses of `SparqlExpression`. The concrete triple contents are
  // currently used in `GroupByTest.cpp`.
  std::optional<std::string> turtleInput = std::nullopt;
  bool loadAllPermutations = true;
  // If set, exactly these permutations are built and loaded (see
  // `IndexImpl::permutationsToBuildOrLoad`), and `loadAllPermutations` is
  // ignored.
  std::optional<std::vector<Permutation::Enum>> permutations = std::nullopt;
  bool usePatterns = true;
  bool usePrefixCompression = true;
  size_t rowsPerBlock = 2;
  bool createTextIndex = false;
  bool addWordsFromLiterals = true;
  std::optional<std::pair<std::string, std::string>>
      contentsOfWordsFileAndDocsfile = std::nullopt;
  // The following buffer size can be increased, if larger triples are to be
  // parsed
  //(like large geometry literals for testing spatial operations).
  ad_utility::MemorySize parserBufferSize = 1_kB;
  std::optional<TextScoringMetric> scoringMetric = std::nullopt;
  std::optional<std::pair<float, float>> bAndKParam = std::nullopt;
  qlever::Filetype indexType = qlever::Filetype::Turtle;
  std::optional<VocabularyType> vocabularyType = std::nullopt;
  std::optional<std::vector<std::string>> encodedPrefixesWithoutAngleBrackets =
      std::nullopt;
  // The general patterns for IRIs that are encoded directly in an `Id`, see
  // `index/vocabulary/EncodedIriPattern.h`.
  std::vector<encodedIri::Pattern> encodedIriPatterns{};
  // If true, add `ql:has-word` triples for each word in each literal during
  // index building.
  bool addHasWordTriples = false;
  // The normalization of the words of the `ql:has-word` triples.
  ad_utility::HasWordNormalization hasWordNormalization =
      ad_utility::HasWordNormalization::Lowercase;
  // The predicates to which the `ql:has-word` triples are restricted (see
  // `IndexImpl::setHasWordRestrictPredicates`).
  std::vector<std::string> hasWordRestrictPredicates;
  // The words of the secondary vocabulary of the index (see
  // `index/vocabulary/SecondaryVocabulary.h`). They have to be sorted and
  // pairwise distinct (see `SecondaryVocabulary::appendSegment`), and must not
  // be contained in `turtleInput`, because the secondary vocabulary is
  // disjoint from the vocabulary of the main index.
  //
  // NOTE: A secondary vocabulary is currently only created for testing (see
  // `IndexImpl::setSecondaryVocab`), which is what this member does.
  std::optional<std::vector<std::string>> secondaryVocabWords = std::nullopt;
  // The number of threads used during the index build (see
  // `Index::createFromFiles`).
  size_t numThreads = std::max<size_t>(1, std::thread::hardware_concurrency());
  // If set, the input is parsed in parallel (`true`) or serially (`false`), as
  // if specified on the command line of `qlever-index`. If `nullopt`, a single
  // input file is parsed in parallel for reasons of backward compatibility (see
  // `IndexImpl::updateInputFileSpecificationsAndLog`).
  std::optional<bool> parseInParallel = std::nullopt;
  // Additional entries for the settings JSON of the index build (see
  // `IndexImpl::readIndexBuilderSettings`) as pairs of a key and a value in
  // JSON syntax (so a string value has to be quoted).
  std::vector<std::pair<std::string, std::string>> additionalSettings;
  // The encoding of the geo points of the index (see
  // `ad_utility::GeoPointEncoding`).
  //
  // NOTE: The encoding is a process-wide setting (see `GeoPoint::encoding`),
  // which building or loading an index changes. A test that uses `LatMajor`
  // should therefore not use the cached `getQec`, and restore the encoding.
  ad_utility::GeoPointEncoding geoPointEncoding =
      ad_utility::GeoPointEncoding::ZOrder;
  // Build the geometry store of the geo vocabulary (see
  // `GeoVocabulary::setBuildGeometryStore`).
  bool buildGeometryStore = false;

  // A very typical use case is to only specify the turtle input, and leave all
  // the other members as the default. We therefore have a dedicated constructor
  // for this case.
  TestIndexConfig() = default;
  explicit TestIndexConfig(std::string turtleKgInput)
      : turtleInput{std::move(turtleKgInput)} {}

  // Return the permutations to build and load according to `permutations` and
  // `loadAllPermutations`.
  std::optional<std::vector<Permutation::Enum>> permutationsToBuildOrLoad()
      const {
    if (permutations.has_value()) {
      return permutations;
    }
    if (loadAllPermutations) {
      return std::nullopt;
    }
    return ::ranges::to_vector(Permutation::PSO_AND_POS);
  }

  // Hashing.
  QL_DEFINE_DEFAULTED_HASH(TestIndexConfig, turtleInput, loadAllPermutations,
                           permutations, usePatterns, usePrefixCompression,
                           rowsPerBlock, createTextIndex, addWordsFromLiterals,
                           contentsOfWordsFileAndDocsfile, parserBufferSize,
                           scoringMetric, bAndKParam, indexType, vocabularyType,
                           encodedPrefixesWithoutAngleBrackets,
                           encodedIriPatterns, addHasWordTriples,
                           hasWordNormalization, hasWordRestrictPredicates,
                           secondaryVocabWords, numThreads, parseInParallel,
                           additionalSettings, geoPointEncoding,
                           buildGeometryStore)
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(
      TestIndexConfig, turtleInput, loadAllPermutations, permutations,
      usePatterns, usePrefixCompression, rowsPerBlock, createTextIndex,
      addWordsFromLiterals, contentsOfWordsFileAndDocsfile, parserBufferSize,
      scoringMetric, bAndKParam, indexType, vocabularyType,
      encodedPrefixesWithoutAngleBrackets, encodedIriPatterns,
      addHasWordTriples, hasWordNormalization, hasWordRestrictPredicates,
      secondaryVocabWords, numThreads, parseInParallel, additionalSettings,
      geoPointEncoding, buildGeometryStore)
};

// Create a test index at the given `indexBasename` and with the given `config`.
Index makeTestIndex(const std::string& indexBasename, TestIndexConfig config);

// Return the index format version of an index that this version of QLever
// builds with the default settings.
//
// NOTE: In such an index, each known critical setting has its only supported
// value (like the `id-layout`), or else its legacy value.
inline const qlever::IndexFormatVersion& indexFormatVersionOfBuiltIndex() {
  nlohmann::json configuration;
  for (const auto& setting : qlever::knownCriticalSettings) {
    qlever::setCriticalSetting(configuration, setting,
                               setting.supportedValues_.size() == 1
                                   ? setting.supportedValues_.front()
                                   : setting.legacyValue_);
  }
  return qlever::indexFormatVersionForConfiguration(configuration);
}

// Create a test index at the given `indexBasename` and with the given `turtle`
// as input, leave all other settings at the default.
Index makeTestIndex(const std::string& indexBasename, std::string turtle);

// Overloads that derive the basename from the currently running gtest name.
inline Index makeTestIndex(TestIndexConfig config) {
  return makeTestIndex(gtestCurrentTestName(), std::move(config));
}

inline Index makeTestIndex(std::string turtle) {
  return makeTestIndex(gtestCurrentTestName(), std::move(turtle));
}

// Return a static `QueryExecutionContext` that refers to an index that was
// build using `makeTestIndex` (see above). The index (most notably its
// vocabulary) is the only part of the `QueryExecutionContext` that is actually
// relevant for these tests, so the other members are defaulted.
QueryExecutionContext* getQec(TestIndexConfig config);

// Return a static `QueryExecutionContext` that refers to an index that was
// build using `makeTestIndex` (see above) at a basename derived from
// `indexBasenamePrefix` by suffixing it with the test name and the context-map
// size (see implementation). Use this overload if the test needs control over
// the on-disk location (e.g. to verify behaviour on an absolute path).
QueryExecutionContext* getQec(const std::string& indexBasenamePrefix,
                              TestIndexConfig config);

// Overload of `getQec` for the simple case where we only care about the turtle
// input. All other settings are left at their default values.
QueryExecutionContext* getQec(
    std::optional<std::string> turtleInput = std::nullopt,
    std::optional<VocabularyType> vocabularyType = std::nullopt);

// Return a lambda that takes a string and converts it into an ID by looking
// it up in the vocabulary of `index`. An `AD_CONTRACT_CHECK` will fail if the
// string cannot be found in the vocabulary.
std::function<Id(const std::string&)> makeGetId(const Index& index);

}  // namespace ad_utility::testing

#endif  // QLEVER_TEST_UTIL_INDEXTESTHELPERS_H
