// Copyright 2015 - 2024, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Björn Buchhold <buchhold@cs.uni-freiburg.de> [2015 - 2017]
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>

#include <absl/cleanup/cleanup.h>
#include <absl/time/time.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <re2/re2.h>

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>

#include "./WordsAndDocsFileLineCreator.h"
#include "./util/FileTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "CompilationInfo.h"
#include "backports/StartsWithAndEndsWith.h"
#include "backports/algorithm.h"
#include "backports/filesystem.h"
#include "engine/MaterializedViews.h"
#include "global/Constants.h"
#include "global/FileSuffixConstants.h"
#include "index/ExportIds.h"
#include "index/Index.h"
#include "index/IndexFormatConverter.h"
#include "index/IndexFormatVersion.h"
#include "index/IndexImpl.h"
#include "index/Permutation.h"
#include "index/SortConfig.h"
#include "index/vocabulary/VocabularyType.h"
#include "rdfTypes/GeoCellGrid.h"
#include "util/FilesystemHelpers.h"
#include "util/HashSet.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"
#include "util/UnicodeSupport.h"
#include "util/serializer/ByteBufferSerializer.h"

// Multi-threaded, to exercise the concurrency of the tested code.
static constexpr auto executor = &ad_utility::testing::multiThreadExecutor;

using namespace ad_utility::testing;
using namespace std::string_literals;

using ::testing::UnorderedElementsAre;

namespace {
// Create a `QueryExecutionContext` with the given `turtleInput`, and the given
// settings for which permutations to load and whether to use patterns.
auto makeQec(std::string turtleInput, bool loadAllPermutations,
             bool usePatterns) {
  TestIndexConfig config{std::move(turtleInput)};
  config.loadAllPermutations = loadAllPermutations;
  config.usePatterns = usePatterns;
  return getQec(config);
}

// Create a `QueryExecutionContext` with the given `turtleInput`, the vocabulary
// of the index is only compressed if `useCompression` is set to true.
auto makeQecWithOrWithoutCompression(std::string kg, bool useCompression) {
  TestIndexConfig config{std::move(kg)};
  config.usePrefixCompression = useCompression;
  return getQec(std::move(config));
}
using ad_utility::source_location;
auto lit = ad_utility::testing::tripleComponentLiteral;

// Return a lambda that runs a scan for two fixed elements `c0` and `c1`
// on the `permutation` (e.g. a fixed P and S in the PSO permutation)
// of the `index` and checks whether the result of the
// scan matches `expected`.
auto makeTestScanWidthOne = [](const IndexImpl& index,
                               const QueryExecutionContext& qec) {
  return [&index, &qec](
             const TripleComponent& c0, const TripleComponent& c1,
             Permutation::Enum permutation, const VectorTable& expected,
             Permutation::ColumnIndices additionalColumns = {},
             ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(l);
    const auto& actualPermutation = index.getPermutation(permutation);
    auto locatedTriplesSnapshot = qec.locatedTriplesState();
    IdTable result = actualPermutation.scan(
        actualPermutation.getScanSpecAndBlocks(
            ScanSpecificationAsTripleComponent{c0, c1, std::nullopt}
                .toScanSpecification(index),
            locatedTriplesSnapshot),
        additionalColumns, std::make_shared<ad_utility::CancellationHandle<>>(),
        locatedTriplesSnapshot, executor());
    ASSERT_EQ(result.numColumns(), 1 + additionalColumns.size());
    ASSERT_EQ(result, makeIdTableFromVector(expected));
  };
};
// Return a lambda that runs a scan for a fixed element `c0`
// on the `permutation` (e.g. a fixed P in the PSO permutation)
// of the `index` and checks whether the result of the
// scan matches `expected`.
auto makeTestScanWidthTwo = [](const IndexImpl& index,
                               const QueryExecutionContext& qec) {
  return [&index, &qec](
             const TripleComponent& c0, Permutation::Enum permutation,
             const VectorTable& expected,
             ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(l);
    const auto& actualPermutation = index.getPermutation(permutation);
    auto locatedTriplesSnapshot = qec.locatedTriplesState();
    IdTable wol = actualPermutation.scan(
        actualPermutation.getScanSpecAndBlocks(
            ScanSpecificationAsTripleComponent{c0, std::nullopt, std::nullopt}
                .toScanSpecification(index),
            locatedTriplesSnapshot),
        Permutation::ColumnIndicesRef{},
        std::make_shared<ad_utility::CancellationHandle<>>(),
        locatedTriplesSnapshot, executor());
    ASSERT_EQ(wol, makeIdTableFromVector(expected));
  };
};
}  // namespace

TEST(IndexTest, createFromTurtleTest) {
  auto runTest = [](bool loadAllPermutations, bool loadPatterns) {
    {
      std::string kb =
          "<a>  <b>  <c> . \n"
          "<a>  <b>  <c2> .\n"
          "<a>  <b2> <c> .\n"
          "<a2> <b2> <c2> .";

      auto getIndex = [&]() -> decltype(auto) {
        auto qec = makeQec(kb, loadAllPermutations, loadPatterns);
        decltype(auto) ref = qec->getIndex().getImpl();
        return std::tie(ref, *qec);
      };

      if (!loadAllPermutations && loadPatterns) {
        AD_EXPECT_THROW_WITH_MESSAGE(
            getIndex(),
            ::testing::HasSubstr(
                "patterns can only be built when all 6 permutations"));
        return;
      }
      const auto& [index, qec] = getIndex();
      const auto& locatedTriplesSnapshot = qec.locatedTriplesState();

      auto getId = makeGetId(qec.getIndex());
      Id a = getId("<a>");
      Id b = getId("<b>");
      Id c = getId("<c>");
      Id a2 = getId("<a2>");
      Id b2 = getId("<b2>");
      Id c2 = getId("<c2>");

      // TODO<joka921> We could also test the multiplicities here.
      ASSERT_TRUE(
          index.PSO().getMetadata(b, locatedTriplesSnapshot).has_value());
      ASSERT_TRUE(
          index.PSO().getMetadata(b2, locatedTriplesSnapshot).has_value());
      ASSERT_FALSE(
          index.PSO().getMetadata(a2, locatedTriplesSnapshot).has_value());
      ASSERT_FALSE(
          index.PSO().getMetadata(c, locatedTriplesSnapshot).has_value());
      ASSERT_FALSE(
          index.PSO()
              .getMetadata(Id::makeFromVocabIndex(VocabIndex::make(735)),
                           locatedTriplesSnapshot)
              .has_value());
      ASSERT_FALSE(index.PSO()
                       .getMetadata(b, locatedTriplesSnapshot)
                       .value()
                       .isFunctional());
      ASSERT_TRUE(index.PSO()
                      .getMetadata(b2, locatedTriplesSnapshot)
                      .value()
                      .isFunctional());

      ASSERT_TRUE(
          index.POS().getMetadata(b, locatedTriplesSnapshot).has_value());
      ASSERT_TRUE(
          index.POS().getMetadata(b2, locatedTriplesSnapshot).has_value());
      ASSERT_FALSE(
          index.POS().getMetadata(a2, locatedTriplesSnapshot).has_value());
      ASSERT_FALSE(
          index.POS().getMetadata(c, locatedTriplesSnapshot).has_value());
      ASSERT_FALSE(
          index.POS()
              .getMetadata(Id::makeFromVocabIndex(VocabIndex::make(735)),
                           locatedTriplesSnapshot)
              .has_value());
      ASSERT_TRUE(index.POS()
                      .getMetadata(b, locatedTriplesSnapshot)
                      .value()
                      .isFunctional());
      ASSERT_TRUE(index.POS()
                      .getMetadata(b2, locatedTriplesSnapshot)
                      .value()
                      .isFunctional());

      // Relation b
      // Pair index
      auto testTwo = makeTestScanWidthTwo(index, qec);
      testTwo(iri("<b>"), Permutation::PSO, {{a, c}, {a, c2}});
      std::vector<std::array<Id, 2>> buffer;

      // Relation b2
      testTwo(iri("<b2>"), Permutation::PSO, {{a, c}, {a2, c2}});

      {
        // Test for a previous bug in the scan of two fixed elements: An
        // assertion wrongly failed if the first Id existed in the permutation,
        // but no compressed block was found via binary search that could
        // possibly contain the combination of the ids. In this example <b2> is
        // the largest predicate that occurs and <c2> is larger than the largest
        // subject that appears with <b2>.
        auto testOne = makeTestScanWidthOne(index, qec);
        testOne(iri("<b2>"), iri("<c2>"), Permutation::PSO, {});
        // An empty scan result must still have the correct number of columns.
        testOne(iri("<notExisting>"), iri("<alsoNotExisting>"),
                Permutation::PSO, {},
                {ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN});
      }
    }
    {
      std::string kb =
          "<a> <is-a> <1> .\n"
          "<a> <is-a> <2> .\n"
          "<a> <is-a> <0> .\n"
          "<b> <is-a> <3> .\n"
          "<b> <is-a> <0> .\n"
          "<c> <is-a> <1> .\n"
          "<c> <is-a> <2> .\n";

      const auto& qec = *getQec(kb);
      const IndexImpl& index = qec.getIndex().getImpl();
      const auto& deltaTriples = qec.locatedTriplesState();

      auto getId = makeGetId(qec.getIndex());
      Id zero = getId("<0>");
      Id one = getId("<1>");
      Id two = getId("<2>");
      Id three = getId("<3>");
      Id a = getId("<a>");
      Id b = getId("<b>");
      Id c = getId("<c>");
      Id isA = getId("<is-a>");

      ASSERT_TRUE(index.PSO().getMetadata(isA, deltaTriples).has_value());
      ASSERT_FALSE(index.PSO().getMetadata(a, deltaTriples).has_value());

      ASSERT_FALSE(
          index.PSO().getMetadata(isA, deltaTriples).value().isFunctional());

      ASSERT_TRUE(index.POS().getMetadata(isA, deltaTriples).has_value());
      ASSERT_FALSE(
          index.POS().getMetadata(isA, deltaTriples).value().isFunctional());

      auto testTwo = makeTestScanWidthTwo(index, qec);
      testTwo(iri("<is-a>"), Permutation::PSO,
              {{a, zero},
               {a, one},
               {a, two},
               {b, zero},
               {b, three},
               {c, one},
               {c, two}});

      // is-a for POS
      testTwo(iri("<is-a>"), Permutation::POS,
              {{zero, a},
               {zero, b},
               {one, a},
               {one, c},
               {two, a},
               {two, c},
               {three, b}});
    }
  };
  runTest(true, true);
  runTest(true, false);
  runTest(false, false);
  runTest(false, true);
}

TEST(IndexTest, createFromOnDiskIndexTest) {
  std::string kb =
      "<a>  <b>  <c>  .\n"
      "<a>  <b>  <c2> .\n"
      "<a>  <b2> <c>  .\n"
      "<a2> <b2> <c2> .";
  const auto& qec = *getQec(kb);
  const IndexImpl& index = qec.getIndex().getImpl();
  const auto& deltaTriples = qec.locatedTriplesState();

  auto getId = makeGetId(qec.getIndex());
  Id b = getId("<b>");
  Id b2 = getId("<b2>");
  Id a = getId("<a>");
  Id c = getId("<c>");

  ASSERT_TRUE(index.PSO().getMetadata(b, deltaTriples).has_value());
  ASSERT_TRUE(index.PSO().getMetadata(b2, deltaTriples).has_value());
  ASSERT_FALSE(index.PSO().getMetadata(a, deltaTriples).has_value());
  ASSERT_FALSE(index.PSO().getMetadata(c, deltaTriples).has_value());
  ASSERT_FALSE(index.PSO().getMetadata(b, deltaTriples).value().isFunctional());
  ASSERT_TRUE(index.PSO().getMetadata(b2, deltaTriples).value().isFunctional());

  ASSERT_TRUE(index.POS().getMetadata(b, deltaTriples).has_value());
  ASSERT_TRUE(index.POS().getMetadata(b2, deltaTriples).has_value());
  ASSERT_FALSE(index.POS().getMetadata(a, deltaTriples).has_value());
  ASSERT_FALSE(index.POS().getMetadata(c, deltaTriples).has_value());
  ASSERT_TRUE(index.POS().getMetadata(b, deltaTriples).value().isFunctional());
  ASSERT_TRUE(index.POS().getMetadata(b2, deltaTriples).value().isFunctional());
};

TEST(IndexTest, indexIdAndGitHash) {
  std::string kb =
      "<a1> <b> <c1> .\n"
      "<a2> <b> <c2> .\n"
      "<a2> <b> <c1> .\n"
      "<a3> <b> <c2> .";
  // Build index with all permutations (arg 2) and no patterns (arg 3). That
  // way, we get four triples, two distinct subjects, one distinct predicate
  // and two distinct objects.
  const Index& index = makeQec(kb, true, false)->getIndex();
  ASSERT_EQ(index.getIndexId(), "#.4.3.1.2");

  // For the test index, the git hash is not set, see `src/CompilationInfo.h`.
  ASSERT_EQ(index.getGitShortHash(), "git short hash not set");
}

TEST(IndexTest, scanTest) {
  auto testWithAndWithoutPrefixCompression = [](bool useCompression) {
    using enum Permutation::Enum;
    {
      std::string kb =
          "<a>  <b>  <c>  . \n"
          "<a>  <b>  <c2> . \n"
          "<a>  <b2> <c>  . \n"
          "<a2> <b2> <c2> .   ";
      auto& qec =
          *makeQecWithOrWithoutCompression(std::move(kb), useCompression);
      auto& index = qec.getIndex().getImpl();
      IdTable wol(1, makeAllocator());
      IdTable wtl(2, makeAllocator());

      auto getId = makeGetId(qec.getIndex());
      Id a = getId("<a>");
      Id c = getId("<c>");
      Id a2 = getId("<a2>");
      Id c2 = getId("<c2>");
      auto testTwo = makeTestScanWidthTwo(index, qec);

      testTwo(iri("<b>"), PSO, {{a, c}, {a, c2}});
      testTwo(iri("<x>"), PSO, {});
      testTwo(iri("<c>"), PSO, {});
      testTwo(iri("<b>"), POS, {{c, a}, {c2, a}});
      testTwo(iri("<x>"), POS, {});
      testTwo(iri("<c>"), POS, {});

      auto testOne = makeTestScanWidthOne(index, qec);

      testOne(iri("<b>"), iri("<a>"), PSO, {{c}, {c2}});
      testOne(iri("<b>"), iri("<c>"), PSO, {});
      testOne(iri("<b2>"), iri("<c2>"), POS, {{a2}});
      testOne(iri("<notExisting>"), iri("<a>"), PSO, {});
    }

    {
      std::string kb =
          "<a> <is-a> <1> . \n"
          "<a> <is-a> <2> . \n"
          "<a> <is-a> <0> . \n"
          "<b> <is-a> <3> . \n"
          "<b> <is-a> <0> . \n"
          "<c> <is-a> <1> . \n"
          "<c> <is-a> <2> . \n";
      const auto& qec =
          *makeQecWithOrWithoutCompression(std::move(kb), useCompression);
      const IndexImpl& index = qec.getIndex().getImpl();

      auto getId = makeGetId(qec.getIndex());
      Id a = getId("<a>");
      Id b = getId("<b>");
      Id c = getId("<c>");
      Id zero = getId("<0>");
      Id one = getId("<1>");
      Id two = getId("<2>");
      Id three = getId("<3>");

      auto testTwo = makeTestScanWidthTwo(index, qec);
      testTwo(iri("<is-a>"), PSO,
              {{{a, zero},
                {a, one},
                {a, two},
                {b, zero},
                {b, three},
                {c, one},
                {c, two}}});
      testTwo(iri("<is-a>"), POS,
              {{zero, a},
               {zero, b},
               {one, a},
               {one, c},
               {two, a},
               {two, c},
               {three, b}});

      auto testWidthOne = makeTestScanWidthOne(index, qec);

      testWidthOne(iri("<is-a>"), iri("<0>"), POS, {{a}, {b}});
      testWidthOne(iri("<is-a>"), iri("<1>"), POS, {{a}, {c}});
      testWidthOne(iri("<is-a>"), iri("<2>"), POS, {{a}, {c}});
      testWidthOne(iri("<is-a>"), iri("<3>"), POS, {{b}});
      testWidthOne(iri("<is-a>"), iri("<a>"), PSO, {{zero}, {one}, {two}});
      testWidthOne(iri("<is-a>"), iri("<b>"), PSO, {{zero}, {three}});
      testWidthOne(iri("<is-a>"), iri("<c>"), PSO, {{one}, {two}});
    }
  };
  testWithAndWithoutPrefixCompression(true);
  testWithAndWithoutPrefixCompression(false);
};

// ______________________________________________________________
TEST(IndexTest, emptyIndex) {
  const auto& qec = *makeQecWithOrWithoutCompression("", true);
  const IndexImpl& emptyIndexWithCompression = qec.getIndex().getImpl();
  const IndexImpl& emptyIndexWithoutCompression =
      makeQecWithOrWithoutCompression("", false)->getIndex().getImpl();

  EXPECT_EQ(emptyIndexWithCompression.numTriples().normal, 0u);
  EXPECT_EQ(emptyIndexWithoutCompression.numTriples().normal, 0u);
  EXPECT_EQ(emptyIndexWithCompression.numTriples().internal, 0u);
  EXPECT_EQ(emptyIndexWithoutCompression.numTriples().internal, 0u);
  auto test = makeTestScanWidthTwo(emptyIndexWithCompression, qec);
  // Test that scanning an empty index works, but yields an empty permutation.
  test(iri("<x>"), Permutation::PSO, {});
}

// Test the first pass of the index building (see
// `IndexImpl::buildPartialVocabularies`) with the number of threads set to `1`
// (a single task chain, i.e. no racing for batches from the parser) and to `3`
// (several task chains racing for batches). Together with the
// `numTriplesPerBatch_` of `2` that `IndexTestHelpers.cpp` sets for all test
// indices, the 7 triples below already span several partial vocabularies for
// both configurations.
// _____________________________________________________________________________
TEST(IndexTest, buildPartialVocabulariesFirstPassNumThreads) {
  using enum Permutation::Enum;
  std::string kb =
      "<a>  <b>  <c>  . \n"
      "<a>  <b>  <c2> . \n"
      "<a>  <b2> <c>  . \n"
      "<a2> <b2> <c2> . \n"
      "<a3> <b3> <c3> . \n"
      "<a4> <b3> <c4> . \n"
      "<a5> <b5> <c5> .   ";

  auto runWithNumThreads = [&kb](size_t numThreads,
                                 ad_utility::source_location l =
                                     AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    TestIndexConfig config{kb};
    config.numThreads = numThreads;
    auto* qec =
        getQec(absl::StrCat(gtestCurrentTestName(), ".", numThreads, "."),
               std::move(config));
    const IndexImpl& index = qec->getIndex().getImpl();
    EXPECT_EQ(index.numTriples().normal, 7u);

    auto getId = makeGetId(qec->getIndex());
    Id a = getId("<a>");
    Id c = getId("<c>");
    Id c2 = getId("<c2>");
    auto testTwo = makeTestScanWidthTwo(index, *qec);
    testTwo(iri("<b>"), PSO, {{a, c}, {a, c2}});
  };

  runWithNumThreads(1);
  runWithNumThreads(3);
}

// Test that the `parser-integer-overflow-behavior` setting from the settings
// JSON reaches the parsers of the index build, for an input that is parsed in
// parallel as well as for one that is parsed serially. With
// the default behavior, an integer literal that overflows QLever's 64-bit
// integers is an error and the index build fails. With
// `overflowing-integers-become-doubles`, the literal is stored as a double, and
// with `all-integers-become-doubles`, all integer literals are.
// _____________________________________________________________________________
TEST(IndexTest, parserIntegerOverflowBehaviorFromSettingsJson) {
  using enum Permutation::Enum;
  std::string kb = "<a> <b> 99999999999999999999999 .\n<a> <c> 42 .\n";
  auto makeConfig = [&kb](bool parseInParallel, std::string_view behavior) {
    TestIndexConfig config{kb};
    config.parseInParallel = parseInParallel;
    config.additionalSettings = {{"parser-integer-overflow-behavior",
                                  absl::StrCat("\"", behavior, "\"")}};
    return config;
  };

  for (bool parseInParallel : {true, false}) {
    std::string basename =
        absl::StrCat(gtestCurrentTestName(), ".", parseInParallel);
    absl::Cleanup cleanup = [&basename] { deleteTestIndexFiles(basename); };
    AD_EXPECT_THROW_WITH_MESSAGE(
        makeTestIndex(basename, makeConfig(parseInParallel,
                                           "overflowing-integers-throw")),
        ::testing::HasSubstr("cannot be represented as an integer"));

    // Build the index with the given `behavior` and check the objects of `<b>`
    // (the overflowing integer) and `<c>` (the integer `42`).
    auto checkObjects = [&](std::string_view behavior, Id expectedObjectOfC) {
      auto* qec = getQec(absl::StrCat(basename, "."),
                         makeConfig(parseInParallel, behavior));
      auto getId = makeGetId(qec->getIndex());
      Id a = getId("<a>");
      auto testTwo = makeTestScanWidthTwo(qec->getIndex().getImpl(), *qec);
      testTwo(iri("<b>"), PSO,
              {{a, Id::makeFromDouble(99999999999999999999999.0)}});
      testTwo(iri("<c>"), PSO, {{a, expectedObjectOfC}});
    };
    checkObjects("overflowing-integers-become-doubles", Id::makeFromInt(42));
    checkObjects("all-integers-become-doubles", Id::makeFromDouble(42.0));
  }
}

// Regression test for https://github.com/ad-freiburg/qlever/issues/2768
TEST(IndexTest, emptyTextIndex) {
  std::array<std::string, 2> inputs = {
      "<a:> <a:> <a:> .",
      "<a:> <a:> \"\" .",
  };
  for (auto input : inputs) {
    ad_utility::testing::TestIndexConfig config;
    config.turtleInput = std::move(input);
    config.createTextIndex = true;
    auto* qec = ad_utility::testing::getQec(std::move(config));
    // Building an empty text index must succeed, and scanning it for any word
    // must yield no postings.
    IdTable result = qec->getIndex().getWordPostingsForTerm(
        "*", qec->getAllocator(), qec->sortConfig());
    EXPECT_EQ(result.size(), 0);
  }
}

namespace {
// Add the `additionalKeys` to the configuration of the index with the given
// `base`, load the index, and return the geo cell grid of its vocabulary.
std::optional<ad_utility::GeoCellGrid> loadGeoCellGridWithConfiguration(
    const std::string& base, const nlohmann::json& additionalKeys) {
  auto configFilename = absl::StrCat(base, CONFIGURATION_FILE);
  nlohmann::json configuration;
  {
    std::ifstream in{configFilename};
    in >> configuration;
  }
  configuration.update(additionalKeys);
  {
    auto out = ad_utility::makeOfstream(configFilename);
    out << configuration;
  }
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.createFromOnDiskIndex(base, false);
  return index.getVocab().getGeoCellGrid();
}
}  // namespace

// Test that the geo cell grid (see `GeoVocabulary`) is read from the index
// configuration when an index is loaded, with `flat` as the default scheme.
// NOTE: Building an index with a grid is a follow-up change, so the
// configuration of an index built without a grid is edited by hand here.
TEST(IndexTest, geoCellGridFromConfiguration) {
  ad_utility::testing::TestIndexConfig config{
      "<a> <p> \"LINESTRING(7 48, 8 49)\"^^<http://www.opengis.net/ont/"
      "geosparql#wktLiteral> ."};
  config.vocabularyType = ad_utility::VocabularyType::OnDiskCompressedGeoSplit;
  auto* qec = ad_utility::testing::getQec(config);
  const auto& base = qec->getIndex().getOnDiskBase();
  EXPECT_FALSE(qec->getIndex().getVocab().getGeoCellGrid().has_value());

  auto loadWithConfiguration = [&base](const nlohmann::json& additionalKeys) {
    return loadGeoCellGridWithConfiguration(base, additionalKeys);
  };
  EXPECT_EQ(loadWithConfiguration({{"geo-cell-grid-level", 2}}),
            std::optional{ad_utility::GeoCellGrid{2}});
  EXPECT_EQ(loadWithConfiguration(
                {{"geo-cell-grid-level", 3}, {"geo-cell-grid-scheme", "flat"}}),
            std::optional{ad_utility::GeoCellGrid{3}});

  // A level that does not fit the grid is rejected.
  AD_EXPECT_THROW_WITH_MESSAGE(
      loadWithConfiguration({{"geo-cell-grid-level", 300}}),
      ::testing::HasSubstr("Invalid value 300"));
}

// Test that a configuration with a geo cell grid is rejected when the
// vocabulary type has no `GeoVocabulary` that could hold the grid.
TEST(IndexTest, geoCellGridFromConfigurationRequiresGeoSplitVocabulary) {
  ad_utility::testing::TestIndexConfig config{"<a> <p> <b> ."};
  config.vocabularyType = ad_utility::VocabularyType::OnDiskCompressed;
  auto* qec = ad_utility::testing::getQec(config);
  const auto& base = qec->getIndex().getOnDiskBase();
  AD_EXPECT_THROW_WITH_MESSAGE(
      loadGeoCellGridWithConfiguration(base, {{"geo-cell-grid-level", 2}}),
      ::testing::HasSubstr("requires the vocabulary type"));
}

// _____________________________________________________________________________
TEST(IndexTest, indexRowsPerBlockFromConfiguration) {
  // The block size with which the permutations of an index were written is
  // stored in its configuration, so that permutations of that index that are
  // written later on (a materialized view, for example) get the same blocks.
  ad_utility::testing::TestIndexConfig config{"<a> <p> <o> . <a> <p> <o2> ."};
  config.rowsPerBlock = 4;
  auto* qec = ad_utility::testing::getQec(config);
  const auto& base = qec->getIndex().getOnDiskBase();
  EXPECT_EQ(qec->getIndex().rowsPerBlock(), 4);
  {
    nlohmann::json configuration;
    std::ifstream in{absl::StrCat(base, CONFIGURATION_FILE)};
    in >> configuration;
    EXPECT_EQ(configuration.at(INDEX_ROWS_PER_BLOCK_KEY), 4);
  }

  auto configFilename = absl::StrCat(base, CONFIGURATION_FILE);
  auto loadWithConfiguration =
      [&](const std::function<void(nlohmann::json&)>& modify) {
        nlohmann::json configuration;
        {
          std::ifstream in{configFilename};
          in >> configuration;
        }
        modify(configuration);
        {
          auto out = ad_utility::makeOfstream(configFilename);
          out << configuration;
        }
        Index index{ad_utility::makeUnlimitedAllocator<Id>()};
        index.createFromOnDiskIndex(base, false);
        return index.rowsPerBlock();
      };

  // The block size of the index build is read back.
  EXPECT_EQ(loadWithConfiguration([](nlohmann::json&) {}), 4);
  EXPECT_EQ(loadWithConfiguration([](nlohmann::json& configuration) {
              configuration[INDEX_ROWS_PER_BLOCK_KEY] = 512;
            }),
            512);

  // An index that was built before the block size was stored uses the default.
  EXPECT_EQ(loadWithConfiguration([](nlohmann::json& configuration) {
              configuration.erase(std::string{INDEX_ROWS_PER_BLOCK_KEY});
            }),
            DEFAULT_INDEX_ROWS_PER_BLOCK);

  // A block size of zero is rejected, it would mean blocks without rows, and
  // so is a block size that is too large to be held in RAM.
  AD_EXPECT_THROW_WITH_MESSAGE(
      loadWithConfiguration([](nlohmann::json& configuration) {
        configuration[INDEX_ROWS_PER_BLOCK_KEY] = 0;
      }),
      ::testing::HasSubstr("Invalid value 0"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      loadWithConfiguration([](nlohmann::json& configuration) {
        configuration[INDEX_ROWS_PER_BLOCK_KEY] = MAX_INDEX_ROWS_PER_BLOCK + 1;
      }),
      ::testing::HasSubstr("must be between 1 and 3125000"));
}

// Regression test for #3191.
TEST(IndexTest, textIndexFromLiteralsWithSplitVocabulary) {
  ad_utility::testing::TestIndexConfig config{
      "<a> <b> \"hello world\" . "
      "<a> <b> \"POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))\"^^<http://www."
      "opengis.net/ont/geosparql#wktLiteral> ."};
  config.createTextIndex = true;
  config.vocabularyType = ad_utility::VocabularyType::OnDiskCompressedGeoSplit;
  config.scoringMetric = qlever::TextScoringMetric::TFIDF;
  config.contentsOfWordsFileAndDocsfile =
      std::pair{createWordsFileLineAsString("dummy", false, 1, 1),
                createDocsFileLineAsString(1, "dummy")};
  auto* qec = ad_utility::testing::getQec(std::move(config));
  IdTable helloResult = qec->getIndex().getWordPostingsForTerm(
      "hello", qec->getAllocator(), qec->sortConfig());
  ASSERT_EQ(helloResult.size(), 1u);

  IdTable polygonResult = qec->getIndex().getWordPostingsForTerm(
      "polygon", qec->getAllocator(), qec->sortConfig());
  ASSERT_EQ(polygonResult.size(), 1u);
  EXPECT_GT(polygonResult.at(0, 2).getDouble(), 0.0);
}

// Test that the text index scans check the cancellation handle of the
// `SortConfig` that they are given, before the first block is read.
TEST(IndexTest, textIndexScansAreCancellable) {
  ad_utility::testing::TestIndexConfig config{"<a> <b> \"hello world\" ."};
  config.createTextIndex = true;
  config.contentsOfWordsFileAndDocsfile =
      std::pair{createWordsFileLineAsString("dummy", false, 1, 1),
                createDocsFileLineAsString(1, "dummy")};
  auto* qec = ad_utility::testing::getQec(std::move(config));
  const auto& index = qec->getIndex();
  const auto& allocator = qec->getAllocator();

  // With a cancelled handle, both kinds of scans throw.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  SortConfig sortConfig{qec->sortConfig().executor_, 1, handle};
  EXPECT_THROW(index.getWordPostingsForTerm("hello", allocator, sortConfig),
               ad_utility::CancellationException);
  EXPECT_THROW(index.getEntityMentionsForWord("hello", allocator, sortConfig),
               ad_utility::CancellationException);

  // With the `SortConfig` of the query, whose handle is not cancelled, the
  // scans succeed.
  EXPECT_EQ(index.getWordPostingsForTerm("hello", allocator, qec->sortConfig())
                .size(),
            1u);
  EXPECT_EQ(
      index.getEntityMentionsForWord("hello", allocator, qec->sortConfig())
          .size(),
      1u);
}

// The text of a docsfile line is stored verbatim, so exporting a text record
// must not unescape it. A backslash in the text, e.g. in a Windows path, is an
// ordinary character and not the start of an escape sequence.
TEST(IndexTest, textRecordExportDoesNotUnescapeTheExcerpt) {
  std::string docText = R"(The config lives in C:\temp\notes.txt)";
  ad_utility::testing::TestIndexConfig config{"<a> <b> \"hello world\" ."};
  config.createTextIndex = true;
  config.contentsOfWordsFileAndDocsfile =
      std::pair{createWordsFileLineAsString("config", false, 1, 1),
                createDocsFileLineAsString(1, docText)};
  auto* qec = ad_utility::testing::getQec(std::move(config));
  const IndexImpl& index = qec->getIndex().getImpl();

  auto id = Id::makeFromTextRecordIndex(TextRecordIndex::make(1));
  ASSERT_EQ(index.getTextExcerpt(id.getTextRecordIndex()), docText);

  auto exported = ql::exportIds::getLiteralOrIriFromTextRecordIndex(index, id);
  ASSERT_TRUE(exported.has_value());
  EXPECT_EQ(exported.value().getLiteral().getContent(), docText);
}

// Returns true iff `arg` (the first argument of `EXPECT_THAT` below) holds a
// `PossiblyExternalizedTripleComponent` that matches `content` and the bool
// `isExternal`.
auto IsPossiblyExternalString = [](const TripleComponent& content,
                                   bool isExternal) {
  return ::testing::AllOf(AD_FIELD(PossiblyExternalizedTripleComponent,
                                   tripleComponent_, ::testing::Eq(content)),
                          AD_FIELD(PossiblyExternalizedTripleComponent,
                                   isExternal_, ::testing::Eq(isExternal)));
};

TEST(IndexTest, processTriple) {
  {
    IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
    TurtleTriple turtleTriple{iri("<subject>"), iri("<predicate>"),
                              lit("\"literal\"")};
    ProcessedTriple result = index.processTriple(std::move(turtleTriple));
    EXPECT_TRUE(result.langtag_.empty());
    EXPECT_THAT(result.triple_[0],
                IsPossiblyExternalString(iri("<subject>"), true));
    EXPECT_THAT(result.triple_[1],
                IsPossiblyExternalString(iri("<predicate>"), true));
    EXPECT_THAT(result.triple_[2],
                IsPossiblyExternalString(lit("\"literal\""), true));
  }
  {
    IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
    index.getNonConstVocabForTesting().initializeExternalizePrefixes(
        std::vector{"<subj"s});
    TurtleTriple turtleTriple{iri("<subject>"), iri("<predicate>"),
                              lit("\"literal\"", "@fr")};
    ProcessedTriple result = index.processTriple(std::move(turtleTriple));
    EXPECT_EQ(result.langtag_, "fr");
    EXPECT_THAT(result.triple_[0],
                IsPossiblyExternalString(iri("<subject>"), true));
    EXPECT_THAT(result.triple_[1],
                IsPossiblyExternalString(iri("<predicate>"), false));
    // By default all languages other than English are externalized.
    EXPECT_THAT(result.triple_[2],
                IsPossiblyExternalString(lit("\"literal\"", "@fr"), true));
  }
  {
    IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
    TurtleTriple turtleTriple{iri("<subject>"), iri("<predicate>"), 42.0};
    ProcessedTriple result = index.processTriple(std::move(turtleTriple));
    EXPECT_EQ(Id::makeFromDouble(42.0),
              result.triple_[2].tripleComponent_.getId());
  }
}

// Test the words of the `ql:has-word` triples with the different
// normalizations.
TEST(IndexTest, processTripleHasWordNormalization) {
  // A literal with "café" composed, decomposed, uppercased and in plural, and
  // a function that returns its words with the given normalization.
  auto getWords = [](ad_utility::HasWordNormalization normalization) {
    IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
    index.addHasWordTriples() = true;
    index.setHasWordNormalization(normalization);
    TurtleTriple turtleTriple{
        iri("<subject>"), iri("<predicate>"),
        lit("\"Café cafe, CAFE\xcc\x81! cafe\xcc\x81s\"")};
    return index.processTriple(std::move(turtleTriple)).wordFrequencies_;
  };
  using ::testing::Pair;
  using ::testing::UnorderedElementsAre;

  // With `Lowercase`, the composed "é" is kept, and the combining mark of the
  // decomposed "é" splits the words (it is not alphanumeric).
  EXPECT_THAT(
      getWords(ad_utility::HasWordNormalization::Lowercase),
      UnorderedElementsAre(Pair("café", 1), Pair("cafe", 3), Pair("s", 1)));

  // With `LowercaseNoAccents`, all accents are removed before the
  // tokenization.
  EXPECT_THAT(getWords(ad_utility::HasWordNormalization::LowercaseNoAccents),
              UnorderedElementsAre(Pair("cafe", 3), Pair("cafes", 1)));
}

// Test that a literal object of an RDF 1.2 triple term is prepared exactly like
// the literal object of an ordinary triple, with the same language tag (for its
// `ql:langtag` triple), but without the words for the `ql:has-word` triples,
// because the components of a triple term are not asserted.
TEST(IndexTest, processTripleWithLiteralInTripleTerm) {
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.getNonConstVocabForTesting().initializeExternalizePrefixes(
      std::vector{"\"ext"s});
  index.getNonConstVocabForTesting().initializeInternalizedLangs(
      nlohmann::json::array({"en"}));
  index.addHasWordTriples() = true;
  auto inTripleTerm = [](const TripleComponent& object) {
    return TurtleTriple{
        iri("<r>"), iri("<link>"),
        TripleComponent::TripleTerm{iri("<s>"), iri("<p>"), object}};
  };

  // Each literal, and whether it is stored in the external vocabulary.
  std::vector<std::pair<TripleComponent, bool>> literals{
      {lit("\"internal word\""), false},
      {lit("\"external word\""), true},
      {lit("\"word\"", "@en"), false},
      {lit("\"word\"", "@fr"), true},
      {int64_t{42}, false},
      {3.5, false},
      {true, false}};
  for (const auto& [literal, isExternal] : literals) {
    SCOPED_TRACE(literal.toString());
    ProcessedTriple ordinary =
        index.processTriple(TurtleTriple{iri("<s>"), iri("<p>"), literal});
    EXPECT_EQ(ordinary.triple_[2].isExternal_, isExternal);

    ProcessedTriple term = index.processTriple(inTripleTerm(literal));
    ASSERT_TRUE(term.tripleTermComponents_.has_value());
    EXPECT_THAT(term.tripleTermComponents_.value()[2],
                IsPossiblyExternalString(ordinary.triple_[2].tripleComponent_,
                                         isExternal));
    EXPECT_EQ(term.langtag_, ordinary.langtag_);
    EXPECT_TRUE(term.wordFrequencies_.empty());
  }

  // The ordinary literal object with a language tag does get the words.
  ProcessedTriple ordinary = index.processTriple(
      TurtleTriple{iri("<s>"), iri("<p>"), lit("\"word\"", "@fr")});
  EXPECT_EQ(ordinary.langtag_, "fr");
  EXPECT_FALSE(ordinary.wordFrequencies_.empty());
}

// Test that the subject of an ordinary triple and of an RDF 1.2 triple term
// must be an IRI (also an encoded one) or a blank node, and the predicate must
// be an IRI. The parser already guarantees this, so violating it is a bug.
TEST(IndexTest, processTripleChecksPositions) {
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.setPrefixesForEncodedValues({"http://e/"});
  TripleComponent encodedIri{
      index.encodedIriManager().encode("<http://e/1>").value()};
  // Make an ordinary triple, or a triple with a triple-term object, from the
  // given subject and predicate.
  using MakeTriple =
      std::function<TurtleTriple(TripleComponent, TripleComponent)>;
  std::vector<MakeTriple> makeTriples{
      [](TripleComponent subject, TripleComponent predicate) {
        return TurtleTriple{std::move(subject), std::move(predicate),
                            iri("<o>")};
      },
      [](TripleComponent subject, TripleComponent predicate) {
        return TurtleTriple{
            iri("<r>"), iri("<link>"),
            TripleComponent::TripleTerm{std::move(subject),
                                        std::move(predicate), iri("<o>")}};
      }};
  std::vector<TripleComponent> validSubjects{
      iri("<s>"), TripleComponent{blankNode("_:u_0_b")}, encodedIri};

  // Valid subjects and predicates.
  for (const auto& makeTriple : makeTriples) {
    for (const auto& subject : validSubjects) {
      EXPECT_NO_THROW(index.processTriple(makeTriple(subject, iri("<p>"))));
    }
    EXPECT_NO_THROW(index.processTriple(makeTriple(iri("<s>"), encodedIri)));
  }

  // A literal is not a valid subject or predicate, and a blank node is not a
  // valid predicate.
  for (const auto& makeTriple : makeTriples) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        index.processTriple(makeTriple(lit("\"x\""), iri("<p>"))),
        ::testing::HasSubstr(
            "The subject of a triple must be an IRI or a blank node"));
    AD_EXPECT_THROW_WITH_MESSAGE(
        index.processTriple(makeTriple(iri("<s>"), lit("\"x\""))),
        ::testing::HasSubstr("The predicate of a triple must be an IRI"));
    AD_EXPECT_THROW_WITH_MESSAGE(
        index.processTriple(
            makeTriple(iri("<s>"), TripleComponent{blankNode("_:u_0_b")})),
        ::testing::HasSubstr("The predicate of a triple must be an IRI"));
  }
}

// Test the names of the normalizations in the option of `qlever-index`.
TEST(IndexTest, hasWordNormalizationNames) {
  using ad_utility::HasWordNormalization;

  // Both names are parsed to their normalization.
  EXPECT_EQ(HasWordNormalization::fromString("lowercase"),
            HasWordNormalization::Lowercase);
  EXPECT_EQ(HasWordNormalization::fromString("lowercase-no-accents"),
            HasWordNormalization::LowercaseNoAccents);

  // An unknown name throws.
  AD_EXPECT_THROW_WITH_MESSAGE(
      HasWordNormalization::fromString("uppercase"),
      ::testing::HasSubstr("is not a valid has-word normalization"));
}

// Test that `setHasWordRestrictPredicates` restricts the `ql:has-word` triples
// to literals that are the object of one of the given predicates.
TEST(IndexTest, hasWordRestrictPredicates) {
  // An index with `ql:has-word` triples in which the IRIs with prefix
  // `http://e/` are encoded as `Id`s, and a function that returns the number
  // of words extracted from `"Café"` as the object of `predicate`.
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.addHasWordTriples() = true;
  index.setPrefixesForEncodedValues({"http://e/"});
  auto numWords = [&index](TripleComponent predicate) {
    return index
        .processTriple(
            TurtleTriple{iri("<s>"), std::move(predicate), lit("\"Café\"")})
        .wordFrequencies_.size();
  };
  auto encoded = [&index](std::string_view predicate) {
    return index.encodedIriManager().encode(predicate).value();
  };

  // By default, the triples are added for all predicates.
  EXPECT_EQ(numWords(iri("<p>")), 1);

  // With predicates set, the triples are only added for these predicates, also
  // if the parser has encoded the predicate as an `Id`.
  index.setHasWordRestrictPredicates({"<q>", "<http://e/1>", "<p>"});
  EXPECT_EQ(numWords(iri("<q>")), 1);
  EXPECT_EQ(numWords(iri("<r>")), 0);
  EXPECT_EQ(numWords(encoded("<http://e/1>")), 1);
  EXPECT_EQ(numWords(encoded("<http://e/2>")), 0);

  // A predicate that is not a valid IRI in angle brackets is rejected, and the
  // previously set predicates stay in effect.
  AD_EXPECT_THROW_WITH_MESSAGE(
      index.setHasWordRestrictPredicates({"<r>", "q"}),
      ::testing::HasSubstr("is not a valid IRI reference"));
  EXPECT_EQ(numWords(iri("<r>")), 0);
  EXPECT_EQ(numWords(iri("<q>")), 1);
}

// _____________________________________________________________________________
// The regexes passed to `setBlankNodeIriRegexes` must describe full IRIs (and
// therefore have to start with `<`) and must be valid regular expressions;
// otherwise the setter throws. Valid regexes are compiled and stored.
TEST(IndexTest, setBlankNodeIriRegexesRequiresValidIriPatterns) {
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};

  // A regex that does not start with `<` cannot describe a (full) IRI and is
  // rejected, even if other regexes in the same call are valid.
  AD_EXPECT_THROW_WITH_MESSAGE(
      index.setBlankNodeIriRegexes({"<http://ex/ok.*>", "http://ex/bad.*"}),
      ::testing::HasSubstr("must therefore start with `<`"));

  // A regex that is not a valid regular expression is reported with a
  // user-readable message (here: an unclosed group).
  AD_EXPECT_THROW_WITH_MESSAGE(
      index.setBlankNodeIriRegexes({"<http://ex/(unclosed"}),
      ::testing::HasSubstr("not a valid regular expression"));

  // Valid IRI regexes are accepted, compiled, and stored (in order).
  index.setBlankNodeIriRegexes({"<http://ex/bn_.*>", "<http://ex/other>"});
  const auto& regexes = index.getBlankNodeIriRegexes();
  EXPECT_THAT(regexes.regexesAsStrings(),
              ::testing::ElementsAre("<http://ex/bn_.*>", "<http://ex/other>"));
  EXPECT_TRUE(regexes.matchesAny("<http://ex/bn_1>"));
  EXPECT_FALSE(regexes.matchesAny("<http://ex/bn_1>suffix"));
}

// _____________________________________________________________________________
TEST(IndexTest, ZeroCopyVocabularyBlob) {
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  auto& vocab = index.getNonConstVocabForTesting();
  vocab.resetToType(ad_utility::VocabularyType{
      ad_utility::VocabularyType::Enum::InMemoryUncompressed});
  ad_utility::HashSet<std::string> words{"<alpha>", "<beta>", "\"gamma\""};
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&filename]() { ad_utility::deleteFile(filename); };
  vocab.createFromSet(words, filename);

  ad_utility::serialization::AlignedByteBufferWriteSerializer writeSerializer;
  index.writeVocabularyToZeroCopyBlob(writeSerializer);

  ad_utility::serialization::AlignedByteBufferReadSerializer readSerializer{
      std::move(writeSerializer).data()};
  IndexImpl otherIndex{ad_utility::makeUnlimitedAllocator<Id>()};
  otherIndex.loadVocabularyFromZeroCopyBlob(readSerializer);

  const auto& readVocab = otherIndex.getVocab();
  ASSERT_EQ(vocab.size(), readVocab.size());
  for (size_t i = 0; i < vocab.size(); ++i) {
    EXPECT_EQ(vocab[VocabIndex::make(i)], readVocab[VocabIndex::make(i)]);
  }
}

TEST(IndexTest, NumDistinctEntities) {
  std::string turtleInput =
      "<x> <label> \"alpha\" . <x> <label> \"älpha\" . <x> <label> \"A\" . "
      "<x> "
      "<label> \"Beta\". <x> <is-a> <y>. <y> <is-a> <x>. <z> <label> "
      "\"zz\"@en";
  TestIndexConfig config{turtleInput};
  config.addHasWordTriples = true;
  const auto& qec = *getQec(config);
  const IndexImpl& index = qec.getIndex().getImpl();
  // Note: Those numbers might change as the triples of the test index in
  // `IndexTestHelpers.cpp` change.
  // TODO<joka921> Also check the number of triples and the number of
  // added things.
  auto numSubjects = index.numDistinctSubjects().value();
  EXPECT_EQ(numSubjects.normal, 3);
  // All literals with language tags are added numSubjects.
  EXPECT_EQ(numSubjects, index.numDistinctCol0(Permutation::SPO));
  EXPECT_EQ(numSubjects, index.numDistinctCol0(Permutation::SOP));

  auto numPredicates = index.numDistinctPredicates();
  EXPECT_EQ(numPredicates.normal, 2);
  // The added numPredicates are `ql:has-pattern`, `ql:langtag`, `ql:has-word`,
  // and one added predicate for each combination of predicate+language that is
  // actually used (e.g. `@en@label`).
  EXPECT_EQ(numPredicates.internal, 4);
  EXPECT_EQ(numPredicates, index.numDistinctCol0(Permutation::PSO));
  EXPECT_EQ(numPredicates, index.numDistinctCol0(Permutation::POS));

  auto objects = index.numDistinctObjects().value();
  EXPECT_EQ(objects.normal, 7);
  EXPECT_EQ(objects, index.numDistinctCol0(Permutation::OSP));
  EXPECT_EQ(objects, index.numDistinctCol0(Permutation::OPS));

  auto numTriples = index.numTriples();
  EXPECT_EQ(numTriples.normal, 7);
  // Two added triples for each triple that has an object with a language tag,
  // one triple per subject for the pattern, and one ql:has-word triple per
  // word in the literals (5 literals with 1 word each = 5 word triples).
  EXPECT_EQ(numTriples.internal, 10);

  auto multiplicities =
      index.getMultiplicities(index.getPermutation(Permutation::SPO));
  // 7 triples, three distinct numSubjects, 2 distinct numPredicates, 7 distinct
  // objects.
  EXPECT_FLOAT_EQ(multiplicities[0], 7.0 / 3.0);
  EXPECT_FLOAT_EQ(multiplicities[1], 7.0 / 2.0);
  EXPECT_FLOAT_EQ(multiplicities[2], 7.0 / 7.0);

  multiplicities = index.getMultiplicities(
      iri("<x>"), index.getPermutation(Permutation::SPO),
      qec.locatedTriplesState());
  EXPECT_FLOAT_EQ(multiplicities[0], 2.5);
  EXPECT_FLOAT_EQ(multiplicities[1], 1);
}

TEST(IndexTest, NumDistinctEntitiesCornerCases) {
  const IndexImpl& index = makeQec("", false, false)->getIndex().getImpl();
  EXPECT_EQ(index.numDistinctSubjects(), std::nullopt);
  EXPECT_EQ(index.numDistinctObjects(), std::nullopt);
  AD_EXPECT_THROW_WITH_MESSAGE(
      index.numDistinctCol0(
          static_cast<Permutation::Enum>(qlever::enumSize<Permutation::Enum>)),
      ::testing::ContainsRegex("should be unreachable"));

  const IndexImpl& indexNoPatterns =
      makeQec("", true, false)->getIndex().getImpl();
  AD_EXPECT_THROW_WITH_MESSAGE(
      indexNoPatterns.getAvgNumDistinctPredicatesPerSubject(),
      ::testing::ContainsRegex("requires a loaded patterns file"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      indexNoPatterns.getAvgNumDistinctSubjectsPerPredicate(),
      ::testing::ContainsRegex("requires a loaded patterns file"));
}

TEST(IndexTest, getPermutation) {
  using enum Permutation::Enum;
  const IndexImpl& index = getQec()->getIndex().getImpl();
  EXPECT_EQ(&index.PSO(), &index.getPermutation(PSO));
  EXPECT_EQ(&index.POS(), &index.getPermutation(POS));
  EXPECT_EQ(&index.SOP(), &index.getPermutation(SOP));
  EXPECT_EQ(&index.SPO(), &index.getPermutation(SPO));
  EXPECT_EQ(&index.OPS(), &index.getPermutation(OPS));
  EXPECT_EQ(&index.OSP(), &index.getPermutation(OSP));
}

TEST(IndexTest, trivialGettersAndSetters) {
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.memoryLimitIndexBuilding() = 7_kB;
  EXPECT_EQ(index.memoryLimitIndexBuilding(), 7_kB);
  EXPECT_EQ(std::as_const(index).memoryLimitIndexBuilding(), 7_kB);
  index.parserBufferSize() = 8_kB;
  EXPECT_EQ(index.parserBufferSize(), 8_kB);
  EXPECT_EQ(std::as_const(index).parserBufferSize(), 8_kB);
}

// Test that an index build with a locale other than the default `en_US` logs a
// warning, and that an index build with the default locale does not.
TEST(IndexTest, warningForNonDefaultLocale) {
  ENFORCE_LOG_LEVEL_OR_SKIP(WARN);
  // Build a small index with the given `language` and `country` of the locale
  // and return the log of the build (built without `makeTestIndex`, which
  // discards the log output).
  std::string basename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&basename] { deleteTestIndexFiles(basename); };
  ad_utility::makeOfstream(basename + ".ttl") << "<a> <b> <c> .";
  auto buildAndGetLog = [&basename](std::string_view language,
                                    std::string_view country) {
    Index index = makeIndexWithTestSettings();
    index.setOnDiskBase(basename);
    index.setSettingsJson({{"locale",
                            {{"language", language},
                             {"country", country},
                             {"ignore-punctuation", false}}}});
    auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();
    index.createFromFiles(
        {qlever::InputFileSpecification{
            basename + ".ttl", qlever::Filetype::Turtle, std::nullopt}},
        1);
    return logStream.str();
  };
  auto warning = ::testing::HasSubstr(
      "You are using a locale other than the default en_US");

  // Only a language or a country other than the default gives the warning.
  EXPECT_THAT(buildAndGetLog("en", "US"), ::testing::Not(warning));
  EXPECT_THAT(buildAndGetLog("de", "US"), warning);
  EXPECT_THAT(buildAndGetLog("en", "CA"), warning);
}

// _____________________________________________________________________________
TEST(IndexTest, destructorLogsUnloading) {
  ENFORCE_LOG_LEVEL_OR_SKIP(INFO);
  // An `Index` that was loaded from disk logs on destruction.
  std::string basename = gtestCurrentTestName();
  ad_utility::testing::makeTestIndex(basename, "<a> <b> <c> .");
  {
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    std::optional<Index> index;
    index.emplace(ad_utility::makeUnlimitedAllocator<Id>());
    index->createFromOnDiskIndex(basename, false);
    index.reset();
    EXPECT_THAT(logStream.str(),
                ::testing::HasSubstr(absl::StrCat(
                    "Index with basename \"", basename, "\" was unloaded")));
  }
  // An `Index` that was never loaded from disk (for example, one that was
  // merely built) stays silent on destruction.
  {
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    std::optional<Index> index;
    index.emplace(ad_utility::makeUnlimitedAllocator<Id>());
    index->setOnDiskBase("someIndexBase");
    index.reset();
    EXPECT_THAT(logStream.str(),
                ::testing::Not(::testing::HasSubstr("was unloaded")));
  }
  // A moved-from `Index` no longer owns an `IndexImpl` and therefore stays
  // silent on destruction. We reset it while `movedInto` is still alive, so no
  // unload message may be logged at that point.
  {
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    std::optional<Index> index;
    index.emplace(ad_utility::makeUnlimitedAllocator<Id>());
    index->createFromOnDiskIndex(basename, false);
    Index movedInto{std::move(index).value()};
    index.reset();
    EXPECT_THAT(logStream.str(),
                ::testing::Not(::testing::HasSubstr("was unloaded")));
  }
}

TEST(IndexTest, updateInputFileSpecificationsAndLog) {
  using enum qlever::Filetype;
  std::vector<qlever::InputFileSpecification> singleFileSpec = {
      {"singleFile.ttl", Turtle, std::nullopt}};
  std::vector<qlever::InputFileSpecification> twoFilesSpec = {
      {"firstFile.ttl", Turtle, std::nullopt},
      {"secondFile.ttl", Turtle, std::nullopt}};
  using namespace ::testing;

  // Call `updateInputFileSpecificationsAndLog` and return its log output.
  auto updateAndGetLog =
      [](std::vector<qlever::InputFileSpecification>& spec,
         std::optional<bool> parallelParsingSpecifiedViaJson) {
        auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
        IndexImpl::updateInputFileSpecificationsAndLog(
            spec, parallelParsingSpecifiedViaJson);
        return logStream.str();
      };
  // The input streams are logged at `INFO`, the deprecation at `WARN`.
  auto logsSingleFile =
      ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(HasSubstr("singleFile.ttl"));
  auto logsTwoFiles = ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(
      HasSubstr("from 2 input streams"));
  auto warnsDeprecated =
      ifLogLevelIsCompiledIn<LogLevel::Enum::WARN>(HasSubstr("deprecated"));
  auto doesNotWarn = Not(HasSubstr("deprecated"));

  // Parallel parsing not specified anywhere. For a single input stream, we then
  // default to `true` for reasons of backwards compatibility, but this is
  // deprecated. For multiple input streams, we default to `false` and this is
  // normal behavior.
  {
    singleFileSpec.at(0).parseInParallelSetExplicitly_ = false;
    EXPECT_THAT(updateAndGetLog(singleFileSpec, std::nullopt),
                AllOf(logsSingleFile, warnsDeprecated));
    EXPECT_TRUE(singleFileSpec.at(0).parseInParallel_);
  }
  {
    twoFilesSpec.at(0).parseInParallelSetExplicitly_ = false;
    twoFilesSpec.at(1).parseInParallelSetExplicitly_ = false;
    EXPECT_THAT(updateAndGetLog(twoFilesSpec, std::nullopt),
                AllOf(logsTwoFiles, doesNotWarn));
    EXPECT_FALSE(twoFilesSpec.at(0).parseInParallel_);
    EXPECT_FALSE(twoFilesSpec.at(1).parseInParallel_);
  }

  // Parallel parsing specified on the command line and not in the
  // `settings.json`. This is normal behavior (no deprecation warning).
  for (auto parallelParsing : {true, false}) {
    singleFileSpec.at(0).parseInParallel_ = parallelParsing;
    singleFileSpec.at(0).parseInParallelSetExplicitly_ = true;
    EXPECT_THAT(updateAndGetLog(singleFileSpec, std::nullopt),
                AllOf(logsSingleFile, doesNotWarn));
    EXPECT_EQ(singleFileSpec.at(0).parseInParallel_, parallelParsing);
  }
  {
    twoFilesSpec.at(0).parseInParallel_ = true;
    twoFilesSpec.at(1).parseInParallel_ = false;
    twoFilesSpec.at(0).parseInParallelSetExplicitly_ = true;
    twoFilesSpec.at(1).parseInParallelSetExplicitly_ = true;
    EXPECT_THAT(updateAndGetLog(twoFilesSpec, std::nullopt),
                AllOf(logsTwoFiles, doesNotWarn));
    EXPECT_TRUE(twoFilesSpec.at(0).parseInParallel_);
    EXPECT_FALSE(twoFilesSpec.at(1).parseInParallel_);
  }

  // Parallel parsing not specified on the command line, but explicitly set in
  // the `settings.json` file. This is deprecated for a single input
  // stream and forbidden for multiple input streams.
  {
    singleFileSpec.at(0).parseInParallelSetExplicitly_ = false;
    EXPECT_THAT(updateAndGetLog(singleFileSpec, true),
                AllOf(logsSingleFile, warnsDeprecated));
    EXPECT_TRUE(singleFileSpec.at(0).parseInParallel_);
  }
  {
    twoFilesSpec.at(0).parseInParallelSetExplicitly_ = false;
    twoFilesSpec.at(1).parseInParallelSetExplicitly_ = false;
    AD_EXPECT_THROW_WITH_MESSAGE(
        IndexImpl::updateInputFileSpecificationsAndLog(twoFilesSpec, true),
        AllOf(Not(HasSubstr("from 2 input streams")), HasSubstr("forbidden")));
  }
}

// Test that `parallel-parsing` in the settings JSON is respected when building
// an index from a single input file that does not specify parallel parsing.
TEST(IndexTest, parallelParsingFromSettingsJson) {
  std::string basename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&basename] { deleteTestIndexFiles(basename); };
  // An input file with a multiline literal, which the parallel parser does not
  // support.
  ad_utility::makeOfstream(basename + ".ttl")
      << "<s> <p> \"\"\"multiline\nliteral\"\"\" .\n";

  // Build the index with `parallel-parsing` set to the given value in the
  // settings JSON.
  auto buildIndex = [&](bool parallelParsing) {
    Index index = makeIndexWithTestSettings();
    index.setOnDiskBase(basename);
    index.setSettingsJson(
        nlohmann::json{{"parallel-parsing", parallelParsing}});
    index.createFromFiles(
        {qlever::InputFileSpecification{
            basename + ".ttl", qlever::Filetype::Turtle, std::nullopt}},
        1);
  };

  // With `false` the sequential parser is used and the build succeeds, with
  // `true` the parallel parser rejects the multiline literal.
  EXPECT_NO_THROW(buildIndex(false));
  AD_EXPECT_THROW_WITH_MESSAGE(buildIndex(true),
                               ::testing::HasSubstr("multiline string"));
}

// Test that settings that are neither a JSON object nor `null` are rejected,
// and that an empty object and `null` are accepted.
TEST(IndexTest, settingsJsonMustBeAnObjectOrNull) {
  Index index = makeIndexWithTestSettings();

  // An empty object and `null` (which is what `nlohmann::json{}` is) are
  // accepted.
  EXPECT_NO_THROW(index.setSettingsJson(nlohmann::json::object()));
  EXPECT_NO_THROW(index.setSettingsJson(nlohmann::json{}));

  // Every other type is rejected, and the error message names the type.
  for (const auto& [json, type] :
       std::vector<std::pair<nlohmann::json, std::string>>{
           {nlohmann::json::array({1, 2}), "array"},
           {nlohmann::json(42), "number"},
           {nlohmann::json("settings.json"), "string"}}) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        index.setSettingsJson(json),
        ::testing::AllOf(::testing::HasSubstr("must be a JSON object"),
                         ::testing::HasSubstr(absl::StrCat("`", type, "`"))));
  }
}

// Test that an index can be built from a type-erased range of input files.
TEST(IndexTest, createFromFilesTypeErased) {
  std::string basename = gtestCurrentTestName();
  absl::Cleanup cleanup = [&basename] { deleteTestIndexFiles(basename); };
  // Build an index from an input file with two triples.
  ad_utility::makeOfstream(basename + ".ttl") << "<s> <p> <o1>, <o2> .\n";
  {
    Index index = makeIndexWithTestSettings();
    index.setOnDiskBase(basename);
    index.getImpl().createFromFiles(
        ad_utility::InputRangeTypeErased{
            std::vector<qlever::InputFileSpecification>{
                {basename + ".ttl", qlever::Filetype::Turtle, std::nullopt}}},
        1);
  }

  // The index can be loaded and contains both triples.
  Index index = makeIndexWithTestSettings();
  index.createFromOnDiskIndex(basename, false);
  EXPECT_EQ(index.numTriples().normal, 2u);
}

TEST(IndexTest, getBlankNodeManager) {
  // The `blankNodeManager_` is initialized after initializing the Index itself.
  // Therefore we expect a throw when the getter is called by an
  // uninitialized Index.
  Index index{ad_utility::makeUnlimitedAllocator<Id>()};
  EXPECT_ANY_THROW(index.getBlankNodeManager());
  // The same holds for the access via the `LocalVocabContext`.
  EXPECT_ANY_THROW(index.getLocalVocabContext().getBlankNodeManager());

  // Index is initialized -> no throw
  const Index& index2 = getQec("")->getIndex();
  EXPECT_NO_THROW(index2.getBlankNodeManager());
  EXPECT_NO_THROW(index2.getLocalVocabContext().getBlankNodeManager());

  // Given an Index, ensure that the BlankNodeManager's `minIndex_` is set to
  // the number of blank nodes the Index is initialized with.
  std::string kb =
      "_:a <b> <c> .\n"
      "_:b <c> <a> .\n"
      "_:c <a> <b> .";
  const Index& index3 = getQec(kb)->getIndex();
  EXPECT_EQ(index3.getBlankNodeManager()->minIndex_, 3);
}

// _____________________________________________________________________________
TEST(IndexImpl, recomputeStatistics) {
  std::string turtleInput =
      "<x> <label> \"alpha\" . <x> <label> \"A\" . "
      "<y> <label> \"Beta\". <z> <label> \"zz\"@en";
  auto index = makeTestIndex("recomputeStatistics", std::move(turtleInput));
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();

  auto& indexImpl = index.getImpl();
  // No-op, should return the same stats.
  auto result = indexImpl.recomputeStatistics(
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState(),
      executor());
  EXPECT_EQ(result, indexImpl.configurationJson_);

  auto getId = makeGetId(index);
  // Now, modify the index by adding triples.
  Id blankNodeId = Id::makeFromBlankNodeIndex(BlankNodeIndex::make(42));
  index.deltaTriplesManager().modify<void>([&cancellationHandle, blankNodeId,
                                            &indexImpl, &getId](
                                               DeltaTriples& deltaTriples) {
    LocalVocabEntry zzz =
        iriLocalVocabEntry("<zzz>", indexImpl.getLocalVocabContext());
    LocalVocabEntry literal = localVocabEntryFromStringRepresentation(
        "\"test\"@en", indexImpl.getLocalVocabContext());
    auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
    Id zzzId = getLocalVocabId(zzz);
    Id literalId = getLocalVocabId(literal);
    // Create duplicate in different graph.
    Id x = getId("<x>");
    Id label = getId("<label>");
    Id alpha = getId("\"alpha\"");
    deltaTriples.insertTriples(
        cancellationHandle, {IdTriple{{x, label, alpha, x}},
                             IdTriple{{blankNodeId, zzzId, literalId, zzzId}}});
  });

  // Three scenarios, where each one unloads two more permutations: all
  // permutations are loaded, then only one permutation that starts with the
  // subject (`SOP`) and one that starts with the object (`OPS`), then none of
  // them.
  using Permutations = std::vector<Permutation::Enum>;
  for (const Permutations& permutationsToUnload :
       {Permutations{}, Permutations{Permutation::SPO, Permutation::OSP},
        Permutations{Permutation::SOP, Permutation::OPS}}) {
    using NNAI = Index::NumNormalAndInternal;

    // Overwrite the `permutationsToUnload` with unloaded permutations.
    for (auto permutation : permutationsToUnload) {
      indexImpl.getPermutation(permutation) =
          Permutation{permutation, ad_utility::makeUnlimitedAllocator<Id>()};
    }
    bool canCountSubjectsAndObjects =
        indexImpl.hasPermutation(Permutation::SOP) &&
        indexImpl.hasPermutation(Permutation::OPS);
    if (!canCountSubjectsAndObjects) {
      // Zero out original values.
      indexImpl.configurationJson_["num-subjects"] = NNAI(0, 0);
      indexImpl.configurationJson_["num-objects"] = NNAI(0, 0);
    }

    // The subjects and objects are counted as long as one permutation that
    // starts with them is loaded, otherwise the old values are kept.
    auto newStats = indexImpl.recomputeStatistics(
        index.deltaTriplesManager().getCurrentLocatedTriplesSharedState(),
        executor());
    EXPECT_NE(newStats, indexImpl.configurationJson_);
    EXPECT_EQ(newStats["num-triples"], NNAI(6, 7));
    EXPECT_EQ(newStats["num-predicates"], NNAI(2, 4));
    if (canCountSubjectsAndObjects) {
      EXPECT_EQ(newStats["num-subjects"], NNAI(4, 0));
      EXPECT_EQ(newStats["num-objects"], NNAI(5, 0));
    } else {
      EXPECT_EQ(newStats["num-subjects"], NNAI(0, 0));
      EXPECT_EQ(newStats["num-objects"], NNAI(0, 0));
    }
  }
}

// _____________________________________________________________________________
TEST(IndexImpl, countDistinct) {
  std::vector<IdTable> tables;
  tables.push_back(makeIdTableFromVector({{1}, {2}}));
  tables.push_back(makeIdTableFromVector({{2}, {2}}));

  size_t counter = 0;
  std::optional<Id> lastId;
  for (const IdTable& table : tables) {
    IndexImpl::countDistinct(lastId, counter, table);
  }
  EXPECT_EQ(counter, 2);
}

// _____________________________________________________________________________
TEST(IndexImpl, createPermutation) {
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [directory, cleanup] = makeTemporaryDirectory("createPermutation");
  auto onDiskBase = directory + "/index";
  index.setOnDiskBase(onDiskBase);
  std::vector<IdTableStatic<0>> tables;
  tables.push_back(
      makeIdTableFromVector({{1, 1, 1, 0}, {1, 2, 1, 0}, {2, 3, 1, 0}}));
  tables.push_back(
      makeIdTableFromVector({{2, 4, 1, 0}, {2, 5, 1, 0}, {3, 6, 1, 0}}));

  Permutation permutation{Permutation::PSO,
                          ad_utility::makeUnlimitedAllocator<Id>()};
  auto [uniquePredicates, meta] = index.createPermutationWithoutMetadata(
      4,
      ad_utility::InputRangeTypeErased{std::array<IdTableStatic<0>, 2>{
          tables.at(0).clone(), tables.at(1).clone()}},
      permutation, false, executor());
  index.finalizePermutation(meta, permutation, false);

  EXPECT_EQ(uniquePredicates, 3);
  EXPECT_TRUE(ql::filesystem::exists(onDiskBase + ".index.pso"));
  EXPECT_TRUE(ql::filesystem::exists(onDiskBase + ".index.pso.meta"));

  auto [uniqueInternalPredicates, internalMeta] =
      index.createPermutationWithoutMetadata(
          4, ad_utility::InputRangeTypeErased{std::move(tables)}, permutation,
          true, executor());
  index.finalizePermutation(internalMeta, permutation, true);

  EXPECT_EQ(uniqueInternalPredicates, 3);
  EXPECT_TRUE(ql::filesystem::exists(onDiskBase + ".internal.index.pso"));
  EXPECT_TRUE(ql::filesystem::exists(onDiskBase + ".internal.index.pso.meta"));

  permutation.loadFromDisk(onDiskBase, true);
  index.deltaTriplesManager().modify<void>(
      [&permutation](DeltaTriples& deltaTriples) {
        permutation.setOriginalMetadataForDeltaTriples(deltaTriples);
      });

  auto state =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  ScanSpecification scanSpec{std::nullopt, std::nullopt, std::nullopt};
  for (bool internal : {false, true}) {
    const auto& actualPermutation =
        internal ? permutation.internalPermutation() : permutation;
    auto scan = actualPermutation.lazyScan(
        actualPermutation.getScanSpecAndBlocks(scanSpec, *state), std::nullopt,
        std::vector<ColumnIndex>{ADDITIONAL_COLUMN_GRAPH_ID},
        std::make_shared<ad_utility::SharedCancellationHandle::element_type>(),
        *state, executor());
    auto begin = scan.begin();
    ASSERT_NE(begin, scan.end());
    EXPECT_EQ(*begin, makeIdTableFromVector({{1, 1, 1, 0},
                                             {1, 2, 1, 0},
                                             {2, 3, 1, 0},
                                             {2, 4, 1, 0},
                                             {2, 5, 1, 0},
                                             {3, 6, 1, 0}}));
    ++begin;
    EXPECT_EQ(begin, scan.end());
  }
}

// _____________________________________________________________________________
TEST(IndexImpl, writePatternsToFile) {
  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [directory, cleanup] = makeTemporaryDirectory("writePatternsToFile");
  auto onDiskBase = directory + "/index";
  index.setOnDiskBase(onDiskBase);
  index.avgNumDistinctSubjectsPerPredicate_ = 1337.5;
  index.avgNumDistinctPredicatesPerSubject_ = 3.14;
  index.numDistinctSubjectPredicatePairs_ = 42;

  std::vector<std::vector<Id>> data;
  data.push_back({Id::makeFromInt(1), Id::makeFromInt(2)});
  data.push_back({Id::makeFromInt(3), Id::makeFromInt(4)});

  index.getPatterns() = CompactVectorOfStrings{data};
  index.writePatternsToFile();

  ASSERT_TRUE(ql::filesystem::exists(onDiskBase + ".index.patterns"));

  double avgNumDistinctSubjectsPerPredicate;
  double avgNumDistinctPredicatesPerSubject;
  uint64_t numDistinctSubjectPredicatePairs;
  CompactVectorOfStrings<Id> result;

  PatternCreator::readPatternsFromFile(
      onDiskBase + ".index.patterns", avgNumDistinctSubjectsPerPredicate,
      avgNumDistinctPredicatesPerSubject, numDistinctSubjectPredicatePairs,
      result);

  EXPECT_EQ(index.avgNumDistinctSubjectsPerPredicate_,
            avgNumDistinctSubjectsPerPredicate);
  EXPECT_EQ(index.avgNumDistinctPredicatesPerSubject_,
            avgNumDistinctPredicatesPerSubject);
  EXPECT_EQ(index.numDistinctSubjectPredicatePairs_,
            numDistinctSubjectPredicatePairs);
  EXPECT_TRUE(ql::ranges::equal(CompactVectorOfStrings{data}, result,
                                ql::ranges::equal));
}

// _____________________________________________________________________________
TEST(IndexImpl, loadConfigFromOldIndex) {
  auto [directory, cleanup] = makeTemporaryDirectory("loadConfigFromOldIndex");
  auto onDiskBase = directory + "/index";
  IndexImpl other{ad_utility::makeUnlimitedAllocator<Id>()};
  other.rowsPerBlock() = 1337;
  other.avgNumDistinctPredicatesPerSubject_ = 3.14;
  other.avgNumDistinctSubjectsPerPredicate_ = 1337.5;
  other.numDistinctSubjectPredicatePairs_ = 42;
  // The order of the vocabulary is taken from the existing index.
  other.codepointOrder_ = true;
  other.legacyVocabularyOrder_ = true;
  nlohmann::json stats;

  Index::NumNormalAndInternal numTriples{42, 1337};
  Index::NumNormalAndInternal numPredicates{9999, 1010};
  Index::NumNormalAndInternal numSubjects{8888, 2020};
  Index::NumNormalAndInternal numObjects{7777, 3030};

  stats["num-triples"] = numTriples;
  stats["num-predicates"] = numPredicates;
  stats["num-subjects"] = numSubjects;
  stats["num-objects"] = numObjects;
  stats["i-just-invented-this"] = "🤠";
  // A rebuilt index keeps the critical settings of the old index and gets the
  // index format version that matches them.
  stats["critical-settings"]["future-setting"] = {{"value", "new"},
                                                  {"legacy-value", "old"}};

  IndexImpl index{ad_utility::makeUnlimitedAllocator<Id>()};
  index.loadConfigFromOldIndex(onDiskBase, other, stats);
  EXPECT_EQ(index.getOnDiskBase(), onDiskBase);
  EXPECT_EQ(index.getKbName(), other.getKbName());
  EXPECT_EQ(index.numTriples(), numTriples);
  EXPECT_EQ(index.numDistinctPredicates(), numPredicates);
  EXPECT_EQ(index.numSubjects_, numSubjects);
  EXPECT_EQ(index.numObjects_, numObjects);
  EXPECT_EQ(index.rowsPerBlock(), other.rowsPerBlock());
  EXPECT_EQ(index.avgNumDistinctPredicatesPerSubject_, 3.14);
  EXPECT_EQ(index.avgNumDistinctSubjectsPerPredicate_, 1337.5);
  EXPECT_EQ(index.numDistinctSubjectPredicatePairs_, 42);
  EXPECT_EQ(index.configurationJson_, stats);

  // The version written to disk will also have these fields.
  stats["git-hash"] = *qlever::version::gitShortHashWithoutLinking.wlock();
  stats["index-format-version"] =
      qlever::indexFormatVersionWithCriticalSettings;
  stats["geo-point-encoding"] =
      ad_utility::GeoPointEncoding{GeoPoint::encoding()};
  stats["has-icu-support"] = false;
  stats["critical-settings"]["vocabulary-order"] = {{"value", "legacy"},
                                                    {"legacy-value", "legacy"}};

  std::string jsonFile = onDiskBase + CONFIGURATION_FILE;
  std::ifstream in{jsonFile};
  nlohmann::json jsonFromFile;
  in >> jsonFromFile;
  EXPECT_EQ(stats, jsonFromFile);

  // The configuration of the rebuilt index records the vocabulary order of the
  // existing index and gets the index format version that matches it, also when
  // the new statistics contain no critical settings (as for `rebuild-index`).
  for (bool legacyVocabularyOrder : {false, true}) {
    // An existing index with the given vocabulary order, and statistics without
    // critical settings.
    other.legacyVocabularyOrder_ = legacyVocabularyOrder;
    nlohmann::json statsWithoutSettings;
    statsWithoutSettings["num-triples"] = numTriples;
    statsWithoutSettings["num-predicates"] = numPredicates;

    // Only an index with the new order gets the version that versions of
    // QLever from before the critical settings refuse.
    IndexImpl rebuilt{ad_utility::makeUnlimitedAllocator<Id>()};
    rebuilt.loadConfigFromOldIndex(onDiskBase, other, statsWithoutSettings);
    nlohmann::json written;
    ad_utility::makeIfstream(jsonFile) >> written;
    EXPECT_EQ(
        qlever::getCriticalSetting(written, qlever::vocabularyOrderSetting),
        legacyVocabularyOrder ? "legacy" : "codepoint");
    EXPECT_EQ(written["index-format-version"].get<qlever::IndexFormatVersion>(),
              legacyVocabularyOrder
                  ? qlever::indexFormatVersion
                  : qlever::indexFormatVersionWithCriticalSettings);
  }
}

// Test that the `has-icu-support` entry of the index configuration determines
// the order of the vocabulary when the index is loaded.
TEST(IndexImpl, icuSupportConfiguration) {
  TestIndexConfig testIndexConfig{"<a> <b> <c> ."};
  testIndexConfig.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
  auto index = makeTestIndex(std::move(testIndexConfig));
  auto& indexImpl = index.getImpl();
  const auto& localeManager = indexImpl.getVocab().getLocaleManager();

  // An index that is built with the legacy order is sorted by ICU
  // collation iff the current binary has ICU support.
  ASSERT_TRUE(indexImpl.configurationJson().contains("has-icu-support"));
  EXPECT_EQ(indexImpl.configurationJson()["has-icu-support"],
            ad_utility::useICUDefault);
  EXPECT_EQ(indexImpl.usesCodepointOrder(), !ad_utility::useICUDefault);
  EXPECT_EQ(localeManager.usesCodepointOrder(), !ad_utility::useICUDefault);
  const auto originalConfig = indexImpl.configurationJson();

  // An index that is sorted by codepoints can be loaded by every binary, which
  // then also uses the codepoint order.
  auto codepointConfig = originalConfig;
  codepointConfig["has-icu-support"] = false;
  EXPECT_NO_THROW(indexImpl.applyConfiguration(codepointConfig));
  EXPECT_TRUE(indexImpl.usesCodepointOrder());
  EXPECT_TRUE(localeManager.usesCodepointOrder());

  // An index that is sorted by ICU collation can only be loaded by a binary
  // with ICU support. This includes the indexes that were built before the
  // flag existed.
  auto icuConfig = originalConfig;
  icuConfig["has-icu-support"] = true;
  auto legacyConfig = originalConfig;
  legacyConfig.erase("has-icu-support");
  for (const auto& config : {icuConfig, legacyConfig}) {
    if constexpr (ad_utility::useICUDefault) {
      EXPECT_NO_THROW(indexImpl.applyConfiguration(config));
      EXPECT_FALSE(indexImpl.usesCodepointOrder());
      EXPECT_FALSE(localeManager.usesCodepointOrder());
    } else {
      AD_EXPECT_THROW_WITH_MESSAGE(
          indexImpl.applyConfiguration(config),
          ::testing::HasSubstr("was built with ICU (Unicode) support, but"));
    }
  }
}

// Test the order of the vocabulary for all combinations of the requested order
// or the order of the index and a binary with or without ICU.
TEST(IndexImpl, codepointOrderSettings) {
  // A binary with ICU builds an index with the requested order, a binary
  // without ICU always uses the codepoint order.
  EXPECT_FALSE(IndexImpl::codepointOrderForBuilding(false, true));
  EXPECT_TRUE(IndexImpl::codepointOrderForBuilding(true, true));
  EXPECT_TRUE(IndexImpl::codepointOrderForBuilding(false, false));
  EXPECT_TRUE(IndexImpl::codepointOrderForBuilding(true, false));

  // The order when an index is loaded.
  auto config = [](std::optional<bool> hasIcuSupport) {
    nlohmann::json configuration = nlohmann::json::object();
    if (hasIcuSupport.has_value()) {
      configuration["has-icu-support"] = hasIcuSupport.value();
    }
    return configuration;
  };
  // A binary with ICU uses the order of the index. Indexes without the entry
  // were sorted by ICU collation.
  EXPECT_FALSE(IndexImpl::codepointOrderForLoading(config(std::nullopt), true));
  EXPECT_FALSE(IndexImpl::codepointOrderForLoading(config(true), true));
  EXPECT_TRUE(IndexImpl::codepointOrderForLoading(config(false), true));
  // A binary without ICU can only load indexes that are sorted by codepoints.
  EXPECT_TRUE(IndexImpl::codepointOrderForLoading(config(false), false));
  for (auto hasIcuSupport : {std::optional<bool>{}, std::optional{true}}) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        IndexImpl::codepointOrderForLoading(config(hasIcuSupport), false),
        ::testing::HasSubstr("was built with ICU (Unicode) support, but"));
  }
}

// Test that an index built with the codepoint order is sorted by codepoints
// and records this in its configuration.
TEST(IndexImpl, codepointOrder) {
  // Plain literals that are sorted differently by the ICU collation and by
  // codepoints.
  TestIndexConfig config{"<s> <p> \"a\" . <s> <p> \"B\" . <s> <p> \"Z\" ."};
  config.vocabularyOrder = ad_utility::VocabularyOrder::Codepoint;
  auto index = makeTestIndex(std::move(config));
  // NOTE: `makeTestIndex` loads the index from disk, so this also checks that
  // the order is detected when the index is loaded.
  const auto& impl = index.getImpl();
  EXPECT_TRUE(impl.usesCodepointOrder());
  EXPECT_TRUE(impl.getVocab().getLocaleManager().usesCodepointOrder());
  EXPECT_EQ(impl.configurationJson()["has-icu-support"], false);

  // The vocabulary is sorted by codepoints (with ICU collation, the order would
  // be "a" < "B" < "Z").
  auto getVocabIndex = [&impl](const std::string& word) {
    VocabIndex idx;
    EXPECT_TRUE(impl.getVocab().getId(word, &idx)) << word;
    return idx;
  };
  EXPECT_LT(getVocabIndex("\"B\""), getVocabIndex("\"Z\""));
  EXPECT_LT(getVocabIndex("\"Z\""), getVocabIndex("\"a\""));
}

// Test that an index built with the codepoint order compares IRIs without
// their closing `>`, records the order as a critical setting in its
// configuration (so that versions of QLever that do not know the setting
// refuse the index), and that an index without the setting is loaded with the
// legacy order that compares the full IRIs.
TEST(IndexImpl, iriOrderWithoutClosingBracket) {
  {
    TestIndexConfig config{
        "<s> <p> <x/1> . <s> <p> <x/10> . <s> <p> <x/a> . <s> <p> <x/a/b> ."};
    config.vocabularyOrder = ad_utility::VocabularyOrder::Codepoint;
    auto index = makeTestIndex(std::move(config));
    auto& impl = index.getImpl();
    // NOTE: `makeTestIndex` loads the index from disk, so this also checks that
    // the order is detected when the index is loaded.
    EXPECT_FALSE(impl.usesLegacyVocabularyOrder());
    EXPECT_FALSE(
        impl.getVocab().getCaseComparator().usesLegacyVocabularyOrder());
    const auto& configuration = impl.configurationJson();
    EXPECT_EQ(qlever::getCriticalSetting(configuration,
                                         qlever::vocabularyOrderSetting),
              "codepoint");
    EXPECT_EQ(
        configuration["index-format-version"].get<qlever::IndexFormatVersion>(),
        qlever::indexFormatVersionWithCriticalSettings);
    EXPECT_THAT(qlever::checkCriticalSettings(
                    configuration, ql::span<const qlever::CriticalSetting>{}),
                ::testing::Optional(::testing::HasSubstr(
                    "\"vocabulary-order\" = \"codepoint\"")));

    // An IRI comes before the IRIs that it is a prefix of.
    auto getVocabIndex = [&impl](const std::string& word) {
      VocabIndex idx;
      EXPECT_TRUE(impl.getVocab().getId(word, &idx)) << word;
      return idx;
    };
    EXPECT_LT(getVocabIndex("<x/1>"), getVocabIndex("<x/10>"));
    EXPECT_LT(getVocabIndex("<x/a>"), getVocabIndex("<x/a/b>"));

    // The range of an IRI prefix contains the IRIs whose string starts with
    // the prefix, so a prefix that ends with `>` matches no IRI.
    auto numWordsWithPrefix = [&impl](std::string_view prefix) {
      auto [begin, end] = impl.prefixRanges(prefix).ranges().front();
      return end.get() - begin.get();
    };
    EXPECT_EQ(numWordsWithPrefix("<x/1"), 2);
    EXPECT_EQ(numWordsWithPrefix("<x/a"), 2);
    EXPECT_EQ(numWordsWithPrefix("<x/a>"), 0);

    // An index without the setting (built before it existed) uses the legacy
    // order.
    auto legacyConfig = impl.configurationJson();
    legacyConfig["critical-settings"].erase("vocabulary-order");
    legacyConfig["index-format-version"] = qlever::indexFormatVersion;
    impl.applyConfiguration(legacyConfig);
    EXPECT_TRUE(impl.usesLegacyVocabularyOrder());
    EXPECT_TRUE(
        impl.getVocab().getCaseComparator().usesLegacyVocabularyOrder());
  }
}

// Test the names of the vocabulary orders in the option of `qlever-index`.
TEST(IndexTest, vocabularyOrderNames) {
  using ad_utility::VocabularyOrder;

  // Both names are parsed to their order.
  EXPECT_EQ(VocabularyOrder::fromString("legacy"), VocabularyOrder::Legacy);
  EXPECT_EQ(VocabularyOrder::fromString("codepoint"),
            VocabularyOrder::Codepoint);

  // An unknown name throws.
  AD_EXPECT_THROW_WITH_MESSAGE(
      VocabularyOrder::fromString("collation"),
      ::testing::HasSubstr("is not a valid vocabulary order"));

  // The names are exactly the values of the critical setting, with the name of
  // the legacy order as its legacy value.
  const auto& setting = qlever::vocabularyOrderSetting;
  std::vector<std::string_view> names;
  for (auto order : VocabularyOrder::all()) {
    names.push_back(VocabularyOrder{order}.toString());
  }
  EXPECT_THAT(names,
              ::testing::UnorderedElementsAreArray(setting.supportedValues_));
  EXPECT_EQ(VocabularyOrder::Legacy.toString(), setting.legacyValue_);
}

// Test that an index that is built with the legacy order compares the full
// IRIs, and that it is loaded with that order.
TEST(IndexImpl, legacyVocabularyOrder) {
  {
    TestIndexConfig config{"<s> <p> <x/a> . <s> <p> <x/a/b> ."};
    config.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
    auto index = makeTestIndex(std::move(config));
    auto& impl = index.getImpl();
    // NOTE: `makeTestIndex` loads the index from disk, so this also checks that
    // the order is detected when the index is loaded.
    EXPECT_TRUE(impl.usesLegacyVocabularyOrder());
    EXPECT_TRUE(
        impl.getVocab().getCaseComparator().usesLegacyVocabularyOrder());
    // The setting has its legacy value, so the index keeps the index format
    // version from before the critical settings, and versions of QLever that
    // do not know the setting load it.
    const auto& configuration = impl.configurationJson();
    EXPECT_EQ(qlever::getCriticalSetting(configuration,
                                         qlever::vocabularyOrderSetting),
              "legacy");
    EXPECT_EQ(
        configuration["index-format-version"].get<qlever::IndexFormatVersion>(),
        qlever::indexFormatVersion);
    EXPECT_EQ(qlever::checkCriticalSettings(
                  configuration, ql::span<const qlever::CriticalSetting>{}),
              std::nullopt);

    // `>` comes after `/` in the codepoint order and in the ICU collation.
    auto getVocabIndex = [&impl](const std::string& word) {
      VocabIndex idx;
      EXPECT_TRUE(impl.getVocab().getId(word, &idx)) << word;
      return idx;
    };
    EXPECT_LT(getVocabIndex("<x/a/b>"), getVocabIndex("<x/a>"));
  }
}

namespace {
// Return a minimal configuration (index metadata) that
// `IndexImpl::applyConfiguration` accepts. The tests below tamper with single
// keys of this configuration to exercise the handling of metadata that stems
// from an older or from an unsupported index format.
nlohmann::json minimalValidConfiguration() {
  nlohmann::json configuration;
  configuration["git-hash"] = "f00ba4";
  configuration["index-format-version"] = qlever::indexFormatVersion;
  configuration["geo-point-encoding"] = "z-order";
  configuration["has-icu-support"] = ad_utility::useICUDefault;
  configuration["locale"]["language"] = "en";
  configuration["locale"]["country"] = "US";
  configuration["locale"]["ignore-punctuation"] = false;
  configuration["num-predicates"] = Index::NumNormalAndInternal{2, 1};
  // This is the key `BLANK_NODE_ALLOCATION_START` from `IndexImpl.cpp`.
  configuration["num-blank-nodes-total"] = 0;
  return configuration;
}
}  // namespace

// _____________________________________________________________________________
TEST(IndexImpl, applyConfigurationGitHash) {
  // The git hash of the QLever version that built the index is logged and
  // stored in the `IndexImpl`.
  {
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    ASSERT_NO_THROW(indexImpl.applyConfiguration(minimalValidConfiguration()));
    EXPECT_THAT(
        logStream.str(),
        ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(::testing::HasSubstr(
            "The git hash used to build this index was \"f00ba4\"")));
    EXPECT_EQ(indexImpl.getGitShortHash(), "f00ba4");
  }

  // For an index that was built before the git hash was stored in the metadata,
  // this fact is logged. The hash is also a required key of the metadata, hence
  // applying such a configuration ultimately throws.
  {
    auto configuration = minimalValidConfiguration();
    configuration.erase("git-hash");
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    AD_EXPECT_THROW_WITH_MESSAGE(
        indexImpl.applyConfiguration(configuration),
        ::testing::HasSubstr("The required key \"git-hash\" was not found in "
                             "the `meta-data.json`"));
    EXPECT_THAT(
        logStream.str(),
        ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(
            ::testing::HasSubstr("The index was built before git commit "
                                 "hashes were stored in the index meta "
                                 "data")));
  }
}

// Test the keys of the configuration that store the permutations of an index.
TEST(IndexImpl, applyConfigurationPermutations) {
  // A freshly built index stores its permutations in the key `permutations`,
  // and also in the key `has-all-permutations` of older versions of QLever.
  for (bool loadAllPermutations : {true, false}) {
    ad_utility::testing::TestIndexConfig config{"<a> <b> <c> ."};
    config.loadAllPermutations = loadAllPermutations;
    config.usePatterns = loadAllPermutations;
    const auto& configuration = ad_utility::testing::getQec(std::move(config))
                                    ->getIndex()
                                    .getImpl()
                                    .configurationJson();
    auto expected =
        loadAllPermutations
            ? std::vector<std::string>{"PSO", "POS", "SPO", "SOP", "OPS", "OSP"}
            : std::vector<std::string>{"PSO", "POS"};
    EXPECT_EQ(configuration.at("permutations").get<std::vector<std::string>>(),
              expected);
    EXPECT_EQ(configuration.at("has-all-permutations").get<bool>(),
              loadAllPermutations);
  }

  // Apply a configuration and return whether all permutations are loaded.
  auto loadsAllPermutations = [](const nlohmann::json& configuration) {
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    indexImpl.applyConfiguration(configuration);
    return Permutation::isSameSet(indexImpl.permutationsToLoad(),
                                  Permutation::PERMUTATIONS_WITHOUT_GRAPH);
  };
  // Without any of the keys, the index has all permutations.
  EXPECT_TRUE(loadsAllPermutations(minimalValidConfiguration()));

  // An index of an older version of QLever only has the key
  // `has-all-permutations`.
  for (bool hasAllPermutations : {true, false}) {
    auto configuration = minimalValidConfiguration();
    configuration["has-all-permutations"] = hasAllPermutations;
    EXPECT_EQ(loadsAllPermutations(configuration), hasAllPermutations);
  }

  // The key `permutations` takes precedence, and its names are parsed with
  // `Permutation::fromString`.
  {
    auto configuration = minimalValidConfiguration();
    configuration["has-all-permutations"] = false;
    configuration["permutations"] = {"pso", "POSG", "SPO", "SOP", "OPS", "OSP"};
    EXPECT_TRUE(loadsAllPermutations(configuration));
    configuration["permutations"] = {"PSO", "POS", "SOP", "OSP"};
    EXPECT_FALSE(loadsAllPermutations(configuration));
  }

  // The permutations are loaded in the order of `Permutation::ALL` and without
  // duplicates, whatever the order of the key `permutations`.
  {
    auto configuration = minimalValidConfiguration();
    configuration["permutations"] = {"OSP", "POS", "pso", "SPO", "PSO", "OSP"};
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    indexImpl.applyConfiguration(configuration);
    using enum Permutation::Enum;
    EXPECT_THAT(indexImpl.permutationsToLoad(),
                ::testing::ElementsAre(PSO, POS, SPO, OSP));
  }

  // Every index has the PSO and POS permutations.
  {
    auto configuration = minimalValidConfiguration();
    configuration["permutations"] = {"PSO", "SPO"};
    AD_EXPECT_THROW_WITH_MESSAGE(
        loadsAllPermutations(configuration),
        ::testing::HasSubstr("The configuration of the index is corrupt"));
    configuration["permutations"] = {"PSO", "POS", "XYZ"};
    AD_EXPECT_THROW_WITH_MESSAGE(
        loadsAllPermutations(configuration),
        ::testing::HasSubstr("is not the name of a permutation"));
  }
}

// _____________________________________________________________________________
TEST(IndexImpl, applyConfigurationIndexFormatVersion) {
  // Apply the `minimalValidConfiguration()`, but with the
  // `index-format-version` replaced by `version` (or removed, if `version` is
  // `std::nullopt`), to a freshly created `IndexImpl`. Expect that this throws
  // with a message that matches `messageMatcher`, and that the non-throwing
  // `checkIndexFormatVersion` returns exactly the same message.
  auto applyVersionAndExpectThrow = [](std::optional<nlohmann::json> version,
                                       const auto& messageMatcher,
                                       ad_utility::source_location loc =
                                           AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    auto configuration = minimalValidConfiguration();
    if (version.has_value()) {
      configuration["index-format-version"] = version.value();
    } else {
      configuration.erase("index-format-version");
    }
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    auto error = indexImpl.checkIndexFormatVersion(configuration);
    ASSERT_TRUE(error.has_value());
    EXPECT_THAT(error.value(), messageMatcher);
    AD_EXPECT_THROW_WITH_MESSAGE(indexImpl.applyConfiguration(configuration),
                                 ::testing::Eq(error.value()));
  };

  // The current version is accepted.
  {
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    EXPECT_EQ(indexImpl.checkIndexFormatVersion(minimalValidConfiguration()),
              std::nullopt);
    // The previous format with `LatMajor` geo points is accepted as well.
    auto configuration = minimalValidConfiguration();
    configuration["index-format-version"] =
        qlever::indexFormatVersionWithLatMajorGeoPoints;
    EXPECT_EQ(indexImpl.checkIndexFormatVersion(configuration), std::nullopt);
    // The format of an index with critical settings is accepted as well.
    configuration = minimalValidConfiguration();
    configuration["index-format-version"] =
        qlever::indexFormatVersionWithCriticalSettings;
    EXPECT_EQ(indexImpl.checkIndexFormatVersion(configuration), std::nullopt);
  }

  // An index that was built before the index format was versioned at all.
  applyVersionAndExpectThrow(
      std::nullopt,
      ::testing::HasSubstr("This index was built before versioning was "
                           "introduced for QLever's index format"));

  // An index that is newer than the QLever binary that reads it.
  applyVersionAndExpectThrow(
      qlever::IndexFormatVersion{4711, DateYearOrDuration{Date{9999, 12, 31}}},
      ::testing::AllOf(
          ::testing::HasSubstr("The version of QLever you are using is too old "
                               "for this index"),
          ::testing::HasSubstr("PR = 4711"),
          ::testing::HasSubstr("Date = 9999-12-31"),
          ::testing::Not(::testing::HasSubstr("qlever-upgrade-index"))));

  // An index that is older than the QLever binary that reads it, but not in
  // exactly the format that the index upgrader upgrades from. Such an index
  // has to be rebuilt.
  applyVersionAndExpectThrow(
      qlever::IndexFormatVersion{42, DateYearOrDuration{Date{1900, 1, 1}}},
      ::testing::AllOf(
          ::testing::HasSubstr("The index is too old for this version of "
                               "QLever"),
          ::testing::HasSubstr("PR = 42"),
          ::testing::Not(::testing::HasSubstr("qlever-upgrade-index"))));

  // An index in exactly the format that the `qlever-upgrade-index` binary
  // upgrades from. Then the message is one dedicated message that mentions that
  // binary, and not the generic advice. Note that this requires the target
  // format of the upgrader to be a format that the current version of QLever
  // loads (which `convertIndexToCurrentFormat` also checks).
  ASSERT_TRUE(qlever::isLoadableIndexFormatVersion(
      qlever::indexFormatConverter::targetVersion));
  applyVersionAndExpectThrow(
      qlever::indexFormatConverter::sourceVersion,
      ::testing::AllOf(
          ::testing::HasSubstr("but your index uses the previous format"),
          ::testing::HasSubstr("sometimes they are unavoidable"),
          ::testing::HasSubstr("the old index is preserved"),
          ::testing::HasSubstr("qlever-upgrade-index "),
          ::testing::Not(::testing::HasSubstr("The index is too old"))));

  // Malformed versions are reported, but never make the check throw.
  auto malformed = ::testing::HasSubstr(
      "The index format version stored in the index metadata is malformed");
  applyVersionAndExpectThrow(nlohmann::json(42), malformed);
  applyVersionAndExpectThrow(nlohmann::json::array({1, 2}), malformed);
  applyVersionAndExpectThrow(
      nlohmann::json{{"pull-request-number", -3}, {"date", "2024-10-22"}},
      malformed);
  applyVersionAndExpectThrow(
      nlohmann::json{{"pull-request-number", 3}, {"date", 17}}, malformed);
  applyVersionAndExpectThrow(
      nlohmann::json{{"pull-request-number", 3}, {"date", "noDate"}},
      malformed);
  applyVersionAndExpectThrow(nlohmann::json{{"date", "2024-10-22"}}, malformed);
}

// Test that the encoding of the geo points is taken from the configuration of
// the index, and that an index in the format that predates the entry for the
// encoding uses `LatMajor`.
TEST(IndexImpl, applyConfigurationGeoPointEncoding) {
  using ad_utility::GeoPointEncoding;
  absl::Cleanup restoreEncoding{
      [encoding = GeoPoint::encoding()] { GeoPoint::setEncoding(encoding); }};

  // Apply the given `configuration` to a fresh `IndexImpl` (without log
  // output).
  auto apply = [](const nlohmann::json& configuration) {
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    indexImpl.applyConfiguration(configuration);
  };

  // An index in the current format with either encoding.
  auto configuration = minimalValidConfiguration();
  for (auto encoding : {GeoPointEncoding::LatMajor, GeoPointEncoding::ZOrder}) {
    configuration["geo-point-encoding"] = encoding;
    apply(configuration);
    EXPECT_EQ(GeoPoint::encoding(), encoding);
  }

  // An index in the previous format has no entry, and uses `LatMajor`.
  configuration.erase("geo-point-encoding");
  configuration["index-format-version"] =
      qlever::indexFormatVersionWithLatMajorGeoPoints;
  apply(configuration);
  EXPECT_EQ(GeoPoint::encoding(), GeoPointEncoding::LatMajor);

  // An index in the current format without an entry, or with an unknown one,
  // is rejected.
  configuration["index-format-version"] = qlever::indexFormatVersion;
  AD_EXPECT_THROW_WITH_MESSAGE(
      apply(configuration),
      ::testing::HasSubstr("has no entry \"geo-point-encoding\""));
  configuration["geo-point-encoding"] = "lng-major";
  AD_EXPECT_THROW_WITH_MESSAGE(apply(configuration),
                               ::testing::HasSubstr("lng-major"));
}

// Test that an index is refused iff it has a critical setting that this version
// of QLever does not know and that differs from its legacy value, or a known
// one with a value that is not supported, and that an index gets the format
// version `indexFormatVersionWithCriticalSettings` iff a critical setting
// differs from its legacy value.
TEST(IndexImpl, criticalSettings) {
  // The setting `iri-order` with the two values `old` (legacy) and `new`, of
  // which the checks below support either both or only `new`. The setting
  // `id-layout` is not known in the checks below.
  static constexpr std::array<std::string_view, 2> bothValues{"old", "new"};
  static constexpr std::array<std::string_view, 1> onlyNew{"new"};
  qlever::CriticalSetting iriOrder{"iri-order", "old", bothValues};
  std::array known{iriOrder};
  std::array knownWithoutLegacy{
      qlever::CriticalSetting{"iri-order", "old", onlyNew}};
  auto entry = [](std::string_view value, std::string_view legacyValue) {
    return nlohmann::json{{"value", std::string{value}},
                          {"legacy-value", std::string{legacyValue}}};
  };
  auto withSettings = [](const nlohmann::json& settings) {
    auto configuration = minimalValidConfiguration();
    configuration["critical-settings"] = settings;
    return configuration;
  };
  using namespace ::testing;

  // The version for an index with a critical setting that differs from its
  // legacy value is only correct for the current binary format of the index.
  EXPECT_EQ(qlever::indexFormatVersion.prNumber_, 3470)
      << "The index format version has changed. Remove "
         "`indexFormatVersionWithCriticalSettings` (see the note there) and "
         "then this check.";

  // Without critical settings (an index from before the settings), the check
  // passes, the version is the one from before the settings, and a known
  // setting has its legacy value.
  for (const auto& configuration :
       {minimalValidConfiguration(), withSettings(nlohmann::json::object())}) {
    EXPECT_EQ(qlever::checkCriticalSettings(configuration), std::nullopt);
    EXPECT_EQ(qlever::checkCriticalSettings(configuration, known),
              std::nullopt);
    EXPECT_EQ(qlever::indexFormatVersionForConfiguration(configuration),
              qlever::indexFormatVersion);
    EXPECT_EQ(qlever::getCriticalSetting(configuration, iriOrder), "old");
  }

  // `setCriticalSetting` writes the value together with the legacy value, and
  // `getCriticalSetting` reads the value back. A value that is not supported
  // cannot be set.
  auto legacyConfiguration = minimalValidConfiguration();
  qlever::setCriticalSetting(legacyConfiguration, iriOrder, "old");
  EXPECT_EQ(legacyConfiguration["critical-settings"]["iri-order"],
            entry("old", "old"));
  EXPECT_EQ(qlever::getCriticalSetting(legacyConfiguration, iriOrder), "old");
  auto newConfiguration = minimalValidConfiguration();
  qlever::setCriticalSetting(newConfiguration, iriOrder, "new");
  EXPECT_EQ(newConfiguration["critical-settings"]["iri-order"],
            entry("new", "old"));
  EXPECT_EQ(qlever::getCriticalSetting(newConfiguration, iriOrder), "new");
  EXPECT_ANY_THROW(
      qlever::setCriticalSetting(newConfiguration, iriOrder, "newer"));

  // A setting with its legacy value keeps the version from before the
  // settings, and the index is loaded by a version of QLever whether it knows
  // the setting or not.
  EXPECT_EQ(qlever::indexFormatVersionForConfiguration(legacyConfiguration),
            qlever::indexFormatVersion);
  EXPECT_EQ(qlever::checkCriticalSettings(legacyConfiguration), std::nullopt);
  EXPECT_EQ(qlever::checkCriticalSettings(legacyConfiguration, known),
            std::nullopt);

  // A setting that differs from its legacy value gets the version that older
  // versions of QLever refuse. The index is loaded by a version that knows the
  // setting, and refused with the legacy value as a hint by one that does not.
  EXPECT_EQ(qlever::indexFormatVersionForConfiguration(newConfiguration),
            qlever::indexFormatVersionWithCriticalSettings);
  EXPECT_EQ(qlever::checkCriticalSettings(newConfiguration, known),
            std::nullopt);
  auto unknownSetting = Optional(
      AllOf(HasSubstr("the setting \"iri-order\" = \"new\""),
            HasSubstr("which this version of QLever does not know"),
            HasSubstr("rebuild the index with \"iri-order\" = \"old\".")));
  EXPECT_THAT(qlever::checkCriticalSettings(newConfiguration), unknownSetting);

  // With several settings, one unknown setting that differs from its legacy
  // value is enough for a refusal.
  auto twoSettings = withSettings(
      {{"iri-order", entry("new", "old")}, {"id-layout", entry("a", "a")}});
  EXPECT_EQ(qlever::checkCriticalSettings(twoSettings, known), std::nullopt);
  twoSettings["critical-settings"]["id-layout"] = entry("b", "a");
  EXPECT_THAT(
      qlever::checkCriticalSettings(twoSettings, known),
      Optional(HasSubstr("rebuild the index with \"id-layout\" = \"a\".")));
  EXPECT_EQ(qlever::indexFormatVersionForConfiguration(twoSettings),
            qlever::indexFormatVersionWithCriticalSettings);

  // A known setting with a value that is not supported is refused. This
  // includes an index without the setting when the legacy value is no longer
  // supported.
  auto unsupportedValue = [](std::string_view value) {
    return Optional(
        AllOf(HasSubstr(absl::StrCat("\"iri-order\" = \"", value, "\"")),
              HasSubstr("which this version of QLever does not support")));
  };
  EXPECT_THAT(qlever::checkCriticalSettings(
                  withSettings({{"iri-order", entry("newer", "old")}}), known),
              unsupportedValue("newer"));
  EXPECT_THAT(qlever::checkCriticalSettings(
                  withSettings(
                      {{"iri-order", {{"value", 5}, {"legacy-value", "old"}}}}),
                  known),
              Optional(AllOf(
                  HasSubstr("\"iri-order\" = 5"),
                  HasSubstr("which this version of QLever does not support"))));
  EXPECT_EQ(qlever::checkCriticalSettings(newConfiguration, knownWithoutLegacy),
            std::nullopt);
  for (const auto& configuration :
       {legacyConfiguration, minimalValidConfiguration()}) {
    EXPECT_THAT(
        qlever::checkCriticalSettings(configuration, knownWithoutLegacy),
        AllOf(unsupportedValue("old"),
              Optional(HasSubstr("The supported values are \"new\"."))));
  }

  // A known setting with a legacy value other than the one that this version
  // knows is refused, also when the value itself is supported.
  for (std::string_view value : {"old", "new"}) {
    EXPECT_THAT(qlever::checkCriticalSettings(
                    withSettings({{"iri-order", entry(value, "new")}}), known),
                Optional(AllOf(HasSubstr("has the legacy value \"new\""),
                               HasSubstr("with the legacy value \"old\""))));
  }
  EXPECT_THAT(qlever::checkCriticalSettings(
                  withSettings(
                      {{"iri-order", {{"value", "new"}, {"legacy-value", 5}}}}),
                  known),
              Optional(HasSubstr("has the legacy value 5")));

  // Malformed critical settings are refused and get the version that older
  // versions of QLever refuse: settings that are not an object, and an entry
  // without a value or a legacy value.
  for (const nlohmann::json& settings :
       {nlohmann::json("new"), nlohmann::json{{"iri-order", "new"}},
        nlohmann::json{{"iri-order", {{"value", "new"}}}},
        nlohmann::json{{"iri-order", {{"legacy-value", "old"}}}}}) {
    EXPECT_THAT(qlever::checkCriticalSettings(withSettings(settings), known),
                Optional(HasSubstr("is malformed")));
    EXPECT_EQ(
        qlever::indexFormatVersionForConfiguration(withSettings(settings)),
        qlever::indexFormatVersionWithCriticalSettings);
  }

  // An unknown setting that differs from its legacy value is refused when an
  // index is loaded, with each format version that can be loaded.
  for (const auto& version : {qlever::indexFormatVersion,
                              qlever::indexFormatVersionWithCriticalSettings}) {
    auto configuration = newConfiguration;
    configuration["index-format-version"] = version;
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    EXPECT_THAT(indexImpl.checkIndexFormatVersion(configuration),
                unknownSetting);
    AD_EXPECT_THROW_WITH_MESSAGE(
        indexImpl.applyConfiguration(configuration),
        HasSubstr("which this version of QLever does not know"));
  }

  // The written configuration of an index keeps its critical settings and has
  // the version that matches them.
  for (const auto& [configuration, version] :
       {std::pair{legacyConfiguration, qlever::indexFormatVersion},
        std::pair{newConfiguration,
                  qlever::indexFormatVersionWithCriticalSettings}}) {
    std::string basename = "criticalSettings.written";
    absl::Cleanup cleanup{
        [&basename] { ad_utility::deleteFile(basename + CONFIGURATION_FILE); }};
    IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
    indexImpl.setOnDiskBase(basename);
    indexImpl.configurationJson_ = configuration;
    // The `IndexImpl` also writes the critical settings of its own state, here
    // the legacy order (see `IndexImpl::setVocabularyOrder`), which does not
    // change the index format version.
    indexImpl.legacyVocabularyOrder_ = true;
    auto expected = configuration;
    IndexImpl::setVocabularyOrder(expected,
                                  ad_utility::VocabularyOrder::Legacy);
    indexImpl.writeConfiguration();
    nlohmann::json written;
    ad_utility::makeIfstream(basename + CONFIGURATION_FILE) >> written;
    EXPECT_EQ(written["critical-settings"], expected["critical-settings"]);
    EXPECT_EQ(written["index-format-version"].get<qlever::IndexFormatVersion>(),
              version);
  }
}

// Test the encoding of the geo points of a built index and of a loaded index in
// the previous format, and the warnings for the deprecated `LatMajor`.
TEST(IndexImpl, geoPointEncodingOfBuiltAndLoadedIndex) {
  using ad_utility::GeoPointEncoding;
  absl::Cleanup restoreEncoding{
      [encoding = GeoPoint::encoding()] { GeoPoint::setEncoding(encoding); }};

  // An input with a point and two without (with an object that is sorted
  // before resp. after all points), a helper to read the configuration of an
  // index, and the start of the warning for `LatMajor`. Together, the two
  // inputs without a point give a block whose objects span the range of all
  // points.
  const std::string withPoint =
      "<a> <b> \"POINT(7.8 48.0)\"^^"
      "<http://www.opengis.net/ont/geosparql#wktLiteral> .";
  const std::string withoutPoint = "<a> <b> <c> .";
  const std::string withoutPointBlankNode = "<a> <b> _:c .";
  auto readConfiguration = [](const std::string& basename) {
    nlohmann::json configuration;
    ad_utility::makeIfstream(basename + CONFIGURATION_FILE) >> configuration;
    return configuration;
  };
  auto noWarning = ::testing::Not(
      ::testing::HasSubstr("which is deprecated and will not be supported"));
  auto warning = ifLogLevelIsCompiledIn<LogLevel::Enum::WARN>(
      ::testing::HasSubstr("which is deprecated and will not be supported"));

  // Load the index with the given `basename` (without its permutations if
  // `loadPermutations` is false, with its persisted updates if
  // `persistUpdates` is true) and return the log output.
  auto load = [](const std::string& basename, bool loadPermutations = true,
                 bool persistUpdates = false) {
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    Index index{ad_utility::makeUnlimitedAllocator<Id>()};
    index.doNotLoadPermutations() = !loadPermutations;
    index.createFromOnDiskIndex(basename, persistUpdates);
    return logStream.str();
  };

  // Build an index with a point in either encoding. The configuration records
  // the encoding, the `Id` of the point uses it, and loading the index gives a
  // warning only for `LatMajor`.
  for (auto encoding : {GeoPointEncoding::LatMajor, GeoPointEncoding::ZOrder}) {
    std::string basename = absl::StrCat("geoPointEncoding.", encoding);
    TestIndexConfig config{withPoint};
    config.geoPointEncoding = encoding;
    auto index = makeTestIndex(basename, std::move(config));
    EXPECT_EQ(readConfiguration(basename)["geo-point-encoding"],
              std::string{encoding.toString()});
    Id point = index.getImpl()
                   .getPermutation(Permutation::OSP)
                   .metaData()
                   .blockData()
                   .front()
                   .firstTriple_.col0Id_;
    ASSERT_EQ(point.getDatatype(), Datatype::GeoPoint);
    EXPECT_EQ(point.getPayloadBits(),
              GeoPoint::combineCoordinates(
                  GeoPoint::quantizeCoordinate(48.0, 90),
                  GeoPoint::quantizeCoordinate(7.8, 180), encoding));
    if (encoding == GeoPointEncoding::LatMajor) {
      EXPECT_THAT(load(basename), warning);
    } else {
      EXPECT_THAT(load(basename), noWarning);
    }
  }

  // Building an index with `LatMajor` gives the warning as well (built
  // without `makeTestIndex`, which discards the log output).
  {
    std::string basename = "geoPointEncoding.buildWarning";
    ad_utility::makeOfstream(basename + ".ttl") << withPoint;
    Index index = makeIndexWithTestSettings();
    index.setOnDiskBase(basename);
    index.getImpl().setGeoPointEncodingForIndexBuilding(
        GeoPointEncoding::LatMajor);
    auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
    index.createFromFiles(
        {qlever::InputFileSpecification{
            basename + ".ttl", qlever::Filetype::Turtle, std::nullopt}},
        1);
    EXPECT_THAT(logStream.str(), warning);
  }

  // Load an index in the previous format (which has no entry for the
  // encoding). It uses `LatMajor`, and there is a warning iff it has points,
  // also when all objects are in a single block that spans the range of all
  // points, with or without a point inside.
  for (const auto& [name, turtle, hasPoint] :
       {std::tuple{"point", withPoint, true},
        std::tuple{"iri", withoutPoint, false},
        std::tuple{"blankNode", withoutPointBlankNode, false},
        std::tuple{"spanning", withoutPoint + withoutPointBlankNode, false},
        std::tuple{"spanningWithPoint",
                   withoutPoint + withPoint + withoutPointBlankNode, true}}) {
    std::string basename = absl::StrCat("geoPointEncoding.previous.", name);
    TestIndexConfig config{turtle};
    config.geoPointEncoding = GeoPointEncoding::LatMajor;
    config.vocabularyOrder = ad_utility::VocabularyOrder::Legacy;
    config.rowsPerBlock = 3;
    makeTestIndex(basename, std::move(config));
    auto configuration = readConfiguration(basename);
    configuration.erase("geo-point-encoding");
    configuration["index-format-version"] =
        qlever::indexFormatVersionWithLatMajorGeoPoints;
    ad_utility::makeOfstream(basename + CONFIGURATION_FILE) << configuration;
    GeoPoint::setEncoding(GeoPointEncoding::ZOrder);
    std::string log = load(basename);
    EXPECT_EQ(GeoPoint::encoding(), GeoPointEncoding::LatMajor);
    if (hasPoint) {
      EXPECT_THAT(log, warning);
    } else {
      EXPECT_THAT(log, noWarning);
    }
  }

  // An index in the previous format without points gives the warning when a
  // point was inserted by an update that was persisted.
  {
    std::string basename = "geoPointEncoding.previous.iri";
    {
      Index index{ad_utility::makeUnlimitedAllocator<Id>()};
      index.createFromOnDiskIndex(basename, true);
      index.deltaTriplesManager().modify<void>([](DeltaTriples& deltaTriples) {
        Id a = Id::makeFromVocabIndex(VocabIndex::make(0));
        Id point = Id::makeFromGeoPoint(GeoPoint{48.0, 7.8});
        deltaTriples.insertTriples(
            std::make_shared<ad_utility::CancellationHandle<>>(),
            {IdTriple{{a, a, point, a}}});
      });
    }
    EXPECT_THAT(load(basename, true, true), warning);
    ad_utility::deleteFile(basename + UPDATE_TRIPLES_SUFFIX);
  }

  // Without its permutations, it is unknown whether an index has points, so
  // loading it gives the warning even if it has none.
  EXPECT_THAT(load("geoPointEncoding.previous.iri", false), warning);
}

// _____________________________________________________________________________
TEST(IndexImpl, applyConfigurationDeprecatedIgnoreCaseKey) {
  // The key `ignore-case` was used by very old index builds and is no longer
  // supported.
  auto configuration = minimalValidConfiguration();
  configuration["ignore-case"] = false;
  IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
  AD_EXPECT_THROW_WITH_MESSAGE(
      indexImpl.applyConfiguration(configuration),
      ::testing::HasSubstr("Deprecated key \"ignore-case\" in index build"));
  EXPECT_THAT(
      logStream.str(),
      ifLogLevelIsCompiledIn<LogLevel::Enum::ERROR>(
          ::testing::HasSubstr(std::string{ERROR_IGNORE_CASE_UNSUPPORTED})));
}

// _____________________________________________________________________________
TEST(IndexImpl, applyConfigurationMissingLocaleKey) {
  // The key `locale` is required; index builds that don't have it are no longer
  // supported.
  auto configuration = minimalValidConfiguration();
  configuration.erase("locale");
  IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
  AD_EXPECT_THROW_WITH_MESSAGE(
      indexImpl.applyConfiguration(configuration),
      ::testing::HasSubstr(
          "Missing required key \"locale\" in index build's metadata"));
  EXPECT_THAT(
      logStream.str(),
      ifLogLevelIsCompiledIn<LogLevel::Enum::ERROR>(::testing::HasSubstr(
          "Key \"locale\" is missing in the metadata. This is probably "
          "an old index build that is no longer supported")));
}

// Test that the normalization of the words of the `ql:has-word` triples is
// recorded in the configuration of a built index and applied when an index is
// loaded, with `Lowercase` for an index that was built before the key existed.
TEST(IndexImpl, hasWordNormalizationOfBuiltAndLoadedIndex) {
  using ad_utility::HasWordNormalization;
  const std::string key{ad_utility::HAS_WORD_NORMALIZATION_KEY};

  // An index built with either normalization records it in its configuration.
  for (auto normalization : {HasWordNormalization::Lowercase,
                             HasWordNormalization::LowercaseNoAccents}) {
    TestIndexConfig config{"<a> <b> \"Café\" ."};
    config.addHasWordTriples = true;
    config.hasWordNormalization = normalization;
    auto index =
        makeTestIndex(absl::StrCat("hasWordNormalization.", normalization),
                      std::move(config));
    EXPECT_EQ(index.getImpl().configurationJson()[key],
              std::string{normalization.toString()});
  }

  // Loading a configuration applies the recorded normalization, and a
  // configuration without the key (an older index) gives `Lowercase`.
  auto configuration = minimalValidConfiguration();
  configuration[key] = "lowercase-no-accents";
  IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
  indexImpl.applyConfiguration(configuration);
  EXPECT_EQ(indexImpl.hasWordNormalization_,
            HasWordNormalization::LowercaseNoAccents);
  configuration.erase(key);
  indexImpl.applyConfiguration(configuration);
  EXPECT_EQ(indexImpl.hasWordNormalization_, HasWordNormalization::Lowercase);
}

// Test that the predicates to which the `ql:has-word` triples are restricted
// are recorded in the configuration of a built index and applied when loading.
TEST(IndexImpl, hasWordRestrictPredicatesOfBuiltAndLoadedIndex) {
  const std::string key{ad_utility::HAS_WORD_RESTRICT_PREDICATES_KEY};
  using Predicates = std::vector<std::string>;

  // An index built with unsorted predicates and a duplicate records them sorted
  // and without the duplicate.
  TestIndexConfig config{"<a> <b> \"Café\" ."};
  config.addHasWordTriples = true;
  config.hasWordRestrictPredicates = {"<q>", "<b>", "<q>"};
  auto index = makeTestIndex("hasWordRestrictPredicates", std::move(config));
  EXPECT_EQ(index.getImpl().configurationJson()[key],
            (Predicates{"<b>", "<q>"}));

  // Loading a configuration applies the recorded predicates, and a
  // configuration without the key (an older index) gives no restriction.
  auto configuration = minimalValidConfiguration();
  configuration[key] = Predicates{"<b>", "<q>"};
  IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
  indexImpl.applyConfiguration(configuration);
  EXPECT_EQ(indexImpl.hasWordRestrictPredicates_, (Predicates{"<b>", "<q>"}));
  configuration.erase(key);
  indexImpl.applyConfiguration(configuration);
  EXPECT_TRUE(indexImpl.hasWordRestrictPredicates_.empty());

  // Recorded predicates that are not sorted are rejected.
  configuration[key] = Predicates{"<q>", "<b>"};
  EXPECT_ANY_THROW(indexImpl.applyConfiguration(configuration));
}

// Test that whether an index has `ql:has-word` triples is recorded in the
// configuration of a built index and applied when loading, with `false` for an
// index that was built before the key existed.
TEST(IndexImpl, addHasWordTriplesOfBuiltAndLoadedIndex) {
  const std::string key{ad_utility::ADD_HAS_WORD_TRIPLES_KEY};

  // An index built with or without `ql:has-word` triples records this.
  for (bool addHasWordTriples : {false, true}) {
    TestIndexConfig config{"<a> <b> \"Café\" ."};
    config.addHasWordTriples = addHasWordTriples;
    auto index =
        makeTestIndex(absl::StrCat("addHasWordTriples.", addHasWordTriples),
                      std::move(config));
    EXPECT_EQ(index.getImpl().configurationJson()[key], addHasWordTriples);
  }

  // Loading a configuration applies the recorded value, and a configuration
  // without the key (an older index) gives `false`.
  auto configuration = minimalValidConfiguration();
  configuration[key] = true;
  IndexImpl indexImpl{ad_utility::makeUnlimitedAllocator<Id>()};
  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
  indexImpl.applyConfiguration(configuration);
  EXPECT_TRUE(indexImpl.addHasWordTriples());
  configuration.erase(key);
  indexImpl.applyConfiguration(configuration);
  EXPECT_FALSE(indexImpl.addHasWordTriples());
}

// _____________________________________________________________________________
TEST(IndexImpl, dateOfIndexBuild) {
  auto index = makeTestIndex("dateOfIndexBuild", "<a> <b> <c> .");
  auto& indexImpl = index.getImpl();

  // A freshly built index records the build date under
  // `DATE_OF_INDEX_BUILD_KEY` in its configuration, and `dateOfIndexBuild()`
  // returns exactly that value.
  ASSERT_TRUE(indexImpl.configurationJson_.contains(DATE_OF_INDEX_BUILD_KEY));
  auto storedDate =
      indexImpl.configurationJson_[DATE_OF_INDEX_BUILD_KEY].get<std::string>();
  EXPECT_EQ(indexImpl.dateOfIndexBuild(), storedDate);

  // The `static` overload, which works without a loaded index, returns the
  // same value when it is given the configuration and the base name of that
  // index.
  EXPECT_EQ(IndexImpl::dateOfIndexBuild(indexImpl.configurationJson_,
                                        indexImpl.onDiskBase_),
            storedDate);

  // The stored value is a valid UTC timestamp in the expected format.
  absl::Time parsed;
  std::string error;
  EXPECT_TRUE(absl::ParseTime(DATE_OF_INDEX_BUILD_FORMAT, storedDate,
                              absl::UTCTimeZone(), &parsed, &error))
      << error;

  // The fallback to the modification time of the configuration file (for
  // indexes that were built before the build date was recorded) is tested in
  // `dateOfIndexBuildStatic` below.
}

// _____________________________________________________________________________
TEST(IndexImpl, dateOfIndexBuildStatic) {
  // The `static` overload of `dateOfIndexBuild` works on an index that is not
  // loaded, so we can exercise it with an arbitrary configuration and base
  // name.
  auto onDiskBase = gtestCurrentTestName();
  auto configFilename = absl::StrCat(onDiskBase, CONFIGURATION_FILE);

  // If the configuration contains the build date, it is returned verbatim, and
  // the configuration file doesn't even have to exist.
  nlohmann::json configuration;
  configuration[std::string{DATE_OF_INDEX_BUILD_KEY}] = "2026-07-12T14:03:52Z";
  EXPECT_EQ(IndexImpl::dateOfIndexBuild(configuration, onDiskBase),
            "2026-07-12T14:03:52Z");

  // If the configuration doesn't contain the build date, the modification time
  // of the configuration file is used instead. Since the format only has
  // second precision, we don't compare the timestamp exactly, but check that
  // it lies within the last second + tolerance.
  configuration.erase(std::string{DATE_OF_INDEX_BUILD_KEY});
  {
    auto configFile = ad_utility::makeOfstream(configFilename);
    configFile << configuration;
  }
  absl::Cleanup cleanup = [&configFilename]() {
    ad_utility::deleteFile(configFilename);
  };
  absl::Time fallbackTime;
  std::string parseError;
  ASSERT_TRUE(
      absl::ParseTime(DATE_OF_INDEX_BUILD_FORMAT,
                      IndexImpl::dateOfIndexBuild(configuration, onDiskBase),
                      absl::UTCTimeZone(), &fallbackTime, &parseError))
      << parseError;
  EXPECT_THAT(absl::Now() - fallbackTime,
              ::testing::AllOf(::testing::Ge(absl::ZeroDuration()),
                               ::testing::Lt(absl::Seconds(2))));

  // If the configuration doesn't contain the build date and there also is no
  // configuration file to fall back to, the contract check on `stat` fails.
  AD_EXPECT_THROW_WITH_MESSAGE(
      IndexImpl::dateOfIndexBuild(configuration,
                                  absl::StrCat(onDiskBase, ".does-not-exist")),
      ::testing::HasSubstr("stat(configFilename.c_str(), &fileStat) == 0"));
}

// _____________________________________________________________________________
TEST(IndexImpl, graphNameManagerIntegration) {
  TestIndexConfig c{absl::StrCat("<a> <b> <c> <", QLEVER_NEW_GRAPH_PREFIX,
                                 "1> . <a> <b> <c> <", QLEVER_NEW_GRAPH_PREFIX,
                                 "2> . <a> <b> <c> <http://example.org/1> .")};
  c.indexType = qlever::Filetype::NQuad;
  c.encodedPrefixesWithoutAngleBrackets = {"http://example.org/"};
  auto qec = getQec(c);
  const auto graphManager = qec->getIndex().graphNameManager();
  EXPECT_EQ(graphManager.nextUnallocatedGraph_.load(), 3);
  EXPECT_THAT(graphManager.prefixWithoutBraces_,
              testing::StrEq(QLEVER_NEW_GRAPH_PREFIX));
}

// _____________________________________________________________________________
// Build an index for IRIs that match a general `encodedIri::Pattern` and check
// that the pattern is correctly stored in the index and restored from it, and
// that the matching IRIs are not stored in the vocabulary.
TEST(IndexImpl, encodedIriPatterns) {
  std::string encodedIri = "<http://example.org/range_545554944_3_4P>";
  std::string plainIri = "<http://example.org/range_1_2_3P>";
  TestIndexConfig c{
      absl::StrCat("<a> <b> ", encodedIri, " . <a> <b> ", plainIri, " .")};
  c.encodedIriPatterns = {encodedIri::Pattern{
      "http://example.org/range_",
      {encodedIri::Part{32, {{29, 32, 1}}, "_"}, encodedIri::Part{8, {}, "_"},
       encodedIri::Part{8, {}, "P"}}}};
  const auto& index = getQec(c)->getIndex();
  const auto& manager = index.encodedIriManager();

  // The IRI that matches the pattern is encoded in an `Id` and therefore not
  // part of the vocabulary.
  auto id = manager.encode(encodedIri);
  ASSERT_TRUE(id.has_value());
  EXPECT_EQ(manager.toString(id.value()), encodedIri);
  auto [lower, upper] = index.getVocab().getPositionOfWord(encodedIri);
  EXPECT_EQ(lower, upper);

  // The first number of the other IRI doesn't have the required bits, so the
  // IRI is stored in the vocabulary as usual.
  EXPECT_FALSE(manager.encode(plainIri).has_value());
  auto [lower2, upper2] = index.getVocab().getPositionOfWord(plainIri);
  EXPECT_NE(lower2, upper2);
}

// _____________________________________________________________________________
// Checks that `IndexImpl::allIndexFiles` lists exactly the on-disk files that
// belong to an index: no phantom entries, all components (including the
// optional ones) present, and no file that shares the base name but is not an
// index file (build logs, materialized-view files, input files).
TEST(IndexImpl, allIndexFilesAreListed) {
  auto [directory, cleanup] = makeTemporaryDirectory("allIndexFilesAreListed");
  std::string base = directory + "/index";
  makeTestIndex(base, "<a> <b> <c> . <a> <b> <d> . <d> <e> <f> .");

  auto touch = [](const std::string& f) {
    std::ofstream out{f};
    out << "x";
  };
  // Optional index files that a plain build does not create; once present, they
  // must be listed.
  std::string settings = absl::StrCat(base, SETTINGS_FILE_SUFFIX);
  std::string updates = absl::StrCat(base, UPDATE_TRIPLES_SUFFIX);
  std::string graphs = absl::StrCat(base, ALLOCATED_GRAPHS_SUFFIX);
  for (const auto& f : {settings, updates, graphs}) {
    touch(f);
  }
  // Files that share the base name but are NOT index files; they must not be
  // listed.
  std::string indexLog = absl::StrCat(base, INDEX_LOG_SUFFIX);
  std::string rebuildLog = absl::StrCat(base, REBUILD_INDEX_LOG_SUFFIX);
  std::string viewFile = MaterializedView::getFilenameBase(base, "myView");
  for (const auto& f : {indexLog, rebuildLog, viewFile}) {
    touch(f);
  }

  auto listedPaths = IndexImpl::allIndexFiles(base);
  std::vector<std::string> listed;
  listed.reserve(listedPaths.size());
  for (const auto& path : listedPaths) {
    listed.push_back(path.string());
  }
  ad_utility::HashSet<std::string> listedSet(listed.begin(), listed.end());

  // No phantom entries.
  for (const auto& f : listed) {
    EXPECT_TRUE(ql::filesystem::exists(f)) << f;
  }

  // All core components and the optional files we created are listed.
  EXPECT_THAT(
      listedSet,
      ::testing::IsSupersetOf(
          {absl::StrCat(base, CONFIGURATION_FILE),
           absl::StrCat(base, PATTERNS_FILE_SUFFIX),
           absl::StrCat(base, ".index.pso"),
           absl::StrCat(base, ".index.pso.meta"),
           absl::StrCat(base, QLEVER_INTERNAL_INDEX_INFIX, ".index.pso"),
           settings, updates, graphs}));
  // At least one vocabulary file is listed (the exact set depends on the
  // vocabulary type).
  EXPECT_TRUE(ql::ranges::any_of(listed, [](const std::string& f) {
    return ql::starts_with(ql::pathFilename(f).string(),
                           absl::StrCat("index", VOCAB_SUFFIX));
  }));

  // The non-index files are not listed.
  for (const auto& f : {indexLog, rebuildLog, viewFile}) {
    EXPECT_FALSE(listedSet.contains(f)) << f;
  }

  // Exhaustiveness: every regular file in the directory that shares the base
  // name is either listed as an index file or one of the files that are
  // deliberately left out: the build/rebuild logs, the materialized-view files
  // (`.view.` infix), and the input file left over from the build
  // (`<base>.ttl`).
  std::string baseName = ql::pathFilename(base).string();
  for (const auto& entry : ql::directoryRange(directory)) {
    if (!ql::isRegularFile(entry)) {
      continue;
    }
    std::string name = entry.path().filename().string();
    if (!ql::starts_with(name, baseName) ||
        listedSet.contains(entry.path().string())) {
      continue;
    }
    std::string_view rest{name};
    rest.remove_prefix(baseName.size());
    bool isAllowedNonIndexFile =
        rest == INDEX_LOG_SUFFIX || rest == REBUILD_INDEX_LOG_SUFFIX ||
        ql::starts_with(rest, ".view.") || ql::starts_with(rest, ".ttl");
    EXPECT_TRUE(isAllowedNonIndexFile)
        << "File is neither an index file nor an allowed exclusion: "
        << entry.path().string();
  }
}
