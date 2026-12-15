// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for indexes that only have a subset of the permutations (see
// `CommonConfig::onlyPsoAndPos_` and `CommonConfig::permutations_`).

#include <absl/strings/str_join.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <range/v3/range/conversion.hpp>

#include "../util/GTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "./QleverTestHelpers.h"
#include "index/IndexImpl.h"
#include "libqlever/Qlever.h"

using namespace qlever;
using ::testing::ElementsAre;
using ::testing::ElementsAreArray;
using ::testing::HasSubstr;
using ::testing::Not;

namespace {

// A small knowledge graph that contains repeated terms within a triple, so
// that the queries below also cover the handling of repeated variables. The
// objects of the predicates `<v>`, `<w>`, and `<t>` are terms that are equal
// (or almost equal) to each other according to the `=` of SPARQL, but are
// different terms in the index, so that the queries below also check that
// constants are matched exactly.
constexpr std::string_view knowledgeGraph =
    "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> . "
    "<a> <p> <b> . <a> <p> <c> . <a> <q> \"x\" . <b> <p> <a> . <c> <q> <c> . "
    "<a> <a> <a> . <b> <b> <d> . <d> <p> <d> . <c> <a> 42 . "
    "<v1> <v> 42.0 . <v2> <v> \"42\"^^xsd:double . <v3> <v> \"042\"^^xsd:int . "
    "<v4> <v> 1 . <v5> <v> 1.0 . <v6> <v> true . <v7> <v> \"1\"^^xsd:boolean . "
    "<v8> <v> \"NaN\"^^xsd:double . "
    "<w1> <w> \"x\"@en . <w2> <w> \"x\"^^<dt> . <w3> <w> \"X\" . "
    "<w4> <w> \"x\"^^xsd:string . <w5> <w> \"\u00e4\" . <w6> <w> \"a\u0308\" . "
    "<t1> <t> \"2020-01-01\"^^xsd:date . "
    "<t2> <t> \"2020-01-01T00:00:00\"^^xsd:dateTime . "
    "<t3> <t> \"2020-01-01T00:00:00Z\"^^xsd:dateTime .";

// Constants for the object of a triple pattern `?s ?p <constant>`, for which
// neither PSO nor POS is suitable, see the `knowledgeGraph` above.
const std::vector<std::string_view> objectConstants{
    "42",
    "42.0",
    "\"42\"^^xsd:double",
    "4.2E1",
    "\"042\"^^xsd:int",
    "1",
    "1.0",
    "true",
    "\"1\"^^xsd:boolean",
    "\"NaN\"^^xsd:double",
    "\"x\"",
    "\"x\"@en",
    "\"x\"^^<dt>",
    "\"X\"",
    "\"x\"^^xsd:string",
    "\"\u00e4\"",
    "\"a\u0308\"",
    "\"2020-01-01\"^^xsd:date",
    "\"2020-01-01T00:00:00\"^^xsd:dateTime",
    "\"2020-01-01T00:00:00Z\"^^xsd:dateTime"};

// Queries that cover all combinations of fixed positions and repeated
// variables. All variables are ordered, so that the results are
// deterministic.
const std::vector<std::string> defaultQueries = [] {
  std::vector<std::string> result{
      "SELECT * { ?s ?p ?o } ORDER BY ?s ?p ?o",
      "SELECT * { <a> ?p ?o } ORDER BY ?p ?o",
      "SELECT * { ?s <p> ?o } ORDER BY ?s ?o",
      "SELECT * { ?s ?p <c> } ORDER BY ?s ?p",
      "SELECT * { <a> <p> ?o } ORDER BY ?o",
      "SELECT * { <a> ?p <b> } ORDER BY ?p",
      "SELECT * { ?s <q> <c> } ORDER BY ?s",
      "SELECT * { <a> <p> <b> }",
      "SELECT * { ?x ?p ?x } ORDER BY ?x ?p",
      "SELECT * { ?x ?x ?o } ORDER BY ?x ?o",
      "SELECT * { ?s ?x ?x } ORDER BY ?s ?x",
      "SELECT * { ?x ?x ?x } ORDER BY ?x",
      "SELECT * { <a> ?x ?x } ORDER BY ?x",
      "SELECT * { ?x <p> ?x } ORDER BY ?x",
      "SELECT * { ?x ?x <d> } ORDER BY ?x",
      "SELECT * { ?s ?p ?o . ?o ?p2 ?o2 } ORDER BY ?s ?p ?o ?p2 ?o2",
      "SELECT ?s (COUNT(?o) AS ?c) { ?s ?p ?o } GROUP BY ?s ORDER BY ?s",
      "SELECT ?p (COUNT(?s) AS ?c) { ?s ?p ?o } GROUP BY ?p ORDER BY ?p",
      "SELECT ?o (COUNT(?s) AS ?c) { ?s ?p ?o } GROUP BY ?o ORDER BY ?o",
      "SELECT (COUNT(DISTINCT ?s) AS ?c) { ?s ?p ?o }",
      "SELECT (COUNT(DISTINCT ?p) AS ?c) { ?s ?p ?o }",
      "SELECT (COUNT(DISTINCT ?o) AS ?c) { ?s ?p ?o }",
      "SELECT * { ?s <p>* <a> } ORDER BY ?s",
      "SELECT DISTINCT ?g { GRAPH ?g { ?s ?p ?o } } ORDER BY ?g",
      // This query uses the internal triples for the language tags.
      "SELECT * { ?s <w> ?o FILTER (LANG(?o) = \"en\") } ORDER BY ?s ?o",
      // Named graphs, see the updates in the tests below.
      "SELECT * { GRAPH ?g { <a> ?p ?o } } ORDER BY ?g ?p ?o",
      "SELECT * { GRAPH ?x { <a> ?x ?o } } ORDER BY ?x ?o",
      // Constants that are not in the vocabulary of the index: `<new>` and
      // `"newLiteral"` are only added by the updates in the tests below (so
      // they are then in the local vocab), the other two never.
      "SELECT * { ?s ?p <new> } ORDER BY ?s ?p",
      "SELECT * { ?s ?p \"newLiteral\" } ORDER BY ?s ?p",
      "SELECT * { ?s ?p <unknown> } ORDER BY ?s ?p",
      "SELECT * { ?s ?p \"unknown\" } ORDER BY ?s ?p",
  };
  for (auto constant : objectConstants) {
    result.push_back(
        absl::StrCat("PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> SELECT * "
                     "{ ?s ?p ",
                     constant, " } ORDER BY ?s ?p"));
  }
  return result;
}();

// Return the results of all the `queries` on the `engine` in TSV format.
std::vector<std::string> runQueries(
    Qlever& engine, const std::vector<std::string>& queries = defaultQueries) {
  std::vector<std::string> results;
  for (const auto& query : queries) {
    results.push_back(engine.query(query, ad_utility::MediaType::tsv));
  }
  return results;
}

// Expect that all the `queries` have the `expected` results on the `engine`.
void expectResults(Qlever& engine, const std::vector<std::string>& expected,
                   const std::vector<std::string>& queries = defaultQueries,
                   ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  auto actual = runQueries(engine, queries);
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < actual.size(); ++i) {
    EXPECT_EQ(actual.at(i), expected.at(i)) << queries.at(i);
  }
}

// Build an index from the `knowledgeGraph`, either with all six permutations
// or only with the PSO and POS permutations, and return the configuration of
// an engine for it. The `suffix` makes the base name of the index unique
// within a test.
EngineConfig buildIndex(bool onlyPsoAndPos, std::string_view suffix) {
  std::string basename = absl::StrCat(gtestCurrentTestName(), suffix);
  ql::ranges::for_each(IndexImpl::allIndexFiles(basename),
                       [](const auto& f) { ad_utility::deleteFile(f); });
  std::string sourceFilename = absl::StrCat(basename, ".ttl");
  ad_utility::makeOfstream(sourceFilename) << knowledgeGraph;
  absl::Cleanup cleanup = [&sourceFilename] {
    ad_utility::deleteFile(sourceFilename);
  };
  IndexBuilderConfig config;
  config.inputFiles_.push_back(
      {sourceFilename, qlever::Filetype::Turtle, std::nullopt});
  config.baseName_ = std::move(basename);
  config.onlyPsoAndPos_ = onlyPsoAndPos;
  // The patterns can only be built with all six permutations.
  config.noPatterns_ = onlyPsoAndPos;
  Qlever::buildIndex(config);
  EngineConfig engineConfig{config};
  engineConfig.persistUpdates_ = false;
  return engineConfig;
}

// Build an index from the `input` (by default the `knowledgeGraph`) with the
// given `permutations` (by name, see `CommonConfig::permutations_`) and return
// an engine for it. The `suffix` makes the base name of the index unique within
// a test.
EngineConfig buildIndexWithPermutations(
    std::vector<std::string> permutations, std::string_view suffix,
    std::string_view input = knowledgeGraph,
    qlever::Filetype filetype = qlever::Filetype::Turtle) {
  std::string basename = absl::StrCat(gtestCurrentTestName(), suffix);
  ql::ranges::for_each(IndexImpl::allIndexFiles(basename),
                       [](const auto& f) { ad_utility::deleteFile(f); });
  std::string sourceFilename = absl::StrCat(basename, ".ttl");
  ad_utility::makeOfstream(sourceFilename) << input;
  absl::Cleanup cleanup = [&sourceFilename] {
    ad_utility::deleteFile(sourceFilename);
  };
  IndexBuilderConfig config;
  config.inputFiles_.push_back({sourceFilename, filetype, std::nullopt});
  config.baseName_ = std::move(basename);
  config.permutations_ = std::move(permutations);
  // Small blocks, such that the scans span several blocks.
  config.indexRowsPerBlock_ = 8;
  // The patterns can only be built with all six permutations.
  config.noPatterns_ = !config.permutations_.empty();
  Qlever::buildIndex(config);
  EngineConfig engineConfig{config};
  engineConfig.persistUpdates_ = false;
  return engineConfig;
}

}  // namespace

// Test that all queries (also after updates) have the same results with only
// the PSO and POS permutations as with all six permutations.
TEST(PermutationSubset, sameResultsAsWithAllPermutations) {
  // The same knowledge graph with all six permutations (`reference`) and with
  // only PSO and POS (`engine`).
  Qlever reference{buildIndex(false, "all")};
  Qlever engine{buildIndex(true, "psoPos")};

  // The loaded permutations are as expected.
  {
    const auto& index = engine.indexAndViewsSnapshot()->index_;
    EXPECT_THAT(::ranges::to_vector(index.loadedPermutations()),
                ElementsAre(Permutation::PSO, Permutation::POS));
    EXPECT_TRUE(index.hasPermutation(Permutation::PSO));
    EXPECT_FALSE(index.hasPermutation(Permutation::SPO));
    EXPECT_EQ(
        reference.indexAndViewsSnapshot()->index_.loadedPermutations().size(),
        6);
  }

  // Without updates.
  expectResults(engine, runQueries(reference));

  // Apply the same updates to both indexes and compare the results again.
  for (auto* e : {&reference, &engine}) {
    ad_utility::testing::applyUpdateToEngine(
        *e,
        "INSERT DATA { <e> <p> <a> . <e> <e> <e> . <a> <p> <new> . "
        "<e> <q> \"newLiteral\" . "
        "GRAPH <g> { <a> <p> <c> . <a> <g> <b> } }");
    ad_utility::testing::applyUpdateToEngine(
        *e, "DELETE DATA { <a> <p> <b> . <c> <q> <c> }");
  }
  expectResults(engine, runQueries(reference));

  // The same for updates with a WHERE clause for which neither PSO nor POS is
  // suitable, where the constants have to be matched exactly.
  for (auto* e : {&reference, &engine}) {
    ad_utility::testing::applyUpdateToEngine(
        *e, "DELETE { ?s ?p 42 } INSERT { ?s <was42> ?p } WHERE { ?s ?p 42 }");
    ad_utility::testing::applyUpdateToEngine(
        *e, "INSERT { ?s <wasTrue> ?p } WHERE { ?s ?p true }");
  }
  expectResults(engine, runQueries(reference));

  // Vacuuming removes the redundant updates (here, the insertion of `<b> <p>
  // <a>`, which is already contained in the index), which is checked for the
  // loaded permutations only.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::vacuumMinimumBlockSize_>(
          size_t{0});
  for (auto* e : {&reference, &engine}) {
    ad_utility::testing::applyUpdateToEngine(*e, "INSERT DATA { <b> <p> <a> }");
    auto stats = e->vacuumDeltaTriples(handle);
    EXPECT_EQ(stats["external"]["insertionsRemoved"], 1) << stats.dump();
  }
  expectResults(engine, runQueries(reference));
}

// Test that with only PSO and POS, the `GROUP BY` shortcut for a full scan is
// only applied if a permutation starts with the grouped variable, and that
// `DESCRIBE` and the empty paths that would have to match their start against
// the subjects and objects of the knowledge graph fail with a clear error
// message.
TEST(PermutationSubset, shortcutsAndEmptyPathWithOnlyPsoAndPos) {
  Qlever engine{buildIndex(true, "")};
  auto query = [&engine](const std::string& sparql) {
    return engine.query(sparql, ad_utility::MediaType::tsv);
  };
  EXPECT_THAT(
      engine.query("SELECT ?p (COUNT(?o) AS ?c) { ?s ?p ?o } GROUP BY ?p",
                   ad_utility::MediaType::qleverJson),
      HasSubstr("optimized out"));
  EXPECT_THAT(
      engine.query("SELECT ?s (COUNT(?o) AS ?c) { ?s ?p ?o } GROUP BY ?s",
                   ad_utility::MediaType::qleverJson),
      Not(HasSubstr("optimized out")));

  // The start of the empty path is a fixed value, or is known to be a subject
  // or an object of the knowledge graph, so it doesn't have to be matched.
  EXPECT_EQ(query("SELECT ?o { <c> <p>* ?o } ORDER BY ?o"), "?o\n<c>\n");
  EXPECT_EQ(query("SELECT ?s ?o { ?s <q> <c> . ?s <p>* ?o } ORDER BY ?s ?o"),
            "?s\t?o\n<c>\t<c>\n");

  for (std::string emptyPathQuery :
       {"SELECT * { ?s <p>* ?o }", "SELECT * { GRAPH ?g { ?s <p>* ?o } }",
        "SELECT * { VALUES ?s { <a> } ?s <p>* ?o }",
        "SELECT * { VALUES ?s { <a> } GRAPH ?g { ?s <p>* ?o } }"}) {
    AD_EXPECT_THROW_WITH_MESSAGE(query(emptyPathQuery),
                                 HasSubstr("(OPS or OSP)"));
  }
  AD_EXPECT_THROW_WITH_MESSAGE(query("DESCRIBE <a>"),
                               HasSubstr("DESCRIBE is not supported"));
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// Test that updates that happen during an index rebuild are not lost (they are
// carried over to the rebuilt index by `DeltaTriples::addFromSnapshotDiff`).
// This is checked for an index with only PSO and POS, where the updates were
// once lost, and for an index with all six permutations, where the internal
// triples of such updates once had their subject and predicate swapped.
TEST(PermutationSubset, updatesDuringIndexRebuild) {
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  // The updates before the rebuild are part of the rebuilt index, the updates
  // during the rebuild have to be carried over. The language-tagged literals
  // give rise to internal triples.
  std::vector<std::string> beforeRebuild{
      "INSERT DATA { <e> <p> <a> . <e> <w> \"before\"@en }",
      "DELETE DATA { <a> <p> <b> }"};
  std::vector<std::string> duringRebuild{
      "INSERT DATA { <f> <p> <a> . <f> <w> \"during\"@en . <f> <v> 42 }",
      "DELETE DATA { <c> <q> <c> . <w1> <w> \"x\"@en }"};
  auto applyUpdates = [](Qlever& engine,
                         const std::vector<std::string>& updates) {
    for (const auto& update : updates) {
      ad_utility::testing::applyUpdateToEngine(engine, update);
    }
  };

  // The `reference` is never rebuilt.
  Qlever reference{buildIndex(false, "reference")};
  applyUpdates(reference, beforeRebuild);
  applyUpdates(reference, duringRebuild);
  auto expected = runQueries(reference);

  for (bool onlyPsoAndPos : {true, false}) {
    std::string suffix = onlyPsoAndPos ? "psoPos" : "all";
    auto engineConfig = buildIndex(onlyPsoAndPos, suffix);
    // The new index is built in a directory of its own, and the old index is
    // moved to another directory of its own.
    std::string basename = engineConfig.baseName_;
    std::string stagingDir = absl::StrCat("staging-", basename);
    std::string previousDir = absl::StrCat("previous-", basename);
    absl::Cleanup cleanup = [&basename, &stagingDir, &previousDir] {
      ql::ranges::for_each(IndexImpl::allIndexFiles(basename),
                           [](const auto& f) { ad_utility::deleteFile(f); });
      ql::filesystem::remove_all(stagingDir);
      ql::filesystem::remove_all(previousDir);
    };
    IndexSwapConfig swapConfig{basename, absl::StrCat(stagingDir, "/index"),
                               absl::StrCat(previousDir, "/index"), basename};

    Qlever engine{engineConfig};
    applyUpdates(engine, beforeRebuild);
    auto oldIndexAndViews = engine.indexAndViewsSnapshot();
    auto rebuildResult =
        engine.rebuildIndexToDisk(oldIndexAndViews->index_, swapConfig, handle);
    applyUpdates(engine, duringRebuild);
    engine.swapInRebuiltIndex(oldIndexAndViews->index_,
                              std::move(rebuildResult), handle, swapConfig,
                              KeepPreviousIndexDirs::All);

    expectResults(engine, expected);
  }
}
#endif

// Test that a query for which none of the loaded permutations is suitable is
// answered with a warning.
TEST(PermutationSubset, warningForDegenerateScan) {
  Qlever engine{buildIndex(true, "")};

  // For this query, neither PSO nor POS is suitable.
  auto result =
      engine.query("SELECT * { <a> ?p ?o }", ad_utility::MediaType::qleverJson);
  EXPECT_THAT(result, HasSubstr("None of the loaded permutations is suitable "
                                "for the triple pattern <a> ?p ?o"));

  // For this query, the PSO permutation is suitable.
  result = engine.query("SELECT * { <a> <p> ?o }",
                        ad_utility::MediaType::qleverJson);
  EXPECT_THAT(result, Not(HasSubstr("None of the loaded permutations")));
}

// Test `firstLoadedPermutation`, `getFirstLoadedPermutation`, and the list of
// the loaded internal permutations for an index with only PSO and POS.
TEST(PermutationSubset, firstLoadedPermutation) {
  Qlever engine{buildIndex(true, "")};
  const auto& index = engine.indexAndViewsSnapshot()->index_.getImpl();

  // The result is `nullptr` if none of the permutations is loaded, otherwise
  // the first one that is loaded.
  EXPECT_EQ(index.firstLoadedPermutation({Permutation::SPO, Permutation::OSP}),
            nullptr);
  EXPECT_EQ(index.firstLoadedPermutation({Permutation::SPO, Permutation::POS}),
            &index.getPermutation(Permutation::POS));

  // The same, but with an exception if none of the permutations is loaded.
  EXPECT_EQ(
      &index.getFirstLoadedPermutation({Permutation::SPO, Permutation::PSO}),
      &index.getPermutation(Permutation::PSO));
  AD_EXPECT_THROW_WITH_MESSAGE(
      index.getFirstLoadedPermutation({Permutation::SPO, Permutation::OSP}),
      HasSubstr("None of the permutations SPO, OSP is loaded"));

  // The internal permutations are loaded together with PSO and POS.
  EXPECT_THAT(::ranges::to_vector(index.loadedPermutations<true>()),
              ElementsAre(Permutation::PSO, Permutation::POS));

  // `getPermutationPtr` returns the same permutation as `getPermutation`.
  EXPECT_EQ(index.getPermutationPtr(Permutation::PSO).get(),
            &index.getPermutation(Permutation::PSO));
}

// Test the multiplicities for an index with only PSO and POS. The numbers of
// distinct subjects and objects are unknown, so their multiplicities are 1.
TEST(PermutationSubset, multiplicities) {
  Qlever engine{buildIndex(true, "")};
  const auto& index = engine.indexAndViewsSnapshot()->index_.getImpl();
  float predicateMultiplicity =
      static_cast<float>(index.numTriples().normal) /
      static_cast<float>(index.numDistinctPredicates().normal);
  EXPECT_GT(predicateMultiplicity, 1.0f);
  for (auto permutation : {Permutation::PSO, Permutation::POS}) {
    EXPECT_THAT(
        index.getMultiplicities(index.getPermutation(permutation)),
        ElementsAre(::testing::FloatEq(predicateMultiplicity), 1.0f, 1.0f));
  }
}

// Build indexes with different subsets of the permutations and check that all
// queries (also after updates) have the same results as with all six
// permutations, and that exactly the requested permutations exist.
TEST(PermutationSubset, sameResultsWithArbitrarySubsets) {
  Qlever reference{buildIndexWithPermutations({}, "all")};
  auto expected = runQueries(reference);

  const std::vector<std::vector<std::string>> subsets{
      {"PSO", "POS"}, {"SPO"},        {"SOP"},        {"OSP"},
      {"OPS"},        {"SPO", "OPS"}, {"SOP", "OSP"}, {"spog", "OPSG"}};
  for (const auto& subset : subsets) {
    auto name = absl::StrJoin(subset, "_");
    SCOPED_TRACE(name);
    auto config = buildIndexWithPermutations(subset, name);
    Qlever engine{config};

    // The PSO and POS permutations are always built, in addition to the
    // requested ones.
    std::vector<Permutation::Enum> expectedPermutations;
    for (auto permutation : Permutation::ALL) {
      bool requested = ql::ranges::any_of(subset, [permutation](const auto& n) {
        return Permutation::fromString(n) == permutation;
      });
      if (requested ||
          ad_utility::contains(Permutation::INTERNAL, permutation)) {
        expectedPermutations.push_back(permutation);
      }
    }
    const auto& index = engine.indexAndViewsSnapshot()->index_;
    EXPECT_THAT(::ranges::to_vector(index.loadedPermutations()),
                ElementsAreArray(expectedPermutations));
    for (auto permutation : Permutation::ALL) {
      bool exists = ad_utility::contains(expectedPermutations, permutation);
      for (const auto& file :
           Permutation::fileNames(permutation, config.baseName_)) {
        EXPECT_EQ(ql::filesystem::exists(file), exists) << file;
      }
    }

    expectResults(engine, expected);
  }

  // Apply the same updates to an index with all permutations and an index
  // with only some permutations, and compare the results again.
  auto config = buildIndexWithPermutations({"SOP"}, "updates");
  Qlever engine{config};
  for (auto* e : {&reference, &engine}) {
    ad_utility::testing::applyUpdateToEngine(
        *e, "INSERT DATA { <e> <p> <a> . <e> <e> <e> . <a> <p> <new> }");
    ad_utility::testing::applyUpdateToEngine(
        *e, "DELETE DATA { <a> <p> <b> . <c> <q> <c> }");
  }
  expectResults(engine, runQueries(reference));
}

// Load an index that has all permutations, but only load some of them.
TEST(PermutationSubset, loadOnlySomePermutations) {
  auto config = buildIndexWithPermutations({}, "");
  std::vector<std::string> expected;
  {
    Qlever engine{config};
    EXPECT_TRUE(engine.indexAndViewsSnapshot()->index_.hasAllPermutations());
    expected = runQueries(engine);
  }
  config.permutations_ = {"OSP", "GSPO"};
  Qlever engine{config};
  const auto& index = engine.indexAndViewsSnapshot()->index_;
  EXPECT_THAT(
      ::ranges::to_vector(index.loadedPermutations()),
      ElementsAreArray({Permutation::PSO, Permutation::POS, Permutation::OSP}));
  EXPECT_FALSE(index.hasAllPermutations());
  expectResults(engine, expected);

  // The two ways of restricting the permutations must not be combined.
  config.onlyPsoAndPos_ = true;
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever{config},
                               HasSubstr("must not be combined"));
}

// Test that a query for which an additional permutation is suitable uses that
// permutation, and is answered without a warning.
TEST(PermutationSubset, noWarningWithSuitablePermutation) {
  Qlever engine{buildIndexWithPermutations({"OPS"}, "")};
  auto result =
      engine.query("SELECT * { <a> ?p ?o }", ad_utility::MediaType::qleverJson);
  EXPECT_THAT(result, HasSubstr("None of the loaded permutations"));
  result =
      engine.query("SELECT * { ?s ?p <a> }", ad_utility::MediaType::qleverJson);
  EXPECT_THAT(result, Not(HasSubstr("None of the loaded permutations")));
}

// _____________________________________________________________________________
TEST(PermutationSubset, invalidPermutations) {
  AD_EXPECT_THROW_WITH_MESSAGE(buildIndexWithPermutations({"SPX"}, ""),
                               HasSubstr("is not the name of a permutation"));
  // The patterns require all six permutations.
  auto basename = gtestCurrentTestName();
  IndexBuilderConfig config;
  config.baseName_ = basename;
  config.permutations_ = {"SPO"};
  config.noPatterns_ = false;
  config.inputFiles_.push_back(
      {absl::StrCat(basename, ".ttl"), qlever::Filetype::Turtle, std::nullopt});
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever::buildIndex(config),
                               HasSubstr("all 6 permutations"));
}

namespace {
// A small dataset with named graphs, in N-Quads format.
constexpr std::string_view namedGraphs =
    "<a> <p> <b> <g1> .\n<a> <p> <c> <g1> .\n<a> <q> \"x\" <g1> .\n"
    "<b> <p> <a> <g1> .\n<a> <p> <b> <g2> .\n<c> <q> <c> <g2> .\n"
    "<d> <p> <a> <g2> .\n<a> <p> <d> .\n<b> <q> <b> <g3> .\n"
    "<a> <p> <b> <g3> .\n";

// Queries for the `namedGraphs`, in particular with fixed graphs and graph
// variables.
const std::vector<std::string> graphQueries{
    "SELECT * { GRAPH <g1> { ?s ?p ?o } } ORDER BY ?s ?p ?o",
    "SELECT * { GRAPH <g1> { <a> ?p ?o } } ORDER BY ?p ?o",
    "SELECT * { GRAPH <g2> { ?s <p> ?o } } ORDER BY ?s ?o",
    "SELECT * { GRAPH <g2> { ?s ?p <a> } } ORDER BY ?s ?p",
    "SELECT * { GRAPH <g1> { <a> <p> ?o } } ORDER BY ?o",
    "SELECT * { GRAPH <g3> { <a> <p> <b> } }",
    "SELECT * { GRAPH <g1> { ?s <p> ?o . ?o <p> ?o2 } } ORDER BY ?s ?o ?o2",
    "SELECT * { GRAPH <g4> { ?s ?p ?o } }",
    "SELECT * { GRAPH <g1> { ?x ?p ?x } } ORDER BY ?x ?p",
    "SELECT * FROM <g2> { ?s ?p ?o } ORDER BY ?s ?p ?o",
    "SELECT * FROM <g1> FROM <g2> { ?s ?p ?o } ORDER BY ?s ?p ?o",
    "SELECT * { GRAPH ?g { ?s ?p ?o } } ORDER BY ?g ?s ?p ?o",
    "SELECT * { GRAPH ?g { <a> <p> ?o } } ORDER BY ?g ?o",
    "SELECT * FROM NAMED <g1> FROM NAMED <g3> { GRAPH ?g { ?s ?p ?o } } "
    "ORDER BY ?g ?s ?p ?o",
    "SELECT * { ?s ?p ?o } ORDER BY ?s ?p ?o",
    "SELECT ?g (COUNT(*) AS ?c) { GRAPH ?g { ?s ?p ?o } } GROUP BY ?g "
    "ORDER BY ?g",
    "SELECT (COUNT(*) AS ?c) { GRAPH <g1> { ?s ?p ?o } }",
    "SELECT ?s (COUNT(*) AS ?c) { GRAPH <g1> { ?s ?p ?o } } GROUP BY ?s "
    "ORDER BY ?s",
};
}  // namespace

// Indexes with permutations that don't have the graph as their last column
// give the same results as an index with the default permutations, also after
// updates, and the scans with a fixed graph actually use them.
TEST(PermutationSubset, permutationsWithGraphAsKeyColumn) {
  auto build = [](std::vector<std::string> permutations,
                  std::string_view suffix) {
    return buildIndexWithPermutations(std::move(permutations), suffix,
                                      namedGraphs, qlever::Filetype::NQuad);
  };
  Qlever reference{build({}, "reference")};
  auto expected = runQueries(reference, graphQueries);

  const std::vector<std::vector<std::string>> subsets{
      {"GSPO"},
      {"GPOS", "GOSP"},
      {"SPO", "GSPO", "GSOP", "GPSO", "GPOS", "GOSP", "GOPS"},
      {"SGPO", "OPGS", "PSGO"},
      {"OSGP", "POGS", "SOGP"}};
  for (const auto& subset : subsets) {
    auto name = absl::StrJoin(subset, "_");
    SCOPED_TRACE(name);
    auto config = build(subset, name);
    Qlever engine{config};
    // The requested permutations and their twins are built, the twins are
    // deleted again if they were not requested.
    const auto& index = engine.indexAndViewsSnapshot()->index_;
    for (const auto& permutationName : subset) {
      auto permutation = Permutation::fromString(permutationName);
      EXPECT_TRUE(index.hasPermutation(permutation)) << permutationName;
      auto twin = Permutation::twin(permutation);
      bool twinRequested =
          ql::ranges::any_of(subset, [twin](const std::string& n) {
            return Permutation::fromString(n) == twin;
          });
      EXPECT_EQ(index.hasPermutation(twin), twinRequested);
      for (const auto& file : Permutation::fileNames(twin, config.baseName_)) {
        EXPECT_EQ(ql::filesystem::exists(file), twinRequested) << file;
      }
    }
    expectResults(engine, expected, graphQueries);

    // Updates in named graphs.
    for (auto* e : {&reference, &engine}) {
      ad_utility::testing::applyUpdateToEngine(
          *e,
          "INSERT DATA { GRAPH <g1> { <e> <p> <a> . <a> <p> <new> } "
          "GRAPH <g4> { <a> <p> <b> } }");
      ad_utility::testing::applyUpdateToEngine(
          *e,
          "DELETE DATA { GRAPH <g1> { <a> <p> <b> } GRAPH <g2> { <c> <q> "
          "<c> } }");
    }
    expectResults(engine, runQueries(reference, graphQueries), graphQueries);
    // Undo the updates on the reference for the next subset.
    ad_utility::testing::applyUpdateToEngine(
        reference,
        "DELETE DATA { GRAPH <g1> { <e> <p> <a> . <a> <p> <new> } "
        "GRAPH <g4> { <a> <p> <b> } }");
    ad_utility::testing::applyUpdateToEngine(
        reference,
        "INSERT DATA { GRAPH <g1> { <a> <p> <b> } GRAPH <g2> { <c> <q> <c> } "
        "}");
  }

  // A scan with a fixed graph uses a permutation that starts with the graph,
  // if the graph is small compared to the other graphs.
  std::string withLargeGraph{namedGraphs};
  for (size_t i = 0; i < 100; ++i) {
    absl::StrAppend(&withLargeGraph, "<s", i, "> <p> <o", i, "> <large> .\n");
  }
  Qlever engine{buildIndexWithPermutations(
      {"GSPO", "GPOS"}, "plan", withLargeGraph, qlever::Filetype::NQuad)};
  auto plan = engine.query("SELECT * { GRAPH <g1> { ?s <p> ?o } }",
                           ad_utility::MediaType::qleverJson);
  EXPECT_THAT(plan, HasSubstr("IndexScan GPOS"));
  plan = engine.query("SELECT * { GRAPH <g1> { <a> ?p ?o } }",
                      ad_utility::MediaType::qleverJson);
  EXPECT_THAT(plan, HasSubstr("IndexScan GSPO"));
  // No fallback to a full scan is required, although no permutation that starts
  // with the subject and has the graph as its last column is loaded.
  EXPECT_THAT(plan, Not(HasSubstr("None of the loaded permutations")));
  // For a few graphs in the `FROM` clause, the scans for the single graphs are
  // merged, and the duplicates are removed.
  plan = engine.query("SELECT * FROM <g1> FROM <g2> FROM <g3> { ?s <p> ?o }",
                      ad_utility::MediaType::qleverJson);
  EXPECT_THAT(plan, HasSubstr("IndexScan GPOS"));
  EXPECT_THAT(plan, HasSubstr("Union"));
  EXPECT_THAT(plan, HasSubstr("Distinct"));
  EXPECT_EQ(engine.query("SELECT * FROM <g1> FROM <g2> FROM <g3> { ?s <p> ?o "
                         "} ORDER BY ?s ?o",
                         ad_utility::MediaType::tsv),
            "?s\t?o\n<a>\t<b>\n<a>\t<c>\n<b>\t<a>\n<d>\t<a>\n");
}
