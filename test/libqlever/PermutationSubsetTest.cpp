// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for indexes that only have or load a subset of the permutations (see
// `CommonConfig::permutations_` and `CommonConfig::onlyPsoAndPos_`).

#include <absl/strings/str_join.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "../util/GTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "./QleverTestHelpers.h"
#include "backports/algorithm.h"
#include "index/IndexImpl.h"
#include "libqlever/Qlever.h"

using namespace qlever;
using ::testing::ElementsAre;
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
const std::vector<std::string> queries = [] {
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
std::vector<std::string> runQueries(Qlever& engine) {
  std::vector<std::string> results;
  for (const auto& query : queries) {
    results.push_back(engine.query(query, ad_utility::MediaType::tsv));
  }
  return results;
}

// Expect that all the `queries` have the `expected` results on the `engine`.
void expectResults(Qlever& engine, const std::vector<std::string>& expected,
                   ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  auto actual = runQueries(engine);
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < actual.size(); ++i) {
    EXPECT_EQ(actual.at(i), expected.at(i)) << queries.at(i);
  }
}

// Delete all files of the index with the given `basename`.
void deleteIndexFiles(const std::string& basename) {
  ql::ranges::for_each(IndexImpl::allIndexFiles(basename),
                       [](const auto& f) { ad_utility::deleteFile(f); });
}

// Build an index from the `knowledgeGraph` with the `IndexBuilderConfig` that
// is modified by `modifyConfig`, and return the configuration of an engine for
// it. The `suffix` makes the base name of the index unique within a test.
EngineConfig buildIndexWithConfig(
    std::string_view suffix,
    absl::FunctionRef<void(IndexBuilderConfig&)> modifyConfig) {
  std::string basename = absl::StrCat(gtestCurrentTestName(), suffix);
  deleteIndexFiles(basename);
  std::string sourceFilename = absl::StrCat(basename, ".ttl");
  ad_utility::makeOfstream(sourceFilename) << knowledgeGraph;
  absl::Cleanup cleanup = [&sourceFilename] {
    ad_utility::deleteFile(sourceFilename);
  };
  IndexBuilderConfig config;
  config.inputFiles_.push_back(
      {sourceFilename, qlever::Filetype::Turtle, std::nullopt});
  config.baseName_ = std::move(basename);
  modifyConfig(config);
  Qlever::buildIndex(config);
  EngineConfig engineConfig{config};
  engineConfig.persistUpdates_ = false;
  return engineConfig;
}

// Build an index from the `knowledgeGraph`, either with all six permutations
// or only with the PSO and POS permutations, see `buildIndexWithConfig`.
EngineConfig buildIndex(bool onlyPsoAndPos, std::string_view suffix) {
  return buildIndexWithConfig(suffix,
                              [onlyPsoAndPos](IndexBuilderConfig& config) {
                                config.onlyPsoAndPos_ = onlyPsoAndPos;
                                // The patterns can only be built with all six
                                // permutations.
                                config.noPatterns_ = onlyPsoAndPos;
                              });
}

// Return the permutations that are loaded by the `engine`.
std::vector<Permutation::Enum> loadedPermutations(Qlever& engine) {
  return ::ranges::to_vector(
      engine.indexAndViewsSnapshot()->index_.loadedPermutations());
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// The directories for the rebuild of the index with the given `basename` (the
// new index is built in a directory of its own, and the old index is moved to
// another directory of its own), which are deleted together with all files of
// the index when this object is destroyed.
struct RebuildDirs {
  std::string basename_;
  std::string stagingDir_ = absl::StrCat("staging-", basename_);
  std::string previousDir_ = absl::StrCat("previous-", basename_);
  IndexSwapConfig swapConfig_{basename_, absl::StrCat(stagingDir_, "/index"),
                              absl::StrCat(previousDir_, "/index"), basename_};
  ~RebuildDirs() {
    deleteIndexFiles(basename_);
    ql::filesystem::remove_all(stagingDir_);
    ql::filesystem::remove_all(previousDir_);
  }
};

// Rebuild the index of the `engine` and swap the rebuilt index in. The
// `duringRebuild` is called after the new index has been written, but before
// it is swapped in.
void rebuildAndSwap(
    Qlever& engine, const RebuildDirs& dirs,
    const std::shared_ptr<ad_utility::CancellationHandle<>>& handle,
    absl::FunctionRef<void()> duringRebuild = [] {}) {
  auto oldIndexAndViews = engine.indexAndViewsSnapshot();
  auto rebuildResult = engine.rebuildIndexToDisk(oldIndexAndViews->index_,
                                                 dirs.swapConfig_, handle);
  duringRebuild();
  engine.swapInRebuiltIndex(oldIndexAndViews->index_, std::move(rebuildResult),
                            handle, dirs.swapConfig_,
                            KeepPreviousIndexDirs::All);
}
#endif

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
    EXPECT_THAT(loadedPermutations(engine),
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
    RebuildDirs dirs{engineConfig.baseName_};

    Qlever engine{engineConfig};
    applyUpdates(engine, beforeRebuild);
    rebuildAndSwap(engine, dirs, handle,
                   [&applyUpdates, &engine, &duringRebuild] {
                     applyUpdates(engine, duringRebuild);
                   });

    expectResults(engine, expected);
  }
}

// Test that loading only some of the permutations never makes the others
// stale: an update with persisted updates is visible in all permutations when
// the index is later loaded with all of them, and a rebuild writes (and the
// rebuilt index then has) only the loaded permutations. Requesting a
// permutation that the rebuilt index does not have is a user-facing error.
TEST(PermutationSubset, noStalePermutationsAfterUpdates) {
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  std::vector<std::string> updates{
      "INSERT DATA { <e> <p> <a> . <e> <e> <e> . <a> <w> \"new\"@en }",
      "DELETE DATA { <a> <p> <b> . <c> <q> <c> }"};
  auto applyUpdates = [&updates](Qlever& engine) {
    for (const auto& update : updates) {
      ad_utility::testing::applyUpdateToEngine(engine, update);
    }
  };
  Qlever reference{buildIndex(false, "reference")};
  applyUpdates(reference);
  auto expected = runQueries(reference);
  const std::vector<std::string> subset{"PSO", "POS", "SOP", "OSP"};
  const std::vector expectedSubset{Permutation::PSO, Permutation::POS,
                                   Permutation::SOP, Permutation::OSP};

  // Persist the updates while only a subset is loaded, then load all six
  // permutations.
  {
    auto config = buildIndex(false, "persisted");
    absl::Cleanup cleanup = [&config] { deleteIndexFiles(config.baseName_); };
    config.persistUpdates_ = true;
    config.permutations_ = subset;
    {
      Qlever engine{config};
      EXPECT_THAT(loadedPermutations(engine),
                  ::testing::ElementsAreArray(expectedSubset));
      applyUpdates(engine);
    }
    config.permutations_.clear();
    Qlever engine{config};
    EXPECT_TRUE(engine.indexAndViewsSnapshot()->index_.hasAllPermutations());
    expectResults(engine, expected);
  }

  // Rebuild while only a subset is loaded, then load the rebuilt index with
  // its default (all of its permutations).
  {
    auto config = buildIndex(false, "rebuilt");
    RebuildDirs dirs{config.baseName_};
    const auto& basename = dirs.basename_;
    config.permutations_ = subset;
    {
      Qlever engine{config};
      applyUpdates(engine);
      rebuildAndSwap(engine, dirs, handle);
      expectResults(engine, expected);
    }
    // The files of the permutations that were not loaded were retired
    // together with the old index.
    for (auto permutation : {Permutation::SPO, Permutation::OPS}) {
      for (const auto& file : Permutation::fileNames(permutation, basename)) {
        EXPECT_FALSE(ql::filesystem::exists(file)) << file;
      }
    }
    config.permutations_.clear();
    {
      Qlever engine{config};
      EXPECT_THAT(loadedPermutations(engine),
                  ::testing::ElementsAreArray(expectedSubset));
      expectResults(engine, expected);
    }
    config.permutations_ = {"PSO", "POS", "SOP", "SPO"};
    AD_EXPECT_THROW_WITH_MESSAGE(
        Qlever{config},
        HasSubstr("The permutation SPO was requested to be loaded, but the "
                  "index only has the permutations PSO, POS, SOP, OSP"));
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

// Test that exactly the requested permutations of an index that has all six are
// loaded, and that all queries have the same results as with all six
// permutations, also after updates.
TEST(PermutationSubset, loadOnlySomePermutations) {
  auto config = buildIndex(false, "");
  Qlever reference{config};
  EXPECT_TRUE(reference.indexAndViewsSnapshot()->index_.hasAllPermutations());
  EXPECT_EQ(reference.indexAndViewsSnapshot()
                ->index_.getImpl()
                .numDistinctFirstColumnsOfLoadedPermutations(),
            3);
  auto expected = runQueries(reference);

  // The subsets to load, each with the expected number of distinct first
  // columns of the loaded permutations.
  const std::vector<std::pair<std::vector<std::string>, size_t>> subsets{
      {{"PSO", "POS"}, 1},
      {{"PSO", "POS", "SPO"}, 2},
      {{"POS", "SOP", "PSO"}, 2},
      {{"PSO", "POS", "OSP"}, 2},
      {{"PSO", "POS", "OPS"}, 2},
      {{"PSO", "POS", "SPO", "OPS"}, 3},
      {{"PSO", "POS", "SOP", "OSP"}, 3},
      {{"psog", "POS", "spog", "OPSG", "SPO", "POS"}, 3}};
  for (const auto& subsetAndNumColumns : subsets) {
    const auto& subset = subsetAndNumColumns.first;
    size_t numDistinctFirstColumns = subsetAndNumColumns.second;
    SCOPED_TRACE(::testing::PrintToString(subset));
    config.permutations_ = subset;
    Qlever engine{config};
    auto expectedPermutations = ::ranges::to_vector(
        Permutation::ALL | ql::views::filter([&subset](auto permutation) {
          return ql::ranges::any_of(subset, [permutation](const auto& name) {
            return Permutation::fromString(name) == permutation;
          });
        }));
    const auto& index = engine.indexAndViewsSnapshot()->index_;
    EXPECT_THAT(loadedPermutations(engine),
                ::testing::ElementsAreArray(expectedPermutations));
    for (auto permutation : Permutation::ALL) {
      EXPECT_EQ(index.hasPermutation(permutation),
                ad_utility::contains(expectedPermutations, permutation));
    }
    EXPECT_FALSE(index.hasAllPermutations());
    EXPECT_EQ(index.getImpl().numDistinctFirstColumnsOfLoadedPermutations(),
              numDistinctFirstColumns);
    expectResults(engine, expected);
  }

  // Apply the same updates to the `reference` and to an engine for which only
  // the SOP permutation (and PSO and POS) is loaded.
  config.permutations_ = {"PSO", "POS", "SOP"};
  Qlever engine{config};
  for (auto* e : {&reference, &engine}) {
    ad_utility::testing::applyUpdateToEngine(
        *e,
        "INSERT DATA { <e> <p> <a> . <e> <e> <e> . <a> <p> <new> . "
        "<b> <q> \"newLiteral\" . GRAPH <g> { <a> <p> <b> } }");
    ad_utility::testing::applyUpdateToEngine(
        *e, "DELETE DATA { <a> <p> <b> . <c> <q> <c> }");
    ad_utility::testing::applyUpdateToEngine(
        *e, "DELETE { ?s ?p 42 } INSERT { ?s <was42> ?p } WHERE { ?s ?p 42 }");
  }
  expectResults(engine, runQueries(reference));
}

// Test that building an index with only some of the permutations builds exactly
// these (the twin of a requested permutation is written, but then deleted),
// that they are loaded by default, and that all queries have the same results
// as with all six permutations.
TEST(PermutationSubset, buildOnlySomePermutations) {
  Qlever reference{buildIndex(false, "all")};
  auto expected = runQueries(reference);

  const std::vector<std::vector<std::string>> subsets{
      {"PSO", "POS", "SPO"},           {"PSO", "POS", "SOP"},
      {"PSO", "POS", "OSP"},           {"PSO", "POS", "OPS"},
      {"PSO", "POS", "SPO", "OPS"},    {"PSO", "POS", "SOP", "OSP"},
      {"psog", "POSG", "spog", "OPSG"}};
  for (const auto& subset : subsets) {
    auto name = absl::StrJoin(subset, "_");
    SCOPED_TRACE(name);
    auto config =
        buildIndexWithConfig(name, [&subset](IndexBuilderConfig& config) {
          config.permutations_ = subset;
          config.noPatterns_ = true;
        });
    absl::Cleanup cleanup = [&config] { deleteIndexFiles(config.baseName_); };
    Qlever engine{config};
    auto expectedPermutations = ::ranges::to_vector(
        Permutation::ALL | ql::views::filter([&subset](auto permutation) {
          return ql::ranges::any_of(subset, [permutation](const auto& name) {
            return Permutation::fromString(name) == permutation;
          });
        }));
    const auto& index = engine.indexAndViewsSnapshot()->index_;
    EXPECT_THAT(loadedPermutations(engine),
                ::testing::ElementsAreArray(expectedPermutations));
    for (auto permutation : Permutation::ALL) {
      bool exists = ad_utility::contains(expectedPermutations, permutation);
      EXPECT_EQ(index.hasPermutation(permutation), exists);
      for (const auto& file :
           Permutation::fileNames(permutation, config.baseName_)) {
        EXPECT_EQ(ql::filesystem::exists(file), exists) << file;
      }
    }
    expectResults(engine, expected);
  }

  // With only OPS (and PSO and POS), the OPS permutation is suitable for
  // `?s ?p <a>`, but no permutation is suitable for `<a> ?p ?o`.
  auto config = buildIndexWithConfig("ops", [](IndexBuilderConfig& config) {
    config.permutations_ = {"PSO", "POS", "OPS"};
    config.noPatterns_ = true;
  });
  absl::Cleanup cleanup = [&config] { deleteIndexFiles(config.baseName_); };
  Qlever engine{config};
  EXPECT_THAT(
      engine.query("SELECT * { <a> ?p ?o }", ad_utility::MediaType::qleverJson),
      HasSubstr("None of the loaded permutations is suitable "
                "for the triple pattern <a> ?p ?o"));
  EXPECT_THAT(
      engine.query("SELECT * { ?s ?p <a> }", ad_utility::MediaType::qleverJson),
      Not(HasSubstr("None of the loaded permutations")));
}

// Test the invalid combinations of the options for the permutations, and that
// the patterns can only be built with all six permutations.
TEST(PermutationSubset, invalidPermutations) {
  auto config = buildIndex(false, "");
  config.permutations_ = {"SPX"};
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever{config},
                               HasSubstr("is not the name of a permutation"));
  // The PSO and POS permutations have to be explicitly contained.
  for (auto permutations : std::vector<std::vector<std::string>>{
           {"OSP"}, {"PSO", "OSP"}, {"POS", "SPO", "OPS"}}) {
    config.permutations_ = permutations;
    AD_EXPECT_THROW_WITH_MESSAGE(
        Qlever{config},
        HasSubstr("The PSO and POS permutations are always required"));
  }
  config.permutations_ = {"PSO", "POS", "OSP"};
  config.onlyPsoAndPos_ = true;
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever{config},
                               HasSubstr("must not be combined"));

  // Build an index with the given `permutations`, with or without patterns.
  auto build = [](std::vector<std::string> permutations, bool noPatterns) {
    return buildIndexWithConfig(
        "build", [&permutations, noPatterns](IndexBuilderConfig& config) {
          config.permutations_ = std::move(permutations);
          config.noPatterns_ = noPatterns;
        });
  };
  // The patterns require all six permutations.
  AD_EXPECT_THROW_WITH_MESSAGE(build({"PSO", "POS"}, false),
                               HasSubstr("all 6 permutations"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      build({"PSO", "POS", "SPO", "SOP", "OSP"}, false),
      HasSubstr("all 6 permutations"));

  // Building only the PSO and POS permutations is supported. Loading all
  // permutations of the index then loads exactly these two.
  Qlever engine{build({"pso", "POSG"}, true)};
  EXPECT_THAT(loadedPermutations(engine),
              ElementsAre(Permutation::PSO, Permutation::POS));

  // A permutation that the index does not have can not be loaded.
  auto engineConfig = build({"pso", "POSG"}, true);
  engineConfig.permutations_ = {"PSO", "POS", "OPS"};
  AD_EXPECT_THROW_WITH_MESSAGE(
      Qlever{engineConfig},
      HasSubstr("The permutation OPS was requested to be loaded, but the "
                "index only has the permutations PSO, POS"));
}
