// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Tomas Damek <tomas.damek@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "../util/IndexTestHelpers.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryExecutionContext.h"
#include "engine/ResponseJson.h"
#include "global/Constants.h"
#include "util/ParseException.h"
#include "util/Timer.h"
#include "util/json.h"

using nlohmann::json;

// _____________________________________________________________________________
TEST(ResponseJsonTest, composeIndexStats) {
  const Index& index = ad_utility::testing::getQec("<a> <b> <c>")->getIndex();
  json expectedJson{{"git-hash-index", "git short hash not set"},
                    {"git-hash-server", "git short hash not set"},
                    {"version-server", "project version not set"},
                    {"name-index", ""},
                    {"name-text-index", ""},
                    {"num-entity-occurrences", 0},
                    {"num-objects-internal", 0},
                    {"num-objects-normal", 1},
                    {"num-permutations", 6},
                    {"num-predicates-internal", 1},
                    {"num-predicates-normal", 1},
                    {"num-subjects-internal", 0},
                    {"num-subjects-normal", 1},
                    {"num-text-records", 0},
                    {"num-triples-internal", 1},
                    {"num-triples-normal", 1},
                    {"num-word-occurrences", 0}};
  EXPECT_THAT(responseJson::composeIndexStats(index),
              testing::Eq(expectedJson));
}

// Test that the index statistics lack the numbers of distinct subjects and
// objects when only the PSO and POS permutations are loaded.
TEST(ResponseJsonTest, composeIndexStatsWithOnlyPsoAndPos) {
  // An index with a single triple and only the PSO and POS permutations.
  ad_utility::testing::TestIndexConfig config{"<a> <b> <c>"};
  config.loadAllPermutations = false;
  config.usePatterns = false;
  const Index& index = ad_utility::testing::getQec(config)->getIndex();

  // The numbers of subjects and objects are missing, the rest is reported.
  json stats = responseJson::composeIndexStats(index);
  EXPECT_EQ(stats["num-permutations"], 2);
  EXPECT_EQ(stats["num-predicates-normal"], 1);
  EXPECT_EQ(stats["num-triples-normal"], 1);
  for (const char* key : {"num-subjects-normal", "num-subjects-internal",
                          "num-objects-normal", "num-objects-internal"}) {
    EXPECT_FALSE(stats.contains(key)) << key;
  }
}

// _____________________________________________________________________________
TEST(ResponseJsonTest, composeCacheStats) {
  QueryResultCache cache;
  NamedResultCache namedResultCache;
  json expectedJson{{"num-results-unpinned", 0},
                    {"num-results-pinned-unnamed", 0},
                    {"num-results-pinned-named", 0},
                    {"cache-size-unpinned", 0},
                    {"cache-size-pinned", 0}};
  EXPECT_THAT(responseJson::composeCacheStats(cache, namedResultCache),
              testing::Eq(expectedJson));
}

// _____________________________________________________________________________
TEST(ResponseJsonTest, composeError) {
  ad_utility::Timer requestTimer{ad_utility::Timer::Stopped};
  json baseJson{{"query", "SELECT * WHERE { ?a ?b ?c }"},
                {"status", "ERROR"},
                {"resultsize", 0},
                {"time", {{"total", 0}, {"computeResult", 0}}},
                {"exception", "some error message"}};

  // Without metadata, the response has no `metadata` key.
  EXPECT_THAT(responseJson::composeError("SELECT * WHERE { ?a ?b ?c }",
                                         "some error message", requestTimer),
              testing::Eq(baseJson));

  // With metadata whose location fits inside the echoed query, the response
  // includes the `metadata` key.
  ExceptionMetadata metadata{"SELECT * WHERE { ?a ?b ?c }", 7, 10, 1, 7};
  json withMetadataJson = baseJson;
  withMetadataJson["metadata"] = {
      {"startIndex", 7}, {"stopIndex", 10}, {"line", 1}, {"positionInLine", 7}};
  EXPECT_THAT(
      responseJson::composeError("SELECT * WHERE { ?a ?b ?c }",
                                 "some error message", requestTimer, metadata),
      testing::Eq(withMetadataJson));

  // `stopIndex_` at or beyond `MAX_LENGTH_OPERATION_ECHO` means the location
  // falls outside the (truncated) echoed query, so it must not be sent.
  ExceptionMetadata truncatedMetadata{"SELECT * WHERE { ?a ?b ?c }", 0,
                                      MAX_LENGTH_OPERATION_ECHO, 1, 0};
  EXPECT_THAT(responseJson::composeError("SELECT * WHERE { ?a ?b ?c }",
                                         "some error message", requestTimer,
                                         truncatedMetadata),
              testing::Eq(baseJson));
}

// _____________________________________________________________________________
TEST(ResponseJsonTest, composeRebuildSuccess) {
  // The response reports the directory to which the old index was retired, not
  // its full base name (the base name inside that directory is always the file
  // name of the current index, which the client knows).
  qlever::IndexSwapConfig config{"index", "rebuild.tmp/index",
                                 "previous.2026-01-02/index", "index"};
  EXPECT_THAT(
      responseJson::composeRebuildSuccess(config),
      testing::Eq(json{{"message", "Index successfully rebuilt and swapped in"},
                       {"previous-index-dir", "previous.2026-01-02"}}));

  // A retired base name without a directory component (i.e. directly in the
  // working directory) yields an empty directory.
  EXPECT_EQ(responseJson::composeRebuildSuccess(qlever::IndexSwapConfig{
                "index", "rebuild.tmp/index", "previousIndex",
                "index"})["previous-index-dir"],
            "");

  // Without the swap, the response reports the directory in which the rebuilt
  // index was left.
  EXPECT_THAT(
      responseJson::composeRebuildSuccess(config, false),
      testing::Eq(json{{"message",
                        "Index successfully rebuilt, the server keeps using "
                        "the current index"},
                       {"rebuilt-index-dir", "rebuild.tmp"}}));
}
