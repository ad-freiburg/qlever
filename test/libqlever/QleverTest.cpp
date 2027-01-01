// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <gmock/gmock.h>

#include <memory>

#include "../util/FileTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "./QleverTestHelpers.h"
#include "backports/filesystem.h"
#include "engine/MaterializedViews.h"
#include "engine/UpdateMetadata.h"
#include "engine/operation/ExternalValues.h"
#include "global/FileSuffixConstants.h"
#include "global/RuntimeParameters.h"
#include "index/DeltaTriples.h"
#include "index/IndexFormatVersion.h"
#include "index/IndexImpl.h"
#include "libqlever/Qlever.h"
#include "libqlever/blobDiff/TurtleDelta.h"
#include "parser/SparqlParser.h"
#include "util/BlankNodeManager.h"
#include "util/FilesystemHelpers.h"
#include "util/GlobalExecutor.h"
#include "util/UnicodeSupport.h"

using namespace qlever;
using namespace testing;

using ad_utility::testing::buildTestEngineConfig;

// _____________________________________________________________________________
TEST(LibQlever, buildIndexAndRunQuery) {
  std::string filename = "libQleverbuildIndexAndRunQuery.ttl";
  {
    auto ofs = ad_utility::makeOfstream(filename);
    ofs << "<s> <p> <o>. <s2> <p> \"kartoffel und salat\".";
  }

  IndexBuilderConfig c;
  c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
  c.baseName_ = "LibQlever.buildIndexAndRunQuery";

  // Test the activation of the memory limit
  c.memoryLimit_ = ad_utility::MemorySize::bytes(0);
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever::buildIndex(c),
                               ::testing::HasSubstr("memory limit"));

  c.memoryLimit_ = std::nullopt;

  c.parserBufferSize_ = ad_utility::MemorySize::bytes(0);
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever::buildIndex(c),
                               ::testing::HasSubstr("buffer size"));

  c.parserBufferSize_ = std::nullopt;

  // Test materialized views to be written at index build time.
  c.writeMaterializedViews_ = {{"demoView", "SELECT ?s { ?s <p> <o> }"}};

  // A non-default block size of the permutations, which the index records so
  // that it is also used when further permutations of it are written.
  c.indexRowsPerBlock_ = 8;

  EXPECT_NO_THROW(Qlever::buildIndex(c));

  {
    Index index{ad_utility::makeUnlimitedAllocator<Id>()};
    index.createFromOnDiskIndex(c.baseName_, false);
    EXPECT_EQ(index.rowsPerBlock(), 8);
  }

  {
    EngineConfig ec{c};
    Qlever engine{ec};
    // Run a simple query.
    std::string query = "SELECT ?s WHERE { ?s <p> <o> }";
    auto res = engine.query(query, ad_utility::MediaType::tsv);
    EXPECT_EQ(res, "?s\n<s>\n");

    // Run with a different media type.
    res = engine.query("SELECT * WHERE { <s> <p> ?o }",
                       ad_utility::MediaType::csv);
    EXPECT_EQ(res, "o\no\n");

    // Separately run the planning and the query.
    auto plan = engine.parseAndPlanQuery("SELECT * WHERE { <s> <p> ?o }");
    res = engine.query(plan, ad_utility::MediaType::csv);
    EXPECT_EQ(res, "o\no\n");

    // Test the explicit query cache.
    engine.queryAndPinResultWithName("pin1", query);
    std::string serviceQuery =
        "SELECT ?s WHERE { SERVICE ql:cached-result-with-name-pin1 {}}";
    std::string serviceQuery2 =
        "SELECT ?s WHERE { SERVICE ql:cached-result-with-name-pin2 {}}";
    res = engine.query(serviceQuery, ad_utility::MediaType::tsv);
    EXPECT_EQ(res, "?s\n<s>\n");
    engine.eraseResultWithName("pin1");
    auto notPinned =
        ::testing::HasSubstr("is not contained in the named result cache");
    AD_EXPECT_THROW_WITH_MESSAGE(engine.query(serviceQuery), notPinned);

    // Pin again.
    engine.queryAndPinResultWithName("pin1", query);
    engine.queryAndPinResultWithName("pin2", query);
    EXPECT_NO_THROW(engine.query(serviceQuery));
    EXPECT_NO_THROW(engine.query(serviceQuery2));

    // Clearing erases all queries.
    engine.clearNamedResultCache();
    AD_EXPECT_THROW_WITH_MESSAGE(engine.query(serviceQuery), notPinned);
    AD_EXPECT_THROW_WITH_MESSAGE(engine.query(serviceQuery2), notPinned);

    // Test that the requested materialized view exists.
    EXPECT_NO_THROW(engine.loadMaterializedView("demoView"));

    // A non-positive `geoIndexSimplificationInMeters_` is rejected.
    AD_EXPECT_THROW_WITH_MESSAGE(
        engine.queryAndPinResultWithName(
            QueryExecutionContext::PinResultWithName{"pin3", std::nullopt,
                                                     -1.0},
            query),
        ::testing::HasSubstr(
            "`geoIndexSimplificationInMeters_` must be a positive "
            "floating-point number of meters."));
  }

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  c.addWordsFromLiterals_ = true;

  // Note: Currently the `addWordsFromLiterals` feature is broken, but
  // @flixtastic has a fix for this.
  EXPECT_NO_THROW(Qlever::buildIndex(c));
  EngineConfig ec{c};
  ec.loadTextIndex_ = true;
  Qlever engine{ec};
#endif
}

// Test that queries on an index built with the codepoint order sort and filter
// strings by their Unicode codepoints.
TEST(LibQlever, codepointOrder) {
  // Four literals with the codepoint order "B" < "Z" < "a" < "b" (with the ICU
  // collation, the order would be "a" < "b" < "B" < "Z").
  std::string filename = "libQleverCodepointOrder.ttl";
  {
    auto ofs = ad_utility::makeOfstream(filename);
    ofs << R"(<s> <p> "a", "b", "B", "Z" . <s> <q> "b1", "b2"^^<t>, <b3> .)";
  }
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  IndexBuilderConfig c;
  c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
  c.baseName_ = "LibQlever.codepointOrder";
  c.vocabularyOrder_ = ad_utility::VocabularyOrder::Codepoint;
  Qlever::buildIndex(c);
  EngineConfig ec{c};
  Qlever engine{ec};
  auto tsv = ad_utility::MediaType::tsv;

  // `ORDER BY` and `<` follow the codepoint order.
  EXPECT_EQ(engine.query("SELECT ?o { <s> <p> ?o } ORDER BY ?o", tsv),
            "?o\n\"B\"\n\"Z\"\n\"a\"\n\"b\"\n");
  EXPECT_EQ(engine.query(R"(SELECT ?o { <s> <p> ?o FILTER(?o < "a") })", tsv),
            "?o\n\"B\"\n\"Z\"\n");

  // A prefix filter matches exactly (with the ICU collation, it would also
  // match "B").
  EXPECT_EQ(
      engine.query(R"(SELECT ?o { <s> <p> ?o FILTER REGEX(?o, "^b") })", tsv),
      "?o\n\"b\"\n");

  // A prefix filter on `STR(?o)` also finds the literals with a datatype (which
  // form a block of their own in the vocabulary) and the IRIs.
  EXPECT_EQ(
      engine.query("SELECT ?o { <s> <q> ?o FILTER REGEX(STR(?o), \"^b\") } "
                   "ORDER BY STR(?o)",
                   tsv),
      "?o\n\"b1\"\n\"b2\"^^<t>\n<b3>\n");
}

// Test that a prefix check on a sorted column of a codepoint-ordered index
// finds each word from an update exactly once, also if it lies between the
// literals without a datatype and those with a datatype that start with the
// prefix.
TEST(LibQlever, prefixCheckOnSortedColumnWithWordFromUpdate) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename)
      << R"(<s> <p> "aba", "abc"^^<t>, <ab1>, <c> .)";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  IndexBuilderConfig c;
  c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
  c.baseName_ = std::string{gtestCurrentTestName()};
  c.vocabularyOrder_ = ad_utility::VocabularyOrder::Codepoint;
  Qlever::buildIndex(c);
  EngineConfig ec{c};
  ec.persistUpdates_ = false;
  Qlever engine{ec};
  ad_utility::testing::applyUpdateToEngine(
      engine, R"(INSERT DATA { <s> <p> "abz", "ac", <abe>, <ac> })");
  auto tsv = ad_utility::MediaType::tsv;
  EXPECT_EQ(engine.query("SELECT ?o { <s> <p> ?o "
                         "FILTER STRSTARTS(STR(?o), \"ab\") } ORDER BY ?o",
                         tsv),
            "?o\n<ab1>\n<abe>\n\"aba\"\n\"abz\"\n\"abc\"^^<t>\n");
  EXPECT_EQ(engine.query("SELECT ?o { <s> <p> ?o "
                         "FILTER REGEX(?o, \"^ab\") } ORDER BY ?o",
                         tsv),
            "?o\n\"aba\"\n\"abz\"\n\"abc\"^^<t>\n");
}

// Test that with the legacy order of the vocabulary, `STRSTARTS` without `STR`
// is UNDEF (and not `false`) for a literal with a datatype also when the
// literal is not in the range of the prefix, so that its negation does not
// hold for it and a `BIND` yields no value.
TEST(LibQlever, strStartsIsUndefForLiteralsWithDatatypeWithLegacyOrder) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename)
      << R"(<s> <p> "ab", "b", "ab"^^<t>, "b"^^<t>, "b"@en, <ab>, <b> .)";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  IndexBuilderConfig c;
  c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
  c.baseName_ = gtestCurrentTestName();
  c.vocabularyOrder_ = ad_utility::VocabularyOrder::Legacy;
  Qlever::buildIndex(c);
  EngineConfig ec{c};
  Qlever engine{ec};
  auto tsv = ad_utility::MediaType::tsv;
  EXPECT_EQ(engine.query("SELECT ?o { <s> <p> ?o FILTER(!STRSTARTS(?o, \"a\")) "
                         "} ORDER BY ?o",
                         tsv),
            "?o\n\"b\"\n\"b\"@en\n");
  EXPECT_EQ(engine.query("SELECT ?o ?x { <s> <p> ?o BIND(STRSTARTS(?o, \"a\") "
                         "AS ?x) } ORDER BY ?o",
                         tsv),
            "?o\t?x\n<ab>\t\n<b>\t\n\"ab\"\ttrue\n\"ab\"^^<t>\t\n\"b\"\tfalse\n"
            "\"b\"@en\tfalse\n\"b\"^^<t>\t\n");
}

// Test that a `REGEX` with a prefix finds the literals with a datatype for
// both orders of the vocabulary, with blocks so tiny that the filter can skip
// blocks (with the codepoint order, these literals are in a block of their
// own).
TEST(LibQlever, prefixRegexFindsLiteralsWithDatatype) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  {
    auto file = ad_utility::makeOfstream(filename);
    for (size_t i = 0; i < 8; ++i) {
      file << "<s" << i << "> <p> \"ab" << i << "\", \"ab" << i
           << "\"^^<t>, \"xy" << i << "\", \"xy" << i << "\"^^<t> .\n";
    }
  }
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  using ad_utility::VocabularyOrder;
  for (const auto& order :
       {VocabularyOrder::Legacy, VocabularyOrder::Codepoint}) {
    IndexBuilderConfig c;
    c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
    c.baseName_ = absl::StrCat(gtestCurrentTestName(), order.toString());
    c.vocabularyOrder_ = order;
    c.indexRowsPerBlock_ = 2;
    Qlever::buildIndex(c);
    EngineConfig ec{c};
    Qlever engine{ec};
    EXPECT_EQ(engine.query("SELECT (COUNT(*) AS ?c) { ?s <p> ?o "
                           "FILTER(REGEX(?o, \"^ab\")) }",
                           ad_utility::MediaType::tsv),
              "?c\n16\n")
        << order.toString();
  }
}

// Test that an index sorts IRIs including their closing `>` (as older versions
// of QLever do) unless it is built with the codepoint order.
TEST(LibQlever, iriOrderDependsOnCodepointOrder) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename) << "<s> <p> <x/a>, <x/a-b> .";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto tsv = ad_utility::MediaType::tsv;
  auto query = "SELECT ?o { <s> <p> ?o } ORDER BY ?o";
  for (bool codepointOrder : {false, true}) {
    IndexBuilderConfig c;
    c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
    c.baseName_ = absl::StrCat(gtestCurrentTestName(), codepointOrder);
    c.vocabularyOrder_ = codepointOrder ? ad_utility::VocabularyOrder::Codepoint
                                        : ad_utility::VocabularyOrder::Legacy;
    Qlever::buildIndex(c);
    EngineConfig ec{c};
    Qlever engine{ec};
    // `-` comes before `>` (with the codepoint order and the ICU collation),
    // but the string `x/a` comes before `x/a-b`.
    EXPECT_EQ(engine.query(query, tsv),
              codepointOrder ? "?o\n<x/a>\n<x/a-b>\n" : "?o\n<x/a-b>\n<x/a>\n");
  }
}

// Test that prefix filters give the same results as their evaluation row by
// row, for all vocabulary orders, on a sorted and on an unsorted column, and
// for literals of all kinds, IRIs (also such that are encoded in the `Id`),
// numbers, and blank nodes. The blocks of the index are tiny, so that the
// filters can skip blocks.
TEST(LibQlever, prefixFiltersForAllVocabularyOrders) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename)
      << R"(<s1> <p> "ab", "ab"@en, "Ab", "AB"@en, "abc", "abc"@de, "b", "a" .
<s2> <p> "ab"^^<t>, "abx"^^<t>, "\u00e4b", "\u00e4b"@en, "ab\"c", "ab\\" .
<s3> <p> <ab>, <abc>, <a>, <a-b>, <b>, 12, 123, true, "12", "12"@en .
<s4> <p> "aB", "\u212Ab", "\u212A"@en, "\u017Ft", <AB>, <Ab-c>, "T", "TRUE" .
<s5> <p> <x/1>, <x/12>, <x/123>, <x/13>, <x/2>, <x/a>, <X/1>, "x/1" .
<s6> <p> _:x, _:y, "ac"@en, "Ac", "B", "ac", 1.5, <A> .
<ab> <q> "x" . <abc> <q> "y" . <b> <q> "z" . <a> <q> "u" . <AB> <q> "v" .
<x/1> <q> "e" . <x/12> <q> "f" . <x/2> <q> "g" .)";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto tsv = ad_utility::MediaType::tsv;
  // The rows of the result of a query, sorted.
  auto rows = [&tsv](Qlever& engine, const std::string& query) {
    std::vector<std::string> result =
        absl::StrSplit(engine.query(query, tsv), '\n', absl::SkipEmpty());
    ql::ranges::sort(result);
    return result;
  };
  // For each filter, the form that the prefix evaluation recognizes and a
  // form that it does not recognize (and which is hence evaluated row by row).
  std::vector<std::pair<std::string, std::string>> filters;
  for (std::string_view prefix :
       {"a", "ab", "abc", "A", "b", "1", "12", "t", "k", "st", "tr", "x/",
        "x/1", "x/12", "X/1", "x/3", "x/a"}) {
    for (std::string_view argument : {"?v", "STR(?v)"}) {
      for (std::string_view negation : {"", "!"}) {
        filters.emplace_back(absl::StrCat(negation, "STRSTARTS(", argument,
                                          ", \"", prefix, "\")"),
                             absl::StrCat(negation, "STRSTARTS(COALESCE(",
                                          argument, "), \"", prefix, "\")"));
        // The same with a language tag, which only literals with that
        // language tag are compatible with.
        filters.emplace_back(absl::StrCat(negation, "STRSTARTS(", argument,
                                          ", \"", prefix, "\"@en)"),
                             absl::StrCat(negation, "STRSTARTS(COALESCE(",
                                          argument, "), \"", prefix, "\"@en)"));
        filters.emplace_back(
            absl::StrCat(negation, "REGEX(", argument, ", \"^", prefix, "\")"),
            absl::StrCat(negation, "REGEX(COALESCE(", argument, "), \"^",
                         prefix, "\")"));
        // A regex with a prefix that is not just `^prefix`, and a
        // case-insensitive `^prefix`.
        for (std::string_view rest : {".\")", "\", \"i\")"}) {
          filters.emplace_back(
              absl::StrCat(negation, "REGEX(", argument, ", \"^", prefix, rest),
              absl::StrCat(negation, "REGEX(COALESCE(", argument, "), \"^",
                           prefix, rest));
        }
      }
    }
  }
  // The object of a scan (sorted), the same after a join (not sorted), and
  // the subject of a scan.
  std::vector<std::string> patterns{
      "SELECT ?v { ?s <p> ?v FILTER(%s) }",
      "SELECT ?v { ?s <p> ?v . ?s <p> ?w FILTER(%s) }",
      "SELECT ?v { ?v <q> ?o FILTER(%s) }"};

  using ad_utility::VocabularyOrder;
  std::vector<VocabularyOrder> orders{VocabularyOrder::Legacy,
                                      VocabularyOrder::Codepoint};
  if constexpr (ad_utility::useICUDefault) {
    orders.push_back(VocabularyOrder::CollationForLanguageTags);
  }
  for (const auto& order : orders) {
    IndexBuilderConfig c;
    c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
    c.baseName_ = absl::StrCat(gtestCurrentTestName(), order.toString());
    c.vocabularyOrder_ = order;
    c.prefixesForIdEncodedIris_ = {"x/"};
    c.indexRowsPerBlock_ = 2;
    Qlever::buildIndex(c);
    EngineConfig ec{c};
    Qlever engine{ec};
    EXPECT_EQ(qlever::getCriticalSetting(
                  nlohmann::json::parse(ad_utility::makeIfstream(
                      c.baseName_ + CONFIGURATION_FILE)),
                  qlever::vocabularyOrderSetting),
              order.toString());
    for (const auto& pattern : patterns) {
      for (const auto& [fast, reference] : filters) {
        // NOTE: With the legacy order, a `REGEX` that is just `^prefix` is
        // answered by a range search, which also matches strings that only
        // start with the prefix on the primary level of the collation.
        bool isJustPrefixRegex = fast.find("REGEX(") != std::string::npos &&
                                 !absl::EndsWith(fast, ".\")") &&
                                 !absl::EndsWith(fast, "\"i\")");
        if (order == VocabularyOrder::Legacy && isJustPrefixRegex) {
          continue;
        }
        // NOTE: With the legacy order, the blocks for a negated `STRSTARTS`
        // on a variable are skipped by the inexact range as it has always
        // been done, which misses e.g. "Ab" for the prefix "ab".
        if (order == VocabularyOrder::Legacy &&
            fast.find("!STRSTARTS(?v") != std::string::npos) {
          continue;
        }
        EXPECT_EQ(
            rows(engine, absl::StrReplaceAll(pattern, {{"%s", fast}})),
            rows(engine, absl::StrReplaceAll(pattern, {{"%s", reference}})))
            << order.toString() << ": " << pattern << " with " << fast;
      }
    }
    // The range search of `ql:prefix-match` finds the literals of all kinds
    // (they form up to three blocks of the vocabulary).
    using V = std::vector<std::string>;
    auto prefixMatch = [&](std::string_view prefix) {
      return rows(engine,
                  absl::StrCat("SELECT ?v { ?s <p> ?v FILTER ql:prefix-match("
                               "?v, \"",
                               prefix, "\") }"));
    };
    EXPECT_EQ(prefixMatch("abc"), (V{"\"abc\"", "\"abc\"@de", "?v"}))
        << order.toString();
    EXPECT_EQ(prefixMatch("abx"), (V{"\"abx\"^^<t>", "?v"}))
        << order.toString();
  }
}

// Test that a `REGEX` with a prefix also finds the literals that a split
// vocabulary keeps apart (here the WKT literals of a geo-split vocabulary),
// with blocks so tiny that the filter can skip blocks.
TEST(LibQlever, prefixRegexOnSplitOffLiterals) {
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  {
    auto file = ad_utility::makeOfstream(filename);
    file << "@prefix geo: <http://www.opengis.net/ont/geosparql#> .\n";
    for (size_t i = 0; i < 8; ++i) {
      file << "<s" << i << "> <p> \"LINESTRING(" << i
           << " 1, 2 2)\"^^geo:wktLiteral, "
           << "\"POLYGON((" << i << " 0, 1 1, 0 1, " << i
           << " 0))\"^^geo:wktLiteral, \"LINESTRING" << i << "\", \"abc" << i
           << "\" .\n";
    }
  }
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  auto tsv = ad_utility::MediaType::tsv;
  using ad_utility::VocabularyOrder;
  for (const auto& order :
       {VocabularyOrder::Legacy, VocabularyOrder::Codepoint}) {
    IndexBuilderConfig c;
    c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
    c.baseName_ = absl::StrCat(gtestCurrentTestName(), order.toString());
    c.vocabularyOrder_ = order;
    c.vocabType_ = ad_utility::VocabularyType{
        ad_utility::VocabularyType::Enum::OnDiskCompressedGeoSplit};
    c.indexRowsPerBlock_ = 2;
    Qlever::buildIndex(c);
    EngineConfig ec{c};
    Qlever engine{ec};
    auto count = [&](std::string_view filter) {
      return engine.query(
          absl::StrCat("SELECT (COUNT(*) AS ?c) { ?s <p> ?o FILTER(", filter,
                       ") }"),
          tsv);
    };
    EXPECT_EQ(count("REGEX(?o, \"^LINESTRING.\")"), "?c\n16\n")
        << order.toString();
    EXPECT_EQ(count("REGEX(?o, \"^POLYGON.*0\")"), "?c\n8\n")
        << order.toString();
    EXPECT_EQ(count("REGEX(?o, \"^polygon\", \"i\")"), "?c\n8\n")
        << order.toString();
    EXPECT_EQ(count("!REGEX(?o, \"^LINESTRING.\")"), "?c\n16\n")
        << order.toString();
  }
}

// _____________________________________________________________________________
TEST(LibQlever, buildIndexWithAnExistingGlobalThreadPool) {
  // The global thread pool is created on its first use and cannot be resized
  // afterwards. An index build in a process where the pool already exists with
  // a different number of threads still works and only logs a warning.
  ad_utility::globalExecutor();
  size_t numThreadsOfPool = ad_utility::globalExecutorNumThreads();
  std::string filename = absl::StrCat(gtestCurrentTestName(), ".ttl");
  ad_utility::makeOfstream(filename) << "<s> <p> <o> .";
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };
  IndexBuilderConfig config;
  config.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
  config.baseName_ = gtestCurrentTestName();
  config.numThreads_ = numThreadsOfPool + 1;
  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();
  EXPECT_NO_THROW(Qlever::buildIndex(config));
  EXPECT_THAT(
      logStream.str(),
      ifLogLevelIsCompiledIn<LogLevel::Enum::WARN>(HasSubstr(absl::StrCat(
          "The global thread pool already exists with ", numThreadsOfPool,
          " threads, so the ", numThreadsOfPool + 1, " threads"))));
  EXPECT_EQ(ad_utility::globalExecutorNumThreads(), numThreadsOfPool);
}

// _____________________________________________________________________________
TEST(LibQlever, fulltextIndex) {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  GTEST_SKIP_(
      "Fulltext index not available in the reduced feature set (at least for "
      "now)");
#endif
  auto basename = "libQleverFulltextIndex";
  std::string filename = absl::StrCat(basename, ".ttl");
  std::string wordsfileName = absl::StrCat(basename, ".words");
  std::string docsFileName = absl::StrCat(basename, ".docs");
  {
    auto ofs = ad_utility::makeOfstream(filename);
    ofs << "<s> <p> <o>. <s2> <p> \"kartoffel und salat\".";
    auto words = ad_utility::makeOfstream(wordsfileName);
    words << "kartoffel\t0\t13\t1\n<s>\t1\t13\t1\n";
    auto docs = ad_utility::makeOfstream(docsFileName);
    docs << "13\tKartoffeln sind ein schönes Gemüse🥔";
  }

  IndexBuilderConfig c;
  c.inputFiles_.push_back({filename, Filetype::Turtle, std::nullopt});
  c.wordsfile_ = wordsfileName;
  c.docsfile_ = docsFileName;
  c.baseName_ = "LibQlever.fulltextIndex";
  EXPECT_NO_THROW(Qlever::buildIndex(c));
  {
    EngineConfig ec{c};
    ec.loadTextIndex_ = true;
    Qlever engine{ec};
    // Run a simple query.
    auto res = engine.query(
        "SELECT ?s ?p ?o ?t WHERE { ?t ql:contains-word \"kartoff*\". ?t "
        "ql:contains-entity ?s. ?s ?p ?o }",
        ad_utility::MediaType::tsv);
    EXPECT_EQ(res,
              "?s\t?p\t?o\t?t\n<s>\t<p>\t<o>\tKartoffeln sind ein schönes "
              "Gemüse🥔\n");
  }

  // Now the same test with separately building the RDF and the text index
  c.docsfile_ = "";
  c.wordsfile_ = "";
  c.baseName_ = "testIndexWithSeparateTextIndex";
  EXPECT_NO_THROW(Qlever::buildIndex(c));

  // Separately add the text index.
  c.onlyAddTextIndex_ = true;
  c.wordsfile_ = wordsfileName;
  c.docsfile_ = docsFileName;
  EXPECT_NO_THROW(Qlever::buildIndex(c));
  {
    EngineConfig ec{c};
    ec.loadTextIndex_ = true;
    Qlever engine{ec};
    // Run a simple query.
    auto res = engine.query(
        "SELECT ?s ?p ?o ?t WHERE { ?t ql:contains-word \"kartoff*\". ?t "
        "ql:contains-entity ?s. ?s ?p ?o }",
        ad_utility::MediaType::tsv);
    EXPECT_EQ(res,
              "?s\t?p\t?o\t?t\n<s>\t<p>\t<o>\tKartoffeln sind ein schönes "
              "Gemüse🥔\n");
  }
}

// _____________________________________________________________________________
TEST(IndexBuilderConfig, validate) {
  IndexBuilderConfig c;
  EXPECT_NO_THROW(c.validate());

  c.kScoringParam_ = -3;
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(), HasSubstr("must be >= 0"));

  c = IndexBuilderConfig{};
  c.bScoringParam_ = -3;
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(), HasSubstr("must be between"));
  c.bScoringParam_ = 1.1;
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(), HasSubstr("must be between"));

  c = IndexBuilderConfig{};
  c.hasWordRestrictPredicates_ = {"<p>"};
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(), HasSubstr("require the option"));
  c.addHasWordTriples_ = true;
  EXPECT_NO_THROW(c.validate());

  c = IndexBuilderConfig{};
  c.numThreads_ = 0;
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(), HasSubstr("must be at least 1"));

  c = IndexBuilderConfig{};
  c.indexRowsPerBlock_ = 0;
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(),
                               HasSubstr("must be between 1 and 3125000"));
  // A negative value on the command line becomes a huge number.
  c.indexRowsPerBlock_ = MAX_INDEX_ROWS_PER_BLOCK + 1;
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(),
                               HasSubstr("must be between 1 and 3125000"));
  c.indexRowsPerBlock_ = 128;
  EXPECT_NO_THROW(c.validate());
  c.indexRowsPerBlock_ = MAX_INDEX_ROWS_PER_BLOCK;
  EXPECT_NO_THROW(c.validate());

  c = IndexBuilderConfig{};
  c.wordsfile_ = "blibb";
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(),
                               HasSubstr("Only specified wordsfile"));
  c.docsfile_ = "blabb";
  EXPECT_NO_THROW(c.validate());
  c.wordsfile_ = "";
  AD_EXPECT_THROW_WITH_MESSAGE(c.validate(),
                               HasSubstr("Only specified docsfile"));

  // The vocabulary types with "holes" cannot be built word by word and hence
  // are rejected, all other types are accepted.
  c = IndexBuilderConfig{};
  for (auto type : ad_utility::VocabularyType::all()) {
    c.vocabType_ = ad_utility::VocabularyType{type};
    if (c.vocabType_.isSupportedForIndexBuilding()) {
      EXPECT_NO_THROW(c.validate());
    } else {
      AD_EXPECT_THROW_WITH_MESSAGE(
          c.validate(), AllOf(HasSubstr("cannot be used for index building"),
                              HasSubstr(c.vocabType_.toString()),
                              HasSubstr("on-disk-compressed")));
    }
  }

  // `Qlever::buildIndex` validates its config, such that the informative error
  // message is also reported when the library API is used directly (and not
  // via `IndexBuilderMain`, which validates the config explicitly).
  c = IndexBuilderConfig{};
  c.vocabType_ = ad_utility::VocabularyType{
      ad_utility::VocabularyType::Enum::InMemoryCompressedWithHoles};
  AD_EXPECT_THROW_WITH_MESSAGE(Qlever::buildIndex(c),
                               HasSubstr("cannot be used for index building"));
}

// _____________________________________________________________________________
// The descriptions from the `EngineConfig` replace the names stored in the
// index files.
TEST(LibQlever, indexAndTextDescription) {
  EngineConfig ec = buildTestEngineConfig("<s> <p> <o> .");
  ec.indexDescription_ = "Some dataset, version 42";
  ec.textDescription_ = "Some text";
  Qlever engine{ec};
  const auto& index = engine.indexAndViewsSnapshot()->index_;
  EXPECT_EQ(index.getKbName(), "Some dataset, version 42");
  EXPECT_EQ(index.getTextName(), "Some text");
}

// _____________________________________________________________________________
TEST(LibQlever, loadIndexWithoutPermutations) {
  EngineConfig ec =
      buildTestEngineConfig("<s> <p> <o>. <s2> <p2> \"literal\".");

  // Load the index with `doNotLoadPermutations` set to true. The options that
  // select the permutations are then ignored, even if they are invalid.
  ec.doNotLoadPermutations_ = true;
  ec.permutations_ = {"garbage"};
  ec.onlyPsoAndPos_ = true;
  Qlever engine{ec};

  // Test that the `setKbName` function silently does nothing, if we have no
  // index.
  EXPECT_NO_THROW(
      engine.indexAndViewsSnapshot()->index_.setKbName("we have no triples!"));

  // Run a query that doesn't need to access permutations (constant expression).
  std::string query = "SELECT (3 + 5 AS ?result) {}";
  auto res = engine.query(query, ad_utility::MediaType::tsv);
  // The result should contain the computed value.
  EXPECT_THAT(res, HasSubstr("8"));

  // Try a query that would need to access permutations and verify it throws.
  std::string queryNeedingPermutations = "SELECT ?s WHERE { ?s <p> <o> }";
  AD_EXPECT_THROW_WITH_MESSAGE(
      engine.query(queryNeedingPermutations, ad_utility::MediaType::tsv),
      HasSubstr("requires the POS permutation to be loaded"));

  // The query planner adds the scans of all permutations if none of them is
  // loaded, so the error message names the missing permutation also for
  // triple patterns for which the PSO and POS permutations are not suitable,
  // and for which the fallback would otherwise be used.
  AD_EXPECT_THROW_WITH_MESSAGE(
      engine.query("SELECT * { <s> ?p ?o }", ad_utility::MediaType::tsv),
      HasSubstr("requires the SPO permutation to be loaded"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      engine.query("SELECT * { ?x ?p ?x }", ad_utility::MediaType::tsv),
      HasSubstr("permutation to be loaded"));

  // The same for `getPermutationPtr`.
  AD_EXPECT_THROW_WITH_MESSAGE(
      engine.indexAndViewsSnapshot()->index_.getImpl().getPermutationPtr(
          Permutation::PSO),
      HasSubstr("requires the PSO permutation to be loaded"));
}

// _____________________________________________________________________________
// Test that `swapIndexAndViews` refuses to swap the index snapshot while the
// named result cache is not empty (its entries are only valid for one specific
// snapshot). Uses `FRIEND_TEST` to reach the otherwise private method.
TEST(LibQlever, swapIndexAndViewsThrowsWithNonEmptyNamedCache) {
  Qlever qlever{buildTestEngineConfig("<s> <p> <o>.")};

  // With an empty named result cache, swapping (here: with the current
  // snapshot) is allowed.
  EXPECT_NO_THROW(qlever.swapIndexAndViews(qlever.indexAndViewsSnapshot()));

  // Pin a named result, so the named result cache is no longer empty.
  qlever.queryAndPinResultWithName("swapPin",
                                   "SELECT ?s ?o WHERE { ?s <p> ?o }");

  // Now swapping the index snapshot must throw.
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.swapIndexAndViews(qlever.indexAndViewsSnapshot()),
      HasSubstr("named result cache is not empty"));
}

// Test that a numeric literal in a query or update has the same value as the
// same literal in the input of the index, which is parsed by the Turtle
// parser. This is a regression test: numeric literals in triple patterns and
// updates were once printed and parsed again, so `1.0` became the integer `1`
// and `3.14159265358979` became `3.14159`.
TEST(LibQlever, numericLiteralsInQueriesMatchTheIndex) {
  // An index with the integers `1` and `42`, the same values as a decimal and
  // as a double, and a decimal with 15 significant digits.
  Qlever qlever{buildTestEngineConfig(
      "<int> <p> 1 . <decimal> <p> 1.0 . <double> <p> 1.0E0 . "
      "<pi> <p> 3.14159265358979 . <fortyTwo> <p> 42 . "
      "<fortyTwoDouble> <p> 4.2E1 .")};
  auto tsv = ad_utility::MediaType::tsv;
  auto subjects = [&qlever, tsv](std::string_view object) {
    return qlever.query(
        absl::StrCat("SELECT ?s { ?s <p> ", object, " } ORDER BY ?s"), tsv);
  };
  // `1.0` and `1.0E0` are both stored as the `double` 1.0.
  EXPECT_EQ(subjects("1"), "?s\n<int>\n");
  EXPECT_EQ(subjects("1.0"), "?s\n<decimal>\n<double>\n");
  EXPECT_EQ(subjects("1.0E0"), "?s\n<decimal>\n<double>\n");
  EXPECT_EQ(subjects("42"), "?s\n<fortyTwo>\n");
  EXPECT_EQ(subjects("4.2E1"), "?s\n<fortyTwoDouble>\n");
  EXPECT_EQ(subjects("3.14159265358979"), "?s\n<pi>\n");
  EXPECT_EQ(subjects("3.14159"), "?s\n");

  // The same for `VALUES`, for an update, and for the value that is inserted.
  EXPECT_EQ(qlever.query(
                "SELECT ?s { VALUES ?o { 1.0 } ?s <p> ?o } ORDER BY ?s", tsv),
            "?s\n<decimal>\n<double>\n");
  ad_utility::testing::applyUpdateToEngine(
      qlever,
      "INSERT DATA { <newDecimal> <p> 1.0 . <newPi> <p> "
      "3.14159265358979 }");
  EXPECT_EQ(subjects("1.0"), "?s\n<decimal>\n<double>\n<newDecimal>\n");
  EXPECT_EQ(subjects("1"), "?s\n<int>\n");
  EXPECT_EQ(subjects("3.14159265358979"), "?s\n<newPi>\n<pi>\n");
}

// Test that a variable that occurs more than once in a triple pattern only
// matches the same term, and not a different term with the same value (like
// `true` and `"1"^^xsd:boolean`). With valid RDF, this can't be tested end to
// end: only the object can be a literal, and for IRIs and blank nodes, `=` and
// `sameTerm` agree. The triples with a literal subject are therefore inserted
// directly as a triple delta.
TEST(LibQlever, repeatedVariableMatchesOnlyTheSameTerm) {
  Qlever qlever{buildTestEngineConfig("<s> <p> <o> . <x> <r> <y> .")};
  auto index = qlever.indexSnapshot();
  auto getId = ad_utility::testing::makeGetId(*index);
  const Id r = getId("<r>");
  const Id defaultGraph = getId(std::string{DEFAULT_GRAPH_IRI});
  std::vector<IdTriple<0>> toInsert{
      IdTriple<0>{{Id::makeFromInt(2), r, Id::makeFromInt(2), defaultGraph}},
      IdTriple<0>{{Id::makeFromBool(true), r, Id::makeBoolFromZeroOrOne(true),
                   defaultGraph}}};
  // `DeltaTriples::insertTriples` requires the triples to be sorted.
  ql::ranges::sort(toInsert);
  qlever.applyTripleDelta(
      blobDiff::TripleDelta{index,
                            LocalVocab{index->getImpl().allocator()},
                            std::move(toInsert),
                            {}});
  auto tsv = ad_utility::MediaType::tsv;
  EXPECT_EQ(qlever.query("SELECT ?x { ?x <r> ?x }", tsv), "?x\n2\n");
  EXPECT_EQ(qlever.query("SELECT ?x ?p { ?x ?p ?x }", tsv), "?x\t?p\n2\t<r>\n");
}

// _____________________________________________________________________________
TEST(LibQlever, disableCaching) {
  EngineConfig ec =
      buildTestEngineConfig("<s> <p> <o>. <s2> <p2> \"literal\".");
  {
    // Load the index with `disableCaching` set to true.
    ec.disableCaching_ = QueryExecutionContext::DisableCaching::True;
    Qlever engine{ec};
    auto plan = engine.parseAndPlanQuery("SELECT ?s WHERE {?x <p> ?o}");
    auto& qec = plan.queryExecutionContext();
    EXPECT_TRUE(qec.disableCaching());
  }
  {
    // Load the index with `disableCaching` set to false.
    ec.disableCaching_ = QueryExecutionContext::DisableCaching::False;
    Qlever engine{ec};
    {
      auto plan = engine.parseAndPlanQuery("SELECT ?s WHERE {?x <p> ?o}");
      auto& qec = plan.queryExecutionContext();
      EXPECT_FALSE(qec.disableCaching());
    }
  }

  {
    // Load the index with `disableCaching` set to `FromRuntimeParameter`
    // (default value)..
    ec.disableCaching_ =
        QueryExecutionContext::DisableCaching::FromRuntimeParameter;
    Qlever engine{ec};
    {
      auto plan = engine.parseAndPlanQuery("SELECT ?s WHERE {?x <p> ?o}");
      auto& qec = plan.queryExecutionContext();
      EXPECT_FALSE(qec.disableCaching());
    }
    // Now after the fact disable the caching for new operations via the runtime
    // parameters:
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::disableCaching_>(true);
    {
      auto plan = engine.parseAndPlanQuery("SELECT ?s WHERE {?x <p> ?o}");
      auto& qec = plan.queryExecutionContext();
      EXPECT_TRUE(qec.disableCaching());
    }
  }
}

// Test that the cache of an engine follows the runtime parameters, and that
// the destructor of the engine removes the actions that bind the parameters to
// it. Without that, changing the parameters after the engine is destroyed
// would access the destroyed engine (which AddressSanitizer reports).
TEST(LibQlever, destructorUnbindsRuntimeParameters) {
  using namespace ad_utility::memory_literals;

  // While the engine lives, its cache follows the parameters.
  {
    Qlever engine{buildTestEngineConfig("<s> <p> <o> .")};
    auto cleanupMaxSize =
        setRuntimeParameterForTest<&RuntimeParameters::cacheMaxSize_>(3_MB);
    auto cleanupMaxSizeSingleEntry = setRuntimeParameterForTest<
        &RuntimeParameters::cacheMaxSizeSingleEntry_>(2_MB);
    EXPECT_EQ(engine.cache().getMaxSize(), 3_MB);
    EXPECT_EQ(engine.cache().getMaxSizeSingleEntry(), 2_MB);
  }

  // After the engine is destroyed, changing the parameters must not touch it
  // (the cleanups restore the default values at the end of the test).
  auto cleanupMaxNumEntries =
      setRuntimeParameterForTest<&RuntimeParameters::cacheMaxNumEntries_>(42);
  auto cleanupMaxSize =
      setRuntimeParameterForTest<&RuntimeParameters::cacheMaxSize_>(4_MB);
  auto cleanupMaxSizeSingleEntry =
      setRuntimeParameterForTest<&RuntimeParameters::cacheMaxSizeSingleEntry_>(
          1_MB);
  auto cleanupMemoryForQueries =
      setRuntimeParameterForTest<&RuntimeParameters::memoryForQueries_>(1_GB);
  auto cleanupThreadSharePercent = setRuntimeParameterForTest<
      &RuntimeParameters::backgroundThreadSharePercent_>(50.0);
}

namespace {
// The memory that `numIds` `Id`s occupy.
ad_utility::MemorySize memoryOfIds(size_t numIds) {
  return ad_utility::MemorySize::bytes(numIds * sizeof(Id));
}
}  // namespace

// Test that the runtime parameter `memory-for-queries` mirrors and controls
// the memory limit of the engine's allocator.
TEST(LibQlever, memoryForQueriesRuntimeParameter) {
  using namespace ad_utility::memory_literals;
  EngineConfig ec = buildTestEngineConfig("<s> <p> <o>.");
  ec.memoryLimit_ = 50_MB;
  Qlever engine{ec};
  // Restore the default state of the parameter for the later tests.
  absl::Cleanup cleanup = [] {
    auto runtimeParameters = globalRuntimeParameters.wlock();
    runtimeParameters->memoryForQueries_.clearOnUpdateAction();
    runtimeParameters->memoryForQueries_.set(DEFAULT_MEM_FOR_QUERIES);
  };

  // Constructing the engine has synced the parameter to the configured limit.
  EXPECT_EQ(getRuntimeParameter<&RuntimeParameters::memoryForQueries_>(),
            50_MB);
  auto initialMemoryLeft = engine.allocator().amountMemoryLeft();
  EXPECT_LE(initialMemoryLeft, 50_MB);

  // Increasing the limit always works.
  setRuntimeParameter<&RuntimeParameters::memoryForQueries_>(100_MB);
  EXPECT_EQ(engine.allocator().amountMemoryLeft(), initialMemoryLeft + 50_MB);

  // Decreasing works as long as the freed part is currently unused, i.e. not
  // below the `Id`s allocated here (plus what the engine itself has
  // allocated).
  Id* chunk = engine.allocator().allocate(4'000'000);
  AD_EXPECT_THROW_WITH_MESSAGE(
      setRuntimeParameter<&RuntimeParameters::memoryForQueries_>(20_MB),
      HasSubstr("Cannot reduce the memory limit"));
  // The rejected decrease left both the parameter and the limit unchanged.
  EXPECT_EQ(getRuntimeParameter<&RuntimeParameters::memoryForQueries_>(),
            100_MB);
  EXPECT_EQ(engine.allocator().amountMemoryLeft(),
            initialMemoryLeft + 50_MB - memoryOfIds(4'000'000));

  engine.allocator().deallocate(chunk, 4'000'000);
  setRuntimeParameter<&RuntimeParameters::memoryForQueries_>(20_MB);
  EXPECT_EQ(engine.allocator().amountMemoryLeft(), initialMemoryLeft - 30_MB);
}

// _____________________________________________________________________________
TEST(LibQlever, externallySpecifiedValues) {
  EngineConfig ec =
      buildTestEngineConfig("<s1> <p> 1 . <s2> <p> 2 . <s3> <p> 3 .");
  // Caching must be disabled for externally specified values.
  ec.disableCaching_ = QueryExecutionContext::DisableCaching::True;
  Qlever engine{ec};

  // Parse a query that uses externally specified values joined with the index.
  // Use both syntaxes, the preferred one, and the deprecated one kept for
  // BMW.
  std::array<std::string, 2> queries = {
      R"(
    SELECT ?x ?o WHERE {
      ?x <p> ?o .
      SERVICE <https://qlever.cs.uni-freiburg.de/external-values/> {
        [] <name> "myValues" .
        [] <variable> ?x .
      }
    } ORDER BY ?x
  )",
      R"(
    SELECT ?x ?o WHERE {
      ?x <p> ?o .
      SERVICE <https://qlever.cs.uni-freiburg.de/external-values-myValues> {
        [] <variable> ?x .
      }
    } ORDER BY ?x
  )"};

  for (const auto& query : queries) {
    auto plan = engine.parseAndPlanQuery(query);
    auto& qet = plan.queryExecutionTree();
    auto& qec = plan.queryExecutionContext();

    // Collect the ExternalValues operations from the tree.
    std::vector<ExternalValues*> externalValues;
    qet.getRootOperation()->getExternalValues(externalValues);
    ASSERT_EQ(externalValues.size(), 1u);
    EXPECT_EQ(externalValues[0]->getName(), "myValues");
    EXPECT_EQ(externalValues[0]->getResultWidth(), 1u);

    // Supply values and execute the query.
    using TC = TripleComponent;
    parsedQuery::SparqlValues newValues;
    newValues._variables = {Variable{"?x"}};
    newValues._values = {{TC::Iri::fromIriref("<s1>")},
                         {TC::Iri::fromIriref("<s3>")}};
    externalValues[0]->updateValues(std::move(newValues));

    auto res = qet.getResult();
    auto i = &Id::makeFromInt;
    auto getId = ad_utility::testing::makeGetId(qec.getIndex());
    // The order of the two columns `?x` and `?o` might not be deterministic.
    auto expected =
        makeIdTableFromVector({{getId("<s1>"), i(1)}, {getId("<s3>"), i(3)}});
    if (qet.getVariableColumn(Variable{"?x"}) != 0) {
      expected.swapColumns(0, 1);
    }
    EXPECT_THAT(res->idTableView(), matchesIdTable(expected));
  }
}

namespace {
// The pieces produced by `setUpRebuild` below: the base name of the "old"
// index, the base name of the freshly "rebuilt" index (in a temporary
// directory), and the in-memory `IndexAndViews` for the rebuilt index. The
// latter is owned via a `shared_ptr` because `IndexAndViews` is neither
// copyable nor movable.
struct RebuildSetup {
  std::string oldBase_;
  std::string rebuiltBase_;
  std::shared_ptr<qlever::Qlever::IndexAndViews> indexAndViews_;
};

// Build an "old" index at `<baseFolder>/index` and a freshly "rebuilt" index at
// `<baseFolder>/rebuild.tmp/index` (a distinct temporary directory), and return
// them for use with `Qlever::moveRebuiltIndexIntoPlace`.
RebuildSetup setUpRebuild(const std::string& baseFolder) {
  ql::filesystem::create_directory(baseFolder);
  std::string oldBase = baseFolder + "/index";
  std::string tmpDir = baseFolder + "/rebuild.tmp";
  ql::filesystem::create_directory(tmpDir);
  std::string rebuiltBase = tmpDir + "/index";

  ad_utility::testing::makeTestIndex(oldBase, "<a> <b> <c> .");
  Index rebuilt = ad_utility::testing::makeTestIndex(
      rebuiltBase, "<a> <b> <c> . <d> <e> <f> .");
  // Remove the input file of the index build (which is not part of the index
  // itself), so that the temporary directory holds nothing but the rebuilt
  // index and can hence be removed once that index has been moved out of it
  // (see `moveRebuiltIndexIntoPlace`, and
  // `moveRebuiltIndexIntoPlaceWithNonRemovableBuildDirectory` for the opposite
  // case).
  ql::filesystem::remove(rebuiltBase + ".ttl");
  auto indexAndViews = std::make_shared<qlever::Qlever::IndexAndViews>(
      std::move(rebuilt), MaterializedViewsManager{rebuiltBase});
  return {std::move(oldBase), std::move(rebuiltBase), std::move(indexAndViews)};
}
}  // namespace

// _____________________________________________________________________________
// `Qlever::moveRebuiltIndexIntoPlace` performs the on-disk swap (which is
// tested in detail in `test/index/IndexSwapTest.cpp`) and then re-anchors the
// path-derived in-memory state of the new index to its final base name. Only
// the latter is tested here.
TEST(Qlever, moveRebuiltIndexIntoPlace) {
  // The re-anchoring of the filenames for the persisted updates only happens
  // for an index that persists its updates, so run the test for both cases.
  for (bool persistUpdates : {false, true}) {
    std::string baseFolder =
        absl::StrCat(gtestCurrentTestName(), persistUpdates);
    absl::Cleanup removeFiles{
        [&baseFolder] { ql::filesystem::remove_all(baseFolder); }};
    auto setup = setUpRebuild(baseFolder);
    auto& index = setup.indexAndViews_->index_;

    if (persistUpdates) {
      index.getImpl().setFilenamesForPersistentUpdates(false);
    }
    ASSERT_EQ(index.deltaTriplesManager().persists(), persistUpdates);
    ASSERT_EQ(index.getOnDiskBase(), setup.rebuiltBase_);

    std::string newBase = baseFolder + "/index";
    qlever::IndexSwapConfig config{setup.oldBase_, setup.rebuiltBase_,
                                   baseFolder + "/previous/index", newBase};
    qlever::Qlever::moveRebuiltIndexIntoPlace(*setup.indexAndViews_, config);

    // The on-disk swap happened, and the in-memory state of the new index was
    // re-anchored to the final base name, with its persistence of updates
    // unchanged.
    EXPECT_TRUE(ql::filesystem::exists(newBase + CONFIGURATION_FILE));
    EXPECT_EQ(index.getOnDiskBase(), newBase);
    EXPECT_EQ(index.deltaTriplesManager().persists(), persistUpdates);
  }
}

// _____________________________________________________________________________
// Test `parseQuery` + `planQuery` + `PlannedQuery::cloneQetInPlace`, which
// together make it possible to plan a query once and then execute it
// repeatedly with varying values: copying the resulting `PlannedQuery` shares
// its `QueryExecutionTree`, and `cloneQetInPlace` gives the copy a tree of its
// own, which can then be modified without affecting the original.
TEST(LibQlever, planQueryOfParsedQueryAndCloneQetInPlace) {
  EngineConfig ec =
      buildTestEngineConfig("<s1> <p> 1 . <s2> <p> 2 . <s3> <p> 3 .");
  // Caching must be disabled for externally specified values.
  ec.disableCaching_ = QueryExecutionContext::DisableCaching::True;
  Qlever engine{ec};

  std::string query = R"(
    SELECT ?x ?o WHERE {
      ?x <p> ?o .
      SERVICE <https://qlever.cs.uni-freiburg.de/external-values/> {
        [] <name> "myValues" .
        [] <variable> ?x .
      }
    } ORDER BY ?o
  )";

  // Parsing is instance-independent, planning is not, so the same
  // `ParsedQuery` can be planned more than once.
  // `parseQuery` returns the `ParsedQuery` together with the
  // `QueryExecutionContext` it was parsed against, and `planQuery` plans it
  // against exactly that context.
  ParsedQueryAndContext parsedQuery = engine.parseQuery(query);
  EXPECT_EQ(&parsedQuery.queryExecutionContext(),
            parsedQuery.sharedQueryExecutionContext().get());
  PlannedQuery plan = engine.planQuery(parsedQuery);
  EXPECT_EQ(&plan.queryExecutionContext(),
            &parsedQuery.queryExecutionContext());

  // Inject `iris` into the single `ExternalValues` placeholder of `plan`,
  // execute it, and return the objects that it yields (ordered by `?o`).
  auto runWith = [](PlannedQuery& plan, const std::vector<std::string>& iris) {
    std::vector<ExternalValues*> values;
    plan.queryExecutionTree().getRootOperation()->getExternalValues(values);
    AD_CONTRACT_CHECK(values.size() == 1);
    parsedQuery::SparqlValues newValues;
    newValues._variables = {Variable{"?x"}};
    for (const auto& iri : iris) {
      newValues._values.push_back({TripleComponent::Iri::fromIriref(iri)});
    }
    values.at(0)->updateValues(std::move(newValues));

    const auto& qet = plan.queryExecutionTree();
    auto result = qet.getResult();
    auto objectColumn = qet.getVariableColumn(Variable{"?o"});
    std::vector<int64_t> objects;
    for (size_t i = 0; i < result->idTableView().numRows(); ++i) {
      objects.push_back(result->idTableView()(i, objectColumn).getInt());
    }
    return objects;
  };

  // A copy of a `PlannedQuery` shares the `QueryExecutionTree`, so modifying
  // the copy would also modify `plan`.
  PlannedQuery firstCopy = plan;
  EXPECT_EQ(&firstCopy.queryExecutionTree(), &plan.queryExecutionTree());

  // `cloneQetInPlace` gives the copy its own tree, while the
  // `QueryExecutionContext` stays shared.
  firstCopy.cloneQetInPlace();
  EXPECT_NE(&firstCopy.queryExecutionTree(), &plan.queryExecutionTree());
  EXPECT_EQ(&firstCopy.queryExecutionContext(), &plan.queryExecutionContext());

  PlannedQuery secondCopy = plan;
  secondCopy.cloneQetInPlace();
  EXPECT_NE(&secondCopy.queryExecutionTree(), &firstCopy.queryExecutionTree());

  // The two copies can be given different values and executed independently.
  EXPECT_THAT(runWith(firstCopy, {"<s1>", "<s3>"}), ElementsAre(1, 3));
  EXPECT_THAT(runWith(secondCopy, {"<s2>"}), ElementsAre(2));

  // `firstCopy` still has its own tree, so it can be given new values again,
  // without `secondCopy` interfering.
  EXPECT_THAT(runWith(firstCopy, {"<s1>", "<s2>"}), ElementsAre(1, 2));
  EXPECT_THAT(runWith(secondCopy, {"<s3>"}), ElementsAre(3));
}

// _____________________________________________________________________________
// Test that `parseAndPlanQuery` is exactly `parseQuery` followed by
// `planQuery`, and that all the arguments of the former reach the two halves.
TEST(LibQlever, parseAndPlanQueryIsParseThenPlan) {
  Qlever engine{buildTestEngineConfig("<s> <p> <o> . <s2> <p> <o2> .")};

  std::string query = "SELECT ?s WHERE { ?s <p> ?o }";

  // Both paths produce the same result.
  auto viaCombined =
      engine.query(engine.parseAndPlanQuery(query), ad_utility::MediaType::tsv);
  auto viaSplit = engine.query(engine.planQuery(engine.parseQuery(query)),
                               ad_utility::MediaType::tsv);
  EXPECT_EQ(viaCombined, viaSplit);
  EXPECT_EQ(viaCombined, "?s\n<s>\n<s2>\n");

  // `requestTimer` reaches the query planner through `planQuery` and ends up in
  // the runtime information, just as it does via `parseAndPlanQuery`.
  ad_utility::Timer requestTimer{ad_utility::Timer::Started};
  auto plan = engine.planQuery(engine.parseQuery(query), requestTimer);
  EXPECT_GT(plan.queryExecutionTree()
                .getRootOperation()
                ->getQueryPlanningInfo()
                .timeQueryPlanning.count(),
            -1);
  // The information about how the query was planned ends up there as well, one
  // entry for the single connected component of the query.
  const auto& queryPlanning = plan.queryExecutionTree()
                                  .getRootOperation()
                                  ->getQueryPlanningInfo()
                                  .queryPlanning;
  ASSERT_EQ(queryPlanning.size(), 1u);
  EXPECT_EQ(queryPlanning[0].numNodes_, 1u);

  // The cancellation handle that is passed to `parseQuery` (or
  // `bindParsedQuery`) is stored in the `QueryExecutionContext` of the query,
  // where all its operations (including the ones that are only created during
  // the execution) get it from.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto parseWithHandle = [&engine, &query](auto cancellationHandle) {
    return engine.parseQuery(query, {}, ad_utility::noop, false, false,
                             std::move(cancellationHandle));
  };
  auto planWithHandle = engine.planQuery(parseWithHandle(handle));
  EXPECT_EQ(planWithHandle.queryExecutionContext().cancellationHandle(),
            handle);
  EXPECT_EQ(planWithHandle.queryExecutionTree()
                .getRootOperation()
                ->cancellationHandle(),
            handle);
  EXPECT_EQ(engine
                .bindParsedQuery(planWithHandle.parsedQuery(), ad_utility::noop,
                                 false, false, handle)
                .queryExecutionContext()
                .cancellationHandle(),
            handle);

  // A cancellation handle that is already cancelled makes planning fail, which
  // shows that the handle reaches the query planner as well.
  auto cancelledHandle = std::make_shared<ad_utility::CancellationHandle<>>();
  cancelledHandle->cancel(ad_utility::CancellationState::MANUAL);
  AD_EXPECT_THROW_WITH_MESSAGE(
      engine.planQuery(parseWithHandle(cancelledHandle)),
      HasSubstr("manually cancelled"));
}

// _____________________________________________________________________________
// Test `bindParsedQuery`: a query that was parsed once can be planned on a
// second `Qlever` instance, as long as that instance has an equivalent
// `EncodedIriManager` (see the note on reusing a parsed query in `parseQuery`).
TEST(LibQlever, bindParsedQueryReusesAParsedQuery) {
  // Two indexes over the same data and with the same configuration, so their
  // `EncodedIriManager`s are equivalent.
  std::string_view turtle = "<s> <p> <o> . <s2> <p> <o2> .";
  Qlever first{buildTestEngineConfig(turtle, std::nullopt, ".first")};
  Qlever second{buildTestEngineConfig(turtle, std::nullopt, ".second")};

  std::string query = "SELECT ?s WHERE { ?s <p> ?o }";
  std::string expected = "?s\n<s>\n<s2>\n";

  // Parse once on `first`, then plan on both instances.
  ParsedQueryAndContext parsedOnFirst = first.parseQuery(query);
  EXPECT_EQ(
      first.query(first.planQuery(parsedOnFirst), ad_utility::MediaType::tsv),
      expected);

  // `bindParsedQuery` pairs the parsed query with a context of `second`, so the
  // parsing is not repeated. The context of the plan is one of `second`, not
  // the one the query was parsed with.
  ParsedQueryAndContext boundToSecond =
      second.bindParsedQuery(parsedOnFirst.parsedQuery());
  EXPECT_NE(&boundToSecond.queryExecutionContext(),
            &parsedOnFirst.queryExecutionContext());
  PlannedQuery planOnSecond = second.planQuery(boundToSecond);
  EXPECT_EQ(&planOnSecond.queryExecutionContext(),
            &boundToSecond.queryExecutionContext());
  EXPECT_EQ(second.query(planOnSecond, ad_utility::MediaType::tsv), expected);
}

// Test that a `ParsedQuery` can still be copied, planned on another instance,
// and destroyed after the `Qlever` instance that parsed it was destroyed. This
// is the pattern of a store of parsed queries that is shared by several
// instances, which are destroyed and recreated over time.
TEST(LibQlever, parsedQueryOutlivesTheInstanceThatParsedIt) {
  // The same data for all instances, so that their `EncodedIriManager`s are
  // equivalent, and a query with several non-empty containers (a `VALUES`
  // clause, a `FILTER`, and an `ORDER BY`).
  std::string_view turtle = "<s> <p> <o> . <s2> <p> <o2> .";
  // NOTE: The constant in the `FILTER` is contained in the vocabularies of all
  // the instances. A constant that is not would currently be resolved only once
  // (to a `LocalVocabEntry` of the first instance) and then reused for all the
  // instances. This is fixed separately, by cloning the expressions of a query
  // for each planning run.
  std::string query =
      "SELECT ?s WHERE { ?s <p> ?o . VALUES ?o { <o> <o2> } "
      "FILTER(?s != <p>) } ORDER BY ?s";
  std::string expected = "?s\n<s>\n<s2>\n";

  // Parse the query on `first`, store it, and destroy `first`.
  auto first = std::make_unique<Qlever>(
      buildTestEngineConfig(turtle, std::nullopt, ".first"));
  std::optional<ParsedQuery> stored = first->parseQuery(query).parsedQuery();
  first.reset();

  // A copy of the stored query can be planned and executed on a new instance
  // (several instances, so that the memory of `first` is reused).
  for (size_t i = 0; i < 3; ++i) {
    Qlever second{buildTestEngineConfig(turtle, std::nullopt,
                                        absl::StrCat(".second", i))};
    ParsedQuery copy = stored.value();
    EXPECT_EQ(
        second.query(second.planQuery(second.bindParsedQuery(std::move(copy))),
                     ad_utility::MediaType::tsv),
        expected);
  }

  // The stored query can be destroyed when no instance exists anymore.
  stored.reset();
}

// Test that the memory limit of an instance, which is shared with the
// `ParsedQuery`s from its `parseQuery`, can outlive the instance. An allocation
// that would exceed the limit evicts results from the cache of the instance
// while the instance exists, and must not touch the cache anymore once the
// instance is destroyed.
TEST(LibQlever, memoryLimitOfAParsedQueryOutlivesTheInstance) {
  // An instance with a small memory limit and a result in its cache.
  auto config = buildTestEngineConfig("<s> <p> <o> . <s2> <p> <o2> .");
  config.memoryLimit_ = ad_utility::MemorySize::megabytes(10);
  // The engine sets `memory-for-queries` to its memory limit.
  auto restoreMemoryForQueries = restoreRuntimeParameterOnScopeExit<
      &RuntimeParameters::memoryForQueries_>();
  auto engine = std::make_unique<Qlever>(config);
  std::string query = "SELECT ?s WHERE { ?s <p> ?o }";
  engine->query(engine->planQuery(engine->parseQuery(query)),
                ad_utility::MediaType::tsv);
  ASSERT_GT(engine->cache().numNonPinnedEntries(), 0U);

  // An allocator of a `ParsedQuery` from the instance, and an amount of memory
  // that exceeds the limit.
  ParsedQuery stored = engine->parseQuery(query).parsedQuery();
  qlever::Allocator<char> allocator{stored._havingClauses.get_allocator()};
  auto tooMuch = ad_utility::MemorySize::megabytes(20).getBytes();

  // While the instance exists, the allocation evicts the results from its
  // cache, but still exceeds the limit.
  EXPECT_ANY_THROW(allocator.allocate(tooMuch));
  EXPECT_EQ(engine->cache().numNonPinnedEntries(), 0U);

  // After the instance is destroyed, the limit still holds, but the allocation
  // doesn't access the destroyed cache.
  engine.reset();
  EXPECT_ANY_THROW(allocator.allocate(tooMuch));
  auto* memory = allocator.allocate(1000);
  allocator.deallocate(memory, 1000);
}

// Test that `bindParsedQuery` rejects a query that was parsed for an index that
// encodes different IRIs directly in an `Id`, because these `Id`s would be
// misinterpreted.
TEST(LibQlever, bindParsedQueryChecksTheEncodedIris) {
  // An instance whose index encodes no IRIs, and two instances whose index
  // encodes the IRIs with the prefix `http://example.org/`.
  std::string turtle = "<http://example.org/1> <p> <o> .";
  Qlever withoutEncoding{
      buildTestEngineConfig(turtle, std::nullopt, ".withoutEncoding")};
  auto configWithEncoding = buildTestEngineConfig(
      turtle, std::nullopt, ".withEncoding", {"http://example.org/"});
  Qlever withEncoding{configWithEncoding};
  Qlever withEncoding2{configWithEncoding};

  // A query that was parsed for one of the indexes is rejected by the other
  // one.
  std::string query = "SELECT ?p WHERE { <http://example.org/1> ?p ?o }";
  auto matcher = HasSubstr("encodes different IRIs directly in an `Id`");
  ParsedQuery parsedWithEncoding = withEncoding.parseQuery(query).parsedQuery();
  AD_EXPECT_THROW_WITH_MESSAGE(
      withoutEncoding.bindParsedQuery(parsedWithEncoding), matcher);
  AD_EXPECT_THROW_WITH_MESSAGE(
      withEncoding.bindParsedQuery(
          withoutEncoding.parseQuery(query).parsedQuery()),
      matcher);

  // An instance with the same encoding accepts the query.
  EXPECT_EQ(
      withEncoding2.query(withEncoding2.planQuery(withEncoding2.bindParsedQuery(
                              parsedWithEncoding)),
                          ad_utility::MediaType::tsv),
      "?p\n<p>\n");

  // A query that doesn't know its `EncodedIriManager` is rejected.
  ParsedQuery withoutManager = parsedWithEncoding;
  withoutManager.encodedIriManager_.reset();
  AD_EXPECT_THROW_WITH_MESSAGE(
      withEncoding.bindParsedQuery(std::move(withoutManager)),
      HasSubstr("doesn't know the `EncodedIriManager`"));
}

// _____________________________________________________________________________
// Test the trivial getters of `ParsedQueryAndContext`, both the `const` and the
// non-`const` overloads. All of them refer to the same objects.
TEST(LibQlever, parsedQueryAndContextGetters) {
  Qlever engine{buildTestEngineConfig("<s> <p> <o> .")};

  std::string query = "SELECT ?s WHERE { ?s <p> ?o }";
  ParsedQueryAndContext parsedQuery = engine.parseQuery(query);
  const ParsedQueryAndContext& constParsedQuery = parsedQuery;

  // The non-`const` and the `const` getter yield the same `ParsedQuery`, which
  // is the one that was parsed from `query`.
  EXPECT_EQ(&parsedQuery.parsedQuery(), &constParsedQuery.parsedQuery());
  EXPECT_EQ(constParsedQuery.parsedQuery()._originalString, query);
  EXPECT_TRUE(constParsedQuery.parsedQuery().hasSelectClause());

  // The same holds for the `QueryExecutionContext`, which is also the one that
  // the (only `const`) getter for the `shared_ptr` yields.
  EXPECT_EQ(&parsedQuery.queryExecutionContext(),
            &constParsedQuery.queryExecutionContext());
  EXPECT_EQ(constParsedQuery.sharedQueryExecutionContext().get(),
            &constParsedQuery.queryExecutionContext());
}

// _____________________________________________________________________________
// Test `Qlever::clearCache`, and trivially the `const` getter for the named
// result cache.
TEST(LibQlever, clearCache) {
  Qlever engine{buildTestEngineConfig("<s> <p> <o> . <s2> <p> <o2> .")};

  // The cache starts out empty.
  ASSERT_EQ(engine.cache().numPinnedEntries(), 0U);
  ASSERT_EQ(engine.cache().numNonPinnedEntries(), 0U);

  // Run a query with `pinResult`, so that its result is stored in the cache as
  // a pinned entry.
  PlannedQuery plan = engine.planQuery(engine.parseQuery(
      "SELECT ?s WHERE { ?s <p> ?o }", {}, ad_utility::noop, false, true));
  EXPECT_EQ(engine.query(plan, ad_utility::MediaType::tsv), "?s\n<s>\n<s2>\n");
  EXPECT_GT(engine.cache().numPinnedEntries(), 0U);

  // `clearCache` clears the pinned as well as the unpinned entries.
  engine.clearCache();
  EXPECT_EQ(engine.cache().numPinnedEntries(), 0U);
  EXPECT_EQ(engine.cache().numNonPinnedEntries(), 0U);

  // The named result cache is a separate cache, and its `const` getter yields
  // the same cache as the non-`const` one.
  const Qlever& constEngine = engine;
  EXPECT_EQ(&constEngine.namedResultCache(), &engine.namedResultCache());
}

// _____________________________________________________________________________
// Test that `Qlever::applyUpdate` is directly usable through `Qlever`,
// independent of the HTTP `Server` layer (which only wraps this in
// thread/timer/response-formatting concerns, see `Server::processUpdate`).
TEST(LibQlever, applyUpdate) {
  // Never persist updates to disk in this test (would leave files behind
  // after the test, and pollute a re-run of the same test that reuses the
  // same on-disk base name).
  auto config = buildTestEngineConfig("<s> <p> <o> .");
  config.persistUpdates_ = false;
  Qlever engine{config};

  // Populate the cache with a pinned query result, so that clearing the
  // cache as a side effect of `applyUpdate` is actually observable below.
  PlannedQuery plan = engine.planQuery(engine.parseQuery(
      "SELECT ?s WHERE { ?s <p> ?o }", {}, ad_utility::noop, false, true));
  engine.query(plan, ad_utility::MediaType::tsv);
  ASSERT_GT(engine.cache().numPinnedEntries(), 0U);

  // `Qlever::parseQuery`/`parseAndPlanQuery` only accept SPARQL queries, not
  // updates (see `SparqlParser::parseQuery` vs. `parseUpdate`), so an update
  // has to be parsed separately and then planned via `bindParsedQuery`.
  ad_utility::BlankNodeManager bnm;
  auto parsedUpdates = SparqlParser::parseUpdate(
      &bnm, ad_utility::testing::encodedIriManager(), engine.allocator(),
      "INSERT DATA { <a> <b> <c> }");
  ASSERT_THAT(parsedUpdates, SizeIs(1));
  auto plannedUpdate =
      engine.planQuery(engine.bindParsedQuery(std::move(parsedUpdates[0])));
  ASSERT_TRUE(plannedUpdate.parsedQuery().hasUpdateClause());

  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  // NOTE: This takes a fresh index snapshot, independent of the one
  // `plannedUpdate` was planned against a few lines above. In general this
  // is not thread-safe: if a concurrent index rebuild swapped in a new
  // `IndexAndViews` between the two calls, `deltaTriples` here would belong
  // to a different `Index` than the one `plannedUpdate` was planned
  // against, violating `applyUpdate`'s precondition. This test gets away
  // with it because it is single-threaded and nothing swaps the index in
  // between. `PlannedQuery`/`QueryExecutionContext` currently don't expose
  // a way to get back the exact snapshot a query was planned against (only
  // a `const Index&`), so there is no easy way to avoid the second
  // snapshot here yet. A future API that threads the `IndexAndViews`
  // snapshot explicitly through parsing/planning/execution would close
  // this gap, but that is a larger redesign, out of scope for now.
  auto snapshot = engine.indexAndViewsSnapshot();
  UpdateMetadata updateMetadata =
      snapshot->index_.deltaTriplesManager().modify<UpdateMetadata>(
          [&](DeltaTriples& deltaTriples) {
            return engine.applyUpdate(plannedUpdate, handle, deltaTriples);
          });

  EXPECT_THAT(updateMetadata.countBefore_,
              Optional(Eq(DeltaTriplesCount{0, 0})));
  EXPECT_THAT(updateMetadata.countAfter_,
              Optional(Eq(DeltaTriplesCount{1, 0})));

  // The query result cache is invalidated as a side effect of `applyUpdate`.
  EXPECT_EQ(engine.cache().numPinnedEntries(), 0U);
  EXPECT_EQ(engine.cache().numNonPinnedEntries(), 0U);
}

// `applyUpdateToEngine` (used below) is defined in `QleverTestHelpers.h`; see
// the comment there for why the update has to be parsed separately and for
// the thread-safety caveat of taking the snapshot only here.
using ad_utility::testing::applyUpdateToEngine;

// _____________________________________________________________________________
// Direct counterpart to `ServerTest.clearDeltaTriples`: populate the delta
// triples via `applyUpdate` and clear them directly through `Qlever`,
// independent of the HTTP `Server` layer.
TEST(LibQlever, clearDeltaTriples) {
  auto config = buildTestEngineConfig("<s> <p> <o> .");
  config.persistUpdates_ = false;
  Qlever engine{config};

  auto metadata = applyUpdateToEngine(engine, "INSERT DATA { <a> <b> <c> }");
  EXPECT_THAT(metadata.countAfter_, Optional(Eq(DeltaTriplesCount{1, 0})));

  auto runQuery = [&engine]() {
    return engine.query(
        engine.planQuery(engine.parseQuery("SELECT ?s WHERE { ?s <b> ?o }")),
        ad_utility::MediaType::tsv);
  };
  // The result of this query is cached.
  EXPECT_EQ(runQuery(), "?s\n<a>\n");
  ASSERT_GT(engine.cache().numNonPinnedEntries(), 0U);

  EXPECT_THAT(engine.clearDeltaTriples(), Eq(DeltaTriplesCount{0, 0}));

  // The cached result from before the clear must not be reused.
  EXPECT_EQ(runQuery(), "?s\n");
}

// _____________________________________________________________________________
// Direct counterpart to `ServerTest.vacuumDeltaTriples`: insert a triple that
// is already in the index (a redundant insertion that `vacuum` removes) and
// vacuum directly through `Qlever`, independent of the HTTP `Server` layer.
TEST(LibQlever, vacuumDeltaTriples) {
  auto config = buildTestEngineConfig("<a> <b> <c> .");
  config.persistUpdates_ = false;
  Qlever engine{config};

  // Without this, the single block of the (tiny) test index doesn't meet the
  // minimum size for `vacuum` to process it.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::vacuumMinimumBlockSize_>(
          size_t{0});

  auto metadata = applyUpdateToEngine(engine, "INSERT DATA { <a> <b> <c> }");
  EXPECT_THAT(metadata.countAfter_, Optional(Eq(DeltaTriplesCount{1, 0})));

  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto stats = engine.vacuumDeltaTriples(handle);
  EXPECT_EQ(stats["external"]["insertionsRemoved"], 1);
  EXPECT_THAT(engine.indexAndViewsSnapshot()
                  ->index_.deltaTriplesManager()
                  .getCurrentLocatedTriplesSharedState()
                  ->counts_,
              Optional(Eq(DeltaTriplesCount{0, 0})));
}

// _____________________________________________________________________________
// The non-`const` getter for the allocator yields a mutable reference to the
// allocator of the engine, so that memory allocated through it counts towards
// the engine's memory limit, which the `const` getter observes.
TEST(LibQlever, allocatorGetter) {
  Qlever engine{buildTestEngineConfig("<s> <p> <o> .")};
  const Qlever& constEngine = engine;
  ASSERT_EQ(&engine.allocator(), &constEngine.allocator());

  auto& allocator = engine.allocator();
  const auto memoryLeftBefore = constEngine.allocator().amountMemoryLeft();
  constexpr size_t numIds = 16;
  Id* ptr = allocator.allocate(numIds);
  EXPECT_EQ(constEngine.allocator().amountMemoryLeft(),
            memoryLeftBefore - memoryOfIds(numIds));
  allocator.deallocate(ptr, numIds);
  EXPECT_EQ(constEngine.allocator().amountMemoryLeft(), memoryLeftBefore);
}

// Test the constructor with a caller-provided allocator: the engine uses it
// as-is (the memory limit from the config is not applied), and can answer
// queries.
TEST(LibQlever, callerProvidedAllocator) {
  using namespace ad_utility::memory_literals;
  EngineConfig ec = buildTestEngineConfig("<s> <p> <o> .");
  ec.memoryLimit_ = 50_MB;
  auto allocator = ad_utility::makeAllocatorWithLimit<Id>(1_GB);
  Qlever engine{ec, false, allocator};
  EXPECT_GT(engine.allocator().amountMemoryLeft(), 50_MB);

  // The engine allocates from the caller's allocator.
  const auto memoryLeftBefore = allocator.amountMemoryLeft();
  constexpr size_t numIds = 16;
  Id* ptr = engine.allocator().allocate(numIds);
  EXPECT_EQ(allocator.amountMemoryLeft(),
            memoryLeftBefore - memoryOfIds(numIds));
  engine.allocator().deallocate(ptr, numIds);

  EXPECT_EQ(
      engine.query("SELECT ?o { <s> <p> ?o }", ad_utility::MediaType::tsv),
      "?o\n<o>\n");
}

// _____________________________________________________________________________
// The `clearOnAllocation` hook that `Qlever` installs in its allocator (see the
// constructor in `Qlever.cpp`) evicts entries from the query result cache when
// an allocation would otherwise exceed the memory limit.
TEST(LibQlever, allocatorMakesRoomByClearingTheCache) {
  EngineConfig config = buildTestEngineConfig("<s> <p> <o> . <s2> <p> <o2> .");
  config.memoryLimit_ = ad_utility::MemorySize::megabytes(1);
  // The engine sets `memory-for-queries` to its memory limit.
  auto restoreMemoryForQueries = restoreRuntimeParameterOnScopeExit<
      &RuntimeParameters::memoryForQueries_>();
  Qlever engine{config};

  // Run a query, the result of which is then stored in the cache as an unpinned
  // entry. The memory of that result is held by the engine's allocator.
  EXPECT_EQ(
      engine.query("SELECT ?s WHERE { ?s <p> ?o }", ad_utility::MediaType::tsv),
      "?s\n<s>\n<s2>\n");
  ASSERT_GT(engine.cache().numNonPinnedEntries(), 0U);

  // Request slightly more memory than is left. This exceeds the limit, so the
  // hook is called, which makes room by evicting the cache entry, after which
  // the allocation succeeds.
  auto& allocator = engine.allocator();
  const size_t numIds =
      allocator.amountMemoryLeft().getBytes() / sizeof(Id) + 1;
  Id* ptr = allocator.allocate(numIds);
  EXPECT_EQ(engine.cache().numNonPinnedEntries(), 0U);
  allocator.deallocate(ptr, numIds);
}

// _____________________________________________________________________________
// `Qlever::makeIndexRebuildConfig` is a thin wrapper around
// `qlever::makeIndexSwapConfig` (which is tested in detail in
// `test/index/IndexSwapTest.cpp`): it takes the base name of the current index
// from the `Index` and fills in the naming scheme of `qlever-server`'s index
// rebuild. Only that is tested here. The test runs in a fresh working
// directory, because the default directories are created relative to the
// directory of the current index.
TEST(Qlever, makeIndexRebuildConfig) {
  auto cleanup = ad_utility::testing::useFreshWorkingDirectory();
  Index index = ad_utility::testing::makeTestIndex("index", "<a> <b> <c> .");
  auto makeConfig = [&index](
                        std::optional<std::string> rebuildTmpDir,
                        std::optional<std::string> rebuildPreviousIndexDir) {
    return Qlever::makeIndexRebuildConfig(index, std::move(rebuildTmpDir),
                                          std::move(rebuildPreviousIndexDir));
  };

  // The base name of the current index is where the old index is taken from
  // and where the new index has to end up, the new index is staged in
  // `rebuild.<current datetime>.tmp`, and the old index is retired to
  // `previous.<datetime of the build of the current index>`.
  auto config = makeConfig(std::nullopt, std::nullopt);
  EXPECT_EQ(config.oldIndexSource(), index.getOnDiskBase());
  EXPECT_EQ(config.newIndexTarget(), index.getOnDiskBase());
  EXPECT_THAT(config.newIndexSource(),
              AllOf(StartsWith("rebuild."), EndsWith(".tmp/index")));
  EXPECT_EQ(
      config.oldIndexTarget(),
      absl::StrCat("previous.", index.getImpl().dateOfIndexBuild(), "/index"));

  // The two directories can also be given explicitly, in which case the file
  // name of the current index is used inside them.
  EXPECT_EQ(makeConfig("tmpForRebuild", "oldIndex").newIndexSource(),
            "tmpForRebuild/index");
  EXPECT_EQ(makeConfig("tmpForRebuild", "oldIndex").oldIndexTarget(),
            "oldIndex/index");

  // If the default directory for the old index and all of its uniquified
  // variants are taken, the error message points at the command parameter with
  // which the directory can be chosen explicitly.
  std::string defaultPreviousDir =
      absl::StrCat("previous.", index.getImpl().dateOfIndexBuild());
  ql::filesystem::create_directory(defaultPreviousDir);
  ad_utility::makeOfstream(defaultPreviousDir + "/index.meta-data.json")
      << "occupied";
  for (size_t i = 1; i <= 99; ++i) {
    ql::filesystem::create_directory(absl::StrCat(defaultPreviousDir, ".", i));
  }
  AD_EXPECT_THROW_WITH_MESSAGE(makeConfig(std::nullopt, std::nullopt),
                               AllOf(HasSubstr("all already exist"),
                                     HasSubstr("rebuild-previous-index-dir")));
}

// _____________________________________________________________________________
// A `PlannedQuery` always needs an actual `QueryExecutionTree`, as all of its
// accessors dereference it.
TEST(LibQlever, plannedQueryRequiresQueryExecutionTree) {
  auto* qec = ad_utility::testing::getQec();
  ParsedQuery parsedQuery =
      SparqlParser::parseQuery(&qec->getIndex().encodedIriManager(),
                               qec->getAllocator(), "SELECT * { ?s ?p ?o }");
  AD_EXPECT_THROW_WITH_MESSAGE(
      PlannedQuery(std::move(parsedQuery), nullptr, *qec),
      HasSubstr("Assertion `queryExecutionTree_ != nullptr` failed."));
}

// Test that a `Qlever` instance with `EngineConfig::compressedBlobFilename_`
// set is populated from that blob file instead of from the on-disk index, and
// that it rejects the options and operations that it does not support.
TEST(LibQlever, loadFromCompressedBlobFile) {
  std::string filename = gtestCurrentTestName() + ".blob";
  ad_utility::testing::writeTestBlobFile(filename);
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };

  // The index basename deliberately does not exist, to verify that nothing is
  // loaded from disk.
  EngineConfig config;
  config.baseName_ = "nonExistingIndexBasename";
  config.compressedBlobFilename_ = filename;

  // `persistUpdates_` is true by default, but not supported for a blob.
  AD_EXPECT_THROW_WITH_MESSAGE(
      Qlever{config},
      HasSubstr("(`persistUpdates_`, which is true by default, or "
                "`--persist-updates`)"));
  config.persistUpdates_ = false;

  // The other unsupported options.
  auto expectUnsupported = [&config](auto setOption, std::string_view option,
                                     ad_utility::source_location l =
                                         AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto invalidConfig = config;
    setOption(invalidConfig);
    AD_EXPECT_THROW_WITH_MESSAGE(
        Qlever{invalidConfig},
        AllOf(HasSubstr("loaded from a blob"), HasSubstr(option)));
  };
  expectUnsupported([](EngineConfig& c) { c.loadTextIndex_ = true; },
                    "`loadTextIndex_`");
  expectUnsupported(
      [](EngineConfig& c) {
        c.rebuildIndexStrategy_ =
            RebuildIndexStrategy::parse("automatic:1:2:0.5");
      },
      "`rebuildIndexStrategy_`");
  expectUnsupported(
      [](EngineConfig& c) { c.preloadMaterializedViews_ = {"someView"}; },
      "`preloadMaterializedViews_`");

  // The index description is applied also for an index loaded from a blob.
  config.indexDescription_ = "blob index";
  Qlever qlever{config};
  EXPECT_TRUE(qlever.isLoadedFromBlob());
  EXPECT_EQ(qlever.query(std::string{ad_utility::testing::testBlobFileQuery},
                         ad_utility::MediaType::tsv),
            ad_utility::testing::testBlobFileQueryResult);
  EXPECT_EQ(qlever.indexAndViewsSnapshot()->index_.getKbName(), "blob index");

  // A query that needs a permutation fails with a readable message (the
  // permutations of such an instance are never loaded).
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.query("SELECT * { ?s <p> ?o }", ad_utility::MediaType::tsv),
      AllOf(HasSubstr("This query requires the permutation"),
            HasSubstr("which was not loaded")));

  // Updates, materialized views, and index rebuilds are not supported.
  AD_EXPECT_THROW_WITH_MESSAGE(
      ad_utility::testing::applyUpdateToEngine(qlever,
                                               "INSERT DATA { <a> <b> <c> }"),
      HasSubstr("An update is not supported for an index that is loaded from "
                "a blob"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.vacuumDeltaTriples(
          std::make_shared<ad_utility::CancellationHandle<>>()),
      HasSubstr("Vacuuming the delta triples is not supported"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.applyTripleDelta(blobDiff::TripleDelta{
          qlever.indexSnapshot(),
          LocalVocab{qlever.indexSnapshot()->getImpl().allocator()},
          {},
          {}}),
      HasSubstr("Applying a triple delta is not supported"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.writeMaterializedView("someView", "SELECT * { ?s ?p ?o }"),
      HasSubstr("Writing a materialized view is not supported"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.loadMaterializedView("someView"),
      HasSubstr("Loading a materialized view is not supported"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      qlever.deleteMaterializedView("someView"),
      HasSubstr("Deleting a materialized view is not supported"));
  auto snapshot = qlever.indexAndViewsSnapshot();
  AD_EXPECT_THROW_WITH_MESSAGE(
      (void)qlever.rebuildIndexToDisk(
          snapshot->index_,
          IndexSwapConfig{"oldSource", "newSource", "oldTarget", "newTarget"},
          std::make_shared<ad_utility::CancellationHandle<>>()),
      HasSubstr("An index rebuild is not supported"));

  // A blob file that does not exist, or that is a directory, is reported
  // with a readable error message.
  config.compressedBlobFilename_ = "nonExistingBlobFile";
  AD_EXPECT_THROW_WITH_MESSAGE(
      Qlever{config},
      HasSubstr("\"nonExistingBlobFile\" does not exist or is not a regular "
                "file"));
  config.compressedBlobFilename_ = ".";
  AD_EXPECT_THROW_WITH_MESSAGE(
      Qlever{config},
      HasSubstr("\".\" does not exist or is not a regular file"));
}
