// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Prashanth Premakumar <prashanthp0703@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// These tests query stored triple-term objects by following the internal
// `ql:tt-*` predicates to their components.

#include <absl/strings/str_split.h>
#include <gmock/gmock.h>

#include "MaterializedViewsTestHelpers.h"
#include "engine/ExecuteUpdate.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryPlanner.h"
#include "index/IndexRebuilder.h"
#include "libqlever/QleverTestHelpers.h"
#include "parser/SparqlParser.h"
#include "util/File.h"
#include "util/GTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/ParsedQueryTestHelpers.h"

namespace {
using ad_utility::testing::getQec;
using ad_utility::testing::makeTestIndex;
using ad_utility::testing::TestIndexConfig;
using ::testing::HasSubstr;
using ::testing::UnorderedElementsAreArray;

constexpr std::string_view prefixes =
    "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> ";

// The extra hop from a reifier `?r` to the components of the triple term that
// it reifies.
constexpr std::string_view hop =
    "?r rdf:reifies ?t . ?t ql:tt-subject ?s . ?t ql:tt-predicate ?p . "
    "?t ql:tt-object ?o . ";

// Collect the serialized result so export errors from the generator surface.
std::string exportQuery(QueryExecutionContext* qec, std::string_view query,
                        ad_utility::MediaType mediaType) {
  qec->clearCacheUnpinnedOnly();
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  QueryPlanner qp{qec, handle};
  auto pq = ad_utility::testing::parseQuery(absl::StrCat(prefixes, query));
  auto qet = qp.createExecutionTree(pq);
  ad_utility::Timer timer{ad_utility::Timer::Started};
  std::string serialized;
  for (const auto& block : ExportQueryExecutionTrees::computeResult(
           pq, *qet, mediaType, timer, std::move(handle))) {
    serialized += block;
  }
  return serialized;
}

// Return the TSV bindings without the header for multiset comparisons.
std::vector<std::string> runQuery(QueryExecutionContext* qec,
                                  std::string_view query) {
  std::string tsv = exportQuery(qec, query, ad_utility::MediaType::tsv);
  std::vector<std::string> rows = absl::StrSplit(tsv, '\n', absl::SkipEmpty());
  AD_CORRECTNESS_CHECK(!rows.empty());
  rows.erase(rows.begin());
  return rows;
}

// Run the SPARQL `query` on the index built from `config`.
std::vector<std::string> runQuery(TestIndexConfig config,
                                  std::string_view query) {
  return runQuery(getQec(std::move(config)), query);
}

std::vector<std::string> runQuery(const std::string& turtle,
                                  std::string_view query) {
  return runQuery(TestIndexConfig{turtle}, query);
}

// The `(reifier, subject, predicate, object)` rows reconstructed via the hop.
std::vector<std::string> reifications(const std::string& turtle) {
  return runQuery(turtle,
                  absl::StrCat("SELECT ?r ?s ?p ?o WHERE { ", hop, "}"));
}

// The number of distinct triple-term nodes.
std::string numTermNodes(const TestIndexConfig& config) {
  return runQuery(config,
                  "SELECT (COUNT(DISTINCT ?t) AS ?c) WHERE { "
                  "?t ql:tt-subject ?s }")
      .at(0);
}

constexpr std::string_view reifies =
    "<http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies>";

// The blank-node indices of the `_:bn<index>` values in the given TSV `rows`
// (in any column).
std::vector<uint64_t> blankNodeIndices(const std::vector<std::string>& rows) {
  std::vector<uint64_t> result;
  for (const auto& row : rows) {
    for (std::string_view value : absl::StrSplit(row, '\t')) {
      if (ql::starts_with(value, "_:bn")) {
        uint64_t index;
        AD_CORRECTNESS_CHECK(absl::SimpleAtoi(value.substr(4), &index));
        result.push_back(index);
      }
    }
  }
  return result;
}
// Read the IDs of the `variable` in the result of the `query` without invoking
// SPARQL result serialization.
std::vector<Id> idsOf(QueryExecutionContext* qec, std::string_view query,
                      std::string variable) {
  qec->clearCacheUnpinnedOnly();
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  QueryPlanner planner{qec, handle};
  auto parsed = ad_utility::testing::parseQuery(absl::StrCat(prefixes, query));
  auto tree = planner.createExecutionTree(parsed);
  auto result = tree->getResult(false);
  auto column =
      result->idTableView().getColumn(tree->getVariableColumns()
                                          .at(Variable{std::move(variable)})
                                          .columnIndex_);
  return {column.begin(), column.end()};
}

// Read the projected term IDs `?t`.
std::vector<Id> termIds(QueryExecutionContext* qec, std::string_view query) {
  return idsOf(qec, query, "?t");
}

Id termId(uint64_t index) {
  return Id::makeFromTripleTermIndex(TripleTermIndex::make(index));
}

// An index that is built from several input files (which `makeTestIndex`
// does not support) and reopened from disk, the log of its build, and a
// context to query it. The files are deleted when this object is destroyed.
struct IndexFromFiles {
  std::string basename_;
  std::vector<std::string> inputFiles_;
  std::string buildLog_;
  std::shared_ptr<Index> index_;
  QueryResultCache cache_;
  NamedResultCache namedCache_;
  ad_utility::AllocatorWithLimit<Id> allocator_ =
      ad_utility::makeUnlimitedAllocator<Id>();
  std::optional<QueryExecutionContext> qec_;

  // Build the index from the `files` (pairs of a name suffix and the
  // contents), each parsed as a separate input of the given `filetype`.
  IndexFromFiles(std::string basename,
                 const std::vector<std::pair<std::string, std::string>>& files,
                 qlever::Filetype filetype, size_t numTriplesPerBatch)
      : basename_{std::move(basename)} {
    std::vector<qlever::InputFileSpecification> specs;
    for (const auto& [suffix, contents] : files) {
      inputFiles_.push_back(absl::StrCat(basename_, suffix));
      ad_utility::makeOfstream(inputFiles_.back()) << contents;
      specs.emplace_back(inputFiles_.back(), filetype, std::nullopt);
    }
    {
      Index index = ad_utility::testing::makeIndexWithTestSettings();
      index.setOnDiskBase(basename_);
      index.setNumTriplesPerBatch(numTriplesPerBatch);
      auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();
      index.createFromFiles(std::move(specs), 1);
      buildLog_ = logStream.str();
    }
    index_ = std::make_shared<Index>(ad_utility::makeUnlimitedAllocator<Id>());
    index_->createFromOnDiskIndex(basename_, false);
    qec_.emplace(index_, &cache_, allocator_, &namedCache_,
                 std::make_shared<MaterializedViewsManager>(),
                 ad_utility::testing::singleThreadExecutor());
  }

  ~IndexFromFiles() {
    qec_.reset();
    index_.reset();
    ad_utility::testing::deleteTestIndexFiles(basename_);
    for (const auto& file : inputFiles_) {
      ad_utility::deleteFile(file, false);
    }
  }

  QueryExecutionContext* qec() { return &qec_.value(); }
};
}  // namespace

// Test that a component hop reconstructs the tuple from a single outer link.
TEST(ReifiedTripleTermIndex, oneReifierOneTerm) {
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .");
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray({"<r1>\t<a>\t<p>\t<b>"}));
  EXPECT_EQ(numTermNodes(TestIndexConfig{kb}), "1");
}

// Test that two outer links share a term and one set of component rows.
TEST(ReifiedTripleTermIndex, twoReifiersOneTerm) {
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r2> ", reifies, " <<( <a> <p> <b> )>> .");
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray(
                  {"<r1>\t<a>\t<p>\t<b>", "<r2>\t<a>\t<p>\t<b>"}));
  // Both reifiers point to the same node, which has one set of components.
  EXPECT_EQ(numTermNodes(TestIndexConfig{kb}), "1");
  EXPECT_THAT(runQuery(kb, "SELECT ?s WHERE { ?t ql:tt-subject ?s }"),
              ::testing::SizeIs(1));
}

// Test that two terms of the same reifier keep their components separate.
TEST(ReifiedTripleTermIndex, oneReifierTwoTerms) {
  // The two terms share no component, so mixing up their components (as a
  // representation without the triple-term node would) is visible.
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r1> ", reifies, " <<( <c> <q> <d> )>> .");
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray(
                  {"<r1>\t<a>\t<p>\t<b>", "<r1>\t<c>\t<q>\t<d>"}));
  EXPECT_EQ(numTermNodes(TestIndexConfig{kb}), "2");
}

// Test that references from different vocabulary batches share one term ID.
TEST(ReifiedTripleTermIndex, sameTermAcrossBatches) {
  // The test indices are built with two triples per batch (see
  // `IndexTestHelpers.cpp`), so the two occurrences of the triple term are
  // mapped to `Id`s in different partial vocabularies. Run this with and
  // without encoded IRIs (the parser then hands over the components as `Id`s).
  std::string kb = absl::StrCat(
      "<http://x.org/Q1> ", reifies,
      " <<( <http://x.org/Q2> <http://x.org/p> <http://x.org/Q3> )>> .\n"
      "<http://x.org/Q4> <http://x.org/p> <http://x.org/Q5> .\n"
      "<http://x.org/Q6> <http://x.org/p> <http://x.org/Q7> .\n"
      "<http://x.org/Q8> <http://x.org/p> <http://x.org/Q9> .\n"
      "<http://x.org/Q10> ",
      reifies,
      " <<( <http://x.org/Q2> <http://x.org/p> <http://x.org/Q3> )>> .\n");
  for (bool encode : {false, true}) {
    TestIndexConfig config{kb};
    if (encode) {
      config.encodedPrefixesWithoutAngleBrackets =
          std::vector<std::string>{"http://x.org/Q"};
    }
    EXPECT_EQ(numTermNodes(config), "1") << "encode = " << encode;
    EXPECT_THAT(
        runQuery(config, absl::StrCat("SELECT ?r WHERE { ", hop, "}")),
        UnorderedElementsAreArray({"<http://x.org/Q1>", "<http://x.org/Q10>"}))
        << "encode = " << encode;
  }
}

// Test that repeated input creates only one outer link and one set of
// components.
TEST(ReifiedTripleTermIndex, duplicateStatements) {
  std::string statement =
      absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n");
  std::string kb =
      absl::StrCat(statement, statement, "<x> <y> <z> .\n", statement);
  // RDF graphs are sets, so the repeated statement is stored once.
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray({"<r1>\t<a>\t<p>\t<b>"}));
  EXPECT_THAT(runQuery(kb, "SELECT ?c WHERE { ?t ql:tt-object ?c }"),
              ::testing::SizeIs(1));
}

// Test that reopening preserves typed IDs and keeps component rows out of
// normal scans.
TEST(ReifiedTripleTermIndex, visibilityAndReopening) {
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r1> <source> <hr> .");
  // `makeTestIndex` builds the index and then loads it from disk (as a server
  // would), so this test also covers reopening.
  Index index =
      makeTestIndex("ReifiedTripleTermIndex_visibility", TestIndexConfig{kb});

  // The input and component predicates are in the vocabulary. The term
  // itself is represented by its typed ID.
  VocabIndex idx;
  EXPECT_TRUE(index.getVocab().getId("<a>", &idx));
  EXPECT_TRUE(index.getVocab().getId(std::string{reifies}, &idx));
  EXPECT_TRUE(
      index.getVocab().getId(std::string{TRIPLE_TERM_SUBJECT_PREDICATE}, &idx));
  EXPECT_THAT(termIds(getQec(TestIndexConfig{kb}),
                      "SELECT ?t WHERE { ?r rdf:reifies ?t }"),
              UnorderedElementsAreArray({termId(0)}));

  // Only the `rdf:reifies` triple and the ordinary triple are normal triples.
  // The contained triple `<a> <p> <b>` is not asserted.
  EXPECT_EQ(index.numTriples().normal, 2u);
  EXPECT_EQ(index.getImpl().configurationJson().at("num-triple-terms"), 1u);
  EXPECT_THAT(runQuery(kb, "SELECT ?p WHERE { ?s ?p ?o }"),
              UnorderedElementsAreArray(
                  {std::string{reifies}, std::string{"<source>"}}));
  EXPECT_THAT(runQuery(kb, "SELECT ?s WHERE { ?s <p> ?o }"),
              ::testing::IsEmpty());

  // The component triples are internal triples, reachable only via their
  // `ql:` predicates. The reifier is an ordinary subject that can be joined.
  EXPECT_THAT(runQuery(kb,
                       "SELECT ?p ?o WHERE { ?t ?p ?o . "
                       "?t ql:tt-object <b> }"),
              ::testing::IsEmpty());
  EXPECT_THAT(runQuery(kb, absl::StrCat("SELECT ?s ?src WHERE { ", hop,
                                        "?r <source> ?src }")),
              UnorderedElementsAreArray({"<a>\t<hr>"}));
}

// Test that fixed and variable component hops preserve link multiplicity.
TEST(ReifiedTripleTermIndex, handWrittenHopQueries) {
  // `<r1>` reifies two terms, `<a> <p> <b>` is reified by `<r1>` and `<r2>`.
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r2> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r1> ", reifies, " <<( <c> <p> <d> )>> .\n",
                                "<r3> ", reifies, " <<( <a> <q> <d> )>> .\n");
  // Fully variable: one row per reification link.
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray(
                  {"<r1>\t<a>\t<p>\t<b>", "<r2>\t<a>\t<p>\t<b>",
                   "<r1>\t<c>\t<p>\t<d>", "<r3>\t<a>\t<q>\t<d>"}));
  // Fixed predicate of the triple term.
  EXPECT_THAT(runQuery(kb,
                       "SELECT ?r ?s ?o WHERE { ?r rdf:reifies ?t . "
                       "?t ql:tt-predicate <p> . ?t ql:tt-subject ?s . "
                       "?t ql:tt-object ?o }"),
              UnorderedElementsAreArray(
                  {"<r1>\t<a>\t<b>", "<r2>\t<a>\t<b>", "<r1>\t<c>\t<d>"}));
  // Fixed triple term, two reifiers.
  EXPECT_THAT(runQuery(kb,
                       "SELECT ?r WHERE { ?r rdf:reifies ?t . "
                       "?t ql:tt-subject <a> . ?t ql:tt-predicate <p> . "
                       "?t ql:tt-object <b> }"),
              UnorderedElementsAreArray({"<r1>", "<r2>"}));
  // Fixed reifier, two terms.
  EXPECT_THAT(runQuery(kb,
                       "SELECT ?s ?p ?o WHERE { <r1> rdf:reifies ?t . "
                       "?t ql:tt-subject ?s . ?t ql:tt-predicate ?p . "
                       "?t ql:tt-object ?o }"),
              UnorderedElementsAreArray({"<a>\t<p>\t<b>", "<c>\t<p>\t<d>"}));
  // Multiplicities: four links, three distinct terms.
  EXPECT_THAT(runQuery(kb,
                       "SELECT (COUNT(?t) AS ?n) (COUNT(DISTINCT ?t) AS "
                       "?d) WHERE { ?r rdf:reifies ?t }"),
              UnorderedElementsAreArray({"4\t3"}));
}

// Test that indexing reports unsupported components and that the parser only
// accepts literals as the object of a triple term.
TEST(ReifiedTripleTermIndex, unsupportedInput) {
  auto expectFailure = [](const std::string& kb, const std::string& message,
                          ad_utility::source_location l =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    AD_EXPECT_THROW_WITH_MESSAGE(
        makeTestIndex("ReifiedTripleTermIndex_unsupported",
                      TestIndexConfig{kb}),
        HasSubstr(message));
  };
  std::string r = absl::StrCat("<r1> ", reifies, " ");
  expectFailure(absl::StrCat(r, "<<( \"lit\" <p> <o> )>> ."),
                "Expected an IRI or blank node as triple-term subject");
  expectFailure(absl::StrCat(r, "<<( <a> \"lit\" <o> )>> ."),
                "Expected an IRI as triple-term predicate");
  expectFailure(absl::StrCat(r, "<<( <a> <p> <<( <a> <p> <b> )>> )>> ."),
                "the object of a triple term referenced by <r1> is a nested "
                "triple term");

  // The message for a nested triple term also names a subject that is a blank
  // node or an IRI that the parser has already encoded as an `Id`.
  std::string nested = " <<( <a> <p> <<( <a> <p> <b> )>> )>> .";
  expectFailure(absl::StrCat("_:b ", reifies, nested),
                "referenced by a blank node is a nested triple term");
  TestIndexConfig encoded{absl::StrCat("<http://x.org/Q1> ", reifies, nested)};
  encoded.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://x.org/Q"};
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeTestIndex("ReifiedTripleTermIndex_unsupported", encoded),
      HasSubstr("referenced by <http://x.org/Q1> is a nested triple term"));
}

// Test that component rows stay in their own graphs while the term ID is
// shared.
TEST(ReifiedTripleTermIndex, namedGraphs) {
  TestIndexConfig config{
      absl::StrCat("<r1> ", reifies,
                   " <<( <a> <p> <b> )>> <g1> .\n"
                   "<r2> <mentions> <<( <a> <p> <b> )>> <g2> .\n"
                   "<ordinary> <mentions> <b> <g3> .\n")};
  config.indexType = qlever::Filetype::NQuad;
  auto* qec = getQec(config);

  EXPECT_THAT(
      runQuery(qec,
               "SELECT ?g ?r ?s { GRAPH ?g { ?r ?link ?t . "
               "?t ql:tt-subject ?s } }"),
      UnorderedElementsAreArray({"<g1>\t<r1>\t<a>", "<g2>\t<r2>\t<a>"}));
  // OPTIONAL keeps the unmatched graph row. UNION keeps both branches.
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?g ?s { GRAPH ?g { "
                       "{ <r1> rdf:reifies <<( ?s <p> <b> )>> } UNION "
                       "{ <ordinary> <mentions> <b> OPTIONAL "
                       "{ <r2> <mentions> <<( ?s <p> <b> )>> } } } }"),
              UnorderedElementsAreArray({"<g1>\t<a>", "<g3>\t"}));
  // In the default union graph, scans collapse copies that differ only by
  // graph.
  EXPECT_THAT(
      runQuery(qec, "SELECT ?r ?s { ?r ?link ?t . ?t ql:tt-subject ?s }"),
      UnorderedElementsAreArray({"<r1>\t<a>", "<r2>\t<a>"}));
  EXPECT_THAT(termIds(qec, "SELECT ?t { GRAPH ?g { ?t ql:tt-subject ?s } }"),
              UnorderedElementsAreArray({termId(0), termId(0)}));
  EXPECT_THAT(runQuery(qec, "SELECT ?s FROM <g3> { ?t ql:tt-subject ?s }"),
              ::testing::IsEmpty());
}

// Test that term IDs are distinct from blank nodes even when their payloads
// match.
TEST(ReifiedTripleTermIndex, blankNodeIdCollisions) {
  // Input blank nodes as ordinary subjects and as reifiers. The test indices
  // are built with two triples per batch, so the blank nodes and the triple
  // terms are spread over several partial vocabularies.
  std::string kb = absl::StrCat(
      "_:b1 <p> <x> .\n", "_:r1 ", reifies, " <<( <a> <p> <b> )>> .\n",
      "_:b2 <p> <y> .\n", "<r2> ", reifies, " <<( <c> <p> <d> )>> .\n", "_:r3 ",
      reifies, " <<( <a> <p> <b> )>> .\n", "_:b1 <q> _:r1 .\n");
  TestIndexConfig config{kb};
  auto inputBlankNodes = blankNodeIndices(runQuery(
      config, "SELECT ?b WHERE { { ?b <p> ?x } UNION { ?b rdf:reifies ?t } }"));
  auto termNodes =
      termIds(getQec(config), "SELECT DISTINCT ?t WHERE { ?r rdf:reifies ?t }");
  EXPECT_THAT(inputBlankNodes, UnorderedElementsAreArray({0u, 1u, 2u, 3u}));
  EXPECT_THAT(termNodes, UnorderedElementsAreArray({termId(0), termId(1)}));
  EXPECT_NE(termId(0), Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0)));
  EXPECT_THAT(
      runQuery(config,
               "SELECT (COUNT(*) AS ?n) { ?s ?p ?t FILTER(isBlank(?t)) }"),
      UnorderedElementsAreArray({"1"}));
  EXPECT_THAT(runQuery(config,
                       "SELECT ?s { ?b <p> ?o . ?r rdf:reifies ?t . "
                       "?t ql:tt-subject ?s FILTER(sameTerm(?b, ?t)) }"),
              ::testing::IsEmpty());
  // The blank node `_:r1` and the triple term that it reifies are different
  // nodes, also when they are joined.
  EXPECT_THAT(runQuery(config,
                       "SELECT ?s WHERE { ?b <q> ?r . ?r rdf:reifies ?t . "
                       "?t ql:tt-subject ?s }"),
              UnorderedElementsAreArray({"<a>"}));
  EXPECT_THAT(runQuery(config,
                       "SELECT ?x WHERE { ?t <p> ?x . "
                       "?r rdf:reifies ?t }"),
              ::testing::IsEmpty());

  // After reopening the index (which `getQec` does), new blank nodes (e.g.
  // from updates) are allocated after the input blank nodes.
  auto* blankNodeManager = getQec(config)->getIndex().getBlankNodeManager();
  EXPECT_EQ(blankNodeManager->minIndex_, 4u);
  ad_utility::BlankNodeManager::LocalBlankNodeManager local{blankNodeManager};
  EXPECT_GE(local.getId(), 4u);
}

// Test that component changes distinguish terms and input order does not
// determine numbering.
TEST(ReifiedTripleTermIndex, stableComponentGrouping) {
  // Triple terms that share components, spread over several batches, with
  // one triple term twice (`<r1>` and `<r5>`) and one reifier of two terms.
  std::string kb = absl::StrCat(
      "<r1> ", reifies, " <<( <a> <p> <b> )>> .\n", "<r2> ", reifies,
      " <<( <a> <p> <c> )>> .\n", "<r3> ", reifies, " <<( <b> <p> <a> )>> .\n",
      "<r4> ", reifies, " <<( <a> <q> <b> )>> .\n", "<r5> ", reifies,
      " <<( <a> <p> <b> )>> .\n", "<r1> ", reifies, " <<( <b> <p> <a> )>> .\n");
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray(
                  {"<r1>\t<a>\t<p>\t<b>", "<r2>\t<a>\t<p>\t<c>",
                   "<r3>\t<b>\t<p>\t<a>", "<r4>\t<a>\t<q>\t<b>",
                   "<r5>\t<a>\t<p>\t<b>", "<r1>\t<b>\t<p>\t<a>"}));
  // Each triple-term node has exactly one subject, predicate, and object.
  for (std::string_view component : {"subject", "predicate", "object"}) {
    EXPECT_THAT(
        runQuery(kb, absl::StrCat("SELECT ?t WHERE { ?t ql:tt-", component,
                                  " ?x . ?t ql:tt-", component,
                                  " ?y FILTER (?x != ?y) }")),
        ::testing::IsEmpty())
        << component;
  }
  // The triple terms are numbered in the order of the IDs of their subject,
  // predicate, and object (here the order of the IRIs), independent of the
  // order of the input.
  auto* qec = getQec(TestIndexConfig{kb});
  for (const auto& [filter, expected] :
       std::array<std::pair<std::string_view, Id>, 4>{{
           {"<a> . ?t ql:tt-predicate <p> . ?t ql:tt-object <b>", termId(0)},
           {"<a> . ?t ql:tt-predicate <p> . ?t ql:tt-object <c>", termId(1)},
           {"<a> . ?t ql:tt-predicate <q> . ?t ql:tt-object <b>", termId(2)},
           {"<b> . ?t ql:tt-predicate <p> . ?t ql:tt-object <a>", termId(3)},
       }}) {
    EXPECT_THAT(termIds(qec, absl::StrCat("SELECT ?t { ?t ql:tt-subject ",
                                          filter, " }")),
                UnorderedElementsAreArray({expected}));
  }
}

// Test that encoded and vocabulary-backed components participate in the same
// identity checks.
TEST(ReifiedTripleTermIndex, mixedEncodedComponents) {
  // With the prefix `http://x.org/Q` encoded, the components of a triple term
  // are a mix of encoded `Id`s and vocabulary `Id`s. The two triple terms only
  // differ in an encoded object.
  std::string kb = absl::StrCat(
      "<http://x.org/Q1> ", reifies,
      " <<( <http://x.org/Q2> <http://y.org/p> <http://x.org/Q3> )>> .\n",
      "<http://y.org/r> ", reifies,
      " <<( <http://x.org/Q2> <http://y.org/p> <http://x.org/Q4> )>> .\n",
      "<http://x.org/Q5> <http://y.org/p> <http://y.org/z> .\n",
      "<http://y.org/r2> ", reifies,
      " <<( <http://x.org/Q2> <http://y.org/p> <http://x.org/Q3> )>> .\n");
  TestIndexConfig config{kb};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://x.org/Q"};
  EXPECT_THAT(
      runQuery(config, absl::StrCat("SELECT ?r ?o WHERE { ", hop, "}")),
      UnorderedElementsAreArray({"<http://x.org/Q1>\t<http://x.org/Q3>",
                                 "<http://y.org/r>\t<http://x.org/Q4>",
                                 "<http://y.org/r2>\t<http://x.org/Q3>"}));
  EXPECT_EQ(numTermNodes(config), "2");
}

// Test that an ordinary update and rebuild preserve term IDs and remap update
// blank nodes.
TEST(ReifiedTripleTermIndex, rebuildFromUpdates) {
  std::string kb = absl::StrCat("_:b1 <p> <x> .\n", "<r1> ", reifies,
                                " <<( <a> <p> <b> )>> .\n", "<r2> ", reifies,
                                " <<( <a> <p> <b> )>> .\n", "<r1> ", reifies,
                                " <<( <c> <q> <d> )>> .\n");
  std::string base = "ReifiedTripleTermIndex_rebuild";
  auto index =
      std::make_shared<Index>(makeTestIndex(base, TestIndexConfig{kb}));
  // `_:b1` is the only input blank node.
  ASSERT_EQ(index->getBlankNodeManager()->minIndex_, 1u);

  QueryResultCache cache;
  NamedResultCache namedCache;
  auto allocator = ad_utility::makeUnlimitedAllocator<Id>();
  auto makeContext = [&](const std::shared_ptr<Index>& queryIndex) {
    return QueryExecutionContext{queryIndex,
                                 &cache,
                                 allocator,
                                 &namedCache,
                                 std::make_shared<MaterializedViewsManager>(),
                                 ad_utility::testing::singleThreadExecutor()};
  };
  auto sourceContext = makeContext(index);

  // `<aaa>` sorts before the old IRIs, so rebuilding shifts the vocabulary
  // IDs of the triple-term components.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  ad_utility::BlankNodeManager updateBlankNodeManager;
  auto parsed = SparqlParser::parseUpdate(
      &updateBlankNodeManager, &index->getImpl().encodedIriManager(), allocator,
      "INSERT DATA { <r1> <p> _:new . _:new <p> <aaa> }");
  ASSERT_EQ(parsed.size(), 1u);
  index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    sourceContext.setLocatedTriplesForEvaluation(
        deltaTriples.getLocatedTriplesSharedStateReference());
    QueryPlanner planner{&sourceContext, cancellationHandle};
    auto tree = planner.createExecutionTree(parsed.front());
    ExecuteUpdate::executeUpdate(*index, parsed.front(), *tree, deltaTriples,
                                 cancellationHandle);
  });
  auto [state, vocab, blankNodes] =
      index->deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  std::string newIndexName = base + "_rebuilt";
  absl::Cleanup removeIndexFiles{[&newIndexName] {
    ad_utility::testing::deleteTestIndexFiles(newIndexName);
  }};
  qlever::materializeToIndex(index->getImpl(), newIndexName, state, vocab,
                             blankNodes, cancellationHandle,
                             ad_utility::testing::multiThreadExecutor(),
                             newIndexName + ".log");

  // Reopen the rebuilt index and query it.
  auto rebuilt =
      std::make_shared<Index>(ad_utility::makeUnlimitedAllocator<Id>());
  rebuilt->createFromOnDiskIndex(newIndexName, false);
  EXPECT_EQ(rebuilt->getImpl().configurationJson().at("num-triple-terms"), 2u);
  auto qec = makeContext(rebuilt);

  EXPECT_THAT(
      runQuery(&qec, absl::StrCat("SELECT ?r ?s ?p ?o WHERE { ", hop, "}")),
      UnorderedElementsAreArray({"<r1>\t<a>\t<p>\t<b>", "<r2>\t<a>\t<p>\t<b>",
                                 "<r1>\t<c>\t<q>\t<d>"}));
  for (const auto* query : {
           "SELECT ?t { ?r rdf:reifies ?t }",
           "SELECT ?t { ?t ql:tt-object <b> }",
           "SELECT ?t { ?t ql:tt-object <d> }",
       }) {
    EXPECT_THAT(termIds(&qec, query),
                UnorderedElementsAreArray(termIds(&sourceContext, query)));
  }
  // The update gets blank-node index 1 and the input keeps index 0.
  EXPECT_THAT(
      runQuery(&qec, "SELECT ?y ?z WHERE { ?y <p> ?z }"),
      UnorderedElementsAreArray({"_:bn0\t<x>", "<r1>\t_:bn1", "_:bn1\t<aaa>"}));
  EXPECT_THAT(runQuery(&qec, "SELECT ?y WHERE { <r1> <p> ?y }"),
              UnorderedElementsAreArray({"_:bn1"}));
  // New blank nodes of the rebuilt index are allocated after all of these.
  auto* blankNodeManager = rebuilt->getBlankNodeManager();
  EXPECT_EQ(blankNodeManager->minIndex_,
            1u + ad_utility::BlankNodeManager::blockSize_);
  ad_utility::BlankNodeManager::LocalBlankNodeManager local{blankNodeManager};
  EXPECT_GE(local.getId(), 1u + ad_utility::BlankNodeManager::blockSize_);
}

// Test that links with different predicates join on the same typed term ID.
TEST(ReifiedTripleTermIndex, mixedOuterPredicates) {
  TestIndexConfig config{
      absl::StrCat("<alice> <http://x.org/P1> <<( <a> <p> <b> )>> .\n"
                   "<source> <mentions> <<( <a> <p> <b> )>> .\n"
                   "<alice> <http://x.org/P1> <<( <a> <p> <b> )>> .\n"
                   "<other> <mentions> <<( <a> <p> <c> )>> .\n"
                   "<r> ",
                   reifies, " <<( <a> <p> <b> )>> .\n")};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://x.org/P"};
  auto* qec = getQec(config);
  EXPECT_THAT(
      termIds(qec, "SELECT ?t { ?s ?p ?t }"),
      UnorderedElementsAreArray({termId(0), termId(0), termId(0), termId(1)}));
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?s ?r ?o { ?s <http://x.org/P1> ?t . "
                       "?r <mentions> ?t . ?t ql:tt-object ?o }"),
              UnorderedElementsAreArray({"<alice>\t<source>\t<b>"}));
  EXPECT_THAT(runQuery(qec, "SELECT ?r { ?r ?p <b> }"), ::testing::IsEmpty());
  EXPECT_THAT(runQuery(qec,
                       "SELECT (COUNT(?p) AS ?count) "
                       "{ ?s ?p ?t FILTER (!isBlank(?t)) } GROUP BY ?t"),
              UnorderedElementsAreArray({"3", "1"}));
  // `ORDER BY` puts the links to the term with ID 0 (in any order among
  // themselves) before the link to the term with ID 1.
  auto ordered = runQuery(qec, "SELECT ?s { ?s ?p ?t } ORDER BY ?t");
  ASSERT_EQ(ordered.size(), 4u);
  EXPECT_THAT(std::vector(ordered.begin(), ordered.begin() + 3),
              UnorderedElementsAreArray({"<alice>", "<source>", "<r>"}));
  EXPECT_EQ(ordered.back(), "<other>");
}

// Test that rewriting preserves joins, repeated variables and duplicate rows.
TEST(ReifiedTripleTermIndex, queryRewriting) {
  auto* qec =
      getQec(TestIndexConfig{"<r1> <link> <<( <a> <p> <a> )>> . "
                             "<r2> <link> <<( <a> <p> <a> )>> . "
                             "<r3> <link> <<( <a> <p> <b> )>> . "
                             "<r1> <other> <<( <b> <q> <c> )>> ."});
  // Two outer triples project to identical rows. The third fails ?x = ?x.
  const auto manual =
      runQuery(qec,
               "SELECT ?x { ?r ?link ?t . ?t ql:tt-subject ?x ; "
               "ql:tt-predicate <p> ; ql:tt-object ?x }");
  ASSERT_THAT(manual, UnorderedElementsAreArray({"<a>", "<a>"}));
  EXPECT_THAT(runQuery(qec, "SELECT ?x { ?r ?link <<( ?x <p> ?x )>> }"),
              UnorderedElementsAreArray(manual));

  // The two terms need distinct IDs. The user variable resembles a generated
  // name and must retain its binding.
  EXPECT_THAT(
      runQuery(qec,
               "SELECT ?_QLever_internal_variable_0 { "
               "?r <link> <<( <a> <p> <a> )>> ; "
               "<other> <<( <b> <q> ?_QLever_internal_variable_0 )>> }"),
      UnorderedElementsAreArray({"<c>"}));
  auto tsv = exportQuery(qec, "SELECT * { <r1> <link> <<( ?s <p> <a> )>> }",
                         ad_utility::MediaType::tsv);
  EXPECT_EQ(tsv, "?s\n<a>\n");
}

// Test that the reified triple `<< s p o >> <source> ?x` gives the same rows as
// the explicit `?r rdf:reifies <<( s p o )>> . ?r <source> ?x`, with one row
// per reifier, that the contained triple need not be asserted, that the
// reifier and its property are in the same graph, and that the generated
// variables are invisible and cannot collide with user variables.
TEST(ReifiedTripleTermIndex, reifiedTripleShorthand) {
  auto* qec = getQec(TestIndexConfig{absl::StrCat(
      "<r1> ", reifies, " <<( <a> <p> <a> )>> . <r1> <source> <s1> .\n",
      "<r2> ", reifies, " <<( <a> <p> <a> )>> . <r2> <source> <s1> .\n",
      "<r3> ", reifies, " <<( <a> <p> <b> )>> . <r3> <source> <s2> .\n",
      "<r4> <mentions> <<( <a> <p> <a> )>> . <r4> <source> <s3> .\n")});
  auto expectSame = [qec](std::string_view shorthand,
                          std::string_view explicitQuery,
                          const std::vector<std::string>& expected,
                          ad_utility::source_location l =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    EXPECT_THAT(runQuery(qec, explicitQuery),
                UnorderedElementsAreArray(expected));
    EXPECT_THAT(runQuery(qec, shorthand), UnorderedElementsAreArray(expected));
  };
  // Two reifiers of the same triple term give two rows; `<r4>` is no reifier.
  // None of the contained triples is asserted.
  expectSame("SELECT ?s ?o ?x { << ?s <p> ?o >> <source> ?x }",
             "SELECT ?s ?o ?x { ?r rdf:reifies <<( ?s <p> ?o )>> . "
             "?r <source> ?x }",
             {"<a>\t<a>\t<s1>", "<a>\t<a>\t<s1>", "<a>\t<b>\t<s2>"});
  // A repeated variable.
  expectSame("SELECT ?x { << ?y <p> ?y >> <source> ?x }",
             "SELECT ?x { ?r rdf:reifies <<( ?y <p> ?y )>> . ?r <source> ?x }",
             {"<s1>", "<s1>"});
  // An empty property list and a variable predicate.
  expectSame("SELECT ?p ?o { << <a> ?p ?o >> . }",
             "SELECT ?p ?o { ?r rdf:reifies <<( <a> ?p ?o )>> }",
             {"<p>\t<a>", "<p>\t<a>", "<p>\t<b>"});
  EXPECT_THAT(runQuery(qec, "SELECT ?s { ?s <p> ?o }"), ::testing::IsEmpty());

  // The generated variables are not selected by `SELECT *`, and a user
  // variable that looks like a generated one keeps its own binding.
  EXPECT_EQ(exportQuery(qec, "SELECT * { << <a> <p> ?o >> <source> <s2> }",
                        ad_utility::MediaType::tsv),
            "?o\n<b>\n");
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?_QLever_internal_variable_0 { "
                       "<< <a> <p> <b> >> <source> "
                       "?_QLever_internal_variable_0 }"),
              UnorderedElementsAreArray({"<s2>"}));
}

// Test that inside `GRAPH`, the reified triple and the properties of its
// reifier have to be in the same graph, as for the explicit form.
TEST(ReifiedTripleTermIndex, reifiedTripleShorthandNamedGraphs) {
  TestIndexConfig config{absl::StrCat(
      "<r1> ", reifies, " <<( <a> <p> <b> )>> <g1> .\n",
      "<r1> <source> <s1> <g1> .\n", "<r2> ", reifies,
      " <<( <a> <p> <b> )>> <g2> .\n", "<r2> <source> <s2> <g1> .\n")};
  config.indexType = qlever::Filetype::NQuad;
  auto* qec = getQec(config);
  for (std::string_view query :
       {"SELECT ?g ?x { GRAPH ?g { << ?s <p> ?o >> <source> ?x } }",
        "SELECT ?g ?x { GRAPH ?g { ?r rdf:reifies <<( ?s <p> ?o )>> . "
        "?r <source> ?x } }"}) {
    SCOPED_TRACE(query);
    EXPECT_THAT(runQuery(qec, query),
                UnorderedElementsAreArray({"<g1>\t<s1>"}));
  }
  // Without `GRAPH`, the default union graph combines both graphs.
  EXPECT_THAT(runQuery(qec, "SELECT ?x { << ?s <p> ?o >> <source> ?x }"),
              UnorderedElementsAreArray({"<s1>", "<s2>"}));
}

class TripleTermQueryRewritingViewTest
    : public materializedViewsTestHelpers::MaterializedViewsTest {
  std::string getDummyTurtle() const override {
    return absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> . ", "<r2> ",
                        reifies, " <<( <a> <p> <b> )>> .");
  }
};

// Test that automatic component hops (of a triple term and of a reified
// triple) select the same view as manual hops.
TEST_F(TripleTermQueryRewritingViewTest, selectsMaterializedView) {
  auto manual = absl::StrCat("SELECT ?s ?p ?o { ", hop, " }");
  const auto* native = "SELECT ?s ?p ?o { ?r rdf:reifies <<( ?s ?p ?o )>> }";
  const auto* shorthand = "SELECT ?s ?p ?o { << ?s ?p ?o >> . }";
  qlv().writeMaterializedView(
      "tripleTermHop",
      absl::StrCat(prefixes, "SELECT ?r ?s ?p ?o ?t { ", hop, "}"));
  auto qec = getQec();
  auto planKey = [&](std::string_view query) {
    auto parsed =
        ad_utility::testing::parseQuery(absl::StrCat(prefixes, query));
    QueryPlanner planner{qec.get(),
                         std::make_shared<ad_utility::CancellationHandle<>>()};
    return std::string{planner.createExecutionTree(parsed)->getCacheKey()};
  };
  for (bool disabled : {false, true}) {
    qec->setDisableMaterializedViewRewriting(disabled);
    for (std::string_view query :
         {std::string_view{manual}, std::string_view{native},
          std::string_view{shorthand}}) {
      if (disabled) {
        EXPECT_THAT(planKey(query), ::testing::Not(HasSubstr("tripleTermHop")));
      } else {
        EXPECT_THAT(planKey(query), HasSubstr("tripleTermHop"));
      }
      EXPECT_THAT(
          runQuery(qec.get(), query),
          UnorderedElementsAreArray({"<a>\t<p>\t<b>", "<a>\t<p>\t<b>"}));
    }
  }
}

// Test that retained component rows cannot match without a live outer link.
TEST_F(TripleTermQueryRewritingViewTest, deletedOuterLinks) {
  const auto* native = "SELECT ?s ?p ?o { ?r rdf:reifies <<( ?s ?p ?o )>> }";
  const auto manual = absl::StrCat("SELECT ?s ?p ?o { ", hop, " }");
  // Delete both outer triples by binding the existing triple-term ID.
  ASSERT_EQ(runQuery(getQec().get(), native).size(), 2u);
  ad_utility::testing::applyUpdateToEngine(
      qlv(), absl::StrCat(prefixes,
                          "DELETE { ?r rdf:reifies ?t } "
                          "WHERE { ?r rdf:reifies ?t }"));
  auto qec = getQec();
  EXPECT_THAT(runQuery(qec.get(), "SELECT ?s { ?t ql:tt-subject ?s }"),
              UnorderedElementsAreArray({"<a>"}));
  EXPECT_THAT(runQuery(qec.get(), manual), ::testing::IsEmpty());
  EXPECT_THAT(runQuery(qec.get(), native), ::testing::IsEmpty());
}

// Test that text and raw binary export reject index-local term references.
TEST(ReifiedTripleTermIndex, unsupportedExport) {
  auto* qec = getQec(TestIndexConfig{"<r> <link> <<( <s> <p> <o> )>> ."});
  for (auto format :
       {ad_utility::MediaType::tsv, ad_utility::MediaType::octetStream}) {
    AD_EXPECT_THROW_WITH_MESSAGE(
        exportQuery(qec, "SELECT ?t { <r> <link> ?t }", format),
        HasSubstr("Export of triple-term references is not supported yet"));
  }
}

// Test that blank nodes in triple terms use the same scoped IDs as plain data.
TEST(ReifiedTripleTermIndex, blankNodeComponents) {
  TestIndexConfig config{
      "_:b <ordinary> <value> .\n"
      "<r1> <link> <<( _:b <p> <o> )>> .\n"
      "<r2> <link> <<( _:b <p> <o> )>> .\n"
      "<r3> <link> <<( <o> <p> _:b )>> .\n"};
  auto* qec = getQec(config);
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?r { ?r <link> ?t . "
                       "?t ql:tt-subject ?b . ?b <ordinary> <value> }"),
              UnorderedElementsAreArray({"<r1>", "<r2>"}));
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?r { ?r <link> ?t . "
                       "?t ql:tt-object ?b . ?b <ordinary> <value> }"),
              UnorderedElementsAreArray({"<r3>"}));
  EXPECT_EQ(numTermNodes(config), "2");
}

// Test that unsupported string conversions raise expression errors per row.
TEST(ReifiedTripleTermIndex, mixedDataExpressions) {
  auto* qec = getQec(TestIndexConfig{
      "<plain> <link> \"hello\" . <term> <link> <<( <s> <p> <o> )>> ."});
  for (std::string_view filter :
       {"REGEX(STR(?o), \"h\")", "CONTAINS(STR(?o), \"h\")",
        "STRLEN(STR(?o)) = 5", "STRLEN(?o) = 5"}) {
    SCOPED_TRACE(filter);
    EXPECT_THAT(runQuery(qec, absl::StrCat("SELECT ?s { ?s <link> ?o FILTER(",
                                           filter, ") }")),
                UnorderedElementsAreArray({"<plain>"}));
  }
  for (std::string_view expression :
       {"STR(?o)", "xsd:string(?o)", "LANG(?o)", "DATATYPE(?o)"}) {
    SCOPED_TRACE(expression);
    EXPECT_THAT(
        runQuery(qec,
                 absl::StrCat("PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> "
                              "SELECT ?s { ?s <link> ?o BIND(",
                              expression, " AS ?v) FILTER(!BOUND(?v)) }")),
        UnorderedElementsAreArray({"<term>"}));
  }
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?s { ?s <link> ?o "
                       "FILTER(COALESCE(STR(?o), \"undef\") = \"undef\") }"),
              UnorderedElementsAreArray({"<term>"}));
}

// Test that `ORDER BY`, `MIN`, and `MAX` work on mixed data with triple terms,
// which come after all other RDF terms. Two triple terms are ordered by their
// ID, which is not a semantic order. The queries only export the subjects,
// because the export of triple terms is not supported yet.
TEST(ReifiedTripleTermIndex, orderByMinMaxOnMixedData) {
  auto* qec =
      getQec(TestIndexConfig{"<string> <p> \"hello\" .\n"
                             "<term1> <p> <<( <s> <p> <o1> )>> .\n"
                             "<number> <p> 5 .\n"
                             "<term2> <p> <<( <s> <p> <o2> )>> .\n"
                             "<iri> <p> <x> .\n"
                             "<blank> <p> _:b .\n"});
  auto termId = [qec](std::string_view subject) {
    auto ids = termIds(qec, absl::StrCat("SELECT ?t { ", subject, " <p> ?t }"));
    AD_CORRECTNESS_CHECK(ids.size() == 1);
    return ids[0];
  };
  // The order of the two triple terms below relies on this.
  ASSERT_LT(termId("<term1>").getBits(), termId("<term2>").getBits());

  // Blank nodes < IRIs < literals (numbers before strings) < triple terms.
  std::vector<std::string> ascending{"<blank>",  "<iri>",   "<number>",
                                     "<string>", "<term1>", "<term2>"};
  EXPECT_THAT(runQuery(qec, "SELECT ?s { ?s <p> ?o } ORDER BY ?o"),
              ::testing::ElementsAreArray(ascending));
  EXPECT_THAT(
      runQuery(qec, "SELECT ?s { ?s <p> ?o } ORDER BY DESC(?o)"),
      ::testing::ElementsAreArray(ascending.rbegin(), ascending.rend()));

  // The subject whose object is the `MIN` or `MAX` of all (or some) objects.
  auto subjectOf = [qec](std::string_view aggregate,
                         std::string_view filter = "") {
    return runQuery(qec, absl::StrCat("SELECT ?s { { SELECT (", aggregate,
                                      "(?o) AS ?m) { ?x <p> ?o ", filter,
                                      " } } ?s <p> ?m }"));
  };
  EXPECT_THAT(subjectOf("MIN"), UnorderedElementsAreArray({"<blank>"}));
  EXPECT_THAT(subjectOf("MAX"), UnorderedElementsAreArray({"<term2>"}));
  std::string_view onlyStringAndTerms =
      "FILTER(?x IN (<string>, <term1>, <term2>))";
  EXPECT_THAT(subjectOf("MIN", onlyStringAndTerms),
              UnorderedElementsAreArray({"<string>"}));
  EXPECT_THAT(subjectOf("MAX", onlyStringAndTerms),
              UnorderedElementsAreArray({"<term2>"}));
  std::string_view onlyTerms = "FILTER(?x IN (<term1>, <term2>))";
  EXPECT_THAT(subjectOf("MIN", onlyTerms),
              UnorderedElementsAreArray({"<term1>"}));
}

// Test that flushing the emission buffer preserves all links and components.
TEST(ReifiedTripleTermIndex, emissionBufferFlush) {
  constexpr size_t numTerms = 4'100;
  std::string kb;
  for (size_t i = 0; i < numTerms; ++i) {
    absl::StrAppend(&kb, "<r> <link> <<( <s", i, "> <p> <o> )>> .\n");
  }
  TestIndexConfig config{std::move(kb)};
  config.additionalSettings.emplace_back("num-triples-per-batch", "512");
  config.rowsPerBlock = 256;
  config.numThreads = 2;
  EXPECT_THAT(runQuery(config,
                       "SELECT (COUNT(*) AS ?n) { <r> <link> ?t . "
                       "?t ql:tt-subject ?s ; ql:tt-predicate <p> ; "
                       "ql:tt-object <o> }"),
              UnorderedElementsAreArray({std::to_string(numTerms)}));
}

// Test that flushing the emission buffer in the middle of the links of one
// triple term keeps its ID and does not emit its component triples again.
// The final index cannot show repeated component triples, because writing the
// permutations removes duplicates, so the test also checks the counts that
// the emission itself logs.
TEST(ReifiedTripleTermIndex, emissionBufferFlushWithinTerm) {
  // More links in `<g1>` than fit into the emission buffer (16,384 rows), and
  // then two more links to the same term in `<g2>`.
  constexpr size_t numLinksInG1 = 16'400;
  std::string nq;
  for (size_t i = 0; i < numLinksInG1; ++i) {
    absl::StrAppend(&nq, "<r", i, "> <link> <<( <s> <p> <o> )>> <g1> .\n");
  }
  absl::StrAppend(&nq, "<x1> <link> <<( <s> <p> <o> )>> <g2> .\n",
                  "<x2> <link> <<( <s> <p> <o> )>> <g2> .\n");
  IndexFromFiles index{"ReifiedTripleTermIndex_flushWithinTerm",
                       {{".nq", std::move(nq)}},
                       qlever::Filetype::NQuad,
                       1'000};

  // One term, all links, and three component triples per graph.
  EXPECT_THAT(index.buildLog_,
              HasSubstr("Number of RDF 1.2 triple terms: 1 [created 16402 "
                        "outer triples and 6 `ql:tt-*` triples]"));
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT (COUNT(DISTINCT ?r) AS ?links) (COUNT(DISTINCT "
                       "?t) AS ?terms) { ?r <link> ?t }"),
              UnorderedElementsAreArray({"16402\t1"}));
  EXPECT_THAT(
      runQuery(index.qec(),
               "SELECT ?g (COUNT(*) AS ?n) { GRAPH ?g { "
               "{ ?t ql:tt-subject ?x } UNION { ?t ql:tt-predicate ?x } UNION "
               "{ ?t ql:tt-object ?x } } } GROUP BY ?g"),
      UnorderedElementsAreArray({"<g1>\t3", "<g2>\t3"}));
}

// Test that a blank-node label denotes the same node within one input file,
// also inside triple terms, and a different node in another input file.
TEST(ReifiedTripleTermIndex, blankNodeComponentsAcrossFiles) {
  IndexFromFiles index{"ReifiedTripleTermIndex_blankNodesAcrossFiles",
                       {{".a.ttl",
                         "_:b <ordinary> <valueA> .\n"
                         "<rA1> <link> <<( _:b <p> <o> )>> .\n"
                         "<rA2> <link> <<( _:b <p> <o> )>> .\n"},
                        {".b.ttl",
                         "_:b <ordinary> <valueB> .\n"
                         "<rB> <link> <<( _:b <p> <o> )>> .\n"}},
                       qlever::Filetype::Turtle,
                       2};

  // Two distinct ordinary blank nodes and two distinct triple terms.
  EXPECT_THAT(
      runQuery(index.qec(),
               "SELECT (COUNT(DISTINCT ?b) AS ?n) { ?b <ordinary> ?v }"),
      UnorderedElementsAreArray({"2"}));
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT (COUNT(DISTINCT ?t) AS ?n) { ?r <link> ?t }"),
              UnorderedElementsAreArray({"2"}));
  // Only the two links from the first file share their term.
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT ?r1 ?r2 { ?r1 <link> ?t . ?r2 <link> ?t "
                       "FILTER(STR(?r1) < STR(?r2)) }"),
              UnorderedElementsAreArray({"<rA1>\t<rA2>"}));
  // The component of each term is the ordinary blank node of its own file.
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT ?r ?v { ?r <link> ?t . ?t ql:tt-subject ?b . "
                       "?b <ordinary> ?v }"),
              UnorderedElementsAreArray(
                  {"<rA1>\t<valueA>", "<rA2>\t<valueA>", "<rB>\t<valueB>"}));
}

namespace {
constexpr std::string_view xsdPrefix =
    "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n";
}  // namespace

// Test that a literal object of a triple term has the same ID as the same
// literal as the object of an ordinary triple, both for a literal in the
// vocabulary and for a literal that is folded into its ID.
TEST(ReifiedTripleTermIndex, literalComponents) {
  // Each literal is the object of an ordinary triple `<ordinary> <name> ...`
  // and of the triple term linked from `<name>`, together with the datatype
  // of its ID.
  std::vector<std::tuple<std::string, std::string, Datatype>> literals{
      {"plain", "\"hello\"", Datatype::VocabIndex},
      {"english", "\"hello\"@en", Datatype::VocabIndex},
      {"german", "\"hello\"@de", Datatype::VocabIndex},
      {"custom", "\"hello\"^^<dt>", Datatype::VocabIndex},
      {"integer", "42", Datatype::Int},
      {"decimal", "3.5", Datatype::Double},
      {"double", "1.5e0", Datatype::Double},
      {"true", "true", Datatype::Bool},
      {"false", "false", Datatype::Bool},
      {"date", "\"2024-01-15\"^^xsd:date", Datatype::Date},
      {"dateTime", "\"2024-01-15T10:00:00Z\"^^xsd:dateTime", Datatype::Date}};
  std::string kb{xsdPrefix};
  std::vector<std::string> expected;
  for (const auto& [name, literal, datatype] : literals) {
    absl::StrAppend(&kb, "<ordinary> <", name, "> ", literal, " .\n<", name,
                    "> <link> <<( <s> <p> ", literal, " )>> .\n");
    expected.push_back(absl::StrCat("<", name, ">\t<", name, ">"));
  }
  TestIndexConfig config{kb};
  auto* qec = getQec(config);

  // Joining on the ID matches each term only with its own ordinary literal.
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?r ?q { ?r <link> ?t . ?t ql:tt-object ?o . "
                       "<ordinary> ?q ?o }"),
              UnorderedElementsAreArray(expected));
  for (const auto& [name, literal, datatype] : literals) {
    SCOPED_TRACE(literal);
    auto ids = idsOf(qec,
                     absl::StrCat("SELECT ?o { <", name,
                                  "> <link> ?t . ?t ql:tt-object ?o }"),
                     "?o");
    ASSERT_EQ(ids.size(), 1u);
    EXPECT_EQ(ids[0].getDatatype(), datatype);
  }
  EXPECT_EQ(numTermNodes(config), std::to_string(literals.size()));
}

// Test that two triple terms with literal objects are the same term exactly
// when QLever gives the two literals the same ID. For example,
// `"01"^^xsd:integer` and `"1"^^xsd:integer` are the same integer, but the
// integer 1 and the double 1.0 are different.
TEST(ReifiedTripleTermIndex, literalIdentity) {
  // Each literal is the object of an ordinary triple `<name> <value> ...` and
  // of the triple term linked from `<name>`.
  std::vector<std::pair<std::string, std::string>> literals{
      {"int01", "\"01\"^^xsd:integer"},
      {"int1", "\"1\"^^xsd:integer"},
      {"int2", "\"2\"^^xsd:integer"},
      {"double1", "\"1.0\"^^xsd:double"},
      {"a", "\"a\""},
      {"aString", "\"a\"^^xsd:string"},
      {"aEnglish", "\"a\"@en"},
      {"upperA", "\"A\""}};
  std::string kb{xsdPrefix};
  for (const auto& [name, literal] : literals) {
    absl::StrAppend(&kb, "<", name, "> <value> ", literal, " .\n<", name,
                    "> <link> <<( <s> <p> ", literal, " )>> .\n");
  }
  TestIndexConfig config{kb};
  auto* qec = getQec(config);

  // The same pairs of names share an ordinary object and a triple term.
  std::vector<std::string> samePairs{"<a>\t<aString>", "<int01>\t<int1>"};
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?a ?b { ?a <value> ?o . ?b <value> ?o "
                       "FILTER(STR(?a) < STR(?b)) }"),
              UnorderedElementsAreArray(samePairs));
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?a ?b { ?a <link> ?t . ?b <link> ?t "
                       "FILTER(STR(?a) < STR(?b)) }"),
              UnorderedElementsAreArray(samePairs));
  EXPECT_EQ(numTermNodes(config), "6");
}

// Test that a literal that only occurs inside a triple term gets its
// `ql:langtag` triple, which describes the literal, but no `ql:has-word`
// triples and no asserted triple, unlike an ordinary literal object.
TEST(ReifiedTripleTermIndex, literalComponentsInternalTriples) {
  TestIndexConfig config{
      "<ordinary> <value> \"asserted word\"@de .\n"
      "<r> <link> <<( <s> <p> \"quoted word\"@fr )>> .\n"};
  config.addHasWordTriples = true;
  auto* qec = getQec(config);
  auto langtag = [](std::string_view tag) {
    return absl::StrCat("<http://qlever.cs.uni-freiburg.de/builtin-functions/@",
                        tag, ">");
  };
  EXPECT_THAT(runQuery(qec, "SELECT ?o ?l { ?o ql:langtag ?l }"),
              UnorderedElementsAreArray(
                  {absl::StrCat("\"asserted word\"@de\t", langtag("de")),
                   absl::StrCat("\"quoted word\"@fr\t", langtag("fr"))}));
  EXPECT_THAT(runQuery(qec, "SELECT ?o { ?o ql:has-word \"word\" }"),
              UnorderedElementsAreArray({"\"asserted word\"@de"}));
  EXPECT_THAT(runQuery(qec, "SELECT ?s ?p ?o { ?s ?p \"quoted word\"@fr }"),
              ::testing::IsEmpty());
  // The quoted literal is still reachable via the hop.
  EXPECT_THAT(runQuery(qec, "SELECT ?o { <r> <link> ?t . ?t ql:tt-object ?o }"),
              UnorderedElementsAreArray({"\"quoted word\"@fr"}));
}

// Test that a language filter on the literal object of a triple term finds
// the literal also if it only occurs inside triple terms. The query planner
// implements `FILTER(LANG(?o) = "fr")` on the internal `ql:tt-object`
// predicate via the `ql:langtag` triple of `?o`.
TEST(ReifiedTripleTermIndex, languageFilterOnLiteralComponents) {
  auto* qec = getQec(
      TestIndexConfig{"<r1> <says> <<( <a> <name> \"quoted only\"@fr )>> .\n"
                      "<r2> <says> <<( <a> <name> \"both\"@fr )>> .\n"
                      "<r3> <says> <<( <a> <name> \"english\"@en )>> .\n"
                      "<a> <name> \"both\"@fr .\n"});
  std::string_view hop = "?r <says> ?t . ?t ql:tt-object ?o";
  std::vector<std::string> french{"<r1>\t\"quoted only\"@fr",
                                  "<r2>\t\"both\"@fr"};
  EXPECT_THAT(runQuery(qec, absl::StrCat("SELECT ?r ?o { ", hop,
                                         " FILTER(LANG(?o) = \"fr\") }")),
              UnorderedElementsAreArray(french));
  EXPECT_THAT(
      runQuery(qec, absl::StrCat("SELECT ?r ?o { ", hop,
                                 " FILTER(LANGMATCHES(LANG(?o), \"fr\")) }")),
      UnorderedElementsAreArray(french));
  EXPECT_THAT(runQuery(qec, absl::StrCat("SELECT ?r ?l { ", hop,
                                         " BIND(LANG(?o) AS ?l) }")),
              UnorderedElementsAreArray(
                  {"<r1>\t\"fr\"", "<r2>\t\"fr\"", "<r3>\t\"en\""}));
  // The same with the native syntax, where `?o` binds to the literals.
  EXPECT_THAT(runQuery(qec,
                       "SELECT ?r ?o { ?r <says> <<( <a> <name> ?o )>> "
                       "FILTER(LANG(?o) = \"fr\") }"),
              UnorderedElementsAreArray(french));
}

// Test that literal components, including externalized ones, and the identity
// of their triple terms survive building, closing and reopening an index from
// N-Quads.
TEST(ReifiedTripleTermIndex, literalComponentsAfterReopening) {
  constexpr std::string_view integer =
      "^^<http://www.w3.org/2001/XMLSchema#integer>";
  std::string nq =
      absl::StrCat("<ordinary> <value> \"text\"@de <g> .\n",
                   "<r1> <link> <<( <s> <p> \"text\"@de )>> <g> .\n",
                   "<r2> <link> <<( <s> <p> \"text\"@de )>> <g> .\n",
                   "<r3> <link> <<( <s> <p> \"01\"", integer, " )>> <g> .\n",
                   "<r4> <link> <<( <s> <p> \"1\"", integer, " )>> <g> .\n",
                   "<r5> <link> <<( <s> <p> \"only in a term\" )>> <g> .\n");
  // Without settings, all literals in the vocabulary are externalized.
  IndexFromFiles index{"ReifiedTripleTermIndex_literalsAfterReopening",
                       {{".nq", std::move(nq)}},
                       qlever::Filetype::NQuad,
                       2};

  EXPECT_THAT(index.buildLog_,
              HasSubstr("Number of RDF 1.2 triple terms: 3 [created 5 outer "
                        "triples and 9 `ql:tt-*` triples]"));
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT ?r ?o { ?r <link> ?t . ?t ql:tt-object ?o }"),
              UnorderedElementsAreArray(
                  {"<r1>\t\"text\"@de", "<r2>\t\"text\"@de", "<r3>\t1",
                   "<r4>\t1", "<r5>\t\"only in a term\""}));
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT ?r { ?r <link> ?t . ?t ql:tt-object ?o . "
                       "<ordinary> <value> ?o }"),
              UnorderedElementsAreArray({"<r1>", "<r2>"}));
  EXPECT_THAT(runQuery(index.qec(),
                       "SELECT ?a ?b { ?a <link> ?t . ?b <link> ?t "
                       "FILTER(STR(?a) < STR(?b)) }"),
              UnorderedElementsAreArray({"<r1>\t<r2>", "<r3>\t<r4>"}));
}
