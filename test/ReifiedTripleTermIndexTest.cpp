// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Prashanth Premakumar <prashanthp0703@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Tests for the experimental storage of RDF 1.2 reification statements
// `<r> rdf:reifies <<( <s> <p> <o> )>>` as one `rdf:reifies` triple to a
// triple-term node (a blank node that is numbered after the vocabulary merge)
// plus three internal component triples (see `appendReificationRows` in
// `index/IndexBuilderTypes.h`). The tests query the stored triples with
// hand-written SPARQL that spells out the extra hop via the internal `ql:tt-*`
// predicates.

#include <absl/strings/str_split.h>
#include <gmock/gmock.h>

#include "engine/ExportQueryExecutionTrees.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryPlanner.h"
#include "index/IndexRebuilder.h"
#include "index/TripleComponentConversions.h"
#include "util/GTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"
#include "util/LocalVocabTestHelpers.h"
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

// Run the SPARQL `query` on the index of the `qec` and return the result rows
// as TSV lines (without the header), so that they can be compared as a
// multiset.
std::vector<std::string> runQuery(QueryExecutionContext* qec,
                                  std::string_view query) {
  qec->clearCacheUnpinnedOnly();
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  QueryPlanner qp{qec, handle};
  auto pq = ad_utility::testing::parseQuery(absl::StrCat(prefixes, query));
  auto qet = qp.createExecutionTree(pq);
  ad_utility::Timer timer{ad_utility::Timer::Started};
  std::string tsv;
  for (const auto& block : ExportQueryExecutionTrees::computeResult(
           pq, *qet, ad_utility::MediaType::tsv, timer, std::move(handle))) {
    tsv += block;
  }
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
}  // namespace

// _____________________________________________________________________________
TEST(ReifiedTripleTermIndex, oneReifierOneTerm) {
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .");
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray({"<r1>\t<a>\t<p>\t<b>"}));
  EXPECT_EQ(numTermNodes(TestIndexConfig{kb}), "1");
}

// _____________________________________________________________________________
TEST(ReifiedTripleTermIndex, twoReifiersOneTerm) {
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r2> ", reifies, " <<( <a> <p> <b> )>> .");
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray(
                  {"<r1>\t<a>\t<p>\t<b>", "<r2>\t<a>\t<p>\t<b>"}));
  // Both reifiers point to the same node, which has one set of components.
  EXPECT_EQ(numTermNodes(TestIndexConfig{kb}), "1");
  EXPECT_THAT(runQuery(kb, "SELECT ?t ?s WHERE { ?t ql:tt-subject ?s }"),
              ::testing::SizeIs(1));
}

// _____________________________________________________________________________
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

// _____________________________________________________________________________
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

// _____________________________________________________________________________
TEST(ReifiedTripleTermIndex, duplicateStatements) {
  std::string statement =
      absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n");
  std::string kb =
      absl::StrCat(statement, statement, "<x> <y> <z> .\n", statement);
  // RDF graphs are sets, so the repeated statement is stored once.
  EXPECT_THAT(reifications(kb),
              UnorderedElementsAreArray({"<r1>\t<a>\t<p>\t<b>"}));
  EXPECT_THAT(runQuery(kb, "SELECT ?t ?c WHERE { ?t ql:tt-object ?c }"),
              ::testing::SizeIs(1));
}

// _____________________________________________________________________________
TEST(ReifiedTripleTermIndex, visibilityAndReopening) {
  std::string kb = absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> .\n",
                                "<r1> <source> <hr> .");
  // `makeTestIndex` builds the index and then loads it from disk (as a server
  // would), so this test also covers reopening.
  Index index =
      makeTestIndex("ReifiedTripleTermIndex_visibility", TestIndexConfig{kb});

  // The triple-term node is a blank node and has no entry in the vocabulary:
  // besides the input IRIs, only `rdf:reifies` and the three `ql:tt-*`
  // predicates were added.
  VocabIndex idx;
  EXPECT_TRUE(index.getVocab().getId("<a>", &idx));
  EXPECT_TRUE(index.getVocab().getId(std::string{reifies}, &idx));
  EXPECT_TRUE(
      index.getVocab().getId(std::string{TRIPLE_TERM_SUBJECT_PREDICATE}, &idx));
  EXPECT_THAT(runQuery(kb, "SELECT ?t WHERE { ?r rdf:reifies ?t }"),
              UnorderedElementsAreArray({"_:bn0"}));

  // Only the `rdf:reifies` triple and the ordinary triple are normal triples.
  // The contained triple `<a> <p> <b>` is not asserted.
  EXPECT_EQ(index.numTriples().normal, 2u);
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

// _____________________________________________________________________________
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

// _____________________________________________________________________________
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
  expectFailure("<r1> <says> <<( <a> <p> <b> )>> .",
                "only supported as the object of rdf:reifies, but the "
                "predicate is <says>");
  std::string r = absl::StrCat("<r1> ", reifies, " ");
  expectFailure(absl::StrCat(r, "<<( <a> <p> \"lit\" )>> ."),
                "the object of a triple term reified by <r1> is a literal");
  expectFailure(absl::StrCat(r, "<<( <a> <p> 42 )>> ."),
                "the object of a triple term reified by <r1> is a literal");
  expectFailure(absl::StrCat(r, "<<( _:b <p> <b> )>> ."),
                "the subject of a triple term reified by <r1> is a blank node");
  expectFailure(absl::StrCat(r, "<<( <a> <p> <<( <a> <p> <b> )>> )>> ."),
                "the object of a triple term reified by <r1> is a nested "
                "triple term");
}

// _____________________________________________________________________________
// Diagnostic, not a specification: the component triples are stored in the
// graph of their `rdf:reifies` triple. This test documents what the hop
// returns when the same triple term is reified in two named graphs.
TEST(ReifiedTripleTermIndex, namedGraphDiagnostic) {
  std::string nq =
      absl::StrCat("<r1> ", reifies, " <<( <a> <p> <b> )>> <g1> .\n", "<r2> ",
                   reifies, " <<( <a> <p> <b> )>> <g2> .\n");
  TestIndexConfig config{nq};
  config.indexType = qlever::Filetype::NQuad;
  // Inside `GRAPH ?g`, every link only meets the components of its own graph.
  EXPECT_THAT(
      runQuery(config, absl::StrCat("SELECT ?g ?r ?s WHERE { GRAPH ?g "
                                    "{ ",
                                    hop, "} }")),
      UnorderedElementsAreArray({"<g1>\t<r1>\t<a>", "<g2>\t<r2>\t<a>"}));
  // Outside of `GRAPH`, the query sees the union of all graphs. Each component
  // triple is stored once per graph, but a scan without the graph column drops
  // rows that differ only in the graph (see
  // `CompressedRelationReader::FilterDuplicatesAndGraphs`), so every link is
  // still reported exactly once.
  EXPECT_THAT(runQuery(config, absl::StrCat("SELECT ?r ?s WHERE { ", hop, "}")),
              UnorderedElementsAreArray({"<r1>\t<a>", "<r2>\t<a>"}));
  // The term node is shared across graphs, and each graph has its own copy of
  // the three component triples.
  EXPECT_EQ(numTermNodes(config), "1");
  EXPECT_THAT(
      runQuery(config,
               "SELECT ?g ?t ?s WHERE { GRAPH ?g { "
               "?t ql:tt-subject ?s } }"),
      UnorderedElementsAreArray({"<g1>\t_:bn0\t<a>", "<g2>\t_:bn0\t<a>"}));
}

// _____________________________________________________________________________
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
  auto termNodes = blankNodeIndices(
      runQuery(config, "SELECT DISTINCT ?t WHERE { ?r rdf:reifies ?t }"));
  // The four input blank nodes come first, the two triple terms follow.
  EXPECT_THAT(inputBlankNodes, UnorderedElementsAreArray({0u, 1u, 2u, 3u}));
  EXPECT_THAT(termNodes, UnorderedElementsAreArray({4u, 5u}));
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
  // from updates) are allocated after the triple terms.
  auto* blankNodeManager = getQec(config)->getIndex().getBlankNodeManager();
  EXPECT_EQ(blankNodeManager->minIndex_, 6u);
  ad_utility::BlankNodeManager::LocalBlankNodeManager local{blankNodeManager};
  EXPECT_GE(local.getId(), 6u);
}

// _____________________________________________________________________________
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
  EXPECT_THAT(runQuery(kb,
                       "SELECT ?t ?s ?p ?o WHERE { ?t ql:tt-subject ?s . "
                       "?t ql:tt-predicate ?p . ?t ql:tt-object ?o }"),
              UnorderedElementsAreArray(
                  {"_:bn0\t<a>\t<p>\t<b>", "_:bn1\t<a>\t<p>\t<c>",
                   "_:bn2\t<a>\t<q>\t<b>", "_:bn3\t<b>\t<p>\t<a>"}));
}

// _____________________________________________________________________________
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

// _____________________________________________________________________________
// Rebuilding an index from its updates (`materializeToIndex`) keeps the
// triple-term nodes, which are part of the original index, and remaps the
// blank nodes of the updates to indices after them. Triple terms in updates
// are not supported yet, so the updates are ordinary triples.
TEST(ReifiedTripleTermIndex, rebuildFromUpdates) {
  std::string kb = absl::StrCat("_:b1 <p> <x> .\n", "<r1> ", reifies,
                                " <<( <a> <p> <b> )>> .\n", "<r2> ", reifies,
                                " <<( <a> <p> <b> )>> .\n", "<r1> ", reifies,
                                " <<( <c> <q> <d> )>> .\n");
  std::string base = "ReifiedTripleTermIndex_rebuild";
  Index index = makeTestIndex(base, TestIndexConfig{kb});
  // `_:b1` is blank node 0, the two triple terms are 1 and 2.
  ASSERT_EQ(index.getBlankNodeManager()->minIndex_, 3u);

  // Insert `<r1> <p> _:new` and `_:new <p> <aaa>` with a new blank node and a
  // new IRI, which sorts before all other words, so that the rebuild has to
  // change the `Id`s of all the components of the triple terms.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  // A blank node of an update is any blank node outside of the index, which
  // `insertTriples` maps to a new blank node owned by the updates.
  Id updateBlankNode =
      Id::makeFromBlankNodeIndex(BlankNodeIndex::make(1'000'000));
  LocalVocab updateVocab = ad_utility::testing::makeLocalVocab();
  Id newIri =
      Id::makeFromLocalVocabIndex(updateVocab.getIndexAndAddIfNotContained(
          ad_utility::testing::iriLocalVocabEntry(
              "<aaa>", index.getLocalVocabContext())));
  index.deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    auto id = [&index](std::string_view iri) {
      return toValueId(
                 TripleComponent{
                     ad_utility::triple_component::Iri::fromIriref(iri)},
                 index)
          .value();
    };
    Id g = id(DEFAULT_GRAPH_IRI);
    deltaTriples.insertTriples(
        cancellationHandle,
        {IdTriple<0>{std::array{id("<r1>"), id("<p>"), updateBlankNode, g}},
         IdTriple<0>{std::array{updateBlankNode, id("<p>"), newIri, g}}});
  });
  auto [state, vocab, blankNodes] =
      index.deltaTriplesManager()
          .getCurrentLocatedTriplesSharedStateWithVocab();
  std::string newIndexName = base + "_rebuilt";
  absl::Cleanup removeIndexFiles{[&newIndexName] {
    ad_utility::testing::deleteTestIndexFiles(newIndexName);
  }};
  qlever::materializeToIndex(index.getImpl(), newIndexName, state, vocab,
                             blankNodes, cancellationHandle,
                             ad_utility::testing::multiThreadExecutor(),
                             newIndexName + ".log");

  // Reopen the rebuilt index and query it.
  auto rebuilt =
      std::make_shared<Index>(ad_utility::makeUnlimitedAllocator<Id>());
  rebuilt->createFromOnDiskIndex(newIndexName, false);
  QueryResultCache cache;
  NamedResultCache namedCache;
  auto allocator = ad_utility::makeUnlimitedAllocator<Id>();
  QueryExecutionContext qec{rebuilt,
                            &cache,
                            allocator,
                            &namedCache,
                            std::make_shared<MaterializedViewsManager>(),
                            ad_utility::testing::singleThreadExecutor()};

  // The reifiers, the triple-term nodes, and their components are unchanged.
  EXPECT_THAT(
      runQuery(&qec, absl::StrCat("SELECT ?r ?t ?s ?p ?o WHERE { ", hop, "}")),
      UnorderedElementsAreArray({"<r1>\t_:bn1\t<a>\t<p>\t<b>",
                                 "<r2>\t_:bn1\t<a>\t<p>\t<b>",
                                 "<r1>\t_:bn2\t<c>\t<q>\t<d>"}));
  EXPECT_THAT(runQuery(&qec, "SELECT ?t ?c WHERE { ?t ql:tt-object ?c }"),
              UnorderedElementsAreArray({"_:bn1\t<b>", "_:bn2\t<d>"}));
  // The blank node of the update gets the first index after the triple terms,
  // the input blank node keeps its index, and the new IRI is found.
  EXPECT_THAT(
      runQuery(&qec, "SELECT ?y ?z WHERE { ?y <p> ?z }"),
      UnorderedElementsAreArray({"_:bn0\t<x>", "<r1>\t_:bn3", "_:bn3\t<aaa>"}));
  EXPECT_THAT(runQuery(&qec, "SELECT ?y WHERE { <r1> <p> ?y }"),
              UnorderedElementsAreArray({"_:bn3"}));
  // New blank nodes of the rebuilt index are allocated after all of these.
  auto* blankNodeManager = rebuilt->getBlankNodeManager();
  EXPECT_EQ(blankNodeManager->minIndex_,
            3u + ad_utility::BlankNodeManager::blockSize_);
  ad_utility::BlankNodeManager::LocalBlankNodeManager local{blankNodeManager};
  EXPECT_GE(local.getId(), 3u + ad_utility::BlankNodeManager::blockSize_);
}
