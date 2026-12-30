// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2024 - 2025 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>, UFR
// 2024 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_split.h>
#include <gtest/gtest.h>

#include "./DeltaTriplesTestHelpers.h"
#include "./ValueIdTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IndexTestHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "./util/ParsedQueryTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "./util/TripleComponentTestHelpers.h"
#include "backports/filesystem.h"
#include "engine/ExecuteUpdate.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryPlanner.h"
#include "index/DeltaTriples.h"
#include "index/IndexImpl.h"
#include "index/Permutation.h"
#include "index/TripleComponentConversions.h"
#include "parser/RdfParser.h"
#include "parser/Tokenizer.h"
#include "util/FilesystemHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"

using ad_utility::testing::makeLocalVocab;

using ad_utility::testing::iriLocalVocabEntry;
using ad_utility::testing::localVocabEntry;
using ad_utility::testing::localVocabEntryFromStringRepresentation;

namespace {
using namespace deltaTriplesTestHelpers;
using ad_utility::testing::encodedIriManager;

constexpr auto iri = [](std::string_view s) -> TripleComponent {
  return TripleComponent{ad_utility::testing::iri(s)};
};

constexpr auto lit = [](std::string s) -> TripleComponent {
  return TripleComponent{TripleComponent::Literal::fromStringRepresentation(s)};
};
}  // namespace

// Fixture that sets up a test index.
class DeltaTriplesTest : public ::testing::Test {
 protected:
  // The triples in our test index (as a `std::vector` so that we have easy
  // access to each triple separately in the tests below).
  static constexpr const char* testTurtle =
      "<a> <upp> <A> . "
      "<b> <upp> <B> . "
      "<c> <upp> <C> . "
      "<A> <low> <a> . "
      "<B> <low> <b> . "
      "<C> <low> <c> . "
      "<a> <next> <b> . "
      "<b> <next> <c> . "
      "<A> <next> <B> . "
      "<B> <next> <C> . "
      "<b> <prev> <a> . "
      "<c> <prev> <b> . "
      "<B> <prev> <A> . "
      "<C> <prev> <B> . "
      "<anon> <x> _:blubb";

  // Query execution context with index for testing, see `IndexTestHelpers.h`.
  QueryExecutionContext* testQec = ad_utility::testing::getQec(testTurtle);

  // Make `TurtleTriple` from given Turtle input.
  std::vector<TurtleTriple> makeTurtleTriples(
      const std::vector<std::string>& turtles) {
    RdfStringParser<TurtleParser<Tokenizer>> parser{encodedIriManager()};
    ql::ranges::for_each(turtles, [&parser](const std::string& turtle) {
      parser.parseUtf8String(turtle);
    });
    AD_CONTRACT_CHECK(parser.getTriples().size() == turtles.size());
    return parser.getTriples();
  }

  // Make `IdTriple` from given Turtle input (the LocalVocab is not `const`
  // because we might change it).
  std::vector<IdTriple<0>> makeIdTriples(
      const IndexImpl& index, LocalVocab& localVocab,
      const std::vector<std::string>& turtles) {
    auto toID = [&localVocab, &index](TurtleTriple triple) {
      // The RdfStringParser returns temporary internal IDs for the default
      // graph. Detect this and overwrite with the Iri which gets looked up for
      // the correct ID.
      if (triple.graphIri_ == qlever::specialIds().at(DEFAULT_GRAPH_IRI)) {
        triple.graphIri_ = TripleComponent(
            TripleComponent::Iri::fromIriref(DEFAULT_GRAPH_IRI));
      }
      std::array<Id, 4> ids{
          toValueId(std::move(triple.subject_), index, localVocab),
          toValueId(TripleComponent(triple.predicate_), index, localVocab),
          toValueId(std::move(triple.object_), index, localVocab),
          toValueId(std::move(triple.graphIri_), index, localVocab)};
      return IdTriple<0>(ids);
    };
    return ad_utility::transform(
        makeTurtleTriples(turtles),
        [&toID](TurtleTriple triple) { return toID(std::move(triple)); });
  }
};

// Test clear after inserting or deleting a few triples.
TEST_F(DeltaTriplesTest, clear) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex();
  auto& localVocab = deltaTriples.localVocab();

  EXPECT_THAT(deltaTriples, NumTriples(0, 0, 0));

  // Insert then clear.
  deltaTriples.insertTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<a> <UPP> <A>"}));
  deltaTriples.insertInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-a> <internal-UPP> <internal-A>"}));

  EXPECT_THAT(deltaTriples, NumTriples(1, 0, 1, 1, 0));

  deltaTriples.clear();

  EXPECT_THAT(deltaTriples, NumTriples(0, 0, 0, 0, 0));

  // Delete, insert and then clear.
  deltaTriples.deleteTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<A> <low> <a>"}));
  deltaTriples.deleteInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-A> <internal-low> <internal-a>"}));
  EXPECT_THAT(deltaTriples, NumTriples(0, 1, 1, 0, 1));

  deltaTriples.insertTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<a> <UPP> <A>"}));
  deltaTriples.insertInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-a> <internal-UPP> <internal-A>"}));

  EXPECT_THAT(deltaTriples, NumTriples(1, 1, 2, 1, 1));

  // Clearing changes the index of the located triples, so that results that
  // are cached for the previous index are not reused.
  const size_t indexBeforeClear =
      deltaTriples.getLocatedTriplesSharedStateCopy()->index_;
  deltaTriples.clear();
  EXPECT_GT(deltaTriples.getLocatedTriplesSharedStateCopy()->index_,
            indexBeforeClear);

  EXPECT_THAT(deltaTriples, NumTriples(0, 0, 0, 0, 0));
}

TEST_F(DeltaTriplesTest, insertTriplesAndDeleteTriples) {
  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex();
  auto& localVocab = deltaTriples.localVocab();

  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  auto TriplesAreStr = [this, &index,
                        &localVocab](const std::vector<std::string>& triples) {
    return testing::UnorderedElementsAreArray(
        makeIdTriples(index, localVocab, triples));
  };
  // A matcher that checks the state of a `DeltaTriples`:
  // - `numInserted()` and `numDeleted()` and the derived `getCounts()`
  // - `numTriples()` for all `LocatedTriplesPerBlock`
  // - the inserted and deleted triples (unordered)
  auto StateIs = [&TriplesAreStr](
                     size_t numInserted, size_t numDeleted,
                     size_t numTriplesInAllPermutations,
                     size_t numInternalInserted, size_t numInternalDeleted,
                     const std::vector<std::string>& inserted,
                     const std::vector<std::string>& deleted,
                     const std::vector<std::string>& internalInserted,
                     const std::vector<std::string>& internalDeleted)
      -> testing::Matcher<const DeltaTriples&> {
    using ::testing::AllOf;
    using TriplesNormal = DeltaTriples::TriplesSets<false>;
    using TriplesInternal = DeltaTriples::TriplesSets<true>;
    return AllOf(
        NumTriples(numInserted, numDeleted, numTriplesInAllPermutations,
                   numInternalInserted, numInternalDeleted),
        AD_FIELD(DeltaTriples, triplesSetsNormal_,
                 AllOf(AD_FIELD(TriplesNormal, triplesInserted_,
                                TriplesAreStr(inserted)),
                       AD_FIELD(TriplesNormal, triplesDeleted_,
                                TriplesAreStr(deleted)))),
        AD_FIELD(DeltaTriples, triplesSetsInternal_,
                 AllOf(AD_FIELD(TriplesInternal, triplesInserted_,
                                TriplesAreStr(internalInserted)),
                       AD_FIELD(TriplesInternal, triplesDeleted_,
                                TriplesAreStr(internalDeleted)))));
  };

  EXPECT_THAT(deltaTriples, StateIs(0, 0, 0, 0, 0, {}, {}, {}, {}));

  // Inserting triples.
  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<A> <B> <C>", "<A> <B> <D>"}));
  EXPECT_THAT(
      deltaTriples,
      StateIs(2, 0, 2, 0, 0, {"<A> <B> <C>", "<A> <B> <D>"}, {}, {}, {}));

  // We only locate triples in a Block but don't resolve whether they exist.
  // Inserting triples that exist in the index works normally.
  deltaTriples.insertTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<A> <low> <a>"}));
  EXPECT_THAT(
      deltaTriples,
      StateIs(3, 0, 3, 0, 0, {"<A> <B> <C>", "<A> <B> <D>", "<A> <low> <a>"},
              {}, {}, {}));

  // Insert more triples.
  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<B> <C> <D>", "<B> <D> <C>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 0, 5, 0, 0,
                      {"<A> <B> <C>", "<A> <B> <D>", "<B> <C> <D>",
                       "<B> <D> <C>", "<A> <low> <a>"},
                      {}, {}, {}));

  // Inserting already inserted triples has no effect.
  deltaTriples.insertTriples(cancellationHandle,
                             makeIdTriples(index, localVocab, {"<A> <B> <C>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 0, 5, 0, 0,
                      {"<A> <B> <C>", "<A> <B> <D>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {}, {}, {}));

  // Deleting a previously inserted triple removes it from the inserted
  // triples and adds it to the deleted ones.
  deltaTriples.deleteTriples(cancellationHandle,
                             makeIdTriples(index, localVocab, {"<A> <B> <D>"}));
  EXPECT_THAT(deltaTriples, StateIs(4, 1, 5, 0, 0,
                                    {"<A> <B> <C>", "<B> <C> <D>",
                                     "<A> <low> <a>", "<B> <D> <C>"},
                                    {"<A> <B> <D>"}, {}, {}));

  // Deleting triples.
  deltaTriples.deleteTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<A> <next> <B>", "<B> <next> <C>"}));
  EXPECT_THAT(
      deltaTriples,
      StateIs(4, 3, 7, 0, 0,
              {"<A> <B> <C>", "<B> <C> <D>", "<A> <low> <a>", "<B> <D> <C>"},
              {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>"}, {}, {}));

  // Deleting non-existent triples.
  deltaTriples.deleteTriples(cancellationHandle,
                             makeIdTriples(index, localVocab, {"<A> <B> <F>"}));
  EXPECT_THAT(
      deltaTriples,
      StateIs(
          4, 4, 8, 0, 0,
          {"<A> <B> <C>", "<B> <C> <D>", "<A> <low> <a>", "<B> <D> <C>"},
          {"<A> <B> <D>", "<A> <B> <F>", "<A> <next> <B>", "<B> <next> <C>"},
          {}, {}));

  // Deleting triples (the order of the triples is irrelevant).
  deltaTriples.deleteTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<C> <prev> <B>", "<B> <prev> <A>"}));
  EXPECT_THAT(
      deltaTriples,
      StateIs(4, 6, 10, 0, 0,
              {"<A> <B> <C>", "<B> <C> <D>", "<A> <low> <a>", "<B> <D> <C>"},
              {"<A> <B> <D>", "<A> <B> <F>", "<A> <next> <B>", "<B> <next> <C>",
               "<C> <prev> <B>", "<B> <prev> <A>"},
              {}, {}));

  // Deleting previously deleted triples.
  deltaTriples.deleteTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<A> <next> <B>"}));
  EXPECT_THAT(
      deltaTriples,
      StateIs(4, 6, 10, 0, 0,
              {"<A> <B> <C>", "<B> <C> <D>", "<A> <low> <a>", "<B> <D> <C>"},
              {"<A> <B> <D>", "<A> <B> <F>", "<A> <next> <B>", "<B> <next> <C>",
               "<C> <prev> <B>", "<B> <prev> <A>"},
              {}, {}));

  // Inserting previously deleted triple.
  deltaTriples.insertTriples(cancellationHandle,
                             makeIdTriples(index, localVocab, {"<A> <B> <F>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 5, 10, 0, 0,
                      {"<A> <B> <C>", "<A> <B> <F>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>",
                       "<C> <prev> <B>", "<B> <prev> <A>"},
                      {}, {}));

  // Insert new internal triple.
  deltaTriples.insertInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-A> <internal-B> <internal-F>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 5, 10, 1, 0,
                      {"<A> <B> <C>", "<A> <B> <F>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>",
                       "<C> <prev> <B>", "<B> <prev> <A>"},
                      {"<internal-A> <internal-B> <internal-F>"}, {}));

  // Remove "existing" internal triple.
  deltaTriples.deleteInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-C> <internal-D> <internal-E>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 5, 10, 1, 1,
                      {"<A> <B> <C>", "<A> <B> <F>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>",
                       "<C> <prev> <B>", "<B> <prev> <A>"},
                      {"<internal-A> <internal-B> <internal-F>"},
                      {"<internal-C> <internal-D> <internal-E>"}));

  // Remove previously inserted internal triple.
  deltaTriples.deleteInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-A> <internal-B> <internal-F>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 5, 10, 0, 2,
                      {"<A> <B> <C>", "<A> <B> <F>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>",
                       "<C> <prev> <B>", "<B> <prev> <A>"},
                      {},
                      {"<internal-A> <internal-B> <internal-F>",
                       "<internal-C> <internal-D> <internal-E>"}));

  // Remove previously removes internal triple again.
  deltaTriples.deleteInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-C> <internal-D> <internal-E>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 5, 10, 0, 2,
                      {"<A> <B> <C>", "<A> <B> <F>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>",
                       "<C> <prev> <B>", "<B> <prev> <A>"},
                      {},
                      {"<internal-A> <internal-B> <internal-F>",
                       "<internal-C> <internal-D> <internal-E>"}));

  // Inserting previously deleted internal triple.
  deltaTriples.insertInternalTriplesForTesting(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<internal-C> <internal-D> <internal-E>"}));
  EXPECT_THAT(deltaTriples,
              StateIs(5, 5, 10, 1, 1,
                      {"<A> <B> <C>", "<A> <B> <F>", "<B> <C> <D>",
                       "<A> <low> <a>", "<B> <D> <C>"},
                      {"<A> <B> <D>", "<A> <next> <B>", "<B> <next> <C>",
                       "<C> <prev> <B>", "<B> <prev> <A>"},
                      {"<internal-C> <internal-D> <internal-E>"},
                      {"<internal-A> <internal-B> <internal-F>"}));

  deltaTriples.clear();
  // Test internal language filter triples are inserted correctly.
  auto toId = [&index, &localVocab](TripleComponent& component) {
    return toValueId(std::move(component), index, localVocab);
  };

  Id graphId = [&index]() {
    auto graphOpt = toValueId(
        TripleComponent(TripleComponent::Iri::fromIriref(DEFAULT_GRAPH_IRI)),
        index);
    AD_CORRECTNESS_CHECK(graphOpt.has_value());
    return graphOpt.value();
  }();
  auto keysMatch =
      [&toId,
       graphId](std::vector<std::array<TripleComponent, 3>> tripleComponents) {
        std::vector<::testing::internal::EqMatcher<IdTriple<0>>> keys;
        for (auto& [subject, predicate, object] : tripleComponents) {
          keys.push_back(::testing::Eq(IdTriple<0>{
              {toId(subject), toId(predicate), toId(object), graphId}}));
        }
        return ::testing::UnorderedElementsAreArray(keys);
      };
  auto TriplesAre =
      [&keysMatch](std::vector<std::array<TripleComponent, 3>> inserted,
                   std::vector<std::array<TripleComponent, 3>> deleted,
                   std::vector<std::array<TripleComponent, 3>> internalInserted,
                   std::vector<std::array<TripleComponent, 3>> internalDeleted)
      -> testing::Matcher<const DeltaTriples&> {
    using ::testing::AllOf;
    using TriplesNormal = DeltaTriples::TriplesSets<false>;
    using TriplesInternal = DeltaTriples::TriplesSets<true>;
    return AllOf(
        AD_FIELD(DeltaTriples, triplesSetsNormal_,
                 AllOf(AD_FIELD(TriplesNormal, triplesInserted_,
                                keysMatch(std::move(inserted))),
                       AD_FIELD(TriplesNormal, triplesDeleted_,
                                keysMatch(std::move(deleted))))),
        AD_FIELD(DeltaTriples, triplesSetsInternal_,
                 AllOf(AD_FIELD(TriplesInternal, triplesInserted_,
                                keysMatch(std::move(internalInserted))),
                       AD_FIELD(TriplesInternal, triplesDeleted_,
                                keysMatch(std::move(internalDeleted))))));
  };

  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<a> <b> 1", "<a> <b> \"abc\"", "<a> <b> \"abc\"@de",
                     "<a> <b> \"abc\"@en",
                     "<a> <b> \"abc\"^^<http://example.com/datatype>",
                     "<a> <b> <abc>", "<a> <other> \"def\"@de",
                     "<a> <other> \"def\"@es", "<other> <a> \"def\"@es"}));
  auto a = iri("<a>");
  auto b = iri("<b>");
  auto lp = iri(LANGUAGE_PREDICATE);
  auto de =
      TripleComponent{ad_utility::triple_component::Iri::fromLangtag("de")};
  auto en =
      TripleComponent{ad_utility::triple_component::Iri::fromLangtag("en")};
  auto es =
      TripleComponent{ad_utility::triple_component::Iri::fromLangtag("es")};
  EXPECT_THAT(deltaTriples,
              TriplesAre({{a, b, TripleComponent{1}},
                          {a, b, lit("\"abc\"")},
                          {a, b, lit("\"abc\"@de")},
                          {a, b, lit("\"abc\"@en")},
                          {a, b, lit("\"abc\"^^<http://example.com/datatype>")},
                          {a, b, iri("<abc>")},
                          {a, iri("<other>"), lit("\"def\"@de")},
                          {a, iri("<other>"), lit("\"def\"@es")},
                          {iri("<other>"), a, lit("\"def\"@es")}},
                         {},
                         {{lit("\"abc\"@de"), lp, de},
                          {lit("\"abc\"@en"), lp, en},
                          {lit("\"def\"@de"), lp, de},
                          {lit("\"def\"@es"), lp, es},
                          {a, iri("@de@<b>"), lit("\"abc\"@de")},
                          {a, iri("@en@<b>"), lit("\"abc\"@en")},
                          {a, iri("@de@<other>"), lit("\"def\"@de")},
                          {a, iri("@es@<other>"), lit("\"def\"@es")},
                          {iri("<other>"), iri("@es@<a>"), lit("\"def\"@es")}},
                         {}));

  deltaTriples.deleteTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<a> <b> 1", "<a> <b> \"abc\"", "<a> <b> \"abc\"@de",
                     "<a> <b> \"abc\"@en",
                     "<a> <b> \"abc\"^^<http://example.com/datatype>",
                     "<a> <b> <abc>", "<a> <other> \"def\"@de",
                     "<a> <other> \"def\"@es", "<other> <a> \"def\"@es"}));
  EXPECT_THAT(
      deltaTriples,
      TriplesAre({},
                 {{a, b, TripleComponent{1}},
                  {a, b, lit("\"abc\"")},
                  {a, b, lit("\"abc\"@de")},
                  {a, b, lit("\"abc\"@en")},
                  {a, b, lit("\"abc\"^^<http://example.com/datatype>")},
                  {a, b, iri("<abc>")},
                  {a, iri("<other>"), lit("\"def\"@de")},
                  {a, iri("<other>"), lit("\"def\"@es")},
                  {iri("<other>"), a, lit("\"def\"@es")}},
                 {{lit("\"abc\"@de"), lp, de},
                  {lit("\"abc\"@en"), lp, en},
                  {lit("\"def\"@de"), lp, de},
                  {lit("\"def\"@es"), lp, es}},
                 {{a, iri("@de@<b>"), lit("\"abc\"@de")},
                  {a, iri("@en@<b>"), lit("\"abc\"@en")},
                  {a, iri("@de@<other>"), lit("\"def\"@de")},
                  {a, iri("@es@<other>"), lit("\"def\"@es")},
                  {iri("<other>"), iri("@es@<a>"), lit("\"def\"@es")}}));
}

// Test that for an index with `ql:has-word` triples, inserting a triple with a
// literal object also inserts the `ql:has-word` triples of that literal.
TEST_F(DeltaTriplesTest, insertTriplesAddsHasWordTriples) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  // A matcher for the inserted and deleted internal triples of a
  // `DeltaTriples`, each given by four `TripleComponent`s (the fourth is the
  // graph, or the term frequency for a `ql:has-word` triple).
  using Quads = std::vector<std::array<TripleComponent, 4>>;
  auto internalTriplesAre =
      [](const IndexImpl& index, LocalVocab& localVocab, Quads inserted,
         Quads deleted) -> testing::Matcher<const DeltaTriples&> {
    auto toIdTriples = [&index, &localVocab](Quads& quads) {
      std::vector<IdTriple<0>> result;
      for (auto& quad : quads) {
        std::array<Id, 4> ids;
        ql::ranges::transform(quad, ids.begin(), [&](TripleComponent& c) {
          return toValueId(std::move(c), index, localVocab);
        });
        result.emplace_back(ids);
      }
      return result;
    };
    using TriplesInternal = DeltaTriples::TriplesSets<true>;
    return AD_FIELD(
        DeltaTriples, triplesSetsInternal_,
        testing::AllOf(
            AD_FIELD(TriplesInternal, triplesInserted_,
                     testing::UnorderedElementsAreArray(toIdTriples(inserted))),
            AD_FIELD(
                TriplesInternal, triplesDeleted_,
                testing::UnorderedElementsAreArray(toIdTriples(deleted)))));
  };

  // An index with `ql:has-word` triples. Its data has no words, so that the
  // predicate `ql:has-word` is not in its vocabulary.
  ad_utility::testing::TestIndexConfig config{"<x> <label> 42"};
  config.addHasWordTriples = true;
  const IndexImpl& index =
      ad_utility::testing::getQec(config)->getIndex().getImpl();
  DeltaTriples deltaTriples(index);
  auto& localVocab = deltaTriples.localVocab();
  auto a = iri("<a>");
  auto hasWord = iri(HAS_WORD_PREDICATE);
  auto graph = iri(DEFAULT_GRAPH_IRI);
  auto en =
      TripleComponent{ad_utility::triple_component::Iri::fromLangtag("en")};
  // The triples to insert and delete, sorted (as `insertTriples` and
  // `deleteTriples` require).
  auto triples = makeIdTriples(
      index, localVocab,
      {"<a> <b> \"Hello World hello\"", "<a> <c> \"Hello World hello\"",
       "<a> <b> \"abc\"@en", "<a> <b> 1", "<a> <b> <abc>"});
  ql::ranges::sort(triples);

  // Inserting the triples adds one `ql:has-word` triple per distinct normalized
  // word of each literal object, with the term frequency in the graph column.
  // The literal that is the object of two triples gets its `ql:has-word`
  // triples only once, the literal with a language tag gets them in addition
  // to the language filter triples, and non-literal objects get nothing.
  deltaTriples.insertTriples(cancellationHandle, triples);
  Quads hasWordAndLangtagTriples{
      {lit("\"Hello World hello\""), hasWord, lit("\"hello\""),
       TripleComponent{2}},
      {lit("\"Hello World hello\""), hasWord, lit("\"world\""),
       TripleComponent{1}},
      {lit("\"abc\"@en"), hasWord, lit("\"abc\""), TripleComponent{1}},
      {lit("\"abc\"@en"), iri(LANGUAGE_PREDICATE), en, graph}};
  std::array<TripleComponent, 4> langPredicateTriple{a, iri("@en@<b>"),
                                                     lit("\"abc\"@en"), graph};
  Quads allInternalTriples = hasWordAndLangtagTriples;
  allInternalTriples.push_back(langPredicateTriple);
  EXPECT_THAT(deltaTriples,
              internalTriplesAre(index, localVocab, allInternalTriples, {}));

  // Deleting the triples again deletes only the triple with the
  // language-tagged predicate. The `ql:has-word` and `ql:langtag` triples
  // stay, because the literal might still be the object of other triples.
  deltaTriples.deleteTriples(cancellationHandle, triples);
  EXPECT_THAT(deltaTriples,
              internalTriplesAre(index, localVocab, hasWordAndLangtagTriples,
                                 {langPredicateTriple}));

  // For an index without `ql:has-word` triples, inserting a literal without a
  // language tag adds no internal triples.
  const IndexImpl& indexWithoutHasWord = testQec->getIndex().getImpl();
  DeltaTriples deltaTriplesWithoutHasWord(indexWithoutHasWord);
  auto& localVocabWithoutHasWord = deltaTriplesWithoutHasWord.localVocab();
  deltaTriplesWithoutHasWord.insertTriples(
      cancellationHandle,
      makeIdTriples(indexWithoutHasWord, localVocabWithoutHasWord,
                    {"<a> <b> \"Hello World hello\""}));
  EXPECT_THAT(deltaTriplesWithoutHasWord,
              internalTriplesAre(indexWithoutHasWord, localVocabWithoutHasWord,
                                 {}, {}));

  // For an index with the normalization `lowercase-no-accents`, the words of an
  // inserted literal are normalized without accents, as in the index builder.
  ad_utility::testing::TestIndexConfig configNoAccents{"<x> <label> 43"};
  configNoAccents.addHasWordTriples = true;
  configNoAccents.hasWordNormalization =
      ad_utility::HasWordNormalization::LowercaseNoAccents;
  const IndexImpl& indexNoAccents =
      ad_utility::testing::getQec(configNoAccents)->getIndex().getImpl();
  DeltaTriples deltaTriplesNoAccents(indexNoAccents);
  auto& localVocabNoAccents = deltaTriplesNoAccents.localVocab();
  deltaTriplesNoAccents.insertTriples(
      cancellationHandle,
      makeIdTriples(indexNoAccents, localVocabNoAccents, {"<a> <b> \"Café\""}));
  EXPECT_THAT(deltaTriplesNoAccents,
              internalTriplesAre(indexNoAccents, localVocabNoAccents,
                                 {{lit("\"Café\""), hasWord, lit("\"cafe\""),
                                   TripleComponent{1}}},
                                 {}));

  // For an index with `ql:has-word` triples restricted to the predicate
  // `<label>`, only the literals that are inserted as the object of a triple
  // with that predicate get `ql:has-word` triples, also if the same literal is
  // inserted with another predicate before (`<b>` and `<label>` are both in the
  // vocabulary of the index, so the triple with `<b>` comes first).
  ad_utility::testing::TestIndexConfig configRestricted{
      "<x> <b> 44 . <x> <label> 44"};
  configRestricted.addHasWordTriples = true;
  configRestricted.hasWordRestrictPredicates = {"<label>"};
  const IndexImpl& indexRestricted =
      ad_utility::testing::getQec(configRestricted)->getIndex().getImpl();
  DeltaTriples deltaTriplesRestricted(indexRestricted);
  auto& localVocabRestricted = deltaTriplesRestricted.localVocab();
  auto triplesRestricted = makeIdTriples(
      indexRestricted, localVocabRestricted,
      {"<a> <b> \"abc\"", "<a> <label> \"abc\"", "<a> <b> \"def\""});
  ql::ranges::sort(triplesRestricted);
  deltaTriplesRestricted.insertTriples(cancellationHandle, triplesRestricted);
  Quads restrictedHasWordTriples{
      {lit("\"abc\""), hasWord, lit("\"abc\""), TripleComponent{1}}};
  EXPECT_THAT(deltaTriplesRestricted,
              internalTriplesAre(indexRestricted, localVocabRestricted,
                                 restrictedHasWordTriples, {}));

  // A triple whose predicate is not an IRI (an update can bind a variable in
  // the predicate position to any value) adds no internal triples.
  auto tripleWithIntPredicate = makeIdTriples(
      indexRestricted, localVocabRestricted, {"<a> <b> \"ghi\"@en"});
  tripleWithIntPredicate.at(0).ids().at(1) = Id::makeFromInt(42);
  deltaTriplesRestricted.insertTriples(cancellationHandle,
                                       tripleWithIntPredicate);
  EXPECT_THAT(deltaTriplesRestricted,
              internalTriplesAre(indexRestricted, localVocabRestricted,
                                 restrictedHasWordTriples, {}));
}

// Test that a literal inserted by an update can be found via `ql:has-word`.
TEST_F(DeltaTriplesTest, hasWordTriplesForUpdatedLiterals) {
  // An index with `ql:has-word` triples (an own one, because the updates
  // modify its delta triples).
  ad_utility::testing::TestIndexConfig config{"<x> <label> \"alpha beta\""};
  config.addHasWordTriples = true;
  auto index = std::make_shared<Index>(ad_utility::testing::makeTestIndex(
      "hasWordTriplesForUpdatedLiterals", std::move(config)));
  QueryResultCache cache;
  NamedResultCache namedResultCache;
  QueryExecutionContext qec{index,
                            &cache,
                            ad_utility::testing::makeAllocator(),
                            &namedResultCache,
                            std::make_shared<MaterializedViewsManager>(),
                            ad_utility::testing::singleThreadExecutor()};
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  // Run `query` on the current delta triples and return the rows of its result
  // as TSV lines (without the header).
  auto runQuery = [&](const std::string& query) {
    cache.clearAll();
    qec.setLocatedTriplesForEvaluation(
        index->deltaTriplesManager().getCurrentLocatedTriplesSharedState());
    auto parsedQuery = ad_utility::testing::parseQuery(query);
    QueryPlanner planner{&qec, cancellationHandle};
    auto tree = planner.createExecutionTree(parsedQuery);
    ad_utility::Timer timer{ad_utility::Timer::Started};
    std::string result;
    for (const auto& block : ExportQueryExecutionTrees::computeResult(
             parsedQuery, *tree, ad_utility::MediaType::tsv, timer,
             cancellationHandle)) {
      result += block;
    }
    std::vector<std::string> rows = absl::StrSplit(result, '\n');
    AD_CORRECTNESS_CHECK(rows.size() >= 2 && rows.back().empty());
    rows.erase(rows.begin());
    rows.pop_back();
    return rows;
  };

  // Run the `update` via the `DeltaTriplesManager` of the index.
  auto runUpdate = [&](const std::string& update) {
    ad_utility::BlankNodeManager blankNodeManager;
    auto parsedUpdates =
        SparqlParser::parseUpdate(&blankNodeManager, encodedIriManager(),
                                  ad_utility::testing::makeAllocator(), update);
    index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
      qec.setLocatedTriplesForEvaluation(
          deltaTriples.getLocatedTriplesSharedStateReference());
      for (auto& parsedUpdate : parsedUpdates) {
        deltaTriples.updateAugmentedMetadata();
        QueryPlanner planner{&qec, cancellationHandle};
        auto tree = planner.createExecutionTree(parsedUpdate);
        ExecuteUpdate::executeUpdate(*index, parsedUpdate, *tree, deltaTriples,
                                     cancellationHandle);
      }
    });
  };
  std::string entitiesWithGamma =
      "SELECT ?s ?l WHERE { ?s <label> ?l . ?l ql:has-word \"gamma\" }";
  std::string literalsWithGamma =
      "SELECT ?l WHERE { ?l ql:has-word \"gamma\" }";

  // The literal from the index is found, the word of the update not yet.
  EXPECT_THAT(runQuery("SELECT ?s ?l WHERE { ?s <label> ?l . ?l ql:has-word "
                       "\"alpha\" }"),
              testing::ElementsAre("<x>\t\"alpha beta\""));
  EXPECT_THAT(runQuery(entitiesWithGamma), testing::IsEmpty());

  // After the update, the inserted literal is found via each of its words,
  // regardless of the case in the literal.
  runUpdate("INSERT DATA { <y> <label> \"Gamma Delta\" }");
  EXPECT_THAT(runQuery(entitiesWithGamma),
              testing::ElementsAre("<y>\t\"Gamma Delta\""));
  EXPECT_THAT(runQuery("SELECT ?s ?l WHERE { ?s <label> ?l . ?l ql:has-word "
                       "\"delta\" }"),
              testing::ElementsAre("<y>\t\"Gamma Delta\""));
  EXPECT_THAT(runQuery(literalsWithGamma),
              testing::ElementsAre("\"Gamma Delta\""));

  // After deleting the triple again, the join with the regular triple finds
  // nothing. The `ql:has-word` triple of the literal itself stays.
  runUpdate("DELETE DATA { <y> <label> \"Gamma Delta\" }");
  EXPECT_THAT(runQuery(entitiesWithGamma), testing::IsEmpty());
  EXPECT_THAT(runQuery(literalsWithGamma),
              testing::ElementsAre("\"Gamma Delta\""));
}

// Test the rewriting of local vocab entries and blank nodes.
TEST_F(DeltaTriplesTest, rewriteLocalVocabEntriesAndBlankNodes) {
  // Create a triple with a new local vocab entry and a new blank node. Use the
  // same new blank node twice (as object ID and graph ID, not important) so
  // that we can test that both occurrences are rewritten to the same new blank
  // node.
  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex();
  LocalVocab localVocabOutside = makeLocalVocab();
  auto triples =
      makeIdTriples(index, localVocabOutside, {"<A> <notInVocab> <B>"});
  AD_CORRECTNESS_CHECK(triples.size() == 1);
  triples[0].ids()[2] =
      Id::makeFromBlankNodeIndex(BlankNodeIndex::make(999'888'777));
  triples[0].ids()[3] = triples[0].ids()[2];
  auto [s1, p1, o1, g1] = triples[0].ids();

  // Rewrite the IDs in the triple.
  DeltaTriples::BlankNodeMap blankNodeMap;
  deltaTriples.rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap);
  auto [s2, p2, o2, g2] = triples[0].ids();

  // The subject <A> is part of the global vocabulary, so it remains unchanged.
  EXPECT_EQ(s2.getBits(), s1.getBits());

  // The predicate `<notInVocab>` is part of the local vocab, so it gets
  // rewritten, hence the `EXPECT_NE(p2, p1)`. The `EXPECT_EQ(p1, p2)` tests
  // that the strings are equal (which they should be).
  ASSERT_TRUE(p1.getDatatype() == Datatype::LocalVocabIndex);
  ASSERT_TRUE(p2.getDatatype() == Datatype::LocalVocabIndex);
  EXPECT_EQ(p1, p2);
  EXPECT_NE(p2.getBits(), p1.getBits());

  // Test that the rewritten ID is stored (and thereby kept alive) by the
  // local vocab of the `DeltaTriples` class.
  auto& localVocab = deltaTriples.localVocab_;
  auto idx = p2.getLocalVocabIndex();
  EXPECT_EQ(idx, localVocab.getIndexOrNullopt(*idx));

  // Check that the blank node is rewritten (it gets a new blank node index,
  // and hence also a new ID).
  ASSERT_TRUE(o1.getDatatype() == Datatype::BlankNodeIndex);
  ASSERT_TRUE(o2.getDatatype() == Datatype::BlankNodeIndex);
  EXPECT_NE(o2, o1);
  EXPECT_NE(o2.getBits(), o1.getBits());

  // Same for the graph blank node.
  ASSERT_TRUE(g1.getDatatype() == Datatype::BlankNodeIndex);
  ASSERT_TRUE(g2.getDatatype() == Datatype::BlankNodeIndex);
  EXPECT_NE(g2, g1);
  EXPECT_NE(g2.getBits(), g1.getBits());

  // The object and the graph ID were the same blank node, so they should
  // be rewritten to the same new ID.
  EXPECT_EQ(g1.getBits(), o1.getBits());
  EXPECT_EQ(g2.getBits(), o2.getBits());

  // If we rewrite the already written triples again, nothing should change,
  // as the `LocalVocab` of the `DeltaTriples` class is aware that it already
  // stores the corresponding values.
  deltaTriples.rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap);
  ASSERT_EQ(triples.size(), 1);
  auto [s3, p3, o3, g3] = triples[0].ids();
  EXPECT_EQ(s3.getBits(), s2.getBits());
  EXPECT_EQ(p3.getBits(), p2.getBits());
  EXPECT_EQ(o3.getBits(), o2.getBits());
  EXPECT_EQ(g3.getBits(), g2.getBits());

  // If we use a local blank node that is already part of the global vocabulary,
  // nothing gets rewritten either.
  auto blank0 = Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0));
  triples[0].ids()[0] = blank0;
  deltaTriples.rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap);
  auto s4 = triples[0].ids()[0];
  EXPECT_EQ(s4.getBits(), blank0.getBits());
}

// Test that a local vocab entry for a word that is part of the vocabulary of
// the index is rewritten to the corresponding `VocabIndex` `Id` instead of
// being copied into the local vocab of the `DeltaTriples`, see
// https://github.com/ad-freiburg/qlever/issues/3172.
TEST_F(DeltaTriplesTest, rewriteRemovesLocalVocabEntriesInVocab) {
  DeltaTriples deltaTriples(testQec->getIndex());
  const IndexImpl& index = testQec->getIndex().getImpl();
  LocalVocab localVocabOutside = makeLocalVocab();
  auto triples = makeIdTriples(index, localVocabOutside, {"<a> <upp> <A>"});
  ASSERT_EQ(triples.size(), 1);
  auto expectedSubject = triples[0].ids()[0];
  ASSERT_EQ(expectedSubject.getDatatype(), Datatype::VocabIndex);

  // Store `<a>`, which is part of the vocabulary of the test index, in a local
  // vocab, as an expression like `IRI(CONCAT("<", "a>"))` would do.
  triples[0].ids()[0] = Id::makeFromLocalVocabIndex(
      localVocabOutside.getIndexAndAddIfNotContained(
          iriLocalVocabEntry("<a>", index.getLocalVocabContext())));
  ASSERT_EQ(triples[0].ids()[0].getDatatype(), Datatype::LocalVocabIndex);

  DeltaTriples::BlankNodeMap blankNodeMap;
  deltaTriples.rewriteLocalVocabEntriesAndBlankNodes(triples, blankNodeMap);

  // The ID is rewritten to the ID that `<a>` has when it comes from the data,
  // and nothing is stored in the local vocab of the `DeltaTriples`.
  EXPECT_EQ(triples[0].ids()[0].getBits(), expectedSubject.getBits());
  EXPECT_TRUE(deltaTriples.localVocab_.empty());

  // The same through the public update path, with a batch that mixes an
  // ordinary triple with the local-vocab spelling of an indexed word.
  DeltaTriples deltaTriples2(testQec->getIndex());
  LocalVocab localVocabOutside2 = makeLocalVocab();
  auto triples2 = makeIdTriples(index, localVocabOutside2,
                                {"<b> <upp> <B>", "<a> <upp> <A>"});
  triples2[1].ids()[0] = Id::makeFromLocalVocabIndex(
      localVocabOutside2.getIndexAndAddIfNotContained(
          iriLocalVocabEntry("<a>", index.getLocalVocabContext())));
  ql::ranges::sort(triples2);
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  deltaTriples2.insertTriples(cancellationHandle, std::move(triples2));
  EXPECT_EQ(deltaTriples2.numInserted(), 2);
  // The local vocab of the `DeltaTriples` does not store `<a>`. Note that it
  // is not empty, because `insertTriples` lazily adds the internal language
  // predicate to it.
  EXPECT_EQ(deltaTriples2.localVocab_.getIndexOrNullopt(
                iriLocalVocabEntry("<a>", index.getLocalVocabContext())),
            std::nullopt);
}

// Test that triples whose order is broken by the rewrite of their blank nodes
// can be inserted.
TEST_F(DeltaTriplesTest, insertManyNewBlankNodes) {
  const IndexImpl& index = testQec->getIndex().getImpl();
  LocalVocab localVocabOutside = makeLocalVocab();
  auto templateTriple =
      makeIdTriples(index, localVocabOutside, {"<a> <upp> <A>"}).at(0);
  // The new blank nodes come from blocks of `blockSize_` blank nodes that are
  // placed randomly, so with 10 blocks the rewrite keeps the order of the
  // triples only with a probability of 1 / 10!.
  constexpr size_t numBlankNodes =
      10 * ad_utility::BlankNodeManager::blockSize_;
  DeltaTriples::Triples triples;
  for (size_t i = 0; i < numBlankNodes; ++i) {
    auto& triple = triples.emplace_back(templateTriple);
    triple.ids()[0] = Id::makeFromBlankNodeIndex(
        BlankNodeIndex::make(index.getBlankNodeManager()->minIndex_ + i));
  }
  ASSERT_TRUE(ql::ranges::is_sorted(triples));

  // The rewrite alone breaks the order.
  {
    DeltaTriples deltaTriples(testQec->getIndex());
    auto rewritten = triples;
    DeltaTriples::BlankNodeMap blankNodeMap;
    deltaTriples.rewriteLocalVocabEntriesAndBlankNodes(rewritten, blankNodeMap);
    EXPECT_FALSE(ql::ranges::is_sorted(rewritten));
  }

  // Inserting the triples works nevertheless.
  DeltaTriples deltaTriples(testQec->getIndex());
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  deltaTriples.insertTriples(cancellationHandle, std::move(triples));
  EXPECT_EQ(deltaTriples.numInserted(), numBlankNodes);
}

// Test that the triples passed to `insertTriples` and `deleteTriples` may
// contain duplicates, and that a duplicate is counted and located only once.
TEST_F(DeltaTriplesTest, insertAndDeleteDuplicateTriples) {
  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex();
  LocalVocab localVocab = makeLocalVocab();
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  // Two triples, the first of them twice and with a language-tagged object
  // (which adds two internal triples), not sorted.
  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(
          index, localVocab,
          {"<b> <label> \"x\"@en", "<a> <next> <c>", "<b> <label> \"x\"@en"}));
  EXPECT_THAT(deltaTriples, NumTriples(2, 0, 2, 2, 0));

  // Deleting the same triples, now the second of them twice, turns the two
  // inserted triples into deleted triples. Of the internal triples, only the
  // one with the predicate `@en@<label>` is deleted.
  deltaTriples.deleteTriples(
      cancellationHandle,
      makeIdTriples(
          index, localVocab,
          {"<a> <next> <c>", "<b> <label> \"x\"@en", "<a> <next> <c>"}));
  EXPECT_THAT(deltaTriples, NumTriples(0, 2, 2, 1, 1));
}

// Return the blank nodes that occur in the `triples`.
template <typename Triples>
static ad_utility::HashSet<Id> getBlankNodes(const Triples& triples) {
  ad_utility::HashSet<Id> result;
  for (const auto& triple : triples) {
    for (Id id : triple.ids()) {
      if (id.getDatatype() == Datatype::BlankNodeIndex) {
        result.insert(id);
      }
    }
  }
  return result;
}

// Test that the internal triples get the same new blank nodes as the triples
// they are made from (here: the subject and the graph of a triple with a
// language-tagged object).
TEST_F(DeltaTriplesTest, internalTriplesGetSameBlankNodes) {
  const IndexImpl& index = testQec->getIndex().getImpl();
  LocalVocab localVocabOutside = makeLocalVocab();
  auto triples =
      makeIdTriples(index, localVocabOutside, {"<a> <label> \"x\"@en"});
  auto minIndex = index.getBlankNodeManager()->minIndex_;
  triples.at(0).ids()[0] =
      Id::makeFromBlankNodeIndex(BlankNodeIndex::make(minIndex + 1));
  triples.at(0).ids()[3] =
      Id::makeFromBlankNodeIndex(BlankNodeIndex::make(minIndex + 2));

  DeltaTriples deltaTriples(testQec->getIndex());
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  deltaTriples.insertTriples(cancellationHandle, std::move(triples));

  // The inserted triples, with the language tag triples
  // `<subject> @en@<label> "x"@en <graph>` and `"x"@en ql:langtag <@en>
  // <graph>`.
  const auto& external = deltaTriples.triplesSetsNormal_.triplesInserted_;
  const auto& internal = deltaTriples.triplesSetsInternal_.triplesInserted_;
  ASSERT_EQ(external.size(), 1);
  ASSERT_EQ(internal.size(), 2);
  auto externalBlankNodes = getBlankNodes(external);
  EXPECT_EQ(externalBlankNodes.size(), 2);
  EXPECT_EQ(getBlankNodes(internal), externalBlankNodes);
}

// Test that the language tag triples get the correct predicate when each update
// has its own `LocalVocab` with a new predicate.
//
// NOTE: The predicates are cached by their `Id`, so this requires that the
// internal triples are made from the rewritten triples, whose `Id`s are managed
// by the `localVocab_` of the `DeltaTriples`. The `Id`s of the `LocalVocab` of
// an update can be reused by the next update for a different predicate.
TEST_F(DeltaTriplesTest, languageTagTriplesForNewPredicates) {
  const IndexImpl& index = testQec->getIndex().getImpl();
  DeltaTriples deltaTriples(testQec->getIndex());
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  constexpr size_t numUpdates = 20;
  auto tripleString = [](size_t i) {
    return absl::StrCat("<a> <newPredicate", i, "> \"x", i, "\"@en");
  };
  for (size_t i = 0; i < numUpdates; ++i) {
    LocalVocab localVocabOfUpdate = makeLocalVocab();
    deltaTriples.insertTriples(
        cancellationHandle,
        makeIdTriples(index, localVocabOfUpdate, {tripleString(i)}));
  }

  // The triple `<a> @en@<newPredicateI> "xI"@en` for each update.
  auto& localVocab = deltaTriples.localVocab();
  const auto& internal = deltaTriples.triplesSetsInternal_.triplesInserted_;
  for (size_t i = 0; i < numUpdates; ++i) {
    auto [s, p, o, g] =
        makeIdTriples(index, localVocab, {tripleString(i)}).at(0).ids();
    Id specialPredicate =
        toValueId(TripleComponent{ad_utility::triple_component::Iri::fromIriref(
                                      absl::StrCat("<newPredicate", i, ">"))
                                      .withLanguageTag("en")},
                  index, localVocab);
    EXPECT_TRUE(
        internal.contains(IdTriple<0>{std::array{s, specialPredicate, o, g}}))
        << tripleString(i);
  }
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, DeltaTriplesManager) {
  // Preparation.
  auto& index = testQec->getIndex();
  DeltaTriplesManager deltaTriplesManager(index);
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  std::vector<ad_utility::JThread> threads;
  static constexpr size_t numThreads = 18;
  static constexpr size_t numIterations = 21;

  // Insert and delete a well-defined set of triples, some independent and some
  // dependent on the thread index. Check that the snapshot before in the
  // middle of these updates is as expected.
  auto insertAndDelete = [&](size_t threadIdx) {
    LocalVocab localVocab = makeLocalVocab();
    LocatedTriplesSharedState beforeUpdate =
        deltaTriplesManager.getCurrentLocatedTriplesSharedState();
    for (size_t i = 0; i < numIterations; ++i) {
      // The first triple in both vectors is the same for all threads, the
      // others are exclusive to this thread via the `threadIdx`.
      auto triplesToInsert = makeIdTriples(
          index, localVocab,
          {"<A> <B> <C>", absl::StrCat("<A> <B> <D", threadIdx, ">"),
           absl::StrCat("<A> <B> <E", threadIdx, ">")});
      auto triplesToDelete = makeIdTriples(
          index, localVocab,
          {"<A> <A> <E>", absl::StrCat("<A> <B> <E", threadIdx, ">"),
           absl::StrCat("<A> <B> <F", threadIdx, ">")});
      // Insert the `triplesToInsert`.
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.insertTriples(cancellationHandle, triplesToInsert);
      });
      // We should have successfully completed an update, so the snapshot
      // pointer should have changed.
      EXPECT_NE(beforeUpdate,
                deltaTriplesManager.getCurrentLocatedTriplesSharedState());
      // Delete the `triplesToDelete`.
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.deleteTriples(cancellationHandle, triplesToDelete);
      });

      // Make some checks in the middle of these updates (while the other
      // threads are likely to be in the middle of their updates as well).
      if (i == numIterations / 2) {
        {
          // None of the thread-exclusive triples should be contained in the
          // original snapshot and this should not change over time. The
          // Boolean argument specifies whether the triple was inserted (`true`)
          // or deleted (`false`).
          const auto& locatedSPO =
              beforeUpdate->getLocatedTriplesForPermutation<false>(
                  Permutation::SPO);
          EXPECT_FALSE(locatedSPO.isLocatedTriple(triplesToInsert.at(1), true));
          EXPECT_FALSE(
              locatedSPO.isLocatedTriple(triplesToInsert.at(1), false));
          EXPECT_FALSE(locatedSPO.isLocatedTriple(triplesToInsert.at(2), true));
          EXPECT_FALSE(
              locatedSPO.isLocatedTriple(triplesToInsert.at(2), false));
          EXPECT_FALSE(locatedSPO.isLocatedTriple(triplesToDelete.at(2), true));
          EXPECT_FALSE(
              locatedSPO.isLocatedTriple(triplesToDelete.at(2), false));
        }
        {
          // Check for several of the thread-exclusive triples that they are
          // properly contained in the current snapshot.
          //
          auto p = deltaTriplesManager.getCurrentLocatedTriplesSharedState();
          const auto& locatedSPO =
              p->getLocatedTriplesForPermutation<false>(Permutation::SPO);
          EXPECT_TRUE(locatedSPO.isLocatedTriple(triplesToInsert.at(1), true));
          // This triple is exclusive to the thread and is inserted and then
          // immediately deleted again. The `DeltaTriples` thus only store it
          // as deleted. It might be contained in the original input, hence we
          // cannot simply drop it.
          EXPECT_TRUE(locatedSPO.isLocatedTriple(triplesToInsert.at(2), false));
          EXPECT_TRUE(locatedSPO.isLocatedTriple(triplesToDelete.at(2), false));
        }
      }
    }
  };

  // Run the above for each of `numThreads` threads, where each thread knows
  // its index (used to create the thread-exclusive triples).
  for (size_t i = 0; i < numThreads; ++i) {
    threads.emplace_back(insertAndDelete, i);
  }
  threads.clear();

  // Check that without updates, the snapshot pointer does not change.
  auto p1 = deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  auto p2 = deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  EXPECT_EQ(p1, p2);

  // Each of the threads above inserts one thread-exclusive triple, deletes one
  // thread-exclusive triple and inserts one thread-exclusive triple that is
  // deleted right after (This triple is stored as deleted in the `DeltaTriples`
  // because it might be contained in the original input). Additionally, there
  // is one common triple inserted by all the threads and one common triple
  // that is deleted by all the threads.
  auto deltaImpl = deltaTriplesManager.deltaTriples_.rlock();
  EXPECT_THAT(*deltaImpl, NumTriples(numThreads + 1, 2 * numThreads + 1,
                                     3 * numThreads + 2));
}

// Test that a call of `DeltaTriplesManager::modify` that throws leaves the
// delta triples and the current snapshot as they were before the call.
TEST_F(DeltaTriplesTest, modifyRollsBackOnFailure) {
  // Two inserted triples (the first of them is in the index), two deleted
  // triples (the first of them is in the index), and one inserted internal
  // triple, from a call that succeeds.
  auto& index = testQec->getIndex();
  DeltaTriplesManager deltaTriplesManager(index);
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  LocalVocab localVocab = makeLocalVocab();
  auto triples = [this, &index,
                  &localVocab](const std::vector<std::string>& turtles) {
    return makeIdTriples(index.getImpl(), localVocab, turtles);
  };
  auto inIndex = triples({"<a> <upp> <A>"});
  auto inserted = triples({"<a> <upp> <new1>"});
  auto deleted = triples({"<b> <upp> <B>"});
  auto notInIndex = triples({"<x> <y> <z>"});
  auto other = triples({"<c> <upp> <new2>"});
  auto internal = triples({"<internal-a> <internal-p> <internal-b>"});
  auto otherInternal = triples({"<internal-c> <internal-p> <internal-d>"});

  // A failure before the first call that succeeds.
  EXPECT_THROW(
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.insertTriples(cancellationHandle, other);
        throw std::runtime_error{"failure in the first call"};
      }),
      std::runtime_error);
  deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
    EXPECT_THAT(deltaTriples, NumTriples(0, 0, 0));
  });

  deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
    deltaTriples.insertTriples(cancellationHandle, inIndex);
    deltaTriples.insertTriples(cancellationHandle, inserted);
    deltaTriples.deleteTriples(cancellationHandle, deleted);
    deltaTriples.deleteTriples(cancellationHandle, notInIndex);
    deltaTriples.insertInternalTriplesForTesting(cancellationHandle, internal);
  });

  // Check that the delta triples are exactly the five triples from above, and
  // that the current snapshot is still the one from before the failed call.
  auto snapshotBefore =
      deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  auto expectStateFromBefore = [&]() {
    EXPECT_EQ(snapshotBefore,
              deltaTriplesManager.getCurrentLocatedTriplesSharedState());
    deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
      EXPECT_THAT(deltaTriples, NumTriples(2, 2, 4, 1, 0));
      const auto& located =
          deltaTriples.getLocatedTriplesForPermutation(Permutation::SPO);
      EXPECT_TRUE(located.isLocatedTriple(inIndex.at(0), true));
      EXPECT_TRUE(located.isLocatedTriple(inserted.at(0), true));
      EXPECT_TRUE(located.isLocatedTriple(deleted.at(0), false));
      EXPECT_TRUE(located.isLocatedTriple(notInIndex.at(0), false));
    });
    snapshotBefore = deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  };
  expectStateFromBefore();

  // A function that inserts a new triple, deletes the inserted triple, inserts
  // the deleted triple, replaces the internal triple by another one, and then
  // throws.
  EXPECT_THROW(
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.insertTriples(cancellationHandle, other);
        deltaTriples.deleteTriples(cancellationHandle, inserted);
        deltaTriples.insertTriples(cancellationHandle, deleted);
        deltaTriples.insertInternalTriplesForTesting(cancellationHandle,
                                                     otherInternal);
        deltaTriples.deleteInternalTriplesForTesting(cancellationHandle,
                                                     internal);
        EXPECT_THAT(deltaTriples, NumTriples(3, 2, 5, 1, 1));
        throw std::runtime_error{"failure after five operations"};
      }),
      std::runtime_error);

  // Right after the previous failure, an insertion that is cancelled after it
  // has removed the deleted triple from the set of deleted triples.
  auto cancelledHandle = std::make_shared<ad_utility::CancellationHandle<>>();
  cancelledHandle->cancel(ad_utility::CancellationState::MANUAL);
  EXPECT_THROW(
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.insertTriples(cancelledHandle, deleted);
      }),
      ad_utility::CancellationException);
  expectStateFromBefore();

  // A `clear` followed by a failure.
  EXPECT_THROW(
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.clear();
        EXPECT_THAT(deltaTriples, NumTriples(0, 0, 0, 0, 0));
        throw std::runtime_error{"failure after clear"};
      }),
      std::runtime_error);
  expectStateFromBefore();

  // A `vacuum` (which removes the inserted triple that is in the index and the
  // deleted triple that is not in the index) followed by a failure.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::vacuumMinimumBlockSize_>(
          size_t{0});
  EXPECT_THROW(
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.vacuum(cancellationHandle);
        EXPECT_THAT(deltaTriples, NumTriples(1, 1, 2, 1, 0));
        throw std::runtime_error{"failure after vacuum"};
      }),
      std::runtime_error);
  expectStateFromBefore();

  // The snapshot after the next call that succeeds contains the triple from
  // that call, but none from the failed calls.
  deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
    deltaTriples.insertTriples(cancellationHandle,
                               triples({"<c> <upp> <new3>"}));
  });
  auto snapshot = deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  const auto& located =
      snapshot->getLocatedTriplesForPermutation<false>(Permutation::SPO);
  EXPECT_EQ(snapshot->counts_, (DeltaTriplesCount{3, 2}));
  EXPECT_TRUE(
      located.isLocatedTriple(triples({"<c> <upp> <new3>"}).at(0), true));
  EXPECT_FALSE(located.isLocatedTriple(other.at(0), true));

  // A function that succeeds, but the write to disk after it fails (because
  // the directory of the file no longer exists).
  auto directory =
      ql::filesystem::temp_directory_path() / "testModifyRollsBackOnFailure";
  ql::filesystem::remove_all(directory);
  ql::filesystem::create_directory(directory);
  deltaTriplesManager.setFilenameForPersistentUpdates(
      (directory / "update-triples").string(), false);
  snapshotBefore = deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  ql::filesystem::remove_all(directory);
  EXPECT_ANY_THROW(
      deltaTriplesManager.modify<void>([&](DeltaTriples& deltaTriples) {
        deltaTriples.insertTriples(cancellationHandle, other);
      }));
  EXPECT_EQ(snapshotBefore,
            deltaTriplesManager.getCurrentLocatedTriplesSharedState());
  deltaTriplesManager.modify<void>(
      [&](DeltaTriples& deltaTriples) {
        EXPECT_THAT(deltaTriples, NumTriples(3, 2, 5, 1, 0));
      },
      false);
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, LocatedTriplesSharedState) {
  auto Snapshot = [](size_t index, size_t numTriples)
      -> testing::Matcher<const LocatedTriplesSharedState> {
    auto m =
        AD_PROPERTY(LocatedTriplesPerBlock, numTriplesForTesting, numTriples);
    return testing::Pointee(testing::AllOf(
        AD_FIELD(LocatedTriplesState, index_, testing::Eq(index)),
        AD_FIELD(LocatedTriplesState, locatedTriplesPerBlock_,
                 testing::ElementsAre(m, m, m, m, m, m))));
  };
  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex();
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  // Do one transparent and two copied snapshots.
  LocatedTriplesSharedState transparentSnapshotBeforeUpdate =
      deltaTriples.getLocatedTriplesSharedStateReference();
  LocatedTriplesSharedState copiedSnapshotBeforeUpdate =
      deltaTriples.getLocatedTriplesSharedStateCopy();
  LocatedTriplesSharedState copiedSnapshotBeforeUpdate2 =
      deltaTriples.getLocatedTriplesSharedStateCopy();

  // All snapshots have the same index and triples.
  EXPECT_THAT(transparentSnapshotBeforeUpdate, Snapshot(0, 0));
  EXPECT_THAT(copiedSnapshotBeforeUpdate, Snapshot(0, 0));
  EXPECT_THAT(copiedSnapshotBeforeUpdate2, Snapshot(0, 0));

  // Modifying the delta triples increases the index_.
  LocalVocab localVocab = makeLocalVocab();
  auto triplesToInsert = makeIdTriples(index, localVocab, {"<A> <B> <C>"});
  deltaTriples.insertTriples(cancellationHandle, std::move(triplesToInsert));

  // Another transparent and copied snapshot.
  LocatedTriplesSharedState transparentSnapshotAfterUpdate =
      deltaTriples.getLocatedTriplesSharedStateReference();
  LocatedTriplesSharedState copiedSnapshotAfterUpdate =
      deltaTriples.getLocatedTriplesSharedStateCopy();

  // The two new snapshots are identical and up-to-date.
  EXPECT_THAT(transparentSnapshotAfterUpdate, Snapshot(1, 1));
  EXPECT_THAT(copiedSnapshotAfterUpdate, Snapshot(1, 1));
  // The transparent snapshot mirrors the underlying state of the
  // `DeltaTriples`, so the transparent snapshots from before the update now has
  // the state after the update.
  EXPECT_THAT(transparentSnapshotBeforeUpdate, Snapshot(1, 1));
  // The copied snapshot before the update is unchanged.
  EXPECT_THAT(copiedSnapshotBeforeUpdate, Snapshot(0, 0));
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, restoreFromNonExistingFile) {
  DeltaTriples deltaTriples{testQec->getIndex()};
  deltaTriples.setPersists("filethatdoesnotexist");
  EXPECT_NO_THROW(deltaTriples.readFromDisk());
  EXPECT_EQ(deltaTriples.numDeleted(), 0);
  EXPECT_EQ(deltaTriples.numInserted(), 0);
  EXPECT_EQ(deltaTriples.numInternalDeleted(), 0);
  EXPECT_EQ(deltaTriples.numInternalInserted(), 0);
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, storeAndRestoreFromEmptySet) {
  DeltaTriples deltaTriples{testQec->getIndex()};
  auto tmpFile =
      ql::filesystem::temp_directory_path() / "testEmptyDeltaTriples";
  // Make sure no artifacts from previous crashed runs exists.
  ql::filesystem::remove(tmpFile);
  absl::Cleanup cleanup{[&tmpFile]() { ql::filesystem::remove(tmpFile); }};
  deltaTriples.setPersists(tmpFile.string());
  // Write "empty" file
  EXPECT_NO_THROW(deltaTriples.writeToDisk());

  // Check if file contents match
  std::array<char, 55> expectedContent{
      // Magic bytes
      'Q',
      'L',
      'E',
      'V',
      'E',
      'R',
      '.',
      'U',
      'P',
      'D',
      'A',
      'T',
      'E',
      // Version
      1,
      0,
      // Size of `BlankNodeBlocks`.
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // LocalVocab size
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // Amount of continuous triple ranges (currently 2, insert + delete)
      2,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // Amount of ids for deleted triples (currently #triples * 4)
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // Amount of ids for inserted triples (currently #triples * 4)
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
  };

  // Compare the content and the exact size of the file.
  ASSERT_THAT(qlever::util::readBinaryFile(tmpFile),
              ::testing::ElementsAreArray(expectedContent));

  // Check if restoring from empty file works
  EXPECT_NO_THROW(deltaTriples.readFromDisk());
  EXPECT_EQ(deltaTriples.numDeleted(), 0);
  EXPECT_EQ(deltaTriples.numInserted(), 0);
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, storeAndRestoreData) {
  using namespace ::testing;
  using ad_utility::triple_component::LiteralOrIri;
  auto tmpFile = ql::filesystem::temp_directory_path() / "testDeltaTriples";
  // Make sure no file like this exists
  ql::filesystem::remove(tmpFile);
  absl::Cleanup cleanup{[&tmpFile]() { ql::filesystem::remove(tmpFile); }};
  auto defaultGraph =
      toValueId(
          TripleComponent(TripleComponent::Iri::fromIriref(DEFAULT_GRAPH_IRI)),
          testQec->getIndex().getImpl())
          .value();
  const auto& localVocabContext = testQec->getLocalVocabContext();
  {
    DeltaTriples deltaTriples{testQec->getIndex()};
    deltaTriples.setPersists(tmpFile.string());
    deltaTriples.readFromDisk();

    auto cancellationHandle =
        std::make_shared<ad_utility::CancellationHandle<>>();
    auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
    LocalVocabEntry entry1 =
        localVocabEntryFromStringRepresentation("<test>", localVocabContext);
    deltaTriples.insertTriples(
        cancellationHandle,
        {IdTriple<>{{Id::makeFromInt(1), getLocalVocabId(entry1),
                     Id::makeFromBool(true), defaultGraph}}});
    LocalVocabEntry entry2 =
        localVocabEntryFromStringRepresentation("<other>", localVocabContext);
    deltaTriples.deleteTriples(
        cancellationHandle,
        {IdTriple<>{{Id::makeFromInt(2), getLocalVocabId(entry2),
                     Id::makeFromBool(false), defaultGraph}}});

    deltaTriples.writeToDisk();
  }
  {
    DeltaTriples deltaTriples{testQec->getIndex()};
    deltaTriples.setPersists(tmpFile.string());
    deltaTriples.readFromDisk();

    EXPECT_EQ(deltaTriples.numDeleted(), 1);
    EXPECT_EQ(deltaTriples.numInserted(), 1);
    // Currently we don't store internal delta triples in this format. In the
    // future we might regenerate them from the regular delta triples, or change
    // the format so they are also stored on disk.
    EXPECT_EQ(deltaTriples.numInternalDeleted(), 0);
    EXPECT_EQ(deltaTriples.numInternalInserted(), 0);

    EXPECT_THAT(deltaTriples.localVocab().getAllWordsForTesting(),
                ::testing::UnorderedElementsAre(
                    AD_PROPERTY(LocalVocabEntry, toStringRepresentation,
                                ::testing::Eq("<test>")),
                    AD_PROPERTY(LocalVocabEntry, toStringRepresentation,
                                ::testing::Eq("<other>")),
                    AD_PROPERTY(LocalVocabEntry, toStringRepresentation,
                                ::testing::Eq(LANGUAGE_PREDICATE))));

    std::vector<IdTriple<>> insertedTriples;
    ql::ranges::copy(deltaTriples.triplesSetsNormal_.triplesInserted_,
                     std::back_inserter(insertedTriples));
    EXPECT_THAT(
        insertedTriples,
        ::testing::ElementsAre(::testing::Eq(IdTriple<>{
            {Id::makeFromInt(1),
             Id::makeFromLocalVocabIndex(
                 deltaTriples.localVocab()
                     .getIndexOrNullopt(localVocabEntryFromStringRepresentation(
                         "<test>", localVocabContext))
                     .value()),
             Id::makeFromBool(true), defaultGraph}})));
    std::vector<IdTriple<>> deletedTriples;
    ql::ranges::copy(deltaTriples.triplesSetsNormal_.triplesDeleted_,
                     std::back_inserter(deletedTriples));
    EXPECT_THAT(
        deletedTriples,
        ::testing::ElementsAre(::testing::Eq(IdTriple<>{
            {Id::makeFromInt(2),
             Id::makeFromLocalVocabIndex(
                 deltaTriples.localVocab()
                     .getIndexOrNullopt(localVocabEntryFromStringRepresentation(
                         "<other>", localVocabContext))
                     .value()),
             Id::makeFromBool(false), defaultGraph}})));
  }
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, copyLocalVocab) {
  using namespace ::testing;
  using ad_utility::triple_component::LiteralOrIri;
  const auto& localVocabContext = testQec->getLocalVocabContext();
  DeltaTriples deltaTriples{testQec->getIndex()};

  std::string iri1 = "<test>";
  std::string iri2 = "<other>";

  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  LocalVocabEntry entry1 =
      localVocabEntryFromStringRepresentation(iri1, localVocabContext);
  deltaTriples.insertTriples(
      cancellationHandle,
      {IdTriple<>{{Id::makeFromInt(1), getLocalVocabId(entry1),
                   Id::makeFromBlankNodeIndex(BlankNodeIndex::make(1337))}}});
  LocalVocabEntry entry2 =
      localVocabEntryFromStringRepresentation(iri2, localVocabContext);
  deltaTriples.deleteTriples(
      cancellationHandle,
      {IdTriple<>{{Id::makeFromInt(2), getLocalVocabId(entry2),
                   Id::makeFromBool(false)}}});

  auto [indices, ownedBlocks] = deltaTriples.copyLocalVocab();

  using namespace ::testing;

  EXPECT_THAT(
      indices,
      UnorderedElementsAre(
          Pointee(AD_PROPERTY(LocalVocabEntryView, toStringRepresentation,
                              Eq(iri1))),
          Pointee(AD_PROPERTY(LocalVocabEntryView, toStringRepresentation,
                              Eq(iri2))),
          Pointee(AD_PROPERTY(LocalVocabEntryView, toStringRepresentation,
                              Eq(LANGUAGE_PREDICATE)))));

  using OBE =
      ad_utility::BlankNodeManager::LocalBlankNodeManager::OwnedBlocksEntry;
  // Blank Nodes are assigned at random, so all we can check is that there is
  // exactly one block allocated.
  EXPECT_THAT(ownedBlocks, ElementsAre(AD_FIELD(OBE, blockIndices_,
                                                ElementsAre(A<uint64_t>()))));
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, getCurrentLocatedTriplesSharedStateWithVocab) {
  using namespace ::testing;
  using ad_utility::triple_component::LiteralOrIri;
  const auto& index = testQec->getIndex();
  DeltaTriplesManager deltaTriplesManager(index);

  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  std::string iri1 = "<test>";
  LocalVocabEntry entry1 = localVocabEntryFromStringRepresentation(
      iri1, index.getLocalVocabContext());
  IdTriple<> triple1{
      {Id::makeFromInt(1), getLocalVocabId(entry1), Id::makeFromBool(true)}};
  std::string iri2 = "<other>";
  LocalVocabEntry entry2 = localVocabEntryFromStringRepresentation(
      iri2, index.getLocalVocabContext());
  IdTriple<> triple2{
      {Id::makeFromInt(2), getLocalVocabId(entry2), Id::makeFromBool(false)}};
  deltaTriplesManager.modify<void>(
      [&triple1, &triple2](DeltaTriples& deltaTriples) {
        auto cancellationHandle =
            std::make_shared<ad_utility::CancellationHandle<>>();
        deltaTriples.insertTriples(cancellationHandle, {triple1});
        deltaTriples.deleteTriples(cancellationHandle, {triple2});
      });

  auto [sharedState, indices, ownedBlocks] =
      deltaTriplesManager.getCurrentLocatedTriplesSharedStateWithVocab();

  using namespace ::testing;

  const auto& locatedSPO =
      sharedState->getLocatedTriplesForPermutation<false>(Permutation::SPO);
  EXPECT_TRUE(locatedSPO.isLocatedTriple(triple1, true));
  EXPECT_TRUE(locatedSPO.isLocatedTriple(triple2, false));

  EXPECT_THAT(
      indices,
      UnorderedElementsAre(
          Pointee(AD_PROPERTY(LocalVocabEntryView, toStringRepresentation,
                              Eq(iri1))),
          Pointee(AD_PROPERTY(LocalVocabEntryView, toStringRepresentation,
                              Eq(iri2))),
          Pointee(AD_PROPERTY(LocalVocabEntryView, toStringRepresentation,
                              Eq(LANGUAGE_PREDICATE)))));

  EXPECT_THAT(ownedBlocks, ElementsAre());
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, vacuum) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex().getImpl();
  LocalVocab localVocab = makeLocalVocab();

  // Insertions of triples in the index.
  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<a> <upp> <A>", "<b> <upp> <B>"}));
  // Deletions of triples not in the index.
  deltaTriples.deleteTriples(cancellationHandle,
                             makeIdTriples(index, localVocab, {"<X> <Y> <Z>"}));
  // Insertions of triples not in the index.
  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<a> <upp> <newval>"}));
  // Deletions of triples in the index.
  deltaTriples.deleteTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<a> <next> <b>"}));

  EXPECT_THAT(deltaTriples, NumTriples(3, 2, 5));

  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::vacuumMinimumBlockSize_>(
          size_t{0});

  auto result = deltaTriples.vacuum(cancellationHandle);

  EXPECT_THAT(deltaTriples, NumTriples(1, 1, 2));
  EXPECT_EQ(result["external"]["insertionsRemoved"], 2);
  EXPECT_EQ(result["external"]["deletionsRemoved"], 1);
  EXPECT_EQ(result["external"]["insertionsKept"], 1);
  EXPECT_EQ(result["external"]["deletionsKept"], 1);
  // Had no updates to begin with.
  EXPECT_EQ(result["internal"]["totalRemoved"], 0);
  EXPECT_EQ(result["internal"]["totalKept"], 0);
}

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, remapId) {
  auto I = &Id::makeFromInt;
  auto V = &makeVocabId<>;
  auto B = &makeBlankNodeId<>;
  const IndexImpl& index = testQec->getIndex().getImpl();
  qlever::indexRebuilder::IndexRebuildMapping idMapping;
  LocalVocab localVocab = makeLocalVocab();

  auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
  LocalVocabEntry sourceEntry = localVocabEntryFromStringRepresentation(
      "<entry>", index.getLocalVocabContext());
  Id entryId = getLocalVocabId(sourceEntry);

  auto remap = [&idMapping, &localVocab, &index](Id id) {
    DeltaTriples::remapId(idMapping, id, localVocab, index);
    return id;
  };

  EXPECT_EQ(remap(I(69)), I(69));

  // Without a mapping, a local vocab id is re-anchored: it now points into
  // `localVocab` (so the id itself changes), but the referenced word is
  // unchanged.
  Id reAnchored = remap(entryId);
  EXPECT_NE(reAnchored.getBits(), entryId.getBits());
  EXPECT_EQ(localVocab.size(), 1);
  ASSERT_EQ(reAnchored.getDatatype(), Datatype::LocalVocabIndex);
  EXPECT_EQ(reAnchored.getLocalVocabIndex()->asLiteralOrIri(),
            entryId.getLocalVocabIndex()->asLiteralOrIri());

  // With a mapping, the id is replaced by the mapped id.
  idMapping.localVocabMapping_.emplace(entryId.getBits(), I(42));
  EXPECT_EQ(remap(entryId), I(42));

  idMapping.minBlankNodeIndex_ = 0;
  EXPECT_EQ(remap(B(1337)), B(1337));
  idMapping.blankNodeBlocks_.push_back(1);
  idMapping.minBlankNodeIndex_ = 330;
  EXPECT_EQ(remap(B(1337)), B(337));
  EXPECT_EQ(remap(B(37)), B(37));

  EXPECT_EQ(remap(V(10)), V(10));
  idMapping.insertionPositions_.push_back(VocabIndex::make(5));
  EXPECT_EQ(remap(V(10)), V(11));
  EXPECT_EQ(remap(V(5)), V(6));
  EXPECT_EQ(remap(V(4)), V(4));
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

namespace {
qlever::indexRebuilder::IndexRebuildMapping simulateRebuild(
    const std::vector<LocalVocabIndex>& originalVocab,
    const std::vector<
        ad_utility::BlankNodeManager::LocalBlankNodeManager::OwnedBlocksEntry>&
        blankNodeBlocks,
    uint64_t minBlankNodeIndex) {
  qlever::indexRebuilder::IndexRebuildMapping idMapping;
  Id firstNewEntry =
      Id::fromBits(originalVocab.at(0)->positionInVocab().upperBound_.get());
  Id secondNewEntry =
      Id::fromBits(originalVocab.at(1)->positionInVocab().upperBound_.get());
  Id thirdNewEntry =
      Id::fromBits(originalVocab.at(2)->positionInVocab().upperBound_.get());

  idMapping.insertionPositions_.push_back(firstNewEntry.getVocabIndex());
  idMapping.insertionPositions_.push_back(secondNewEntry.getVocabIndex());
  idMapping.insertionPositions_.push_back(thirdNewEntry.getVocabIndex());
  ql::ranges::sort(idMapping.insertionPositions_);
  idMapping.localVocabMapping_.emplace(
      Id::makeFromLocalVocabIndex(originalVocab.at(0)).getBits(),
      firstNewEntry);
  idMapping.localVocabMapping_.emplace(
      Id::makeFromLocalVocabIndex(originalVocab.at(1)).getBits(),
      secondNewEntry);
  idMapping.localVocabMapping_.emplace(
      Id::makeFromLocalVocabIndex(originalVocab.at(2)).getBits(),
      thirdNewEntry);
  idMapping.blankNodeBlocks_.emplace_back(
      blankNodeBlocks.at(0).blockIndices_.at(0));
  idMapping.minBlankNodeIndex_ = minBlankNodeIndex;
  return idMapping;
}
}  // namespace

// _____________________________________________________________________________
TEST_F(DeltaTriplesTest, addFromSnapshotDiff) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  DeltaTriples deltaTriples(testQec->getIndex());
  auto& index = testQec->getIndex();
  auto getId = ad_utility::testing::makeGetId(index);
  LocalVocab localVocab = makeLocalVocab();

  Id x = getId("<x>");
  Id anon = getId("<anon>");
  Id graph = getId(std::string{DEFAULT_GRAPH_IRI});

  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab,
                    {"<a> <upp> <newval>", "<anon> <x> 42", "<C> <next> <D>"}));
  deltaTriples.insertTriples(
      cancellationHandle,
      {IdTriple<0>{std::array{x, anon, makeBlankNodeId(1337), graph}}});
  deltaTriples.deleteTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<a> <next> <b>"}));

  auto originalSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();
  auto [originalVocab, blankNodeBlocks] = deltaTriples.copyLocalVocab();
  ASSERT_EQ(originalVocab.size(), 3);
  ASSERT_EQ(blankNodeBlocks.size(), 1);
  ASSERT_EQ(blankNodeBlocks.at(0).blockIndices_.size(), 1);

  // Simulate delta triples being inserted after the rebuild.
  deltaTriples.insertTriples(
      cancellationHandle,
      makeIdTriples(index, localVocab, {"<anon> <x> \"neverseenbefore\"@en"}));
  deltaTriples.insertTriples(
      cancellationHandle,
      {IdTriple<0>{std::array{anon, x, makeBlankNodeId(1338), graph}}});
  deltaTriples.deleteTriples(
      cancellationHandle, makeIdTriples(index, localVocab, {"<C> <next> <D>"}));
  auto newSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();

  // Technically you'd use a rebuilt index for this, but for testing the
  // existing one suffices.
  DeltaTriples newDeltaTriples(testQec->getIndex());
  ad_utility::timer::TimeTracer tracer{"testAddFromSnapshotDiff"};
  qlever::indexRebuilder::IndexRebuildMapping idMapping = simulateRebuild(
      originalVocab, blankNodeBlocks, index.getBlankNodeManager()->minIndex_);

  newDeltaTriples.addFromSnapshotDiff(index.getImpl(), *originalSnapshot,
                                      *newSnapshot, idMapping,
                                      std::move(cancellationHandle), tracer);
  ASSERT_NO_THROW(
      newDeltaTriples.getLocatedTriplesForPermutation(Permutation::SPO)
          .numTriplesForTesting());

  EXPECT_THAT(newDeltaTriples, NumTriples(2, 1, 3, 2, 0));
  // The index of the located triples continues the one of `newSnapshot`, so
  // that results cached for the old index are never served for the new one.
  EXPECT_GT(newDeltaTriples.getLocatedTriplesSharedStateCopy()->index_,
            newSnapshot->index_);
  auto locatedTriples =
      newDeltaTriples.getLocatedTriplesForPermutation(Permutation::SPO);
  std::vector<IdTriple<0>> insertedTriples;
  auto numLocatedTriples = locatedTriples.numTriplesForTesting();
  insertedTriples.reserve(numLocatedTriples);

  for (size_t counter = 0; insertedTriples.size() < numLocatedTriples;
       counter++) {
    auto updates = locatedTriples.getUpdatesIfPresent(counter);
    if (updates.has_value()) {
      for (const auto& locatedTriple : updates.value().getSortedView()) {
        insertedTriples.push_back(locatedTriple.triple_);
      }
    }

    ASSERT_LT(counter, 1000)
        << "This is to prevent an infinite loop in case of a bug.";
  }

  // Account for offset introduced by index rebuild.
  auto add = [](Id id, size_t offset) {
    AD_CONTRACT_CHECK(id.getDatatype() == Datatype::VocabIndex);
    return Id::makeFromVocabIndex(
        VocabIndex::make(id.getVocabIndex().get() + offset));
  };

  Id newX = add(x, 3);
  Id newGraph = add(graph, 1);
  Id newNext = add(getId("<next>"), 3);

  ASSERT_EQ(insertedTriples.size(), 3);
  EXPECT_THAT(insertedTriples.at(0).ids(),
              ::testing::ElementsAre(
                  anon, newX,
                  AD_PROPERTY(ValueId, getDatatype,
                              ::testing::Eq(Datatype::LocalVocabIndex)),
                  newGraph));
  EXPECT_THAT(insertedTriples.at(1).ids(),
              ::testing::ElementsAre(
                  anon, newX,
                  ::testing::ResultOf(
                      [](Id id) {
                        return id.getDatatype() == Datatype::BlankNodeIndex
                                   ? id.getBlankNodeIndex().get()
                                   : 0;
                      },
                      ::testing::Gt(2)),
                  newGraph));
  EXPECT_THAT(
      insertedTriples.at(2).ids(),
      ::testing::ElementsAre(getId("<C>"), newNext,
                             AD_PROPERTY(ValueId, getDatatype,
                                         ::testing::Eq(Datatype::VocabIndex)),
                             newGraph));
}

// _____________________________________________________________________________
// Regression test: local vocab entries that are carried over from the old to
// the new index by `addFromSnapshotDiff` must be re-anchored to the new index.
// A plain copy would keep the raw pointer to the old index (use-after-free
// once the old index is destroyed after the swap) and the cached position in
// the OLD vocabulary (silently wrong comparison results in the new index).
TEST_F(DeltaTriplesTest, addFromSnapshotDiffReanchorsLocalVocabEntries) {
  using ad_utility::testing::makeTestIndex;
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ad_utility::timer::TimeTracer tracer{"testReanchor"};

  std::string prefix = gtestCurrentTestName();

  Index newIndex = makeTestIndex(
      prefix + "-new", "<a> <b> \"aaa\" . <a> <b> \"mmm\" . <a> <b> <c> .");
  DeltaTriples newDeltaTriples(newIndex);

  {
    Index oldIndex = makeTestIndex(prefix + "-old", "<x> <y> <z> .");
    DeltaTriples oldDeltaTriples(oldIndex);
    LocalVocab localVocab = makeLocalVocab();

    // The snapshot is taken BEFORE the update, so the rebuild mapping is
    // empty and the word below is carried over as a local vocab entry.
    auto originalSnapshot = oldDeltaTriples.getLocatedTriplesSharedStateCopy();
    oldDeltaTriples.insertTriples(
        cancellationHandle,
        makeIdTriples(oldIndex.getImpl(), localVocab, {"<x> <y> \"zzz\""}));
    auto newSnapshot = oldDeltaTriples.getLocatedTriplesSharedStateCopy();

    // Force the entries to compute and cache their position in the OLD
    // vocabulary, such that we can check that the cached value is properly
    // cleared.
    auto [entries, blocks] = oldDeltaTriples.copyLocalVocab();
    for (const auto& entry : entries) {
      (void)entry->positionInVocab();
    }
    EXPECT_THAT(entries, ::testing::Not(::testing::IsEmpty()));

    qlever::indexRebuilder::IndexRebuildMapping emptyMapping{};
    newDeltaTriples.addFromSnapshotDiff(oldIndex.getImpl(), *originalSnapshot,
                                        *newSnapshot, emptyMapping,
                                        cancellationHandle, tracer);
  }  // The old index is destroyed here, just like after a real index swap.

  // Find the carried local vocab entry among the located triples.
  auto [entries, blocks] = newDeltaTriples.copyLocalVocab();
  ASSERT_THAT(entries, ::testing::SizeIs(1));
  LocalVocabIndex carried = entries.at(0);
  ASSERT_NE(carried, nullptr);
  EXPECT_EQ(&carried->getContextForTesting(), &newIndex.getLocalVocabContext());
  EXPECT_EQ(carried->asLiteralOrIri().toStringRepresentation(), "\"zzz\"");

  // The carried entry must behave exactly like a fresh entry that was created
  // with the new index: same position in the NEW vocabulary (a plain copy
  // would have kept the stale position cached against the old vocabulary),
  // and comparing must not access the old index (checked by the ASAN build,
  // since the old index no longer exists at this point).
  LocalVocabEntry fresh =
      localVocabEntry(carried->asLiteralOrIri().toOwned(),
                      newIndex.getImpl().getLocalVocabContext());
  EXPECT_EQ(carried->positionInVocab(), fresh.positionInVocab());
  EXPECT_EQ(*carried, fresh);
}

// Test that `addFromSnapshotDiff` carries over the internal triples with the
// correct order of their columns. This is a regression test: the internal
// triples are only located in the PSO and POS permutations, and the triples of
// the diff used to be returned in PSO order instead of SPO order, which
// swapped their subject and predicate.
TEST_F(DeltaTriplesTest, addFromSnapshotDiffKeepsColumnsOfInternalTriples) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ad_utility::timer::TimeTracer tracer{"testInternalTriples"};
  auto& index = testQec->getIndex();
  auto getId = ad_utility::testing::makeGetId(index);
  DeltaTriples deltaTriples(index);
  IdTriple<0> internalTriple{std::array{getId("<x>"), getId("<next>"),
                                        getId("<anon>"),
                                        getId(std::string{DEFAULT_GRAPH_IRI})}};

  // Insert an internal triple after the snapshot that the rebuild starts from.
  auto originalSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();
  deltaTriples.insertInternalTriplesForTesting(cancellationHandle,
                                               {internalTriple});
  auto newSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();

  // The `Id`s of the existing index are not changed by an empty mapping.
  DeltaTriples newDeltaTriples(index);
  newDeltaTriples.addFromSnapshotDiff(
      index.getImpl(), *originalSnapshot, *newSnapshot,
      qlever::indexRebuilder::IndexRebuildMapping{}, cancellationHandle,
      tracer);
  EXPECT_THAT(newDeltaTriples, NumTriples(0, 0, 0, 1, 0));
  auto state = newDeltaTriples.getLocatedTriplesSharedStateCopy();
  for (auto permutation : Permutation::INTERNAL) {
    EXPECT_TRUE(state->getLocatedTriplesForPermutation<true>(permutation)
                    .isLocatedTriple(internalTriple.permute(
                                         Permutation::toKeyOrder(permutation)),
                                     true))
        << Permutation::toString(permutation);
  }
}

// Test that `addFromSnapshotDiff` gives the external triples and the internal
// triples the same blank nodes. The blank nodes that were allocated after the
// snapshot are not remapped by `remapId`, but rewritten by
// `addFromSnapshotDiff`, which must use the same mapping for all triples.
TEST_F(DeltaTriplesTest, addFromSnapshotDiffKeepsBlankNodesOfInternalTriples) {
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  ad_utility::timer::TimeTracer tracer{"testBlankNodesOfInternalTriples"};
  auto& index = testQec->getIndex();
  DeltaTriples deltaTriples(index);

  // Insert a triple with a new blank node as the subject and the graph and a
  // language-tagged object after the snapshot that the rebuild starts from.
  auto originalSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();
  LocalVocab localVocabOutside = makeLocalVocab();
  auto triples = makeIdTriples(index.getImpl(), localVocabOutside,
                               {"<a> <label> \"x\"@en"});
  auto minIndex = index.getImpl().getBlankNodeManager()->minIndex_;
  triples.at(0).ids()[0] =
      Id::makeFromBlankNodeIndex(BlankNodeIndex::make(minIndex + 1));
  triples.at(0).ids()[3] =
      Id::makeFromBlankNodeIndex(BlankNodeIndex::make(minIndex + 2));
  deltaTriples.insertTriples(cancellationHandle, std::move(triples));
  auto newSnapshot = deltaTriples.getLocatedTriplesSharedStateCopy();

  // A mapping without blank node blocks, so the new blank nodes are not
  // remapped.
  qlever::indexRebuilder::IndexRebuildMapping mapping{};
  mapping.minBlankNodeIndex_ = minIndex;
  DeltaTriples newDeltaTriples(index);
  newDeltaTriples.addFromSnapshotDiff(index.getImpl(), *originalSnapshot,
                                      *newSnapshot, mapping, cancellationHandle,
                                      tracer);

  // The external triple and the language tag triples
  // `<subject> @en@<label> "x"@en <graph>` and `"x"@en ql:langtag <@en>
  // <graph>`.
  const auto& external = newDeltaTriples.triplesSetsNormal_.triplesInserted_;
  const auto& internal = newDeltaTriples.triplesSetsInternal_.triplesInserted_;
  ASSERT_EQ(external.size(), 1);
  ASSERT_EQ(internal.size(), 2);
  auto externalBlankNodes = getBlankNodes(external);
  EXPECT_EQ(externalBlankNodes.size(), 2);
  EXPECT_EQ(getBlankNodes(internal), externalBlankNodes);
}
#endif
