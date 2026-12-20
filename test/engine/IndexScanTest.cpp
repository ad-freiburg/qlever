// Copyright 2023 - 2026 The QLever Authors, in particular:
//
// 2023 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <memory>

#include "../test/PrefilterExpressionTestHelpers.h"
#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/LocalVocabEntryTestHelpers.h"
#include "../util/LocalVocabTestHelpers.h"
#include "../util/TripleComponentTestHelpers.h"
#include "../util/VariableToColumnMapTestHelpers.h"
#include "./LazyJoinTestHelpers.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/operation/IndexScan.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "index/IndexImpl.h"
#include "index/TripleComponentConversions.h"
#include "parser/ParsedQuery.h"

using ad_utility::testing::makeLocalVocab;

static constexpr auto executor = &ad_utility::testing::singleThreadExecutor;

using namespace ad_utility::testing;
using namespace std::chrono_literals;
using ad_utility::source_location;

namespace {
using Tc = TripleComponent;
using Var = Variable;
using LazyResult = Result::LazyResult;

using IndexPair = std::pair<size_t, size_t>;

// NOTE: All the following helper functions always use the `PSO` permutation to
// set up index scans unless explicitly stated otherwise.

// Test that the `partialLazyScanResult` when being materialized to a single
// `IdTable` yields a subset of the full result of the `fullScan`. The `subset`
// is specified via the `expectedRows`, for example {{1, 3}, {7, 8}} means that
// the partialLazyScanResult shall contain the rows number `1, 2, 7` of the full
// scan (upper bounds are not included).
void testLazyScan(
    CompressedRelationReader::IdTableGeneratorInputRange partialLazyScanResult,
    IndexScan& fullScan, const std::vector<IndexPair>& expectedRows,
    const LimitOffsetClause& limitOffset = {},
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  auto alloc = ad_utility::makeUnlimitedAllocator<Id>();
  IdTable lazyScanRes{0, alloc};
  size_t numBlocks = 0;
  for (const auto& block : partialLazyScanResult) {
    if (lazyScanRes.empty()) {
      lazyScanRes.setNumColumns(block.numColumns());
    }
    lazyScanRes.insertAtEnd(block);
    ++numBlocks;
  }

  if (limitOffset.isUnconstrained()) {
    EXPECT_EQ(numBlocks, partialLazyScanResult.details().numBlocksRead_);
    // The number of read elements might be a bit larger than the final result
    // size, because the first and/or last block might be incomplete, meaning
    // that they have to be completely read, but only partially contribute to
    // the result.
    EXPECT_LE(lazyScanRes.size(),
              partialLazyScanResult.details().numElementsRead_);
  }

  auto resFullScan = fullScan.getResult()->cloneIdTable();
  IdTable expected{resFullScan.numColumns(), alloc};

  if (limitOffset.isUnconstrained()) {
    for (auto [lower, upper] : expectedRows) {
      for (auto index : ql::views::iota(lower, upper)) {
        expected.push_back(resFullScan.at(index));
      }
    }
  } else {
    // as soon as a limit clause is applied, we currently ignore the block
    // filter, thus the result of the lazy and the materialized scan become the
    // same.
    expected = resFullScan.clone();
  }

  if (limitOffset.isUnconstrained()) {
    EXPECT_EQ(lazyScanRes, expected);
  } else {
    // If the join on blocks could already determine that there are no matching
    // blocks, then the lazy scan will be empty even with a limit present.
    EXPECT_TRUE((lazyScanRes.empty() && expectedRows.empty()) ||
                lazyScanRes == expected);
  }
}

// Test that when two scans are set up (specified by `tripleLeft` and
// `tripleRight`) on the given knowledge graph), and each scan is lazily
// executed and only contains the blocks that are needed to join both scans,
// then the resulting lazy partial scans only contain the subset of the
// respective full scans as specified by `leftRows` and `rightRows`. For the
// specification of the subset see above.
void testLazyScanForJoinOfTwoScans(
    const std::string& kgTurtle, const SparqlTripleSimple& tripleLeft,
    const SparqlTripleSimple& tripleRight,
    const std::vector<IndexPair>& leftRows,
    const std::vector<IndexPair>& rightRows, size_t rowsPerBlock = 2,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  // As soon as there is a LIMIT clause present, we cannot use the prefiltered
  // blocks.
  std::vector<LimitOffsetClause> limits{{}, {12, 3}, {2, 3}};
  for (const auto& limit : limits) {
    TestIndexConfig config{kgTurtle};
    config.rowsPerBlock = rowsPerBlock;
    auto qec = getQec(std::move(config));
    IndexScan s1{qec, Permutation::PSO, tripleLeft};
    s1.applyLimitOffset(limit, false);
    IndexScan s2{qec, Permutation::PSO, tripleRight};
    auto implForSwitch = [](IndexScan& l, IndexScan& r, const auto& expectedL,
                            const auto& expectedR,
                            const LimitOffsetClause& limitL,
                            const LimitOffsetClause& limitR) {
      auto [scan1, scan2] = (IndexScan::lazyScanForJoinOfTwoScans(l, r));

      testLazyScan(std::move(scan1), l, expectedL, limitL);
      testLazyScan(std::move(scan2), r, expectedR, limitR);
    };
    implForSwitch(s1, s2, leftRows, rightRows, limit, {});
    implForSwitch(s2, s1, rightRows, leftRows, {}, limit);
  }
}

// Test that setting up the lazy partial scans between `tripleLeft` and
// `tripleRight` on the given `kg` throws an exception.
void testLazyScanThrows(const std::string& kg,
                        const SparqlTripleSimple& tripleLeft,
                        const SparqlTripleSimple& tripleRight,
                        source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  auto qec = getQec(kg);
  IndexScan s1{qec, Permutation::PSO, tripleLeft};
  IndexScan s2{qec, Permutation::PSO, tripleRight};
  EXPECT_ANY_THROW(IndexScan::lazyScanForJoinOfTwoScans(s1, s2));
}

// Test that a lazy partial scan for a join of the `scanTriple` with a
// materialized join column result that is specified by the `columnEntries`
// yields only the subsets specified by the `expectedRows`.
void testLazyScanForJoinWithColumn(
    const std::string& kg, const SparqlTripleSimple& scanTriple,
    std::vector<TripleComponent> columnEntries,
    const std::vector<IndexPair>& expectedRows,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  auto qec = getQec(kg);
  IndexScan scan{qec, Permutation::PSO, scanTriple};
  IdColumn column;
  for (const auto& entry : columnEntries) {
    column.push_back(toValueId(entry, qec->getIndex()).value());
  }

  auto lazyScan = scan.lazyScanForJoinOfColumnWithScan(column);
  testLazyScan(std::move(lazyScan), scan, expectedRows);
}

// Test the same scenario as the previous function, but assumes that the
// setting up of the lazy scan fails with an exception.
void testLazyScanWithColumnThrows(
    const std::string& kg, const SparqlTripleSimple& scanTriple,
    const std::vector<TripleComponent>& columnEntries,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto t = generateLocationTrace(l);
  auto qec = getQec(kg);
  IndexScan s1{qec, Permutation::PSO, scanTriple};
  IdColumn column;
  for (const auto& entry : columnEntries) {
    column.push_back(toValueId(entry, qec->getIndex()).value());
  }

  // We need this to suppress the warning about a [[nodiscard]] return value
  // being unused.
  auto makeScan = [&column, &s1]() {
    [[maybe_unused]] auto scan = s1.lazyScanForJoinOfColumnWithScan(column);
  };
  EXPECT_ANY_THROW(makeScan());
}

//______________________________________________________________________________
// Check that the `IndexScan` computes correct prefiltered `IdTable`s w.r.t.
// the applied `PrefilterExpression` given a `<PrefilterExpression, Variable>`
// pair was successfully set. In addition, if
// `std::optional<IndexScan::PrefilterVariablePair> pr2` contains a value, its
// additional `PrefilterExpression` is also applied (if possible). This
// corresponds logically to a conjunction over two `PrefilterExpression`s
// applied. For convenience we assert this for the IdTable column on which the
// `PrefilterExpression` was applied.
const auto testSetAndMakeScanWithPrefilterExpr =
    [](const std::string& kg, const SparqlTripleSimple& triple,
       const Permutation::Enum permutation,
       IndexScan::PrefilterVariablePair pr1,
       const std::vector<ValueId>& expectedIdsOnFilterColumn,
       bool prefilterCanBeSet,
       std::optional<IndexScan::PrefilterVariablePair> pr2 = std::nullopt,
       source_location l = AD_CURRENT_SOURCE_LOC()) {
      auto t = generateLocationTrace(l);
      IndexScan scan{getQec(kg), permutation, triple};
      auto variable = pr1.second;
      auto optUpdatedQet =
          scan.getUpdatedQueryExecutionTreeWithPrefilterApplied(
              makeFilterExpression::filterHelper::makePrefilterVec(
                  std::move(pr1)));
      if (pr2.has_value() && optUpdatedQet.has_value()) {
        // Testing with a second `PrefilterExpression`s only makes sense if the
        // first `PrefilterExpression` was successfully applied.
        ASSERT_TRUE(optUpdatedQet.has_value());
        optUpdatedQet =
            optUpdatedQet.value()
                ->getUpdatedQueryExecutionTreeWithPrefilterApplied(
                    makeFilterExpression::filterHelper::makePrefilterVec(
                        std::move(pr2.value())))
                .value_or(optUpdatedQet.value());
      }
      if (optUpdatedQet.has_value()) {
        auto updatedQet = optUpdatedQet.value();
        ASSERT_TRUE(prefilterCanBeSet);
        // Check that the prefiltering procedure yields the correct result given
        // that the <PrefilterExpression, Variable> pair is correctly assigned
        // to the IndexScan.
        IdTable idTableFiltered = updatedQet->getRootOperation()
                                      ->computeResultOnlyForTesting()
                                      .cloneIdTable();
        auto isColumnIdSpan =
            idTableFiltered.getColumn(updatedQet->getVariableColumn(variable));
        ASSERT_EQ(
            (std::vector<Id>{isColumnIdSpan.begin(), isColumnIdSpan.end()}),
            expectedIdsOnFilterColumn);
      } else {
        // Check our prediction that the prefilter with the given
        // <PrefilterExpression, Variable> pair is not applicable (no updated
        // QueryExecutionTree is returned).
        ASSERT_FALSE(prefilterCanBeSet);
      }
    };

}  // namespace

TEST(IndexScan, lazyScanForJoinOfTwoScans) {
  SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<p>"), Tc{Var{"?y"}}};
  SparqlTripleSimple xqz{Tc{Var{"?x"}}, iri("<q>"), Tc{Var{"?z"}}};
  {
    // In the tests we have a blocksize of two triples per block, and a new
    // block is started for a new relation. That explains the spacing of the
    // following example knowledge graphs.
    std::string kg =
        "<a> <p> <A>. <a> <p> <A2>. "
        "<a> <p> <A3> . <b> <p> <B>. "
        "<b> <p> <B2> ."
        "<b> <q> <xb>. <b> <q> <xb2> .";

    // When joining the <p> and <x> relations, we only need to read the last two
    // blocks of the <p> relation, as <a> never appears as a subject in <x>.
    // This means that the lazy partial scan can skip the first two triples.
    testLazyScanForJoinOfTwoScans(kg, xpy, xqz, {{2, 5}}, {{0, 2}});
  }
  {
    std::string kg =
        "<a> <p2> <A>. <a> <p2> <A2>. "
        "<a> <p2> <A3> . <b> <p2> <B>. "
        "<b> <q2> <xb>. <b> <q2> <xb2> .";
    // No triple for relation <p> (which doesn't even appear in the knowledge
    // graph), so both lazy scans are empty.
    testLazyScanForJoinOfTwoScans(kg, xpy, xqz, {}, {});
  }
  {
    // No triple for relation <x> (which does appear in the knowledge graph, but
    // not as a predicate), so both lazy scans are empty.
    std::string kg =
        "<a> <p> <A>. <a> <p> <A2>. "
        "<a> <p> <A3> . <b> <p> <B>. "
        "<b> <x2> <x>. <b> <x2> <xb2> .";
    testLazyScanForJoinOfTwoScans(kg, xpy, xqz, {}, {});
  }
  SparqlTripleSimple bpx{Tc{iri("<b>")}, iri("<p>"), Tc{Var{"?x"}}};
  {
    std::string kg =
        "<a> <p> <a1>. <a> <p> <a2>. "
        "<a> <p> <a3> . <b> <p> <x1>. "
        "<b> <p> <x2> . <b> <p> <x3>. "
        "<b> <p> <x4> . <b> <p> <x7>. "
        "<x2> <q> <xb>. <x5> <q> <xb2> ."
        "<x5> <q> <xb>. <x9> <q> <xb2> ."
        "<x91> <q> <xb>. <x93> <q> <xb2> .";
    testLazyScanForJoinOfTwoScans(kg, bpx, xqz, {{1, 5}}, {{0, 4}});
  }
  {
    // In this example we use 3 triples per block and the `<p>`
    // permutation is standing in a single block together with the previous
    // `<o>` relation. The lazy scans are however still aware that the relevant
    // part of the block (`<b> <p> ?x`) only  goes from `<x80>` through `<x90>`,
    // so it is not necessary to scan the first block of the `<q>` relation
    // which only has subjects <= `<x5>`.
    std::string kg =
        "<a> <o> <a1>. <b> <p> <x80>. <b> <p> <x90>. "
        "<x2> <q> <xb>. <x5> <q> <xb2> . <x5> <q> <xb>. "
        "<x9> <q> <xb2> . <x91> <q> <xb>. <x93> <q> <xb2> .";
    testLazyScanForJoinOfTwoScans(kg, bpx, xqz, {{0, 2}}, {{3, 6}}, 3);
  }
  {
    std::string kg =
        "<a> <p> <a1>. <a> <p> <a2>. "
        "<a> <p> <a3> . <b> <p> <x1>. "
        "<x2> <q> <xb>. <x5> <q> <xb2> ."
        "<x5> <q> <xb>. <x9> <q> <xb2> ."
        "<x91> <q> <xb>. <x93> <q> <xb2> .";
    // Scan for a fixed subject that appears in the kg but not as the subject of
    // the <p> predicate.
    SparqlTripleSimple xb2px{Tc{iri("<xb2>")}, iri("<p>"), Tc{Var{"?x"}}};
    testLazyScanForJoinOfTwoScans(kg, bpx, xqz, {}, {});
  }
  {
    std::string kg =
        "<a> <p> <a1>. <a> <p> <a2>. "
        "<a> <p> <a3> . <b> <p> <x1>. "
        "<x2> <q> <xb>. <x5> <q> <xb2> ."
        "<x5> <q> <xb>. <x9> <q> <xb2> ."
        "<x91> <q> <xb>. <x93> <q> <xb2> .";
    // Scan for a fixed subject that is not even in the knowledge graph.
    SparqlTripleSimple xb2px{Tc{iri("<notInKg>")}, iri("<p>"), Tc{Var{"?x"}}};
    testLazyScanForJoinOfTwoScans(kg, bpx, xqz, {}, {});
  }

  // Corner cases
  {
    std::string kg = "<a> <b> <c> .";
    SparqlTripleSimple xyz{Tc{Var{"?x"}}, Var{"?y"}, Tc{Var{"?z"}}};
    testLazyScanThrows(kg, xyz, xqz);
    testLazyScanThrows(kg, xyz, xqz);
    testLazyScanThrows(kg, xyz, xyz);
    testLazyScanThrows(kg, xqz, xyz);

    // The first variable must be matching (subject variable is ?a vs ?x)
    SparqlTripleSimple abc{Tc{Var{"?a"}}, iri("<b>"), Tc{Var{"?c"}}};
    testLazyScanThrows(kg, abc, xqz);

    // If both scans have two variables, then the second variable must not
    // match.
    testLazyScanThrows(kg, abc, abc);
  }
}

TEST(IndexScan, lazyScanForJoinOfColumnWithScanTwoVariables) {
  SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<p>"), Tc{Var{"?y"}}};
  // In the tests we have a blocksize of two triples per block, and a new
  // block is started for a new relation. That explains the spacing of the
  // following example knowledge graphs.
  std::string kg =
      "<a> <p> <A>. <a> <p> <A2>. "
      "<a> <p> <A3> . <b> <p> <B>. "
      "<b> <p> <B2> ."
      "<b> <q> <xb>. <b> <q> <xb2> .";
  {
    std::vector<TripleComponent> column{iri("<a>"), iri("<b>"), iri("<q>"),
                                        iri("<xb>")};
    // We need to scan all the blocks that contain the `<p>` predicate.
    testLazyScanForJoinWithColumn(kg, xpy, column, {{0, 5}});
  }
  {
    std::vector<TripleComponent> column{iri("<b>"), iri("<q>"), iri("<xb>")};
    // The first block only contains <a> which doesn't appear in the first
    // block.
    testLazyScanForJoinWithColumn(kg, xpy, column, {{2, 5}});
  }
  {
    std::vector<TripleComponent> column{iri("<a>"), iri("<q>"), iri("<xb>")};
    // The first block only contains <a> which only appears in the first two
    // blocks.
    testLazyScanForJoinWithColumn(kg, xpy, column, {{0, 4}});
  }
  {
    std::vector<TripleComponent> column{iri("<a>"), iri("<q>"), iri("<xb>")};
    // <f> does not appear as a predicate, so the result is empty.
    SparqlTripleSimple efg{Tc{Var{"?e"}}, iri("<f>"), Tc{Var{"?g"}}};
    testLazyScanForJoinWithColumn(kg, efg, column, {});
  }
}

TEST(IndexScan, lazyScanForJoinOfColumnWithScanOneVariable) {
  SparqlTripleSimple bpy{Tc{iri("<b>")}, iri("<p>"), Tc{Var{"?x"}}};
  std::string kg =
      "<a> <p> <s0>. <a> <p> <s7>. "
      "<a> <p> <s99> . <b> <p> <s0>. "
      "<b> <p> <s2> . <b> <p> <s3>. "
      "<b> <p> <s6> . <b> <p> <s9>. "
      "<b> <q> <s3>. <b> <q> <s5> .";
  {
    // The subject (<b>) and predicate (<b>) are fixed, so the object is the
    // join column
    std::vector<TripleComponent> column{iri("<s0>"), iri("<s7>"), iri("<s99>")};
    // We don't need to scan the middle block that only has <s2> and <s3>
    testLazyScanForJoinWithColumn(kg, bpy, column, {{0, 1}, {3, 5}});
  }
}

TEST(IndexScan, lazyScanForJoinOfColumnWithScanCornerCases) {
  SparqlTripleSimple threeVars{Tc{Var{"?x"}}, Var{"?b"}, Tc{Var{"?y"}}};
  std::string kg =
      "<a> <p> <A>. <a> <p> <A2>. "
      "<a> <p> <A3> . <b> <p> <B>. "
      "<b> <p> <B2> ."
      "<b> <q> <xb>. <b> <q> <xb2> .";

  // Full index scan (three variables).
  std::vector<TripleComponent> column{iri("<a>"), iri("<b>"), iri("<q>"),
                                      iri("<xb>")};
  // only `<q>` matches (we join on the predicate), so we only get the last
  // block.
  testLazyScanForJoinWithColumn(kg, threeVars, column, {{5, 7}});

  // The join column must be sorted.
  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    std::vector<TripleComponent> unsortedColumn{iri("<a>"), iri("<b>"),
                                                iri("<a>")};
    SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<p>"), Tc{Var{"?y"}}};
    testLazyScanWithColumnThrows(kg, xpy, unsortedColumn);
  }
}

TEST(IndexScan, additionalColumn) {
  auto qec = getQec("<x> <y> <z>.");
  using V = Variable;
  SparqlTripleSimple triple{V{"?x"}, iri("<y>"), V{"?z"}};
  triple.additionalScanColumns_.emplace_back(
      ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN, V{"?xpattern"});
  triple.additionalScanColumns_.emplace_back(
      ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN, V{"?ypattern"});
  auto scan = IndexScan{qec, Permutation::PSO, triple};
  ASSERT_EQ(scan.getResultWidth(), 4);
  auto col = makeAlwaysDefinedColumn;
  auto expected = makeVariableToColumnMap({{V{"?x"}, col(0)},
                                           {V{"?z"}, col(1)},
                                           {V("?xpattern"), col(2)},
                                           {V("?ypattern"), col(3)}});
  ASSERT_THAT(scan.getExternallyVisibleVariableColumns(),
              ::testing::UnorderedElementsAreArray(expected));
  ASSERT_THAT(scan.getCacheKey(),
              ::testing::ContainsRegex("Additional Columns: 4 5"));
  auto res = scan.computeResultOnlyForTesting();
  auto getId = makeGetId(qec->getIndex());
  auto I = IntId;
  // <x> is the only subject, so it has pattern 0, <z> doesn't appear as a
  // subject, so it has no pattern.
  auto exp = makeIdTableFromVector(
      {{getId("<x>"), getId("<z>"), I(0), I(Pattern::NoPattern)}});
  EXPECT_THAT(res.idTableView(), ::testing::ElementsAreArray(exp));
}

// Test that a `BIND` of a constant that equals a fixed component of the scan
// triple is pushed into the `IndexScan` as a constant column.
TEST(IndexScan, makeTreeWithBindColumnOfConstant) {
  // A scan `?s <p> ?o` with two rows, and `BIND`s of constants to `?c`.
  auto qec = getQec("<x> <p> <o1>, <o2>. <y> <q> <o1>.");
  auto getId = makeGetId(qec->getIndex());
  auto [x, p, o1, o2] =
      std::tuple{getId("<x>"), getId("<p>"), getId("<o1>"), getId("<o2>")};
  using V = Variable;
  IndexScan scan{qec, Permutation::PSO,
                 SparqlTripleSimple{V{"?s"}, iri("<p>"), V{"?o"}}};
  auto bind = [](std::shared_ptr<sparqlExpression::SparqlExpression> expr,
                 V target = V{"?c"}) {
    return parsedQuery::Bind{
        sparqlExpression::SparqlExpressionPimpl{std::move(expr), "constant"},
        std::move(target)};
  };
  auto bindIri = [&bind](std::string_view s, V target = V{"?c"}) {
    return bind(std::make_shared<sparqlExpression::IriExpression>(iri(s)),
                std::move(target));
  };

  // `BIND(<p> AS ?c)` adds an always defined column with `<p>` in each row,
  // also when the result is computed lazily.
  auto tree = scan.makeTreeWithBindColumn(bindIri("<p>"));
  ASSERT_TRUE(tree.has_value());
  auto col = makeAlwaysDefinedColumn;
  EXPECT_THAT(tree.value()->getVariableColumns(),
              ::testing::UnorderedElementsAreArray(makeVariableToColumnMap(
                  {{V{"?s"}, col(0)}, {V{"?o"}, col(1)}, {V{"?c"}, col(2)}})));
  EXPECT_THAT(
      tree.value()->getCacheKey(),
      ::testing::HasSubstr(absl::StrCat("Constant Columns: ", p.getBits())));
  auto expected = makeIdTableFromVector({{x, o1, p}, {x, o2, p}});
  auto& op = *tree.value()->getRootOperation();
  EXPECT_EQ(op.computeResultOnlyForTesting().idTableView(), expected);
  EXPECT_EQ(
      aggregateTables(op.computeResultOnlyForTesting(true).idTables(), 3).first,
      expected);

  // A constant that is not a fixed component (`<q>`), is not in the
  // vocabulary (`<notInVocab>`), or an expression that is not a constant is
  // not pushed down.
  EXPECT_FALSE(scan.makeTreeWithBindColumn(bindIri("<q>")).has_value());
  EXPECT_FALSE(
      scan.makeTreeWithBindColumn(bindIri("<notInVocab>")).has_value());
  EXPECT_FALSE(
      scan
          .makeTreeWithBindColumn(bind(
              std::make_shared<sparqlExpression::VariableExpression>(V{"?s"})))
          .has_value());

  // A blank node is not pushed down, even if it is a fixed component (its `Id`
  // might have to be kept alive by a `LocalVocab`).
  auto blankNode = Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0));
  IndexScan scanWithBlankNode{
      qec, Permutation::POS,
      SparqlTripleSimple{V{"?s"}, iri("<p>"), TripleComponent{blankNode}}};
  EXPECT_FALSE(
      scanWithBlankNode
          .makeTreeWithBindColumn(
              bind(std::make_shared<sparqlExpression::IdExpression>(blankNode)))
          .has_value());

  // The second fixed component of `?s <p> <o1>` is also a constant column.
  IndexScan scanWithTwoFixed{
      qec, Permutation::POS,
      SparqlTripleSimple{V{"?s"}, iri("<p>"), iri("<o1>")}};
  auto treeWithObject =
      scanWithTwoFixed.makeTreeWithBindColumn(bindIri("<o1>"));
  ASSERT_TRUE(treeWithObject.has_value());
  EXPECT_EQ(treeWithObject.value()
                ->getRootOperation()
                ->computeResultOnlyForTesting()
                .idTableView(),
            makeIdTableFromVector({{x, o1}}));

  // A `BIND` to a variable of the triple that is stripped away (`?o`) is not
  // pushed down (the stripped column must not come back).
  auto strippedTree = scan.makeTreeWithStrippedColumns({V{"?s"}});
  ASSERT_TRUE(strippedTree.has_value());
  EXPECT_FALSE(strippedTree.value()
                   ->makeTreeWithBindColumn(bindIri("<p>", V{"?o"}))
                   .has_value());

  // A constant column added to a scan with stripped columns is kept, and
  // comes after the remaining variables.
  auto strippedWithConstant =
      strippedTree.value()->makeTreeWithBindColumn(bindIri("<p>"));
  ASSERT_TRUE(strippedWithConstant.has_value());
  EXPECT_EQ(strippedWithConstant.value()
                ->getRootOperation()
                ->computeResultOnlyForTesting()
                .idTableView(),
            makeIdTableFromVector({{x, p}, {x, p}}));

  // Stripping a constant column removes it from the scan, keeping it yields
  // the column after the remaining variables.
  const auto& scanWithConstant =
      dynamic_cast<const IndexScan&>(*tree.value()->getRootOperation());
  auto withoutConstant =
      scanWithConstant.makeTreeWithStrippedColumns({V{"?s"}});
  ASSERT_TRUE(withoutConstant.has_value());
  EXPECT_TRUE(dynamic_cast<const IndexScan&>(
                  *withoutConstant.value()->getRootOperation())
                  .constantColumns()
                  .empty());
  auto withConstant =
      scanWithConstant.makeTreeWithStrippedColumns({V{"?s"}, V{"?c"}});
  ASSERT_TRUE(withConstant.has_value());
  EXPECT_EQ(withConstant.value()
                ->getRootOperation()
                ->computeResultOnlyForTesting()
                .idTableView(),
            makeIdTableFromVector({{x, p}, {x, p}}));
}

// Test the cases in which `makeCopyWithSelectedBlocks` does not restrict the
// scan. Only in the last case is the selector called (and declines).
TEST(IndexScan, makeCopyWithSelectedBlocksWithoutRestriction) {
  // A relation `<p>` with four numeric objects in one block, and a selector
  // that counts its calls and never restricts.
  TestIndexConfig config{"<a> <p> 1 . <b> <p> 2 . <c> <p> 4 . <d> <p> 5 ."};
  config.rowsPerBlock = 4;
  auto* qec = getQec(std::move(config));
  size_t numCalls = 0;
  auto selector = [&numCalls](const IndexScan::BlocksOfSortedVariable&)
      -> std::optional<std::vector<size_t>> {
    ++numCalls;
    return std::nullopt;
  };
  auto makeCopy = [qec, &selector](const SparqlTripleSimple& triple,
                                   const LimitOffsetClause& limitOffset = {}) {
    IndexScan scan{qec, Permutation::POS, triple};
    scan.applyLimitOffset(limitOffset, true);
    return scan.makeCopyWithSelectedBlocks(selector);
  };

  // The scan has a `LIMIT` of its own.
  EXPECT_FALSE(makeCopy({Var{"?s"}, iri("<p>"), Var{"?x"}},
                        LimitOffsetClause{._limit = 1})
                   .has_value());
  // No blocks, because `<a>` is not a predicate.
  EXPECT_FALSE(makeCopy({Var{"?s"}, iri("<a>"), Var{"?x"}}).has_value());
  // No variable.
  EXPECT_FALSE(makeCopy({iri("<a>"), iri("<p>"), Tc{int64_t{1}}}).has_value());
  // An empty result, although the block of `<p>` covers the value `3`.
  EXPECT_FALSE(makeCopy({Var{"?s"}, iri("<p>"), Tc{int64_t{3}}}).has_value());
  EXPECT_EQ(numCalls, 0);

  // A scan with a variable and a non-empty result calls the selector, which
  // declines.
  EXPECT_FALSE(makeCopy({Var{"?s"}, iri("<p>"), Var{"?x"}}).has_value());
  EXPECT_EQ(numCalls, 1);
}

// Test that the cache keys of two `IndexScan`s are different if their objects
// are doubles that agree in the first 13 significant digits.
TEST(IndexScan, cacheKeyOfDoubles) {
  // The cache key of the scan `?x <y> object` on a small index.
  auto qec = getQec("<x> <y> <z>.");
  auto cacheKey = [&qec](double object) {
    SparqlTripleSimple triple{Variable{"?x"}, iri("<y>"), object};
    return std::string{IndexScan{qec, Permutation::POS, triple}.getCacheKey()};
  };

  // Equal doubles have the same cache key, doubles that only differ after the
  // 13th significant digit have different cache keys.
  EXPECT_EQ(cacheKey(0.1234567890123), cacheKey(0.1234567890123));
  EXPECT_NE(cacheKey(0.1234567890123), cacheKey(0.1234567890123456));
}

// Test that the graphs by which an `IndexScan` is to be filtered is correctly
// reflected in its cache key and its `ScanSpecification`.
TEST(IndexScan, namedGraphs) {
  auto qec = getQec("<x> <y> <z>.");
  using V = Variable;
  SparqlTripleSimple triple{V{"?x"}, iri("<y>"), V{"?z"}};
  ad_utility::HashSet<TripleComponent> graphs{
      TripleComponent::Iri::fromIriref("<graph1>"),
      TripleComponent::Iri::fromIriref("<graph2>")};
  auto scan = IndexScan{qec, Permutation::PSO, triple,
                        IndexScan::Graphs::Whitelist(graphs)};
  using namespace testing;
  EXPECT_EQ(scan.graphsToFilter(), IndexScan::Graphs::Whitelist(graphs));
  // HashSet order is non-deterministic.
  EXPECT_THAT(scan.getCacheKey(),
              AnyOf(HasSubstr("GRAPHS: Whitelist <graph1> <graph2>"),
                    HasSubstr("GRAPHS: Whitelist <graph2> <graph1>")));
  EXPECT_THAT(scan.getScanSpecificationTc().graphFilter(),
              Eq(IndexScan::Graphs::Whitelist(graphs)));

  auto scanNoGraphs = IndexScan{qec, Permutation::PSO, triple};
  EXPECT_EQ(scanNoGraphs.graphsToFilter(), IndexScan::Graphs::All());
  EXPECT_THAT(scanNoGraphs.getCacheKey(), HasSubstr("GRAPHS: ALL"));
  EXPECT_THAT(scanNoGraphs.getScanSpecificationTc().graphFilter(),
              Eq(IndexScan::Graphs::All()));

  TripleComponent defaultGraph{iri(DEFAULT_GRAPH_IRI)};

  auto scanNamedGraphs = IndexScan{qec, Permutation::PSO, triple,
                                   IndexScan::Graphs::Blacklist(defaultGraph)};
  EXPECT_EQ(scanNamedGraphs.graphsToFilter(),
            IndexScan::Graphs::Blacklist(defaultGraph));
  EXPECT_THAT(scanNamedGraphs.getCacheKey(),
              HasSubstr("GRAPHS: Blacklist "
                        "<http://qlever.cs.uni-freiburg.de/builtin-functions/"
                        "default-graph>"));
  EXPECT_THAT(scanNamedGraphs.getScanSpecificationTc().graphFilter(),
              Eq(IndexScan::Graphs::Blacklist(defaultGraph)));
}

// _____________________________________________________________________________
TEST(IndexScan, getResultSizeOfScan) {
  auto qec = getQec("<x> <p> <s1>, <s2>. <x> <p2> <s1>.");
  auto getId = makeGetId(qec->getIndex());
  using V = Variable;
  using I = TripleComponent::Iri;

  {
    SparqlTripleSimple scanTriple{V{"?x"}, V("?y"), V{"?z"}};
    IndexScan scan{qec, Permutation::Enum::PSO, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 3);
    // Full scan uses an estimate (number of total triples).
    EXPECT_FALSE(scan.sizeEstimateIsExactForTesting());
  }
  {
    SparqlTripleSimple scanTriple{V{"?x"}, I::fromIriref("<p>"), V{"?y"}};
    IndexScan scan{qec, Permutation::Enum::PSO, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 2);
    EXPECT_TRUE(scan.sizeEstimateIsExactForTesting());
  }
  {
    SparqlTripleSimple scanTriple{I::fromIriref("<x>"), I::fromIriref("<p>"),
                                  V{"?y"}};
    IndexScan scan{qec, Permutation::Enum::PSO, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 2);
    EXPECT_TRUE(scan.sizeEstimateIsExactForTesting());
  }
  {
    SparqlTripleSimple scanTriple{V("?x"), I::fromIriref("<p>"),
                                  I::fromIriref("<s1>")};
    IndexScan scan{qec, Permutation::Enum::POS, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 1);
    EXPECT_TRUE(scan.sizeEstimateIsExactForTesting());
  }
  // 0 variables
  {
    SparqlTripleSimple scanTriple{I::fromIriref("<x>"), I::fromIriref("<p>"),
                                  I::fromIriref("<s1>")};
    IndexScan scan{qec, Permutation::Enum::POS, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 1);
    EXPECT_ANY_THROW(scan.getMultiplicity(0));
    auto res = scan.computeResultOnlyForTesting();
    ASSERT_EQ(res.idTableView().numRows(), 1);
    ASSERT_EQ(res.idTableView().numColumns(), 0);
    EXPECT_TRUE(scan.sizeEstimateIsExactForTesting());
  }
  {
    SparqlTripleSimple scanTriple{I::fromIriref("<x2>"), I::fromIriref("<p>"),
                                  I::fromIriref("<s1>")};
    IndexScan scan{qec, Permutation::Enum::POS, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 1);
    EXPECT_EQ(scan.getExactSize(), 0);
    EXPECT_TRUE(scan.sizeEstimateIsExactForTesting());
  }
  {
    SparqlTripleSimple scanTriple{I::fromIriref("<x>"), I::fromIriref("<p>"),
                                  I::fromIriref("<p>")};
    IndexScan scan{qec, Permutation::Enum::POS, scanTriple};
    EXPECT_EQ(scan.getSizeEstimate(), 0);
    EXPECT_ANY_THROW(scan.getMultiplicity(0));
    auto res = scan.computeResultOnlyForTesting();
    ASSERT_EQ(res.idTableView().numRows(), 0);
    ASSERT_EQ(res.idTableView().numColumns(), 0);
    EXPECT_TRUE(scan.sizeEstimateIsExactForTesting());
  }
}

// Test that the size estimate of a scan with two variables is taken from the
// per-relation metadata if the relation has an entry there, and that it is
// exact iff no block of the relation has located triples.
TEST(IndexScan, getResultSizeOfScanFromRelationMetadata) {
  // A large relation `<p>` and two small relations `<q>` and `<r>`. With two
  // rows per block, `<p>` is stored in blocks of its own and has a metadata
  // entry, `<q>` and `<r>` share one block and have none.
  std::string kg;
  for (size_t i = 0; i < 50; ++i) {
    kg += absl::StrCat("<x", i, "> <p> <y", i, "> . ");
  }
  kg += "<x0> <q> <y0> . <x0> <r> <y0> .";
  TestIndexConfig config{kg};
  config.rowsPerBlock = 2;
  auto index = std::make_shared<Index>(makeTestIndex(std::move(config)));
  auto getId = makeGetId(*index);
  const auto& pso = index->getImpl().getPermutation(Permutation::PSO);
  ASSERT_TRUE(pso.metaData().getMetaDataIfPresent(getId("<p>")).has_value());
  ASSERT_FALSE(pso.metaData().getMetaDataIfPresent(getId("<q>")).has_value());

  // The size estimate of the scan `?x <predicate> ?y` and whether it is exact.
  // Each scan needs a new `QueryExecutionContext`, because the located triples
  // are read from the snapshot taken at its creation.
  QueryResultCache cache;
  NamedResultCache namedCache;
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  std::unique_ptr<QueryExecutionContext> qec = nullptr;
  auto sizeEstimate = [&](const std::string& predicate) {
    qec = std::make_unique<QueryExecutionContext>(
        index, &cache, makeAllocator(ad_utility::MemorySize::megabytes(100)),
        &namedCache, materializedViewsManager, executor());
    SparqlTripleSimple scanTriple{Variable{"?x"},
                                  TripleComponent::Iri::fromIriref(predicate),
                                  Variable{"?y"}};
    IndexScan scan{qec.get(), Permutation::PSO, scanTriple};
    return std::pair{scan.getSizeEstimate(),
                     scan.sizeEstimateIsExactForTesting()};
  };
  using EstimateAndExact = std::pair<size_t, bool>;

  // Without updates, both estimates are exact, that of `<p>` from the
  // metadata and that of `<q>` from its block.
  EXPECT_EQ(sizeEstimate("<p>"), EstimateAndExact(50, true));
  EXPECT_EQ(sizeEstimate("<q>"), EstimateAndExact(1, true));

  // A triple inserted into a block of `<p>` leaves the estimate of `<p>`
  // unchanged, but makes it inexact.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  auto g = qlever::specialIds().at(QLEVER_INTERNAL_GRAPH_IRI);
  auto p = getId("<p>");
  auto r = getId("<r>");
  auto x0 = getId("<x0>");
  auto y0 = getId("<y0>");
  index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    deltaTriples.insertTriples(cancellationHandle,
                               {IdTriple<0>{std::array{x0, p, x0, g}}});
  });
  EXPECT_EQ(sizeEstimate("<p>"), EstimateAndExact(50, false));

  // A triple deleted from a block that does not belong to `<p>` keeps the
  // estimate of `<p>` exact.
  index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    deltaTriples.clear();
    deltaTriples.deleteTriples(cancellationHandle,
                               {IdTriple<0>{std::array{x0, r, y0, g}}});
  });
  EXPECT_EQ(sizeEstimate("<p>"), EstimateAndExact(50, true));
}

// Test that the size estimate of a scan with two fixed columns, none of whose
// blocks lies completely in the scan, is at most the average number of rows
// per value of the second column in the relation of the first column.
TEST(IndexScan, getSizeEstimateFromMultiplicityOfRelation) {
  // A relation `<p>` with two objects for each of 300 subjects, a relation
  // `<q>` with 90 objects for each of three subjects, and a small relation
  // `<r>`. With 100 rows per block, `<p>` and `<q>` are stored in blocks of
  // their own and have a metadata entry, `<r>` has none.
  std::string kg;
  for (size_t i = 0; i < 300; ++i) {
    kg += absl::StrCat("<x", i, "> <p> <y", i, "> , <z", i, "> .\n");
  }
  for (size_t i = 0; i < 3; ++i) {
    for (size_t j = 0; j < 90; ++j) {
      kg += absl::StrCat("<x", i, "> <q> <y", j, "> .\n");
    }
  }
  kg += "<x0> <r> <y0> . <x1> <r> <y1> .";
  TestIndexConfig config{kg};
  config.rowsPerBlock = 100;
  auto qec = getQec(std::move(config));
  auto getId = makeGetId(qec->getIndex());
  const auto& pso = qec->getIndex().getImpl().getPermutation(Permutation::PSO);
  ASSERT_TRUE(pso.metaData().getMetaDataIfPresent(getId("<p>")).has_value());
  ASSERT_TRUE(pso.metaData().getMetaDataIfPresent(getId("<q>")).has_value());
  ASSERT_FALSE(pso.metaData().getMetaDataIfPresent(getId("<r>")).has_value());

  // The size estimate of the scan `<x1> <predicate> ?y`.
  auto sizeEstimate = [&](const std::string& predicate) {
    SparqlTripleSimple scanTriple{TripleComponent::Iri::fromIriref("<x1>"),
                                  TripleComponent::Iri::fromIriref(predicate),
                                  Variable{"?y"}};
    IndexScan scan{qec, Permutation::PSO, scanTriple};
    return scan.getSizeEstimate();
  };

  // For `<p>`, the estimate is the two objects per subject, and not the fixed
  // fraction of the block (100 / 5 with the default divisor).
  EXPECT_EQ(sizeEstimate("<p>"), 2);

  // For `<q>`, the fixed fraction of the block is smaller than the 90 objects
  // per subject and remains the estimate. The 90 rows of `<x1>` lie in two
  // blocks, neither of them completely in the scan.
  EXPECT_EQ(sizeEstimate("<q>"), 40);

  // For `<r>`, there is no stored multiplicity, and the estimate is unchanged
  // (the block of `<r>` has fewer rows than the divisor).
  EXPECT_EQ(sizeEstimate("<r>"), 1);
}

// _____________________________________________________________________________
TEST(IndexScan, getResultSizeOfScanWithDeltaTriples) {
  auto index = std::make_shared<Index>(
      makeTestIndex("getResultSizeOfScanWithDeltaTriples",
                    "<a> <a> <a> . <b> <b> <b> . <c> <c> <c> ."));
  auto getId = makeGetId(*index);
  auto g = qlever::specialIds().at(QLEVER_INTERNAL_GRAPH_IRI);
  auto a = getId("<a>");
  auto b = getId("<b>");
  using V = Variable;

  QueryResultCache cache;
  NamedResultCache namedCache;
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  std::unique_ptr<QueryExecutionContext> qec = nullptr;

  auto makeScan = [&]() {
    qec = std::make_unique<QueryExecutionContext>(
        index, &cache, makeAllocator(ad_utility::MemorySize::megabytes(100)),
        &namedCache, materializedViewsManager, executor());

    SparqlTripleSimple scanTriple{V{"?x"}, V("?y"), V{"?z"}};
    return IndexScan{qec.get(), Permutation::Enum::PSO, scanTriple};
  };

  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  // Since the rough estimate doesn't know if the delta triples are inserts or
  // deletions, the estimate remains the same regardless of the delta triples.
  {
    index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
      deltaTriples.insertTriples(cancellationHandle,
                                 {IdTriple<0>{std::array{a, a, a, g}}});
      deltaTriples.deleteTriples(cancellationHandle,
                                 {IdTriple<0>{std::array{b, b, b, g}}});
    });
    auto scan = makeScan();
    EXPECT_EQ(scan.getSizeEstimate(), 3);
    EXPECT_FALSE(scan.sizeEstimateIsExactForTesting());
  }
  {
    index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
      deltaTriples.insertTriples(cancellationHandle,
                                 {IdTriple<0>{std::array{b, b, b, g}}});
    });
    auto scan = makeScan();
    EXPECT_EQ(scan.getSizeEstimate(), 3);
    EXPECT_FALSE(scan.sizeEstimateIsExactForTesting());
  }
  {
    index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
      deltaTriples.deleteTriples(cancellationHandle,
                                 {IdTriple<0>{std::array{a, a, a, g}}});
      deltaTriples.deleteTriples(cancellationHandle,
                                 {IdTriple<0>{std::array{b, b, b, g}}});
    });
    auto scan = makeScan();
    EXPECT_EQ(scan.getSizeEstimate(), 3);
    EXPECT_FALSE(scan.sizeEstimateIsExactForTesting());
  }
}

namespace {
// Return a `QueryExecutionContext` that is used in some of the tests below,
auto getQecWithoutPatterns = []() {
  TestIndexConfig config{"<x> <p> <s1>, <s2>. <x> <p2> <s1>."};
  config.usePatterns = false;
  return getQec(std::move(config));
};
}  // namespace
// _____________________________________________________________________________
TEST(IndexScan, computeResultCanBeConsumedLazily) {
  using V = Variable;
  auto qec = getQecWithoutPatterns();
  auto getId = makeGetId(qec->getIndex());
  auto x = getId("<x>");
  auto p = getId("<p>");
  auto s1 = getId("<s1>");
  auto s2 = getId("<s2>");
  auto p2 = getId("<p2>");
  SparqlTripleSimple scanTriple{V{"?x"}, V{"?y"}, V{"?z"}};
  IndexScan scan{qec, Permutation::Enum::POS, scanTriple};

  Result result = scan.computeResultOnlyForTesting(true);

  ASSERT_FALSE(result.isFullyMaterialized());

  IdTable resultTable{3, ad_utility::makeUnlimitedAllocator<Id>()};

  for (Result::IdTableVocabPair& pair : result.idTables()) {
    resultTable.insertAtEnd(pair.idTable_);
  }

  EXPECT_EQ(resultTable,
            makeIdTableFromVector({{p, s1, x}, {p, s2, x}, {p2, s1, x}}));
}

// _____________________________________________________________________________
TEST(IndexScan, computeResultReturnsEmptyGeneratorIfScanIsEmpty) {
  using V = Variable;
  using I = TripleComponent::Iri;
  auto qec = getQecWithoutPatterns();
  SparqlTripleSimple scanTriple{V{"?x"}, I::fromIriref("<abcdef>"), V{"?z"}};
  IndexScan scan{qec, Permutation::Enum::POS, scanTriple};

  Result result = scan.computeResultOnlyForTesting(true);

  ASSERT_FALSE(result.isFullyMaterialized());

  for ([[maybe_unused]] Result::IdTableVocabPair& pair : result.idTables()) {
    ADD_FAILURE() << "Generator should be empty" << std::endl;
  }
}

// _____________________________________________________________________________
TEST(IndexScan, unlikelyToFitInCacheCalculatesSizeCorrectly) {
  using ad_utility::MemorySize;
  using V = Variable;
  using I = TripleComponent::Iri;
  using enum Permutation::Enum;
  auto qec = getQecWithoutPatterns();
  auto x = I::fromIriref("<x>");
  auto p = I::fromIriref("<p>");
  auto p2 = I::fromIriref("<p2>");

  auto expectMaximumCacheableSize = [&](const IndexScan& scan, size_t numRows,
                                        size_t numCols,
                                        source_location l =
                                            AD_CURRENT_SOURCE_LOC()) {
    auto locationTrace = generateLocationTrace(l);

    EXPECT_TRUE(scan.unlikelyToFitInCache(MemorySize::bytes(0)));
    size_t byteCount = numRows * numCols * BYTES_PER_ID_COLUMN_ENTRY;
    EXPECT_TRUE(scan.unlikelyToFitInCache(MemorySize::bytes(byteCount - 1)));
    EXPECT_FALSE(scan.unlikelyToFitInCache(MemorySize::bytes(byteCount)));
  };

  {
    IndexScan scan{qec, POS, {V{"?x"}, V{"?y"}, V{"?z"}}};
    expectMaximumCacheableSize(scan, 3, 3);
  }

  {
    IndexScan scan{qec, SPO, {x, V{"?y"}, V{"?z"}}};
    expectMaximumCacheableSize(scan, 3, 2);
  }

  {
    IndexScan scan{qec, POS, {V{"?x"}, p, V{"?z"}}};
    expectMaximumCacheableSize(scan, 2, 2);
  }

  {
    IndexScan scan{qec, SPO, {x, p2, V{"?z"}}};
    expectMaximumCacheableSize(scan, 1, 1);
  }
}

// _____________________________________________________________________________
TEST(IndexScan, getSizeEstimateAndExactSizeWithAppliedPrefilter) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  using I = TripleComponent::Iri;

  std::string kg =
      "<a> <price_tag> 10.00 . <b> <price_tag> 12.00 . <b> <price_tag> "
      "12.001 . <b> <price_tag> 21.99 . <b> <price_tag> 24.33 . <b> "
      "<price_tag> 147.32 . <b> <price_tag> 189.99 . <b> <price_tag> 194.67 "
      ".";
  auto qec = getQec(kg);

  auto assertEstimatedAndExactSize = [](IndexScan& indexScan,
                                        IndexScan::PrefilterVariablePair pair,
                                        const size_t estimateSize,
                                        const size_t exactSize) {
    auto optUpdatedQet =
        indexScan.getUpdatedQueryExecutionTreeWithPrefilterApplied(
            makePrefilterVec(std::move(pair)));
    ASSERT_TRUE(optUpdatedQet.has_value());
    auto updatedQet = optUpdatedQet.value();
    ASSERT_EQ(updatedQet->getSizeEstimate(), estimateSize);
    std::shared_ptr<IndexScan> scanPtr =
        std::dynamic_pointer_cast<IndexScan>(updatedQet->getRootOperation());
    ASSERT_EQ(scanPtr->getExactSize(), exactSize);
  };

  {
    SparqlTripleSimple triple{Tc{Variable{"?b"}}, iri("<price_tag>"),
                              Tc{Variable{"?price"}}};
    IndexScan scan{qec, Permutation::POS, triple};
    assertEstimatedAndExactSize(
        scan,
        pr(andExpr(gt(IntId(0)), lt(DoubleId(234.35))), Variable{"?price"}), 8,
        8);
    assertEstimatedAndExactSize(
        scan,
        pr(andExpr(gt(DoubleId(12.00)), lt(IntId(190))), Variable{"?price"}), 6,
        6);
    assertEstimatedAndExactSize(
        scan, pr(le(DoubleId(21.99)), Variable{"?price"}), 4, 4);
  }

  {
    SparqlTripleSimple triple{I::fromIriref("<b>"), iri("<price_tag>"),
                              Variable{"?price"}};
    IndexScan scan{qec, Permutation::PSO, triple};
    assertEstimatedAndExactSize(
        scan, pr(le(DoubleId(21.99)), Variable{"?price"}), 3, 3);
    assertEstimatedAndExactSize(
        scan, pr(eq(DoubleId(24.33)), Variable{"?price"}), 3, 3);
    assertEstimatedAndExactSize(
        scan, pr(orExpr(le(IntId(12)), gt(IntId(22))), Variable{"?price"}), 5,
        5);
  }
}

// _____________________________________________________________________________
TEST(IndexScan, prefilteredIndexScanIsCacheable) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  using V = Variable;
  auto qec = getQec("<x> <y> <z>.");
  SparqlTripleSimple triple{V{"?x"}, iri("<y>"), V{"?z"}};
  auto prefilterPairs =
      makePrefilterVec(pr(lt(IntId(10)), V{"?a"}), pr(gt(IntId(5)), V{"?b"}),
                       pr(lt(IntId(5)), V{"?x"}));
  auto qet =
      ad_utility::makeExecutionTree<IndexScan>(qec, Permutation::PSO, triple);
  EXPECT_TRUE(qet->getRootOperation()->canResultBeCached());
  auto updatedQet = qet->getUpdatedQueryExecutionTreeWithPrefilterApplied(
      std::move(prefilterPairs));
  // We have a corresponding column for ?x (at ColumnIndex 1), which is also the
  // first sorted variable column. Thus, we expect that the PrefilterExpression
  // (< 5, ?x) is applied for this `IndexScan`. It keeps the only block, so the
  // result is that of the unfiltered scan, and so is the cache key.
  ASSERT_TRUE(updatedQet.has_value());
  EXPECT_TRUE(updatedQet.value()->getRootOperation()->canResultBeCached());
  EXPECT_EQ(updatedQet.value()->getCacheKey(), qet->getCacheKey());

  // Assert that we don't set a <PrefilterExpression, ColumnIndex> pair for the
  // second Variable.
  prefilterPairs = makePrefilterVec(pr(lt(IntId(10)), V{"?a"}),
                                    pr(gt(DoubleId(22)), V{"?z"}),
                                    pr(gt(IntId(10)), V{"?b"}));
  EXPECT_TRUE(qet->getRootOperation()->canResultBeCached());
  updatedQet = qet->getUpdatedQueryExecutionTreeWithPrefilterApplied(
      std::move(prefilterPairs));
  // No `PrefilterExpression` should be applied for this `IndexScan`, we don't
  // expect an updated QueryExecutionTree. The `IndexScan` should remain
  // unchanged, containing no prefiltered `BlockMetadataRanges`.
  EXPECT_TRUE(!updatedQet.has_value());
  EXPECT_TRUE(qet->getRootOperation()->canResultBeCached());
}

// Test the kept blocks in the cache key of a prefiltered `IndexScan`: written
// as ranges of block indices, adjacent ranges merged, as a SHA-256 beyond
// `maxVerbatimRangesInCacheKey` ranges, and nothing if all blocks are kept.
TEST(IndexScan, cacheKeyOfPrefilteredScanNamesKeptBlocks) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  using V = Variable;
  using ::testing::HasSubstr;
  using ::testing::Not;
  // With two rows per block, the values `2k` and `2k + 1` share a block.
  std::string kg;
  for (size_t i = 0; i < 300; ++i) {
    absl::StrAppend(&kg, "<s> <p> ", i, " .\n");
  }
  auto qec = getQec(kg);
  auto qet = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::POS, SparqlTripleSimple{V{"?s"}, iri("<p>"), V{"?o"}});
  std::string unfilteredKey{qet->getCacheKey()};
  auto keyFor = [&qet](
                    std::unique_ptr<prefilterExpressions::PrefilterExpression>
                        prefilter) {
    auto prefiltered = qet->getUpdatedQueryExecutionTreeWithPrefilterApplied(
        makePrefilterVec(pr(std::move(prefilter), V{"?o"})));
    AD_CORRECTNESS_CHECK(prefiltered.has_value());
    return std::string{prefiltered.value()->getCacheKey()};
  };
  // `IN` of every `step`-th value starting at `first`, `count` values.
  auto in = [](size_t first, size_t step, size_t count) {
    std::vector<IdOrLocalVocabEntry> values;
    for (size_t i = 0; i < count; ++i) {
      values.emplace_back(IntId(static_cast<int64_t>(first + i * step)));
    }
    return inExpr(std::move(values));
  };
  auto suffix = [&unfilteredKey](const std::string& key) {
    EXPECT_TRUE(key.starts_with(unfilteredKey));
    return key.substr(unfilteredKey.size());
  };

  // Keeping all blocks gives the key of the unfiltered scan.
  EXPECT_EQ(keyFor(gt(IntId(-1))), unfilteredKey);

  // The blocks of 5 and 6 are adjacent, so they form a single range. Other
  // expressions that keep the same blocks share the key.
  auto adjacent = keyFor(in(5, 1, 2));
  EXPECT_THAT(suffix(adjacent),
              ::testing::MatchesRegex(" kept blocks \\[[0-9]+,[0-9]+\\)"));
  EXPECT_EQ(keyFor(in(4, 3, 2)), adjacent);
  EXPECT_NE(keyFor(in(5, 4, 2)), adjacent);

  // Every fourth value lies in every other block, so no two kept blocks are
  // adjacent: 16 ranges are written as they are, 17 are hashed.
  auto maxVerbatim = IndexScan::maxVerbatimRangesInCacheKey;
  auto verbatim = suffix(keyFor(in(0, 4, maxVerbatim)));
  EXPECT_EQ(ql::ranges::count(verbatim, '['), maxVerbatim);
  EXPECT_THAT(verbatim, Not(HasSubstr("SHA-256")));
  auto hashed = suffix(keyFor(in(0, 4, maxVerbatim + 1)));
  EXPECT_THAT(hashed, ::testing::MatchesRegex(
                          absl::StrCat(" kept blocks ", maxVerbatim + 1,
                                       " ranges with SHA-256 [0-9a-f]{64}")));
  // A different set of the same number of ranges has a different hash.
  auto shifted = suffix(keyFor(in(2, 4, maxVerbatim + 1)));
  EXPECT_THAT(shifted, HasSubstr("SHA-256"));
  EXPECT_NE(shifted, hashed);
}

// Test that the prefiltered `IndexScan` keeps the variables hidden by a
// subquery hidden.
TEST(IndexScan, prefilteringKeepsHiddenVariablesHidden) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  using V = Variable;
  auto qec = getQec("<x> <y> <z>.");
  SparqlTripleSimple triple{V{"?x"}, iri("<y>"), V{"?z"}};
  auto qet =
      ad_utility::makeExecutionTree<IndexScan>(qec, Permutation::PSO, triple);
  // `?z` is hidden by a subquery (with `strip-columns` disabled).
  qet->getRootOperation()->setSelectedVariablesForSubquery({V{"?x"}});

  // The prefiltered `IndexScan` is a new operation, but `?z` must still be
  // hidden.
  auto updatedQet = qet->getUpdatedQueryExecutionTreeWithPrefilterApplied(
      makePrefilterVec(pr(lt(IntId(5)), V{"?x"})));
  ASSERT_TRUE(updatedQet.has_value());
  EXPECT_TRUE(updatedQet.value()->getRootOperation()->canResultBeCached());
  EXPECT_THAT(updatedQet.value()->getVariableColumns(),
              ::testing::UnorderedElementsAre(::testing::Key(V{"?x"})));
}

// _____________________________________________________________________________
TEST(IndexScan, checkEvaluationWithPrefiltering) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  auto I = ad_utility::testing::IntId;
  std::string kg =
      "<P1> <price_tag> 10 . <P2> <price_tag> 12 . <P3> <price_tag> "
      "18 . <P4> <price_tag> 22 . <P5> <price_tag> 25 . <P6> "
      "<price_tag> 147 . <P7> <price_tag> 174 . <P8> <price_tag> 174 "
      ". <P9> <price_tag> 189 . <P10> <price_tag> 194 .";
  SparqlTripleSimple triple{Tc{Variable{"?x"}}, iri("<price_tag>"),
                            Tc{Variable{"?price"}}};

  // For the following tests, the <PrefilterExpression, Variable> pair is set
  // and applied for the respective IndexScan.
  testSetAndMakeScanWithPrefilterExpr(kg, triple, Permutation::POS,
                                      pr(ge(IntId(10)), Variable{"?price"}),
                                      {I(10), I(12), I(18), I(22), I(25),
                                       I(147), I(174), I(174), I(189), I(194)},
                                      true);
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(lt(DoubleId(147.32)), Variable{"?price"}),
      {I(10), I(12), I(18), I(22), I(25), I(147)}, true);
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?price"}),
      {I(18), I(22), I(25), I(147), I(174), I(174)}, true);
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?price"}),
      {I(18), I(22), I(25), I(147)}, true,
      pr(lt(IntId(174)), Variable{"?price"}));
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), lt(IntId(174))), Variable{"?price"}), {},
      true, pr(eq(IntId(174)), Variable{"?price"}));
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?price"}),
      {I(174), I(174)}, true, pr(eq(IntId(174)), Variable{"?price"}));
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?price"}),
      {I(25), I(147)}, true,
      pr(andExpr(gt(IntId(22)), lt(IntId(174))), Variable{"?price"}));
  // The second `PrefilterExpression` is not applicable, since its variable
  // `?some_var` doesn't match the sorted `IndexScan` columns.
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?price"}),
      {I(18), I(22), I(25), I(147), I(174), I(174)}, true,
      pr(andExpr(gt(IntId(22)), lt(IntId(174))), Variable{"?some_var"}));

  // For the following test, the Variable value doesn't match any of the scan
  // triple Variable values. We expect that the prefilter is not applicable (=>
  // set bool flag to false).
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?y"}), {},
      false);

  // For the following tests, the first sorted column given the permutation
  // doesn't match with the corresponding column for the Variable of the
  // <PrefilterExpression, Variable> pair. We expect that the provided prefilter
  // is not applicable (and can't be set).
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::PSO,
      pr(andExpr(gt(DoubleId(12.00)), le(IntId(174))), Variable{"?price"}), {},
      false);
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(VocabId(0)), lt(VocabId(100))), Variable{"?x"}), {}, false);

  // This knowledge graph yields an incomplete first and last block.
  std::string kgFirstAndLastIncomplete =
      "<a> <price_tag> 10 . <b> <price_tag> 12 . <b> <price_tag> "
      "18 . <b> <price_tag> 22 . <b> <price_tag> 25 . <b> "
      "<price_tag> 147 . <b> <price_tag> 189 . <c> <price_tag> 194 "
      ".";
  // The following test verifies that the prefilter procedure is successfully
  // applicable under the condition that the first and last block are
  // potentially incomplete.
  testSetAndMakeScanWithPrefilterExpr(
      kgFirstAndLastIncomplete, triple, Permutation::POS,
      pr(orExpr(gt(IntId(100)), le(IntId(10))), Variable{"?price"}),
      {I(10), I(12), I(25), I(147), I(189), I(194)}, true);
  testSetAndMakeScanWithPrefilterExpr(
      kgFirstAndLastIncomplete, triple, Permutation::POS,
      pr(andExpr(gt(IntId(10)), lt(IntId(194))), Variable{"?price"}),
      {I(10), I(12), I(18), I(22), I(25), I(147), I(189), I(194)}, true);
}

// Test the prefiltering of an `IndexScan` whose block metadata comes in
// several chunks (see `LocatedTriplesPerBlock::getAugmentedMetadata`), where
// the chunks have 512 blocks and the test index has two triples per block.
TEST(IndexScan, checkEvaluationWithPrefilteringOnSeveralChunks) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  auto I = ad_utility::testing::IntId;

  // 1200 triples `<P1> <price_tag> 1`, ..., `<P1200> <price_tag> 1200`, that
  // is, 600 blocks of the `POS` permutation and hence two chunks.
  std::string kg;
  for (int i = 1; i <= 1200; ++i) {
    absl::StrAppend(&kg, "<P", i, "> <price_tag> ", i, " .\n");
  }
  SparqlTripleSimple triple{Tc{Variable{"?x"}}, iri("<price_tag>"),
                            Tc{Variable{"?price"}}};

  // Insert the triple `<P0> <price_tag> 0` as an update and let the scans see
  // it. The augmented metadata is only chunked once there is an update. The
  // index of the cached test `QueryExecutionContext` is const, and this update
  // is the only mutation.
  auto* qec = getQec(kg);
  auto& index = const_cast<Index&>(qec->getIndex());
  auto getId = ad_utility::testing::makeGetId(index);
  index.deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    LocalVocab localVocab = makeLocalVocab();
    Id p0 = Id::makeFromLocalVocabIndex(localVocab.getIndexAndAddIfNotContained(
        iriLocalVocabEntry("<P0>", index.getLocalVocabContext())));
    deltaTriples.insertTriples(
        std::make_shared<ad_utility::CancellationHandle<>>(),
        {IdTriple<>{{p0, getId("<price_tag>"), I(0),
                     qlever::specialIds().at(DEFAULT_GRAPH_IRI)}}});
  });
  qec->setLocatedTriplesForEvaluation(
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState());
  auto prices = [&I](int from, int to) {
    std::vector<Id> result;
    for (int i = from; i <= to; ++i) {
      result.push_back(I(i));
    }
    return result;
  };

  // A prefilter that selects blocks in the second chunk only. The result
  // contains the complete blocks (two prices each) that the prefilter cannot
  // exclude, here and in the following cases.
  testSetAndMakeScanWithPrefilterExpr(kg, triple, Permutation::POS,
                                      pr(ge(IntId(1100)), Variable{"?price"}),
                                      prices(1099, 1200), true);

  // A prefilter that selects blocks across the chunk boundary (between the
  // prices 1024 and 1025).
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(IntId(1020)), lt(IntId(1030))), Variable{"?price"}),
      prices(1021, 1030), true);

  // A second prefilter on the already prefiltered blocks across the boundary.
  testSetAndMakeScanWithPrefilterExpr(
      kg, triple, Permutation::POS,
      pr(andExpr(gt(IntId(1020)), lt(IntId(1030))), Variable{"?price"}),
      prices(1023, 1026), true,
      pr(andExpr(gt(IntId(1022)), lt(IntId(1027))), Variable{"?price"}));

  // A prefilter that selects the inserted triple (in the first chunk).
  testSetAndMakeScanWithPrefilterExpr(kg, triple, Permutation::POS,
                                      pr(lt(IntId(5)), Variable{"?price"}),
                                      prices(0, 4), true);
}

// _____________________________________________________________________________
// Regression test for the bug reported by @hannahbast in the review of PR #3069
// (https://github.com/ad-freiburg/qlever/pull/3069): When a
// `FILTER(ql:isIRI(?o))` or `FILTER(ql:isEncodedIri(?o))` is applied to an
// index scan sorted by `?o`, blocks that consist entirely of encoded IRIs
// (datatype `EncodedVal`) must not be pruned. This is an end-to-end check on a
// real index scan (as opposed to the block-metadata level test in
// `PrefilterExpressionIndexTest.cpp`).
TEST(IndexScan, prefilterIsIriAndIsEncodedIriKeepEncodedIriBlocks) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  auto I = ad_utility::testing::IntId;
  // The predicate `<p>` is a regular IRI. In the `POS` permutation (sorted by
  // the object `?o`), the objects appear in ascending `ValueId` order: numeric
  // literals, then regular vocabulary IRIs, then encoded IRIs (prefix
  // `http://example.org/`, which sort after all vocabulary IRIs). With the
  // small default test block size, the encoded IRIs form blocks that contain
  // only `EncodedVal` ids.
  std::string kg =
      "<s1> <p> 10 . <s2> <p> 20 . "
      "<s3> <p> <a> . <s4> <p> <b> . "
      "<s5> <p> <http://example.org/1> . "
      "<s6> <p> <http://example.org/2> . "
      "<s7> <p> <http://example.org/3> . "
      "<s8> <p> <http://example.org/4> .";
  ad_utility::testing::TestIndexConfig config{kg};
  config.encodedPrefixesWithoutAngleBrackets =
      std::vector<std::string>{"http://example.org/"};
  auto* qec = ad_utility::testing::getQec(std::move(config));
  auto getId = ad_utility::testing::makeGetId(qec->getIndex());

  const Id iriA = getId("<a>");
  const Id iriB = getId("<b>");
  const Id enc1 = getId("<http://example.org/1>");
  const Id enc2 = getId("<http://example.org/2>");
  const Id enc3 = getId("<http://example.org/3>");
  const Id enc4 = getId("<http://example.org/4>");
  // Sanity check that the setup is as intended: the encoded IRIs really are of
  // datatype `EncodedVal` and sort after the regular vocabulary IRIs.
  ASSERT_EQ(enc1.getDatatype(), Datatype::EncodedVal);
  ASSERT_EQ(iriA.getDatatype(), Datatype::VocabIndex);
  ASSERT_LT(iriB, enc1);

  SparqlTripleSimple triple{Tc{Variable{"?s"}}, iri("<p>"), Tc{Variable{"?o"}}};
  const Variable varO{"?o"};

  // Apply the given prefilter to a `POS` scan (sorted by `?o`) and return the
  // ids of the object column. Note: prefiltering works at block granularity, so
  // the result contains all rows of the *kept* blocks (not just the matching
  // rows); we therefore assert on containment rather than exact equality, which
  // keeps the test robust against the concrete block boundaries.
  auto scanWithPrefilter =
      [&](std::unique_ptr<prefilterExpressions::PrefilterExpression>
              prefilter) {
        IndexScan scan{qec, Permutation::POS, triple};
        auto optUpdatedQet =
            scan.getUpdatedQueryExecutionTreeWithPrefilterApplied(
                makePrefilterVec(pr(std::move(prefilter), varO)));
        // The prefilter has to be applicable for a `POS` scan sorted by `?o`.
        EXPECT_TRUE(optUpdatedQet.has_value());
        auto updatedQet = optUpdatedQet.value();
        IdTable table = updatedQet->getRootOperation()
                            ->computeResultOnlyForTesting()
                            .cloneIdTable();
        auto col = table.getColumn(updatedQet->getVariableColumn(varO));
        return std::vector<Id>(col.begin(), col.end());
      };

  // `isIri` must keep the regular *and* the encoded IRIs. Before the fix, the
  // blocks containing only encoded IRIs were pruned, so the encoded IRIs were
  // missing from the result.
  EXPECT_THAT(scanWithPrefilter(isIri()),
              ::testing::IsSupersetOf({iriA, iriB, enc1, enc2, enc3, enc4}));

  // `isEncodedIri` must keep exactly the blocks with encoded IRIs. Before the
  // fix, it used the same `> <>` prefilter as `isIri`, which kept the regular
  // vocabulary IRI block and pruned the encoded IRI blocks.
  auto encodedIriResult = scanWithPrefilter(isEncodedIri());
  EXPECT_THAT(encodedIriResult,
              ::testing::IsSupersetOf({enc1, enc2, enc3, enc4}));
  // The purely-numeric blocks are pruned, so the numeric literals never appear.
  EXPECT_THAT(encodedIriResult,
              ::testing::AllOf(::testing::Not(::testing::Contains(I(10))),
                               ::testing::Not(::testing::Contains(I(20)))));
}

class IndexScanWithLazyJoin : public ::testing::TestWithParam<bool>,
                              public ad_utility::testing::LazyJoinTestHelper {
 protected:
  void SetUp() override {
    std::string kg =
        "<a> <p> <A> . <a> <p> <A2> . "
        "<b> <p> <B> . <b> <p> <B2> . "
        "<c> <p> <C> . <c> <p> <C2> . "
        "<b> <q> <xb> . <b> <q> <xb2> .";
    setupQecWithKnowledgeGraph(kg);
  }

  // Create a common `IndexScan` instance.
  IndexScan makeScan() const {
    SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<p>"), Tc{Var{"?y"}}};
    // We need to scan all the blocks that contain the `<p>` predicate.
    return IndexScan{qec_, Permutation::PSO, xpy};
  }

  // Consume range `first` first and store it in a vector, then do the same
  // with `second`.
  template <typename PostCondition>
  static std::pair<std::vector<Result::IdTableVocabPair>,
                   std::vector<Result::IdTableVocabPair>>
  consumeSequentially(Result::LazyResult first, Result::LazyResult second,
                      PostCondition postCondition) {
    std::vector<Result::IdTableVocabPair> firstResult;
    std::vector<Result::IdTableVocabPair> secondResult;

    for (Result::IdTableVocabPair& element : first) {
      firstResult.push_back(std::move(element));
      std::invoke(postCondition);
    }
    for (Result::IdTableVocabPair& element : second) {
      secondResult.push_back(std::move(element));
      std::invoke(postCondition);
    }
    return {std::move(firstResult), std::move(secondResult)};
  }

  // Consume the ranges and store the results in vectors using the
  // parameterized strategy.
  template <typename T = ad_utility::Noop>
  static std::pair<std::vector<Result::IdTableVocabPair>,
                   std::vector<Result::IdTableVocabPair>>
  consumeRanges(std::pair<Result::LazyResult, Result::LazyResult> rangePair,
                T postCondition = ad_utility::noop) {
    std::vector<Result::IdTableVocabPair> joinSideResults;
    std::vector<Result::IdTableVocabPair> scanResults;

    bool rightFirst = GetParam();
    if (rightFirst) {
      std::tie(scanResults, joinSideResults) = consumeSequentially(
          std::move(rangePair.second), std::move(rangePair.first),
          std::move(postCondition));
    } else {
      std::tie(joinSideResults, scanResults) = consumeSequentially(
          std::move(rangePair.first), std::move(rangePair.second),
          std::move(postCondition));
    }
    return {std::move(joinSideResults), std::move(scanResults)};
  }
};

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesFilterCorrectly) {
  IndexScan scan = makeScan();

  auto makeJoinSide = [this]() {
    using P = Result::IdTableVocabPair;
    LocalVocab vocab = makeLocalVocab();
    vocab.getIndexAndAddIfNotContained(LocalVocabEntry{
        ad_utility::triple_component::Literal::literalWithoutQuotes("Test"),
        qec_->getLocalVocabContext()});
    return std::array{
        P{makeIdTable({iri("<a>"), iri("<c>")}), makeLocalVocab()},
        P{makeIdTable({iri("<c>")}), makeLocalVocab()},
        P{makeIdTable({iri("<c>"), iri("<q>"), iri("<xb>")}),
          std::move(vocab)}};
  };

  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{makeJoinSide()}, 0),
      [&scan, counter = 0]() mutable {
        bool rightFirst = GetParam();
        // If the left side is being consumed first, then we observe the effects
        // 3 calls later. This is an implementation detail and might change in
        // the future.
        int sideOffset = rightFirst ? 0 : 3;
        const auto& rti = scan.runtimeInfo();
        if (counter >= sideOffset) {
          EXPECT_EQ(rti.status_,
                    RuntimeInformation::Status::lazilyMaterializedInProgress);
        }
        if (counter >= 2 + sideOffset) {
          EXPECT_GT(rti.numRows_, 0);
        }
        counter++;
      });

  ASSERT_EQ(scanResults.size(), 2);
  ASSERT_EQ(joinSideResults.size(), 3);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(0).localVocab_.empty());

  EXPECT_TRUE(scanResults.at(1).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(1).localVocab_.empty());

  EXPECT_FALSE(joinSideResults.at(2).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<a>"), iri("<A2>")}}));
  EXPECT_EQ(joinSideResults.at(0).idTable_,
            makeIdTable({iri("<a>"), iri("<c>")}));

  EXPECT_EQ(
      scanResults.at(1).idTable_,
      tableFromTriples({{iri("<c>"), iri("<C>")}, {iri("<c>"), iri("<C2>")}}));
  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<c>")}));

  EXPECT_EQ(joinSideResults.at(2).idTable_,
            makeIdTable({iri("<c>"), iri("<q>"), iri("<xb>")}));

  const auto& rti = scan.runtimeInfo();
  EXPECT_EQ(rti.status_,
            RuntimeInformation::Status::lazilyMaterializedInProgress);
  EXPECT_EQ(rti.numRows_, 4);
  // Note: In the code the `totalTime_` is also set, but the actual code runs
  // faster than a single millisecond, so it won't show up in the data.
  EXPECT_EQ(rti.details_["num-blocks-read"], 2);
  EXPECT_EQ(rti.details_["num-blocks-all"], 3);
  EXPECT_EQ(rti.details_["num-elements-read"], 4);
}

// Test that the runtime info of the scan side is up to date even if the
// consumer stops right after the last row, without requesting the end.
TEST_P(IndexScanWithLazyJoin, prefilterTablesUpdatesRuntimeInfoWithoutEnd) {
  // A join side with one table, which matches two of the three blocks of the
  // scan, with two rows each.
  IndexScan scan = makeScan();
  std::array joinSide{Result::IdTableVocabPair{
      makeIdTable({iri("<a>"), iri("<c>")}), makeLocalVocab()}};
  auto [joinSideRange, scanRange] =
      scan.prefilterTables(LazyResult{std::move(joinSide)}, 0);

  // Read the scan side up to and including its last table, but do not advance
  // the iterator to the end.
  size_t numRows = 0;
  auto it = scanRange.begin();
  while (true) {
    ASSERT_NE(it, scanRange.end());
    numRows += it->idTable_.numRows();
    if (numRows >= 4) {
      break;
    }
    ++it;
  }
  EXPECT_EQ(numRows, 4);

  // The runtime info already contains all the rows and blocks that were read.
  const auto& rti = scan.runtimeInfo();
  EXPECT_EQ(rti.numRows_, 4);
  EXPECT_EQ(rti.details_["num-blocks-read"], 2);
  EXPECT_EQ(rti.details_["num-blocks-all"], 3);
  EXPECT_EQ(rti.details_["num-elements-read"], 4);
}

// Test that for a scan with a LIMIT or OFFSET, the scan side of
// `prefilterTables` is the complete limited scan, read once, and the join side
// is passed through unfiltered (`getLazyScan` ignores the prefiltered blocks
// for such a scan, so reading it per batch would repeat it).
TEST_P(IndexScanWithLazyJoin, prefilterTablesWithLimitYieldsEachRowOnce) {
  // Rows 3-5 of the six `<p>` rows, join side with two matching values from
  // different blocks and a value (`<xb>`) that matches no block.
  IndexScan scan = makeScan();
  scan.applyLimitOffset(LimitOffsetClause{._limit = 3, ._offset = 2}, false);

  auto makeJoinSide = [this]() {
    using P = Result::IdTableVocabPair;
    return std::array{P{makeIdTable({iri("<a>")}), makeLocalVocab()},
                      P{makeIdTable({iri("<c>")}), makeLocalVocab()},
                      P{makeIdTable({iri("<xb>")}), makeLocalVocab()}};
  };

  auto [joinSideResults, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide()}, 0));

  // The join side is passed through unchanged, including the non-matching
  // table.
  ASSERT_EQ(joinSideResults.size(), 3);
  EXPECT_EQ(joinSideResults.at(0).idTable_, makeIdTable({iri("<a>")}));
  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<c>")}));
  EXPECT_EQ(joinSideResults.at(2).idTable_, makeIdTable({iri("<xb>")}));

  // The scan side is exactly the limited scan, each row once.
  IdTable scanTable{2, qec_->getAllocator()};
  for (const auto& [table, vocab] : scanResults) {
    scanTable.insertAtEnd(table);
  }
  EXPECT_EQ(scanTable, tableFromTriples({{iri("<b>"), iri("<B>")},
                                         {iri("<b>"), iri("<B2>")},
                                         {iri("<c>"), iri("<C>")}}));
  EXPECT_EQ(scan.runtimeInfo().details_["num-blocks-all"], 3);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin,
       prefilterTablesDoesFilterCorrectlyWithOverlappingValues) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  auto makeJoinSide = [this]() {
    using P = Result::IdTableVocabPair;
    return std::array{P{makeIdTable({iri("<a>")}), makeLocalVocab()},
                      P{makeIdTable({iri("<b>")}), makeLocalVocab()}};
  };

  auto [joinSideResults, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide()}, 0));

  ASSERT_EQ(scanResults.size(), 1);
  ASSERT_EQ(joinSideResults.size(), 2);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(1).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<b>"), iri("<B>")}}));
  EXPECT_EQ(joinSideResults.at(0).idTable_, makeIdTable({iri("<a>")}));

  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<b>")}));
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesSkipNonMatchingTables) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  using P = Result::IdTableVocabPair;
  std::array joinSide{
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTable({iri("<a>")}), makeLocalVocab()},
      P{makeIdTable({iri("<b>")}), makeLocalVocab()}};

  auto [joinSideResults, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{std::move(joinSide)}, 0));

  ASSERT_EQ(scanResults.size(), 1);
  ASSERT_EQ(joinSideResults.size(), 2);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(1).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<b>"), iri("<B>")}}));
  EXPECT_EQ(joinSideResults.at(0).idTable_, makeIdTable({iri("<a>")}));

  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<b>")}));
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin,
       prefilterTablesDoesFilterCorrectlyWithSkipTablesWithoutMatchingBlock) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  auto makeJoinSide = []() {
    using P = Result::IdTableVocabPair;
    return std::array{
        P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
        P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()}};
  };

  auto [joinSideResults, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide()}, 0));

  ASSERT_EQ(scanResults.size(), 0);
  ASSERT_EQ(joinSideResults.size(), 0);

  const auto& rti = scan.runtimeInfo();
  EXPECT_EQ(rti.status_,
            RuntimeInformation::Status::lazilyMaterializedInProgress);
  EXPECT_EQ(rti.numRows_, 0);
  EXPECT_EQ(rti.details_["num-blocks-read"], 0);
  EXPECT_EQ(rti.details_["num-blocks-all"], 1);
  EXPECT_EQ(rti.details_["num-elements-read"], 0);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesNotSkipOnRepeatingBlock) {
  TestIndexConfig config;
  // a and b are supposed to share one block and c and d.
  config.turtleInput =
      "<a> <p> <A> . <b> <p> <B> . <c> <p> <C> . <d> <p> <D> . ";
  config.rowsPerBlock = 2;
  qec_ = getQec(std::move(config));
  IndexScan scan = makeScan();

  // This is a regression test for an issue introduced in
  // https://github.com/ad-freiburg/qlever/pull/2252
  using P = Result::IdTableVocabPair;
  std::array pairs{P{makeIdTable({iri("<a>")}), makeLocalVocab()},
                   P{makeIdTable({iri("<b>")}), makeLocalVocab()},
                   P{makeIdTable({iri("<c>")}), makeLocalVocab()}};

  auto [joinSideResults, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{std::move(pairs)}, 0));

  ASSERT_EQ(scanResults.size(), 2);
  ASSERT_EQ(joinSideResults.size(), 3);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin,
       prefilterTablesSkipsRemainingTablesIfIndexIsExhausted) {
  TestIndexConfig config;
  // a and b are supposed to share one block and c and d.
  config.turtleInput =
      "<a> <p> <A> . <b> <p> <B> . <c> <p> <C> . <d> <p> <D> . ";
  config.rowsPerBlock = 2;
  qec_ = getQec(std::move(config));
  IndexScan scan = makeScan();
  LocalVocab extraVocab = makeLocalVocab();
  const auto& localVocabContext = qec_->getLocalVocabContext();
  auto indexE = extraVocab.getIndexAndAddIfNotContained(
      localVocabEntry(iri("<e>"), localVocabContext));
  auto indexG = extraVocab.getIndexAndAddIfNotContained(
      localVocabEntry(iri("<g>"), localVocabContext));

  using P = Result::IdTableVocabPair;
  std::array pairs{
      P{makeIdTable({iri("<a>")}), makeLocalVocab()},
      P{makeIdTable({iri("<c>")}), makeLocalVocab()},
      P{makeIdTable({Id::makeFromLocalVocabIndex(indexE)}), extraVocab.clone()},
      P{makeIdTable({Id::makeFromLocalVocabIndex(indexG)}),
        extraVocab.clone()}};

  size_t counter = 0;

  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{ad_utility::CachingTransformInputRange{
                               std::move(pairs),
                               [&counter, &indexG](auto& pair) mutable {
                                 counter++;
                                 // No need to consume the last table.
                                 EXPECT_NE(pair.idTable_.at(0, 0),
                                           Id::makeFromLocalVocabIndex(indexG));
                                 return std::move(pair);
                               }}},
                           0));

  EXPECT_EQ(counter, 3) << "Exactly 3 elements should be consumed from the "
                           "range. No need to evaluate the rest when it is "
                           "known that any future elements won't match.";
  ASSERT_EQ(scanResults.size(), 2);
  ASSERT_EQ(joinSideResults.size(), 2);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesNotFilterOnUndefined) {
  IndexScan scan = makeScan();

  auto makeJoinSide = [](auto* self) -> Result::Generator {
    using P = Result::IdTableVocabPair;
    P p1{IdTable{1, makeAllocator()}, makeLocalVocab()};
    co_yield p1;
    P p2{makeIdTableFromVector({{Id::makeUndefined()}}), makeLocalVocab()};
    co_yield p2;
    P p3{makeIdTableFromVector({{Id::makeUndefined()}}), makeLocalVocab()};
    co_yield p3;
    P p4{IdTable{1, makeAllocator()}, makeLocalVocab()};
    co_yield p4;
    P p5{self->makeIdTable({iri("<a>"), iri("<c>")}), makeLocalVocab()};
    co_yield p5;
    P p6{self->makeIdTable({iri("<c>"), iri("<q>"), iri("<xb>")}),
         makeLocalVocab()};
    co_yield p6;
    P p7{IdTable{1, makeAllocator()}, makeLocalVocab()};
    co_yield p7;
  };

  auto [_, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide(this)}, 0));

  ASSERT_EQ(scanResults.size(), 3);
  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(scanResults.at(1).localVocab_.empty());
  EXPECT_TRUE(scanResults.at(2).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<a>"), iri("<A2>")}}));

  EXPECT_EQ(
      scanResults.at(1).idTable_,
      tableFromTriples({{iri("<b>"), iri("<B>")}, {iri("<b>"), iri("<B2>")}}));

  EXPECT_EQ(
      scanResults.at(2).idTable_,
      tableFromTriples({{iri("<c>"), iri("<C>")}, {iri("<c>"), iri("<C2>")}}));

  const auto& rti = scan.runtimeInfo();
  EXPECT_EQ(rti.status_,
            RuntimeInformation::Status::lazilyMaterializedInProgress);
  EXPECT_EQ(rti.numRows_, 6);
  EXPECT_EQ(rti.details_["num-blocks-read"], 3);
  EXPECT_EQ(rti.details_["num-blocks-all"], 3);
  EXPECT_EQ(rti.details_["num-elements-read"], 6);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesNotFilterWithSingleUndefined) {
  IndexScan scan = makeScan();

  auto makeJoinSide = []() -> Result::Generator {
    using P = Result::IdTableVocabPair;
    P p1{makeIdTableFromVector({{Id::makeUndefined()}}), makeLocalVocab()};
    co_yield p1;
  };

  auto [_, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide()}, 0));

  ASSERT_EQ(scanResults.size(), 3);
  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(scanResults.at(1).localVocab_.empty());
  EXPECT_TRUE(scanResults.at(2).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<a>"), iri("<A2>")}}));

  EXPECT_EQ(
      scanResults.at(1).idTable_,
      tableFromTriples({{iri("<b>"), iri("<B>")}, {iri("<b>"), iri("<B2>")}}));

  EXPECT_EQ(
      scanResults.at(2).idTable_,
      tableFromTriples({{iri("<c>"), iri("<C>")}, {iri("<c>"), iri("<C2>")}}));
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesWorksWithSingleEmptyTable) {
  IndexScan scan = makeScan();

  auto makeJoinSide = []() -> Result::Generator {
    using P = Result::IdTableVocabPair;
    P p{IdTable{1, makeAllocator()}, makeLocalVocab()};
    co_yield p;
  };

  auto [_, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide()}, 0));

  ASSERT_EQ(scanResults.size(), 0);

  const auto& rti = scan.runtimeInfo();
  EXPECT_EQ(rti.status_,
            RuntimeInformation::Status::lazilyMaterializedInProgress);
  EXPECT_EQ(rti.numRows_, 0);
  EXPECT_EQ(rti.details_["num-blocks-read"], 0);
  EXPECT_EQ(rti.details_["num-blocks-all"], 3);
  EXPECT_EQ(rti.details_["num-elements-read"], 0);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesWorksWithEmptyGenerator) {
  IndexScan scan = makeScan();

  auto makeJoinSide = []() -> Result::Generator { co_return; };

  auto [_, scanResults] =
      consumeRanges(scan.prefilterTables(LazyResult{makeJoinSide()}, 0));

  ASSERT_EQ(scanResults.size(), 0);
}

INSTANTIATE_TEST_SUITE_P(IndexScanWithLazyJoinSuite, IndexScanWithLazyJoin,
                         ::testing::Bool(),
                         [](const testing::TestParamInfo<bool>& info) {
                           return info.param ? "RightSideFirst"
                                             : "LeftSideFirst";
                         });

// _____________________________________________________________________________
TEST(IndexScan, prefilterTablesWithEmptyIndexScanReturnsEmptyGenerators) {
  auto* qec = getQec("<a> <p> <A>");
  // Match with something that does not match.
  SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<not_p>"), Tc{Var{"?y"}}};
  IndexScan scan{qec, Permutation::PSO, xpy};

  auto makeJoinSide = []() -> Result::Generator {
    ADD_FAILURE()
        << "The generator should not be consumed when the IndexScan is empty."
        << std::endl;
    co_return;
  };

  auto [leftGenerator, rightGenerator] =
      scan.prefilterTables(Result::LazyResult{makeJoinSide()}, 0);

  EXPECT_EQ(leftGenerator.begin(), leftGenerator.end());
  EXPECT_EQ(rightGenerator.begin(), rightGenerator.end());
}
// _____________________________________________________________________________
TEST(IndexScan, clone) {
  // Several blocks, so that a prefilter on `?price` drops some of them.
  std::string kg;
  for (size_t price = 10; price <= 100; price += 10) {
    absl::StrAppend(&kg, "<x> <price_tag> ", price, " .\n");
  }
  auto qec = getQec(kg);
  {
    SparqlTripleSimple xpy{Tc{Var{"?x"}}, iri("<not_p>"), Tc{Var{"?y"}}};
    IndexScan scan{qec, Permutation::PSO, xpy};

    auto clone = scan.clone();
    ASSERT_TRUE(clone);
    const auto& cloneReference = *clone;
    EXPECT_EQ(typeid(scan), typeid(cloneReference));
    EXPECT_EQ(cloneReference.getDescriptor(), scan.getDescriptor());
  }
  {
    using namespace makeFilterExpression;
    using namespace filterHelper;
    SparqlTripleSimple triple{Tc{Variable{"?x"}}, iri("<price_tag>"),
                              Tc{Variable{"?price"}}};
    auto qet =
        ad_utility::makeExecutionTree<IndexScan>(qec, Permutation::POS, triple);
    ASSERT_TRUE(qet->getRootOperation()->canResultBeCached());
    auto clone = qet->clone();
    ASSERT_TRUE(clone);
    const auto& cloneReference = *clone;
    ASSERT_TRUE(cloneReference.getRootOperation()->canResultBeCached());
    auto prefilterPairs =
        makePrefilterVec(pr(eq(IntId(10)), Variable{"?price"}));
    auto optUpdatedQet = qet->getUpdatedQueryExecutionTreeWithPrefilterApplied(
        std::move(prefilterPairs));
    ASSERT_TRUE(optUpdatedQet.has_value());
    const auto& updatedQet = optUpdatedQet.value();
    ASSERT_NE(updatedQet->getCacheKey(), qet->getCacheKey());
    auto clonedQet = updatedQet->clone();
    ASSERT_TRUE(clonedQet);
    const auto& clonedQetReference = *clonedQet;
    ASSERT_EQ(typeid(clonedQetReference), typeid(*updatedQet));
    // If the `ScanSpecAndBlocks` of the prefiltered `IndexScan` operation is
    // not copied properly while cloning, the clone has the key of the
    // unfiltered scan.
    ASSERT_EQ(clonedQetReference.getRootOperation()->getCacheKey(),
              updatedQet->getCacheKey());
  }
}

// _____________________________________________________________________________
TEST(IndexScan, columnContainsOnlyKnowledgeGraphNodes) {
  auto* qec = getQec();
  IndexScan scan1{qec, Permutation::PSO,
                  SparqlTripleSimple{Var{"?x"}, Var{"?y"}, Var{"?z"}}};
  EXPECT_TRUE(scan1.columnContainsOnlyKnowledgeGraphNodes(Var{"?x"}));
  EXPECT_FALSE(scan1.columnContainsOnlyKnowledgeGraphNodes(Var{"?y"}));
  EXPECT_TRUE(scan1.columnContainsOnlyKnowledgeGraphNodes(Var{"?z"}));
  EXPECT_THROW(scan1.columnContainsOnlyKnowledgeGraphNodes(Var{"?notExisting"}),
               ad_utility::Exception);

  IndexScan scan2{
      qec, Permutation::PSO,
      SparqlTripleSimple{
          Var{"?x"}, Var{"?y"}, Var{"?z"}, {std::pair{3, Var{"?g"}}}}};
  EXPECT_TRUE(scan2.columnContainsOnlyKnowledgeGraphNodes(Var{"?x"}));
  EXPECT_FALSE(scan2.columnContainsOnlyKnowledgeGraphNodes(Var{"?y"}));
  EXPECT_TRUE(scan2.columnContainsOnlyKnowledgeGraphNodes(Var{"?z"}));
  EXPECT_FALSE(scan2.columnContainsOnlyKnowledgeGraphNodes(Var{"?g"}));
  EXPECT_THROW(scan2.columnContainsOnlyKnowledgeGraphNodes(Var{"?notExisting"}),
               ad_utility::Exception);

  IndexScan scan3{qec, Permutation::OSP,
                  SparqlTripleSimple{iri("<a>"), Var{"?y"}, iri("<c>")}};
  EXPECT_THROW(scan3.columnContainsOnlyKnowledgeGraphNodes(Var{"?x"}),
               ad_utility::Exception);
  EXPECT_FALSE(scan3.columnContainsOnlyKnowledgeGraphNodes(Var{"?y"}));
  EXPECT_THROW(scan3.columnContainsOnlyKnowledgeGraphNodes(Var{"?z"}),
               ad_utility::Exception);
}

namespace {
// For each of the `varsToKeep` return a pair of `[variable, columnIndex]` where
// the column indices are obtained from the `underlyingScan`. The result is
// sorted by the column indices.
constexpr auto getVarsAndColumnIndices = [](const auto& varsToKeep,
                                            const IndexScan& underlyingScan) {
  std::vector<std::pair<Variable, ColumnIndex>> varColPairs;
  for (const auto& var : varsToKeep) {
    auto colIdxInBaseScan = underlyingScan.getExternallyVisibleVariableColumns()
                                .at(var)
                                .columnIndex_;
    varColPairs.emplace_back(var, colIdxInBaseScan);
  }
  ql::ranges::sort(varColPairs, {}, ad_utility::second);
  return varColPairs;
};
}  // namespace

// Tests for the stripping of columns directly inside the `IndexScan` class.
TEST(IndexScanTest, StripColumns) {
  // Generic setup
  TestIndexConfig config;
  using namespace ad_utility::memory_literals;
  // Each triple will be in a separate block.
  config.rowsPerBlock = 1;
  config.turtleInput = "<s> <p> <o>. <s2> <p> <o>. <s2> <p2> <o2>";
  auto qec = ad_utility::testing::getQec(config);

  auto def = makeAlwaysDefinedColumn;

  // We create various scans that all should have unique cache keys, this hash
  // set helps us test that invariant.
  ad_utility::HashSet<std::string> cacheKeys;

  // Generic lambda to test stripping with any number of columns for any
  // IndexScan. Parameters:
  // `baseScan` : an arbitrary `IndexScan`.
  // `baseScanDifferentVars` : the same index scan, but the first variable must
  // be the same, and all other variables must be different. This tests the
  // block prefiltering for joins, which currently only works on a single
  // variable.
  auto testStrippedColumns = [&](IndexScan& baseScan,
                                 IndexScan& baseScanDifferentVars,
                                 const std::vector<Variable>& varsToKeep,
                                 const std::vector<ColumnIndex>& sortedOn,
                                 ad_utility::source_location l =
                                     AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    IdTable baseResult =
        baseScan.computeResultOnlyForTesting(false).cloneIdTable();
    qec->clearCacheUnpinnedOnly();
    // Create set with variables to keep, plus non-existent variables to test
    // filtering
    std::set<Variable> varsWithNonExistent(varsToKeep.begin(),
                                           varsToKeep.end());
    varsWithNonExistent.insert(Var{"?notFound"});

    auto subsetScan =
        baseScan.makeTreeWithStrippedColumns(varsWithNonExistent).value();
    EXPECT_EQ(subsetScan->getResultWidth(), varsToKeep.size());

    auto [_, wasNew] = cacheKeys.insert(std::string{subsetScan->getCacheKey()});
    EXPECT_TRUE(wasNew);

    using namespace ::testing;

    // Create pairs of (variable, original_column_index) and sort by original
    // index
    std::vector<std::pair<Variable, ColumnIndex>> columnOrigins =
        getVarsAndColumnIndices(varsToKeep, baseScan);
    // Build expected variable to column mapping with dense, ordered column
    // indices
    auto expected = makeVariableToColumnMap();
    std::vector<ColumnIndex> originalColumnIndices;
    for (size_t i = 0; i < columnOrigins.size(); ++i) {
      expected[columnOrigins[i].first] = def(i);
      originalColumnIndices.push_back(columnOrigins[i].second);
    }

    EXPECT_THAT(subsetScan->getVariableColumns(),
                UnorderedElementsAreArray(expected));

    // Test multiplicity preservation
    for (const auto& [v, colIdxAndInfo] : subsetScan->getVariableColumns()) {
      auto colIdxInBaseScan =
          baseScan.getExternallyVisibleVariableColumns().at(v).columnIndex_;
      EXPECT_FLOAT_EQ(subsetScan->getMultiplicity(colIdxAndInfo.columnIndex_),
                      baseScan.getMultiplicity(colIdxInBaseScan));
    }

    // Create expected result by selecting the right columns
    auto expectedResult =
        baseResult.asColumnSubsetView(originalColumnIndices).clone();

    // Test fully materialized evaluation.
    EXPECT_THAT(subsetScan->resultSortedOn(), ElementsAreArray(sortedOn));
    EXPECT_THAT(subsetScan->getResult(false)->idTableView(),
                matchesIdTable(expectedResult.clone()));

    // Test lazy evaluation.
    qec->clearCacheUnpinnedOnly();
    auto res = subsetScan->getResult(true);
    auto lazyResToTable = [&subsetScan, &qec](auto&& gen) {
      IdTable resultTable(subsetScan->getResultWidth(), qec->getAllocator());
      for (auto&& table : gen) {
        resultTable.insertAtEnd(table);
      }
      return resultTable;
    };
    EXPECT_THAT(lazyResToTable(
                    res->idTables() |
                    ql::views::transform(&Result::IdTableVocabPair::idTable_)),
                matchesIdTable(expectedResult.clone()));

    // Test lazy scan functionality only for single-column results that are
    // sorted.
    // Note: We currently test the join between an index scan and itself. This
    // makes the testing easier, because then the block prefiltering actually
    // doesn't filter out any blocks. We are not interested in the block
    // prefiltering here (which is tested further above), but only in the
    // stripping of the columns.
    if (varsToKeep.size() == 1 && !sortedOn.empty()) {
      const auto& scanOp1 =
          dynamic_cast<const IndexScan&>(*subsetScan->getRootOperation());
      auto subsetScan2 =
          baseScanDifferentVars.makeTreeWithStrippedColumns({varsToKeep[0]})
              .value();
      const auto& scanOp2 =
          dynamic_cast<const IndexScan&>(*subsetScan2->getRootOperation());
      auto [s1, s2] = IndexScan::lazyScanForJoinOfTwoScans(scanOp1, scanOp2);
      EXPECT_THAT(lazyResToTable(s1), matchesIdTable(expectedResult.clone()));
      EXPECT_THAT(lazyResToTable(s2), matchesIdTable(expectedResult.clone()));

      auto s3 =
          scanOp1.lazyScanForJoinOfColumnWithScan(expectedResult.getColumn(0));
      EXPECT_THAT(lazyResToTable(s3), matchesIdTable(expectedResult.clone()));
    }

    auto& strippedScanOp =
        dynamic_cast<IndexScan&>(*subsetScan->getRootOperation());

    // The descriptor reflects the stripping: each kept variable appears, each
    // stripped one does not.
    const auto descriptor = strippedScanOp.getDescriptor();
    for (const auto& var : varsToKeep) {
      EXPECT_THAT(descriptor, ::testing::HasSubstr(var.name()));
    }
    for (const auto& [var, _] :
         baseScan.getExternallyVisibleVariableColumns()) {
      if (ql::ranges::find(varsToKeep, var) == varsToKeep.end()) {
        EXPECT_THAT(descriptor,
                    ::testing::Not(::testing::HasSubstr(var.name())));
      }
    }

    // Test accessor functions whose results don't depend on column stripping;
    // these should return the same values for the base and the stripped scan.
    EXPECT_EQ(strippedScanOp.subject().toString(),
              baseScan.subject().toString());
    EXPECT_EQ(strippedScanOp.predicate().toString(),
              baseScan.predicate().toString());
    EXPECT_EQ(strippedScanOp.object().toString(), baseScan.object().toString());
    EXPECT_EQ(strippedScanOp.graphsToFilter(), baseScan.graphsToFilter());
    EXPECT_THAT(strippedScanOp.additionalVariables(),
                ElementsAreArray(baseScan.additionalVariables()));
    EXPECT_THAT(strippedScanOp.additionalColumns(),
                ElementsAreArray(baseScan.additionalColumns()));
    EXPECT_EQ(strippedScanOp.numVariables(), baseScan.numVariables());
    EXPECT_EQ(strippedScanOp.permutation().permutation(),
              baseScan.permutation().permutation());
    EXPECT_EQ(strippedScanOp.permutation().onDiskBase(),
              baseScan.permutation().onDiskBase());

    // Test size and cost functions
    EXPECT_EQ(strippedScanOp.getExactSize(), baseScan.getExactSize());
    EXPECT_EQ(strippedScanOp.getCostEstimate(), baseScan.getCostEstimate());
    EXPECT_EQ(strippedScanOp.getSizeEstimate(), baseScan.getSizeEstimate());
    EXPECT_EQ(strippedScanOp.knownEmptyResult(), baseScan.knownEmptyResult());
    EXPECT_EQ(strippedScanOp.isIndexScanWithNumVariables(0),
              baseScan.isIndexScanWithNumVariables(0));
    EXPECT_EQ(strippedScanOp.isIndexScanWithNumVariables(1),
              baseScan.isIndexScanWithNumVariables(1));
    EXPECT_EQ(strippedScanOp.isIndexScanWithNumVariables(2),
              baseScan.isIndexScanWithNumVariables(2));
    EXPECT_EQ(strippedScanOp.isIndexScanWithNumVariables(3),
              baseScan.isIndexScanWithNumVariables(3));

    // Test optimization functions
    EXPECT_EQ(strippedScanOp.handlesLimitOffset(),
              baseScan.handlesLimitOffset());

    // Test specification functions
    EXPECT_EQ(strippedScanOp.getScanSpecification().col0Id(),
              baseScan.getScanSpecification().col0Id());
    EXPECT_EQ(strippedScanOp.getScanSpecification().col1Id(),
              baseScan.getScanSpecification().col1Id());
    EXPECT_EQ(strippedScanOp.getScanSpecification().col2Id(),
              baseScan.getScanSpecification().col2Id());
    auto strippedTriple = strippedScanOp.getPermutedTriple();
    auto baseTriple = baseScan.getPermutedTriple();
    for (size_t i = 0; i < 3; ++i) {
      EXPECT_EQ(*strippedTriple[i], *baseTriple[i]);
    }

    // Test column origin function for variables that exist in both scans
    for (const auto& var : varsToKeep) {
      EXPECT_EQ(strippedScanOp.columnContainsOnlyKnowledgeGraphNodes(var),
                baseScan.columnContainsOnlyKnowledgeGraphNodes(var));
    }
  };

  // Same as above, but bind the first two arguments by reference.
  auto testStrippedBindFront = [&](IndexScan& baseScan,
                                   IndexScan& baseScanDifferentVars) {
    return [&](const std::vector<Variable>& varsToKeep,
               const std::vector<ColumnIndex>& sortedOn,
               ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
      return testStrippedColumns(baseScan, baseScanDifferentVars, varsToKeep,
                                 sortedOn, l);
    };
  };

  // Test group 1: Full scan with three variables (?x ?y ?z)
  {
    IndexScan fullScan{qec, Permutation::SPO,
                       SparqlTripleSimple{Var{"?x"}, Var{"?y"}, Var{"?z"}}};
    IndexScan fullScanDifferentVars{
        qec, Permutation::SPO,
        SparqlTripleSimple{Var{"?x"}, Var{"?a"}, Var{"?b"}}};
    auto testFullScanStrippedColumns =
        testStrippedBindFront(fullScan, fullScanDifferentVars);

    // Test all combinations for full scan
    testFullScanStrippedColumns({}, {});            // zero columns
    testFullScanStrippedColumns({Var{"?x"}}, {0});  // single column (sorted)
    testFullScanStrippedColumns({Var{"?y"}}, {});  // single column (not sorted)
    testFullScanStrippedColumns({Var{"?z"}}, {});  // single column (not sorted)
    testFullScanStrippedColumns({Var{"?x"}, Var{"?y"}},
                                {0, 1});  // two columns (sorted)
    testFullScanStrippedColumns({Var{"?x"}, Var{"?z"}},
                                {0});  // two columns (sorted)
    testFullScanStrippedColumns({Var{"?y"}, Var{"?z"}},
                                {});  // two columns (not sorted)
    testFullScanStrippedColumns({Var{"?x"}, Var{"?y"}, Var{"?z"}},
                                {0, 1, 2});  // all columns
  }

  // Test group 2: Two-variable scan with fixed predicate using PSO permutation
  {
    using I = TripleComponent::Iri;
    IndexScan twoVarScan{
        qec, Permutation::PSO,
        SparqlTripleSimple{Var{"?x"}, I::fromIriref("<p>"), Var{"?y"}}};
    IndexScan twoVarScanDifferentVars{
        qec, Permutation::PSO,
        SparqlTripleSimple{Var{"?x"}, I::fromIriref("<p>"), Var{"?b"}}};

    auto testTwoVarScanStrippedColumns =
        testStrippedBindFront(twoVarScan, twoVarScanDifferentVars);

    // Test all combinations for two-variable scan
    testTwoVarScanStrippedColumns({}, {});            // zero columns
    testTwoVarScanStrippedColumns({Var{"?x"}}, {0});  // single column (sorted)
    testTwoVarScanStrippedColumns({Var{"?y"}},
                                  {});  // single column (not sorted)
    testTwoVarScanStrippedColumns({Var{"?x"}, Var{"?y"}},
                                  {0, 1});  // both columns
  }

  // Test group 3: One-variable scan with two fixed entries
  {
    using I = TripleComponent::Iri;
    IndexScan oneVarScan{qec, Permutation::SPO,
                         SparqlTripleSimple{I::fromIriref("<s>"),
                                            I::fromIriref("<p>"), Var{"?x"}}};
    IndexScan oneVarScanDifferentVars{
        qec, Permutation::SPO,
        SparqlTripleSimple{I::fromIriref("<s>"), I::fromIriref("<p>"),
                           Var{"?x"}}};
    auto testOneVarScanStrippedColumns =
        testStrippedBindFront(oneVarScan, oneVarScanDifferentVars);

    // Test all combinations for one-variable scan
    testOneVarScanStrippedColumns({}, {});            // zero columns
    testOneVarScanStrippedColumns({Var{"?x"}}, {0});  // single column (sorted)
  }

  // Test group 4: Zero-variable scan with three fixed entries
  {
    using I = TripleComponent::Iri;
    IndexScan zeroVarScan{
        qec, Permutation::SPO,
        SparqlTripleSimple{I::fromIriref("<s>"), I::fromIriref("<p>"),
                           I::fromIriref("<o>")}};
    IndexScan zeroVarScanDifferentVars{
        qec, Permutation::SPO,
        SparqlTripleSimple{I::fromIriref("<s>"), I::fromIriref("<p>"),
                           I::fromIriref("<o>")}};
    auto testZeroVarScanStrippedColumns =
        testStrippedBindFront(zeroVarScan, zeroVarScanDifferentVars);

    // Test the only combination for zero-variable scan
    testZeroVarScanStrippedColumns({},
                                   {});  // zero columns (only possible case)
  }

  // Test group 5: Scan with additional variables
  {
    SparqlTripleSimple tripleWithAdditionalVar{Var{"?x"}, Var{"?y"}, Var{"?z"}};
    tripleWithAdditionalVar.additionalScanColumns_.emplace_back(
        3, Var{"?additional"});
    IndexScan scanWithAdditional{qec, Permutation::SPO,
                                 tripleWithAdditionalVar};

    SparqlTripleSimple tripleWithAdditionalVarDifferent{Var{"?x"}, Var{"?b"},
                                                        Var{"?c"}};
    tripleWithAdditionalVarDifferent.additionalScanColumns_.emplace_back(
        3, Var{"?additional2"});
    IndexScan scanWithAdditionalDifferentVars{qec, Permutation::SPO,
                                              tripleWithAdditionalVarDifferent};

    auto testScanWithAdditionalStrippedColumns = testStrippedBindFront(
        scanWithAdditional, scanWithAdditionalDifferentVars);

    // Test all combinations for scan with additional variables
    testScanWithAdditionalStrippedColumns({}, {});  // zero columns
    testScanWithAdditionalStrippedColumns({Var{"?x"}},
                                          {0});  // single regular (sorted)
    testScanWithAdditionalStrippedColumns({Var{"?y"}},
                                          {});  // single regular (not sorted)
    testScanWithAdditionalStrippedColumns({Var{"?z"}},
                                          {});  // single regular (not sorted)
    testScanWithAdditionalStrippedColumns(
        {Var{"?additional"}}, {});  // single additional (not sorted)
    testScanWithAdditionalStrippedColumns({Var{"?x"}, Var{"?y"}},
                                          {0, 1});  // two regular
    testScanWithAdditionalStrippedColumns({Var{"?x"}, Var{"?additional"}},
                                          {0});  // regular + additional
    testScanWithAdditionalStrippedColumns(
        {Var{"?y"}, Var{"?additional"}},
        {});  // regular + additional (not sorted)
    testScanWithAdditionalStrippedColumns({Var{"?x"}, Var{"?y"}, Var{"?z"}},
                                          {0, 1, 2});  // all regular
    testScanWithAdditionalStrippedColumns(
        {Var{"?x"}, Var{"?y"}, Var{"?additional"}},
        {0, 1});  // regular + additional
    testScanWithAdditionalStrippedColumns(
        {Var{"?x"}, Var{"?y"}, Var{"?z"}, Var{"?additional"}},
        {0, 1, 2, 3});  // all columns
  }
}

// _____________________________________________________________________________
TEST(IndexScanTest, StripColumnsWithPrefiltering) {
  TestIndexConfig config;
  using namespace ad_utility::memory_literals;
  config.rowsPerBlock = 1;
  config.turtleInput = "<s> <p> <o>. <s2> <p> <o>. <s2> <p2> <o2>";
  auto qec = ad_utility::testing::getQec(config);

  using namespace makeFilterExpression;
  using namespace filterHelper;

  // Create base scan with three free variables (?x ?y ?z) using SPO
  // permutation where subject is bound to ?x (first column)

  auto makeBaseScan = [&qec]() {
    return ad_utility::makeExecutionTree<IndexScan>(
        qec, Permutation::SPO,
        SparqlTripleSimple{Var{"?x"}, Var{"?y"}, Var{"?z"}});
  };
  auto baseScanTree = makeBaseScan();
  IndexScan& baseScanForPrefilter =
      dynamic_cast<IndexScan&>(*baseScanTree->getRootOperation());

  // Create prefilter condition: ?x < <s2>
  auto prefilterPairs = [&qec]() {
    return makePrefilterVec(
        pr(lt(iriLocalVocabEntry("<s2>", qec->getLocalVocabContext())),
           Var{"?x"}));
  };

  // Test with different variable combinations
  std::vector<std::vector<Variable>> testCases = {
      {Var{"?x"}},                       // single column (sorted)
      {Var{"?y"}},                       // single column (not sorted)
      {Var{"?x"}, Var{"?y"}},            // two columns
      {Var{"?x"}, Var{"?y"}, Var{"?z"}}  // all columns
  };

  for (const auto& varsToKeep : testCases) {
    // Approach 1: First apply prefilter, then strip columns
    auto prefilteredThenStripped = [&]() {
      auto prefilteredQet =
          makeBaseScan()
              ->getUpdatedQueryExecutionTreeWithPrefilterApplied(
                  prefilterPairs())
              .value_or(makeBaseScan());
      std::set<Variable> varsSet(varsToKeep.begin(), varsToKeep.end());
      return QueryExecutionTree::makeTreeWithStrippedColumns(
          std::move(prefilteredQet), varsSet);
    }();

    auto strippedThenPrefiltered = [&]() {
      // Approach 2: First strip columns, then apply prefilter
      std::set<Variable> varsSet(varsToKeep.begin(), varsToKeep.end());
      auto strippedFirst = QueryExecutionTree::makeTreeWithStrippedColumns(
          makeBaseScan(), varsSet);
      return strippedFirst
          ->getUpdatedQueryExecutionTreeWithPrefilterApplied(prefilterPairs())
          .value_or(strippedFirst);
    }();

    // Both approaches should yield the same cache key (indicating equivalent
    // operations)
    EXPECT_EQ(prefilteredThenStripped->getCacheKey(),
              strippedThenPrefiltered->getCacheKey())
        << "Cache keys should be equal for varsToKeep with "
        << varsToKeep.size() << " variables";

    // Both approaches should yield the same result width
    EXPECT_EQ(prefilteredThenStripped->getResultWidth(),
              strippedThenPrefiltered->getResultWidth())
        << "Result widths should be equal for varsToKeep with "
        << varsToKeep.size() << " variables";

    // Both approaches should yield the same variable columns
    EXPECT_EQ(prefilteredThenStripped->getVariableColumns(),
              strippedThenPrefiltered->getVariableColumns())
        << "Variable columns should be equal for varsToKeep with "
        << varsToKeep.size() << " variables";

    // Both approaches should yield the same actual results
    // First get the full prefiltered result (without column stripping)
    auto fullPrefilteredQet =
        makeBaseScan()
            ->getUpdatedQueryExecutionTreeWithPrefilterApplied(prefilterPairs())
            .value_or(makeBaseScan());

    qec->clearCacheUnpinnedOnly();
    IdTable fullResult = fullPrefilteredQet->getResult(false)->cloneIdTable();

    // Create expected result by applying column subset (same logic as
    // infrastructure lambda)
    std::vector<std::pair<Variable, ColumnIndex>> columnOrigins =
        getVarsAndColumnIndices(varsToKeep, baseScanForPrefilter);

    std::vector<ColumnIndex> originalColumnIndices;
    for (const auto& [var, colIdx] : columnOrigins) {
      originalColumnIndices.push_back(colIdx);
    }

    IdTable expectedResult =
        fullResult.asColumnSubsetView(originalColumnIndices).clone();

    // Now compare both approaches against the expected result
    qec->clearCacheUnpinnedOnly();
    IdTable result1 = prefilteredThenStripped->getResult(false)->cloneIdTable();
    qec->clearCacheUnpinnedOnly();
    IdTable result2 = strippedThenPrefiltered->getResult(false)->cloneIdTable();
    EXPECT_THAT(result1, matchesIdTable(expectedResult.clone()))
        << "Approach 1 (prefilter-then-strip) should match expected result for "
        << varsToKeep.size() << " variables";
    EXPECT_THAT(result2, matchesIdTable(expectedResult.clone()))
        << "Approach 2 (strip-then-prefilter) should match expected result for "
        << varsToKeep.size() << " variables";
  }
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesFilterCorrectlyOptionalJoin) {
  IndexScan scan = makeScan();

  auto makeJoinSide = [this]() {
    using P = Result::IdTableVocabPair;
    LocalVocab vocab = makeLocalVocab();
    vocab.getIndexAndAddIfNotContained(LocalVocabEntry{
        ad_utility::triple_component::Literal::literalWithoutQuotes("Test"),
        qec_->getLocalVocabContext()});
    return std::array{
        P{makeIdTable({iri("<a>"), iri("<c>")}), makeLocalVocab()},
        P{makeIdTable({iri("<c>")}), makeLocalVocab()},
        P{makeIdTable({iri("<c>"), iri("<q>"), iri("<xb>")}),
          std::move(vocab)}};
  };

  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{makeJoinSide()}, 0, false),
      [&scan, counter = 0]() mutable {
        bool rightFirst = GetParam();
        // If the left side is being consumed first, then we observe the effects
        // 3 calls later. This is an implementation detail and might change in
        // the future.
        int sideOffset = rightFirst ? 0 : 3;
        const auto& rti = scan.runtimeInfo();
        if (counter >= sideOffset) {
          EXPECT_EQ(rti.status_,
                    RuntimeInformation::Status::lazilyMaterializedInProgress);
        }
        if (counter >= 2 + sideOffset) {
          EXPECT_GT(rti.numRows_, 0);
        }
        counter++;
      });

  ASSERT_EQ(scanResults.size(), 2);
  ASSERT_EQ(joinSideResults.size(), 3);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(0).localVocab_.empty());

  EXPECT_TRUE(scanResults.at(1).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(1).localVocab_.empty());

  EXPECT_FALSE(joinSideResults.at(2).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<a>"), iri("<A2>")}}));
  EXPECT_EQ(joinSideResults.at(0).idTable_,
            makeIdTable({iri("<a>"), iri("<c>")}));

  EXPECT_EQ(
      scanResults.at(1).idTable_,
      tableFromTriples({{iri("<c>"), iri("<C>")}, {iri("<c>"), iri("<C2>")}}));
  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<c>")}));

  EXPECT_EQ(joinSideResults.at(2).idTable_,
            makeIdTable({iri("<c>"), iri("<q>"), iri("<xb>")}));

  const auto& rti = scan.runtimeInfo();
  EXPECT_EQ(rti.status_,
            RuntimeInformation::Status::lazilyMaterializedInProgress);
  EXPECT_EQ(rti.numRows_, 4);
  // Note: In the code the `totalTime_` is also set, but the actual code runs
  // faster than a single millisecond, so it won't show up in the data.
  EXPECT_EQ(rti.details_["num-blocks-read"], 2);
  EXPECT_EQ(rti.details_["num-blocks-all"], 3);
  EXPECT_EQ(rti.details_["num-elements-read"], 4);
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin,
       prefilterTablesDoesNotSkipNonMatchingTablesOptionalJoin) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  using P = Result::IdTableVocabPair;
  std::array joinSide{
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTable({iri("<a>")}), makeLocalVocab()},
      P{makeIdTable({iri("<b>")}), makeLocalVocab()}};

  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{std::move(joinSide)}, 0, false));

  ASSERT_EQ(scanResults.size(), 1);
  ASSERT_EQ(joinSideResults.size(), 3);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(1).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(2).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<b>"), iri("<B>")}}));
  EXPECT_EQ(joinSideResults.at(0).idTable_,
            makeIdTableFromVector({{Id::makeFromBool(true)}}));

  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<a>")}));

  EXPECT_EQ(joinSideResults.at(2).idTable_, makeIdTable({iri("<b>")}));
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin,
       prefilterTablesDoesStreamLastTablesAfterExhaustedIndex) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  using P = Result::IdTableVocabPair;
  std::array joinSide{
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTable({iri("<a>")}), makeLocalVocab()},
      P{makeIdTableFromVector(
            {{Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0))}}),
        makeLocalVocab()},
      P{makeIdTableFromVector(
            {{Id::makeFromBlankNodeIndex(BlankNodeIndex::make(1))}}),
        makeLocalVocab()}};

  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{std::move(joinSide)}, 0, false));

  ASSERT_EQ(scanResults.size(), 1);
  ASSERT_EQ(joinSideResults.size(), 4);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(0).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(1).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(2).localVocab_.empty());
  EXPECT_TRUE(joinSideResults.at(3).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<b>"), iri("<B>")}}));
  EXPECT_EQ(joinSideResults.at(0).idTable_,
            makeIdTableFromVector({{Id::makeFromBool(true)}}));

  EXPECT_EQ(joinSideResults.at(1).idTable_, makeIdTable({iri("<a>")}));

  EXPECT_EQ(joinSideResults.at(2).idTable_,
            makeIdTableFromVector(
                {{Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0))}}));

  EXPECT_EQ(joinSideResults.at(3).idTable_,
            makeIdTableFromVector(
                {{Id::makeFromBlankNodeIndex(BlankNodeIndex::make(1))}}));
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin,
       prefilterTablesDoesStreamManyMatchingTablesAfterIndexIsExhausted) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  using P = Result::IdTableVocabPair;
  std::vector<P> joinSide;
  // The left side contains many entries that match the last block in the index
  // that is yielded. There previously was an assertion bug for this case,
  // because the prefilter tried to push noexisting dummy blocks to the right
  // hand side. This should now be fixed.
  static constexpr size_t numBlocksJoinSide = 20;
  for (size_t i = 0; i < numBlocksJoinSide; ++i) {
    joinSide.push_back(P{makeIdTable({iri("<a>")}), makeLocalVocab()});
  };

  // Assert that, because we don't have new blocks on the scan side, we
  // immediately re-yield the left side if it is consumed first.
  size_t numBlocksReadJoinSide = 0;
  auto joinSideWithCounter =
      std::move(joinSide) |
      ql::views::transform([&numBlocksReadJoinSide](P& block) {
        ++numBlocksReadJoinSide;
        return std::move(block);
      });
  auto postCondition = [&numBlocksReadJoinSide,
                        numBlocksExported = size_t{0}]() mutable {
    bool rightFirst = GetParam();
    if (rightFirst) {
      return;
    }
    ++numBlocksExported;
    // The second half of the `||` is because `numBlocksExported` also accounts
    // for the single block of the scan side which is consumed after the join
    // side has been fully exhausted due to the mechanics of `consumeRanges`
    // with `rightFirst == false`.
    EXPECT_TRUE((numBlocksReadJoinSide == numBlocksExported) ||
                (numBlocksReadJoinSide == numBlocksJoinSide &&
                 numBlocksExported == numBlocksJoinSide + 1));
  };
  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{std::move(joinSideWithCounter)}, 0, true),
      postCondition);

  ASSERT_EQ(scanResults.size(), 1);
  ASSERT_EQ(joinSideResults.size(), 20);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());

  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<b>"), iri("<B>")}}));

  for (const auto& [idTable, localVocab] : joinSideResults) {
    EXPECT_EQ(idTable, makeIdTable({iri("<a>")}));
  }
}

// _____________________________________________________________________________
TEST_P(IndexScanWithLazyJoin, prefilterTablesDoesEventuallyPushDummyBlock) {
  std::string kg = "<a> <p> <A> . <b> <p> <B>. ";
  qec_ = getQec(std::move(kg));
  IndexScan scan = makeScan();

  using P = Result::IdTableVocabPair;
  std::array joinSide{
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()},
      P{makeIdTableFromVector({{Id::makeFromBool(true)}}), makeLocalVocab()}};

  auto [joinSideResults, scanResults] = consumeRanges(
      scan.prefilterTables(LazyResult{std::move(joinSide)}, 0, false));

  ASSERT_EQ(scanResults.size(), 1);
  ASSERT_EQ(joinSideResults.size(), 6);

  EXPECT_TRUE(scanResults.at(0).localVocab_.empty());
  EXPECT_EQ(
      scanResults.at(0).idTable_,
      tableFromTriples({{iri("<a>"), iri("<A>")}, {iri("<b>"), iri("<B>")}}));

  for (const auto& [idTable, localVocab] : joinSideResults) {
    EXPECT_TRUE(localVocab.empty());
    EXPECT_EQ(idTable, makeIdTableFromVector({{Id::makeFromBool(true)}}));
  }
}

// _____________________________________________________________________________
TEST(IndexScan, additionalVariablesInDescriptor) {
  auto* qec = getQec();
  IndexScan scan1{qec, Permutation::PSO,
                  SparqlTripleSimple{Var{"?s"}, Var{"?p"}, Var{"?o"}}};
  EXPECT_EQ(scan1.getDescriptor(), "IndexScan PSO ?s ?p ?o");

  IndexScan scan2{
      qec, Permutation::PSO,
      SparqlTripleSimple{
          Var{"?s"}, Var{"?p"}, Var{"?o"}, {std::pair{3, Var{"?g"}}}}};
  EXPECT_EQ(scan2.getDescriptor(), "IndexScan PSO ?s ?p ?o ?g");
}

// _____________________________________________________________________________
TEST(IndexScan, isDistinctBy) {
  using TC = TripleComponent;
  using SC = std::vector<ColumnIndex>;
  auto qec = getQec();

  // A full scan `?s ?p ?o` yields each triple exactly once, so it is distinct
  // exactly when all of its columns are covered (in any order).
  auto scan = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{TC{Variable{"?s"}}, TC{Variable{"?p"}},
                         TC{Variable{"?o"}}});
  const auto& scanOp = *scan->getRootOperation();
  EXPECT_TRUE(scanOp.isDistinctBy(SC{0, 1, 2}));
  EXPECT_TRUE(scanOp.isDistinctBy(SC{2, 0, 1}));
  EXPECT_FALSE(scanOp.isDistinctBy(SC{0}));
  EXPECT_FALSE(scanOp.isDistinctBy(SC{0, 1}));

  // If an identifying column (`?o`) is stripped away, the remaining columns no
  // longer identify a row uniquely, so the scan is not distinct even over all
  // of them.
  auto stripped = QueryExecutionTree::makeTreeWithStrippedColumns(
      scan, {Variable{"?s"}, Variable{"?p"}});
  ASSERT_TRUE(
      std::dynamic_pointer_cast<IndexScan>(stripped->getRootOperation()));
  EXPECT_FALSE(stripped->getRootOperation()->isDistinctBy(SC{0, 1}));

  // The graph column is an identifying column, whereas payload columns (like
  // the pattern column) are functionally determined by the identifying columns
  // and therefore need not be covered.
  auto scanWithAdditionalColumns = ad_utility::makeExecutionTree<IndexScan>(
      qec, Permutation::Enum::PSO,
      SparqlTripleSimple{TC{Variable{"?s"}},
                         TC{Variable{"?p"}},
                         TC{Variable{"?o"}},
                         {std::pair{ADDITIONAL_COLUMN_GRAPH_ID, Variable{"?g"}},
                          std::pair{ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN,
                                    Variable{"?pattern"}}}});
  // The columns are `?s`, `?p`, `?o`, `?g`, `?pattern` in this order.
  const auto& scanWithColumnsOp =
      *scanWithAdditionalColumns->getRootOperation();
  EXPECT_TRUE(scanWithColumnsOp.isDistinctBy(SC{0, 1, 2, 3}));
  EXPECT_TRUE(scanWithColumnsOp.isDistinctBy(SC{0, 1, 2, 3, 4}));
  // Without the graph column, quads that only differ in their graph become
  // duplicates, so the pattern column can't make up for it.
  EXPECT_FALSE(scanWithColumnsOp.isDistinctBy(SC{0, 1, 2, 4}));

  // The same holds if the graph column is stripped away instead of missing from
  // the `distinctIndices`.
  auto strippedGraph = QueryExecutionTree::makeTreeWithStrippedColumns(
      scanWithAdditionalColumns,
      {Variable{"?s"}, Variable{"?p"}, Variable{"?o"}, Variable{"?pattern"}});
  ASSERT_TRUE(
      std::dynamic_pointer_cast<IndexScan>(strippedGraph->getRootOperation()));
  EXPECT_FALSE(strippedGraph->getRootOperation()->isDistinctBy(SC{0, 1, 2, 3}));
}

// Test the size estimate of a prefiltered scan on a relation with its own
// metadata entry: it is computed from the metadata minus the dropped blocks
// when most blocks are kept (see `IndexScan::sizeEstimateFromDroppedBlocks`),
// and from the kept blocks otherwise. Both ways must agree.
TEST(IndexScan, sizeEstimateOfPrefilteredScanFromRelationMetadata) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  // 49 triples `<x_i> <p> i` and one triple with `<q>`, two rows per block, so
  // in POS `<p>` has 25 blocks (the last one with a single row) and a
  // metadata entry.
  std::string kg;
  for (size_t i = 0; i < 49; ++i) {
    kg += absl::StrCat("<x", i, "> <p> ", i, " . ");
  }
  kg += "<x0> <q> 0 .";
  TestIndexConfig config{kg};
  config.rowsPerBlock = 2;
  auto qec = getQec(std::move(config));
  SparqlTripleSimple triple{Tc{Variable{"?x"}}, iri("<p>"), Tc{Variable{"?o"}}};
  IndexScan scan{qec, Permutation::POS, triple};
  ASSERT_EQ(scan.getSizeEstimate(), 49u);

  auto estimateAfter = [&](auto expression) {
    auto prefiltered = scan.getUpdatedQueryExecutionTreeWithPrefilterApplied(
        makePrefilterVec(pr(std::move(expression), Variable{"?o"})));
    AD_CORRECTNESS_CHECK(prefiltered.has_value());
    auto& prefilteredScan =
        dynamic_cast<IndexScan&>(*prefiltered.value()->getRootOperation());
    return std::pair{prefilteredScan.getSizeEstimate(),
                     prefilteredScan.sizeEstimateIsExactForTesting()};
  };
  using EstimateAndExact = std::pair<size_t, bool>;
  // Few blocks dropped (the metadata path): the first 5 of 25 blocks, all
  // of them entirely `<p>`, so the estimate is exact.
  EXPECT_EQ(estimateAfter(ge(IntId(10))), EstimateAndExact(39, true));
  // Nothing dropped.
  EXPECT_EQ(estimateAfter(neq(IntId(10))), EstimateAndExact(49, true));
  // The dropped last block holds a single row of `<p>`.
  EXPECT_EQ(estimateAfter(lt(IntId(48))), EstimateAndExact(48, true));
  // Most blocks dropped (the kept-blocks path).
  EXPECT_EQ(estimateAfter(ge(IntId(40))), EstimateAndExact(9, true));
}

// Test that the size estimate of a prefiltered scan on a relation with updates
// is still computed from the relation metadata, but marked as inexact.
TEST(IndexScan, sizeEstimateOfPrefilteredScanWithUpdates) {
  using namespace makeFilterExpression;
  using namespace filterHelper;
  // Same layout as in `sizeEstimateOfPrefilteredScanFromRelationMetadata`.
  std::string kg;
  for (size_t i = 0; i < 49; ++i) {
    kg += absl::StrCat("<x", i, "> <p> ", i, " . ");
  }
  kg += "<x0> <q> 0 .";
  TestIndexConfig config{kg};
  config.rowsPerBlock = 2;
  auto index = std::make_shared<Index>(makeTestIndex(std::move(config)));
  auto getId = makeGetId(*index);

  // Insert a triple into the first block of `<p>`, which the prefilter drops.
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  auto g = qlever::specialIds().at(QLEVER_INTERNAL_GRAPH_IRI);
  index->deltaTriplesManager().modify<void>([&](DeltaTriples& deltaTriples) {
    deltaTriples.insertTriples(
        cancellationHandle,
        {IdTriple<0>{std::array{getId("<x1>"), getId("<p>"), IntId(0), g}}});
  });

  // The `QueryExecutionContext` reads the located triples at its creation.
  QueryResultCache cache;
  NamedResultCache namedCache;
  auto materializedViewsManager = std::make_shared<MaterializedViewsManager>();
  QueryExecutionContext qec{
      index,
      &cache,
      makeAllocator(ad_utility::MemorySize::megabytes(100)),
      &namedCache,
      materializedViewsManager,
      executor()};
  SparqlTripleSimple triple{Tc{Variable{"?x"}}, iri("<p>"), Tc{Variable{"?o"}}};
  IndexScan scan{&qec, Permutation::POS, triple};
  auto prefiltered = scan.getUpdatedQueryExecutionTreeWithPrefilterApplied(
      makePrefilterVec(pr(ge(IntId(10)), Variable{"?o"})));
  ASSERT_TRUE(prefiltered.has_value());
  auto& prefilteredScan =
      dynamic_cast<IndexScan&>(*prefiltered.value()->getRootOperation());
  EXPECT_EQ(prefilteredScan.getSizeEstimate(), 39u);
  EXPECT_FALSE(prefilteredScan.sizeEstimateIsExactForTesting());
}
