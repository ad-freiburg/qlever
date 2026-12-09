// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/TripleComponentTestHelpers.h"
#include "./LazyJoinTestHelpers.h"
#include "./ValuesForTesting.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/operation/Filter.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/Minus.h"
#include "engine/operation/OptionalJoin.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/RelationalExpressions.h"

namespace {
using ad_utility::testing::iri;
using Tc = TripleComponent;
using V = Variable;
using Tree = std::shared_ptr<QueryExecutionTree>;

// The parameters are whether the result is requested lazily and whether the
// left input is fully materialized.
class RuntimeJoinFilterTest
    : public ::testing::TestWithParam<std::tuple<bool, bool>>,
      public ad_utility::testing::LazyJoinTestHelper {
 protected:
  // Every scan in these tests is "large", so that it is read lazily.
  decltype(setRuntimeParameterForTest<
           &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(
      0)) cleanup_ =
      setRuntimeParameterForTest<
          &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(0);

  void SetUp() override {
    // One triple per block.
    std::string kg =
        "<a> <p> <A> . <a> <p> <A2> . "
        "<b> <p> <B> . <b> <p> <B2> . "
        "<c> <p> <C> . <c> <p> <C2> . "
        "<d> <p> <D> . "
        "<e> <p> <E> . "
        "<a> <q> <QA> . <c> <q> <QC> . <f> <q> <QF> . <g> <q> <QG> . "
        "<a> <r> <R1> . <a> <r> <R2> . <b> <r> <R3> . <b> <r> <R4> . "
        "<c> <r> <R5> . <c> <r> <R6> . <d> <r> <R7> . <d> <r> <R8> . "
        "<e> <r> <R9> . <e> <r> <R10> .";
    setupQecWithKnowledgeGraph(kg, 1);
  }

  bool requestLaziness() const { return std::get<0>(GetParam()); }
  bool materializeLeft() const { return std::get<1>(GetParam()); }

  Tree scan(std::string predicate, std::string object) const {
    SparqlTripleSimple triple{Tc{V{"?x"}}, iri(predicate), Tc{V{object}}};
    return ad_utility::makeExecutionTree<IndexScan>(qec_, Permutation::PSO,
                                                    triple);
  }

  // A filter that keeps all rows, so that the scan is not the root of the
  // subtree.
  Tree trueFilter(Tree child) const {
    sparqlExpression::SparqlExpressionPimpl trueExpr{
        std::make_shared<sparqlExpression::IdExpression>(
            Id::makeFromBool(true)),
        "true"};
    return ad_utility::makeExecutionTree<Filter>(qec_, std::move(child),
                                                 std::move(trueExpr));
  }

  // The left input with the given `chunks` for `?x`, lazy or fully
  // materialized depending on the test parameter.
  Tree makeLeft(std::vector<IdTable> chunks) const {
    std::vector<std::optional<V>> vars{V{"?x"}};
    if (!materializeLeft()) {
      return ad_utility::makeExecutionTree<ValuesForTesting>(
          qec_, std::move(chunks), std::move(vars), false,
          std::vector<ColumnIndex>{0});
    }
    IdTable table{1, ad_utility::testing::makeAllocator()};
    for (const auto& chunk : chunks) {
      table.insertAtEnd(chunk);
    }
    return ad_utility::makeExecutionTree<ValuesForTesting>(
        qec_, std::move(table), std::move(vars), false,
        std::vector<ColumnIndex>{0}, ad_utility::testing::makeLocalVocab(),
        std::nullopt, true);
  }

  // The left input with the values <a>, <c>, <e>, <f> for `?x`.
  Tree left() const {
    std::vector<IdTable> chunks;
    chunks.push_back(makeIdTable({iri("<a>"), iri("<c>")}));
    chunks.push_back(makeIdTable({iri("<e>"), iri("<f>")}));
    return makeLeft(std::move(chunks));
  }

  // Compute the result of `tree` and return it as a single `IdTable`.
  IdTable computeResult(const Tree& tree) const {
    qec_->getQueryTreeCache().clearAll();
    auto result = tree->getRootOperation()->computeResultOnlyForTesting(
        requestLaziness());
    if (result.isFullyMaterialized()) {
      return result.idTableView().clone();
    }
    IdTable table{tree->getResultWidth(), ad_utility::testing::makeAllocator()};
    for (auto& [idTable, localVocab] : result.idTables()) {
      table.insertAtEnd(idTable);
    }
    return table;
  }

  // Return the `IndexScan`s in `tree` that were restricted by a
  // `RuntimeJoinFilter`.
  static std::vector<const IndexScan*> filteredScans(
      const QueryExecutionTree& tree) {
    std::vector<const IndexScan*> result;
    auto op = tree.getRootOperation();
    if (auto* scan = dynamic_cast<const IndexScan*>(op.get())) {
      if (scan->runtimeInfo().details_.contains("runtime-join-filter")) {
        result.push_back(scan);
      }
    }
    for (const auto* child : op->getChildren()) {
      ql::ranges::copy(filteredScans(*child), std::back_inserter(result));
    }
    return result;
  }

  // What `checkSameResult` expects of the scans of the tree.
  enum struct Expect {
    // No scan is restricted.
    NotFiltered,
    // One scan is restricted and reads fewer blocks than it has.
    FewerBlocks,
    // One scan is restricted, but still reads all its blocks.
    AllBlocks
  };

  // Compute `makeTree()` with and without the runtime join filter, check that
  // the results are the same, and check the scans according to `expect`.
  void checkSameResult(
      const std::function<Tree()>& makeTree, Expect expect,
      ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) const {
    auto trace = generateLocationTrace(l);
    IdTable expected = [&]() {
      auto c =
          setRuntimeParameterForTest<&RuntimeParameters::runtimeJoinFilter_>(
              false);
      auto tree = makeTree();
      auto table = computeResult(tree);
      EXPECT_THAT(filteredScans(*tree), ::testing::IsEmpty());
      return table;
    }();
    auto tree = makeTree();
    EXPECT_EQ(computeResult(tree), expected);
    auto scans = filteredScans(*tree);
    if (expect == Expect::NotFiltered) {
      EXPECT_THAT(scans, ::testing::IsEmpty());
      return;
    }
    ASSERT_EQ(scans.size(), 1);
    const auto& details = scans.at(0)->runtimeInfo().details_;
    auto numBlocksRead = details["num-blocks-read"].get<size_t>();
    auto numBlocksAll = details["num-blocks-all"].get<size_t>();
    if (expect == Expect::FewerBlocks) {
      EXPECT_LT(numBlocksRead, numBlocksAll);
    } else {
      EXPECT_EQ(numBlocksRead, numBlocksAll);
    }
  }
};

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, optionalJoin) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")));
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, join) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<Join>(
            qec_, left(), trueFilter(scan("<p>", "?y")), 0, 0, true, false);
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, minus) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<Minus>(
            qec_, left(), trueFilter(scan("<p>", "?y")));
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, existsJoin) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<ExistsJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")), V{"?exists"});
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, optionalJoinWithJoinOfTwoScans) {
  // `OPTIONAL { ?x <p> ?y . ?x <q> ?z }`: One of the scans is restricted by the
  // filter, the other one by the inner join.
  checkSameResult(
      [this]() {
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, scan("<p>", "?y"), scan("<q>", "?z"), 0, 0);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, optionalJoinWithJoinOfTwoScansLargerRight) {
  // The larger scan (`<r>`) is the right child of the inner join. The left
  // child is restricted anyway, the inner join then restricts the right one.
  checkSameResult(
      [this]() {
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, scan("<p>", "?y"), scan("<r>", "?z"), 0, 0);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, nestedOptionalJoin) {
  // `OPTIONAL { ?x <p> ?y . OPTIONAL { ?x <q> ?z } }`: The filter is forwarded
  // to the left child of the inner `OPTIONAL`.
  checkSameResult(
      [this]() {
        auto inner = ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, trueFilter(scan("<p>", "?y")), scan("<q>", "?z"));
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::FewerBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, leftWithUndef) {
  // An UNDEF in the join column of the left input disables the restriction of
  // the blocks, but the result is still correct.
  checkSameResult(
      [this]() {
        IdTable table = makeIdTable({iri("<a>"), iri("<e>")});
        table.at(0, 0) = Id::makeUndefined();
        std::vector<IdTable> chunks;
        chunks.push_back(std::move(table));
        auto l = makeLeft(std::move(chunks));
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, std::move(l), trueFilter(scan("<p>", "?y")));
      },
      Expect::AllBlocks);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, notForwardedThroughLimit) {
  checkSameResult(
      [this]() {
        auto right = trueFilter(scan("<p>", "?y"));
        right->getRootOperation()->applyLimitOffset({2, 1}, false);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(right));
      },
      Expect::NotFiltered);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, notForwardedToSmallScan) {
  auto c = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(1000);
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")));
      },
      Expect::NotFiltered);
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, notForwardedThroughJoinsOnSeveralColumns) {
  // With several join columns (`?x` and `?y`), these operations fully
  // materialize their left child.
  auto withOuterOptional = [this](auto makeInner) {
    checkSameResult(
        [this, makeInner]() {
          return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                             makeInner());
        },
        Expect::NotFiltered);
  };
  withOuterOptional([this]() {
    std::array<std::array<ColumnIndex, 2>, 2> joinColumns{{{0, 0}, {1, 1}}};
    return ad_utility::makeExecutionTree<Join>(
        qec_, trueFilter(scan("<p>", "?y")), trueFilter(scan("<r>", "?y")),
        joinColumns);
  });
  withOuterOptional([this]() {
    return ad_utility::makeExecutionTree<OptionalJoin>(
        qec_, trueFilter(scan("<p>", "?y")), scan("<r>", "?y"));
  });
  withOuterOptional([this]() {
    return ad_utility::makeExecutionTree<Minus>(
        qec_, trueFilter(scan("<p>", "?y")), scan("<r>", "?y"));
  });
  withOuterOptional([this]() {
    return ad_utility::makeExecutionTree<ExistsJoin>(
        qec_, trueFilter(scan("<p>", "?y")), scan("<r>", "?y"), V{"?exists"});
  });
}

// _____________________________________________________________________________
TEST_P(RuntimeJoinFilterTest, notForwardedToSmallChildOfJoin) {
  // The scan for `<r>` (10 triples) is large enough, but it is below a
  // selective FILTER, which is small and therefore fully materialized by the
  // inner join. The scan for `<q>` (4 triples) is too small.
  auto c = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(5);
  checkSameResult(
      [this]() {
        using namespace sparqlExpression;
        SparqlExpressionPimpl selective{
            std::make_shared<EqualExpression>(EqualExpression::Children{
                std::make_unique<VariableExpression>(V{"?w"}),
                std::make_unique<IdExpression>(Id::makeFromInt(1))}),
            "?w = 1"};
        auto small = ad_utility::makeExecutionTree<Filter>(
            qec_, scan("<r>", "?w"), std::move(selective));
        EXPECT_LT(small->getSizeEstimate(), 5);
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, std::move(small), trueFilter(scan("<q>", "?z")), 0, 0);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::NotFiltered);
}

INSTANTIATE_TEST_SUITE_P(RuntimeJoinFilter, RuntimeJoinFilterTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));
}  // namespace
