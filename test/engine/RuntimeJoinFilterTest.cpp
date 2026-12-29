// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <gmock/gmock.h>

#include "../util/GTestHelpers.h"
#include "../util/IdTableHelpers.h"
#include "../util/IndexTestHelpers.h"
#include "../util/RuntimeParametersTestHelpers.h"
#include "../util/TripleComponentTestHelpers.h"
#include "./LazyJoinTestHelpers.h"
#include "./ValuesForTesting.h"
#include "engine/MaterializedViews.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Bind.h"
#include "engine/operation/ExistsJoin.h"
#include "engine/operation/Filter.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Join.h"
#include "engine/operation/Minus.h"
#include "engine/operation/OptionalJoin.h"
#include "engine/operation/RuntimeJoinFilter.h"
#include "engine/operation/Service.h"
#include "engine/operation/Sort.h"
#include "engine/operation/StripColumns.h"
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
    // The test index is shared between the tests, and a scan whose result is
    // in the cache isn't restricted.
    qec_->getQueryTreeCache().clearAll();
  }

  bool requestLaziness() const { return std::get<0>(GetParam()); }
  bool materializeLeft() const { return std::get<1>(GetParam()); }

  Tree scan(std::string predicate, std::string object) const {
    SparqlTripleSimple triple{Tc{V{"?x"}}, iri(predicate), Tc{V{object}}};
    return ad_utility::makeExecutionTree<IndexScan>(qec_, Permutation::PSO,
                                                    triple);
  }

  // A filter that keeps all rows (or none if `keep` is false), so that the
  // scan is not the root of the subtree.
  Tree trueFilter(Tree child, bool keep = true) const {
    sparqlExpression::SparqlExpressionPimpl expr{
        std::make_shared<sparqlExpression::IdExpression>(
            Id::makeFromBool(keep)),
        keep ? "true" : "false"};
    return ad_utility::makeExecutionTree<Filter>(qec_, std::move(child),
                                                 std::move(expr));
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

  // Return the `IndexScan`s in `tree`.
  static std::vector<const IndexScan*> allScans(
      const QueryExecutionTree& tree) {
    std::vector<const IndexScan*> result;
    auto op = tree.getRootOperation();
    if (auto* scan = dynamic_cast<const IndexScan*>(op.get())) {
      result.push_back(scan);
    }
    for (const auto* child : op->getChildren()) {
      ql::ranges::copy(allScans(*child), std::back_inserter(result));
    }
    return result;
  }

  // Return the `IndexScan`s in `tree` that were restricted by a
  // `RuntimeJoinFilter`.
  static std::vector<const IndexScan*> filteredScans(
      const QueryExecutionTree& tree) {
    std::vector<const IndexScan*> result;
    ql::ranges::copy_if(
        allScans(tree), std::back_inserter(result), [](const IndexScan* scan) {
          return scan->runtimeInfo().details_.contains("runtime-join-filter");
        });
    return result;
  }

  // The number of blocks that `scan` has read lazily, if it was read lazily.
  static std::optional<size_t> numBlocksRead(const IndexScan& scan) {
    const auto& details = scan.runtimeInfo().details_;
    if (!details.contains("num-blocks-read")) {
      return std::nullopt;
    }
    return details["num-blocks-read"].get<size_t>();
  }

  // `numBlocksRead` of each scan in `tree`.
  static std::vector<std::optional<size_t>> numBlocksReadOfAllScans(
      const QueryExecutionTree& tree) {
    std::vector<std::optional<size_t>> result;
    ql::ranges::transform(
        allScans(tree), std::back_inserter(result),
        [](const IndexScan* scan) { return numBlocksRead(*scan); });
    return result;
  }

  // Return true if `scan` has read fewer blocks than it has.
  static bool readFewerBlocks(const IndexScan& scan) {
    const auto& details = scan.runtimeInfo().details_;
    return details.contains("num-blocks-read") &&
           details["num-blocks-read"].get<size_t>() <
               details["num-blocks-all"].get<size_t>();
  }

  // What `checkSameResult` expects of the scans of the tree.
  enum struct Expect {
    // No scan is restricted.
    NotFiltered,
    // One scan is restricted and reads fewer blocks than it has.
    FewerBlocks,
    // One scan is restricted, but still reads all its blocks.
    AllBlocks,
    // At least one scan is restricted, and every scan reads fewer blocks than
    // it has.
    EveryScanFewerBlocks
  };

  // Compute `makeTree()` with and without the runtime join filter, check that
  // the results are the same, that the scans read no more blocks in total with
  // the filter, and check the scans according to `expect`. Return the tree that
  // was computed with the filter.
  Tree checkSameResult(
      const std::function<Tree()>& makeTree, Expect expect,
      ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) const {
    auto trace = generateLocationTrace(l);
    std::vector<std::optional<size_t>> blocksReadWithoutFilter;
    IdTable expected = [&]() {
      auto c =
          setRuntimeParameterForTest<&RuntimeParameters::runtimeJoinFilter_>(
              false);
      auto tree = makeTree();
      auto table = computeResult(tree);
      EXPECT_THAT(filteredScans(*tree), ::testing::IsEmpty());
      blocksReadWithoutFilter = numBlocksReadOfAllScans(*tree);
      return table;
    }();
    auto tree = makeTree();
    EXPECT_EQ(computeResult(tree), expected);
    auto blocksRead = numBlocksReadOfAllScans(*tree);
    EXPECT_EQ(blocksRead.size(), blocksReadWithoutFilter.size());
    // Only the scans that were read lazily both times are compared.
    size_t totalWith = 0;
    size_t totalWithout = 0;
    for (auto [with, without] :
         ::ranges::views::zip(blocksRead, blocksReadWithoutFilter)) {
      if (with.has_value() && without.has_value()) {
        totalWith += with.value();
        totalWithout += without.value();
      }
    }
    EXPECT_LE(totalWith, totalWithout);
    auto scans = filteredScans(*tree);
    if (expect == Expect::NotFiltered) {
      EXPECT_THAT(scans, ::testing::IsEmpty());
      return tree;
    }
    if (expect == Expect::EveryScanFewerBlocks) {
      // The joins in the tree may restrict further scans by runtime join
      // filters.
      EXPECT_THAT(scans, ::testing::Not(::testing::IsEmpty()));
      for (const auto* scan : allScans(*tree)) {
        EXPECT_TRUE(readFewerBlocks(*scan)) << scan->getDescriptor();
      }
      return tree;
    }
    EXPECT_EQ(scans.size(), 1);
    if (scans.size() == 1) {
      EXPECT_EQ(readFewerBlocks(*scans.at(0)), expect == Expect::FewerBlocks);
    }
    return tree;
  }

  // The warnings of the scans in `tree` about a disabled filter.
  static std::vector<std::string> disabledWarnings(
      const QueryExecutionTree& tree) {
    std::vector<std::string> result;
    ql::ranges::copy_if(tree.collectWarnings(), std::back_inserter(result),
                        [](const std::string& warning) {
                          return warning.find(
                                     "runtime join filter was "
                                     "disabled") != std::string::npos;
                        });
    return result;
  }
};

// Test that an `OptionalJoin` restricts a scan below a `FILTER` in its right
// child.
TEST_P(RuntimeJoinFilterTest, optionalJoin) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")));
      },
      Expect::FewerBlocks);
}

// Test that a `Join` restricts a scan below a `FILTER` in its right child.
TEST_P(RuntimeJoinFilterTest, join) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<Join>(
            qec_, left(), trueFilter(scan("<p>", "?y")), 0, 0, true, false);
      },
      Expect::FewerBlocks);
}

// Test that a `Minus` restricts a scan below a `FILTER` in its right child.
TEST_P(RuntimeJoinFilterTest, minus) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<Minus>(
            qec_, left(), trueFilter(scan("<p>", "?y")));
      },
      Expect::FewerBlocks);
}

// Test that an `ExistsJoin` restricts a scan below a `FILTER` in its right
// child.
TEST_P(RuntimeJoinFilterTest, existsJoin) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<ExistsJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")), V{"?exists"});
      },
      Expect::FewerBlocks);
}

// Test that the left scan of a nested join of two scans is restricted by the
// filter and by the blocks of the right scan.
TEST_P(RuntimeJoinFilterTest, optionalJoinWithJoinOfTwoScans) {
  // `OPTIONAL { ?x <p> ?y . ?x <q> ?z }`: The left scan (`<p>`) is restricted
  // by the filter and by the blocks of the right scan (`<q>`), as the inner
  // join does without the filter. The inner join then restricts the right scan
  // by the rows of the left one. Here, the blocks of `<q>` are more selective
  // than the left input of the `OPTIONAL`, so without them, the scan of `<p>`
  // would read more blocks with the filter than without it.
  checkSameResult(
      [this]() {
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, scan("<p>", "?y"), scan("<q>", "?z"), 0, 0);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::EveryScanFewerBlocks);
}

// Test that the filter is not forwarded into a nested join of a large and a
// small scan.
TEST_P(RuntimeJoinFilterTest, optionalJoinWithJoinOfLargeAndSmallScan) {
  // `OPTIONAL { ?x <p> ?y . ?x <q> ?z }`, where the right scan (`<q>`, 4
  // triples) is small: The inner join fully materializes it and restricts the
  // left scan to the blocks of its rows, which the filter must not replace.
  auto c = setRuntimeParameterForTest<
      &RuntimeParameters::lazyIndexScanMaxSizeMaterialization_>(5);
  checkSameResult(
      [this]() {
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, scan("<p>", "?y"), scan("<q>", "?z"), 0, 0);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::NotFiltered);
}

// Test a nested join of two scans where the larger scan is the right child.
TEST_P(RuntimeJoinFilterTest, optionalJoinWithJoinOfTwoScansLargerRight) {
  // The larger scan (`<r>`) is the right child of the inner join. The left
  // child is restricted by the filter, the inner join then restricts the right
  // one by the rows of the left one.
  checkSameResult(
      [this]() {
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, scan("<p>", "?y"), scan("<r>", "?z"), 0, 0);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::FewerBlocks);
}

// Test that the filter is forwarded to the left child of a nested `OPTIONAL`.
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

// Test that the result is correct if the join column of the left input
// contains UNDEF (then the scan reads all its blocks).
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

// Test that the filter is not forwarded into a subtree with a `LIMIT` or
// `OFFSET`.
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

// Test that a scan below the size threshold for lazy scans is not restricted.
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

// Test that the filter is not forwarded through a `Join`, `OptionalJoin`,
// `Minus` or `ExistsJoin` on several columns.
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

// Test that the filter is not forwarded to a small left child of a nested
// join.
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

// Test that the scans in both children of a nested join are restricted, for
// all four kinds of joins.
TEST_P(RuntimeJoinFilterTest, bothChildrenOfInnerJoinAreRestricted) {
  // The filter restricts the left child of each inner join, and the inner join
  // restricts its right child by the left one (see the NOTE at
  // `Operation::copyPathToStreamedScan`). The right child is either a
  // scan or a scan below a FILTER.
  using MakeInner = std::function<Tree(Tree, Tree)>;
  std::vector<std::pair<std::string, MakeInner>> innerJoins{
      {"Join",
       [this](Tree l, Tree r) {
         return ad_utility::makeExecutionTree<Join>(qec_, std::move(l),
                                                    std::move(r), 0, 0);
       }},
      {"OptionalJoin",
       [this](Tree l, Tree r) {
         return ad_utility::makeExecutionTree<OptionalJoin>(qec_, std::move(l),
                                                            std::move(r));
       }},
      {"Minus",
       [this](Tree l, Tree r) {
         return ad_utility::makeExecutionTree<Minus>(qec_, std::move(l),
                                                     std::move(r));
       }},
      {"ExistsJoin", [this](Tree l, Tree r) {
         return ad_utility::makeExecutionTree<ExistsJoin>(
             qec_, std::move(l), std::move(r), V{"?exists"});
       }}};
  for (const auto& [name, makeInner] : innerJoins) {
    for (bool rightIsFiltered : std::array{false, true}) {
      SCOPED_TRACE(
          absl::StrCat(name, ", right child is filtered: ", rightIsFiltered));
      checkSameResult(
          [&]() {
            auto right = scan("<r>", "?z");
            if (rightIsFiltered) {
              right = trueFilter(std::move(right));
            }
            return ad_utility::makeExecutionTree<OptionalJoin>(
                qec_, left(),
                makeInner(trueFilter(scan("<p>", "?y")), std::move(right)));
          },
          Expect::EveryScanFewerBlocks);
    }
  }
}

// Test that the filter is forwarded through a `BIND`.
TEST_P(RuntimeJoinFilterTest, bind) {
  checkSameResult(
      [this]() {
        parsedQuery::Bind bind{
            sparqlExpression::SparqlExpressionPimpl{
                std::make_shared<sparqlExpression::IdExpression>(
                    Id::makeFromInt(1)),
                "1"},
            V{"?b"}};
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(),
            ad_utility::makeExecutionTree<Bind>(qec_, scan("<p>", "?y"),
                                                std::move(bind)));
      },
      Expect::FewerBlocks);
}

// Test that the filter is forwarded through a `StripColumns`.
TEST_P(RuntimeJoinFilterTest, stripColumns) {
  checkSameResult(
      [this]() {
        auto right = ad_utility::makeExecutionTree<StripColumns>(
            qec_, trueFilter(scan("<p>", "?y")), std::set<Variable>{V{"?x"}});
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(right));
      },
      Expect::FewerBlocks);
}

// Test that a `StripColumns` restricts nothing if its child contains no scan.
TEST_P(RuntimeJoinFilterTest, stripColumnsWithoutScan) {
  checkSameResult(
      [this]() {
        auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec_, makeIdTable({iri("<a>"), iri("<b>")}),
            std::vector<std::optional<V>>{V{"?x"}}, false,
            std::vector<ColumnIndex>{0});
        auto right = ad_utility::makeExecutionTree<StripColumns>(
            qec_, std::move(values), std::set<Variable>{V{"?x"}});
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(right));
      },
      Expect::NotFiltered);
}

// A `Bind` that is rebuilt differently from what `cloneWithNewChildren` is
// asked for: with its old child, with another target variable, or with another
// sort order.
class BindWithBrokenRebuild : public Bind {
 public:
  enum struct Mode { KeepOldChild, OtherTarget, OtherSorting };

  BindWithBrokenRebuild(QueryExecutionContext* qec,
                        std::shared_ptr<QueryExecutionTree> subtree,
                        parsedQuery::Bind bind, Mode mode)
      : Bind{qec, subtree, bind},
        subtree_{std::move(subtree)},
        bind_{std::move(bind)},
        mode_{mode} {}

  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children)
      const override {
    if (mode_ == Mode::KeepOldChild) {
      return std::make_unique<Bind>(getExecutionContext(), subtree_, bind_);
    }
    if (mode_ == Mode::OtherSorting) {
      auto sorted = ad_utility::makeExecutionTree<Sort>(
          getExecutionContext(), std::move(children.at(0)),
          qlm::vector<ColumnIndex>{{1}, allocator()});
      return std::make_unique<Bind>(getExecutionContext(), std::move(sorted),
                                    bind_);
    }
    auto bind = bind_;
    bind._target = V{"?otherTarget"};
    return std::make_unique<Bind>(getExecutionContext(),
                                  std::move(children.at(0)), std::move(bind));
  }

 private:
  std::shared_ptr<QueryExecutionTree> subtree_;
  parsedQuery::Bind bind_;
  Mode mode_;
};

// Test that the filter is not forwarded if the rebuilt operation differs from
// the original one (other child, other columns, or other sort order).
TEST_P(RuntimeJoinFilterTest, notForwardedIfRebuildDiffers) {
  using Mode = BindWithBrokenRebuild::Mode;
  for (auto mode :
       {Mode::KeepOldChild, Mode::OtherTarget, Mode::OtherSorting}) {
    checkSameResult(
        [this, mode]() {
          parsedQuery::Bind bind{
              sparqlExpression::SparqlExpressionPimpl{
                  std::make_shared<sparqlExpression::IdExpression>(
                      Id::makeFromInt(1)),
                  "1"},
              V{"?b"}};
          return ad_utility::makeExecutionTree<OptionalJoin>(
              qec_, left(),
              ad_utility::makeExecutionTree<BindWithBrokenRebuild>(
                  qec_, scan("<p>", "?y"), std::move(bind), mode));
        },
        Expect::NotFiltered);
  }
}

// Test that nothing is restricted if the subtree contains no scan.
TEST_P(RuntimeJoinFilterTest, notForwardedIntoOperationWithoutScan) {
  checkSameResult(
      [this]() {
        auto values = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec_, makeIdTable({iri("<a>"), iri("<b>")}),
            std::vector<std::optional<V>>{V{"?x"}}, false,
            std::vector<ColumnIndex>{0});
        parsedQuery::Bind bind{
            sparqlExpression::SparqlExpressionPimpl{
                std::make_shared<sparqlExpression::IdExpression>(
                    Id::makeFromInt(1)),
                "1"},
            V{"?b"}};
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(),
            ad_utility::makeExecutionTree<Bind>(qec_, std::move(values),
                                                std::move(bind)));
      },
      Expect::NotFiltered);
}

// Test that a scan without blocks is not restricted.
TEST_P(RuntimeJoinFilterTest, notForwardedToScanWithoutBlocks) {
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(), trueFilter(scan("<notInTheIndex>", "?y")));
      },
      Expect::NotFiltered);
}

// Test that the rebuilt root of a subquery keeps its hidden variables hidden.
TEST_P(RuntimeJoinFilterTest, subqueryWithHiddenVariables) {
  auto makeSubquery = [this]() {
    auto subquery = trueFilter(scan("<p>", "?y"));
    subquery->getRootOperation()->setSelectedVariablesForSubquery({V{"?x"}});
    return subquery;
  };
  // The rebuilt subquery still hides `?y`.
  auto subquery = makeSubquery();
  auto newTree = Operation::tryCopyPathToStreamedScan(*subquery, V{"?x"});
  ASSERT_TRUE(newTree.has_value());
  EXPECT_EQ(newTree->tree_->getVariableColumns(),
            subquery->getVariableColumns());
  EXPECT_FALSE(newTree->tree_->containsVariable(V{"?y"}));

  checkSameResult(
      [this, &makeSubquery]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           makeSubquery());
      },
      Expect::FewerBlocks);
}

// Test that exactly the new operations on the path to the scan don't store
// their results in the cache.
TEST_P(RuntimeJoinFilterTest, newOperationsAreNotStoredInCache) {
  auto tree = trueFilter(ad_utility::makeExecutionTree<Join>(
      qec_, trueFilter(scan("<p>", "?y")), scan("<r>", "?z"), 0, 0));
  auto newTree = Operation::tryCopyPathToStreamedScan(*tree, V{"?x"});
  ASSERT_TRUE(newTree.has_value());

  // Return all operations in `tree`.
  auto allOperations = [](const QueryExecutionTree& root) {
    std::vector<const Operation*> result;
    auto collect = [&result](const QueryExecutionTree& t, auto& self) -> void {
      result.push_back(t.getRootOperation().get());
      for (const auto* child : t.getRootOperation()->getChildren()) {
        self(*child, self);
      }
    };
    collect(root, collect);
    return result;
  };
  auto oldOperations = allOperations(*tree);
  // Filter, Join, Filter, IndexScan.
  size_t numNewOperations = 0;
  for (const auto* op : allOperations(*newTree->tree_)) {
    bool isNew = !ad_utility::contains(oldOperations, op);
    numNewOperations += isNew;
    EXPECT_EQ(op->canResultBeCached(), !isNew) << op->getDescriptor();
  }
  EXPECT_EQ(numNewOperations, 4);
  EXPECT_FALSE(newTree->scan_->canResultBeCached());
}

// Test that the restricted results don't end up in the cache.
TEST_P(RuntimeJoinFilterTest, restrictedResultsAreNotInCache) {
  // The operations between the join and the restricted scan only compute the
  // rows that can match the left input, but have the cache keys of the full
  // results. None of them may end up in the cache, neither when computed fully
  // materialized nor via the caching of small lazy results.
  auto makeRight = [this]() {
    return trueFilter(trueFilter(scan("<p>", "?y")));
  };
  auto tree = checkSameResult(
      [this, &makeRight]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           makeRight());
      },
      Expect::FewerBlocks);
  // Collect the restricted operations: the right child of the join and its
  // descendants.
  std::vector<std::shared_ptr<Operation>> restricted;
  auto collect = [&restricted](const QueryExecutionTree& t,
                               auto& self) -> void {
    restricted.push_back(t.getRootOperation());
    for (const auto* child : t.getRootOperation()->getChildren()) {
      self(*child, self);
    }
  };
  collect(*tree->getRootOperation()->getChildren().at(1), collect);
  ASSERT_EQ(restricted.size(), 3);
  auto& cache = qec_->getQueryTreeCache();
  for (const auto& op : restricted) {
    EXPECT_FALSE(cache.cacheContains(
        {std::string{op->getCacheKey()}, op->locatedTriplesState().index_}))
        << op->getDescriptor();
  }
  // So the full results are still computed correctly.
  auto full = makeRight();
  auto fullResult = full->getResult();
  EXPECT_EQ(fullResult->idTableView().numRows(), 8);
  EXPECT_EQ(full->getRootOperation()->runtimeInfo().cacheStatus_,
            ad_utility::CacheStatus::computed);
}

// Test that the filter is only forwarded to a subtree that is sorted on the
// join variable.
TEST_P(RuntimeJoinFilterTest, notForwardedToUnsortedSubtree) {
  // The scan is sorted on `?x`, not on `?y`.
  auto scanTree = scan("<p>", "?y");
  EXPECT_FALSE(
      Operation::tryCopyPathToStreamedScan(*scanTree, V{"?y"}).has_value());
  // The subtree doesn't contain the variable.
  EXPECT_FALSE(Operation::tryCopyPathToStreamedScan(*scanTree, V{"?notThere"})
                   .has_value());
  // The subtree isn't sorted at all.
  auto unsorted = ad_utility::makeExecutionTree<ValuesForTesting>(
      qec_, makeIdTable({iri("<a>"), iri("<b>")}),
      std::vector<std::optional<V>>{V{"?x"}}, false,
      std::vector<ColumnIndex>{});
  EXPECT_FALSE(
      Operation::tryCopyPathToStreamedScan(*unsorted, V{"?x"}).has_value());
}

// Test that a nested join never forwards the filter to its right child.
TEST_P(RuntimeJoinFilterTest, innerJoinDoesNotForwardToRightChild) {
  // `OPTIONAL { VALUES ?x { <b> } ?x <r> ?z }`: The left child of the inner
  // join has no scan for the filter of the `OPTIONAL`, but it restricts the
  // scan in the right child to the blocks of `<b>`. The filter of the
  // `OPTIONAL` must not take the place of this restriction (a scan takes only
  // one filter). The same holds for a small left child, which is fully
  // materialized (see `notForwardedToSmallChildOfJoin`).
  for (bool rightIsFiltered : {false, true}) {
    SCOPED_TRACE(absl::StrCat("right child is filtered: ", rightIsFiltered));
    auto makeInner = [this, rightIsFiltered]() {
      auto small = ad_utility::makeExecutionTree<ValuesForTesting>(
          qec_, makeIdTable({iri("<b>")}),
          std::vector<std::optional<V>>{V{"?x"}}, false,
          std::vector<ColumnIndex>{0});
      auto right = scan("<r>", "?z");
      if (rightIsFiltered) {
        right = trueFilter(std::move(right));
      }
      return ad_utility::makeExecutionTree<Join>(
          qec_, std::move(small), std::move(right), 0, 0, true, false);
    };
    // The blocks that the scan reads when the inner join is computed alone.
    auto inner = makeInner();
    computeResult(inner);
    auto expectedBlocksRead = numBlocksReadOfAllScans(*inner);
    ASSERT_EQ(expectedBlocksRead.size(), 1);
    ASSERT_TRUE(expectedBlocksRead.at(0).has_value());
    // The inner join restricts a direct scan without a `RuntimeJoinFilter`,
    // also when the filter is switched off.
    auto tree = checkSameResult(
        [this, &makeInner]() {
          return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                             makeInner());
        },
        rightIsFiltered ? Expect::FewerBlocks : Expect::NotFiltered);
    EXPECT_EQ(numBlocksReadOfAllScans(*tree), expectedBlocksRead);
  }
}

// Test that the filter is not forwarded through an `OPTIONAL` with a
// condition.
TEST_P(RuntimeJoinFilterTest, notForwardedThroughOptionalJoinWithCondition) {
  checkSameResult(
      [this]() {
        sparqlExpression::SparqlExpressionPimpl condition{
            std::make_shared<sparqlExpression::IdExpression>(
                Id::makeFromBool(true)),
            "true"};
        auto inner = ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, trueFilter(scan("<p>", "?y")), scan("<r>", "?z"), true,
            std::move(condition));
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::NotFiltered);
}

// Test that an `OPTIONAL` with a condition, which is computed lazily if its
// single join column has no UNDEF, restricts a scan in its right child.
TEST_P(RuntimeJoinFilterTest, optionalJoinWithCondition) {
  checkSameResult(
      [this]() {
        sparqlExpression::SparqlExpressionPimpl condition{
            std::make_shared<sparqlExpression::IdExpression>(
                Id::makeFromBool(true)),
            "true"};
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")), true,
            std::move(condition));
      },
      Expect::FewerBlocks);
}

// Test that nothing is restricted if subtrees are pinned in the cache.
TEST_P(RuntimeJoinFilterTest, notForwardedIfSubtreesArePinned) {
  // With `pinSubtrees`, the right child is computed fully materialized and
  // pinned in the cache. So it must not be replaced by a copy.
  qec_->_pinSubtrees = true;
  absl::Cleanup cleanup{[this]() { qec_->_pinSubtrees = false; }};
  auto makeRight = [this]() { return trueFilter(scan("<p>", "?y")); };
  checkSameResult(
      [this, &makeRight]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           makeRight());
      },
      Expect::NotFiltered);
  auto cached = qec_->getQueryTreeCache().getIfContained(
      {std::string{makeRight()->getCacheKey()},
       qec_->locatedTriplesState().index_});
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(cached->_cacheStatus, ad_utility::CacheStatus::cachedPinned);
}

// Test that a cached result of the scan doesn't prevent the restriction if
// caching is disabled.
TEST_P(RuntimeJoinFilterTest, cachedResultsAreIgnoredIfCachingIsDisabled) {
  qec_->setDisableCachingOnlyForTesting(true);
  absl::Cleanup cleanup{
      [this]() { qec_->setDisableCachingOnlyForTesting(false); }};
  // The result of the scan is in the cache, but isn't read from there.
  scan("<p>", "?y")->getResult();
  checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, left(), trueFilter(scan("<p>", "?y")));
      },
      Expect::FewerBlocks);
}

// Test that the filter is disabled if the scan that has it is never read.
TEST_P(RuntimeJoinFilterTest, scanThatIsNeverReadDisablesFilter) {
  // The inner join has an empty child, so its result is empty, and it never
  // reads the scan in its other child, which has the filter of the `OPTIONAL`.
  // The filter is disabled, so that the `OPTIONAL` reads all of its left child.
  checkSameResult(
      [this]() {
        auto empty = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec_, IdTable{1, ad_utility::testing::makeAllocator()},
            std::vector<std::optional<V>>{V{"?x"}}, false,
            std::vector<ColumnIndex>{0});
        auto inner = ad_utility::makeExecutionTree<Join>(
            qec_, trueFilter(scan("<p>", "?y")), std::move(empty), 0, 0, true,
            false);
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(inner));
      },
      Expect::NotFiltered);
}

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// Test that the filter is not forwarded to the sibling of a `SERVICE` (which
// the `SERVICE` may precompute).
TEST_P(RuntimeJoinFilterTest, notForwardedToSiblingOfService) {
  auto service = ad_utility::makeExecutionTree<Service>(
      qec_, parsedQuery::Service{
                {V{"?x"}, V{"?s"}},
                TripleComponent::Iri::fromIriref("<http://localhorst/api>"),
                "",
                "{ }",
                false});
  auto filteredScan = trueFilter(scan("<p>", "?y"));
  // `Join` sorts the `SERVICE`, which is looked through.
  auto join =
      ad_utility::makeExecutionTree<Join>(qec_, service, filteredScan, 0, 0);
  EXPECT_FALSE(
      Operation::tryCopyPathToStreamedScan(*join, V{"?x"}).has_value());
  auto optionalJoin =
      ad_utility::makeExecutionTree<OptionalJoin>(qec_, filteredScan, service);
  EXPECT_FALSE(
      Operation::tryCopyPathToStreamedScan(*optionalJoin, V{"?x"}).has_value());
  // A `SERVICE` below a `Sort` with a `LIMIT` doesn't precompute its sibling.
  auto sortedService = ad_utility::makeExecutionTree<Sort>(
      qec_, service, qlm::vector<ColumnIndex>{{0}, qec_->getAllocator()});
  sortedService->applyLimitOffset(LimitOffsetClause{1}, false);
  auto limitedJoin = ad_utility::makeExecutionTree<OptionalJoin>(
      qec_, filteredScan, sortedService);
  EXPECT_TRUE(
      Operation::tryCopyPathToStreamedScan(*limitedJoin, V{"?x"}).has_value());
  // Without the `SERVICE`, the filter is forwarded.
  auto otherJoin = ad_utility::makeExecutionTree<OptionalJoin>(
      qec_, filteredScan, scan("<r>", "?z"));
  EXPECT_TRUE(
      Operation::tryCopyPathToStreamedScan(*otherJoin, V{"?x"}).has_value());
}
#endif

// Test that the filter is not forwarded into a subtree with a precomputed
// result.
TEST_P(RuntimeJoinFilterTest, notForwardedIntoPrecomputedSiblingOfService) {
  checkSameResult(
      [this]() {
        auto right = trueFilter(scan("<p>", "?y"));
        right->getRootOperation()->precomputedResultBecauseSiblingOfService() =
            trueFilter(scan("<p>", "?y"))->getResult();
        return ad_utility::makeExecutionTree<OptionalJoin>(qec_, left(),
                                                           std::move(right));
      },
      Expect::NotFiltered);
}

// Test the interface of `IndexScan` for the filter: a scan takes only one
// filter, and a fully materialized scan ignores it.
TEST_P(RuntimeJoinFilterTest, scanWithFilter) {
  auto makeScan = [this]() {
    auto tree = scan("<p>", "?y");
    auto newTree = Operation::tryCopyPathToStreamedScan(*tree, V{"?x"});
    EXPECT_TRUE(newTree.has_value());
    return std::move(newTree.value());
  };
  // A cached left input would be fully materialized.
  qec_->getQueryTreeCache().clearAll();
  auto leftResult = left()->getResult(true);

  // A scan that already has a filter doesn't accept another one.
  auto [tree, scan] = makeScan();
  auto newLeft = scan->addRuntimeJoinFilterIfPresent(leftResult, 0, false);
  ASSERT_NE(newLeft, nullptr);
  // A fully materialized input is read by the join as it is, a lazy one via
  // the join side of the filter.
  EXPECT_EQ(newLeft == leftResult, materializeLeft());
  EXPECT_EQ(newLeft->isFullyMaterialized(), materializeLeft());
  EXPECT_FALSE(
      Operation::tryCopyPathToStreamedScan(*tree, V{"?x"}).has_value());
  EXPECT_ANY_THROW(scan->addRuntimeJoinFilterIfPresent(leftResult, 0, false));

  // A scan whose result is requested fully materialized ignores the filter.
  auto full = scan->computeResultOnlyForTesting(false);
  EXPECT_FALSE(scan->runtimeInfo().details_.contains("runtime-join-filter"));
  auto [unfilteredTree, unfilteredScan] = makeScan();
  EXPECT_EQ(
      full.idTableView().clone(),
      unfilteredScan->computeResultOnlyForTesting(false).idTableView().clone());
}

// Test that the filter is disabled with a warning when its buffers exceed
// `runtime-join-filter-max-buffer-size`.
TEST_P(RuntimeJoinFilterTest, bufferLimitDisablesFilter) {
  // With a limit of 0 bytes, the filter is disabled as soon as anything is
  // buffered. The blocks that were found until then are still read, and all
  // the remaining ones. A fully materialized left input is never buffered.
  auto c = setRuntimeParameterForTest<
      &RuntimeParameters::runtimeJoinFilterMaxBufferSize_>(
      ad_utility::MemorySize::bytes(0));
  for (bool keepRows : {true, false}) {
    // `keepRows == false` is `OPTIONAL { ?x <p> ?y FILTER(false) }`: Then the
    // join reads the right child up to its end before it reads the left one, so
    // without the limit all of the left input would be buffered.
    auto tree = checkSameResult(
        [this, keepRows]() {
          return ad_utility::makeExecutionTree<OptionalJoin>(
              qec_, left(), trueFilter(scan("<p>", "?y"), keepRows));
        },
        Expect::FewerBlocks);
    auto warnings = disabledWarnings(*tree);
    EXPECT_EQ(warnings.size(), materializeLeft() ? 0 : 1);
    auto scans = filteredScans(*tree);
    ASSERT_EQ(scans.size(), 1);
    EXPECT_EQ(scans.at(0)->runtimeInfo().details_.contains(
                  "runtime-join-filter-disabled"),
              !materializeLeft());
  }
  // The same for an inner join, which also filters the left input.
  auto tree = checkSameResult(
      [this]() {
        return ad_utility::makeExecutionTree<Join>(
            qec_, left(), trueFilter(scan("<p>", "?y")), 0, 0, true, false);
      },
      Expect::FewerBlocks);
  EXPECT_EQ(disabledWarnings(*tree).size(), materializeLeft() ? 0 : 1);
}

// Test that the filter is disabled when its buffers exceed its share of the
// memory that is left for queries.
TEST_P(RuntimeJoinFilterTest, lowMemoryDisablesFilter) {
  if (materializeLeft()) {
    // A fully materialized left input is never buffered.
    return;
  }
  // A context for the same index, with only 64 KB of memory for queries.
  QueryResultCache cache;
  NamedResultCache namedCache;
  QueryExecutionContext limitedQec{
      std::shared_ptr<const Index>{std::shared_ptr<const Index>{},
                                   &qec_->getIndex()},
      &cache,
      ad_utility::testing::makeAllocator(ad_utility::MemorySize::kilobytes(64)),
      &namedCache,
      std::make_shared<MaterializedViewsManager>(),
      qec_->executor()};
  auto* originalQec = std::exchange(qec_, &limitedQec);
  absl::Cleanup cleanup{[this, originalQec]() { qec_ = originalQec; }};
  // `{ ?x <p> ?y FILTER(false) }` reads its scan to the end, while the join
  // only reads the first table of its left input. The second table (80 KB,
  // allocated outside of the limit) is larger than the memory that is left,
  // but a single buffered table doesn't count. With the third table, two
  // tables are buffered, and the filter is disabled.
  auto tree = checkSameResult(
      [this]() {
        std::vector<IdTable> chunks;
        chunks.push_back(makeIdTable({iri("<a>")}));
        chunks.push_back(
            makeIdTable(std::vector<TripleComponent>(10'000, iri("<c>"))));
        chunks.push_back(makeIdTable({iri("<e>")}));
        return ad_utility::makeExecutionTree<Join>(
            qec_, makeLeft(std::move(chunks)),
            trueFilter(scan("<p>", "?y"), false), 0, 0, true, false);
      },
      Expect::FewerBlocks);
  EXPECT_EQ(disabledWarnings(*tree).size(), 1);
}

// Test that there is no warning with the default buffer limit.
TEST_P(RuntimeJoinFilterTest, noWarningBelowBufferLimit) {
  for (bool keepRows : {true, false}) {
    auto tree = checkSameResult(
        [this, keepRows]() {
          return ad_utility::makeExecutionTree<OptionalJoin>(
              qec_, left(), trueFilter(scan("<p>", "?y"), keepRows));
        },
        Expect::FewerBlocks);
    EXPECT_THAT(disabledWarnings(*tree), ::testing::IsEmpty());
  }
}

// Test that a single table of the left input that is larger than the buffer
// limit doesn't disable the filter (the join reads this table next anyway, so
// neither side is ahead of the other).
TEST_P(RuntimeJoinFilterTest, singleLargeTableDoesNotDisableFilter) {
  // The limit is larger than the metadata of the four blocks of `<a>` and
  // `<c>`, but much smaller than the only table of the left input (80 KB).
  auto c = setRuntimeParameterForTest<
      &RuntimeParameters::runtimeJoinFilterMaxBufferSize_>(
      ad_utility::MemorySize::kilobytes(16));
  auto tree = checkSameResult(
      [this]() {
        std::vector<TripleComponent> rows(5'000, iri("<a>"));
        rows.resize(10'000, iri("<c>"));
        std::vector<IdTable> chunks;
        chunks.push_back(makeIdTable(std::move(rows)));
        return ad_utility::makeExecutionTree<OptionalJoin>(
            qec_, makeLeft(std::move(chunks)), trueFilter(scan("<p>", "?y")));
      },
      Expect::FewerBlocks);
  EXPECT_THAT(disabledWarnings(*tree), ::testing::IsEmpty());
}

// Test that nothing is restricted if the result of the right child, or of an
// operation below it, is in the cache.
TEST_P(RuntimeJoinFilterTest, notForwardedToCachedSubtree) {
  // Return the result of an `OPTIONAL` with `trueFilter(scan(...))` as its
  // right child, after `fillCache` has put the results of some operations into
  // the cache.
  auto compute = [this](absl::FunctionRef<void()> fillCache) {
    qec_->getQueryTreeCache().clearAll();
    fillCache();
    auto tree = ad_utility::makeExecutionTree<OptionalJoin>(
        qec_, left(), trueFilter(scan("<p>", "?y")));
    auto result = tree->getRootOperation()->computeResultOnlyForTesting(
        requestLaziness());
    IdTable table{tree->getResultWidth(), ad_utility::testing::makeAllocator()};
    if (result.isFullyMaterialized()) {
      table = result.idTableView().clone();
    } else {
      for (auto& [idTable, localVocab] : result.idTables()) {
        table.insertAtEnd(idTable);
      }
    }
    EXPECT_THAT(filteredScans(*tree), ::testing::IsEmpty());
    EXPECT_THAT(disabledWarnings(*tree), ::testing::IsEmpty());
    // The right child is not replaced by a copy (whose result couldn't be
    // stored in the cache).
    auto children = tree->getRootOperation()->getChildren();
    EXPECT_TRUE(children.at(1)->getRootOperation()->canResultBeCached());
    return table;
  };
  auto expected = computeResult(ad_utility::makeExecutionTree<OptionalJoin>(
      qec_, left(), trueFilter(scan("<p>", "?y"))));
  // The right child is in the cache.
  EXPECT_EQ(compute([this]() { trueFilter(scan("<p>", "?y"))->getResult(); }),
            expected);
  // The scan below the root of the right child is in the cache.
  EXPECT_EQ(compute([this]() { scan("<p>", "?y")->getResult(); }), expected);
}

// Test that the join side yields all its rows if the scan is computed fully
// materialized or is never computed.
TEST_P(RuntimeJoinFilterTest, unreadScanDisablesFilter) {
  if (materializeLeft()) {
    // A fully materialized left input has no join side.
    return;
  }
  // Return the rows that the join side of an inner join yields, if the scan is
  // never read lazily: `<a>` matches the scan, `<f>` doesn't.
  auto joinSideRows = [this](absl::FunctionRef<void(IndexScan&)> f) {
    std::vector<IdTable> chunks;
    chunks.push_back(makeIdTable({iri("<a>")}));
    chunks.push_back(makeIdTable({iri("<f>")}));
    // A cached left input would be fully materialized.
    qec_->getQueryTreeCache().clearAll();
    // The lazy result reads the tables of the operation, so keep it alive.
    auto leftTree = makeLeft(std::move(chunks));
    auto leftResult = leftTree->getResult(true);
    auto tree = scan("<p>", "?y");
    auto newTree = Operation::tryCopyPathToStreamedScan(*tree, V{"?x"});
    EXPECT_TRUE(newTree.has_value());
    auto newLeft =
        newTree->scan_->addRuntimeJoinFilterIfPresent(leftResult, 0, true);
    f(*newTree->scan_);
    size_t numRows = 0;
    for (const auto& [idTable, localVocab] : newLeft->idTables()) {
      numRows += idTable.numRows();
    }
    return numRows;
  };
  // The filter drops `<f>`.
  EXPECT_EQ(joinSideRows([](IndexScan&) {}), 1);
  // A scan that is computed fully materialized, or that won't be computed,
  // disables the filter, so the join side yields all its rows.
  EXPECT_EQ(joinSideRows([](IndexScan& scan) {
              scan.computeResultOnlyForTesting(false);
            }),
            2);
  EXPECT_EQ(joinSideRows([](IndexScan& scan) {
              scan.disableRuntimeJoinFilterIfPresent();
              // The second call does nothing.
              scan.disableRuntimeJoinFilterIfPresent();
            }),
            2);
}

// Test that `disable()` has no effect once the input is exhausted.
TEST_P(RuntimeJoinFilterTest, disableAfterInputIsExhausted) {
  if (materializeLeft()) {
    // A fully materialized left input has no join side.
    return;
  }
  // A cached left input would be fully materialized.
  qec_->getQueryTreeCache().clearAll();
  std::vector<IdTable> chunks;
  chunks.push_back(makeIdTable({iri("<a>")}));
  // The lazy result reads the tables of the operation, so keep it alive.
  auto leftTree = makeLeft(std::move(chunks));
  auto leftResult = leftTree->getResult(true);
  auto scanTree = scan("<p>", "?y");
  auto& scanOp = dynamic_cast<IndexScan&>(*scanTree->getRootOperation());
  auto metaBlocks = scanOp.getMetadataForScanOnlyForTesting();
  ASSERT_TRUE(metaBlocks.has_value());
  size_t numBlocksAll = metaBlocks->sizeBlockMetadata_;
  auto filter = std::make_shared<RuntimeJoinFilter>(
      leftResult, 0, std::move(metaBlocks.value()), true,
      ad_utility::testing::makeAllocator(), std::nullopt, [](std::string) {});
  // Consume the join side completely. This finds the blocks of `<a>`.
  size_t numRows = 0;
  for (const auto& [idTable, localVocab] :
       RuntimeJoinFilter::joinSide(filter)) {
    numRows += idTable.numRows();
  }
  EXPECT_EQ(numRows, 1);
  // Nothing is buffered any more, so disabling the filter has no effect: The
  // scan only reads the blocks of `<a>`, not all its remaining blocks.
  filter->disable();
  auto blocks = filter->nextBlocksForScan();
  EXPECT_THAT(blocks, ::testing::Not(::testing::IsEmpty()));
  EXPECT_LT(blocks.size(), numBlocksAll);
  EXPECT_THAT(filter->nextBlocksForScan(), ::testing::IsEmpty());
}

// Test that the blocks that can match the other scan are stored in the filter
// and count against the memory limit.
TEST_P(RuntimeJoinFilterTest, blocksOfOtherScanCountAgainstMemoryLimit) {
  auto metaBlocksOf = [this](std::string predicate, std::string variable) {
    auto tree = scan(std::move(predicate), std::move(variable));
    auto& op = dynamic_cast<IndexScan&>(*tree->getRootOperation());
    auto metaBlocks = op.getMetadataForScanOnlyForTesting();
    AD_CORRECTNESS_CHECK(metaBlocks.has_value());
    return std::move(metaBlocks.value());
  };
  // A lazy input can only be read once, so each filter gets its own. The lazy
  // result reads the tables of the operation, so keep it alive.
  std::vector<Tree> leftTrees;
  auto makeFilter = [&](ad_utility::MemorySize memoryLimit) {
    qec_->getQueryTreeCache().clearAll();
    leftTrees.push_back(left());
    return std::make_shared<RuntimeJoinFilter>(
        leftTrees.back()->getResult(true), 0, metaBlocksOf("<p>", "?y"), true,
        ad_utility::testing::makeAllocator(memoryLimit),
        metaBlocksOf("<q>", "?z"), [](std::string) {});
  };
  // The blocks that can match `<q>` are stored in the filter and count against
  // the memory limit.
  EXPECT_THROW(makeFilter(ad_utility::MemorySize::bytes(1)),
               ad_utility::detail::AllocationExceedsLimitException);
  // Without a limit, the scan is restricted to these blocks.
  auto filter = makeFilter(ad_utility::MemorySize::max());
  size_t numBlocksOfP = metaBlocksOf("<p>", "?y").sizeBlockMetadata_;
  EXPECT_EQ(filter->numBlocksAll(), numBlocksOfP);
  EXPECT_GT(filter->metadataAndBlocks().sizeBlockMetadata_, 0);
  EXPECT_LT(filter->metadataAndBlocks().sizeBlockMetadata_, numBlocksOfP);
}

INSTANTIATE_TEST_SUITE_P(RuntimeJoinFilter, RuntimeJoinFilterTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));
}  // namespace
