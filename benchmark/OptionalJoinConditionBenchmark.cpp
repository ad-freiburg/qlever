// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Nino Frey, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Benchmark of the `OptionalJoinConditionFilter`s, which evaluate the condition
// of an OPTIONAL join (a FILTER inside the OPTIONAL that also uses variables of
// the left side) while the join writes its rows. They are compared with the
// same join without a condition, followed by a FILTER, as for
// `?x <p> ?y OPTIONAL { ?x <q> ?z } FILTER(?y < ?z)`.
//
// NOTE: The FILTER after the join has a different meaning: it removes the left
// rows without a partner that fulfills the condition, while the condition in
// the OPTIONAL keeps them with UNDEF. Only the costs are compared.

#include <absl/strings/str_cat.h>

#include <array>
#include <memory>
#include <string>
#include <vector>

#include "../benchmark/infrastructure/Benchmark.h"
#include "../test/util/IndexTestHelpers.h"
#include "../test/util/ParsedQueryTestHelpers.h"
#include "engine/AddCombinedRowToTable.h"
#include "engine/OptionalJoinConditionEvaluator.h"
#include "engine/OptionalJoinConditionFilter.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "util/Random.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

namespace ad_benchmark {
namespace {

using ad_utility::testing::getQec;
using ad_utility::testing::makeAllocator;
using ad_utility::testing::parseQuery;
using sparqlExpression::SparqlExpressionPimpl;

// The number of pairs (left row, right row with the same join value) of each
// shape below, so that the shapes differ only in how the pairs are grouped.
constexpr size_t numPairs = 2'000'000;

// The inputs consist of `numJoinValues_` join values, each with `numLeftRows_`
// rows in the left input and `numRightRows_` rows in the right input.
struct Shape {
  std::string name_;
  size_t numJoinValues_;
  size_t numLeftRows_;
  size_t numRightRows_;
};

// The left input with the columns `?x ?y` and the right input with the columns
// `?x ?z` of a `Shape`, both sorted by the join column `?x`.
struct Inputs {
  IdTable left_;
  IdTable right_;
};

// The inputs of the `shape`, the same ones in every run. The values of `?y` and
// `?z` are random integers from 0 to 999, so the condition `?y < ?z` holds for
// about half of the pairs.
Inputs makeInputs(const Shape& shape) {
  ad_utility::SlowRandomIntGenerator<int64_t> randomValue{
      0, 999, ad_utility::RandomSeed::make(42)};
  auto makeInput = [&](size_t numRowsPerJoinValue) {
    IdTable input{2, makeAllocator()};
    input.reserve(shape.numJoinValues_ * numRowsPerJoinValue);
    for (size_t joinValue = 0; joinValue < shape.numJoinValues_; ++joinValue) {
      for (size_t rowIdx = 0; rowIdx < numRowsPerJoinValue; ++rowIdx) {
        input.push_back({Id::makeFromInt(static_cast<int64_t>(joinValue)),
                         Id::makeFromInt(randomValue())});
      }
    }
    return input;
  };
  return {makeInput(shape.numLeftRows_), makeInput(shape.numRightRows_)};
}

// The columns `?x ?y ?z` of the result of the optional join.
VariableToColumnMap xyzColumns() {
  return VariableToColumnMap{{{Variable{"?x"}, makeAlwaysDefinedColumn(0)},
                              {Variable{"?y"}, makeAlwaysDefinedColumn(1)},
                              {Variable{"?z"}, makePossiblyUndefinedColumn(2)}},
                             makeAllocator()};
}

// The ways to evaluate the condition that are compared, see
// `evaluateOptionalJoin`.
enum class Variant { NoCondition, FilterAfterJoin, InOrder, SortedByJoinValue };

// The filter for the `variant`, or `nullptr` if the row adder evaluates no
// condition.
std::unique_ptr<OptionalJoinConditionFilter> makeFilter(
    Variant variant, const SparqlExpressionPimpl& condition) {
  OptionalJoinConditionEvaluator evaluator{
      *getQec(), condition, xyzColumns(),
      std::make_shared<ad_utility::CancellationHandle<>>(), makeAllocator()};
  switch (variant) {
    case Variant::InOrder:
      return std::make_unique<OptionalJoinConditionFilterInOrder>(
          std::move(evaluator), makeAllocator());
    case Variant::SortedByJoinValue:
      return std::make_unique<OptionalJoinConditionFilterSortedByJoinValue>(
          std::move(evaluator), 1, makeAllocator());
    default:
      return nullptr;
  }
}

// The optional join of the `inputs` on `?x`, with the `filter` (if not
// `nullptr`) evaluating the condition. The join is the one that `OptionalJoin`
// uses for materialized inputs without UNDEF.
IdTable optionalJoin(const Inputs& inputs,
                     std::unique_ptr<OptionalJoinConditionFilter> filter) {
  auto left = inputs.left_.asStaticView<0>();
  auto right = inputs.right_.asStaticView<0>();
  ad_utility::AddCombinedRowToIdTable rowAdder{
      1, left, right, IdTable{3, makeAllocator()},
      std::make_shared<ad_utility::CancellationHandle<>>()};
  if (filter != nullptr) {
    rowAdder.setRowFilter(std::move(filter));
  }

  // The join works on iterators of the join columns, the `rowAdder` on row
  // indices, so these lambdas translate between the two, as in `OptionalJoin`.
  constexpr std::array<ColumnIndex, 1> joinColumn{0};
  auto joinColumnLeft = left.asColumnSubsetView(joinColumn);
  auto joinColumnRight = right.asColumnSubsetView(joinColumn);
  auto addRow = [&rowAdder, beginLeft = joinColumnLeft.begin(),
                 beginRight = joinColumnRight.begin()](const auto& itLeft,
                                                       const auto& itRight) {
    rowAdder.addRow(itLeft - beginLeft, itRight - beginRight);
  };
  auto addRows = [&rowAdder, beginLeft = joinColumnLeft.begin(),
                  beginRight = joinColumnRight.begin()](
                     const auto& itLeft, const auto& endLeft,
                     const auto& itRight, const auto& endRight) {
    auto indices = [](const auto& it, const auto& end, const auto& begin) {
      return ql::views::iota(static_cast<size_t>(it - begin),
                             static_cast<size_t>(end - begin));
    };
    rowAdder.addRows(indices(itLeft, endLeft, beginLeft),
                     indices(itRight, endRight, beginRight));
  };
  auto addOptionalRow =
      [&rowAdder, beginLeft = joinColumnLeft.begin()](const auto& itLeft) {
        rowAdder.addOptionalRow(itLeft - beginLeft);
      };
  // Without UNDEF, no rows are written out of order.
  auto numOutOfOrder = ad_utility::zipperJoinWithUndef(
      joinColumnLeft, joinColumnRight, ql::ranges::lexicographical_compare,
      ad_utility::detail::RowIndexAdder{std::move(addRow), std::move(addRows)},
      ad_utility::noop, ad_utility::noop, addOptionalRow, ad_utility::noop);
  AD_CORRECTNESS_CHECK(numOutOfOrder == 0);
  return std::move(rowAdder).resultTable();
}

// The rows of the `table` (with the columns `xyzColumns()`) that fulfill the
// `condition`.
//
// NOTE: This is what the `Filter` operation does for a materialized input in
// the general case (see `Filter::computeFilterImpl`). The `Filter` itself is
// not used, because its input would have to be a `ValuesForTesting`, which
// copies the table.
IdTable filterAfterJoin(const IdTable& table,
                        const SparqlExpressionPimpl& condition) {
  LocalVocab localVocab{makeAllocator()};
  sparqlExpression::EvaluationContext context{
      *getQec(),
      xyzColumns(),
      table.asStaticView<0>(),
      makeAllocator(),
      localVocab,
      std::make_shared<ad_utility::CancellationHandle<>>()};
  IdTable result{3, makeAllocator()};
  std::visit(
      [&](auto&& singleResult) {
        using ValueGetter =
            sparqlExpression::detail::EffectiveBooleanValueGetter;
        size_t rowIdx = 0;
        for (auto&& value : sparqlExpression::detail::makeGenerator(
                 AD_FWD(singleResult), table.size(), &context)) {
          if (ValueGetter{}(value, &context) == ValueGetter::Result::True) {
            result.push_back(table[rowIdx]);
          }
          ++rowIdx;
        }
      },
      condition.getPimpl()->evaluate(&context));
  return result;
}

// The optional join of the `inputs` with the `condition`, evaluated as the
// `variant` says. Returns the number of result rows.
size_t evaluateOptionalJoin(const Inputs& inputs,
                            const SparqlExpressionPimpl& condition,
                            Variant variant) {
  IdTable result = optionalJoin(inputs, makeFilter(variant, condition));
  if (variant == Variant::FilterAfterJoin) {
    result = filterAfterJoin(result, condition);
  }
  return result.size();
}

// Measure the optional join with a row per `Shape` and a column per `Variant`,
// and the factor between the new filter and the FILTER after the join.
class OptionalJoinConditionBenchmark : public BenchmarkInterface {
 public:
  [[nodiscard]] std::string name() const final {
    return "The condition of an OPTIONAL join vs. a FILTER after the join";
  }

  BenchmarkResults runAllBenchmarks() final {
    const std::vector<Shape> shapes{
        {"2,000,000 join values with 1 x 1 rows", 2'000'000, 1, 1},
        {"1,000,000 join values with 2 x 1 rows", 1'000'000, 2, 1},
        {"500,000 join values with 2 x 2 rows", 500'000, 2, 2},
        {"20,000 join values with 10 x 10 rows", 20'000, 10, 10},
        {"200 join values with 100 x 100 rows", 200, 100, 100}};
    // All `Variant`s in the order of their values, so the index of a `variant`
    // is `static_cast<size_t>(variant)`.
    constexpr std::array variants{Variant::NoCondition,
                                  Variant::FilterAfterJoin, Variant::InOrder,
                                  Variant::SortedByJoinValue};
    for (const auto& shape : shapes) {
      AD_CORRECTNESS_CHECK(shape.numJoinValues_ * shape.numLeftRows_ *
                               shape.numRightRows_ ==
                           numPairs);
    }

    BenchmarkResults results{};
    auto& table = results.addTable(
        absl::StrCat("Optional join of ", numPairs,
                     " pairs with the condition `?y < ?z` (seconds)"),
        ::ranges::to_vector(shapes | ql::views::transform(&Shape::name_)),
        {"", "No condition", "FILTER after the join",
         "`OptionalJoinConditionFilterInOrder`",
         "`OptionalJoinConditionFilterSortedByJoinValue`",
         "Factor (`SortedByJoinValue` / FILTER after the join)"});
    auto condition = parseQuery("SELECT * { ?x ?p ?y FILTER(?y < ?z) }")
                         ._rootGraphPattern._filters.at(0)
                         .expression_;
    // The first column of the table holds the names of the rows, so the
    // `variant` is measured in the column `columnOf(variant)`.
    auto columnOf = [](Variant variant) {
      return static_cast<size_t>(variant) + 1;
    };
    for (size_t rowIdx = 0; rowIdx < shapes.size(); ++rowIdx) {
      Inputs inputs = makeInputs(shapes[rowIdx]);
      std::array<size_t, variants.size()> numResultRows{};
      for (Variant variant : variants) {
        table.addMeasurement(rowIdx, columnOf(variant), [&]() {
          numResultRows[static_cast<size_t>(variant)] =
              evaluateOptionalJoin(inputs, condition, variant);
        });
      }
      // Both filters evaluate the same condition, so their results have the
      // same size.
      AD_CORRECTNESS_CHECK(
          numResultRows[static_cast<size_t>(Variant::InOrder)] ==
          numResultRows[static_cast<size_t>(Variant::SortedByJoinValue)]);
      table.setEntry(
          rowIdx, variants.size() + 1,
          table.getEntry<float>(rowIdx, columnOf(Variant::SortedByJoinValue)) /
              table.getEntry<float>(rowIdx,
                                    columnOf(Variant::FilterAfterJoin)));
    }
    return results;
  }
};
}  // namespace

AD_REGISTER_BENCHMARK(OptionalJoinConditionBenchmark);
}  // namespace ad_benchmark
