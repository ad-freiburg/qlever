//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "engine/sparqlExpressions/RelationalExpressions.h"

#include <cstring>

#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/RelationalExpressionHelpers.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "util/ChunkedForLoop.h"
#include "util/CompilerExtensions.h"
#include "util/TypeTraits.h"
#include "util/views/ChunkedIotaView.h"

using namespace sparqlExpression;

namespace {

constexpr int reductionFactorEquals = 1000;
constexpr int reductionFactorNotEquals = 1;
constexpr int reductionFactorDefault = 50;

using valueIdComparators::Comparison;

// Several concepts used to choose the proper evaluation methods for different
// input types.

// For the various `SingleExpressionResult`s the `idGenerator` function returns
// a generator that yields `targetSize` many `ValueId`s. The only exception are
// the `LocalVocabEntry`s of the `input`: A `ValueId` can only point to a
// `LocalVocabEntryView`, but never to a `LocalVocabEntry`. Such an entry is
// therefore yielded as a `LocalVocabEntryView` of it (if the `input` is an
// `IdOrLocalVocabEntry`, as a `std::variant<ValueId, LocalVocabEntryView>`),
// which `compareIdsOrStrings` then converts to a `ValueId` (see
// `withValueIds`). The `ValueId` must only be used as long as that
// `LocalVocabEntryView` (and the `LocalVocabEntry` in the `input`) are alive.
CPP_template(typename S)(requires SingleExpressionResult<S>)
auto idGenerator(S&& input, size_t targetSize,
                 const EvaluationContext* context) {
  [[maybe_unused]] auto makeId = [context](const auto& el) {
    using T = std::decay_t<decltype(el)>;
    if constexpr (ad_utility::isSimilar<T, LocalVocabEntry>) {
      return LocalVocabEntryView{el};
    } else if constexpr (ad_utility::isSimilar<T, IdOrLocalVocabEntry>) {
      return std::visit(
          [](const auto& x) -> std::variant<Id, LocalVocabEntryView> {
            if constexpr (ad_utility::isSimilar<decltype(x), Id>) {
              return x;
            } else {
              return LocalVocabEntryView{x};
            }
          },
          el);
    } else {
      return makeValueId(el, context);
    }
  };
  if constexpr (isConstantResult<S>) {
    return ::ranges::views::repeat_n(makeId(input), targetSize);
  } else if constexpr (isVectorResult<S>) {
    AD_CONTRACT_CHECK(targetSize == input.size());
    return ::ranges::views::transform(AD_FWD(input), makeId);
  } else {
    static_assert(
        ad_utility::SimilarToAny<S, Variable, ad_utility::SetOfIntervals>);
    return sparqlExpression::detail::makeGenerator(AD_FWD(input), targetSize,
                                                   context);
  }
}

// Return a pair of generators that generate the values from `value1` and
// `value2`. The type of generators is chosen to meet the needs of comparing
// `value1` and `value2`. If any of them logically stores `ValueId`s (true for
// `ValueId, vector<ValueId>, Variable`), then `idGenerator`s are returned for
// both inputs. Else the "plain" generators from `sparqlExpression::detail` are
// returned. These simply yield the values unchanged.
CPP_template(typename S1, typename S2)(
    requires SingleExpressionResult<S1> && SingleExpressionResult<S2>)
auto getGenerators(S1&& value1, S2&& value2, size_t targetSize,
                   const EvaluationContext* context) {
  if constexpr (StoresValueId<S1> || StoresValueId<S2>) {
    return std::pair{idGenerator(AD_FWD(value1), targetSize, context),
                     idGenerator(AD_FWD(value2), targetSize, context)};
  } else {
    return std::pair{sparqlExpression::detail::makeGenerator(
                         AD_FWD(value1), targetSize, context),
                     sparqlExpression::detail::makeGenerator(
                         AD_FWD(value2), targetSize, context)};
  }
}

// Compute the result of comparing the `Id`s of the two columns `columnA` and
// `columnB` row by row in a compact representation if possible: as the
// constant UNDEF if the result is UNDEF for all rows (which is the case if the
// datatypes of the two columns are not compatible), or as a `SetOfIntervals`
// (the rows for which the comparison is true). Return `std::nullopt` if the
// result is UNDEF for only some of the rows (which a `SetOfIntervals` can't
// represent), or if the result consists of too many intervals. The caller then
// evaluates the comparison row by row into a vector.
//
// NOTE: The comparison of two columns very often is true (or false) for almost
// all of the rows, for example for `FILTER (?x != ?y)`. A vector with one
// `Id` per row then is much more expensive, to write as well as to read (in
// particular, a `FILTER` copies whole intervals of rows at once). If there
// are many intervals, the row by row evaluation is repeated after reading only
// a small part of the columns, so not much time is lost.
//
// NOTE: This function must not be inlined into `evaluateRelationalExpression`.
// Otherwise GCC no longer inlines the comparison into the loop of that
// function, which makes the row by row evaluation several times slower.
template <Comparison Comp>
AD_NO_INLINE std::optional<ExpressionResult> compareColumnsCompactly(
    ConstIdColumnRef columnA, ConstIdColumnRef columnB,
    const EvaluationContext* context) {
  AD_CORRECTNESS_CHECK(columnA.size() == columnB.size());
  const size_t numRows = columnA.size();
  using valueIdComparators::ComparisonResult;
  // Whether the result was UNDEF, or not UNDEF, for at least one of the
  // previous rows. As soon as both are true, there is no compact result.
  bool hasUndef = false;
  bool hasDefined = false;
  // With more intervals than this, the vector is the better representation.
  const size_t maxNumIntervals = numRows / 32 + 1;
  ad_utility::SetOfIntervals::Vec intervals;
  // The start of the current interval, or `std::nullopt` if the comparison was
  // false for the previous row.
  std::optional<size_t> intervalBegin;
  // Add the result `isTrue` for row `i` to the `intervals`. Return false iff
  // there are too many intervals.
  auto addToIntervals = [&intervals, &intervalBegin, maxNumIntervals](
                            size_t i, bool isTrue) {
    if (isTrue == intervalBegin.has_value()) {
      return true;
    }
    if (isTrue) {
      intervalBegin = i;
      return true;
    }
    intervals.emplace_back(intervalBegin.value(), i);
    intervalBegin.reset();
    return intervals.size() <= maxNumIntervals;
  };

  for (auto [chunkBegin, chunkEnd] : ad_utility::chunkedIotaView(
           size_t{0}, numRows, ad_utility::CANCELLATION_CHECK_CHUNK_SIZE)) {
    context->cancellationHandle_->throwIfCancelled();
#ifdef QLEVER_USE_SPLIT_LAYOUT
    // In the split layout, first check whether each of the two columns has
    // only a single datatype in this chunk (which is almost always the case).
    // The two most common cases can then be handled without looking at each of
    // the `Id`s.
    auto datatypesA =
        columnA.rawDatatypes().subspan(chunkBegin, chunkEnd - chunkBegin);
    auto datatypesB =
        columnB.rawDatatypes().subspan(chunkBegin, chunkEnd - chunkBegin);
    auto isUniform = [](ql::span<const Id::DatatypeType> datatypes) {
      static_assert(sizeof(Id::DatatypeType) == 1);
      return std::memcmp(datatypes.data(), datatypes.data() + 1,
                         datatypes.size() - 1) == 0;
    };
    if (isUniform(datatypesA) && isUniform(datatypesB)) {
      auto datatypeA = static_cast<Datatype>(datatypesA[0]);
      auto datatypeB = static_cast<Datatype>(datatypesB[0]);
      // CASE 1: The datatypes are not compatible, so all results are UNDEF and
      // the payloads don't have to be read at all.
      if (!valueIdComparators::detail::areTypesCompatible(datatypeA,
                                                          datatypeB)) {
        if (hasDefined) {
          return std::nullopt;
        }
        hasUndef = true;
        continue;
      }
      // CASE 2: Only entries of the vocabulary, which are compared by their
      // indices, see `compareIds`.
      if (datatypeA == Datatype::VocabIndex &&
          datatypeB == Datatype::VocabIndex) {
        if (hasUndef) {
          return std::nullopt;
        }
        hasDefined = true;
        const auto* payloadsA = columnA.rawPayloads().data();
        const auto* payloadsB = columnB.rawPayloads().data();
        for (size_t i = chunkBegin; i < chunkEnd; ++i) {
          if (!addToIntervals(
                  i, applyComparison<Comp>(payloadsA[i], payloadsB[i]))) {
            return std::nullopt;
          }
        }
        continue;
      }
    }
#endif
    for (size_t i = chunkBegin; i < chunkEnd; ++i) {
      auto result =
          valueIdComparators::compareIds(Id{columnA[i]}, Id{columnB[i]}, Comp);
      if (result == ComparisonResult::Undef) {
        if (hasDefined) {
          return std::nullopt;
        }
        hasUndef = true;
        continue;
      }
      if (hasUndef) {
        return std::nullopt;
      }
      hasDefined = true;
      if (!addToIntervals(i, result == ComparisonResult::True)) {
        return std::nullopt;
      }
    }
  }
  if (hasUndef) {
    return Id::makeUndefined();
  }
  if (intervalBegin.has_value()) {
    intervals.emplace_back(intervalBegin.value(), numRows);
  }
  return ad_utility::SetOfIntervals{std::move(intervals), numRows};
}

// Compute the result of comparing the `Id`s of the two columns `columnA` and
// `columnB` row by row as a vector with one `Id` (true, false, or UNDEF) per
// row.
//
// NOTE: This computes the same as the general loop over two generators in
// `evaluateRelationalExpression`, but GCC reliably compiles it to a tight loop,
// which is not the case for the general loop (depending on the comparison and
// on the layout of the `Id`s, it is several times slower).
template <Comparison Comp>
AD_NO_INLINE VectorWithMemoryLimit<Id> compareColumnsAsVector(
    ConstIdColumnRef columnA, ConstIdColumnRef columnB,
    const EvaluationContext* context) {
  AD_CORRECTNESS_CHECK(columnA.size() == columnB.size());
  const size_t numRows = columnA.size();
  VectorWithMemoryLimit<Id> result{context->_allocator};
  result.resize(numRows);
  for (auto [chunkBegin, chunkEnd] : ad_utility::chunkedIotaView(
           size_t{0}, numRows, ad_utility::CANCELLATION_CHECK_CHUNK_SIZE)) {
    context->cancellationHandle_->throwIfCancelled();
    for (size_t i = chunkBegin; i < chunkEnd; ++i) {
      result[i] = toValueId(
          valueIdComparators::compareIds(Id{columnA[i]}, Id{columnB[i]}, Comp));
    }
  }
  return result;
}

// Efficiently (using binary search) computes the result of `aVal Comparator
// valueId` for each `ValueId` in the sorted `column`. Return `std::nullopt` if
// the binary search cannot compute the correct result, the caller then
// evaluates the comparison row by row.
//
// NOTE: This is the case if the result is UNDEF for at least one row (because
// the row is UNDEF or its datatype is incompatible with `valueId`), as a
// `SetOfIntervals` can only represent `true` and `false`. It is also the case
// for comparisons other than `EQ` and `NE` with an encoded IRI (see below).
template <Comparison Comp>
std::optional<ad_utility::SetOfIntervals> evaluateWithBinarySearch(
    ConstIdColumnRef column, ValueId valueId) {
  // The binary search orders encoded IRIs by their encoding, which differs from
  // the semantic (string) order of the IRIs, see issue #2448. Only `EQ` and
  // `NE` are therefore safe to evaluate via binary search.
  if constexpr (Comp != Comparison::EQ && Comp != Comparison::NE) {
    if (valueId.getDatatype() == Datatype::EncodedVal) {
      return std::nullopt;
    }
  }

  auto getRanges = [&column, &valueId](Comparison comparison) {
    return valueIdComparators::getRangesForId(column.begin(), column.end(),
                                              valueId, comparison);
  };

  // Return `std::nullopt` if the result is UNDEF for some row. The ranges only
  // contain rows with a datatype that is compatible with `valueId`, and every
  // such row is either equal or not equal to `valueId`, so the ranges for `EQ`
  // and `NE` together cover all rows exactly if no row is UNDEF.
  auto numRows = [](const auto& ranges) {
    return ::ranges::accumulate(
        ranges, size_t{0}, std::plus<>{},
        [](const auto& range) -> size_t { return range.second - range.first; });
  };
  if (numRows(getRanges(Comparison::EQ)) + numRows(getRanges(Comparison::NE)) !=
      column.size()) {
    return std::nullopt;
  }
  const auto resultRanges = getRanges(Comp);

  // Convert pairs of iterators to pairs of indexes.
  ad_utility::SetOfIntervals::Vec intervals;
  for (const auto& [rangeBegin, rangeEnd] : resultRanges) {
    intervals.emplace_back(rangeBegin - column.begin(),
                           rangeEnd - column.begin());
  }
  return ad_utility::SetOfIntervals{std::move(intervals), column.size()};
}

// Compute `a Comp b` for the booleans stored in `a` and `b` at the same row
// (where `false < true`).
template <Comparison Comp>
ad_utility::SetOfIntervals compareSetsOfIntervals(
    const ad_utility::SetOfIntervals& a, const ad_utility::SetOfIntervals& b) {
  using enum Comparison;
  using Intersection = ad_utility::SetOfIntervals::Intersection;
  using Union = ad_utility::SetOfIntervals::Union;
  using Complement = ad_utility::SetOfIntervals::Complement;
  if constexpr (Comp == LT) {
    return Intersection{}(Complement{}(a), b);
  } else if constexpr (Comp == LE) {
    return Union{}(Complement{}(a), b);
  } else if constexpr (Comp == GT) {
    return Intersection{}(a, Complement{}(b));
  } else if constexpr (Comp == GE) {
    return Union{}(a, Complement{}(b));
  } else {
    // The rows where exactly one of `a` and `b` is true.
    auto differ =
        Intersection{}(Union{}(a, b), Complement{}(Intersection{}(a, b)));
    if constexpr (Comp == NE) {
      return differ;
    } else {
      static_assert(Comp == EQ);
      return Complement{}(std::move(differ));
    }
  }
}

// The actual comparison function for the `SingleExpressionResult`'s which are
// `AreComparable` (see above), which means that the comparison between them is
// supported and not always false.
CPP_template(Comparison Comp, typename S1, typename S2)(
    requires SingleExpressionResult<S1> && SingleExpressionResult<S2> &&
    AreComparable<S1, S2>)
ExpressionResult
    evaluateRelationalExpression(S1&& value1, S2&& value2,
                                 const EvaluationContext* context) {
  auto resultSize =
      sparqlExpression::detail::getResultSize(*context, value1, value2);
  constexpr static bool resultIsConstant =
      (isConstantResult<S1> && isConstantResult<S2>);

  // TODO<joka921> Make this simpler by factoring out the whole binary search
  // stuff.
  if constexpr (ad_utility::isSimilar<S1, Variable> && isConstantResult<S2>) {
    auto impl = [&](const auto& value2) -> std::optional<ExpressionResult> {
      return withValueId(
          value2, context, [&](Id valueId) -> std::optional<ExpressionResult> {
            if (auto column = context->getSortedColumnOrNullopt(value1);
                column.has_value()) {
              auto result =
                  evaluateWithBinarySearch<Comp>(column.value(), valueId);
              if (result.has_value()) {
                return std::move(result.value());
              }
            }
            context->cancellationHandle_->throwIfCancelled();
            return std::nullopt;
          });
    };
    std::optional<ExpressionResult> resultFromBinarySearch;
    if constexpr (ad_utility::isSimilar<S2, IdOrLocalVocabEntry>) {
      resultFromBinarySearch =
          std::visit([&impl](const auto& x) { return impl(x); }, value2);
    } else {
      resultFromBinarySearch = impl(value2);
    }
    if (resultFromBinarySearch.has_value()) {
      return std::move(resultFromBinarySearch.value());
    }
  }

  // A `SetOfIntervals` (the result of, for example, a comparison that was
  // evaluated using binary search) stores one boolean per row. Its comparison
  // with another `SetOfIntervals` or a boolean constant is computed directly
  // on the intervals.
  //
  // NOTE: A `SetOfIntervals` is never the first argument when the second
  // argument is a constant (see `AreComparable`).
  if constexpr (StoresBoolean<S1> && StoresBoolean<S2>) {
    return compareSetsOfIntervals<Comp>(value1, value2);
  } else if constexpr (ad_utility::isSimilar<S1, Id> && StoresBoolean<S2>) {
    if (value1.getDatatype() == Datatype::Bool) {
      // The constant is a set that contains either all rows or none.
      ad_utility::SetOfIntervals constant{{}, value2.size()};
      if (value1.getBool()) {
        constant =
            ad_utility::SetOfIntervals::Complement{}(std::move(constant));
      }
      return compareSetsOfIntervals<Comp>(constant, value2);
    }
  }

  // The comparison of two variables is computed in a compact representation
  // if possible, see `compareColumnsCompactly`, and otherwise row by row
  // directly on the two columns.
  if constexpr (ad_utility::isSimilar<S1, Variable> &&
                ad_utility::isSimilar<S2, Variable>) {
    auto columnA =
        sparqlExpression::detail::getIdsFromVariable(value1, context);
    auto columnB =
        sparqlExpression::detail::getIdsFromVariable(value2, context);
    auto compactResult =
        compareColumnsCompactly<Comp>(columnA, columnB, context);
    if (compactResult.has_value()) {
      return std::move(compactResult).value();
    }
    return compareColumnsAsVector<Comp>(columnA, columnB, context);
  }

  // NOTE: The result is first resized and then written via `resultIt`
  // (instead of `reserve` and `push_back`), because the `push_back` is not
  // always inlined into the loop below.
  VectorWithMemoryLimit<Id> result{context->_allocator};
  result.resize(resultSize);
  auto resultIt = result.begin();
  auto [generatorA, generatorB] =
      getGenerators(AD_FWD(value1), AD_FWD(value2), resultSize, context);
  auto itA = generatorA.begin();
  auto itB = generatorB.begin();

  for (size_t i = 0; i < resultSize; ++i) {
    auto impl = [&](const auto& x, const auto& y) {
      using X = std::decay_t<decltype(x)>;
      using Y = std::decay_t<decltype(y)>;
      if constexpr (AreIncomparable<X, Y>) {
        *resultIt = Id::makeUndefined();
      } else {
        *resultIt = toValueId(
            sparqlExpression::compareIdsOrStrings<Comp>(x, y, context));
      }
    };
    ad_utility::visitWithVariantsAndParameters(impl, *itA, *itB);
    ++itA;
    ++itB;
    ++resultIt;
    context->cancellationHandle_->throwIfCancelled();
  }

  if constexpr (resultIsConstant) {
    AD_CONTRACT_CHECK(result.size() == 1);
    return result[0];
  } else {
    return result;
  }
}

CPP_template(Comparison Comp, typename A, typename B)(
    requires AreIncomparable<A, B>)
Id evaluateRelationalExpression(const A&, const B&, const EvaluationContext*) {
  // TODO<joka921> We should probably return `undefined` here.
  if constexpr (Comp == Comparison::NE) {
    return Id::makeFromBool(true);
  } else {
    return Id::makeFromBool(false);
  }
}

// For comparisons where exactly one of the operands is a variable, the variable
// must come first.
CPP_template(Comparison Comp, typename A, typename B)(
    requires SingleExpressionResult<A> && SingleExpressionResult<B> &&
    CPP_NOT(AreComparable<A, B>) && AreComparable<B, A>)
ExpressionResult
    evaluateRelationalExpression(A&& a, B&& b,
                                 const EvaluationContext* context) {
  return evaluateRelationalExpression<getComparisonForSwappedArguments(Comp)>(
      AD_FWD(b), AD_FWD(a), context);
}

}  // namespace

// Implementation of the member functions of the `RelationalExpression` class
// using the above functions.
namespace sparqlExpression::relational {
// ____________________________________________________________________________
template <Comparison Comp>
ExpressionResult RelationalExpression<Comp>::evaluate(
    EvaluationContext* context) const {
  auto resA = children_[0]->evaluate(context);
  auto resB = children_[1]->evaluate(context);

  // `resA` and `resB` are variants, so we need `std::visit`.
  auto visitor = [context](auto a, auto b) -> ExpressionResult {
    return evaluateRelationalExpression<Comp>(std::move(a), std::move(b),
                                              context);
  };

  return std::visit(visitor, std::move(resA), std::move(resB));
}

// _____________________________________________________________________________
template <Comparison Comp>
std::string RelationalExpression<Comp>::getCacheKey(
    const VariableToColumnMap& varColMap) const {
  static_assert(std::tuple_size_v<decltype(children_)> == 2);
  return absl::StrCat(typeid(*this).name(),
                      children_[0]->getCacheKey(varColMap),
                      children_[1]->getCacheKey(varColMap));
}

// _____________________________________________________________________________
template <Comparison Comp>
ql::span<SparqlExpression::Ptr> RelationalExpression<Comp>::childrenImpl() {
  return {children_.data(), children_.size()};
}

namespace {
// Return the language of `LANG(?x) = expression` if `expression` is a literal
// with neither a language tag nor a datatype (e.g. "en"), and `std::nullopt`
// otherwise.
//
// NOTE 1: `LANG(?x)` never equals a literal with a language tag or a datatype
// (e.g. "en"@de or "en"^^<x>), so such a FILTER must not become a language
// filter on the triple of `?x`.
//
// NOTE 2: A literal with the datatype `xsd:string` (e.g. "en"^^xsd:string) is
// the same RDF term as the plain literal, and `hasDatatype()` is false for it.
std::optional<std::string> getLanguage(const SparqlExpression* expression) {
  const auto* literal =
      dynamic_cast<const StringLiteralExpression*>(expression);
  if (literal == nullptr || literal->value().hasLanguageTag() ||
      literal->value().hasDatatype()) {
    return std::nullopt;
  }
  return std::string{literal->value().getContent()};
}
}  // namespace

// _____________________________________________________________________________
template <Comparison Comp>
std::optional<SparqlExpression::LangFilterData>
RelationalExpression<Comp>::getLanguageFilterExpression() const {
  if (Comp != Comparison::EQ) {
    return std::nullopt;
  }

  // We support both directions: LANG(?x) = "en" and "en" = LANG(?x).
  auto getLangFilterData =
      [](const auto& left, const auto& right) -> std::optional<LangFilterData> {
    std::optional<Variable> optVar = getVariableFromLangExpression(left.get());
    auto language = getLanguage(right.get());
    if (!optVar.has_value() || !language.has_value()) {
      return std::nullopt;
    }
    return LangFilterData{std::move(optVar.value()),
                          {std::move(language).value()}};
  };

  const auto& child1 = children_[0];
  const auto& child2 = children_[1];

  if (auto langFilterData = getLangFilterData(child1, child2)) {
    return langFilterData;
  } else {
    return getLangFilterData(child2, child1);
  }
}

namespace {
// _____________________________________________________________________________
template <typename Children>
SparqlExpression::Estimates getEstimatesForFilterExpressionImpl(
    uint64_t inputSizeEstimate, uint64_t reductionFactor,
    const Children& children,
    const std::optional<Variable>& firstSortedVariable) {
  AD_CORRECTNESS_CHECK(children.size() >= 1);
  // Prevent division by zero.
  if (children.size() <= 1) {
    return {0, 0};
  }
  // For the binary expressions `=` `<=`, etc., we have exactly two children, so
  // the following line is a noop. For the `IN` expression we expect to have
  // more results if we have more arguments on the right side that can possibly
  // match, so we reduce the `reductionFactor`.
  reductionFactor /= children.size() - 1;
  auto sizeEstimate =
      inputSizeEstimate / std::max(reductionFactor, uint64_t{1});

  // By default, we have to linearly scan over the input and write the output.
  size_t costEstimate = inputSizeEstimate + sizeEstimate;

  // Returns true iff `left` is a variable by which the input is sorted, and
  // `right` is a constant.
  auto canBeEvaluatedWithBinarySearch =
      [&firstSortedVariable](const SparqlExpression::Ptr& left,
                             const SparqlExpression::Ptr& right) {
        auto varPtr = dynamic_cast<const VariableExpression*>(left.get());
        return varPtr && varPtr->value() == firstSortedVariable &&
               right->isConstantExpression();
      };
  // TODO<joka921> This check has to be more complex once we support proper
  // filtering on the `LocalVocab`.
  // Check iff all the pairs `(children[0], someOtherChild)` can be evaluated
  // using binary search.
  if (ql::ranges::all_of(children | ql::views::drop(1),
                         [&lhs = children.at(0),
                          &canBeEvaluatedWithBinarySearch](const auto& child) {
                           // The implementation automatically chooses the
                           // cheaper direction, so we can do the same when
                           // estimating the cost.
                           return canBeEvaluatedWithBinarySearch(lhs, child) ||
                                  canBeEvaluatedWithBinarySearch(child, lhs);
                         })) {
    // When evaluating via binary search, the only significant cost that occurs
    // is that of writing the output.
    costEstimate = sizeEstimate;
  }
  return {sizeEstimate, costEstimate};
}
}  // namespace

// _____________________________________________________________________________
template <Comparison comp>
SparqlExpression::Estimates
RelationalExpression<comp>::getEstimatesForFilterExpression(
    uint64_t inputSizeEstimate,
    const std::optional<Variable>& firstSortedVariable) const {
  uint64_t reductionFactor = 0;

  if (comp == valueIdComparators::Comparison::EQ) {
    reductionFactor = reductionFactorEquals;
  } else if (comp == valueIdComparators::Comparison::NE) {
    reductionFactor = reductionFactorNotEquals;
  } else {
    reductionFactor = reductionFactorDefault;
  }

  return getEstimatesForFilterExpressionImpl(inputSizeEstimate, reductionFactor,
                                             children_, firstSortedVariable);
}

// _____________________________________________________________________________
ExpressionResult InExpression::evaluate(
    sparqlExpression::EvaluationContext* context) const {
  auto lhs = children_.at(0)->evaluate(context);
  // `IN ()` is always false.
  ExpressionResult result{Id::makeFromBool(false)};
  bool firstChild = true;
  for (const auto& child : children_ | ql::views::drop(1)) {
    auto rhs = child->evaluate(context);
    auto evaluateEqualsExpression = [context](const auto& a,
                                              auto b) -> ExpressionResult {
      return evaluateRelationalExpression<Comparison::EQ>(a, std::move(b),
                                                          context);
    };
    auto subRes = std::visit(evaluateEqualsExpression, lhs, std::move(rhs));
    if (firstChild) {
      firstChild = false;
      result = std::move(subRes);
      continue;
    }
    // TODO We could implement early stopping for entries which are already
    // true, This could be especially beneficial if some of the `==` expressions
    // are more expensive than others. Same goes for the `logical or` and
    // `logical and` expressions.
    auto expressionForSubRes =
        std::make_unique<SingleUseExpression>(std::move(subRes));
    auto expressionForPreviousResult =
        std::make_unique<SingleUseExpression>(std::move(result));
    result = makeOrExpression(std::move(expressionForSubRes),
                              std::move(expressionForPreviousResult))
                 ->evaluate(context);
  }
  return result;
}

// _____________________________________________________________________________
// (1) the provided `SparqlExpression* child` is a direct `Variable` expression
// (e.g. `?x`), return `<Variable, false>`.
// (2) the provided `SparqlExpression* child` is an expression `YEAR` which
// refers to a `Variable` value (e.g. `YEAR(?x)`), return `<Variable, true>`.
// (3) None of the previous expression cases, return default `std::nullopt`.
// The `bool` flag is relevant later on to differentiate w.r.t. the logic that
// needs to be applied for the creation of `PrefilterExpression`.
static std::optional<std::pair<Variable, bool>> getOptVariableAndIsYear(
    const SparqlExpression* child) {
  bool isYear = false;
  if (child->isYearExpression()) {
    // The direct child is an expression YEAR();
    isYear = true;
    const auto& grandChild = child->children();
    // The expression YEAR() should by definition hold a single child.
    AD_CORRECTNESS_CHECK(grandChild.size() == 1);
    child = grandChild[0].get();
  }
  if (auto optVariable = child->getVariableOrNullopt(); optVariable) {
    // (1) isYear is false: The direct child is already a Variable (expression).
    // (2) isYear is true: The direct child is expression YEAR(). The actual
    // pre-filter reference Variable is the child of expression YEAR().
    return std::make_pair(optVariable.value(), isYear);
  }
  // No Variable for pre-filtering available.
  return std::nullopt;
}

// _____________________________________________________________________________
template <Comparison comp>
std::vector<PrefilterExprVariablePair>
RelationalExpression<comp>::getPrefilterExpressionForMetadata(
    [[maybe_unused]] const LocalVocabContext& context,
    [[maybe_unused]] bool isNegated) const {
  AD_CORRECTNESS_CHECK(children_.size() == 2);
  const SparqlExpression* child0 = children_.at(0).get();
  const SparqlExpression* child1 = children_.at(1).get();

  const auto tryGetPrefilterExprVariablePairVec =
      [&context](const SparqlExpression* child0, const SparqlExpression* child1,
                 bool reversed) -> std::vector<PrefilterExprVariablePair> {
    const auto& optVariableIsYearPair = getOptVariableAndIsYear(child0);
    if (!optVariableIsYearPair.has_value()) return {};
    const auto& [variable, prefilterDate] = optVariableIsYearPair.value();
    const auto& optReferenceValue =
        detail::getIdOrLocalVocabEntryFromLiteralExpression(child1, context);
    if (!optReferenceValue.has_value()) return {};
    return prefilterExpressions::detail::makePrefilterExpressionVec<comp>(
        optReferenceValue.value(), variable, reversed, prefilterDate);
  };
  // Option 1:
  // RelationalExpression containing a VariableExpression as the first child
  // and an IdExpression, IdExpression or IriExpression as the second child.
  // E.g. for ?x >= 10 (RelationalExpression Sparql), we obtain the following
  // pair with PrefilterExpression and Variable: <(>= 10), ?x>
  auto resVec = tryGetPrefilterExprVariablePairVec(child0, child1, false);
  if (!resVec.empty()) {
    return resVec;
  }
  // Option 2:
  // RelationalExpression containing an IdExpression, LiteralExpression or
  // IriExpression as the first child and a VariableExpression as the second
  // child. (1) 10 >= ?x (RelationalExpression Sparql), we obtain the following
  // pair with PrefilterExpression and Variable: <(<= 10), ?x>
  // (2) 10 != ?x (RelationalExpression Sparql), we obtain the following
  // pair with PrefilterExpression and Variable: <(!= 10), ?x>;
  // Option 3:
  // If no PrefilterExpressions could be constructed for this
  // RelationalExpression, just return the empty vector.
  return tryGetPrefilterExprVariablePairVec(child1, child0, true);
}

// _____________________________________________________________________________
ql::span<SparqlExpression::Ptr> InExpression::childrenImpl() {
  return children_;
}

// _____________________________________________________________________________
std::string InExpression::getCacheKey(
    const VariableToColumnMap& varColMap) const {
  std::stringstream result;
  result << "IN Expression with (";
  for (const auto& child : children_) {
    result << ' ' << child->getCacheKey(varColMap);
  }
  result << ')';
  return std::move(result).str();
}

// _____________________________________________________________________________
// Brief explanation why we ignore the argument `isNegated` here.
// (1) In the case of `isNegated = false`, the correct `IsInExpression` is
// constructed by default here, since its default parameter for `isNegated` is
// false as well.
// (2) `isNegated = true` implies that a parent node is a NOT expression (see
// `UnaryNegateExpressionImpl` in NumericUnaryExpressions.cpp). In this case,
// the `UnaryNegateExpressionImpl` will subsequently correctly negate the here
// returned `IsInExpression` by implicitly calling `->logicalComplement()` on
// it (see `NotExpression` in PrefilterExpressionIndex.h).
std::vector<PrefilterExprVariablePair>
InExpression::getPrefilterExpressionForMetadata(
    const LocalVocabContext& context, [[maybe_unused]] bool isNegated) const {
  AD_CORRECTNESS_CHECK(children_.size() >= 1);
  auto var = children_.front()->getVariableOrNullopt();
  if (!var.has_value()) {
    return {};
  }

  std::vector<prefilterExpressions::IdOrLocalVocabEntry> referenceValues;
  referenceValues.reserve(children_.size());
  for (const auto& expr : children_ | ql::ranges::views::drop(1)) {
    auto optReferenceValue =
        detail::getIdOrLocalVocabEntryFromLiteralExpression(expr.get(),
                                                            context);
    if (!optReferenceValue.has_value()) {
      return {};
    }
    referenceValues.push_back(optReferenceValue.value());
  }

  std::vector<PrefilterExprVariablePair> resPrefilter;
  resPrefilter.emplace_back(
      std::make_unique<prefilterExpressions::IsInExpression>(referenceValues),
      var.value());
  return resPrefilter;
}

// _____________________________________________________________________________
auto InExpression::getEstimatesForFilterExpression(
    uint64_t inputSizeEstimate,
    const std::optional<Variable>& firstSortedVariable) const -> Estimates {
  return getEstimatesForFilterExpressionImpl(
      inputSizeEstimate, reductionFactorEquals, children_, firstSortedVariable);
}

// _____________________________________________________________________________
std::optional<SparqlExpression::LangFilterData>
InExpression::getLanguageFilterExpression() const {
  const auto& left = children_[0];
  std::optional<Variable> optVar = getVariableFromLangExpression(left.get());
  if (!optVar.has_value() || children_.size() < 2) {
    return std::nullopt;
  }
  ad_utility::HashSet<std::string> languages;
  for (const auto& child : children_ | ql::views::drop(1)) {
    auto language = getLanguage(child.get());
    if (!language.has_value()) {
      return std::nullopt;
    }
    languages.emplace(std::move(language).value());
  }

  return LangFilterData{std::move(optVar.value()), std::move(languages)};
}

// Explicit instantiations
template class RelationalExpression<Comparison::LT>;
template class RelationalExpression<Comparison::LE>;
template class RelationalExpression<Comparison::EQ>;
template class RelationalExpression<Comparison::NE>;
template class RelationalExpression<Comparison::GT>;
template class RelationalExpression<Comparison::GE>;
}  // namespace sparqlExpression::relational

namespace sparqlExpression {

namespace {
// Return true iff `expr` is a `T`.
template <typename T>
bool isExpressionOfType(const SparqlExpression& expr) {
  return dynamic_cast<const T*>(&expr) != nullptr;
}
}  // namespace

// _____________________________________________________________________________
std::optional<valueIdComparators::Comparison> getComparison(
    const SparqlExpression& expression) {
  using enum valueIdComparators::Comparison;
  if (isExpressionOfType<LessThanExpression>(expression)) {
    return LT;
  } else if (isExpressionOfType<LessEqualExpression>(expression)) {
    return LE;
  } else if (isExpressionOfType<EqualExpression>(expression)) {
    return EQ;
  } else if (isExpressionOfType<NotEqualExpression>(expression)) {
    return NE;
  } else if (isExpressionOfType<GreaterThanExpression>(expression)) {
    return GT;
  } else if (isExpressionOfType<GreaterEqualExpression>(expression)) {
    return GE;
  }
  return std::nullopt;
}

}  // namespace sparqlExpression
