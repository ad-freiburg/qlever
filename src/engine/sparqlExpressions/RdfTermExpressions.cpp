//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures
//  Author: Hannes Baumann <baumannh@informatik.uni-freiburg.de>

#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpressionImpl.h"
#include "engine/sparqlExpressions/PrefilterExpressionIndex.h"
#include "engine/sparqlExpressions/RelationalExpressionHelpers.h"

namespace sparqlExpression {
namespace detail::rdfExpressions {

struct GetDatatypeImpl {
  IdOrLiteralOrIri operator()(OptIri input) const {
    if (!input.has_value()) {
      return Id::makeUndefined();
    } else {
      return LiteralOrIri{std::move(input.value())};
    }
  }
};

using GetDatatype = NARY<1, FV<GetDatatypeImpl, DatatypeValueGetter>>;

// Implementation of `sameTerm(term1, term2)`, see
// https://www.w3.org/TR/sparql11-query/#func-sameTerm. Return true iff `term1`
// and `term2` are the same RDF term, false otherwise, and an error (UNDEF) if
// one of them is unbound (or the result of an error). In contrast to `=`, this
// never compares the values of literals, so for example `sameTerm(1, 1.0)` is
// false and `sameTerm("NaN"^^xsd:double, "NaN"^^xsd:double)` is true, whereas
// `1 = 1.0` is true and `"NaN"^^xsd:double = "NaN"^^xsd:double` is false.
//
// NOTE: Two `Id`s are compared via `Id::operator==`, which is exactly the
// identity of the RDF terms that QLever stores:
// 1. Two words from the vocabularies (of the index, the local vocab, or an
//    encoded IRI) are equal iff their strings are byte-wise equal. In
//    particular, the comparison does not use the (looser) collation that `=`
//    uses, so `sameTerm("alpha", "Alpha")` is false.
// 2. An `Id` that directly encodes a value (`Int`, `Double`, `Bool`, `Date`,
//    `GeoPoint`) is equal to another such `Id` iff the value and the datatype
//    of the `Id`s are equal. As the lexical form and the exact datatype of such
//    a literal are not stored, literals that are folded into the same `Id`
//    are considered to be the same term, although strictly speaking they are
//    not: For example, `"1"^^xsd:integer`, `"01"^^xsd:integer`, and
//    `"1"^^xsd:int` are all stored as the `Int` 1, and `"1.0"^^xsd:decimal` and
//    `"1.0E0"^^xsd:double` are both stored as the `Double` 1.0. On the other
//    hand, `"1"^^xsd:boolean` and `"true"^^xsd:boolean` are stored differently,
//    and hence are different terms.
// 3. All `Double` NaNs are the same term (independent of the sign and the
//    payload bits, which are not part of the RDF term `"NaN"^^xsd:double`).
struct SameTermImpl {
  Id operator()(const IdOrLocalVocabEntry& term1,
                const IdOrLocalVocabEntry& term2) const {
    // NOTE: The `Id` of a `LocalVocabEntry` is only valid within the callback.
    return withValueIds(
        nullptr,
        [](Id id1, Id id2) {
          if (id1.isUndefined() || id2.isUndefined()) {
            return Id::makeUndefined();
          }
          // NOTE: The NaN check is necessary, because there are many
          // different NaN `Id`s (see `Id::isNaN`), which are all the same
          // term. The non-short-circuiting `|` and `&` avoid branches that are
          // hard to predict (measured in a microbenchmark). See `Id::isNaN`
          // for why the operands are named variables.
          const bool equal = id1 == id2;
          const bool isNaN1 = id1.isNaN();
          const bool isNaN2 = id2.isNaN();
          return Id::makeFromBool(equal | (isNaN1 & isNaN2));
        },
        term1, term2);
  }
};

// `sameTerm` with a prefilter for `sameTerm(?x, <constant>)` and
// `sameTerm(<constant>, ?x)`. The prefilter of `?x = <constant>` keeps a
// superset of the blocks that `sameTerm` needs, so it is reused.
using SameTermBase = NARY<2, FV<SameTermImpl, RdfTermValueGetter>>;
class SameTerm : public SameTermBase {
 public:
  using SameTermBase::SameTermBase;

  // ___________________________________________________________________________
  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      const LocalVocabContext& context, bool isNegated) const override {
    // The complement of the `=` prefilter drops blocks that `!sameTerm` must
    // keep, e.g. a block that only contains `1.0` for `!sameTerm(?x, 1)`, so
    // no prefilter is used, because it would be wrong.
    // TODO<RobinTF>: Implement a dedicated prefilter for `sameTerm`, which
    // can also be used for `!sameTerm`.
    if (isNegated) {
      return {};
    }
    const auto& children = this->children();
    AD_CORRECTNESS_CHECK(children.size() == 2);
    // `=` is symmetric, so the order of the children does not matter.
    auto tryGetPrefilter = [&context](const SparqlExpression* varChild,
                                      const SparqlExpression* constChild)
        -> std::vector<PrefilterExprVariablePair> {
      auto var = varChild->getVariableOrNullopt();
      if (!var.has_value()) {
        return {};
      }
      auto referenceValue =
          getIdOrLocalVocabEntryFromLiteralExpression(constChild, context);
      if (!referenceValue.has_value()) {
        return {};
      }
      // `?x = NaN` is never true, so its prefilter drops all blocks, but
      // `sameTerm(?x, NaN)` is true for a NaN `?x`, so no prefilter is used,
      // because it would be wrong.
      const auto* id = std::get_if<Id>(&referenceValue.value());
      if (id != nullptr && id->isNaN()) {
        return {};
      }
      return prefilterExpressions::detail::makePrefilterExpressionVec<
          prefilterExpressions::CompOp::EQ>(referenceValue.value(), var.value(),
                                            false);
    };
    auto result = tryGetPrefilter(children[0].get(), children[1].get());
    if (!result.empty()) {
      return result;
    }
    return tryGetPrefilter(children[1].get(), children[0].get());
  }

  // Estimate that `sameTerm` keeps one in `reductionFactor` rows, which is the
  // estimate for `=` (see `RelationalExpressions.cpp`), so that the query
  // planner applies a `FILTER` with `sameTerm` as early as one with `=`. The
  // cost is that of reading all rows and writing the kept ones.
  Estimates getEstimatesForFilterExpression(
      uint64_t inputSizeEstimate,
      const std::optional<Variable>&) const override {
    static constexpr uint64_t reductionFactor = 1000;
    uint64_t sizeEstimate = inputSizeEstimate / reductionFactor;
    return {sizeEstimate, inputSizeEstimate + sizeEstimate};
  }
};

}  //  namespace detail::rdfExpressions

using namespace detail::rdfExpressions;
using Expr = SparqlExpression::Ptr;

// _____________________________________________________________________________
Expr makeDatatypeExpression(Expr child) {
  return std::make_unique<GetDatatype>(std::move(child));
}

// _____________________________________________________________________________
Expr makeSameTermExpression(Expr child1, Expr child2) {
  return std::make_unique<SameTerm>(std::move(child1), std::move(child2));
}

// _____________________________________________________________________________
std::optional<std::pair<Variable, Variable>> getVariablesFromSameTermExpression(
    const SparqlExpression* expression) {
  const auto* sameTerm = dynamic_cast<const SameTerm*>(expression);
  if (sameTerm == nullptr) {
    return std::nullopt;
  }
  auto children = sameTerm->children();
  AD_CORRECTNESS_CHECK(children.size() == 2);
  auto left = children[0]->getVariableOrNullopt();
  auto right = children[1]->getVariableOrNullopt();
  if (!left.has_value() || !right.has_value()) {
    return std::nullopt;
  }
  return std::pair{std::move(left.value()), std::move(right.value())};
}

}  // namespace sparqlExpression
