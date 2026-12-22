//   Copyright 2025, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@cs.uni-freiburg.de>

#include "engine/sparqlExpressions/BlankNodeExpression.h"

#include <absl/strings/str_cat.h>

#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "util/ChunkedForLoop.h"

namespace sparqlExpression {

namespace detail {

// Return the label of `BNODE(label)` if `value` is a valid label, which is the
// case iff it is a simple literal (or equivalently an `xsd:string`). Otherwise,
// `BNODE` is undefined.
template <typename T>
std::optional<std::string> getLabel(T&& value,
                                    const EvaluationContext* context) {
  auto literal = LiteralValueGetterWithoutStrFunction{}(AD_FWD(value), context);
  if (!literal.has_value() || !literal.value().isPlain()) {
    return std::nullopt;
  }
  return std::string{literal.value().getContent()};
}

// Common base class of `BNODE()` and `BNODE(label)`, which both create actual
// blank nodes that are distinct from all the blank nodes of the dataset.
class BlankNodeExpressionBase : public SparqlExpression {
  // Counter that is incremented for each cache key to ensure its uniqueness.
  mutable std::atomic_uint64_t cacheBreaker_ = 0;

 public:
  // ___________________________________________________________________________
  std::string getCacheKey(const VariableToColumnMap& map) const final {
    std::string key = "#BlankNode#";
    for (const auto& child : children()) {
      absl::StrAppend(&key, child->getCacheKey(map), "_");
    }
    // `BNODE` is not deterministic, so its result must never be reused.
    absl::StrAppend(&key, cacheBreaker_++);
    return key;
  }

  // ___________________________________________________________________________
  bool isDeterministic() const final { return false; }

 protected:
  // Return the results of `getResult(i)` for each row `i` of the evaluation.
  template <typename GetResult>
  static VectorWithMemoryLimit<Id> evaluateRowWise(EvaluationContext* context,
                                                   const GetResult& getResult) {
    VectorWithMemoryLimit<Id> result{context->_allocator};
    const size_t numElements = context->size();
    result.reserve(numElements);
    ad_utility::chunkedForLoop<1000>(
        0, numElements,
        [&result, &getResult](size_t i) { result.push_back(getResult(i)); },
        [context]() { context->cancellationHandle_->throwIfCancelled(); });
    return result;
  }

  // Return a new blank node that is distinct from all other blank nodes.
  static Id makeNewBlankNode(EvaluationContext* context) {
    return Id::makeFromBlankNodeIndex(context->_localVocab.getBlankNodeIndex(
        context->_qec.getIndex().getBlankNodeManager()));
  }
};

// SparqlExpression representing the term "BNODE()", which creates a new blank
// node on each call.
class BlankNodeExpression final : public BlankNodeExpressionBase {
 public:
  // ___________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext* context) const override {
    // As part of a GROUP BY (and outside of an aggregate) we only return a
    // single (constant) blank node per group. Inside an aggregate we must still
    // produce one blank node per row, so that e.g. `COUNT(BNODE())` counts the
    // number of rows in the group.
    if (evaluatesSingleGroup(context)) {
      return makeNewBlankNode(context);
    }
    return evaluateRowWise(
        context, [context](size_t) { return makeNewBlankNode(context); });
  }

  // ___________________________________________________________________________
  bool isResultAlwaysDefined(const VariableToColumnMap&) const override {
    return true;
  }

 private:
  ql::span<Ptr> childrenImpl() override { return {}; }
};

// SparqlExpression representing the term "BNODE(label)", which creates actual
// blank nodes that are distinct from all the blank nodes of the dataset.
// `BNODE(label)` has to return "distinct blank nodes for different simple
// literals, and the same blank node for calls with the same simple literal
// within expressions for one solution mapping" (SPARQL 1.1, sec. 17.4.2.9). The
// scope of "one solution mapping" is not precisely defined by the standard, see
// https://github.com/w3c/sparql-query/issues/292. We consider the calls in the
// following places to be evaluated for the same solution mapping:
//
// 1. Within a single expression (e.g. `FILTER(BNODE("a") = BNODE("a"))`).
// 2. Within consecutive `BIND`s of the same group graph pattern (only
//    separated by `FILTER`s, which are applied to the complete group anyway),
//    which includes the expressions of the `SELECT` clause (they become
//    `BIND`s at the end of the `WHERE` clause), as required by the test
//    `bnode01` of the W3C test suite. In the SPARQL algebra, these are directly
//    nested `Extend` operations.
// 3. Within the `SELECT` clause of a query with `GROUP BY` (the same solution
//    is a group outside of an aggregate, and an input row inside of one).
//
// All other calls (e.g. two `BIND`s that are separated by a triple, which
// is a join in the SPARQL algebra, or calls in different subqueries) return
// different blank nodes.
//
// Cases 1 and 3 are implemented by sharing the blank nodes via the
// `EvaluationContext`. For case 2, the parser inserts a
// `BIND(BNODE() AS ?token)` before the first `BIND` with `BNODE(label)`, so
// that each solution has a unique solution token, and each `BNODE(label)`
// receives that token as an additional child. The blank node for a pair of a
// token and a label is then stored in the `LocalVocab` (see
// `LocalVocab::getOrCreateLabeledBlankNode`), from where the later `BIND`s can
// find it.
//
// NOTE: The parser only does these things if there actually are several calls
// of `BNODE(label)` that can share a blank node. All other calls simply create
// a new blank node like `BNODE()`. For details see
// `GraphPattern::shareLabeledBlankNodes`.
class LabeledBlankNodeExpression final : public BlankNodeExpressionBase {
  // The first child is the label, and the optional second child is the
  // variable with the solution token (see above).
  std::vector<Ptr> children_;
  // True iff blank nodes have to be shared with other calls of `BNODE(label)`
  // via the `EvaluationContext` (see above).
  bool shareWithinEvaluation_ = false;

 public:
  // ___________________________________________________________________________
  explicit LabeledBlankNodeExpression(Ptr label) {
    children_.push_back(std::move(label));
  }

  // See the comment at the beginning of this class for the following two
  // functions.
  void shareWithinEvaluation() { shareWithinEvaluation_ = true; }
  void setSolutionToken(const Variable& solutionToken) {
    // Keep the label (the first child), and replace the token of a previous
    // call (`GraphPattern::shareLabeledBlankNodes` can be called several times
    // for the same `BIND`, and then sets the same token again).
    children_.resize(1);
    children_.push_back(std::make_unique<VariableExpression>(solutionToken));
  }

  // __________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext* context) const override {
    auto solutionTokens = getSolutionTokens(context);
    // Outside of an aggregate, the rows of a GROUP BY are groups.
    bool isGroup = worksOnAggregatedData(context);
    auto getBlankNodeForRow = [this, context, &solutionTokens, isGroup](
                                  size_t i, std::string_view label) {
      std::optional<Id> solutionToken;
      if (solutionTokens.has_value()) {
        solutionToken = Id{solutionTokens.value()[i]};
      }
      return getBlankNode(context, solutionToken, context->_beginIndex + i,
                          isGroup, label);
    };
    return std::visit(
        [context, &getBlankNodeForRow,
         this](auto&& labels) -> ExpressionResult {
          using LabelT = std::decay_t<decltype(labels)>;
          if constexpr (isConstantResult<LabelT>) {
            // An invalid constant label leads to a single undefined value.
            auto label = getLabel(AD_FWD(labels), context);
            if (!label.has_value()) {
              return Id::makeUndefined();
            }
            // As part of a GROUP BY (and outside of an aggregate) the label is
            // constant within the group, so we only produce a single
            // (constant) blank node.
            if (evaluatesSingleGroup(context)) {
              return getBlankNodeForRow(0, label.value());
            }
            // The common case of several rows with a constant label (e.g.
            // `BNODE("a")`).
            return evaluateRowWise(
                context, [&getBlankNodeForRow, &label](size_t i) {
                  return getBlankNodeForRow(i, label.value());
                });
          } else {
            auto generator =
                detail::makeGenerator(AD_FWD(labels), context->size(), context);
            auto it = generator.begin();
            return evaluateRowWise(context, [context, &getBlankNodeForRow,
                                             &it](size_t i) {
              // Named, because `*it` is a prvalue for a split column (see
              // `resultGeneratorImpl`) and moving a prvalue prevents copy
              // elision.
              decltype(auto) input = *it;
              auto label = getLabel(std::move(input), context);
              ++it;
              return label.has_value() ? getBlankNodeForRow(i, label.value())
                                       : Id::makeUndefined();
            });
          }
        },
        children_.at(0)->evaluate(context));
  }

 private:
  ql::span<Ptr> childrenImpl() override { return children_; }

  // Return the solution tokens of the rows of the `context`, or `std::nullopt`
  // if this expression has no solution token.
  std::optional<ConstIdColumnRef> getSolutionTokens(
      const EvaluationContext* context) const {
    if (children_.size() < 2) {
      return std::nullopt;
    }
    // The solution token is a variable that is bound by a
    // `BIND(BNODE() AS ?token)` (see above), so it is a column of the input.
    auto token = children_.at(1)->getVariableOrNullopt();
    AD_CORRECTNESS_CHECK(token.has_value());
    return detail::getIdsFromVariable(token.value(), context);
  }

  // Return the blank node for `label` in the solution with the given
  // `solutionToken` (if present), or else in the given `row` of the evaluation
  // (`isGroup` is true iff the row is a group of a GROUP BY, see
  // `EvaluationContext::labeledBlankNodesPerGroup_`).
  Id getBlankNode(EvaluationContext* context, std::optional<Id> solutionToken,
                  size_t row, bool isGroup, std::string_view label) const {
    if (solutionToken.has_value()) {
      // The solution token is bound by `BIND(BNODE() AS ?token)`. It is unique
      // per solution, so this also shares the blank nodes within this
      // evaluation, and `shareWithinEvaluation_` is irrelevant.
      AD_CORRECTNESS_CHECK(!solutionToken.value().isUndefined());
      return context->_localVocab.getOrCreateLabeledBlankNode(
          context->_qec.getIndex().getBlankNodeManager(), solutionToken.value(),
          label);
    }
    if (!shareWithinEvaluation_) {
      return makeNewBlankNode(context);
    }
    auto& blankNodes = isGroup ? context->labeledBlankNodesPerGroup_
                               : context->labeledBlankNodesPerRow_;
    return blankNodes.getOrCreate(
        row, label, [context]() { return makeNewBlankNode(context); });
  }
};

// Call `function` for each `BNODE(label)` in the tree of `expression`.
template <typename Function>
void forEachLabeledBlankNodeExpression(SparqlExpression& expression,
                                       const Function& function) {
  if (auto* blankNode =
          dynamic_cast<LabeledBlankNodeExpression*>(&expression)) {
    function(*blankNode);
  }
  for (auto& child : expression.children()) {
    forEachLabeledBlankNodeExpression(*child, function);
  }
}
}  // namespace detail

SparqlExpression::Ptr makeBlankNodeExpression(SparqlExpression::Ptr child) {
  return std::make_unique<detail::LabeledBlankNodeExpression>(std::move(child));
}
SparqlExpression::Ptr makeUniqueBlankNodeExpression() {
  return std::make_unique<detail::BlankNodeExpression>();
}

// _____________________________________________________________________________
bool isBlankNodeExpressionWithoutArgument(const SparqlExpression& expression) {
  return dynamic_cast<const detail::BlankNodeExpression*>(&expression) !=
         nullptr;
}

// _____________________________________________________________________________
size_t countLabeledBlankNodeExpressions(SparqlExpression& expression) {
  size_t count = 0;
  detail::forEachLabeledBlankNodeExpression(expression,
                                            [&count](auto&) { ++count; });
  return count;
}

// _____________________________________________________________________________
void shareLabeledBlankNodesWithinEvaluation(SparqlExpression& expression) {
  detail::forEachLabeledBlankNodeExpression(
      expression, [](auto& blankNode) { blankNode.shareWithinEvaluation(); });
}

// _____________________________________________________________________________
void shareLabeledBlankNodesViaSolutionToken(SparqlExpression& expression,
                                            const Variable& solutionToken) {
  detail::forEachLabeledBlankNodeExpression(
      expression, [&solutionToken](auto& blankNode) {
        blankNode.setSolutionToken(solutionToken);
      });
}
}  // namespace sparqlExpression
