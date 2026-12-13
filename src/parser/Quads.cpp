// Copyright 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Author: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#include "parser/Quads.h"

#include "parser/UpdateClause.h"

// Transform the triples and sets the graph on all triples.
static qlm::vector<SparqlTripleSimpleWithGraph> transformTriplesTemplate(
    ad_utility::sparql_types::Triples triples,
    const SparqlTripleSimpleWithGraph::Graph& graph,
    BlankNodeAdder& blankNodeAdder, const qlever::Allocator<Id>& allocator) {
  auto toTc = [&blankNodeAdder](const GraphTerm& t) -> TripleComponent {
    if (auto blank = std::get_if<BlankNode>(&t)) {
      return blankNodeAdder.getBlankNodeIndex(blank->toSparql());
    } else {
      return t.toTripleComponent();
    }
  };
  auto convertTriple = [&graph, &toTc](const std::array<GraphTerm, 3>& triple)
      -> SparqlTripleSimpleWithGraph {
    return {toTc(triple[0]), toTc(triple[1]), toTc(triple[2]), graph};
  };

  return ad_utility::transform(triples, convertTriple, allocator);
}

// Re-wraps the value into a variant `T` which has additional values.
template <typename T>
static T expandVariant(const ad_utility::sparql_types::VarOrIri& graph) {
  return std::visit([](const auto& graph) -> T { return graph; }, graph);
}

// ____________________________________________________________________________________
updateClause::GraphUpdate::Triples Quads::toTriplesWithGraph(
    const SparqlTripleSimpleWithGraph::Graph& defaultGraph,
    BlankNodeAdder& blankNodeAdder,
    const qlever::Allocator<Id>& allocator) const {
  qlm::vector<SparqlTripleSimpleWithGraph> quads{allocator};
  size_t numTriplesInGraphs = std::accumulate(
      graphTriples_.begin(), graphTriples_.end(), 0,
      [](size_t acc, const GraphBlock& block) {
        return acc + std::get<ad_utility::sparql_types::Triples>(block).size();
      });
  quads.reserve(numTriplesInGraphs + freeTriples_.size());
  ad_utility::appendVector(quads,
                           transformTriplesTemplate(freeTriples_, defaultGraph,
                                                    blankNodeAdder, allocator));
  for (const auto& [graph, triples] : graphTriples_) {
    ad_utility::appendVector(
        quads,
        transformTriplesTemplate(
            triples, expandVariant<SparqlTripleSimpleWithGraph::Graph>(graph),
            blankNodeAdder, allocator));
  }
  return {std::move(quads), blankNodeAdder.localVocab_.clone()};
}

// ____________________________________________________________________________________
qlm::vector<parsedQuery::GraphPatternOperation> Quads::toGraphPatternOperations(
    const qlever::Allocator<Id>& allocator) const {
  auto toSparqlTriple = [](const std::array<GraphTerm, 3>& triple) {
    return SparqlTriple::fromSimple(SparqlTripleSimple(
        triple[0].toTripleComponent(), triple[1].toTripleComponent(),
        triple[2].toTripleComponent()));
  };

  using namespace parsedQuery;
  qlm::vector<GraphPatternOperation> operations{allocator};
  operations.emplace_back(BasicGraphPattern{
      ad_utility::transform(freeTriples_, toSparqlTriple, allocator)});

  for (const auto& [graph, triples] : graphTriples_) {
    // We need a `GroupGraphPattern` where the graph is set. This contains the
    // triples inside another `GraphPattern`.
    GraphPattern tripleSubPattern{allocator};
    tripleSubPattern._graphPatterns.emplace_back(BasicGraphPattern{
        ad_utility::transform(triples, toSparqlTriple, allocator)});
    operations.emplace_back(std::visit(
        [&tripleSubPattern](auto graphValue) mutable {
          if constexpr (ad_utility::isSimilar<decltype(graphValue), Variable>) {
            // This creates a group graph pattern with a graph variable like
            // `GRAPH ?g { ?s ?p ?o }` which normally would exclude the default
            // graph. But as we have a CLEAR ALL, we need to also consider the
            // default graph, hence we have to overwrite the
            // GraphVariableBehavior.
            return GroupGraphPattern{
                std::move(tripleSubPattern), std::move(graphValue),
                GroupGraphPattern::GraphVariableBehaviour::ALL};
          } else {
            return GroupGraphPattern{std::move(tripleSubPattern),
                                     std::move(graphValue)};
          }
        },
        graph));
  }
  return operations;
}

// ____________________________________________________________________________________
void Quads::replaceBlankNodesByVariables(
    absl::FunctionRef<Variable(const BlankNode&)> toVariable) {
  auto replaceInTriples =
      [&toVariable](ad_utility::sparql_types::Triples& triples) {
        for (auto& triple : triples) {
          for (GraphTerm& term : triple) {
            if (const auto* blankNode = std::get_if<BlankNode>(&term)) {
              term = toVariable(*blankNode);
            }
          }
        }
      };
  replaceInTriples(freeTriples_);
  for (auto& [graph, triples] : graphTriples_) {
    replaceInTriples(triples);
  }
}

// ____________________________________________________________________________________
void Quads::forAllVariables(absl::FunctionRef<void(const Variable&)> f) {
  auto visitGraphTerm = [&f](const GraphTerm& t) {
    if (std::holds_alternative<Variable>(t)) {
      f(std::get<Variable>(t));
    }
  };
  auto visitTriple = [&visitGraphTerm](const std::array<GraphTerm, 3>& triple) {
    const auto& [s, p, o] = triple;
    visitGraphTerm(s);
    visitGraphTerm(p);
    visitGraphTerm(o);
  };
  auto visitGraphBlock = [&visitTriple, &f](const GraphBlock& block) {
    const auto& [graph, triples] = block;
    if (std::holds_alternative<Variable>(graph)) {
      f(std::get<Variable>(graph));
    }
    ql::ranges::for_each(triples, visitTriple);
  };
  ql::ranges::for_each(graphTriples_, visitGraphBlock);
  ql::ranges::for_each(freeTriples_, visitTriple);
}
