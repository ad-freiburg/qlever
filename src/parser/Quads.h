// Copyright 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Author: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#pragma once

#include <absl/functional/function_ref.h>

#include <vector>

#include "backports/three_way_comparison.h"
#include "global/Id.h"
#include "index/LocalVocab.h"
#include "parser/BlankNodeAdder.h"
#include "parser/GraphPatternOperation.h"
#include "parser/SparqlTriple.h"
#include "parser/UpdateTriples.h"
#include "parser/data/Types.h"
#include "util/Allocator.h"
#include "util/ContainersWithAllocator.h"

// A class for the intermediate parsing results of `quads`. Provides utilities
// for converting the quads into the required formats. The Quads/Triples can be
// used as `vector<GraphPatternOperation>` (Query Body in `DELETE WHERE`) or
// `vector<SparqlTripleSimpleWithGraph>` (Quad Template in many Update
// Operations).
struct Quads {
  // A single block of triples wrapped in a `GRAPH ... { ... }`. Corresponds to
  // the `quadsNotTriples` grammar rule.
  using GraphBlock = std::tuple<ad_utility::sparql_types::VarOrIri,
                                ad_utility::sparql_types::Triples>;

  // Free triples are outside a `GRAPH ...` clause.
  ad_utility::sparql_types::Triples freeTriples_{};
  // Graph triples are inside a `GRAPH ...` clause.
  std::vector<GraphBlock> graphTriples_{};

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(Quads, freeTriples_,
                                              graphTriples_)

  // Run the function for all variables in the quads. The function may be called
  // twice for the same variable.
  void forAllVariables(absl::FunctionRef<void(const Variable&)> f);

  // Replace each blank node in the quads by the variable that `toVariable`
  // returns for it.
  void replaceBlankNodesByVariables(
      absl::FunctionRef<Variable(const BlankNode&)> toVariable);

  // Return the quads in a format for use as an update template.
  // The `defaultGraph` is used for the `freeTriples_`. It for example is set
  // when using a `WITH` clause. It can also be `std::monostate{}`, in which
  // case the global default graph will be used later on. The `allocator` is
  // used for the triples of the result.
  updateClause::UpdateTriples toTriplesWithGraph(
      const SparqlTripleSimpleWithGraph::Graph& defaultGraph,
      BlankNodeAdder& blankNodeAdder,
      const qlever::Allocator<Id>& allocator) const;
  // Return the quads in a format for use in a GraphPattern. The `allocator` is
  // used for the containers of the result.
  qlm::vector<parsedQuery::GraphPatternOperation> toGraphPatternOperations(
      const qlever::Allocator<Id>& allocator) const;
};
