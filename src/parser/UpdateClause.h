//  Copyright 2024, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Julian Mundhahs (mundhahj@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_PARSER_UPDATECLAUSE_H
#define QLEVER_SRC_PARSER_UPDATECLAUSE_H

#include "global/Id.h"
#include "parser/SelectClause.h"
#include "parser/SparqlTriple.h"
#include "parser/UpdateTriples.h"
#include "parser/data/GraphRef.h"
#include "parser/data/Types.h"
#include "rdfTypes/Iri.h"
#include "util/Allocator.h"

namespace updateClause {
// A Graph Update is an Update operation that inserts or deletes some triples.
// These triples can contain variables that are bound the result of the
// ParsedQueries GraphPattern. All Updates are realised with it.
struct GraphUpdate {
  using Triples = updateClause::UpdateTriples;
  Triples toInsert_;
  Triples toDelete_;

  // Create a `GraphUpdate` that inserts and deletes nothing. The `allocator` is
  // used for the triples.
  explicit GraphUpdate(const qlever::Allocator<Id>& allocator)
      : toInsert_{allocator}, toDelete_{allocator} {}
  GraphUpdate(Triples toInsert, Triples toDelete)
      : toInsert_{std::move(toInsert)}, toDelete_{std::move(toDelete)} {}
};

// An `ASSERT [NOT] EXISTS { ... } [MESSAGE ...]` operation, which changes
// nothing, but lets the whole update request fail if the assertion does not
// hold. The graph pattern of the `ParsedQuery` is such that it has a solution
// if and only if the assertion is violated.
struct Assertion {
  // The variable that the `MESSAGE` expression is bound to in each solution of
  // the graph pattern, `std::nullopt` if there is no `MESSAGE`.
  std::optional<Variable> messageVariable_;
};
}  // namespace updateClause

namespace parsedQuery {
struct UpdateClause : ClauseBase {
  updateClause::GraphUpdate op_;
  // Engaged if and only if the operation is an `ASSERT`, in which case `op_`
  // inserts and deletes nothing.
  std::optional<updateClause::Assertion> assertion_;

  explicit UpdateClause(const qlever::Allocator<Id>& allocator)
      : ClauseBase{allocator}, op_{allocator} {}
  UpdateClause(const qlever::Allocator<Id>& allocator,
               updateClause::GraphUpdate op)
      : ClauseBase{allocator}, op_{std::move(op)} {}
};
}  // namespace parsedQuery

#endif  // QLEVER_SRC_PARSER_UPDATECLAUSE_H
