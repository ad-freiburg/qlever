//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures
//  Author: Hannes Baumann <baumannh@informatik.uni-freiburg.de>

#include "engine/sparqlExpressions/NaryExpressionImpl.h"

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

// Implementation of `makeSameIdExpression`, see there.
struct SameIdImpl {
  Id operator()(Id id1, Id id2) const {
    if (id1.isUndefined() || id2.isUndefined()) {
      return Id::makeUndefined();
    }
    return Id::makeFromBool(id1 == id2);
  }
};

using SameId = NARY<2, FV<SameIdImpl, SameIdValueGetter>>;

}  //  namespace detail::rdfExpressions

using namespace detail::rdfExpressions;
using Expr = SparqlExpression::Ptr;

Expr makeDatatypeExpression(Expr child) {
  return std::make_unique<GetDatatype>(std::move(child));
}

Expr makeSameIdExpression(Expr child1, Expr child2) {
  return std::make_unique<SameId>(std::move(child1), std::move(child2));
}

}  // namespace sparqlExpression
