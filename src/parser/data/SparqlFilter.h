// Copyright 2015, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)
// Author: Florian Kramer (flo.kramer@arcor.de)

#ifndef QLEVER_SRC_PARSER_DATA_SPARQLFILTER_H
#define QLEVER_SRC_PARSER_DATA_SPARQLFILTER_H

#include <string>

#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"

class SparqlFilter {
 public:
  [[nodiscard]] std::string asString() const;

  sparqlExpression::SparqlExpressionPimpl expression_;
  // If true, this FILTER is only used for a rewrite (e.g. to a `SpatialJoin`)
  // and never applied itself. It is equivalent to the FILTER directly before it
  // in its group, but without the definitions of the group (see
  // `rewriteFiltersWithFacts`), and the rewrite replaces both.
  //
  // NOTE: Applying it in addition to that FILTER would be correct, but may
  // compute the same value twice (e.g. a distance that the FILTER takes from a
  // `BIND`).
  bool isOnlyForRewrite_ = false;
  // TODO<joka921> This comparison is only used for the unit tests, maybe it
  // should be defined there, because it is only approximate.
  bool operator==(const SparqlFilter& other) const {
    return expression_.getDescriptor() == other.expression_.getDescriptor();
  }
};

#endif  // QLEVER_SRC_PARSER_DATA_SPARQLFILTER_H
