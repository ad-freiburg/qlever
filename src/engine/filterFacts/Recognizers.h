// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_FILTERFACTS_RECOGNIZERS_H
#define QLEVER_SRC_ENGINE_FILTERFACTS_RECOGNIZERS_H

#include <optional>

#include "engine/filterFacts/Canonicalizer.h"

// The recognition of typed facts in the canonical conjuncts of a FILTER (see
// `Canonicalizer.h`). A fact holds iff its conjunct holds (up to the rounding
// of the conversion of units, see `canonicalize`), so a rewrite of the query
// may replace the conjunct by an operation that implements the fact.
namespace filterFacts {

// The `distance_` (between two different operands, at least one of them a
// variable) is at most `maxMeters_`.
struct DistanceBound {
  Distance distance_;
  double maxMeters_;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(DistanceBound, distance_, maxMeters_)
};

// Recognize `distance(a, b) <= c` and `distance(a, b) < c` for a finite number
// `c` and a maximum distance that is not negative. For `<`, the maximum
// distance is the largest `double` below `c` (because a `SpatialJoin` includes
// the pairs at exactly its maximum distance).
std::optional<DistanceBound> recognizeDistanceBound(const Conjunct& conjunct);

// Recognize `?x < c`, `?x <= c`, `?x = c`, `?x >= c` and `?x > c` for a number
// `c`, each of which bounds `?x` to a single range of numbers.
//
// NOTE: In SPARQL, such a comparison is false if `?x` is not a number (a type
// error), so the bound only describes a variable whose values are numbers,
// like the values of a raster band.
std::optional<VariableComparison> recognizeVariableBound(
    const Conjunct& conjunct);

// Recognize every condition on the numbers of one variable as a
// `VariableComparisonDisjunction`: a single comparison `?x > c` as `{?x > c}`,
// `?x != c` as the negation of `{?x = c}`, and a disjunction as it is. The NOTE
// of `recognizeVariableBound` applies here as well.
std::optional<VariableComparisonDisjunction>
recognizeVariableComparisonDisjunction(const Conjunct& conjunct);

}  // namespace filterFacts

#endif  // QLEVER_SRC_ENGINE_FILTERFACTS_RECOGNIZERS_H
