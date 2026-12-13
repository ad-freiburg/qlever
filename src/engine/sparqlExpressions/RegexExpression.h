// Copyright 2022 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_REGEXEXPRESSION_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_REGEXEXPRESSION_H

#include <gtest/gtest_prod.h>
#include <re2/re2.h>

#include <string>

#include "engine/sparqlExpressions/SparqlExpression.h"

namespace sparqlExpression {

namespace detail {
// Check if `regex` is a prefix regex which means that it starts with `^` and
// contains no other "special" regex characters like `*` or `.`. If this check
// succeeds, the prefix is returned without the leading `^` and with all
// escaping undone. Else, `std::nullopt` is returned.
std::optional<std::string> getPrefixRegex(std::string regex);
}  // namespace detail

// Make a standard SPARQL `REGEX` expression. If there are no flags and the
// regex is a simple prefix regex like `^prefix` on a plain variable (optionally
// wrapped in `STR()`), the result is a `PrefixMatchExpression`, which performs
// a range search in the vocabulary. Otherwise, the result evaluates the actual
// regex (using Google's RE2 library).
SparqlExpression::Ptr makeRegexExpression(SparqlExpression::Ptr string,
                                          SparqlExpression::Ptr regex,
                                          SparqlExpression::Ptr flags);
}  // namespace sparqlExpression

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_REGEXEXPRESSION_H
