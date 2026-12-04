// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_REGEXHELPERS_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_REGEXHELPERS_H

#include <optional>
#include <string>
#include <string_view>

namespace sparqlExpression::detail {

// The regex flags that QLever supports as the third argument of `REGEX` and the
// fourth argument of `REPLACE` (see section 17.4.3.14 of the SPARQL standard).
inline constexpr std::string_view supportedRegexFlags = "imsU";

// Merge the `flags` into the `regex`, such that RE2 applies them when
// evaluating the result (RE2 has no separate notion of flags, they are part of
// the regex). Return `std::nullopt` if `flags` contains a character that is not
// one of the `supportedRegexFlags`.
//
// NOTE 1: The `regex` is taken by value, so that the case of empty `flags`
// (where it is returned unchanged) needs no copy.
//
// NOTE 2: This is the counterpart of `ensureIsValidRegexFlags` below for the
// case where the flags are only known during the evaluation of a query, where
// an unsupported flag has to yield `UNDEF` instead of an error. Both use the
// same check.
std::optional<std::string> mergeFlagsIntoRegex(std::string regex,
                                               std::string_view flags);

// Throw a `std::runtime_error` if `flags` contains a character that is not one
// of the `supportedRegexFlags` (see `mergeFlagsIntoRegex` above for the variant
// that reports this via `std::nullopt`).
void ensureIsValidRegexFlags(std::string_view flags);

// Throw a `std::runtime_error` if `regex` is not a regex that is supported by
// RE2, with the error message that RE2 reports for it.
void ensureIsValidRegex(std::string_view regex);

}  // namespace sparqlExpression::detail

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_REGEXHELPERS_H
