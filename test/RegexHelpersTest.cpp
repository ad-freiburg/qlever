// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "./util/GTestHelpers.h"
#include "engine/sparqlExpressions/RegexHelpers.h"

using sparqlExpression::detail::ensureIsValidRegex;
using sparqlExpression::detail::ensureIsValidRegexFlags;
using sparqlExpression::detail::mergeFlagsIntoRegex;
using sparqlExpression::detail::supportedRegexFlags;
using ::testing::AllOf;
using ::testing::Eq;
using ::testing::HasSubstr;
using ::testing::Optional;

namespace {

// Test `mergeFlagsIntoRegex`.
TEST(RegexHelpers, mergeFlagsIntoRegex) {
  // Without flags the regex is unchanged, so that the common case does not pay
  // for a wrapping group.
  EXPECT_THAT(mergeFlagsIntoRegex("^abc", ""), Optional(Eq("^abc")));
  EXPECT_THAT(mergeFlagsIntoRegex("^abc", "i"), Optional(Eq("(?i:^abc)")));
  EXPECT_THAT(mergeFlagsIntoRegex("^abc", "imsU"),
              Optional(Eq("(?imsU:^abc)")));
  // Unsupported flags are rejected. Note that the regex itself is not checked
  // here, it is only wrapped.
  EXPECT_EQ(std::nullopt, mergeFlagsIntoRegex("^abc", "x"));
  EXPECT_EQ(std::nullopt, mergeFlagsIntoRegex("^abc", "iI"));
  EXPECT_THAT(mergeFlagsIntoRegex("(invalid", "i"),
              Optional(Eq("(?i:(invalid)")));
}

// Test that `ensureIsValidRegexFlags` accepts exactly the flags that
// `mergeFlagsIntoRegex` accepts (they share the check), but reports an
// unsupported flag as an error instead of `std::nullopt`.
TEST(RegexHelpers, ensureIsValidRegexFlags) {
  EXPECT_NO_THROW(ensureIsValidRegexFlags(""));
  EXPECT_NO_THROW(ensureIsValidRegexFlags(supportedRegexFlags));
  // The message names the offending flag and lists the supported ones, which it
  // derives from `supportedRegexFlags`.
  AD_EXPECT_THROW_WITH_MESSAGE(
      ensureIsValidRegexFlags("iIm"),
      AllOf(HasSubstr("Invalid regex flag 'I' found in \"iIm\""),
            HasSubstr("The only supported flags are 'i', 'm', 's', 'U', and "
                      "any combination of them")));
}

// Test `ensureIsValidRegex`.
TEST(RegexHelpers, ensureIsValidRegex) {
  EXPECT_NO_THROW(ensureIsValidRegex("^abc[def]"));
  AD_EXPECT_THROW_WITH_MESSAGE(
      ensureIsValidRegex("(open"),
      AllOf(HasSubstr("The regex \"(open\" is not supported by QLever"),
            HasSubstr("the error from RE2 is: missing ): (open")));
}

}  // namespace
