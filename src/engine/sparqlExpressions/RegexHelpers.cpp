// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/RegexHelpers.h"

#include <absl/strings/str_cat.h>
#include <re2/re2.h>

#include <cstddef>
#include <optional>
#include <stdexcept>

#include "backports/algorithm.h"
#include "util/StringUtils.h"

namespace sparqlExpression::detail {

namespace {
// Return the first character of `flags` that is not one of the
// `supportedRegexFlags`, or `std::nullopt` if all of them are supported. Shared
// by `mergeFlagsIntoRegex` and `ensureIsValidRegexFlags`, which only differ in
// how they report an unsupported flag.
std::optional<char> findFirstUnsupportedFlag(std::string_view flags) {
  size_t position = flags.find_first_not_of(supportedRegexFlags);
  if (position == std::string_view::npos) {
    return std::nullopt;
  }
  return flags[position];
}

}  // namespace

// _____________________________________________________________________________
std::optional<std::string> mergeFlagsIntoRegex(std::string regex,
                                               std::string_view flags) {
  if (findFirstUnsupportedFlag(flags).has_value()) {
    return std::nullopt;
  }
  if (flags.empty()) {
    return regex;
  }
  // In Google RE2 the flags are directly part of the regex.
  return absl::StrCat("(?", flags, ":", regex, ")");
}

// _____________________________________________________________________________
void ensureIsValidRegexFlags(std::string_view flags) {
  auto unsupportedFlag = findFirstUnsupportedFlag(flags);
  if (!unsupportedFlag.has_value()) {
    return;
  }
  // Spell out the `supportedRegexFlags` as `'i', 'm', 's', 'U'`, so that the
  // message stays in sync with them.
  auto quoted = ql::views::transform(supportedRegexFlags, [](char flag) {
    return absl::StrCat("'", std::string_view{&flag, 1}, "'");
  });
  throw std::runtime_error{absl::StrCat(
      "Invalid regex flag '", std::string_view{&unsupportedFlag.value(), 1},
      "' found in \"", flags, "\". The only supported flags are ",
      ad_utility::lazyStrJoin(quoted, ", "), ", and any combination of them")};
}

// _____________________________________________________________________________
void ensureIsValidRegex(std::string_view regex) {
  RE2 compiledRegex{regex, RE2::Quiet};
  if (!compiledRegex.ok()) {
    throw std::runtime_error{absl::StrCat(
        "The regex \"", regex,
        "\" is not supported by QLever (which uses Google's RE2 library); "
        "the error from RE2 is: ",
        compiledRegex.error())};
  }
}

}  // namespace sparqlExpression::detail
