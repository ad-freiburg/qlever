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
#include <re2/regexp.h>

#include <cstddef>
#include <optional>
#include <stdexcept>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "util/Exception.h"
#include "util/StringUtils.h"

namespace sparqlExpression::detail {

namespace {
// The maximum length (in bytes) of the derived prefix. It bounds the work of
// `PossibleMatchRange` below, which per byte of the prefix walks one DFA step
// that tries each of the 256 possible byte values. The concrete value is
// generous enough that even long IRI prefixes (e.g.
// `^http://www\.wikidata\.org/entity/Q`) fit into it, and beyond that a longer
// prefix hardly narrows the scanned blocks any further.
//
// NOTE: A smaller bound can only shorten the resulting prefix, it can never
// make it unsound.
constexpr int maxPrefixLength = 128;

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

// Return true iff `regex` or any of its subexpressions is one of the zero-width
// word-boundary assertions `\b` or `\B`.
//
// NOTE: Such regexes have to be excluded, because whether these assertions hold
// at the end of a match depends on the character after the match, which the
// bounds of `PossibleMatchRange` do not take into account. For example, for
// `^(?:a|\b)` it reports the range ["a", "a"], although that regex also matches
// "b" (via the empty match of `\b` at the very beginning). The bounds can also
// be wrong for a word boundary in the middle of a regex (for `^ab\B(?:a)*?`
// both bounds are "ab", although the regex matches "aba" in full).
bool containsWordBoundary(re2::Regexp* regex) {
  if (regex->op() == re2::kRegexpWordBoundary ||
      regex->op() == re2::kRegexpNoWordBoundary) {
    return true;
  }
  ql::span subexpressions{regex->sub(), static_cast<size_t>(regex->nsub())};
  return ql::ranges::any_of(subexpressions, containsWordBoundary);
}

// Return true iff the `regex` may be used to derive a prefix for the prefilter.
//
// NOTE: This is *not* the same as the regex starting with the character `^`:
// in `^ab|cd` the anchor only applies to the first alternative, so "Xcd" is
// matched as well. Conversely, regexes like `(?:^ab)c` are recognized as
// anchored although they do not start with a `^`.
bool isSuitableForPrefixExtraction(re2::Regexp* regex) {
  if (regex->op() != re2::kRegexpConcat) {
    return false;
  }
  // RE2's parser never creates a concatenation with fewer than two
  // subexpressions: shorter ones are collapsed into their single subexpression
  // or into `kRegexpEmptyMatch` (see `Regexp::ConcatOrAlternate`).
  AD_CORRECTNESS_CHECK(regex->nsub() > 0);
  return regex->sub()[0]->op() == re2::kRegexpBeginText &&
         !containsWordBoundary(regex);
}

}  // namespace

// _____________________________________________________________________________
std::string getLiteralPrefixOfRegex(std::string_view regex) {
  // Compile the regex exactly as the evaluation of `REGEX` does, so that
  // constructs like `^` are guaranteed to be interpreted the same way here and
  // during the actual evaluation. This fails for an invalid regex and for a
  // regex whose compiled program would be too large.
  RE2 compiled{regex, RE2::Quiet};
  if (!compiled.ok()) {
    return "";
  }

  // Do the structural check on the parsed regex, which `RE2` exposes via
  // `Regexp()`. Most regexes are rejected here (e.g. because they are not
  // anchored).
  if (!isSuitableForPrefixExtraction(compiled.Regexp())) {
    return "";
  }

  // `PossibleMatchRange` computes bounds such that every string `m` that the
  // regex matches in full satisfies `lower <= m <= upper`. Every such `m` then
  // has to start with the longest common prefix `p` of the two bounds: if `m`
  // deviated from `p` at some position, then `m` would be smaller than `lower`
  // (if it is smaller at that position, or ends before it) or larger than
  // `upper` (if it is larger at that position), because both bounds start with
  // `p`.
  //
  // NOTE: `REGEX` also matches a string `s` of which only a part `m` matches,
  // and the bounds do not hold for such an `s` (for `^abc` both bounds are
  // "abc", but "abcd" is matched as well). The prefix `p` holds nevertheless:
  // the regex is anchored, so `m` is a prefix of `s`, and `m` on its own is
  // matched in full (only the word-boundary assertions excluded above can hold
  // before the next character of `s`, but not at the end of `m`).
  std::string lower;
  std::string upper;

  // `PossibleMatchRange` fails if there is no upper bound that it could report,
  // which is the case if the regex matches arbitrary bytes (e.g. `^\C*`).
  if (!compiled.PossibleMatchRange(&lower, &upper, maxPrefixLength)) {
    return "";
  }
  // `RE2` works in UTF-8 mode, so the bounds consist of complete characters,
  // but they are compared (and truncated at `maxPrefixLength`) byte by byte, so
  // their common prefix may end in the middle of a character. For example for
  // `^Ä[ÄÖ]` the bounds are "ÄÄ" and "ÄÖ", which agree on the first byte of
  // their second character.
  //
  // Such a prefix must not be handed out: the vocabulary interprets the prefix
  // as text, and a dangling byte becomes U+FFFD there, which sorts *before* all
  // letters and hence yields a range that excludes the actual matches. Dropping
  // the incomplete character is always sound, as any prefix of a valid prefix
  // is itself a valid prefix.
  return std::string{ad_utility::removeTrailingIncompleteUtf8Character(
      ad_utility::commonPrefix(lower, upper))};
}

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
