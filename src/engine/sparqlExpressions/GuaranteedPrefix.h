// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_GUARANTEEDPREFIX_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_GUARANTEEDPREFIX_H

#include <absl/functional/function_ref.h>

#include <array>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "engine/sparqlExpressions/SparqlExpression.h"
#include "index/Index.h"
#include "index/vocabulary/EncodedIriManager.h"

namespace sparqlExpression::detail {

// Return false if no value with the given `datatype` has a string (as returned
// by `STR()`) that starts with the non-empty `prefix`, judged by the first
// character of the prefix alone. For example, no integer starts with `a`. For
// datatypes of which the strings are not that simple, always return true.
bool canStringOfDatatypeStartWith(Datatype datatype, std::string_view prefix);

// Return false if no IRI that is encoded in the `Id` (see `EncodedIriManager`)
// starts with the given `prefix`. Only the fixed prefixes of the patterns are
// compared, so true is also returned for some prefixes that no encoded IRI
// starts with.
bool canEncodedIriStartWith(const EncodedIriManager& encodedIriManager,
                            std::string_view prefix);

// A range of the `Id`s of IRIs that are encoded in the `Id` (both bounds are
// included). If `exact_`, all IRIs in the range start with the prefix for
// which the range was computed, otherwise each of them has to be checked.
struct EncodedIriPrefixRange {
  Id first_;
  Id last_;
  bool exact_;

  bool contains(Id id) const {
    return first_.getBits() <= id.getBits() && id.getBits() <= last_.getBits();
  }
};

// Return the ranges of `Id`s that together contain all IRIs encoded in the
// `Id` (see `EncodedIriManager`) that start with the `prefix` (which is
// without the leading `<`), sorted by `first_`. If `caseInsensitive`, they
// contain all encoded IRIs that start with a case variant of the prefix.
//
// NOTE: The digits of a plain prefix pattern are encoded such that the order
// of the `Id`s is the lexicographic order of the IRIs, so the IRIs that
// continue the prefix of the pattern with given digits form one exact range.
// For all other patterns, the range consists of all IRIs of the pattern.
std::vector<EncodedIriPrefixRange> getEncodedIriPrefixRanges(
    const EncodedIriManager& encodedIriManager, std::string_view prefix,
    bool caseInsensitive);

// The ranges of the vocabulary that together contain all words whose string
// starts with a given prefix, for each of the four kinds of words (a range
// can be empty, and a kind of word without a block of its own has none).
// Depending on the order of the vocabulary, the ranges can also contain other
// words.
struct PrefixCandidateRanges {
  using Range = std::pair<VocabIndex, VocabIndex>;
  std::vector<Range> literals_;
  std::vector<Range> literalsWithDatatype_;
  std::vector<Range> literalsWithLanguageTag_;
  std::vector<Range> iris_;
  // False iff the ranges contain all literals (because the prefix is empty or
  // because none of it can be used).
  bool restrictsLiterals_ = false;
};

// Return the `PrefixCandidateRanges` for the `prefix`. If `caseInsensitive`,
// they contain all words whose string starts with a case variant of the
// prefix (as matched by the `i` flag of a regex). For words that are compared
// by codepoints, these are the ranges of the case variants that occur in the
// vocabulary (see `getCaseVariantsOfPrefix`), and for words that are compared
// by collation, the ranges of the part of the prefix whose case variants all
// lie in them (see `getLongestPrefixWithCaseInvariantSortKey`).
//
// NOTE: The computation needs several binary searches in the vocabulary per
// range, and the result only depends on the index, so do not repeat it for
// each block of an input.
PrefixCandidateRanges getPrefixCandidateRanges(const Index::Vocab& vocab,
                                               std::string_view prefix,
                                               bool caseInsensitive);

// A literal prefix with which every string starts on which a string function
// (`REGEX` with a prefix regex, `STRSTARTS`) can be true, for a first argument
// `?var` or `STR(?var)`. It is exploited in two ways:
//
// 1. Prefiltering: blocks of an index scan whose values all lie outside the
//    range of the prefix are skipped (see `getPrefilterExpressionForMetadata`).
//
// 2. Vocabulary entries outside the range of the prefix are rejected via their
//    `Id`, without looking up their string (see `evaluateOrNullopt`). This
//    matters when the input is not sorted by the variable, because the lookups
//    are then random accesses, which are expensive for a vocabulary on disk.
//
// With the legacy order, the range is computed on the PRIMARY level of the
// collation, so it contains every entry that starts with the prefix, but also
// others (e.g. "ABC" for "abc"). The actual function therefore still has to be
// evaluated on all values that are not rejected (see the NOTE at
// `evaluateOrNullopt` for the codepoint order).
class GuaranteedPrefix {
 private:
  Variable variable_;
  std::string prefix_;
  bool childIsStrExpression_;
  // True iff the function can be true for an IRI (then IRIs outside the range
  // are rejected as well). Otherwise IRIs are never rejected, as the function
  // may then yield UNDEF for them, not `false`.
  bool irisCanMatch_;
  // The same for a literal with a datatype (like `"abc"^^<type>`).
  bool literalsWithDatatypeCanMatch_;
  // If true, the strings only start with a case variant of the prefix (for a
  // `REGEX` with the `i` flag). The ranges of all case variants of the prefix
  // are then used if words are compared by codepoints (see
  // `getCaseVariantsOfPrefix`). Otherwise, the prefix is shortened to the part
  // whose case variants lie in the same ranges, which depends on the locale of
  // the index (see `getLongestPrefixWithCaseInvariantSortKey`).
  bool caseInsensitive_;
  // The ranges of literals and of IRIs outside of which `evaluateOrNullopt`
  // rejects vocabulary entries, computed on the first evaluation (see
  // `getPrefixCandidateRanges`). Copies share them.
  //
  // NOTE: The ranges belong to the index of the first evaluation, so an
  // expression must not be evaluated on two different indexes (an expression
  // is created for one query, which sees one index).
  struct RangesForRejection {
    std::once_flag computed_;
    bool restricts_ = false;
    std::vector<PrefixCandidateRanges::Range> literals_;
    std::vector<PrefixCandidateRanges::Range> iris_;
  };
  std::shared_ptr<RangesForRejection> rangesForRejection_ =
      std::make_shared<RangesForRejection>();

  // One of the consecutive blocks of the vocabulary, with the ranges of the
  // entries that start with the prefix (see `evaluateWithExactRanges`).
  struct ExactRangeBlock {
    using Range = std::pair<VocabIndex, VocabIndex>;
    Range block_;
    std::optional<std::vector<Range>> matches_;
    bool exact_ = true;
  };
  // The blocks for `evaluateWithExactRanges`, computed on first use and shared
  // between copies, like `rangesForRejection_`.
  struct BlocksForExactRanges {
    std::once_flag computed_;
    std::array<ExactRangeBlock, 4> blocks_;
  };
  std::shared_ptr<BlocksForExactRanges> blocksForExactRanges_ =
      std::make_shared<BlocksForExactRanges>();

 public:
  // Return the `GuaranteedPrefix` for the first argument `child` of the
  // function, or `std::nullopt` if `child` is neither `?var` nor `STR(?var)`
  // or if `prefix` is empty (which restricts nothing). With `STR()`, IRIs and
  // literals with a datatype can always match. Without it, iff
  // `irisCanMatchWithoutStr` and `literalsWithDatatypeCanMatchWithoutStr`,
  // respectively.
  static std::optional<GuaranteedPrefix> fromChildOrNullopt(
      const SparqlExpression& child, std::string prefix,
      bool irisCanMatchWithoutStr, bool literalsWithDatatypeCanMatchWithoutStr,
      bool caseInsensitive);

  const Variable& variable() const { return variable_; }
  const std::string& prefix() const { return prefix_; }
  bool childIsStrExpression() const { return childIsStrExpression_; }
  bool isCaseInsensitive() const { return caseInsensitive_; }

  // Evaluate the function of `expression` on `context`: rows whose value is a
  // vocabulary entry outside the range of the prefix are `false`, all other
  // rows are `evaluateOnId` of their value. Return `std::nullopt` if this is
  // not applicable (aggregated data, unbound variable, or no prefix left after
  // shortening a case-insensitive one), then the caller has to evaluate
  // `expression` as usual.
  //
  // NOTE: If `functionIsExactlyThePrefixCheck` (the function is `true` iff
  // the string starts with the prefix, as for `STRSTARTS`) and the vocabulary
  // is sorted by codepoints, the ranges of the prefix contain exactly the
  // vocabulary entries that start with it. Then no vocabulary entry is
  // evaluated at all, and for a sorted input the result is computed with a
  // constant number of binary searches (see `evaluateWithExactRanges`).
  std::optional<ExpressionResult> evaluateOrNullopt(
      const SparqlExpression& expression, EvaluationContext* context,
      absl::FunctionRef<Id(Id)> evaluateOnId,
      bool functionIsExactlyThePrefixCheck) const;

  // Return the prefilter for the non-negated function on `?var` or on
  // `STR(?var)`. For the latter, not only "Bob" has to match for "Bob", but
  // also "Bob"@en, "Bob"^^<iri>, <Bob>, and so on. This is only possible if the
  // ranges of a prefix in the vocabulary contain exactly the words that start
  // with it. Otherwise, the prefilter keeps all blocks (see
  // `PrefixRegexExpression`).
  //
  // NOTE: For a negated function, the blocks that can be skipped are those
  // with only values for which the function is true. They are only known if
  // the function is exactly the check for the prefix and the ranges of the
  // prefix are exact (otherwise a range also contains values for which the
  // function is false, for example, "ABC" for "abc" with the legacy order).
  // The caller says so with `canSkipBlocksForNegation`.
  std::vector<PrefilterExprVariablePair> getPrefilterExpressionForMetadata(
      bool isNegated, bool canSkipBlocksForNegation) const;

 private:
  GuaranteedPrefix(Variable variable, std::string prefix,
                   bool childIsStrExpression, bool irisCanMatch,
                   bool literalsWithDatatypeCanMatch, bool caseInsensitive)
      : variable_{std::move(variable)},
        prefix_{std::move(prefix)},
        childIsStrExpression_{childIsStrExpression},
        irisCanMatch_{irisCanMatch},
        literalsWithDatatypeCanMatch_{literalsWithDatatypeCanMatch},
        caseInsensitive_{caseInsensitive} {}

  // The implementation of `evaluateOrNullopt` for a function that is exactly
  // the prefix check on a vocabulary that is sorted by codepoints (see there).
  ExpressionResult evaluateWithExactRanges(
      EvaluationContext* context, absl::FunctionRef<Id(Id)> evaluateOnId) const;
};

}  // namespace sparqlExpression::detail

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_GUARANTEEDPREFIX_H
