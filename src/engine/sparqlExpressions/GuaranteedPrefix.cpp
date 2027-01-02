// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/GuaranteedPrefix.h"

#include <absl/strings/str_cat.h>

#include <array>

#include "backports/StartsWithAndEndsWith.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"

namespace sparqlExpression::detail {

// _____________________________________________________________________________
bool canStringOfDatatypeStartWith(Datatype datatype, std::string_view prefix) {
  AD_CONTRACT_CHECK(!prefix.empty());
  auto firstCharIsOneOf = [&prefix](std::string_view chars) {
    return chars.find(prefix[0]) != std::string_view::npos;
  };
  switch (datatype) {
    case Datatype::Bool:
      return firstCharIsOneOf("tf01");
    case Datatype::Int:
      return firstCharIsOneOf("-0123456789");
    case Datatype::Double:
      // Also `NaN`, `INF`, and `-INF`.
      return firstCharIsOneOf("-0123456789NI");
    case Datatype::GeoPoint:
      return firstCharIsOneOf("P");
    case Datatype::Date:
      // Also negative years and durations like `P1D` and `-P1D`.
      return firstCharIsOneOf("-0123456789P");
    case Datatype::BlankNodeIndex:
      return firstCharIsOneOf("_");
    default:
      return true;
  }
}

// _____________________________________________________________________________
bool canEncodedIriStartWith(const EncodedIriManager& encodedIriManager,
                            std::string_view prefix) {
  return ql::ranges::any_of(
      encodedIriManager.patterns_, [&prefix](const auto& pattern) {
        // The `prefix_` of a pattern starts with `<`.
        std::string_view patternPrefix =
            std::string_view{pattern.prefix_}.substr(1);
        size_t size = std::min(prefix.size(), patternPrefix.size());
        return prefix.substr(0, size) == patternPrefix.substr(0, size);
      });
}

// _____________________________________________________________________________
std::vector<EncodedIriPrefixRange> getEncodedIriPrefixRanges(
    const EncodedIriManager& encodedIriManager, std::string_view prefix,
    bool caseInsensitive) {
  using M = EncodedIriManager;
  // The digits of an IRI have no case variants, so a variant is only extended
  // as long as it agrees with the prefix of a pattern.
  std::vector<std::string> variants{std::string{prefix}};
  if (caseInsensitive) {
    variants = LocaleManager::getCaseVariantsOfPrefix(
        prefix, [&encodedIriManager](std::string_view variant) {
          return canEncodedIriStartWith(encodedIriManager, variant);
        });
  }
  std::vector<EncodedIriPrefixRange> result;
  auto addRange = [&result](size_t tag, uint64_t first, uint64_t last,
                            bool exact) {
    result.push_back({M::makeIdFromPrefixIdxAndPayload(tag, first),
                      M::makeIdFromPrefixIdxAndPayload(tag, last), exact});
  };
  static constexpr uint64_t maxPayload =
      ad_utility::bitMaskForLowerBits(M::NumBitsEncoding);
  for (const auto& variant : variants) {
    for (size_t tag = 0; tag < encodedIriManager.patterns_.size(); ++tag) {
      const auto& pattern = encodedIriManager.patterns_[tag];
      // The `prefix_` of a pattern starts with `<`.
      std::string_view patternPrefix =
          std::string_view{pattern.prefix_}.substr(1);
      if (ql::starts_with(patternPrefix, variant)) {
        addRange(tag, 0, maxPayload, true);
        continue;
      }
      if (!ql::starts_with(variant, patternPrefix)) {
        continue;
      }
      // The prefix of the pattern is always followed by a digit.
      std::string_view rest =
          std::string_view{variant}.substr(patternPrefix.size());
      if (encodedIri::leadingDigits(rest).empty()) {
        continue;
      }
      if (!encodedIri::isPlainPrefixPattern(pattern, M::NumBitsEncoding)) {
        addRange(tag, 0, maxPayload, false);
        continue;
      }
      // An IRI of a plain prefix pattern consists of the prefix and digits
      // (and of not more digits than fit into the `Id`).
      if (encodedIri::leadingDigits(rest).size() != rest.size() ||
          rest.size() > M::NumDigits) {
        continue;
      }
      uint64_t first = M::encodeDecimalToNBit(rest);
      size_t numBitsAfterRest =
          M::NumBitsEncoding - rest.size() * M::NibbleSize;
      addRange(tag, first,
               first | ad_utility::bitMaskForLowerBits(numBitsAfterRest), true);
    }
  }
  // All variants have the same length, so two of them yield the same range
  // for a pattern or disjoint ranges.
  auto key = [](const EncodedIriPrefixRange& range) {
    return std::pair{range.first_.getBits(), range.last_.getBits()};
  };
  ql::ranges::sort(result, {}, key);
  result.erase(std::unique(result.begin(), result.end(),
                           [&key](const auto& a, const auto& b) {
                             return key(a) == key(b);
                           }),
               result.end());
  return result;
}

// _____________________________________________________________________________
std::optional<GuaranteedPrefix> GuaranteedPrefix::fromChildOrNullopt(
    const SparqlExpression& child, std::string prefix,
    bool irisCanMatchWithoutStr, bool literalsWithDatatypeCanMatchWithoutStr,
    bool caseInsensitive) {
  bool childIsStrExpression = child.isStrExpression();
  const auto* variableExpression = dynamic_cast<const VariableExpression*>(
      childIsStrExpression ? child.children()[0].get() : &child);
  if (!variableExpression || prefix.empty()) {
    return std::nullopt;
  }
  return GuaranteedPrefix{
      variableExpression->value(),
      std::move(prefix),
      childIsStrExpression,
      childIsStrExpression || irisCanMatchWithoutStr,
      childIsStrExpression || literalsWithDatatypeCanMatchWithoutStr,
      caseInsensitive};
}

// _____________________________________________________________________________
PrefixCandidateRanges getPrefixCandidateRanges(const Index::Vocab& vocab,
                                               std::string_view prefix,
                                               bool caseInsensitive) {
  const auto& localeManager = vocab.getLocaleManager();
  const auto& comparator = vocab.getCaseComparator();
  using Range = PrefixCandidateRanges::Range;
  using C = std::decay_t<decltype(comparator)>;
  // The range of the words of each kind that start with a given string.
  auto literalRange = [&vocab](std::string_view s) {
    return vocab.prefixRanges(absl::StrCat("\"", s)).ranges()[0];
  };
  auto literalWithDatatypeRange = [&vocab](std::string_view s) {
    return vocab.prefixRangesOfLiteralsWithDatatype(s).ranges()[0];
  };
  auto literalWithLanguageTagRange = [&vocab](std::string_view s) {
    return vocab.prefixRangesOfLiteralsWithLanguageTag(s).ranges()[0];
  };
  auto iriRange = [&vocab](std::string_view s) {
    return vocab.prefixRanges(absl::StrCat("<", s)).ranges()[0];
  };
  auto isEmpty = [](const Range& range) { return range.first == range.second; };

  // The prefixes for the words that are compared by codepoints. A case variant
  // is only extended if a word of one of these kinds starts with it.
  std::vector<std::string> exactPrefixes;
  if (!caseInsensitive) {
    exactPrefixes.emplace_back(prefix);
  } else if (comparator.hasExactPrefixRanges('"')) {
    exactPrefixes = LocaleManager::getCaseVariantsOfPrefix(
        prefix, [&](std::string_view variant) {
          return !isEmpty(literalRange(variant)) ||
                 !isEmpty(literalWithDatatypeRange(variant)) ||
                 !isEmpty(iriRange(variant));
        });
  }
  // The prefixes for the words that are compared by collation. Because of
  // contractions, the range of a single prefix may miss words that start
  // with it (see `getPrefixesCoveringExtensions`).
  auto collationPrefixes = localeManager.getPrefixesCoveringExtensions(
      caseInsensitive
          ? localeManager.getLongestPrefixWithCaseInvariantSortKey(prefix)
          : prefix);

  PrefixCandidateRanges result;
  auto addRanges = [&](char firstChar, std::vector<Range>& ranges,
                       const auto& getRange) {
    const auto& prefixes = comparator.hasExactPrefixRanges(firstChar)
                               ? exactPrefixes
                               : collationPrefixes;
    for (const auto& p : prefixes) {
      ranges.push_back(getRange(p));
    }
    return !prefixes.front().empty();
  };
  result.restrictsLiterals_ = addRanges('"', result.literals_, literalRange);
  if (!comparator.usesLegacyVocabularyOrder()) {
    addRanges(C::literalWithDatatypeMarker, result.literalsWithDatatype_,
              literalWithDatatypeRange);
  }
  if (comparator.usesCollationForLanguageTags()) {
    addRanges(C::literalWithLanguageTagMarker, result.literalsWithLanguageTag_,
              literalWithLanguageTagRange);
  }
  addRanges('<', result.iris_, iriRange);
  return result;
}

// _____________________________________________________________________________
std::optional<ExpressionResult> GuaranteedPrefix::evaluateOrNullopt(
    const SparqlExpression& expression, EvaluationContext* context,
    absl::FunctionRef<Id(Id)> evaluateOnId,
    bool functionIsExactlyThePrefixCheck) const {
  if (expression.worksOnAggregatedData(context) ||
      !context->getColumnIndexForVariable(variable_).has_value()) {
    return std::nullopt;
  }
  const auto& vocab = context->_qec.getIndex().getVocab();
  const auto& comparator = vocab.getCaseComparator();
  if (functionIsExactlyThePrefixCheck && !caseInsensitive_ &&
      comparator.hasExactPrefixRanges('"')) {
    return evaluateWithExactRanges(context, evaluateOnId);
  }
  // The ranges outside of which a vocabulary entry cannot match. Most of the
  // ranges of case variants are empty, so keep only the other ones.
  std::call_once(rangesForRejection_->computed_, [this, &vocab]() {
    auto ranges = getPrefixCandidateRanges(vocab, prefix_, caseInsensitive_);
    auto& cache = *rangesForRejection_;
    cache.restricts_ = ranges.restrictsLiterals_;
    auto addNonEmpty = [](auto& target, const auto& source) {
      ql::ranges::copy_if(
          source, std::back_inserter(target),
          [](const auto& range) { return range.first != range.second; });
    };
    addNonEmpty(cache.literals_, ranges.literals_);
    addNonEmpty(cache.literals_, ranges.literalsWithDatatype_);
    addNonEmpty(cache.literals_, ranges.literalsWithLanguageTag_);
    addNonEmpty(cache.iris_, ranges.iris_);
  });
  if (!rangesForRejection_->restricts_) {
    return std::nullopt;
  }
  // Without `STR()`, a function that is UNDEF for IRIs and for literals with
  // a datatype (like `STRSTARTS`) must not be `false` for them (otherwise its
  // negation is true, and a `BIND` yields `false` instead of no value). If the
  // literals with a datatype do not form a block of their own (legacy order),
  // they cannot be told from the other literals by their `Id`, but only by
  // their word, which ends with the `>` of the datatype.
  bool datatypeIsKnownFromId =
      literalsWithDatatypeCanMatch_ ||
      !vocab.getCaseComparator().usesLegacyVocabularyOrder();
  const auto& literalRanges = rangesForRejection_->literals_;
  const auto& iriRanges = rangesForRejection_->iris_;
  using Range = PrefixCandidateRanges::Range;
  auto isInNone = [](const std::vector<Range>& ranges, VocabIndex index) {
    return ql::ranges::none_of(ranges, [index](const Range& range) {
      return range.first.get() <= index.get() &&
             index.get() < range.second.get();
    });
  };
  // An IRI that is encoded in the `Id` cannot match outside of the ranges of
  // the prefix. All other values that are not in the vocabulary (local vocab
  // entries, numbers, ...) are left to `evaluateOnId`.
  auto literalsWithDatatype = vocab.prefixRangesOfLiteralsWithDatatype("");
  auto encodedIriRanges = getEncodedIriPrefixRanges(
      context->_qec.getIndex().encodedIriManager(), prefix_, caseInsensitive_);
  auto isRejected = [this, &vocab, &literalRanges, &iriRanges, &isInNone,
                     &literalsWithDatatype, &encodedIriRanges,
                     datatypeIsKnownFromId](Id id) {
    if (id.getDatatype() == Datatype::EncodedVal) {
      return irisCanMatch_ &&
             ql::ranges::none_of(encodedIriRanges, [id](const auto& range) {
               return range.contains(id);
             });
    }
    if (id.getDatatype() != Datatype::VocabIndex) {
      return false;
    }
    auto index = id.getVocabIndex();
    // A literal with a datatype for which the function is UNDEF must not be
    // rejected. This can only be told from the `Id` if these literals form a
    // block of their own (otherwise the block is empty).
    if (!literalsWithDatatypeCanMatch_ && literalsWithDatatype.contain(index)) {
      return false;
    }
    // NOTE: The ranges only cover the first underlying vocabulary of a split
    // vocabulary. The words of the other ones (for example, the WKT literals of
    // a geo-split vocabulary) are literals, but must not be rejected.
    if (index.get() & PolymorphicVocabulary::splitVocabularyMarkerBitMask) {
      return false;
    }
    if (vocab.isLiteral(index)) {
      // NOTE: Looking up the word is much cheaper than `evaluateOnId`, which
      // is left to do for the literals with a datatype (for which the result
      // is UNDEF).
      return isInNone(literalRanges, index) &&
             (datatypeIsKnownFromId || !ql::ends_with(vocab[index], '>'));
    }
    return irisCanMatch_ && vocab.isIri(index) && isInNone(iriRanges, index);
  };

  VectorWithMemoryLimit<Id> result{context->_allocator};
  result.reserve(context->size());
  for (Id id : makeGenerator(variable_, context->size(), context)) {
    result.push_back(isRejected(id) ? Id::makeFromBool(false)
                                    : evaluateOnId(id));
    context->cancellationHandle_->throwIfCancelled();
  }
  return ExpressionResult{std::move(result)};
}

// _____________________________________________________________________________
ExpressionResult GuaranteedPrefix::evaluateWithExactRanges(
    EvaluationContext* context, absl::FunctionRef<Id(Id)> evaluateOnId) const {
  const auto& vocab = context->_qec.getIndex().getVocab();
  using Range = ExactRangeBlock::Range;
  auto contains = [](const Range& range, VocabIndex index) {
    return range.first.get() <= index.get() && index.get() < range.second.get();
  };

  // The vocabulary consists of four consecutive blocks: the literals without
  // a datatype or language tag, the literals with a datatype, the literals
  // with a language tag (empty unless the vocabulary sorts them by collation,
  // otherwise they are in the first block), and the IRIs. For each block, the
  // entries that start with the prefix are in `matches_`. If the function
  // cannot be true for the entries of a block, it is UNDEF for all of them,
  // and `matches_` is `std::nullopt`. If the block is `exact_`, exactly the
  // entries in `matches_` start with the prefix (and it is one range),
  // otherwise each entry in `matches_` has to be checked.
  //
  // NOTE: The blocks are computed only once, because this function is called
  // for each block of a lazy input, and each range needs a binary search in
  // the vocabulary.
  using Block = ExactRangeBlock;
  std::call_once(blocksForExactRanges_->computed_, [this, &vocab]() {
    auto& cache = *blocksForExactRanges_;
    auto firstRange = [](const auto& prefixRanges) {
      return prefixRanges.ranges()[0];
    };
    const auto& comparator = vocab.getCaseComparator();
    std::vector<Range> matchesWithLanguageTag;
    if (comparator.usesCollationForLanguageTags()) {
      for (const auto& coveringPrefix :
           vocab.getLocaleManager().getPrefixesCoveringExtensions(prefix_)) {
        matchesWithLanguageTag.push_back(firstRange(
            vocab.prefixRangesOfLiteralsWithLanguageTag(coveringPrefix)));
      }
    } else {
      matchesWithLanguageTag.push_back(
          firstRange(vocab.prefixRangesOfLiteralsWithLanguageTag("")));
    }
    using Matches = std::optional<std::vector<Range>>;
    cache.blocks_ = std::array<Block, 4>{
        Block{firstRange(vocab.prefixRanges("\"")),
              std::vector{
                  firstRange(vocab.prefixRanges(absl::StrCat("\"", prefix_)))}},
        Block{firstRange(vocab.prefixRangesOfLiteralsWithDatatype("")),
              literalsWithDatatypeCanMatch_
                  ? Matches{{firstRange(
                        vocab.prefixRangesOfLiteralsWithDatatype(prefix_))}}
                  : std::nullopt},
        Block{firstRange(vocab.prefixRangesOfLiteralsWithLanguageTag("")),
              std::move(matchesWithLanguageTag),
              !comparator.usesCollationForLanguageTags()},
        Block{vocab.getRangeOfIris(),
              irisCanMatch_ ? Matches{{firstRange(vocab.prefixRanges(
                                  absl::StrCat("<", prefix_)))}}
                            : std::nullopt}};
  });
  const auto& blocks = blocksForExactRanges_->blocks_;

  // If the input is sorted by the variable and all its values are from
  // consecutive exact blocks for which the function is `true` or `false`, the
  // result is a set of intervals, computed with two binary searches per block.
  //
  // NOTE: Local vocab entries need extra care. Those right before the first
  // word of a range can start with the prefix or not, and the same holds for
  // those right before the first word after a range. They are evaluated one
  // by one. All other values between the two bounds start with the prefix.
  if (auto sortedColumn =
          context->getSortedAlwaysDefinedColumnOrNullopt(variable_);
      sortedColumn.has_value() && context->size() > 0) {
    const auto& column = sortedColumn.value();
    // The blocks that contain the first and the last value of the column,
    // and all blocks between them.
    auto blockOf = [&](Id id) -> std::optional<size_t> {
      if (id.getDatatype() != Datatype::VocabIndex) {
        return std::nullopt;
      }
      for (size_t i = 0; i < blocks.size(); ++i) {
        if (contains(blocks[i].block_, id.getVocabIndex())) {
          return i;
        }
      }
      return std::nullopt;
    };
    auto firstBlock = blockOf(*column.begin());
    auto lastBlock = blockOf(*(column.begin() + (context->size() - 1)));
    bool allBlocksAreDecidedByRanges =
        firstBlock.has_value() && lastBlock.has_value();
    if (allBlocksAreDecidedByRanges) {
      for (size_t i = firstBlock.value(); i <= lastBlock.value(); ++i) {
        allBlocksAreDecidedByRanges =
            allBlocksAreDecidedByRanges && blocks[i].exact_ &&
            blocks[i].matches_.has_value() &&
            (i == firstBlock.value() ||
             blocks[i].block_.first == blocks[i - 1].block_.second);
      }
    }
    if (allBlocksAreDecidedByRanges) {
      ad_utility::SetOfIntervals::Vec intervals;
      using Iterator = decltype(column.begin());
      auto addInterval = [&](Iterator from, Iterator to) {
        size_t begin = from - column.begin();
        size_t end = to - column.begin();
        if (begin == end) {
          return;
        }
        if (!intervals.empty() && intervals.back().second == begin) {
          intervals.back().second = end;
        } else {
          intervals.emplace_back(begin, end);
        }
      };
      auto addOneByOne = [&](Iterator from, Iterator to) {
        for (auto it = from; it != to; ++it) {
          if (evaluateOnId(*it) == Id::makeFromBool(true)) {
            addInterval(it, it + 1);
          }
        }
      };
      auto beginOfLocalVocabEntriesBefore = [&](Iterator it, Iterator limit) {
        while (it != limit &&
               (*(it - 1)).getDatatype() == Datatype::LocalVocabIndex) {
          --it;
        }
        return it;
      };
      // The end of the rows that were already handled for a previous block
      // (so that the local vocab entries between two ranges are evaluated only
      // once).
      Iterator handledUntil = column.begin();
      for (size_t i = firstBlock.value(); i <= lastBlock.value(); ++i) {
        const auto& [first, last] = blocks[i].matches_.value().at(0);
        auto lower =
            ql::ranges::lower_bound(column, Id::makeFromVocabIndex(first));
        auto upper =
            ql::ranges::lower_bound(column, Id::makeFromVocabIndex(last));
        auto upperLocal = beginOfLocalVocabEntriesBefore(upper, lower);
        addOneByOne(beginOfLocalVocabEntriesBefore(lower, handledUntil), lower);
        addInterval(lower, upperLocal);
        addOneByOne(upperLocal, upper);
        handledUntil = upper;
      }
      return ad_utility::SetOfIntervals{std::move(intervals), context->size()};
    }
  }

  // Otherwise decide each value by its `Id`. All values that are not in one
  // of the blocks (local vocab entries, numbers, WKT literals of a geo
  // vocabulary, ...) are left to `evaluateOnId`, except for the IRIs that are
  // encoded in the `Id`, which are decided by their ranges.
  auto encodedIriRanges = getEncodedIriPrefixRanges(
      context->_qec.getIndex().encodedIriManager(), prefix_, false);
  // NOTE: This is evaluated for each row, so keep the single range of an
  // exact block next to the range of the block.
  struct ExactBlock {
    Range block_;
    Range matches_;
  };
  std::array<ExactBlock, 4> exactBlocks;
  for (size_t i = 0; i < blocks.size(); ++i) {
    const Block& block = blocks[i];
    bool isExact = block.exact_ && block.matches_.has_value();
    // An empty range contains no index.
    exactBlocks[i] =
        isExact ? ExactBlock{block.block_, block.matches_.value().at(0)}
                : ExactBlock{};
  }
  auto evaluate = [&](Id id) {
    if (id.getDatatype() == Datatype::VocabIndex) {
      auto index = id.getVocabIndex();
      for (const auto& block : exactBlocks) {
        if (contains(block.block_, index)) {
          return Id::makeFromBool(contains(block.matches_, index));
        }
      }
      for (const auto& block : blocks) {
        if (contains(block.block_, index)) {
          if (!block.matches_.has_value()) {
            return Id::makeUndefined();
          }
          bool isCandidate = ql::ranges::any_of(
              block.matches_.value(),
              [&](const Range& range) { return contains(range, index); });
          return isCandidate ? evaluateOnId(id) : Id::makeFromBool(false);
        }
      }
      return evaluateOnId(id);
    }
    if (id.getDatatype() == Datatype::EncodedVal) {
      // As for the IRIs of the vocabulary.
      if (!irisCanMatch_) {
        return Id::makeUndefined();
      }
      for (const auto& range : encodedIriRanges) {
        if (range.contains(id)) {
          return range.exact_ ? Id::makeFromBool(true) : evaluateOnId(id);
        }
      }
      return Id::makeFromBool(false);
    }
    // Inside of `STR()`, values of some datatypes can be told not to start
    // with the prefix without computing their string.
    if (childIsStrExpression_ &&
        !canStringOfDatatypeStartWith(id.getDatatype(), prefix_)) {
      return Id::makeFromBool(false);
    }
    return evaluateOnId(id);
  };
  VectorWithMemoryLimit<Id> result{context->_allocator};
  result.reserve(context->size());
  for (Id id : makeGenerator(variable_, context->size(), context)) {
    result.push_back(evaluate(id));
    context->cancellationHandle_->throwIfCancelled();
  }
  return ExpressionResult{std::move(result)};
}

// _____________________________________________________________________________
std::vector<PrefilterExprVariablePair>
GuaranteedPrefix::getPrefilterExpressionForMetadata(
    bool isNegated, bool canSkipBlocksForNegation) const {
  if (isNegated && !canSkipBlocksForNegation) {
    return {};
  }
  std::vector<PrefilterExprVariablePair> prefilterVec;
  prefilterVec.emplace_back(
      std::make_unique<prefilterExpressions::PrefixRegexExpression>(
          TripleComponent::Literal::literalWithNormalizedContent(prefix_),
          false, caseInsensitive_, literalsWithDatatypeCanMatch_,
          childIsStrExpression_),
      variable_);
  return prefilterVec;
}

}  // namespace sparqlExpression::detail
