// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2025 Hannes Baumann <baumannh@cs.uni-freiburg.de>, UFR
// 2026        Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
// 2026        Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2026        Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/sparqlExpressions/PrefilterExpressionIndex.h"

#include <absl/functional/bind_front.h>

#include "engine/sparqlExpressions/GuaranteedPrefix.h"
#include "global/ValueIdComparators.h"
#include "index/IndexImpl.h"
#include "util/ConstexprMap.h"
#include "util/Exception.h"
#include "util/OverloadCallOperator.h"

namespace prefilterExpressions {

// Return the smallest possible IRI `<>`.
static IdOrLocalVocabEntry smallestIri(const IndexImpl& index) {
  return toIdOrLocalVocabEntry(
      ad_utility::triple_component::LiteralOrIri::fromStringRepresentation(
          "<>"),
      index.getLocalVocabContext());
}

// Return the largest possible `Id` of a word of the first underlying
// vocabulary of a split vocabulary (see `SplitVocabulary`). The `Id`s of the
// words that are kept apart from it (for example, the WKT literals of a
// geo-split vocabulary) are larger, in particular, larger than those of all
// IRIs. All of these words are literals. Without a split vocabulary, there are
// no such words.
//
// NOTE: No word has this `Id` (a vocabulary is never that large), so it never
// coincides with the first or last `Id` of a block.
static Id lastIdBeforeSplitOffLiterals() {
  return Id::makeFromVocabIndex(VocabIndex::make(
      (uint64_t{1} << PolymorphicVocabulary::splitVocabularyMarkerShift) - 1));
}

// HELPER FUNCTIONS

// Create and return `std::unique_ptr<PrefilterExpression>(args...)`.
template <typename PrefilterT, typename... Args>
std::unique_ptr<PrefilterExpression> make(Args&&... args) {
  return std::make_unique<PrefilterT>(std::forward<Args>(args)...);
}

// Check for the following conditions.
// (1) All `CompressedBlockMetadata` values in `input` must be unique.
// (2) `input` must contain those `CompressedBlockMetadata` values in sorted
// order.
// (3) Columns with `column index < evaluationColumn` must contain equal
// values (`ValueId`s).
//
// NOTE: These are invariants of the block metadata of an index, which no query
// can violate, and the check is linear in the number of blocks. It is run at
// query planning time, once per prefilter evaluation, so it is only enabled
// together with the other expensive checks (like the same check in the
// constructor of `ScanSpecAndBlocks`).
static void checkRequirementsBlockMetadata(
    [[maybe_unused]] ql::span<const CompressedBlockMetadata> input,
    [[maybe_unused]] size_t evaluationColumn) {
  if constexpr (ad_utility::areExpensiveChecksEnabled) {
    CompressedRelationReader::ScanSpecAndBlocks::checkBlockMetadataInvariant(
        input, evaluationColumn);
  }
}

namespace detail {

// Merge `BlockMetadataRange blockRange` with the previous (relevant)
// `BlockMetadataRange`s.
static void mergeBlockRangeWithRanges(BlockMetadataRanges& blockRanges,
                                      const BlockMetadataRange& blockRange) {
  if (blockRange.empty()) {
    return;
  }
  if (blockRanges.empty()) {
    blockRanges.push_back(blockRange);
    return;
  }
  auto blockRangeBegin = blockRange.begin();
  BlockMetadataRange& lastBlockRange = blockRanges.back();
  AD_CORRECTNESS_CHECK(blockRangeBegin >= lastBlockRange.begin());
  if (lastBlockRange.end() >= blockRangeBegin) {
    // The blockRange intersects with previous blockRange(s).
    lastBlockRange =
        BlockMetadataRange{lastBlockRange.begin(),
                           std::max(lastBlockRange.end(), blockRange.end())};
  } else {
    // The new blockRange doesn't intersect with previous blockRange(s).
    blockRanges.push_back(blockRange);
  }
}

namespace mapping {

// Map the given `ValueIdIt beginIdIt` and `ValueIdIt endIdIt` to their
// corresponding `BlockIdIt` values and return them as `BlockMetadataRange`.
static BlockMetadataRange mapValueIdItPairToBlockRange(
    const ValueIdIt& idRangeBegin, const ValueIdIt& beginIdIt,
    const ValueIdIt& endIdIt, BlockMetadataSpan blockRange) {
  AD_CORRECTNESS_CHECK(beginIdIt <= endIdIt);
  auto blockRangeBegin = blockRange.begin();
  // Each `CompressedBlockMetadata` value contains two bounding `ValueId`s, one
  // for `firstTriple_` and `lastTriple_` respectively. `ValueIdIt idRangeBegin`
  // is the first valid iterator on our flattened `ql::span<const
  // CompressedBlockMetadata> blockRange` with respect to the contained
  // `ValueId`s.
  // `blockRange.begin()` represents the first valid iterator on our original
  // `ql::span<const CompressedBlockMetadata> blockRange`.
  //
  //  EXAMPLE
  // `CompressedBlockMetadata` view on `ql::span<const CompressedBlockMetadata>
  // blockRange`:
  // `{[1021, 1082], [1083, 1115], [1121, 1140], [1140, 1148], [1150,
  // 1158]}`. Range for `BlockMetadataIt` values.
  //
  // `ValueId` view on (flat) `ql::span<const CompressedBlockMetadata>
  // blockRange`:
  //`{1021, 1082, 1083, 1115, 1121, 1140, 1140, 1148, 1150, 1158}`.
  // Range for `ValueIdIt` values.
  //
  // Thus, we have twice as many valid `ValueIdIt`s (and indices) than
  // `BlockIdIt`s. This is why we have to divide by two in the following after
  // we calculated the respective `ValueId` index with
  // std::distance(idRangeBegin, idIt).
  auto blockOffsetBegin = std::distance(idRangeBegin, beginIdIt) / 2;
  auto blockOffsetEnd = (std::distance(idRangeBegin, endIdIt) + 1) / 2;
  AD_CORRECTNESS_CHECK(static_cast<size_t>(blockOffsetEnd) <=
                       blockRange.size());
  return {blockRangeBegin + blockOffsetBegin, blockRangeBegin + blockOffsetEnd};
}

// Map the complement on the given `ValueIdItPairs`s to their corresponding
// `BlockMetadataRange`s.
// The actual mapping is implemented by `mapValueIdItPairToBlockRange`.
BlockMetadataRanges mapValueIdItRangesToBlockItRangesComplemented(
    const std::vector<ValueIdItPair>& relevantIdRanges,
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange) {
  auto idRangeBegin = idRange.begin();
  // Vector containing the `BlockRange` mapped indices.
  BlockMetadataRanges blockRanges;
  blockRanges.reserve(relevantIdRanges.size());
  auto addRange =
      absl::bind_front(mergeBlockRangeWithRanges, std::ref(blockRanges));
  auto previousEndIt = idRange.begin();
  ql::ranges::for_each(
      relevantIdRanges, [&addRange, &idRangeBegin, &blockRange,
                         &previousEndIt](const ValueIdItPair& idItPair) {
        const auto& [beginIdIt, endIdIt] = idItPair;
        addRange(mapValueIdItPairToBlockRange(idRangeBegin, previousEndIt,
                                              beginIdIt, blockRange));
        previousEndIt = endIdIt;
      });
  addRange(mapValueIdItPairToBlockRange(idRangeBegin, previousEndIt,
                                        idRange.end(), blockRange));
  return blockRanges;
}

// Map the given `ValueIdItPair`s to their corresponding `BlockMetadataRange`s.
// The actual mapping is implemented by `mapValueIdItPairToBlockRange`.
BlockMetadataRanges mapValueIdItRangesToBlockItRanges(
    const std::vector<ValueIdItPair>& relevantIdRanges,
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange) {
  if (relevantIdRanges.empty()) {
    return {};
  }
  auto idRangeBegin = idRange.begin();
  // Vector containing the `BlockRange` mapped iterators.
  BlockMetadataRanges blockRanges;
  blockRanges.reserve(relevantIdRanges.size());
  auto addRange =
      absl::bind_front(mergeBlockRangeWithRanges, std::ref(blockRanges));
  ql::ranges::for_each(
      relevantIdRanges,
      [&addRange, &idRangeBegin, &blockRange](const ValueIdItPair& idItPair) {
        const auto& [beginIdIt, endIdIt] = idItPair;
        addRange(mapValueIdItPairToBlockRange(idRangeBegin, beginIdIt, endIdIt,
                                              blockRange));
      });
  return blockRanges;
}

}  // namespace mapping

namespace logicalOps {

// SECTION HELPER LOGICAL OPERATORS
//______________________________________________________________________________
// (1) `mergeRelevantBlockItRanges<true>` returns the `union` (`logical-or
// (||)`) of `BlockMetadataRanges r1` and `BlockMetadataRanges r2`.
// (2) `mergeRelevantBlockItRanges<false>` returns the `intersection`
// (`logical-and
// (&&)`) of `BlockMetadataRanges r1` and `BlockMetadataRanges r2`.
//
// EXAMPLE UNION
// Given input `r1` and `r2`
// `BlockMetadataRanges r1`: `[<2, 10>, <15, 16>, <20, 23>]`
// `BlockMetadataRanges r2`: `[<4, 6>, <8, 9>, <15, 22>]`
// The result is `RelevantBlocksRanges result`: `[<2, 10>, <15, 23>]`
//
// EXAMPLE INTERSECTION
// Given input `r1` and `r2`
// `BlockMetadataRanges r1`: `[<2, 10>, <15, 16>, <20, 23>]`
// `BlockMetadataRanges r2`: `[<4, 6>, <8, 9>, <15, 22>]`
// The result is
// `RelevantBlocksRanges result`: `[<4, 6>, <8, 9>, <15, 16>, <20, 22>]`
template <bool GetUnion>
BlockMetadataRanges mergeRelevantBlockItRanges(const BlockMetadataRanges& r1,
                                               const BlockMetadataRanges& r2) {
  if constexpr (GetUnion) {
    if (r1.empty() && r2.empty()) return {};
  } else {
    if (r1.empty() || r2.empty()) return {};
  }
  BlockMetadataRanges mergedRanges;
  mergedRanges.reserve(r1.size() + r2.size());
  auto addRange =
      absl::bind_front(mergeBlockRangeWithRanges, std::ref(mergedRanges));
  auto idx1 = r1.begin();
  auto idx2 = r2.begin();
  while (idx1 != r1.end() && idx2 != r2.end()) {
    auto& [idx1Begin, idx1End] = *idx1;
    auto& [idx2Begin, idx2End] = *idx2;
    if (idx1End < idx2Begin) {
      if constexpr (GetUnion) {
        addRange(*idx1);
      }
      idx1++;
    } else if (idx2End < idx1Begin) {
      if constexpr (GetUnion) {
        addRange(*idx2);
      }
      idx2++;
    } else {
      // Handle overlapping ranges.
      if constexpr (GetUnion) {
        // Add the union of r1 and r2.
        addRange(BlockMetadataRange{std::min(idx1Begin, idx2Begin),
                                    std::max(idx1End, idx2End)});
        idx1++;
        idx2++;
      } else {
        // Add the intersection of r1 and r2.
        addRange(BlockMetadataRange{std::max(idx1Begin, idx2Begin),
                                    std::min(idx1End, idx2End)});
        idx1End < idx2End ? idx1++ : idx2++;
      }
    }
  }
  if constexpr (!GetUnion) {
    return mergedRanges;
  }
  ql::ranges::for_each(idx1, r1.end(), addRange);
  ql::ranges::for_each(idx2, r2.end(), addRange);
  return mergedRanges;
}

BlockMetadataRanges getIntersectionOfBlockRanges(
    const BlockMetadataRanges& r1, const BlockMetadataRanges& r2) {
  return mergeRelevantBlockItRanges<false>(r1, r2);
}

BlockMetadataRanges getUnionOfBlockRanges(const BlockMetadataRanges& r1,
                                          const BlockMetadataRanges& r2) {
  return mergeRelevantBlockItRanges<true>(r1, r2);
}

// Combine `r1` and `r2`, which represent a semantic *disjunction* (`r1 || r2`)
// of two sub-prefilters that have both already been evaluated with the same
// `isNegated` flag. Without negation this is simply the union. Under negation,
// De Morgan's law turns the disjunction into a conjunction of the (already
// complemented) operands (`!(A || B) == !A && !B`), so the intersection is
// returned instead. This is used by prefilters that keep the blocks of a
// disjunction of datatype/value ranges, e.g. `isIri` (vocabulary IRIs *or*
// encoded IRIs) and `isLiteral` (inlined *or* non-inlined literals).
static BlockMetadataRanges getNegationAwareUnionOfBlockRanges(
    const BlockMetadataRanges& r1, const BlockMetadataRanges& r2,
    bool isNegated) {
  return isNegated ? getIntersectionOfBlockRanges(r1, r2)
                   : getUnionOfBlockRanges(r1, r2);
}

// The same for a semantic *conjunction* (`r1 && r2`), which is the
// intersection without negation and the union under negation. This is used for
// the vocabulary IRIs, which lie between the literals of the first and those of
// the other underlying vocabularies of a split vocabulary.
static BlockMetadataRanges getNegationAwareIntersectionOfBlockRanges(
    const BlockMetadataRanges& r1, const BlockMetadataRanges& r2,
    bool isNegated) {
  return isNegated ? getUnionOfBlockRanges(r1, r2)
                   : getIntersectionOfBlockRanges(r1, r2);
}
}  // namespace logicalOps
}  // namespace detail

// Return the ranges of the blocks whose first and last `ValueId` have different
// datatypes, and of the blocks that contain words of a secondary vocabulary.
// All of these blocks are kept by every prefilter.
static BlockMetadataRanges getRangesMixedDatatypeBlocks(
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange) {
  using enum Datatype;
  if (idRange.empty()) {
    return {};
  }
  AD_CORRECTNESS_CHECK(idRange.size() % 2 == 0);

  // `LocalVocabIndex` IDs are interleaved with the IDs of both vocabularies, so
  // they belong to the run of `VocabIndex` or of `SecondaryVocabIndex`,
  // depending on their position relative to the first word of the secondary
  // vocabulary.
  static constexpr auto firstSecondaryVocabId =
      ValueId::makeFromSecondaryVocabIndex(SecondaryVocabIndex::make(0));
  auto group = [](const ValueId& id) {
    auto datatype = id.getDatatype();
    if (datatype != LocalVocabIndex) {
      return datatype;
    }
    return id < firstSecondaryVocabId ? VocabIndex : SecondaryVocabIndex;
  };

  // Find the end of each run of IDs with the same datatype by binary search. A
  // block has mixed datatypes if and only if a run ends between its first ID
  // (even position) and its last ID (odd position).
  //
  // NOTE: The IDs in `idRange` (the first and last ID of each block) are
  // sorted, and the datatype is the most significant part of an ID, so the IDs
  // of each datatype form one run. This takes time O(#datatypes * log #blocks)
  // instead of one pass over all blocks, which matters for the query planning
  // time when a relation has millions of blocks.
  std::vector<ValueIdItPair> mixedDatatypeRanges;
  auto begin = idRange.begin();
  auto end = idRange.end();
  auto runBegin = begin;
  while (runBegin != end) {
    auto currentGroup = group(*runBegin);
    auto runEnd = ql::ranges::partition_point(
        runBegin, end, [&group, currentGroup](const ValueId& id) {
          return group(id) == currentGroup;
        });
    if (currentGroup == SecondaryVocabIndex) {
      // Keep all blocks of this run. The IDs of the secondary vocabulary (and
      // the local vocab entries stored in it) are sorted by their insertion
      // order and not by their string value (see
      // `index/vocabulary/SecondaryVocabulary.h`), so a prefilter that compares
      // by the string value cannot judge them.
      mixedDatatypeRanges.emplace_back(runBegin, runEnd);
    }
    if (runEnd != end && (runEnd - begin) % 2 == 1) {
      mixedDatatypeRanges.emplace_back(std::prev(runEnd), runEnd);
    }
    runBegin = runEnd;
  }
  return detail::mapping::mapValueIdItRangesToBlockItRanges(
      mixedDatatypeRanges, idRange, blockRange);
}

// Return `CompOp`s as string.
static std::string getRelationalOpStr(const CompOp relOp) {
  using enum CompOp;
  switch (relOp) {
    case LT:
      return "LT(<)";
    case LE:
      return "LE(<=)";
    case EQ:
      return "EQ(=)";
    case NE:
      return "NE(!=)";
    case GE:
      return "GE(>=)";
    case GT:
      return "GT(>)";
    default:
      return absl::StrCat("Undefined CompOp value: ", static_cast<int>(relOp),
                          ".");
  }
}

// Return `Datatype`s (for `isDatatype` pre-filter) as string.
static std::string getDatatypeIsTypeStr(const IsDatatype isDtype) {
  using enum IsDatatype;
  switch (isDtype) {
    case IRI:
      return "Iri";
    case BLANK:
      return "Blank";
    case LITERAL:
      return "Literal";
    case NUMERIC:
      return "Numeric";
    case ENCODED_IRI:
      return "EncodedIri";
    case GEO_POINT:
      return "GeoPoint";
    default:      // LCOV_EXCL_LINE
      AD_FAIL();  // LCOV_EXCL_LINE
  }
}

// Return `LogicalOperator`s as string.
static std::string getLogicalOpStr(const LogicalOperator logOp) {
  using enum LogicalOperator;
  switch (logOp) {
    case AND:
      return "AND(&&)";
    case OR:
      return "OR(||)";
    default:      // LCOV_EXCL_LINE
      AD_FAIL();  // LCOV_EXCL_LINE
  }
}

// CUSTOM VALUE-ID ACCESS (STRUCT) OPERATOR

// Enables access to the i-th `ValueId` regarding our containerized
// `ql::span<const CompressedBlockMetadata> inputSpan`.
// Each `CompressedBlockMetadata` value holds exactly two bound `ValueId`s (one
// in `firstTriple_` and `lastTriple_` respectively) over the specified column
// `evaluationColumn_`.
// Thus, the valid index range over `i` is `[0, 2 * inputSpan.size())`.
ValueId AccessValueIdFromBlockMetadata::operator()(
    BlockMetadataSpan randomAccessContainer, uint64_t i) const {
  const CompressedBlockMetadata& block = randomAccessContainer[i / 2];
  return i % 2 == 0 ? block.firstTriple_.getId(evaluationColumn_)
                    : block.lastTriple_.getId(evaluationColumn_);
}

// SECTION PREFILTER EXPRESSION (BASE CLASS)

BlockMetadataRanges PrefilterExpression::evaluate(
    const IndexImpl& index, BlockMetadataSpan blockRange,
    size_t evaluationColumn) const {
  if (blockRange.size() < 3) {
    return {{blockRange.begin(), blockRange.end()}};
  }

  std::optional<BlockMetadataRange> firstBlockRange = std::nullopt;
  std::optional<BlockMetadataRange> lastBlockRange = std::nullopt;
  if (blockRange.front().containsInconsistentTriples(evaluationColumn)) {
    firstBlockRange = {blockRange.begin(), std::next(blockRange.begin())};
    blockRange = blockRange.subspan(1);
  }
  if (blockRange.back().containsInconsistentTriples(evaluationColumn)) {
    lastBlockRange = {std::prev(blockRange.end()), blockRange.end()};
    blockRange = blockRange.subspan(0, blockRange.size() - 1);
  }

  BlockMetadataRanges result;
  if (!blockRange.empty()) {
    checkRequirementsBlockMetadata(blockRange, evaluationColumn);
    AccessValueIdFromBlockMetadata accessValueIdOp(evaluationColumn);
    ValueIdSubrange idRange{
        ValueIdIt{&blockRange, 0, accessValueIdOp},
        ValueIdIt{&blockRange, blockRange.size() * 2, accessValueIdOp}};
    result = detail::logicalOps::mergeRelevantBlockItRanges<true>(
        evaluateImpl(index, idRange, blockRange, false),
        // always add mixed datatype blocks
        getRangesMixedDatatypeBlocks(idRange, blockRange));
  }

  if (firstBlockRange.has_value()) {
    result.insert(result.begin(), firstBlockRange.value());
  }
  if (lastBlockRange.has_value()) {
    result.push_back(lastBlockRange.value());
  }
  return result;
}

//______________________________________________________________________________
ValueId PrefilterExpression::getValueIdFromIdOrLocalVocabEntry(
    const IdOrLocalVocabEntry& referenceValue, LocalVocab& vocab) {
  return std::visit(ad_utility::OverloadCallOperator{
                        [](const ValueId& referenceId) { return referenceId; },
                        [&vocab](const LocalVocabEntry& referenceLVE) {
                          return Id::makeFromLocalVocabIndex(
                              vocab.getIndexAndAddIfNotContained(referenceLVE));
                        }},
                    referenceValue);
}

// SECTION PREFIX-REGEX

//______________________________________________________________________________
std::unique_ptr<PrefilterExpression> PrefixRegexExpression::logicalComplement()
    const {
  return make<PrefixRegexExpression>(prefixLiteral_, !isNegated_,
                                     caseInsensitive_, keepSplitOffLiterals_,
                                     appliedToStr_);
}

//______________________________________________________________________________
bool PrefixRegexExpression::operator==(const PrefilterExpression& other) const {
  const auto* otherPrefixRegex =
      dynamic_cast<const PrefixRegexExpression*>(&other);
  if (!otherPrefixRegex) {
    return false;
  }
  return isNegated_ == otherPrefixRegex->isNegated_ &&
         caseInsensitive_ == otherPrefixRegex->caseInsensitive_ &&
         keepSplitOffLiterals_ == otherPrefixRegex->keepSplitOffLiterals_ &&
         appliedToStr_ == otherPrefixRegex->appliedToStr_ &&
         prefixLiteral_ == otherPrefixRegex->prefixLiteral_;
}

//______________________________________________________________________________
std::unique_ptr<PrefilterExpression> PrefixRegexExpression::clone() const {
  return make<PrefixRegexExpression>(*this);
}

//______________________________________________________________________________
std::string PrefixRegexExpression::asString(
    [[maybe_unused]] size_t depth) const {
  return absl::StrCat(
      "Prefilter PrefixRegexExpression with prefix ",
      prefixLiteral_.toStringRepresentation(),
      ".\nExpression is negated: ", isNegated_ ? "true.\n" : "false.\n",
      caseInsensitive_ ? "Case-insensitive.\n" : "",
      keepSplitOffLiterals_ ? "Keeps split-off literals.\n" : "",
      appliedToStr_ ? "Applied to STR().\n" : "");
}

// Return the prefilter `?var > Id(prev("prefix)) && ?var < Id(next("prefix))`
// for the vocab entries in `[lowerVocabIndex, upperVocabIndex)`, the prefix
// range of a "prefix".
static std::unique_ptr<PrefilterExpression> makePrefixRangeExpression(
    const IndexImpl& index, VocabIndex lowerVocabIndex,
    VocabIndex upperVocabIndex, const Id& beginIdIri) {
  const auto& lowerIdVocab = Id::makeFromVocabIndex(lowerVocabIndex);
  // Set expression associated with the lower reference.
  auto lowerRefExpr = lowerVocabIndex.get() == 0
                          ? make<GreaterEqualExpression>(lowerIdVocab)
                          : make<GreaterThanExpression>(Id::makeFromVocabIndex(
                                lowerVocabIndex.decremented()));
  // Set expression associated with the upper reference.
  auto upperRefExpr =
      upperVocabIndex.get() == index.getVocab().size()
          ? make<LessThanExpression>(beginIdIri)
          : make<LessThanExpression>(Id::makeFromVocabIndex(upperVocabIndex));
  return make<AndExpression>(std::move(lowerRefExpr), std::move(upperRefExpr));
}

// Defined below.
static BlockMetadataRanges getRangesForDatatypes(
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange,
    const bool isNegated, ql::span<const Datatype> datatypes);

// All datatypes except `Undefined` and those of the entries of the vocabulary
// and the local vocab.
//
// NOTE: If you add a datatype, add it here, otherwise a prefix filter on
// `STR(?var)` skips the blocks with its values.
static constexpr std::array otherDatatypesWithString{
    Datatype::Bool,
    Datatype::Int,
    Datatype::Double,
    Datatype::SecondaryVocabIndex,
    Datatype::TextRecordIndex,
    Datatype::Date,
    Datatype::GeoPoint,
    Datatype::WordVocabIndex,
    Datatype::BlankNodeIndex,
    Datatype::EncodedVal,
    Datatype::TripleTermIndex};
static_assert(otherDatatypesWithString.size() + 3 ==
              qlever::enumSize<Datatype>);

//______________________________________________________________________________
BlockMetadataRanges PrefixRegexExpression::evaluateOnStr(
    const IndexImpl& index, std::string_view prefix, bool caseInsensitive,
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange) {
  const auto& vocab = index.getVocab();
  using detail::logicalOps::getUnionOfBlockRanges;
  BlockMetadataRanges result;
  auto addBlocksOf = [&](const PrefilterExpression& expression) {
    result = getUnionOfBlockRanges(
        result, expression.evaluateImpl(index, idRange, blockRange, false));
  };

  // The ranges of the prefix, which together contain all words that start
  // with it. With an order by collation, a range also contains other words,
  // and several prefixes are needed to cover all words because of
  // contractions (see `getPrefixesCoveringExtensions`). The lower bound of a
  // range is the `Id` of the previous word because of the local vocab entries
  // between that word and the first word of the range (which can start with
  // the prefix). A range that extends to the end of the vocabulary has no
  // upper bound for the same reason.
  const auto& comparator = vocab.getCaseComparator();
  bool rangesAreExact = comparator.hasExactPrefixRanges('"');
  std::vector<std::string> coveringPrefixes;
  if (!rangesAreExact || comparator.usesCollationForLanguageTags()) {
    for (const auto& coveringPrefix :
         vocab.getLocaleManager().getPrefixesCoveringExtensions(prefix)) {
      coveringPrefixes.emplace_back(coveringPrefix);
    }
  }
  std::vector<std::pair<VocabIndex, VocabIndex>> ranges;
  auto addRange = [&ranges](const auto& prefixRanges) {
    ranges.push_back(prefixRanges.ranges().front());
  };
  if (rangesAreExact) {
    addRange(vocab.prefixRanges(absl::StrCat("\"", prefix)));
    addRange(vocab.prefixRangesOfLiteralsWithDatatype(prefix));
    addRange(vocab.prefixRanges(absl::StrCat("<", prefix)));
  } else {
    // NOTE: With the legacy order, all literals are in the first range.
    for (const auto& coveringPrefix : coveringPrefixes) {
      addRange(vocab.prefixRanges(absl::StrCat("\"", coveringPrefix)));
      addRange(vocab.prefixRanges(absl::StrCat("<", coveringPrefix)));
    }
  }
  // Literals with a language tag that are sorted by collation have ranges of
  // their own.
  if (comparator.usesCollationForLanguageTags()) {
    for (const auto& coveringPrefix : coveringPrefixes) {
      addRange(vocab.prefixRangesOfLiteralsWithLanguageTag(coveringPrefix));
    }
  }
  for (auto [lower, upper] : ranges) {
    auto lowerExpr =
        lower.get() == 0
            ? make<GreaterEqualExpression>(Id::makeFromVocabIndex(lower))
            : make<GreaterThanExpression>(
                  Id::makeFromVocabIndex(lower.decremented()));
    if (upper.get() == vocab.size()) {
      addBlocksOf(*lowerExpr);
    } else {
      addBlocksOf(AndExpression{
          std::move(lowerExpr),
          make<LessThanExpression>(Id::makeFromVocabIndex(upper))});
    }
  }

  // The words after the IRIs (for example, the WKT literals that a split
  // vocabulary keeps apart) are not in one of the ranges above.
  addBlocksOf(GreaterEqualExpression{
      Id::makeFromVocabIndex(vocab.getRangeOfIris().second)});

  // Values of all other datatypes can also have a string that starts with the
  // prefix, for example, the number 123 for the prefix "12". Some datatypes
  // can be excluded by the first character of the prefix, and the IRIs that
  // are encoded in the `Id` by the prefixes of their patterns (both only if
  // the case matters).
  std::vector<Datatype> otherDatatypes;
  for (auto datatype : otherDatatypesWithString) {
    using namespace sparqlExpression::detail;
    if (caseInsensitive ||
        (canStringOfDatatypeStartWith(datatype, prefix) &&
         (datatype != Datatype::EncodedVal ||
          canEncodedIriStartWith(index.encodedIriManager(), prefix)))) {
      otherDatatypes.push_back(datatype);
    }
  }
  return getUnionOfBlockRanges(
      result,
      getRangesForDatatypes(idRange, blockRange, false, otherDatatypes));
}

//______________________________________________________________________________
BlockMetadataRanges PrefixRegexExpression::evaluateImpl(
    const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange, bool getTotalComplement) const {
  auto result =
      evaluateOnPrefixRanges(index, idRange, blockRange, getTotalComplement);
  if (!keepSplitOffLiterals_) {
    return result;
  }
  return detail::logicalOps::getUnionOfBlockRanges(
      result, GreaterThanExpression(lastIdBeforeSplitOffLiterals())
                  .evaluateImpl(index, idRange, blockRange, false));
}

//______________________________________________________________________________
BlockMetadataRanges PrefixRegexExpression::evaluateOnPrefixRanges(
    const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange, bool getTotalComplement) const {
  static_assert(Datatype::LocalVocabIndex > Datatype::VocabIndex);
  static_assert(Vocab::PrefixRanges::Ranges{}.size() == 1);
  // The local vocab holds at most the one prefix word, so it needs no memory
  // limit.
  LocalVocab localVocab{ad_utility::makeUnlimitedAllocator<Id>()};
  const auto& vocab = index.getVocab();
  auto getVocabRange = [&vocab](std::string_view prefix) {
    return vocab.prefixRanges(absl::StrCat("\"", prefix)).ranges().front();
  };
  const auto& beginIdIri =
      getValueIdFromIdOrLocalVocabEntry(smallestIri(index), localVocab);
  std::string_view prefix = prefixLiteral_.getContent();
  if (caseInsensitive_) {
    // The case-invariant prefix is the one of the collation. It is not valid
    // for words that are compared by codepoints, so no block is skipped then.
    prefix =
        vocab.getCaseComparator().usesCollationForLanguageTags()
            ? std::string_view{}
            : vocab.getLocaleManager().getLongestPrefixWithCaseInvariantSortKey(
                  prefix);
    // An empty prefix restricts nothing, so all blocks are kept.
    if (prefix.empty()) {
      return {BlockMetadataRange{blockRange.begin(), blockRange.end()}};
    }
  }

  // On `STR(?var)`, the blocks of the negation that can be skipped are those
  // with only literals from the exact range of the prefix (the string of each
  // of them starts with the prefix). All other values are kept, in particular
  // the IRIs. With an order by codepoints, the case-invariant prefix from above
  // is not valid.
  if (appliedToStr_) {
    bool rangesAreExact = vocab.getCaseComparator().hasExactPrefixRanges('"');
    BlockMetadataRanges allBlocks{
        BlockMetadataRange{blockRange.begin(), blockRange.end()}};
    if (getTotalComplement || prefix.empty() ||
        (caseInsensitive_ && rangesAreExact) ||
        (isNegated_ && (!rangesAreExact || caseInsensitive_))) {
      return allBlocks;
    }
    if (isNegated_) {
      auto [lowerVocabIndex, upperVocabIndex] = getVocabRange(prefix);
      if (lowerVocabIndex == upperVocabIndex) {
        return allBlocks;
      }
      // NOTE: The comparisons only hold for the entries of the vocabulary and
      // the local vocab, so the values of all other datatypes are added.
      return detail::logicalOps::getUnionOfBlockRanges(
          OrExpression(
              make<LessThanExpression>(Id::makeFromVocabIndex(lowerVocabIndex)),
              make<GreaterThanExpression>(
                  Id::makeFromVocabIndex(upperVocabIndex.decremented())))
              .evaluateImpl(index, idRange, blockRange, false),
          getRangesForDatatypes(idRange, blockRange, false,
                                otherDatatypesWithString));
    }
    return evaluateOnStr(index, prefix, caseInsensitive_, idRange, blockRange);
  }

  // The `vocab.prefixRanges` returns the correct bounds only for preindexed
  // vocab entries, there might be local vocab entries in `(lowerVocabIndex-1,
  // lowerVocabIndex]` which still match the prefix.
  if (isNegated_) {
    auto [lowerVocabIndex, upperVocabIndex] = getVocabRange(prefix);
    // An empty range at the begin of the vocabulary excludes nothing.
    auto upperRefExpr =
        upperVocabIndex.get() == 0
            ? make<GreaterEqualExpression>(
                  Id::makeFromVocabIndex(upperVocabIndex))
            : make<GreaterThanExpression>(
                  Id::makeFromVocabIndex(upperVocabIndex.decremented()));
    // Case of a negated prefix check like `!ql:prefix-match(?var, "prefix")`.
    // Prefilter ?var >= Id(next("prefix)) || ?var < Id("prefix).
    return OrExpression(
               make<LessThanExpression>(
                   Id::makeFromVocabIndex(lowerVocabIndex)),
               make<AndExpression>(std::move(upperRefExpr),
                                   make<LessThanExpression>(beginIdIri)))
        .evaluateImpl(index, idRange, blockRange, getTotalComplement);
  }

  // Case `STRSTARTS(?var, "prefix")`, `REGEX(?var, "^prefix")`, or
  // `ql:prefix-match(?var, "prefix")`.
  // Prefilter ?var > Id(prev("prefix)) && ?var < Id(next("prefix)) for each of
  // the prefixes whose ranges together contain all matching vocab entries
  // (more than one only because of contractions, see
  // `getPrefixesCoveringExtensions`).
  BlockMetadataRanges result;
  for (const auto& coveringPrefix :
       vocab.getLocaleManager().getPrefixesCoveringExtensions(prefix)) {
    std::vector ranges{getVocabRange(coveringPrefix)};
    // With a block of their own, the literals with a datatype have a second
    // range (a `REGEX` also matches their content).
    if (!vocab.getCaseComparator().usesLegacyVocabularyOrder()) {
      ranges.push_back(vocab.prefixRangesOfLiteralsWithDatatype(coveringPrefix)
                           .ranges()
                           .front());
    }
    if (vocab.getCaseComparator().usesCollationForLanguageTags()) {
      ranges.push_back(
          vocab.prefixRangesOfLiteralsWithLanguageTag(coveringPrefix)
              .ranges()
              .front());
    }
    for (auto [lowerVocabIndex, upperVocabIndex] : ranges) {
      result = detail::logicalOps::getUnionOfBlockRanges(
          result,
          makePrefixRangeExpression(index, lowerVocabIndex, upperVocabIndex,
                                    beginIdIri)
              ->evaluateImpl(index, idRange, blockRange, getTotalComplement));
    }
  }
  return result;
}

// SECTION RELATIONAL OPERATIONS

//______________________________________________________________________________
template <CompOp Comparison>
std::unique_ptr<PrefilterExpression>
RelationalExpression<Comparison>::logicalComplement() const {
  using enum CompOp;
  using namespace ad_utility;
  using P = ConstexprMapPair<CompOp, CompOp>;
  // The complementation logic implemented with the following mapping
  // procedure:
  // (1) ?var < referenceValue -> ?var >= referenceValue
  // (2) ?var <= referenceValue -> ?var > referenceValue
  // (3) ?var >= referenceValue -> ?var < referenceValue
  // (4) ?var > referenceValue -> ?var <= referenceValue
  // (5) ?var = referenceValue -> ?var != referenceValue
  // (6) ?var != referenceValue -> ?var = referenceValue
  constexpr size_t numCompOps = qlever::enumSize<CompOp>;
  constexpr ConstexprMap<CompOp, CompOp, numCompOps> complementMap(
      std::array<P, numCompOps>{P{LT, GE}, P{LE, GT}, P{GE, LT}, P{GT, LE},
                                P{EQ, NE}, P{NE, EQ}});
  return make<RelationalExpression<complementMap.at(Comparison)>>(
      rightSideReferenceValue_);
}

//______________________________________________________________________________
template <CompOp Comparison>
BlockMetadataRanges RelationalExpression<Comparison>::evaluateImpl(
    [[maybe_unused]] const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange, bool getTotalComplement) const {
  using namespace valueIdComparators;
  // If `rightSideReferenceValue_` contains a `LocalVocabEntry` value, we use
  // the here created `LocalVocab` to retrieve a corresponding `ValueId`. It
  // holds at most this one word, so it needs no memory limit.
  LocalVocab localVocab{ad_utility::makeUnlimitedAllocator<Id>()};
  auto referenceId =
      getValueIdFromIdOrLocalVocabEntry(rightSideReferenceValue_, localVocab);
  // Compute the ranges of the block boundary IDs (`idRange` holds the first
  // and the last ID of each block) that satisfy the comparison, and map them
  // to blocks.
  //
  // NOTE: A range is empty if the reference value lies between two
  // consecutive boundary IDs, neither of which satisfies the comparison. If
  // these are the first and the last ID of the same block, that block can
  // still contain matching values, so empty ranges must be kept (last
  // argument `false`). Besides `=`, this happens for a block that spans the
  // boundary between non-negative and negative numbers, which are sorted after
  // the non-negative ones: for `> 63000`, a block with the first ID 62950 and
  // the last ID -10 yields an empty range but may contain 70000.
  // `mapValueIdItPairToBlockRange` maps an empty range at a block's last ID to
  // that block, and one at a block's first ID to no block.
  auto relevantIdRanges = getRangesForId(idRange.begin(), idRange.end(),
                                         referenceId, Comparison, false);
  return getTotalComplement
             ? detail::mapping::mapValueIdItRangesToBlockItRangesComplemented(
                   relevantIdRanges, idRange, blockRange)
             : detail::mapping::mapValueIdItRangesToBlockItRanges(
                   relevantIdRanges, idRange, blockRange);
}

//______________________________________________________________________________
template <CompOp Comparison>
bool RelationalExpression<Comparison>::operator==(
    const PrefilterExpression& other) const {
  const auto* otherRelational =
      dynamic_cast<const RelationalExpression<Comparison>*>(&other);
  if (!otherRelational) {
    return false;
  }
  return rightSideReferenceValue_ == otherRelational->rightSideReferenceValue_;
}

//______________________________________________________________________________
template <CompOp Comparison>
std::unique_ptr<PrefilterExpression> RelationalExpression<Comparison>::clone()
    const {
  return make<RelationalExpression<Comparison>>(rightSideReferenceValue_);
}

//______________________________________________________________________________
template <CompOp Comparison>
std::string RelationalExpression<Comparison>::asString(
    [[maybe_unused]] size_t depth) const {
  auto referenceValueToString = [](std::stringstream& stream,
                                   const IdOrLocalVocabEntry& referenceValue) {
    std::visit(
        ad_utility::OverloadCallOperator{
            [&stream](const ValueId& referenceId) { stream << referenceId; },
            [&stream](const LocalVocabEntry& referenceValue) {
              stream << referenceValue.toStringRepresentation();
            }},
        referenceValue);
  };

  std::stringstream stream;
  stream << "Prefilter RelationalExpression<" << getRelationalOpStr(Comparison)
         << ">\nreferenceValue_ : ";
  referenceValueToString(stream, rightSideReferenceValue_);
  stream << " ." << std::endl;
  return stream.str();
}

// SECTION ISDATATYPE
//______________________________________________________________________________
// Remark: The current `logicalComplement` implementation retrieves the full
// complement w.r.t. the datatypes defined and represented by the `ValueId`
// space.
template <IsDatatype Datatype>
std::unique_ptr<PrefilterExpression>
IsDatatypeExpression<Datatype>::logicalComplement() const {
  return make<IsDatatypeExpression<Datatype>>(!isNegated_);
}

//______________________________________________________________________________
template <IsDatatype Datatype>
std::unique_ptr<PrefilterExpression> IsDatatypeExpression<Datatype>::clone()
    const {
  return make<IsDatatypeExpression<Datatype>>(*this);
}

//______________________________________________________________________________
template <IsDatatype Datatype>
bool IsDatatypeExpression<Datatype>::operator==(
    const PrefilterExpression& other) const {
  const auto* otherIsDatatype =
      dynamic_cast<const IsDatatypeExpression<Datatype>*>(&other);
  if (!otherIsDatatype) {
    return false;
  }
  return isNegated_ == otherIsDatatype->isNegated_;
}

//______________________________________________________________________________
template <IsDatatype Datatype>
std::string IsDatatypeExpression<Datatype>::asString(
    [[maybe_unused]] size_t depth) const {
  return absl::StrCat(
      "Prefilter IsDatatypeExpression:", "\nPrefilter for datatype: ",
      getDatatypeIsTypeStr(Datatype),
      "\nis negated: ", isNegated_ ? "true" : "false", ".\n");
}

//______________________________________________________________________________
static BlockMetadataRanges getRangesForDatatypes(
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange,
    const bool isNegated, ql::span<const Datatype> datatypes) {
  std::vector<ValueIdItPair> relevantRanges;
  for (Datatype datatype : datatypes) {
    relevantRanges.emplace_back(valueIdComparators::getRangeForDatatype(
        idRange.begin(), idRange.end(), datatype));
  }
  // Sort and remove overlapping ranges.
  relevantRanges =
      valueIdComparators::detail::simplifyRanges(std::move(relevantRanges));
  return isNegated
             ? detail::mapping::mapValueIdItRangesToBlockItRangesComplemented(
                   relevantRanges, idRange, blockRange)
             : detail::mapping::mapValueIdItRangesToBlockItRanges(
                   relevantRanges, idRange, blockRange);
}

//______________________________________________________________________________
// `BLANK`, `NUMERIC`, `ENCODED_IRI`, and `GEO_POINT` hold for exactly the
// `Id`s of their datatypes (for `GEO_POINT`, the WKT literals of the vocabulary
// are not points), see `getDatatypes`. `IRI` and `LITERAL` are specialized
// below.
template <IsDatatype Datatype>
BlockMetadataRanges IsDatatypeExpression<Datatype>::evaluateImpl(
    [[maybe_unused]] const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange,
    [[maybe_unused]] bool getTotalComplement) const {
  return getRangesForDatatypes(idRange, blockRange, isNegated_,
                               getDatatypes<Datatype>());
}

//______________________________________________________________________________
template <>
BlockMetadataRanges IsDatatypeExpression<IsDatatype::IRI>::evaluateImpl(
    const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange,
    [[maybe_unused]] bool getTotalComplement) const {
  // IRIs are represented in several disjoint `ValueId` ranges, two of which are
  // handled here: regular vocabulary IRIs (datatype
  // `VocabIndex`/`LocalVocabIndex`) and encoded IRIs (datatype `EncodedVal`).
  // We therefore have to keep the blocks for *both* representations.
  //
  // The IRIs of a secondary vocabulary (datatype `SecondaryVocabIndex`, see
  // `index/vocabulary/SecondaryVocabulary.h`) form a third range, which is
  // covered by neither of the two below. This is fine, because all blocks
  // that contain words of a secondary vocabulary are kept by every prefilter
  // (see `getRangesMixedDatatypeBlocks`).
  //
  // (1) Vocabulary IRIs: Ids containing LITERAL values precede IRI related Ids
  // in order. The smallest possible IRI is represented by "<>", we use its
  // corresponding ValueId later on as a lower bound. The upper bound excludes
  // the literals that a split vocabulary keeps apart (see
  // `lastIdBeforeSplitOffLiterals`).
  auto vocabIriRanges =
      detail::logicalOps::getNegationAwareIntersectionOfBlockRanges(
          make<GreaterThanExpression>(smallestIri(index))
              ->evaluateImpl(index, idRange, blockRange, isNegated_),
          make<LessEqualExpression>(lastIdBeforeSplitOffLiterals())
              ->evaluateImpl(index, idRange, blockRange, isNegated_),
          isNegated_);
  // (2) Encoded IRIs: These sort *after* all vocabulary IRIs, so the `> <>`
  // prefilter above does not cover them and we have to add their datatype range
  // explicitly. Otherwise, blocks that consist entirely of encoded IRIs would
  // be incorrectly pruned.
  auto encodedIriRanges = getRangesForDatatypes(
      idRange, blockRange, isNegated_, getDatatypes<IsDatatype::IRI>());
  // `IRI = vocabIri || encodedIri` (an intersection under negation, see the
  // helper for details).
  return detail::logicalOps::getNegationAwareUnionOfBlockRanges(
      vocabIriRanges, encodedIriRanges, isNegated_);
}

//______________________________________________________________________________
template <>
BlockMetadataRanges IsDatatypeExpression<IsDatatype::LITERAL>::evaluateImpl(
    const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange,
    [[maybe_unused]] bool getTotalComplement) const {
  // For pre-filtering LITERAL related ValueIds we use the ValueId representing
  // the beginning of IRI values as an upper bound and add all the value types
  // that are literals inlined into a compact representation, as well as the
  // literals that a split vocabulary keeps apart (see
  // `lastIdBeforeSplitOffLiterals`).
  //
  // TODO<joka921> Just as for `IsDatatype::IRI` above, the literals of a
  // secondary vocabulary are not covered, because their `Id`s sort after the
  // `< <>` bound that is used here. See the note there.
  auto inlinedRanges = getRangesForDatatypes(
      idRange, blockRange, isNegated_, getDatatypes<IsDatatype::LITERAL>());
  auto nonInlinedRanges =
      make<LessThanExpression>(smallestIri(index))
          ->evaluateImpl(index, idRange, blockRange, isNegated_);
  auto splitOffRanges =
      make<GreaterThanExpression>(lastIdBeforeSplitOffLiterals())
          ->evaluateImpl(index, idRange, blockRange, isNegated_);

  // `LITERAL = inlined || nonInlined || splitOff` (an intersection under
  // negation, see the helper for details).
  using detail::logicalOps::getNegationAwareUnionOfBlockRanges;
  return getNegationAwareUnionOfBlockRanges(
      getNegationAwareUnionOfBlockRanges(inlinedRanges, nonInlinedRanges,
                                         isNegated_),
      splitOffRanges, isNegated_);
}

// SECTION IS-IN-EXPRESSION (and NOT-IS-IN-EXPRESSION)
//______________________________________________________________________________
std::unique_ptr<PrefilterExpression> IsInExpression::logicalComplement() const {
  return make<IsInExpression>(referenceValues_, !isNegated_);
}

//______________________________________________________________________________
bool IsInExpression::operator==(const PrefilterExpression& other) const {
  const auto* otherIsIn = dynamic_cast<const IsInExpression*>(&other);
  if (!otherIsIn) {
    return false;
  }

  return isNegated_ == otherIsIn->isNegated_ &&
         ql::ranges::equal(referenceValues_, otherIsIn->referenceValues_);
}

//______________________________________________________________________________
std::unique_ptr<PrefilterExpression> IsInExpression::clone() const {
  return make<IsInExpression>(*this);
}

//______________________________________________________________________________
std::string IsInExpression::asString([[maybe_unused]] size_t depth) const {
  return absl::StrCat(
      "Prefilter IsInExpression\nisNegated: ", isNegated_ ? "true" : "false",
      "\nWith the following number of reference values: ",
      referenceValues_.size());
}

//______________________________________________________________________________
BlockMetadataRanges IsInExpression::evaluateImpl(
    const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange,
    [[maybe_unused]] bool getTotalComplement) const {
  if (referenceValues_.empty()) {
    if (!isNegated_) {
      return {};
    }
    return {{blockRange.begin(), blockRange.end()}};
  }

  // Construct PrefilterExpression: refVal1 || refVal2 || ... || refValN.
  auto prefilterExpr = ::ranges::fold_left_first(
      referenceValues_ | ::ranges::views::transform([](auto&& refVal) {
        return make<EqualExpression>(AD_FWD(refVal));
      }),
      [this](auto&& c1, auto&& c2) {
        return isNegated_ ? make<AndExpression>(AD_FWD(c1), AD_FWD(c2))
                          : make<OrExpression>(AD_FWD(c1), AD_FWD(c2));
      });

  return prefilterExpr.value()->evaluateImpl(index, idRange, blockRange,
                                             isNegated_);
}

// SECTION LOGICAL OPERATIONS

//______________________________________________________________________________
template <LogicalOperator Operation>
std::unique_ptr<PrefilterExpression>
LogicalExpression<Operation>::logicalComplement() const {
  using enum LogicalOperator;
  // Source De-Morgan's laws: De Morgan's laws, Wikipedia.
  // Reference: https://en.wikipedia.org/wiki/De_Morgan%27s_laws
  if constexpr (Operation == OR) {
    // De Morgan's law: not (A or B) = (not A) and (not B)
    return make<AndExpression>(child1_->logicalComplement(),
                               child2_->logicalComplement());
  } else {
    static_assert(Operation == AND);
    // De Morgan's law: not (A and B) = (not A) or (not B)
    return make<OrExpression>(child1_->logicalComplement(),
                              child2_->logicalComplement());
  }
}

//______________________________________________________________________________
template <LogicalOperator Operation>
BlockMetadataRanges LogicalExpression<Operation>::evaluateImpl(
    const IndexImpl& index, const ValueIdSubrange& idRange,
    BlockMetadataSpan blockRange, bool getTotalComplement) const {
  using enum LogicalOperator;
  if constexpr (Operation == AND) {
    return detail::logicalOps::mergeRelevantBlockItRanges<false>(
        child1_->evaluateImpl(index, idRange, blockRange, getTotalComplement),
        child2_->evaluateImpl(index, idRange, blockRange, getTotalComplement));
  } else {
    static_assert(Operation == OR);
    return detail::logicalOps::mergeRelevantBlockItRanges<true>(
        child1_->evaluateImpl(index, idRange, blockRange, getTotalComplement),
        child2_->evaluateImpl(index, idRange, blockRange, getTotalComplement));
  }
}

//______________________________________________________________________________
template <LogicalOperator Operation>
bool LogicalExpression<Operation>::operator==(
    const PrefilterExpression& other) const {
  const auto* otherlogical =
      dynamic_cast<const LogicalExpression<Operation>*>(&other);
  if (!otherlogical) {
    return false;
  }
  return *child1_ == *otherlogical->child1_ &&
         *child2_ == *otherlogical->child2_;
}

//______________________________________________________________________________
template <LogicalOperator Operation>
std::unique_ptr<PrefilterExpression> LogicalExpression<Operation>::clone()
    const {
  return make<LogicalExpression<Operation>>(child1_->clone(), child2_->clone());
}

//______________________________________________________________________________
template <LogicalOperator Operation>
std::string LogicalExpression<Operation>::asString(size_t depth) const {
  std::string child1Info =
      depth < maxInfoRecursion ? child1_->asString(depth + 1) : "MAX_DEPTH";
  std::string child2Info =
      depth < maxInfoRecursion ? child2_->asString(depth + 1) : "MAX_DEPTH";
  std::stringstream stream;
  stream << "Prefilter LogicalExpression<" << getLogicalOpStr(Operation)
         << ">\n"
         << "child1 {" << child1Info << "}"
         << "child2 {" << child2Info << "}" << std::endl;
  return stream.str();
}

// SECTION NOT-EXPRESSION

//______________________________________________________________________________
std::unique_ptr<PrefilterExpression> NotExpression::logicalComplement() const {
  // Logically we complement (negate) a NOT here => NOT cancels out.
  // Therefore, we can simply return the child of the respective NOT
  // expression after undoing its previous complementation.
  return child_->logicalComplement();
}

//______________________________________________________________________________
BlockMetadataRanges NotExpression::evaluateImpl(const IndexImpl& index,
                                                const ValueIdSubrange& idRange,
                                                BlockMetadataSpan blockRange,
                                                bool getTotalComplement) const {
  return child_->evaluateImpl(index, idRange, blockRange, getTotalComplement);
}

//______________________________________________________________________________
bool NotExpression::operator==(const PrefilterExpression& other) const {
  const auto* otherNotExpression = dynamic_cast<const NotExpression*>(&other);
  if (!otherNotExpression) {
    return false;
  }
  return *child_ == *otherNotExpression->child_;
}

//______________________________________________________________________________
std::unique_ptr<PrefilterExpression> NotExpression::clone() const {
  return make<NotExpression>((child_->clone()), true);
}

//______________________________________________________________________________
std::string NotExpression::asString(size_t depth) const {
  std::string childInfo =
      depth < maxInfoRecursion ? child_->asString(depth + 1) : "MAX_DEPTH";
  std::stringstream stream;
  stream << "Prefilter NotExpression:\n"
         << "child {" << childInfo << "}" << std::endl;
  return stream.str();
}

// Instanitate templates with specializations (for linking accessibility)
template class RelationalExpression<CompOp::LT>;
template class RelationalExpression<CompOp::LE>;
template class RelationalExpression<CompOp::GE>;
template class RelationalExpression<CompOp::GT>;
template class RelationalExpression<CompOp::EQ>;
template class RelationalExpression<CompOp::NE>;

template class IsDatatypeExpression<IsDatatype::IRI>;
template class IsDatatypeExpression<IsDatatype::BLANK>;
template class IsDatatypeExpression<IsDatatype::LITERAL>;
template class IsDatatypeExpression<IsDatatype::NUMERIC>;
template class IsDatatypeExpression<IsDatatype::ENCODED_IRI>;
template class IsDatatypeExpression<IsDatatype::GEO_POINT>;

template class LogicalExpression<LogicalOperator::AND>;
template class LogicalExpression<LogicalOperator::OR>;

namespace detail {
//______________________________________________________________________________
void checkPropertiesForPrefilterConstruction(
    const std::vector<PrefilterExprVariablePair>& vec) {
  auto viewVariable = vec | ql::views::values;
  if (!ql::ranges::is_sorted(viewVariable, std::less<>{})) {
    throw std::runtime_error(
        "The vector must contain the <PrefilterExpression, "
        "Variable> pairs in "
        "sorted order w.r.t. Variable value.");
  }
  if (auto it = ql::ranges::adjacent_find(viewVariable);
      it != ql::ranges::end(viewVariable)) {
    throw std::runtime_error(
        "For each relevant Variable must exist exactly one "
        "<PrefilterExpression, Variable> pair.");
  }
}

//______________________________________________________________________________
CPP_template_def(typename T)(requires(std::is_same_v<T, int64_t> ||
                                        std::is_same_v<T, double>))
std::unique_ptr<PrefilterExpression> makePrefilterExpressionYearImpl(
    CompOp comparison, T year) {
  // Derive integer bounds `yearFloor` and `yearCeil` from the reference `year`.
  // When the `year` is an `int64_t`, they coincide. When it is a non-integer
  // `double`, they differ by 1 so that the code below does the right thing for
  // each `comparison` operator.
  int yearFloor;
  int yearCeil;
  if constexpr (std::is_same_v<T, int64_t>) {
    yearFloor = yearCeil = year;
  } else {
    yearFloor = static_cast<int>(std::floor(year));
    yearCeil = static_cast<int>(std::ceil(year));
  }

  // This lambda returns the `Id` encoding the smallest possible `xsd:date`
  // for which `YEAR(Id) == year` is valid. This `Id` then acts as a bound for
  // the `DateYearOrDuration` prefiltering procedure.
  const auto getDateId = [](const int intYear) {
    return Id::makeFromDate(DateYearOrDuration(Date(intYear, 0, 0)));
  };

  using enum CompOp;
  using GeExpr = GreaterEqualExpression;
  using LtExpr = LessThanExpression;
  switch (comparison) {
    case EQ:
      // `YEAR = year` iff `YEAR >= yearCeil` && `YEAR < yearFloor + 1` (empty
      // range if `year` is a non-integer double).
      return make<AndExpression>(make<LtExpr>(getDateId(yearFloor + 1)),
                                 make<GeExpr>(getDateId(yearCeil)));
    case LT:
      // `YEAR < year` iff `YEAR < yearCeil`.
      return make<LtExpr>(getDateId(yearCeil));
    case LE:
      // `YEAR <= year` iff `YEAR < yearFloor + 1`.
      return make<LtExpr>(getDateId(yearFloor + 1));
    case GE:
      // `YEAR >= year` iff `YEAR >= yearCeil`.
      return make<GeExpr>(getDateId(yearCeil));
    case GT:
      // `YEAR > year` iff `YEAR >= yearFloor + 1`.
      return make<GeExpr>(getDateId(yearFloor + 1));
    case NE:
      // `YEAR != year` iff `YEAR < yearCeil` || `YEAR >= yearFloor + 1`
      // (full range if `year` is a non-integer double).
      return make<OrExpression>(make<LtExpr>(getDateId(yearCeil)),
                                make<GeExpr>(getDateId(yearFloor + 1)));
    default:
      throw std::runtime_error(
          absl::StrCat("Set unknown (relational) comparison operator for "
                       "the creation of PrefilterExpression on date-values: ",
                       getRelationalOpStr(comparison)));
  }
}

// Explicit instantiations: only `int64_t` and `double` are supported.
template std::unique_ptr<PrefilterExpression>
    makePrefilterExpressionYearImpl<int64_t>(CompOp, int64_t);
template std::unique_ptr<PrefilterExpression>
makePrefilterExpressionYearImpl<double>(CompOp, double);

//______________________________________________________________________________
template <CompOp comparison>
static std::unique_ptr<PrefilterExpression> makePrefilterExpressionVecImpl(
    const IdOrLocalVocabEntry& referenceValue, bool prefilterDateByYear) {
  using enum Datatype;
  // Standard pre-filtering procedure.
  if (!prefilterDateByYear) {
    return make<RelationalExpression<comparison>>(referenceValue);
  }
  auto emptyPrefilterForTypeError = []() {
    return make<IsInExpression>(std::vector<IdOrLocalVocabEntry>{});
  };
  if (!std::holds_alternative<ValueId>(referenceValue)) {
    return emptyPrefilterForTypeError();
  }
  ValueId valueId = std::get<ValueId>(referenceValue);
  switch (valueId.getDatatype()) {
    case Int:
      return makePrefilterExpressionYearImpl(comparison, valueId.getInt());
    case Double:
      return makePrefilterExpressionYearImpl(comparison, valueId.getDouble());
    default:
      return emptyPrefilterForTypeError();
  }
}

//______________________________________________________________________________
template <CompOp comparison>
std::vector<PrefilterExprVariablePair> makePrefilterExpressionVec(
    const IdOrLocalVocabEntry& referenceValue, const Variable& variable,
    bool mirrored, bool prefilterDateByYear) {
  using enum CompOp;
  std::vector<PrefilterExprVariablePair> resVec{};
  if (mirrored) {
    using P = ad_utility::ConstexprMapPair<CompOp, CompOp>;
    // Retrieve by map the corresponding mirrored `CompOp` value for
    // the given `CompOp comparison` template argument. E.g., this
    // procedure will transform the relational expression
    // `referenceValue > ?var` into `?var < referenceValue`.
    constexpr size_t numCompOps = qlever::enumSize<CompOp>;
    constexpr ad_utility::ConstexprMap<CompOp, CompOp, numCompOps> mirrorMap(
        std::array<P, numCompOps>{P{LT, GT}, P{LE, GE}, P{GE, LE}, P{GT, LT},
                                  P{EQ, EQ}, P{NE, NE}});
    resVec.emplace_back(
        makePrefilterExpressionVecImpl<mirrorMap.at(comparison)>(
            referenceValue, prefilterDateByYear),
        variable);
  } else {
    resVec.emplace_back(makePrefilterExpressionVecImpl<comparison>(
                            referenceValue, prefilterDateByYear),
                        variable);
  }
  return resVec;
}

//______________________________________________________________________________
#define INSTANTIATE_MAKE_PREFILTER(Comparison)                       \
  template std::vector<PrefilterExprVariablePair>                    \
  makePrefilterExpressionVec<Comparison>(const IdOrLocalVocabEntry&, \
                                         const Variable&, bool, bool)
INSTANTIATE_MAKE_PREFILTER(CompOp::LT);
INSTANTIATE_MAKE_PREFILTER(CompOp::LE);
INSTANTIATE_MAKE_PREFILTER(CompOp::GE);
INSTANTIATE_MAKE_PREFILTER(CompOp::GT);
INSTANTIATE_MAKE_PREFILTER(CompOp::EQ);
INSTANTIATE_MAKE_PREFILTER(CompOp::NE);

}  //  namespace detail
}  //  namespace prefilterExpressions
