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

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_PREFILTEREXPRESSIONINDEX_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_PREFILTEREXPRESSIONINDEX_H

#include <array>
#include <memory>
#include <vector>

#include "global/Id.h"
#include "global/ValueIdComparison.h"
#include "index/CompressedRelationMetadata.h"
#include "index/LocalVocab.h"
#include "index/TripleComponentConversions.h"
#include "index/vocabulary/Vocabulary.h"
#include "parser/TripleComponent.h"
#include "rdfTypes/Variable.h"
#include "util/Iterators.h"

// NOTE: The prefiltering needs the vocabulary of the index (and not only the
// `LocalVocabContext` interface), so it takes the `IndexImpl` itself.
class IndexImpl;

// For certain SparqlExpressions it is possible to perform a pre-filtering
// procedure w.r.t. relevant data blocks/ValueId values, by making use of the
// available metadata (see CompressedBlockMetadata in
// CompressedRelationMetadata.h) while performing the index scan. As a result,
// the actual SparqlExpression evaluation is performed for a smaller IdTable if
// a PrefilterExpression (declared in this file) for the respective
// SparqlExpression is available and compatible with the IndexScan. The
// following SparqlExpressions construct a PrefilterExpression if possible:
// logical-or, logical-and, logical-negate (unary), relational-ops and
// strstarts.

namespace prefilterExpressions {

using IdOrLocalVocabEntry = ::IdOrLocalVocabEntry;
using Vocab = RdfsVocabulary;

// The maximum recursion depth for `info()` / `operator<<()`. A depth of `3`
// should be sufficient for most `PrefilterExpressions` in our use case.
constexpr size_t maxInfoRecursion = 3;

// `AccessValueIdFromBlockMetadata` implements the `ValueId` access operator on
// containerized `ql::span<cont CompressedBlockMetadata>` objects. This
// (indexable) containerization procedure allows us to efficiently define
// relevant ranges by indices/iterators, instead of returning the relevant
// `CompressedBlockMetadata` values itself. `operator()(ql::span<const
// CompressedBlockMetadata> randomAccessContainer,uint64_t i)` implements access
// to the i-th `ValueId` regarding our containerized `ql::span<const
// CompressedBlockMetadata> inputSpan`. Each `CompressedBlockMetadata` value
// holds exactly two bound `ValueId`s (one in `firstTriple_` and `lastTriple_`
// respectively) over the specified column `evaluationColumn_`. This leads to an
// valid index range `[0, 2 * inputSpan.size())` for `i`. Under those conditions
// and an given `ValueId` index `i`, we can simply determine that the
// corresponding `ValueId` must be contained in `CompressedBlockMetadata` value
// at position `i/2`. `i % 2` specifies in the following if we have to access
// the ValueId from `fristTriple_` or `lastTriple_` of previously determined
// `CompressedBlockMetadata` value. (1) `i % 2 == 0`: retrieve `ValueId` from
// `firstTriple_`. (2) `i % 2 != 0`: retrieve `ValueId` from `lastTriple_`.
struct AccessValueIdFromBlockMetadata {
  size_t evaluationColumn_ = 0;
  // `ql::ranges::subrange` requires default constructor
  AccessValueIdFromBlockMetadata() = default;
  explicit AccessValueIdFromBlockMetadata(size_t evaluationColumn)
      : evaluationColumn_{evaluationColumn} {}

  ValueId operator()(BlockMetadataSpan randomAccessContainer, uint64_t i) const;
};

// Specialized `Iterator` with `ValueId` access (retrieve `ValueId`s from
// corresponding `CompressedBlockMetadata`) on containerized `ql::span<const
// CompressedBlockMetadata>` objects.
using ValueIdIt = ad_utility::IteratorForAccessOperator<
    ql::span<const CompressedBlockMetadata>, AccessValueIdFromBlockMetadata,
    ad_utility::IsConst::True>;

// `ValueIdSubrange` represents a (sub) range of relevant `ValueId`s over
// the containerized `ql::span<const CompressedBlockMetadata> input`:
using ValueIdSubrange = ql::ranges::subrange<ValueIdIt>;

// Required because `valueIdComparators::getRangesForId` directly returns pairs
// of `ValueIdIt`s, and not sub ranges (`ValueIdSubrange`).
// Remark: The pair defines a relevant range of `ValueId`s over containerized
// `ql::span<const CompressedBlockMetadata> input` by iterators.
using ValueIdItPair = std::pair<ValueIdIt, ValueIdIt>;

/*
Remark: We don't evaluate the actual SPARQL Expression. We only pre-filter
w.r.t. blocks that contain potentially relevant data for the actual evaluation
of those expressions to make the evaluation procedure more efficient.

The block-filtering is applied with the following operations:
Relational Expressions - `<=`, `>=`, `<`, `>`, `==` and `!=`.
Logical Operations - `and`, `or` and `not`.
*/

class PrefilterExpression {
 public:
  virtual ~PrefilterExpression() = default;

  virtual bool operator==(const PrefilterExpression& other) const = 0;

  // Create a copy of this `PrefilterExpression`.
  virtual std::unique_ptr<PrefilterExpression> clone() const = 0;

  // Format content for debugging.
  virtual std::string asString(size_t depth) const = 0;

  // This method is required for implementing the `NotExpression`, because we
  // logically operate on `CompressedBlockMetadata` values which define ranges
  // given the `ValueId`s from last and first triple. E.g. the
  // `CompressedBlockMetadata` that defines the range [IntId(0),... IntId(5)]
  // should be considered relevant for the expression `?x >= IntId(3)`, but also
  // for expression `!(?x >= IntId(3))`. Thus we can't retrieve the negation by
  // simply taking the complementing set of `CompressedBlockMetadata`, instead
  // we retrieve it by directly negating/complementing the child expression
  // itself. Every derived class can return it's respective logical complement
  // (negation) when being called on `logicalCoplement()`. E.g. for a call
  // w.r.t. `RelationalExpression<LT>(IntId(5))` (< 5), the returned logical
  // complement is `RelationalExpression<GE>(IntId(5))` (>= 5). On a
  // `LogicalExpression`
  // (`AND` or `OR`), we respectively apply De-Morgan's law and return the
  // resulting `LogicalExpression`. In case of the `NotExpression`, we just
  // return its child expression given that two negations (complementations)
  // cancel out. For a more concise explanation take a look at the actual
  // implementation for derived classes.
  virtual std::unique_ptr<PrefilterExpression> logicalComplement() const = 0;

  // It's expected that the provided `CompressedBlockMetadata` span adheres to
  // the following conditions: (1) unqiueness of blocks (2) sorted (order) (3)
  // Constant values for all columns `< evaluationColumn` Remark: The
  // potentially incomplete first/last `CompressedBlockMetadata` values in input
  // are handled automatically. They are stripped at the beginning and added
  // again when the evaluation procedure was successfully performed.
  BlockMetadataRanges evaluate(const IndexImpl& index,
                               BlockMetadataSpan blockRange,
                               size_t evaluationColumn) const;

  // `evaluateImpl` is internally used for the actual pre-filter procedure.
  // `ValueIdSubrange idRange` enables indirect access to all `ValueId`s at
  // column index `evaluationColumn` over the containerized `ql::span<const
  // CompressedBlockMetadata> input` (`BlockMetadataSpan`).
  // If `getTotalComplement` is set to `true`, the leaf `RelationalExpression`s
  // return their corresponding complement over ALL datatypes. This is in
  // particular needed for the complement of `IsDatatype` and `InExpression`.
  virtual BlockMetadataRanges evaluateImpl(
      const IndexImpl& index, const ValueIdSubrange& idRange,
      BlockMetadataSpan blockRange, bool getTotalComplement = false) const = 0;

  // Format for debugging
  friend std::ostream& operator<<(std::ostream& str,
                                  const PrefilterExpression& expression) {
    str << expression.asString(0) << "." << std::endl;
    return str;
  }

  // Static helper to retrieve the reference `ValueId` from the
  // `IdOrLocalVocabEntry` variant.
  static ValueId getValueIdFromIdOrLocalVocabEntry(
      const IdOrLocalVocabEntry& refernceValue, LocalVocab& vocab);
};

// `PrefixRegexExpression` implements the prefilter procedure for the SPARQL
// expressions `REGEX()`, `STRSTARTS()`, and `ql:prefix-match()`.
// For more details refer to the commentary within the declaration and
// definitions of `PrefixRegexExpression`.
class PrefixRegexExpression : public PrefilterExpression {
 private:
  TripleComponent::Literal prefixLiteral_;
  // `isNegated_ = true` implies that we prefilter a negated expression, hence
  // `!ql:prefix-match()`, or a negated `REGEX()` or `STRSTARTS()` (see
  // `GuaranteedPrefix::getPrefilterExpressionForMetadata` for when these are
  // prefiltered).
  bool isNegated_;
  // If true, the values only start with a case variant of the prefix (for a
  // `REGEX()` with the `i` flag). The blocks of all case variants of the
  // prefix are then kept if words are compared by codepoints (see
  // `getCaseVariantsOfPrefix`), and otherwise the prefix is shortened via
  // `getLongestPrefixWithCaseInvariantSortKey`.
  bool caseInsensitive_;
  // If true, all blocks with literals that a split vocabulary keeps apart
  // (for example, the WKT literals of a geo-split vocabulary) are kept. This
  // is needed for a `REGEX()`, which also matches the content of literals
  // with a datatype. The ranges of the prefix do not cover these literals.
  bool keepSplitOffLiterals_;
  // If true, the expression is applied to `STR(?var)` instead of to `?var`.
  // Then not only literals without a datatype can match, but all values with
  // a string representation (IRIs, numbers, ...). For the negation, blocks
  // are only skipped if the vocabulary is sorted such that the range of a
  // prefix contains exactly the words that start with it (see
  // `qlever::vocabularyOrderSetting`).
  bool appliedToStr_;

 public:
  explicit PrefixRegexExpression(const TripleComponent::Literal& prefixLiteral,
                                 bool isNegated = false,
                                 bool caseInsensitive = false,
                                 bool keepSplitOffLiterals = false,
                                 bool appliedToStr = false)
      : prefixLiteral_(prefixLiteral),
        isNegated_(isNegated),
        caseInsensitive_(caseInsensitive),
        keepSplitOffLiterals_(keepSplitOffLiterals),
        appliedToStr_(appliedToStr) {}

  std::unique_ptr<PrefilterExpression> logicalComplement() const override;
  bool operator==(const PrefilterExpression& other) const override;
  std::unique_ptr<PrefilterExpression> clone() const override;
  std::string asString(size_t depth) const override;

 private:
  BlockMetadataRanges evaluateImpl(const IndexImpl& index,
                                   const ValueIdSubrange& idRange,
                                   BlockMetadataSpan blockRange,
                                   bool getTotalComplement) const override;

  // The implementation of `evaluateImpl` without the blocks that are kept
  // because of `keepSplitOffLiterals_`.
  BlockMetadataRanges evaluateOnPrefixRanges(const IndexImpl& index,
                                             const ValueIdSubrange& idRange,
                                             BlockMetadataSpan blockRange,
                                             bool getTotalComplement) const;

  // The implementation of `evaluateImpl` for an expression on `STR(?var)`
  // with the given `prefix`. Keep the blocks that can contain a word from one
  // of the ranges of the prefix (among the literals and among the IRIs), and
  // all blocks with values of which the string cannot be judged by their
  // `Id`. The ranges contain all words that start with the prefix (with an
  // order by collation also others, which only costs time).
  static BlockMetadataRanges evaluateOnStr(const IndexImpl& index,
                                           std::string_view prefix,
                                           bool caseInsensitive,
                                           const ValueIdSubrange& idRange,
                                           BlockMetadataSpan blockRange);
};

// Helper struct for a compact class implementation regarding the logical
// operations `AND` and `OR`. `NOT` is implemented separately given that the
// expression is unary (single child expression).
enum struct LogicalOperator { AND, OR };

//______________________________________________________________________________
template <LogicalOperator Operation>
class LogicalExpression : public PrefilterExpression {
 private:
  std::unique_ptr<PrefilterExpression> child1_;
  std::unique_ptr<PrefilterExpression> child2_;

 public:
  // AND and OR
  explicit LogicalExpression(std::unique_ptr<PrefilterExpression> child1,
                             std::unique_ptr<PrefilterExpression> child2)
      : child1_(std::move(child1)), child2_(std::move(child2)) {}

  std::unique_ptr<PrefilterExpression> logicalComplement() const override;
  bool operator==(const PrefilterExpression& other) const override;
  std::unique_ptr<PrefilterExpression> clone() const override;
  std::string asString(size_t depth) const override;

 private:
  // Declare `PrefixRegexExpression` as a friend because its `evaluateImpl`
  // requires access to the `evaluateImpl` declared here.
  friend class PrefixRegexExpression;
  BlockMetadataRanges evaluateImpl(const IndexImpl& index,
                                   const ValueIdSubrange& idRange,
                                   BlockMetadataSpan blockRange,
                                   bool getTotalComplement) const override;
};

// Values to differentiate `PrefilterExpression` for the respective `isDatatype`
// SPARQL expressions. Supported by the following prefilter
// `IsDatatypeExpression`: `isIri`, `isBlank`, `isLiteral`, `isNumeric`,
// `isEncodedIri` and `ql:isGeoPoint`. Note: `IRI` includes "ordinary"
// (VocabIndex, LocalVocabIndex) IRIs, as well as ID-encoded IRIs. `ENCODED_IRI`
// only includes the ID-encoded IRIs. `GEO_POINT` includes exactly the points
// that are encoded in the `Id` (datatype `GeoPoint`), not the WKT literals of
// the vocabulary.
enum struct IsDatatype { IRI, BLANK, LITERAL, NUMERIC, ENCODED_IRI, GEO_POINT };

namespace detail {
inline constexpr std::array<Datatype, 1> blankDatatypes{
    Datatype::BlankNodeIndex};
inline constexpr std::array<Datatype, 2> numericDatatypes{Datatype::Int,
                                                          Datatype::Double};
inline constexpr std::array<Datatype, 1> encodedIriDatatypes{
    Datatype::EncodedVal};
inline constexpr std::array<Datatype, 1> geoPointDatatypes{Datatype::GeoPoint};
inline constexpr std::array<Datatype, 5> inlinedLiteralDatatypes{
    Datatype::Bool, Datatype::Int, Datatype::Double, Datatype::Date,
    Datatype::GeoPoint};
}  // namespace detail

// The (sorted) datatypes of the `Id`s for which `D` holds. For `IRI` and
// `LITERAL`, these are only the `Id`s that directly encode their value, the
// words of the vocabularies have to be handled separately.
template <IsDatatype D>
ql::span<const Datatype> getDatatypes() {
  if constexpr (D == IsDatatype::BLANK) {
    return detail::blankDatatypes;
  } else if constexpr (D == IsDatatype::NUMERIC) {
    return detail::numericDatatypes;
  } else if constexpr (D == IsDatatype::IRI || D == IsDatatype::ENCODED_IRI) {
    return detail::encodedIriDatatypes;
  } else if constexpr (D == IsDatatype::GEO_POINT) {
    return detail::geoPointDatatypes;
  } else {
    static_assert(D == IsDatatype::LITERAL);
    return detail::inlinedLiteralDatatypes;
  }
}

// True iff `D` holds for exactly the `Id`s of `getDatatypes<D>()`, and each of
// these datatypes forms one contiguous range in a sorted column. `D` can then
// be evaluated on a sorted column with one binary search per datatype.
//
// NOTE: This is not the case for `IRI` and `LITERAL` (see above), and not for
// `ENCODED_IRI`, because local vocab entries of encoded IRIs may lie within
// the `EncodedVal` range (see `Id::compareThreeWay`).
template <IsDatatype D>
inline constexpr bool isDatatypeComputableViaBinarySearch =
    D == IsDatatype::BLANK || D == IsDatatype::NUMERIC ||
    D == IsDatatype::GEO_POINT;

// The specialized `PrefilterExpression` class that actually applies the
// pre-filter procedure w.r.t. the datatypes defined with `IsDatatype`.
template <IsDatatype Datatype>
class IsDatatypeExpression : public PrefilterExpression {
 private:
  bool isNegated_;

 public:
  explicit IsDatatypeExpression(bool isNegated = false)
      : isNegated_(isNegated) {}
  std::unique_ptr<PrefilterExpression> logicalComplement() const override;
  bool operator==(const PrefilterExpression& other) const override;
  std::unique_ptr<PrefilterExpression> clone() const override;
  std::string asString(size_t depth) const override;

 private:
  BlockMetadataRanges evaluateImpl(const IndexImpl& index,
                                   const ValueIdSubrange& idRange,
                                   BlockMetadataSpan blockRange,
                                   bool getTotalComplement) const override;
};

// The `PrefilterExpression` associated with the `RelationalExpressions` `IN`,
// and implicitly `NOT IN`. `IsInExpression` provides prefilter support for
// statements such as `FILTER("4.0"  IN (<http://example/iri>, "someStr", 4.0))`
// or `FILTER("4.0" NOT IN (<http://example/iri>, 2, 4.0))`.
class IsInExpression : public PrefilterExpression {
 private:
  bool isNegated_;
  // Represents the reference values used for equality-based prefiltering, since
  // the applied `PrefilterExpression` over these referenceValues is
  // semantically equivalent to: refVal1 || refVal2 || ... || refValN.
  std::vector<IdOrLocalVocabEntry> referenceValues_;

 public:
  explicit IsInExpression(std::vector<IdOrLocalVocabEntry> referenceValues,
                          bool isNegated = false)
      : isNegated_(isNegated), referenceValues_(std::move(referenceValues)) {}

  std::unique_ptr<PrefilterExpression> logicalComplement() const override;
  bool operator==(const PrefilterExpression& other) const override;
  std::unique_ptr<PrefilterExpression> clone() const override;
  std::string asString(size_t depth) const override;

 private:
  BlockMetadataRanges evaluateImpl(const IndexImpl& index,
                                   const ValueIdSubrange& idRange,
                                   BlockMetadataSpan blockRange,
                                   bool getTotalComplement) const override;
};

// For the actual comparison of the relevant ValueIds from the metadata triples,
// we use the implementations from ValueIdComparators.
//
// Supported comparisons are:
//  - LessThan, LessEqual, Equal, NotEqual, GreaterEqual, GreaterThan
using CompOp = valueIdComparators::Comparison;

//______________________________________________________________________________
template <CompOp Comparison>
class RelationalExpression : public PrefilterExpression {
 private:
  // This is the right hand side value of the relational expression. The left
  // hand value is indirectly supplied during the evaluation process via the
  // `evaluationColumn` argument. `evaluationColumn` represents the column index
  // associated with the `Variable` column of the `IndexScan`.
  // E.g., a less-than expression with a value of 3 will represent the logical
  // relation ?var < 3. A equal-to expression with a value of "Freiburg" will
  // represent ?var = "Freiburg".
  IdOrLocalVocabEntry rightSideReferenceValue_;

 public:
  explicit RelationalExpression(const IdOrLocalVocabEntry& referenceValue)
      : rightSideReferenceValue_(referenceValue) {}

  std::unique_ptr<PrefilterExpression> logicalComplement() const override;
  bool operator==(const PrefilterExpression& other) const override;
  std::unique_ptr<PrefilterExpression> clone() const override;
  std::string asString(size_t depth) const override;

 private:
  // If `getTotalComplement` is set to `true`, this method returns
  // the total complement over all datatype `ValueId`s from the
  // provided `CompressedBlockMetadata` values.
  // Declare `PrefixRegexExpression` as a friend because its `evaluateImpl`
  // requires access to the `evaluateImpl` declared here.
  friend class PrefixRegexExpression;
  BlockMetadataRanges evaluateImpl(const IndexImpl& index,
                                   const ValueIdSubrange& idRange,
                                   BlockMetadataSpan blockRange,
                                   bool getTotalComplement) const override;
};

//______________________________________________________________________________
class NotExpression : public PrefilterExpression {
 private:
  std::unique_ptr<PrefilterExpression> child_;

 public:
  // `makeCopy` should always be set to `false`, except when it is called within
  // the implementation of the `clone()` method. For the copy construction,
  // the `logicalComplement` for the child is omitted because it has
  // already been complemented for the original expression.
  explicit NotExpression(std::unique_ptr<PrefilterExpression> child,
                         bool makeCopy = false)
      : child_(makeCopy ? std::move(child) : child->logicalComplement()) {}

  std::unique_ptr<PrefilterExpression> logicalComplement() const override;
  bool operator==(const PrefilterExpression& other) const override;
  std::unique_ptr<PrefilterExpression> clone() const override;
  std::string asString(size_t depth) const override;

 private:
  BlockMetadataRanges evaluateImpl(const IndexImpl& index,
                                   const ValueIdSubrange& idRange,
                                   BlockMetadataSpan blockRange,
                                   bool getTotalComplement) const override;
};

//______________________________________________________________________________
// Definition of the RelationalExpression for LT, LE, EQ, NE, GE and GT.
using LessThanExpression = prefilterExpressions::RelationalExpression<
    prefilterExpressions::CompOp::LT>;
using LessEqualExpression = prefilterExpressions::RelationalExpression<
    prefilterExpressions::CompOp::LE>;
using EqualExpression = prefilterExpressions::RelationalExpression<
    prefilterExpressions::CompOp::EQ>;
using NotEqualExpression = prefilterExpressions::RelationalExpression<
    prefilterExpressions::CompOp::NE>;
using GreaterEqualExpression = prefilterExpressions::RelationalExpression<
    prefilterExpressions::CompOp::GE>;
using GreaterThanExpression = prefilterExpressions::RelationalExpression<
    prefilterExpressions::CompOp::GT>;

//______________________________________________________________________________
// Define convenient names for the templated `IsDatatypeExpression`s.
using IsIriExpression = prefilterExpressions::IsDatatypeExpression<
    prefilterExpressions::IsDatatype::IRI>;
using IsBlankExpression = prefilterExpressions::IsDatatypeExpression<
    prefilterExpressions::IsDatatype::BLANK>;
using IsLiteralExpression = prefilterExpressions::IsDatatypeExpression<
    prefilterExpressions::IsDatatype::LITERAL>;
using IsNumericExpression = prefilterExpressions::IsDatatypeExpression<
    prefilterExpressions::IsDatatype::NUMERIC>;
using IsEncodedIriExpression = prefilterExpressions::IsDatatypeExpression<
    prefilterExpressions::IsDatatype::ENCODED_IRI>;
using IsGeoPointExpression = prefilterExpressions::IsDatatypeExpression<
    prefilterExpressions::IsDatatype::GEO_POINT>;

//______________________________________________________________________________
// Definition of the LogicalExpression for AND and OR.
using AndExpression = prefilterExpressions::LogicalExpression<
    prefilterExpressions::LogicalOperator::AND>;
using OrExpression = prefilterExpressions::LogicalExpression<
    prefilterExpressions::LogicalOperator::OR>;

namespace detail {
//______________________________________________________________________________
namespace logicalOps {

// Performs a `logical-And` on across two given `BlockMetadataRanges`.
BlockMetadataRanges getIntersectionOfBlockRanges(const BlockMetadataRanges& r1,
                                                 const BlockMetadataRanges& r2);
// Performs a `logical-Or` on across two given `BlockMetadataRanges`.
BlockMetadataRanges getUnionOfBlockRanges(const BlockMetadataRanges& r1,
                                          const BlockMetadataRanges& r2);

}  // namespace logicalOps

//______________________________________________________________________________
namespace mapping {
// `This internal helper function is only exposed for unit tests!`
// Map the complement of the given `ValueIdItPair`s, which directly refer to the
// `ValueId`s held by the containerized `ql::span<const
// CompressedBlockMetadata>`, to their corresponding `BlockMetadataIt`s. The
// ranges defined by those `BlockMetadataIt`s directly refer to the (relevant)
// `CompressedBlockMetadata` values of `ql::span<const
// CompressedBlockMetadata>` (`BlockMetadataSpan`).
BlockMetadataRanges mapValueIdItRangesToBlockItRangesComplemented(
    const std::vector<ValueIdItPair>& relevantIdRanges,
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange);
// `This internal helper function is only exposed for unit tests!`
// Map the given `ValueIdItPair`s, which directly refer to the
// `ValueId`s held by the containerized `ql::span<const
// CompressedBlockMetadata>`, to their corresponding `BlockMetadataIt`s. The
// ranges defined by those `BlockMetadataIt`s directly refer to the (relevant)
// `CompressedBlockMetadata` values of `ql::span<const
// CompressedBlockMetadata>` (`BlockMetadataSpan`).
BlockMetadataRanges mapValueIdItRangesToBlockItRanges(
    const std::vector<ValueIdItPair>& relevantIdRanges,
    const ValueIdSubrange& idRange, BlockMetadataSpan blockRange);
}  // namespace mapping

// Pair containing a `PrefilterExpression` and its corresponding `Variable`.
using PrefilterExprVariablePair =
    std::pair<std::unique_ptr<PrefilterExpression>, Variable>;

// Helper function to perform a check regarding the following conditions.
// (1) For each relevant Variable, the vector contains exactly one pair.
// (2) The vector contains those pairs (`<PrefilterExpression, Variable>`) in
// sorted order w.r.t. the Variable value.
void checkPropertiesForPrefilterConstruction(
    const std::vector<PrefilterExprVariablePair>& vec);

// Return a `PrefilterExpression` for the given `comparison` and reference
// `year`; the latter must be an `int64_t` or `double`. A non-integer `year` is
// suitably rounded for LT, LE, GT and GE; the result is the empty range for EQ
// and the full range for NE.
//
// NOTE: This function is public so that we can test corner cases.
CPP_template(typename T)(requires(std::is_same_v<T, int64_t> ||
                                        std::is_same_v<T, double>))
std::unique_ptr<PrefilterExpression> makePrefilterExpressionYearImpl(
    CompOp comparison, T year);

// Creates a `RelationalExpression<comparison>` prefilter expression based on
// the specified `CompOp` comparison operation and the reference
// `IdOrLocalVocabEntry` value. With the next step, the corresponding
// `<RelationalExpression<comparison>, Variable>` pair is created, and finally
// returned in a vector.
// The `mirrored` flag indicates if the given `RelationalExpression<comparison>`
// should be mirrored. The mirroring procedure changes the (asymmetrical)
// comparison operations: e.g. `5 < ?x` is changed to `?x > 5`.
// The `prefilterDateByYear` flag indicates that the constructed
// `PrefilterExpression<comp>` needs to consider `Date`/`DateYearOrDuration`
// value ranges for the `CompressedBlockMetadata` pre-selection (w.r.t. the year
// provided as an Int-`ValueId` over `referenceValue`). This requires a slightly
// different logic when constructing the expression, hence set
// `prefilterDateByYear` as an indicator.
template <CompOp comparison>
std::vector<PrefilterExprVariablePair> makePrefilterExpressionVec(
    const IdOrLocalVocabEntry& referenceValue, const Variable& variable,
    bool mirrored, bool prefilterDateByYear = false);

}  // namespace detail
}  // namespace prefilterExpressions

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_PREFILTEREXPRESSIONINDEX_H
