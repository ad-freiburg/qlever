//  Copyright 2021, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"

#include <absl/strings/str_format.h>

#include <ctre-unicode.hpp>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/type_traits.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/ExportIds.h"
#include "rdfTypes/GeometryInfo.h"
#include "rdfTypes/Literal.h"
#include "rdfTypes/LiteralOrIri.h"
#include "util/ParsedIri.h"

using namespace sparqlExpression::detail;

namespace {
// The functions of `ql::exportIds` that resolve an `Id` all need the index and
// the local vocabulary that the `Id` belongs to. Those are always the same two
// members of the `EvaluationContext`, so the value getters below go through the
// following wrappers instead of spelling them out at every call site.
using EvaluationContextPtr = const sparqlExpression::EvaluationContext*;

// Resolve `id`, which has to denote a word of one of the vocabularies or an
// encoded IRI, see `ql::exportIds::getLiteralOrIriFromVocabIndex`.
auto getLiteralOrIri(Id id, EvaluationContextPtr context) {
  return ql::exportIds::getLiteralOrIriFromVocabIndex(context->_qec.getIndex(),
                                                      id, context->_localVocab);
}

// Convert `id` to a `Literal`, see `ql::exportIds::idToLiteral`.
auto idToLiteral(Id id, EvaluationContextPtr context,
                 bool onlyReturnLiteralsWithXsdString = false) {
  return ql::exportIds::idToLiteral(context->_qec.getIndex(), id,
                                    context->_localVocab,
                                    onlyReturnLiteralsWithXsdString);
}

// Convert `id` to a `LiteralOrIri`, see `ql::exportIds::idToLiteralOrIri`.
auto idToLiteralOrIri(Id id, EvaluationContextPtr context,
                      bool skipEncodedValues = false) {
  return ql::exportIds::idToLiteralOrIri(
      context->_qec.getIndex(), id, context->_localVocab, skipEncodedValues);
}

// Convert `id` to a string and its datatype, see
// `ql::exportIds::idToStringAndType`.
template <bool removeQuotesAndAngleBrackets = false,
          bool returnOnlyLiterals = false>
auto idToStringAndType(Id id, EvaluationContextPtr context) {
  return ql::exportIds::idToStringAndType<removeQuotesAndAngleBrackets,
                                          returnOnlyLiterals>(
      context->_qec.getIndex(), id, context->_localVocab);
}
}  // namespace

// _____________________________________________________________________________
NumericValue NumericValueGetter::operator()(
    ValueId id, const sparqlExpression::EvaluationContext*) const {
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case Datatype::Double:
      return id.getDouble();
    case Datatype::Int:
      return id.getInt();
    case Datatype::Bool:
      // TODO<joka921> Check in the specification what the correct behavior is
      // here. They probably should be UNDEF as soon as we have conversion
      // functions.
      return static_cast<int64_t>(id.getBool());
    case Datatype::Undefined:
    case Datatype::EncodedVal:
    case Datatype::VocabIndex:
    case Datatype::LocalVocabIndex:
    case Datatype::TextRecordIndex:
    case Datatype::WordVocabIndex:
    case Datatype::Date:
    case Datatype::GeoPoint:
    case Datatype::TripleTermIndex:
    case Datatype::BlankNodeIndex:
    case Datatype::SecondaryVocabIndex:
      return NotNumeric{};
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

// _____________________________________________________________________________
NumericOrDateValue NumericOrDateValueGetter::operator()(
    ValueId id, const sparqlExpression::EvaluationContext*) const {
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case Datatype::Double:
      return id.getDouble();
    case Datatype::Int:
      return id.getInt();
    case Datatype::Bool:
      return static_cast<int64_t>(id.getBool());
    case Datatype::Undefined:
    case Datatype::EncodedVal:
    case Datatype::VocabIndex:
    case Datatype::LocalVocabIndex:
    case Datatype::TextRecordIndex:
    case Datatype::WordVocabIndex:
      return NotNumeric{};
    case Datatype::Date:
      return id.getDate();
    case Datatype::GeoPoint:
    case Datatype::TripleTermIndex:
    case Datatype::BlankNodeIndex:
    case Datatype::SecondaryVocabIndex:
      return NotNumeric{};
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

// _____________________________________________________________________________
auto EffectiveBooleanValueGetter::operator()(
    ValueId id, const EvaluationContext* context) const -> Result {
  using enum Result;
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case Datatype::Double: {
      auto d = id.getDouble();
      return (d != 0.0 && !std::isnan(d)) ? True : False;
    }
    case Datatype::Int:
      return (id.getInt() != 0) ? True : False;
    case Datatype::Bool:
      return id.getBool() ? True : False;
    case Datatype::TripleTermIndex:
      // SPARQL 1.2 section 17.2.3: EBV of a non-literal is an error.
      // `Undef` represents that error, not an unbound triple term.
      return Undef;
    case Datatype::Undefined:
    case Datatype::BlankNodeIndex:
      return Undef;
    case Datatype::EncodedVal:
      // This assumes that we never use this for empty IRIs.
      return True;
    case Datatype::VocabIndex: {
      auto index = id.getVocabIndex();
      // TODO<joka921> We could precompute whether the empty literal or empty
      // iri are contained in the KB.
      return context->_qec.getIndex().indexToString(index).empty() ? False
                                                                   : True;
    }
    case Datatype::LocalVocabIndex:
    case Datatype::SecondaryVocabIndex:
      return getLiteralOrIri(id, context).getContent().empty() ? False : True;
    case Datatype::WordVocabIndex:
    case Datatype::TextRecordIndex:
    case Datatype::Date:
    case Datatype::GeoPoint:
      return True;
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

// ____________________________________________________________________________
std::optional<std::string> StringValueGetter::operator()(
    Id id, const EvaluationContext* context) const {
  // For Booleans, return the canonical "true" or "false".
  if (id.getDatatype() == Datatype::Bool) {
    return id.getBool() ? "true" : "false";
  }
  // For doubles that hold integers, do NOT have ".0" at the end, in compliance
  // with https://www.w3.org/TR/xpath-functions/#casting-to-string
  if (id.getDatatype() == Datatype::Double) {
    double d = id.getDouble();
    double dIntPart;
    if (std::modf(d, &dIntPart) == 0.0 && std::isfinite(d)) {
      return absl::StrFormat("%.0f", d);
    }
  }
  // An unsupported string conversion is an expression error.
  if (id.getDatatype() == Datatype::TripleTermIndex) {
    return std::nullopt;
  }
  // `true` means that we remove the quotes and angle brackets.
  auto optionalStringAndType = idToStringAndType<true>(id, context);
  if (optionalStringAndType.has_value()) {
    return std::move(optionalStringAndType.value().first);
  } else {
    return std::nullopt;
  }
}

// ____________________________________________________________________________
std::optional<ad_utility::triple_component::Literal>
LiteralValueGetterWithStrFunction::operator()(
    Id id, const EvaluationContext* context) const {
  return idToLiteral(id, context);
}

// ____________________________________________________________________________
std::optional<ad_utility::triple_component::Literal>
LiteralValueGetterWithStrFunction::operator()(const LiteralOrIri& s,
                                              const EvaluationContext*) const {
  return ql::exportIds::handleIriOrLiteral(s, false);
}

// ____________________________________________________________________________
std::optional<ad_utility::triple_component::Literal>
LiteralValueGetterWithoutStrFunction::operator()(
    Id id, const EvaluationContext* context) const {
  return idToLiteral(id, context, true);
}

// ____________________________________________________________________________
std::optional<ad_utility::triple_component::Literal>
LiteralValueGetterWithoutStrFunction::operator()(
    const LiteralOrIri& s, const EvaluationContext*) const {
  return ql::exportIds::handleIriOrLiteral(s, true);
}

// ____________________________________________________________________________
std::optional<std::string> ReplacementStringGetter::operator()(
    Id id, const EvaluationContext* context) const {
  std::optional<std::string> originalString =
      LiteralFromIdGetter{}(id, context);
  if (!originalString.has_value()) {
    return originalString;
  }
  return convertToReplacementString(originalString.value());
}

// ____________________________________________________________________________
std::optional<std::string> ReplacementStringGetter::operator()(
    const LiteralOrIri& s, const EvaluationContext*) const {
  return convertToReplacementString(s.getContent());
}

// Each token of a replacement string is either literal text, an escaped `\` or
// `$`, or a reference to a group (with all the digits that follow the `$`).
// Regex pattern at namespace scope for C++17 compatibility.
namespace {
constexpr ctll::fixed_string replacementTokenRegex =
    "[^\\\\$]+|\\\\[\\\\$]|\\$[0-9]+";
}  // namespace

// ____________________________________________________________________________
std::optional<std::string> ReplacementStringGetter::convertToReplacementString(
    std::string_view view) {
  std::string result;
  // Rough estimate of the size of the result string.
  result.reserve(view.size());
  size_t numConsumed = 0;
  for (auto match : ctre::tokenize<replacementTokenRegex>(view)) {
    std::string_view token = match.to_view();
    numConsumed += token.size();
    if (token == "\\$") {
      // A literal dollar needs no escaping in RE2.
      result.push_back('$');
    } else if (token.front() == '$') {
      // Re2 uses `\N` instead of `$N` to refer to a group.
      result.push_back('\\');
      result.append(token.substr(1));
    } else {
      // Literal text, or `\\`, which is a literal backslash in RE2 too.
      result.append(token);
    }
  }
  // `ctre::tokenize` stops at the first position where no token starts, so
  // the replacement string is valid iff all of it was consumed.
  if (numConsumed != view.size()) {
    return std::nullopt;
  }
  return result;
}

// ____________________________________________________________________________
template <auto isSomethingFunction, const auto& prefix>
Id IsSomethingValueGetter<isSomethingFunction, prefix>::operator()(
    ValueId id, const EvaluationContext* context) const {
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case Datatype::Undefined:
      // An unbound argument is an error, see `IsValueIdValueGetter`.
      return Id::makeUndefined();
    case Datatype::VocabIndex:
      // See instantiations below for what `isSomethingFunction` is.
      return Id::makeFromBool(std::invoke(isSomethingFunction,
                                          context->_qec.getIndex().getVocab(),
                                          id.getVocabIndex()));
    case Datatype::LocalVocabIndex:
    case Datatype::SecondaryVocabIndex: {
      auto word = idToStringAndType<false>(id, context);
      return Id::makeFromBool(word.has_value() &&
                              ql::starts_with(word.value().first, prefix));
    }
    case Datatype::EncodedVal:
      // We currently only encode IRIs.
      return Id::makeFromBool(prefix == isIriPrefix);
    case Datatype::Bool:
    case Datatype::Int:
    case Datatype::Double:
    case Datatype::Date:
    case Datatype::GeoPoint:
      return Id::makeFromBool(prefix == isLiteralPrefix);
    case Datatype::TripleTermIndex:
      // A triple term is neither an IRI nor a literal (SPARQL 1.2 sections
      // 17.4.2.3 and 17.4.2.5).
      return Id::makeFromBool(false);
    case Datatype::TextRecordIndex:
    case Datatype::WordVocabIndex:
    case Datatype::BlankNodeIndex:
      return Id::makeFromBool(false);
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE
template struct sparqlExpression::detail::IsSomethingValueGetter<
    &Index::Vocab::isIri, isIriPrefix>;
template struct sparqlExpression::detail::IsSomethingValueGetter<
    &Index::Vocab::isLiteral, isLiteralPrefix>;

// _____________________________________________________________________________
std::optional<std::string> LiteralFromIdGetter::operator()(
    ValueId id, const EvaluationContext* context) const {
  auto optionalStringAndType = idToStringAndType<true, true>(id, context);
  if (optionalStringAndType.has_value()) {
    return std::move(optionalStringAndType.value().first);
  } else {
    return std::nullopt;
  }
}

// _____________________________________________________________________________
bool IsValidValueGetter::operator()(
    ValueId id, [[maybe_unused]] const EvaluationContext* context) const {
  // Every knowledge base value that is bound converts to "True"
  // TODO<joka921> check for the correct semantics of the error handling and
  // implement it in a further version.
  return id != ValueId::makeUndefined();
}

// _____________________________________________________________________________
IntDoubleStr ToNumericValueGetter::operator()(
    ValueId id, [[maybe_unused]] const EvaluationContext* context) const {
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    // A triple term cannot be cast to a numeric or boolean literal, the
    // `monostate` becomes an undefined expression result.
    case Datatype::TripleTermIndex:
    case Datatype::Undefined:
      return std::monostate{};
    case Datatype::Int:
      return id.getInt();
    case Datatype::Double:
      return id.getDouble();
    case Datatype::Bool:
      return static_cast<int64_t>(id.getBool());
    case Datatype::GeoPoint:
      return id.getGeoPoint().toStringRepresentation();
    case Datatype::VocabIndex:
    case Datatype::LocalVocabIndex:
    case Datatype::TextRecordIndex:
    case Datatype::WordVocabIndex:
    case Datatype::Date:
    case Datatype::BlankNodeIndex:
    case Datatype::EncodedVal:
    case Datatype::SecondaryVocabIndex:
      auto optString = LiteralFromIdGetter{}(id, context);
      if (optString.has_value()) {
        return std::move(optString.value());
      } else {
        return std::monostate{};
      }
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

// _____________________________________________________________________________
IntDoubleStr ToNumericValueGetter::operator()(
    const LiteralOrIri& s,
    [[maybe_unused]] const EvaluationContext* context) const {
  return std::string(s.getContent());
}

// _____________________________________________________________________________
OptIri DatatypeValueGetter::operator()(ValueId id,
                                       const EvaluationContext* context) const {
  using enum Datatype;
  auto datatype = id.getDatatype();
  std::optional<std::string> entity;
  switch (datatype) {
    case Bool:
      return Iri::fromIrirefWithoutBrackets(XSD_BOOLEAN_TYPE);
    case Double:
      return Iri::fromIrirefWithoutBrackets(XSD_DOUBLE_TYPE);
    case Int:
      return Iri::fromIrirefWithoutBrackets(XSD_INT_TYPE);
    case GeoPoint:
      return Iri::fromIrirefWithoutBrackets(GEO_WKT_LITERAL);
    case Date: {
      auto dateType = id.getDate().toStringAndType().second;
      AD_CORRECTNESS_CHECK(dateType != nullptr);
      return Iri::fromIrirefWithoutBrackets(dateType);
    }
    case EncodedVal:
    case LocalVocabIndex:
    case VocabIndex:
    case SecondaryVocabIndex:
      return (*this)(getLiteralOrIri(id, context), context);
    case Undefined:
    case TripleTermIndex:
    case BlankNodeIndex:
    case TextRecordIndex:
    case WordVocabIndex:
      return std::nullopt;
  }
  AD_FAIL();
}

// _____________________________________________________________________________
OptIri DatatypeValueGetter::operator()(
    const LiteralOrIri& litOrIri,
    [[maybe_unused]] const EvaluationContext* context) const {
  if (litOrIri.isLiteral()) {
    const auto& literal = litOrIri.getLiteral();
    if (literal.hasLanguageTag()) {
      return Iri::fromIrirefWithoutBrackets(RDF_LANGTAG_STRING);
    } else if (literal.hasDatatype()) {
      return Iri::fromIrirefWithoutBrackets(literal.getDatatype());
    } else {
      return Iri::fromIrirefWithoutBrackets(XSD_STRING);
    }
  } else {
    return std::nullopt;
  }
}

// _____________________________________________________________________________
OptIri IriValueGetter::operator()(
    const LiteralOrIri& s,
    [[maybe_unused]] const EvaluationContext* context) const {
  if (s.isIri()) {
    return s.getIri();
  } else {
    return std::nullopt;
  }
}

// _____________________________________________________________________________
CPP_template_out_def(auto iriToValue, auto undefined)(
    requires ad_utility::InvocableWithExactReturnType<
        decltype(iriToValue), decltype(undefined), std::string_view>)
decltype(undefined)
    EnumValueGetter<CPP_sfinae_args(iriToValue, undefined)>::operator()(
        ValueId id, const EvaluationContext * context) const {
  // Use the cache to remember the values of reoccurring `ValueId`s.
  return cache_.getOrCompute(
      id, [&context](const ValueId& value) -> decltype(undefined) {
        // Get string content of ValueId
        auto str = idToLiteralOrIri(value, context, true);
        // Use LiteralOrIri overload for actual computation
        if (str.has_value()) {
          return litOrIriToValue(str.value());
        }
        return undefined;
      });
}

// _____________________________________________________________________________
CPP_template_out_def(auto iriToValue, auto undefined)(
    requires ad_utility::InvocableWithExactReturnType<
        decltype(iriToValue), decltype(undefined), std::string_view>)
decltype(undefined)
    EnumValueGetter<CPP_sfinae_args(iriToValue, undefined)>::operator()(
        const LiteralOrIri & s, const EvaluationContext*) const {
  return litOrIriToValue(s);
}

// _____________________________________________________________________________
CPP_template_out_def(auto iriToValue, auto undefined)(
    requires ad_utility::InvocableWithExactReturnType<
        decltype(iriToValue), decltype(undefined), std::string_view>)
decltype(undefined)
    EnumValueGetter<CPP_sfinae_args(iriToValue, undefined)>::litOrIriToValue(
        const LiteralOrIri& s) {
  // The GeoSPARQL standard requires literals of datatype xsd:anyURI for units
  // of measurement and CRS types. Because this is a rather obscure requirement,
  // we support IRIs also.
  if (s.isIri() || (s.isLiteral() && s.getLiteral().hasDatatype() &&
                    s.getLiteral().getDatatype() == XSD_ANYURI_TYPE)) {
    return iriToValue(s.getContent());
  }
  return undefined;
}

// Explicit instantiations of the two `EnumValueGetter`s, see the header.
namespace sparqlExpression::detail {
template struct EnumValueGetter<&ad_utility::detail::iriToUnitOfMeasurement,
                                UnitOfMeasurement::UNKNOWN>;
template struct EnumValueGetter<&ad_utility::SourceCrsType::iriToCrsType,
                                ad_utility::crsTypeUnsupported>;
}  // namespace sparqlExpression::detail

//______________________________________________________________________________
std::optional<ad_utility::GeoPointOrWkt> GeoPointOrWktValueGetter::operator()(
    ValueId id, const EvaluationContext* context) const {
  using enum Datatype;
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case GeoPoint:
      return id.getGeoPoint();
    case VocabIndex:
    case LocalVocabIndex:
    case SecondaryVocabIndex: {
      auto lit = getLiteralOrIri(id, context);
      return GeoPointOrWktValueGetter{}(lit, context);
    }
    case Bool:
    case Int:
    case Double:
    case Date:
    case Undefined:
    case TextRecordIndex:
    case WordVocabIndex:
    case TripleTermIndex:
    case BlankNodeIndex:
    case EncodedVal:
      return std::nullopt;
  }

  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

//______________________________________________________________________________
std::optional<ad_utility::GeoPointOrWkt> GeoPointOrWktValueGetter::operator()(
    const LiteralOrIri& litOrIri, const EvaluationContext*) const {
  if (litOrIri.isLiteral() && litOrIri.hasDatatype() &&
      litOrIri.getDatatype() == GEO_WKT_LITERAL) {
    return litOrIri.toStringRepresentation();
  }
  return std::nullopt;
}

//______________________________________________________________________________
CPP_template(typename T, typename ValueGetter)(
    requires(concepts::same_as<sparqlExpression::IdOrLiteralOrIri, T> ||
             concepts::same_as<std::optional<std::string>, T>))
T getValue(ValueId id, const sparqlExpression::EvaluationContext* context,
           ValueGetter& valueGetter) {
  using enum Datatype;
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case LocalVocabIndex:
    case EncodedVal:
    case VocabIndex:
    case SecondaryVocabIndex:
      return valueGetter(getLiteralOrIri(id, context), context);
    case TextRecordIndex:
    case WordVocabIndex:
    case TripleTermIndex:
    case BlankNodeIndex:
    case Bool:
    case Int:
    case Double:
    case Date:
    case GeoPoint:
    case Undefined:
      if constexpr (std::is_same_v<T, sparqlExpression::IdOrLiteralOrIri>) {
        return Id::makeUndefined();
      } else {
        return std::nullopt;
      }
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

//_____________________________________________________________________________
sparqlExpression::IdOrLiteralOrIri IriOrUriValueGetter::operator()(
    ValueId id, const EvaluationContext* context) const {
  return getValue<sparqlExpression::IdOrLiteralOrIri>(id, context, *this);
}

//______________________________________________________________________________
std::optional<std::string> LanguageTagValueGetter::operator()(
    ValueId id, const EvaluationContext* context) const {
  using enum Datatype;
  switch (id.getDatatype()) {
    case Bool:
    case Int:
    case Double:
    case Date:
    case GeoPoint:
      // For literals without language tag, we return an empty string per
      // standard.
      return {""};
    case Undefined:
    case EncodedVal:
    case VocabIndex:
    case LocalVocabIndex:
    case TextRecordIndex:
    case WordVocabIndex:
    case TripleTermIndex:
    case BlankNodeIndex:
    case SecondaryVocabIndex:
      return getValue<std::optional<std::string>>(id, context, *this);
  }
  AD_FAIL();
}

//______________________________________________________________________________
sparqlExpression::IdOrLiteralOrIri IriOrUriValueGetter::operator()(
    const LiteralOrIri& litOrIri, const EvaluationContext*) const {
  if (litOrIri.isIri()) {
    return LiteralOrIri{litOrIri.getIri()};
  }
  auto content = litOrIri.getLiteral().getContent();
  // An argument that contains an angle bracket is an error, which yields
  // `UNDEF`. For example, `IRI("a")` becomes `<a>`, but `IRI("<a>")` would
  // become `<<a>>`.
  //
  // NOTE: Angle brackets can never be part of an IRI. They are excluded by the
  // IRI grammar of RFC 3987 (section 2.2) and by the `IRIREF` production of
  // SPARQL and Turtle, because they delimit an IRI. QLever also cannot
  // represent such an IRI (its internal representation of an IRI is the string
  // with the enclosing angle brackets). Other characters that are not allowed
  // in an IRI (like spaces) are kept as they are, see
  // `qlever::util::ParsedIri`.
  if (content.find_first_of("<>") != std::string_view::npos) {
    return Id::makeUndefined();
  }
  return LiteralOrIri{Iri::fromIrirefWithoutBrackets(content)};
}

//______________________________________________________________________________
[[noreturn]] std::optional<qlever::util::ParsedIri> ParsedIriGetter::operator()(
    ValueId, const EvaluationContext*) const {
  // The base IRI argument of `IriOrUriExpression` is always an `IriExpression`
  // which evaluates to a `LocalVocabEntry`, never a `ValueId`. This overload
  // is required by the `Mixin` interface but is logically unreachable.
  AD_FAIL();
}

//______________________________________________________________________________
std::optional<qlever::util::ParsedIri> ParsedIriGetter::operator()(
    const LiteralOrIri& litOrIri, const EvaluationContext*) const {
  AD_CORRECTNESS_CHECK(litOrIri.isIri());
  const auto& iri = litOrIri.getIri();
  if (iri.empty()) {
    return std::nullopt;
  }
  return qlever::util::ParsedIri{iri.getContent()};
}

//______________________________________________________________________________
CPP_template_out_def(typename RequestedInfo)(
    requires ad_utility::RequestedInfoT<RequestedInfo>)
std::optional<ad_utility::GeometryInfo> GeometryInfoValueGetter<CPP_sfinae_args(
    RequestedInfo)>::getPrecomputedGeometryInfo(ValueId id,
                                                const EvaluationContext*
                                                    context) {
  auto datatype = id.getDatatype();
  if (datatype == Datatype::VocabIndex) {
    // All geometry strings encountered during index build have a precomputed
    // geometry info object.
    return context->_qec.getIndex().getVocab().getGeoInfo(id.getVocabIndex());
  }
  return std::nullopt;
}

//______________________________________________________________________________
CPP_template_out_def(typename RequestedInfo)(
    requires ad_utility::RequestedInfoT<RequestedInfo>)
std::optional<RequestedInfo> GeometryInfoValueGetter<CPP_sfinae_args(
    RequestedInfo)>::operator()(ValueId id,
                                const EvaluationContext * context) const {
  using enum Datatype;
  switch (id.getDatatype()) {  // LCOV_EXCL_BR_LINE
    case EncodedVal:
    case LocalVocabIndex:
    case VocabIndex:
    case SecondaryVocabIndex: {
      auto precomputed = getPrecomputedGeometryInfo(id, context);
      if (precomputed.has_value()) {
        // Empty if the index predates this info, see
        // `GeometryInfo::getSourceCrsType`.
        auto info = precomputed.value().getRequestedInfo<RequestedInfo>();
        if (info.has_value()) {
          return info;
        }
      }
      // No precomputed geometry info available: we have to fetch and parse
      // the string.
      auto lit = getLiteralOrIri(id, context);
      return GeometryInfoValueGetter{}(lit, context);
    }
    case GeoPoint:
      return ad_utility::GeometryInfo::fromGeoPoint(id.getGeoPoint())
          .getRequestedInfo<RequestedInfo>();
    case TextRecordIndex:
    case WordVocabIndex:
    case TripleTermIndex:
    case BlankNodeIndex:
    case Bool:
    case Int:
    case Double:
    case Date:
    case Undefined:
      return std::nullopt;
  }
  AD_FAIL();  // LCOV_EXCL_LINE
}  // LCOV_EXCL_LINE

//______________________________________________________________________________
CPP_template_out_def(typename RequestedInfo)(
    requires ad_utility::RequestedInfoT<RequestedInfo>)
std::optional<RequestedInfo> GeometryInfoValueGetter<CPP_sfinae_args(
    RequestedInfo)>::operator()(const LiteralOrIri & litOrIri,
                                [[maybe_unused]] const EvaluationContext *
                                    context) const {
  // If we receive only a literal, we have no choice but to parse it and compute
  // the geometry info ad hoc.
  if (litOrIri.isLiteral() && litOrIri.hasDatatype() &&
      litOrIri.getDatatype() == GEO_WKT_LITERAL) {
    auto wktLiteral = litOrIri.getLiteral().toStringRepresentation();
    return ad_utility::GeometryInfo::getRequestedInfo<RequestedInfo>(
        wktLiteral);
  }
  return std::nullopt;
}

// Explicit instantiations
namespace sparqlExpression::detail {
template struct GeometryInfoValueGetter<ad_utility::GeometryInfo>;
template struct GeometryInfoValueGetter<ad_utility::GeometryType>;
template struct GeometryInfoValueGetter<ad_utility::SourceCrsType>;
template struct GeometryInfoValueGetter<ad_utility::Centroid>;
template struct GeometryInfoValueGetter<ad_utility::BoundingBox>;
template struct GeometryInfoValueGetter<ad_utility::NumGeometries>;
template struct GeometryInfoValueGetter<ad_utility::MetricLength>;
template struct GeometryInfoValueGetter<ad_utility::MetricArea>;
template struct GeometryInfoValueGetter<ad_utility::SerializationType>;
template struct GeometryInfoValueGetter<ad_utility::GeometryStoreId>;
template struct GeometryInfoValueGetter<
    ad_utility::WithSourceCrs<ad_utility::Centroid>>;
template struct GeometryInfoValueGetter<
    ad_utility::WithSourceCrs<ad_utility::BoundingBox>>;
}  // namespace sparqlExpression::detail

//______________________________________________________________________________
std::optional<int64_t> IntValueGetter::operator()(
    const LiteralOrIri&, const EvaluationContext*) const {
  return std::nullopt;
}

//______________________________________________________________________________
std::optional<int64_t> IntValueGetter::operator()(
    ValueId id, const EvaluationContext*) const {
  if (id.getDatatype() == Datatype::Int) {
    return id.getInt();
  }
  return std::nullopt;
}

//______________________________________________________________________________
template <typename ValueGetter>
ad_utility::InputRangeTypeErased<typename ValueGetter::Value>
TypeErasedValueGetter<ValueGetter>::operator()(ExpressionResult res,
                                               EvaluationContext* context,
                                               size_t size) const {
  // Generate `numItems` many values from the `input` and apply the
  // `valueGetter` to each of the values.
  return std::visit(
      [&](auto input)
          -> ad_utility::InputRangeTypeErased<typename ValueGetter::Value> {
        return ad_utility::InputRangeTypeErased{valueGetterGenerator(
            size, context, std::move(input), ValueGetter{})};
      },
      std::move(res));
}

// Explicit instantiations of `TypeErasedValueGetter` for all value getter
// classes.
namespace sparqlExpression::detail {
template struct TypeErasedValueGetter<NumericValueGetter>;
template struct TypeErasedValueGetter<IsValidValueGetter>;
template struct TypeErasedValueGetter<EffectiveBooleanValueGetter>;
template struct TypeErasedValueGetter<StringValueGetter>;
template struct TypeErasedValueGetter<LiteralValueGetterWithStrFunction>;
template struct TypeErasedValueGetter<LiteralValueGetterWithoutStrFunction>;
template struct TypeErasedValueGetter<
    IsValueIdValueGetter<Datatype::BlankNodeIndex>>;
template struct TypeErasedValueGetter<IsValueIdValueGetter<Datatype::GeoPoint>>;
template struct TypeErasedValueGetter<
    IsValueIdValueGetter<Datatype::EncodedVal>>;
template struct TypeErasedValueGetter<IsNumericValueGetter>;
template struct TypeErasedValueGetter<IsIriValueGetter>;
template struct TypeErasedValueGetter<IsLiteralValueGetter>;
template struct TypeErasedValueGetter<DateValueGetter>;
template struct TypeErasedValueGetter<GeoPointValueGetter>;
template struct TypeErasedValueGetter<LiteralFromIdGetter>;
template struct TypeErasedValueGetter<ReplacementStringGetter>;
template struct TypeErasedValueGetter<ToNumericValueGetter>;
template struct TypeErasedValueGetter<DatatypeValueGetter>;
template struct TypeErasedValueGetter<IriValueGetter>;
template struct TypeErasedValueGetter<UnitOfMeasurementValueGetter>;
template struct TypeErasedValueGetter<CRSTypeValueGetter>;
template struct TypeErasedValueGetter<GeoPointOrWktValueGetter>;
template struct TypeErasedValueGetter<LanguageTagValueGetter>;
template struct TypeErasedValueGetter<IriOrUriValueGetter>;
template struct TypeErasedValueGetter<ParsedIriGetter>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::GeometryInfo>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::GeometryType>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::Centroid>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::BoundingBox>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::NumGeometries>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::SourceCrsType>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::MetricLength>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::MetricArea>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::SerializationType>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::GeometryStoreId>>;
template struct TypeErasedValueGetter<
    GeometryInfoValueGetter<ad_utility::WithSourceCrs<ad_utility::Centroid>>>;
template struct TypeErasedValueGetter<GeometryInfoValueGetter<
    ad_utility::WithSourceCrs<ad_utility::BoundingBox>>>;
template struct TypeErasedValueGetter<StringOrDateGetter>;
template struct TypeErasedValueGetter<IntValueGetter>;
template struct TypeErasedValueGetter<RegexValueGetter>;
template struct TypeErasedValueGetter<RdfTermValueGetter>;
template struct TypeErasedValueGetter<AlwaysTrueValueGetter>;
template struct TypeErasedValueGetter<NumericOrDateValueGetter>;

}  // namespace sparqlExpression::detail
