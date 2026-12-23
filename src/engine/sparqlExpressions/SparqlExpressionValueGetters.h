// Copyright 2021 - 2024
// University of Freiburg
// Chair of Algorithms and Data Structures
//
// Authors: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//           Hannah Bast <bast@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_SPARQLEXPRESSIONVALUEGETTERS_H
#define QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_SPARQLEXPRESSIONVALUEGETTERS_H

#include <re2/re2.h>

#include "backports/StartsWithAndEndsWith.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/sparqlExpressions/SparqlExpressionTypes.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/ExportIds.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/GeometryInfo.h"
#include "util/ConstexprSmallString.h"
#include "util/Iterators.h"
#include "util/LruCache.h"
#include "util/ParsedIri.h"
#include "util/TypeTraits.h"
#include "util/UnitOfMeasurement.h"

/// Several classes that can be used as the `ValueGetter` template
/// argument in the SparqlExpression templates in `SparqlExpression.h`

namespace sparqlExpression::detail {

using LiteralOrIri = ad_utility::triple_component::LiteralOrIri;
using Iri = ad_utility::triple_component::Iri;

// An empty struct to represent a non-numeric value in a context where only
// numeric values make sense.
struct NotNumeric {};
// The input to an expression that expects a numeric value.
using NumericValue = std::variant<NotNumeric, double, int64_t>;
using IntOrDouble = std::variant<double, int64_t>;
// The input to an expression that expects a numeric value or a
// `DateYearOrDuration`. Will be used in `NumericBinaryExpressions.cpp` to allow
// for subtraction of `DateYearOrDuration` objects.
using NumericOrDateValue =
    std::variant<NotNumeric, double, int64_t, DateYearOrDuration>;

// Return type for `DatatypeValueGetter`.
using LiteralOrString =
    std::variant<std::monostate, ad_utility::triple_component::Literal,
                 std::string>;

// Used as return type for `IriValueGetter` and `DatatypeValueGetter`
using OptIri = std::optional<Iri>;

// Used in `ConvertToNumericExpression.cpp` to allow for conversion of more
// general args to a numeric value (-> `int64_t or double`).
using IntDoubleStr = std::variant<std::monostate, int64_t, double, std::string>;

// Ensures that the T value is convertible to a numeric Id.
template <typename T>
CPP_concept ValueAsNumericId =
    concepts::integral<T> || ql::concepts::floating_point<T> ||
    ad_utility::SimilarToAny<T, Id, NotNumeric, NumericValue>;

// Convert a numeric value (either a plain number, or the `NumericValue` variant
// from above) into an `ID`. When `NanOrInfToUndef` is `true` then floating
// point `NaN` or `+-infinity` values will become `Id::makeUndefined()`.
CPP_template(bool NanOrInfToUndef = false, typename T)(
    requires ValueAsNumericId<T>)
Id makeNumericId(T t) {
  if constexpr (concepts::integral<T>) {
    return Id::makeFromInt(t);
  } else if constexpr (ql::concepts::floating_point<T> && NanOrInfToUndef) {
    return std::isfinite(t) ? Id::makeFromDouble(t) : Id::makeUndefined();
  } else if constexpr (ql::concepts::floating_point<T> && !NanOrInfToUndef) {
    return Id::makeFromDouble(t);
  } else if constexpr (concepts::same_as<NotNumeric, T>) {
    return Id::makeUndefined();
  } else if constexpr (concepts::same_as<NumericValue, T>) {
    return std::visit([](const auto& x) { return makeNumericId(x); }, t);
  } else {
    static_assert(concepts::same_as<Id, T>);
    return t;
  }
}

// All the numeric value getters have an `operator()` for `ValueId` and one for
// `std::string`. This mixin adds the `operator()` for the `IdOrLocalVocabEntry`
// variant via the CRTP pattern.
template <typename Self>
struct Mixin {
  decltype(auto) operator()(IdOrLocalVocabEntry s,
                            const EvaluationContext* ctx) const {
    return std::visit(
        [this, ctx](auto el) {
          return static_cast<const Self*>(this)->operator()(el, ctx);
        },
        std::move(s));
  }
};

// Return `NumericValue` which is then used as the input to numeric expressions.
struct NumericValueGetter : Mixin<NumericValueGetter> {
  using Value = NumericValue;
  using Mixin<NumericValueGetter>::operator();
  NumericValue operator()(const LiteralOrIri&, const EvaluationContext*) const {
    return NotNumeric{};
  }

  // NOTE: This is defined inline, because it is called once per input row
  // by many numeric expressions and aggregates.
  NumericValue operator()(ValueId id, const EvaluationContext*) const {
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
};

// Return `NumericOrDateValue` which is then used as the input to numeric
// expressions.
struct NumericOrDateValueGetter : Mixin<NumericOrDateValueGetter> {
  using Mixin<NumericOrDateValueGetter>::operator();
  using Value = NumericOrDateValue;
  // Same as in `NumericValueGetter`.
  // Here a `LiteralOrIri` can never be of type `bool`, `int`, `double` or
  // `DateYearOrDuration`. These types were already folded into `ValueId`s.
  NumericOrDateValue operator()(const LiteralOrIri&,
                                const EvaluationContext*) const {
    return NotNumeric{};
  }

  NumericOrDateValue operator()(ValueId id, const EvaluationContext*) const;
};

/// Return the type exactly as it was passed in.
/// This class is needed for the distinct calculation in the aggregates.
struct ActualValueGetter {
  // Simply preserve the input from numeric values
  template <typename T>
  T operator()(T v, const EvaluationContext*) const {
    return v;
  }
};

/// Returns true iff the valid is not a NULL/UNDEF value (from optional) and
/// not a nan (signalling an error in a previous calculation).
struct IsValidValueGetter : Mixin<IsValidValueGetter> {
  using Value = bool;
  using Mixin<IsValidValueGetter>::operator();
  // check for NULL/UNDEF values.
  bool operator()(ValueId id, const EvaluationContext*) const {
    // Every knowledge base value that is bound converts to "True"
    // TODO<joka921> check for the correct semantics of the error handling and
    // implement it in a further version.
    return !id.isUndefined();
  }

  bool operator()(const LiteralOrIri&, const EvaluationContext*) const {
    return true;
  }
};

// Return a boolean value that is used for AND, OR and NOT expressions.
// See section 17.2.2 of the Sparql Standard
struct EffectiveBooleanValueGetter : Mixin<EffectiveBooleanValueGetter> {
  using Mixin<EffectiveBooleanValueGetter>::operator();
  enum struct Result { False, True, Undef };
  using Value = Result;

  Result operator()(ValueId id, const EvaluationContext*) const;

  // Nonempty strings are true.
  Result operator()(const LiteralOrIri& s, const EvaluationContext*) const {
    return s.getContent().empty() ? Result::False : Result::True;
  }
};

// This class can be used as the `ValueGetter` argument of Expression
// templates. It produces a string value.
struct StringValueGetter : Mixin<StringValueGetter> {
  using Value = std::optional<std::string>;
  using Mixin<StringValueGetter>::operator();
  std::optional<std::string> operator()(ValueId,
                                        const EvaluationContext*) const;

  // TODO<joka921> probably we should return a reference or a view here.
  std::optional<std::string> operator()(const LiteralOrIri& s,
                                        const EvaluationContext*) const {
    return std::string(s.getContent());
  }
};

// This class can be used as the `ValueGetter` argument of Expression
// templates. It implicitly applies the STR() function. In particular,
// all datatypes are removed, language tags are preserved,
// see `ql::exportIds::idToLiteral` for details.
struct LiteralValueGetterWithStrFunction
    : Mixin<LiteralValueGetterWithStrFunction> {
  using Value = std::optional<ad_utility::triple_component::Literal>;
  using Mixin<LiteralValueGetterWithStrFunction>::operator();

  std::optional<ad_utility::triple_component::Literal> operator()(
      ValueId, const EvaluationContext*) const;

  std::optional<ad_utility::triple_component::Literal> operator()(
      const LiteralOrIri& s, const EvaluationContext*) const;
};

// Same as above but only literals no datatype are
// returned. This is used in the string expressions in `StringExpressions.cpp`.
struct LiteralValueGetterWithoutStrFunction
    : Mixin<LiteralValueGetterWithoutStrFunction> {
  using Value = std::optional<ad_utility::triple_component::Literal>;
  using Mixin<LiteralValueGetterWithoutStrFunction>::operator();

  std::optional<ad_utility::triple_component::Literal> operator()(
      ValueId, const EvaluationContext*) const;

  std::optional<ad_utility::triple_component::Literal> operator()(
      const LiteralOrIri& s, const EvaluationContext*) const;
};
// Boolean value getter that checks whether the given `Id` is a `ValueId` of the
// given `datatype`.
//
// NOTE: For this and all the `is...` getters below, the result for UNDEF is
// UNDEF, because an unbound argument is an error in SPARQL.
template <Datatype datatype>
struct IsValueIdValueGetter : Mixin<IsValueIdValueGetter<datatype>> {
  using Value = Id;
  using Mixin<IsValueIdValueGetter>::operator();
  Id operator()(Id id, const EvaluationContext*) const {
    if (id.isUndefined()) {
      return Id::makeUndefined();
    }
    return Id::makeFromBool(id.getDatatype() == datatype);
  }

  Id operator()(const LiteralOrIri&, const EvaluationContext*) const {
    return Id::makeFromBool(false);
  }
};

// Boolean value getter for `isNumeric`. Regarding which datatypes count as
// numeric, see https://www.w3.org/TR/sparql11-query/#operandDataTypes .
struct IsNumericValueGetter : Mixin<IsNumericValueGetter> {
  using Value = Id;
  using Mixin<IsNumericValueGetter>::operator();
  Id operator()(ValueId id, const EvaluationContext*) const {
    if (id.isUndefined()) {
      return Id::makeUndefined();
    }
    Datatype datatype = id.getDatatype();
    return Id::makeFromBool(datatype == Datatype::Double ||
                            datatype == Datatype::Int);
  }
  Id operator()(const LiteralOrIri&, const EvaluationContext*) const {
    return Id::makeFromBool(false);
  }
};

// Boolean value getters for `isIRI`, `isBlank`, and `isLiteral`.
template <auto isSomethingFunction, const auto& isLiteralOrIriSomethingFunction>
struct IsSomethingValueGetter
    : Mixin<IsSomethingValueGetter<isSomethingFunction,
                                   isLiteralOrIriSomethingFunction>> {
  using Value = Id;
  using Mixin<IsSomethingValueGetter>::operator();
  Id operator()(ValueId id, const EvaluationContext* context) const;

  Id operator()(const LiteralOrIri& s, const EvaluationContext*) const {
    // TODO<joka921> Use the `isLiteral` etc. functions directly as soon as the
    // local vocabulary also stores `LiteralOrIri`.
    return Id::makeFromBool(ql::starts_with(s.toStringRepresentation(),
                                            isLiteralOrIriSomethingFunction));
  }
};
inline constexpr auto isIriPrefix = ad_utility::ConstexprSmallString<2>{"<"};
inline constexpr auto isLiteralPrefix =
    ad_utility::ConstexprSmallString<2>{"\""};
using IsIriValueGetter =
    IsSomethingValueGetter<&ql::exportIds::isIri, isIriPrefix>;
using IsLiteralValueGetter =
    IsSomethingValueGetter<&ql::exportIds::isLiteral, isLiteralPrefix>;

// This class can be used as the `ValueGetter` argument of Expression
// templates. It produces a `std::optional<DateYearOrDuration>`.
struct DateValueGetter : Mixin<DateValueGetter> {
  using Mixin<DateValueGetter>::operator();
  using Opt = std::optional<DateYearOrDuration>;
  using Value = Opt;

  Opt operator()(ValueId id, const EvaluationContext*) const {
    if (id.getDatatype() == Datatype::Date) {
      return id.getDate();
    } else {
      return std::nullopt;
    }
  }

  Opt operator()(const LiteralOrIri&, const EvaluationContext*) const {
    return std::nullopt;
  }
};

/// This class can be used as the `ValueGetter` argument of Expression
/// templates. It produces a `std::optional<GeoPoint>`.
struct GeoPointValueGetter : Mixin<GeoPointValueGetter> {
  using Mixin<GeoPointValueGetter>::operator();
  using Opt = std::optional<GeoPoint>;
  using Value = Opt;

  Opt operator()(ValueId id, const EvaluationContext*) const {
    if (id.getDatatype() == Datatype::GeoPoint) {
      return id.getGeoPoint();
    } else {
      return std::nullopt;
    }
  }

  Opt operator()(const LiteralOrIri&, const EvaluationContext*) const {
    return std::nullopt;
  }
};

// If the `id` points to a literal, return the contents of that literal (without
// the quotation marks). For all other types (IRIs, numbers, etc.) return
// `std::nullopt`. This is used for expressions that work on strings, but for
// the input of which the `STR()` function was not used in a query.
struct LiteralFromIdGetter : Mixin<LiteralFromIdGetter> {
  using Value = std::optional<std::string>;
  using Mixin<LiteralFromIdGetter>::operator();
  std::optional<std::string> operator()(ValueId id,
                                        const EvaluationContext* context) const;
  std::optional<std::string> operator()(const LiteralOrIri& s,
                                        const EvaluationContext*) const {
    if (s.isIri()) {
      return std::nullopt;
    }
    return std::string{s.getContent()};
  }
};

// Similar to `LiteralFromIdGetter`, but converts the replacement string of
// `fn:replace` into the rewrite string that RE2 expects. So '$1 \\ \$' becomes
// '\1 \\ $'. Return `std::nullopt` if the replacement string is invalid (error
// `FORX0004` in the XPath standard).
//
// NOTE 1: A replacement string is invalid if it contains a `$` that is neither
// escaped nor followed by a digit, or a `\` that is not part of `\\` or `\$`.
//
// NOTE 2: A reference keeps all the digits that follow the `$`, so the result
// is not yet a valid rewrite string if these are more than one. Which of them
// belong to the group number depends on the pattern (see
// `adaptRewriteToPattern` in `ReplaceExpression.cpp`).
struct ReplacementStringGetter : Mixin<ReplacementStringGetter> {
  using Value = std::optional<std::string>;
  using Mixin<ReplacementStringGetter>::operator();
  std::optional<std::string> operator()(ValueId,
                                        const EvaluationContext*) const;

  std::optional<std::string> operator()(const LiteralOrIri& s,
                                        const EvaluationContext*) const;

 private:
  static std::optional<std::string> convertToReplacementString(
      std::string_view view);
};

// Convert the input into a `shared_ptr<RE2>`. Return nullptr if the input is
// not convertible to a string.
struct RegexValueGetter {
  mutable ad_utility::util::LRUCache<std::string, std::shared_ptr<RE2>> cache_{
      100};
  using Value = std::shared_ptr<RE2>;
  template <typename S>
  auto operator()(S&& input, const EvaluationContext* context) const
      -> CPP_ret(Value)(requires SingleExpressionResult<S>&& ranges::invocable<
                        LiteralFromIdGetter, S&&, const EvaluationContext*>) {
    auto str = LiteralFromIdGetter{}(AD_FWD(input), context);
    if (!str.has_value()) {
      return nullptr;
    }
    return cache_.getOrCompute(str.value(), [](const std::string& value) {
      return std::make_shared<RE2>(value, RE2::Quiet);
    });
  }
};

// `ToNumericValueGetter` returns `IntDoubleStr` a `std::variant` object which
// can contain: `int64_t`, `double`, `std::string` or `std::monostate`(empty).
struct ToNumericValueGetter : Mixin<ToNumericValueGetter> {
  using Value = IntDoubleStr;
  using Mixin<ToNumericValueGetter>::operator();
  IntDoubleStr operator()(ValueId id, const EvaluationContext*) const;
  IntDoubleStr operator()(const LiteralOrIri& s,
                          const EvaluationContext*) const;
};

// ValueGetter for implementation of datatype() in RdfTermExpressions.cpp.
// Returns an object of type std::variant<std::monostate,
// ad_utility::triple_component::Literal, std::string> object.
struct DatatypeValueGetter : Mixin<DatatypeValueGetter> {
  using Value = OptIri;
  using Mixin<DatatypeValueGetter>::operator();
  OptIri operator()(ValueId id, const EvaluationContext* context) const;
  OptIri operator()(const LiteralOrIri& litOrIri,
                    const EvaluationContext* context) const;
};

// `IriValueGetter` returns an
// `std::optional<ad_utility::triple_component::Iri>` object. If the
// `LiteralOrIri` object contains an `Iri`, the Iri is returned. This
// ValueGetter is currently used in `StrLangAndStrDtExpressions.cpp` within
// the implementation of `STRDT()`.
struct IriValueGetter : Mixin<IriValueGetter> {
  using Value = OptIri;
  using Mixin<IriValueGetter>::operator();
  OptIri operator()([[maybe_unused]] ValueId id,
                    const EvaluationContext*) const {
    return std::nullopt;
  }
  OptIri operator()(const LiteralOrIri& s, const EvaluationContext*) const;
};

// `EnumValueGetter` turns an IRI, or a literal of datatype `xsd:anyURI`, into
// a value of an enum via the function `iriToValue` (which takes the IRI
// without brackets). Everything else, including unknown IRIs, becomes the enum
// value `undefined`. Instances are `UnitOfMeasurementValueGetter` and
// `CRSTypeValueGetter` below.
CPP_template(auto iriToValue, auto undefined)(
    requires ad_utility::InvocableWithExactReturnType<
        decltype(iriToValue), decltype(undefined), std::string_view>)
struct EnumValueGetter : Mixin<EnumValueGetter<iriToValue, undefined>> {
  using Value = decltype(undefined);
  // Cache for the ID path. Its size must be at least twice the number of
  // values of the enum (each value has an IRI and a literal form), 32 covers
  // both instances.
  mutable ad_utility::util::LRUCache<ValueId, Value> cache_{32};
  using Mixin<EnumValueGetter<iriToValue, undefined>>::operator();
  Value operator()(ValueId id, const EvaluationContext*) const;
  Value operator()(const LiteralOrIri& s, const EvaluationContext*) const;

  // The actual implementation for a given `LiteralOrIri`, which does not need
  // an `EvaluationContext`. Used by the `geof:distance` filter substitution
  // during query planning, where there is none.
  static Value litOrIriToValue(const LiteralOrIri& s);
};

using UnitOfMeasurementValueGetter =
    EnumValueGetter<&ad_utility::detail::iriToUnitOfMeasurement,
                    UnitOfMeasurement::UNKNOWN>;

using CRSTypeValueGetter =
    EnumValueGetter<&ad_utility::SourceCrsType::iriToCrsType,
                    ad_utility::crsTypeUnsupported>;

// This value getter retrieves geometries: `GeoPoints` or literals with
// `geo:wktLiteral` datatype.
struct GeoPointOrWktValueGetter : Mixin<GeoPointOrWktValueGetter> {
  using Value = std::optional<ad_utility::GeoPointOrWkt>;
  using Mixin<GeoPointOrWktValueGetter>::operator();
  std::optional<ad_utility::GeoPointOrWkt> operator()(
      ValueId id, const EvaluationContext*) const;
  std::optional<ad_utility::GeoPointOrWkt> operator()(
      const LiteralOrIri&, const EvaluationContext*) const;
};

// `LanguageTagValueGetter` returns an `std::optional<std::string>` object
// which contains the language tag if previously set w.r.t. given
// `Id`/`Literal`. This ValueGetter is currently used within
// `LangExpression.cpp` for the (simple) implementation of the
// `LANG()`-expression.
struct LanguageTagValueGetter : Mixin<LanguageTagValueGetter> {
  using Value = std::optional<std::string>;
  using Mixin<LanguageTagValueGetter>::operator();
  std::optional<std::string> operator()(ValueId id,
                                        const EvaluationContext* context) const;
  std::optional<std::string> operator()(
      const LiteralOrIri& litOrIri,
      [[maybe_unused]] const EvaluationContext*) const {
    if (litOrIri.isLiteral()) {
      if (litOrIri.hasLanguageTag()) {
        return std::string(litOrIri.getLanguageTag());
      }
      // If we encounter a literal without a language tag, we return an empty
      // string by the definition of the Sparql-standard.
      return "";
    } else {
      return std::nullopt;
    }
  }
};

// Value getter for implementing the expressions `IRI()`/`URI()`.
struct IriOrUriValueGetter : Mixin<IriOrUriValueGetter> {
  using Value = IdOrLiteralOrIri;
  using Mixin<IriOrUriValueGetter>::operator();
  IdOrLiteralOrIri operator()(ValueId id,
                              const EvaluationContext* context) const;
  IdOrLiteralOrIri operator()(const LiteralOrIri& litOrIri,
                              const EvaluationContext* context) const;
};

// Value getter for the base IRI of the expressions `IRI()`/`URI()`. Returns
// `std::nullopt` for the empty IRI (which stands for "no base IRI").
//
// NOTE: A `ParsedIri` only stores the IRI as a string. The base IRI is split
// into its components again for every IRI reference that is resolved against
// it, which is cheap (see `ParsedIri.cpp`).
struct ParsedIriGetter : Mixin<ParsedIriGetter> {
  using Value = std::optional<qlever::util::ParsedIri>;
  using Mixin<ParsedIriGetter>::operator();
  [[noreturn]] std::optional<qlever::util::ParsedIri> operator()(
      ValueId id, const EvaluationContext* context) const;
  std::optional<qlever::util::ParsedIri> operator()(
      const LiteralOrIri& litOrIri, const EvaluationContext* context) const;
};

// Value getter for `GeometryInfo` objects or parts thereof. If a `ValueId`
// holding a `VocabIndex` is given and QLever's index is built using the
// `GeoVocabulary`, the `GeometryInfo` is fetched from the precomputed file
// and the `RequestedInfo` is extracted from it. If no precomputed
// `GeometryInfo` is available, the WKT literal is parsed and only the
// `RequestedInfo` is computed ad hoc (for example the bounding box is not
// calculated, when requesting the centroid).

CPP_template(typename RequestedInfo = ad_utility::GeometryInfo)(
    requires ad_utility::RequestedInfoT<RequestedInfo>)
struct GeometryInfoValueGetter : Mixin<GeometryInfoValueGetter<RequestedInfo>> {
  using Value = std::optional<RequestedInfo>;
  using Mixin<GeometryInfoValueGetter<RequestedInfo>>::operator();
  std::optional<RequestedInfo> operator()(
      ValueId id, const EvaluationContext* context) const;
  std::optional<RequestedInfo> operator()(
      const LiteralOrIri& litOrIri, const EvaluationContext* context) const;

  // Helper: This function returns a `GeometryInfo` object if it can be fetched
  // from a precomputation result. Otherwise `std::nullopt` is returned.
  static std::optional<ad_utility::GeometryInfo> getPrecomputedGeometryInfo(
      ValueId id, const EvaluationContext* context);
};

// Defines the return type for value-getter `StringOrDateGetter`.
using OptStringOrDate =
    std::optional<std::variant<DateYearOrDuration, std::string>>;

// This value-getter retrieves `DateYearOrDuration` or `std::string`
// (from literal) values.
struct StringOrDateGetter : Mixin<StringOrDateGetter> {
  using Value = OptStringOrDate;
  using Mixin<StringOrDateGetter>::operator();
  // Remark: We use only LiteralFromIdGetter because Iri values should never
  // contain date-related string values.
  OptStringOrDate operator()(ValueId id,
                             const EvaluationContext* context) const {
    if (id.getDatatype() == Datatype::Date) {
      return id.getDate();
    }
    return LiteralFromIdGetter{}(id, context);
  }
  OptStringOrDate operator()(const LiteralOrIri& litOrIri,
                             const EvaluationContext* context) const {
    return LiteralFromIdGetter{}(litOrIri, context);
  }
};

// Value getter that returns only integer values (unlike `NumericValueGetter`
// which returns double or int).
struct IntValueGetter : Mixin<IntValueGetter> {
  using Value = std::optional<int64_t>;
  using Mixin<IntValueGetter>::operator();
  std::optional<int64_t> operator()(const LiteralOrIri& litOrIri,
                                    const EvaluationContext*) const;

  std::optional<int64_t> operator()(ValueId id, const EvaluationContext*) const;
};

// Value getter that returns the RDF term itself (and not its value, its string,
// etc.), unchanged. Used for the `sameTerm` function, which compares RDF terms.
//
// NOTE: The overload for a `LocalVocabEntry` deliberately does not take a
// `LiteralOrIri`, because the `LocalVocabEntry` caches the position of its word
// in the vocabulary of the index, which is required to compare it with an `Id`.
struct RdfTermValueGetter : Mixin<RdfTermValueGetter> {
  using Value = IdOrLocalVocabEntry;
  using Mixin<RdfTermValueGetter>::operator();
  IdOrLocalVocabEntry operator()(ValueId id, const EvaluationContext*) const {
    return id;
  }
  IdOrLocalVocabEntry operator()(LocalVocabEntry entry,
                                 const EvaluationContext*) const {
    return entry;
  }
};

// Dummy value getter that always returns true, only used for unit tests.
struct AlwaysTrueValueGetter : Mixin<AlwaysTrueValueGetter> {
  using Value = bool;
  template <typename... Args>
  Value operator()(Args&&...) const {
    return true;
  }
};

// A struct that converts one of the overloaded `value getters` from
// `SparqlExpressionValueGetters.h` into a callable that takes an
// `ExpressionResult` variant, and returns a `TypeErasedInputRange`. This is
// exactly the signature that the type erased expression implementation in
// `NaryExpressionImpl` requires.
// NOTE: As this is used only in the cheaper compilation mode, we have
// deliberately moved the definition of the `operator()` into the `.cpp` file.
// When adding a new value getter above, an explicit instantiation for this
// class thus has to be added there.
template <typename ValueGetter>
struct TypeErasedValueGetter {
  ad_utility::InputRangeTypeErased<typename ValueGetter::Value> operator()(
      ExpressionResult res, EvaluationContext* context, size_t size) const;
};

}  // namespace sparqlExpression::detail

#endif  // QLEVER_SRC_ENGINE_SPARQLEXPRESSIONS_SPARQLEXPRESSIONVALUEGETTERS_H
