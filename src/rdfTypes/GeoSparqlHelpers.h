// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2025 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2026 Yannik Schnell github@yarox-1, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_RDFTYPES_GEOSPARQLHELPERS_H
#define QLEVER_SRC_RDFTYPES_GEOSPARQLHELPERS_H

#include <absl/strings/str_cat.h>

#include <cmath>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <variant>

#include "engine/SpatialJoinConfig.h"
#include "engine/sparqlExpressions/SparqlExpressionTypes.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/LocalVocabEntry.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/GeometryInfo.h"
#include "rdfTypes/Iri.h"
#include "rdfTypes/Literal.h"
#include "util/BitUtils.h"
#include "util/UnitOfMeasurement.h"

// If `filter` is a syntactically valid DE-9IM filter pattern (i.e. exactly 9
// characters, each one of `0`-`2`, `T`/`t`, `F`/`f`, or `*`, see
// `De9imFilterString`), return it as a `De9imFilterString`, else
// `std::nullopt`. Note: this does not check whether the pattern can match
// disjoint geometries, see `de9imFilterCanMatchDisjoint` below for that.
//
// Defined here (rather than in `parser/SpatialQuery.{h,cpp}`, its original
// home) because it is called both from `SpatialQuery.cpp` (part of the
// `sparqlParser` library) and from `GeoRelationExpression.cpp` (part of the
// `sparqlExpressions` library); `sparqlParser` depends on `sparqlExpressions`,
// not the other way around, so no single one of those libraries can hold the
// only definition. `rdfTypes`, which this header belongs to, is a dependency
// of both.
std::optional<De9imFilterString> parseDe9imFilterString(
    std::string_view filter);

// Whether the given (syntactically valid) DE-9IM `filter` could match a
// disjoint pair of geometries. Patterns for which this holds (e.g.
// `*********` or the literal disjoint pattern `FF*FF****`) are unsupported:
// the pinned `libspatialjoin` never enumerates disjoint candidate pairs to
// its callback (see `Sweeper::doDE9IMCheck`), regardless of the configured
// filter, so accepting such a pattern would silently omit matching disjoint
// pairs from the result.
//
// The DE-9IM matrix entries are ordered II, IB, IE, BI, BB, BE, EI, EB, EE. A
// pair of geometries is disjoint iff II, IB, BI, and BB (indices 0, 1, 3, 4)
// are all `F`. A filter character only excludes `F` if it is a digit, `T`, or
// `t`; `*` and `F`/`f` both admit it. If all four of these positions admit
// `F`, the pattern could match a disjoint pair.
bool de9imFilterCanMatchDisjoint(const De9imFilterString& filter);

namespace ad_utility {

namespace detail {

static constexpr double invalidCoordinate =
    std::numeric_limits<double>::quiet_NaN();

// TODO: Make the SPARQL expressions work for function pointers or
// std::function.

// Parse a single WKT point and return a pair of longitude and latitude, or a
// pair of `invalidCoordinate` if `point` is not a WKT point in `defaultCrs`
// (CRS84, with or without the IRI).
//
// NOTE: `point` may be enclosed in the quotes of a literal, they are skipped.
// This way, the string of a `Literal` can be passed without copying it.
std::pair<double, double> parseWktPoint(const std::string& point);

// Calculate geographic distance between points in kilometers using s2geometry.
double wktDistImpl(GeoPoint point1, GeoPoint point2);

// Helper to avoid including `GeometryInfoHelpersImpl.h`
std::optional<std::string> geometryNAsWkt(GeoPointOrWkt wkt, int64_t n);

// Helper to avoid including `GeometryInfoHelpersImpl.h`. Project the geometry
// given by `wkt` to `targetCrs` and return it as WKT, with the IRI of the
// target CRS in front (none for the default CRS). Returns `std::nullopt` for
// invalid WKT, for an unsupported source or target CRS, and for a geometry
// that reaches beyond the latitude range of Web Mercator (about 85.05 degrees)
// when that is the target CRS.
std::optional<std::string> transformAsWkt(
    const GeoPointOrWkt& wkt, const ::util::geo::CRSType& targetCrs);

// Simplify a WKT geometry using `pb_util`. The returned WKT string has neither
// quotation marks nor a datatype yet.
std::optional<std::string> simplifyWkt(GeoPointOrWkt wkt, double tolerance);

// Convert a geometry to a GeoJSON geometry object. The returned string has
// neither quotation marks nor a datatype yet. The coordinates of a `GeoPoint`
// are rounded to the six decimals of its WKT export.
std::optional<std::string> wktToGeoJson(const GeoPointOrWkt& wkt);

const auto wktLiteralIri =
    triple_component::Iri::fromIrirefWithoutBrackets(GEO_WKT_LITERAL);

// Calculate geographic distance between geometries in meters using `pb_util`.
std::optional<double> wktDistLibSpatialJoinImpl(const GeoPointOrWkt& a,
                                                const GeoPointOrWkt& b);

// A geometry in the form needed to evaluate the `geof:sf...` relations on it.
// Preparing a geometry (parsing the WKT and sorting its parts) is much more
// expensive than copying the result, which shares the prepared data.
class GeometryForRelation {
 public:
  struct Impl;

  // Prepare the given geometry, return `std::nullopt` if it cannot be parsed.
  static std::optional<GeometryForRelation> fromGeoPointOrWkt(
      const GeoPointOrWkt& geometry);

  const Impl& impl() const { return *impl_; }

 private:
  explicit GeometryForRelation(std::shared_ptr<const Impl> impl)
      : impl_{std::move(impl)} {}
  std::shared_ptr<const Impl> impl_;
};

// Evaluate one of the `geof:sf...` relations on a pair of geometries via their
// DE-9IM matrix (as opposed to rewriting to a `SpatialJoin`). `Relation` must
// not be `WITHIN_DIST` or `DE9IM`. Explicitly instantiated in the .cpp file for
// the other eight relations to avoid including `GeometryInfoHelpersImpl.h`.
template <SpatialJoinType::Enum Relation>
bool georel(const GeometryForRelation& left, const GeometryForRelation& right);

// Return `false` if two geometries with the given bounding boxes cannot be in
// the given `Relation`, without looking at the geometries. All eight relations
// require that the boxes intersect. `CONTAINS`, `COVERS`, `WITHIN` and `EQUALS`
// also require that one box lies inside the other.
bool boundingBoxesAllowRelation(SpatialJoinType::Enum relation,
                                const BoundingBox& left,
                                const BoundingBox& right);

}  // namespace detail

// Return the longitude coordinate from a WKT point.
class WktLongitude {
 public:
  double operator()(const std::optional<GeoPoint>& point) const {
    if (!point.has_value()) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    return point.value().getLng();
  }
};

// Return the latitude coordinate from a WKT point.
class WktLatitude {
 public:
  double operator()(const std::optional<GeoPoint>& point) const {
    if (!point.has_value()) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    return point.value().getLat();
  }
};

// Compute the distance between two WKT geometries.
class WktDist {
 public:
  double operator()(
      const std::optional<GeoPointOrWkt>& geom1,
      const std::optional<GeoPointOrWkt>& geom2,
      const std::optional<UnitOfMeasurement>& unit = std::nullopt) const {
    if (!geom1.has_value() || !geom2.has_value()) {
      return std::numeric_limits<double>::quiet_NaN();
    }

    auto dist = detail::wktDistLibSpatialJoinImpl(geom1.value(), geom2.value());
    if (!dist.has_value()) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    return detail::kilometerToUnit(dist.value() / 1000.0, unit);
  }
};

// Compute the distance between two WKT points in meters.
class WktMetricDist {
 public:
  double operator()(const std::optional<GeoPointOrWkt>& geom1,
                    const std::optional<GeoPointOrWkt>& geom2) const {
    return WktDist{}(geom1, geom2, UnitOfMeasurement::METERS);
  }
};

// Compute the length of a WKT geometry.
class WktLength {
 public:
  ValueId operator()(
      const std::optional<MetricLength>& len,
      const std::optional<UnitOfMeasurement>& unit = std::nullopt) const {
    if (!len.has_value()) {
      return ValueId::makeUndefined();
    }
    return ValueId::makeFromDouble(
        detail::kilometerToUnit(len.value().length() / 1000.0, unit));
  }
};

// Compute the length of a WKT geometry in meters.
class WktMetricLength {
 public:
  ValueId operator()(const std::optional<MetricLength>& len) const {
    if (!len.has_value()) {
      return ValueId::makeUndefined();
    }
    return ValueId::makeFromDouble(len.value().length());
  }
};

// Get the centroid of a geometry, as a `GeoPoint` for a geometry in CRS84 and
// as a WKT literal in the CRS of the geometry otherwise.
class WktCentroid {
 public:
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<WithSourceCrs<Centroid>>& geom) const {
    if (!geom.has_value()) {
      return ValueId::makeUndefined();
    }
    const auto& [centroid, sourceCrs] = geom.value();
    if (sourceCrs == SourceCrsType{crsTypeCrs84}) {
      return ValueId::makeFromGeoPoint(centroid.centroid());
    }
    using namespace triple_component;
    auto lit = Literal::literalWithoutQuotes(centroid.asWkt(sourceCrs));
    lit.addDatatype(detail::wktLiteralIri);
    return {LiteralOrIri{std::move(lit)}};
  }
};

// Get the bounding box of a geometry as a WKT literal in the CRS of the
// geometry.
class WktEnvelope {
 public:
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<WithSourceCrs<BoundingBox>>& geom) const {
    if (!geom.has_value()) {
      return ValueId::makeUndefined();
    }
    const auto& [boundingBox, sourceCrs] = geom.value();
    using namespace triple_component;
    auto lit = Literal::literalWithoutQuotes(boundingBox.asWkt(sourceCrs));
    lit.addDatatype(detail::wktLiteralIri);
    return {LiteralOrIri{std::move(lit)}};
  }
};

// Get one of the two bounding box corners as `GeoPoint`s.
template <BoundingBoxCorner RequestedCorner>
class WktEnvelopeCorner {
 public:
  ValueId operator()(const std::optional<BoundingBox>& boundingBox) const {
    if (!boundingBox.has_value()) {
      return ValueId::makeUndefined();
    }
    if constexpr (RequestedCorner == BoundingBoxCorner::LOWER_LEFT) {
      return ValueId::makeFromGeoPoint(boundingBox.value().lowerLeft());
    } else {
      static_assert(RequestedCorner == BoundingBoxCorner::UPPER_RIGHT);
      return ValueId::makeFromGeoPoint(boundingBox.value().upperRight());
    }
  }
};

// Get a single coordinate of the bounding box in the CRS of the geometry.
template <BoundingCoordinate RequestedCoordinate>
class WktBoundingCoordinate {
 public:
  ValueId operator()(
      const std::optional<WithSourceCrs<BoundingBox>>& boxWithCrs) const {
    if (!boxWithCrs.has_value()) {
      return ValueId::makeUndefined();
    }
    const auto& [boundingBox, sourceCrs] = boxWithCrs.value();
    return ValueId::makeFromDouble(
        boundingBox.getBoundingCoordinate<RequestedCoordinate>(sourceCrs));
  }
};

// Get the IRI of a type of a WKT literal (its `GeometryType` or its
// `SourceCrsType` from the `GeometryInfo`) as an `xsd:anyURI` literal, which
// is the return type of `geof:geometryType` and `geof:getSRID` in the GeoSPARQL
// standard. `UNDEF` if there is no such type or no IRI for it.
template <typename TypeWithIri>
class WktTypeIri {
 public:
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<TypeWithIri>& type) const {
    if (!type.has_value()) {
      return ValueId::makeUndefined();
    }
    auto typeIri = type.value().asIri();
    if (!typeIri.has_value()) {
      return ValueId::makeUndefined();
    }
    using namespace triple_component;
    auto lit = Literal::literalWithoutQuotes(typeIri.value());
    lit.addDatatype(Iri::fromIrirefWithoutBrackets(XSD_ANYURI_TYPE));
    return {LiteralOrIri{std::move(lit)}};
  }
};
using WktGeometryType = WktTypeIri<GeometryType>;
using WktCrsType = WktTypeIri<SourceCrsType>;

// Get the WKT for the n-th element (1-indexed) of the given WKT.
class WktGeometryN {
 public:
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<GeoPointOrWkt>& wkt,
      const std::optional<int64_t>& n) const {
    using namespace triple_component;
    if (!wkt.has_value() || !n.has_value()) {
      return ValueId::makeUndefined();
    }

    auto resultWkt = detail::geometryNAsWkt(wkt.value(), n.value());

    if (!resultWkt.has_value()) {
      return ValueId::makeUndefined();
    }
    auto lit = Literal::literalWithoutQuotes(resultWkt.value());
    lit.addDatatype(detail::wktLiteralIri);
    return {LiteralOrIri{std::move(lit)}};
  }
};

// Project a geometry to the coordinate reference system `crs`, see
// `detail::transformAsWkt`.
class WktTransform {
 public:
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<GeoPointOrWkt>& wkt,
      const ::util::geo::CRSType& crs) const {
    using namespace triple_component;
    if (!wkt.has_value()) {
      return ValueId::makeUndefined();
    }

    auto resultWkt = detail::transformAsWkt(wkt.value(), crs);

    if (!resultWkt.has_value()) {
      return ValueId::makeUndefined();
    }
    auto lit = Literal::literalWithoutQuotes(resultWkt.value());
    lit.addDatatype(detail::wktLiteralIri);
    return {LiteralOrIri{std::move(lit)}};
  }
};

// Simplify a WKT geometry using `pb_util`. Tolerance, interpreted in the
// coordinate units of the geometry.
class WktSimplify {
 public:
  template <typename NumericVariant>
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<GeoPointOrWkt>& geom,
      const NumericVariant& tolerance) const {
    using namespace triple_component;
    if (!geom.has_value()) {
      return ValueId::makeUndefined();
    }

    // Extract the tolerance as a `double`.
    auto tol = std::visit(
        [](const auto& value) -> std::optional<double> {
          using T = std::decay_t<decltype(value)>;
          if constexpr (std::is_arithmetic_v<T>) {
            return static_cast<double>(value);
          } else {
            return std::nullopt;
          }
        },
        tolerance);
    if (!tol.has_value() || tol.value() <= 0 || !std::isfinite(tol.value())) {
      return ValueId::makeUndefined();
    }

    auto resultWkt = detail::simplifyWkt(geom.value(), tol.value());
    if (!resultWkt.has_value()) {
      return ValueId::makeUndefined();
    }
    auto lit = Literal::literalWithoutQuotes(resultWkt.value());
    lit.addDatatype(detail::wktLiteralIri);
    return {LiteralOrIri{std::move(lit)}};
  }
};

// Convert a geometry to a GeoJSON literal (`geof:asGeoJSON`).
class WktAsGeoJson {
 public:
  sparqlExpression::IdOrLiteralOrIri operator()(
      const std::optional<GeoPointOrWkt>& geom) const {
    using namespace triple_component;
    if (!geom.has_value()) {
      return ValueId::makeUndefined();
    }
    auto geoJson = detail::wktToGeoJson(geom.value());
    if (!geoJson.has_value()) {
      return ValueId::makeUndefined();
    }
    return {LiteralOrIri{Literal::literalWithoutQuotes(
        geoJson.value(), Iri::fromIrirefWithoutBrackets(GEO_JSON_LITERAL))}};
  }
};

// A generic operation for all geometric relation functions, like
// `geof:sfIntersects`, on one pair of geometries. The result is undefined if
// one of them is not a valid geometry.
//
// NOTE: To evaluate a relation for many pairs, use `GeoRelationExpression`,
// which first checks the bounding boxes and reuses a prepared geometry.
template <SpatialJoinType::Enum Relation>
class WktGeometricRelation {
 public:
  ValueId operator()(const std::optional<GeoPointOrWkt>& geoLeft,
                     const std::optional<GeoPointOrWkt>& geoRight) const {
    if (!geoLeft.has_value() || !geoRight.has_value()) {
      return ValueId::makeUndefined();
    }
    auto left = detail::GeometryForRelation::fromGeoPointOrWkt(geoLeft.value());
    auto right =
        detail::GeometryForRelation::fromGeoPointOrWkt(geoRight.value());
    if (!left.has_value() || !right.has_value()) {
      return ValueId::makeUndefined();
    }
    return ValueId::makeFromBool(
        detail::georel<Relation>(left.value(), right.value()));
  }
};

// The `geof:relate` function, which checks two geometries against an
// arbitrary DE-9IM intersection pattern (the third argument). Currently this is
// a dummy implementation only present to allow query rewriting to a
// `SpatialJoin`.
class WktDe9imRelation {
 public:
  [[noreturn]] ValueId operator()(
      [[maybe_unused]] const std::optional<GeoPoint>& geoLeft,
      [[maybe_unused]] const std::optional<GeoPoint>& geoRight,
      [[maybe_unused]] const std::optional<std::string>& pattern) const {
    AD_THROW(
        "The `geof:relate` function is currently only implemented for a "
        "subset of all possible queries, namely spatial joins using `FILTER "
        "geof:relate(?geometryA, ?geometryB, \"<DE-9IM pattern>\")`. The "
        "pattern must be a fixed string literal that is a valid DE-9IM "
        "intersection pattern (exactly nine characters, each one of `0`, "
        "`1`, `2`, `T`, `F`, or `*`) and that cannot match disjoint "
        "geometries (for example, `FF*FF****` is currently not supported). "
        "More details on GeoSPARQL support can be found in the QLever Docs "
        "(https://docs.qlever.dev/geosparql/).");
  }
};

// Get the number of geometries in a WKT literal.
class WktNumGeometries {
 public:
  ValueId operator()(const std::optional<NumGeometries>& numGeom) const {
    if (!numGeom.has_value()) {
      return ValueId::makeUndefined();
    }
    return ValueId::makeFromInt(numGeom.value().numGeometries());
  }
};

// The mask of the 60 bits that a `GeometryStoreId` uses. These are the 56 bits
// of the ID in the store and the lower 4 of the 8 bits for the type (the 16
// values of `sj::GeomType` need no more).
constexpr inline uint64_t GEOMETRY_STORE_ID_MASK = bitMaskForLowerBits(60);

// Get the ID of a geometry in the `sj::GeometryStore` of the `GeoVocabulary` as
// an integer `ValueId`, see `geometryStoreIdFromValueId` for the inverse.
//
// NOTE: The ID has 60 bits, which an integer `ValueId` stores exactly. With
// the legacy `ValueId`, an ID with bit 59 set reads as a negative integer.
class WktGeometryStoreId {
 public:
  ValueId operator()(const std::optional<GeometryStoreId>& id) const {
    if (!id.has_value()) {
      return ValueId::makeUndefined();
    }
    AD_CORRECTNESS_CHECK(id.value().id_ <= GEOMETRY_STORE_ID_MASK);
    return ValueId::makeFromInt(static_cast<int64_t>(id.value().id_));
  }
};

// Get the ID of a geometry in the `sj::GeometryStore` from a `ValueId` computed
// by `WktGeometryStoreId`. Return `std::nullopt` if `id` is not an integer (for
// example `UNDEF` for a geometry that is not in the store).
inline std::optional<uint64_t> geometryStoreIdFromValueId(ValueId id) {
  if (id.getDatatype() != Datatype::Int) {
    return std::nullopt;
  }
  return static_cast<uint64_t>(id.getInt()) & GEOMETRY_STORE_ID_MASK;
}

// Compute the area of a WKT geometry.
class WktArea {
 public:
  ValueId operator()(
      const std::optional<MetricArea>& area,
      const std::optional<UnitOfMeasurement>& unit = std::nullopt) const {
    if (!area.has_value() ||
        (unit.has_value() && !detail::isAreaUnit(unit.value()))) {
      return ValueId::makeUndefined();
    }
    double val = detail::squareMeterToUnit(area.value().area(), unit);
    if (std::isnan(val)) {
      return ValueId::makeUndefined();
    }
    return ValueId::makeFromDouble(val);
  }
};

// Compute the area of a WKT geometry in square meters.
class WktMetricArea {
 public:
  ValueId operator()(const std::optional<MetricArea>& area) const {
    if (!area.has_value() || std::isnan(area.value().area())) {
      return ValueId::makeUndefined();
    }
    return ValueId::makeFromDouble(area.value().area());
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_RDFTYPES_GEOSPARQLHELPERS_H
