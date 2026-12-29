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

#include "rdfTypes/GeoSparqlHelpers.h"

#include <s2/s2earth.h>
#include <s2/s2point.h>

#include <cmath>
#include <ctre-unicode.hpp>
#include <string_view>

#include "backports/algorithm.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/GeometryInfoHelpersImpl.h"
#include "util/Exception.h"

namespace {
constexpr ctll::fixed_string de9imFilterRegex = "[0-2TtFf*]{9}";
}  // namespace

// ____________________________________________________________________________
std::optional<De9imFilterString> parseDe9imFilterString(
    std::string_view filter) {
  if (!ctre::match<de9imFilterRegex>(filter)) {
    return std::nullopt;
  }
  // The regex above already enforces that `filter` has exactly 9 characters.
  AD_CORRECTNESS_CHECK(filter.size() == De9imFilterString{}.size());
  De9imFilterString result{};
  ql::ranges::copy(filter, result.begin());
  return result;
}

// ____________________________________________________________________________
bool de9imFilterCanMatchDisjoint(const De9imFilterString& filter) {
  auto admitsF = [](char c) { return c == '*' || c == 'F' || c == 'f'; };
  return admitsF(filter[0]) && admitsF(filter[1]) && admitsF(filter[3]) &&
         admitsF(filter[4]);
}

namespace ad_utility {

namespace detail {

// The latitude in degrees at which `pb_util` clamps a coordinate when
// projecting it to Web Mercator.
static constexpr double webMercatorMaxLatitude = 85.05112878;

// ____________________________________________________________________________
std::pair<double, double> parseWktPoint(const std::string& point) {
  static constexpr std::pair invalid{invalidCoordinate, invalidCoordinate};

  auto c = point.c_str();
  ::util::geo::CRSType sourceCrs = ::util::geo::getCRSType(c, &c);
  if (sourceCrs == defaultCrs) {
    ::util::geo::WKTType wktType = ::util::geo::getWKTType(c, &c);
    if (wktType == ::util::geo::WKTType::POINT) {
      try {
        auto utilPoint = ::util::geo::pointFromWKT<double>(c, &c, true);
        if (utilPoint.empty()) {
          return invalid;
        } else {
          return std::pair(utilPoint.getX(), utilPoint.getY());
        }
      } catch (const ::util::geo::WKTParseException&) {
        // The strict parsing of `pointFromWKT` throws for an invalid WKT.
        return invalid;
      }
    }
  }
  return invalid;
}

// Compute distance (in km) between two WKT points.
double wktDistImpl(GeoPoint point1, GeoPoint point2) {
  auto p1 = S2Point{S2LatLng::FromDegrees(point1.getLat(), point1.getLng())};
  auto p2 = S2Point{S2LatLng::FromDegrees(point2.getLat(), point2.getLng())};
  return S2Earth::ToKm(S1Angle(p1, p2));
}

// _____________________________________________________________________________
std::optional<std::string> geometryNAsWkt(GeoPointOrWkt wkt, int64_t n) {
  auto parseResult = parseGeoPointOrWkt(wkt);
  return utilGeomToWkt(getGeometryN(parseResult.parsedWkt_, n),
                       parseResult.sourceCrs_);
}

// _____________________________________________________________________________
std::optional<std::string> transformAsWkt(
    const GeoPointOrWkt& wkt, const ::util::geo::CRSType& targetCrs) {
  if (targetCrs == ::util::geo::CRSType::UNSUPPORTED) {
    return std::nullopt;
  }
  // Return the input unchanged if it already is in the target CRS (deliberately
  // without validating the WKT, to save the parsing).
  if (sourceCrsFromGeoPointOrWkt(wkt) == targetCrs) {
    return wktFromGeoPointOrWkt(wkt);
  }
  // Parsing projects the coordinates to `targetCrs`.
  auto parseResult = parseGeoPointOrWkt(wkt, targetCrs);
  // Return `std::nullopt` if the geometry reaches beyond the latitude range of
  // Web Mercator (`pb_util` clamps such a latitude to the limit of the range,
  // which would silently move the geometry).
  if (targetCrs == ::util::geo::CRSType::WEB_MERCATOR &&
      parseResult.parsedWkt_.has_value()) {
    static const double maxY =
        latLngToWebMerc<CoordType>(webMercatorMaxLatitude, 0).getY();
    auto boundingBox =
        std::visit([](const auto& val) { return getBoundingBox(val); },
                   parseResult.parsedWkt_.value());
    if (boundingBox.getLowerLeft().getY() <= -maxY ||
        boundingBox.getUpperRight().getY() >= maxY) {
      return std::nullopt;
    }
  }
  // TODO<yarox-1> This can be shortened to
  // `utilGeomToWkt(parseResult.parsedWkt_, targetCrs)` once #3787 is merged.
  auto wktResult = utilGeomToWkt(parseResult.parsedWkt_);
  if (!wktResult.has_value()) {
    return std::nullopt;
  }
  // `getCrsIri` returns an empty string for the default CRS.
  return absl::StrCat(::util::geo::getCrsIri(targetCrs), wktResult.value());
}

// _____________________________________________________________________________
std::optional<std::string> simplifyWkt(GeoPointOrWkt wkt, double tolerance) {
  auto parseResult = parseGeoPointOrWkt(wkt);
  return utilGeomToWkt(simplifyGeometry(parseResult.parsedWkt_, tolerance));
}

// _____________________________________________________________________________
std::optional<std::string> wktToGeoJson(const GeoPointOrWkt& wkt) {
  // A `GeoPoint` is stored with limited precision. Round its coordinates to
  // the six decimals of its WKT export, so that the decoding artifacts (a
  // stored `POINT(1 2)` decodes to `1.0000001089647412 1.9999999664723873`)
  // do not end up in the GeoJSON.
  if (const auto* point = std::get_if<GeoPoint>(&wkt)) {
    auto round = [](double coordinate) {
      return std::round(coordinate * 1e6) / 1e6;
    };
    return utilGeomToGeoJson(std::optional<ParsedWkt>{
        Point<CoordType>{round(point->getLng()), round(point->getLat())}});
  }
  return utilGeomToGeoJson(parseGeoPointOrWkt(wkt).parsedWkt_);
}

// _____________________________________________________________________________
std::optional<double> wktDistLibSpatialJoinImpl(const GeoPointOrWkt& a,
                                                const GeoPointOrWkt& b) {
  return computeMetricDistance(a, b);
}

}  // namespace detail

}  // namespace ad_utility

// The prepared parts of a geometry and its dimension (0 for points, 1 for
// lines, 2 for polygons, `std::nullopt` for a collection).
struct ad_utility::detail::GeometryForRelation::Impl {
  ad_utility::detail::GeomsForDE9IM parts_;
  std::optional<uint8_t> dimension_;
};

// _____________________________________________________________________________
std::optional<ad_utility::detail::GeometryForRelation>
ad_utility::detail::GeometryForRelation::fromGeoPointOrWkt(
    const GeoPointOrWkt& geometry) {
  auto parsed = parseGeoPointOrWkt(geometry);
  if (!parsed.parsedWkt_.has_value()) {
    return std::nullopt;
  }
  return GeometryForRelation{std::make_shared<const Impl>(
      Impl{std::visit(utilGeomForDE9IM, parsed.parsedWkt_.value()),
           wktTypeDimension(parsed.wktType_)})};
}

// _____________________________________________________________________________
template <SpatialJoinType::Enum Relation>
bool ad_utility::detail::georel(const GeometryForRelation& left,
                                const GeometryForRelation& right) {
  const auto& l = left.impl();
  const auto& r = right.impl();
  return DE9IMatrixSatisfies<Relation>(getDE9IM(l.parts_, r.parts_),
                                       l.dimension_, r.dimension_);
}

// _____________________________________________________________________________
bool ad_utility::detail::boundingBoxesAllowRelation(
    SpatialJoinType::Enum relation, const BoundingBox& left,
    const BoundingBox& right) {
  // The relations are computed on integer coordinates with a resolution of 10
  // cm (see `projectToInt32WebMerc`), so the left box is padded by more than
  // that. Otherwise two geometries that meet after rounding could be rejected
  // here.
  static constexpr double padding = 2e-6;
  auto [lMinX, lMinY, lMaxX, lMaxY] = std::tuple{
      left.lowerLeft().getLng() - padding, left.lowerLeft().getLat() - padding,
      left.upperRight().getLng() + padding,
      left.upperRight().getLat() + padding};
  auto [rMinX, rMinY, rMaxX, rMaxY] =
      std::tuple{right.lowerLeft().getLng(), right.lowerLeft().getLat(),
                 right.upperRight().getLng(), right.upperRight().getLat()};
  // One box lies inside the other (borders included, with the padding in favor
  // of the relation in both cases).
  bool leftInRight =
      lMinX + 2 * padding >= rMinX && lMaxX - 2 * padding <= rMaxX &&
      lMinY + 2 * padding >= rMinY && lMaxY - 2 * padding <= rMaxY;
  bool rightInLeft =
      rMinX >= lMinX && rMaxX <= lMaxX && rMinY >= lMinY && rMaxY <= lMaxY;
  using enum SpatialJoinType::Enum;
  switch (relation) {
    case CONTAINS:
    case COVERS:
      return rightInLeft;
    case WITHIN:
      return leftInRight;
    case EQUALS:
      return leftInRight && rightInLeft;
    default:
      return lMinX <= rMaxX && rMinX <= lMaxX && lMinY <= rMaxY &&
             rMinY <= lMaxY;
  }
}

// Explicit instantiations of `georel` for the eight `geof:sf...` relations to
// avoid linker problems (and to avoid including `GeometryInfoHelpersImpl.h`
// from the header).
#define QL_INSTANTIATE_GEOREL(joinType)                                      \
  template bool ad_utility::detail::georel<SpatialJoinType::Enum::joinType>( \
      const ad_utility::detail::GeometryForRelation&,                        \
      const ad_utility::detail::GeometryForRelation&);

QL_INSTANTIATE_GEOREL(INTERSECTS);
QL_INSTANTIATE_GEOREL(CONTAINS);
QL_INSTANTIATE_GEOREL(COVERS);
QL_INSTANTIATE_GEOREL(CROSSES);
QL_INSTANTIATE_GEOREL(TOUCHES);
QL_INSTANTIATE_GEOREL(EQUALS);
QL_INSTANTIATE_GEOREL(OVERLAPS);
QL_INSTANTIATE_GEOREL(WITHIN);
