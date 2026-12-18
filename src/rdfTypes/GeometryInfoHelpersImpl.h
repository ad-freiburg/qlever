// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2026 Yannik Schnell github@yarox-1, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_RDFTYPES_GEOMETRYINFOHELPERSIMPL_H
#define QLEVER_SRC_RDFTYPES_GEOMETRYINFOHELPERSIMPL_H

#include <absl/functional/function_ref.h>
#include <s2/s2earth.h>
#include <s2/s2latlng.h>
#include <s2/s2loop.h>
#include <s2/s2point.h>
#include <s2/s2polygon.h>
#include <spatialjoin/BoxIds.h>
#include <util/geo/Geo.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <memory>
#include <range/v3/numeric/accumulate.hpp>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "engine/SpatialJoinConfig.h"
#include "global/Constants.h"
#include "rdfTypes/GeoPoint.h"
#include "rdfTypes/GeometryInfo.h"
#include "rdfTypes/Literal.h"
#include "util/Exception.h"
#include "util/GeoConverters.h"
#include "util/Log.h"
#include "util/OverloadCallOperator.h"
#include "util/TypeTraits.h"
#include "util/Views.h"
#include "util/geo/DE9IMatrix.h"
#include "util/json.h"

// This file contains functions used for parsing and processing WKT geometries
// using `pb_util`. To avoid unnecessarily compiling expensive modules, this
// file should not be included in header files.

namespace ad_utility::detail {

using namespace ::util::geo;
using namespace geometryConverters;
using ParsedWkt =
    std::variant<Point<CoordType>, Line<CoordType>, Polygon<CoordType>,
                 MultiPoint<CoordType>, MultiLine<CoordType>,
                 MultiPolygon<CoordType>, Collection<CoordType>>;
using DAnyGeometry = AnyGeometry<CoordType>;

struct ParseResult {
  std::optional<ParsedWkt> parsedWkt_;
  WKTType wktType_;
  // The coordinate reference system (CRS) in which `parsedWkt_` is expressed.
  CRSType actualCrs_;
  // The CRS named by the IRI of the WKT literal (before the projection).
  CRSType sourceCrs_;
  // Whether there is no `parsedWkt_` because of an unsupported CRS IRI. This
  // cannot be seen from `sourceCrs_`, which is `UNSUPPORTED` for every literal
  // without a `parsedWkt_`.
  bool failedWithUnsupportedCrs_ = false;
};
constexpr inline CRSType defaultCrs = CRSType::CRS84;

template <typename T>
CPP_concept WktSingleGeometryType =
    SameAsAny<T, Point<CoordType>, Line<CoordType>, Polygon<CoordType>>;

template <typename T>
CPP_concept WktCollectionType =
    SameAsAny<T, MultiPoint<CoordType>, MultiLine<CoordType>,
              MultiPolygon<CoordType>, Collection<CoordType>>;

static_assert(!std::is_same_v<Line<CoordType>, MultiPoint<CoordType>>);
static_assert(!isVector<Line<CoordType>>);
static_assert(isVector<Collection<CoordType>>);

// Removes the datatype and quotation marks from a given literal
inline std::string removeDatatype(const std::string_view& wkt) {
  auto lit = ad_utility::triple_component::Literal::fromStringRepresentation(
      std::string{wkt});
  return std::string{lit.getContent()};
}

// Adds quotation marks and the `geo:wktLiteral` datatype to a given string
inline std::string addDatatype(const std::string_view wkt) {
  auto lit = ad_utility::triple_component::Literal::literalWithoutQuotes(wkt);
  auto dt = ad_utility::triple_component::Iri::fromIrirefWithoutBrackets(
      GEO_WKT_LITERAL);
  lit.addDatatype(dt);
  return std::move(lit).toStringRepresentation();
}

// Tries to extract the geometry type and parse the geometry given by a WKT
// literal with quotes and datatype using `pb_util`. The coordinates are
// projected to `projCrs` while parsing (from the CRS named by the IRI at the
// start of the literal, or CRS84 if there is no such IRI). The WKT is parsed
// in the strict mode of `pb_util`: invalid WKT throws a `WKTParseException`.
inline ParseResult parseWktOrThrow(const std::string_view& wkt,
                                   CRSType projCrs = defaultCrs) {
  constexpr bool strict = true;
  auto wktLiteral = removeDatatype(wkt);
  auto c = wktLiteral.c_str();
  std::optional<ParsedWkt> parsed = std::nullopt;
  auto crsType = getCRSType(c, &c);
  auto type = getWKTType(c, &c);
  auto projFunc = [projCrs](const Point<double>& p, CRSType sourceCrs) {
    return projectToCRS(Point<CoordType>{static_cast<CoordType>(p.getX()),
                                         static_cast<CoordType>(p.getY())},
                        sourceCrs, projCrs);
  };
  using enum WKTType;
  try {
    switch (type) {
      case POINT: {
        auto point =
            pointFromWKTProj<CoordType>(c, &c, projFunc, crsType, strict);
        // `POINT EMPTY` yields a point with sentinel coordinates.
        if (point.empty()) {
          throw std::runtime_error("Cannot parse point from WKT");
        }
        parsed = point;
        break;
      }
      case LINESTRING: {
        auto line =
            lineFromWKTProj<CoordType>(c, &c, projFunc, crsType, strict);
        if (line.empty()) {
          throw std::runtime_error("Cannot parse line from WKT");
        }
        parsed = line;
        break;
      }
      case POLYGON: {
        auto polygon =
            polygonFromWKTProj<CoordType>(c, &c, projFunc, crsType, strict);
        if (polygon.getOuter().empty()) {
          throw std::runtime_error("Cannot parse polygon from WKT");
        }
        parsed = polygon;
        break;
      }
      case MULTIPOINT: {
        auto multipoint =
            multiPointFromWKTProj<CoordType>(c, &c, projFunc, crsType, strict);
        if (multipoint.empty()) {
          throw std::runtime_error("Cannot parse multipoint from WKT");
        }
        parsed = multipoint;
        break;
      }
      case MULTILINESTRING: {
        auto multiline =
            multiLineFromWKTProj<CoordType>(c, &c, projFunc, crsType, strict);
        if (multiline.empty()) {
          throw std::runtime_error("Cannot parse multiline from WKT");
        }
        parsed = multiline;
        break;
      }
      case MULTIPOLYGON: {
        auto multipolygon = multiPolygonFromWKTProj<CoordType>(c, &c, projFunc,
                                                               crsType, strict);
        if (multipolygon.empty()) {
          throw std::runtime_error("Cannot parse multipolygon from WKT");
        }
        parsed = multipolygon;
        break;
      }
      case COLLECTION: {
        auto collection =
            collectionFromWKTProj<CoordType>(c, &c, projFunc, crsType, strict);
        if (collection.empty()) {
          throw std::runtime_error("Cannot parse collection from WKT");
        }
        parsed = collection;
        break;
      }
      default:
        throw WKTParseException("Unsupported WKT geometry type");
    }
  } catch (const WKTParseException&) {
    // Report invalid WKT to the caller (`WKTParseException` is derived from
    // `std::runtime_error`, so without this handler it would be swallowed by
    // the one below).
    throw;
  } catch (const std::runtime_error& error) {
    AD_LOG_DEBUG << "Error parsing WKT `" << wkt << "`: " << error.what()
                 << std::endl;
  }

  // Without a geometry (invalid WKT type or a parse error), there is no CRS to
  // report either, only whether the CRS was the reason.
  const bool failedWithUnsupportedCrs =
      !parsed.has_value() && crsType == CRSType::UNSUPPORTED;
  if (!parsed.has_value()) {
    type = WKTType::NONE;
    projCrs = CRSType::UNSUPPORTED;
    crsType = CRSType::UNSUPPORTED;
  }
  return ParseResult{std::move(parsed), type, projCrs, crsType,
                     failedWithUnsupportedCrs};
}

// Like `parseWktOrThrow`, but invalid WKT yields a `ParseResult` without a
// geometry instead of throwing. In SPARQL, this corresponds to an expression
// error, see GeoSPARQL 1.1, Section 10.9.1.
inline ParseResult parseWkt(const std::string_view& wkt,
                            CRSType projCrs = defaultCrs) {
  try {
    return parseWktOrThrow(wkt, projCrs);
  } catch (const WKTParseException& error) {
    AD_LOG_DEBUG << "Invalid WKT literal `" << wkt << "`: " << error.what()
                 << std::endl;
    return ParseResult{std::nullopt, WKTType::NONE, CRSType::UNSUPPORTED,
                       CRSType::UNSUPPORTED};
  }
}

// Convert a point from `pb_util` to a `GeoPoint`
inline GeoPoint utilPointToGeoPoint(const Point<CoordType>& point) {
  return {point.getY(), point.getX()};
}

// Compute the bounding box of a parsed geometry and return it as a pair of two
// `GeoPoint`s wrapped inside a `BoundingBox` struct.
inline std::optional<BoundingBox> boundingBoxAsGeoPoints(
    const ParsedWkt& geometry) {
  auto bb = std::visit([](auto& val) { return getBoundingBox(val); }, geometry);
  try {
    auto lowerLeft = utilPointToGeoPoint(bb.getLowerLeft());
    auto upperRight = utilPointToGeoPoint(bb.getUpperRight());
    return BoundingBox{lowerLeft, upperRight};
  } catch (const CoordinateOutOfRangeException& ex) {
    AD_LOG_DEBUG << "Cannot compute bounding box due to "
                    "invalid coordinates. Error: "
                 << ex.what() << std::endl;
    return std::nullopt;
  }
}

// Convert a `GeoPoint` (always in CRS84) to a point as required by `pb_util`,
// projected to `projCrs`.
inline Point<CoordType> geoPointToUtilPoint(const GeoPoint& point,
                                            CRSType projCrs = defaultCrs) {
  return projectToCRS(Point<CoordType>{point.getLng(), point.getLat()},
                      defaultCrs, projCrs);
}

// Serialize a bounding box given by a pair of `GeoPoint`s to a WKT literal
// (without quotes or datatype).
inline std::string boundingBoxAsWkt(const GeoPoint& lowerLeft,
                                    const GeoPoint& upperRight,
                                    CRSType projCrs = defaultCrs) {
  Box<CoordType> box{geoPointToUtilPoint(lowerLeft),
                     geoPointToUtilPoint(upperRight)};
  return getWKT(box, defaultCrs, projCrs);
}

// Convert a `BoundingBox` struct holding two `GeoPoint`s to a `Box` struct as
// required by `pb_util`.
inline Box<CoordType> boundingBoxToUtilBox(const BoundingBox& boundingBox) {
  return {geoPointToUtilPoint(boundingBox.lowerLeft()),
          geoPointToUtilPoint(boundingBox.upperRight())};
}

// Constexpr helper to add the required suffixes to the OGC simple features IRI
// prefix.
template <const std::string_view& suffix>
constexpr std::string_view addSfPrefix() {
  return constexprStrCat<SF_PREFIX, suffix>();
}

namespace detail::geoStrings {
constexpr inline std::string_view point = "Point";
constexpr inline std::string_view linestring = "LineString";
constexpr inline std::string_view polygon = "Polygon";
constexpr inline std::string_view multipoint = "MultiPoint";
constexpr inline std::string_view multiLineString = "MultiLineString";
constexpr inline std::string_view multiPolygon = "MultiPolygon";
constexpr inline std::string_view geometryCollection = "GeometryCollection";
}  // namespace detail::geoStrings
inline constexpr auto SF_WKT_TYPE_IRI = []() {
  using namespace detail::geoStrings;
  return std::array<std::optional<std::string_view>, 8>{
      std::nullopt,  // Invalid geometry
      addSfPrefix<point>(),
      addSfPrefix<linestring>(),
      addSfPrefix<polygon>(),
      addSfPrefix<multipoint>(),
      addSfPrefix<multiLineString>(),
      addSfPrefix<multiPolygon>(),
      addSfPrefix<geometryCollection>()};
}();

// Lookup the IRI for a given WKT type in the array of prepared IRIs.
inline std::optional<std::string_view> wktTypeToIri(uint8_t type) {
  if (type < 8) {
    return SF_WKT_TYPE_IRI.at(type);
  }
  return std::nullopt;
}

namespace detail::crsStrings {
constexpr inline std::string_view crs84 =
    "http://www.opengis.net/def/crs/OGC/1.3/CRS84";
constexpr inline std::string_view wgs84 =
    "http://www.opengis.net/def/crs/EPSG/0/4326";
constexpr inline std::string_view webMerc =
    "http://www.opengis.net/def/crs/EPSG/0/3857";
}  // namespace detail::crsStrings
inline constexpr auto CRS_TYPE_IRI = []() {
  using namespace detail::crsStrings;
  return std::array<std::optional<std::string_view>, 4>{
      std::nullopt,  // Invalid CRS
      crs84, wgs84, webMerc};
}();

// Check that the order of `CRS_TYPE_IRI` is the order of the `CRSType` enum.
static_assert(
    !CRS_TYPE_IRI[static_cast<size_t>(CRSType::UNSUPPORTED)].has_value());
static_assert(CRS_TYPE_IRI[static_cast<size_t>(CRSType::CRS84)] ==
              detail::crsStrings::crs84);
static_assert(CRS_TYPE_IRI[static_cast<size_t>(CRSType::WGS84)] ==
              detail::crsStrings::wgs84);
static_assert(CRS_TYPE_IRI[static_cast<size_t>(CRSType::WEB_MERCATOR)] ==
              detail::crsStrings::webMerc);

// Lookup the IRI for a given CRS type in the array of prepared IRIs.
inline std::optional<std::string_view> crsTypeToIri(uint16_t type) {
  if (type < CRS_TYPE_IRI.size()) {
    return CRS_TYPE_IRI.at(type);
  }
  return std::nullopt;
}

// Reverse projection applied by `sj::WKTParser`: convert coordinates from web
// mercator int32 to normal lat-long double coordinates.
inline DPoint projectInt32WebMercToDoubleLatLng(const I32Point& p) {
  return webMercToLatLng<double>(static_cast<double>(p.getX()) / PREC,
                                 static_cast<double>(p.getY()) / PREC);
}

// Same as above, but for a bounding box.
inline DBox projectInt32WebMercToDoubleLatLng(const I32Box& box) {
  return {projectInt32WebMercToDoubleLatLng(box.getLowerLeft()),
          projectInt32WebMercToDoubleLatLng(box.getUpperRight())};
}

// The bounding box from a `GeometryInfo` in the web mercator int32
// coordinates of `sj::WKTParser`, padded such that it contains the geometry,
// but not beyond the valid coordinates.
//
// NOTE: The corners of the bounding box are rounded to the nearest `GeoPoint`
// (an error of less than `2e-7` degrees). A longitude beyond 180 degrees would
// wrap around in the projection (see `latLngToWebMerc`).
inline I32Box paddedBoundingBoxToInt32WebMerc(const BoundingBox& boundingBox) {
  constexpr double padding = 1e-6;
  auto pad = [](const DPoint& point, double delta) {
    return DPoint{std::clamp(point.getX() + delta, -180.0, 180.0),
                  std::clamp(point.getY() + delta, -90.0, 90.0)};
  };
  auto box = boundingBoxToUtilBox(boundingBox);
  auto lowerLeft = latLngToWebMerc(pad(box.getLowerLeft(), -padding));
  auto upperRight = latLngToWebMerc(pad(box.getUpperRight(), padding));
  return {{static_cast<int32_t>(std::floor(lowerLeft.getX() * PREC)),
           static_cast<int32_t>(std::floor(lowerLeft.getY() * PREC))},
          {static_cast<int32_t>(std::ceil(upperRight.getX() * PREC)),
           static_cast<int32_t>(std::ceil(upperRight.getY() * PREC))}};
}

// Counts the number of geometries in a geometry collection.
inline uint32_t countChildGeometries(const ParsedWkt& geom) {
  return std::visit(
      [](const auto& g) -> uint32_t {
        using T = std::decay_t<decltype(g)>;
        if constexpr (WktCollectionType<T>) {
          return static_cast<uint32_t>(g.size());
        } else {
          static_assert(WktSingleGeometryType<T>);
          return 1;
        }
      },
      geom);
}

// Helper enum for readable handling of the geometry type identifiers used by
// `AnyGeometry`.
enum class AnyGeometryMember : uint8_t {
  POINT,
  LINE,
  POLYGON,
  MULTILINE,
  MULTIPOLYGON,
  COLLECTION,
  MULTIPOINT
};

// Helper to convert the dynamic container `AnyGeometry` to the `ParsedWkt`
// variant type
CPP_template(typename Visitor, typename T)(
    requires SimilarTo<T, DAnyGeometry>)
inline auto visitAnyGeometry(Visitor visitor, T&& geom) {
  using enum AnyGeometryMember;
  // `AnyGeometry` is a class from `pb_util`. It does not operate on an enum,
  // this is why we use our own enum here. The correct matching of the integer
  // identifiers for the geometry types with this enum is tested in
  // `GeometryInfoTest.cpp`.
  switch (AnyGeometryMember{geom.getType()}) {
    case POINT:
      return visitor(AD_FWD(geom).getPoint());
    case LINE:
      return visitor(AD_FWD(geom).getLine());
    case POLYGON:
      return visitor(AD_FWD(geom).getPolygon());
    case MULTILINE:
      return visitor(AD_FWD(geom).getMultiLine());
    case MULTIPOLYGON:
      return visitor(AD_FWD(geom).getMultiPolygon());
    case COLLECTION:
      return visitor(AD_FWD(geom).getCollection());
    case MULTIPOINT:
      return visitor(AD_FWD(geom).getMultiPoint());
    default:      // LCOV_EXCL_LINE
      AD_FAIL();  // LCOV_EXCL_LINE
  }
}

// Helper to implement the computation of metric length for the different
// geometry types.
struct MetricLengthVisitor {
  double operator()(const Point<CoordType>&) const { return 0.0; }

  double operator()(const Line<CoordType>& geom) const {
    return latLngLen<CoordType>(geom);
  }

  // Compute the length of the outer boundary of a polygon.
  double operator()(const Polygon<CoordType>& geom) const {
    return latLngLen<CoordType>(geom.getOuter());
  }

  // Compute the length of a multi-geometry by adding up the lengths of its
  // members.
  CPP_template(typename T)(
      requires ad_utility::SimilarToAny<
          T, MultiLine<CoordType>, MultiPolygon<CoordType>,
          MultiPoint<CoordType>, Collection<CoordType>>)
  double operator()(const T& multiGeom) const {
    // This overload only handles the geometry types implemented by vectors.
    static_assert(ad_utility::similarToInstantiation<T, std::vector>);

    return ::ranges::accumulate(
        ::ranges::transform_view(multiGeom, MetricLengthVisitor{}), 0);
  }

  // Compute the length for the custom container type `AnyGeometry` from
  // `pb_util`. It can dynamically hold any geometry type.
  CPP_template(typename T)(
      requires ad_utility::SimilarTo<T, AnyGeometry<CoordType>>)
  double operator()(const T& geom) const {
    return visitAnyGeometry(MetricLengthVisitor{}, geom);
  }

  // Compute the length for a parsed WKT geometry.
  MetricLength operator()(const ParsedWkt& geometry) const {
    return MetricLength{std::visit(MetricLengthVisitor{}, geometry)};
  }
};
static constexpr MetricLengthVisitor computeMetricLength;

// Extract all (potentially nested) polygons from a geometry collection. This is
// used to calculate area as points and lines have no area and are therefore
// neutral to the area of a collection.
using S2PolygonVec = std::vector<std::unique_ptr<S2Polygon>>;
inline S2PolygonVec collectionToS2Polygons(
    const Collection<CoordType>& collection) {
  S2PolygonVec polygons;
  for (const auto& anyGeom : collection) {
    if (anyGeom.getType() == 2) {
      // Member is single polygon
      polygons.push_back(makeS2Polygon(anyGeom.getPolygon()));
    } else if (anyGeom.getType() == 4) {
      // Member is multipolygon
      for (const auto& polygon : anyGeom.getMultiPolygon()) {
        polygons.push_back(makeS2Polygon(polygon));
      }
    } else if (anyGeom.getType() == 5) {
      // Member is a nested collection
      for (auto& polygon : collectionToS2Polygons(anyGeom.getCollection())) {
        polygons.push_back(std::move(polygon));
      }
    }
  }
  return polygons;
}

// Helper to implement the computation of metric area for the different
// geometry types.
struct MetricAreaVisitor {
  // Given an `S2Polygon` compute the area and convert it to approximated
  // square meters on earth.
  double operator()(std::unique_ptr<S2Polygon> polygon) {
    AD_CORRECTNESS_CHECK(polygon != nullptr);
    return S2Earth::SteradiansToSquareMeters(polygon->GetArea());
  }

  double operator()(const Polygon<CoordType>& polygon) const {
    return MetricAreaVisitor{}(makeS2Polygon(polygon));
  }

  double operator()(S2PolygonVec polygons) const {
    return MetricAreaVisitor{}(
        S2Polygon::DestructiveUnion(std::move(polygons)));
  }

  double operator()(const MultiPolygon<CoordType>& polygons) const {
    // Empty multipolygon has empty area
    if (polygons.empty()) {
      return 0.0;
    }
    // Multipolygon with one member has exactly area of this member
    if (polygons.size() == 1) {
      return MetricAreaVisitor{}(polygons.at(0));
    }
    // For a multipolygon with multiple members, we need to compute the union of
    // the polygons to determine their area.
    return MetricAreaVisitor{}(
        ::ranges::to_vector(polygons | ql::views::transform(makeS2Polygon)));
  }

  // Compute the area in square meters of a geometry collection
  double operator()(const Collection<CoordType>& collection) const {
    return MetricAreaVisitor{}(collectionToS2Polygons(collection));
  }

  // The remaining geometry types always return the area zero
  CPP_template(typename T)(
      requires SameAsAny<T, Point<CoordType>, MultiPoint<CoordType>,
                         Line<CoordType>, MultiLine<CoordType>>)
  double operator()(const T&) const {
    return 0.0;
  }

  double operator()(const ParsedWkt& geom) const {
    return std::visit(MetricAreaVisitor{}, geom);
  }
};

static constexpr MetricAreaVisitor computeMetricArea;

// Helper to convert an instance of the `GeoPointOrWkt` variant to `ParseResult`
// containing a geometry for `pb_util`.
struct ParseGeoPointOrWktVisitor {
  ParseResult operator()(const GeoPoint& point,
                         CRSType projCrs = defaultCrs) const {
    return ParseResult{geoPointToUtilPoint(point, projCrs), WKTType::POINT,
                       projCrs, defaultCrs};
  }

  ParseResult operator()(const std::string& wkt,
                         CRSType projCrs = defaultCrs) const {
    return parseWkt(wkt, projCrs);
  }

  ParseResult operator()(const GeoPointOrWkt& geoPointOrWkt,
                         CRSType projCrs = defaultCrs) const {
    return std::visit(
        [projCrs](const auto& value) {
          return ParseGeoPointOrWktVisitor{}(value, projCrs);
        },
        geoPointOrWkt);
  }

  template <typename T>
  ParseResult operator()(const std::optional<T>& geoPointOrWkt,
                         CRSType projCrs = defaultCrs) const {
    if (!geoPointOrWkt.has_value()) {
      return ParseResult{std::nullopt, WKTType::NONE, CRSType::UNSUPPORTED,
                         CRSType::UNSUPPORTED};
    }
    return ParseGeoPointOrWktVisitor{}(geoPointOrWkt.value(), projCrs);
  }
};

static constexpr ParseGeoPointOrWktVisitor parseGeoPointOrWkt;

// Helper to get the CRS of a `GeoPointOrWkt` variant. A `GeoPoint` is always
// in the default CRS. For a WKT literal (with quotation marks and datatype),
// the CRS is given by the IRI at its start, or it is the default CRS if there
// is none (`getCRSType` skips the opening quotation mark).
inline CRSType sourceCrsFromGeoPointOrWkt(const GeoPointOrWkt& geoPointOrWkt) {
  return std::visit(ad_utility::OverloadCallOperator{
                        [](const GeoPoint&) { return defaultCrs; },
                        [](const std::string& wkt) { return getCRSType(wkt); }},
                    geoPointOrWkt);
}

// Helper to convert a geometry from `pb_util` (in CRS84) to a WKT string,
// projected to `projCrs` (with the IRI of `projCrs` unless it is CRS84).
struct UtilGeomToWktVisitor {
  // Visitor for `std::optional` inputs.
  template <typename T>
  std::optional<std::string> operator()(const std::optional<T>& opt,
                                        CRSType projCrs = defaultCrs) const {
    if (!opt.has_value()) {
      return std::nullopt;
    }
    return UtilGeomToWktVisitor{}(opt.value(), projCrs);
  }

  // Visitor for the `ParsedWkt` variant.
  std::optional<std::string> operator()(const ParsedWkt& variant,
                                        CRSType projCrs = defaultCrs) const {
    return std::visit(
        [projCrs](const auto& var) {
          return UtilGeomToWktVisitor{}(var, projCrs);
        },
        variant);
  }

  // Visitor for each of the `pb_util` geometry types.
  CPP_template(typename T)(requires SimilarToAnyTypeIn<T, ParsedWkt>)
  std::optional<std::string> operator()(const T& geom,
                                        CRSType projCrs = defaultCrs) const {
    return getWKT(geom, defaultCrs, projCrs);
  }

  // Visitor for the custom container type `AnyGeometry`.
  std::optional<std::string> operator()(const AnyGeometry<CoordType>& geom,
                                        CRSType projCrs = defaultCrs) const {
    return visitAnyGeometry(
        [projCrs](const auto& var) {
          return UtilGeomToWktVisitor{}(var, projCrs);
        },
        geom);
  }
};

static constexpr UtilGeomToWktVisitor utilGeomToWkt;

// Helper to get the WKT string (without quotation marks and datatype) of a
// `GeoPointOrWkt` variant. The `std::string` alternative holds the full
// literal with quotation marks and datatype, as the `GeoPointOrWktValueGetter`
// yields it.
inline std::optional<std::string> wktFromGeoPointOrWkt(
    const GeoPointOrWkt& geoPointOrWkt) {
  return std::visit(
      ad_utility::OverloadCallOperator{
          [](const GeoPoint& point) -> std::optional<std::string> {
            return utilGeomToWkt(geoPointToUtilPoint(point));
          },
          [](const std::string& wkt) -> std::optional<std::string> {
            return removeDatatype(wkt);
          }},
      geoPointOrWkt);
}

// Helper to convert a geometry from `pb_util` to a GeoJSON geometry object (RFC
// 7946). The input is expected to be in CRS84, as GeoJSON only supports this
// CRS.
struct UtilGeomToGeoJsonVisitor {
  using Json = nlohmann::ordered_json;

  // Visitor for `std::optional<ParsedWkt>` inputs.
  std::optional<std::string> operator()(
      const std::optional<ParsedWkt>& geom) const {
    if (!geom.has_value()) {
      return std::nullopt;
    }
    return std::visit([](const auto& g) { return toJson(g); }, geom.value())
        .dump();
  }

  // The GeoJSON coordinates of a point, line, ring or multi-geometry.
  static Json coords(const Point<CoordType>& p) {
    return Json::array({p.getX(), p.getY()});
  }

  template <typename T>
  static Json coords(const std::vector<T>& vec) {
    Json result = Json::array();
    for (const auto& element : vec) {
      result.push_back(coords(element));
    }
    return result;
  }

  static Json coords(const Polygon<CoordType>& polygon) {
    Json result = Json::array({ringCoords(polygon.getOuter())});
    for (const auto& inner : polygon.getInners()) {
      result.push_back(ringCoords(inner));
    }
    return result;
  }

  // GeoJSON requires rings to be closed explicitly.
  static Json ringCoords(const Ring<CoordType>& ring) {
    Json result = coords(ring);
    if (!ring.empty() && ring.front() != ring.back()) {
      result.push_back(coords(ring.front()));
    }
    return result;
  }

  // The GeoJSON geometry object of the given type with the given coordinates.
  static Json geometry(std::string_view type, Json coordinates) {
    return {{"type", std::string{type}},
            {"coordinates", std::move(coordinates)}};
  }

  // The GeoJSON geometry objects for each of the `pb_util` geometry types.
  static Json toJson(const Point<CoordType>& g) {
    return geometry(detail::geoStrings::point, coords(g));
  }

  static Json toJson(const Line<CoordType>& g) {
    return geometry(detail::geoStrings::linestring, coords(g));
  }

  static Json toJson(const Polygon<CoordType>& g) {
    return geometry(detail::geoStrings::polygon, coords(g));
  }

  static Json toJson(const MultiPoint<CoordType>& g) {
    return geometry(detail::geoStrings::multipoint, coords(g));
  }

  static Json toJson(const MultiLine<CoordType>& g) {
    return geometry(detail::geoStrings::multiLineString, coords(g));
  }

  static Json toJson(const MultiPolygon<CoordType>& g) {
    return geometry(detail::geoStrings::multiPolygon, coords(g));
  }

  static Json toJson(const Collection<CoordType>& collection) {
    Json geometries = Json::array();
    for (const auto& g : collection) {
      geometries.push_back(
          visitAnyGeometry([](const auto& x) { return toJson(x); }, g));
    }
    return {{"type", std::string{detail::geoStrings::geometryCollection}},
            {"geometries", std::move(geometries)}};
  }
};

static constexpr UtilGeomToGeoJsonVisitor utilGeomToGeoJson;

// Helper to extract the n-th geometry from a parsed `pb_util` geometry. Note
// that this is 1-indexed and non-collection types return themselves at index 1.
struct GeometryNVisitor {
  // Visitor for collection types.
  CPP_template(typename T)(requires WktCollectionType<T>)
  std::optional<ParsedWkt> operator()(const T& geom, int64_t n) const {
    // Index range check.
    if (n < 1 || n - 1 >= static_cast<int64_t>(geom.size())) {
      return std::nullopt;
    }
    // If the geometry type is a collection (thus holds `AnyGeometry`
    // containers), strip the `AnyGeometry` container and convert it to a
    // `ParsedWkt` variant.
    if constexpr (std::is_same_v<T, DCollection>) {
      return visitAnyGeometry(
          [](auto& contained) { return ParsedWkt{std::move(contained)}; },
          geom.at(n - 1));
    } else {
      return geom.at(n - 1);
    }
  }

  // Visitor for single geometry types.
  CPP_template(typename T)(requires WktSingleGeometryType<T>)
  std::optional<ParsedWkt> operator()(const T& geom, int64_t n) const {
    // For non collection types, only index 1 is defined and returns the
    // geometry itself.
    if (n == 1) {
      return geom;
    }
    return std::nullopt;
  }

  // Visitor for `ParsedWkt` variant.
  std::optional<ParsedWkt> operator()(const ParsedWkt& geom, int64_t n) const {
    return std::visit(
        [n](const auto& contained) { return GeometryNVisitor{}(contained, n); },
        geom);
  }

  // Visitor for `std::optional`.
  template <typename T>
  std::optional<ParsedWkt> operator()(const std::optional<T>& geom,
                                      int64_t n) const {
    if (!geom.has_value()) {
      return std::nullopt;
    }
    return GeometryNVisitor{}(geom.value(), n);
  }

  // Visitor for `GeoPointOrWkt`.
  std::optional<ParsedWkt> operator()(const GeoPointOrWkt& geom,
                                      int64_t n) const {
    auto parseResult = parseGeoPointOrWkt(geom);
    return GeometryNVisitor{}(parseResult.parsedWkt_, n);
  }
};

static constexpr GeometryNVisitor getGeometryN;

// Project a point with longitude and latitude in degrees to the integer web
// mercator coordinates of `libspatialjoin`.
//
// NOTE: The relations of `libspatialjoin` are only exact on these integer
// coordinates. On coordinates in degrees they hold for geometries that are
// several meters apart. Using the same coordinates as a `SpatialJoin` also
// gives the same result for a pair of geometries in both.
inline I32Point projectToInt32WebMerc(const DPoint& point) {
  auto mercPoint = latLngToWebMerc(point);
  return {static_cast<int32_t>(mercPoint.getX() * PREC),
          static_cast<int32_t>(mercPoint.getY() * PREC)};
}

// The parts of a geometry (points, lines and polygons) in the form that
// `libspatialjoin` needs to compute a DE-9IM matrix.
using GeomsForDE9IM =
    std::vector<std::variant<I32Point, I32XSortedLine, I32XSortedPolygon>>;
struct UtilGeomForDE9IMVisitor {
  GeomsForDE9IM operator()(const DPoint& point) const {
    return {projectToInt32WebMerc(point)};
  }

  GeomsForDE9IM operator()(const DLine& line) const {
    return {I32XSortedLine{projectPoints<I32Line>(line)}};
  }

  GeomsForDE9IM operator()(const DPolygon& polygon) const {
    I32Polygon projected;
    projected.getOuter() = projectPoints<Ring<int32_t>>(polygon.getOuter());
    for (const auto& inner : polygon.getInners()) {
      projected.getInners().push_back(projectPoints<Ring<int32_t>>(inner));
    }
    return {I32XSortedPolygon{projected}};
  }

  GeomsForDE9IM operator()(const DAnyGeometry& geom) const {
    return visitAnyGeometry(UtilGeomForDE9IMVisitor{}, geom);
  }

  CPP_template(typename T)(requires WktCollectionType<T>)
  GeomsForDE9IM operator()(const T& geoms) const {
    GeomsForDE9IM result;
    for (const auto& geom : geoms) {
      for (auto& converted : UtilGeomForDE9IMVisitor{}(geom)) {
        result.push_back(std::move(converted));
      }
    }
    return result;
  }

 private:
  // Project all points of a line or ring.
  template <typename Result, typename Points>
  static Result projectPoints(const Points& points) {
    Result result;
    result.reserve(points.size());
    for (const auto& point : points) {
      result.push_back(projectToInt32WebMerc(point));
    }
    return result;
  }
};

static constexpr UtilGeomForDE9IMVisitor utilGeomForDE9IM;

// Compute the DE-9IM matrix of two geometries, each given by its parts in the
// form that `libspatialjoin` needs (see `utilGeomForDE9IM` above).
//
// NOTE: The matrices of the pairs of parts are combined as follows. Interior
// and boundary of a geometry are the union of those of its parts, so these
// entries are the maximum over all pairs. The exterior of a geometry is the
// intersection of the exteriors of its parts. So a part of one geometry only
// meets the exterior of the other geometry where it meets the exterior of
// each of its parts (the minimum over these parts). This treats a boundary
// that two parts of one geometry share like any other boundary.
inline DE9IMatrix getDE9IM(const GeomsForDE9IM& left,
                           const GeomsForDE9IM& right) {
  if (left.empty() || right.empty()) {
    return DE9IMatrix{};
  }

  // The matrix of each pair of parts.
  std::vector<DE9IMatrix> parts;
  parts.reserve(left.size() * right.size());
  for (const auto& entryLeft : left) {
    for (const auto& entryRight : right) {
      parts.push_back(std::visit(
          [](const auto& a, const auto& b) {
            // `libspatialjoin` only provides `DE9IM(Point, XSortedLine)` and
            // `DE9IM(Point, XSortedPolygon)` overloads (not the reverse
            // argument order), so swap and transpose the resulting matrix
            // whenever the point is the second argument.
            if constexpr (SimilarTo<decltype(b), I32Point>) {
              return DE9IM(b, a).transpose();
            } else {
              return DE9IM(a, b);
            }
          },
          entryLeft, entryRight));
    }
  }
  auto part = [&parts, numRight = right.size()](size_t i,
                                                size_t j) -> const DE9IMatrix& {
    return parts[i * numRight + j];
  };

  // The indices of the entries of a `DE9IMatrix` (the ninth entry, exterior
  // with exterior, is not stored).
  static constexpr size_t II = 0, IB = 1, IE = 2, BI = 3, BB = 4, BE = 5,
                          EI = 6, EB = 7;
  DE9IMatrix m;
  auto raise = [&m](size_t entry, uint16_t value) {
    if (value >= m.get(entry)) {
      m.setTo(entry, value);
    }
  };

  // Interior and boundary of the left geometry with interior and boundary of
  // the right geometry.
  for (size_t i = 0; i < left.size(); ++i) {
    for (size_t j = 0; j < right.size(); ++j) {
      for (size_t entry : {II, IB, BI, BB}) {
        raise(entry, part(i, j).get(entry));
      }
    }
  }

  // Interior and boundary of the left geometry with the exterior of the right
  // geometry.
  for (size_t entry : {IE, BE}) {
    for (size_t i = 0; i < left.size(); ++i) {
      uint16_t value = part(i, 0).get(entry);
      for (size_t j = 1; j < right.size(); ++j) {
        value = std::min(value, part(i, j).get(entry));
      }
      raise(entry, value);
    }
  }

  // The exterior of the left geometry with interior and boundary of the right
  // geometry.
  for (size_t entry : {EI, EB}) {
    for (size_t j = 0; j < right.size(); ++j) {
      uint16_t value = part(0, j).get(entry);
      for (size_t i = 1; i < left.size(); ++i) {
        value = std::min(value, part(i, j).get(entry));
      }
      raise(entry, value);
    }
  }
  return m;
};

// The OGC/DE-9IM dimension of a geometry: 0 for (multi)points, 1 for
// (multi)linestrings, 2 for (multi)polygons. `std::nullopt` for a geometry
// collection, whose members may have mixed dimensions, and for `NONE`.
inline std::optional<uint8_t> wktTypeDimension(WKTType type) {
  using enum WKTType;
  switch (type) {
    case POINT:
    case MULTIPOINT:
      return 0;
    case LINESTRING:
    case MULTILINESTRING:
      return 1;
    case POLYGON:
    case MULTIPOLYGON:
      return 2;
    case COLLECTION:
    case NONE:
    default:
      return std::nullopt;
  }
}

// Checks whether the given `DE9IMatrix` (describing the relation of two
// geometries of dimension `dimLeft`/`dimRight`, see `wktTypeDimension` above)
// satisfies the given `Relation`.
template <SpatialJoinType::Enum Relation>
inline bool DE9IMatrixSatisfies(DE9IMatrix m, std::optional<uint8_t> dimLeft,
                                std::optional<uint8_t> dimRight) {
  using enum SpatialJoinType::Enum;
  if constexpr (Relation == INTERSECTS) {
    return m.intersects();
  } else if constexpr (Relation == CONTAINS) {
    return m.contains();
  } else if constexpr (Relation == COVERS) {
    return m.covers();
  } else if constexpr (Relation == CROSSES) {
    // `crosses` is only defined for two geometries of equal dimension if
    // both are lines (a point can never cross another point, nor can a
    // polygon cross another polygon). For differing dimensions, the
    // lower-dimensional geometry's interior has to meet the higher one's
    // interior, and lie outside its interior otherwise. If the dimension of
    // either geometry is unknown (a mixed geometry collection), we cannot
    // apply this dimension-dependent check and conservatively treat only the
    // line-line case as a potential match.
    if (!dimLeft.has_value() || !dimRight.has_value() || dimLeft == dimRight) {
      return dimLeft == 1 && dimRight == 1 && m.II() == D0;
    }
    return dimLeft < dimRight ? (m.II() && m.IE()) : (m.II() && m.EI());
  } else if constexpr (Relation == TOUCHES) {
    return m.touches();
  } else if constexpr (Relation == EQUALS) {
    return m.equals();
  } else if constexpr (Relation == OVERLAPS) {
    // `overlaps` is only defined for two geometries of the same dimension;
    // the exact DE-9IM check differs for lines and polygons/points.
    return dimLeft == 1 && dimRight == 1
               ? m.overlaps1()
               : (dimLeft.has_value() && dimLeft == dimRight && m.overlaps02());
  } else if constexpr (Relation == WITHIN) {
    return m.within();
  } else {
    // `WITHIN_DIST` and `DE9IM` take an additional parameter (the distance
    // resp. the filter pattern) and are therefore never checked here.
    AD_FAIL();
  }
}

// Simplify a parsed geometry using the Douglas-Peucker algorithm provided by
// `pb_util`. The `tolerance` is interpreted in the coordinate units of the
// geometry (that is, degrees for WGS84 `geo:wktLiteral`s). Points and
// multipoints are returned unchanged, while lines and polygons (including their
// multi-variants and geometry collections) are simplified. Returns
// `std::nullopt` if the given geometry could not be parsed.
inline std::optional<ParsedWkt> simplifyGeometry(
    const std::optional<ParsedWkt>& geometry, double tolerance) {
  if (!geometry.has_value()) {
    return std::nullopt;
  }
  return std::visit(
      [tolerance](const auto& geom) -> ParsedWkt {
        return ParsedWkt{::util::geo::simplify(geom, tolerance)};
      },
      geometry.value());
}

// Helper for `UtilGeomProjectionVisitor`.
template <typename T>
CPP_concept VectorBasedGeometry = isVector<T> || SimilarTo<T, DLine>;

// Helper to translate the coordinates of a given geometry to another projection
// (the projection is applied to each coordinate pair).
struct UtilGeomProjectionVisitor {
  // The points to project must be in `sourceCrs_`, the projected points are in
  // `targetCrs_`.
  CRSType sourceCrs_;
  CRSType targetCrs_;

  DPoint operator()(const DPoint& p) const {
    return projectToCRS(p, sourceCrs_, targetCrs_);
  }

  // Transform collections (might be called recursively, for example for points
  // in a `MultiLine`).
  CPP_template_2(typename T)(requires VectorBasedGeometry<T>)
  T operator()(T multi) const {
    ql::ranges::transform(multi, multi.begin(), *this);
    return multi;
  }

  // Polygons require special treatment for inner (~ a line) and outer
  // boundaries (~ a multi line).
  DPolygon operator()(DPolygon poly) const {
    return {(*this)(std::move(poly.getOuter())),
            (*this)(std::move(poly.getInners()))};
  }

  // Unwrap dynamic `AnyGeometry` container type.
  DAnyGeometry operator()(DAnyGeometry anyGeom) const {
    return visitAnyGeometry(
        [this](auto&& contained) {
          // TODO<ullingerc> `AnyGeometry` should allow moving out its contained
          // value. Then this can be:
          // `static_assert(std::is_rvalue_reference_v<decltype(contained)>);`
          return DAnyGeometry{(*this)(AD_FWD(contained))};
        },
        std::move(anyGeom));
  }

  // Handle `ParsedWkt` variant.
  ParsedWkt operator()(ParsedWkt geom) const {
    return std::visit(
        [this](auto&& contained) {
          static_assert(std::is_rvalue_reference_v<decltype(contained)>);
          return ParsedWkt{(*this)(AD_FWD(contained))};
        },
        std::move(geom));
  }

  // Handle values contained in `std::optional`.
  CPP_template_2(typename T)(requires(!SimilarTo<T, GeoPointOrWkt>))
  std::optional<T> operator()(std::optional<T> opt) const {
    if (!opt.has_value()) {
      return std::nullopt;
    }
    return (*this)(std::move(opt.value()));
  }

  // Handle `GeoPointOrWkt` (raw unparsed geometry).
  ParseResult operator()(
      const std::optional<GeoPointOrWkt>& geoPointOrWkt) const {
    // A `GeoPointOrWkt` carries its own source CRS (the IRI of the literal),
    // so `sourceCrs_` is ignored and the projection to `targetCrs_` is done
    // while parsing.
    auto [parsed, wktType, crsType, sourceCrs, unsupportedCrsFail] =
        ParseGeoPointOrWktVisitor{}(geoPointOrWkt, targetCrs_);
    return ParseResult{std::move(parsed), wktType, targetCrs_, sourceCrs,
                       unsupportedCrsFail};
  }
};

// Instantiation for projection to web mercator of the various supported
// geometry types.
static constexpr UtilGeomProjectionVisitor projectWebMerc{
    CRSType::CRS84, CRSType::WEB_MERCATOR};

// Compute the centroid of a parsed geometry (which is in CRS84) in the CRS
// `sourceCrs` of its literal and return it as a `GeoPoint` (in CRS84) wrapped
// inside a `Centroid` struct.
//
// NOTE: The centroid of the geometry projected to CRS84 is not the projection
// of its centroid in the source CRS when the projection is not linear, as for
// the y axis of Web Mercator (700 km apart for Canada).
inline std::optional<Centroid> centroidAsGeoPoint(const ParsedWkt& geometry,
                                                  CRSType sourceCrs) {
  auto computeCentroid = [](const ParsedWkt& geom) {
    return std::visit([](const auto& val) { return centroid(val); }, geom);
  };

  // Project the geometry back to `sourceCrs` unless that is CRS84, compute the
  // centroid there and project it to CRS84.
  Point<CoordType> resultCentroid;
  if (sourceCrs == defaultCrs) {
    resultCentroid = computeCentroid(geometry);
  } else {
    const UtilGeomProjectionVisitor projectToSourceCrs{defaultCrs, sourceCrs};
    resultCentroid = projectToCRS(computeCentroid(projectToSourceCrs(geometry)),
                                  sourceCrs, defaultCrs);
  }

  try {
    return Centroid{utilPointToGeoPoint(resultCentroid)};
  } catch (const CoordinateOutOfRangeException& ex) {
    AD_LOG_DEBUG << "Cannot compute centroid due to invalid "
                    "coordinates. Error: "
                 << ex.what() << std::endl;
    return std::nullopt;
  }
}

// Combine `info` (a `Centroid` or `BoundingBox`) and `crs` into a
// `WithSourceCrs<T>`. Empty iff one of them is empty, in particular for a
// `GeometryInfo` read from an index that predates the stored source CRS (see
// `GeometryInfo::getSourceCrsType`).
template <typename T>
inline std::optional<WithSourceCrs<T>> getWithSourceCrs(
    std::optional<T> info, std::optional<SourceCrsType> crs) {
  if (!info.has_value() || !crs.has_value()) {
    return std::nullopt;
  }
  return WithSourceCrs<T>{info.value(), crs.value()};
}

// Parse the WKT literal `wkt` and compute its `T` (a `Centroid` or
// `BoundingBox`) together with its source CRS. Empty iff the literal cannot be
// parsed or has an unsupported CRS.
template <typename T>
inline std::optional<WithSourceCrs<T>> getWithSourceCrsFromWkt(
    std::string_view wkt) {
  auto parseResult = parseWkt(wkt);
  if (!parseResult.parsedWkt_.has_value()) {
    return std::nullopt;
  }

  // A literal with an unsupported CRS has no parsed geometry, see `parseWkt`.
  AD_CORRECTNESS_CHECK(parseResult.sourceCrs_ != CRSType::UNSUPPORTED);
  std::optional<T> info;
  if constexpr (std::is_same_v<T, Centroid>) {
    info = centroidAsGeoPoint(parseResult.parsedWkt_.value(),
                              parseResult.sourceCrs_);
  } else if constexpr (std::is_same_v<T, BoundingBox>) {
    info = boundingBoxAsGeoPoints(parseResult.parsedWkt_.value());
  } else {
    static_assert(ad_utility::alwaysFalse<T>);
  }
  return getWithSourceCrs(info, SourceCrsType{parseResult.sourceCrs_});
}

// Helper for `MetricDistanceVisitor`.
template <typename T, typename U>
CPP_concept IsPairOfUtilGeoms =
    SimilarToAnyTypeIn<T, ParsedWkt> && SimilarToAnyTypeIn<U, ParsedWkt>;

// Visitor to compute the distance in meters given any supported geometry.
struct MetricDistanceVisitor {
  // Handle `ParsedWkt` variant.
  double operator()(const ParsedWkt& a, const ParsedWkt& b) const {
    return std::visit(MetricDistanceVisitor{}, a, b);
  }

  // Delegate the actual distance computation to `pb_util`.
  CPP_template(typename T, typename U)(requires IsPairOfUtilGeoms<T, U>)
  double operator()(const T& a, const U& b) const {
    return webMercMeterDist<T, U>(a, b);
  }

  // Handle optional geometries that may be contained in a `ParseResult`.
  std::optional<double> operator()(const ParseResult& a,
                                   const ParseResult& b) const {
    if (!a.parsedWkt_.has_value() || !b.parsedWkt_.has_value()) {
      return std::nullopt;
    }
    AD_CORRECTNESS_CHECK(a.actualCrs_ == CRSType::WEB_MERCATOR);
    AD_CORRECTNESS_CHECK(b.actualCrs_ == CRSType::WEB_MERCATOR);
    return MetricDistanceVisitor{}(a.parsedWkt_.value(), b.parsedWkt_.value());
  }

  // Handle `GeoPointOrWkt` (raw unparsed geometries).
  std::optional<double> operator()(const GeoPointOrWkt& a,
                                   const GeoPointOrWkt& b) const {
    // The projection to web mercator is done by `ParseGeoPointOrWktVisitor`.
    return MetricDistanceVisitor{}(
        ParseGeoPointOrWktVisitor{}(a, CRSType::WEB_MERCATOR),
        ParseGeoPointOrWktVisitor{}(b, CRSType::WEB_MERCATOR));
  }
};

// Compute the metric distance between any combination of supported geometry
// types. The coordinate pairs of the geometry are automatically projected
// to web mercator.
constexpr MetricDistanceVisitor computeMetricDistance;

}  // namespace ad_utility::detail

#endif  // QLEVER_SRC_RDFTYPES_GEOMETRYINFOHELPERSIMPL_H
