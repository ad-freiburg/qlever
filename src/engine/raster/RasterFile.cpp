// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Tanmay Garg <gargt@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/raster/RasterFile.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <gdal_alg.h>
#include <gdal_priv.h>
#include <ogr_spatialref.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <map>
#include <stdexcept>
#include <type_traits>
#include <vector>

#include "backports/algorithm.h"
#include "backports/filesystem.h"
#include "backports/span.h"
#include "rdfTypes/GeometryInfoHelpersImpl.h"
#include "util/Exception.h"

namespace qlever::raster {

namespace {

// The value of one pixel: `int64_t` for integer bands, `double` for floating
// point bands.
using PixelValue = std::variant<int64_t, double>;

// The longest polygon edge, in degrees, before a polygon is transformed to the
// CRS of the file. This is about 1 km, which keeps the error of a transformed
// edge at a few centimeters.
constexpr double MAX_SEGMENT_LENGTH_DEGREES = 0.01;

// The number of corners per quarter circle when a geometry is widened by a
// radius. With 8, the polygon is at most 0.5% of the radius away from the true
// circle, which is far less than a pixel for usual radii.
constexpr int BUFFER_SEGMENTS_PER_QUARTER_CIRCLE = 8;

// The largest error, in degrees, of a pixel center that is interpolated
// instead of transformed exactly. This is about 1 mm, far below the
// resolution of a `GeoPoint` (about 1.7e-7 degrees).
constexpr double MAX_CENTER_ERROR_DEGREES = 1e-8;

// The distance in meters between two pixel centers that are converted
// exactly. The centers in between are computed from the nearest exactly
// converted ones. For 100 m, the error is about 2e-9 degrees, a fifth of
// `MAX_CENTER_ERROR_DEGREES`.
constexpr double EXACT_CENTER_SPACING_METERS = 100.0;

// Return the offsets, along one side of a window with `numPixels` pixels, at
// which centers are converted exactly: every `spacing` pixels, and the last.
std::vector<int> gridPointOffsets(int numPixels, int spacing) {
  std::vector<int> offsets;
  for (int offset = 0; offset < numPixels - 1; offset += spacing) {
    offsets.push_back(offset);
  }
  offsets.push_back(numPixels - 1);
  return offsets;
}

// Return the point inside a cell with the given corners. The fractions go
// from 0 at the left or top corners to 1 at the right or bottom corners.
GeoPoint interpolateInCell(const GeoPoint& topLeft, const GeoPoint& topRight,
                           const GeoPoint& bottomLeft,
                           const GeoPoint& bottomRight, double columnFraction,
                           double rowFraction) {
  // The value at `fraction` of the way from `from` to `to`.
  auto between = [](double from, double to, double fraction) {
    return from + fraction * (to - from);
  };
  double topLat = between(topLeft.getLat(), topRight.getLat(), columnFraction);
  double topLng = between(topLeft.getLng(), topRight.getLng(), columnFraction);
  double bottomLat =
      between(bottomLeft.getLat(), bottomRight.getLat(), columnFraction);
  double bottomLng =
      between(bottomLeft.getLng(), bottomRight.getLng(), columnFraction);
  return GeoPoint{between(topLat, bottomLat, rowFraction),
                  between(topLng, bottomLng, rowFraction)};
}

// Divides a window into cells to interpolate the centers of its pixels. The
// grid points are the pixels every `spacing_` pixels in each direction, and
// those in the last column and row. A cell is the rectangle between four
// neighboring grid points. The center of a pixel inside a cell is computed
// from the centers of its four grid points.
class InterpolationGrid {
 private:
  // The columns and rows of the window that have grid points.
  std::vector<int> columnOffsets_;
  std::vector<int> rowOffsets_;
  // The number of pixels between two neighboring grid points.
  int spacing_;
  // The width of the window, to turn a position into a column and row.
  int windowWidth_;

 public:
  // The window must be at least two pixels wide and high, so that it has at
  // least one cell.
  InterpolationGrid(int windowWidth, int windowHeight, int spacing)
      : columnOffsets_{gridPointOffsets(windowWidth, spacing)},
        rowOffsets_{gridPointOffsets(windowHeight, spacing)},
        spacing_{spacing},
        windowWidth_{windowWidth} {
    AD_CONTRACT_CHECK(numCells() > 0);
  }

  // The number of cells in each direction, and in total.
  size_t numCellColumns() const { return columnOffsets_.size() - 1; }
  size_t numCellRows() const { return rowOffsets_.size() - 1; }
  size_t numCells() const { return numCellColumns() * numCellRows(); }

  // The number of grid points in each row, and in total.
  size_t numGridPointColumns() const { return columnOffsets_.size(); }
  size_t numGridPoints() const {
    return columnOffsets_.size() * rowOffsets_.size();
  }

  // Return the cell of the pixel at `position`, counted row by row. A pixel on
  // the last column or row of the window belongs to the last cell.
  size_t cellOf(size_t position) const {
    size_t column = position % windowWidth_;
    size_t row = position / windowWidth_;
    size_t cellColumn = std::min(column / spacing_, numCellColumns() - 1);
    size_t cellRow = std::min(row / spacing_, numCellRows() - 1);
    return cellRow * numCellColumns() + cellColumn;
  }

  // Return the position of the grid point with the given number, counted row
  // by row.
  size_t gridPointPosition(size_t gridPoint) const {
    size_t column = columnOffsets_[gridPoint % numGridPointColumns()];
    size_t row = rowOffsets_[gridPoint / numGridPointColumns()];
    return row * windowWidth_ + column;
  }

  // Return the position of the check pixel of `cell`, the pixel in its middle.
  // Its exact center is compared with the interpolated one.
  size_t checkPixelPosition(size_t cell) const {
    size_t cellColumn = cell % numCellColumns();
    size_t cellRow = cell / numCellColumns();
    size_t column =
        (columnOffsets_[cellColumn] + columnOffsets_[cellColumn + 1]) / 2;
    size_t row = (rowOffsets_[cellRow] + rowOffsets_[cellRow + 1]) / 2;
    return row * windowWidth_ + column;
  }

  // Return the cells that contain at least one of `positions`, in order.
  qlm::vector<size_t> usedCells(ql::span<const size_t> positions,
                                const qlm::Allocator<char>& allocator) const {
    qlm::vector<uint8_t> isUsed(numCells(), 0, allocator);
    for (size_t position : positions) {
      isUsed[cellOf(position)] = 1;
    }
    qlm::vector<size_t> cells{allocator};
    for (size_t cell = 0; cell < numCells(); ++cell) {
      if (isUsed[cell]) {
        cells.push_back(cell);
      }
    }
    return cells;
  }

  // Return the grid points at the corners of `cell`: top left, top right,
  // bottom left and bottom right.
  std::array<size_t, 4> cornersOf(size_t cell) const {
    size_t topLeft = cell / numCellColumns() * numGridPointColumns() +
                     cell % numCellColumns();
    return {topLeft, topLeft + 1, topLeft + numGridPointColumns(),
            topLeft + numGridPointColumns() + 1};
  }

  // Return the grid points at the corners of `cells`, each once and in order.
  qlm::vector<size_t> gridPointsOf(
      ql::span<const size_t> cells,
      const qlm::Allocator<char>& allocator) const {
    qlm::vector<uint8_t> isUsed(numGridPoints(), 0, allocator);
    for (size_t cell : cells) {
      for (size_t gridPoint : cornersOf(cell)) {
        isUsed[gridPoint] = 1;
      }
    }
    qlm::vector<size_t> gridPoints{allocator};
    for (size_t gridPoint = 0; gridPoint < isUsed.size(); ++gridPoint) {
      if (isUsed[gridPoint]) {
        gridPoints.push_back(gridPoint);
      }
    }
    return gridPoints;
  }

  // Return the center of the pixel at `position`, computed from the centers of
  // the four grid points of its cell. `cell` must be the cell of `position`.
  // `gridPointCenters` holds the center of each grid point by its number.
  GeoPoint interpolateCenter(size_t position, size_t cell,
                             ql::span<const GeoPoint> gridPointCenters) const {
    AD_EXPENSIVE_CHECK(cell == cellOf(position));
    size_t cellColumn = cell % numCellColumns();
    size_t cellRow = cell / numCellColumns();
    size_t column = position % windowWidth_;
    size_t row = position / windowWidth_;
    size_t left = columnOffsets_[cellColumn];
    size_t right = columnOffsets_[cellColumn + 1];
    size_t top = rowOffsets_[cellRow];
    size_t bottom = rowOffsets_[cellRow + 1];
    // How far the pixel lies from the left and the top edge of its cell, from 0
    // to 1.
    double columnFraction = static_cast<double>(column - left) / (right - left);
    double rowFraction = static_cast<double>(row - top) / (bottom - top);
    auto [topLeft, topRight, bottomLeft, bottomRight] = cornersOf(cell);
    return interpolateInCell(
        gridPointCenters[topLeft], gridPointCenters[topRight],
        gridPointCenters[bottomLeft], gridPointCenters[bottomRight],
        columnFraction, rowFraction);
  }
};

// GDAL's drivers must be registered once per process, before the first file
// is opened.
void registerGdalDrivers() {
  [[maybe_unused]] static const bool registered = [] {
    GDALAllRegister();
    return true;
  }();
}

// The NoData value of `band` as an `int64_t` for integer bands and as a
// `double` otherwise. Returns nothing if the band has no NoData value. A NoData
// value that the band's type cannot hold (for example -3.4e38 on a Byte band)
// can never occur, so it also counts as none.
std::optional<PixelValue> readNoData(GDALRasterBand& band) {
  int hasNoData = 0;
  GDALDataType type = band.GetRasterDataType();

  // A `double` cannot hold every `int64_t` exactly.
  if (type == GDT_Int64) {
    int64_t noData = band.GetNoDataValueAsInt64(&hasNoData);
    if (!hasNoData) {
      return std::nullopt;
    }
    return PixelValue{noData};
  }

  double noData = band.GetNoDataValue(&hasNoData);
  if (!hasNoData) {
    return std::nullopt;
  }
  // The value that a pixel of this type holds if `noData` is written to it.
  int clamped = 0;
  int rounded = 0;
  double storedNoData =
      GDALAdjustValueToDataType(type, noData, &clamped, &rounded);
  // If GDAL had to change `noData` to fit the type, no pixel can hold it.
  if (clamped || rounded) {
    return std::nullopt;
  }
  if (GDALDataTypeIsInteger(type)) {
    return PixelValue{static_cast<int64_t>(storedNoData)};
  }
  return PixelValue{storedNoData};
}

// Converts a geometry parsed by QLever to the same geometry in OGR. One call
// operator per type, so that `visitAnyGeometry` can apply it to the members of
// a collection. All return the base class, because a collection mixes types.
struct ToOgrGeometry {
  using OgrGeometryPtr = std::unique_ptr<OGRGeometry>;

  OgrGeometryPtr operator()(const ::util::geo::DPoint& point) const {
    return std::make_unique<OGRPoint>(point.getX(), point.getY());
  }

  OgrGeometryPtr operator()(const ::util::geo::DLine& line) const {
    auto ogrLine = std::make_unique<OGRLineString>();
    addPoints(*ogrLine, line);
    return ogrLine;
  }

  OgrGeometryPtr operator()(const ::util::geo::DPolygon& polygon) const {
    auto ogrPolygon = std::make_unique<OGRPolygon>();
    auto addRing = [&ogrPolygon](const ::util::geo::Ring<double>& points) {
      OGRLinearRing ring;
      addPoints(ring, points);
      ogrPolygon->addRing(&ring);
    };
    // The first ring is the outer one, the others are holes.
    addRing(polygon.getOuter());
    for (const auto& inner : polygon.getInners()) {
      addRing(inner);
    }
    // QLever stores rings without repeating the first point at the end, but
    // OGR needs closed rings.
    ogrPolygon->closeRings();
    return ogrPolygon;
  }

  OgrGeometryPtr operator()(const ::util::geo::DMultiPoint& points) const {
    return toContainer<OGRMultiPoint>(points);
  }

  OgrGeometryPtr operator()(const ::util::geo::DMultiLine& lines) const {
    return toContainer<OGRMultiLineString>(lines);
  }

  OgrGeometryPtr operator()(const ::util::geo::DMultiPolygon& polygons) const {
    return toContainer<OGRMultiPolygon>(polygons);
  }

  OgrGeometryPtr operator()(const ::util::geo::DCollection& members) const {
    return toContainer<OGRGeometryCollection>(members);
  }

  // A member of a collection, which can hold any of the types above.
  OgrGeometryPtr operator()(
      const ::util::geo::AnyGeometry<double>& geometry) const {
    return ad_utility::detail::visitAnyGeometry(*this, geometry);
  }

 private:
  // Lines and polygon rings are both curves of points in OGR.
  static void addPoints(OGRSimpleCurve& curve,
                        const ::util::geo::DLine& points) {
    for (const auto& point : points) {
      curve.addPoint(point.getX(), point.getY());
    }
  }

  // An `OgrContainer` with all `members`, each converted by this struct.
  template <typename OgrContainer, typename Members>
  OgrGeometryPtr toContainer(const Members& members) const {
    auto container = std::make_unique<OgrContainer>();
    for (const auto& member : members) {
      // The container takes ownership. It only refuses a member of the wrong
      // type, which the overloads above never create.
      OGRErr error = container->addGeometryDirectly((*this)(member).release());
      AD_CORRECTNESS_CHECK(error == OGRERR_NONE);
    }
    return container;
  }
};

// Return whether the value of a pixel in a band with a condition is allowed.
// NoData is never allowed, just as a FILTER removes an UNDEF value.
bool isAllowed(const AllowedValues& allowedValues, bool isNoData,
               double value) {
  return !isNoData &&
         ql::ranges::any_of(allowedValues, [value](const ValueRange& range) {
           return range.contains(value);
         });
}

}  // namespace

// _____________________________________________________________________________
// The columns are `int64_t`, because the type of a column without values does
// not matter.
PixelTable::PixelTable(size_t numBands, const qlm::Allocator<char>& allocator)
    : centers_{allocator},
      valuesPerBand_(numBands, BandValues{qlm::vector<int64_t>{allocator},
                                          qlm::vector<uint8_t>{allocator}}) {}

// _____________________________________________________________________________
PixelTable::PixelTable(size_t numPixels, qlm::vector<GeoPoint> centers,
                       std::vector<BandValues> valuesPerBand)
    : numPixels_{numPixels},
      centers_{std::move(centers)},
      valuesPerBand_{std::move(valuesPerBand)} {
  AD_CONTRACT_CHECK(centers_.empty() || centers_.size() == numPixels_);
  for (const BandValues& values : valuesPerBand_) {
    AD_CONTRACT_CHECK(values.isNoData_.size() == numPixels_);
    AD_CONTRACT_CHECK(
        std::visit([](const auto& column) { return column.size(); },
                   values.values_) == numPixels_);
  }
}

// _____________________________________________________________________________

struct RasterFile::Impl {
  // A rectangle of whole pixels, for example the pixels under a polygon.
  struct PixelWindow {
    // The top-left pixel.
    int column_;
    int row_;
    // The size in pixels.
    int width_;
    int height_;
  };

  // The information about one band that the lookups need.
  struct Band {
    // Owned by `dataset_`, valid as long as it is open.
    GDALRasterBand* handle_;
    // Integer bands are read as `int64_t`, all others as `double`.
    bool isInteger_;
    // Has the same type as the values that are read from this band.
    std::optional<PixelValue> noData_;

    // Return the value of the pixel at `column`, `row`.
    PixelValue readPixel(int column, int row) const;

    // Return the values of all pixels in `window`, row by row.
    std::variant<qlm::vector<int64_t>, qlm::vector<double>> readWindow(
        const PixelWindow& window, const qlm::Allocator<char>& allocator) const;

    // Return whether `value`, which was read from this band, is its NoData
    // value. `ValueType` is the type of the values of this band, which is also
    // the type of `noData_`.
    template <typename ValueType>
    bool isNoData(ValueType value) const {
      if (!noData_.has_value()) {
        return false;
      }
      ValueType noData = std::get<ValueType>(noData_.value());
      // NaN is not equal to anything, not even to itself.
      if constexpr (std::is_floating_point_v<ValueType>) {
        if (std::isnan(noData)) {
          return std::isnan(value);
        }
      }
      return value == noData;
    }
  };

  GDALDatasetUniquePtr dataset_;
  int width_;
  int height_;
  // Pixel position to coordinates in the CRS of the file, and back.
  std::array<double, 6> pixelToRaster_;
  std::array<double, 6> rasterToPixel_;
  // CRS84 to the CRS of the file, and back.
  std::unique_ptr<OGRCoordinateTransformation> crs84ToRaster_;
  std::unique_ptr<OGRCoordinateTransformation> rasterToCrs84_;
  // Whether the file uses CRS84. Then the center of a pixel already is its
  // longitude and latitude, and nothing has to be converted.
  bool isCrs84_ = false;
  // How many pixels apart two exactly converted centers are (see
  // `EXACT_CENTER_SPACING_METERS`). Empty if every center is converted
  // exactly.
  std::optional<int> exactCenterSpacingPixels_;
  // How many metres one unit of the CRS of the file is: 1 for metres, 0.3048
  // for feet. Empty for a CRS in degrees, where a radius cannot be used.
  std::optional<double> metresPerUnit_;
  std::vector<Band> bands_;
  LookupStatistics statistics_;

  explicit Impl(const std::string& path);

  // Check that `bands` is not empty, that each band exists, and that
  // `allowedValuesPerBand` is empty or has one entry per band.
  void checkBands(
      ql::span<const int> bands,
      ql::span<const std::optional<AllowedValues>> allowedValuesPerBand) const;

  // Return the center of the pixel at `column`, `row`.
  GeoPoint pixelCenter(int column, int row);

  // Return the centers of the pixels at `positions` in `window` as longitude
  // and latitude. A position is the index of a pixel in the window, counted
  // row by row. Throws if a center cannot be converted.
  qlm::vector<GeoPoint> exactCenters(const PixelWindow& window,
                                     ql::span<const size_t> positions,
                                     const qlm::Allocator<char>& allocator);

  // Like `exactCenters`, but the window is divided into cells of
  // `exactCenterSpacingPixels_` pixels. Only the corners and the middle pixel
  // of each cell with pixels of the result are converted exactly, and the
  // other centers are computed from the corners. Cells where that is too
  // inaccurate, and lookups with few pixels, are converted exactly.
  qlm::vector<GeoPoint> approximateCenters(
      const PixelWindow& window, ql::span<const size_t> positions,
      const qlm::Allocator<char>& allocator);

  // Return the pixels under `envelope`, which is in the CRS of the file,
  // clipped to the grid. Return nothing if `envelope` misses the grid. Not
  // `const`, because older GDAL versions take the geotransform as non-const.
  std::optional<PixelWindow> pixelWindow(const OGREnvelope& envelope);

  // Return one byte per pixel of `window`, row by row. A byte is 1 if its
  // pixel belongs to `geometry`, which is in the CRS of the file, by GDAL's
  // default rule: the pixel center lies inside a polygon, the pixel is on the
  // thin line drawn along a line, or the pixel contains a point. `geometry`
  // and this method are not `const`, because GDAL takes the geometries as
  // non-const handles and (in older versions) the geotransform as non-const.
  qlm::vector<uint8_t> rasterizeMask(OGRGeometry& geometry,
                                     const PixelWindow& window,
                                     const qlm::Allocator<char>& allocator);

  // Return the pixels that belong to `geometry`, which is in CRS84 (see
  // `rasterizeMask`), with their values in `options.bands_`. With a radius,
  // `geometry` is first widened by that radius. Takes ownership, because
  // `geometry` is changed in place.
  PixelTable lookupOgrGeometry(std::unique_ptr<OGRGeometry> geometry,
                               const LookupOptions& options,
                               const qlm::Allocator<char>& allocator);
};

// _____________________________________________________________________________
RasterFile::Impl::Impl(const std::string& path) {
  registerGdalDrivers();
  dataset_.reset(
      GDALDataset::Open(path.c_str(), GDAL_OF_RASTER | GDAL_OF_READONLY));
  if (!dataset_) {
    throw std::runtime_error(absl::StrCat("Could not open raster file \"", path,
                                          "\": ", CPLGetLastErrorMsg()));
  }
  width_ = dataset_->GetRasterXSize();
  height_ = dataset_->GetRasterYSize();

  // The member function `GetGeoTransform(double*)` is deprecated in GDAL 3.12,
  // and its replacement does not exist in GDAL 3.8.
  if (GDALGetGeoTransform(GDALDataset::ToHandle(dataset_.get()),
                          pixelToRaster_.data()) != CE_None ||
      !GDALInvGeoTransform(pixelToRaster_.data(), rasterToPixel_.data())) {
    throw std::runtime_error(
        absl::StrCat("Raster file \"", path, "\" has no valid geotransform"));
  }

  const OGRSpatialReference* fileCrs = dataset_->GetSpatialRef();
  if (fileCrs == nullptr) {
    throw std::runtime_error(
        absl::StrCat("Raster file \"", path, "\" has no CRS"));
  }
  OGRSpatialReference rasterCrs{*fileCrs};
  OGRSpatialReference crs84;
  AD_CORRECTNESS_CHECK(crs84.importFromEPSG(4326) == OGRERR_NONE);
  // Longitude (or easting) first, as in WKT. This turns EPSG:4326 into CRS84.
  // Otherwise GDAL follows the axis order of the CRS definition, which is
  // latitude first for EPSG:4326.
  rasterCrs.SetAxisMappingStrategy(OAMS_TRADITIONAL_GIS_ORDER);
  crs84.SetAxisMappingStrategy(OAMS_TRADITIONAL_GIS_ORDER);
  // The transformations keep their own copies of both CRSs.
  crs84ToRaster_.reset(OGRCreateCoordinateTransformation(&crs84, &rasterCrs));
  rasterToCrs84_.reset(OGRCreateCoordinateTransformation(&rasterCrs, &crs84));
  if (!crs84ToRaster_ || !rasterToCrs84_) {
    throw std::runtime_error(absl::StrCat(
        "Could not transform between CRS84 and the CRS of raster file \"", path,
        "\": ", CPLGetLastErrorMsg()));
  }
  isCrs84_ = rasterCrs.IsSame(&crs84);
  // A CRS in degrees also reports 1 here, so check that it is projected.
  if (rasterCrs.IsProjected()) {
    metresPerUnit_ = rasterCrs.GetLinearUnits();
  }
  // Without meters (a CRS in degrees), every center is converted exactly.
  if (metresPerUnit_.has_value()) {
    // The length in meters of one step to the next column and to the next
    // row. `std::hypot` also gives the right length for a rotated raster,
    // where such a step changes both x and y.
    double columnStepMeters = std::hypot(pixelToRaster_[1], pixelToRaster_[4]) *
                              metresPerUnit_.value();
    double rowStepMeters = std::hypot(pixelToRaster_[2], pixelToRaster_[5]) *
                           metresPerUnit_.value();
    // With the longer step, the spacing is at most 100 m in both directions.
    int spacingPixels =
        static_cast<int>(EXACT_CENTER_SPACING_METERS /
                         std::max(columnStepMeters, rowStepMeters));
    // With a spacing of one pixel, every center is converted exactly anyway.
    if (spacingPixels >= 2) {
      exactCenterSpacingPixels_ = spacingPixels;
    }
  }

  for (int index = 1; index <= dataset_->GetRasterCount(); ++index) {
    GDALRasterBand* band = dataset_->GetRasterBand(index);
    GDALDataType type = band->GetRasterDataType();
    // Not every `UInt64` value fits into an `int64_t`.
    if (GDALDataTypeIsComplex(type) || type == GDT_UInt64 ||
        type == GDT_Unknown) {
      throw std::runtime_error(absl::StrCat(
          "Band ", index, " of raster file \"", path,
          "\" has the unsupported type ", GDALGetDataTypeName(type)));
    }
    bands_.push_back(
        Band{band, GDALDataTypeIsInteger(type) != 0, readNoData(*band)});
  }
}

// _____________________________________________________________________________
PixelValue RasterFile::Impl::Band::readPixel(int column, int row) const {
  // GDAL converts the pixel to `type` while reading it into `value`.
  auto read = [this, column, row](void* value, GDALDataType type) {
    if (handle_->RasterIO(GF_Read, column, row, /*nXSize=*/1, /*nYSize=*/1,
                          value, /*nBufXSize=*/1, /*nBufYSize=*/1, type,
                          /*nPixelSpace=*/0, /*nLineSpace=*/0) != CE_None) {
      throw std::runtime_error(absl::StrCat(
          "Could not read pixel (", column, ", ", row, ") of raster file \"",
          handle_->GetDataset()->GetDescription(),
          "\": ", CPLGetLastErrorMsg()));
    }
  };
  if (isInteger_) {
    int64_t value = 0;
    read(&value, GDT_Int64);
    return PixelValue{value};
  }
  double value = 0.0;
  read(&value, GDT_Float64);
  return PixelValue{value};
}

// _____________________________________________________________________________
std::variant<qlm::vector<int64_t>, qlm::vector<double>>
RasterFile::Impl::Band::readWindow(
    const PixelWindow& window, const qlm::Allocator<char>& allocator) const {
  // GDAL converts the pixels to `type` while reading them into `values`.
  auto read = [this, &window](auto& values, GDALDataType type) {
    values.resize(static_cast<size_t>(window.width_) * window.height_);
    if (handle_->RasterIO(GF_Read, window.column_, window.row_, window.width_,
                          window.height_, values.data(), window.width_,
                          window.height_, type, /*nPixelSpace=*/0,
                          /*nLineSpace=*/0) != CE_None) {
      throw std::runtime_error(absl::StrCat(
          "Could not read ", window.width_, " x ", window.height_,
          " pixels at (", window.column_, ", ", window.row_,
          ") of raster file \"", handle_->GetDataset()->GetDescription(),
          "\": ", CPLGetLastErrorMsg()));
    }
  };
  if (isInteger_) {
    qlm::vector<int64_t> values{allocator};
    read(values, GDT_Int64);
    return values;
  }
  qlm::vector<double> values{allocator};
  read(values, GDT_Float64);
  return values;
}

// _____________________________________________________________________________
void RasterFile::Impl::checkBands(
    ql::span<const int> bands,
    ql::span<const std::optional<AllowedValues>> allowedValuesPerBand) const {
  AD_CONTRACT_CHECK(!bands.empty());
  for (int band : bands) {
    AD_CONTRACT_CHECK(1 <= band && band <= static_cast<int>(bands_.size()));
  }
  AD_CONTRACT_CHECK(allowedValuesPerBand.empty() ||
                    allowedValuesPerBand.size() == bands.size());
}

// _____________________________________________________________________________
GeoPoint RasterFile::Impl::pixelCenter(int column, int row) {
  double x = 0.0;
  double y = 0.0;
  GDALApplyGeoTransform(pixelToRaster_.data(), column + 0.5, row + 0.5, &x, &y);
  AD_CORRECTNESS_CHECK(rasterToCrs84_->Transform(1, &x, &y));
  // `GeoPoint` takes the latitude first.
  return GeoPoint{y, x};
}

// _____________________________________________________________________________
qlm::vector<GeoPoint> RasterFile::Impl::exactCenters(
    const PixelWindow& window, ql::span<const size_t> positions,
    const qlm::Allocator<char>& allocator) {
  // Record the time and number of the centers converted exactly.
  ad_utility::Timer timer{ad_utility::Timer::Started};
  statistics_.numCentersConvertedExactly_ += positions.size();
  // The centers in the CRS of the file.
  qlm::vector<double> centersX(positions.size(), 0.0, allocator);
  qlm::vector<double> centersY(positions.size(), 0.0, allocator);
  for (size_t index = 0; index < positions.size(); ++index) {
    size_t column = positions[index] % window.width_;
    size_t row = positions[index] / window.width_;
    GDALApplyGeoTransform(pixelToRaster_.data(), window.column_ + column + 0.5,
                          window.row_ + row + 0.5, &centersX[index],
                          &centersY[index]);
  }
  // In CRS84, the centers already are longitudes and latitudes.
  if (!isCrs84_ && !positions.empty()) {
    // GDAL sets an entry to 0 if it could not convert that center.
    qlm::vector<int> success(positions.size(), 0, allocator);
    ++statistics_.numCenterConversionCalls_;
    rasterToCrs84_->Transform(positions.size(), centersX.data(),
                              centersY.data(), /*z=*/nullptr, success.data());
    if (ql::ranges::find(success, 0) != success.end()) {
      throw std::runtime_error(absl::StrCat(
          "Could not convert the pixel centers of raster file \"",
          dataset_->GetDescription(), "\" to longitude and latitude"));
    }
  }
  qlm::vector<GeoPoint> centers{allocator};
  centers.reserve(positions.size());
  for (size_t index = 0; index < positions.size(); ++index) {
    // `GeoPoint` takes the latitude first.
    centers.push_back(GeoPoint{centersY[index], centersX[index]});
  }
  statistics_.timeConvertingCentersExactly_ += timer.value();
  return centers;
}

// _____________________________________________________________________________
qlm::vector<GeoPoint> RasterFile::Impl::approximateCenters(
    const PixelWindow& window, ql::span<const size_t> positions,
    const qlm::Allocator<char>& allocator) {
  // A window that is only one pixel wide or high has no cells.
  if (window.width_ < 2 || window.height_ < 2) {
    return exactCenters(window, positions, allocator);
  }
  InterpolationGrid grid{window.width_, window.height_,
                         exactCenterSpacingPixels_.value()};
  // Only the cells with pixels of the result need their grid points and
  // check pixels.
  qlm::vector<size_t> usedCells = grid.usedCells(positions, allocator);
  qlm::vector<size_t> gridPoints = grid.gridPointsOf(usedCells, allocator);
  // With few pixels, converting them all is cheaper.
  if (gridPoints.size() + usedCells.size() >= positions.size()) {
    return exactCenters(window, positions, allocator);
  }

  // Convert the grid points and the check pixels of the used cells exactly, in
  // one call. The check pixels are used to check the interpolation in each
  // cell.
  qlm::vector<size_t> exactPositions{allocator};
  exactPositions.reserve(gridPoints.size() + usedCells.size());
  for (size_t gridPoint : gridPoints) {
    exactPositions.push_back(grid.gridPointPosition(gridPoint));
  }
  for (size_t cell : usedCells) {
    exactPositions.push_back(grid.checkPixelPosition(cell));
  }
  qlm::vector<GeoPoint> exact = exactCenters(window, exactPositions, allocator);
  // The result has the grid points first, then the check pixels, each in the
  // order of `gridPoints` and `usedCells`.
  ql::span<const GeoPoint> exactGridPointCenters =
      ql::span<const GeoPoint>{exact}.first(gridPoints.size());
  ql::span<const GeoPoint> exactCheckPixelCenters =
      ql::span<const GeoPoint>{exact}.subspan(gridPoints.size());

  // The exact centers of the grid points by their number. Only those of the
  // used cells are set.
  qlm::vector<GeoPoint> gridPointCenters(grid.numGridPoints(), GeoPoint{0, 0},
                                         allocator);
  for (size_t index = 0; index < gridPoints.size(); ++index) {
    gridPointCenters[gridPoints[index]] = exactGridPointCenters[index];
  }

  // Whether the interpolation is accurate enough in each used cell, judged by
  // its check pixel. The pixels of the other cells are converted exactly.
  qlm::vector<uint8_t> isAccurate(grid.numCells(), 0, allocator);
  for (size_t index = 0; index < usedCells.size(); ++index) {
    size_t cell = usedCells[index];
    GeoPoint interpolated = grid.interpolateCenter(
        grid.checkPixelPosition(cell), cell, gridPointCenters);
    const GeoPoint& exactCenter = exactCheckPixelCenters[index];
    double error = std::abs(interpolated.getLat() - exactCenter.getLat()) +
                   std::abs(interpolated.getLng() - exactCenter.getLng());
    isAccurate[cell] = error <= MAX_CENTER_ERROR_DEGREES;
    statistics_.numCellsTooInaccurate_ += !isAccurate[cell];
  }

  // The centers of the pixels at `positions`. Those in inaccurate cells fall
  // back to an exact conversion below.
  qlm::vector<GeoPoint> centers(positions.size(), GeoPoint{0, 0}, allocator);
  // The pixels in inaccurate cells, as indices into `positions`.
  qlm::vector<size_t> fallbackIndices{allocator};
  for (size_t index = 0; index < positions.size(); ++index) {
    size_t cell = grid.cellOf(positions[index]);
    if (isAccurate[cell]) {
      centers[index] =
          grid.interpolateCenter(positions[index], cell, gridPointCenters);
    } else {
      fallbackIndices.push_back(index);
    }
  }
  statistics_.numCentersInterpolated_ +=
      positions.size() - fallbackIndices.size();

  // Convert the pixels of inaccurate cells exactly, all in one call.
  if (!fallbackIndices.empty()) {
    qlm::vector<size_t> fallbackPositions{allocator};
    fallbackPositions.reserve(fallbackIndices.size());
    for (size_t index : fallbackIndices) {
      fallbackPositions.push_back(positions[index]);
    }
    qlm::vector<GeoPoint> fallbackCenters =
        exactCenters(window, fallbackPositions, allocator);
    for (size_t entry = 0; entry < fallbackIndices.size(); ++entry) {
      centers[fallbackIndices[entry]] = fallbackCenters[entry];
    }
  }
  return centers;
}

// _____________________________________________________________________________
std::optional<RasterFile::Impl::PixelWindow> RasterFile::Impl::pixelWindow(
    const OGREnvelope& envelope) {
  // The window must contain all four corners. In a rotated grid, any corner
  // can have the smallest or largest column or row.
  std::array<double, 4> cornersX{envelope.MinX, envelope.MinX, envelope.MaxX,
                                 envelope.MaxX};
  std::array<double, 4> cornersY{envelope.MinY, envelope.MaxY, envelope.MinY,
                                 envelope.MaxY};
  std::array<double, 4> columns{};
  std::array<double, 4> rows{};
  for (size_t i = 0; i < 4; ++i) {
    GDALApplyGeoTransform(rasterToPixel_.data(), cornersX[i], cornersY[i],
                          &columns[i], &rows[i]);
  }
  double minColumn = columns[0];
  double maxColumn = columns[0];
  double minRow = rows[0];
  double maxRow = rows[0];
  for (size_t i = 1; i < 4; ++i) {
    minColumn = std::fmin(minColumn, columns[i]);
    maxColumn = std::fmax(maxColumn, columns[i]);
    minRow = std::fmin(minRow, rows[i]);
    maxRow = std::fmax(maxRow, rows[i]);
  }

  // `fmin` and `fmax` ignore NaN, so it has to be checked here.
  if (std::isnan(minColumn) || std::isnan(maxColumn) || std::isnan(minRow) ||
      std::isnan(maxRow)) {
    return std::nullopt;
  }

  // Widen to whole pixels, then clip to the grid. The end is one past the
  // pixel that contains the maximum, also if it lies exactly on a border.
  double columnStart = std::fmax(std::floor(minColumn), 0.0);
  double columnEnd = std::fmin(std::floor(maxColumn) + 1, width_);
  double rowStart = std::fmax(std::floor(minRow), 0.0);
  double rowEnd = std::fmin(std::floor(maxRow) + 1, height_);
  if (columnStart >= columnEnd || rowStart >= rowEnd) {
    return std::nullopt;
  }
  return PixelWindow{static_cast<int>(columnStart), static_cast<int>(rowStart),
                     static_cast<int>(columnEnd - columnStart),
                     static_cast<int>(rowEnd - rowStart)};
}

// _____________________________________________________________________________
qlm::vector<uint8_t> RasterFile::Impl::rasterizeMask(
    OGRGeometry& geometry, const PixelWindow& window,
    const qlm::Allocator<char>& allocator) {
  // An image in memory that covers exactly the window, all pixels 0.
  GDALDriver* memDriver = GetGDALDriverManager()->GetDriverByName("MEM");
  GDALDatasetUniquePtr mask{memDriver->Create("", window.width_, window.height_,
                                              /*nBands=*/1, GDT_Byte,
                                              /*papszOptions=*/nullptr)};
  AD_CORRECTNESS_CHECK(mask != nullptr);

  // Our geotransform, but with its origin at the top-left pixel of the
  // window. This places the geometry on the right pixels of the mask.
  std::array<double, 6> windowToRaster = pixelToRaster_;
  GDALApplyGeoTransform(pixelToRaster_.data(), window.column_, window.row_,
                        &windowToRaster[0], &windowToRaster[3]);
  GDALSetGeoTransform(GDALDataset::ToHandle(mask.get()), windowToRaster.data());

  // Write 1 into every pixel that belongs to `geometry`.
  int bandNumber = 1;
  OGRGeometryH geometryHandle = OGRGeometry::ToHandle(&geometry);
  double burnValue = 1.0;
  AD_CORRECTNESS_CHECK(
      GDALRasterizeGeometries(
          GDALDataset::ToHandle(mask.get()), /*nBandCount=*/1, &bandNumber,
          /*nGeomCount=*/1, &geometryHandle, /*pfnTransformer=*/nullptr,
          /*pTransformArg=*/nullptr, &burnValue, /*papszOptions=*/nullptr,
          /*pfnProgress=*/nullptr, /*pProgressArg=*/nullptr) == CE_None);

  qlm::vector<uint8_t> belongsToGeometry(
      static_cast<size_t>(window.width_) * window.height_, allocator);
  AD_CORRECTNESS_CHECK(mask->GetRasterBand(1)->RasterIO(
                           GF_Read, 0, 0, window.width_, window.height_,
                           belongsToGeometry.data(), window.width_,
                           window.height_, GDT_Byte, /*nPixelSpace=*/0,
                           /*nLineSpace=*/0) == CE_None);
  return belongsToGeometry;
}

// _____________________________________________________________________________
PixelTable RasterFile::Impl::lookupOgrGeometry(
    std::unique_ptr<OGRGeometry> geometry, const LookupOptions& options,
    const qlm::Allocator<char>& allocator) {
  // Short names for the options, which the steps below use often.
  ql::span<const int> bands = options.bands_;
  const std::optional<double>& radius = options.radius_;
  checkBands(bands, options.allowedValuesPerBand_);
  ++statistics_.numShapeLookups_;
  auto noPixels = [&]() { return PixelTable(bands.size(), allocator); };
  // Each step adds the time since the end of the previous step to its total.
  ad_utility::Timer timer{ad_utility::Timer::Started};
  auto addTimeTo = [&timer](ad_utility::Timer::Duration& total) {
    total += timer.value();
    timer.start();
  };

  // An edge that is straight in CRS84 is curved in the CRS of the file. Extra
  // vertices let the transformed edge follow that curve.
  geometry->segmentize(MAX_SEGMENT_LENGTH_DEGREES);
  if (geometry->transform(crs84ToRaster_.get()) != OGRERR_NONE) {
    return noPixels();
  }
  // Record the time to convert the geometry to the CRS of the file.
  addTimeTo(statistics_.timeProjectingGeometries_);
  // Widen in the CRS of the file, where distances are in its own unit, not in
  // degrees.
  if (radius.has_value()) {
    if (!metresPerUnit_.has_value()) {
      throw std::runtime_error(absl::StrCat(
          "The parameter `<radius>` needs a raster in a projected CRS (for "
          "example in metres), but the CRS of this raster is \"",
          dataset_->GetSpatialRef()->GetName(), "\""));
    }
    // `Buffer` returns a new geometry, which `geometry` now owns.
    geometry.reset(geometry->Buffer(radius.value() / metresPerUnit_.value(),
                                    BUFFER_SEGMENTS_PER_QUARTER_CIRCLE));
    // Record the time to grow the geometry by the radius.
    addTimeTo(statistics_.timeGrowingGeometries_);
    if (!geometry) {
      return noPixels();
    }
  }
  OGREnvelope envelope;
  geometry->getEnvelope(&envelope);
  std::optional<PixelWindow> window = pixelWindow(envelope);
  // Record the time to find the rectangle of pixels around the geometry, as
  // part of projecting.
  addTimeTo(statistics_.timeProjectingGeometries_);
  if (!window.has_value()) {
    return noPixels();
  }
  statistics_.numWindowPixels_ +=
      static_cast<size_t>(window->width_) * window->height_;
  qlm::vector<uint8_t> belongsToGeometry =
      rasterizeMask(*geometry, window.value(), allocator);
  // Record the time to mark which pixels of the rectangle lie inside the
  // geometry.
  addTimeTo(statistics_.timeDrawingMasks_);

  // The values of all pixels of the window, one entry per entry of `bands`.
  std::vector<std::variant<qlm::vector<int64_t>, qlm::vector<double>>>
      windowValuesPerBand;
  windowValuesPerBand.reserve(bands.size());
  for (int band : bands) {
    windowValuesPerBand.push_back(
        bands_[band - 1].readWindow(window.value(), allocator));
  }
  // Record the time to read the values of all pixels of the rectangle.
  addTimeTo(statistics_.timeReadingPixels_);

  size_t windowSize = belongsToGeometry.size();
  // Pass 1: mark the pixels inside the geometry that have data in at least one
  // band. Each band is visited once, so the type of its values is fixed inside
  // the loop.
  qlm::vector<uint8_t> hasData(windowSize, 0, allocator);
  for (size_t bandIndex = 0; bandIndex < bands.size(); ++bandIndex) {
    const Band& band = bands_[bands[bandIndex] - 1];
    std::visit(
        [&](const auto& windowValues) {
          for (size_t index = 0; index < windowSize; ++index) {
            // A pixel that an earlier band already marked is not checked
            // again.
            if (!hasData[index] && belongsToGeometry[index] &&
                !band.isNoData(windowValues[index])) {
              hasData[index] = 1;
            }
          }
        },
        windowValuesPerBand[bandIndex]);
  }
  // Pass 1b: unmark the pixels where a band with a condition is NoData or has
  // a value that is not allowed (see `LookupOptions::allowedValuesPerBand_`).
  const auto& allowedValuesPerBand = options.allowedValuesPerBand_;
  for (size_t bandIndex = 0; bandIndex < allowedValuesPerBand.size();
       ++bandIndex) {
    if (!allowedValuesPerBand[bandIndex].has_value()) {
      continue;
    }
    const AllowedValues& allowedValues =
        allowedValuesPerBand[bandIndex].value();
    const Band& band = bands_[bands[bandIndex] - 1];
    std::visit(
        [&](const auto& windowValues) {
          for (size_t index = 0; index < windowSize; ++index) {
            if (hasData[index] &&
                !isAllowed(allowedValues, band.isNoData(windowValues[index]),
                           static_cast<double>(windowValues[index]))) {
              hasData[index] = 0;
            }
          }
        },
        windowValuesPerBand[bandIndex]);
  }
  // The positions in the window of the pixels of the result, row by row.
  qlm::vector<size_t> resultIndices{allocator};
  size_t numPixelsInsideGeometry = 0;
  for (size_t index = 0; index < windowSize; ++index) {
    if (belongsToGeometry[index]) {
      ++numPixelsInsideGeometry;
    }
    if (hasData[index]) {
      resultIndices.push_back(index);
    }
  }

  // Pass 2: copy the values and NoData flags of the pixels of the result, one
  // band at a time.
  std::vector<BandValues> valuesPerBand;
  valuesPerBand.reserve(bands.size());
  for (size_t bandIndex = 0; bandIndex < bands.size(); ++bandIndex) {
    const Band& band = bands_[bands[bandIndex] - 1];
    valuesPerBand.push_back(std::visit(
        [&](const auto& windowValues) {
          // `int64_t` or `double`, the same type as the values of the window.
          using ValueType =
              typename std::decay_t<decltype(windowValues)>::value_type;
          qlm::vector<ValueType> values{allocator};
          qlm::vector<uint8_t> isNoData{allocator};
          values.reserve(resultIndices.size());
          isNoData.reserve(resultIndices.size());
          for (size_t index : resultIndices) {
            values.push_back(windowValues[index]);
            isNoData.push_back(band.isNoData(windowValues[index]));
          }
          return BandValues{std::move(values), std::move(isNoData)};
        },
        windowValuesPerBand[bandIndex]));
  }

  statistics_.numPixelsInsideGeometry_ += numPixelsInsideGeometry;
  // Record the time to collect the values of the pixels inside the geometry.
  addTimeTo(statistics_.timeCollectingPixels_);

  // The centers of the pixels of the result, only if the lookup asked for
  // them.
  qlm::vector<GeoPoint> centers{allocator};
  if (options.wantCenters_) {
    // With a spacing and if the lookup allows it, only some centers are
    // converted exactly.
    bool approximate = exactCenterSpacingPixels_.has_value() &&
                       options.centerAccuracy_ == CenterAccuracy::APPROXIMATE;
    centers = approximate
                  ? approximateCenters(window.value(), resultIndices, allocator)
                  : exactCenters(window.value(), resultIndices, allocator);
  }
  // Record the time to convert the centers to longitude and latitude.
  addTimeTo(statistics_.timeConvertingCenters_);
  return PixelTable{resultIndices.size(), std::move(centers),
                    std::move(valuesPerBand)};
}

// _____________________________________________________________________________
RasterFile::RasterFile(const std::string& path)
    : impl_{std::make_unique<Impl>(path)} {}

// The following are defined here and not in the header, because they need the
// complete type `Impl`.
RasterFile::~RasterFile() = default;
RasterFile::RasterFile(RasterFile&&) noexcept = default;
RasterFile& RasterFile::operator=(RasterFile&&) noexcept = default;

// _____________________________________________________________________________
int RasterFile::numBands() const {
  return static_cast<int>(impl_->bands_.size());
}

// _____________________________________________________________________________
const LookupStatistics& RasterFile::statistics() const {
  return impl_->statistics_;
}

// _____________________________________________________________________________
PixelTable RasterFile::lookupPoint(const GeoPoint& point,
                                   const LookupOptions& options,
                                   const qlm::Allocator<char>& allocator) {
  // With a radius, the point is widened to a circle and looked up as a shape.
  if (options.radius_.has_value()) {
    return impl_->lookupOgrGeometry(
        std::make_unique<OGRPoint>(point.getLng(), point.getLat()), options,
        allocator);
  }
  ql::span<const int> bands = options.bands_;
  Impl& impl = *impl_;
  impl.checkBands(bands, options.allowedValuesPerBand_);
  ++impl.statistics_.numPointLookups_;
  // Record the time of the whole lookup at whichever `return` it ends.
  ad_utility::Timer timer{ad_utility::Timer::Started};
  absl::Cleanup recordTime{
      [&]() { impl.statistics_.timePointLookups_ += timer.value(); }};
  auto noPixels = [&]() { return PixelTable(bands.size(), allocator); };

  double x = point.getLng();
  double y = point.getLat();
  if (!impl.crs84ToRaster_->Transform(1, &x, &y)) {
    return noPixels();
  }

  double column = 0.0;
  double row = 0.0;
  GDALApplyGeoTransform(impl.rasterToPixel_.data(), x, y, &column, &row);
  // Use `floor` and not a cast to `int`. A cast turns -0.5 into 0, which would
  // accept a point just outside the grid.
  column = std::floor(column);
  row = std::floor(row);
  // Written as "inside" so that NaN counts as outside.
  if (!(0 <= column && column < impl.width_ && 0 <= row &&
        row < impl.height_)) {
    return noPixels();
  }
  int pixelColumn = static_cast<int>(column);
  int pixelRow = static_cast<int>(row);

  // The value of the pixel in each band, as a column with one entry.
  std::vector<BandValues> valuesPerBand;
  valuesPerBand.reserve(bands.size());
  for (int band : bands) {
    const Impl::Band& bandInfo = impl.bands_[band - 1];
    PixelValue value = bandInfo.readPixel(pixelColumn, pixelRow);
    valuesPerBand.push_back(std::visit(
        [&](auto pixelValue) {
          using ValueType = decltype(pixelValue);
          uint8_t noDataFlag = bandInfo.isNoData(pixelValue);
          return BandValues{qlm::vector<ValueType>({pixelValue}, allocator),
                            qlm::vector<uint8_t>({noDataFlag}, allocator)};
        },
        value));
  }
  // A pixel that is NoData in all bands is left out.
  if (ql::ranges::all_of(valuesPerBand, [](const BandValues& values) {
        return values.isNoData_[0] == 1;
      })) {
    return noPixels();
  }
  // The pixel is also left out if a band with a condition is NoData or has a
  // value that is not allowed (see `LookupOptions::allowedValuesPerBand_`).
  const auto& allowedValuesPerBand = options.allowedValuesPerBand_;
  for (size_t bandIndex = 0; bandIndex < allowedValuesPerBand.size();
       ++bandIndex) {
    if (!allowedValuesPerBand[bandIndex].has_value()) {
      continue;
    }
    const BandValues& values = valuesPerBand[bandIndex];
    bool isAllowedValue = std::visit(
        [&](const auto& bandValues) {
          return isAllowed(allowedValuesPerBand[bandIndex].value(),
                           values.isNoData_[0] == 1,
                           static_cast<double>(bandValues[0]));
        },
        values.values_);
    if (!isAllowedValue) {
      return noPixels();
    }
  }

  // A table with one row, with its center only if the lookup asked for it.
  qlm::vector<GeoPoint> centers{allocator};
  if (options.wantCenters_) {
    centers.push_back(impl.pixelCenter(pixelColumn, pixelRow));
  }
  return PixelTable{1, std::move(centers), std::move(valuesPerBand)};
}

// _____________________________________________________________________________
PixelTable RasterFile::lookupGeometry(std::string_view wktLiteral,
                                      const LookupOptions& options,
                                      const qlm::Allocator<char>& allocator) {
  ad_utility::Timer timer{ad_utility::Timer::Started};
  std::optional<ad_utility::detail::ParsedWkt> geometry =
      ad_utility::detail::parseWkt(wktLiteral).parsedWkt_;
  if (!geometry.has_value()) {
    return PixelTable(options.bands_.size(), allocator);
  }

  return std::visit(
      [this, &options, &allocator, &timer](const auto& parsed) -> PixelTable {
        using T = std::decay_t<decltype(parsed)>;
        // A point without a radius is one pixel, read directly.
        if constexpr (std::is_same_v<T, ::util::geo::DPoint>) {
          if (!options.radius_.has_value()) {
            std::optional<GeoPoint> point;
            try {
              point = ad_utility::detail::utilPointToGeoPoint(parsed);
            } catch (const CoordinateOutOfRangeException&) {
              return PixelTable(options.bands_.size(), allocator);
            }
            return lookupPoint(point.value(), options, allocator);
          }
        }
        // Lines, polygons, their multi types and collections, and every
        // geometry widened by a radius, each by the rule of `rasterizeMask`.
        std::unique_ptr<OGRGeometry> ogrGeometry = ToOgrGeometry{}(parsed);
        impl_->statistics_.timeParsingGeometries_ += timer.value();
        return impl_->lookupOgrGeometry(std::move(ogrGeometry), options,
                                        allocator);
      },
      geometry.value());
}

// _____________________________________________________________________________
std::string rasterFilePath(std::string_view datasetName) {
  // The folder is scanned only on the first call. A `std::map` keeps the names
  // sorted for the error message.
  static const std::map<std::string, std::string> pathsByName = [] {
    std::map<std::string, std::string> result;
    // Without the folder there are no rasters. Throwing here instead would
    // repeat the initialization (and the exception) on every call.
    if (!ql::filesystem::exists(QLEVER_RASTER_DIR)) {
      return result;
    }
    for (const auto& entry : ql::directoryRange(QLEVER_RASTER_DIR)) {
      const ql::filesystem::path& path = entry.path();
      if (path.extension() == ".tif") {
        result[path.stem().string()] = path.string();
      }
    }
    return result;
  }();

  // The returned path always comes from the folder, never from `datasetName`,
  // so a name like "../secret" cannot reach a file outside the folder.
  auto match = pathsByName.find(std::string{datasetName});
  if (match != pathsByName.end()) {
    return match->second;
  }
  if (pathsByName.empty()) {
    throw std::runtime_error(absl::StrCat(
        "Unknown raster \"", datasetName,
        "\": no raster files are available (the \"rasters\" folder of the "
        "QLever source tree is missing or has no .tif files)"));
  }
  throw std::runtime_error(
      absl::StrCat("Unknown raster \"", datasetName, "\", available: ",
                   absl::StrJoin(pathsByName, ", ",
                                 [](std::string* out, const auto& nameAndPath) {
                                   out->append(nameAndPath.first);
                                 })));
}

}  // namespace qlever::raster
