// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Tanmay Garg <gargt@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_RASTER_RASTERFILE_H
#define QLEVER_SRC_ENGINE_RASTER_RASTERFILE_H

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "backports/three_way_comparison.h"
#include "global/Id.h"
#include "rdfTypes/GeoPoint.h"
#include "util/ContainersWithAllocator.h"
#include "util/Timer.h"

namespace qlever::raster {

// The values of one band, one per pixel. Where the band is NoData, `isNoData_`
// is 1 and the value has no meaning. The values of an integer band are whole
// numbers, which the result rows store as integers.
struct BandValues {
  bool isInteger_;
  qlm::vector<double> values_;
  qlm::vector<uint8_t> isNoData_;
};

// Return the `Id` of a band value: an integer for an integer band and a
// double for all others. The result rows store this `Id`, and the rules of a
// lookup check the number in it, so both always agree.
inline Id valueToId(double value, bool isInteger) {
  return isInteger ? Id::makeFromInt(static_cast<int64_t>(value))
                   : Id::makeFromDouble(value);
}

// How exactly the centers of the pixels are computed. With `APPROXIMATE`, only
// some centers are converted exactly and the others are computed from them,
// at most `MAX_CENTER_ERROR_DEGREES` (in `RasterFile.cpp`) off. This needs a
// raster in a projected CRS with pixels at most 50 m wide, otherwise every
// center is converted exactly. With `EXACT`, every center is converted
// exactly.
enum class CenterAccuracy { APPROXIMATE, EXACT };

// The accuracy of a lookup that does not set one.
constexpr CenterAccuracy DEFAULT_CENTER_ACCURACY = CenterAccuracy::APPROXIMATE;

// A range of numbers, the building block of `AllowedValues` below. Each end is
// included or not, and an infinite end means that the range has no bound on
// that side.
struct ValueRange {
  double lower_ = -std::numeric_limits<double>::infinity();
  bool includesLower_ = true;
  double upper_ = std::numeric_limits<double>::infinity();
  bool includesUpper_ = true;

  // Return whether `value` lies in the range. NaN lies in no range, just as
  // every comparison with NaN in a FILTER is false.
  bool contains(double value) const {
    bool aboveLower = includesLower_ ? value >= lower_ : value > lower_;
    bool belowUpper = includesUpper_ ? value <= upper_ : value < upper_;
    return aboveLower && belowUpper;
  }

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(ValueRange, lower_, includesLower_,
                                        upper_, includesUpper_)
};

// The values that a band may have: a value is allowed if it lies in at least
// one of the ranges. An empty list allows no value at all. NaN lies in no
// range, so `allowsNaN_` says whether it is allowed. This is true for a negated
// condition like `?x != 0`, because `NaN != 0` is true in SPARQL.
struct AllowedValues {
  std::vector<ValueRange> ranges_;
  bool allowsNaN_ = false;

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(AllowedValues, ranges_, allowsNaN_)
};

// The settings of a lookup, the same for every geometry of a query.
struct LookupOptions {
  // The bands to return, numbered from 1 as in GDAL, in the order of the
  // result columns.
  std::vector<int> bands_;
  // With a radius in metres, the geometry is first widened by that radius.
  std::optional<double> radius_;
  // Whether to return the center of each pixel. Computing the centers is
  // expensive, so a query without `raster:center` skips them.
  bool wantCenters_ = true;
  // How exactly the centers are computed, if they are wanted.
  CenterAccuracy centerAccuracy_ = DEFAULT_CENTER_ACCURACY;
  // The values that the bands may have. A pixel is left out if a band has a
  // value that is not allowed, or NoData. Empty if no band has such a
  // condition, otherwise one entry per entry of `bands_`, which is
  // `std::nullopt` for a band without a condition.
  std::vector<std::optional<AllowedValues>> allowedValuesPerBand_;
};

// Pixels with their values in several bands and, if requested, their centers,
// stored column by column. Entry `i` of every vector belongs to pixel `i`.
// The vectors use the given allocator, so they count towards its memory limit.
struct PixelTable {
  // The number of pixels, which is the length of every column.
  size_t numPixels_ = 0;
  // Empty if the lookup did not ask for centers.
  qlm::vector<GeoPoint> centers_;
  // One entry per requested band, in the order of the request.
  std::vector<BandValues> valuesPerBand_;

  // An empty table for `numBands` bands.
  PixelTable(size_t numBands, const qlm::Allocator<char>& allocator);

  // A table from complete columns. Every band must have `numPixels` values,
  // and `centers` must have `numPixels` entries or none.
  PixelTable(size_t numPixels, qlm::vector<GeoPoint> centers,
             std::vector<BandValues> valuesPerBand);
};

// How much work the lookups of one `RasterFile` did, summed over all lookups.
// The times are measured once per geometry, never once per pixel.
struct LookupStatistics {
  // A point lookup reads one pixel directly, a shape lookup draws a mask
  // first.
  size_t numPointLookups_ = 0;
  size_t numShapeLookups_ = 0;
  // `numWindowPixels_` counts the pixels of all windows that were read, and
  // `numPixelsInsideGeometry_` those of them that lie inside the geometry.
  size_t numWindowPixels_ = 0;
  size_t numPixelsInsideGeometry_ = 0;
  // The work that a FILTER on the band values saved (see
  // `LookupOptions::allowedValuesPerBand_`). A shape is skipped if a band
  // allows no value in its whole window. A pixel is skipped if a band does not
  // allow its value. The pixels of skipped shapes are not counted again.
  size_t numShapesSkippedByFilter_ = 0;
  size_t numPixelsSkippedByFilter_ = 0;
  // The time of all point lookups, each measured as a whole.
  ad_utility::Timer::Duration timePointLookups_{};
  // Each time is the sum of one step of the shape lookups over all lookups.
  ad_utility::Timer::Duration timeParsingGeometries_{};
  ad_utility::Timer::Duration timeProjectingGeometries_{};
  ad_utility::Timer::Duration timeGrowingGeometries_{};
  ad_utility::Timer::Duration timeDrawingMasks_{};
  ad_utility::Timer::Duration timeReadingPixels_{};
  ad_utility::Timer::Duration timeCollectingPixels_{};
  ad_utility::Timer::Duration timeConvertingCenters_{};
  // How the centers were found: converted exactly by PROJ, in how many calls,
  // or interpolated in a cell. A cell is too inaccurate if its check pixel was
  // too far off, so that its pixels were converted exactly after all.
  size_t numCentersConvertedExactly_ = 0;
  size_t numCenterConversionCalls_ = 0;
  size_t numCentersInterpolated_ = 0;
  size_t numCellsTooInaccurate_ = 0;
  // The part of `timeConvertingCenters_` spent converting centers exactly.
  ad_utility::Timer::Duration timeConvertingCentersExactly_{};

  // Add the statistics of `other`, for example of another file in the same
  // query.
  LookupStatistics& operator+=(const LookupStatistics& other) {
    numPointLookups_ += other.numPointLookups_;
    numShapeLookups_ += other.numShapeLookups_;
    numWindowPixels_ += other.numWindowPixels_;
    numPixelsInsideGeometry_ += other.numPixelsInsideGeometry_;
    numShapesSkippedByFilter_ += other.numShapesSkippedByFilter_;
    numPixelsSkippedByFilter_ += other.numPixelsSkippedByFilter_;
    timePointLookups_ += other.timePointLookups_;
    timeParsingGeometries_ += other.timeParsingGeometries_;
    timeProjectingGeometries_ += other.timeProjectingGeometries_;
    timeGrowingGeometries_ += other.timeGrowingGeometries_;
    timeDrawingMasks_ += other.timeDrawingMasks_;
    timeReadingPixels_ += other.timeReadingPixels_;
    timeCollectingPixels_ += other.timeCollectingPixels_;
    timeConvertingCenters_ += other.timeConvertingCenters_;
    numCentersConvertedExactly_ += other.numCentersConvertedExactly_;
    numCenterConversionCalls_ += other.numCenterConversionCalls_;
    numCentersInterpolated_ += other.numCentersInterpolated_;
    numCellsTooInaccurate_ += other.numCellsTooInaccurate_;
    timeConvertingCentersExactly_ += other.timeConvertingCentersExactly_;
    return *this;
  }
};

// A raster file (for example a GeoTIFF), opened for lookups with geometries in
// CRS84 (longitude first, as in WKT). A `RasterFile` must not be used by two
// threads at the same time.
class RasterFile {
 private:
  // Holds the GDAL objects, so that this header does not include GDAL.
  struct Impl;
  std::unique_ptr<Impl> impl_;

 public:
  // Throws if the file cannot be opened, has no CRS, or has a band that is
  // neither integer nor floating point.
  explicit RasterFile(const std::string& path);
  ~RasterFile();
  RasterFile(RasterFile&&) noexcept;
  RasterFile& operator=(RasterFile&&) noexcept;

  // The number of bands. Bands are numbered from 1, as in GDAL.
  int numBands() const;

  // Return the statistics of all lookups since this file was opened.
  const LookupStatistics& statistics() const;

  // All lookups return one column of values per entry of `options.bands_`, in
  // the same order. A pixel is left out if it is NoData in all of these bands.

  // The pixel under `point`, or nothing if the point is outside the grid. With
  // a radius, the pixels with their center inside the circle of that radius
  // around `point`.
  PixelTable lookupPoint(const GeoPoint& point, const LookupOptions& options,
                         const qlm::Allocator<char>& allocator);

  // The pixels under a point, on a line, or with their center inside a polygon
  // of `wktLiteral`, without duplicates. With a radius, the geometry is first
  // widened by that radius.
  PixelTable lookupGeometry(std::string_view wktLiteral,
                            const LookupOptions& options,
                            const qlm::Allocator<char>& allocator);
};

// The path of the raster file for `datasetName`, which is the name of a `.tif`
// file in the `rasters/` folder of the source tree, without `.tif`. Throws if
// there is no such file, so that a query can never choose a path itself. The
// folder is read once, so changes to it need a restart of the server.
std::string rasterFilePath(std::string_view datasetName);

}  // namespace qlever::raster

#endif  // QLEVER_SRC_ENGINE_RASTER_RASTERFILE_H
