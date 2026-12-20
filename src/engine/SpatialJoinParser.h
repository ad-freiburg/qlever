// Copyright 2025 The QLever Authors, in particular:
//
// 2025 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_SPATIALJOINPARSER_H_
#define QLEVER_SRC_ENGINE_SPATIALJOINPARSER_H_

#include <spatialjoin/GeometryStore.h>
#include <spatialjoin/WKTParse.h>
#include <util/geo/Geo.h>
#include <util/log/Log.h>

#include "global/Id.h"
#include "index/Index.h"
#include "rdfTypes/GeoRectangle.h"
#include "util/AllocatorWithLimit.h"
#include "util/ContainersWithAllocator.h"

namespace ad_utility::detail::parallel_wkt_parser {

// The number of geometries per batch passed to a thread.
constexpr inline size_t WKT_PARSER_BATCH_SIZE = 10'000;

// Special parse job using `ValueId` instead of string.
struct SpatialJoinParseJob {
  ValueId valueId;
  size_t line;
  std::string wkt;
  std::optional<BoundingBox> boundingBox;
  std::optional<uint64_t> geometryStoreId;
};

// Compare two `SpatialJoinParseJob` objects. The member attribute `wkt` is used
// only as an internal buffer during processing and is otherwise empty,
// therefore it is not compared here. The `boundingBox` and `geometryStoreId`
// only save lookups in the `GeoVocabulary` and are therefore also not compared
// here.
inline bool operator==(const SpatialJoinParseJob& a,
                       const SpatialJoinParseJob& b) {
  return a.line == b.line && a.valueId == b.valueId;
}

// A row of the input whose geometry is in the persisted `sj::GeometryStore`
// of the index (see `GeoVocabulary`), so it is not parsed again (see
// `WKTParser::collectRowsFromGeometryStore`).
struct GeometryStoreRow {
  // The position of the geometry in the geo vocabulary, which identifies it
  // in the results of `libspatialjoin` (see `GeoVocabulary::geometryStoreGid`).
  uint64_t position_;
  size_t row_;
  // The ID of the geometry in the store and its (slightly padded) bounding
  // box.
  uint64_t geometryStoreId_;
  ::util::geo::I32Box boundingBox_;
};

// Custom parallel WKT parser, which receives only `ValueId`s instead of
// literals and fetches the corresponding bounding boxes and literals from the
// vocabulary on the fly (and in parallel). The parsed geometries are added to
// `store`, and `metaCb` is called for each of them (usually the `addCb` of the
// `sj::SweepEventList` of one side of the spatial join).
//
// With `usePersistedGeometries`, the geometries that are in the persisted
// `sj::GeometryStore` of the index are not parsed, but collected (see
// `collectRowsFromGeometryStore`) in memory from the `allocator` (so that they
// count against the memory limit of the query).
class WKTParser : public sj::WKTParserBase<SpatialJoinParseJob> {
 public:
  // If `requireContainment` is set, the prefilter discards every geometry
  // whose bounding box does not lie inside `prefilterLatLngBox` (see
  // `LibspatialjoinAlgorithm::prefilterGeoByBoundingBox`).
  WKTParser(sj::GeometryStore* store, sj::PreparedGeomMetaCb metaCb,
            size_t numThreads, bool usePrefiltering,
            const std::optional<::util::geo::DBox>& prefilterLatLngBox,
            bool requireContainment, const Index& index,
            bool usePersistedGeometries = false,
            qlm::Allocator<GeometryStoreRow> allocator =
                ad_utility::makeUnlimitedAllocator<GeometryStoreRow>());

  // Stop the worker threads if the parsing ends without `done()`, for example
  // because the query was cancelled.
  //
  // NOTE: `WKTParserBase` has no destructor that stops the threads (the
  // `sj::WKTParser` of `libspatialjoin` does it in its own destructor, but this
  // class does not derive from it). Without this one, a joinable thread would
  // be destroyed, which terminates the program.
  ~WKTParser();

  // If a worker thread has failed, wait for all worker threads to finish and
  // rethrow its exception (see `done()`). Otherwise, do nothing.
  void throwIfWorkerFailed();

  // Enqueue a new row from the input table (given the `ValueId` of the
  // geometry: `GeoPoint` or `VocabIndex` or `LocalVocabIndex` and the
  // `rowIndex` in the input table). If available as part of the `IdTable`,
  // this function accepts a precomputed bounding box for prefiltering and the
  // ID of the geometry in the persisted `sj::GeometryStore`.
  void addValueIdToQueue(
      ValueId valueId, size_t rowIndex, std::optional<BoundingBox> boundingBox,
      std::optional<uint64_t> geometryStoreId = std::nullopt);

  // The rows whose geometry is in the persisted store (see
  // `usePersistedGeometries`), sorted by the position of the geometry and
  // then by row. Only valid after `done()`, and only once.
  qlm::vector<GeometryStoreRow> collectRowsFromGeometryStore();

  // Accumulate the counters across all threads. They count the number of
  // geometries skipped by bounding box prefilter and the number of parsed (that
  // is, not skipped) geometries respectively.
  size_t getPrefilterCounter();
  size_t getParseCounter();
  // The number of parsed geometries that were skipped as invalid WKT is given
  // by `getNumInvalid` of the base class.

  // The number of geometries skipped by the geo cell test on their `ValueId`
  // alone (a subset of `getPrefilterCounter`, see `GeoRectangleIdPrefilter`).
  size_t getCellPrefilterCounter();

 protected:
  void processQueue(size_t t) override;

 private:
  // The `GeometryStoreRow` of a job with a `VocabIndex`, or `std::nullopt` if
  // its geometry is not in the persisted store (or that is not used). If the
  // job has a precomputed bounding box and geometry store ID, the
  // `GeometryInfo` is not read from the `GeoVocabulary`.
  std::optional<GeometryStoreRow> geometryStoreRow(
      const SpatialJoinParseJob& job) const;

  // Whether a geometry from the persisted store with the given padded
  // `boundingBox` can be skipped because of the `_prefilterLatLngBox` (which
  // must have a value): if it does not intersect that box, or, with
  // `_requireContainment`, if it does not lie inside it.
  bool storedBoundingBoxCanBeSkipped(
      const ::util::geo::I32Box& boundingBox) const;

  // Members are named `_member`, not `member_` for consistency with the base
  // class from `libspatialjoin`.

  // The vectors `_numSkipped` and `_numParsed` hold the number of geometries
  // that were skipped by prefilter or actually parsed for each of the threads.
  // `_numSkippedByCell` counts the subset of the skipped geometries that were
  // already skipped by the geo cell test on their `ValueId` (without reading
  // their bounding box).
  std::vector<size_t> _numSkipped;
  std::vector<size_t> _numSkippedByCell;
  std::vector<size_t> _numParsed;

  // Prefilter on the geo cell bits of `ValueId`s; only set if the vocabulary
  // was built with a geo cell grid and we have a prefilter box.
  std::optional<GeoRectangleIdPrefilter> _geoCellPrefilter;

  // See `collectRowsFromGeometryStore`, per thread.
  bool _usePersistedGeometries;
  qlm::Allocator<GeometryStoreRow> _allocator;
  qlm::vector<qlm::vector<GeometryStoreRow>> _rowsFromGeometryStore;

  // Configure prefiltering geometries by bounding box.
  bool _usePrefiltering;
  std::optional<::util::geo::DBox> _prefilterLatLngBox;
  bool _requireContainment;

  // A reference to QLever's index is needed to access precomputed geometry
  // bounding boxes and to resolve `ValueId`s into WKT literals.
  const Index& _index;
};

}  // namespace ad_utility::detail::parallel_wkt_parser

#endif  // QLEVER_SRC_ENGINE_SPATIALJOINPARSER_H_
