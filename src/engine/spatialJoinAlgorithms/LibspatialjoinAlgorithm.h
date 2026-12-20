// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2025 Jonathan Zeller github@Jonathan24680, UFR
// 2024 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2025        Patrick Brosi <brosi@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_LIBSPATIALJOINALGORITHM_H
#define QLEVER_SRC_ENGINE_LIBSPATIALJOINALGORITHM_H

#include <spatialjoin/GeometryCache.h>
#include <spatialjoin/GeometryStore.h>
#include <spatialjoin/SweepEventList.h>
#include <util/geo/Geo.h>

#include <array>
#include <string>

#include "engine/SpatialJoinParser.h"
#include "engine/spatialJoinAlgorithms/SpatialJoinAlgorithmBase.h"
#include "index/Index.h"
#include "util/memorySize/MemorySize.h"

// Spatial join for all `SpatialJoinType`s (`INTERSECTS`, `CONTAINS`, `WITHIN`,
// `WITHIN_DIST`, `DE9IM`, ...) and all geometry types, backed by the
// `libspatialjoin` sweepline algorithm.
class LibspatialjoinAlgorithm : public SpatialJoinAlgorithmBase {
 public:
  // In addition to the parameters shared by all algorithms, this is the only
  // algorithm that also needs the bounding-box prefilter columns (used for
  // prefiltering geometries before parsing, see `parse`).
  LibspatialjoinAlgorithm(QueryExecutionContext* qec,
                          PreparedSpatialJoinParams params,
                          SpatialJoinConfiguration config,
                          std::optional<SpatialJoin*> spatialJoin,
                          SpatialJoinPrecomputedColumns precomputedColsLeft,
                          SpatialJoinPrecomputedColumns precomputedColsRight)
      : SpatialJoinAlgorithmBase(qec, std::move(params), std::move(config),
                                 spatialJoin),
        precomputedColsLeft_{std::move(precomputedColsLeft)},
        precomputedColsRight_{std::move(precomputedColsRight)} {}

  Result run() override;

  // Parse the WKT geometries from the given `column` in `idTable` into the
  // `store_` of the `target` and add them to its `events_` (the
  // `sj::SweepEventList` of one side of the spatial join), using up to
  // `numThreads` threads. Return the bounding box of all added geometries and
  // the counters described in `ParseMetadata`. This function is only `public`
  // for testing purposes and should otherwise not be used outside of this
  // class.
  //
  // A geometry from the persisted store of the index (if the `target` has a
  // `persistedStoreId_`) is added to the `events_` without parsing, once for
  // all of its rows.
  //
  // NOTE 1: If a `prefilterBox` is given, geometries whose precomputed
  // bounding box (from the `GeoVocabulary` or the bounding box columns) does
  // not intersect it are neither parsed nor added, unless the box is too large
  // (see `maxAreaPrefilterBox`). The same holds for `GeoPoint`s and geometries
  // from the persisted store outside of it, regardless of the size of the box.
  // All other geometries are parsed (see the filter box of `store_` in
  // `run()`).
  //
  // NOTE 2: For a proximity search, the bounding box of each geometry is
  // padded by half the distance (see `sj::GeometryStore::add`).
  //
  // NOTE 3: If additionally `requireContainment` is set, only geometries whose
  // precomputed bounding box lies inside `prefilterBox` are parsed (see
  // `prefilterGeoByBoundingBox`).
  struct ParseInput {
    const IdTableView<0>* idTable_;
    ColumnIndex geomsCol_;
    SpatialJoinPrecomputedColumns precomputedCols_;
  };
  struct ParseMetadata {
    // Aggregated bounding box of all parsed geometries
    util::geo::I32Box aggBoundingBox_;
    // Number of geometries that were actually parsed excluding prefiltered ones
    size_t numGeomsParsed_;
    // Number of geometries dropped by prefilter
    size_t numGeomsDropped_;
    // Subset of the dropped geometries that were dropped by the geo cell test
    // on their `ValueId` alone (see `GeoRectangleIdPrefilter`)
    size_t numGeomsDroppedByCell_;
    // Number of parsed geometries skipped because they are invalid WKT
    size_t numGeomsInvalid_;
    // Actual number of threads used (might be lower than result of
    // `getNumThreads` for small inputs)
    size_t numThreadsUsed_;
    // The rows whose geometry is from the persisted store, see
    // `WKTParser::collectRowsFromGeometryStore`.
    qlm::vector<ad_utility::detail::parallel_wkt_parser::GeometryStoreRow>
        rowsFromGeometryStore_;
  };
  struct ParseTarget {
    // The temporary store for the parsed geometries and its ID in the
    // `sj::GeometryCache`.
    sj::GeometryStore& store_;
    uint8_t storeId_;
    // The ID of the persisted store of the index in the `sj::GeometryCache`,
    // or `std::nullopt` if it is not used.
    std::optional<uint8_t> persistedStoreId_;
    sj::SweepEventList& events_;
    // For a self-join, the event list of the other side. Each geometry is
    // then added to both event lists, so that the geometries are read, parsed
    // and stored only once.
    sj::SweepEventList* otherEvents_ = nullptr;
  };
  ParseMetadata parse(ParseInput input, ParseTarget target, size_t numThreads,
                      std::optional<util::geo::I32Box> prefilterBox,
                      bool requireContainment = false) const;

  // Prepare a libspatialjoin `SpatialJoinCfg`. The result doesn't have any of
  // its callbacks set yet. Before constructing the `sj::GeometryStore`, the
  // `sj::SweepEventList`s, the `sj::GeometryCache` and the `sj::Sweeper` (each
  // of them keeps a copy of the configuration), you usually want to set
  // `writeRelCb` and `sweepCancellationCb`, and `withinDist` for a proximity
  // search. This function is only `public` for testing purposes and should
  // otherwise not be used outside of this class.
  static sj::SpatialJoinCfg sweeperConfig(
      size_t threads, ad_utility::MemorySize totalAllowedMemory = 8_GB);

  // Flush `store`, sort the two `events` lists (with at most `maxSortMemory`
  // bytes of memory) and replace the duplicate geometries in them by
  // references, as needed after parsing and before the sweep. This function is
  // only `public` for testing purposes and should otherwise not be used outside
  // of this class.
  static void prepareSweep(sj::GeometryStore& store,
                           std::array<sj::SweepEventList, 2>& events,
                           sj::GeometryCache& cache, size_t numThreads,
                           size_t maxSortMemory = sj::DEFAULT_SORT_MEM_S);

  // Check the bounding box (only if available from a `GeoVocabulary`) of a
  // given vocabulary entry against `prefilterLatLngBox`. Returns `true` if
  // the geometry can be discarded just by the bounding box: by default, if
  // the two boxes do not intersect; if `requireContainment` is set, already if
  // the geometry's bounding box does not lie inside `prefilterLatLngBox`. The
  // latter is correct for the join types that require the geometry to be
  // inside a geometry of the other side (`CONTAINS`, `COVERS`, `WITHIN`,
  // `EQUALS`), and it discards the large geometries whose bounding box merely
  // overlaps the prefilter box (a country or ocean polygon of many megabytes
  // that a `sfContains` query with a small polygon would otherwise parse in
  // full). If a `precomputedBoundingBox` is already available (for example
  // from an `IdTable` with dedicated bounding-box columns), it is used instead
  // of looking up the `GeoVocabulary`. Otherwise this should only be called if
  // the index is known to be built on a `GeoVocabulary`. Used by
  // `ad_utility::detail::parallel_wkt_parser::WKTParser` (see
  // `SpatialJoinParser.cpp`), which only ever parses WKT for this algorithm.
  static bool prefilterGeoByBoundingBox(
      const std::optional<::util::geo::DBox>& prefilterLatLngBox,
      const Index& index, VocabIndex vocabIndex,
      const std::optional<ad_utility::BoundingBox>& precomputedBoundingBox,
      bool requireContainment = false);

 private:
  // Directory and filename prefix for the temporary files written by
  // `libspatialjoin` during `run()`.
  struct SweeperTempPath {
    std::string dir_;
    std::string prefix_;
  };

  // Determine `SweeperTempPath` for the index of `qec_`. The directory
  // defaults to the parent directory of the index's on-disk base path, but
  // can be overridden via the `spatial-join-tmp-dir` runtime parameter.
  SweeperTempPath getSweeperTempPath() const;

  // Maximum area of bounding box in square coordinates for prefiltering
  // libspatialjoin input by bounding box. If exceeded, prefiltering is
  // disabled. See `parse`.
  static double maxAreaPrefilterBox();

  // Helper for `parse` to get the bounding box from an `IdTable` if
  // available.
  static std::optional<ad_utility::BoundingBox> getBoundingBoxFromIdTable(
      const IdTableView<0>* idTable,
      const SpatialJoinPrecomputedColumns& precomputedCols, size_t row);

  // Helper for `parse` to get the ID of the geometry in the persisted
  // `sj::GeometryStore` from an `IdTable` if available.
  static std::optional<uint64_t> getGeometryStoreIdFromIdTable(
      const IdTableView<0>* idTable,
      const SpatialJoinPrecomputedColumns& precomputedCols, size_t row);

  // Retrieve the number of threads to be used for `parse` and `run`.
  static size_t getNumThreads();

  // After adding the given amount of rows to the WKT parser, it will be checked
  // if the user has cancelled their query.
  static constexpr size_t wktParserChunkSizeForCancellationCheck = 10'000;

  SpatialJoinPrecomputedColumns precomputedColsLeft_;
  SpatialJoinPrecomputedColumns precomputedColsRight_;
};

#endif  // QLEVER_SRC_ENGINE_LIBSPATIALJOINALGORITHM_H
