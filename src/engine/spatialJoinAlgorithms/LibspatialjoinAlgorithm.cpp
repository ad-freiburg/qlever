// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2025 Jonathan Zeller github@Jonathan24680, UFR
// 2024 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2025        Patrick Brosi <brosi@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/spatialJoinAlgorithms/LibspatialjoinAlgorithm.h"

#include <absl/strings/numbers.h>
#include <spatialjoin/BoxIds.h>
#include <spatialjoin/GeometryCache.h>
#include <spatialjoin/Sweeper.h>

#include <array>
#include <limits>
#include <range/v3/view/unique.hpp>
#include <thread>

#include "backports/filesystem.h"
#include "engine/SpatialJoinParser.h"
#include "global/RuntimeParameters.h"
#include "index/vocabulary/GeoVocabulary.h"
#include "rdfTypes/GeoSparqlHelpers.h"
#include "rdfTypes/GeometryInfoHelpersImpl.h"
#include "util/ChunkedForLoop.h"
#include "util/ContainersWithAllocator.h"
#include "util/Exception.h"
#include "util/Timer.h"

using ad_utility::detail::parallel_wkt_parser::GeometryStoreRow;

namespace {
// The key of a geometry in the results of `libspatialjoin`: the row for a
// geometry that was parsed for this query, or the position in the geo
// vocabulary, marked by the `persistedKeyBit`, for a geometry from the
// persisted store of the index (see `GeometryStoreRow`).
//
// NOTE: A `gid` of neither form gives the `invalidResultKey`, which is checked
// only after the sweep (see `forEachRow`), because an exception on a worker
// thread of `libspatialjoin` would terminate the program.
constexpr uint64_t persistedKeyBit = uint64_t{1} << 63;
constexpr uint64_t invalidResultKey = std::numeric_limits<uint64_t>::max();
uint64_t resultKey(std::string_view gid) {
  if (auto position = positionOfGeometryStoreGid(gid)) {
    return position.value() | persistedKeyBit;
  }
  uint64_t row = 0;
  return absl::SimpleAtoi(gid, &row) ? row : invalidResultKey;
}

// Call `processRow` for each row with the given `resultKey`: the row itself, or
// all the rows of a geometry from the persisted store, which are looked up in
// the `rowsFromGeometryStore` of the side of the key (sorted by position).
template <typename F>
void forEachRow(const qlm::vector<GeometryStoreRow>& rowsFromGeometryStore,
                uint64_t key, const F& processRow) {
  AD_CORRECTNESS_CHECK(key != invalidResultKey);
  if ((key & persistedKeyBit) == 0) {
    processRow(key);
    return;
  }
  uint64_t position = key & ~persistedKeyBit;
  auto [begin, end] = ql::ranges::equal_range(rowsFromGeometryStore, position,
                                              {}, &GeometryStoreRow::position_);
  for (auto it = begin; it != end; ++it) {
    processRow(it->row_);
  }
}

// The number of geometry types for which an `sj::GeometryStore` has a store of
// its own, and the number of caches per store of an `sj::GeometryCache` (see
// their members in `libspatialjoin`).
constexpr size_t NUM_TYPED_STORES = 6;
constexpr size_t NUM_TYPED_CACHES = 7;
}  // namespace

// ____________________________________________________________________________
double LibspatialjoinAlgorithm::maxAreaPrefilterBox() {
  return static_cast<double>(
      getRuntimeParameter<&RuntimeParameters::spatialJoinPrefilterMaxSize_>());
}

// ____________________________________________________________________________
std::optional<ad_utility::BoundingBox>
LibspatialjoinAlgorithm::getBoundingBoxFromIdTable(
    const IdTableView<0>* idTable,
    const SpatialJoinPrecomputedColumns& precomputedCols, size_t row) {
  if (!precomputedCols.boundingBox_.has_value()) {
    return std::nullopt;
  }
  auto [colLowerLeft, colUpperRight] = precomputedCols.boundingBox_.value();
  auto idLowerLeft = idTable->at(row, colLowerLeft);
  auto idUpperRight = idTable->at(row, colUpperRight);
  if (idLowerLeft.getDatatype() != Datatype::GeoPoint ||
      idUpperRight.getDatatype() != Datatype::GeoPoint) {
    return std::nullopt;
  }
  return ad_utility::BoundingBox{idLowerLeft.getGeoPoint(),
                                 idUpperRight.getGeoPoint()};
}

// ____________________________________________________________________________
std::optional<uint64_t> LibspatialjoinAlgorithm::getGeometryStoreIdFromIdTable(
    const IdTableView<0>* idTable,
    const SpatialJoinPrecomputedColumns& precomputedCols, size_t row) {
  if (!precomputedCols.geometryStoreId_.has_value()) {
    return std::nullopt;
  }
  return ad_utility::geometryStoreIdFromValueId(
      idTable->at(row, precomputedCols.geometryStoreId_.value()));
}

// ____________________________________________________________________________
bool LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
    const std::optional<::util::geo::DBox>& prefilterLatLngBox,
    const Index& index, VocabIndex vocabIndex,
    const std::optional<ad_utility::BoundingBox>& precomputedBoundingBox,
    bool requireContainment) {
  if (prefilterLatLngBox.has_value()) {
    auto canBeSkipped = [&prefilterLatLngBox, requireContainment](
                            const ad_utility::BoundingBox& geomBoundingBox) {
      auto geomBox = ad_utility::detail::boundingBoxToUtilBox(geomBoundingBox);
      if (!requireContainment) {
        return !::util::geo::intersects(prefilterLatLngBox.value(), geomBox);
      }
      // The prefilter box went through the integer web mercator projection of
      // `libspatialjoin` and back, so pad it slightly before the containment
      // test. Otherwise a geometry that touches the border of the prefilter
      // box (in particular one equal to the geometry of the other side) could
      // be wrongly discarded.
      static constexpr double padding = 1e-6;
      const auto& box = prefilterLatLngBox.value();
      ::util::geo::DBox paddedBox{{box.getLowerLeft().getX() - padding,
                                   box.getLowerLeft().getY() - padding},
                                  {box.getUpperRight().getX() + padding,
                                   box.getUpperRight().getY() + padding}};
      return !::util::geo::contains(geomBox, paddedBox);
    };

    // Use the `precomputedBoundingBox` for filtering if available.
    if (precomputedBoundingBox.has_value()) {
      return canBeSkipped(precomputedBoundingBox.value());
    }

    // Otherwise, use the `GeoVocabulary` for filtering.
    auto geoInfo = index.getVocab().getGeoInfo(vocabIndex);
    if (geoInfo.has_value()) {
      // We have a bounding box: Check it against the prefilter box.
      return canBeSkipped(geoInfo.value().getBoundingBox());
    } else {
      // Since we know that this function is only called if we have a
      // `GeoVocabulary`, we know that a geometry without precomputed bounding
      // box must be invalid and can thus be skipped.
      return true;
    }
  }
  // If we don't have the required information, we cannot discard the geometry.
  return false;
}

// ____________________________________________________________________________
size_t LibspatialjoinAlgorithm::getNumThreads() {
  size_t maxHwConcurrency = std::thread::hardware_concurrency();
  size_t userPreference =
      getRuntimeParameter<&RuntimeParameters::spatialJoinMaxNumThreads_>();
  if (userPreference == 0 || maxHwConcurrency < userPreference) {
    return maxHwConcurrency;
  }
  return userPreference;
}

// ____________________________________________________________________________
LibspatialjoinAlgorithm::SweeperTempPath
LibspatialjoinAlgorithm::getSweeperTempPath() const {
  auto basePath = ql::filesystem::path(qec_->getIndex().getOnDiskBase());

  std::string dir =
      getRuntimeParameter<&RuntimeParameters::spatialJoinTmpDir_>();
  if (dir.empty()) {
    dir = basePath.parent_path().string();
    // `parent_path()` returns `""` if the parent path is empty, not `"."`.
    if (dir.empty()) {
      dir = ".";
    }
  }

  std::string baseName = ql::pathFilename(basePath).string();

  // The prefix added before each spatialjoin file.
  //
  // NOTE: If `getOnDiskBase()` ends with `/` or is empty, `baseName` is empty
  // and the spatialjoin files end up named `.spatialjoin`. We should consider
  // disallowing empty index base names at the engine boundary.
  std::string prefix = baseName + ".spatialjoin";

  return {std::move(dir), std::move(prefix)};
}

// ____________________________________________________________________________
sj::SpatialJoinCfg LibspatialjoinAlgorithm::sweeperConfig(
    size_t threads, ad_utility::MemorySize totalAllowedMemory) {
  using enum SpatialJoinType::Enum;
  // `libspatialjoin` reports a match for one of these relations by invoking
  // `writeRelCb` (see below) with a `pred` argument equal to the
  // corresponding `sep...` string set below. These strings are otherwise
  // opaque to `libspatialjoin`, so any distinct single byte per relation
  // works; we simply (ab)use the (small) numeric value of the enum, which is
  // not meant to be human-readable.
  auto sep = [](SpatialJoinType type) {
    return std::string{static_cast<char>(type.value())};
  };
  AD_CORRECTNESS_CHECK(threads > 0);

  sj::SpatialJoinCfg cfg;
  cfg.numThreads = threads;
  cfg.numCacheBuckets = 64 * threads;
  // The geometry cache gets half of `totalAllowedMemory` (the other half is
  // used in `run()`), split evenly between its caches. The limits apply to each
  // cache as a whole, over all its buckets. The number of buckets and the
  // maximal number of elements grow with the threads, like the defaults of
  // `libspatialjoin`.
  //
  // NOTE: The limit is at least 1 byte, because `libspatialjoin` treats a
  // limit of 0 as "unlimited". The limit is soft (a geometry that is larger
  // is still cached), so a small limit only makes the cache less effective.
  cfg.geomCacheMaxSize =
      std::max<size_t>(1, totalAllowedMemory.getBytes() / 2 / NUM_TYPED_CACHES);
  cfg.geomCacheMaxNumElements = 10'000 * threads;
  cfg.sepIsect = sep(INTERSECTS);
  cfg.sepContains = sep(CONTAINS);
  cfg.sepCovers = sep(COVERS);
  cfg.sepTouches = sep(TOUCHES);
  cfg.sepEquals = sep(EQUALS);
  cfg.sepOverlaps = sep(OVERLAPS);
  cfg.sepCrosses = sep(CROSSES);
  cfg.useBoxIds = true;
  cfg.useDiagBox = true;
  cfg.noGeometryChecks = false;
  cfg.euclideanDist = false;
  cfg.haversineApprox = false;
  cfg.computeDE9IM = false;
  cfg.de9imFilter = ::util::geo::FANY;
  // This has to be set to a value < 0 to disable the `WITHIN_DIST`
  // calculation in `libspatialjoin`.
  cfg.withinDist = -1;
  cfg.writeRelCb = {};
  cfg.logCb = {};
  cfg.statsCb = {};
  cfg.sweepProgressCb = {};
  cfg.sweepCancellationCb = {};
  return cfg;
}

// ____________________________________________________________________________
void LibspatialjoinAlgorithm::prepareSweep(
    sj::GeometryStore& store, std::array<sj::SweepEventList, 2>& events,
    sj::GeometryCache& cache, size_t numThreads, size_t maxSortMemory) {
  store.flush();
  for (auto& sideEvents : events) {
    sideEvents.finalize(numThreads, maxSortMemory);
    sideEvents.duplicatesToReferences(cache);
  }
}

// ____________________________________________________________________________
LibspatialjoinAlgorithm::ParseMetadata LibspatialjoinAlgorithm::parse(
    ParseInput input, ParseTarget target, size_t numThreads,
    std::optional<util::geo::I32Box> prefilterBox,
    bool requireContainment) const {
  const auto [idTable, column, precomputedCols] = input;

  // Convert prefilter box to lat lng coordinates for comparing against geometry
  // info from vocabulary.
  std::optional<util::geo::DBox> prefilterLatLngBox = std::nullopt;
  if (prefilterBox.has_value()) {
    // The coordinates of the `prefilterBox` are truncated to integers, so the
    // box can end slightly before the geometry that defines its border. Pad
    // it by more than that. Otherwise the prefilter wrongly discards a point
    // on the border (in particular, a point of the larger side that is also
    // the outermost point of the smaller side).
    static constexpr double padding = 1e-6;
    auto box = ad_utility::detail::projectInt32WebMercToDoubleLatLng(
        prefilterBox.value());
    prefilterLatLngBox =
        util::geo::DBox{{box.getLowerLeft().getX() - padding,
                         box.getLowerLeft().getY() - padding},
                        {box.getUpperRight().getX() + padding,
                         box.getUpperRight().getY() + padding}};
  }
  bool usePrefiltering = prefilterLatLngBox.has_value() &&
                         (precomputedCols.boundingBox_.has_value() ||
                          qec_->getIndex().getVocab().isGeoInfoAvailable());

  // If the prefilter box is too large, the prefiltering overhead (cost of
  // retrieving bounding boxes from disk) is likely larger than its performance
  // gain. Therefore prefiltering is disabled in this case.
  if (usePrefiltering &&
      util::geo::area(prefilterLatLngBox.value()) > maxAreaPrefilterBox()) {
    usePrefiltering = false;
    spatialJoin_.value()->runtimeInfo().addDetail(
        "prefilter-disabled-by-bounding-box-area", true);
  }
  if (usePrefiltering && requireContainment) {
    spatialJoin_.value()->runtimeInfo().addDetail(
        "prefilter-requires-containment", true);
  }

  // If the input is smaller than one batch for every thread, reduce the number
  // of threads accordingly to avoid spawning threads that will never be used.
  static constexpr auto batchSize =
      ad_utility::detail::parallel_wkt_parser::WKT_PARSER_BATCH_SIZE;
  static_assert(batchSize > 0);
  size_t requiredBatches = (idTable->size() + batchSize - 1ULL) / batchSize;
  numThreads = std::min(numThreads, requiredBatches);

  // Each parsed geometry is added to the event list of the target, and for a
  // self-join also to the event list of the other side.
  sj::PreparedGeomMetaCb metaCb = target.events_.addCb(target.storeId_);
  if (target.otherEvents_ != nullptr) {
    metaCb = [addToFirst = std::move(metaCb),
              addToOther = target.otherEvents_->addCb(target.storeId_)](
                 size_t thread, const std::string& id,
                 const sj::PreparedGeomMeta& meta) {
      addToFirst(thread, id, meta);
      addToOther(thread, id, meta);
    };
  }

  // Initialize the parser.
  ad_utility::detail::parallel_wkt_parser::WKTParser parser(
      &target.store_, std::move(metaCb), numThreads, usePrefiltering,
      prefilterLatLngBox, requireContainment, qec_->getIndex(),
      target.persistedStoreId_.has_value(), qec_->getAllocator());

  // Iterate over all rows in `idTable` and add the geometries from `column`
  // to the parallel WKT parser. Stop early if the query is cancelled or a
  // worker thread of the parser has failed.
  const auto& geoms = idTable->getColumn(column);
  ad_utility::chunkedForLoop<wktParserChunkSizeForCancellationCheck>(
      0, idTable->size(),
      [&parser, &geoms, &idTable, &precomputedCols](size_t row) {
        parser.addValueIdToQueue(
            geoms[row], row,
            getBoundingBoxFromIdTable(idTable, precomputedCols, row),
            getGeometryStoreIdFromIdTable(idTable, precomputedCols, row));
      },
      [this, &parser]() {
        throwIfCancelled();
        parser.throwIfWorkerFailed();
      });

  // Wait for all parser threads to finish, then return the bounding box of all
  // the geometries parsed so far.
  parser.done();

  // Add each geometry from the persisted store to the events once, also if it
  // occurs in several rows (which are sorted by the position of the geometry).
  auto rowsFromGeometryStore = parser.collectRowsFromGeometryStore();
  auto samePosition = [](const auto& a, const auto& b) {
    return a.position_ == b.position_;
  };
  for (const auto& row :
       rowsFromGeometryStore | ::ranges::views::unique(samePosition)) {
    target.events_.add(row.geometryStoreId_, row.boundingBox_,
                       target.persistedStoreId_.value());
    if (target.otherEvents_ != nullptr) {
      target.otherEvents_->add(row.geometryStoreId_, row.boundingBox_,
                               target.persistedStoreId_.value());
    }
  }

  auto numGeomsDropped = parser.getPrefilterCounter();
  auto numGeomsParsed = idTable->size() - numGeomsDropped;
  return {
      parser.getBoundingBox(),          numGeomsParsed,         numGeomsDropped,
      parser.getCellPrefilterCounter(), parser.getNumInvalid(), numThreads,
      std::move(rowsFromGeometryStore)};
}

// ____________________________________________________________________________
Result LibspatialjoinAlgorithm::run() {
  const auto [idTableLeft, resultLeft, idTableRight, resultRight, leftJoinCol,
              rightJoinCol, leftSelectedCols, rightSelectedCols, numColumns,
              numRowsBeforeBlockPrefilterLeft, numRowsBeforeBlockPrefilterRight,
              timeBlockPrefilter] = params_;
  // Setup.
  IdTable result{numColumns, qec_->getAllocator()};
  size_t NUM_THREADS = getNumThreads();
  // The per-thread result buffers are plain `std::vector`s, so their memory is
  // not counted against the memory limit (the pairs are counted when they are
  // copied into `result` below).
  //
  // NOTE: The buffers are filled by the callbacks below on the worker threads
  // of `libspatialjoin`, which do not forward exceptions, so an allocation that
  // exceeds the memory limit there would terminate the server.
  std::vector<std::vector<std::pair<size_t, size_t>>> results(NUM_THREADS);
  std::vector<std::vector<double>> resultDists(NUM_THREADS);
  AD_CORRECTNESS_CHECK(config_.getJoinType().has_value());
  auto joinTypeVal = config_.getJoinType().value();
  // Within should be replaced by contains on swapped tables. NOTE: The tables
  // in `params_` are already swapped for `WITHIN` (see
  // `SpatialJoin::getSwappedJoinSides`), only the result rows have to be
  // swapped back below.
  auto swapBack = joinTypeVal == SpatialJoinType::WITHIN;
  if (swapBack) {
    joinTypeVal = SpatialJoinType::CONTAINS;
  }

  // For these join types, a geometry of the given side (`true` for the right
  // side, as in `parse`) can only be part of a result if it lies inside a
  // geometry of the other side, so its bounding box has to lie inside the
  // bounding box of the other side. The prefilter for that side may then
  // require containment instead of mere intersection, see
  // `prefilterGeoByBoundingBox`.
  auto sideMustBeContained = [joinTypeVal](bool isRightSide) {
    using enum SpatialJoinType::Enum;
    if (joinTypeVal == CONTAINS || joinTypeVal == COVERS) {
      return isRightSide;
    }
    return joinTypeVal == EQUALS;
  };

  // Configure `libspatialjoin`. Half of the memory that is left is used for
  // the geometry cache (see `sweeperConfig`), split between the caches of its
  // stores (the store for this query and possibly the persisted store of the
  // index, see below). The other half is split evenly between the geometries
  // that the store keeps in memory, the write buffers of the two event lists
  // and the sort of the event lists (each at most the default of
  // `libspatialjoin`).
  //
  // NOTE: `libspatialjoin` allocates this memory itself, so it is not counted
  // against the memory limit. It is only derived from it.
  auto memoryLeft = qec_->getAllocator().amountMemoryLeft();
  auto persistedStorePrefix =
      qec_->getIndex().getVocab().getGeometryStorePrefix();
  size_t numStores = persistedStorePrefix.has_value() ? 2 : 1;
  sj::SpatialJoinCfg sweeperCfg = sweeperConfig(
      NUM_THREADS,
      ad_utility::MemorySize::bytes(memoryLeft.getBytes() / numStores));
  size_t memoryPerPart = memoryLeft.getBytes() / 2 / 3;
  size_t storeMemory =
      std::min(sj::DEFAULT_MAX_MEM_CACHE_S, memoryPerPart / NUM_TYPED_STORES);
  size_t eventBufferSize = std::min(sj::DEFAULT_BUFFER_S, memoryPerPart / 2);
  size_t sortMemory = std::min(sj::DEFAULT_SORT_MEM_S, memoryPerPart);
  if (joinTypeVal == SpatialJoinType::WITHIN_DIST) {
    AD_CORRECTNESS_CHECK(maxDist_.has_value());
    sweeperCfg.withinDist = maxDist_.value();
  }
  // For the `DE9IM` join type, let `libspatialjoin` compute the full DE-9IM
  // matrix for every candidate pair and only report those matching the
  // user-provided filter pattern.
  if (joinTypeVal == SpatialJoinType::DE9IM) {
    auto de9imFilter = spatialJoin_.value()->getDe9imFilter();
    AD_CORRECTNESS_CHECK(de9imFilter.has_value());
    sweeperCfg.computeDE9IM = true;
    sweeperCfg.de9imFilter = ::util::geo::DE9IMFilter(de9imFilter->data());
    spatialJoin_.value()->runtimeInfo().addDetail(
        "de9im-filter", sweeperCfg.de9imFilter.toString());
  }
  if (joinTypeVal == SpatialJoinType::WITHIN_DIST) {
    sweeperCfg.writeRelCb = [&results, &resultDists](
                                size_t t, const char* a, size_t aSize,
                                const char* b, size_t bSize, const char* pred,
                                size_t) {
      results[t].push_back({resultKey({a, aSize}), resultKey({b, bSize})});
      resultDists[t].push_back(atof(pred));
    };
  } else if (joinTypeVal == SpatialJoinType::DE9IM) {
    // `libspatialjoin` only invokes this callback for pairs that already
    // matched `sweeperCfg.de9imFilter`.
    sweeperCfg.writeRelCb = [&results](size_t t, const char* a, size_t aSize,
                                       const char* b, size_t bSize, const char*,
                                       size_t) {
      results[t].push_back({resultKey({a, aSize}), resultKey({b, bSize})});
    };
  } else {
    sweeperCfg.writeRelCb = [&results, joinTypeVal](size_t t, const char* a,
                                                    size_t aSize, const char* b,
                                                    size_t bSize,
                                                    const char* pred, size_t) {
      if (pred[0] == static_cast<char>(joinTypeVal.value())) {
        results[t].push_back({resultKey({a, aSize}), resultKey({b, bSize})});
      }
    };
  }
  sweeperCfg.sweepCancellationCb = [this]() { throwIfCancelled(); };

  auto [sweeperTmpPath, sweeperPrefix] = getSweeperTempPath();

  // Both sides share one temporary `GeometryStore`. Each side has its own
  // `SweepEventList`, indexed by `smallerIsRight` below (`0` for the left side,
  // `1` for the right side).
  sj::GeometryStore store{sweeperCfg, sweeperTmpPath, sweeperPrefix, false,
                          storeMemory};
  std::array events{sj::SweepEventList{sweeperCfg, sweeperTmpPath,
                                       sweeperPrefix, eventBufferSize},
                    sj::SweepEventList{sweeperCfg, sweeperTmpPath,
                                       sweeperPrefix, eventBufferSize}};
  sj::GeometryCache cache(sweeperCfg);
  const auto storeId = cache.addStore(&store);

  // The geometries from the persisted store of the index (see `GeoVocabulary`)
  // are not parsed again. The store is opened for this query only, which is
  // cheap (it opens its files for reading) and ties its lifetime to the sweep.
  std::unique_ptr<sj::GeometryStore> persistedStore;
  std::optional<uint8_t> persistedStoreId;
  if (persistedStorePrefix.has_value()) {
    persistedStore = std::make_unique<sj::GeometryStore>(
        sweeperCfg, "", persistedStorePrefix.value());
    persistedStoreId = cache.addStore(persistedStore.get());
  }
  auto parseTarget = [&](bool side) {
    return ParseTarget{store, storeId, persistedStoreId, events[side]};
  };

  // The rows of each side whose geometry is from the persisted store, see
  // `resultKey`.
  std::array rowsFromGeometryStore{
      qlm::vector<GeometryStoreRow>{qec_->getAllocator()},
      qlm::vector<GeometryStoreRow>{qec_->getAllocator()}};
  ad_utility::Timer tParse{ad_utility::Timer::Started};

  // A self-join has the same table and the same column on both sides (the
  // results of two children with the same cache key are one shared table).
  bool isSelfJoin =
      idTableLeft == idTableRight && leftJoinCol == rightJoinCol &&
      precomputedColsLeft_.boundingBox_ == precomputedColsRight_.boundingBox_ &&
      precomputedColsLeft_.geometryStoreId_ ==
          precomputedColsRight_.geometryStoreId_;

  // Parse the geometries from the left and right input table, starting with the
  // smaller one. Use the bounding box of the smaller table (appropriately
  // inflated for `WITHIN_DIST` joins) to skip geometries of the larger table
  // that cannot have a result, where possible (see `parse` and the filter box
  // below).
  size_t numParserThreadsSmaller = 0;
  size_t numParserThreadsLarger = 0;
  auto runParser = [&](ParseInput smaller, ParseInput larger,
                       bool smallerIsRight) {
    // Report the geometry funnel of the larger side in the chronological
    // order of the pruning stages: how many geometries survive each stage.
    // The "before block prefilter" value is only exactly known when the
    // larger side is a (possibly view-backed) index scan whose blocks were
    // pruned; otherwise it equals the delivered row count.
    uint64_t numGeomsAfterBlockPrefilter = larger.idTable_->size();
    // The larger side is the left one iff the smaller side is the right one.
    uint64_t numGeomsBeforeBlockPrefilter =
        (smallerIsRight ? numRowsBeforeBlockPrefilterLeft
                        : numRowsBeforeBlockPrefilterRight)
            .value_or(numGeomsAfterBlockPrefilter);
    spatialJoin_.value()->runtimeInfo().addDetail(
        "num-geoms-before-block-prefilter", numGeomsBeforeBlockPrefilter);
    spatialJoin_.value()->runtimeInfo().addDetail(
        "num-geoms-after-block-prefilter", numGeomsAfterBlockPrefilter);

    // Parse and add all geometries of the smaller side. For a self-join, each
    // geometry is added to the event lists of both sides right away, so that
    // the geometries are read, parsed and stored only once.
    auto& eventsSmall = events[smallerIsRight];
    auto& eventsLarge = events[!smallerIsRight];
    auto targetSmall = parseTarget(smallerIsRight);
    if (isSelfJoin) {
      targetSmall.otherEvents_ = &eventsLarge;
    }
    auto [boxSmall, countSmall, droppedSmall, droppedSmallByCell, invalidSmall,
          threadsSmall, storedSmall] =
        parse(smaller, targetSmall, NUM_THREADS, std::nullopt);
    rowsFromGeometryStore[smallerIsRight] = std::move(storedSmall);
    AD_CORRECTNESS_CHECK(droppedSmall == 0);
    auto numValidGeomsSmall = eventsSmall.numObjects();

    // Filtering by bounding box *after* parsing is only necessary if
    // precomputed bounding boxes for filtering *before* parsing are not
    // available, or if the smaller side has no valid geometry (then its box is
    // empty and the filter drops all geometries of the larger side).
    if (numValidGeomsSmall == 0 ||
        !qec_->getIndex().getVocab().isGeoInfoAvailable()) {
      store.setFilterBox(boxSmall);
    }

    // Parse and add the geometries from the larger side, except for those
    // skipped by bounding box (see above): those whose bounding box does not
    // intersect the bounding box of the smaller side, or does not lie inside
    // it if the join type requires that (see `sideMustBeContained`).
    //
    // NOTE: For a self-join, the larger side is the smaller side, which was
    // already added to both event lists above. None of its geometries can be
    // skipped, and its invalid geometries and its rows from the persisted
    // store are the same.
    auto [boxLarge, countLarge, droppedLarge, droppedLargeByCell, invalidLarge,
          threadsLarge, storedLarge] =
        isSelfJoin ? ParseMetadata{boxSmall,
                                   countSmall,
                                   0,
                                   0,
                                   invalidSmall,
                                   0,
                                   rowsFromGeometryStore[smallerIsRight]}
                   : parse(larger, parseTarget(!smallerIsRight), NUM_THREADS,
                           store.getPaddedBoundingBox(boxSmall),
                           sideMustBeContained(!smallerIsRight));
    rowsFromGeometryStore[!smallerIsRight] = std::move(storedLarge);
    auto numValidGeomsLarge = eventsLarge.numObjects();
    auto numValidGeomsTotal = isSelfJoin
                                  ? numValidGeomsSmall
                                  : numValidGeomsSmall + numValidGeomsLarge;
    if (isSelfJoin) {
      spatialJoin_.value()->runtimeInfo().addDetail("self-join-parsed-once",
                                                    true);
    }

    spatialJoin_.value()->runtimeInfo().addDetail(
        "num-geoms-after-cell-prefilter",
        numGeomsAfterBlockPrefilter - droppedLargeByCell);
    spatialJoin_.value()->runtimeInfo().addDetail(
        "num-geoms-after-bbox-prefilter",
        numGeomsAfterBlockPrefilter - droppedLarge);
    // The same two numbers as on master, next to the funnel above.
    spatialJoin_.value()->runtimeInfo().addDetail("num-geoms-parsed",
                                                  countSmall + countLarge);
    spatialJoin_.value()->runtimeInfo().addDetail(
        "num-geoms-dropped-by-prefilter", droppedLarge);
    spatialJoin_.value()->runtimeInfo().addDetail("num-valid-geoms-parsed",
                                                  numValidGeomsTotal);
    numParserThreadsSmaller = threadsSmall;
    numParserThreadsLarger = threadsLarge;
    spatialJoin_.value()->runtimeInfo().addDetail("num-geoms-invalid",
                                                  invalidSmall + invalidLarge);
    spatialJoin_.value()->runtimeInfo().addDetail(
        "num-rows-from-geometry-store",
        rowsFromGeometryStore[0].size() + rowsFromGeometryStore[1].size());
    addSkippedRowsWarning(smallerIsRight ? invalidLarge : invalidSmall,
                          smallerIsRight ? invalidSmall : invalidLarge);

    // Return whether both sides have at least one valid geometry (otherwise
    // the sweep is skipped).
    return numValidGeomsSmall > 0 && numValidGeomsLarge > 0;
  };

  ParseInput leftTableAndCol{idTableLeft, leftJoinCol, precomputedColsLeft_};
  ParseInput rightTableAndCol{idTableRight, rightJoinCol,
                              precomputedColsRight_};
  bool nonEmptyChildren =
      idTableLeft->size() < idTableRight->size()
          ? runParser(leftTableAndCol, rightTableAndCol, false)
          : runParser(rightTableAndCol, leftTableAndCol, true);

  // The four time details come after the geometry funnel, in the
  // chronological order of the steps they time.
  spatialJoin_.value()->runtimeInfo().addDetail("time-for-prefiltering-blocks",
                                                timeBlockPrefilter.count());

  // Prepare the store and the event lists for the sweep (unless it is skipped,
  // see below). Add the time for parsing and processing the geometries to the
  // runtime information.
  if (nonEmptyChildren) {
    prepareSweep(store, events, cache, NUM_THREADS, sortMemory);
  }
  spatialJoin_.value()->runtimeInfo().addDetail("time-for-reading-geometries",
                                                tParse.msecs().count());

  // Now do the sweep, which performs the actual spatial join. Passing both
  // event lists makes it a non-self join, which only reports pairs with the
  // first geometry from the left and the second from the right side (QLever's
  // callbacks rely on this, see #3068).
  ad_utility::Timer tSweep{ad_utility::Timer::Started};
  // Skip the sweep if one side has no valid geometry (it cannot have a result).
  if (nonEmptyChildren) {
    sj::Sweeper sweeper(sweeperCfg, &cache);
    sweeper.sweep(&events[0], &events[1]);
  }
  spatialJoin_.value()->runtimeInfo().addDetail("time-for-spatialjoin-sweep",
                                                tSweep.msecs().count());
  ad_utility::Timer tCollect{ad_utility::Timer::Started};

  // Collect the results and add them to the result table. For `WITHIN_DIST`,
  // also add the distance for each pair of objects in the result (which
  // `libspatialjoin` reports in meters).
  //
  // NOTE: The cancellation is checked for each pair of rows, because a single
  // pair of geometries from the persisted store can stand for many of them.
  for (size_t t = 0; t < NUM_THREADS; t++) {
    for (size_t i = 0; i < results[t].size(); i++) {
      const auto& [keyLeft, keyRight] = results[t][i];
      double dist = 0;
      if (joinTypeVal == SpatialJoinType::WITHIN_DIST) {
        dist = resultDists[t][i];
      }
      forEachRow(rowsFromGeometryStore[0], keyLeft, [&](size_t rowLeft) {
        forEachRow(rowsFromGeometryStore[1], keyRight, [&](size_t rowRight) {
          throwIfCancelled();
          addResultTableEntry(&result, idTableLeft, idTableRight, rowLeft,
                              rowRight, kilometersToDistanceId(dist / 1000),
                              swapBack);
        });
      });
    }
  }
  spatialJoin_.value()->runtimeInfo().addDetail(
      "time-for-collecting-results-from-threads", tCollect.msecs().count());

  // The configuration details (thread counts, distance) come last.
  spatialJoin_.value()->runtimeInfo().addDetail("num-sweeper-threads",
                                                NUM_THREADS);
  if (joinTypeVal == SpatialJoinType::WITHIN_DIST) {
    spatialJoin_.value()->runtimeInfo().addDetail("within-dist",
                                                  sweeperCfg.withinDist);
  }
  spatialJoin_.value()->runtimeInfo().addDetail(
      "num-parser-threads-smaller-side", numParserThreadsSmaller);
  spatialJoin_.value()->runtimeInfo().addDetail(
      "num-parser-threads-larger-side", numParserThreadsLarger);

  // Return the result.
  return Result(std::move(result),
                qlm::vector<ColumnIndex>{qec_->getAllocator()},
                Result::getMergedLocalVocab(*resultLeft, *resultRight));
}
