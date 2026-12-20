// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/SpatialJoinParser.h"

#include <iterator>
#include <range/v3/numeric/accumulate.hpp>
#include <tuple>

#include "engine/spatialJoinAlgorithms/LibspatialjoinAlgorithm.h"
#include "rdfTypes/GeometryInfoHelpersImpl.h"
#include "util/ExceptionHandling.h"

namespace ad_utility::detail::parallel_wkt_parser {

// _____________________________________________________________________________
WKTParser::WKTParser(sj::GeometryStore* store, sj::PreparedGeomMetaCb metaCb,
                     size_t numThreads, bool usePrefiltering,
                     const std::optional<::util::geo::DBox>& prefilterLatLngBox,
                     bool requireContainment, const Index& index,
                     bool usePersistedGeometries,
                     qlm::Allocator<GeometryStoreRow> allocator)
    : sj::WKTParserBase<SpatialJoinParseJob>(store, std::move(metaCb),
                                             numThreads),
      _numSkipped(numThreads),
      _numSkippedByCell(numThreads),
      _numParsed(numThreads),
      _usePersistedGeometries(usePersistedGeometries),
      _allocator(allocator),
      _rowsFromGeometryStore(
          numThreads, qlm::vector<GeometryStoreRow>{allocator}, allocator),
      _usePrefiltering(usePrefiltering),
      _prefilterLatLngBox(prefilterLatLngBox),
      _requireContainment(requireContainment),
      _index(index) {
  // If the vocabulary carries a geo cell grid, geometries can additionally be
  // prefiltered by the cell bits of their `ValueId`s alone (without reading
  // their bounding box from disk).
  if (_usePrefiltering && _prefilterLatLngBox.has_value()) {
    const auto& grid = index.getVocab().getGeoCellGrid();
    if (grid.has_value()) {
      const auto& box = _prefilterLatLngBox.value();
      _geoCellPrefilter.emplace(
          grid,
          GeoRectangle{box.getLowerLeft().getX(), box.getLowerLeft().getY(),
                       box.getUpperRight().getX(), box.getUpperRight().getY()});
    }
  }
  for (size_t i = 0; i < _thrds.size(); i++) {
    _thrds[i] = std::thread(&WKTParser::processQueue, this, i);
  }
  _curBatch.reserve(WKT_PARSER_BATCH_SIZE);
}

// _____________________________________________________________________________
WKTParser::~WKTParser() {
  ad_utility::terminateIfThrows(
      [this]() {
        _cancelled = true;
        // An empty batch is the end event of the job queue (see `done()`). The
        // queue never removes it, so one end event stops all threads.
        _jobs.add({});
        for (auto& thread : _thrds) {
          if (thread.joinable()) {
            thread.join();
          }
        }
      },
      "Stopping the worker threads in the destructor of `WKTParser`");
}

// _____________________________________________________________________________
void WKTParser::throwIfWorkerFailed() {
  // A worker thread sets `_cancelled` after storing its exception (the
  // destructor also sets it, but cannot run concurrently with this function).
  if (_cancelled) {
    done();
  }
}

// _____________________________________________________________________________
size_t WKTParser::getPrefilterCounter() {
  return ::ranges::accumulate(_numSkipped, 0);
}

// _____________________________________________________________________________
size_t WKTParser::getCellPrefilterCounter() {
  return ::ranges::accumulate(_numSkippedByCell, 0);
}

// _____________________________________________________________________________
size_t WKTParser::getParseCounter() {
  return ::ranges::accumulate(_numParsed, 0);
}

// _____________________________________________________________________________
qlm::vector<GeometryStoreRow> WKTParser::collectRowsFromGeometryStore() {
  qlm::vector<GeometryStoreRow> result{_allocator};
  for (auto& rows : _rowsFromGeometryStore) {
    ql::ranges::move(rows, std::back_inserter(result));
    rows.clear();
  }
  ql::ranges::sort(result, std::less{}, [](const GeometryStoreRow& row) {
    return std::tie(row.position_, row.row_);
  });
  return result;
}

// _____________________________________________________________________________
std::optional<GeometryStoreRow> WKTParser::geometryStoreRow(
    const SpatialJoinParseJob& job) const {
  if (!_usePersistedGeometries) {
    return std::nullopt;
  }
  auto vocabIndex = job.valueId.getVocabIndex();

  // Take the geometry store ID and the bounding box from the job if it has
  // both (precomputed in a materialized view, see
  // `SpatialJoin::cloneWithPrecomputedColumns`), otherwise from the
  // `GeometryInfo` (a random access to disk).
  auto idAndBox = [&]() -> std::optional<std::pair<uint64_t, BoundingBox>> {
    if (job.geometryStoreId.has_value() && job.boundingBox.has_value()) {
      return std::pair{job.geometryStoreId.value(), job.boundingBox.value()};
    }
    auto info = _index.getVocab().getGeoInfo(vocabIndex);
    if (!info.has_value() || !info->getGeometryStoreId().has_value()) {
      return std::nullopt;
    }
    return std::pair{info->getGeometryStoreId().value().id_,
                     info->getBoundingBox()};
  }();
  if (!idAndBox.has_value()) {
    return std::nullopt;
  }
  const auto& [geometryStoreId, boundingBox] = idAndBox.value();

  auto position = _index.getVocab().getGeoVocabularyPosition(vocabIndex);
  AD_CORRECTNESS_CHECK(position.has_value());

  return GeometryStoreRow{
      position.value(), job.line, geometryStoreId,
      ad_utility::detail::paddedBoundingBoxToInt32WebMerc(boundingBox)};
}

// _____________________________________________________________________________
bool WKTParser::storedBoundingBoxCanBeSkipped(
    const ::util::geo::I32Box& boundingBox) const {
  const auto& prefilterBox = _prefilterLatLngBox.value();
  auto geomBox =
      ad_utility::detail::projectInt32WebMercToDoubleLatLng(boundingBox);
  if (!::util::geo::intersects(prefilterBox, geomBox)) {
    return true;
  }
  if (!_requireContainment) {
    return false;
  }
  // The `boundingBox` is padded (see `paddedBoundingBoxToInt32WebMerc`) and
  // both boxes went through the integer web mercator projection, so pad the
  // prefilter box by more than that before the containment test. Otherwise a
  // geometry that touches the border of the prefilter box (in particular one
  // equal to the geometry of the other side) could be wrongly discarded.
  static constexpr double padding = 3e-6;
  ::util::geo::DBox paddedBox{{prefilterBox.getLowerLeft().getX() - padding,
                               prefilterBox.getLowerLeft().getY() - padding},
                              {prefilterBox.getUpperRight().getX() + padding,
                               prefilterBox.getUpperRight().getY() + padding}};
  return !::util::geo::contains(geomBox, paddedBox);
}

// _____________________________________________________________________________
void WKTParser::processQueue(size_t t) {
  std::vector<SpatialJoinParseJob> batch;
  size_t prefilterCounter = 0;
  size_t cellPrefilterCounter = 0;
  size_t parseCounter = 0;
  while ((batch = _jobs.get()).size()) {
    // An exception on this worker thread (for example, if `_store` cannot
    // open or write its file) is thrown by `done()` on the main thread instead
    // of terminating the program (`throwIfWorkerFailed` throws it earlier). The
    // remaining batches are still taken from the queue (so that
    // `addValueIdToQueue` never blocks), but skipped.
    try {
      sj::WriteBatch w;
      for (auto& job : batch) {
        if (_cancelled) {
          break;
        }

        auto dt = job.valueId.getDatatype();
        if (dt == Datatype::VocabIndex) {
          // Cheapest test first: if the `ValueId` carries geo cell bits and its
          // cell does not intersect the prefilter box, skip the geometry
          // without reading anything from disk.
          if (_geoCellPrefilter.has_value() &&
              _geoCellPrefilter->canBeSkipped(
                  job.valueId.getVocabIndex().get())) {
            prefilterCounter++;
            cellPrefilterCounter++;
            continue;
          }

          // A geometry from the persisted store is collected instead of parsed.
          // Its bounding box serves for the prefilter (no further disk access).
          if (auto stored = geometryStoreRow(job); stored.has_value()) {
            if (_prefilterLatLngBox.has_value() &&
                storedBoundingBoxCanBeSkipped(stored->boundingBox_)) {
              prefilterCounter++;
              continue;
            }
            addBox(_store->getPaddedBoundingBox(stored->boundingBox_), t);
            _rowsFromGeometryStore[t].push_back(std::move(stored.value()));
            parseCounter++;
            continue;
          }

          // If we have a prefilter box, check if we also have a precomputed
          // bounding box for the geometry this `VocabIndex` is referring to.
          if (_usePrefiltering &&
              LibspatialjoinAlgorithm::prefilterGeoByBoundingBox(
                  _prefilterLatLngBox, _index, job.valueId.getVocabIndex(),
                  job.boundingBox, _requireContainment)) {
            prefilterCounter++;
            continue;
          }

          // If we have not filtered out this geometry, read and parse the full
          // string. Invalid WKT (according to the strict parsing mode) is
          // skipped, so it never matches (see GeoSPARQL 1.1, Section 10.9.1).
          job.wkt = _index.indexToString(job.valueId.getVocabIndex());
          parseWKTGeometry(job.wkt.c_str(), std::to_string(job.line), t, w,
                           true);
          parseCounter++;
        } else if (dt == Datatype::GeoPoint) {
          const auto& p = job.valueId.getGeoPoint();
          const ::util::geo::DPoint utilPoint{p.getLng(), p.getLat()};

          // If point is not contained in the prefilter box, we can skip it
          // immediately instead of feeding it to the parser.
          if (_prefilterLatLngBox.has_value() &&
              !::util::geo::intersects(_prefilterLatLngBox.value(),
                                       utilPoint)) {
            prefilterCounter++;
            continue;
          }
          // parse point directly
          auto mercPoint = latLngToWebMerc(utilPoint);

          ::util::geo::I32Point addPoint{
              static_cast<int32_t>(mercPoint.getX() * PREC),
              static_cast<int32_t>(mercPoint.getY() * PREC)};
          addBox(_store->add(addPoint, std::to_string(job.line), w), t);
          parseCounter++;
        } else if (dt == Datatype::LocalVocabIndex) {
          // `LocalVocabEntry` has to be parsed in any case: we have no
          // information except the string.
          // Invalid WKT is skipped as above.
          const auto& literalOrIri = *job.valueId.getLocalVocabIndex();
          if (literalOrIri.isLiteral()) {
            job.wkt = literalOrIri.getLiteral().getContent();
            parseWKTGeometry(job.wkt.c_str(), std::to_string(job.line), t, w,
                             true);
            parseCounter++;
          }
        }
      }

      if (!_cancelled) {
        _store->addBatch(w, t, _metaCb);
      }
    } catch (...) {
      {
        std::lock_guard lock{_workerExceptionMtx};
        if (!_workerException) {
          _workerException = std::current_exception();
        }
      }
      _cancelled = true;
    }
  }

  _numSkipped[t] = prefilterCounter;
  _numSkippedByCell[t] = cellPrefilterCounter;
  _numParsed[t] = parseCounter;
}

// _____________________________________________________________________________
void WKTParser::addValueIdToQueue(ValueId valueId, size_t rowIndex,
                                  std::optional<BoundingBox> boundingBox,
                                  std::optional<uint64_t> geometryStoreId) {
  _curBatch.push_back(
      {valueId, rowIndex, "", std::move(boundingBox), geometryStoreId});

  if (_curBatch.size() >= WKT_PARSER_BATCH_SIZE) {
    _jobs.add(std::move(_curBatch));
    _curBatch.clear();
    _curBatch.reserve(WKT_PARSER_BATCH_SIZE);
  }
}

}  // namespace ad_utility::detail::parallel_wkt_parser

namespace sj {
template class WKTParserBase<
    ad_utility::detail::parallel_wkt_parser::SpatialJoinParseJob>;
}
