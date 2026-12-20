// Copyright 2025 - 2026 The QLever Authors, in particular:
//
// 2025 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/vocabulary/GeoVocabulary.h"

#include <spatialjoin/GeometryStore.h>
#include <spatialjoin/WKTParse.h>

#include <boost/asio/post.hpp>
#include <boost/asio/use_future.hpp>
#include <stdexcept>
#include <vector>

#include "backports/filesystem.h"
#include "index/vocabulary/CompressedVocabulary.h"
#include "index/vocabulary/VocabularyConstraints.h"
#include "index/vocabulary/VocabularyInMemory.h"
#include "index/vocabulary/VocabularyInternalExternal.h"
#include "rdfTypes/GeometryInfo.h"
#include "util/Coverage.h"
#include "util/Exception.h"
#include "util/File.h"
#include "util/GlobalExecutor.h"
#include "util/memorySize/MemorySize.h"

using ad_utility::GeometryInfo;

namespace {
// Parse WKT literals into a `sj::WriteBatch` for a `sj::GeometryStore` on the
// calling thread, with the parsing of `sj::WKTParserBase`, but without its
// worker threads.
class GeometryStoreParser : public sj::WKTParserBase<sj::ParseJob> {
 public:
  explicit GeometryStoreParser(sj::GeometryStore* store)
      : sj::WKTParserBase<sj::ParseJob>(store, {}, 1) {}

  // Parse the WKT `literal` in the strict mode and add it to the `batch` under
  // the given `gid`. An invalid literal is skipped.
  void parse(const std::string& literal, const std::string& gid,
             sj::WriteBatch& batch) {
    parseWKTGeometry(literal.c_str(), gid, 0, batch, true);
  }

  // The same for a `literal` that is not null-terminated, which is copied.
  void parse(std::string_view literal, const std::string& gid,
             sj::WriteBatch& batch) {
    parse(std::string{literal}, gid, batch);
  }

 private:
  // No worker threads, so there is no queue to process.
  QL_EXCLUDE_FROM_COVERAGE void processQueue(size_t) override {}
};

// Log a warning for each kind of WKT literal that the geometry preprocessing
// of a writer of the `GeoVocabulary` could not fully process.
void logSkippedGeometries(size_t numInvalidGeometries,
                          size_t numInvalidPolygonArea,
                          size_t numRejectedGeometries,
                          size_t numUnsupportedCrs) {
  if (numInvalidGeometries > 0) {
    AD_LOG_WARN << "Geometry preprocessing skipped " << numInvalidGeometries
                << " invalid WKT literal"
                << (numInvalidGeometries == 1 ? "" : "s") << std::endl;
  }
  if (numInvalidPolygonArea > 0) {
    AD_LOG_WARN << "Geometry preprocessing could not compute the area for "
                << numInvalidPolygonArea << " malformed polygon geometr"
                << (numInvalidPolygonArea == 1 ? "y" : "ies") << std::endl;
  }
  if (numRejectedGeometries > 0) {
    AD_LOG_WARN << "Geometry preprocessing could not add "
                << numRejectedGeometries << " WKT literal"
                << (numRejectedGeometries == 1 ? "" : "s")
                << " to the geometry store of the spatial join" << std::endl;
  }
  if (numUnsupportedCrs > 0) {
    AD_LOG_WARN << "Geometry preprocessing skipped " << numUnsupportedCrs
                << " WKT literal" << (numUnsupportedCrs == 1 ? "" : "s")
                << " with an unsupported CRS IRI" << std::endl;
  }
}
}  // namespace

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::GeoVocabulary() {
  // The index of a word is computed from its position in the underlying
  // vocabulary (see `indexFromPosition`), which requires contiguous positions
  // and a plain `getPositionOfWord`. The vocabularies with "holes" and the
  // composite vocabularies do not qualify.
  static_assert(!HasSpecialGetPositionOfWord<V>);
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::open(const std::string& filename) {
  literals_.open(filename);

  geoInfoFile_.open(getGeoInfoFilename(filename).c_str(), "r");

  // Read header of `geoInfoFile_` to determine version
  std::decay_t<decltype(ad_utility::GEOMETRY_INFO_VERSION)> versionOfFile = 0;
  geoInfoFile_.read(&versionOfFile, geoInfoHeader, 0);

  // Check version of geo info file
  if (!ad_utility::isLoadableGeometryInfoVersion(versionOfFile)) {
    throw std::runtime_error(absl::StrCat(
        "The geometry info version of ", getGeoInfoFilename(filename), " is ",
        versionOfFile, ", which is incompatible with versions ",
        ad_utility::MIN_LOADABLE_GEOMETRY_INFO_VERSION, " to ",
        ad_utility::GEOMETRY_INFO_VERSION,
        " as supported by this version of QLever. Please rebuild your index."));
  }
  if (versionOfFile != ad_utility::GEOMETRY_INFO_VERSION) {
    AD_LOG_WARN << "The geometry info version of "
                << getGeoInfoFilename(filename) << " is " << versionOfFile
                << ", which is older than the current version "
                << ad_utility::GEOMETRY_INFO_VERSION
                << ". Geometry information that this version does not "
                   "precompute will be computed on the fly. Rebuild your "
                   "index to make use of all precomputed geometry information."
                << std::endl;
  }
  geoInfoVersion_ = versionOfFile;

  // The file must have one record per word of the size of its version. This
  // also rejects the files of pre-release builds with parsed geometries, which
  // have version 6 (like the released version 6), but larger records.
  const auto geoInfoFilename = getGeoInfoFilename(filename);
  const uint64_t expectedFileSize =
      geoInfoHeader + size() * ad_utility::geometryInfoSize(versionOfFile);
  const uint64_t actualFileSize = ql::filesystem::file_size(geoInfoFilename);
  if (actualFileSize != expectedFileSize) {
    throw std::runtime_error(absl::StrCat(
        "The geometry info file ", geoInfoFilename, " has ", actualFileSize,
        " bytes, but ", expectedFileSize, " bytes are expected for ", size(),
        " WKT literals with geometry info version ", versionOfFile,
        ". The index was probably built with an incompatible version of "
        "QLever. Please rebuild your index."));
  }
  // Use the geometry store if the index was built with it and its files exist.
  //
  // NOTE: Without `buildGeometryStore_`, the writers still write the files,
  // but the store is empty.
  auto prefix = getGeometryStorePrefix(filename);
  geometryStorePrefix_ = std::nullopt;
  if (buildGeometryStore_ &&
      ql::ranges::all_of(geometryStoreTypes, [&prefix](std::string_view type) {
        return ql::filesystem::exists(absl::StrCat(prefix, type));
      })) {
    geometryStorePrefix_ = std::move(prefix);
  }

  endIndex_ = computeEndIndex();
}

// ____________________________________________________________________________
template <typename V>
std::unique_ptr<sj::GeometryStore>
GeoVocabulary<V>::makeGeometryStoreForWriting(const std::string& filename) {
  // Set the options that the parsed geometries depend on, as the spatial join
  // at query time does (see `LibspatialjoinAlgorithm::sweeperConfig`).
  sj::SpatialJoinCfg cfg;
  cfg.useBoxIds = true;
  cfg.useDiagBox = true;

  // Create the store with an empty directory, which makes the prefix the full
  // path of the files.
  return std::make_unique<sj::GeometryStore>(
      cfg, "", getGeometryStorePrefix(filename), true);
}

// ____________________________________________________________________________
template <typename V>
template <typename Words>
std::unique_ptr<sj::WriteBatch> GeoVocabulary<V>::parseGeometries(
    bool buildGeometryStore, sj::GeometryStore& store, const Words& words,
    uint64_t firstPosition, ql::span<const GeometryInfoBuffer> records,
    std::atomic<size_t>& numRejectedGeometries) {
  AD_CORRECTNESS_CHECK(words.size() == records.size());
  auto geometries = std::make_unique<sj::WriteBatch>();

  // Without the geometry store, there is nothing to parse.
  if (!buildGeometryStore) {
    return geometries;
  }

  // Parse the valid geometries, each under the `gid` of its position.
  GeometryStoreParser parser{&store};
  for (size_t i = 0; i < words.size(); ++i) {
    if (records[i] != invalidGeoInfoBuffer) {
      parser.parse(words[i], geometryStoreGid(firstPosition + i), *geometries);
    }
  }
  numRejectedGeometries += parser.getNumInvalid();

  // Leave out the points, the simple lines (two points within one box of the
  // grid of `libspatialjoin`) and the folded box polygons.
  //
  // NOTE: For these, the spatial join takes the coordinates from the bounding
  // box of the sweep event (see `sj::getSweepEvents`), which is exact only when
  // the literal is parsed. The bounding box in the `GeometryInfo` is rounded.
  // These geometries are also cheap to parse.
  geometries->points.clear();
  geometries->foldedPoints.clear();
  geometries->simpleLines.clear();
  geometries->foldedSimpleLines.clear();
  geometries->foldedBoxAreas.clear();
  return geometries;
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::addToGeometryStore(sj::GeometryStore& store,
                                          ComputedBatch& batch) {
  // Write the ID that `libspatialjoin` reports for each `gid` to the record at
  // its position (at most one ID per `gid`, which is checked).
  store.addBatch(*batch.geometries_, 0,
                 [&batch](size_t, const std::string& gid,
                          const sj::PreparedGeomMeta& meta) {
                   auto position = positionOfGeometryStoreGid(gid);
                   AD_CORRECTNESS_CHECK(position.has_value());
                   auto& record = batch.records_.at(position.value() -
                                                    batch.firstPosition_);
                   auto info = absl::bit_cast<GeometryInfo>(record);
                   AD_CORRECTNESS_CHECK(!info.getGeometryStoreId().has_value());
                   info.setGeometryStoreId(meta.id);
                   record = absl::bit_cast<GeometryInfoBuffer>(info);
                 });
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::close() {
  literals_.close();
  geoInfoFile_.close();
  geometryStorePrefix_ = std::nullopt;
  endIndex_ = 0;
}

// ____________________________________________________________________________
template <typename V>
uint64_t GeoVocabulary<V>::indexFromPosition(uint64_t position,
                                             std::string_view word) const {
  if (!grid_.has_value()) {
    return position;
  }
  return grid_->indexFromCellAndPosition(
      cellIndexOfWord(grid_.value(), geoInfoAtPosition(position), word),
      position);
}

// ____________________________________________________________________________
template <typename V>
uint64_t GeoVocabulary<V>::computeEndIndex() const {
  auto numWords = size();
  if (!grid_.has_value() || numWords == 0) {
    return numWords;
  }
  // One past the largest index: the cell of the last word combined with the
  // past-the-end position.
  auto lastPosition = numWords - 1;
  auto lastCell = cellIndexOfWord(
      grid_.value(), geoInfoAtPosition(lastPosition), literals_[lastPosition]);
  return grid_->indexFromCellAndPosition(lastCell, numWords);
}

// ____________________________________________________________________________
template <typename V>
VocabBatchLookupResult GeoVocabulary<V>::lookupBatch(
    ql::span<const size_t> indices) const {
  if (!grid_.has_value()) {
    return literals_.lookupBatch(indices);
  }
  std::vector<size_t> positions;
  positions.reserve(indices.size());
  for (size_t index : indices) {
    positions.push_back(positionFromIndex(index));
  }
  return literals_.lookupBatch(positions);
}

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::WordWriter::WordWriter(
    const V& vocabulary, const std::string& filename,
    std::optional<ad_utility::GeoCellGrid> grid, bool buildGeometryStore)
    : underlyingWordWriter_{vocabulary.makeDiskWriterPtr(filename)},
      geoInfoFile_{getGeoInfoFilename(filename), "w"},
      geometryStore_{makeGeometryStoreForWriting(filename)},
      buildGeometryStore_{buildGeometryStore},
      grid_{grid} {
  // Initialize the geo info file with its header. Like the records (see
  // `writeOldestBatch`), it is written with a positioned write, because
  // positioned and sequential writes must not be mixed on the same file (see
  // `File::write`).
  geoInfoFile_.write(&ad_utility::GEOMETRY_INFO_VERSION, geoInfoHeader, 0);
}

using namespace ad_utility::memory_literals;

// A batch of words is handed to the thread pool (see `flushBatch`) as soon as
// it has this many words or this many bytes. A batch holds copies of its
// words, so the limits bound its memory, while a batch stays large enough to
// make the cost of a task on the pool negligible.
static constexpr size_t GEO_WRITER_BATCH_NUM_WORDS = 10'000;
static constexpr size_t GEO_WRITER_BATCH_NUM_BYTES = (10_MB).getBytes();

// ____________________________________________________________________________
template <typename V>
uint64_t GeoVocabulary<V>::WordWriter::operator()(std::string_view word,
                                                  bool isExternal) {
  uint64_t index;

  // Store the WKT literal as a string in the underlying vocabulary
  index = (*underlyingWordWriter_)(word, isExternal);

  if (grid_.has_value()) {
    AD_CORRECTNESS_CHECK(index == numWords_);
    // Keep one position free, so that `endIndex` (the past-the-end position
    // combined with the cell of the last word) is always a valid index.
    AD_CONTRACT_CHECK(numWords_ + 1 < grid_->maxNumWords(),
                      "Too many WKT literals for the configured geo cell "
                      "grid, please rebuild with a smaller grid level");
    // NOTE: This is the cell that `cellIndexOfWord` computes from the
    // `GeometryInfo` of the word (which is not known yet, see the class
    // comment), because a valid `GeometryInfo` has exactly the bounding box
    // of the literal, see `indexFromPosition`.
    auto cellIndex = grid_->cellIndexFromWktLiteral(word);
    AD_CONTRACT_CHECK(
        !lastCellIndex_.has_value() || lastCellIndex_.value() <= cellIndex,
        "WKT literals were not passed to the GeoVocabulary in the order of "
        "their geo grid cells");
    lastCellIndex_ = cellIndex;
    index = grid_->indexFromCellAndPosition(cellIndex, numWords_);
  }

  // The `GeometryInfo` is computed by the thread pool, see `flushBatch`.
  if (currentBatch_.empty()) {
    firstPositionOfCurrentBatch_ = numWords_;
  }
  currentBatch_.emplace_back(word);
  currentBatchSize_ += word.size();
  if (currentBatch_.size() >= GEO_WRITER_BATCH_NUM_WORDS ||
      currentBatchSize_ >= GEO_WRITER_BATCH_NUM_BYTES) {
    flushBatch();
  }
  ++numWords_;
  return index;
}

// ____________________________________________________________________________
template <typename V>
auto GeoVocabulary<V>::computeGeoInfoRecord(
    std::string_view word, std::atomic<size_t>& numInvalidGeometries,
    std::atomic<size_t>& numInvalidPolygonArea,
    std::atomic<size_t>& numUnsupportedCrs) -> GeometryInfoBuffer {
  // Invalid WKT (according to the strict parsing mode) is treated as an
  // invalid geometry. An unsupported CRS yields the same record, but is counted
  // separately.
  bool failsUnsupportedCrs = false;
  auto info = GeometryInfo::fromWktLiteral(word, failsUnsupportedCrs);
  if (!info.has_value()) {
    if (failsUnsupportedCrs) {
      ++numUnsupportedCrs;
    } else {
      ++numInvalidGeometries;
    }
    return invalidGeoInfoBuffer;
  }
  if (!info.value().getMetricArea().isValid()) {
    ++numInvalidPolygonArea;
  }
  return absl::bit_cast<GeometryInfoBuffer>(info.value());
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::WordWriter::flushBatch() {
  if (currentBatch_.empty()) {
    return;
  }
  // Bound the number of batches in flight (each holds its words in memory).
  // The oldest batches are typically long done, so this rarely waits.
  const size_t maxNumPendingBatches =
      2 * ad_utility::globalExecutorNumThreads();
  while (pendingBatches_.size() >= maxNumPendingBatches) {
    writeOldestBatch();
  }
  // Compute the `GeometryInfo` of every word of the batch, or a zero buffer of
  // the same size (indicating an invalid geometry), and parse the valid
  // geometries for the `geometryStore_`.
  auto compute = [this, words = std::move(currentBatch_),
                  firstPosition = firstPositionOfCurrentBatch_]() {
    std::vector<GeometryInfoBuffer> records;
    records.reserve(words.size());
    for (const auto& word : words) {
      records.push_back(computeGeoInfoRecord(word, numInvalidGeometries_,
                                             numInvalidPolygonArea_,
                                             numUnsupportedCrs_));
    }
    auto geometries =
        parseGeometries(buildGeometryStore_, *geometryStore_, words,
                        firstPosition, records, numRejectedGeometries_);
    return ComputedBatch{firstPosition, std::move(records),
                         std::move(geometries)};
  };
  pendingBatches_.push_back(
      boost::asio::post(ad_utility::globalExecutor(),
                        boost::asio::use_future(std::move(compute))));
  currentBatch_.clear();
  currentBatchSize_ = 0;
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::WordWriter::writeOldestBatch() {
  ComputedBatch batch = pendingBatches_.front().get();
  pendingBatches_.pop_front();
  addToGeometryStore(*geometryStore_, batch);
  // The records of the batch are contiguous in the file, so they are written
  // with a single call.
  auto offset =
      static_cast<off_t>(geoInfoHeader + batch.firstPosition_ * geoInfoOffset);
  geoInfoFile_.write(batch.records_.data(),
                     batch.records_.size() * geoInfoOffset, offset);
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::WordWriter::finishImpl() {
  // `WordWriterBase` ensures that this is not called twice and we thus do not
  // try to close the file handle twice
  underlyingWordWriter_->finish();
  // Wait for the batches on the thread pool and write them (rethrowing their
  // exceptions) before the files are closed.
  flushBatch();
  while (!pendingBatches_.empty()) {
    writeOldestBatch();
  }
  geoInfoFile_.close();
  geometryStore_->flush();

  logSkippedGeometries(numInvalidGeometries_, numInvalidPolygonArea_,
                       numRejectedGeometries_, numUnsupportedCrs_);
}

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::WordWriter::~WordWriter() {
  if (!finishWasCalled()) {
    ad_utility::terminateIfThrows([this]() { this->finish(); },
                                  "Calling `finish` from the destructor of "
                                  "`GeoVocabulary`");
  }
}

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::BlockWriter::BlockWriter(
    const V& vocabulary, const std::string& filename,
    std::optional<ad_utility::GeoCellGrid> grid, bool buildGeometryStore)
    : underlyingWriter_{vocabulary.makeBlockWriterPtr(filename)},
      geoInfoFile_{getGeoInfoFilename(filename), "w"},
      geometryStore_{makeGeometryStoreForWriting(filename)},
      buildGeometryStore_{buildGeometryStore},
      grid_{grid} {
  // The header, with a positioned write, see `WordWriter::WordWriter`. The
  // writer for the records continues after it.
  geoInfoFile_.write(&ad_utility::GEOMETRY_INFO_VERSION, geoInfoHeader, 0);
  geoInfoWriter_ = std::make_unique<ad_utility::ConcurrentFileWriter>(
      getGeoInfoFilename(filename), geoInfoHeader);
}

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::BlockWriter::~BlockWriter() {
  ad_utility::terminateIfThrows([this]() { this->finish(); },
                                "Calling `finish` from the destructor of "
                                "`GeoVocabulary::BlockWriter`");
}

// ____________________________________________________________________________
template <typename V>
uint64_t GeoVocabulary<V>::BlockWriter::indexOf(uint64_t position,
                                                std::string_view word) const {
  if (!grid_.has_value()) {
    return position;
  }
  // The same cell as `WordWriter::operator()` assigns, see there.
  return grid_->indexFromCellAndPosition(grid_->cellIndexFromWktLiteral(word),
                                         position);
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::BlockWriter::precomputePayload(
    std::string_view word, ql::span<char> payload) const {
  AD_CONTRACT_CHECK(payload.size() == geoInfoOffset);
  ql::ranges::copy(
      computeGeoInfoRecord(word, numInvalidGeometries_, numInvalidPolygonArea_,
                           numUnsupportedCrs_),
      payload.begin());
}

// ____________________________________________________________________________
template <typename V>
AppendBlock GeoVocabulary<V>::BlockWriter::prepare(WordBlock block) {
  AD_CONTRACT_CHECK(block.payloadSize_ == geoInfoOffset);
  const uint64_t firstPosition = block.firstPosition_;
  std::vector<GeometryInfoBuffer> records;
  // The cells of the first and the last word (only with a grid).
  std::optional<GeoCellGrid::CellIndex> firstCellIndex;
  std::optional<GeoCellGrid::CellIndex> lastCellIndex;
  // The records come precomputed with the block (see `precomputePayload`); with
  // a grid, check that the cells are non-decreasing within the block, see
  // `WordWriter::operator()`.
  records.reserve(block.numWords());
  for (size_t i = 0; i < block.numWords(); ++i) {
    std::string_view word = block.word(i);
    // NOTE: The size of the payload has been checked at the beginning.
    ql::ranges::copy(block.payload(i), records.emplace_back().begin());
    if (grid_.has_value()) {
      const auto& record = records.back();
      std::optional<GeometryInfo> info;
      if (record != invalidGeoInfoBuffer) {
        info = absl::bit_cast<GeometryInfo>(record);
      }
      auto cellIndex = cellIndexOfWord(grid_.value(), info, word);
      AD_CONTRACT_CHECK(
          !lastCellIndex.has_value() || lastCellIndex.value() <= cellIndex,
          "WKT literals were not passed to the GeoVocabulary in "
          "the order of their geo grid cells");
      if (!firstCellIndex.has_value()) {
        firstCellIndex = cellIndex;
      }
      lastCellIndex = cellIndex;
    }
  }
  // Parse the valid geometries of the block, which are added to the
  // `geometryStore_` in the append step (see `addToGeometryStore`).
  auto geometries =
      parseGeometries(buildGeometryStore_, *geometryStore_, block.words(),
                      firstPosition, records, numRejectedGeometries_);
  return [this,
          batch = ComputedBatch{firstPosition, std::move(records),
                                std::move(geometries)},
          firstCellIndex, lastCellIndex,
          appendUnderlying =
              underlyingWriter_->prepare(std::move(block))]() mutable {
    appendRecords(std::move(batch), firstCellIndex, lastCellIndex,
                  std::move(appendUnderlying));
  };
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::BlockWriter::appendRecords(
    ComputedBatch batch, std::optional<GeoCellGrid::CellIndex> firstCellIndex,
    std::optional<GeoCellGrid::CellIndex> lastCellIndex,
    AppendBlock appendUnderlying) {
  AD_CONTRACT_CHECK(batch.firstPosition_ == numWords_);
  const size_t numWords = batch.records_.size();
  if (grid_.has_value() && numWords > 0) {
    // Keep one position free, see `WordWriter::operator()`.
    AD_CONTRACT_CHECK(numWords_ + numWords < grid_->maxNumWords(),
                      "Too many WKT literals for the configured geo cell "
                      "grid, please rebuild with a smaller grid level");
    AD_CONTRACT_CHECK(!lastCellIndex_.has_value() ||
                          lastCellIndex_.value() <= firstCellIndex.value(),
                      "WKT literals were not passed to the GeoVocabulary in "
                      "the order of their geo grid cells");
    lastCellIndex_ = lastCellIndex;
  }
  uint64_t offset = geoInfoHeader + numWords_ * geoInfoOffset;
  numWords_ += numWords;
  geoInfoWriter_->reserve(geoInfoHeader + numWords_ * geoInfoOffset);
  std::move(appendUnderlying)();
  addToGeometryStore(*geometryStore_, batch);
  // The records are written by the pool, see `WordWriter::flushBatch` for
  // the bound on the writes in flight.
  //
  // NOTE: A future is removed before its result is read. Otherwise, when the
  // write has failed, `finishImpl` would read the future a second time, which
  // throws an exception that hides the reason of the failure.
  const size_t maxNumPendingWrites = 2 * ad_utility::globalExecutorNumThreads();
  while (pendingWrites_.size() >= maxNumPendingWrites) {
    auto write = std::move(pendingWrites_.front());
    pendingWrites_.pop_front();
    write.get();
  }
  pendingWrites_.push_back(boost::asio::post(
      ad_utility::globalExecutor(),
      boost::asio::use_future(
          [this, records = std::move(batch.records_), offset]() {
            geoInfoWriter_->write(records.data(),
                                  records.size() * geoInfoOffset, offset);
          })));
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::BlockWriter::finishImpl() {
  underlyingWriter_->finish();
  // Wait for the writes on the pool (and rethrow their exceptions) before the
  // file is closed.
  while (!pendingWrites_.empty()) {
    auto write = std::move(pendingWrites_.front());
    pendingWrites_.pop_front();
    write.get();
  }
  geoInfoWriter_->close(geoInfoHeader + numWords_ * geoInfoOffset);
  geoInfoFile_.close();
  geometryStore_->flush();
  logSkippedGeometries(numInvalidGeometries_, numInvalidPolygonArea_,
                       numRejectedGeometries_, numUnsupportedCrs_);
}

// ____________________________________________________________________________
template <typename V>
std::optional<GeometryInfo> GeoVocabulary<V>::geoInfoAtPosition(
    uint64_t position) const {
  AD_CONTRACT_CHECK(position < size());
  // Read into a buffer of the current size (records of older versions are
  // smaller, see `GEOMETRY_INFO_VERSION`).
  const size_t recordSize = ad_utility::geometryInfoSize(geoInfoVersion_);
  GeometryInfoBuffer buffer{};
  geoInfoFile_.read(buffer.data(), recordSize,
                    geoInfoHeader + position * recordSize);

  // If all bytes are zero, this record on disk represents an invalid geometry.
  // The `GeometryInfo` class makes the guarantee that it can not have an
  // all-zero binary representation.
  if (buffer == invalidGeoInfoBuffer) {
    return std::nullopt;
  }

  return GeometryInfo::fromSerialized(
      ql::span<const uint8_t>{buffer.data(), recordSize}, geoInfoVersion_);
}

// Explicit template instantiations
template class GeoVocabulary<CompressedVocabulary<VocabularyInternalExternal>>;
template class GeoVocabulary<VocabularyInMemory>;
