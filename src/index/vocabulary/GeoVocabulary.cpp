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

#include <absl/strings/numbers.h>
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
#include "rdfTypes/ParsedGeometry.h"
#include "util/Coverage.h"
#include "util/Exception.h"
#include "util/File.h"
#include "util/GlobalExecutor.h"
#include "util/jthread.h"
#include "util/memorySize/MemorySize.h"

using ad_utility::GeometryInfo;
using ad_utility::ParsedGeometry;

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
                          size_t numRejectedGeometries) {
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

  // See `isOldServingFile_`.
  isOldServingFile_ = versionOfFile == oldServingFileVersion &&
                      ql::filesystem::file_size(getGeoInfoFilename(filename)) ==
                          geoInfoHeader + size() * oldServingFileRecordSize;
  if (isOldServingFile_) {
    static_assert(ad_utility::geometryInfoSize(7) == oldServingFileRecordSize);
    AD_LOG_INFO << "The geometry info file " << getGeoInfoFilename(filename)
                << " was built with an earlier version of the serving branch "
                   "of QLever, it is read as version 7"
                << std::endl;
    versionOfFile = 7;
  }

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

  // The file must have one record per word of the size of its version.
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

  // The parsed geometries, only for the versions that have them.
  if (versionOfFile >= firstVersionWithParsedGeometries) {
    const auto parsedGeometriesFilename = getParsedGeometriesFilename(filename);
    parsedGeometriesFile_.open(parsedGeometriesFilename.c_str(), "r");
    uint64_t parsedGeometriesVersion = 0;
    parsedGeometriesFile_.read(&parsedGeometriesVersion,
                               sizeof(parsedGeometriesVersion), 0);
    // The parsed geometries of another version are not used, the literals are
    // then parsed at query time (see `getParsedGeometry`).
    if (parsedGeometriesVersion != ad_utility::PARSED_GEOMETRY_VERSION) {
      AD_LOG_WARN << "The parsed geometry version of "
                  << parsedGeometriesFilename << " is "
                  << parsedGeometriesVersion
                  << ", but this version of QLever requires version "
                  << ad_utility::PARSED_GEOMETRY_VERSION
                  << ". The parsed geometries are not used, which makes "
                     "spatial joins with large geometries slower. Rebuild the "
                     "index to use them."
                  << std::endl;
      parsedGeometriesFile_.close();
    }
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
std::optional<uint64_t> GeoVocabulary<V>::positionOfGeometryStoreGid(
    std::string_view gid) {
  uint64_t position;
  if (!ql::starts_with(gid, "v") ||
      !absl::SimpleAtoi(gid.substr(1), &position)) {
    return std::nullopt;
  }
  return position;
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::close() {
  literals_.close();
  geoInfoFile_.close();
  if (parsedGeometriesFile_.isOpen()) {
    parsedGeometriesFile_.close();
  }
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
    std::optional<ad_utility::GeoCellGrid> grid,
    size_t parsedGeometriesMinLength, bool buildGeometryStore)
    : underlyingWordWriter_{vocabulary.makeDiskWriterPtr(filename)},
      geoInfoFile_{getGeoInfoFilename(filename), "w"},
      geometryStore_{makeGeometryStoreForWriting(filename)},
      buildGeometryStore_{buildGeometryStore},
      grid_{grid},
      parsedGeometries_{filename, parsedGeometriesMinLength} {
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
    ParsedGeometriesWriter& parsedGeometries) -> GeometryInfoBuffer {
  // Invalid WKT (according to the strict parsing mode) is treated as an
  // invalid geometry.
  auto info = GeometryInfo::fromWktLiteral(word);
  // Store the parsed geometry of a long enough literal (this also counts the
  // invalid ones that are long enough, see `ParsedGeometriesWriter`).
  parsedGeometries.store(word, info);
  if (!info.has_value()) {
    ++numInvalidGeometries;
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
                                             parsedGeometries_));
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
  parsedGeometries_.finish();
  geometryStore_->flush();

  logSkippedGeometries(numInvalidGeometries_, numInvalidPolygonArea_,
                       numRejectedGeometries_);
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
    std::optional<ad_utility::GeoCellGrid> grid,
    size_t parsedGeometriesMinLength, bool buildGeometryStore)
    : underlyingWriter_{vocabulary.makeBlockWriterPtr(filename)},
      geoInfoFile_{getGeoInfoFilename(filename), "w"},
      geometryStore_{makeGeometryStoreForWriting(filename)},
      buildGeometryStore_{buildGeometryStore},
      grid_{grid},
      parsedGeometries_{filename, parsedGeometriesMinLength} {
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
                           parsedGeometries_),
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
  parsedGeometries_.finish();
  geometryStore_->flush();
  logSkippedGeometries(numInvalidGeometries_, numInvalidPolygonArea_,
                       numRejectedGeometries_);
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

  // See `isOldServingFile_`.
  if (isOldServingFile_) {
    std::fill(buffer.begin() + oldServingFileReservedBytesBegin,
              buffer.begin() + oldServingFileReservedBytesEnd, uint8_t{0});
  }

  return GeometryInfo::fromSerialized(
      ql::span<const uint8_t>{buffer.data(), recordSize}, geoInfoVersion_);
}

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::ParsedGeometriesWriter::ParsedGeometriesWriter(
    const std::string& filename, size_t minLength)
    : file_{getParsedGeometriesFilename(filename), "w"}, minLength_{minLength} {
  // All the writes to the file are positional, see `store`.
  file_.write(&ad_utility::PARSED_GEOMETRY_VERSION,
              sizeof(ad_utility::PARSED_GEOMETRY_VERSION), 0);
  fileSize_ = sizeof(ad_utility::PARSED_GEOMETRY_VERSION);

  // The stores that preprocess the parsed geometries are created on demand,
  // see `store`.
  ql::filesystem::path path{filename};
  std::string dir = path.parent_path().string();
  storeDir_ = dir.empty() ? "." : dir;
  storeName_ = absl::StrCat(path.filename().string(), ".spatialjoin");
}

// ____________________________________________________________________________
template <typename V>
GeoVocabulary<V>::ParsedGeometriesWriter::~ParsedGeometriesWriter() = default;

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::ParsedGeometriesWriter::store(
    std::string_view word, std::optional<GeometryInfo>& info) {
  if (minLength_ == 0 || word.size() < minLength_) {
    return;
  }
  if (!info.has_value()) {
    ++numSkipped_;
    return;
  }

  // The geometry store of this thread. Nothing is added to a store, so it
  // never writes a file, and all the stores have the same configuration, so
  // one store per thread serves all the writers.
  static std::atomic<size_t> numStores = 0;
  thread_local std::unique_ptr<sj::GeometryStore> store;
  if (store == nullptr) {
    store = std::make_unique<sj::GeometryStore>(
        ParsedGeometry::spatialJoinConfig(), storeDir_,
        absl::StrCat(storeName_, ".", numStores++), false);
  }

  // Parse the literal.
  auto parsed = ParsedGeometry::fromWktLiteral(word, *store);
  if (!parsed.has_value()) {
    ++numSkipped_;
    return;
  }

  // Reserve the range of the file for the parsed geometry (its number of
  // bytes, then the bytes) and write it there, see the class comment.
  std::string bytes = parsed.value().toBytes();
  uint64_t numBytes = bytes.size();
  const size_t numBytesInFile = sizeof(numBytes) + numBytes;
  ++numStored_;

  // A parsed geometry that does not fit into a buffer gets a range of its own
  // and is written right away.
  if (numBytesInFile > writeBufferSize_) {
    uint64_t offset = fileSize_.fetch_add(numBytesInFile);
    info.value().setParsedGeometryOffset(offset);
    file_.write(&numBytes, sizeof(numBytes), static_cast<off_t>(offset));
    file_.write(bytes.data(), bytes.size(),
                static_cast<off_t>(offset + sizeof(numBytes)));
    return;
  }

  // Append to the buffer of this thread. Write the buffer first if the parsed
  // geometry does not fit anymore, and reserve the range of an empty buffer.
  auto& buffer = writeBufferOfThisThread();
  if (buffer.bytes_.size() + numBytesInFile > writeBufferSize_) {
    flush(buffer);
  }
  if (buffer.bytes_.empty()) {
    buffer.fileOffset_ = fileSize_.fetch_add(writeBufferSize_);
  }
  info.value().setParsedGeometryOffset(buffer.fileOffset_ +
                                       buffer.bytes_.size());
  buffer.bytes_.append(reinterpret_cast<const char*>(&numBytes),
                       sizeof(numBytes));
  buffer.bytes_.append(bytes);
}

// ____________________________________________________________________________
template <typename V>
auto GeoVocabulary<V>::ParsedGeometriesWriter::writeBufferOfThisThread()
    -> WriteBuffer& {
  WriteBuffer** buffer = writeBufferOfThread_.getOrCreate();
  AD_CORRECTNESS_CHECK(buffer != nullptr);
  if (*buffer == nullptr) {
    auto newBuffer = std::make_unique<WriteBuffer>();
    newBuffer->bytes_.reserve(writeBufferSize_);
    *buffer = newBuffer.get();
    writeBuffers_.wlock()->push_back(std::move(newBuffer));
  }
  return **buffer;
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::ParsedGeometriesWriter::flush(WriteBuffer& buffer) {
  if (buffer.bytes_.empty()) {
    return;
  }
  file_.write(buffer.bytes_.data(), buffer.bytes_.size(),
              static_cast<off_t>(buffer.fileOffset_));
  buffer.bytes_.clear();
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::ParsedGeometriesWriter::finish() {
  // No thread stores anymore, so the buffers of all threads can be written.
  for (auto& buffer : *writeBuffers_.wlock()) {
    flush(*buffer);
  }
  file_.close();
  if (numStored_ + numSkipped_ > 0) {
    AD_LOG_INFO << "Stored the parsed geometries of " << numStored_
                << " of the " << numStored_ + numSkipped_
                << " WKT literals with at least " << minLength_
                << " bytes (the others are invalid geometries or cannot be "
                   "parsed by libspatialjoin)"
                << std::endl;
  }
}

// ____________________________________________________________________________
template <typename V>
std::optional<ParsedGeometry> GeoVocabulary<V>::getParsedGeometry(
    uint64_t index) const {
  if (!parsedGeometriesFile_.isOpen()) {
    return std::nullopt;
  }
  auto info = getGeoInfo(index);
  if (!info.has_value() || info.value().getParsedGeometryOffset() < 0) {
    return std::nullopt;
  }

  // Read the number of bytes and then the bytes (see `ParsedGeometriesWriter`).
  uint64_t offset = info.value().getParsedGeometryOffset();
  uint64_t numBytes = 0;
  parsedGeometriesFile_.read(&numBytes, sizeof(numBytes), offset);
  std::string bytes(numBytes, '\0');
  parsedGeometriesFile_.read(bytes.data(), numBytes, offset + sizeof(numBytes));
  return ParsedGeometry::fromBytes(bytes);
}

// ____________________________________________________________________________
template <typename V>
void GeoVocabulary<V>::regenerateParsedGeometries(const std::string& filename,
                                                  size_t numThreads) const {
  AD_CONTRACT_CHECK(geoInfoFile_.isOpen() && numThreads > 0);
  AD_CONTRACT_CHECK(
      geoInfoVersion_ == ad_utility::GEOMETRY_INFO_VERSION &&
          !isOldServingFile_,
      "The parsed geometries can only be regenerated for an index with the "
      "current geometry info version");
  auto parsedGeometryOffset = [](const GeometryInfoBuffer& record) {
    return record == invalidGeoInfoBuffer
               ? int64_t{-1}
               : absl::bit_cast<GeometryInfo>(record).getParsedGeometryOffset();
  };
  // Call `action(firstPosition, records)` for all records in chunks.
  auto forEachChunkOfRecords = [this](const auto& action) {
    const size_t chunkSize = 1'000'000;
    std::vector<GeometryInfoBuffer> records;
    for (uint64_t first = 0; first < size(); first += chunkSize) {
      records.resize(std::min<uint64_t>(chunkSize, size() - first));
      geoInfoFile_.read(records.data(), records.size() * geoInfoOffset,
                        geoInfoHeader + first * geoInfoOffset);
      action(first, records);
    }
  };

  // The positions of the words that have a parsed geometry so far.
  std::vector<uint64_t> positions;
  forEachChunkOfRecords([&](uint64_t first, const auto& records) {
    for (size_t i = 0; i < records.size(); ++i) {
      if (parsedGeometryOffset(records[i]) >= 0) {
        positions.push_back(first + i);
      }
    }
  });
  AD_LOG_INFO << "Regenerating the parsed geometries of " << positions.size()
              << " of the " << size() << " WKT literals" << std::endl;

  // Parse these words again with `numThreads` threads and remember the new
  // offsets (-1 if a word yields no parsed geometry anymore).
  const std::string newFilename = absl::StrCat(filename, ".new");
  ParsedGeometriesWriter writer{newFilename, 1};
  std::vector<int64_t> newOffsets(positions.size(), -1);
  std::atomic<size_t> next = 0;
  {
    std::vector<ad_utility::JThread> threads;
    for (size_t t = 0; t < numThreads; ++t) {
      threads.emplace_back([&]() {
        for (size_t i = next++; i < positions.size(); i = next++) {
          std::string word{literals_[positions[i]]};
          auto info = geoInfoAtPosition(positions[i]);
          if (info.has_value()) {
            info.value().setParsedGeometryOffset(-1);
            writer.store(word, info);
            newOffsets[i] = info.value().getParsedGeometryOffset();
          }
          if ((i + 1) % 1'000'000 == 0) {
            AD_LOG_INFO << "Parsed geometries regenerated: " << (i + 1)
                        << std::endl;
          }
        }
      });
    }
  }
  writer.finish();

  // Write the geo info with the new offsets.
  ad_utility::File newGeoInfoFile{getGeoInfoFilename(newFilename), "w"};
  newGeoInfoFile.write(&ad_utility::GEOMETRY_INFO_VERSION, geoInfoHeader);
  size_t nextPosition = 0;
  forEachChunkOfRecords([&](uint64_t first, auto& records) {
    for (; nextPosition < positions.size() &&
           positions[nextPosition] < first + records.size();
         ++nextPosition) {
      auto& record = records[positions[nextPosition] - first];
      auto info = absl::bit_cast<GeometryInfo>(record);
      info.setParsedGeometryOffset(newOffsets[nextPosition]);
      record = absl::bit_cast<GeometryInfoBuffer>(info);
    }
    newGeoInfoFile.write(records.data(), records.size() * geoInfoOffset);
  });
  newGeoInfoFile.close();
  AD_LOG_INFO << "Wrote " << getParsedGeometriesFilename(newFilename) << " and "
              << getGeoInfoFilename(newFilename) << ", "
              << ql::ranges::count(newOffsets, -1)
              << " of the words have no parsed geometry anymore" << std::endl;
}

// Explicit template instantiations
template class GeoVocabulary<CompressedVocabulary<VocabularyInternalExternal>>;
template class GeoVocabulary<VocabularyInMemory>;
