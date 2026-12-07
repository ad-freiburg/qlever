// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "libqlever/blobDiff/BlobDiffProducer.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <cstring>
#include <stdexcept>
#include <variant>

#include "backports/filesystem.h"
#include "libqlever/NamedCachedQueryBlobManager.h"
#include "libqlever/Qlever.h"
#include "libqlever/blobDiff/BlobDiff.h"
#include "libqlever/blobDiff/BlobDiffQueries.h"
#include "libqlever/blobDiff/TurtleDelta.h"
#include "parser/RdfParser.h"
#include "util/CryptographicHashUtils.h"
#include "util/Exception.h"
#include "util/File.h"
#include "util/FilesystemHelpers.h"
#include "util/compressionUsingZstd/ZstdWrapper.h"
#include "util/json.h"

namespace qlever {

namespace {
namespace fs = ql::filesystem;
using Manager = NamedCachedQueryBlobManager;
using util::copyFileAtomically;
using util::readBinaryFile;
using util::writeFileAtomically;

// Hold the paths of the files in a state directory.
struct StatePaths {
  fs::path dir_;
  fs::path indexDir_;
  std::string indexBaseName_;
  fs::path updateTriples_;
  fs::path currentTurtle_;
  fs::path currentBlob_;
  // The new Turtle file and the new blob while a step rotates the state.
  fs::path nextTurtle_;
  fs::path nextBlob_;
  fs::path stateJson_;

  explicit StatePaths(const std::string& stateDir)
      : dir_{stateDir},
        indexDir_{dir_ / "index"},
        indexBaseName_{(indexDir_ / "index").string()},
        updateTriples_{indexBaseName_ + ".update-triples"},
        currentTurtle_{dir_ / "current.ttl"},
        currentBlob_{dir_ / "current.blob"},
        nextTurtle_{dir_ / "next.ttl"},
        nextBlob_{dir_ / "next.blob"},
        stateJson_{dir_ / "state.json"} {}
};

// Return the current time as an ISO 8601 string.
std::string now() {
  return absl::FormatTime("%Y-%m-%dT%H:%M:%SZ", absl::Now(),
                          absl::UTCTimeZone());
}

// Write the `state.json` file.
void writeState(const StatePaths& paths, const BlobDiffConfig& config,
                size_t week, std::optional<std::string> createdAt,
                size_t blobSize, size_t diffSize) {
  nlohmann::json state;
  state["week"] = week;
  state["createdAt"] = createdAt.value_or(now());
  state["updatedAt"] = now();
  state["configFingerprint"] = config.fingerprint();
  state["blobSizeCompressed"] = blobSize;
  state["lastDiffSizeCompressed"] = diffSize;
  state["turtleSize"] = fs::file_size(paths.currentTurtle_);
  std::string text = state.dump(2) + "\n";
  writeFileAtomically(paths.stateJson_, ql::span<const char>{text});
}

// Read and validate `state.json`.
nlohmann::json readState(const StatePaths& paths,
                         const BlobDiffConfig& config) {
  if (!fs::exists(paths.stateJson_)) {
    throw std::runtime_error{
        absl::StrCat("The state directory ", paths.dir_.string(),
                     " has no `state.json`. Run `init` first.")};
  }
  auto stream = ad_utility::makeIfstream(paths.stateJson_);
  auto state = nlohmann::json::parse(stream);
  if (state.at("configFingerprint").get<std::string>() !=
      config.fingerprint()) {
    throw std::runtime_error{
        "The config differs from the one that was used to initialize the "
        "state directory (the index options, the blob options, or the named "
        "queries changed). The blob diffs of a state directory require the "
        "same config in every week."};
  }
  return state;
}

// Return the config for loading the index of a state directory.
EngineConfig engineConfigOf(const StatePaths& paths) {
  EngineConfig config;
  config.baseName_ = paths.indexBaseName_;
  // Restore the delta triples of the previous weeks and persist the ones of
  // the current week.
  config.persistUpdates_ = true;
  return config;
}

// Throw if the `settings` of the index build change how the RDF parser turns
// integers into `Id`s. The weekly steps parse the Turtle files with the default
// settings (see the `TODO` in `stepImpl`), so with such settings they would
// neither find the integers of the index nor write the new ones like the index
// build, and the blobs would silently become wrong.
void throwIfParserSettingsAreNotDefault(const nlohmann::json& settings) {
  static constexpr std::string_view key = "parser-integer-overflow-behavior";
  static constexpr std::string_view defaultValue = "overflowing-integers-throw";
  auto it = settings.find(key);
  if (it != settings.end() && *it != defaultValue) {
    throw std::runtime_error{absl::StrCat(
        "The setting `", key, "` of the index build has to be `", defaultValue,
        "` (the default) for the blob diffs, but it is ", it->dump(),
        ". The weekly updates do not support other values yet.")};
  }
}

// Decompress `compressedBlob` or throw.
std::vector<char, Manager::BlobAllocator> decompressOrThrow(
    ql::span<const char> compressedBlob) {
  auto result = Manager::tryToDecompressBlob(compressedBlob, {});
  if (auto* error = std::get_if<Manager::BlobError>(&result)) {
    throw std::runtime_error{
        absl::StrCat("Could not decompress a blob: ", error->message_)};
  }
  return std::get<0>(std::move(result));
}

// Return true iff the two byte ranges are equal. Both have to be non-empty
// (which compressed blobs always are, because of their header), such that
// `memcmp` is never called with a null pointer.
template <typename A, typename B>
bool sameBytes(const A& a, const B& b) {
  AD_CORRECTNESS_CHECK(!a.empty() && !b.empty(),
                       "A compressed blob must never be empty.");
  return a.size() == b.size() && std::memcmp(a.data(), b.data(), a.size()) == 0;
}

// Return the options for writing a sectioned blob according to the `config`
// (`std::nullopt` if the blobs are not sectioned), which reuse the compressed
// sections of the `previousBlob` (if it is a sectioned blob).
std::optional<blobCompression::SectionedBlobOptions> sectionedBlobOptions(
    const BlobDiffConfig& config, ql::span<const char> previousBlob) {
  if (!config.sectionedBlobs_) {
    return std::nullopt;
  }
  return blobCompression::SectionedBlobOptions{config.averageSectionSize_,
                                               previousBlob};
}

// Serialize the pinned results of `qlever` without a base. The blob is written
// in the new format, so that it keeps the simplification of the geo indices,
// which the next week needs to extend them (see
// `BlobSerializationConfig::alwaysUseNewFormat_`).
std::vector<char> serializeWithoutBase(const Qlever& qlever,
                                       const BlobDiffConfig& config) {
  BlobSerializationConfig serializationConfig;
  serializationConfig.excludedEntryRegexes_ = config.excludedEntryRegexes_;
  serializationConfig.alwaysUseNewFormat_ = true;
  serializationConfig.compressionLevel_ = config.blobCompressionLevel_;
  serializationConfig.sectioned_ = sectionedBlobOptions(config, {});
  return qlever.serializeVocabAndNamedCacheToCompressedBlob(
      serializationConfig);
}

// Compute the diff file that turns the `compressedBaseBlob` into the
// `compressedTargetBlob` with the diff options of `config`, and verify it:
// applying it to the `compressedBaseBlob` has to yield the
// `compressedTargetBlob` byte for byte (otherwise throw). The
// `compressedTargetBlob` has to be compressed with the `blobCompressionLevel_`
// of the `config` (the level is not stored in a blob). The level of the
// `compressedBaseBlob` does not matter.
//
// NOTE: `applyBlobDiffToCompressedBase` verifies the checksum of the
// decompressed result (or of the patched sections of a sectioned target), so
// the comparison of the compressed bytes only checks that the recompression is
// deterministic (it is, because the same ZSTD version compresses the same bytes
// with the same parameters in this process). If the `compressedTargetBlob` is
// a sectioned blob, then the diff is a sectioned diff (see
// `blobDiff::computeBlobDiffOfCompressedBlobs`).
std::vector<char> computeVerifiedDiff(
    const BlobDiffConfig& config, ql::span<const char> compressedBaseBlob,
    ql::span<const char> compressedTargetBlob) {
  blobDiff::BlobDiffOptions diffOptions;
  diffOptions.compressionLevel_ = config.diffCompressionLevel_;
  diffOptions.checksumType_ = config.diffChecksumType_;
  auto diffFile = blobDiff::computeBlobDiffOfCompressedBlobs(
      compressedBaseBlob, compressedTargetBlob, diffOptions);
  // The size of the decompressed target is stored in its ZSTD frame header.
  auto targetSize = ZstdWrapper::tryToGetUncompressedSize(
      compressedTargetBlob.data(), compressedTargetBlob.size());
  AD_CORRECTNESS_CHECK(std::holds_alternative<size_t>(targetSize));
  auto applied = blobDiff::applyBlobDiffToCompressedBase(
      compressedBaseBlob, diffFile,
      ad_utility::MemorySize::bytes(std::get<size_t>(targetSize)),
      config.blobCompressionLevel_);
  // The diff was just computed from exactly these bytes, so applying it can
  // only fail if `computeBlobDiff` or `applyBlobDiffToCompressedBase` is
  // broken.
  AD_CORRECTNESS_CHECK(
      !std::holds_alternative<blobDiff::BlobDiffError>(applied), [&applied] {
        return absl::StrCat(
            "Self-check failed: the diff file cannot be applied to the base "
            "compressed blob: ",
            std::get<blobDiff::BlobDiffError>(applied).message_);
      });
  if (!sameBytes(std::get<std::vector<char>>(applied), compressedTargetBlob)) {
    throw std::runtime_error{
        "Self-check failed: applying the diff file to the base compressed "
        "blob does not yield the target compressed blob byte for byte."};
  }
  return diffFile;
}

// Set the `statistics_` and the `applicationCost_` of the `result`, whose
// `diffFile_` applies to the `compressedBaseBlob`.
void setStatistics(BlobDiffProducer::WeeklyResult& result,
                   ql::span<const char> compressedBaseBlob) {
  result.applicationCost_ =
      blobDiff::costOfApplyingBlobDiff(compressedBaseBlob, result.diffFile_);
  result.statistics_ =
      absl::StrCat(blobDiff::describeBlobDiff(result.diffFile_), "\n",
                   result.applicationCost_.toString());
}

// Implement `BlobDiffProducer::step`. In case of an error, do not roll back
// the persisted delta triples and do not remove the files of an unfinished
// rotation, both are done by the caller.
BlobDiffProducer::WeeklyResult stepImpl(const BlobDiffConfig& config,
                                        const std::string& newTurtleFile,
                                        const StatePaths& paths,
                                        bool forceCompaction,
                                        const nlohmann::json& oldState) {
  BlobDiffProducer::WeeklyResult result;
  Qlever qlever{engineConfigOf(paths)};

  // Compute the changes of the data as delta triples, and apply them (which
  // also clears the caches).
  //
  // TODO<joka921> Pass the parser settings of the index build. They are
  // currently not stored in the index (see the `TODO` at
  // `blobDiff::computeTripleDelta`), so the defaults are used.
  auto delta = blobDiff::computeTripleDelta(paths.currentTurtle_, newTurtleFile,
                                            qlever.indexSnapshot(), {});
  result.numInsertedTriples_ = delta.toInsert_.size();
  result.numDeletedTriples_ = delta.toDelete_.size();
  qlever.applyTripleDelta(std::move(delta));

  blobDiff::pinAllQueries(qlever, config);

  // The base is the previous blob, loaded into an instance without index.
  auto previousBlob = readBinaryFile(paths.currentBlob_);
  Qlever base{EngineConfig{}, /*skipLoading=*/true};
  base.deserializeVocabAndNamedCacheFromCompressedBlob(previousBlob);

  BlobSerializationConfig serializationConfig;
  serializationConfig.excludedEntryRegexes_ = config.excludedEntryRegexes_;
  size_t maxSegments = forceCompaction ? 1 : config.maxGeoSegments_;
  double maxDeadRatio = forceCompaction ? 0.0 : config.maxDeadShapeRatio_;
  serializationConfig.incremental_ = BlobSerializationConfig::IncrementalBase{
      &base, maxSegments, maxDeadRatio};
  serializationConfig.compressionLevel_ = config.blobCompressionLevel_;
  serializationConfig.sectioned_ = sectionedBlobOptions(config, previousBlob);
  result.blob_ =
      qlever.serializeVocabAndNamedCacheToCompressedBlob(serializationConfig);

  result.diffFile_ = computeVerifiedDiff(config, previousBlob, result.blob_);
  setStatistics(result, previousBlob);

  // Rotate the state. First write both new files completely next to the
  // current ones, then move them into place. A failure while writing (for
  // example because the disk is full) thus leaves the state of the previous
  // week unchanged (the caller removes the files that were already written).
  writeFileAtomically(paths.nextBlob_, result.blob_);
  copyFileAtomically(newTurtleFile, paths.nextTurtle_);
  fs::rename(paths.nextBlob_, paths.currentBlob_);
  fs::rename(paths.nextTurtle_, paths.currentTurtle_);
  writeState(paths, config, oldState.at("week").get<size_t>() + 1,
             oldState.at("createdAt").get<std::string>(), result.blob_.size(),
             result.diffFile_.size());
  return result;
}

}  // namespace

// _____________________________________________________________________________
std::vector<char> BlobDiffProducer::init(const BlobDiffConfig& config,
                                         const std::string& turtleFile,
                                         const std::string& stateDir) {
  StatePaths paths{stateDir};
  auto settingsJson = config.readSettingsJson();
  throwIfParserSettingsAreNotDefault(settingsJson);
  if (fs::exists(paths.dir_) &&
      fs::directory_iterator{paths.dir_} != fs::directory_iterator{}) {
    throw std::runtime_error{absl::StrCat(
        "The state directory ", stateDir,
        " is not empty. Refusing to overwrite an existing state.")};
  }
  fs::create_directories(paths.indexDir_);

  IndexBuilderConfig indexConfig;
  indexConfig.baseName_ = paths.indexBaseName_;
  indexConfig.inputFiles_.push_back(
      {turtleFile, Filetype::Turtle, std::nullopt});
  indexConfig.vocabType_ = config.vocabularyType_;
  if (config.numThreads_.has_value()) {
    indexConfig.numThreads_ = config.numThreads_.value();
  }
  indexConfig.blankNodeIriRegexes_ = config.blankNodeIriRegexes_;
  indexConfig.prefixesForIdEncodedIris_ = config.prefixesForIdEncodedIris_;
  indexConfig.settingsJson_ = std::move(settingsJson);
  Qlever::buildIndex(indexConfig);

  Qlever qlever{engineConfigOf(paths)};
  blobDiff::pinAllQueries(qlever, config);
  auto blob = serializeWithoutBase(qlever, config);

  writeFileAtomically(paths.currentBlob_, blob);
  copyFileAtomically(turtleFile, paths.currentTurtle_);
  writeState(paths, config, 0, std::nullopt, blob.size(), 0);
  return blob;
}

// _____________________________________________________________________________
BlobDiffProducer::WeeklyResult BlobDiffProducer::step(
    const BlobDiffConfig& config, const std::string& newTurtleFile,
    const std::string& stateDir, bool forceCompaction) {
  StatePaths paths{stateDir};
  auto state = readState(paths, config);
  // The delta triples are persisted by the update, so remember the previous
  // ones, and restore them if the step fails, such that the state stays
  // consistent with `current.ttl` and `current.blob`.
  fs::path backup = paths.updateTriples_;
  backup += ".backup";
  bool hadUpdates = fs::exists(paths.updateTriples_);
  if (hadUpdates) {
    copyFileAtomically(paths.updateTriples_, backup);
  }
  absl::Cleanup removeTemporaryFiles = [&backup, &paths] {
    ql::error_code ec;
    fs::remove(backup, ec);
    fs::remove(paths.nextBlob_, ec);
    fs::remove(paths.nextTurtle_, ec);
  };
  try {
    return stepImpl(config, newTurtleFile, paths, forceCompaction, state);
  } catch (...) {
    if (hadUpdates) {
      copyFileAtomically(backup, paths.updateTriples_);
    } else {
      ql::error_code ec;
      fs::remove(paths.updateTriples_, ec);
    }
    throw;
  }
}

// _____________________________________________________________________________
BlobDiffProducer::WeeklyResult BlobDiffProducer::diffBetween(
    const BlobDiffConfig& config, ql::span<const char> compressedBaseBlob,
    ql::span<const char> compressedTargetBlob) {
  WeeklyResult result;
  result.blob_.assign(compressedTargetBlob.begin(), compressedTargetBlob.end());
  result.diffFile_ =
      computeVerifiedDiff(config, compressedBaseBlob, compressedTargetBlob);
  setStatistics(result, compressedBaseBlob);
  return result;
}

// _____________________________________________________________________________
std::string BlobDiffProducer::inspect(
    ql::span<const char> blob, std::optional<ql::span<const char>> diffFile) {
  auto bytes = decompressOrThrow(blob);
  ql::span<const char> span{bytes.data(), bytes.size()};
  auto checksum =
      blobDiff::blobChecksum(span, blobDiff::BlobChecksumType::sha256);
  std::string result =
      absl::StrCat("Blob: ", blob.size(), " bytes compressed, ", bytes.size(),
                   " bytes decompressed, SHA-256 of the decompressed blob ",
                   absl::StrJoin(checksum, "", ad_utility::hexFormatter));
  if (blobCompression::isSectionedBlob(blob)) {
    absl::StrAppend(&result, ", ",
                    blobCompression::describeSectionedBlob(blob));
  }
  if (diffFile.has_value() && blobDiff::isSectionedBlobDiff(diffFile.value())) {
    std::string description;
    try {
      description = blobDiff::describeBlobDiff(diffFile.value());
    } catch (const std::exception& e) {
      absl::StrAppend(&result, "\nThe diff file is invalid: ", e.what());
      return result;
    }
    // A sectioned diff identifies its base by the hashes of all its sections,
    // which are only known after reading the base. Applying the diff is cheap
    // (and validates it completely), so the diff is simply applied.
    auto applied = blobDiff::applyBlobDiffToCompressedBase(
        blob, diffFile.value(), ad_utility::MemorySize::max());
    const auto* error = std::get_if<blobDiff::BlobDiffError>(&applied);
    absl::StrAppend(
        &result, "\n", description, "\nThe diff ",
        error == nullptr
            ? "applies to this blob."
            : absl::StrCat("does not apply to this blob: ", error->message_));
    return result;
  }
  if (diffFile.has_value()) {
    // Only the header is inspected, nothing is allocated.
    auto header = blobDiff::readBlobDiffHeader(diffFile.value(),
                                               ad_utility::MemorySize::max());
    if (const auto* error = std::get_if<blobDiff::BlobDiffError>(&header)) {
      absl::StrAppend(&result, "\nThe diff file is invalid: ", error->message_);
      return result;
    }
    const auto& validHeader = std::get<blobDiff::BlobDiffHeader>(header);
    // Without checksums, only the sizes can be compared.
    auto diffChecksum =
        validHeader.checksumType_ == blobDiff::BlobChecksumType::sha256
            ? checksum
            : blobDiff::blobChecksum(span, validHeader.checksumType_);
    auto matches = [&bytes, &diffChecksum](uint64_t size,
                                           const auto& expectedChecksum) {
      return size == bytes.size() && expectedChecksum == diffChecksum;
    };
    bool hasChecksums =
        validHeader.checksumType_ != blobDiff::BlobChecksumType::none;
    std::string_view relation =
        matches(validHeader.targetSize_, validHeader.targetChecksum_)
            ? (hasChecksums ? "yields this blob"
                            : "probably yields this blob (same size)")
        : matches(validHeader.baseSize_, validHeader.baseChecksum_)
            ? (hasChecksums ? "applies to this blob"
                            : "probably applies to this blob (same size)")
            : "is unrelated to this blob";
    absl::StrAppend(&result, "\n", blobDiff::describeBlobDiff(diffFile.value()),
                    "\nThe diff ", relation, ".");
  }
  return result;
}

}  // namespace qlever
