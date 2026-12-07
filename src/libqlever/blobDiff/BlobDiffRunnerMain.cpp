// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// The command line runner `qlever-blob-diff` for the blob diff workflow (see
// `BlobDiffProducer.h` for the scenario). It is mostly an example of how to use
// the blob diff pipeline. Real deployments will probably write their own
// tooling around `BlobDiffProducer` (on the producer side) and
// `blobDiff::applyBlobDiffToCompressedBase` (on the consumer side), for example
// for scheduling the updates and for transferring and storing the blobs and
// diff files. The commands are:
//  `init`: Build the state directory from the first Turtle file and write the
//    first blob (see `BlobDiffProducer::init`).
//  `diff`: Apply the next Turtle file to the state directory, and write the
//    diff file and optionally the new blob (see `BlobDiffProducer::step`).
//  `diff-blobs`: Compute the diff file between two arbitrary blobs of the same
//    state directory, for example for a consumer that skipped an update (see
//    `BlobDiffProducer::diffBetween`).
//  `apply`: The consumer side, apply a diff file to a blob.
//  `inspect`: Describe a blob, and optionally a diff file and how it relates to
//    the blob (see `BlobDiffProducer::inspect`).

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <boost/program_options.hpp>
#include <iostream>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

#include "backports/filesystem.h"
#include "libqlever/blobDiff/BlobDiff.h"
#include "libqlever/blobDiff/BlobDiffProducer.h"
#include "util/FilesystemHelpers.h"

namespace po = boost::program_options;
using qlever::BlobDiffConfig;
using qlever::BlobDiffProducer;
using qlever::util::readBinaryFile;
using qlever::util::writeFileAtomically;

namespace {
constexpr std::string_view usage =
    "Usage: qlever-blob-diff <command> [options]\n"
    "Commands:\n"
    "  init     --config C --turtle T --state-dir S [--blob-out FILE]\n"
    "  diff     --config C --state-dir S --turtle T --diff-out FILE\n"
    "           [--blob-out FILE] [--compact]\n"
    "  diff-blobs --config C --base BLOB --target BLOB --diff-out FILE\n"
    "  apply    --base BLOB --diff DIFF --out BLOB [--compression-level N]\n"
    "  inspect  --blob BLOB [--diff DIFF]\n";

// Parse the options of a command. The first argument (the command itself) is
// skipped.
po::variables_map parse(const po::options_description& options, int argc,
                        char** argv) {
  po::variables_map map;
  po::store(po::parse_command_line(argc - 1, argv + 1, options), map);
  po::notify(map);
  return map;
}

// Print the sizes (in bytes) of a new blob and its diff.
void printSizes(size_t blobSize, size_t diffSize) {
  std::cout << absl::StrFormat(
      "Compressed blob: %d bytes\nDiff file: %d bytes\nDiff/blob ratio: "
      "%.4f\n",
      blobSize, diffSize,
      blobSize == 0 ? 0.0 : static_cast<double>(diffSize) / blobSize);
}

// Throw if the directory of the output file `path` does not exist. A `diff`
// changes the state directory and keeps neither the previous blob nor the diff
// there, so a diff that cannot be written in the end would be lost.
void checkDirectoryOfOutputFile(const std::string& path) {
  auto directory = ql::filesystem::absolute(path).parent_path();
  if (!ql::filesystem::is_directory(directory)) {
    throw std::runtime_error{absl::StrCat("The directory of the output file ",
                                          path, " does not exist.")};
  }
}

int runInit(int argc, char** argv) {
  std::string configFile, turtle, stateDir, blobOut;
  po::options_description options{"init options"};
  options.add_options()("config", po::value(&configFile)->required(),
                        "The YAML config.")(
      "turtle", po::value(&turtle)->required(), "The Turtle file of week 0.")(
      "state-dir", po::value(&stateDir)->required(),
      "The (empty) state directory.")("blob-out", po::value(&blobOut),
                                      "Also write the blob to this file.");
  parse(options, argc, argv);
  auto config = BlobDiffConfig::fromFile(configFile);
  auto blob = BlobDiffProducer::init(config, turtle, stateDir);
  if (!blobOut.empty()) {
    writeFileAtomically(blobOut, blob);
  }
  std::cout << "Initialized the state directory " << stateDir << "\n"
            << "Compressed blob: " << blob.size() << " bytes\n";
  return 0;
}

int runDiff(int argc, char** argv) {
  std::string configFile, turtle, stateDir, diffOut, blobOut;
  po::options_description options{"diff options"};
  options.add_options()("config", po::value(&configFile)->required(),
                        "The YAML config.")(
      "state-dir", po::value(&stateDir)->required(), "The state directory.")(
      "turtle", po::value(&turtle)->required(),
      "The Turtle file of the new week.")(
      "diff-out", po::value(&diffOut)->required(), "Write the diff file here.")(
      "blob-out", po::value(&blobOut), "Also write the new blob here.")(
      "compact", po::bool_switch(),
      "Rebuild the geo indices as a single segment (larger diff).");
  auto map = parse(options, argc, argv);
  checkDirectoryOfOutputFile(diffOut);
  if (!blobOut.empty()) {
    checkDirectoryOfOutputFile(blobOut);
  }
  auto config = BlobDiffConfig::fromFile(configFile);
  auto result = BlobDiffProducer::step(config, turtle, stateDir,
                                       map["compact"].as<bool>());
  writeFileAtomically(diffOut, result.diffFile_);
  if (!blobOut.empty()) {
    writeFileAtomically(blobOut, result.blob_);
  }
  std::cout << "Inserted triples: " << result.numInsertedTriples_
            << "\nDeleted triples: " << result.numDeletedTriples_ << "\n"
            << result.statistics_ << "\n";
  printSizes(result.blob_.size(), result.diffFile_.size());
  return 0;
}

int runDiffBlobs(int argc, char** argv) {
  std::string configFile, base, target, diffOut;
  po::options_description options{"diff-blobs options"};
  options.add_options()("config", po::value(&configFile)->required(),
                        "The YAML config (for the options of the diff).")(
      "base", po::value(&base)->required(),
      "The blob that the diff applies to.")("target",
                                            po::value(&target)->required(),
                                            "The blob that the diff yields.")(
      "diff-out", po::value(&diffOut)->required(), "Write the diff file here.");
  parse(options, argc, argv);
  auto config = BlobDiffConfig::fromFile(configFile);
  auto result = BlobDiffProducer::diffBetween(config, readBinaryFile(base),
                                              readBinaryFile(target));
  writeFileAtomically(diffOut, result.diffFile_);
  std::cout << result.statistics_ << "\n";
  printSizes(result.blob_.size(), result.diffFile_.size());
  return 0;
}

int runApply(int argc, char** argv) {
  std::string base, diff, out;
  int compressionLevel = qlever::defaultBlobCompressionLevel;
  po::options_description options{"apply options"};
  options.add_options()("base", po::value(&base)->required(),
                        "The previous blob.")(
      "diff", po::value(&diff)->required(), "The diff file.")(
      "out", po::value(&out)->required(), "Write the new blob here.")(
      "compression-level", po::value(&compressionLevel),
      "The ZSTD compression level of the new blob. It has to be the "
      "`blob.compressionLevel` of the config of the producer to reproduce its "
      "blob byte for byte. Ignored for a sectioned diff, whose new blob "
      "always is the blob of the producer byte for byte.");
  parse(options, argc, argv);
  // The runner is used on trusted files, so the size of the target is not
  // limited.
  auto result = qlever::blobDiff::applyBlobDiffToCompressedBase(
      readBinaryFile(base), readBinaryFile(diff), ad_utility::MemorySize::max(),
      compressionLevel);
  if (const auto* error =
          std::get_if<qlever::blobDiff::BlobDiffError>(&result)) {
    std::cerr << "Error: " << error->message_ << std::endl;
    return 1;
  }
  const auto& blob = std::get<std::vector<char>>(result);
  writeFileAtomically(out, blob);
  std::cout << "Wrote the new blob (" << blob.size() << " bytes) to " << out
            << "\n";
  return 0;
}

int runInspect(int argc, char** argv) {
  std::string blob, diff;
  po::options_description options{"inspect options"};
  options.add_options()("blob", po::value(&blob)->required(), "The blob.")(
      "diff", po::value(&diff),
      "A diff file that yields or applies to the blob.");
  parse(options, argc, argv);
  auto blobBytes = readBinaryFile(blob);
  std::optional<std::vector<char>> diffBytes;
  if (!diff.empty()) {
    diffBytes = readBinaryFile(diff);
  }
  std::optional<ql::span<const char>> diffSpan;
  if (diffBytes.has_value()) {
    diffSpan = ql::span<const char>{diffBytes->data(), diffBytes->size()};
  }
  std::cout << BlobDiffProducer::inspect(blobBytes, diffSpan) << "\n";
  return 0;
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    std::cerr << usage;
    return 1;
  }
  std::string command = argv[1];
  try {
    if (command == "init") {
      return runInit(argc, argv);
    } else if (command == "diff") {
      return runDiff(argc, argv);
    } else if (command == "diff-blobs") {
      return runDiffBlobs(argc, argv);
    } else if (command == "apply") {
      return runApply(argc, argv);
    } else if (command == "inspect") {
      return runInspect(argc, argv);
    }
    std::cerr << "Unknown command \"" << command << "\"\n" << usage;
    return 1;
  } catch (const std::exception& e) {
    std::cerr << "Error: " << e.what() << std::endl;
    return 1;
  }
}
