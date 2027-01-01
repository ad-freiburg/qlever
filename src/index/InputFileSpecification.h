// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_INPUTFILESPECIFICATION_H
#define QLEVER_SRC_INDEX_INPUTFILESPECIFICATION_H

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <variant>

#include "backports/asio.h"
#include "parser/AsyncBlockSource.h"
#include "util/ParsedIri.h"
#include "util/http/MediaTypes.h"
#include "util/memorySize/MemorySize.h"

namespace qlever {

// An enum to distinguish between `Turtle`, `NQuad` and TriG files.
enum class Filetype { Turtle, NQuad, TriG };

// Convert a `MediaType` (typically parsed from an HTTP `Content-Type` header)
// to a `Filetype` (typically used for selecting an RDF parser). Return
// `nullopt` for any `MediaType` that isn't a supported RDF input format (e.g.
// `json`, or `csv`).
std::optional<Filetype> filetypeFromMediaType(ad_utility::MediaType mediaType);

// Return the `file:` IRI (RFC 8089) of the local file at `path` (without angle
// brackets), for example `file:///data/my%20file.ttl` for `/data/my file.ttl`.
// This can be used as the base IRI of the file (see
// `InputFileSpecification::baseIri_`). Throw in the reduced feature set for
// C++17, which lacks `Boost::url`.
//
// A relative `path` is made absolute with respect to the current working
// directory, and `.` and `..` segments are removed. All characters that are
// not allowed in the path of an IRI, as well as all non-ASCII characters, are
// percent-encoded.
//
// NOTE: The `.` and `..` segments are removed lexically, symbolic links are
// not resolved. For `link/../x.ttl`, where `link` is a symbolic link to
// another directory, the IRI therefore names `x.ttl` next to `link`, and not
// the file that is actually read.
std::string fileIriFromPath(std::string_view path);

// Specify a single input file or stream for the index builder. The source of
// bytes is either a filename or a factory that produces an `AsyncBlockSource`.
struct InputFileSpecification {
  // A factory that, when called, creates a ready-to-use `AsyncBlockSource`.
  // The `any_io_executor` is the executor on which I/O will be dispatched, the
  // `MemorySize` is the preferred blocksize, and the `string_view` is a
  // descriptor of the resource used for logging and debugging.
  using AsyncBlockSourceFactory =
      std::function<std::unique_ptr<qlever::parser::AsyncBlockSource>(
          const ql::any_io_executor&, ad_utility::MemorySize,
          std::string_view)>;

  struct BufferFactoryAndDescription {
    AsyncBlockSourceFactory bufferFactory_;
    std::string description_;
  };
  // The byte source: either a filename or a factory.
  std::variant<std::string, BufferFactoryAndDescription> source_;

  Filetype filetype_;
  // All triples that don't have a dedicated graph (either because the input
  // format is N-Triples or Turtle, or because the corresponding line in the
  // N-Quads format has no explicit graph) will be stored in this graph. The
  // graph has to be specified without angle brackets. If set to `nullopt`, the
  // global default graph will be used.
  std::optional<std::string> defaultGraph_;

  // If set to `true`, then the parallel RDF parser will be used for this file.
  // This always works for N-Triples and N-Quads files, and for well-behaved
  // Turtle files with all prefixes at the beginning and no multiline literals.
  // Not supported for TriG files, see
  // `RdfAsyncMultifileParser::makeFileParser`.
  bool parseInParallel_ = false;

  // Remember if the value for parallel parsing was set explicitly (via the
  // command line).
  bool parseInParallelSetExplicitly_ = false;

  // The initial base IRI (without angle brackets), against which the relative
  // IRIs of this input are resolved until the input declares its own base IRI
  // (via `@base` or `BASE`). It must be absolute. If not set, relative IRIs
  // are kept as they are. Also see `fileIriFromPath`.
  std::optional<qlever::util::ParsedIri> baseIri_ = std::nullopt;

  // Return the filename/description for the `source_`.
  const std::string& filename() const {
    return std::visit(
        [](const auto& arg) -> const auto& {
          if constexpr (ad_utility::isSimilar<std::string, decltype(arg)>) {
            return arg;
          } else {
            return arg.description_;
          }
        },
        source_);
  }

  // Create and return an `AsyncBlockSource` for this spec. For filename-based
  // specs, a `FileBlockSource` with the given `exec` and `blocksize` is
  // returned. For factory-based specs, the factory is called.
  std::unique_ptr<qlever::parser::AsyncBlockSource> makeAsyncBlockSource(
      const ql::any_io_executor& exec, ad_utility::MemorySize blocksize) const {
    if (std::holds_alternative<std::string>(source_)) {
      return std::make_unique<qlever::parser::FileBlockSource>(
          exec, blocksize, std::get<std::string>(source_));
    }
    auto& [factory, description] =
        std::get<BufferFactoryAndDescription>(source_);
    return factory(exec, blocksize, description);
  }
};
}  // namespace qlever

#endif  // QLEVER_SRC_INDEX_INPUTFILESPECIFICATION_H
