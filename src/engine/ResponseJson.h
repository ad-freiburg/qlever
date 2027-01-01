// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2026 Tomas Damek <tomas.damek@email.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_RESPONSEJSON_H
#define QLEVER_SRC_ENGINE_RESPONSEJSON_H

#include <optional>
#include <string>

#include "engine/NamedResultCache.h"
#include "engine/QueryExecutionContext.h"
#include "index/Index.h"
#include "index/IndexSwap.h"
#include "util/ParseException.h"
#include "util/Timer.h"
#include "util/json.h"

// Compose the JSON response bodies for `Server`'s HTTP endpoints: index and
// cache statistics, the result of an index rebuild, and error responses for
// failed queries and updates.
namespace responseJson {
using nlohmann::json;

// Compose the response for the `?cmd=stats` endpoint (and for the endpoints
// that set the index resp. text index description): name, git hash, and
// version of the index and server, as well as counts of predicates,
// subjects, objects, and triples.
json composeIndexStats(const Index& index);

// Compose the response for the `?cmd=cache-stats` endpoint, as well as the
// `?cmd=clear-cache`, `?cmd=clear-cache-complete`, and
// `?cmd=clear-named-cache` endpoints (which return the cache stats after
// clearing): the number and total size of pinned and unpinned cache
// entries.
json composeCacheStats(const QueryResultCache& cache,
                       const NamedResultCache& namedResultCache);

// Compose the response for the `?cmd=rebuild-index` endpoint after a
// successful rebuild with the given `IndexSwapConfig`: a human-readable
// message plus the directory to which the old index was retired (the resolved
// value of the `rebuild-previous-index-dir` command parameter, which the
// client does not know when the default was used). If `swappedIn` is `false`
// (see the parameter `rebuild-target-dir`), the response instead names the
// directory in which the rebuilt index was left.
json composeRebuildSuccess(const qlever::IndexSwapConfig& config,
                           bool swappedIn = true);

// Compose the JSON error response sent to the client when processing a
// query or an update fails: the (truncated) operation string, the error
// message, the elapsed time, and (if available and not truncated) the
// location of the error inside the operation string.
json composeError(
    const std::string& query, const std::string& errorMsg,
    const ad_utility::Timer& requestTimer,
    const std::optional<ExceptionMetadata>& metadata = std::nullopt);

}  // namespace responseJson

#endif  // QLEVER_SRC_ENGINE_RESPONSEJSON_H
