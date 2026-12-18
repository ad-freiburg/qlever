// Copyright 2025, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include "engine/QueryExecutionContext.h"

#include "engine/SortHelpers.h"
#include "global/RuntimeParameters.h"
#include "util/Exception.h"

using namespace std::chrono_literals;

// _____________________________________________________________________________
bool QueryCacheKeyVariantTraits::satisfies(const QueryCacheKey& entryKey,
                                           const QueryCacheKey& requestedKey) {
  return qlever::sortHelpers::isSortedBy(entryKey.sortedOn_,
                                         requestedKey.sortedOn_);
}

// _____________________________________________________________________________
QueryCacheKey QueryCacheKeyVariantTraits::storageKey(
    const QueryCacheKey& requestedKey, const CacheValue& value) {
  return {requestedKey.key_, requestedKey.locatedTriplesSnapshotIndex_,
          value.resultTable().sortedBy()};
}

// _____________________________________________________________________________
SortConfig QueryExecutionContext::makeSortConfig(
    qlever::Executor executor,
    ad_utility::SharedCancellationHandle cancellationHandle) {
  size_t numTasks =
      getRuntimeParameter<&RuntimeParameters::sortNumTasksInFlight_>();
  AD_CORRECTNESS_CHECK(numTasks > 0);
  return {std::move(executor),
          static_cast<uint32_t>(
              std::min<size_t>(numTasks, std::numeric_limits<uint32_t>::max())),
          std::move(cancellationHandle)};
}

// _____________________________________________________________________________
bool QueryExecutionContext::areWebSocketUpdatesEnabled() {
  return getRuntimeParameter<&RuntimeParameters::websocketUpdatesEnabled_>();
}

// _____________________________________________________________________________
std::chrono::milliseconds QueryExecutionContext::websocketUpdateInterval() {
  return getRuntimeParameter<&RuntimeParameters::websocketUpdateInterval_>();
}

// _____________________________________________________________________________
QueryExecutionContext::QueryExecutionContext(
    std::shared_ptr<const Index> index, QueryResultCache* const cache,
    ad_utility::AllocatorWithLimit<Id> allocator,
    NamedResultCache* namedResultCache,
    std::shared_ptr<MaterializedViewsManager> materializedViewsManager,
    qlever::Executor executor, std::function<void(std::string)> updateCallback,
    const bool pinSubtrees, const bool pinResult,
    const DisableCaching disableCaching, bool disableMaterializedViewRewriting,
    ad_utility::SharedCancellationHandle cancellationHandle)
    : _pinSubtrees(pinSubtrees),
      _pinResult(pinResult),
      _index(std::move(index)),
      _subtreeCache(cache),
      _allocator(std::move(allocator)),
      updateCallback_(std::move(updateCallback)),
      namedResultCache_(namedResultCache),
      materializedViewsManager_(std::move(materializedViewsManager)),
      executor_(std::move(executor)),
      cancellationHandle_(std::move(cancellationHandle)) {
  disableCaching_ = [disableCaching]() {
    if (disableCaching == DisableCaching::True) {
      return true;
    } else if (disableCaching == DisableCaching::False) {
      return false;
    } else {
      AD_CORRECTNESS_CHECK(disableCaching ==
                           DisableCaching::FromRuntimeParameter);
      return getRuntimeParameter<&RuntimeParameters::disableCaching_>();
    }
  }();
  // This is a separate function call to also take into account the runtime
  // parameter.
  setDisableMaterializedViewRewriting(disableMaterializedViewRewriting);
  AD_CORRECTNESS_CHECK(cache != nullptr);
  AD_CORRECTNESS_CHECK(namedResultCache != nullptr);
  AD_CORRECTNESS_CHECK(materializedViewsManager_ != nullptr);
  AD_CONTRACT_CHECK(static_cast<bool>(executor_));
  AD_CONTRACT_CHECK(cancellationHandle_ != nullptr);
}

// _____________________________________________________________________________
void QueryExecutionContext::signalQueryUpdate(
    const RuntimeInformation& runtimeInformation,
    RuntimeInformation::SendPriority sendPriority) const {
  auto now = std::chrono::steady_clock::now();

  auto enoughTimeSinceLastUpdate = [this, &now]() {
    // note: the involved numbers are all signed, and `now` is initialized to
    // `time_point::min()`, so we can't use `now - lastWebsocketUpdate_` (which
    // would be more intuitive), because it would overflow in the first step.
    // The current code only overflows if we are near the end of (representable)
    // time.
    return (lastWebsocketUpdate_ + websocketUpdateInterval()) <= now;
  };

  if (sendPriority == RuntimeInformation::SendPriority::Always ||
      enoughTimeSinceLastUpdate()) {
    lastWebsocketUpdate_ = now;
    nlohmann::ordered_json json(runtimeInformation);
    if (queryPlanningInfo_.has_value()) {
      json["meta"] = queryPlanningInfo_.value();
    }
    updateCallback_(json.dump());
  }
}

// _____________________________________________________________________________
void QueryExecutionContext::setDisableMaterializedViewRewriting(
    bool disableMaterializedViewRewriting) {
  disableMaterializedViewRewriting_ =
      !getRuntimeParameter<
          &RuntimeParameters::enableMaterializedViewQueryRewrite_>() ||
      disableMaterializedViewRewriting;
}
