// Copyright 2015 - 2026 The QLever Authors, in particular:
//
// 2015 - 2017 Björn Buchhold, UFR
// 2020 - 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2022 - 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2024 - 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

#include "engine/Server.h"

#include <absl/functional/bind_front.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <atomic>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "backports/filesystem.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/GraphStoreProtocol.h"
#include "engine/HttpApiHelpers.h"
#include "engine/HttpError.h"
#include "engine/MaterializedViews.h"
#include "engine/QueryExecutionContext.h"
#include "engine/QueryPlanner.h"
#include "engine/ResponseJson.h"
#include "engine/SparqlProtocol.h"
#include "engine/UpdateMetadata.h"
#include "global/RuntimeParameters.h"
#include "libqlever/Qlever.h"
#include "parser/ParsedQuery.h"
#include "parser/SparqlParser.h"
#include "util/AsioHelpers.h"
#include "util/Exception.h"
#include "util/FairShareExecutor.h"
#include "util/ParseException.h"
#include "util/ParseableDuration.h"
#include "util/QueryEventLog.h"
#include "util/ResourceMonitor.h"
#include "util/TimeTracer.h"
#include "util/TransparentFunctors.h"
#include "util/TypeTraits.h"
#include "util/http/HttpServer.h"
#include "util/http/HttpUtils.h"
#include "util/http/ResponseMiddleware.h"
#include "util/http/UrlParser.h"
#include "util/http/websocket/MessageSender.h"
#include "util/memorySize/MemorySize.h"

using namespace std::string_literals;
using namespace ad_utility::url_parser::sparqlOperation;
using namespace ad_utility::metrics;

template <typename T>
using Awaitable = Server::Awaitable<T>;
using ad_utility::MediaType;

// _____________________________________________________________________________
Server::Server(
    unsigned short port, size_t numThreads, std::string accessToken,
    const qlever::EngineConfig& config, bool noAccessCheck,
    std::shared_ptr<ad_utility::metrics::MetricsReader> metricsReader,
    std::shared_ptr<ad_utility::IndexRebuildIdTracker> indexRebuildIdTracker)
    : qlever_(config),
      numThreads_(numThreads),
      port_(port),
      accessToken_(std::move(accessToken)),
      noAccessCheck_(noAccessCheck),
      queryThreadPool_{numThreads},
      rebuildIndexStrategy_(config.rebuildIndexStrategy_),
      keepPreviousIndexDirs_(config.keepPreviousIndexDirs_),
      metricsReader_(std::move(metricsReader)),
      indexRebuildIdTracker_(
          indexRebuildIdTracker
              ? std::move(indexRebuildIdTracker)
              : std::make_shared<ad_utility::IndexRebuildIdTracker>()) {
  AD_LOG_INFO << "Initializing server ..." << std::endl;

  initializeServerMetrics(config.memoryLimit_);

  if (noAccessCheck_) {
    AD_LOG_INFO << "No access token required for restricted API calls"
                << std::endl;
  } else {
    AD_LOG_INFO << "Access token for restricted API calls is \"" << accessToken_
                << "\"" << std::endl;
  }
}

// _____________________________________________________________________________
void Server::throwIfLoadedFromBlob(std::string_view operation) const {
  if (qlever().isLoadedFromBlob()) {
    throw HttpError(
        boost::beast::http::status::bad_request,
        absl::StrCat(operation,
                     " is not supported, because the index of this server was "
                     "loaded from a blob (`--read-from-blob-file`) and has no "
                     "permutations and no files on disk"));
  }
}

// _____________________________________________________________________________
void Server::initializeServerMetrics(
    std::optional<ad_utility::MemorySize> memoryLimit) {
  metrics_ = std::make_unique<ServerMetrics>(
      [this]() {
        auto counts = indexAndViewsSnapshot()
                          ->index_.deltaTriplesManager()
                          .getCurrentLocatedTriplesSharedState()
                          ->counts_;
        AD_CORRECTNESS_CHECK(counts.has_value());
        return counts.value();
      },
      [this]() -> int64_t { return allocator().amountMemoryLeft().getBytes(); },
      [this]() -> int64_t {
        return (cache().nonPinnedSize() + cache().pinnedSize()).getBytes();
      },
      [this]() -> int64_t { return cache().getMaxSize().getBytes(); },
      [this]() -> int64_t {
        return static_cast<int64_t>(rebuildInProgress_.load());
      },
      memoryLimit,
      [this]() -> int64_t {
        return indexAndViewsSnapshot()->index_.numTriples().normal;
      });
  metrics_->registerCallbacks();
}

// _____________________________________________________________________________
void Server::configureQueryEventLog(const ql::filesystem::path& path) {
  // One log, owned by a `shared_ptr` copied into both callbacks, so its
  // lifetime follows the callbacks (and thus the registry).
  auto log = std::make_shared<ad_utility::QueryEventLog>();
  log->setOutputFile(path);
  // One generic lambda for both events: serialize the info struct (via its
  // `to_json`) and push it; the log appends the trailing newline.
  auto logEvent = [log](const auto& info) {
    nlohmann::ordered_json line = info;
    log->push(line.dump());
  };
  queryRegistry_.addOnStart(logEvent);
  queryRegistry_.addOnEnd(std::move(logEvent));
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Server::ResponseT Server::reportHttpError(std::string_view message,
                                          http::status status,
                                          const RequestT& request,
                                          const MetricLabel& errorType) const {
  using namespace ad_utility::httpUtils;
  AD_LOG_ERROR << message << std::endl;
  metrics_->httpErrors_->Add(1, {errorType});
  return createHttpResponseFromString(std::string{message}, status, request,
                                      MediaType::textPlain);
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::handleHttpRequest(RequestT request, SendT& send) {
  using namespace ad_utility::httpUtils;

  auto sendWithAccessControlHeaders =
      [&send](ResponseT response,
              net::any_io_executor bodyExecutor) -> Awaitable<void> {
    response.set(http::field::access_control_allow_origin, "*");
    response.set(http::field::access_control_allow_headers, "*");
    response.set(http::field::access_control_allow_methods,
                 "GET, POST, OPTIONS");
    co_return co_await send(std::move(response), std::move(bodyExecutor));
  };

  if (request.method() == http::verb::options) {
    AD_LOG_INFO << std::endl;
    AD_LOG_INFO << "Request received via " << request.method()
                << ", allowing everything" << std::endl;
    co_return co_await sendWithAccessControlHeaders(
        createOkResponse("", request, MediaType::textPlain),
        co_await net::this_coro::executor);
  }

  // The C++ standard forbids a suspend point (`co_await`) inside a `catch`
  // block, so the actual `send` cannot happen here. Building the error
  // response, however, is synchronous and can happen right in the `catch`
  // block.
  std::optional<ResponseT> errorResponse;
  try {
    co_await process(request, sendWithAccessControlHeaders);
  } catch (const HttpError& e) {
    errorResponse =
        reportHttpError(e.what(), e.status(), request, HttpErrorType::http);
  } catch (const std::exception& e) {
    errorResponse = reportHttpError(e.what(), http::status::bad_request,
                                    request, HttpErrorType::internal);
  }
  if (errorResponse.has_value()) {
    co_return co_await sendWithAccessControlHeaders(
        std::move(errorResponse.value()), co_await net::this_coro::executor);
  }
}

// Explicit instantiation so that friend test code (`ServerForTesting`, the
// `IndexRebuilder` `FRIEND_TEST`s), which cannot see this template's
// definition, can call `handleHttpRequest` directly with a `MockSend` to
// capture the response instead of sending it.
template Server::Awaitable<void> Server::handleHttpRequest<
    Server::StringBodyRequest, Server::MockSend>(StringBodyRequest, MockSend&);

// _____________________________________________________________________________
std::function<Server::Awaitable<void>(const Server::StringBodyRequest&,
                                      tcp::socket)>
Server::makeWebSocketSessionSupplier(net::any_io_executor& ioExecutor) {
  AD_CONTRACT_CHECK(queryHub_.expired(),
                    "`queryHub_` has already been initialized; "
                    "`makeWebSocketSessionSupplier` must only be called once.");
  auto queryHub = std::make_shared<ad_utility::websocket::QueryHub>(ioExecutor);
  // Make sure the `queryHub` does not outlive the ioContext it has a
  // reference to, by only storing a `weak_ptr` in the `queryHub_`. Note: This
  // `weak_ptr` may only be converted back to a `shared_ptr` inside a task
  // running on the `io_context`.
  queryHub_ = queryHub;
  return [this, queryHub = std::move(queryHub)](
             const StringBodyRequest& request, tcp::socket socket) {
    return ad_utility::websocket::WebSocketSession::handleSession(
        *queryHub, queryRegistry_, request, std::move(socket));
  };
}

// _____________________________________________________________________________
void Server::run() {
  auto httpSessionHandler = [this](auto request, auto&& send) {
    return handleHttpRequest(std::move(request), AD_FWD(send));
  };

  // `HttpServer`'s constructor binds the socket synchronously; keep this as
  // the first statement in `run()` so a port already in use fails fast,
  // before any other startup work.
  auto httpServer =
      HttpServer{port_, "0.0.0.0", static_cast<int>(numThreads_),
                 std::move(httpSessionHandler),
                 absl::bind_front(&Server::makeWebSocketSessionSupplier, this)};

  AD_LOG_INFO << "The server is ready, listening for requests on port "
              << std::to_string(httpServer.getPort()) << " ..." << std::endl;

  // Start listening for connections on the server.
  httpServer.run();
}

// _____________________________________________________________________________
Server::TimeLimit Server::verifyUserSubmittedQueryTimeout(
    std::optional<std::string_view> userTimeout, bool accessTokenOk) const {
  auto defaultTimeout =
      getRuntimeParameter<&RuntimeParameters::defaultQueryTimeout_>();
  if (userTimeout.has_value()) {
    // Reject a timeout that cannot be parsed or is out of range.
    auto parseTimeout = [&userTimeout]() {
      try {
        return ad_utility::ParseableDuration<TimeLimit>::fromString(
            userTimeout.value());
      } catch (const std::runtime_error& e) {
        throw HttpError(boost::beast::http::status::bad_request, e.what());
      }
    };
    auto timeoutCandidate = parseTimeout();

    // Reject a timeout that is not strictly positive.
    //
    // NOTE: A negative timeout would pass the comparison with the default
    // timeout below. A large negative one would overflow in the conversion to
    // nanoseconds for the timer and become a timeout of many years.
    if (timeoutCandidate <= TimeLimit::zero()) {
      throw HttpError(
          boost::beast::http::status::bad_request,
          absl::StrCat("User submitted timeout '", userTimeout.value(),
                       "' must be strictly positive."));
    }
    if (timeoutCandidate > defaultTimeout && !accessTokenOk) {
      throw HttpError(
          boost::beast::http::status::forbidden,
          absl::StrCat(
              "User submitted timeout was higher than what is currently "
              "allowed by this instance (",
              defaultTimeout.toString(),
              "). Please use a valid-access token to override this server "
              "configuration."));
    }
    return timeoutCandidate;
  }
  return std::chrono::duration_cast<TimeLimit>(
      decltype(defaultTimeout)::DurationType{defaultTimeout});
}

// _____________________________________________________________________________
bool Server::determineUseDeltaTriples(
    std::optional<std::string_view> userValue) {
  if (!userValue.has_value()) {
    return getRuntimeParameter<&RuntimeParameters::useDeltaTriplesDefault_>();
  }
  if (userValue.value() != "true" && userValue.value() != "false") {
    throw HttpError(
        boost::beast::http::status::bad_request,
        absl::StrCat("The value of the parameter `use-delta-triples` must be "
                     "`true` or `false`, but is '",
                     userValue.value(), "'"));
  }
  return userValue.value() == "true";
}

// _____________________________________________
/// Special type of std::runtime_error used to indicate that there has been
/// a collision of query ids. This will happen when a HTTP client chooses an
/// explicit id that is currently already in use. In this case the server
/// will respond with HTTP status 409 Conflict and the client is encouraged
/// to re-submit their request with a different query id.
class QueryAlreadyInUseError : public std::runtime_error {
 public:
  explicit QueryAlreadyInUseError(std::string_view proposedQueryId)
      : std::runtime_error{"Query id '"s + proposedQueryId +
                           "' is already in use!"} {}
};

namespace {
// Return an executor for a single query, which runs at most
// `max-num-threads-per-query` tasks on the `executor` at the same time.
qlever::Executor makeQueryExecutor(const qlever::Executor& executor) {
  return ad_utility::makeFairShareClientExecutor(
      executor, ad_utility::FairShareClass::Foreground,
      getRuntimeParameter<&RuntimeParameters::maxNumThreadsPerQuery_>());
}
}  // namespace

// _____________________________________________________________________________
absl::AnyInvocable<void()> Server::cancelAfterDeadline(
    std::weak_ptr<ad_utility::CancellationHandle<>> cancellationHandle,
    TimeLimit timeLimit) {
  // The timer must not be moved once `async_wait` has registered a
  // `wait_op` against its implementation: the queued op references the
  // original impl by address, and moving the timer leaves the op
  // dangling in the scheduler's queue. Wrap in `shared_ptr` so the
  // timer object stays put.
  auto timer = std::make_shared<net::steady_timer>(timerExecutor_, timeLimit);

  timer->async_wait([cancellationHandle = std::move(cancellationHandle)](
                        const boost::system::error_code& error) {
    // The timer was cancelled via the returned callback.
    if (error == boost::asio::error::operation_aborted) {
      return;
    }
    if (auto pointer = cancellationHandle.lock()) {
      pointer->cancel(ad_utility::CancellationState::TIMEOUT);
    }
  });
  return [timer = std::move(timer)]() { timer->cancel(); };
}

// _____________________________________________________________________________
ad_utility::CancellationHandle<>::RunAfter Server::makeWatchDogRunAfter() {
  // All steps reuse one timer, which is safe because they never overlap
  // (see `RunAfter`). The pending `task` keeps the timer alive, and the
  // `shared_ptr` keeps it from moving (see `cancelAfterDeadline`).
  return [timer = std::make_shared<net::steady_timer>(timerExecutor_)](
             std::chrono::milliseconds delay, absl::AnyInvocable<void()> task) {
    size_t numCancelledWaits = timer->expires_after(delay);
    AD_CORRECTNESS_CHECK(numCancelledWaits == 0,
                         "`RunAfter` must not be called while a previous "
                         "wait of the watchdog timer is still pending.");
    timer->async_wait(
        [task = std::move(task)](const boost::system::error_code&) mutable {
          // The error is only set if the timer is cancelled or destroyed
          // during the wait, which can't happen (see above). Even then,
          // running the step early would be harmless, whereas throwing
          // here would terminate the server, so we don't assert.
          task();
        });
  };
}

// _____________________________________________________________________________
auto Server::setupCancellationHandle(
    const ad_utility::websocket::QueryId& queryId, TimeLimit timeLimit)
    -> QL_CONCEPT_OR_NOTHING(ad_utility::isInstantiation<
                             CancellationHandleAndTimeoutTimerCancel>) auto {
  auto cancellationHandle = queryRegistry_.getCancellationHandle(queryId);
  AD_CORRECTNESS_CHECK(cancellationHandle);
  ad_utility::CancellationHandle<>::registerWatchDog(cancellationHandle,
                                                     makeWatchDogRunAfter());
  absl::Cleanup cancelCancellationHandle{
      cancelAfterDeadline(cancellationHandle, timeLimit)};
  return CancellationHandleAndTimeoutTimerCancel{
      std::move(cancellationHandle), std::move(cancelCancellationHandle)};
}

// ____________________________________________________________________________
auto Server::prepareOperation(
    std::string_view operationName, std::string_view operationSPARQL,
    ad_utility::websocket::MessageSender messageSender,
    const ParamValueMap& params, TimeLimit timeLimit, bool accessTokenOk,
    std::string_view clientIp) {
  auto [cancellationHandle, cancelTimeoutOnDestruction] =
      setupCancellationHandle(messageSender.getQueryId(), timeLimit);
  auto resultPinning = qlever::http_api_helpers::determineResultPinning(params);

  AD_LOG_INFO << "Processing the following " << operationName
              << (clientIp.empty() ? std::string{}
                                   : absl::StrCat(" from ", clientIp))
              << ":" << resultPinning.describeForLog() << "\n"
              << ad_utility::truncateOperationString(operationSPARQL)
              << std::endl;

  auto sharedMessageSender =
      std::make_shared<ad_utility::websocket::MessageSender>(
          std::move(messageSender));
  // Return a factory rather than a ready-made context, so the caller can bind
  // it to whichever snapshot is current when the operation runs (see
  // `processUpdate`).
  MakeQueryExecutionContext makeQec =
      [this, sharedMessageSender = std::move(sharedMessageSender),
       resultPinning = std::move(resultPinning), accessTokenOk,
       cancellationHandle](SharedIndexAndView indexAndViews) mutable {
        auto qec = qlever().createQueryExecutionContext(
            std::move(indexAndViews), makeQueryExecutor(qlever().executor()),
            [sharedMessageSender](std::string json) {
              (*sharedMessageSender)(std::move(json));
            },
            resultPinning.pinSubtrees_, resultPinning.pinResult_,
            QueryExecutionContext::DisableCaching::FromRuntimeParameter,
            cancellationHandle);
        configurePinnedResultWithName(
            std::move(resultPinning.pinResultWithName_), accessTokenOk, *qec);
        return qec;
      };
  return std::make_tuple(std::move(makeQec), std::move(cancellationHandle),
                         std::move(cancelTimeoutOnDestruction));
}

// _____________________________________________________________________________
void Server::configurePinnedResultWithName(
    std::optional<QueryExecutionContext::PinResultWithName> pinResultWithName,
    bool accessTokenOk, QueryExecutionContext& qec) {
  if (!pinResultWithName.has_value()) {
    return;
  }
  if (!accessTokenOk) {
    throw HttpError(
        http::status::forbidden,
        "Pinning a result with a name requires a valid access token");
  }
  qec.pinResultWithName() = std::move(pinResultWithName);
}

// _____________________________________________________________________________
Awaitable<DeltaTriplesCount> Server::processClearDeltaTriples() {
  // The function requires a SharedCancellationHandle, but the operation is
  // not cancellable.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  // We don't directly `co_await` because of lifetime issues (bugs) in the
  // Conan setup.
  auto coroutine = computeInNewThread(
      updateThreadPool_,
      // Call `qlever().clearDeltaTriples()` here, on the (single-threaded)
      // `updateThreadPool_`, so its snapshot reflects the currently active
      // index and not a stale one that a concurrent rebuild may have swapped
      // out (whose changes would be lost).
      [this] { return qlever().clearDeltaTriples(); }, handle);
  auto countAfterClear = co_await std::move(coroutine);
  co_return countAfterClear;
}

// _____________________________________________________________________________
Awaitable<nlohmann::json> Server::processVacuumDeltaTriples(
    std::optional<std::string_view> userTimeout, bool accessTokenOk) {
  throwIfLoadedFromBlob("Vacuuming the delta triples");
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  TimeLimit timeLimit =
      verifyUserSubmittedQueryTimeout(userTimeout, accessTokenOk);
  auto cancelTimeoutOnDestruction = cancelAfterDeadline(handle, timeLimit);

  auto coroutine = computeInNewThread(
      updateThreadPool_,
      [this, handle] { return qlever().vacuumDeltaTriples(handle); }, handle);
  co_return co_await std::move(coroutine);
}

// _____________________________________________________________________________
Awaitable<nlohmann::json> Server::processWriteMaterializedView(
    const ParamValueMap& parameters, const SparqlOperation& operation,
    const ad_utility::Timer& requestTimer) {
  throwIfLoadedFromBlob("Writing a materialized view");
  auto name =
      qlever::http_api_helpers::getViewNameParameter(parameters, "Writing");
  AD_CONTRACT_CHECK(name != "", "The name for the view may not be empty");

  // Extract query body.
  auto query = ad_utility::visitIf(
      operation, [](const Query& op) -> Query { return op; },
      [](const auto& op) -> Query {
        static_assert(ad_utility::SimilarToAny<decltype(op), Update,
                                               GraphStoreOperation, None>);
        throw std::runtime_error(
            "Action 'write-materialized-view' requires a 'SELECT' query.");
      });

  // Call `Qlever::writeMaterializedView` with the extracted parameters. This
  // assumes that the access token has already been checked. Note that storing
  // the coroutine in a variable first and then awaiting it is required due to
  // lifetime issues on certain compilers.
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  auto coroutine = computeInNewThread(
      queryThreadPool_,
      [name, query, requestTimer, cancellationHandle, this]() mutable {
        qlever().writeMaterializedView(
            name, std::move(query.query_), query.datasetClauses_,
            std::move(cancellationHandle), requestTimer);
      },
      cancellationHandle);
  co_await std::move(coroutine);

  co_return nlohmann::json{{"materialized-view-written", name}};
}

// _____________________________________________________________________________
nlohmann::json Server::processLoadMaterializedView(
    const ParamValueMap& parameters, const SharedIndexAndView& indexAndViews) {
  throwIfLoadedFromBlob("Loading a materialized view");
  auto name =
      qlever::http_api_helpers::getViewNameParameter(parameters, "Loading");

  auto qec = qlever().createQueryExecutionContext(
      indexAndViews, makeQueryExecutor(qlever().executor()));
  indexAndViews->materializedViewsManager_.loadView(name, qec.get());

  return json{{"materialized-view-loaded", name}};
}

// _____________________________________________________________________________
nlohmann::json Server::processDeleteMaterializedView(
    const ParamValueMap& parameters) const {
  throwIfLoadedFromBlob("Deleting a materialized view");
  auto name =
      qlever::http_api_helpers::getViewNameParameter(parameters, "Deleting");

  // `Qlever::deleteMaterializedView` takes a fresh snapshot instead of reusing
  // the one taken at the beginning of `process()` (see `clear-delta-triples`
  // above for the same pattern), so that the view is deleted from the index
  // that is currently being served and not from a stale one that a concurrent
  // rebuild has swapped out in the meantime. Deleting from a stale manager is
  // not unsafe (rebuild called `MaterializedViewsManager::retireOnDiskFiles` on
  // it, which makes `deleteView` throw), it would just needlessly fail.
  qlever().deleteMaterializedView(name);

  return json{{"materialized-view-deleted", name}};
}

// _____________________________________________________________________________
nlohmann::json Server::processUnloadMaterializedView(
    const ParamValueMap& parameters) const {
  auto name =
      qlever::http_api_helpers::getViewNameParameter(parameters, "Unloading");

  // `Qlever::unloadMaterializedView` takes a fresh snapshot for the same reason
  // as in `processDeleteMaterializedView` above (unloading from a stale
  // manager would silently leave the view loaded in the served one). Report
  // whether the view was actually loaded, so that a request with a wrong
  // name does not look like a success.
  bool wasLoaded = qlever().unloadMaterializedView(name);

  return json{{"materialized-view-unloaded", name}, {"was-loaded", wasLoaded}};
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Server::ResponseT Server::processPing(std::optional<std::string> msg,
                                      const RequestT& request) const {
  using namespace ad_utility::httpUtils;
  if (msg.has_value()) {
    AD_LOG_INFO << "Alive check with message \"" << msg.value() << "\""
                << std::endl;
  } else {
    AD_LOG_INFO << "Alive check without message" << std::endl;
  }
  return createOkResponse("This QLever server is up and running\n", request,
                          MediaType::textPlain);
}

namespace {
// Helpers used by `Server::processCommands` below to dispatch its `cmd=` URL
// parameter, and by other command/setting handlers in this file.
namespace serverProcessHelpers {
using namespace ad_utility::url_parser;
using namespace ad_utility::httpUtils;
// Metadata for a `cmd=<name>` URL parameter handled by `Server::process`:
// the log message, whether it requires a valid access token, and whether it
// accepts (and uses) an additional query/update alongside `cmd=`.
struct CommandMeta {
  std::string_view name_;
  std::string_view description_;
  bool requiresAuth_;
  bool supportsOperation_ = false;
};

constexpr std::array commands = {
    CommandMeta{"stats", "get index statistics", false},
    CommandMeta{"cache-stats", "get cache statistics", false},
    CommandMeta{"clear-cache", "clear the cache (unpinned elements only)",
                false},
    CommandMeta{"clear-cache-complete",
                "clear cache completely (including unpinned elements)", true},
    CommandMeta{"clear-named-cache", "clear the cache for named results", true},
    CommandMeta{"clear-delta-triples", "clear delta triples", true},
    CommandMeta{"vacuum-delta-triples",
                "vacuum (remove redundant) delta triples", true},
    CommandMeta{"get-settings", "get server settings", false},
    CommandMeta{"get-index-id", "get index ID", false},
    CommandMeta{"dump-active-queries", "dump active queries", true},
    CommandMeta{"rebuild-index", "rebuilding index", true},
    CommandMeta{"write-materialized-view", "write materialized view", true,
                true},
    CommandMeta{"load-materialized-view", "explicitly load materialized view",
                true},
    CommandMeta{"delete-materialized-view", "delete materialized view", true},
    CommandMeta{"unload-materialized-view", "unload materialized view", true},
};

// Throw a 403 `HttpError` if `accessTokenOk` is false; `actionName` names the
// action being authorized, for the error message.
void requireValidAccessToken(bool accessTokenOk, std::string_view actionName) {
  if (!accessTokenOk) {
    throw HttpError(boost::beast::http::status::forbidden,
                    absl::StrCat(actionName,
                                 " requires a valid access token but no "
                                 "access token was provided"));
  }
}

// Throw a 400 `HttpError` if `operation` is not `None`; `actionName` names the
// command being checked, for the error message.
void requireNoOperation(const sparqlOperation::Operation& operation,
                        std::string_view actionName) {
  if (!std::holds_alternative<sparqlOperation::None>(operation)) {
    throw HttpError(
        boost::beast::http::status::bad_request,
        absl::StrCat("cmd=", actionName,
                     " does not accept an additional query or update"));
  }
}

// Check if `paramName=<newValue>` is set in `parameters`. If so, verify the
// access token (using `actionName` if given, `paramName` otherwise for the
// error message on invalid access), log the `<newValue>` and return it. Return
// `std::nullopt` if no such parameter is found.
std::optional<std::string> checkAndLogParameterSetting(
    const ParamValueMap& parameters, std::string_view paramName,
    bool accessTokenOk,
    std::optional<std::string_view> actionName = std::nullopt) {
  auto value = checkParameter(parameters, paramName, std::nullopt);
  if (value.has_value()) {
    requireValidAccessToken(accessTokenOk, actionName.value_or(paramName));
    AD_LOG_INFO << "Setting \"" << paramName << "\" to: \"" << value.value()
                << "\"" << std::endl;
  }
  return value;
}

// Create a factory for a bound version of `createJsonResponse` with
// `request` as the second bound argument.
CPP_template(typename RequestT)(requires HttpRequest<RequestT>)
auto makeJsonResponseFactory(const RequestT& request) {
  return [&request](const nlohmann::json& j) {
    return createJsonResponse(j, request);
  };
}

// Create a bound version of `checkParameter` with `parameters` as the first
// bound argument.
auto makeCheckParameter(const ParamValueMap& parameters) {
  return absl::bind_front(&checkParameter, std::cref(parameters));
}

// Look up `cmd`'s metadata in `commands`, run its pre-dispatch checks — the
// access-token check (if required) and the additional-query/update check —
// and log that it is being processed. `cmd` must name an entry in
// `commands`. It always comes from a literal used in the `processCommands()`
// dispatch below.
void checkAndLogCommand(std::string_view cmd, bool accessTokenOk,
                        const sparqlOperation::Operation& operation) {
  auto it = ql::ranges::find(commands, cmd, &CommandMeta::name_);
  AD_CORRECTNESS_CHECK(it != commands.end());
  if (it->requiresAuth_) {
    requireValidAccessToken(accessTokenOk, it->name_);
  }
  if (!it->supportsOperation_) {
    requireNoOperation(operation, it->name_);
  }
  AD_LOG_INFO << "Processing command \"" << it->name_
              << "\": " << it->description_ << std::endl;
}
}  // namespace serverProcessHelpers
}  // namespace

// _____________________________________________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Server::ResponseT Server::processMetrics(bool accessTokenOk,
                                         const RequestT& request) const {
  using namespace ad_utility::httpUtils;
  serverProcessHelpers::requireValidAccessToken(accessTokenOk, "metrics");
  if (!metricsReader_) {
    return createNotFoundResponse("Metrics not enabled (use --enable-metrics)",
                                  request);
  }
  return createOkResponse(metricsReader_->getMetricsText(), request,
                          MediaType::textPlain);
}

// _____________________________________________________________________________
std::optional<nlohmann::json> Server::processSetRuntimeParameters(
    const ParamValueMap& parameters, bool accessTokenOk) const {
  bool parameterChanged = false;
  // NOTE: The keys have to be stored in a variable before the loop. Since
  // C++23, the lifetime of all temporaries in the range initializer of a
  // range-based `for` loop is extended until the end of the loop, so the read
  // lock would otherwise be held while the `wlock()` below waits for it.
  auto keys = globalRuntimeParameters.rlock()->getKeys();
  for (const auto& key : keys) {
    if (auto value = serverProcessHelpers::checkAndLogParameterSetting(
            parameters, key, accessTokenOk, "setting runtime parameters")) {
      globalRuntimeParameters.wlock()->setFromString(key, value.value());
      parameterChanged = true;
    }
  }
  if (!parameterChanged) {
    return std::nullopt;
  }
  return nlohmann::json(globalRuntimeParameters.rlock()->toMap());
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Server::Awaitable<Server::ProcessCommandsResult> Server::processCommands(
    const SharedIndexAndView& indexAndViews, const ParamValueMap& parameters,
    const SparqlOperation& operation, bool accessTokenOk,
    const ad_utility::Timer& requestTimer, RequestT& request) {
  using namespace ad_utility::httpUtils;
  using namespace responseJson;
  using namespace serverProcessHelpers;

  const auto& index = indexAndViews->index_;

  auto checkParameter = makeCheckParameter(parameters);

  // Check if `cmd=<cmd>` is set in `parameters`. If so, log this information
  // via `checkAndLogCommand()` (which also throws if the command requires a
  // valid access token that wasn't given, or if `cmd` was combined with a
  // query/update it doesn't support) and return true. Return false
  // otherwise.
  auto commandIs = [accessTokenOk, &checkParameter,
                    &operation](std::string_view cmd) {
    if (checkParameter("cmd", std::string{cmd})) {
      checkAndLogCommand(cmd, accessTokenOk, operation);
      return true;
    }
    return false;
  };

  auto makeJsonResponse = makeJsonResponseFactory(request);

  // We wrap `j` in a `ProcessCommandsResult` always via
  // `makeJsonResponse()`.
  auto makeCommandResult = [&makeJsonResponse](const json& j) {
    return ProcessCommandsResult{makeJsonResponse(j)};
  };

  // We call `composeCacheStats()` always with the same parameters:
  // `qlever().cache()` and `qlever().namedResultCache()`.
  auto cacheStats = [&cache = qlever().cache(),
                     &namedResultCache = qlever().namedResultCache(),
                     &makeCommandResult]() {
    return makeCommandResult(composeCacheStats(cache, namedResultCache));
  };

  if (!checkParameter("cmd", std::nullopt).has_value()) {
    // No `cmd=` URL parameter at all, so there is nothing to do here.
    co_return ProcessCommandsResult{};
  } else if (commandIs("stats")) {
    co_return makeCommandResult(composeIndexStats(index));
  } else if (commandIs("cache-stats")) {
    co_return cacheStats();
  } else if (commandIs("clear-cache")) {
    cache().clearUnpinnedOnly();
    co_return cacheStats();
  } else if (commandIs("clear-cache-complete")) {
    cache().clearAll();
    co_return cacheStats();
  } else if (commandIs("clear-named-cache")) {
    namedResultCache().clear();
    co_return cacheStats();
  } else if (commandIs("clear-delta-triples")) {
    auto countAfterClear = co_await processClearDeltaTriples();
    co_return makeCommandResult(json(countAfterClear));
  } else if (commandIs("vacuum-delta-triples")) {
    auto vacuumStats = co_await processVacuumDeltaTriples(
        checkParameter("timeout", std::nullopt), accessTokenOk);
    co_return makeCommandResult(vacuumStats);
  } else if (commandIs("get-settings")) {
    co_return makeCommandResult(json(globalRuntimeParameters.rlock()->toMap()));
  } else if (commandIs("get-index-id")) {
    co_return ProcessCommandsResult{
        createOkResponse(index.getIndexId(), request, MediaType::textPlain)};
  } else if (commandIs("dump-active-queries")) {
    auto activeQueries = nlohmann::json::object();
    for (auto& [key, value] : queryRegistry_.getActiveQueries()) {
      activeQueries[nlohmann::json(key)] = std::move(value);
    }
    co_return makeCommandResult(activeQueries);
  } else if (commandIs("rebuild-index")) {
    auto rebuildIndexResponse =
        co_await processRebuildIndex(parameters, request);
    co_return ProcessCommandsResult{std::move(rebuildIndexResponse)};
  } else if (commandIs("write-materialized-view")) {
    auto materializedViewStats = co_await processWriteMaterializedView(
        parameters, operation, requestTimer);
    // Flag that this command already consumed the query operation, so
    // `process()` doesn't also try to run it as a regular query.
    co_return ProcessCommandsResult{makeJsonResponse(materializedViewStats),
                                    true};
  } else if (commandIs("load-materialized-view")) {
    co_return makeCommandResult(
        processLoadMaterializedView(parameters, indexAndViews));
  } else if (commandIs("delete-materialized-view")) {
    co_return makeCommandResult(processDeleteMaterializedView(parameters));
  } else if (commandIs("unload-materialized-view")) {
    co_return makeCommandResult(processUnloadMaterializedView(parameters));
  } else {
    // `cmd` is set but didn't match any of the commands above.
    throw HttpError(boost::beast::http::status::bad_request,
                    absl::StrCat(R"(Unknown value ")",
                                 checkParameter("cmd", std::nullopt).value(),
                                 R"(" for parameter "cmd")"));
  }
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::processSparqlOperation(
    SparqlOperation operation, const ParamValueMap& parameters,
    bool accessTokenOk, const ad_utility::Timer& requestTimer,
    SharedIndexAndView indexAndViews, RequestT& request, SendT&& send,
    std::optional<ResponseT> response) {
  using namespace ad_utility::httpUtils;
  auto& index = indexAndViews->index_;
  auto checkParameter = serverProcessHelpers::makeCheckParameter(parameters);
  auto requireValidAccessToken = absl::bind_front(
      &serverProcessHelpers::requireValidAccessToken, accessTokenOk);

  // Store the QueryExecutionTree outside the lambda, s.t. we have access in
  // case of errors to create an informative error message that includes the
  // runtime information.
  std::optional<PlannedQuery> plannedQuery;
  auto visitOperation =
      [&checkParameter, &accessTokenOk, &request, &send, &parameters,
       &requestTimer, &plannedQuery, &indexAndViews,
       this](std::vector<ParsedQuery> operations, std::string operationName,
             const std::string operationString,
             SharedTimeTracer tracer = nullptr) -> Awaitable<void> {
    auto timeLimit = verifyUserSubmittedQueryTimeout(
        checkParameter("timeout", std::nullopt), accessTokenOk);
    using ad_utility::websocket::QueryOperation;
    // An operation is an update if all of its parts are updates. We need it
    // here because `createMessageSender` below already writes the `start`
    // event, which contains the operation type.
    const bool isUpdateOperation =
        ql::ranges::all_of(operations, &ParsedQuery::hasUpdateClause);
    // Determine whether a query uses the delta triples, and reject the
    // respective URL parameter for an update (which always uses them, also
    // when the default for queries is not to).
    auto userUseDeltaTriples =
        checkParameter("use-delta-triples", std::nullopt);
    if (isUpdateOperation && userUseDeltaTriples.has_value()) {
      throw HttpError(boost::beast::http::status::bad_request,
                      "The parameter `use-delta-triples` is only supported "
                      "for queries, an update always uses the delta triples");
    }
    const bool useDeltaTriples =
        isUpdateOperation || determineUseDeltaTriples(userUseDeltaTriples);
    // Empty when the header is absent.
    std::string_view clientIp = request.base()["X-Real-IP"];
    // A proxy in front of the server can group several addresses into one
    // client (for example, the addresses of one crawler) by sending the name
    // of the group in this header. Empty when the header is absent.
    std::string_view clientEntity = request.base()["X-Client-Entity"];
    ad_utility::websocket::MessageSender messageSender = createMessageSender(
        queryHub_, request, operationString,
        isUpdateOperation ? QueryOperation::UPDATE : QueryOperation::QUERY,
        clientIp, clientEntity);
    // Grab the shared handle before `messageSender` is moved below.
    using enum ad_utility::websocket::QueryStatus;
    auto queryStatus = messageSender.sharedStatus();
    // Outside the `try`: `qecPtr` owns the id whose destructor writes the
    // `end` event, so the status must be set before it unwinds.
    // Workaround for a GCC 15/16 bug: the hidden object of a by-value
    // structured binding in a coroutine is not always destroyed at the end
    // of its scope, for example when it is initialized by a `co_await` or
    // lives across one (gcc.gnu.org bug 124584).
    auto preparedOp = prepareOperation(operationName, operationString,
                                       std::move(messageSender), parameters,
                                       timeLimit, accessTokenOk, clientIp);
    auto& [makeQec, cancellationHandle, cancelTimeoutOnDestruction] =
        preparedOp;
    try {
      if (isUpdateOperation) {
        metrics_->startedSparqlOperations_->Add(1, {OperationType::update});
        AD_CORRECTNESS_CHECK(tracer != nullptr);
        co_await processUpdate(std::move(makeQec), std::move(operations),
                               requestTimer, tracer, cancellationHandle,
                               std::move(request), send, plannedQuery);
      } else {
        AD_CORRECTNESS_CHECK(operations.size() == 1);
        ParsedQuery query = std::move(operations[0]);
        AD_CORRECTNESS_CHECK(query.hasSelectClause() || query.hasAskClause() ||
                             query.hasConstructClause());
        metrics_->startedSparqlOperations_->Add(1, {OperationType::query});
        // Queries run against a consistent snapshot taken at the start of the
        // request, so build the execution context from that snapshot here.
        auto runningQuery = checkClientQueryTimeBudget(
            clientEntity.empty() ? clientIp : clientEntity, accessTokenOk);
        auto qecPtr = makeQec(indexAndViews);
        if (!useDeltaTriples) {
          qecPtr->setLocatedTriplesForEvaluation(
              indexAndViews->index_.deltaTriplesManager()
                  .getLocatedTriplesSharedStateWithoutDeltaTriples());
        }
        co_await processQuery(parameters, std::move(query), requestTimer,
                              cancellationHandle,
                              queryQueueMaxWait(accessTokenOk), runningQuery,
                              *qecPtr, std::move(request), send, plannedQuery);
      }
      queryStatus->store(OK);
      co_return;
    } catch (const ad_utility::CancellationException& e) {
      queryStatus->store(e.state() == ad_utility::CancellationState::TIMEOUT
                             ? TIMEOUT
                             : CANCELLED);
      throw;
    } catch (const QueryQueueFullError&) {
      queryStatus->store(REJECTED);
      throw;
    } catch (const ClientQueryTimeBudgetExceededError&) {
      queryStatus->store(REJECTED);
      throw;
    }
  };
  auto visitQuery = [this, &index,
                     &visitOperation](Query query) -> Awaitable<void> {
    // We need to copy the query string because `visitOperation` below also
    // needs it.
    auto parsedQuery =
        SparqlParser::parseQuery(&index.encodedIriManager(), allocator(),
                                 query.query_, query.datasetClauses_);
    if (parsedQuery.hasUpdateClause()) {
      throw std::runtime_error(absl::StrCat(
          "SPARQL QUERY was requested via the HTTP request, but the "
          "following update was sent instead of an query: ",
          ad_utility::truncateOperationString(query.query_)));
    }
    return visitOperation({std::move(parsedQuery)}, "SPARQL query",
                          std::move(query.query_));
  };
  auto visitUpdate = [this, &index, &visitOperation, &requireValidAccessToken](
                         Update update) -> Awaitable<void> {
    requireValidAccessToken("SPARQL Update");
    // We need to copy the update string because `visitOperation` below also
    // needs it.
    auto tracer = std::make_shared<ad_utility::timer::TimeTracer>("update");
    tracer->beginTrace("parsing");
    auto parsedUpdates = SparqlParser::parseUpdate(
        index.getBlankNodeManager(), &index.encodedIriManager(), allocator(),
        update.update_, update.datasetClauses_);
    tracer->endTrace("parsing");
    if (!ql::ranges::all_of(parsedUpdates, &ParsedQuery::hasUpdateClause)) {
      throw std::runtime_error(absl::StrCat(
          "SPARQL UPDATE was requested via the HTTP request, but the "
          "following query was sent instead of an update: ",
          ad_utility::truncateOperationString(update.update_)));
    }
    return visitOperation(std::move(parsedUpdates), "SPARQL update",
                          std::move(update.update_), tracer);
  };
  auto visitGraphStore =
      [this, &request, &visitOperation, &requireValidAccessToken,
       &index](GraphStoreOperation operation) -> Awaitable<void> {
    auto tracer = std::make_shared<ad_utility::timer::TimeTracer>("update");
    tracer->beginTrace("parsing");
    std::vector<ParsedQuery> parsedOperations =
        GraphStoreProtocol::transformGraphStoreProtocol(
            std::move(operation), request, index, allocator());
    tracer->endTrace("parsing");

    if (ql::ranges::any_of(parsedOperations, &ParsedQuery::hasUpdateClause)) {
      AD_CORRECTNESS_CHECK(
          ql::ranges::all_of(parsedOperations, &ParsedQuery::hasUpdateClause));
      requireValidAccessToken("Update from Graph Store Protocol");
    }

    std::string operationString = parsedOperations[0]._originalString;
    return visitOperation(
        std::move(parsedOperations),
        absl::StrCat("Graph Store (", std::string_view{request.method_string()},
                     ")"),
        std::move(operationString), tracer);
  };
  auto visitNone = [&response, &send, &request](None) -> Awaitable<void> {
    // All the responses below are cheap to compute, so their bodies can be
    // serialized on the executor of this coroutine.
    auto ioExecutor = co_await net::this_coro::executor;
    // If there was no "query", but any of the URL parameters processed before
    // produced a `response`, send that now. Note that if multiple URL
    // parameters were processed, only the `response` from the last one is sent.
    if (response.has_value()) {
      co_return co_await send(std::move(response.value()), ioExecutor);
    }

    // At this point, if there is a "?" in the query string, it means that there
    // are URL parameters which QLever does not know or did not process.
    if (request.target().find("?") != std::string::npos) {
      co_return co_await send(
          createBadRequestResponse("Unknown query parameters",
                                   std::move(request)),
          ioExecutor);
    }
    // No path matched up until this point, so return 404 to indicate the client
    // made an error and the server will not serve anything else.
    co_return co_await send(
        createNotFoundResponse("Unknown path", std::move(request)), ioExecutor);
  };

  co_return co_await processOperation(
      std::move(operation),
      ad_utility::OverloadCallOperator{visitQuery, visitUpdate, visitGraphStore,
                                       visitNone},
      requestTimer, request, send, plannedQuery);
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::process(RequestT& request, SendT&& send) {
  using namespace ad_utility::httpUtils;
  using namespace responseJson;
  using namespace serverProcessHelpers;
  // Acquire the current index and the materialized views manager exactly once
  // for the whole request, under a single read lock. This way a concurrent
  // rebuild that swaps both in cannot make different helpers observe a
  // mismatched (index, manager) pair.
  auto indexAndViews = indexAndViewsSnapshot();
  auto& index = indexAndViews->index_;

  // Log some basic information about the request. Start with an empty line so
  // that in a low-traffic scenario (or when the query processing is very fast),
  // we have one visual block per request in the log.
  std::string_view contentType = request.base()[http::field::content_type];
  AD_LOG_INFO << std::endl;
  AD_LOG_INFO << "Request received via " << request.method()
              << (contentType.empty()
                      ? absl::StrCat(", no content type specified")
                      : absl::StrCat(", content type \"", contentType, "\""))
              << std::endl;

  // Start timing.
  ad_utility::Timer requestTimer{ad_utility::Timer::Started};

  // Parse the path and the URL parameters from the given request. Works for GET
  // requests as well as the two kinds of POST requests allowed by the SPARQL
  // standard, see method `getUrlPathAndParameters`.
  auto parsedHttpRequest = SparqlProtocol::parseHttpRequest(request);
  const auto& parameters = parsedHttpRequest.parameters_;

  auto checkParameter = makeCheckParameter(parameters);

  // Check the access token. If an access token is provided and the check fails,
  // throw an exception and do not process any part of the query (even if the
  // processing had been allowed without access token).
  bool accessTokenOk = checkAccessToken(parsedHttpRequest.accessToken_);

  // We always want to call `serverProcessHelpers::checkAndLogParameterSetting`
  // with the same `parameters` and `accessTokenOk`.
  auto checkAndLogParameterSetting =
      [&parameters, accessTokenOk](std::string_view paramName) {
        return serverProcessHelpers::checkAndLogParameterSetting(
            parameters, paramName, accessTokenOk);
      };

  // Process all URL parameters known to QLever. If there is more than one,
  // QLever processes all of them, but only returns the result from the last
  // one. In particular, if there is a "query" parameter, it will be processed
  // last and its result returned.
  //
  // Some parameters require that "access-token" is set correctly. If not, an
  // `HttpError` with status 403 Forbidden is thrown. A `cmd=` combined with a
  // query/update it doesn't support throws a 400 Bad Request instead.
  auto commandResult = co_await processCommands(
      indexAndViews, parameters, parsedHttpRequest.operation_, accessTokenOk,
      requestTimer, request);
  std::optional<ResponseT> response = std::move(commandResult.response_);

  // Ping with or without message.
  if (parsedHttpRequest.path_ == "/ping") {
    response = processPing(checkParameter("msg", std::nullopt), request);
  }

  // Prometheus metrics scrape endpoint.
  if (parsedHttpRequest.path_ == "/metrics") {
    response = processMetrics(accessTokenOk, request);
  }

  auto makeJsonResponse = makeJsonResponseFactory(request);

  // Set description of KB index.
  if (auto description = checkAndLogParameterSetting("index-description")) {
    index.setKbName(description.value());
    response = makeJsonResponse(composeIndexStats(index));
  }

  // Set description of text index.
  if (auto description = checkAndLogParameterSetting("text-description")) {
    index.setTextName(description.value());
    response = makeJsonResponse(composeIndexStats(index));
  }

  // Set one or several of the runtime parameters.
  if (auto updatedSettings =
          processSetRuntimeParameters(parameters, accessTokenOk)) {
    response = makeJsonResponse(updatedSettings.value());
  }

  // A command that has already consumed the query (currently only
  // `write-materialized-view`, which uses it as the view-defining query and
  // executes it inside `processCommands`) must not have it run again as a
  // regular query below, which would also overwrite `response`. All other
  // commands reject a query or update in `processCommands`, so for them the
  // operation is `None` here anyway.
  if (commandResult.queryOperationWasConsumed_) {
    parsedHttpRequest.operation_ = None{};
  }

  co_return co_await processSparqlOperation(
      std::move(parsedHttpRequest.operation_), parameters, accessTokenOk,
      requestTimer, std::move(indexAndViews), request, send,
      std::move(response));
}

// Explicit instantiation so that friend test code (`ServerForTesting`, the
// `IndexRebuilder` `FRIEND_TEST`s), which cannot see this template's
// definition, can call `process` directly with a `MockSend` to capture the
// response instead of sending it.
template Server::Awaitable<void>
Server::process<Server::StringBodyRequest, Server::MockSend&>(
    StringBodyRequest&, MockSend&);

// ____________________________________________________________________________
Server::PlannedQuery Server::planQuery(
    ParsedQuery&& operation, QueryExecutionContext& qec,
    const ad_utility::Timer& requestTimer) const {
  PlannedQuery plannedQuery =
      qlever().planQuery(std::move(operation), qec, requestTimer);

  const auto& qet = plannedQuery.queryExecutionTree();
  const auto& queryPlanningInfo =
      qet.getRootOperation()->getQueryPlanningInfo();
  auto timeForQueryPlanning = queryPlanningInfo.timeQueryPlanning;
  AD_LOG_INFO << "Query planning done in " << timeForQueryPlanning.count()
              << " ms" << std::endl;
  AD_LOG_TRACE << qet.getCacheKey() << std::endl;
  return plannedQuery;
}

// _____________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
ad_utility::websocket::OwningQueryId Server::getQueryId(
    const RequestT& request, std::string_view query,
    ad_utility::websocket::QueryOperation operationType,
    std::string_view clientIp, std::string_view clientEntity) {
  using ad_utility::websocket::OwningQueryId;
  std::string_view queryIdHeader = request.base()["Query-Id"];
  if (queryIdHeader.empty()) {
    return queryRegistry_.uniqueId(query, operationType, clientIp,
                                   clientEntity);
  }
  auto queryId = queryRegistry_.uniqueIdFromString(
      std::string(queryIdHeader), query, operationType, clientIp, clientEntity);
  if (!queryId) {
    throw QueryAlreadyInUseError{queryIdHeader};
  }
  return std::move(queryId.value());
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::sendStreamableResponse(
    const RequestT& request, SendT& send, MediaType mediaType,
    const PlannedQuery plannedQuery, const ad_utility::Timer requestTimer,
    SharedCancellationHandle cancellationHandle,
    std::optional<TimeLimit> maxQueueWait) {
  // `computeResult` already computes the first block of the result (see
  // `convertStreamGeneratorForChunkedTransfer`), which might take arbitrarily
  // long, so it must not run on the threads of the `HttpServer`. For the same
  // reason as in `processQuery`, the coroutine is stored in an explicit
  // variable instead of directly `co_await`-ing it.
  auto coroutine = computeInNewThread(
      queryThreadPool_,
      [&plannedQuery, mediaType, &requestTimer, &cancellationHandle]() {
        return ExportQueryExecutionTrees::computeResult(
            plannedQuery.parsedQuery(), plannedQuery.queryExecutionTree(),
            mediaType, requestTimer, cancellationHandle);
      },
      cancellationHandle, maxQueueWait);
  auto responseGenerator = co_await std::move(coroutine);

  auto response = ad_utility::httpUtils::createOkResponse(
      std::move(responseGenerator), request, mediaType);
  if (const auto& middleware = plannedQuery.parsedQuery().responseMiddleware_) {
    response = middleware->applyQuery(std::move(response));
  }
  try {
    // The result of the query is computed lazily while the response is being
    // sent, so compute it on the same thread pool as the query planning.
    co_await send(std::move(response), queryThreadPool_.get_executor());
  } catch (const boost::system::system_error& e) {
    // "Broken Pipe" errors are thrown and reported by `streamable_body`,
    // so we can safely ignore these kind of exceptions. In practice this
    // should only ever "commonly" happen with `CancellationException`s.
    if (e.code().value() == EPIPE) {
      co_return;
    }
    AD_LOG_ERROR << "Unexpected error while sending response: " << e.what()
                 << std::endl;
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::systemError});
  } catch (const std::exception& e) {
    // Even if an exception is thrown here for some unknown reason, don't
    // propagate it, and log it directly, so the code doesn't try to send
    // an HTTP response containing the error message onto a HTTP stream
    // that is already partially written. The only way to pass metadata
    // after the beginning is by using the trailer mechanism as described
    // here:
    // https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Trailer#chunked_transfer_encoding_using_a_trailing_header
    // This won't be treated as an error by any regular HTTP client, so
    // while it might be worth implementing to have some sort of validation
    // check, it isn't even shown by curl by default let alone in the
    // browser. Currently though it looks like boost.beast does simply not
    // properly terminate the connection if an error occurs which does
    // provide a somewhat cryptic error message when using curl, but is
    // better than silently failing.
    AD_LOG_ERROR << e.what() << std::endl;
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::sendStreamableResponse});
  }
}

// ____________________________________________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
ad_utility::websocket::MessageSender Server::createMessageSender(
    const std::weak_ptr<ad_utility::websocket::QueryHub>& queryHub,
    const RequestT& request, std::string_view operationString,
    ad_utility::websocket::QueryOperation operationType,
    std::string_view clientIp, std::string_view clientEntity) {
  auto queryHubLock = queryHub.lock();
  AD_CORRECTNESS_CHECK(queryHubLock);
  ad_utility::websocket::MessageSender messageSender{
      getQueryId(request, operationString, operationType, clientIp,
                 clientEntity),
      *queryHubLock};
  return messageSender;
}

// _____________________________________________________________________________
ad_utility::MediaType Server::chooseBestFittingMediaType(
    const std::vector<ad_utility::MediaType>& candidates,
    const ParsedQuery& parsedQuery) {
  if (!candidates.empty()) {
    using enum ad_utility::MediaType;
    static constexpr auto askTypes =
        ExportQueryExecutionTrees::supportedMediaTypesForAskQueries;
    static constexpr auto selectTypes =
        ExportQueryExecutionTrees::supportedMediaTypesForSelectQueries;
    static constexpr auto constructTypes =
        ExportQueryExecutionTrees::supportedMediaTypesForConstructQueries;

    ql::span<const MediaType> supported;
    if (parsedQuery.hasAskClause()) {
      supported = askTypes;
    } else if (parsedQuery.hasSelectClause()) {
      supported = selectTypes;
    } else {
      AD_CORRECTNESS_CHECK(parsedQuery.hasConstructClause());
      supported = constructTypes;
    }

    auto it = ql::ranges::find_if(candidates, [supported](MediaType mediaType) {
      return ad_utility::contains(supported, mediaType);
    });
    if (it != candidates.end()) {
      return *it;
    }
  }

  return parsedQuery.hasConstructClause() ? MediaType::turtle
                                          : MediaType::sparqlJson;
}

// ____________________________________________________________________________
CPP_template_def(typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::processQuery(
    const ParamValueMap& params, ParsedQuery&& query,
    const ad_utility::Timer& requestTimer,
    ad_utility::SharedCancellationHandle cancellationHandle,
    std::optional<TimeLimit> maxQueueWait,
    ClientQueryTimeLimiter::RunningQuery& runningQuery,
    QueryExecutionContext& qec, const RequestT& request, SendT&& send,
    std::optional<PlannedQuery>& plannedQuery) {
  AD_CORRECTNESS_CHECK(!query.hasUpdateClause());
  ad_utility::metrics::ActiveCounterGuard queryGuard{
      *metrics_->runningSparqlOperations_, "query"};

  auto mediaTypes = qlever::http_api_helpers::determineMediaTypes(
      params, request.base()[http::field::accept]);
  AD_LOG_INFO << "Requested media types of the result are: "
              << absl::StrJoin(
                     mediaTypes | ql::views::transform([](MediaType mediaType) {
                       return absl::StrCat(
                           "\"", ad_utility::toString(mediaType), "\"");
                     }),
                     ", ")
              << std::endl;

  // The usage of an `optional` here is required because of a limitation in
  // Boost::Asio which forces us to use default-constructible result types with
  // `computeInNewThread`. We also can't unwrap the optional directly in this
  // function, because then the conan build fails in a very strange way,
  // probably related to issues in GCC's coroutine implementation.
  // For the same reason (crashes in the conanbuild) we store the coroutine in
  // an explicit variable instead of directly `co_await`-ing it.
  auto coroutine = computeInNewThread(
      queryThreadPool_,
      [this, &query, &requestTimer, &qec,
       &runningQuery]() -> std::optional<PlannedQuery> {
        // The query now has a thread, so its time counts from here on (and
        // not the time that it waited for the thread).
        runningQuery.start();
        return this->planQuery(std::move(query), qec, requestTimer);
      },
      cancellationHandle, maxQueueWait);
  plannedQuery = co_await std::move(coroutine);
  auto qet = plannedQuery.value().queryExecutionTree();

  MediaType mediaType = chooseBestFittingMediaType(
      mediaTypes, plannedQuery.value().parsedQuery());

  // Only post updates when we export `qlever-results+json` or
  // 'sparql-results+json`.
  if (mediaType != MediaType::qleverJson &&
      mediaType != MediaType::sparqlJson) {
    qec.areWebsocketUpdatesEnabled_ = false;
  }

  // Update the `ParsedQuery` with the export limit when the response
  // content-type is `application/qlever-results+json` (or, if enabled via
  // runtime parameter, `application/sparql-results+json`). The `send`
  // parameter is validated regardless of the content-type.
  plannedQuery->parsedQuery().updateExportLimit(
      qlever::http_api_helpers::determineSendLimit(params, mediaType));

  // This actually processes the query and sends the result in the
  // requested format.
  co_await sendStreamableResponse(request, AD_FWD(send), mediaType,
                                  plannedQuery.value(), requestTimer,
                                  cancellationHandle, maxQueueWait);
  // Print the runtime info. This needs to be done after the query
  // was computed.
  AD_LOG_INFO << "Done processing query and sending result"
              << ", total time was " << requestTimer.msecs().count() << " ms"
              << std::endl;
  metrics_->sparqlOperationDuration_->Record(
      static_cast<double>(requestTimer.msecs().count()),
      {OperationType::query});
  metrics_->finishedSparqlOperations_->Add(1, {OperationType::query});

  // Log that we are done with the query and how long it took.
  //
  // TODO<joka921> Also log an identifier of the query.
  AD_LOG_DEBUG << "Runtime Info:\n"
               << plannedQuery.value()
                      .queryExecutionTree()
                      .getRootOperation()
                      ->runtimeInfo()
                      .toString()
               << std::endl;
  co_return;
}

// ____________________________________________________________________________
nlohmann::ordered_json Server::createResponseMetadataForUpdate(
    const LocatedTriplesState& locatedTriples, const PlannedQuery& plannedQuery,
    const UpdateMetadata& updateMetadata,
    const ad_utility::timer::TimeTracer& tracer) {
  AD_CORRECTNESS_CHECK(updateMetadata.countBefore_.has_value());
  AD_CORRECTNESS_CHECK(updateMetadata.inUpdate_.has_value());
  AD_CORRECTNESS_CHECK(updateMetadata.countAfter_.has_value());
  auto& qet = plannedQuery.queryExecutionTree();
  auto warnings = qet.collectWarnings();
  warnings.emplace(warnings.begin(),
                   "SPARQL 1.1 Update for QLever is experimental.");
  nlohmann::ordered_json response;
  response["update"] = ad_utility::truncateOperationString(
      plannedQuery.parsedQuery()._originalString);
  response["status"] = "OK";
  response["warnings"] = warnings;
  response["runtimeInformation"]["meta"] =
      nlohmann::ordered_json(qet.getRootOperation()->getQueryPlanningInfo());
  response["runtimeInformation"]["query_execution_tree"] =
      nlohmann::ordered_json(qet.getRootOperation()->runtimeInfo());
  auto setIfHasValue = [&response, &updateMetadata](
                           auto field, const std::string& fieldName) {
    const auto& countOpt = std::invoke(field, updateMetadata);
    if (countOpt.has_value()) {
      response["delta-triples"][fieldName] = nlohmann::json(countOpt.value());
    }
  };
  setIfHasValue(&UpdateMetadata::countBefore_, "before");
  setIfHasValue(&UpdateMetadata::countAfter_, "after");
  setIfHasValue(&UpdateMetadata::inUpdate_, "operation");
  if (updateMetadata.countAfter_.has_value() &&
      updateMetadata.countBefore_.has_value()) {
    response["delta-triples"]["difference"] =
        nlohmann::json(updateMetadata.countAfter_.value() -
                       updateMetadata.countBefore_.value());
  }
  response["time"] = tracer.getJSONShort()["update"];
  for (auto permutation : plannedQuery.getIndex().loadedPermutations()) {
    response["located-triples"][Permutation::toString(
        permutation)]["blocks-affected"] =
        locatedTriples.getLocatedTriplesForPermutation<false>(permutation)
            .numBlocks();
    auto numBlocks = plannedQuery.getIndex()
                         .getPimpl()
                         .getPermutation(permutation)
                         .metaData()
                         .blockData()
                         .size();
    response["located-triples"][Permutation::toString(permutation)]
            ["blocks-total"] = numBlocks;
  }
  return response;
}

// ____________________________________________________________________________
CPP_template_def(typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::processUpdate(
    MakeQueryExecutionContext makeQec, std::vector<ParsedQuery>&& updates,
    const ad_utility::Timer& requestTimer, SharedTimeTracer outerTracer,
    ad_utility::SharedCancellationHandle cancellationHandle,
    const RequestT& request, SendT&& send,
    std::optional<PlannedQuery>& plannedUpdate) {
  throwIfLoadedFromBlob("An update");
  outerTracer->beginTrace("waitingForUpdateThread");
  ad_utility::metrics::ActiveCounterGuard updateGuard{
      *metrics_->runningSparqlOperations_, "update"};
  AD_CORRECTNESS_CHECK(ql::ranges::all_of(
      updates, [](const ParsedQuery& p) { return p.hasUpdateClause(); }));

  auto responseMiddlewares =
      updates | ql::views::transform(&ParsedQuery::responseMiddleware_) |
      ql::views::filter(ad_utility::toBool) | ::ranges::to<std::vector>();

  std::vector<UpdateMetadata> metadatas;

  // If multiple updates are part of a single request, those have to run
  // atomically. This is ensured, because the updates below are run on the
  // `updateThreadPool_`, which only has a single thread.
  static_assert(UPDATE_THREAD_POOL_SIZE == 1);
  auto coroutine = computeInNewThread(
      updateThreadPool_,
      [this, &makeQec, &requestTimer, &cancellationHandle, &updates,
       &plannedUpdate, outerTracer, &metadatas]() {
        outerTracer->endTrace("waitingForUpdateThread");
        // Snapshot and build the context on the update thread (see
        // `clear-delta-triples`), so the update sees and modifies the currently
        // active index. The resulting `plannedUpdate` keeps the context alive
        // past this lambda via `PlannedQuery`'s shared ownership.
        auto indexAndViews = indexAndViewsSnapshot();
        auto& index = indexAndViews->index_;
        auto qecPtr = makeQec(indexAndViews);
        auto& qec = *qecPtr;
        return index.deltaTriplesManager().modify<json>(
            [this, &cancellationHandle, &plannedUpdate, &updates, &requestTimer,
             &qec, &metadatas](DeltaTriples& deltaTriples) {
              qec.setLocatedTriplesForEvaluation(
                  deltaTriples.getLocatedTriplesSharedStateReference());
              json results = json::array();
              for (auto&& [i, update] : ranges::views::enumerate(updates)) {
                auto tracer = ad_utility::timer::TimeTracer("update");
                // The augmented metadata is invalidated by any update. It is
                // only updated automatically at the end of modify. Updates with
                // non-empty graph patterns need the augmented metadata. Update
                // the augmented metadata before executing those updates.
                tracer.beginTrace("updateMetadata");
                if (i != 0 &&
                    !update._rootGraphPattern._graphPatterns.empty()) {
                  deltaTriples.updateAugmentedMetadata();
                }
                tracer.endTrace("updateMetadata");
                tracer.beginTrace("planning");
                plannedUpdate = planQuery(std::move(update), qec, requestTimer);
                tracer.endTrace("planning");
                tracer.beginTrace("execution");
                // Update the delta triples.
                // Use `this` explicitly to silence false-positive
                // errors on captured `this` being unused.
                auto updateMetadata = this->qlever().applyUpdate(
                    plannedUpdate.value(), cancellationHandle, deltaTriples,
                    tracer);
                tracer.endTrace("execution");

                tracer.endTrace("update");
                results.push_back(createResponseMetadataForUpdate(
                    *deltaTriples.getLocatedTriplesSharedStateReference(),
                    *plannedUpdate, updateMetadata, tracer));
                metadatas.push_back(std::move(updateMetadata));

                AD_LOG_INFO << "Done processing update, total time was "
                            << requestTimer.msecs().count() << " ms"
                            << std::endl;
                AD_LOG_DEBUG << "Runtime Info:\n"
                             << plannedUpdate->queryExecutionTree()
                                    .getRootOperation()
                                    ->runtimeInfo()
                                    .toString()
                             << std::endl;
              }
              return results;
            },
            true, true, *outerTracer);
      },
      cancellationHandle);
  auto operations = co_await std::move(coroutine);
  metrics_->sparqlOperationDuration_->Record(
      static_cast<double>(requestTimer.msecs().count()),
      {OperationType::update});
  metrics_->finishedSparqlOperations_->Add(1, {OperationType::update});
  // With `--rebuild-index-strategy` set, an update can bring the delta triples
  // to a state where the strategy asks for a rebuild, in which case one is
  // started in the background here (without delaying the response below).
  if (!metadatas.empty() && metadatas.back().countAfter_.has_value()) {
    auto numIndexTriples = static_cast<size_t>(
        indexAndViewsSnapshot()->index_.numTriples().normal);
    triggerRebuildIfStrategySaysSo(metadatas.back().countAfter_.value(),
                                   numIndexTriples);
  }
  auto responseJson = nlohmann::ordered_json();
  responseJson["operations"] = operations;
  outerTracer->endTrace("update");
  responseJson["time"] = outerTracer->getJSONShort()["update"];

  // SPARQL 1.1 Protocol 2.2.4 Successful Responses: "The responses body of a
  // successful update request is implementation defined."
  auto response = ad_utility::httpUtils::createJsonResponse(
      std::move(responseJson), request);
  for (auto& middleware : responseMiddlewares) {
    response = middleware->applyUpdate(std::move(response), metadatas);
  }
  // The body of the response is a single string, so it can be serialized on
  // the executor of this coroutine.
  co_await send(std::move(response), co_await net::this_coro::executor);
  co_return;
}

// ____________________________________________________________________________
CPP_template_def(typename VisitorT, typename RequestT, typename SendT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<void> Server::processOperation(
    SparqlOperation operation, VisitorT visitor,
    const ad_utility::Timer& requestTimer, const RequestT& request, SendT& send,
    const std::optional<PlannedQuery>& plannedQuery) {
  // Copy the operation string for the error case before processing the
  // operation, because processing moves it.
  const std::string operationString = [&operation] {
    if (auto* q = std::get_if<Query>(&operation)) {
      return q->query_;
    }
    if (auto* u = std::get_if<Update>(&operation)) {
      return u->update_;
    }
    if (std::holds_alternative<GraphStoreOperation>(operation)) {
      return std::string(
          "No operation string available for Graph Store Operation");
    }
    AD_CORRECTNESS_CHECK(std::holds_alternative<None>(operation));
    return std::string(
        "No operation string available, because operation type is "
        "unknown.");
  }();
  using namespace ad_utility::httpUtils;
  http::status responseStatus = http::status::ok;

  // Put the whole query processing in a try-catch block. If any
  // exception occurs, log the error message and send a JSON response
  // with all the details to the client. Note that the C++ standard
  // forbids co_await in the catch block, hence the workaround with the
  // optional `exceptionErrorMsg`.
  std::optional<std::string> exceptionErrorMsg;
  std::optional<ExceptionMetadata> metadata;
  // Set for a rejected query (see `QueryQueueFullError`), which tells the
  // client when to retry.
  std::optional<std::chrono::seconds> retryAfter;
  try {
    co_return co_await std::visit(visitor, std::move(operation));
  } catch (const QueryQueueFullError& e) {
    responseStatus = http::int_to_status(static_cast<unsigned>(
        getRuntimeParameter<&RuntimeParameters::queryQueueFullStatusCode_>()));
    retryAfter = std::chrono::seconds{
        getRuntimeParameter<&RuntimeParameters::queryQueueFullRetryAfter_>()};
    exceptionErrorMsg = e.what();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::queueFull});
  } catch (const ClientQueryTimeBudgetExceededError& e) {
    responseStatus = http::status::too_many_requests;
    retryAfter = e.retryAfter();
    exceptionErrorMsg = e.what();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::clientBudget});
  } catch (const HttpError& e) {
    responseStatus = e.status();
    exceptionErrorMsg = e.what();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::protocol});
  } catch (const ParseException& e) {
    responseStatus = http::status::bad_request;
    exceptionErrorMsg = e.errorMessageWithoutPositionalInfo();
    metadata = e.metadata();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::syntax});
  } catch (const QueryAlreadyInUseError& e) {
    // No `OwningQueryId` exists for this request (creation was rejected).
    responseStatus = http::status::conflict;
    exceptionErrorMsg = e.what();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::inUse});
  } catch (const ad_utility::CancellationException& e) {
    // Send 429 status code to indicate that the time limit was reached
    // or the query was cancelled because of some other reason.
    responseStatus = http::status::too_many_requests;
    exceptionErrorMsg = e.what();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::timeout});
  } catch (const std::exception& e) {
    responseStatus = http::status::internal_server_error;
    exceptionErrorMsg = e.what();
    metrics_->sparqlErrors_->Add(1, {SparqlErrorType::internal});
  }
  // TODO<qup42> at this stage should probably have a wrapper that takes
  //  optional<errorMsg> and optional<metadata> and does this logic
  if (to_status_class(responseStatus) == http::status_class::informational ||
      responseStatus == http::status::no_content ||
      responseStatus == http::status::not_modified) {
    // HTTP mandates empty response bodies for the status codes 1xx, 204 and
    // 304.
    auto resp =
        createResponseWithEmptyBody(responseStatus, request, std::nullopt);
    co_return co_await send(std::move(resp), co_await net::this_coro::executor);
  }
  if (exceptionErrorMsg) {
    logErrorAndHighlightedMetadata(exceptionErrorMsg.value(), metadata);
    auto errorResponseJson = responseJson::composeError(
        operationString, exceptionErrorMsg.value(), requestTimer, metadata);
    if (plannedQuery.has_value()) {
      errorResponseJson["runtimeInformation"] =
          nlohmann::ordered_json(plannedQuery.value()
                                     .queryExecutionTree()
                                     .getRootOperation()
                                     ->runtimeInfo());
    }
    auto errResponse =
        createJsonResponse(errorResponseJson, request, responseStatus);
    if (retryAfter.has_value()) {
      errResponse.set(http::field::retry_after,
                      absl::StrCat(std::max(retryAfter->count(), int64_t{0})));
    }
    co_return co_await send(std::move(errResponse),
                            co_await net::this_coro::executor);
  }
}

// _____________________________________________________________________________
CPP_template_def(typename Function, typename T)(
    requires ql::concepts::invocable<Function>)
Awaitable<T> Server::computeInNewThread(net::static_thread_pool& threadPool,
                                        Function function,
                                        SharedCancellationHandle handle,
                                        std::optional<TimeLimit> maxQueueWait) {
  // `interruptible` will set the shared state of this promise
  // with a function that can be used to cancel the timer.
  std::promise<std::function<void()>> cancelTimerPromise{};
  auto cancelTimerFuture = cancelTimerPromise.get_future();

  auto inner = [function = std::move(function),
                cancelTimerFuture =
                    std::move(cancelTimerFuture)]() mutable -> T {
    // Ensure future is ready by the time this is called.
    AD_CORRECTNESS_CHECK(cancelTimerFuture.wait_for(std::chrono::milliseconds{
                             0}) == std::future_status::ready);
    cancelTimerFuture.get()();
    return std::invoke(std::move(function));
  };
  // With a `maxQueueWait`, the wait for a free thread is bounded, and the
  // `interruptible` only has to check the cancellation handle meanwhile.
  if (maxQueueWait.has_value()) {
    return ad_utility::interruptible(
        ad_utility::runOnThreadPoolWithQueueDeadline(
            threadPool, std::move(inner), maxQueueWait.value(),
            absl::StrCat(
                "The query was rejected because all ", numThreads_,
                " threads for processing queries were busy for more than ",
                ad_utility::ParseableDuration{maxQueueWait.value()}.toString(),
                " (see the runtime parameter `query-queue-max-wait`). Please "
                "retry later")),
        std::move(handle), std::move(cancelTimerPromise));
  }
  // interruptible doesn't make the awaitable return faster when
  // cancelled, this might still block. However it will make the code
  // check the cancellation handle while waiting for a thread in the
  // pool to become ready.
  return ad_utility::interruptible(
      ad_utility::runFunctionOnExecutor(threadPool.get_executor(),
                                        std::move(inner), net::use_awaitable),
      std::move(handle), std::move(cancelTimerPromise));
}

// _____________________________________________________________________________
std::optional<Server::TimeLimit> Server::queryQueueMaxWait(bool accessTokenOk) {
  if (accessTokenOk) {
    return std::nullopt;
  }
  TimeLimit maxQueueWait =
      getRuntimeParameter<&RuntimeParameters::queryQueueMaxWait_>();
  if (maxQueueWait <= TimeLimit::zero()) {
    return std::nullopt;
  }
  return maxQueueWait;
}

// _____________________________________________________________________________
ClientQueryTimeLimiter::RunningQuery Server::checkClientQueryTimeBudget(
    std::string_view client, bool accessTokenOk) {
  if (accessTokenOk || client.empty()) {
    return {};
  }

  // Collect the budgets that are set (a budget of 0 means "no limit"), each
  // with the names of its two runtime parameters.
  using Budget = ClientQueryTimeLimiter::Budget;
  std::vector<Budget> budgets;
  std::vector<std::array<std::string_view, 2>> parameterNames;
  auto addBudget = [&budgets, &parameterNames](const auto& budgetParameter,
                                               const auto& windowParameter) {
    std::chrono::seconds budget{budgetParameter.get()};
    if (budget > budget.zero()) {
      budgets.push_back({budget, std::chrono::seconds{windowParameter.get()}});
      parameterNames.push_back(
          {budgetParameter.name(), windowParameter.name()});
    }
  };
  {
    auto parameters = globalRuntimeParameters.rlock();
    addBudget(parameters->clientQueryTimeBudget_,
              parameters->clientQueryTimeWindow_);
    addBudget(parameters->clientQueryTimeLongBudget_,
              parameters->clientQueryTimeLongWindow_);
  }
  if (budgets.empty()) {
    return {};
  }

  // Reject the query if the client has used up one of the budgets.
  auto exceeded = clientQueryTimeLimiter_.exceededBudget(client, budgets);
  if (exceeded.has_value()) {
    using std::chrono::seconds;
    const Budget& budget = exceeded->budget_;
    const auto& names = parameterNames.at(exceeded->index_);
    auto retryAfter =
        std::chrono::ceil<seconds>(exceeded->timeUntilWithinBudget_);
    throw ClientQueryTimeBudgetExceededError{
        absl::StrCat("The query was rejected because the queries from ", client,
                     " have used up their budget of ",
                     ad_utility::ParseableDuration{
                         std::chrono::duration_cast<seconds>(budget.budget_)}
                         .toString(),
                     " of query time per ",
                     ad_utility::ParseableDuration{
                         std::chrono::duration_cast<seconds>(budget.window_)}
                         .toString(),
                     " (see the runtime parameters `", names[0], "` and `",
                     names[1], "`). Please retry in ",
                     ad_utility::ParseableDuration{retryAfter}.toString()),
        retryAfter};
  }
  return clientQueryTimeLimiter_.makeRunningQuery(client);
}

// _____________________________________________________________________________
bool Server::checkAccessToken(
    std::optional<std::string_view> accessToken) const {
  if (noAccessCheck_) {
    AD_LOG_DEBUG << "Skipping access check" << std::endl;
    return true;
  }
  if (!accessToken) {
    return false;
  }
  const auto accessTokenProvidedMsg = "Access token was provided";
  if (accessToken_.empty()) {
    throw HttpError(
        http::status::forbidden,
        absl::StrCat(accessTokenProvidedMsg,
                     " but server was started without --access-token"));
  } else if (!ad_utility::constantTimeEquals(accessToken.value(),
                                             accessToken_)) {
    throw HttpError(
        http::status::forbidden,
        absl::StrCat(accessTokenProvidedMsg, " but it was invalid"));
  } else {
    AD_LOG_DEBUG << accessTokenProvidedMsg << " and correct" << std::endl;
    return true;
  }
}

// _____________________________________________________________________________
template ad_utility::websocket::MessageSender
Server::createMessageSender<Server::StringBodyRequest>(
    const std::weak_ptr<ad_utility::websocket::QueryHub>&,
    const StringBodyRequest&, std::string_view,
    ad_utility::websocket::QueryOperation, std::string_view, std::string_view);

// _____________________________________________________________________________
Awaitable<qlever::IndexSwapConfig> Server::rebuildIndex(
    std::optional<std::string> rebuildTmpDir,
    std::optional<std::string> rebuildPreviousIndexDir,
    bool swapInRebuiltIndex) {
  // There is no mechanism to actually cancel the handle.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  auto indexAndViews = indexAndViewsSnapshot();
  auto& [index, oldManager] = *indexAndViews;

  // Turn the two directories that can be set via command parameters into the
  // base names of the indexes involved in the rebuild. The new index ends up at
  // the base name `index` is currently served from (which is the base name the
  // server was started on, because a rebuild re-anchors the new index to
  // exactly that place, see `Qlever::moveRebuiltIndexIntoPlace`), so that a
  // later restart loads it.
  auto config = qlever::Qlever::makeIndexRebuildConfig(
      index, std::move(rebuildTmpDir), std::move(rebuildPreviousIndexDir));

  // Warn if state that won't carry over to the rebuilt index was previously
  // loaded: the new index never calls `addTextFromOnDiskIndex()` and is paired
  // with a fresh, empty `MaterializedViewsManager`.
  if (swapInRebuiltIndex && index.getNofTextRecords() > 0) {
    AD_LOG_WARN << "A text index was loaded for the current index, but text "
                   "search will no longer work after the rebuild completes. "
                   "Restart the server using the original index to re-enable "
                   "text search."
                << std::endl;
  }
  if (swapInRebuiltIndex && oldManager.hasLoadedViews()) {
    AD_LOG_WARN
        << "Materialized views were loaded for the current index, but they "
           "will no longer be available after the rebuild completes. You'll "
           "have to recompute them on the rebuilt index."
        << std::endl;
  }
  // NOTE: We deliberately use the plain `runFunctionOnExecutor` and not
  // `computeInNewThread` here: the latter wraps the awaitable in
  // `ad_utility::interruptible`, whose cancellation-check timer is useless on
  // this path (the `handle` above can never be cancelled) and whose
  // timer/parallel-group machinery was the prime suspect in a rare, hard to
  // reproduce case where a completed rebuild never resumed this coroutine
  // (all rebuild work done, all threads idle, "Registered ..." never logged).
  //
  // We don't directly `co_await` because of lifetime issues (bugs) in the
  // Conan setup.
  auto coroutine = ad_utility::runFunctionOnExecutor(
      queryThreadPool_.get_executor(),
      [this, &index, &handle, &config] {
        return qlever().rebuildIndexToDisk(index, config, handle);
      },
      net::use_awaitable);
  auto rebuildResult = co_await std::move(coroutine);
  if (!swapInRebuiltIndex) {
    co_return config;
  }
  // It is important that the swap is done in the update thread pool, because it
  // prevents other updates from being applied while the diff is computed for
  // the new index. Otherwise, the new index would be out of sync with the
  // current index.
  auto swapRoutine = ad_utility::runFunctionOnExecutor(
      updateThreadPool_.get_executor(),
      [this, &index, &oldManager, rebuildResult = std::move(rebuildResult),
       &handle, &config]() mutable {
        // The swap below moves all files of the old index to a different base
        // name and installs the new index at the base name of the old one. Any
        // view file that `oldManager` created after that point would silently
        // become a view of the NEW index, even though its `Id`s refer to the
        // vocabulary of the old one. `oldManager` outlives the swap (queries
        // that started before it still hold a snapshot of it), so close it for
        // writing first. This blocks until a concurrent
        // `write-materialized-view` or `delete-materialized-view` has finished;
        // the files it created are then moved along with the rest of the old
        // index.
        //
        // NOTE: The other on-disk state of the old index (its persisted delta
        // triples and allocated graph names) needs no such protection, because
        // it is only written from this very executor, which has a single
        // thread.
        oldManager.retireOnDiskFiles();
        // The swap also applies the configured policy for which `previous.*`
        // index directories to keep. Deleting a directory there blocks this
        // single-threaded executor for a bit, but the swap blocks updates
        // anyway, and doing it in the same step avoids an extra executor
        // hop. A cleanup failure is only logged; it does not fail the
        // request, because the new index is already in place.
        qlever().swapInRebuiltIndex(index, std::move(rebuildResult), handle,
                                    config, keepPreviousIndexDirs_);
        auto now = std::chrono::duration_cast<std::chrono::seconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();
        metrics_->indexLoadMetric_->Record(now);
      },
      net::use_awaitable);
  co_await std::move(swapRoutine);
  co_return config;
}

// _____________________________________________________________________________
CPP_template_def(typename RequestT)(
    requires ad_utility::httpUtils::HttpRequest<RequestT>)
Awaitable<Server::ResponseT> Server::processRebuildIndex(
    const ParamValueMap& parameters, const RequestT& request) {
  using namespace ad_utility::httpUtils;
  throwIfLoadedFromBlob("An index rebuild");
  auto getParameter = [&parameters](std::string_view name) {
    return ad_utility::url_parser::checkParameter(parameters, name,
                                                  std::nullopt);
  };
  auto tmpDir = getParameter("rebuild-tmp-dir");
  auto previousIndexDir = getParameter("rebuild-previous-index-dir");

  // With `rebuild-target-dir`, the new index is built in that directory and
  // stays there, and the current index is neither replaced nor moved. The new
  // index then lacks the updates that are applied after the rebuild has
  // started.
  auto targetDir = getParameter("rebuild-target-dir");
  bool swapInRebuiltIndex = !targetDir.has_value();
  if (!swapInRebuiltIndex) {
    if (tmpDir.has_value() || previousIndexDir.has_value()) {
      throw std::runtime_error{
          "The parameter `rebuild-target-dir` cannot be combined with "
          "`rebuild-tmp-dir` or `rebuild-previous-index-dir`"};
    }
    tmpDir = std::move(targetDir);
  }

  auto config = co_await rebuildIndexUnlessInProgress(
      std::move(tmpDir), std::move(previousIndexDir), swapInRebuiltIndex);
  if (!config.has_value()) {
    co_return createHttpResponseFromString(
        "Another rebuild is currently in progress!",
        http::status::too_many_requests, request, MediaType::textPlain);
  }
  co_return createJsonResponse(
      responseJson::composeRebuildSuccess(*config, swapInRebuiltIndex),
      request);
}

// _____________________________________________________________________________
Awaitable<std::optional<qlever::IndexSwapConfig>>
Server::rebuildIndexUnlessInProgress(
    std::optional<std::string> rebuildTmpDir,
    std::optional<std::string> rebuildPreviousIndexDir,
    bool swapInRebuiltIndex) {
  if (rebuildInProgress_.exchange(true)) {
    co_return std::nullopt;
  }
  indexRebuildIdTracker_->markStart();
  // Clear the ID and release `rebuildInProgress_` when this index rebuild
  // ends, no matter how it ends. The order matters: the next rebuild might
  // start immediately when `rebuildInProgress_` is set to false, in which case
  // a later `markEnd` would clear that rebuild's ID instead of this one's.
  absl::Cleanup cleanup{[this]() {
    indexRebuildIdTracker_->markEnd();
    rebuildInProgress_.store(false);
  }};
  co_return co_await rebuildIndex(std::move(rebuildTmpDir),
                                  std::move(rebuildPreviousIndexDir),
                                  swapInRebuiltIndex);
}

// _____________________________________________________________________________
void Server::triggerRebuildIfStrategySaysSo(const DeltaTriplesCount& count,
                                            size_t numIndexTriples) {
  if (!rebuildIndexStrategy_.has_value()) {
    return;
  }
  // NOTE: Cast before adding: the counts are non-negative here (they are set
  // sizes), and the unsigned addition cannot overflow.
  auto numDeltaTriples = static_cast<size_t>(count.triplesInserted_) +
                         static_cast<size_t>(count.triplesDeleted_);
  if (!rebuildIndexStrategy_->shouldTriggerRebuild(numDeltaTriples,
                                                   numIndexTriples)) {
    return;
  }
  // Cheap early return while a rebuild is running, so that the updates that
  // arrive during it (whose delta triples are carried over into the new index
  // by the swap) do not each spawn a coroutine only to find the guard taken.
  // The authoritative check is the guard in `rebuildIndexUnlessInProgress`,
  // which is shared with the `cmd=rebuild-index` HTTP request, so that a
  // manual and an automatic rebuild can never run concurrently.
  if (rebuildInProgress_.load()) {
    return;
  }
  AD_LOG_INFO << "Triggering an automatic index rebuild, the number of delta "
                 "triples ("
              << numDeltaTriples << ") has reached the threshold ("
              << rebuildIndexStrategy_->rebuildThreshold(numIndexTriples)
              << ") for the current index size (" << numIndexTriples
              << " triples)" << std::endl;
  net::co_spawn(queryThreadPool_, runAutomaticRebuild(),
                &Server::logAutomaticRebuildFailure);
}

// _____________________________________________________________________________
Awaitable<void> Server::runAutomaticRebuild() {
  auto config =
      co_await rebuildIndexUnlessInProgress(std::nullopt, std::nullopt);
  if (config.has_value()) {
    AD_LOG_INFO << "Automatic index rebuild completed, the new index "
                   "has been swapped in"
                << std::endl;
  } else {
    AD_LOG_INFO << "Automatic index rebuild skipped, another rebuild "
                   "started concurrently"
                << std::endl;
  }
}

// _____________________________________________________________________________
void Server::logAutomaticRebuildFailure(std::exception_ptr exception) {
  if (!exception) {
    return;
  }
  try {
    std::rethrow_exception(exception);
  } catch (const std::exception& e) {
    AD_LOG_ERROR << "Automatic index rebuild failed: " << e.what() << std::endl;
  }
}
