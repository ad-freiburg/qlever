// Copyright 2024, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Julian Mundhahs (mundhahj@tf.uni-freiburg.de)

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <boost/beast/http.hpp>
#include <future>
#include <optional>
#include <thread>

#include "./libqlever/QleverTestHelpers.h"
#include "./util/FileTestHelpers.h"
#include "./util/MetricsTestHelpers.h"
#include "./util/ParsedQueryTestHelpers.h"
#include "./util/RuntimeParametersTestHelpers.h"
#include "ServerTestHelpers.h"
#include "backports/filesystem.h"
#include "engine/ExecuteUpdate.h"
#include "engine/QueryPlanner.h"
#include "engine/Server.h"
#include "engine/UpdateMetadata.h"
#include "parser/SparqlParser.h"
#include "util/File.h"
#include "util/GTestHelpers.h"
#include "util/HttpRequestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/http/HttpUtils.h"
#include "util/http/UrlParser.h"
#include "util/json.h"
#include "util/metrics/Metrics.h"

using nlohmann::json;
using namespace ad_utility::testing;

// _____________________________________________________________________________
TEST(ServerTest, chooseBestFittingMediaType) {
  auto askQuery = parseQuery("ASK {}");
  auto selectQuery = parseQuery("SELECT * {}");
  auto constructQuery = parseQuery("CONSTRUCT WHERE {}");
  using enum ad_utility::MediaType;

  auto choose = &Server::chooseBestFittingMediaType;

  // Empty case
  EXPECT_EQ(choose({}, askQuery), sparqlJson);
  EXPECT_EQ(choose({}, selectQuery), sparqlJson);
  EXPECT_EQ(choose({}, constructQuery), turtle);

  // Single matching element
  EXPECT_EQ(choose({sparqlJson}, askQuery), sparqlJson);
  EXPECT_EQ(choose({sparqlJson}, selectQuery), sparqlJson);
  EXPECT_EQ(choose({turtle}, constructQuery), turtle);
  EXPECT_EQ(choose({qleverJson}, askQuery), qleverJson);
  EXPECT_EQ(choose({qleverJson}, selectQuery), qleverJson);
  EXPECT_EQ(choose({qleverJson}, constructQuery), qleverJson);

  // Single non-matching element
  EXPECT_EQ(choose({tsv}, askQuery), sparqlJson);
  EXPECT_EQ(choose({turtle}, selectQuery), sparqlJson);
  EXPECT_EQ(choose({octetStream}, constructQuery), turtle);

  // Multiple matching elements
  EXPECT_EQ(choose({sparqlJson, qleverJson}, askQuery), sparqlJson);
  EXPECT_EQ(choose({sparqlJson, qleverJson}, selectQuery), sparqlJson);
  EXPECT_EQ(choose({turtle, qleverJson}, constructQuery), turtle);

  // One matching, one non-matching element
  EXPECT_EQ(choose({tsv, qleverJson}, askQuery), qleverJson);
  EXPECT_EQ(choose({turtle, qleverJson}, selectQuery), qleverJson);
  EXPECT_EQ(choose({octetStream, qleverJson}, constructQuery), qleverJson);

  // Multiple non-matching elements
  EXPECT_EQ(choose({tsv, csv}, askQuery), sparqlJson);
  EXPECT_EQ(choose({turtle, json}, selectQuery), sparqlJson);
  EXPECT_EQ(choose({octetStream, sparqlJson}, constructQuery), turtle);

  // QLever's binary format is only supported for SELECT queries.
  EXPECT_EQ(choose({binaryQleverExport, sparqlJson}, selectQuery),
            binaryQleverExport);
  EXPECT_EQ(choose({binaryQleverExport, sparqlJson}, askQuery), sparqlJson);
  EXPECT_EQ(choose({binaryQleverExport}, constructQuery), turtle);
}

// _____________________________________________________________________________
TEST(ServerTest, getQueryId) {
  using namespace ad_utility::websocket;

  Server server{9999, 1, "accessToken", serverTestHelpers::getDefaultConfig()};
  auto reqWithExplicitQueryId = makeGetRequest("/");
  reqWithExplicitQueryId.set("Query-Id", "100");
  const auto req = makeGetRequest("/");
  {
    // A request with a custom query id.
    auto queryId1 =
        server.getQueryId(reqWithExplicitQueryId, "SELECT * WHERE { ?a ?b ?c }",
                          QueryOperation::QUERY);
    // Another request with the same custom query id. This throws an error,
    // because query id cannot be used for multiple queries at the same time.
    AD_EXPECT_THROW_WITH_MESSAGE(
        server.getQueryId(reqWithExplicitQueryId, "SELECT * WHERE { ?a ?b ?c }",
                          QueryOperation::QUERY),
        testing::HasSubstr("Query id '100' is already in use!"));
  }
  // The custom query id can be reused, once the query is finished.
  auto queryId1 =
      server.getQueryId(reqWithExplicitQueryId, "SELECT * WHERE { ?a ?b ?c }",
                        QueryOperation::QUERY);
  // Without custom query ids, unique ids are generated.
  auto queryId2 = server.getQueryId(req, "SELECT * WHERE { ?a ?b ?c }",
                                    QueryOperation::QUERY);
  auto queryId3 = server.getQueryId(req, "SELECT * WHERE { ?a ?b ?c }",
                                    QueryOperation::QUERY);
}

// Test that the timeout timer cancels the handle at the deadline and does not
// if it is cancelled before.
TEST(ServerTest, cancelAfterDeadline) {
  using namespace std::chrono_literals;
  Server server{9999, 1, "accessToken", serverTestHelpers::getDefaultConfig()};

  // The deadline is reached, so the handle is cancelled.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  // The returned callback owns the timer, so it has to be kept alive.
  auto cancelTimeout = server.cancelAfterDeadline(handle, 1ms);
  auto giveUp = std::chrono::steady_clock::now() + 10s;
  while (!handle->isCancelled() && std::chrono::steady_clock::now() < giveUp) {
    std::this_thread::sleep_for(1ms);
  }
  AD_EXPECT_THROW_WITH_MESSAGE_AND_TYPE(handle->throwIfCancelled(),
                                        ::testing::HasSubstr("timed out"),
                                        ad_utility::CancellationException);

  // The timer is cancelled before the deadline, so the handle is not.
  handle = std::make_shared<ad_utility::CancellationHandle<>>();
  server.cancelAfterDeadline(handle, 1h)();
  // Cancelling the timer has queued its handler on the single timer thread, so
  // it has run once a task that is posted afterwards has run.
  std::promise<void> handlerHasRun;
  boost::asio::post(server.timerExecutor_,
                    [&handlerHasRun]() { handlerHasRun.set_value(); });
  handlerHasRun.get_future().wait();
  EXPECT_FALSE(handle->isCancelled());
}

// Test that the `RunAfter` of the server runs its task after the delay, can
// be reused and rejects overlapping waits.
TEST(ServerTest, makeWatchDogRunAfter) {
  using namespace std::chrono_literals;
  Server server{9999, 1, "accessToken", serverTestHelpers::getDefaultConfig()};
  auto runAfter = server.makeWatchDogRunAfter();

  // The task is run, and the timer can be reused once it has.
  for (size_t i = 0; i < 2; ++i) {
    auto taskHasRun = std::make_shared<std::promise<void>>();
    runAfter(1ms, [taskHasRun]() { taskHasRun->set_value(); });
    EXPECT_EQ(taskHasRun->get_future().wait_for(10s),
              std::future_status::ready);
  }

  // `RunAfter` must not be called while a previous wait is still pending.
  runAfter(1h, []() {});
  AD_EXPECT_THROW_WITH_MESSAGE(
      runAfter(1ms, []() {}),
      ::testing::HasSubstr("must not be called while a previous wait"));
}

// _____________________________________________________________________________
TEST(ServerTest, createMessageSender) {
  using namespace ad_utility::websocket;

  Server server{9999, 1, "accessToken", serverTestHelpers::getDefaultConfig()};
  auto reqWithExplicitQueryId = makeGetRequest("/");
  std::string customQueryId = "100";
  reqWithExplicitQueryId.set("Query-Id", customQueryId);
  const auto req = makeGetRequest("/");
  // The query hub is only valid once, the server has been started.
  AD_EXPECT_THROW_WITH_MESSAGE(
      server.createMessageSender(server.queryHub_, req,
                                 "SELECT * WHERE { ?a ?b ?c }",
                                 QueryOperation::QUERY),
      testing::HasSubstr("Assertion `queryHubLock` failed."));
  {
    // Set a dummy query hub.
    boost::asio::io_context io_context;
    auto queryHub = std::make_shared<ad_utility::websocket::QueryHub>(
        io_context.get_executor());
    server.queryHub_ = queryHub;
    // MessageSenders are created normally.
    server.createMessageSender(server.queryHub_, req,
                               "SELECT * WHERE { ?a ?b ?c }",
                               QueryOperation::QUERY);
    server.createMessageSender(server.queryHub_, req,
                               "INSERT DATA { <foo> <bar> <baz> }",
                               QueryOperation::UPDATE);
    EXPECT_THAT(
        server.createMessageSender(server.queryHub_, reqWithExplicitQueryId,
                                   "INSERT DATA { <foo> <bar> <baz> }",
                                   QueryOperation::UPDATE),
        AD_PROPERTY(ad_utility::websocket::MessageSender, getQueryId,
                    testing::Eq(ad_utility::websocket::QueryId::idFromString(
                        customQueryId))));
  }
  // Once the query hub expires (e.g. because the io context dies), message
  // senders can no longer be created.
  AD_EXPECT_THROW_WITH_MESSAGE(
      server.createMessageSender(server.queryHub_, req,
                                 "SELECT * WHERE { ?a ?b ?c }",
                                 QueryOperation::QUERY),
      testing::HasSubstr("Assertion `queryHubLock` failed."));
}

// _____________________________________________________________________________
TEST(ServerTest, createResponseMetadata) {
  // Setup the datastructures
  const ad_utility::SharedCancellationHandle handle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  const ad_utility::Timer requestTimer{
      ad_utility::Timer::InitialStatus::Stopped};
  QueryExecutionContext* qec = ad_utility::testing::getQec("<a> <b> <c>");
  const Index& index = qec->getIndex();
  DeltaTriples deltaTriples{index};
  const std::string update = "INSERT DATA { <b> <c> <d> }";
  ad_utility::BlankNodeManager bnm;
  auto pqs = SparqlParser::parseUpdate(&bnm, encodedIriManager(),
                                       makeAllocator(), update);
  EXPECT_THAT(pqs, testing::SizeIs(1));
  ParsedQuery pq = std::move(pqs[0]);
  QueryPlanner qp(qec, handle);
  auto qet = qp.createExecutionTree(pq);
  const qlever::PlannedQuery plannedQuery{std::move(pq), std::move(qet), *qec};

  // Execute the update
  DeltaTriplesCount countBefore = deltaTriples.getCounts();
  UpdateMetadata updateMetadata = ExecuteUpdate::executeUpdate(
      index, plannedQuery.parsedQuery(), plannedQuery.queryExecutionTree(),
      deltaTriples, handle);
  updateMetadata.countBefore_ = countBefore;
  updateMetadata.countAfter_ = deltaTriples.getCounts();

  // Assertions
  ad_utility::timer::TimeTracer tracer2(
      "ServerTest::createResponseMetadata tracer2");
  tracer2.endTrace("ServerTest::createResponseMetadata tracer2");
  AD_EXPECT_THROW_WITH_MESSAGE(
      Server::createResponseMetadataForUpdate(
          *deltaTriples.getLocatedTriplesSharedStateReference(), plannedQuery,
          UpdateMetadata{}, tracer2),
      testing::HasSubstr("updateMetadata.countBefore_.has_value()"));
  json metadata = Server::createResponseMetadataForUpdate(
      *deltaTriples.getLocatedTriplesSharedStateReference(), plannedQuery,
      updateMetadata, tracer2);
  json deltaTriplesJson{
      {"before", {{"inserted", 0}, {"deleted", 0}, {"total", 0}}},
      {"after", {{"inserted", 1}, {"deleted", 0}, {"total", 1}}},
      {"difference", {{"inserted", 1}, {"deleted", 0}, {"total", 1}}},
      {"operation", {{"inserted", 1}, {"deleted", 0}, {"total", 1}}}};
  json locatedTriplesJson{
      {"SPO", {{"blocks-affected", 1}, {"blocks-total", 1}}},
      {"POS", {{"blocks-affected", 1}, {"blocks-total", 1}}},
      {"OSP", {{"blocks-affected", 1}, {"blocks-total", 1}}},
      {"SOP", {{"blocks-affected", 1}, {"blocks-total", 1}}},
      {"PSO", {{"blocks-affected", 1}, {"blocks-total", 1}}},
      {"OPS", {{"blocks-affected", 1}, {"blocks-total", 1}}}};
  EXPECT_THAT(metadata["update"], testing::Eq(update));
  EXPECT_THAT(metadata["status"], testing::Eq("OK"));
  EXPECT_THAT(metadata["warnings"],
              testing::Eq(std::vector<std::string>{
                  "SPARQL 1.1 Update for QLever is experimental."}));
  EXPECT_THAT(metadata["delta-triples"], testing::Eq(deltaTriplesJson));
  EXPECT_THAT(metadata["located-triples"], testing::Eq(locatedTriplesJson));

  // For an index with only the PSO and POS permutations, the located triples
  // are only reported for these two permutations.
  {
    ad_utility::testing::TestIndexConfig config{"<a> <b> <c>"};
    config.loadAllPermutations = false;
    config.usePatterns = false;
    QueryExecutionContext* qec = ad_utility::testing::getQec(config);
    const Index& index = qec->getIndex();
    DeltaTriples deltaTriples{index};
    auto pqs = SparqlParser::parseUpdate(&bnm, encodedIriManager(),
                                         makeAllocator(), update);
    ASSERT_THAT(pqs, testing::SizeIs(1));
    ParsedQuery pq = std::move(pqs[0]);
    QueryPlanner qp(qec, handle);
    auto qet = qp.createExecutionTree(pq);
    const qlever::PlannedQuery plannedQuery{std::move(pq), std::move(qet),
                                            *qec};
    DeltaTriplesCount countBefore = deltaTriples.getCounts();
    UpdateMetadata updateMetadata = ExecuteUpdate::executeUpdate(
        index, plannedQuery.parsedQuery(), plannedQuery.queryExecutionTree(),
        deltaTriples, handle);
    updateMetadata.countBefore_ = countBefore;
    updateMetadata.countAfter_ = deltaTriples.getCounts();
    json metadata = Server::createResponseMetadataForUpdate(
        *deltaTriples.getLocatedTriplesSharedStateReference(), plannedQuery,
        updateMetadata, tracer2);
    json locatedTriplesJson{
        {"PSO", {{"blocks-affected", 1}, {"blocks-total", 1}}},
        {"POS", {{"blocks-affected", 1}, {"blocks-total", 1}}}};
    EXPECT_THAT(metadata["located-triples"], testing::Eq(locatedTriplesJson));
  }
}

// _____________________________________________________________________________
TEST(ServerTest, configurePinnedResultWithName) {
  auto qec = ad_utility::testing::getQec();

  // Test with no pin - should not modify qec
  Server::configurePinnedResultWithName(std::nullopt, true, *qec);
  EXPECT_FALSE(qec->pinResultWithName().has_value());

  // Test with a name and valid access token - should set the pin name
  Server::configurePinnedResultWithName(
      QueryExecutionContext::PinResultWithName{"test_query_name"}, true, *qec);
  ASSERT_TRUE(qec->pinResultWithName().has_value());
  EXPECT_EQ(qec->pinResultWithName().value().name_, "test_query_name");
  EXPECT_EQ(qec->pinResultWithName().value().geoIndexSimplificationInMeters_,
            std::nullopt);

  // Reset for next test
  qec->pinResultWithName() = std::nullopt;
  // Test with name AND pinned geo var.
  Server::configurePinnedResultWithName(
      QueryExecutionContext::PinResultWithName{"test_query_name",
                                               Variable{"?geom_var"}},
      true, *qec);
  ASSERT_TRUE(qec->pinResultWithName().has_value());
  EXPECT_EQ(qec->pinResultWithName().value().name_, "test_query_name");
  EXPECT_THAT(qec->pinResultWithName().value().geoIndexVar_,
              ::testing::Optional(Variable{"?geom_var"}));
  EXPECT_EQ(qec->pinResultWithName().value().geoIndexSimplificationInMeters_,
            std::nullopt);

  // Reset for next test
  qec->pinResultWithName() = std::nullopt;
  // Test with name, geo var, AND simplification.
  Server::configurePinnedResultWithName(
      QueryExecutionContext::PinResultWithName{"test_query_name",
                                               Variable{"?geom_var"}, 10.0},
      true, *qec);
  ASSERT_TRUE(qec->pinResultWithName().has_value());
  EXPECT_EQ(qec->pinResultWithName().value().name_, "test_query_name");
  EXPECT_THAT(qec->pinResultWithName().value().geoIndexVar_,
              ::testing::Optional(Variable{"?geom_var"}));
  EXPECT_THAT(qec->pinResultWithName().value().geoIndexSimplificationInMeters_,
              ::testing::Optional(10.0));

  // Reset for next test
  qec->pinResultWithName() = std::nullopt;

  // Pinning without a valid access token is rejected with 403 Forbidden.
  serverTestHelpers::expectHttpError(
      [&] {
        Server::configurePinnedResultWithName(
            QueryExecutionContext::PinResultWithName{"test_query_name"}, false,
            *qec);
      },
      boost::beast::http::status::forbidden,
      testing::HasSubstr(
          "Pinning a result with a name requires a valid access token"));

  // Verify qec was not modified when exception was thrown
  EXPECT_FALSE(qec->pinResultWithName().has_value());
}

// _____________________________________________________________________________
TEST(ServerTest, checkAccessToken) {
  auto config = serverTestHelpers::getDefaultConfig();
  Server server{4321, 1, "accessToken", config};
  EXPECT_TRUE(server.checkAccessToken("accessToken"));

  // An invalid access token results in a 403 Forbidden response.
  serverTestHelpers::expectHttpError(
      [&] { server.checkAccessToken("invalidAccessToken"); },
      boost::beast::http::status::forbidden,
      testing::HasSubstr("Access token was provided but it was invalid"));

  // Same when the server was started without `--access-token` at all.
  Server serverWithoutToken{4322, 1, "", config};
  serverTestHelpers::expectHttpError(
      [&] { serverWithoutToken.checkAccessToken("someToken"); },
      boost::beast::http::status::forbidden,
      testing::HasSubstr("Access token was provided but server was started "
                         "without --access-token"));

  // No access token provided at all is not an error here, it just means that
  // operations requiring one are rejected later.
  EXPECT_FALSE(serverWithoutToken.checkAccessToken(std::nullopt));

  config.persistUpdates_ = false;

  Server server2{
      1234, 1, "", config, true,
  };
  EXPECT_TRUE(server2.checkAccessToken(std::nullopt));
}

// _____________________________________________________________________________
MATCHER_P2(HeaderFieldIs, field, matcher,
           absl::StrCat(std::string{boost::beast::http::to_string(field)}, " ",
                        testing::DescribeMatcher<std::string>(matcher,
                                                              negation))) {
  auto it = arg.find(field);
  if (it == arg.end()) {
    *result_listener << "which has no " << field << " header";
    return false;
  }
  auto fieldValue = it->value();
  *result_listener << "which has " << field << " with " << fieldValue;
  return testing::ExplainMatchResult(matcher, fieldValue, result_listener);
}

// _____________________________________________________________________________
auto ContentTypeIs = [](const std::string& contentType) {
  return HeaderFieldIs(http::field::content_type, testing::StrEq(contentType));
};

// _____________________________________________________________________________
auto LocationIs = [](const auto& matcher) {
  return HeaderFieldIs(http::field::location, matcher);
};

// _____________________________________________________________________________
auto HasHeader = [](http::field field) {
  return HeaderFieldIs(field, testing::Not(testing::IsEmpty()));
};

// _____________________________________________________________________________
MATCHER_P(StatusIs, status,
          absl::StrCat("status is ", negation ? "not " : "",
                       testing::PrintToString(status))) {
  auto actualStatus = arg.base().result();
  *result_listener << "which has Status " << actualStatus;
  return actualStatus == status;
}

using namespace serverTestHelpers;

// A minimal MetricsReader that returns a fixed Prometheus-format string.
// Used for testing the `/metrics` endpoint routing without a real OTEL
// provider.
class FakeMetricsReader : public ad_utility::metrics::MetricsReader {
 public:
  std::string getMetricsText() const override {
    return "# HELP fake_counter A test counter.\nfake_counter 42\n";
  }
};

// _____________________________________________________________________________
TEST(ServerTest, metricsEndpoint) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto makeServerWithMetrics =
      [&qec](
          std::shared_ptr<ad_utility::metrics::MetricsReader> metricsReader) {
        return ServerForTesting{
            1, "accessToken",
            getDefaultConfigWithName(qec->getIndex().getOnDiskBase()), false,
            std::move(metricsReader)};
      };
  auto expectMetrics = [](std::optional<std::string> accessToken,
                          ServerForTesting& server, const auto& responseMatcher,
                          const auto& bodyMatcher,
                          ad_utility::source_location l =
                              AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto request = makeGetRequest("/metrics", accessToken);
    auto response = server.process(request);

    EXPECT_THAT(response, responseMatcher);
    EXPECT_THAT(responseBodyToString(std::move(response.body())), bodyMatcher);
  };
  auto expectMetricsRequiresAccessToken = [&](auto& server) {
    expectRequiresValidAccessToken("metrics", [&] {
      expectMetrics(std::nullopt, server, testing::_, testing::_);
    });
  };
  auto UpdateRequest = [](std::string update) {
    return makeRequest(
        http::verb::post, "/",
        {{http::field::content_type, "application/sparql-update"},
         {http::field::authorization, "Bearer accessToken"}},
        std::move(update));
  };
  auto QueryRequest = [](std::string query) {
    return makeRequest(
        http::verb::post, "/",
        {{http::field::content_type, "application/sparql-query"}},
        std::move(query));
  };
  auto ExpectMetricsChange = [&makeServerWithMetrics, &expectMetrics](
                                 auto matcherBefore, auto request,
                                 auto matcherAfter,
                                 ad_utility::source_location l =
                                     AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto server = makeServerWithMetrics(ad_utility::metrics::initialize(true));
    expectMetrics("accessToken", server, StatusIs(http::status::ok),
                  matcherBefore);
    EXPECT_THAT(server.process(request), testing::_);
    expectMetrics("accessToken", server, StatusIs(http::status::ok),
                  matcherAfter);
  };
  {
    auto server = makeServerWithMetrics(nullptr);
    expectMetricsRequiresAccessToken(server);
    expectMetrics("accessToken", server, StatusIs(http::status::not_found),
                  testing::StrEq("Metrics not enabled (use --enable-metrics)"));
  }
  {
    auto server = makeServerWithMetrics(std::make_shared<FakeMetricsReader>());
    expectMetricsRequiresAccessToken(server);
    expectMetrics("accessToken", server, StatusIs(http::status::ok),
                  testing::HasSubstr("fake_counter 42"));
  }
  {
    auto server = makeServerWithMetrics(ad_utility::metrics::initialize(true));
    expectMetricsRequiresAccessToken(server);
  }
  {
    auto server = makeServerWithMetrics(ad_utility::metrics::initialize(true));
    // `qlever_build_info` is always present with a value of 1 and carries the
    // build metadata in its labels.
    expectMetrics(
        "accessToken", server, StatusIs(http::status::ok),
        testing::HasSubstr(
            "qlever_build_info{compile_time=\"time of compilation not set\","
            "compiler=\"compiler not set\","
            "compiler_version=\"compiler version not set\","
            "cxx_standard=\"c++ standard not set\","
            "git_hash=\"git short hash not set\","
            "version=\"project version not set\"} 1"));
  }
  Label update{"operation", "update"};
  Label query{"operation", "query"};
  Label syntaxError{"type", "syntax"};
  std::string_view qleverDeltaTriples = "qlever_delta_triples";
  std::string_view qleverSparqlOperationStartedTotal =
      "qlever_sparql_operation_started_total";
  std::string_view qleverSparqlOperationRunning =
      "qlever_sparql_operation_running";
  std::string_view qleverSparqlOperationErrorsTotal =
      "qlever_sparql_operation_errors_total";
  std::string_view qleverIndexRebuildInProgress =
      "qlever_index_rebuild_in_progress";
  std::string_view qleverIndexNumTriples = "qlever_index_num_triples";
  Label inserted{"type", "inserted"};
  Label deleted{"type", "deleted"};
  ExpectMetricsChange(
      testing::AllOf(IsZero(qleverDeltaTriples),
                     IsZero(qleverSparqlOperationStartedTotal, update),
                     IsZero(qleverSparqlOperationStartedTotal, query),
                     IsZero(qleverSparqlOperationRunning, update),
                     IsZero(qleverSparqlOperationRunning, query)),
      UpdateRequest("INSERT DATA { <a> <b> <c> . <d> <e> <f> }"),
      testing::AllOf(MetricIs(qleverDeltaTriples, "2"),
                     MetricIs(qleverSparqlOperationStartedTotal, "1", update),
                     IsZero(qleverSparqlOperationStartedTotal, query),
                     IsZero(qleverSparqlOperationRunning, update),
                     IsZero(qleverSparqlOperationRunning, query)));
  // The delta triples are also reported per type (inserted or deleted), and
  // the number of triples in the index does not change with updates.
  ExpectMetricsChange(
      testing::AllOf(IsZero(qleverDeltaTriples),
                     IsZero(qleverDeltaTriples, inserted),
                     IsZero(qleverDeltaTriples, deleted),
                     MetricIs(qleverIndexNumTriples, "1")),
      UpdateRequest(
          "INSERT DATA { <d> <e> <f> } ; DELETE DATA { <a> <b> <c> }"),
      testing::AllOf(MetricIs(qleverDeltaTriples, "2"),
                     MetricIs(qleverDeltaTriples, "1", inserted),
                     MetricIs(qleverDeltaTriples, "1", deleted),
                     MetricIs(qleverIndexNumTriples, "1")));
  ExpectMetricsChange(
      testing::AllOf(IsZero(qleverDeltaTriples),
                     IsZero(qleverSparqlOperationStartedTotal, update),
                     IsZero(qleverSparqlOperationStartedTotal, query),
                     IsZero(qleverSparqlOperationRunning, update),
                     IsZero(qleverSparqlOperationRunning, query)),
      QueryRequest("SELECT * WHERE { ?s ?p ?o } LIMIT 10"),
      testing::AllOf(MetricIs(qleverDeltaTriples, "0"),
                     IsZero(qleverSparqlOperationStartedTotal, update),
                     MetricIs(qleverSparqlOperationStartedTotal, "1", query),
                     IsZero(qleverSparqlOperationRunning, update),
                     IsZero(qleverSparqlOperationRunning, query)));
  // No rebuild is running during a normal query, so the rebuild-in-progress
  // gauge reads 0 both before and after.
  ExpectMetricsChange(IsZero(qleverIndexRebuildInProgress),
                      QueryRequest("SELECT * WHERE { ?s ?p ?o } LIMIT 10"),
                      IsZero(qleverIndexRebuildInProgress));
  ExpectMetricsChange(
      IsZero(qleverSparqlOperationErrorsTotal, syntaxError),
      QueryRequest("Foo"),
      MetricIs(qleverSparqlOperationErrorsTotal, "1", syntaxError));
  ExpectMetricsChange(
      IsZero(qleverSparqlOperationErrorsTotal, syntaxError),
      UpdateRequest("SELECT * WHERE { ?s ?p ?o } Limit 10"),
      MetricIs(qleverSparqlOperationErrorsTotal, "1", syntaxError));
}

// _____________________________________________________________________________
TEST(ServerTest, pingEndpoint) {
  auto [cleanup, logStream] = setGlobalLoggingStreamToStringStream();

  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());

  // Without a `msg` parameter.
  auto response = server.process(makeGetRequest("/ping"));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_THAT(responseBodyToString(std::move(response.body())),
              testing::StrEq("This QLever server is up and running\n"));
  EXPECT_THAT(logStream.str(),
              ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(
                  testing::HasSubstr("Alive check without message")));

  // With a `msg` parameter; the response is the same regardless of the
  // message, which is only used for logging.
  logStream.str("");
  response = server.process(makeGetRequest("/ping?msg=hello"));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_THAT(responseBodyToString(std::move(response.body())),
              testing::StrEq("This QLever server is up and running\n"));
  EXPECT_THAT(logStream.str(),
              ifLogLevelIsCompiledIn<LogLevel::Enum::INFO>(
                  testing::HasSubstr("Alive check with message \"hello\"")));
}

// _____________________________________________________________________________
TEST(ServerTest, setRuntimeParameters) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::stripColumns_>(false);

  // Setting a runtime parameter requires a valid access token.
  expectRequiresValidAccessToken("setting runtime parameters", [&] {
    server.process(makeGetRequest("/?strip-columns=true"));
  });
  EXPECT_FALSE(globalRuntimeParameters.rlock()->stripColumns_.get());

  // With a valid access token, the parameter is set and the response reports
  // the full, updated settings map.
  auto response =
      server.process(makeGetRequest("/?strip-columns=true", "accessToken"));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_TRUE(globalRuntimeParameters.rlock()->stripColumns_.get());
  auto body = responseBodyAsJson(std::move(response));
  ASSERT_TRUE(body.has_value());
  EXPECT_THAT(body.value().at("strip-columns"), testing::Eq("true"));
}

// _____________________________________________________________________________
TEST(ServerTest, setIndexAndTextDescription) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());

  auto expectDescriptionSettable = [&server](std::string_view paramName,
                                             std::string_view newName,
                                             std::string_view jsonKey) {
    auto url = absl::StrCat("/?", paramName, "=", newName);

    // Setting the description requires a valid access token.
    expectRequiresValidAccessToken(
        paramName, [&] { server.process(makeGetRequest(url)); });

    // With a valid access token, the description is set and the response
    // reports the updated index statistics.
    auto response = server.process(makeGetRequest(url, "accessToken"));
    EXPECT_THAT(response, StatusIs(http::status::ok));
    auto body = responseBodyAsJson(std::move(response));
    ASSERT_TRUE(body.has_value());
    EXPECT_THAT(body.value().at(jsonKey), testing::Eq(newName));
  };

  expectDescriptionSettable("index-description", "new-kb-name", "name-index");
  EXPECT_THAT(server.getIndex().getKbName(), testing::Eq("new-kb-name"));

  expectDescriptionSettable("text-description", "new-text-name",
                            "name-text-index");
  EXPECT_THAT(server.getIndex().getTextName(), testing::Eq("new-text-name"));
}

// _____________________________________________________________________________
TEST(ServerTest, clearDeltaTriples) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());

  auto expectCounts = [&server](DeltaTriplesCount expected) {
    EXPECT_THAT(server.deltaTriplesManager()
                    .getCurrentLocatedTriplesSharedState()
                    ->counts_,
                testing::Optional(testing::Eq(expected)));
  };

  auto insertRequest =
      makeRequest(http::verb::post, "/",
                  {{http::field::content_type, "application/sparql-update"},
                   {http::field::authorization, "Bearer accessToken"}},
                  "INSERT DATA { <d> <e> <f> }");
  EXPECT_THAT(server.process(insertRequest), StatusIs(http::status::ok));
  expectCounts(DeltaTriplesCount{1, 0});

  // The command requires a valid access token.
  expectRequiresValidAccessToken("clear-delta-triples", [&] {
    server.process(makeGetRequest("/?cmd=clear-delta-triples"));
  });
  expectCounts(DeltaTriplesCount{1, 0});

  // With a valid access token, the delta triples are cleared and the response
  // reports the (now empty) resulting counts.
  auto response = server.process(
      makeGetRequest("/?cmd=clear-delta-triples", "accessToken"));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_THAT(responseBodyAsJson(std::move(response)),
              testing::Optional(testing::Eq(
                  json{{"inserted", 0}, {"deleted", 0}, {"total", 0}})));
  expectCounts(DeltaTriplesCount{0, 0});
}

// Test that `determineUseDeltaTriples` returns the value of the URL parameter
// if given and the runtime parameter otherwise.
TEST(ServerTest, determineUseDeltaTriples) {
  // Without a URL parameter, the runtime parameter decides.
  {
    auto cleanup =
        setRuntimeParameterForTest<&RuntimeParameters::useDeltaTriplesDefault_>(
            true);
    EXPECT_TRUE(Server::determineUseDeltaTriples(std::nullopt));
  }
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::useDeltaTriplesDefault_>(
          false);
  EXPECT_FALSE(Server::determineUseDeltaTriples(std::nullopt));

  // The URL parameter overrides the runtime parameter.
  EXPECT_TRUE(Server::determineUseDeltaTriples("true"));
  EXPECT_FALSE(Server::determineUseDeltaTriples("false"));

  // A value other than `true` or `false` is rejected.
  expectHttpError([] { Server::determineUseDeltaTriples("yes"); },
                  http::status::bad_request,
                  testing::HasSubstr("must be `true` or `false`"));
}

// Test that a query without the delta triples sees the index as it was built,
// and that an update always uses the delta triples.
TEST(ServerTest, queryWithoutDeltaTriples) {
  // An index with the triple `<a> <b> <c>`.
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());

  // Send `update` to the server and return the response. Insert the triple
  // `<a> <b> <d>` that way.
  auto update = [&server](std::string target, std::string update) {
    return server.process(
        makeRequest(http::verb::post, std::move(target),
                    {{http::field::content_type, "application/sparql-update"},
                     {http::field::authorization, "Bearer accessToken"}},
                    std::move(update)));
  };
  EXPECT_THAT(update("/", "INSERT DATA { <a> <b> <d> }"),
              StatusIs(http::status::ok));

  // Return the objects of `<a> <b>` as seen by a query, and the two expected
  // results (with and without the inserted triple).
  auto resultOfQuery = [&server](std::string target) {
    auto response = server.process(
        makeRequest(http::verb::post, std::move(target),
                    {{http::field::content_type, "application/sparql-query"},
                     {http::field::accept, "text/tab-separated-values"}},
                    "SELECT ?o { <a> <b> ?o } ORDER BY ?o"));
    EXPECT_THAT(response, StatusIs(http::status::ok));
    return responseBodyToString(std::move(response.body()));
  };
  std::string withDeltaTriples = "?o\n<c>\n<d>\n";
  std::string withoutDeltaTriples = "?o\n<c>\n";

  // By default, a query uses the delta triples. The same query without them
  // gives a different result (in particular, not the cached one).
  EXPECT_EQ(resultOfQuery("/"), withDeltaTriples);
  EXPECT_EQ(resultOfQuery("/?use-delta-triples=false"), withoutDeltaTriples);
  EXPECT_EQ(resultOfQuery("/?use-delta-triples=true"), withDeltaTriples);

  // The same with the runtime parameter set to `false`.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::useDeltaTriplesDefault_>(
          false);
  EXPECT_EQ(resultOfQuery("/"), withoutDeltaTriples);
  EXPECT_EQ(resultOfQuery("/?use-delta-triples=true"), withDeltaTriples);

  // An update still sees the delta triples (it inserts `<a> <b> <e>` because
  // of the inserted triple), and a query without delta triples is not
  // affected by it.
  EXPECT_THAT(update("/", "INSERT { <a> <b> <e> } WHERE { <a> <b> <d> }"),
              StatusIs(http::status::ok));
  EXPECT_EQ(resultOfQuery("/?use-delta-triples=true"), "?o\n<c>\n<d>\n<e>\n");
  EXPECT_EQ(resultOfQuery("/"), withoutDeltaTriples);

  // The URL parameter is rejected for an update.
  auto response =
      update("/?use-delta-triples=false", "INSERT DATA { <a> <b> <f> }");
  EXPECT_THAT(response, StatusIs(http::status::bad_request));
  EXPECT_THAT(responseBodyToString(std::move(response.body())),
              testing::HasSubstr("is only supported for queries"));
}

// _____________________________________________________________________________
TEST(ServerTest, vacuumDeltaTriples) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());

  auto expectCounts = [&server](DeltaTriplesCount expected) {
    EXPECT_THAT(server.deltaTriplesManager()
                    .getCurrentLocatedTriplesSharedState()
                    ->counts_,
                testing::Optional(testing::Eq(expected)));
  };

  // Without this, the single block of the (tiny) test index doesn't meet the
  // minimum size for `vacuum` to process it.
  auto cleanup =
      setRuntimeParameterForTest<&RuntimeParameters::vacuumMinimumBlockSize_>(
          size_t{0});

  // Insert a triple that is already in the index; this is a redundant
  // insertion that `vacuum` should remove.
  auto insertRequest =
      makeRequest(http::verb::post, "/",
                  {{http::field::content_type, "application/sparql-update"},
                   {http::field::authorization, "Bearer accessToken"}},
                  "INSERT DATA { <a> <b> <c> }");
  EXPECT_THAT(server.process(insertRequest), StatusIs(http::status::ok));
  expectCounts(DeltaTriplesCount{1, 0});

  // The command requires a valid access token.
  expectRequiresValidAccessToken("vacuum-delta-triples", [&] {
    server.process(makeGetRequest("/?cmd=vacuum-delta-triples"));
  });
  expectCounts(DeltaTriplesCount{1, 0});

  // With a valid access token, the redundant insertion is vacuumed away and
  // the response reports the resulting stats.
  auto response = server.process(
      makeGetRequest("/?cmd=vacuum-delta-triples", "accessToken"));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  auto body = responseBodyAsJson(std::move(response));
  ASSERT_TRUE(body.has_value());
  EXPECT_EQ(body.value()["external"]["insertionsRemoved"], 1);
  expectCounts(DeltaTriplesCount{0, 0});
}

// _____________________________________________________________________________
TEST(ServerTest, processCommands) {
  auto server = makeServerForTesting(getDefaultConfig().baseName_);

  // An unknown `cmd=` value results in a 400 Bad Request response.
  expectHttpError(
      [&] { server.process(makeGetRequest("/?cmd=not-a-real-command")); },
      boost::beast::http::status::bad_request,
      testing::HasSubstr(
          "Unknown value \"not-a-real-command\" for parameter \"cmd\""));
}

// Test that a request with neither a known URL parameter nor a known path is
// answered with an error response.
TEST(ServerTest, unknownParametersAndPath) {
  auto server = makeServerForTesting(getDefaultConfig().baseName_);

  // An unknown URL parameter results in a 400 Bad Request response.
  auto response = server.process(makeGetRequest("/?nexistepas=1"));
  EXPECT_THAT(response, StatusIs(http::status::bad_request));
  EXPECT_THAT(responseBodyToString(std::move(response.body())),
              testing::StrEq("Unknown query parameters"));

  // An unknown path without URL parameters results in a 404 Not Found response.
  response = server.process(makeGetRequest("/nexistepas"));
  EXPECT_THAT(response, StatusIs(http::status::not_found));
  EXPECT_THAT(responseBodyToString(std::move(response.body())),
              testing::StrEq("Unknown path"));
}

// _____________________________________________________________________________
TEST(ServerTest, handleHttpRequest) {
  auto server = makeServerForTesting(getDefaultConfig().baseName_);
  auto response = server.handleHttpRequest(makeRequest(http::verb::options));

  // OPTIONS is answered directly with CORS headers, without dispatching.
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_THAT(response, HeaderFieldIs(http::field::access_control_allow_origin,
                                      testing::StrEq("*")));
  EXPECT_THAT(response, HeaderFieldIs(http::field::access_control_allow_headers,
                                      testing::StrEq("*")));
  EXPECT_THAT(response, HeaderFieldIs(http::field::access_control_allow_methods,
                                      testing::StrEq("GET, POST, OPTIONS")));

  // A normal successful request also gets the CORS headers.
  response = server.handleHttpRequest(makeGetRequest("/?default"));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_THAT(response, HeaderFieldIs(http::field::access_control_allow_origin,
                                      testing::StrEq("*")));

  // Valid token format, wrong value: `HttpError` -> forbidden.
  response = server.handleHttpRequest(makeRequest(
      http::verb::get, "/",
      {{http::field::authorization, "Bearer correct_format_wrong_token"}}));
  EXPECT_THAT(response, StatusIs(http::status::forbidden));

  // Missing "Bearer " prefix: generic exception -> bad_request.
  response = server.handleHttpRequest(makeRequest(
      http::verb::get, "/",
      {{http::field::authorization, "correct_token_wrong_format"}}));
  EXPECT_THAT(response, StatusIs(http::status::bad_request));

  // A `timeout` above the server default without a valid access token is
  // rejected before the query runs: `HttpError` -> forbidden.
  response = server.handleHttpRequest(makePostRequest(
      "/?timeout=60s", "application/sparql-query", "ASK { ?s ?p ?o }"));
  EXPECT_THAT(response, StatusIs(http::status::forbidden));
  EXPECT_THAT(
      responseBodyToString(std::move(response.body())),
      testing::HasSubstr("User submitted timeout was higher than what is "
                         "currently allowed by this instance (30s)"));

  // A `timeout` that is not strictly positive is rejected before the query
  // runs, with and without a valid access token: `HttpError` -> bad_request.
  for (std::string_view timeout : {"0s", "-1s", "-9000000000000000ms"}) {
    for (std::string_view token : {"", "&access-token=accessToken"}) {
      response = server.handleHttpRequest(
          makePostRequest(absl::StrCat("/?timeout=", timeout, token),
                          "application/sparql-query", "ASK { ?s ?p ?o }"));
      EXPECT_THAT(response, StatusIs(http::status::bad_request));
      EXPECT_THAT(
          responseBodyToString(std::move(response.body())),
          testing::HasSubstr(absl::StrCat("User submitted timeout '", timeout,
                                          "' must be strictly positive")));
    }
  }

  // A `timeout` that cannot be parsed or that overflows the time limit in
  // milliseconds is rejected likewise: `HttpError` -> bad_request.
  for (std::string_view timeout :
       {"abc", "9300000000000000s", "-9300000000000000s"}) {
    response = server.handleHttpRequest(
        makePostRequest(absl::StrCat("/?timeout=", timeout),
                        "application/sparql-query", "ASK { ?s ?p ?o }"));
    EXPECT_THAT(response, StatusIs(http::status::bad_request));
    EXPECT_THAT(responseBodyToString(std::move(response.body())),
                testing::HasSubstr(absl::StrCat("Failed to convert string '",
                                                timeout, "' to duration")));
  }
}

// _____________________________________________________________________________
TEST(ServerTest, makeWebSocketSessionSupplier) {
  Server server{4511, 1, "accessToken", getDefaultConfig()};
  boost::asio::any_io_executor ioExecutor;

  ASSERT_TRUE(server.queryHub_.expired());
  {
    auto handler = server.makeWebSocketSessionSupplier(ioExecutor);
    // `handler` owns the `QueryHub` via its captured `shared_ptr`, so the
    // `weak_ptr` member is alive as long as `handler` is.
    EXPECT_FALSE(server.queryHub_.expired());

    // Calling it again while the first handler is still alive violates the
    // "only once" contract.
    AD_EXPECT_THROW_WITH_MESSAGE(
        server.makeWebSocketSessionSupplier(ioExecutor),
        testing::HasSubstr(
            "`queryHub_` has already been initialized; "
            "`makeWebSocketSessionSupplier` must only be called once."));
  }  // Here is the local variable `handler` out of scope and destroyed.
  EXPECT_TRUE(server.queryHub_.expired());
}

// _____________________________________________________________________________
TEST(ServerTest, gspHead) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> . <a> <b> <d> ."});
  // Each request runs on a fresh server, so that the sub-tests are
  // independent of each other.
  auto testHead = [&qec](
                      const std::optional<std::string>& accept,
                      ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto head = makeRequest(http::verb::head, "/?default");
    if (accept.has_value()) {
      head.set(http::field::accept, accept.value());
    }
    auto response =
        makeServerForTesting(qec->getIndex().getOnDiskBase()).process(head);
    EXPECT_THAT(response, ContentTypeIs(accept.value_or("text/turtle")));
    EXPECT_THAT(responseBodyToString(std::move(response.body())),
                testing::IsEmpty());
  };
  testHead(std::nullopt);
  testHead("text/csv");
  testHead("text/tab-separated-values");
  testHead("text/turtle");
  testHead("application/qlever-results+json");
}

// _____________________________________________________________________________
TEST(ServerTest, gspGet) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> . <a> <b> <d> ."});
  // Each request runs on a fresh server, so that the sub-tests are
  // independent of each other.
  auto testGet = [&qec](
                     const std::optional<std::string>& accept,
                     const testing::Matcher<const std::string&>& bodyMatcher,
                     ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto get = makeGetRequest("/?default");
    if (accept.has_value()) {
      get.set(http::field::accept, accept.value());
    }
    // The body of the response is computed lazily and refers to the server,
    // so the server has to outlive the response.
    auto server = makeServerForTesting(qec->getIndex().getOnDiskBase());
    auto response = server.process(get);
    EXPECT_THAT(response, ContentTypeIs(accept.value_or("text/turtle")));
    EXPECT_THAT(responseBodyToString(std::move(response.body())), bodyMatcher);
  };
  testGet(std::nullopt, testing::Eq("<a> <b> <c> .\n<a> <b> <d> .\n"));
  testGet("text/csv", testing::Eq("<a>,<b>,<c>\n<a>,<b>,<d>\n"));
  testGet("text/tab-separated-values",
          testing::Eq("<a>\t<b>\t<c>\n<a>\t<b>\t<d>\n"));
  testGet("text/turtle", testing::Eq("<a> <b> <c> .\n<a> <b> <d> .\n"));
}

// _____________________________________________________________________________
TEST(ServerTest, gspPut) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> . <a> <b> <d> ."});
  // Each request runs on a fresh server, so that the sub-tests are
  // independent of each other.
  auto testPut = [&qec](
                     const std::string& contentType, const std::string& body,
                     const std::string& graph, const auto& bodyMatcher,
                     ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto request =
        makeRequest(http::verb::put, "/?" + graph,
                    {{http::field::authorization, "Bearer accessToken"}}, body);
    request.set(http::field::content_type, contentType);
    auto response =
        makeServerForTesting(qec->getIndex().getOnDiskBase()).process(request);
    EXPECT_THAT(response, bodyMatcher);
  };
  testPut("text/turtle", "<a> <b> <c> .", "default",
          StatusIs(http::status::ok));
  testPut("text/turtle", "<a> <b> <c> .", "graph=foo",
          StatusIs(http::status::created));
}

// _____________________________________________________________________________
TEST(ServerTest, gspDelete) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> . <a> <b> <d> ."});
  // Each request runs on a fresh server, so that the sub-tests are
  // independent of each other.
  auto testDelete = [&qec](const std::string& graph, const auto& bodyMatcher,
                           ad_utility::source_location l =
                               AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto request =
        makeRequest(http::verb::delete_, "/?" + graph,
                    {{http::field::authorization, "Bearer accessToken"}});
    auto response =
        makeServerForTesting(qec->getIndex().getOnDiskBase()).process(request);
    EXPECT_THAT(response, bodyMatcher);
  };
  testDelete("default", StatusIs(http::status::ok));
  testDelete("graph=foo", StatusIs(http::status::not_found));
}

MATCHER(PairwiseUnequal, "contains no duplicate elements") {
  const auto& container = arg;
  auto begin = std::begin(container);
  auto end = std::end(container);

  for (auto it = begin; it != end; ++it) {
    for (auto jt = std::next(it); jt != end; ++jt) {
      if (*it == *jt) {
        *result_listener << "duplicate value found: "
                         << ::testing::PrintToString(*it);
        return false;
      }
    }
  }
  return true;
}

// _____________________________________________________________________________
TEST(ServerTest, gspPost) {
  // TODO<qup42> test more thoroughly including the exact delta triples state
  auto baseName = gtestCurrentTestName();
  makeTestIndex(baseName, "");
  auto serverForTesting = makeServerForTesting(baseName);
  auto expectPost = [&serverForTesting](std::string body,
                                        const auto& responseMatcher) {
    auto request =
        makeRequest(http::verb::post, "/?graph=foo",
                    {{http::field::authorization, "Bearer accessToken"},
                     {http::field::host, "example.org"},
                     {http::field::content_type, "text/turtle"}},
                    std::move(body));
    auto response = serverForTesting.process(request);
    EXPECT_THAT(response, responseMatcher);
  };
  auto NumDeltaTriples = [](const auto& matcher) {
    return testing::ResultOf(
        [](const ServerForTesting& server) {
          return server.deltaTriplesManager()
              .getCurrentLocatedTriplesSharedState()
              ->getLocatedTriplesForPermutation<false>(Permutation::PSO)
              .numTriplesForTesting();
        },
        matcher);
  };
  expectPost("", StatusIs(http::status::no_content));
  EXPECT_THAT(serverForTesting, NumDeltaTriples(testing::Eq(0)));
  expectPost("<a> <b> <c> .", StatusIs(http::status::ok));
  EXPECT_THAT(serverForTesting, NumDeltaTriples(testing::Eq(1)));
}

// _____________________________________________________________________________
TEST(ServerTest, gspPostCreateNewGraph) {
  auto testPost = [](ServerForTesting serverForTesting, auto request,
                     const auto& bodyMatcher,
                     ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    auto response = serverForTesting.process(request);
    EXPECT_THAT(response, bodyMatcher);
    return response;
  };

  // Insert a payload into a new graph chosen by the server 1000 times. Check
  // that the returned graph has the expected format and that no graph is
  // selected twice.
  {
    std::string basename = "ServerTest_gspPostCreateNewGraph";
    auto index = makeTestIndex(basename, "");
    auto testPostCreateNewGraph =
        [&testPost, &basename](const std::string& body, const auto& bodyMatcher,
                               ad_utility::source_location l =
                                   AD_CURRENT_SOURCE_LOC()) -> std::string {
      auto request =
          makeRequest(http::verb::post,
                      "/?graph=http%3A%2F%2Fexample.org%2Fhttp-graph-store",
                      {{http::field::authorization, "Bearer accessToken"},
                       {http::field::host, "example.org"},
                       {http::field::content_type, "text/turtle"}},
                      body);
      auto response =
          testPost(makeServerForTesting(basename), request, bodyMatcher, l);
      return response.at(http::field::location);
    };
    std::vector<std::string> locations;
    for (int i = 0; i < 10; ++i) {
      auto location = testPostCreateNewGraph(
          "<a> <b> <c>",
          testing::AllOf(
              // Check that the random part of the graph is a V4 UUID.
              LocationIs(MatchesRegex(
                  R"(http://qlever\.cs\.uni-freiburg\.de/builtin-functions/graph/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12})")),
              StatusIs(http::status::created)));
      locations.push_back(location);
    }
    EXPECT_THAT(locations, PairwiseUnequal());
  }

  // Same behavior via Direct Graph Identification: POST `/http-graph-store`
  // with no `?graph=`. The graph IRI is constructed from `Host` + path and
  // matches the instance's graph store URL, so a new graph is created.
  testPost(
      makeServerForTesting("ServerTest_gspPostCreateNewGraph"),
      makeRequest(http::verb::post, "/http-graph-store",
                  {{http::field::authorization, "Bearer accessToken"},
                   {http::field::host, "example.org"},
                   {http::field::content_type, "text/turtle"}},
                  "<a> <b> <c>"),
      testing::AllOf(
          LocationIs(MatchesRegex(
              R"(http://qlever\.cs\.uni-freiburg\.de/builtin-functions/graph/[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12})")),
          StatusIs(http::status::created)));

  auto IsPostNoCreatedGraph = [](http::status status) {
    return testing::AllOf(StatusIs(status),
                          testing::Not(HasHeader(http::field::location)));
  };
  // Here we only care that logic for creating a new graph doesn't fire. The
  // updated triples are not the primary concern here.
  testPost(makeServerForTesting("ServerTest_gspPostCreateNewGraph"),
           makeRequest(http::verb::post, "/?default",
                       {{http::field::authorization, "Bearer accessToken"},
                        {http::field::host, "example.org"},
                        {http::field::content_type, "text/turtle"}},
                       "<a> <b> <c>"),
           IsPostNoCreatedGraph(http::status::ok));
  testPost(makeServerForTesting("ServerTest_gspPostCreateNewGraph"),
           makeRequest(http::verb::post, "/?graph=foo",
                       {{http::field::authorization, "Bearer accessToken"},
                        {http::field::host, "example.org"},
                        {http::field::content_type, "text/turtle"}},
                       "<a> <b> <c>"),
           IsPostNoCreatedGraph(http::status::ok));
}

// _____________________________________________________________________________
namespace {
// Runs `runRequests` on a fresh server that writes its query event log to a
// temporary file, and returns the lines that were logged.
template <typename Func>
std::vector<std::string> runWithEventLog(Func runRequests) {
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> . <a> <b> <d> ."});
  auto [path, cleanup] = ad_utility::testing::filenameForTesting();
  {
    auto serverForTesting =
        makeServerForTesting(qec->getIndex().getOnDiskBase(), path);
    runRequests(serverForTesting);
  }  // server (hence log) destroyed - queue drained, file closed
  return ad_utility::testing::readLines(path);
}

// Parse each JSONL line of a query event log.
std::vector<json> parseEventLog(const std::vector<std::string>& lines) {
  std::vector<json> events;
  for (const auto& line : lines) {
    events.push_back(json::parse(line));
  }
  return events;
}
}  // namespace

// _____________________________________________________________________________
// A successful query writes a `start` event carrying the X-Real-IP client IP
// and an `end` event with status "ok".
TEST(ServerTest, queryEventLogRecordsOkAndClientIp) {
  auto lines = runWithEventLog([](auto& server) {
    auto request = makePostRequest("/", "application/sparql-query",
                                   "SELECT * WHERE { ?a ?b ?c }");
    request.set("X-Real-IP", "10.0.0.5");
    request.set(http::field::accept, "application/sparql-results+json");
    EXPECT_THAT(server.process(request), StatusIs(http::status::ok));
  });

  // The TUI byte-slices the timestamp, so every line must begin with
  // `{"ts-ms":`.
  for (const auto& line : lines) {
    EXPECT_THAT(line, ::testing::StartsWith("{\"ts-ms\":"));
  }

  auto events = parseEventLog(lines);
  ASSERT_EQ(events.size(), 2u);
  const auto& start = events.front();
  const auto& end = events.back();

  EXPECT_EQ(start.at("event").get<std::string>(), "start");
  EXPECT_GT(start.at("ts-ms").get<int64_t>(), 0);
  EXPECT_FALSE(start.at("qid").get<std::string>().empty());
  EXPECT_EQ(start.at("client-ip").get<std::string>(), "10.0.0.5");
  EXPECT_EQ(start.at("type").get<std::string>(), "query");
  EXPECT_EQ(start.at("query").get<std::string>(),
            "SELECT * WHERE { ?a ?b ?c }");

  EXPECT_EQ(end.at("event").get<std::string>(), "end");
  EXPECT_EQ(end.at("status").get<std::string>(), "ok");
  // One end per start: same qid, end not before start.
  EXPECT_EQ(end.at("qid").get<std::string>(),
            start.at("qid").get<std::string>());
  EXPECT_GE(end.at("ts-ms").get<int64_t>(), start.at("ts-ms").get<int64_t>());
}

// _____________________________________________________________________________
// An update is written as `"type":"update"` in its `start` event. The type
// comes from the parsed operations, so it has to be known before the operation
// is registered, because that is when the `start` event is written.
TEST(ServerTest, queryEventLogRecordsUpdateOperation) {
  auto events = parseEventLog(runWithEventLog([](auto& server) {
    // Updates are only accepted with a valid access token.
    auto request =
        makeRequest(http::verb::post, "/",
                    {{http::field::content_type, "application/sparql-update"},
                     {http::field::authorization, "Bearer accessToken"}},
                    "INSERT DATA { <a> <b> <e> }");
    EXPECT_THAT(server.process(request), StatusIs(http::status::ok));
  }));
  ASSERT_EQ(events.size(), 2u);
  const auto& start = events.front();
  const auto& end = events.back();

  EXPECT_EQ(start.at("event").get<std::string>(), "start");
  EXPECT_EQ(start.at("type").get<std::string>(), "update");
  EXPECT_EQ(start.at("query").get<std::string>(),
            "INSERT DATA { <a> <b> <e> }");

  EXPECT_EQ(end.at("event").get<std::string>(), "end");
  EXPECT_EQ(end.at("status").get<std::string>(), "ok");
  EXPECT_EQ(end.at("qid").get<std::string>(),
            start.at("qid").get<std::string>());
}

// _____________________________________________________________________________
// When the client sends its own `Query-Id`, `Server::getQueryId` takes a
// different path. It has to report the operation type there as well, and it
// has to use the id that the client sent.
TEST(ServerTest, queryEventLogRecordsOperationForCustomQueryId) {
  auto events = parseEventLog(runWithEventLog([](auto& server) {
    auto request =
        makeRequest(http::verb::post, "/",
                    {{http::field::content_type, "application/sparql-update"},
                     {http::field::authorization, "Bearer accessToken"}},
                    "INSERT DATA { <a> <b> <e> }");
    request.set("Query-Id", "100");
    EXPECT_THAT(server.process(request), StatusIs(http::status::ok));
  }));
  ASSERT_EQ(events.size(), 2u);
  EXPECT_EQ(events.front().at("qid").get<std::string>(), "100");
  EXPECT_EQ(events.front().at("type").get<std::string>(), "update");
  EXPECT_EQ(events.back().at("qid").get<std::string>(), "100");
}

// _____________________________________________________________________________
// A graph store request is logged with the type of the SPARQL that it is
// translated into. A `PUT` becomes two updates and is logged as
// `"type":"update"`, a `GET` becomes a single `CONSTRUCT` and is logged as
// `"type":"query"`. Both use a single query id, so each request writes exactly
// one `start` and one `end` event.
TEST(ServerTest, queryEventLogRecordsGraphStoreOperation) {
  {
    // A `PUT` needs an access token and becomes two update operations.
    // Writing to a graph that did not exist before answers 201, not 200.
    auto events = parseEventLog(runWithEventLog([](auto& server) {
      auto put =
          makeRequest(http::verb::put, "/?graph=foo",
                      {{http::field::authorization, "Bearer accessToken"}},
                      "<a> <b> <c> .");
      put.set(http::field::content_type, "text/turtle");
      EXPECT_THAT(server.process(put), StatusIs(http::status::created));
    }));
    ASSERT_EQ(events.size(), 2u);
    EXPECT_EQ(events.front().at("type").get<std::string>(), "update");
    // The logged operation is not SPARQL. Request bodies can be very large,
    // so only a shortened description is logged.
    EXPECT_THAT(events.front().at("query").get<std::string>(),
                ::testing::StartsWith("Graph Store PUT Operation"));
    // The event status is the query outcome, not the HTTP code.
    EXPECT_EQ(events.back().at("status").get<std::string>(), "ok");
  }
  {
    // A `GET` needs no access token and becomes a single `CONSTRUCT` query.
    auto events = parseEventLog(runWithEventLog([](auto& server) {
      EXPECT_THAT(server.process(makeGetRequest("/?default")),
                  StatusIs(http::status::ok));
    }));
    ASSERT_EQ(events.size(), 2u);
    EXPECT_EQ(events.front().at("type").get<std::string>(), "query");
  }
}

// _____________________________________________________________________________
// A query that fails during planning writes an `end` event with status
// "failed". It parses (so `start` is written), then planning throws.
TEST(ServerTest, queryEventLogRecordsFailedStatus) {
  auto events = parseEventLog(runWithEventLog([](auto& server) {
    server.process(makePostRequest(
        "/", "application/sparql-query",
        "SELECT * WHERE { ?text ql:contains-entity ?scientist }"));
  }));
  ASSERT_EQ(events.size(), 2u);
  const auto& start = events.front();
  const auto& end = events.back();

  EXPECT_EQ(start.at("event").get<std::string>(), "start");
  EXPECT_EQ(start.at("query").get<std::string>(),
            "SELECT * WHERE { ?text ql:contains-entity ?scientist }");

  EXPECT_EQ(end.at("event").get<std::string>(), "end");
  EXPECT_EQ(end.at("status").get<std::string>(), "failed");
  // One end per start: same qid.
  EXPECT_EQ(end.at("qid").get<std::string>(),
            start.at("qid").get<std::string>());
}

// _____________________________________________________________________________
// An operation that cannot be parsed writes no events at all, not even a
// `start`. Parsing happens before the operation is registered, so such an
// operation never gets a query id. Operations that fail later, during
// execution, do get one and are logged with status "failed".
TEST(ServerTest, queryEventLogIgnoresUnparsableOperations) {
  auto lines = runWithEventLog([](auto& server) {
    // This is not a valid SPARQL query.
    server.process(makePostRequest("/", "application/sparql-query", "Foo"));
    // A query sent to the update endpoint fails while parsing as an update.
    server.process(
        makeRequest(http::verb::post, "/",
                    {{http::field::content_type, "application/sparql-update"},
                     {http::field::authorization, "Bearer accessToken"}},
                    "SELECT * WHERE { ?s ?p ?o }"));
  });

  EXPECT_THAT(lines, testing::IsEmpty());
}

namespace {
// Occupy the (single) thread of the `pool` until the returned promise is
// fulfilled, and return only once the thread is occupied.
std::shared_ptr<std::promise<void>> occupyPool(
    boost::asio::static_thread_pool& pool) {
  auto release = std::make_shared<std::promise<void>>();
  auto occupied = std::make_shared<std::promise<void>>();
  boost::asio::post(pool,
                    [release = release->get_future().share(), occupied]() {
                      occupied->set_value();
                      release.wait();
                    });
  occupied->get_future().wait();
  return release;
}

// Wait until all tasks that were posted to the (single-threaded) `pool` before
// this call have run.
void waitForPool(boost::asio::static_thread_pool& pool) {
  std::promise<void> done;
  boost::asio::post(pool, [&done]() { done.set_value(); });
  done.get_future().wait();
}
}  // namespace

// Test that a query which waits longer than `query-queue-max-wait` for a free
// thread of the query thread pool is rejected with the status code
// `query-queue-full-status-code` and a `Retry-After` header, that this is
// logged with status "rejected" in the query event log and counted in the
// metrics, and that a query with a valid access token waits indefinitely.
TEST(ServerTest, queryQueueFull) {
  using namespace std::chrono_literals;
  auto cleanupMaxWait =
      setRuntimeParameterForTest<&RuntimeParameters::queryQueueMaxWait_>(50ms);
  auto cleanupStatusCode =
      setRuntimeParameterForTest<&RuntimeParameters::queryQueueFullStatusCode_>(
          503);
  auto cleanupRetryAfter =
      setRuntimeParameterForTest<&RuntimeParameters::queryQueueFullRetryAfter_>(
          7s);

  // Only queries without a valid access token have a maximal queue wait, and
  // the value 0 means "wait indefinitely".
  EXPECT_EQ(Server::queryQueueMaxWait(false), 50ms);
  EXPECT_EQ(Server::queryQueueMaxWait(true), std::nullopt);
  {
    auto cleanupZero =
        setRuntimeParameterForTest<&RuntimeParameters::queryQueueMaxWait_>(0ms);
    EXPECT_EQ(Server::queryQueueMaxWait(false), std::nullopt);
  }

  auto queryRequest = [](bool withAccessToken) {
    ad_utility::HashMap<http::field, std::string> headers{
        {http::field::content_type, "application/sparql-query"}};
    if (withAccessToken) {
      headers[http::field::authorization] = "Bearer accessToken";
    }
    return makeRequest(http::verb::post, "/", headers,
                       "SELECT * WHERE { ?s ?p ?o }");
  };
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto [path, cleanupLog] = ad_utility::testing::filenameForTesting();
  {
    ServerForTesting server{
        1, "accessToken",
        getDefaultConfigWithName(qec->getIndex().getOnDiskBase()), false,
        ad_utility::metrics::initialize(true)};
    server.configureQueryEventLog(path);
    auto& pool = server.server().queryThreadPool_;

    // The single thread is busy: the query is rejected after 50 ms with the
    // configured status code, a `Retry-After` header and an explanation.
    auto release = occupyPool(pool);
    auto response = server.process(queryRequest(false));
    EXPECT_THAT(response, StatusIs(http::status::service_unavailable));
    EXPECT_THAT(response,
                HeaderFieldIs(http::field::retry_after, testing::StrEq("7")));
    EXPECT_THAT(responseBodyToString(std::move(response.body())),
                testing::HasSubstr("all 1 threads for processing queries were "
                                   "busy for more than 50ms"));
    release->set_value();
    waitForPool(pool);

    // The same query with a valid access token waits for the thread (here
    // clearly longer than 50 ms) and then succeeds.
    release = occupyPool(pool);
    auto responseWithToken = std::async(std::launch::async, [&]() {
      return server.process(queryRequest(true));
    });
    EXPECT_EQ(responseWithToken.wait_for(200ms), std::future_status::timeout);
    release->set_value();
    EXPECT_THAT(responseWithToken.get(), StatusIs(http::status::ok));

    // The rejection is counted in the metrics.
    auto metrics = server.process(makeGetRequest("/metrics", "accessToken"));
    EXPECT_THAT(metrics, StatusIs(http::status::ok));
    EXPECT_THAT(responseBodyToString(std::move(metrics.body())),
                MetricIs("qlever_sparql_operation_errors_total", "1",
                         Label{"type", "queue_full"}));
  }

  // The rejected query is logged with status "rejected", the one with the
  // access token with status "ok".
  auto events = parseEventLog(ad_utility::testing::readLines(path));
  ASSERT_EQ(events.size(), 4u);
  EXPECT_EQ(events[0].at("event").get<std::string>(), "start");
  EXPECT_EQ(events[1].at("event").get<std::string>(), "end");
  EXPECT_EQ(events[1].at("status").get<std::string>(), "rejected");
  EXPECT_EQ(events[3].at("status").get<std::string>(), "ok");
}

// Test that a query of a client that has used up its
// `client-query-time-budget` is rejected with status 429 and a `Retry-After`
// header, that this is logged with status "rejected" in the query event log
// and counted in the metrics, that the time of a query counts toward the
// budget of its client, and which queries are not limited.
TEST(ServerTest, clientQueryTimeBudget) {
  using namespace std::chrono_literals;
  auto cleanupBudget =
      setRuntimeParameterForTest<&RuntimeParameters::clientQueryTimeBudget_>(
          1s);
  auto cleanupWindow =
      setRuntimeParameterForTest<&RuntimeParameters::clientQueryTimeWindow_>(
          60s);

  // A query from the given client (no `X-Real-IP` header if empty), which the
  // proxy assigned to the given entity (no `X-Client-Entity` header if empty).
  auto queryRequest = [](std::string_view clientIp, bool withAccessToken,
                         std::string_view clientEntity = {}) {
    ad_utility::HashMap<http::field, std::string> headers{
        {http::field::content_type, "application/sparql-query"}};
    if (withAccessToken) {
      headers[http::field::authorization] = "Bearer accessToken";
    }
    auto request = makeRequest(http::verb::post, "/", headers,
                               "SELECT * WHERE { ?s ?p ?o }");
    if (!clientIp.empty()) {
      request.set("X-Real-IP", clientIp);
    }
    if (!clientEntity.empty()) {
      request.set("X-Client-Entity", clientEntity);
    }
    return request;
  };
  auto qec = getQec(TestIndexConfig{"<a> <b> <c> ."});
  auto [path, cleanupLog] = ad_utility::testing::filenameForTesting();
  {
    ServerForTesting server{
        1, "accessToken",
        getDefaultConfigWithName(qec->getIndex().getOnDiskBase()), false,
        ad_utility::metrics::initialize(true)};
    server.configureQueryEventLog(path);
    auto& limiter = server.server().clientQueryTimeLimiter_;

    // The client `10.0.0.5` has used 2 s of query time just now, which is more
    // than the budget of 1 s per 60 s.
    {
      auto now = ClientQueryTimeLimiter::Clock::now();
      auto query = limiter.makeRunningQuery("10.0.0.5");
      query.start(now - 2s);
      query.stop(now);
    }

    // A query of that client is rejected with status 429, an explanation, and
    // the time after which one of the 2 s has left the window.
    auto response = server.process(queryRequest("10.0.0.5", false));
    EXPECT_THAT(response, StatusIs(http::status::too_many_requests));
    EXPECT_THAT(response, HeaderFieldIs(http::field::retry_after,
                                        testing::MatchesRegex("5[0-9]")));
    EXPECT_THAT(responseBodyToString(std::move(response.body())),
                testing::HasSubstr("the queries from 10.0.0.5 have used up "
                                   "their budget of 1s of query time per 60s"));

    // Not limited are the same client with a valid access token, another
    // client, a request without the header, and every client if the budget
    // is 0.
    EXPECT_THAT(server.process(queryRequest("10.0.0.5", true)),
                StatusIs(http::status::ok));
    EXPECT_THAT(server.process(queryRequest("10.0.0.6", false)),
                StatusIs(http::status::ok));
    EXPECT_THAT(server.process(queryRequest("", false)),
                StatusIs(http::status::ok));
    {
      auto cleanupZero = setRuntimeParameterForTest<
          &RuntimeParameters::clientQueryTimeBudget_>(0s);
      EXPECT_THAT(server.process(queryRequest("10.0.0.5", false)),
                  StatusIs(http::status::ok));
    }

    // The query of `10.0.0.6` counts toward the budget of that client, the
    // queries with the access token and without a limit do not count.
    auto usedMoreThanOneTick = [&limiter](std::string_view clientIp) {
      return limiter
          .timeUntilWithinBudget(clientIp, ClientQueryTimeLimiter::Duration{1},
                                 60s)
          .has_value();
    };
    EXPECT_TRUE(usedMoreThanOneTick("10.0.0.6"));
    EXPECT_FALSE(usedMoreThanOneTick("10.0.0.7"));
    EXPECT_THAT(limiter.timeUntilWithinBudget("10.0.0.5", 2s + 1ms, 60s),
                testing::Eq(std::nullopt));

    // The rejection is counted in the metrics.
    auto metrics = server.process(makeGetRequest("/metrics", "accessToken"));
    EXPECT_THAT(metrics, StatusIs(http::status::ok));
    EXPECT_THAT(responseBodyToString(std::move(metrics.body())),
                MetricIs("qlever_sparql_operation_errors_total", "1",
                         Label{"type", "client_budget"}));

    // Clients with the same entity share one budget, which is separate from
    // the budgets of their addresses: the query of `10.0.0.8` uses up the
    // budget of the entity `crawler`, so the query of `10.0.0.9` is rejected,
    // while `10.0.0.5` (over its own budget) is admitted as part of a new
    // entity.
    EXPECT_THAT(server.process(queryRequest("10.0.0.8", false, "crawler")),
                StatusIs(http::status::ok));
    EXPECT_TRUE(usedMoreThanOneTick("crawler"));
    EXPECT_FALSE(usedMoreThanOneTick("10.0.0.8"));
    {
      auto now = ClientQueryTimeLimiter::Clock::now();
      auto query = limiter.makeRunningQuery("crawler");
      query.start(now - 2s);
      query.stop(now);
    }
    response = server.process(queryRequest("10.0.0.9", false, "crawler"));
    EXPECT_THAT(response, StatusIs(http::status::too_many_requests));
    EXPECT_THAT(responseBodyToString(std::move(response.body())),
                testing::HasSubstr("the queries from crawler have used up"));
    EXPECT_THAT(server.process(queryRequest("10.0.0.5", false, "other")),
                StatusIs(http::status::ok));

    // With a `client-query-time-long-budget` of 5 s per hour, a client that
    // used 6 s of query time ten minutes ago is rejected because of that
    // budget, although it is within the budget of 1 s per 60 s. A client that
    // used 4 s is admitted.
    {
      auto cleanupLongBudget = setRuntimeParameterForTest<
          &RuntimeParameters::clientQueryTimeLongBudget_>(5s);
      auto now = ClientQueryTimeLimiter::Clock::now();
      for (auto [client, seconds] :
           {std::pair{"10.0.1.1", 6s}, std::pair{"10.0.1.2", 4s}}) {
        auto query = limiter.makeRunningQuery(client);
        query.start(now - 600s - seconds);
        query.stop(now - 600s);
      }
      response = server.process(queryRequest("10.0.1.1", false));
      EXPECT_THAT(response, StatusIs(http::status::too_many_requests));
      EXPECT_THAT(response, HeaderFieldIs(http::field::retry_after,
                                          testing::MatchesRegex("299[0-9]")));
      EXPECT_THAT(
          responseBodyToString(std::move(response.body())),
          testing::HasSubstr(
              "the queries from 10.0.1.1 have used up their budget of 5s of "
              "query time per 3600s (see the runtime parameters "
              "`client-query-time-long-budget` and "
              "`client-query-time-long-window`)"));
      EXPECT_THAT(server.process(queryRequest("10.0.1.2", false)),
                  StatusIs(http::status::ok));
    }
  }

  // The rejected query is logged with status "rejected", the next one with
  // status "ok".
  auto events = parseEventLog(ad_utility::testing::readLines(path));
  ASSERT_EQ(events.size(), 20u);
  EXPECT_EQ(events[0].at("event").get<std::string>(), "start");
  EXPECT_EQ(events[1].at("event").get<std::string>(), "end");
  EXPECT_EQ(events[1].at("status").get<std::string>(), "rejected");
  EXPECT_EQ(events[3].at("status").get<std::string>(), "ok");

  // The entity is logged if and only if the request has one.
  EXPECT_FALSE(events[0].contains("client-entity"));
  EXPECT_EQ(events[10].at("client-ip").get<std::string>(), "10.0.0.8");
  EXPECT_EQ(events[10].at("client-entity").get<std::string>(), "crawler");
}

// Test that a `Server` can be loaded from a blob file, but rejects the
// operations that it does not support in that mode.
TEST(ServerTest, readFromBlobFile) {
  std::string filename = gtestCurrentTestName() + ".blob";
  writeTestBlobFile(filename);
  absl::Cleanup cleanup = [&filename] { ad_utility::deleteFile(filename); };

  // The index basename deliberately does not exist, to verify that nothing is
  // loaded from disk.
  auto config =
      serverTestHelpers::getDefaultConfigWithName("nonExistingIndexBasename");
  config.compressedBlobFilename_ = filename;

  // The named cached query from the blob can be answered.
  serverTestHelpers::ServerForTesting server{1, "accessToken", config};
  auto response = server.process(
      makeRequest(http::verb::post, "/",
                  {{http::field::content_type, "application/sparql-query"},
                   {http::field::accept, "text/tab-separated-values"}},
                  std::string{testBlobFileQuery}));
  EXPECT_THAT(response, StatusIs(http::status::ok));
  EXPECT_EQ(serverTestHelpers::responseBodyToString(std::move(response.body())),
            testBlobFileQueryResult);

  // Updates, materialized views, and index rebuilds are rejected.
  auto rejectionMessage = [](std::string_view operation) {
    return absl::StrCat(operation,
                        " is not supported, because the index of this server "
                        "was loaded from a blob");
  };
  // For an update (like for every SPARQL operation), the error is reported
  // as a JSON response with the status of the error.
  auto updateResponse = server.process(
      makeRequest(http::verb::post, "/",
                  {{http::field::content_type, "application/sparql-update"},
                   {http::field::authorization, "Bearer accessToken"}},
                  "INSERT DATA { <a> <b> <c> }"));
  EXPECT_THAT(updateResponse, StatusIs(http::status::bad_request));
  EXPECT_THAT(
      serverTestHelpers::responseBodyToString(std::move(updateResponse.body())),
      testing::HasSubstr(rejectionMessage("An update")));
  // The commands throw an `HttpError` with the error message.
  auto expectRejected = [&server, &rejectionMessage](
                            const ReqT& request, std::string_view operation,
                            ad_utility::source_location l =
                                AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    expectHttpError([&] { server.process(request); },
                    boost::beast::http::status::bad_request,
                    testing::HasSubstr(rejectionMessage(operation)));
  };
  expectRejected(makeGetRequest("/?cmd=rebuild-index", "accessToken"),
                 "An index rebuild");
  expectRejected(
      makeRequest(http::verb::post,
                  "/?cmd=write-materialized-view&view-name=someView",
                  {{http::field::content_type, "application/sparql-query"},
                   {http::field::authorization, "Bearer accessToken"}},
                  "SELECT * { ?s ?p ?o }"),
      "Writing a materialized view");
  expectRejected(
      makeGetRequest("/?cmd=load-materialized-view&view-name=someView",
                     "accessToken"),
      "Loading a materialized view");
  expectRejected(
      makeGetRequest("/?cmd=delete-materialized-view&view-name=someView",
                     "accessToken"),
      "Deleting a materialized view");
  expectRejected(makeGetRequest("/?cmd=vacuum-delta-triples", "accessToken"),
                 "Vacuuming the delta triples");
}
