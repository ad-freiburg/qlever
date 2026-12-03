// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include "engine/ClientQueryTimeLimiter.h"

namespace {
using namespace std::chrono_literals;
using TimePoint = ClientQueryTimeLimiter::TimePoint;
using Duration = ClientQueryTimeLimiter::Duration;
using testing::Eq;
using testing::Optional;

// Run a query of `client` from `begin` to `end`.
void runQuery(ClientQueryTimeLimiter& limiter, std::string_view client,
              TimePoint begin, TimePoint end) {
  auto query = limiter.makeRunningQuery(client);
  query.start(begin);
  query.stop(end);
}
}  // namespace

// Test that a client is within its budget as long as its queries were running
// for less than the budget during the window, and that the time until it is
// within the budget again is the time until enough of its oldest queries has
// left the window.
TEST(ClientQueryTimeLimiter, budgetPerWindow) {
  // A budget of 10 s per 60 s, and a client with two queries of 4 s and 6 s.
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  Duration budget = 10s;
  Duration window = 60s;
  auto timeUntilWithinBudget = [&](std::string_view client, TimePoint now) {
    return limiter.timeUntilWithinBudget(client, budget, window, now);
  };

  // An unknown client and a client with 4 s of query time are within the
  // budget.
  EXPECT_EQ(timeUntilWithinBudget("a", t0), std::nullopt);
  runQuery(limiter, "a", t0, t0 + 4s);
  EXPECT_EQ(timeUntilWithinBudget("a", t0 + 4s), std::nullopt);

  // With 10 s of query time the budget is used up. The client is within the
  // budget again when the window begins after the start of the first query
  // (at `t0 + 60s`, plus one clock tick).
  runQuery(limiter, "a", t0 + 20s, t0 + 26s);
  EXPECT_THAT(timeUntilWithinBudget("a", t0 + 30s),
              Optional(Eq(30s + Duration{1})));
  EXPECT_THAT(timeUntilWithinBudget("a", t0 + 60s), Optional(Eq(Duration{1})));
  EXPECT_EQ(timeUntilWithinBudget("a", t0 + 61s), std::nullopt);

  // The budget is per client.
  EXPECT_EQ(timeUntilWithinBudget("b", t0 + 30s), std::nullopt);
}

// Test that a query which is still running counts with the time that it has
// been running so far, and that a query which was never started does not
// count.
TEST(ClientQueryTimeLimiter, runningQueries) {
  // A budget of 10 s per 60 s, and a client with two queries that start at
  // the same time and are still running.
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  auto timeUntilWithinBudget = [&](TimePoint now) {
    return limiter.timeUntilWithinBudget("a", 10s, 60s, now);
  };
  auto query1 = limiter.makeRunningQuery("a");
  auto query2 = limiter.makeRunningQuery("a");
  auto neverStarted = limiter.makeRunningQuery("a");
  query1.start(t0);
  query2.start(t0);

  // After 4 s, the two queries have used 8 s, after 5 s they have used up the
  // budget. When they will leave the window is unknown, so the time until the
  // client is within the budget is given as the whole window.
  EXPECT_EQ(timeUntilWithinBudget(t0 + 4s), std::nullopt);
  EXPECT_THAT(timeUntilWithinBudget(t0 + 5s), Optional(Eq(60s)));

  // When both queries have stopped after 5 s, the client is within the budget
  // again one clock tick after `t0 + 60s`. A second `start` or `stop` has no
  // effect.
  query1.stop(t0 + 5s);
  query2.stop(t0 + 5s);
  query1.start(t0 + 6s);
  query2.stop(t0 + 50s);
  EXPECT_THAT(timeUntilWithinBudget(t0 + 50s), Optional(Eq(10s + Duration{1})));
  EXPECT_EQ(timeUntilWithinBudget(t0 + 61s), std::nullopt);
}

// Test that a default-constructed `RunningQuery` does nothing.
TEST(ClientQueryTimeLimiter, runningQueryWithoutLimiter) {
  ClientQueryTimeLimiter::RunningQuery query;
  EXPECT_NO_THROW(query.start());
  EXPECT_NO_THROW(query.stop());
}
