// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include <vector>

#include "../util/GTestHelpers.h"
#include "engine/ClientQueryTimeLimiter.h"
#include "util/jthread.h"

namespace {
using namespace std::chrono_literals;
using TimePoint = ClientQueryTimeLimiter::TimePoint;
using Duration = ClientQueryTimeLimiter::Duration;
using testing::AllOf;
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

// Test that with several budgets a client must be within each of them, and
// that the result is the used-up budget for which it takes longest until the
// client is within it again.
TEST(ClientQueryTimeLimiter, severalBudgets) {
  // A budget of 10 s per 60 s and one of 25 s per hour, and a client with a
  // query of 10 s in each of the first three minutes.
  using Budget = ClientQueryTimeLimiter::Budget;
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  std::vector<Budget> budgets{{10s, 60s}, {25s, 3600s}};
  auto exceededBudget = [&](TimePoint now) {
    return limiter.exceededBudget("a", budgets, now);
  };
  auto isExceeded = [](size_t index, Duration timeUntilWithinBudget) {
    using ExceededBudget = ClientQueryTimeLimiter::ExceededBudget;
    return Optional(AllOf(AD_FIELD(ExceededBudget, index_, Eq(index)),
                          AD_FIELD(ExceededBudget, timeUntilWithinBudget_,
                                   Eq(timeUntilWithinBudget))));
  };

  // After the first query, only the short budget is used up, and the client
  // is within it again when the window begins after the start of the query.
  runQuery(limiter, "a", t0, t0 + 10s);
  EXPECT_THAT(exceededBudget(t0 + 10s), isExceeded(0, 50s + Duration{1}));
  EXPECT_EQ(exceededBudget(t0 + 61s), std::nullopt);

  // After the third query (30 s in total), the long budget is used up, too.
  // The client is within it again when 5 s of the first query have left the
  // window of one hour, which takes longer than for the short budget.
  runQuery(limiter, "a", t0 + 61s, t0 + 71s);
  EXPECT_EQ(exceededBudget(t0 + 122s), std::nullopt);
  runQuery(limiter, "a", t0 + 122s, t0 + 132s);
  EXPECT_THAT(exceededBudget(t0 + 132s),
              isExceeded(1, 3600s - 132s + 5s + Duration{1}));

  // That still holds when the client is within the short budget again (the
  // queries are stored for the longest window), until 5 s of the first query
  // have left the long window.
  EXPECT_THAT(exceededBudget(t0 + 600s),
              isExceeded(1, 3600s - 600s + 5s + Duration{1}));
  EXPECT_THAT(exceededBudget(t0 + 3605s), isExceeded(1, Duration{1}));
  EXPECT_EQ(exceededBudget(t0 + 3606s), std::nullopt);

  // Without budgets, a client is never limited.
  EXPECT_EQ(limiter.exceededBudget("a", {}, t0 + 132s), std::nullopt);
}

// Test that queries which ran in parallel leave the window in parallel, so
// that the time until the client is within its budget again is later than
// for the same queries one after the other.
TEST(ClientQueryTimeLimiter, overlappingQueries) {
  // A budget of 5 s per 60 s, and a client with two queries that both ran
  // from `t0` to `t0 + 5s`, and then a third one from `t0 + 6s` to
  // `t0 + 7s`.
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  auto timeUntilWithinBudget = [&](TimePoint now) {
    return limiter.timeUntilWithinBudget("a", 5s, 60s, now);
  };
  runQuery(limiter, "a", t0, t0 + 5s);
  runQuery(limiter, "a", t0, t0 + 5s);

  // Of the 10 s of query time, more than 5 s have to leave the window. That
  // is the case when the window begins more than 2.5 s after `t0`.
  EXPECT_THAT(timeUntilWithinBudget(t0 + 10s),
              Optional(Eq(52500ms + Duration{1})));
  EXPECT_THAT(timeUntilWithinBudget(t0 + 62500ms), Optional(Eq(Duration{1})));
  EXPECT_EQ(timeUntilWithinBudget(t0 + 62501ms), std::nullopt);

  // With the third query, more than 6 s have to leave the window, which is
  // the case when it begins more than 3 s after `t0`.
  runQuery(limiter, "a", t0 + 6s, t0 + 7s);
  EXPECT_THAT(timeUntilWithinBudget(t0 + 10s), Optional(Eq(53s + Duration{1})));
}

// Test that a query which ends before another one, but is reported as
// finished after it, leaves the window first.
TEST(ClientQueryTimeLimiter, queriesFinishedOutOfOrder) {
  // A budget of 4 s per 60 s, and a client with a query of 10 s that is
  // reported first and a query of 2 s that is reported second.
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  auto longQuery = limiter.makeRunningQuery("a");
  auto shortQuery = limiter.makeRunningQuery("a");
  longQuery.start(t0);
  shortQuery.start(t0);
  longQuery.stop(t0 + 10s);
  shortQuery.stop(t0 + 2s);

  // At `t0 + 65s`, the short query has left the window, and the 5 s of the
  // long query that are still in the window exceed the budget.
  EXPECT_THAT(limiter.timeUntilWithinBudget("a", 4s, 60s, t0 + 65s),
              Optional(Eq(1s + Duration{1})));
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

// Test that a client is forgotten when none of its queries was running during
// the last window, and that this cleanup happens at most once per window.
TEST(ClientQueryTimeLimiter, clientsWithoutRecentQueriesAreRemoved) {
  // A window of 60 s, a client `a` with one query at the beginning, and a
  // client `b` with a query that is still running.
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  auto check = [&](std::string_view client, TimePoint now) {
    return limiter.timeUntilWithinBudget(client, 10s, 60s, now);
  };
  runQuery(limiter, "a", t0, t0 + 1s);
  auto running = limiter.makeRunningQuery("b");
  running.start(t0);
  EXPECT_EQ(check("c", t0 + 1s), std::nullopt);
  EXPECT_EQ(limiter.numClients(), 2u);

  // The query of `a` has left the window at `t0 + 61s`, but the next cleanup
  // is only due one window after the first check (at `t0 + 1s`).
  EXPECT_EQ(check("c", t0 + 59s), std::nullopt);
  EXPECT_EQ(limiter.numClients(), 2u);

  // The cleanup removes `a` and keeps `b` with its running query, which has
  // used up the budget of `b`.
  EXPECT_EQ(check("c", t0 + 62s), std::nullopt);
  EXPECT_EQ(limiter.numClients(), 1u);
  EXPECT_THAT(check("b", t0 + 62s), Optional(Eq(60s)));

  // When the query of `b` has ended and left the window, `b` is removed, too.
  running.stop(t0 + 63s);
  EXPECT_EQ(check("c", t0 + 124s), std::nullopt);
  EXPECT_EQ(limiter.numClients(), 0u);
}

// Test that queries can be started, stopped and checked concurrently from
// many threads, and that no query time is lost.
TEST(ClientQueryTimeLimiter, concurrentQueries) {
  // 16 threads, each of which runs 500 queries of 1 ms for each of two
  // clients (one of its own and one shared by all threads), with explicit
  // times so that the expected sums are exact.
  ClientQueryTimeLimiter limiter;
  TimePoint t0 = ClientQueryTimeLimiter::Clock::now();
  const size_t numThreads = 16;
  const size_t numQueries = 500;
  {
    std::vector<ad_utility::JThread> threads;
    for (size_t i = 0; i < numThreads; ++i) {
      threads.emplace_back([&limiter, t0, i] {
        std::string ownClient = absl::StrCat("client", i);
        for (size_t j = 0; j < numQueries; ++j) {
          TimePoint begin = t0 + j * 1ms;
          runQuery(limiter, ownClient, begin, begin + 1ms);
          runQuery(limiter, "shared", begin, begin + 1ms);
          limiter.timeUntilWithinBudget(ownClient, 1h, 1h, begin + 1ms);
        }
      });
    }
  }

  // Each own client has used exactly 500 ms and the shared client 16 times
  // that much (a budget is used up when the used time reaches it).
  TimePoint end = t0 + numQueries * 1ms;
  EXPECT_EQ(limiter.numClients(), numThreads + 1);
  auto isUsedUp = [&](std::string_view client, Duration budget) {
    return limiter.timeUntilWithinBudget(client, budget, 1h, end).has_value();
  };
  EXPECT_TRUE(isUsedUp("client0", 500ms));
  EXPECT_FALSE(isUsedUp("client0", 500ms + Duration{1}));
  EXPECT_TRUE(isUsedUp("shared", numThreads * 500ms));
  EXPECT_FALSE(isUsedUp("shared", numThreads * 500ms + Duration{1}));
}

// Test that a default-constructed `RunningQuery` does nothing.
TEST(ClientQueryTimeLimiter, runningQueryWithoutLimiter) {
  ClientQueryTimeLimiter::RunningQuery query;
  EXPECT_NO_THROW(query.start());
  EXPECT_NO_THROW(query.stop());
}
