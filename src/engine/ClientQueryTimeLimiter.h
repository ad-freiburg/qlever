// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_CLIENTQUERYTIMELIMITER_H
#define QLEVER_SRC_ENGINE_CLIENTQUERYTIMELIMITER_H

#include <algorithm>
#include <chrono>
#include <deque>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "util/HashMap.h"
#include "util/Synchronized.h"

// Thrown when a client has used up its budget of query time (see
// `ClientQueryTimeLimiter` and the runtime parameter
// `client-query-time-budget`). The query is then rejected without being run.
class ClientQueryTimeBudgetExceededError : public std::runtime_error {
 public:
  ClientQueryTimeBudgetExceededError(const std::string& message,
                                     std::chrono::seconds retryAfter)
      : std::runtime_error{message}, retryAfter_{retryAfter} {}

  // After this time, the client is within its budget again, provided that it
  // sends no queries in the meantime.
  std::chrono::seconds retryAfter() const { return retryAfter_; }

 private:
  std::chrono::seconds retryAfter_;
};

// The data of the `ClientQueryTimeLimiter` below.
//
// NOTE: These are not nested classes, because a class with default member
// initializers cannot be default-constructed inside its enclosing class
// (which `Synchronized<State>` requires).
namespace detail::clientQueryTimeLimiter {
using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;

// The time during which one query was running.
struct Interval {
  TimePoint begin_;
  TimePoint end_;
};

// The queries of one client: the finished ones sorted by the time at which
// they ended, and the start times of those that are still running.
struct Client {
  std::deque<Interval> finished_;
  std::vector<TimePoint> running_;
};

// The queries of all clients, by the name of the client.
struct State {
  ad_utility::HashMap<std::string, Client> clients_;
  // The last time at which `removeClientsWithoutRecentQueries` ran.
  TimePoint lastCleanup_ = TimePoint::min();
};
}  // namespace detail::clientQueryTimeLimiter

// Keep track of the time that the queries of each client were running, in
// order to limit each client to a budget of query time per time window (for
// example, 60 seconds of query time per 3 minutes). There can be several such
// budgets at the same time (for example, a second one of 10 minutes per hour,
// which limits a client that uses up the first one all the time).
//
// NOTE: What counts is the time and not the number of queries, so that a
// client with many cheap queries is not limited, but a client with few
// expensive queries is. A query that is still running counts with the time
// that it has been running so far. Queries that a client sends at the same
// time are all admitted if the client is within its budget at that time, even
// if together they exceed it.
class ClientQueryTimeLimiter {
 public:
  using Clock = detail::clientQueryTimeLimiter::Clock;
  using TimePoint = Clock::time_point;
  using Duration = Clock::duration;

 private:
  using State = detail::clientQueryTimeLimiter::State;
  using Client = detail::clientQueryTimeLimiter::Client;
  using Interval = detail::clientQueryTimeLimiter::Interval;
  ad_utility::Synchronized<State> state_;

 public:
  // A query of a client, for which `start` and `stop` mark the time that
  // counts toward the budget of that client. The destructor calls `stop`. An
  // object without a limiter (the default) does nothing.
  class RunningQuery {
   public:
    RunningQuery() = default;
    RunningQuery(ClientQueryTimeLimiter* limiter, std::string client)
        : limiter_{limiter}, client_{std::move(client)} {}
    RunningQuery(const RunningQuery&) = delete;
    RunningQuery& operator=(const RunningQuery&) = delete;
    ~RunningQuery() { stop(); }

    // Mark the query as running from `now` on. Only the first call has an
    // effect.
    void start(TimePoint now = Clock::now()) {
      if (limiter_ == nullptr || begin_.has_value() || isStopped_) {
        return;
      }
      begin_ = now;
      limiter_->state_.wlock()->clients_[client_].running_.push_back(now);
    }

    // Mark the query as finished at `now`. Does nothing if the query was not
    // started or is already finished.
    void stop(TimePoint now = Clock::now()) {
      if (!begin_.has_value()) {
        return;
      }
      auto state = limiter_->state_.wlock();
      auto& client = state->clients_[client_];
      auto it = std::find(client.running_.begin(), client.running_.end(),
                          begin_.value());
      if (it != client.running_.end()) {
        client.running_.erase(it);
      }
      // Keep the finished queries sorted by their end (two queries that end
      // at almost the same time can arrive here in either order).
      TimePoint end = std::max(now, *begin_);
      auto position =
          std::upper_bound(client.finished_.begin(), client.finished_.end(),
                           end, [](TimePoint time, const Interval& interval) {
                             return time < interval.end_;
                           });
      client.finished_.insert(position, {begin_.value(), end});
      begin_.reset();
      isStopped_ = true;
    }

   private:
    ClientQueryTimeLimiter* limiter_ = nullptr;
    std::string client_;
    // The time of `start` while the query is running.
    std::optional<TimePoint> begin_;
    bool isStopped_ = false;
  };

  // Return an object that counts the time of a query of `client` toward the
  // budget of that client. The limiter must outlive the returned object.
  RunningQuery makeRunningQuery(std::string_view client) {
    return {this, std::string{client}};
  }

  // The number of clients for which queries are currently stored.
  size_t numClients() const { return state_.rlock()->clients_.size(); }

  // A budget of query time per time window.
  struct Budget {
    Duration budget_;
    Duration window_;
  };

  // A budget that a client has used up (with its index in the budgets that
  // were checked), and the time after which the client is within that budget
  // again.
  struct ExceededBudget {
    size_t index_;
    Budget budget_;
    Duration timeUntilWithinBudget_;
  };

  // If the queries of `client` are within each of the `budgets` at the time
  // `now` (that is, for each budget they were running for less than `budget_`
  // during the `window_` before `now`), return `std::nullopt`. Otherwise,
  // return that one of the used-up budgets for which it takes longest until
  // the client is within it again, together with that time, provided that the
  // client starts no further queries.
  //
  // NOTE: If the client has queries that are still running, the returned time
  // can be too small, because it is not known how long they will run.
  std::optional<ExceededBudget> exceededBudget(std::string_view client,
                                               ql::span<const Budget> budgets,
                                               TimePoint now = Clock::now()) {
    // The queries are stored for as long as the longest window.
    Duration longestWindow = Duration::zero();
    for (const Budget& budget : budgets) {
      longestWindow = std::max(longestWindow, budget.window_);
    }
    auto state = state_.wlock();
    removeClientsWithoutRecentQueries(*state, now, longestWindow);
    auto it = state->clients_.find(client);
    if (it == state->clients_.end()) {
      return std::nullopt;
    }
    Client& queries = it->second;
    removeFinishedBefore(queries, now - longestWindow);

    std::optional<ExceededBudget> result;
    for (size_t i = 0; i < budgets.size(); ++i) {
      auto time = timeUntilWithinOneBudget(queries, budgets[i], now);
      if (time.has_value() && (!result.has_value() ||
                               time.value() > result->timeUntilWithinBudget_)) {
        result = ExceededBudget{i, budgets[i], time.value()};
      }
    }
    return result;
  }

  // Like `exceededBudget` for a single budget, but return only the time.
  //
  // NOTE: Do not mix this with calls of `exceededBudget` with a longer window
  // on the same limiter, because the queries are then only stored for
  // `window`.
  std::optional<Duration> timeUntilWithinBudget(std::string_view client,
                                                Duration budget,
                                                Duration window,
                                                TimePoint now = Clock::now()) {
    Budget budgets[]{{budget, window}};
    auto result = exceededBudget(client, budgets, now);
    return result.has_value() ? std::optional{result->timeUntilWithinBudget_}
                              : std::nullopt;
  }

 private:
  // The implementation of `exceededBudget` for the `queries` of one client
  // and a single `budget`.
  static std::optional<Duration> timeUntilWithinOneBudget(const Client& queries,
                                                          const Budget& budget,
                                                          TimePoint now) {
    TimePoint windowBegin = now - budget.window_;

    // Find the first finished query that ended inside the window (the
    // finished queries are sorted by their end, and they are stored for the
    // longest window of all budgets).
    auto firstInWindow = std::upper_bound(
        queries.finished_.begin(), queries.finished_.end(), windowBegin,
        [](TimePoint time, const Interval& interval) {
          return time < interval.end_;
        });
    auto finished =
        ql::ranges::subrange(firstInWindow, queries.finished_.end());

    // Compute the time that the queries were running inside the window.
    Duration used = Duration::zero();
    for (const Interval& interval : finished) {
      used += interval.end_ - std::max(interval.begin_, windowBegin);
    }
    for (TimePoint begin : queries.running_) {
      used += now - std::max(begin, windowBegin);
    }
    if (used < budget.budget_) {
      return std::nullopt;
    }

    // Find the time when so much of the finished queries has left the window
    // that the rest is below the budget. For this, move the begin of the
    // window forward from one begin or end of a query to the next. In
    // between, the used time decreases at a rate that is the number of
    // queries that were running at that time (queries that ran in parallel
    // leave the window in parallel).
    std::vector<std::pair<TimePoint, int>> events;
    for (const Interval& interval : finished) {
      events.emplace_back(std::max(interval.begin_, windowBegin), 1);
      events.emplace_back(interval.end_, -1);
    }
    ql::ranges::sort(events);
    Duration excess = used - budget.budget_ + Duration{1};
    int numRunning = 0;
    for (size_t i = 0; i + 1 < events.size(); ++i) {
      numRunning += events[i].second;
      if (numRunning <= 0) {
        continue;
      }
      Duration decrease = numRunning * (events[i + 1].first - events[i].first);
      if (excess <= decrease) {
        Duration untilBelowBudget =
            (excess + Duration{numRunning - 1}) / numRunning;
        return events[i].first + untilBelowBudget - windowBegin;
      }
      excess -= decrease;
    }
    // Only the running queries are left, they leave the window after their
    // unknown end.
    return budget.window_;
  }

  // Remove the clients that had no query running during the `window` before
  // `now`. This is done at most once per `window`, so that the amortized cost
  // per query is constant and the memory is bounded by the number of clients
  // of two windows.
  static void removeClientsWithoutRecentQueries(State& state, TimePoint now,
                                                Duration window) {
    if (state.lastCleanup_ != TimePoint::min() &&
        now - state.lastCleanup_ < window) {
      return;
    }
    state.lastCleanup_ = now;
    // Call `erase_if` unqualified, so that it works for whichever hash map is
    // behind `ad_utility::HashMap`.
    erase_if(state.clients_, [windowBegin = now - window](auto& entry) {
      Client& client = entry.second;
      removeFinishedBefore(client, windowBegin);
      return client.finished_.empty() && client.running_.empty();
    });
  }

  // Remove the finished queries of `client` that ended before `windowBegin`.
  static void removeFinishedBefore(Client& client, TimePoint windowBegin) {
    while (!client.finished_.empty() &&
           client.finished_.front().end_ <= windowBegin) {
      client.finished_.pop_front();
    }
  }
};

#endif  // QLEVER_SRC_ENGINE_CLIENTQUERYTIMELIMITER_H
