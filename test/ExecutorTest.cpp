// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/synchronization/notification.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <boost/asio/defer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/system_executor.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <stdexcept>
#include <type_traits>
#include <vector>

#include "util/ConcurrencyLimitedExecutor.h"
#include "util/Executor.h"
#include "util/FairShareExecutor.h"
#include "util/WaitOnExecutor.h"

namespace net = boost::asio;
using namespace std::chrono_literals;
using qlever::Executor;

namespace {
// Run `function` on the `executor` and return its result. Fail the test if it
// does not complete within a generous timeout, which is how a deadlock shows
// up.
template <typename Function>
auto runOn(const Executor& executor, Function function) {
  auto future = net::post(executor, net::use_future(std::move(function)));
  EXPECT_EQ(future.wait_for(60s), std::future_status::ready)
      << "The task on the executor did not complete, probably a deadlock";
  return future.get();
}

// From a task on the `executor`, post another task to the same `executor` and
// wait for it via `getFutureOnExecutor`, and return the result of the inner
// task. With an executor that has only a single thread, this deadlocks unless
// the waiting thread polls the executor.
int waitForInnerTask(const Executor& executor) {
  return runOn(executor, [executor]() {
    EXPECT_TRUE(executor.running_in_this_thread());
    auto inner = net::post(executor, net::use_future([]() { return 42; }));
    return ad_utility::getFutureOnExecutor(executor, std::move(inner));
  });
}
}  // namespace

// The executors from which a `qlever::Executor` can be constructed, and those
// from which it can't.
static_assert(qlever::isPollableExecutor<net::thread_pool::executor_type>);
static_assert(qlever::isPollableExecutor<net::io_context::executor_type>);
static_assert(
    qlever::isPollableExecutor<net::strand<net::thread_pool::executor_type>>);
static_assert(qlever::isPollableExecutor<net::strand<Executor>>);
static_assert(qlever::isPollableExecutor<Executor>);
static_assert(qlever::isPollableExecutor<ad_utility::FairShareExecutor>);
static_assert(
    qlever::isPollableExecutor<ad_utility::ConcurrencyLimitedExecutor>);
static_assert(!qlever::isPollableExecutor<ql::any_io_executor>);
static_assert(!qlever::isPollableExecutor<net::system_executor>);
static_assert(!qlever::isPollableExecutor<net::strand<ql::any_io_executor>>);
static_assert(std::is_convertible_v<net::thread_pool::executor_type, Executor>);
static_assert(!std::is_constructible_v<Executor, ql::any_io_executor>);
static_assert(!std::is_constructible_v<Executor, net::system_executor>);
// A `qlever::Executor` is a `ql::any_io_executor`.
static_assert(std::is_convertible_v<Executor, ql::any_io_executor>);
static_assert(net::execution::is_executor_v<Executor>);

// Test that an empty executor polls nothing and runs in no thread.
TEST(Executor, emptyExecutor) {
  Executor executor;
  EXPECT_FALSE(static_cast<bool>(executor));
  EXPECT_EQ(executor.poll_one(), 0u);
  EXPECT_FALSE(executor.running_in_this_thread());
  // Waiting on an empty executor simply blocks.
  std::promise<int> promise;
  promise.set_value(3);
  EXPECT_EQ(ad_utility::getFutureOnExecutor(executor, promise.get_future()), 3);
}

// Test `running_in_this_thread` for the executors of a `thread_pool`, an
// `io_context`, and a strand.
TEST(Executor, runningInThisThread) {
  net::thread_pool pool{2};
  Executor executor{pool.get_executor()};
  EXPECT_FALSE(executor.running_in_this_thread());
  EXPECT_TRUE(runOn(
      executor, [executor]() { return executor.running_in_this_thread(); }));
  // A strand runs in the threads of its inner executor.
  Executor strand{net::make_strand(executor)};
  EXPECT_FALSE(strand.running_in_this_thread());
  EXPECT_TRUE(
      runOn(executor, [strand]() { return strand.running_in_this_thread(); }));
  // Another pool is not running in the threads of this pool.
  net::thread_pool otherPool{1};
  Executor other{otherPool.get_executor()};
  EXPECT_FALSE(
      runOn(executor, [other]() { return other.running_in_this_thread(); }));

  net::io_context ioContext;
  Executor io{ioContext.get_executor()};
  EXPECT_FALSE(io.running_in_this_thread());
  bool runningInHandler = false;
  net::post(io, [&]() { runningInHandler = io.running_in_this_thread(); });
  ioContext.run();
  EXPECT_TRUE(runningInHandler);
}

// Test that `poll_one` runs exactly one ready handler.
TEST(Executor, pollOneIoContext) {
  net::io_context ioContext;
  Executor executor{ioContext.get_executor()};
  int numRun = 0;
  net::post(executor, [&numRun]() { ++numRun; });
  net::post(executor, [&numRun]() { ++numRun; });
  EXPECT_EQ(executor.poll_one(), 1u);
  EXPECT_EQ(numRun, 1);
  EXPECT_EQ(executor.poll_one(), 1u);
  EXPECT_EQ(numRun, 2);
  EXPECT_EQ(executor.poll_one(), 0u);
  EXPECT_EQ(numRun, 2);
}

// Same as the previous test, but for a `thread_pool`, all of whose threads are
// busy, so that only the polling thread can run the handlers.
TEST(Executor, pollOneThreadPool) {
  net::thread_pool pool{2};
  Executor executor{pool.get_executor()};
  absl::Notification release;
  std::atomic<int> numBlocked = 0;
  for (int i = 0; i < 2; ++i) {
    net::post(executor, [&]() {
      ++numBlocked;
      release.WaitForNotification();
    });
  }
  while (numBlocked < 2) {
    std::this_thread::yield();
  }
  int numRun = 0;
  net::post(executor, [&numRun]() { ++numRun; });
  EXPECT_EQ(executor.poll_one(), 1u);
  EXPECT_EQ(numRun, 1);
  EXPECT_EQ(executor.poll_one(), 0u);
  release.Notify();
  pool.join();
}

// Test that `require` and `prefer` yield executors that are pollable again.
TEST(Executor, requireAndPreferKeepThePoller) {
  net::io_context ioContext;
  Executor executor{ioContext.get_executor()};
  auto never = net::require(executor, net::execution::blocking.never);
  static_assert(std::is_same_v<decltype(never), Executor>);
  auto tracked =
      net::prefer(executor, net::execution::outstanding_work.tracked);
  static_assert(std::is_same_v<decltype(tracked), Executor>);
  int numRun = 0;
  net::post(never, [&numRun]() { ++numRun; });
  EXPECT_EQ(never.poll_one(), 1u);
  EXPECT_EQ(numRun, 1);
  net::post(executor, [&numRun]() { ++numRun; });
  EXPECT_EQ(tracked.poll_one(), 1u);
  EXPECT_EQ(numRun, 2);
}

// Test that a thread of a pool with a single thread can wait for a task that it
// has posted to that pool itself, also when the wait is nested.
TEST(WaitOnExecutor, waitForFutureFromThePool) {
  net::thread_pool pool{1};
  Executor executor{pool.get_executor()};
  EXPECT_EQ(waitForInnerTask(executor), 42);
  // A nested wait: the inner task itself waits for another task.
  EXPECT_EQ(runOn(executor,
                  [executor]() {
                    auto inner = net::post(
                        executor, net::use_future([executor]() {
                          auto innermost = net::post(
                              executor, net::use_future([]() { return 7; }));
                          return ad_utility::getFutureOnExecutor(
                              executor, std::move(innermost));
                        }));
                    return ad_utility::getFutureOnExecutor(executor,
                                                           std::move(inner));
                  }),
            7);
  // Also for a strand on the pool, as long as the inner task is not on the
  // same strand.
  Executor strand{net::make_strand(executor)};
  EXPECT_EQ(
      runOn(strand,
            [strand, executor]() {
              auto inner =
                  net::post(executor, net::use_future([]() { return 5; }));
              return ad_utility::getFutureOnExecutor(strand, std::move(inner));
            }),
      5);
  pool.join();
}

// Test that a handler that has posted (or deferred) several operations can
// wait for them. The scheduler of a `thread_pool` keeps such operations in a
// private queue of the thread until the handler returns, see
// `qlever::executorDetail::pollOneScheduler`. In particular, the pool must not
// stop because its count of outstanding work drops to zero.
TEST(WaitOnExecutor, waitForOperationsInThePrivateQueue) {
  for (size_t numThreads : {1u, 2u}) {
    net::thread_pool pool{numThreads};
    Executor executor{pool.get_executor()};
    auto postAndWait = [executor](auto postOrDefer) {
      return runOn(executor, [executor, postOrDefer]() {
        std::vector<std::future<int>> futures;
        for (int i = 0; i < 10; ++i) {
          std::promise<int> promise;
          futures.push_back(promise.get_future());
          postOrDefer(executor, [promise = std::move(promise), i]() mutable {
            promise.set_value(i);
          });
        }
        int sum = 0;
        for (auto& future : futures) {
          sum += ad_utility::getFutureOnExecutor(executor, future);
        }
        return sum;
      });
    };
    auto post = [](const auto& ex, auto f) { net::post(ex, std::move(f)); };
    auto defer = [](const auto& ex, auto f) { net::defer(ex, std::move(f)); };
    EXPECT_EQ(postAndWait(post), 45);
    EXPECT_EQ(postAndWait(defer), 45);
    // The pool is still running.
    EXPECT_EQ(runOn(executor, []() { return 1; }), 1);
    pool.join();
  }
}

// Test the waiting for a future that is not ready right away, from a thread
// that is not a thread of the executor, and for exceptions and deferred
// futures.
TEST(WaitOnExecutor, waitForFutureVariants) {
  net::thread_pool pool{2};
  Executor executor{pool.get_executor()};
  // From the main thread, the wait simply blocks.
  auto slow = net::post(executor, net::use_future([]() {
                          std::this_thread::sleep_for(20ms);
                          return 3;
                        }));
  EXPECT_EQ(ad_utility::getFutureOnExecutor(executor, std::move(slow)), 3);
  // A `std::shared_future` and a `std::future<void>`.
  auto shared =
      net::post(executor, net::use_future([]() { return 4; })).share();
  ad_utility::waitForFutureOnExecutor(executor, shared);
  EXPECT_EQ(shared.get(), 4);
  // An exception of the task is rethrown.
  EXPECT_THROW(runOn(executor,
                     [executor]() {
                       ad_utility::getFutureOnExecutor(
                           executor,
                           net::post(executor, net::use_future([]() {
                                       throw std::runtime_error{"inner"};
                                     })));
                     }),
               std::runtime_error);
  // A deferred future is run by the waiting thread.
  EXPECT_EQ(runOn(executor,
                  [executor]() {
                    return ad_utility::getFutureOnExecutor(
                        executor,
                        std::async(std::launch::deferred, []() { return 9; }));
                  }),
            9);
  pool.join();
}

// Test `waitOnExecutor` with a condition variable, from the single thread of a
// pool.
TEST(WaitOnExecutor, waitOnConditionVariable) {
  net::thread_pool pool{1};
  Executor executor{pool.get_executor()};
  std::mutex mutex;
  std::condition_variable cv;
  int value = 0;
  // From the main thread, the wait simply blocks.
  net::post(executor, [&]() {
    std::lock_guard lock{mutex};
    value = 1;
    cv.notify_all();
  });
  {
    std::unique_lock lock{mutex};
    ad_utility::waitOnExecutor(executor, lock, cv,
                               [&value]() { return value == 1; });
    EXPECT_TRUE(lock.owns_lock());
  }
  // From the thread of the pool, the waiting thread runs the task that changes
  // the `value` itself.
  EXPECT_TRUE(runOn(executor, [&]() {
    net::post(executor, [&]() {
      std::lock_guard lock{mutex};
      value = 2;
      cv.notify_all();
    });
    std::unique_lock lock{mutex};
    ad_utility::waitOnExecutor(executor, lock, cv,
                               [&value]() { return value == 2; });
    return lock.owns_lock() && value == 2;
  }));
  pool.join();
}

// Test that an exception of a handler that runs while waiting terminates the
// program.
TEST(WaitOnExecutor, exceptionOfPolledHandlerTerminates) {
  auto throwWhilePolling = []() {
    net::io_context ioContext;
    Executor executor{ioContext.get_executor()};
    net::post(executor, [executor]() {
      std::promise<void> neverReady;
      net::post(executor, []() { throw std::runtime_error{"polled"}; });
      ad_utility::waitForFutureOnExecutor(executor, neverReady.get_future());
    });
    ioContext.run();
  };
  EXPECT_DEATH_IF_SUPPORTED(throwWhilePolling(), "polled");
}

// Test that a task of a `FairShareExecutor` can wait for other tasks of the
// same scheduler, even if all the slots of the scheduler are occupied (so that
// the inner task is only queued in the scheduler, not in the pool).
TEST(WaitOnExecutor, fairShareExecutor) {
  net::thread_pool pool{1};
  Executor executor = ad_utility::makeFairShareExecutor(pool.get_executor(), 1);
  EXPECT_EQ(waitForInnerTask(executor), 42);
  // Also for a task of a client with a limited concurrency that waits for a
  // task of another client.
  Executor limited = ad_utility::makeFairShareClientExecutor(
      executor, ad_utility::FairShareClass::Background, 1);
  EXPECT_EQ(
      runOn(limited,
            [limited, executor]() {
              EXPECT_TRUE(limited.running_in_this_thread());
              auto inner =
                  net::post(executor, net::use_future([]() { return 6; }));
              return ad_utility::getFutureOnExecutor(limited, std::move(inner));
            }),
      6);
  pool.join();
}

// Test that a task of a `ConcurrencyLimitedExecutor` can wait for another task
// of that executor, as long as the limit leaves room for it.
TEST(WaitOnExecutor, concurrencyLimitedExecutor) {
  net::thread_pool pool{1};
  Executor executor =
      ad_utility::makeConcurrencyLimitedExecutor(pool.get_executor(), 2);
  EXPECT_EQ(waitForInnerTask(executor), 42);
  pool.join();
}

// Test that `FairScheduler::pollOne` runs the queued tasks of the scheduler,
// respects the limit of their client, and starts a worker for the tasks of a
// client that only become runnable when an inlined task is done.
TEST(WaitOnExecutor, fairSchedulerPollOne) {
  net::thread_pool pool{1};
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 1);
  auto client = ad_utility::FairScheduler::makeClient(
      ad_utility::FairShareClass::Foreground, 1);
  // Occupy the single slot (and the single thread) of the scheduler.
  absl::Notification release;
  absl::Notification blocked;
  scheduler->submit(client, [&]() {
    blocked.Notify();
    release.WaitForNotification();
  });
  blocked.WaitForNotification();
  // The client is at its limit, so its next task is not run by `pollOne`.
  std::atomic<int> numRun = 0;
  scheduler->submit(client, [&numRun]() { ++numRun; });
  EXPECT_EQ(scheduler->pollOne(), 0u);
  // The task of an unlimited client is run by `pollOne`, although the single
  // slot is occupied.
  auto other = ad_utility::FairScheduler::makeClient(
      ad_utility::FairShareClass::Foreground);
  scheduler->submit(other, [&numRun]() { numRun += 10; });
  EXPECT_EQ(scheduler->pollOne(), 1u);
  EXPECT_EQ(numRun, 10);
  release.Notify();
  pool.join();
  EXPECT_EQ(numRun, 11);
}
