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

#include <algorithm>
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
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "util/Exception.h"
#include "util/ExecutorTestHelpers.h"
#include "util/FairShareExecutor.h"
#include "util/GTestHelpers.h"
#include "util/PollableExecutor.h"
#include "util/ThreadName.h"
#include "util/ThreadPool.h"
#include "util/WaitOnExecutor.h"
#include "util/jthread.h"

namespace net = boost::asio;
using namespace std::chrono_literals;
using qlever::PollableExecutor;
using qlever::ThreadPool;

namespace {
using ad_utility::testing::runOnExecutorAndWait;

// From a task on the `waiting` executor, post another task to the `inner`
// executor (by default the same one) and wait for it via
// `getFutureOnExecutor`, and return the result of the inner task. With an
// executor that has only a single thread, this deadlocks unless the waiting
// thread polls the executor.
int waitForInnerTask(const PollableExecutor& waiting,
                     std::optional<PollableExecutor> inner = std::nullopt,
                     int value = 42) {
  return runOnExecutorAndWait(
      waiting, [waiting, inner = inner.value_or(waiting), value]() {
        EXPECT_TRUE(waiting.running_in_this_thread());
        auto future =
            net::post(inner, net::use_future([value]() { return value; }));
        return ad_utility::getFutureOnExecutor(waiting, std::move(future));
      });
}

// Return an executor for a new client with the `maxConcurrency` of a new
// `FairScheduler` with `numSlots` slots.
PollableExecutor makeFairShareClient(
    const PollableExecutor& executor, size_t numSlots,
    size_t maxConcurrency = std::numeric_limits<size_t>::max()) {
  return ad_utility::FairShareExecutor{
      std::make_shared<ad_utility::FairScheduler>(executor, numSlots),
      ad_utility::FairScheduler::makeClient(
          ad_utility::FairShareClass::Background, maxConcurrency)};
}
}  // namespace

// The executors from which a `qlever::PollableExecutor` can be constructed, and
// those from which it can't.
static_assert(qlever::isPollableExecutor<ThreadPool::executor_type>);
static_assert(
    qlever::isPollableExecutor<net::strand<ThreadPool::executor_type>>);
static_assert(qlever::isPollableExecutor<net::strand<PollableExecutor>>);
static_assert(qlever::isPollableExecutor<PollableExecutor>);
static_assert(qlever::isPollableExecutor<ad_utility::FairShareExecutor>);
static_assert(!qlever::isPollableExecutor<ql::any_io_executor>);
static_assert(!qlever::isPollableExecutor<net::system_executor>);
static_assert(!qlever::isPollableExecutor<net::thread_pool::executor_type>);
static_assert(!qlever::isPollableExecutor<net::io_context::executor_type>);
static_assert(!qlever::isPollableExecutor<net::strand<ql::any_io_executor>>);
static_assert(
    std::is_convertible_v<ThreadPool::executor_type, PollableExecutor>);
static_assert(!std::is_constructible_v<PollableExecutor, ql::any_io_executor>);
static_assert(!std::is_constructible_v<PollableExecutor, net::system_executor>);
// A `qlever::PollableExecutor` is a `ql::any_io_executor`.
static_assert(std::is_convertible_v<PollableExecutor, ql::any_io_executor>);
static_assert(net::execution::is_executor_v<PollableExecutor>);

// Test that an empty executor polls nothing and runs in no thread.
TEST(PollableExecutor, emptyExecutor) {
  PollableExecutor executor;
  EXPECT_FALSE(static_cast<bool>(executor));
  EXPECT_EQ(executor.poll_one(), 0u);
  EXPECT_FALSE(executor.running_in_this_thread());
  // Waiting on an empty executor simply blocks.
  std::promise<int> promise;
  promise.set_value(3);
  EXPECT_EQ(ad_utility::getFutureOnExecutor(executor, promise.get_future()), 3);
}

// Test `running_in_this_thread` for the executors of a `ThreadPool` (with and
// without threads of its own) and a strand.
TEST(PollableExecutor, runningInThisThread) {
  ThreadPool pool{2};
  PollableExecutor executor{pool.get_executor()};
  EXPECT_FALSE(executor.running_in_this_thread());
  EXPECT_TRUE(runOnExecutorAndWait(
      executor, [executor]() { return executor.running_in_this_thread(); }));
  // A strand runs in the threads of its inner executor.
  PollableExecutor strand{net::make_strand(executor)};
  EXPECT_FALSE(strand.running_in_this_thread());
  EXPECT_TRUE(runOnExecutorAndWait(
      executor, [strand]() { return strand.running_in_this_thread(); }));
  // Another pool is not running in the threads of this pool.
  ThreadPool otherPool{1};
  PollableExecutor other{otherPool.get_executor()};
  EXPECT_FALSE(runOnExecutorAndWait(
      executor, [other]() { return other.running_in_this_thread(); }));

  // While the main thread polls a pool, it counts as one of its threads.
  ThreadPool poolWithoutThreads{0};
  PollableExecutor polled{poolWithoutThreads.get_executor()};
  bool runningInHandler = false;
  net::post(polled,
            [&]() { runningInHandler = polled.running_in_this_thread(); });
  EXPECT_FALSE(polled.running_in_this_thread());
  EXPECT_EQ(polled.poll_one(), 1u);
  EXPECT_TRUE(runningInHandler);
  EXPECT_FALSE(polled.running_in_this_thread());
}

// Test that `poll_one` runs exactly one ready handler.
TEST(PollableExecutor, pollOneWithoutThreads) {
  ThreadPool pool{0};
  PollableExecutor executor{pool.get_executor()};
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

// Test the same as the previous test, but for a pool, all of whose threads are
// busy, so that only the polling thread can run the handlers.
TEST(PollableExecutor, pollOneBusyThreads) {
  ThreadPool pool{2};
  PollableExecutor executor{pool.get_executor()};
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
TEST(PollableExecutor, requireAndPreferKeepThePoller) {
  ThreadPool pool{0};
  PollableExecutor executor{pool.get_executor()};
  auto never = net::require(executor, net::execution::blocking.never);
  static_assert(std::is_same_v<decltype(never), PollableExecutor>);
  auto tracked =
      net::prefer(executor, net::execution::outstanding_work.tracked);
  static_assert(std::is_same_v<decltype(tracked), PollableExecutor>);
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
  ThreadPool pool{1};
  PollableExecutor executor{pool.get_executor()};
  EXPECT_EQ(waitForInnerTask(executor), 42);
  // A nested wait: the inner task itself waits for another task.
  EXPECT_EQ(
      runOnExecutorAndWait(
          executor,
          [executor]() {
            auto inner =
                net::post(executor, net::use_future([executor]() {
                            auto innermost = net::post(
                                executor, net::use_future([]() { return 7; }));
                            return ad_utility::getFutureOnExecutor(
                                executor, std::move(innermost));
                          }));
            return ad_utility::getFutureOnExecutor(executor, std::move(inner));
          }),
      7);
  // Also for a strand on the pool, as long as the inner task is not on the
  // same strand.
  PollableExecutor strand{net::make_strand(executor)};
  EXPECT_EQ(waitForInnerTask(strand, executor, 5), 5);
  pool.join();
}

// Test that a handler can wait for several operations that it has posted or
// deferred to its own pool, either directly or via a strand. The optimizations
// of asio for such operations have to be disabled for this, see `ThreadPool`.
TEST(WaitOnExecutor, waitForPostedAndDeferredOperations) {
  for (size_t numThreads : {1u, 2u}) {
    ThreadPool pool{numThreads};
    PollableExecutor executor{pool.get_executor()};
    auto postAndWait = [executor](const PollableExecutor& target,
                                  auto postOrDefer) {
      return runOnExecutorAndWait(executor, [executor, target, postOrDefer]() {
        std::vector<std::future<int>> futures;
        for (int i = 0; i < 10; ++i) {
          std::promise<int> promise;
          futures.push_back(promise.get_future());
          postOrDefer(target, [promise = std::move(promise), i]() mutable {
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
    PollableExecutor strand{net::make_strand(executor)};
    for (const auto& target : {executor, strand}) {
      EXPECT_EQ(postAndWait(target, post), 45);
      EXPECT_EQ(postAndWait(target, defer), 45);
    }
    // The pool is still running.
    EXPECT_EQ(runOnExecutorAndWait(executor, []() { return 1; }), 1);
    pool.join();
  }
}

// Test the waiting for a future that is not ready right away, from a thread
// that is not a thread of the executor, and for exceptions and deferred
// futures.
TEST(WaitOnExecutor, waitForFutureVariants) {
  ThreadPool pool{2};
  PollableExecutor executor{pool.get_executor()};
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
  EXPECT_THROW(
      runOnExecutorAndWait(executor,
                           [executor]() {
                             ad_utility::getFutureOnExecutor(
                                 executor,
                                 net::post(executor, net::use_future([]() {
                                             throw std::runtime_error{"inner"};
                                           })));
                           }),
      std::runtime_error);
  // A deferred future is run by the waiting thread.
  EXPECT_EQ(runOnExecutorAndWait(executor,
                                 [executor]() {
                                   return ad_utility::getFutureOnExecutor(
                                       executor,
                                       std::async(std::launch::deferred,
                                                  []() { return 9; }));
                                 }),
            9);
  pool.join();
}

// Test `waitOnExecutor` with a condition variable, from the single thread of a
// pool.
TEST(WaitOnExecutor, waitOnConditionVariable) {
  ThreadPool pool{1};
  PollableExecutor executor{pool.get_executor()};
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
  EXPECT_TRUE(runOnExecutorAndWait(executor, [&]() {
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
    ThreadPool pool{0};
    PollableExecutor executor{pool.get_executor()};
    net::post(executor, [executor]() {
      std::promise<void> neverReady;
      net::post(executor, []() { throw std::runtime_error{"polled"}; });
      ad_utility::waitForFutureOnExecutor(executor, neverReady.get_future());
    });
    executor.poll_one();
  };
  EXPECT_DEATH_IF_SUPPORTED(throwWhilePolling(), "polled");
}

// Test that a task of a `FairShareExecutor` can wait for other tasks of the
// same scheduler, even if all the slots of the scheduler are occupied (so that
// the inner task is only queued in the scheduler, not in the pool).
TEST(WaitOnExecutor, fairShareExecutor) {
  ThreadPool pool{1};
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 1);
  auto makeExecutor = [&scheduler](size_t maxConcurrency) -> PollableExecutor {
    return ad_utility::FairShareExecutor{
        scheduler, ad_utility::FairScheduler::makeClient(
                       ad_utility::FairShareClass::Background, maxConcurrency)};
  };
  PollableExecutor executor = makeExecutor(10);
  EXPECT_EQ(waitForInnerTask(executor), 42);
  // Also for a task of a client with a limited concurrency that waits for a
  // task of another client.
  PollableExecutor limited = makeExecutor(1);
  EXPECT_EQ(waitForInnerTask(limited, executor, 6), 6);
  // Also if the inner task belongs to the same limited client. The waiting task
  // then lends its slot to the inner task.
  EXPECT_EQ(waitForInnerTask(limited), 42);
  pool.join();
}

// Test that a `FairShareExecutor` with an underlying executor that is not
// pollable can't be converted to a `PollableExecutor`.
TEST(WaitOnExecutor, fairShareExecutorNotPollable) {
  net::thread_pool pool{1};
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 1);
  ad_utility::FairShareExecutor executor{
      scheduler, ad_utility::FairScheduler::makeClient(
                     ad_utility::FairShareClass::Foreground)};
  AD_EXPECT_THROW_WITH_MESSAGE(PollableExecutor{executor},
                               ::testing::HasSubstr("not pollable"));
  AD_EXPECT_THROW_WITH_MESSAGE(scheduler->pollOne(),
                               ::testing::HasSubstr("not pollable"));
}

// Test that polling a limited executor never runs a task that has no slot if
// the calling thread has no slot to lend.
TEST(WaitOnExecutor, onlyHeldSlotsAreLent) {
  ThreadPool pool{1};
  PollableExecutor limited = makeFairShareClient(pool.get_executor(), 1, 1);
  absl::Notification release;
  absl::Notification blocked;
  net::post(limited, [&]() {
    blocked.Notify();
    release.WaitForNotification();
  });
  blocked.WaitForNotification();
  std::atomic<bool> wasRun = false;
  net::post(limited, [&wasRun]() { wasRun = true; });
  EXPECT_EQ(limited.poll_one(), 0u);
  EXPECT_FALSE(wasRun);
  release.Notify();
  pool.join();
  EXPECT_TRUE(wasRun);
}

// Test that a task can't lend its slot to the tasks of another scheduler.
TEST(WaitOnExecutor, slotsOfOtherSchedulersAreNotLent) {
  ThreadPool pool{2};
  PollableExecutor limited = makeFairShareClient(pool.get_executor(), 1, 1);
  PollableExecutor other = makeFairShareClient(pool.get_executor(), 1, 1);
  // Occupy the only slot of `limited`, and queue another task.
  absl::Notification release;
  absl::Notification blocked;
  net::post(limited, [&]() {
    blocked.Notify();
    release.WaitForNotification();
  });
  blocked.WaitForNotification();
  std::atomic<bool> wasRun = false;
  net::post(limited, [&wasRun]() { wasRun = true; });
  // The polling task holds a slot of `other`, but none of `limited`.
  EXPECT_EQ(
      runOnExecutorAndWait(other, [&limited]() { return limited.poll_one(); }),
      0u);
  EXPECT_FALSE(wasRun);
  release.Notify();
  pool.join();
  EXPECT_TRUE(wasRun);
}

// Test that the limit is respected when many tasks on several threads wait for
// each other and lend their slots. A task that waits doesn't count as running.
TEST(WaitOnExecutor, lendingRespectsTheLimit) {
  constexpr size_t numThreads = 8;
  auto test = [](const PollableExecutor& limited, size_t limit) {
    std::atomic<size_t> numRunning = 0;
    std::atomic<size_t> maxRunning = 0;
    auto enter = [&]() {
      size_t current = ++numRunning;
      size_t max = maxRunning.load();
      while (current > max && !maxRunning.compare_exchange_weak(max, current)) {
      }
      // Give other threads the chance to run while this task counts as running.
      // This makes it more likely that a violation of the limit is detected.
      std::this_thread::yield();
    };
    // Each task recursively waits for two other tasks.
    std::function<size_t(size_t)> run = [&](size_t depth) -> size_t {
      enter();
      size_t result = 1;
      if (depth > 0) {
        std::vector<std::future<size_t>> inner;
        for (size_t i = 0; i < 2; ++i) {
          inner.push_back(net::post(limited, net::use_future([&run, depth]() {
                                      return run(depth - 1);
                                    })));
        }
        for (auto& future : inner) {
          --numRunning;
          result += ad_utility::getFutureOnExecutor(limited, future);
          enter();
        }
      }
      --numRunning;
      return result;
    };
    std::vector<std::future<size_t>> futures;
    for (size_t i = 0; i < 50; ++i) {
      futures.push_back(
          net::post(limited, net::use_future([&run]() { return run(4); })));
    }
    for (auto& future : futures) {
      EXPECT_EQ(future.get(), 31u);
    }
    EXPECT_EQ(numRunning, 0u);
    EXPECT_LE(maxRunning, limit);
  };
  for (size_t limit : {1u, 3u}) {
    ThreadPool pool{numThreads};
    test(makeFairShareClient(pool.get_executor(), numThreads, limit), limit);
    pool.join();
  }
}

// Test that `FairScheduler::pollOne` runs the queued tasks of the scheduler,
// respects the limit of their client, and starts a worker for the tasks of a
// client that only become runnable when an inlined task is done.
TEST(WaitOnExecutor, fairSchedulerPollOne) {
  ThreadPool pool{1};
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

// Test that `FairScheduler::pollOne` propagates the exception of a task, and
// that the client of this task can still run other tasks afterwards.
TEST(WaitOnExecutor, fairSchedulerPollOneRethrows) {
  ThreadPool pool{1};
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 1);
  auto makeClient = []() {
    return ad_utility::FairScheduler::makeClient(
        ad_utility::FairShareClass::Foreground, 1);
  };
  // Occupy the single slot, so that only `pollOne` can run further tasks.
  absl::Notification release;
  absl::Notification blocked;
  scheduler->submit(makeClient(), [&]() {
    blocked.Notify();
    release.WaitForNotification();
  });
  blocked.WaitForNotification();
  auto client = makeClient();
  scheduler->submit(client, []() { throw std::runtime_error{"polled task"}; });
  AD_EXPECT_THROW_WITH_MESSAGE(scheduler->pollOne(),
                               ::testing::HasSubstr("polled task"));
  // The client has a limit of one, so this only works if the task that has
  // thrown doesn't count as running anymore.
  bool wasRun = false;
  scheduler->submit(client, [&wasRun]() { wasRun = true; });
  EXPECT_EQ(scheduler->pollOne(), 1u);
  EXPECT_TRUE(wasRun);
  release.Notify();
  pool.join();
}

// Test that the run time of a task that is run while another task waits is only
// charged to its own client, and not also to the client of the waiting task.
// Also test this for several levels of nesting.
TEST(WaitOnExecutor, nestedRunTimeIsChargedOnce) {
  ThreadPool pool{1};
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 1);
  constexpr size_t numLevels = 3;
  std::vector<std::shared_ptr<ad_utility::FairScheduler::Client>> clients;
  std::vector<PollableExecutor> executors;
  for (size_t i = 0; i < numLevels; ++i) {
    clients.push_back(ad_utility::FairScheduler::makeClient(
        ad_utility::FairShareClass::Foreground));
    executors.push_back(
        ad_utility::FairShareExecutor{scheduler, clients.back()});
  }
  // The task of each level waits for the task of the next level (which belongs
  // to another client), the innermost one sleeps.
  std::function<void(size_t)> run = [&](size_t level) {
    if (level + 1 == numLevels) {
      std::this_thread::sleep_for(100ms);
      return;
    }
    auto inner =
        net::post(executors.at(level + 1),
                  net::use_future([&run, level]() { run(level + 1); }));
    ad_utility::getFutureOnExecutor(executors.at(level), std::move(inner));
  };
  auto start = std::chrono::steady_clock::now();
  runOnExecutorAndWait(executors.at(0), [&run]() { run(0); });
  // The tasks are only charged after their futures have become ready.
  pool.join();
  double elapsed =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
          .count();
  EXPECT_GE(clients.back()->virtualTime_, 0.1);
  // There is only one thread, so the charged times can only add up to more than
  // the elapsed time if some of it is charged more than once.
  double sum = 0;
  for (const auto& client : clients) {
    EXPECT_GE(client->virtualTime_, 0.0);
    sum += client->virtualTime_;
  }
  EXPECT_LE(sum, elapsed);
}

// Test that a task that waits is charged for the time that it has already run
// before the next task is chosen. Otherwise its client would be preferred,
// although it has already received more run time.
TEST(WaitOnExecutor, suspendedTasksAreCharged) {
  using ad_utility::FairShareClass;
  // With one slot, the waiting task takes the next task directly from the
  // scheduler. With two slots, it runs the second worker, which is queued in
  // the pool. The two clients are either in the same class or in different
  // ones.
  auto run = [](size_t numSlots, FairShareClass otherClass) {
    ThreadPool pool{1};
    auto scheduler = std::make_shared<ad_utility::FairScheduler>(
        pool.get_executor(), numSlots);
    auto makeExecutor = [&scheduler](FairShareClass cls) -> PollableExecutor {
      return ad_utility::FairShareExecutor{
          scheduler, ad_utility::FairScheduler::makeClient(cls)};
    };
    PollableExecutor waiting = makeExecutor(FairShareClass::Foreground);
    PollableExecutor other = makeExecutor(otherClass);
    std::vector<std::string> order;
    runOnExecutorAndWait(waiting, [&]() {
      std::this_thread::sleep_for(20ms);
      // Without the charged time, the two clients (and classes) would be tied,
      // and the first one would be chosen.
      auto first = net::post(
          waiting, net::use_future([&]() { order.push_back("waiting"); }));
      auto second = net::post(
          other, net::use_future([&]() { order.push_back("other"); }));
      ad_utility::getFutureOnExecutor(waiting, std::move(first));
      ad_utility::getFutureOnExecutor(waiting, std::move(second));
    });
    pool.join();
    EXPECT_THAT(order, ::testing::ElementsAre("other", "waiting"));
  };
  for (size_t numSlots : {1u, 2u}) {
    run(numSlots, FairShareClass::Foreground);
    run(numSlots, FairShareClass::Background);
  }
}

// Test that a wait returns immediately, without running any other handler, if
// the future is already ready or the predicate already holds.
TEST(WaitOnExecutor, nothingIsPolledIfAlreadyReady) {
  ThreadPool pool{0};
  PollableExecutor executor{pool.get_executor()};
  bool otherWasRun = false;
  bool waitsReturned = false;
  net::post(executor, [&]() {
    net::post(executor, [&otherWasRun]() { otherWasRun = true; });
    std::promise<int> promise;
    promise.set_value(3);
    EXPECT_EQ(ad_utility::getFutureOnExecutor(executor, promise.get_future()),
              3);
    std::mutex mutex;
    std::condition_variable cv;
    std::unique_lock lock{mutex};
    ad_utility::waitOnExecutor(executor, lock, cv, []() { return true; });
    EXPECT_TRUE(lock.owns_lock());
    EXPECT_FALSE(otherWasRun);
    waitsReturned = true;
  });
  EXPECT_EQ(executor.poll_one(), 1u);
  EXPECT_TRUE(waitsReturned);
  EXPECT_FALSE(otherWasRun);
  EXPECT_EQ(executor.poll_one(), 1u);
  EXPECT_TRUE(otherWasRun);
}

// Test that a waiting task of a client at its limit continues soon after the
// work it waits for is done, although another client always has more tasks
// queued. The waiting thread runs the tasks of the scheduler, and not only the
// workers that are queued in the underlying pool, so it can lend its slot to
// the task that it waits for.
TEST(WaitOnExecutor, waitingTaskIsNotStarvedByOtherClient) {
  ThreadPool pool{1};
  // With a second slot, the scheduler posts a second worker to the pool, which
  // is queued while the waiting task runs.
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 2);
  auto makeExecutor = [&scheduler](size_t maxConcurrency) -> PollableExecutor {
    return ad_utility::FairShareExecutor{
        scheduler, ad_utility::FairScheduler::makeClient(
                       ad_utility::FairShareClass::Background, maxConcurrency)};
  };
  // A client with limit 1 for the waiting task and the task it waits for, and
  // a client without a limit for the load.
  PollableExecutor limited = makeExecutor(1);
  PollableExecutor other = makeExecutor(std::numeric_limits<size_t>::max());
  // The waiting task first queues all the tasks of the other client, then
  // posts a task of its own client and waits for it.
  constexpr size_t numOtherTasks = 1000;
  std::atomic<size_t> numRun = 0;
  size_t numRunWhenWaitReturned = runOnExecutorAndWait(limited, [&]() {
    for (size_t i = 0; i < numOtherTasks; ++i) {
      net::post(other, [&numRun]() {
        std::this_thread::sleep_for(10us);
        ++numRun;
      });
    }
    auto future = net::post(limited, net::use_future([]() { return 5; }));
    EXPECT_EQ(ad_utility::getFutureOnExecutor(limited, std::move(future)), 5);
    return numRun.load();
  });
  // The wait returns long before the tasks of the other client are done, and
  // these all run eventually.
  EXPECT_LT(numRunWhenWaitReturned, numOtherTasks / 2);
  pool.join();
  EXPECT_EQ(numRun, numOtherTasks);
}

// Test that a waiting task continues soon after the work it waits for is done,
// even if a worker of its scheduler runs on top of it while the scheduler
// always has more tasks queued. Such a worker only runs a single task, so the
// waiting task doesn't have to wait until the queue is empty. A worker runs on
// top of a waiting task if the task waits on the underlying pool (or when the
// scheduler polls the underlying pool, see `FairScheduler::pollOne`).
TEST(WaitOnExecutor, workerOnTopOfWaitingTaskRunsOneTask) {
  ThreadPool pool{1};
  // With a second slot, the scheduler posts a second worker to the pool, which
  // then runs on top of the waiting task.
  PollableExecutor executor = makeFairShareClient(pool.get_executor(), 2);
  PollableExecutor underlying{pool.get_executor()};
  // A stream of tasks, each of which posts the next one.
  constexpr size_t numStreamTasks = 1000;
  std::atomic<size_t> numRun = 0;
  std::function<void()> streamTask = [&]() {
    if (++numRun < numStreamTasks) {
      net::post(executor, streamTask);
    }
  };
  size_t numRunWhenWaitReturned = runOnExecutorAndWait(executor, [&]() {
    net::post(executor, streamTask);
    auto future = net::post(executor, net::use_future([]() { return 5; }));
    EXPECT_EQ(ad_utility::getFutureOnExecutor(underlying, std::move(future)),
              5);
    return numRun.load();
  });
  EXPECT_LT(numRunWhenWaitReturned, 10u);
  pool.join();
  EXPECT_EQ(numRun, numStreamTasks);
}

// Test that a slot that is already lent is not lent a second time. A task that
// runs in a lent slot can itself wait and run a task of another client, which
// then finds no slot to borrow and is counted on its own.
TEST(WaitOnExecutor, lentSlotIsNotLentAgain) {
  ThreadPool pool{1};
  auto scheduler =
      std::make_shared<ad_utility::FairScheduler>(pool.get_executor(), 1);
  // A client with limit 1 for the two nested waiting tasks, and a client
  // without a limit for the innermost task.
  auto limitedClient = ad_utility::FairScheduler::makeClient(
      ad_utility::FairShareClass::Foreground, 1);
  auto otherClient = ad_utility::FairScheduler::makeClient(
      ad_utility::FairShareClass::Foreground);
  PollableExecutor limited =
      ad_utility::FairShareExecutor{scheduler, limitedClient};
  PollableExecutor other =
      ad_utility::FairShareExecutor{scheduler, otherClient};

  // The outer task lends its slot to the middle task of the same client, which
  // waits for the innermost task of the other client.
  size_t numRunningOfOther = 0;
  int result = runOnExecutorAndWait(limited, [&]() {
    auto middle = net::post(
        limited, net::use_future([&]() {
          auto innermost = net::post(other, net::use_future([&]() {
                                       numRunningOfOther =
                                           otherClient->numRunning_;
                                       return 5;
                                     }));
          return ad_utility::getFutureOnExecutor(limited, std::move(innermost));
        }));
    return ad_utility::getFutureOnExecutor(limited, std::move(middle));
  });
  EXPECT_EQ(result, 5);
  EXPECT_EQ(numRunningOfOther, 1u);

  // All the slots are given back in the end.
  pool.join();
  EXPECT_EQ(limitedClient->numRunning_, 0u);
  EXPECT_EQ(otherClient->numRunning_, 0u);
}

// Test that a task that waits for a handler of the underlying pool (which was
// not posted via the scheduler) continues soon after that handler is queued,
// although the scheduler always has more tasks queued. The waiting thread
// alternates between the tasks of the scheduler and the handlers of the
// underlying pool, see `FairScheduler::pollOne`.
TEST(WaitOnExecutor, waitForHandlerOfUnderlyingPoolIsNotStarved) {
  ThreadPool pool{1};
  // With a single slot, no worker of the scheduler is queued in the pool while
  // the waiting task runs, so the handler is the only one of the pool.
  PollableExecutor executor = makeFairShareClient(pool.get_executor(), 1);

  // A stream of tasks, each of which posts the next one.
  constexpr size_t numStreamTasks = 1000;
  std::atomic<size_t> numRun = 0;
  std::function<void()> streamTask = [&]() {
    if (++numRun < numStreamTasks) {
      net::post(executor, streamTask);
    }
  };

  // The waiting task starts the stream, then posts a handler directly to the
  // pool and waits for it on the scheduler.
  size_t numRunWhenWaitReturned = runOnExecutorAndWait(executor, [&]() {
    net::post(executor, streamTask);
    auto future =
        net::post(pool.get_executor(), net::use_future([]() { return 5; }));
    EXPECT_EQ(ad_utility::getFutureOnExecutor(executor, std::move(future)), 5);
    return numRun.load();
  });

  // The wait returns after the first task of the stream, and the others all
  // run eventually.
  EXPECT_EQ(numRunWhenWaitReturned, 1u);
  pool.join();
  EXPECT_EQ(numRun, numStreamTasks);
}

// Test that many queued handlers that all wait for another handler neither
// overflow the stack nor deadlock. The single thread of the pool nests all
// these waits, see `maxPollingNestingDepth`.
TEST(WaitOnExecutor, manyNestedWaits) {
  auto run = [](const PollableExecutor& executor, size_t numHandlers) {
    std::atomic<size_t> maxDepth = 0;
    std::atomic<size_t> numNotPolling = 0;
    std::vector<std::future<int>> futures;
    // Block the thread of the pool until all the handlers are queued.
    absl::Notification allQueued;
    net::post(executor, [&allQueued]() { allQueued.WaitForNotification(); });
    for (size_t i = 0; i < numHandlers; ++i) {
      futures.push_back(net::post(
          executor, net::use_future([&, executor]() {
            size_t depth = ad_utility::detail::pollingNestingDepth;
            // There is only one thread running at a time, so this is not a
            // race.
            maxDepth = std::max(maxDepth.load(), depth);
            numNotPolling += !executor.running_in_this_thread();
            auto inner =
                net::post(executor, net::use_future([]() { return 1; }));
            return ad_utility::getFutureOnExecutor(executor, std::move(inner));
          })));
    }
    allQueued.Notify();
    size_t sum = 0;
    for (auto& future : futures) {
      sum += future.get();
    }
    EXPECT_EQ(sum, numHandlers);
    EXPECT_EQ(maxDepth, ad_utility::detail::maxPollingNestingDepth);
    EXPECT_EQ(numNotPolling, 0u);
  };
  ThreadPool pool{1};
  run(pool.get_executor(), 10'000);
  run(makeFairShareClient(pool.get_executor(), 1), 10'000);
  // With a limit of one, the same slot is lent to each nested handler, also
  // across the additional threads that provide the fresh stacks.
  run(makeFairShareClient(pool.get_executor(), 1, 1), 2000);
  pool.join();
}

// Test that a thread with too many nested waits performs the next wait in a
// single new thread (no matter how long it takes), and that this is counted and
// logged, but not too often.
TEST(WaitOnExecutor, freshStackWarning) {
  using namespace std::chrono_literals;
  using ::testing::HasSubstr;
  // Return the number of warnings, and check the number of new threads.
  auto run = [](std::chrono::milliseconds interval, bool useFuture) {
    auto [restoreLog, logStream] = setGlobalLoggingStreamToStringStream();
    ThreadPool pool{1, "test", interval};
    PollableExecutor executor = pool.get_executor();
    // Each call waits for the next one, the innermost one waits for a timer.
    std::mutex mutex;
    std::condition_variable cv;
    std::function<void(size_t)> nest = [&](size_t depth) {
      std::promise<void> promise;
      auto future = promise.get_future();
      bool done = false;
      auto finish = [&]() {
        std::lock_guard lock{mutex};
        done = true;
        promise.set_value();
        cv.notify_all();
      };
      ad_utility::JThread timer;
      if (depth == 0) {
        timer = ad_utility::JThread{[&finish]() {
          std::this_thread::sleep_for(50ms);
          finish();
        }};
      } else {
        net::post(executor, [&nest, &finish, depth]() {
          nest(depth - 1);
          finish();
        });
      }
      if (useFuture) {
        ad_utility::waitForFutureOnExecutor(executor, future);
      }
      std::unique_lock lock{mutex};
      ad_utility::waitOnExecutor(executor, lock, cv,
                                 [&done]() { return done; });
      EXPECT_TRUE(lock.owns_lock());
    };
    constexpr size_t maxDepth = ad_utility::detail::maxPollingNestingDepth;
    net::post(executor, net::use_future([&nest]() { nest(maxDepth - 1); }))
        .get();
    EXPECT_EQ(pool.numFreshStacks(), 0u);
    net::post(executor, net::use_future([&nest]() { nest(3 * maxDepth); }))
        .get();
    EXPECT_EQ(pool.numFreshStacks(), 3u);
    pool.join();
    std::string log = logStream.str();
    EXPECT_THAT(log, HasSubstr("has happened 1 time(s)"));
    size_t numWarnings = 0;
    for (size_t pos = log.find("time(s)"); pos != std::string::npos;
         pos = log.find("time(s)", pos + 1)) {
      ++numWarnings;
    }
    return numWarnings;
  };
  for (bool useFuture : {true, false}) {
    EXPECT_EQ(run(1h, useFuture), 1u);
    EXPECT_EQ(run(0ms, useFuture), 3u);
  }
}

// Test that an exception is propagated from the new thread, and that the lock
// of `waitOnExecutor` is held afterwards.
TEST(WaitOnExecutor, freshStackException) {
  ThreadPool pool{1};
  auto throwing = []() { throw ad_utility::AbortException{"fresh"}; };
  AD_EXPECT_THROW_WITH_MESSAGE(ThreadPool::runOnFreshStack(throwing),
                               ::testing::HasSubstr("fresh"));
  // A thread that doesn't belong to a pool isn't counted.
  EXPECT_EQ(pool.numFreshStacks(), 0u);

  // A `predicate` that throws in the new thread. The thread of the pool
  // pretends to already have the maximal number of nested waits.
  PollableExecutor executor{pool.get_executor()};
  runOnExecutorAndWait(executor, [&executor]() {
    std::mutex mutex;
    std::condition_variable cv;
    std::unique_lock lock{mutex};
    auto predicate = [waitingThread = std::this_thread::get_id()]() {
      if (std::this_thread::get_id() != waitingThread) {
        throw std::runtime_error{"predicate"};
      }
      return false;
    };
    ad_utility::detail::pollingNestingDepth =
        ad_utility::detail::maxPollingNestingDepth;
    AD_EXPECT_THROW_WITH_MESSAGE(
        ad_utility::waitOnExecutor(executor, lock, cv, predicate),
        ::testing::HasSubstr("predicate"));
    ad_utility::detail::pollingNestingDepth = 0;
    EXPECT_TRUE(lock.owns_lock());
  });
  EXPECT_EQ(pool.numFreshStacks(), 1u);
}

// Test that the destructor of a `ThreadPool` without threads discards the
// handlers that have not been started, and that `join` runs them (if the pool
// has threads) and can be called repeatedly.
TEST(ThreadPool, joinAndDestructor) {
  auto token = std::make_shared<int>(0);
  bool wasRun = false;
  {
    ThreadPool pool{0};
    net::post(pool.get_executor(), [token, &wasRun]() { wasRun = true; });
    EXPECT_EQ(token.use_count(), 2);
  }
  EXPECT_FALSE(wasRun);
  EXPECT_EQ(token.use_count(), 1);

  std::atomic<size_t> numRun = 0;
  ThreadPool pool{3};
  for (size_t i = 0; i < 100; ++i) {
    net::post(pool.get_executor(), [&numRun]() { ++numRun; });
  }
  pool.join();
  EXPECT_EQ(numRun, 100u);
  pool.join();
}

// Test that the destructor of a `ThreadPool` runs the handlers that have not
// been started yet. This is necessary for a running handler that waits for one
// of them, which could otherwise never continue.
TEST(ThreadPool, destructorRunsQueuedHandlers) {
  absl::Notification isWaiting;
  absl::Notification destructorHasStarted;
  int result = 0;
  ad_utility::JThread notifier;
  {
    ThreadPool pool{1};
    PollableExecutor executor{pool.get_executor()};
    // The `executor` has to be captured by value, because it is destroyed
    // before the `pool`, the destructor of which runs this handler.
    net::post(executor, [executor, &isWaiting, &destructorHasStarted,
                         &result]() {
      auto future = net::post(executor, net::use_future([]() { return 7; }));
      isWaiting.Notify();
      // Only start waiting after the destructor has (most likely) started.
      destructorHasStarted.WaitForNotification();
      result = ad_utility::getFutureOnExecutor(executor, std::move(future));
    });
    isWaiting.WaitForNotification();
    notifier = ad_utility::JThread{[&destructorHasStarted]() {
      std::this_thread::sleep_for(20ms);
      destructorHasStarted.Notify();
    }};
  }
  EXPECT_EQ(result, 7);
}

// Test that the threads of a pool are named after the pool, that the index of
// the thread is kept if the name is too long, and that the additional threads
// of `runOnFreshStack` have a different name.
TEST(ThreadPool, threadNames) {
  if constexpr (!ad_utility::threadNamesAreSupported) {
    GTEST_SKIP();
  }
  auto getName = []() { return ad_utility::getNameOfCurrentThread(); };
  auto getNameOnFreshStack = [getName]() {
    std::string result;
    ThreadPool::runOnFreshStack([&result, &getName]() { result = getName(); });
    return result;
  };
  ThreadPool pool{1, "scans"};
  EXPECT_EQ(pool.name(), "scans");
  EXPECT_EQ(runOnExecutorAndWait(pool.get_executor(), getName), "scans-0");
  EXPECT_EQ(runOnExecutorAndWait(pool.get_executor(), getNameOnFreshStack),
            "scans-stack");
  EXPECT_EQ(getNameOnFreshStack(), "fresh-stack");
  ThreadPool longName{1, "a-very-long-pool-name"};
  EXPECT_EQ(runOnExecutorAndWait(longName.get_executor(), getName),
            "a-very-long-p-0");
  ThreadPool defaultName{1};
  EXPECT_EQ(runOnExecutorAndWait(defaultName.get_executor(), getName),
            "qlever-pool-0");
}

// Test that the executors of a pool are equal to each other, but not to those
// of another pool.
TEST(ThreadPool, executorEquality) {
  ThreadPool pool{0};
  ThreadPool otherPool{0};
  EXPECT_TRUE(pool.get_executor() == pool.get_executor());
  EXPECT_FALSE(pool.get_executor() != pool.get_executor());
  EXPECT_FALSE(pool.get_executor() == otherPool.get_executor());
  EXPECT_TRUE(pool.get_executor() != otherPool.get_executor());
}

// Test that an exception in the constructor (here because of an impossible
// number of threads) is propagated.
TEST(ThreadPool, constructorThrows) {
  EXPECT_THROW(ThreadPool{std::numeric_limits<size_t>::max()},
               std::length_error);
}
