// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include "./util/GTestHelpers.h"
#include "./util/TestException.h"
#include "util/TaskQueueOnExecutor.h"
#include "util/jthread.h"

namespace {
using ad_utility::TaskQueueOnExecutor;
using namespace std::chrono_literals;

namespace net = boost::asio;

// The time that the tests wait for something that is expected to happen. It is
// deliberately generous, because it is only waited for in the (rare) case that
// the awaited event is slow, but never in the case that it never happens.
constexpr auto timeout = 10s;

// The time that the tests wait to become reasonably confident that something
// does NOT happen. It is deliberately short, because it is always waited for
// in full.
constexpr auto shortTimeout = 50ms;

// A helper to block a task until it is explicitly released. All the waiting is
// bounded, so that a broken implementation makes the tests fail instead of
// hang.
class Latch {
 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool isReleased_ = false;

 public:
  // Block until `release` is called (or until the `timeout` has passed).
  void wait() {
    std::unique_lock lock{mutex_};
    cv_.wait_for(lock, timeout, [this]() { return isReleased_; });
  }

  // Unblock all current and future calls to `wait`.
  void release() {
    std::lock_guard lock{mutex_};
    isReleased_ = true;
    cv_.notify_all();
  }
};

// Return true if the `future` becomes ready within the `timeout`.
template <typename T>
bool becomesReady(const std::future<T>& future) {
  return future.wait_for(timeout) == std::future_status::ready;
}

}  // namespace

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, invalidArguments) {
  net::thread_pool pool{2};
  // The executor must not be empty.
  EXPECT_ANY_THROW(TaskQueueOnExecutor(qlever::Executor{}, 2));
  // At least one task has to be allowed in flight.
  EXPECT_ANY_THROW(TaskQueueOnExecutor(pool.get_executor(), 0));
  // A valid combination.
  TaskQueueOnExecutor queue{pool.get_executor(), 3, "valid queue"};
  EXPECT_EQ(queue.maxNumTasksInFlight(), 3u);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, allTasksAreRunAndFinishWaitsForThem) {
  net::thread_pool pool{4};
  std::atomic<size_t> counter = 0;
  constexpr size_t numTasks = 200;
  {
    TaskQueueOnExecutor queue{pool.get_executor(), 5, "allTasksAreRun"};
    for (size_t i = 0; i < numTasks; ++i) {
      queue.push([&counter]() { ++counter; });
    }
    queue.finish();
    EXPECT_EQ(counter.load(), numTasks);
    // A second call to `finish` returns immediately.
    queue.finish();
  }
  EXPECT_EQ(counter.load(), numTasks);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, destructorWaitsForAllTasks) {
  net::thread_pool pool{4};
  std::atomic<size_t> counter = 0;
  constexpr size_t numTasks = 100;
  {
    TaskQueueOnExecutor queue{pool.get_executor(), 3, "destructorWaits"};
    for (size_t i = 0; i < numTasks; ++i) {
      queue.push([&counter]() {
        // The `yield` slows the tasks down, such that the destructor below is
        // likely to be entered while tasks are still in flight (otherwise the
        // test would also pass for a destructor that doesn't wait at all).
        std::this_thread::yield();
        ++counter;
      });
    }
  }
  EXPECT_EQ(counter.load(), numTasks);
}

// Test that the captures of a task are destroyed before `finish()` returns, so
// that they may refer to objects that are destroyed right after the queue (for
// example a reservation of a `MemoryBudget` in the vocabulary merger).
TEST(TaskQueueOnExecutor, capturesAreDestroyedBeforeFinishReturns) {
  // The counter is declared before the pool (whose destructor joins the
  // threads), so that it outlives the deleters below even if `finish()`
  // returns too early.
  std::atomic<size_t> numDestroyedCaptures = 0;
  net::thread_pool pool{4};
  constexpr size_t numTasks = 10;
  TaskQueueOnExecutor queue{pool.get_executor(), 3, "capturesAreDestroyed"};
  for (size_t i = 0; i < numTasks; ++i) {
    // The deleter of the `shared_ptr` runs once, when the last copy of the
    // capture is destroyed. It sleeps first, so that a `finish()` that does
    // not wait for the destruction of the captures returns too early.
    std::shared_ptr<void> capture{nullptr, [&numDestroyedCaptures](void*) {
                                    std::this_thread::sleep_for(shortTimeout);
                                    ++numDestroyedCaptures;
                                  }};
    queue.push([capture = std::move(capture)]() {});
  }
  queue.finish();
  EXPECT_EQ(numDestroyedCaptures.load(), numTasks);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, inFlightBoundIsRespected) {
  // A single thread, so that at most one task runs at a time, and a bound of
  // two tasks in flight.
  net::thread_pool pool{1};
  Latch latch;
  std::atomic<size_t> numStartedTasks = 0;
  TaskQueueOnExecutor queue{pool.get_executor(), 2, "inFlightBound"};

  // The first two tasks fill the queue. The first one blocks the only thread
  // of the pool.
  queue.push([&latch, &numStartedTasks]() {
    ++numStartedTasks;
    latch.wait();
  });
  queue.push([&numStartedTasks]() { ++numStartedTasks; });
  ASSERT_TRUE(waitUntil(
      [&numStartedTasks]() { return numStartedTasks.load() == 1u; }, timeout))
      << "The first task was not started by the pool";

  // The third `push` has to block, because two tasks are already in flight.
  std::atomic<bool> thirdPushHasReturned = false;
  ad_utility::JThread pusher{[&queue, &thirdPushHasReturned]() {
    queue.push([]() {});
    thirdPushHasReturned = true;
  }};
  std::this_thread::sleep_for(shortTimeout);
  EXPECT_FALSE(thirdPushHasReturned.load());
  EXPECT_EQ(numStartedTasks.load(), 1u);

  // Releasing the latch lets all the tasks and the blocked `push` proceed.
  latch.release();
  pusher.join();
  EXPECT_TRUE(thirdPushHasReturned.load());
  queue.finish();
  EXPECT_EQ(numStartedTasks.load(), 2u);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, submitPropagatesValuesAndExceptions) {
  net::thread_pool pool{2};
  TaskQueueOnExecutor queue{pool.get_executor(), 4, "submit"};

  auto valueFuture = queue.submit([]() { return 42; });
  auto voidFuture = queue.submit([]() {});
  auto throwingFuture =
      queue.submit([]() -> int { throw TestException{"expected"}; });

  ASSERT_TRUE(becomesReady(valueFuture));
  EXPECT_EQ(valueFuture.get(), 42);
  ASSERT_TRUE(becomesReady(voidFuture));
  EXPECT_NO_THROW(voidFuture.get());
  ASSERT_TRUE(becomesReady(throwingFuture));
  EXPECT_THROW(throwingFuture.get(), TestException);
  queue.finish();
}

// Test that a task pushed with `pushAsync` keeps its slot in the queue until
// it calls its `done` callback, also after it has returned.
TEST(TaskQueueOnExecutor, pushAsyncKeepsTheTaskInFlightUntilDone) {
  net::thread_pool pool{2};
  TaskQueueOnExecutor queue{pool.get_executor(), 1, "pushAsync"};

  // The task returns right away, but hands its `done` callback out instead of
  // calling it.
  std::promise<TaskQueueOnExecutor::Done> donePromise;
  auto doneFuture = donePromise.get_future();
  queue.pushAsync([&donePromise](TaskQueueOnExecutor::Done done) {
    donePromise.set_value(std::move(done));
  });
  ASSERT_TRUE(becomesReady(doneFuture));
  auto done = doneFuture.get();

  // The task is still in flight, so the next push (the bound is one) blocks.
  std::atomic<bool> secondPushHasReturned = false;
  ad_utility::JThread pusher{[&queue, &secondPushHasReturned]() {
    queue.push([]() {});
    secondPushHasReturned = true;
  }};
  std::this_thread::sleep_for(shortTimeout);
  EXPECT_FALSE(secondPushHasReturned.load());

  // Calling `done` (from another thread) releases the slot.
  std::move(done)();
  pusher.join();
  EXPECT_TRUE(secondPushHasReturned.load());
  queue.finish();
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, pushFromSeveralThreads) {
  net::thread_pool pool{4};
  std::atomic<size_t> counter = 0;
  constexpr size_t numThreads = 4;
  constexpr size_t numTasksPerThread = 100;
  {
    TaskQueueOnExecutor queue{pool.get_executor(), 3, "concurrentPushes"};
    std::vector<ad_utility::JThread> threads;
    for (size_t i = 0; i < numThreads; ++i) {
      threads.emplace_back([&queue, &counter]() {
        for (size_t j = 0; j < numTasksPerThread; ++j) {
          queue.push([&counter]() { ++counter; });
        }
      });
    }
  }
  EXPECT_EQ(counter.load(), numThreads * numTasksPerThread);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, waitUntilFinished) {
  net::thread_pool pool{2};
  Latch latch;
  TaskQueueOnExecutor queue{pool.get_executor(), 2, "waitUntilFinished"};
  queue.push([&latch]() { latch.wait(); });

  std::atomic<bool> hasWaited = false;
  ad_utility::JThread waiter{[&queue, &hasWaited]() {
    queue.waitUntilFinished();
    hasWaited = true;
  }};
  std::this_thread::sleep_for(shortTimeout);
  EXPECT_FALSE(hasWaited.load());

  latch.release();
  queue.finish();
  waiter.join();
  EXPECT_TRUE(hasWaited.load());
  // `waitUntilFinished` returns immediately once the queue is finished.
  queue.waitUntilFinished();
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, waitUntilAllTasksAreDoneWorksForSeveralBatches) {
  net::thread_pool pool{4};
  std::atomic<size_t> counter = 0;
  constexpr size_t numTasksPerBatch = 20;
  constexpr size_t numBatches = 3;
  TaskQueueOnExecutor queue{pool.get_executor(), 3, "batches"};
  for (size_t batch = 0; batch < numBatches; ++batch) {
    Latch latch;
    // None of the tasks of this batch can complete before the `latch` is
    // released, so a `counter` that has the expected value below proves that
    // `waitUntilAllTasksAreDone` has really waited for all of them.
    ad_utility::JThread releaser{[&latch]() {
      std::this_thread::sleep_for(shortTimeout);
      latch.release();
    }};
    for (size_t i = 0; i < numTasksPerBatch; ++i) {
      queue.push([&counter, &latch]() {
        latch.wait();
        ++counter;
      });
    }
    queue.waitUntilAllTasksAreDone();
    EXPECT_EQ(counter.load(), (batch + 1) * numTasksPerBatch);
  }
  queue.finish();
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, pushAfterFinishIsAContractViolation) {
  net::thread_pool pool{2};
  TaskQueueOnExecutor queue{pool.get_executor(), 2, "pushAfterFinish"};
  queue.push([]() {});
  queue.finish();
  EXPECT_ANY_THROW(queue.push([]() {}));
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, aStrandRunsTheTasksInOrder) {
  // The queue itself doesn't guarantee any ordering, but with a strand as the
  // executor the tasks are run one after the other and in the order in which
  // they were pushed (by a single thread). This is the mode in which the first
  // user of this class (which will be added in a follow-up PR) runs callbacks
  // that have to observe the tasks in their original order.
  net::thread_pool pool{4};
  std::vector<size_t> result;
  constexpr size_t numTasks = 100;
  {
    TaskQueueOnExecutor queue{net::make_strand(pool.get_executor()), 3,
                              "strand"};
    for (size_t i = 0; i < numTasks; ++i) {
      // The `result` needs no synchronization, because the strand guarantees
      // that the tasks don't run concurrently.
      queue.push([&result, i]() { result.push_back(i); });
    }
  }
  std::vector<size_t> expected;
  for (size_t i = 0; i < numTasks; ++i) {
    expected.push_back(i);
  }
  EXPECT_EQ(result, expected);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, aBoundOfOneRunsTheTasksSequentiallyAndInOrder) {
  // With a maximum of one task in flight, the next task is only pushed to the
  // executor after the previous one has completed. The tasks therefore never
  // run concurrently, and they run in the order in which they were pushed by
  // the single pushing thread, even though the underlying executor has
  // several threads.
  net::thread_pool pool{4};
  std::vector<size_t> result;
  std::atomic<size_t> numRunningTasks = 0;
  std::atomic<bool> sawConcurrentTasks = false;
  constexpr size_t numTasks = 100;
  {
    TaskQueueOnExecutor queue{pool.get_executor(), 1, "boundOfOne"};
    for (size_t i = 0; i < numTasks; ++i) {
      // The `result` needs no synchronization, because the tasks are ordered
      // by the queue (the completion of a task happens before the push of the
      // next one, which happens before the execution of that next task).
      queue.push([&result, &numRunningTasks, &sawConcurrentTasks, i]() {
        if (++numRunningTasks > 1) {
          sawConcurrentTasks = true;
        }
        result.push_back(i);
        --numRunningTasks;
      });
    }
  }
  std::vector<size_t> expected;
  for (size_t i = 0; i < numTasks; ++i) {
    expected.push_back(i);
  }
  EXPECT_EQ(result, expected);
  EXPECT_FALSE(sawConcurrentTasks);
}

// _____________________________________________________________________________
TEST(TaskQueueOnExecutor, aPushThatIsBlockedWhenFinishStartsIsRejected) {
  // A `push` that waits for a free slot while another thread calls `finish()`
  // must not enqueue its task once that slot becomes free, because `finish()`
  // (and hence the destructor) could then return while the task is still
  // pending. It reports the contract violation instead, like a push that is
  // initiated after `finish()`.
  net::thread_pool pool{2};
  Latch latch;
  TaskQueueOnExecutor queue{pool.get_executor(), 1, "blockedPushVsFinish"};
  queue.push([&latch]() { latch.wait(); });
  std::atomic<bool> pushHasThrown = false;
  std::atomic<bool> pushHasReturned = false;
  ad_utility::JThread pusher{[&queue, &pushHasThrown, &pushHasReturned]() {
    try {
      queue.push([]() {});
    } catch (const std::exception&) {
      pushHasThrown = true;
    }
    pushHasReturned = true;
  }};
  // The pusher is now blocked, because the single slot is taken.
  std::this_thread::sleep_for(shortTimeout);
  EXPECT_FALSE(pushHasReturned.load());
  ad_utility::JThread finisher{[&queue]() { queue.finish(); }};
  // `finish()` wakes up the blocked push, which then reports the violation
  // right away. The slot is still taken, so the push cannot have enqueued its
  // task, no matter when the two threads actually started. If the push were
  // not woken up, this `join` would block forever.
  pusher.join();
  EXPECT_TRUE(pushHasThrown.load());
  latch.release();
  finisher.join();
  queue.waitUntilFinished();
}

// Test that the queue can be used from the single thread of the executor
// itself: the blocking functions then run the tasks of the queue instead of
// waiting for a thread that never becomes available.
TEST(TaskQueueOnExecutor, usableFromAThreadOfTheExecutor) {
  net::thread_pool pool{1};
  qlever::Executor executor{pool.get_executor()};
  auto result =
      net::post(executor, net::use_future([executor]() {
                  std::atomic<size_t> numRun = 0;
                  TaskQueueOnExecutor queue{executor, 2, "fromTheExecutor"};
                  // More tasks than the queue keeps in flight, so `push` has to
                  // wait for free slots.
                  for (size_t i = 0; i < 10; ++i) {
                    queue.push([&numRun]() { ++numRun; });
                  }
                  queue.waitUntilAllTasksAreDone();
                  EXPECT_EQ(numRun.load(), 10u);
                  auto submitted = queue.submit([]() { return 5; });
                  queue.finish();
                  queue.waitUntilFinished();
                  return numRun.load() + submitted.get();
                }));
  ASSERT_TRUE(becomesReady(result));
  EXPECT_EQ(result.get(), 15u);
  pool.join();
}
