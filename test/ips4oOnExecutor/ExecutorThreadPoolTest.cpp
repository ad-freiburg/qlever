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
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include "../util/TestException.h"
#include "backports/algorithm.h"
#include "util/ips4oOnExecutor/ExecutorThreadPool.h"

using ad_utility::ips4oOnExecutor::ExecutorThreadPool;
using namespace std::chrono_literals;

namespace {
// A timeout for joining the team that is long enough for an idle executor, so
// that the tests are not flaky.
constexpr auto longTimeout = std::chrono::microseconds{10s};

// Call `operator()` of the `threadPool` with `numThreads` and return the ids
// of the threads that the function was called with, sorted. The function
// waits at a barrier of the `sync`, which only returns if all the threads run
// at the same time.
std::vector<int> idsOfCall(ExecutorThreadPool& threadPool, int numThreads) {
  std::mutex mutex;
  std::vector<int> ids;
  threadPool(
      [&](int id, int numThreadsOfCall) {
        EXPECT_EQ(numThreadsOfCall,
                  std::min(numThreads, threadPool.numThreads()));
        threadPool.sync().barrier();
        std::lock_guard lock{mutex};
        ids.push_back(id);
      },
      numThreads);
  ql::ranges::sort(ids);
  return ids;
}
}  // namespace

// Test that on an idle executor, the team has all the requested threads, which
// run the calls at the same time.
TEST(ExecutorThreadPool, idleExecutor) {
  using ::testing::ElementsAre;
  boost::asio::thread_pool pool{4};
  {
    ExecutorThreadPool threadPool{pool.get_executor(), 4, longTimeout};
    EXPECT_EQ(threadPool.numThreads(), 4);
    EXPECT_THAT(idsOfCall(threadPool, 4), ElementsAre(0, 1, 2, 3));
    // A call with fewer threads, and the team is reused for several calls.
    EXPECT_THAT(idsOfCall(threadPool, 2), ElementsAre(0, 1));
    EXPECT_THAT(idsOfCall(threadPool, 1), ElementsAre(0));
    EXPECT_THAT(idsOfCall(threadPool, 100), ElementsAre(0, 1, 2, 3));
  }
  // A team of one thread posts nothing.
  ExecutorThreadPool single{pool.get_executor(), 1, longTimeout};
  EXPECT_EQ(single.numThreads(), 1);
  EXPECT_THAT(idsOfCall(single, 4), ElementsAre(0));
  EXPECT_THROW(ExecutorThreadPool(pool.get_executor(), 0),
               ad_utility::Exception);
  pool.join();
}

// Test that if the threads of the executor are busy, the team is formed from
// the ones that are available within the timeout, and the helpers that start
// later (here after the destruction of the `ExecutorThreadPool`) return.
TEST(ExecutorThreadPool, busyExecutor) {
  using ::testing::ElementsAre;
  boost::asio::thread_pool pool{3};
  std::promise<void> release;
  std::shared_future<void> released = release.get_future().share();
  std::atomic<int> numBlocked = 0;
  // Block two of the three threads of the executor.
  for (int i = 0; i < 2; ++i) {
    boost::asio::post(pool, [released, &numBlocked]() {
      ++numBlocked;
      released.wait();
    });
  }
  while (numBlocked.load() < 2) {
    std::this_thread::yield();
  }
  {
    ExecutorThreadPool threadPool{pool.get_executor(), 4, 200ms};
    EXPECT_EQ(threadPool.numThreads(), 2);
    EXPECT_THAT(idsOfCall(threadPool, 4), ElementsAre(0, 1));
  }
  release.set_value();
  pool.join();
}

// Test that a pool that is created on a thread of the executor, whose only
// thread is hence busy, runs serially instead of deadlocking.
TEST(ExecutorThreadPool, onAThreadOfTheExecutor) {
  using ::testing::ElementsAre;
  boost::asio::thread_pool pool{1};
  auto ids = boost::asio::post(
      pool.get_executor(), boost::asio::use_future([&pool]() {
        ExecutorThreadPool threadPool{pool.get_executor(), 4, 10ms};
        EXPECT_EQ(threadPool.numThreads(), 1);
        return idsOfCall(threadPool, 4);
      }));
  EXPECT_THAT(ids.get(), ElementsAre(0));
  pool.join();
}

// Test that an exception of the function on any of the threads is rethrown by
// `operator()` once all the threads are done, and that the team stays usable.
TEST(ExecutorThreadPool, exceptions) {
  using ::testing::ElementsAre;
  boost::asio::thread_pool pool{4};
  // NOTE: The team has to be released before the executor can be joined.
  auto threadPool =
      std::make_unique<ExecutorThreadPool>(pool.get_executor(), 4, longTimeout);
  ASSERT_EQ(threadPool->numThreads(), 4);
  for (int throwingId : {0, 1, 3}) {
    std::atomic<int> numCalls = 0;
    EXPECT_THROW((*threadPool)(
                     [throwingId, &numCalls](int id, int) {
                       ++numCalls;
                       if (id == throwingId) {
                         throw TestException{"from the function"};
                       }
                     },
                     4),
                 TestException);
    EXPECT_EQ(numCalls.load(), 4);
  }
  EXPECT_THAT(idsOfCall(*threadPool, 4), ElementsAre(0, 1, 2, 3));
  // With a single thread, the function is called directly.
  EXPECT_THROW(
      (*threadPool)([](int, int) { throw TestException{"single"}; }, 1),
      TestException);
  threadPool.reset();
  pool.join();
}
