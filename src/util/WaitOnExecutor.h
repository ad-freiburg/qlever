// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_WAITONEXECUTOR_H
#define QLEVER_SRC_UTIL_WAITONEXECUTOR_H

#include <chrono>
#include <cstddef>
#include <future>
#include <utility>

#include "util/ExceptionHandling.h"
#include "util/Executor.h"
#include "util/Forward.h"

// Helpers for a thread that has to block until some work on a
// `qlever::Executor` is done. If the waiting thread is itself one of the
// threads of that executor, it doesn't simply block (which would occupy the
// thread while the work it waits for might need exactly that thread, and
// deadlock in the extreme case of an executor with a single thread), but runs
// other ready handlers of the executor via `poll_one()` until the work is
// done. Otherwise it blocks as usual.
//
// NOTE: The handlers that a waiting thread runs are arbitrary handlers of the
// execution context, possibly long-running ones, and the waiting thread
// returns only after the handler it currently runs is done, even if the work
// it waits for was done earlier. Nested waits are fine (a handler that is run
// while waiting may itself wait in the same way), but each of them adds to the
// stack of the waiting thread. Without a bound, many queued handlers that all
// wait would nest as deep as the queue is long and overflow the stack. A wait
// that is already nested `detail::maxPollingNestingDepth` levels deep therefore
// blocks instead of polling (as all waits did before the polling was
// introduced).
//
// NOTE: A wait on a `boost::asio::strand` (or any other executor that runs
// its handlers one at a time) still deadlocks if it is called from a handler
// of that same strand and waits for another handler of that strand: polling
// runs the handlers of the underlying execution context, but the strand only
// releases its next handler once the current one has returned. Similarly, a
// task of an executor that limits its concurrency (see
// `ad_utility::ConcurrencyLimitedExecutor` or the clients of
// `ad_utility::FairScheduler`) counts towards that limit while it waits.
//
// NOTE: An exception that is thrown by a handler that runs while waiting
// terminates the program (the same as if it had been thrown on a thread of a
// `boost::asio::thread_pool`), because it is unrelated to the work that the
// waiting thread waits for.

namespace ad_utility {

namespace detail {
// The time for which a waiting thread blocks if there was no handler to poll,
// before it polls again. The waiting thread is woken up immediately if the
// work it waits for is done earlier, so this only bounds the delay with which
// it notices new handlers of the executor.
inline constexpr std::chrono::milliseconds waitOnExecutorPollingInterval{1};

// The maximal number of polls of a thread that may be nested in each other, see
// the comment at the top of this file.
inline constexpr size_t maxPollingNestingDepth = 64;

// The number of polls of the calling thread that are currently nested in each
// other (the handler that the outermost one runs may itself poll, etc.).
inline thread_local size_t pollingNestingDepth = 0;

// Return `true` if a thread that has to wait for work on the `executor` should
// poll the `executor` instead of blocking, see the comment at the top of this
// file.
inline bool shouldPollWhileWaiting(const qlever::Executor& executor) {
  return pollingNestingDepth < maxPollingNestingDepth &&
         executor.running_in_this_thread();
}

// Run at most one ready handler of the `executor` in the calling thread and
// return the number of handlers that were run, see the NOTE on exceptions
// above.
inline size_t pollOneOrTerminate(const qlever::Executor& executor) {
  size_t numHandlers = 0;
  ++pollingNestingDepth;
  ad_utility::terminateIfThrows(
      [&executor, &numHandlers]() { numHandlers = executor.poll_one(); },
      "A handler that was run while waiting for work on an executor (see "
      "`util/WaitOnExecutor.h`) has thrown an exception");
  --pollingNestingDepth;
  return numHandlers;
}
}  // namespace detail

// Block until the `future` (a `std::future` or `std::shared_future`) is ready,
// see the comment at the top of this file. The `future` must be valid.
template <typename Future>
void waitForFutureOnExecutor(const qlever::Executor& executor,
                             const Future& future) {
  if (!detail::shouldPollWhileWaiting(executor)) {
    future.wait();
    return;
  }
  auto isReady = [&future](auto timeout) {
    auto status = future.wait_for(timeout);
    if (status == std::future_status::deferred) {
      // A deferred future (from `std::async(std::launch::deferred, ...)`) runs
      // its function in the waiting thread anyway.
      future.wait();
      return true;
    }
    return status == std::future_status::ready;
  };
  while (!isReady(std::chrono::seconds{0})) {
    if (detail::pollOneOrTerminate(executor) == 0 &&
        isReady(detail::waitOnExecutorPollingInterval)) {
      return;
    }
  }
}

// Wait for the `future` as in `waitForFutureOnExecutor`, and return its result
// (or rethrow its exception), i.e. `future.get()`.
template <typename Future>
decltype(auto) getFutureOnExecutor(const qlever::Executor& executor,
                                   Future&& future) {
  waitForFutureOnExecutor(executor, future);
  return AD_FWD(future).get();
}

// Block until `predicate()` holds, like `conditionVariable.wait(lock,
// predicate)`, see the comment at the top of this file. The `lock` (a
// `std::unique_lock` of the mutex that protects the state that the `predicate`
// reads) has to be locked by the calling thread. Like for
// `conditionVariable.wait`, it is temporarily released during the wait (in
// particular while other handlers run), and is locked again when this function
// returns.
template <typename Lock, typename ConditionVariable, typename Predicate>
void waitOnExecutor(const qlever::Executor& executor, Lock& lock,
                    ConditionVariable& conditionVariable, Predicate predicate) {
  if (!detail::shouldPollWhileWaiting(executor)) {
    conditionVariable.wait(lock, predicate);
    return;
  }
  while (!predicate()) {
    lock.unlock();
    size_t numHandlers = detail::pollOneOrTerminate(executor);
    lock.lock();
    if (numHandlers == 0) {
      conditionVariable.wait_for(lock, detail::waitOnExecutorPollingInterval,
                                 predicate);
    }
  }
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_WAITONEXECUTOR_H
