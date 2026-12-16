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

#include <absl/cleanup/cleanup.h>

#include <chrono>
#include <cstddef>
#include <future>
#include <utility>

#include "util/ExceptionHandling.h"
#include "util/Forward.h"
#include "util/PollableExecutor.h"
#include "util/ThreadPool.h"

// Helpers for a thread that has to block until some work on a
// `qlever::PollableExecutor` is done. If the waiting thread is itself one of
// the threads of that executor, it doesn't simply block (which would occupy the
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
// stack of the waiting thread. To not overflow that stack, even if many queued
// handlers all wait, a thread in which `detail::maxPollingNestingDepth` waits
// are already nested performs the next wait in a new thread, which can then
// again nest that many waits. So one new thread is needed for every
// `maxPollingNestingDepth` nested waits, and not for each wait beyond the first
// `maxPollingNestingDepth` ones.
//
// There is one unlikely scenario in which more threads are started: the new
// thread only exists for a single wait. So if a handler that runs exactly at
// the maximal depth of its thread waits several times in a row (e.g. for 100
// futures in a loop), then each of these sequential waits starts a new thread,
// unless the work it waits for is already done. The same holds if many handlers
// run one after the other at exactly that depth, and each of them waits. This
// costs time, but is still correct, and at most one of these threads exists at
// a time. We accept this, because the whole mechanism is an expensive fallback
// for a rare corner case. If it ever becomes a problem, then it is visible:
// each new thread is counted by `qlever::ThreadPool::numFreshStacks`, and the
// count is part of the warning that `qlever::ThreadPool::runOnFreshStack` logs.
//
// NOTE: A wait on a `boost::asio::strand` (or any other executor that runs
// its handlers one at a time) still deadlocks if it is called from a handler
// of that same strand and waits for another handler of that strand: polling
// runs the handlers of the underlying execution context, but the strand only
// releases its next handler once the current one has returned. In contrast, a
// task of an executor that limits its concurrency and supports `HeldSlot`s (see
// the clients of `ad_utility::FairScheduler`) may wait for other tasks of the
// same executor, even if the limit is reached, because it lends them its slot
// while it waits. For this, the `executor` that is passed to the functions
// below has to be the limited executor, not the executor below it.
//
// NOTE: A handler that is run while waiting is nested in the waiting handler,
// which can only continue once the nested one is done. So a handler must not
// wait for something that another handler will only do after a wait of its own
// (e.g. for the release of a mutex that is held during the wait).
//
// NOTE: An exception that is thrown by a handler that runs while waiting
// terminates the program (the same as if it had been thrown on a thread of a
// `qlever::ThreadPool`), because it is unrelated to the work that the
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

// Return true if the stack of the calling thread has room for another wait.
inline bool canNestAnotherWait() {
  return pollingNestingDepth < maxPollingNestingDepth;
}

// Run at most one ready handler of the `executor` in the calling thread and
// return the number of handlers that were run, see the NOTE on exceptions
// above.
inline size_t pollOneOrTerminate(const qlever::PollableExecutor& executor) {
  size_t numHandlers = 0;
  ++pollingNestingDepth;
  ad_utility::terminateIfThrows(
      [&executor, &numHandlers]() { numHandlers = executor.poll_one(); },
      "A handler that was run while waiting for work on an executor (see "
      "`util/WaitOnExecutor.h`) has thrown an exception");
  --pollingNestingDepth;
  return numHandlers;
}

// Return the time for which a waiting thread may block after a poll that has
// run `numHandlers` handlers: not at all if there was a handler to run (there
// might be more of them), else the `waitOnExecutorPollingInterval`.
inline std::chrono::milliseconds timeoutAfterPolling(size_t numHandlers) {
  return numHandlers > 0 ? std::chrono::milliseconds{0}
                         : waitOnExecutorPollingInterval;
}
}  // namespace detail

// Block until the `future` (a `std::future` or `std::shared_future`) is ready,
// see the comment at the top of this file. The `future` must be valid.
template <typename Future>
void waitForFutureOnExecutor(const qlever::PollableExecutor& executor,
                             const Future& future) {
  if (!executor.running_in_this_thread()) {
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
  auto wait = [&executor, &isReady]() {
    // The first check doesn't block, so if the `future` is already ready, then
    // return immediately without running any handler.
    std::chrono::milliseconds timeout{0};
    while (!isReady(timeout)) {
      // If a handler was run, then it might have been the one we are waiting
      // for, and there might be more of them. So check the `future` and
      // possibly poll again without blocking in between. Otherwise there was
      // nothing to run, so the work we are waiting for either runs in another
      // thread or has not been posted yet. Then block until the `future` is
      // ready, but only for a short time, because new handlers might arrive.
      timeout =
          detail::timeoutAfterPolling(detail::pollOneOrTerminate(executor));
    }
  };
  if (detail::canNestAnotherWait()) {
    wait();
  } else if (!isReady(std::chrono::seconds{0})) {
    qlever::ThreadPool::runOnFreshStack(wait);
  }
}

// Wait for the `future` as in `waitForFutureOnExecutor`, and return its result
// (or rethrow its exception), i.e. `future.get()`.
template <typename Future>
decltype(auto) getFutureOnExecutor(const qlever::PollableExecutor& executor,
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
void waitOnExecutor(const qlever::PollableExecutor& executor, Lock& lock,
                    ConditionVariable& conditionVariable, Predicate predicate) {
  if (!executor.running_in_this_thread()) {
    conditionVariable.wait(lock, predicate);
    return;
  }
  // The `lock` is passed as an argument, because a mutex has to be unlocked by
  // the same thread that has locked it, see below.
  auto wait = [&executor, &conditionVariable, &predicate](Lock& lock) {
    // As in `waitForFutureOnExecutor`, the first check doesn't block, and the
    // later ones only block if there was no handler to run. Note that
    // `wait_for` always checks the `predicate` first.
    std::chrono::milliseconds timeout{0};
    while (!conditionVariable.wait_for(lock, timeout, predicate)) {
      // The handler might need the mutex, so release it while polling. This
      // needs no RAII, because `pollOneOrTerminate` never throws.
      lock.unlock();
      timeout =
          detail::timeoutAfterPolling(detail::pollOneOrTerminate(executor));
      lock.lock();
    }
  };
  if (detail::canNestAnotherWait()) {
    wait(lock);
    return;
  }
  // NOTE: The `predicate` might become false again after the new thread has
  // released its lock and before this thread has locked the mutex again.
  while (!predicate()) {
    lock.unlock();
    // The `lock` has to be locked when this function returns, also if it
    // throws. In contrast to the polling above, `runOnFreshStack` may throw,
    // e.g. if the `predicate` throws or if the new thread can't be started.
    absl::Cleanup lockAgain{[&lock]() { lock.lock(); }};
    qlever::ThreadPool::runOnFreshStack([&lock, &wait]() {
      Lock lockOfNewThread{*lock.mutex()};
      wait(lockOfNewThread);
    });
  }
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_WAITONEXECUTOR_H
