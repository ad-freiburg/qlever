// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_IPS4OONEXECUTOR_EXECUTORTHREADPOOL_H
#define QLEVER_SRC_UTIL_IPS4OONEXECUTOR_EXECUTORTHREADPOOL_H

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <boost/asio/post.hpp>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>

#include "util/Exception.h"
#include "util/Executor.h"
#include "util/ips4oOnExecutor/Ips4oHeaders.h"

namespace ad_utility::ips4oOnExecutor {

// The default time that the constructor of `ExecutorThreadPool` waits for the
// threads of the executor to join.
constexpr std::chrono::microseconds DEFAULT_JOIN_TIMEOUT{2000};

// A thread pool for the parallel algorithms of IPS⁴o (`ips4o::parallel::sort`,
// see its `StdThreadPool` for the interface), whose threads are borrowed from
// an executor instead of being spawned.
//
// IPS⁴o needs its threads to run at the same time, because they wait for each
// other at barriers. Tasks that are posted to an executor might not run at the
// same time though (the threads of the executor might be busy, or waiting for
// the calling thread), so waiting for all of them could deadlock. Hence the
// constructor forms a fixed "team" of threads: it posts one helper per
// requested thread (minus the calling thread) and waits for at most a
// `joinTimeout` for them to start. Then it closes the team. The helpers that
// started until then are its members, all the others return as soon as they
// start. The members stay on their threads of the executor (and run the
// functions of all the calls of `operator()`) until the pool is destroyed.
// So the waiting is only ever for threads that are already running, and the
// pool never deadlocks, also not if the executor is busy (then the team is
// just smaller).
class ExecutorThreadPool {
 public:
  // The synchronization of the threads of a call of `operator()`, as required
  // by IPS⁴o.
  using Sync = ips4o::detail::Sync;

 private:
  // The state that the pool shares with its helpers. The helpers own it
  // jointly with the pool, because a helper that never joins the team might
  // only start after the pool has been destroyed.
  struct State {
    // The formation of the team.
    std::mutex mutex_;
    std::condition_variable teamChanged_;
    bool teamClosed_ = false;
    int numJoinedHelpers_ = 0;

    // The number of threads in the team, including the calling thread.
    int numThreads_ = 1;
    Sync sync_{1};
    ips4o::detail::Barrier poolBarrier_{1};

    // The current call of `operator()`, set by the calling thread before the
    // first of the two `poolBarrier_`s of a call (which makes it visible to
    // the helpers).
    std::optional<absl::FunctionRef<void(int, int)>> function_;
    int numThreadsOfCall_ = 1;
    bool done_ = false;

    // The first exception thrown by a helper during the current call.
    std::mutex exceptionMutex_;
    std::exception_ptr exception_;
  };
  std::shared_ptr<State> state_ = std::make_shared<State>();

 public:
  // Form a team of up to `maxNumThreads` threads (including the calling
  // thread) from the threads of the `executor`, see above.
  ExecutorThreadPool(
      const qlever::Executor& executor, int maxNumThreads,
      std::chrono::microseconds joinTimeout = DEFAULT_JOIN_TIMEOUT) {
    AD_CONTRACT_CHECK(maxNumThreads > 0);
    auto helper = [state = state_]() {
      int threadId = 0;
      {
        std::unique_lock lock{state->mutex_};
        if (state->teamClosed_) {
          return;
        }
        threadId = ++state->numJoinedHelpers_;
        state->teamChanged_.notify_all();
        state->teamChanged_.wait(lock,
                                 [&state]() { return state->teamClosed_; });
      }
      runHelper(*state, threadId);
    };
    for (int i = 1; i < maxNumThreads; ++i) {
      boost::asio::post(executor, helper);
    }
    std::unique_lock lock{state_->mutex_};
    state_->teamChanged_.wait_for(lock, joinTimeout, [this, maxNumThreads]() {
      return state_->numJoinedHelpers_ == maxNumThreads - 1;
    });
    state_->teamClosed_ = true;
    state_->numThreads_ = state_->numJoinedHelpers_ + 1;
    state_->poolBarrier_.setNumThreads(state_->numThreads_);
    state_->sync_.setNumThreads(state_->numThreads_);
    lock.unlock();
    state_->teamChanged_.notify_all();
  }

  // Release the threads of the team back to the executor.
  ~ExecutorThreadPool() {
    state_->done_ = true;
    state_->poolBarrier_.barrier();
  }

  ExecutorThreadPool(const ExecutorThreadPool&) = delete;
  ExecutorThreadPool& operator=(const ExecutorThreadPool&) = delete;

  // Call `function(threadId, numThreads)` once for each `threadId` in `[0,
  // numThreads)` at the same time on `numThreads` threads of the team (thread
  // `0` is the calling thread), where `numThreads` is the minimum of the
  // argument and the size of the team. Return when all calls are done. If one
  // of them throws, rethrow the first exception afterwards.
  //
  // NOTE: An exception must not leave a `function` while other threads wait
  // for it at a barrier of the `sync`, as that would deadlock.
  template <typename F>
  void operator()(F&& function,
                  int numThreads = std::numeric_limits<int>::max()) {
    numThreads = std::min(numThreads, state_->numThreads_);
    if (numThreads <= 1) {
      // NOTE: The `sync()` of the previous call might have been for more
      // threads.
      state_->sync_.setNumThreads(1);
      function(0, 1);
      return;
    }
    run(absl::FunctionRef<void(int, int)>{function}, numThreads);
  }

  // The synchronization of the threads of the current call of `operator()`.
  Sync& sync() { return state_->sync_; }

  // The number of threads in the team, including the calling thread.
  int numThreads() const { return state_->numThreads_; }

 private:
  // The implementation of `operator()` for more than one thread.
  void run(absl::FunctionRef<void(int, int)> function, int numThreads) {
    State& state = *state_;
    state.function_ = function;
    state.numThreadsOfCall_ = numThreads;
    state.sync_.setNumThreads(numThreads);
    state.exception_ = nullptr;
    // Start the call on all the threads of the team.
    state.poolBarrier_.barrier();
    std::exception_ptr exception;
    try {
      function(0, numThreads);
    } catch (...) {
      exception = std::current_exception();
    }
    // Wait until the call is done on all the threads of the team.
    state.poolBarrier_.barrier();
    state.function_.reset();
    if (!exception) {
      exception = state.exception_;
    }
    if (exception) {
      std::rethrow_exception(exception);
    }
  }

  // The main loop of the helper with the given `threadId` once it is a member
  // of the team: run the functions of the calls of `operator()` until the pool
  // is destroyed.
  //
  // NOTE: This is `noexcept`, because the other threads would wait forever for
  // a helper that left the loop.
  static void runHelper(State& state, int threadId) noexcept {
    for (;;) {
      state.poolBarrier_.barrier();
      if (state.done_) {
        return;
      }
      if (threadId < state.numThreadsOfCall_) {
        try {
          (*state.function_)(threadId, state.numThreadsOfCall_);
        } catch (...) {
          std::lock_guard lock{state.exceptionMutex_};
          if (!state.exception_) {
            state.exception_ = std::current_exception();
          }
        }
      }
      state.poolBarrier_.barrier();
    }
  }
};

}  // namespace ad_utility::ips4oOnExecutor

#endif  // QLEVER_SRC_UTIL_IPS4OONEXECUTOR_EXECUTORTHREADPOOL_H
