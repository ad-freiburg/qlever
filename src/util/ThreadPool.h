// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_THREADPOOL_H
#define QLEVER_SRC_UTIL_THREADPOOL_H

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/version.hpp>
#include <chrono>
#include <cstddef>
#include <exception>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "backports/concepts.h"
#include "util/Forward.h"
#include "util/HeldSlot.h"
#include "util/Log.h"
#include "util/NoCopyNoMove.h"
#include "util/PollableExecutor.h"
#include "util/ThreadName.h"
#include "util/jthread.h"

namespace qlever {

template <typename Inner>
class ThreadPoolExecutor;

// A thread pool with a similar interface as `boost::asio::thread_pool`, the
// handlers of which may wait for other handlers of the same pool (via the
// functions from `util/WaitOnExecutor.h`). Its executors are therefore pollable
// and can be used as a `qlever::PollableExecutor`.
//
// It consists of a `boost::asio::io_context` and the threads that run it. Asio
// supports a call to `io_context::poll_one()` from inside a handler, but two of
// its optimizations keep the operations that a handler has started in a place
// where such a nested call doesn't (correctly) find them until that handler has
// returned. Waiting for such an operation would then deadlock. We disable both
// of them:
//
// 1. The single-threaded mode of the `io_context`, which is used if its
//    concurrency hint is one. We always pass a larger hint.
// 2. The special treatment of continuations (which `boost::asio::defer` and the
//    strands of asio request via the property `relationship.continuation`).
//    The executors of this class don't support that property, and asio then
//    treats continuations like all other operations.
//
// NOTE: A pool with zero threads is allowed. Its handlers only run in the
// threads that call `poll_one()` on one of its executors.
class ThreadPool : public ad_utility::NoCopyNoMove {
 public:
  using executor_type =
      ThreadPoolExecutor<boost::asio::io_context::executor_type>;

 private:
  template <typename Inner>
  friend class ThreadPoolExecutor;

  // The pool whose handlers the current thread runs (if any), and an RAII type
  // to set it temporarily.
  static inline thread_local ThreadPool* current_ = nullptr;
  struct SetCurrent : public ad_utility::NoCopyNoMove {
    ThreadPool* previous_;
    explicit SetCurrent(ThreadPool* pool)
        : previous_{std::exchange(current_, pool)} {}
    ~SetCurrent() { current_ = previous_; }
  };

  // The number of calls to `runOnFreshStack` from a thread of this pool, and
  // the time before which no further warning about them is logged.
  using Clock = std::chrono::steady_clock;
  std::atomic<size_t> numFreshStacks_ = 0;
  std::atomic<Clock::time_point> nextFreshStackWarning_ =
      Clock::time_point::min();
  std::chrono::milliseconds freshStackWarningInterval_;
  // See the constructor.
  std::string name_;

  boost::asio::io_context ioContext_;
  // Keeps the threads running while there is nothing to do.
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
      workGuard_{ioContext_.get_executor()};
  std::vector<ad_utility::JThread> threads_;

 public:
  // The threads are named `<name>-0`, `<name>-1`, etc., so that the threads of
  // different pools can be told apart (e.g. in a profiler). The `name` should
  // be short, because it is truncated if the names of the threads would
  // otherwise be longer than `ad_utility::maxThreadNameLength`. For the
  // `freshStackWarningInterval` see `runOnFreshStack`.
  explicit ThreadPool(size_t numThreads, std::string name = "qlever-pool",
                      std::chrono::milliseconds freshStackWarningInterval =
                          std::chrono::minutes{1})
      : freshStackWarningInterval_{freshStackWarningInterval},
        name_{std::move(name)},
        // The concurrency hint must not be one, even if there is only one
        // thread, see point 1 of the comment at the top of this class.
        ioContext_{static_cast<int>(std::max<size_t>(2, numThreads))} {
    try {
      threads_.reserve(numThreads);
      for (size_t i = 0; i < numThreads; ++i) {
        threads_.emplace_back([this, i]() {
          ad_utility::setNameOfCurrentThread(
              ad_utility::makeThreadName(name_, absl::StrCat("-", i)));
          SetCurrent setCurrent{this};
          ioContext_.run();
        });
      }
    } catch (...) {
      // Without this, the destructor of the `threads_` would wait forever.
      stop();
      throw;
    }
  }

  // Unlike for a `boost::asio::thread_pool`, the handlers that have not been
  // started yet are not discarded, but run by the threads of the pool before
  // the destructor returns (see `join()`). Discarding them would be unsafe: a
  // running handler might wait for one of them (see `util/WaitOnExecutor.h`),
  // and could then never continue, because asio only destroys the discarded
  // handlers (which would e.g. break the promise of a waited-for `std::future`)
  // after all threads have finished. For the same reason, there is no public
  // `stop()`.
  ~ThreadPool() { join(); }

  executor_type get_executor();

  // Wait until there is no more work and all the threads have finished. The
  // pool can't be used anymore afterwards.
  void join() {
    workGuard_.reset();
    // The destructor of a `JThread` joins it.
    threads_.clear();
  }

  // Run the `function` in a new thread and wait until it is done. If it throws,
  // rethrow the exception. The new thread acts on behalf of the calling thread:
  // it counts as a thread of the same pool, and can lend the same slots (see
  // `HeldSlot`). As the calling thread is blocked in the meantime, the number
  // of threads that are actually running doesn't change. The name of the new
  // thread is `<name>-stack`, where `<name>` is the name of the pool (or
  // `fresh` if the calling thread doesn't belong to a pool).
  //
  // The only purpose of the new thread is its empty stack. This is NOT the
  // typical way to wait for work on a pool, but an expensive fallback for the
  // corner case that a thread has so many nested blocking waits on its stack
  // (see `util/WaitOnExecutor.h`) that the stack might overflow. This requires
  // many handlers that block (e.g. on a `std::future`) instead of waiting
  // asynchronously, which should be the exception in the handlers of a pool. We
  // therefore log a warning, but at most once per `freshStackWarningInterval`
  // (see the constructor) and pool.
  template <typename Function>
  static void runOnFreshStack(const Function& function) {
    if (current_ != nullptr) {
      current_->countFreshStack();
    }
    std::exception_ptr exception;
    ad_utility::JThread{[&function, &exception, pool = current_,
                         slots = ad_utility::HeldSlot::innermost()]() {
      ad_utility::setNameOfCurrentThread(ad_utility::makeThreadName(
          pool == nullptr ? "fresh" : pool->name_, "-stack"));
      SetCurrent setCurrent{pool};
      ad_utility::HeldSlot::UseSlotsOfBlockedThread useSlots{slots};
      try {
        function();
      } catch (...) {
        exception = std::current_exception();
      }
    }}.join();
    if (exception) {
      std::rethrow_exception(exception);
    }
  }

  // The number of calls to `runOnFreshStack` from a thread of this pool so far.
  size_t numFreshStacks() const { return numFreshStacks_; }

  // The name of the pool, see the constructor.
  const std::string& name() const { return name_; }

 private:
  // Don't start any more handlers. Return without waiting for the handlers that
  // are currently running. This is only used if the constructor fails, see the
  // destructor for why it is not public.
  void stop() { ioContext_.stop(); }

  // See `qlever::PollableExecutor::poll_one`.
  size_t pollOne() {
    SetCurrent setCurrent{this};
    return ioContext_.poll_one();
  }

  // Count a call to `runOnFreshStack`, and log a warning if the last one was
  // long enough ago.
  void countFreshStack() {
    size_t count = ++numFreshStacks_;
    auto now = Clock::now();
    auto next = nextFreshStackWarning_.load();
    // If several threads get here at the same time, only one of them succeeds
    // in updating the time and logs the warning.
    if (now < next || !nextFreshStackWarning_.compare_exchange_strong(
                          next, now + freshStackWarningInterval_)) {
      return;
    }
    AD_LOG_WARN << "A thread of a thread pool had too many nested blocking "
                   "waits for other work on the same pool, so an additional "
                   "thread had to be started to avoid a stack overflow. This "
                   "is expensive and has happened "
                << count
                << " time(s) so far for this pool. Blocking waits inside a "
                   "thread pool should be the exception, consider waiting "
                   "asynchronously instead"
                << std::endl;
  }
};

// The executor of a `ThreadPool`. It forwards everything to the `Inner`
// executor of the `io_context` of the pool, except for the support for
// continuations (see above).
template <typename Inner>
class ThreadPoolExecutor {
 private:
  ThreadPool* pool_;
  Inner inner_;

 public:
  ThreadPoolExecutor(ThreadPool* pool, Inner inner)
      : pool_{pool}, inner_{std::move(inner)} {}

  friend bool operator==(const ThreadPoolExecutor& a,
                         const ThreadPoolExecutor& b) noexcept {
    return a.inner_ == b.inner_;
  }
  friend bool operator!=(const ThreadPoolExecutor& a,
                         const ThreadPoolExecutor& b) noexcept {
    return !(a == b);
  }

  // Make this a pollable executor, see `qlever::isPollableExecutor`.
  ContextPoller poller() const {
    return {
        pool_,
        [](void* pool) { return static_cast<ThreadPool*>(pool)->pollOne(); },
        [](void* pool) { return ThreadPool::current_ == pool; }};
  }

#if BOOST_VERSION >= 107400
  template <typename Function>
  void execute(Function&& function) const {
    inner_.execute(AD_FWD(function));
  }

  CPP_template(typename Property)(
      requires boost::asio::can_query_v<const Inner&, const Property&>)
  decltype(auto) query(const Property& property) const {
    return boost::asio::query(inner_, property);
  }

  // NOTE: `boost::asio::prefer` ignores the properties that are not supported
  // here, in particular `relationship.continuation`.
  CPP_template(typename Property)(
      requires boost::asio::can_require_v<const Inner&, const Property&> &&
      (!std::is_same_v<Property,
                       boost::asio::execution::relationship_t::continuation_t>))
  auto require(const Property& property) const {
    auto inner = boost::asio::require(inner_, property);
    return ThreadPoolExecutor<decltype(inner)>{pool_, std::move(inner)};
  }
#else
  // The interface of executors in older versions of Boost.
  auto& context() const noexcept { return inner_.context(); }
  void on_work_started() const noexcept { inner_.on_work_started(); }
  void on_work_finished() const noexcept { inner_.on_work_finished(); }
  template <typename Function, typename Allocator>
  void dispatch(Function&& function, const Allocator& allocator) const {
    inner_.dispatch(AD_FWD(function), allocator);
  }
  template <typename Function, typename Allocator>
  void post(Function&& function, const Allocator& allocator) const {
    inner_.post(AD_FWD(function), allocator);
  }
  // NOTE: This deliberately calls `post`, see the comment at `ThreadPool`.
  template <typename Function, typename Allocator>
  void defer(Function&& function, const Allocator& allocator) const {
    inner_.post(AD_FWD(function), allocator);
  }
#endif
};

// _____________________________________________________________________________
inline ThreadPool::executor_type ThreadPool::get_executor() {
  return {this, ioContext_.get_executor()};
}

}  // namespace qlever

#endif  // QLEVER_SRC_UTIL_THREADPOOL_H
