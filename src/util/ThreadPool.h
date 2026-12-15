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

#include <algorithm>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/version.hpp>
#include <cstddef>
#include <type_traits>
#include <utility>
#include <vector>

#include "util/Executor.h"
#include "util/Forward.h"
#include "util/HeldSlot.h"
#include "util/jthread.h"

namespace qlever {

template <typename Inner>
class ThreadPoolExecutor;

// A thread pool with the same interface as `boost::asio::thread_pool`, the
// handlers of which may wait for other handlers of the same pool (via the
// functions from `util/WaitOnExecutor.h`). Its executors are therefore pollable
// and can be used as a `qlever::Executor`.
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
class ThreadPool {
 public:
  using executor_type =
      ThreadPoolExecutor<boost::asio::io_context::executor_type>;

 private:
  template <typename Inner>
  friend class ThreadPoolExecutor;

  // The pool whose handlers the current thread runs (if any), and an RAII type
  // to set it temporarily.
  static inline thread_local const ThreadPool* current_ = nullptr;
  struct SetCurrent {
    const ThreadPool* previous_;
    explicit SetCurrent(const ThreadPool* pool)
        : previous_{std::exchange(current_, pool)} {}
    ~SetCurrent() { current_ = previous_; }
    SetCurrent(const SetCurrent&) = delete;
    SetCurrent& operator=(const SetCurrent&) = delete;
  };

  boost::asio::io_context ioContext_;
  // Keeps the threads running while there is nothing to do.
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
      workGuard_{ioContext_.get_executor()};
  std::vector<ad_utility::JThread> threads_;

 public:
  explicit ThreadPool(size_t numThreads)
      : ioContext_{static_cast<int>(std::max<size_t>(2, numThreads))} {
    try {
      threads_.reserve(numThreads);
      for (size_t i = 0; i < numThreads; ++i) {
        threads_.emplace_back([this]() {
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

  // Like for a `boost::asio::thread_pool`, the handlers that have not been
  // started yet are discarded. Call `join()` before to wait for them.
  ~ThreadPool() {
    stop();
    join();
  }

  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;

  executor_type get_executor();

  // Don't start any more handlers. Return without waiting for the handlers that
  // are currently running.
  void stop() { ioContext_.stop(); }

  // Wait until there is no more work and all the threads have finished.
  void join() {
    workGuard_.reset();
    for (auto& thread : threads_) {
      if (thread.joinable()) {
        thread.join();
      }
    }
  }

  // Run the `function` in a new thread, which counts as a thread of the same
  // pool as the calling thread and can lend the same slots (see `HeldSlot`),
  // and wait until it is done. This gives the
  // `function` a fresh stack, and doesn't change the number of threads that are
  // actually running. The `function` must not throw.
  template <typename Function>
  static void runOnFreshStack(const Function& function) {
    ad_utility::JThread{[&function, pool = current_,
                         slots = ad_utility::HeldSlot::innermost()]() {
      SetCurrent setCurrent{pool};
      ad_utility::HeldSlot::Adopt adopt{slots};
      function();
    }}.join();
  }

 private:
  // See `qlever::Executor::poll_one`.
  size_t pollOne() {
    SetCurrent setCurrent{this};
    return ioContext_.poll_one();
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

  // Make this a pollable executor, see `qlever::GetContextPoller`.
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

  template <typename Property,
            typename = std::enable_if_t<
                boost::asio::can_query_v<const Inner&, const Property&>>>
  decltype(auto) query(const Property& property) const {
    return boost::asio::query(inner_, property);
  }

  // NOTE: `boost::asio::prefer` ignores the properties that are not supported
  // here, in particular `relationship.continuation`.
  template <typename Property,
            typename = std::enable_if_t<
                boost::asio::can_require_v<const Inner&, const Property&> &&
                !std::is_same_v<Property, boost::asio::execution::
                                              relationship_t::continuation_t>>>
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
