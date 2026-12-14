// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_EXECUTOR_H
#define QLEVER_SRC_UTIL_EXECUTOR_H

#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/system/system_error.hpp>
#include <cstddef>
#include <type_traits>
#include <utility>

#include "backports/asio.h"

namespace qlever {

// The type-erased ability to run the ready handlers of an execution context
// (e.g. a `boost::asio::thread_pool`) in the calling thread, see
// `Executor::poll_one`. The `context_` is a non-owning pointer, which the two
// functions receive as their argument. Like for the asio executors themselves,
// the execution context has to outlive all the pollers that refer to it.
struct ContextPoller {
  void* context_ = nullptr;
  // Run at most one ready handler of the `context` in the calling thread
  // without blocking, and return the number of handlers that were run.
  size_t (*pollOne_)(void* context) = nullptr;
  // Return `true` if the calling thread is one of the threads that run the
  // handlers of the `context`.
  bool (*runningInThisThread_)(void* context) = nullptr;
};

// The customization point that makes an executor type `E` pollable, i.e.
// usable as a `qlever::Executor`: a specialization has a
// `static ContextPoller get(const E&)`. The primary template has no members, so
// all other executor types are rejected by the constructor of
// `qlever::Executor`.
template <typename E, typename = void>
struct GetContextPoller {};

// Executors that provide their poller themselves via a member function
// `poller()`, in particular `qlever::Executor` itself and QLever's own
// executors (e.g. `ad_utility::FairShareExecutor` and
// `ad_utility::ConcurrencyLimitedExecutor`).
template <typename E>
struct GetContextPoller<
    E, std::enable_if_t<std::is_same_v<
           decltype(std::declval<const E&>().poller()), ContextPoller>>> {
  static ContextPoller get(const E& executor) { return executor.poller(); }
};

namespace executorDetail {
// The `ContextPoller` for an execution context of type `Context` that has a
// `get_executor()` whose result has a `running_in_this_thread()`.
// `pollOneImpl(Context&)` runs at most one ready handler of the context.
template <typename Context, size_t (*pollOneImpl)(Context&)>
ContextPoller makeContextPoller(Context& context) {
  return {&context,
          [](void* ctx) { return pollOneImpl(*static_cast<Context*>(ctx)); },
          [](void* ctx) {
            return static_cast<Context*>(ctx)
                ->get_executor()
                .running_in_this_thread();
          }};
}

// Run at most one ready handler of the `scheduler`, which implements both the
// `boost::asio::thread_pool` and the `boost::asio::io_context`, in the calling
// thread.
//
// NOTE: The `scheduler` supports nested calls of `poll_one` from inside a
// handler that it runs, but only partially. A handler that runs on a thread of
// the `scheduler` doesn't hand the operations that it posts to the
// `scheduler` right away, but collects them (in some cases, see below) in a
// private queue of its thread, together with their count of outstanding work,
// both of which reach the `scheduler` only once the handler returns. A nested
// `poll_one` of a `scheduler` with a single thread (in particular a
// `thread_pool` with a single thread) moves the operations of that queue, but
// not their count, so the `scheduler` would count each of them as finished
// without ever having counted it as started. Once its count of outstanding
// work drops to zero, the `scheduler` stops for good (and with it the
// `thread_pool`). A `scheduler` with several threads only collects the
// continuations of the handler (e.g. operations that are passed to
// `boost::asio::defer`), and doesn't move them at all, so the nested
// `poll_one` would never see them. We therefore hand both the private
// operations and their count to the `scheduler` before polling it.
inline size_t pollOneScheduler(boost::asio::detail::scheduler& scheduler) {
  namespace detail = boost::asio::detail;
  // NOTE: This is `scheduler::thread_call_stack`, which is not accessible.
  using ThreadCallStack =
      detail::call_stack<detail::thread_context, detail::thread_info_base>;
  if (auto* outer = static_cast<detail::scheduler_thread_info*>(
          ThreadCallStack::contains(&scheduler))) {
    for (; outer->private_outstanding_work > 0;
         --outer->private_outstanding_work) {
      scheduler.work_started();
    }
    // NOTE: For a `scheduler` with a single thread, this puts the operations
    // back into the private queue, from where the `poll_one` below moves them.
    detail::op_queue<detail::scheduler_operation> operations;
    operations.push(outer->private_op_queue);
    scheduler.post_deferred_completions(operations);
  }
  boost::system::error_code errorCode;
  size_t numHandlers = scheduler.poll_one(errorCode);
  if (errorCode) {
    throw boost::system::system_error{errorCode};
  }
  return numHandlers;
}

// Run at most one ready handler of the `ioContext` in the calling thread, see
// `pollOneScheduler`.
inline size_t pollOneIoContext(boost::asio::io_context& ioContext) {
  static_assert(std::is_same_v<boost::asio::detail::io_context_impl,
                               boost::asio::detail::scheduler>);
  return pollOneScheduler(
      boost::asio::use_service<boost::asio::detail::scheduler>(ioContext));
}

// Run at most one ready handler of the `pool` in the calling thread, see
// `pollOneScheduler`.
//
// NOTE: `boost::asio::thread_pool` has no public `poll_one()`, but it is
// implemented by the same `scheduler` as the `io_context`, which is a service
// of the pool.
inline size_t pollOneThreadPool(boost::asio::thread_pool& pool) {
  return pollOneScheduler(
      boost::asio::use_service<boost::asio::detail::scheduler>(pool));
}

// Return the execution context of an asio executor.
template <typename E>
auto& contextOf(const E& executor) {
#if BOOST_VERSION >= 107400
  return boost::asio::query(executor, boost::asio::execution::context);
#else
  return executor.context();
#endif
}
}  // namespace executorDetail

// The executors of `boost::asio::thread_pool` and `boost::asio::io_context`.
#if BOOST_VERSION >= 107400
template <typename Allocator, auto Bits>
struct GetContextPoller<
    boost::asio::thread_pool::basic_executor_type<Allocator, Bits>> {
  static ContextPoller get(
      const boost::asio::thread_pool::basic_executor_type<Allocator, Bits>&
          executor) {
    return executorDetail::makeContextPoller<
        boost::asio::thread_pool, &executorDetail::pollOneThreadPool>(
        executorDetail::contextOf(executor));
  }
};
template <typename Allocator, auto Bits>
struct GetContextPoller<
    boost::asio::io_context::basic_executor_type<Allocator, Bits>> {
  static ContextPoller get(
      const boost::asio::io_context::basic_executor_type<Allocator, Bits>&
          executor) {
    return executorDetail::makeContextPoller<boost::asio::io_context,
                                             &executorDetail::pollOneIoContext>(
        executorDetail::contextOf(executor));
  }
};
#else
template <>
struct GetContextPoller<boost::asio::thread_pool::executor_type> {
  static ContextPoller get(
      const boost::asio::thread_pool::executor_type& executor) {
    return executorDetail::makeContextPoller<
        boost::asio::thread_pool, &executorDetail::pollOneThreadPool>(
        executorDetail::contextOf(executor));
  }
};
template <>
struct GetContextPoller<boost::asio::io_context::executor_type> {
  static ContextPoller get(
      const boost::asio::io_context::executor_type& executor) {
    return executorDetail::makeContextPoller<boost::asio::io_context,
                                             &executorDetail::pollOneIoContext>(
        executorDetail::contextOf(executor));
  }
};
#endif

// A strand is pollable if its inner executor is. Polling runs the handlers of
// the context of the inner executor (not only those of the strand), and a
// thread runs "in" the strand's context if it runs the inner executor's.
template <typename Inner>
struct GetContextPoller<boost::asio::strand<Inner>,
                        std::void_t<decltype(GetContextPoller<Inner>::get(
                            std::declval<const Inner&>()))>> {
  static ContextPoller get(const boost::asio::strand<Inner>& strand) {
    return GetContextPoller<Inner>::get(strand.get_inner_executor());
  }
};

// `true` if the executor type `E` is pollable, see `GetContextPoller`.
template <typename E, typename = void>
constexpr bool isPollableExecutor = false;
template <typename E>
constexpr bool isPollableExecutor<
    E,
    std::void_t<decltype(GetContextPoller<E>::get(std::declval<const E&>()))>> =
    true;

// The type of the executors on which queries, index scans, and the writing of
// permutations run their parallel work (see for example
// `QueryExecutionContext::executor`, `util/GlobalExecutor.h`, and
// `util/ConcurrencyLimitedExecutor.h`). All the code that passes such an
// executor around uses this type.
//
// It is a `ql::any_io_executor` (and can be used wherever one is expected),
// but it can only be constructed from a pollable executor (see
// `GetContextPoller`), whose two additional abilities it keeps:
//
// - `poll_one()` runs at most one ready handler of the execution context of the
//   executor in the calling thread, and returns the number of handlers that
//   were run (like `boost::asio::io_context::poll_one`).
// - `running_in_this_thread()` returns `true` if the calling thread is one of
//   the threads that run the execution context of the executor.
//
// Together, they let a thread of the executor wait for work that it has itself
// posted to that executor without deadlocking: instead of blocking, it runs
// other handlers until the work is done, see `util/WaitOnExecutor.h`.
//
// NOTE: The properties that are `require`d or `prefer`red don't change the
// execution context, so the results of `require` and `prefer` are pollable
// again. A default-constructed `Executor` is empty, polls nothing, and is
// running in no thread.
class Executor : public ql::any_io_executor {
 private:
  ContextPoller poller_;

  Executor(ql::any_io_executor executor, ContextPoller poller)
      : ql::any_io_executor{std::move(executor)}, poller_{poller} {}

 public:
  Executor() = default;

  // Construct from any pollable executor, see `GetContextPoller`.
  //
  // NOTE: The `std::conjunction` short-circuits, so that the other conditions
  // are not even instantiated for `Executor` itself (they would recursively
  // depend on whether `Executor` is an executor, which is what asio checks when
  // it copies an `Executor`).
  template <typename E, typename = std::enable_if_t<std::conjunction_v<
                            std::negation<std::is_same<E, Executor>>,
                            std::bool_constant<isPollableExecutor<E>>,
                            std::is_constructible<ql::any_io_executor, E>>>>
  Executor(E executor)  // NOLINT(google-explicit-constructor)
      : ql::any_io_executor{executor},
        poller_{GetContextPoller<E>::get(executor)} {}

  // Run at most one ready handler of the execution context in the calling
  // thread without blocking. Return the number of handlers that were run
  // (zero or one). Exceptions that the handler throws are propagated.
  size_t poll_one() const {
    return poller_.pollOne_ == nullptr ? 0 : poller_.pollOne_(poller_.context_);
  }

  // Return `true` if the calling thread runs the handlers of the execution
  // context of this executor.
  bool running_in_this_thread() const {
    return poller_.runningInThisThread_ != nullptr &&
           poller_.runningInThisThread_(poller_.context_);
  }

  // Return the type-erased poller of this executor, which makes
  // `qlever::Executor` itself pollable (see `GetContextPoller`).
  ContextPoller poller() const { return poller_; }

#if BOOST_VERSION >= 107400
  // Like the `require` and `prefer` of `ql::any_io_executor`, but the result
  // is again a `qlever::Executor` for the same execution context.
  template <typename Property,
            typename = std::enable_if_t<boost::asio::can_require_v<
                const ql::any_io_executor&, const Property&>>>
  Executor require(const Property& property) const {
    return {boost::asio::require(base(), property), poller_};
  }

  template <typename Property,
            typename = std::enable_if_t<boost::asio::can_prefer_v<
                const ql::any_io_executor&, const Property&>>>
  Executor prefer(const Property& property) const {
    return {boost::asio::prefer(base(), property), poller_};
  }
#endif

 private:
  const ql::any_io_executor& base() const { return *this; }
};

}  // namespace qlever

#endif  // QLEVER_SRC_UTIL_EXECUTOR_H
