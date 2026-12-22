// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_POLLABLEEXECUTOR_H
#define QLEVER_SRC_UTIL_POLLABLEEXECUTOR_H

#include <boost/asio/strand.hpp>
#include <cstddef>
#include <type_traits>
#include <utility>

#include "backports/asio.h"
#include "backports/concepts.h"
#include "backports/keywords.h"

namespace qlever {

// The type-erased ability to run the ready handlers of an execution context
// (e.g. a `qlever::ThreadPool`) in the calling thread, see
// `PollableExecutor::poll_one`. The `context_` is a non-owning pointer, which
// the two functions receive as their argument. Like for the asio executors
// themselves, the execution context has to outlive all the pollers that refer
// to it.
struct ContextPoller {
  void* context_ = nullptr;
  // Run at most one ready handler of the `context` in the calling thread
  // without blocking, and return the number of handlers that were run.
  size_t (*pollOne_)(void* context) = nullptr;
  // Return `true` if the calling thread is one of the threads that run the
  // handlers of the `context`.
  bool (*runningInThisThread_)(void* context) = nullptr;
};

namespace detail {
// The number of polls of the calling thread that are currently nested in each
// other (the handler that the outermost one runs may itself poll, etc.). Only
// the polls of a waiting thread are counted (see `util/WaitOnExecutor.h`).
inline thread_local size_t pollingNestingDepth = 0;
}  // namespace detail

// Return true if the calling thread runs on top of a handler that waits (see
// `util/WaitOnExecutor.h`). That handler only continues after the calling
// thread returns, so code that runs a long sequence of work (e.g. a worker that
// processes a queue) should then return early.
inline bool isRunningInsideWait() { return detail::pollingNestingDepth > 0; }

namespace detail {
// Check whether an executor has a member function `poller()` that returns a
// `ContextPoller`.
template <typename E>
CPP_requires(HasPoller, requires(const E& executor)(
                            executor.poller(),
                            concepts::requires_<ql::concepts::same_as<
                                decltype(executor.poller()), ContextPoller>>));

template <typename E>
constexpr bool isPollableExecutorImpl = CPP_requires_ref(HasPoller, E);

// A strand is pollable if its inner executor is.
template <typename Inner>
constexpr bool isPollableExecutorImpl<boost::asio::strand<Inner>> =
    isPollableExecutorImpl<Inner>;
}  // namespace detail

// An executor type `E` is pollable, i.e. usable as a
// `qlever::PollableExecutor`, if it provides its poller via a member function
// `ContextPoller poller() const`, or if it is a strand of a pollable executor.
// The former holds for `qlever::PollableExecutor` itself and for QLever's own
// executors (those of `qlever::ThreadPool` and
// `ad_utility::FairShareExecutor`).
//
// NOTE: The executors of `boost::asio::thread_pool` and
// `boost::asio::io_context` are deliberately not pollable. The former has no
// public function for polling, and both of them don't fully support polling
// from inside a handler. Use a `qlever::ThreadPool` instead, which explains the
// details.
template <typename E>
CPP_concept isPollableExecutor = detail::isPollableExecutorImpl<E>;

// Return the poller of the pollable `executor`.
CPP_template(typename E)(requires isPollableExecutor<E>)
ContextPoller getContextPoller(const E& executor) {
  if constexpr (CPP_requires_ref(detail::HasPoller, E)) {
    return executor.poller();
  } else {
    // Polling a strand runs the handlers of the context of the inner executor
    // (not only those of the strand), and a thread runs "in" the strand's
    // context if it runs the inner executor's.
    return getContextPoller(executor.get_inner_executor());
  }
}

// Return the poller of the `executor` if its type is pollable, or an empty
// poller (without functions) otherwise.
template <typename E>
ContextPoller getContextPollerIfPollable([[maybe_unused]] const E& executor) {
  if constexpr (isPollableExecutor<E>) {
    return getContextPoller(executor);
  } else {
    return {};
  }
}

// A type-erased executor the threads of which can wait for other work on the
// same executor.
//
// NOTE 1: This is currently not used outside of its tests. The general executor
// type `qlever::Executor` (see `util/Executor.h`) is still an alias for
// `ql::any_io_executor`, but is supposed to become an alias for this class.
//
// It is a `ql::any_io_executor` (and can be used wherever one is expected),
// but it can only be constructed from a pollable executor (see
// `isPollableExecutor`), whose two additional abilities it keeps:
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
// NOTE 2: The properties that are `require`d or `prefer`red don't change the
// execution context, so the results of `require` and `prefer` are pollable
// again. A default-constructed `PollableExecutor` is empty, polls nothing, and
// is running in no thread.
class PollableExecutor : public ql::any_io_executor {
 private:
  ContextPoller poller_;

 public:
  PollableExecutor() = default;

  // Construct from any pollable executor, see `isPollableExecutor`.
  //
  // NOTE: The `std::conjunction` short-circuits (also in C++17 mode, where a
  // plain `&&` doesn't), so that the last condition is not even instantiated
  // for `PollableExecutor` itself (it would recursively depend on whether
  // `PollableExecutor` is an executor, which is what asio checks when it copies
  // a `PollableExecutor`).
  CPP_template(typename E)(
              requires std::conjunction_v<
                  std::negation<std::is_same<E, PollableExecutor>>,
                  std::bool_constant<isPollableExecutor<E>>,
                  std::is_constructible<ql::any_io_executor, E>>)
  QL_EXPLICIT(false)
  PollableExecutor(E executor)
      : ql::any_io_executor{executor}, poller_{getContextPoller(executor)} {}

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
  // `qlever::PollableExecutor` itself pollable (see `isPollableExecutor`).
  ContextPoller poller() const { return poller_; }

#if BOOST_VERSION >= 107400
  // Like the `require` and `prefer` of `ql::any_io_executor`, but the result
  // is again a `qlever::PollableExecutor` for the same execution context.
  CPP_template(typename Property)(
      requires boost::asio::can_require_v<const ql::any_io_executor&,
                                          const Property&>)
  PollableExecutor require(const Property& property) const {
    return {boost::asio::require(base(), property), poller_};
  }

  CPP_template(typename Property)(
      requires boost::asio::can_prefer_v<const ql::any_io_executor&,
                                         const Property&>)
  PollableExecutor prefer(const Property& property) const {
    return {boost::asio::prefer(base(), property), poller_};
  }
#endif

 private:
  PollableExecutor(ql::any_io_executor executor, ContextPoller poller)
      : ql::any_io_executor{std::move(executor)}, poller_{poller} {}

  const ql::any_io_executor& base() const { return *this; }
};

}  // namespace qlever

#endif  // QLEVER_SRC_UTIL_POLLABLEEXECUTOR_H
