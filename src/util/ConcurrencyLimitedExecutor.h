// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_CONCURRENCYLIMITEDEXECUTOR_H
#define QLEVER_SRC_UTIL_CONCURRENCYLIMITEDEXECUTOR_H

#include <cstddef>
#include <optional>
#include <utility>

#include "backports/asio.h"
#include "util/Exception.h"
#include "util/Executor.h"

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include <absl/cleanup/cleanup.h>
#include <absl/functional/any_invocable.h>

#include <boost/asio/execution.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/prefer.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/require.hpp>
#include <concepts>
#include <deque>
#include <memory>
#include <mutex>
#include <type_traits>

#include "util/Forward.h"
#include "util/HeldSlot.h"
#include "util/Synchronized.h"
#endif

namespace ad_utility {

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
namespace detail {
// The properties that `ql::any_io_executor` supports for the respective
// operation.
template <typename Property>
concept QueryableProperty =
    boost::asio::can_query_v<const ql::any_io_executor&, Property>;
template <typename Property>
concept RequirableProperty =
    boost::asio::can_require_v<const ql::any_io_executor&, Property>;
template <typename Property>
concept PreferableProperty =
    boost::asio::can_prefer_v<const ql::any_io_executor&, Property>;

// The requirements of Boost.Asio on a function object that is passed to an
// executor (see `boost::asio::execution::is_executor_of`). In particular, it is
// invoked as an lvalue.
template <typename Function>
concept ExecutableFunction =
    std::invocable<std::decay_t<Function>&> &&
    std::constructible_from<std::decay_t<Function>, Function> &&
    std::move_constructible<std::decay_t<Function>>;
}  // namespace detail

// An executor that runs its function objects on an underlying executor, but
// never more than `maxConcurrency` of them at the same time. The others wait
// (in FIFO order) for a running one to complete. Copies share the same limit.
//
// NOTE: Function objects are never run inline. If one throws, the exception
// propagates out of the underlying executor, but its slot is still released.
//
// NOTE: A function object that waits for other work via the functions from
// `util/WaitOnExecutor.h` doesn't count towards the limit while its thread runs
// other function objects, see `State::pollOne`.
//
// This doesn't exist in the reduced C++17 build, see
// `makeConcurrencyLimitedExecutor` below.
class ConcurrencyLimitedExecutor {
 private:
  using Task = absl::AnyInvocable<void()>;

  // The state that is shared between the copies of an executor.
  class State : public std::enable_shared_from_this<State> {
   private:
    // A `Task` that has a slot, and that is posted to the underlying executor.
    // The slot is released after the task was run.
    class TaskWithSlot {
     private:
      std::shared_ptr<State> state_;
      Task task_;

     public:
      TaskWithSlot(std::shared_ptr<State> state, Task task)
          : state_{std::move(state)}, task_{std::move(task)} {}
      TaskWithSlot(TaskWithSlot&&) noexcept = default;
      TaskWithSlot& operator=(TaskWithSlot&&) = delete;
      // If the task was not run, then the execution context is shutting down.
      ~TaskWithSlot() {
        if (state_ != nullptr) {
          state_->discardQueue();
        }
      }
      void operator()() {
        auto state = std::move(state_);
        absl::Cleanup releaseSlot{[&state]() { state->releaseSlot(); }};
        state->run(std::move(task_));
      }
    };

    struct Queue {
      size_t numFreeSlots_;
      // The tasks that wait for a slot. If there are any, then all the slots
      // are occupied.
      std::deque<Task> tasks_;

      // Remove and return the next task, or `std::nullopt` if there is none.
      std::optional<Task> pop() {
        if (tasks_.empty()) {
          return std::nullopt;
        }
        std::optional<Task> task{std::move(tasks_.front())};
        tasks_.pop_front();
        return task;
      }
    };

    qlever::Executor executor_;
    Synchronized<Queue, std::mutex> queue_;

   public:
    State(qlever::Executor executor, size_t maxConcurrency)
        : executor_{std::move(executor)}, queue_{Queue{maxConcurrency, {}}} {
      AD_CONTRACT_CHECK(static_cast<bool>(executor_));
      AD_CONTRACT_CHECK(maxConcurrency > 0);
    }

    const qlever::Executor& executor() const { return executor_; }

    // Run the `task` on the underlying executor as soon as a slot is free.
    void submit(Task task) {
      bool hasSlot = queue_.withWriteLock([&task](Queue& queue) {
        if (queue.numFreeSlots_ == 0) {
          queue.tasks_.push_back(std::move(task));
          return false;
        }
        --queue.numFreeSlots_;
        return true;
      });
      if (hasSlot) {
        post(std::move(task));
      }
    }

    // Run at most one ready handler of the underlying executor or, if there is
    // none, the next task that waits for a slot, and return the number of
    // handlers that were run. The latter is only possible if the calling thread
    // runs a task of this executor, which then lends its slot to the other
    // task (see `HeldSlot`). In particular, the limit is never exceeded.
    size_t pollOne() {
      if (executor_.poll_one() > 0) {
        return 1;
      }
      HeldSlot* slot = nullptr;
      HeldSlot::forEachLendable(this, [&slot](HeldSlot& s) { slot = &s; });
      if (slot == nullptr) {
        return 0;
      }
      auto task = queue_.wlock()->pop();
      if (!task.has_value()) {
        return 0;
      }
      slot->setLent(true);
      absl::Cleanup giveBack{[slot]() { slot->setLent(false); }};
      run(std::move(task).value());
      return 1;
    }

   private:
    // Run the `task`, for which the caller has to provide a slot. The `task` is
    // destroyed before this function returns.
    void run(Task task) {
      HeldSlot slot{this};
      task();
    }

    // Post the `task`, which has a slot, to the underlying executor.
    void post(Task task) {
      boost::asio::post(executor_,
                        TaskWithSlot{shared_from_this(), std::move(task)});
    }

    // Pass a slot on to the next task, if there is one.
    void releaseSlot() {
      auto next = queue_.withWriteLock([](Queue& queue) {
        auto task = queue.pop();
        if (!task.has_value()) {
          ++queue.numFreeSlots_;
        }
        return task;
      });
      if (next.has_value()) {
        post(std::move(next).value());
      }
    }

    // Release a slot and destroy all the tasks that wait for one, which will
    // never be run. This is required because they might hold a copy of this
    // executor, which otherwise would be a reference cycle.
    void discardQueue() {
      // NOTE: The tasks are destroyed after the lock has been released, because
      // their destructors might use this executor.
      auto tasks = queue_.withWriteLock([](Queue& queue) {
        ++queue.numFreeSlots_;
        return std::exchange(queue.tasks_, {});
      });
    }
  };

  // The underlying executor, with the properties of this executor.
  qlever::Executor executor_;
  std::shared_ptr<State> state_;

  ConcurrencyLimitedExecutor(qlever::Executor executor,
                             std::shared_ptr<State> state)
      : executor_{std::move(executor)}, state_{std::move(state)} {}

 public:
  // The `executor` must not be empty and `maxConcurrency` has to be at least
  // one.
  ConcurrencyLimitedExecutor(qlever::Executor executor, size_t maxConcurrency)
      : executor_{executor},
        state_{std::make_shared<State>(std::move(executor), maxConcurrency)} {}

  bool operator==(const ConcurrencyLimitedExecutor&) const = default;

  // All properties are forwarded to the underlying executor.
  template <detail::QueryableProperty Property>
  decltype(auto) query(const Property& property) const {
    return boost::asio::query(executor_, property);
  }

  template <detail::RequirableProperty Property>
  ConcurrencyLimitedExecutor require(const Property& property) const {
    return {boost::asio::require(executor_, property), state_};
  }

  template <detail::PreferableProperty Property>
  ConcurrencyLimitedExecutor prefer(const Property& property) const {
    return {boost::asio::prefer(executor_, property), state_};
  }

  // Run `function` on the underlying executor as soon as a slot is free.
  template <detail::ExecutableFunction Function>
  void execute(Function&& function) const {
    state_->submit(Task{AD_FWD(function)});
  }

  // Return the poller of the shared `State` (see `State::pollOne`), which makes
  // this a pollable executor (see `qlever::GetContextPoller`).
  qlever::ContextPoller poller() const {
    return {state_.get(),
            [](void* state) { return static_cast<State*>(state)->pollOne(); },
            [](void* state) {
              return static_cast<State*>(state)
                  ->executor()
                  .running_in_this_thread();
            }};
  }
};
#endif

// Return an executor that runs at most `maxConcurrency` function objects on
// `executor` at the same time.
//
// NOTE: In the reduced C++17 build, the `executor` is returned unchanged (only
// its contract checks are performed), so the limit is not enforced there.
inline qlever::Executor makeConcurrencyLimitedExecutor(
    qlever::Executor executor, size_t maxConcurrency) {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  return ConcurrencyLimitedExecutor{std::move(executor), maxConcurrency};
#else
  AD_CONTRACT_CHECK(static_cast<bool>(executor));
  AD_CONTRACT_CHECK(maxConcurrency > 0);
  return executor;
#endif
}

// Same as above, but a `maxConcurrency` of `std::nullopt` means "no limit", in
// which case the `executor` is returned unchanged. This is the form in which
// the runtime parameters that throttle the index rebuild are expressed (see
// `getRuntimeParameterAsOptional`).
inline qlever::Executor makeConcurrencyLimitedExecutor(
    qlever::Executor executor, std::optional<size_t> maxConcurrency) {
  if (!maxConcurrency.has_value()) {
    return executor;
  }
  return makeConcurrencyLimitedExecutor(std::move(executor),
                                        maxConcurrency.value());
}

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_CONCURRENCYLIMITEDEXECUTOR_H
