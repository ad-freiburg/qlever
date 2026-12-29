// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_FAIRSHAREEXECUTOR_H
#define QLEVER_SRC_UTIL_FAIRSHAREEXECUTOR_H

#include <absl/functional/any_invocable.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#include "backports/asio.h"
#include "util/EnumSize.h"
#include "util/Exception.h"
#include "util/Executor.h"
#include "util/HeldSlot.h"
#include "util/NoCopyNoMove.h"
#include "util/PollableExecutor.h"
#include "util/Synchronized.h"

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
#include <boost/asio/execution.hpp>
#include <boost/asio/prefer.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/require.hpp>
#include <concepts>
#include <type_traits>

#include "util/Forward.h"
#endif

namespace ad_utility {

// The classes of a `FairScheduler`, see there. In QLever, the queries are in
// the `Foreground` class, and a runtime index rebuild in the `Background`
// class.
//
// NOTE: The scheduler works for any number of classes, which have to be
// numbered `0, 1, ...` (see `FairScheduler::State::classes_`).
enum class FairShareClass { Foreground = 0, Background = 1 };
QLEVER_ENUM_SIZE(FairShareClass, 2);

// A scheduler that runs the tasks of several clients on the threads of an
// underlying executor (typically a `boost::asio::thread_pool`).
//
// - A client is a source of tasks, for example a single query (see
//   `makeClient`). It may have a limit on the number of its tasks that run at
//   the same time.
// - Each client belongs to one of the classes of `FairShareClass`, which are
//   fixed. Each class has a share (see `setShare`).
//
// At most `numSlots` tasks run at the same time (one per thread of the
// underlying executor), so the executor's own FIFO queue never holds more than
// the tasks that are about to run. Whenever a slot becomes free, the next task
// is chosen on two levels (stride scheduling on the measured run time of the
// tasks):
//
// 1. Between the classes: under contention, each class gets the threads in
//    proportion to its share. The next task is taken from the class with the
//    least run time received so far, divided by its share.
// 2. Between the clients of that class: they get the threads equally. The next
//    task is taken from the client with the least run time received so far.
//
// A class or client without queued tasks (or that already runs its maximal
// number of tasks) is skipped and leaves its threads to the others. So a single
// client gets all the threads (up to its limit) if it is the only one with
// work, the scheduler is work-conserving.
//
// This replaces the plain FIFO order of the pool, in which a client that posts
// many tasks (for example the read-ahead of many concurrent index scans) delays
// the tasks of all other clients (for example a running index rebuild).
//
// NOTE: Tasks must not block on other tasks of the same scheduler, just like
// they must not block on other tasks of a plain thread pool. This doesn't
// apply to schedulers with a pollable underlying executor (e.g. that of a
// `qlever::ThreadPool`): their tasks may wait for other tasks via the helpers
// in `util/WaitOnExecutor.h`, which run other tasks in the meantime (see
// `pollOne`).
//
// The scheduler is identified by its address in the `HeldSlot`s of its tasks,
// so it can neither be copied nor moved.
class FairScheduler : public std::enable_shared_from_this<FairScheduler>,
                      public NoCopyNoMove {
 public:
  using Task = absl::AnyInvocable<void() &&>;

  struct Client;

 private:
  // The scheduling state of one `FairShareClass`.
  struct ClassState {
    // The share of this class (any positive number, relative to the shares of
    // the other classes).
    double share_ = 1.0;
    // The virtual time of the class: its received run time divided by its
    // share.
    double virtualTime_ = 0;
    // The clients of the class that currently have queued tasks.
    using Clients = std::vector<std::shared_ptr<Client>>;
    Clients activeClients_;
    // The virtual time of the client of this class whose task was most
    // recently dispatched, i.e. taken from its queue by a worker, which then
    // runs it right away (see `popNextTaskOrRetireWorker`). Used to place
    // clients that become active (see `submit`).
    double lastDispatchedClientTime_ = 0;

    // Return the client of this class whose task runs next: among the active
    // clients that run fewer tasks than their `maxConcurrency_`, the one with
    // the least virtual time. Return `std::nullopt` if there is no such client.
    //
    // NOTE: This is a linear search over the active clients (about the number
    // of concurrent queries), which is cheap compared to the tasks as long as
    // there are not many hundreds of them.
    std::optional<Clients::iterator> nextClient();

    // Remove the client at `it` from the active ones. The client must have no
    // queued tasks.
    void deactivate(Clients::iterator it);
  };

 public:
  // A source of tasks (e.g. a single query), see `makeClient`.
  struct Client {
    FairShareClass class_;
    // The maximal number of tasks of this client that may run at the same
    // time.
    size_t maxConcurrency_ = std::numeric_limits<size_t>::max();
    // The members below are only accessed while the `state_` of the scheduler
    // is locked.
    // The tasks that wait to be run.
    std::deque<Task> queue_;
    // The number of tasks that currently run. A task that waits for other work
    // still counts, unless it has lent its slot to another task of this client
    // (see `pollOne`).
    size_t numRunning_ = 0;
    // The run time (in seconds) that the tasks of this client received, plus
    // the time it is moved forward when it becomes active again (see
    // `submit`). Like the virtual time in stride scheduling, only the
    // differences between the clients of a class matter.
    //
    // NOTE: The run time of a task is the wall-clock time for which it
    // occupied a slot, so a task that blocks (e.g. on I/O) is charged for
    // that time, too. The only exception are the other tasks that its thread
    // runs while the task waits (see `pollOne`), which are charged to their own
    // clients. The run time is charged when the task is done, and additionally
    // each time that its thread chooses another task to run while the task
    // waits (see `State::chargeSuspendedTasks`).
    double virtualTime_ = 0;
    // True if the client is in the `activeClients_` of its class.
    bool isActive_ = false;

    // Return true if the client runs fewer tasks than its `maxConcurrency_`, so
    // that it may start another one (if it has one queued).
    bool isBelowMaxConcurrency() const { return numRunning_ < maxConcurrency_; }
  };

 private:
  using ClientAndTask = std::pair<std::shared_ptr<Client>, Task>;

  // The mutable state of the scheduler, which is protected by a single mutex.
  struct State {
    // The scheduler to which this state belongs. It identifies the `HeldSlot`s
    // of the scheduler's tasks.
    const FairScheduler* scheduler_;
    // The number of workers that are posted to or running on the underlying
    // executor. Each of them occupies one of the `numSlots_` slots.
    size_t numWorkers_ = 0;
    // The state of each `FairShareClass`, indexed by its value.
    std::array<ClassState, qlever::enumSize<FairShareClass>> classes_;
    // The virtual time of the class whose task was most recently dispatched
    // (see `ClassState::lastDispatchedClientTime_`). Used to place classes that
    // become active (see `submit`).
    double lastDispatchedClassTime_ = 0;

    explicit State(const FairScheduler* scheduler) : scheduler_{scheduler} {}

    ClassState& classOf(FairShareClass fairShareClass) {
      return classes_[static_cast<size_t>(fairShareClass)];
    }

    // A class and one of its active clients.
    struct ClassAndClient {
      ClassState& class_;
      ClassState::Clients::iterator client_;
    };

    // Return the class with the least virtual time among those that have a
    // `nextClient`, together with that client, or `std::nullopt` if no client
    // has a queued task and runs fewer tasks than its `maxConcurrency_`.
    std::optional<ClassAndClient> nextClassAndClient();

    // Charge the tasks of the `scheduler_` that the calling thread currently
    // runs for their run time so far. These tasks are suspended, because the
    // thread is about to run another task on top of them (see
    // `FairScheduler::pollOne`), and they are only done after that task.
    // Without this, a task that has already run for a long time before it waits
    // would look as if it hadn't run at all, so its client would be preferred
    // for too long.
    void chargeSuspendedTasks();

    // Pop the next task to run (of the client from `nextClassAndClient`), and
    // account it as running. Return `std::nullopt` if there is none. This first
    // calls `chargeSuspendedTasks`, so that the choice is based on the actual
    // run times.
    std::optional<ClientAndTask> popNextTask();

    // Pop the next task to run for the calling worker, see `popNextTask`. If
    // there is none, retire the worker (which then has to return without
    // running another task), and return `std::nullopt`.
    std::optional<ClientAndTask> popNextTaskOrRetireWorker();

    // Charge the `client` and its class for `seconds` of run time.
    void chargeRunTime(Client& client, double seconds);

    // Account that a task of the `client` has finished, and charge it for the
    // `unchargedSeconds`, i.e. the part of its run time that was not already
    // charged by `chargeSuspendedTasks`.
    void recordFinishedTask(Client& client, double unchargedSeconds);
  };

  ql::any_io_executor executor_;
  // The poller of the `executor_`, or empty if it is not pollable.
  qlever::ContextPoller underlyingPoller_;
  size_t numSlots_;
  ad_utility::Synchronized<State, std::mutex> state_{this};

 public:
  // The `executor` can be of any type that is convertible to
  // `ql::any_io_executor`. If it is pollable (see
  // `qlever::isPollableExecutor`), then this scheduler is also pollable (see
  // `pollOne`).
  //
  // NOTE: A `ql::any_io_executor` is never pollable, no matter which executor
  // it stores.
  template <typename E>
  FairScheduler(E executor, size_t numSlots)
      : FairScheduler{qlever::getContextPollerIfPollable(executor),
                      ql::any_io_executor{executor}, numSlots} {}

  const ql::any_io_executor& underlyingExecutor() const { return executor_; }

  // Create a new client of the given class, which may run at most
  // `maxConcurrency` tasks at the same time (by default without a limit). The
  // client must only be used with a single scheduler.
  static std::shared_ptr<Client> makeClient(
      FairShareClass fairShareClass,
      size_t maxConcurrency = std::numeric_limits<size_t>::max());

  // Set the share of a class (must be positive).
  void setShare(FairShareClass fairShareClass, double share);

  // Queue `task` for `client` and make sure that a worker will run it.
  void submit(const std::shared_ptr<Client>& client, Task task);

  // Run at most one ready handler in the calling thread without blocking, and
  // return the number of handlers that were run. This is the next task of this
  // scheduler that may run, or a ready handler of the underlying executor (see
  // `qlever::PollableExecutor::poll_one`). The latter is run if the scheduler
  // has no such task, and it gets the first turn if the last call of the
  // calling thread has run a task of this scheduler (so that neither of the two
  // can starve the other).
  //
  // A task of this scheduler is also run if all the slots are occupied, because
  // the calling thread is supposed to be a thread of the underlying executor
  // that waits for other work (see `util/WaitOnExecutor.h`), so it lends its
  // slot to the task. The limit of the client of that task (see `makeClient`)
  // is respected, but the tasks that the calling thread currently runs don't
  // count towards it, because they are suspended while this function runs (see
  // `HeldSlot`).
  //
  // NOTE 1: The run time of such a task is only accounted to its own client,
  // and not also to the client of the suspended task that the calling thread
  // runs (if any). That task is charged for the time it has run so far before
  // the next task is chosen, see `State::chargeSuspendedTasks`.
  //
  // NOTE 2: This (and `poller()`) must only be called if the underlying
  // executor is pollable, otherwise an exception is thrown.
  size_t pollOne();

  // Return the `qlever::ContextPoller` that polls this scheduler via
  // `pollOne`, and whose threads are those of the underlying executor. The
  // scheduler has to outlive the poller.
  qlever::ContextPoller poller();

 private:
  // The implementation of the public constructor.
  FairScheduler(qlever::ContextPoller underlyingPoller,
                ql::any_io_executor executor, size_t numSlots);

  // The loop of a worker on a thread of the underlying executor: run tasks as
  // long as there are any that may run, then retire.
  void runWorker();

  // Post a new worker to the underlying executor. The caller has to account
  // for its slot in `State::numWorkers_`.
  void postWorker();

  // If not all of the slots are occupied, occupy one of them and post a new
  // worker for it. The `state` must be that of this scheduler, and be locked.
  void postWorkerIfSlotIsFree(State& state);
};

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
// The constraints of the members of `FairShareExecutor` that make it a
// `boost::asio` executor: the properties that the underlying executor supports
// (e.g. `boost::asio::execution::blocking.never`), and the function objects
// that it can run.
namespace detail::fairShare {
template <typename Property>
concept QueryableProperty =
    boost::asio::can_query_v<const ql::any_io_executor&, Property>;
template <typename Property>
concept RequirableProperty =
    boost::asio::can_require_v<const ql::any_io_executor&, Property>;
template <typename Property>
concept PreferableProperty =
    boost::asio::can_prefer_v<const ql::any_io_executor&, Property>;
template <typename Function>
concept ExecutableFunction =
    std::invocable<std::decay_t<Function>> &&
    std::constructible_from<std::decay_t<Function>, Function> &&
    std::move_constructible<std::decay_t<Function>>;
}  // namespace detail::fairShare

// An executor that runs its function objects as tasks of a single client of a
// `FairScheduler`. Copies belong to the same client. Function objects are
// never run inline.
class FairShareExecutor {
  std::shared_ptr<FairScheduler> scheduler_;
  std::shared_ptr<FairScheduler::Client> client_;
  // The executor of the underlying pool, to which all properties are
  // forwarded.
  ql::any_io_executor executor_;

  FairShareExecutor(std::shared_ptr<FairScheduler> scheduler,
                    std::shared_ptr<FairScheduler::Client> client,
                    ql::any_io_executor executor)
      : scheduler_{std::move(scheduler)},
        client_{std::move(client)},
        executor_{std::move(executor)} {}

 public:
  FairShareExecutor(std::shared_ptr<FairScheduler> scheduler,
                    std::shared_ptr<FairScheduler::Client> client)
      : scheduler_{std::move(scheduler)}, client_{std::move(client)} {
    AD_CONTRACT_CHECK(scheduler_ != nullptr && client_ != nullptr);
    executor_ = scheduler_->underlyingExecutor();
  }

  bool operator==(const FairShareExecutor&) const noexcept = default;

  const std::shared_ptr<FairScheduler>& scheduler() const { return scheduler_; }

  // The interface of a `boost::asio` executor (see
  // `boost::asio::execution::executor`). The properties are those of the
  // underlying executor, and `execute` submits the `function` as a task of
  // the client.
  template <detail::fairShare::QueryableProperty Property>
  decltype(auto) query(const Property& property) const {
    return boost::asio::query(executor_, property);
  }

  template <detail::fairShare::RequirableProperty Property>
  FairShareExecutor require(const Property& property) const {
    return {scheduler_, client_, boost::asio::require(executor_, property)};
  }

  template <detail::fairShare::PreferableProperty Property>
  FairShareExecutor prefer(const Property& property) const {
    return {scheduler_, client_, boost::asio::prefer(executor_, property)};
  }

  template <detail::fairShare::ExecutableFunction Function>
  void execute(Function&& function) const {
    scheduler_->submit(client_, AD_FWD(function));
  }

  // Return the poller of the scheduler (see `FairScheduler::pollOne`), which
  // makes this a pollable executor (see `qlever::isPollableExecutor`).
  //
  // NOTE: Whether the underlying executor of the scheduler is pollable is only
  // known at runtime. If it is not, then this throws an exception, so a
  // `qlever::PollableExecutor` can't be constructed from this executor.
  qlever::ContextPoller poller() const { return scheduler_->poller(); }
};
#endif

// Return an executor that runs its tasks on `executor` via a new
// `FairScheduler` with `numSlots` slots, as the default client of the
// `Foreground` class. Clients of other classes are derived from it via
// `makeFairShareClientExecutor`. In the reduced C++17 build, `executor` is
// returned unchanged.
//
// NOTE: `numSlots` should be the number of threads of `executor`, which can't
// be queried from it. With fewer slots, threads of `executor` stay idle while
// tasks are queued. With more, the surplus workers wait in the FIFO queue of
// `executor`, so the order in which the tasks run is no longer fair.
qlever::Executor makeFairShareExecutor(qlever::Executor executor,
                                       size_t numSlots);

// If `executor` is a `FairShareExecutor`, return an executor for a new client
// of the given class on the same scheduler. Otherwise (for example in tests
// that use a plain thread pool, or in the reduced C++17 build), fall back to
// limiting the concurrency of `executor` (see
// `makeConcurrencyLimitedExecutor`).
qlever::Executor makeFairShareClientExecutor(
    const qlever::Executor& executor, FairShareClass fairShareClass,
    std::optional<size_t> maxConcurrency);

// Set the share of a class on the scheduler of `executor`, if it has one.
void setFairShare(const qlever::Executor& executor,
                  FairShareClass fairShareClass, double share);

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_FAIRSHAREEXECUTOR_H
