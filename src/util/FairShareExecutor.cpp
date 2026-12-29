// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "util/FairShareExecutor.h"

#include <algorithm>
#include <boost/asio/post.hpp>
#include <exception>
#include <functional>
#include <iterator>
#include <limits>
#include <utility>

#include "backports/algorithm.h"
#include "util/Algorithm.h"
#include "util/ConcurrencyLimitedExecutor.h"

namespace ad_utility {

namespace {
// The outcome of `runAndDestroy`: the run time of the task that it was not yet
// charged for (see `HeldSlot::takeUnchargedSeconds`), and the exception that it
// threw (or `nullptr`).
struct TaskOutcome {
  double unchargedSeconds_;
  std::exception_ptr exception_;
};

// Run the `task` of the `client` of the `scheduler` and destroy it. Return its
// uncharged run time and the exception that it threw (if any).
//
// NOTE: This must not be called while the state of the scheduler is locked,
// because the task (and also its destructor) may submit further tasks.
TaskOutcome runAndDestroy(const FairScheduler* scheduler,
                          FairScheduler::Client& client,
                          FairScheduler::Task task) {
  HeldSlot slot{scheduler, &client};
  std::exception_ptr exception;
  try {
    std::invoke(std::move(task));
  } catch (...) {
    exception = std::current_exception();
  }
  // Destroy the task explicitly, so that its destruction is also measured.
  task = FairScheduler::Task{};
  return {slot.takeUnchargedSeconds(), std::move(exception)};
}
}  // namespace

// _____________________________________________________________________________
FairScheduler::FairScheduler(qlever::ContextPoller underlyingPoller,
                             ql::any_io_executor executor, size_t numSlots)
    : executor_{std::move(executor)},
      underlyingPoller_{underlyingPoller},
      numSlots_{numSlots} {
  AD_CONTRACT_CHECK(static_cast<bool>(executor_));
  AD_CONTRACT_CHECK(numSlots_ > 0);
}

// _____________________________________________________________________________
std::shared_ptr<FairScheduler::Client> FairScheduler::makeClient(
    FairShareClass fairShareClass, size_t maxConcurrency) {
  AD_CONTRACT_CHECK(maxConcurrency > 0);
  auto client = std::make_shared<Client>();
  client->class_ = fairShareClass;
  client->maxConcurrency_ = maxConcurrency;
  return client;
}

// _____________________________________________________________________________
void FairScheduler::setShare(FairShareClass fairShareClass, double share) {
  AD_CONTRACT_CHECK(share > 0);
  state_.wlock()->classOf(fairShareClass).share_ = share;
}

// _____________________________________________________________________________
void FairScheduler::submit(const std::shared_ptr<Client>& client, Task task) {
  state_.withWriteLock([this, &client, &task](State& state) {
    client->queue_.push_back(std::move(task));
    if (!client->isActive_) {
      auto& cls = state.classOf(client->class_);
      // The client (and maybe its class) becomes active, initially or after
      // it ran out of queued tasks. Suppose the other active clients have
      // already received about 10 seconds each, which is about the virtual
      // time of the most recently dispatched one (the one with the least
      // virtual time is always dispatched next). With its own virtual time of
      // (say) 0, the new client would be preferred to all of them for the
      // next 10 seconds, so it would starve them. Instead, it is treated as if
      // it had already received those 10 seconds: it is at (or near) the
      // front of the queue, but not far ahead of the others. A client whose
      // own virtual time is larger (because it received more before it ran
      // out of work) keeps it. The same holds for the classes, and for any
      // number of clients and classes.
      if (cls.activeClients_.empty()) {
        cls.virtualTime_ =
            std::max(cls.virtualTime_, state.lastDispatchedClassTime_);
      }
      client->virtualTime_ =
          std::max(client->virtualTime_, cls.lastDispatchedClientTime_);
      client->isActive_ = true;
      cls.activeClients_.push_back(client);
    }
    // A new worker is only needed if the task may start right away. Otherwise
    // the client already runs its maximal number of tasks, and the worker that
    // finishes one of them takes the next one.
    if (client->isBelowMaxConcurrency()) {
      postWorkerIfSlotIsFree(state);
    }
  });
}

// _____________________________________________________________________________
auto FairScheduler::ClassState::nextClient()
    -> std::optional<Clients::iterator> {
  // Clients that may start a task come first, ordered by their virtual time.
  auto it = ql::ranges::min_element(activeClients_, {}, [](const auto& client) {
    return std::pair{!client->isBelowMaxConcurrency(), client->virtualTime_};
  });
  if (it == activeClients_.end() || !(*it)->isBelowMaxConcurrency()) {
    return std::nullopt;
  }
  return it;
}

// _____________________________________________________________________________
void FairScheduler::ClassState::deactivate(Clients::iterator it) {
  (*it)->isActive_ = false;
  std::iter_swap(it, std::prev(activeClients_.end()));
  activeClients_.pop_back();
}

// _____________________________________________________________________________
auto FairScheduler::State::nextClassAndClient()
    -> std::optional<ClassAndClient> {
  // Each class with its `nextClient` (computed only once per class).
  struct Candidate {
    ClassState& class_;
    std::optional<ClassState::Clients::iterator> client_;
  };
  auto candidates = ad_utility::transformArray(
      classes_, [](auto& cls) { return Candidate{cls, cls.nextClient()}; });
  // Classes that have a `nextClient` come first, ordered by their virtual time.
  auto& best =
      *ql::ranges::min_element(candidates, {}, [](const Candidate& candidate) {
        return std::pair{!candidate.client_.has_value(),
                         candidate.class_.virtualTime_};
      });
  if (!best.client_.has_value()) {
    return std::nullopt;
  }
  return ClassAndClient{best.class_, best.client_.value()};
}

// _____________________________________________________________________________
void FairScheduler::postWorker() {
  boost::asio::post(executor_,
                    [self = shared_from_this()]() { self->runWorker(); });
}

// _____________________________________________________________________________
void FairScheduler::postWorkerIfSlotIsFree(State& state) {
  if (state.numWorkers_ < numSlots_) {
    ++state.numWorkers_;
    postWorker();
  }
}

// _____________________________________________________________________________
auto FairScheduler::State::popNextTaskOrRetireWorker()
    -> std::optional<ClientAndTask> {
  auto next = popNextTask();
  if (!next.has_value()) {
    // Retiring in the same critical section in which no task was found
    // guarantees that a task that is submitted later starts a new worker.
    --numWorkers_;
  }
  return next;
}

// _____________________________________________________________________________
void FairScheduler::State::chargeSuspendedTasks() {
  HeldSlot::forEach(scheduler_, [this](HeldSlot& slot) {
    chargeRunTime(*static_cast<Client*>(slot.client()),
                  slot.takeUnchargedSeconds());
  });
}

// _____________________________________________________________________________
auto FairScheduler::State::popNextTask() -> std::optional<ClientAndTask> {
  chargeSuspendedTasks();
  auto next = nextClassAndClient();
  if (!next.has_value()) {
    return std::nullopt;
  }
  auto& [cls, clientIt] = next.value();
  auto client = *clientIt;
  Task task = std::move(client->queue_.front());
  client->queue_.pop_front();
  ++client->numRunning_;
  cls.lastDispatchedClientTime_ = client->virtualTime_;
  lastDispatchedClassTime_ = cls.virtualTime_;
  if (client->queue_.empty()) {
    cls.deactivate(clientIt);
  }
  return ClientAndTask{std::move(client), std::move(task)};
}

// _____________________________________________________________________________
void FairScheduler::State::recordFinishedTask(Client& client,
                                              double unchargedSeconds) {
  --client.numRunning_;
  chargeRunTime(client, unchargedSeconds);
}

// _____________________________________________________________________________
void FairScheduler::State::chargeRunTime(Client& client, double seconds) {
  client.virtualTime_ += seconds;
  auto& cls = classOf(client.class_);
  cls.virtualTime_ += seconds / cls.share_;
}

// _____________________________________________________________________________
void FairScheduler::runWorker() {
  auto next = state_.wlock()->popNextTaskOrRetireWorker();
  while (next.has_value()) {
    auto& [client, task] = next.value();
    auto [seconds, exception] = runAndDestroy(this, *client, std::move(task));
    if (exception) {
      // Like a plain thread pool, let the exception propagate out of the
      // thread of the underlying executor. For a `boost::asio::thread_pool`,
      // this calls `std::terminate`, for an `io_context`, the exception is
      // thrown from `run()`. Tasks are therefore expected to handle their own
      // exceptions (e.g. by passing them to a completion handler, as
      // `boost::asio::use_future` and `co_spawn` do). The slot of this worker
      // is handed over to a new one (which retires right away if there is no
      // task).
      state_.wlock()->recordFinishedTask(*client, seconds);
      postWorker();
      std::rethrow_exception(exception);
    }
    // If this worker runs on top of a waiting task, only run this one task and
    // hand the slot of this worker over to a new one (the waiting task can only
    // continue after this worker returns).
    //
    // NOTE: A worker runs on top of a waiting task if the waiting thread has
    // polled the underlying executor (see `pollOne`). Without the hand-over,
    // the waiting task would have to wait until the queue is empty, which might
    // never happen under steady load, even if the work it waits for is long
    // done.
    if (qlever::isRunningInsideWait()) {
      state_.wlock()->recordFinishedTask(*client, seconds);
      postWorker();
      return;
    }
    next = state_.withWriteLock(
        [&client = client, seconds = seconds](State& state) {
          state.recordFinishedTask(*client, seconds);
          return state.popNextTaskOrRetireWorker();
        });
  }
}

// _____________________________________________________________________________
size_t FairScheduler::pollOne() {
  AD_CONTRACT_CHECK(underlyingPoller_.pollOne_ != nullptr,
                    "The underlying executor of the `FairScheduler` is not "
                    "pollable");
  // If the last call of this thread has run a task of this scheduler, first
  // give the handlers of the underlying executor a turn. They may be needed
  // for the work that the calling thread waits for (e.g. an operation of
  // `boost::asio` that was not posted via this scheduler).
  //
  // NOTE: The calls alternate, because under steady load each of the two
  // sources would starve the other one if it always came first. The handlers
  // of the underlying executor include the workers of this scheduler, which
  // choose their tasks without the slots that the calling thread could lend.
  // If they always came first, a waiting task of a client at its limit could
  // only continue after all the queued tasks of the other clients are done.
  static thread_local bool lastCallRanTask = false;
  if (std::exchange(lastCallRanTask, false)) {
    if (size_t numHandlers =
            underlyingPoller_.pollOne_(underlyingPoller_.context_);
        numHandlers > 0) {
      return numHandlers;
    }
  }

  // The tasks of this scheduler that the calling thread currently runs (if any)
  // are suspended while it polls, but `Client::numRunning_` still counts them.
  // We call the next task `B`. If this thread runs a suspended task `A` of the
  // same client, then `A` lends its slot to `B`: while `B` runs, it is counted
  // instead of `A`, so `numRunning_` is the same as before. This is important
  // for two reasons:
  //
  // 1. If `A` was also counted, then `B` couldn't run at all if the client is
  //    at its `maxConcurrency_`. This is a deadlock if `A` waits for `B`. And
  //    if the client is below its maximum, then a single running task would
  //    count twice, so the other threads couldn't make use of the full maximum.
  // 2. If `A` was not counted, but also not replaced by `B`, then another
  //    thread could start a task of the client in the meantime. As soon as `A`
  //    continues, the client would then exceed its maximum. For this reason,
  //    the suspended tasks that don't lend their slot to `B` (e.g. because they
  //    belong to other clients) remain counted.
  HeldSlot* lentSlot = nullptr;
  auto next = state_.withWriteLock([this, &lentSlot](State& state) {
    auto numRunning = [](HeldSlot& slot) -> size_t& {
      return static_cast<Client*>(slot.client())->numRunning_;
    };
    // Choose the next task as if none of the suspended tasks was running. They
    // have to be uncounted before, because `popNextTask` only considers clients
    // that are below their maximum. As the state is locked, no other thread
    // sees these temporary values.
    HeldSlot::forEachLendable(
        this, [&numRunning](HeldSlot& slot) { --numRunning(slot); });
    auto result = state.popNextTask();
    HeldSlot::forEachLendable(
        this, [&numRunning](HeldSlot& slot) { ++numRunning(slot); });
    if (!result.has_value()) {
      return result;
    }
    // `popNextTask` has already counted the new task, so stop counting the
    // suspended task that lends its slot.
    lentSlot = HeldSlot::innermostLendable(this, result.value().first.get());
    if (lentSlot != nullptr) {
      lentSlot->setLent(true);
      --numRunning(*lentSlot);
    }
    return result;
  });
  if (!next.has_value()) {
    // This scheduler has no task that may run, so run a handler of the
    // underlying executor.
    return underlyingPoller_.pollOne_(underlyingPoller_.context_);
  }
  auto& [client, task] = next.value();
  auto [seconds, exception] = runAndDestroy(this, *client, std::move(task));
  lastCallRanTask = true;
  state_.withWriteLock(
      [this, &client = client, seconds = seconds, lentSlot](State& state) {
        state.recordFinishedTask(*client, seconds);
        // Give the slot back to the suspended task, which now counts as running
        // again. This happens in the same critical section in which the task
        // that borrowed the slot stops counting, so no other thread can start a
        // task of the `client` in between.
        if (lentSlot != nullptr) {
          lentSlot->setLent(false);
          ++client->numRunning_;
        }
        // The task ran without a worker, so the workers may all have retired
        // while its client was at its maximal concurrency. If the client has
        // more tasks queued, make sure that a worker runs them.
        if (state.nextClassAndClient().has_value()) {
          postWorkerIfSlotIsFree(state);
        }
      });
  if (exception) {
    std::rethrow_exception(exception);
  }
  return 1;
}

// _____________________________________________________________________________
qlever::ContextPoller FairScheduler::poller() {
  AD_CONTRACT_CHECK(underlyingPoller_.pollOne_ != nullptr,
                    "The underlying executor of the `FairScheduler` is not "
                    "pollable");
  return {this,
          [](void* scheduler) {
            return static_cast<FairScheduler*>(scheduler)->pollOne();
          },
          [](void* scheduler) {
            const auto& poller =
                static_cast<FairScheduler*>(scheduler)->underlyingPoller_;
            return poller.runningInThisThread_(poller.context_);
          }};
}

// _____________________________________________________________________________
qlever::Executor makeFairShareExecutor(qlever::Executor executor,
                                       size_t numSlots) {
  AD_CONTRACT_CHECK(static_cast<bool>(executor));
  AD_CONTRACT_CHECK(numSlots > 0);
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  auto scheduler =
      std::make_shared<FairScheduler>(std::move(executor), numSlots);
  auto client = FairScheduler::makeClient(FairShareClass::Foreground);
  return FairShareExecutor{std::move(scheduler), std::move(client)};
#else
  return executor;
#endif
}

// _____________________________________________________________________________
qlever::Executor makeFairShareClientExecutor(
    const qlever::Executor& executor, FairShareClass fairShareClass,
    std::optional<size_t> maxConcurrency) {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  if (const auto* fair = executor.target<FairShareExecutor>()) {
    const auto& scheduler = fair->scheduler();
    return FairShareExecutor{
        scheduler,
        FairScheduler::makeClient(
            fairShareClass,
            maxConcurrency.value_or(std::numeric_limits<size_t>::max()))};
  }
#endif
  return makeConcurrencyLimitedExecutor(executor, maxConcurrency);
}

// _____________________________________________________________________________
void setFairShare(const qlever::Executor& executor,
                  FairShareClass fairShareClass, double share) {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  if (const auto* fair = executor.target<FairShareExecutor>()) {
    fair->scheduler()->setShare(fairShareClass, share);
  }
#endif
}

}  // namespace ad_utility

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
static_assert(
    boost::asio::execution::is_executor_v<ad_utility::FairShareExecutor>);
#endif
