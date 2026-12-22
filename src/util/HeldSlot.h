// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_HELDSLOT_H
#define QLEVER_SRC_UTIL_HELDSLOT_H

#include <type_traits>
#include <utility>

#include "backports/concepts.h"
#include "util/NoCopyNoMove.h"
#include "util/Timer.h"

namespace ad_utility {

// An executor that limits the number of its tasks that run at the same time
// creates a `HeldSlot` on the stack for the duration of each task. It records
// that the current thread runs a task that occupies one of the slots of that
// executor. This makes it possible that tasks wait for each other without a
// deadlock, even if the limit is reached.
//
// Example: The executor `E` has a limit of one, and the thread `T` runs the
// task `A` of `E`.
//
// 1. `A` occupies the only slot of `E`, so there is a `HeldSlot` for `E` on the
//    stack of `T`.
// 2. `A` posts the task `B` to `E`, and waits for it via the functions from
//    `util/WaitOnExecutor.h`. `B` has to be queued, because there is no free
//    slot. If `T` simply blocked now, this would be a deadlock: `A` waits for
//    `B`, and `B` waits for the slot of `A`.
// 3. Instead, `T` asks `E` for something to run. `E` finds the `HeldSlot` of
//    `A` on the stack of `T` and concludes that `A` is currently suspended. So
//    `T` can run `B` right away, on top of `A`, and still only one task of `E`
//    is actually running. We say that `A` *lends* its slot to `B`.
// 4. While `B` runs, the slot of `A` is marked as lent, and `B` has a
//    `HeldSlot` of its own. If `B` now waits for a task `C`, then `C` can run
//    in the slot of `B`, but not also in that of `A`, which is already in use.
// 5. When `B` is done, `A` gets its slot back, and continues.
//
// A thread that has no `HeldSlot` for `E` on its stack (e.g. because it runs a
// task of another executor) can't run `B` in step 3, because `A` might actually
// be running at the same time in another thread.
//
// Some executors don't have a single limit, but one for each of their clients
// (see `FairScheduler`). A `HeldSlot` then also stores the client the task of
// which occupies the slot. For example, if `A` belongs to the client `X`, then
// it can lend its slot to other tasks of `X`, but this doesn't help the tasks
// of a client `Y` that has reached its own limit.
//
// An executor is identified by its address. That address must therefore stay
// the same while any of its slots exist, so the executor must not be movable
// (derive it from `NoCopyNoMove`, the constructor of `HeldSlot` checks this).
// It must also outlive all of its slots, so that no other executor can get the
// same address in the meantime. For example, each task of a `FairScheduler`
// runs in a worker that keeps the scheduler alive.
class HeldSlot : public NoCopyNoMove {
 private:
  // The innermost slot that is held by the current thread. The slots form a
  // linked list, from the innermost to the outermost task (from `B` to `A` in
  // the example above).
  static inline thread_local HeldSlot* innermost_ = nullptr;

  // The executor to which the slot belongs. It is only used to identify the
  // slot.
  const void* executor_;
  // The client to which the slot belongs, or `nullptr` if the executor has no
  // clients. Its type is only known to the executor, which also uses this
  // pointer to access the client (see `FairScheduler::pollOne`). The client has
  // to outlive the slot.
  void* client_;
  // While this is `true`, the task that occupies this slot is suspended, and
  // another task (further inside on the same stack) runs in its place (step 4
  // of the example above). The slot then can't be lent a second time.
  bool isLent_ = false;
  // The time for which the task of this slot has been running so far. The timer
  // is paused while another task (possibly of another executor) runs on top of
  // this one, so the time of each task is only measured once.
  Timer ownTime_{Timer::Started};
  // The part of the `ownTime_` that was already returned by
  // `takeUnchargedSeconds`.
  Timer::Duration chargedTime_ = Timer::Duration::zero();
  // The next slot of the linked list, i.e. the slot of the task on top of which
  // the task of this slot runs, or `nullptr` if this is the outermost one. It
  // may belong to another executor.
  HeldSlot* outer_;

 public:
  // The `executor` is passed as a typed pointer, so that it can be checked
  // that its address is stable (see the class comment).
  CPP_template(typename Executor)(requires(!std::is_void_v<Executor>))
  explicit HeldSlot(const Executor* executor, void* client = nullptr)
      : executor_{static_cast<const void*>(executor)},
        client_{client},
        outer_{std::exchange(innermost_, this)} {
    static_assert(!std::is_move_constructible_v<Executor> &&
                      !std::is_move_assignable_v<Executor>,
                  "An executor that uses `HeldSlot`s is identified by its "
                  "address, so it must not be movable (see `HeldSlot`)");
    if (outer_ != nullptr) {
      outer_->ownTime_.stop();
    }
  }
  ~HeldSlot() {
    innermost_ = outer_;
    if (outer_ != nullptr) {
      outer_->ownTime_.cont();
    }
  }

  void* client() const { return client_; }

  // Mark the slot as lent to another task (step 4 of the example above), or as
  // given back (step 5).
  void setLent(bool isLent) { isLent_ = isLent; }

  // Return the run time of the task of this slot (without the tasks that ran on
  // top of it) since the last call to this function, or since the start of the
  // task for the first call. This makes it possible to charge a task for its
  // run time before it is done, and without charging anything twice.
  double takeUnchargedSeconds() {
    auto ownTime = ownTime_.value();
    return Timer::toSeconds(ownTime - std::exchange(chargedTime_, ownTime));
  }

  // Return the innermost slot of the `client` of the `executor` that is held by
  // the current thread and that is not lent, or `nullptr` if there is none.
  static HeldSlot* innermostLendable(const void* executor, const void* client) {
    for (auto* slot = innermost_; slot != nullptr; slot = slot->outer_) {
      if (slot->isLendable(executor) && slot->client_ == client) {
        return slot;
      }
    }
    return nullptr;
  }

  // Call `function(HeldSlot&)` for each slot of the `executor` that is held by
  // the current thread and that is not lent, starting with the innermost one.
  template <typename Function>
  static void forEachLendable(const void* executor, const Function& function) {
    for (auto* slot = innermost_; slot != nullptr; slot = slot->outer_) {
      if (slot->isLendable(executor)) {
        function(*slot);
      }
    }
  }

  // Like `forEachLendable`, but also include the slots that are lent.
  template <typename Function>
  static void forEach(const void* executor, const Function& function) {
    for (auto* slot = innermost_; slot != nullptr; slot = slot->outer_) {
      if (slot->executor_ == executor) {
        function(*slot);
      }
    }
  }

  // Return the innermost slot that is held by the current thread, or `nullptr`
  // if there is none.
  static HeldSlot* innermost() { return innermost_; }

  // While an object of this class exists, the current thread can lend the slots
  // of another thread, which must be blocked during that time.
  //
  // Example: The thread `T` from the example above has so many nested tasks on
  // its stack that it starts a helper thread `H` to run the next one, and
  // blocks until `H` is done (see `ThreadPool::runOnFreshStack`). `H` has no
  // slots of its own, so it couldn't run `B`. But as `T` is blocked, `A` is
  // still suspended, so `H` may use its slot. For this, `T` passes its
  // `innermost()` slot to `H`, which then creates an object of this class.
  class UseSlotsOfBlockedThread : public NoCopyNoMove {
   private:
    HeldSlot* previous_;

   public:
    explicit UseSlotsOfBlockedThread(HeldSlot* innermostOfBlockedThread)
        : previous_{std::exchange(innermost_, innermostOfBlockedThread)} {}
    ~UseSlotsOfBlockedThread() { innermost_ = previous_; }
  };

 private:
  // Return true if this slot belongs to the `executor` and is not lent.
  bool isLendable(const void* executor) const {
    return executor_ == executor && !isLent_;
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_HELDSLOT_H
