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

#include <utility>

namespace ad_utility {

// An executor that limits the number of its tasks that run at the same time
// creates a `HeldSlot` on the stack for the duration of each task. It records
// that the current thread runs a task that occupies one of the slots of the
// executor.
//
// If such a task waits for other work, its thread polls for other tasks in the
// meantime (see `util/WaitOnExecutor.h`). While it runs such a nested task, all
// the outer tasks on its stack are suspended, so the executor may run the
// nested task in the slot of one of them (the outer task lends its slot)
// without exceeding its limit. Without this, the tasks of an executor would
// deadlock if they occupied all its slots while they wait for tasks that don't
// have a slot yet.
class HeldSlot {
 private:
  // The innermost slot that is held by the current thread. The slots form a
  // linked list, from the innermost to the outermost task.
  static inline thread_local HeldSlot* innermost_ = nullptr;

  // Identify the executor, and optionally the part of it that has the limit.
  const void* owner_;
  void* client_;
  bool isLent_ = false;
  HeldSlot* outer_;

 public:
  explicit HeldSlot(const void* owner, void* client = nullptr)
      : owner_{owner},
        client_{client},
        outer_{std::exchange(innermost_, this)} {}
  ~HeldSlot() { innermost_ = outer_; }
  HeldSlot(const HeldSlot&) = delete;
  HeldSlot& operator=(const HeldSlot&) = delete;

  void* client() const { return client_; }

  // Mark the slot as lent or as given back. A slot can only be lent once at a
  // time.
  void setLent(bool isLent) { isLent_ = isLent; }

  // Call `function(HeldSlot&)` for each slot of the `owner` that is held by the
  // current thread and that is not lent, starting with the innermost one.
  template <typename Function>
  static void forEachLendable(const void* owner, const Function& function) {
    for (auto* slot = innermost_; slot != nullptr; slot = slot->outer_) {
      if (slot->owner_ == owner && !slot->isLent_) {
        function(*slot);
      }
    }
  }

  // Let the current thread act on behalf of another thread, which holds the
  // slots `innermost` (obtained via `innermost()`), and which is blocked until
  // this object is destroyed.
  class Adopt {
   private:
    HeldSlot* previous_;

   public:
    explicit Adopt(HeldSlot* innermost)
        : previous_{std::exchange(innermost_, innermost)} {}
    ~Adopt() { innermost_ = previous_; }
    Adopt(const Adopt&) = delete;
    Adopt& operator=(const Adopt&) = delete;
  };
  static HeldSlot* innermost() { return innermost_; }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_HELDSLOT_H
