// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.
#ifndef QLEVER_SRC_UTIL_IPS4OONEXECUTOR_TBBSHIM_TBB_CONCURRENT_QUEUE_H
#define QLEVER_SRC_UTIL_IPS4OONEXECUTOR_TBBSHIM_TBB_CONCURRENT_QUEUE_H

#include <atomic>
#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>

// The only part of TBB that IPS⁴o uses is `tbb::concurrent_queue`, for the
// queue of jobs from which idle threads steal work. This header replaces
// `<tbb/concurrent_queue.h>` for IPS⁴o (its directory is an include directory
// of the `qlever_ips4o` target only), so that QLever does not depend on TBB,
// whose scheduler and threads it would not use anyway. It has exactly the
// members that IPS⁴o uses.
//
// NOTE: The queue is only used for load balancing between whole subproblems of
// the sort, so it is rarely accessed, and a mutex is good enough. Only
// `empty`, which idle threads call in a loop, is lock-free.
namespace tbb {
template <typename T>
class concurrent_queue {
 private:
  std::mutex mutex_;
  std::deque<T> queue_;
  std::atomic<size_t> size_ = 0;

 public:
  // Append the `value` to the queue.
  void push(T value) {
    std::lock_guard lock{mutex_};
    queue_.push_back(std::move(value));
    size_.store(queue_.size(), std::memory_order_release);
  }

  // If the queue is not empty, move its first element to `result` and return
  // `true`, otherwise return `false`.
  bool try_pop(T& result) {
    std::lock_guard lock{mutex_};
    if (queue_.empty()) {
      return false;
    }
    result = std::move(queue_.front());
    queue_.pop_front();
    size_.store(queue_.size(), std::memory_order_release);
    return true;
  }

  // Return whether the queue is empty. Like the one of TBB, the result may be
  // outdated if other threads modify the queue at the same time.
  bool empty() const { return size_.load(std::memory_order_acquire) == 0; }
};
}  // namespace tbb

#endif  // QLEVER_SRC_UTIL_IPS4OONEXECUTOR_TBBSHIM_TBB_CONCURRENT_QUEUE_H
