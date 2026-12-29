// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_TEST_UTIL_EXECUTORTESTHELPERS_H
#define QLEVER_TEST_UTIL_EXECUTORTESTHELPERS_H

#include <gtest/gtest.h>

#include <boost/asio/post.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <cstdlib>
#include <future>

#include "util/PollableExecutor.h"
#include "util/ThreadPool.h"

namespace ad_utility::testing {
// Run `function` on the `executor` (typically in a thread of a pool with very
// few threads), wait for it in the calling thread, and return its result.
//
// NOTE: A deadlock (which is what these tests typically guard against) shows up
// as a `function` that doesn't complete within the `timeout`. In that case,
// the test fails and the process is aborted, because the deadlocked threads of
// the pool would otherwise block the test binary until it is killed.
template <typename Function>
auto runOnExecutorAndWait(const qlever::PollableExecutor& executor,
                          Function function,
                          std::chrono::seconds timeout = std::chrono::seconds{
                              60}) {
  auto future =
      boost::asio::post(executor, boost::asio::use_future(std::move(function)));
  if (future.wait_for(timeout) != std::future_status::ready) {
    ADD_FAILURE() << "The function on the executor did not complete within "
                  << timeout.count() << " seconds, probably a deadlock";
    std::abort();
  }
  return future.get();
}

// Run the handlers of the `executor` in the calling thread, until none of them
// is ready anymore, and return their number. This is typically used for a
// `qlever::ThreadPool` with zero threads, to control when its handlers run.
inline size_t runReadyHandlers(const qlever::PollableExecutor& executor) {
  size_t numHandlers = 0;
  while (executor.poll_one() > 0) {
    ++numHandlers;
  }
  return numHandlers;
}
}  // namespace ad_utility::testing

#endif  // QLEVER_TEST_UTIL_EXECUTORTESTHELPERS_H
