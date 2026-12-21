//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include <thread>

#include "util/GTestHelpers.h"
#include "util/Timer.h"
#include "util/jthread.h"

using ad_utility::Timer;
using namespace std::chrono_literals;

// On macOS the timer seems to work, but the `sleep_for` is too imprecise.
// That's why we have deactivated all the tests via `GTEST_SKIP` on macOS.

// The time for which the tests sleep while the timer is stopped. It exceeds
// the slack of the upper bound in `testTime`, so that a timer that wrongly
// counts the time while it is stopped fails the tests.
static constexpr auto sleepWhileStopped = 100ms;

// Check that `duration` and `msecs` are at least `expected` (minus 10%) and at
// most `expected + slack`. The lower bound is tight, because `sleep_for` never
// returns early. The slack is needed, because on a loaded machine (e.g. a CI
// runner) a thread can be descheduled for tens of milliseconds after a
// `sleep_for` returns.
//
// NOTE: The slack is absolute, so a test only detects a timer that measures
// too much if the surplus exceeds the slack. That is why the tests sleep for
// 100ms and more (a timer that measures twice the time then fails), and why
// the slack must stay below `expected` in each call.
void testTime(Timer::Duration duration, std::chrono::milliseconds msecs,
              std::chrono::milliseconds expected,
              std::chrono::milliseconds slack = 50ms) {
  auto lowerBound = 0.9 * expected;
  auto upperBound = expected + slack;
  EXPECT_GE(duration, lowerBound);
  EXPECT_LE(duration, upperBound);

  EXPECT_GE(msecs, lowerBound);
  EXPECT_LE(msecs, upperBound);
}

void testTime(const ad_utility::Timer& timer,
              std::chrono::milliseconds expected) {
  testTime(timer.value(), timer.msecs(), expected);
}

TEST(Timer, BasicWorkflow) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  Timer t{Timer::Started};
  ASSERT_TRUE(t.isRunning());
  std::this_thread::sleep_for(100ms);
  testTime(t, 100ms);

  // After stopping the timer, the value remains unchanged.
  t.stop();
  ASSERT_FALSE(t.isRunning());
  auto v = t.value();
  auto m = t.msecs();
  std::this_thread::sleep_for(sleepWhileStopped);
  ASSERT_EQ(v, t.value());
  ASSERT_EQ(m, t.msecs());

  // Stopping an already stopped timer also is a noop.
  t.stop();
  std::this_thread::sleep_for(5ms);
  ASSERT_FALSE(t.isRunning());
  ASSERT_EQ(v, t.value());
  ASSERT_EQ(m, t.msecs());

  // Continue the timer.
  t.cont();
  ASSERT_TRUE(t.isRunning());
  std::this_thread::sleep_for(150ms);
  // Continuing a running timer is a noop;
  t.cont();
  ASSERT_TRUE(t.isRunning());
  std::this_thread::sleep_for(50ms);
  testTime(t, 300ms);

  // Measure the time after stopping the timer
  t.stop();
  testTime(t, 300ms);

  t.cont();
  // Reset leads to a stopped timer.
  t.reset();
  ASSERT_FALSE(t.isRunning());
  ASSERT_EQ(t.value(), Timer::Duration::zero());
  ASSERT_EQ(t.msecs(), 0ms);
  std::this_thread::sleep_for(5ms);

  // Start leads to a running timer.
  t.start();
  ASSERT_TRUE(t.isRunning());
  testTime(t, 0ms);
}

TEST(Timer, InitiallyStopped) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  Timer t{Timer::Stopped};
  ASSERT_FALSE(t.isRunning());
  ASSERT_EQ(t.value(), Timer::Duration::zero());
  ASSERT_EQ(t.msecs(), 0ms);
  std::this_thread::sleep_for(sleepWhileStopped);
  ASSERT_EQ(t.value(), Timer::Duration::zero());
  ASSERT_EQ(t.msecs(), 0ms);

  t.cont();
  std::this_thread::sleep_for(100ms);
  testTime(t, 100ms);
}

TEST(TimeBlockAndLog, TimeBlockAndLog) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  std::string s;
  {
    auto callback = [&s](std::chrono::milliseconds msecs,
                         std::string_view message) {
      s = absl::StrCat(message, ": ", msecs.count());
    };
    ad_utility::TimeBlockAndLog t{"message", callback};
    std::this_thread::sleep_for(60ms);
  }
#if QLEVER_COMPILETIME_LOGLEVEL >= QLEVER_TIMING
  // From 60ms to 109ms (less than twice the time of the sleep).
  ASSERT_THAT(s, MatchesRegex("message: ([6-9][0-9]|10[0-9])"));
#else
  // Below a compile-time log level of `TIMING`, `TimeBlockAndLog` is a stub
  // that neither measures the time nor calls the callback.
  ASSERT_THAT(s, ::testing::IsEmpty());
#endif
}

// ____________________________________________________________________________
TEST(Timer, ThreadSafeTimerSingleThreaded) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  ad_utility::timer::ThreadSafeTimer t;
  for (size_t i = 0; i < 10; ++i) {
    auto m = t.startMeasurement();
    std::this_thread::sleep_for(10ms);
  }
  for (size_t i = 0; i < 10; ++i) {
    auto m = t.startMeasurement();
    std::this_thread::sleep_for(10ms);
    m.stop();
  }
  // The slack is larger than the default, because each of the 20 sleeps can
  // take longer.
  testTime(t.value(), t.msecs(), 200ms, 100ms);
}

// ____________________________________________________________________________
TEST(Timer, ThreadSafeTimerMultiThreaded) {
  QLEVER_SKIP_TEST_IF_FLAKY_TIMING;
  ad_utility::timer::ThreadSafeTimer t;

  // Each thread makes one measurement of 50ms. That is much longer than it
  // takes to start ten threads (also on a loaded machine), so that the
  // measurements overlap in time.
  auto f = [&t]() {
    auto m = t.startMeasurement();
    std::this_thread::sleep_for(50ms);
  };

  ad_utility::Timer singleThreadedTimer{ad_utility::Timer::Started};

  std::vector<ad_utility::JThread> threads;
  for (size_t i = 0; i < 10; ++i) {
    threads.emplace_back(f);
  }
  threads.clear();

  singleThreadedTimer.stop();
  // The measurements in the threadsafe timer ran concurrently, so they have
  // aggregated more than the wall clock time.
  EXPECT_GT(t.value(), singleThreadedTimer.value());
  // The slack is larger than the default, because each of the ten sleeps can
  // take longer.
  testTime(t.value(), t.msecs(), 500ms, 250ms);
}
