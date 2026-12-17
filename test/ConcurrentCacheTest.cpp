// Copyright 2021, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach (kalmbacj@informatik.uni-freiburg.de)

#include <gmock/gmock.h>

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "backports/StartsWithAndEndsWith.h"
#include "backports/atomic_flag.h"
#include "backports/three_way_comparison.h"
#include "util/Cache.h"
#include "util/ConcurrentCache.h"
#include "util/DefaultValueSizeGetter.h"
#include "util/DefaultedHash.h"
#include "util/GTestHelpers.h"
#include "util/Parameters.h"
#include "util/TestException.h"
#include "util/Timer.h"
#include "util/jthread.h"

using namespace std::literals;
using namespace std::chrono_literals;
using namespace ad_utility::memory_literals;
using ::testing::Pointee;

class ConcurrentSignal {
  ql::atomic_flag flag_;

 public:
  void notify() {
    flag_.test_and_set();
    flag_.notify_all();
  }

  void wait() { flag_.wait(false); }
};

// For the lifecycle of the tests, we have to know, when a computation has
// started and the computation has to wait for an external signal to complete.
// This can be achieved using two ConcurrentSignals.
struct StartStopSignal {
  ConcurrentSignal hasStartedSignal_;
  ConcurrentSignal mayFinishSignal_;
};

template <typename T>
auto waiting_function(T result, size_t milliseconds,
                      StartStopSignal* signal = nullptr) {
  return [result, signal, milliseconds]() {
    if (signal) {
      // signal that the operation has started
      signal->hasStartedSignal_.notify();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds{milliseconds});
    if (signal) {
      // wait for the test case to allow finishing the operation
      signal->mayFinishSignal_.wait();
    }
    return result;
  };
}

auto wait_and_throw_function(size_t milliseconds,
                             StartStopSignal* signal = nullptr) {
  return [signal, milliseconds]() -> std::string {
    if (signal) {
      signal->hasStartedSignal_.notify();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds{milliseconds});
    if (signal) {
      signal->mayFinishSignal_.wait();
    }
    throw TestException{"this is bound to fail"};
  };
}

using SimpleConcurrentLruCache =
    ad_utility::ConcurrentCache<ad_utility::LRUCache<
        int, std::string, ad_utility::StringSizeGetter<std::string>>>;

namespace {
auto returnTrue = [](const auto&) { return true; };

// A very particular helper for the following tests.
// On construction, it captures the number of references to
// the `inProgressMap` of the `cache` at the `key`.
// It then has a method to block until that use count changes,
// which means that another thread is waiting for the same
// result.
struct UseCounter {
  SimpleConcurrentLruCache& cache_;
  int key_;
  long useCount_;
  explicit UseCounter(SimpleConcurrentLruCache& cache, int key = 0)
      : cache_{cache},
        key_{key},
        useCount_{
            cache.getStorage().wlock()->_inProgress[key].second.use_count()} {}
  void waitForChange() {
    while (cache_.getStorage().wlock()->_inProgress[key_].second.use_count() <=
           useCount_) {
      std::this_thread::sleep_for(1ms);
    }
  }
};

// Return a thread that lets the computation that waits for the
// `mayFinishSignal_` of the `signal` finish as soon as another thread waits for
// the result of that computation (which is in progress for the `key`). Simply
// notifying the `signal` before starting the waiting computation would be a
// race: if the first computation finishes (or fails) before the second one
// starts, then the second one does not wait for the first one, but finds the
// result in the cache or computes it itself.
[[nodiscard]] ad_utility::JThread allowToFinishOnceWaitedFor(
    SimpleConcurrentLruCache& cache, int key, StartStopSignal& signal) {
  return ad_utility::JThread{
      [useCounter = UseCounter{cache, key}, &signal]() mutable {
        useCounter.waitForChange();
        signal.mayFinishSignal_.notify();
      }};
}
}  // namespace

// _____________________________________________________________________________
TEST(ConcurrentCache, sequentialComputation) {
  SimpleConcurrentLruCache a{3ul};
  ad_utility::Timer t{ad_utility::Timer::Started};
  // Fake computation that takes 5ms and returns value "3", which is then
  // stored under key 3.
  auto result = a.computeOnce(3, waiting_function("3"s, 5), false, returnTrue);
  ASSERT_EQ("3"s, *result._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  ASSERT_GE(t.msecs(), 5ms);
  ASSERT_EQ(1ul, a.numNonPinnedEntries());
  ASSERT_EQ(0ul, a.numPinnedEntries());
  // No other results currently being computed
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());

  t.reset();
  t.start();
  // takes 0 msecs to compute, as the request is served from the cache.
  auto result2 = a.computeOnce(3, waiting_function("3"s, 5), false, returnTrue);
  // computing result again: still yields "3", was cached and takes 0
  // milliseconds (result is read from cache)
  ASSERT_EQ("3"s, *result2._resultPointer);
  ASSERT_EQ(result2._cacheStatus, ad_utility::CacheStatus::cachedNotPinned);
  ASSERT_EQ(result._resultPointer, result2._resultPointer);
#ifndef _QLEVER_NO_TIMING_TESTS
  ASSERT_LE(t.msecs(), 5ms);
#endif
  ASSERT_EQ(1ul, a.numNonPinnedEntries());
  ASSERT_EQ(0ul, a.numPinnedEntries());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());
}

TEST(ConcurrentCache, sequentialPinnedComputation) {
  SimpleConcurrentLruCache a{3ul};
  ad_utility::Timer t{ad_utility::Timer::Started};
  // Fake computation that takes 5ms and returns value "3", which is then
  // stored under key 3.
  auto result =
      a.computeOncePinned(3, waiting_function("3"s, 5), false, returnTrue);
  ASSERT_EQ("3"s, *result._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  ASSERT_GE(t.msecs(), 5ms);
  ASSERT_EQ(1ul, a.numPinnedEntries());
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  // No other results currently being computed
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());

  t.reset();
  t.start();
  // takes 0 msecs to compute, as the request is served from the cache.
  // we don't request a pin, but the original computation was pinned
  auto result2 = a.computeOnce(3, waiting_function("3"s, 5), false, returnTrue);
  // computing result again: still yields "3", was cached and takes 0
  // milliseconds (result is read from cache)
  ASSERT_EQ("3"s, *result2._resultPointer);
  ASSERT_EQ(result2._cacheStatus, ad_utility::CacheStatus::cachedPinned);
  ASSERT_EQ(result._resultPointer, result2._resultPointer);
#ifndef _QLEVER_NO_TIMING_TESTS
  ASSERT_LE(t.msecs(), 5ms);
#endif
  ASSERT_EQ(1ul, a.numPinnedEntries());
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());
}

TEST(ConcurrentCache, sequentialPinnedUpgradeComputation) {
  SimpleConcurrentLruCache a{3ul};
  ad_utility::Timer t{ad_utility::Timer::Started};
  // Fake computation that takes 5ms and returns value "3", which is then
  // stored under key 3.
  auto result = a.computeOnce(3, waiting_function("3"s, 5), false, returnTrue);
  ASSERT_EQ("3"s, *result._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  ASSERT_GE(t.msecs(), 5ms);
  ASSERT_EQ(0ul, a.numPinnedEntries());
  ASSERT_EQ(1ul, a.numNonPinnedEntries());
  // No other results currently being computed
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());

  t.reset();
  t.start();
  // takes 0 msecs to compute, as the request is served from the cache.
  // request a pin, the result should be read from the cache and upgraded
  // to a pinned result.
  auto result2 =
      a.computeOncePinned(3, waiting_function("3"s, 5), false, returnTrue);
  // computing result again: still yields "3", was cached and takes 0
  // milliseconds (result is read from cache)
  ASSERT_EQ("3"s, *result2._resultPointer);
  ASSERT_EQ(result2._cacheStatus, ad_utility::CacheStatus::cachedNotPinned);
  ASSERT_EQ(result._resultPointer, result2._resultPointer);
#ifndef _QLEVER_NO_TIMING_TESTS
  ASSERT_LE(t.msecs(), 5ms);
#endif
  ASSERT_EQ(1ul, a.numPinnedEntries());
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());
}

TEST(ConcurrentCache, concurrentComputation) {
  auto a = SimpleConcurrentLruCache(3ul);
  StartStopSignal signal;
  auto compute = [&a, &signal]() {
    return a.computeOnce(3, waiting_function("3"s, 5, &signal), false,
                         returnTrue);
  };
  auto resultFuture = std::async(std::launch::async, compute);
  signal.hasStartedSignal_.wait();
  // now the background computation is ongoing and registered as
  // "in progress"
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(1ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.contains(3));

  auto allowToFinish = allowToFinishOnceWaitedFor(a, 3, signal);
  // this call waits for the background task to compute, and then fetches the
  // result. After this call completes, nothing is in progress and the result
  // is cached.
  auto result = compute();
  ASSERT_EQ(1ul, a.numNonPinnedEntries());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());
  ASSERT_EQ("3"s, *result._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  auto result2 = resultFuture.get();
  ASSERT_EQ(result._resultPointer, result2._resultPointer);
  ASSERT_EQ(result2._cacheStatus, ad_utility::CacheStatus::computed);
}

TEST(ConcurrentCache, concurrentPinnedComputation) {
  auto a = SimpleConcurrentLruCache(3ul);
  StartStopSignal signal;
  auto compute = [&a, &signal]() {
    return a.computeOncePinned(3, waiting_function("3"s, 5, &signal), false,
                               returnTrue);
  };
  auto resultFuture = std::async(std::launch::async, compute);
  signal.hasStartedSignal_.wait();
  // now the background computation is ongoing and registered as
  // "in progress"
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(1ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.contains(3));

  auto allowToFinish = allowToFinishOnceWaitedFor(a, 3, signal);

  // this call waits for the background task to compute, and then fetches the
  // result. After this call completes, nothing is in progress and the result
  // is cached.
  auto result = compute();
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(1ul, a.numPinnedEntries());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());
  ASSERT_EQ("3"s, *result._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  auto result2 = resultFuture.get();
  ASSERT_EQ(result._resultPointer, result2._resultPointer);
  ASSERT_EQ(result2._cacheStatus, ad_utility::CacheStatus::computed);
}

TEST(ConcurrentCache, concurrentPinnedUpgradeComputation) {
  auto a = SimpleConcurrentLruCache(3ul);
  StartStopSignal signal;
  auto compute = [&a, &signal]() {
    return a.computeOnce(3, waiting_function("3"s, 5, &signal), false,
                         returnTrue);
  };
  auto resultFuture = std::async(std::launch::async, compute);
  signal.hasStartedSignal_.wait();
  // now the background computation is ongoing and registered as
  // "in progress"
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(1ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.contains(3));

  auto allowToFinish = allowToFinishOnceWaitedFor(a, 3, signal);

  // this call waits for the background task to compute, and then fetches the
  // result. After this call completes, nothing is in progress and the result
  // is cached.
  auto result =
      a.computeOncePinned(3, waiting_function("3"s, 5), false, returnTrue);
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(1ul, a.numPinnedEntries());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.empty());
  ASSERT_EQ("3"s, *result._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  auto result2 = resultFuture.get();
  ASSERT_EQ(result._resultPointer, result2._resultPointer);
  ASSERT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
}

TEST(ConcurrentCache, abort) {
  auto a = SimpleConcurrentLruCache(3ul);
  StartStopSignal signal;
  auto compute = [&a, &signal]() {
    return a.computeOnce(3, waiting_function("3"s, 5, &signal), false,
                         returnTrue);
  };
  auto computeWithError = [&a, &signal]() {
    return a.computeOnce(3, wait_and_throw_function(5, &signal), false,
                         returnTrue);
  };
  auto fut = std::async(std::launch::async, computeWithError);
  signal.hasStartedSignal_.wait();
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(0ul, a.numPinnedEntries());
  ASSERT_EQ(1ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.contains(3));

  auto allowToFinish = allowToFinishOnceWaitedFor(a, 3, signal);
  ASSERT_THROW(compute(), ad_utility::WaitedForResultWhichThenFailedException);
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(0ul, a.numPinnedEntries());
  ASSERT_EQ(0ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_THROW(fut.get(), TestException);
}

TEST(ConcurrentCache, abortPinned) {
  auto a = SimpleConcurrentLruCache(3ul);
  StartStopSignal signal;
  auto compute = [&]() {
    return a.computeOncePinned(3, waiting_function("3"s, 5, &signal), false,
                               returnTrue);
  };
  auto computeWithError = [&a, &signal]() {
    return a.computeOncePinned(3, wait_and_throw_function(5, &signal), false,
                               returnTrue);
  };
  auto fut = std::async(std::launch::async, computeWithError);
  signal.hasStartedSignal_.wait();
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(0ul, a.numPinnedEntries());
  ASSERT_EQ(1ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_TRUE(a.getStorage().wlock()->_inProgress.contains(3));
  auto allowToFinish = allowToFinishOnceWaitedFor(a, 3, signal);
  ASSERT_THROW(compute(), ad_utility::WaitedForResultWhichThenFailedException);
  ASSERT_EQ(0ul, a.numNonPinnedEntries());
  ASSERT_EQ(0ul, a.numPinnedEntries());
  ASSERT_EQ(0ul, a.getStorage().wlock()->_inProgress.size());
  ASSERT_THROW(fut.get(), TestException);
}

TEST(ConcurrentCache, cacheStatusToString) {
  using enum ad_utility::CacheStatus;
  EXPECT_EQ(toString(cachedNotPinned), "cached_not_pinned");
  EXPECT_EQ(toString(cachedPinned), "cached_pinned");
  EXPECT_EQ(toString(computed), "computed");
  EXPECT_EQ(toString(notInCacheAndNotComputed), "not_in_cache_not_computed");

  auto outOfBounds = static_cast<ad_utility::CacheStatus>(
      qlever::enumSize<ad_utility::CacheStatus>);
  EXPECT_ANY_THROW(toString(outOfBounds));
}

// _____________________________________________________________________________
TEST(ConcurrentCache, isNotCachedIfUnsuitable) {
  SimpleConcurrentLruCache cache{};

  cache.clearAll();

  auto result = cache.computeOnce(
      0, []() { return "abc"; }, false, [](const auto&) { return false; });

  EXPECT_EQ(cache.numNonPinnedEntries(), 0);
  EXPECT_EQ(cache.numPinnedEntries(), 0);
  EXPECT_THAT(result._resultPointer, Pointee("abc"s));
}

// _____________________________________________________________________________
TEST(ConcurrentCache, isNotCachedIfUnsuitableWhenWaitingForPendingComputation) {
  SimpleConcurrentLruCache cache{};

  auto resultInProgress = std::make_shared<
      ad_utility::ConcurrentCacheDetail::ResultInProgress<std::string>>();

  cache.clearAll();
  cache.getStorage().wlock()->_inProgress[0] =
      std::pair(false, resultInProgress);

  UseCounter useCounter{cache};
  ad_utility::JThread thread{[&]() {
    useCounter.waitForChange();
    resultInProgress->finish(nullptr);
  }};

  auto result = cache.computeOnce(
      0, []() { return "abc"; }, false, [](const auto&) { return false; });

  EXPECT_EQ(cache.numNonPinnedEntries(), 0);
  EXPECT_EQ(cache.numPinnedEntries(), 0);
  EXPECT_THAT(result._resultPointer, Pointee("abc"s));
}

// _____________________________________________________________________________
TEST(ConcurrentCache, isCachedIfSuitableWhenWaitingForPendingComputation) {
  SimpleConcurrentLruCache cache{};

  auto resultInProgress = std::make_shared<
      ad_utility::ConcurrentCacheDetail::ResultInProgress<std::string>>();

  cache.clearAll();
  cache.getStorage().wlock()->_inProgress[0] =
      std::pair(false, resultInProgress);

  UseCounter useCounter{cache};
  ad_utility::JThread thread{[&]() {
    useCounter.waitForChange();
    resultInProgress->finish(nullptr);
  }};

  auto result = cache.computeOnce(
      0, []() { return "abc"; }, false, [](const auto&) { return true; });

  EXPECT_EQ(cache.numNonPinnedEntries(), 1);
  EXPECT_EQ(cache.numPinnedEntries(), 0);
  EXPECT_THAT(result._resultPointer, Pointee("abc"s));
  EXPECT_EQ(result._cacheStatus, ad_utility::CacheStatus::computed);
  EXPECT_TRUE(cache.cacheContains(0));
}

// _____________________________________________________________________________
TEST(ConcurrentCache,
     isCachedIfSuitableWhenWaitingForPendingComputationPinned) {
  SimpleConcurrentLruCache cache{};

  // Simulate a computation with the same cache key that is currently in
  // progress so the new computation waits for the result.
  auto resultInProgress = std::make_shared<
      ad_utility::ConcurrentCacheDetail::ResultInProgress<std::string>>();

  cache.clearAll();
  cache.getStorage().wlock()->_inProgress[0] =
      std::pair(false, resultInProgress);

  UseCounter useCounter{cache};
  ad_utility::JThread thread{[&]() {
    useCounter.waitForChange();
    resultInProgress->finish(nullptr);
  }};

  auto result = cache.computeOncePinned(
      0, []() { return "abc"; }, false, [](const auto&) { return true; });

  EXPECT_EQ(cache.numNonPinnedEntries(), 0);
  EXPECT_EQ(cache.numPinnedEntries(), 1);
  EXPECT_THAT(result._resultPointer, Pointee("abc"s));
  EXPECT_TRUE(cache.cacheContains(0));
}

// _____________________________________________________________________________
TEST(ConcurrentCache, ifUnsuitableForCacheAndPinnedThrowsException) {
  SimpleConcurrentLruCache cache{};

  cache.clearAll();

  EXPECT_THROW(
      cache.computeOncePinned(
          0, []() { return "abc"; }, false, [](const auto&) { return false; }),
      ad_utility::Exception);
}

// _____________________________________________________________________________
TEST(ConcurrentCache,
     ifUnsuitableWhenWaitingForPendingComputationAndPinnedThrowsException) {
  SimpleConcurrentLruCache cache{};

  auto resultInProgress = std::make_shared<
      ad_utility::ConcurrentCacheDetail::ResultInProgress<std::string>>();

  cache.clearAll();
  cache.getStorage().wlock()->_inProgress[0] =
      std::pair(false, resultInProgress);

  UseCounter useCounter{cache};
  ad_utility::JThread thread{[&]() {
    useCounter.waitForChange();
    resultInProgress->finish(nullptr);
  }};

  EXPECT_THROW(
      cache.computeOncePinned(
          0, []() { return "abc"; }, false, [](const auto&) { return false; }),
      ad_utility::Exception);
}

// Regression test for a race in `moveFromInProgressToCache`. A fresh
// computation could end up inserting a key that a concurrent thread had already
// inserted into the cache, which used to crash with "Trying to insert a cache
// key which was already present". The deterministic interleaving is:
//
// 1. Thread `A` computes the key, but its result is unsuitable for caching, so
//    it deregisters the key from `_inProgress` and signals
//    `finish(nullptr)` without inserting anything into the cache.
// 2. Thread `W` was waiting for `A`. Because `A` finished with a null result
//    (rather than throwing, which would make `W` throw as well), `W` falls
//    back to computing the result itself and inserts it into the cache via
//    the guarded `tryInsertIfNotPresent`.
// 3. Thread `C` starts a fresh computation of the same key in the window
//    after `A` deregistered the key but before `W` inserted it. `C`
//    becomes the "must compute" thread and eventually calls
//    `moveFromInProgressToCache` with the key already present in the cache.
//
// Before the fix, step 3 crashed; now the insert is skipped.
TEST(ConcurrentCache, moveFromInProgressToCacheSkipsAlreadyPresentKey) {
  SimpleConcurrentLruCache cache{};
  auto returnFalse = [](const auto&) { return false; };

  // The three computations are gated by their own signals so that we can force
  // the exact interleaving described above.
  StartStopSignal signalA;
  StartStopSignal signalW;
  StartStopSignal signalC;

  // Step 1: `A` registers the key in `_inProgress`, but its result is
  // unsuitable for the cache.
  auto futA = std::async(std::launch::async, [&]() {
    return cache.computeOnce(0, waiting_function("a"s, 0, &signalA), false,
                             returnFalse);
  });
  signalA.hasStartedSignal_.wait();

  // Step 2: `W` starts and waits for `A`'s in-progress computation.
  UseCounter useCounter{cache};
  auto futW = std::async(std::launch::async, [&]() {
    return cache.computeOnce(0, waiting_function("w"s, 0, &signalW), false,
                             returnTrue);
  });
  useCounter.waitForChange();

  // Let `A` finish. Because its result is unsuitable, it deregisters the key
  // and signals `finish(nullptr)`, so `W` falls back to computing the result
  // itself. `W`'s fallback computation then blocks on `signalW`, before it
  // inserts.
  signalA.mayFinishSignal_.notify();
  signalW.hasStartedSignal_.wait();

  // Step 3: `C` now starts a fresh computation. Since the key is no longer in
  // `_inProgress` and not yet in the cache, `C` becomes the "must compute"
  // thread. It blocks on `signalC`, before calling `moveFromInProgressToCache`.
  auto futC = std::async(std::launch::async, [&]() {
    return cache.computeOnce(0, waiting_function("c"s, 0, &signalC), false,
                             returnTrue);
  });
  signalC.hasStartedSignal_.wait();

  // Let `W` finish: it inserts the key into the cache.
  signalW.mayFinishSignal_.notify();
  auto resultW = futW.get();
  EXPECT_THAT(resultW._resultPointer, Pointee("w"s));
  EXPECT_TRUE(cache.cacheContains(0));

  // Let `C` finish: `moveFromInProgressToCache` now finds the key already
  // present. Before the fix this threw; now the insert is skipped.
  signalC.mayFinishSignal_.notify();
  EXPECT_NO_THROW(futC.get());

  // `A`'s computation completed normally (its result was just not cached).
  EXPECT_THAT(futA.get()._resultPointer, Pointee("a"s));

  // The in-progress entry was properly removed and the cache holds `W`'s value.
  EXPECT_TRUE(cache.getStorage().wlock()->_inProgress.empty());
  EXPECT_EQ(cache.numNonPinnedEntries(), 1);
  auto contained = cache.getIfContained(0);
  ASSERT_TRUE(contained.has_value());
  EXPECT_THAT(contained->_resultPointer, Pointee("w"s));
}

// _____________________________________________________________________________
TEST(ConcurrentCache, testTryInsertIfNotPresentDoesWorkCorrectly) {
  auto hasValue = [](std::string value) {
    using namespace ::testing;
    using CS = SimpleConcurrentLruCache::ResultAndCacheStatus;
    return Optional(
        Field("_resultPointer", &CS::_resultPointer, Pointee(value)));
  };

  SimpleConcurrentLruCache cache{};

  auto expectContainsSingleElementAtKey0 =
      [&](bool pinned, std::string expected,
          ad_utility::source_location l = AD_CURRENT_SOURCE_LOC()) {
        using namespace ::testing;
        auto trace = generateLocationTrace(l);
        auto value = cache.getIfContained(0);
        EXPECT_THAT(value, hasValue(expected));
        if (pinned) {
          EXPECT_NE(cache.pinnedSize(), 0_B);
          EXPECT_EQ(cache.nonPinnedSize(), 0_B);
        } else {
          EXPECT_EQ(cache.pinnedSize(), 0_B);
          EXPECT_NE(cache.nonPinnedSize(), 0_B);
        }
      };

  cache.tryInsertIfNotPresent(false, 0, std::make_shared<std::string>("abc"));

  expectContainsSingleElementAtKey0(false, "abc");

  cache.tryInsertIfNotPresent(false, 0, std::make_shared<std::string>("def"));

  expectContainsSingleElementAtKey0(false, "abc");

  cache.tryInsertIfNotPresent(true, 0, std::make_shared<std::string>("ghi"));

  expectContainsSingleElementAtKey0(true, "abc");

  cache.clearAll();

  cache.tryInsertIfNotPresent(true, 0, std::make_shared<std::string>("jkl"));

  expectContainsSingleElementAtKey0(true, "jkl");
}

TEST(ConcurrentCache, computeButDontStore) {
  SimpleConcurrentLruCache cache{};

  // The last argument of `computeOnce...`: For the sake of this test, all
  // results are suitable for the cache. Note: In the `computeButDontStore`
  // function this argument is ignored, because the results are never stored in
  // the cache.
  auto alwaysSuitable = [](auto&&) { return true; };
  // Store the element in the cache.
  cache.computeOnce(42, []() { return "42"; }, false, alwaysSuitable);

  // The result is read from the cache, so we get "42", not "blubb".
  auto res = cache.computeButDontStore(
      42, []() { return "blubb"; }, false, alwaysSuitable);
  EXPECT_EQ(*res._resultPointer, "42");

  // The same with `onlyReadFromCache` == true;
  res = cache.computeButDontStore(
      42, []() { return "blubb"; }, true, alwaysSuitable);
  EXPECT_EQ(*res._resultPointer, "42");

  cache.clearAll();

  // Compute, but don't store.
  res = cache.computeButDontStore(
      42, []() { return "blubb"; }, false, alwaysSuitable);
  EXPECT_EQ(*res._resultPointer, "blubb");

  // Nothing is stored in the cache, so we cannot read it.
  EXPECT_FALSE(cache.getIfContained(42).has_value());
  res = cache.computeButDontStore(
      42, []() { return "blubb"; }, true, alwaysSuitable);
  EXPECT_EQ(res._resultPointer, nullptr);
}

namespace {
// A key for testing a `ConcurrentCache` with variants. The `variant_` of a
// cached entry is its value, and a lookup of a key finds all the entries with
// the same `base_` whose value starts with the `variant_` of the key.
struct VariantKey {
  int base_;
  std::string variant_;

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(VariantKey, base_, variant_)
  QL_DEFINE_DEFAULTED_HASH(VariantKey, base_, variant_)
};

struct StringPrefixVariantTraits {
  static constexpr bool hasVariants = true;
  using BaseKey = int;
  static BaseKey baseKey(const VariantKey& key) { return key.base_; }
  static bool satisfies(const VariantKey& entryKey,
                        const VariantKey& requestedKey) {
    return ql::starts_with(entryKey.variant_, requestedKey.variant_);
  }
  static VariantKey storageKey(const VariantKey& requestedKey,
                               const std::string& value) {
    return {requestedKey.base_, value};
  }
};

using VariantCache = ad_utility::ConcurrentCache<
    ad_utility::LRUCache<VariantKey, std::string,
                         ad_utility::StringSizeGetter<std::string>>,
    StringPrefixVariantTraits>;

// Return a function for `computeOnce` that returns `result`.
auto returnValue(std::string result) {
  return [result = std::move(result)]() { return result; };
}

// A function for `computeOnce` that must not be called.
auto mustNotCompute = []() -> std::string {
  ADD_FAILURE() << "The value should have been read from the cache";
  return "";
};

// Return a matcher for a `ResultAndCacheStatus` whose value is `value`.
auto holdsValue(std::string value) {
  return ::testing::Field(&VariantCache::ResultAndCacheStatus::_resultPointer,
                          Pointee(std::move(value)));
}

// Return the number of keys in the index of the variants of the `cache`.
size_t numKeysInVariantIndex(VariantCache& cache) {
  return cache.getStorage().wlock()->_numKeysInVariantIndex;
}
}  // namespace

// Test that a lookup returns an entry with the same base key whose variant
// satisfies the requested variant, and that values are stored under their
// storage key.
TEST(ConcurrentCacheWithVariants, lookup) {
  VariantCache cache{10ul};
  auto res =
      cache.computeOnce({1, "ab"}, returnValue("abc"), false, returnTrue);
  EXPECT_EQ(res._cacheStatus, ad_utility::CacheStatus::computed);
  EXPECT_THAT(res, holdsValue("abc"));
  // The value is stored under its storage key, which satisfies `{1, "ab"}`,
  // `{1, "a"}`, and `{1, ""}`.
  EXPECT_TRUE(cache.cacheContains({1, "abc"}));
  for (std::string variant : {"", "a", "ab", "abc"}) {
    res = cache.computeOnce({1, variant}, mustNotCompute, false, returnTrue);
    EXPECT_EQ(res._cacheStatus, ad_utility::CacheStatus::cachedNotPinned);
    EXPECT_THAT(res, holdsValue("abc"));
    EXPECT_THAT(cache.getIfContained({1, variant}),
                ::testing::Optional(holdsValue("abc")));
  }
  // Different variants and different base keys are not found.
  EXPECT_FALSE(cache.cacheContains({1, "abcd"}));
  EXPECT_FALSE(cache.cacheContains({1, "b"}));
  EXPECT_FALSE(cache.cacheContains({2, ""}));
  EXPECT_FALSE(cache.getIfContained({2, ""}).has_value());
  res = cache.computeOnce({1, "b"}, mustNotCompute, true, returnTrue);
  EXPECT_EQ(res._resultPointer, nullptr);
  EXPECT_EQ(res._cacheStatus,
            ad_utility::CacheStatus::notInCacheAndNotComputed);

  // A second variant of the same base key is stored in addition to the first.
  res = cache.computeOnce({1, "b"}, returnValue("bc"), false, returnTrue);
  EXPECT_THAT(res, holdsValue("bc"));
  EXPECT_EQ(cache.numNonPinnedEntries(), 2u);
  EXPECT_THAT(cache.getIfContained({1, "b"}),
              ::testing::Optional(holdsValue("bc")));
  EXPECT_THAT(cache.getIfContained({1, "a"}),
              ::testing::Optional(holdsValue("abc")));

  // `computeButDontStore` also finds the variants.
  res = cache.computeButDontStore({1, "bc"}, mustNotCompute, false, returnTrue);
  EXPECT_THAT(res, holdsValue("bc"));
  res =
      cache.computeButDontStore({1, "c"}, returnValue("cd"), false, returnTrue);
  EXPECT_THAT(res, holdsValue("cd"));
  EXPECT_FALSE(cache.cacheContains({1, "c"}));
}

// Test that an insertion is skipped if an entry that satisfies it exists, and
// that it removes the unpinned entries that it satisfies.
TEST(ConcurrentCacheWithVariants, redundantEntries) {
  VariantCache cache{10ul};
  auto insert = [&cache](bool pinned, std::string value) {
    cache.tryInsertIfNotPresent(pinned, {1, ""},
                                std::make_shared<std::string>(value));
  };
  insert(false, "a");
  insert(false, "b");
  EXPECT_EQ(cache.numNonPinnedEntries(), 2u);
  // `"ab"` satisfies `"a"`, so `"a"` is removed.
  insert(false, "ab");
  EXPECT_EQ(cache.numNonPinnedEntries(), 2u);
  EXPECT_FALSE(cache.getStorage().wlock()->_cache.contains({1, "a"}));
  EXPECT_THAT(cache.getIfContained({1, "a"}),
              ::testing::Optional(holdsValue("ab")));
  // `"ab"` already satisfies `"a"`, so nothing is inserted.
  insert(false, "a");
  EXPECT_EQ(cache.numNonPinnedEntries(), 2u);
  EXPECT_EQ(cache.numPinnedEntries(), 0u);
  // A pinned insertion pins the existing entry that satisfies it.
  insert(true, "a");
  EXPECT_EQ(cache.numNonPinnedEntries(), 1u);
  EXPECT_EQ(cache.numPinnedEntries(), 1u);
  EXPECT_EQ(cache.getIfContained({1, "ab"})->_cacheStatus,
            ad_utility::CacheStatus::cachedPinned);
  // A redundant pinned entry is also replaced, and the new entry takes over
  // its pin (although it was inserted without pinning).
  insert(false, "abc");
  EXPECT_EQ(cache.numNonPinnedEntries(), 1u);
  EXPECT_EQ(cache.numPinnedEntries(), 1u);
  EXPECT_FALSE(cache.getStorage().wlock()->_cache.contains({1, "ab"}));
  EXPECT_EQ(cache.getIfContained({1, "abc"})->_cacheStatus,
            ad_utility::CacheStatus::cachedPinned);
  EXPECT_EQ(numKeysInVariantIndex(cache), 2u);

  // `clearUnpinnedOnly` keeps the pinned entry and its index entry.
  cache.clearUnpinnedOnly();
  EXPECT_EQ(numKeysInVariantIndex(cache), 1u);
  EXPECT_THAT(cache.getIfContained({1, "a"}),
              ::testing::Optional(holdsValue("abc")));
  EXPECT_FALSE(cache.cacheContains({1, "b"}));
  cache.clearAll();
  EXPECT_EQ(numKeysInVariantIndex(cache), 0u);
  EXPECT_FALSE(cache.cacheContains({1, ""}));
}

// Test that the index of the variants doesn't keep the keys of the entries
// that the cache has evicted.
TEST(ConcurrentCacheWithVariants, evictedEntries) {
  // A cache with at most two entries.
  VariantCache cache{2ul};
  cache.computeOnce({1, ""}, returnValue("a"), false, returnTrue);
  cache.computeOnce({2, ""}, returnValue("b"), false, returnTrue);
  cache.computeOnce({3, ""}, returnValue("c"), false, returnTrue);
  EXPECT_EQ(numKeysInVariantIndex(cache), 3u);
  // The entry for base key `1` was evicted, the lookup removes it from the
  // index.
  EXPECT_FALSE(cache.cacheContains({1, ""}));
  EXPECT_EQ(numKeysInVariantIndex(cache), 2u);
  EXPECT_TRUE(cache.cacheContains({3, ""}));

  // Without lookups, the index is pruned from time to time.
  for (int i = 4; i < 1000; ++i) {
    cache.computeOnce({i, ""}, returnValue("x"), false, returnTrue);
    EXPECT_LE(numKeysInVariantIndex(cache), 2 * 2 + 64 + 1);
  }

  // `makeRoomAsMuchAsPossible` also prunes the index.
  cache.makeRoomAsMuchAsPossible(1_B);
  EXPECT_EQ(numKeysInVariantIndex(cache), cache.numNonPinnedEntries());
}

// Test that a computation only waits for a computation of exactly the same
// key, and not for a computation of a different variant of the same base key
// (which would deadlock if the latter is a part of the former).
TEST(ConcurrentCacheWithVariants, onlyWaitForTheSameKey) {
  VariantCache cache{10ul};
  // The computation of `{1, "ab"}` needs the value for `{1, "a"}` (like a
  // `Sort` needs the result of its child, which has the same cache key).
  auto outer = [&cache]() {
    auto inner =
        cache.computeOnce({1, "a"}, returnValue("a"), false, returnTrue);
    EXPECT_EQ(inner._cacheStatus, ad_utility::CacheStatus::computed);
    return *inner._resultPointer + "b";
  };
  auto res = cache.computeOnce({1, "ab"}, outer, false, returnTrue);
  EXPECT_THAT(res, holdsValue("ab"));
  EXPECT_TRUE(cache.getStorage().wlock()->_inProgress.empty());
  // `"ab"` made `"a"` redundant.
  EXPECT_EQ(cache.numNonPinnedEntries(), 1u);
}
