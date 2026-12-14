// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <new>
#include <range/v3/range/conversion.hpp>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "util/GlobalExecutor.h"
#include "util/Random.h"
#include "util/TestException.h"
#include "util/Views.h"
#include "util/views/AsyncTransformView.h"

namespace {
using ad_utility::AsyncTransformView;
using ad_utility::integerRange;
using ::testing::ElementsAre;
using ::testing::ElementsAreArray;
using ::testing::SizeIs;
using namespace std::chrono_literals;

// The time that the tests wait for something that is expected to happen. It is
// deliberately generous, because it is only waited for in full if the awaited
// event never happens, which is a test failure anyway.
constexpr auto timeout = 10s;
}  // namespace

// _____________________________________________________________________________
TEST(AsyncTransformView, resultsAreYieldedInOrder) {
  boost::asio::thread_pool pool{4};
  // The random sleeps make the transformations complete in an order that
  // differs from the order of the elements.
  auto transformation = [](size_t i) {
    ad_utility::SlowRandomIntGenerator<int> sleepMicros{0, 500};
    std::this_thread::sleep_for(std::chrono::microseconds{sleepMicros()});
    return std::to_string(2 * i);
  };
  std::vector<std::string> expected;
  for (size_t i : integerRange(200u)) {
    expected.push_back(std::to_string(2 * i));
  }
  // Fewer, as many, and more elements in flight than there are threads, and
  // more elements in flight than there are elements.
  for (size_t maxNumElementsInFlight : {1, 2, 4, 7, 1000}) {
    AsyncTransformView view{integerRange(200u), transformation,
                            maxNumElementsInFlight, pool.get_executor()};
    EXPECT_THAT(::ranges::to_vector(view), ElementsAreArray(expected));
    // An exhausted view stays exhausted.
    EXPECT_FALSE(view.get().has_value());
  }
}

// The view may be consumed (and destroyed before it is exhausted) by the single
// thread of its executor, which then runs the runners itself while it waits.
TEST(AsyncTransformView, consumedFromAThreadOfTheExecutor) {
  boost::asio::thread_pool pool{1};
  qlever::Executor executor{pool.get_executor()};
  auto transformation = [](size_t i) { return 2 * i; };
  auto future = boost::asio::post(
      executor, boost::asio::use_future([executor, &transformation]() {
        {
          AsyncTransformView view{integerRange(100u), transformation, 8,
                                  executor};
          EXPECT_EQ(view.get(), 0u);
        }
        AsyncTransformView view{integerRange(100u), transformation, 8,
                                executor};
        return ::ranges::to_vector(view);
      }));
  ASSERT_EQ(future.wait_for(timeout), std::future_status::ready);
  auto result = future.get();
  ASSERT_EQ(result.size(), 100u);
  for (size_t i : integerRange(100u)) {
    EXPECT_EQ(result[i], 2 * i);
  }
  pool.join();
}

// _____________________________________________________________________________
TEST(AsyncTransformView, emptyInput) {
  boost::asio::thread_pool pool{2};
  std::atomic<size_t> numCalls = 0;
  AsyncTransformView view{std::vector<int>{},
                          [&numCalls](int i) {
                            ++numCalls;
                            return i;
                          },
                          3, pool.get_executor()};
  EXPECT_TRUE(::ranges::to_vector(view).empty());
  EXPECT_FALSE(view.get().has_value());
  EXPECT_EQ(numCalls, 0);
}

// _____________________________________________________________________________
TEST(AsyncTransformView, invalidNumberOfElementsInFlight) {
  boost::asio::thread_pool pool{1};
  EXPECT_ANY_THROW((AsyncTransformView{integerRange(3u), std::identity{}, 0,
                                       pool.get_executor()}));
}

// _____________________________________________________________________________
TEST(AsyncTransformView, inputIsNotOwnedWhenPassedAsRefView) {
  boost::asio::thread_pool pool{2};
  auto input = ::ranges::to_vector(integerRange(10u));
  // The view only skips the odd elements, the actual input stays untouched,
  // because the view only refers to it.
  auto even = ql::ranges::ref_view{input} |
              ql::views::filter([](size_t i) { return i % 2 == 0; });
  AsyncTransformView view{std::move(even), [](size_t i) { return i + 100; }, 2,
                          pool.get_executor()};
  EXPECT_THAT(::ranges::to_vector(view),
              ElementsAre(100u, 102u, 104u, 106u, 108u));
  EXPECT_THAT(input, ElementsAreArray(::ranges::to_vector(integerRange(10u))));
}

// _____________________________________________________________________________
TEST(AsyncTransformView, moveOnlyElementsAndResults) {
  boost::asio::thread_pool pool{3};
  std::vector<std::unique_ptr<size_t>> input;
  for (size_t i : integerRange(20u)) {
    input.push_back(std::make_unique<size_t>(i));
  }
  // Both the element and the result are move-only, and the result takes over
  // the ownership of the element.
  auto transformation = [](std::unique_ptr<size_t> ptr) {
    *ptr *= 3;
    return std::pair{std::move(ptr), std::string{"x"}};
  };
  AsyncTransformView view{std::move(input), transformation, 3,
                          pool.get_executor()};
  size_t expected = 0;
  for (auto& [ptr, str] : view) {
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(*ptr, 3 * expected);
    EXPECT_EQ(str, "x");
    ++expected;
  }
  EXPECT_EQ(expected, 20u);
}

// _____________________________________________________________________________
TEST(AsyncTransformView, elementsAreTransformedConcurrently) {
  constexpr size_t numInFlight = 3;
  boost::asio::thread_pool pool{numInFlight};
  // Every transformation waits until `numInFlight` transformations are running
  // at the same time. This can only succeed if the view hands that many
  // elements to the pool before it waits for the first result.
  std::mutex mutex;
  std::condition_variable cv;
  size_t numStarted = 0;
  auto transformation = [&](size_t i) {
    std::unique_lock lock{mutex};
    ++numStarted;
    cv.notify_all();
    bool allStarted =
        cv.wait_for(lock, timeout, [&]() { return numStarted >= numInFlight; });
    return std::pair{i, allStarted};
  };
  AsyncTransformView view{integerRange(numInFlight), transformation,
                          numInFlight, pool.get_executor(), numInFlight};
  size_t expected = 0;
  for (auto& [i, allStarted] : view) {
    EXPECT_EQ(i, expected);
    EXPECT_TRUE(allStarted);
    ++expected;
  }
  EXPECT_EQ(expected, numInFlight);
}

// _____________________________________________________________________________
TEST(AsyncTransformView, readsAheadLazilyAndBounded) {
  boost::asio::thread_pool pool{4};
  constexpr size_t numInFlight = 3;
  constexpr size_t numElements = 20;
  // Count how many elements have been read from the input so far.
  size_t numRead = 0;
  auto countedInput =
      integerRange(numElements) | ql::views::transform([&numRead](size_t i) {
        ++numRead;
        return i;
      });
  AsyncTransformView view{std::move(countedInput), std::identity{}, numInFlight,
                          pool.get_executor()};
  // Nothing is read before the first element is requested.
  EXPECT_EQ(numRead, 0);
  size_t numYielded = 0;
  while (auto element = view.get()) {
    EXPECT_EQ(element.value(), numYielded);
    ++numYielded;
    // At most `numInFlight` elements are read before they are yielded, the
    // yielded one included.
    EXPECT_LE(numRead, numYielded - 1 + numInFlight);
    EXPECT_GE(numRead,
              std::min<size_t>(numYielded - 1 + numInFlight, numElements));
  }
  EXPECT_EQ(numYielded, numElements);
  EXPECT_EQ(numRead, numElements);
}

// _____________________________________________________________________________
TEST(AsyncTransformView, exceptionInTransformation) {
  boost::asio::thread_pool pool{2};
  auto transformation = [](size_t i) {
    if (i == 5) {
      throw TestException{"transformation failed"};
    }
    return i;
  };
  for (size_t maxNumElementsInFlight : {1, 3, 10}) {
    AsyncTransformView view{integerRange(10u), transformation,
                            maxNumElementsInFlight, pool.get_executor()};
    // The results before the failing element are yielded normally.
    for (size_t i : integerRange(5u)) {
      auto element = view.get();
      ASSERT_TRUE(element.has_value());
      EXPECT_EQ(element.value(), i);
    }
    EXPECT_THROW(view.get(), TestException);
  }
}

// _____________________________________________________________________________
TEST(AsyncTransformView, exceptionInInput) {
  boost::asio::thread_pool pool{2};
  auto throwingInput = []() {
    return integerRange(10u) | ql::views::transform([](size_t i) {
             if (i == 4) {
               throw TestException{"input failed"};
             }
             return i;
           });
  };
  // With a single element in flight, the first results are yielded before the
  // input throws.
  {
    AsyncTransformView view{throwingInput(), std::identity{}, 1,
                            pool.get_executor()};
    for (size_t i : integerRange(4u)) {
      auto element = view.get();
      ASSERT_TRUE(element.has_value());
      EXPECT_EQ(element.value(), i);
    }
    EXPECT_THROW(view.get(), TestException);
  }
  // With more elements in flight than there are elements before the failing
  // one, the input already throws when the first element is requested.
  {
    AsyncTransformView view{throwingInput(), std::identity{}, 10,
                            pool.get_executor()};
    EXPECT_THROW(view.get(), TestException);
  }
}

// _____________________________________________________________________________
TEST(AsyncTransformView, destructionWithPendingElements) {
  boost::asio::thread_pool pool{2};
  // The transformations are slow, so that several elements are still pending
  // when the view is destroyed. The destructor drops the ones that haven't
  // been started yet and waits for the running ones, because they use the
  // transformation, which is owned by the view.
  std::atomic<size_t> numStarted = 0;
  std::atomic<size_t> numFinished = 0;
  auto transformation = [&numStarted, &numFinished,
                         data = std::make_shared<size_t>(42)](size_t i) {
    ++numStarted;
    std::this_thread::sleep_for(5ms);
    // Touch the state of the transformation after the sleep.
    size_t result = i + *data;
    ++numFinished;
    return result;
  };
  {
    AsyncTransformView view{integerRange(100u), transformation, 5,
                            pool.get_executor()};
    auto element = view.get();
    ASSERT_TRUE(element.has_value());
    EXPECT_EQ(element.value(), 42u);
  }
  // The view has read at most five elements ahead, and every element that was
  // started has also finished before the destructor returned.
  EXPECT_LE(numStarted, 5);
  EXPECT_GE(numStarted, 1);
  EXPECT_EQ(numFinished, numStarted.load());
}

// _____________________________________________________________________________
TEST(AsyncTransformView, nothingOutlivesTheView) {
  // Every element, every result, and the transformation hold a copy of the
  // `token`. Once the view is destroyed, none of them may be alive anymore,
  // even if a runner is still alive (they may refer to resources of the
  // caller, like an allocator).
  auto token = std::make_shared<int>(42);
  auto makeInput = [&token]() {
    return integerRange(20u) |
           ql::views::transform([token](size_t) { return token; });
  };
  auto transformation = [token](std::shared_ptr<int> element) {
    std::this_thread::sleep_for(1ms);
    return element;
  };
  // The copy in the `transformation` above.
  const auto numCopiesOutsideTheView = token.use_count();
  ASSERT_EQ(numCopiesOutsideTheView, 2);

  // The `io_context` is only run after the view is destroyed, so the posted
  // runner outlives the view.
  {
    boost::asio::io_context ctx;
    {
      AsyncTransformView view{makeInput(), transformation, 4,
                              ctx.get_executor()};
      EXPECT_EQ(*view.get().value(), 42);
    }
    EXPECT_EQ(token.use_count(), numCopiesOutsideTheView);
    ctx.run();
    EXPECT_EQ(token.use_count(), numCopiesOutsideTheView);
  }

  // The runners are busy when the view is destroyed.
  boost::asio::thread_pool pool{4};
  for ([[maybe_unused]] size_t i : integerRange(20u)) {
    {
      AsyncTransformView view{makeInput(), transformation, 8,
                              pool.get_executor(), 3};
      EXPECT_EQ(*view.get().value(), 42);
    }
    EXPECT_EQ(token.use_count(), numCopiesOutsideTheView);
  }
}

// _____________________________________________________________________________
TEST(AsyncTransformView, consumerTransformsElementsThatNoRunnerStarted) {
  // The `io_context` is never run, so no runner ever starts. The consumer
  // transforms all the elements itself, in order.
  boost::asio::io_context ctx;
  AsyncTransformView view{integerRange(50u), [](size_t i) { return 3 * i; }, 4,
                          ctx.get_executor()};
  std::vector<size_t> expected;
  for (size_t i : integerRange(50u)) {
    expected.push_back(3 * i);
  }
  EXPECT_THAT(::ranges::to_vector(view), ElementsAreArray(expected));
}

// _____________________________________________________________________________
TEST(AsyncTransformView, numberOfRunnersIsBounded) {
  boost::asio::thread_pool pool{8};
  std::atomic<size_t> numActive = 0;
  std::atomic<size_t> maxActive = 0;
  std::thread::id consumerThread = std::this_thread::get_id();
  std::atomic<size_t> maxActiveOnPool = 0;
  std::atomic<size_t> numActiveOnPool = 0;
  // Raise `max` to `value` if `value` is larger.
  auto updateMax = [](std::atomic<size_t>& max, size_t value) {
    size_t prev = max.load();
    while (value > prev && !max.compare_exchange_weak(prev, value)) {
    }
  };
  auto transformation = [&](size_t i) {
    bool onPool = std::this_thread::get_id() != consumerThread;
    updateMax(maxActive, ++numActive);
    updateMax(maxActiveOnPool,
              onPool ? ++numActiveOnPool : numActiveOnPool.load());
    std::this_thread::sleep_for(1ms);
    if (onPool) {
      --numActiveOnPool;
    }
    --numActive;
    return i;
  };
  for (size_t maxNumRunners : {1, 2, 3}) {
    maxActive = 0;
    maxActiveOnPool = 0;
    AsyncTransformView view{integerRange(200u), transformation, 16,
                            pool.get_executor(), maxNumRunners};
    EXPECT_THAT(::ranges::to_vector(view), SizeIs(200u));
    // At most `maxNumRunners` transformations run on the pool at the same
    // time, plus possibly one on the consumer's thread.
    EXPECT_LE(maxActiveOnPool.load(), maxNumRunners);
    EXPECT_LE(maxActive.load(), maxNumRunners + 1);
  }
}

// _____________________________________________________________________________
TEST(AsyncTransformView, invalidNumberOfRunners) {
  boost::asio::thread_pool pool{1};
  EXPECT_ANY_THROW(
      (AsyncTransformView{integerRange(3u), [](size_t i) { return i; }, 2,
                          pool.get_executor(), 0}));
}

// _____________________________________________________________________________
TEST(AsyncTransformView, globalExecutorAndTypeErasure) {
  // The view can be type-erased via `InputRangeTypeErased`, which makes it
  // movable, and it works with the global executor.
  using View =
      AsyncTransformView<decltype(ql::views::iota(0, 0)), std::negate<>>;
  ad_utility::InputRangeTypeErased<int> erased{
      std::make_unique<View>(ql::views::iota(0, 50), std::negate<>{}, 4,
                             ad_utility::globalExecutor())};
  auto moved = std::move(erased);
  std::vector<int> expected;
  for (int i : ql::views::iota(0, 50)) {
    expected.push_back(-i);
  }
  EXPECT_THAT(::ranges::to_vector(moved), ElementsAreArray(expected));
}

// _____________________________________________________________________________
TEST(AsyncTransformView, runnersEndAfterMaxRunnerDuration) {
  // The `io_context` runs one runner at a time, which makes the number of
  // elements that a single runner transforms observable.
  using View = AsyncTransformView<decltype(integerRange(0u)),
                                  std::function<size_t(size_t)>>;
  for (auto [maxRunnerDuration, numPerRunner] :
       {std::pair{std::chrono::steady_clock::duration{0}, 1u},
        std::pair{std::chrono::steady_clock::duration{1h}, 7u}}) {
    boost::asio::io_context ctx;
    std::atomic<size_t> numTransformed = 0;
    View view{integerRange(20u),
              [&numTransformed](size_t i) {
                ++numTransformed;
                return 2 * i;
              },
              8,
              ctx.get_executor(),
              View::defaultMaxNumRunners,
              maxRunnerDuration};
    // Reads eight elements ahead and posts a runner, which hasn't started yet,
    // so the consumer transforms the first element itself.
    EXPECT_EQ(view.get(), 0u);
    EXPECT_EQ(numTransformed, 1u);
    // A runner transforms one element if its time is up right away, and
    // otherwise all the remaining seven elements that are in flight.
    ASSERT_EQ(ctx.run_one(), 1u);
    EXPECT_EQ(numTransformed, 1u + numPerRunner);
    if (numPerRunner == 1u) {
      // The runner that ended has left the remaining elements to the runner
      // that it posted when it started, which again transforms one element.
      ASSERT_EQ(ctx.run_one(), 1u);
      EXPECT_EQ(numTransformed, 3u);
    }
    // All the results are correct, no matter who transformed them.
    std::vector<size_t> expected;
    for (size_t i : integerRange(19u)) {
      expected.push_back(2 * (i + 1));
    }
    EXPECT_THAT(::ranges::to_vector(view), ElementsAreArray(expected));
    ctx.run();
  }
}

// _____________________________________________________________________________
TEST(AsyncTransformView, shortMaxRunnerDurationOnThreadPool) {
  // Every runner ends after a single element, so the elements are passed
  // from runner to runner, which must neither lose nor duplicate any of them.
  boost::asio::thread_pool pool{4};
  std::atomic<size_t> numTransformed = 0;
  auto transformation = [&numTransformed](size_t i) {
    ++numTransformed;
    return i + 1;
  };
  for ([[maybe_unused]] size_t round : integerRange(20u)) {
    numTransformed = 0;
    AsyncTransformView view{
        integerRange(500u),
        transformation,
        8,
        pool.get_executor(),
        AsyncTransformView<decltype(integerRange(0u)),
                           decltype(transformation)>::defaultMaxNumRunners,
        std::chrono::steady_clock::duration{0}};
    std::vector<size_t> expected;
    for (size_t i : integerRange(500u)) {
      expected.push_back(i + 1);
    }
    EXPECT_THAT(::ranges::to_vector(view), ElementsAreArray(expected));
    EXPECT_EQ(numTransformed, 500u);
  }
}

namespace {
// An executor that throws `std::bad_alloc` whenever a task is submitted to it,
// as if memory ran out. Counts the attempts. Property queries are forwarded to
// the `InnerExecutor`, so that it can be wrapped into a `qlever::Executor`.
template <typename InnerExecutor>
class ThrowingExecutor {
 public:
  ThrowingExecutor(InnerExecutor inner,
                   std::shared_ptr<std::atomic<size_t>> numAttempts)
      : inner_{std::move(inner)}, numAttempts_{std::move(numAttempts)} {}

  // Old-style executor concept (needed for Boost < 1.74, where
  // `ql::any_io_executor` is `boost::asio::executor`).
  boost::asio::execution_context& context() const noexcept {
    return inner_.context();
  }
  void on_work_started() const noexcept {}
  void on_work_finished() const noexcept {}
  template <typename Function, typename Allocator>
  void dispatch(Function&&, const Allocator&) const {
    fail();
  }
  template <typename Function, typename Allocator>
  void post(Function&&, const Allocator&) const {
    fail();
  }
  template <typename Function, typename Allocator>
  void defer(Function&&, const Allocator&) const {
    fail();
  }
  bool operator==(const ThrowingExecutor& other) const noexcept {
    return inner_ == other.inner_;
  }
  bool operator!=(const ThrowingExecutor& other) const noexcept {
    return !(*this == other);
  }

  // New-style executor concept.
  template <typename Function>
  void execute(Function&&) const {
    fail();
  }
  template <typename Property>
  auto require(const Property& p) const
      -> ThrowingExecutor<std::decay_t<decltype(boost::asio::require(
          std::declval<const InnerExecutor&>(), p))>> {
    return {boost::asio::require(inner_, p), numAttempts_};
  }
  template <typename Property>
  auto prefer(const Property& p) const
      -> ThrowingExecutor<std::decay_t<decltype(boost::asio::prefer(
          std::declval<const InnerExecutor&>(), p))>> {
    return {boost::asio::prefer(inner_, p), numAttempts_};
  }
  template <typename Property>
  auto query(const Property& p) const
      -> decltype(boost::asio::query(std::declval<const InnerExecutor&>(), p)) {
    return boost::asio::query(inner_, p);
  }

  // Polling is forwarded to the `InnerExecutor`, so that this can be wrapped
  // into a `qlever::Executor`.
  qlever::ContextPoller poller() const {
    return qlever::GetContextPoller<InnerExecutor>::get(inner_);
  }

 private:
  void fail() const {
    ++*numAttempts_;
    throw std::bad_alloc{};
  }

  InnerExecutor inner_;
  std::shared_ptr<std::atomic<size_t>> numAttempts_;
};
}  // namespace

// _____________________________________________________________________________
TEST(AsyncTransformView, consumerTransformsElementsIfPostingFails) {
  boost::asio::io_context ctx;
  auto numAttempts = std::make_shared<std::atomic<size_t>>(0);
  qlever::Executor executor{ThrowingExecutor{ctx.get_executor(), numAttempts}};
  auto consumerThread = std::this_thread::get_id();
  auto transformation = [consumerThread](size_t i) {
    EXPECT_EQ(std::this_thread::get_id(), consumerThread);
    return 3 * i;
  };
  AsyncTransformView view{integerRange(20u), transformation, 4, executor};
  EXPECT_EQ(view.get(), 0u);
  EXPECT_EQ(*numAttempts, 1u);
  // The failed runner is not counted anymore, so the next read-ahead tries to
  // post a runner again.
  EXPECT_EQ(view.get(), 3u);
  EXPECT_EQ(*numAttempts, 2u);
  std::vector<size_t> expected;
  for (size_t i : integerRange(18u)) {
    expected.push_back(3 * (i + 2));
  }
  EXPECT_THAT(::ranges::to_vector(view), ElementsAreArray(expected));
  EXPECT_EQ(ctx.poll(), 0u);
}
