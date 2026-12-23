//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Raymond Schätzle <schaetzr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <functional>
#include <limits>
#include <memory>
#include <utility>

#include "engine/TransitivePathGraphSearch.h"
#include "engine/operation/TransitivePathBinSearch.h"
#include "engine/operation/TransitivePathHashMap.h"
#include "global/Constants.h"
#include "util/AllocatorTestHelpers.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/GTestHelpers.h"
#include "util/Log.h"

using namespace qlever::graphSearch;
using namespace ::testing;

// Test fixture which prepares TransitivePathGraphSearch testing.
template <typename T>
class GraphSearchTest : public Test {
 protected:
  using AdjacencyList = std::unordered_map<size_t, std::vector<size_t>>;

  const ad_utility::AllocatorWithLimit<Id> allocator_ =
      ad_utility::testing::makeAllocator();
  GraphSearchExecutionParams ep_{
      std::make_shared<ad_utility::CancellationHandle<>>(), allocator_};

  std::vector<T> graphs_;
  // When testing using BinSearchMap, store the data for the startIds and
  // targetIds columns here.
  std::vector<IdColumn> binSearchMapStartIds_;
  std::vector<IdColumn> binSearchMapTargetIds_;

  // Easy-to-read-and-change representation of the graphs that will be tested
  // on. Will be converted to template type T and stored in `graphs_` in the
  // `initializeGraphWrappers()` method.
  const std::vector<AdjacencyList> graphsAdjListRepresentation_ = {
      // Empty graph.
      {},
      // Single node, no edges.
      {{0, {}}},
      // Minimal loop.
      {{0, {0}}},
      // Loop using two nodes.
      {{0, {1}}, {1, {0}}},
      // Two disconnected nodes, each one looping with itself.
      {{0, {0}}, {1, {1}}},
      // "Regular" connected graph with some loops and some not reachable
      // nodes (from 0).
      {{0, {1}},
       {1, {3, 4}},
       {2, {1}},
       {3, {5}},
       {4, {1, 6}},
       {5, {2}},
       {6, {5, 7}},
       {7, {7}},
       {8, {1}}},
      // Graph with skippable node (1).
      {{0, {2, 1}}, {1, {2}}},
      // Graph two paths to a potential target, having different lengths.
      {{0, {1, 4}}, {1, {2}}, {2, {3}}, {4, {3}}},
      // Similar to graph 6, but the potential target node is one after
      // node 2.
      {{0, {1, 2}}, {1, {2}}, {2, {3}}, {3, {}}},
      // Similar to graph 8, but one node longer again.
      {{0, {1, 2}}, {1, {2}}, {2, {3}}, {3, {4}}, {4, {}}},
      // A very long version of graphs 6-9.
      {{0, {1, 7}},
       {1, {2}},
       {2, {3}},
       {3, {4}},
       {4, {5}},
       {5, {6}},
       {6, {}},
       {7, {3}}},
  };

  // Create a set that contains some Ids with the given size_t values.
  Set initializeSet(const std::vector<size_t>& values) {
    Set returned{allocator_};
    for (size_t idx : values) {
      returned.insert(Id::makeFromInt(idx));
    }
    return returned;
  }

  // Match the result of a graph search that contains exactly the Ids with the
  // given size_t values, each of them once and in any order.
  static auto containsNodes(const std::vector<size_t>& values) {
    std::vector<Id> ids;
    for (size_t idx : values) {
      ids.push_back(Id::makeFromInt(idx));
    }
    return ::testing::UnorderedElementsAreArray(ids);
  }

  GraphSearchTest() { initializeGraphsWrappers(); }

 private:
  // Initialize the `graphs_` list, depending on which type is currently used
  // for template T.
  void initializeGraphsWrappers() {
    // If a third wrapper (next to `HashMapWrapper` and `BinSearchMap`) is
    // introduced, specialized creation thereof will be necessary here.
    if constexpr (std::is_same_v<T, HashMapWrapper>) {
      for (const AdjacencyList& adjList : graphsAdjListRepresentation_) {
        HashMapWrapper::Map map(allocator_);
        for (const auto& pair : adjList) {
          map.insert_or_assign(Id::makeFromInt(pair.first),
                               this->initializeSet(pair.second));
        }
        graphs_.push_back(HashMapWrapper(map, allocator_));
      }
    } else {
      static_assert(std::is_same_v<T, BinSearchMap>);

      binSearchMapStartIds_.reserve(graphsAdjListRepresentation_.size());
      binSearchMapTargetIds_.reserve(graphsAdjListRepresentation_.size());

      for (const AdjacencyList& adjList : graphsAdjListRepresentation_) {
        // Create new storage on the heap for a new BinSearchMap's startId and
        // targetId columns.
        binSearchMapStartIds_.push_back(IdColumn());
        binSearchMapTargetIds_.push_back(IdColumn());
        auto& startIds = binSearchMapStartIds_.back();
        auto& targetIds = binSearchMapTargetIds_.back();

        auto keys = ::ranges::to_vector(
            adjList | ql::views::transform(ad_utility::first));
        ql::ranges::sort(keys);

        for (const size_t startNode : keys) {
          for (const size_t targetNode : adjList.at(startNode)) {
            startIds.push_back(Id::makeFromInt(startNode));
            targetIds.push_back(Id::makeFromInt(targetNode));
          }
        }
        graphs_.push_back(BinSearchMap(ConstIdColumnRef(startIds),
                                       ConstIdColumnRef(targetIds)));
      }
    }
  }
};

// If another wrapper for graphs is to be introduced, add it here as well as
// in `GraphSearchTest::initializeGraphsWrappers()`.
using graphSearchTestTypes = Types<HashMapWrapper, BinSearchMap>;
TYPED_TEST_SUITE(GraphSearchTest, graphSearchTestTypes);
// _____________________________________________________________________________
TYPED_TEST(GraphSearchTest, graphSearchWithoutTarget) {
  // For all graph examples, construct the expected returned sets.
  std::vector<std::vector<size_t>> expected = {
      {0}, {0}, {0}, {0, 1}, {0}, {0, 1, 2, 3, 4, 5, 6, 7}, {0, 1, 2}};

  // Iterate over all graphs and check if the graph search returns the right
  // values.
  for (size_t i = 0; i < expected.size(); i++) {
    GraphSearchProblem<TypeParam> gsp(this->graphs_.at(i), Id::makeFromInt(0),
                                      std::optional<Id>(), 0,
                                      std::numeric_limits<size_t>::max());
    EXPECT_THAT(runOptimalGraphSearch(gsp, this->ep_),
                this->containsNodes(expected.at(i)));
  }
}

// Test that several graph searches (with and without a target, in different
// graphs) can share their `GraphSearchBuffers`.
TYPED_TEST(GraphSearchTest, graphSearchWithSharedBuffers) {
  std::vector<std::vector<size_t>> expected = {
      {0}, {0}, {0}, {0, 1}, {0}, {0, 1, 2, 3, 4, 5, 6, 7}, {0, 1, 2}};
  GraphSearchBuffers buffers{this->allocator_};
  // Run all the searches twice, such that each of the graphs is also searched
  // after the largest one.
  for (size_t i = 0; i < 2 * expected.size(); i++) {
    size_t graphIndex = i % expected.size();
    GraphSearchProblem<TypeParam> gsp(this->graphs_.at(graphIndex),
                                      Id::makeFromInt(0), std::optional<Id>(),
                                      0, std::numeric_limits<size_t>::max());
    EXPECT_THAT(runOptimalGraphSearch(gsp, this->ep_, buffers),
                this->containsNodes(expected.at(graphIndex)));
    EXPECT_TRUE(buffers.stack_.empty());
    EXPECT_TRUE(buffers.marks_.empty());

    // The search for a target stops as soon as it has found the target, and
    // also has to leave the buffers empty.
    gsp.targetNode_ = Id::makeFromInt(0);
    EXPECT_THAT(runOptimalGraphSearch(gsp, this->ep_, buffers),
                this->containsNodes({0}));
    EXPECT_TRUE(buffers.stack_.empty());
    EXPECT_TRUE(buffers.marks_.empty());
  }
}

// Test that `GraphSearchBuffers::clear` keeps the memory of the hash set only
// if the hash set is not much larger than its contents.
TEST(GraphSearchBuffers, clear) {
  GraphSearchBuffers buffers{ad_utility::testing::makeAllocator()};
  auto fill = [&buffers](size_t numElements) {
    for (size_t i = 0; i < numElements; ++i) {
      buffers.marks_.insert(Id::makeFromInt(i));
      buffers.stack_.push_back(Id::makeFromInt(i));
    }
  };
  fill(4 * GraphSearchBuffers::MAX_CAPACITY_TO_KEEP);
  size_t largeBucketCount = buffers.marks_.bucket_count();
  buffers.clear();
  EXPECT_TRUE(buffers.marks_.empty());
  EXPECT_TRUE(buffers.stack_.empty());
  EXPECT_EQ(buffers.marks_.bucket_count(), largeBucketCount);

  fill(10);
  buffers.clear();
  EXPECT_TRUE(buffers.marks_.empty());
  EXPECT_TRUE(buffers.stack_.empty());
  EXPECT_LT(buffers.marks_.bucket_count(), largeBucketCount);
}

// _____________________________________________________________________________
TYPED_TEST(GraphSearchTest, graphSearchWithoutTargetWithLimit) {
  // Organize each test case into a neat struct to hold the expected values.
  struct TestVal {
    size_t graphNumber_;
    size_t minDist_;
    size_t maxDist_;
    std::vector<size_t> expected_;
  };
  std::array<TestVal, 13> tests = {
      TestVal(0, 0, 100, {0}), TestVal(1, 0, 100, {0}), TestVal(1, 1, 10, {}),
      TestVal(2, 0, 10, {0}), TestVal(2, 10, 11, {0}), TestVal(3, 0, 1, {1, 0}),
      TestVal(3, 1, 1, {1}), TestVal(4, 0, 100, {0}),
      TestVal(5, 1, 2, {1, 4, 3}), TestVal(5, 10, 100, {1, 2, 3, 4, 5, 6, 7}),
      TestVal(2, 10001, 1000001, {0}),
      // The following will set the `skipStartNodeInitially` flag and call BFS
      // without limits.
      TestVal(3, 1, std::numeric_limits<size_t>::max(), {0, 1}),
      TestVal(7, 1, std::numeric_limits<size_t>::max(), {1, 2, 3, 4})};

  for (const TestVal& test : tests) {
    GraphSearchProblem<TypeParam> gsp(this->graphs_.at(test.graphNumber_),
                                      Id::makeFromInt(0), std::optional<Id>(),
                                      test.minDist_, test.maxDist_);

    EXPECT_THAT(runOptimalGraphSearch(gsp, this->ep_),
                this->containsNodes(test.expected_));
  }
}
// _____________________________________________________________________________
TYPED_TEST(GraphSearchTest, graphSearchWithTarget) {
  struct TestVal {
    size_t graphNumber_;
    size_t target_;
    std::vector<size_t> expected_;
  };
  std::array<TestVal, 10> tests = {TestVal(0, 0, {0}), TestVal(0, 1, {}),
                                   TestVal(1, 0, {0}), TestVal(1, 1, {}),
                                   TestVal(2, 0, {0}), TestVal(3, 0, {0}),
                                   TestVal(3, 1, {1}), TestVal(4, 1, {}),
                                   TestVal(5, 7, {7}), TestVal(5, 8, {})};

  for (const TestVal& test : tests) {
    GraphSearchProblem<TypeParam> gsp(
        this->graphs_.at(test.graphNumber_), Id::makeFromInt(0),
        Id::makeFromInt(test.target_), 0, std::numeric_limits<size_t>::max());

    EXPECT_THAT(runOptimalGraphSearch(gsp, this->ep_),
                this->containsNodes(test.expected_))
        << "Failure at graph " << test.graphNumber_ << ", trying to find node "
        << test.target_ << ".";
  }
}

// _____________________________________________________________________________
TYPED_TEST(GraphSearchTest, graphSearchWithTargetWithLimit) {
  struct TestVal {
    size_t graphNumber_;
    size_t target_;
    size_t minDist_;
    size_t maxDist_;
    std::vector<size_t> expected_;
  };
  std::array<TestVal, 20> tests = {
      TestVal(0, 0, 0, 10, {0}), TestVal(0, 0, 10, 100, {}),
      TestVal(1, 0, 0, 100, {0}), TestVal(1, 1, 0, 100, {}),
      TestVal(2, 0, 100, 200, {0}), TestVal(3, 1, 0, 0, {}),
      TestVal(3, 0, 100, 100, {0}), TestVal(4, 1, 0, 1000, {}),
      TestVal(5, 8, 0, 10000, {}), TestVal(5, 7, 100, 999, {7}),
      TestVal(5, 0, 1, 100, {}), TestVal(5, 4, 5, 1000, {4}),
      TestVal(6, 2, 0, 1, {2}), TestVal(7, 3, 0, 2, {3}),
      TestVal(2, 0, 100, 100, {0}), TestVal(8, 3, 0, 2, {3}),
      TestVal(9, 4, 0, 3, {4}), TestVal(10, 6, 0, 5, {6}),
      // The following will set the `skipStartNodeInitially` flag and call DFS
      // without limits.
      TestVal(2, 0, 1, std::numeric_limits<size_t>::max(), {0}),
      TestVal(5, 0, 1, std::numeric_limits<size_t>::max(), {})};

  for (const TestVal& test : tests) {
    GraphSearchProblem<TypeParam> gsp(
        this->graphs_.at(test.graphNumber_), Id::makeFromInt(0),
        Id::makeFromInt(test.target_), test.minDist_, test.maxDist_);

    EXPECT_THAT(runOptimalGraphSearch(gsp, this->ep_),
                this->containsNodes(test.expected_))
        << "Failure at graph " << test.graphNumber_ << ", trying to find node "
        << test.target_ << " in distance limits " << test.minDist_ << " to "
        << test.maxDist_ << ".";
  }
}

// ___________________________________________________________________________
TEST(GraphSearchTestExtraTests, cancellationCheck) {
  // Test that the log message created in
  // `GraphSearchExecutionParams.checkCancellation()` when a cancellation is
  // received will be logged.
  ENFORCE_LOG_LEVEL_OR_SKIP(DEBUG);

  const ad_utility::AllocatorWithLimit<Id> allocator =
      ad_utility::testing::makeAllocator();
  GraphSearchExecutionParams ep(
      std::make_shared<ad_utility::CancellationHandle<>>(), allocator);

  auto [cleanup, stream] = setGlobalLoggingStreamToStringStream();

  // Trigger a `CHECK_WINDOW_MISSED` cancellation state which will make the
  // handle's watchdog write logs containing the algorithmName specified in
  // checkCancellation.
  // The first step of the watchdog is run immediately, the second one by
  // running the scheduled task.
  absl::AnyInvocable<void()> nextStep;
  ad_utility::CancellationHandle<>::registerWatchDog(
      ep.cancellationHandle_,
      [&nextStep](std::chrono::milliseconds, absl::AnyInvocable<void()> task) {
        nextStep = std::move(task);
      });
  ASSERT_TRUE(nextStep);
  std::invoke(std::exchange(nextStep, nullptr));
  ep.checkCancellation("TEST");

  EXPECT_THAT(
      stream.str(),
      HasSubstr(
          "The TEST graph search algorithm received a cancellation signal."));
}
