//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Raymond Schätzle <schaetzr@informatik.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_TRANSITIVEPATHGRAPHSEARCH_H
#define QLEVER_SRC_ENGINE_TRANSITIVEPATHGRAPHSEARCH_H

#include <absl/cleanup/cleanup.h>

#include <limits>
#include <optional>

#include "engine/sparqlExpressions/SparqlExpressionTypes.h"
#include "global/Id.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/HashSet.h"

namespace qlever::graphSearch {
// The result of a graph search: The distinct nodes that were found, in the
// order in which the search has found them.
using ReachableNodes = sparqlExpression::VectorWithMemoryLimit<Id>;

// Helper struct that combines all possible values necessary for the
// graph search algorithms contained in this namespace. Improves
// readability of functions' signatures.
template <typename T>
struct GraphSearchProblem {
  // Adjacency-list representation of the graph.
  T& edges_;

  // The node where the graph search shall start from.
  Id startNode_;

  // Optional `Id` which may contain a target to which a transitive path shall
  // be found.
  std::optional<Id> targetNode_;

  // The minimum distance which shall be between `startNode_` and `targetNode_`
  // (inclusive).
  size_t minDist_;

  // The maximum distance which shall be between `startNode_` and
  // `targetNode_` (inclusive).
  size_t maxDist_;
};

// Store allocator and cancellationHandle which need to be passed to the graph
// search algorithms by their caller.
struct GraphSearchExecutionParams {
  // Used to communicate cancellation signals between objects.
  ad_utility::SharedCancellationHandle cancellationHandle_;
  // Used to allocate limited memory for new data structures.
  const ad_utility::AllocatorWithLimit<Id>& allocator_;

  // Check if a signal to cancel computation was sent, and if yes, throw
  // a CancellationException containing info about the currently running
  // algorithm.
  void checkCancellation(
      std::string_view algorithmName,
      ad_utility::source_location location = AD_CURRENT_SOURCE_LOC()) const {
    cancellationHandle_->throwIfCancelled(location, [algorithmName]() {
      return absl::StrCat(
          "The ", algorithmName,
          " graph search algorithm received a cancellation signal.");
    });
  }
};

// The internal data structures of a graph search. A transitive path operation
// typically runs many searches in the same graph (one per start node), which
// can all use the same `GraphSearchBuffers`. This avoids to allocate and grow
// the data structures again for each of the searches, which otherwise takes a
// considerable part of the time of many small searches.
class GraphSearchBuffers {
 public:
  // See `clear`.
  static constexpr size_t MAX_CAPACITY_TO_KEEP = size_t{1} << 16;

  // The nodes that still have to be visited.
  sparqlExpression::VectorWithMemoryLimit<Id> stack_;
  // The nodes that have already been visited.
  ad_utility::HashSetWithMemoryLimit<Id> marks_;

  explicit GraphSearchBuffers(
      const ad_utility::AllocatorWithLimit<Id>& allocator)
      : stack_{allocator}, marks_{allocator} {}

  // Make the buffers empty for the next search.
  void clear() {
    stack_.clear();
    // Clearing a hash set is linear in its capacity, so only reuse the hash
    // set if it is small (clearing it then takes at most a few microseconds),
    // or not much larger than what the previous search needed. Otherwise a
    // single large search would make all following small searches expensive.
    if (marks_.bucket_count() > 8 * marks_.size() + MAX_CAPACITY_TO_KEEP) {
      marks_ = ad_utility::HashSetWithMemoryLimit<Id>{marks_.get_allocator()};
    } else {
      marks_.clear();
    }
  }
};

// Depth-first search inside the given graph. If `searchForTarget` is true,
// returns only the target node (if reachable). Otherwise, returns all nodes
// reachable from the start node. The `buffers` have to be empty and are empty
// again afterwards.
template <typename T, bool searchForTarget>
ReachableNodes depthFirstSearch(const GraphSearchProblem<T>& gsp,
                                const GraphSearchExecutionParams& ep,
                                GraphSearchBuffers& buffers,
                                bool skipStartNodeInitially = false) {
  ReachableNodes connectedNodes{ep.allocator_};

  // Saving the value of `gsp.targetNode_` removes the `.has_value()` check each
  // iteration and therefore improves runtime.
  Id targetNode;
  if constexpr (searchForTarget) {
    AD_CORRECTNESS_CHECK(gsp.targetNode_.has_value());
    targetNode = gsp.targetNode_.value();
  }

  auto& stack = buffers.stack_;
  auto& marks = buffers.marks_;
  // Also clear the buffers if the search is left via an exception (for example
  // on cancellation).
  absl::Cleanup clearBuffers{[&buffers]() { buffers.clear(); }};

  // Each node is added to `marks`, and thus to the `stack` and to
  // `connectedNodes`, only once. Marking the nodes before they are added to
  // the `stack` (and not when they are taken from it) keeps the `stack` small,
  // because most of the edges of a typical graph lead to nodes that have
  // already been found.
  auto addToStackIfNew = [&stack, &marks](Id node) {
    if (marks.insert(node).second) {
      stack.push_back(node);
    }
  };

  // Skip start node, improves performance for "+" operator.
  if (skipStartNodeInitially) {
    for (Id successor : gsp.edges_.successors(gsp.startNode_)) {
      addToStackIfNew(successor);
    }
  } else {
    addToStackIfNew(gsp.startNode_);
  }

  while (!stack.empty()) {
    ep.checkCancellation("Depth-first search");
    Id node = stack.back();
    stack.pop_back();

    if constexpr (searchForTarget) {
      if (node == targetNode) {
        connectedNodes.push_back(node);
        // Stop the search once target found, no further processing necessary.
        break;
      }
    } else {
      connectedNodes.push_back(node);
    }

    const auto& successors = gsp.edges_.successors(node);
    for (Id successor : successors) {
      addToStackIfNew(successor);
    }
  }
  return connectedNodes;
}

// Depth-first search inside the given graph, respecting minimum and maximum
// distance constraints. If `searchForTarget` is true, returns only the target
// node (if reachable within the distance constraints). Otherwise, returns all
// reachable nodes within the distance constraints.
template <typename T, bool searchForTarget>
ReachableNodes depthFirstSearchWithLimit(const GraphSearchProblem<T>& gsp,
                                         const GraphSearchExecutionParams& ep) {
  ReachableNodes connectedNodes{ep.allocator_};

  // Saving the value of `gsp.targetNode_` removes the `.has_value()` check each
  // iteration and therefore improves runtime.
  Id targetNode;
  if constexpr (searchForTarget) {
    AD_CORRECTNESS_CHECK(gsp.targetNode_.has_value());
    targetNode = gsp.targetNode_.value();
  }

  sparqlExpression::VectorWithMemoryLimit<std::pair<Id, size_t>> stack{
      ep.allocator_.as<std::pair<Id, size_t>>()};
  ad_utility::HashMapWithMemoryLimit<Id, size_t> marks{ep.allocator_};

  stack.emplace_back(gsp.startNode_, 0);

  while (!stack.empty()) {
    ep.checkCancellation("Depth-first search (with limits)");

    auto [node, dist] = stack.back();
    stack.pop_back();

    if (gsp.minDist_ <= dist) {
      if (gsp.maxDist_ < dist) {
        continue;
      }
      // Always mark the lowest distance.
      auto [it, wasInserted] = marks.try_emplace(node, dist);
      if (!wasInserted && it->second > dist) {
        it->second = dist;
      }

      if constexpr (searchForTarget) {
        if (targetNode == node) {
          // Target found, we can terminate DFS.
          connectedNodes.push_back(node);
          break;
        }
      } else if (wasInserted) {
        // A node can be visited several times (at a shorter distance than
        // before), but is part of the result only once.
        connectedNodes.push_back(node);
      }
    }

    const auto& successors = gsp.edges_.successors(node);
    for (const Id& successor : successors) {
      // We re-check already marked nodes if we visit them at a shorter distance
      // than before.
      auto it = marks.find(successor);
      if (it == marks.end() || it->second > dist + 1) {
        stack.emplace_back(successor, dist + 1);
      }
    }
  }
  return connectedNodes;
}

// Check the given graph search problem and run the appropriate
// algorithm.
// Return only the target node, if it was given and is reachable. Otherwise,
// return all reachable nodes. If limits were given, only nodes inside that
// limit are contained. The `buffers` have to be empty and are empty again
// afterwards.
template <typename T>
ReachableNodes runOptimalGraphSearch(const GraphSearchProblem<T>& gsp,
                                     const GraphSearchExecutionParams& ep,
                                     GraphSearchBuffers& buffers) {
  // Use the distance-limited DFS variant if the limits differ from the
  // defaults (minDist=0, maxDist=size_t::max).
  bool usesLimits =
      gsp.minDist_ != 0 || gsp.maxDist_ != std::numeric_limits<size_t>::max();
  bool targetHasValue = gsp.targetNode_.has_value();
  bool skipStartNodeInitially =
      gsp.minDist_ == 1 && gsp.maxDist_ == std::numeric_limits<size_t>::max();

  if (usesLimits && !skipStartNodeInitially) {
    if (targetHasValue) {
      return depthFirstSearchWithLimit<T, true>(gsp, ep);
    }
    return depthFirstSearchWithLimit<T, false>(gsp, ep);
  }
  if (targetHasValue) {
    return depthFirstSearch<T, true>(gsp, ep, buffers, skipStartNodeInitially);
  }
  return depthFirstSearch<T, false>(gsp, ep, buffers, skipStartNodeInitially);
}

// Same as above, but for a single search that doesn't share its buffers.
template <typename T>
ReachableNodes runOptimalGraphSearch(const GraphSearchProblem<T>& gsp,
                                     const GraphSearchExecutionParams& ep) {
  GraphSearchBuffers buffers{ep.allocator_};
  return runOptimalGraphSearch(gsp, ep, buffers);
}
}  // namespace qlever::graphSearch

#endif  // QLEVER_SRC_ENGINE_TRANSITIVEPATHGRAPHSEARCH_H
