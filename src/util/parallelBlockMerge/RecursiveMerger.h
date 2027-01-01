// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RECURSIVEMERGER_H
#define QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RECURSIVEMERGER_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

#include "backports/span.h"
#include "util/Exception.h"
#include "util/UninitializedAllocator.h"

namespace ad_utility::parallelBlockMerge::detail {

// Merge many short sorted sequences that are completely in memory. This is an
// alternative to merging them with a heap, for thousands of sequences whose
// elements are expensive to compare:
//
// 1. The sequences are merged by divide and conquer (merge the first half,
//    merge the second half, then merge the two results). All but the topmost
//    levels of this recursion only touch a small number of elements that fit
//    into the caches of a single core. A heap in contrast compares elements
//    from arbitrary sequences with each other all the time, and with thousands
//    of sequences almost every such comparison is a cache miss.
// 2. Elements that are found to be identical (see the constructor) are
//    linked together and from then on take part in the merge as a single
//    element. If the same element occurs in many of the sequences, this saves
//    most of its comparisons.
//
// NOTE: The elements themselves are neither moved nor copied, so they have to
// outlive this object.
template <typename Element>
class RecursiveMerger {
 private:
  using Index = uint32_t;
  static constexpr Index noNext = std::numeric_limits<Index>::max();
  // An element, and the index of the next element that is identical to it.
  struct Node {
    const Element* element_;
    Index next_;
  };
  // A list of identical elements, given by the indices of its first and its
  // last node. The first element is stored directly, because it is what the
  // merge compares.
  struct Group {
    const Element* element_;
    Index first_;
    Index last_;
  };
  using Sequences = std::vector<ql::span<const Element>>;

  ad_utility::UninitializedVector<Node> nodes_;
  // The merged result, in the first `numGroups_` elements.
  ad_utility::UninitializedVector<Group> groups_;
  size_t numGroups_ = 0;
  // The position of `next()`: the current group, and the current node in it.
  size_t currentGroup_ = 0;
  Index currentNode_ = noNext;

 public:
  // The memory that this class requires per element while it merges.
  static constexpr size_t numBytesPerElement = sizeof(Node) + 2 * sizeof(Group);

  // Merge the `sequences`, none of which may be empty. They have to be sorted
  // with respect to `less`. The `areIdentical` is a cheap check that may only
  // return `true` for elements which are equal with respect to `less`. It may
  // return `false` for equal elements, which are then not linked.
  template <typename Less, typename AreIdentical>
  RecursiveMerger(const Sequences& sequences, const Less& less,
                  const AreIdentical& areIdentical) {
    if (sequences.empty()) {
      return;
    }
    // The index in `nodes_` of the first element of each of the `sequences`.
    std::vector<size_t> offsets;
    offsets.reserve(sequences.size());
    size_t numElements = 0;
    for (const auto& sequence : sequences) {
      AD_CONTRACT_CHECK(!sequence.empty());
      offsets.push_back(numElements);
      numElements += sequence.size();
    }
    AD_CONTRACT_CHECK(numElements < noNext);
    nodes_.resize(numElements);
    groups_.resize(numElements);
    ad_utility::UninitializedVector<Group> buffer(numElements);

    // Merge the sequences with the indices `[begin, end)`, write the result to
    // `target` (starting at the offset of the first of these sequences), and
    // return its size. The `buffer` is overwritten.
    auto merge = [&](const auto& self, size_t begin, size_t end, Group* target,
                     Group* buffer) -> size_t {
      const size_t offset = offsets[begin];
      Group* out = target + offset;
      if (end - begin == 1) {
        auto index = static_cast<Index>(offset);
        for (const Element& element : sequences[begin]) {
          nodes_[index] = Node{&element, noNext};
          *out++ = Group{&element, index, index};
          ++index;
        }
        return sequences[begin].size();
      }
      const size_t middle = begin + (end - begin) / 2;
      const Group* a = buffer + offset;
      const Group* endA = a + self(self, begin, middle, buffer, target);
      const Group* b = buffer + offsets[middle];
      const Group* endB = b + self(self, middle, end, buffer, target);
      while (a != endA && b != endB) {
        if (areIdentical(*a->element_, *b->element_)) {
          nodes_[a->last_].next_ = b->first_;
          *out++ = Group{a->element_, a->first_, b->last_};
          ++a;
          ++b;
        } else if (less(*b->element_, *a->element_)) {
          *out++ = *b++;
        } else {
          *out++ = *a++;
        }
      }
      out = std::copy(a, endA, out);
      out = std::copy(b, endB, out);
      return static_cast<size_t>(out - (target + offset));
    };
    numGroups_ =
        merge(merge, 0, sequences.size(), groups_.data(), buffer.data());
    currentNode_ = groups_[0].first_;
  }

  // Return the next element of the result, there must be one (see `empty`).
  // Elements that are linked are returned directly one after the other.
  const Element& next() {
    const Node& node = nodes_[currentNode_];
    currentNode_ = node.next_;
    if (currentNode_ == noNext && ++currentGroup_ < numGroups_) {
      currentNode_ = groups_[currentGroup_].first_;
    }
    return *node.element_;
  }

  // Return true iff `next()` has returned all the elements.
  bool empty() const { return currentNode_ == noNext; }
};

}  // namespace ad_utility::parallelBlockMerge::detail

#endif  // QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RECURSIVEMERGER_H
