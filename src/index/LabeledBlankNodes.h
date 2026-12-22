// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_LABELEDBLANKNODES_H
#define QLEVER_SRC_INDEX_LABELEDBLANKNODES_H

#include <absl/functional/function_ref.h>
#include <absl/hash/hash.h>

#include <cstddef>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "global/Id.h"
#include "util/Algorithm.h"
#include "util/ContainersWithAllocator.h"
#include "util/StringWithAllocator.h"

namespace labeledBlankNodes::detail {
// A label that is allocated via a `qlm::Allocator`. This is a class and not a
// plain `qlm::string`, because `std::pair` (the value type of the map below)
// checks whether its members are default-constructible, which is a hard error
// for a `qlm::string`, because its allocator has no default constructor.
class Label {
  qlm::string label_;

 public:
  explicit Label(qlm::string label) : label_{std::move(label)} {}
  operator std::string_view() const { return label_; }
};

// Hash and equality for `Label` keys that also accept a `std::string_view`, so
// that lookups don't have to allocate a string.
struct LabelHash {
  using is_transparent = void;
  size_t operator()(std::string_view label) const {
    return absl::HashOf(label);
  }
};
struct LabelEqual {
  using is_transparent = void;
  bool operator()(std::string_view a, std::string_view b) const {
    return a == b;
  }
};
}  // namespace labeledBlankNodes::detail

// The blank nodes that `BNODE` with an argument has created, keyed by the
// argument (the label) and a `Key` that identifies the solution (a solution
// token, which is an `Id`, or a row index). `BNODE` has to return the same
// blank node for the same label within one solution, see
// `BlankNodeExpression.cpp` for details.
//
// There are usually very few distinct labels, but many solutions, so each label
// is stored only once, in an outer map that maps it to the blank nodes for that
// label. All memory is allocated via the given allocator.
//
// TODO: With a different label for each solution (e.g. `BNODE(STR(?x))` in two
// consecutive `BIND`s), each label gets an inner map of its own, which needs
// several times the memory and more time than a single map keyed by the pair
// of key and label. Choose between the two layouts depending on the number of
// labels.
template <typename Key>
class LabeledBlankNodes {
  using BlankNodesForLabel = qlm::flat_hash_map<Key, Id>;
  qlm::flat_hash_map<labeledBlankNodes::detail::Label, BlankNodesForLabel,
                     labeledBlankNodes::detail::LabelHash,
                     labeledBlankNodes::detail::LabelEqual>
      blankNodes_;

  // Return the key with which `label` is looked up in `blankNodes_`.
  auto makeLookupKey(std::string_view label) const {
#if !defined(QLEVER_HAS_BOOST_UNORDERED_FLAT) && \
    !defined(__cpp_lib_generic_unordered_lookup)
    // Without heterogeneous lookup (added in C++20), the `std::unordered_map`
    // can only look up a `key_type` (see `backports/unordered.h`), which needs
    // the allocator.
    return labeledBlankNodes::detail::Label{
        qlm::string{label, blankNodes_.get_allocator()}};
#else
    return label;
#endif
  }

 public:
  explicit LabeledBlankNodes(const qlm::Allocator<char>& allocator)
      : blankNodes_{allocator} {}

  // Return the blank node for `key` and `label`, or `std::nullopt` if there is
  // none.
  std::optional<Id> getIfPresent(const Key& key, std::string_view label) const {
    auto forLabel = ad_utility::findOptional(blankNodes_, makeLookupKey(label));
    if (!forLabel.has_value()) {
      return std::nullopt;
    }
    auto blankNode = ad_utility::findOptional(forLabel.value(), key);
    return blankNode.has_value() ? std::optional{blankNode.value()}
                                 : std::nullopt;
  }

  // Return the blank node for `key` and `label`. If there is none, store and
  // return the result of `makeBlankNode`.
  Id getOrCreate(const Key& key, std::string_view label,
                 absl::FunctionRef<Id()> makeBlankNode) {
    auto forLabel = blankNodes_.find(makeLookupKey(label));
    if (forLabel == blankNodes_.end()) {
      auto allocator = blankNodes_.get_allocator();
      forLabel = blankNodes_
                     .try_emplace(labeledBlankNodes::detail::Label{qlm::string{
                                      label, allocator}},
                                  BlankNodesForLabel{allocator})
                     .first;
    }
    auto& blankNodes = forLabel->second;
    if (auto it = blankNodes.find(key); it != blankNodes.end()) {
      return it->second;
    }
    Id blankNode = makeBlankNode();
    blankNodes.emplace(key, blankNode);
    return blankNode;
  }

  // Remove all blank nodes and labels.
  void clear() { blankNodes_.clear(); }

  // Remove all blank nodes, but keep the labels if there are only few of them.
  // This is cheaper than `clear` when the same few labels are used again
  // afterwards (e.g. `BNODE("a")` for each group of a GROUP BY), because their
  // maps are not freed and allocated again.
  void clearBlankNodesKeepLabels() {
    // Nothing to do when `BNODE(label)` is not used, which is the common case
    // (the `GroupBy` calls this function for each group).
    if (blankNodes_.empty()) {
      return;
    }
    // Bounds the memory of labels that are not used again (e.g. `BNODE(?x)`
    // with a different label for each group).
    static constexpr size_t maxNumLabelsToKeep = 16;
    if (blankNodes_.size() > maxNumLabelsToKeep) {
      clear();
      return;
    }
    for (auto& [label, blankNodes] : blankNodes_) {
      blankNodes.clear();
    }
  }
};

#endif  // QLEVER_SRC_INDEX_LABELEDBLANKNODES_H
