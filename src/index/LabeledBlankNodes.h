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

#include <absl/hash/hash.h>

#include <cstddef>
#include <string>
#include <string_view>
#include <utility>

#include "global/Id.h"
#include "util/ContainersWithAllocator.h"

namespace labeledBlankNodes::detail {
// Hash and equality for keys `std::pair<Key, std::string>` that also accept a
// `std::pair<Key, std::string_view>`, so that lookups don't have to allocate a
// `std::string`.
template <typename Key>
struct Hash {
  using is_transparent = void;
  size_t operator()(const std::pair<Key, std::string_view>& key) const {
    return absl::HashOf(key.first, key.second);
  }
};
template <typename Key>
struct Equal {
  using is_transparent = void;
  bool operator()(const std::pair<Key, std::string_view>& a,
                  const std::pair<Key, std::string_view>& b) const {
    return a == b;
  }
};
}  // namespace labeledBlankNodes::detail

// The blank nodes that `BNODE` with an argument has created, keyed by a pair of
// a `Key` that identifies the solution (a solution token, which is an `Id`, or
// a row index) and the argument (the label). `BNODE` has to return the same
// blank node for the same label within one solution, see
// `BlankNodeExpression.cpp` for details. Look up a `std::pair{key, label}` with
// a `std::string_view` label, so that no string is allocated.
template <typename Key>
using LabeledBlankNodes =
    qlm::flat_hash_map<std::pair<Key, std::string>, Id,
                       labeledBlankNodes::detail::Hash<Key>,
                       labeledBlankNodes::detail::Equal<Key>>;

#endif  // QLEVER_SRC_INDEX_LABELEDBLANKNODES_H
