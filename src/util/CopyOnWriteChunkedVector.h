// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_COPYONWRITECHUNKEDVECTOR_H
#define QLEVER_SRC_UTIL_COPYONWRITECHUNKEDVECTOR_H

#include <algorithm>
#include <cstddef>
#include <utility>
#include <variant>
#include <vector>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "util/CopyOnWritePtr.h"
#include "util/Exception.h"

namespace ad_utility {

// A vector of `T` that stores its elements in chunks of `ChunkSize` elements,
// each held via a `CopyOnWritePtr`. Copying the vector therefore only copies
// one pointer per chunk, and a mutation clones only the chunk that it touches
// (and only if that chunk is shared with a copy). This is the building block
// for large arrays of which a snapshot is taken after each mutation, but where
// each mutation only touches few elements.
//
// Elements can only be added and removed at the end. All chunks except the
// last one therefore have exactly `ChunkSize` elements, no chunk is empty, and
// the access by index takes constant time.
//
// NOTE: Copies and mutations must be synchronized externally, see the
// IMPORTANT note for `CopyOnWritePtr`. Reading via a copy is safe concurrently
// with mutations of another copy. Reading and mutating the same instance
// concurrently is a data race, as for any standard container.
//
// A vector can also be created as a view of elements that are owned by someone
// else (see `borrow`). Its chunks then refer to these elements until they are
// mutated for the first time. A vector of which only few chunks are ever
// mutated then costs only little memory in addition to the borrowed elements.
template <typename T, size_t ChunkSize = 512>
class CopyOnWriteChunkedVector {
  static_assert(ChunkSize > 0);

 private:
  using Chunk = std::vector<T>;
  // A chunk either owns its elements (shared with copies of the vector until
  // the first mutation), or refers to elements that are owned by someone else.
  using Borrowed = ql::span<const T>;
  using Owned = CopyOnWritePtr<Chunk>;
  std::vector<std::variant<Owned, Borrowed>> chunks_;

  // The elements of the given chunk.
  static ql::span<const T> spanOf(const std::variant<Owned, Borrowed>& chunk) {
    if (const auto* borrowed = std::get_if<Borrowed>(&chunk)) {
      return *borrowed;
    }
    const Chunk& owned = *std::get<Owned>(chunk);
    return {owned.data(), owned.size()};
  }

  // Write access to the chunk with the given index. A borrowed chunk is first
  // replaced by a copy of its elements, and an owned chunk that is shared with
  // a copy of this vector is cloned.
  Chunk& mutableChunk(size_t chunkIndex) {
    auto& chunk = chunks_[chunkIndex];
    if (const auto* borrowed = std::get_if<Borrowed>(&chunk)) {
      Chunk copy;
      copy.reserve(ChunkSize);
      copy.assign(borrowed->begin(), borrowed->end());
      chunk = Owned{std::move(copy)};
    }
    return std::get<Owned>(chunk).write();
  }

 public:
  CopyOnWriteChunkedVector() = default;

  // Create a vector with a copy of the given `elements`.
  explicit CopyOnWriteChunkedVector(ql::span<const T> elements) {
    // The number of chunks is `ceil(elements.size() / ChunkSize)`.
    size_t size = elements.size();
    chunks_.reserve(size / ChunkSize + (size % ChunkSize != 0));
    for (size_t begin = 0; begin < size; begin += ChunkSize) {
      size_t end = std::min(begin + ChunkSize, size);
      chunks_.emplace_back(
          Owned{Chunk(elements.begin() + begin, elements.begin() + end)});
    }
  }

  // Create a vector that refers to the given `elements` without copying them.
  // A chunk is copied when it is mutated for the first time.
  //
  // NOTE: The caller must keep the `elements` alive and unchanged for as long
  // as the vector or one of its copies is alive.
  static CopyOnWriteChunkedVector borrow(ql::span<const T> elements) {
    CopyOnWriteChunkedVector result;
    size_t size = elements.size();
    result.chunks_.reserve(size / ChunkSize + (size % ChunkSize != 0));
    for (size_t begin = 0; begin < size; begin += ChunkSize) {
      result.chunks_.emplace_back(
          elements.subspan(begin, std::min(ChunkSize, size - begin)));
    }
    return result;
  }

  // The number of elements. All chunks except the last one are full, so this
  // takes constant time (and there is no need to store the size separately,
  // which would also have to be reset on a move).
  size_t size() const {
    return chunks_.empty() ? 0
                           : (chunks_.size() - 1) * ChunkSize +
                                 spanOf(chunks_.back()).size();
  }
  bool empty() const { return chunks_.empty(); }

  // Read access to the element with the given index.
  const T& operator[](size_t i) const {
    AD_EXPENSIVE_CHECK(i < size());
    return spanOf(chunks_[i / ChunkSize])[i % ChunkSize];
  }

  // Write access to the element with the given index. Copies the chunk of the
  // element if it is borrowed or shared with a copy of this vector.
  //
  // NOTE: This is deliberately not a non-const overload of `operator[]`, which
  // would be chosen for every access via a non-const vector, also for pure
  // reads, and then clone a shared chunk (see `CopyOnWritePtr::write`).
  T& mutableAt(size_t i) {
    AD_CONTRACT_CHECK(i < size());
    return mutableChunk(i / ChunkSize)[i % ChunkSize];
  }

  // Append an element at the end. Start a new chunk if the last chunk is full.
  // A new chunk is added only once it holds the element, so that an exception
  // (from an allocation) leaves the vector unchanged and never an empty chunk.
  void push_back(T value) {
    if (chunks_.empty() || spanOf(chunks_.back()).size() == ChunkSize) {
      Chunk chunk;
      chunk.reserve(ChunkSize);
      chunk.push_back(std::move(value));
      chunks_.emplace_back(Owned{std::move(chunk)});
    } else {
      mutableChunk(chunks_.size() - 1).push_back(std::move(value));
    }
  }

  // Remove the last element. Remove the last chunk if it becomes empty.
  void pop_back() {
    AD_CONTRACT_CHECK(!chunks_.empty());
    if (spanOf(chunks_.back()).size() == 1) {
      chunks_.pop_back();
    } else {
      mutableChunk(chunks_.size() - 1).pop_back();
    }
  }

  // The number of chunks that own their elements (and do not refer to borrowed
  // elements).
  size_t numOwnedChunks() const {
    return ql::ranges::count_if(chunks_, [](const auto& chunk) {
      return std::holds_alternative<Owned>(chunk);
    });
  }

  // Return a sequence of non-empty `span`s, so that the concatenation of the
  // spans is the sequence of all elements. There is one span per chunk, except
  // that consecutive borrowed chunks that are adjacent in memory are combined
  // into one span. The spans stay valid as long as the vector (or a copy that
  // shares the respective chunk) is alive and that chunk is not mutated
  // through the vector.
  //
  // NOTE: This is the read path for consumers that process the elements as a
  // sequence of contiguous ranges (like the scan machinery does with the block
  // metadata). There is no single span over all elements, and copying them into
  // one vector would cost what the chunking saves.
  std::vector<ql::span<const T>> chunkSpans() const {
    std::vector<ql::span<const T>> result;
    bool previousIsBorrowed = false;
    for (const auto& chunk : chunks_) {
      auto span = spanOf(chunk);
      bool isBorrowed = std::holds_alternative<Borrowed>(chunk);
      if (isBorrowed && previousIsBorrowed &&
          result.back().data() + result.back().size() == span.data()) {
        result.back() = {result.back().data(),
                         result.back().size() + span.size()};
      } else {
        result.push_back(span);
      }
      previousIsBorrowed = isBorrowed;
    }
    return result;
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_UTIL_COPYONWRITECHUNKEDVECTOR_H
