// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_DELTATRIPLESTORE_H
#define QLEVER_SRC_INDEX_DELTATRIPLESTORE_H

#include <algorithm>
#include <memory>
#include <new>
#include <vector>

#include "global/IdTriple.h"

// Append-only storage for the delta triples, where each triple is stored
// exactly once and never moves. The located triples of all permutations refer
// to the triples in this store (see `LocatedTripleRef` in `LocatedTriples.h`).
//
// The address of each stored triple is a multiple of `alignment`, so that the
// lower bits of a pointer to it are free for other information.
//
// NOTE: Only one thread may call `add` at a time. Other threads may read
// triples that were added before concurrently (the chunks never move, and
// `add` does not touch the triples that are already stored). A triple cannot
// be removed, its memory is freed when the store is destroyed.
class DeltaTripleStore {
 public:
  static constexpr size_t alignment = 32;
  static_assert(sizeof(IdTriple<0>) == alignment);

 private:
  struct Deleter {
    void operator()(IdTriple<0>* chunk) const {
      ::operator delete(chunk, std::align_val_t{alignment});
    }
  };
  // The chunks double in size up to `maxChunkSize_`, so that a store with few
  // triples is small.
  static constexpr size_t maxChunkSize_ = size_t{1} << 16;
  std::vector<std::unique_ptr<IdTriple<0>, Deleter>> chunks_;
  size_t nextChunkSize_ = 16;
  IdTriple<0>* next_ = nullptr;
  IdTriple<0>* endOfChunk_ = nullptr;
  size_t size_ = 0;
  size_t capacity_ = 0;

 public:
  DeltaTripleStore() = default;
  DeltaTripleStore(const DeltaTripleStore&) = delete;
  DeltaTripleStore& operator=(const DeltaTripleStore&) = delete;

  // Store a copy of `triple` and return a pointer to it, which is valid as
  // long as the store is alive.
  const IdTriple<0>* add(const IdTriple<0>& triple) {
    if (next_ == endOfChunk_) {
      auto* chunk = static_cast<IdTriple<0>*>(::operator new(
          nextChunkSize_ * sizeof(IdTriple<0>), std::align_val_t{alignment}));
      chunks_.emplace_back(chunk);
      next_ = chunk;
      endOfChunk_ = chunk + nextChunkSize_;
      capacity_ += nextChunkSize_;
      nextChunkSize_ = std::min(2 * nextChunkSize_, maxChunkSize_);
    }
    ++size_;
    return new (next_++) IdTriple<0>(triple);
  }

  // The number of stored triples.
  size_t size() const { return size_; }

  // The number of bytes of heap memory that the store holds.
  size_t heapMemoryInBytes() const {
    return capacity_ * sizeof(IdTriple<0>) +
           chunks_.capacity() * sizeof(chunks_[0]);
  }
};

#endif  // QLEVER_SRC_INDEX_DELTATRIPLESTORE_H
