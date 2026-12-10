// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_RESULTPREFIX_H
#define QLEVER_SRC_ENGINE_RESULTPREFIX_H

#include <absl/functional/function_ref.h>

#include <vector>

#include "engine/Result.h"
#include "util/AllocatorWithLimit.h"

// The first blocks of a lazy `Result`, read until either the `Result` was
// exhausted or more than a given number of rows was read. This is used by
// operations that decide at runtime between an algorithm that requires the
// input to fit into memory and a fallback that can handle arbitrarily large
// inputs (e.g. `Sort` or `OptionalJoin`): the blocks that were already read for
// the decision can be passed on to the fallback without being recomputed.
class ResultPrefix {
 private:
  std::vector<Result::IdTableVocabPair> blocks_;
  size_t numRows_ = 0;
  // The blocks that have not been read yet.
  Result::LazyResult remainder_;
  // `true` iff `remainder_` is known to be empty.
  bool isExhausted_ = false;
  // The sort order of the `Result` from which this prefix was read.
  qlm::vector<ColumnIndex> sortedBy_;

 public:
  // Read blocks from the lazy `input` until it is exhausted or more than
  // `maxNumRows` rows were read. Note that the limit can thus be exceeded by
  // the size of one block. `checkCancellation` is called after each block.
  ResultPrefix(const Result& input, size_t maxNumRows,
               absl::FunctionRef<void()> checkCancellation);

  // Return the number of rows that were read.
  size_t numRows() const { return numRows_; }

  // Return `true` iff the input was exhausted and had at most `maxNumRows`
  // rows, i.e. iff the input is completely contained in the prefix and fits
  // into the limit given to the constructor.
  bool fitsIntoLimit(size_t maxNumRows) const {
    return isExhausted_ && numRows_ <= maxNumRows;
  }

  // Return the blocks that were read. After calling this, the blocks of the
  // prefix are owned by the caller, and only the `remainder()` is left.
  std::vector<Result::IdTableVocabPair> moveBlocks() && {
    return std::move(blocks_);
  }

  // Return the blocks that have not been read yet.
  Result::LazyResult& remainder() { return remainder_; }

  // Return the sort order of the `Result` from which this prefix was read.
  const qlm::vector<ColumnIndex>& sortedBy() const { return sortedBy_; }

  // Concatenate all blocks into a single `IdTable` and merge their local
  // vocabularies. This requires that the input was exhausted.
  Result::IdTableVocabPair concatenateBlocks(
      size_t numColumns, const ad_utility::AllocatorWithLimit<Id>& alloc,
      absl::FunctionRef<void()> checkCancellation) &&;

  // Like `concatenateBlocks`, but return a fully materialized `Result` with the
  // sort order of the input.
  Result toMaterializedResult(size_t numColumns,
                              const ad_utility::AllocatorWithLimit<Id>& alloc,
                              absl::FunctionRef<void()> checkCancellation) &&;

  // Read all blocks of the lazy `input` and return them as a fully
  // materialized `Result` with the sort order of the `input`.
  static Result materialize(const Result& input, size_t numColumns,
                            const ad_utility::AllocatorWithLimit<Id>& alloc,
                            absl::FunctionRef<void()> checkCancellation);

  // Return a lazy `Result` with the sort order of the input that first yields
  // the blocks that were already read and then the blocks of the remainder.
  Result toLazyResult() &&;
};

#endif  // QLEVER_SRC_ENGINE_RESULTPREFIX_H
