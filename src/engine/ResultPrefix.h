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

#include "engine/Result.h"
#include "util/AllocatorWithLimit.h"
#include "util/ContainersWithAllocator.h"

// The first blocks of a lazy `Result`, read until either the `Result` was
// exhausted or more than a given number of rows was read. This is used by
// operations that decide at runtime between an algorithm that requires the
// input to fit into memory and a fallback that can handle arbitrarily large
// inputs (e.g. `Sort`): the blocks that were already read for
// the decision can be passed on to the fallback without being recomputed.
class ResultPrefix {
 private:
  // The blocks that were read by the constructor.
  qlm::vector<Result::IdTableVocabPair> materializedPrefixBlocks_;
  // The total number of rows of the `materializedPrefixBlocks_`.
  size_t numMaterializedRows_ = 0;
  // The number of columns of the input (and of each of its blocks).
  size_t numColumns_;
  // The allocator for the `materializedPrefixBlocks_` and for the result of
  // the concatenating functions below.
  ad_utility::AllocatorWithLimit<Id> allocator_;
  // The blocks that have not been read yet.
  Result::LazyResult remainder_;
  // `true` iff `remainder_` is known to be empty.
  bool isExhausted_ = false;
  // The sort order of the `Result` from which this prefix was read.
  qlm::vector<ColumnIndex> sortedBy_;

 public:
  // Read blocks from the lazy `input` with `numColumns` columns until it is
  // exhausted or more than `maxNumMaterializedRows` rows were read. Note that
  // the limit can thus be exceeded by the size of one block.
  // `checkCancellation` is called after each block. All the memory of the
  // prefix is allocated via `allocator`.
  ResultPrefix(const Result& input, size_t numColumns,
               size_t maxNumMaterializedRows,
               const ad_utility::AllocatorWithLimit<Id>& allocator,
               absl::FunctionRef<void()> checkCancellation);

  // Return the number of rows that were read.
  size_t numMaterializedRows() const { return numMaterializedRows_; }

  // Return `true` iff the input was exhausted and had at most
  // `maxNumMaterializedRows` rows, i.e. iff the input is completely contained
  // in the prefix and fits into the limit given to the constructor.
  bool fitsIntoLimit(size_t maxNumMaterializedRows) const {
    return isExhausted_ && numMaterializedRows_ <= maxNumMaterializedRows;
  }

  // Return the blocks that were read. After calling this, the blocks of the
  // prefix are owned by the caller, and only the `remainder()` is left.
  qlm::vector<Result::IdTableVocabPair> moveMaterializedBlocks() && {
    return std::move(materializedPrefixBlocks_);
  }

  // Return the blocks that have not been read yet.
  Result::LazyResult& remainder() { return remainder_; }

  // Return the sort order of the `Result` from which this prefix was read.
  const qlm::vector<ColumnIndex>& sortedBy() const { return sortedBy_; }

  // Concatenate all blocks into a single `IdTable` and merge their local
  // vocabularies. Precondition: the input was exhausted (which is the case if
  // `fitsIntoLimit()` returned `true`), so the result contains the complete
  // input. If the input was not exhausted, an `AD_CONTRACT_CHECK` fails.
  Result::IdTableVocabPair concatenateMaterializedBlocks(
      absl::FunctionRef<void()> checkCancellation) &&;

  // Like `concatenateMaterializedBlocks`, but return a fully materialized
  // `Result` with the sort order of the input. Precondition: the input was
  // exhausted (which is the case if `fitsIntoLimit()` returned `true`). If the
  // input was not exhausted, an `AD_CONTRACT_CHECK` fails.
  Result toFullyMaterializedResult(
      absl::FunctionRef<void()> checkCancellation) &&;

  // Read all blocks of the lazy `input` with `numColumns` columns and return
  // them as a fully materialized `Result` with the sort order of the `input`.
  static Result materialize(const Result& input, size_t numColumns,
                            const ad_utility::AllocatorWithLimit<Id>& alloc,
                            absl::FunctionRef<void()> checkCancellation);

  // Return a lazy `Result` with the sort order of the input that first yields
  // the blocks that were already read and then the blocks of the remainder.
  Result toLazyResult() &&;
};

#endif  // QLEVER_SRC_ENGINE_RESULTPREFIX_H
