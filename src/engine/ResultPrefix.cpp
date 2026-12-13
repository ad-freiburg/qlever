// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/ResultPrefix.h"

#include "util/Iterators.h"

// _____________________________________________________________________________
ResultPrefix::ResultPrefix(const Result& input, size_t numColumns,
                           size_t maxNumMaterializedRows,
                           const ad_utility::AllocatorWithLimit<Id>& allocator,
                           absl::FunctionRef<void()> checkCancellation)
    : materializedPrefixBlocks_{allocator},
      numColumns_{numColumns},
      allocator_{allocator},
      remainder_{input.idTables()},
      sortedBy_{input.sortedBy()} {
  while (numMaterializedRows_ <= maxNumMaterializedRows) {
    auto block = remainder_.get();
    checkCancellation();
    if (!block.has_value()) {
      isExhausted_ = true;
      return;
    }
    AD_CORRECTNESS_CHECK(block->idTable_.numColumns() == numColumns_);
    numMaterializedRows_ += block->idTable_.numRows();
    materializedPrefixBlocks_.push_back(std::move(block).value());
  }
}

// _____________________________________________________________________________
Result::IdTableVocabPair ResultPrefix::concatenateMaterializedBlocks(
    absl::FunctionRef<void()> checkCancellation) && {
  AD_CONTRACT_CHECK(isExhausted_);
  IdTable result{numColumns_, allocator_};
  result.reserve(numMaterializedRows_);
  LocalVocab localVocab{allocator_};
  for (auto& [idTable, blockVocab] : materializedPrefixBlocks_) {
    checkCancellation();
    result.insertAtEnd(idTable);
    localVocab.mergeWith(blockVocab);
  }
  materializedPrefixBlocks_.clear();
  return {std::move(result), std::move(localVocab)};
}

// _____________________________________________________________________________
Result ResultPrefix::toFullyMaterializedResult(
    absl::FunctionRef<void()> checkCancellation) && {
  auto sortedBy = std::move(sortedBy_);
  return {std::move(*this).concatenateMaterializedBlocks(checkCancellation),
          std::move(sortedBy)};
}

// _____________________________________________________________________________
Result ResultPrefix::materialize(
    const Result& input, size_t numColumns,
    const ad_utility::AllocatorWithLimit<Id>& alloc,
    absl::FunctionRef<void()> checkCancellation) {
  return ResultPrefix{input, numColumns, std::numeric_limits<size_t>::max(),
                      alloc, checkCancellation}
      .toFullyMaterializedResult(checkCancellation);
}

// _____________________________________________________________________________
Result ResultPrefix::toLazyResult() && {
  // Yield the stored blocks first, then the blocks of the remainder.
  auto blocksAndRemainder = ad_utility::InputRangeFromGetCallable{
      [blocks = std::move(materializedPrefixBlocks_), nextBlock = size_t{0},
       remainder = std::move(remainder_),
       isExhausted =
           isExhausted_]() mutable -> std::optional<Result::IdTableVocabPair> {
        if (nextBlock < blocks.size()) {
          return std::move(blocks.at(nextBlock++));
        }
        if (isExhausted) {
          return std::nullopt;
        }
        return remainder.get();
      }};
  return {Result::LazyResult{std::move(blocksAndRemainder)},
          std::move(sortedBy_)};
}
