// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/PermutationPairSorter.h"

#include "engine/idTable/CompressedExternalIdTable.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/ExternalSortFunctors.h"
#include "index/chunkwisePermutationWriter/ChunkwisePermutationWriter.h"
#include "util/Exception.h"

namespace {
// The implementation of the `PermutationPairSorter` for the given `Comparator`
// and number of columns.
template <typename Comparator, size_t NumColumns>
class PermutationPairSorterImpl final : public PermutationPairSorter {
 private:
  ad_utility::CompressedExternalIdTableSorter<Comparator, NumColumns> sorter_;

 public:
  PermutationPairSorterImpl(std::string filename, ad_utility::MemorySize memory,
                            ad_utility::AllocatorWithLimit<Id> allocator)
      : sorter_{std::move(filename), memory, std::move(allocator)} {}

  void pushBlock(const IdTableView<0>& block) override {
    sorter_.pushBlock(block);
  }

  chunkwisePermutationWriter::ConcurrentBlockCallback
  makeAsyncPushBlockCallback() override {
    return sorter_.makeAsyncPushBlockCallback();
  }

  ad_utility::InputRangeTypeErased<Block> getSortedBlocks() override {
    return sorter_.template getSortedBlocks<0>();
  }

  CompressedRelationWriter::PermutationPairResult writePermutationPairChunkwise(
      const std::string& basename,
      CompressedRelationWriter::WriterAndCallback writerAndCallback1,
      CompressedRelationWriter::WriterAndCallback writerAndCallback2,
      qlever::KeyOrder permutation,
      std::vector<chunkwisePermutationWriter::ConcurrentBlockCallback>
          callbacks,
      const chunkwisePermutationWriter::Options& options) override {
    return chunkwisePermutationWriter::createPermutationPair(
        basename, std::move(writerAndCallback1), std::move(writerAndCallback2),
        sorter_, permutation, std::move(callbacks), options);
  }

  void clear() override { sorter_.clear(); }
};

// Create a `PermutationPairSorterImpl` with the given template arguments.
template <typename Comparator, size_t NumColumns>
std::unique_ptr<PermutationPairSorter> makeSorter(
    std::string filename, ad_utility::MemorySize memory,
    ad_utility::AllocatorWithLimit<Id> allocator) {
  return std::make_unique<PermutationPairSorterImpl<Comparator, NumColumns>>(
      std::move(filename), memory, std::move(allocator));
}
}  // namespace

// _____________________________________________________________________________
std::unique_ptr<PermutationPairSorter> makePermutationPairSorter(
    Permutation::Enum pair, size_t numColumns, std::string filename,
    ad_utility::MemorySize memory,
    ad_utility::AllocatorWithLimit<Id> allocator) {
  constexpr size_t N = NumColumnsIndexBuilding;
  if (numColumns == N + 2) {
    // Only the PSO and POS permutations have the additional columns of the
    // patterns.
    AD_CONTRACT_CHECK(pair == Permutation::PSO);
    return makeSorter<SortByPSO, N + 2>(std::move(filename), memory,
                                        std::move(allocator));
  }
  AD_CONTRACT_CHECK(numColumns == N);
  switch (pair) {
    case Permutation::SPO:
      return makeSorter<SortBySPO, N>(std::move(filename), memory,
                                      std::move(allocator));
    case Permutation::OSP:
      return makeSorter<SortByOSP, N>(std::move(filename), memory,
                                      std::move(allocator));
    case Permutation::PSO:
      return makeSorter<SortByPSO, N>(std::move(filename), memory,
                                      std::move(allocator));
    default:
      AD_FAIL();
  }
}
