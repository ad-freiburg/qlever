// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/PermutationSorter.h"

#include "engine/idTable/CompressedExternalIdTable.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/ExternalSortFunctors.h"
#include "index/chunkwisePermutationWriter/ChunkwisePermutationWriter.h"
#include "util/Exception.h"
#include "util/TypeIdentity.h"
#include "util/ValueIdentity.h"

namespace {
// The implementation of the `PermutationSorter` for the given `Comparator`
// and number of columns.
template <typename Comparator, size_t NumColumns>
class PermutationSorterImpl final : public PermutationSorter {
 private:
  ad_utility::CompressedExternalIdTableSorter<Comparator, NumColumns> sorter_;

 public:
  // Construct the underlying `CompressedExternalIdTableSorter`.
  PermutationSorterImpl(std::string filename, ad_utility::MemorySize memory,
                        ad_utility::AllocatorWithLimit<Id> allocator)
      : sorter_{std::move(filename), memory, std::move(allocator)} {}

  // ___________________________________________________________________________
  size_t numColumns() const override { return NumColumns; }

  // ___________________________________________________________________________
  void pushBlock(const IdTableView<0>& block) override {
    sorter_.pushBlock(block);
  }

  // ___________________________________________________________________________
  chunkwisePermutationWriter::ConcurrentBlockCallback
  makeAsyncPushBlockCallback() override {
    return sorter_.makeAsyncPushBlockCallback();
  }

  // ___________________________________________________________________________
  ad_utility::InputRangeTypeErased<Block> getSortedBlocks() override {
    return sorter_.template getSortedBlocks<0>();
  }

  // ___________________________________________________________________________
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

  // ___________________________________________________________________________
  void clear() override { sorter_.clear(); }
};
}  // namespace

// _____________________________________________________________________________
std::unique_ptr<PermutationSorter> makePermutationSorter(
    Permutation::Enum permutation, size_t numColumns, std::string filename,
    ad_utility::MemorySize memory,
    ad_utility::AllocatorWithLimit<Id> allocator) {
  using namespace ad_utility::use_type_identity;
  using namespace ad_utility::use_value_identity;
  // Create a `PermutationSorterImpl` with the `Comparator` and the number of
  // columns that are given as a `TI` and a `VI`, respectively.
  auto makeSorter = [&filename, memory, &allocator](
                        auto comparator,
                        auto numCols) -> std::unique_ptr<PermutationSorter> {
    using Comparator = typename decltype(comparator)::type;
    return std::make_unique<
        PermutationSorterImpl<Comparator, decltype(numCols)::value>>(
        std::move(filename), memory, std::move(allocator));
  };
  constexpr size_t N = NumColumnsIndexBuilding;
  if (numColumns == N + 2) {
    // Only the PSO and POS permutations have the additional columns of the
    // patterns.
    AD_CONTRACT_CHECK(permutation == Permutation::PSO);
    return makeSorter(ti<SortByPSO>, vi<N + 2>);
  }
  AD_CONTRACT_CHECK(numColumns == N);
  switch (permutation) {
    case Permutation::SPO:
      return makeSorter(ti<SortBySPO>, vi<N>);
    case Permutation::OSP:
      return makeSorter(ti<SortByOSP>, vi<N>);
    case Permutation::PSO:
      return makeSorter(ti<SortByPSO>, vi<N>);
    default:      // LCOV_EXCL_LINE
      AD_FAIL();  // LCOV_EXCL_LINE
  }
}
