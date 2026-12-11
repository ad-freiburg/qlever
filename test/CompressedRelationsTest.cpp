// Copyright 2023 The QLever Authors, in particular:
//
// 2023 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <boost/asio/thread_pool.hpp>
#include <future>
#include <thread>

#include "./util/GTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/LocalVocabTestHelpers.h"
#include "./util/PermutationPairTestHelpers.h"
#include "global/Constants.h"
#include "index/CompressedRelationReader.h"
#include "index/DistinctCol0Ids.h"
#include "index/IndexImpl.h"
#include "index/TripleComponentConversions.h"
#include "index/compressedRelationWriter/CompressedRelationHelpersImpl.h"
#include "index/compressedRelationWriter/CompressedRelationPermutationWriterImpl.h"
#include "index/compressedRelationWriter/CompressedRelationWriter.h"
#include "util/FilesystemHelpers.h"
#include "util/GlobalExecutor.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"
#include "util/OnDestructionDontThrowDuringStackUnwinding.h"
#include "util/RuntimeParametersTestHelpers.h"
#include "util/SourceLocation.h"
#include "util/serializer/ByteBufferSerializer.h"

using ad_utility::testing::makeLocalVocab;

// Multi-threaded, to exercise the concurrency of the tested code.
static constexpr auto executor = &ad_utility::testing::multiThreadExecutor;

namespace {

using ad_utility::source_location;

const LocatedTriplesPerBlock emptyLocatedTriples{};

using permutationPairTestHelpers::scanRelation;
using permutationPairTestHelpers::V;

auto I = &Id::makeFromInt;

// Compute the distinct graph IDs contained in the SPO permutation of `index`,
// mirroring the access pattern used by `DistinctGraphs::computeResult()`
// (`src/engine/operation/DistinctGraphs.cpp`), but starting from a plain
// `Index` instead of an `Operation`.
ad_utility::HashSetWithMemoryLimit<Id::T> computeUniqueGraphIdsForIndex(
    const Index& index,
    ad_utility::SharedCancellationHandle cancellationHandle =
        std::make_shared<ad_utility::SharedCancellationHandle::element_type>(),
    const CompressedRelationReader::Allocator& allocator =
        ad_utility::makeUnlimitedAllocator<Id>()) {
  const auto& permutation =
      index.getImpl().getPermutation(Permutation::Enum::SPO);
  auto snapshot =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  auto scanSpecAndBlocks = permutation.getScanSpecAndBlocks(
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt}, *snapshot);
  const auto& ltpb = permutation.getLocatedTriplesForPermutation(*snapshot);
  return permutation.reader().computeUniqueGraphIds(
      scanSpecAndBlocks, ltpb, cancellationHandle, allocator);
}

// Retrieve the corresponding `BlockMetadataRanges` value for the
// given`CompressedBlockMetadata` vector
auto getBlockMetadataRangesfromVec =
    [](const std::vector<CompressedBlockMetadata>& blockMetadata)
    -> BlockMetadataRanges {
  BlockMetadataSpan blockMetadataSpan(blockMetadata);
  const size_t numBlocks = blockMetadataSpan.size();
  if (numBlocks < 3) {
    return {{blockMetadataSpan.begin(), blockMetadataSpan.end()}};
  }
  // If the BlockMetadataSpan contains more than three block values, split it
  // into three random subspans.
  BlockMetadataRanges ranges;
  ad_utility::SlowRandomIntGenerator<size_t> gen(0, numBlocks);
  auto split1 = gen();
  auto split2 = gen();
  if (split2 < split1) {
    std::swap(split1, split2);
  }
  auto begin = blockMetadataSpan.begin();
  // Add the three susbspans defined by the first and second splitting point.
  ranges.emplace_back(begin, begin + split1);
  ranges.emplace_back(begin + split1, begin + split2);
  ranges.emplace_back(begin + split2, begin + numBlocks);
  return ranges;
};

// A default graph IRI that is used in test cases where we don't care about the
// graph.
const Id g = V(1234059);

// A representation of a relation, consisting of the constant `col0_` element
// as well as the 2D-vector for the other two columns. `col1And2_` must be
// sorted lexicographically.
using RowInput = std::vector<int>;
struct RelationInput {
  int col0_;
  std::vector<RowInput> col1And2_;
};

template <typename Inner>
size_t getNumColumns(const std::vector<Inner>& input) {
  if (input.empty()) {
    return 2;
  }
  auto result = input.at(0).size();
  AD_CONTRACT_CHECK(ql::ranges::all_of(
      input, [result](const auto& vec) { return vec.size() == result; }));
  return result;
}

size_t getNumColumns(const std::vector<RelationInput>& vec) {
  if (vec.empty()) {
    return 2;
  }
  auto result = getNumColumns(vec.at(0).col1And2_);
  AD_CONTRACT_CHECK(ql::ranges::all_of(vec, [&result](const auto& relation) {
    return getNumColumns(relation.col1And2_) == result;
  }));
  return result;
}

// Check that `expected` and `actual` have the same contents. The `int`s in
// expected are converted to `Id`s of type `VocabIndex` using the `V`-function
// before the comparison.
template <typename Expected>
void checkThatTablesAreEqual(const Expected& expected, const IdTable& actual,
                             source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);

  VectorTable exp;
  for (const auto& row : expected) {
    exp.emplace_back();
    for (auto& el : row) {
      exp.back().push_back(el);
    }
  }
  EXPECT_THAT(actual, matchesIdTableFromVector(exp));
}

// If the `inputs` have no graph column (because the corresponding tests don't
// care about named graphs), add a constant dummy graph column, such that the
// assertions inside `CompressedRelationWriter.cpp` (which always expect a graph
// column) work.
auto addGraphColumnIfNecessary(std::vector<RelationInput>& inputs) {
  size_t numColumns = getNumColumns(inputs) + 1;
  if (numColumns == 3) {
    ++numColumns;
    for (auto& input : inputs) {
      for (auto& row : input.col1And2_) {
        row.push_back(103496581);
      }
    }
  }
}

// Yield the `inputs` as blocks of an `IdTableStatic<0>` with `numColumns`
// columns. This simulates the input that the permutation writer receives from
// an external sorter. A block is yielded as soon as it holds more than
// `inputBlockSize` rows, so the blocks (except for the last one) contain
// exactly `inputBlockSize + 1` rows. Note that the way in which the input is
// chopped into blocks must not have any influence on the resulting
// permutation, which is exactly what the tests below check.
cppcoro::generator<IdTableStatic<0>> makeInputBlocks(
    std::vector<RelationInput> inputs, size_t numColumns,
    size_t inputBlockSize) {
  // A fixed-size buffer for a single row, which avoids one allocation per row.
  // Only the first `numColumns` entries are ever used.
  static constexpr size_t maxNumColumns = 8;
  AD_CORRECTNESS_CHECK(numColumns <= maxNumColumns);
  std::array<Id, maxNumColumns> rowBuffer{};
  IdTableStatic<0> buffer{numColumns, ad_utility::testing::makeAllocator()};
  for (const auto& input : inputs) {
    for (const auto& arr : input.col1And2_) {
      AD_CORRECTNESS_CHECK(arr.size() + 1 == numColumns);
      rowBuffer[0] = V(input.col0_);
      ql::ranges::transform(arr, rowBuffer.begin() + 1, V);
      buffer.push_back(ql::span<const Id>{rowBuffer}.subspan(0, numColumns));
      if (buffer.numRows() > inputBlockSize) {
        co_yield buffer;
        buffer.clear();
      }
    }
  }
  if (!buffer.empty()) {
    co_yield buffer;
  }
}
}  // namespace

// Write the given `inputs` (of type `RelationInput`) to a compressed
// permutation that is stored at the given `filename`.  Return the created
// metadata for the blocks and large relations. The `inputBlockSize` controls
// how the input is chopped into blocks, see `makeInputBlocks` above.
// Note: This function must not declare a default argument for the
// `inputBlockSize`, because it is already declared as a `friend` of
// `CompressedRelationWriter` (see below), and default arguments cannot be
// added to an already declared function template.
// Note: This function can't be declared in the anonymous namespace, because it
// has to be a `friend` of the `CompressedRelationWriter` class. We therefore
// give it a rather long name.
template <typename T>
std::pair<std::vector<CompressedBlockMetadata>,
          std::vector<CompressedRelationMetadata>>
compressedRelationTestWriteCompressedRelations(T inputs, std::string filename,
                                               size_t rowsPerBlock,
                                               size_t inputBlockSize) {
  // First check the invariants of the `inputs`. They must be sorted by the
  // `col0_` and for each of the `inputs` the `col1And2_` must also be sorted.
  AD_CONTRACT_CHECK(ql::ranges::is_sorted(
      inputs, {}, [](const RelationInput& r) { return r.col0_; }));
  AD_CONTRACT_CHECK(ql::ranges::all_of(inputs, [](const RelationInput& r) {
    return ql::ranges::is_sorted(r.col1And2_, [](const auto& a, const auto& b) {
      return ql::ranges::lexicographical_compare(a, b);
    });
  }));

  addGraphColumnIfNecessary(inputs);
  size_t numColumns = getNumColumns(inputs) + 1;
  AD_CORRECTNESS_CHECK(numColumns >= 4);

  // First create the on-disk permutation.
  auto writer = std::make_unique<CompressedRelationWriter>(
      numColumns, ad_utility::File{filename, "w"}, rowsPerBlock, executor());
  std::vector<CompressedRelationMetadata> metaData;
  CompressedRelationWriter::WriterAndCallback wc1{
      std::move(writer),
      [&](ql::span<const CompressedRelationMetadata> metadata) {
        metaData.insert(metaData.end(), metadata.begin(), metadata.end());
      }};

  auto res = CompressedRelationWriter::createPermutation(
      std::move(wc1),
      ad_utility::InputRangeTypeErased{
          makeInputBlocks(inputs, numColumns, inputBlockSize)},
      qlever::KeyOrder{0, 1, 2, 3}, {});
  auto& blocks = res.blockMetadata_;
  // Test the serialization of the blocks and the metaData.
  ad_utility::serialization::ByteBufferWriteSerializer w;
  w << metaData;
  w << blocks;
  metaData.clear();
  blocks.clear();
  ad_utility::serialization::ByteBufferReadSerializer r{std::move(w).data()};
  r >> metaData;
  r >> blocks;

  for (size_t i : ad_utility::integerRange(blocks.size())) {
    EXPECT_EQ(blocks.at(i).blockIndex_, i);
  }

  return {std::move(blocks), std::move(metaData)};
}

namespace {
// Returns a unique filename for temporary files of a test and a safe cleanup
// object, that automatically tries to delete the file when it is destroyed.
auto testFilenameWithCleanup() {
  auto filename = gtestCurrentTestName();
  absl::Cleanup cleanup{[filename]() { ad_utility::deleteFile(filename); }};
  return std::make_pair(std::move(filename), std::move(cleanup));
}

// From the `inputs` delete each triple with probability `locatedProbab` and
// add it to a vector of `IdTriple`s which can then be used to build a
// `LocatedTriples` object. Return the remaining triples and the (not-yet)
// located triples.
std::tuple<std::vector<RelationInput>, std::vector<IdTriple<>>>
makeLocatedTriplesFromPartOfInput(float locatedProbab,
                                  const std::vector<RelationInput>& inputs) {
  std::vector<IdTriple<>> locatedTriples;
  std::vector<RelationInput> result;
  ad_utility::RandomDoubleGenerator randomGenerator(0.0, 1.0);
  auto gen = [&randomGenerator, &locatedProbab]() {
    auto r = randomGenerator();
    return locatedProbab == 1.0f || r < locatedProbab;
  };

  auto addLocated = [&locatedTriples](Id col0, const auto& otherCols) {
    locatedTriples.push_back(IdTriple<>{
        {col0, V(otherCols.at(0)), V(otherCols.at(1)), V(otherCols.at(2))}});
  };

  for (const auto& input : inputs) {
    auto col0 = V(input.col0_);
    result.emplace_back(input.col0_);
    auto& row = result.back().col1And2_;
    for (const auto& otherCols : input.col1And2_) {
      AD_CORRECTNESS_CHECK(otherCols.size() >= 3);
      auto isLocated = gen();
      if (isLocated) {
        addLocated(col0, otherCols);
      } else {
        row.push_back(otherCols);
      }
    }
    if (row.empty()) {
      result.pop_back();
    }
  }
  return {std::move(result), std::move(locatedTriples)};
}

// Write the relations specified by the `inputs` to a compressed permutation at
// `filename`. Return the created metadata for blocks and large relations, as
// well as a `CompressedRelationReader`. These are exactly the datastructures
// that are required to test the `CompressedRelationReader` class. The
// `inputBlockSize` controls how the input is chopped into blocks, see
// `makeInputBlocks` above.
auto writeAndOpenRelations(const std::vector<RelationInput>& inputs,
                           std::string filename, size_t rowsPerBlock,
                           size_t inputBlockSize = 5) {
  auto [blocks, metaData] = compressedRelationTestWriteCompressedRelations(
      inputs, filename, rowsPerBlock, inputBlockSize);
  auto reader = [&]() {
    return std::make_unique<CompressedRelationReader>(
        ad_utility::makeUnlimitedAllocator<Id>(),
        ad_utility::File{filename, "r"});
  };
  return std::tuple{std::move(blocks), std::move(metaData), reader()};
}

// Run a set of tests on a permutation that is defined by the `inputs`. The
// `inputs` must be ordered wrt the `col0_`.  `rowsPerBlock` is the size of the
// blocks in which the permutation will be compressed and stored on disk.
template <typename Inputs>
void testCompressedRelations(const Inputs& inputsOriginalBeforeCopy,
                             size_t rowsPerBlock,
                             float locatedTriplesProbability = 0.5) {
  using ScanSpecAndBlocks = CompressedRelationReader::ScanSpecAndBlocks;
  auto inputs = inputsOriginalBeforeCopy;
  addGraphColumnIfNecessary(inputs);
  auto [inputsWithoutLocated, locatedTriplesInput] =
      makeLocatedTriplesFromPartOfInput(locatedTriplesProbability, inputs);
  DeltaTriples deltaTriples{ad_utility::testing::getQec()->getIndex()};
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocksOriginal, metaData, readerPtr] =
      writeAndOpenRelations(inputsWithoutLocated, filename, rowsPerBlock);
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  // deltaTriples.insertTriples(handle, std::move(locatedTriplesInput));
  // auto locatedTriples =
  // deltaTriples.getLocatedTriplesPerBlock(Permutation::SPO);
  auto locatedTriples = LocatedTriplesPerBlock{};
  auto loc = LocatedTriple::locateTriplesInPermutation(
      locatedTriplesInput, blocksOriginal, {0, 1, 2, 3}, true, handle);
  locatedTriples.add(loc);
  locatedTriples.consolidateAllBlocks();
  locatedTriples.setOriginalMetadata(blocksOriginal);
  locatedTriples.updateAugmentedMetadata();
  auto blocks =
      getBlockMetadataRangesfromVec(locatedTriples.getAugmentedMetadata());

  auto& reader = *readerPtr;

  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  // Check the contents of the metadata.

  // TODO<C++23> `ql::ranges::to<vector>`.
  std::vector<ColumnIndex> additionalColumns;
  ql::ranges::copy(ql::views::iota(ColumnIndex{3}, getNumColumns(inputs) + 1),
                   std::back_inserter(additionalColumns));
  // Get a pair<optional<RelationMetadata>, bool>` for the given `col0`, where
  // the `bool` is true if the `col0` is a "large" relation, meaning that the
  // metadata is explicitly stored and not extracted from the compressed data on
  // the fly.
  auto getMetadataFromId = [&](Id col0) {
    auto it = ql::ranges::lower_bound(metaData, col0, {},
                                      &CompressedRelationMetadata::col0Id_);
    if (it != metaData.end() && it->col0Id_ == col0) {
      return std::pair{std::optional{*it}, true};
    }
    return std::pair{
        reader.getMetadataForSmallRelation(
            ScanSpecAndBlocks{
                ScanSpecification{col0, std::nullopt, std::nullopt}, blocks},
            col0, locatedTriples),
        false};
  };

  // Not via `V`, because `Id::maxIndex - 1` does not fit into an `int64_t` for
  // the split `Id`.
  const auto almostMaxId =
      Id::makeFromVocabIndex(VocabIndex::make(Id::maxIndex - 1));
  AD_EXPECT_NULLOPT(getMetadataFromId(almostMaxId).first);

  // return a `pair<RelationMetadata, bool>` (see above), but for the `i`-th
  // relation specified by the `inputs`.
  auto getMetadata = [&](size_t i) {
    Id col0 = V(inputs[i].col0_);
    auto [optMetadata, isLarge] = getMetadataFromId(col0);
    return std::pair{std::move(optMetadata).value(), isLarge};
  };

  for (size_t i = 0; i < inputs.size(); ++i) {
    const auto& [m, isLarge] = getMetadata(i);
    ASSERT_EQ(V(inputs[i].col0_), m.col0Id_);
    // For large relations the metadata is currently not updated when
    // `LocatedTriples` are added or deleted. We thus have to exclude this case
    // here.
    if (locatedTriplesProbability == 0 || !isLarge) {
      ASSERT_EQ(inputs[i].col1And2_.size(), m.numRows_);
    }

    // Scan for all distinct `col0` and check that we get the expected result.
    ScanSpecification scanSpec{V(inputs[i].col0_), std::nullopt, std::nullopt};
    IdTable table =
        reader.scan(ScanSpecAndBlocks{scanSpec, blocks}, additionalColumns,
                    cancellationHandle, locatedTriples, executor());
    const auto& col1And2 = inputs[i].col1And2_;
    checkThatTablesAreEqual(col1And2, table);

    // A scan with a `columnSubset` (no columns, a single column, all but the
    // first column) yields the subset of the full result, both materialized
    // and lazily.
    std::vector<std::vector<ColumnIndex>> subsets{{}};
    for (ColumnIndex col = 0; col < table.numColumns(); ++col) {
      subsets.push_back({col});
    }
    if (table.numColumns() > 2) {
      subsets.push_back(::ranges::to<std::vector>(
          ql::views::iota(ColumnIndex{1}, table.numColumns())));
    }
    for (const auto& subset : subsets) {
      IdTable expected = table.clone();
      expected.setColumnSubset(subset);
      EXPECT_THAT(reader.scan(ScanSpecAndBlocks{scanSpec, blocks},
                              additionalColumns, cancellationHandle,
                              locatedTriples, executor(), {}, subset),
                  matchesIdTable(expected));
      IdTable lazyResult{subset.size(), ad_utility::testing::makeAllocator()};
      for (const auto& block : reader.lazyScan(
               scanSpec,
               CompressedRelationReader::convertBlockMetadataRangesToVector(
                   CompressedRelationReader::getRelevantBlocks(scanSpec,
                                                               blocks)),
               additionalColumns, cancellationHandle, locatedTriples,
               executor(), {}, subset)) {
        lazyResult.insertAtEnd(block);
      }
      EXPECT_THAT(lazyResult, matchesIdTable(expected));
    }
    table.clear();
    // Check that the scans also work with various values for LIMIT and OFFSET.
    std::vector<LimitOffsetClause> limitOffsetClauses{
        {std::nullopt, 5}, {5, 0}, {std::nullopt, 12}, {12, 0}, {7, 5}};
    for (const auto& limitOffset : limitOffsetClauses) {
      IdTable table = reader.scan(ScanSpecAndBlocks{scanSpec, blocks},
                                  additionalColumns, cancellationHandle,
                                  locatedTriples, executor(), limitOffset);
      auto col1And2 = inputs[i].col1And2_;
      col1And2.resize(limitOffset.upperBound(col1And2.size()));
      col1And2.erase(
          col1And2.begin(),
          col1And2.begin() + limitOffset.actualOffset(col1And2.size()));
      checkThatTablesAreEqual(col1And2, table);
    }
    for (const auto& block : reader.lazyScan(
             scanSpec,
             CompressedRelationReader::convertBlockMetadataRangesToVector(
                 CompressedRelationReader::getRelevantBlocks(scanSpec, blocks)),
             additionalColumns, cancellationHandle, locatedTriples,
             executor())) {
      table.insertAtEnd(block);
    }
    checkThatTablesAreEqual(col1And2, table);

    // Check for all distinct combinations of `(col0, col1)` and check that
    // we get the expected result.
    // TODO<joka921>, C++23 use views::chunk_by
    int lastCol1Id = col1And2[0][0];
    std::vector<std::array<int, 1>> col3;

    auto scanAndCheck = [&]() {
      ScanSpecification scanSpec{V(inputs[i].col0_), V(lastCol1Id),
                                 std::nullopt};
      auto size =
          reader.getResultSizeOfScan(ScanSpecAndBlocks{scanSpec, blocks},
                                     locatedTriples, cancellationHandle);
      IdTable tableWidthOne = reader.scan(
          ScanSpecAndBlocks{scanSpec, blocks}, Permutation::ColumnIndicesRef{},
          cancellationHandle, locatedTriples, executor());
      ASSERT_EQ(tableWidthOne.numColumns(), 1);
      EXPECT_EQ(size, tableWidthOne.numRows());
      checkThatTablesAreEqual(col3, tableWidthOne);
      tableWidthOne.clear();
      for (const auto& block : reader.lazyScan(
               scanSpec,
               CompressedRelationReader::convertBlockMetadataRangesToVector(
                   CompressedRelationReader::getRelevantBlocks(scanSpec,
                                                               blocks)),
               Permutation::ColumnIndices{}, cancellationHandle, locatedTriples,
               executor())) {
        tableWidthOne.insertAtEnd(block);
      }
      checkThatTablesAreEqual(col3, tableWidthOne);
    };
    for (size_t j = 0; j < col1And2.size(); ++j) {
      if (col1And2[j][0] == lastCol1Id) {
        col3.push_back({col1And2[j][1]});
        continue;
      }
      scanAndCheck();
      lastCol1Id = col1And2[j][0];
      col3.clear();
      col3.push_back({col1And2[j][1]});
    }
    // Don't forget the last block.
    scanAndCheck();
  }
}

// Run `testCompressedRelations` (see above) for the given `inputs`, but with a
// set of different numbers of rows per block (small and medium, powers of two
// and odd), to find subtle off-by-one bugs when creating the blocks.
void testWithDifferentBlockSizes(const std::vector<RelationInput>& inputs,
                                 float locatedTriplesProbability = 0.5) {
  testCompressedRelations(inputs, 2, locatedTriplesProbability);
  testCompressedRelations(inputs, 29, locatedTriplesProbability);
  testCompressedRelations(inputs, 512, locatedTriplesProbability);
}
}  // namespace

// Test for very small relations many of which are stored in the same block.
TEST(CompressedRelationWriter, SmallRelations) {
  std::vector<RelationInput> inputs;
  for (int i = 1; i < 200; ++i) {
    inputs.push_back(
        RelationInput{i, {{i - 1, i + 1}, {i - 1, i + 2}, {i, i - 1}}});
  }
  testWithDifferentBlockSizes(inputs);
}

// Test that `PermutedTriple::getId` returns the `Id` of each column, and
// throws for an index out of bounds.
TEST(CompressedBlockMetadata, permutedTripleGetId) {
  CompressedBlockMetadata::PermutedTriple triple{V(1), V(2), V(3), V(4)};
  EXPECT_EQ(triple.getId(0), V(1));
  EXPECT_EQ(triple.getId(1), V(2));
  EXPECT_EQ(triple.getId(2), V(3));
  EXPECT_ANY_THROW(triple.getId(3));
}

// Internal matchers for the following two tests.
namespace {
// A matcher for a `PermutedTriple`. The `int`s are converted to VocabIds.
auto matchPermutedTriple = [](int a, int b, int c) {
  using P = CompressedBlockMetadata::PermutedTriple;
  return AllOf(AD_FIELD(P, col0Id_, V(a)), AD_FIELD(P, col1Id_, V(b)),
               AD_FIELD(P, col2Id_, V(c)));
};

// A matcher for a `FirstAndLastTriple object` where  `(a, b, c)` is the first
// triple, and `(d, e, f)` is the last triple.
auto matchFirstAndLastTriple = [](int a, int b, int c, int d, int e, int f) {
  using F =
      CompressedRelationReader::ScanSpecAndBlocksAndBounds::FirstAndLastTriple;
  return Optional(
      AllOf(AD_FIELD(F, firstTriple_, matchPermutedTriple(a, b, c)),
            AD_FIELD(F, lastTriple_, matchPermutedTriple(d, e, f))));
};
}  // namespace
// _____________________________________________________________________________
TEST(CompressedRelationWriter, getFirstAndLastTriple) {
  using namespace ::testing;
  // Write some triples, and prepare an index
  std::vector<RelationInput> inputs;
  // A dummy graph ID.
  int g2 = 120349;
  for (int i = 1; i < 200; ++i) {
    inputs.push_back(RelationInput{
        i, {{i - 1, i + 1, g2}, {i - 1, i + 2, g2}, {i + 1, i - 1, g2}}});
  }

  auto filename = "getFirstAndLastTriple.dat";
  auto [blocks, metaData, readerPtr] =
      writeAndOpenRelations(inputs, filename, 5);
  auto blockMetadata = getBlockMetadataRangesfromVec(blocks);

  // Test that the result of calling `getFirstAndLastTriple` for the index from
  // above with the given `ScanSpecification` matches the given `matcher`.
  using Loc = ad_utility::source_location;
  auto testFirstAndLastBlock = [&](ScanSpecification spec, auto matcher,
                                   const LocatedTriplesPerBlock& =
                                       emptyLocatedTriples,
                                   Loc loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    auto firstAndLastTriple = readerPtr->getFirstAndLastTripleIgnoringGraph(
        {spec, blockMetadata}, emptyLocatedTriples);
    EXPECT_THAT(firstAndLastTriple, matcher);
  };

  // Test for scans with nonempty results with 0, 1, 2, and 3 variables.
  testFirstAndLastBlock({std::nullopt, std::nullopt, std::nullopt},
                        matchFirstAndLastTriple(1, 0, 2, 199, 200, 198));
  testFirstAndLastBlock({V(3), std::nullopt, std::nullopt},
                        matchFirstAndLastTriple(3, 2, 4, 3, 4, 2));
  testFirstAndLastBlock({V(4), V(3), std::nullopt},
                        matchFirstAndLastTriple(4, 3, 5, 4, 3, 6));
  testFirstAndLastBlock({V(5), V(4), V(6)},
                        matchFirstAndLastTriple(5, 4, 6, 5, 4, 6));

  // For this scan there is no matching block.
  testFirstAndLastBlock({V(200), std::nullopt, std::nullopt},
                        ::testing::Eq(std::nullopt));
  // For this scan there is a matching block, but the scan would still be empty.
  testFirstAndLastBlock({V(3), V(3), std::nullopt},
                        ::testing::Eq(std::nullopt));
}

// _____________________________________________________________________________
TEST(CompressedRelationWriter, getFirstAndLastTripleWithUpdates) {
  // A dummy graph ID.

  // Set up a permutation with three triple: (1, 2, 3) (1, 3, 4) (1, 4, 5), all
  // in the same graph. Each triple will be stored in its own block, to make the
  // manual playing with locatedTriples easier.
  int g2 = 120349;
  std::vector<RelationInput> inputs;
  inputs.push_back(RelationInput{1, {{2, 3, g2}, {3, 4, g2}, {4, 5, g2}}});

  auto filename = "getFirstAndLastTriple2.dat";
  auto [blocks, metaData, readerPtr] =
      writeAndOpenRelations(inputs, filename, 1);

  // Set up located triples that delete the first triple. This has the
  // consequence that the first triple of the relation `1` actually lies in the
  // second block of that relation, because the first block is completely empty
  // after the update.
  LocatedTriplesPerBlock locatedTriples;
  std::vector<LocatedTriple> deleteTriples;
  deleteTriples.emplace_back(
      LocatedTriple{0, IdTriple{{V(1), V(2), V(3), V(g2)}}, false});
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.add(deleteTriples);
  locatedTriples.consolidateAllBlocks();

  // Test infrastructure.
  using Loc = ad_utility::source_location;
  auto testFirstAndLastBlock = [&](ScanSpecification spec, auto matcher,
                                   Loc loc = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(loc);
    auto blockMetadata =
        getBlockMetadataRangesfromVec(locatedTriples.getAugmentedMetadata());
    auto firstAndLastTriple = readerPtr->getFirstAndLastTripleIgnoringGraph(
        {spec, blockMetadata}, locatedTriples);
    EXPECT_THAT(firstAndLastTriple, matcher);
  };

  // The first triple has been deleted, so the second and third triple are
  // `first` and `last` respectively.
  testFirstAndLastBlock({V(1), std::nullopt, std::nullopt},
                        matchFirstAndLastTriple(1, 3, 4, 1, 4, 5));

  // Also delete the last triple (1, 4, 5). Now the `first` and `last` triple
  // both are the original middle triple (1, 3, 4), and which are in the same
  // block.
  deleteTriples.clear();
  deleteTriples.emplace_back(
      LocatedTriple{2, IdTriple{{V(1), V(4), V(5), V(g2)}}, false});
  locatedTriples.add(deleteTriples);
  locatedTriples.consolidateAllBlocks();
  testFirstAndLastBlock({V(1), std::nullopt, std::nullopt},
                        matchFirstAndLastTriple(1, 3, 4, 1, 3, 4));
}

// Test for larger relations that span over several blocks. There are no
// duplicates in the `col1`, so a combination of `(col0, col1)` will be stored
// in a single block.
TEST(CompressedRelationWriter, LargeRelationsDistinctCol1) {
  std::vector<RelationInput> inputs;
  for (int i = 1; i < 6; ++i) {
    std::vector<RowInput> col1And2;
    for (int j = 0; j < 200; ++j) {
      col1And2.push_back({i * j, i * j + 3});
    }
    inputs.push_back(RelationInput{i * 17, std::move(col1And2)});
  }
  testWithDifferentBlockSizes(inputs);
}

// Test for larger relations that span over several blocks. There are many
// duplicates in the `col1`, so a combination of `(col0, col1)` will also be
// stored in several blocks.
TEST(CompressedRelationWriter, LargeRelationsDuplicatesCol1) {
  std::vector<RelationInput> inputs;
  for (int i = 1; i < 6; ++i) {
    std::vector<RowInput> col1And2;
    for (int j = 0; j < 200; ++j) {
      col1And2.push_back({i * 12, i * j + 3});
    }
    inputs.push_back(RelationInput{i * 17, std::move(col1And2)});
  }
  testWithDifferentBlockSizes(inputs);
}

// Test a permutation that consists of relations of different sizes and
// characteristics by combining the characteristics of the three test cases
// above.
TEST(CompressedRelationWriter, MixedSizes) {
  std::vector<RelationInput> inputs;
  for (int y = 0; y < 3; ++y) {
    // First some large relations with many duplicates in `col1`.
    for (int i = 1; i < 6; ++i) {
      std::vector<RowInput> col1And2;
      for (int j = 0; j < 50; ++j) {
        col1And2.push_back({i * 12, i * j + 3});
      }
      inputs.push_back(RelationInput{i + (y * 300), std::move(col1And2)});
    }

    // Then some small relations
    for (int i = 9; i < 50; ++i) {
      inputs.push_back(RelationInput{
          i + (y * 300), {{i - 1, i + 1}, {i - 1, i + 2}, {i, i - 1}}});
    }

    // Finally some large relations with few duplicates in `col1`.
    for (int i = 205; i < 221; ++i) {
      std::vector<RowInput> col1And2;
      for (int j = 0; j < 80; ++j) {
        col1And2.push_back({i * j + y, i * j + 3});
      }
      inputs.push_back(RelationInput{i + (y * 300), std::move(col1And2)});
    }
  }
  testWithDifferentBlockSizes(inputs);
}

TEST(CompressedRelationWriter, AdditionalColumns) {
  std::vector<RelationInput> inputs;
  for (int y = 0; y < 3; ++y) {
    // First some large relations with many duplicates in `col1`.
    for (int i = 1; i < 6; ++i) {
      std::vector<RowInput> col1And2;
      for (int j = 0; j < 50; ++j) {
        col1And2.push_back({i * 12, i * j + 3});
      }
      inputs.push_back(RelationInput{i + (y * 300), std::move(col1And2)});
    }

    // Then some small relations
    for (int i = 9; i < 50; ++i) {
      inputs.push_back(RelationInput{
          i + (y * 300), {{i - 1, i + 1}, {i - 1, i + 2}, {i, i - 1}}});
    }

    // Finally some large relations with few duplicates in `col1`.
    for (int i = 205; i < 221; ++i) {
      std::vector<RowInput> col1And2;
      for (int j = 0; j < 80; ++j) {
        col1And2.push_back({i * j + y, i * j + 3});
      }
      inputs.push_back(RelationInput{i + (y * 300), std::move(col1And2)});
    }
  }

  // Add two separate columns.
  for (auto& relation : inputs) {
    for (auto& row : relation.col1And2_) {
      row.push_back(row.at(0) + 42);
      row.push_back(row.at(1) * 42);
    }
  }
  // The additional columns don't yet work properly with located triples /
  // SPARQL UPDATE, so we have to disable the
  testWithDifferentBlockSizes(inputs, 0.0);
}

TEST(CompressedRelationWriter, MultiplicityCornerCases) {
  ASSERT_EQ(1.0f, CompressedRelationWriter::computeMultiplicity(12, 12));

  constexpr static size_t veryLarge = 1111111111111111;
  constexpr static size_t plusOne = veryLarge + 1;
  ASSERT_EQ(1.0f, static_cast<float>(plusOne) / static_cast<float>(veryLarge));
  ASSERT_NE(1.0f,
            CompressedRelationWriter::computeMultiplicity(plusOne, veryLarge));
}

TEST(CompressedRelationMetadata, GettersAndSetters) {
  CompressedRelationMetadata m;
  m.setCol1Multiplicity(2.0f);
  ASSERT_FLOAT_EQ(2.0f, m.getCol1Multiplicity());
  ASSERT_FLOAT_EQ(2.0f, m.multiplicityCol1_);
  m.setCol2Multiplicity(1.0f);
  ASSERT_FLOAT_EQ(1.0f, m.multiplicityCol2_);
  ASSERT_FLOAT_EQ(1.0f, m.getCol2Multiplicity());
  ASSERT_FALSE(m.isFunctional());
  m.setCol1Multiplicity(1.0f);
  ASSERT_TRUE(m.isFunctional());
  m.numRows_ = 43;
  ASSERT_EQ(43, m.numRows_);
}

// Two `CompressedBlockMetadata` are only equal if all their members are equal,
// including those of the base class `CompressedBlockMetadataNoBlockIndex`.
TEST(CompressedBlockMetadata, equalityAlsoConsidersTheBaseClass) {
  CompressedBlockMetadata block{
      {{}, 12, {V(16), V(0), V(0), g}, {V(38), V(4), V(12), g}, {}, false}, 0};
  auto equalBlock = block;
  EXPECT_EQ(block, equalBlock);

  // Each of the following differs from `block` in exactly one member. All but
  // the last of those members belong to the base class.
  auto differentNumRows = block;
  differentNumRows.numRows_ = 13;
  auto differentFirstTriple = block;
  differentFirstTriple.firstTriple_ = {V(17), V(0), V(0), g};
  auto differentLastTriple = block;
  differentLastTriple.lastTriple_ = {V(38), V(4), V(13), g};
  auto differentGraphInfo = block;
  differentGraphInfo.graphInfo_ = std::vector<Id>{g};
  auto differentDuplicates = block;
  differentDuplicates.containsDuplicatesWithDifferentGraphs_ = true;
  auto differentOffsets = block;
  differentOffsets.offsetsAndCompressedSize_ =
      std::vector<CompressedBlockMetadata::OffsetAndCompressedSize>{{17, 42}};
  auto differentBlockIndex = block;
  differentBlockIndex.blockIndex_ = 1;

  for (const auto& other :
       {differentNumRows, differentFirstTriple, differentLastTriple,
        differentGraphInfo, differentDuplicates, differentOffsets,
        differentBlockIndex}) {
    EXPECT_NE(block, other);
    EXPECT_NE(other, block);
  }
}

TEST(CompressedRelationReader, getBlocksForJoinWithColumn) {
  using SpecBlocksBounds = CompressedRelationReader::ScanSpecAndBlocksAndBounds;
  CompressedBlockMetadata block1{
      {{}, 0, {V(16), V(0), V(0), g}, {V(38), V(4), V(12), g}, {}, false}, 0};
  CompressedBlockMetadata block2{
      {{}, 0, {V(42), V(3), V(0), g}, {V(42), V(4), V(12), g}, {}, false}, 1};
  CompressedBlockMetadata block3{
      {{}, 0, {V(42), V(4), V(13), g}, {V(42), V(6), V(9), g}, {}, false}, 2};

  // We are only interested in blocks with a col0 of `42`.
  CompressedRelationMetadata relation;
  relation.col0Id_ = V(42);
  auto scanSpec =
      ScanSpecification{relation.col0Id_, std::nullopt, std::nullopt};

  std::vector<CompressedBlockMetadata> blocks{block1, block2, block3};
  std::optional<SpecBlocksBounds> metadataAndBlocks;
  metadataAndBlocks.emplace(
      SpecBlocksBounds{{scanSpec, getBlockMetadataRangesfromVec(blocks)},
                       {{V(42), V(3), V(0), g}, {V(42), V(6), V(9), g}}});

  auto test = [&metadataAndBlocks](
                  const IdColumn& joinColumn,
                  const std::vector<CompressedBlockMetadata>& expectedBlocks,
                  size_t numHandledBlocksExpected,
                  source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(l);
    auto [result, numHandledBlocks] =
        CompressedRelationReader::getBlocksForJoin(joinColumn,
                                                   *metadataAndBlocks);
    EXPECT_THAT(result, ::testing::ElementsAreArray(expectedBlocks));
    EXPECT_EQ(numHandledBlocks, numHandledBlocksExpected);
  };
  // We have fixed the `col0Id` to be 42. The col1/2Ids of the matching blocks
  // are as follows (starting at `block2`)
  // [(3, 0)-(4, 12)], [(4, 13)-(6, 9)]

  // Tests for a fixed col0Id, so the join is on the middle column.
  test({}, {}, 0);
  // All values smaller than the smallest block.
  test({V(1), V(2)}, {}, 0);
  // None of the values matches a block, but the largest value is larger than
  // the largest block.
  test({V(1), V(2), V(7)}, {}, 2);

  // Largest value contained in the first block.
  test({V(3)}, {block2}, 1);

  // Although only `block2` matches, we have also completely handled `block3`
  // since `V(29)` is larger than the largest value in `block3`, we thus have
  // two blocks handled.
  test({V(1), V(3), V(17), V(29)}, {block2}, 2);
  test({V(2), V(3), V(4), V(5)}, {block2, block3}, 2);
  test({V(4)}, {block2, block3}, 2);
  test({V(6)}, {block3}, 2);

  // A long join column, each value twice, with gaps. The binary search that
  // skips the entries smaller than the next block then has many entries to
  // search, and the result must be the same as for the short columns above.
  auto longColumn = [](const std::vector<int64_t>& excluded) {
    IdColumn column;
    for (int64_t i = 0; i < 100; ++i) {
      if (!ad_utility::contains(excluded, i)) {
        column.push_back(V(i));
        column.push_back(V(i));
      }
    }
    return column;
  };
  // Values smaller than `block2` and larger than `block3`, nothing in between.
  test(longColumn({3, 4, 5, 6}), {}, 2);
  // Additionally the value 5, which lies in `block3` only.
  test(longColumn({3, 4, 6}), {block3}, 2);
  // All values, so both blocks match.
  test(longColumn({}), {block2, block3}, 2);

  // Test with a fixed col1Id. We now join on the last column, the first column
  // is fixed (42), and the second column is also fixed (4).
  scanSpec.setCol1Id(V(4));
  metadataAndBlocks.emplace(
      SpecBlocksBounds{{scanSpec, getBlockMetadataRangesfromVec(blocks)},
                       {{V(42), V(4), V(11), g}, {V(42), V(4), V(738), g}}});
  test({V(11), V(27), V(30)}, {block2, block3}, 2);
  test({V(12)}, {block2}, 1);
  test({V(13)}, {block3}, 2);

  // Test empty blocks edge case
  metadataAndBlocks.emplace(SpecBlocksBounds{{scanSpec, {}}, {}});
  test({V(1)}, {}, 0);
}

TEST(CompressedRelationReader, getBlocksForJoin) {
  using SpecBlocksBounds = CompressedRelationReader::ScanSpecAndBlocksAndBounds;
  CompressedBlockMetadata block1{
      {{}, 0, {V(16), V(0), V(0), g}, {V(38), V(4), V(12), g}, {}, false}, 0};
  CompressedBlockMetadata block2{
      {{}, 0, {V(42), V(3), V(0), g}, {V(42), V(4), V(12), g}, {}, false}, 1};
  CompressedBlockMetadata block3{
      {{}, 0, {V(42), V(5), V(13), g}, {V(42), V(8), V(9), g}, {}, false}, 2};
  CompressedBlockMetadata block4{
      {{}, 0, {V(42), V(8), V(16), g}, {V(42), V(20), V(9), g}, {}, false}, 3};
  CompressedBlockMetadata block5{
      {{}, 0, {V(42), V(20), V(16), g}, {V(42), V(20), V(63), g}, {}, false},
      4};

  // We are only interested in blocks with a col0 of `42`.
  CompressedRelationMetadata relation;
  relation.col0Id_ = V(42);

  std::vector<CompressedBlockMetadata> blocks{block1, block2, block3, block4,
                                              block5};
  auto bRanges = getBlockMetadataRangesfromVec(blocks);
  auto scanSpec =
      ScanSpecification{relation.col0Id_, std::nullopt, std::nullopt};
  std::optional<SpecBlocksBounds> metadataAndBlocks;
  metadataAndBlocks.emplace(SpecBlocksBounds{
      {scanSpec, bRanges}, {{V(42), V(3), V(0), g}, {V(42), V(20), V(63), g}}});

  CompressedBlockMetadata blockB1{
      {{}, 0, {V(16), V(0), V(0), g}, {V(38), V(4), V(12), g}, {}, false}, 0};
  CompressedBlockMetadata blockB2{
      {{}, 0, {V(47), V(3), V(0), g}, {V(47), V(6), V(12), g}, {}, false}, 1};
  CompressedBlockMetadata blockB3{
      {{}, 0, {V(47), V(7), V(13), g}, {V(47), V(9), V(9), g}, {}, false}, 2};
  CompressedBlockMetadata blockB4{
      {{}, 0, {V(47), V(38), V(7), g}, {V(47), V(38), V(8), g}, {}, false}, 3};
  CompressedBlockMetadata blockB5{
      {{}, 0, {V(47), V(38), V(9), g}, {V(47), V(38), V(12), g}, {}, false}, 4};
  CompressedBlockMetadata blockB6{
      {{}, 0, {V(47), V(38), V(13), g}, {V(47), V(38), V(15), g}, {}, false},
      5};

  // We are only interested in blocks with a col0 of `42`.
  CompressedRelationMetadata relationB;
  relationB.col0Id_ = V(47);

  std::vector<CompressedBlockMetadata> blocksB{blockB1, blockB2, blockB3,
                                               blockB4, blockB5, blockB6};
  auto bRangesB = getBlockMetadataRangesfromVec(blocksB);
  std::optional<SpecBlocksBounds> metadataAndBlocksB;
  auto scanSpecB = ScanSpecification{V(47), std::nullopt, std::nullopt};
  metadataAndBlocksB.emplace(
      SpecBlocksBounds{{scanSpecB, bRangesB},
                       {{V(47), V(3), V(0), g}, {V(47), V(38), V(15), g}}});

  auto test = [&metadataAndBlocks, &metadataAndBlocksB](
                  const std::array<std::vector<CompressedBlockMetadata>, 2>&
                      expectedBlocks,
                  source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto t = generateLocationTrace(l);
    auto result = CompressedRelationReader::getBlocksForJoin(
        *metadataAndBlocks, *metadataAndBlocksB);
    EXPECT_THAT(result[0], ::testing::ElementsAreArray(expectedBlocks[0]));
    EXPECT_THAT(result[1], ::testing::ElementsAreArray(expectedBlocks[1]));

    result = CompressedRelationReader::getBlocksForJoin(*metadataAndBlocksB,
                                                        *metadataAndBlocks);
    EXPECT_THAT(result[1], ::testing::ElementsAreArray(expectedBlocks[0]));
    EXPECT_THAT(result[0], ::testing::ElementsAreArray(expectedBlocks[1]));
  };

  // We have fixed the `col0Id` to be 42 for the left input and 47 for the right
  // input. The col1/2Ids of the blocks that have this col0Id are as follows:

  // (starting at `block2`.
  // [(3, 0)- (4, 12)], [(5, 13) - (8, 9)], [(8, 16) - (20, 9)], [(20, 16) -
  // (20, 63)]

  // Starting at `blockB2`.
  // [(3, 0)-(6, 12)], [(7, 13)-(9, 9)], [(38, 7)-(38, 8)], [(38, 9)-(38, 12)],
  // [(38, 13)-(38, 15)]

  // Test for only the `col0Id` fixed.
  test({std::vector{block2, block3, block4}, std::vector{blockB2, blockB3}});
  // Test with a fixed col1Id on both sides. We now join on the last column.
  scanSpec.setCol1Id(V(20));
  metadataAndBlocks.emplace(
      SpecBlocksBounds{{scanSpec, bRanges},
                       {{V(42), V(20), V(5), g}, {V(42), V(20), V(63), g}}});
  scanSpecB.setCol1Id(V(38));
  metadataAndBlocksB.emplace(
      SpecBlocksBounds{{scanSpecB, bRangesB},
                       {{V(47), V(38), V(5), g}, {V(47), V(38), V(15), g}}});
  test({std::vector{block4}, std::vector{blockB4, blockB5}});

  // Fix only the col1Id of the left input.
  scanSpec.setCol1Id(V(4));
  metadataAndBlocks.emplace(SpecBlocksBounds{
      {scanSpec, bRanges}, {{V(42), V(4), V(8), g}, {V(42), V(4), V(12), g}}});
  scanSpecB.setCol1Id(std::nullopt);
  metadataAndBlocksB.emplace(
      SpecBlocksBounds{{scanSpecB, bRangesB},
                       {{V(47), V(38), V(5), g}, {V(47), V(38), V(15), g}}});
  test({std::vector{block2}, std::vector{blockB3}});

  // Fix only the col1Id of the right input.
  scanSpec.setCol1Id(std::nullopt);
  metadataAndBlocks.emplace(SpecBlocksBounds{
      {scanSpec, bRanges}, {{V(42), V(4), V(8), g}, {V(42), V(4), V(12), g}}});
  scanSpecB.setCol1Id(V(7));
  metadataAndBlocksB.emplace(
      SpecBlocksBounds{{scanSpecB, bRangesB},
                       {{V(47), V(7), V(13), g}, {V(47), V(7), V(58), g}}});
  test({std::vector{block4, block5}, std::vector{blockB3}});
}

TEST(CompressedRelationReader, PermutedTripleToString) {
  auto tr =
      CompressedBlockMetadata::PermutedTriple{V(12), V(13), V(27), V(12345)};
  std::stringstream str;
  str << tr;
  ASSERT_EQ(str.str(), "Triple: V:12 V:13 V:27 V:12345\n");
}

TEST(CompressedRelationReader, filterDuplicatesAndGraphs) {
  auto table = makeIdTableFromVector({{3}, {4}, {5}});
  CompressedBlockMetadata metadata{
      {{}, 0, {V(16), V(0), V(0), g}, {V(38), V(4), V(12), g}, {}, false}, 0};
  using Filter = CompressedRelationReader::FilterDuplicatesAndGraphs;
  using GF = ScanSpecification::GraphFilter;
  Filter f{GF::All(), 43, false};
  EXPECT_FALSE(f.postprocessBlock(table, metadata));
  EXPECT_THAT(table, matchesIdTableFromVector({{3}, {4}, {5}}));

  table = makeIdTableFromVector({{3}, {3}, {5}});
  metadata.containsDuplicatesWithDifferentGraphs_ = true;
  EXPECT_TRUE(f.postprocessBlock(table, metadata));
  EXPECT_THAT(table, matchesIdTableFromVector({{3}, {5}}));

  // Keep the graph column (the last column), hence there are no duplicates,
  // but keep only the entries from graphs `1` and `2`.
  table = makeIdTableFromVector({{3, 1}, {3, 2}, {5, 3}});
  ad_utility::HashSet<Id> graphs;
  graphs.insert(ValueId::makeFromVocabIndex(VocabIndex::make(1)));
  graphs.insert(ValueId::makeFromVocabIndex(VocabIndex::make(2)));
  f = Filter{GF::Whitelist(std::move(graphs)), 1, false};
  EXPECT_TRUE(f.postprocessBlock(table, metadata));
  EXPECT_THAT(table, matchesIdTableFromVector({{3, 1}, {3, 2}}));

  // The metadata knows that there is only a single block contained, so we don't
  // need to filter anything. We additionally test the deletion of the graph
  // column in this test.
  metadata.graphInfo_.emplace();
  metadata.graphInfo_->push_back(V(1));
  metadata.containsDuplicatesWithDifferentGraphs_ = false;
  f.deleteGraphColumn_ = true;
  table = makeIdTableFromVector({{3, 1}, {4, 1}, {5, 1}});
  EXPECT_FALSE(f.postprocessBlock(table, metadata));
  EXPECT_THAT(table, matchesIdTableFromVector({{3}, {4}, {5}}));
}

TEST(CompressedRelationReader, makeCanBeSkippedForBlock) {
  CompressedBlockMetadata metadata{
      {{}, 0, {V(16), V(0), V(0), g}, {V(38), V(4), V(12), g}, {}, false}, 0};

  using GF = ScanSpecification::GraphFilter;
  auto filter =
      CompressedRelationReader::FilterDuplicatesAndGraphs{GF::All(), 0, false};
  auto& graphFilter = filter.graphFilter_;
  ad_utility::HashSet<Id> graphs;
  // No information about the contained blocks, and no graph filter specified,
  // so we cannot skip.
  EXPECT_FALSE(filter.canBlockBeSkipped(metadata));

  // The graph info says that the block only contains the graph `1`, but we
  // don't filter by graphs, so it can't be skipped.
  metadata.graphInfo_.emplace();
  metadata.graphInfo_->push_back(V(1));
  EXPECT_FALSE(filter.canBlockBeSkipped(metadata));

  // The graph info says that the block only contains the graph `1`, and we in
  // fact want the graphs `1` and `3`, so it can't be skipped.
  graphs.insert(V(1));
  graphs.insert(V(3));
  graphFilter = GF::Whitelist(std::move(graphs));
  EXPECT_FALSE(filter.canBlockBeSkipped(metadata));

  // The block contains graph `1`, but we only want graph `3`, so the block can
  // be skipped.
  graphs = ad_utility::HashSet<Id>{V(3)};
  graphFilter = GF::Whitelist(std::move(graphs));
  EXPECT_TRUE(filter.canBlockBeSkipped(metadata));

  // The block metadata contains no information on the contained graphs, but we
  // only want graph `3`, so the block can't be skipped.
  metadata.graphInfo_.reset();
  EXPECT_FALSE(filter.canBlockBeSkipped(metadata));
}

namespace {
// Collect all the IDs (and graph IDs) that `getDistinctCol0Ids` yields for the
// given arguments, together with the number of blocks that had to be read.
struct DistinctCol0IdsResult {
  IdTable idTable_;
  size_t numBlocksRead_;
  size_t numBlocksAll_;
};
DistinctCol0IdsResult getDistinctCol0Ids(
    const CompressedRelationReader& reader,
    const CompressedRelationReader::ScanSpecAndBlocks& scanSpecAndBlocks,
    bool addGraphColumn, std::optional<std::vector<Id>> idFilter,
    const LocatedTriplesPerBlock& locatedTriples) {
  auto range = reader.getDistinctCol0Ids(
      scanSpecAndBlocks, addGraphColumn, std::move(idFilter),
      std::make_shared<ad_utility::CancellationHandle<>>(), locatedTriples,
      executor());
  IdTable result{addGraphColumn ? 2u : 1u,
                 ad_utility::makeUnlimitedAllocator<Id>()};
  for (const IdTable& table : range) {
    result.insertAtEnd(table);
  }
  return {std::move(result), range.details().numBlocksRead_,
          range.details().numBlocksAll_};
}

// Locate the given `triples` (which are all inserted if `insertOrDelete` is
// true, and all deleted otherwise) in the given `blocks` and return the
// resulting `LocatedTriplesPerBlock`, including the augmented block metadata.
LocatedTriplesPerBlock makeLocatedTriplesPerBlock(
    const std::vector<CompressedBlockMetadata>& blocks,
    std::vector<IdTriple<>> triples, bool insertOrDelete) {
  LocatedTriplesPerBlock locatedTriples;
  locatedTriples.setOriginalMetadata(blocks);
  if (!triples.empty()) {
    locatedTriples.add(LocatedTriple::locateTriplesInPermutation(
        triples, blocks, {0, 1, 2, 3}, insertOrDelete,
        std::make_shared<ad_utility::CancellationHandle<>>()));
    locatedTriples.consolidateAllBlocks();
  }
  locatedTriples.updateAugmentedMetadata();
  return locatedTriples;
}
}  // namespace

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0Ids) {
  // The first relation is large enough to span several blocks, all but one of
  // which don't contribute a new `col0Id` and thus don't have to be read. The
  // other relations are small and are all stored in a single block, which has
  // to be read because it contains more than one `col0Id`.
  std::vector<RelationInput> inputs{
      {1, {}}, {2, {{0, 0}}}, {3, {{0, 0}}}, {4, {{0, 0}}}};
  for (int i = 0; i < 100; ++i) {
    inputs.at(0).col1And2_.push_back({0, i});
  }
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};

  // All the `col0Id`s, without any filter.
  {
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}, {4}}, result);
    // The blocks of the large relation that only repeat its `col0Id` are not
    // read at all.
    EXPECT_LT(numBlocksRead, numBlocksAll);
    EXPECT_EQ(numBlocksAll, blocks.size());
  }

  // Only the `col0Id` of the large relation is requested. All of its blocks
  // contain nothing but that single `col0Id`, so none of them has to be read.
  {
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::vector{V(1)}, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}}, result);
    EXPECT_EQ(numBlocksRead, 0);
  }

  // Only a subset of the `col0Id`s is requested, so all the blocks of the large
  // relation can be skipped.
  {
    auto [result, numBlocksRead, numBlocksAll] =
        getDistinctCol0Ids(*reader, scanSpecAndBlocks, false,
                           std::vector{V(3), V(17)}, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{3}}, result);
    // Only the block(s) that hold the small relations have to be read.
    EXPECT_LE(numBlocksRead, 2);
  }

  // A filter that matches nothing doesn't read a single block.
  {
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::vector<Id>{}, locatedTriples);
    EXPECT_THAT(result, ::testing::IsEmpty());
    EXPECT_EQ(numBlocksRead, 0);
  }

  // With the graph column, the pairs of `col0Id` and graph ID are returned. All
  // the triples of the test input are in the same graph (the dummy graph that
  // `addGraphColumnIfNecessary` adds).
  {
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, true, std::nullopt, locatedTriples);
    ASSERT_EQ(result.numColumns(), 2);
    EXPECT_THAT(result.getColumn(0),
                ::testing::ElementsAre(V(1), V(2), V(3), V(4)));
    EXPECT_THAT(result.getColumn(1),
                ::testing::Each(::testing::Eq(V(103496581))));
  }
}

// Test that `getDistinctCol0Ids` merges the `col0Id`s from the block metadata
// and those from the blocks that are read in the right order.
TEST(CompressedRelationReader, getDistinctCol0IdsMergesMetadataAndBlocks) {
  // Two times two small relations (which share a block that has to be read),
  // followed by a large relation with several blocks that are known from their
  // metadata.
  std::vector<RelationInput> inputs{{1, {{0, 0}}}, {2, {{0, 0}}}, {3, {}},
                                    {4, {{0, 0}}}, {5, {{0, 0}}}, {6, {}}};
  for (int i = 0; i < 100; ++i) {
    inputs.at(2).col1And2_.push_back({0, i});
    inputs.at(5).col1And2_.push_back({0, i});
  }
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};

  // Each `col0Id` is returned exactly once, and some blocks are read and some
  // are not.
  auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
      *reader, scanSpecAndBlocks, false, std::nullopt, locatedTriples);
  checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}, {4}, {5}, {6}},
                          result);
  EXPECT_GT(numBlocksRead, 0);
  EXPECT_LT(numBlocksRead, numBlocksAll);
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsWithGraphFilter) {
  // Each of the relations consists of a single triple, and the blocks are so
  // small that each of these triples ends up in its own block. Relation 1 is in
  // the graph 10, relation 2 in the graph 11, and relation 3 in the graph 12.
  std::vector<RelationInput> inputs{
      {1, {{0, 0, 10}}}, {2, {{0, 0, 11}}}, {3, {{0, 0, 12}}}};
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 1);
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  auto makeScanSpecAndBlocks =
      [&blocks](ScanSpecification::GraphFilter filter) {
        return CompressedRelationReader::ScanSpecAndBlocks{
            ScanSpecification{std::nullopt, std::nullopt, std::nullopt,
                              makeLocalVocab(), std::move(filter)},
            getBlockMetadataRangesfromVec(blocks)};
      };

  // The block of relation 2 only contains triples from a graph that the filter
  // doesn't allow, so it is skipped without being read.
  {
    auto scanSpecAndBlocks = makeScanSpecAndBlocks(
        ScanSpecification::GraphFilter::Whitelist({V(10), V(12), V(13)}));
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}, {3}}, result);
    // The graphs of all the blocks are known from their metadata, so no block
    // has to be read.
    EXPECT_EQ(numBlocksRead, 0);
  }

  // The same, but with the graph column and a blacklist.
  {
    auto scanSpecAndBlocks =
        makeScanSpecAndBlocks(ScanSpecification::GraphFilter::Blacklist(V(11)));
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, true, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1, 10}, {3, 12}}, result);
    EXPECT_EQ(numBlocksRead, 0);
  }

  // A filter that allows none of the graphs yields an empty result.
  {
    auto scanSpecAndBlocks = makeScanSpecAndBlocks(
        ScanSpecification::GraphFilter::Whitelist({V(13)}));
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::nullopt, locatedTriples);
    EXPECT_THAT(result, ::testing::IsEmpty());
    EXPECT_EQ(numBlocksRead, 0);
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsWithUnknownGraphsInBlock) {
  // A single relation with more distinct graphs than the block metadata can
  // store (`MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA`), such that the graphs of
  // its block are unknown. The graphs are descending in the order in which they
  // are stored, and the last one is a duplicate.
  constexpr size_t numGraphs = MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA + 5;
  constexpr int firstGraph = 100;
  RelationInput relation{1, {}};
  for (size_t i = 0; i < numGraphs; ++i) {
    relation.col1And2_.push_back(
        {static_cast<int>(i), 0, firstGraph + static_cast<int>(numGraphs - i)});
  }
  relation.col1And2_.push_back(
      {static_cast<int>(numGraphs), 0, firstGraph + 1});
  std::vector<RelationInput> inputs{std::move(relation)};

  auto [filename, cleanup] = testFilenameWithCleanup();
  // All the triples fit into a single block.
  auto [blocks, metaData, reader] =
      writeAndOpenRelations(inputs, filename, 125);
  ASSERT_EQ(blocks.size(), 1);
  ASSERT_FALSE(blocks.at(0).graphInfo_.has_value());
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  auto makeScanSpecAndBlocks =
      [&blocks](ScanSpecification::GraphFilter filter) {
        return CompressedRelationReader::ScanSpecAndBlocks{
            ScanSpecification{std::nullopt, std::nullopt, std::nullopt,
                              makeLocalVocab(), std::move(filter)},
            getBlockMetadataRangesfromVec(blocks)};
      };

  // Without a graph filter and without the graph column, the single `col0Id` is
  // known from the metadata, so the block doesn't have to be read.
  {
    auto scanSpecAndBlocks =
        makeScanSpecAndBlocks(ScanSpecification::GraphFilter::All());
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}}, result);
    EXPECT_EQ(numBlocksRead, 0);
  }

  // With the graph column the block has to be read, and the graphs are sorted
  // and deduplicated.
  {
    auto scanSpecAndBlocks =
        makeScanSpecAndBlocks(ScanSpecification::GraphFilter::All());
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, true, std::nullopt, locatedTriples);
    std::vector<RowInput> expected;
    for (size_t i = 1; i <= numGraphs; ++i) {
      expected.push_back({1, firstGraph + static_cast<int>(i)});
    }
    checkThatTablesAreEqual(expected, result);
    EXPECT_EQ(numBlocksRead, 1);
  }

  // The graph filter cannot be evaluated on the metadata, so the block has to
  // be read even without the graph column.
  {
    auto scanSpecAndBlocks = makeScanSpecAndBlocks(
        ScanSpecification::GraphFilter::Whitelist({V(firstGraph + 1)}));
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, false, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}}, result);
    EXPECT_EQ(numBlocksRead, 1);
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsWithSeveralGraphsInBlock) {
  // A single relation whose two triples live in the same block, but in two
  // different graphs. Both of them are stored in the block metadata.
  std::vector<RelationInput> inputs{{1, {{0, 0, 10}, {1, 0, 11}}}};
  auto [filename, cleanup] = testFilenameWithCleanup();
  // All the triples fit into a single block.
  auto [blocks, metaData, reader] =
      writeAndOpenRelations(inputs, filename, 125);
  ASSERT_EQ(blocks.size(), 1);
  ASSERT_TRUE(blocks.at(0).graphInfo_.has_value());
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  auto makeScanSpecAndBlocks =
      [&blocks](ScanSpecification::GraphFilter filter) {
        return CompressedRelationReader::ScanSpecAndBlocks{
            ScanSpecification{std::nullopt, std::nullopt, std::nullopt,
                              makeLocalVocab(), std::move(filter)},
            getBlockMetadataRangesfromVec(blocks)};
      };

  // Both graphs of the single `col0Id` are known from the metadata, so the
  // block doesn't have to be read although the `col0Id` appears twice.
  {
    auto scanSpecAndBlocks =
        makeScanSpecAndBlocks(ScanSpecification::GraphFilter::All());
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, true, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1, 10}, {1, 11}}, result);
    EXPECT_EQ(numBlocksRead, 0);
  }

  // The graph filter is also applied to the graphs that come from the metadata.
  {
    auto scanSpecAndBlocks = makeScanSpecAndBlocks(
        ScanSpecification::GraphFilter::Whitelist({V(11)}));
    auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
        *reader, scanSpecAndBlocks, true, std::nullopt, locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1, 11}}, result);
    EXPECT_EQ(numBlocksRead, 0);
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsWithExhaustedIdFilter) {
  // Two small relations that share a single block.
  std::vector<RelationInput> inputs{{1, {{0, 0}}}, {2, {{0, 0}}}};
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] =
      writeAndOpenRelations(inputs, filename, 125);
  ASSERT_EQ(blocks.size(), 1);
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};

  // Only the smaller of the two `col0Id`s is requested. The block has to be
  // read because it contains two `col0Id`s, and the larger one is then
  // discarded although the requested IDs are already exhausted at that point.
  auto [result, numBlocksRead, numBlocksAll] = getDistinctCol0Ids(
      *reader, scanSpecAndBlocks, false, std::vector{V(1)}, locatedTriples);
  checkThatTablesAreEqual(std::vector<RowInput>{{1}}, result);
  EXPECT_EQ(numBlocksRead, 1);
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsWithDeltaTriples) {
  // Relation 1 is large enough to span several blocks, each of which contains
  // nothing but its `col0Id`. The small relations 2 and 3 share a single block.
  constexpr int numTriplesOfRelation1 = 20;
  constexpr int graph = 103496581;
  std::vector<RelationInput> inputs{{1, {}}, {2, {{0, 0}}}, {3, {{0, 0}}}};
  for (int i = 0; i < numTriplesOfRelation1; ++i) {
    inputs.at(0).col1And2_.push_back({0, i});
  }
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  ASSERT_GT(blocks.size(), 2);
  auto tripleOfRelation1 = [](int col2) {
    return IdTriple<>{{V(1), V(0), V(col2), V(graph)}};
  };

  // Compute the distinct `col0Id`s in the presence of the given delta triples.
  auto getIds = [&reader](const LocatedTriplesPerBlock& locatedTriples,
                          bool addGraphColumn = false,
                          ScanSpecification::GraphFilter graphFilter =
                              ScanSpecification::GraphFilter::All()) {
    CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
        ScanSpecification{std::nullopt, std::nullopt, std::nullopt,
                          makeLocalVocab(), std::move(graphFilter)},
        getBlockMetadataRangesfromVec(locatedTriples.getAugmentedMetadata())};
    return getDistinctCol0Ids(*reader, scanSpecAndBlocks, addGraphColumn,
                              std::nullopt, locatedTriples);
  };

  // Without any delta triples, only the block of the small relations has to be
  // read. This is the baseline for the comparisons below.
  auto noDeltaTriples = makeLocatedTriplesPerBlock(blocks, {}, true);
  auto baseline = getIds(noDeltaTriples);
  checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}},
                          baseline.idTable_);
  EXPECT_LT(baseline.numBlocksRead_, baseline.numBlocksAll_);

  // Deleting a single triple of relation 1 doesn't change that: the block that
  // the deleted triple belongs to still contains nothing but the `col0Id` 1,
  // and it has more rows than there are delta triples for it, so it cannot have
  // become empty.
  {
    auto locatedTriples =
        makeLocatedTriplesPerBlock(blocks, {tripleOfRelation1(5)}, false);
    auto [result, numBlocksRead, numBlocksAll] = getIds(locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}}, result);
    EXPECT_EQ(numBlocksRead, baseline.numBlocksRead_);
  }

  // If all the triples of relation 1 are deleted, then we can no longer rule
  // out that its blocks have become empty, so they have to be read (and its
  // `col0Id` then disappears from the result).
  {
    std::vector<IdTriple<>> triples;
    for (int i = 0; i < numTriplesOfRelation1; ++i) {
      triples.push_back(tripleOfRelation1(i));
    }
    auto locatedTriples =
        makeLocatedTriplesPerBlock(blocks, std::move(triples), false);
    auto [result, numBlocksRead, numBlocksAll] = getIds(locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{2}, {3}}, result);
    EXPECT_GT(numBlocksRead, baseline.numBlocksRead_);
  }

  // An inserted triple with a new `col0Id` appears in the result. Its block
  // then contains more than one `col0Id` (or consists of delta triples only)
  // and hence has to be read.
  {
    auto locatedTriples = makeLocatedTriplesPerBlock(
        blocks, {IdTriple<>{{V(4), V(0), V(0), V(graph)}}}, true);
    auto [result, numBlocksRead, numBlocksAll] = getIds(locatedTriples);
    checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}, {4}}, result);
  }

  // The graphs of a block with delta triples are not known from its metadata
  // (the graph of a deleted triple is still stored there), so such a block has
  // to be read if the graph column is requested ...
  {
    auto graphBaseline = getIds(noDeltaTriples, true);
    checkThatTablesAreEqual(
        std::vector<RowInput>{{1, graph}, {2, graph}, {3, graph}},
        graphBaseline.idTable_);
    auto locatedTriples =
        makeLocatedTriplesPerBlock(blocks, {tripleOfRelation1(5)}, false);
    auto [result, numBlocksRead, numBlocksAll] = getIds(locatedTriples, true);
    checkThatTablesAreEqual(
        std::vector<RowInput>{{1, graph}, {2, graph}, {3, graph}}, result);
    EXPECT_GT(numBlocksRead, graphBaseline.numBlocksRead_);
  }

  // ... or if there is a graph filter that would otherwise be evaluated on the
  // metadata alone.
  {
    auto whitelist = [] {
      return ScanSpecification::GraphFilter::Whitelist({V(graph)});
    };
    auto filterBaseline = getIds(noDeltaTriples, false, whitelist());
    checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}},
                            filterBaseline.idTable_);
    auto locatedTriples =
        makeLocatedTriplesPerBlock(blocks, {tripleOfRelation1(5)}, false);
    auto [result, numBlocksRead, numBlocksAll] =
        getIds(locatedTriples, false, whitelist());
    checkThatTablesAreEqual(std::vector<RowInput>{{1}, {2}, {3}}, result);
    EXPECT_GT(numBlocksRead, filterBaseline.numBlocksRead_);
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsYieldsSeveralChunks) {
  // More `col0Id`s than fit into a single chunk of the result, in three blocks
  // (the `col0Id`s of a block always end up in the same chunk).
  constexpr int numRelations = 250'001;
  std::vector<RelationInput> inputs;
  inputs.reserve(numRelations);
  for (int i = 0; i < numRelations; ++i) {
    inputs.push_back({i, {{0, 0}}});
  }
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] =
      writeAndOpenRelations(inputs, filename, 125'000);
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};

  auto range = reader->getDistinctCol0Ids(
      scanSpecAndBlocks, false, std::nullopt,
      std::make_shared<ad_utility::CancellationHandle<>>(), locatedTriples,
      executor());
  size_t numTables = 0;
  size_t numRows = 0;
  for (const IdTable& table : range) {
    ++numTables;
    numRows += table.numRows();
  }
  EXPECT_EQ(numRows, numRelations);
  EXPECT_GT(numTables, 1);
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsOnlySupportsFullScans) {
  std::vector<RelationInput> inputs{{1, {{0, 0}}}};
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{V(1), std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};
  AD_EXPECT_THROW_WITH_MESSAGE(
      getDistinctCol0Ids(*reader, scanSpecAndBlocks, false, std::nullopt,
                         emptyLocatedTriples),
      ::testing::HasSubstr("only supports full scans"));
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getDistinctCol0IdsChecksItsPreconditions) {
  std::vector<RelationInput> inputs{{1, {{0, 0}}}, {2, {{0, 0}}}};
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};
  // The generator is lazy, so the checks only fire once it is consumed.
  auto consume = [&reader, &scanSpecAndBlocks](
                     std::optional<std::vector<Id>> idFilter,
                     CompressedRelationReader::CancellationHandle handle) {
    for ([[maybe_unused]] const IdTable& table : reader->getDistinctCol0Ids(
             scanSpecAndBlocks, false, std::move(idFilter), std::move(handle),
             emptyLocatedTriples, executor())) {
    }
  };

  EXPECT_THROW(consume(std::nullopt, nullptr), ad_utility::Exception);

  // The `idFilter` has to be sorted. This is only checked if the expensive
  // checks are enabled, and violating it without that check is undefined
  // behavior, so the call is not made at all in that case.
  if (ad_utility::areExpensiveChecksEnabled) {
    EXPECT_THROW(consume(std::vector{V(2), V(1)},
                         std::make_shared<ad_utility::CancellationHandle<>>()),
                 ad_utility::Exception);
  }
}

// Test that `getDistinctColIdsAndCounts` yields the same counts as grouping
// the rows of a full scan, both for the `col0Id`s and for the `col1Id`s of a
// fixed `col0Id`.
TEST(CompressedRelationReader, getDistinctColIdsAndCounts) {
  // Relation 1 spans several blocks of its own, its `col1Id` changes every
  // three rows. Relations 2 to 30 have two triples each, so their blocks
  // contain several `col0Id`s. Relation 31 also spans several blocks of its
  // own, its `col1Id` changes only once, after four rows (so the blocks that
  // are known from their metadata come after the last block that is read).
  constexpr int graph = 103496581;
  std::vector<RelationInput> inputs{{1, {}}};
  for (int i = 0; i < 20; ++i) {
    inputs.at(0).col1And2_.push_back({i / 3, i});
  }
  for (int col0 = 2; col0 <= 30; ++col0) {
    inputs.push_back({col0, {{0, 0}, {0, 1}}});
  }
  inputs.push_back({31, {}});
  for (int i = 0; i < 20; ++i) {
    inputs.back().col1And2_.push_back({i < 4 ? 0 : 1, i});
  }
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();

  // Expect that the counts for the `col0Id`s (or for the `col1Id`s of the
  // `col0Id` if it is given) are those of the rows of the scan, with the
  // `limitOffset` applied to these rows. Return the number of distinct values.
  auto expectCountsOfScan = [&](const LocatedTriplesPerBlock& locatedTriples,
                                std::optional<Id> col0Id,
                                LimitOffsetClause limitOffset = {},
                                source_location l = AD_CURRENT_SOURCE_LOC()) {
    auto trace = generateLocationTrace(l);
    CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
        ScanSpecification{col0Id, std::nullopt, std::nullopt},
        getBlockMetadataRangesfromVec(locatedTriples.getAugmentedMetadata())};
    auto scan = reader->scan(scanSpecAndBlocks, {}, cancellationHandle,
                             locatedTriples, executor(), limitOffset);
    IdTable expected{2, ad_utility::makeUnlimitedAllocator<Id>()};
    for (Id colId : scan.getColumn(0)) {
      if (!expected.empty() && expected.getColumn(0).back() == colId) {
        Id count = expected.getColumn(1).back();
        expected.getColumn(1).back() = I(count.getInt() + 1);
      } else {
        expected.push_back({colId, I(1)});
      }
    }
    EXPECT_EQ(reader->getDistinctColIdsAndCounts(
                  col0Id.has_value() ? 1 : 0, scanSpecAndBlocks,
                  cancellationHandle, locatedTriples, executor(), limitOffset),
              expected);
    return expected.numRows();
  };

  // Without delta triples, there are 31 distinct `col0Id`s, 7 distinct
  // `col1Id`s for the `col0Id` 1, and 2 for the `col0Id` 31.
  auto noDeltaTriples = makeLocatedTriplesPerBlock(blocks, {}, true);
  EXPECT_EQ(expectCountsOfScan(noDeltaTriples, std::nullopt), 31);
  EXPECT_EQ(expectCountsOfScan(noDeltaTriples, V(1)), 7);
  EXPECT_EQ(expectCountsOfScan(noDeltaTriples, V(31)), 2);

  // LIMIT and OFFSET apply to the rows of the scan, also when they start or end
  // in the middle of a block or of a group.
  for (uint64_t offset : {0, 5, 21}) {
    for (std::optional<uint64_t> limit :
         {std::optional<uint64_t>{1}, std::optional<uint64_t>{9},
          std::optional<uint64_t>{}}) {
      expectCountsOfScan(noDeltaTriples, std::nullopt, {limit, offset});
      expectCountsOfScan(noDeltaTriples, V(1), {limit, offset});
    }
  }

  // Inserted triples are counted. The triple `1 100 0` is located in the first
  // block of relation 2, which then is the last block of the scan for the
  // `col0Id` 1, so only part of it belongs to that scan.
  auto inserted =
      makeLocatedTriplesPerBlock(blocks,
                                 {IdTriple<>{{V(1), V(100), V(0), V(graph)}},
                                  IdTriple<>{{V(1), V(2), V(50), V(graph)}},
                                  IdTriple<>{{V(15), V(0), V(2), V(graph)}}},
                                 true);
  expectCountsOfScan(inserted, std::nullopt);
  expectCountsOfScan(inserted, V(1));

  // Deleted triples are not counted.
  auto deleted =
      makeLocatedTriplesPerBlock(blocks,
                                 {IdTriple<>{{V(1), V(2), V(7), V(graph)}},
                                  IdTriple<>{{V(15), V(0), V(1), V(graph)}}},
                                 false);
  expectCountsOfScan(deleted, std::nullopt);
  expectCountsOfScan(deleted, V(1));
}

// Test that `getDistinctColIdsAndCounts` doesn't count the rows of a block that
// is read, but whose graphs the graph filter doesn't allow.
TEST(CompressedRelationReader, getDistinctColIdsAndCountsWithGraphFilter) {
  // Relations 1 to 12 with two triples each, three relations per block, so
  // each block contains several `col0Id`s. The blocks alternate between the
  // graphs 10 and 11.
  std::vector<RelationInput> inputs;
  for (int col0 = 1; col0 <= 12; ++col0) {
    int graph = (col0 - 1) / 3 % 2 == 0 ? 10 : 11;
    inputs.push_back({col0, {{0, 0, graph}, {0, 1, graph}}});
  }
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 4);
  ASSERT_EQ(blocks.size(), 4);
  ASSERT_EQ(blocks.at(1).firstTriple_.col0Id_, V(4));
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();

  // Only the rows of the blocks in the graph 10 are counted.
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt,
                        makeLocalVocab(),
                        ScanSpecification::GraphFilter::Whitelist({V(10)})},
      getBlockMetadataRangesfromVec(blocks)};
  auto result = reader->getDistinctColIdsAndCounts(
      0, scanSpecAndBlocks,
      std::make_shared<ad_utility::CancellationHandle<>>(), locatedTriples,
      executor(), {});
  EXPECT_EQ(result, makeIdTableFromVector({{V(1), I(2)},
                                           {V(2), I(2)},
                                           {V(3), I(2)},
                                           {V(7), I(2)},
                                           {V(8), I(2)},
                                           {V(9), I(2)}}));
}

// Test that `getDistinctColIdsAndCounts` counts a triple that occurs in several
// graphs only once, like a scan without the graph column.
TEST(CompressedRelationReader, getDistinctColIdsAndCountsDuplicatesInGraphs) {
  // The triple `1 0 0` occurs in the graphs 0 and 1. All triples are in the
  // same block, which has a single `col0Id` and a single `col1Id`.
  std::vector<RelationInput> inputs{{1, {{0, 0, 0}, {0, 0, 1}, {0, 1, 0}}}};
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  auto locatedTriples = makeLocatedTriplesPerBlock(blocks, {}, true);
  auto getCounts = [&](std::optional<Id> col0Id) {
    return reader->getDistinctColIdsAndCounts(
        col0Id.has_value() ? 1 : 0,
        {ScanSpecification{col0Id, std::nullopt, std::nullopt},
         getBlockMetadataRangesfromVec(blocks)},
        std::make_shared<ad_utility::CancellationHandle<>>(), locatedTriples,
        executor(), {});
  };

  // There are two distinct triples, both with `col0Id` 1 and `col1Id` 0.
  EXPECT_THAT(getCounts(std::nullopt),
              matchesIdTableFromVector({{V(1), I(2)}}));
  EXPECT_THAT(getCounts(V(1)), matchesIdTableFromVector({{V(0), I(2)}}));
}

// Test that the `BlockSelector` of `getDistinctCol0Ids` requires a
// cancellation handle that is not `nullptr`.
TEST(CompressedRelationReader, blockSelectorRequiresCancellationHandle) {
  using GF = ScanSpecification::GraphFilter;
  CompressedRelationReader::FilterDuplicatesAndGraphs filter{GF::All(), 0,
                                                             false};
  std::optional<std::vector<Id>> idFilter;
  auto makeSelector = [&](CompressedRelationReader::CancellationHandle handle) {
    auto allocator = ad_utility::testing::makeAllocator();
    distinctCol0Ids::BlockSelector selector(
        filter, false, idFilter, emptyLocatedTriples, handle, allocator);
  };
  EXPECT_NO_THROW(
      makeSelector(std::make_shared<ad_utility::CancellationHandle<>>()));
  AD_EXPECT_THROW_WITH_MESSAGE(
      makeSelector(nullptr),
      ::testing::HasSubstr("cancellationHandle_ != nullptr"));
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, getResultSizeImpl) {
  using ScanSpecAndBlocks = CompressedRelationReader::ScanSpecAndBlocks;
  auto index = ad_utility::testing::makeTestIndex("getResultSizeImpl", "");
  DeltaTriplesManager& deltaTriplesManager = index.deltaTriplesManager();
  deltaTriplesManager.modify<void>([](DeltaTriples& dt) {
    auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
    dt.insertTriples(handle, {IdTriple{{I(0), I(1), I(2), I(3)}},
                              IdTriple{{I(0), I(4), I(5), I(3)}}});
  });
  auto sharedLocatedTriplesSnapshot =
      deltaTriplesManager.getCurrentLocatedTriplesSharedState();
  const auto& locatedTriplesSnapshot = *sharedLocatedTriplesSnapshot;
  auto& impl = index.getImpl();
  auto expectResultSizes = [&impl, &locatedTriplesSnapshot](
                               Permutation::Enum p,
                               const ScanSpecification& scanSpec, size_t lower,
                               size_t upper, size_t exact,
                               ad_utility::source_location sourceLocation =
                                   AD_CURRENT_SOURCE_LOC()) {
    auto loc = generateLocationTrace(sourceLocation);
    auto& perm = impl.getPermutation(p);
    auto& reader = perm.reader();
    auto augmentedBlocks =
        perm.getAugmentedMetadataForPermutation(locatedTriplesSnapshot);
    auto& ltpb = locatedTriplesSnapshot.getLocatedTriplesForPermutation<false>(
        perm.permutation());
    auto [actual_lower, actual_upper] = reader.getSizeEstimateForScan(
        ScanSpecAndBlocks{scanSpec, augmentedBlocks}, ltpb);
    EXPECT_THAT(actual_lower, testing::Eq(lower));
    EXPECT_THAT(actual_upper, testing::Eq(upper));
    auto actual_exact = reader.getResultSizeOfScan(
        ScanSpecAndBlocks{scanSpec, augmentedBlocks}, ltpb,
        std::make_shared<ad_utility::CancellationHandle<>>());
    EXPECT_THAT(actual_exact, testing::Eq(exact));
  };
  // The Scans request all triples of the one and only block.
  for (auto perm : Permutation::ALL) {
    expectResultSizes(perm, {std::nullopt, std::nullopt, std::nullopt}, 0, 2,
                      2);
  }
  expectResultSizes(Permutation::SPO, {I(0), std::nullopt, std::nullopt}, 0, 2,
                    2);
  // Not all triples of the block are requested. The size estimate is truncated
  // by a factor which is a RuntimeParameter.
  expectResultSizes(Permutation::PSO, {I(1), std::nullopt, std::nullopt}, 0, 1,
                    1);
  expectResultSizes(Permutation::PSO, {I(1), I(5), std::nullopt}, 0, 1, 0);
}

// Test that the exact size of a scan counts a triple that occurs in several
// graphs only once, also when it is in a block that is neither the first nor
// the last block of the scan (the metadata of such a block cannot be used).
TEST(CompressedRelationReader, getResultSizeOfScanDuplicatesInGraphs) {
  // A relation that spans three blocks, where the triple `1 0 16` occurs in
  // the graphs 42 and 43 and both occurrences are in the middle block.
  std::vector<RelationInput> inputs{{1, {}}};
  for (int i = 0; i < 20; ++i) {
    inputs.at(0).col1And2_.push_back({0, 2 * i, 42});
    if (i == 8) {
      inputs.at(0).col1And2_.push_back({0, 2 * i, 43});
    }
  }
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  ASSERT_EQ(blocks.size(), 3);
  ASSERT_TRUE(blocks.at(1).containsDuplicatesWithDifferentGraphs_);
  auto locatedTriples = makeLocatedTriplesPerBlock(blocks, {}, true);
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{V(1), std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};

  // The 21 rows are 20 distinct triples.
  EXPECT_EQ(reader->getResultSizeOfScan(
                scanSpecAndBlocks, locatedTriples,
                std::make_shared<ad_utility::CancellationHandle<>>()),
            20u);

  // The same holds when one of the two occurrences is deleted (the middle
  // block then has only a deleted triple and is read for that reason alone).
  auto oneOccurrenceDeleted = makeLocatedTriplesPerBlock(
      blocks, {IdTriple<>{{V(1), V(0), V(16), V(43)}}}, false);
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndAugmentedBlocks{
      ScanSpecification{V(1), std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(
          oneOccurrenceDeleted.getAugmentedMetadata())};
  EXPECT_EQ(reader->getResultSizeOfScan(
                scanSpecAndAugmentedBlocks, oneOccurrenceDeleted,
                std::make_shared<ad_utility::CancellationHandle<>>()),
            20u);

  // Deleting a triple that occurs in one graph only reduces the size by one.
  auto otherTripleDeleted = makeLocatedTriplesPerBlock(
      blocks, {IdTriple<>{{V(1), V(0), V(18), V(42)}}}, false);
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndAugmentedBlocks2{
      ScanSpecification{V(1), std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(otherTripleDeleted.getAugmentedMetadata())};
  EXPECT_EQ(reader->getResultSizeOfScan(
                scanSpecAndAugmentedBlocks2, otherTripleDeleted,
                std::make_shared<ad_utility::CancellationHandle<>>()),
            19u);
}

// Test that the exact size computation of a scan checks the cancellation
// handle before each block that it has to read (the first and the last block
// of the scan, and the blocks in between that contain located triples or a
// triple that occurs in several graphs).
TEST(CompressedRelationReader, getResultSizeOfScanIsCancellable) {
  // A relation that spans three blocks, with a triple inserted into the middle
  // block, so that the exact size can only be computed by reading all three.
  std::vector<RelationInput> inputs{{1, {}}};
  for (int i = 0; i < 20; ++i) {
    inputs.at(0).col1And2_.push_back({0, 2 * i});
  }
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] = writeAndOpenRelations(inputs, filename, 8);
  ASSERT_EQ(blocks.size(), 3);
  auto locatedTriples = makeLocatedTriplesPerBlock(
      blocks, {IdTriple<>{{V(1), V(0), V(17), g}}}, true);
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{V(1), std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(locatedTriples.getAugmentedMetadata())};

  // With a handle that is not cancelled, the inserted triple is counted.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  EXPECT_EQ(
      reader->getResultSizeOfScan(scanSpecAndBlocks, locatedTriples, handle),
      21u);

  // With a cancelled handle, the computation throws.
  handle->cancel(ad_utility::CancellationState::MANUAL);
  EXPECT_THROW(
      reader->getResultSizeOfScan(scanSpecAndBlocks, locatedTriples, handle),
      ad_utility::CancellationException);
}

// Test that `getDistinctCol0Ids` with an `idFilter` checks the cancellation
// handle while it searches the blocks for the requested IDs, which happens
// before any block is read.
TEST(CompressedRelationReader, getDistinctCol0IdsWithIdFilterIsCancellable) {
  // Two small relations that share a single block.
  std::vector<RelationInput> inputs{{1, {{0, 0}}}, {2, {{0, 0}}}};
  addGraphColumnIfNecessary(inputs);
  auto [filename, cleanup] = testFilenameWithCleanup();
  auto [blocks, metaData, reader] =
      writeAndOpenRelations(inputs, filename, 125);
  LocatedTriplesPerBlock locatedTriples{};
  locatedTriples.setOriginalMetadata(blocks);
  locatedTriples.updateAugmentedMetadata();
  CompressedRelationReader::ScanSpecAndBlocks scanSpecAndBlocks{
      ScanSpecification{std::nullopt, std::nullopt, std::nullopt},
      getBlockMetadataRangesfromVec(blocks)};

  // With a cancelled handle, the first request for a result throws.
  auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
  handle->cancel(ad_utility::CancellationState::MANUAL);
  auto range =
      reader->getDistinctCol0Ids(scanSpecAndBlocks, false, std::vector{V(1)},
                                 handle, locatedTriples, executor());
  EXPECT_THROW(range.begin(), ad_utility::CancellationException);
}

namespace {
using FLT =
    CompressedRelationReader::ScanSpecAndBlocksAndBounds::FirstAndLastTriple;
// Helper matcher for `FirstAndLastTriple`.
::testing::Matcher<const FLT&> FirstAndLastTripleEq(
    const CompressedBlockMetadata::PermutedTriple& expectedFirst,
    const CompressedBlockMetadata::PermutedTriple& expectedLast) {
  using ::testing::Eq;
  return ::testing::AllOf(AD_FIELD(FLT, firstTriple_, Eq(expectedFirst)),
                          AD_FIELD(FLT, lastTriple_, Eq(expectedLast)));
}

}  // namespace

// _____________________________________________________________________________
TEST(CompressedRelationReader, getFirstAndLastTripleIgnoringGraph) {
  ad_utility::testing::TestIndexConfig testIndexConfig;
  testIndexConfig.indexType = qlever::Filetype::NQuad;
  testIndexConfig.turtleInput =
      "<a> <a> <a> <g1> . <a> <a> <d> <g2> . <a> <a> <h> <g3> ."
      "<a> <a> <b> <g1> . <a> <a> <e> <g2> . <a> <a> <i> <g3> ."
      "<a> <b> <c> <g1> . <a> <b> <f> <g2> . <a> <b> <j> <g3> ."
      "<a> <b> <d> <g1> . <a> <b> <g> <g2> . <a> <b> <k> <g3> .";
  auto index = ad_utility::testing::makeTestIndex(
      "getFirstAndLastTripleIgnoringGraph", std::move(testIndexConfig));
  auto currentSnapshot =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  auto permutationEnum = Permutation::Enum::SPO;
  const auto& permutation = index.getImpl().getPermutation(permutationEnum);
  const auto& locatedTriplesPerBlock =
      currentSnapshot->getLocatedTriplesForPermutation<false>(permutationEnum);

  auto getId = [&index](std::string_view iri) {
    return toValueId(
               TripleComponent{
                   ad_utility::triple_component::Iri::fromIriref(iri)},
               index)
        .value();
  };
  auto a = getId("<a>");
  auto b = getId("<b>");
  auto c = getId("<c>");
  auto i = getId("<i>");
  auto k = getId("<k>");
  auto g1 = getId("<g1>");
  auto g2 = getId("<g2>");
  auto g3 = getId("<g3>");

  auto getTriples = [&permutation, &currentSnapshot, permutationEnum, &index,
                     &locatedTriplesPerBlock](std::optional<Id> col0,
                                              std::optional<Id> col1,
                                              std::optional<Id> graphId) {
    ScanSpecification scanSpecification{
        std::move(col0),
        std::move(col1),
        std::nullopt,
        {},
        graphId.has_value() ? ScanSpecification::GraphFilter::Whitelist(
                                  {std::move(graphId).value()})
                            : ScanSpecification::GraphFilter::All()};
    CompressedRelationReader::ScanSpecAndBlocks metadataAndBlocks{
        std::move(scanSpecification),
        permutation.getAugmentedMetadataForPermutation(*currentSnapshot)};
    const auto& reader =
        index.getImpl().getPermutation(permutationEnum).reader();
    return reader.getFirstAndLastTripleIgnoringGraph(metadataAndBlocks,
                                                     locatedTriplesPerBlock);
  };
  using PT = CompressedBlockMetadata::PermutedTriple;
  using ::testing::Optional;

  // The test result should not be affected by the graph. It should be
  // independent of that.
  std::array<std::optional<Id>, 4> allGraphs{std::nullopt, g1, g2, g3};
  for (auto graphId : allGraphs) {
    EXPECT_THAT(
        getTriples(std::nullopt, std::nullopt, graphId),
        Optional(FirstAndLastTripleEq(PT{a, a, a, g1}, PT{a, b, k, g3})));
    EXPECT_THAT(
        getTriples(a, std::nullopt, graphId),
        Optional(FirstAndLastTripleEq(PT{a, a, a, g1}, PT{a, b, k, g3})));
    EXPECT_THAT(
        getTriples(a, a, graphId),
        Optional(FirstAndLastTripleEq(PT{a, a, a, g1}, PT{a, a, i, g3})));
    EXPECT_THAT(
        getTriples(a, b, graphId),
        Optional(FirstAndLastTripleEq(PT{a, b, c, g1}, PT{a, b, k, g3})));
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, ensureDummyBlockWith6ColumnsDoesntCauseIssues) {
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  ad_utility::testing::TestIndexConfig testIndexConfig;
  testIndexConfig.usePatterns = true;
  testIndexConfig.indexType = qlever::Filetype::NQuad;
  testIndexConfig.turtleInput =
      "<a> <a> <a> <g1> . <a> <a> <d> <g2> . <a> <a> <h> <g3> ."
      "<a> <a> <b> <g1> . <a> <a> <e> <g2> . <a> <a> <i> <g3> ."
      "<a> <b> <c> <g1> . <a> <b> <f> <g2> . <a> <b> <j> <g3> ."
      "<a> <b> <d> <g1> . <a> <b> <g> <g2> . <a> <b> <k> <g3> .";
  auto index = ad_utility::testing::makeTestIndex(
      "ensureDummyBlockWith6ColumnsDoesntCauseIssues",
      std::move(testIndexConfig));
  index.deltaTriplesManager().modify<void>(
      [cancellationHandle, &index](DeltaTriples& deltaTriples) {
        LocalVocabEntry entry = ad_utility::testing::iriLocalVocabEntry(
            "<zzz>", index.getLocalVocabContext());
        auto getLocalVocabId = ad_utility::testing::makeGetLocalVocabId();
        Id id = getLocalVocabId(entry);
        // Insert a single triple at the end.
        deltaTriples.insertTriples(cancellationHandle,
                                   {IdTriple{{id, id, id, id}}});
      });
  auto sharedLocatedTriplesSnapshot =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  for (bool usePatternPermutation : {false, true}) {
    auto permutationEnum =
        usePatternPermutation ? Permutation::Enum::PSO : Permutation::Enum::SPO;
    const auto& permutation = index.getImpl().getPermutation(permutationEnum);

    ScanSpecification scanSpecification{std::nullopt, std::nullopt,
                                        std::nullopt};
    CompressedRelationReader::ScanSpecAndBlocks metadataAndBlocks{
        std::move(scanSpecification),
        permutation.getAugmentedMetadataForPermutation(
            *sharedLocatedTriplesSnapshot)};

    std::vector<ColumnIndex> additionalColumns{ADDITIONAL_COLUMN_GRAPH_ID};
    if (usePatternPermutation) {
      additionalColumns.push_back(ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN);
      additionalColumns.push_back(ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN);
    }

    while (!additionalColumns.empty()) {
      auto blocks = index.getImpl()
                        .getPermutation(permutationEnum)
                        .lazyScan(metadataAndBlocks, std::nullopt,
                                  additionalColumns, cancellationHandle,
                                  *sharedLocatedTriplesSnapshot, executor());
      for (const IdTable& block : blocks) {
        EXPECT_EQ(block.numColumns(), 3 + additionalColumns.size());
      }
      additionalColumns.pop_back();
    }
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, onlyRequestingObjectPatternsWorks) {
  // Regression test for an issue introduced in
  // https://github.com/ad-freiburg/qlever/pull/2632
  auto* qec = ad_utility::testing::getQec();
  auto& index = qec->getIndex();
  auto sharedLocatedTriplesSnapshot =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  auto permutationEnum = Permutation::Enum::PSO;
  const auto& permutation = index.getImpl().getPermutation(permutationEnum);

  ScanSpecification scanSpecification{std::nullopt, std::nullopt, std::nullopt};
  CompressedRelationReader::ScanSpecAndBlocks metadataAndBlocks{
      std::move(scanSpecification),
      permutation.getAugmentedMetadataForPermutation(
          *sharedLocatedTriplesSnapshot)};

  std::vector<ColumnIndex> additionalColumns{
      ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN};

  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  auto blocks = index.getImpl()
                    .getPermutation(permutationEnum)
                    .lazyScan(metadataAndBlocks, std::nullopt,
                              additionalColumns, cancellationHandle,
                              *sharedLocatedTriplesSnapshot, executor());
  for (const IdTable& block : blocks) {
    EXPECT_EQ(block.numColumns(), 4);
  }
}

// Test that `lazyScan` yields the blocks of a relation in order, independently
// of the executor and of the number of blocks in flight, that it applies the
// `LimitOffsetClause`, and that it throws when cancelled.
TEST(CompressedRelationReader, lazyScan) {
  // A relation that spans many blocks (the test index has two rows per block),
  // with other triples before and after it, such that the first and the last
  // block are only partially part of the scan.
  std::string turtle = "<a> <o> <o> . <b> <p> <o> . <a> <q> <o> . ";
  for (size_t i = 0; i < 30; ++i) {
    absl::StrAppend(&turtle, "<a> <p> <o", i, "> . ");
  }
  auto index = ad_utility::testing::makeTestIndex(turtle);
  auto getId = ad_utility::testing::makeGetId(index);
  std::vector<Id> expected;
  for (size_t i = 0; i < 30; ++i) {
    expected.push_back(getId(absl::StrCat("<o", i, ">")));
  }
  ql::ranges::sort(expected);

  auto snapshot =
      index.deltaTriplesManager().getCurrentLocatedTriplesSharedState();
  const auto& permutation = index.getImpl().getPermutation(Permutation::SPO);
  ScanSpecification scanSpec{getId("<a>"), getId("<p>"), std::nullopt};
  auto blocks = CompressedRelationReader::convertBlockMetadataRangesToVector(
      permutation.getScanSpecAndBlocks(scanSpec, *snapshot).blockMetadata_);
  ASSERT_GT(blocks.size(), 10);
  const auto& locatedTriples =
      permutation.getLocatedTriplesForPermutation(*snapshot);
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();

  auto lazyScan = [&](qlever::Executor scanExecutor,
                      const LimitOffsetClause& limitOffset = {}) {
    return permutation.reader().lazyScan(scanSpec, blocks, {},
                                         cancellationHandle, locatedTriples,
                                         std::move(scanExecutor), limitOffset);
  };
  // Return the concatenation of the (only) column of all the yielded blocks.
  auto collect = [](auto& scan) {
    std::vector<Id> result;
    for (const IdTable& block : scan) {
      EXPECT_FALSE(block.empty());
      ql::ranges::copy(block.getColumn(0), std::back_inserter(result));
    }
    return result;
  };

  // The result must not depend on the number of blocks that are read
  // concurrently, nor on the executor on which they are read.
  boost::asio::thread_pool ownPool{3};
  for (size_t numBlocksInFlight : {1, 2, 5}) {
    auto reset = setRuntimeParameterForTest<
        &RuntimeParameters::lazyIndexScanNumBlocksInFlight_>(numBlocksInFlight);
    for (const auto& scanExecutor :
         {executor(), qlever::Executor{ownPool.get_executor()}}) {
      auto scan = lazyScan(scanExecutor);
      EXPECT_THAT(collect(scan), ::testing::ElementsAreArray(expected));
      EXPECT_EQ(scan.details().numBlocksRead_, blocks.size());
      EXPECT_EQ(scan.details().numElementsYielded_, expected.size());

      for (const LimitOffsetClause& limitOffset :
           std::vector<LimitOffsetClause>{{3, 0},
                                          {std::nullopt, 7},
                                          {5, 4},
                                          {0, 0},
                                          {100, 29},
                                          {std::nullopt, 100}}) {
        auto expectedPart = expected;
        expectedPart.resize(limitOffset.upperBound(expectedPart.size()));
        expectedPart.erase(expectedPart.begin(),
                           expectedPart.begin() +
                               limitOffset.actualOffset(expectedPart.size()));
        auto scanWithLimit = lazyScan(scanExecutor, limitOffset);
        EXPECT_THAT(collect(scanWithLimit),
                    ::testing::ElementsAreArray(expectedPart));
        EXPECT_EQ(scanWithLimit.details().numElementsYielded_,
                  expectedPart.size());
      }
    }
  }

  // A scan whose cancellation handle is cancelled throws. The cancellation is
  // detected by the tasks on the executor before they read their block.
  auto scan = lazyScan(executor());
  cancellationHandle->cancel(ad_utility::CancellationState::MANUAL);
  EXPECT_THROW(collect(scan), ad_utility::CancellationException);
}

// Test the correct setting of the metadata for the contained graphs.
TEST(CompressedRelationWriter, graphInfoInBlockMetadata) {
  std::vector<RelationInput> inputs;
  for (int i = 1;
       static_cast<size_t>(i) < 10 * MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA;
       ++i) {
    inputs.push_back(RelationInput{
        i, {{i - 1, i + 1, 42}, {i - 1, i + 2, 43}, {i, i - 1, 43}}});
  }
  using namespace ::testing;
  {
    auto [blocks, metadata, reader] =
        writeAndOpenRelations(inputs, "graphInfo1", 12'500'000);
    EXPECT_EQ(blocks.size(), 1);
    EXPECT_FALSE(blocks.at(0).containsDuplicatesWithDifferentGraphs_);
    EXPECT_THAT(blocks.at(0).graphInfo_,
                Optional(UnorderedElementsAre(V(42), V(43))));
  }

  // Now make sure that there are too many different graphs in the block, such
  // that we won't have the graph info in the metadata.
  for (size_t i = 0; i < inputs.size(); ++i) {
    inputs.at(i).col1And2_.at(0).at(2) = i;
  }
  {
    auto [blocks, metadata, reader] =
        writeAndOpenRelations(inputs, "graphInfo1", 12'500'000);
    EXPECT_EQ(blocks.size(), 1);
    EXPECT_FALSE(blocks.at(0).containsDuplicatesWithDifferentGraphs_);
    AD_EXPECT_NULLOPT(blocks.at(0).graphInfo_);
  }

  // There is a duplicate triple (3, 1, 3) that appears in both graphs 0 and 1
  inputs.clear();
  inputs.push_back(RelationInput{3, {{1, 2, 0}, {1, 3, 0}, {1, 3, 1}}});

  {
    auto [blocks, metadata, reader] =
        writeAndOpenRelations(inputs, "graphInfo1", 12'500'000);
    EXPECT_EQ(blocks.size(), 1);
    EXPECT_TRUE(blocks.at(0).containsDuplicatesWithDifferentGraphs_);
    EXPECT_THAT(blocks.at(0).graphInfo_,
                Optional(UnorderedElementsAre(V(0), V(1))));
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, computeUniqueGraphIdsAcrossMultipleBlocks) {
  ad_utility::testing::TestIndexConfig config{
      "<a> <p> <b> <g1> . <c> <p> <d> <g2> . <e> <p> <f> <g1> . <g> <p> <h> "
      "<g2> ."};
  config.indexType = qlever::Filetype::NQuad;
  auto index = ad_utility::testing::makeTestIndex(config);
  auto getId = ad_utility::testing::makeGetId(index);

  auto graphIds = computeUniqueGraphIdsForIndex(index);
  EXPECT_THAT(graphIds, ::testing::UnorderedElementsAre(
                            getId("<g1>").getBits(), getId("<g2>").getBits()));
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, computeUniqueGraphIdsIncludesDefaultGraph) {
  auto index =
      ad_utility::testing::makeTestIndex("<x> <p> <y> . <x> <p2> <z> .");
  auto defaultGraphId = toValueId(
      TripleComponent{
          ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI)},
      index.getImpl());
  ASSERT_TRUE(defaultGraphId.has_value());

  auto graphIds = computeUniqueGraphIdsForIndex(index);
  EXPECT_THAT(graphIds,
              ::testing::UnorderedElementsAre(defaultGraphId->getBits()));
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, computeUniqueGraphIdsHandlesGraphInfoOverflow) {
  std::string nquads;
  std::vector<std::string> expectedGraphs;
  for (size_t i = 0; i < 2 * MAX_NUM_GRAPHS_STORED_IN_BLOCK_METADATA; ++i) {
    std::string graph = absl::StrCat("<g", i, ">");
    absl::StrAppend(&nquads, "<a> <p> <o", i, "> ", graph, " .\n");
    expectedGraphs.push_back(graph);
  }
  ad_utility::testing::TestIndexConfig config{nquads};
  config.indexType = qlever::Filetype::NQuad;
  config.rowsPerBlock = 125'000;
  auto index = ad_utility::testing::makeTestIndex(config);
  auto getId = ad_utility::testing::makeGetId(index);

  std::vector<Id::T> expectedIds;
  for (const auto& graph : expectedGraphs) {
    expectedIds.push_back(getId(graph).getBits());
  }

  auto graphIds = computeUniqueGraphIdsForIndex(index);
  EXPECT_THAT(graphIds, ::testing::UnorderedElementsAreArray(expectedIds));
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, computeUniqueGraphIdsOnEmptyIndex) {
  auto index = ad_utility::testing::makeTestIndex("");

  auto graphIds = computeUniqueGraphIdsForIndex(index);
  EXPECT_THAT(graphIds, ::testing::IsEmpty());
}

// _____________________________________________________________________________
TEST(CompressedRelationReader, computeUniqueGraphIdsRespectsCancellation) {
  auto index = ad_utility::testing::makeTestIndex("<x> <p> <y> .");
  auto cancellationHandle =
      std::make_shared<ad_utility::SharedCancellationHandle::element_type>();
  cancellationHandle->cancel(ad_utility::CancellationState::MANUAL);

  EXPECT_THROW(computeUniqueGraphIdsForIndex(index, cancellationHandle),
               ad_utility::CancellationException);
}

// Test the correct setting of the metadata for the contained graphs.
TEST(CompressedRelationWriter, scanWithGraphs) {
  using ScanSpecAndBlocks = CompressedRelationReader::ScanSpecAndBlocks;
  std::vector<RelationInput> inputs;
  inputs.push_back(RelationInput{42,
                                 {{3, 4, 0},
                                  {3, 4, 1},
                                  {7, 4, 0},
                                  {8, 4, 0},
                                  {8, 5, 0},
                                  {8, 5, 1},
                                  {9, 4, 1},
                                  {9, 5, 1}}});
  using namespace ::testing;
  for (size_t rowsPerBlock : {1, 2, 4, 8, 16}) {
    using GF = ScanSpecification::GraphFilter;
    auto [blocks, metadata, reader] =
        writeAndOpenRelations(inputs, "scanWithGraphs", rowsPerBlock);
    ad_utility::HashSet<Id> graphs{V(0)};
    ScanSpecification spec{V(42),
                           std::nullopt,
                           std::nullopt,
                           {},
                           GF::Whitelist(std::move(graphs))};
    auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
    auto res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)}, {},
        handle, emptyLocatedTriples, executor());
    EXPECT_THAT(res,
                matchesIdTableFromVector({{3, 4}, {7, 4}, {8, 4}, {8, 5}}));

    graphs.clear();
    graphs.insert(V(1));
    spec = ScanSpecification{V(42),
                             std::nullopt,
                             std::nullopt,
                             {},
                             GF::Whitelist(std::move(graphs))};
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)}, {},
        handle, emptyLocatedTriples, executor());
    EXPECT_THAT(res,
                matchesIdTableFromVector({{3, 4}, {8, 5}, {9, 4}, {9, 5}}));

    // Edge case, all graphs are filtered out
    graphs.clear();
    spec = ScanSpecification{V(42),
                             std::nullopt,
                             std::nullopt,
                             {},
                             GF::Whitelist(std::move(graphs))};
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)}, {},
        handle, emptyLocatedTriples, executor());
    EXPECT_THAT(res, matchesIdTableFromVector({}));

    // std::nullopt matches all graphs.
    spec = ScanSpecification{V(42), std::nullopt, std::nullopt, {}, GF::All()};
    std::array additionalColumns{ColumnIndex{ADDITIONAL_COLUMN_GRAPH_ID}};
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)},
        additionalColumns, handle, emptyLocatedTriples, executor());
    EXPECT_THAT(res, matchesIdTableFromVector({{3, 4, 0},
                                               {3, 4, 1},
                                               {7, 4, 0},
                                               {8, 4, 0},
                                               {8, 5, 0},
                                               {8, 5, 1},
                                               {9, 4, 1},
                                               {9, 5, 1}}))
        << "Failed with rowsPerBlock " << rowsPerBlock;

    // std::nullopt matches all graphs, but without `additionalColumns` they
    // should be deduplicated.
    spec = ScanSpecification{V(42), std::nullopt, std::nullopt, {}, GF::All()};
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)}, {},
        handle, emptyLocatedTriples, executor());
    EXPECT_THAT(res, matchesIdTableFromVector(
                         {{3, 4}, {7, 4}, {8, 4}, {8, 5}, {9, 4}, {9, 5}}))
        << "Failed with rowsPerBlock " << rowsPerBlock;

    // With a `columnSubset`, the deduplication still considers all columns.
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)}, {},
        handle, emptyLocatedTriples, executor(), {},
        std::vector<ColumnIndex>{1});
    EXPECT_THAT(res, matchesIdTableFromVector({{4}, {4}, {4}, {5}, {4}, {5}}))
        << "Failed with rowsPerBlock " << rowsPerBlock;

    // A `columnSubset` that is not strictly increasing or contains an index
    // that is not a result column is rejected.
    for (std::vector<ColumnIndex> subset :
         {std::vector<ColumnIndex>{1, 0}, std::vector<ColumnIndex>{1, 1},
          std::vector<ColumnIndex>{2}}) {
      AD_EXPECT_THROW_WITH_MESSAGE(
          reader->scan(
              ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)},
              {}, handle, emptyLocatedTriples, executor(), {}, subset),
          ::testing::HasSubstr("strictly increasing"));
    }

    // std::nullopt matches all graphs, but the default graph ('0' in this test)
    // should be filtered out.
    spec = ScanSpecification{
        V(42), std::nullopt, std::nullopt, {}, GF::Blacklist(V(0))};
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)},
        additionalColumns, handle, emptyLocatedTriples, executor());
    EXPECT_THAT(res, matchesIdTableFromVector(
                         {{3, 4, 1}, {8, 5, 1}, {9, 4, 1}, {9, 5, 1}}))
        << "Failed with rowsPerBlock " << rowsPerBlock;

    // With a `columnSubset` that drops the graph column, the graph filter is
    // still applied.
    res = reader->scan(
        ScanSpecAndBlocks{spec, getBlockMetadataRangesfromVec(blocks)},
        additionalColumns, handle, emptyLocatedTriples, executor(), {},
        std::vector<ColumnIndex>{0});
    EXPECT_THAT(res, matchesIdTableFromVector({{3}, {8}, {9}, {9}}))
        << "Failed with rowsPerBlock " << rowsPerBlock;
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationWriter, blockMustHaveRoomForAtLeastOneRow) {
  std::string filename = gtestCurrentTestName();
  AD_EXPECT_THROW_WITH_MESSAGE(
      (CompressedRelationWriter{1, ad_utility::File{filename, "w"}, 0,
                                executor()}),
      ::testing::HasSubstr("at least one row"));
  ad_utility::deleteFile(filename);
}

// Test that the writer requires an empty file. The blocks are written at the
// offsets that an atomic counter hands out, starting at `0`, see
// `CompressedRelationWriter::compressAndWriteColumn`.
TEST(CompressedRelationWriter, fileMustBeEmpty) {
  auto [filename, cleanup] = testFilenameWithCleanup();
  const std::string content = "someContentThatMustNotBeOverwritten";
  qlever::util::writeFileAtomically(filename, content);
  AD_EXPECT_THROW_WITH_MESSAGE(
      (CompressedRelationWriter{1, ad_utility::File{filename, "r+"}, 2,
                                executor()}),
      ::testing::HasSubstr("requires a file that is empty"));
}

// _____________________________________________________________________________
TEST(CompressedRelationWriter, isInitializedWithCorrectNumberOfTasksInFlight) {
  // The blocks are compressed and written on the executor, so the only thing
  // that the writer controls is the number of blocks that it keeps in flight,
  // which is exactly `permutation-writer-num-blocks-in-flight`, see
  // `CompressedRelationWriter::makeBlockWriteQueue`. In particular, it is
  // neither capped at nor derived from the number of threads of a pool.
  for (size_t numBlocksInFlight : {size_t{1}, size_t{3}, size_t{1337}}) {
    auto reset = setRuntimeParameterForTest<
        &RuntimeParameters::permutationWriterNumBlocksInFlight_>(
        numBlocksInFlight);
    auto [filename, cleanup] = testFilenameWithCleanup();
    CompressedRelationWriter writer{1, ad_utility::File{filename, "w+"}, 2,
                                    executor()};
    EXPECT_EQ(writer.blockWriteQueue_.maxNumTasksInFlight(), numBlocksInFlight);
  }
}

// Test that the queue for the blocks of large relations of a
// `PermutationWriter` is bounded like the block write queue of its writer.
TEST(CompressedRelationWriter, largeRelationBlockQueueFollowsTheWriter) {
  for (size_t numBlocksInFlight : {size_t{1}, size_t{7}}) {
    auto reset = setRuntimeParameterForTest<
        &RuntimeParameters::permutationWriterNumBlocksInFlight_>(
        numBlocksInFlight);
    auto [filename, cleanup] = testFilenameWithCleanup();
    CompressedRelationWriter::WriterAndCallback writerAndCallback{
        std::make_unique<CompressedRelationWriter>(
            4, ad_utility::File{filename, "w+"}, 2, executor()),
        [](ql::span<const CompressedRelationMetadata>) {}};
    EXPECT_EQ(writerAndCallback.writer_->blockWriteQueue_.maxNumTasksInFlight(),
              numBlocksInFlight);
    CompressedRelationWriter::PermutationWriter<false> permutationWriter{
        std::move(writerAndCallback), qlever::KeyOrder{0, 1, 2, 3}, {}, false};
    EXPECT_EQ(permutationWriter.largeRelationBlockQueue_.maxNumTasksInFlight(),
              numBlocksInFlight);
  }
}

// _____________________________________________________________________________
TEST(ScanSpecAndBlocks, removePrefix) {
  using ScanSpecAndBlocks = CompressedRelationReader::ScanSpecAndBlocks;
  std::vector<RelationInput> inputs;
  inputs.push_back(RelationInput{42,
                                 {{0, 0, 0},
                                  {1, 0, 0},
                                  {2, 0, 0},
                                  {3, 0, 0},
                                  {4, 0, 0},
                                  {5, 0, 0},
                                  {6, 0, 0},
                                  {7, 0, 0}}});
  auto [blocks, metadata, reader] =
      writeAndOpenRelations(inputs, "removePrefix", 2);
  ScanSpecification spec{std::nullopt, std::nullopt, std::nullopt};

  auto getSize = [](auto range) {
    size_t counter = 0;
    for ([[maybe_unused]] const auto& _ : range) {
      counter++;
    }
    return counter;
  };

  // Run for 100 times using different splits generated by
  // `getBlockMetadataRangesfromVec()`.
  for (size_t i = 0; i < 100; i++) {
    ScanSpecAndBlocks specAndBlocks{spec,
                                    getBlockMetadataRangesfromVec(blocks)};

    EXPECT_EQ(getSize(specAndBlocks.getBlockMetadataView()), 4);

    specAndBlocks.removePrefix(1);
    EXPECT_EQ(getSize(specAndBlocks.getBlockMetadataView()), 3);

    specAndBlocks.removePrefix(2);
    EXPECT_EQ(getSize(specAndBlocks.getBlockMetadataView()), 1);

    // Should not overrun.
    specAndBlocks.removePrefix(3);
    EXPECT_EQ(getSize(specAndBlocks.getBlockMetadataView()), 0);

    // Should be no-op.
    specAndBlocks.removePrefix(12);
    EXPECT_EQ(getSize(specAndBlocks.getBlockMetadataView()), 0);
  }
}

// _____________________________________________________________________________
TEST(CompressedBlockMetadata, invariantChecks) {
  std::vector<CompressedBlockMetadata> blocks;
  blocks.emplace_back();
  blocks.back().firstTriple_ = {V(1), V(2), V(3), V(13)};
  blocks.back().lastTriple_ = {V(1), V(2), V(4), V(13)};
  blocks.emplace_back();
  // Violates the precondition, the first triple of the second block is not
  // larger than the last triple of the first block.
  blocks.back().firstTriple_ = {V(1), V(2), V(3), V(13)};
  blocks.back().lastTriple_ = {V(1), V(2), V(4), V(13)};

  EXPECT_FALSE(CompressedBlockMetadata::checkInvariantsForSortedBlocks(blocks));

  // The blocks are correctly sorted, but there are duplicates (when
  // disregarding the graph) across blocks.
  blocks.back().firstTriple_ = {V(1), V(2), V(4), V(14)};
  blocks.back().lastTriple_ = {V(1), V(2), V(4), V(15)};
  EXPECT_FALSE(CompressedBlockMetadata::checkInvariantsForSortedBlocks(blocks));

  // Now everything is consistent and the check should work.
  blocks.front().lastTriple_ = {V(1), V(2), V(3), V(16)};
  EXPECT_TRUE(CompressedBlockMetadata::checkInvariantsForSortedBlocks(blocks));
}

namespace {
// Write a small permutation to `filename` with the given `showProgressBar` and
// return the log output that was produced while doing so.
std::string writePermutationAndCaptureLog(const std::string& filename,
                                          bool showProgressBar) {
  auto [logCleanup, logStream] = setGlobalLoggingStreamToStringStream();
  auto generator = []() -> cppcoro::generator<IdTableStatic<0>> {
    IdTableStatic<0> buffer{4, ad_utility::testing::makeAllocator()};
    for (int64_t i = 0; i < 10; ++i) {
      buffer.push_back(std::vector{V(0), V(i), V(i + 1), V(0)});
    }
    co_yield buffer;
  };
  CompressedRelationWriter::WriterAndCallback writerAndCallback{
      std::make_unique<CompressedRelationWriter>(
          4, ad_utility::File{filename, "w"}, 2, executor()),
      [](ql::span<const CompressedRelationMetadata>) {}};
  CompressedRelationWriter::createPermutation(
      std::move(writerAndCallback),
      ad_utility::InputRangeTypeErased{generator()},
      qlever::KeyOrder{0, 1, 2, 3}, {}, showProgressBar);
  return logStream.str();
}
}  // namespace

// _____________________________________________________________________________
TEST(CompressedRelationWriter, showProgressBarCanBeDisabled) {
  ENFORCE_LOG_LEVEL_OR_SKIP(INFO);
  auto [filename, cleanup] = testFilenameWithCleanup();
  // With `showProgressBar` set to `true`, the progress bar is written.
  EXPECT_THAT(writePermutationAndCaptureLog(filename, true),
              ::testing::HasSubstr("Triples sorted"));
  // With `showProgressBar` set to `false`, the writer stays silent.
  EXPECT_THAT(writePermutationAndCaptureLog(filename, false),
              ::testing::Not(::testing::HasSubstr("Triples sorted")));
}

namespace {
// All the results of building a permutation that must not depend on the way in
// which the input is chopped into blocks. Note that the offsets of the
// compressed blocks inside the file are deliberately not part of this struct,
// because the blocks are compressed and written concurrently, so their order
// inside the file is not deterministic.
struct PermutationBuildResult {
  size_t numDistinctCol0_;
  std::vector<CompressedBlockMetadata> blocks_;
  // The metadata that is explicitly stored for the large relations. Small
  // relations don't appear here, because no metadata is persisted for them.
  std::vector<CompressedRelationMetadata> largeRelationMetadata_;
  // For each relation of the input (in the order of the input), the result of
  // a full scan of that relation.
  std::vector<IdTable> scanResults_;
};

// Build the permutation for the given `inputs` at `filename`, using
// `rowsPerBlock` for the blocks that are written and `inputBlockSize` for the
// blocks of the input (see `makeInputBlocks` above). Return everything that is
// needed to compare two such builds, see `PermutationBuildResult` above.
PermutationBuildResult buildPermutation(std::vector<RelationInput> inputs,
                                        size_t rowsPerBlock,
                                        size_t inputBlockSize,
                                        const std::string& filename) {
  addGraphColumnIfNecessary(inputs);
  size_t numColumns = getNumColumns(inputs) + 1;
  PermutationBuildResult result;
  CompressedRelationWriter::WriterAndCallback writerAndCallback{
      std::make_unique<CompressedRelationWriter>(
          numColumns, ad_utility::File{filename, "w"}, rowsPerBlock,
          executor()),
      [&result](ql::span<const CompressedRelationMetadata> metadata) {
        auto& target = result.largeRelationMetadata_;
        target.insert(target.end(), metadata.begin(), metadata.end());
      }};
  auto permutationResult = CompressedRelationWriter::createPermutation(
      std::move(writerAndCallback),
      ad_utility::InputRangeTypeErased{
          makeInputBlocks(inputs, numColumns, inputBlockSize)},
      qlever::KeyOrder{0, 1, 2, 3}, {}, false);
  result.numDistinctCol0_ = permutationResult.numDistinctCol0_;
  result.blocks_ = std::move(permutationResult.blockMetadata_);

  // Scan each of the relations completely.
  for (const auto& input : inputs) {
    result.scanResults_.push_back(
        scanRelation(filename, result.blocks_, V(input.col0_), numColumns));
  }
  return result;
}

// Return the compressed sizes of the columns of the given block.
std::vector<size_t> getCompressedSizes(const CompressedBlockMetadata& block) {
  std::vector<size_t> sizes;
  AD_CONTRACT_CHECK(block.offsetsAndCompressedSize_.has_value());
  for (const auto& offsetAndSize : block.offsetsAndCompressedSize_.value()) {
    sizes.push_back(offsetAndSize.compressedSize_);
  }
  return sizes;
}

// Check that the two given results of building a permutation are equal. Only
// the offsets of the compressed blocks inside the file are excluded from the
// comparison (see `PermutationBuildResult` above), everything else, including
// the compressed sizes of the individual columns, has to match exactly.
void checkBuildResultsAreEqual(const PermutationBuildResult& expected,
                               const PermutationBuildResult& actual,
                               source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  EXPECT_EQ(expected.numDistinctCol0_, actual.numDistinctCol0_);
  EXPECT_EQ(expected.largeRelationMetadata_, actual.largeRelationMetadata_);
  ASSERT_EQ(expected.blocks_.size(), actual.blocks_.size());
  for (size_t i = 0; i < expected.blocks_.size(); ++i) {
    SCOPED_TRACE(absl::StrCat("block ", i));
    const auto& exp = expected.blocks_.at(i);
    const auto& act = actual.blocks_.at(i);
    EXPECT_EQ(exp.blockIndex_, act.blockIndex_);
    EXPECT_EQ(exp.numRows_, act.numRows_);
    EXPECT_EQ(exp.firstTriple_, act.firstTriple_);
    EXPECT_EQ(exp.lastTriple_, act.lastTriple_);
    EXPECT_EQ(exp.graphInfo_, act.graphInfo_);
    EXPECT_EQ(exp.containsDuplicatesWithDifferentGraphs_,
              act.containsDuplicatesWithDifferentGraphs_);
    EXPECT_EQ(getCompressedSizes(exp), getCompressedSizes(act));
  }
  ASSERT_EQ(expected.scanResults_.size(), actual.scanResults_.size());
  for (size_t i = 0; i < expected.scanResults_.size(); ++i) {
    SCOPED_TRACE(absl::StrCat("relation ", i));
    EXPECT_EQ(expected.scanResults_.at(i), actual.scanResults_.at(i));
  }
}

// Build the permutation for the `inputs` with the given `rowsPerBlock` once for
// each of the `inputBlockSizes`, and check the following: The contents of all
// the relations and the number of distinct `col0` IDs are exactly as specified
// by the `inputs`, and all the builds yield exactly the same permutation. The
// latter is the crucial property, because depending on the `inputBlockSize`,
// a different subset of the relations is written directly as a complete small
// relation (see `RelationBlockCutter::isCompleteSmallRelation`), while the
// remaining ones go through the `relation_` buffer. Both paths have to produce
// an identical result.
void checkPermutationIsIndependentOfInputBlockSize(
    std::vector<RelationInput> inputs, size_t rowsPerBlock,
    const std::vector<size_t>& inputBlockSizes,
    source_location l = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(l);
  AD_CONTRACT_CHECK(!inputBlockSizes.empty());
  addGraphColumnIfNecessary(inputs);
  std::optional<PermutationBuildResult> reference;
  for (size_t inputBlockSize : inputBlockSizes) {
    SCOPED_TRACE(absl::StrCat("input block size ", inputBlockSize));
    auto [filename, cleanup] = testFilenameWithCleanup();
    auto result =
        buildPermutation(inputs, rowsPerBlock, inputBlockSize, filename);
    // The `numDistinctCol0_` is incremented in two different places (once for
    // each of the two paths), so check that it is exact.
    EXPECT_EQ(result.numDistinctCol0_, inputs.size());
    ASSERT_EQ(result.scanResults_.size(), inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
      SCOPED_TRACE(absl::StrCat("relation ", i));
      checkThatTablesAreEqual(inputs.at(i).col1And2_,
                              result.scanResults_.at(i));
    }
    if (reference.has_value()) {
      checkBuildResultsAreEqual(reference.value(), result);
    } else {
      reference = std::move(result);
    }
  }
}

// Return a relation with the given `col0` and `numRows` rows. If
// `duplicateCol1` is true, then all rows have the same value for `col1`, such
// that a large relation is stored in several blocks even for a single value of
// `(col0, col1)`. All triples are in the graph `graph`.
RelationInput makeRelation(int col0, int numRows, bool duplicateCol1,
                           int graph = 17) {
  std::vector<RowInput> col1And2;
  for (int j = 0; j < numRows; ++j) {
    col1And2.push_back({duplicateCol1 ? 7 : j, j + 3, graph});
  }
  return RelationInput{col0, std::move(col1And2)};
}

// A logical input with relations of many different sizes, in particular sizes
// around the threshold of `0.8 * rowsPerBlock` at which a relation is no longer
// treated as small, with and without duplicates in `col1`, plus a relation
// with duplicate triples in different graphs.
std::vector<RelationInput> makeInputsWithMixedSizes() {
  std::vector<RelationInput> inputs;
  int col0 = 0;
  for (int numRows : {1, 2, 3, 5, 8, 9, 12, 30, 1, 4, 50, 2}) {
    inputs.push_back(makeRelation(++col0, numRows, false));
    inputs.push_back(makeRelation(++col0, numRows, true));
  }
  // The triple `(x, 1, 2)` occurs in the graphs `0` and `1`.
  inputs.push_back(
      RelationInput{++col0, {{1, 2, 0}, {1, 2, 1}, {1, 3, 0}, {4, 5, 2}}});
  return inputs;
}

// The input block sizes that are used for most of the tests below. They are
// chosen such that the boundaries of the input blocks fall into many different
// places relative to the relations of the input.
const std::vector<size_t> inputBlockSizesForPathEquivalence{
    1, 2, 3, 5, 7, 8, 16, 100, 100'000};
}  // namespace

// The most important test for the two paths of writing a small relation: For a
// fixed logical input, the resulting permutation must be exactly the same, no
// matter how the input is chopped into blocks.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, pathEquivalenceForDifferentInputBlockSizes) {
  auto inputs = makeInputsWithMixedSizes();
  // Use several block sizes for the written blocks (2, 10, and 29 triples per
  // block), such that the threshold for a small relation
  // (`0.8 * rowsPerBlock`) lies at very different places.
  for (size_t rowsPerBlock : {2, 10, 29}) {
    checkPermutationIsIndependentOfInputBlockSize(
        inputs, rowsPerBlock, inputBlockSizesForPathEquivalence);
  }
}

// A run of rows with equal `col0` that ends exactly at the boundary of an input
// block never takes the fast path, because at that point it is not yet known
// whether the relation continues in the next input block. Both cases (the
// relation does and doesn't continue) have to be handled correctly.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, runEndingExactlyAtInputBlockBoundary) {
  // With an input block size of `3` the input blocks hold exactly four rows
  // each (see `makeInputBlocks`). The relation sizes below are chosen such
  // that each of the following situations occurs at least once: a relation
  // ends exactly at a block boundary and doesn't continue (sizes 4 and 2), and
  // a relation ends at a block boundary and continues in the next block (sizes
  // 6, 5, and 3). The total number of rows is `25`, so the last input block is
  // only partially filled.
  std::vector<RelationInput> inputs;
  int col0 = 0;
  for (int numRows : {4, 6, 5, 3, 2, 4, 1}) {
    inputs.push_back(makeRelation(++col0, numRows, false));
  }
  // With a block size of 10 triples all these relations are small, with a
  // block size of 3 triples the larger ones are not.
  for (size_t rowsPerBlock : {10, 3}) {
    checkPermutationIsIndependentOfInputBlockSize(inputs, rowsPerBlock,
                                                  {3, 1, 2, 4, 5, 1000});
  }
}

// A small relation that spans several input blocks has to be assembled in the
// `relation_` buffer, which is then non-empty when the next input block
// starts.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, smallRelationSpanningSeveralInputBlocks) {
  std::vector<RelationInput> inputs;
  int col0 = 0;
  for (int numRows : {5, 7, 1, 6, 8}) {
    inputs.push_back(makeRelation(++col0, numRows, false));
  }
  // The block size of 10 triples means that the threshold for a small relation
  // is 8 rows, so all the relations above are small, but with the input block
  // sizes 1 and 2 (that is, input blocks of two and three rows) all of them
  // except the one with a single row span several input blocks.
  checkPermutationIsIndependentOfInputBlockSize(inputs, 10, {1, 2, 3, 1000});
}

// Test the interaction of the two paths with large relations: a small relation
// that is written directly may be preceded and followed by a large relation,
// and it may also be the first relation of the input.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, smallRelationsAdjacentToLargeRelations) {
  // With a block size of 3 triples, the threshold for a small relation is 2.4,
  // so the relations with at most two rows are small and the ones with ten
  // rows are large.
  std::vector<RelationInput> inputs;
  int col0 = 0;
  for (int numRows : {2, 10, 1, 10, 2, 10, 2}) {
    inputs.push_back(makeRelation(++col0, numRows, numRows > 2));
  }
  // With an input block size that exceeds the total number of rows, the first
  // relation of the input is written directly (its run neither starts in a
  // previous input block nor may continue in the next one), and so are the
  // small relations between two large ones. Note that the last relation of the
  // input can never be written directly, because its run always ends at the
  // end of the last input block.
  checkPermutationIsIndependentOfInputBlockSize(inputs, 3,
                                                {1000, 1, 2, 3, 11, 12, 13});
}

// The threshold at which a relation is no longer treated as small is
// `0.8 * rowsPerBlock` (inclusive). The two paths have to use exactly the same
// threshold, so test sizes just below, exactly at, and just above it.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, relationSizesAtTheSmallRelationThreshold) {
  // A block size of 10 triples per block means that the threshold for
  // a small relation is exactly 8 rows.
  std::vector<RelationInput> inputs;
  int col0 = 0;
  for (int numRows : {7, 8, 9, 8, 7, 9, 1}) {
    inputs.push_back(makeRelation(++col0, numRows, false));
  }
  checkPermutationIsIndependentOfInputBlockSize(
      inputs, 10, inputBlockSizesForPathEquivalence);

  // Explicitly check that exactly the relations with nine rows are treated as
  // large, no matter which of the two paths is taken. Metadata is only
  // persisted for large relations, so the `col0Id`s of the explicitly stored
  // metadata are exactly the `col0Id`s of the large relations.
  addGraphColumnIfNecessary(inputs);
  for (size_t inputBlockSize : {size_t{1}, size_t{1000}}) {
    SCOPED_TRACE(absl::StrCat("input block size ", inputBlockSize));
    auto [filename, cleanup] = testFilenameWithCleanup();
    auto result = buildPermutation(inputs, 10, inputBlockSize, filename);
    std::vector<Id> largeCol0Ids;
    ql::ranges::transform(result.largeRelationMetadata_,
                          std::back_inserter(largeCol0Ids),
                          &CompressedRelationMetadata::col0Id_);
    EXPECT_THAT(largeCol0Ids, ::testing::ElementsAre(V(3), V(6)));
  }
}

// Even a small relation that is written directly has to be handled correctly
// with respect to the graph information and the duplicate triples in the
// metadata of the block it ends up in.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, directlyWrittenSmallRelationWithGraphs) {
  using namespace ::testing;
  std::vector<RelationInput> inputs;
  // The triple `(1, 1, 2)` occurs in the graphs `0` and `1`, and the triple
  // `(2, 5, 6)` occurs in the graphs `0`, `3`, and `4`.
  inputs.push_back(RelationInput{1, {{1, 2, 0}, {1, 2, 1}, {3, 4, 0}}});
  inputs.push_back(RelationInput{2, {{5, 6, 0}, {5, 6, 3}, {5, 6, 4}}});
  inputs.push_back(RelationInput{3, {{7, 8, 0}}});
  // A block size of 100 triples means that all the relations are small and end
  // up in a single block.
  checkPermutationIsIndependentOfInputBlockSize(
      inputs, 100, inputBlockSizesForPathEquivalence);

  // Explicitly check the graph information of that single block. With an input
  // block size that exceeds the total number of rows, the first two relations
  // are written directly, so this also covers the fast path.
  for (size_t inputBlockSize : {size_t{1}, size_t{1000}}) {
    SCOPED_TRACE(absl::StrCat("input block size ", inputBlockSize));
    auto [filename, cleanup] = testFilenameWithCleanup();
    auto result = buildPermutation(inputs, 100, inputBlockSize, filename);
    ASSERT_EQ(result.blocks_.size(), 1);
    const auto& block = result.blocks_.at(0);
    EXPECT_EQ(block.numRows_, 7);
    EXPECT_TRUE(block.containsDuplicatesWithDifferentGraphs_);
    EXPECT_THAT(block.graphInfo_,
                Optional(UnorderedElementsAre(V(0), V(1), V(3), V(4))));
    EXPECT_EQ(result.numDistinctCol0_, 3);
    // No metadata is persisted for small relations.
    EXPECT_THAT(result.largeRelationMetadata_, IsEmpty());
  }
}

// The number of distinct `col1` IDs of a large relation is counted per block,
// so an ID that ends one block and also starts the next block must not be
// counted twice.
// _____________________________________________________________________________
TEST(CompressedRelationWriter, distinctCol1CountAcrossBlockBoundaries) {
  // Blocks of 10 rows each.
  std::vector<RelationInput> inputs;
  // 30 rows with 10 distinct `col1` IDs, each of which occurs three times. The
  // blocks end after 10, 20, and 30 rows, so the `col1` IDs `3` and `6` each
  // occur in two consecutive blocks.
  std::vector<RowInput> rowsOfFirstRelation;
  for (int j = 0; j < 30; ++j) {
    rowsOfFirstRelation.push_back({j / 3, j, 17});
  }
  inputs.push_back(RelationInput{1, std::move(rowsOfFirstRelation)});
  // 15 rows with 3 distinct `col1` IDs, none of which spans two blocks.
  std::vector<RowInput> rowsOfSecondRelation;
  for (int j = 0; j < 15; ++j) {
    rowsOfSecondRelation.push_back({j / 5, j, 17});
  }
  inputs.push_back(RelationInput{2, std::move(rowsOfSecondRelation)});

  checkPermutationIsIndependentOfInputBlockSize(
      inputs, 10, inputBlockSizesForPathEquivalence);

  auto [filename, cleanup] = testFilenameWithCleanup();
  auto result = buildPermutation(inputs, 10, 1000, filename);
  ASSERT_EQ(result.largeRelationMetadata_.size(), 2);
  const auto& metadata1 = result.largeRelationMetadata_.at(0);
  EXPECT_EQ(metadata1.col0Id_, V(1));
  EXPECT_EQ(metadata1.numRows_, 30);
  EXPECT_FLOAT_EQ(metadata1.multiplicityCol1_,
                  CompressedRelationWriter::computeMultiplicity(30, 10));
  const auto& metadata2 = result.largeRelationMetadata_.at(1);
  EXPECT_EQ(metadata2.col0Id_, V(2));
  EXPECT_EQ(metadata2.numRows_, 15);
  EXPECT_FLOAT_EQ(metadata2.multiplicityCol1_,
                  CompressedRelationWriter::computeMultiplicity(15, 3));
}

// _____________________________________________________________________________
TEST(CountDistinctIds, countAndBoundaryIds) {
  using compressedRelationHelpers::countDistinctIds;
  auto count = [](const IdColumn& ids) { return countDistinctIds(ids); };

  {
    auto result = count({V(1)});
    EXPECT_EQ(result.count_, 1);
    EXPECT_EQ(result.first_, V(1));
    EXPECT_EQ(result.last_, V(1));
  }
  {
    auto result = count({V(1), V(1), V(2), V(2), V(2), V(5)});
    EXPECT_EQ(result.count_, 3);
    EXPECT_EQ(result.first_, V(1));
    EXPECT_EQ(result.last_, V(5));
  }
  {
    // All IDs equal.
    auto result = count({V(3), V(3), V(3)});
    EXPECT_EQ(result.count_, 1);
    EXPECT_EQ(result.first_, V(3));
    EXPECT_EQ(result.last_, V(3));
  }
}

// _____________________________________________________________________________
TEST(DistinctIdCounter, blocksAndReset) {
  compressedRelationHelpers::DistinctIdCounter counter;
  auto addBlock = [&counter](const IdColumn& ids) { counter.addBlock(ids); };
  // A fresh counter has counted nothing.
  EXPECT_EQ(counter.getAndReset(), 0);

  // An ID that ends one block and starts the next one is counted only once,
  // and empty blocks are ignored.
  addBlock({V(1), V(1), V(2)});
  addBlock({});
  addBlock({V(2), V(3)});
  addBlock({V(4)});
  EXPECT_EQ(counter.getAndReset(), 4);

  // `getAndReset` also clears the last ID of the previous block, so feeding
  // `V(4)` again counts it as distinct.
  addBlock({V(4), V(4)});
  EXPECT_EQ(counter.getAndReset(), 1);

  // `reset` clears the count and the last ID of the previous block.
  addBlock({V(5), V(6)});
  counter.reset();
  EXPECT_EQ(counter.getAndReset(), 0);
  addBlock({V(6)});
  counter.reset();
  addBlock({V(6)});
  EXPECT_EQ(counter.getAndReset(), 1);
}

namespace {
// Build a block of a large relation with the constant `col0` ID, `numRows`
// rows, and four columns (`col0`, `col1`, `col2`, and the graph). The rows
// `[runBegin, runEnd)` are the same triple in different graphs, all the other
// rows are pairwise distinct triples in the graph `0`. The rows are sorted by
// (`col1`, `col2`, graph), as the writer requires.
IdTable makeBlockOfLargeRelation(int col0, size_t numRows, size_t runBegin,
                                 size_t runEnd) {
  AD_CONTRACT_CHECK(runBegin <= runEnd && runEnd <= numRows);
  IdTable block{4, ad_utility::makeUnlimitedAllocator<Id>()};
  block.resize(numRows);
  for (size_t i = 0; i < numRows; ++i) {
    bool insideRun = i >= runBegin && i < runEnd;
    // Inside the run, `col1` and `col2` stay at the values of its first row,
    // and only the graph changes.
    auto col1 = static_cast<int64_t>(insideRun ? runBegin : i);
    auto graph = static_cast<int64_t>(insideRun ? i - runBegin : 0);
    block(i, 0) = V(col0);
    block(i, 1) = V(col1);
    block(i, 2) = V(2 * col1);
    block(i, ADDITIONAL_COLUMN_GRAPH_ID) = V(graph);
  }
  return block;
}

// Scan the complete relation with the given `col0Id` from the permutation that
// consists of the given `blocks` and lives at `filename`. The result has the
// columns `col1`, `col2`, and the graph.
IdTable scanLargeRelation(const std::string& filename,
                          const std::vector<CompressedBlockMetadata>& blocks,
                          Id col0Id) {
  return scanRelation(filename, blocks, col0Id, 4);
}
}  // namespace

// Test that a block of a large relation that is larger than the `blocksize()`
// is written as several blocks of about that size, and that rows that agree in
// their first three columns are never split across two of them.
TEST(CompressedRelationWriter, writeLargeRelationBlockInSlices) {
  using namespace ::testing;
  constexpr int col0 = 42;
  // NOTE: The name and the cleanup are deliberately not bound structurally,
  // because a structured binding may not be captured by the lambdas below in
  // C++17.
  auto filenameAndCleanup = testFilenameWithCleanup();
  const std::string& filename = filenameAndCleanup.first;

  // Write the `block` as the complete large relation with the `col0` ID above,
  // using `blocksize` rows per block, and return the metadata of the written
  // blocks together with the result of a full scan of the relation. The
  // `filename` is reused, because the writer closes the file before the
  // reading starts.
  auto writeAndScan = [&filename](const IdTable& block, size_t blocksize) {
    std::vector<CompressedBlockMetadata> blocks;
    {
      CompressedRelationWriter writer{block.numColumns(),
                                      ad_utility::File{filename, "w"},
                                      blocksize, executor()};
      writer.writeLargeRelationBlockInSlices(V(col0), block.clone());
      // The exact number of distinct `col1` IDs is irrelevant here, it only
      // goes into the multiplicities of the metadata.
      writer.finishLargeRelation(block.numRows());
      blocks = std::move(writer).getFinishedBlocks();
    }
    auto scanResult = scanLargeRelation(filename, blocks, V(col0));
    return std::pair{std::move(blocks), std::move(scanResult)};
  };

  // Check that the `scanResult` consists of the columns `col1`, `col2`, and
  // the graph of the `block`.
  auto checkScanResult = [](const IdTable& block, const IdTable& scanResult) {
    ASSERT_EQ(scanResult.numRows(), block.numRows());
    ASSERT_EQ(scanResult.numColumns(), 3);
    for (size_t i = 0; i < block.numRows(); ++i) {
      SCOPED_TRACE(absl::StrCat("row ", i));
      EXPECT_EQ(scanResult(i, 0), block(i, 1));
      EXPECT_EQ(scanResult(i, 1), block(i, 2));
      EXPECT_EQ(scanResult(i, 2), block(i, ADDITIONAL_COLUMN_GRAPH_ID));
    }
  };

  // Return the number of rows of each of the written `blocks`.
  auto blockSizes = [](const std::vector<CompressedBlockMetadata>& blocks) {
    std::vector<size_t> result;
    for (const auto& block : blocks) {
      result.push_back(block.numRows_);
    }
    return result;
  };

  {
    // A block with at most `blocksize()` rows is written as a single block,
    // also when it consists of a single triple in many graphs.
    for (size_t numRows : {size_t{1}, size_t{9}, size_t{10}}) {
      SCOPED_TRACE(absl::StrCat("number of rows ", numRows));
      auto block = makeBlockOfLargeRelation(col0, numRows, 0, numRows);
      auto [blocks, scanResult] = writeAndScan(block, 10);
      EXPECT_THAT(blockSizes(blocks), ElementsAre(numRows));
      checkScanResult(block, scanResult);
    }
  }
  {
    // 35 rows with 10 rows per block, where the rows `[8, 13)` are the same
    // triple in five different graphs. The first block therefore has to be
    // extended from 10 to 13 rows, and the remaining rows are then split
    // evenly.
    auto block = makeBlockOfLargeRelation(col0, 35, 8, 13);
    auto [blocks, scanResult] = writeAndScan(block, 10);
    EXPECT_THAT(blockSizes(blocks), ElementsAre(13, 10, 10, 2));
    ASSERT_EQ(blocks.size(), 4);
    EXPECT_THAT(blocks.at(0).firstTriple_, matchPermutedTriple(col0, 0, 0));
    EXPECT_THAT(blocks.at(0).lastTriple_, matchPermutedTriple(col0, 8, 16));
    EXPECT_THAT(blocks.at(1).firstTriple_, matchPermutedTriple(col0, 13, 26));
    EXPECT_THAT(blocks.at(1).lastTriple_, matchPermutedTriple(col0, 22, 44));
    EXPECT_THAT(blocks.at(2).firstTriple_, matchPermutedTriple(col0, 23, 46));
    EXPECT_THAT(blocks.at(2).lastTriple_, matchPermutedTriple(col0, 32, 64));
    EXPECT_THAT(blocks.at(3).firstTriple_, matchPermutedTriple(col0, 33, 66));
    EXPECT_THAT(blocks.at(3).lastTriple_, matchPermutedTriple(col0, 34, 68));
    checkScanResult(block, scanResult);
  }
  {
    // A run of equal triples that is longer than the `blocksize()` always
    // stays in a single block, no matter where it starts.
    auto block = makeBlockOfLargeRelation(col0, 30, 5, 25);
    auto [blocks, scanResult] = writeAndScan(block, 10);
    EXPECT_THAT(blockSizes(blocks), ElementsAre(25, 5));
    checkScanResult(block, scanResult);
  }
}

// Test that the ranges of the file that the concurrently written compressed
// columns reserve (see `CompressedRelationWriter::compressAndWriteColumn`)
// tile the file exactly, with no gaps and no overlaps.
TEST(CompressedRelationWriter, writtenColumnsExactlyTileTheFile) {
  // Keep enough blocks in flight that all the threads of the `executor()` can
  // compress and write blocks at the same time.
  auto reset = setRuntimeParameterForTest<
      &RuntimeParameters::permutationWriterNumBlocksInFlight_>(16);
  auto [filename, cleanup] = testFilenameWithCleanup();
  // A block size of three triples, so that the input (which has relations with
  // up to 50 rows) is written as many small blocks.
  auto result = buildPermutation(makeInputsWithMixedSizes(), 3, 7, filename);

  // Collect the ranges of the file that the compressed columns occupy.
  std::vector<std::pair<off_t, size_t>> ranges;
  for (const auto& block : result.blocks_) {
    ASSERT_TRUE(block.offsetsAndCompressedSize_.has_value());
    for (const auto& offsetAndSize : block.offsetsAndCompressedSize_.value()) {
      ranges.emplace_back(offsetAndSize.offsetInFile_,
                          offsetAndSize.compressedSize_);
    }
  }
  ASSERT_FALSE(ranges.empty());
  ql::ranges::sort(ranges);

  off_t expectedOffset = 0;
  for (const auto& [offset, size] : ranges) {
    EXPECT_EQ(offset, expectedOffset);
    EXPECT_GT(size, 0);
    expectedOffset += static_cast<off_t>(size);
  }
  EXPECT_EQ(expectedOffset, ad_utility::File(filename, "r").sizeOfFile());
}

// Test that a large relation is written to the twin permutation in blocks of
// about the `blocksize()`, although the twin sorter yields larger blocks (see
// `twinSorterBlocksizeFactor_` in `CompressedRelationPermutationWriterImpl.h`),
// and that rows that agree in their first three columns are not split, even
// across the boundaries of the blocks of the twin sorter.
TEST(CompressedRelationWriter, largeTwinRelationIsWrittenInSlices) {
  constexpr int col0 = 42;
  static constexpr size_t blocksize = 10;
  auto [filename, cleanup] = testFilenameWithCleanup();
  std::string twinFilename = filename + ".twin";
  absl::Cleanup twinCleanup{
      [&twinFilename] { ad_utility::deleteFile(twinFilename); }};

  // 400 rows, where the rows `[155, 170)` are the same triple in 15 different
  // graphs. With 10 rows per block, the twin sorter yields blocks of 160 rows,
  // so this run crosses the boundary between its first two blocks. Note that
  // `col2 == 2 * col1` for all rows, so the twin permutation has the same
  // order of rows as the original one.
  auto block = makeBlockOfLargeRelation(col0, 400, 155, 170);
  auto noop = [](ql::span<const CompressedRelationMetadata>) {};
  auto makeWriter = [](const std::string& name) {
    return std::make_unique<CompressedRelationWriter>(
        4, ad_utility::File{name, "w"}, blocksize, executor());
  };
  std::vector<IdTableStatic<0>> input;
  input.push_back(block.clone());
  auto result = CompressedRelationWriter::createPermutationPair(
      filename, {makeWriter(filename), noop}, {makeWriter(twinFilename), noop},
      ad_utility::InputRangeTypeErased{std::move(input)},
      qlever::KeyOrder{0, 1, 2, 3}, {});

  // The first 150 rows, then the 20 rows `[150, 170)` which contain the
  // complete run, and the remaining 230 rows.
  std::vector<size_t> expectedBlockSizes(15, blocksize);
  expectedBlockSizes.push_back(20);
  expectedBlockSizes.insert(expectedBlockSizes.end(), 23, blocksize);
  std::vector<size_t> blockSizes;
  for (const auto& b : result.blockMetadataSwitched_) {
    blockSizes.push_back(b.numRows_);
  }
  EXPECT_EQ(blockSizes, expectedBlockSizes);

  // Both permutations contain all the rows of the `block`, the twin with
  // `col1` and `col2` swapped.
  auto scanResult = scanLargeRelation(filename, result.blockMetadata_, V(col0));
  auto twinScanResult =
      scanLargeRelation(twinFilename, result.blockMetadataSwitched_, V(col0));
  ASSERT_EQ(scanResult.numRows(), block.numRows());
  ASSERT_EQ(twinScanResult.numRows(), block.numRows());
  for (size_t i = 0; i < block.numRows(); ++i) {
    SCOPED_TRACE(absl::StrCat("row ", i));
    EXPECT_EQ(scanResult(i, 0), block(i, 1));
    EXPECT_EQ(scanResult(i, 1), block(i, 2));
    EXPECT_EQ(scanResult(i, 2), block(i, ADDITIONAL_COLUMN_GRAPH_ID));
    EXPECT_EQ(twinScanResult(i, 0), block(i, 2));
    EXPECT_EQ(twinScanResult(i, 1), block(i, 1));
    EXPECT_EQ(twinScanResult(i, 2), block(i, ADDITIONAL_COLUMN_GRAPH_ID));
  }
}

// _____________________________________________________________________________
TEST(CompressedRelationWriter, destructorWaitsForAllPendingTwinRelationPushes) {
  std::string basename = gtestCurrentTestName();
  std::string filename1 = basename + ".permutation1";
  std::string filename2 = basename + ".permutation2";
  absl::Cleanup cleanup{[&filename1, &filename2]() {
    ad_utility::deleteFile(filename1);
    ad_utility::deleteFile(filename2);
  }};
  auto makeWriter = [](const std::string& filename) {
    return CompressedRelationWriter::WriterAndCallback{
        std::make_unique<CompressedRelationWriter>(
            4, ad_utility::File{filename, "w"}, 100, executor()),
        []([[maybe_unused]] ql::span<const CompressedRelationMetadata>
               metadata) {}};
  };

  // The pending pushes are simulated by deferred futures, which run their
  // function when (and only when) their `get()` is called. That way we can
  // check that the destructor waits for each of them.
  bool failingPushWasAwaited = false;
  bool succeedingPushWasAwaited = false;
  {
    CompressedRelationWriter::PermutationWriter<true> writer{
        basename,
        makeWriter(filename1),
        makeWriter(filename2),
        qlever::KeyOrder{0, 1, 2, 3},
        {}};
    auto& pushes = writer.twinRelationPushes_;
    // A push whose exception has already been rethrown by its `get()` (as it
    // happens in `waitForBlocksOfLargeRelation`), so that it is no longer
    // `valid()`.
    pushes.push_back(std::async(std::launch::deferred, []() {
      throw std::runtime_error{"push failed"};
    }));
    EXPECT_THROW(pushes.back().get(), std::runtime_error);
    EXPECT_FALSE(pushes.back().valid());
    // A failing push that is only awaited by the destructor. Its exception is
    // ignored, and the destructor still waits for the following push.
    pushes.push_back(
        std::async(std::launch::deferred, [&failingPushWasAwaited]() {
          failingPushWasAwaited = true;
          throw std::runtime_error{"push failed"};
        }));
    pushes.push_back(std::async(
        std::launch::deferred,
        [&succeedingPushWasAwaited]() { succeedingPushWasAwaited = true; }));
    EXPECT_FALSE(failingPushWasAwaited);
    EXPECT_FALSE(succeedingPushWasAwaited);
  }
  EXPECT_TRUE(failingPushWasAwaited);
  EXPECT_TRUE(succeedingPushWasAwaited);
}
