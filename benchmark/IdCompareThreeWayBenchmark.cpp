// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@informatik.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Measure the comparison of `Id`s (`IdBase::compareThreeWay`) in the loops
// where it matters: the sort of an `IdTable` by several columns and a zipper
// join (both with the real functions of the engine), sorting a vector of `Id`s,
// the plain comparison of two `Id`s, the lexicographic comparison of triples
// via `std::tie` and via `ad_utility::tie`, comparisons where one `Id` is of
// type `LocalVocabIndex` (the rare case), and the functions of
// `LocatedTriples.cpp` that compare `Id`s.

#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "../benchmark/infrastructure/Benchmark.h"
#include "engine/idTable/IdTable.h"
#include "global/Id.h"
#include "global/IdTriple.h"
#include "index/CompressedRelationMetadata.h"
#include "index/IdTableUtils.h"
#include "index/KeyOrder.h"
#include "index/LocatedTriples.h"
#include "index/SortConfig.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/CompilerExtensions.h"
#include "util/GlobalExecutor.h"
#include "util/Log.h"
#include "util/Tie.h"
#include "util/TransparentFunctors.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

namespace ad_benchmark {
namespace {
// The sizes are chosen such that the data of every measurement is much larger
// than the caches, so that each comparison works on fresh data.
constexpr size_t numIds = 10'000'000;
constexpr size_t numTriplePairs = 30'000'000;
constexpr size_t numIdPairs = 60'000'000;
constexpr size_t numRows = 5'000'000;
constexpr size_t numIdTriples = 5'000'000;
constexpr size_t numBlocks = 100'000;
constexpr size_t numLocatedTriples = 1'000'000;

// A random `Id` of one of the most common datatypes of an index.
Id randomId(std::mt19937_64& gen) {
  std::uniform_int_distribution<uint64_t> value(0, 1'000'000);
  uint64_t v = value(gen);
  return v % 4 == 0 ? Id::makeFromInt(static_cast<int64_t>(v))
                    : Id::makeFromVocabIndex(VocabIndex::make(v));
}

std::vector<Id> makeIds(size_t n, std::mt19937_64& gen) {
  std::vector<Id> ids;
  ids.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    ids.push_back(randomId(gen));
  }
  return ids;
}

using Triple = std::array<Id, 3>;

// Pairs of triples that are equal in the first one or two positions, so that
// the comparison has to look at several positions.
std::vector<std::pair<Triple, Triple>> makeTriplePairs(std::mt19937_64& gen) {
  std::vector<std::pair<Triple, Triple>> pairs;
  pairs.reserve(numTriplePairs);
  for (size_t i = 0; i < numTriplePairs; ++i) {
    Triple a{randomId(gen), randomId(gen), randomId(gen)};
    Triple b = a;
    if (i % 3 == 1) {
      b[2] = randomId(gen);
    } else if (i % 3 == 2) {
      b[1] = randomId(gen);
    }
    pairs.emplace_back(a, b);
  }
  return pairs;
}

// Pairs of `Id`s of which every third pair is equal.
std::vector<std::pair<Id, Id>> makeIdPairs(std::mt19937_64& gen) {
  std::vector<std::pair<Id, Id>> pairs;
  pairs.reserve(numIdPairs);
  for (size_t i = 0; i < numIdPairs; ++i) {
    Id left = randomId(gen);
    pairs.emplace_back(left, i % 3 == 0 ? left : randomId(gen));
  }
  return pairs;
}

// Pairs of `Id`s of which every 100th left one is of type `LocalVocabIndex`
// and all right ones are integers or doubles. Then `compareThreeWay` takes its
// rare path, but never dereferences the pointer of the `LocalVocabIndex`
// (which is only needed against a position in the vocabulary).
std::vector<std::pair<Id, Id>> makePairsWithLocalVocab(std::mt19937_64& gen) {
  // A pointer that is aligned like a real `LocalVocabEntry`.
  const auto dummy = reinterpret_cast<LocalVocabIndex>(uintptr_t{1} << 20);
  std::uniform_int_distribution<int64_t> value(-1'000'000, 1'000'000);
  std::vector<std::pair<Id, Id>> pairs;
  pairs.reserve(numIdPairs);
  for (size_t i = 0; i < numIdPairs; ++i) {
    Id left = i % 100 == 0 ? Id::makeFromLocalVocabIndex(dummy)
                           : Id::makeFromInt(value(gen));
    Id right = i % 2 == 0 ? Id::makeFromInt(value(gen))
                          : Id::makeFromDouble(static_cast<double>(value(gen)));
    pairs.emplace_back(left, right);
  }
  return pairs;
}

// The loops are not inlined, so that they are compiled like the loops in the
// engine and the compiler cannot evaluate them for constant data.
AD_NO_INLINE void sortIds(std::vector<Id>& ids) {
  std::sort(ids.begin(), ids.end());
}

// The two ways to tie the elements of a triple: `std::tie` and
// `ad_utility::tie`, whose comparisons are always inlined.
struct StdTie {
  auto operator()(const Triple& t) const { return std::tie(t[0], t[1], t[2]); }
};
struct AdUtilityTie {
  auto operator()(const Triple& t) const {
    return ad_utility::tie(t[0], t[1], t[2]);
  }
};

template <typename TieFunction>
AD_NO_INLINE size_t countLessTriples(
    const std::vector<std::pair<Triple, Triple>>& pairs, TieFunction tie) {
  size_t count = 0;
  for (const auto& [a, b] : pairs) {
    count += tie(a) < tie(b);
  }
  return count;
}

template <typename TieFunction>
AD_NO_INLINE size_t countEqualTriples(
    const std::vector<std::pair<Triple, Triple>>& pairs, TieFunction tie) {
  size_t count = 0;
  for (const auto& [a, b] : pairs) {
    count += tie(a) == tie(b);
  }
  return count;
}

AD_NO_INLINE size_t
countLessPairs(const std::vector<std::pair<Id, Id>>& pairs) {
  size_t count = 0;
  for (const auto& [a, b] : pairs) {
    count += a < b;
  }
  return count;
}

AD_NO_INLINE size_t
countEqualPairs(const std::vector<std::pair<Id, Id>>& pairs) {
  size_t count = 0;
  for (const auto& [a, b] : pairs) {
    count += a == b;
  }
  return count;
}

// A row of three columns, of which the first two have few distinct values, so
// that the comparison of two rows has to compare several columns.
Triple randomRow(std::mt19937_64& gen) {
  std::uniform_int_distribution<uint64_t> few(0, 1'000);
  std::uniform_int_distribution<uint64_t> many(0, 1'000'000'000);
  return {Id::makeFromVocabIndex(VocabIndex::make(few(gen))),
          Id::makeFromInt(static_cast<int64_t>(few(gen))),
          Id::makeFromVocabIndex(VocabIndex::make(many(gen)))};
}

// A table of `numRows` rows from `randomRow`.
IdTable makeTable(std::mt19937_64& gen) {
  IdTable table{3, ad_utility::makeUnlimitedAllocator<Id>()};
  table.resize(numRows);
  for (size_t i = 0; i < numRows; ++i) {
    auto row = randomRow(gen);
    for (size_t j = 0; j < 3; ++j) {
      table(i, j) = row[j];
    }
  }
  return table;
}

// Two sorted columns for the zipper join, about every second value of the left
// column also occurs in the right one.
std::pair<std::vector<Id>, std::vector<Id>> makeJoinColumns(
    std::mt19937_64& gen) {
  std::uniform_int_distribution<uint64_t> value(0, 2 * numIds);
  auto makeColumn = [&] {
    std::vector<Id> column;
    column.reserve(numIds);
    for (size_t i = 0; i < numIds; ++i) {
      column.push_back(Id::makeFromVocabIndex(VocabIndex::make(value(gen))));
    }
    std::sort(column.begin(), column.end());
    return column;
  };
  auto left = makeColumn();
  auto right = makeColumn();
  return {std::move(left), std::move(right)};
}

AD_NO_INLINE void sortTable(IdTable& table) {
  std::array<ColumnIndex, 3> sortColumns{0, 1, 2};
  IdTableUtils::sort(table, sortColumns,
                     SortConfig{ad_utility::globalExecutor()});
}

AD_NO_INLINE size_t zipperJoin(const std::vector<Id>& left,
                               const std::vector<Id>& right) {
  size_t count = 0;
  [[maybe_unused]] auto numOutOfOrder = ad_utility::zipperJoinWithUndef(
      left, right, std::less<>{}, [&count](auto, auto) { ++count; },
      ad_utility::noop, ad_utility::noop);
  return count;
}

// Random `IdTriple`s with the rows of `randomRow` and a fixed graph.
std::vector<IdTriple<0>> makeIdTriples(size_t n, std::mt19937_64& gen) {
  std::vector<IdTriple<0>> triples;
  triples.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    auto [a, b, c] = randomRow(gen);
    triples.emplace_back(std::array<Id, 4>{
        a, b, c, Id::makeFromVocabIndex(VocabIndex::make(0))});
  }
  return triples;
}

// The metadata of `numBlocks` blocks of a permutation, with the first and last
// triples of the blocks taken from sorted random triples.
std::vector<CompressedBlockMetadata> makeBlockMetadata(std::mt19937_64& gen) {
  auto borders = makeIdTriples(2 * numBlocks, gen);
  std::sort(borders.begin(), borders.end());
  std::vector<CompressedBlockMetadata> blocks;
  blocks.reserve(numBlocks);
  for (size_t i = 0; i < numBlocks; ++i) {
    blocks.push_back(
        CompressedBlockMetadata{{{},
                                 0,
                                 borders[2 * i].toPermutedTriple(),
                                 borders[2 * i + 1].toPermutedTriple(),
                                 std::nullopt,
                                 false},
                                i});
  }
  return blocks;
}

// `numLocatedTriples` inserted and deleted triples, all in block 0.
LocatedTriplesPerBlock makeLocatedTriples(std::mt19937_64& gen) {
  std::vector<LocatedTriple> locatedTriples;
  locatedTriples.reserve(numLocatedTriples);
  for (const auto& triple : makeIdTriples(numLocatedTriples, gen)) {
    locatedTriples.push_back({0, triple, locatedTriples.size() % 2 == 0});
  }
  LocatedTriplesPerBlock result;
  result.add(locatedTriples);
  result.consolidateAllBlocks();
  return result;
}

AD_NO_INLINE void sortIdTriples(std::vector<IdTriple<0>>& triples) {
  std::sort(triples.begin(), triples.end());
}

class IdCompareThreeWayBenchmark : public BenchmarkInterface {
 public:
  [[nodiscard]] std::string name() const final {
    return "Benchmarks for the comparison of Ids (compareThreeWay)";
  }

  BenchmarkResults runAllBenchmarks() final {
    BenchmarkResults results{};
    std::mt19937_64 gen{42};
    // Every data set only lives in its own scope, so that the largest one (the
    // pairs of triples, about 3 GB with the split layout) is never in memory
    // together with the others. `addMeasurement` measures right away.
    {
      const auto table = makeTable(gen);
      results.addMeasurement(
          "IdTableUtils::sort, 5 million rows by 3 columns", [&table] {
            IdTable copy = table.clone();
            sortTable(copy);
            AD_LOG_INFO << "Sorted " << copy.numRows() << std::endl;
          });
    }
    {
      const auto [joinLeft, joinRight] = makeJoinColumns(gen);
      results.addMeasurement("zipperJoinWithUndef, 2 x 10 million sorted Ids",
                             [&joinLeft, &joinRight] {
                               AD_LOG_INFO << "Matches "
                                           << zipperJoin(joinLeft, joinRight)
                                           << std::endl;
                             });
    }
    {
      const auto ids = makeIds(numIds, gen);
      results.addMeasurement(
          "sort 10 million Ids (Int and VocabIndex)", [&ids] {
            auto copy = ids;
            sortIds(copy);
            AD_LOG_INFO << "Sorted " << copy.size() << std::endl;
          });
    }
    {
      const auto idPairs = makeIdPairs(gen);
      results.addMeasurement("60 million pairs of Ids, a < b", [&idPairs] {
        AD_LOG_INFO << "Less " << countLessPairs(idPairs) << std::endl;
      });
      results.addMeasurement("60 million pairs of Ids, a == b", [&idPairs] {
        AD_LOG_INFO << "Equal " << countEqualPairs(idPairs) << std::endl;
      });
    }
    {
      const auto triplePairs = makeTriplePairs(gen);
      auto measureTie = [&results, &triplePairs](std::string name, auto tie) {
        results.addMeasurement(
            "30 million pairs of triples, " + name + "(a) < " + name + "(b)",
            [&triplePairs, tie] {
              AD_LOG_INFO << "Less " << countLessTriples(triplePairs, tie)
                          << std::endl;
            });
        results.addMeasurement(
            "30 million pairs of triples, " + name + "(a) == " + name + "(b)",
            [&triplePairs, tie] {
              AD_LOG_INFO << "Equal " << countEqualTriples(triplePairs, tie)
                          << std::endl;
            });
      };
      measureTie("std::tie", StdTie{});
      measureTie("ad_utility::tie", AdUtilityTie{});
    }
    {
      const auto pairsWithLocalVocab = makePairsWithLocalVocab(gen);
      results.addMeasurement(
          "60 million pairs of Ids, 1 % LocalVocabIndex, a < b",
          [&pairsWithLocalVocab] {
            AD_LOG_INFO << "Less " << countLessPairs(pairsWithLocalVocab)
                        << std::endl;
          });
    }
    // The functions of `LocatedTriples.cpp` that compare `Id`s via
    // `IdTriple::compareThreeWay` and `ad_utility::tie`.
    {
      const auto idTriples = makeIdTriples(numIdTriples, gen);
      results.addMeasurement("sort 5 million IdTriples", [&idTriples] {
        auto copy = idTriples;
        sortIdTriples(copy);
        AD_LOG_INFO << "Sorted " << copy.size() << std::endl;
      });
      const auto blocks = makeBlockMetadata(gen);
      results.addMeasurement(
          "locateTriplesInPermutation, 5 million triples into 100k blocks",
          [&idTriples, &blocks] {
            auto located = LocatedTriple::locateTriplesInPermutation(
                idTriples, blocks, qlever::KeyOrder{0, 1, 2, 3}, true,
                std::make_shared<ad_utility::CancellationHandle<>>());
            AD_LOG_INFO << "Located " << located.size() << std::endl;
          });
    }
    {
      IdTable block = makeTable(gen);
      sortTable(block);
      const auto locatedTriples = makeLocatedTriples(gen);
      results.addMeasurement(
          "mergeTriples, block of 5 million rows with 1 million updates",
          [&block, &locatedTriples] {
            auto merged = locatedTriples.mergeTriples(0, block, 3, false);
            AD_LOG_INFO << "Merged " << merged.numRows() << std::endl;
          });
    }
    return results;
  }
};
}  // namespace

AD_REGISTER_BENCHMARK(IdCompareThreeWayBenchmark);
}  // namespace ad_benchmark
