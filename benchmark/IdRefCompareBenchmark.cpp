// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// Measure the comparisons (`operator<=>`, `operator==` and the operators
// derived from them) and `isUndefined` of the elements of an `IdTable` column.
// With the split layout these elements are proxies (`IdRef.h`), without it
// plain `Id`s, so the same code measures both layouts.
//
// The groups follow what is expensive with GCC if a proxy builds an `Id` from
// its two arrays: the comparison of two elements and of an element with an
// `Id`, the comparison as a function that is not inlined (then a stack
// protector is added to every call that keeps an `Id` on the stack), the rare
// path for `LocalVocabIndex`, `isUndefined`, and the functions of the engine
// that compare the elements (binary search, zipper join, sort).

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <string>

#include "../benchmark/infrastructure/Benchmark.h"
#include "../test/util/IndexTestHelpers.h"
#include "backports/three_way_comparison.h"
#include "engine/idTable/IdTable.h"
#include "global/Id.h"
#include "index/IdTableUtils.h"
#include "index/LocalVocab.h"
#include "index/LocalVocabEntry.h"
#include "index/SortConfig.h"
#include "util/AllocatorWithLimit.h"
#include "util/CompilerExtensions.h"
#include "util/Exception.h"
#include "util/GlobalExecutor.h"
#include "util/Log.h"
#include "util/TransparentFunctors.h"
#include "util/joinAlgorithms/JoinAlgorithms.h"

namespace ad_benchmark {
namespace {
// Large enough that the columns do not fit into the caches.
constexpr size_t numRows = 20'000'000;
constexpr size_t numSortRows = 5'000'000;
constexpr size_t numSearches = 2'000'000;

// A random `Id` of one of the most common datatypes of an index, drawn from
// `maxValue + 1` distinct values.
Id randomId(std::mt19937_64& gen, uint64_t maxValue) {
  std::uniform_int_distribution<uint64_t> value(0, maxValue);
  uint64_t v = value(gen);
  return v % 4 == 0 ? Id::makeFromInt(static_cast<int64_t>(v))
                    : Id::makeFromVocabIndex(VocabIndex::make(v));
}

// A table with one column of `n` random `Id`s from `maxValue + 1` values.
IdTable makeColumn(size_t n, std::mt19937_64& gen, uint64_t maxValue) {
  IdTable table{1, ad_utility::makeUnlimitedAllocator<Id>()};
  table.resize(n);
  auto column = table.getColumn(0);
  for (size_t i = 0; i < n; ++i) {
    column[i] = randomId(gen, maxValue);
  }
  return table;
}

// Like `makeColumn`, but each `Id` is of type `LocalVocabIndex` with the
// probability `localVocabPercentage` (in percent, from 0 to 100). The other
// `Id`s are integers. All `LocalVocabIndex` point to the same real word, so
// two neighbouring ones are compared by their word.
IdTable makeColumnWithLocalVocab(size_t n, std::mt19937_64& gen,
                                 double localVocabPercentage) {
  AD_CONTRACT_CHECK(localVocabPercentage >= 0 && localVocabPercentage <= 100);
  // Static, so that the word lives longer than the column.
  auto* qec = ad_utility::testing::getQec();
  static LocalVocab localVocab{qec->getAllocator()};
  static const LocalVocabIndex word = localVocab.getIndexAndAddIfNotContained(
      LocalVocabEntry::literalWithoutQuotes("word",
                                            qec->getLocalVocabContext()));
  std::uniform_int_distribution<int64_t> value(-1'000'000, 1'000'000);
  std::bernoulli_distribution isLocalVocab(localVocabPercentage / 100);
  IdTable table{1, ad_utility::makeUnlimitedAllocator<Id>()};
  table.resize(n);
  auto column = table.getColumn(0);
  for (size_t i = 0; i < n; ++i) {
    column[i] = isLocalVocab(gen) ? Id::makeFromLocalVocabIndex(word)
                                  : Id::makeFromInt(value(gen));
  }
  return table;
}

void sortTable(IdTable& table) {
  std::array<ColumnIndex, 1> sortColumns{0};
  IdTableUtils::sort(table, sortColumns,
                     SortConfig{ad_utility::globalExecutor()});
}

// The loops are not inlined, so that they are compiled like the loops in the
// engine and the compiler cannot evaluate them for constant data.

// Like `makeColumn`, but every 100th `Id` is undefined.
IdTable makeColumnWithUndefined(size_t n, std::mt19937_64& gen) {
  IdTable table = makeColumn(n, gen, 1'000'000);
  auto column = table.getColumn(0);
  for (size_t i = 0; i < n; i += 100) {
    column[i] = Id::makeUndefined();
  }
  return table;
}

// Two elements of the column, `<` (via `operator<=>`).
AD_NO_INLINE size_t countLessNeighbours(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += column[i] < column[i + 1];
  }
  return count;
}

// Two elements of the column with > 0, `<=>` itself (`ql::compareThreeWay` is
// `<=>` in C++20 and also compiles with the C++17 backports).
AD_NO_INLINE size_t countGreaterInThreeWayNeighbours(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += ql::compareThreeWay(column[i], column[i + 1]) > 0;
  }
  return count;
}

// Two elements of the column with < 0, `<=>` itself (`ql::compareThreeWay` is
// `<=>` in C++20 and also compiles with the C++17 backports).
AD_NO_INLINE size_t countLessInThreeWayNeighbours(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += ql::compareThreeWay(column[i], column[i + 1]) < 0;
  }
  return count;
}

// Two elements of the column with == 0, `<=>` itself (`ql::compareThreeWay` is
// `<=>` in C++20 and also compiles with the C++17 backports).
AD_NO_INLINE size_t countEqualInThreeWayNeighbours(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += ql::compareThreeWay(column[i], column[i + 1]) == 0;
  }
  return count;
}

// Two elements of the column, `==`.
AD_NO_INLINE size_t countEqualNeighbours(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += column[i] == column[i + 1];
  }
  return count;
}

// The same comparisons, but called as a function that is not inlined, like
// `std::less<void>::_S_cmp`, which GCC does not inline in
// `BlockZipperJoinImpl`. Then every comparison pays for its own stack frame,
// and with GCC on Ubuntu (`-fstack-protector-strong`) also for a stack
// protector if the comparison keeps an `Id` on the stack, even if only in the
// rare `LocalVocabIndex` path.
template <typename A, typename B>
AD_NO_INLINE bool lessNotInlined(const A& a, const B& b) {
  return std::less<>{}(a, b);
}

template <typename A, typename B>
AD_NO_INLINE bool equalNotInlined(const A& a, const B& b) {
  return a == b;
}

// The same call without a comparison, it only reads the datatypes. The
// difference to the two functions above is what the comparison costs.
template <typename A, typename B>
AD_NO_INLINE bool callOnlyNotInlined(const A& a, const B& b) {
  return a.getDatatype() == b.getDatatype();
}

AD_NO_INLINE size_t countLessNeighboursNotInlined(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += lessNotInlined(column[i], column[i + 1]);
  }
  return count;
}

AD_NO_INLINE size_t countEqualNeighboursNotInlined(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += equalNotInlined(column[i], column[i + 1]);
  }
  return count;
}

AD_NO_INLINE size_t countCallOnlyNotInlined(const IdTable& table) {
  auto column = table.getColumn(0);
  size_t count = 0;
  for (size_t i = 0; i + 1 < column.size(); ++i) {
    count += callOnlyNotInlined(column[i], column[i + 1]);
  }
  return count;
}

// An element of the column and an `Id`, `<` and `==`.
AD_NO_INLINE size_t countLessThanId(const IdTable& table, Id id) {
  size_t count = 0;
  for (const auto& element : table.getColumn(0)) {
    count += element < id;
  }
  return count;
}

AD_NO_INLINE size_t countEqualToId(const IdTable& table, Id id) {
  size_t count = 0;
  for (const auto& element : table.getColumn(0)) {
    count += element == id;
  }
  return count;
}

// `isUndefined` of every element.
AD_NO_INLINE size_t countUndefined(const IdTable& table) {
  size_t count = 0;
  for (const auto& element : table.getColumn(0)) {
    count += element.isUndefined();
  }
  return count;
}

// Binary search in a sorted column. The search values are the elements of a
// second column (as when a join looks up the values of one column in the
// other), or `Id`s.
AD_NO_INLINE size_t equalRangeWithElements(const IdTable& sorted,
                                           const IdTable& searchValues) {
  auto column = sorted.getColumn(0);
  size_t count = 0;
  for (const auto& value : searchValues.getColumn(0)) {
    auto [begin, end] = std::equal_range(column.begin(), column.end(), value);
    count += end - begin;
  }
  return count;
}

AD_NO_INLINE size_t equalRangeWithIds(const IdTable& sorted,
                                      const IdTable& searchValues) {
  auto column = sorted.getColumn(0);
  size_t count = 0;
  for (const auto& value : searchValues.getColumn(0)) {
    Id id = value;
    auto [begin, end] = std::equal_range(column.begin(), column.end(), id);
    count += end - begin;
  }
  return count;
}

AD_NO_INLINE size_t zipperJoin(const IdTable& left, const IdTable& right) {
  size_t count = 0;
  [[maybe_unused]] auto numOutOfOrder = ad_utility::zipperJoinWithUndef(
      left.getColumn(0), right.getColumn(0), std::less<>{},
      [&count](auto, auto) { ++count; }, ad_utility::noop, ad_utility::noop);
  return count;
}

class IdRefCompareBenchmark : public BenchmarkInterface {
 public:
  [[nodiscard]] std::string name() const final {
    return "Comparisons and isUndefined of the elements of an IdTable column";
  }

  BenchmarkResults runAllBenchmarks() final {
    BenchmarkResults results{};
    std::mt19937_64 gen{42};
    {
      // 4 distinct values, so that about every fourth pair is equal.
      const auto column = makeColumn(numRows, gen, 3);
      auto& elements = results.addGroup("20 million rows, element and element");
      elements.addMeasurement("<", [&column] {
        AD_LOG_INFO << "Less " << countLessNeighbours(column) << std::endl;
      });
      elements.addMeasurement("<=> Less", [&column] {
        AD_LOG_INFO << "Less <=> " << countLessInThreeWayNeighbours(column)
                    << std::endl;
      });
      elements.addMeasurement("<=> Greater", [&column] {
        AD_LOG_INFO << "Greater <=> "
                    << countGreaterInThreeWayNeighbours(column) << std::endl;
      });
      elements.addMeasurement("<=> Equal", [&column] {
        AD_LOG_INFO << "Equal <=> " << countEqualInThreeWayNeighbours(column)
                    << std::endl;
      });
      elements.addMeasurement("==", [&column] {
        AD_LOG_INFO << "Equal " << countEqualNeighbours(column) << std::endl;
      });

      auto& withId = results.addGroup("20 million rows, element and Id");
      const Id id = Id::makeFromVocabIndex(VocabIndex::make(2));
      withId.addMeasurement("<", [&column, id] {
        AD_LOG_INFO << "Less " << countLessThanId(column, id) << std::endl;
      });
      withId.addMeasurement("==", [&column, id] {
        AD_LOG_INFO << "Equal " << countEqualToId(column, id) << std::endl;
      });

      auto& notInlined = results.addGroup(
          "20 million rows, element and element, comparison not inlined");
      notInlined.addMeasurement("<", [&column] {
        AD_LOG_INFO << "Less " << countLessNeighboursNotInlined(column)
                    << std::endl;
      });
      notInlined.addMeasurement("==", [&column] {
        AD_LOG_INFO << "Equal " << countEqualNeighboursNotInlined(column)
                    << std::endl;
      });
      notInlined.addMeasurement("only the call", [&column] {
        AD_LOG_INFO << "Same datatype " << countCallOnlyNotInlined(column)
                    << std::endl;
      });
    }
    {
      // Integers from a large range (other data than in the groups above,
      // neighbours are almost never equal), without and with `LocalVocabIndex`,
      // so that the difference is the cost of the `LocalVocabIndex` path.
      auto& localVocab = results.addGroup(
          "20 million rows of integers, LocalVocabIndex, element and element");
      for (double percentage : {0.0, 1.0}) {
        const auto column = makeColumnWithLocalVocab(numRows, gen, percentage);
        const auto suffix =
            absl::StrCat(", ", percentage, " % LocalVocabIndex");
        localVocab.addMeasurement(absl::StrCat("<", suffix), [&column] {
          AD_LOG_INFO << "Less " << countLessNeighbours(column) << std::endl;
        });
        localVocab.addMeasurement(absl::StrCat("==", suffix), [&column] {
          AD_LOG_INFO << "Equal " << countEqualNeighbours(column) << std::endl;
        });
      }
    }
    {
      const auto column = makeColumnWithUndefined(numRows, gen);
      auto& undefined = results.addGroup("20 million rows, 1 % undefined");
      undefined.addMeasurement("isUndefined", [&column] {
        AD_LOG_INFO << "Undefined " << countUndefined(column) << std::endl;
      });
    }
    auto& engine = results.addGroup("Functions of the engine");
    {
      auto sorted = makeColumn(numRows, gen, 2 * numRows);
      sortTable(sorted);
      const auto searchValues = makeColumn(numSearches, gen, 2 * numRows);
      engine.addMeasurement(
          "equal_range in 20 million sorted rows, 2 million elements",
          [&sorted, &searchValues] {
            AD_LOG_INFO << "Found "
                        << equalRangeWithElements(sorted, searchValues)
                        << std::endl;
          });
      engine.addMeasurement(
          "equal_range in 20 million sorted rows, 2 million Ids",
          [&sorted, &searchValues] {
            AD_LOG_INFO << "Found " << equalRangeWithIds(sorted, searchValues)
                        << std::endl;
          });
      auto right = makeColumn(numRows, gen, 2 * numRows);
      sortTable(right);
      engine.addMeasurement(
          "zipperJoinWithUndef, 2 x 20 million sorted rows", [&sorted, &right] {
            AD_LOG_INFO << "Matches " << zipperJoin(sorted, right) << std::endl;
          });
    }
    {
      // Each measurement runs once, so the table is sorted in place and the
      // time does not include a copy. The sort runs on one thread, which
      // measures the comparisons and not the parallelization.
      auto table = makeColumn(numSortRows, gen, 1'000'000'000);
      engine.addMeasurement("IdTableUtils::sort, 5 million rows", [&table] {
        sortTable(table);
        AD_LOG_INFO << "Sorted " << table.numRows() << std::endl;
      });
    }
    return results;
  }
};
}  // namespace

AD_REGISTER_BENCHMARK(IdRefCompareBenchmark);
}  // namespace ad_benchmark
