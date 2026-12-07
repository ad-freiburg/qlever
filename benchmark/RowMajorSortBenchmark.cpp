// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <algorithm>
#include <array>
#include <boost/asio/thread_pool.hpp>
#include <cstddef>
#include <cstdint>
#include <random>
#include <string>
#include <thread>

#include "../benchmark/infrastructure/Benchmark.h"
#include "absl/strings/str_cat.h"
#include "backports/algorithm.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/rowMajorSort/RowMajorSort.h"
#include "global/Id.h"
#include "util/AllocatorWithLimit.h"
#include "util/blockSort/BlockIndirectSort.h"

// Compare `rowMajorSort::sortIdTable` with the default comparison of the
// `Id`s (`CompareIds`, which is their `operator<`) and with the comparison of
// their bits (`CompareIdsByBits`), serially and in parallel, and with an
// in-place sort of the rows of the `IdTable`. The tables contain no `Id`s of a
// local vocabulary (as during the index build, where `CompareIdsByBits` can be
// used). Only meaningful on a machine with many cores.
namespace ad_benchmark {

namespace {
using namespace ad_utility::rowMajorSort;

// An `IdTable` with `numRows` random rows of `numColumns` columns, the same
// ones in every run. Most `Id`s are vocabulary indices, some are integers, so
// that the datatypes of the `Id`s differ (which matters for `CompareIds`).
IdTable randomIdTable(size_t numRows, size_t numColumns) {
  std::mt19937_64 generator{0xC0FFEE};
  IdTable table{numColumns, ad_utility::makeUnlimitedAllocator<Id>()};
  table.resize(numRows);
  for (auto column : table.getColumns()) {
    for (auto&& id : column) {
      uint64_t value = generator() >> 40;
      id = value % 8 == 0 ? Id::makeFromInt(static_cast<int64_t>(value))
                          : Id::makeFromVocabIndex(VocabIndex::make(value));
    }
  }
  return table;
}
}  // namespace

class RowMajorSortBenchmark : public BenchmarkInterface {
  // Measure the sorts of a random table with `numRows` rows and `numColumns`
  // columns by the `keyColumns`. Each measurement includes the copy of the
  // unsorted table, which is measured separately.
  template <size_t NumKeys>
  void addMeasurements(BenchmarkResults& results, size_t numRows,
                       size_t numColumns,
                       const std::array<size_t, NumKeys>& keyColumns,
                       size_t numThreads, boost::asio::thread_pool& pool) {
    const IdTable pristine = randomIdTable(numRows, numColumns);
    IdTable table = pristine.clone();
    const auto suffix = absl::StrCat(" (", numRows, " rows, ", numColumns,
                                     " columns, ", NumKeys, " keys)");
    results.addMeasurement(absl::StrCat("copy of the table", suffix),
                           [&table, &pristine]() { table = pristine.clone(); });

    // The buffers are reused by all the measurements, so that the page faults
    // of their first use are not measured. `CompareIds` needs the most memory.
    Buffers buffers;
    sortIdTable(table, keyColumns, CompareIds{}, Stability::Stable,
                Parallelism{pool.get_executor(), numThreads}, &buffers);

    auto addSortMeasurements = [&](const auto& compareId, Stability stability,
                                   const std::string& name) {
      for (size_t threads : {size_t{1}, numThreads}) {
        Parallelism parallelism{pool.get_executor(), threads};
        results.addMeasurement(absl::StrCat("sortIdTable, ", name, ", ",
                                            threads, " threads", suffix),
                               [&table, &pristine, &keyColumns, &compareId,
                                stability, parallelism, &buffers]() {
                                 table = pristine.clone();
                                 sortIdTable(table, keyColumns, compareId,
                                             stability, parallelism, &buffers);
                               });
      }
    };
    addSortMeasurements(CompareIds{}, Stability::Stable, "CompareIds");
    addSortMeasurements(CompareIdsByBits{}, Stability::Unstable,
                        "CompareIdsByBits, unstable");

    // For comparison, the sorts that work directly on the rows of the
    // column-based table: `std::sort`, and `blockIndirectSort` (which is how
    // `SortConfig::sort` and the `CompressedExternalIdTableSorter` sort an
    // `IdTable` in parallel).
    auto lessRow = [&keyColumns](const auto& a, const auto& b) {
      for (size_t k : keyColumns) {
        if (a[k] != b[k]) {
          return a[k] < b[k];
        }
      }
      return false;
    };
    results.addMeasurement(
        absl::StrCat("in-place sort of the rows, 1 thread", suffix),
        [&table, &pristine, &lessRow]() {
          table = pristine.clone();
          ql::ranges::sort(table, lessRow);
        });
    for (size_t threads : {size_t{1}, numThreads}) {
      results.addMeasurement(absl::StrCat("blockIndirectSort of the rows, ",
                                          threads, " threads", suffix),
                             [&table, &pristine, &lessRow, &pool, threads]() {
                               table = pristine.clone();
                               ad_utility::blockSort::blockIndirectSort(
                                   table, lessRow,
                                   static_cast<uint32_t>(threads),
                                   pool.get_executor());
                             });
    }
  }

  // The name of this group of benchmarks.
  std::string name() const final {
    return "Benchmarks for sorting an `IdTable` with `rowMajorSort`";
  }

  // Measure a table whose keys are all its columns, and one with payload
  // columns, with one thread per core.
  BenchmarkResults runAllBenchmarks() final {
    BenchmarkResults results{};
    size_t numThreads = std::max(std::thread::hardware_concurrency(), 2u);
    boost::asio::thread_pool pool{numThreads};
    addMeasurements(results, 20'000'000, 3, std::array<size_t, 3>{0, 1, 2},
                    numThreads, pool);
    addMeasurements(results, 20'000'000, 4, std::array<size_t, 2>{1, 0},
                    numThreads, pool);
    pool.join();
    return results;
  }
};

AD_REGISTER_BENCHMARK(RowMajorSortBenchmark);
}  // namespace ad_benchmark
