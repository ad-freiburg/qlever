// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <boost/asio/thread_pool.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include "../benchmark/infrastructure/Benchmark.h"
#include "../test/util/IdTableHelpers.h"
#include "backports/algorithm.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/rowMajorSort/RowMajorSort.h"
#include "global/Id.h"
#include "util/AllocatorWithLimit.h"
#include "util/CancellationHandle.h"
#include "util/blockSort/BlockIndirectSort.h"
#include "util/blockSort/BoostSortHeaders.h"
#include "util/ips4oOnExecutor/Ips4oSort.h"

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
  ad_utility::SlowRandomIntGenerator<uint64_t> randomValue{
      0, (uint64_t{1} << 24) - 1, ad_utility::RandomSeed::make(0xC0FFEE)};
  auto randomId = [&randomValue]() {
    uint64_t value = randomValue();
    return value % 8 == 0 ? Id::makeFromInt(static_cast<int64_t>(value))
                          : Id::makeFromVocabIndex(VocabIndex::make(value));
  };
  std::vector<size_t> allColumns(numColumns);
  std::iota(allColumns.begin(), allColumns.end(), size_t{0});
  return createRandomlyFilledIdTable(numRows, numColumns, allColumns, randomId);
}
}  // namespace

class RowMajorSortBenchmark : public BenchmarkInterface {
  // Measure the sorts of a random table with `numRows` rows and `numColumns`
  // columns by the `keyColumns`.
  template <size_t NumKeys>
  void addMeasurements(BenchmarkResults& results, size_t numRows,
                       size_t numColumns,
                       const std::array<size_t, NumKeys>& keyColumns,
                       size_t numThreads, boost::asio::thread_pool& pool) {
    const IdTable pristine = randomIdTable(numRows, numColumns);
    IdTable table = pristine.clone();
    const auto suffix = absl::StrCat(" (", numRows, " rows, ", numColumns,
                                     " columns, ", NumKeys, " keys)");
    // Measure the `sort` of the `table` (in place). Each sort needs the same
    // unsorted table, which is restored before the measurement and thus not
    // measured (`addMeasurement` runs the measured function immediately).
    auto addSortMeasurement = [&results, &table, &pristine, &suffix](
                                  const std::string& name, const auto& sort) {
      table = pristine.clone();
      results.addMeasurement(absl::StrCat(name, suffix),
                             [&table, &sort]() { sort(table); });
    };

    // The buffers are reused by all the measurements, so that the page faults
    // of their first use are not measured. `CompareIds` needs the most memory.
    Buffers buffers;
    sortIdTable(table, keyColumns, CompareIds{}, Stability::Stable,
                Parallelism{pool.get_executor(), numThreads}, &buffers);

    auto addSortMeasurements = [&](const auto& compareId, Stability stability,
                                   const std::string& name) {
      for (size_t threads : {size_t{1}, numThreads}) {
        Parallelism parallelism{pool.get_executor(), threads};
        addSortMeasurement(
            absl::StrCat("sortIdTable, ", name, ", ", threads, " threads"),
            [&](IdTable& toSort) {
              sortIdTable(toSort, keyColumns, compareId, stability, parallelism,
                          &buffers);
            });
      }
    };
    addSortMeasurements(CompareIds{}, Stability::Stable, "CompareIds");
    addSortMeasurements(CompareIdsByBits{}, Stability::Unstable,
                        "CompareIdsByBits, unstable");

    addKeyRowSortMeasurements(results, pristine, keyColumns, numThreads, pool,
                              suffix);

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
    addSortMeasurement(
        "in-place sort of the rows, 1 thread",
        [&lessRow](IdTable& toSort) { ql::ranges::sort(toSort, lessRow); });
    for (size_t threads : {size_t{1}, numThreads}) {
      addSortMeasurement(
          absl::StrCat("blockIndirectSort of the rows, ", threads, " threads"),
          [&lessRow, &pool, threads](IdTable& toSort) {
            ad_utility::blockSort::blockIndirectSort(
                toSort, lessRow, static_cast<uint32_t>(threads),
                pool.get_executor());
          });
    }
  }

  // Measure only the sort of the key rows (as `sortIdTable` with `CompareIds`
  // sorts them) of the `pristine` table, with IPS⁴o (as `sortIdTable` does),
  // and for comparison with `pdqsort` and `blockIndirectSort`. Each
  // measurement includes the copy of the unsorted key rows, which is measured
  // separately.
  template <size_t NumKeys>
  void addKeyRowSortMeasurements(BenchmarkResults& results,
                                 const IdTable& pristine,
                                 const std::array<size_t, NumKeys>& keyColumns,
                                 size_t numThreads,
                                 boost::asio::thread_pool& pool,
                                 const std::string& suffix) {
    using Row = KeyRow<NumKeys, true>;
    const size_t numRows = pristine.numRows();
    std::vector<Row> pristineRows(numRows);
    gatherKeyRows(pristine, keyColumns, ql::span<Row>{pristineRows}, {});
    std::vector<Row> rows = pristineRows;
    const LessKeyRow<CompareIds> less{};
    auto measure = [&results, &rows, &pristineRows, &suffix](
                       const std::string& name, const auto& sort) {
      results.addMeasurement(absl::StrCat("key rows only, ", name, suffix),
                             [&rows, &pristineRows, &sort]() {
                               ql::ranges::copy(pristineRows, rows.begin());
                               sort(ql::span<Row>{rows});
                             });
    };
    measure("copy", [](ql::span<Row>) {});
    measure("pdqsort, 1 thread", [&less](ql::span<Row> r) {
      boost::sort::pdqsort(r.begin(), r.end(), less);
    });
    auto handle = std::make_shared<ad_utility::CancellationHandle<>>();
    for (size_t threads : {size_t{1}, numThreads}) {
      measure(absl::StrCat("IPS4o, ", threads, " threads"),
              [&less, &pool, threads](ql::span<Row> r) {
                ad_utility::ips4oOnExecutor::sort(r, less, pool.get_executor(),
                                                  threads);
              });
      measure(
          absl::StrCat("IPS4o with cancellation handle, ", threads, " threads"),
          [&less, &pool, threads, &handle](ql::span<Row> r) {
            ad_utility::ips4oOnExecutor::sort(r, less, pool.get_executor(),
                                              threads, handle);
          });
    }
    measure(absl::StrCat("blockIndirectSort, ", numThreads, " threads"),
            [&less, &pool, numThreads](ql::span<Row> r) {
              ad_utility::blockSort::blockIndirectSort(
                  r, less, static_cast<uint32_t>(numThreads),
                  pool.get_executor());
            });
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
