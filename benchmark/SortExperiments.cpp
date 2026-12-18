// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// EXPERIMENTAL: A standalone program that compares different ways to sort the
// blocks of the external sorters of the index build. The input is a block that
// was dumped by an index build (see `dumpBlockForExperiments` in
// `CompressedExternalIdTable.h`).
//
// Usage: SortExperiments <dumpFile> <comparator> <numThreads> <numConcurrent>
//                        <numReps> [kernels...]
//
// - `comparator` is one of `spo`, `osp`, `pso`, `twin`.
// - `numThreads` is the parallelism of a single sort.
// - `numConcurrent` is the number of sorts that run at the same time (each on
//   a copy of the block, each in a thread of its own). This mimics the twin
//   sorters of the chunkwise permutation writer.

#include <immintrin.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "engine/idTable/BlockSorter.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/RowMajorRows.h"
#include "index/ExternalSortFunctors.h"
#include "index/compressedRelationWriter/CompressedRelationHelpersImpl.h"
#include "util/AllocatorWithLimit.h"
#include "util/GlobalExecutor.h"
#include "util/blockSort/BoostSortHeaders.h"
#include "util/ips4oOnExecutor/Ips4oSort.h"
#include "util/sampleSort/SampleSort.h"

namespace {
using Clock = std::chrono::steady_clock;
double secondsSince(Clock::time_point start) {
  return std::chrono::duration<double>(Clock::now() - start).count();
}

// The columns of a dumped block.
struct Dump {
  size_t numRows_ = 0;
  size_t numCols_ = 0;
  std::vector<std::vector<uint64_t>> columns_;
};

Dump readDump(const std::string& filename, size_t maxRows) {
  Dump dump;
  FILE* file = std::fopen(filename.c_str(), "rb");
  if (file == nullptr) {
    throw std::runtime_error("Cannot open " + filename);
  }
  size_t header[2];
  if (std::fread(header, sizeof(size_t), 2, file) != 2) {
    throw std::runtime_error("Cannot read the header");
  }
  dump.numRows_ = std::min(header[0], maxRows);
  dump.numCols_ = header[1];
  for (size_t c = 0; c < dump.numCols_; ++c) {
    dump.columns_.emplace_back(header[0]);
    if (std::fread(dump.columns_.back().data(), sizeof(uint64_t), header[0],
                   file) != header[0]) {
      throw std::runtime_error("Cannot read a column");
    }
    dump.columns_.back().resize(dump.numRows_);
  }
  std::fclose(file);
  return dump;
}

// The phases of a kernel, in seconds.
struct Times {
  double push_ = 0;
  double sort_ = 0;
  double toColumns_ = 0;
  uint64_t checksum_ = 0;
};

// A checksum of a sorted block that depends on the order of the rows, but not
// on the layout.
struct Checksum {
  uint64_t value_ = 0;
  void add(uint64_t x) { value_ = value_ * 0x9E3779B97F4A7C15ull + x; }
};

IdTable makeTable(const Dump& dump) {
  IdTable table{dump.numCols_, ad_utility::makeUnlimitedAllocator<Id>()};
  table.resize(dump.numRows_);
  // Fault in the memory, as the buffers of a sorter are reused.
  for (size_t c = 0; c < dump.numCols_; ++c) {
    decltype(auto) column = table.getColumn(c);
    std::memset(static_cast<void*>(column.data()), 0,
                column.size() * sizeof(Id));
  }
  return table;
}

void pushToTable(const Dump& dump, IdTable& table) {
  for (size_t c = 0; c < dump.numCols_; ++c) {
    decltype(auto) column = table.getColumn(c);
    std::memcpy(static_cast<void*>(column.data()), dump.columns_[c].data(),
                dump.numRows_ * sizeof(uint64_t));
  }
}

template <typename Comparator>
uint64_t checksumOfTable(const IdTable& table) {
  Checksum checksum;
  // Only a sample of the rows, the checksum must not dominate.
  for (size_t i = 0; i < table.numRows(); i += 997) {
    for (size_t c : Comparator::rowMajorKeyColumns) {
      checksum.add(table(i, c).getBits());
    }
  }
  return checksum.value_;
}

// The kernel of master: sort the column-major block with the comparator.
template <typename Comparator>
struct ColumnMajorKernel {
  IdTable table_;
  size_t numThreads_;
  explicit ColumnMajorKernel(const Dump& dump, size_t numThreads)
      : table_{makeTable(dump)}, numThreads_{numThreads} {}
  Times run(const Dump& dump) {
    Times times;
    auto start = Clock::now();
    pushToTable(dump, table_);
    times.push_ = secondsSince(start);
    start = Clock::now();
    ad_utility::blockSort::blockIndirectSort(
        ql::ranges::subrange{table_.begin(), table_.end()}, Comparator{},
        static_cast<uint32_t>(numThreads_), ad_utility::globalExecutor(),
        std::make_shared<ad_utility::CancellationHandle<>>());
    times.sort_ = secondsSince(start);
    times.checksum_ = checksumOfTable<Comparator>(table_);
    return times;
  }
};

// The kernel of #3803: gather the keys, sort them, scatter them.
template <typename Comparator>
struct KeyRowKernel {
  IdTable table_;
  ad_utility::RowMajorBlockSorter<Comparator> sorter_;
  explicit KeyRowKernel(const Dump& dump, size_t numThreads)
      : table_{makeTable(dump)},
        sorter_{Comparator{},
                std::make_shared<ad_utility::CancellationHandle<>>()} {
    sorter_.setParallelism(ad_utility::globalExecutor(), numThreads);
    sorter_.inCallingThread_ = numThreads == 1;
  }
  Times run(const Dump& dump) {
    Times times;
    auto start = Clock::now();
    pushToTable(dump, table_);
    times.push_ = secondsSince(start);
    start = Clock::now();
    sorter_(table_);
    times.sort_ = secondsSince(start);
    times.checksum_ = checksumOfTable<Comparator>(table_);
    return times;
  }
};

enum class RowSort { Pdq, PdqBranchy, Ips4o, Ips4oBranchy, Sample, StdSort };

// The row-major kernels: the block is stored as rows whose first entries are
// the keys, and sorted in place.
template <typename Comparator, size_t N, RowSort Algo>
struct RowMajorKernel {
  using Row = ad_utility::rowMajorRows::Row<N>;
  static constexpr size_t numKeys = Comparator::rowMajorKeyColumns.size();
  std::vector<Row> rows_;
  std::vector<Row> scratch_;
  std::vector<ad_utility::sampleSort::BucketIndex> buckets_;
  std::vector<Id> columnBuffer_;
  std::array<size_t, N> columnOrder_;
  size_t numThreads_;

  explicit RowMajorKernel(const Dump& dump, size_t numThreads)
      : rows_(dump.numRows_),
        columnBuffer_(62'500),
        columnOrder_{ad_utility::rowMajorRows::columnOrder<N>(
            Comparator::rowMajorKeyColumns)},
        numThreads_{numThreads} {
    std::memset(static_cast<void*>(rows_.data()), 0,
                rows_.size() * sizeof(Row));
    if (Algo == RowSort::Sample) {
      scratch_.resize(dump.numRows_);
      buckets_.resize(dump.numRows_);
    }
  }

  Times run(const Dump& dump) {
    Times times;
    auto start = Clock::now();
    std::array<const Id*, N> columns;
    for (size_t i = 0; i < N; ++i) {
      columns[i] =
          reinterpret_cast<const Id*>(dump.columns_[columnOrder_[i]].data());
    }
    ad_utility::rowMajorRows::columnsToRows<N>(columns, rows_.data()->data(),
                                               dump.numRows_);
    times.push_ = secondsSince(start);

    start = Clock::now();
    ql::span<Row> rows{rows_};
    ad_utility::rowMajorRows::LessBranchless<N, numKeys> less;
    ad_utility::rowMajorRows::LessBranchy<N, numKeys> lessBranchy;
    const auto& executor = ad_utility::globalExecutor();
    switch (Algo) {
      case RowSort::Pdq:
        boost::sort::pdqsort_branchless(rows.begin(), rows.end(), less);
        break;
      case RowSort::PdqBranchy:
        boost::sort::pdqsort(rows.begin(), rows.end(), lessBranchy);
        break;
      case RowSort::StdSort:
        std::sort(rows.begin(), rows.end(), lessBranchy);
        break;
      case RowSort::Ips4o:
        ad_utility::ips4oOnExecutor::sort(rows, less, executor, numThreads_);
        break;
      case RowSort::Ips4oBranchy:
        ad_utility::ips4oOnExecutor::sort(rows, lessBranchy, executor,
                                          numThreads_);
        break;
      case RowSort::Sample:
        ad_utility::sampleSort::sampleSortInParallel(
            rows, ql::span<Row>{scratch_},
            ql::span<ad_utility::sampleSort::BucketIndex>{buckets_}, less,
            executor, numThreads_,
            qlm::Allocator<Row>{ad_utility::makeUnlimitedAllocator<Id>()});
        break;
    }
    times.sort_ = secondsSince(start);

    // Convert back to columns in the chunks in which the writer compresses.
    start = Clock::now();
    uint64_t sink = 0;
    for (size_t c = 0; c < N; ++c) {
      for (size_t begin = 0; begin < rows.size();
           begin += columnBuffer_.size()) {
        size_t end = std::min(rows.size(), begin + columnBuffer_.size());
        ad_utility::rowMajorRows::rowsToColumn<N>(
            rows_.data()->data() + begin * N, c, columnBuffer_.data(),
            end - begin);
        sink += columnBuffer_[0].getBits() +
                columnBuffer_[end - begin - 1].getBits();
      }
    }
    times.toColumns_ = secondsSince(start);
    Checksum checksum;
    checksum.value_ = sink & 0;
    for (size_t i = 0; i < rows.size(); i += 997) {
      for (size_t k = 0; k < numKeys; ++k) {
        checksum.add(rows[i][k].getBits());
      }
    }
    times.checksum_ = checksum.value_;
    return times;
  }
};

// Run `numConcurrent` instances of the `Kernel` at the same time, `numReps`
// times, and print the best and the median wall time of a repetition.
template <typename Kernel>
void benchmark(const std::string& name, const Dump& dump, size_t numThreads,
               size_t numConcurrent, size_t numReps) {
  std::vector<std::unique_ptr<Kernel>> kernels;
  for (size_t i = 0; i < numConcurrent; ++i) {
    kernels.push_back(std::make_unique<Kernel>(dump, numThreads));
  }
  std::vector<double> wall;
  std::vector<Times> sumOfTimes(numReps);
  for (size_t rep = 0; rep < numReps; ++rep) {
    std::vector<Times> times(numConcurrent);
    auto start = Clock::now();
    if (numConcurrent == 1) {
      times[0] = kernels[0]->run(dump);
    } else {
      std::vector<std::thread> threads;
      for (size_t i = 0; i < numConcurrent; ++i) {
        threads.emplace_back([&, i]() { times[i] = kernels[i]->run(dump); });
      }
      for (auto& thread : threads) {
        thread.join();
      }
    }
    wall.push_back(secondsSince(start));
    for (const auto& t : times) {
      sumOfTimes[rep].push_ += t.push_ / numConcurrent;
      sumOfTimes[rep].sort_ += t.sort_ / numConcurrent;
      sumOfTimes[rep].toColumns_ += t.toColumns_ / numConcurrent;
      sumOfTimes[rep].checksum_ = t.checksum_;
    }
  }
  size_t best = std::min_element(wall.begin(), wall.end()) - wall.begin();
  auto sorted = wall;
  std::sort(sorted.begin(), sorted.end());
  double mrowsPerSec =
      static_cast<double>(dump.numRows_ * numConcurrent) / wall[best] / 1e6;
  std::printf(
      "%-16s best %7.3f s  median %7.3f s  (push %6.3f sort %6.3f toCols "
      "%6.3f)  %7.1f Mrows/s  checksum %016lx\n",
      name.c_str(), wall[best], sorted[sorted.size() / 2],
      sumOfTimes[best].push_, sumOfTimes[best].sort_,
      sumOfTimes[best].toColumns_, mrowsPerSec, sumOfTimes[best].checksum_);
  std::fflush(stdout);
}

template <typename Comparator, size_t N>
void runAll(const Dump& dump, size_t numThreads, size_t numConcurrent,
            size_t numReps, const std::vector<std::string>& selected) {
  auto isSelected = [&selected](const std::string& name) {
    return selected.empty() ||
           std::find(selected.begin(), selected.end(), name) != selected.end();
  };
  auto run = [&](const std::string& name, auto kernelTag) {
    if (isSelected(name)) {
      benchmark<typename decltype(kernelTag)::type>(name, dump, numThreads,
                                                    numConcurrent, numReps);
    }
  };
  run("col-major", std::type_identity<ColumnMajorKernel<Comparator>>{});
  run("key-rows", std::type_identity<KeyRowKernel<Comparator>>{});
  run("row-pdq",
      std::type_identity<RowMajorKernel<Comparator, N, RowSort::Pdq>>{});
  run("row-pdq-branchy",
      std::type_identity<RowMajorKernel<Comparator, N, RowSort::PdqBranchy>>{});
  run("row-std",
      std::type_identity<RowMajorKernel<Comparator, N, RowSort::StdSort>>{});
  run("row-ips4o",
      std::type_identity<RowMajorKernel<Comparator, N, RowSort::Ips4o>>{});
  run("row-ips4o-branchy",
      std::type_identity<
          RowMajorKernel<Comparator, N, RowSort::Ips4oBranchy>>{});
  run("row-sample",
      std::type_identity<RowMajorKernel<Comparator, N, RowSort::Sample>>{});
}

template <typename Comparator>
void dispatch(const Dump& dump, size_t numThreads, size_t numConcurrent,
              size_t numReps, const std::vector<std::string>& selected) {
  switch (dump.numCols_) {
    case 4:
      return runAll<Comparator, 4>(dump, numThreads, numConcurrent, numReps,
                                   selected);
    case 5:
      return runAll<Comparator, 5>(dump, numThreads, numConcurrent, numReps,
                                   selected);
    case 6:
      return runAll<Comparator, 6>(dump, numThreads, numConcurrent, numReps,
                                   selected);
    default:
      throw std::runtime_error("Unsupported number of columns");
  }
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 6) {
    std::cerr << "Usage: " << argv[0]
              << " <dumpFile> <spo|osp|pso|twin> <numThreads> <numConcurrent> "
                 "<numReps> [kernels...]\n";
    return 1;
  }
  const std::string comparator = argv[2];
  const size_t numThreads = std::stoull(argv[3]);
  const size_t numConcurrent = std::stoull(argv[4]);
  const size_t numReps = std::stoull(argv[5]);
  std::vector<std::string> selected{argv + 6, argv + argc};
  size_t maxRows = std::numeric_limits<size_t>::max();
  if (const char* env = std::getenv("MAX_ROWS")) {
    maxRows = std::stoull(env);
  }
  Dump dump = readDump(argv[1], maxRows);
  std::printf(
      "# %s: %zu rows, %zu columns, comparator %s, %zu threads, %zu "
      "concurrent\n",
      argv[1], dump.numRows_, dump.numCols_, comparator.c_str(), numThreads,
      numConcurrent);
  ad_utility::setGlobalExecutorNumThreads(std::max<size_t>(numThreads, 1));
  if (comparator == "spo") {
    dispatch<SortBySPO>(dump, numThreads, numConcurrent, numReps, selected);
  } else if (comparator == "osp") {
    dispatch<SortByOSP>(dump, numThreads, numConcurrent, numReps, selected);
  } else if (comparator == "pso") {
    dispatch<SortByPSO>(dump, numThreads, numConcurrent, numReps, selected);
  } else if (comparator == "twin") {
    dispatch<compressedRelationHelpers::ComparatorForConstCol0>(
        dump, numThreads, numConcurrent, numReps, selected);
  } else {
    std::cerr << "Unknown comparator\n";
    return 1;
  }
  return 0;
}
