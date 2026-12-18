// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORBLOCK_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORBLOCK_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string_view>
#include <vector>

#include "backports/span.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/RowMajorRows.h"
#include "engine/idTable/rowMajorSort/Parallelism.h"
#include "global/Id.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"
#include "util/ParallelExecutor.h"
#include "util/blockSort/BoostSortHeaders.h"
#include "util/ips4oOnExecutor/Ips4oSort.h"

namespace ad_utility {

// EXPERIMENTAL: A block of an external sorter that is stored as contiguous
// rows (and not as columns like an `IdTable`), such that it can be sorted in
// place, without any additional memory and without gathering the keys first
// (see `RowMajorRows.h` for the layout of a row).
//
// The class has the subset of the interface of an `IdTable` that the
// `CompressedExternalIdTableBase` and the `AsyncIdTablePusher` need, so that
// they can use either of the two as their block. The number of columns is only
// known at runtime, the hot loops dispatch to code that is specialized for it.
class RowMajorBlock {
 public:
  using Allocator = ::detail::DefaultAllocator;
  static constexpr size_t MAX_NUM_COLUMNS = 8;
  using ColumnOrder = std::array<uint8_t, MAX_NUM_COLUMNS>;

  // Writes rows into a `RowMajorBlock` whose size is not changed in the
  // meantime. Several threads may write disjoint ranges of rows at the same
  // time (see `AsyncIdTablePusher`), which is why this is a value type that
  // does not refer to the block itself.
  struct RowWriter {
    Id* data_;
    size_t numColumns_;
    ColumnOrder columnOrder_;

    // Copy the rows `[sourceBegin, sourceBegin + numRows)` of the `table` to
    // the rows of the block that start at `targetRow`.
    template <typename Table>
    void copyRows(const Table& table, size_t sourceBegin, size_t numRows,
                  size_t targetRow) const {
      std::array<const Id*, MAX_NUM_COLUMNS> columns{};
      for (size_t i = 0; i < numColumns_; ++i) {
        decltype(auto) column = table.getColumn(columnOrder_[i]);
        columns[i] = column.data() + sourceBegin;
      }
      Id* target = data_ + targetRow * numColumns_;
      dispatchOnNumColumns(numColumns_, [&columns, target, numRows](auto n) {
        constexpr size_t N = decltype(n)::value;
        std::array<const Id*, N> staticColumns;
        std::copy_n(columns.begin(), N, staticColumns.begin());
        rowMajorRows::columnsToRows<N>(staticColumns, target, numRows);
      });
    }
  };

 private:
  size_t numColumns_;
  // Entry `i` of a row is column `columnOrder_[i]` of the table, and column `c`
  // of the table is entry `positionOfColumn_[c]` of a row.
  ColumnOrder columnOrder_{};
  ColumnOrder positionOfColumn_{};
  size_t numRows_ = 0;
  std::vector<Id, Allocator> data_;

 public:
  // Construct an empty block for tables with `numColumns` columns that are
  // sorted by the `keyColumns`.
  template <size_t NumKeys>
  RowMajorBlock(size_t numColumns,
                const std::array<size_t, NumKeys>& keyColumns,
                Allocator allocator)
      : numColumns_{numColumns}, data_{std::move(allocator)} {
    AD_CONTRACT_CHECK(numColumns > 0 && numColumns <= MAX_NUM_COLUMNS &&
                      NumKeys <= numColumns);
    size_t next = 0;
    auto add = [this, &next](size_t column) {
      AD_CONTRACT_CHECK(column < numColumns_);
      columnOrder_[next] = static_cast<uint8_t>(column);
      positionOfColumn_[column] = static_cast<uint8_t>(next);
      ++next;
    };
    for (size_t key : keyColumns) {
      add(key);
    }
    for (size_t c = 0; c < numColumns; ++c) {
      if (!ad_utility::contains(keyColumns, c)) {
        add(c);
      }
    }
    AD_CONTRACT_CHECK(next == numColumns);
  }

  // Return an empty block with the same layout and allocator.
  RowMajorBlock makeEmptyLike() const {
    RowMajorBlock result{*this, data_.get_allocator()};
    return result;
  }

  size_t numColumns() const { return numColumns_; }
  size_t numRows() const { return numRows_; }
  size_t size() const { return numRows_; }
  bool empty() const { return numRows_ == 0; }
  auto getAllocator() const { return data_.get_allocator(); }

  void clear() {
    data_.clear();
    numRows_ = 0;
  }
  void reserve(size_t numRows) { data_.reserve(numRows * numColumns_); }
  void shrinkToFit() { data_.shrink_to_fit(); }
  void resize(size_t numRows) {
    data_.resize(numRows * numColumns_);
    numRows_ = numRows;
  }

  RowWriter rowWriter() { return {data_.data(), numColumns_, columnOrder_}; }

  // Append the rows `[begin, end)` of the `table` (some kind of `IdTable`).
  template <typename Table>
  void insertAtEnd(const Table& table, size_t begin, size_t end) {
    AD_CONTRACT_CHECK(table.numColumns() == numColumns_);
    const size_t oldNumRows = numRows_;
    resize(oldNumRows + (end - begin));
    rowWriter().copyRows(table, begin, end - begin, oldNumRows);
  }

  // Append the rows `[begin, end)` of the `other` block, which has to have the
  // same layout.
  void insertAtEnd(const RowMajorBlock& other, size_t begin, size_t end) {
    AD_CONTRACT_CHECK(other.numColumns_ == numColumns_ &&
                      other.columnOrder_ == columnOrder_);
    const size_t oldNumRows = numRows_;
    resize(oldNumRows + (end - begin));
    std::copy(other.data_.begin() + begin * numColumns_,
              other.data_.begin() + end * numColumns_,
              data_.begin() + oldNumRows * numColumns_);
  }

  // Append a single row, which can be anything that can be indexed by the
  // column.
  template <typename R>
  void push_back(const R& row) {
    const size_t offset = data_.size();
    data_.resize(offset + numColumns_);
    for (size_t i = 0; i < numColumns_; ++i) {
      data_[offset + i] = row[columnOrder_[i]];
    }
    ++numRows_;
  }

  // Return a copy of row `i` in the order of the columns of the table.
  IdTable::row_type operator[](size_t i) const {
    IdTable::row_type row{numColumns_};
    for (size_t k = 0; k < numColumns_; ++k) {
      row[columnOrder_[k]] = data_[i * numColumns_ + k];
    }
    return row;
  }

  // Write the entries of the `column` (of the table) of the rows
  // `[beginRow, beginRow + numRows)` to `target`.
  void extractColumn(size_t column, size_t beginRow, size_t numRows,
                     Id* target) const {
    const Id* rows = data_.data() + beginRow * numColumns_;
    const size_t position = positionOfColumn_[column];
    dispatchOnNumColumns(numColumns_,
                         [rows, position, target, numRows](auto n) {
                           rowMajorRows::rowsToColumn<decltype(n)::value>(
                               rows, position, target, numRows);
                         });
  }

  // Write the entries of all the columns of the rows
  // `[beginRow, beginRow + numRows)` to the `targets` (one per column of the
  // table), in a single pass over the rows.
  void extractColumns(size_t beginRow, size_t numRows,
                      ql::span<Id* const> targets) const {
    AD_CORRECTNESS_CHECK(targets.size() == numColumns_);
    const Id* rows = data_.data() + beginRow * numColumns_;
    dispatchOnNumColumns(numColumns_, [this, rows, &targets, numRows](auto n) {
      constexpr size_t N = decltype(n)::value;
      // The targets in the order of the entries of a row.
      std::array<Id*, N> orderedTargets;
      for (size_t i = 0; i < N; ++i) {
        orderedTargets[i] = targets[columnOrder_[i]];
      }
      rowMajorRows::rowsToColumns<N>(rows, orderedTargets, numRows);
    });
  }

  // Convert to an `IdTable` with the same rows.
  //
  template <size_t NumStaticCols>
  IdTableStatic<NumStaticCols> toIdTable(
      const rowMajorSort::Parallelism& parallelism = {}) const {
    IdTableStatic<NumStaticCols> result{numColumns_, data_.get_allocator()};
    result.resize(numRows_);
    std::array<Id*, MAX_NUM_COLUMNS> columns{};
    for (size_t c = 0; c < numColumns_; ++c) {
      decltype(auto) column = result.getColumn(c);
      columns[c] = column.data();
    }
    rowMajorSort::forRowRanges(
        numRows_, parallelism, [this, &columns](size_t begin, size_t end) {
          std::array<Id*, MAX_NUM_COLUMNS> targets{};
          for (size_t c = 0; c < numColumns_; ++c) {
            targets[c] = columns[c] + begin;
          }
          extractColumns(begin, end - begin,
                         ql::span<Id* const>{targets.data(), numColumns_});
        });
    return result;
  }

  // Sort the rows in place by their first `NumKeys` entries (which are the key
  // columns that were passed to the constructor). Throw a
  // `CancellationException` if the `cancellationHandle` is cancelled.
  // EXPERIMENTAL: Sort each of the ranges of rows `[boundaries[i],
  // boundaries[i + 1])` serially, as independent tasks on the executor of the
  // `parallelism`. Unlike a single parallel sort of the whole block, this
  // needs no team of threads that run at the same time, so it also works well
  // on an executor that is busy with other work.
  template <size_t NumKeys>
  void sortParts(const rowMajorSort::Parallelism& parallelism,
                 const SharedCancellationHandle& cancellationHandle,
                 const std::vector<size_t>& boundaries) {
    Id* data = data_.data();
    ad_utility::runIndexedTasksOnExecutor(
        parallelism.executor_, parallelism.numThreads_, boundaries.size() - 1,
        [this, data, &boundaries, &cancellationHandle](size_t partIdx) {
          const size_t begin = boundaries[partIdx];
          const size_t numRows = boundaries[partIdx + 1] - begin;
          dispatchOnNumColumns(
              numColumns_, [data, begin, numRows, &cancellationHandle](auto n) {
                constexpr size_t N = decltype(n)::value;
                if constexpr (N >= NumKeys) {
                  sortImpl<N, NumKeys>(
                      ql::span<rowMajorRows::Row<N>>{
                          reinterpret_cast<rowMajorRows::Row<N>*>(data) + begin,
                          numRows},
                      rowMajorSort::Parallelism{}, cancellationHandle);
                } else {
                  AD_FAIL();
                }
              });
        });
  }

  template <size_t NumKeys>
  void sort(const rowMajorSort::Parallelism& parallelism,
            const SharedCancellationHandle& cancellationHandle) {
    if (numRows_ < 2) {
      return;
    }
    Id* data = data_.data();
    dispatchOnNumColumns(
        numColumns_, [data, this, &parallelism, &cancellationHandle](auto n) {
          constexpr size_t N = decltype(n)::value;
          if constexpr (N >= NumKeys) {
            sortImpl<N, NumKeys>(
                ql::span<rowMajorRows::Row<N>>{
                    reinterpret_cast<rowMajorRows::Row<N>*>(data), numRows_},
                parallelism, cancellationHandle);
          } else {
            AD_FAIL();
          }
        });
  }

 private:
  // Construct an empty block with the layout of `other`.
  RowMajorBlock(const RowMajorBlock& other, Allocator allocator)
      : numColumns_{other.numColumns_},
        columnOrder_{other.columnOrder_},
        positionOfColumn_{other.positionOfColumn_},
        data_{std::move(allocator)} {}

  // Call `function(std::integral_constant<size_t, numColumns>{})`.
  template <typename Function>
  static void dispatchOnNumColumns(size_t numColumns,
                                   const Function& function) {
    switch (numColumns) {
#define QL_ROW_MAJOR_CASE(N) \
  case N:                    \
    return function(std::integral_constant<size_t, N>{});
      QL_ROW_MAJOR_CASE(1)
      QL_ROW_MAJOR_CASE(2)
      QL_ROW_MAJOR_CASE(3)
      QL_ROW_MAJOR_CASE(4)
      QL_ROW_MAJOR_CASE(5)
      QL_ROW_MAJOR_CASE(6)
      QL_ROW_MAJOR_CASE(7)
      QL_ROW_MAJOR_CASE(8)
#undef QL_ROW_MAJOR_CASE
      default:
        AD_FAIL();
    }
  }

  // The algorithm of the serial sort, which can be chosen via the environment
  // variable `QLEVER_ROW_SORT` for experiments.
  enum class SerialSort { Ips4o, Pdq, Std };
  static SerialSort serialSort() {
    static const SerialSort result = []() {
      const char* env = std::getenv("QLEVER_ROW_SORT");
      std::string_view value = env == nullptr ? "" : env;
      return value == "pdq"   ? SerialSort::Pdq
             : value == "std" ? SerialSort::Std
                              : SerialSort::Ips4o;
    }();
    return result;
  }

  template <size_t N, size_t NumKeys>
  static void sortImpl(ql::span<rowMajorRows::Row<N>> rows,
                       const rowMajorSort::Parallelism& parallelism,
                       const SharedCancellationHandle& cancellationHandle) {
    rowMajorRows::LessBranchless<N, NumKeys> less;
    // NOTE: The cancellation is only checked before and after the sort, and
    // not inside the comparison (see `ips4oOnExecutor::CancellableLess`),
    // which would make the comparison much more expensive than the few
    // instructions of the `LessBranchless`.
    if (cancellationHandle != nullptr) {
      cancellationHandle->throwIfCancelled();
    }
    if (parallelism.isParallel()) {
      // EXPERIMENTAL: The environment variable `QLEVER_SORT_THREADS` limits
      // the number of threads of a single sort.
      static const size_t maxNumThreads = []() -> size_t {
        const char* value = std::getenv("QLEVER_SORT_THREADS");
        return value == nullptr ? std::numeric_limits<size_t>::max()
                                : std::max(1, std::atoi(value));
      }();
      ips4oOnExecutor::sort(rows, less, parallelism.executor_,
                            std::min(parallelism.numThreads_, maxNumThreads));
      if (cancellationHandle != nullptr) {
        cancellationHandle->throwIfCancelled();
      }
      return;
    }
    switch (serialSort()) {
      case SerialSort::Ips4o:
        ips4o::sort(rows.begin(), rows.end(), less);
        break;
      case SerialSort::Pdq:
        boost::sort::pdqsort_branchless(rows.begin(), rows.end(), less);
        break;
      case SerialSort::Std:
        std::sort(rows.begin(), rows.end(), less);
        break;
    }
  }
};

}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORBLOCK_H
