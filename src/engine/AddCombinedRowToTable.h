// Copyright 2023-2025 The QLever Authors, in particular:
//
// 2025 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR/QL
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
// QL =  QLeverize AG

#ifndef QLEVER_SRC_ENGINE_ADDCOMBINEDROWTOTABLE_H
#define QLEVER_SRC_ENGINE_ADDCOMBINEDROWTOTABLE_H

#include <absl/container/inlined_vector.h>

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "backports/concepts.h"
#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "engine/Result.h"
#include "engine/idTable/IdColumnByteIO.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/IdTableConcepts.h"
#include "global/Id.h"
#include "index/LocalVocab.h"
#include "util/CancellationHandle.h"
#include "util/Exception.h"
#include "util/TransparentFunctors.h"
#include "util/UninitializedAllocator.h"
#ifdef QLEVER_USE_SPLIT_LAYOUT
#include "engine/idTable/splitLayout/IdColumnAlgorithms.h"
#endif

namespace ad_utility {

// This class handles the efficient writing of the results of a JOIN operation
// to a column-based `IdTable`. The underlying assumption is that in both inputs
// the join columns are the first columns. On each call to `addRow`, we only
// store the indices of the matching rows. When a certain buffer size
// (configurable, default value 100'000) is reached, the results are actually
// written to the table.
class AddCombinedRowToIdTable {
  std::vector<size_t> numUndefinedPerColumn_;
  size_t numJoinColumns_;
  // If set to false, then the join columns will not be written to the output.
  // The result table will also have no columns corresponding to the join
  // columns, but will only consist of the remaining payload columns.
  bool keepJoinColumns_ = true;
  std::optional<std::array<IdTableView<0>, 2>> inputLeftAndRight_;
  IdTable resultTable_;
  LocalVocab mergedVocab_{resultTable_.getAllocator()};
  std::array<const LocalVocab*, 2> currentVocabs_{nullptr, nullptr};
  // The local vocab of `inputLeft()`, or `nullptr` if it has none. It is set
  // together with `inputLeftAndRight_` and only read together with
  // `inputLeft()`, so it is valid as long as `inputLeft()` is. The constructor
  // that takes the inputs leaves it `nullptr`, because its views have no local
  // vocab.
  //
  // NOTE: `currentVocabs_[0]` is the same pointer, but `flushBeforeInputChange`
  // resets it before its last `flush`, so that this `flush` does not merge the
  // local vocabs of the old inputs again. That `flush` still has to pass the
  // local vocab of the old left input to the `rowFilter_`.
  const LocalVocab* localVocabOfInputLeft_ = nullptr;

 public:
  // This struct stores the information, which row indices from the input are
  // combined into a given row index in the output, i.e. "To obtain the
  // `targetIndex_`-th row in the output, you have to combine
  // `inputLeft_[rowIndices_[0]]` and and `inputRight_[rowIndices_[1]]`.
  struct TargetIndexAndRowIndices {
    size_t targetIndex_;
    std::array<size_t, 2> rowIndices_;
  };
  // Store the indices that have not yet been written.
  std::vector<TargetIndexAndRowIndices> indexBuffer_;

  // Store the information, which row index from the left input is written to a
  // given index in the output. This is used for OPTIONAL joins where there are
  // rows that have no counterpart in the right input.
  struct TargetIndexAndRowIndex {
    size_t targetIndex_;
    size_t rowIndex_;
  };

  // Store the indices of OPTIONAL inputs that have not yet been written. The
  // allocator leaves new elements uninitialized, so `addOptionalRows` can grow
  // the buffer with `resize` and then write each element only once.
  UninitializedVector<TargetIndexAndRowIndex> optionalIndexBuffer_;

  // Identifies a row of a left input across calls to `setInput`.
  struct LeftRowId {
    // The address of the data of the first column of the left input, as an
    // integer, because it is only compared and never dereferenced. It stays
    // the same if the `IdTable` is moved, and it identifies the left input also
    // when it is set again with another right input.
    //
    // NOTE: The address is only unique as long as the left input is alive
    // (a later input might get the same address). So a left input has to stay
    // alive until `finishPreviousLeftRows` has been called for its rows.
    std::uintptr_t leftTableIdentifier_;
    // The index of the row in that left input.
    size_t rowIdx_;

    QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(LeftRowId, leftTableIdentifier_,
                                          rowIdx_)
    template <typename H>
    friend H AbslHashValue(H h, const LeftRowId& id) {
      return H::combine(std::move(h), id.leftTableIdentifier_, id.rowIdx_);
    }
  };

  // A hook for an OPTIONAL join with a condition (FILTERs inside the OPTIONAL
  // that use variables from the left, see `OptionalJoinConditionFilter`). In
  // such a join, a pair of a left and a right row is only part of the result
  // if the condition holds for the joined row, and a left row for which no
  // pair is part of the result gets a row with UNDEF on the right instead. So
  // whether a left row needs such a row is only known once the left row is
  // *finished*, that is, once it gets no more partners.
  //
  // The rows of one left row may be written in several calls to `flush`, and
  // with a lazy join also from several left inputs. The hook therefore sees the
  // rows in three steps:
  // - `beforeWritingRows` at the start of each `flush`,
  // - `filterWrittenRows` with the rows that this `flush` has written,
  // - `finishPreviousLeftRows` when the caller promises that all left rows seen
  //   so far are finished.
  // The hook never changes rows that an earlier `flush` has written, because
  // the blockwise callback might already have passed them on. It may only
  // change, remove or insert rows among the rows of the current `flush` and
  // append rows.
  //
  // This is an abstract base class, so that this header doesn't depend on the
  // expression module, and so that the hook can be tested with a simple
  // implementation. There are three implementations, depending on the order in
  // which the left rows are written, see `OptionalJoinConditionFilter`.
  class OptionalJoinRowFilter {
   public:
    virtual ~OptionalJoinRowFilter() = default;

    // Called at the start of each `flush` that writes rows, before the rows
    // are written. `firstLeftRow` is the left row of the first of these rows.
    // The hook may append rows to `result` for left rows that are known to be
    // finished now. These rows may only contain values of the current left
    // input, so that no local vocab has to be added.
    virtual void beforeWritingRows(IdTable& result, LeftRowId firstLeftRow) = 0;

    // Called after each `flush` has written its rows `[beginIdx,
    // result.size())` of `result` from the current left input, which
    // `leftTableIdentifier` identifies (see `LeftRowId`). The hook may change
    // or remove the pairs among these rows, all other rows come from
    // `addOptionalRow` and keep their order. Between these rows, the hook may
    // insert rows with UNDEF on the right for left rows of this or earlier
    // calls. The other arguments are:
    // - `matches`: the pairs, that is, the rows that come from a left and a
    //   right row, their `targetIndex_` is relative to `beginIdx`,
    // - `leftColumns`: the columns of the left input that are part of the
    //   result, they are the first columns of `result`,
    // - `leftInput`: the whole current left input, also with the join columns
    //   if they are not part of the result. Its first `numJoinColumns_`
    //   columns are the join columns.
    // - `localVocabOfLeftInput`: the local vocab of the `leftInput`, or
    //   `nullptr` if the left input has none (then the caller keeps the values
    //   of the left input alive by other means). It lives as long as the
    //   `leftInput`, so a hook that keeps values of left rows beyond the left
    //   input has to keep it alive, for example by merging it into its own
    //   `LocalVocab`.
    // - `localVocab`: covers the written rows and the `leftColumns`. If the
    //   hook inserts rows, it has to add their local vocab to it.
    //
    // NOTE 1: The hook should not merge the `localVocab` into a vocab of its
    // own: it contains the sets of all inputs since the last blockwise
    // callback, so merging it for each call would cost time that grows with
    // the number of inputs.
    //
    // NOTE 2: The `leftColumns` hold the values of a left row as
    // `addOptionalRow` would write them. A pair can differ from that, because
    // it takes the value of a join column from the right if it is UNDEF on the
    // left.
    virtual void filterWrittenRows(
        IdTable& result, size_t beginIdx,
        ql::span<const TargetIndexAndRowIndices> matches,
        std::uintptr_t leftTableIdentifier, const IdTableView<0>& leftColumns,
        const IdTableView<0>& leftInput,
        const LocalVocab* localVocabOfLeftInput, LocalVocab& localVocab) = 0;

    // All left rows seen so far are finished. The hook may append rows to
    // `result`, then it has to add their local vocab to `localVocab`.
    virtual void finishPreviousLeftRows(IdTable& result,
                                        LocalVocab& localVocab) = 0;
  };

  // The total number of optional and non-optional rows that are currently
  // buffered but not yet written to the result. The first row index in the
  // output for which a result has neither been written nor stored in one of the
  // buffers can be calculated by `result_.numRows() + nextIndex_`.
  size_t nextIndex_ = 0;

  // The number of rows for which the indices are buffered until they are
  // materialized and written to the result in one go.
  size_t bufferSize_ = DEFAULT_BUFFER_SIZE;

  // This callback is called with the result as an argument each time `flush()`
  // is called. It can be used to consume parts of the result early, before the
  // complete operation has finished.
  using BlockwiseCallback = std::function<void(IdTable&, LocalVocab&)>;
  [[no_unique_address]] BlockwiseCallback blockwiseCallback_{ad_utility::noop};

  using CancellationHandle = ad_utility::SharedCancellationHandle;
  CancellationHandle cancellationHandle_;

  // Optional hook for an OPTIONAL join with a condition, see
  // `OptionalJoinRowFilter`.
  std::unique_ptr<OptionalJoinRowFilter> rowFilter_;
  // The columns of the left input that are part of the result, which the
  // `rowFilter_` gets. These are all columns of the left input if
  // `keepJoinColumns_` is true, otherwise all but the join columns (which
  // `flush` doesn't write then).
  //
  // NOTE: They are computed at the first call to the `rowFilter_`, because in
  // a lazy join the inputs are not yet set when the filter is set.
  std::optional<std::vector<ColumnIndex>> leftColumnsOfResult_;

 public:
  // The default value of the `bufferSize` of the constructors.
  static constexpr size_t DEFAULT_BUFFER_SIZE = 100'000;

  // Construct from the number of join columns, the two inputs, and the output.
  // The `bufferSize` can be configured for testing.
  explicit AddCombinedRowToIdTable(
      size_t numJoinColumns, IdTableView<0> input1, IdTableView<0> input2,
      IdTable output, CancellationHandle cancellationHandle,
      bool keepJoinColumns = true, size_t bufferSize = DEFAULT_BUFFER_SIZE,
      BlockwiseCallback blockwiseCallback = ad_utility::noop)
      : numUndefinedPerColumn_(output.numColumns()),
        numJoinColumns_{numJoinColumns},
        keepJoinColumns_{keepJoinColumns},
        inputLeftAndRight_{std::array{input1, input2}},
        resultTable_{std::move(output)},
        bufferSize_{bufferSize},
        blockwiseCallback_{std::move(blockwiseCallback)},
        cancellationHandle_{std::move(cancellationHandle)} {
    AD_CONTRACT_CHECK(cancellationHandle_);
    checkNumColumns();
    indexBuffer_.reserve(bufferSize);
  }

  // Similar to the previous constructor, but the inputs are not given.
  // This means that the inputs have to be set to an explicit
  // call to `setInput` before adding rows. This is used for the lazy join
  // operations (see Join.cpp) where the input changes over time.
  explicit AddCombinedRowToIdTable(
      size_t numJoinColumns, IdTable output,
      CancellationHandle cancellationHandle, bool keepJoinColumns = true,
      size_t bufferSize = DEFAULT_BUFFER_SIZE,
      BlockwiseCallback blockwiseCallback = ad_utility::noop)
      : numUndefinedPerColumn_(output.numColumns()),
        numJoinColumns_{numJoinColumns},
        keepJoinColumns_{keepJoinColumns},
        inputLeftAndRight_{std::nullopt},
        resultTable_{std::move(output)},
        bufferSize_{bufferSize},
        blockwiseCallback_{std::move(blockwiseCallback)},
        cancellationHandle_{std::move(cancellationHandle)} {
    AD_CONTRACT_CHECK(cancellationHandle_);
    indexBuffer_.reserve(bufferSize);
  }

  // Set the `rowFilter`, see `OptionalJoinRowFilter`.
  void setRowFilter(std::unique_ptr<OptionalJoinRowFilter> rowFilter) {
    AD_CONTRACT_CHECK(rowFilter != nullptr && nextIndex_ == 0 &&
                      resultTable_.numColumns() > 0);
    rowFilter_ = std::move(rowFilter);
  }

  // Return the number of UNDEF values per column. With a `rowFilter_`, the
  // rows that it removes, changes or appends are not taken into account.
  const std::vector<size_t>& numUndefinedPerColumn() {
    flush();
    return numUndefinedPerColumn_;
  }

  // The next free row in the output will be created from
  // `inputLeft_[rowIndexA]` and `inputRight_[rowIndexB]`.
  void addRow(size_t rowIndexA, size_t rowIndexB) {
    AD_EXPENSIVE_CHECK(inputLeftAndRight_.has_value());
    indexBuffer_.push_back(
        TargetIndexAndRowIndices{nextIndex_, {rowIndexA, rowIndexB}});
    ++nextIndex_;
    if (nextIndex_ >= bufferSize_) {
      flush();
    }
  }

  // Concept for the `addRows` function below for a `sized_range` that has
  // unsigned integral values as its `value_type`.
  template <typename R>
  static constexpr bool sizedRangeOfUnsigned =
      ql::ranges::sized_range<R> &&
      ql::concepts::unsigned_integral<ql::ranges::range_value_t<R>>;

  // Same as calling `addRow` for each element in the Cartesian product of
  // `rowIndicesA` and `rowIndicesB` with an optimization for the special case
  // that the `resultTable` has zero columns.
  CPP_template(typename R1, typename R2)(
      requires sizedRangeOfUnsigned<R1> && sizedRangeOfUnsigned<R2>)
  void addRows(const R1& rowIndicesA, const R2& rowIndicesB) {
    size_t total =
        ql::ranges::size(rowIndicesA) * ql::ranges::size(rowIndicesB);
    if (resultTable_.numColumns() == 0) {
      while (total > 0) {
        auto chunkSz = std::min(bufferSize_ - nextIndex_, total);
        nextIndex_ += chunkSz;
        total -= chunkSz;
        if (nextIndex_ >= bufferSize_) {
          flush();
        }
      }
    } else {
      for (auto a : rowIndicesA) {
        for (auto b : rowIndicesB) {
          addRow(a, b);
        }
      }
    }
  }

  // Merge the local vocab contained in `T` with the `mergedVocab_` and set the
  // passed pointer reference to that vocab.
  template <typename T>
  void mergeVocab(const T& table, const LocalVocab*& currentVocab) {
    detail::mergeVocabInto(table, currentVocab, mergedVocab_);
  }

  // Flush remaining pending entries before changing the input.
  void flushBeforeInputChange() {
    // Clear to avoid unnecessary merge.
    currentVocabs_ = {nullptr, nullptr};
    if (nextIndex_ != 0) {
      AD_CORRECTNESS_CHECK(inputLeftAndRight_.has_value());
      flush();
    } else if (resultTable_.empty()) {
      // Clear local vocab when no rows were written.
      //
      // TODO<joka921, robinTF> This is a conservative approach. We could
      // optimize this case (clear the local vocab more often, but still
      // correctly) by considering the situation after all the relevant inputs
      // have been processed.
      mergedVocab_ = LocalVocab{mergedVocab_.allocator()};
    }
  }

  // Set or reset the input. All following calls to `addRow` then refer to
  // indices in the new input. Before resetting, `flush()` is called, so all the
  // rows from the previous inputs get materialized before deleting the old
  // inputs. The arguments to `inputLeft` and `inputRight` can either be
  // `IdTable` or `IdTableView<0>`, or any other type that has a
  // `asStaticView<0>` method that returns an `IdTableView<0>`.
  template <typename L, typename R>
  void setInput(const L& inputLeft, const R& inputRight) {
    flushBeforeInputChange();
    mergeVocab(inputLeft, currentVocabs_.at(0));
    mergeVocab(inputRight, currentVocabs_.at(1));
    inputLeftAndRight_ =
        std::array{detail::toView(inputLeft), detail::toView(inputRight)};
    localVocabOfInputLeft_ = currentVocabs_.at(0);
    checkNumColumns();
  }

  // Only set the left input. After this it is only allowed to call
  // `addOptionalRow` and not `addRow` until `setInput` has been called again.
  template <typename L>
  void setOnlyLeftInputForOptionalJoin(const L& inputLeft) {
    flushBeforeInputChange();
    mergeVocab(inputLeft, currentVocabs_.at(0));
    // The right input will be empty, but with the correct number of columns.
    using namespace ad_utility::memory_literals;
    inputLeftAndRight_ = std::array{
        detail::toView(inputLeft),
        IdTableView<0>{
            resultTable_.numColumns() +
                (static_cast<size_t>(!keepJoinColumns_) * numJoinColumns_) -
                detail::toView(inputLeft).numColumns() + numJoinColumns_,
            ad_utility::makeAllocatorWithLimit<Id>(0_B)}};
    localVocabOfInputLeft_ = currentVocabs_.at(0);
  }

  // The next free row in the output will be created from
  // `inputLeft_[rowIndexA]`. The columns from `inputRight_` will all be set to
  // UNDEF
  void addOptionalRow(size_t rowIndexA) {
    AD_EXPENSIVE_CHECK(inputLeftAndRight_.has_value());
    optionalIndexBuffer_.push_back(
        TargetIndexAndRowIndex{nextIndex_, rowIndexA});
    ++nextIndex_;
    if (nextIndex_ >= bufferSize_) {
      flush();
    }
  }

  // Same as calling `addOptionalRow` for each element of `rowIndicesA`, but
  // faster. The rows are added in chunks, each of which ends at the next
  // `flush` or at the last row.
  //
  // NOTE: The buffer grows only once per chunk, and the loop that writes the
  // rows neither checks the capacity nor stores `nextIndex_`. With one call per
  // row, the CPU has to wait for the store of `nextIndex_` from the previous
  // call.
  CPP_template(typename R)(requires sizedRangeOfUnsigned<R>)
  void addOptionalRows(const R& rowIndicesA) {
    AD_EXPENSIVE_CHECK(inputLeftAndRight_.has_value());
    auto rowIndexA = ql::ranges::begin(rowIndicesA);
    size_t remaining = ql::ranges::size(rowIndicesA);
    while (remaining > 0) {
      const size_t firstTarget = nextIndex_;
      const size_t chunkSize = std::min(bufferSize_ - firstTarget, remaining);
      const size_t oldSize = optionalIndexBuffer_.size();
      optionalIndexBuffer_.resize(oldSize + chunkSize);
      auto* out = optionalIndexBuffer_.data() + oldSize;
      for (size_t i = 0; i < chunkSize; ++i, ++rowIndexA) {
        out[i] = TargetIndexAndRowIndex{firstTarget + i,
                                        static_cast<size_t>(*rowIndexA)};
      }
      nextIndex_ = firstTarget + chunkSize;
      remaining -= chunkSize;
      if (nextIndex_ >= bufferSize_) {
        flush();
      }
    }
  }

  // Write the buffered rows, and let the `rowFilter_` (if there is one) append
  // the rows it held back. By calling this, the caller promises that none of
  // the left rows from the previous calls to `addRow(s)` and `addOptionalRow`
  // gets another partner. The appended rows are passed on with the next `flush`
  // or with the result.
  //
  // NOTE: With a `rowFilter_`, this has to be called before a left input from
  // which rows were added is destroyed, see `LeftRowId`.
  void finishPreviousLeftRows() {
    flush();
    if (rowFilter_ == nullptr) {
      return;
    }
    rowFilter_->finishPreviousLeftRows(resultTable_, mergedVocab_);
  }

  // Move the result out after the last write. The function calls
  // `finishPreviousLeftRows()` before doing so, which writes the buffered rows.
  IdTable&& resultTable() && {
    finishPreviousLeftRows();
    return std::move(resultTable_);
  }

  LocalVocab& localVocab() { return mergedVocab_; }

  // Move both the result table and local vocab out as an IdTableVocabPair.
  // This is a convenience method for the common pattern of moving both out.
  auto toIdTableVocabPair() && {
    finishPreviousLeftRows();
    return Result::IdTableVocabPair{std::move(resultTable_),
                                    std::move(mergedVocab_)};
  }

  // Disable copying and moving, it is currently not needed and makes it harder
  // to reason about
  AddCombinedRowToIdTable(const AddCombinedRowToIdTable&) = delete;
  AddCombinedRowToIdTable& operator=(const AddCombinedRowToIdTable&) = delete;
  AddCombinedRowToIdTable(AddCombinedRowToIdTable&&) = delete;
  AddCombinedRowToIdTable& operator=(AddCombinedRowToIdTable&&) = delete;

  // Write the result rows the indices of which have been stored in the buffers
  // since the last call to `flush()`. This function is automatically called by
  // the `addRow` functions if the buffers exceed a certain size, but you also
  // have to call it manually after adding the last row, else the destructor
  // will throw an exception.
  void flush() {
    cancellationHandle_->throwIfCancelled();
    auto& result = resultTable_;
    AD_CORRECTNESS_CHECK(nextIndex_ == indexBuffer_.size() +
                                           optionalIndexBuffer_.size() ||
                         result.numColumns() == 0);
    // Sometimes the left input and right input are not valid anymore, because
    // the `IdTable`s they point to have already been destroyed. This case is
    // okay, as long as there was a manual call to `flush` (after which
    // `nextIndex_ == 0`) before the inputs went out of scope. However, the call
    // to `resultTable()` will still unconditionally flush. The following check
    // makes this behavior defined.
    if (nextIndex_ == 0) {
      return;
    }
    AD_CORRECTNESS_CHECK(inputLeftAndRight_.has_value());
    applyRowFilterBeforeWriting();
    // The rows that the `rowFilter_` has appended stay before the new rows.
    const size_t oldSize = result.size();
    result.resize(oldSize + nextIndex_);

#ifdef QLEVER_USE_SPLIT_LAYOUT
    // With the split layout, the following lambdas operate directly on the
    // payload and datatype arrays, which is considerably faster than
    // materializing single `Id`s. Note: The check for UNDEF can be performed
    // bitwise here, because the undefined `Id` has a unique bit representation.
    using columnBasedIdTable::splitLayout::isUndefinedBits;

    // A lambda that writes the join column with the given `colIdx` to the
    // `nextResultColIdx`-th column of the result.
    // Precondition (from the join): the left and the right value compare
    // equal, or at least one of them is UNDEF. If the left one is UNDEF, take
    // the right one, else the left one. (When both are defined they compare
    // equal, but e.g. for local vocab entries the bit representations may still
    // differ, so we have to consistently pick one side.)
    auto writeJoinColumn = [&result, oldSize, this](size_t colIdx,
                                                    size_t resultColIdx) {
      auto colLeft = inputLeft().getColumn(colIdx);
      auto colRight = inputRight().getColumn(colIdx);
      auto leftPayloads = colLeft.rawPayloads();
      auto leftDatatypes = colLeft.rawDatatypes();
      auto rightPayloads = colRight.rawPayloads();
      auto rightDatatypes = colRight.rawDatatypes();
      // TODO<joka921> Implement prefetching.
      auto resultCol = result.getColumn(resultColIdx);
      auto resultPayloads = resultCol.rawPayloads();
      auto resultDatatypes = resultCol.rawDatatypes();
      size_t numUndef = 0;

      // Write the matching rows.
      for (const auto& [targetIndex, sourceIndices] : indexBuffer_) {
        auto payload = leftPayloads[sourceIndices[0]];
        auto datatype = leftDatatypes[sourceIndices[0]];
        if (isUndefinedBits(payload, datatype)) {
          payload = rightPayloads[sourceIndices[1]];
          datatype = rightDatatypes[sourceIndices[1]];
          numUndef += isUndefinedBits(payload, datatype);
        }
        resultPayloads[oldSize + targetIndex] = payload;
        resultDatatypes[oldSize + targetIndex] = datatype;
      }

      // Write the optional rows. For the right input those are always
      // undefined.
      for (const auto& [targetIndex, sourceIndex] : optionalIndexBuffer_) {
        auto payload = leftPayloads[sourceIndex];
        auto datatype = leftDatatypes[sourceIndex];
        numUndef += isUndefinedBits(payload, datatype);
        resultPayloads[oldSize + targetIndex] = payload;
        resultDatatypes[oldSize + targetIndex] = datatype;
      }
      numUndefinedPerColumn_.at(resultColIdx) += numUndef;
    };

    // A lambda that writes the non-join-column `colIdx` to the
    // `nextResultColIdx`-th column of the result. the bool `isColFromLeft`
    // determines whether the input is taken from the left or the right input.
    auto writeNonJoinColumn = ad_utility::ApplyAsValueIdentity{
        [&result, oldSize, this](auto isColFromLeft, size_t colIdx,
                                 size_t resultColIdx) {
          auto col = isColFromLeft ? inputLeft().getColumn(colIdx)
                                   : inputRight().getColumn(colIdx);
          auto payloads = col.rawPayloads();
          auto datatypes = col.rawDatatypes();
          // TODO<joka921> Implement prefetching.
          auto resultCol = result.getColumn(resultColIdx);
          auto resultPayloads = resultCol.rawPayloads();
          auto resultDatatypes = resultCol.rawDatatypes();
          size_t numUndef = 0;

          // Write the matching rows.
          static constexpr size_t idx = isColFromLeft ? 0 : 1;
          for (const auto& [targetIndex, sourceIndices] : indexBuffer_) {
            auto payload = payloads[sourceIndices[idx]];
            auto datatype = datatypes[sourceIndices[idx]];
            numUndef += isUndefinedBits(payload, datatype);
            resultPayloads[oldSize + targetIndex] = payload;
            resultDatatypes[oldSize + targetIndex] = datatype;
          }

          // Write the optional rows. For the right input those are always
          // undefined.
          const auto undefined = Id::makeUndefined();
          for (const auto& [targetIndex, sourceIndex] : optionalIndexBuffer_) {
            auto payload = undefined.getPayloadBits();
            auto datatype = undefined.getDatatypeBits();
            // Note: `if constexpr` doesn't work here for QCC 8.3 for some
            // reason which has yet to be analyzed.
            if QL_CONSTEXPR (isColFromLeft) {
              payload = payloads[sourceIndex];
              datatype = datatypes[sourceIndex];
            } else {
              (void)sourceIndex;
            }
            numUndef += isUndefinedBits(payload, datatype);
            resultPayloads[oldSize + targetIndex] = payload;
            resultDatatypes[oldSize + targetIndex] = datatype;
          }
          numUndefinedPerColumn_.at(resultColIdx) += numUndef;
        }};
#else
    // Precondition: `a` and `b` compare equal or at least one of them is UNDEF
    // If exactly one of them is UNDEF, return the other one, else return any of
    // them (they are equal anyway).
    auto getJoinValue = [](const ValueId a, const ValueId b) {
      // NOTE: For localVocabIndices we might have different pointers that
      // compare equal because they point to the same word. Therefore we cannot
      // use a simple bitwise operation to handle the "one of them is UNDEF"
      // case as we previously did.
      if (a.isUndefined()) {
        return b;
      }
      return a;
    };

    // A lambda that writes the join column with the given `colIdx` to the
    // `nextResultColIdx`-th column of the result.
    auto writeJoinColumn = [&result, &getJoinValue, oldSize, this](
                               size_t colIdx, size_t resultColIdx) {
      const auto& colLeft = inputLeft().getColumn(colIdx);
      const auto& colRight = inputRight().getColumn(colIdx);
      // TODO<joka921> Implement prefetching.
      decltype(auto) resultCol = result.getColumn(resultColIdx);
      size_t& numUndef = numUndefinedPerColumn_.at(resultColIdx);

      // Write the matching rows.
      for (const auto& [targetIndex, sourceIndices] : indexBuffer_) {
        auto resultId =
            getJoinValue(colLeft[sourceIndices[0]], colRight[sourceIndices[1]]);
        numUndef += static_cast<size_t>(resultId.isUndefined());
        resultCol[oldSize + targetIndex] = resultId;
      }

      // Write the optional rows. For the right input those are always
      // undefined.
      for (const auto& [targetIndex, sourceIndex] : optionalIndexBuffer_) {
        Id id = colLeft[sourceIndex];
        resultCol[oldSize + targetIndex] = id;
        numUndef += static_cast<size_t>(id.isUndefined());
      }
    };

    // A lambda that writes the non-join-column `colIdx` to the
    // `nextResultColIdx`-th column of the result. the bool `isColFromLeft`
    // determines whether the input is taken from the left or the right input.
    // Note: There is quite some code duplication between this lambda and the
    // previous one. I have tried to unify them but this lead to template-heavy
    // code that was very hard to read for humans.
    auto writeNonJoinColumn = ad_utility::ApplyAsValueIdentity{
        [&result, oldSize, this](auto isColFromLeft, size_t colIdx,
                                 size_t resultColIdx) {
          decltype(auto) col = isColFromLeft ? inputLeft().getColumn(colIdx)
                                             : inputRight().getColumn(colIdx);
          // TODO<joka921> Implement prefetching.
          decltype(auto) resultCol = result.getColumn(resultColIdx);
          size_t& numUndef = numUndefinedPerColumn_.at(resultColIdx);

          // Write the matching rows.
          static constexpr size_t idx = isColFromLeft ? 0 : 1;
          for (const auto& [targetIndex, sourceIndices] : indexBuffer_) {
            auto resultId = col[sourceIndices[idx]];
            numUndef += static_cast<size_t>(resultId == Id::makeUndefined());
            resultCol[oldSize + targetIndex] = resultId;
          }

          // Write the optional rows. For the right input those are always
          // undefined.
          for (const auto& [targetIndex, sourceIndex] : optionalIndexBuffer_) {
            // The return type is explicit, because with the split layout
            // `col[sourceIndex]` is a proxy reference, and both returns must
            // have the same type without `if constexpr` (see below).
            Id id = [&col, isColFromLeft, sourceIndex = sourceIndex]() -> Id {
              // Note: `if constexpr` doesn't work here for QCC 8.3 for some
              // reason which has yet to be analyzed.
              if QL_CONSTEXPR (isColFromLeft) {
                return col[sourceIndex];
              } else {
                (void)col;
                (void)sourceIndex;
                return Id::makeUndefined();
              }
            }();
            resultCol[oldSize + targetIndex] = id;
            numUndef += static_cast<size_t>(id.isUndefined());
          }
        }};

#endif

    size_t nextResultColIdx = 0;
    // First write all the join columns.
    for (size_t col = 0; col < numJoinColumns_; col++) {
      if (keepJoinColumns_) {
        writeJoinColumn(col, nextResultColIdx);
        ++nextResultColIdx;
      }
    }

    // Then the remaining columns from the left input.
    for (size_t col = numJoinColumns_; col < inputLeft().numColumns(); ++col) {
      writeNonJoinColumn.template operator()<true>(col, nextResultColIdx);
      ++nextResultColIdx;
    }

    // Then the remaining columns from the right input.
    for (size_t col = numJoinColumns_; col < inputRight().numColumns(); col++) {
      writeNonJoinColumn.template operator()<false>(col, nextResultColIdx);
      ++nextResultColIdx;
    }

    applyRowFilter(oldSize);

    indexBuffer_.clear();
    optionalIndexBuffer_.clear();
    nextIndex_ = 0;
    std::invoke(blockwiseCallback_, result, mergedVocab_);
    // The current `IdTable`s might still be active, so we have to merge the
    // local vocabs again if all other sets were moved-out.
    if (resultTable_.empty()) {
      // Make sure to reset `mergedVocab_` so it is in a valid state again.
      mergedVocab_ = LocalVocab{mergedVocab_.allocator()};
      // Only merge non-null vocabs.
      // Note: On QCC 8.3, the elegant lazy range pipeline gives us trouble, so
      // we use an `absl::InlinedVector<reference_wrapper>` instead, which can
      // be done here as we know that we have at most two local vocabs.
      auto rangeOfNonNullVocabs = [&]() {
#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
        return currentVocabs_ | ql::views::filter(toBool) |
               ql::views::transform(dereference);
#else
        absl::InlinedVector<std::reference_wrapper<const LocalVocab>, 2>
            tmpVocabs;
        for (const auto& el : currentVocabs_) {
          if (el != nullptr) {
            tmpVocabs.push_back(std::cref(*el));
          }
        }
        return tmpVocabs;
#endif
      }();
      mergedVocab_.mergeWith(ql::ranges::ref_view{rangeOfNonNullVocabs});
    }
  }

 private:
  const IdTableView<0>& inputLeft() const {
    return inputLeftAndRight_.value()[0];
  }

  const IdTableView<0>& inputRight() const {
    return inputLeftAndRight_.value()[1];
  }

  void checkNumColumns() const {
    AD_CONTRACT_CHECK(bufferSize_ > 0);
    AD_CONTRACT_CHECK(inputLeft().numColumns() >= numJoinColumns_);
    AD_CONTRACT_CHECK(inputRight().numColumns() >= numJoinColumns_);
    AD_CONTRACT_CHECK(
        resultTable_.numColumns() ==
        inputLeft().numColumns() + inputRight().numColumns() - numJoinColumns_ -
            numJoinColumns_ * static_cast<size_t>(!keepJoinColumns_));
  }

  // The identifier of the current left input, see `LeftRowId`.
  std::uintptr_t leftTableIdentifier() const {
    AD_CORRECTNESS_CHECK(inputLeft().numColumns() > 0);
    // `chunksOf` gives the memory of a column for both layouts of `IdTable`, a
    // column of the split layout has no `data()`.
    return reinterpret_cast<std::uintptr_t>(
        ad_utility::idColumnByteIO::chunksOf(inputLeft().getColumn(0))[0]
            .data());
  }

  // The left row of the first row in the buffers, which must not be empty.
  LeftRowId leftRowOfFirstBufferedRow() const {
    AD_CORRECTNESS_CHECK(nextIndex_ > 0);
    if (!optionalIndexBuffer_.empty() &&
        optionalIndexBuffer_.front().targetIndex_ == 0) {
      return {leftTableIdentifier(), optionalIndexBuffer_.front().rowIndex_};
    }
    AD_CORRECTNESS_CHECK(indexBuffer_.front().targetIndex_ == 0);
    return {leftTableIdentifier(), indexBuffer_.front().rowIndices_[0]};
  }

  // Call `beforeWritingRows` of the `rowFilter_`, if there is one.
  void applyRowFilterBeforeWriting() {
    if (rowFilter_ != nullptr) {
      rowFilter_->beforeWritingRows(resultTable_, leftRowOfFirstBufferedRow());
    }
  }

  // Pass the rows written by the current call to `flush` (which start at
  // `oldSize`) to the `rowFilter_`, if there is one.
  void applyRowFilter(size_t oldSize) {
    if (rowFilter_ == nullptr) {
      return;
    }
    const ColumnIndex firstLeftColumnIdx =
        keepJoinColumns_ ? 0 : numJoinColumns_;
    if (!leftColumnsOfResult_.has_value()) {
      leftColumnsOfResult_ = ::ranges::to<std::vector<ColumnIndex>>(
          ql::views::iota(firstLeftColumnIdx, inputLeft().numColumns()));
    }
    // All left inputs have the same columns.
    AD_CORRECTNESS_CHECK(firstLeftColumnIdx + leftColumnsOfResult_->size() ==
                         inputLeft().numColumns());
    rowFilter_->filterWrittenRows(
        resultTable_, oldSize, indexBuffer_, leftTableIdentifier(),
        inputLeft().asColumnSubsetView(leftColumnsOfResult_.value()),
        inputLeft(), localVocabOfInputLeft_, mergedVocab_);
  }
};
}  // namespace ad_utility

#endif  // QLEVER_SRC_ENGINE_ADDCOMBINEDROWTOTABLE_H
