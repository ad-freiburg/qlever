// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_SPLITLAYOUT_IDCOLUMNALGORITHMS_H
#define QLEVER_SRC_ENGINE_IDTABLE_SPLITLAYOUT_IDCOLUMNALGORITHMS_H

// This header is only meaningful with `USE_SPLIT_LAYOUT`, all its users include
// it inside of `#ifdef QLEVER_USE_SPLIT_LAYOUT`.
#ifdef QLEVER_USE_SPLIT_LAYOUT

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "backports/concepts.h"
#include "backports/span.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/splitLayout/IdColumn.h"
#include "global/Id.h"
#include "util/Exception.h"

// This file contains algorithms that exploit the split storage layout of the
// `Id` columns (see `IdColumn.h`): because the datatype bytes and the payload
// words are stored in separate contiguous arrays, algorithms on sorted
// columns can first cheaply partition the input into runs of equal datatypes
// and then work on the plain 64-bit payloads only. This makes the hot loops as
// fast as with the packed 64-bit `ValueId` (or faster, because the datatype
// handling is amortized per run instead of per element).
//
// IMPORTANT: Two `Id`s compare like their bits (datatype-major), unless one of
// them is of type `LocalVocabIndex` (see `IdBase::compareThreeWay`). All
// algorithms in this file therefore either handle these `Id`s separately with
// the semantic `Id` comparison, or detect them and report it, so that the
// caller can fall back to the generic implementation.
namespace columnBasedIdTable::splitLayout {

using PayloadType = Id::PayloadType;
using DatatypeType = Id::DatatypeType;

// The datatype byte of an `Id` of type `LocalVocabIndex`.
inline constexpr DatatypeType localVocabDatatype =
    static_cast<DatatypeType>(Datatype::LocalVocabIndex);

// Return true iff the `bits` are the bits of the undefined `Id`. The undefined
// `Id` has a unique bit representation, so the bitwise check is exact.
static_assert(static_cast<DatatypeType>(Datatype::Undefined) == 0);
inline bool isUndefinedBits(PayloadType payload, DatatypeType datatype) {
  return (datatype == 0) & (payload == 0);
}

// Return true iff the `datatypes` contain the datatype byte of an `Id` of type
// `LocalVocabIndex`.
inline bool containsLocalVocabDatatype(ql::span<const DatatypeType> datatypes) {
  static_assert(sizeof(DatatypeType) == 1);
  return !datatypes.empty() && std::memchr(datatypes.data(), localVocabDatatype,
                                           datatypes.size()) != nullptr;
}

// Return the semantic three-way comparison of the two `Id`s given by their
// datatype bytes and payload words, as `-1`, `0`, or `1`.
inline int compareIdBits(DatatypeType datatypeA, PayloadType payloadA,
                         DatatypeType datatypeB, PayloadType payloadB) {
  if (datatypeA != localVocabDatatype && datatypeB != localVocabDatatype)
      [[likely]] {
    if (datatypeA != datatypeB) {
      return datatypeA < datatypeB ? -1 : 1;
    }
    return payloadA < payloadB ? -1 : (payloadA == payloadB ? 0 : 1);
  }
  auto comparison = Id::fromBits(datatypeA, payloadA)
                        .compareThreeWay(Id::fromBits(datatypeB, payloadB));
  return comparison < 0 ? -1 : (comparison == 0 ? 0 : 1);
}

// Return true iff the two `Id`s given by their datatype bytes and payload words
// are equal. The check is bitwise, unless one of the `Id`s is of type
// `LocalVocabIndex`.
inline bool equalIdBits(DatatypeType datatypeA, PayloadType payloadA,
                        DatatypeType datatypeB, PayloadType payloadB) {
  if (payloadA == payloadB && datatypeA == datatypeB) {
    return true;
  }
  if (datatypeA != localVocabDatatype && datatypeB != localVocabDatatype) {
    return false;
  }
  return Id::fromBits(datatypeA, payloadA) == Id::fromBits(datatypeB, payloadB);
}

// Perform a merge/zipper join of two sorted columns without UNDEF values. Call
// `addRow(leftIndex, rightIndex)` for single matching pairs and
// `addRows(leftBegin, leftEnd, rightBegin, rightEnd)` for the Cartesian product
// of groups of equal elements, in the same order as the generic zipper join.
// Call `notFoundAction(leftIndex)` for all elements of the left column without
// a matching element in the right column (pass `ad_utility::noop` unless this
// is an OPTIONAL join, a MINUS, or an EXISTS).
//
// The algorithm compares the datatype bytes and payload words of the split
// column storage directly and thus avoids materializing `Id`s in the hot loop.
// IDs of type `LocalVocabIndex` (which do not compare bitwise, but by their
// position in the vocabulary) are handled gracefully: the columns are
// processed in maximal chunks that contain no `LocalVocabIndex` IDs (these
// chunks are joined by the fast bitwise loop), and only the elements at and
// around the `LocalVocabIndex` positions are compared with the semantic `Id`
// comparison.
CPP_template(typename AddRow, typename AddRows, typename NotFoundAction,
             typename CancelCallback)(
    requires ql::concepts::invocable<AddRow, size_t, size_t> CPP_and
        ql::concepts::invocable<AddRows, size_t, size_t, size_t, size_t>
            CPP_and ql::concepts::invocable<NotFoundAction, size_t>
                CPP_and ql::concepts::invocable<CancelCallback>)
void zipperJoinIdColumns(ConstIdColumnRef left, ConstIdColumnRef right,
                         AddRow addRow, AddRows addRows,
                         NotFoundAction notFoundAction,
                         CancelCallback cancelCallback) {
  const auto typesLeft = left.rawDatatypes();
  const auto typesRight = right.rawDatatypes();
  const auto payloadsLeft = left.rawPayloads();
  const auto payloadsRight = right.rawPayloads();
  const size_t numLeft = left.size();
  const size_t numRight = right.size();

  // Return the position of the next ID of type `LocalVocabIndex` at or after
  // the position `from` (or the size of the column if there is none).
  auto nextLocalVocab = [](ql::span<const DatatypeType> types, size_t from) {
    const void* pointer = std::memchr(types.data() + from, localVocabDatatype,
                                      types.size() - from);
    return pointer == nullptr
               ? types.size()
               : static_cast<size_t>(static_cast<const DatatypeType*>(pointer) -
                                     types.data());
  };

  // Return the end of the group of elements that compare equal to the element
  // at position `group`. The group is first extended bitwise; if the group then
  // borders an ID of type `LocalVocabIndex` (or starts with one), it is
  // extended further using the semantic `Id` comparison (groups of equivalent
  // elements can contain interleaved `LocalVocabIndex` and `VocabIndex` IDs
  // with different bit representations).
  auto groupEnd = [](ql::span<const DatatypeType> types,
                     ql::span<const PayloadType> payloads, size_t numRows,
                     size_t group) {
    size_t end = group + 1;
    while (end < numRows && types[end] == types[group] &&
           payloads[end] == payloads[group]) {
      ++end;
    }
    if (end < numRows && (types[end] == localVocabDatatype ||
                          types[group] == localVocabDatatype)) {
      Id representative = Id::fromBits(types[group], payloads[group]);
      while (end < numRows &&
             representative == Id::fromBits(types[end], payloads[end])) {
        ++end;
      }
    }
    return end;
  };

  // Return the end of the run of equal datatype bytes that starts at `begin`
  // (bounded by `end`).
  auto typeRunEnd = [](ql::span<const DatatypeType> types, size_t begin,
                       size_t end) {
    DatatypeType type = types[begin];
    size_t position = begin + 1;
    while (position < end && types[position] == type) {
      ++position;
    }
    return position;
  };

  size_t l = 0;
  size_t r = 0;
  // Cached positions of the next `LocalVocabIndex` IDs. They are recomputed
  // lazily, so that the total cost of all the `memchr` calls stays linear.
  size_t nextLocalVocabLeft = nextLocalVocab(typesLeft, 0);
  size_t nextLocalVocabRight = nextLocalVocab(typesRight, 0);
  size_t stepsUntilCancelCheck = 0;

  while (l < numLeft && r < numRight) {
    if (nextLocalVocabLeft < l) {
      nextLocalVocabLeft = nextLocalVocab(typesLeft, l);
    }
    if (nextLocalVocabRight < r) {
      nextLocalVocabRight = nextLocalVocab(typesRight, r);
    }

    // Phase 1: Bitwise merging of the chunks before the next `LocalVocabIndex`
    // IDs. The chunks are further subdivided into runs of equal datatypes:
    // runs of a datatype that only appears on one side are skipped wholesale,
    // and runs of equal datatypes are joined with a payload-only merge loop (a
    // single 64-bit comparison per step).
    bool groupTouchesChunkEnd = false;
    while (l < nextLocalVocabLeft && r < nextLocalVocabRight &&
           !groupTouchesChunkEnd) {
      DatatypeType typeLeft = typesLeft[l];
      DatatypeType typeRight = typesRight[r];
      if (typeLeft != typeRight) {
        // The datatype-major ID order guarantees that the smaller type run has
        // no matches on the other side, so it can be skipped completely.
        if (typeLeft < typeRight) {
          size_t runEnd = typeRunEnd(typesLeft, l, nextLocalVocabLeft);
          for (; l < runEnd; ++l) {
            notFoundAction(l);
          }
        } else {
          r = typeRunEnd(typesRight, r, nextLocalVocabRight);
        }
        continue;
      }
      // Both current elements have the same datatype: merge the two type runs
      // on the payloads only.
      const size_t runEndLeft = typeRunEnd(typesLeft, l, nextLocalVocabLeft);
      const size_t runEndRight = typeRunEnd(typesRight, r, nextLocalVocabRight);
      while (l < runEndLeft && r < runEndRight) {
        if (++stepsUntilCancelCheck >= (size_t{1} << 20)) {
          stepsUntilCancelCheck = 0;
          cancelCallback();
        }
        PayloadType payloadLeft = payloadsLeft[l];
        PayloadType payloadRight = payloadsRight[r];
        if (payloadLeft < payloadRight) {
          notFoundAction(l);
          ++l;
        } else if (payloadRight < payloadLeft) {
          ++r;
        } else {
          // Find the ranges of equal payloads on both sides. Note: The scans
          // stop at the run ends, which is correct because the elements there
          // differ in their datatype byte.
          size_t endLeft = l + 1;
          while (endLeft < runEndLeft && payloadsLeft[endLeft] == payloadLeft) {
            ++endLeft;
          }
          size_t endRight = r + 1;
          while (endRight < runEndRight &&
                 payloadsRight[endRight] == payloadRight) {
            ++endRight;
          }
          // If a group extends up to a following `LocalVocabIndex` ID, the
          // group might semantically continue there, so it must be handled by
          // the semantic phase below.
          if ((endLeft == nextLocalVocabLeft && endLeft < numLeft) ||
              (endRight == nextLocalVocabRight && endRight < numRight)) {
            groupTouchesChunkEnd = true;
            break;
          }
          if (endLeft == l + 1 && endRight == r + 1) {
            addRow(l, r);
          } else {
            addRows(l, endLeft, r, endRight);
          }
          l = endLeft;
          r = endRight;
        }
      }
    }
    if (l >= numLeft || r >= numRight) {
      break;
    }

    // Phase 2: Semantic merging. Compare the current elements as `Id`s (this
    // correctly handles IDs of type `LocalVocabIndex`) and process single
    // elements or whole groups of equivalent elements. Keep going as long as
    // one of the current elements is of type `LocalVocabIndex` (this processes
    // contiguous regions of `LocalVocabIndex` IDs in one tight loop).
    do {
      cancelCallback();
      Id idLeft = Id::fromBits(typesLeft[l], payloadsLeft[l]);
      Id idRight = Id::fromBits(typesRight[r], payloadsRight[r]);
      auto comparison = idLeft.compareThreeWay(idRight);
      if (comparison < 0) {
        notFoundAction(l);
        ++l;
      } else if (comparison > 0) {
        ++r;
      } else {
        size_t endLeft = groupEnd(typesLeft, payloadsLeft, numLeft, l);
        size_t endRight = groupEnd(typesRight, payloadsRight, numRight, r);
        if (endLeft == l + 1 && endRight == r + 1) {
          addRow(l, r);
        } else {
          addRows(l, endLeft, r, endRight);
        }
        l = endLeft;
        r = endRight;
      }
    } while (l < numLeft && r < numRight &&
             (typesLeft[l] == localVocabDatatype ||
              typesRight[r] == localVocabDatatype));
  }
  // Report the unmatched trailing elements of the left column (relevant for
  // OPTIONAL joins, MINUS, and EXISTS).
  for (; l < numLeft; ++l) {
    notFoundAction(l);
  }
}

// Apply the permutation given by the `entries` to the `column` in place (the
// new element `i` is the old element `entries[i].index_`), using the scratch
// buffers `scratchPayloads` and `scratchTypes`, which are resized to the size
// of the column. The `Entry` type is a template parameter, so that the entries
// of the sorts below can be used directly.
template <typename Entry, typename PayloadVector, typename DatatypeVector>
void applyPermutationToColumn(IdColumnRef column, ql::span<const Entry> entries,
                              PayloadVector& scratchPayloads,
                              DatatypeVector& scratchTypes) {
  const size_t numRows = column.size();
  AD_CORRECTNESS_CHECK(entries.size() == numRows);
  scratchPayloads.resize(numRows);
  scratchTypes.resize(numRows);
  auto payloads = column.rawPayloads();
  auto types = column.rawDatatypes();
  for (size_t i = 0; i < numRows; ++i) {
    scratchPayloads[i] = payloads[entries[i].index_];
    scratchTypes[i] = types[entries[i].index_];
  }
  std::copy(scratchPayloads.begin(), scratchPayloads.end(), payloads.begin());
  std::copy(scratchTypes.begin(), scratchTypes.end(), types.begin());
}

// The entries of the permutation for `trySortBySingleKeyColumn` below.
struct PayloadAndIndex {
  PayloadType payload_;
  size_t index_;
};

// Try to sort the `table` by the single column with index `keyColumn`. On
// success return `true`. Return `false` without modifying the table if the key
// column contains IDs of type `LocalVocabIndex` (see above); the caller then
// has to use the generic sort.
//
// The sort works as follows:
// 1. Partition the (payload, rowIndex) pairs of the key column by their
//    datatype using a counting sort on the datatype bytes.
// 2. Sort each datatype partition by the plain payload words (which is exactly
//    the `Id` order within a partition). The partitions are sorted via
//    `sortPartition(ql::span<PayloadAndIndex>, comparator)`, which allows the
//    caller to choose the sort algorithm (and its parallelism and
//    cancellation).
// 3. Apply the resulting permutation to all columns of the table, one column at
//    a time (gather into a scratch buffer, then copy back). This avoids the
//    expensive row-wise swaps of the comparison sort, which have to touch all
//    payload and datatype arrays of the table for every swap.
//
// `checkCancellation` is called between the columns in step 3. The temporary
// memory is allocated with the allocator of the `table`.
template <typename Table, typename SortPartition, typename CheckCancellation>
bool trySortBySingleKeyColumn(Table& table, ColumnIndex keyColumn,
                              SortPartition sortPartition,
                              CheckCancellation checkCancellation) {
  const size_t numRows = table.numRows();
  if (numRows <= 1) {
    return true;
  }
  auto key = std::as_const(table).getColumn(keyColumn);
  auto keyTypes = key.rawDatatypes();
  auto keyPayloads = key.rawPayloads();
  if (containsLocalVocabDatatype(keyTypes)) {
    return false;
  }

  // Step 1: Counting sort of the (payload, rowIndex) pairs by datatype.
  constexpr size_t numTypes =
      size_t{std::numeric_limits<DatatypeType>::max()} + 1;
  std::array<size_t, numTypes> counts{};
  for (DatatypeType type : keyTypes) {
    ++counts[type];
  }
  std::array<size_t, numTypes + 1> offsets{};
  for (size_t t = 0; t < numTypes; ++t) {
    offsets[t + 1] = offsets[t] + counts[t];
  }
  // All the temporary memory is allocated via the (rebound) allocator of the
  // `table`, so that it counts towards its memory limit.
  auto allocator = table.getAllocator();
  auto vectorWithAllocator = [&allocator](auto value) {
    using T = decltype(value);
    using Allocator = typename std::allocator_traits<
        decltype(allocator)>::template rebind_alloc<T>;
    return std::vector<T, Allocator>(Allocator{allocator});
  };
  auto permutation = vectorWithAllocator(PayloadAndIndex{});
  permutation.resize(numRows);
  {
    std::array<size_t, numTypes> positions{};
    std::copy(offsets.begin(), offsets.end() - 1, positions.begin());
    for (size_t i = 0; i < numRows; ++i) {
      permutation[positions[keyTypes[i]]++] = {keyPayloads[i], i};
    }
  }

  // Step 2: Sort each datatype partition by the payload.
  auto comparator = [](const PayloadAndIndex& a, const PayloadAndIndex& b) {
    return a.payload_ < b.payload_;
  };
  for (size_t t = 0; t < numTypes; ++t) {
    if (counts[t] > 1) {
      sortPartition(
          ql::span<PayloadAndIndex>{permutation.data() + offsets[t], counts[t]},
          comparator);
    }
  }

  // Step 3: Apply the permutation to all columns, one column at a time.
  auto scratchPayloads = vectorWithAllocator(PayloadType{});
  auto scratchTypes = vectorWithAllocator(DatatypeType{});
  for (size_t c = 0; c < table.numColumns(); ++c) {
    checkCancellation();
    applyPermutationToColumn(IdColumnRef{table.getColumn(c)},
                             ql::span<const PayloadAndIndex>{permutation},
                             scratchPayloads, scratchTypes);
  }
  return true;
}

}  // namespace columnBasedIdTable::splitLayout

#endif  // QLEVER_USE_SPLIT_LAYOUT

#endif  // QLEVER_SRC_ENGINE_IDTABLE_SPLITLAYOUT_IDCOLUMNALGORITHMS_H
