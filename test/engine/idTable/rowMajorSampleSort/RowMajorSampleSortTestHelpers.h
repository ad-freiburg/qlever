// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_TEST_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_ROWMAJORSAMPLESORTTESTHELPERS_H
#define QLEVER_TEST_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_ROWMAJORSAMPLESORTTESTHELPERS_H

#include <cstdint>
#include <random>

#include "engine/idTable/IdTable.h"
#include "global/Id.h"
#include "util/AllocatorWithLimit.h"

namespace rowMajorSampleSortTestHelpers {

// Return a random `Id` from a small domain (so that there are many
// duplicates), of one of several datatypes that can be compared bitwise.
inline Id randomId(std::mt19937_64& engine) {
  std::uniform_int_distribution<int64_t> value{0, 20};
  std::uniform_int_distribution<int> datatype{0, 5};
  int64_t v = value(engine);
  switch (datatype(engine)) {
    case 0:
      return Id::makeFromVocabIndex(VocabIndex::make(v));
    case 1:
      return Id::makeFromInt(v - 10);
    case 2:
      return Id::makeFromDouble(static_cast<double>(v) - 10.5);
    case 3:
      return Id::makeFromBlankNodeIndex(BlankNodeIndex::make(v));
    case 4:
      return Id::makeFromBool(v % 2 == 0);
    default:
      return Id::makeUndefined();
  }
}

// Return a table with `numRows` rows and `numColumns` columns of `Id`s from
// the `makeId(engine)` (by default `randomId` above).
template <typename MakeId = decltype(&randomId)>
IdTable randomTable(size_t numRows, size_t numColumns, unsigned seed,
                    MakeId makeId = &randomId) {
  std::mt19937_64 engine{seed};
  IdTable table{numColumns, ad_utility::makeUnlimitedAllocator<Id>()};
  table.resize(numRows);
  for (size_t i = 0; i < numRows; ++i) {
    for (size_t c = 0; c < numColumns; ++c) {
      table(i, c) = makeId(engine);
    }
  }
  return table;
}

}  // namespace rowMajorSampleSortTestHelpers

#endif  // QLEVER_TEST_ENGINE_IDTABLE_ROWMAJORSAMPLESORT_ROWMAJORSAMPLESORTTESTHELPERS_H
