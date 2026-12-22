// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_COMPAREIDS_H
#define QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_COMPAREIDS_H

#include "backports/three_way_comparison.h"
#include "global/Id.h"

// The three-way comparisons of single `Id`s by which `sortIdTable` (see
// `RowMajorSort.h`) compares the key columns of two rows. A custom one is
// any function object that returns an ordering (like `ql::strong_ordering`)
// for two `Id`s.
namespace ad_utility::rowMajorSort {

// Compare two `Id`s like their `operator<=>`, which is also correct for `Id`s
// of a local vocabulary. This is the default comparison of `sortIdTable`.
//
// NOTE: `Id::compareThreeWay` only leaves its inlined fast path, which
// compares the bits, if one of the `Id`s is a `LocalVocabIndex`.
struct CompareIds {
  auto operator()(const Id& a, const Id& b) const {
    return Id::compareThreeWay(a, b);
  }
};

// Compare two `Id`s by their bits (see `Id::getBits`). This is the order of
// `Id::compareWithoutLocalVocab`, and thus of all the sorts of the index build,
// where there are no `Id`s of a local vocabulary.
struct CompareIdsByBits {
  auto operator()(const Id& a, const Id& b) const {
    return ql::compareThreeWay(a.getBits(), b.getBits());
  }
};

}  // namespace ad_utility::rowMajorSort

#endif  // QLEVER_SRC_ENGINE_IDTABLE_ROWMAJORSORT_COMPAREIDS_H
