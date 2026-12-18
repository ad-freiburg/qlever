// Copyright 2021 - 2024, University of Freiburg
// Chair of Algorithms and Data Structures
// Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#include <gmock/gmock.h>

#include "../util/GTestHelpers.h"
#include "index/KeyOrder.h"

using namespace qlever;
using namespace testing;
// _____________________________________________________________________________
TEST(KeyOrder, Constructor) {
  AD_EXPECT_THROW_WITH_MESSAGE(KeyOrder(0, 1, 2, 4), HasSubstr("out of range"));
  AD_EXPECT_THROW_WITH_MESSAGE(KeyOrder(0, 1, 2, 2), HasSubstr("not unique"));
  auto keyOrder = KeyOrder{3, 0, 1, 2};
  EXPECT_THAT(keyOrder.keys(), ElementsAre(3, 0, 1, 2));

  // The constructor from an array performs the same checks.
  AD_EXPECT_THROW_WITH_MESSAGE(KeyOrder(KeyOrder::Array{0, 1, 2, 4}),
                               HasSubstr("out of range"));
  AD_EXPECT_THROW_WITH_MESSAGE(KeyOrder(KeyOrder::Array{0, 1, 1, 2}),
                               HasSubstr("not unique"));
  EXPECT_THAT(KeyOrder(KeyOrder::Array{2, 0, 3, 1}).keys(),
              ElementsAre(2, 0, 3, 1));
}

// _____________________________________________________________________________
TEST(KeyOrder, Permute) {
  KeyOrder keyOrder{2, 3, 1, 0};
  std::array a{0, 1, 2, 3};
  EXPECT_THAT(keyOrder.permuteTuple(a), ElementsAre(2, 3, 1, 0));

  std::array b{0, 1, 2};
  // Not supported, as the permutation doesn't have the graph in the last
  // column.
  EXPECT_ANY_THROW(keyOrder.permuteTriple(b));

  keyOrder = KeyOrder{2, 0, 1, 3};
  EXPECT_THAT(keyOrder.permuteTriple(b), ElementsAre(2, 0, 1));
}

// Test that `inverse` undoes the effect of `permuteTuple`.
TEST(KeyOrder, Inverse) {
  KeyOrder keyOrder{2, 3, 1, 0};
  EXPECT_THAT(keyOrder.inverse().keys(), ElementsAre(3, 2, 0, 1));
  std::array a{10, 11, 12, 13};
  EXPECT_THAT(keyOrder.inverse().permuteTuple(keyOrder.permuteTuple(a)),
              ElementsAreArray(a));
  EXPECT_THAT(keyOrder.permuteTuple(keyOrder.inverse().permuteTuple(a)),
              ElementsAreArray(a));
  // `PSO` is its own inverse, `POS` is not.
  EXPECT_THAT(KeyOrder(1, 0, 2, 3).inverse().keys(), ElementsAre(1, 0, 2, 3));
  EXPECT_THAT(KeyOrder(1, 2, 0, 3).inverse().keys(), ElementsAre(2, 0, 1, 3));
}
