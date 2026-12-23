// Copyright 2024, University of Freiburg
//  Chair of Algorithms and Data Structures.
//  Authors:
//    2024 Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#include <gmock/gmock-matchers.h>
#include <gtest/gtest.h>

#include "./util/GTestHelpers.h"
#include "./util/IdTestHelpers.h"
#include "global/IdTriple.h"
#include "util/HashSet.h"

using namespace ad_utility::testing;

TEST(IdTripleTest, constructors) {
  const std::array<Id, 4> ids{Id::makeFromInt(42), VocabId(10),
                              Id::makeFromBool(false), VocabId(123)};
  const std::array<Id, 2> payload{Id::makeFromDouble(3.14),
                                  Id::makeFromBool(true)};

  {
    auto idTriple = IdTriple(ids);
    EXPECT_THAT(idTriple.idsAsArray(), testing::ElementsAreArray(ids));
  }

  {
    auto idTriple = IdTriple<2>(ids, payload);
    EXPECT_THAT(idTriple.idsAsArray(), testing::ElementsAreArray(ids));
    EXPECT_THAT(idTriple.payload(), ::testing::ElementsAreArray(payload));
  }
}

// TODO<joka921> Also add tests for the permuting of graph permutations.
TEST(IdTripleTest, permute) {
  auto V = VocabId;
  std::array<Id, 4> ids{V(0), V(1), V(2), V(3)};
  // Without a payload
  {
    IdTriple<0> idTriple{ids};
    EXPECT_THAT(idTriple.permute({1, 0, 2, 3}),
                testing::Eq(IdTriple{std::array<Id, 4>{
                    VocabId(1), VocabId(0), VocabId(2), VocabId(3)}}));
  }

  // With a payload
  {
    IdTriple<2> idTriple(ids, {IntId(10), IntId(5)});
    EXPECT_THAT(idTriple.permute({1, 0, 2, 3}),
                testing::Eq(IdTriple<2>(
                    {VocabId(1), VocabId(0), VocabId(2), VocabId(3)},
                    {IntId(10), IntId(5)})));
  }
}

TEST(IdTripleTest, toPermutedTriple) {
  {
    IdTriple<0> idTriple({VocabId(0), VocabId(10), VocabId(5), VocabId(42)});
    EXPECT_THAT(idTriple.toPermutedTriple(),
                testing::Eq(CompressedBlockMetadata::PermutedTriple{
                    VocabId(0), VocabId(10), VocabId(5), VocabId(42)}));
  }
}

// Test the access to the `Id`s of a triple via `ids()`, `idsAsArray()`, and
// `transformIds()`.
TEST(IdTripleTest, accessToIds) {
  using ad_utility::testing::IntId;
  using ad_utility::testing::VocabId;
  const std::array<Id, 4> ids{VocabId(0), IntId(10), VocabId(5), VocabId(42)};
  IdTriple<0> triple{ids};
  const IdTriple<0>& constTriple = triple;
  EXPECT_EQ(constTriple.idsAsArray(), ids);
  EXPECT_EQ(ql::ranges::size(constTriple.ids()), 4u);
  for (size_t i = 0; i < ids.size(); ++i) {
    EXPECT_EQ(Id{constTriple.ids()[i]}, ids[i]);
    EXPECT_EQ(Id{constTriple.ids().at(i)}, ids[i]);
  }

  // A single `Id` can be assigned.
  triple.ids()[1] = VocabId(7);
  triple.ids().at(3) = IntId(-3);
  EXPECT_EQ(triple.idsAsArray(),
            (std::array<Id, 4>{VocabId(0), VocabId(7), VocabId(5), IntId(-3)}));

  // `transformIds` sees all the `Id`s in order and stores the changed ones.
  std::vector<Id> seen;
  triple.transformIds([&seen](Id& id) {
    seen.push_back(id);
    if (id.getDatatype() == Datatype::VocabIndex) {
      id = IntId(static_cast<int64_t>(id.getVocabIndex().get()));
    }
  });
  EXPECT_THAT(seen, ::testing::ElementsAre(VocabId(0), VocabId(7), VocabId(5),
                                           IntId(-3)));
  EXPECT_EQ(triple.idsAsArray(),
            (std::array<Id, 4>{IntId(0), IntId(7), IntId(5), IntId(-3)}));

  // Triples are compared, tested for equality, and hashed by their `Id`s.
  IdTriple<0> smaller{{IntId(0), IntId(7), IntId(4), IntId(100)}};
  EXPECT_LT(smaller, triple);
  EXPECT_NE(smaller, triple);
  EXPECT_EQ(triple, (IdTriple<0>{triple.idsAsArray()}));
  ad_utility::HashSet<IdTriple<0>> set{triple, smaller, triple};
  EXPECT_EQ(set.size(), 2u);
#ifdef QLEVER_USE_SPLIT_LAYOUT
  // With the split layout, the payloads and the datatypes are stored
  // separately, which is smaller than four padded `Id`s.
  static_assert(sizeof(IdTriple<0>) < 4 * sizeof(Id));
#endif
}
