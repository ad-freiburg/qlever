// Copyright 2024 - 2025, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Hannah Bast <bast@cs.uni-freiburg.de>
//          Julian Mundhahs <mundhahj@tf.uni-freiburg.de>
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_GLOBAL_IDTRIPLE_H
#define QLEVER_SRC_GLOBAL_IDTRIPLE_H

#include <array>
#include <ostream>

#include "backports/algorithm.h"
#include "backports/three_way_comparison.h"
#include "engine/idTable/splitLayout/IdColumn.h"
#include "global/Id.h"
#include "index/CompressedRelationMetadata.h"
#include "index/KeyOrder.h"
#include "util/CompilerExtensions.h"
#include "util/Tie.h"

template <size_t N = 0>
struct IdTriple {
  // A triple has four components: subject, predicate, object, and graph.
  //
  // NOTE: This used to be `NumCols = 3` and at that time the `triple` was an
  // appropriate name. Now it should rather be called `quad`.
  static constexpr size_t NumCols = 4;

  // For a triple without payload, we use an empty struct as payload, which
  // does not consume any additional space. That way, we can always iterate
  // over the payload, even if it is empty.
  static constexpr size_t PayloadSize = N;
  using Payload = std::conditional_t<(N > 0), std::array<Id, N>,
                                     ql::ranges::empty_view<Id>>;

#ifdef QLEVER_USE_SPLIT_LAYOUT
  // In the split layout, an `Id` consists of a payload and a datatype byte and
  // is padded to 16 bytes. A triple therefore stores the payloads and the
  // datatypes of its `Id`s in two separate arrays (like a column of an
  // `IdTable` does). It then has 40 instead of 64 bytes, which matters, because
  // all the triples of an update are kept in memory several times (once in a
  // hash set and once per permutation as a `LocatedTriple`).
  struct Ids {
    std::array<Id::PayloadType, NumCols> payloads_;
    std::array<Id::DatatypeType, NumCols> datatypes_;

    explicit Ids(const std::array<Id, NumCols>& ids) {
      for (size_t i = 0; i < NumCols; ++i) {
        payloads_[i] = ids[i].getPayloadBits();
        datatypes_[i] = ids[i].getDatatypeBits();
      }
    }
  };
  static_assert(sizeof(Ids) == 40);
#else
  using Ids = std::array<Id, NumCols>;
#endif

  // The IDs that define the triple plus some optional payload.
  std::tuple<Ids, Payload> data_;

  // Getters for the IDs and the payload. The `Id`s can be accessed and
  // assigned via `ids()[i]` and `ids().at(i)`, and `ids()` can be iterated.
  //
  // NOTE: In the split layout, `ids()` is not a reference to an array of
  // `Id`s, but a view of the two arrays that store them, the elements of which
  // are proxy references (like for a column of an `IdTable`). Code that needs
  // actual `Id`s can use `idsAsArray()` and `transformIds()` below.
#ifdef QLEVER_USE_SPLIT_LAYOUT
  AD_ALWAYS_INLINE columnBasedIdTable::splitLayout::ConstIdColumnRef ids()
      const {
    const auto& ids = std::get<0>(data_);
    return {ids.payloads_.data(), ids.datatypes_.data(), NumCols};
  }
  AD_ALWAYS_INLINE columnBasedIdTable::splitLayout::IdColumnRef ids() {
    auto& ids = std::get<0>(data_);
    return {ids.payloads_.data(), ids.datatypes_.data(), NumCols};
  }
#else
  const auto& ids() const { return std::get<0>(data_); }
  auto& ids() { return std::get<0>(data_); }
#endif

  // Return the four `Id`s as an array. Without the split layout, this is a
  // reference to the stored array.
#ifdef QLEVER_USE_SPLIT_LAYOUT
  std::array<Id, NumCols> idsAsArray() const {
    static_assert(NumCols == 4);
    auto view = ids();
    return {Id{view[0]}, Id{view[1]}, Id{view[2]}, Id{view[3]}};
  }
#else
  const std::array<Id, NumCols>& idsAsArray() const { return ids(); }
#endif

  // Call `function(Id&)` for each of the four `Id`s, and store the possibly
  // modified `Id`s.
  template <typename Function>
  void transformIds(Function&& function) {
    // NOTE: This has to be `auto&&`: without the split layout, `ids()` is a
    // reference to the stored array, which must not be copied.
    auto&& view = ids();
    for (size_t i = 0; i < NumCols; ++i) {
      Id id = view[i];
      function(id);
      view[i] = id;
    }
  }

  const auto& payload() const { return std::get<1>(data_); }
  auto& payload() { return std::get<1>(data_); }

  CPP_template_2(typename = void)(requires(N == 0))
  explicit IdTriple(const std::array<Id, NumCols>& idsIn)
      : data_{Ids{idsIn}, Payload{}} {}

  explicit IdTriple(const std::array<Id, NumCols>& idsIn,
                    const Payload& payload)
      : data_{Ids{idsIn}, payload} {}

  friend std::ostream& operator<<(std::ostream& os, const IdTriple& triple) {
    os << "IdTriple(";
    ql::ranges::copy(triple.idsAsArray(), std::ostream_iterator<Id>(os, ", "));
    if constexpr (N > 0) {
      ql::ranges::copy(triple.payload(), std::ostream_iterator<Id>(os, ", "));
    }
    os << ")";
    return os;
  }

  // Note: The payload is not part of the value representation and therefore not
  // compared.
  ql::strong_ordering compareThreeWay(const IdTriple& other) const {
    // Compare the four `Id`s lexicographically via `ad_utility::tie` (and not
    // via `std::tie`, because only its comparison is always inlined, see
    // `util/Tie.h`).
    //
    // NOTE: Libc++ in our clang build neither has three-way comparisons for
    // `std::array`, nor the `lexicographical_compare_three_way` function.
    static_assert(NumCols == 4);
#ifdef QLEVER_USE_SPLIT_LAYOUT
    // With the split layout, compare the stored payloads and datatypes
    // directly, which is much cheaper than first building the `Id`s. Only
    // `Id`s of a local vocabulary need the general comparison of `Id`s.
    static constexpr auto localVocab =
        static_cast<Id::DatatypeType>(Datatype::LocalVocabIndex);
    const Ids& a = std::get<0>(data_);
    const Ids& b = std::get<0>(other.data_);
    for (size_t i = 0; i < NumCols; ++i) {
      const auto datatypeA = a.datatypes_[i];
      const auto datatypeB = b.datatypes_[i];
      if (datatypeA != localVocab && datatypeB != localVocab) [[likely]] {
        if (datatypeA != datatypeB) {
          return ql::compareThreeWay(datatypeA, datatypeB);
        }
        if (a.payloads_[i] != b.payloads_[i]) {
          return ql::compareThreeWay(a.payloads_[i], b.payloads_[i]);
        }
      } else {
        auto order =
            Id::compareThreeWay(Id::fromBits(datatypeA, a.payloads_[i]),
                                Id::fromBits(datatypeB, b.payloads_[i]));
        if (order != 0) {
          return order;
        }
      }
    }
    return ql::strong_ordering::equal;
#else
    auto tie = [](const auto& ids) {
      return ad_utility::tie(ids[0], ids[1], ids[2], ids[3]);
    };
    return tie(ids()).compareThreeWay(tie(other.ids()));
#endif
  }
  QL_DEFINE_CUSTOM_THREEWAY_OPERATOR_LOCAL(IdTriple)

  bool operator==(const IdTriple& other) const {
    return idsAsArray() == other.idsAsArray();
  }
  bool operator!=(const IdTriple& other) const { return !(*this == other); }

  template <typename H>
  friend H AbslHashValue(H h, const IdTriple& c) {
    return H::combine(std::move(h), c.idsAsArray());
  }

  // Permutes the ID of this triple according to the given permutation given by
  // its keyOrder.
  IdTriple<N> permute(const qlever::KeyOrder& keyOrder) const {
    return IdTriple{keyOrder.permuteTuple(idsAsArray()), payload()};
  }

  CPP_template_2(typename = void)(requires(N == 0))
  CompressedBlockMetadata::PermutedTriple toPermutedTriple() const {
    static_assert(NumCols == 4);
    const auto& array = idsAsArray();
    return {array[0], array[1], array[2], array[3]};
  }
};

// Assert that empty payloads don't make the struct larger
#ifdef QLEVER_USE_SPLIT_LAYOUT
static_assert(sizeof(IdTriple<0>) == 40);
#else
static_assert(sizeof(IdTriple<0>) == IdTriple<0>::NumCols * sizeof(Id));
#endif

#endif  // QLEVER_SRC_GLOBAL_IDTRIPLE_H
