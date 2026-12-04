// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Prashanth Premakumar <prashanthp0703@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_COMPACTTRIPLETERMS_H
#define QLEVER_SRC_INDEX_COMPACTTRIPLETERMS_H

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <boost/iostreams/device/mapped_file.hpp>
#include <cstring>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>

#include "backports/filesystem.h"
#include "global/Id.h"
#include "util/Exception.h"
#include "util/json.h"
#include "util/serializer/FileSerializer.h"
#include "util/serializer/SerializeArrayOrTuple.h"
#include "util/serializer/SerializeVector.h"

// The compact representation of flat RDF 1.2 triple terms in the default
// graph. Each distinct term is one row of three component IDs in a dictionary
// file, sorted by predicate, object, and subject. The term's ID is a
// `TripleTermIndex` with the row's offset. A second file lists the offsets
// sorted by object for lookups with a fixed object and variable predicate.
namespace qlever::compactTerms {

// The index builder setting that enables compact triple terms.
inline constexpr char setting[] = "experimental-compact-triple-terms";

// The key of the number of dictionary rows in the index configuration.
inline constexpr char countKey[] = "experimental-compact-triple-term-count";

// The file suffix of the dictionary.
inline constexpr char suffix[] = ".compact-triple-terms-v1";

// The file suffix of the object order. It is optional, because compact indexes
// that were built before it existed do not have it.
inline constexpr char objectOrderSuffix[] =
    ".compact-triple-terms-by-object-v1";

// Marks the graph column of the scratch row that carries a term's components
// during index building. A graph ID is never a `Bool`.
inline constexpr Id scratchMarker = Id::makeFromBool(true);

// The subject, predicate, and object ID of a triple term, in this order.
using Components = std::array<Id, 3>;

// Return the predicate, object, subject sort key used for term ordinals.
inline auto orderKey(const Components& term) {
  return std::tuple{term[1], term[2], term[0]};
}

// Encode a dictionary row offset as a triple term ID.
inline Id makeId(size_t offset) {
  return Id::makeFromTripleTermIndex(TripleTermIndex::make(offset));
}

// Write the dictionary rows incrementally in the v1 vector format.
using DictionaryWriter = ad_utility::serialization::VectorIncrementalSerializer<
    Components, ad_utility::serialization::FileWriteSerializer>;
// Write the object order incrementally in the v1 vector format.
using ObjectOrderWriter =
    ad_utility::serialization::VectorIncrementalSerializer<
        size_t, ad_utility::serialization::FileWriteSerializer>;

// Map the file at `path`, which must exist and start with a `size_t` row
// count. `name` describes the file in the error messages. The checks precede
// the mapping, because `mapped_file_source` rejects missing and empty files
// with a generic error.
inline boost::iostreams::mapped_file_source mapFileWithCount(
    const std::string& path, std::string_view name) {
  AD_CONTRACT_CHECK(ql::filesystem::exists(path), [&] {
    return absl::StrCat("Compact ", name, " file is missing: ", path);
  });
  AD_CONTRACT_CHECK(ql::filesystem::file_size(path) >= sizeof(size_t), [&] {
    return absl::StrCat("Compact ", name, " header is truncated: ", path);
  });
  return boost::iostreams::mapped_file_source{path};
}

// The v1 FileWriteSerializer format is a native size_t followed by three
// trivially serialized IDs per row. Mapping keeps the bytes file-backed.
// Copy one row at a time to avoid alignment and object-lifetime assumptions.
class MappedDictionary {
 public:
  // Map the dictionary and validate its row count against the index metadata.
  MappedDictionary(const std::string& base, const nlohmann::json& config)
      : file_{mapFileWithCount(base + suffix, "triple-term dictionary")} {
    static_assert(std::is_trivially_copyable_v<Components>);
    static_assert(sizeof(Components) == 3 * sizeof(Id));
    std::memcpy(&size_, file_.data(), sizeof(size_));
    const auto bytes = file_.size() - sizeof(size_);
    AD_CONTRACT_CHECK(bytes % sizeof(Components) == 0 &&
                          size_ == bytes / sizeof(Components) &&
                          size_ == config.at(countKey).get<size_t>(),
                      "Compact triple-term dictionary size mismatch");
  }

  // Read the three component IDs of the given dictionary row.
  Components operator[](size_t offset) const {
    AD_CONTRACT_CHECK(offset < size_);
    Components term;
    std::memcpy(term.data(),
                file_.data() + sizeof(size_) + offset * sizeof(Components),
                sizeof(Components));
    return term;
  }

  // Return the number of distinct triple terms in the dictionary.
  size_t size() const { return size_; }

  // Return the contiguous predicate range, narrowing by object and subject
  // when those components form a prefix of the dictionary order. With only a
  // fixed subject and predicate, the caller filters the predicate range.
  auto matchingOffsets(Id predicate, std::optional<Id> object,
                       std::optional<Id> subject) const {
    auto offsets = std::views::iota(size_t{0}, size_);
    if (object && subject) {
      return std::ranges::equal_range(
          offsets, std::tuple{predicate, *object, *subject}, {},
          [this](size_t offset) { return orderKey((*this)[offset]); });
    }
    if (object) {
      return std::ranges::equal_range(offsets, std::pair{predicate, *object},
                                      {}, [this](size_t offset) {
                                        const auto term = (*this)[offset];
                                        return std::pair{term[1], term[2]};
                                      });
    }
    return std::ranges::equal_range(
        offsets, predicate, {},
        [this](size_t offset) { return (*this)[offset][1]; });
  }

 private:
  // The mapped dictionary file and its number of rows.
  boost::iostreams::mapped_file_source file_;
  size_t size_ = 0;
};

// Secondary order over the existing term ordinals. Sorting equal objects by
// ordinal also gives the scan a sorted join column without an extra sort.
class ObjectOrder {
 public:
  // Map the object order and check that it has one entry per term.
  ObjectOrder(const std::string& base, const MappedDictionary& terms)
      : file_{mapFileWithCount(base + objectOrderSuffix, "object order")},
        terms_{terms} {
    size_t count;
    std::memcpy(&count, file_.data(), sizeof(count));
    const auto bytes = file_.size() - sizeof(count);
    AD_CONTRACT_CHECK(bytes % sizeof(size_t) == 0 &&
                          count == bytes / sizeof(size_t) &&
                          count == terms_.size(),
                      "Compact object order size mismatch");
  }

  // Read the dictionary offset at the given position in object order.
  size_t offset(size_t position) const {
    AD_CONTRACT_CHECK(position < terms_.size());
    size_t ordinal;
    std::memcpy(&ordinal,
                file_.data() + sizeof(size_t) + position * sizeof(size_t),
                sizeof(ordinal));
    AD_CONTRACT_CHECK(ordinal < terms_.size());
    return ordinal;
  }

  // Return the contiguous positions for terms with the given object.
  auto matchingPositions(Id object) const {
    return std::ranges::equal_range(
        std::views::iota(size_t{0}, terms_.size()), object, {},
        [this](size_t position) { return terms_[offset(position)][2]; });
  }

 private:
  // The mapped object order file. `terms_` must outlive this object.
  boost::iostreams::mapped_file_source file_;
  const MappedDictionary& terms_;
};
}  // namespace qlever::compactTerms

#endif  // QLEVER_SRC_INDEX_COMPACTTRIPLETERMS_H
