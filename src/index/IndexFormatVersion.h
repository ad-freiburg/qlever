//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_INDEX_INDEXFORMATVERSION_H
#define QLEVER_SRC_INDEX_INDEXFORMATVERSION_H

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "backports/three_way_comparison.h"
#include "util/DateYearDuration.h"
#include "util/json.h"

namespace qlever {
// Return information about the last breaking change in QLever's index
// structure. If the contents in this struct differ between a built index and a
// server executable, then the index has to be rebuilt.
struct IndexFormatVersion {
  // The number of the pull request that changed the index format most recently
  // in the lower 32 bits, and the flags of the binary that built the index in
  // the upper 32 bits (see `indexFormatFlags` below).
  uint64_t prNumber_;
  // The date of the last breaking change of the index format.
  DateYearOrDuration date_{Date{1900, 1, 1}};

  // Return the pull request number without the flags, for messages.
  uint64_t prNumberWithoutFlags() const { return prNumber_ & 0xFFFF'FFFF; }

  // Conversion To JSON.
  friend void to_json(nlohmann::json& j, const IndexFormatVersion& version) {
    j["date"] = version.date_.toStringAndType().first;
    j["pull-request-number"] = version.prNumber_;
  }

  // Conversion from JSON.
  friend void from_json(const nlohmann::json& j, IndexFormatVersion& version) {
    version.prNumber_ = static_cast<uint64_t>(j["pull-request-number"]);
    version.date_ = DateYearOrDuration::parseXsdDate(std::string{j["date"]});
  }

  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR_LOCAL(IndexFormatVersion, prNumber_,
                                              date_)
};

// The flags in the upper 32 bits of `IndexFormatVersion::prNumber_`, one for
// each option of the binary that changes the bytes of the index. A set flag
// makes the number larger, so an index and a binary that differ in a flag never
// have the same version, and the binary refuses to load the index.
//
// `USE_SPLIT_LAYOUT`: the `Id`s of the index have the split layout (see
// `global/Id.h`).
inline constexpr uint64_t splitLayoutIndexFormatFlag = uint64_t{1} << 32;

// Every flag above with the name of its option, for the error message when an
// index and a binary differ in their flags.
struct IndexFormatFlag {
  uint64_t flag_;
  std::string_view name_;
};
inline constexpr std::array<IndexFormatFlag, 1> allIndexFormatFlags{
    {{splitLayoutIndexFormatFlag, "USE_SPLIT_LAYOUT"}}};

// The flags of this binary, which are part of all the versions below: no flag,
// plus the flag of every option that this binary was built with.
inline constexpr uint64_t indexFormatFlags = [] {
  uint64_t flags = 0;
#ifdef QLEVER_USE_SPLIT_LAYOUT
  flags |= splitLayoutIndexFormatFlag;
#endif
  return flags;
}();

// Return the flags in the upper 32 bits of `prNumber` as `NAME = 0` or
// `NAME = 1`, separated by commas. Flags that this binary doesn't know (from a
// newer binary) are given as `unknown flags = 0x...`.
std::string indexFormatFlagsToString(uint64_t prNumber);

// Return an error message if the index was built with other flags (the upper 32
// bits of `prNumber_`) than this binary (see `indexFormatFlags` above).
std::optional<std::string> checkIndexFormatFlags(
    const IndexFormatVersion& version);

// The actual index version. Change it once the binary format of the index
// changes.
//
// NOTE: When you change it, then also assess the `previousIndexFormatVersion`
// below and the index converter that uses it (see
// `index/IndexFormatConverter.h`). That converter handles exactly one change of
// the index format, so it has to be either extended by your change or updated
// to the new pair of versions; else an index of the previous version can no
// longer be converted, but only be rebuilt. The same holds for
// `indexFormatVersionWithLatMajorGeoPoints`: an index in that format is loaded
// without conversion only as long as your change does not affect it.
inline const IndexFormatVersion& indexFormatVersion{
    3470 | indexFormatFlags, DateYearOrDuration{Date{2026, 9, 26}}};

// The index format that directly precedes `indexFormatVersion` above. It
// differs from the current format only in that it always encodes geo points
// in the (now deprecated) `LatMajor` encoding, and that its configuration has
// no entry for the encoding (see `ad_utility::GeoPointEncoding`). The current
// format supports that encoding as well, so an index in this format is loaded
// without any conversion.
inline const IndexFormatVersion& indexFormatVersionWithLatMajorGeoPoints{
    3159 | indexFormatFlags, DateYearOrDuration{Date{2026, 9, 1}}};

// The index format that the standalone index converter (see
// `index/IndexFormatConverter.h`) converts from, which is the only place that
// this constant is used. The converter converts an index in this format to the
// format `indexFormatVersionWithLatMajorGeoPoints`, which the current version
// of QLever loads as it is (see above).
inline const IndexFormatVersion& previousIndexFormatVersion{
    1572 | indexFormatFlags, DateYearOrDuration{Date{2024, 10, 22}}};

// Return true iff an index in the given format can be loaded by the current
// version of QLever without conversion.
inline bool isLoadableIndexFormatVersion(const IndexFormatVersion& version) {
  return version == indexFormatVersion ||
         version == indexFormatVersionWithLatMajorGeoPoints;
}
}  // namespace qlever

#endif  // QLEVER_SRC_INDEX_INDEXFORMATVERSION_H
