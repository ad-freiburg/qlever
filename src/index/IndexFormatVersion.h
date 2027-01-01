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

#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "util/DateYearDuration.h"
#include "util/Exception.h"
#include "util/json.h"

namespace qlever {
// Return information about the last breaking change in QLever's index
// structure. If the contents in this struct differ between a built index and a
// server executable, then the index has to be rebuilt.
struct IndexFormatVersion {
  // The number of the pull request that changed the index format most recently.
  uint64_t prNumber_;
  // The date of the last breaking change of the index format.
  DateYearOrDuration date_{Date{1900, 1, 1}};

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

// The index format version of an index where each critical setting (see
// `CRITICAL_SETTINGS_KEY` below) has its legacy value. Change it only if the
// binary format of the index changes in a way that cannot be expressed as a
// critical setting, because every index then has to be rebuilt or converted.
//
// NOTE: When you change it, then also assess the `previousIndexFormatVersion`
// below and the index converter that uses it (see
// `index/IndexFormatConverter.h`). That converter handles exactly one change of
// the index format, so it has to be either extended by your change or updated
// to the new pair of versions; else an index of the previous version can no
// longer be converted, but only be rebuilt. The same holds for
// `indexFormatVersionWithLatMajorGeoPoints`: an index in that format is loaded
// without conversion only as long as your change does not affect it.
//
// NOTE: When you change it, then also remove
// `indexFormatVersionWithCriticalSettings` below (see there for the reason).
inline const IndexFormatVersion& indexFormatVersion{
    3470, DateYearOrDuration{Date{2026, 9, 26}}};

// The index format version of an index where at least one critical setting
// (see `CRITICAL_SETTINGS_KEY` below) differs from its legacy value. The format
// is that of `indexFormatVersion` above. The version only differs so that a
// version of QLever from before the critical settings, which would silently
// ignore them, refuses to load such an index.
//
// NOTE: This version says nothing about the binary format of the index. When
// `indexFormatVersion` above changes, remove this version (from
// `isLoadableIndexFormatVersion` and from `indexFormatVersionForConfiguration`
// in particular). Every version of QLever that knows the new format also checks
// the critical settings, so the new `indexFormatVersion` is then written for
// every index. If this version were kept, an index in the old binary format
// would be loaded as if it were in the new one, and vice versa.
inline const IndexFormatVersion& indexFormatVersionWithCriticalSettings{
    4200, DateYearOrDuration{Date{2026, 12, 18}}};

// The index format that directly precedes `indexFormatVersion` above. It
// differs from the current format only in that it always encodes geo points
// in the (now deprecated) `LatMajor` encoding, and that its configuration has
// no entry for the encoding (see `ad_utility::GeoPointEncoding`). The current
// format supports that encoding as well, so an index in this format is loaded
// without any conversion.
inline const IndexFormatVersion& indexFormatVersionWithLatMajorGeoPoints{
    3159, DateYearOrDuration{Date{2026, 9, 1}}};

// The index format that the standalone index converter (see
// `index/IndexFormatConverter.h`) converts from, which is the only place that
// this constant is used. The converter converts an index in this format to the
// format `indexFormatVersionWithLatMajorGeoPoints`, which the current version
// of QLever loads as it is (see above).
inline const IndexFormatVersion& previousIndexFormatVersion{
    1572, DateYearOrDuration{Date{2024, 10, 22}}};

// Return true iff an index in the given format can be loaded by the current
// version of QLever without conversion.
inline bool isLoadableIndexFormatVersion(const IndexFormatVersion& version) {
  return version == indexFormatVersion ||
         version == indexFormatVersionWithCriticalSettings ||
         version == indexFormatVersionWithLatMajorGeoPoints;
}

// The key of the critical settings in the configuration of an index (the file
// `.meta-data.json`). Its value is an object with one entry per setting that a
// version of QLever has to know in order to read the index correctly (for
// example, the sort order of the vocabulary). Each entry has the form
// `"<name>": {"value": ..., "legacy-value": ...}`, where the legacy value is
// the one that describes the behavior of the versions of QLever that do not
// know the setting. Such a version loads the index iff the two are equal (see
// `checkCriticalSettings`). All other entries of the configuration are ignored
// by a version of QLever that does not know them.
//
// NOTE: The legacy value of a setting must never change, and an index without
// an entry for a setting (built before the setting existed) has the legacy
// value.
inline constexpr std::string_view CRITICAL_SETTINGS_KEY = "critical-settings";
inline constexpr std::string_view CRITICAL_SETTING_VALUE_KEY = "value";
inline constexpr std::string_view CRITICAL_SETTING_LEGACY_VALUE_KEY =
    "legacy-value";

// A critical setting that this version of QLever knows: its name, its legacy
// value (see above), and the values that this version can read. The latter
// need not contain the legacy value. Without it, an index from before the
// setting is refused.
struct CriticalSetting {
  std::string_view name_;
  std::string_view legacyValue_;
  ql::span<const std::string_view> supportedValues_;
};

// The layout of the `Id`s that this version of QLever was built with (see
// `USE_SPLIT_LAYOUT` in `global/Id.h`): `folded` for the `ValueId` with 4 bits
// for the datatype and 60 bits for the payload, and `split` for the
// `SplitLayoutId` with a separate byte for the datatype and 64 bits for the
// payload.
//
// NOTE: The permutations of an index store the `Id`s as they are, so they can
// only be read with the layout that they were written with.
#ifdef QLEVER_USE_SPLIT_LAYOUT
inline constexpr std::string_view currentIdLayout = "split";
#else
inline constexpr std::string_view currentIdLayout = "folded";
#endif
inline constexpr std::array<std::string_view, 1> supportedIdLayouts{
    currentIdLayout};

// The critical setting for the layout of the `Id`s of an index (see
// `currentIdLayout` above). An index has the layout of the version of QLever
// that built it, and only a version with the same layout loads it. The setting
// is written in `IndexImpl::writeConfiguration`. There is nothing to read when
// an index is loaded, because only `currentIdLayout` is supported.
inline constexpr CriticalSetting idLayoutCriticalSetting{"id-layout", "folded",
                                                         supportedIdLayouts};

// The critical settings that this version of QLever knows. Add each new
// critical setting here, write it with `setCriticalSetting` when an index is
// built, and read it with `getCriticalSetting` when an index is loaded.
//
// NOTE: Never remove a setting from this list, also when only one of its
// values is still supported. Without the setting, an index with that value
// would be refused because of an unknown setting.
inline constexpr std::array<CriticalSetting, 1> knownCriticalSettings{
    idLayoutCriticalSetting};

// Return `std::nullopt` if this version of QLever can read an index with the
// given `configuration` as far as the critical settings are concerned, and a
// message that describes the first problem otherwise. A setting that is not
// among the `knownSettings` must have its legacy value, and a known setting
// must have one of its supported values and the legacy value that this version
// knows. Throw no exception for any `configuration` (except for allocation
// failures).
std::optional<std::string> checkCriticalSettings(
    const nlohmann::json& configuration,
    ql::span<const CriticalSetting> knownSettings = knownCriticalSettings);

// Return the value of the given `setting` in the `configuration` of an index,
// which is the legacy value if the index has no entry for it. The
// `configuration` must have passed `checkCriticalSettings`.
std::string getCriticalSetting(const nlohmann::json& configuration,
                               const CriticalSetting& setting);

// Set the given `setting` in the `configuration` of an index to `value`, which
// must be one of the supported values.
void setCriticalSetting(nlohmann::json& configuration,
                        const CriticalSetting& setting, std::string_view value);

// Return the index format version to write for an index with the given
// `configuration`. This is `indexFormatVersionWithCriticalSettings` iff at
// least one critical setting differs from its legacy value (or is malformed).
const IndexFormatVersion& indexFormatVersionForConfiguration(
    const nlohmann::json& configuration);
}  // namespace qlever

#endif  // QLEVER_SRC_INDEX_INDEXFORMATVERSION_H
