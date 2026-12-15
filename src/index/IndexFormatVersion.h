//  Copyright 2023, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#ifndef QLEVER_SRC_INDEX_INDEXFORMATVERSION_H
#define QLEVER_SRC_INDEX_INDEXFORMATVERSION_H

#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "backports/span.h"
#include "backports/three_way_comparison.h"
#include "util/Algorithm.h"
#include "util/DateYearDuration.h"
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

// The index format version of an index without critical settings (see
// `CRITICAL_SETTINGS_KEY` below). Change it only if the binary format of the
// index changes in a way that cannot be expressed as a critical setting,
// because every index then has to be rebuilt or converted.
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
    3470, DateYearOrDuration{Date{2026, 9, 26}}};

// The index format version of an index with at least one critical setting
// (see `CRITICAL_SETTINGS_KEY` below). The format is that of
// `indexFormatVersion` above. The version only differs so that a version of
// QLever from before the critical settings, which would silently ignore them,
// refuses to load such an index.
inline const IndexFormatVersion& indexFormatVersionWithCriticalSettings{
    4200, DateYearOrDuration{Date{2026, 12, 15}}};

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
// example, a different sort order of the vocabulary). A version of QLever that
// does not know one of the settings refuses to load the index (see
// `checkCriticalSettings`). All other entries of the configuration are ignored
// by a version of QLever that does not know them.
//
// NOTE: Write a critical setting only if its value differs from the behavior
// of the versions of QLever that do not know it, and let a missing entry stand
// for that behavior. Then an index without the setting can still be loaded by
// those versions, and they refuse exactly the indexes that they would read
// wrongly.
inline constexpr std::string_view CRITICAL_SETTINGS_KEY = "critical-settings";

// The names of the critical settings that this version of QLever knows. Add
// the name of each new critical setting here.
inline constexpr std::array<std::string_view, 0> knownCriticalSettings{};

// Return `std::nullopt` if all critical settings in the `configuration` of an
// index are among the `knownSettings`, and a message that names the first
// unknown setting otherwise. Throw no exception for any `configuration`
// (except for allocation failures).
inline std::optional<std::string> checkCriticalSettings(
    const nlohmann::json& configuration,
    ql::span<const std::string_view> knownSettings = knownCriticalSettings) {
  // NOTE: `find` returns `end()` if `configuration` is not an object.
  auto settingsIt = configuration.find(CRITICAL_SETTINGS_KEY);
  if (settingsIt == configuration.end()) {
    return std::nullopt;
  }
  if (!settingsIt->is_object()) {
    return absl::StrCat("The entry \"", CRITICAL_SETTINGS_KEY,
                        "\" in the configuration of the index is malformed: ",
                        settingsIt->dump(), ". Please rebuild your index.");
  }
  for (const auto& [setting, value] : settingsIt->items()) {
    if (!ad_utility::contains(knownSettings, setting)) {
      return absl::StrCat(
          "The index was built with the setting \"", setting,
          "\": ", value.dump(), " (see the entry \"", CRITICAL_SETTINGS_KEY,
          "\" in the configuration of the index), which this version of "
          "QLever does not know. Please use a newer version of QLever, or "
          "rebuild the index without this setting.");
    }
  }
  return std::nullopt;
}

// Return the index format version to write for an index with the given
// `configuration`. This is `indexFormatVersionWithCriticalSettings` iff the
// index has at least one critical setting.
inline const IndexFormatVersion& indexFormatVersionForConfiguration(
    const nlohmann::json& configuration) {
  auto settingsIt = configuration.find(CRITICAL_SETTINGS_KEY);
  bool hasCriticalSettings =
      settingsIt != configuration.end() && !settingsIt->empty();
  return hasCriticalSettings ? indexFormatVersionWithCriticalSettings
                             : indexFormatVersion;
}
}  // namespace qlever

#endif  // QLEVER_SRC_INDEX_INDEXFORMATVERSION_H
