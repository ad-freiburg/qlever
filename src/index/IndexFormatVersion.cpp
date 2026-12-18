// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/IndexFormatVersion.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "util/Algorithm.h"

namespace qlever {
namespace {
// Return whether the value of the given entry of the critical settings differs
// from its legacy value, and `std::nullopt` if the entry is malformed.
std::optional<bool> criticalSettingDiffersFromLegacyValue(
    const nlohmann::json& entry) {
  // NOTE: `find` returns `end()` if `entry` is not an object.
  auto valueIt = entry.find(CRITICAL_SETTING_VALUE_KEY);
  auto legacyValueIt = entry.find(CRITICAL_SETTING_LEGACY_VALUE_KEY);
  if (valueIt == entry.end() || legacyValueIt == entry.end()) {
    return std::nullopt;
  }
  return *valueIt != *legacyValueIt;
}

// Return the value of the given `setting` in the `configuration` of an index
// as JSON, which is the legacy value if the index has no entry for it.
nlohmann::json criticalSettingAsJson(const nlohmann::json& configuration,
                                     const CriticalSetting& setting) {
  auto settingsIt = configuration.find(CRITICAL_SETTINGS_KEY);
  if (settingsIt != configuration.end()) {
    auto entryIt = settingsIt->find(setting.name_);
    if (entryIt != settingsIt->end()) {
      // NOTE: The entry has a value, otherwise it is malformed, which is
      // checked before this function is called.
      return entryIt->at(CRITICAL_SETTING_VALUE_KEY);
    }
  }
  return std::string{setting.legacyValue_};
}
}  // namespace

// _____________________________________________________________________________
std::optional<std::string> checkCriticalSettings(
    const nlohmann::json& configuration,
    ql::span<const CriticalSetting> knownSettings) {
  auto inConfiguration = [] {
    return absl::StrCat(" (see the entry \"", CRITICAL_SETTINGS_KEY,
                        "\" in the configuration of the index)");
  };

  // Check the entries of the index that are malformed or not known.
  //
  // NOTE: `find` returns `end()` if `configuration` is not an object.
  auto settingsIt = configuration.find(CRITICAL_SETTINGS_KEY);
  if (settingsIt != configuration.end()) {
    if (!settingsIt->is_object()) {
      return absl::StrCat("The entry \"", CRITICAL_SETTINGS_KEY,
                          "\" in the configuration of the index is malformed: ",
                          settingsIt->dump(), ". Please rebuild your index.");
    }
    for (const auto& [name, entry] : settingsIt->items()) {
      auto differs = criticalSettingDiffersFromLegacyValue(entry);
      if (!differs.has_value()) {
        return absl::StrCat("The setting \"", name, "\"", inConfiguration(),
                            " is malformed: ", entry.dump(),
                            ". Please rebuild your index.");
      }
      auto knownIt = ql::ranges::find_if(
          knownSettings, [&name = name](const CriticalSetting& setting) {
            return setting.name_ == name;
          });
      bool isKnown = knownIt != knownSettings.end();
      // The legacy value of a setting must never change. If it differs from
      // the one that this version of QLever knows, a version that does not
      // know the setting might have read the index incorrectly.
      const auto& legacyValue = entry[CRITICAL_SETTING_LEGACY_VALUE_KEY];
      if (isKnown && legacyValue != std::string{knownIt->legacyValue_}) {
        return absl::StrCat("The setting \"", name, "\"", inConfiguration(),
                            " has the legacy value ", legacyValue.dump(),
                            ", but this version of QLever knows it with the "
                            "legacy value \"",
                            knownIt->legacyValue_,
                            "\". Please rebuild your index.");
      }
      if (!isKnown && differs.value()) {
        return absl::StrCat(
            "The index was built with the setting \"", name,
            "\" = ", entry[CRITICAL_SETTING_VALUE_KEY].dump(),
            inConfiguration(),
            ", which this version of QLever does not know. Please use a newer "
            "version of QLever, or rebuild the index with \"",
            name, "\" = ", entry[CRITICAL_SETTING_LEGACY_VALUE_KEY].dump(),
            ".");
      }
    }
  }

  // Check that the value of each known setting is supported.
  for (const auto& setting : knownSettings) {
    auto value = criticalSettingAsJson(configuration, setting);
    bool isSupported =
        value.is_string() &&
        ad_utility::contains(setting.supportedValues_,
                             value.get_ref<const std::string&>());
    if (!isSupported) {
      return absl::StrCat(
          "The index was built with the setting \"", setting.name_,
          "\" = ", value.dump(), inConfiguration(),
          ", which this version of QLever does not support. The supported "
          "values are \"",
          absl::StrJoin(setting.supportedValues_, "\", \""),
          "\". Please use a version of QLever that supports the setting of "
          "the index, or rebuild the index.");
    }
  }
  return std::nullopt;
}

// _____________________________________________________________________________
std::string getCriticalSetting(const nlohmann::json& configuration,
                               const CriticalSetting& setting) {
  return criticalSettingAsJson(configuration, setting).get<std::string>();
}

// _____________________________________________________________________________
void setCriticalSetting(nlohmann::json& configuration,
                        const CriticalSetting& setting,
                        std::string_view value) {
  AD_CONTRACT_CHECK(ad_utility::contains(setting.supportedValues_, value));
  auto& entry =
      configuration[CRITICAL_SETTINGS_KEY][std::string{setting.name_}];
  entry[CRITICAL_SETTING_VALUE_KEY] = std::string{value};
  entry[CRITICAL_SETTING_LEGACY_VALUE_KEY] = std::string{setting.legacyValue_};
}

// _____________________________________________________________________________
const IndexFormatVersion& indexFormatVersionForConfiguration(
    const nlohmann::json& configuration) {
  auto settingsIt = configuration.find(CRITICAL_SETTINGS_KEY);
  bool hasNonLegacySetting =
      settingsIt != configuration.end() &&
      ql::ranges::any_of(*settingsIt, [](const nlohmann::json& entry) {
        return criticalSettingDiffersFromLegacyValue(entry).value_or(true);
      });
  return hasNonLegacySetting ? indexFormatVersionWithCriticalSettings
                             : indexFormatVersion;
}
}  // namespace qlever
