// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_CONFIGURATIONDEFAULTS_H
#define QLEVER_SRC_INDEX_CONFIGURATIONDEFAULTS_H

#include <absl/strings/str_cat.h>

#include <array>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>

#include "backports/algorithm.h"
#include "backports/span.h"
#include "util/Exception.h"
#include "util/json.h"

// The configuration of an index (`meta-data.json`) has an object under the key
// `_defaults` that maps a setting to its legacy default, that is, the value
// that is equivalent to the key being absent (the behavior of the versions of
// QLever that predate the key). For example:
//
//   {
//     "setting1": 1,
//     "setting2": "foo",
//     "_defaults": {"setting1": 1, "setting2": "bar"}
//   }
//
// A version of QLever that does not know `setting2` can then tell that the
// index needs a newer version of QLever (because `foo` differs from its
// default), and refuse to load it instead of silently misinterpreting it, while
// it still loads an index with `setting1`, which has its default.
//
// To add a setting, declare it as a `ConfigurationSettingWithDefault` below,
// add it to `CONFIGURATION_SETTINGS_WITH_DEFAULT`, and write and read it with
// its `write` and `read`.
namespace qlever {

inline constexpr std::string_view CONFIGURATION_DEFAULTS_KEY = "_defaults";

// Return `std::nullopt` if every setting in `_defaults` of the `configuration`
// is one of the `knownKeys`, or is absent, or has its default, and a message
// that names the other settings otherwise. Throw no exception for any
// `configuration` (except for allocation failures).
std::optional<std::string> checkUnknownConfigurationSettings(
    const nlohmann::json& configuration,
    ql::span<const std::string_view> knownKeys);

// A setting of the configuration of an index with a legacy default. `T` must be
// convertible from and to JSON (a `bool`, a number or an enum).
template <typename T>
class ConfigurationSettingWithDefault {
  std::string_view key_;
  T legacyDefault_;

 public:
  constexpr ConfigurationSettingWithDefault(std::string_view key,
                                            T legacyDefault)
      : key_{key}, legacyDefault_{legacyDefault} {}

  constexpr std::string_view key() const { return key_; }
  constexpr const T& legacyDefault() const { return legacyDefault_; }

  // Set the setting in the `configuration` to `value` and record its legacy
  // default in `_defaults`. The setting must be one of the
  // `CONFIGURATION_KEYS_WITH_DEFAULT`, otherwise this version of QLever would
  // reject its own index.
  void write(nlohmann::json& configuration, const T& value) const;

  // Same as above, but with the given `knownKeys` (for tests).
  void write(nlohmann::json& configuration, const T& value,
             ql::span<const std::string_view> knownKeys) const {
    AD_CONTRACT_CHECK(
        ql::ranges::find(knownKeys, key_) != knownKeys.end(), [this]() {
          return absl::StrCat("The setting \"", key_,
                              "\" is missing in "
                              "`CONFIGURATION_SETTINGS_WITH_DEFAULT`");
        });
    std::string key{key_};
    configuration[key] = value;
    configuration[std::string{CONFIGURATION_DEFAULTS_KEY}][key] =
        legacyDefault_;
  }

  // Return the setting in the `configuration`, or its legacy default if it is
  // absent.
  T read(const nlohmann::json& configuration) const {
    auto it = configuration.find(key_);
    return it == configuration.end() ? legacyDefault_ : it->template get<T>();
  }
};

// All settings with a legacy default, as pointers, for example
// `std::tuple{&SETTING1, &SETTING2}`. Only add settings that are introduced
// after `_defaults` (every older setting is understood by every version of
// QLever that reads `_defaults`).
inline constexpr std::tuple<> CONFIGURATION_SETTINGS_WITH_DEFAULT{};

// The keys of the `CONFIGURATION_SETTINGS_WITH_DEFAULT`.
inline constexpr auto CONFIGURATION_KEYS_WITH_DEFAULT = std::apply(
    [](const auto*... settings) {
      return std::array<std::string_view, sizeof...(settings)>{
          settings->key()...};
    },
    CONFIGURATION_SETTINGS_WITH_DEFAULT);

// _____________________________________________________________________________
template <typename T>
void ConfigurationSettingWithDefault<T>::write(nlohmann::json& configuration,
                                               const T& value) const {
  write(configuration, value, CONFIGURATION_KEYS_WITH_DEFAULT);
}

}  // namespace qlever

#endif  // QLEVER_SRC_INDEX_CONFIGURATIONDEFAULTS_H
