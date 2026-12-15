// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/ConfigurationDefaults.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

namespace qlever {

namespace {
// Serialize `json` without throwing on invalid UTF-8.
std::string dumpNoThrow(const nlohmann::json& json) {
  return json.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}
}  // namespace

// _____________________________________________________________________________
std::optional<std::string> checkUnknownConfigurationSettings(
    const nlohmann::json& configuration,
    ql::span<const std::string_view> knownKeys) {
  // NOTE: `find` returns `end()` if `configuration` is not an object.
  auto defaultsIt = configuration.find(CONFIGURATION_DEFAULTS_KEY);
  if (defaultsIt == configuration.end()) {
    return std::nullopt;
  }
  if (!defaultsIt->is_object()) {
    return absl::StrCat(
        "The configuration of the index is corrupt: the value "
        "of the key \"",
        CONFIGURATION_DEFAULTS_KEY, "\" is not an object");
  }

  std::vector<std::string> unsupported;
  for (const auto& [key, legacyDefault] : defaultsIt->items()) {
    if (ql::ranges::find(knownKeys, key) != knownKeys.end()) {
      continue;
    }
    // An absent setting has its default.
    auto valueIt = configuration.find(key);
    if (valueIt == configuration.end() || *valueIt == legacyDefault) {
      continue;
    }
    unsupported.push_back(
        absl::StrCat("\"", key, "\" is ", dumpNoThrow(*valueIt), ", but only ",
                     dumpNoThrow(legacyDefault), " is supported"));
  }
  if (unsupported.empty()) {
    return std::nullopt;
  }
  return absl::StrCat(
      "This index was built with a newer version of QLever and uses settings "
      "that this version of QLever does not support (",
      absl::StrJoin(unsupported, "; "),
      "). Please use a newer version of QLever or rebuild the index with this "
      "version");
}

}  // namespace qlever
