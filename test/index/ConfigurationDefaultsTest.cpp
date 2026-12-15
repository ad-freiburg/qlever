// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "../util/GTestHelpers.h"
#include "index/ConfigurationDefaults.h"

using namespace qlever;
using ::testing::HasSubstr;

namespace {
constexpr ConfigurationSettingWithDefault<bool> boolSetting{"bool-setting",
                                                            false};
constexpr ConfigurationSettingWithDefault<int> intSetting{"int-setting", 3};
constexpr std::array<std::string_view, 2> knownKeys{boolSetting.key(),
                                                    intSetting.key()};
}  // namespace

// _____________________________________________________________________________
TEST(ConfigurationDefaults, writeAndRead) {
  nlohmann::json configuration = nlohmann::json::object();
  // An absent setting has its legacy default.
  EXPECT_FALSE(boolSetting.read(configuration));
  EXPECT_EQ(intSetting.read(configuration), 3);

  boolSetting.write(configuration, true, knownKeys);
  intSetting.write(configuration, 5, knownKeys);
  EXPECT_TRUE(boolSetting.read(configuration));
  EXPECT_EQ(intSetting.read(configuration), 5);
  EXPECT_EQ(configuration, nlohmann::json::parse(R"({
    "bool-setting": true,
    "int-setting": 5,
    "_defaults": {"bool-setting": false, "int-setting": 3}
  })"));

  // A setting that is not known cannot be written.
  AD_EXPECT_THROW_WITH_MESSAGE(
      intSetting.write(configuration, 5, std::array{boolSetting.key()}),
      HasSubstr("\"int-setting\" is missing in "
                "`CONFIGURATION_SETTINGS_WITH_DEFAULT`"));
  EXPECT_EQ(checkUnknownConfigurationSettings(configuration, knownKeys),
            std::nullopt);
}

// _____________________________________________________________________________
TEST(ConfigurationDefaults, checkUnknownConfigurationSettings) {
  // Without `_defaults` (or without a JSON object at all), nothing is checked.
  EXPECT_EQ(checkUnknownConfigurationSettings(nlohmann::json::object(), {}),
            std::nullopt);
  EXPECT_EQ(checkUnknownConfigurationSettings(nlohmann::json(42), {}),
            std::nullopt);
  EXPECT_EQ(checkUnknownConfigurationSettings(
                nlohmann::json{{"bool-setting", true}}, {}),
            std::nullopt);

  nlohmann::json configuration;
  boolSetting.write(configuration, false, knownKeys);
  intSetting.write(configuration, 5, knownKeys);
  configuration["_defaults"]["absent-setting"] = "foo";

  // Known settings are accepted with any value, unknown ones only with their
  // default or when they are absent.
  EXPECT_EQ(checkUnknownConfigurationSettings(configuration, knownKeys),
            std::nullopt);
  EXPECT_EQ(checkUnknownConfigurationSettings(configuration,
                                              std::array{intSetting.key()}),
            std::nullopt);
  auto error = checkUnknownConfigurationSettings(configuration, {});
  ASSERT_TRUE(error.has_value());
  EXPECT_THAT(error.value(),
              HasSubstr("This index was built with a newer version of QLever"));
  EXPECT_THAT(error.value(),
              HasSubstr("\"int-setting\" is 5, but only 3 is supported"));
  EXPECT_THAT(error.value(), ::testing::Not(HasSubstr("bool-setting")));
  EXPECT_THAT(error.value(), ::testing::Not(HasSubstr("absent-setting")));

  // Several unsupported settings are all named.
  configuration["bool-setting"] = true;
  error = checkUnknownConfigurationSettings(configuration, {});
  ASSERT_TRUE(error.has_value());
  EXPECT_THAT(error.value(),
              HasSubstr("\"bool-setting\" is true, but only false is "
                        "supported; \"int-setting\" is 5"));

  // A value of `_defaults` that is not an object is corrupt.
  EXPECT_THAT(checkUnknownConfigurationSettings(
                  nlohmann::json{{"_defaults", 42}}, knownKeys)
                  .value_or(""),
              HasSubstr("the value of the key \"_defaults\" is not an object"));
}

// _____________________________________________________________________________
TEST(ConfigurationDefaults, settingsWithDefault) {
  // Every setting in the list has a unique key.
  auto keys = CONFIGURATION_KEYS_WITH_DEFAULT;
  ql::ranges::sort(keys);
  EXPECT_EQ(ql::ranges::adjacent_find(keys), keys.end());
}
