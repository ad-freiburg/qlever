// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <boost/program_options.hpp>

#include "./util/GTestHelpers.h"
#include "index/VocabularyOrder.h"
#include "index/vocabulary/VocabularyType.h"
#include "util/EnumWithStringsProgramOptions.h"
#include "util/HashMap.h"

// _____________________________________________________________________________
TEST(EnumWithStrings, VocabularyTypeEnum) {
  using V = ad_utility::VocabularyType;
  EXPECT_EQ(V::InMemoryUncompressed, V::fromString("in-memory-uncompressed"));
  EXPECT_EQ(V::OnDiskCompressed, V::fromString("on-disk-compressed"));
  EXPECT_EQ("in-memory-uncompressed", V::InMemoryUncompressed.toString());
  EXPECT_EQ("on-disk-compressed", V::OnDiskCompressed.toString());

  std::stringstream stream;
  stream << V::InMemoryUncompressed;
  EXPECT_EQ(stream.str(), "in-memory-uncompressed");

  nlohmann::json j;
  j = V::InMemoryUncompressed;
  EXPECT_EQ(j.get<std::string>(), "in-memory-uncompressed");
  EXPECT_EQ(V::InMemoryUncompressed, j.get<V>());
  j = V::OnDiskCompressed;
  EXPECT_EQ(V::OnDiskCompressed, j.get<V>());

  std::vector<V> all(V::all().begin(), V::all().end());
  EXPECT_THAT(
      all,
      ::testing::ElementsAre(
          V::InMemoryUncompressed, V::OnDiskUncompressed, V::InMemoryCompressed,
          V::OnDiskCompressed, V::OnDiskCompressedGeoSplit,
          V::InMemoryUncompressedWithHoles, V::InMemoryCompressedWithHoles));

  // Each of the values has to be drawn roughly equally often.
  //
  // NOTE: The bounds are computed from the number of values, such that adding
  // another value does not require this test to be changed.
  size_t numSamples = 50000;
  ad_utility::HashMap<V, size_t> h;
  for (size_t i = 0; i < numSamples; ++i) {
    h[V::random()]++;
  }
  size_t expectedCount = numSamples / all.size();
  for (auto v : all) {
    EXPECT_GT(h[v], expectedCount * 4 / 5);
    EXPECT_LT(h[v], expectedCount * 6 / 5);
  }

  EXPECT_THROW(V::fromString("not-a-valid-type"), std::runtime_error);

  EXPECT_EQ(absl::StrCat("type: ", V::InMemoryUncompressed),
            "type: in-memory-uncompressed");
}

// The WebAssembly/Emscripten build currently doesn't properly link
// `boost::program_options`.
#ifndef __wasm__
// Test the strings of the `VocabularyOrder` and the error message for an
// invalid one.
TEST(EnumWithStrings, VocabularyOrder) {
  using V = ad_utility::VocabularyOrder;
  EXPECT_EQ(V::Legacy, V::fromString("legacy"));
  EXPECT_EQ(V::Codepoint, V::fromString("codepoint"));
  EXPECT_EQ(V::Legacy.toString(), "legacy");
  EXPECT_EQ(V::Codepoint.toString(), "codepoint");
  AD_EXPECT_THROW_WITH_MESSAGE(
      V::fromString("collation"),
      ::testing::HasSubstr("is not a valid vocabulary order"));
}

// _____________________________________________________________________________
TEST(EnumWithStrings, BoostProgramOptions) {
  namespace po = boost::program_options;
  using V = ad_utility::VocabularyType;

  V vocabType;
  po::options_description desc;
  desc.add_options()("vocab-type", po::value<V>(&vocabType));

  // Valid parse: "on-disk-compressed" should parse to V::OnDiskCompressed.
  {
    po::variables_map vm;
    po::store(po::command_line_parser(std::vector<std::string>{
                                          "--vocab-type", "on-disk-compressed"})
                  .options(desc)
                  .run(),
              vm);
    po::notify(vm);
    EXPECT_EQ(vocabType, V::OnDiskCompressed);
  }

  // Invalid parse: an unrecognised string should throw.
  {
    po::variables_map vm;
    AD_EXPECT_THROW_WITH_MESSAGE(
        po::store(
            po::command_line_parser(
                std::vector<std::string>{"--vocab-type", "not-a-valid-type"})
                .options(desc)
                .run(),
            vm),
        ::testing::HasSubstr("is not a valid vocabulary type"));
  }
}

#endif  // __wasm__

// _____________________________________________________________________________
TEST(EnumWithStrings, FromStringAndToStringFunctors) {
  using V = ad_utility::VocabularyType;
  EXPECT_EQ(V::OnDiskCompressed, V::FromString{}("on-disk-compressed"));
  EXPECT_EQ("on-disk-compressed", V::ToString{}(V::OnDiskCompressed));
  EXPECT_EQ(V::InMemoryUncompressed, V::FromString{}("in-memory-uncompressed"));
  EXPECT_EQ("in-memory-uncompressed", V::ToString{}(V::InMemoryUncompressed));
  EXPECT_THROW(V::FromString{}("not-a-valid-type"), std::runtime_error);
}
