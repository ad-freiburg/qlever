// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_VOCABULARYORDER_H
#define QLEVER_SRC_INDEX_VOCABULARYORDER_H

#include <array>
#include <cstdint>
#include <string_view>

#include "util/EnumSize.h"
#include "util/EnumWithStrings.h"

namespace ad_utility {

// The orders of the IRIs and literals in the vocabulary that can be requested
// for an index build.
enum class VocabularyOrderEnum : uint8_t {
  // The order of all indexes from before there was a choice.
  Legacy = 0,
  // The order by Unicode codepoints, in which the range of a prefix contains
  // exactly the words that start with it.
  Codepoint = 1,
};
QLEVER_ENUM_SIZE(VocabularyOrderEnum, 2);

// A `VocabularyOrderEnum` with the names under which the orders appear as the
// value of the option `--vocabulary-order` of `qlever-index` and as the value
// of the critical setting `qlever::vocabularyOrderSetting` in the
// configuration of an index (see there for what the orders mean).
class VocabularyOrder
    : public EnumWithStrings<VocabularyOrder, VocabularyOrderEnum> {
 public:
  using Enum = VocabularyOrderEnum;

  static constexpr std::array<std::pair<Enum, std::string_view>,
                              qlever::enumSize<Enum>>
      descriptions_{{{Enum::Legacy, "legacy"}, {Enum::Codepoint, "codepoint"}}};

  static const VocabularyOrder Legacy;
  static const VocabularyOrder Codepoint;

  static constexpr std::string_view typeName() { return "vocabulary order"; }

  using EnumWithStrings::EnumWithStrings;
};

const inline VocabularyOrder VocabularyOrder::Legacy{
    VocabularyOrder::Enum::Legacy};
const inline VocabularyOrder VocabularyOrder::Codepoint{
    VocabularyOrder::Enum::Codepoint};

}  // namespace ad_utility

#endif  // QLEVER_SRC_INDEX_VOCABULARYORDER_H
