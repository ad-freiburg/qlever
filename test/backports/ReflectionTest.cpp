// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <string>
#include <string_view>

#include "backports/reflection.h"

#ifdef QLEVER_HAS_REFLECTION
namespace {
// A class with public and private data members and a static data member.
class Members {
 public:
  int a_;
  static constexpr int notADataMember_ = 0;

 private:
  int b_;
};
struct NoMembers {};

// _____________________________________________________________________________
TEST(Reflection, NamesOfDataMembers) {
  using ql::reflection::namesOfDataMembers;
  static_assert(namesOfDataMembers(^^Members) == "a_, b_");
  static_assert(namesOfDataMembers(^^NoMembers).empty());
}

// Return the identifiers that `nextListedIdentifier` yields for the `list`,
// separated by `"|"`.
consteval std::string allListedIdentifiers(std::string_view list) {
  std::string result;
  std::size_t pos = 0;
  for (auto identifier = ql::reflection::nextListedIdentifier(list, pos);
       !identifier.empty();
       identifier = ql::reflection::nextListedIdentifier(list, pos)) {
    if (!result.empty()) {
      result += "|";
    }
    result += identifier;
  }
  return result;
}

// _____________________________________________________________________________
TEST(Reflection, NextListedIdentifier) {
  static_assert(allListedIdentifiers("").empty());
  static_assert(allListedIdentifiers(" \n ").empty());
  static_assert(allListedIdentifiers("a_") == "a_");
  static_assert(allListedIdentifiers("a_, b_,c_") == "a_|b_|c_");
  static_assert(allListedIdentifiers(" a_ ,\n\tb_ \r") == "a_|b_");
}

// _____________________________________________________________________________
TEST(Reflection, MakeErrorMessage) {
  using ql::reflection::makeErrorMessage;
  using ::testing::AllOf;
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  // The name of the anonymous namespace in the class name depends on the
  // compiler.
  EXPECT_THAT(makeErrorMessage(^^Members, "macro", "Something is wrong"),
              AllOf(StartsWith("The macro of `"),
                    HasSubstr("::Members` is invalid: Something is wrong")));
}
}  // namespace
#endif
