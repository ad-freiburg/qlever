// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_BACKPORTS_REFLECTION_H
#define QLEVER_SRC_BACKPORTS_REFLECTION_H

// Detect support for C++26 static reflection (P2996) together with the
// expansion statements (`template for`, P1306), and define the macro
// `QLEVER_HAS_REFLECTION` if both are available. QLever doesn't depend on
// reflection, but uses it (guarded by `#ifdef QLEVER_HAS_REFLECTION`) for
// additional compile-time checks of invariants that the C++17/C++20 code has to
// state redundantly. Currently, only GCC 16 with `-std=c++26 -freflection`
// supports reflection, which CMake passes automatically for that compiler (see
// the `QLEVER_USE_REFLECTION` option).

// NOTE: The `<version>` header only exists since C++20 (e.g. it is missing in
// the standard library of GCC 8). Without it, there is no reflection either.
#if __has_include(<version>)
#include <version>
#endif

#if defined(__cpp_impl_reflection) && defined(__cpp_lib_reflection) && \
    defined(__cpp_expansion_statements)
#define QLEVER_HAS_REFLECTION
#endif

#ifdef QLEVER_HAS_REFLECTION
#include <cstddef>
#include <meta>
#include <string>
#include <string_view>

// Helpers for the compile-time checks that compare a list of data members that
// is passed to a macro with the actual data members of a class.
//
// NOTE: These are deliberately non-template `consteval` functions that take
// the class as a `std::meta::info`, see the note in
// `backports/three_way_comparison.h`.
namespace ql::reflection {
namespace detail {
// Return true iff `c` is a whitespace character.
consteval bool isWhitespace(char c) {
  return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

// Advance `pos` past all the whitespace in `text`.
consteval void skipWhitespace(std::string_view text, std::size_t& pos) {
  while (pos < text.size() && isWhitespace(text[pos])) {
    ++pos;
  }
}
}  // namespace detail

// Return the next identifier in the stringification (`#__VA_ARGS__`) of a list
// of identifiers in a macro (`list`, the identifiers separated by commas and
// arbitrary whitespace), starting at `pos`, and advance `pos` past it and the
// comma that follows it. Return the empty string at the end of the list.
consteval std::string_view nextListedIdentifier(std::string_view list,
                                                std::size_t& pos) {
  detail::skipWhitespace(list, pos);
  std::size_t begin = pos;
  while (pos < list.size() && list[pos] != ',' &&
         !detail::isWhitespace(list[pos])) {
    ++pos;
  }
  std::string_view result = list.substr(begin, pos - begin);
  detail::skipWhitespace(list, pos);
  if (pos < list.size() && list[pos] == ',') {
    ++pos;
  }
  return result;
}

// Return the names of the non-static data members of the class `type`
// (including the private ones) in declaration order, separated by `", "`.
consteval std::string namesOfDataMembers(std::meta::info type) {
  std::string result;
  auto members = std::meta::nonstatic_data_members_of(
      type, std::meta::access_context::unchecked());
  for (auto member : members) {
    if (!result.empty()) {
      result += ", ";
    }
    result += std::meta::identifier_of(member);
  }
  return result;
}

// Return the error message "The `checkedEntity` of `type` is invalid:
// `message`" as a string with static storage duration, such that it can be the
// result of a `consteval` function and the message of a `static_assert`.
consteval std::string_view makeErrorMessage(std::meta::info type,
                                            std::string_view checkedEntity,
                                            std::string_view message) {
  return std::define_static_string(
      "The " + std::string{checkedEntity} + " of `" +
      std::string{std::meta::display_string_of(type)} +
      "` is invalid: " + std::string{message});
}
}  // namespace ql::reflection
#endif

#endif  // QLEVER_SRC_BACKPORTS_REFLECTION_H
