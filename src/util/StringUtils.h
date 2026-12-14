// Copyright 2011, University of Freiburg, Chair of Algorithms and Data
// Structures.
// Author: Björn Buchhold (buchhold@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_UTIL_STRINGUTILS_H
#define QLEVER_SRC_UTIL_STRINGUTILS_H

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "backports/algorithm.h"
#include "backports/iterator.h"
#include "backports/keywords.h"
#include "backports/span.h"
#include "util/Concepts.h"
#include "util/ConstexprSmallString.h"
#include "util/Exception.h"
#include "util/UnicodeSupport.h"

namespace ad_utility {
//! Utility functions for string. Can possibly be changed to
//! a templated version using std::basic_string<T> instead of
//! std::string. However, it is not required so far.

//! Returns the longest prefix that the two arguments have in common
std::string_view commonPrefix(std::string_view a, std::string_view b);

//! Case transformations. Should be thread safe.
std::string getLowercase(const std::string& orig);

std::string getUppercase(const std::string& orig);

// Check if the given string `language tag` is `BPC47` conform.
// Use the ICU library (unicode/uloc.h) for this procedure.
bool strIsLangTag(const std::string& strLangTag);

// Implements a case insensitive `language-range` to `language-tag`comparison.
bool isLanguageMatch(std::string& languageTag, std::string& languageRange);

// Return true iff `codepoint` is a Unicode scalar value, that is, at most
// U+10FFFF and not a UTF-16 surrogate (U+D800 to U+DFFF).
constexpr bool isUnicodeScalarValue(uint32_t codepoint) {
  return codepoint <= 0x10FFFF && (codepoint < 0xD800 || codepoint > 0xDFFF);
}

// Decode the UTF-8 sequence at the beginning of `s` and return its codepoint
// together with its length in bytes. Return `std::nullopt` if `s` is empty or
// does not start with a well-formed UTF-8 sequence (invalid lead or
// continuation bytes, overlong encodings, surrogates, or values beyond
// U+10FFFF), exactly like ICU's `U8_NEXT`. This function does not depend on
// ICU.
std::optional<std::pair<uint32_t, size_t>> decodeUtf8Codepoint(
    std::string_view s);

// Encode the single Unicode `codepoint` as UTF-8 and append the resulting bytes
// to `output`. Codepoints that are not valid Unicode scalar values (larger than
// 0x10FFFF, or in the surrogate range 0xD800-0xDFFF) are encoded as the Unicode
// replacement character U+FFFD. This function does not depend on ICU.
void utf8EncodeCodepoint(uint32_t codepoint, std::string& output);

// Return true iff `c` is a UTF-8 continuation byte `10xxxxxx`, that is, a byte
// that continues a multi-byte character instead of starting a character.
bool isUtf8ContinuationByte(unsigned char c);

// Return the total number of bytes of the UTF-8 encoded character that starts
// with the lead byte `lead`: 1 for `0xxxxxxx`, 2 for `110xxxxx`, 3 for
// `1110xxxx`, and 4 for `11110xxx`. Return 0 if `lead` is not a valid lead byte
// (in particular if it is a continuation byte).
size_t numBytesOfUtf8Character(unsigned char lead);

// Return `str` without a trailing UTF-8 character that is cut off in the
// middle, that is, the longest prefix of `str` that consists of complete
// characters only. In particular `str` is returned unchanged if it already ends
// at a character boundary. This function does not depend on ICU.
//
// NOTE: Only the last character is inspected, so malformed byte sequences
// earlier in `str` are not detected.
std::string_view removeTrailingIncompleteUtf8Character(std::string_view str);

// Convert a UTF-8 string to lowercase. `localeName` is the ICU locale name used
// for locale-specific case folding (e.g. "tr" for Turkish); the default empty
// string uses the locale-independent root rules. If `useICU == false`, only
// ASCII characters are lowercased (each byte is treated individually) and
// `localeName` is ignored.
template <bool useICU = useICUDefault>
std::string utf8ToLower(std::string_view s, const char* localeName = "");

// Get the uppercase value. For details see `utf8ToLower` above.
template <bool useICU = useICUDefault>
std::string utf8ToUpper(std::string_view s, const char* localeName = "");

// Remove all accents from a UTF-8 string, e.g. "Café" becomes "Cafe". This
// decomposes `s` (NFD), drops all nonspacing marks (Unicode category `Mn`) and
// recomposes the result (NFC). If `useICU == false`, `s` is returned unchanged.
template <bool useICU = useICUDefault>
std::string removeAccentsUtf8(std::string_view s);

/**
 * Get the substring from the UTF8-encoded str that starts at the start-th
 * codepoint as has a length of size codepoints. If start >= the number of
 * codepoints in str, an empty string is returned. If start + size >= the number
 * of codepoints in str then the substring will reach until the end of str. This
 * behavior is consistent with std::string::substr, but working on UTF-8
 * characters that might have multiple bytes.
 */
std::string_view getUTF8Substring(const std::string_view str, size_t start,
                                  size_t size);

// Overload for the above function that creates the substring from the
// `start`-th codepoint to the end of the string.
std::string_view getUTF8Substring(const std::string_view str, size_t start);

/**
 * @brief get a prefix of a utf-8 string of a specified length
 *
 * Returns first min(prefixLength, numCodepointsInInput) codepoints in the UTF-8
 string sv.

 * CAVEAT: The result is often misleading when looking for an answer to the
 * question "is X a prefix of Y" because collation might ignore aspects like
 * punctuation or case.
 * This is currently only used for the text index where all words that
 * share a common prefix of a certain length are stored in the same block.
 * @param sv a UTF-8 encoded string
 * @param prefixLength The number of Unicode codepoints we want to extract.
 * @return the first max(prefixLength, numCodepointsInArgSP) Unicode
 * codepoints of sv, encoded as UTF-8
 *
 * NOTE: Counting codepoints only requires the byte structure of UTF-8, so this
 * function is ICU-free and does not depend on the build configuration.
 */
std::pair<size_t, std::string_view> getUTF8Prefix(std::string_view s,
                                                  size_t prefixLength);

// Overload for the above function that creates the substring from the
// `start`-th codepoint to the end of the string.
std::string_view getUTF8Substring(const std::string_view str, size_t start);

//! Gets the last part of a string that is somehow split by the given separator.
std::string getLastPartOfString(const std::string& text, const char separator);

/**
 * @brief Return the last position where <literalEnd> was found in the <input>
 * without being escaped by backslashes. If it is not found at all, string::npos
 * is returned.
 */
size_t findLiteralEnd(std::string_view input, std::string_view literalEnd);

/*
@brief Add elements of the range to a stream, with the `separator` between the
elements.

@tparam Range An input range, whose dereferenced iterators can be inserted into
streams.

@param separator Will be put between each of the string representations
of the range elements.
*/
CPP_template(typename Range)(
    requires ql::ranges::input_range<Range> &&
    ad_utility::Streamable<ql::iter_reference_t<ql::ranges::iterator_t<Range>>>)
void lazyStrJoin(std::ostream* stream, Range&& r, std::string_view separator);

// Similar to the overload of `lazyStrJoin` above, but the result is returned as
// a string.
CPP_template(typename Range)(
    requires ql::ranges::input_range<Range> &&
    ad_utility::Streamable<ql::iter_reference_t<ql::ranges::iterator_t<Range>>>)
std::string lazyStrJoin(Range&& r, std::string_view separator);

/*
@brief Adds indentation before the given string and directly after new line
characters.

@param indentationSymbol What the indentation should look like..
*/
std::string addIndentation(std::string_view str,
                           std::string_view indentationSymbol);

/*
@brief Insert the given separator symbol between groups of thousands. For
example: `insertThousandDelimiter("The number 48900.", ',', '.')` returns `"The
number 48,900."`.

@tparam floatingPointSignifier The symbol that, if between two ranges of
numbers, signifies, that the two ranges of numbers build one floating point
number.

@param str The input string.
@param separatorSymbol What symbol to put between groups of thousands.

Note: To avoid cyclic dependencies, this function is defined in a separate file
`StringUtilsImpl.h`. This file is then included in the `StringUtils.cpp` with an
explicit instantiation for the default template argument `.`. The tests include
the impl file directly to exhaustively test the behavior for other template
arguments.
*/
template <const char floatingPointSignifier = '.'>
std::string insertThousandSeparator(const std::string_view str,
                                    const char separatorSymbol = ' ');

// *****************************************************************************
// Definitions:
// *****************************************************************************

// A "constant-time" comparison for strings.
// Implementation based on https://stackoverflow.com/a/25374036
// Basically for 2 strings of equal length this function will always
// take the same time to compute regardless of how many characters are
// matching. This is to prevent analysing the secret comparison string
// by analysing response times to incrementally figure out individual
// characters. An equally safe, but slower method to achieve the same thing
// would be to compute cryptographically secure hashes (like SHA-3 for example)
// and compare the hashes instead of the actual strings.
inline QL_CONSTEXPR bool constantTimeEquals(std::string_view view1,
                                            std::string_view view2) {
  using byte_view = ql::span<const volatile std::byte>;
  auto impl = [](byte_view str1, byte_view str2) {
    if (str1.size() != str2.size()) {
      return false;
    }
    volatile std::byte mismatchFound{0};
    for (size_t i = 0; i < str1.size(); ++i) {
      // In C++20 compound assignment of volatile variables causes a warning,
      // so we can't use 'mismatchFound |=' until compiling with C++23 where it
      // is fine again. mismatchFound can be interpreted as bool and "is false"
      // until the first mismatch in the strings is found.
      mismatchFound = mismatchFound | (str1[i] ^ str2[i]);
    }
    return !static_cast<bool>(mismatchFound);
  };
  auto toVolatile = [](std::string_view view) constexpr -> byte_view {
    // Casting is safe because both types have the same size.
    static_assert(sizeof(std::string_view::value_type) ==
                  sizeof(byte_view::value_type));
    return byte_view(static_cast<const volatile std::byte*>(
                         static_cast<const void*>(view.data())),
                     view.size());
  };
  return impl(toVolatile(view1), toVolatile(view2));
}

// _________________________________________________________________________
CPP_template_def(typename Range)(
    requires ql::ranges::input_range<Range> &&
    ad_utility::Streamable<ql::iter_reference_t<ql::ranges::iterator_t<Range>>>)
void lazyStrJoin(std::ostream* stream, Range&& r, std::string_view separator) {
  auto begin = std::begin(r);
  auto end = std::end(r);

  // Is the range empty?
  if (begin == end) {
    return;
  }

  // Add the first entry without a separator.
  *stream << *begin;

  // Add the remaining entries.
  ++begin;
  ql::ranges::for_each(begin, end,
                       [&stream, &separator](const auto& listItem) {
                         *stream << separator << listItem;
                       },
                       {});
}

// _________________________________________________________________________
CPP_template_def(typename Range)(
    requires ql::ranges::input_range<Range> &&
    ad_utility::Streamable<ql::iter_reference_t<ql::ranges::iterator_t<Range>>>)
std::string lazyStrJoin(Range&& r, std::string_view separator) {
  std::ostringstream stream;
  lazyStrJoin(&stream, AD_FWD(r), separator);
  return std::move(stream).str();
}

// The implementation of `constexprStrCat` below.
namespace detail::constexpr_str_cat_impl {

// Concatenate the elements of `arr` into a single array with an additional
// zero byte at the end. `sz` must be the sum of the sizes in `arr`, else the
// behavior is undefined.
template <size_t sz, size_t numStrings>
constexpr std::array<char, sz + 1> catImpl(
    const std::array<const std::string_view*, numStrings>& arr) {
  std::array<char, sz + 1> buf{};
  auto it = buf.begin();
  for (const auto& str : arr) {
    for (size_t i = 0; i < str->size(); ++i) {
      *it = (*str)[i];
      ++it;
    }
  }
  return buf;
}
// Concatenate the `strings` into a single `std::array<char>` with an
// additional zero byte at the end.
// TODO<joka921>: C++17 doesn't support template values. This needs some
// refactoring
template <const std::string_view&... strings>
constexpr auto constexprStrCatBufferImpl() {
  constexpr size_t sz = (size_t{0} + ... + strings.size());
  constexpr auto innerResult = catImpl<sz>(
      std::array<const std::string_view*, sizeof...(strings)>{&strings...});
  return innerResult;
}

// A constexpr variable that stores the concatenation of the `strings`.
// TODO<C++26> This can be a `static constexpr` variable inside the
// `constexprStrCatBufferImpl()` function above.
template <const std::string_view&... strings>
constexpr inline auto constexprStrCatBufferVar =
    constexprStrCatBufferImpl<strings...>();
}  // namespace detail::constexpr_str_cat_impl

// Return the concatenation of the `strings` as a `string_view`. Can be
// evaluated at compile time. The buffer that backs the returned `string_view`
// will be zero-terminated, so it is safe to pass pointers into the result
// into legacy C-APIs.
template <const std::string_view&... strings>
constexpr std::string_view constexprStrCat() {
  const auto& b =
      detail::constexpr_str_cat_impl::constexprStrCatBufferVar<strings...>;
  return {b.data(), b.size() - 1};
}

// A lookup table that stores for each of the 256 possible byte values whether
// it is contained in a given set of characters, see `makeCharLookupTable`.
using CharLookupTable = std::array<bool, 256>;

// Create a `CharLookupTable` in which exactly the entries for the characters in
// `chars` are `true`.
constexpr CharLookupTable makeCharLookupTable(std::string_view chars) {
  CharLookupTable table{};
  for (char c : chars) {
    table[static_cast<unsigned char>(c)] = true;
  }
  return table;
}

// Same as `view.find_first_of(chars, pos)` with
// `table == makeCharLookupTable(chars)`, but faster: `find_first_of` rescans
// `chars` for each character of `view` (in libstdc++ with a call to `memchr`
// each time), whereas the table needs a single lookup per character. `pos` must
// not be greater than `view.size()`.
//
// NOTE: This function is defined in the header, because it is used in hot
// loops where inlining matters.
inline size_t findFirstOfWithLookupTable(std::string_view view,
                                         const CharLookupTable& table,
                                         size_t pos = 0) {
  AD_EXPENSIVE_CHECK(pos <= view.size());
  auto rest = view.substr(pos);
  auto it = ql::ranges::find_if(
      rest, [&table](char c) { return table[static_cast<unsigned char>(c)]; });
  return it == rest.end() ? std::string_view::npos
                          : pos + static_cast<size_t>(it - rest.begin());
}

// Truncates the operation string. The length is computed in codepoints, not in
// bytes. Strings with a length that exceeds `MAX_LENGTH_OPERATION_ECHO` are
// truncated to that length and get a "..." suffix appended to it. Shorter
// strings are returned as-is.
std::string truncateOperationString(std::string_view operation);
}  // namespace ad_utility

// A helper function for the `operator+` overloads below.
template <typename Char>
std::basic_string<Char> strCatImpl(const std::basic_string_view<Char>& a,
                                   std::basic_string_view<Char> b) {
  std::basic_string<Char> res;
  res.reserve(a.size() + b.size());
  res += a;
  res += b;
  return res;
}

// These overloads of `operator+` between a `string` and a `string_view`  are
// missing in the STL.
// TODO they can be constexpr once the compiler completely supports C++20
template <typename Char>
std::basic_string<Char> operator+(const std::basic_string<Char>& a,
                                  std::basic_string_view<Char> b) {
  return strCatImpl(std::basic_string_view<Char>{a}, b);
}

template <typename Char>
std::basic_string<Char> operator+(const std::basic_string_view<Char>& a,
                                  std::basic_string<Char> b) {
  return strCatImpl(a, std::basic_string_view<Char>{b});
}

template <typename Char>
std::string operator+(Char c, std::basic_string_view<Char> b) {
  return strCatImpl(std::string_view(&c, 1), b);
}

#endif  // QLEVER_SRC_UTIL_STRINGUTILS_H
