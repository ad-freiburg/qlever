// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Andre Schlegel (July of 2023,
// schlegea@informatik.uni-freiburg.de)
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include "util/memorySize/MemorySize.h"

#include <absl/strings/charconv.h>
#include <absl/strings/str_cat.h>

#include <cctype>
#include <cmath>
#include <ctre-unicode.hpp>
#include <string_view>

#include "util/Algorithm.h"
#include "util/ConstexprMap.h"

namespace {
// CTRE regex pattern for C++17 compatibility (namespace scope)
constexpr ctll::fixed_string memorySizeRegex =
    "(?<amount>\\d+(?:\\.\\d+)?)\\s*(?<unit>[kKmMgGtT][bB]?|[bB])";

// CTRE named capture group identifiers for C++17 compatibility
constexpr ctll::fixed_string amountGroup = "amount";
constexpr ctll::fixed_string unitGroup = "unit";
}  // namespace
#include "util/ConstexprUtils.h"

namespace ad_utility {
// _____________________________________________________________________________
std::string MemorySize::asString() const {
  // Convert number and memory unit name to the string, we want to return.
  auto toString = [](const auto number, std::string_view unitName) {
    using T = std::decay_t<decltype(number)>;
    if constexpr (ql::concepts::integral<T>) {
      return absl::StrCat(number, " ", unitName);
    } else {
      static_assert(ql::concepts::floating_point<T>);
      return number * 10 == std::floor(number * 10)
                 ? absl::StrCat(number, " ", unitName)
                 : absl::StrCat(std::round(number * 10) / 10, " ", unitName);
    }
  };

  // Lower bounds on the size for the various memory units. Used to determine
  // the memory unit type below.
  //
  // NOTE: the lower bound for `kB` is `100'000` instead of `1'000` because we
  // want exact values below `100'000` bytes (for example, block or page sizes
  // are often larger than 1'000 bytes but below 100'000 bytes).
  using P = ad_utility::ConstexprMapPair<char, size_t>;
  constexpr static ad_utility::ConstexprMap<char, size_t, 4>
      memoryUnitLowerBound({P{'k', ad_utility::pow(10, 5)},
                            P{'M', detail::numBytesPerUnit.at("MB")},
                            P{'G', detail::numBytesPerUnit.at("GB")},
                            P{'T', detail::numBytesPerUnit.at("TB")}});

  // Go through the units from top to bottom, in terms of size, and choose the
  // first one, that is smaller/equal to `memoryInBytes_`.
  if (memoryInBytes_ >= memoryUnitLowerBound.at('T')) {
    return toString(getTerabytes(), "TB");
  } else if (memoryInBytes_ >= memoryUnitLowerBound.at('G')) {
    return toString(getGigabytes(), "GB");
  } else if (memoryInBytes_ >= memoryUnitLowerBound.at('M')) {
    return toString(getMegabytes(), "MB");
  } else if (memoryInBytes_ >= memoryUnitLowerBound.at('k')) {
    return toString(getKilobytes(), "kB");
  } else {
    // Just return the amount of bytes.
    return toString(memoryInBytes_, "B");
  }
}

// _____________________________________________________________________________
MemorySize MemorySize::parse(std::string_view str) {
  if (auto matcher = ctre::match<memorySizeRegex>(str)) {
    auto amountString = matcher.get<amountGroup>().to_view();
    // Even though CTRE supports to_number() with double values, this relies on
    // `std::from_chars` which is currently not supported by the standard
    // library used by our macOS build.
    double amount;
    absl::from_chars(amountString.data(),
                     amountString.data() + amountString.size(), amount);
    auto unitString = matcher.get<unitGroup>().to_view();
    switch (std::tolower(unitString.at(0))) {
      case 'b':
        if (ad_utility::contains(amountString, '.')) {
          throw std::runtime_error(absl::StrCat(
              "'", str,
              "' could not be parsed as a memory size. When using bytes as "
              "units only unsigned integers are allowed."));
        }
        return MemorySize::bytes(static_cast<size_t>(amount));
      case 'k':
        return MemorySize::kilobytes(amount);
      case 'm':
        return MemorySize::megabytes(amount);
      case 'g':
        return MemorySize::gigabytes(amount);
      case 't':
        return MemorySize::terabytes(amount);
      default:  // LCOV_EXCL_LINE
        // Whatever this is, it is false.
        AD_FAIL();  // LCOV_EXCL_LINE
    }
  }
  throw std::runtime_error(absl::StrCat(
      "'", str,
      R"(' could not be parsed as a memory size. Examples for valid memory sizes are "4 B", "3.21 MB", "2.392 TB".)"));
}

// _____________________________________________________________________________
std::ostream& operator<<(std::ostream& os, const ad_utility::MemorySize& mem) {
  os << mem.asString();
  return os;
}

}  // namespace ad_utility
