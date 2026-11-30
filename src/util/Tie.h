// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Pascal Keßler <kesslerp@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_TIE_H
#define QLEVER_SRC_UTIL_TIE_H

#include <tuple>
#include <type_traits>
#include <utility>

#include "backports/three_way_comparison.h"
#include "backports/type_traits.h"
#include "util/CompilerExtensions.h"
#include "util/IsProxy.h"

namespace ad_utility {

// Return the type in which `tie` stores an argument of type `T`, as a
// `ql::type_identity`. An lvalue stays a reference, a proxy that is returned by
// value is stored by value as its full proxy (see `qlever::FullProxy`), so that
// it can be written to like a reference.
template <typename T>
constexpr auto tieElement() {
  if constexpr (std::is_lvalue_reference_v<T>) {
    return ql::type_identity<T>{};
  } else {
    using Proxy = qlever::FullProxyT<std::decay_t<T>>;
    static_assert(qlever::isProxy<Proxy>,
                  "A tied element that is returned by value must be a proxy. "
                  "Mark such a type via `qlever::isProxy`.");
    return ql::type_identity<Proxy>{};
  }
}

template <typename T>
using TieElement = typename decltype(tieElement<T>())::type;

// The result of `tie` below: a `std::tuple` whose comparisons are always
// inlined. The comparisons of `std::tuple` are separate functions of the
// standard library, which the compiler only inlines if they are cheap enough.
// For example, clang does not inline the comparison of a `std::tie` of three
// `SplitLayoutId`s, so every comparison of two triples is a function call.
template <typename... Ts>
class Tie : public std::tuple<Ts...> {
 public:
  using Base = std::tuple<Ts...>;
  using Base::Base;
  using Base::operator=;

  // The lexicographic three-way comparison with `other` (from element `I` on),
  // element by element via `ql::compareThreeWay`, which stops at the first
  // element that is not equal. The `?:` yields the common comparison category
  // of the elements (for example `ql::partial_ordering` for a `double`).
  template <size_t I = 0, typename... Us>
  [[nodiscard]] AD_ALWAYS_INLINE constexpr auto compareThreeWay(
      const Tie<Us...>& other) const {
    static_assert(sizeof...(Ts) == sizeof...(Us));
    if constexpr (I == sizeof...(Ts)) {
      return ql::strong_ordering::equal;
    } else {
      auto order = ql::compareThreeWay(std::get<I>(*this), std::get<I>(other));
      return order != 0 ? order : compareThreeWay<I + 1>(other);
    }
  }

  // True iff all elements are equal via their `operator==`, stops at the first
  // element that is not equal.
  //
  // NOTE: Not recursive like `compareThreeWay` above, because then clang
  // compiles the `&& true` at the end of the recursion into an extra branch for
  // the last element, which is slower when that branch is hard to predict.
  template <typename... Us>
  [[nodiscard]] AD_ALWAYS_INLINE constexpr bool isEqual(
      const Tie<Us...>& other) const {
    static_assert(sizeof...(Ts) == sizeof...(Us));
    return isEqualImpl(other, std::index_sequence_for<Ts...>{});
  }

 private:
  template <typename... Us, size_t... I>
  AD_ALWAYS_INLINE constexpr bool isEqualImpl(const Tie<Us...>& other,
                                              std::index_sequence<I...>) const {
    return ((std::get<I>(*this) == std::get<I>(other)) && ...);
  }
};

// The comparison operators of `Tie`. Only two `Tie`s are compared like this, a
// `Tie` and a plain `std::tuple` are compared by the operators of `std::tuple`.
//
// NOTE: The operators, the members and `isEqualImpl` all have to be always
// inlined: once the comparison of the elements is inlined into one of them, it
// is no longer small, and the compiler would not inline it into its caller.
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr bool operator==(const Tie<Ts...>& a,
                                           const Tie<Us...>& b) {
  return a.isEqual(b);
}
#ifdef QLEVER_CPP_17
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr bool operator!=(const Tie<Ts...>& a,
                                           const Tie<Us...>& b) {
  return !a.isEqual(b);
}
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr bool operator<(const Tie<Ts...>& a,
                                          const Tie<Us...>& b) {
  return a.compareThreeWay(b) < 0;
}
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr bool operator<=(const Tie<Ts...>& a,
                                           const Tie<Us...>& b) {
  return a.compareThreeWay(b) <= 0;
}
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr bool operator>(const Tie<Ts...>& a,
                                          const Tie<Us...>& b) {
  return a.compareThreeWay(b) > 0;
}
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr bool operator>=(const Tie<Ts...>& a,
                                           const Tie<Us...>& b) {
  return a.compareThreeWay(b) >= 0;
}
#else
template <typename... Ts, typename... Us>
AD_ALWAYS_INLINE constexpr auto operator<=>(const Tie<Ts...>& a,
                                            const Tie<Us...>& b) {
  return a.compareThreeWay(b);
}
#endif

// Like `std::tie`, but it also accepts proxies that are returned by value (like
// `IdRef`), which `std::tie` cannot bind. Lvalues are stored as references,
// proxies by value, other temporaries are rejected (see `TieElement`). The
// result is a `Tie` (see above), which behaves like the `std::tuple` of
// `std::tie`, but its comparisons are always inlined.
template <typename... Ts>
constexpr auto tie(Ts&&... args) {
  return Tie<TieElement<Ts>...>(std::forward<Ts>(args)...);
}

// Like `tie(row[I]...)`, but the indices come from a compile-time
// sequence (`std::index_sequence` or `ad_utility::ValueSequence`) instead of
// being written out. Lvalues are tied by reference,
// proxies that are returned by value are stored by value.
template <typename Row, template <typename T, T...> typename Tp, size_t... I>
constexpr auto tieElementsByIndexSequence(Row& row, Tp<size_t, I...>) {
  return tie(row[I]...);
}

}  // namespace ad_utility

// `Tie` is tuple-like, like `std::tuple`, for example for structured bindings
// and `std::apply`.
namespace std {
template <typename... Ts>
struct tuple_size<ad_utility::Tie<Ts...>> : tuple_size<tuple<Ts...>> {};
template <size_t I, typename... Ts>
struct tuple_element<I, ad_utility::Tie<Ts...>>
    : tuple_element<I, tuple<Ts...>> {};
}  // namespace std

#endif  // QLEVER_SRC_UTIL_TIE_H
