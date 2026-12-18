//  Copyright 2026 The QLever Authors, in particular:
//
//  2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
//  UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>

#include "util/GTestHelpers.h"
#include "util/ParsedIri.h"
#include "util/UnicodeSupport.h"

using qlever::util::ParsedIri;
using namespace qlever::util::detail;
using qlever::util::isValidIri;
using qlever::util::isValidIriReference;

namespace {
// Resolve `reference` against `base` and return the result without angle
// brackets.
std::string resolve(std::string_view base, std::string_view reference) {
  auto iri = ParsedIri{base}.resolveIri(reference).toIriString();
  return iri.substr(1, iri.size() - 2);
}

// Return the components of `iriReference` as strings, where an undefined
// component is represented by `std::nullopt`.
auto componentsAsStrings(std::string_view iriReference) {
  auto c = splitIriReference(iriReference);
  auto toString = [](const std::optional<std::string_view>& sv) {
    return sv.has_value() ? std::optional{std::string{sv.value()}}
                          : std::nullopt;
  };
  return std::tuple{toString(c.scheme_), toString(c.authority_),
                    std::string{c.path_}, toString(c.query_),
                    toString(c.fragment_)};
}
}  // namespace

// Test that every string can be used to construct a `ParsedIri`.
TEST(ParsedIri, ConstructFromValidUri) {
  EXPECT_NO_THROW(ParsedIri("https://example.com/path?q=1#frag"));
  EXPECT_NO_THROW(ParsedIri("http://user:pass@example.com:8080/path"));
  EXPECT_NO_THROW(ParsedIri("urn:isbn:0451450523"));
  EXPECT_NO_THROW(ParsedIri("relative/path"));
  EXPECT_NO_THROW(ParsedIri(""));
  EXPECT_NO_THROW(ParsedIri("http://ex/escé"));
  // IRI references are not validated.
  EXPECT_NO_THROW(ParsedIri("http://[invalid"));
  EXPECT_NO_THROW(ParsedIri("a b"));
}

// Test that `hasScheme` is true exactly for IRI references with a scheme.
TEST(ParsedIri, HasScheme) {
  EXPECT_TRUE(ParsedIri("http://example.com").hasScheme());
  EXPECT_TRUE(ParsedIri("urn:isbn:0451450523").hasScheme());
  EXPECT_FALSE(ParsedIri("relative/path").hasScheme());
  EXPECT_FALSE(ParsedIri("//example.com/path").hasScheme());
  EXPECT_FALSE(ParsedIri("").hasScheme());
}

// Test that two `ParsedIri`s are equal iff all of their components are equal.
TEST(ParsedIri, EqualityOperator) {
  ParsedIri a("https://example.com/path");
  ParsedIri b("https://example.com/path");
  EXPECT_EQ(a, b);
  EXPECT_EQ(a, a);

  EXPECT_NE(a, ParsedIri("http://example.com/path"));
  EXPECT_NE(a, ParsedIri("https://other.com/path"));
  EXPECT_NE(a, ParsedIri("https://example.com/other"));
  EXPECT_NE(a, ParsedIri("https://example.com/path?q"));
  EXPECT_NE(a, ParsedIri("https://example.com/path#f"));
  // An empty component is different from an undefined one.
  EXPECT_NE(a, ParsedIri("https://example.com/path?"));
  EXPECT_NE(a, ParsedIri("https://example.com/path#"));
  EXPECT_NE(ParsedIri("/absolute/path"), ParsedIri("absolute/path"));
  EXPECT_NE(ParsedIri("http://user@example.com/"),
            ParsedIri("http://other@example.com/"));
  EXPECT_NE(ParsedIri("http://example.com:80/"),
            ParsedIri("http://example.com:8080/"));
}

// Test that `operator!=` is the negation of `operator==`.
TEST(ParsedIri, InequalityOperator) {
  EXPECT_TRUE(ParsedIri("https://example.com/a") !=
              ParsedIri("https://example.com/b"));
  EXPECT_FALSE(ParsedIri("https://example.com/path") !=
               ParsedIri("https://example.com/path"));
}

// Test that `toIriString` returns the unchanged IRI in angle brackets.
TEST(ParsedIri, ToIriString) {
  EXPECT_EQ(ParsedIri("https://example.com/path").toIriString(),
            "<https://example.com/path>");
  EXPECT_EQ(ParsedIri("urn:isbn:0451450523").toIriString(),
            "<urn:isbn:0451450523>");
  EXPECT_EQ(ParsedIri("http://a/b/c/d;p?q").toIriString(),
            "<http://a/b/c/d;p?q>");
  // No normalization is applied.
  EXPECT_EQ(ParsedIri("HTTP://A/b/./c/%7e").toIriString(),
            "<HTTP://A/b/./c/%7e>");
}

// Test that `splitIriReference` splits every string into the five components
// from RFC 3986, appendix B.
TEST(ParsedIri, SplitIriReference) {
  using T = std::tuple<std::optional<std::string>, std::optional<std::string>,
                       std::string, std::optional<std::string>,
                       std::optional<std::string>>;
  using std::nullopt;
  // The example from RFC 3986, appendix B.
  EXPECT_EQ(
      componentsAsStrings("http://www.ics.uci.edu/pub/ietf/uri/#Related"),
      (T{"http", "www.ics.uci.edu", "/pub/ietf/uri/", nullopt, "Related"}));
  EXPECT_EQ(componentsAsStrings(""),
            (T{nullopt, nullopt, "", nullopt, nullopt}));
  EXPECT_EQ(componentsAsStrings("s://?#"), (T{"s", "", "", "", ""}));
  EXPECT_EQ(componentsAsStrings("a/b:c?d?e#f#g"),
            (T{nullopt, nullopt, "a/b:c", "d?e", "f#g"}));
  EXPECT_EQ(componentsAsStrings(":a"),
            (T{nullopt, nullopt, ":a", nullopt, nullopt}));
  EXPECT_EQ(componentsAsStrings("//a:1/b"),
            (T{nullopt, "a:1", "/b", nullopt, nullopt}));
  EXPECT_EQ(componentsAsStrings("urn:isbn:1"),
            (T{"urn", nullopt, "isbn:1", nullopt, nullopt}));
  // Every string can be split, also one that contains newlines.
  EXPECT_EQ(componentsAsStrings("a\nb:/\n/c\n?d\n#e\n"),
            (T{"a\nb", nullopt, "/\n/c\n", "d\n", "e\n"}));
  EXPECT_EQ(componentsAsStrings("s://\n"),
            (T{"s", "\n", "", nullopt, nullopt}));

  // Very long components must not overflow the stack (the regex is evaluated
  // by a backtracking engine that uses the system stack).
  std::string longPart(1'000'000, 'a');
  auto longIri = absl::StrCat("s://", longPart, "/", longPart, "?", longPart,
                              "#", longPart);
  EXPECT_EQ(
      componentsAsStrings(longIri),
      (T{"s", longPart, absl::StrCat("/", longPart), longPart, longPart}));
}

// Test that `isValidIriReference` accepts IRI references that match the
// grammar of RFC 3987, including IPv6/IPvFuture hosts and non-ASCII characters.
TEST(ParsedIri, ValidIriReferences) {
  for (std::string_view iri : {
           "",
           "http://example.com",
           "http://example.com/",
           "http://example.com/a/b;c=d?e=f&g=h#i",
           "https://user:pass@example.com:8080/path",
           "http://example.com:/",
           "http://@example.com",
           "http:",
           "http:a:b",
           "http:/a",
           "urn:isbn:0451450523",
           "mailto:John.Doe@example.com",
           "a+b-c.d:e",
           "relative/path",
           "/absolute/path",
           "//authority/path",
           "?query",
           "#fragment",
           "a/b:c",
           ".",
           "..",
           "./a:b",
           "a/%20/%aF",
           "!$&'()*+,;=-._~@/:@",
           "a?/?:@#/?:@",
           // IPv4, IPv6 and IPvFuture.
           "http://127.0.0.1/",
           "http://256.0.0.1/",  // Not an IPv4address, but a valid ireg-name.
           "http://[::]/",
           "http://[::1]:80/",
           "http://[1:2:3:4:5:6:7:8]/",
           "http://[1:2:3:4:5:6:1.2.3.4]/",
           "http://[1::]/",
           "http://[1::8]/",
           "http://[1:2:3:4:5:6:7::]/",
           "http://[::2:3:4:5:6:7:8]/",
           "http://[1::1.2.3.4]/",
           "http://[::ffff:192.168.0.1]/",
           "http://[aBcD::eF01]/",
           "http://[v1.a]/",
           "http://[V1F.a:b!]/",
       }) {
    EXPECT_TRUE(isValidIriReference(iri)) << iri;
  }
}

// Test that `isValidIriReference` accepts the non-ASCII characters that
// RFC 3987 allows. Without ICU (`QLEVER_NO_UNICODE`), only ASCII is supported,
// so they are rejected.
TEST(ParsedIri, ValidNonAsciiIriReferences) {
  for (std::string_view iri : {
           "http://ex/escé",
           "escé",
           "http://exämple.com/",
           "http://üser@example.com/",
           "http://example.com/?\xEE\x80\x80",  // U+E000 (iprivate) in query.
           "http://example.com/\xF0\x90\x80\x80",  // U+10000.
           "http://example.com/\xF3\xA1\x80\x80",  // U+E1000.
           "http://example.com/\xEF\xBF\xAF",      // U+FFEF.
           "http://example.com/\xC2\xA0",          // U+00A0.
           "http://example.com/日本語#日本語",
       }) {
    EXPECT_EQ(isValidIriReference(iri), ad_utility::useICUDefault) << iri;
  }
}

// Test that `isValidIriReference` rejects IRI references that violate the
// grammar of RFC 3987.
TEST(ParsedIri, InvalidIriReferences) {
  for (std::string_view iri : {
           "a b",
           " ",
           "<",
           ">",
           "a\"b",
           "a{b",
           "a}b",
           "a|b",
           "a\\b",
           "a^b",
           "a`b",
           "a\tb",
           "a%",
           "a%2",
           "a%zz",
           "a%g0",
           "a%0g",
           "#a#b",
           "a[b",
           "a]b",
           "?a[",
           // Invalid scheme, which then makes the first segment invalid.
           "1a:b",
           "+a:b",
           "a_b:c",
           ":a",
           "://a",
           "!$&'()*+,;=-._~:@/",  // The first segment contains a colon.
           // Invalid authorities.
           "http://a b/",
           "http://a@b@c/",
           "http://a b@c/",
           "http://a[@c/",
           "http://a:b:c/",
           "http://a:8a/",
           "http://a/[",
           "http://[",
           "http://[]/",
           "http://[::1/",
           "http://[::1]a/",
           "http://[1]/",
           "http://[:1]/",
           "http://[1:]/",
           "http://[1:::2]/",
           "http://[1::2::3]/",
           "http://[1:2:3:4:5:6:7]/",
           "http://[1:2:3:4:5:6:7:8:9]/",
           "http://[1:2:3:4:5:6:7::8]/",
           "http://[1::2:3:4:5:6:7:8]/",
           "http://[12345::]/",
           "http://[g::]/",
           "http://[1.2.3.4::]/",
           "http://[::1.2.3.4:1]/",
           "http://[::1.2.3]/",
           "http://[::1.2.3.4.5]/",
           "http://[::256.1.1.1]/",
           "http://[::01.1.1.1]/",
           "http://[v.a]/",
           "http://[v1.]/",
           "http://[v1a]/",
           "http://[vg.a]/",
           "http://[v1.%20]/",
           "http://[v1.ä]/",
           // Invalid non-ASCII characters.
           "http://example.com/\xC2\x80",          // U+0080 (control).
           "http://example.com/\xEE\x80\x80",      // U+E000 (iprivate).
           "http://example.com/#\xEE\x80\x80",     // U+E000 (iprivate).
           "http://\xEE\x80\x80/",                 // U+E000 (iprivate).
           "http://example.com/\xEF\xBF\xBE",      // U+FFFE.
           "http://example.com/\xEF\xB7\x90",      // U+FDD0.
           "http://example.com/\xF0\x9F\xBF\xBE",  // U+1FFFE.
           "http://example.com/\xF3\xA0\x80\x80",  // U+E0000.
           "http://example.com/\xF3\xB0\x80\x80",  // U+F0000 (iprivate).
           // Ill-formed UTF-8.
           "http://example.com/\xC3",
           "http://example.com/\xC3\x28",
           "http://example.com/\xC0\xA9",          // Overlong.
           "http://example.com/\xE0\x82\xA9",      // Overlong.
           "http://example.com/\xED\xA0\x80",      // Surrogate.
           "http://example.com/\xF4\x90\x80\x80",  // Larger than U+10FFFF.
           "http://example.com/\xFF",
           "http://example.com/\x80",
           "\xC3",
       }) {
    EXPECT_FALSE(isValidIriReference(iri)) << iri;
  }
  EXPECT_FALSE(isValidIriReference(std::string_view{"a\0b", 3}));
}

// Test that `isValidIri` accepts exactly the valid IRI references that have a
// scheme.
TEST(ParsedIri, ValidIris) {
  EXPECT_TRUE(isValidIri("http://example.com/a#b"));
  EXPECT_TRUE(isValidIri("urn:isbn:0451450523"));
  EXPECT_TRUE(isValidIri("http:"));
  // Valid IRI references, but relative.
  EXPECT_FALSE(isValidIri(""));
  EXPECT_FALSE(isValidIri("a/b"));
  EXPECT_FALSE(isValidIri("//example.com/a"));
  EXPECT_FALSE(isValidIri("#frag"));
  // Not even valid IRI references.
  EXPECT_FALSE(isValidIri("http://example.com/a b"));
  EXPECT_FALSE(isValidIri("1http://example.com/"));
  EXPECT_FALSE(isValidIri("http://example.com/%zz"));
}

// Test that `removeDotSegments` interprets the segments `.` and `..` of a path
// as specified in RFC 3986, section 5.2.4.
TEST(ParsedIri, RemoveDotSegments) {
  // The two examples from RFC 3986, section 5.2.4.
  EXPECT_EQ(removeDotSegments("/a/b/c/./../../g"), "/a/g");
  EXPECT_EQ(removeDotSegments("mid/content=5/../6"), "mid/6");

  EXPECT_EQ(removeDotSegments(""), "");
  EXPECT_EQ(removeDotSegments("."), "");
  EXPECT_EQ(removeDotSegments(".."), "");
  EXPECT_EQ(removeDotSegments("./"), "");
  EXPECT_EQ(removeDotSegments("../"), "");
  EXPECT_EQ(removeDotSegments("/."), "/");
  EXPECT_EQ(removeDotSegments("/.."), "/");
  EXPECT_EQ(removeDotSegments("/../../a"), "/a");
  EXPECT_EQ(removeDotSegments("/a/b/.."), "/a/");
  EXPECT_EQ(removeDotSegments("/a/b/."), "/a/b/");
  EXPECT_EQ(removeDotSegments("a/.."), "/");
  EXPECT_EQ(removeDotSegments("/a/.b/..c/b."), "/a/.b/..c/b.");
  // A last segment that only starts with dots is not a dot segment.
  EXPECT_EQ(removeDotSegments("/a/.hidden"), "/a/.hidden");
  EXPECT_EQ(removeDotSegments("/a/..hidden"), "/a/..hidden");
  EXPECT_EQ(removeDotSegments("/a//../b"), "/a/b");
  // Percent-encoded dots are not dot segments (no normalization).
  EXPECT_EQ(removeDotSegments("/a/%2E%2E/b"), "/a/%2E%2E/b");
}

// Test that `mergePaths` appends a relative path to the "directory" of the
// base path.
TEST(ParsedIri, MergePaths) {
  auto merge = [](std::string_view base, std::string_view path) {
    return mergePaths(splitIriReference(base), path);
  };
  EXPECT_EQ(merge("http://a", "g"), "/g");
  EXPECT_EQ(merge("http://a/b/c", "g"), "/b/g");
  EXPECT_EQ(merge("http://a/b/c/", "g"), "/b/c/g");
  EXPECT_EQ(merge("s:abc", "g"), "g");
  EXPECT_EQ(merge("s:a/bc", "g"), "a/g");
  EXPECT_EQ(merge("s:", "g"), "g");
}

// Test that `recompose` is the inverse of `splitIriReference`.
TEST(ParsedIri, Recompose) {
  for (std::string_view iri :
       {"", "s:", "s://", "s://?#", "//a/b", "s:a?q#f", "s://a:1/b/c?d#e"}) {
    EXPECT_EQ(recompose(splitIriReference(iri)), iri);
  }
}

// Test `resolveIri` for the normal examples from RFC 3986, section 5.4.1.
TEST(ParsedIri, ResolveUriRfc3986NormalExamples) {
  std::string_view base = "http://a/b/c/d;p?q";
  auto r = [base](std::string_view reference) {
    return resolve(base, reference);
  };
  EXPECT_EQ(r("g:h"), "g:h");
  EXPECT_EQ(r("g"), "http://a/b/c/g");
  EXPECT_EQ(r("./g"), "http://a/b/c/g");
  EXPECT_EQ(r("g/"), "http://a/b/c/g/");
  EXPECT_EQ(r("/g"), "http://a/g");
  EXPECT_EQ(r("//g"), "http://g");
  EXPECT_EQ(r("?y"), "http://a/b/c/d;p?y");
  EXPECT_EQ(r("g?y"), "http://a/b/c/g?y");
  EXPECT_EQ(r("#s"), "http://a/b/c/d;p?q#s");
  EXPECT_EQ(r("g#s"), "http://a/b/c/g#s");
  EXPECT_EQ(r("g?y#s"), "http://a/b/c/g?y#s");
  EXPECT_EQ(r(";x"), "http://a/b/c/;x");
  EXPECT_EQ(r("g;x"), "http://a/b/c/g;x");
  EXPECT_EQ(r("g;x?y#s"), "http://a/b/c/g;x?y#s");
  EXPECT_EQ(r(""), "http://a/b/c/d;p?q");
  EXPECT_EQ(r("."), "http://a/b/c/");
  EXPECT_EQ(r("./"), "http://a/b/c/");
  EXPECT_EQ(r(".."), "http://a/b/");
  EXPECT_EQ(r("../"), "http://a/b/");
  EXPECT_EQ(r("../g"), "http://a/b/g");
  EXPECT_EQ(r("../.."), "http://a/");
  EXPECT_EQ(r("../../"), "http://a/");
  EXPECT_EQ(r("../../g"), "http://a/g");
}

// Test `resolveIri` for the abnormal examples from RFC 3986, section 5.4.2.
TEST(ParsedIri, ResolveUriRfc3986AbnormalExamples) {
  std::string_view base = "http://a/b/c/d;p?q";
  auto r = [base](std::string_view reference) {
    return resolve(base, reference);
  };
  EXPECT_EQ(r("../../../g"), "http://a/g");
  EXPECT_EQ(r("../../../../g"), "http://a/g");

  EXPECT_EQ(r("/./g"), "http://a/g");
  EXPECT_EQ(r("/../g"), "http://a/g");
  EXPECT_EQ(r("g."), "http://a/b/c/g.");
  EXPECT_EQ(r(".g"), "http://a/b/c/.g");
  EXPECT_EQ(r("g.."), "http://a/b/c/g..");
  EXPECT_EQ(r("..g"), "http://a/b/c/..g");

  EXPECT_EQ(r("./../g"), "http://a/b/g");
  EXPECT_EQ(r("./g/."), "http://a/b/c/g/");
  EXPECT_EQ(r("g/./h"), "http://a/b/c/g/h");
  EXPECT_EQ(r("g/../h"), "http://a/b/c/h");
  EXPECT_EQ(r("g;x=1/./y"), "http://a/b/c/g;x=1/y");
  EXPECT_EQ(r("g;x=1/../y"), "http://a/b/c/y");

  EXPECT_EQ(r("g?y/./x"), "http://a/b/c/g?y/./x");
  EXPECT_EQ(r("g?y/../x"), "http://a/b/c/g?y/../x");
  EXPECT_EQ(r("g#s/./x"), "http://a/b/c/g#s/./x");
  EXPECT_EQ(r("g#s/../x"), "http://a/b/c/g#s/../x");

  // We are a strict parser.
  EXPECT_EQ(r("http:g"), "http:g");
}

// Test `resolveIri` for bases without an authority or with an empty path, and
// that neither normalization nor special treatment of non-ASCII characters is
// applied.
TEST(ParsedIri, ResolveUriSpecialCases) {
  // A base without an authority.
  EXPECT_EQ(resolve("urn:a/b", "c"), "urn:a/c");
  EXPECT_EQ(resolve("urn:ab", "c"), "urn:c");
  EXPECT_EQ(resolve("urn:ab", "?q"), "urn:ab?q");
  // A base with an authority and an empty path.
  EXPECT_EQ(resolve("http://a", "g"), "http://a/g");
  EXPECT_EQ(resolve("http://a?q", ""), "http://a?q");
  // The fragment of the base is never used.
  EXPECT_EQ(resolve("http://a/b#f", ""), "http://a/b");
  EXPECT_EQ(resolve("http://a/b#f", "#g"), "http://a/b#g");
  // Dot segments are also removed from absolute IRI references.
  EXPECT_EQ(resolve("http://a/b", "http://x/y/../z/./w"), "http://x/z/w");
  EXPECT_EQ(resolve("http://a/b", "//x/../y"), "http://x/y");
  // No normalization (RFC 3986, sections 6.2.2 and 6.2.3) is applied.
  EXPECT_EQ(resolve("HTTP://A:80/b/", "%2E%2E/%7e/%c3%A4"),
            "HTTP://A:80/b/%2E%2E/%7e/%c3%A4");
  EXPECT_EQ(resolve("http://example.com/abc/def/", "%2E%2E/xyz"),
            "http://example.com/abc/def/%2E%2E/xyz");
  // Non-ASCII characters are treated like unreserved characters (RFC 3987,
  // section 6.5).
  EXPECT_EQ(resolve("http://ex/", "escé"), "http://ex/escé");
  EXPECT_EQ(resolve("http://ex/", "http://ex/escé"), "http://ex/escé");
  EXPECT_EQ(resolve("http://ex/ä/ö", "../ü?ß#€"), "http://ex/ü?ß#€");
  EXPECT_EQ(resolve("http://exä/", "/a"), "http://exä/a");
}

// Test that IRI references that are not valid according to RFC 3987 are
// resolved leniently: their components are determined by the regex from RFC
// 3986, appendix B, and the invalid characters are kept as they are.
TEST(ParsedIri, ResolveInvalidReference) {
  std::string_view base = "http://example.org/a/b";
  EXPECT_EQ(resolve(base, "a b"), "http://example.org/a/a b");
  EXPECT_EQ(resolve(base, "../x%zz/./y"), "http://example.org/x%zz/y");
  EXPECT_EQ(resolve(base, "a\\b|c^d`e{f}\"g"),
            "http://example.org/a/a\\b|c^d`e{f}\"g");
  EXPECT_EQ(resolve(base, "?q#f#g"), "http://example.org/a/b?q#f#g");
  EXPECT_EQ(resolve(base, "http://[::1/../x"), "http://[::1/x");
  // A "scheme" that is not valid is still a scheme for the regex, so the
  // reference is absolute.
  EXPECT_EQ(resolve(base, "a b:c"), "a b:c");
  // A base IRI that is not valid can still be used.
  EXPECT_EQ(resolve("http://ex ample/a b/c", "d"), "http://ex ample/a b/d");
}

// Test that `resolveIri` throws if the base IRI has no scheme.
TEST(ParsedIri, ResolveRelativeBase) {
  AD_EXPECT_THROW_WITH_MESSAGE(
      ParsedIri("relative/base").resolveIri("path"),
      ::testing::HasSubstr("Is the base IRI absolute?"));
}
