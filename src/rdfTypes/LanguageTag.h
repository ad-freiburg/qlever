// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_RDFTYPES_LANGUAGETAG_H
#define QLEVER_SRC_RDFTYPES_LANGUAGETAG_H

#include <string>

namespace ad_utility::triple_component {

// Language tags are case-insensitive (BCP 47), so QLever stores them in
// lowercase, such that for example `"x"@en-GB` and `"x"@en-gb` are the same
// literal. Indexes built before this was introduced may contain language tags
// that are not lowercase, which a lowercased query term would then no longer
// match. The process-wide flag below is therefore only set if the loaded (or
// currently built) index has lowercase language tags, see
// `LOWERCASE_LANGUAGE_TAGS_KEY`.
//
// TODO<RobinTF> Drop this flag and always lowercase as soon as we make the
// next breaking change to the index format.
void setLowercaseLanguageTags(bool lowercaseLanguageTags);
bool lowercaseLanguageTags();

// If `lowercaseLanguageTags()` is set, convert the ASCII letters of
// `storage[begin, end)`, which must be a language tag, to lowercase in place.
// Language tags consist of ASCII letters, digits and hyphens only, so no
// Unicode case conversion is needed. Nothing is allocated, and a tag that is
// already lowercase (the common case) is only read.
void lowercaseLanguageTagInPlace(std::string& storage, size_t begin,
                                 size_t end);

// Like `lowercaseLanguageTagInPlace`, but for the language tag (if any) of the
// internal string representation of a literal (`"x"@en-GB`) or of an IRI with
// a language tag (`@en-GB@<p>`).
void lowercaseLanguageTagOfStringRepresentation(std::string& representation);

}  // namespace ad_utility::triple_component

#endif  // QLEVER_SRC_RDFTYPES_LANGUAGETAG_H
