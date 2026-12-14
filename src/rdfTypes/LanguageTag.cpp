// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "rdfTypes/LanguageTag.h"

#include <atomic>

#include "util/Exception.h"

namespace ad_utility::triple_component {

namespace {
std::atomic<bool> lowercaseLanguageTagsFlag = false;
}  // namespace

// ____________________________________________________________________________
void setLowercaseLanguageTags(bool lowercaseLanguageTags) {
  lowercaseLanguageTagsFlag.store(lowercaseLanguageTags,
                                  std::memory_order_relaxed);
}

// ____________________________________________________________________________
bool lowercaseLanguageTags() {
  return lowercaseLanguageTagsFlag.load(std::memory_order_relaxed);
}

// ____________________________________________________________________________
void lowercaseLanguageTagInPlace(std::string& storage, size_t begin,
                                 size_t end) {
  if (!lowercaseLanguageTags()) {
    return;
  }
  AD_CORRECTNESS_CHECK(begin <= end && end <= storage.size());
  for (size_t i = begin; i < end; ++i) {
    char& c = storage[i];
    if (c >= 'A' && c <= 'Z') {
      c = static_cast<char>(c - 'A' + 'a');
    }
  }
}

// ____________________________________________________________________________
void lowercaseLanguageTagOfStringRepresentation(std::string& representation) {
  if (!lowercaseLanguageTags() || representation.empty()) {
    return;
  }
  if (representation.front() == '"') {
    size_t endOfContent = representation.rfind('"');
    if (endOfContent + 1 < representation.size() &&
        representation[endOfContent + 1] == '@') {
      lowercaseLanguageTagInPlace(representation, endOfContent + 2,
                                  representation.size());
    }
  } else if (representation.front() == '@') {
    size_t endOfTag = representation.find('@', 1);
    if (endOfTag != std::string::npos) {
      lowercaseLanguageTagInPlace(representation, 1, endOfTag);
    }
  }
}

}  // namespace ad_utility::triple_component
