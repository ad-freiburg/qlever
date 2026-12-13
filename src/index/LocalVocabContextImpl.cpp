// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/LocalVocabContextImpl.h"

#include "util/Exception.h"

// _____________________________________________________________________________
int LocalVocabContextImpl::compareWords(std::string_view a,
                                        std::string_view b) const {
  return vocabulary_->getCaseComparator().compare(a, b,
                                                  LocaleManager::Level::TOTAL);
}

// _____________________________________________________________________________
auto LocalVocabContextImpl::getPositionOfWord(std::string_view word) const
    -> VocabBounds {
  return vocabulary_->getPositionOfWord(word);
}

// _____________________________________________________________________________
bool LocalVocabContextImpl::hasSecondaryVocabulary() const {
  return *secondaryVocab_ != nullptr;
}

// _____________________________________________________________________________
bool LocalVocabContextImpl::hasSplitVocabulary() const {
  // The only split vocabulary is the one with a `GeoVocabulary` for the WKT
  // literals.
  return vocabulary_->isGeoInfoAvailable();
}

// _____________________________________________________________________________
std::optional<SecondaryVocabIndex>
LocalVocabContextImpl::getSecondaryVocabIndex(std::string_view word) const {
  if (!hasSecondaryVocabulary()) {
    return std::nullopt;
  }
  return (*secondaryVocab_)->getId(word);
}

// _____________________________________________________________________________
std::optional<Id> LocalVocabContextImpl::encodeAsId(
    std::string_view word) const {
  return encodedIriManager_->encode(word);
}

// _____________________________________________________________________________
ad_utility::BlankNodeManager* LocalVocabContextImpl::getBlankNodeManager()
    const {
  AD_CONTRACT_CHECK(*blankNodeManager_);
  return blankNodeManager_->get();
}

// _____________________________________________________________________________
std::pair<VocabIndex, VocabIndex>
LocalVocabContextImpl::getRangeOfIrisInVocabulary() const {
  return vocabulary_->getRangeOfIris();
}
