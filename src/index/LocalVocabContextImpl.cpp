// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "index/LocalVocabContextImpl.h"

#include "index/LocalVocabEntry.h"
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
std::string_view LocalVocabContextImpl::getWordOfId(Id id,
                                                    std::string& buffer) const {
  switch (id.getDatatype()) {
    case Datatype::VocabIndex:
      buffer = (*vocabulary_)[id.getVocabIndex()];
      return buffer;
    case Datatype::LocalVocabIndex:
      return id.getLocalVocabIndex()->toStringRepresentation();
    case Datatype::SecondaryVocabIndex:
      AD_CORRECTNESS_CHECK(
          hasSecondaryVocabulary(),
          "Encountered an `Id` of a secondary vocabulary, but the index has no "
          "secondary vocabulary");
      return (**secondaryVocab_)[id.getSecondaryVocabIndex()];
    default:
      AD_FAIL();
  }
}

// _____________________________________________________________________________
int LocalVocabContextImpl::compareIdsSemantically(Id a, Id b) const {
  // The indices of the main vocabulary are already in the semantic order, so
  // skip the lookup of the words.
  if (a.getDatatype() == Datatype::VocabIndex &&
      b.getDatatype() == Datatype::VocabIndex) {
    auto indexA = a.getVocabIndex();
    auto indexB = b.getVocabIndex();
    return indexA < indexB ? -1 : (indexB < indexA ? 1 : 0);
  }
  std::string bufferA;
  std::string bufferB;
  return compareWordsSemantically(getWordOfId(a, bufferA),
                                  getWordOfId(b, bufferB));
}

// _____________________________________________________________________________
auto LocalVocabContextImpl::getSemanticPositionInMainVocab(Id id) const
    -> VocabBounds {
  // A word of the main vocabulary is stored at exactly the position of its
  // `Id`, so skip the lookup.
  if (id.getDatatype() == Datatype::VocabIndex) {
    auto index = id.getVocabIndex();
    return {index, VocabIndex::make(index.get() + 1)};
  }
  std::string buffer;
  return getPositionOfWord(getWordOfId(id, buffer));
}

// _____________________________________________________________________________
bool LocalVocabContextImpl::hasSecondaryVocabulary() const {
  return *secondaryVocab_ != nullptr;
}

// _____________________________________________________________________________
uint8_t LocalVocabContextImpl::getSubVocabularyOfWord(
    std::string_view word) const {
  // The only split vocabulary is the one with a `GeoVocabulary` for the WKT
  // literals (see `SplitGeoVocabulary`).
  return vocabulary_->isGeoInfoAvailable()
             ? detail::splitVocabulary::GeoSplitFunc{}(word)
             : 0;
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
  return (*encodedIriManager_)->encode(word);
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
