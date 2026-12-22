// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_LOCALVOCABCONTEXTIMPL_H
#define QLEVER_SRC_INDEX_LOCALVOCABCONTEXTIMPL_H

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "global/Id.h"
#include "index/LocalVocabContext.h"
#include "index/vocabulary/EncodedIriManager.h"
#include "index/vocabulary/SecondaryVocabulary.h"
#include "index/vocabulary/Vocabulary.h"
#include "util/BlankNodeManager.h"

// The only implementation of the `LocalVocabContext` interface. It stores
// exactly the three things that the interface needs, and in particular does not
// depend on the `IndexImpl` that owns it.
//
// NOTE: There must be exactly one instance of this per index, see
// `LocalVocabContext.h`.
class LocalVocabContextImpl : public LocalVocabContext {
 private:
  using BlankNodeManagerPtr = std::unique_ptr<ad_utility::BlankNodeManager>;

  using SecondaryVocabularyPtr = std::shared_ptr<const SecondaryVocabulary>;

  using EncodedIriManagerPtr = std::shared_ptr<const EncodedIriManager>;

  const RdfsVocabulary* vocabulary_;
  // NOTE: This is a pointer to the owning `std::shared_ptr` and not to the
  // manager itself, because the final manager is only set while the index is
  // being read or built, after this object has been constructed. It doesn't
  // change anymore once the index is ready to be queried.
  const EncodedIriManagerPtr* encodedIriManager_;
  // NOTE: This is a pointer to the owning `std::unique_ptr` and not to the
  // manager itself, because the manager is only created while the index is
  // being read, long after this object has been constructed.
  const BlankNodeManagerPtr* blankNodeManager_;
  // NOTE: This also is a pointer to the owning smart pointer, because the
  // secondary vocabulary is only set while the index is being read, see
  // `IndexImpl::secondaryVocab()`.
  const SecondaryVocabularyPtr* secondaryVocab_;

 public:
  LocalVocabContextImpl(const RdfsVocabulary* vocabulary,
                        const EncodedIriManagerPtr* encodedIriManager,
                        const BlankNodeManagerPtr* blankNodeManager,
                        const SecondaryVocabularyPtr* secondaryVocab)
      : vocabulary_{vocabulary},
        encodedIriManager_{encodedIriManager},
        blankNodeManager_{blankNodeManager},
        secondaryVocab_{secondaryVocab} {}

  int compareWords(std::string_view a, std::string_view b) const override;
  VocabBounds getPositionOfWord(std::string_view word) const override;
  int compareIdsSemantically(Id a, Id b) const override;
  VocabBounds getSemanticPositionInMainVocab(Id id) const override;
  bool hasSecondaryVocabulary() const override;
  uint8_t getSubVocabularyOfWord(std::string_view word) const override;
  std::optional<SecondaryVocabIndex> getSecondaryVocabIndex(
      std::string_view word) const override;
  std::optional<Id> encodeAsId(std::string_view word) const override;
  ad_utility::BlankNodeManager* getBlankNodeManager() const override;
  std::pair<VocabIndex, VocabIndex> getRangeOfIrisInVocabulary() const override;

 private:
  // Return the word of the given `Id`, which has to be of type `VocabIndex`,
  // `LocalVocabIndex`, or `SecondaryVocabIndex`. A word of the main vocabulary
  // possibly has to be read from disk and is then stored in `buffer`, so the
  // result is only valid as long as `buffer` is neither modified nor destroyed.
  std::string_view getWordOfId(Id id, std::string& buffer) const;
};

#endif  // QLEVER_SRC_INDEX_LOCALVOCABCONTEXTIMPL_H
