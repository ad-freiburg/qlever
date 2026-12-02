// Copyright 2016, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors: Johannes Kalmbach <johannes.kalmbach@gmail.com>

#ifndef QLEVER_SRC_INDEX_VOCABULARYONDISK_H
#define QLEVER_SRC_INDEX_VOCABULARYONDISK_H

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "index/vocabulary/VocabularyBinarySearchMixin.h"
#include "index/vocabulary/VocabularyTypes.h"
#include "util/Algorithm.h"
#include "util/ConcurrentFileWriter.h"
#include "util/File.h"
#include "util/Generator.h"
#include "util/IoUringManager.h"
#include "util/Iterators.h"
#include "util/ThreadLocalMember.h"
#include "util/ThreadSafeQueue.h"
#include "util/UninitializedAllocator.h"
#include "util/serializer/Serializer.h"

// On-disk vocabulary of strings. Each entry is a pair of <ID, String>. The IDs
// are ascending, but not (necessarily) contiguous. If the strings are sorted,
// then binary search for a string can be performed.
class VocabularyOnDisk : public VocabularyBinarySearchMixin<VocabularyOnDisk> {
 private:
  // The offset of a word in the underlying file.
  using Offset = uint64_t;
  // The file in which the words are stored.
  ad_utility::File file_;

  // The file in which the offsets of the words are stored. It contains one
  // `Offset` per word, plus a final offset that marks the end of the last
  // word, followed by an `MmapVectorMetaData` trailer at the end of the file
  // that records the number of offsets. The number of words is therefore the
  // number of stored offsets minus one.
  ad_utility::File offsetsFile_;

  // The number of words stored in the vocabulary.
  size_t size_ = 0;

  // The read-ahead state of `operator[]` (see below), one per thread. It is
  // created by `open`, s.t. reopening a vocabulary discards all cached words.
  // It is held via a pointer, because a `ThreadLocalMember` cannot be moved.
  struct ReadAheadState;
  std::unique_ptr<ad_utility::ThreadLocalMember<ReadAheadState>>
      readAheadStates_;

  // Pool of persistent `BatchIoManager`s for `lookupBatch`.
  mutable std::unique_ptr<ad_utility::data_structures::ThreadSafeQueue<
      std::unique_ptr<ad_utility::BatchManagerBase>>>
      ioManagers_;

  // This suffix is appended to the filename of the main file, in order to get
  // the name for the file in which IDs and offsets are stored.
  static constexpr std::string_view offsetSuffix_ = ".offsets";

 public:
  // A helper class that is used to build a vocabulary word by word.
  // Each call to `operator()` adds the next word to the vocabulary.
  // At the end, the `finish()` method can be called. Note that `finish`
  // is also implicitly called by the destructor, but doing so implicitly
  // releases resources earlier and is cleaner in case of exceptions.
  class WordWriter : public WordWriterBase {
   private:
    ad_utility::File file_;
    ad_utility::File offsetsFile_;
    uint64_t currentOffset_ = 0;
    uint64_t numWords_ = 0;
    // The writers of the two files for the blocks (see `writeBlockAt`), which
    // are created with the first block.
    std::unique_ptr<ad_utility::ConcurrentFileWriter> blocksWriter_;
    std::unique_ptr<ad_utility::ConcurrentFileWriter> offsetsOfBlocksWriter_;

   public:
    // Constructor, used by `VocabularyOnDisk::wordWriter`.
    explicit WordWriter(const std::string& filename);
    // Add the next word to the vocabulary and return its index.
    uint64_t operator()(std::string_view word, bool isExternalDummy) override;

    // The bulk path of the `VocabularyInternalExternal::BlockWriter`, which
    // has exactly the same result as adding the words one by one: first
    // reserve the range of the files for a `block` (which has to hold the
    // next words of the vocabulary, see `WordBlock::firstPosition_`), which
    // returns the offset of its data in the file and has to be called in the
    // order of the blocks, then write the block at that offset, which is
    // thread-safe and may happen in any order (the blocks are written with
    // an `ad_utility::ConcurrentFileWriter`, so that the writes of many
    // threads do not wait for each other). All the writes have to be complete
    // before `finish()`. After the first block, no more words may be added
    // one by one.
    //
    // NOTE: The `VocabularyOnDisk` has no `BlockWriter` of its own, because it
    // is only used as the external part of the `VocabularyInternalExternal`,
    // whose `BlockWriter` calls these two functions directly.
    uint64_t reserveBlock(const WordBlock& block);
    void writeBlockAt(const WordBlock& block, uint64_t dataOffset) const;

    ~WordWriter() override;

   private:
    // Finish the writing. After this no more calls to `operator()` are allowed.
    void finishImpl() override;
  };

  // The words are stored under the base filename itself, the IDs and offsets
  // in an additional file (see `offsetSuffix_`).
  static FileSuffixes fileSuffixes() {
    return {"", std::string{offsetSuffix_}};
  }

  // Open the vocabulary from file. It must have been previously written to
  // this file via a `WordWriter`.
  void open(const std::string& filename);

  // Return the word that is stored at the index. Throw an exception if `idx >=
  // size`. If a thread looks up words (nearly) sequentially, the following
  // words are read ahead and cached per thread, which is much cheaper than two
  // small `pread`s per word (see `VOCABULARY_READ_AHEAD_MAX_GAP` and the
  // following constants).
  std::string operator[](uint64_t idx) const;

  // Efficient iteration over all words in the vocabulary, in order, yielded as
  // `IndexAndWord`s (the word as a `string_view` together with its index).
  // Internally the words are read in batches, each produced by two large
  // sequential reads (offsets and word data). This is much faster than looking
  // up the words one at a time via `operator[]`, which performs two small
  // `pread`s and allocates a string per word. A batch is bounded both in the
  // number of words and in the number of bytes of word data it holds (but
  // always contains at least one word, even if that word alone exceeds the byte
  // limit).
  VocabularyScanRange scanAll() const;

  //____________________________________________________________________________
  VocabBatchLookupResult lookupBatch(ql::span<const size_t> indices) const;

  //____________________________________________________________________________
  VocabLookupOutput lookupBatchesStreamed(
      VocabLookupInput rangeOfIndexBatches) const;

  // Get the number of words in the vocabulary.
  size_t size() const { return size_; }

  // Default constructor for an empty vocabulary.
  VocabularyOnDisk();

  // `VocabularyOnDisk` is movable, but not copyable. The special member
  // functions are defined in the `.cpp` file, where `ReadAheadState` is a
  // complete type.
  VocabularyOnDisk(VocabularyOnDisk&&) noexcept;
  VocabularyOnDisk& operator=(VocabularyOnDisk&&) noexcept;
  ~VocabularyOnDisk();

  // The offset of a word in `file_` and its size in number of bytes.
  struct OffsetAndSize {
    uint64_t offset_;
    uint64_t size_;
  };

  // The `Accessor` for the `IteratorForAccessOperator` class below.
  struct Accessor {
    template <typename Voc>
    constexpr auto operator()(const Voc& vocabulary, uint64_t index) const {
      return vocabulary[index];
    }
  };
  // Const random access iterators, implemented via the
  // `IteratorForAccessOperator` template.
  using const_iterator =
      ad_utility::IteratorForAccessOperator<VocabularyOnDisk, Accessor>;
  const_iterator begin() const { return {this, 0}; }
  const_iterator end() const { return {this, size()}; }

  // Convert an iterator to the corresponding `WordAndIndex`. Needed for the
  // Mixin base class
  WordAndIndex iteratorToWordAndIndex(const_iterator it) const {
    if (it == end()) {
      return WordAndIndex::end();
    } else {
      return {*it, static_cast<uint64_t>(it - begin())};
    }
  }

  // Generic serialization support.
  AD_SERIALIZE_FRIEND_FUNCTION(VocabularyOnDisk) {
    (void)serializer;
    (void)arg;
    throw std::runtime_error(
        "Generic serialization is not implemented for VocabularyOnDisk.");
  }

 private:
  // Get the `OffsetAndSize` for the element with the `idx`. Return
  // `std::nullopt` if `idx` is not contained in the vocabulary.
  OffsetAndSize getOffsetAndSize(uint64_t idx) const;

  // Read the offsets of the words
  // `first, first + 1, ..., first + offsetsOut.size() - 1` into `offsetsOut`
  // with a single read.
  void readConsecutiveOffsets(uint64_t first,
                              ql::span<Offset> offsetsOut) const;

  // Read the bytes `[beginOffset, endOffset)` of `file_`, i.e. the data of the
  // consecutive words between these offsets, into `dataOut` with a single read.
  void readConsecutiveWordBatch(
      Offset beginOffset, Offset endOffset,
      ad_utility::UninitializedVector<char>& dataOut) const;

  // Read the word at the `idx` with two small reads (its offsets and its data).
  std::string readWord(uint64_t idx) const;

  // NOTE: `ReadAheadState` (declared above), the read-ahead state of
  // `operator[]` for a single thread, is defined and used only in the `.cpp`
  // file. It is a nested class and not a class in an anonymous namespace of
  // the `.cpp` file, because a nested class is a member of `VocabularyOnDisk`
  // and can therefore use its private members (`readWord`,
  // `readConsecutiveOffsets`, `readConsecutiveWordBatch`).

  // Helper for `scanAll`: return a lazy input range that reads the word offsets
  // from the `.offsets` file in batches of at most
  // `VOCABULARY_SCAN_MAX_WORDS_PER_BATCH` words. Each element is a span over
  // the offsets of one batch, with one trailing entry marking the end of the
  // last word.
  auto readOffsetsInBatches() const;

  // Helper for `scanAll`: given the `offsets` of a single chunk of words (a
  // span over the chunk's offsets, with one trailing entry marking the end of
  // the last word), return a lazy input range that yields each word of the
  // chunk as a `string_view`, reading the word data from disk in sub-batches of
  // at most `VOCABULARY_SCAN_MAX_WORD_DATA_PER_BATCH` bytes. The return type is
  // deduced, so this function can only be used within `VocabularyOnDisk.cpp`.
  auto chunkToWords(ql::span<const uint64_t> offsets) const;

  // A word's start offset and the start offset of the following word (which
  // marks the end of the word), stored contiguously in the `.offsets` file.
  struct OffsetPair {
    uint64_t offset_;
    uint64_t nextOffset_;
  };

  // Phase 1 of `lookupBatch`: for each requested index, read its `OffsetPair`
  // (16 bytes) from the `.offsets` file in a single batched read via `manager`.
  std::vector<OffsetPair> readOffsetPairs(ad_utility::BatchManagerBase& manager,
                                          ql::span<const size_t> indices) const;

  // Phase 2 of `lookupBatch`: given the `offsetPairs` from phase 1, read the
  // string data from `file_` into one contiguous buffer in a single batched
  // read via `manager`, and return it as a `VocabBatchLookupResult`.
  VocabBatchLookupResult readStrings(
      ad_utility::BatchManagerBase& manager,
      ql::span<const OffsetPair> offsetPairs) const;
};

#endif  // QLEVER_SRC_INDEX_VOCABULARYONDISK_H
