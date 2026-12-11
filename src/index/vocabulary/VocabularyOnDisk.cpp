// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach <johannes.kalmbach@gmail.com>

#include "index/vocabulary/VocabularyOnDisk.h"

#include <absl/cleanup/cleanup.h>
#include <absl/functional/bind_front.h>

#include <algorithm>
#include <array>
#include <limits>

#include "global/Constants.h"
#include "util/ExceptionHandling.h"
#include "util/InputRangeUtils.h"
#include "util/Iterators.h"
#include "util/MmapVector.h"
#include "util/StringUtils.h"
#include "util/Views.h"

using OffsetAndSize = VocabularyOnDisk::OffsetAndSize;

// ____________________________________________________________________________
OffsetAndSize VocabularyOnDisk::getOffsetAndSize(uint64_t i) const {
  AD_CORRECTNESS_CHECK(i < size());
  // Read the offset of the word at index `i` and the offset of the next word
  // (which marks the end of the word at index `i`) in a single `pread`.
  std::array<Offset, 2> offsets{};
  readConsecutiveOffsets(i, offsets);
  return {offsets[0], offsets[1] - offsets[0]};
}

// _____________________________________________________________________________
void VocabularyOnDisk::readConsecutiveOffsets(
    uint64_t first, ql::span<Offset> offsetsOut) const {
  size_t numBytes = offsetsOut.size() * sizeof(Offset);
  auto numBytesRead = offsetsFile_.read(
      offsetsOut.data(), numBytes, static_cast<off_t>(first * sizeof(Offset)));
  // A short read means a truncated or corrupt offsets file.
  AD_CORRECTNESS_CHECK(numBytesRead == static_cast<ssize_t>(numBytes));
}

// _____________________________________________________________________________
void VocabularyOnDisk::readConsecutiveWordBatch(
    Offset beginOffset, Offset endOffset,
    ad_utility::UninitializedVector<char>& dataOut) const {
  dataOut.resize(endOffset - beginOffset);
  auto numBytesRead = file_.read(dataOut.data(), dataOut.size(),
                                 static_cast<off_t>(beginOffset));
  // A short read means a truncated or corrupt data file. The check also
  // guarantees that the uninitialized `dataOut` is completely written.
  AD_CORRECTNESS_CHECK(numBytesRead == static_cast<ssize_t>(dataOut.size()));
}

// _____________________________________________________________________________
std::string VocabularyOnDisk::readWord(uint64_t idx) const {
  auto offsetAndSize = getOffsetAndSize(idx);
  std::string result(offsetAndSize.size_, '\0');
  file_.read(result.data(), offsetAndSize.size_,
             static_cast<off_t>(offsetAndSize.offset_));
  return result;
}

namespace {
// Given the `offsets` of a chunk of words and a starting position `first`
// within that chunk, return how many words starting at `first` can be read into
// a single data buffer without their combined size exceeding the `limit`, but
// always at least one word, even if that single word is larger than the limit
// (a word must not be split).
size_t numWordsWithinLimit(
    ql::span<const uint64_t> offsets, size_t first,
    ad_utility::MemorySize limit = VOCABULARY_SCAN_MAX_WORD_DATA_PER_BATCH) {
  // Common case: all remaining words of the chunk fit. Checking this first
  // (i.e. looking at the end right away) avoids a search in the expected case
  // where a whole batch of words comfortably fits within the limit.
  if (offsets.back() - offsets[first] <= limit.getBytes()) {
    return offsets.size() - 1 - first;
  }
  // Otherwise binary-search for the largest prefix that fits. `offsets` is
  // ascending, so the number of words that fit is the number of offsets in
  // `[first, total]` that are `<= offsets[first] + limit`, minus one.
  uint64_t threshold = offsets[first] + limit.getBytes();
  auto begin = offsets.begin() + first;
  auto it = std::upper_bound(begin, offsets.end(), threshold);
  size_t numFit = static_cast<size_t>(it - begin) - 1;
  return std::max<size_t>(numFit, 1);
}

// Turn the offsets of a chunk of words into an input range of sub-chunks, where
// each sub-chunk contains the offsets of a maximal number of words that can be
// read into a single data buffer without exceeding
// `VOCABULARY_SCAN_MAX_WORD_DATA_PER_BATCH`, but always at least one word, even
// if that single word is larger than the limit (a word must not be split).
auto chunkOffsets(ql::span<const uint64_t> offsets) {
  AD_CORRECTNESS_CHECK(!offsets.empty());
  return ad_utility::InputRangeFromGetCallable{
      [offsets,
       start = size_t{0}]() mutable -> std::optional<ql::span<const uint64_t>> {
        if (start >= offsets.size() - 1) {
          return std::nullopt;
        }
        size_t numWords = numWordsWithinLimit(offsets, start);
        size_t oldBegin = std::exchange(start, start + numWords);
        return offsets.subspan(oldBegin, numWords + 1);
      }};
}

// Map a chunk of offsets to an input range of string views, where each string
// view corresponds to a word in the chunk. The string views are backed by the
// given `data` buffer, which must contain the concatenated string data of all
// words in the chunk, starting at the offset of the first word in the chunk.
auto mapOffsetsToStringViews(ql::span<const uint64_t> offsets,
                             std::string_view data) {
  AD_CORRECTNESS_CHECK(!offsets.empty());
  auto initialStart = offsets.front();
  // `std::views::sliding` is not available in C++20, and also not in range-v3,
  // so we use `zip` with a dropped view instead, which is equivalent to a
  // sliding view of size 2.
  return ::ranges::views::zip(offsets, offsets | ::ranges::views::drop(1)) |
         ql::views::transform([data, initialStart](const auto& pair) {
           auto [begin, end] = pair;
           return std::string_view{data.data() + begin - initialStart,
                                   end - begin};
         });
}

}  // namespace

// The read-ahead state of `VocabularyOnDisk::operator[]` for a single thread
// and a single vocabulary.
struct VocabularyOnDisk::ReadAheadState {
  // The index of the most recent lookup. The initial value is the maximal
  // index, s.t. the first lookup is never sequential (see `nextWindowSize`).
  uint64_t mostRecentIdx_ = std::numeric_limits<uint64_t>::max();
  // The size of the most recent window.
  size_t mostRecentWindowSize_ = 1;
  // The cached words `cachedFirstIdx_, cachedFirstIdx_ + 1, ...`: their
  // offsets (plus the offset after the last word) and their data. Empty if
  // nothing is cached (see `readWindow`).
  uint64_t cachedFirstIdx_ = 0;
  ad_utility::UninitializedVector<Offset> cachedOffsets_;
  ad_utility::UninitializedVector<char> cachedData_;

  // Return the word `idx` of the `vocab`, from the cache if possible. Otherwise
  // read it from disk, together with the following words if the lookups are
  // sequential.
  std::string lookup(const VocabularyOnDisk& vocab, uint64_t idx) {
    bool isCached = isCachedByThisState(idx);
    if (!isCached) {
      size_t windowSize = nextWindowSize(idx);
      isCached = readWindow(vocab, idx, windowSize);
      cachedFirstIdx_ = idx;
      mostRecentWindowSize_ = windowSize;
    }
    mostRecentIdx_ = idx;
    return isCached ? cachedWord(idx) : vocab.readWord(idx);
  }

 private:
  // Return true iff the word `idx` is cached.
  bool isCachedByThisState(uint64_t idx) const {
    return idx >= cachedFirstIdx_ &&
           idx - cachedFirstIdx_ + 1 < cachedOffsets_.size();
  }

  // Return the window size for a lookup of the word `idx` that is not cached:
  // the most recent window size doubled if the lookup is sequential (see
  // `VOCABULARY_READ_AHEAD_MAX_GAP`), else 1.
  size_t nextWindowSize(uint64_t idx) const {
    bool isSequential = idx > mostRecentIdx_ &&
                        idx - mostRecentIdx_ <= VOCABULARY_READ_AHEAD_MAX_GAP;
    return isSequential ? std::min(2 * mostRecentWindowSize_,
                                   VOCABULARY_READ_AHEAD_MAX_WORDS)
                        : 1;
  }

  // Cache the `windowSize` words of the `vocab` starting at `first`, but only
  // up to the end of the vocabulary and `VOCABULARY_READ_AHEAD_MAX_WORD_DATA`
  // bytes of data. If that leaves fewer than two words, cache nothing and
  // return false.
  //
  // NOTE: A single word is cheaper to read via `readWord` (the same two reads,
  // but no extra copy), and a single word above the byte limit would grow the
  // buffers of this thread for good, because they never shrink.
  bool readWindow(const VocabularyOnDisk& vocab, uint64_t first,
                  size_t windowSize) {
    // Unless a window is cached successfully, nothing is cached afterwards. In
    // particular, if a read throws, then partially read offsets must not be
    // mistaken for cached words.
    absl::Cleanup clearUnlessCached = [this]() { cachedOffsets_.clear(); };
    size_t numWords = std::min<size_t>(windowSize, vocab.size() - first);
    if (numWords < 2) {
      return false;
    }
    cachedOffsets_.resize(numWords + 1);
    vocab.readConsecutiveOffsets(first, cachedOffsets_);
    numWords = numWordsWithinLimit(cachedOffsets_, 0,
                                   VOCABULARY_READ_AHEAD_MAX_WORD_DATA);
    if (numWords < 2) {
      return false;
    }
    cachedOffsets_.resize(numWords + 1);
    vocab.readConsecutiveWordBatch(cachedOffsets_.front(),
                                   cachedOffsets_.back(), cachedData_);
    std::move(clearUnlessCached).Cancel();
    return true;
  }

  // Return the word `idx`, which must be cached.
  std::string cachedWord(uint64_t idx) const {
    size_t i = idx - cachedFirstIdx_;
    return std::string(
        cachedData_.data() + (cachedOffsets_[i] - cachedOffsets_.front()),
        cachedOffsets_[i + 1] - cachedOffsets_[i]);
  }
};

// _____________________________________________________________________________
VocabularyOnDisk::VocabularyOnDisk() = default;

// _____________________________________________________________________________
VocabularyOnDisk::VocabularyOnDisk(VocabularyOnDisk&&) noexcept = default;

// _____________________________________________________________________________
VocabularyOnDisk& VocabularyOnDisk::operator=(VocabularyOnDisk&&) noexcept =
    default;

// _____________________________________________________________________________
VocabularyOnDisk::~VocabularyOnDisk() = default;

// _____________________________________________________________________________
std::string VocabularyOnDisk::operator[](uint64_t idx) const {
  AD_CONTRACT_CHECK(idx < size());
  // `getOrCreate` only returns `nullptr` if the values of the
  // `ThreadLocalMember`s of the calling thread were already destroyed because
  // the thread is exiting. This happens e.g. for a lookup in the destructor of
  // another `thread_local` object that is destroyed after them. In that case,
  // read the word without read-ahead.
  ReadAheadState* state = readAheadStates_->getOrCreate();
  return state != nullptr ? state->lookup(*this, idx) : readWord(idx);
}

// _____________________________________________________________________________
auto VocabularyOnDisk::chunkToWords(ql::span<const uint64_t> offsets) const {
  return ad_utility::allView(ad_utility::CachingTransformInputRange{
             chunkOffsets(offsets),
             [this, data = ad_utility::UninitializedVector<char>{}](
                 ql::span<const uint64_t> subOffsets) mutable {
               readConsecutiveWordBatch(subOffsets.front(), subOffsets.back(),
                                        data);
               return mapOffsetsToStringViews(
                   subOffsets, std::string_view{data.data(), data.size()});
             }}) |
         ql::views::join;
}

// _____________________________________________________________________________
auto VocabularyOnDisk::readOffsetsInBatches() const {
  // For each batch, read the offsets of its words from disk to memory. We read
  // one extra offset that marks the end of the last word in the batch.
  return ad_utility::CachingTransformInputRange{
      ::ranges::views::stride(::ranges::views::iota(size_t{0}, size()),
                              VOCABULARY_SCAN_MAX_WORDS_PER_BATCH),
      [this,
       buffer =
           std::array<uint64_t, VOCABULARY_SCAN_MAX_WORDS_PER_BATCH + 1>{}](
          size_t chunkStart) mutable {
        size_t numWords = std::min<size_t>(VOCABULARY_SCAN_MAX_WORDS_PER_BATCH,
                                           size() - chunkStart);
        ql::span<uint64_t> offsets{buffer.data(), numWords + 1};
        readConsecutiveOffsets(chunkStart, offsets);
        return ql::span<const uint64_t>{offsets};
      }};
}

// _____________________________________________________________________________
VocabularyScanRange VocabularyOnDisk::scanAll() const {
  // Range of all words in the vocabulary.
  auto words = ad_utility::OwningView{readOffsetsInBatches()} |
               ql::views::transform(
                   absl::bind_front(&VocabularyOnDisk::chunkToWords, this)) |
               ql::views::join;
  // Pair each word with its index in the vocabulary.
  return VocabularyScanRange{ad_utility::CachingTransformInputRange{
      std::move(words), [index = uint64_t{0}](std::string_view word) mutable {
        return IndexAndWord{index++, word};
      }}};
}

// _____________________________________________________________________________
std::vector<VocabularyOnDisk::OffsetPair> VocabularyOnDisk::readOffsetPairs(
    ad_utility::BatchManagerBase& manager,
    ql::span<const size_t> indices) const {
  // For each requested index `i`, read its offset together with the next offset
  // (which bounds the string) as one 16-byte pair from `.offsets`.
  const size_t numIndices = indices.size();
  std::vector<OffsetPair> offsetPairs(numIndices);
  std::vector<size_t> sizes(numIndices, sizeof(OffsetPair));
  std::vector<uint64_t> fileOffsets(numIndices);
  std::vector<char*> targets(numIndices);
  for (auto&& [fileOffset, index, target, offsetPair] :
       ::ranges::views::zip(fileOffsets, indices, targets, offsetPairs)) {
    AD_CONTRACT_CHECK(index < size());
    fileOffset = index * sizeof(uint64_t);
    target = reinterpret_cast<char*>(&offsetPair);
  }
  manager.wait(
      manager.addBatch(offsetsFile_.fd(), sizes, fileOffsets, targets));
  return offsetPairs;
}

// _____________________________________________________________________________
VocabBatchLookupResult VocabularyOnDisk::readStrings(
    ad_utility::BatchManagerBase& manager,
    ql::span<const OffsetPair> offsetPairs) const {
  // Read the string data. String `i` starts at `offset_` with length
  // `nextOffset_ - offset_`; the strings are packed contiguously into `buffer`.
  const size_t numIndices = offsetPairs.size();
  std::vector<size_t> sizes(numIndices);
  std::vector<uint64_t> fileOffsets(numIndices);
  for (auto&& [size, fileOffset, offsetPair] :
       ::ranges::views::zip(sizes, fileOffsets, offsetPairs)) {
    size = offsetPair.nextOffset_ - offsetPair.offset_;
    fileOffset = offsetPair.offset_;
  }

  auto data = std::make_shared<VocabBatchLookupData>();
  data->buffer().resize(::ranges::accumulate(sizes, size_t{0}));
  data->views().resize(numIndices);

  std::vector<char*> targets(numIndices);
  size_t bufferOffset = 0;
  for (auto&& [target, view, size] :
       ::ranges::views::zip(targets, data->views(), sizes)) {
    target = data->buffer().data() + bufferOffset;
    view = std::string_view(target, size);
    bufferOffset += size;
  }

  manager.wait(manager.addBatch(file_.fd(), sizes, fileOffsets, targets));
  return VocabBatchLookupData::asResult(std::move(data));
}

// _____________________________________________________________________________
VocabBatchLookupResult VocabularyOnDisk::lookupBatch(
    ql::span<const size_t> indices) const {
  AD_CONTRACT_CHECK(!indices.empty());
  AD_CONTRACT_CHECK(ioManagers_ != nullptr,
                    "`open()` must be called before `lookupBatch()`");

  auto manager = ioManagers_->pop().value();
  // Return the `manager` to the pool on every exit path (including exceptions,
  // e.g. an out-of-range index in phase 1), so we never leak an `IoManager`
  // (and its io_uring buffers) out of the pool.
  absl::Cleanup returnManager{[this, &manager]() {
    ad_utility::terminateIfThrows(
        [this, &manager]() { ioManagers_->push(std::move(manager)); },
        "returning the `IoManager` to the pool in "
        "`VocabularyOnDisk::lookupBatch`");
  }};

  auto offsetPairs = readOffsetPairs(*manager, indices);
  return readStrings(*manager, offsetPairs);
}

// _____________________________________________________________________________
VocabLookupOutput VocabularyOnDisk::lookupBatchesStreamed(
    VocabLookupInput rangeOfIndexBatches) const {
  return ad_utility::vocabulary::lookupBatchesStreamed(
      *this, std::move(rangeOfIndexBatches));
}

// _____________________________________________________________________________
VocabularyOnDisk::WordWriter::WordWriter(const std::string& outFilename)
    : file_{outFilename, "w"},
      offsetsFile_{absl::StrCat(outFilename, offsetSuffix_), "w"} {}

// _____________________________________________________________________________
uint64_t VocabularyOnDisk::WordWriter::operator()(
    std::string_view word, [[maybe_unused]] bool isExternalDummy) {
  offsetsFile_.write(&currentOffset_, sizeof(currentOffset_));
  currentOffset_ += file_.write(word.data(), word.size());
  return numWords_++;
}

// _____________________________________________________________________________
uint64_t VocabularyOnDisk::WordWriter::reserveBlock(const WordBlock& block) {
  AD_CONTRACT_CHECK(block.firstPosition_ == numWords_);
  // With the first block, create the writers for the blocks. They continue
  // after the words that were added one by one.
  if (blocksWriter_ == nullptr) {
    bool isFlushed = file_.flush() && offsetsFile_.flush();
    AD_CONTRACT_CHECK(isFlushed, "Writing the words of the vocabulary failed");
    blocksWriter_ = std::make_unique<ad_utility::ConcurrentFileWriter>(
        file_.name(), currentOffset_);
    offsetsOfBlocksWriter_ = std::make_unique<ad_utility::ConcurrentFileWriter>(
        offsetsFile_.name(), numWords_ * sizeof(uint64_t));
  }
  uint64_t dataOffset = currentOffset_;
  currentOffset_ += block.data().size();
  numWords_ += block.numWords();
  blocksWriter_->reserve(currentOffset_);
  offsetsOfBlocksWriter_->reserve(numWords_ * sizeof(uint64_t));
  return dataOffset;
}

// _____________________________________________________________________________
void VocabularyOnDisk::WordWriter::writeBlockAt(const WordBlock& block,
                                                uint64_t dataOffset) const {
  const size_t numWords = block.numWords();
  // The offsets of the block are relative to its data, the ones in the file
  // are absolute.
  std::vector<uint64_t> offsets(numWords);
  for (size_t i = 0; i < numWords; ++i) {
    offsets[i] = dataOffset + block.offsets()[i];
  }
  // NOTE: The `write` throws if not all the bytes could be written.
  offsetsOfBlocksWriter_->write(offsets.data(), numWords * sizeof(uint64_t),
                                block.firstPosition_ * sizeof(uint64_t));
  blocksWriter_->write(block.data().data(), block.data().size(), dataOffset);
}

// _____________________________________________________________________________
void VocabularyOnDisk::WordWriter::finishImpl() {
  // The blocks are written by writers of their own (see `writeBlockAt`),
  // which bypass the position of the files, so the trailer has to go to the
  // end explicitly. This is a no-op for words that were added one by one.
  if (blocksWriter_ != nullptr) {
    blocksWriter_->close(currentOffset_);
    offsetsOfBlocksWriter_->close(numWords_ * sizeof(uint64_t));
  }
  offsetsFile_.seek(0, SEEK_END);
  file_.seek(0, SEEK_END);
  // End offset of last vocabulary entry, also consistent with the empty
  // vocabulary.
  offsetsFile_.write(&currentOffset_, sizeof(currentOffset_));
  ++numWords_;
  // Write the `MmapVectorMetaData` trailer that older vocabulary files also
  // used. Only the `size_` field is read by `VocabularyOnDisk` (`capacity_`
  // and `bytesize_` are MmapVector-internal and unused here), but we keep
  // the full struct so that older binaries can also read these new files.
  ad_utility::MmapVectorMetaData{numWords_, numWords_,
                                 numWords_ * sizeof(uint64_t)}
      .writeToFile(offsetsFile_);
  file_.close();
  offsetsFile_.close();
}

// _____________________________________________________________________________
VocabularyOnDisk::WordWriter::~WordWriter() {
  if (!finishWasCalled()) {
    ad_utility::terminateIfThrows([this]() { this->finish(); },
                                  "Calling `finish` from the destructor of "
                                  "`VocabularyOnDisk::WordWriter`");
  }
}

// _____________________________________________________________________________
void VocabularyOnDisk::open(const std::string& filename) {
  readAheadStates_ =
      std::make_unique<ad_utility::ThreadLocalMember<ReadAheadState>>();
  file_.open(filename, "r");
  offsetsFile_.open(filename + offsetSuffix_, "r");

  // Read the offset count from the `MmapVectorMetaData` trailer, which is
  // the canonical layout used by both old and new vocabulary files.
  uint64_t numOffsets =
      ad_utility::MmapVectorMetaData::readFromFile(offsetsFile_).size_;
  AD_CORRECTNESS_CHECK(numOffsets > 0);
  size_ = numOffsets - 1;

  // Initialize pool of persistent `BatchIoManager`s for `lookupBatch`.
  ioManagers_ = std::make_unique<ad_utility::data_structures::ThreadSafeQueue<
      std::unique_ptr<ad_utility::BatchManagerBase>>>(
      NUM_VOCAB_BATCH_IO_MANAGERS);
  bool preferIoUring = true;
  for (size_t i = 0; i < NUM_VOCAB_BATCH_IO_MANAGERS; ++i) {
    ioManagers_->push(ad_utility::makeBatchManager(preferIoUring));
  }
}
