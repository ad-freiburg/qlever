// Copyright 2018, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach <johannes.kalmbach@gmail.com>

#ifndef QLEVER_SRC_INDEX_VOCABULARYMERGERIMPL_H
#define QLEVER_SRC_INDEX_VOCABULARYMERGERIMPL_H

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/VocabularyMerger.h"
#include "index/vocabularyMerger/PartialVocabularyFile.h"
#include "index/vocabularyMerger/SegmentPipeline.h"
#include "util/Allocator.h"
#include "util/Exception.h"
#include "util/GlobalExecutor.h"
#include "util/HashMap.h"
#include "util/InputRangeUtils.h"
#include "util/Log.h"
#include "util/Math.h"
#include "util/Views.h"
#include "util/parallelBlockMerge/InMemoryBlockStorage.h"
#include "util/parallelBlockMerge/ParallelBlockMerge.h"
#include "util/parallelBlockMerge/RecursiveMerger.h"
#include "util/serializer/CompressedSerializer.h"
#include "util/serializer/FileSerializer.h"
#include "util/serializer/SerializeArrayOrTuple.h"
#include "util/serializer/SerializeString.h"
#include "util/serializer/SerializeVector.h"

namespace ad_utility::vocabulary_merger {

// The options of the parallel block merge of the partial vocabularies, see
// `mergeVocabulary` below. The merge runs on the global thread pool.
//
// The memory of the merge consists of two parts:
//
// 1. One decoded block per partial vocabulary. The chunks share their input
//    blocks (see `parallelBlockMerge::detail::SharedInputBlocks`), so this does
//    not depend on the number of chunks in flight.
// 2. For each chunk in flight, the part of the input that it merges, and its
//    output (a chunk keeps its slot among the chunks in flight until its output
//    has been consumed, see `VOCAB_MERGER_NUM_BUFFERED_BLOCKS_PER_CHUNK`).
//
// The first part is fixed. If the rest of the `memoryToUse` doesn't suffice for
// `VOCAB_MERGER_CHUNKS_IN_FLIGHT_PER_THREAD` chunks per thread of the preferred
// size (see `VOCAB_MERGER_INPUT_PER_CHUNK`), the chunks become smaller. Only if
// they would become so small that starting them dominates the merge, there are
// fewer chunks in flight instead.
//
// NOTE: The first part cannot be avoided, because the merge needs the next word
// of each partial vocabulary. If it takes (almost) all of the `memoryToUse`,
// the chunks still get a quarter of the `memoryToUse`, and the merge exceeds
// its limit: they are small compared to the first part, and with less memory
// the merge would be much slower without using much less memory.
inline parallelBlockMerge::MergeOptions vocabularyMergeOptions(
    size_t numPartialVocabularies,
    const PartialVocabularyRunsInput::Statistics& input,
    ad_utility::MemorySize memoryToUse) {
  parallelBlockMerge::MergeOptions options;
  // The blocks of merged words are cut into segments behind the merge, see
  // `detail::buildSegment`.
  options.outputBlockSize = parallelBlockMerge::OutputBlockSize::both(
      VOCAB_MERGER_WORD_BATCH_SIZE, VOCAB_MERGER_WORD_BATCH_MEMORY_SIZE);
  options.parallelismHint = ad_utility::globalExecutorNumThreads();

  // The memory for a byte of serialized input, while it is stored in an input
  // block (whose buffer has some slack, and which has an `InputWord` per word),
  // and in total for the input block, the merging, and the output. These are
  // averages over all the partial vocabularies.
  const double wordsPerByte =
      static_cast<double>(input.numWords_) /
      static_cast<double>(std::max<size_t>(input.numBytes_, 1));
  const double bytesPerInputByte =
      static_cast<double>(VOCAB_MERGER_FILE_BLOCK_BUFFER_SIZE.getBytes()) /
          static_cast<double>(PARTIAL_VOCAB_BLOCK_SIZE.getBytes()) +
      wordsPerByte * sizeof(detail::InputWord);
  using Merger = parallelBlockMerge::detail::RecursiveMerger<detail::InputWord>;
  const double bytesPerMergedByte =
      bytesPerInputByte + 1.0 +
      wordsPerByte * static_cast<double>(Merger::numBytesPerElement +
                                         sizeof(detail::MergedWord) +
                                         sizeof(detail::Occurrence));

  const auto memory = static_cast<double>(memoryToUse.getBytes());
  const double memoryForOneBlockPerVocabulary =
      bytesPerInputByte *
      static_cast<double>(
          std::min(numPartialVocabularies * PARTIAL_VOCAB_BLOCK_SIZE.getBytes(),
                   input.numBytes_));
  // The amount of input that all the chunks in flight may merge together.
  const auto inputInFlight = static_cast<size_t>(
      std::max(memory - memoryForOneBlockPerVocabulary, memory / 4) /
      bytesPerMergedByte);
  const size_t maxNumChunksInFlight =
      VOCAB_MERGER_CHUNKS_IN_FLIGHT_PER_THREAD * options.parallelism();
  const size_t maxInputPerChunk =
      std::max(VOCAB_MERGER_INPUT_PER_CHUNK.getBytes(),
               numPartialVocabularies *
                   VOCAB_MERGER_INPUT_PER_CHUNK_AND_VOCABULARY.getBytes());
  const size_t inputPerChunk = std::clamp(
      inputInFlight / maxNumChunksInFlight,
      maxInputPerChunk / VOCAB_MERGER_MAX_REDUCTION_OF_INPUT_PER_CHUNK,
      maxInputPerChunk);
  const size_t numChunks =
      std::max<size_t>(1, ad_utility::ceilDiv(input.numBytes_, inputPerChunk));
  options.targetChunksPerThread = std::max<size_t>(
      1, ad_utility::ceilDiv(numChunks, options.parallelism()));
  // A chunk keeps its slot until the thread behind the merge has taken its
  // output, and that thread takes the chunks in order. With exactly one slot
  // per thread, one slow chunk therefore idles the whole pool: the chunks
  // behind it are done, hold their slots, and no new chunk may start. Several
  // slots per thread let the merge run ahead of a slow chunk, within the
  // memory limit.
  options.maxNumChunksInFlight = std::clamp<size_t>(
      inputInFlight / inputPerChunk, 1, maxNumChunksInFlight);
  return options;
}

// The maximal number of segments (see `index/vocabularyMerger/Segment.h`)
// that are being built or waiting to be committed at the same time: two per
// thread, so that the pool is never starved. Their memory is bounded by the
// memory budget of `detail::SegmentPipeline`, which also cuts them small
// enough that this many of them fit.
inline size_t maxNumSegmentsInFlight() {
  return 2 * std::max<size_t>(1, globalExecutorNumThreads());
}

// Split the `memoryToUse` of the vocabulary merge into the memory of the
// chunks of the parallel merge (first) and of the data behind the merge
// (second), see `VOCAB_MERGER_MEMORY_SHARE_OF_CHUNKS`.
inline std::pair<ad_utility::MemorySize, ad_utility::MemorySize>
splitMemoryOfVocabularyMerge(ad_utility::MemorySize memoryToUse) {
  auto forChunks = memoryToUse * VOCAB_MERGER_MEMORY_SHARE_OF_CHUNKS;
  return {forChunks, memoryToUse - forChunks};
}

// _________________________________________________________________
template <typename W>
auto mergeVocabulary(const std::string& basename, size_t numPartialVocabularies,
                     W comparator, ParallelWordWriterBase& writer,
                     ad_utility::MemorySize memoryToUse,
                     const ad_utility::RegexSet& blankNodeIriRegexes)
    -> CPP_ret(VocabularyMetaData)(requires WordComparator<W>) {
  using detail::InputWord;
  using detail::MergedBlock;
  // Return true iff `p1` is smaller than `p2` according to the order of the
  // IRI or literal.
  auto lessThan = [&comparator](const InputWord& p1, const InputWord& p2) {
    return comparator(p1.iriOrLiteral(), p2.iriOrLiteral());
  };
  // The index of the partial vocabulary that a merged word comes from is
  // stored in 32 bits (see `detail::InputWord` and
  // `detail::SegmentIdMapEntry`). NOTE: This check is done here (and not per
  // merged word, which would be on the hot path of the merging), because
  // `partialFileId_` is always one of the indices below.
  AD_CORRECTNESS_CHECK(numPartialVocabularies <=
                       std::numeric_limits<uint32_t>::max());

  // Merge the partial vocabularies in parallel, see
  // `util/parallelBlockMerge/ParallelBlockMerge.h`: the words are split into
  // ranges by the block index of the partial vocabularies, each range is merged
  // by a chunk of its own on the global thread pool, and this thread receives
  // the merged blocks in the order of the vocabulary. The blocks stay in
  // memory, and a chunk keeps its slot until this thread has taken its output,
  // see `vocabularyMergeOptions`.
  PartialVocabularyRunsInput input{basename, numPartialVocabularies};
  const auto inputStatistics = input.statistics();
  const auto [memoryForChunks, memoryForSegments] =
      splitMemoryOfVocabularyMerge(memoryToUse);
  auto options = vocabularyMergeOptions(numPartialVocabularies, inputStatistics,
                                        memoryForChunks);
  const size_t maxSegmentsInFlight = maxNumSegmentsInFlight();
  AD_LOG_INFO << "Merging " << input.numRuns() << " partial vocabularies ("
              << inputStatistics.numWords_ << " words in "
              << inputStatistics.numBlocks_ << " blocks) in "
              << options.targetNumChunks() << " chunks, using "
              << options.parallelism() << " threads, up to "
              << options.maxNumChunksInFlight << " chunks and up to "
              << maxSegmentsInFlight << " segments in flight ..." << std::endl;
  auto mergedWords = parallelBlockMerge::parallelBlockMergeToRange<true>(
      ad_utility::globalExecutor(), std::move(input), lessThan,
      parallelBlockMerge::makeInMemoryStorageFactory<MergedBlock>(
          VOCAB_MERGER_NUM_BUFFERED_BLOCKS_PER_CHUNK,
          /*releaseChunkOnConsumption=*/true),
      std::move(options));

  // The stages behind the merge, see `detail::SegmentPipeline`.
  detail::SegmentPipeline<W> pipeline{
      writer,
      partialVocabularyIdMapFilenames(basename, numPartialVocabularies),
      numPartialVocabularies,
      blankNodeIriRegexes,
      comparator,
      maxSegmentsInFlight,
      memoryForSegments,
      VOCAB_MERGER_SEGMENT_NUM_WORDS};
  for (MergedBlock& block : mergedWords) {
    // Stop merging as soon as one of the stages has failed, the exception is
    // rethrown by `finish()` below.
    if (pipeline.hasFailed()) {
      break;
    }
    pipeline.push(std::move(block));
  }
  VocabularyMetaData metaData = pipeline.finish();
  writer.finish();
  return metaData;
}

// ____________________________________________________________________________________________________________
inline HashMap<uint64_t, uint64_t> createInternalMapping(ItemVec& entries) {
  HashMap<uint64_t, uint64_t> res;
  res.reserve(entries.size());
  std::optional<std::string_view> lastWord;
  // This value will overflow on the first entry.
  size_t nextWordId = -1;
  for (auto& entry : entries) {
    auto& indexAndFlag = entry.indexAndFlag_;
    auto index = indexAndFlag.index();
    if (lastWord != entry.word_) {
      nextWordId++;
      lastWord = entry.word_;
    }
    auto inserted = res.try_emplace(index, nextWordId).second;
    AD_CORRECTNESS_CHECK(inserted);
    indexAndFlag = PartialVocabIndexWithExternalFlag{nextWordId,
                                                     indexAndFlag.isExternal()};
  }
  return res;
}

// The serializer that is used to write the triples that were mapped using a
// single partial vocabulary to disk (see `writeMappedIdsToFile` below).
using TripleWriter = ad_utility::serialization::ZstdWriteSerializer<
    ad_utility::serialization::FileWriteSerializer>;

// The counterpart of `TripleWriter` that reads those triples back (see
// `readMappedIdsFromFile` below).
using TripleReader = ad_utility::serialization::ZstdReadSerializer<
    ad_utility::serialization::FileReadSerializer>;

// ________________________________________________________________________________________________________
inline void writeMappedIdsToFile(
    std::vector<std::array<Id, NumColumnsIndexBuilding>>& input,
    const HashMap<uint64_t, uint64_t>& map, const std::string& filename) {
  for (auto& curTriple : input) {
    for (Id& id : curTriple) {
      if (id.getDatatype() != Datatype::VocabIndex) {
        continue;
      }
      // for all triple elements find their mapping from partial to global ids
      auto iterator = map.find(id.getVocabIndex().get());
      AD_CORRECTNESS_CHECK(iterator != map.end(), "VocabIndex ",
                           id.getVocabIndex().get(),
                           " not found in mapping for partial vocabulary");
      id = Id::makeFromVocabIndex(VocabIndex::make(iterator->second));
    }
  }
  TripleWriter writer{ad_utility::serialization::FileWriteSerializer{filename}};
  // Serialize the whole batch as a single vector. This prepends the number of
  // triples, so that `readMappedIdsFromFile` can read back exactly this batch
  // without any external bookkeeping.
  writer << input;
  // Flush the remaining buffered triples and close the file, so that it can be
  // read back.
  writer.close();
}

// ________________________________________________________________________________________________________
inline IdTableStatic<NumColumnsIndexBuilding> readMappedIdsFromFile(
    const std::string& filename) {
  TripleReader reader{ad_utility::serialization::FileReadSerializer{filename}};
  // The triples were written as a single vector, so their number precedes them
  // (see `writeMappedIdsToFile` above).
  //
  // NOTE: We deliberately read the triples one by one instead of deserializing
  // them into a `std::vector` (`reader >> triples`) and copying that into the
  // `IdTable`. The vector and the table would be alive at the same time, which
  // would double the memory footprint of this step.
  size_t numTriples;
  reader >> numTriples;
  IdTableStatic<NumColumnsIndexBuilding> triples{
      ad_utility::makeUnlimitedAllocator<Id>()};
  triples.reserve(numTriples);
  for ([[maybe_unused]] size_t idx : ad_utility::integerRange(numTriples)) {
    std::array<Id, NumColumnsIndexBuilding> triple;
    reader >> triple;
    triples.push_back(triple);
  }
  return triples;
}

// _________________________________________________________________________________________________________
inline void writePartialVocabularyToFile(const ItemVec& entries,
                                         const std::string& fileName) {
  AD_LOG_DEBUG << "Writing partial vocabulary to: " << fileName << "\n";
  PartialVocabularyWriter writer{fileName};
  for (const auto& entry : entries) {
    writer(entry.word_, entry.indexAndFlag_);
  }
  writer.finish();
  AD_LOG_DEBUG << "Done writing partial vocabulary\n";
}

// __________________________________________________________________________________________________
inline ItemVec vocabMapsToVector(const ItemMapAndBuffer& map) {
  ItemVec entries;
  entries.resize(map.map_.size());
  using T = ItemVec::value_type;
  ql::ranges::transform(map.map_, entries.begin(),
                        [](auto& el) -> T { return {el.first, el.second}; });
  return entries;
}

// _____________________________________________________________________
inline ad_utility::HashMap<VocabIndex, Id> IdMapFromPartialIdMapFile(
    const std::string& filename) {
  auto vec = getIdMapFromFile(filename);
  ad_utility::HashMap<VocabIndex, Id> map;
  map.reserve(vec.size());
  for (const auto& entry : vec) {
    map.emplace(entry.localIndex_, entry.globalId_);
  }
  return map;
}
}  // namespace ad_utility::vocabulary_merger

#endif  // QLEVER_SRC_INDEX_VOCABULARYMERGERIMPL_H
