//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

#include "index/PatternCreator.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <numeric>
#include <ostream>

#include "util/HashSet.h"

using PatternId = Pattern::PatternId;
using chunkwisePermutationWriter::Block;
using chunkwisePermutationWriter::SharedBlock;

namespace {
// The number of records of the file of the `SubjectPatterns` that are read or
// written at once.
constexpr size_t RECORDS_PER_IO = 1 << 16;

// The number of patterns that the cache of a chunk may hold before it is
// cleared, see `PatternCreator::ChunkState::cache_`. The caches are not part
// of the memory budget of the index build, so this limit is kept small.
constexpr size_t MAX_CACHED_PATTERNS_PER_CHUNK = 10'000;

// Compare two `Id`s the way the sorters of the index build do, see
// `SortTriple`.
bool idLess(Id a, Id b) { return a.getBits() < b.getBits(); }

// Append the `predicate` (not smaller than the last element of the `pattern`)
// to the `pattern`, unless it is already its last element.
void appendPredicate(Pattern& pattern, Id predicate) {
  if (pattern.empty() || pattern.back() != predicate) {
    pattern.push_back(predicate);
  }
}

// Append the `predicates` (sorted, each of them not smaller than the last
// element of the `pattern`) to the `pattern`, without duplicates.
void appendPredicates(Pattern& pattern, const Pattern& predicates) {
  for (Id predicate : predicates) {
    appendPredicate(pattern, predicate);
  }
}

// Read the records `[begin, min(begin + RECORDS_PER_IO, numRecords))` of the
// `file` of the `SubjectPatterns` into the `buffer`.
void readRecords(const ad_utility::File& file, size_t begin, size_t numRecords,
                 std::vector<SubjectPatterns::Record>& buffer) {
  AD_CORRECTNESS_CHECK(begin < numRecords);
  buffer.resize(std::min(RECORDS_PER_IO, numRecords - begin));
  auto numBytes =
      static_cast<ssize_t>(buffer.size() * sizeof(SubjectPatterns::Record));
  AD_CORRECTNESS_CHECK(file.read(buffer.data(), numBytes,
                                 begin * sizeof(SubjectPatterns::Record)) ==
                       numBytes);
}
}  // namespace

// The reader of the file of the `SubjectPatterns` for a single chunk of the
// merge of the OSP and OPS permutations. The objects of the chunk are looked up
// in increasing order, so the reader keeps a buffer of consecutive records,
// which is only refilled when the objects have passed it.
class SubjectPatterns::Reader {
 private:
  const ad_utility::File& file_;
  size_t numRecords_;
  // The buffered records, which start at the record `bufferBegin_` of the
  // file, and the position of the last lookup in the buffer.
  std::vector<Record> buffer_;
  size_t bufferBegin_ = 0;
  size_t positionInBuffer_ = 0;

 public:
  Reader(const ad_utility::File& file, size_t numRecords)
      : file_{file}, numRecords_{numRecords} {}

  // Return the provisional pattern ID of the `subject`, or `std::nullopt` if
  // it has no pattern. The `subject`s of consecutive calls must not decrease.
  std::optional<PatternId> lookup(Id subject) {
    auto recordLess = [](const Record& record, Id id) {
      return idLess(record[0], id);
    };
    for (;;) {
      auto it = std::lower_bound(buffer_.begin() + positionInBuffer_,
                                 buffer_.end(), subject, recordLess);
      positionInBuffer_ = static_cast<size_t>(it - buffer_.begin());
      if (it != buffer_.end()) {
        if ((*it)[0] == subject) {
          return static_cast<PatternId>((*it)[1].getInt());
        }
        return std::nullopt;
      }
      // The `subject` is larger than all the buffered records. Find the first
      // record that is not smaller than the `subject` in the rest of the file.
      size_t next = bufferBegin_ + buffer_.size();
      if (next >= numRecords_) {
        return std::nullopt;
      }
      // Typically, the record is close to the end of the buffer, so first
      // check whether it is in the next `RECORDS_PER_IO` records, which avoids
      // the binary search.
      size_t lastOfNextBuffer =
          std::min(next + RECORDS_PER_IO, numRecords_) - 1;
      if (idLess(readRecord(lastOfNextBuffer)[0], subject)) {
        next = lowerBoundInFile(lastOfNextBuffer + 1, numRecords_, subject);
        if (next >= numRecords_) {
          // Remember that the whole file has been passed.
          buffer_.clear();
          bufferBegin_ = numRecords_;
          positionInBuffer_ = 0;
          return std::nullopt;
        }
      }
      fillBuffer(next);
    }
  }

 private:
  // Read the record with the given `index`.
  Record readRecord(size_t index) const {
    Record record;
    auto numBytes = file_.read(&record, sizeof(Record), index * sizeof(Record));
    AD_CORRECTNESS_CHECK(numBytes == static_cast<ssize_t>(sizeof(Record)));
    return record;
  }

  // Return the index of the first record in `[begin, end)` whose subject is
  // not smaller than the `subject` (or `end` if there is none).
  size_t lowerBoundInFile(size_t begin, size_t end, Id subject) const {
    while (begin < end) {
      size_t middle = begin + (end - begin) / 2;
      if (idLess(readRecord(middle)[0], subject)) {
        begin = middle + 1;
      } else {
        end = middle;
      }
    }
    return begin;
  }

  // Fill the buffer with the records starting at the record `begin`.
  void fillBuffer(size_t begin) {
    readRecords(file_, begin, numRecords_, buffer_);
    bufferBegin_ = begin;
    positionInBuffer_ = 0;
  }
};

// _____________________________________________________________________________
SubjectPatterns::SubjectPatterns(
    std::string filename, size_t numRecords,
    std::vector<PatternId> finalIdOfProvisionalId,
    ad_utility::HashMap<Id, PatternId> finalIdOfPendingSubject)
    : filename_{std::move(filename)},
      file_{filename_, "r"},
      numRecords_{numRecords},
      finalIdOfProvisionalId_{std::move(finalIdOfProvisionalId)},
      finalIdOfPendingSubject_{std::move(finalIdOfPendingSubject)} {
  AD_CORRECTNESS_CHECK(file_.sizeOfFile() == numRecords_ * sizeof(Record));
}

// _____________________________________________________________________________
SubjectPatterns::~SubjectPatterns() {
  readers_.clear();
  file_.close();
  ad_utility::deleteFile(filename_, false);
}

// _____________________________________________________________________________
void SubjectPatterns::forEachSubject(
    absl::FunctionRef<void(Id, PatternId)> function) const {
  std::vector<Record> buffer;
  for (size_t begin = 0; begin < numRecords_; begin += RECORDS_PER_IO) {
    readRecords(file_, begin, numRecords_, buffer);
    for (const auto& [subject, provisionalId] : buffer) {
      function(subject, finalIdOfProvisionalId_.at(provisionalId.getInt()));
    }
  }
}

// _____________________________________________________________________________
void SubjectPatterns::start(size_t numChunks) {
  readers_.clear();
  readers_.resize(numChunks);
}

// _____________________________________________________________________________
PatternId SubjectPatterns::finalSubjectPattern(Id subject,
                                               Id provisionalPatternId) const {
  if (provisionalPatternId == PatternCreator::pendingPatternId()) {
    auto it = finalIdOfPendingSubject_.find(subject);
    AD_CORRECTNESS_CHECK(it != finalIdOfPendingSubject_.end());
    return it->second;
  }
  return finalIdOfProvisionalId_.at(provisionalPatternId.getInt());
}

// _____________________________________________________________________________
Block SubjectPatterns::transformInputBlock(size_t chunkIndex, Block block) {
  static_assert(NumColumnsIndexBuilding == 4,
                "The following lines have to be changed when additional "
                "payload columns are added");
  AD_CORRECTNESS_CHECK(block.numColumns() == NumColumnsIndexBuilding + 1);
  // NOTE: The slot of a chunk is only ever touched by the (single) operation
  // of that chunk which is currently in flight, see `ChunkHook`.
  auto& reader = readers_.at(chunkIndex);
  if (reader == nullptr) {
    reader = std::make_unique<Reader>(file_, numRecords_);
  }
  block.addEmptyColumn();
  decltype(auto) subjects = block.getColumn(0);
  decltype(auto) objects = block.getColumn(2);
  decltype(auto) subjectPatterns =
      block.getColumn(ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN);
  decltype(auto) objectPatterns =
      block.getColumn(ADDITIONAL_COLUMN_INDEX_OBJECT_PATTERN);
  for (size_t i = 0; i < block.numRows(); ++i) {
    subjectPatterns[i] =
        Id::makeFromInt(finalSubjectPattern(subjects[i], subjectPatterns[i]));
    // The rows are sorted by the object, so consecutive rows with the same
    // object reuse the result of the lookup.
    if (i > 0 && objects[i] == objects[i - 1]) {
      objectPatterns[i] = objectPatterns[i - 1];
      continue;
    }
    auto provisionalId = reader->lookup(objects[i]);
    objectPatterns[i] =
        Id::makeFromInt(provisionalId.has_value()
                            ? finalIdOfProvisionalId_.at(provisionalId.value())
                            : Pattern::NoPattern);
  }
  return block;
}

// _____________________________________________________________________________
SharedBlock SubjectPatterns::finishChunk(size_t chunkIndex) {
  readers_.at(chunkIndex).reset();
  return nullptr;
}

// The state of a single chunk of the merge that the `PatternCreator` is the
// `ChunkHook` of. It is only used by the thread that currently drives the
// chunk (see `ChunkHook`), and afterwards by
// `PatternCreator::consolidateChunk`.
//
// The rows of the chunk are passed on in the order in which they arrive, with
// an additional `PatternOfS` column, which is initialized with the
// `pendingPatternId()`. The rows of the current subject are held back in the
// `output_` until its pattern is complete, which is the case as soon as the
// next subject starts. Then the `PatternOfS` of these rows is set and all the
// complete rows are passed on. If the current subject is the first subject of
// a chunk (except the first one), if it has too many rows (see
// `maxBufferedRowsPerSubject_`), or if the chunk ends before it, then the
// subject becomes "pending": its rows keep the `pendingPatternId()` and are
// passed on right away.
class PatternCreator::ChunkState {
 public:
  // The results of the chunk, see `PatternCreator::consolidateChunk`:
  //
  // The (partial) pattern of the first subject of the chunk, which may have
  // started in the previous chunk. Absent for the first chunk (whose first
  // subject is handled like any other subject) and for a chunk without rows.
  std::optional<SubjectAndPattern> firstPart_;
  // If `true`, then the chunk consists of a single subject, which is both its
  // first and its last subject: the `firstPart_` may then also continue in the
  // next chunk.
  bool spansWholeChunk_ = false;
  // The (partial) pattern of the last subject of the chunk, which may continue
  // in the next chunk. Absent for the last chunk, for a chunk without rows,
  // and if `spansWholeChunk_` is `true`.
  std::optional<SubjectAndPattern> lastPart_;
  // The subjects that start and end inside the chunk, with their provisional
  // pattern IDs, in order, and the ones among them which are pending.
  std::vector<SubjectPatterns::Record> subjects_;
  std::vector<std::pair<Id, PatternId>> pendingSubjects_;
  // The sum of the pattern sizes of the `subjects_`.
  uint64_t numSubjectPredicatePairs_ = 0;

 private:
  PatternCreator& creator_;
  const bool isLastChunk_;

  // The current subject and its pattern so far.
  std::optional<Id> currentSubject_;
  Pattern currentPattern_;
  bool currentIsPending_ = false;
  // Whether the current subject is the first subject of a chunk that is not
  // the first one. Such a subject may have started in the previous chunk, so
  // it is always pending, and its (partial) pattern becomes the `firstPart_`.
  bool inFirstSubject_;

  // The rows that have not been passed on yet. If the current subject is not
  // pending, then its rows are the ones from `currentSubjectBegin_` on.
  IdTable output_;
  size_t currentSubjectBegin_ = 0;

  // The provisional IDs of the patterns that this chunk has seen recently, to
  // avoid the lock of the shared map, see `getProvisionalId`.
  ad_utility::HashMap<Pattern, PatternId> cache_;

 public:
  ChunkState(PatternCreator& creator, size_t chunkIndex, size_t numChunks)
      : creator_{creator},
        isLastChunk_{chunkIndex + 1 == numChunks},
        inFirstSubject_{chunkIndex > 0},
        output_{NumColumnsIndexBuilding + 1,
                ad_utility::makeUnlimitedAllocator<Id>()} {}

  // Process the next block of the chunk, and return the rows that can be
  // passed on (or `nullptr`).
  SharedBlock processBlock(const Block& block) {
    AD_CORRECTNESS_CHECK(block.numColumns() == NumColumnsIndexBuilding);
    const size_t offset = output_.numRows();
    // Append all the rows of the block with the `pendingPatternId()` (the
    // permutation maps the additional column to the default value).
    static const std::vector<ColumnIndex> columns = []() {
      std::vector<ColumnIndex> result(NumColumnsIndexBuilding + 1);
      std::iota(result.begin(), result.end(), ColumnIndex{0});
      return result;
    }();
    output_.insertAtEnd(block, std::nullopt, std::nullopt, columns,
                        pendingPatternId());
    decltype(auto) subjects = block.getColumn(0);
    decltype(auto) predicates = block.getColumn(1);
    for (size_t i = 0; i < block.numRows(); ++i) {
      if (currentSubject_ != subjects[i]) {
        if (currentSubject_.has_value()) {
          finishCurrentSubject(offset + i);
        }
        currentSubject_ = subjects[i];
        currentPattern_.clear();
        currentIsPending_ = inFirstSubject_;
        currentSubjectBegin_ = offset + i;
      }
      appendPredicate(currentPattern_, predicates[i]);
    }
    if (!currentIsPending_ && output_.numRows() - currentSubjectBegin_ >
                                  creator_.maxBufferedRowsPerSubject_) {
      currentIsPending_ = true;
    }
    return takeCompleteRows();
  }

  // Finish the chunk after its last block, and return the remaining rows (or
  // `nullptr`).
  SharedBlock finishChunk() {
    if (currentSubject_.has_value()) {
      if (inFirstSubject_) {
        firstPart_ = SubjectAndPattern{currentSubject_.value(),
                                       std::move(currentPattern_)};
        spansWholeChunk_ = !isLastChunk_;
      } else if (isLastChunk_) {
        finishCurrentSubject(output_.numRows());
      } else {
        // The rows of the last subject still have the `pendingPatternId()`.
        lastPart_ = SubjectAndPattern{currentSubject_.value(),
                                      std::move(currentPattern_)};
      }
      currentSubject_.reset();
    }
    // The cache is no longer needed, and the state of the chunk lives until
    // its consolidation.
    cache_ = {};
    currentIsPending_ = true;
    return takeCompleteRows();
  }

 private:
  // Determine the pattern of the current subject, which is complete and whose
  // rows end before the row `end` of the `output_`.
  void finishCurrentSubject(size_t end) {
    Id subject = currentSubject_.value();
    if (inFirstSubject_) {
      firstPart_ = SubjectAndPattern{subject, std::move(currentPattern_)};
      inFirstSubject_ = false;
      return;
    }
    PatternId id = getProvisionalId(subject);
    subjects_.push_back({subject, Id::makeFromInt(id)});
    numSubjectPredicatePairs_ += currentPattern_.size();
    if (currentIsPending_) {
      pendingSubjects_.emplace_back(subject, id);
      return;
    }
    decltype(auto) column =
        output_.getColumn(ADDITIONAL_COLUMN_INDEX_SUBJECT_PATTERN);
    std::fill(column.begin() + currentSubjectBegin_, column.begin() + end,
              Id::makeFromInt(id));
  }

  // Return the provisional ID of the `currentPattern_` of the `subject`.
  PatternId getProvisionalId(Id subject) {
    auto it = cache_.find(currentPattern_);
    if (it != cache_.end()) {
      return it->second;
    }
    if (cache_.size() >= MAX_CACHED_PATTERNS_PER_CHUNK) {
      cache_.clear();
    }
    // NOTE: This is the first subject of the chunk with this pattern (since
    // the last clearing of the cache), so it is the smallest one, as required
    // by `PatternCreator::getProvisionalId`.
    PatternId id = creator_.getProvisionalId(currentPattern_, subject);
    cache_.emplace(currentPattern_, id);
    return id;
  }

  // Take the rows from the `output_` that can be passed on: all of them if the
  // current subject is pending, otherwise the ones before the current subject.
  SharedBlock takeCompleteRows() {
    size_t end = currentIsPending_ ? output_.numRows() : currentSubjectBegin_;
    if (end == 0) {
      return nullptr;
    }
    IdTable rest{output_.numColumns(), output_.getAllocator()};
    rest.insertAtEnd(output_, end, output_.numRows());
    output_.resize(end);
    auto result = std::make_shared<const Block>(std::move(output_));
    output_ = std::move(rest);
    currentSubjectBegin_ = 0;
    return result;
  }
};

// _____________________________________________________________________________
PatternCreator::PatternCreator(std::string filename,
                               size_t maxBufferedRowsPerSubject)
    : filename_{std::move(filename)},
      maxBufferedRowsPerSubject_{maxBufferedRowsPerSubject},
      subjectPatternsFilename_{
          absl::StrCat(filename_, ".subject-patterns.tmp")},
      subjectPatternsFile_{subjectPatternsFilename_, "w"} {
  AD_LOG_DEBUG << "Computing predicate patterns ..." << std::endl;
}

// _____________________________________________________________________________
PatternCreator::~PatternCreator() {
  chunks_.clear();
  if (!isFinished_) {
    subjectPatternsFile_.close();
    ad_utility::deleteFile(subjectPatternsFilename_, false);
  }
}

// _____________________________________________________________________________
void PatternCreator::start(size_t numChunks) {
  AD_CONTRACT_CHECK(chunks_.empty() && numChunksConsolidated_ == 0,
                    "A `PatternCreator` can only be used for a single merge");
  chunks_.resize(numChunks);
}

// _____________________________________________________________________________
PatternCreator::ChunkState& PatternCreator::chunkState(size_t chunkIndex) {
  // NOTE: The vector is never resized while the chunks run, and the slot of a
  // chunk is only ever touched by the (single) operation of that chunk which
  // is currently in flight, see `ChunkHook`.
  auto& state = chunks_.at(chunkIndex);
  if (state == nullptr) {
    state = std::make_unique<ChunkState>(*this, chunkIndex, chunks_.size());
  }
  return *state;
}

// _____________________________________________________________________________
SharedBlock PatternCreator::processBlock(size_t chunkIndex, SharedBlock block) {
  return chunkState(chunkIndex).processBlock(*block);
}

// _____________________________________________________________________________
SharedBlock PatternCreator::finishChunk(size_t chunkIndex) {
  return chunkState(chunkIndex).finishChunk();
}

// _____________________________________________________________________________
PatternId PatternCreator::getProvisionalId(const Pattern& pattern, Id subject) {
  AD_CORRECTNESS_CHECK(!pattern.empty());
  std::lock_guard lock{mutex_};
  auto [it, isNew] = patterns_.try_emplace(
      pattern, PatternInfo{static_cast<PatternId>(patterns_.size()), subject});
  if (isNew) {
    AD_CORRECTNESS_CHECK(patterns_.size() <
                         static_cast<size_t>(Pattern::NoPattern));
  } else if (idLess(subject, it->second.firstSubject_)) {
    it->second.firstSubject_ = subject;
  }
  return it->second.provisionalId_;
}

// _____________________________________________________________________________
void PatternCreator::consolidateChunk(size_t chunkIndex) {
  AD_CORRECTNESS_CHECK(chunkIndex == numChunksConsolidated_);
  ++numChunksConsolidated_;
  ChunkState& chunk = chunkState(chunkIndex);
  if (chunk.firstPart_.has_value()) {
    addOpenPart(std::move(chunk.firstPart_.value()));
    if (!chunk.spansWholeChunk_) {
      finishOpenSubject();
    }
  }
  if (!chunk.subjects_.empty()) {
    // The subjects inside the chunk are complete, so the open subject (which
    // precedes them) is complete as well.
    AD_CORRECTNESS_CHECK(!openSubject_.has_value());
    for (const auto& [subject, provisionalId] : chunk.subjects_) {
      appendRecord(subject, static_cast<PatternId>(provisionalId.getInt()));
    }
  }
  for (const auto& [subject, provisionalId] : chunk.pendingSubjects_) {
    provisionalIdOfPendingSubject_.emplace(subject, provisionalId);
  }
  numDistinctSubjectPredicatePairs_ += chunk.numSubjectPredicatePairs_;
  if (chunk.lastPart_.has_value()) {
    addOpenPart(std::move(chunk.lastPart_.value()));
  }
  chunks_.at(chunkIndex).reset();
}

// _____________________________________________________________________________
void PatternCreator::addOpenPart(SubjectAndPattern part) {
  if (openSubject_.has_value() && openSubject_->subject_ == part.subject_) {
    appendPredicates(openSubject_->pattern_, part.pattern_);
  } else {
    finishOpenSubject();
    openSubject_ = std::move(part);
  }
}

// _____________________________________________________________________________
void PatternCreator::finishOpenSubject() {
  if (!openSubject_.has_value()) {
    return;
  }
  const auto& [subject, pattern] = openSubject_.value();
  PatternId id = getProvisionalId(pattern, subject);
  appendRecord(subject, id);
  // The rows of an open subject are always pending, see `ChunkState`.
  provisionalIdOfPendingSubject_.emplace(subject, id);
  numDistinctSubjectPredicatePairs_ += pattern.size();
  openSubject_.reset();
}

// _____________________________________________________________________________
void PatternCreator::appendRecord(Id subject, PatternId provisionalId) {
  AD_CORRECTNESS_CHECK(
      !lastSubject_.has_value() || idLess(lastSubject_.value(), subject),
      "The subjects of the patterns must be strictly "
      "increasing");
  lastSubject_ = subject;
  recordBuffer_.push_back({subject, Id::makeFromInt(provisionalId)});
  ++numRecords_;
  if (recordBuffer_.size() >= RECORDS_PER_IO) {
    flushRecords();
  }
}

// _____________________________________________________________________________
void PatternCreator::flushRecords() {
  if (recordBuffer_.empty()) {
    return;
  }
  size_t numBytes = recordBuffer_.size() * sizeof(SubjectPatterns::Record);
  AD_CORRECTNESS_CHECK(
      subjectPatternsFile_.write(recordBuffer_.data(), numBytes) == numBytes);
  recordBuffer_.clear();
}

// ____________________________________________________________________________
std::unique_ptr<SubjectPatterns> PatternCreator::finish() {
  AD_CONTRACT_CHECK(!isFinished_, "`PatternCreator::finish` was called twice");
  AD_CONTRACT_CHECK(numChunksConsolidated_ == chunks_.size(),
                    "All the chunks have to be consolidated before "
                    "`PatternCreator::finish` is called");
  finishOpenSubject();
  flushRecords();
  subjectPatternsFile_.close();
  isFinished_ = true;

  // Number the patterns by their first subject, which is the order in which a
  // sequential pass over the triples in SPO order would number them.
  std::vector<const std::pair<const Pattern, PatternInfo>*> orderedPatterns;
  orderedPatterns.reserve(patterns_.size());
  for (const auto& entry : patterns_) {
    orderedPatterns.push_back(&entry);
  }
  ql::ranges::sort(orderedPatterns, idLess, [](const auto* entry) {
    return entry->second.firstSubject_;
  });
  std::vector<PatternId> finalIdOfProvisionalId(orderedPatterns.size());
  ad_utility::HashSet<Id> distinctPredicates;
  for (size_t i = 0; i < orderedPatterns.size(); ++i) {
    finalIdOfProvisionalId.at(orderedPatterns[i]->second.provisionalId_) =
        static_cast<PatternId>(i);
    distinctPredicates.insert(orderedPatterns[i]->first.begin(),
                              orderedPatterns[i]->first.end());
  }
  CompactVectorOfStrings<Id> patterns;
  patterns.build(orderedPatterns |
                 ql::views::transform([](const auto* entry) -> const Pattern& {
                   return entry->first;
                 }));
  PatternStatistics patternStatistics(numDistinctSubjectPredicatePairs_,
                                      numRecords_, distinctPredicates.size());
  writePatternsToFile(filename_, patterns, patternStatistics);
  printStatistics(patternStatistics, orderedPatterns.size());

  ad_utility::HashMap<Id, PatternId> finalIdOfPendingSubject;
  for (const auto& [subject, provisionalId] : provisionalIdOfPendingSubject_) {
    finalIdOfPendingSubject.emplace(subject,
                                    finalIdOfProvisionalId.at(provisionalId));
  }
  orderedPatterns.clear();
  patterns_.clear();
  provisionalIdOfPendingSubject_.clear();
  return std::make_unique<SubjectPatterns>(
      subjectPatternsFilename_, numRecords_, std::move(finalIdOfProvisionalId),
      std::move(finalIdOfPendingSubject));
}

// ____________________________________________________________________________
void PatternCreator::readPatternsFromFile(
    const std::string& filename, double& avgNumSubjectsPerPredicate,
    double& avgNumPredicatesPerSubject,
    uint64_t& numDistinctSubjectPredicatePairs,
    CompactVectorOfStrings<Id>& patterns) {
  // Read the pattern info from the patterns file.
  AD_LOG_INFO << "Reading patterns from file " << filename << " ..."
              << std::endl;

  // Read the subjectToPatternMap.
  ad_utility::serialization::FileReadSerializer patternReader(filename);

  // Read the statistics and the patterns.
  PatternStatistics statistics;
  patternReader >> statistics;
  patternReader >> patterns;

  numDistinctSubjectPredicatePairs =
      statistics.numDistinctSubjectPredicatePairs_;
  avgNumSubjectsPerPredicate = statistics.avgNumDistinctSubjectsPerPredicate_;
  avgNumPredicatesPerSubject = statistics.avgNumDistinctPredicatesPerSubject_;
}

// _____________________________________________________________________________
void PatternCreator::writePatternsToFile(
    const std::string& filename,
    const CompactVectorOfStrings<Pattern::value_type>& patterns,
    const PatternStatistics& statistics) {
  ad_utility::serialization::FileWriteSerializer patternWriter{filename};
  patternWriter << statistics;
  patternWriter << patterns;
}

// _____________________________________________________________________________
void PatternCreator::printStatistics(PatternStatistics patternStatistics,
                                     size_t numPatterns) const {
  AD_LOG_INFO << "Number of distinct patterns: " << numPatterns << std::endl;
  AD_LOG_INFO << "Number of subjects with pattern: " << numRecords_ << " [all]"
              << std::endl;
  AD_LOG_INFO << "Total number of distinct subject-predicate pairs: "
              << numDistinctSubjectPredicatePairs_ << std::endl;
  AD_LOG_INFO << "Average number of predicates per subject: "
              << absl::StrFormat(
                     "%.1f",
                     patternStatistics.avgNumDistinctPredicatesPerSubject_)
              << std::endl;
  AD_LOG_INFO << "Average number of subjects per predicate: "
              << absl::StrFormat(
                     "%.0f",
                     patternStatistics.avgNumDistinctSubjectsPerPredicate_)
              << std::endl;
}
