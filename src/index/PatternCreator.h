//  Copyright 2022, University of Freiburg,
//  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>

/**
 * \file Contains functionality to create triples that are sorted by SPO, write
 *       these patterns to disk, and to read them from disk.
 */

#ifndef QLEVER_SRC_INDEX_PATTERNCREATOR_H
#define QLEVER_SRC_INDEX_PATTERNCREATOR_H

#include <absl/functional/function_ref.h>

#include <array>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "engine/idTable/CompressedExternalIdTable.h"
#include "global/Id.h"
#include "global/Pattern.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/ExternalSortFunctors.h"
#include "index/chunkwisePermutationWriter/ChunkHook.h"
#include "util/CompactStringVector.h"
#include "util/File.h"
#include "util/HashMap.h"
#include "util/NoCopyNoMove.h"
#include "util/serializer/SerializeArrayOrTuple.h"
#include "util/serializer/Serializer.h"

/// Several statistics for the patterns, as well as the functionality to
/// serialize them.
struct PatternStatistics {
 public:
  // The number of distinct subject-predicate pairs contained in the patterns.
  uint64_t numDistinctSubjectPredicatePairs_;
  // The average number of distinct predicates per subject.
  double avgNumDistinctPredicatesPerSubject_;
  // The average number of distinct subjects per predicate.
  double avgNumDistinctSubjectsPerPredicate_;

  /// Uninitialized default construction, necessary for the serialization to
  /// work.
  PatternStatistics() = default;

  /// Construct from the number of distinct subject-predicate pairs, the number
  /// of distinct subjects, and the number of distinct predicates. The average
  /// statistics are calculated inside this constructor.
  PatternStatistics(uint64_t numDistinctSubjectPredicate,
                    uint64_t numDistinctSubjects,
                    uint64_t numDistinctPredicates)
      : numDistinctSubjectPredicatePairs_{numDistinctSubjectPredicate},
        avgNumDistinctPredicatesPerSubject_{
            static_cast<double>(numDistinctSubjectPredicatePairs_) /
            static_cast<double>(numDistinctSubjects)},
        avgNumDistinctSubjectsPerPredicate_{
            static_cast<double>(numDistinctSubjectPredicatePairs_) /
            static_cast<double>(numDistinctPredicates)} {}

  /// Symmetric serialization.
  AD_SERIALIZE_FRIEND_FUNCTION(PatternStatistics) {
    serializer | arg.avgNumDistinctPredicatesPerSubject_;
    serializer | arg.avgNumDistinctSubjectsPerPredicate_;
    serializer | arg.numDistinctSubjectPredicatePairs_;
  }
};

// The patterns of all the subjects, as computed by the `PatternCreator` (see
// below), which are needed to build the OSP and OPS permutations and the
// `ql:has-pattern` triples. The mapping from the subjects to their patterns is
// stored on disk, sorted by the subjects, in a temporary file that is deleted
// by the destructor.
//
// This class is the `ChunkHook` (see `ChunkHook.h`) of the writer of the OSP
// and OPS permutations: it transforms the input blocks (with the columns
// `S P O G PatternOfS`, where the patterns of the subjects are still
// provisional, see `PatternCreator`) into blocks with the columns
// `S P O G PatternOfS PatternOfO`, which have the final pattern IDs. As the
// input of each chunk is sorted by the object, the patterns of the objects are
// looked up via a merge join of the objects of the chunk with the subjects in
// the file, which reads the file in large consecutive pieces (a binary search
// in the file only skips the subjects that no object of the chunk refers to).
class SubjectPatterns : public chunkwisePermutationWriter::ChunkHook,
                        public ad_utility::NoCopyNoMove {
 public:
  using PatternId = Pattern::PatternId;
  // A record of the file: a subject and its provisional pattern ID (as an `Id`
  // of type `Int`).
  using Record = std::array<Id, 2>;

 private:
  std::string filename_;
  ad_utility::File file_;
  size_t numRecords_;
  // The final ID of each provisional pattern ID, see `PatternCreator::finish`.
  std::vector<PatternId> finalIdOfProvisionalId_;
  // The final pattern IDs of the subjects whose triples have been passed on
  // with the `PatternCreator::pendingPatternId()`.
  ad_utility::HashMap<Id, PatternId> finalIdOfPendingSubject_;

  // The reader of the file for each chunk of the merge of the OSP and OPS
  // permutations, created on demand, see `transformInputBlock`.
  class Reader;
  std::vector<std::unique_ptr<Reader>> readers_;

 public:
  // Create from the file with the given `filename`, which contains
  // `numRecords` records sorted by the subject (see `Record`), and the
  // mappings to the final pattern IDs (see the members above).
  SubjectPatterns(std::string filename, size_t numRecords,
                  std::vector<PatternId> finalIdOfProvisionalId,
                  ad_utility::HashMap<Id, PatternId> finalIdOfPendingSubject);

  // Delete the file.
  ~SubjectPatterns() override;

  // Return the number of subjects (each of which has a pattern).
  size_t numSubjects() const { return numRecords_; }

  // Call `function(subject, finalPatternId)` for all the subjects, in the
  // order of the subjects.
  void forEachSubject(absl::FunctionRef<void(Id, PatternId)> function) const;

  // The implementation of the `ChunkHook` for the OSP and OPS permutations,
  // see above.
  void start(size_t numChunks) override;
  chunkwisePermutationWriter::Block transformInputBlock(
      size_t chunkIndex, chunkwisePermutationWriter::Block block) override;
  chunkwisePermutationWriter::SharedBlock finishChunk(
      size_t chunkIndex) override;

 private:
  // Return the final pattern ID of the `subject`, given the
  // `provisionalPatternId` of the subject-pattern column of the triple.
  PatternId finalSubjectPattern(Id subject, Id provisionalPatternId) const;
};

/// Handle the creation and serialization of the patterns to and from disk.
/// Reading the patterns from disk is done via the static function
/// `readPatternsFromFile`.
///
/// The patterns are created while the SPO and SOP permutations are written:
/// the `PatternCreator` is the `ChunkHook` of the writer of these permutations
/// (see `ChunkHook.h`), so it sees the triples of each chunk of the (parallel)
/// merge in SPO order, and the chunks in order during the consolidation. For
/// every subject it determines the pattern (the sorted list of its distinct
/// predicates), and it replaces each block of triples that is passed on to the
/// sorter of the OSP and OPS permutations by a block with the additional
/// column `PatternOfS`. After the last chunk, `finish` writes the patterns to
/// disk and returns the `SubjectPatterns`.
///
/// The chunks run concurrently, which has the following consequences:
///
/// * The pattern IDs are assigned via a map that the chunks share (each chunk
///   caches the IDs that it has already seen). Hence they depend on the timing
///   of the chunks and are only provisional. `finish` renumbers the patterns
///   by their first subject, which yields exactly the IDs that a sequential
///   pass over all the triples would assign. The provisional IDs in the
///   `PatternOfS` column are replaced by the final ones when the OSP and OPS
///   permutations are written, see `SubjectPatterns`.
/// * The pattern of the first and of the last subject of a chunk is only known
///   once the neighboring chunks are done, because the subject may continue
///   there. The rows of these subjects therefore get the special
///   `pendingPatternId()` in the `PatternOfS` column, and their pattern is
///   determined during the consolidation of the chunks, which concatenates the
///   parts of such a subject in the order of the chunks. The same holds for a
///   subject with so many triples that buffering them until the pattern of the
///   subject is complete would use too much memory (see
///   `maxBufferedRowsPerSubject_`).
class PatternCreator : public chunkwisePermutationWriter::ChunkHook,
                       public ad_utility::NoCopyNoMove {
 public:
  using PatternId = Pattern::PatternId;
  using OSPSorter4Cols =
      ad_utility::CompressedExternalIdTableSorter<SortByOSP,
                                                  NumColumnsIndexBuilding + 1>;

  // Return the ID in the `PatternOfS` column of a row whose subject's pattern
  // is determined later, see above.
  static constexpr Id pendingPatternId() { return Id::makeUndefined(); }

 private:
  // The file to which the patterns will be written.
  std::string filename_;
  // The maximal number of rows of a subject that a chunk buffers to wait for
  // the pattern of the subject, see above.
  size_t maxBufferedRowsPerSubject_;

  // The provisional ID of each pattern, together with the first subject (in
  // the order of the `Id`s) that has the pattern, protected by `mutex_`.
  struct PatternInfo {
    PatternId provisionalId_;
    Id firstSubject_;
  };
  std::mutex mutex_;
  ad_utility::HashMap<Pattern, PatternInfo> patterns_;

  // A subject together with its (possibly incomplete) pattern.
  struct SubjectAndPattern {
    Id subject_;
    Pattern pattern_;
  };

  // The state of each chunk, see the `.cpp` file.
  class ChunkState;
  std::vector<std::unique_ptr<ChunkState>> chunks_;

  // The state of the consolidation, which runs on a single thread. The subject
  // that may continue in the next chunk, the file to which the subjects and
  // their provisional pattern IDs are written (in the order of the subjects,
  // see `SubjectPatterns`), and the provisional IDs of the subjects whose rows
  // have been passed on with the `pendingPatternId()`.
  size_t numChunksConsolidated_ = 0;
  std::optional<SubjectAndPattern> openSubject_;
  std::string subjectPatternsFilename_;
  ad_utility::File subjectPatternsFile_;
  std::vector<SubjectPatterns::Record> recordBuffer_;
  size_t numRecords_ = 0;
  std::optional<Id> lastSubject_;
  ad_utility::HashMap<Id, PatternId> provisionalIdOfPendingSubject_;
  uint64_t numDistinctSubjectPredicatePairs_ = 0;
  bool isFinished_ = false;

 public:
  // The patterns will be written to the file `filename`. Temporary files use
  // `filename` as their prefix. For the `maxBufferedRowsPerSubject` see
  // above, the index build uses `MAX_BUFFERED_ROWS_PER_SUBJECT_FOR_PATTERNS`.
  PatternCreator(std::string filename, size_t maxBufferedRowsPerSubject);

  // Delete the temporary file if `finish` hasn't been called.
  ~PatternCreator() override;

  // The implementation of the `ChunkHook` for the SPO and SOP permutations,
  // see above. The blocks have the columns `S P O G`, the blocks that are
  // passed on have the columns `S P O G PatternOfS`.
  void start(size_t numChunks) override;
  chunkwisePermutationWriter::SharedBlock processBlock(
      size_t chunkIndex,
      chunkwisePermutationWriter::SharedBlock block) override;
  chunkwisePermutationWriter::SharedBlock finishChunk(
      size_t chunkIndex) override;
  void consolidateChunk(size_t chunkIndex) override;

  // Write the patterns to disk after all the chunks have been consolidated,
  // log some statistics, and return the patterns of the subjects. May only be
  // called once.
  std::unique_ptr<SubjectPatterns> finish();

  // Read the patterns from the files with the given `basename`. The patterns
  // must have been written to files with this `basename` using
  // `PatternCreator`. The patterns and all their statistics will be written
  // to the various arguments.
  static void readPatternsFromFile(const std::string& filename,
                                   double& avgNumSubjectsPerPredicate,
                                   double& avgNumPredicatesPerSubject,
                                   uint64_t& numDistinctSubjectPredicatePairs,
                                   CompactVectorOfStrings<Id>& patterns);

  // Write the given patterns and their statistics to files with the given
  // `filename`.
  static void writePatternsToFile(
      const std::string& filename,
      const CompactVectorOfStrings<Pattern::value_type>& patterns,
      const PatternStatistics& patternStatistics);

 private:
  // Return the state of the chunk with the given `chunkIndex`, which is
  // created on demand.
  ChunkState& chunkState(size_t chunkIndex);

  // Return the provisional ID of the `pattern` of the `subject` (thread-safe).
  PatternId getProvisionalId(const Pattern& pattern, Id subject);

  // The functions of the consolidation. Add the `part` of a subject that may
  // continue in a neighboring chunk (merge it into the `openSubject_` if that
  // is the same subject, otherwise finish the `openSubject_` and replace it),
  // finish the `openSubject_` (if any), append a record to the file of the
  // subjects, and write the buffered records.
  void addOpenPart(SubjectAndPattern part);
  void finishOpenSubject();
  void appendRecord(Id subject, PatternId provisionalId);
  void flushRecords();

  void printStatistics(PatternStatistics patternStatistics,
                       size_t numPatterns) const;
};

#endif  // QLEVER_SRC_INDEX_PATTERNCREATOR_H
