// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_INDEX_INDEXFORMATCONVERTER_H
#define QLEVER_SRC_INDEX_INDEXFORMATCONVERTER_H

#include <string>

#include "backports/asio.h"
#include "global/Id.h"
#include "index/ConstantsIndexBuilding.h"
#include "index/IndexFormatVersion.h"
#include "util/Executor.h"

// The conversion of an index from the previous on-disk format to the current
// one, see `convertIndexToCurrentFormat` below. This is what the standalone
// `qlever-upgrade-index` executable (see `src/IndexUpgraderMain.cpp`) does;
// nothing else in QLever uses it.
namespace qlever::indexFormatConverter {

// The index format that this converter converts from, and the index format that
// it converts to. They are deliberately hardcoded here, because the conversion
// is specific to exactly this pair of formats: the *only* difference between
// them is that the datatype `Datatype::SecondaryVocabIndex` was inserted into
// the `Datatype` enum (directly after `Datatype::LocalVocabIndex`, see the note
// there), which renumbered the datatypes after it. The `Id`s of an index in the
// source format are therefore converted by rewriting their datatype bits, and
// nothing else in the index changes.
//
// The target format is not the current index format, but the one that directly
// precedes it (`qlever::indexFormatVersionWithLatMajorGeoPoints`), which the
// current version of QLever loads without conversion: it differs from the
// current format only in the encoding of geo points, and the source format
// encodes geo points in the same way as the target format.
//
// NOTE: There is deliberately no conversion of the geo points to the current
// `ZOrder` encoding. We did write a draft in #3432 and it worked fine, but it's
// a lot of code that needs to be reviewed and maintained. Instead, we decided
// to keep support for the `LatMajor` encoding of geo points, so that versions
// of QLever with the new encoding can still load an index with the old
// encoding (with a deprecation warning, and the index can be rebuilt with the
// new one). When there are no geo points in the index, there is no friction at
// all. The only drawback is that we have to support two different encodings of
// geo points in the code base, at least for some time.
//
// `convertIndexToCurrentFormat` checks that the source format still is the
// previous index format (`qlever::previousIndexFormatVersion`) and that the
// target format still can be loaded by the current version of QLever (see
// `qlever::isLoadableIndexFormatVersion`), so that this converter cannot
// silently be applied to a different change of the index format.
inline const IndexFormatVersion sourceVersion{
    1572 | indexFormatFlags, DateYearOrDuration{Date{2024, 10, 22}}};
inline const IndexFormatVersion targetVersion{
    3159 | indexFormatFlags, DateYearOrDuration{Date{2026, 9, 1}}};

// Return a human-readable description of the two index formats above and of
// their difference. This is the overview message of `qlever-upgrade-index`.
std::string conversionDescription();

// Convert a single `Id` from the source format to the target format. As only
// the numbering of the `Datatype` enum differs between the two (see above),
// this only rewrites the datatype bits and leaves the value bits untouched. In
// particular, the conversion preserves the order of any two `Id`s, which is why
// a permutation can be converted by rewriting its `Id`s one by one, without
// having to sort it again (there is a `static_assert` for this in the
// implementation).
//
// Throw if `id` is not a valid `Id` of the source format, and also if it is of
// type `LocalVocabIndex`, which must never be stored on disk (such an `Id`
// holds a pointer into the memory of the process that created it).
Id convertId(Id id);

// Convert the index with the base name `oldBasename` from the source format to
// the target format and write the result to the base name `newBasename`. The
// index at `oldBasename` is left unchanged, and the two base names must be
// different.
//
// All files that contain `Id`s are rewritten (the permutations, the patterns,
// and the materialized views), all other files are copied unchanged (the
// vocabulary, the text index, and the settings). Note that the text index needs
// no conversion, because it stores plain integers and reconstructs the `Id`s
// when it is read (see `index/TextIndexReadWrite.cpp`), and that the same holds
// for the vocabulary, which stores no `Id`s at all.
//
// Throw if the index at `oldBasename` does not exist, if it is not in the
// source format (in particular if it already is in the target format), if its
// materialized views are not in the corresponding format either, if it has
// persisted updates (see `UPDATE_TRIPLES_SUFFIX`; those have to be materialized
// into the index or deleted before the conversion), or if any of the files at
// `newBasename` already exist.
//
// The permutations are read and written on the `executor`.
void convertIndexToCurrentFormat(const std::string& oldBasename,
                                 const std::string& newBasename,
                                 qlever::Executor executor);

// The directory (inside the directory of the index) in which
// `upgradeIndexInPlace` below stages the upgraded index, and the directory to
// which it retires the index in the old format. The names are deliberately
// different from the `rebuild.<datetime>.tmp` and `previous.<datetime>`
// directories of the runtime index rebuild (see
// `Qlever::makeIndexRebuildConfig`), which have nothing to do with an upgrade;
// in particular, the `--rebuild-keep-previous-index-dirs` policy only
// considers `previous.*` directories and hence never deletes a retired index
// in the old format.
inline constexpr std::string_view stagingDirPrefix = "index-in-new-format.";
inline constexpr std::string_view retiredDirPrefix = "index-in-old-format.";

// Upgrade the index with the given base name from the source format to the
// target format in place, via `convertIndexToCurrentFormat` above (see there
// for what is converted and for the errors that abort the upgrade before it
// writes anything). "In place" works as follows:
//
// 1. The upgraded index is written to the staging directory
//    `<stagingDirPrefix><current datetime>.tmp` inside the directory of the
//    index.
// 2. Check that the upgraded index can be loaded and that the number of
//    triples of each of its permutations matches the configuration of the
//    index that was upgraded.
// 3. Only then, the index in the old format is moved to the directory
//    `<retiredDirPrefix><datetime of the build of that index>`, the upgraded
//    index is moved to the base name the old index lived at (so that a server
//    start with the same base name now loads it), and the then empty staging
//    directory is removed.
//
// If the upgrade fails in step 1 or 2, the original index is untouched and
// the staging directory is left behind for inspection; it can simply be
// deleted (a later retry stages into a fresh directory).
//
// The permutations are read and written on the `executor`.
void upgradeIndexInPlace(const std::string& basename,
                         qlever::Executor executor);

}  // namespace qlever::indexFormatConverter

#endif  // QLEVER_SRC_INDEX_INDEXFORMATCONVERTER_H
