add_subdirectory(vocabulary)

# The local vocabulary, i.e. the words that are not part of the index's
# vocabulary but are created while a query is evaluated.
#
# NOTE: This has to be a separate library, and it must not depend on `index`:
# comparing two `Id`s calls `LocalVocabEntry::compareThreeWay` and
# `LocalVocabEntry::positionInVocab` (see `ValueId::compareThreeWay`), so EVERY
# library that compares `Id`s needs the symbols from `LocalVocabEntry.cpp`. That
# used to require the `index` library, which is why several files that
# conceptually belong to `src/parser` had to be compiled into `index`. The
# dependency on the actual index is now abstracted away by the minimal
# `LocalVocabContext` interface, whose only implementation is
# `LocalVocabContextImpl`, which is part of the `index` library below.
add_library(localVocab LocalVocabEntry.cpp LocalVocabContext.cpp LocalVocab.cpp)
qlever_target_link_libraries(localVocab qlever_util rdfTypes)

add_library(index
        Index.cpp IndexFormatVersion.cpp IndexImpl.cpp IndexImpl.Text.cpp
        IndexPermutationWriter.cpp PermutationPairSorter.cpp
        PermutationsBuilder.cpp
        IndexMetaData.cpp MetaDataHandler.cpp
        LocatedTriples.cpp Permutation.cpp TextMetaData.cpp
        DocsDB.cpp FTSAlgorithms.cpp
        CompressedRelationMetadata.cpp CompressedRelationReader.cpp
        CompressedRelationReaderBlockSelection.cpp compressedRelationWriter/CompressedRelationWriter.cpp
        chunkwisePermutationWriter/BoundaryConsolidator.cpp
        chunkwisePermutationWriter/ChunkWriter.cpp
        chunkwisePermutationWriter/ChunkwisePermutationWriter.cpp
        chunkwisePermutationWriter/ConcurrentCallbackDispatcher.cpp
        chunkwisePermutationWriter/Statistics.cpp
        DistinctCol0Ids.cpp
        PatternCreator.cpp ScanSpecification.cpp
        DeltaTriples.cpp TextScoring.cpp TextScoringEnum.cpp TextIndexReadWrite.cpp
        TextIndexBuilder.cpp GraphFilter.cpp IndexRebuilder.cpp GraphNameManager.cpp
        IndexFormatConverter.cpp IndexSwap.cpp
        IdTableUtils.cpp ExportIds.cpp LocalVocabContextImpl.cpp
        CompressedExternalIdTableSorterInstantiations.cpp
        InputFileSpecification.cpp
        TripleComponentConversions.cpp)
qlever_target_link_libraries(index qlever_util basicParser rdfParser vocabulary localVocab global)
if (NOT REDUCED_FEATURE_SET_FOR_CPP17)
    target_link_libraries(index PUBLIC Boost::url)
endif()
