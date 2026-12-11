add_subdirectory(configManager)
add_subdirectory(memorySize)
add_subdirectory(http)

# The lowest layer: string helpers that depend on nothing but the standard
# library and ICU. Kept separate so that leaf targets (for example
# `LocaleManagerTest`) can use them without pulling in all of `qlever_util`.
add_library(stringUtils StringUtils.cpp)
qlever_target_link_libraries(stringUtils)

# Parsing and resolving of IRI references (RFC 3986 and RFC 3987). This is
# needed by `rdfTypes`, so it must not be part of `qlever_util`.
add_library(parsedIri ParsedIri.cpp)
qlever_target_link_libraries(parsedIri stringUtils)

# The error handling for the ANTLR-generated parsers. This has to be separate
# from `qlever_util`, because `rdfTypes` (which `qlever_util` depends on) needs
# it, and a single library would therefore be a cyclic dependency.
add_library(antlrErrorHandling antlr/ANTLRErrorHandling.cpp antlr/GenerateAntlrExceptionMetadata.cpp ParseException.cpp)
qlever_target_link_libraries(antlrErrorHandling stringUtils antlr4_umbrella)

# The general-purpose utilities. Everything in here may depend on `rdfTypes`,
# so nothing that `rdfTypes` itself needs must be added to this library.
add_library(qlever_util GlobalExecutor.cpp FairShareExecutor.cpp BinaryDiffApplier.cpp RegexSet.cpp ParseableDuration.cpp UnitOfMeasurement.cpp Date.cpp DateYearDuration.cpp Duration.cpp CancellationHandle.cpp LazyJsonParser.cpp BlankNodeManager.cpp IoUringManager.cpp FilesystemHelpers.cpp QueryEventLog.cpp ResourceMonitor.cpp KernelBugWorkaround.cpp)
qlever_target_link_libraries(qlever_util antlrErrorHandling s2 pb_util pb_util_geo pb_util_json rdfTypes antlr4_umbrella)

# The ZSTD helpers for frames that consist of independently compressed
# sections, see `compressionUsingZstd/SectionedZstdFrame.h`.
add_library(zstdHelpers compressionUsingZstd/ZstdFrameHeader.cpp
        compressionUsingZstd/ZstdFrameBlocks.cpp
        compressionUsingZstd/ZstdSkippableFrame.cpp
        compressionUsingZstd/ZstdHandWrittenBlocks.cpp
        compressionUsingZstd/ZstdIndependentUnit.cpp
        compressionUsingZstd/SectionedZstdFrame.cpp)
qlever_target_link_libraries(zstdHelpers)

add_subdirectory(metrics)
