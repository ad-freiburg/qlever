include(GoogleTest)

# The test binaries are not shipped and link without LTO (see
# `QLEVER_ENABLE_LTO` in the top-level `CMakeLists.txt`). With GCC, also compile
# them without LTO, so that no (unused) GIMPLE bytecode is generated for them.
#
# NOTE: `add_compile_options` sets a directory property that applies to all
# targets created afterwards in this directory and its subdirectories (in
# particular `testUtil` below, which is why this block comes first), and never
# to the parent directory.
if (QLEVER_ENABLE_LTO AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    add_compile_options(-fno-lto)
endif()

# Emscripten link options for all test binaries:
# - `-sPROXY_TO_PTHREAD`: run `main` on a pthread. Emscripten starts threads
#   and frees the stacks of finished threads on the main JavaScript thread, so a
#   test that blocks the main thread would otherwise starve both.
# - `-sEXIT_RUNTIME=1`: exit when `main` returns (required with the above).
# - `-sGROWABLE_ARRAYBUFFERS=2`: avoid a check for memory growth on every memory
#   access from JavaScript (requires Node.js >= 26).
# - `-O1`: link without `wasm-opt -O3` (the objects are still compiled with
#   `-O3`). This makes linking ~35x faster, and the tests even run faster.
if (EMSCRIPTEN)
    add_link_options(
            -sPROXY_TO_PTHREAD -sEXIT_RUNTIME=1 -sGROWABLE_ARRAYBUFFERS=2 -O1)
endif ()

# Needed for creating the `testUtil` library.
add_subdirectory(util EXCLUDE_FROM_ALL)

# Link binary ${basename} against QLever's own `main` function (see
# `util/QleverTestMain.cpp`, it also checks that the tests reset the runtime
# parameters), the threading library, the general test utilities and all
# libraries that are specified as additional arguments.
function(linkTest basename)
    qlever_target_link_libraries(${basename} ${ARGN} GTest::gtest GTest::gmock qleverTestMain ${CMAKE_THREAD_LIBS_INIT} global)
    # Reuse the precompiled headers of `testUtil`. This requires the same
    # compiler flags and definitions as `testUtil`, so only tests that link
    # against `testUtil` qualify (otherwise, e.g., the definitions of
    # OpenTelemetry are missing, and GCC ignores the precompiled header, but
    # still includes all its headers).
    if (USE_PRECOMPILED_HEADERS AND "testUtil" IN_LIST ARGN)
        target_precompile_headers(${basename} REUSE_FROM testUtil)
    endif ()
endfunction()

# Add the executable ${basename} that is compiled from the source file
# "${basename}".cpp
function(addTest basename)
    add_executable(${basename} "${basename}.cpp")
endfunction()

# Usage: `linkAndDiscoverTest(basename, [additionalLibraries...]`
# Link the executable `basename` against a `main` function (see `linkTest`), the threading library,
# and all `additionLibraries` which are passed as arguments.
# Then register the test cases from the executable with `ctest` (see
# `QLEVER_ONE_TEST_CASE_PER_FILE` in the top-level `CMakeLists.txt` for the two
# possible regimes).
# Typically you should use `addAndLinkTest` (below) but this function can be used,
# if a test binary requires multiple sources
function(linkAndDiscoverTest basename)
    linkTest(${basename} ${ARGN})
    if (QLEVER_ONE_TEST_CASE_PER_FILE)
        add_test(NAME ${basename} COMMAND ${basename})
    else ()
        gtest_discover_tests(${basename} ${basename} DISCOVERY_TIMEOUT 600 PROPERTIES LABELS "${basename}")
    endif ()
endfunction()

# Same as `linkAndDiscoverTest`, but marks the discovered tests as
# `RUN_SERIAL` so that ctest does not run them concurrently with other tests.
# Use this only for tests whose behaviour depends on wall-clock timing
# (e.g. `TimerTest`, `ProgressBarTest`), where concurrent load on the
# machine would otherwise make them flaky. Filename-clash parallelism
# issues should be fixed via per-test unique filenames instead.
function(linkAndDiscoverTestSerial basename)
    linkTest(${basename} ${ARGN})
    if (QLEVER_ONE_TEST_CASE_PER_FILE)
        add_test(NAME ${basename} COMMAND ${basename})
        set_tests_properties(${basename} PROPERTIES RUN_SERIAL TRUE)
    else ()
        gtest_discover_tests(${basename} ${basename} DISCOVERY_TIMEOUT 600 PROPERTIES RUN_SERIAL
                TRUE LABELS "${basename}")
    endif ()
endfunction()

if (SINGLE_TEST_BINARY)
    message(STATUS "All tests are linked into a single executable `QLeverAllUnitTestsMain`")
    add_executable(QLeverAllUnitTestsMain)
    qlever_target_link_libraries(QLeverAllUnitTestsMain gtest gmock qleverTestMain testUtil ${CMAKE_THREAD_LIBS_INIT})
    # The following line (as opposed to using `gtest_discover_tests`) has the effect that `ctest` will treat all the
    # unit tests as a single test case and will simply run the executable (using the main function from `qleverTestMain`).
    # This decreases the runtime overhead per unit tests in particular for sanitizer builds.
    add_test(NAME QLeverAllUnitTests COMMAND $<TARGET_FILE:QLeverAllUnitTestsMain>)
else ()
    message(STATUS "The tests are split over multiple binaries")

endif ()

# The shared implementation of the `addLinkAndDiscoverTest*` family below.
# `discoverFunction` is the name of the function used to link and discover the
# tests, i.e. either `linkAndDiscoverTest` or its serial variant
# `linkAndDiscoverTestSerial`.
function(addLinkAndDiscoverTestImpl discoverFunction basename)
    if (SINGLE_TEST_BINARY)
        target_sources(QLeverAllUnitTestsMain PUBLIC ${basename}.cpp)
        qlever_target_link_libraries(QLeverAllUnitTestsMain ${ARGN})
    else ()
        addTest(${basename})
        cmake_language(CALL ${discoverFunction} ${basename} ${ARGN})
    endif ()

endfunction()

# Usage: `addAndLinkTest[NoLibs](basename, [additionalLibraries...]`
# Add a GTest/GMock test case that is called `basename` and compiled from a file called
# `basename.cpp`. All tests are linked against a `main` function (see `linkTest`) and the threading library.
# additional libraries against which the test case has to be linked can be specified as
# additional arguments after the `basename`

# This function links the test against `testUtil` (basically all of QLever).
function(addLinkAndDiscoverTest basename)
    addLinkAndDiscoverTestImpl(linkAndDiscoverTest ${basename} ${ARGN} testUtil)
endfunction()

# This function links only against Gtest + the explicitly specified libraries.
# It can be used for tests of standalone utils that don't require the rest of QLever.
function(addLinkAndDiscoverTestNoLibs basename)
    addLinkAndDiscoverTestImpl(linkAndDiscoverTest ${basename} ${ARGN})
endfunction()


# Add a GTest/GMock test case that is called `basename` and compiled from a file called
# `basename.cpp`. All tests are linked against a `main` function (see `linkTest`) and the threading library.
# In contrast to `addLinkAndDiscoverTest` this doesn't let ctest run all subtests individually,
# but all at once to reduce overhead in the CI pipeline.
function(addLinkAndRunAsSingleTest basename)
    if (SINGLE_TEST_BINARY)
        target_sources(QLeverAllUnitTestsMain PUBLIC ${basename}.cpp)
        qlever_target_link_libraries(QLeverAllUnitTestsMain ${ARGN})
    else ()
        addTest(${basename})
        linkTest(${basename} testUtil ${ARGN})
        add_test(NAME ${basename} COMMAND ${basename})
    endif ()

endfunction()

# Serial variants of `addLinkAndDiscoverTest` / `addLinkAndDiscoverTestNoLibs`.
# See `linkAndDiscoverTestSerial` for the policy on when to use them.
function(addLinkAndDiscoverTestSerial basename)
    addLinkAndDiscoverTestImpl(linkAndDiscoverTestSerial ${basename} ${ARGN} testUtil)
endfunction()

function(addLinkAndDiscoverTestSerialNoLibs basename)
    addLinkAndDiscoverTestImpl(linkAndDiscoverTestSerial ${basename} ${ARGN})
endfunction()

# Only compile and link the test, but do not run it.
# Usage: Same as for the two functions above.
function(addAndLinkTest basename)
    addTest(${basename})
    linkTest(${basename} ${ARGN})
endfunction()

# The directory with the test data that is checked in (currently only an index
# in the previous index format, see `data/oldIndexFormat/README.md`). Tests must
# only read from this directory; anything they write belongs into their working
# directory. Emscripten tests cannot access the host filesystem, so tests that
# read from it have to embed it into their binary (see `index/CMakeLists.txt`).
set(QLEVER_TEST_DATA_DIR "${CMAKE_CURRENT_SOURCE_DIR}/data")
add_compile_definitions(QLEVER_TEST_DATA_DIR="${QLEVER_TEST_DATA_DIR}")

add_subdirectory(engine)
add_subdirectory(parser)
add_subdirectory(index)
add_subdirectory(backports)
add_subdirectory(rdfTypes)
add_subdirectory(joinAlgorithms)
add_subdirectory(libqlever)
add_subdirectory(parallelBlockMerge)
add_subdirectory(blockSort)
add_subdirectory(sampleSort)

# Only register tests whose libraries are built (not the case for Emscripten).
if (TARGET benchmark)
    addLinkAndDiscoverTestSerial(BenchmarkMeasurementContainerTest benchmark testUtil)

    addLinkAndDiscoverTest(ResultTableColumnOperationsTest benchmark testUtil)
endif ()

if (TARGET server)
    addLinkAndDiscoverTest(ServerTest engine server)

    addLinkAndDiscoverTest(HttpApiHelpersTest server)

    addLinkAndDiscoverTest(GraphStoreProtocolTest engine server)
endif ()

addLinkAndDiscoverTest(SparqlProtocolTest engine)

addLinkAndDiscoverTest(UrlParserTest)

addLinkAndDiscoverTest(ParsedRequestBuilderTest engine)

addLinkAndDiscoverTest(ExceptionHandlingTest)

addLinkAndDiscoverTest(ValueIdComparatorsTest qlever_util)

addLinkAndDiscoverTest(SparqlParserTest sparqlParser engine sparqlExpressions)

addLinkAndDiscoverTest(VariableCounterTest sparqlParser engine)

addLinkAndDiscoverTest(StringUtilsTest qlever_util)

addLinkAndDiscoverTest(RegexSetTest qlever_util)

addLinkAndDiscoverTest(BinaryDiffApplierTest qlever_util)

addLinkAndDiscoverTestNoLibs(ConstexprSmallStringTest)

addLinkAndDiscoverTestNoLibs(ReusableBufferTest)

addLinkAndDiscoverTest(CryptographicHashUtilsTest qlever_util)

addLinkAndDiscoverTest(CacheTest)

addLinkAndDiscoverTestSerialNoLibs(ConcurrentCacheTest)

# This test also seems to use the same filenames and should be fixed.
addLinkAndDiscoverTest(FileTest)

addLinkAndDiscoverTest(Simple8bTest)

addLinkAndDiscoverTest(WordsAndDocsFileParserTest sparqlParser)

addLinkAndDiscoverTest(IndexMetaDataTest index)

addLinkAndDiscoverTest(IndexTest index)

addLinkAndDiscoverTest(ReifiedTripleTermIndexTest index engine sparqlParser)

addLinkAndDiscoverTest(PermutationTest index)

addLinkAndDiscoverTest(LocatedTriplesTest index)

addLinkAndDiscoverTest(IdTripleTest index)

addLinkAndDiscoverTest(TextMetaDataTest index)

addLinkAndDiscoverTestNoLibs(ZipMergeUniqueViewTest)

addLinkAndDiscoverTestNoLibs(SortedSequenceTest)

addLinkAndDiscoverTest(RebuildIndexStrategyTest qlever_util)

addLinkAndDiscoverTest(KeepPreviousIndexDirsTest qlever)

addLinkAndDiscoverTest(DeltaTriplesTest index)

addLinkAndDiscoverTest(UpdateMetadataTest index)

addLinkAndDiscoverTest(IdTableUtilsTest engine)

addLinkAndDiscoverTest(JoinTest engine)

addLinkAndDiscoverTest(TextLimitOperationTest engine)

addLinkAndDiscoverTest(QueryPlannerTest engine)

addLinkAndDiscoverTest(QueryPlannerSpatialJoinTest engine)

addLinkAndDiscoverTestNoLibs(HashMapTest)

addLinkAndDiscoverTestNoLibs(StringPairHashMapTest)

addLinkAndDiscoverTest(HashSetTest)

addLinkAndDiscoverTest(HashContainersWithAllocatorTest)
# Emscripten's clang crashes on this file at -O2/-O3 (in `Instruction::clone`
# in a loop pass on `testExceptionSafety`). The precompiled header is compiled
# with -O3 and hence cannot be used.
if (EMSCRIPTEN)
    set_source_files_properties(HashContainersWithAllocatorTest.cpp PROPERTIES
            COMPILE_OPTIONS "-O1" SKIP_PRECOMPILE_HEADERS ON)
endif ()

addLinkAndDiscoverTest(GroupByTest engine)

addLinkAndDiscoverTest(VocabularyGeneratorTest index)

addLinkAndDiscoverTest(HasPredicateScanTest engine)

addLinkAndDiscoverTest(ExternalOverflowStorageTest)

addLinkAndDiscoverTest(UnionTest engine)

if (SINGLE_TEST_BINARY)
    target_sources(QLeverAllUnitTestsMain PUBLIC TokenTest.cpp TokenTestCtreHelper.cpp)
    qlever_target_link_libraries(QLeverAllUnitTestsMain sparqlParser qlever_util)
else ()
    add_executable(TokenTest TokenTest.cpp TokenTestCtreHelper.cpp)
    linkAndDiscoverTest(TokenTest sparqlParser qlever_util)
endif ()

addLinkAndDiscoverTestNoLibs(RdfParserTest index)

addLinkAndDiscoverTest(IdTableTest qlever_util)

addLinkAndDiscoverTest(TransitivePathTest engine)

addLinkAndDiscoverTest(TransitivePathGraphSearchTest engine)

addLinkAndDiscoverTest(PathSearchTest engine)

addLinkAndDiscoverTest(TupleHelpersTest)

addLinkAndDiscoverTest(ParsedIriTest)

addLinkAndDiscoverTestNoLibs(StringSortComparatorTest qlever_util)

addLinkAndDiscoverTestNoLibs(LocaleManagerTest stringUtils)

addLinkAndDiscoverTestNoLibs(GenericCharTraitsTest)

addLinkAndDiscoverTest(PriorityQueueTest)

addLinkAndDiscoverTestNoLibs(SynchronizedTest)

addLinkAndDiscoverTest(VectorWithMemoryLimitTest)

addLinkAndDiscoverTest(ContainersWithAllocatorTest)

addLinkAndDiscoverTest(StringWithAllocatorTest)

addLinkAndDiscoverTestNoLibs(AllocatorPmrTest)

addLinkAndDiscoverTestNoLibs(AllocateSharedTest)

addLinkAndDiscoverTestNoLibs(AllocatorMemoryResourceTest)

addLinkAndDiscoverTestNoLibs(AllocatorBackendTest)

addLinkAndDiscoverTestNoLibs(MemoryLimitTrackerTest)

addLinkAndDiscoverTestNoLibs(MaybeOwningPtrTest)

addLinkAndDiscoverTestNoLibs(ThreadLocalMemberTest)

addLinkAndDiscoverTestNoLibs(AlignedAllocatorTest)

addLinkAndDiscoverTest(MinusTest engine)

addLinkAndDiscoverTestNoLibs(SerializerTest)

addLinkAndDiscoverTestNoLibs(ParametersTest qlever_util)

addLinkAndDiscoverTestNoLibs(ConstructDeduplicationModeTest)

addLinkAndDiscoverTest(ZstdCompressionTest zstd ${cmake_thread_libs_init})

addLinkAndDiscoverTest(ZstdFrameHelpersTest zstdHelpers zstd)

addLinkAndDiscoverTest(ZstdFrameHeaderTest zstdHelpers zstd)

addLinkAndDiscoverTest(ZstdFrameBlocksTest zstdHelpers zstd)

addLinkAndDiscoverTest(ZstdSkippableFrameTest zstdHelpers zstd)

addLinkAndDiscoverTest(ZstdIndependentUnitTest zstdHelpers zstd)

addLinkAndDiscoverTest(SectionedZstdFrameTest zstdHelpers zstd)

addLinkAndDiscoverTest(CompressedBlockFileTest zstd ${cmake_thread_libs_init})

addLinkAndDiscoverTest(TaskQueueTest)

addLinkAndDiscoverTest(TaskQueueOnExecutorTest)

addLinkAndDiscoverTest(ConcurrencyLimitedExecutorTest)

addLinkAndDiscoverTest(FairShareExecutorTest)

addLinkAndDiscoverTest(SetOfIntervalsTest sparqlExpressions)

addLinkAndDiscoverTestNoLibs(TypeTraitsTest)

addLinkAndDiscoverTestNoLibs(DefaultedHashTest)

addLinkAndDiscoverTest(SparqlExpressionTest sparqlExpressions index engine)

addLinkAndDiscoverTest(SparqlExpressionPimplTest sparqlExpressions index engine)

addLinkAndDiscoverTest(SparqlExpressionMemberFunctionsTest sparqlExpressions index engine)

addLinkAndDiscoverTest(StreamableBodyTest http)

addLinkAndDiscoverTest(StreamableGeneratorTest)

addLinkAndDiscoverTestNoLibs(StringBatcherTest)

addLinkAndDiscoverTest(AcceptHeaderTest mediaTypes httpParser)

addLinkAndDiscoverTestNoLibs(CompactStringVectorTest sparqlParser)

addLinkAndDiscoverTestNoLibs(OwnedOrViewedVectorTest)

addLinkAndDiscoverTest(SparqlDataTypesTest engine)

addLinkAndDiscoverTest(ContentEncodingHelperTest http)

addLinkAndDiscoverTest(PrefixCompressorTest)

addLinkAndDiscoverTest(VocabularyTest vocabulary)

addLinkAndDiscoverTestNoLibs(IteratorTest)

addLinkAndDiscoverTestNoLibs(ViewsTest)

addLinkAndDiscoverTestNoLibs(UniqueBlockViewTest qlever_util)

addLinkAndDiscoverTestNoLibs(AsyncTransformViewTest qlever_util)

addLinkAndDiscoverTestNoLibs(TakeUntilInclusiveViewTest)

addLinkAndDiscoverTestNoLibs(ChunkedIotaViewTest)

addLinkAndDiscoverTest(ForwardTest)

addLinkAndDiscoverTestNoLibs(CompressorStreamTest Boost::iostreams)

addLinkAndDiscoverTestNoLibs(AsyncStreamTest)

addLinkAndDiscoverTest(BitUtilsTest)

addLinkAndDiscoverTest(HyperLogLogTest)

addLinkAndDiscoverTest(NBitIntegerTest)

addLinkAndDiscoverTestNoLibs(GeoPointTest rdfTypes)

addLinkAndDiscoverTest(GeoSparqlHelpersTest rdfTypes)

addLinkAndDiscoverTest(GeoConvertersTest qlever_util)

addLinkAndDiscoverTest(HttpUtilsTest qlever_util http)

addLinkAndDiscoverTest(DateYearDurationTest qlever_util sparqlParser)

addLinkAndDiscoverTest(DurationTest qlever_util)

addLinkAndDiscoverTest(TripleComponentTest)

addLinkAndDiscoverTest(IdBaseTest qlever_util)

addLinkAndDiscoverTest(IdReadMixinTest qlever_util)

addLinkAndDiscoverTest(FoldedValueIdTest qlever_util)

addLinkAndDiscoverTest(TieTest qlever_util)

addLinkAndDiscoverTest(LexicographicLessTest qlever_util)

addLinkAndDiscoverTest(DatatypeTest qlever_util)

addLinkAndDiscoverTestNoLibs(LambdaHelpersTest)

addLinkAndDiscoverTest(ParseExceptionTest sparqlParser engine)

addLinkAndDiscoverTest(TransparentFunctorsTest)

addLinkAndDiscoverTest(SelectClauseTest sparqlParser engine)

addLinkAndDiscoverTest(RelationalExpressionTest sparqlParser sparqlExpressions index engine)

addLinkAndDiscoverTest(CheckUsePatternTrickTest sparqlParser engine)

addLinkAndDiscoverTest(RegexExpressionTest sparqlParser sparqlExpressions index engine sparqlParser)

addLinkAndDiscoverTest(RegexHelpersTest sparqlExpressions)

addLinkAndDiscoverTest(PrefixMatchExpressionTest sparqlExpressions index engine)

addLinkAndDiscoverTest(LocalVocabTest engine)

addLinkAndDiscoverTest(LocalVocabEntryTest index)

addLinkAndDiscoverTest(SecondaryVocabularyTest index engine sparqlParser)

addLinkAndDiscoverTest(ValuesTest engine)

addLinkAndDiscoverTest(ServiceTest engine)

addLinkAndDiscoverTest(LoadTest engine)

# Not for Emscripten: it tests the native HTTP client (Emscripten uses `fetch`)
# and triggers https://github.com/llvm/llvm-project/issues/208409.
if (NOT EMSCRIPTEN)
    addLinkAndDiscoverTest(HttpTest Boost::iostreams http)
endif ()

addLinkAndDiscoverTest(HttpProxyConfigTest http)

# The `fetch`-based implementation of the HTTP client that replaces the
# Boost.Beast-based one for Emscripten (see `HttpClientEmscripten.cpp`) can of
# course only be tested in a WebAssembly build.
if (EMSCRIPTEN)
    addLinkAndDiscoverTest(HttpClientEmscriptenTest http)
endif ()

addLinkAndDiscoverTestNoLibs(CallFixedSizeTest)

addLinkAndDiscoverTestNoLibs(ConstexprUtilsTest)

addLinkAndDiscoverTestNoLibs(ResetWhenMovedTest)

addLinkAndDiscoverTestNoLibs(NoCopyNoMoveTest)

addLinkAndDiscoverTestNoLibs(CopyOnWritePtrTest)

addLinkAndDiscoverTestNoLibs(CopyOnWriteChunkedVectorTest)

addLinkAndDiscoverTestSerial(TimerTest)

addLinkAndDiscoverTest(AlgorithmTest)

addLinkAndDiscoverTest(CompressedRelationsTest index)

addLinkAndDiscoverTest(PrefilterExpressionIndexTest engine)

addLinkAndDiscoverTest(GetPrefilterExpressionFromSparqlExpressionTest sparqlExpressions index)

addLinkAndDiscoverTest(ExceptionTest)

addLinkAndDiscoverTest(RandomExpressionTest index)

addLinkAndDiscoverTest(NowDatetimeExpressionTest index)

addLinkAndDiscoverTest(LanguageExpressionsTest index)

addLinkAndDiscoverTest(SortTest engine)

addLinkAndDiscoverTest(OrderByTest engine)

addLinkAndDiscoverTest(ValuesForTestingTest index)

addLinkAndDiscoverTest(ExportQueryExecutionTreesTest index engine sparqlParser)

addLinkAndDiscoverTest(AggregateExpressionTest sparqlParser sparqlExpressions index engine)

addLinkAndDiscoverTest(OnDestructionDontThrowDuringStackUnwindingTest)

addLinkAndDiscoverTest(SparqlExpressionTypesTest sparqlExpressions qlever_util)

addLinkAndDiscoverTest(LimitOffsetClauseTest)

addLinkAndDiscoverTest(OperationTest engine)

addLinkAndDiscoverTest(RuntimeInformationTest engine index)

addLinkAndDiscoverTest(VariableToColumnMapTest sparqlParser)

addLinkAndDiscoverTest(CopyableUniquePtrTest)

addLinkAndDiscoverTest(JsonCustomConverterForThirdPartyTest)

addLinkAndDiscoverTest(ConfigManagerTest configManager)

addLinkAndDiscoverTest(ConfigOptionTest configManager)

addLinkAndDiscoverTest(ValidatorTest configManager)

addLinkAndDiscoverTest(ConfigOptionProxyTest configManager)

addLinkAndDiscoverTest(ConfigUtilTest configManager)

addLinkAndDiscoverTest(RandomTest)

addLinkAndDiscoverTest(FindUndefRangesTest engine)

addLinkAndDiscoverTest(AddCombinedRowToTableTest engine qlever_util)

addLinkAndDiscoverTest(CtreHelpersTest)

addLinkAndDiscoverTest(ComparisonWithNanTest)

addLinkAndDiscoverTest(ComparisonOfIntAndDoubleTest)

addLinkAndDiscoverTest(OrderByComparatorTest engine)

addLinkAndDiscoverTestNoLibs(ThreadSafeQueueTest)

addLinkAndDiscoverTestNoLibs(RecyclingPoolTest)

addLinkAndDiscoverTest(IdTableHelpersTest)

addLinkAndDiscoverTest(GeneratorTest)

addLinkAndDiscoverTest(MemorySizeTest memorySize)

addLinkAndDiscoverTest(JsonUtilTest)

addLinkAndDiscoverTest(JoinAlgorithmsTest)

addLinkAndDiscoverTest(ComparisonHelpersTest)

addLinkAndDiscoverTest(ConsistentEqualityTest)

addLinkAndDiscoverTest(AsioHelpersTest)
# Emscripten's clang crashes on this file at -O2/-O3, see
# https://github.com/llvm/llvm-project/issues/226735. The precompiled header is
# compiled with -O3 and hence cannot be used.
if (EMSCRIPTEN)
    set_source_files_properties(AsioHelpersTest.cpp PROPERTIES
            COMPILE_OPTIONS "-O1" SKIP_PRECOMPILE_HEADERS ON)
endif ()

addLinkAndDiscoverTest(AsyncResourcePoolTest)

addLinkAndDiscoverTest(ThreadSafeReorderBufferTest)

addLinkAndDiscoverTest(UniqueCleanupTest)

addLinkAndDiscoverTest(WebSocketSessionTest http)

addLinkAndDiscoverTest(QueryIdTest)

addLinkAndDiscoverTest(QueryHubTest http)

addLinkAndDiscoverTest(QueryToSocketDistributorTest http)

addLinkAndDiscoverTest(UpdateFetcherTest http)

addLinkAndDiscoverTest(MessageSenderTest http)

addLinkAndDiscoverTestNoLibs(CancellationHandleTest qlever_util)

addLinkAndDiscoverTestSerial(ProgressBarTest qlever_util)


addLinkAndDiscoverTest(ParseableDurationTest)

addLinkAndDiscoverTest(ConstantsTest)

addLinkAndDiscoverTest(RuntimeParametersTest global)

addLinkAndDiscoverTest(JThreadTest)

addLinkAndDiscoverTest(ChunkedForLoopTest)

addLinkAndDiscoverTest(FsstCompressorTest fsst)

addLinkAndDiscoverTest(CopyableSynchronizationTest)

addLinkAndDiscoverTest(LazyJsonParserTest)

addLinkAndDiscoverTest(GeneratorsTest)

addLinkAndDiscoverTest(FilterTest engine)

addLinkAndDiscoverTest(ResultTest engine)

addLinkAndDiscoverTest(ResultPrefixTest engine)

addLinkAndDiscoverTest(BlankNodeManagerTest)

addLinkAndDiscoverTest(SparqlExpressionGeneratorsTest engine)

addLinkAndDiscoverTest(ExecuteUpdateTest engine)

addLinkAndDiscoverTest(ValueGetterTest engine index)

addLinkAndDiscoverTest(LruCacheTest)

addLinkAndDiscoverTest(LruCacheWithStatisticsTest)

addLinkAndDiscoverTestNoLibs(InputRangeUtilsTest)

addLinkAndDiscoverTestNoLibs(RangeThatReleasesOnEndTest)

addLinkAndDiscoverTest(TripleSerializerTest)

addLinkAndDiscoverTest(GeometryInfoTest qlever_util)

addLinkAndDiscoverTest(GeoCellGridTest vocabulary)

addLinkAndDiscoverTest(QueryRewriteUtilTest engine)

addLinkAndDiscoverTest(FilterFactsTest filterFacts sparqlParser)

addLinkAndDiscoverTest(QueryPlannerFilterFactsTest engine)

addLinkAndDiscoverTest(HttpErrorTest engine)

addLinkAndDiscoverTest(TimeTracerTest)

addLinkAndDiscoverTestNoLibs(SourceLocationTest)

addLinkAndDiscoverTest(UnitOfMeasurementTest qlever_util)

# When the `server` library is not built (Emscripten, see
# `src/engine/CMakeLists.txt`), the server-integration test is compiled out
# via `#ifndef __EMSCRIPTEN__` in the test file and all other tests still run.
if (TARGET server)
    addLinkAndDiscoverTest(MaterializedViewsTest qlever engine server)
else ()
    addLinkAndDiscoverTest(MaterializedViewsTest qlever engine)
endif ()

addLinkAndDiscoverTest(MaterializedViewsPatternRewriteTest qlever engine)

addLinkAndDiscoverTest(MaterializedViewsCacheKeyRewriteTest qlever engine)

addLinkAndDiscoverTestNoLibs(ConstexprMapTest)

addLinkAndDiscoverTest(ParallelExecutorTest)

addLinkAndDiscoverTest(MathTest)

addLinkAndDiscoverTestNoLibs(IoUringManagerTest qlever_util)

addLinkAndDiscoverTestNoLibs(VariantRangeFilterTest)

addLinkAndDiscoverTest(ConstructTemplatePreprocessorTest engine)

addLinkAndDiscoverTest(ExternalValuesQueryTest engine)
addLinkAndDiscoverTest(ExternalValuesTest engine)

addLinkAndDiscoverTest(ConstructBatchEvaluatorTest engine)

addLinkAndDiscoverTest(ExportIdsTest engine sparqlParser)

addLinkAndDiscoverTestNoLibs(EnumWithStringsTest Boost::program_options)

addLinkAndDiscoverTestNoLibs(EnumSizeTest)

addLinkAndDiscoverTest(ConstructTripleGeneratorTest engine)

addLinkAndDiscoverTest(ConstructDeduplicatorTest engine)

addLinkAndDiscoverTest(FilesystemHelpersTest qlever_util)

addLinkAndDiscoverTest(LogTest)

addLinkAndDiscoverTest(QueryEventLogTest qlever_util)

addLinkAndDiscoverTestNoLibs(GlobalExecutorTest qlever_util)

addLinkAndDiscoverTest(MetricsTest metrics)

addLinkAndDiscoverTest(InstrumentedExecutorTest metrics)

addLinkAndDiscoverTest(ResourceMonitorTest qlever_util)

addLinkAndDiscoverTest(KernelBugWorkaroundTest qlever_util)
