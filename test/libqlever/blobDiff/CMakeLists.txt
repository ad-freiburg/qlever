addLinkAndDiscoverTestNoLibs(BlobChecksumTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(TurtleDeltaTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffConfigTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffQueriesTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffProducerTest qlever testUtil)
# `BlobDiffConfigTest` and `BlobDiffProducerTest` read files from `data/` in the
# source tree. The macro holds the absolute path of the `data` directory, so the
# tests do not depend on the directory from which they are run.
if (SINGLE_TEST_BINARY)
    set(targets QLeverAllUnitTestsMain)
else ()
    set(targets BlobDiffConfigTest BlobDiffProducerTest)
endif ()
set(blobDiffTestDataDir "${CMAKE_CURRENT_SOURCE_DIR}/data")
foreach (target ${targets})
    target_compile_definitions(${target} PRIVATE
            QLEVER_LIBQLEVER_TEST_DATA_DIR="${blobDiffTestDataDir}")
    # Emscripten tests cannot access the host filesystem, so embed the test data.
    if (EMSCRIPTEN)
        target_link_options(${target} PRIVATE
                "--embed-file=${blobDiffTestDataDir}@${blobDiffTestDataDir}")
        # Relink when the test data changes.
        file(GLOB_RECURSE blobDiffTestDataFiles CONFIGURE_DEPENDS
                "${blobDiffTestDataDir}/*")
        set_property(TARGET ${target} APPEND PROPERTY LINK_DEPENDS
                ${blobDiffTestDataFiles})
    endif ()
endforeach ()
