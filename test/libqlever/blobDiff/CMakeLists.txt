addLinkAndDiscoverTestNoLibs(BlobChecksumTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(TurtleDeltaTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffConfigTest qlever testUtil)
addLinkAndDiscoverTestNoLibs(BlobDiffQueriesTest qlever testUtil)
# `BlobDiffConfigTest` reads `data/snapshot-config.yaml` from the source tree.
# The macro holds the absolute path of the `data` directory, so the test does
# not depend on the directory from which it is run.
if (SINGLE_TEST_BINARY)
    set(target QLeverAllUnitTestsMain)
else ()
    set(target BlobDiffConfigTest)
endif ()
set(blobDiffTestDataDir "${CMAKE_CURRENT_SOURCE_DIR}/data")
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
