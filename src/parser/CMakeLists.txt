
add_subdirectory(sparqlParser)
add_subdirectory(data)

# These files are needed by `index`, but the `sparqlParser` library below itself
# depends on `index`, so the dependency chain is
# `sparqlParser` -> `index` -> `basicParser`. They therefore have to live in
# their own library instead of in `sparqlParser`.
add_library(basicParser Tokenizer.cpp WordsAndDocsFileParser.cpp AsyncBlockSource.cpp
        TripleComponent.cpp ParsedTripleTerm.cpp PropertyPath.cpp PayloadVariables.cpp)
# Comparing `TripleComponent`s can call into `localVocab` through `Id` equality.
qlever_target_link_libraries(basicParser qlever_util rdfTypes parserData localVocab)

# The parser for the RDF input formats. It is used by `index` (which builds an
# index from RDF input files), so it must not depend on `index` itself. It needs
# the `vocabulary` library for the `EncodedIriManager`.
add_library(rdfParser RdfParser.cpp AsyncFileBlockDriver.cpp AsyncSerialParserAdapter.cpp
        BlankNodeAdder.cpp)
# `RdfAsyncParallelParser` and `RdfAsyncMultifileParser` are implemented using
# C++20 coroutines, and the former uses `ad_utility::AsyncResourcePool`, which
# needs `boost::asio::experimental::concurrent_channel` (Boost 1.80 or newer),
# whereas the `REDUCED_FEATURE_SET_FOR_CPP17` build targets C++17 and Boost
# 1.71. In the full build, the index builder uses these two parsers; the
# reduced build has no coroutines and falls back to `AsyncSerialParserAdapter`
# around the (synchronous) `RdfMultifileParser` instead.
if (NOT REDUCED_FEATURE_SET_FOR_CPP17)
    target_sources(rdfParser PRIVATE RdfAsyncParallelParser.cpp RdfAsyncMultifileParser.cpp)
endif ()
qlever_target_link_libraries(rdfParser basicParser vocabulary localVocab)

add_library(sparqlParser
        sparqlParser/SparqlQleverVisitor.cpp
        SparqlParser.cpp
        SparqlParserSettings.cpp
        ParsedQuery.cpp
        SparqlParserHelpers.cpp
        GraphPatternOperation.cpp
        MagicServiceQuery.cpp
        NamedCachedResult.cpp
        PathQuery.cpp
        SpatialQuery.cpp
        data/SparqlFilter.cpp
        data/GraphTerm.cpp
        SelectClause.cpp
        GraphPatternOperation.cpp
        GraphPattern.cpp
        DatasetClauses.cpp
        TextSearchQuery.cpp
        MaterializedViewQuery.cpp
        Quads.cpp
        UpdateTriples.cpp
        MaterializedViewQuery.cpp
        GraphPatternAnalysis.cpp
        ExternalValuesQuery.cpp
        RowNumberQuery.cpp
        VariableCounter.cpp
)
qlever_target_link_libraries(sparqlParser basicParser antlrParser parserData sparqlExpressions rdfEscaping global qlever_util index rdfTypes)
