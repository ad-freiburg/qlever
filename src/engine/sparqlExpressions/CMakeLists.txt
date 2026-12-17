add_library(sparqlExpressions
        SparqlExpressionValueGetters.cpp
        SparqlExpressionGenerators.cpp
        SetOfIntervals.cpp
        SparqlExpressionPimpl.cpp
        NowDatetimeExpression.cpp
        SampleExpression.cpp
        RelationalExpressions.cpp
        AggregateExpression.cpp
        StdevExpression.cpp
        RegexExpression.cpp
        RegexHelpers.cpp
        PrefixMatchExpression.cpp
        NumericUnaryExpressions.cpp
        NumericBinaryExpressions.cpp
        DateExpressions.cpp
        StringExpressions.cpp
        HashExpressions.cpp
        SubstringExpressions.cpp
        StringMatchingExpressions.cpp
        ReplaceExpression.cpp
        ConcatExpression.cpp
        StrLangAndStrDtExpressions.cpp
        IsSomethingExpressions.cpp
        ConditionalExpressions.cpp
        SparqlExpressionTypes.cpp
        SparqlExpression.cpp
        ExpressionCloneContext.cpp
        ConvertToDtypeConstructor.cpp
        RdfTermExpressions.cpp
        LangExpression.cpp
        CountStarExpression.cpp
        PrefilterExpressionIndex.cpp
        GeoExpression.cpp
        GeoDistanceExpression.cpp
        GeoRelationExpression.cpp
        GeometryInfoExpression.cpp
        BlankNodeExpression.cpp
        GroupConcatExpression.cpp
        TripleComponentExpression.cpp)

qlever_target_link_libraries(sparqlExpressions qlever_util index)
if (NOT REDUCED_FEATURE_SET_FOR_CPP17)
    target_link_libraries(sparqlExpressions PUBLIC Boost::url)
endif()
