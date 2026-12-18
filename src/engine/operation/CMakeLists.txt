target_sources(engine PRIVATE
        Bind.cpp
        CartesianProductJoin.cpp
        CountAvailablePredicates.cpp
        Describe.cpp
        Distinct.cpp
        DistinctGraphs.cpp
        EmptyPath.cpp
        ExistsJoin.cpp
        ExplicitIdTableOperation.cpp
        ExternalValues.cpp
        Filter.cpp
        GroupBy.cpp
        GroupByImpl.cpp
        HasPredicateScan.cpp
        IndexScan.cpp
        Join.cpp
        JoinImpl.cpp
        Load.cpp
        Minus.cpp
        NeutralOptional.cpp
        Operation.cpp
        OptionalJoin.cpp
        OptionalJoinWithoutJoinColumns.cpp
        OrderBy.cpp
        PathSearch.cpp
        RowNumber.cpp
        RuntimeInformation.cpp
        RuntimeJoinFilter.cpp
        Service.cpp
        Sort.cpp
        SpatialJoin.cpp
        StripColumns.cpp
        TextIndexScanForEntity.cpp
        TextIndexScanForWord.cpp
        TextLimit.cpp
        TransitivePathBase.cpp
        TransitivePathBinSearch.cpp
        TransitivePathHashMap.cpp
        Union.cpp
        Values.cpp)
if (USE_GDAL)
    target_sources(engine PRIVATE RasterLookup.cpp)
endif ()
