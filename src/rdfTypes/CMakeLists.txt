add_library(rdfEscaping RdfEscaping.cpp)
qlever_target_link_libraries(rdfEscaping stringUtils)

add_library(rdfTypes Iri.cpp Literal.cpp LiteralOrIri.cpp Variable.cpp GeoPoint.cpp GeometryInfo.cpp GeoCellGrid.cpp GeoRectangle.cpp GeoSparqlHelpers.cpp ParsedGeometry.cpp)
qlever_target_link_libraries(rdfTypes antlrErrorHandling parsedIri pb_util pb_util_geo pb_util_json rdfEscaping antlrParser s2 spatialjoin-dev)
