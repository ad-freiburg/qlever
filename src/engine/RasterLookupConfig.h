// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Tanmay Garg <gargt@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_RASTERLOOKUPCONFIG_H
#define QLEVER_SRC_ENGINE_RASTERLOOKUPCONFIG_H

#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "backports/three_way_comparison.h"
#include "engine/raster/RasterFile.h"
#include "rdfTypes/Variable.h"

// What a `RasterLookup` needs to know, filled from the SERVICE by the parser.
// In its own header, so that the parser can use it without including the
// `RasterLookup` operation.
struct RasterLookupConfiguration {
  // A band of the raster and the variable that is bound to its pixel values.
  struct Band {
    // Numbered from 1, as in GDAL.
    int number_;
    Variable variable_;
    // The values that this band may have, taken from a FILTER above the lookup
    // (see `RasterLookup::getUpdatedQueryExecutionTreeWithFilterFactsApplied`).
    // Pixels with other values are left out. Not set by the query itself.
    std::optional<qlever::raster::AllowedValues> allowedValues_;

    QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(Band, number_, variable_,
                                          allowedValues_)
  };

  // The name of a raster (see `qlever::raster::rasterFilePath`), or the
  // variable of the child's column that holds the raster of each row.
  using Dataset = std::variant<std::string, Variable>;

  // The query gives a name as a string literal or as an IRI, whose namespace
  // is removed (see `parsedQuery::extractRasterDatasetName`). The values of a
  // variable are read the same way, row by row.
  Dataset dataset_;
  // At least one, in the order of the query.
  std::vector<Band> bands_;
  // In metres. If set, each geometry is first widened by this radius.
  std::optional<double> radius_;
  // The child's column with the geometries.
  Variable geometry_;
  // The variable that is bound to the pixel centers, if wanted.
  std::optional<Variable> center_;
  // How exactly the centers are computed, if `center_` is set.
  qlever::raster::CenterAccuracy centerAccuracy_ =
      qlever::raster::DEFAULT_CENTER_ACCURACY;
};

#endif  // QLEVER_SRC_ENGINE_RASTERLOOKUPCONFIG_H
