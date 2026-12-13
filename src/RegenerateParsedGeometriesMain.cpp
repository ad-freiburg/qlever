// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// Regenerate the parsed geometries of an index with the vocabulary type
// `on-disk-compressed-geo-split`, see
// `GeoVocabulary::regenerateParsedGeometries`.
#include <cstdlib>
#include <iostream>
#include <string>

#include "index/vocabulary/CompressedVocabulary.h"
#include "index/vocabulary/GeoVocabulary.h"
#include "index/vocabulary/VocabularyInternalExternal.h"

int main(int argc, char** argv) {
  if (argc != 3) {
    std::cerr << "Usage: " << argv[0] << " <index basename> <num threads>\n"
              << "Writes <index basename>.vocabulary.geometry.new.parsedgeoms "
                 "and <index basename>.vocabulary.geometry.new.geoinfo, which "
                 "replace the two files without the `.new`\n";
    return EXIT_FAILURE;
  }
  const std::string filename = std::string{argv[1]} + ".vocabulary.geometry";
  GeoVocabulary<CompressedVocabulary<VocabularyInternalExternal>> vocabulary;
  vocabulary.open(filename);
  vocabulary.regenerateParsedGeometries(filename, std::stoul(argv[2]));
}
