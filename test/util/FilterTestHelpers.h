// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Robin Textor-Falconi <textorr@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_TEST_UTIL_FILTERTESTHELPERS_H
#define QLEVER_TEST_UTIL_FILTERTESTHELPERS_H

#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "./IndexTestHelpers.h"
#include "./ParsedQueryTestHelpers.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/QueryPlanner.h"

namespace ad_utility::testing {

// Return the values of `?o` (as in the TSV format, sorted) for the query
// `SELECT ?o { ?s <p> ?o FILTER(filter) }` on the `kg`, with the vocabulary
// sorted by codepoints or (for tests of the collation) in the legacy order.
inline std::vector<std::string> filterObjects(
    const std::string& kg, std::string_view filter,
    bool legacyVocabularyOrder = false) {
  TestIndexConfig config{kg};
  config.vocabularyOrder = legacyVocabularyOrder
                               ? ad_utility::VocabularyOrder::Legacy
                               : ad_utility::VocabularyOrder::Codepoint;
  auto* qec = getQec(std::move(config));
  auto cancellationHandle =
      std::make_shared<ad_utility::CancellationHandle<>>();
  auto query = parseQuery(absl::StrCat(
      "PREFIX ql: <http://qlever.cs.uni-freiburg.de/builtin-functions/> "
      "SELECT ?o WHERE { ?s <p> ?o FILTER(",
      filter, ") }"));
  auto tree = QueryPlanner{qec, cancellationHandle}.createExecutionTree(query);
  ad_utility::Timer timer{ad_utility::Timer::Started};
  std::string tsv;
  for (const auto& block : ExportQueryExecutionTrees::computeResult(
           query, *tree, ad_utility::MediaType::tsv, timer,
           std::move(cancellationHandle))) {
    tsv += block;
  }
  // Drop the header and the empty string after the last newline.
  std::vector<std::string> rows = absl::StrSplit(tsv, '\n');
  AD_CORRECTNESS_CHECK(rows.size() >= 2);
  std::vector<std::string> objects(rows.begin() + 1, rows.end() - 1);
  ql::ranges::sort(objects);
  return objects;
}

}  // namespace ad_utility::testing

#endif  // QLEVER_TEST_UTIL_FILTERTESTHELPERS_H
