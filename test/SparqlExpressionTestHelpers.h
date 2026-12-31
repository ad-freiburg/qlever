//  Copyright 2021, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Johannes Kalmbach <kalmbacj@cs.uni-freiburg.de>

#ifndef QLEVER_TEST_SPARQLEXPRESSIONTESTHELPERS_H
#define QLEVER_TEST_SPARQLEXPRESSIONTESTHELPERS_H

#include "./util/IdTestHelpers.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "global/ValueIdComparators.h"
#include "util/AllocatorTestHelpers.h"
#include "util/IndexTestHelpers.h"
#include "util/LocalVocabEntryTestHelpers.h"

namespace sparqlExpression {

// Make a `ValueId` from an int/ a double. Shorter name, as it will be used
// often.
using ad_utility::testing::DoubleId;
using ad_utility::testing::IntId;

// Struct that stores a `sparqlExpression::EvaluationContext` and all the data
// structures that this context refers to. Most importantly it uses the
// `QueryExecutionContext` from `getQec()` (see above), and  has an `inputTable`
// that refers to a previous partial query result with multiple columns of
// various types. For details see the constructor.
// It is possible to add additional IDs to the vocab and the local vocab by
// adding corresponding triples to the `turtleInput` and appropriate calls to
// `localVocab.getIndexAndAddIfNotContained` (see below), but the contents of
// the `table` should remain unchanged, because several unit tests rely on its
// exact contents.
struct TestContext {
  static const inline std::string turtleInput =
      "<x> <label> \"alpha\" . "
      "<x> <label> \"Alpha\" . "
      "<x> <label> \"älpha\" . "
      "<x> <label> \"A\" . "
      "<x> <label> \"Beta\" . "
      "<x> <is-a> <y> . "
      "<y> <is-a> <x> . "
      "<z> <is-a> _:blank . "
      "<z> <label> \"zz\"@en";
  // The index of the `turtleInput`, with the vocabulary sorted by codepoints
  // or, for tests of the collation, in the legacy order.
  static QueryExecutionContext* makeQec(bool legacyVocabularyOrder) {
    ad_utility::testing::TestIndexConfig config{turtleInput};
    config.vocabularyOrder = legacyVocabularyOrder
                                 ? ad_utility::VocabularyOrder::Legacy
                                 : ad_utility::VocabularyOrder::Codepoint;
    return ad_utility::testing::getQec(std::move(config));
  }
  QueryExecutionContext* qec;
  VariableToColumnMap varToColMap{qec->getAllocator()};
  LocalVocab localVocab{ad_utility::testing::makeAllocator()};
  IdTable table{qec->getAllocator()};
  sparqlExpression::EvaluationContext context{
      *qec,
      varToColMap,
      table.asStaticView<0>(),
      qec->getAllocator(),
      localVocab,
      std::make_shared<ad_utility::CancellationHandle<>>()};
  std::function<Id(const std::string&)> getId =
      ad_utility::testing::makeGetId(qec->getIndex());
  // IDs of literals and entities in the vocabulary of the index.
  Id x, label, alpha, aelpha, A, Beta, zz, blank;
  // IDs of literals (the first two) and entities (the latter two) in the local
  // vocab.
  Id notInVocabA, notInVocabB, notInVocabC, notInVocabD, notInVocabAelpha,
      notInVocabIri, notInVocabIriLit;
  explicit TestContext(bool legacyVocabularyOrder = false)
      : qec{makeQec(legacyVocabularyOrder)} {
    // First get some IDs for strings from the vocabulary to later reuse them.
    // Note the `u_` inserted for the blank node (see 'BlankNode.cpp').
    x = getId("<x>");
    alpha = getId("\"alpha\"");
    aelpha = getId("\"älpha\"");
    A = getId("\"A\"");
    Beta = getId("\"Beta\"");
    zz = getId("\"zz\"@en");
    blank = Id::makeFromBlankNodeIndex(BlankNodeIndex::make(0));

    const auto& localVocabContext = qec->getLocalVocabContext();
    auto addLocalLiteral = [this, &localVocabContext](std::string_view s) {
      return Id::makeFromLocalVocabIndex(
          this->localVocab.getIndexAndAddIfNotContained(
              LocalVocabEntry ::literalWithoutQuotes(s, localVocabContext)));
    };

    auto addLocalIri = [this, &localVocabContext](std::string_view s) {
      return Id::makeFromLocalVocabIndex(
          this->localVocab.getIndexAndAddIfNotContained(
              ad_utility::testing::iriLocalVocabEntry(s, localVocabContext)));
    };

    notInVocabA = addLocalLiteral("notInVocabA");
    notInVocabB = addLocalLiteral("notInVocabB");
    notInVocabC = addLocalIri("<notInVocabC>");
    notInVocabD = addLocalIri("<notInVocabD>");
    notInVocabAelpha = addLocalLiteral("notInVocabÄlpha");
    notInVocabAelpha = addLocalLiteral("notInVocabÄlpha");
    notInVocabIri =
        addLocalIri("<http://www.w3.org/1999/02/22-rdf-syntax-ns#langString>");
    notInVocabIriLit = addLocalLiteral(
        "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString");

    // Set up the `table` that represents the previous partial query results. It
    // has five columns/variables: ?ints (only integers), ?doubles (only
    // doubles), ?numeric (int and double), ?vocab (only entries from the
    // vocabulary), ?mixed (all of the previous). None of the columns is sorted.
    table.setNumColumns(7);
    // Order of the columns:
    // ?ints ?doubles ?numeric ?vocab ?mixed ?localVocab ?everything
    table.push_back({IntId(1), DoubleId(0.1), IntId(1), Beta, IntId(1),
                     notInVocabA, notInVocabC});
    table.push_back({IntId(0), DoubleId(-.1), DoubleId(-.1), alpha,
                     DoubleId(-.1), notInVocabB, alpha});
    table.push_back({IntId(-1), DoubleId(2.8), DoubleId(3.4), aelpha, x,
                     notInVocabD, Id::makeUndefined()});

    // Refresh the view: `table` was modified after `context` was initialized,
    // so the spans stored in `_inputTable` are stale.
    context._inputTable = table.asStaticView<0>();
    context._beginIndex = 0;
    context._endIndex = table.size();
    // Define the mapping from variable names to column indices.
    using V = Variable;
    varToColMap[V{"?ints"}] = makeAlwaysDefinedColumn(0);
    varToColMap[V{"?doubles"}] = makeAlwaysDefinedColumn(1);
    varToColMap[V{"?numeric"}] = makeAlwaysDefinedColumn(2);
    varToColMap[V{"?vocab"}] = makeAlwaysDefinedColumn(3);
    varToColMap[V{"?mixed"}] = makeAlwaysDefinedColumn(4);
    varToColMap[V{"?localVocab"}] = makeAlwaysDefinedColumn(5);
    varToColMap[V{"?everything"}] = makePossiblyUndefinedColumn(6);
  }

  // Get a test context where the rows are the same as by default, but sorted by
  // `variable`
  static TestContext sortedBy(const Variable& variable,
                              bool legacyVocabularyOrder = false) {
    TestContext result{legacyVocabularyOrder};
    ColumnIndex columnIndex = result.varToColMap.at(variable).columnIndex_;
    std::sort(result.table.begin(), result.table.end(),
              [columnIndex](const auto& a, const auto& b) {
                return valueIdComparators::compareByBits(a[columnIndex],
                                                         b[columnIndex]);
              });
    result.context._columnsByWhichResultIsSorted.push_back(columnIndex);
    return result;
  }
};
}  // namespace sparqlExpression

// Add output for `SetOfIntervals for Gtest.
namespace ad_utility {
inline void PrintTo(const SetOfIntervals& set, std::ostream* os) {
  for (auto [first, second] : set._intervals) {
    *os << '{' << first << ", " << second << '}';
  }
  *os << " of size " << set.size();
}
}  // namespace ad_utility

#endif  // QLEVER_TEST_SPARQLEXPRESSIONTESTHELPERS_H
