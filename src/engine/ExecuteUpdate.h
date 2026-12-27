//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#ifndef QLEVER_SRC_ENGINE_EXECUTEUPDATE_H
#define QLEVER_SRC_ENGINE_EXECUTEUPDATE_H

#include <gtest/gtest_prod.h>

#include "backports/span.h"
#include "engine/UpdateMetadata.h"
#include "index/Index.h"
#include "parser/ParsedQuery.h"
#include "util/CancellationHandle.h"
#include "util/TimeTracer.h"

// The exception that is thrown when an `ASSERT` operation fails. Its message
// is meant for the user who sent the update request.
class AssertionFailedException : public std::runtime_error {
  using std::runtime_error::runtime_error;
};

class ExecuteUpdate {
 public:
  using CancellationHandle = ad_utility::SharedCancellationHandle;
  using IdOrVariableIndex = std::variant<Id, ColumnIndex>;
  using TransformedTriple = std::array<IdOrVariableIndex, 4>;

  // Execute an update. This function is comparable to
  // `ExportQueryExecutionTrees::computeResult` for queries.
  static UpdateMetadata executeUpdate(
      const Index& index, const ParsedQuery& query,
      const QueryExecutionTree& qet, DeltaTriples& deltaTriples,
      const CancellationHandle& cancellationHandle,
      ad_utility::timer::TimeTracer& tracer =
          ad_utility::timer::DEFAULT_TIME_TRACER);

  // After the operation the vector is sorted and contains no duplicate
  // elements.
  static void sortAndRemoveDuplicates(std::vector<IdTriple<>>& container);

  // For two sorted vectors `A` and `B` return a new vector
  // that contains the element of `A\B`.
  // Precondition: the inputs must be sorted.
  static std::vector<IdTriple<>> setMinus(const std::vector<IdTriple<>>& a,
                                          const std::vector<IdTriple<>>& b);

 private:
  // Throw an `AssertionFailedException` if the result of the given `ASSERT`
  // operation has a row (which means that the assertion is violated). The
  // exception message is the value of the `MESSAGE` expression for the first
  // row. If there is none or it is undefined, it is the operation itself.
  static void throwIfAssertionFailed(const Index& index,
                                     const ParsedQuery& query,
                                     const QueryExecutionTree& qet);

  // Resolve all `TripleComponent`s and `Graph`s in a vector of
  // `SparqlTripleSimpleWithGraph` into `Variable`s or `Id`s.
  static std::pair<std::vector<ExecuteUpdate::TransformedTriple>, LocalVocab>
  transformTriplesTemplate(const IndexImpl& index,
                           const VariableToColumnMap& variableColumns,
                           ql::span<const SparqlTripleSimpleWithGraph> triples);
  FRIEND_TEST(ExecuteUpdate, transformTriplesTemplate);

  // Resolve a single `IdOrVariable` to an `Id` by looking up the value in the
  // result row. The `Id`s will never be undefined. If (and only if) the input
  // `Id` or the `Id` looked up in the `IdTable` is undefined then
  // `std::nullopt` is returned.
  static std::optional<Id> resolveVariable(const IdTableView<0>& idTable,
                                           const uint64_t& rowIdx,
                                           IdOrVariableIndex idOrVar);
  FRIEND_TEST(ExecuteUpdate, resolveVariable);

  // Calculate and add the set of quads for the update that results from
  // interpolating one result row into the template. The resulting `IdTriple`s
  // consist of only `Id`s.
  static void computeAndAddQuadsForResultRow(
      const std::vector<TransformedTriple>& templates,
      std::vector<IdTriple<>>& result, const IdTableView<0>& idTable,
      uint64_t rowIdx);
  FRIEND_TEST(ExecuteUpdate, computeAndAddQuadsForResultRow);

  // Remove the triples that are not valid RDF because their subject is a
  // literal or their predicate or graph is not an IRI (SPARQL 1.1 Update §3.1.3
  // and §4.2.3). Only applied to the triples to insert, see the call in
  // `computeGraphUpdateQuads`.
  static void removeInvalidRdfTriples(const IndexImpl& index,
                                      std::vector<IdTriple<>>& triples);

  struct IdTriplesAndLocalVocab {
    std::vector<IdTriple<>> idTriples_;
    LocalVocab localVocab_;
  };
  // Compute the set of quads to insert and delete for the given update. The
  // ParsedQuery's clause must be an UpdateClause. The UpdateClause's operation
  // must be a GraphUpdate.
  static std::pair<IdTriplesAndLocalVocab, IdTriplesAndLocalVocab>
  computeGraphUpdateQuads(const Index& index, const ParsedQuery& query,
                          const Result& result,
                          const VariableToColumnMap& variableColumns,
                          const CancellationHandle& cancellationHandle,
                          UpdateMetadata& metadata,
                          ad_utility::timer::TimeTracer& tracer =
                              ad_utility::timer::DEFAULT_TIME_TRACER);
  FRIEND_TEST(ExecuteUpdate, computeGraphUpdateQuads);
};

#endif  // QLEVER_SRC_ENGINE_EXECUTEUPDATE_H
