//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Julian Mundhahs <mundhahj@tf.uni-freiburg.de>

#include "engine/ExecuteUpdate.h"

#include "engine/ExportQueryExecutionTrees.h"
#include "engine/UpdateMetadata.h"
#include "index/ExportIds.h"
#include "index/IndexImpl.h"
#include "index/TripleComponentConversions.h"

// _____________________________________________________________________________
UpdateMetadata ExecuteUpdate::executeUpdate(
    const Index& index, const ParsedQuery& query, const QueryExecutionTree& qet,
    DeltaTriples& deltaTriples, const CancellationHandle& cancellationHandle,
    ad_utility::timer::TimeTracer& tracer) {
  UpdateMetadata metadata{};
  // An `ASSERT` inserts and deletes nothing, it only checks its result.
  if (query.updateClause().assertion_.has_value()) {
    tracer.beginTrace("evaluateWhere");
    throwIfAssertionFailed(index, query, qet);
    tracer.endTrace("evaluateWhere");
    metadata.inUpdate_ = DeltaTriplesCount{0, 0};
    return metadata;
  }
  // Fully materialize the result for now. This makes it easier to execute the
  // update. We have to keep the local vocab alive until the triples are
  // inserted using `deleteTriples`/`insertTriples` to keep LocalVocabIds valid.
  tracer.beginTrace("evaluateWhere");
  auto result = qet.getResult(false);
  tracer.endTrace("evaluateWhere");
  auto [toInsert, toDelete] =
      computeGraphUpdateQuads(index, query, *result, qet.getVariableColumns(),
                              cancellationHandle, metadata, tracer);

  // "The deletion of the triples happens before the insertion." (SPARQL 1.1
  // Update 3.1.3)
  tracer.beginTrace("deleteTriples");
  if (!toDelete.idTriples_.empty()) {
    deltaTriples.deleteTriples<DeltaTriples::Consolidate::No>(
        cancellationHandle, std::move(toDelete.idTriples_), tracer);
  }
  tracer.endTrace("deleteTriples");
  tracer.beginTrace("insertTriples");
  if (!toInsert.idTriples_.empty()) {
    deltaTriples.insertTriples<DeltaTriples::Consolidate::No>(
        cancellationHandle, std::move(toInsert.idTriples_), tracer);
  }
  tracer.endTrace("insertTriples");
  tracer.beginTrace("consolidateSortedDeltaTriples");
  deltaTriples.consolidateAll();
  tracer.endTrace("consolidateSortedDeltaTriples");
  return metadata;
}

// _____________________________________________________________________________
void ExecuteUpdate::throwIfAssertionFailed(const Index& index,
                                           const ParsedQuery& query,
                                           const QueryExecutionTree& qet) {
  // Throw the exception for the first row of `idTable`. The message is the
  // value of the `MESSAGE` expression, or the operation itself if there is no
  // `MESSAGE` or its value is undefined.
  auto throwForFirstRow = [&index, &query, &qet](const auto& idTable,
                                                 const LocalVocab& localVocab) {
    const auto& messageVariable =
        query.updateClause().assertion_.value().messageVariable_;
    std::optional<std::string> message;
    if (messageVariable.has_value()) {
      auto column =
          qet.getVariableColumns().at(messageVariable.value()).columnIndex_;
      if (auto stringAndType = ql::exportIds::idToStringAndType<true>(
              index, idTable(0, column), localVocab)) {
        message = std::move(stringAndType.value().first);
      }
    }
    throw AssertionFailedException{absl::StrCat(
        "Assertion failed: ",
        message.value_or(
            ad_utility::truncateOperationString(query._originalString)))};
  };

  // Request the result lazily, so that the computation can stop at the first
  // row (the planner applies the `LIMIT 1` only for some operations).
  auto result = qet.getResult(true);
  if (result->isFullyMaterialized()) {
    if (!result->idTableView().empty()) {
      throwForFirstRow(result->idTableView(), result->localVocab());
    }
    return;
  }
  for (const auto& [idTable, localVocab] : result->idTables()) {
    if (!idTable.empty()) {
      throwForFirstRow(idTable, localVocab);
    }
  }
}

// _____________________________________________________________________________
//
// TODO: This code currently makes multiple copies of each `TripleComponent`.
// This does not seem to impact performance significantly because the lookups
// on disk are the bottleneck (we looked at the flamegraph for a whole update
// operation). Still, it would be cleaner to avoid these copies.
std::pair<std::vector<ExecuteUpdate::TransformedTriple>, LocalVocab>
ExecuteUpdate::transformTriplesTemplate(
    const IndexImpl& index, const VariableToColumnMap& variableColumns,
    ql::span<const SparqlTripleSimpleWithGraph> triples) {
  const auto& encodedIriManager = index.encodedIriManager();
  // We collect all `TripleComponent`s from `triples` in a hash set.
  ad_utility::HashSet<TripleComponent> lookupItems;

  // Add given `TripleComponent` to `lookupItems` if it needs a vocab lookup.
  //
  // NOTE: This make a copy of each `TripleComponent' (for the hash set).
  auto addTCToLookup = [&lookupItems,
                        &encodedIriManager](const TripleComponent& tc) {
    // IRIs encoded in the `Id` do not need a vocab lookup.
    if (tc.isIri() &&
        encodedIriManager.encode(tc.getIri().toStringRepresentation())
            .has_value()) {
      return;
    }
    if (tc.isLiteral() || tc.isIri()) {
      lookupItems.insert(tc);
    }
  };

  // Add given `Graph` to `lookupItems` if it is an IRI. We ignore the default
  // graph (`std::monostate`) here because we explicitly add it below.
  //
  // NOTE: This make a copy of each graph IRI (for the hash set).
  auto addGraphToLookup =
      [&addTCToLookup](const SparqlTripleSimpleWithGraph::Graph& g) {
        if (const auto* iri = std::get_if<TripleComponent::Iri>(&g)) {
          addTCToLookup(TripleComponent(*iri));
        }
      };

  // Collect all relevant `TripleComponent`s. Then add default graph once (even
  // if no lookup is needed).
  for (const auto& triple : triples) {
    addTCToLookup(triple.s_);
    addTCToLookup(triple.p_);
    addTCToLookup(triple.o_);
    addGraphToLookup(triple.g_);
  }
  lookupItems.insert(TripleComponent(
      ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI)));

  // Sort the `TripleComponent`s.
  std::vector lookupVec(std::move_iterator(lookupItems.begin()),
                        std::move_iterator(lookupItems.end()));
  ql::ranges::sort(lookupVec, index.getVocab().getCaseComparator(),
                   [](const TripleComponent& tc) {
                     AD_CORRECTNESS_CHECK(tc.isLiteral() || tc.isIri());
                     return tc.isLiteral()
                                ? tc.getLiteral().toStringRepresentation()
                                : tc.getIri().toStringRepresentation();
                   });

  // Local vocab for all `TripleComponent`s that are not in the existing vocab.
  //
  // NOTE: Not necessarily all of these will be added to the `LocalVocab` of
  // the `DeltaTriple`. For example, with `<a> <b> ?c` in an `INSERT` template,
  // `<a>` and `<b>` would not become part of it if `?c` has no solutions.
  LocalVocab localVocab{index.allocator()};

  // Lookup the `TripleComponent`s in sorted order.
  //
  // NOTE: We make a copy of each `TripleComponent` here because `toValueId`
  // takes an rvalue reference; but we need it later for inserting into the
  // map.
  ad_utility::HashMap<TripleComponent, Id> lookupMap;
  for (auto& tc : lookupVec) {
    TripleComponent copy{tc};
    lookupMap.emplace(std::move(tc),
                      toValueId(std::move(copy), index, localVocab));
  }

  // Lookup the given `TripleComponent` in `lookupMap`. For a variable, return
  // the column index.
  auto lookupTc = [&encodedIriManager, &lookupMap, &variableColumns](
                      const TripleComponent& tc) -> IdOrVariableIndex {
    if (tc.isVariable()) {
      AD_CORRECTNESS_CHECK(variableColumns.contains(tc.getVariable()));
      return variableColumns.at(tc.getVariable()).columnIndex_;
    }
    if (auto optionalId = toValueIdIfNotString(tc, &encodedIriManager)) {
      return optionalId.value();
    }
    auto found = lookupMap.find(tc);
    AD_CORRECTNESS_CHECK(found != lookupMap.end());
    return found->second;
  };

  // Lookup the default graph IRI once (we typically use it many times).
  Id defaultGraphIri = [&lookupTc] {
    const IdOrVariableIndex defaultGraph = lookupTc(
        ad_utility::triple_component::Iri::fromIriref(DEFAULT_GRAPH_IRI));
    AD_CORRECTNESS_CHECK(std::holds_alternative<Id>(defaultGraph));
    return std::get<Id>(defaultGraph);
  }();

  // Lookup the given `Graph`; for the default graph, return the precomputed
  // `defaultGraphIri`.
  //
  // NOTE: When looking up a graph IRI, we make another copy here.
  auto lookupGraph = [&defaultGraphIri, &variableColumns, &lookupTc](
                         const SparqlTripleSimpleWithGraph::Graph& graph) {
    return std::visit(
        ad_utility::OverloadCallOperator{
            [&defaultGraphIri](const std::monostate&) -> IdOrVariableIndex {
              return defaultGraphIri;
            },
            [&lookupTc](const ad_utility::triple_component::Iri& iri) {
              return lookupTc(TripleComponent(iri));
            },
            [&variableColumns](const Variable& var) -> IdOrVariableIndex {
              AD_CORRECTNESS_CHECK(variableColumns.contains(var));
              return variableColumns.at(var).columnIndex_;
            }},
        graph);
  };

  // Transform the triples (`TripleComponent` -> `IdOrVariableIndex`) and
  // return them.
  auto transformTriple =
      [&lookupTc, &lookupGraph](const SparqlTripleSimpleWithGraph& triple) {
        return std::array{lookupTc(triple.s_), lookupTc(triple.p_),
                          lookupTc(triple.o_), lookupGraph(triple.g_)};
      };
  return {ad_utility::transform(triples, transformTriple),
          std::move(localVocab)};
}

// _____________________________________________________________________________
std::optional<Id> ExecuteUpdate::resolveVariable(const IdTableView<0>& idTable,
                                                 const uint64_t& rowIdx,
                                                 IdOrVariableIndex idOrVar) {
  auto visitId = [](const Id& id) {
    return id.isUndefined() ? std::optional<Id>{} : id;
  };
  return std::visit(
      ad_utility::OverloadCallOperator{
          [&idTable, &rowIdx, &visitId](const ColumnIndex& columnInfo) {
            return visitId(idTable(rowIdx, columnInfo));
          },
          visitId},
      idOrVar);
}

// _____________________________________________________________________________
void ExecuteUpdate::computeAndAddQuadsForResultRow(
    const std::vector<TransformedTriple>& templates,
    std::vector<IdTriple<>>& result, const IdTableView<0>& idTable,
    const uint64_t rowIdx) {
  for (const auto& [s, p, o, g] : templates) {
    auto subject = resolveVariable(idTable, rowIdx, s);
    auto predicate = resolveVariable(idTable, rowIdx, p);
    auto object = resolveVariable(idTable, rowIdx, o);
    auto graph = resolveVariable(idTable, rowIdx, g);

    if (!subject.has_value() || !predicate.has_value() || !object.has_value() ||
        !graph.has_value()) {
      continue;
    }
    result.emplace_back(std::array{*subject, *predicate, *object, *graph});
  }
}

// _____________________________________________________________________________
std::pair<ExecuteUpdate::IdTriplesAndLocalVocab,
          ExecuteUpdate::IdTriplesAndLocalVocab>
ExecuteUpdate::computeGraphUpdateQuads(
    const Index& index, const ParsedQuery& query, const Result& result,
    const VariableToColumnMap& variableColumns,
    const CancellationHandle& cancellationHandle, UpdateMetadata& metadata,
    ad_utility::timer::TimeTracer& tracer) {
  AD_CONTRACT_CHECK(query.hasUpdateClause());
  const auto& updateClause = query.updateClause();
  const auto& graphUpdate = updateClause.op_;

  // Start the timer once the where clause has been evaluated.
  tracer.beginTrace("computeIds");

  auto prepareTemplateAndResultContainer =
      [&index, &variableColumns,
       &result](ql::span<const SparqlTripleSimpleWithGraph> tripleTemplates) {
        auto [transformedTripleTemplates, localVocab] =
            transformTriplesTemplate(index, variableColumns, tripleTemplates);
        std::vector<IdTriple<>> updateTriples;
        // The maximum result size is size(query result) x num template rows.
        // The actual result can be smaller if there are template rows with
        // variables for which a result row does not have a value.
        updateTriples.reserve(result.idTableView().size() *
                              transformedTripleTemplates.size());

        return std::make_tuple(std::move(transformedTripleTemplates),
                               std::move(updateTriples), std::move(localVocab));
      };

  tracer.beginTrace("vocabLookup");
  auto [toInsertTemplates, toInsert, localVocabInsert] =
      prepareTemplateAndResultContainer(graphUpdate.toInsert_.triples_);
  auto [toDeleteTemplates, toDelete, localVocabDelete] =
      prepareTemplateAndResultContainer(graphUpdate.toDelete_.triples_);
  tracer.endTrace("vocabLookup");

  tracer.beginTrace("resultInterpolation");
  uint64_t resultSize = 0;
  for (const auto& [pair, range] : ExportQueryExecutionTrees::getRowIndices(
           query._limitOffset, result, resultSize)) {
    auto& idTable = pair.idTable_;
    for (const uint64_t i : range) {
      computeAndAddQuadsForResultRow(toInsertTemplates, toInsert,
                                     idTable.asStaticView<0>(), i);
      cancellationHandle->throwIfCancelled();

      computeAndAddQuadsForResultRow(toDeleteTemplates, toDelete,
                                     idTable.asStaticView<0>(), i);
      cancellationHandle->throwIfCancelled();
    }
  }
  tracer.endTrace("resultInterpolation");
  tracer.beginTrace("deduplication");
  sortAndRemoveDuplicates(toInsert);
  sortAndRemoveDuplicates(toDelete);
  // Only the triples to insert are filtered: invalid triples to delete can only
  // match data that an older version of QLever has inserted, and removing that
  // data is desired, although SPARQL 1.1 Update §3.1.3 says that such triples
  // are not deleted.
  removeInvalidRdfTriples(index.getImpl(), toInsert);
  metadata.inUpdate_ = DeltaTriplesCount{static_cast<int64_t>(toInsert.size()),
                                         static_cast<int64_t>(toDelete.size())};
  toDelete = setMinus(toDelete, toInsert);
  tracer.endTrace("deduplication");
  tracer.endTrace("computeIds");

  return {
      IdTriplesAndLocalVocab{std::move(toInsert), std::move(localVocabInsert)},
      IdTriplesAndLocalVocab{std::move(toDelete), std::move(localVocabDelete)}};
}

// _____________________________________________________________________________
void ExecuteUpdate::removeInvalidRdfTriples(const IndexImpl& index,
                                            std::vector<IdTriple<>>& triples) {
  ql::erase_if(triples, [&index](const IdTriple<>& triple) {
    const auto& ids = triple.ids();
    return ql::exportIds::isLiteral(index, ids[0]).value() ||
           !ql::exportIds::isIri(index, ids[1]).value() ||
           !ql::exportIds::isIri(index, ids[3]).value();
  });
}

// _____________________________________________________________________________
void ExecuteUpdate::sortAndRemoveDuplicates(
    std::vector<IdTriple<>>& container) {
  ql::ranges::sort(container);
  container.erase(std::unique(container.begin(), container.end()),
                  container.end());
}

// _____________________________________________________________________________
std::vector<IdTriple<>> ExecuteUpdate::setMinus(
    const std::vector<IdTriple<>>& a, const std::vector<IdTriple<>>& b) {
  std::vector<IdTriple<>> reducedToDelete;
  reducedToDelete.reserve(a.size());
  ql::ranges::set_difference(a, b, std::back_inserter(reducedToDelete));
  return reducedToDelete;
}
