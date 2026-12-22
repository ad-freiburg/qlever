// Copyright 2025, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef JOINHELPERS_H
#define JOINHELPERS_H

#include <absl/functional/function_ref.h>

#include <array>
#include <optional>
#include <vector>

#include "backports/span.h"
#include "engine/AddCombinedRowToTable.h"
#include "engine/QueryExecutionTree.h"
#include "engine/Result.h"
#include "engine/idTable/IdTable.h"
#include "engine/operation/IndexScan.h"
#include "engine/operation/Operation.h"
#include "engine/operation/Sort.h"
#include "index/CompressedRelationReader.h"
#include "index/Permutation.h"
#include "util/Exception.h"
#include "util/Generators.h"
#include "util/InputRangeUtils.h"
#include "util/Iterators.h"
#include "util/TypeTraits.h"
#include "util/joinAlgorithms/JoinColumnMapping.h"

namespace qlever::joinHelpers {

static constexpr size_t CHUNK_SIZE = 100'000;

using namespace ad_utility;

// Forward declaration for `getRowAdderForJoin`.

using OptionalPermutation = std::optional<std::vector<ColumnIndex>>;

// _____________________________________________________________________________
inline void applyPermutation(IdTable& idTable,
                             const OptionalPermutation& permutation) {
  if (permutation.has_value()) {
    idTable.setColumnSubset(permutation.value());
  }
}

template <size_t NumJoinCols = 1>
using LazyInputView =
    InputRangeTypeErased<IdTableAndFirstCols<NumJoinCols, IdTable>>;

// Convert a `generator<IdTableVocab>` to a `generator<IdTableAndFirstCol>` for
// more efficient access in the join columns below and apply the given
// permutation to each table.
CPP_template(typename Input, size_t numJoinColumns = 1)(
    requires SameAsAny<Input, Result::Generator, Result::LazyResult>)
LazyInputView<numJoinColumns> convertGenerator(
    Input gen, OptionalPermutation permutation = {}) {
  auto transformer = [permutation = std::move(permutation)](auto& element) {
    auto& [table, localVocab] = element;
    applyPermutation(table, permutation);
    // Make sure to actually move the table into the wrapper so that the tables
    // live as long as the wrapper.
    return makeIdTableAndFirstCols<numJoinColumns>(std::move(table),
                                                   std::move(localVocab));
  };
  return InputRangeTypeErased{
      CachingTransformInputRange(std::move(gen), std::move(transformer))};
}
// _____________________________________________________________________________
// Type alias for the general InputRangeTypeErased with specific types.
template <size_t NumJoinCols = 1>
using IteratorWithSingleCol =
    InputRangeTypeErased<IdTableAndFirstCols<NumJoinCols, IdTable>>;

// Convert a `CompressedRelationReader::IdTableGeneratorInputRange` to a
// `InputRangeTypeErased<IdTableAndFirstCol<IdTable>>` for more efficient access
// in the join columns below. This also makes sure the runtime information of
// the passed `IndexScan` is updated properly as the range is consumed.
template <size_t numJoinColumns = 1>
IteratorWithSingleCol<numJoinColumns> convertGeneratorFromScan(
    CompressedRelationReader::IdTableGeneratorInputRange gen, IndexScan& scan) {
  // Store the generator in a wrapper so we can access its details after moving
  auto generatorStorage =
      scan.makeShared<CompressedRelationReader::IdTableGeneratorInputRange>(
          std::move(gen));

  using SendPriority = RuntimeInformation::SendPriority;

  auto range = CachingTransformInputRange(
      *generatorStorage,
      [generatorStorage, &scan,
       sendPriority = SendPriority::Always](auto& table) mutable {
        scan.updateRuntimeInfoForLazyScan(generatorStorage->details(),
                                          sendPriority);
        sendPriority = SendPriority::IfDue;
        // IndexScans don't have a local vocabulary, so we can just use an empty
        // one.
        return makeIdTableAndFirstCols<numJoinColumns>(
            std::move(table), LocalVocab{scan.allocator()});
      });

  return IteratorWithSingleCol<numJoinColumns>{std::move(range)};
}

using MaterializedInputView =
    std::array<IdTableAndFirstCols<1, IdTableView<0>>, 1>;

// Wrap a fully materialized result in a `IdTableAndFirstCol` and an array. It
// then fulfills the concept `view<IdTableAndFirstCol>` which is required by the
// lazy join algorithms. Note: The `convertGenerator` function above
// conceptually does exactly the same for lazy inputs.
inline MaterializedInputView asSingleTableView(
    const Result& result, const std::vector<ColumnIndex>& permutation) {
  return {makeIdTableAndFirstCols<1>(
      result.idTableView().asColumnSubsetView(permutation),
      result.getCopyOfLocalVocab())};
}

// Wrap a result either in an array with a single element or in a range wrapping
// the lazy result generator. Note that the lifetime of the view is coupled to
// the lifetime of the result.
inline std::variant<LazyInputView<1>, MaterializedInputView> resultToView(
    const Result& result, const std::vector<ColumnIndex>& permutation) {
  if (result.isFullyMaterialized()) {
    return asSingleTableView(result, permutation);
  }
  return convertGenerator(result.idTables(), permutation);
}

// Part of the implementation of `createResult`. This function is called when
// the result should be yielded lazily.
// Action is a lambda that itself runs the join operation in a blocking
// manner. It is passed a special function that is supposed to be the callback
// being passed to the `AddCombinedRowToIdTable` so that the partial results
// can be yielded during execution. This is achieved by spawning a separate
// thread.
CPP_template_2(typename ActionT)(
    requires ad_utility::InvocableWithExactReturnType<
        ActionT, Result::IdTableVocabPair,
        std::function<void(IdTable&, LocalVocab&)>>)
Result::LazyResult
    runLazyJoinAndConvertToGenerator(ActionT runLazyJoin,
                                     OptionalPermutation permutation) {
  return generatorFromActionWithCallback<Result::IdTableVocabPair>(
      [runLazyJoin = std::move(runLazyJoin),
       permutation = std::move(permutation)](
          absl::FunctionRef<void(Result::IdTableVocabPair)> callback) mutable {
        auto yieldValue = [&permutation,
                           &callback](Result::IdTableVocabPair value) {
          if (value.idTable_.empty()) {
            return;
          }
          applyPermutation(value.idTable_, permutation);
          callback(std::move(value));
        };

        // The lazy join implementation calls its callback for each but the last
        // block. The last block (which also is the only block in case the
        // result is to be fully materialized)
        auto lastBlock = runLazyJoin(
            [&yieldValue](IdTable& idTable, LocalVocab& localVocab) {
              if (idTable.size() < CHUNK_SIZE) {
                return;
              }
              yieldValue({std::move(idTable), std::move(localVocab)});
            });
        yieldValue(std::move(lastBlock));
      });
}

// Helper function to create a Result from an action, either lazy or
// materialized depending on the requestLaziness parameter. The action is
// expected to be a callable that takes a callback and returns an
// IdTableVocabPair. An optional permutation can be applied to the result.
template <typename Action>
inline Result createResultFromAction(bool requestLaziness, Action&& action,
                                     qlm::vector<ColumnIndex> resultSortedOn,
                                     OptionalPermutation permutation) {
  if (requestLaziness) {
    return {runLazyJoinAndConvertToGenerator(std::forward<Action>(action),
                                             std::move(permutation)),
            std::move(resultSortedOn)};
  } else {
    auto [idTable, localVocab] = action(ad_utility::noop);
    applyPermutation(idTable, permutation);
    return {std::move(idTable), std::move(resultSortedOn),
            std::move(localVocab)};
  }
}

// Helper function to create an AddCombinedRowToIdTable for join operations.
// This encapsulates the common pattern of constructing the row adder with
// parameters derived from the operation. The `bufferSize` is the number of rows
// that the row adder buffers before it writes them, see
// `AddCombinedRowToIdTable`.
inline auto getRowAdderForJoin(
    const Operation& op, size_t numJoinColumns, bool keepJoinColumns,
    AddCombinedRowToIdTable::BlockwiseCallback yieldTable,
    size_t bufferSize = CHUNK_SIZE) {
  return AddCombinedRowToIdTable{numJoinColumns,
                                 IdTable{op.getResultWidth(), op.allocator()},
                                 op.cancellationHandle(),
                                 keepJoinColumns,
                                 bufferSize,
                                 std::move(yieldTable)};
}

// Return the value of `Operation::columnContainsOnlyKnowledgeGraphNodes` for
// the join column `variable` of an (inner) join of `left` and `right`. If one
// side contains only nodes, it contains no UNDEF, so every value of the join
// column is a value of that side.
inline bool joinColumnContainsOnlyKnowledgeGraphNodes(
    const std::shared_ptr<QueryExecutionTree>& left,
    const std::shared_ptr<QueryExecutionTree>& right,
    const Variable& variable) {
  auto onlyNodes = [&variable](const auto& tree) {
    return tree->getRootOperation()->columnContainsOnlyKnowledgeGraphNodes(
        variable);
  };
  return onlyNodes(left) || onlyNodes(right);
}

// Helper function to check if the join of two columns propagates the value
// returned by `Operation::columnContainsOnlyActiveGraphs`. Such a column is
// never undefined, so the join only keeps values that are contained in it, no
// matter which values the other side contains.
inline bool doesJoinProduceOnlyActiveGraphs(
    const std::shared_ptr<QueryExecutionTree>& left,
    const std::shared_ptr<QueryExecutionTree>& right,
    const Variable& variable) {
  auto onlyActiveGraphs = [&variable](const auto& tree) {
    return tree->getRootOperation()->columnContainsOnlyActiveGraphs(variable);
  };
  return onlyActiveGraphs(left) || onlyActiveGraphs(right);
}

// Helper function to check if any of the join columns could potentially contain
// undef values.
inline bool joinColumnsAreAlwaysDefined(
    ql::span<const std::array<ColumnIndex, 2>> joinColumns,
    const std::shared_ptr<QueryExecutionTree>& left,
    const std::shared_ptr<QueryExecutionTree>& right) {
  auto alwaysDefHelper = [](const auto& tree, ColumnIndex index) {
    return tree->getVariableAndInfoByColumnIndex(index)
               .second.mightContainUndef_ ==
           ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined;
  };
  return ql::ranges::all_of(
      joinColumns, [alwaysDefHelper = std::move(alwaysDefHelper), &left,
                    &right](const auto& indices) {
        return alwaysDefHelper(left, indices[0]) &&
               alwaysDefHelper(right, indices[1]);
      });
}

// Helper function that is commonly used to skip sort operations and use an
// alternative algorithm that doesn't require sorting instead.
inline std::shared_ptr<const Result> computeResultSkipChild(
    const std::shared_ptr<Operation>& operation, bool requestLaziness) {
  auto children = operation->getChildren();
  AD_CONTRACT_CHECK(children.size() == 1);
  auto child = children.at(0);
  auto runtimeInfoChildren = child->getRootOperation()->getRuntimeInfoPointer();
  operation->updateRuntimeInformationWhenOptimizedOut({runtimeInfoChildren});

  return child->getResult(requestLaziness);
}

// Common functionality from `Minus` and `ExistsJoin` to check if the algorithm
// is suitable to be applied.
inline bool rightIndexNestedLoopJoinIsPossible(
    const std::shared_ptr<QueryExecutionTree>& left,
    const std::shared_ptr<QueryExecutionTree>& right,
    ql::span<const std::array<ColumnIndex, 2>> matchedColumns) {
  auto sort = std::dynamic_pointer_cast<Sort>(left->getRootOperation());
  return sort && left->getSizeEstimate() >= right->getSizeEstimate() &&
         joinColumnsAreAlwaysDefined(matchedColumns, left, right);
}

// Common functionality from `Minus` and `ExistsJoin` to check if the algorithm
// is suitable to be applied and if yes return the proper results.
inline std::optional<
    std::pair<std::shared_ptr<const Result>, std::shared_ptr<const Result>>>
tryGetResultsForLeftIndexNestedLoopJoin(
    const std::shared_ptr<QueryExecutionTree>& left,
    const std::shared_ptr<QueryExecutionTree>& right) {
  // This algorithm only works well if the left side is smaller and we can avoid
  // sorting the right side. It currently doesn't support undef.
  auto sort = std::dynamic_pointer_cast<Sort>(right->getRootOperation());
  if (!sort || left->getSizeEstimate() > right->getSizeEstimate()) {
    return std::nullopt;
  }

  auto leftRes = left->getResult(false);
  auto rightRes = computeResultSkipChild(sort, true);
  return std::optional{std::pair{std::move(leftRes), std::move(rightRes)}};
}
}  // namespace qlever::joinHelpers

#endif  // JOINHELPERS_H
