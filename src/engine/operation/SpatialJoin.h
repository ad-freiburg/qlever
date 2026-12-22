// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2025 Jonathan Zeller github@Jonathan24680, UFR
// 2024 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
// 2025        Patrick Brosi <brosi@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_ENGINE_OPERATION_SPATIALJOIN_H
#define QLEVER_SRC_ENGINE_OPERATION_SPATIALJOIN_H

#include <memory>
#include <optional>
#include <variant>

#include "backports/three_way_comparison.h"
#include "engine/SpatialJoinConfig.h"
#include "engine/operation/Operation.h"
#include "global/Id.h"
#include "rdfTypes/Variable.h"
#include "util/ContainersWithAllocator.h"

// The columns of a child of a `SpatialJoin` with precomputed information about
// the geometries in its join column: the corners of their bounding boxes and
// their IDs in the persisted `sj::GeometryStore`, each if available (see
// `SpatialJoin::cloneWithPrecomputedColumns`).
struct SpatialJoinPrecomputedColumns {
  std::optional<std::pair<ColumnIndex, ColumnIndex>> boundingBox_;
  std::optional<ColumnIndex> geometryStoreId_;
  QL_DEFINE_DEFAULTED_EQUALITY_OPERATOR(SpatialJoinPrecomputedColumns,
                                        boundingBox_, geometryStoreId_)
};

// Helper providing the left and right input tables and column indices to
// each spatial join algorithm.
struct PreparedSpatialJoinParams {
  const IdTableView<0>* const idTableLeft_;
  std::shared_ptr<const Result> resultLeft_;
  const IdTableView<0>* const idTableRight_;
  std::shared_ptr<const Result> resultRight_;
  ColumnIndex leftJoinCol_;
  ColumnIndex rightJoinCol_;
  qlm::vector<ColumnIndex> leftSelectedCols_;
  qlm::vector<ColumnIndex> rightSelectedCols_;
  size_t numColumns_;
};

// This class is implementing a SpatialJoin operation. This operations joins
// two tables, using their positional column. It supports nearest neighbor
// search as well as search of all points within a given range.
class SpatialJoin : public Operation {
 public:
  // creates a SpatialJoin operation: the required configuration object
  // can for example be obtained from the SpatialQuery class. Children are
  // optional, because they may be added later using the addChild method.
  // The substitutesFilterOp parameter indicates whether the spatial join
  // was explicitly requested by the user (false) or has been created to
  // implicitly rewrite a cartesian product with a geo filter (true).
  SpatialJoin(QueryExecutionContext* qec, SpatialJoinConfiguration config,
              std::optional<std::shared_ptr<QueryExecutionTree>> childLeft,
              std::optional<std::shared_ptr<QueryExecutionTree>> childRight,
              bool substitutesFilterOp = false);

 private:
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override;

 public:
  qlm::string getCacheKeyImpl() const override;
  std::string getDescriptor() const override;
  size_t getResultWidth() const override;
  size_t getCostEstimate() override;
  uint64_t getSizeEstimateBeforeLimit() override;

  // this function assumes, that the complete cross product is build and
  // returned. If the SpatialJoin does not have both children yet, it just
  // returns one as a dummy return. As no column gets joined in the
  // SpatialJoin (both point columns stay in the result table in their row)
  // each row can have at most the same number of distinct elements as it had
  // before. If the size increases, the multiplicity increases. The assumption
  // is, that the distinctness doesn't change and only the multiplicity
  // changes.
  float getMultiplicity(size_t col) override;

  bool knownEmptyResult() override;
  [[nodiscard]] qlm::vector<ColumnIndex> resultSortedOn() const override;
  Result computeResult(bool requestLaziness) override;

  // Depending on the amount of children the operation returns a different
  // VariableToColumnMap. If the operation doesn't have both children it needs
  // to aggressively push the queryplanner to add the children, because the
  // operation can't exist without them. If it has both children, it can
  // return the variable to column map, which will be present, after the
  // operation has computed its result
  VariableToColumnMap computeVariableToColumnMap() const override;

  // this method creates a new SpatialJoin object, to which the child gets
  // added. The reason for this behavior is, that the QueryPlanner can then
  // still use the existing SpatialJoin object, to try different orders
  std::shared_ptr<SpatialJoin> addChild(
      std::shared_ptr<QueryExecutionTree> child,
      const Variable& varOfChild) const;

  // if the spatialJoin has both children its construction is done. Then true
  // is returned. This function is needed in the QueryPlanner, so that the
  // QueryPlanner stops trying to add children, after the SpatialJoin is
  // already constructed
  bool isConstructed() const;

  // this function is used to give the maximum distance for internal purposes
  std::optional<double> getMaxDist() const;

  // this function is used to give the maximum number of results
  std::optional<size_t> getMaxResults() const;

  // this function is used to give the DE-9IM filter pattern, if the task is a
  // `LibSpatialJoinConfig` with one set (only relevant for the `DE9IM` join
  // type)
  std::optional<De9imFilterString> getDe9imFilter() const;

  // switch the algorithm set in the config parameter at construction time
  void selectAlgorithm(SpatialJoinAlgorithm algo) { config_.algo_ = algo; }

  // retrieve the currently selected algorithm
  SpatialJoinAlgorithm getAlgorithm() const { return config_.algo_; }

  // retrieve the currently selected spatial join type
  std::optional<SpatialJoinType> getJoinType() const {
    return config_.getJoinType();
  }

  // retrieve the variables the spatial join is joining on
  std::pair<Variable, Variable> getSpatialJoinVariables() const {
    return {config_.left_, config_.right_};
  }

  // get the boolean flag if this spatial join operation is used to substitute a
  // GeoSPARQL filter operation
  bool getSubstitutesFilterOp() const { return substitutesFilterOp_; }

  // Helper functions for unit tests
  std::pair<double, size_t> onlyForTestingGetTask() const {
    return std::pair{getMaxDist().value_or(-1.0), getMaxResults().value_or(-1)};
  }

  const SpatialJoinConfiguration& onlyForTestingGetConfig() const {
    return config_;
  }

  std::pair<Variable, Variable> onlyForTestingGetVariables() const {
    return std::pair{config_.left_, config_.right_};
  }

  std::optional<Variable> onlyForTestingGetDistanceVariable() const {
    return config_.distanceVariable_;
  }

  PayloadVariables onlyForTestingGetPayloadVariables() const {
    return config_.payloadVariables_;
  }

  std::shared_ptr<QueryExecutionTree> onlyForTestingGetLeftChild() const {
    return childLeft_;
  }

  std::shared_ptr<QueryExecutionTree> onlyForTestingGetRightChild() const {
    return childRight_;
  }

  PreparedSpatialJoinParams onlyForTestingGetPrepareJoin() const {
    return prepareJoin();
  }

  std::pair<SpatialJoinPrecomputedColumns, SpatialJoinPrecomputedColumns>
  onlyForTestingGetLibspatialjoinPrecomputedCols() const {
    return prepareLibspatialjoinPrecomputedCols();
  }

  void checkCancellationWrapperForSpatialJoinAlgorithms() const {
    checkCancellation();
  }

  std::optional<std::shared_ptr<QueryExecutionTree>> makeTreeWithBindColumn(
      const parsedQuery::Bind& bind) const override;

  // If `bind` computes the distance between the two join variables of this
  // `SpatialJoin`, and this `SpatialJoin` already computes exact distances,
  // return a copy of this `SpatialJoin` that binds the distance to the target
  // of the `bind`. Otherwise return `std::nullopt`.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithDistanceVariable(const parsedQuery::Bind& bind) const;

  // Strip the children, restrict the payload variables to the requested
  // variables, and drop the distance column if it is not requested.
  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

  std::unique_ptr<Operation> cloneWithNewChildren(
      qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const override;

  // Get the internal variable names of bounding box columns.
  static std::pair<Variable, Variable> getBoundingBoxColumnNames(
      const Variable& joinVar);

  // Get the internal variable name of the column with the IDs of the
  // geometries in the persisted `sj::GeometryStore`.
  static Variable getGeometryStoreIdColumnName(const Variable& joinVar);

  // The columns of the child with the precomputed bounding boxes and geometry
  // store IDs, each if available.
  static SpatialJoinPrecomputedColumns getPrecomputedColumnIndices(
      std::shared_ptr<QueryExecutionTree> child, const Variable& joinVar);

  // Make a clone of this `SpatialJoin` which uses precomputed bounding boxes of
  // the geometries from an underlying `MaterializedView` if possible, and also
  // their IDs in the persisted `sj::GeometryStore` if the view has them.
  std::optional<std::shared_ptr<SpatialJoin>> cloneWithPrecomputedColumns()
      const;

 private:
  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  std::unique_ptr<Operation> cloneImpl() const override;

  // helper function to generate a variable to column map from `childRight_`
  // that only contains the columns selected by `config_.payloadVariables_`
  // and (automatically added) the `config_.right_` variable.
  VariableToColumnMap getVarColMapPayloadVars() const;

  // The left/right children and join variables, swapped for a `WITHIN` join
  // (which is computed using `CONTAINS` on swapped tables, see `prepareJoin()`
  // and `prepareLibspatialjoinPrecomputedCols()`, the two places that need
  // this swap).
  struct SwappedJoinSides {
    std::shared_ptr<QueryExecutionTree> childLeft_;
    std::shared_ptr<QueryExecutionTree> childRight_;
    Variable joinVarLeft_;
    Variable joinVarRight_;
  };
  SwappedJoinSides getSwappedJoinSides() const;

  // helper function, to initialize various required objects for all algorithms
  PreparedSpatialJoinParams prepareJoin() const;

  // The precomputed columns of both sides of the join (see
  // `getPrecomputedColumnIndices`), only needed by `LibspatialjoinAlgorithm`.
  // Computed separately from `prepareJoin()` so the other algorithms don't pay
  // for it.
  std::pair<SpatialJoinPrecomputedColumns, SpatialJoinPrecomputedColumns>
  prepareLibspatialjoinPrecomputedCols() const;

  // Copy the warnings of this operation to `target`. This is needed whenever a
  // `SpatialJoin` is replaced by a new one (see `addChild` and
  // `makeTreeWithStrippedColumns`), because some of its warnings are already
  // added during query planning and would otherwise be lost.
  void copyWarningsTo(Operation& target) const;

  std::shared_ptr<QueryExecutionTree> childLeft_ = nullptr;
  std::shared_ptr<QueryExecutionTree> childRight_ = nullptr;

  SpatialJoinConfiguration config_;

  bool substitutesFilterOp_ = false;
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_SPATIALJOIN_H
