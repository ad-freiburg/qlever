// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2025 Jonathan Zeller github@Jonathan24680, UFR
// 2024 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
// 2025        Patrick Brosi <brosi@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/spatialJoinAlgorithms/SpatialJoinAlgorithmBase.h"

#include <absl/strings/str_cat.h>

#include "util/ContainersWithAllocator.h"

// ____________________________________________________________________________
SpatialJoinAlgorithmBase::SpatialJoinAlgorithmBase(
    QueryExecutionContext* qec, PreparedSpatialJoinParams params,
    SpatialJoinConfiguration config, std::optional<SpatialJoin*> spatialJoin)
    : qec_{qec},
      params_{std::move(params)},
      config_{std::move(config)},
      spatialJoin_{spatialJoin} {}

// ____________________________________________________________________________
void SpatialJoinAlgorithmBase::addResultTableEntry(
    IdTable* result, const IdTableView<0>* idTableLeft,
    const IdTableView<0>* idTableRight, size_t rowLeft, size_t rowRight,
    Id distance, bool swapLeftAndRight) const {
  // For a `SpatialJoinType::WITHIN` join, the tables are swapped, but the
  // `sharedCols_` refer to the original children.
  auto getSharedIds = [idTableLeft, idTableRight, rowLeft, rowRight,
                       swapLeftAndRight](const auto& shared) {
    Id left = swapLeftAndRight ? idTableRight->at(rowRight, shared.leftCol_)
                               : idTableLeft->at(rowLeft, shared.leftCol_);
    Id right = swapLeftAndRight ? idTableLeft->at(rowLeft, shared.rightCol_)
                                : idTableRight->at(rowRight, shared.rightCol_);
    return std::pair{left, right};
  };

  // Skip pairs of rows that have different values for a variable that is
  // contained in both children. As usual, UNDEF is compatible with everything.
  for (const auto& shared : params_.sharedCols_) {
    auto [left, right] = getSharedIds(shared);
    if (left != right && !left.isUndefined() && !right.isUndefined()) {
      return;
    }
  }

  auto resrow = result->numRows();
  result->emplace_back();
  size_t rescol = 0;

  // This helper copies values from `copyFrom` into the table `res` for all
  // columns given in `sourceColumns`.
  auto addColumns = [&resrow, &rescol, &result](
                        const IdTableView<0>* copyFrom, size_t rowIndCopy,
                        const qlm::vector<ColumnIndex>& sourceColumns) {
    for (size_t col : sourceColumns) {
      result->at(resrow, rescol) = copyFrom->at(rowIndCopy, col);
      ++rescol;
    }
  };

  if (swapLeftAndRight) {
    // Swap back the tables from a `SpatialJoinType::WITHIN` join.
    addColumns(idTableRight, rowRight, params_.leftSelectedCols_);
    addColumns(idTableLeft, rowLeft, params_.rightSelectedCols_);
  } else {
    addColumns(idTableLeft, rowLeft, params_.leftSelectedCols_);
    addColumns(idTableRight, rowRight, params_.rightSelectedCols_);
  }

  // If a shared variable is UNDEF on the right, take the value from the left.
  for (const auto& shared : params_.sharedCols_) {
    auto [left, right] = getSharedIds(shared);
    if (right.isUndefined()) {
      result->at(resrow, shared.resultCol_) = left;
    }
  }

  if (config_.distanceVariable_.has_value()) {
    result->at(resrow, rescol) = distance;
    // rescol isn't used after that in this function, but future updates,
    // which add additional columns, would need to remember to increase
    // rescol at this place otherwise. If they forget to do this, the
    // distance column will be overwritten, the variableToColumnMap will
    // not work and so on
    // rescol += 1;
  }
}

// ____________________________________________________________________________
void SpatialJoinAlgorithmBase::throwIfCancelled() const {
  if (spatialJoin_.has_value()) {
    spatialJoin_.value()->checkCancellationWrapperForSpatialJoinAlgorithms();
  }
}

// ____________________________________________________________________________
std::optional<GeoPoint> SpatialJoinAlgorithmBase::getPoint(
    const IdTableView<0>* restable, size_t row, ColumnIndex col) {
  auto id = restable->at(row, col);
  return id.getDatatype() == Datatype::GeoPoint
             ? std::optional{id.getGeoPoint()}
             : std::nullopt;
}

// ____________________________________________________________________________
void SpatialJoinAlgorithmBase::addSkippedRowsWarning(
    size_t numSkippedLeft, size_t numSkippedRight,
    std::string_view reason) const {
  if (!spatialJoin_.has_value()) {
    return;
  }
  std::string counts;
  if (numSkippedLeft > 0) {
    absl::StrAppend(&counts, config_.left_.name(), ": ", numSkippedLeft);
  }
  if (numSkippedRight > 0) {
    absl::StrAppend(&counts, counts.empty() ? "" : ", ", config_.right_.name(),
                    ": ", numSkippedRight);
  }
  if (counts.empty()) {
    return;
  }
  spatialJoin_.value()->addWarning(
      absl::StrCat(spatialJoin_.value()->getDescriptor(),
                   ": skipped rows with ", reason, " (", counts, ")"));
}
