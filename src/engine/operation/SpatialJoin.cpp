// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2025 Jonathan Zeller github@Jonathan24680, UFR
// 2024 - 2026 Christoph Ullinger <ullingec@informatik.uni-freiburg.de>, UFR
// 2025        Patrick Brosi <brosi@cs.uni-freiburg.de>, UFR
// 2025        Bayerische Motoren Werke Aktiengesellschaft (BMW AG)
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/SpatialJoin.h"

#include <absl/container/flat_hash_set.h>
#include <absl/functional/bind_front.h>

#include <cstdint>
#include <iomanip>
#include <limits>
#include <memory>
#include <optional>
#include <tuple>
#include <variant>

#include "backports/type_traits.h"
#include "engine/ExportQueryExecutionTrees.h"
#include "engine/NamedResultCache.h"
#include "engine/QueryExecutionTree.h"
#include "engine/SpatialJoinConfig.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/IndexScan.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/PrefilterExpressionIndex.h"
#include "engine/sparqlExpressions/QueryRewriteExpressionHelpers.h"
#include "engine/sparqlExpressions/SparqlExpressionPimpl.h"
#include "engine/spatialJoinAlgorithms/BaselineAlgorithm.h"
#include "engine/spatialJoinAlgorithms/BoundingBoxAlgorithm.h"
#include "engine/spatialJoinAlgorithms/FixedGeometryAlgorithm.h"
#include "engine/spatialJoinAlgorithms/LibspatialjoinAlgorithm.h"
#include "engine/spatialJoinAlgorithms/S2GeometryAlgorithm.h"
#include "engine/spatialJoinAlgorithms/S2PointPolylineAlgorithm.h"
#include "global/Id.h"
#include "global/RuntimeParameters.h"
#include "parser/ParsedQuery.h"
#include "rdfTypes/GeoSparqlHelpers.h"
#include "util/AllocatorWithLimit.h"
#include "util/ContainersWithAllocator.h"
#include "util/Exception.h"
#include "util/Math.h"

// ____________________________________________________________________________
SpatialJoin::SpatialJoin(
    QueryExecutionContext* qec, SpatialJoinConfiguration config,
    std::optional<std::shared_ptr<QueryExecutionTree>> childLeft,
    std::optional<std::shared_ptr<QueryExecutionTree>> childRight,
    bool substitutesFilterOp)
    : Operation(qec),
      config_{std::move(config)},
      substitutesFilterOp_{substitutesFilterOp} {
  AD_CONTRACT_CHECK(
      config_.distanceUnit_.has_value() ==
          config_.distanceVariable_.has_value(),
      "A spatial join must have a distance unit iff it has a distance "
      "variable.");
  if (childLeft.has_value()) {
    childLeft_ = std::move(childLeft.value());
  }
  if (childRight.has_value()) {
    childRight_ = std::move(childRight.value());
  } else if (config_.algo_ == SpatialJoinAlgorithm::S2_POINT_POLYLINE) {
    // If the `S2_POINT_POLYLINE` algorithm is used, there will never be a right
    // child, it is instead fetched directly from the named query cache as an
    // `ExplicitIdTableOperation`.
    AD_CORRECTNESS_CHECK(config_.rightCacheName_.has_value());

    auto key = config_.rightCacheName_.value();
    childRight_ = qec->makeShared<QueryExecutionTree>(
        qec, qec->namedResultCache().getOperation(key, qec));

    // Early check that the query was pinned together with a geometry index
    const auto& geoIndex = qec->namedResultCache().get(key)->cachedGeoIndex_;
    if (!geoIndex.has_value()) {
      throw std::runtime_error{absl::StrCat(
          "In order to use this spatial join algorithm the result for the "
          "right side must be precomputed by a query pinned to "
          "a name together with a geometry index. There is a pinned query with "
          "the name \"",
          key,
          "\". However, no cached geometry index was found for the given "
          "name.")};
    }

    auto geoIndexVar = geoIndex.value().getGeometryColumn();
    if (geoIndexVar != config_.right_) {
      throw std::runtime_error{
          absl::StrCat("The geometry index for the pinned query \"", key,
                       "\" was built on the column \"", geoIndexVar.name(),
                       "\" but this query requests \"", config_.right_.name(),
                       "\" as the right join variable.")};
    }
  }
}

// ____________________________________________________________________________
std::shared_ptr<SpatialJoin> SpatialJoin::addChild(
    std::shared_ptr<QueryExecutionTree> child,
    const Variable& varOfChild) const {
  std::shared_ptr<SpatialJoin> sj;
  if (varOfChild == config_.left_) {
    sj = makeShared<SpatialJoin>(getExecutionContext(), config_,
                                 std::move(child), childRight_,
                                 substitutesFilterOp_);
  } else if (varOfChild == config_.right_) {
    sj = makeShared<SpatialJoin>(getExecutionContext(), config_, childLeft_,
                                 std::move(child), substitutesFilterOp_);
  } else {
    AD_THROW("variable does not match");
  }

  // If the `SpatialJoin` is now fully constructed, try to push down `BIND`s to
  // retrieve precomputed columns from the children.
  if (sj->isConstructed()) {
    if (auto sjWithPrecomputedColumns = sj->cloneWithPrecomputedColumns()) {
      sj = sjWithPrecomputedColumns.value();
    }
  }

  // The selectivity of a prefiltered geometry side is a property of the join
  // (see `geometrySideSelectivity_`), so every partial or complete
  // `SpatialJoin` derived from this one carries it.
  sj->geometrySideSelectivity_ = geometrySideSelectivity_;

  // The new spatial join after adding a child needs to inherit the warnings of
  // its predecessor.
  auto warnings = getWarnings().rlock();
  for (const auto& warning : *warnings) {
    sj->addWarning(warning);
  }

  return sj;
}

// ____________________________________________________________________________
bool SpatialJoin::isConstructed() const { return childLeft_ && childRight_; }

// ____________________________________________________________________________
std::optional<double> SpatialJoin::getMaxDist() const {
  return config_.getMaxDist();
}

// ____________________________________________________________________________
std::optional<size_t> SpatialJoin::getMaxResults() const {
  return config_.getMaxResults();
}

// ____________________________________________________________________________
std::optional<De9imFilterString> SpatialJoin::getDe9imFilter() const {
  return config_.getDe9imFilter();
}

// ____________________________________________________________________________
qlm::vector<QueryExecutionTree*> SpatialJoin::getChildrenImpl() const {
  qlm::vector<QueryExecutionTree*> result{allocator()};
  auto addChild = [&](std::shared_ptr<QueryExecutionTree> child) {
    if (child) {
      result.push_back(child.get());
    }
  };
  addChild(childLeft_);
  addChild(childRight_);
  return result;
}

// ____________________________________________________________________________
qlm::string SpatialJoin::getCacheKeyImpl() const {
  if (childLeft_ && childRight_) {
    qlm::ostringstream os{allocator()};
    // This includes all attributes that change the result

    // Children
    os << "SpatialJoin\nChild1:\n" << childLeft_->getCacheKey() << "\n";
    os << "Child2:\n" << childRight_->getCacheKey() << "\n";

    // Join Variables
    os << "JoinColLeft:" << childLeft_->getVariableColumn(config_.left_);
    os << "JoinColRight:" << childRight_->getVariableColumn(config_.right_);

    // Task. The maximum distance is written with full precision, because a
    // `FILTER` with `<` uses the largest `double` below the constant, which
    // the default stream precision would print like the constant itself.
    auto maxDist = getMaxDist();
    if (maxDist.has_value()) {
      os << "maxDist: "
         << std::setprecision(std::numeric_limits<double>::max_digits10)
         << maxDist.value() << "\n";
    }
    auto maxResults = getMaxResults();
    if (maxResults.has_value()) {
      os << "maxResults: " << maxResults.value() << "\n";
    }

    // Uses libspatialjoin?
    auto algo = getAlgorithm();
    if (algo == SpatialJoinAlgorithm::LIBSPATIALJOIN) {
      auto joinType = getJoinType();
      os << "libspatialjoin on: "
         << joinType.value_or(SpatialJoinType::INTERSECTS) << "\n";
      auto de9imFilter = getDe9imFilter();
      if (de9imFilter.has_value()) {
        os << "de9imFilter: "
           << std::string_view{de9imFilter->data(), de9imFilter->size()}
           << "\n";
      }
    }

    // Uses distance variable?
    if (config_.distanceVariable_.has_value()) {
      os << "withDistanceVariable\n";
      os << "distanceUnit: " << static_cast<int>(config_.distanceUnit_.value())
         << "\n";
    }

    // Selected payload variables
    os << "payload:";
    auto rightVarColFiltered =
        copySortedByColumnIndex(getVarColMapPayloadVars());
    for (const auto& [var, info] : rightVarColFiltered) {
      os << " " << info.columnIndex_;
    }
    os << "\n";

    // If we use the s2-point-polyline algorithm, we also need to add the cache
    // entry name to our own cache key.
    if (config_.rightCacheName_.has_value()) {
      os << "right cache name:" << config_.rightCacheName_.value() << "\n";
    }

    // Algorithm is not included here because it should not have any impact on
    // the result.
    return std::move(os).str();
  } else {
    return qlm::string{"incomplete SpatialJoin class", allocator()};
  }
}

// ____________________________________________________________________________
std::string SpatialJoin::getDescriptor() const {
  // Build different descriptors depending on the configuration
  auto visitor = [this](const auto& config) -> std::string {
    using T = std::decay_t<decltype(config)>;
    // Joined Variables
    auto left = config_.left_.name();
    auto right = config_.right_.name();

    // Config type
    if constexpr (std::is_same_v<T, MaxDistanceConfig>) {
      return absl::StrCat("MaxDistJoin ", left, " to ", right, " of ",
                          config.maxDist_, " meter(s)");
    } else if constexpr (std::is_same_v<T, LibSpatialJoinConfig>) {
      auto descriptor = absl::StrCat("Spatial Join of ", left, " and ", right,
                                     " using ", config.joinType_);
      if (config.de9imFilter_.has_value()) {
        absl::StrAppend(&descriptor, " (",
                        std::string_view{config.de9imFilter_->data(),
                                         config.de9imFilter_->size()},
                        ")");
      }
      return descriptor;
    } else {
      static_assert(std::is_same_v<T, NearestNeighborsConfig>);
      return absl::StrCat("NearestNeighborsJoin ", left, " to ", right,
                          " of max. ", config.maxResults_);
    }
  };
  return std::visit(visitor, config_.task_);
}

// ____________________________________________________________________________
size_t SpatialJoin::getResultWidth() const {
  if (childLeft_ && childRight_) {
    // don't subtract anything because of a common join column. In the case
    // of the spatial join, the join column is different for both sides (e.g.
    // objects with a distance of at most 500m to each other, then each object
    // might contain different positions, which should be kept).
    // For the right join table we only use the selected columns.
    size_t sizeRight;
    if (config_.payloadVariables_.isAll()) {
      sizeRight = childRight_->getVariableColumns().size();
    } else {
      // We convert to a set here, because we allow multiple occurrences of
      // variables in payloadVariables_
      std::vector<Variable> pv = config_.payloadVariables_.getVariables();
      absl::flat_hash_set<Variable> pvSet{pv.begin(), pv.end()};

      // The payloadVariables_ may contain the right join variable
      sizeRight = pvSet.size() + (pvSet.contains(config_.right_) ? 0 : 1);
    }
    auto widthChildren = childLeft_->getVariableColumns().size() + sizeRight;

    if (config_.distanceVariable_.has_value()) {
      return widthChildren + 1;
    } else {
      return widthChildren;
    }
  } else if (childLeft_ || childRight_) {
    // if only one of the children is added yet, the "dummy result table" only
    // consists of one result column, the not yet added variable
    return 1;
  } else {
    // if none of the children has been added yet, the "dummy result table"
    // consists of two columns: the variables, which need to be added
    return 2;
  }
}

// ____________________________________________________________________________
size_t SpatialJoin::getCostEstimate() {
  using enum SpatialJoinAlgorithm::Enum;
  if (!childLeft_ || !childRight_) {
    return 1;  // dummy return, as the class does not have its children yet
  }

  size_t spatialJoinCostEst = [this]() {
    auto n = childLeft_->getSizeEstimate();
    auto m = childRight_->getSizeEstimate();

    if (config_.algo_ == BASELINE) {
      return n * m;
    } else if (config_.algo_ == LIBSPATIALJOIN) {
      // We take the cost estimate to be `4 * (n + m)`, where `n` and `m` are
      // the size of the left and right table, respectively. Reasoning:
      //
      // Let `N = n + m` be the number of the union of the two sets of objects.
      // We first sort these objects in time `O(N log n)`, and then iterate
      // over these objects, keeping track of the active boxes. This can be done
      // in time `O(N log M)`, where `M` is the maximum number of active boxes
      // at any time. For a full self-join on the complete OSM data, `M` is at
      // most 10'000, so for all practical purposes we can consider `log M` to
      // be a constant of 4.
      //
      // The candidate pairs found by the sweep are then tested exactly, which
      // is much more expensive per pair than the sweep is per object (see
      // `SPATIAL_JOIN_COST_PER_CANDIDATE`). The number of pairs is taken to
      // be the size estimate, which for a prefiltered geometry side counts the
      // candidates directly. Without this term, a spatial join over millions
      // of candidates looked as cheap as sorting them, and the planner ran it
      // before selective joins.
      auto numObjects = n + m;
      return numObjects * 4 +
             SPATIAL_JOIN_COST_PER_CANDIDATE * getSizeEstimateBeforeLimit();
    } else {
      AD_CORRECTNESS_CHECK(
          ad_utility::contains(
              std::array{SpatialJoinAlgorithm{S2_GEOMETRY},
                         SpatialJoinAlgorithm{BOUNDING_BOX},
                         SpatialJoinAlgorithm{S2_POINT_POLYLINE}},
              config_.algo_),
          "Unknown SpatialJoin Algorithm.");

      // Let n be the size of the left table and m the size of the right table.
      // When using the S2Point index, we first create the index for the right
      // table in O(m * log(m)). We then iterate over the left table in O(n) and
      // for each item do a lookup on the index for the right table in O(log m).
      // Together we have O(n log(m) + m log(m)), because in general we can't
      // draw conclusions about the relation between the sizes of n and m.
      auto logm = m > 0 ? static_cast<size_t>(std::log(static_cast<double>(m)))
                        : size_t{1};
      return (n * logm) + (m * logm);
    }
  }();

  // The cost to compute the children needs to be taken into account.
  return spatialJoinCostEst + childLeft_->getCostEstimate() +
         childRight_->getCostEstimate();
}

// ____________________________________________________________________________
uint64_t SpatialJoin::getSizeEstimateBeforeLimit() {
  if (childLeft_ && childRight_) {
    // If we limit the number of results to k, even in the largest scenario, the
    // result can be at most `|childLeft| * k`
    auto maxResults = getMaxResults();
    if (maxResults.has_value()) {
      return ad_utility::multiplyWithSaturation(childLeft_->getSizeEstimate(),
                                                maxResults.value());
    }

    // If the rectangle of one side was known at planning time and the scans
    // of the other side were prefiltered with it, the estimated fraction of
    // the remaining rows inside the rectangle replaces the generic selectivity
    // constant (see `geometrySideSelectivity_`). This is what makes the
    // planner restrict first when the rectangle is large and join spatially
    // first when it is small.
    if (geometrySideSelectivity_.has_value()) {
      auto estimate = static_cast<double>(childLeft_->getSizeEstimate()) *
                      static_cast<double>(childRight_->getSizeEstimate()) *
                      geometrySideSelectivity_.value();
      // An estimate beyond the range of `uint64_t` saturates. Casting it would
      // be undefined behavior (and gives zero with GCC, so that the join of
      // two huge inputs would look like the cheapest plan of all).
      constexpr auto max = std::numeric_limits<uint64_t>::max();
      if (estimate >= static_cast<double>(max)) {
        return max;
      }
      return std::max<uint64_t>(1, static_cast<uint64_t>(estimate));
    }

    // If we don't limit the number of results, we cannot draw conclusions about
    // the size, other than the worst case `|childLeft| * |childRight|`. However
    // to improve query planning for the average case, we apply a constant
    // factor (the asymptotic behavior remains unchanged). The estimate is at
    // least one: an estimate of zero makes the multiplicities of the
    // operations above infinite and their size estimates overflow.
    return std::max<uint64_t>(
        1, ad_utility::multiplyWithSaturation(childLeft_->getSizeEstimate(),
                                              childRight_->getSizeEstimate()) /
               SPATIAL_JOIN_MAX_DIST_SIZE_ESTIMATE);
  }
  return 1;  // dummy return if not both children are added
}

// ____________________________________________________________________________
float SpatialJoin::getMultiplicity(size_t col) {
  // Return the estimated number of distinct values in column `ind` of `child`
  // (at least one).
  auto getDistinctness = [](std::shared_ptr<QueryExecutionTree> child,
                            ColumnIndex ind) {
    auto size = static_cast<double>(child->getSizeEstimate());
    return std::max(1.0, size / child->getMultiplicity(ind));
  };

  if (col >= getResultWidth()) {
    AD_FAIL();
  }

  if (childLeft_ && childRight_) {
    std::shared_ptr<QueryExecutionTree> child;
    // `getResultWidth` of the children can't be used here, because
    // `SpatialJoin` only exports columns that appear in the childrens'
    // `VariableToColumnMap`, but `getResultWidth` might include further
    // invisible columns.
    size_t widthLeft = childLeft_->getVariableColumns().size();
    size_t column = col;
    if (config_.distanceVariable_.has_value() && col == getResultWidth() - 1) {
      // as each distance is very likely to be unique (even if only after
      // a few decimal places), no multiplicities are assumed
      return 1;
    } else if (col < widthLeft) {
      child = childLeft_;
    } else {
      child = childRight_;
      // Since we only select the payload variables into the result and
      // potentially omit some columns from the right child, we need to
      // translate the column index on the spatial join to a column index in the
      // right child.
      auto filteredColumns = copySortedByColumnIndex(getVarColMapPayloadVars());
      column = filteredColumns.at(column - widthLeft).second.columnIndex_;
    }
    // The column has as many distinct values as in `child` (see the comment in
    // the header), so its multiplicity is the size estimate of this
    // `SpatialJoin` divided by that number (and at least one).
    auto size = static_cast<double>(getSizeEstimateBeforeLimit());
    return static_cast<float>(
        std::max(1.0, size / getDistinctness(child, column)));
  } else {
    return 1;
  }
}

// ____________________________________________________________________________
bool SpatialJoin::knownEmptyResult() {
  // return false if either both children don't have an empty result, only one
  // child is available, which doesn't have a known empty result or neither
  // child is available
  return (childLeft_ && childLeft_->knownEmptyResult()) ||
         (childRight_ && childRight_->knownEmptyResult());
}

// ____________________________________________________________________________
qlm::vector<ColumnIndex> SpatialJoin::resultSortedOn() const {
  // the baseline (with O(n^2) runtime) can have some sorted columns, but as
  // the "true" computeResult method will use bounding boxes, which can't
  // guarantee that a sorted column stays sorted, this will return no sorted
  // column in all cases.
  return qlm::vector<ColumnIndex>{allocator()};
}

// ____________________________________________________________________________
VariableToColumnMap SpatialJoin::getVarColMapPayloadVars() const {
  AD_CONTRACT_CHECK(childRight_,
                    "Child right must be added before payload variable to "
                    "column map can be computed.");

  const auto& varColMap = childRight_->getVariableColumns();
  VariableToColumnMap newVarColMap{allocator()};

  if (config_.payloadVariables_.isAll()) {
    newVarColMap = VariableToColumnMap{varColMap};
  } else {
    for (const auto& var : config_.payloadVariables_.getVariables()) {
      if (varColMap.contains(var)) {
        newVarColMap.insert_or_assign(var, varColMap.at(var));
      } else {
        addUnboundVariableWarningOrThrow(
            absl::StrCat("Variable '", var.name(),
                         "' selected as payload to spatial join but not "
                         "present in right child."));
      }
    }
    AD_CONTRACT_CHECK(
        varColMap.contains(config_.right_),
        "Right variable is not defined in right child of spatial join.");
    newVarColMap.insert_or_assign(config_.right_, varColMap.at(config_.right_));
  }

  return newVarColMap;
}

// ____________________________________________________________________________
SpatialJoin::SwappedJoinSides SpatialJoin::getSwappedJoinSides() const {
  // Swap sides for within spatial join type computed using contains
  auto swapSides = config_.getJoinType() == SpatialJoinType::WITHIN;
  return swapSides ? SwappedJoinSides{childRight_, childLeft_, config_.right_,
                                      config_.left_}
                   : SwappedJoinSides{childLeft_, childRight_, config_.left_,
                                      config_.right_};
}

// ____________________________________________________________________________
std::optional<ad_utility::GeoRectangle> SpatialJoin::boundingRectangleOfColumn(
    const IdTableView<0>& table, ColumnIndex column, const Index& index) {
  std::optional<ad_utility::GeoRectangle> result = std::nullopt;
  auto extend = [&result](double lng, double lat) {
    if (!result.has_value()) {
      result = ad_utility::GeoRectangle{lng, lat, lng, lat};
    } else {
      result->minLng_ = std::min(result->minLng_, lng);
      result->minLat_ = std::min(result->minLat_, lat);
      result->maxLng_ = std::max(result->maxLng_, lng);
      result->maxLat_ = std::max(result->maxLat_, lat);
    }
  };
  auto extendByBox = [&extend](const auto& box) {
    extend(box.lowerLeft().getLng(), box.lowerLeft().getLat());
    extend(box.upperRight().getLng(), box.upperRight().getLat());
  };
  for (Id id : table.getColumn(column)) {
    auto datatype = id.getDatatype();
    if (datatype == Datatype::GeoPoint) {
      // A point, whose coordinates are encoded in the `Id`.
      auto point = id.getGeoPoint();
      extend(point.getLng(), point.getLat());
    } else if (datatype == Datatype::VocabIndex) {
      // A literal of the vocabulary, with its precomputed geometry info.
      if (auto geoInfo = index.getVocab().getGeoInfo(id.getVocabIndex())) {
        extendByBox(geoInfo.value().getBoundingBox());
      }
    } else if (datatype == Datatype::LocalVocabIndex) {
      // A literal of the local vocabulary, whose bounding box is computed.
      const auto& literalOrIri = *id.getLocalVocabIndex();
      if (literalOrIri.isLiteral()) {
        if (auto box = ad_utility::GeometryInfo::getBoundingBox(
                literalOrIri.toStringRepresentation())) {
          extendByBox(box.value());
        }
      }
    }
  }
  return result;
}

// ____________________________________________________________________________
bool SpatialJoin::hasScanForGeoBlockPrefilter(const QueryExecutionTree& tree,
                                              const Variable& variable) {
  std::vector<PrefilterVariablePair> pairs;
  pairs.emplace_back(
      std::make_unique<prefilterExpressions::GeoRectangleExpression>(
          ad_utility::GeoRectangle{-180.0, -90.0, 180.0, 90.0}),
      variable);
  return tree.getUpdatedQueryExecutionTreeWithPrefilterApplied(std::move(pairs))
      .has_value();
}

// ____________________________________________________________________________
SpatialJoin::ChildrenAfterRuntimeGeoBlockPrefilter
SpatialJoin::applyRuntimeGeoBlockPrefilter(
    std::shared_ptr<QueryExecutionTree> childLeft,
    std::shared_ptr<QueryExecutionTree> childRight, const Variable& varLeft,
    const Variable& varRight,
    std::chrono::milliseconds& timeBlockPrefilter) const {
  // Only for libspatialjoin joins (whose semantics are box-intersection
  // based, like the existing per-row prefilter), and only if prefiltering is
  // enabled.
  if (config_.algo_ != SpatialJoinAlgorithm::LIBSPATIALJOIN ||
      std::get_if<LibSpatialJoinConfig>(&config_.task_) == nullptr ||
      !getRuntimeParameter<
          &RuntimeParameters::enablePrefilterOnIndexScans_>()) {
    return {std::move(childLeft), std::move(childRight), nullptr, nullptr};
  }
  double padding =
      std::get<LibSpatialJoinConfig>(config_.task_).maxDist_.value_or(0.0);

  // The (estimated) smaller side gets materialized (its result is returned,
  // so that `prepareJoin` reuses it) and provides the bounding rectangle; the
  // other side's scan gets its blocks pruned.
  //
  // NOTE: The rectangle is computed from the precomputed geometry info, which
  // is cheap compared to the join, which reads and tests all geometries of
  // the smaller side anyway.
  std::shared_ptr<const Result> smallResult;
  auto tryPrefilter = [&](const std::shared_ptr<QueryExecutionTree>& smallChild,
                          const Variable& smallVar,
                          const std::shared_ptr<QueryExecutionTree>& bigChild,
                          const Variable& bigVar)
      -> std::optional<std::shared_ptr<QueryExecutionTree>> {
    smallResult = smallChild->getResult();
    const auto& smallTable = smallResult->idTableView();
    ad_utility::Timer timer{ad_utility::Timer::Started};

    // The rectangle needs the geometry info of every row of the smaller side.
    // If that side is large, first check whether the other side has a scan
    // whose blocks can be pruned at all.
    static constexpr size_t minNumRowsForCheck = 10'000;
    if (smallTable.size() >= minNumRowsForCheck &&
        !hasScanForGeoBlockPrefilter(*bigChild, bigVar)) {
      return std::nullopt;
    }
    auto rectangle = boundingRectangleOfColumn(
        smallTable, smallChild->getVariableColumn(smallVar),
        getExecutionContext()->getIndex());
    if (!rectangle.has_value()) {
      return std::nullopt;
    }
    std::vector<PrefilterVariablePair> pairs;
    pairs.emplace_back(
        std::make_unique<prefilterExpressions::GeoRectangleExpression>(
            ad_utility::padGeoRectangle(rectangle.value(), padding)),
        bigVar);
    auto prefiltered =
        bigChild->getUpdatedQueryExecutionTreeWithPrefilterApplied(
            std::move(pairs));
    timeBlockPrefilter = timer.msecs();
    return prefiltered;
  };

  bool leftIsSmaller =
      childLeft->getSizeEstimate() <= childRight->getSizeEstimate();
  const auto& smallChild = leftIsSmaller ? childLeft : childRight;
  const auto& smallVar = leftIsSmaller ? varLeft : varRight;
  const auto& bigChild = leftIsSmaller ? childRight : childLeft;
  const auto& bigVar = leftIsSmaller ? varRight : varLeft;
  auto prefiltered = tryPrefilter(smallChild, smallVar, bigChild, bigVar);
  if (prefiltered.has_value()) {
    (leftIsSmaller ? childRight : childLeft) = std::move(prefiltered.value());
  }
  return {std::move(childLeft), std::move(childRight),
          leftIsSmaller ? smallResult : nullptr,
          leftIsSmaller ? nullptr : smallResult};
}

// ____________________________________________________________________________
PreparedSpatialJoinParams SpatialJoin::prepareJoin() const {
  // The result of a child, or `precomputed` if the child was already
  // materialized by the runtime block prefilter below.
  auto getIdTable = [](const std::shared_ptr<QueryExecutionTree>& child,
                       std::shared_ptr<const Result> precomputed) {
    std::shared_ptr<const Result> resTable =
        precomputed != nullptr ? std::move(precomputed) : child->getResult();
    auto idTablePtr = &resTable->idTableView();
    return std::pair{idTablePtr, std::move(resTable)};
  };

  auto [childLeft, childRight, joinVarLeft, joinVarRight] =
      getSwappedJoinSides();

  // Prune the blocks of one side's scan using the bounding rectangle of the
  // other (smaller) side, which is only known at execution time.
  std::chrono::milliseconds timeBlockPrefilter{0};
  auto originalLeft = childLeft;
  auto originalRight = childRight;
  auto prefilterResult = applyRuntimeGeoBlockPrefilter(
      childLeft, childRight, joinVarLeft, joinVarRight, timeBlockPrefilter);
  childLeft = std::move(prefilterResult.childLeft_);
  childRight = std::move(prefilterResult.childRight_);

  // If a side was replaced by a tree with prefiltered blocks, the replacement
  // does the actual work, but the parent's runtime information keeps pointing
  // to the original's object (`Operation::updateRuntimeInformationOnSuccess`
  // re-links the children from `getChildren()`). So the replacement gets its
  // own runtime information for the computation, which is copied into the
  // original's object afterwards (see `adoptRuntimeInfo` below); otherwise the
  // side would be shown as "not yet started".
  auto prepareRuntimeInfo =
      [this](const std::shared_ptr<QueryExecutionTree>& original,
             const std::shared_ptr<QueryExecutionTree>& replacement) {
        if (original != replacement) {
          replacement->getRootOperation()->createRuntimeInfoFromEstimates(
              rootRuntimeInfo());
        }
      };
  prepareRuntimeInfo(originalLeft, childLeft);
  prepareRuntimeInfo(originalRight, childRight);
  auto adoptRuntimeInfo =
      [](const std::shared_ptr<QueryExecutionTree>& original,
         const std::shared_ptr<QueryExecutionTree>& replacement) {
        if (original != replacement) {
          original->getRootOperation()->runtimeInfo() =
              replacement->getRootOperation()->runtimeInfo();
        }
      };

  // If a side contains a block-prefiltered scan (the prefilter may have been
  // forwarded through sorts and joins), remember the unprefiltered row total
  // of that scan for the runtime statistics.
  auto numRowsBeforePrefilter =
      [](const std::shared_ptr<QueryExecutionTree>& child) {
        auto impl = [](const QueryExecutionTree& tree,
                       const auto& self) -> std::optional<uint64_t> {
          const auto* scan =
              dynamic_cast<const IndexScan*>(tree.getRootOperation().get());
          if (scan != nullptr) {
            return scan->numBlockRowsBeforePrefilter();
          }
          const auto& op = std::as_const(*tree.getRootOperation());
          for (const QueryExecutionTree* subtree : op.getChildren()) {
            if (auto result = self(*subtree, self)) {
              return result;
            }
          }
          return std::nullopt;
        };
        return impl(*child, impl);
      };

  // Input tables.
  auto [idTableLeft, resultLeft] =
      getIdTable(childLeft, std::move(prefilterResult.resultLeft_));
  auto [idTableRight, resultRight] =
      getIdTable(childRight, std::move(prefilterResult.resultRight_));
  adoptRuntimeInfo(originalLeft, childLeft);
  adoptRuntimeInfo(originalRight, childRight);

  // Input table columns for the join.
  ColumnIndex leftJoinCol = childLeft->getVariableColumn(joinVarLeft);
  ColumnIndex rightJoinCol = childRight->getVariableColumn(joinVarRight);

  // Filtering the left side is not possible through payload cols but there may
  // be invisible columns, for example from a transitive path, that need to be
  // taken into account. Also note that here `childLeft_` not `childLeft` is
  // used, because `leftSelectedCols` and `rightSelectedCols` are applied after
  // swapping tables back in case of a `WITHIN` join.
  qlm::vector<ColumnIndex> leftSelectedCols{allocator()};
  for (auto [var, colInfo] :
       copySortedByColumnIndex(childLeft_->getVariableColumns())) {
    leftSelectedCols.push_back(colInfo.columnIndex_);
  }

  // Payload cols and join col
  auto varsAndColInfo = copySortedByColumnIndex(getVarColMapPayloadVars());
  qlm::vector<ColumnIndex> rightSelectedCols{allocator()};
  for (const auto& [var, colInfo] : varsAndColInfo) {
    rightSelectedCols.push_back(colInfo.columnIndex_);
  }

  // Size of output table
  size_t numColumns = getResultWidth();
  return PreparedSpatialJoinParams{idTableLeft,
                                   std::move(resultLeft),
                                   idTableRight,
                                   std::move(resultRight),
                                   leftJoinCol,
                                   rightJoinCol,
                                   std::move(leftSelectedCols),
                                   std::move(rightSelectedCols),
                                   numColumns,
                                   numRowsBeforePrefilter(childLeft),
                                   numRowsBeforePrefilter(childRight),
                                   timeBlockPrefilter};
}

// ____________________________________________________________________________
std::pair<SpatialJoinPrecomputedColumns, SpatialJoinPrecomputedColumns>
SpatialJoin::prepareLibspatialjoinPrecomputedCols() const {
  auto [childLeft, childRight, joinVarLeft, joinVarRight] =
      getSwappedJoinSides();
  return {getPrecomputedColumnIndices(childLeft, joinVarLeft),
          getPrecomputedColumnIndices(childRight, joinVarRight)};
}

// ____________________________________________________________________________
Result SpatialJoin::computeResult([[maybe_unused]] bool requestLaziness) {
  AD_CONTRACT_CHECK(
      isConstructed(),
      "SpatialJoin needs two children, but at least one is missing");
  auto params = prepareJoin();
  if (config_.algo_ == SpatialJoinAlgorithm::BASELINE) {
    return BaselineAlgorithm{_executionContext, params, config_, this}.run();
  } else if (config_.algo_ == SpatialJoinAlgorithm::S2_GEOMETRY) {
    return S2GeometryAlgorithm{_executionContext, params, config_, this}.run();
  } else if (config_.algo_ == SpatialJoinAlgorithm::LIBSPATIALJOIN) {
    // If one side is a single point or polygon and the other side consists
    // of points, check the points directly instead of running the sweep of
    // `libspatialjoin` (which costs more than the checks for small inputs).
    if (auto result =
            FixedGeometryAlgorithm{_executionContext, params, config_, this}
                .runIfApplicable()) {
      return std::move(result.value());
    }
    auto [colsLeft, colsRight] = prepareLibspatialjoinPrecomputedCols();
    return LibspatialjoinAlgorithm{
        _executionContext,   params, config_, this, std::move(colsLeft),
        std::move(colsRight)}
        .run();
  } else if (config_.algo_ == SpatialJoinAlgorithm::S2_POINT_POLYLINE) {
    return S2PointPolylineAlgorithm{_executionContext, params, config_, this}
        .run();
  } else {
    AD_CORRECTNESS_CHECK(config_.algo_ == SpatialJoinAlgorithm::BOUNDING_BOX,
                         "Unknown SpatialJoin Algorithm.");
    // as the BoundingBoxAlgorithm only works for max distance and not for
    // nearest neighbors, S2geometry gets called as a backup, if the query is
    // asking for the nearest neighbors
    if (std::get_if<MaxDistanceConfig>(&config_.task_)) {
      return BoundingBoxAlgorithm{_executionContext, params, config_, this}
          .run();
    } else {
      addWarning(
          "The bounding box spatial join algorithm does not support nearest "
          "neighbor search. Using s2 geometry algorithm instead.");
      return S2GeometryAlgorithm{_executionContext, params, config_, this}
          .run();
    }
  }
}

// ____________________________________________________________________________
VariableToColumnMap SpatialJoin::computeVariableToColumnMap() const {
  VariableToColumnMap variableToColumnMap{allocator()};
  auto makeUndefCol = makePossiblyUndefinedColumn;

  if (!(childLeft_ || childRight_)) {
    // none of the children has been added
    variableToColumnMap[config_.left_] = makeUndefCol(ColumnIndex{0});
    variableToColumnMap[config_.right_] = makeUndefCol(ColumnIndex{1});
  } else if (childLeft_ && !childRight_) {
    // only the left child has been added
    variableToColumnMap[config_.right_] = makeUndefCol(ColumnIndex{1});
  } else if (!childLeft_ && childRight_) {
    // only the right child has been added
    variableToColumnMap[config_.left_] = makeUndefCol(ColumnIndex{0});
  } else {
    auto addColumns = [&](const VariableToColumnMap& varColMap, size_t offset) {
      auto varColsVec = copySortedByColumnIndex(varColMap);
      for (size_t i = 0; i < varColsVec.size(); i++) {
        auto [var, colAndType] = varColsVec[i];
        colAndType.columnIndex_ = offset + i;
        variableToColumnMap[var] = colAndType;
      }
    };

    // We add all (named) columns from the left table, but only those from the
    // right table that are actually selected by the payload variables, plus the
    // join column
    auto sizeLeft = childLeft_->getVariableColumns().size();
    auto varColMapLeft = childLeft_->getVariableColumns();
    AD_CONTRACT_CHECK(
        !varColMapLeft.contains(config_.right_),
        "Right variable must not be defined in left child of spatial join.");
    AD_CONTRACT_CHECK(
        varColMapLeft.contains(config_.left_),
        "Left variable is not defined in left child of spatial join.");
    addColumns(varColMapLeft, 0);

    auto varColMapRightFiltered = getVarColMapPayloadVars();
    auto sizeRight = varColMapRightFiltered.size();
    AD_CONTRACT_CHECK(
        !varColMapRightFiltered.contains(config_.left_),
        "Left variable must not be defined in right child of spatial join.");
    addColumns(varColMapRightFiltered, sizeLeft);

    // Column for the distance
    if (config_.distanceVariable_.has_value()) {
      AD_CONTRACT_CHECK(
          !variableToColumnMap.contains(config_.distanceVariable_.value()),
          "The distance variable of a spatial join must not be previously "
          "defined.");
      variableToColumnMap[config_.distanceVariable_.value()] =
          makeUndefCol(ColumnIndex{sizeLeft + sizeRight});
    }
  }

  return variableToColumnMap;
}

// _____________________________________________________________________________
std::unique_ptr<Operation> SpatialJoin::cloneImpl() const {
  return cloneWithNewChildren({{childLeft_ ? childLeft_->clone() : nullptr,
                                childRight_ ? childRight_->clone() : nullptr},
                               allocator()});
}

// _____________________________________________________________________________
std::unique_ptr<Operation> SpatialJoin::cloneWithNewChildren(
    qlm::vector<std::shared_ptr<QueryExecutionTree>> children) const {
  // A child that is not (yet) attached is represented by `nullptr`.
  auto toOptional = [](std::shared_ptr<QueryExecutionTree>& child)
      -> std::optional<std::shared_ptr<QueryExecutionTree>> {
    if (child == nullptr) {
      return std::nullopt;
    }
    return std::move(child);
  };
  auto result = std::make_unique<SpatialJoin>(
      _executionContext, config_, toOptional(children.at(0)),
      toOptional(children.at(1)), substitutesFilterOp_);
  result->geometrySideSelectivity_ = geometrySideSelectivity_;
  return result;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
SpatialJoin::makeTreeWithBindColumn(const parsedQuery::Bind& bind) const {
  if (auto result = makeTreeWithDistanceVariable(bind)) {
    return result;
  }

  qlm::vector<std::shared_ptr<QueryExecutionTree>> children{
      {childLeft_, childRight_}, allocator()};

  // The left child keeps all its columns.
  if (childLeft_ != nullptr) {
    if (auto result = pushDownBindToChild(bind, children, 0)) {
      return result;
    }
  }
  if (childRight_ == nullptr) {
    return std::nullopt;
  }
  if (config_.payloadVariables_.isAll()) {
    return pushDownBindToChild(bind, std::move(children), 1);
  }
  // Only the payload variables of the right child are kept, so the target has
  // to become one of them. `pushDownBindToChild` rebuilds the `SpatialJoin`
  // from the `config_` of the object it is called on.
  //
  // NOTE: The temporary `SpatialJoin` is only half-valid: its payload contains
  // the target, but its right child doesn't (yet). This is fine as long as
  // `pushDownBindToChild` never computes the variable columns of the operation
  // it is called on (only those of the children and of the result of
  // `cloneWithNewChildren`). Otherwise, `computeVariableToColumnMap` would warn
  // (or even throw) that the payload variable is missing in the right child.
  auto config = config_;
  config.payloadVariables_.addVariable(bind._target);
  return SpatialJoin{_executionContext, std::move(config), childLeft_,
                     childRight_, substitutesFilterOp_}
      .pushDownBindToChild(bind, std::move(children), 1);
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
SpatialJoin::makeTreeWithDistanceVariable(const parsedQuery::Bind& bind) const {
  // Only `libspatialjoin` with `WITHIN_DIST` computes the exact distances.
  if (!isConstructed() || config_.distanceVariable_.has_value() ||
      getAlgorithm() != SpatialJoinAlgorithm::LIBSPATIALJOIN ||
      getJoinType() != SpatialJoinType::WITHIN_DIST) {
    return std::nullopt;
  }

  // The `BIND` expression must be the distance between the two join variables
  // (in any order) in a unit of length.
  auto call = sparqlExpression::getGeoDistanceExpressionParameters(
      *bind._expression.getPimpl());
  if (!call.has_value() || !call->left_.isVariable() ||
      !call->right_.isVariable() ||
      !ad_utility::detail::isLengthUnit(call->unit_)) {
    return std::nullopt;
  }
  const auto& left = call->left_.getVariable();
  const auto& right = call->right_.getVariable();
  if (!(left == config_.left_ && right == config_.right_) &&
      !(left == config_.right_ && right == config_.left_)) {
    return std::nullopt;
  }

  auto config = config_;
  config.distanceVariable_ = bind._target;
  config.distanceUnit_ = call->unit_;
  return _executionContext->makeShared<QueryExecutionTree>(
      _executionContext, std::make_unique<SpatialJoin>(
                             _executionContext, std::move(config), childLeft_,
                             childRight_, substitutesFilterOp_));
}

// _____________________________________________________________________________
std::pair<Variable, Variable> SpatialJoin::getBoundingBoxColumnNames(
    const Variable& joinVar) {
  auto base = joinVar.name().substr(1);
  return {Variable{absl::StrCat("?_ql_sj_ll_", base)},
          Variable{absl::StrCat("?_ql_sj_ur_", base)}};
}

// _____________________________________________________________________________
Variable SpatialJoin::getGeometryStoreIdColumnName(const Variable& joinVar) {
  return Variable{absl::StrCat("?_ql_sj_gsid_", joinVar.name().substr(1))};
}

// _____________________________________________________________________________
SpatialJoinPrecomputedColumns SpatialJoin::getPrecomputedColumnIndices(
    std::shared_ptr<QueryExecutionTree> child, const Variable& joinVar) {
  // The bounding box needs both of its columns.
  auto [lowerLeft, upperRight] = getBoundingBoxColumnNames(joinVar);
  auto colLowerLeft = child->getVariableColumnOrNullopt(lowerLeft);
  auto colUpperRight = child->getVariableColumnOrNullopt(upperRight);
  std::optional<std::pair<ColumnIndex, ColumnIndex>> boundingBox;
  if (colLowerLeft.has_value() && colUpperRight.has_value()) {
    boundingBox = std::pair{colLowerLeft.value(), colUpperRight.value()};
  }
  return SpatialJoinPrecomputedColumns{
      boundingBox,
      child->getVariableColumnOrNullopt(getGeometryStoreIdColumnName(joinVar))};
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<SpatialJoin>>
SpatialJoin::cloneWithPrecomputedColumns() const {
  // Only the `libspatialjoin` algorithm benefits from precomputed columns.
  if (config_.algo_ != SpatialJoinAlgorithm::LIBSPATIALJOIN) {
    return std::nullopt;
  }

  auto makeVariableExpr = [](const Variable& var) {
    return std::make_unique<sparqlExpression::VariableExpression>(var);
  };
  auto singleBindPushDown =
      [&makeVariableExpr](auto factory,
                          std::shared_ptr<QueryExecutionTree> child,
                          const Variable& geomVar, const Variable& targetVar) {
        return child->makeTreeWithBindColumn(parsedQuery::Bind{
            sparqlExpression::SparqlExpressionPimpl{
                factory(makeVariableExpr(geomVar)),
                // The expression descriptor is not important as this
                // `SparqlExpressionPimpl` is only used for `BIND` push down.
                "Dummy descriptor for BIND push-down"},
            targetVar});
      };

  // Factory functions to construct `BIND` instances for the bounding box
  // functions.
  auto bindLowerLeft = absl::bind_front(
      singleBindPushDown, &sparqlExpression::makeEnvelopeLowerLeftExpression);
  auto bindUpperRight = absl::bind_front(
      singleBindPushDown, &sparqlExpression::makeEnvelopeUpperRightExpression);
  auto bindGeometryStoreId = absl::bind_front(
      singleBindPushDown, &sparqlExpression::makeGeometryStoreIdExpression);

  // Try to push down both lower left and upper right `BIND`s into a child, and
  // independently the `BIND` of the geometry store ID. Return the new child if
  // at least one of the two was successful and `nullopt` otherwise.
  auto tryPushDown = [bindLowerLeft, bindUpperRight, bindGeometryStoreId](
                         std::shared_ptr<QueryExecutionTree> child,
                         const Variable& geomVar)
      -> std::optional<std::shared_ptr<QueryExecutionTree>> {
    AD_CORRECTNESS_CHECK(child != nullptr);

    // Try to push down `ql:envelopeLowerLeft` and then
    // `ql:envelopeUpperRight` (the bounding box needs both).
    auto [varLowerLeft, varUpperRight] = getBoundingBoxColumnNames(geomVar);
    auto pushDownBoundingBox = bindLowerLeft(child, geomVar, varLowerLeft);
    if (pushDownBoundingBox.has_value()) {
      pushDownBoundingBox =
          bindUpperRight(pushDownBoundingBox.value(), geomVar, varUpperRight);
    }

    // Try to push down `ql:geometryStoreId`, also without the bounding box.
    auto pushDownGeometryStoreId =
        bindGeometryStoreId(pushDownBoundingBox.value_or(child), geomVar,
                            getGeometryStoreIdColumnName(geomVar));
    return pushDownGeometryStoreId.has_value() ? pushDownGeometryStoreId
                                               : pushDownBoundingBox;
  };

  // Try to push down the `BIND`s into each of the children. If at least one of
  // them accepts them, return a new `QueryExecutionTree`.
  auto left = tryPushDown(childLeft_, config_.left_);
  auto right = tryPushDown(childRight_, config_.right_);
  if (!left.has_value() && !right.has_value()) {
    return std::nullopt;
  }
  return makeShared<SpatialJoin>(
      _executionContext, config_,
      // Potentially unchanged child retrieved with `value_or`.
      left.value_or(childLeft_), right.value_or(childRight_),
      substitutesFilterOp_);
}
