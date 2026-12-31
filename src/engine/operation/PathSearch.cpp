// Copyright 2024, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Herrmann (johannes.r.herrmann(at)gmail.com)

#include "engine/operation/PathSearch.h"

#include <optional>
#include <unordered_map>
#include <variant>
#include <vector>

#include "backports/algorithm.h"
#include "backports/functional.h"
#include "backports/iterator.h"
#include "engine/CallFixedSize.h"
#include "engine/QueryExecutionTree.h"
#include "engine/VariableToColumnMap.h"
#include "util/Algorithm.h"
#include "util/AllocatorWithLimit.h"

using namespace pathSearch;

// _____________________________________________________________________________
BinSearchWrapper::BinSearchWrapper(const IdTableView<0>& table, size_t startCol,
                                   size_t endCol, std::vector<size_t> edgeCols)
    : table_(table),
      startCol_(startCol),
      endCol_(endCol),
      edgeCols_(std::move(edgeCols)) {}

// _____________________________________________________________________________
std::vector<Edge> BinSearchWrapper::outgoingEdes(const Id node) const {
  auto startIds = table_.getColumn(startCol_);
  auto range = ql::ranges::equal_range(startIds, node);
  auto startIndex = std::distance(startIds.begin(), range.begin());

  std::vector<Edge> edges;
  for (size_t i = 0; i < range.size(); i++) {
    auto row = startIndex + i;
    auto edge = makeEdgeFromRow(row);
    edges.push_back(edge);
  }
  return edges;
}

// _____________________________________________________________________________
IdColumn BinSearchWrapper::getSources() const {
  auto startIds = table_.getColumn(startCol_);
  IdColumn sources;
  ql::ranges::unique_copy(startIds, std::back_inserter(sources));

  return sources;
}

// _____________________________________________________________________________
std::vector<Id> BinSearchWrapper::getEdgeProperties(const Edge& edge) const {
  std::vector<Id> edgeProperties;
  for (auto edgeCol : edgeCols_) {
    edgeProperties.push_back(table_(edge.edgeRow_, edgeCol));
  }
  return edgeProperties;
}

// _____________________________________________________________________________
Edge BinSearchWrapper::makeEdgeFromRow(size_t row) const {
  Edge edge;
  edge.start_ = table_(row, startCol_);
  edge.end_ = table_(row, endCol_);
  edge.edgeRow_ = row;

  return edge;
}

// _____________________________________________________________________________
PathSearch::PathSearch(QueryExecutionContext* qec,
                       std::shared_ptr<QueryExecutionTree> subtree,
                       PathSearchConfiguration config)
    : Operation(qec), subtree_(std::move(subtree)), config_(std::move(config)) {
  AD_CORRECTNESS_CHECK(qec != nullptr);

  auto startCol = subtree_->getVariableColumn(config_.start_);
  auto endCol = subtree_->getVariableColumn(config_.end_);
  subtree_ = QueryExecutionTree::createSortedTree(subtree_, {startCol, endCol});

  resultWidth_ = 4 + config_.edgeProperties_.size();

  size_t colIndex = 0;

  variableColumns_[config_.start_] = makeAlwaysDefinedColumn(colIndex);
  colIndex++;
  variableColumns_[config_.end_] = makeAlwaysDefinedColumn(colIndex);
  colIndex++;
  variableColumns_[config_.pathColumn_] = makeAlwaysDefinedColumn(colIndex);
  colIndex++;
  variableColumns_[config_.edgeColumn_] = makeAlwaysDefinedColumn(colIndex);
  colIndex++;

  if (std::holds_alternative<Variable>(config_.sources_)) {
    resultWidth_++;
    const auto& sourceColumn = std::get<Variable>(config_.sources_);
    variableColumns_[sourceColumn] = makeAlwaysDefinedColumn(colIndex);
    colIndex++;
  }

  if (std::holds_alternative<Variable>(config_.targets_)) {
    resultWidth_++;
    const auto& targetColumn = std::get<Variable>(config_.targets_);
    variableColumns_[targetColumn] = makeAlwaysDefinedColumn(colIndex);
    colIndex++;
  }

  for (const auto& edgeProperty : config_.edgeProperties_) {
    auto subVarCols = subtree_->getVariableColumns();
    auto colInfo = subVarCols[edgeProperty];
    variableColumns_[edgeProperty] = {colIndex, colInfo.mightContainUndef_};
    colIndex++;
  }
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> PathSearch::getChildrenImpl() const {
  qlm::vector<QueryExecutionTree*> res{allocator()};
  res.push_back(subtree_.get());

  if (sourceAndTargetTree_.has_value()) {
    res.push_back(sourceAndTargetTree_.value().get());
  } else {
    if (sourceTree_.has_value()) {
      res.push_back(sourceTree_.value().get());
    }

    if (targetTree_.has_value()) {
      res.push_back(targetTree_.value().get());
    }
  }

  return res;
}

// _____________________________________________________________________________
qlm::string PathSearch::getCacheKeyImpl() const {
  qlm::ostringstream os{allocator()};
  os << "PathSearch:\n";
  os << config_.toString();

  AD_CORRECTNESS_CHECK(subtree_);
  // The columns of the start, end, and edge property variables in the
  // subtree are part of the key, because the cache key of the subtree doesn't
  // determine them (`?start <p> ?end` and `?end <p> ?start` are the same scan).
  os << "Subtree (start column " << subtree_->getVariableColumn(config_.start_)
     << ", end column " << subtree_->getVariableColumn(config_.end_)
     << ", edge property columns";
  for (const auto& edgeProperty : config_.edgeProperties_) {
    os << " " << subtree_->getVariableColumn(edgeProperty);
  }
  os << "):\n" << subtree_->getCacheKey() << '\n';

  // The columns of the bound sides are part of the key, because the cache key
  // of a subtree does not depend on which of its columns is the source and
  // which is the target (`?source <p> ?target` and `?target <p> ?source` are
  // the same scan).
  if (sourceTree_.has_value()) {
    os << "Source Side subtree (column " << sourceCol_.value() << "):\n"
       << sourceTree_.value()->getCacheKey() << '\n';
  }

  if (targetTree_.has_value()) {
    os << "Target Side subtree (column " << targetCol_.value() << "):\n"
       << targetTree_.value()->getCacheKey() << '\n';
  }

  if (sourceAndTargetTree_.has_value()) {
    os << "Source And Target Side subtree (columns " << sourceCol_.value()
       << " and " << targetCol_.value() << "):\n"
       << sourceAndTargetTree_.value()->getCacheKey() << '\n';
  }

  return std::move(os).str();
}

// _____________________________________________________________________________
std::string PathSearch::getDescriptor() const {
  std::ostringstream os;
  os << "PathSearch";
  return std::move(os).str();
}

// _____________________________________________________________________________
size_t PathSearch::getResultWidth() const { return resultWidth_; }

// _____________________________________________________________________________
size_t PathSearch::getCostEstimate() {
  // TODO: Figure out a smart way to estimate cost
  return 1000;
}

// _____________________________________________________________________________
uint64_t PathSearch::getSizeEstimateBeforeLimit() {
  // TODO: Figure out a smart way to estimate size
  return 1000;
}

// _____________________________________________________________________________
float PathSearch::getMultiplicity(size_t col) {
  (void)col;
  return 1;
}

// _____________________________________________________________________________
bool PathSearch::knownEmptyResult() {
  for (auto child : getChildren()) {
    if (child->knownEmptyResult()) {
      return true;
    }
  }
  return false;
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> PathSearch::resultSortedOn() const {
  return qlm::vector<ColumnIndex>{allocator()};
}

// _____________________________________________________________________________
std::shared_ptr<PathSearch> PathSearch::bindSides(
    std::shared_ptr<QueryExecutionTree> op, std::optional<size_t> sourceCol,
    std::optional<size_t> targetCol) const {
  AD_CONTRACT_CHECK(sourceCol.has_value() || targetCol.has_value());
  AD_CONTRACT_CHECK(!sourceCol.has_value() || !isSourceBound());
  AD_CONTRACT_CHECK(!targetCol.has_value() || !isTargetBound());
  // The subtrees are shared, they are never modified.
  auto copy = makeShared<PathSearch>(*this);
  if (sourceCol.has_value() && targetCol.has_value()) {
    copy->sourceAndTargetTree_ = std::move(op);
  } else if (sourceCol.has_value()) {
    copy->sourceTree_ = std::move(op);
  } else {
    copy->targetTree_ = std::move(op);
  }
  if (sourceCol.has_value()) {
    copy->sourceCol_ = sourceCol;
  }
  if (targetCol.has_value()) {
    copy->targetCol_ = targetCol;
  }
  return copy;
}

// _____________________________________________________________________________
Result PathSearch::computeResult([[maybe_unused]] bool requestLaziness) {
  std::shared_ptr<const Result> subRes = subtree_->getResult();
  IdTable idTable{allocator()};
  idTable.setNumColumns(getResultWidth());

  const IdTableView<0>& dynSub = subRes->idTableView();
  if (!dynSub.empty()) {
    auto timer = ad_utility::Timer(ad_utility::Timer::Started);

    auto subStartColumn = subtree_->getVariableColumn(config_.start_);
    auto subEndColumn = subtree_->getVariableColumn(config_.end_);
    std::vector<size_t> edgeColumns;
    for (const auto& edgeProp : config_.edgeProperties_) {
      edgeColumns.push_back(subtree_->getVariableColumn(edgeProp));
    }
    BinSearchWrapper binSearch{dynSub, subStartColumn, subEndColumn,
                               std::move(edgeColumns)};

    timer.stop();
    auto buildingTime = timer.msecs();
    timer.start();

    auto [sources, targets, sideResults] = handleSearchSides();

    timer.stop();
    auto sideTime = timer.msecs();
    timer.start();

    // A side that is bound to an empty result matches no paths.
    bool sourceBoundToTree =
        sourceTree_.has_value() || sourceAndTargetTree_.has_value();
    bool targetBoundToTree =
        targetTree_.has_value() || sourceAndTargetTree_.has_value();
    bool boundSideIsEmpty = (sourceBoundToTree && sources.empty()) ||
                            (targetBoundToTree && targets.empty());

    PathsLimited paths{allocator()};
    IdColumn allSources;
    if (!boundSideIsEmpty) {
      if (sources.empty()) {
        allSources = binSearch.getSources();
        sources = allSources;
      }
      // A tree that binds both sides yields (source, target) pairs. Their
      // cartesian product would contain pairs that are not in the tree.
      bool cartesian = config_.cartesian_ && !sourceAndTargetTree_.has_value();
      paths = allPaths(sources, targets, binSearch, cartesian,
                       config_.numPathsPerTarget_, config_.maxDepth_);
    }

    timer.stop();
    auto searchTime = timer.msecs();
    timer.start();

    ad_utility::callFixedSizeVi(
        std::array{getResultWidth()}, [&, self = this](auto width) {
          return self->pathsToResultTable<width>(idTable, paths, binSearch);
        });

    timer.stop();
    auto fillTime = timer.msecs();
    timer.start();

    auto& info = runtimeInfo();
    info.addDetail("Time to build graph & mapping", buildingTime.count());
    info.addDetail("Time to prepare search sides", sideTime.count());
    info.addDetail("Time to search paths", searchTime.count());
    info.addDetail("Time to fill result table", fillTime.count());
  }

  return {std::move(idTable), resultSortedOn(), subRes->getSharedLocalVocab()};
}

// _____________________________________________________________________________
VariableToColumnMap PathSearch::computeVariableToColumnMap() const {
  return variableColumns_;
}

// _____________________________________________________________________________
PathSearch::SearchSides PathSearch::handleSearchSides() const {
  SearchSides sides;
  // Compute the result of `tree`, keep it alive, and return its table.
  auto getTable =
      [&sides](const std::shared_ptr<QueryExecutionTree>& tree) -> const auto& {
    return sides.results_.emplace_back(tree->getResult())->idTableView();
  };

  if (sourceAndTargetTree_.has_value()) {
    const auto& table = getTable(sourceAndTargetTree_.value());
    sides.sources_ = table.getColumn(sourceCol_.value());
    sides.targets_ = table.getColumn(targetCol_.value());
    return sides;
  }

  if (sourceTree_.has_value()) {
    sides.sources_ =
        getTable(sourceTree_.value()).getColumn(sourceCol_.value());
  } else if (!config_.sourceIsVariable()) {
    sides.sources_ = std::get<IdColumn>(config_.sources_);
  }

  if (targetTree_.has_value()) {
    sides.targets_ =
        getTable(targetTree_.value()).getColumn(targetCol_.value());
  } else if (!config_.targetIsVariable()) {
    sides.targets_ = std::get<IdColumn>(config_.targets_);
  }

  return sides;
}

// _____________________________________________________________________________
PathsLimited PathSearch::findPaths(const Id& source,
                                   const std::unordered_set<Id::T>& targets,
                                   const BinSearchWrapper& binSearch,
                                   std::optional<uint64_t> numPathsPerTarget,
                                   std::optional<uint64_t> maxDepth) const {
  PathsLimited result{allocator()};
  if (maxDepth == 0 || numPathsPerTarget == 0) {
    return result;
  }

  struct StackEntry {
    Edge edge_;
    size_t parentDepth_;
  };
  std::vector<StackEntry> edgeStack;
  Path currentPath{EdgesLimited(allocator())};
  // Depth-aware per-node expansion tracking for `numPathsPerTarget`:
  // - For k == 1, store only the minimum depth seen at each node (complete with
  //   or without `maxDepth`, avoiding per-node heap vectors).
  // - For k >= 2, store up to k smallest expansion depths per node so a deeper
  //   branch hitting `maxDepth` cannot prune a shallower branch with remaining
  //   depth budget. (This remains a heuristic for k >= 2 when dead ends blocked
  //   by `currentPath` consume slots.)
  qlm::flat_hash_map<Id::T, size_t> minDepthPerNode{allocator()};
  qlm::flat_hash_map<Id::T, qlm::vector<size_t>> expandedDepthsPerNode{
      allocator()};
  // Tracks actual emitted paths per target separately from intermediate
  // expansions.
  qlm::flat_hash_map<Id::T, uint64_t> emittedPathsPerTarget{allocator()};
  const size_t expectedTargets =
      targets.size() -
      (ad_utility::contains(targets, source.getBits()) ? 1 : 0);
  size_t satisfiedTargets = 0;
  qlm::flat_hash_set<Id::T> visited{allocator()};

  visited.insert(source.getBits());
  // The source sits at depth 0, so its outgoing edges yield paths of depth 1.
  // Skip self-loops on the source so all emitted paths remain simple.
  for (auto edge : binSearch.outgoingEdes(source)) {
    if (edge.end_ != source) {
      edgeStack.push_back({std::move(edge), 0});
    }
  }

  while (!edgeStack.empty()) {
    checkCancellation();
    auto [edge, parentDepth] = edgeStack.back();
    edgeStack.pop_back();

    // Unwind to the exact parent depth before pruning or inserting into
    // `visited`, keeping `visited` equal to
    // `{source} U {e.end_ : e in currentPath}`.
    while (currentPath.size() > parentDepth) {
      visited.erase(currentPath.end().getBits());
      currentPath.pop_back();
    }

    auto edgeEnd = edge.end_.getBits();
    size_t nextDepth = parentDepth + 1;
    if (numPathsPerTarget.has_value()) {
      uint64_t limit = numPathsPerTarget.value();
      if (limit == 1) {
        auto [it, inserted] = minDepthPerNode.try_emplace(edgeEnd, nextDepth);
        if (!inserted) {
          if (it->second <= nextDepth) {
            continue;
          }
          it->second = nextDepth;
        }
      } else {
        auto it = expandedDepthsPerNode.try_emplace(edgeEnd, allocator()).first;
        auto& depths = it->second;
        if (depths.size() >= limit && depths.back() <= nextDepth) {
          continue;
        }
        auto pos = ql::ranges::lower_bound(depths, nextDepth);
        depths.insert(pos, nextDepth);
        if (depths.size() > limit) {
          depths.pop_back();
        }
      }
    }

    currentPath.push_back(edge);
    visited.insert(edgeEnd);

    if (targets.empty() || ad_utility::contains(targets, edgeEnd)) {
      bool shouldEmit = true;
      if (numPathsPerTarget.has_value()) {
        auto& emitted = emittedPathsPerTarget[edgeEnd];
        if (emitted >= numPathsPerTarget.value()) {
          shouldEmit = false;
        } else {
          ++emitted;
          if (!targets.empty() && emitted == numPathsPerTarget.value()) {
            ++satisfiedTargets;
          }
        }
      }
      if (shouldEmit) {
        // `currentPath` keeps being extended below, so store an independent
        // copy.
        result.push_back(currentPath.clone());
      }
      if (!targets.empty() && numPathsPerTarget.has_value() &&
          satisfiedTargets == expectedTargets) {
        break;
      }
    }

    // Only expand the frontier if we are still allowed to grow the spine.
    // `currentPath.size()` is the depth of the just-extended path; the
    // pushed edges would extend it by one.
    if (!maxDepth.has_value() || currentPath.size() < maxDepth.value()) {
      size_t curDepth = currentPath.size();
      for (const auto& outgoingEdge : binSearch.outgoingEdes(edge.end_)) {
        if (!ad_utility::contains(visited, outgoingEdge.end_.getBits())) {
          edgeStack.push_back({outgoingEdge, curDepth});
        }
      }
    }
  }

  return result;
}

// _____________________________________________________________________________
PathsLimited PathSearch::allPaths(ConstIdColumnRef sources,
                                  ConstIdColumnRef targets,
                                  const BinSearchWrapper& binSearch,
                                  bool cartesian,
                                  std::optional<uint64_t> numPathsPerTarget,
                                  std::optional<uint64_t> maxDepth) const {
  PathsLimited paths{allocator()};
  Path path{EdgesLimited(allocator())};

  if (cartesian || sources.size() != targets.size()) {
    std::unordered_set<Id::T> targetSet;
    for (auto target : targets) {
      targetSet.insert(target.getBits());
    }
    for (auto source : sources) {
      for (auto& path : findPaths(source, targetSet, binSearch,
                                  numPathsPerTarget, maxDepth)) {
        paths.push_back(std::move(path));
      }
    }
  } else {
    for (size_t i = 0; i < sources.size(); i++) {
      for (auto& path : findPaths(sources[i], {targets[i].getBits()}, binSearch,
                                  numPathsPerTarget, maxDepth)) {
        paths.push_back(std::move(path));
      }
    }
  }
  return paths;
}

// _____________________________________________________________________________
template <size_t WIDTH>
void PathSearch::pathsToResultTable(IdTable& tableDyn, PathsLimited& paths,
                                    const BinSearchWrapper& binSearch) const {
  IdTableStatic<WIDTH> table = std::move(tableDyn).toStatic<WIDTH>();

  std::vector<size_t> edgePropertyCols;
  for (const auto& edgeVar : config_.edgeProperties_) {
    auto edgePropertyCol = variableColumns_.at(edgeVar).columnIndex_;
    edgePropertyCols.push_back(edgePropertyCol);
  }

  size_t rowIndex = 0;
  for (size_t pathIndex = 0; pathIndex < paths.size(); pathIndex++) {
    const auto& path = paths[pathIndex];

    std::optional<Id> sourceId = std::nullopt;
    if (config_.sourceIsVariable()) {
      sourceId = path.edges_.front().start_;
    }

    std::optional<Id> targetId = std::nullopt;
    if (config_.targetIsVariable()) {
      targetId = path.edges_.back().end_;
    }

    for (size_t edgeIndex = 0; edgeIndex < path.size(); edgeIndex++) {
      checkCancellation();
      auto edge = path.edges_[edgeIndex];
      table.emplace_back();
      table(rowIndex, getStartIndex()) = edge.start_;
      table(rowIndex, getEndIndex()) = edge.end_;
      table(rowIndex, getPathIndex()) = Id::makeFromInt(pathIndex);
      table(rowIndex, getEdgeIndex()) = Id::makeFromInt(edgeIndex);

      if (sourceId) {
        table(rowIndex, getSourceIndex().value()) = sourceId.value();
      }

      if (targetId) {
        table(rowIndex, getTargetIndex().value()) = targetId.value();
      }

      auto edgeProperties = binSearch.getEdgeProperties(edge);
      for (size_t edgePropertyIndex = 0;
           edgePropertyIndex < edgeProperties.size(); edgePropertyIndex++) {
        table(rowIndex, edgePropertyCols[edgePropertyIndex]) =
            edgeProperties[edgePropertyIndex];
      }

      rowIndex++;
    }
  }

  tableDyn = std::move(table).toDynamic();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> PathSearch::cloneImpl() const {
  auto copy = std::make_unique<PathSearch>(*this);
  copy->subtree_ = subtree_->clone();
  auto cloneIfNonEmpty = [](auto& tree) {
    if (tree.has_value()) {
      tree = tree.value()->clone();
    }
  };
  cloneIfNonEmpty(copy->sourceTree_);
  cloneIfNonEmpty(copy->targetTree_);
  cloneIfNonEmpty(copy->sourceAndTargetTree_);
  return copy;
}
