// Copyright 2019, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author:
//   2019      Florian Kramer (florian.kramer@neptun.uni-freiburg.de)
//   2022-     Johannes Kalmbach (kalmbach@informatik.uni-freiburg.de)

#ifndef QLEVER_SRC_ENGINE_OPERATION_RUNTIMEINFORMATION_H
#define QLEVER_SRC_ENGINE_OPERATION_RUNTIMEINFORMATION_H

#include <string>
#include <vector>

#include "engine/VariableToColumnMap.h"
#include "parser/data/LimitOffsetClause.h"
#include "util/ConcurrentCache.h"
#include "util/json.h"

/// A class to store information about the status of an operation (result size,
/// time to compute, status, etc.). Also contains the functionality to print
/// that information nicely formatted and to export it to JSON.
class RuntimeInformation {
  using Microseconds = std::chrono::microseconds;
  using Milliseconds = std::chrono::milliseconds;

 public:
  // Ideally we'd use `using namespace std::chrono_literals;` here,
  // but C++ forbids using this within a class, and we don't want
  // to clutter the global namespace.
  static constexpr auto ZERO = Milliseconds::zero();

  /// The computation status of an operation.
  enum struct Status {
    notStarted,
    fullyMaterializedInProgress,
    fullyMaterializedCompleted,
    lazilyMaterializedInProgress,
    lazilyMaterializedCompleted,
    optimizedOut,
    failed,
    failedBecauseChildFailed,
    cancelled
  };
  using enum Status;

  // The priority with which to send updated runtime information. With `IfDue`,
  // the update is only sent if a certain amount of time has passed since the
  // last update. With `Always`, the update is always sent.
  enum class SendPriority { IfDue, Always };

  // Public members

  /// The total time spent computing this operation. This includes the
  /// computation of the children.
  Microseconds totalTime_ = ZERO;

  /// In case this operation was read from the cache, we will store the time
  /// information about the original computation in the following two members.
  Microseconds originalTotalTime_ = ZERO;
  Microseconds originalOperationTime_ = ZERO;

  /// The estimated cost, size, and column multiplicities of the operation.
  size_t costEstimate_ = 0;
  size_t sizeEstimate_ = 0;
  std::vector<float> multiplicityEstimates_;

  /// The actual number of rows and columns in the result.
  size_t numRows_ = 0;
  size_t numCols_ = 0;

  /// The status of the operation.
  Status status_ = Status::notStarted;

  /// Was the result of the operation read from the cache or actually computed.
  ad_utility::CacheStatus cacheStatus_ = ad_utility::CacheStatus::computed;

  /// A short human-readable string that identifies the operation.
  std::string descriptor_;

  /// The names of the variables that are stored in the columns of the result.
  std::vector<std::string> columnNames_;

  /// The child operations of this operation.
  std::vector<std::shared_ptr<RuntimeInformation>> children_;

  /// A key-value map of various other information that might be different for
  /// different types of operations.
  nlohmann::json details_;

  // Default constructor.
  RuntimeInformation() = default;

  // Formatted output to `std::string` and `std::ostream`.
  [[nodiscard]] std::string toString() const;
  void writeToStream(std::ostream& out, size_t indent = 1) const;

  /// Output as json. The signature of this function is mandated by the json
  /// library to allow for implicit conversion.
  friend void to_json(nlohmann::ordered_json& j, const RuntimeInformation& rti);

  /// Set `columnNames_` from a `VariableToColumnMap`. The former is a vector
  /// (convenient for this class), the latter is a hash map (appropriate for
  /// the rest of the code).
  void setColumnNames(const VariableToColumnMap& columnMap);

  /// Get the time spent computing the operation. This is the total time minus
  /// the time spent computing the children, but always positive.
  [[nodiscard]] Microseconds getOperationTime() const;

  /// Get the sum of the total times of all children.
  [[nodiscard]] Microseconds getTotalTimeOfChildren() const;

  /// Set the total time of each child that was optimized out (recursively) to
  /// the sum of the total times of its children. This has to be called
  /// whenever the total time of this operation is updated.
  ///
  /// NOTE: An optimized out operation is never computed itself, but its
  /// children might be computed (possibly lazily) only after it was marked as
  /// optimized out, so their total times can still change after that.
  void updateTotalTimeOfOptimizedOutChildren();

  /// Get the cost estimate for this operation. This is the total cost estimate
  /// minus the sum of the cost estimates of all children.
  [[nodiscard]] size_t getOperationCostEstimate() const;

  /// Add a key-value pair to the `details` section of the output. `value` may
  /// be any type that can be implicitly converted to `nlohmann::json`.
  template <typename T>
  void addDetail(const std::string& key, const T& value) {
    details_[key] = value;
  }

  /// Add a key-value pair to the `details` section of the output.
  /// Overload that allows to pass common type `std::chrono::milliseconds` for
  /// `value` without converting it first.
  void addDetail(const std::string& key, std::chrono::milliseconds value) {
    details_[key] = value.count();
  }

  // Erase the detail with the `key`, do nothing if no such detail exists.
  void eraseDetail(const std::string& key) {
    if (details_.contains(key)) {
      details_.erase(key);
    }
  }

  // Set the runtime information for a LIMIT or OFFSET operation as the new root
  // of the tree and make the old root the only child of the LIMIT operation.
  // The details of the LIMIT/OFFSET and the information whether the `actual`
  // operation (the old root of the runtime information) is written to the
  // cache, are passed in as arguments.
  void addLimitOffsetRow(const LimitOffsetClause& l,
                         bool fullResultIsNotCached);

  static std::string_view toString(Status status);

  // A helper function for printing the details as a string.
  static void formatDetailValue(std::ostream& out, std::string_view key,
                                const nlohmann::json& value);
};

// The two algorithms of the query planner for a connected component of a query
// graph.
enum class PlanningAlgorithm { GREEDY, DYNAMIC_PROGRAMMING };
NLOHMANN_JSON_SERIALIZE_ENUM(PlanningAlgorithm,
                             {{PlanningAlgorithm::GREEDY, "greedy"},
                              {PlanningAlgorithm::DYNAMIC_PROGRAMMING,
                               "dynamic-programming"}})

// How the query planner planned one connected component of a query graph, that
// is, of a set of triples (and filters) of one group graph pattern that are
// connected by shared variables.
struct ConnectedComponentPlanningInfo {
  // The algorithm that planned the component.
  PlanningAlgorithm algorithm_ = PlanningAlgorithm::DYNAMIC_PROGRAMMING;
  // The number of nodes of the component. A node is a triple, or an operation
  // like a text search that the planner treats like a triple.
  size_t numNodes_ = 0;
  // The number of connected subgraphs of the component, which decides between
  // the two planners: the greedy one is used if this number exceeds the
  // `budget_`. The counting stops early, so the value is at most `budget_ + 1`.
  size_t numConnectedSubgraphs_ = 0;
  // The value of the runtime parameter `query-planning-budget`.
  size_t budget_ = 0;
  // The number of candidate plans that the planner created for the joins of
  // the component, before the pruning that keeps only the cheapest plan per
  // set of nodes and sort order.
  size_t numCandidatePlans_ = 0;

  // Output as json, see `QueryPlanningInfo`.
  friend void to_json(nlohmann::ordered_json& j,
                      const ConnectedComponentPlanningInfo& info);
};

// How the query planner searched the loaded materialized views for scans that
// can replace joins between the triples of one basic graph pattern (see
// `QueryPlanner::createMaterializedViewJoinReplacements`).
struct MaterializedViewMatchingInfo {
  // The number of triples of the basic graph pattern.
  size_t numTriples_ = 0;
  // The number of loaded views that share a predicate with the triples, and
  // are therefore matched against them (unless the limits are exhausted
  // before, see `truncated_`).
  size_t numCandidateViews_ = 0;
  // The number of variable assignments that the matching tried, summed over
  // all candidate views.
  size_t numAssignments_ = 0;
  // The number of replacement plans (scans of views) that were found.
  size_t numReplacementPlans_ = 0;
  // Whether the matching stopped early because it reached the limit of the
  // number of assignments or of replacement plans, possibly before trying all
  // candidate views.
  bool truncated_ = false;
  // The time for the matching, including the creation of the scans.
  std::chrono::microseconds time_{0};

  // Output as json, see `QueryPlanningInfo`.
  friend void to_json(nlohmann::ordered_json& j,
                      const MaterializedViewMatchingInfo& info);
};

// Information about the planning of a query: the time it took and how each
// connected component was planned. Note: The information about the execution
// of the `QueryExecutionTree` (e.g. how much time was spent in which operation)
// is stored in the `RuntimeInformation` class above.
struct QueryPlanningInfo {
  // The time spent during query planning (this does not include the time spent
  // on `IndexScan`s that were executed during the query planning).
  std::chrono::milliseconds timeQueryPlanning = RuntimeInformation::ZERO;
  // The time spent in the query planner alone, that is, without the parsing
  // that precedes it.
  std::chrono::microseconds timeQueryPlanner{0};
  // How each connected component of the query was planned, in the order in
  // which the planner handled them.
  std::vector<ConnectedComponentPlanningInfo> queryPlanning;
  // How the materialized views were matched against each basic graph pattern
  // of the query, in the order in which the planner handled them.
  std::vector<MaterializedViewMatchingInfo> materializedViewMatching;
  /// Output as json. The signature of this function is mandated by the json
  /// library to allow for implicit conversion.
  friend void to_json(nlohmann::ordered_json& j, const QueryPlanningInfo& qpi);
};

#endif  // QLEVER_SRC_ENGINE_OPERATION_RUNTIMEINFORMATION_H
