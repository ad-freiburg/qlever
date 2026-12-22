//   Copyright 2023, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#ifndef QLEVER_OPERATIONTESTHELPERS_H
#define QLEVER_OPERATIONTESTHELPERS_H

#include <absl/functional/function_ref.h>

#include <chrono>
#include <initializer_list>
#include <memory>
#include <vector>

#include "./AllocatorTestHelpers.h"
#include "./GTestHelpers.h"
#include "./IndexTestHelpers.h"
#include "engine/QueryExecutionTree.h"
#include "engine/operation/Operation.h"
#include "util/ContainersWithAllocator.h"

using namespace std::chrono_literals;

namespace ad_utility::testing {
// Create a `qlm::vector<ColumnIndex>` with the given `columns`, for the sort
// and distinct columns of an operation. The allocator is unimportant in the
// tests, so it defaults to the unlimited test allocator.
inline constexpr auto colIndices =
    [](std::initializer_list<ColumnIndex> columns,
       const qlever::Allocator<ColumnIndex>& allocator = makeAllocator()) {
      return qlm::vector<ColumnIndex>{columns, allocator};
    };

// Build the test index of the `config` twice, once with all six permutations
// and once with only PSO and POS (see `TestIndexConfig::loadAllPermutations`),
// create an operation for each of them via `makeOperation`, and expect that
// both operations compute the same rows (in arbitrary order). Return these
// rows, such that the caller can check that the test is not trivial. Use this
// to test the fallbacks of operations that prefer other permutations.
inline std::vector<std::vector<Id>> expectSameResultWithOnlyPsoAndPos(
    TestIndexConfig config,
    absl::FunctionRef<std::shared_ptr<Operation>(QueryExecutionContext*)>
        makeOperation,
    ad_utility::source_location loc = AD_CURRENT_SOURCE_LOC()) {
  auto trace = generateLocationTrace(loc);
  auto computeRows = [&makeOperation](QueryExecutionContext* qec) {
    Result result = makeOperation(qec)->computeResultOnlyForTesting();
    std::vector<std::vector<Id>> rows;
    for (const auto& row : result.idTableView()) {
      rows.emplace_back(row.begin(), row.end());
    }
    return rows;
  };
  // The patterns can only be built with all six permutations.
  config.usePatterns = false;
  config.loadAllPermutations = true;
  auto expected = computeRows(getQec(config));
  config.loadAllPermutations = false;
  auto actual = computeRows(getQec(std::move(config)));
  EXPECT_THAT(actual, ::testing::UnorderedElementsAreArray(expected));
  return actual;
}
}  // namespace ad_utility::testing

class StallForeverOperation : public Operation {
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return qlm::vector<QueryExecutionTree*>{allocator()};
  }
  qlm::string getCacheKeyImpl() const override {
    return qlm::string{"StallForeverOperation", allocator()};
  }
  std::string getDescriptor() const override {
    return "StallForeverOperationDescriptor";
  }
  size_t getResultWidth() const override { return 0; }
  size_t getCostEstimate() override { return 0; }
  uint64_t getSizeEstimateBeforeLimit() override { return 0; }
  float getMultiplicity([[maybe_unused]] size_t) override { return 0; }
  bool knownEmptyResult() override { return false; }
  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return qlm::vector<ColumnIndex>{allocator()};
  }
  VariableToColumnMap computeVariableToColumnMap() const override {
    return VariableToColumnMap{allocator()};
  }

 public:
  using Operation::Operation;
  // Do-nothing operation that runs for 100ms without computing anything, but
  // which can be cancelled.
  Result computeResult([[maybe_unused]] bool requestLaziness) override {
    auto end = std::chrono::steady_clock::now() + 100ms;
    while (std::chrono::steady_clock::now() < end) {
      checkCancellation();
    }
    throw std::runtime_error{"Loop was not interrupted for 100ms, aborting"};
  }

  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  // _____________________________________________________________________________
  std::unique_ptr<Operation> cloneImpl() const override {
    AD_THROW("Clone not implemented");
  }
};
// _____________________________________________________________________________

// Dummy parent to test recursive application of a function
class ShallowParentOperation : public Operation {
  std::shared_ptr<QueryExecutionTree> child_;

  explicit ShallowParentOperation(std::shared_ptr<QueryExecutionTree> child)
      : Operation{child->getRootOperation()->getExecutionContext()},
        child_{std::move(child)} {}
  qlm::string getCacheKeyImpl() const override {
    return qlm::string{"ParentOperation", allocator()};
  }
  std::string getDescriptor() const override {
    return "ParentOperationDescriptor";
  }
  size_t getResultWidth() const override { return 0; }
  size_t getCostEstimate() override { return 0; }
  uint64_t getSizeEstimateBeforeLimit() override { return 0; }
  float getMultiplicity([[maybe_unused]] size_t) override { return 0; }
  bool knownEmptyResult() override { return false; }
  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return qlm::vector<ColumnIndex>{allocator()};
  }
  VariableToColumnMap computeVariableToColumnMap() const override {
    return VariableToColumnMap{allocator()};
  }
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{child_.get()}, allocator()};
  }

 public:
  template <typename ChildOperation, typename... Args>
  static ShallowParentOperation of(QueryExecutionContext* qec, Args&&... args) {
    return ShallowParentOperation{
        ad_utility::makeExecutionTree<ChildOperation>(qec, args...)};
  }

  Result computeResult([[maybe_unused]] bool requestLaziness) override {
    auto childResult = child_->getResult();
    return {childResult->cloneIdTable(), resultSortedOn(),
            childResult->getSharedLocalVocab()};
  }

  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  // _____________________________________________________________________________
  std::unique_ptr<Operation> cloneImpl() const override {
    AD_THROW("Clone not implemented");
  }
};

// Operation that will throw on `computeResult` for testing.
class AlwaysFailOperation : public Operation {
  std::optional<Variable> variable_ = std::nullopt;

  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return qlm::vector<QueryExecutionTree*>{allocator()};
  }
  qlm::string getCacheKeyImpl() const override {
    // Because this operation always fails, it should never be cached.
    return qlm::string{"AlwaysFailOperationCacheKey", allocator()};
  }
  std::string getDescriptor() const override {
    return "AlwaysFailOperationDescriptor";
  }
  size_t getResultWidth() const override { return 1; }
  size_t getCostEstimate() override { return 0; }
  uint64_t getSizeEstimateBeforeLimit() override { return 0; }
  float getMultiplicity([[maybe_unused]] size_t) override { return 0; }
  bool knownEmptyResult() override { return false; }
  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return {{0}, allocator()};
  }
  VariableToColumnMap computeVariableToColumnMap() const override {
    VariableToColumnMap map{allocator()};
    if (variable_.has_value()) {
      map[variable_.value()] = ColumnIndexAndTypeInfo{
          0, ColumnIndexAndTypeInfo::UndefStatus::AlwaysDefined};
    }
    return map;
  }

 public:
  using Operation::Operation;
  AlwaysFailOperation(QueryExecutionContext* qec, Variable variable)
      : Operation{qec}, variable_{std::move(variable)} {}
  Result computeResult(bool requestLaziness) override {
    if (!requestLaziness) {
      throw std::runtime_error{"AlwaysFailOperation"};
    }
    return {[]() -> Result::Generator {
              throw std::runtime_error{"AlwaysFailOperation"};
              // Required so that the exception only occurs within the generator
              co_return;
            }(),
            resultSortedOn()};
  }

  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  // _____________________________________________________________________________
  std::unique_ptr<Operation> cloneImpl() const override {
    AD_THROW("Clone not implemented");
  }
};

// Lazy operation that will yield a result with a custom generator you can
// provide via the constructor.
class CustomGeneratorOperation : public Operation {
  Result::Generator generator_;
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return qlm::vector<QueryExecutionTree*>{allocator()};
  }
  qlm::string getCacheKeyImpl() const override { AD_FAIL(); }
  std::string getDescriptor() const override {
    return "CustomGeneratorOperationDescriptor";
  }
  size_t getResultWidth() const override { return 0; }
  size_t getCostEstimate() override { return 0; }
  uint64_t getSizeEstimateBeforeLimit() override { return 0; }
  float getMultiplicity([[maybe_unused]] size_t) override { return 0; }
  bool knownEmptyResult() override { return false; }
  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return qlm::vector<ColumnIndex>{allocator()};
  }
  VariableToColumnMap computeVariableToColumnMap() const override {
    return VariableToColumnMap{allocator()};
  }

 public:
  CustomGeneratorOperation(QueryExecutionContext* context,
                           Result::Generator generator)
      : Operation{context}, generator_{std::move(generator)} {}
  Result computeResult(bool requestLaziness) override {
    AD_CONTRACT_CHECK(requestLaziness);
    return {std::move(generator_), resultSortedOn()};
  }

  [[nodiscard]] bool isDeterministicImpl() const override { return true; }

  // _____________________________________________________________________________
  std::unique_ptr<Operation> cloneImpl() const override {
    AD_THROW("Clone not implemented");
  }
};

MATCHER_P(SameTypeId, ptr, "has the same type id") {
  return typeid(*arg) == typeid(*ptr);
}

inline auto IsDeepCopy(const Operation& other) {
  using namespace ::testing;
  return AllOf(
      Address(SameTypeId(&other)),
      AD_PROPERTY(Operation, getChildren, Pointwise(Ne(), other.getChildren())),
      AD_PROPERTY(Operation, getCacheKey, Eq(other.getCacheKey())),
      AD_PROPERTY(Operation, getLimitOffset, Eq(other.getLimitOffset())),
      AD_PROPERTY(Operation, getExternallyVisibleVariableColumns,
                  Eq(other.getExternallyVisibleVariableColumns())),
      AD_PROPERTY(Operation, getResultWidth, Eq(other.getResultWidth())),
      AD_PROPERTY(Operation, getDescriptor, Eq(other.getDescriptor())),
      AD_PROPERTY(Operation, getResultSortedOn, Eq(other.getResultSortedOn())));
}

#endif  // QLEVER_OPERATIONTESTHELPERS_H
