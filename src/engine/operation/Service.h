// Copyright 2022 - 2023, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Hannah Bast (bast@cs.uni-freiburg.de)
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#ifndef QLEVER_SRC_ENGINE_OPERATION_SERVICE_H
#define QLEVER_SRC_ENGINE_OPERATION_SERVICE_H

#ifndef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

#include "backports/functional.h"
#include "engine/VariableToColumnMap.h"
#include "engine/operation/Operation.h"
#include "parser/BlankNodeAdder.h"
#include "parser/ParsedQuery.h"
#include "util/ContainersWithAllocator.h"
#include "util/LazyJsonParser.h"
#include "util/http/HttpClient.h"

// The SERVICE operation. Sends a query to the remote endpoint specified by the
// service IRI, gets the result as JSON, parses it, and writes it into a result
// table.
//
// TODO: The current implementation works, but is preliminary in several
// respects:
//
// 1. There should be a timeout.
//
// 2. A variable in place of the IRI is not yet supported (see comment in
// `computeResult` for details).
//
// 3. The SERVICE is currently executed *after* the query planning. The
// estimates of the result size, cost, and multiplicities are therefore dummy
// values.
//
class Service : public Operation {
 public:
  // Information on a Sibling operation.
  struct SiblingInfo {
    std::shared_ptr<const Result> precomputedResult_;
    VariableToColumnMap variables_;
    std::string cacheKey_;
  };

 private:
  // The parsed SERVICE clause.
  parsedQuery::Service parsedServiceClause_;

  // The function used to obtain the result from the remote endpoint.
  SendRequestType getResultFunction_;

  // Optional sibling information to be used in `getSiblingValuesClause`.
  std::optional<SiblingInfo> siblingInfo_;

  // Counter to generate fresh ids for each instance of the class.
  static inline std::atomic_uint32_t counter_ = 0;

  // Id that is being used to avoid caching of the result. It is supposed to be
  // unique for every instance of the class.
  uint32_t cacheBreaker_ = counter_++;

 public:
  // Construct from parsed Service clause.
  //
  // NOTE: The third argument is the function used to obtain the result from the
  // remote endpoint. The default is to use `httpUtils::sendHttpOrHttpsRequest`,
  // but in our tests (`ServiceTest`) we use a mock function that does not
  // require a running `HttpServer`.
  Service(QueryExecutionContext* qec, parsedQuery::Service parsedServiceClause,
          SendRequestType getResultFunction = sendHttpOrHttpsRequest);

  // Methods inherited from base class `Operation`.
  std::string getDescriptor() const override;
  size_t getResultWidth() const override;
  qlm::vector<ColumnIndex> resultSortedOn() const override {
    return qlm::vector<ColumnIndex>{allocator()};
  }
  float getMultiplicity(size_t col) override;

 private:
  uint64_t getSizeEstimateBeforeLimit() override;

 public:
  size_t getCostEstimate() override;
  VariableToColumnMap computeVariableToColumnMap() const override;

  // We know nothing about the result at query planning time.
  bool knownEmptyResult() override { return false; }

 private:
  // A SERVICE clause has no children.
  qlm::vector<QueryExecutionTree*> getChildrenImpl() const override {
    return {{}, allocator()};
  }

 public:
  // Convert the given binding to TripleComponent. Blank nodes are resolved via
  // the `blankNodeAdder`, which has to be the same for all bindings of a single
  // SERVICE result, because blank node labels are scoped to the result set they
  // occur in.
  TripleComponent bindingToTripleComponent(
      const nlohmann::json& binding, BlankNodeAdder& blankNodeAdder) const;

  // Create a value for the VALUES-clause used in `getSiblingValuesClause` from
  // id. If the id is of type blank node `std::nullopt` is returned.
  static std::optional<std::string> idToValueForValuesClause(
      const Index& index, Id id, const LocalVocab& localVocab);

  // Given two child-operations of a `Join`-, `OptionalJoin`- or `Minus`
  // operation, this method tries to precompute the result of one if the other
  // one (its sibling) is a `Service` operation. If `rightOnly` is true (used by
  // `OptionalJoin` and `Minus`), only the right operation can be a `Service`.
  // `Sort` and `StripColumns` operations on top of the children are looked
  // through.
  static void precomputeSiblingResult(std::shared_ptr<Operation> left,
                                      std::shared_ptr<Operation> right,
                                      bool rightOnly, bool requestLaziness);

  // Return true if `op` is a `Service`, looking through `Sort` and
  // `StripColumns` like `precomputeSiblingResult`. Then the sibling of `op` may
  // be computed by `precomputeSiblingResult` before the join reads it.
  static bool mayPrecomputeSibling(std::shared_ptr<Operation> op);

  std::optional<std::shared_ptr<QueryExecutionTree>>
  makeTreeWithStrippedColumns(
      const std::set<Variable>& requestedVariables) const override;

 private:
  std::unique_ptr<Operation> cloneImpl() const override;

  // SERVICE queries a remote endpoint and may return different results on
  // successive invocations, so it is non-deterministic by default. It is
  // treated as deterministic (and hence cacheable) iff the runtime parameter
  // `cache-service-results` is enabled, in which case the user guarantees that
  // the remote endpoint returns a stable result. This is kept consistent with
  // `getCacheKeyImpl()`, which also reads the parameter live.
  [[nodiscard]] bool isDeterministicImpl() const override;

  // The string returned by this function is used as cache key.
  qlm::string getCacheKeyImpl() const override;

  // Push down a `VALUES` clause into the body of the SERVICE clause and return
  // it.
  static std::string pushDownValues(std::string_view pattern,
                                    std::string_view values);

  // Return the optimized graph pattern derived from `parsedServiceClause_` and
  // an optional derived sibling.
  std::string getGraphPattern() const;

  // Return the variables of the `SELECT` clause of the query sent to the
  // remote endpoint (`*` if the SERVICE clause has no visible variables).
  std::string getSelectClauseVariables() const;

  // Compute the result using `getResultFunction_` and `siblingInfo_`.
  Result computeResult(bool requestLaziness) override;

  // Read the result from the `response`, which is in QLever's binary format
  // (see `engine/binaryExport/BinaryExport.h`). This is the counterpart of the
  // JSON handling in `computeResultImpl`.
  Result computeBinaryResult(bool requestLaziness,
                             HttpOrHttpsResponse response);

  // Actually compute the result for the function above.
  Result computeResultImpl(bool requestLaziness);

  // Get a VALUES clause that contains the values of the siblingTree's result.
  std::optional<std::string> getSiblingValuesClause() const;

  // Create result for silent fail.
  Result makeNeutralElementResultForSilentFail() const;

  // Check that all visible variables of the SERVICE clause exist in the json
  // object, otherwise throw an error.
  void verifyVariables(const nlohmann::json& head,
                       const ad_utility::LazyJsonParser::Details& gen) const;

  // Throws an error message, providing the first 100 bytes of the result as
  // context.
  [[noreturn]] void throwErrorWithContext(
      std::string_view msg, std::string_view first100,
      std::string_view last100 = ""sv) const;

  // Throws if the IRI is forbidden by the IRI prefix whitelist.
  void throwIfIriNotWhitelisted();

  // Write the given JSON result to the given result object. The `I` is the
  // width of the result table.
  //
  // NOTE: This is similar to `Values::writeValues`, except that we have to
  // parse JSON here and not a VALUES clause.
  // NOTE: The `localVocab` holds the words of the current block only, whereas
  // the `blankNodeAdder` (and thereby the blank nodes) is shared by all blocks,
  // see `computeResultLazily`.
  template <size_t I>
  void writeJsonResult(const std::vector<std::string>& vars,
                       const nlohmann::json& partJson, IdTable* idTable,
                       LocalVocab* localVocab, BlankNodeAdder& blankNodeAdder,
                       size_t& rowIdx);

  // Compute the result lazy as IdTable generator.
  // If the `singleIdTable` flag is set, the result is yielded as one idTable.
  Result::LazyResult computeResultLazily(
      const std::vector<std::string> vars,
      ad_utility::LazyJsonParser::Generator body, bool singleIdTable);

  FRIEND_TEST(ServiceTest, computeResult);
  FRIEND_TEST(ServiceTest, computeResultWrapSubqueriesWithSibling);
  FRIEND_TEST(ServiceTest, precomputeSiblingResultDoesNotWorkWithCaching);
  FRIEND_TEST(ServiceTest, precomputeSiblingResultDoesNotWorkWithLimit);
  FRIEND_TEST(ServiceTest, precomputeSiblingResult);
  FRIEND_TEST(ServiceTest, precomputeSiblingResultWithStripColumns);
  FRIEND_TEST(ServiceTest, pushDownValuesPlacesValuesAtEnd);
  FRIEND_TEST(ServiceTest, siblingValuesClauseSkipsColumnsWithUndef);
};
#else
// In the C++17 mode, the `Service` operation is disabled completely. This dummy
// keeps the calls of its static functions in other operations compiling.
struct Service {
  template <typename... Ts>
  static void precomputeSiblingResult(Ts&&...) {}
  template <typename T>
  static bool mayPrecomputeSibling(T&&) {
    return false;
  }
};
#endif  // QLEVER_REDUCED_FEATURE_SET_FOR_CPP17

#endif  // QLEVER_SRC_ENGINE_OPERATION_SERVICE_H
