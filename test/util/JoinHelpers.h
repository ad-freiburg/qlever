// Copyright 2022, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Andre Schlegel (November of 2022,
// schlegea@informatik.uni-freiburg.de)

#ifndef QLEVER_TEST_UTIL_JOINHELPERS_H
#define QLEVER_TEST_UTIL_JOINHELPERS_H

#include <algorithm>

#include "../test/util/IdTableHelpers.h"
#include "AllocatorTestHelpers.h"
#include "IndexTestHelpers.h"
#include "engine/CallFixedSize.h"
#include "engine/idTable/IdTable.h"
#include "engine/operation/JoinImpl.h"
#include "index/IdTableUtils.h"
#include "util/Forward.h"
#include "util/Random.h"

/*
 * @brief Join two IdTables using the given join function and return
 * the result.
 *
 * @tparam JOIN_FUNCTION is used to allow the transfer of any type of
 *  lambda function, that could contain a join function. You never have to
 *  actually specify this parameter , just let inference do its job.
 *
 * @param tableA, tableB the tables with their join columns.
 * @param func the function, that will be used for joining the two tables
 *  together. Look into src/engine/operation/Join.h for how it should look like.
 *
 * @returns tableA and tableB joined together in a IdTable.
 */
template <typename JOIN_FUNCTION>
IdTable useJoinFunctionOnIdTables(const IdTableAndJoinColumn& tableA,
                                  const IdTableAndJoinColumn& tableB,
                                  JOIN_FUNCTION func) {
  int resultWidth{static_cast<int>(tableA.idTable.numColumns() +
                                   tableB.idTable.numColumns() - 1)};
  IdTable result{static_cast<size_t>(resultWidth),
                 ad_utility::testing::makeAllocator()};

  // You need to use this special function for executing lambdas. The normal
  // function for functions won't work.
  // Additionally, we need to cast the two size_t, because callFixedSize only
  // takes arrays of int.
  ad_utility::callFixedSize(
      (std::array{static_cast<int>(tableA.idTable.numColumns()),
                  static_cast<int>(tableB.idTable.numColumns()), resultWidth}),
      func, tableA.idTable, tableA.joinColumn, tableB.idTable,
      tableB.joinColumn, &result);

  return result;
}

/*
 * @brief Returns a lambda for calling `Join::hashJoin` via
 *  `ad_utility::callFixedSize`.
 */
inline auto makeHashJoinLambda() {
  return ad_utility::ApplyAsValueIdentity{
      [](auto /*valueIdentityA*/, auto /*valueIdentityB*/,
         auto /*valueIdentityC*/,
         auto&&... args) { return JoinImpl::hashJoin(AD_FWD(args)...); }};
}

/*
 * @brief Returns a lambda for calling `Join::join` via
 *  `ad_utility::callFixedSize`.
 */
inline auto makeJoinLambda() {
  return ad_utility::ApplyAsValueIdentity{
      [](auto /*valueIdentityA*/, auto /*valueIdentityB*/,
         auto /*valueIdentityC*/, const IdTable& a, ColumnIndex jc1,
         const IdTable& b, ColumnIndex jc2, IdTable* result) {
        std::vector<std::optional<Variable>> leftVariables{{Variable{"?x"}}};
        leftVariables.resize(a.numColumns());
        std::vector<std::optional<Variable>> rightVariables{{Variable{"?x"}}};
        rightVariables.resize(b.numColumns());
        auto* qec = ad_utility::testing::getQec();
        auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec, a.clone(), std::move(leftVariables), false, std::vector{jc1});
        auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec, b.clone(), std::move(rightVariables), false, std::vector{jc2});
        std::array<std::array<ColumnIndex, 2>, 1> joinColumns{{{jc1, jc2}}};
        JoinImpl join{qec, leftTree, rightTree, joinColumns, true, false};
        return join.join(a.asStaticView<0>(), b.asStaticView<0>(), result);
      }};
}

/*
 * @brief Returns a lambda for calling `JoinImpl::hashJoinNew` via
 *  `ad_utility::callFixedSize`. Both inputs are passed as fully materialized
 *  `Result`s and the result is requested fully materialized.
 *
 * @param leftIsBuildSide Passed on to `hashJoinNew`.
 */
inline auto makeHashJoinNewLambda(bool leftIsBuildSide) {
  return ad_utility::ApplyAsValueIdentity{
      [leftIsBuildSide](auto /*valueIdentityA*/, auto /*valueIdentityB*/,
                        auto /*valueIdentityC*/, const IdTable& a,
                        ColumnIndex jc1, const IdTable& b, ColumnIndex jc2,
                        IdTable* result) {
        std::vector<std::optional<Variable>> leftVariables{{Variable{"?x"}}};
        leftVariables.resize(a.numColumns());
        std::vector<std::optional<Variable>> rightVariables{{Variable{"?x"}}};
        rightVariables.resize(b.numColumns());
        auto* qec = ad_utility::testing::getQec();
        auto leftTree = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec, a.clone(), std::move(leftVariables), false, std::vector{jc1});
        auto rightTree = ad_utility::makeExecutionTree<ValuesForTesting>(
            qec, b.clone(), std::move(rightVariables), false, std::vector{jc2});
        // The last argument forbids swapping the children, otherwise the
        // column layout of the result would not match the expected one.
        JoinImpl join{qec, leftTree, rightTree, jc1, jc2, true, false};
        auto toResult = [qec](const IdTable& table) {
          return std::make_shared<const Result>(
              table.clone(), qlm::vector<ColumnIndex>{qec->getAllocator()},
              LocalVocab{ad_utility::testing::makeAllocator()});
        };
        Result joinResult =
            join.hashJoinNew(toResult(a), toResult(b), false, leftIsBuildSide);
        *result = joinResult.idTableView().clone();
      }};
}

#endif  // QLEVER_TEST_UTIL_JOINHELPERS_H
