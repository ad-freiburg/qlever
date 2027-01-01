// Copyright 2019 - 2022, University of Freiburg
// Chair of Algorithms and Data Structures
// Authors: Florian Kramer <kramerf@cs.uni-freiburg.de>
//          Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>
//          Hannah Bast <bast@cs.uni-freiburg.de>

#include "engine/operation/Values.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "engine/CallFixedSize.h"
#include "engine/QueryExecutionTree.h"
#include "index/TripleComponentConversions.h"
#include "parser/TripleComponent.h"
#include "util/Exception.h"
#include "util/HashSet.h"

// ____________________________________________________________________________
Values::Values(QueryExecutionContext* qec, SparqlValues parsedValues)
    : Operation(qec), parsedValues_(std::move(parsedValues)) {
  AD_CONTRACT_CHECK(
      ql::ranges::all_of(parsedValues_._values, [&](const auto& row) {
        return row.size() == parsedValues_._variables.size();
      }));
}

// ____________________________________________________________________________
std::shared_ptr<QueryExecutionTree> makeValuesForSingleValue(
    QueryExecutionContext* qec, Variable variable, TripleComponent value) {
  return ad_utility::makeExecutionTree<Values>(
      qec,
      parsedQuery::SparqlValues{{std::move(variable)}, {{std::move(value)}}});
}

// ____________________________________________________________________________
qlm::string Values::getCacheKeyImpl() const {
  // Write each value with `toCacheKey`, so that different values always give
  // different cache keys.
  //
  // NOTE: The rows are joined with `qlm::StrJoin` and not with
  // `absl::StrJoin`. The latter appends each row with `absl::StrAppend`, which
  // with GCC 13 fills the whole unused capacity of the target string on each
  // call. This takes quadratic time in the number of rows (45 s for 500,000
  // rows).
  auto appendRow = [](std::string* target,
                      const std::vector<TripleComponent>& row) {
    absl::StrAppend(target, "(",
                    absl::StrJoin(row | ql::views::transform(&toCacheKey), " "),
                    ")");
  };
  return qlm::StrCat(
      allocator(), "VALUES (", parsedValues_.variablesToString(), ") { ",
      qlm::StrJoin(allocator(), parsedValues_._values, " ", appendRow), " }");
}

// ____________________________________________________________________________
std::string Values::getDescriptor() const {
  return absl::StrCat("Values with variables ",
                      parsedValues_.variablesToString());
}

// ____________________________________________________________________________
size_t Values::getResultWidth() const {
  return parsedValues_._variables.size();
}

// ____________________________________________________________________________
qlm::vector<ColumnIndex> Values::resultSortedOn() const {
  return qlm::vector<ColumnIndex>{allocator()};
}

// ____________________________________________________________________________
VariableToColumnMap Values::computeVariableToColumnMap() const {
  // we use `unsigned char` instead of `bool` because of the strange
  // specialization of `std::vector<bool>`
  std::vector<unsigned char> colContainsUndef(parsedValues_._variables.size(),
                                              char{0});
  for (const auto& row : parsedValues_._values) {
    for (size_t i = 0; i < row.size(); ++i) {
      unsigned char& isUndef = colContainsUndef.at(i);
      isUndef = static_cast<bool>(isUndef) || row[i].isUndef();
    }
  }
  VariableToColumnMap map{allocator()};
  for (size_t i = 0; i < parsedValues_._variables.size(); i++) {
    using enum ColumnIndexAndTypeInfo::UndefStatus;
    auto undefStatus = static_cast<bool>(colContainsUndef.at(i))
                           ? PossiblyUndefined
                           : AlwaysDefined;
    map[parsedValues_._variables[i]] = ColumnIndexAndTypeInfo{i, undefStatus};
  }
  return map;
}

// ____________________________________________________________________________
float Values::getMultiplicity(size_t col) {
  if (multiplicities_.empty()) {
    computeMultiplicities();
  }
  if (col < multiplicities_.size()) {
    return multiplicities_[col];
  }
  return 1;
}

// ____________________________________________________________________________
uint64_t Values::getSizeEstimateBeforeLimit() {
  return parsedValues_._values.size();
}

// ____________________________________________________________________________
size_t Values::getCostEstimate() { return parsedValues_._values.size(); }

// ____________________________________________________________________________
void Values::computeMultiplicities() {
  if (parsedValues_._variables.empty()) {
    // If there are no variables (and hence no columns), still add one entry to
    // the multiplicities to mark them as computed.
    multiplicities_.resize(1, 1);
    return;
  }
  if (parsedValues_._values.empty()) {
    // If there are variables but no rows, every column gets multiplicity 1 (the
    // general formula below would divide zero rows by zero distinct values).
    multiplicities_.resize(parsedValues_._variables.size(), 1);
    return;
  }
  multiplicities_.resize(parsedValues_._variables.size());
  ad_utility::HashSet<TripleComponent> distinctValues;
  size_t numValues = parsedValues_._values.size();
  for (size_t col = 0; col < parsedValues_._variables.size(); col++) {
    distinctValues.clear();
    for (const auto& valuesTuple : parsedValues_._values) {
      distinctValues.insert(valuesTuple[col]);
    }
    size_t numDistinctValues = distinctValues.size();
    multiplicities_[col] =
        static_cast<float>(numValues) / static_cast<float>(numDistinctValues);
  }
}

// ____________________________________________________________________________
Result Values::computeResult([[maybe_unused]] bool requestLaziness) {
  // Set basic properties of the result table.
  IdTable idTable{getExecutionContext()->getAllocator()};
  idTable.setNumColumns(getResultWidth());

  LocalVocab localVocab{allocator()};

  // Fill the result table using the `writeValues` method below.
  size_t resWidth = getResultWidth();
  ad_utility::callFixedSizeVi(resWidth, [&, self = this](auto width) {
    return self->writeValues<width>(&idTable, &localVocab);
  });
  return {std::move(idTable), resultSortedOn(), std::move(localVocab)};
}

// ____________________________________________________________________________
template <size_t I>
void Values::writeValues(IdTable* idTablePtr, LocalVocab* localVocab) {
  IdTableStatic<I> idTable = std::move(*idTablePtr).toStatic<I>();
  idTable.resize(parsedValues_._values.size());
  size_t rowIdx = 0;
  std::vector<size_t> numLocalVocabPerColumn(idTable.numColumns());
  for (auto& row : parsedValues_._values) {
    // Each `toValueId` below might require a lookup in the vocabulary.
    checkCancellation();
    for (size_t colIdx = 0; colIdx < idTable.numColumns(); colIdx++) {
      const TripleComponent& tc = row[colIdx];
      // TODO<joka921> We don't want to move, but also don't want to
      // unconditionally copy.
      Id id = toValueId(TripleComponent{tc}, getIndex(), *localVocab);
      idTable(rowIdx, colIdx) = id;
      if (id.getDatatype() == Datatype::LocalVocabIndex) {
        ++numLocalVocabPerColumn[colIdx];
      }
    }
    rowIdx++;
  }
  AD_CORRECTNESS_CHECK(rowIdx == parsedValues_._values.size());
  AD_LOG_INFO << "Number of tuples in VALUES clause: " << rowIdx << std::endl;
  AD_LOG_INFO << "Number of entries in local vocabulary per column: "
              << absl::StrJoin(numLocalVocabPerColumn, ", ") << std::endl;
  *idTablePtr = std::move(idTable).toDynamic();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> Values::cloneImpl() const {
  return std::make_unique<Values>(*this);
}
