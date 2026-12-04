// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Prashanth Premakumar <prashanthp0703@gmail.com>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/CompactTripleTermScan.h"

#include <absl/strings/str_cat.h>

#include "backports/filesystem.h"
#include "engine/QueryExecutionContext.h"
#include "index/CompactTripleTerms.h"
#include "index/IndexImpl.h"
#include "index/TripleComponentConversions.h"

namespace compact = qlever::compactTerms;

// _____________________________________________________________________________
CompactTripleTermScan::CompactTripleTermScan(
    QueryExecutionContext* qec,
    const std::array<TripleComponent, 3>& components,
    const Variable& termVariable)
    : Operation{qec}, variables_{allocator()} {
  const auto& index = qec->getIndex().getImpl();
  bool missing = false;
  for (size_t i = 0; i < components.size(); ++i) {
    const auto& component = components[i];
    auto text = component.toString();
    absl::StrAppend(&cacheKey_, " ", text.size(), ":", text);
    if (component.isVariable()) {
      auto [it, inserted] = variables_.try_emplace(
          component.getVariable(), makeAlwaysDefinedColumn(termColumn_));
      columns_[i] = it->second.columnIndex_;
      termColumn_ += inserted;
    } else {
      fixed_[i] = toValueId(component, index);
      missing |= !fixed_[i].has_value();
    }
  }
  variables_.emplace(termVariable, makeAlwaysDefinedColumn(termColumn_));
  absl::StrAppend(&cacheKey_, " ", termVariable.name());
  if (missing) {
    return;
  }

  // Determine the candidate range by binary search on the mapped files, so
  // that planning reads O(log n) dictionary rows. A fixed predicate gives a
  // range in the dictionary order (narrowed by a fixed object and subject), a
  // fixed object without a fixed predicate a range in the object order.
  // Otherwise, the whole dictionary is the candidate range.
  const auto& config = index.configurationJson();
  end_ = config.at(compact::countKey).get<size_t>();
  const auto zero = std::views::iota(size_t{0}, end_).begin();
  if (fixed_[1]) {
    const compact::MappedDictionary terms{index.getOnDiskBase(), config};
    auto range = terms.matchingOffsets(*fixed_[1], fixed_[2], fixed_[0]);
    begin_ = range.begin() - zero;
    end_ = range.end() - zero;
  } else if (fixed_[2] && ql::filesystem::exists(index.getOnDiskBase() +
                                                 compact::objectOrderSuffix)) {
    const compact::MappedDictionary terms{index.getOnDiskBase(), config};
    const compact::ObjectOrder order{index.getOnDiskBase(), terms};
    auto range = order.matchingPositions(*fixed_[2]);
    begin_ = range.begin() - zero;
    end_ = range.end() - zero;
    useObjectOrder_ = true;
  }
}

// _____________________________________________________________________________
CompactTripleTermScan::CompactTripleTermScan(const CompactTripleTermScan& other)
    : Operation{other.getExecutionContext()},
      variables_{other.variables_},
      fixed_{other.fixed_},
      columns_{other.columns_},
      termColumn_{other.termColumn_},
      cacheKey_{other.cacheKey_},
      begin_{other.begin_},
      end_{other.end_},
      useObjectOrder_{other.useObjectOrder_} {}

// _____________________________________________________________________________
qlm::string CompactTripleTermScan::getCacheKeyImpl() const {
  return qlm::string{cacheKey_, allocator()};
}

// _____________________________________________________________________________
std::string CompactTripleTermScan::getDescriptor() const {
  return "Compact triple-term scan";
}

// _____________________________________________________________________________
size_t CompactTripleTermScan::getResultWidth() const { return termColumn_ + 1; }

// _____________________________________________________________________________
size_t CompactTripleTermScan::getCostEstimate() { return end_ - begin_; }

// _____________________________________________________________________________
uint64_t CompactTripleTermScan::getSizeEstimateBeforeLimit() {
  return end_ - begin_;
}

// _____________________________________________________________________________
float CompactTripleTermScan::getMultiplicity(size_t) { return 1.0f; }

// _____________________________________________________________________________
bool CompactTripleTermScan::knownEmptyResult() { return begin_ == end_; }

// _____________________________________________________________________________
std::unique_ptr<Operation> CompactTripleTermScan::cloneImpl() const {
  return std::unique_ptr<Operation>{new CompactTripleTermScan{*this}};
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> CompactTripleTermScan::resultSortedOn() const {
  qlm::vector<ColumnIndex> columns{allocator()};
  columns.push_back(termColumn_);
  return columns;
}

// _____________________________________________________________________________
VariableToColumnMap CompactTripleTermScan::computeVariableToColumnMap() const {
  return variables_;
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> CompactTripleTermScan::getChildrenImpl()
    const {
  return qlm::vector<QueryExecutionTree*>{allocator()};
}

// _____________________________________________________________________________
Result CompactTripleTermScan::computeResult(bool /*requestLaziness*/) {
  IdTable result{getResultWidth(), allocator()};
  if (!knownEmptyResult()) {
    const auto& index = getExecutionContext()->getIndex().getImpl();
    const compact::MappedDictionary terms{index.getOnDiskBase(),
                                          index.configurationJson()};
    std::optional<compact::ObjectOrder> order;
    if (useObjectOrder_) {
      order.emplace(index.getOnDiskBase(), terms);
    }

    for (size_t position = begin_; position < end_; ++position) {
      checkCancellation();
      const auto offset = order ? order->offset(position) : position;
      const auto [s, p, o] = terms[offset];
      // The range only matches the fixed components in its sort key. Check the
      // others here, and require equal IDs where a variable is repeated.
      if ((fixed_[0] && s != *fixed_[0]) || (fixed_[2] && o != *fixed_[2]) ||
          (columns_[0] && columns_[0] == columns_[1] && s != p) ||
          (columns_[0] && columns_[0] == columns_[2] && s != o) ||
          (columns_[1] && columns_[1] == columns_[2] && p != o)) {
        continue;
      }
      result.emplace_back();
      auto row = result.numRows() - 1;
      const compact::Components components{s, p, o};
      for (size_t i = 0; i < components.size(); ++i) {
        if (columns_[i]) {
          result(row, *columns_[i]) = components[i];
        }
      }
      // Equal objects are sorted by ordinal in the secondary order as well.
      result(row, termColumn_) = compact::makeId(offset);
    }
  }
  return {std::move(result), resultSortedOn(), LocalVocab{allocator()}};
}
