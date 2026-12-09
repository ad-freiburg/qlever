//   Copyright 2025, University of Freiburg,
//   Chair of Algorithms and Data Structures.
//   Author: Robin Textor-Falconi <textorr@informatik.uni-freiburg.de>

#include "engine/operation/NeutralOptional.h"

#include "engine/QueryExecutionTree.h"

// _____________________________________________________________________________
NeutralOptional::NeutralOptional(QueryExecutionContext* qec,
                                 std::shared_ptr<QueryExecutionTree> tree)
    : Operation{qec}, tree_{std::move(tree)} {}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> NeutralOptional::getChildrenImpl() const {
  return {{tree_.get()}, allocator()};
}

// _____________________________________________________________________________
qlm::string NeutralOptional::getCacheKeyImpl() const {
  return qlm::StrCat(allocator(), "NeutralOptional#", tree_->getCacheKey());
}

// _____________________________________________________________________________
std::string NeutralOptional::getDescriptor() const { return "Optional"; }

// _____________________________________________________________________________
size_t NeutralOptional::getResultWidth() const {
  return tree_->getResultWidth();
}

// _____________________________________________________________________________
ad_utility::Estimate NeutralOptional::getCostEstimate() {
  // Cloning is expensive, so we estimate the cost as the cost of the child.
  // Does not apply to the lazy case.
  return std::max(tree_->getCostEstimate() * 2, ad_utility::Estimate{1});
}

// _____________________________________________________________________________
ad_utility::Estimate NeutralOptional::getSizeEstimateBeforeLimit() {
  return std::max(tree_->getSizeEstimate(), ad_utility::Estimate{1});
}

// _____________________________________________________________________________
float NeutralOptional::getMultiplicity(size_t col) {
  return tree_->getMultiplicity(col);
}

// _____________________________________________________________________________
bool NeutralOptional::knownEmptyResult() { return false; }

// _____________________________________________________________________________
LimitOffsetHandling NeutralOptional::handlesLimitOffset() const {
  return LimitOffsetHandling::FULL;
}

// _____________________________________________________________________________
void NeutralOptional::onLimitOffsetChanged(const LimitOffsetClause& limitOffset,
                                           bool childrenAreExclusivelyOwned) {
  applyLimitOffsetToChild(tree_, limitOffset, childrenAreExclusivelyOwned);
}

// _____________________________________________________________________________
std::unique_ptr<Operation> NeutralOptional::cloneImpl() const {
  return std::make_unique<NeutralOptional>(getExecutionContext(),
                                           tree_->clone());
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> NeutralOptional::resultSortedOn() const {
  return tree_->resultSortedOn();
}

namespace {
// State machine that forwards a lazy result and ensures that at least one row
// is returned when no limit is present.
struct WrapperWithEnsuredRow
    : ad_utility::InputRangeFromGet<Result::IdTableVocabPair> {
  Result::LazyResult originalRange_;
  IdTable rowFallback_;
  std::optional<Result::LazyResult::iterator> iterator_ = std::nullopt;
  bool hasRows_ = false;
  bool done_ = false;

  explicit WrapperWithEnsuredRow(Result::LazyResult originalRange,
                                 IdTable rowFallback)
      : originalRange_{std::move(originalRange)},
        rowFallback_{std::move(rowFallback)} {}

  std::optional<Result::IdTableVocabPair> get() override {
    if (done_) {
      return std::nullopt;
    }
    if (iterator_) {
      ++iterator_.value();
    } else {
      iterator_ = originalRange_.begin();
    }
    if (*iterator_ == originalRange_.end()) {
      done_ = true;
      if (hasRows_) {
        return std::nullopt;
      }
      LocalVocab emptyVocab{rowFallback_.getAllocator()};
      return Result::IdTableVocabPair{std::move(rowFallback_),
                                      std::move(emptyVocab)};
    }
    hasRows_ |= !iterator_.value()->idTable_.empty();
    return std::move(*iterator_.value());
  }
};
}  // namespace

// _____________________________________________________________________________
bool NeutralOptional::singleRowCroppedByLimit() const {
  const auto& limit = getLimitOffset();
  return limit._offset > 0 || limit.limitOrDefault() == 0;
}

// _____________________________________________________________________________
Result NeutralOptional::computeResult(bool requestLaziness) {
  auto childResult = tree_->getResult(requestLaziness);

  IdTable singleRowTable{getResultWidth(), allocator()};
  singleRowTable.push_back(std::vector(getResultWidth(), Id::makeUndefined()));
  if (childResult->isFullyMaterialized()) {
    if (childResult->idTableView().empty()) {
      return {singleRowCroppedByLimit() ? IdTable{getResultWidth(), allocator()}
                                        : std::move(singleRowTable),
              resultSortedOn(), LocalVocab{allocator()}};
    }
    return {childResult->cloneIdTable(cancellationChecker()),
            childResult->sortedBy(), childResult->getSharedLocalVocab()};
  }
  if (singleRowCroppedByLimit()) {
    return {childResult->idTables(), childResult->sortedBy()};
  }
  return {Result::LazyResult{WrapperWithEnsuredRow{childResult->idTables(),
                                                   std::move(singleRowTable)}},
          childResult->sortedBy()};
}

// _____________________________________________________________________________
VariableToColumnMap NeutralOptional::computeVariableToColumnMap() const {
  auto variableColumns = tree_->getVariableColumns();
  // Because the optional operation might not return any rows, and we add
  // placeholder undefined rows in that case, we need to mark all columns as
  // possibly undefined.
  for (ColumnIndexAndTypeInfo& info : variableColumns | ql::views::values) {
    info.mightContainUndef_ = ColumnIndexAndTypeInfo::PossiblyUndefined;
  }
  return variableColumns;
}
