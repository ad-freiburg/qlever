//  Copyright 2024, University of Freiburg,
//                  Chair of Algorithms and Data Structures.
//  Author: Nick Göckel <nick.goeckel@students.uni-freiburg.de>

#include "engine/operation/TextLimit.h"

#include "index/IdTableUtils.h"
#include "util/ChunkedForLoop.h"

// _____________________________________________________________________________
TextLimit::TextLimit(QueryExecutionContext* qec, const size_t limit,
                     std::shared_ptr<QueryExecutionTree> child,
                     const ColumnIndex& textRecordColumn,
                     ql::span<const ColumnIndex> entityColumns,
                     ql::span<const ColumnIndex> scoreColumns)
    : Operation(qec),
      limit_(limit),
      child_(std::move(child)),
      textRecordColumn_(textRecordColumn),
      entityColumns_(entityColumns.begin(), entityColumns.end(), allocator()),
      scoreColumns_(scoreColumns.begin(), scoreColumns.end(), allocator()) {
  AD_CONTRACT_CHECK(child_);
}

// _____________________________________________________________________________
Result TextLimit::computeResult([[maybe_unused]] bool requestLaziness) {
  std::shared_ptr<const Result> childRes = child_->getResult();

  if (limit_ == 0) {
    return {IdTable(childRes->idTableView().numColumns(),
                    getExecutionContext()->getAllocator()),
            resultSortedOn(), childRes->getSharedLocalVocab()};
  }

  IdTable idTable = childRes->cloneIdTable(cancellationChecker());

  // TODO<joka921> Let the SORT class handle this. This requires descending
  // sorting for positive integers though.
  auto compareScores = [this](const auto& lhs, const auto& rhs) {
    size_t lhsScore = 0;
    size_t rhsScore = 0;
    ql::ranges::for_each(scoreColumns_,
                         [&lhs, &rhs, &lhsScore, &rhsScore](const auto& col) {
                           lhsScore += lhs[col].getInt();
                           rhsScore += rhs[col].getInt();
                         });
    if (lhsScore > rhsScore) {
      return 1;
    } else if (lhsScore < rhsScore) {
      return -1;
    }
    return 0;
  };

  auto compareEntities = [this](const auto& lhs, const auto& rhs) {
    auto it =
        ql::ranges::find_if(entityColumns_, [&lhs, &rhs](const auto& col) {
          return lhs[col] < rhs[col] || lhs[col] > rhs[col];
        });

    if (it != entityColumns_.end()) {
      if (lhs[*it] < rhs[*it]) {
        return 1;
      } else {
        return -1;
      }
    }

    return 0;
  };

  IdTableUtils::sort<0>(
      &idTable,
      [this, compareScores, compareEntities](const auto& lhs, const auto& rhs) {
        return compareEntities(lhs, rhs) == 1 ||
               (compareEntities(lhs, rhs) == 0 &&
                (compareScores(lhs, rhs) == 1 ||
                 (compareScores(lhs, rhs) == 0 &&
                  (lhs[textRecordColumn_] > rhs[textRecordColumn_]))));
      },
      sortConfig());

  // Go through the table and add the first n texts for each
  // entity to a new empty table (where n is the limit).
  IdTable resIdTable(idTable.numColumns(),
                     getExecutionContext()->getAllocator());
  size_t currentEntityIndex = 0;
  size_t currentEntityCount = 0;
  bool lastRecordAdded = false;
  ad_utility::chunkedForLoop<ad_utility::CANCELLATION_CHECK_CHUNK_SIZE>(
      0, idTable.numRows(),
      [this, &idTable, &resIdTable, &compareEntities, &currentEntityIndex,
       &currentEntityCount, &lastRecordAdded](size_t i) {
        if (i == 0) {
          resIdTable.push_back(idTable[i]);
          lastRecordAdded = true;
          currentEntityCount = 1;
          // Handle the first row separately to avoid out of bounds access.
          return;
        }
        if (compareEntities(idTable[i], idTable[currentEntityIndex]) != 0) {
          // Case: new entity.
          currentEntityIndex = i;
          currentEntityCount = 1;
        } else if (idTable[i][textRecordColumn_] !=
                   idTable[i - 1][textRecordColumn_]) {
          // Case: new text record.
          if (currentEntityCount >= limit_) {
            // Case: new text record and reached the limit.
            // If we reached the limit we do not add the row to the result
            // table.
            lastRecordAdded = false;
            return;
          } else {
            // Case: new text record but limit not reached yet.
            ++currentEntityCount;
          }
        } else if (!lastRecordAdded) {
          // Case: the text record is the same as the last one but we didn't
          // add the last one to the result table because we reached the limit.
          // So we do not add this row to the result table either.
          return;
        }
        // If the we don't have a new text record we don't have to increase the
        // counter but we still add the row to the result table.
        resIdTable.push_back(idTable[i]);
        lastRecordAdded = true;
      },
      cancellationChecker());

  return {std::move(resIdTable), resultSortedOn(),
          childRes->getSharedLocalVocab()};
}

// _____________________________________________________________________________
VariableToColumnMap TextLimit::computeVariableToColumnMap() const {
  return child_->getVariableColumns();
}

// _____________________________________________________________________________
size_t TextLimit::getResultWidth() const { return child_->getResultWidth(); }

// _____________________________________________________________________________
ad_utility::Estimate TextLimit::getCostEstimate() {
  double sizeChild = child_->getSizeEstimate().toDouble();
  return ad_utility::Estimate::fromDouble(sizeChild +
                                          log2(sizeChild) * sizeChild);
}

// _____________________________________________________________________________
Variable TextLimit::getTextRecordVariable() const {
  return child_->getVariableAndInfoByColumnIndex(textRecordColumn_).first;
}

// _____________________________________________________________________________
std::vector<Variable> TextLimit::getEntityVariables() const {
  std::vector<Variable> entityVars;
  for (auto col : entityColumns_) {
    entityVars.push_back(child_->getVariableAndInfoByColumnIndex(col).first);
  }
  return entityVars;
}

// _____________________________________________________________________________
std::vector<Variable> TextLimit::getScoreVariables() const {
  std::vector<Variable> scoreVars;
  for (auto col : scoreColumns_) {
    scoreVars.push_back(child_->getVariableAndInfoByColumnIndex(col).first);
  }
  return scoreVars;
}

// _____________________________________________________________________________
ad_utility::Estimate TextLimit::getSizeEstimateBeforeLimit() {
  return child_->getSizeEstimate();
}

// _____________________________________________________________________________
qlm::vector<ColumnIndex> TextLimit::resultSortedOn() const {
  return entityColumns_;
}

// _____________________________________________________________________________
std::string TextLimit::getDescriptor() const {
  std::ostringstream os;
  os << "TextLimit with limit: " << limit_;
  return os.str();
}

// _____________________________________________________________________________
qlm::string TextLimit::getCacheKeyImpl() const {
  qlm::ostringstream os{allocator()};
  os << "TEXT LIMIT: " << " with n: " << limit_
     << ", with child: " << child_->getCacheKey()
     << " and ColumnIndices: " << textRecordColumn_ << ", {";
  for (const auto& column : entityColumns_) {
    os << column << ", ";
  }
  os.seekp(-2, std::ostringstream::cur);
  os << "}, {";
  for (const auto& column : scoreColumns_) {
    os << column << ", ";
  }
  os << "}";
  return std::move(os).str();
}

// _____________________________________________________________________________
std::unique_ptr<Operation> TextLimit::cloneImpl() const {
  return std::make_unique<TextLimit>(_executionContext, limit_, child_->clone(),
                                     textRecordColumn_, entityColumns_,
                                     scoreColumns_);
}
