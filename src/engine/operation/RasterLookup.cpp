// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Tanmay Garg <gargt@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include "engine/operation/RasterLookup.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>

#include "backports/span.h"
#include "engine/QueryExecutionTree.h"
#include "engine/filterFacts/Recognizers.h"
#include "engine/raster/RasterFile.h"
#include "global/Constants.h"
#include "global/Id.h"
#include "index/ExportIds.h"
#include "index/Index.h"
#include "parser/RasterQuery.h"
#include "rdfTypes/LiteralOrIri.h"
#include "util/ChunkedForLoop.h"
#include "util/Exception.h"
#include "util/Generators.h"
#include "util/HashMap.h"
#include "util/HashSet.h"
#include "util/OverloadCallOperator.h"
#include "util/ParseException.h"

namespace {

// Return the pixels under `geometry` with their values in `options.bands_`.
// The geometry is either a point stored in the `Id` itself or a WKT literal
// from the vocabulary or `localVocab`, as in `GeoPointOrWktValueGetter`. All
// other `Id`s give no pixels. The time to fetch a WKT literal is added to
// `timeFetchingGeometries`.
qlever::raster::PixelTable lookupPixels(
    qlever::raster::RasterFile& rasterFile,
    const qlever::raster::LookupOptions& options, Id geometry,
    const Index& index, const LocalVocab& localVocab,
    const qlm::Allocator<char>& allocator,
    ad_utility::Timer::Duration& timeFetchingGeometries) {
  auto noPixels = [&]() {
    return qlever::raster::PixelTable(options.bands_.size(), allocator);
  };
  using enum Datatype;
  switch (geometry.getDatatype()) {
    case GeoPoint:
      return rasterFile.lookupPoint(geometry.getGeoPoint(), options, allocator);
    case VocabIndex:
    case LocalVocabIndex:
    case SecondaryVocabIndex: {
      ad_utility::Timer timer{ad_utility::Timer::Started};
      auto literalOrIri = ql::exportIds::getLiteralOrIriFromVocabIndex(
          index.getImpl(), geometry, localVocab);
      if (literalOrIri.isLiteral() && literalOrIri.hasDatatype() &&
          literalOrIri.getDatatype() == GEO_WKT_LITERAL) {
        std::string wktLiteral = literalOrIri.toStringRepresentation();
        timeFetchingGeometries += timer.value();
        return rasterFile.lookupGeometry(wktLiteral, options, allocator);
      }
      return noPixels();
    }
    // No `default`, so that a new `Datatype` makes the compiler warn here.
    case Bool:
    case Int:
    case Double:
    case Date:
    case Undefined:
    case TextRecordIndex:
    case WordVocabIndex:
    case BlankNodeIndex:
    case EncodedVal:
    case TripleTermIndex:
      return noPixels();
  }
  AD_FAIL();
}

// The number of cells that are written between two cancellation checks.
constexpr size_t CHUNK_SIZE = 10'000;

// A lazy result hands out its rows once it has collected at least this many.
// The rows of one geometry are never split, so a chunk can be larger.
constexpr size_t MIN_ROWS_PER_CHUNK = 100'000;

using qlever::raster::valueToId;

// The name of the raster in a row of a variable dataset: the content of a
// literal, or the name in a dataset IRI. Nothing for other `Id`s (UNDEF,
// numbers, IRIs outside the namespace, ...).
std::optional<std::string> datasetName(Id dataset, const Index& index,
                                       const LocalVocab& localVocab) {
  std::optional<ql::exportIds::LiteralOrIri> value =
      ql::exportIds::idToLiteralOrIri(index.getImpl(), dataset, localVocab,
                                      /*skipEncodedValues=*/true);
  if (!value.has_value()) {
    return std::nullopt;
  }
  if (value->isLiteral()) {
    return std::string{value->getContent()};
  }
  try {
    return parsedQuery::extractRasterDatasetName(value->getIri());
  } catch (const parsedQuery::RasterException&) {
    return std::nullopt;
  }
}

// The file of the dataset `name`. An unknown dataset is a mistake in the query
// or the data, and `rasterFilePath` does not know about SPARQL, so its error is
// converted.
std::string findRasterFile(std::string_view name) {
  try {
    return qlever::raster::rasterFilePath(name);
  } catch (const std::runtime_error& error) {
    throw InvalidSparqlQueryException(error.what());
  }
}

// Open the raster file at `path` and check that it has all `bands`, which is
// only known once the file is open. `name` is the dataset for the error.
qlever::raster::RasterFile openRasterFile(const std::string& path,
                                          std::string_view name,
                                          ql::span<const int> bands) {
  qlever::raster::RasterFile rasterFile{path};
  for (int band : bands) {
    if (band > rasterFile.numBands()) {
      throw InvalidSparqlQueryException(
          absl::StrCat("The raster \"", name, "\" has ", rasterFile.numBands(),
                       " band(s), but band ", band, " was requested"));
    }
  }
  return rasterFile;
}

// The numbers of `bands`, separated by spaces, for example "1 3".
std::string bandNumbers(
    const std::vector<RasterLookupConfiguration::Band>& bands) {
  return absl::StrJoin(bands, " ", [](std::string* out, const auto& band) {
    absl::StrAppend(out, band.number_);
  });
}

// Return the rules of the bands that have one, for example
// " band 2 allows (35, 60]". The numbers are written in full, because `StrCat`
// keeps only 6 digits.
std::string bandRules(
    const std::vector<RasterLookupConfiguration::Band>& bands) {
  std::string result;
  for (const RasterLookupConfiguration::Band& band : bands) {
    if (!band.allowedValues_.has_value()) {
      continue;
    }
    absl::StrAppend(&result, " band ", band.number_, " allows");
    for (const qlever::raster::ValueRange& range :
         band.allowedValues_.value().ranges_) {
      absl::StrAppend(
          &result,
          absl::StrFormat(" %c%.17g, %.17g%c", range.includesLower_ ? '[' : '(',
                          range.lower_, range.upper_,
                          range.includesUpper_ ? ']' : ')'));
    }
    if (band.allowedValues_.value().allowsNaN_) {
      absl::StrAppend(&result, " or NaN");
    }
  }
  return result;
}

// Return `duration` in whole milliseconds, which `addDetail` accepts.
std::chrono::milliseconds milliseconds(ad_utility::Timer::Duration duration) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(duration);
}

// Add `statistics` to the details of `runtimeInfo`, with times in
// milliseconds. The two counts of lookups are always added. The details of the
// point or shape lookups are only added if there was at least one such lookup,
// the time to grow the geometries only if the lookup has a radius, and the
// work that a FILTER saved only if a band has allowed values from a FILTER.
void addStatisticsToDetails(RuntimeInformation& runtimeInfo,
                            const qlever::raster::LookupStatistics& statistics,
                            bool hasRadius, bool hasFilter) {
  runtimeInfo.addDetail("num-point-lookups", statistics.numPointLookups_);
  runtimeInfo.addDetail("num-shape-lookups", statistics.numShapeLookups_);
  if (statistics.numPointLookups_ > 0) {
    runtimeInfo.addDetail("time-point-lookups",
                          milliseconds(statistics.timePointLookups_));
  }
  if (statistics.numShapeLookups_ > 0) {
    runtimeInfo.addDetail("time-parsing-geometries",
                          milliseconds(statistics.timeParsingGeometries_));
    runtimeInfo.addDetail("time-projecting-geometries",
                          milliseconds(statistics.timeProjectingGeometries_));
    if (hasRadius) {
      runtimeInfo.addDetail("time-growing-geometries",
                            milliseconds(statistics.timeGrowingGeometries_));
    }
    runtimeInfo.addDetail("num-window-pixels", statistics.numWindowPixels_);
    runtimeInfo.addDetail("time-drawing-masks",
                          milliseconds(statistics.timeDrawingMasks_));
    runtimeInfo.addDetail("time-reading-pixels",
                          milliseconds(statistics.timeReadingPixels_));
    runtimeInfo.addDetail("num-pixels-inside-geometry",
                          statistics.numPixelsInsideGeometry_);
    runtimeInfo.addDetail("time-collecting-pixels",
                          milliseconds(statistics.timeCollectingPixels_));
    runtimeInfo.addDetail("time-converting-centers",
                          milliseconds(statistics.timeConvertingCenters_));
    runtimeInfo.addDetail(
        "time-converting-centers-exactly",
        milliseconds(statistics.timeConvertingCentersExactly_));
    runtimeInfo.addDetail("num-centers-converted-exactly",
                          statistics.numCentersConvertedExactly_);
    runtimeInfo.addDetail("num-center-conversion-calls",
                          statistics.numCenterConversionCalls_);
    runtimeInfo.addDetail("num-centers-interpolated",
                          statistics.numCentersInterpolated_);
    runtimeInfo.addDetail("num-cells-too-inaccurate",
                          statistics.numCellsTooInaccurate_);
  }
  if (hasFilter) {
    runtimeInfo.addDetail("num-pixels-skipped-by-filter",
                          statistics.numPixelsSkippedByFilter_);
    if (statistics.numShapeLookups_ > 0) {
      runtimeInfo.addDetail("num-shapes-skipped-by-filter",
                            statistics.numShapesSkippedByFilter_);
    }
  }
}

// Return the values that `comparison` allows, for example `(35, inf]` for
// `?x > 35`. The infinite ends are included, because `inf > 35` is true in a
// FILTER.
qlever::raster::ValueRange toValueRange(
    const filterFacts::VariableComparison& comparison) {
  using enum valueIdComparators::Comparison;
  double number = comparison.number_;
  qlever::raster::ValueRange range;
  switch (comparison.op_) {
    case LT:
      range.upper_ = number;
      range.includesUpper_ = false;
      break;
    case LE:
      range.upper_ = number;
      break;
    case EQ:
      range.lower_ = number;
      range.upper_ = number;
      break;
    case GE:
      range.lower_ = number;
      break;
    case GT:
      range.lower_ = number;
      range.includesLower_ = false;
      break;
    case NE:
      // A `VariableComparisonDisjunction` never contains `!=`.
      AD_FAIL();
  }
  return range;
}

// Return whether `range` contains no value, like `(3, 3]` or `[5, 4]`.
bool isEmpty(const qlever::raster::ValueRange& range) {
  return range.lower_ > range.upper_ ||
         (range.lower_ == range.upper_ &&
          !(range.includesLower_ && range.includesUpper_));
}

// Return the values that lie in both `a` and `b`, or `std::nullopt` if there
// are none. An end is included if every range that ends there includes it.
std::optional<qlever::raster::ValueRange> intersectValueRanges(
    const qlever::raster::ValueRange& a, const qlever::raster::ValueRange& b) {
  qlever::raster::ValueRange result;
  result.lower_ = std::max(a.lower_, b.lower_);
  result.includesLower_ = (a.lower_ < result.lower_ || a.includesLower_) &&
                          (b.lower_ < result.lower_ || b.includesLower_);
  result.upper_ = std::min(a.upper_, b.upper_);
  result.includesUpper_ = (a.upper_ > result.upper_ || a.includesUpper_) &&
                          (b.upper_ > result.upper_ || b.includesUpper_);
  if (isEmpty(result)) {
    return std::nullopt;
  }
  return result;
}

// Return the values that lie in none of `ranges` (except NaN), as a list of
// ranges. For example, it returns `[-inf, 3) (3, 5) (5, inf]` for
// `[3, 3] [5, 5]`.
std::vector<qlever::raster::ValueRange> complementOfRanges(
    std::vector<qlever::raster::ValueRange> ranges) {
  using qlever::raster::ValueRange;
  // Sort by the lower end. At the same number, an included end comes first.
  ql::ranges::sort(ranges, [](const ValueRange& a, const ValueRange& b) {
    if (a.lower_ != b.lower_) {
      return a.lower_ < b.lower_;
    }
    return a.includesLower_ && !b.includesLower_;
  });
  // The next gap starts at `-inf`, which is included.
  ValueRange gap;
  std::vector<ValueRange> result;
  for (const ValueRange& range : ranges) {
    // The gap ends where `range` starts.
    gap.upper_ = range.lower_;
    gap.includesUpper_ = !range.includesLower_;
    if (!isEmpty(gap)) {
      result.push_back(gap);
    }
    // The next gap starts where `range` ends, unless an earlier range ends
    // later. For example, `[2, 3]` ends inside `[1, 5]`.
    bool reachesFurther = range.upper_ > gap.lower_ ||
                          (range.upper_ == gap.lower_ && range.includesUpper_ &&
                           gap.includesLower_);
    if (reachesFurther) {
      gap.lower_ = range.upper_;
      gap.includesLower_ = !range.includesUpper_;
    }
  }
  // The last gap ends at `inf`, which is included.
  gap.upper_ = std::numeric_limits<double>::infinity();
  gap.includesUpper_ = true;
  if (!isEmpty(gap)) {
    result.push_back(gap);
  }
  return result;
}

// Return the values in at least one of `ranges` as a sorted list of ranges
// that do not overlap. For example, `[-inf, 10) (5, inf]` becomes
// `[-inf, inf]`. Then the same values always give the same list, and
// intersecting a list with itself gives it back unchanged.
std::vector<qlever::raster::ValueRange> mergeRanges(
    std::vector<qlever::raster::ValueRange> ranges) {
  // The gaps between the gaps are the merged ranges, because the complement is
  // always sorted and without overlaps.
  return complementOfRanges(complementOfRanges(std::move(ranges)));
}

// Return the values that `disjunction` allows, which are those in at least one
// range of its comparisons. If it is negated, return the values in none of
// these ranges and NaN, because a negated comparison like `NaN != 3` is true
// for NaN.
qlever::raster::AllowedValues toAllowedValues(
    const filterFacts::VariableComparisonDisjunction& disjunction) {
  qlever::raster::AllowedValues result;
  for (const filterFacts::VariableComparison& comparison :
       disjunction.comparisons_) {
    result.ranges_.push_back(toValueRange(comparison));
  }
  // A complement is already sorted and without overlaps.
  if (disjunction.isNegated_) {
    result.ranges_ = complementOfRanges(std::move(result.ranges_));
    result.allowsNaN_ = true;
  } else {
    result.ranges_ = mergeRanges(std::move(result.ranges_));
  }
  return result;
}

// Return the values that both `allowedValues` and `newValues` allow. A band
// without a rule (`std::nullopt`) allows every value.
qlever::raster::AllowedValues intersectAllowedValues(
    const std::optional<qlever::raster::AllowedValues>& allowedValues,
    const qlever::raster::AllowedValues& newValues) {
  if (!allowedValues.has_value()) {
    return newValues;
  }
  qlever::raster::AllowedValues result;
  for (const qlever::raster::ValueRange& allowed :
       allowedValues.value().ranges_) {
    for (const qlever::raster::ValueRange& added : newValues.ranges_) {
      if (auto both = intersectValueRanges(allowed, added)) {
        result.ranges_.push_back(both.value());
      }
    }
  }
  result.allowsNaN_ = allowedValues.value().allowsNaN_ && newValues.allowsNaN_;
  return result;
}

// Return `range` as a readable condition on `name`, for example `?x = 3`,
// `?x > 35` or `30 < ?x <= 50`. An infinite end is left out, because it is no
// bound.
std::string describeRange(std::string_view name,
                          const qlever::raster::ValueRange& range) {
  constexpr double inf = std::numeric_limits<double>::infinity();
  if (range.lower_ == range.upper_) {
    return absl::StrFormat("%s = %g", name, range.lower_);
  }
  if (range.lower_ == -inf && range.upper_ == inf) {
    return absl::StrCat(name, " is a number");
  }
  if (range.upper_ == inf) {
    return absl::StrFormat("%s %s %g", name, range.includesLower_ ? ">=" : ">",
                           range.lower_);
  }
  std::string upper = absl::StrFormat(
      "%s %s %g", name, range.includesUpper_ ? "<=" : "<", range.upper_);
  if (range.lower_ == -inf) {
    return upper;
  }
  return absl::StrFormat("%g %s %s", range.lower_,
                         range.includesLower_ ? "<=" : "<", upper);
}

// Return `ranges` as a readable condition on `name`, for example
// `?x in {1, 4}` or `(?x < 5 or ?x > 40)`. With `isNegated`, return the
// opposite condition, for example `?x not in {1, 4}`.
std::string describeValues(
    std::string_view name,
    const std::vector<qlever::raster::ValueRange>& ranges, bool isNegated) {
  using qlever::raster::ValueRange;
  if (ql::ranges::all_of(ranges, [](const ValueRange& range) {
        return range.lower_ == range.upper_;
      })) {
    if (ranges.size() == 1) {
      return absl::StrFormat("%s %s %g", name, isNegated ? "!=" : "=",
                             ranges.front().lower_);
    }
    auto formatValue = [](std::string* out, const ValueRange& range) {
      absl::StrAppendFormat(out, "%g", range.lower_);
    };
    return absl::StrCat(name, isNegated ? " not in {" : " in {",
                        absl::StrJoin(ranges, ", ", formatValue), "}");
  }
  auto formatRange = [name](std::string* out, const ValueRange& range) {
    out->append(describeRange(name, range));
  };
  std::string text = absl::StrJoin(ranges, " or ", formatRange);
  if (isNegated) {
    return absl::StrCat("not (", text, ")");
  }
  return ranges.size() > 1 ? absl::StrCat("(", text, ")") : text;
}

// Return `allowedValues` as a readable condition on `name`. A rule that allows
// NaN comes from a negation like `?x NOT IN (1, 4)`, so it is described by the
// values it leaves out, which are fewer.
std::string describeRule(std::string_view name,
                         const qlever::raster::AllowedValues& allowedValues) {
  if (allowedValues.allowsNaN_) {
    return describeValues(name, complementOfRanges(allowedValues.ranges_),
                          true);
  }
  return describeValues(name, allowedValues.ranges_, false);
}

}  // namespace

// _____________________________________________________________________________
RasterLookup::RasterLookup(QueryExecutionContext* qec,
                           std::shared_ptr<QueryExecutionTree> subtree,
                           RasterLookupConfiguration config)
    : Operation(qec), subtree_(std::move(subtree)), config_(std::move(config)) {
  // Mistakes in the query, reported as an invalid query (HTTP 400) instead of
  // as a failed internal check later on.
  // The variables that are read must be bound by the child.
  auto checkBoundVariable = [this](const Variable& variable,
                                   std::string_view role) {
    if (!subtree_->getVariableColumnOrNullopt(variable).has_value()) {
      throw InvalidSparqlQueryException(absl::StrCat(
          "The ", role, " variable ", variable.name(),
          " of the raster lookup is not bound by the pattern inside the "
          "SERVICE"));
    }
  };
  checkBoundVariable(config_.geometry_, "geometry");
  if (const auto* variable = std::get_if<Variable>(&config_.dataset_)) {
    checkBoundVariable(*variable, "dataset");
  }
  // The variables of the new columns must be unbound and all different.
  ad_utility::HashSet<Variable> newVariables;
  auto checkNewVariable = [this, &newVariables](const Variable& variable,
                                                std::string_view role) {
    if (subtree_->getVariableColumnOrNullopt(variable).has_value()) {
      throw InvalidSparqlQueryException(absl::StrCat(
          "The ", role, " variable ", variable.name(),
          " of the raster lookup is already bound by the pattern inside the "
          "SERVICE"));
    }
    if (!newVariables.insert(variable).second) {
      throw InvalidSparqlQueryException(
          absl::StrCat("The variable ", variable.name(),
                       " is used more than once in the raster lookup"));
    }
  };
  for (const RasterLookupConfiguration::Band& band : config_.bands_) {
    checkNewVariable(band.variable_, "band");
  }
  if (config_.center_.has_value()) {
    checkNewVariable(config_.center_.value(), "center");
  }

  // The files of a variable dataset are only found per row, see
  // `computeResult`.
  if (const auto* name = std::get_if<std::string>(&config_.dataset_)) {
    path_ = findRasterFile(*name);
  }
}

// _____________________________________________________________________________
size_t RasterLookup::getResultWidth() const {
  // One column per band, and the center column if it is wanted.
  return subtree_->getResultWidth() + config_.bands_.size() +
         (config_.center_.has_value() ? 1 : 0);
}

// _____________________________________________________________________________
VariableToColumnMap RasterLookup::computeVariableToColumnMap() const {
  // The columns of the child stay where they are, the new ones are appended.
  VariableToColumnMap variableColumns = subtree_->getVariableColumns();
  auto addColumn = [&variableColumns](const Variable& variable,
                                      ColumnIndexAndTypeInfo columnInfo) {
    bool isNew = variableColumns.insert({variable, columnInfo}).second;
    AD_CORRECTNESS_CHECK(isNew);
  };
  ColumnIndex firstBandColumn = subtree_->getResultWidth();
  // A pixel is returned if at least one band has a value there, so with
  // several bands, a band can be UNDEF.
  bool bandsAlwaysDefined = config_.bands_.size() == 1;
  for (size_t bandIndex = 0; bandIndex < config_.bands_.size(); ++bandIndex) {
    ColumnIndex column = firstBandColumn + bandIndex;
    addColumn(config_.bands_[bandIndex].variable_,
              bandsAlwaysDefined ? makeAlwaysDefinedColumn(column)
                                 : makePossiblyUndefinedColumn(column));
  }
  if (config_.center_.has_value()) {
    addColumn(config_.center_.value(),
              makeAlwaysDefinedColumn(firstBandColumn + config_.bands_.size()));
  }
  return variableColumns;
}

// _____________________________________________________________________________
qlm::vector<QueryExecutionTree*> RasterLookup::getChildrenImpl() const {
  return {{subtree_.get()}, allocator()};
}

// _____________________________________________________________________________
std::string RasterLookup::getDescriptor() const {
  std::string dataset =
      std::visit(ad_utility::OverloadCallOperator{
                     [](const std::string& name) { return name; },
                     [](const Variable& variable) { return variable.name(); }},
                 config_.dataset_);
  // The rules from a FILTER, for example ` where ?x > 35 and ?y in {1, 4}`.
  std::vector<std::string> conditions;
  for (const RasterLookupConfiguration::Band& band : config_.bands_) {
    if (band.allowedValues_.has_value()) {
      conditions.push_back(
          describeRule(band.variable_.name(), band.allowedValues_.value()));
    }
  }
  std::string where =
      conditions.empty()
          ? ""
          : absl::StrCat(" where ", absl::StrJoin(conditions, " and "));
  return absl::StrCat("RasterLookup ", dataset, " bands ",
                      bandNumbers(config_.bands_), where,
                      config_.radius_.has_value()
                          ? absl::StrCat(" radius ", config_.radius_.value())
                          : "");
}

// _____________________________________________________________________________
qlm::string RasterLookup::getCacheKeyImpl() const {
  // Column numbers instead of variable names, so that renaming a variable
  // keeps the key. The names of the new columns do not change the result, but
  // the order of the bands does. A name is quoted, so that it never looks like
  // a column.
  std::string dataset = std::visit(
      ad_utility::OverloadCallOperator{
          [](const std::string& name) {
            return absl::StrCat("dataset \"", name, "\"");
          },
          [this](const Variable& variable) {
            return absl::StrCat("dataset column ",
                                subtree_->getVariableColumn(variable));
          }},
      config_.dataset_);
  return qlm::StrCat(
      allocator(), "RASTER LOOKUP ", dataset, " bands ",
      bandNumbers(config_.bands_), bandRules(config_.bands_),
      // Full precision, because `StrCat` keeps only 6 digits
      // of a `double`.
      config_.radius_.has_value()
          ? absl::StrFormat(" radius %.17g", config_.radius_.value())
          : "",
      " geometry column ", subtree_->getVariableColumn(config_.geometry_),
      config_.center_.has_value() ? " with center" : "",
      // Only with centers, because the accuracy changes nothing else.
      config_.center_.has_value() &&
              config_.centerAccuracy_ == qlever::raster::CenterAccuracy::EXACT
          ? " exact"
          : "",
      "\n", subtree_->getCacheKey());
}

// _____________________________________________________________________________
std::unique_ptr<Operation> RasterLookup::cloneImpl() const {
  // Copying keeps `path_`, so it is not looked up again. The subtree is
  // cloned, so that the copy does not share it.
  auto copy = std::make_unique<RasterLookup>(*this);
  copy->subtree_ = subtree_->clone();
  return copy;
}

// _____________________________________________________________________________
std::optional<std::shared_ptr<QueryExecutionTree>>
RasterLookup::getUpdatedQueryExecutionTreeWithFilterFactsApplied(
    const std::vector<filterFacts::Conjunct>& conjuncts) const {
  // Each condition on a band variable narrows the rule of that band. The bands
  // are copied, because this lookup itself does not change.
  std::vector<RasterLookupConfiguration::Band> bands = config_.bands_;
  for (const filterFacts::Conjunct& conjunct : conjuncts) {
    auto disjunction =
        filterFacts::recognizeVariableComparisonDisjunction(conjunct);
    if (!disjunction.has_value()) {
      continue;
    }
    // All comparisons of the disjunction have the same variable.
    const Variable& variable = disjunction->comparisons_.front().variable_;
    for (RasterLookupConfiguration::Band& band : bands) {
      if (band.variable_ == variable) {
        band.allowedValues_ = intersectAllowedValues(
            band.allowedValues_, toAllowedValues(disjunction.value()));
      }
    }
  }
  // Nothing changes if no condition was on a band, or if this lookup already
  // has these rules, for example when the same FILTER is built again.
  if (bands == config_.bands_) {
    return std::nullopt;
  }
  RasterLookupConfiguration config = config_;
  config.bands_ = std::move(bands);
  return ad_utility::makeExecutionTree<RasterLookup>(
      getExecutionContext(), subtree_, std::move(config));
}

// _____________________________________________________________________________
uint64_t RasterLookup::getSizeEstimateBeforeLimit() {
  // A point gives at most one row, a polygon often many. Without the size of
  // the polygons, assume one row per input row.
  return subtree_->getSizeEstimate();
}

// _____________________________________________________________________________
size_t RasterLookup::getCostEstimate() {
  // Linear in the number of rows that are produced.
  return subtree_->getCostEstimate() + getSizeEstimateBeforeLimit();
}

// _____________________________________________________________________________
float RasterLookup::getMultiplicity(size_t col) {
  // The new columns, like the one of BIND.
  if (col >= subtree_->getResultWidth()) {
    return 1;
  }
  return subtree_->getMultiplicity(col);
}

// _____________________________________________________________________________
bool RasterLookup::knownEmptyResult() { return subtree_->knownEmptyResult(); }

// _____________________________________________________________________________
qlm::vector<ColumnIndex> RasterLookup::resultSortedOn() const {
  // The pixels of each input row are appended right after each other and the
  // input rows keep their order, so the sorting of the child is kept.
  // `computeResult` must keep this order, also if it ever runs in parallel.
  return subtree_->resultSortedOn();
}

// _____________________________________________________________________________
Result RasterLookup::computeResult(bool requestLaziness) {
  std::shared_ptr<const Result> subResult = subtree_->getResult();
  // Look up all input rows. With laziness, `handOut` is called with the rows
  // collected so far whenever there are enough of them. The rows that are left
  // at the end are returned.
  auto lookUpAllRows = [this, subResult, requestLaziness](
                           std::function<void(Result::IdTableVocabPair)>
                               handOut) {
    const IdTableView<0>& input = subResult->idTableView();
    IdTable output{getResultWidth(), allocator()};
    // The pixel values and centers are stored in the `Id`s themselves, so the
    // words of the child are all that the result needs.
    LocalVocab localVocab = subResult->getCopyOfLocalVocab();

    if (!input.empty()) {
      ColumnIndex geometryColumn =
          subtree_->getVariableColumn(config_.geometry_);
      // Every row is looked up with these options.
      qlever::raster::LookupOptions options;
      // The parser already checked that each number is at least 1. A band
      // without a rule from a FILTER adds `std::nullopt`.
      for (const RasterLookupConfiguration::Band& band : config_.bands_) {
        options.bands_.push_back(band.number_);
        options.allowedValuesPerBand_.push_back(band.allowedValues_);
      }
      options.radius_ = config_.radius_;
      options.wantCenters_ = config_.center_.has_value();
      options.centerAccuracy_ = config_.centerAccuracy_;
      // A fixed dataset is opened once and used for all rows, so GDAL's cache
      // of read blocks stays warm. Closed at the end of this block.
      std::optional<qlever::raster::RasterFile> fixedRasterFile;
      if (const auto* name = std::get_if<std::string>(&config_.dataset_)) {
        fixedRasterFile = openRasterFile(path_.value(), *name, options.bands_);
      }
      // A variable dataset opens each file when a row first names it, keyed by
      // the `Id`, so that the name is only read once per value.
      std::optional<ColumnIndex> datasetColumn;
      if (const auto* variable = std::get_if<Variable>(&config_.dataset_)) {
        datasetColumn = subtree_->getVariableColumn(*variable);
      }
      // Empty for a value without a usable raster, so that it is only checked
      // once.
      ad_utility::HashMap<Id, std::optional<qlever::raster::RasterFile>>
          rasterFilesPerDataset;
      // The file of a row, or `nullptr` if its dataset has no usable raster.
      // Only valid until the next call, as the map moves its entries when it
      // grows.
      auto rasterFileForRow =
          [&](size_t inputRow) -> qlever::raster::RasterFile* {
        if (fixedRasterFile.has_value()) {
          return &fixedRasterFile.value();
        }
        Id dataset = input(inputRow, datasetColumn.value());
        auto it = rasterFilesPerDataset.find(dataset);
        if (it == rasterFilesPerDataset.end()) {
          std::optional<qlever::raster::RasterFile> rasterFile;
          std::optional<std::string> name =
              datasetName(dataset, getIndex(), subResult->localVocab());
          // An unknown name or a missing band is a mistake in the data, so the
          // rows with this value are skipped. A file that cannot be read is
          // still an error, because `RasterFile` throws a different exception.
          if (name.has_value()) {
            try {
              rasterFile = openRasterFile(findRasterFile(name.value()),
                                          name.value(), options.bands_);
            } catch (const InvalidSparqlQueryException&) {
            }
          }
          it = rasterFilesPerDataset.try_emplace(dataset, std::move(rasterFile))
                   .first;
        }
        return it->second.has_value() ? &it->second.value() : nullptr;
      };
      // Input rows whose dataset names no usable raster. Only possible for a
      // variable dataset.
      size_t numRowsWithoutRaster = 0;
      // Input rows whose geometry is not a point or WKT literal, lies outside
      // the grid, or only covers NoData pixels.
      size_t numRowsWithoutPixels = 0;
      // The time to fetch the WKT literals of all input rows.
      ad_utility::Timer::Duration timeFetchingGeometries{};
      // The time to write the output rows of all input rows.
      ad_utility::Timer::Duration timeWritingRows{};
      // Write the counters, times and statistics of the lookup so far into the
      // runtime information. Called again whenever they change, so it always
      // shows the current values.
      auto updateRuntimeInfoForLookup = [&]() {
        runtimeInfo().addDetail("num-input-rows-without-pixels",
                                numRowsWithoutPixels);
        // A fixed dataset always has a raster, so the counter would always be
        // 0.
        if (datasetColumn.has_value()) {
          runtimeInfo().addDetail("num-input-rows-without-raster",
                                  numRowsWithoutRaster);
        }
        runtimeInfo().addDetail("time-fetching-geometries",
                                milliseconds(timeFetchingGeometries));
        runtimeInfo().addDetail("time-writing-rows",
                                milliseconds(timeWritingRows));
        // The statistics of all files that this lookup opened.
        qlever::raster::LookupStatistics statistics;
        if (fixedRasterFile.has_value()) {
          statistics += fixedRasterFile->statistics();
        }
        for (const auto& [dataset, rasterFile] : rasterFilesPerDataset) {
          if (rasterFile.has_value()) {
            statistics += rasterFile->statistics();
          }
        }
        // Only a FILTER above this lookup sets the allowed values of a band.
        bool hasFilter = ql::ranges::any_of(
            config_.bands_, [](const RasterLookupConfiguration::Band& band) {
              return band.allowedValues_.has_value();
            });
        addStatisticsToDetails(runtimeInfo(), statistics,
                               config_.radius_.has_value(), hasFilter);
      };
      auto checkCancellationCallback = [this]() { checkCancellation(); };
      size_t firstBandColumn = input.numColumns();
      for (size_t inputRow = 0; inputRow < input.numRows(); ++inputRow) {
        checkCancellation();
        // Send the runtime information now and then, so that the client sees
        // that the query is still running while this operation computes.
        runtimeInfo().addDetail("num-input-rows-done", inputRow);
        signalQueryUpdate(RuntimeInformation::SendPriority::IfDue);
        qlever::raster::RasterFile* rasterFile = rasterFileForRow(inputRow);
        if (rasterFile == nullptr) {
          ++numRowsWithoutRaster;
          continue;
        }
        // NOTE: `pixels` and the buffers of the lookup count towards the memory
        // limit. GDAL's own memory (its block cache, and the mask image while
        // it is drawn) does not.
        qlever::raster::PixelTable pixels = lookupPixels(
            *rasterFile, options, input(inputRow, geometryColumn), getIndex(),
            subResult->localVocab(), allocator(), timeFetchingGeometries);
        if (pixels.numPixels_ == 0) {
          ++numRowsWithoutPixels;
          continue;
        }

        ad_utility::Timer timer{ad_utility::Timer::Started};
        // One new row per pixel, written column by column, because an `IdTable`
        // stores each column contiguously. `resize` grows the table
        // geometrically, like `std::vector::resize`.
        size_t firstRow = output.numRows();
        output.resize(firstRow + pixels.numPixels_);
        // The columns of the child hold the same `Id` in all new rows.
        for (size_t column = 0; column < input.numColumns(); ++column) {
          ad_utility::chunkedFill(output.getColumn(column).subspan(firstRow),
                                  input(inputRow, column), CHUNK_SIZE,
                                  checkCancellationCallback);
        }
        for (size_t bandIndex = 0; bandIndex < options.bands_.size();
             ++bandIndex) {
          const qlever::raster::BandValues& band =
              pixels.valuesPerBand_[bandIndex];
          auto column =
              output.getColumn(firstBandColumn + bandIndex).subspan(firstRow);
          // UNDEF is written where the band is NoData.
          ad_utility::chunkedForLoop<CHUNK_SIZE>(
              0, pixels.numPixels_,
              [&](size_t pixelIndex) {
                column[pixelIndex] =
                    band.isNoData_[pixelIndex]
                        ? Id::makeUndefined()
                        : valueToId(band.values_[pixelIndex], band.isInteger_);
              },
              checkCancellationCallback);
        }
        if (config_.center_.has_value()) {
          auto column =
              output.getColumn(firstBandColumn + options.bands_.size())
                  .subspan(firstRow);
          ad_utility::chunkedForLoop<CHUNK_SIZE>(
              0, pixels.numPixels_,
              [&](size_t pixelIndex) {
                column[pixelIndex] =
                    Id::makeFromGeoPoint(pixels.centers_[pixelIndex]);
              },
              checkCancellationCallback);
        }
        timeWritingRows += timer.value();
        // Hand out the rows collected so far once there are enough of them. The
        // next rows still come from the child, so they need its words again.
        if (requestLaziness && output.numRows() >= MIN_ROWS_PER_CHUNK) {
          // If the parent stops early, this lookup stops inside `handOut`, so
          // the runtime information must already be up to date.
          runtimeInfo().addDetail("num-input-rows-done", inputRow + 1);
          updateRuntimeInfoForLookup();
          handOut({std::move(output), std::move(localVocab)});
          output = IdTable{getResultWidth(), allocator()};
          // Reserve room for a whole chunk, so that the table is not grown and
          // copied again and again. Only a result with more than one chunk gets
          // here, and at most the room of its last chunk is left unused.
          output.reserve(MIN_ROWS_PER_CHUNK);
          localVocab = subResult->getCopyOfLocalVocab();
        }
      }
      // The progress is only meaningful while the rows are processed.
      runtimeInfo().eraseDetail("num-input-rows-done");
      updateRuntimeInfoForLookup();
    }

    return Result::IdTableVocabPair{std::move(output), std::move(localVocab)};
  };

  if (requestLaziness) {
    // Run the lookup on its own thread when the parent asks for the first
    // chunk. Each call of `handOut` passes one chunk to the parent and waits
    // until it asks for the next one. The rows left at the end are the last
    // chunk.
    auto lookUpAndHandOutAll =
        [lookUpAllRows = std::move(lookUpAllRows)](
            std::function<void(Result::IdTableVocabPair)> handOut) {
          Result::IdTableVocabPair rest = lookUpAllRows(handOut);
          if (!rest.idTable_.empty()) {
            handOut(std::move(rest));
          }
        };
    return {
        ad_utility::generatorFromActionWithCallback<Result::IdTableVocabPair>(
            std::move(lookUpAndHandOutAll)),
        resultSortedOn()};
  }

  // All rows are returned at the end. Without laziness, nothing is handed out
  // early, so `handOut` is never called.
  auto [output, localVocab] =
      lookUpAllRows([](Result::IdTableVocabPair) { AD_FAIL(); });
  return {std::move(output), resultSortedOn(), std::move(localVocab)};
}

// _____________________________________________________________________________
bool RasterLookup::isDeterministicImpl() const {
  // The same file, bands, and geometries always give the same pixels.
  return true;
}
