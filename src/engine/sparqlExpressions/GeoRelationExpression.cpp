// Copyright 2021 - 2026 The QLever Authors, in particular:
//
// 2021 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
// 2021 - 2025 Hannah Bast <bast@cs.uni-freiburg.de>, UFR
// 2025 - 2026 Christoph Ullinger <ullingec@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

// The geometric relation expressions (`geof:sfIntersects`, `geof:relate`,
// etc.) and the extraction of their parameters for `FILTER` rewriting. They are
// split from `GeoExpression.cpp` to reduce the memory needed for compiling and
// statically analyzing a single translation unit.

#include "engine/SpatialJoinConfig.h"
#include "engine/sparqlExpressions/GeoExpressionHelpers.h"
#include "engine/sparqlExpressions/LiteralExpression.h"
#include "engine/sparqlExpressions/NaryExpression.h"
#include "engine/sparqlExpressions/NaryExpressionImpl.h"
#include "engine/sparqlExpressions/QueryRewriteExpressionHelpers.h"
#include "engine/sparqlExpressions/SparqlExpression.h"
#include "engine/sparqlExpressions/SparqlExpressionGenerators.h"
#include "engine/sparqlExpressions/SparqlExpressionValueGetters.h"
#include "global/RuntimeParameters.h"
#include "rdfTypes/GeoSparqlHelpers.h"
#include "rdfTypes/GeometryInfo.h"
#include "util/OverloadCallOperator.h"
#include "util/ParallelExecutor.h"

namespace sparqlExpression {
namespace detail {

// The value of an operand of a geometric relation in one row: an `Id`, or a
// literal or IRI that was computed by the query (then `entry_` is set and
// `id_` is undefined).
struct GeoRelationOperandValue {
  Id id_ = Id::makeUndefined();
  const LocalVocabEntry* entry_ = nullptr;

  bool operator==(const GeoRelationOperandValue& other) const {
    return id_ == other.id_ && entry_ == other.entry_;
  }

  // Apply a value getter to this value.
  template <typename ValueGetter>
  auto get(const ValueGetter& getter, const EvaluationContext* context) const {
    return entry_ != nullptr ? getter(entry_->asLiteralOrIri(), context)
                             : getter(id_, context);
  }
};

// The values of one operand of a geometric relation for all rows of the
// `context`.
class GeoRelationOperand {
 private:
  // One value for each row, or one value for all rows.
  using Values = std::variant<VectorWithMemoryLimit<Id>,
                              VectorWithMemoryLimit<IdOrLocalVocabEntry>,
                              IdOrLocalVocabEntry>;
  Values values_;

  static GeoRelationOperandValue toValue(const IdOrLocalVocabEntry& value) {
    if (const auto* id = std::get_if<Id>(&value)) {
      return {*id, nullptr};
    }
    return {Id::makeUndefined(), &std::get<LocalVocabEntry>(value)};
  }

 public:
  GeoRelationOperand(ExpressionResult result, const EvaluationContext* context)
      : values_{std::visit(
            ad_utility::OverloadCallOperator{
                [context](::Variable& variable) -> Values {
                  auto column = getIdsFromVariable(variable, context);
                  VectorWithMemoryLimit<Id> ids{context->_allocator};
                  ids.reserve(column.size());
                  for (size_t i = 0; i < column.size(); ++i) {
                    ids.push_back(column[i]);
                  }
                  return ids;
                },
                // The result of a boolean expression is never a geometry.
                [](ad_utility::SetOfIntervals&) -> Values {
                  return IdOrLocalVocabEntry{Id::makeUndefined()};
                },
                [](Id id) -> Values { return IdOrLocalVocabEntry{id}; },
                [](auto& values) -> Values { return std::move(values); }},
            result)} {}

  // Return whether this operand has one value for all rows.
  bool isConstant() const {
    return std::holds_alternative<IdOrLocalVocabEntry>(values_);
  }

  // The value in the given row.
  GeoRelationOperandValue operator[](size_t row) const {
    if (const auto* ids = std::get_if<VectorWithMemoryLimit<Id>>(&values_)) {
      return {(*ids)[row], nullptr};
    }
    if (const auto* values =
            std::get_if<VectorWithMemoryLimit<IdOrLocalVocabEntry>>(&values_)) {
      return toValue((*values)[row]);
    }
    return toValue(std::get<IdOrLocalVocabEntry>(values_));
  }
};

// One operand of a geometric relation in the row that was evaluated last, so
// that a geometry that occurs in consecutive rows is read and prepared once.
struct GeoRelationOperandCache {
  std::optional<GeoRelationOperandValue> value_;
  std::optional<ad_utility::BoundingBox> boundingBox_;
  bool geometryLoaded_ = false;
  std::optional<ad_utility::detail::GeometryForRelation> geometry_;

  // Make `value` the current operand and get its bounding box (precomputed
  // for every geometry of the index).
  void set(const GeoRelationOperandValue& value,
           const EvaluationContext* context) {
    if (value_ == value) {
      return;
    }
    value_ = value;
    boundingBox_ =
        value.get(GeometryInfoValueGetter<ad_utility::BoundingBox>{}, context);
    geometryLoaded_ = false;
    geometry_.reset();
  }

  // Read and prepare the geometry of the current operand, unless that was
  // already done. This is the expensive part.
  const std::optional<ad_utility::detail::GeometryForRelation>& geometry(
      const EvaluationContext* context) {
    if (!geometryLoaded_) {
      auto wkt = value_.value().get(GeoPointOrWktValueGetter{}, context);
      if (wkt.has_value()) {
        geometry_ = ad_utility::detail::GeometryForRelation::fromGeoPointOrWkt(
            wkt.value());
      }
      geometryLoaded_ = true;
    }
    return geometry_;
  }
};

// The caches of both operands, one such pair for each task that evaluates rows
// (in the form that `ad_utility::computeInParallelChunks` requires).
struct GeoRelationOperandCaches {
  GeoRelationOperandCache left_;
  GeoRelationOperandCache right_;
  void mergeWith(const GeoRelationOperandCaches&) {}
};

// A geometric relation like `geof:sfIntersects` on the two geometries of each
// row. When the planner can turn a `FILTER` with such a relation into a
// `SpatialJoin`, this expression is never evaluated. It is needed when the
// pairs of geometries are already given, for example by another join.
//
// NOTE: The geometry of a row is only read when the bounding boxes of the two
// operands allow the relation, and the rows are evaluated by several tasks.
template <SpatialJoinType::Enum Relation>
class GeoRelationExpression : public NaryExpressionBase<2> {
 public:
  GeoRelationExpression(SparqlExpression::Ptr child1,
                        SparqlExpression::Ptr child2)
      : NaryExpressionBase<2>{{std::move(child1), std::move(child2)}} {}

  // The number of rows that a task evaluates before it asks for more. The rows
  // of one chunk are consecutive, which matters for `GeoRelationOperandCache`.
  static constexpr size_t chunkSize_ = 256;

  // ___________________________________________________________________________
  ExpressionResult evaluate(EvaluationContext* context) const override {
    GeoRelationOperand left{children_[0]->evaluate(context), context};
    GeoRelationOperand right{children_[1]->evaluate(context), context};

    // Two operands with one value for all rows have one result.
    if (left.isConstant() && right.isConstant()) {
      GeoRelationOperandCaches caches;
      caches.left_.set(left[0], context);
      caches.right_.set(right[0], context);
      return evaluateRow(caches.left_, caches.right_, context);
    }
    size_t numRows = context->size();
    VectorWithMemoryLimit<Id> result{context->_allocator};
    result.resize(numRows, Id::makeUndefined());

    // Evaluate the rows in chunks, which are distributed over several tasks.
    // Each task has its own operand caches.
    size_t numTasks =
        getRuntimeParameter<&RuntimeParameters::spatialJoinMaxNumThreads_>();
    ad_utility::computeInParallelChunks(
        context->_qec.executor(), numRows, chunkSize_,
        [&left, &right, &result, context](GeoRelationOperandCaches& caches,
                                          size_t begin, size_t end) {
          context->cancellationHandle_->throwIfCancelled();
          for (size_t i = begin; i < end; ++i) {
            caches.left_.set(left[i], context);
            caches.right_.set(right[i], context);
            result[i] = evaluateRow(caches.left_, caches.right_, context);
          }
        },
        numTasks);
    return result;
  }

 private:
  // Evaluate the relation for one row. The result is undefined if one of the
  // operands is not a valid geometry.
  static Id evaluateRow(GeoRelationOperandCache& left,
                        GeoRelationOperandCache& right,
                        const EvaluationContext* context) {
    if (!left.boundingBox_.has_value() || !right.boundingBox_.has_value()) {
      return Id::makeUndefined();
    }
    if (!ad_utility::detail::boundingBoxesAllowRelation(
            Relation, left.boundingBox_.value(), right.boundingBox_.value())) {
      return Id::makeFromBool(false);
    }
    const auto& leftGeometry = left.geometry(context);
    const auto& rightGeometry = right.geometry(context);
    if (!leftGeometry.has_value() || !rightGeometry.has_value()) {
      return Id::makeUndefined();
    }
    return Id::makeFromBool(ad_utility::detail::georel<Relation>(
        leftGeometry.value(), rightGeometry.value()));
  }
};

// The actual `geof:relate` expression is currently unimplemented (see
// `WktDe9imRelation` in `GeoSparqlHelpers.h`), it is only usable via query
// rewriting to a `SpatialJoin`. The value getters below are thus dummies for
// now.
NARY_EXPRESSION(De9imRelationExpression, 3,
                FV<ad_utility::WktDe9imRelation, GeoPointValueGetter,
                   GeoPointValueGetter, StringValueGetter>);

}  // namespace detail

using namespace detail;

// _____________________________________________________________________________
template <SpatialJoinType::Enum Relation>
SparqlExpression::Ptr makeGeoRelationExpression(SparqlExpression::Ptr child1,
                                                SparqlExpression::Ptr child2) {
  return std::make_unique<GeoRelationExpression<Relation>>(std::move(child1),
                                                           std::move(child2));
}

// _____________________________________________________________________________
SparqlExpression::Ptr makeDe9imRelationExpression(
    SparqlExpression::Ptr child1, SparqlExpression::Ptr child2,
    SparqlExpression::Ptr child3) {
  return std::make_unique<De9imRelationExpression>(
      std::move(child1), std::move(child2), std::move(child3));
}

// Helpers to extract information for `FILTER` rewriting.
namespace {

// Helper to check if `expr` is a `SparqlExpression` on the `geof:sf[Relation]`
// function, given the templated `Relation`.
template <SpatialJoinType::Enum Relation>
std::optional<GeoFunctionCall> getGeoRelationExpressionParameters(
    const SparqlExpression& expr) {
  // Is this `expr` a call to `geof:sf[Relation](?x, ?y)`?
  auto geoRelExpr = dynamic_cast<const GeoRelationExpression<Relation>*>(&expr);
  if (geoRelExpr == nullptr) {
    return std::nullopt;
  }

  // Extract variables or fixed values.
  auto p1 = extractGeometryOperand(*geoRelExpr->children()[0]);
  if (!p1.has_value()) {
    return std::nullopt;
  }
  auto p2 = extractGeometryOperand(*geoRelExpr->children()[1]);
  if (!p2.has_value()) {
    return std::nullopt;
  }

  return GeoFunctionCall{Relation, std::move(p1).value(),
                         std::move(p2).value()};
}

}  // namespace

// _____________________________________________________________________________
std::optional<GeoFunctionCall> getGeoFunctionExpressionParameters(
    const SparqlExpression& expr) {
  // Check against all possible geo relation types
  std::optional<GeoFunctionCall> res;
  using enum SpatialJoinType::Enum;

  // TODO<C++26 reflection> get all values of `SpatialJoinType` enum
  if ((res = getGeoRelationExpressionParameters<INTERSECTS>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<CONTAINS>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<COVERS>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<CROSSES>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<TOUCHES>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<EQUALS>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<OVERLAPS>(expr))) {
    return res;
  } else if ((res = getGeoRelationExpressionParameters<WITHIN>(expr))) {
    return res;
  }
  return std::nullopt;
}

// _____________________________________________________________________________
std::optional<De9imRelationCall> getDe9imRelationExpressionParameters(
    const SparqlExpression& expr) {
  // Is this `expr` a call to `geof:relate(?x, ?y, "<pattern>")`?
  auto de9imExpr = dynamic_cast<const De9imRelationExpression*>(&expr);
  if (de9imExpr == nullptr) {
    return std::nullopt;
  }

  // Extract variables or fixed values.
  auto p1 = extractGeometryOperand(*de9imExpr->children()[0]);
  if (!p1.has_value()) {
    return std::nullopt;
  }
  auto p2 = extractGeometryOperand(*de9imExpr->children()[1]);
  if (!p2.has_value()) {
    return std::nullopt;
  }

  // Extract and validate the DE-9IM filter pattern
  auto patternLiteral =
      getLiteralFromLiteralExpression(de9imExpr->children()[2].get());
  if (!patternLiteral.has_value()) {
    return std::nullopt;
  }
  auto pattern = parseDe9imFilterString(patternLiteral.value().getContent());
  if (!pattern.has_value() || de9imFilterCanMatchDisjoint(pattern.value())) {
    return std::nullopt;
  }

  return De9imRelationCall{
      {SpatialJoinType::DE9IM, std::move(p1).value(), std::move(p2).value()},
      pattern.value()};
}

// _____________________________________________________________________________
std::optional<ad_utility::GeoRectangle> geoRectangleOfConstantGeometry(
    const TripleComponent& operand) {
  if (operand.isId() && operand.getId().getDatatype() == Datatype::GeoPoint) {
    auto point = operand.getId().getGeoPoint();
    return ad_utility::GeoRectangle{point.getLng(), point.getLat(),
                                    point.getLng(), point.getLat()};
  }
  if (operand.isLiteral()) {
    auto boundingBox = ad_utility::GeometryInfo::getBoundingBox(
        operand.getLiteral().toStringRepresentation());
    if (boundingBox.has_value()) {
      auto lowerLeft = boundingBox.value().lowerLeft();
      auto upperRight = boundingBox.value().upperRight();
      return ad_utility::GeoRectangle{lowerLeft.getLng(), lowerLeft.getLat(),
                                      upperRight.getLng(), upperRight.getLat()};
    }
  }
  return std::nullopt;
}

}  // namespace sparqlExpression

// Explicit instantiations for the different geometric relations to avoid linker
// problems
using Ptr = sparqlExpression::SparqlExpression::Ptr;

#ifdef QL_INSTANTIATE_GEO_RELATION_EXPR
#error "Macro QL_INSTANTIATE_GEO_RELATION_EXPR already defined"
#endif
#define QL_INSTANTIATE_GEO_RELATION_EXPR(joinType)          \
  template Ptr sparqlExpression::makeGeoRelationExpression< \
      SpatialJoinType::Enum::joinType>(Ptr, Ptr)

QL_INSTANTIATE_GEO_RELATION_EXPR(INTERSECTS);
QL_INSTANTIATE_GEO_RELATION_EXPR(CONTAINS);
QL_INSTANTIATE_GEO_RELATION_EXPR(COVERS);
QL_INSTANTIATE_GEO_RELATION_EXPR(CROSSES);
QL_INSTANTIATE_GEO_RELATION_EXPR(TOUCHES);
QL_INSTANTIATE_GEO_RELATION_EXPR(EQUALS);
QL_INSTANTIATE_GEO_RELATION_EXPR(OVERLAPS);
QL_INSTANTIATE_GEO_RELATION_EXPR(WITHIN);
